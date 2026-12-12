package extension

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

const (
	gateBaseGroup     = "base.example.test"
	gateReferrerGroup = "referrer.example.test"
	gateNamespace     = "data"
)

// gateListKinds lets the fake cluster list every kind a gate round reads.
func gateListKinds() map[schema.GroupVersionResource]string {
	version := v1beta1.GroupVersion.Version
	return map[schema.GroupVersionResource]string{
		installComponentResource:                                                 "SystemComponentList",
		{Group: api.Group, Version: version, Resource: "endpoints"}:              "EndpointList",
		{Group: api.Group, Version: version, Resource: "applications"}:           "ApplicationList",
		{Group: api.Group, Version: version, Resource: "applicationdefinitions"}: "ApplicationDefinitionList",
		{Group: api.Group, Version: version, Resource: "providers"}:              "ProviderList",
		{Group: gateBaseGroup, Version: "v1", Resource: "widgets"}:               "WidgetList",
		{Group: gateReferrerGroup, Version: "v1", Resource: "gadgets"}:           "GadgetList",
		{Group: "", Version: "v1", Resource: "configmaps"}:                       "ConfigMapList",
	}
}

// gateResources maps the kernel kinds a gate round reads to their resources.
func gateResources() map[schema.GroupKind]string {
	return map[schema.GroupKind]string{
		{Group: api.Group, Kind: "SystemComponent"}:       "systemcomponents",
		{Group: api.Group, Kind: "Endpoint"}:              "endpoints",
		{Group: api.Group, Kind: "Application"}:           "applications",
		{Group: api.Group, Kind: "ApplicationDefinition"}: "applicationdefinitions",
		{Group: api.Group, Kind: "Provider"}:              "providers",
		{Group: "", Kind: "ConfigMap"}:                    "configmaps",
	}
}

// newDeprovisionGate builds the fake cluster one gate round reads and writes.
func newDeprovisionGate(t *testing.T, artifacts MemoryArtifacts, objects ...runtime.Object) (*dynamicfake.FakeDynamicClient, *Gate) {
	t.Helper()
	// The installation epoch bounds provable history: fixtures are created after
	// it unless a case says otherwise.
	objects = append(objects, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      installationEpochName,
			"namespace": api.SystemNamespace,
		},
		"data": map[string]any{installationEpochKey: "2026-01-01T00:00:00Z"},
	}})
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), gateListKinds(), objects...)
	installComponentApplyReactor(client)
	installProviderApplyReactor(client)
	configMapApplyReactor(client)
	resources := gateResources()
	return client, &Gate{
		Dynamic:   client,
		Resources: resources,
		Status:    &write.Writer{Dynamic: client, Resources: resources},
		Artifacts: artifacts,
	}
}

// configMapApplyReactor lets the fake tracker take the apply patches the kernel
// writes for its own records: an apply creates the ConfigMap on first use, so
// the contribution inventory and the abandonment manifest behave as they do
// against a real API server.
func configMapApplyReactor(client *dynamicfake.FakeDynamicClient) {
	gvr := configMapResource
	client.PrependReactor("patch", gvr.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &applied.Object); err != nil {
			return true, nil, err
		}
		stored, err := client.Tracker().Get(gvr, patch.GetNamespace(), patch.GetName())
		if apierrors.IsNotFound(err) {
			created := applied.DeepCopy()
			created.SetName(patch.GetName())
			if patch.GetNamespace() != "" {
				created.SetNamespace(patch.GetNamespace())
			}
			if err := client.Tracker().Create(gvr, created, patch.GetNamespace()); err != nil {
				return true, nil, err
			}
			return true, created.DeepCopy(), nil
		}
		if err != nil {
			return true, nil, err
		}
		existing, ok := stored.(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		merged := existing.DeepCopy()
		labels := merged.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		for key, value := range applied.GetLabels() {
			labels[key] = value
		}
		merged.SetLabels(labels)
		data, found, err := unstructured.NestedMap(applied.Object, "data")
		if err != nil {
			return true, nil, err
		}
		if found {
			if err := unstructured.SetNestedMap(merged.Object, data, "data"); err != nil {
				return true, nil, err
			}
		}
		if err := client.Tracker().Update(gvr, merged, patch.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, merged.DeepCopy(), nil
	})
}

// gateComponent builds one managed system component naming a package.
func gateComponent(name, uid, reference, digest string, deleting bool, finalizers ...string) *unstructured.Unstructured {
	metadata := map[string]any{
		"name":   name,
		"uid":    uid,
		"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		// The fixtures exist after the installation epoch unless a case rewrites
		// the timestamp to model a pre-upgrade installation.
		"creationTimestamp": "2026-01-02T00:00:00Z",
	}
	if deleting {
		metadata["deletionTimestamp"] = "2026-01-02T00:00:00Z"
	}
	if len(finalizers) > 0 {
		list := make([]any, 0, len(finalizers))
		for _, finalizer := range finalizers {
			list = append(list, finalizer)
		}
		metadata["finalizers"] = list
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata":   metadata,
		"spec":       map[string]any{"package": map[string]any{"reference": reference, "digest": digest}},
	}}
}

// gateStoredComponent reads one component out of the fake cluster.
func gateStoredComponent(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := client.Resource(installComponentResource).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read component %s: %v", name, err)
	}
	return object
}

// gateConditions decodes the stored condition list of one component.
func gateConditions(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) []metav1.Condition {
	t.Helper()
	object := gateStoredComponent(t, client, name)
	raw, found, err := unstructured.NestedSlice(object.Object, "status", "conditions")
	if err != nil || !found {
		return nil
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("encode conditions of %s: %v", name, err)
	}
	var conditions []metav1.Condition
	if err := json.Unmarshal(encoded, &conditions); err != nil {
		t.Fatalf("decode conditions of %s: %v", name, err)
	}
	return conditions
}

// gateCondition returns one condition of a list.
func gateCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for index := range conditions {
		if conditions[index].Type == conditionType {
			return &conditions[index]
		}
	}
	return nil
}

// sortedGateRefs orders a reference list the way the gate does.
func sortedGateRefs(refs []write.Ref) []write.Ref {
	kept := append([]write.Ref(nil), refs...)
	sort.SliceStable(kept, func(left, right int) bool { return kept[left].Key() < kept[right].Key() })
	return kept
}

// gateInventory stores the contribution inventory one unreadable release reads.
func gateInventory(t *testing.T, uid types.UID, registered Registered) *unstructured.Unstructured {
	t.Helper()
	registered.Served = true
	registered.ServedKnown = true
	encoded, err := json.Marshal(registered)
	if err != nil {
		t.Fatalf("encode inventory: %v", err)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ContributionName(uid),
			"namespace": api.SystemNamespace,
			"labels":    map[string]any{ContributionLabel: string(uid), markers.ManagedBy: write.ManagedByValue},
		},
		"data": map[string]any{ContributionKey: string(encoded)},
	}}
}

// gateReleaseRecord stores the one-shot release action of one component.
func gateReleaseRecord(t *testing.T, uid types.UID) *unstructured.Unstructured {
	t.Helper()
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      write.ComponentReleaseRecord(uid),
			"namespace": api.SystemNamespace,
			"labels": map[string]any{
				write.ActionRecordLabel: write.ComponentReleaseAction,
				write.ActionOwnerLabel:  string(uid),
				markers.ManagedBy:       write.ManagedByValue,
			},
		},
		"data": map[string]any{write.ComponentReleaseDataKey: "broken"},
	}}
}

// gateObject renders one extension object of a declared class.
func gateObject(group, version, kind, namespace, name string, labels map[string]any, spec map[string]any) *unstructured.Unstructured {
	metadata := map[string]any{"name": name}
	if namespace != "" {
		metadata["namespace"] = namespace
	}
	if labels != nil {
		metadata["labels"] = labels
	}
	object := map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       kind,
		"metadata":   metadata,
	}
	if spec != nil {
		object["spec"] = spec
	}
	return &unstructured.Unstructured{Object: object}
}

// KOSD-TC-111 / KOSD-AC-54 / KOSD-C-29: a component deletion is held open by
// every edge that still depends on it: a dependent component, an extension
// object referencing its class, a definition/application requiring its
// capability, another Provider registering it and an endpoint naming it.
func TestGateReconcile__holds_a_deletion_for_every_dependent_edge(t *testing.T) {
	artifacts := MemoryArtifacts{}
	base := Declaration{
		Identifier: "demo.base", Version: "1.0.0", APIGroup: gateBaseGroup,
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{
				Name: "demo.base/api", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}},
		},
	}
	consumer := Declaration{
		Identifier: "demo.consumer", Version: "1.0.0",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "demo.base"}}},
	}
	referrer := Declaration{
		Identifier: "demo.referrer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
			References: []Reference{{Path: "spec.widgetRef", Group: gateBaseGroup, Kind: "Widget"}},
		}}},
	}
	baseDigest := publishUpgradePackage(t, artifacts, "test://base", base)
	consumerDigest := publishUpgradePackage(t, artifacts, "test://consumer", consumer)
	referrerDigest := publishUpgradePackage(t, artifacts, "test://referrer", referrer)

	managed := map[string]any{markers.ManagedBy: write.ManagedByValue}
	widget := gateObject(gateBaseGroup, "v1", "Widget", gateNamespace, "widget-one", managed, nil)
	gadget := gateObject(gateReferrerGroup, "v1", "Gadget", gateNamespace, "gadget-one", managed, map[string]any{
		"widgetRef": map[string]any{
			"apiVersion": gateBaseGroup + "/v1", "kind": "Widget", "name": "widget-one",
		},
	})
	definition := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "uses-base"},
		"spec": map[string]any{"requires": []any{
			map[string]any{"name": "demo.base/api", "version": ">=v1"},
		}},
	}}
	application := gateObject(api.Group, v1beta1.GroupVersion.Version, "Application", "apps", "shop", nil, map[string]any{
		"definitionRef": "uses-base",
	})
	provider := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Provider",
		"metadata": map[string]any{
			"name":   "other-provider",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue, markers.OwnerUID: "other-uid"},
		},
		"spec": map[string]any{
			"componentRef": "other",
			"capabilities": []any{map[string]any{
				"name": "demo.base/api", "version": "v1", "scope": string(v1beta1.CapabilityScopeCluster),
			}},
		},
	}}
	endpoint := gateObject(api.Group, v1beta1.GroupVersion.Version, "Endpoint", "apps", "route", nil, map[string]any{
		"auth": map[string]any{"providerRef": "base"},
	})

	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateComponent("referrer", "uid-referrer", "test://referrer", referrerDigest, false),
		widget, gadget, definition, application, provider, endpoint,
	)

	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(releases) != 0 {
		t.Fatalf("releases = %+v, want none while dependents exist", releases)
	}
	if len(blocked) != 1 || blocked[0].Name != "base" {
		t.Fatalf("blocked = %+v, want only base", blocked)
	}
	version := v1beta1.GroupVersion.Version
	want := sortedGateRefs([]write.Ref{
		{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "consumer"},
		{Group: api.Group, Version: version, Kind: "Application", Namespace: "apps", Name: "shop"},
		{Group: api.Group, Version: version, Kind: "Provider", Name: "other-provider"},
		{Group: api.Group, Version: version, Kind: "Endpoint", Namespace: "apps", Name: "route"},
		{Group: gateReferrerGroup, Version: "v1", Kind: "Gadget", Namespace: gateNamespace, Name: "gadget-one"},
	})
	if !reflect.DeepEqual(blocked[0].Dependents, want) {
		t.Fatalf("dependents = %+v, want %+v", blocked[0].Dependents, want)
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != ReasonDeprovisionBlocked {
		t.Fatalf("blocked condition = %+v", condition)
	}
	for _, dependent := range []string{"consumer", "apps/shop", "other-provider", "apps/route", "data/gadget-one"} {
		if !strings.Contains(condition.Message, dependent) {
			t.Fatalf("blocked message %q does not name %q", condition.Message, dependent)
		}
	}
	if stored := gateStoredComponent(t, client, "base"); !hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the held component lost its finalizer, so the deletion would finish")
	}
}

// KOSD-TC-111 / KOSD-C-29: an unblocked deletion settles the declared data
// fate, records the residual manifest, clears the capability registration and
// releases the finalizer.
func TestGateReconcile__releases_a_deletion_nothing_depends_on(t *testing.T) {
	artifacts := MemoryArtifacts{}
	base := Declaration{
		Identifier: "demo.base", Version: "1.0.0", APIGroup: gateBaseGroup,
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{
				Name: "demo.base/api", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}},
		},
		Retention: []Retention{{Resource: ClassObjectClasses, Keep: true}},
	}
	digest := publishUpgradePackage(t, artifacts, "test://base", base)
	widget := gateObject(gateBaseGroup, "v1", "Widget", gateNamespace, "kept-one",
		map[string]any{markers.ManagedBy: write.ManagedByValue}, nil)
	provider := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Provider",
		"metadata": map[string]any{
			"name":   "base",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue, markers.OwnerUID: "uid-base"},
		},
		"spec": map[string]any{
			"componentRef": "base",
			"capabilities": []any{map[string]any{"name": "demo.base/api", "version": "v1"}},
		},
	}}
	inventory := gateInventory(t, "uid-base", Registered{Identifier: "demo.base"})
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", digest, true, ComponentFinalizer),
		widget, provider, inventory,
	)

	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(blocked) != 0 || len(releases) != 0 {
		t.Fatalf("blocked = %+v, releases = %+v, want the component uninstalled", blocked, releases)
	}
	if stored := gateStoredComponent(t, client, "base"); hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the uninstalled component kept the gate finalizer")
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: gateBaseGroup, Version: "v1", Resource: "widgets"}).
		Namespace(gateNamespace).Get(context.Background(), "kept-one", metav1.GetOptions{}); err != nil {
		t.Fatalf("the declared-kept object is gone: %v", err)
	}

	manifest, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName("uid-base"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the residual manifest: %v", err)
	}
	encoded, _, err := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	if err != nil {
		t.Fatalf("read the residual entries: %v", err)
	}
	residuals, err := DecodeResiduals(encoded)
	if err != nil {
		t.Fatalf("decode the residual entries: %v", err)
	}
	want := []Residual{{
		Object:      v1beta1.ObjectRef{Group: gateBaseGroup, Version: "v1", Kind: "Widget", Namespace: gateNamespace, Name: "kept-one"},
		Disposition: ResidualRetained,
	}}
	if !reflect.DeepEqual(residuals, want) {
		t.Fatalf("residuals = %+v, want %+v", residuals, want)
	}

	storedProvider, err := client.Resource(installProviderResource).Get(context.Background(), "base", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the provider: %v", err)
	}
	spec, _, err := unstructured.NestedMap(storedProvider.Object, "spec")
	if err != nil {
		t.Fatalf("read the provider spec: %v", err)
	}
	if !reflect.DeepEqual(spec, map[string]any{"componentRef": ""}) {
		t.Fatalf("provider spec = %+v, want the registration cleared", spec)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ContributionName("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the contribution inventory survived the uninstall (err %v)", err)
	}
}

// KOSD-TC-111 / KOSD-C-29: a package that loads into no usable declaration is a
// permanent, local hold: it keeps only its own uninstall while another
// component uninstalls in the same round.
func TestGateReconcile__an_unreadable_declaration_blocks_only_its_own_uninstall(t *testing.T) {
	artifacts := MemoryArtifacts{}
	healthy := Declaration{Identifier: "demo.healthy", Version: "1.0.0"}
	healthyDigest := publishUpgradePackage(t, artifacts, "test://healthy", healthy)
	brokenContent, brokenDigest, err := Pack(Declaration{}, nil)
	if err != nil {
		t.Fatalf("pack the empty declaration: %v", err)
	}
	artifacts["test://broken"] = brokenContent

	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("healthy", "uid-healthy", "test://healthy", healthyDigest, true, ComponentFinalizer),
		gateComponent("broken", "uid-broken", "test://broken", brokenDigest, true, ComponentFinalizer),
	)

	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(releases) != 0 {
		t.Fatalf("releases = %+v, want none", releases)
	}
	if len(blocked) != 1 || blocked[0].Name != "broken" || len(blocked[0].Dependents) != 0 {
		t.Fatalf("blocked = %+v, want only the broken component with no named dependent", blocked)
	}
	if condition := gateCondition(gateConditions(t, client, "broken"), ConditionDeprovisionBlocked); condition == nil ||
		condition.Status != metav1.ConditionTrue || condition.Reason != ReasonDeclarationUnreadable {
		t.Fatalf("broken condition = %+v", condition)
	}
	stored := gateStoredComponent(t, client, "healthy")
	if hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the healthy component did not uninstall in the same round")
	}
	if condition := gateCondition(gateConditions(t, client, "healthy"), ConditionDeprovisionBlocked); condition != nil {
		t.Fatalf("the healthy component carries a block: %+v", condition)
	}
}

// KOSD-TC-111 / KOSD-C-102: an unreadable declaration waits for the one-shot
// release, and only then leaves the set with its registered inventory held.
func TestGateReconcile__unreadable_release_needs_the_action_record(t *testing.T) {
	artifacts := MemoryArtifacts{}
	brokenContent, brokenDigest, err := Pack(Declaration{}, nil)
	if err != nil {
		t.Fatalf("pack the empty declaration: %v", err)
	}
	artifacts["test://broken"] = brokenContent
	consumer := Declaration{
		Identifier: "demo.consumer", Version: "1.0.0",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "demo.broken"}}},
	}
	consumerDigest := publishUpgradePackage(t, artifacts, "test://consumer", consumer)
	readable := Declaration{Identifier: "demo.readable", Version: "1.0.0"}
	readableDigest := publishUpgradePackage(t, artifacts, "test://readable", readable)
	registered := Registered{Identifier: "demo.broken", Contributions: Contributions{
		Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "demo.broken/api", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}},
	}}
	inventory := gateInventory(t, "uid-broken", registered)

	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("broken", "uid-broken", "test://broken", brokenDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateComponent("readable", "uid-readable", "test://readable", readableDigest, true, ComponentFinalizer),
		inventory,
	)
	ctx := context.Background()

	blocked, releases, err := gate.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(releases) != 0 || len(blocked) != 1 || blocked[0].Name != "broken" {
		t.Fatalf("blocked = %+v, releases = %+v, want only broken held", blocked, releases)
	}
	if blocked[0].Held == nil || blocked[0].Held.Identifier != "demo.broken" {
		t.Fatalf("held inventory = %+v, want the registered facts kept in service", blocked[0].Held)
	}
	if len(blocked[0].Dependents) != 1 || blocked[0].Dependents[0].Name != "consumer" {
		t.Fatalf("dependents = %+v, want the registered capability producer's consumer", blocked[0].Dependents)
	}

	verdict, err := gate.JudgeRelease(ctx, "broken")
	if err != nil {
		t.Fatalf("judge release: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedDependents || len(verdict.Dependents) != 1 {
		t.Fatalf("verdict = %+v, want the consumer to refuse the release", verdict)
	}
	if verdict, err := gate.JudgeRelease(ctx, "consumer"); err != nil ||
		verdict.Reason != controlplane.ReleaseRefusedNotDeleting {
		t.Fatalf("verdict for a live component = %+v (err %v), want not-deleting", verdict, err)
	}
	if verdict, err := gate.JudgeRelease(ctx, "ghost"); err != nil ||
		verdict.Reason != controlplane.ReleaseRefusedNotFound {
		t.Fatalf("verdict for a missing component = %+v (err %v), want not-found", verdict, err)
	}
	if verdict, err := gate.JudgeRelease(ctx, "readable"); err != nil ||
		verdict.Reason != controlplane.ReleaseRefusedReadable {
		t.Fatalf("verdict for a readable component = %+v (err %v), want readable", verdict, err)
	}

	// The dependent leaves, so the release becomes acceptable.
	if err := client.Resource(installComponentResource).Delete(ctx, "consumer", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove the dependent: %v", err)
	}
	if verdict, err := gate.JudgeRelease(ctx, "broken"); err != nil || !verdict.Accepted {
		t.Fatalf("verdict after the dependent left = %+v (err %v), want accepted", verdict, err)
	}

	// Without the action record the structural hold stays.
	blocked, releases, err = gate.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile without the record: %v", err)
	}
	if len(releases) != 0 || len(blocked) != 1 || blocked[0].Name != "broken" {
		t.Fatalf("blocked = %+v, releases = %+v, want the hold without the action", blocked, releases)
	}

	// The action record releases exactly one component and hands the inventory
	// to the served projection.
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Create(ctx, gateReleaseRecord(t, "uid-broken"), metav1.CreateOptions{}); err != nil {
		t.Fatalf("write the release record: %v", err)
	}
	blocked, releases, err = gate.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile with the record: %v", err)
	}
	if len(blocked) != 0 || len(releases) != 1 || releases[0].Name != "broken" {
		t.Fatalf("blocked = %+v, releases = %+v, want broken released", blocked, releases)
	}
	if releases[0].Held == nil || releases[0].Held.Identifier != "demo.broken" {
		t.Fatalf("release inventory = %+v", releases[0].Held)
	}
	if releases[0].Cause == nil || !strings.Contains(releases[0].Cause.Error(), "identifier") {
		t.Fatalf("release cause = %v, want the unreadable declaration named", releases[0].Cause)
	}
	judged, refs, err := gate.CommitRelease(ctx, releases[0].Component, func() error { return nil })
	if err != nil || judged || refs != nil {
		t.Fatalf("commit without a reference gate = judged %v refs %+v err %v, want the release kept closed", judged, refs, err)
	}
}

// gateReferenceGate is a ReferenceRelease double that records what the gate
// asks it to settle.
type gateReferenceGate struct {
	stored      []v1beta1.ObjectRef
	blocking    []v1beta1.ObjectRef
	releaseErr  error
	seen        []v1beta1.ObjectRef
	releaseRuns int
	// entered records that the gate judged the release, which the tests use to
	// inject a failure only in the writes that follow the judgement.
	entered bool
	// onEnter runs when the gate starts judging, before the stored referrers are
	// read, so a test can observe the state the pass wrote.
	onEnter func()
}

func (g *gateReferenceGate) Referrers(context.Context, write.Ref) ([]v1beta1.ObjectRef, error) {
	return g.stored, nil
}

func (g *gateReferenceGate) Release(ctx context.Context, target write.Ref, stored func(context.Context) ([]v1beta1.ObjectRef, error), release func() error) ([]v1beta1.ObjectRef, error) {
	g.entered = true
	if g.onEnter != nil {
		g.onEnter()
	}
	seen, err := stored(ctx)
	if err != nil {
		return nil, err
	}
	g.seen = seen
	if g.releaseErr != nil {
		return nil, g.releaseErr
	}
	if len(g.blocking) > 0 {
		return g.blocking, nil
	}
	g.releaseRuns++
	return nil, release()
}

// KOSD-TC-111 / KOSD-C-101 / KOSD-C-102: a release runs only inside the reference gate, and
// a still-blocking referrer keeps the withdrawal from running.
func TestGateCommitRelease__runs_the_withdrawal_only_when_no_referrer_blocks(t *testing.T) {
	ctx := context.Background()
	component := gateComponent("base", "uid-base", "", "", true, ComponentFinalizer)
	_, gate := newDeprovisionGate(t, MemoryArtifacts{})
	withdrawn := false
	withdraw := func() error { withdrawn = true; return nil }

	judged, refs, err := gate.CommitRelease(ctx, component, withdraw)
	if err != nil || judged || refs != nil || withdrawn {
		t.Fatalf("commit without a gate = judged %v refs %+v err %v withdrawn %v", judged, refs, err, withdrawn)
	}

	blocking := v1beta1.ObjectRef{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "data", Name: "vol"}
	double := &gateReferenceGate{stored: []v1beta1.ObjectRef{blocking}, blocking: []v1beta1.ObjectRef{blocking}}
	gate.References = double
	judged, refs, err = gate.CommitRelease(ctx, component, withdraw)
	if err != nil || !judged || withdrawn {
		t.Fatalf("blocked commit = judged %v err %v withdrawn %v", judged, err, withdrawn)
	}
	if len(refs) != 1 || refs[0].Name != "vol" || refs[0].Kind != "Volume" {
		t.Fatalf("blocking refs = %+v, want the referrer translated", refs)
	}
	if !reflect.DeepEqual(double.seen, double.stored) {
		t.Fatalf("stored callback returned %+v, want %+v", double.seen, double.stored)
	}

	double = &gateReferenceGate{}
	gate.References = double
	judged, refs, err = gate.CommitRelease(ctx, component, withdraw)
	if err != nil || !judged || !withdrawn || len(refs) != 0 || double.releaseRuns != 1 {
		t.Fatalf("clear commit = judged %v refs %+v err %v withdrawn %v runs %d", judged, refs, err, withdrawn, double.releaseRuns)
	}

	double = &gateReferenceGate{releaseErr: errors.New("gate unavailable")}
	gate.References = double
	judged, _, err = gate.CommitRelease(ctx, component, withdraw)
	if !judged || err == nil || !strings.Contains(err.Error(), "gate unavailable") {
		t.Fatalf("failed commit = judged %v err %v, want the gate's error reported", judged, err)
	}
}

// KOSD-TC-111 / KOSD-C-102: finishing a release withdraws the registration, writes the
// abandonment manifest, releases the finalizer and consumes the action record.
func TestGateFinishRelease__records_the_data_and_consumes_the_record(t *testing.T) {
	uid := types.UID("uid-release")
	class := ObjectClass{
		Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
		Versions: []string{"v1"}, Namespaced: true,
	}
	registered := Registered{
		Identifier:    "demo.broken",
		Contributions: Contributions{ObjectClasses: []ObjectClass{class}},
	}
	widget := gateObject(gateBaseGroup, "v1", "Widget", gateNamespace, "kept-one",
		map[string]any{markers.ManagedBy: write.ManagedByValue}, nil)
	provider := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Provider",
		"metadata": map[string]any{
			"name":   "broken",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue, markers.OwnerUID: string(uid)},
		},
		"spec": map[string]any{"componentRef": "broken"},
	}}
	client, gate := newDeprovisionGate(t, MemoryArtifacts{},
		gateComponent("broken", string(uid), "", "", false, ComponentFinalizer),
		widget, provider, gateInventory(t, uid, registered), gateReleaseRecord(t, uid),
	)

	if err := gate.FinishRelease(context.Background(), gateStoredComponent(t, client, "broken")); err != nil {
		t.Fatalf("finish release: %v", err)
	}
	if stored := gateStoredComponent(t, client, "broken"); hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the released component kept the gate finalizer")
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ContributionName(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the inventory survived the release (err %v)", err)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the consumed action record survived (err %v)", err)
	}
	storedProvider, err := client.Resource(installProviderResource).Get(context.Background(), "broken", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the provider: %v", err)
	}
	spec, _, _ := unstructured.NestedMap(storedProvider.Object, "spec")
	if !reflect.DeepEqual(spec, map[string]any{"componentRef": ""}) {
		t.Fatalf("provider spec = %+v, want the registration withdrawn", spec)
	}
	manifest, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the abandonment manifest: %v", err)
	}
	encoded, _, _ := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	residuals, err := DecodeResiduals(encoded)
	if err != nil {
		t.Fatalf("decode the abandonment manifest: %v", err)
	}
	want := []Residual{{
		Object:      v1beta1.ObjectRef{Group: gateBaseGroup, Version: "v1", Kind: "Widget", Namespace: gateNamespace, Name: "kept-one"},
		Disposition: ResidualRetained,
	}}
	if !reflect.DeepEqual(residuals, want) {
		t.Fatalf("manifest = %+v, want every object retained", residuals)
	}
}

// KOSD-TC-111 / KOSD-C-102: a refused release writes the reason that matches
// what refused it.
func TestGateNoteReleaseBlocked__writes_the_reason_that_refused_the_release(t *testing.T) {
	client, gate := newDeprovisionGate(t, MemoryArtifacts{},
		gateComponent("base", "uid-base", "", "", true, ComponentFinalizer))
	ctx := context.Background()
	component := gateStoredComponent(t, client, "base")

	refs := []write.Ref{{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "SystemComponent", Name: "consumer"}}
	if err := gate.NoteReleaseBlocked(ctx, component, refs, errors.New("unreadable")); err != nil {
		t.Fatalf("note a referrer block: %v", err)
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonDeprovisionBlocked || !strings.Contains(condition.Message, "consumer") {
		t.Fatalf("referrer block = %+v", condition)
	}

	if err := gate.NoteReleaseBlocked(ctx, component, nil, errors.New("declaration names no identifier")); err != nil {
		t.Fatalf("note an unreadable block: %v", err)
	}
	condition = gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonDeclarationUnreadable ||
		!strings.Contains(condition.Message, "declaration names no identifier") {
		t.Fatalf("unreadable block = %+v", condition)
	}
}

// KOSD-TC-110 / KOSD-C-06 / KOSD-C-48: the gate keeps its finalizer on a live component and
// drops a block that no longer holds without losing the rest of the status.
func TestGateReconcile__keeps_the_finalizer_and_drops_a_stale_block(t *testing.T) {
	component := gateComponent("base", "uid-base", "", "", false, "example.test/hold")
	if err := unstructured.SetNestedMap(component.Object, map[string]any{
		"phase": PhaseReady,
		"conditions": []any{map[string]any{
			"type": ConditionDeprovisionBlocked, "status": string(metav1.ConditionTrue), "reason": ReasonDeprovisionBlocked,
		}},
	}, "status"); err != nil {
		t.Fatalf("seed the stored status: %v", err)
	}
	client, gate := newDeprovisionGate(t, MemoryArtifacts{}, component)

	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(blocked) != 0 || len(releases) != 0 {
		t.Fatalf("blocked = %+v, releases = %+v, want a live component held by nothing", blocked, releases)
	}
	stored := gateStoredComponent(t, client, "base")
	if !hasFinalizer(stored, ComponentFinalizer) || !hasFinalizer(stored, "example.test/hold") {
		t.Fatalf("finalizers = %v, want the gate's and the existing one", stored.GetFinalizers())
	}
	if condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked); condition != nil {
		t.Fatalf("stale block survived: %+v", condition)
	}
	phase, _, err := unstructured.NestedString(stored.Object, "status", "phase")
	if err != nil || phase != PhaseReady {
		t.Fatalf("status.phase = %q (err %v), want the other writer's value kept", phase, err)
	}
}

// KOSD-TC-111 / KOSD-C-02 / KOSD-C-48: an unmanaged component and a deletion that began
// before the gate observed the finalizer are both left alone, and a pending
// deletion the gate cannot read fails the round instead of guessing.
func TestGateReconcile__leaves_what_it_cannot_judge_alone(t *testing.T) {
	unmanaged := gateComponent("adopted", "uid-adopted", "", "", false)
	unmanaged.SetLabels(map[string]string{markers.Declined: "true"})
	client, gate := newDeprovisionGate(t, MemoryArtifacts{},
		unmanaged,
		gateComponent("vanish", "uid-vanish", "", "", true),
	)
	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(blocked) != 0 || len(releases) != 0 {
		t.Fatalf("blocked = %+v, releases = %+v", blocked, releases)
	}
	if stored := gateStoredComponent(t, client, "adopted"); len(stored.GetFinalizers()) != 0 {
		t.Fatalf("the unmanaged component gained finalizers: %v", stored.GetFinalizers())
	}
	if stored := gateStoredComponent(t, client, "vanish"); len(stored.GetFinalizers()) != 0 {
		t.Fatalf("a deleting component gained a finalizer the API server refuses: %v", stored.GetFinalizers())
	}
	if condition := gateCondition(gateConditions(t, client, "vanish"), ConditionDeprovisionBlocked); condition != nil {
		t.Fatalf("the gate claimed a block it cannot hold: %+v", condition)
	}

	if _, _, err := (&Gate{}).Reconcile(context.Background()); err == nil {
		t.Fatal("a gate without a client or writer reported success")
	}
	unreadable := gateArtifactslessGate(t, gateComponent("late", "uid-late", "test://late", "digest", true, ComponentFinalizer))
	if _, _, err := unreadable.Reconcile(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "cannot read package declarations") {
		t.Fatalf("unreadable gate error = %v, want the unreadable package named", err)
	}
}

// gateArtifactslessGate builds a gate over one component without an artifact
// source, which a pending deletion cannot do without.
func gateArtifactslessGate(t *testing.T, component *unstructured.Unstructured) *Gate {
	t.Helper()
	_, gate := newDeprovisionGate(t, MemoryArtifacts{}, component)
	gate.Artifacts = nil
	return gate
}

// KOSD-TC-111 / KOSD-C-29 / KOSD-C-48: the dependent list is ordered, deduplicated and
// rendered namespace-qualified, and the held names are exposed to the pass.
func TestGateHelpers__order_name_and_collect_the_dependents(t *testing.T) {
	version := v1beta1.GroupVersion.Version
	refs := []write.Ref{
		{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "b"},
		{Group: api.Group, Version: version, Kind: "Endpoint", Namespace: "apps", Name: "a"},
		{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "b"},
	}
	ordered := orderedRefs(refs)
	want := []write.Ref{
		{Group: api.Group, Version: version, Kind: "Endpoint", Namespace: "apps", Name: "a"},
		{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "b"},
	}
	if !reflect.DeepEqual(ordered, want) {
		t.Fatalf("ordered = %+v, want %+v", ordered, want)
	}
	if got := namesOf(ordered); got != "apps/a, b" {
		t.Fatalf("names = %q, want the namespace-qualified list", got)
	}
	held := BlockedNames([]Blocked{{Name: "one"}, {Name: "two"}})
	if !reflect.DeepEqual(held, map[string]bool{"one": true, "two": true}) {
		t.Fatalf("blocked names = %v", held)
	}
	if names := BlockedNames(nil); len(names) != 0 {
		t.Fatalf("blocked names without a block = %v", names)
	}
}

// KOSD-TC-111 / KOSD-C-46: endpoints are indexed by the component each of them depends on.
func TestDependentsOf__indexes_each_endpoint_by_its_component(t *testing.T) {
	version := v1beta1.GroupVersion.Version
	endpoints := []*unstructured.Unstructured{
		gateObject(api.Group, version, "Endpoint", "apps", "route", nil, map[string]any{
			"auth": map[string]any{"providerRef": "base"},
		}),
		gateObject(api.Group, version, "Endpoint", "apps", "other", nil, map[string]any{
			"tls": map[string]any{"issuerRef": "issuer"},
		}),
		gateObject(api.Group, version, "Endpoint", "apps", "same", nil, map[string]any{
			"auth": map[string]any{"providerRef": "base"},
		}),
	}
	dependents := dependentsOf(endpoints)
	want := []write.Ref{
		{Group: api.Group, Version: version, Kind: "Endpoint", Namespace: "apps", Name: "route"},
		{Group: api.Group, Version: version, Kind: "Endpoint", Namespace: "apps", Name: "same"},
	}
	if !reflect.DeepEqual(dependents["base"], want) {
		t.Fatalf("base dependents = %+v, want %+v", dependents["base"], want)
	}
	if got := dependents["issuer"]; len(got) != 1 || got[0].Name != "other" {
		t.Fatalf("issuer dependents = %+v", got)
	}
}

// KOSD-TC-111 / KOSD-C-102: the control plane accepts the release only when the
// component is deleting, its declaration cannot be read, and no known or
// unknown dependent holds it.
func TestGateJudgeRelease__accepts_a_never_served_release_and_refuses_unknown_peers(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	_, gate := newDeprovisionGate(t, artifacts,
		gateComponent("probe", "uid-probe", "test://missing", "", true, ComponentFinalizer),
	)
	verdict, err := gate.JudgeRelease(context.Background(), "probe")
	if err != nil {
		t.Fatalf("judge the release: %v", err)
	}
	if !verdict.Accepted {
		t.Fatalf("verdict = %+v, want the release accepted for a never-served component", verdict)
	}

	// A live component whose edges no record answers may depend on the target:
	// the release stays refused and names it.
	_, gate = newDeprovisionGate(t, artifacts,
		gateComponent("probe", "uid-probe", "test://missing", "", true, ComponentFinalizer),
		gateComponent("peer", "uid-peer", "test://peer", "", false),
	)
	verdict, err = gate.JudgeRelease(context.Background(), "probe")
	if err != nil {
		t.Fatalf("judge the release with an unknown peer: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedDependents {
		t.Fatalf("verdict = %+v, want the unknown peer refused as a dependent", verdict)
	}
	named := false
	for _, dependent := range verdict.Dependents {
		if dependent.Kind == "SystemComponent" && dependent.Name == "peer" {
			named = true
		}
	}
	if !named {
		t.Fatalf("dependents = %+v, want the unknown peer named", verdict.Dependents)
	}

	// A readable declaration refuses the action outright.
	content, digest, err := Pack(Declaration{Identifier: "example.readable", Version: "1.0.0", APIGroup: "readable.example.test"}, nil)
	if err != nil {
		t.Fatalf("pack the readable declaration: %v", err)
	}
	artifacts["test://readable"] = content
	_, gate = newDeprovisionGate(t, artifacts,
		gateComponent("readable", "uid-readable", "test://readable", digest, true, ComponentFinalizer),
	)
	verdict, err = gate.JudgeRelease(context.Background(), "readable")
	if err != nil {
		t.Fatalf("judge the readable release: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedReadable {
		t.Fatalf("verdict = %+v, want the readable declaration refused", verdict)
	}
}
