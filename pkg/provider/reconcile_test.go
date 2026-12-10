package provider

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/conformance"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// providerGVRs is every class a provider round reads or writes, with the list
// kind the fake tracker needs to answer a LIST.
var providerGVRs = map[schema.GroupVersionResource]string{
	{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}:              "ProviderList",
	{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applicationdefinitions"}: "ApplicationDefinitionList",
	{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}:           "ApplicationList",
	{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints"}:              "EndpointList",
	{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "volumes"}:                "VolumeList",
	{Group: "", Version: "v1", Resource: "persistentvolumeclaims"}:                                "PersistentVolumeClaimList",
	{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}:                          "StorageClassList",
}

// providerScheme registers every kind the fake tracker may return.
func providerScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	for gvr, listKind := range providerGVRs {
		gvk := gvr.GroupVersion().WithKind(strings.TrimSuffix(listKind, "List"))
		if !scheme.Recognizes(gvk) {
			scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		}
		listGVK := gvr.GroupVersion().WithKind(listKind)
		if !scheme.Recognizes(listGVK) {
			scheme.AddKnownTypeWithName(listGVK, &unstructured.UnstructuredList{})
		}
	}
	return scheme
}

// providerWriter returns a write path over one fake cluster that resolves every
// class the validator reads.
func providerWriter(t *testing.T, objects ...runtime.Object) (*dynamicfake.FakeDynamicClient, *write.Writer) {
	t.Helper()
	// The default fake tracker cannot evaluate a server-side apply; the
	// field-managed one is the fake's supported apply path, so a round is
	// observed against real field ownership.
	scheme := providerScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, providerGVRs)
	tracker := clienttesting.NewFieldManagedObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder(), managedfields.NewDeducedTypeConverter())
	for _, object := range objects {
		if err := tracker.Add(object); err != nil {
			t.Fatalf("seed the fake cluster with %T: %v", object, err)
		}
	}
	client.PrependReactor("*", "*", clienttesting.ObjectReaction(tracker))
	resources := map[schema.GroupKind]string{}
	for _, kind := range []string{"Application", "ApplicationDefinition", "Endpoint", "Provider", "Volume"} {
		name, ok := api.ResourceName(kind)
		if !ok {
			t.Fatalf("api.ResourceName(%q) is unknown", kind)
		}
		resources[schema.GroupKind{Group: api.Group, Kind: kind}] = name
	}
	return client, &write.Writer{Dynamic: client, Resources: resources}
}

// providerObject renders one stored provider.
func providerObject(name string, spec v1beta1.ProviderSpec, status *v1beta1.ProviderStatus) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Provider",
		"metadata": map[string]any{
			"name":   name,
			"uid":    string(types.UID("uid-" + name)),
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
	}}
	if raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&spec); err == nil {
		object.Object["spec"] = raw
	}
	if status != nil {
		if raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(status); err == nil {
			object.Object["status"] = raw
		}
	}
	return object
}

// registeredStatus is a status a previous round wrote: the effective set is in
// service because a condition exists.
func registeredStatus(capabilities ...v1beta1.ProviderCapability) *v1beta1.ProviderStatus {
	return &v1beta1.ProviderStatus{
		ObjectStatus: v1beta1.ObjectStatus{Conditions: []metav1.Condition{{
			Type: ConditionRegistered, Status: metav1.ConditionTrue, Reason: ReasonRegistered,
			LastTransitionTime: metav1.NewTime(time.Now()),
		}}},
		EffectiveCapabilities: capabilities,
	}
}

// storedStatus decodes the status of the provider the fake cluster holds.
func storedStatus(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) v1beta1.ProviderStatus {
	t.Helper()
	object, err := client.Resource(providerResource).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider %s: %v", name, err)
	}
	status, err := providerStatusOf(object)
	if err != nil {
		t.Fatalf("decode provider %s status: %v", name, err)
	}
	return status
}

// providerResource is where the fake cluster holds the Provider class.
var providerResource = schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}

// applyStatus seeds the status a previous round wrote, under the validator's own
// field manager, so the next apply merges against the manager production uses.
func applyStatus(t *testing.T, writer *write.Writer, name string, status v1beta1.ProviderStatus) {
	t.Helper()
	document, err := statusDocument(name, status)
	if err != nil {
		t.Fatalf("render the previous status of %s: %v", name, err)
	}
	if _, err := writer.Apply(context.Background(), write.SubjectValidator, write.Session{}, write.PartStatus, document); err != nil {
		t.Fatalf("seed the previous status of %s: %v", name, err)
	}
}

// conditionOf reads one condition the validator owns.
func conditionOf(t *testing.T, status v1beta1.ProviderStatus, conditionType string) metav1.Condition {
	t.Helper()
	for _, condition := range status.Conditions {
		if condition.Type == conditionType {
			return condition
		}
	}
	t.Fatalf("provider status carries no %s condition: %+v", conditionType, status.Conditions)
	return metav1.Condition{}
}

// capability renders one registered capability whose digest matches the
// distribution's case set (C-09, C-10).
func capability(t *testing.T, distribution *conformance.Distribution, name, version, caseSet string) v1beta1.ProviderCapability {
	t.Helper()
	digest, found := distribution.Digest(caseSet)
	if !found {
		t.Fatalf("the distribution ships no case set %q", caseSet)
	}
	return v1beta1.ProviderCapability{
		Name:          name,
		Version:       version,
		Scope:         v1beta1.CapabilityScopeCluster,
		CaseSet:       caseSet,
		CaseSetDigest: digest,
	}
}

// TestReconcile__registers_and_verifies_a_provider_over_the_distribution_case_set
// covers KOSD-TC-38 / KOSD-AC-19: a valid registration is accepted, the KOS-run
// case set verifies the capability, and the five C-47 conditions plus the Ready
// aggregate are written.
func TestReconcile__registers_and_verifies_a_provider_over_the_distribution_case_set(t *testing.T) {
	distribution := conformance.Standard()
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef:   "builtin-storage",
		Version:        "1.0.0",
		StorageClasses: []string{"local-path"},
		Capabilities: []v1beta1.ProviderCapability{
			capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1"),
		},
	}, nil)
	client, writer := providerWriter(t, object)
	reconciler := NewReconciler(writer, Options{
		Distribution: distribution,
		Targets:      conformance.MapTargets{"builtin-storage": conformance.TargetFunc(func(context.Context, string, string, string) error { return nil })},
	})

	result, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.RequeueAfter != DefaultResync {
		t.Fatalf("requeue = %v, want the settled %v", result.RequeueAfter, DefaultResync)
	}

	stored, err := client.Resource(providerResource).Get(context.Background(), "builtin-storage", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored provider: %v", err)
	}
	if !hasFinalizer(stored) {
		t.Fatal("the validator did not gate the provider with its deletion finalizer")
	}

	status := storedStatus(t, client, "builtin-storage")
	if status.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q, want Healthy", status.Health.State)
	}
	for _, expected := range []struct {
		conditionType string
		hold          bool
		reason        string
	}{
		{ConditionRegistered, true, ReasonRegistered},
		{ConditionVerified, true, conformance.ReasonVerified},
		{ConditionUpgradeBlocked, false, ReasonNoWithdrawal},
		{ConditionReady, true, ReasonReady},
		{ConditionDeprovisionBlocked, false, ReasonNoDependents},
	} {
		condition := conditionOf(t, status, expected.conditionType)
		want := metav1.ConditionFalse
		if expected.hold {
			want = metav1.ConditionTrue
		}
		if condition.Status != want || condition.Reason != expected.reason {
			t.Fatalf("%s = %s/%s, want %s/%s", expected.conditionType, condition.Status, condition.Reason, want, expected.reason)
		}
	}
	if len(status.Capabilities) != 1 || len(status.EffectiveCapabilities) != 1 {
		t.Fatalf("capabilities = %v, effective = %v, want one of each", status.Capabilities, status.EffectiveCapabilities)
	}
	resultEntry := status.Capabilities[0]
	if resultEntry.State != conformance.StateVerified || resultEntry.Source != conformance.SourceKOS {
		t.Fatalf("capability result = %s/%s, want %s/%s", resultEntry.State, resultEntry.Source, conformance.StateVerified, conformance.SourceKOS)
	}
}

// TestReconcile__keeps_the_published_effective_set_when_the_registration_is_refused
// covers KOSD-TC-42 / KOSD-AC-20: a refused registration does not replace what
// the provider already serves, and the provider is Unavailable rather than
// half-registered.
func TestReconcile__keeps_the_published_effective_set_when_the_registration_is_refused(t *testing.T) {
	distribution := conformance.Standard()
	published := capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1")
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		// No owning component: C-09 refuses the registration.
		Version:      "1.0.0",
		Capabilities: []v1beta1.ProviderCapability{published},
	}, nil)
	client, writer := providerWriter(t, object)
	applyStatus(t, writer, "builtin-storage", *registeredStatus(published))
	reconciler := NewReconciler(writer, Options{Distribution: distribution})

	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	status := storedStatus(t, client, "builtin-storage")
	if condition := conditionOf(t, status, ConditionRegistered); condition.Status != metav1.ConditionFalse || condition.Reason != ReasonInvalidRegistration {
		t.Fatalf("Registered = %s/%s, want False/%s", condition.Status, condition.Reason, ReasonInvalidRegistration)
	}
	if condition := conditionOf(t, status, ConditionReady); condition.Status != metav1.ConditionFalse {
		t.Fatalf("a refused registration reported Ready: %s", condition.Status)
	}
	if status.Health.State != v1beta1.HealthStateUnavailable {
		t.Fatalf("health = %q, want Unavailable", status.Health.State)
	}
	if len(status.EffectiveCapabilities) != 1 || status.EffectiveCapabilities[0].Name != "storage.volume" {
		t.Fatalf("effective capabilities = %v, want the published %v", status.EffectiveCapabilities, published)
	}
}

// TestReconcile__blocks_a_withdrawal_that_an_application_definition_still_requires
// covers KOSD-TC-42 / KOSD-AC-20: dropping a capability a definition requires
// refuses the upgrade, keeps the old set in service, and names every referrer.
func TestReconcile__blocks_a_withdrawal_that_an_application_definition_still_requires(t *testing.T) {
	distribution := conformance.Standard()
	published := capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1")
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef: "builtin-storage",
		Version:      "2.0.0",
	}, nil)
	requiring := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "shop"},
		"spec": map[string]any{"requires": []any{
			map[string]any{"name": "storage.volume", "version": "v1"},
		}},
	}}
	// A definition that requires another version is not a referrer: the edge is
	// per capability version (C-48).
	other := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "billing"},
		"spec": map[string]any{"requires": []any{
			map[string]any{"name": "storage.volume", "version": "v2"},
		}},
	}}
	installed := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "apps"},
		"spec":       map[string]any{"definitionRef": "shop"},
	}}
	fromOther := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Application",
		"metadata":   map[string]any{"name": "billing", "namespace": "apps"},
		"spec":       map[string]any{"definitionRef": "billing"},
	}}
	client, writer := providerWriter(t, object, requiring, other, installed, fromOther)
	applyStatus(t, writer, "builtin-storage", *registeredStatus(published))
	reconciler := NewReconciler(writer, Options{Distribution: distribution})

	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	status := storedStatus(t, client, "builtin-storage")
	blocked := conditionOf(t, status, ConditionUpgradeBlocked)
	if blocked.Status != metav1.ConditionTrue || blocked.Reason != ReasonWithdrawn {
		t.Fatalf("UpgradeBlocked = %s/%s, want True/%s", blocked.Status, blocked.Reason, ReasonWithdrawn)
	}
	if condition := conditionOf(t, status, ConditionReady); condition.Status != metav1.ConditionFalse || condition.Reason != ReasonWithdrawn {
		t.Fatalf("Ready = %s/%s, want False/%s", condition.Status, condition.Reason, ReasonWithdrawn)
	}
	if len(status.EffectiveCapabilities) != 1 || status.EffectiveCapabilities[0].Version != "v1" {
		t.Fatalf("effective capabilities = %v, want the v1 set still in service", status.EffectiveCapabilities)
	}
	if len(status.References) != 2 {
		t.Fatalf("references = %v, want the definition and its installed application", status.References)
	}
	if status.References[0].Kind != "Application" || status.References[0].Name != "shop" {
		t.Fatalf("references[0] = %+v, want Application apps/shop", status.References[0])
	}
	if status.References[1].Kind != "ApplicationDefinition" || status.References[1].Name != "shop" {
		t.Fatalf("references[1] = %+v, want ApplicationDefinition shop", status.References[1])
	}
}

// TestReconcile__a_provider_without_capabilities_is_ready covers KOSD-TC-38 /
// KOSD-AC-19's empty case: a component that contributes no capability still
// registers, and the empty registration is Verified and Ready.
func TestReconcile__a_provider_without_capabilities_is_ready(t *testing.T) {
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef: "builtin-storage",
		Version:      "1.0.0",
	}, nil)
	client, writer := providerWriter(t, object)
	reconciler := NewReconciler(writer, Options{})
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	status := storedStatus(t, client, "builtin-storage")
	if condition := conditionOf(t, status, ConditionRegistered); condition.Status != metav1.ConditionTrue {
		t.Fatalf("Registered = %s, want True", condition.Status)
	}
	if condition := conditionOf(t, status, ConditionVerified); condition.Status != metav1.ConditionTrue || condition.Reason != ReasonNoCapabilities {
		t.Fatalf("Verified = %s/%s, want True/%s", condition.Status, condition.Reason, ReasonNoCapabilities)
	}
	if condition := conditionOf(t, status, ConditionReady); condition.Status != metav1.ConditionTrue {
		t.Fatalf("Ready = %s, want True without a capability to run", condition.Status)
	}
	if len(status.Capabilities) != 0 {
		t.Fatalf("capabilities = %v, want none", status.Capabilities)
	}
}

// TestReconcile__registers_two_versions_of_one_capability covers KOSD-TC-38 /
// KOSD-AC-19's version rule (C-09): one provider may register two versions of a
// capability at once, and both appear in the status.
func TestReconcile__registers_two_versions_of_one_capability(t *testing.T) {
	distribution := conformance.Standard()
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef:   "builtin-storage",
		Version:        "1.0.0",
		StorageClasses: []string{"local-path"},
		Capabilities: []v1beta1.ProviderCapability{
			capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1"),
			capability(t, distribution, "storage.volume", "v2", "kos/conformance/storage-volume-v1"),
		},
	}, nil)
	client, writer := providerWriter(t, object)
	reconciler := NewReconciler(writer, Options{})
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	status := storedStatus(t, client, "builtin-storage")
	if condition := conditionOf(t, status, ConditionRegistered); condition.Status != metav1.ConditionTrue {
		t.Fatalf("Registered = %s, want True for two versions of one capability", condition.Status)
	}
	versions := map[string]bool{}
	for _, result := range status.Capabilities {
		versions[result.Name+"@"+result.Version] = true
	}
	for _, version := range []string{"storage.volume@v1", "storage.volume@v2"} {
		if !versions[version] {
			t.Fatalf("status capabilities = %v, want %s", versions, version)
		}
	}
	if len(status.EffectiveCapabilities) != 2 {
		t.Fatalf("effective capabilities = %v, want both versions", status.EffectiveCapabilities)
	}
}

// TestReconcile__a_failing_case_degrades_the_capability covers KOSD-TC-39 /
// KOSD-AC-19: a case set that fails in part leaves the capability Degraded,
// lists every failed case, and keeps the provider from Ready.
func TestReconcile__a_failing_case_degrades_the_capability(t *testing.T) {
	distribution := conformance.Standard()
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef:   "builtin-storage",
		Version:        "1.0.0",
		StorageClasses: []string{"local-path"},
		Capabilities: []v1beta1.ProviderCapability{
			capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1"),
		},
	}, nil)
	client, writer := providerWriter(t, object)
	reconciler := NewReconciler(writer, Options{
		Distribution: distribution,
		Targets: conformance.MapTargets{"builtin-storage": conformance.TargetFunc(func(_ context.Context, _, _, caseID string) error {
			if caseID == "volume.expand" {
				return errors.New("the volume did not expand online")
			}
			return nil
		})},
	})
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	status := storedStatus(t, client, "builtin-storage")
	if len(status.Capabilities) != 1 {
		t.Fatalf("capabilities = %v, want one result", status.Capabilities)
	}
	result := status.Capabilities[0]
	if result.State != conformance.StateDegraded || result.Reason != conformance.ReasonCasesFailed {
		t.Fatalf("capability = %s/%s, want %s/%s", result.State, result.Reason, conformance.StateDegraded, conformance.ReasonCasesFailed)
	}
	if len(result.FailedCases) != 1 || result.FailedCases[0] != "volume.expand" {
		t.Fatalf("failed cases = %v, want [volume.expand]", result.FailedCases)
	}
	verified := conditionOf(t, status, ConditionVerified)
	if verified.Status != metav1.ConditionFalse || verified.Reason != conformance.ReasonCasesFailed {
		t.Fatalf("Verified = %s/%s, want False/%s", verified.Status, verified.Reason, conformance.ReasonCasesFailed)
	}
	if condition := conditionOf(t, status, ConditionReady); condition.Status != metav1.ConditionFalse || condition.Reason != conformance.ReasonCasesFailed {
		t.Fatalf("Ready = %s/%s, want False/%s", condition.Status, condition.Reason, conformance.ReasonCasesFailed)
	}
	if status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("health = %q, want Degraded", status.Health.State)
	}
}

// TestReconcile__a_self_report_does_not_verify_the_capability covers KOSD-TC-40 /
// KOSD-AC-19: the provider's own report is a declaration, so the capability stays
// Unverified, its report is listed, and the provider is not Ready.
func TestReconcile__a_self_report_does_not_verify_the_capability(t *testing.T) {
	distribution := conformance.Standard()
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef:   "builtin-storage",
		Version:        "1.0.0",
		StorageClasses: []string{"local-path"},
		Capabilities: []v1beta1.ProviderCapability{
			capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1"),
		},
		SelfReported: []v1beta1.ProviderSelfReport{
			{Capability: "storage.volume", Version: "v1", FailedCases: []string{"volume.expand"}},
		},
	}, nil)
	client, writer := providerWriter(t, object)
	// No target: the kernel runs no case set, so only the declaration exists.
	reconciler := NewReconciler(writer, Options{Distribution: distribution})
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	status := storedStatus(t, client, "builtin-storage")
	if len(status.Capabilities) != 1 {
		t.Fatalf("capabilities = %v, want one result", status.Capabilities)
	}
	result := status.Capabilities[0]
	if result.State != conformance.StateUnverified || result.Source != conformance.SourceSelfReported {
		t.Fatalf("capability = %s/%s, want %s/%s", result.State, result.Source, conformance.StateUnverified, conformance.SourceSelfReported)
	}
	if len(result.FailedCases) != 1 || result.FailedCases[0] != "volume.expand" {
		t.Fatalf("failed cases = %v, want the provider's own report", result.FailedCases)
	}
	verified := conditionOf(t, status, ConditionVerified)
	if verified.Status != metav1.ConditionFalse || verified.Reason != conformance.ReasonSelfReported {
		t.Fatalf("Verified = %s/%s, want False/%s", verified.Status, verified.Reason, conformance.ReasonSelfReported)
	}
	if condition := conditionOf(t, status, ConditionReady); condition.Status != metav1.ConditionFalse {
		t.Fatalf("Ready = %s, want False", condition.Status)
	}
}

// TestReconcile__keeps_a_deleting_provider_while_a_dependent_object_remains
// covers KOSD-TC-41 / KOSD-AC-21: the deletion gate lists the endpoint, the
// claim and the volumes that resolve to the provider's backend, and keeps the
// provider in place.
func TestReconcile__keeps_a_deleting_provider_while_a_dependent_object_remains(t *testing.T) {
	distribution := conformance.Standard()
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef:   "builtin-storage",
		Version:        "1.0.0",
		StorageClasses: []string{"local-path"},
	}, nil)
	object.SetFinalizers([]string{Finalizer})
	now := metav1.NewTime(time.Now())
	object.SetDeletionTimestamp(&now)

	storageClass := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion":  "storage.k8s.io/v1",
		"kind":        "StorageClass",
		"metadata":    map[string]any{"name": "local-path"},
		"provisioner": "kos.test/local-path",
	}}
	// The endpoint names the provider as its certificate issuer and its auth
	// provider; it is one dependent, not two (C-46).
	endpoint := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Endpoint",
		"metadata":   map[string]any{"name": "public", "namespace": "apps"},
		"spec": map[string]any{
			"tls":  map[string]any{"issuerRef": "builtin-storage"},
			"auth": map[string]any{"providerRef": "builtin-storage"},
		},
	}}
	// A volume bound through another class on the same backend is a dependent
	// through the C-38 edge, not only through the class name.
	resolved := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "other", "namespace": "apps"},
		"status":     map[string]any{"provider": map[string]any{"name": "kos.test/local-path"}},
	}}
	// The claim is bound by the KOS volume of the same name, so the dependent is
	// the volume C-38 binds it to.
	claimVolume := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
	}}
	bound := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"storageClassName": "local-path"},
	}}
	// A claim without a volume object is itself the dependent.
	raw := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]any{"name": "raw", "namespace": "apps"},
		"spec":       map[string]any{"storageClassName": "local-path"},
	}}
	client, writer := providerWriter(t, object, storageClass, endpoint, resolved, claimVolume, bound, raw)
	applyStatus(t, writer, "builtin-storage", *registeredStatus(capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1")))
	reconciler := NewReconciler(writer, Options{Distribution: distribution})

	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	stored, err := client.Resource(providerResource).Get(context.Background(), "builtin-storage", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored provider: %v", err)
	}
	if !hasFinalizer(stored) {
		t.Fatal("the finalizer was released while dependents remain")
	}
	status := storedStatus(t, client, "builtin-storage")
	blocked := conditionOf(t, status, ConditionDeprovisionBlocked)
	if blocked.Status != metav1.ConditionTrue || blocked.Reason != ReasonDependents {
		t.Fatalf("DeprovisionBlocked = %s/%s, want True/%s", blocked.Status, blocked.Reason, ReasonDependents)
	}
	want := []v1beta1.ObjectRef{
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Endpoint", Namespace: "apps", Name: "public"},
		{Kind: "PersistentVolumeClaim", Version: "v1", Namespace: "apps", Name: "raw"},
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "apps", Name: "data"},
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "apps", Name: "other"},
	}
	if len(status.Dependents) != len(want) {
		t.Fatalf("dependents = %v, want %v", status.Dependents, want)
	}
	for index := range want {
		if status.Dependents[index] != want[index] {
			t.Fatalf("dependents[%d] = %+v, want %+v", index, status.Dependents[index], want[index])
		}
	}
}

// TestReconcile__releases_the_deletion_gate_when_no_dependent_remains covers
// KOSD-TC-41 / KOSD-AC-21: with nothing left to depend on it, the provider's
// finalizer is removed so the API server can delete it.
func TestReconcile__releases_the_deletion_gate_when_no_dependent_remains(t *testing.T) {
	object := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef: "builtin-storage",
		Version:      "1.0.0",
	}, nil)
	object.SetFinalizers([]string{Finalizer})
	now := metav1.NewTime(time.Now())
	object.SetDeletionTimestamp(&now)
	client, writer := providerWriter(t, object)
	applyStatus(t, writer, "builtin-storage", *registeredStatus())
	reconciler := NewReconciler(writer, Options{})

	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	stored, err := client.Resource(providerResource).Get(context.Background(), "builtin-storage", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored provider: %v", err)
	}
	if hasFinalizer(stored) {
		t.Fatal("the deletion gate was kept although no dependent remains")
	}
}

// TestReconcile__runs_a_recreated_provider_its_own_round covers KOSD-TC-38 /
// KOSD-AC-19: the round cache belongs to one object, so a re-created provider
// under the same name runs its case set again instead of inheriting the
// previous object's conclusion, while an unchanged object reuses its results.
func TestReconcile__runs_a_recreated_provider_its_own_round(t *testing.T) {
	distribution := conformance.Standard()
	run := func(name string, uid types.UID) *unstructured.Unstructured {
		object := providerObject(name, v1beta1.ProviderSpec{
			ComponentRef:   name,
			Version:        "1.0.0",
			StorageClasses: []string{"local-path"},
			Capabilities: []v1beta1.ProviderCapability{
				capability(t, distribution, "storage.volume", "v1", "kos/conformance/storage-volume-v1"),
			},
		}, nil)
		object.SetUID(uid)
		return object
	}
	cases := 0
	client, writer := providerWriter(t, run("builtin-storage", types.UID("uid-first")))
	reconciler := NewReconciler(writer, Options{
		Distribution: distribution,
		Targets: conformance.MapTargets{"builtin-storage": conformance.TargetFunc(func(context.Context, string, string, string) error {
			cases++
			return nil
		})},
	})
	ctx := context.Background()

	if _, err := reconciler.Reconcile(ctx, reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("first round: %v", err)
	}
	first := cases
	if first == 0 {
		t.Fatal("the first round ran no conformance case")
	}
	if _, err := reconciler.Reconcile(ctx, reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("second round: %v", err)
	}
	if cases != first {
		t.Fatalf("an unchanged provider replayed %d cases after %d", cases-first, first)
	}

	// A deleted object drops its cached round, so the re-created one runs again
	// even though the name and the generation are the same.
	if err := client.Resource(providerResource).Delete(ctx, "builtin-storage", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the provider: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("round after deletion: %v", err)
	}
	if _, err := client.Resource(providerResource).Create(ctx, run("builtin-storage", types.UID("uid-second")), metav1.CreateOptions{}); err != nil {
		t.Fatalf("re-create the provider: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, reconcile.Request{Kind: "Provider", Name: "builtin-storage"}); err != nil {
		t.Fatalf("round of the re-created provider: %v", err)
	}
	if cases == first {
		t.Fatal("the re-created provider inherited the previous object's conformance results")
	}
}

// TestReconcile__ignores_a_request_for_another_kind covers KOSD-TC-38's trigger
// filter: the
// validator is registered for Provider only.
func TestReconcile__ignores_a_request_for_another_kind(t *testing.T) {
	_, writer := providerWriter(t)
	reconciler := NewReconciler(writer, Options{})
	result, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Name: "shop"})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("a foreign trigger requeued after %v", result.RequeueAfter)
	}
}

// TestReconcile__reports_an_unreadable_provider_instead_of_writing_a_status
// covers KOSD-TC-38's error half: a failed read is returned to the loop, not turned into
// a status.
func TestReconcile__reports_an_unreadable_provider(t *testing.T) {
	client, writer := providerWriter(t)
	reconciler := NewReconciler(writer, Options{})
	client.PrependReactor("get", "providers", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(context.DeadlineExceeded)
	})
	_, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Provider", Name: "builtin-storage"})
	if !apierrors.IsInternalError(err) {
		t.Fatalf("an unreadable provider = %v, want the read failure reported to the loop", err)
	}
}
