package extension

import (
	"context"
	"reflect"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

const (
	retentionDataNamespace = "data"
	retentionKeepGroup     = "keep.example.test"
	retentionDropGroup     = "drop.example.test"
	retentionExternalGroup = "external.example.test"
)

// retentionListKinds lets the fake cluster list every class a retention test
// declares.
func retentionListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		{Group: retentionKeepGroup, Version: "v1", Resource: "widgets"}:                               "WidgetList",
		{Group: retentionDropGroup, Version: "v1", Resource: "gadgets"}:                               "GadgetList",
		{Group: retentionExternalGroup, Version: "v1", Resource: "externals"}:                         "ExternalList",
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}:           "ApplicationList",
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applicationdefinitions"}: "ApplicationDefinitionList",
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}:              "ProviderList",
		{Group: "", Version: "v1", Resource: "configmaps"}:                                            "ConfigMapList",
	}
}

// newRetentionCluster builds the fake cluster the retention pass writes.
func newRetentionCluster(t *testing.T, objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), retentionListKinds(), objects...)
}

// retainedObject renders one instance of a declared class.
func retainedObject(group, version, kind, name string, managed bool) *unstructured.Unstructured {
	metadata := map[string]any{"name": name, "namespace": retentionDataNamespace}
	if managed {
		metadata["labels"] = map[string]any{markers.ManagedBy: write.ManagedByValue}
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       kind,
		"metadata":   metadata,
	}}
}

// residualIndex maps one manifest entry to its disposition.
func residualIndex(t *testing.T, residuals []Residual) map[string]string {
	t.Helper()
	index := make(map[string]string, len(residuals))
	for _, entry := range residuals {
		index[entry.Object.Group+"/"+entry.Object.Kind+"/"+entry.Object.Namespace+"/"+entry.Object.Name] = entry.Disposition
	}
	return index
}

// KOSD-TC-111 / KOSD-C-29: a kept class stays and is listed, an external
// resource is only released, and an undeclared class loses its managed objects
// while objects KOS does not own stay in place.
func TestApplyRetention__settles_each_declared_data_fate(t *testing.T) {
	classes := []ObjectClass{
		{Group: retentionKeepGroup, Kind: "Widget", Resource: "widgets", Versions: []string{"v1"}, Namespaced: true},
		{Group: retentionDropGroup, Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true},
		{Group: retentionExternalGroup, Kind: "External", Resource: "externals", Versions: []string{"v1"}, Namespaced: true},
	}
	retention := []Retention{
		{Resource: "Widget", Keep: true},
		{Resource: "externals", ExternalReference: "https://external.example.test/thing"},
		{Resource: "Elsewhere", ExternalReference: "https://elsewhere.example.test/record"},
	}
	client := newRetentionCluster(t,
		retainedObject(retentionKeepGroup, "v1", "Widget", "kept-one", true),
		retainedObject(retentionDropGroup, "v1", "Gadget", "dropped-one", true),
		retainedObject(retentionDropGroup, "v1", "Gadget", "unowned-one", false),
		retainedObject(retentionExternalGroup, "v1", "External", "linked-one", true),
	)
	residuals, err := applyRetention(context.Background(), client, &write.Writer{Dynamic: client}, classes, retention)
	if err != nil {
		t.Fatalf("apply retention: %v", err)
	}
	want := map[string]string{
		retentionKeepGroup + "/Widget/" + retentionDataNamespace + "/kept-one":         ResidualRetained,
		retentionExternalGroup + "/External/" + retentionDataNamespace + "/linked-one": ResidualReleased,
		"/Elsewhere//https://elsewhere.example.test/record":                            ResidualReleased,
	}
	if got := residualIndex(t, residuals); !reflect.DeepEqual(got, want) {
		t.Fatalf("residuals = %+v, want %+v", residuals, want)
	}

	ctx := context.Background()
	if _, err := client.Resource(schema.GroupVersionResource{Group: retentionKeepGroup, Version: "v1", Resource: "widgets"}).
		Namespace(retentionDataNamespace).Get(ctx, "kept-one", metav1.GetOptions{}); err != nil {
		t.Fatalf("the kept object was deleted: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: retentionDropGroup, Version: "v1", Resource: "gadgets"}).
		Namespace(retentionDataNamespace).Get(ctx, "dropped-one", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the undeclared class's managed object survived (err %v)", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: retentionDropGroup, Version: "v1", Resource: "gadgets"}).
		Namespace(retentionDataNamespace).Get(ctx, "unowned-one", metav1.GetOptions{}); err != nil {
		t.Fatalf("the object KOS does not own was deleted: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: retentionExternalGroup, Version: "v1", Resource: "externals"}).
		Namespace(retentionDataNamespace).Get(ctx, "linked-one", metav1.GetOptions{}); err != nil {
		t.Fatalf("an external resource was deleted: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-29: a retention entry matches by the class-wide key, the class key,
// the kind or the resource, and an undeclared class is deleted.
func TestRetentionFor__matches_every_declared_class_spelling(t *testing.T) {
	class := ObjectClass{Group: "g.example.test", Kind: "Widget", Resource: "widgets"}
	cases := map[string]struct {
		entries  []Retention
		keep     bool
		external string
		declared bool
	}{
		"class wide":    {entries: []Retention{{Resource: ClassObjectClasses, Keep: true}}, keep: true, declared: true},
		"group kind":    {entries: []Retention{{Resource: "g.example.test/Widget"}}, declared: true},
		"kind":          {entries: []Retention{{Resource: "Widget", Keep: true}}, keep: true, declared: true},
		"resource":      {entries: []Retention{{Resource: "widgets", Keep: true}}, keep: true, declared: true},
		"external":      {entries: []Retention{{Resource: "widgets", ExternalReference: "https://example.test/w"}}, external: "https://example.test/w", declared: true},
		"first match":   {entries: []Retention{{Resource: "widgets", Keep: true}, {Resource: "widgets", Keep: false}}, keep: true, declared: true},
		"another class": {entries: []Retention{{Resource: "Gadget", Keep: true}}},
	}
	for name, condition := range cases {
		t.Run(name, func(t *testing.T) {
			keep, external, declared := retentionFor(condition.entries, class)
			if keep != condition.keep || external != condition.external || declared != condition.declared {
				t.Fatalf("retentionFor = %v/%q/%v, want %v/%q/%v",
					keep, external, declared, condition.keep, condition.external, condition.declared)
			}
		})
	}
}

// KOSD-TC-111 / KOSD-C-29: the manifest is written once, an empty manifest writes nothing,
// and a release under an unreadable declaration always leaves a record.
func TestWriteResiduals__writes_the_manifest_once(t *testing.T) {
	client := newRetentionCluster(t)
	writer := &write.Writer{Dynamic: client}
	ctx := context.Background()

	if err := writeResiduals(ctx, writer, api.SystemNamespace, "uid-empty", nil); err != nil {
		t.Fatalf("empty manifest: %v", err)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, ResidualName("uid-empty"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("an empty manifest was written (err %v)", err)
	}

	entries := []Residual{{
		Object:      v1beta1.ObjectRef{Group: retentionKeepGroup, Version: "v1", Kind: "Widget", Namespace: retentionDataNamespace, Name: "kept-one"},
		Disposition: ResidualRetained,
	}}
	if err := writeResiduals(ctx, writer, api.SystemNamespace, "uid-one", entries); err != nil {
		t.Fatalf("write the manifest: %v", err)
	}
	manifest, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, ResidualName("uid-one"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the manifest: %v", err)
	}
	if immutable, _, _ := unstructured.NestedBool(manifest.Object, "immutable"); !immutable {
		t.Fatal("the residual manifest is not immutable")
	}
	encoded, _, _ := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	stored, err := DecodeResiduals(encoded)
	if err != nil || !reflect.DeepEqual(stored, entries) {
		t.Fatalf("manifest entries = %+v (err %v), want %+v", stored, err, entries)
	}

	// The second write is a no-op: the manifest never changes.
	if err := writeResiduals(ctx, writer, api.SystemNamespace, "uid-one", nil); err != nil {
		t.Fatalf("second manifest write: %v", err)
	}
	again, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, ResidualName("uid-one"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the manifest again: %v", err)
	}
	secondEncoded, _, _ := unstructured.NestedString(again.Object, "data", ResidualKey)
	if secondEncoded != encoded {
		t.Fatalf("the manifest changed: %q", secondEncoded)
	}

	// A release under an unreadable declaration writes an empty manifest too.
	if err := writeResidualManifest(ctx, writer, api.SystemNamespace, "uid-release", nil); err != nil {
		t.Fatalf("empty release manifest: %v", err)
	}
	empty, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, ResidualName("uid-release"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the empty manifest: %v", err)
	}
	emptyEncoded, _, _ := unstructured.NestedString(empty.Object, "data", ResidualKey)
	if emptyEncoded != "[]" {
		t.Fatalf("empty manifest = %q, want a readable empty list", emptyEncoded)
	}
}

// KOSD-TC-111 / KOSD-C-29: the manifest value round-trips and its name is
// bound to the component UID.
func TestResidualManifest__round_trips_and_names_the_component(t *testing.T) {
	if got := ResidualName("uid-1"); got != "kos-extension-residual-uid-1" {
		t.Fatalf("residual name = %q", got)
	}
	empty, err := EncodeResiduals(nil)
	if err != nil || empty != "[]" {
		t.Fatalf("empty encoding = %q (err %v)", empty, err)
	}
	entries := []Residual{{
		Object:      v1beta1.ObjectRef{Kind: "Widget", Name: "one"},
		Disposition: ResidualReleased,
	}}
	encoded, err := EncodeResiduals(entries)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := DecodeResiduals(encoded)
	if err != nil || !reflect.DeepEqual(decoded, entries) {
		t.Fatalf("decoded = %+v (err %v), want %+v", decoded, err, entries)
	}
	if decoded, err := DecodeResiduals(""); err != nil || decoded != nil {
		t.Fatalf("empty text = %+v (err %v), want nil", decoded, err)
	}
	if _, err := DecodeResiduals("{"); err == nil || !strings.Contains(err.Error(), "decode the residual manifest") {
		t.Fatalf("invalid text error = %v, want the manifest named", err)
	}
}

// KOSD-TC-111 / KOSD-C-28 / KOSD-C-29: a component edge blocks, a capability edge blocks only
// when no other live component serves it, and a version the requirement
// refuses is no edge.
func TestComponentDependents__names_only_the_edges_the_target_meets(t *testing.T) {
	base := Loaded{
		Identifier: "demo.base", Version: "1.0.0",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "demo.base/api", Version: "v1",
		}}}},
	}
	consumer := Loaded{
		Identifier:   "demo.consumer",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "demo.base", Versions: ">=1.0"}}},
	}
	capConsumer := Loaded{
		Identifier:   "demo.cap-consumer",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: "demo.base/api", Versions: ">=v1"}}},
	}
	otherProvider := Loaded{
		Identifier: "demo.other",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "demo.base/api", Version: "v1",
		}}}},
	}

	version := v1beta1.GroupVersion.Version
	withSubstitute := map[string]Loaded{
		"base": base, "consumer": consumer, "cap-consumer": capConsumer, "other": otherProvider,
	}
	allServing := map[string]bool{"base": true, "consumer": true, "cap-consumer": true, "other": true}
	want := []write.Ref{{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "consumer"}}
	if got := componentDependents("base", withSubstitute, allServing); !reflect.DeepEqual(got, want) {
		t.Fatalf("dependents with a substitute = %+v, want only the component edge %+v", got, want)
	}

	delete(withSubstitute, "other")
	delete(allServing, "other")
	want = []write.Ref{
		{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "cap-consumer"},
		{Group: api.Group, Version: version, Kind: "SystemComponent", Name: "consumer"},
	}
	if got := componentDependents("base", withSubstitute, allServing); !reflect.DeepEqual(got, want) {
		t.Fatalf("dependents without a substitute = %+v, want %+v", got, want)
	}

	strict := consumer
	strict.Dependencies.Components = []ComponentRequirement{{Identifier: "demo.base", Versions: ">=2.0"}}
	if got := componentDependents("base", map[string]Loaded{"base": base, "consumer": strict}, map[string]bool{"base": true}); len(got) != 0 {
		t.Fatalf("dependents = %+v, want none for a version the requirement refuses", got)
	}
	if got := componentDependents("ghost", map[string]Loaded{"base": base}, map[string]bool{"base": true}); len(got) != 0 {
		t.Fatalf("dependents of a missing target = %+v", got)
	}

	// A provider whose declaration cannot be read still carries the capability in
	// its inventory; it is not serving it, so it is no substitute (C-28).
	if got := componentDependents("base", withSubstitute, map[string]bool{"base": true, "consumer": true}); len(got) != 2 {
		t.Fatalf("dependents = %+v, want the capability edge held while no substitute serves it", got)
	}
}

// KOSD-TC-111 / KOSD-C-19 / KOSD-C-29: only values at a declared reference path and naming
// the target's class count as a dependent object.
func TestObjectDependents__follows_only_declared_reference_paths(t *testing.T) {
	target := Loaded{
		Identifier: "demo.base", APIGroup: retentionKeepGroup,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: retentionKeepGroup, Kind: "Widget", Resource: "widgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}
	referrer := Loaded{
		Identifier: "demo.referrer", APIGroup: retentionDropGroup,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: retentionDropGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
			References: []Reference{{Path: "spec.widgetRef", Group: retentionKeepGroup, Kind: "Widget"}},
		}}},
	}
	value := func(group, kind, name string) map[string]any {
		return map[string]any{"apiVersion": group + "/v1", "kind": kind, "name": name}
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), retentionListKinds(),
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": retentionDropGroup + "/v1", "kind": "Gadget",
			"metadata": map[string]any{"name": "refers", "namespace": retentionDataNamespace},
			"spec":     map[string]any{"widgetRef": value(retentionKeepGroup, "Widget", "one")},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": retentionDropGroup + "/v1", "kind": "Gadget",
			"metadata": map[string]any{"name": "other-kind", "namespace": retentionDataNamespace},
			"spec":     map[string]any{"widgetRef": value(retentionKeepGroup, "Other", "one")},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": retentionDropGroup + "/v1", "kind": "Gadget",
			"metadata": map[string]any{"name": "undeclared", "namespace": retentionDataNamespace},
			"spec":     map[string]any{"otherRef": value(retentionKeepGroup, "Widget", "one")},
		}},
	)
	declarations := map[string]Loaded{"base": target, "referrer": referrer}
	dependents, err := objectDependents(context.Background(), client, "base", declarations)
	if err != nil {
		t.Fatalf("object dependents: %v", err)
	}
	want := []write.Ref{{Group: retentionDropGroup, Version: "v1", Kind: "Gadget", Namespace: retentionDataNamespace, Name: "refers"}}
	if !reflect.DeepEqual(dependents, want) {
		t.Fatalf("dependents = %+v, want %+v", dependents, want)
	}
	if got, err := objectDependents(context.Background(), client, "ghost", declarations); err != nil || len(got) != 0 {
		t.Fatalf("dependents of a missing target = %+v (err %v)", got, err)
	}
	noClasses := Loaded{Identifier: "demo.base"}
	if got, err := objectDependents(context.Background(), client, "base", map[string]Loaded{"base": noClasses}); err != nil || len(got) != 0 {
		t.Fatalf("dependents of a class-less target = %+v (err %v)", got, err)
	}
}

// KOSD-TC-111 / KOSD-C-29: an application whose definition requires the
// capability and a Provider registering it both hold the component, while its
// own Provider and a different version do not.
func TestApplicationAndProviderDependents__name_each_requirement(t *testing.T) {
	version := v1beta1.GroupVersion.Version
	target := Loaded{
		Identifier: "demo.base",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "demo.base/api", Version: "v1",
		}}}},
	}
	definition := func(name, capability, constraint string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/" + version, "kind": "ApplicationDefinition",
			"metadata": map[string]any{"name": name},
			"spec": map[string]any{"requires": []any{
				map[string]any{"name": capability, "version": constraint},
			}},
		}}
	}
	application := func(name, definitionRef string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/" + version, "kind": "Application",
			"metadata": map[string]any{"name": name, "namespace": "apps"},
			"spec":     map[string]any{"definitionRef": definitionRef},
		}}
	}
	provider := func(name, componentRef, capability, capabilityVersion string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/" + version, "kind": "Provider",
			"metadata": map[string]any{"name": name},
			"spec": map[string]any{
				"componentRef": componentRef,
				"capabilities": []any{map[string]any{"name": capability, "version": capabilityVersion}},
			},
		}}
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), retentionListKinds(),
		definition("uses-base", "demo.base/api", ">=v1"),
		definition("uses-other", "demo.other/api", "v1"),
		application("shop", "uses-base"),
		application("other-shop", "uses-other"),
		provider("other", "other", "demo.base/api", "v1"),
		provider("base", "base", "demo.base/api", "v1"),
		provider("old", "other", "demo.base/api", "v2"),
	)
	resources := map[schema.GroupKind]string{
		{Group: api.Group, Kind: "Application"}:           "applications",
		{Group: api.Group, Kind: "ApplicationDefinition"}: "applicationdefinitions",
		{Group: api.Group, Kind: "Provider"}:              "providers",
	}
	dependents, err := applicationAndProviderDependents(context.Background(), client, resources, "base", target)
	if err != nil {
		t.Fatalf("application and provider dependents: %v", err)
	}
	if len(dependents) != 2 {
		t.Fatalf("dependents = %+v, want the application and the other Provider", dependents)
	}
	if dependents[0].Kind != "Application" || dependents[0].Name != "shop" {
		t.Fatalf("first dependent = %+v, want the application", dependents[0])
	}
	if dependents[1].Kind != "Provider" || dependents[1].Name != "other" {
		t.Fatalf("second dependent = %+v, want the other registration", dependents[1])
	}

	if got, err := applicationAndProviderDependents(context.Background(), client, resources, "base", Loaded{Identifier: "demo.base"}); err != nil || len(got) != 0 {
		t.Fatalf("dependents of a capability-less target = %+v (err %v)", got, err)
	}
}

// KOSD-TC-111 / KOSD-C-29: a requirement matches only the capability name and a version the
// declared constraint admits.
func TestRequirementsMatch__admits_only_a_version_the_constraint_accepts(t *testing.T) {
	capabilities := []Capability{{Name: "demo.base/api", Version: "v1"}}
	if !requirementsMatch([]v1beta1.CapabilityRequirement{{Name: "demo.base/api", Version: ">=v1"}}, capabilities) {
		t.Fatal("a requirement the served version satisfies did not match")
	}
	if requirementsMatch([]v1beta1.CapabilityRequirement{{Name: "demo.base/api", Version: ">=v2"}}, capabilities) {
		t.Fatal("a requirement the served version refuses matched")
	}
	if requirementsMatch([]v1beta1.CapabilityRequirement{{Name: "demo.other/api", Version: "v1"}}, capabilities) {
		t.Fatal("a requirement naming another capability matched")
	}
	if requirementsMatch([]v1beta1.CapabilityRequirement{{Name: "demo.base/api", Version: "not a version"}}, capabilities) {
		t.Fatal("an unparseable requirement matched")
	}
}

// KOSD-TC-111 / KOSD-C-29: a stored registration matches the contributed capability only by
// name and version.
func TestProviderCapabilitiesMatch__matches_name_and_version(t *testing.T) {
	provider := func(entries ...map[string]any) *unstructured.Unstructured {
		list := make([]any, 0, len(entries))
		for _, entry := range entries {
			list = append(list, entry)
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"spec": map[string]any{"capabilities": list},
		}}
	}
	capabilities := []Capability{{Name: "demo.base/api", Version: "v1"}}
	if !providerCapabilitiesMatch(provider(map[string]any{"name": "other/api", "version": "v1"},
		map[string]any{"name": "demo.base/api", "version": "v1"}), capabilities) {
		t.Fatal("a registration of the served capability did not match")
	}
	if providerCapabilitiesMatch(provider(map[string]any{"name": "demo.base/api", "version": "v2"}), capabilities) {
		t.Fatal("a registration of another version matched")
	}
	noCapabilities := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}
	if providerCapabilitiesMatch(noCapabilities, capabilities) {
		t.Fatal("a Provider without registrations matched")
	}
}

// KOSD-TC-111 / KOSD-C-29: a kernel kind without a resource name fails the scan instead of
// being silently skipped.
func TestListKernelObjects__reports_a_kind_without_a_resource(t *testing.T) {
	client := newRetentionCluster(t)
	_, err := listKernelObjects(context.Background(), client, map[schema.GroupKind]string{}, "Provider")
	if err == nil || !strings.Contains(err.Error(), "the resource name of Provider is unknown") {
		t.Fatalf("error = %v, want the unknown kind named", err)
	}
}
