package extension

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// definitionListKinds lets the fake client list the object definitions.
var definitionListKinds = map[schema.GroupVersionResource]string{
	{Group: definitionsGroup, Version: "v1", Resource: definitionsResource}: "CustomResourceDefinitionList",
}

// widgetClass is one declared class with two versions.
func widgetClass() ObjectClass {
	return ObjectClass{
		Group:      "widgets.example.test",
		Kind:       "Widget",
		Resource:   "widgets",
		Versions:   []string{"v1", "v1beta1"},
		Namespaced: true,
	}
}

// definitionObject renders one stored definition. versions maps a version name
// to whether it is served; the first entry is the storage version.
func definitionObject(name, group, kind, plural, scope string, versions []string, established bool) *unstructured.Unstructured {
	rendered := make([]any, 0, len(versions))
	for index, version := range versions {
		rendered = append(rendered, map[string]any{
			"name": version, "served": true, "storage": index == 0,
		})
	}
	object := map[string]any{
		"apiVersion": definitionsGroup + "/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"group":    group,
			"scope":    scope,
			"names":    map[string]any{"plural": plural, "kind": kind, "singular": strings.ToLower(kind), "listKind": kind + "List"},
			"versions": rendered,
		},
	}
	if established {
		object["status"] = map[string]any{"conditions": []any{
			map[string]any{"type": "Established", "status": "True"},
		}}
	}
	return &unstructured.Unstructured{Object: object}
}

// definitionClient builds a fake dynamic client over the given definitions.
func definitionClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), definitionListKinds, objects...)
}

// storedDefinition reads one definition back.
func storedDefinition(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	definition, err := definitionsResourceClient(client).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read definition %s: %v", name, err)
	}
	return definition
}

// writes counts the client's writes to the definitions.
func writes(client *dynamicfake.FakeDynamicClient) int {
	count := 0
	for _, action := range client.Actions() {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete":
			count++
		}
	}
	return count
}

// TestApplyObjectDefinitions__creates_the_declared_class_definition pins the
// installation's write: the definition carries the declared group, kind,
// versions and scope, and the installation's ownership marker.
func TestApplyObjectDefinitions__creates_the_declared_class_definition(t *testing.T) {
	client := definitionClient()
	result, err := ApplyObjectDefinitions(context.Background(), client, []DefinitionComponent{{
		Name: "widgets", Classes: []ObjectClass{widgetClass()},
	}})
	if err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	if len(result.Conflicts) != 0 {
		t.Fatalf("conflicts = %+v, want none", result.Conflicts)
	}
	if len(result.ServedGroups) != 0 {
		t.Fatalf("served groups = %v, want none before the API server establishes the definition", result.ServedGroups)
	}
	stored := storedDefinition(t, client, "widgets.widgets.example.test")
	if group, _, _ := unstructured.NestedString(stored.Object, "spec", "group"); group != "widgets.example.test" {
		t.Fatalf("spec.group = %q", group)
	}
	if scope, _, _ := unstructured.NestedString(stored.Object, "spec", "scope"); scope != "Namespaced" {
		t.Fatalf("spec.scope = %q, want Namespaced", scope)
	}
	versions, _, _ := unstructured.NestedSlice(stored.Object, "spec", "versions")
	if len(versions) != 2 {
		t.Fatalf("versions = %v, want both declared versions", versions)
	}
	storage := 0
	for _, raw := range versions {
		version := raw.(map[string]any)
		if served, _ := version["served"].(bool); !served {
			t.Fatalf("version %v is not served", version["name"])
		}
		if isStorage, _ := version["storage"].(bool); isStorage {
			storage++
		}
	}
	if storage != 1 {
		t.Fatalf("storage versions = %d, want exactly one", storage)
	}
	if owner := stored.GetLabels()[DefinitionOwnerLabel]; owner != "widgets" {
		t.Fatalf("owner label = %q, want the declaring component", owner)
	}
	if managed := stored.GetLabels()[markers.ManagedBy]; managed != write.ManagedByValue {
		t.Fatalf("managed-by = %q, want %q", managed, write.ManagedByValue)
	}
}

// TestApplyObjectDefinitions__reuses_a_matching_definition_without_writing_it
// pins the reuse rule: a definition another source wrote is confirmed when its
// served shape already matches the declaration, and takes no write.
func TestApplyObjectDefinitions__reuses_a_matching_definition_without_writing_it(t *testing.T) {
	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Widget", "widgets", "Namespaced", []string{"v1", "v1beta1"}, true)
	client := definitionClient(existing)
	result, err := ApplyObjectDefinitions(context.Background(), client, []DefinitionComponent{{
		Name: "widgets", Classes: []ObjectClass{widgetClass()},
	}})
	if err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	if len(result.Conflicts) != 0 {
		t.Fatalf("conflicts = %+v, want none", result.Conflicts)
	}
	if len(result.ServedGroups) != 1 || result.ServedGroups[0] != "widgets.example.test" {
		t.Fatalf("served groups = %v, want the confirmed group", result.ServedGroups)
	}
	if count := writes(client); count != 0 {
		t.Fatalf("writes = %d, want none for a confirmed definition", count)
	}
}

// TestApplyObjectDefinitions__leaves_a_conflicting_definition_untouched pins the
// conflict rule: another source's definition with a different shape is neither
// overwritten nor served, and the declaring component is reported.
func TestApplyObjectDefinitions__leaves_a_conflicting_definition_untouched(t *testing.T) {
	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Gadget", "widgets", "Cluster", []string{"v1beta1"}, true)
	client := definitionClient(existing)
	result, err := ApplyObjectDefinitions(context.Background(), client, []DefinitionComponent{{
		Name: "widgets", Classes: []ObjectClass{widgetClass()},
	}})
	if err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	if len(result.Conflicts) != 1 || result.Conflicts[0].Definition != "widgets.widgets.example.test" ||
		result.Conflicts[0].Component != "widgets" {
		t.Fatalf("conflicts = %+v, want the declaring component and definition", result.Conflicts)
	}
	if !strings.Contains(result.Conflicts[0].Message, "未覆盖") {
		t.Fatalf("conflict message = %q, want it to state the definition was not overwritten", result.Conflicts[0].Message)
	}
	if len(result.ServedGroups) != 0 {
		t.Fatalf("served groups = %v, want none behind a conflicting definition", result.ServedGroups)
	}
	if count := writes(client); count != 0 {
		t.Fatalf("writes = %d, want the foreign definition untouched", count)
	}
	if kind, _, _ := unstructured.NestedString(storedDefinition(t, client, "widgets.widgets.example.test").Object,
		"spec", "names", "kind"); kind != "Gadget" {
		t.Fatalf("stored kind = %q, want the foreign definition unchanged", kind)
	}
}

// TestApplyObjectDefinitions__adds_versions_without_removing_served_ones pins
// KOSD-C-16: a declaration that adds a version leaves the versions already
// served in place, and the storage version does not move.
func TestApplyObjectDefinitions__adds_versions_without_removing_served_ones(t *testing.T) {
	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Widget", "widgets", "Namespaced", []string{"v1"}, true)
	existing.SetLabels(map[string]string{
		DefinitionOwnerLabel: "widgets",
		markers.ManagedBy:    write.ManagedByValue,
	})
	client := definitionClient(existing)
	class := widgetClass()
	class.Versions = []string{"v1", "v1beta1"}
	if _, err := ApplyObjectDefinitions(context.Background(), client, []DefinitionComponent{{
		Name: "widgets", Classes: []ObjectClass{class},
	}}); err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	stored := storedDefinition(t, client, "widgets.widgets.example.test")
	versions, _, _ := unstructured.NestedSlice(stored.Object, "spec", "versions")
	if len(versions) != 2 {
		t.Fatalf("versions = %v, want the served version and the added one", versions)
	}
	for _, raw := range versions {
		version := raw.(map[string]any)
		if name, _ := version["name"].(string); name == "v1" {
			if storage, _ := version["storage"].(bool); !storage {
				t.Fatal("the storage version moved away from v1")
			}
		}
	}
}

// TestApplyObjectDefinitions__withdraws_a_disabled_components_service pins
// KOSD-C-19 and KOSD-C-20: a disabled component's class stops being served, and
// the definition and the stored objects stay.
func TestApplyObjectDefinitions__withdraws_a_disabled_components_service(t *testing.T) {
	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Widget", "widgets", "Namespaced", []string{"v1"}, true)
	existing.SetLabels(map[string]string{DefinitionOwnerLabel: "widgets"})
	client := definitionClient(existing)
	result, err := ApplyObjectDefinitions(context.Background(), client, []DefinitionComponent{{
		Name: "widgets", Classes: []ObjectClass{widgetClass()}, IsWithdrawn: true,
	}})
	if err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	if len(result.ServedGroups) != 0 {
		t.Fatalf("served groups = %v, want none for a disabled component", result.ServedGroups)
	}
	stored := storedDefinition(t, client, "widgets.widgets.example.test")
	versions, _, _ := unstructured.NestedSlice(stored.Object, "spec", "versions")
	for _, raw := range versions {
		version := raw.(map[string]any)
		if served, _ := version["served"].(bool); served {
			t.Fatalf("version %v still serves after the component was disabled", version["name"])
		}
	}
}

// TestApplyObjectDefinitions__withdraws_an_uninstalled_components_service pins
// KOSD-C-29: once the component object is gone, its definition stops serving
// and stays in place, so the retained objects are not deleted.
func TestApplyObjectDefinitions__withdraws_an_uninstalled_components_service(t *testing.T) {
	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Widget", "widgets", "Namespaced", []string{"v1"}, true)
	existing.SetLabels(map[string]string{DefinitionOwnerLabel: "widgets"})
	client := definitionClient(existing)
	if _, err := ApplyObjectDefinitions(context.Background(), client, nil); err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	stored := storedDefinition(t, client, "widgets.widgets.example.test")
	versions, _, _ := unstructured.NestedSlice(stored.Object, "spec", "versions")
	for _, raw := range versions {
		version := raw.(map[string]any)
		if served, _ := version["served"].(bool); served {
			t.Fatalf("version %v still serves after the uninstall", version["name"])
		}
	}
}

// TestInstalledDefinitions__reads_classes_from_the_verified_package pins the
// definition source: the classes come from the digest-verified package the
// component's reference names, and a package whose digest does not match
// contributes nothing.
func TestInstalledDefinitions__reads_classes_from_the_verified_package(t *testing.T) {
	artifacts := MemoryArtifacts{}
	content, digest, err := Pack(Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: Contributions{ObjectClasses: []ObjectClass{widgetClass()}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	artifacts["widgets"] = content
	artifacts["tampered"] = content
	resource := schema.GroupVersionResource{Group: "kos.tsic.top", Version: "v1beta1", Resource: "systemcomponents"}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{resource: "SystemComponentList"},
		componentObject("widgets", "widgets", digest),
		componentObject("tampered", "tampered", "sha256:"+strings.Repeat("0", 64)),
	)
	components, err := InstalledDefinitions(context.Background(), client, artifacts)
	if err != nil {
		t.Fatalf("read the installed definitions: %v", err)
	}
	byName := map[string]DefinitionComponent{}
	for _, component := range components {
		byName[component.Name] = component
	}
	verified, found := byName["widgets"]
	if !found || len(verified.Classes) != 1 || verified.Classes[0].Kind != "Widget" {
		t.Fatalf("components = %+v, want the verified package's declared class", components)
	}
	tampered, found := byName["tampered"]
	if !found || !tampered.IsUnreadable || len(tampered.Classes) != 0 {
		t.Fatalf("components = %+v, want the digest mismatch reported unreadable", components)
	}
}

// TestInstalledDefinitions__withdraws_an_incompatible_components_definition
// pins KOSD-C-28 and KOSD-TC-205: a framework-incompatible component declares
// its classes in the package but does not serve them, so no definition is
// created for it and an existing owned definition stops serving.
func TestInstalledDefinitions__withdraws_an_incompatible_components_definition(t *testing.T) {
	artifacts := MemoryArtifacts{}
	content, digest, err := Pack(Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: Contributions{ObjectClasses: []ObjectClass{widgetClass()}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	artifacts["widgets"] = content
	component := componentObject("widgets", "widgets", digest)
	if err := unstructured.SetNestedField(component.Object, PhaseIncompatible, "status", "phase"); err != nil {
		t.Fatalf("mark the component incompatible: %v", err)
	}
	resource := schema.GroupVersionResource{Group: "kos.tsic.top", Version: "v1beta1", Resource: "systemcomponents"}
	installed := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{resource: "SystemComponentList"}, component)
	components, err := InstalledDefinitions(context.Background(), installed, artifacts)
	if err != nil {
		t.Fatalf("read the installed definitions: %v", err)
	}
	if len(components) != 1 || !components[0].IsWithdrawn || len(components[0].Classes) != 1 {
		t.Fatalf("components = %+v, want the verified classes marked withdrawn", components)
	}

	empty := definitionClient()
	result, err := ApplyObjectDefinitions(context.Background(), empty, components)
	if err != nil {
		t.Fatalf("apply the definitions to an empty cluster: %v", err)
	}
	if len(result.ServedGroups) != 0 {
		t.Fatalf("served groups = %v, want none for an incompatible component", result.ServedGroups)
	}
	listed, err := definitionsResourceClient(empty).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list definitions: %v", err)
	}
	if len(listed.Items) != 0 {
		t.Fatalf("definitions = %v, want none for an incompatible component", listed.Items)
	}

	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Widget", "widgets", "Namespaced", []string{"v1"}, true)
	existing.SetLabels(map[string]string{DefinitionOwnerLabel: "widgets"})
	retained := definitionClient(existing)
	result, err = ApplyObjectDefinitions(context.Background(), retained, components)
	if err != nil {
		t.Fatalf("withdraw the existing definition: %v", err)
	}
	if len(result.ServedGroups) != 0 {
		t.Fatalf("served groups = %v, want none after the component became incompatible", result.ServedGroups)
	}
	versions, _, _ := unstructured.NestedSlice(storedDefinition(t, retained, "widgets.widgets.example.test").Object, "spec", "versions")
	for _, raw := range versions {
		version := raw.(map[string]any)
		if served, _ := version["served"].(bool); served {
			t.Fatalf("version %v still serves for an incompatible component", version["name"])
		}
	}
}

// TestInstalledDefinitions__prefers_withdrawal_over_an_unreadable_package pins
// KOSD-C-28, KOSD-C-102, KOSD-C-19 and KOSD-TC-205: an explicit
// non-contributing phase withdraws an existing owned definition even when the
// package is unreadable, while an active component's unreadable package keeps
// its definition served.
func TestInstalledDefinitions__prefers_withdrawal_over_an_unreadable_package(t *testing.T) {
	resource := schema.GroupVersionResource{Group: "kos.tsic.top", Version: "v1beta1", Resource: "systemcomponents"}
	for _, test := range []struct {
		name   string
		phase  string
		served bool
	}{
		{name: "incompatible component", phase: PhaseIncompatible},
		{name: "ready component", phase: PhaseReady, served: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			component := componentObject("widgets", "widgets", "sha256:"+strings.Repeat("0", 64))
			if err := unstructured.SetNestedField(component.Object, test.phase, "status", "phase"); err != nil {
				t.Fatalf("set the component phase: %v", err)
			}
			installed := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{resource: "SystemComponentList"}, component)
			components, err := InstalledDefinitions(context.Background(), installed, MemoryArtifacts{})
			if err != nil {
				t.Fatalf("read the installed definitions: %v", err)
			}
			if len(components) != 1 || !components[0].IsUnreadable || components[0].IsWithdrawn == test.served {
				t.Fatalf("components = %+v, want an unreadable component with withdrawn=%v", components, !test.served)
			}

			existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
				"Widget", "widgets", "Namespaced", []string{"v1"}, true)
			existing.SetLabels(map[string]string{DefinitionOwnerLabel: "widgets"})
			client := definitionClient(existing)
			result, err := ApplyObjectDefinitions(context.Background(), client, components)
			if err != nil {
				t.Fatalf("apply the definitions: %v", err)
			}
			if test.served {
				if len(result.ServedGroups) != 1 || result.ServedGroups[0] != "widgets.example.test" {
					t.Fatalf("served groups = %v, want the active component's unreadable definition retained", result.ServedGroups)
				}
			} else if len(result.ServedGroups) != 0 {
				t.Fatalf("served groups = %v, want none after explicit withdrawal", result.ServedGroups)
			}
			versions, _, _ := unstructured.NestedSlice(storedDefinition(t, client, "widgets.widgets.example.test").Object, "spec", "versions")
			for _, raw := range versions {
				version := raw.(map[string]any)
				if served, _ := version["served"].(bool); served != test.served {
					t.Fatalf("version %v served = %v, want %v", version["name"], served, test.served)
				}
			}
		})
	}
}

// componentObject renders one installed SystemComponent naming a package.
func componentObject(name, reference, digest string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":   name,
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec": map[string]any{
			"package": map[string]any{"reference": reference, "digest": digest},
		},
		"status": map[string]any{"phase": PhaseReady},
	}}
}

// fixedDefinitions reports one fixed unserved set.
type fixedDefinitions struct {
	problems map[GroupKind]string
}

// Unserved implements ObjectDefinitions.
func (f fixedDefinitions) Unserved(context.Context, []ObjectClass) (map[GroupKind]string, error) {
	return f.problems, nil
}

// TestWithholdUnservedClasses__reports_the_conflict_and_withdraws_the_class pins
// the readiness rule: a component whose declared definition another source wrote
// with a different shape is not ready, names the conflict, and stops serving the
// class through the projection (ADR-046, KOSD-C-19).
func TestWithholdUnservedClasses__reports_the_conflict_and_withdraws_the_class(t *testing.T) {
	assessment := Evaluate([]Request{packageRequest(t, "widgets", Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: Contributions{ObjectClasses: []ObjectClass{widgetClass()}},
	}, metav1.Now().Time)})
	if result := componentResult(t, assessment, "widgets"); result.Phase != PhaseReady {
		t.Fatalf("phase = %s, want a ready component before the definition is judged", result.Phase)
	}
	installer := &Installer{Definitions: fixedDefinitions{problems: map[GroupKind]string{
		{Group: "widgets.example.test", Kind: "Widget"}: "对象定义 widgets.widgets.example.test 已由其他来源写入且形状与声明不同，未覆盖",
	}}}
	if err := installer.withholdUnservedClasses(context.Background(), &assessment); err != nil {
		t.Fatalf("judge the definitions: %v", err)
	}
	result := componentResult(t, assessment, "widgets")
	if result.Phase != PhaseDegraded {
		t.Fatalf("phase = %s, want the component held out of ready", result.Phase)
	}
	if !strings.Contains(result.Message, "未覆盖") {
		t.Fatalf("message = %q, want the definition conflict", result.Message)
	}
	if classes := assessment.Registry.ObjectClasses(); len(classes) != 0 {
		t.Fatalf("served classes = %v, want none while the definition is not served", classes)
	}
}

// TestWithholdUnservedClasses__leaves_a_served_definition_alone pins the
// positive half: a served definition changes nothing.
func TestWithholdUnservedClasses__leaves_a_served_definition_alone(t *testing.T) {
	assessment := Evaluate([]Request{packageRequest(t, "widgets", Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: Contributions{ObjectClasses: []ObjectClass{widgetClass()}},
	}, metav1.Now().Time)})
	installer := &Installer{Definitions: fixedDefinitions{}}
	if err := installer.withholdUnservedClasses(context.Background(), &assessment); err != nil {
		t.Fatalf("judge the definitions: %v", err)
	}
	result := componentResult(t, assessment, "widgets")
	if result.Phase != PhaseReady {
		t.Fatalf("phase = %s, want the ready component", result.Phase)
	}
	if classes := assessment.Registry.ObjectClasses(); len(classes) != 1 || classes[0].GroupKind() != (GroupKind{Group: "widgets.example.test", Kind: "Widget"}) {
		t.Fatalf("served classes = %v, want the declared class", classes)
	}
}

// componentResult returns one component of an assessment.
func componentResult(t *testing.T, assessment Assessment, name string) ComponentResult {
	t.Helper()
	for _, result := range assessment.Components {
		if result.Name == name {
			return result
		}
	}
	t.Fatalf("assessment carries no component %q", name)
	return ComponentResult{}
}

// TestApplyObjectDefinitions__keeps_a_definition_whose_package_is_unreadable
// pins KOSD-C-102's boundary: an unreadable declaration keeps its contribution
// served, so its definition is neither withdrawn nor rewritten and its group
// stays readable.
func TestApplyObjectDefinitions__keeps_a_definition_whose_package_is_unreadable(t *testing.T) {
	existing := definitionObject("widgets.widgets.example.test", "widgets.example.test",
		"Widget", "widgets", "Namespaced", []string{"v1"}, true)
	existing.SetLabels(map[string]string{DefinitionOwnerLabel: "widgets"})
	client := definitionClient(existing)
	result, err := ApplyObjectDefinitions(context.Background(), client, []DefinitionComponent{{
		Name: "widgets", IsUnreadable: true,
	}})
	if err != nil {
		t.Fatalf("apply the definitions: %v", err)
	}
	if count := writes(client); count != 0 {
		t.Fatalf("writes = %d, want an unreadable package's definition untouched", count)
	}
	if len(result.ServedGroups) != 1 || result.ServedGroups[0] != "widgets.example.test" {
		t.Fatalf("served groups = %v, want the group the definition still serves", result.ServedGroups)
	}
	versions, _, _ := unstructured.NestedSlice(storedDefinition(t, client, "widgets.widgets.example.test").Object, "spec", "versions")
	if served, _ := versions[0].(map[string]any)["served"].(bool); !served {
		t.Fatal("the definition stopped serving for an unreadable package")
	}
}
