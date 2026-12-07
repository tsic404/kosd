package extension

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
)

// TestApplyReadGrantKeepsStaticRules pins the controller's write: it replaces
// the extension rule and leaves every static rule exactly as it was, so the
// control plane keeps its kernel and cluster-fact reads (KOSD-C-04).
func TestApplyReadGrantKeepsStaticRules(t *testing.T) {
	resource := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	role := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   ControlPlaneRoleName,
			"labels": map[string]any{markers.ManagedBy: "kosd"},
		},
		"rules": []any{
			map[string]any{"apiGroups": []any{api.Group}, "resources": []any{"*"}, "verbs": []any{"*"}},
			map[string]any{"apiGroups": []any{"old.example.test"}, "resources": []any{"*"}, "verbs": []any{"get", "list", "watch"}},
		},
	}}
	client := fake.NewSimpleDynamicClient(runtime.NewScheme(), role)
	if err := ApplyReadGrant(context.Background(), client, ControlPlaneRoleName, []string{"new.example.test"}); err != nil {
		t.Fatalf("apply the read grant: %v", err)
	}
	stored, err := client.Resource(resource).Get(context.Background(), ControlPlaneRoleName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the role back: %v", err)
	}
	rules, _, err := unstructured.NestedSlice(stored.Object, "rules")
	if err != nil {
		t.Fatalf("read the rules: %v", err)
	}
	if len(rules) != 2 {
		t.Fatalf("rules = %v, want the static rule and the replacement extension rule", rules)
	}
	static := rules[0].(map[string]any)
	if groups := static["apiGroups"].([]any); len(groups) != 1 || groups[0] != api.Group {
		t.Fatalf("static rule = %v, want it untouched", static)
	}
	extension := rules[1].(map[string]any)
	if groups := extension["apiGroups"].([]any); len(groups) != 1 || groups[0] != "new.example.test" {
		t.Fatalf("extension rule = %v, want only the published group", extension)
	}
}

// TestApplyReadGrantLeavesAnUnownedRoleAlone keeps the controller from
// rewriting a role another writer owns.
func TestApplyReadGrantLeavesAnUnownedRoleAlone(t *testing.T) {
	resource := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	role := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata":   map[string]any{"name": ControlPlaneRoleName},
		"rules": []any{
			map[string]any{"apiGroups": []any{"old.example.test"}, "resources": []any{"*"}, "verbs": []any{"get"}},
		},
	}}
	client := fake.NewSimpleDynamicClient(runtime.NewScheme(), role)
	if err := ApplyReadGrant(context.Background(), client, ControlPlaneRoleName, []string{"new.example.test"}); err != nil {
		t.Fatalf("leave the unowned role alone: %v", err)
	}
	stored, err := client.Resource(resource).Get(context.Background(), ControlPlaneRoleName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the role back: %v", err)
	}
	rules, _, _ := unstructured.NestedSlice(stored.Object, "rules")
	if len(rules) != 1 {
		t.Fatalf("rules = %v, want the unowned rule untouched", rules)
	}
	groups := rules[0].(map[string]any)["apiGroups"].([]any)
	if len(groups) != 1 || groups[0] != "old.example.test" {
		t.Fatalf("unowned rule = %v, want it untouched", groups)
	}
}

// TestStaticControlPlaneGroupsAreTheRenderedSet pins the group list the
// controller uses to tell a static rule from an extension one.
func TestStaticControlPlaneGroupsAreTheRenderedSet(t *testing.T) {
	want := []string{"", api.Group, "apiextensions.k8s.io", "admissionregistration.k8s.io", "storage.k8s.io", "networking.k8s.io", "rbac.authorization.k8s.io"}
	got := StaticControlPlaneGroups()
	if len(got) != len(want) {
		t.Fatalf("static groups = %v, want %v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("static groups = %v, want %v", got, want)
		}
	}
}

// TestApplyReadGrantDoesNotWriteAnUnchangedRole pins the controller's churn
// bound: the handoff is read every tick, but an unchanged grant takes no
// cluster-scoped write.
func TestApplyReadGrantDoesNotWriteAnUnchangedRole(t *testing.T) {
	role := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   ControlPlaneRoleName,
			"labels": map[string]any{markers.ManagedBy: "kosd"},
		},
		"rules": []any{
			map[string]any{"apiGroups": []any{api.Group}, "resources": []any{"*"}, "verbs": []any{"*"}},
			map[string]any{"apiGroups": []any{"widgets.example.test"}, "resources": []any{"*"}, "verbs": []any{"get", "list", "watch"}},
		},
	}}
	client := fake.NewSimpleDynamicClient(runtime.NewScheme(), role)
	if err := ApplyReadGrant(context.Background(), client, ControlPlaneRoleName, []string{"widgets.example.test"}); err != nil {
		t.Fatalf("apply an unchanged grant: %v", err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "update" {
			t.Fatal("an unchanged grant was written back")
		}
	}
}

// readGrantListKinds lets the fake client list every resource one reconcile
// reads.
var readGrantListKinds = map[schema.GroupVersionResource]string{
	{Version: "v1", Resource: "configmaps"}:                                              "ConfigMapList",
	{Group: "apps", Version: "v1", Resource: "deployments"}:                              "DeploymentList",
	{Version: "v1", Resource: "services"}:                                                "ServiceList",
	{Version: "v1", Resource: "serviceaccounts"}:                                         "ServiceAccountList",
	{Version: "v1", Resource: "secrets"}:                                                 "SecretList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	{Group: definitionsGroup, Version: "v1", Resource: definitionsResource}:              "CustomResourceDefinitionList",
	{Group: "kos.tsic.top", Version: "v1beta1", Resource: "systemcomponents"}:            "SystemComponentList",
}

// readGrantRole is the control-plane role the controller rewrites.
func readGrantRole() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   ControlPlaneRoleName,
			"labels": map[string]any{markers.ManagedBy: "kosd"},
		},
		"rules": []any{
			map[string]any{"apiGroups": []any{api.Group}, "resources": []any{"*"}, "verbs": []any{"*"}},
		},
	}}
}

// readGrandHandoff is the kernel's read-group handoff the control-plane identity
// can write.
func readGrandHandoff(encoded string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": ReadGroupsConfigMap, "namespace": "kos-system"},
		"data":       map[string]any{ReadGroupsKey: encoded},
	}}
}

// grantRules reads the stored role's rules.
func grantRules(t *testing.T, client *fake.FakeDynamicClient) []any {
	t.Helper()
	stored, err := client.Resource(schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles",
	}).Get(context.Background(), ControlPlaneRoleName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the role back: %v", err)
	}
	rules, _, err := unstructured.NestedSlice(stored.Object, "rules")
	if err != nil {
		t.Fatalf("read the role rules: %v", err)
	}
	return rules
}

// TestReconcileReadGrant__drops_a_handoff_group_no_declared_class_serves pins the
// trust boundary: a ConfigMap the control-plane identity can write must not turn
// core, the kernel group, an unknown group or a group no installed package
// declares into a grant (ADR-046).
func TestReconcileReadGrant__drops_a_handoff_group_no_declared_class_serves(t *testing.T) {
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), readGrantListKinds,
		readGrantRole(),
		readGrandHandoff(`["","kos.tsic.top","apps","bad group","widgets.example.test"]`),
		definitionObject("widgets.widgets.example.test", "widgets.example.test",
			"Widget", "widgets", "Namespaced", []string{"v1", "v1beta1"}, true),
	)
	if err := ReconcileReadGrant(context.Background(), client, ReadGrantOptions{Namespace: "kos-system"}); err != nil {
		t.Fatalf("reconcile the handoff: %v", err)
	}
	rules := grantRules(t, client)
	if len(rules) != 1 {
		t.Fatalf("rules = %v, want the static rule alone", rules)
	}
}

// TestReconcileReadGrant__grants_a_served_declared_group pins the positive path:
// the controller creates the installed component's definition and the control
// plane role covers exactly the group that definition serves.
func TestReconcileReadGrant__grants_a_served_declared_group(t *testing.T) {
	artifacts := MemoryArtifacts{}
	content, digest, err := Pack(Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: Contributions{ObjectClasses: []ObjectClass{widgetClass()}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	artifacts["widgets"] = content
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), readGrantListKinds,
		readGrantRole(),
		componentObject("widgets", "widgets", digest),
	)
	if err := ReconcileReadGrant(context.Background(), client, ReadGrantOptions{
		Namespace: "kos-system", Artifacts: artifacts,
	}); err != nil {
		t.Fatalf("reconcile the definitions: %v", err)
	}
	// The definition was created but the real API server has not established it
	// yet, so the group is not granted in this pass.
	if rules := grantRules(t, client); len(rules) != 1 {
		t.Fatalf("rules = %v, want the static rule alone before the definition is established", rules)
	}
	// The next pass confirms the established definition and grants its group.
	definition := storedDefinition(t, client, "widgets.widgets.example.test")
	definition.Object["status"] = map[string]any{"conditions": []any{
		map[string]any{"type": "Established", "status": "True"},
	}}
	if _, err := definitionsResourceClient(client).Update(context.Background(), definition, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("establish the definition: %v", err)
	}
	if err := ReconcileReadGrant(context.Background(), client, ReadGrantOptions{
		Namespace: "kos-system", Artifacts: artifacts,
	}); err != nil {
		t.Fatalf("reconcile the definitions: %v", err)
	}
	rules := grantRules(t, client)
	if len(rules) != 2 {
		t.Fatalf("rules = %v, want the static rule and the declared group", rules)
	}
	extension := rules[1].(map[string]any)
	groups := extension["apiGroups"].([]any)
	if len(groups) != 1 || groups[0] != "widgets.example.test" {
		t.Fatalf("extension rule = %v, want only the served declared group", extension)
	}
}
