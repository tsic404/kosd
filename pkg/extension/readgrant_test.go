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

// TestReconcileReadGrantRejectsAnInjectedHandoff pins the input boundary: a
// ConfigMap the control-plane identity can write must not turn core, the
// kernel group or an unserved group into a grant.
func TestReconcileReadGrantRejectsAnInjectedHandoff(t *testing.T) {
	role := &unstructured.Unstructured{Object: map[string]any{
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
	configMap := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": ReadGroupsConfigMap, "namespace": "kos-system"},
		"data":       map[string]any{ReadGroupsKey: `["","kos.tsic.top","apps","bad group","widgets.example.test"]`},
	}}
	definition := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": "widgets.widgets.example.test"},
		"spec": map[string]any{
			"group":    "widgets.example.test",
			"versions": []any{map[string]any{"name": "v1", "served": true}},
		},
		"status": map[string]any{
			"conditions": []any{map[string]any{"type": "Established", "status": "True"}},
		},
	}}
	listKinds := map[schema.GroupVersionResource]string{
		{Version: "v1", Resource: "configmaps"}:                                               "ConfigMapList",
		{Version: "v1", Resource: "clusterroles"}:                                             "ClusterRoleList",
		{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}: "CustomResourceDefinitionList",
	}
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, role, configMap, definition)
	if err := reconcileReadGrant(context.Background(), client, "kos-system"); err != nil {
		t.Fatalf("reconcile the handoff: %v", err)
	}
	stored, err := client.Resource(schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles",
	}).Get(context.Background(), ControlPlaneRoleName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the role back: %v", err)
	}
	rules, _, _ := unstructured.NestedSlice(stored.Object, "rules")
	if len(rules) != 2 {
		t.Fatalf("rules = %v, want the static rule and one served extension rule", rules)
	}
	extension := rules[1].(map[string]any)
	groups := extension["apiGroups"].([]any)
	if len(groups) != 1 || groups[0] != "widgets.example.test" {
		t.Fatalf("extension rule = %v, want only the served group", extension)
	}
}

// TestServedExtensionGroupsRequiresServedEstablished pins the trust boundary:
// a CRD that exists but serves no version, or is not Established yet, cannot
// authorize its group.
func TestServedExtensionGroupsRequiresServedEstablished(t *testing.T) {
	definition := func(name, group string, served bool, established bool) *unstructured.Unstructured {
		object := map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata":   map[string]any{"name": name},
			"spec": map[string]any{
				"group":    group,
				"versions": []any{map[string]any{"name": "v1", "served": served}},
			},
		}
		if established {
			object["status"] = map[string]any{
				"conditions": []any{map[string]any{"type": "Established", "status": "True"}},
			}
		}
		return &unstructured.Unstructured{Object: object}
	}
	listKinds := map[schema.GroupVersionResource]string{
		{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}: "CustomResourceDefinitionList",
	}
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds,
		definition("served.served.example.test", "served.example.test", true, true),
		definition("unserved.unserved.example.test", "unserved.example.test", false, true),
		definition("pending.pending.example.test", "pending.example.test", true, false),
	)
	groups, err := servedExtensionGroups(context.Background(), client, []string{
		"served.example.test", "unserved.example.test", "pending.example.test",
	})
	if err != nil {
		t.Fatalf("filter the served groups: %v", err)
	}
	if len(groups) != 1 || groups[0] != "served.example.test" {
		t.Fatalf("served groups = %v, want only the served and established group", groups)
	}
}
