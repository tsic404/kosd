package controlplane

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// TestExecuteStagesAndMaterializesEveryAcceptedCreate covers C-13's terminal
// states: each planned create is staged as a reference-free placeholder and then
// materialized, and one refused object keeps its placeholder with the reason.
func TestExecuteStagesAndMaterializesEveryAcceptedCreate(t *testing.T) {
	live := applicationObject("u1", "7", false)
	server := referenceServer(t, referenceClass(),
		append(referenceGateObjects(classFor()), live)...)
	client := server.dynamic
	first := entryObject("kept", "shop", "u1", "7")
	second := entryObject("refused", "shop", "u1", "8") // stale basis
	plan := &Plan{Create: []PlannedObject{
		{Ref: ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "kept"},
			objectType: ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries", Namespaced: true}},
		{Ref: ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "refused"},
			objectType: ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries", Namespaced: true}},
	}}
	desired := []desiredObject{
		{Ref: plan.Create[0].Ref, Type: plan.Create[0].objectType, Object: first},
		{Ref: plan.Create[1].Ref, Type: plan.Create[1].objectType, Object: second},
	}
	server.execute(context.Background(), plan, desired, map[string]Grant{})

	stored, err := client.Resource(ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries"}.GVR()).
		Namespace("apps").Get(context.Background(), "kept", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the materialized object: %v", err)
	}
	if stored.GetLabels()[PlaceholderLabel] != "" {
		t.Fatalf("the accepted object is still a placeholder: %v", stored.GetLabels())
	}
	if _, found, _ := unstructured.NestedMap(stored.Object, "spec", "applicationRef"); !found {
		t.Fatalf("the accepted object carries no reference: %v", stored.Object)
	}
	refused, err := client.Resource(ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries"}.GVR()).
		Namespace("apps").Get(context.Background(), "refused", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the refused placeholder: %v", err)
	}
	if refused.GetLabels()[PlaceholderLabel] == "" {
		t.Fatalf("the refused object is not a placeholder: %v", refused.GetLabels())
	}
	if _, found, _ := unstructured.NestedMap(refused.Object, "spec", "applicationRef"); found {
		t.Fatalf("the refused placeholder carries a reference: %v", refused.Object)
	}
	conditions, _, _ := unstructured.NestedSlice(refused.Object, "status", "conditions")
	if len(conditions) == 0 {
		t.Fatalf("the refused placeholder carries no failure condition: %v", refused.Object)
	}
	condition, _ := conditions[0].(map[string]any)
	if condition["reason"] != CodeReferenceRefused {
		t.Fatalf("reason = %v, want %q", condition["reason"], CodeReferenceRefused)
	}
	_ = runtime.Object(nil)
}
