package extension

import (
	"context"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
)

// TestDeclaredGroupsGrantEveryDeclaredGroupReadOnly pins KOSD-C-79 and
// KOSD-C-19: every served class contributes its own API group once, and the
// kernel group and core group never appear.
func TestDeclaredGroupsGrantEveryDeclaredGroupReadOnly(t *testing.T) {
	classes := []ObjectClass{
		{Group: "widgets.example.test", Kind: "Widget"},
		{Group: "notification.kos.tsic.top", Kind: "Channel"},
		{Group: "notification.kos.tsic.top", Kind: "Subscription"},
		{Group: api.Group, Kind: "Application"},
		{},
	}
	want := []string{"notification.kos.tsic.top", "widgets.example.test"}
	if got := DeclaredGroups(classes); !reflect.DeepEqual(got, want) {
		t.Fatalf("declared groups = %v, want %v", got, want)
	}
}

// TestDeclaredGroupsAreEmptyWithoutExtensionClasses keeps a stale group from
// surviving the last component.
func TestDeclaredGroupsAreEmptyWithoutExtensionClasses(t *testing.T) {
	for _, classes := range [][]ObjectClass{
		nil,
		{},
		{{Group: api.Group, Kind: "Application"}},
		{{Group: "", Kind: "ConfigMap"}},
	} {
		if groups := DeclaredGroups(classes); len(groups) != 0 {
			t.Fatalf("declared groups for %v = %v, want none", classes, groups)
		}
	}
}

// TestReadGroupsPublishesTheDeclaredGroups pins the namespaced handoff to the
// installation: the kernel writes a ConfigMap the installer reads, and the
// content follows the served classes.
func TestReadGroupsPublishesTheDeclaredGroups(t *testing.T) {
	kube := fake.NewSimpleClientset()
	classes := []ObjectClass{{Group: "widgets.example.test", Kind: "Widget"}}
	if err := ReadGroups(context.Background(), kube, "kos-system", classes); err != nil {
		t.Fatalf("publish the read groups: %v", err)
	}
	configMap, err := kube.CoreV1().ConfigMaps("kos-system").Get(context.Background(), ReadGroupsConfigMap, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the groups back: %v", err)
	}
	if configMap.Data[ReadGroupsKey] != `["widgets.example.test"]` {
		t.Fatalf("groups = %q, want the declared group", configMap.Data[ReadGroupsKey])
	}
}

// TestReadGroupsLeavesAnUnchangedConfigMapAlone keeps the install pass from
// writing the handoff on every round.
func TestReadGroupsLeavesAnUnchangedConfigMapAlone(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ReadGroupsConfigMap, Namespace: "kos-system"},
		Data:       map[string]string{ReadGroupsKey: `["widgets.example.test"]`},
	})
	var updates int
	kube.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		return false, nil, nil
	})
	if err := ReadGroups(context.Background(), kube, "kos-system", []ObjectClass{{Group: "widgets.example.test"}}); err != nil {
		t.Fatalf("publish the read groups: %v", err)
	}
	if updates != 0 {
		t.Fatalf("updated the ConfigMap %d times, want none when the groups already match", updates)
	}
}

// TestReadGrantedGroupsReadsTheControlPlaneRoleRules pins the sweep gate: a
// class whose group is not yet in the rendered role is not listed, so the
// control plane never turns a missing grant into a failed sweep.
func TestReadGrantedGroupsReadsTheControlPlaneRoleRules(t *testing.T) {
	kube := fake.NewSimpleClientset(&rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: ControlPlaneRoleName},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{api.Group}, Resources: []string{"*"}, Verbs: []string{"*"}},
			{APIGroups: []string{"widgets.example.test"}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch"}},
		},
	})
	granted, err := ReadGrantedGroups(context.Background(), kube, ControlPlaneRoleName)
	if err != nil {
		t.Fatalf("read the granted groups: %v", err)
	}
	if !granted["widgets.example.test"] {
		t.Fatal("the rendered extension group is not granted")
	}
	if granted["notification.kos.tsic.top"] {
		t.Fatal("a group the role does not name is reported granted")
	}
}

// TestReadGrantedGroupsRequiresList pins the verb the sweep actually uses: a
// role that only grants get cannot deliver the class, so the gate must wait
// rather than let the list fail with forbidden.
func TestReadGrantedGroupsRequiresList(t *testing.T) {
	kube := fake.NewSimpleClientset(&rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: ControlPlaneRoleName},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"get-only.example.test"}, Resources: []string{"*"}, Verbs: []string{"get"}},
		},
	})
	granted, err := ReadGrantedGroups(context.Background(), kube, ControlPlaneRoleName)
	if err != nil {
		t.Fatalf("read the granted groups: %v", err)
	}
	if granted["get-only.example.test"] {
		t.Fatal("a group granted only get is reported listable")
	}
}

// TestReadGrantedGroupsWithoutARoleIsEmpty leaves the sweep waiting while the
// installation has not rendered the role yet.
func TestReadGrantedGroupsWithoutARoleIsEmpty(t *testing.T) {
	granted, err := ReadGrantedGroups(context.Background(), fake.NewSimpleClientset(), ControlPlaneRoleName)
	if err != nil {
		t.Fatalf("read a missing role: %v", err)
	}
	if len(granted) != 0 {
		t.Fatalf("granted = %v, want none", granted)
	}
}
