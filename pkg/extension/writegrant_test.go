package extension

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/pkg/write"
)

// grantListKinds lets the fake cluster list the grant resources.
var grantListKinds = map[schema.GroupVersionResource]string{
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
}

// grantComponent builds one active install with the given classes and writer
// sets.
func grantComponent(name string, classes []ObjectClass, writers map[string]RoleSet) InstalledComponent {
	permissions := make([]Permission, 0, len(writers))
	for kind, set := range writers {
		permissions = append(permissions, Permission{Contribution: kind, ObjectWriters: set})
	}
	return InstalledComponent{
		Name: name, UID: "uid-" + name, Phase: PhaseReady, Digest: "sha256:" + name,
		Loaded: Loaded{
			Identifier:    name,
			Contributions: Contributions{ObjectClasses: classes},
			Permissions:   permissions,
		},
	}
}

// namespacedEntry is the desktop-like namespaced class.
func namespacedEntry() ObjectClass {
	return ObjectClass{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry",
		Resource: "desktopentries", Versions: []string{"v1"}, Namespaced: true}
}

// clusterChannel is the notification-like cluster-scoped class.
func clusterChannel() ObjectClass {
	return ObjectClass{Group: "notification.kos.tsic.top", Kind: "Channel",
		Resource: "channels", Versions: []string{"v1"}}
}

// clusterSubscription is a second cluster-scoped class whose writer set is
// declared empty.
func clusterSubscription() ObjectClass {
	return ObjectClass{Group: "notification.kos.tsic.top", Kind: "Subscription",
		Resource: "subscriptions", Versions: []string{"v1"}}
}

// rulesOf reads the rule list of one desired grant.
func rulesOf(t *testing.T, grants []writeGrant, scope, namespace string) []any {
	t.Helper()
	for _, grant := range grants {
		if grant.scope == scope && grant.namespace == namespace {
			return grant.rules
		}
	}
	return nil
}

func TestWriteGrants__CoverOnlyTheClassesAUserMayWrite(t *testing.T) {
	component := grantComponent("kos-notification", []ObjectClass{clusterChannel(), clusterSubscription()},
		map[string]RoleSet{"Channel": {write.RoleOwner}, "Subscription": {}})
	grants := desiredWriteGrants([]InstalledComponent{component}, []string{"kos-system"}, WriteExecutorServiceAccount, "kos-system")

	cluster := rulesOf(t, grants, WriteGrantCluster, "")
	if len(cluster) != 1 {
		t.Fatalf("cluster rules = %v, want the class with a writer and none with an empty set", cluster)
	}
	rule := cluster[0].(map[string]any)
	if apiGroups := rule["apiGroups"].([]any); len(apiGroups) != 1 || apiGroups[0] != "notification.kos.tsic.top" {
		t.Fatalf("apiGroups = %v, want the exact extension group", apiGroups)
	}
	if resources := rule["resources"].([]any); len(resources) != 1 || resources[0] != "channels" {
		t.Fatalf("resources = %v, want the exact resource", resources)
	}
	for _, verb := range rule["verbs"].([]any) {
		if verb != "create" && verb != "update" && verb != "delete" && verb != "patch" {
			t.Fatalf("verbs = %v, want no verb beyond one object write", rule["verbs"])
		}
	}
}

func TestWriteGrants__GrantAClassTheDeclarationLeavesToTheOwner(t *testing.T) {
	// An omitted writer set is C-59's default: the global Owner writes it, so
	// the executor still needs the object write on its behalf.
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()}, nil)
	grants := desiredWriteGrants([]InstalledComponent{component}, []string{"kos-system"}, WriteExecutorServiceAccount, "kos-system")
	if rules := rulesOf(t, grants, WriteGrantNamespaced, "kos-system"); len(rules) != 1 {
		t.Fatalf("rules = %v, want the default Owner-writable class granted", rules)
	}
}

func TestWriteGrants__ScopeNamespacedClassesToTheApprovedNamespaces(t *testing.T) {
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()}, nil)
	grants := desiredWriteGrants([]InstalledComponent{component}, []string{"kos-system", "apps"}, WriteExecutorServiceAccount, "kos-system")

	for _, namespace := range []string{"kos-system", "apps"} {
		if rules := rulesOf(t, grants, WriteGrantNamespaced, namespace); len(rules) != 1 {
			t.Fatalf("%s rules = %v, want one namespaced grant in the approved namespace", namespace, rules)
		}
	}
	if rules := rulesOf(t, grants, WriteGrantCluster, ""); len(rules) != 0 {
		t.Fatalf("cluster rules = %v, want a namespaced-only class to get no cluster grant", rules)
	}
}

func TestWriteGrants__BindOnlyTheExecutorIdentity(t *testing.T) {
	component := grantComponent("kos-notification", []ObjectClass{clusterChannel()}, nil)
	grants := desiredWriteGrants([]InstalledComponent{component}, []string{"kos-system"}, WriteExecutorServiceAccount, "kos-system")
	if len(grants) == 0 {
		t.Fatal("no grant was desired")
	}
	binding := bindingObject(grants[0], "ClusterRole")
	subjects, _, _ := unstructured.NestedSlice(binding.Object, "subjects")
	if len(subjects) != 1 {
		t.Fatalf("subjects = %v, want exactly the executor", subjects)
	}
	subject := subjects[0].(map[string]any)
	if subject["name"] != WriteExecutorServiceAccount || subject["namespace"] != "kos-system" {
		t.Fatalf("subject = %v, want the executor service account", subject)
	}
	roleRef, _, _ := unstructured.NestedMap(binding.Object, "roleRef")
	if roleRef["kind"] != "ClusterRole" || roleRef["name"] != WriteGrantPrefix+"kos-notification" {
		t.Fatalf("roleRef = %v, want the dedicated grant", roleRef)
	}
}

func TestWriteGrants__WithdrawWhenTheComponentIsDisabledOrRemoved(t *testing.T) {
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()},
		map[string]RoleSet{"DesktopEntry": {write.RoleOwner}})
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), grantListKinds)
	options := WriteGrantOptions{Namespaces: []string{"kos-system"}, ExecutorNamespace: "kos-system"}

	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component}, options); err != nil {
		t.Fatalf("reconcile the active component: %v", err)
	}
	name := WriteGrantPrefix + "kos-dashboard"
	if _, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{}); err != nil {
		t.Fatalf("the active component has no grant: %v", err)
	}

	disabled := component
	disabled.Phase = PhaseDisabled
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{disabled}, options); err != nil {
		t.Fatalf("reconcile the disabled component: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{}); err == nil {
		t.Fatal("a disabled component kept its write grant")
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}).
		Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{}); err == nil {
		t.Fatal("a disabled component kept its write binding")
	}

	// A reinstall activates a fresh instance and gets a fresh grant.
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component}, options); err != nil {
		t.Fatalf("reconcile the reinstall: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}).
		Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{}); err != nil {
		t.Fatalf("the reinstalled component has no binding: %v", err)
	}
}

func TestWriteGrants__WithdrawsAnIncompatibleComponentsGrant(t *testing.T) {
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()},
		map[string]RoleSet{"DesktopEntry": {write.RoleOwner}})
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), grantListKinds)
	options := WriteGrantOptions{Namespaces: []string{"kos-system"}, ExecutorNamespace: "kos-system"}
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component}, options); err != nil {
		t.Fatalf("reconcile the active component: %v", err)
	}

	incompatible := component
	incompatible.Phase = PhaseIncompatible
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{incompatible}, options); err != nil {
		t.Fatalf("reconcile the incompatible component: %v", err)
	}
	name := WriteGrantPrefix + "kos-dashboard"
	if _, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{}); err == nil {
		t.Fatal("an incompatible component kept its write grant")
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}).
		Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{}); err == nil {
		t.Fatal("an incompatible component kept its write binding")
	}
}

func TestWriteGrants__WithdrawEveryGrantOfARemovedComponent(t *testing.T) {
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()},
		map[string]RoleSet{"DesktopEntry": {write.RoleOwner}})
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), grantListKinds)
	options := WriteGrantOptions{Namespaces: []string{"kos-system"}, ExecutorNamespace: "kos-system"}
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component}, options); err != nil {
		t.Fatalf("reconcile the active component: %v", err)
	}
	if err := ReconcileWriteGrants(context.Background(), client, nil, options); err != nil {
		t.Fatalf("reconcile the removal: %v", err)
	}
	roles, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("kos-system").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list the remaining grants: %v", err)
	}
	for _, role := range roles.Items {
		if role.GetLabels()[WriteGrantLabel] != "" {
			t.Fatalf("grant %s outlived its component", role.GetName())
		}
	}
}

func TestWriteGrants__RewritesABindingWhoseSubjectDrifted(t *testing.T) {
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()},
		map[string]RoleSet{"DesktopEntry": {write.RoleOwner}})
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), grantListKinds)
	options := WriteGrantOptions{Namespaces: []string{"kos-system"}, ExecutorNamespace: "kos-system"}
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component}, options); err != nil {
		t.Fatalf("reconcile the active component: %v", err)
	}
	bindings := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}
	stored, err := client.Resource(bindings).Namespace("kos-system").Get(context.Background(), "kos-writer-kos-dashboard", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the binding: %v", err)
	}
	_ = unstructured.SetNestedSlice(stored.Object, []any{map[string]any{
		"kind": "ServiceAccount", "name": "someone-else", "namespace": "kos-system",
	}}, "subjects")
	if _, err := client.Resource(bindings).Namespace("kos-system").Update(context.Background(), stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("tamper with the binding: %v", err)
	}
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component}, options); err != nil {
		t.Fatalf("reconcile the drifted binding: %v", err)
	}
	repaired, err := client.Resource(bindings).Namespace("kos-system").Get(context.Background(), "kos-writer-kos-dashboard", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the repaired binding: %v", err)
	}
	subjects, _, _ := unstructured.NestedSlice(repaired.Object, "subjects")
	if len(subjects) != 1 || subjects[0].(map[string]any)["name"] != WriteExecutorServiceAccount {
		t.Fatalf("subjects = %v, want the executor alone", subjects)
	}
}

func TestWriteGrants__WithdrawGrantsOfANamespaceNoLongerApproved(t *testing.T) {
	component := grantComponent("kos-dashboard", []ObjectClass{namespacedEntry()},
		map[string]RoleSet{"DesktopEntry": {write.RoleOwner}})
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), grantListKinds)
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component},
		WriteGrantOptions{Namespaces: []string{"kos-system", "shop"}, ExecutorNamespace: "kos-system"}); err != nil {
		t.Fatalf("reconcile the two namespaces: %v", err)
	}
	if err := ReconcileWriteGrants(context.Background(), client, []InstalledComponent{component},
		WriteGrantOptions{Namespaces: []string{"kos-system"}, ExecutorNamespace: "kos-system"}); err != nil {
		t.Fatalf("reconcile the narrowed plan: %v", err)
	}
	roles := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	if _, err := client.Resource(roles).Namespace("shop").Get(context.Background(), "kos-writer-kos-dashboard", metav1.GetOptions{}); err == nil {
		t.Fatal("a namespace the plan no longer approves kept its write grant")
	}
	if _, err := client.Resource(roles).Namespace("kos-system").Get(context.Background(), "kos-writer-kos-dashboard", metav1.GetOptions{}); err != nil {
		t.Fatalf("the approved namespace lost its grant: %v", err)
	}
}
