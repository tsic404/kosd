// Package shared_delete_approval verifies KOSD-C-115/C-125/C-126 against a
// real API server: the official installation identity has no namespaces read
// grant, so namespace evidence must come from a dry-run Role create inside its
// declared role grant. Existing, absent and unobservable namespaces must each
// produce their own result.
package shared_delete_approval

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const requestTimeout = 30 * time.Second

var (
	rolesGVR        = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	namespacesGVR   = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	configMapsGVR   = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	componentGVR    = schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}
	installerUser   = harness.ServiceAccountUser(api.SystemNamespace, extension.InstallerServiceAccount)
	backendAccount  = "demo-classes-controller"
	backendUser     = harness.ServiceAccountUser(api.SystemNamespace, backendAccount)
	probeRoleName   = "kos-shared-delete-approval-probe"
	declarationName = "demo-classes"
)

// declaration is one shared-class extension requesting single-object delete on
// its namespaced class.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier:       "example.classes",
		Version:          "1.0.0",
		FrameworkVersion: ">=1.3",
		APIGroup:         "widgets.example.test",
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: "widgets.example.test", Kind: "Gadget", Resource: "gadgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      "widget",
				Manages: []extension.GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
				Runtime: &extension.ControllerRuntime{
					Image:             "registry.example.test/widgets@sha256:" + strings.Repeat("a", 64),
					SharedClassDelete: []extension.SharedClassDelete{{Group: "widgets.example.test", Resource: "gadgets"}},
				},
			}},
		},
		Permissions: []extension.Permission{
			{Contribution: "Gadget", ObjectWriters: extension.RoleSet{write.RoleOwner}},
		},
	}
}

// otherDeclaration is an independent backend on its own class so the round can
// prove a vanished namespace does not interrupt an unrelated backend.
func otherDeclaration() extension.Declaration {
	other := declaration()
	other.Identifier = "example.other-classes"
	other.APIGroup = "widgets2.example.test"
	other.Contributions.ObjectClasses[0].Group = "widgets2.example.test"
	other.Contributions.ObjectClasses[0].Kind = "OtherGadget"
	other.Contributions.ObjectClasses[0].Resource = "othergadgets"
	other.Contributions.Controllers[0].Manages = []extension.GroupKind{{Group: "widgets2.example.test", Kind: "OtherGadget"}}
	other.Contributions.Controllers[0].Runtime.SharedClassDelete = []extension.SharedClassDelete{
		{Group: "widgets2.example.test", Resource: "othergadgets"},
	}
	other.Permissions[0].Contribution = "OtherGadget"
	return other
}

// installOfficialIdentity writes the RBAC the install command renders for the
// authoritative installation identity, including the rules that let it create
// roles in declared namespaces, and deliberately omits any namespaces read.
func installOfficialIdentity(t *testing.T, cluster *harness.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: extension.InstallerServiceAccount, Namespace: api.SystemNamespace},
	}
	if _, err := cluster.Kube.CoreV1().ServiceAccounts(api.SystemNamespace).Create(ctx, sa, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create installer service account: %v", err)
	}
	clusterRole := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: extension.InstallerServiceAccount},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterroles"}, ResourceNames: []string{"kos-control-plane"}, Verbs: []string{"get", "update", "patch", "escalate"}},
			{APIGroups: []string{"apiextensions.k8s.io"}, Resources: []string{"customresourcedefinitions"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch"}},
			{APIGroups: []string{api.Group}, Resources: []string{"systemcomponents"}, Verbs: []string{"get", "list", "watch"}},
			{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterroles"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete", "bind", "escalate"}},
			{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterrolebindings"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}},
			{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"roles"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete", "bind", "escalate"}},
			{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"rolebindings"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}},
			{APIGroups: []string{"authorization.k8s.io"}, Resources: []string{"subjectaccessreviews"}, Verbs: []string{"create"}},
		},
	}
	if _, err := cluster.Kube.RbacV1().ClusterRoles().Create(ctx, clusterRole, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create installer cluster role: %v", err)
	}
	clusterBinding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: extension.InstallerServiceAccount},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: extension.InstallerServiceAccount},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: extension.InstallerServiceAccount, Namespace: api.SystemNamespace}},
	}
	if _, err := cluster.Kube.RbacV1().ClusterRoleBindings().Create(ctx, clusterBinding, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create installer cluster role binding: %v", err)
	}
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: extension.InstallerServiceAccount, Namespace: api.SystemNamespace},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{controllerbackend.ControllerRuntimeConfigMap, controllerbackend.CredentialBindingConfigMap, extension.ReadGroupsConfigMap}, Verbs: []string{"get", "update", "patch"}},
			{APIGroups: []string{""}, Resources: []string{"services", "serviceaccounts"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}},
			{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "create", "update", "patch", "delete"}},
			{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}},
		},
	}
	if _, err := cluster.Kube.RbacV1().Roles(api.SystemNamespace).Create(ctx, role, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create installer role: %v", err)
	}
	roleBinding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: extension.InstallerServiceAccount, Namespace: api.SystemNamespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: extension.InstallerServiceAccount},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: extension.InstallerServiceAccount, Namespace: api.SystemNamespace}},
	}
	if _, err := cluster.Kube.RbacV1().RoleBindings(api.SystemNamespace).Create(ctx, roleBinding, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create installer role binding: %v", err)
	}
}

// seedRuntimeRegistrations writes the two run registration ConfigMaps the
// install command pre-creates, carrying revision 0.
func seedRuntimeRegistrations(t *testing.T, cluster *harness.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	ledger := approval.InitialLedger()
	data, err := approval.LedgerData(*ledger)
	if err != nil {
		t.Fatalf("render initial ledger: %v", err)
	}
	data[controllerbackend.ControllerRuntimeConfigKey] = "[]"
	data[approval.DiagnosticsKey] = "[]"
	createRegistration := func(name string, values map[string]string) {
		encoded := map[string]any{}
		for key, value := range values {
			encoded[key] = value
		}
		object := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{
				"name": name, "namespace": api.SystemNamespace,
				"labels": map[string]any{
					markers.ManagedBy:                        write.ManagedByValue,
					controllerbackend.ControllerBackendLabel: "true",
					controllerbackend.InstallLabel:           api.SystemNamespace,
				},
			},
			"data": encoded,
		}}
		if _, err := cluster.Dynamic.Resource(configMapsGVR).Namespace(api.SystemNamespace).Create(ctx, object, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create registration %s: %v", name, err)
		}
	}
	createRegistration(controllerbackend.ControllerRuntimeConfigMap, data)
	createRegistration(controllerbackend.CredentialBindingConfigMap, map[string]string{controllerbackend.CredentialBindingConfigKey: "[]"})
}

func approvalEntryFor(digest, namespace string) approval.Entry {
	return approval.Entry{
		Component: declarationName, PackageDigest: digest, Controller: "widget",
		Group: "widgets.example.test", Resource: "gadgets", Namespace: namespace,
	}
}

func registrationEntries(t *testing.T, data map[string]string) []map[string]any {
	t.Helper()
	var entries []map[string]any
	if err := json.Unmarshal([]byte(data[controllerbackend.ControllerRuntimeConfigKey]), &entries); err != nil {
		t.Fatalf("decode registrations %q: %v", data[controllerbackend.ControllerRuntimeConfigKey], err)
	}
	return entries
}

func registrationEntryOf(t *testing.T, entries []map[string]any, component, controller string) map[string]any {
	t.Helper()
	for _, entry := range entries {
		if entry["component"] == component && entry["controller"] == controller {
			return entry
		}
	}
	t.Fatalf("registrations %+v carry no entry for %s/%s", entries, component, controller)
	return nil
}

func bindingEnabled(ledger *approval.Ledger, entry approval.Entry) bool {
	for _, binding := range ledger.Bindings {
		if binding.Entry == entry {
			return binding.Enabled
		}
	}
	return false
}

func registrationData(t *testing.T, cluster *harness.Cluster) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	object, err := cluster.Dynamic.Resource(configMapsGVR).Namespace(api.SystemNamespace).
		Get(ctx, controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read run registration: %v", err)
	}
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		t.Fatalf("decode run registration: %v", err)
	}
	return data
}

func diagnostics(t *testing.T, data map[string]string) []approval.Diagnostic {
	t.Helper()
	var items []approval.Diagnostic
	if err := json.Unmarshal([]byte(data[approval.DiagnosticsKey]), &items); err != nil {
		t.Fatalf("decode diagnostics %q: %v", data[approval.DiagnosticsKey], err)
	}
	return items
}

func diagnosticsOrNil(t *testing.T, cluster *harness.Cluster) []approval.Diagnostic {
	t.Helper()
	return diagnostics(t, registrationData(t, cluster))
}

func roleVerbs(t *testing.T, client dynamic.Interface, namespace, name, resource string) ([]string, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	object, err := client.Resource(rolesGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read role %s/%s: %v", namespace, name, err)
	}
	rules, _, err := unstructured.NestedSlice(object.Object, "rules")
	if err != nil {
		t.Fatalf("decode role rules: %v", err)
	}
	var verbs []string
	for _, raw := range rules {
		rule, _ := raw.(map[string]any)
		if !containsValue(rule["resources"], resource) {
			continue
		}
		list, _ := rule["verbs"].([]any)
		for _, item := range list {
			if text, _ := item.(string); text != "" {
				verbs = append(verbs, text)
			}
		}
	}
	return verbs, true
}

func containsValue(raw any, want string) bool {
	list, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func containsVerb(verbs []string, want string) bool {
	for _, verb := range verbs {
		if verb == want {
			return true
		}
	}
	return false
}

func deleteAllowed(t *testing.T, cluster *harness.Cluster, namespace, resource string) bool {
	t.Helper()
	return deleteAllowedFor(t, cluster, backendUser, "widgets.example.test", namespace, resource)
}

func deleteAllowedFor(t *testing.T, cluster *harness.Cluster, user, group, namespace, resource string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		User: user,
		ResourceAttributes: &authorizationv1.ResourceAttributes{
			Group: group, Resource: resource, Namespace: namespace, Verb: "delete",
		},
	}}
	answer, err := cluster.Kube.AuthorizationV1().SubjectAccessReviews().Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create SubjectAccessReview: %v", err)
	}
	return answer.Status.Allowed
}

// TestSharedDeleteApproval__official_identity_observes_namespaces_without_namespace_read
// pins KOSD-C-115/C-125/C-126: the installation identity cannot read
// Namespace objects, so the approval round must use a dry-run Role create; a
// present namespace grants delete through the written RoleBinding, an absent
// one is refused as NamespaceDenied, and a probe the API server refuses leaves
// the entry unverified without granting.
func TestSharedDeleteApproval__official_identity_observes_namespaces_without_namespace_read(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, "team-a")
	cluster.EnsureNamespace(t, "team-b")
	cluster.InstallCRD(t, "widgets.example.test", "v1", "Gadget", "gadgets", true)
	cluster.InstallCRD(t, "widgets2.example.test", "v1", "OtherGadget", "othergadgets", true)
	installOfficialIdentity(t, cluster)
	seedRuntimeRegistrations(t, cluster)

	artifacts := extension.MemoryArtifacts{}
	content, digest, err := extension.Pack(declaration(), nil)
	if err != nil {
		t.Fatalf("pack declaration: %v", err)
	}
	artifacts["test://"+declarationName] = content
	cluster.InstallPackage(t, declarationName, declaration(), artifacts)

	installer := cluster.DynamicAs(t, installerUser)
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	if _, err := installer.Resource(namespacesGVR).Get(ctx, "team-a", metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("official installation identity namespaces get = %v, want Forbidden", err)
	}

	options := extension.ControllerBackendOptions{
		Namespace:                  api.SystemNamespace,
		Applications:               []string{"team-a"},
		SharedClassDeleteApprovals: &approval.Input{Revision: "1", Entries: []approval.Entry{approvalEntryFor(digest, "team-a")}},
		Artifacts:                  artifacts,
	}
	if err := extension.ReconcileControllerBackends(ctx, installer, options); err != nil {
		t.Fatalf("reconcile with an existing declared namespace: %v", err)
	}
	verbs, found := roleVerbs(t, cluster.Dynamic, "team-a", backendAccount, "gadgets")
	if !found || !containsVerb(verbs, "delete") {
		t.Fatalf("team-a role verbs = %v (found=%t), diagnostics=%+v, want delete after the dry-run probe succeeded", verbs, found, diagnosticsOrNil(t, cluster))
	}
	if !deleteAllowed(t, cluster, "team-a", "gadgets") {
		t.Fatal("the written RoleBinding does not allow the backend account to delete")
	}
	if _, found := roleVerbs(t, cluster.Dynamic, "team-a", probeRoleName, "gadgets"); found {
		t.Fatal("the dry-run namespace probe Role persisted")
	}
	data := registrationData(t, cluster)
	if data[approval.RevisionKey] != "1" {
		t.Fatalf("lastAcceptedRevision = %q, want 1", data[approval.RevisionKey])
	}
	ledger, present, err := approval.ParseLedger(data)
	if err != nil || !present {
		t.Fatalf("parse ledger: present=%v err=%v", present, err)
	}
	entry := approvalEntryFor(digest, "team-a")
	if ledger.States[entry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("entry state = %q, want active", ledger.States[entry.CanonicalKey()])
	}
	if len(ledger.Bindings) != 1 || ledger.Bindings[0].ServiceAccountUID == "" {
		t.Fatalf("bindings = %+v, want the live account UID recorded", ledger.Bindings)
	}
	if items := diagnostics(t, data); len(items) != 0 {
		t.Fatalf("diagnostics = %+v, want empty after a valid approval", items)
	}

	otherInstallation := cluster.InstallPackage(t, "other-classes", otherDeclaration(), artifacts)
	otherComponent, ok := otherInstallation.Component("other-classes")
	if !ok || otherComponent.Digest == "" {
		t.Fatalf("second component digest missing: found=%v component=%+v", ok, otherComponent)
	}
	otherDigest := otherComponent.Digest
	otherAccount := "other-classes-controller"
	otherUser := harness.ServiceAccountUser(api.SystemNamespace, otherAccount)

	// A declared namespace that no longer exists is refused as
	// SharedDeleteApprovalNamespaceDenied without aborting the round: the
	// retained entry keeps its grant and a previously unapproved valid backend
	// completes authorization, SAR and registration in the same round.
	teamB := approvalEntryFor(otherDigest, "team-b")
	teamB.Component = "other-classes"
	teamB.Group = "widgets2.example.test"
	teamB.Resource = "othergadgets"
	options.Applications = []string{"team-a", "team-a-missing", "team-b"}
	missing := approvalEntryFor(digest, "team-a-missing")
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{entry, missing, teamB}}
	if err := extension.ReconcileControllerBackends(ctx, installer, options); err != nil {
		t.Fatalf("reconcile with a vanished declared namespace aborted an unrelated valid backend: %v", err)
	}
	data = registrationData(t, cluster)
	items := diagnostics(t, data)
	foundDenied := false
	for _, item := range items {
		if item.Code == approval.CodeNamespaceDenied && item.Namespace == "team-a-missing" {
			foundDenied = true
		}
	}
	if !foundDenied {
		t.Fatalf("diagnostics = %+v, want %s for team-a-missing", items, approval.CodeNamespaceDenied)
	}
	verbs, found = roleVerbs(t, cluster.Dynamic, "team-a", backendAccount, "gadgets")
	if !found || !containsVerb(verbs, "delete") {
		t.Fatalf("team-a role verbs after the missing namespace round = %v (found=%t), want delete retained", verbs, found)
	}
	if len(items) != 1 {
		t.Fatalf("diagnostics = %+v, want only the vanished namespace refused", items)
	}
	verbs, found = roleVerbs(t, cluster.Dynamic, "team-b", otherAccount, "othergadgets")
	if !found || !containsVerb(verbs, "delete") {
		t.Fatalf("team-b role verbs = %v (found=%t), want delete after the valid backend completed", verbs, found)
	}
	if !deleteAllowedFor(t, cluster, otherUser, "widgets2.example.test", "team-b", "othergadgets") {
		t.Fatal("the valid backend's RoleBinding does not allow the backend account to delete")
	}
	ledger, present, err = approval.ParseLedger(data)
	if err != nil || !present {
		t.Fatalf("parse ledger after the missing namespace round: present=%v err=%v", present, err)
	}
	if ledger.States[teamB.CanonicalKey()] != approval.StateActive || !bindingEnabled(ledger, teamB) {
		t.Fatalf("team-b state = %q bindings = %+v, want active with a recorded binding",
			ledger.States[teamB.CanonicalKey()], ledger.Bindings)
	}
	validRegistration := registrationEntryOf(t, registrationEntries(t, data), "other-classes", "widget")
	if validRegistration["permissionsVerified"] != true {
		t.Fatalf("valid backend registration = %+v, want permissionsVerified", validRegistration)
	}

	// A namespace the API server refuses to admit a probe into is evidence
	// failure, not a missing namespace: SharedDeletePermissionUnverified and
	// no grant for that entry.
	terminating := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace",
		"metadata": map[string]any{"name": "team-terminating"},
		"spec":     map[string]any{"finalizers": []any{"kubernetes"}},
	}}
	if _, err := cluster.Dynamic.Resource(namespacesGVR).Create(ctx, terminating, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create terminating namespace: %v", err)
	}
	if err := cluster.Dynamic.Resource(namespacesGVR).Delete(ctx, "team-terminating", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("mark namespace terminating: %v", err)
	}
	options.Applications = []string{"team-a", "team-b", "team-terminating"}
	unobservable := approvalEntryFor(digest, "team-terminating")
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "3", Entries: []approval.Entry{entry, teamB, unobservable}}
	if err := extension.ReconcileControllerBackends(ctx, installer, options); err != nil {
		t.Fatalf("reconcile with an unobservable namespace aborted an unrelated valid backend: %v", err)
	}
	data = registrationData(t, cluster)
	items = diagnostics(t, data)
	foundUnverified := false
	for _, item := range items {
		if item.Code == approval.CodePermissionUnverified && item.Namespace == "team-terminating" {
			foundUnverified = true
		}
	}
	if !foundUnverified {
		t.Fatalf("diagnostics = %+v, want %s for team-terminating", items, approval.CodePermissionUnverified)
	}
	if verbs, found := roleVerbs(t, cluster.Dynamic, "team-terminating", backendAccount, "gadgets"); found && containsVerb(verbs, "delete") {
		t.Fatalf("unobservable namespace still received delete: %v", verbs)
	}
	verbs, found = roleVerbs(t, cluster.Dynamic, "team-a", backendAccount, "gadgets")
	if !found || !containsVerb(verbs, "delete") {
		t.Fatalf("team-a role verbs after the unobservable round = %v (found=%t), want delete retained", verbs, found)
	}
	verbs, found = roleVerbs(t, cluster.Dynamic, "team-b", otherAccount, "othergadgets")
	if !found || !containsVerb(verbs, "delete") {
		t.Fatalf("team-b role verbs after the unobservable round = %v (found=%t), want delete retained", verbs, found)
	}
}
