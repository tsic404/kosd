package extension

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sort"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// WriteExecutorServiceAccount is the identity the installation's extension
// executor runs as (ADR-048). It is not the control-plane identity and not the
// installation identity: only this account is bound to the dedicated grants
// below.
const WriteExecutorServiceAccount = "kos-extension-writer"

// WriteGrantPrefix names every dedicated write grant the installation creates.
// The name is the installation's contract; the control plane never writes one.
const WriteGrantPrefix = "kos-writer-"

// Write grant labels let the installation find and withdraw exactly the grants
// it created for one component (KOSD-C-103).
const (
	// WriteGrantLabel names the component a grant belongs to.
	WriteGrantLabel = "kos.tsic.top/extension-write-grant"
	// WriteGrantScopeLabel distinguishes the namespaced and cluster-scoped
	// grant of one component.
	WriteGrantScopeLabel = "kos.tsic.top/extension-write-scope"
	// WriteGrantNamespaced and WriteGrantCluster are its two values.
	WriteGrantNamespaced = "namespaced"
	WriteGrantCluster    = "cluster"
)

// writeVerbs are the user-write verbs KOSD-C-103 authorizes: create, rewrite
// (including the accepted placeholder's result) and single-object delete. No
// wildcard, subresource, bulk delete or permission-management verb is granted.
var writeVerbs = []string{"create", "update", "delete", "patch"}

// WriteGrantOptions configures the installation's write-grant reconciliation.
type WriteGrantOptions struct {
	// Namespaces are the namespaces the installation approved for namespaced
	// user writes: its own and the application namespaces the operator declared
	// (ADM-C-54). A request or declaration never widens them.
	Namespaces []string
	// ExecutorAccount is the service account the grants bind; empty selects
	// WriteExecutorServiceAccount.
	ExecutorAccount string
	// ExecutorNamespace is where that account lives.
	ExecutorNamespace string
	// Log records withdrawals; nil discards them.
	Log *slog.Logger
}

// writeGrant is one dedicated role and the binding that attaches it to the
// executor identity.
type writeGrant struct {
	name              string
	namespace         string
	rules             []any
	labels            map[string]any
	scope             string
	executorAccount   string
	executorNamespace string
}

// ReconcileWriteGrants keeps the installation's dedicated user-write grants in
// step with the installed components (ADR-048, KOSD-C-103). Each active
// component gets one namespaced Role per approved namespace and one ClusterRole
// for its cluster-scoped classes; every grant is bound only to the executor
// identity. A disabled or deleting component loses its grants, and a reinstall
// starts with a fresh set.
func ReconcileWriteGrants(ctx context.Context, client dynamic.Interface, components []InstalledComponent, options WriteGrantOptions) error {
	if client == nil {
		return nil
	}
	account := options.ExecutorAccount
	if account == "" {
		account = WriteExecutorServiceAccount
	}
	namespace := options.ExecutorNamespace
	if namespace == "" {
		namespace = api.SystemNamespace
	}
	desired := desiredWriteGrants(components, options.Namespaces, account, namespace)
	if err := reconcileNamespacedGrants(ctx, client, desired, options); err != nil {
		return err
	}
	return reconcileClusterGrants(ctx, client, desired)
}

// desiredWriteGrants turns the active components' writable classes into the
// dedicated grants they need. A class whose declaration sets its writers empty
// needs no grant: no session role writes it (KOSD-C-59).
func desiredWriteGrants(components []InstalledComponent, namespaces []string, account, namespace string) []writeGrant {
	approved := normalizeNamespaces(namespaces)
	grants := make([]writeGrant, 0)
	for _, component := range components {
		if !component.Active() || component.Loaded.Identifier == "" || component.Name == "" {
			continue
		}
		namespaced := make([]any, 0)
		cluster := make([]any, 0)
		for _, class := range component.Loaded.Contributions.ObjectClasses {
			if !component.Writable(class.Group, class.Kind) {
				continue
			}
			rule := map[string]any{
				"apiGroups": []any{class.Group},
				"resources": []any{class.Resource},
				"verbs":     toAny(writeVerbs),
			}
			if class.Namespaced {
				namespaced = append(namespaced, rule)
				continue
			}
			cluster = append(cluster, rule)
		}
		if len(namespaced) > 0 {
			for _, target := range approved {
				namespacedLabels := map[string]any{
					markers.ManagedBy:    write.ManagedByValue,
					WriteGrantLabel:      component.Name,
					WriteGrantScopeLabel: WriteGrantNamespaced,
				}
				grants = append(grants, writeGrant{
					name:              WriteGrantPrefix + component.Name,
					namespace:         target,
					rules:             namespaced,
					labels:            namespacedLabels,
					scope:             WriteGrantNamespaced,
					executorAccount:   account,
					executorNamespace: namespace,
				})
			}
		}
		if len(cluster) > 0 {
			clusterLabels := map[string]any{
				markers.ManagedBy:    write.ManagedByValue,
				WriteGrantLabel:      component.Name,
				WriteGrantScopeLabel: WriteGrantCluster,
			}
			grants = append(grants, writeGrant{
				name:              WriteGrantPrefix + component.Name,
				rules:             cluster,
				labels:            clusterLabels,
				scope:             WriteGrantCluster,
				executorAccount:   account,
				executorNamespace: namespace,
			})
		}
	}
	sort.SliceStable(grants, func(left, right int) bool {
		if grants[left].namespace != grants[right].namespace {
			return grants[left].namespace < grants[right].namespace
		}
		return grants[left].name < grants[right].name
	})
	return grants
}

// reconcileNamespacedGrants writes and withdraws the namespaced Roles and
// RoleBindings across the approved namespaces.
func reconcileNamespacedGrants(ctx context.Context, client dynamic.Interface, grants []writeGrant, options WriteGrantOptions) error {
	want := map[string]writeGrant{}
	for _, grant := range grants {
		if grant.scope != WriteGrantNamespaced {
			continue
		}
		want[grant.namespace+"/"+grant.name] = grant
	}
	approved := map[string]bool{}
	for _, namespace := range normalizeNamespaces(options.Namespaces) {
		approved[namespace] = true
	}
	// A namespace the installation no longer approves loses its grants: the
	// executor must not keep a write position the current plan does not name
	// (KOSD-C-103).
	if err := pruneUnapprovedNamespaces(ctx, client, approved); err != nil {
		return err
	}
	for _, namespace := range normalizeNamespaces(options.Namespaces) {
		roles := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).Namespace(namespace)
		bindings := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}).Namespace(namespace)
		// One namespace's grants only: the client interface is namespaced, and
		// a grant of another namespace would be refused or misapplied.
		scoped := map[string]writeGrant{}
		for key, grant := range want {
			if grant.namespace == namespace {
				scoped[key] = grant
			}
		}
		if err := pruneGrants(ctx, roles, bindings, scoped, namespace, options); err != nil {
			return err
		}
	}
	return nil
}

// reconcileClusterGrants writes and withdraws the cluster-scoped grants.
func reconcileClusterGrants(ctx context.Context, client dynamic.Interface, grants []writeGrant) error {
	roles := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"})
	bindings := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"})
	want := map[string]writeGrant{}
	for _, grant := range grants {
		if grant.scope != WriteGrantCluster {
			continue
		}
		want["/"+grant.name] = grant
	}
	return pruneGrants(ctx, roles, bindings, want, "", WriteGrantOptions{})
}

// pruneGrants makes the stored roles and bindings of one scope equal to want:
// the desired grant is written, and every grant the installation owns that is
// no longer wanted is withdrawn (KOSD-C-103).
func pruneGrants(ctx context.Context, roles, bindings dynamic.ResourceInterface, want map[string]writeGrant, namespace string, options WriteGrantOptions) error {
	stored, err := roles.List(ctx, metav1.ListOptions{LabelSelector: markers.ManagedBy + "=" + write.ManagedByValue})
	if err != nil {
		return fmt.Errorf("list write grants: %w", err)
	}
	owned := map[string]bool{}
	for index := range stored.Items {
		role := &stored.Items[index]
		if role.GetLabels()[WriteGrantLabel] == "" {
			continue
		}
		key := namespace + "/" + role.GetName()
		owned[key] = true
		grant, wanted := want[key]
		if !wanted {
			if err := deleteGrants(ctx, roles, bindings, role.GetName()); err != nil {
				return err
			}
			if options.Log != nil {
				options.Log.Info("withdrew extension write grant", "role", role.GetName(), "namespace", namespace)
			}
			continue
		}
		if err := applyGrant(ctx, roles, grant); err != nil {
			return err
		}
	}
	for key, grant := range want {
		if owned[key] {
			continue
		}
		if err := applyGrant(ctx, roles, grant); err != nil {
			return err
		}
	}
	return reconcileBindings(ctx, bindings, want, namespace)
}

// applyGrant writes one Role or ClusterRole with exactly the desired rules.
func applyGrant(ctx context.Context, roles dynamic.ResourceInterface, grant writeGrant) error {
	current, err := roles.Get(ctx, grant.name, metav1.GetOptions{})
	desired := roleObject(grant)
	if apierrors.IsNotFound(err) {
		if _, err := roles.Create(ctx, desired, metav1.CreateOptions{FieldManager: InstallerServiceAccount}); err != nil {
			return fmt.Errorf("create write grant %s/%s: %w", grant.namespace, grant.name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read write grant %s/%s: %w", grant.namespace, grant.name, err)
	}
	existingRules, _, _ := unstructured.NestedSlice(current.Object, "rules")
	if sameRules(existingRules, grant.rules) {
		return nil
	}
	updated := current.DeepCopy()
	updated.Object["rules"] = grant.rules
	if _, err := roles.Update(ctx, updated, metav1.UpdateOptions{FieldManager: InstallerServiceAccount}); err != nil {
		return fmt.Errorf("update write grant %s/%s: %w", grant.namespace, grant.name, err)
	}
	return nil
}

// reconcileBindings keeps the bindings equal to the wanted grants and points
// every one at the executor identity alone. A binding whose subject or role
// drifted is rewritten: the installation is the only writer of these objects
// and the executor must not keep a binding the declaration no longer defines
// (KOSD-C-103).
func reconcileBindings(ctx context.Context, bindings dynamic.ResourceInterface, want map[string]writeGrant, namespace string) error {
	stored, err := bindings.List(ctx, metav1.ListOptions{LabelSelector: markers.ManagedBy + "=" + write.ManagedByValue})
	if err != nil {
		return fmt.Errorf("list write grant bindings: %w", err)
	}
	owned := map[string]*unstructured.Unstructured{}
	for index := range stored.Items {
		binding := &stored.Items[index]
		if binding.GetLabels()[WriteGrantLabel] == "" {
			continue
		}
		key := namespace + "/" + binding.GetName()
		owned[key] = binding
		if _, wanted := want[key]; !wanted {
			if err := bindings.Delete(ctx, binding.GetName(), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete write grant binding %s/%s: %w", namespace, binding.GetName(), err)
			}
			delete(owned, key)
		}
	}
	for key, grant := range want {
		desired := bindingObject(grant, "Role")
		if grant.scope == WriteGrantCluster {
			desired = bindingObject(grant, "ClusterRole")
		}
		current, exists := owned[key]
		if !exists {
			if _, err := bindings.Create(ctx, desired, metav1.CreateOptions{FieldManager: InstallerServiceAccount}); err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("create write grant binding %s/%s: %w", namespace, grant.name, err)
			}
			continue
		}
		if sameBinding(current, desired) {
			continue
		}
		updated := current.DeepCopy()
		updated.Object["roleRef"] = desired.Object["roleRef"]
		updated.Object["subjects"] = desired.Object["subjects"]
		if _, err := bindings.Update(ctx, updated, metav1.UpdateOptions{FieldManager: InstallerServiceAccount}); err != nil {
			return fmt.Errorf("update write grant binding %s/%s: %w", namespace, grant.name, err)
		}
	}
	return nil
}

// sameBinding reports whether a stored binding already names the wanted role and
// subject.
func sameBinding(stored, desired *unstructured.Unstructured) bool {
	storedRole, _, _ := unstructured.NestedMap(stored.Object, "roleRef")
	desiredRole, _, _ := unstructured.NestedMap(desired.Object, "roleRef")
	storedSubjects, _, _ := unstructured.NestedSlice(stored.Object, "subjects")
	desiredSubjects, _, _ := unstructured.NestedSlice(desired.Object, "subjects")
	return reflect.DeepEqual(storedRole, desiredRole) && reflect.DeepEqual(storedSubjects, desiredSubjects)
}

// pruneUnapprovedNamespaces withdraws grants the installation owns in a
// namespace the current plan no longer approves.
func pruneUnapprovedNamespaces(ctx context.Context, client dynamic.Interface, approved map[string]bool) error {
	for _, resource := range []string{"roles", "rolebindings"} {
		items, err := client.Resource(schema.GroupVersionResource{
			Group: "rbac.authorization.k8s.io", Version: "v1", Resource: resource,
		}).List(ctx, metav1.ListOptions{LabelSelector: markers.ManagedBy + "=" + write.ManagedByValue})
		if err != nil {
			return fmt.Errorf("list write grants across namespaces: %w", err)
		}
		for index := range items.Items {
			item := &items.Items[index]
			if item.GetLabels()[WriteGrantLabel] == "" || approved[item.GetNamespace()] {
				continue
			}
			if err := client.Resource(schema.GroupVersionResource{
				Group: "rbac.authorization.k8s.io", Version: "v1", Resource: resource,
			}).Namespace(item.GetNamespace()).Delete(ctx, item.GetName(), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("withdraw write grant %s/%s: %w", item.GetNamespace(), item.GetName(), err)
			}
		}
	}
	return nil
}

// deleteGrants removes one grant and the binding that carries it.
func deleteGrants(ctx context.Context, roles, bindings dynamic.ResourceInterface, name string) error {
	if err := bindings.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete write grant binding %s: %w", name, err)
	}
	if err := roles.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete write grant %s: %w", name, err)
	}
	return nil
}

// roleObject builds the dedicated Role or ClusterRole.
func roleObject(grant writeGrant) *unstructured.Unstructured {
	kind := "Role"
	if grant.scope == WriteGrantCluster {
		kind = "ClusterRole"
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       kind,
		"metadata": map[string]any{
			"name":   grant.name,
			"labels": grant.labels,
		},
		"rules": grant.rules,
	}}
	if grant.namespace != "" {
		object.Object["metadata"].(map[string]any)["namespace"] = grant.namespace
	}
	return object
}

// bindingObject binds one grant to the executor identity, and to nothing else.
func bindingObject(grant writeGrant, roleKind string) *unstructured.Unstructured {
	kind := "RoleBinding"
	if grant.scope == WriteGrantCluster {
		kind = "ClusterRoleBinding"
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       kind,
		"metadata": map[string]any{
			"name":   grant.name,
			"labels": grant.labels,
		},
		"roleRef": map[string]any{
			"apiGroup": "rbac.authorization.k8s.io",
			"kind":     roleKind,
			"name":     grant.name,
		},
		"subjects": []any{map[string]any{
			"kind":      "ServiceAccount",
			"name":      grant.executorAccount,
			"namespace": grant.executorNamespace,
		}},
	}}
	if grant.namespace != "" {
		object.Object["metadata"].(map[string]any)["namespace"] = grant.namespace
	}
	return object
}

// sameRules compares the stored rules with the desired ones.
func sameRules(stored, desired []any) bool {
	if len(stored) != len(desired) {
		return false
	}
	for index := range stored {
		storedRule, ok := stored[index].(map[string]any)
		if !ok {
			return false
		}
		desiredRule, ok := desired[index].(map[string]any)
		if !ok {
			return false
		}
		if !sameList(storedRule["apiGroups"], desiredRule["apiGroups"]) ||
			!sameList(storedRule["resources"], desiredRule["resources"]) ||
			!sameList(storedRule["verbs"], desiredRule["verbs"]) {
			return false
		}
	}
	return true
}

// sameList compares two rule lists by value.
func sameList(left, right any) bool {
	leftList, leftOK := left.([]any)
	rightList, rightOK := right.([]any)
	if !leftOK || !rightOK || len(leftList) != len(rightList) {
		return false
	}
	for index := range leftList {
		if leftList[index] != rightList[index] {
			return false
		}
	}
	return true
}

// normalizeNamespaces keeps the approved namespaces in a stable order and
// drops duplicates.
func normalizeNamespaces(namespaces []string) []string {
	seen := map[string]bool{}
	kept := make([]string, 0, len(namespaces))
	for _, namespace := range namespaces {
		if namespace == "" || seen[namespace] {
			continue
		}
		seen[namespace] = true
		kept = append(kept, namespace)
	}
	sort.Strings(kept)
	return kept
}

// toAny converts a string slice for an unstructured document.
func toAny(values []string) []any {
	converted := make([]any, len(values))
	for index, value := range values {
		converted[index] = value
	}
	return converted
}
