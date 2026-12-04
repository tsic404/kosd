package extension

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
)

// InstallerServiceAccount is the identity the installation's read-grant
// controller runs as. It is not the control-plane identity: KOSD-C-04 gives
// cluster-scoped permissions to the installation, not to the control plane.
const InstallerServiceAccount = "kos-installer"

// InstallerClusterRole is the only cluster-scoped role the controller may
// write. The name is the installation's contract, and the role it writes is
// the control plane's read grant.
const InstallerClusterRole = "kos-installer"

// StaticControlPlaneGroups are the API groups the rendered control-plane role
// always covers. Any other rule is an extension group the installation wrote.
// The names are the installation's render contract; a test compares both
// lists so the controller cannot mistake a static rule for an extension one.
func StaticControlPlaneGroups() []string {
	return []string{
		"",
		api.Group,
		"apiextensions.k8s.io",
		"admissionregistration.k8s.io",
		"storage.k8s.io",
		"networking.k8s.io",
		"rbac.authorization.k8s.io",
	}
}

// ApplyReadGrant replaces the extension rules of the control-plane role with
// exactly groups, keeping the static rules. The installation's controller runs
// this after the kernel publishes the groups it serves; the control-plane
// identity never writes the cluster-scoped grant (KOSD-C-04, KOSD-C-79).
func ApplyReadGrant(ctx context.Context, client dynamic.Interface, roleName string, groups []string) error {
	if client == nil {
		return nil
	}
	resource := client.Resource(schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles",
	})
	role, err := resource.Get(ctx, roleName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read cluster role %s: %w", roleName, err)
	}
	if role.GetLabels()[markers.ManagedBy] == "" {
		return nil
	}
	groups = normalizeExtensionGroups(groups)
	static := map[string]bool{}
	for _, group := range StaticControlPlaneGroups() {
		static[group] = true
	}
	rules, _, err := unstructured.NestedSlice(role.Object, "rules")
	if err != nil {
		return fmt.Errorf("read cluster role %s rules: %w", roleName, err)
	}
	kept := make([]any, 0, len(rules)+1)
	for _, raw := range rules {
		rule, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		values, ok := rule["apiGroups"].([]any)
		if !ok {
			continue
		}
		extension := false
		for _, value := range values {
			if group, ok := value.(string); ok && !static[group] {
				extension = true
				break
			}
		}
		if extension {
			continue
		}
		kept = append(kept, raw)
	}
	if len(groups) > 0 {
		apiGroups := make([]any, 0, len(groups))
		for _, group := range groups {
			apiGroups = append(apiGroups, group)
		}
		kept = append(kept, map[string]any{
			"apiGroups": apiGroups,
			"resources": []any{"*"},
			"verbs":     []any{"get", "list", "watch"},
		})
	}
	if reflect.DeepEqual(rules, kept) {
		return nil
	}
	updated := role.DeepCopy()
	updated.Object["rules"] = kept
	if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{FieldManager: InstallerServiceAccount}); err != nil {
		return fmt.Errorf("write cluster role %s: %w", roleName, err)
	}
	return nil
}

// normalizeExtensionGroups keeps only DNS-named extension groups: core has
// no extension class, the kernel group is not an extension, and a static rule
// is never part of the grant. Sorting makes the comparison against the stored
// role stable.
func normalizeExtensionGroups(groups []string) []string {
	static := map[string]bool{}
	for _, group := range StaticControlPlaneGroups() {
		static[group] = true
	}
	seen := map[string]bool{}
	kept := make([]string, 0, len(groups))
	for _, group := range groups {
		if group == "" || group == api.Group || static[group] || seen[group] {
			continue
		}
		if len(validation.IsDNS1123Subdomain(group)) > 0 {
			continue
		}
		seen[group] = true
		kept = append(kept, group)
	}
	sort.Strings(kept)
	return kept
}

// servedExtensionGroups filters the handoff against the API groups the cluster
// actually serves as object definitions. The handoff ConfigMap is writable by
// the control-plane identity, so a group it names is not trusted on its own:
// only a group with a served CustomResourceDefinition is an extension group
// this controller may grant (KOSD-C-19, KOSD-C-79).
func servedExtensionGroups(ctx context.Context, client dynamic.Interface, groups []string) ([]string, error) {
	list, err := client.Resource(schema.GroupVersionResource{
		Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions",
	}).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list object definitions: %w", err)
	}
	served := map[string]bool{}
	for index := range list.Items {
		item := &list.Items[index]
		group, found, err := unstructured.NestedString(item.Object, "spec", "group")
		if err != nil || !found || !definitionServed(item) {
			continue
		}
		served[group] = true
	}
	kept := make([]string, 0, len(groups))
	for _, group := range normalizeExtensionGroups(groups) {
		if served[group] {
			kept = append(kept, group)
		}
	}
	return kept, nil
}

// definitionServed reports whether the definition has at least one served
// version and the API server marked it Established. A definition that exists
// but serves nothing cannot make its group readable (KOSD-C-19).
func definitionServed(item *unstructured.Unstructured) bool {
	versions, found, err := unstructured.NestedSlice(item.Object, "spec", "versions")
	if err != nil || !found {
		return false
	}
	anyServed := false
	for _, raw := range versions {
		version, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if served, ok := version["served"].(bool); ok && served {
			anyServed = true
			break
		}
	}
	if !anyServed {
		return false
	}
	conditions, found, err := unstructured.NestedSlice(item.Object, "status", "conditions")
	if err != nil || !found {
		return false
	}
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if condition["type"] == "Established" && condition["status"] == "True" {
			return true
		}
	}
	return false
}

// RunReadGrantController watches the kernel's read-group handoff and applies
// the grant as the installation. It is the automatic path for a component
// loaded after the installation: the kernel publishes the groups, this loop
// writes the role, and the next sweep delivers the class.
func RunReadGrantController(ctx context.Context, client dynamic.Interface, namespace string, interval time.Duration) error {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := reconcileReadGrant(ctx, client, namespace); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// reconcileReadGrant reads the handoff once and applies it. A missing handoff
// is the kernel's first pass not having completed yet; the next tick retries.
func reconcileReadGrant(ctx context.Context, client dynamic.Interface, namespace string) error {
	if client == nil {
		return nil
	}
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(namespace).Get(ctx, ReadGroupsConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s/%s: %w", namespace, ReadGroupsConfigMap, err)
	}
	encoded, present, err := unstructured.NestedString(object.Object, "data", ReadGroupsKey)
	if err != nil || !present {
		return err
	}
	var groups []string
	if err := json.Unmarshal([]byte(encoded), &groups); err != nil {
		return fmt.Errorf("decode %s: %w", ReadGroupsKey, err)
	}
	groups, err = servedExtensionGroups(ctx, client, groups)
	if err != nil {
		return err
	}
	return ApplyReadGrant(ctx, client, ControlPlaneRoleName, groups)
}
