package extension

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/approval"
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

// ReadGrantOptions configure the installation's controller: where the kernel
// publishes the groups it serves, how often to reconcile, and where the
// installed components' packages are read from.
type ReadGrantOptions struct {
	// Namespace carries the kernel's read-group handoff.
	Namespace string
	// Interval is how often the controller reconciles; zero selects the
	// default.
	Interval time.Duration
	// Artifacts resolves a component's package reference to its bytes.
	Artifacts ArtifactSource
	// Applications are the application namespaces the installation approved;
	// the extension write grants are scoped to them and to Namespace
	// (ADM-C-54, KOSD-C-103).
	Applications []string
	// Approvals are the installation's independent controller approvals; they
	// are the only source of the ADR-059 shared class delete exception.
	Approvals []ControllerApproval
	// SharedClassDeleteApprovals is the strict ADM-C-71 startup argument. Nil
	// means the parameter was omitted; non-nil carries its own revision,
	// including an explicit empty list.
	SharedClassDeleteApprovals *approval.Input
	// ExecutorNamespace is where the extension executor's identity lives.
	ExecutorNamespace string
	// Log records definition conflicts; nil discards them.
	Log *slog.Logger
}

// RunReadGrantController watches the installed components as the installation.
// It creates the object definitions their packages declare and writes exactly
// the groups those definitions serve into the control-plane role, so a component
// loaded after the installation is both defined and readable without another
// installer run (ADR-046, KOSD-C-04, KOSD-C-19, KOSD-C-79).
func RunReadGrantController(ctx context.Context, client dynamic.Interface, options ReadGrantOptions) error {
	options.Namespace = strings.TrimSpace(options.Namespace)
	if options.Interval <= 0 {
		options.Interval = 5 * time.Second
	}
	ticker := time.NewTicker(options.Interval)
	defer ticker.Stop()
	for {
		if err := ReconcileReadGrant(ctx, client, options); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// ReconcileReadGrant runs one definition, read-grant, user-write and
// controller-backend pass. A missing handoff is the kernel's first pass not
// having completed yet; the next tick retries.
func ReconcileReadGrant(ctx context.Context, client dynamic.Interface, options ReadGrantOptions) error {
	if client == nil {
		return nil
	}
	handoff, err := readHandoffGroups(ctx, client, options.Namespace)
	if err != nil {
		return err
	}
	components, err := InstalledDefinitions(ctx, client, options.Artifacts)
	if err != nil {
		return err
	}
	definitions, err := ApplyObjectDefinitions(ctx, client, components)
	if err != nil {
		return err
	}
	if options.Log != nil {
		for _, conflict := range definitions.Conflicts {
			options.Log.Warn("object definition conflict", "component", conflict.Component,
				"definition", conflict.Definition, "reason", conflict.Message)
		}
	}
	// The handoff is a candidate, never a definition source: a group enters the
	// role only when a declared class is actually served by its definition
	// (ADR-046).
	candidates := append(handoff, declaredDefinitionGroups(components)...)
	if err := ApplyReadGrant(ctx, client, ControlPlaneRoleName, confirmedGroups(candidates, definitions.ServedGroups)); err != nil {
		return err
	}
	// The same installation identity keeps the dedicated user-write grants in
	// step with the installed components (ADR-048, KOSD-C-103). A component
	// disabled or deleted here loses its grants; a reinstall starts fresh.
	installed, err := InstalledComponents(ctx, client, options.Artifacts)
	if err != nil {
		return err
	}
	// A declared namespace that is absent or whose probe cannot be answered
	// only loses its own grants; it must not abort the definition, read-grant
	// and controller-backend passes of this round (KOSD-C-126, KOSD-C-127).
	grantable := make([]string, 0, len(options.Applications))
	for _, namespace := range options.Applications {
		if namespace == "" {
			continue
		}
		if exists, known := probeNamespaceExists(ctx, client, namespace); known && exists {
			grantable = append(grantable, namespace)
		}
	}
	namespaces := append([]string{options.Namespace}, grantable...)
	if err := ReconcileWriteGrants(ctx, client, installed, WriteGrantOptions{
		Namespaces:        namespaces,
		ExecutorNamespace: options.ExecutorNamespace,
		Log:               options.Log,
	}); err != nil {
		return err
	}
	// The same resident identity carries the controller backends a component
	// loaded after the install command declares, and revokes the ones its
	// declaration no longer names (ADR-051, KOSD-C-106, KOSD-C-111).
	return ReconcileControllerBackends(ctx, client, ControllerBackendOptions{
		Namespace:                  options.Namespace,
		Applications:               options.Applications,
		Approvals:                  options.Approvals,
		SharedClassDeleteApprovals: options.SharedClassDeleteApprovals,
		Artifacts:                  options.Artifacts,
	})
}

// readHandoffGroups reads the groups the kernel published for the installed
// classes. A missing handoff is not an error: the controller derives the same
// groups from the packages.
func readHandoffGroups(ctx context.Context, client dynamic.Interface, namespace string) ([]string, error) {
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(namespace).Get(ctx, ReadGroupsConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s/%s: %w", namespace, ReadGroupsConfigMap, err)
	}
	encoded, present, err := unstructured.NestedString(object.Object, "data", ReadGroupsKey)
	if err != nil || !present {
		return nil, err
	}
	var groups []string
	if err := json.Unmarshal([]byte(encoded), &groups); err != nil {
		return nil, fmt.Errorf("decode %s: %w", ReadGroupsKey, err)
	}
	return groups, nil
}

// declaredDefinitionGroups returns the groups the installed components' classes
// name, so a grant does not wait for the kernel's handoff.
func declaredDefinitionGroups(components []DefinitionComponent) []string {
	classes := make([]ObjectClass, 0)
	for _, component := range components {
		if component.IsWithdrawn {
			continue
		}
		classes = append(classes, component.Classes...)
	}
	return DeclaredGroups(classes)
}

// confirmedGroups keeps the candidate groups a served definition stands behind.
func confirmedGroups(candidates, served []string) []string {
	confirmed := map[string]bool{}
	for _, group := range served {
		confirmed[group] = true
	}
	kept := make([]string, 0, len(candidates))
	for _, group := range normalizeExtensionGroups(candidates) {
		if confirmed[group] {
			kept = append(kept, group)
		}
	}
	return kept
}
