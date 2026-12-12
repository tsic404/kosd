package restart

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/endpoint"
	"github.com/tsic404/kosd/pkg/install"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

// routeIngress is the resource the endpoint route objects are listed under.
var routeIngress = schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}

// fieldManager is the identity the endpoint reconciler writes its route objects
// with; the startup rebuild only removes a route that manager still owns.
const fieldManager = "kos-endpoint-reconciler"

// TestRestartRebuild__cleans_orphan_routes_with_installed_rbac restarts the
// endpoint reconciler as the identity the installation created, so the
// installation's own ClusterRole decides the cluster-wide route read the
// rebuild performs. A role that omits that read fails the restart the way it
// failed the deployed process, while the orphan cleanup proves the restart ran
// against current facts and only removed what it owned (KOSD-C-43, KOSD-C-44).
func TestRestartRebuild__cleans_orphan_routes_with_installed_rbac(t *testing.T) {
	world := harness.Start(t)
	installer := harness.InstallerIdentity()
	world.GrantClusterAdmin(t, installer)
	accounts := harness.OpenIdentity(t, nil, nil)
	clients := world.InstallClients(t, installer)
	runner, err := install.New(install.Config{
		Plan:          harness.InstallerPlan(nil),
		Dynamic:       clients.Dynamic,
		Kube:          clients.Kube,
		APIExtensions: clients.APIExtensions,
		Definitions:   harness.Definitions(t),
		Accounts:      accounts.Service,
		QuietWindow:   200 * time.Millisecond,
		SettleTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}
	var installErr error
	world.BindControlPlaneClaims(t, func() {
		_, installErr = runner.Install(context.Background())
	})
	if installErr != nil {
		t.Fatalf("install: %v", installErr)
	}

	ctx := context.Background()
	endpointObject := world.Create(t, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Endpoint",
		"metadata": map[string]any{
			"name": "kept", "namespace": harness.Namespace,
			"labels": map[string]any{"managed-by": write.ManagedByValue},
		},
		"spec": map[string]any{
			"kind": "http.host", "host": "kept.example.test", "targetApp": "kept",
		},
	}})
	// The endpoint's application keeps the ledger from treating the surviving
	// route as the route of a vanished target.
	world.Create(t, &unstructured.Unstructured{Object: harness.ApplicationManifest(
		"kept", harness.Namespace, "kept", harness.Namespace, nil, nil)})

	routes := world.Dynamic.Resource(routeIngress).Namespace(harness.Namespace)
	route := func(name, ownerUID, manager string) {
		t.Helper()
		labels := map[string]any{"managed-by": write.ManagedByValue}
		if ownerUID != "" {
			labels["owner-uid"] = ownerUID
		}
		_, err := routes.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "networking.k8s.io/v1",
			"kind":       "Ingress",
			"metadata":   map[string]any{"name": name, "namespace": harness.Namespace, "labels": labels},
			"spec": map[string]any{"rules": []any{map[string]any{
				"host": name + ".example.test",
				"http": map[string]any{"paths": []any{map[string]any{
					"path": "/", "pathType": "Prefix",
					"backend": map[string]any{"service": map[string]any{
						"name": name, "port": map[string]any{"name": "http"},
					}},
				}}},
			}}},
		}}, metav1.CreateOptions{FieldManager: manager})
		if err != nil {
			t.Fatalf("create route %s: %v", name, err)
		}
	}
	// stale is what a removed endpoint leaves behind: the reconciler wrote it,
	// and no endpoint carries its owner UID any more.
	route("stale", "00000000-0000-4000-8000-000000000000", fieldManager)
	// kept belongs to the endpoint that still exists.
	route("kept", string(endpointObject.GetUID()), fieldManager)
	// foreign carries the same labels but another writer owns its spec.
	route("foreign", "", "another-writer")

	// The restart: a fresh reconciler reads current facts as the installed
	// identity.
	control := world.DynamicAs(t, harness.ControlPlaneIdentity())
	reconciler := endpoint.NewReconciler(&write.Writer{Dynamic: control, Resources: world.Resources()}, nil)
	if err := reconciler.Rebuild(ctx); err != nil {
		t.Fatalf("startup rebuild as the installed identity: %v", err)
	}

	if _, err := routes.Get(ctx, "stale", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the orphan route survived the restart: err = %v", err)
	}
	for _, name := range []string{"kept", "foreign"} {
		if _, err := routes.Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("the restart removed route %s: %v", name, err)
		}
	}

	// The installed role grants the route read cluster-wide and keeps every
	// other cluster-scoped verb read-only (KOSD-C-04, KOSD-C-43, KOSD-C-44),
	// except the reference gate's one admission-configuration write.
	assertInstalledRouteRead(t, world)
}

// assertInstalledRouteRead reads the cluster role the installation wrote and
// requires the two route kinds to be readable cluster-wide, with no
// cluster-scoped write verb beyond the reference gate's admission
// configuration.
func assertInstalledRouteRead(t *testing.T, world *harness.Cluster) {
	t.Helper()
	role, err := world.Kube.RbacV1().ClusterRoles().Get(context.Background(), install.ControlPlaneName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the installed cluster role: %v", err)
	}
	// The install pass publishes the admission configuration that orders
	// reference introduction once the gate is ready, and removes it before the
	// gate stops (KOSD-C-99, KOSD-C-100, ADR-045). That configuration is the one
	// cluster-scoped write the control plane may hold; another group, another
	// resource, a wildcard or any extra verb is still a cluster-scoped write the
	// install path owns, not the control plane (KOSD-C-04).
	read := map[string]bool{"services": false, "ingresses": false}
	for _, policyRule := range role.Rules {
		if reason := routeRoleRuleViolation(policyRule); reason != "" {
			t.Fatalf("%s; only the reference gate's admission configuration may be written cluster-wide", reason)
		}
		for resource := range read {
			if slices.Contains(policyRule.Resources, resource) {
				if !slices.Equal(policyRule.Verbs, []string{"get", "list", "watch"}) {
					t.Fatalf("%s verbs = %v, want get, list and watch", resource, policyRule.Verbs)
				}
				read[resource] = true
			}
		}
	}
	for resource, granted := range read {
		if !granted {
			t.Fatalf("the installed cluster role grants no cluster-scoped %s read", resource)
		}
	}
}

// routeRoleRuleViolation names why one rule of the installed cluster role is not
// allowed; empty means read-only or the reference gate's admission
// configuration. Verbs are compared exactly, so deletecollection or an
// equal-length substitution cannot pass as a read (KOSD-C-04, KOSD-C-99).
func routeRoleRuleViolation(policyRule rbacv1.PolicyRule) string {
	// The kernel rule is the only rule over the KOS group, and it carries
	// nothing else: containment would let a rule mixing the kernel group with
	// another group or verb pass as the kernel rule.
	if slices.Contains(policyRule.APIGroups, api.Group) {
		if !slices.Equal(policyRule.APIGroups, []string{api.Group}) ||
			!slices.Equal(policyRule.Resources, []string{"*"}) ||
			!slices.Equal(policyRule.Verbs, []string{"*"}) {
			return fmt.Sprintf("rule over %v writes %v on %v", policyRule.APIGroups, policyRule.Verbs, policyRule.Resources)
		}
		return ""
	}
	referenceGateVerbs := slices.Sorted(slices.Values([]string{
		"get", "list", "watch", "create", "update", "patch", "delete",
	}))
	if slices.Equal(policyRule.APIGroups, []string{"admissionregistration.k8s.io"}) &&
		slices.Equal(policyRule.Resources, []string{"validatingwebhookconfigurations"}) {
		if !slices.Equal(slices.Sorted(slices.Values(policyRule.Verbs)), referenceGateVerbs) {
			return fmt.Sprintf("reference gate verbs = %v", policyRule.Verbs)
		}
		return ""
	}
	readVerbs := slices.Sorted(slices.Values([]string{"get", "list", "watch"}))
	if !slices.Equal(slices.Sorted(slices.Values(policyRule.Verbs)), readVerbs) {
		return fmt.Sprintf("the installed cluster role grants %v on %v, want exactly get, list and watch", policyRule.Verbs, policyRule.APIGroups)
	}
	return ""
}

// TestInstalledRouteReadGuard__requiresExactReadVerbs is the unit half of the
// route guard: an ordinary cluster-scoped rule passes only with exactly get,
// list and watch, so deletecollection, a narrower set or an empty set is named,
// while the reference gate still passes.
func TestInstalledRouteReadGuard__requiresExactReadVerbs(t *testing.T) {
	readOnly := rbacv1.PolicyRule{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"ingresses"}, Verbs: []string{"get", "list", "watch"}}
	if reason := routeRoleRuleViolation(readOnly); reason != "" {
		t.Fatalf("read-only rule refused: %s", reason)
	}
	gate := rbacv1.PolicyRule{APIGroups: []string{"admissionregistration.k8s.io"}, Resources: []string{"validatingwebhookconfigurations"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}}
	if reason := routeRoleRuleViolation(gate); reason != "" {
		t.Fatalf("reference gate refused: %s", reason)
	}
	leaks := map[string][]string{
		"deletecollection": {"get", "list", "watch", "deletecollection"},
		"only get":         {"get"},
		"get and list":     {"get", "list"},
		"empty":            {},
	}
	for name, verbs := range leaks {
		rule := rbacv1.PolicyRule{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"ingresses"}, Verbs: verbs}
		if reason := routeRoleRuleViolation(rule); reason == "" {
			t.Fatalf("%s on a cluster-scoped rule was accepted", name)
		}
	}
}
