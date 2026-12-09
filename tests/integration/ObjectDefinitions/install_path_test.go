// Package objectdefinitions verifies the installation path publishes the object
// class definition an installed component declares, and that the API group is
// served only once that definition is established. Nothing preinstalls the
// extension group's definition here: the kernel model comes from the release's
// own definition directory and the extension definition is produced by the
// installation controller from the component's digest-verified package
// (ADR-046, KOSD-C-19, KOSD-C-20, KOSD-C-29).
package objectdefinitions

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	widgetsGroup   = "widgets.example.test"
	widgetsKind    = "Widget"
	widgetsPlural  = "widgets"
	widgetsVersion = "v1"
	// definitionName is the definition the declared class asks for.
	definitionName = widgetsPlural + "." + widgetsGroup
	// componentName is the system component the case installs.
	componentName = "widgets"
	// requestTimeout bounds every API call of the case.
	requestTimeout = 30 * time.Second
)

// declaration is the product package: one object class and the retention the
// uninstall keeps its data with.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "demo.widgets",
		Version:    "1.0.0",
		APIGroup:   widgetsGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: widgetsGroup, Kind: widgetsKind, Resource: widgetsPlural,
				Versions: []string{widgetsVersion}, Namespaced: true,
			}},
		},
		Retention: []extension.Retention{{Resource: widgetsPlural, Keep: true}},
	}
}

// withDefinitions judges the component against the definitions the cluster
// actually serves, the way the deployable control plane does.
func withDefinitions(cluster *harness.Cluster) func(*extension.Installer) {
	return func(installer *extension.Installer) {
		installer.Definitions = extension.ClusterDefinitions{Client: cluster.Dynamic}
	}
}

// serve renders the control-plane role the installation writes the extension
// groups into.
func serve(t *testing.T, cluster *harness.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	_, err := cluster.Kube.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name:   extension.ControlPlaneRoleName,
			Labels: map[string]string{markers.ManagedBy: write.ManagedByValue},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{api.Group}, Resources: []string{"*"}, Verbs: []string{"*"},
		}},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("render the control-plane role: %v", err)
	}
}

// readDefinition reads the extension's definition from the API server.
func readDefinition(t *testing.T, cluster *harness.Cluster) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	definition, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().
		Get(ctx, definitionName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the definition %s: %v", definitionName, err)
	}
	return definition
}

// isServed reports whether the definition serves every version it declares and
// the API server established it.
func isServed(definition *apiextensionsv1.CustomResourceDefinition) bool {
	anyServed := false
	for _, version := range definition.Spec.Versions {
		if version.Served {
			anyServed = true
		}
	}
	if !anyServed {
		return false
	}
	for _, condition := range definition.Status.Conditions {
		if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
			return true
		}
	}
	return false
}

// assertGranted checks whether the control-plane role covers the declared group.
func assertGranted(t *testing.T, cluster *harness.Cluster, want bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	granted, err := extension.ReadGrantedGroups(ctx, cluster.Kube, extension.ControlPlaneRoleName)
	if err != nil {
		t.Fatalf("read the read grant: %v", err)
	}
	if got := granted[widgetsGroup]; got != want {
		t.Fatalf("group %s granted = %v, want %v: %v", widgetsGroup, got, want, granted)
	}
}

// assertObjectPresent checks that the retained object is still stored.
func assertObjectPresent(t *testing.T, cluster *harness.Cluster, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	if _, err := cluster.ExtensionResource(widgetsGroup, widgetsVersion, widgetsPlural, harness.Namespace).
		Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("read the retained object %s: %v", name, err)
	}
}

// TestInstallPathPublishesTheDeclaredClass runs the class lifecycle against a
// real API server: the installation creates the definition, the class is served
// only after that definition is established, disabling withdraws the service
// while keeping the object, re-enabling restores it, and uninstalling withdraws
// the service and lists the retained object in the discard manifest.
func TestInstallPathPublishesTheDeclaredClass(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	serve(t, cluster)
	ctx := context.Background()

	installer := harness.InstallerIdentity()
	cluster.GrantClusterAdmin(t, installer)
	installClient := cluster.DynamicAs(t, installer)

	// A real package file in the directory both the kernel and the installation
	// controller read.
	directory := t.TempDir()
	content, digest, err := extension.Pack(declaration(), nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	const reference = "widgets.tar.gz"
	if err := os.WriteFile(filepath.Join(directory, reference), content, 0o600); err != nil {
		t.Fatalf("deliver the package: %v", err)
	}
	artifacts := extension.DirectoryArtifacts{Root: directory}
	options := extension.ReadGrantOptions{Namespace: api.SystemNamespace, Artifacts: artifacts}

	// The kernel handoff is control-plane writable, so a group it names is not a
	// definition source: the controller must not create a definition for it.
	cluster.CreateClusterObject(t, "", "v1", "configmaps", api.SystemNamespace, map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": extension.ReadGroupsConfigMap, "namespace": api.SystemNamespace},
		"data":       map[string]any{extension.ReadGroupsKey: `["undeclared.example.test"]`},
	})
	if err := extension.ReconcileReadGrant(ctx, installClient, options); err != nil {
		t.Fatalf("reconcile without an installed component: %v", err)
	}
	if _, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(
		ctx, "undeclared.undeclared.example.test", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a handoff group produced a definition: %v", err)
	}

	// Install one component at runtime. Nothing preinstalls its definition.
	component := cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(componentName, reference, digest)})
	if _, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(
		ctx, definitionName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the extension definition was preinstalled: %v", err)
	}

	// Before the installation writes the definition, the component waits and the
	// class is not served.
	before := cluster.ExtensionStateUsing(t, artifacts, withDefinitions(cluster))
	if result, found := before.Component(componentName); !found || result.Phase != extension.PhaseDegraded {
		t.Fatalf("component = %+v (found %v), want it held out of ready while the definition is missing", result, found)
	}
	if classes := before.Registry().ObjectClasses(); len(classes) != 0 {
		t.Fatalf("served classes = %v, want none before the definition exists", classes)
	}

	// The installation writes the definition from the verified package, and the
	// API server establishes it.
	if err := extension.ReconcileReadGrant(ctx, installClient, options); err != nil {
		t.Fatalf("reconcile the installation: %v", err)
	}
	harness.Eventually(t, 15*time.Second, "the definition to be established", func() bool {
		return isServed(readDefinition(t, cluster))
	})
	definition := readDefinition(t, cluster)
	if owner := definition.Labels[extension.DefinitionOwnerLabel]; owner != componentName {
		t.Fatalf("definition owner = %q, want the installing component", owner)
	}

	// Once the definition is established the component becomes ready and the
	// class enters the served projection.
	after := cluster.ExtensionStateUsing(t, artifacts, withDefinitions(cluster))
	if result, found := after.Component(componentName); !found || result.Phase != extension.PhaseReady {
		t.Fatalf("component = %+v, want ready once the definition is served", result)
	}
	classes := after.Registry().ObjectClasses()
	if len(classes) != 1 || classes[0].Kind != widgetsKind || classes[0].Group != widgetsGroup {
		t.Fatalf("served classes = %v, want the declared class", classes)
	}

	// The installation grants exactly the group the definition serves.
	if err := extension.ReconcileReadGrant(ctx, installClient, options); err != nil {
		t.Fatalf("reconcile the installation: %v", err)
	}
	assertGranted(t, cluster, true)

	// The class is served: an object of it can be created and read back.
	cluster.CreateClusterObject(t, widgetsGroup, widgetsVersion, widgetsPlural, harness.Namespace, map[string]any{
		"apiVersion": widgetsGroup + "/" + widgetsVersion,
		"kind":       widgetsKind,
		"metadata":   map[string]any{"name": "alpha", "namespace": harness.Namespace},
		"spec":       map[string]any{"size": 3},
	})
	assertObjectPresent(t, cluster, "alpha")

	// Disabling withdraws the service: the definition stops serving and the role
	// stops granting the group, while the object stays stored (KOSD-C-20).
	cluster.SetComponentDisabled(t, componentName, true)
	if result, found := cluster.ExtensionStateUsing(t, artifacts, withDefinitions(cluster)).
		Component(componentName); !found || result.Phase != extension.PhaseDisabled {
		t.Fatalf("component = %+v, want the disabled component", result)
	}
	if err := extension.ReconcileReadGrant(ctx, installClient, options); err != nil {
		t.Fatalf("reconcile the disabled component: %v", err)
	}
	if isServed(readDefinition(t, cluster)) {
		t.Fatal("the disabled component's class is still served")
	}
	assertGranted(t, cluster, false)
	// The object stays stored, but its class is no longer served. The re-enable
	// below reads it back, which is what proves the disable kept the data.

	// Re-enabling restores the service (KOSD-C-20). The kernel settles the new
	// phase first, and the installation serves the definition again before the
	// component can be ready.
	cluster.SetComponentDisabled(t, componentName, false)
	cluster.ExtensionStateUsing(t, artifacts, withDefinitions(cluster))
	if err := extension.ReconcileReadGrant(ctx, installClient, options); err != nil {
		t.Fatalf("reconcile the re-enabled component: %v", err)
	}
	harness.Eventually(t, 15*time.Second, "the definition to serve again", func() bool {
		return isServed(readDefinition(t, cluster))
	})
	if result, found := cluster.ExtensionStateUsing(t, artifacts, withDefinitions(cluster)).
		Component(componentName); !found || result.Phase != extension.PhaseReady {
		t.Fatalf("component = %+v, want the re-enabled component ready", result)
	}
	assertObjectPresent(t, cluster, "alpha")
	assertGranted(t, cluster, true)

	// Uninstalling withdraws the service and lists the retained object in the
	// discard manifest; the object itself stays (KOSD-C-19, KOSD-C-29).
	uid := component.GetUID()
	cluster.DeleteComponent(t, componentName)
	cluster.ExtensionStateUsing(t, artifacts, withDefinitions(cluster))
	harness.Eventually(t, 15*time.Second, "the uninstalled component to disappear", func() bool {
		_, err := cluster.Dynamic.Resource(cluster.GVR(t, "v1beta1", "SystemComponent")).
			Get(ctx, componentName, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	if err := extension.ReconcileReadGrant(ctx, installClient, options); err != nil {
		t.Fatalf("reconcile the uninstalled component: %v", err)
	}
	if isServed(readDefinition(t, cluster)) {
		t.Fatal("the uninstalled component's class is still served")
	}
	assertGranted(t, cluster, false)
	retained := false
	for _, residual := range cluster.Residuals(t, string(uid)) {
		if residual.Object.Kind == widgetsKind && residual.Object.Name == "alpha" {
			retained = residual.Disposition == extension.ResidualRetained
		}
	}
	if !retained {
		t.Fatalf("discard manifest = %+v, want the retained object alpha", cluster.Residuals(t, string(uid)))
	}
}
