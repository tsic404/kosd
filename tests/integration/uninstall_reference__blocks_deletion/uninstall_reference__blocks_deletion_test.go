// Package uninstall_reference verifies C-19's uninstall half: while a served extension
// object declares a reference to an application, the uninstall stays blocked
// and lists that object, and removing it lets the uninstall finish
// (KOSD-AC-53, KOSD-TC-189).
package uninstall_reference

import (
	"context"
	"net/http"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	entryGroup      = "desktop.example.test"
	entryVersion    = "v1"
	entryKind       = "DesktopEntry"
	entryPlural     = "desktopentries"
	entryNamespace  = "desktop"
	entryName       = "shop"
	targetNamespace = "apps"
	applicationName = "shop"
	definitionRef   = "plain"
	// requestTimeout bounds every direct cluster call of the case.
	requestTimeout = 30 * time.Second
)

// declaration serves one product class whose objects may reference an
// application.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "thirdparty.desktop",
		Version:    "1.0.0",
		APIGroup:   entryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: entryGroup, Kind: entryKind, Resource: entryPlural,
				Versions: []string{entryVersion}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
		},
	}
}

// TestUninstall__is_blocked_by_a_served_reference runs one uninstall while a served
// extension object names the application, then removes that object.
func TestUninstall__is_blocked_by_a_served_reference(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, targetNamespace)
	cluster.EnsureNamespace(t, entryNamespace)
	// The uninstall gate takes its exclusion record in the system namespace the
	// installation creates; a cluster without it has no gate to hold.
	cluster.EnsureNamespace(t, api.SystemNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
	})

	controller := cluster.ApplicationController(t, app.Options{
		References: extension.ReferenceGate{Dynamic: cluster.Dynamic, Registry: installed.Registry()},
	})
	cluster.CreateApplication(t, applicationName, definitionRef, targetNamespace)
	if phase := cluster.SettleApplication(t, controller, applicationName, 6); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q before the delete", phase, app.PhaseReady)
	}

	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	// The reference object is created through the control plane: that API is
	// the write path C-19's new-reference rule judges.
	controlPlaneEntry := map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion,
		"kind":       entryKind,
		"metadata": map[string]any{
			"name":      entryName,
			"namespace": entryNamespace,
			"labels":    map[string]any{"managed-by": "acceptance"},
		},
		"spec": map[string]any{"applicationRef": cluster.ReferenceBasis(t,
			api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)},
	}
	status, body := gateway.Call(t, http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop",
		controlPlaneEntry, nil)
	if status != http.StatusAccepted {
		t.Fatalf("create the desktop entry through the control plane: status %d, body %v", status, body)
	}

	if err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Delete(
		ctx, applicationName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the application: %v", err)
	}
	cluster.ApplicationRound(t, controller, applicationName)

	// The application stays observable and names the uninstall as uninstalling:
	// a direct uninstall would already have removed it here.
	stored := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", applicationName)
	if phase := cluster.ApplicationPhase(t, applicationName); phase != app.PhaseUninstalling {
		t.Fatalf("phase = %q, want %q after the delete", phase, app.PhaseUninstalling)
	}
	if !hasFinalizer(stored, app.Finalizer) {
		t.Fatal("the uninstall gate was released while the reference still exists")
	}
	uninstallStatus := cluster.ApplicationStatusOf(t, applicationName)
	condition, blockedCondition := state.Find(uninstallStatus.Conditions, app.ConditionUninstallBlocked)
	if !blockedCondition || condition.Status != metav1.ConditionTrue {
		t.Fatalf("UninstallBlocked = %+v, want True: %+v", condition, uninstallStatus.Conditions)
	}
	if uninstallStatus.Uninstall == nil || len(uninstallStatus.Uninstall.Blocked) == 0 {
		t.Fatalf("status.uninstall.blocked is empty: %+v", uninstallStatus.Uninstall)
	}
	if !sameRefs(uninstallStatus.Uninstall.Blocked, []v1beta1.ObjectRef{{
		Group: entryGroup, Version: entryVersion, Kind: entryKind,
		Namespace: entryNamespace, Name: entryName,
	}}) {
		t.Fatalf("blocked = %v, want exactly the desktop entry", uninstallStatus.Uninstall.Blocked)
	}

	// Removing the reference lets the uninstall finish.
	if err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Delete(
		ctx, entryName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the desktop entry: %v", err)
	}
	harness.Eventually(t, 15*time.Second, "the application to be gone", func() bool {
		cluster.ApplicationRound(t, controller, applicationName)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(
			context.Background(), applicationName, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}

// TestLegacyDeclaration__still_blocks_uninstall installs the class from an artifact whose
// declaration carries the path-only reference form already-published packages
// ship: the installed class must still block, release and clean up (C-18, C-19).
func TestLegacyDeclaration__still_blocks_uninstall(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, targetNamespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.EnsureNamespace(t, api.SystemNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	manifest := map[string]any{
		"identifier": "thirdparty.desktop", "version": "1.0.0", "apiGroup": entryGroup,
		"contributions": map[string]any{"objectClasses": []any{map[string]any{
			"group": entryGroup, "kind": entryKind, "resource": entryPlural,
			"versions": []any{entryVersion}, "namespaced": true,
			"references": []any{"spec.applicationRef"},
		}}},
	}
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackageManifest(t, "desktop", manifest, extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	if class, ok := installed.Registry().ObjectClass(entryGroup, entryKind); !ok || len(class.References) != 1 {
		t.Fatalf("the class from the older artifact is not served with its declared reference: %+v", class)
	}
	controller := cluster.ApplicationController(t, app.Options{
		References: extension.ReferenceGate{Dynamic: cluster.Dynamic, Registry: installed.Registry()},
	})
	cluster.CreateApplication(t, applicationName, definitionRef, targetNamespace)
	if phase := cluster.SettleApplication(t, controller, applicationName, 6); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseReady)
	}
	basis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	entry := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": entryName, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "acceptance"}},
		"spec": map[string]any{"applicationRef": basis},
	}}
	if _, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Create(ctx, entry, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the desktop entry: %v", err)
	}
	if err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Delete(
		ctx, applicationName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the application: %v", err)
	}
	cluster.ApplicationRound(t, controller, applicationName)
	stored := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", applicationName)
	if !hasFinalizer(stored, app.Finalizer) {
		t.Fatal("the uninstall gate was released while the declared reference still exists")
	}
	uninstallStatus := cluster.ApplicationStatusOf(t, applicationName)
	if uninstallStatus.Uninstall == nil || len(uninstallStatus.Uninstall.Blocked) != 1 || uninstallStatus.Uninstall.Blocked[0].Name != entryName {
		t.Fatalf("blocked = %+v, want the desktop entry", uninstallStatus.Uninstall)
	}
	if err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Delete(ctx, entryName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the desktop entry: %v", err)
	}
	harness.Eventually(t, 15*time.Second, "the application to be gone", func() bool {
		cluster.ApplicationRound(t, controller, applicationName)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(
			context.Background(), applicationName, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}

// hasFinalizer reports whether the application still carries the uninstall gate.
func hasFinalizer(object *unstructured.Unstructured, finalizer string) bool {
	for _, item := range object.GetFinalizers() {
		if item == finalizer {
			return true
		}
	}
	return false
}

// sameRefs reports whether two blocked lists name the same objects.
func sameRefs(got, want []v1beta1.ObjectRef) bool {
	if len(got) != len(want) {
		return false
	}
	for index := range want {
		if got[index] != want[index] {
			return false
		}
	}
	return true
}
