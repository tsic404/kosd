// Package undeclared_paths verifies KOSD-TC-195: only the paths a class declares as
// references take part in ordering and removal blocking. A same-shaped value at
// an undeclared path neither blocks nor is listed, and a withdrawn class stops
// blocking with the references it left in storage (KOSD-AC-53, KOSD-C-98).
package undeclared_paths

import (
	"context"
	"net/http"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	entryGroup       = "desktop.example.test"
	entryVersion     = "v1"
	entryKind        = "DesktopEntry"
	entryPlural      = "desktopentries"
	entryNamespace   = "desktop"
	declaredTarget   = "shop"
	undeclaredTarget = "billing"
	definitionRef    = "plain"
	entryPath        = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	requestTimeout   = 30 * time.Second
)

// declaration serves one class that declares spec.applicationRef only; a
// same-shaped spec.mirrorRef is left undeclared.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "thirdparty.desktop", Version: "1.0.0", APIGroup: entryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: entryGroup, Kind: entryKind, Resource: entryPlural,
				Versions: []string{entryVersion}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
		},
	}
}

// entry renders one desktop entry with the reference value at the given path.
func entry(name, path string, reference map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion,
		"kind":       entryKind,
		"metadata": map[string]any{
			"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"},
		},
		"spec": map[string]any{path: reference},
	}
}

// TestUndeclaredPaths__do_not_participate runs the declared and undeclared paths,
// then withdraws the class and repeats the declared-path removal.
func TestUndeclaredPaths__do_not_participate(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	artifacts := extension.MemoryArtifacts{}
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), artifacts)
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
	})
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	for _, name := range []string{declaredTarget, undeclaredTarget} {
		cluster.CreateApplication(t, name, definitionRef, harness.Namespace)
		if phase := cluster.SettleApplication(t, controller, name, 6); phase != app.PhaseReady {
			t.Fatalf("%s: phase = %q, want %q", name, phase, app.PhaseReady)
		}
	}
	declaredBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, declaredTarget)
	undeclaredBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, undeclaredTarget)
	// One entry at the declared path, one at the same-shaped undeclared path.
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("declared", "applicationRef", declaredBasis), nil); status != http.StatusAccepted {
		t.Fatalf("create the declared entry: status %d, body %v", status, body)
	}
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("mirror", "mirrorRef", undeclaredBasis), nil); status != http.StatusAccepted {
		t.Fatalf("create the undeclared entry: status %d, body %v", status, body)
	}

	// The declared reference blocks the removal and is listed as the referrer.
	stored := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", declaredTarget)
	if status, body := gateway.Call(t, http.MethodDelete,
		"/api/v1/resources/Application/"+declaredTarget+"?namespace="+harness.Namespace, nil,
		map[string]string{"If-Match": stored.GetResourceVersion()}); status != http.StatusAccepted {
		t.Fatalf("delete the declared target: status %d, body %v", status, body)
	}
	cluster.ApplicationRound(t, controller, declaredTarget)
	if phase := cluster.ApplicationPhase(t, declaredTarget); phase != app.PhaseUninstalling {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseUninstalling)
	}
	status := cluster.ApplicationStatusOf(t, declaredTarget)
	if status.Uninstall == nil || len(status.Uninstall.Blocked) != 1 || status.Uninstall.Blocked[0].Name != "declared" {
		t.Fatalf("blocked = %+v, want the declared entry", status.Uninstall)
	}

	// The undeclared same-shaped value does not block and is not listed.
	stored = cluster.Get(t, v1beta1.GroupVersion.Version, "Application", undeclaredTarget)
	if statusCode, body := gateway.Call(t, http.MethodDelete,
		"/api/v1/resources/Application/"+undeclaredTarget+"?namespace="+harness.Namespace, nil,
		map[string]string{"If-Match": stored.GetResourceVersion()}); statusCode != http.StatusAccepted {
		t.Fatalf("delete the undeclared target: status %d, body %v", statusCode, body)
	}
	harness.Eventually(t, 15*time.Second, "the undeclared target to be gone", func() bool {
		cluster.ApplicationRound(t, controller, undeclaredTarget)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(
			context.Background(), undeclaredTarget, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})

	// Withdrawing the class takes its stored references out of the blocking
	// rule, so the still-uninstalling application is released.
	cluster.SetComponentDisabled(t, "desktop", true)
	disabled := cluster.ExtensionState(t, artifacts)
	if len(disabled.Registry().ObjectClasses()) != 0 {
		t.Fatalf("the withdrawn class is still served: %+v", disabled.Registry().ObjectClasses())
	}
	withdrawn := cluster.ApplicationController(t, app.Options{
		References: extension.ReferenceGate{Dynamic: cluster.Dynamic, Registry: disabled.Registry()},
	})
	harness.Eventually(t, 15*time.Second, "the declared target to be gone after the withdrawal", func() bool {
		cluster.ApplicationRound(t, withdrawn, declaredTarget)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(
			context.Background(), declaredTarget, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}
