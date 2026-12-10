// Package uninstall verifies KOSD-TC-193: a reference write whose result is not
// yet known holds the uninstall, across a restart of the admitting process, and
// an uninstall is released only by the running kernel's terminal record or by a
// proof the write cannot commit. The original request, not a new one, decides
// what lands after the release (KOSD-AC-87, KOSD-C-101).
package uninstall

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	entryGroup      = "desktop.example.test"
	entryVersion    = "v1"
	entryKind       = "DesktopEntry"
	entryPlural     = "desktopentries"
	entryNamespace  = "desktop"
	applicationName = "shop"
	otherApp        = "billing"
	updatingApp     = "updating"
	definitionRef   = "plain"
	entryPath       = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	requestTimeout  = 30 * time.Second
	refusedCode     = "reference_refused"
)

// declaration serves one product class whose objects may reference an
// application.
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

// entry renders one desktop entry naming the application with the given basis.
func entry(name string, basis map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion,
		"kind":       entryKind,
		"metadata": map[string]any{
			"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"},
		},
		"spec": map[string]any{"applicationRef": basis},
	}
}

// createRequest builds the admission review the running kernel sends for one
// create of the class.
func createRequest(t *testing.T, uid, name string, basis map[string]any) *admissionv1.AdmissionRequest {
	t.Helper()
	raw, err := json.Marshal(entry(name, basis))
	if err != nil {
		t.Fatalf("encode the object: %v", err)
	}
	return &admissionv1.AdmissionRequest{
		UID:       types.UID(uid),
		Operation: admissionv1.Create,
		Kind:      metav1.GroupVersionKind{Group: entryGroup, Version: entryVersion, Kind: entryKind},
		Resource:  metav1.GroupVersionResource{Group: entryGroup, Version: entryVersion, Resource: entryPlural},
		Name:      name, Namespace: entryNamespace,
		Object: runtime.RawExtension{Raw: raw},
	}
}

// updateRequest builds the admission review for one update of the class, with
// the stored object as oldObject.
func updateRequest(t *testing.T, uid string, stored *unstructured.Unstructured, desired map[string]any) *admissionv1.AdmissionRequest {
	t.Helper()
	raw, err := json.Marshal(desired)
	if err != nil {
		t.Fatalf("encode the desired object: %v", err)
	}
	old, err := stored.MarshalJSON()
	if err != nil {
		t.Fatalf("encode the stored object: %v", err)
	}
	return &admissionv1.AdmissionRequest{
		UID:       types.UID(uid),
		Operation: admissionv1.Update,
		Kind:      metav1.GroupVersionKind{Group: entryGroup, Version: entryVersion, Kind: entryKind},
		Resource:  metav1.GroupVersionResource{Group: entryGroup, Version: entryVersion, Resource: entryPlural},
		Name:      stored.GetName(), Namespace: stored.GetNamespace(),
		Object:    runtime.RawExtension{Raw: raw},
		OldObject: runtime.RawExtension{Raw: old},
	}
}

// blocked lists the referrers the uninstall reports.
func blocked(t *testing.T, cluster *harness.Cluster, controller *app.Controller, name string) []v1beta1.ObjectRef {
	t.Helper()
	cluster.ApplicationRound(t, controller, name)
	status := cluster.ApplicationStatusOf(t, name)
	if status.Phase != app.PhaseUninstalling || status.Uninstall == nil {
		t.Fatalf("%s: phase %q uninstall %+v, want Uninstalling with a block", name, status.Phase, status.Uninstall)
	}
	return status.Uninstall.Blocked
}

// absent asserts the class stores no object of that name.
func absent(t *testing.T, cluster *harness.Cluster, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	if _, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("object %q is stored although the write never landed: %v", name, err)
	}
}

// TestUninstall__waits_while_the_write_is_undecided runs the case.
func TestUninstall__waits_while_the_write_is_undecided(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
	})
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	cluster.CreateApplication(t, applicationName, definitionRef, harness.Namespace)
	if phase := cluster.SettleApplication(t, controller, applicationName, 6); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseReady)
	}
	cluster.WaitForReferenceGate(t, entryGroup, entryVersion, entryPlural, entryNamespace, "gate-canary", entry("gate-canary", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	}))
	basis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()

	// The control-plane entry is allowed and recorded, but not landed: the
	// running kernel's admission answered allow, and a case stops before the
	// object reaches storage.
	response := referenceGate.Admit(t, createRequest(t, "request-control", "first", basis))
	if response == nil || !response.Allowed {
		t.Fatalf("the admission review did not allow the write: %+v", response)
	}

	// The uninstall starts while the write is unknown: it does not release.
	stored := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", applicationName)
	if status, body := gateway.Call(t, http.MethodDelete,
		"/api/v1/resources/Application/"+applicationName+"?namespace="+harness.Namespace, nil,
		map[string]string{"If-Match": stored.GetResourceVersion()}); status != http.StatusAccepted {
		t.Fatalf("delete the application: status %d, body %v", status, body)
	}
	held := blocked(t, cluster, controller, applicationName)
	if len(held) != 1 || held[0].Kind != entryKind || held[0].Name != "first" {
		t.Fatalf("blocked = %+v, want the pending desktop entry", held)
	}

	// A restart of the admitting process does not drop the pending write, and
	// the client's answer is not reused: the record comes from the persistent
	// registry.
	referenceGate.Restart(t)
	referenceGate.Use(installed.Registry())
	referenceGate.RefreshReferenceConfiguration(t)
	controller = cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	if held := blocked(t, cluster, controller, applicationName); len(held) != 1 {
		t.Fatalf("after the restart blocked = %+v, want the pending entry", held)
	}

	// A same-name object takes the name and is released again: name occupancy is
	// not an irreversible proof, so the uninstall keeps waiting.
	entries := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace)
	occupier := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": "first", "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "thirdparty"}},
		"spec": map[string]any{},
	}}
	if _, err := entries.Create(ctx, occupier, metav1.CreateOptions{}); err != nil {
		t.Fatalf("occupy the name: %v", err)
	}
	if err := entries.Delete(ctx, "first", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("release the name: %v", err)
	}
	if held := blocked(t, cluster, controller, applicationName); len(held) != 1 {
		t.Fatalf("after the name was released blocked = %+v, want the pending entry", held)
	}

	// The running kernel's terminal record rejects the original request; only
	// then does the uninstall proceed, and the original write stores nothing.
	referenceGate.Terminal.Record("request-control", reference.Outcome{Rejected: true})
	harness.Eventually(t, 20*time.Second, "the application to be gone after the final rejection", func() bool {
		cluster.ApplicationRound(t, controller, applicationName)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(ctx, applicationName, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	absent(t, cluster, "first")

	// Order one: the reference lands first, so the uninstall lists it until the
	// reference is removed.
	cluster.CreateApplication(t, otherApp, definitionRef, harness.Namespace)
	if phase := cluster.SettleApplication(t, controller, otherApp, 6); phase != app.PhaseReady {
		t.Fatalf("%s phase = %q, want %q", otherApp, phase, app.PhaseReady)
	}
	otherBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, otherApp)
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("landed", otherBasis), nil); status != http.StatusAccepted {
		t.Fatalf("create the landed entry: status %d, body %v", status, body)
	}
	// The running kernel recorded the request as committed under the identifier
	// it gave the admission call (C-101).
	referenceGate.ExpectTerminal(t, reference.Outcome{Committed: true})
	stored = cluster.Get(t, v1beta1.GroupVersion.Version, "Application", otherApp)
	if status, body := gateway.Call(t, http.MethodDelete,
		"/api/v1/resources/Application/"+otherApp+"?namespace="+harness.Namespace, nil,
		map[string]string{"If-Match": stored.GetResourceVersion()}); status != http.StatusAccepted {
		t.Fatalf("delete the referenced application: status %d, body %v", status, body)
	}
	if held := blocked(t, cluster, controller, otherApp); len(held) != 1 || held[0].Name != "landed" {
		t.Fatalf("blocked = %+v, want the stored entry", held)
	}
	if err := entries.Delete(ctx, "landed", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the stored entry: %v", err)
	}
	harness.Eventually(t, 20*time.Second, "the referenced application to be gone", func() bool {
		cluster.ApplicationRound(t, controller, otherApp)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(ctx, otherApp, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	statusCode, body := gateway.Call(t, http.MethodPost, entryPath, entry("late", otherBasis), nil)
	if statusCode != http.StatusConflict {
		t.Fatalf("a write after the release: status %d, body %v, want 409", statusCode, body)
	}
	if failure, _ := body["error"].(map[string]any); failure["code"] != refusedCode {
		t.Fatalf("late write error = %v, want %q", body["error"], refusedCode)
	}
	absent(t, cluster, "late")

	// The update's version precondition is the one irreversible proof: a moved
	// version settles the pending write, and the original request then conflicts.
	cluster.CreateApplication(t, updatingApp, definitionRef, harness.Namespace)
	if phase := cluster.SettleApplication(t, controller, updatingApp, 6); phase != app.PhaseReady {
		t.Fatalf("%s phase = %q, want %q", updatingApp, phase, app.PhaseReady)
	}
	updatingBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, updatingApp)
	plain := entry("moved", map[string]any{"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application", "namespace": harness.Namespace, "name": updatingApp})
	plain["metadata"].(map[string]any)["labels"] = map[string]any{"managed-by": "thirdparty"}
	plain["spec"] = map[string]any{}
	created, err := entries.Create(ctx, &unstructured.Unstructured{Object: plain}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create the referrer: %v", err)
	}
	updating := entry("moved", updatingBasis)
	updating["metadata"].(map[string]any)["resourceVersion"] = created.GetResourceVersion()
	updating["metadata"].(map[string]any)["labels"] = map[string]any{"managed-by": "thirdparty"}
	response = referenceGate.Admit(t, updateRequest(t, "request-update", created, updating))
	if response == nil || !response.Allowed {
		t.Fatalf("the update review did not allow the write: %+v", response)
	}
	// Move the stored object's version without the reference.
	moved := created.DeepCopy()
	_ = unstructured.SetNestedField(moved.Object, "changed after the request", "spec", "note")
	if _, err := entries.Update(ctx, moved, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("move the referrer's version: %v", err)
	}
	stored = cluster.Get(t, v1beta1.GroupVersion.Version, "Application", updatingApp)
	if status, body := gateway.Call(t, http.MethodDelete,
		"/api/v1/resources/Application/"+updatingApp+"?namespace="+harness.Namespace, nil,
		map[string]string{"If-Match": stored.GetResourceVersion()}); status != http.StatusAccepted {
		t.Fatalf("delete the updating application: status %d, body %v", status, body)
	}
	harness.Eventually(t, 20*time.Second, "the updating application to be gone", func() bool {
		cluster.ApplicationRound(t, controller, updatingApp)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(ctx, updatingApp, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	// Continue the original update: it still carries the base version, so the
	// running kernel rejects it as a conflict, not as a reference refusal.
	original := created.DeepCopy()
	original.Object["spec"] = updating["spec"]
	if _, err := entries.Update(ctx, original, metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
		t.Fatalf("the original update after the release: %v, want a native conflict", err)
	}
	final, err := entries.Get(ctx, "moved", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the referrer: %v", err)
	}
	if _, found, _ := unstructured.NestedMap(final.Object, "spec", "applicationRef"); found {
		t.Fatalf("the original update landed after the release: %v", final.Object["spec"])
	}
}
