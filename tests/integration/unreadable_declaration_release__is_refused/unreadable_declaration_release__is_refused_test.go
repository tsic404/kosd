// Package unreadable_declaration_release covers KOSD-TC-199 (KOSD-AC-89, KOSD-C-102): a deleting
// component whose declaration cannot be read is released only by the user's
// one-shot action, after known dependents and pending reference writes clear,
// and the release leaves an immutable abandonment manifest.
package unreadable_declaration_release

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	targetGroup = "release.example.test"
	widgetKind  = "Widget"
	widgets     = "widgets"
	linkGroup   = "link.example.test"
	entryKind   = "Entry"
	entries     = "entries"
	dataName    = "data"
	dataObject  = "kept-one"
	// holdFinalizer keeps the component object visible after the gate releases
	// its own finalizer, so the manifest can be read at both points.
	holdFinalizer = "acceptance.example/hold"
)

// requestTimeout bounds every direct cluster call of the case.
const requestTimeout = 30 * time.Second

// targetDeclaration declares a class, a capability, a page and kept data, which
// is the contribution set the release must withdraw and the manifest must name.
func targetDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "demo.release",
		Version:    "1.0.0",
		APIGroup:   targetGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: targetGroup, Kind: widgetKind, Resource: widgets,
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID: "demo.release", Manages: []extension.GroupKind{{Group: targetGroup, Kind: widgetKind}},
			}},
			Capabilities: extension.CapabilityContributions{Items: []extension.Capability{{
				Name: "demo.release/data", Version: "v1",
			}}},
			Pages: []extension.Page{{
				ID: "demo.release", Title: "Release", Location: "panel",
				Items: []extension.PageItem{{
					ID: "widgets", Label: "Widgets",
					Source: extension.PageSourceObject, Reference: widgetKind,
					Reason: "acceptance",
				}},
			}},
		},
		Retention: []extension.Retention{{Resource: extension.ClassObjectClasses, Keep: true}},
	}
}

// linkDeclaration serves a class whose objects reference a SystemComponent, so
// a pending write against the component can be recorded (C-98, C-101).
func linkDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "demo.link",
		Version:    "1.0.0",
		APIGroup:   linkGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: linkGroup, Kind: entryKind, Resource: entries,
				Versions: []string{"v1"},
				References: []extension.Reference{{
					Path: "spec.componentRef", Group: api.Group, Kind: "SystemComponent",
				}},
			}},
		},
	}
}

// dependentDeclaration requires the target's component identifier, which is the
// known dependent the release must refuse while it stays (C-102).
func dependentDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "demo.dep",
		Version:    "1.0.0",
		Dependencies: extension.Dependencies{Components: []extension.ComponentRequirement{{
			Identifier: "demo.release",
		}}},
	}
}

// readableDeclaration carries no class, so the case can ask for the release of
// a component whose declaration is readable.
func readableDeclaration() extension.Declaration {
	return extension.Declaration{Identifier: "demo.readable", Version: "1.0.0"}
}

// widget builds one class instance of the target.
func widget(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": targetGroup + "/v1", "kind": widgetKind,
		"metadata": map[string]any{
			"name": name, "namespace": dataName,
			"labels": map[string]any{"managed-by": "kosd"},
		},
		"spec": map[string]any{},
	}}
}

// pendingEntry builds the admission review of one Entry that introduces a
// reference to the target component before its deletion starts.
func pendingEntry(t *testing.T, uid, name, component string, basis map[string]any) *admissionv1.AdmissionRequest {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"apiVersion": linkGroup + "/v1", "kind": entryKind,
		"metadata": map[string]any{
			"name":   name,
			"labels": map[string]any{"managed-by": "thirdparty"},
		},
		"spec": map[string]any{"componentRef": basis},
	})
	if err != nil {
		t.Fatalf("encode the referrer: %v", err)
	}
	return &admissionv1.AdmissionRequest{
		UID:       types.UID(uid),
		Operation: admissionv1.Create,
		Kind:      metav1.GroupVersionKind{Group: linkGroup, Version: "v1", Kind: entryKind},
		Resource:  metav1.GroupVersionResource{Group: linkGroup, Version: "v1", Resource: entries},
		Name:      name, Namespace: dataName,
		Object: runtime.RawExtension{Raw: raw},
	}
}

// submitRelease sends the one-shot release action through the control plane.
func submitRelease(t *testing.T, gateway *harness.ControlPlane, name string) (int, map[string]any) {
	t.Helper()
	return gateway.Call(t, http.MethodPost, "/api/v1/action-requests", map[string]any{
		"kind": "SystemComponent", "name": name, "action": "release",
	}, nil)
}

// refusalMessage returns the message of a refused release.
func refusalMessage(t *testing.T, status int, body map[string]any) string {
	t.Helper()
	if status != http.StatusBadRequest {
		t.Fatalf("release answered %d, want 400: %v", status, body)
	}
	failure, ok := body["error"].(map[string]any)
	if !ok {
		t.Fatalf("refusal carries no error envelope: %v", body)
	}
	message, _ := failure["message"].(string)
	return message
}

// componentCondition reads one condition of the component status.
func componentCondition(t *testing.T, cluster *harness.Cluster, name, conditionType string) (metav1.Condition, bool) {
	t.Helper()
	status := cluster.ComponentStatus(t, name)
	raw, found, err := unstructured.NestedSlice(status, "conditions")
	if err != nil || !found {
		return metav1.Condition{}, false
	}
	for _, entry := range raw {
		decoded, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		encoded, err := json.Marshal(decoded)
		if err != nil {
			continue
		}
		condition := metav1.Condition{}
		if err := json.Unmarshal(encoded, &condition); err != nil {
			continue
		}
		if condition.Type == conditionType {
			return condition, true
		}
	}
	return metav1.Condition{}, false
}

// componentExists reports whether the component object is still stored.
func componentExists(t *testing.T, cluster *harness.Cluster, name string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	resource := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "SystemComponent", "")
	_, err := resource.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read component %s: %v", name, err)
	}
	return true
}

// TestUnreadableDeclarationRelease__is_refused covers the acceptance case.
func TestUnreadableDeclarationRelease__is_refused(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, targetGroup, "v1", widgetKind, widgets, true)
	cluster.InstallCRD(t, linkGroup, "v1", entryKind, entries, false)
	cluster.EnsureNamespace(t, dataName)
	cluster.EnsureNamespace(t, api.SystemNamespace)
	artifacts := extension.MemoryArtifacts{}

	cluster.InstallPackage(t, "demo", targetDeclaration(), artifacts)
	cluster.InstallPackage(t, "dep", dependentDeclaration(), artifacts)
	cluster.InstallPackage(t, "link", linkDeclaration(), artifacts)
	cluster.InstallPackage(t, "readable", readableDeclaration(), artifacts)
	controllers := &controllerRecorder{enabled: map[string]bool{}}
	installed := cluster.ExtensionStateUsing(t, artifacts, func(installer *extension.Installer) {
		installer.Controllers = controllers
	})
	if _, err := cluster.ExtensionResource(targetGroup, "v1", widgets, dataName).Create(context.Background(), widget(dataObject), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the widget: %v", err)
	}

	// The running kernel and the control plane share the pending registry that
	// orders a release (C-101).
	referenceGate := cluster.StartReferenceGate(t)
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.ComponentRelease = &extension.Gate{
			Dynamic:   cluster.Dynamic,
			Resources: cluster.Resources(),
			Status:    cluster.Writer(),
			Artifacts: artifacts,
		}
	})
	targetBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "SystemComponent", "", "demo")
	targetUID := string(cluster.Get(t, "v1beta1", "SystemComponent", "demo").GetUID())
	linkObject := cluster.Get(t, "v1beta1", "SystemComponent", "link")
	linkUID := linkObject.GetUID()
	if !installed.Registry().IsServing(linkGroup, entryKind) {
		t.Fatal("the independent extension's class was not served before the release")
	}

	// A write introducing a reference to the component is in flight before its
	// deletion starts; the running kernel has not recorded its outcome.
	response := referenceGate.Admit(t, pendingEntry(t, "request-release", "pending-entry", "demo", targetBasis))
	if response == nil || !response.Allowed {
		t.Fatalf("the pending write was not allowed: %+v", response)
	}
	if entries, err := referenceGate.Registry.List(context.Background()); err != nil || len(entries) != 1 {
		t.Fatalf("pending registry = %+v (err %v), want the in-flight write", entries, err)
	}

	// The declaration becomes unreadable and the deletion starts. The known
	// dependent keeps the component held.
	broken, digest, err := extension.PackManifest([]byte("{ not a declaration"), nil)
	if err != nil {
		t.Fatalf("pack the unreadable package: %v", err)
	}
	artifacts["test://demo"] = broken
	cluster.RepointComponent(t, "demo", "test://demo", digest)
	// A finalizer the case owns keeps the object visible after the gate releases
	// its own, so the manifest can be read both before and after the component
	// disappears (C-102).
	held := cluster.Get(t, "v1beta1", "SystemComponent", "demo")
	held.SetFinalizers(append(held.GetFinalizers(), holdFinalizer))
	components := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "SystemComponent", "")
	if _, err := components.Update(context.Background(), held, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("hold the component object: %v", err)
	}
	cluster.DeleteComponent(t, "demo")
	heldPass := runPass(t, cluster, artifacts, nil, controllers, nil)
	if !heldPass.Registry().IsServing(targetGroup, widgetKind) || len(heldPass.Registry().Pages()) == 0 {
		t.Fatalf("the held component stopped serving its registered contributions: classes %v pages %v",
			heldPass.Registry().IsServing(targetGroup, widgetKind), heldPass.Registry().Pages())
	}
	if !controllers.enabled["demo"] {
		t.Fatal("the held component's controller stopped before the release")
	}

	condition, found := componentCondition(t, cluster, "demo", extension.ConditionDeprovisionBlocked)
	if !found || condition.Reason != extension.ReasonDeprovisionBlocked ||
		!strings.Contains(condition.Message, "dep") {
		t.Fatalf("held condition = %+v (found %v), want the dependent named", condition, found)
	}
	status, body := submitRelease(t, gateway, "demo")
	message := refusalMessage(t, status, body)
	if !strings.Contains(message, "依赖者") || !strings.Contains(message, "dep") {
		t.Fatalf("dependent refusal = %q, want the dependent listed", message)
	}

	// A readable component that is not deleting and a readable one that started
	// deleting are refused for their own reasons, and neither changes state.
	status, body = submitRelease(t, gateway, "readable")
	message = refusalMessage(t, status, body)
	if !strings.Contains(message, "删除尚未发起") {
		t.Fatalf("not-deleting refusal = %q", message)
	}
	cluster.DeleteComponent(t, "readable")
	status, body = submitRelease(t, gateway, "readable")
	message = refusalMessage(t, status, body)
	if !strings.Contains(message, "声明可读") {
		t.Fatalf("readable refusal = %q", message)
	}
	cluster.ExtensionState(t, artifacts)

	// The dependent disappears; without the action the unreadable component
	// stays deleting across passes (C-102: no timeout release).
	cluster.DeleteComponent(t, "dep")
	runPass(t, cluster, artifacts, nil, controllers, nil)
	// The observation window is real elapsed time: nothing in the release path
	// reads a clock, so passes after it must leave the component held.
	time.Sleep(5 * time.Second)
	for attempt := 0; attempt < 2; attempt++ {
		heldPass = runPass(t, cluster, artifacts, nil, controllers, nil)
		if !componentExists(t, cluster, "demo") {
			t.Fatal("the component was released without the action")
		}
		if !heldPass.Registry().IsServing(targetGroup, widgetKind) || len(heldPass.Registry().Pages()) == 0 {
			t.Fatal("the component stopped serving its contributions while no action existed")
		}
		if !controllers.enabled["demo"] {
			t.Fatal("the component's controller stopped while no action existed")
		}
	}
	condition, found = componentCondition(t, cluster, "demo", extension.ConditionDeprovisionBlocked)
	if !found || condition.Reason != extension.ReasonDeclarationUnreadable {
		t.Fatalf("unreadable condition = %+v (found %v)", condition, found)
	}

	// The accepted action is idempotent: a second submission writes the same
	// record and produces no second effect.
	status, body = submitRelease(t, gateway, "demo")
	if status != http.StatusAccepted {
		t.Fatalf("release answered %d: %v", status, body)
	}
	firstRecord, _ := body["ref"].(map[string]any)
	if firstRecord == nil {
		t.Fatalf("accepted release names no record: %v", body)
	}
	status, body = submitRelease(t, gateway, "demo")
	if status != http.StatusAccepted {
		t.Fatalf("the repeated release answered %d: %v", status, body)
	}
	if repeated, _ := body["ref"].(map[string]any); !reflect.DeepEqual(firstRecord, repeated) {
		t.Fatalf("the repeated release wrote %v, want the first record %v", repeated, firstRecord)
	}

	// Before the pending write is settled the release has no effect: the
	// component stays held, its capability registration and finalizer stay, and
	// no manifest exists.
	registry := installed.Registry()
	heldPass = cluster.ExtensionStateUsing(t, artifacts, func(installer *extension.Installer) {
		installer.References = referenceGate.Gate(registry)
		installer.Controllers = controllers
	})
	if !componentExists(t, cluster, "demo") {
		t.Fatal("the component was released while the pending write was unknown")
	}
	if !heldPass.Registry().IsServing(targetGroup, widgetKind) || len(heldPass.Registry().Pages()) == 0 {
		t.Fatal("the held contributions disappeared while the pending write was unknown")
	}
	if !controllers.enabled["demo"] {
		t.Fatal("the controller stopped while the pending write was unknown")
	}
	if spec := cluster.ProviderSpecOf(t, "demo"); len(spec.Capabilities) == 0 || spec.ComponentRef != "demo" {
		t.Fatalf("the contribution was withdrawn before the release: %+v", spec)
	}
	if residuals := cluster.Residuals(t, targetUID); len(residuals) != 0 {
		t.Fatalf("a manifest exists before the release: %+v", residuals)
	}
	component := cluster.Get(t, "v1beta1", "SystemComponent", "demo")
	if !containsFinalizer(component.GetFinalizers(), extension.ComponentFinalizer) {
		t.Fatal("the finalizer was released while the pending write was unknown")
	}

	// The write commits and its reference stays: the release still waits and
	// names the referrer (C-102).
	entry := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": linkGroup + "/v1", "kind": entryKind,
		"metadata": map[string]any{
			"name":   "pending-entry",
			"labels": map[string]any{"managed-by": "thirdparty"},
		},
		"spec": map[string]any{"componentRef": targetBasis},
	}}
	if _, err := cluster.ExtensionResource(linkGroup, "v1", entries, "").Create(context.Background(), entry, metav1.CreateOptions{}); err != nil {
		t.Fatalf("store the pending referrer: %v", err)
	}
	referenceGate.Terminal.Record("request-release", reference.Outcome{Committed: true})
	heldPass = cluster.ExtensionStateUsing(t, artifacts, func(installer *extension.Installer) {
		installer.References = referenceGate.Gate(registry)
		installer.Controllers = controllers
	})
	if !componentExists(t, cluster, "demo") {
		t.Fatal("the component was released while the stored reference remained")
	}
	if !heldPass.Registry().IsServing(targetGroup, widgetKind) || len(heldPass.Registry().Pages()) == 0 {
		t.Fatal("the held contributions disappeared while the stored reference remained")
	}
	condition, found = componentCondition(t, cluster, "demo", extension.ConditionDeprovisionBlocked)
	if !found || condition.Reason != extension.ReasonDeprovisionBlocked ||
		!strings.Contains(condition.Message, "pending-entry") {
		t.Fatalf("stored-reference condition = %+v (found %v), want the referrer named", condition, found)
	}
	if residuals := cluster.Residuals(t, targetUID); len(residuals) != 0 {
		t.Fatalf("a manifest exists while the reference still blocks: %+v", residuals)
	}

	// The reference is removed; the release withdraws the registered
	// contribution, writes the immutable manifest and releases the finalizer.
	// The manifest is written before the finalizer goes.
	if err := cluster.ExtensionResource(linkGroup, "v1", entries, "").Delete(context.Background(), "pending-entry", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove the referrer: %v", err)
	}

	// A reference created after the action was accepted but before the
	// withdrawal is judged under the same reference-gate lock: the release is
	// blocked, no contribution leaves service and the finalizer stays.
	latePublished := false
	lateGate := lateReferenceGate{
		inner: referenceGate.Gate(registry),
		add: func() {
			late := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": linkGroup + "/v1", "kind": entryKind,
				"metadata": map[string]any{
					"name":   "late-entry",
					"labels": map[string]any{"managed-by": "thirdparty"},
				},
				"spec": map[string]any{"componentRef": targetBasis},
			}}
			if _, err := cluster.ExtensionResource(linkGroup, "v1", entries, "").Create(context.Background(), late, metav1.CreateOptions{}); err != nil {
				t.Errorf("create the late referrer: %v", err)
			}
		},
	}
	cluster.ExtensionStateUsing(t, artifacts, func(installer *extension.Installer) {
		installer.References = lateGate
		installer.Controllers = controllers
		installer.Publish = func(*extension.Registry) { latePublished = true }
	})
	if latePublished {
		t.Fatal("the release withdrew contributions despite the late reference")
	}
	if !componentExists(t, cluster, "demo") {
		t.Fatal("the late reference did not keep the component")
	}
	if !containsFinalizer(cluster.Get(t, "v1beta1", "SystemComponent", "demo").GetFinalizers(), extension.ComponentFinalizer) {
		t.Fatal("the late reference did not keep the finalizer")
	}
	condition, found = componentCondition(t, cluster, "demo", extension.ConditionDeprovisionBlocked)
	if !found || condition.Reason != extension.ReasonDeprovisionBlocked || !strings.Contains(condition.Message, "late-entry") {
		t.Fatalf("late-reference condition = %+v (found %v), want the referrer named", condition, found)
	}
	if residuals := cluster.Residuals(t, targetUID); len(residuals) != 0 {
		t.Fatalf("a manifest exists while the late reference blocks: %+v", residuals)
	}
	if err := cluster.ExtensionResource(linkGroup, "v1", entries, "").Delete(context.Background(), "late-entry", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove the late referrer: %v", err)
	}

	// A manifest write failure must leave the finalizer in place: the order is
	// withdrawal, manifest, finalizer, not the reverse.
	failing := cluster.ExtensionInstaller(artifacts)
	failing.References = referenceGate.Gate(registry)
	failing.Controllers = controllers
	failing.Status = &write.Writer{
		Dynamic:   failingManifestDynamic{Interface: cluster.Dynamic},
		Resources: cluster.Resources(),
	}
	failing.Publish = func(*extension.Registry) {}
	if _, err := failing.Install(context.Background()); err == nil {
		t.Fatal("the manifest write failure did not stop the release")
	}
	if !containsFinalizer(cluster.Get(t, "v1beta1", "SystemComponent", "demo").GetFinalizers(), extension.ComponentFinalizer) {
		t.Fatal("the finalizer was removed although the manifest write failed")
	}
	if residuals := cluster.Residuals(t, targetUID); len(residuals) != 0 {
		t.Fatalf("the failed manifest left entries behind: %+v", residuals)
	}

	published := false
	released := cluster.ExtensionStateUsing(t, artifacts, func(installer *extension.Installer) {
		installer.References = referenceGate.Gate(registry)
		installer.Controllers = controllers
		installer.Publish = func(served *extension.Registry) {
			published = true
			if served.IsServing(targetGroup, widgetKind) {
				t.Error("the projection still served the released class")
			}
			if controllers.enabled["demo"] {
				t.Error("the controller was still enabled before the projection published the withdrawal")
			}
			if !containsFinalizer(cluster.Get(t, "v1beta1", "SystemComponent", "demo").GetFinalizers(), extension.ComponentFinalizer) {
				t.Error("the finalizer was removed before the projection published the withdrawal")
			}
			if residuals := cluster.Residuals(t, targetUID); len(residuals) != 0 {
				t.Errorf("the manifest was written before the projection published the withdrawal: %+v", residuals)
			}
		}
	})
	if !published {
		t.Fatal("the release pass did not publish the withdrawal")
	}
	manifest := cluster.Residuals(t, targetUID)
	if len(manifest) != 1 || manifest[0].Disposition != extension.ResidualRetained ||
		manifest[0].Object.Kind != widgetKind || manifest[0].Object.Name != dataObject {
		t.Fatalf("manifest = %+v, want the retained widget", manifest)
	}
	if !componentExists(t, cluster, "demo") {
		t.Fatal("the component disappeared before the manifest could be read")
	}

	// The data stayed and the registration is gone; the class, page and
	// capability no longer project.
	if _, err := cluster.ExtensionResource(targetGroup, "v1", widgets, dataName).Get(context.Background(), dataObject, metav1.GetOptions{}); err != nil {
		t.Fatalf("the retained data is gone: %v", err)
	}
	if spec := cluster.ProviderSpecOf(t, "demo"); len(spec.Capabilities) != 0 || spec.ComponentRef != "" {
		t.Fatalf("the capability registration survived the release: %+v", spec)
	}
	if released.Registry().IsServing(targetGroup, widgetKind) {
		t.Fatal("the class survived the release")
	}
	if len(released.Registry().Pages()) != 0 {
		t.Fatalf("the page survived the release: %+v", released.Registry().Pages())
	}
	if controllers.enabled["demo"] {
		t.Fatal("the released component's controller is still enabled")
	}
	// The other extension and the kernel object holding it are untouched.
	if !released.Registry().IsServing(linkGroup, entryKind) {
		t.Fatal("the independent extension's class stopped being served")
	}
	link := cluster.Get(t, "v1beta1", "SystemComponent", "link")
	if link.GetUID() != linkUID {
		t.Fatalf("the independent component changed identity: %v", link.GetUID())
	}
	if !reflect.DeepEqual(linkObject.Object, link.Object) {
		t.Fatal("the independent kernel object changed during the release")
	}
	if _, err := cluster.ExtensionResource(targetGroup, "v1", widgets, dataName).Get(context.Background(), dataObject, metav1.GetOptions{}); err != nil {
		t.Fatalf("the retained data is gone after the pass: %v", err)
	}
	// The case's own finalizer is the last thing holding the object: removing it
	// finishes the deletion, and the manifest is still the same afterwards.
	stored := cluster.Get(t, "v1beta1", "SystemComponent", "demo")
	stored.SetFinalizers(nil)
	if _, err := components.Update(context.Background(), stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("finish the deletion: %v", err)
	}
	if componentExists(t, cluster, "demo") {
		t.Fatal("the component object survived the release")
	}

	if controllers.enabled["demo"] {
		t.Fatal("the released component's controller is still enabled")
	}

	// The manifest is immutable and still readable after the component is
	// gone; a second read returns the same entries.
	if again := cluster.Residuals(t, targetUID); !reflect.DeepEqual(manifest, again) {
		t.Fatalf("the manifest changed after the component disappeared: %+v -> %+v", manifest, again)
	}

	// A reinstall under the same identifier is a fresh install: the class is
	// served again, the old data is not inherited as component state, and the
	// new component has no residual manifest of the release.
	cluster.InstallPackage(t, "demo-again", targetDeclaration(), artifacts)
	again := cluster.ExtensionState(t, artifacts)
	if !again.Registry().IsServing(targetGroup, widgetKind) {
		t.Fatal("the reinstalled class is not served")
	}
	reinstalled := cluster.Get(t, "v1beta1", "SystemComponent", "demo-again")
	if len(cluster.Residuals(t, string(reinstalled.GetUID()))) != 0 {
		t.Fatalf("the reinstall inherited the released manifest: %+v", cluster.Residuals(t, string(reinstalled.GetUID())))
	}
}

// runPass runs one install pass with the reference gate, controller set and
// projection observer the case needs.
func runPass(t *testing.T, cluster *harness.Cluster, artifacts extension.ArtifactSource, references extension.ReferenceRelease, controllers extension.ControllerEnabler, publish func(*extension.Registry)) *extension.Installation {
	t.Helper()
	return cluster.ExtensionStateUsing(t, artifacts, func(installer *extension.Installer) {
		installer.References = references
		installer.Controllers = controllers
		installer.Publish = publish
	})
}

// controllerRecorder records the enabled state of each component's controllers,
// so the case can observe that a released component stops reconciling.
type controllerRecorder struct {
	enabled map[string]bool
}

// SetEnabled records one component's controller state.
func (r *controllerRecorder) SetEnabled(component string, isEnabled bool) {
	r.enabled[component] = isEnabled
}

// Retire disables the components this pass no longer has.
func (r *controllerRecorder) Retire(present map[string]bool) {
	for component := range r.enabled {
		if !present[component] {
			r.enabled[component] = false
		}
	}
}

// containsFinalizer reports whether the finalizer list carries one entry.
func containsFinalizer(finalizers []string, wanted string) bool {
	for _, finalizer := range finalizers {
		if finalizer == wanted {
			return true
		}
	}
	return false
}

// lateReferenceGate introduces a stored reference immediately before the real
// gate settles one release, so the case can observe whether the withdrawal and
// the reference check share the same lock (C-101).
type lateReferenceGate struct {
	inner extension.ReferenceRelease
	add   func()
}

// Referrers delegates the stored scan.
func (g lateReferenceGate) Referrers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	return g.inner.Referrers(ctx, target)
}

// Release adds the late reference, then runs the real locked release.
func (g lateReferenceGate) Release(ctx context.Context, target write.Ref, stored func(context.Context) ([]v1beta1.ObjectRef, error), release func() error) ([]v1beta1.ObjectRef, error) {
	g.add()
	return g.inner.Release(ctx, target, stored, release)
}

// failingManifestDynamic injects a failure for the residual manifest while
// leaving every other dynamic call intact.
type failingManifestDynamic struct {
	dynamic.Interface
}

// Resource wraps the ConfigMap collection so a residual create fails.
func (d failingManifestDynamic) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	if resource.Resource == "configmaps" {
		return failingManifestNamespaced{d.Interface.Resource(resource)}
	}
	return d.Interface.Resource(resource)
}

// failingManifestNamespaced keeps the failure through a namespace lookup.
type failingManifestNamespaced struct {
	dynamic.NamespaceableResourceInterface
}

// Namespace returns the failing collection for one namespace.
func (n failingManifestNamespaced) Namespace(namespace string) dynamic.ResourceInterface {
	return failingManifestResource{n.NamespaceableResourceInterface.Namespace(namespace)}
}

// failingManifestResource refuses the residual manifest create.
type failingManifestResource struct {
	dynamic.ResourceInterface
}

// Create fails only for a residual manifest name.
func (r failingManifestResource) Create(ctx context.Context, object *unstructured.Unstructured, options metav1.CreateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if strings.HasPrefix(object.GetName(), "kos-extension-residual-") {
		return nil, errors.New("injected manifest failure")
	}
	return r.ResourceInterface.Create(ctx, object, options, subresources...)
}
