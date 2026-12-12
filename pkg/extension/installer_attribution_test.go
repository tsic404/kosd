package extension

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// unattributedComponent builds one system component no creator attributed. It
// carries an unrelated condition, a phase and health so a test can show the
// diagnostic leaves everything but the Reconciled entry alone.
func unattributedComponent(name, uid string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name": name, "uid": uid, "generation": int64(3), "resourceVersion": "7",
		},
		"spec": map[string]any{"package": map[string]any{"reference": "test://" + name}},
		"status": map[string]any{
			"phase":  "Ready",
			"health": map[string]any{"state": "Healthy"},
			"conditions": []any{map[string]any{
				"type": "Dependencies", "status": "True", "reason": "Met",
				"lastTransitionTime": "2026-01-02T03:04:05Z",
			}},
		},
	}}
}

// patchComponentStatus models the API server's merge patch of the component
// status subresource: the uid and resourceVersion in the document are
// preconditions, the named status fields merge, and the stored version moves.
func patchComponentStatus(client *dynamicfake.FakeDynamicClient) {
	client.PrependReactor("patch", "systemcomponents", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.MergePatchType || patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		stored, err := client.Tracker().Get(installComponentResource, "", patch.GetName())
		if err != nil {
			return true, nil, err
		}
		existing, ok := stored.(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		document := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &document.Object); err != nil {
			return true, nil, err
		}
		conflict := func(reason string) error {
			return apierrors.NewConflict(
				schema.GroupResource{Group: api.Group, Resource: "systemcomponents"}, patch.GetName(), errors.New(reason),
			)
		}
		if uid := string(document.GetUID()); uid != "" && uid != string(existing.GetUID()) {
			return true, nil, conflict("the object was replaced")
		}
		if version := document.GetResourceVersion(); version != "" && version != existing.GetResourceVersion() {
			return true, nil, conflict("the object has been modified")
		}
		merged := existing.DeepCopy()
		patchStatus, found, err := unstructured.NestedMap(document.Object, "status")
		if err != nil {
			return true, nil, err
		}
		if found {
			status, _, err := unstructured.NestedMap(merged.Object, "status")
			if err != nil {
				return true, nil, err
			}
			if status == nil {
				status = map[string]any{}
			}
			for key, value := range patchStatus {
				status[key] = value
			}
			if err := unstructured.SetNestedMap(merged.Object, status, "status"); err != nil {
				return true, nil, err
			}
		}
		merged.SetResourceVersion(nextResourceVersion(existing.GetResourceVersion()))
		if err := client.Tracker().Update(installComponentResource, merged, ""); err != nil {
			return true, nil, err
		}
		return true, merged.DeepCopy(), nil
	})
}

// nextResourceVersion moves a numeric stored version one step, as the API
// server does on every write.
func nextResourceVersion(version string) string {
	number, err := strconv.Atoi(version)
	if err != nil {
		return version
	}
	return strconv.Itoa(number + 1)
}

// writesOn counts the write requests a pass issued on one resource.
func writesOn(client *dynamicfake.FakeDynamicClient, resource string) int {
	count := 0
	for _, action := range client.Actions() {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete":
			if action.GetResource().Resource == resource {
				count++
			}
		}
	}
	return count
}

// storedComponent reads one component out of the fake cluster.
func storedComponent(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := client.Resource(installComponentResource).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read component %s: %v", name, err)
	}
	return object
}

// conditionOf returns one stored condition.
func conditionOf(t *testing.T, object *unstructured.Unstructured, conditionType string) metav1.Condition {
	t.Helper()
	for _, condition := range existingConditions(object) {
		if condition.Type == conditionType {
			return condition
		}
	}
	t.Fatalf("component %s carries no %s condition: %v", object.GetName(), conditionType, existingConditions(object))
	return metav1.Condition{}
}

// failingArtifacts fails the test if a pass fetches a package.
type failingArtifacts struct{ t *testing.T }

func (a failingArtifacts) Fetch(_ context.Context, reference string) ([]byte, error) {
	a.t.Fatalf("an unattributed component fetched %q", reference)
	return nil, nil
}

// TestInstallerInstall__unattributed_component_gets_a_blocking_condition covers
// KOSD-C-02 and KOSD-C-17: the component reconciler writes one Reconciled=False
// blocker on the unattributed component, keeps every other status field and
// condition, and neither installs, fetches nor fetches downstream objects.
func TestInstallerInstall__unattributed_component_gets_a_blocking_condition(t *testing.T) {
	ctx := context.Background()
	stray := unattributedComponent("stray", "uid-stray")
	client := newInstallCluster(t, []runtime.Object{stray})
	patchComponentStatus(client)
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: failingArtifacts{t: t},
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
	}

	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	if _, found := installation.Component("stray"); found {
		t.Fatalf("an unattributed component was installed: %+v", installation.Components())
	}

	stored := storedComponent(t, client, "stray")
	reconciled := conditionOf(t, stored, api.ConditionReconciled)
	if reconciled.Status != metav1.ConditionFalse || reconciled.Reason != ReasonUnmanagedComponent {
		t.Fatalf("Reconciled = %s/%s, want False/%s", reconciled.Status, reconciled.Reason, ReasonUnmanagedComponent)
	}
	if reconciled.ObservedGeneration != 3 {
		t.Fatalf("observedGeneration = %d, want the observed generation 3", reconciled.ObservedGeneration)
	}
	for _, want := range []string{markers.ManagedBy, "未发起安装", "Owner"} {
		if !strings.Contains(reconciled.Message, want) {
			t.Fatalf("message = %q, want it to contain %q", reconciled.Message, want)
		}
	}
	dependencies := conditionOf(t, stored, "Dependencies")
	if dependencies.Status != metav1.ConditionTrue || dependencies.Reason != "Met" {
		t.Fatalf("unrelated condition changed: %+v", dependencies)
	}
	if phase, _, _ := unstructured.NestedString(stored.Object, "status", "phase"); phase != "Ready" {
		t.Fatalf("phase = %q, want the stored Ready", phase)
	}
	if health, _, _ := unstructured.NestedMap(stored.Object, "status", "health"); health["state"] != "Healthy" {
		t.Fatalf("health = %v, want the stored Healthy", health)
	}
	if labels := stored.GetLabels(); labels[markers.ManagedBy] != "" {
		t.Fatalf("the installer attributed the component: %v", labels)
	}
	if len(stored.GetFinalizers()) != 0 {
		t.Fatalf("the unattributed component gained finalizers: %v", stored.GetFinalizers())
	}
	if got := writesOn(client, "events"); got != 0 {
		t.Fatalf("the pass issued %d event write(s), want none", got)
	}
	if _, err := client.Resource(installProviderResource).Get(ctx, "stray", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the report registered a provider (err %v)", err)
	}
}

// TestInstallerInstall__unchanged_diagnostic_is_not_rewritten covers KOSD-C-17:
// an unchanged observation submits no second write and keeps the transition
// time.
func TestInstallerInstall__unchanged_diagnostic_is_not_rewritten(t *testing.T) {
	ctx := context.Background()
	client := newInstallCluster(t, []runtime.Object{unattributedComponent("stray", "uid-stray")})
	patchComponentStatus(client)
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: MemoryArtifacts{},
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
	}

	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	first := conditionOf(t, storedComponent(t, client, "stray"), api.ConditionReconciled)
	before := writesOn(client, "systemcomponents")
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("second install: %v", err)
	}
	if after := writesOn(client, "systemcomponents"); after != before {
		t.Fatalf("the second pass issued %d status write(s), want none", after-before)
	}
	second := conditionOf(t, storedComponent(t, client, "stray"), api.ConditionReconciled)
	if !first.LastTransitionTime.Equal(&second.LastTransitionTime) {
		t.Fatalf("transition time moved from %v to %v", first.LastTransitionTime, second.LastTransitionTime)
	}
}

// TestInstallerInstall__generation_change_updates_the_observed_generation
// covers KOSD-C-17: the same object at a new generation is reported again, the
// condition moves to the new observed generation and the transition time stays.
func TestInstallerInstall__generation_change_updates_the_observed_generation(t *testing.T) {
	ctx := context.Background()
	client := newInstallCluster(t, []runtime.Object{unattributedComponent("stray", "uid-stray")})
	patchComponentStatus(client)
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: MemoryArtifacts{},
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	first := conditionOf(t, storedComponent(t, client, "stray"), api.ConditionReconciled)

	stored := storedComponent(t, client, "stray")
	if err := unstructured.SetNestedField(stored.Object, int64(4), "metadata", "generation"); err != nil {
		t.Fatalf("bump the generation: %v", err)
	}
	stored.SetResourceVersion("8")
	if err := client.Tracker().Update(installComponentResource, stored, ""); err != nil {
		t.Fatalf("store the new generation: %v", err)
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("second install: %v", err)
	}
	second := conditionOf(t, storedComponent(t, client, "stray"), api.ConditionReconciled)
	if second.ObservedGeneration != 4 {
		t.Fatalf("observedGeneration = %d, want the new generation 4", second.ObservedGeneration)
	}
	if !first.LastTransitionTime.Equal(&second.LastTransitionTime) {
		t.Fatalf("transition time moved from %v to %v", first.LastTransitionTime, second.LastTransitionTime)
	}
}

// TestInstallerInstall__declined_component_gets_no_diagnostic covers KOSD-C-02:
// a declined object receives no diagnostic, and an existing one is neither
// refreshed nor cleared.
func TestInstallerInstall__declined_component_gets_no_diagnostic(t *testing.T) {
	for _, value := range []string{"", "true"} {
		t.Run("declined="+value, func(t *testing.T) {
			ctx := context.Background()
			stray := unattributedComponent("stray", "uid-stray")
			stray.SetLabels(map[string]string{markers.Declined: value})
			client := newInstallCluster(t, []runtime.Object{stray})
			patchComponentStatus(client)
			installer := &Installer{
				Dynamic:   client,
				Resources: installResources(),
				Artifacts: MemoryArtifacts{},
				Status:    &write.Writer{Dynamic: client, Resources: installResources()},
			}
			if _, err := installer.Install(ctx); err != nil {
				t.Fatalf("install: %v", err)
			}
			if got := writesOn(client, "systemcomponents"); got != 0 {
				t.Fatalf("a declined component received %d write(s), want none", got)
			}
			stored := storedComponent(t, client, "stray")
			if _, found := state.Find(existingConditions(stored), api.ConditionReconciled); found {
				t.Fatalf("a declined component gained a diagnostic: %v", existingConditions(stored))
			}
		})
	}
}

// TestInstallerInstall__refused_diagnostic_is_logged_and_retried covers the
// failure boundary KOSD-C-17 names: a refused write names the object, UID and
// cause, does not block the other components, and is retried on the next pass.
func TestInstallerInstall__refused_diagnostic_is_logged_and_retried(t *testing.T) {
	ctx := context.Background()
	managedObjects, artifacts := installSet(t, 1)
	client := newInstallCluster(t, append(managedObjects, unattributedComponent("stray", "uid-stray")))
	patchComponentStatus(client)
	client.PrependReactor("patch", "systemcomponents", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.MergePatchType || patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &applied.Object); err != nil {
			return true, nil, err
		}
		status, _, _ := unstructured.NestedMap(applied.Object, "status")
		if len(status) == 1 {
			if _, onlyConditions := status["conditions"]; onlyConditions {
				return true, nil, apierrors.NewForbidden(
					schema.GroupResource{Group: api.Group, Resource: "systemcomponents/status"},
					patch.GetName(), errors.New("the diagnostic write is refused"),
				)
			}
		}
		return false, nil, nil
	})
	var logged bytes.Buffer
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
		Log:       slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{})),
	}

	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("a refused diagnostic failed the pass: %v", err)
	}
	if result, found := installation.Component("app-00"); !found || !result.HasVerifiedPackage {
		t.Fatalf("the other component was blocked: %+v (found %v)", result, found)
	}
	output := logged.String()
	for _, want := range []string{"report the unattributed system component", "uid-stray", "forbidden"} {
		if !strings.Contains(output, want) {
			t.Fatalf("log = %q, want it to name %q", output, want)
		}
	}
	if stored := storedComponent(t, client, "stray"); len(existingConditions(stored)) != 1 {
		t.Fatalf("the refused condition landed: %v", existingConditions(stored))
	}

	// The next pass on a writable cluster reports it.
	retry := newInstallCluster(t, []runtime.Object{unattributedComponent("stray", "uid-stray")})
	patchComponentStatus(retry)
	retrying := &Installer{
		Dynamic:   retry,
		Resources: installResources(),
		Artifacts: MemoryArtifacts{},
		Status:    &write.Writer{Dynamic: retry, Resources: installResources()},
	}
	if _, err := retrying.Install(ctx); err != nil {
		t.Fatalf("retry install: %v", err)
	}
	if reconciled := conditionOf(t, storedComponent(t, retry, "stray"), api.ConditionReconciled); reconciled.Reason != ReasonUnmanagedComponent {
		t.Fatalf("retry condition = %+v, want the diagnostic", reconciled)
	}
}

// TestInstallerInstall__managed_transition_replaces_the_diagnostic covers the
// recovery KOSD-C-17 names: adding a legal managed-by marker to the same object
// makes the next pass install it and replace the diagnostic with the normal
// install status.
func TestInstallerInstall__managed_transition_replaces_the_diagnostic(t *testing.T) {
	ctx := context.Background()
	declaration := Declaration{Identifier: "demo.app", Version: "1.0.0"}
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	artifacts := MemoryArtifacts{"test://app": content}
	client := newInstallCluster(t, []runtime.Object{unattributedComponent("app", "uid-app")})
	patchComponentStatus(client)
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("unattributed install: %v", err)
	}
	if reconciled := conditionOf(t, storedComponent(t, client, "app"), api.ConditionReconciled); reconciled.Reason != ReasonUnmanagedComponent {
		t.Fatalf("first pass condition = %+v, want the diagnostic", reconciled)
	}

	stored := storedComponent(t, client, "app")
	stored.SetLabels(map[string]string{markers.ManagedBy: write.ManagedByValue})
	if err := unstructured.SetNestedField(stored.Object, digest, "spec", "package", "digest"); err != nil {
		t.Fatalf("set the digest: %v", err)
	}
	if _, err := client.Resource(installComponentResource).Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("mark the component managed: %v", err)
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("managed install: %v", err)
	}
	if result, found := installation.Component("app"); !found || result.Phase != PhaseInstalled {
		t.Fatalf("component = %+v (found %v), want the installed package", result, found)
	}
	reconciled := conditionOf(t, storedComponent(t, client, "app"), api.ConditionReconciled)
	if reconciled.Reason == ReasonUnmanagedComponent || reconciled.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %+v, want the normal install status", reconciled)
	}
}

// TestControlPlaneCreatedComponent__is_installed covers the control plane's
// creation path: POST /api/v1/resources/SystemComponent stamps the managed-by
// marker (KOSD-C-02) and the object installs, with no unattributed diagnostic.
func TestControlPlaneCreatedComponent__is_installed(t *testing.T) {
	ctx := context.Background()
	content, digest, err := Pack(Declaration{Identifier: "demo.panel", Version: "1.0.0"}, nil)
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	artifacts := MemoryArtifacts{"test://panel": content}
	client := newInstallCluster(t, nil)
	patchComponentStatus(client)
	server, err := controlplane.New(controlplane.Config{Dynamic: client})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata":   map[string]any{"name": "panel"},
		"spec":       map[string]any{"package": map[string]any{"reference": "test://panel", "digest": digest}},
	})
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources/SystemComponent", bytes.NewReader(body))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("create status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}

	created := storedComponent(t, client, "panel")
	if got := created.GetLabels()[markers.ManagedBy]; got != write.ManagedByValue {
		t.Fatalf("created managed-by = %q, want %q", got, write.ManagedByValue)
	}
	created.SetUID("uid-panel")
	if _, err := client.Resource(installComponentResource).Update(ctx, created, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("assign the component UID: %v", err)
	}
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	result, found := installation.Component("panel")
	if !found || result.Phase != PhaseInstalled || !result.HasVerifiedPackage {
		t.Fatalf("component = %+v (found %v), want the installed package", result, found)
	}
	stored := storedComponent(t, client, "panel")
	if reconciled := conditionOf(t, stored, api.ConditionReconciled); reconciled.Reason == ReasonUnmanagedComponent {
		t.Fatalf("the installed component kept the unattributed diagnostic: %+v", reconciled)
	}
	if phase, _, _ := unstructured.NestedString(stored.Object, "status", "phase"); phase != PhaseInstalled {
		t.Fatalf("stored phase = %q, want %q", phase, PhaseInstalled)
	}
}

// TestUpgradePreflight__does_not_report_unattributed_components covers the
// shared read: a real installed target is preflighted while an unattributed
// component is present, and the preflight issues no write of any kind (KOSD-C-16,
// KOSD-C-88).
func TestUpgradePreflight__does_not_report_unattributed_components(t *testing.T) {
	ctx := context.Background()
	current := installerDeclaration("demo.app")
	content, digest, err := Pack(current, nil)
	if err != nil {
		t.Fatalf("pack the installed declaration: %v", err)
	}
	target := installerDeclaration("demo.app")
	target.Version = "2.0.0"
	targetContent, targetDigest, err := Pack(target, nil)
	if err != nil {
		t.Fatalf("pack the target declaration: %v", err)
	}
	artifacts := MemoryArtifacts{"test://app": content, "test://app-v2": targetContent}
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("app", "uid-app", "test://app", digest, false, ComponentFinalizer),
		unattributedComponent("stray", "uid-stray"),
	})
	installer := &Installer{
		Dynamic:   client,
		Resources: installResources(),
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: installResources()},
	}
	preflight, err := installer.UpgradePreflight(ctx, []UpgradeTarget{{
		Component: "app", Reference: "test://app-v2", Digest: targetDigest,
	}})
	if err != nil {
		t.Fatalf("upgrade preflight: %v", err)
	}
	if preflight.IsBlocked || len(preflight.Components) != 1 {
		t.Fatalf("preflight = %+v, want one judged target", preflight)
	}
	for _, resource := range []string{"systemcomponents", "providers", "events"} {
		if got := writesOn(client, resource); got != 0 {
			t.Fatalf("the preflight issued %d write(s) on %s, want none", got, resource)
		}
	}
}
