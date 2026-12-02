// Package kosdtc192 verifies KOSD-TC-192: when the admission configuration is
// absent, an entry is missing, an entry ignores failures, or an entry no longer
// selects the write, the control plane refuses a reference introduction with 503
// reference_gate_unavailable instead of relying on a gate that would admit it,
// while reads and retained references keep working (KOSD-AC-87).
package kosdtc192

import (
	"context"
	"net/http"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/tests/acceptance/harness"
)

const (
	entryGroup      = "desktop.example.test"
	entryVersion    = "v1"
	entryKind       = "DesktopEntry"
	entryPlural     = "desktopentries"
	entryNamespace  = "desktop"
	applicationName = "shop"
	definitionRef   = "plain"
	entryPath       = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	listPath        = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	requestTimeout  = 30 * time.Second
	refusedCode     = "reference_refused"
	gateCode        = "reference_gate_unavailable"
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
func entry(name string, reference map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion,
		"kind":       entryKind,
		"metadata": map[string]any{
			"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"},
		},
		"spec": map[string]any{"applicationRef": reference},
	}
}

// expectGateUnavailable asserts one answer is C-97's 503: retryable, nothing
// written.
func expectGateUnavailable(t *testing.T, step string, status int, body map[string]any) {
	t.Helper()
	if status != http.StatusServiceUnavailable {
		t.Fatalf("%s: status %d, body %v, want 503", step, status, body)
	}
	failure, _ := body["error"].(map[string]any)
	if failure["code"] != gateCode {
		t.Fatalf("%s: error = %v, want code %q", step, body["error"], gateCode)
	}
	if failure["retryable"] != true {
		t.Fatalf("%s: a gate that comes back must be retryable: %v", step, failure)
	}
	if failure["sideEffects"] != "none" {
		t.Fatalf("%s: a refused introduction leaves nothing: %v", step, failure)
	}
}

// TestTC192UnavailableGateRefusesTheIntroduction runs the unusable gate states,
// the retained write and the restore.
func TestTC192UnavailableGateRefusesTheIntroduction(t *testing.T) {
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
	admission := cluster.Kube.AdmissionregistrationV1()
	configurations := admission.ValidatingWebhookConfigurations()
	configuration, err := configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the admission configuration: %v", err)
	}

	// A first entry keeps a reference while the gate is unusable later.
	status, body := gateway.Call(t, http.MethodPost, entryPath, entry("retained", basis), nil)
	if status != http.StatusAccepted {
		t.Fatalf("create entry retained: status %d, body %v", status, body)
	}
	if _, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, "retained", metav1.GetOptions{}); err != nil {
		t.Fatalf("read entry retained: %v", err)
	}

	// retainedUpdate exercises the retained-edge write every failure state must
	// still allow: the new label lands and the original reference survives
	// (C-99, C-100).
	retainedUpdate := func(tag string) {
		stored, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, "retained", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read entry retained before %s: %v", tag, err)
		}
		updated := entry("retained", basis)
		updated["metadata"].(map[string]any)["labels"] = map[string]any{"managed-by": "kosd", "stage": tag}
		status, body := gateway.Call(t, http.MethodPut,
			"/api/v1/resources/DesktopEntry/retained?apiVersion="+entryGroup+"/"+entryVersion+"&namespace="+entryNamespace,
			updated, map[string]string{"If-Match": stored.GetResourceVersion()})
		if status != http.StatusAccepted {
			t.Fatalf("retained reference while %s: status %d, body %v", tag, status, body)
		}
		kept, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, "retained", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("reread entry retained after %s: %v", tag, err)
		}
		if kept.GetLabels()["stage"] != tag {
			t.Fatalf("the retained update while %s did not store its label: %v", tag, kept.GetLabels())
		}
		if name, _, _ := unstructured.NestedString(kept.Object, "spec", "applicationRef", "name"); name != applicationName {
			t.Fatalf("the retained update while %s changed the reference to %q", tag, name)
		}
	}

	restoreConfig := func() {
		stored, err := configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			snapshot := configuration.DeepCopy()
			snapshot.ResourceVersion = ""
			snapshot.UID = ""
			snapshot.CreationTimestamp = metav1.Time{}
			snapshot.DeletionTimestamp = nil
			snapshot.ManagedFields = nil
			if _, err := configurations.Create(ctx, snapshot, metav1.CreateOptions{}); err != nil {
				t.Fatalf("restore the admission configuration: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("reread the admission configuration: %v", err)
		}
		snapshot := configuration.DeepCopy()
		snapshot.ResourceVersion = stored.ResourceVersion
		snapshot.UID = stored.UID
		if _, err := configurations.Update(ctx, snapshot, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("restore the admission configuration: %v", err)
		}
	}

	// 1. The configuration is missing.
	if err := configurations.Delete(ctx, reference.WebhookConfigurationName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the admission configuration: %v", err)
	}
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("missing-gate", basis), nil)
	expectGateUnavailable(t, "create with the configuration missing", status, body)
	if _, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, "missing-gate", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the refused create stored an object: %v", err)
	}
	if status, body := gateway.Call(t, http.MethodGet, listPath, nil, nil); status != http.StatusOK {
		t.Fatalf("read the class while the gate is missing: status %d, body %v", status, body)
	}
	retainedUpdate("missing")
	restoreConfig()

	// 2. The class's webhook entry is missing.
	current, err := configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the configuration: %v", err)
	}
	withoutEntry := current.DeepCopy()
	withoutEntry.Webhooks = nil
	if _, err := configurations.Update(ctx, withoutEntry, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("remove the webhook entry: %v", err)
	}
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("disabled-gate", basis), nil)
	expectGateUnavailable(t, "create with the entry missing", status, body)
	if _, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, "disabled-gate", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the create refused without an entry stored an object: %v", err)
	}
	retainedUpdate("disabled")
	restoreConfig()

	// 3. The entry evaluates a failure as allowed.
	current, err = configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the configuration: %v", err)
	}
	open := current.DeepCopy()
	ignore := admissionregistrationv1.Ignore
	open.Webhooks[0].FailurePolicy = &ignore
	if _, err := configurations.Update(ctx, open, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("open the admission policy: %v", err)
	}
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("open-gate", basis), nil)
	expectGateUnavailable(t, "create with a failure-open entry", status, body)
	retainedUpdate("open")
	restoreConfig()

	// 4. The entry no longer carries the match condition, so it would judge
	// retained writes while the gate is down.
	current, err = configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the configuration: %v", err)
	}
	unconditional := current.DeepCopy()
	unconditional.Webhooks[0].MatchConditions = nil
	if _, err := configurations.Update(ctx, unconditional, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("remove the match condition: %v", err)
	}
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("unconditional-gate", basis), nil)
	expectGateUnavailable(t, "create with an unconditional entry", status, body)
	retainedUpdate("unconditional")
	restoreConfig()

	// Restoring the configuration lets the introduction work again.
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("after-restore", basis), nil)
	if status != http.StatusAccepted {
		t.Fatalf("a reference after the gate was restored: status %d, body %v", status, body)
	}

	// A failure-open setting does not turn a refused reference into a stored
	// one: the application starts removing, so the judgement refuses it before
	// the gate is consulted.
	current, err = configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the configuration: %v", err)
	}
	opened := current.DeepCopy()
	opened.Webhooks[0].FailurePolicy = &ignore
	if _, err := configurations.Update(ctx, opened, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("open the entry again: %v", err)
	}
	stored := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", applicationName)
	if status, body := gateway.Call(t, http.MethodDelete,
		"/api/v1/resources/Application/"+applicationName+"?namespace="+harness.Namespace, nil,
		map[string]string{"If-Match": stored.GetResourceVersion()}); status != http.StatusAccepted {
		t.Fatalf("delete the application: status %d, body %v", status, body)
	}
	cluster.ApplicationRound(t, controller, applicationName)
	removing := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("refused-with-open-gate", removing), nil)
	if status != http.StatusConflict {
		t.Fatalf("a reference to a removing application under a failure-open entry: status %d, body %v", status, body)
	}
	failure, _ := body["error"].(map[string]any)
	if failure["code"] != refusedCode {
		t.Fatalf("error = %v, want code %q", body["error"], refusedCode)
	}
}
