// Package kosdtc197 verifies KOSD-TC-197: the reference gate's unavailable
// states have distinct statuses on the two entry points. The control plane
// answers 503 reference_gate_unavailable; a direct write reaches the running
// kernel's admission, which answers 500 when the webhook cannot be called and
// 503 when it cannot decide. The whole control plane being unreachable is a
// connection failure, not a 503 (KOSD-AC-88, KOSD-C-100).
package kosdtc197

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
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
	gateCode        = "reference_gate_unavailable"
)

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

func entry(name string, basis map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"}},
		"spec": map[string]any{"applicationRef": basis},
	}
}

// statusCode reads one API error's transport code.
func statusCode(err error) int {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return int(status.Status().Code)
	}
	return 0
}

// TestTC197TheErrorSurface runs the case.
func TestTC197TheErrorSurface(t *testing.T) {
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

	// The reference is stored so the case can exercise a retained update.
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("held", basis), nil); status != http.StatusAccepted {
		t.Fatalf("create the held entry: status %d, body %v", status, body)
	}
	entries := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace)
	held, err := entries.Get(ctx, "held", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the held entry: %v", err)
	}

	// The endpoint is not ready: the control plane refuses with 503, and a
	// direct write reaches a webhook the running kernel cannot call.
	referenceGate.Stop()
	status, body := gateway.Call(t, http.MethodPost, entryPath, entry("control-plane-down", basis), nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("control-plane introduction with the endpoint down: status %d, body %v, want 503", status, body)
	}
	if failure, _ := body["error"].(map[string]any); failure["code"] != gateCode {
		t.Fatalf("control-plane introduction error = %v, want %q", body["error"], gateCode)
	}
	_, err = entries.Create(ctx, &unstructured.Unstructured{Object: entry("direct-down", basis)}, metav1.CreateOptions{})
	if err == nil {
		t.Fatal("a direct introduction with the endpoint down was stored")
	}
	if statusCode(err) != http.StatusInternalServerError || !strings.Contains(err.Error(), "webhook") {
		t.Fatalf("direct introduction with the endpoint down = %v, want the running kernel's 500 naming the webhook", err)
	}
	if apierrors.IsConflict(err) {
		t.Fatalf("a direct write was reported as the control plane's 409: %v", err)
	}
	// Neither refused create left an object or a reference placeholder behind
	// (C-97, C-100).
	for _, name := range []string{"direct-down", "control-plane-down"} {
		if _, err := entries.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the refused create left %q behind: %v", name, err)
		}
	}
	// Unaffected operations keep working: reads, a retained label update, an
	// update that removes the reference, deletes and other classes.
	if status, body := gateway.Call(t, http.MethodGet, listPath, nil, nil); status != http.StatusOK {
		t.Fatalf("read the class while the endpoint is down: status %d, body %v", status, body)
	}
	labelled := held.DeepCopy()
	labelledLabels := labelled.GetLabels()
	if labelledLabels == nil {
		labelledLabels = map[string]string{}
	}
	labelledLabels["stage"] = "reviewed"
	labelled.SetLabels(labelledLabels)
	if _, err := entries.Update(ctx, labelled, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("a retained reference update while the endpoint is down: %v", err)
	}
	current, err := entries.Get(ctx, "held", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the held entry: %v", err)
	}
	if current.GetLabels()["stage"] != "reviewed" {
		t.Fatalf("the retained update's label was not stored: %v", current.GetLabels())
	}
	if name, _, _ := unstructured.NestedString(current.Object, "spec", "applicationRef", "name"); name != applicationName {
		t.Fatalf("the retained update lost the reference: %v", current.Object["spec"])
	}
	removed := current.DeepCopy()
	removed.Object["spec"] = map[string]any{}
	if _, err := entries.Update(ctx, removed, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("an update removing the reference while the endpoint is down: %v", err)
	}
	if err := entries.Delete(ctx, "held", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("a delete of the declared class while the endpoint is down: %v", err)
	}
	if _, err := cluster.Kube.CoreV1().ConfigMaps(harness.Namespace).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "other-class", Namespace: harness.Namespace},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("a write to another class while the endpoint is down: %v", err)
	}

	// The endpoint is reachable but cannot decide: the running kernel reports
	// the webhook's 503.
	referenceGate.Restart(t)
	referenceGate.RefreshReferenceConfiguration(t)
	// The running kernel reloads the configuration asynchronously; wait until
	// the new endpoint answers before the failure is opened.
	harness.Eventually(t, 20*time.Second, "the restarted endpoint to answer", func() bool {
		object := &unstructured.Unstructured{Object: entry("restart-canary", basis)}
		if _, err := entries.Create(ctx, object, metav1.CreateOptions{}); err != nil {
			return false
		}
		_ = entries.Delete(ctx, "restart-canary", metav1.DeleteOptions{})
		return true
	})
	referenceGate.Fail(true)
	_, err = entries.Create(ctx, &unstructured.Unstructured{Object: entry("direct-undecided", basis)}, metav1.CreateOptions{})
	if statusCode(err) != http.StatusServiceUnavailable {
		t.Fatalf("a direct write the endpoint cannot decide = %v, want 503", err)
	}
	if strings.Contains(err.Error(), "reference_refused") || strings.Contains(err.Error(), gateCode) {
		t.Fatalf("the running kernel's 503 carries a KOS code: %v", err)
	}
	// The control plane refuses the same write with its own retryable code.
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("control-plane-undecided", basis), nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("control-plane introduction the endpoint cannot decide: status %d, body %v", status, body)
	}
	// Reads and retained writes still work.
	if status, body := gateway.Call(t, http.MethodGet, listPath, nil, nil); status != http.StatusOK {
		t.Fatalf("read the class while the endpoint cannot decide: status %d, body %v", status, body)
	}
	referenceGate.Fail(false)
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("after-recovery", basis), nil); status != http.StatusAccepted {
		t.Fatalf("an introduction after the endpoint recovered: status %d, body %v", status, body)
	}

	// The whole control-plane process is unreachable: the client gets a
	// connection failure, not a 503 with a KOS code.
	gateway.Stop()
	request, err := http.NewRequest(http.MethodGet, gateway.URL+listPath, nil)
	if err != nil {
		t.Fatalf("build the unreachable request: %v", err)
	}
	if response, err := http.DefaultClient.Do(request); err == nil {
		response.Body.Close()
		t.Fatal("a request to the stopped control plane answered")
	}
}
