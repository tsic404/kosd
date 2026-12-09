package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
)

// gadgetComponent is a second active component in the same installation, so a
// failed backend can be judged beside a healthy one (KOSD-TC-216).
func gadgetComponent() extension.ComponentResult {
	return extension.ComponentResult{
		Name:       "gadgets",
		Generation: 3,
		Identifier: "demo.gadgets",
		Phase:      extension.PhaseReady,
		Contributions: extension.Contributions{
			Controllers: []extension.Controller{{
				ID:      "gadget",
				Runtime: &extension.ControllerRuntime{Image: runtimeImage},
			}},
		},
	}
}

// gadgetRegistration is gadgetComponent's registration at one endpoint.
func gadgetRegistration(endpoint string, pki runtimePKI) ControllerRegistration {
	return ControllerRegistration{
		Component:           "gadgets",
		Identifier:          "demo.gadgets",
		Controller:          "gadget",
		Install:             "install-1",
		Endpoint:            endpoint,
		CABundle:            runtimeRegistration(endpoint, pki).CABundle,
		PermissionsVerified: true,
		ObservedAt:          time.Now().UTC().Format(time.RFC3339),
	}
}

// replaceRegistrations writes the seam the installation renders for a round
// (KOSD-C-111).
func replaceRegistrations(t *testing.T, kube *k8sfake.Clientset, registrations []ControllerRegistration) {
	t.Helper()
	raw, err := json.Marshal(registrations)
	if err != nil {
		t.Fatalf("encode registrations: %v", err)
	}
	configMap, err := kube.CoreV1().ConfigMaps(api.SystemNamespace).Get(context.Background(),
		ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		configMap = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: api.SystemNamespace}}
	}
	if configMap.Data == nil {
		configMap.Data = map[string]string{}
	}
	configMap.Data[ControllerRuntimeConfigKey] = string(raw)
	if _, err := kube.CoreV1().ConfigMaps(api.SystemNamespace).Update(context.Background(), configMap, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("replace the registration seam: %v", err)
	}
}

// TestControllerReady__ReportsUnavailableWithoutDisturbingOtherBackends pins
// the first half of KOSD-TC-216: one backend that answers not-ready is False /
// ControllerUnavailable, the other backend of the same installation stays
// True, and removing the obstacle makes the next round ready with no stale
// failure left (KOSD-C-110).
func TestControllerReady__ReportsUnavailableWithoutDisturbingOtherBackends(t *testing.T) {
	pki := newRuntimePKI(t)
	failing := startRuntimeServer(t, pki, http.StatusServiceUnavailable, nil, nil)
	ready := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	kube := runtimeKube(t, pki, failing.URL, []ControllerRegistration{
		runtimeRegistration(failing.URL, pki),
		gadgetRegistration(ready.URL, pki),
	})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())

	widget := manager.ControllerReady(context.Background(), runtimeComponent())
	if widget == nil || widget.Status != metav1.ConditionFalse || widget.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("widget condition = %+v, want False/%s", widget, extension.ReasonControllerUnavailable)
	}
	gadget := manager.ControllerReady(context.Background(), gadgetComponent())
	if gadget == nil || gadget.Status != metav1.ConditionTrue {
		t.Fatalf("gadget condition = %+v, want True while the widget backend fails", gadget)
	}

	// Removing the obstacle is enough: the next round probes again, reports
	// ready, and no half-applied state from the failed round survives.
	replaceRegistrations(t, kube, []ControllerRegistration{
		{
			Component:           "demo",
			Identifier:          "demo.widgets",
			Controller:          "widget",
			Install:             "install-1",
			Endpoint:            ready.URL,
			CABundle:            runtimeRegistration(ready.URL, pki).CABundle,
			PermissionsVerified: true,
			ObservedAt:          time.Now().UTC().Format(time.RFC3339),
		},
		gadgetRegistration(ready.URL, pki),
	})
	manager.Refresh(context.Background())
	widget = manager.ControllerReady(context.Background(), runtimeComponent())
	if widget == nil || widget.Status != metav1.ConditionTrue {
		t.Fatalf("widget condition after the obstacle was removed = %+v, want True", widget)
	}
	gadget = manager.ControllerReady(context.Background(), gadgetComponent())
	if gadget == nil || gadget.Status != metav1.ConditionTrue {
		t.Fatalf("gadget condition after the recovery = %+v, want True", gadget)
	}
}

// TestControllerReady__ReportsUnobservedForAgedEvidenceThenRecovers pins the
// second half of KOSD-TC-216: a backend whose last valid observation is older
// than two minutes is Unknown / ControllerUnobserved without naming an object
// class, the other backend keeps its verdict, and a refreshed observation moves
// the backend back to its actual result (KOSD-C-110).
func TestControllerReady__ReportsUnobservedForAgedEvidenceThenRecovers(t *testing.T) {
	pki := newRuntimePKI(t)
	ready := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	aged := runtimeRegistration(ready.URL, pki)
	aged.ObservedAt = time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
	kube := runtimeKube(t, pki, ready.URL, []ControllerRegistration{aged, gadgetRegistration(ready.URL, pki)})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())

	widget := manager.ControllerReady(context.Background(), runtimeComponent())
	if widget == nil || widget.Status != metav1.ConditionUnknown || widget.Reason != extension.ReasonControllerUnobserved {
		t.Fatalf("widget condition = %+v, want Unknown/%s", widget, extension.ReasonControllerUnobserved)
	}
	if strings.Contains(widget.Message, "Widget") {
		t.Fatalf("the unobserved message %q names an object class", widget.Message)
	}
	gadget := manager.ControllerReady(context.Background(), gadgetComponent())
	if gadget == nil || gadget.Status != metav1.ConditionTrue {
		t.Fatalf("gadget condition = %+v, want True while the widget evidence is aged", gadget)
	}

	// A refreshed observation is verifiable again: the verdict follows the
	// actual ready answer instead of keeping the Unknown state.
	replaceRegistrations(t, kube, []ControllerRegistration{runtimeRegistration(ready.URL, pki), gadgetRegistration(ready.URL, pki)})
	manager.Refresh(context.Background())
	widget = manager.ControllerReady(context.Background(), runtimeComponent())
	if widget == nil || widget.Status != metav1.ConditionTrue {
		t.Fatalf("widget condition after the refresh = %+v, want True", widget)
	}
}

// TestControllerReady__KeepsTheEntryWithinTheWindowWhenThisRoundDidNotWrite
// pins the control row of KOSD-TC-216: an entry whose own observation is still
// inside the window and whose evidence is verifiable does not turn Unknown just
// because this round could not write an observation; the kernel reports the
// entry as it stands (KOSD-C-110).
func TestControllerReady__KeepsTheEntryWithinTheWindowWhenThisRoundDidNotWrite(t *testing.T) {
	pki := newRuntimePKI(t)
	ready := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	kube := runtimeKube(t, pki, ready.URL, []ControllerRegistration{runtimeRegistration(ready.URL, pki)})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	before := manager.ControllerReady(context.Background(), runtimeComponent())
	if before == nil || before.Status != metav1.ConditionTrue {
		t.Fatalf("first round condition = %+v, want True", before)
	}

	// The next round cannot read the seam, so it records no new observation.
	kube.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("registration seam unavailable")
	})
	manager.Refresh(context.Background())

	after := manager.ControllerReady(context.Background(), runtimeComponent())
	if after == nil || after.Status != metav1.ConditionTrue {
		t.Fatalf("condition after an unwritten observation = %+v, want the entry's True", after)
	}
	if after.Reason == extension.ReasonControllerUnobserved {
		t.Fatalf("condition reason = %q, want no Unknown from a missing write", after.Reason)
	}
}
