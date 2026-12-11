package kernel

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
)

const (
	runtimeWidgetGroup = "widgets.example.test"
	runtimeImage       = "registry.kos.tsic.test/widgets-controller@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// runtimePKI is one test certificate authority, a server certificate and the
// kernel's client certificate.
type runtimePKI struct {
	caPEM      []byte
	pool       *x509.CertPool
	server     tls.Certificate
	clientCert []byte
	clientKey  []byte
}

// newRuntimePKI builds the mutual-TLS materials a backend and the kernel
// identity use.
func newRuntimePKI(t *testing.T) runtimePKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kos-controller-runtime-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA certificate: %v", err)
	}
	caCertificate, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA certificate: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append CA certificate")
	}

	issue := func(serial int64, usage x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate certificate key: %v", err)
		}
		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: "kos-controller-runtime-test"},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		}
		if usage == x509.ExtKeyUsageServerAuth {
			template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			template.DNSNames = []string{"localhost"}
		}
		der, err := x509.CreateCertificate(rand.Reader, template, caCertificate, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create certificate: %v", err)
		}
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("marshal certificate key: %v", err)
		}
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatalf("build key pair: %v", err)
		}
		return pair, certPEM, keyPEM
	}

	serverPair, _, _ := issue(2, x509.ExtKeyUsageServerAuth)
	_, clientCert, clientKey := issue(3, x509.ExtKeyUsageClientAuth)
	return runtimePKI{
		caPEM:      caPEM,
		pool:       pool,
		server:     serverPair,
		clientCert: clientCert,
		clientKey:  clientKey,
	}
}

// runtimeKube seeds the registration seam. nil means the installation has not
// rendered the ConfigMap; an empty slice renders an empty registration list.
func runtimeKube(t *testing.T, pki runtimePKI, endpoint string, registrations []ControllerRegistration) *k8sfake.Clientset {
	t.Helper()
	objects := make([]kruntime.Object, 0, 2)
	if registrations != nil {
		raw, err := json.Marshal(registrations)
		if err != nil {
			t.Fatalf("encode registrations: %v", err)
		}
		objects = append(objects, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: api.SystemNamespace},
			Data:       map[string]string{ControllerRuntimeConfigKey: string(raw)},
		})
	}
	if endpoint != "" {
		objects = append(objects, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: api.SystemNamespace},
			Data: map[string][]byte{
				"tls.crt": pki.clientCert,
				"tls.key": pki.clientKey,
			},
		})
	}
	return k8sfake.NewSimpleClientset(objects...)
}

// runtimeRegistration is one registration matching runtimeComponent.
func runtimeRegistration(endpoint string, pki runtimePKI) ControllerRegistration {
	return ControllerRegistration{
		Component:           "demo",
		Identifier:          "demo.widgets",
		Controller:          "widget",
		Install:             "install-1",
		Endpoint:            endpoint,
		CABundle:            base64.StdEncoding.EncodeToString(pki.caPEM),
		PermissionsVerified: true,
		ObservedAt:          time.Now().UTC().Format(time.RFC3339),
	}
}

// runtimeComponent is one active component declaring a controller runtime.
func runtimeComponent() extension.ComponentResult {
	return extension.ComponentResult{
		Name:       "demo",
		Generation: 3,
		Identifier: "demo.widgets",
		Phase:      extension.PhaseReady,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: runtimeWidgetGroup, Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      "widget",
				Manages: []extension.GroupKind{{Group: runtimeWidgetGroup, Kind: "Widget"}},
				Runtime: &extension.ControllerRuntime{Image: runtimeImage},
			}},
		},
	}
}

// runtimeManager builds a manager over the given seam.
func runtimeManager(kube *k8sfake.Clientset, definitions extension.ObjectDefinitions, unsupported bool, now func() time.Time) *RuntimeManager {
	return NewRuntimeManager(RuntimeManagerOptions{
		Kube:        kube,
		Definitions: definitions,
		Resources: map[schema.GroupKind]string{
			{Group: runtimeWidgetGroup, Kind: "Widget"}: "widgets",
			{Group: "", Kind: "ConfigMap"}:              "configmaps",
		},
		Unsupported: unsupported,
		Log:         slog.New(slog.DiscardHandler),
		Now:         now,
	})
}

// startRuntimeServer is a private HTTPS backend that requires the kernel's
// client certificate.
func startRuntimeServer(t *testing.T, pki runtimePKI, readyStatus int, reconcileStatus func() int, received func(controllerTrigger)) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			w.WriteHeader(readyStatus)
		case "/reconcile":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var trigger controllerTrigger
			if err := json.Unmarshal(body, &trigger); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if received != nil {
				received(trigger)
			}
			status := http.StatusNoContent
			if reconcileStatus != nil {
				status = reconcileStatus()
			}
			w.WriteHeader(status)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.server},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.pool,
		MinVersion:   tls.VersionTLS12,
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

// TestRuntimeManagerReportsMissingRuntime pins KOSD-C-110's first reason: a
// controller without a runtime declaration never becomes ready.
func TestRuntimeManagerReportsMissingRuntime(t *testing.T) {
	result := runtimeComponent()
	result.Contributions.Controllers[0].Runtime = nil
	condition := runtimeManager(nil, nil, false, nil).ControllerReady(context.Background(), result)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerRuntimeMissing {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerReportsUnsupportedDeployment pins KOSD-C-110's external
// control-plane reason.
func TestRuntimeManagerReportsUnsupportedDeployment(t *testing.T) {
	condition := runtimeManager(nil, nil, true, nil).ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnsupported {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerReportsStartingWithoutRegistration pins KOSD-C-110's
// initial-wait reason: no registration seam yet means the installation has not
// started a backend.
func TestRuntimeManagerReportsStartingWithoutRegistration(t *testing.T) {
	manager := runtimeManager(runtimeKube(t, runtimePKI{}, "", nil), nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerStarting {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerReportsUnavailableWhenProbeIsNot204 pins KOSD-C-109 and
// KOSD-C-110: only 204 is ready; 503 is a known unavailable backend.
func TestRuntimeManagerReportsUnavailableWhenProbeIsNot204(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusServiceUnavailable, nil, nil)
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{runtimeRegistration(server.URL, pki)}), nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerRequires204NotAnySuccess pins the exact ready answer: a 200
// from /readyz is not the KOSD-C-109 contract and must not report ready.
func TestRuntimeManagerRequires204NotAnySuccess(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusOK, nil, nil)
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{runtimeRegistration(server.URL, pki)}), nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerReportsReadyForAnAuthenticated204 pins the positive path:
// the kernel presents its client certificate and the backend accepts rounds.
func TestRuntimeManagerReportsReadyForAnAuthenticated204(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{runtimeRegistration(server.URL, pki)}), nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != extension.ReasonControllerReady {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerReportsUnobservedAfterEvidenceExpires pins KOSD-C-110's
// two-minute bound: evidence older than that is Unknown, never assumed ready.
func TestRuntimeManagerReportsUnobservedAfterEvidenceExpires(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	now := time.Now()
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{runtimeRegistration(server.URL, pki)}), nil, false, func() time.Time { return now })
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("initial condition = %+v", condition)
	}
	now = now.Add(controllerEvidenceTTL + time.Second)
	condition = manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerUnobserved {
		t.Fatalf("expired condition = %+v", condition)
	}
}

// TestRuntimeManagerTreatsEachRegistrationEntrysObservationAsItsOwn pins
// KOSD-C-116's per-entry observation: an entry whose observedAt is missing or
// older than the evidence window is unobserved even while a sibling's fresh
// entry still reports ready, because one backend's refresh may not extend
// another's evidence.
func TestRuntimeManagerTreatsEachRegistrationEntrysObservationAsItsOwn(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	fresh := runtimeRegistration(server.URL, pki)
	fresh.Controller = "fresh"
	stale := runtimeRegistration(server.URL, pki)
	stale.Controller = "stale"
	stale.ObservedAt = time.Now().Add(-controllerEvidenceTTL - time.Second).UTC().Format(time.RFC3339)
	missing := runtimeRegistration(server.URL, pki)
	missing.Controller = "missing"
	missing.ObservedAt = ""
	manager := runtimeManager(runtimeKube(t, pki, server.URL,
		[]ControllerRegistration{fresh, stale, missing}), nil, false, nil)
	manager.Refresh(context.Background())
	if verdict, _, _ := manager.probeVerdict("demo.widgets", "fresh"); verdict.status != metav1.ConditionTrue {
		t.Fatalf("fresh entry = %+v, want the fresh observation to stand", verdict)
	}
	for _, controller := range []string{"stale", "missing"} {
		verdict, _, found := manager.probeVerdict("demo.widgets", controller)
		if !found || verdict.status != metav1.ConditionUnknown || verdict.reason != extension.ReasonControllerUnobserved {
			t.Fatalf("%s entry = %+v (found %v), want Unknown/ControllerUnobserved", controller, verdict, found)
		}
	}
}

// TestRuntimeManagerReportsUnobservedWhenRegistrationIsUnreadable pins the
// transient-read path: a failed read does not fail the install pass, it
// reports that evidence cannot be verified.
func TestRuntimeManagerReportsUnobservedWhenRegistrationIsUnreadable(t *testing.T) {
	kube := k8sfake.NewSimpleClientset()
	kube.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, kruntime.Object, error) {
		return true, nil, errors.New("api unavailable")
	})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerUnobserved {
		t.Fatalf("condition = %+v", condition)
	}
}

// unservedDefinitions reports one fixed unserved class.
type unservedDefinitions map[extension.GroupKind]string

// Unserved implements extension.ObjectDefinitions.
func (d unservedDefinitions) Unserved(context.Context, []extension.ObjectClass) (map[extension.GroupKind]string, error) {
	return d, nil
}

// TestRuntimeManagerKeepsAnUnservedClassStarting pins the "needed classes are
// served" half of KOSD-C-110's ready condition.
func TestRuntimeManagerKeepsAnUnservedClassStarting(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	definitions := unservedDefinitions{
		{Group: runtimeWidgetGroup, Kind: "Widget"}: "对象定义 widgets.widgets.example.test 尚未创建",
	}
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{runtimeRegistration(server.URL, pki)}), definitions, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerStarting {
		t.Fatalf("condition = %+v", condition)
	}
}

// TestRuntimeManagerDispatchesReconcileTriggers pins KOSD-C-109's payload and
// answer mapping: 204 settles, 403 settles without a round, and 503 asks for a
// retry.
func TestRuntimeManagerDispatchesReconcileTriggers(t *testing.T) {
	pki := newRuntimePKI(t)
	var (
		mu       sync.Mutex
		triggers []controllerTrigger
		status   = http.StatusNoContent
	)
	record := func(trigger controllerTrigger) {
		mu.Lock()
		defer mu.Unlock()
		triggers = append(triggers, trigger)
	}
	server := startRuntimeServer(t, pki, http.StatusNoContent, func() int {
		mu.Lock()
		defer mu.Unlock()
		return status
	}, record)
	kube := runtimeKube(t, pki, server.URL, []ControllerRegistration{runtimeRegistration(server.URL, pki)})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	contribution := extension.Controller{
		ID:       "widget",
		Manages:  []extension.GroupKind{{Group: runtimeWidgetGroup, Kind: "Widget"}},
		Observes: []extension.GroupKind{{Kind: "ConfigMap"}},
		Runtime:  &extension.ControllerRuntime{Image: runtimeImage},
	}
	if condition := manager.ControllerReady(context.Background(), runtimeComponent()); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %+v", condition)
	}
	reconciler, ok := manager.Dispatch("demo.widgets", contribution)
	if !ok {
		t.Fatal("a ready registered backend did not dispatch")
	}

	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Widget", Namespace: "team", Name: "one"}); err != nil {
		t.Fatalf("204 round: %v", err)
	}
	mu.Lock()
	first := triggers[len(triggers)-1]
	mu.Unlock()
	if first.Group != runtimeWidgetGroup || first.Resource != "widgets" || first.Namespace != "team" || first.Name != "one" {
		t.Fatalf("payload = %+v", first)
	}

	// Core group and cluster scope are the empty string.
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "ConfigMap", Name: "settings"}); err != nil {
		t.Fatalf("cluster-scoped round: %v", err)
	}
	mu.Lock()
	last := triggers[len(triggers)-1]
	mu.Unlock()
	if last.Group != "" || last.Resource != "configmaps" || last.Namespace != "" || last.Name != "settings" {
		t.Fatalf("cluster-scoped payload = %+v", last)
	}

	mu.Lock()
	status = http.StatusForbidden
	mu.Unlock()
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Widget", Namespace: "team", Name: "out-of-scope"}); err != nil {
		t.Fatalf("403 round = %v, want a settled round", err)
	}

	mu.Lock()
	status = http.StatusServiceUnavailable
	mu.Unlock()
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: "Widget", Namespace: "team", Name: "busy"}); err == nil {
		t.Fatal("503 round returned no retry error")
	}
}

// TestRuntimeManagerDoesNotDispatchWithoutRegistration pins that a declared
// controller with no ready backend is left to ControllerSet.Declare.
func TestRuntimeManagerDoesNotDispatchWithoutRegistration(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	if _, ok := manager.Dispatch("demo.widgets", runtimeComponent().Contributions.Controllers[0]); ok {
		t.Fatal("a controller with no ready backend was dispatched")
	}
}

// TestNotReadyControllerLeavesManagedObjectsUnknown pins KOSD-C-110's
// projection: the existing Declare path, not a second projection, turns only
// the managed objects Unknown.
func TestNotReadyControllerLeavesManagedObjectsUnknown(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	loops := &kernelLoops{
		config: loopConfig{
			Controllers:      extension.NewControllerSet(1),
			ControllerSource: manager.Dispatch,
			Projection:       NewProjection(),
			Logger:           slog.New(slog.DiscardHandler),
		},
		hosted: map[string]string{},
		seen:   map[string]map[string]struct{}{},
	}
	loops.syncControllers([]extension.ComponentResult{runtimeComponent()})
	projected := loops.config.Controllers.ProjectedStatus(runtimeWidgetGroup, "Widget", v1beta1.ObjectStatus{
		Health:     v1beta1.Health{State: v1beta1.HealthStateHealthy},
		Conditions: []metav1.Condition{state.Applied(1, "healthy")},
	})
	if projected.Health.State != v1beta1.HealthStateUnknown {
		t.Fatalf("managed object health = %s, want Unknown", projected.Health.State)
	}
	if condition, found := state.Find(projected.Conditions, api.ConditionReconciled); !found || condition.Status != metav1.ConditionUnknown {
		t.Fatalf("managed object Reconciled = %+v (found %v), want Unknown", condition, found)
	}
}

// TestRuntimeManagerRequiresPermissionEvidence pins KOSD-C-110's permission
// condition: a backend that answers 204 is still not ready when the
// installation has not confirmed its effective permissions cover the declared
// scope.
func TestRuntimeManagerRequiresPermissionEvidence(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	registration := runtimeRegistration(server.URL, pki)
	registration.PermissionsVerified = false
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{registration}), nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("condition = %+v, want False/ControllerUnavailable", condition)
	}
}

// TestRuntimeManagerDoesNotDispatchWithoutPermissionEvidence pins the
// dispatch side of KOSD-C-110: a reachable backend whose registration lacks
// the installation's permission confirmation gets no trigger, and the
// declaration path keeps its managed objects Unknown instead of projecting the
// stored status.
func TestRuntimeManagerDoesNotDispatchWithoutPermissionEvidence(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	registration := runtimeRegistration(server.URL, pki)
	registration.PermissionsVerified = false
	manager := runtimeManager(runtimeKube(t, pki, server.URL, []ControllerRegistration{registration}), nil, false, nil)
	manager.Refresh(context.Background())
	if _, ok := manager.Dispatch("demo.widgets", runtimeComponent().Contributions.Controllers[0]); ok {
		t.Fatal("a backend without permission evidence was dispatched")
	}

	loops := &kernelLoops{
		config: loopConfig{
			Controllers:      extension.NewControllerSet(1),
			ControllerSource: manager.Dispatch,
			Projection:       NewProjection(),
			Logger:           slog.New(slog.DiscardHandler),
		},
		hosted: map[string]string{},
		seen:   map[string]map[string]struct{}{},
	}
	loops.syncControllers([]extension.ComponentResult{runtimeComponent()})
	if loops.config.Controllers.Implemented(runtimeWidgetGroup, "Widget") {
		t.Fatal("a backend without permission evidence was registered")
	}
	projected := loops.config.Controllers.ProjectedStatus(runtimeWidgetGroup, "Widget", v1beta1.ObjectStatus{
		Health:     v1beta1.Health{State: v1beta1.HealthStateHealthy},
		Conditions: []metav1.Condition{state.Applied(1, "healthy")},
	})
	if projected.Health.State != v1beta1.HealthStateUnknown {
		t.Fatalf("managed object health = %s, want Unknown", projected.Health.State)
	}
	if condition, found := state.Find(projected.Conditions, api.ConditionReconciled); !found || condition.Status != metav1.ConditionUnknown {
		t.Fatalf("managed object Reconciled = %+v (found %v), want Unknown", condition, found)
	}
}

// TestRuntimeManagerReportsStoppingStates pins KOSD-C-111: a stopping component
// reports Stopping while a round is in flight, Stopped only with confirmed stop
// and revocation evidence, and Unknown/ControllerStopUnconfirmed otherwise. A
// disabled component is stopped.
func TestRuntimeManagerReportsStoppingStates(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	component := runtimeComponent()

	component.Phase = extension.PhaseDisabled
	if condition := manager.ControllerReady(context.Background(), component); condition == nil ||
		condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerStopped {
		t.Fatalf("disabled component condition = %+v, want False/ControllerStopped", condition)
	}

	component.Phase = extension.PhaseTerminating
	running := 1
	manager.inFlight = func(string) int { return running }
	if condition := manager.ControllerReady(context.Background(), component); condition == nil ||
		condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerStopping {
		t.Fatalf("in-flight component condition = %+v, want False/ControllerStopping", condition)
	}

	running = 0
	manager.stopConfirmed = nil
	if condition := manager.ControllerReady(context.Background(), component); condition == nil ||
		condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerStopUnconfirmed {
		t.Fatalf("unconfirmed component condition = %+v, want Unknown/ControllerStopUnconfirmed", condition)
	}

	manager.stopConfirmed = func(identifier, controller string) (bool, error) { return true, nil }
	if condition := manager.ControllerReady(context.Background(), component); condition == nil ||
		condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerStopped {
		t.Fatalf("confirmed component condition = %+v, want False/ControllerStopped", condition)
	}

	manager.stopConfirmed = func(identifier, controller string) (bool, error) { return false, nil }
	if condition := manager.ControllerReady(context.Background(), component); condition == nil ||
		condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerStopUnconfirmed {
		t.Fatalf("revoked-evidence missing condition = %+v, want Unknown/ControllerStopUnconfirmed", condition)
	}
}

// TestStartCredentialEntryDeliversItsFailure pins KOSD-C-112 through the
// production seam: a configured entry whose serving material is unusable sends
// its failure to the channel Serve reads, so the process cannot keep reporting
// itself available. The case sets Options.CredentialAddress and reads the
// channel startCredentialEntry returns; dropping the send leaves it empty.
func TestStartCredentialEntryDeliversItsFailure(t *testing.T) {
	directory := t.TempDir()
	options := Options{
		CredentialAddress:      "127.0.0.1:0",
		CredentialCertFile:     filepath.Join(directory, "absent.crt"),
		CredentialKeyFile:      filepath.Join(directory, "absent.key"),
		CredentialClientCAFile: filepath.Join(directory, "absent-ca.crt"),
	}
	failure := startCredentialEntry(context.Background(), options, http.NotFoundHandler(), slog.New(slog.DiscardHandler))
	if failure == nil {
		t.Fatal("a configured entry returned no failure channel")
	}
	select {
	case err := <-failure:
		if err == nil {
			t.Fatal("the entry reported an empty failure")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the entry's failure never reached the channel Serve reads")
	}

	// No configured address means no entry, so its absence is not a failure.
	if startCredentialEntry(context.Background(), Options{}, http.NotFoundHandler(), slog.New(slog.DiscardHandler)) != nil {
		t.Fatal("an unconfigured entry reported a failure channel")
	}
}

// TestProcessFailsWhenTheCredentialEntryCannotServe pins KOSD-C-112: the
// failure the entry reports is what Serve turns into a process failure, and the
// API stops answering.
func TestProcessFailsWhenTheCredentialEntryCannotServe(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	failure := make(chan error, 1)
	failure <- errors.New("the serving certificate is unreadable")
	process := &Process{
		Server:            &http.Server{Handler: http.NotFoundHandler()},
		credentialFailure: failure,
	}
	go func() {
		_ = process.Server.Serve(listener)
	}()
	err = process.Serve()
	if err == nil || !strings.Contains(err.Error(), "channel credential entry") {
		t.Fatalf("serve error = %v, want the credential entry failure", err)
	}
}

// startRuntimeHeaderServer is a private HTTPS backend that records the
// dispatch-boundary header on each reconcile trigger.
func startRuntimeHeaderServer(t *testing.T, pki runtimePKI, headers chan<- string) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			w.WriteHeader(http.StatusNoContent)
		case "/reconcile":
			headers <- r.Header.Get(DispatchSinceHeader)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.server},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.pool,
		MinVersion:   tls.VersionTLS12,
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

// updateRuntimeRegistrations replaces the registration document of one fake
// installation seam.
func updateRuntimeRegistrations(t *testing.T, kube *k8sfake.Clientset, registrations []ControllerRegistration) {
	t.Helper()
	raw, err := json.Marshal(registrations)
	if err != nil {
		t.Fatalf("encode registrations: %v", err)
	}
	configMap, err := kube.CoreV1().ConfigMaps(api.SystemNamespace).Get(context.Background(), ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the registration document: %v", err)
	}
	configMap.Data[ControllerRuntimeConfigKey] = string(raw)
	if _, err := kube.CoreV1().ConfigMaps(api.SystemNamespace).Update(context.Background(), configMap, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update the registration document: %v", err)
	}
}

// TestRuntimeManagerDispatchSinceChangesOnlyAfterADispatchGap pins the
// boundary the backend consumes: it is stable while the kernel dispatches,
// disappears when the kernel stops (here because permissions are not
// verified), and starts a new instant when dispatch resumes (KOSD-C-110,
// KOSD-C-111).
func TestRuntimeManagerDispatchSinceChangesOnlyAfterADispatchGap(t *testing.T) {
	ctx := context.Background()
	pki := newRuntimePKI(t)
	headers := make(chan string, 8)
	server := startRuntimeHeaderServer(t, pki, headers)
	now := time.Now().UTC().Truncate(time.Second)
	registration := runtimeRegistration(server.URL, pki)
	registration.ObservedAt = now.Format(time.RFC3339)
	kube := runtimeKube(t, pki, server.URL, []ControllerRegistration{registration})
	manager := runtimeManager(kube, nil, false, func() time.Time { return now })
	manager.Refresh(ctx)
	component := runtimeComponent()
	controller := component.Contributions.Controllers[0]
	request := reconcile.Request{Kind: "Widget", Namespace: "apps", Name: "one"}
	dispatch := func() string {
		t.Helper()
		reconciler, ok := manager.Dispatch("demo.widgets", controller)
		if !ok {
			t.Fatal("the kernel did not dispatch a ready, permission-verified backend")
		}
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("send the trigger: %v", err)
		}
		select {
		case header := <-headers:
			return header
		case <-time.After(time.Second):
			t.Fatal("the backend received no trigger")
			return ""
		}
	}

	first := dispatch()
	now = now.Add(30 * time.Second)
	manager.Refresh(ctx)
	if second := dispatch(); second != first {
		t.Fatalf("the dispatch boundary moved while dispatching: %q -> %q", first, second)
	}

	registration.PermissionsVerified = false
	updateRuntimeRegistrations(t, kube, []ControllerRegistration{registration})
	now = now.Add(30 * time.Second)
	manager.Refresh(ctx)
	if _, ok := manager.Dispatch("demo.widgets", controller); ok {
		t.Fatal("a backend without permission evidence was dispatched")
	}

	registration.PermissionsVerified = true
	updateRuntimeRegistrations(t, kube, []ControllerRegistration{registration})
	now = now.Add(30 * time.Second)
	manager.Refresh(ctx)
	resumed := dispatch()
	if resumed == first {
		t.Fatalf("the dispatch boundary did not move after the gap: %q", resumed)
	}
	firstAt, err := time.Parse(time.RFC3339Nano, first)
	if err != nil {
		t.Fatalf("parse the first boundary: %v", err)
	}
	resumedAt, err := time.Parse(time.RFC3339Nano, resumed)
	if err != nil {
		t.Fatalf("parse the resumed boundary: %v", err)
	}
	if !resumedAt.After(firstAt) {
		t.Fatalf("the resumed boundary %s is not after the first %s", resumedAt, firstAt)
	}
}

// TestKernelLoopsWithdrawal__recovered_reconciler_reports_a_new_dispatch_boundary
// drives the production install pass and controller set: the same registration
// and listener survive an actual Withdraw and recovery, and only the reconciler
// registered after recovery emits the next trigger. The assertion is on the
// header that reconciler sends, so removing the production withdrawal cleanup
// makes the old boundary observable (KOSD-C-110, KOSD-C-111).
func TestKernelLoopsWithdrawal__recovered_reconciler_reports_a_new_dispatch_boundary(t *testing.T) {
	ctx := context.Background()
	pki := newRuntimePKI(t)
	headers := make(chan string, 8)
	server := startRuntimeHeaderServer(t, pki, headers)
	now := time.Now().UTC().Truncate(time.Second)
	registration := runtimeRegistration(server.URL, pki)
	registration.ObservedAt = now.Format(time.RFC3339)
	kube := runtimeKube(t, pki, server.URL, []ControllerRegistration{registration})
	manager := runtimeManager(kube, nil, false, func() time.Time { return now })
	manager.Refresh(ctx)
	component := runtimeComponent()
	controllers := extension.NewControllerSet(1)
	wireControllerRuntime(controllers, manager)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go controllers.Run(runCtx)
	loops := &kernelLoops{
		config: loopConfig{
			Controllers:      controllers,
			ControllerSource: manager.Dispatch,
			Logger:           slog.New(slog.DiscardHandler),
		},
		hosted: map[string]string{},
	}
	active := extension.ComponentResult{
		Name:          component.Name,
		Identifier:    component.Identifier,
		Phase:         extension.PhaseReady,
		Contributions: component.Contributions,
	}
	loops.syncControllers([]extension.ComponentResult{active})
	controllers.SyncManagedClass(runtimeWidgetGroup, "Widget", []extension.ObjectSnapshot{{
		Namespace: "apps", Name: "one",
	}})
	first := waitRuntimeHeader(t, headers)

	// The actual install pass withdraws the implementation; no request is
	// sent directly to the manager and no placeholder reconciler is used.
	terminating := active
	terminating.Phase = extension.PhaseTerminating
	loops.syncControllers([]extension.ComponentResult{terminating})
	now = now.Add(30 * time.Second)
	loops.syncControllers([]extension.ComponentResult{active})
	controllers.SyncManagedClass(runtimeWidgetGroup, "Widget", []extension.ObjectSnapshot{{
		Namespace: "apps", Name: "one",
	}})
	recovered := waitRuntimeHeader(t, headers)
	if recovered == first {
		t.Fatalf("the recovered reconciler reused the old dispatch boundary: %q", recovered)
	}

	// Unregister is the second actual withdrawal path: the install pass no
	// longer lists the component, then lists it again.
	loops.syncControllers(nil)
	now = now.Add(30 * time.Second)
	loops.syncControllers([]extension.ComponentResult{active})
	controllers.SyncManagedClass(runtimeWidgetGroup, "Widget", []extension.ObjectSnapshot{{
		Namespace: "apps", Name: "one",
	}})
	unregistered := waitRuntimeHeader(t, headers)
	if unregistered == recovered {
		t.Fatalf("the reconciler after Unregister reused the old dispatch boundary: %q", unregistered)
	}
}

// waitRuntimeHeader waits for one trigger header from the test backend.
func waitRuntimeHeader(t *testing.T, headers <-chan string) string {
	t.Helper()
	select {
	case header := <-headers:
		return header
	case <-time.After(2 * time.Second):
		t.Fatal("the backend received no trigger from the registered reconciler")
		return ""
	}
}
