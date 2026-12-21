package kernel

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
)

// failingDefinitions reports that the object classes cannot be verified.
type failingDefinitions struct{ err error }

// Unserved implements extension.ObjectDefinitions.
func (d failingDefinitions) Unserved(context.Context, []extension.ObjectClass) (map[extension.GroupKind]string, error) {
	return nil, d.err
}

// TestRuntimeReadinessRank__OrdersAFundamentalFailureFirst pins KOSD-C-110's
// summary rule: a component with several controllers reports the most
// fundamental failure, so a missing runtime outranks an unreachable backend.
func TestRuntimeReadinessRank__OrdersAFundamentalFailureFirst(t *testing.T) {
	ranks := map[string]struct {
		verdict runtimeVerdict
		want    int
	}{
		"ready":       {runtimeVerdict{status: metav1.ConditionTrue}, 0},
		"unobserved":  {runtimeVerdict{status: metav1.ConditionUnknown}, 1},
		"starting":    {runtimeVerdict{status: metav1.ConditionFalse, reason: extension.ReasonControllerStarting}, 2},
		"unavailable": {runtimeVerdict{status: metav1.ConditionFalse, reason: extension.ReasonControllerUnavailable}, 3},
		"unsupported": {runtimeVerdict{status: metav1.ConditionFalse, reason: extension.ReasonControllerUnsupported}, 4},
		"no runtime":  {runtimeVerdict{status: metav1.ConditionFalse, reason: extension.ReasonControllerRuntimeMissing}, 5},
	}
	for name, test := range ranks {
		if got := verdictRank(test.verdict); got != test.want {
			t.Errorf("%s rank = %d, want %d", name, got, test.want)
		}
	}
}

// TestControllerURL__RefusesAnEndpointThatIsNotHTTPS pins KOSD-C-109: a
// backend address is a private HTTPS base URL, so a plaintext or hostless value
// is refused instead of being probed.
func TestControllerURL__RefusesAnEndpointThatIsNotHTTPS(t *testing.T) {
	for _, endpoint := range []string{"http://backend.test", "backend.test", "", "https://"} {
		if address, err := controllerURL(endpoint, "/readyz"); err == nil || address != "" {
			t.Errorf("controllerURL(%q) = %q, %v; want a refusal", endpoint, address, err)
		}
	}
	address, err := controllerURL("https://backend.test/base/", "/readyz")
	if err != nil || address != "https://backend.test/base/readyz" {
		t.Fatalf("controllerURL = %q, %v; want the joined path", address, err)
	}
}

// TestDecodeCABundle__AcceptsPEMAndBase64AndRefusesGarbage pins KOSD-C-109's
// bundle forms: an empty bundle leaves the system roots, PEM passes through,
// the ConfigMap's base64 form decodes, and undecodable text is an error.
func TestDecodeCABundle__AcceptsPEMAndBase64AndRefusesGarbage(t *testing.T) {
	if bundle, err := decodeCABundle("  "); err != nil || bundle != nil {
		t.Fatalf("empty bundle = %q, %v; want none", bundle, err)
	}
	pemText := "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
	if bundle, err := decodeCABundle(pemText); err != nil || string(bundle) != pemText {
		t.Fatalf("PEM bundle = %q, %v; want the text itself", bundle, err)
	}
	encoded := base64.StdEncoding.EncodeToString([]byte("decoded"))
	if bundle, err := decodeCABundle(encoded); err != nil || string(bundle) != "decoded" {
		t.Fatalf("base64 bundle = %q, %v; want the decoded bytes", bundle, err)
	}
	if _, err := decodeCABundle("!!!"); err == nil {
		t.Fatal("an undecodable bundle was accepted")
	}
}

// TestRuntimeManager__ANilManagerIsInert pins the nil seam the process relies
// on when it hosts no installation-managed backend: every entry answers inertly
// instead of dereferencing the absent manager.
func TestRuntimeManager__ANilManagerIsInert(t *testing.T) {
	var manager *RuntimeManager
	manager.Run(context.Background())
	manager.Refresh(context.Background())
	if condition := manager.ControllerReady(context.Background(), runtimeComponent()); condition != nil {
		t.Fatalf("nil manager reported %+v", condition)
	}
	if reconciler, ok := manager.Dispatch(runtimeComponent(), runtimeComponent().Contributions.Controllers[0]); ok || reconciler != nil {
		t.Fatalf("nil manager dispatched %v, %t", reconciler, ok)
	}
}

// TestRuntimeManagerRefresh__ReportsAnUndecodableRegistration pins KOSD-C-110:
// a registration document the kernel cannot decode is reported as unverifiable
// rather than clearing the previous backend set.
func TestRuntimeManagerRefresh__ReportsAnUndecodableRegistration(t *testing.T) {
	kube := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: api.SystemNamespace},
		Data:       map[string]string{ControllerRuntimeConfigKey: "{"},
	})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	if manager.registrationErr == nil {
		t.Fatal("an undecodable registration was accepted")
	}

	empty := runtimeManager(k8sfake.NewSimpleClientset(), nil, false, nil)
	empty.Refresh(context.Background())
	if empty.registrationErr != nil || empty.registrations != nil {
		t.Fatalf("absent registration = %+v (%v), want no registration and no error", empty.registrations, empty.registrationErr)
	}
}

// TestRuntimeManagerControllerReady__LeavesAControllerlessComponentUnobserved
// pins KOSD-C-110: a component that declares no controller has no readiness to
// report, so it carries no condition of its own.
func TestRuntimeManagerControllerReady__LeavesAControllerlessComponentUnobserved(t *testing.T) {
	result := runtimeComponent()
	result.Contributions.Controllers = nil
	if condition := runtimeManager(nil, nil, false, nil).ControllerReady(context.Background(), result); condition != nil {
		t.Fatalf("controllerless component carried %+v", condition)
	}
}

// TestRuntimeManagerControllerReady__ReportsAnUnverifiableDefinitionSource pins
// KOSD-C-110's unknown verdict: when the kernel cannot verify that a managed
// class is served, the controller is unobserved rather than unavailable.
func TestRuntimeManagerControllerReady__ReportsAnUnverifiableDefinitionSource(t *testing.T) {
	manager := runtimeManager(nil, failingDefinitions{err: errors.New("the API server is unreachable")}, false, nil)
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionUnknown ||
		condition.Reason != extension.ReasonControllerUnobserved {
		t.Fatalf("condition = %+v, want the unobserved verdict", condition)
	}
}

// TestRuntimeManagerDispatch__RefusesAnIncompleteBackend pins KOSD-C-110 and
// KOSD-C-107: a declared backend without a runtime, without a verified
// permission statement, or without a client certificate serves no trigger.
func TestRuntimeManagerDispatch__RefusesAnIncompleteBackend(t *testing.T) {
	contribution := runtimeComponent().Contributions.Controllers[0]

	withoutRuntime := contribution
	withoutRuntime.Runtime = nil
	manager := runtimeManager(k8sfake.NewSimpleClientset(), nil, false, time.Now)
	if reconciler, ok := manager.Dispatch(runtimeComponent(), withoutRuntime); ok || reconciler != nil {
		t.Fatal("a controller without a runtime declaration was dispatched")
	}

	now := time.Now()
	manager = runtimeManager(k8sfake.NewSimpleClientset(), nil, false, func() time.Time { return now })
	manager.registrations = []ControllerRegistration{{
		Identifier: "demo.widgets", Controller: "widget", Endpoint: "https://backend.test",
		PermissionsVerified: false, ObservedAt: now.UTC().Format(time.RFC3339),
	}}
	manager.registrationsAt = now
	manager.evidence = map[string]controllerEvidence{
		controllerEvidenceKey("demo.widgets", "widget"): {
			observed: now, endpoint: "https://backend.test", status: metav1.ConditionTrue,
		},
	}
	if reconciler, ok := manager.Dispatch(runtimeComponent(), contribution); ok || reconciler != nil {
		t.Fatal("a backend without a verified permission statement was dispatched")
	}

	manager.registrations[0].PermissionsVerified = true
	if reconciler, ok := manager.Dispatch(runtimeComponent(), contribution); ok || reconciler != nil {
		t.Fatal("a backend without a client certificate was dispatched")
	}

	manager.registrations[0].CABundle = "!!!"
	if reconciler, ok := manager.Dispatch(runtimeComponent(), contribution); ok || reconciler != nil {
		t.Fatal("a backend with an undecodable CA bundle was dispatched")
	}

	manager.registrations[0].CABundle = ""
	manager.httpClient = &http.Client{}
	observed := contribution
	observed.Observes = []extension.GroupKind{{Group: "", Kind: "ConfigMap"}}
	reconciler, ok := manager.Dispatch(runtimeComponent(), observed)
	if !ok || reconciler == nil {
		t.Fatal("a verified backend was not dispatched")
	}
	remote, isRemote := reconciler.(remoteReconciler)
	widgetTarget := remote.targets[schema.GroupKind{Group: runtimeWidgetGroup, Kind: "Widget"}]
	configMapTarget := remote.targets[schema.GroupKind{Kind: "ConfigMap"}]
	if !isRemote || widgetTarget.resource != "widgets" || configMapTarget.resource != "configmaps" {
		t.Fatalf("reconciler = %#v, want the declared and observed targets", reconciler)
	}
}

// TestRemoteReconciler__ReportsUndeclaredTargetsAndUnreachableBackends pins
// KOSD-C-109's trigger contract: a kind outside the declared scope, an endpoint
// that is not HTTPS and a backend that cannot be reached are errors for the
// loop, while a refusal answers without a round and a 503 asks for a retry.
func TestRemoteReconciler__ReportsUndeclaredTargetsAndUnreachableBackends(t *testing.T) {
	request := reconcile.Request{Group: runtimeWidgetGroup, Kind: "Widget", Namespace: "default", Name: "one"}
	targets := map[schema.GroupKind]controllerTarget{
		{Group: runtimeWidgetGroup, Kind: "Widget"}: {group: runtimeWidgetGroup, resource: "widgets"},
	}

	undeclared := remoteReconciler{client: http.DefaultClient, endpoint: "https://backend.test", targets: targets}
	if _, err := undeclared.Reconcile(context.Background(), reconcile.Request{Group: runtimeWidgetGroup, Kind: "Volume"}); err == nil {
		t.Fatal("an undeclared kind was dispatched")
	}

	unusable := remoteReconciler{client: http.DefaultClient, endpoint: "http://backend.test", targets: targets}
	if _, err := unusable.Reconcile(context.Background(), request); err == nil {
		t.Fatal("an endpoint that is not HTTPS was dispatched")
	}

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closed.Close()
	unreachable := remoteReconciler{client: closed.Client(), endpoint: closed.URL, targets: targets}
	if _, err := unreachable.Reconcile(context.Background(), request); err == nil {
		t.Fatal("an unreachable backend was accepted")
	}

	for _, status := range []int{http.StatusForbidden, http.StatusServiceUnavailable, http.StatusInternalServerError} {
		status := status
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)
		reconciler := remoteReconciler{client: server.Client(), endpoint: server.URL, targets: targets}
		_, err := reconciler.Reconcile(context.Background(), request)
		switch status {
		case http.StatusForbidden:
			if err != nil {
				t.Fatalf("a refusal answered with %v, want no round and no error", err)
			}
		case http.StatusServiceUnavailable:
			if err == nil {
				t.Fatal("a 503 answer did not ask the loop for a retry")
			}
		default:
			if err == nil {
				t.Fatal("an unexpected answer was read as a completed round")
			}
		}
	}
}

// TestRuntimeManagerProbe__ReportsEachTransportFailure pins KOSD-C-110's probe
// outcomes: an unusable CA bundle, an endpoint that is not HTTPS and a refused
// connection each name why the backend could not be verified.
func TestRuntimeManagerProbe__ReportsEachTransportFailure(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	if verdict := manager.probe(context.Background(), ControllerRegistration{CABundle: "!!!"}, tlsCertificate()); verdict.status == metav1.ConditionTrue {
		t.Fatal("an undecodable CA bundle produced a ready verdict")
	}
	if verdict := manager.probe(context.Background(), ControllerRegistration{Endpoint: "http://backend.test"}, tlsCertificate()); verdict.reason != extension.ReasonControllerUnobserved {
		t.Fatalf("a plaintext endpoint = %+v, want unobserved", verdict)
	}
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closed.Close()
	closedTLS := "https://" + strings.TrimPrefix(closed.URL, "http://")
	if verdict := manager.probe(context.Background(),
		ControllerRegistration{Endpoint: closedTLS}, tlsCertificate()); verdict.reason != extension.ReasonControllerUnavailable {
		t.Fatalf("an unreachable backend = %+v, want unavailable", verdict)
	}
}

// tlsCertificate is the kernel client certificate stand-in the probe tests use.
func tlsCertificate() tls.Certificate { return tls.Certificate{} }

// TestRuntimeManagerClientCertificate__ReportsEachMissingMaterial pins
// KOSD-C-110's client identity: an installation that has not rendered the
// Secret, one missing a key, and one carrying an unusable pair are all errors.
func TestRuntimeManagerClientCertificate__ReportsEachMissingMaterial(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	manager.httpClient = &http.Client{}
	if certificate, err := manager.clientCertificate(context.Background()); err != nil || certificate != nil {
		t.Fatalf("configured client = %v, %v; want no certificate read", certificate, err)
	}

	cases := map[string]*k8sfake.Clientset{
		"absent": k8sfake.NewSimpleClientset(),
		"missing key": k8sfake.NewSimpleClientset(&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: api.SystemNamespace},
			Data:       map[string][]byte{"tls.crt": []byte("cert")},
		}),
		"unusable pair": k8sfake.NewSimpleClientset(&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: api.SystemNamespace},
			Data:       map[string][]byte{"tls.crt": []byte("cert"), "tls.key": []byte("key")},
		}),
	}
	for name, kube := range cases {
		t.Run(name, func(t *testing.T) {
			manager := runtimeManager(kube, nil, false, nil)
			if _, err := manager.clientCertificate(context.Background()); err == nil {
				t.Fatal("a backend client certificate was built from unusable material")
			}
		})
	}
}

// TestRuntimeManagerClientFor__RefusesANonPEMBundle pins KOSD-C-109's trust
// material: a CA bundle that decodes but carries no certificate is refused
// instead of trusting nothing, and a configured client is used as given.
func TestRuntimeManagerClientFor__RefusesANonPEMBundle(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	configured := &http.Client{}
	manager.httpClient = configured
	if client, err := manager.clientFor(ControllerRegistration{}, tlsCertificate()); err != nil || client != configured {
		t.Fatalf("clientFor = %v, %v; want the configured client", client, err)
	}
	manager.httpClient = nil
	if _, err := manager.clientFor(ControllerRegistration{
		CABundle: base64.StdEncoding.EncodeToString([]byte("not a certificate")),
	}, tlsCertificate()); err == nil {
		t.Fatal("a CA bundle with no certificate was trusted")
	}
}

// TestRuntimeManagerRememberClasses__KeepsTheDeclaredClasses pins KOSD-C-109's
// dispatch payload: the declared object classes are remembered so a trigger can
// name their served resource, and a declaration with no classes adds none.
func TestRuntimeManagerRememberClasses__KeepsTheDeclaredClasses(t *testing.T) {
	manager := &RuntimeManager{}
	manager.rememberClasses(nil)
	if manager.classes != nil {
		t.Fatal("an empty declaration created a class map")
	}
	class := extension.ObjectClass{Group: runtimeWidgetGroup, Kind: "Widget", Resource: "widgets"}
	manager.rememberClasses([]extension.ObjectClass{class})
	if stored, known := manager.classes[schema.GroupKind{Group: runtimeWidgetGroup, Kind: "Widget"}]; !known || stored.Resource != "widgets" {
		t.Fatalf("classes = %+v, want the declared class", manager.classes)
	}
}

// TestRuntimeManagerUnservedClasses__ReportsUndeclaredManagedClasses pins
// KOSD-C-110: a controller that manages a class its own extension does not
// declare stays starting, and a kernel that has no definition source verifies
// nothing.
func TestRuntimeManagerUnservedClasses__ReportsUndeclaredManagedClasses(t *testing.T) {
	manager := runtimeManager(nil, nil, false, nil)
	if problems, err := manager.unservedClasses(context.Background(), nil, nil); err != nil || problems != nil {
		t.Fatalf("no definition source = %+v, %v; want nothing to verify", problems, err)
	}

	controllers := runtimeComponent().Contributions.Controllers
	manager.definitions = unservedDefinitions{}
	problems, err := manager.unservedClasses(context.Background(), nil, controllers)
	if err != nil {
		t.Fatalf("unserved classes: %v", err)
	}
	message, reported := problems[extension.GroupKind{Group: runtimeWidgetGroup, Kind: "Widget"}]
	if !reported || message == "" {
		t.Fatalf("problems = %+v, want the undeclared class reported", problems)
	}

	manager.definitions = failingDefinitions{err: errors.New("the API server is unreachable")}
	classes := runtimeComponent().Contributions.ObjectClasses
	if _, err := manager.unservedClasses(context.Background(), classes, controllers); err == nil {
		t.Fatal("an unverifiable definition source was reported as served")
	}
}

// TestRuntimeLogger__FallsBackToDiscard pins that a manager and a remote
// reconciler without a configured log still record without a logger.
func TestRuntimeLogger__FallsBackToDiscard(t *testing.T) {
	if NewRuntimeManager(RuntimeManagerOptions{}).logger() == nil {
		t.Fatal("the manager resolved no logger")
	}
	if (remoteReconciler{}).logger() == nil {
		t.Fatal("the reconciler resolved no logger")
	}
}

// TestRuntimeManagerProbeVerdict__TreatsMissingAndAgedEvidenceAsUnverified pins
// KOSD-C-110's evidence rules: a registered backend with no probe evidence is
// starting, and evidence older than the window is unobserved.
func TestRuntimeManagerProbeVerdict__TreatsMissingAndAgedEvidenceAsUnverified(t *testing.T) {
	now := time.Now()
	manager := runtimeManager(nil, nil, false, func() time.Time { return now })
	manager.registrations = []ControllerRegistration{{
		Identifier: "demo.widgets", Controller: "widget", Endpoint: "https://backend.test",
		ObservedAt: now.UTC().Format(time.RFC3339),
	}}
	manager.registrationsAt = now
	verdict, registration, found := manager.probeVerdict("demo.widgets", "widget")
	if !found || verdict.reason != extension.ReasonControllerStarting {
		t.Fatalf("missing evidence = %+v (%t), want starting", verdict, found)
	}
	if registration.Endpoint != "https://backend.test" {
		t.Fatalf("registration = %+v, want the matched entry", registration)
	}

	manager.evidence = map[string]controllerEvidence{
		controllerEvidenceKey("demo.widgets", "widget"): {
			observed: now.Add(-2 * controllerEvidenceTTL), endpoint: "https://backend.test",
			status: metav1.ConditionTrue,
		},
	}
	verdict, _, found = manager.probeVerdict("demo.widgets", "widget")
	if !found || verdict.status != metav1.ConditionUnknown || verdict.reason != extension.ReasonControllerUnobserved {
		t.Fatalf("aged evidence = %+v (%t), want unobserved", verdict, found)
	}
	if !strings.Contains(verdict.message, "未核实") {
		t.Fatalf("message = %q, want the expiry reason", verdict.message)
	}
}

// TestControllerReady__DistinguishesPermissionProblemsFromUnverifiableEvidence
// pins KOSD-C-110 and KOSD-C-116: a confirmed authorization gap reports False
// with the diagnostic, while an unanswered SubjectAccessReview reports Unknown
// because the evidence is missing rather than proven absent (KOSD-TC-209).
func TestControllerReady__DistinguishesPermissionProblemsFromUnverifiableEvidence(t *testing.T) {
	now := time.Now()
	manager := runtimeManager(k8sfake.NewSimpleClientset(), nil, false, func() time.Time { return now })
	manager.registrations = []ControllerRegistration{{
		Identifier: "demo.widgets", Controller: "widget", Endpoint: "https://backend.test",
		PermissionsVerified: false, PermissionsProblem: "shared class gadgets lacks delete in team-a",
		ObservedAt: now.UTC().Format(time.RFC3339),
	}}
	manager.registrationsAt = now
	manager.evidence = map[string]controllerEvidence{
		controllerEvidenceKey("demo.widgets", "widget"): {
			observed: now, endpoint: "https://backend.test", status: metav1.ConditionTrue,
		},
	}
	condition := manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("condition = %+v, want False/%s", condition, extension.ReasonControllerUnavailable)
	}
	if !strings.Contains(condition.Message, "shared class gadgets lacks delete in team-a") {
		t.Fatalf("condition message = %q, want the permission diagnostic", condition.Message)
	}

	manager.registrations[0].PermissionsProblem = ""
	manager.registrations[0].PermissionsUnverifiable = true
	condition = manager.ControllerReady(context.Background(), runtimeComponent())
	if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerUnobserved {
		t.Fatalf("condition = %+v, want Unknown/%s", condition, extension.ReasonControllerUnobserved)
	}
}
