package endpoint

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
)

// KOSD-TC-232
// TestBackendSignatureReportsMissingServiceAndPort states the two C-129
// reference failures: a Service that exists only in another namespace yields
// BackendServiceMissing, and a same-namespace Service without the named http
// port yields BackendPortMissing. In both cases the Ingress stays, the endpoint
// keeps its allocation key, and the Service is never written.
func TestBackendSignatureReportsMissingServiceAndPort(t *testing.T) {
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
	})
	foreign := serviceFixture("other", "web", "http")
	writer, fake := endpointWriter(site, applicationFixture("web", "uid-web", false), foreign)
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored := storedEndpoint(t, fake, "site")
	condition := requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionFalse)
	if condition.Reason != ReasonBackendServiceMissing {
		t.Fatalf("reason = %q, want %q", condition.Reason, ReasonBackendServiceMissing)
	}
	if health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state"); health != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %q, want Unavailable", health)
	}
	if ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "site"); ingress == nil {
		t.Fatal("a missing Service withdrew the existing Ingress instead of only reporting the state")
	}
	if entry, ok := reconciler.Ledger().Entry(entry("site", v1beta1.EndpointSpec{}).Ref); !ok || entry.Invalid != nil {
		t.Fatalf("a missing Service released the allocation key: %+v", entry)
	}
	for _, action := range fake.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" && action.GetResource().Resource == "services" {
			t.Fatalf("the endpoint reconciler wrote a Service: %+v", action)
		}
	}

	// A same-namespace Service without the named http port is the port failure.
	plain := serviceFixture("default", "web", "web")
	addService(t, fake, plain)
	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored = storedEndpoint(t, fake, "site")
	condition = requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionFalse)
	if condition.Reason != ReasonBackendPortMissing {
		t.Fatalf("reason = %q, want %q", condition.Reason, ReasonBackendPortMissing)
	}
	if health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state"); health != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %q, want Unavailable", health)
	}
}

// KOSD-TC-232
// TestBackendSignatureRecoversAfterTheServiceReturns states the recovery half:
// adding the named http port restores Reconciled=True without rebuilding the
// Endpoint, and an unreadable Service reports Reconciled=Unknown instead of
// treating the target as missing.
func TestBackendSignatureRecoversAfterTheServiceReturns(t *testing.T) {
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
	})
	writer, fake := endpointWriter(site, applicationFixture("web", "uid-web", false), serviceFixture("default", "web", "web"))
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored := storedEndpoint(t, fake, "site")
	requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionFalse)

	addService(t, fake, serviceFixture("default", "web", "http"))
	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored = storedEndpoint(t, fake, "site")
	requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionTrue)
	if health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state"); health != string(v1beta1.HealthStateHealthy) {
		t.Fatalf("health = %q, want Healthy", health)
	}
	if stored.GetUID() != "uid-site" {
		t.Fatalf("endpoint UID changed to %q", stored.GetUID())
	}

	reconciler.Backend = failingBackend{}
	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored = storedEndpoint(t, fake, "site")
	condition := requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionUnknown)
	if condition.Reason != "NotObserved" {
		t.Fatalf("unknown reason = %q", condition.Reason)
	}
	if health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state"); health != string(v1beta1.HealthStateUnknown) {
		t.Fatalf("health = %q, want Unknown", health)
	}
}

// failingBackend makes the Service observation fail while the route writes keep
// using the real cluster client.
type failingBackend struct{}

func (failingBackend) Service(context.Context, string, string) (*unstructured.Unstructured, error) {
	return nil, errors.New("apiserver unavailable")
}

// addService stores or replaces a Service object in the fake cluster.
func addService(t *testing.T, fake *dynamicfake.FakeDynamicClient, service *unstructured.Unstructured) {
	t.Helper()
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "services"}
	if err := fake.Tracker().Create(gvr, service, service.GetNamespace()); err != nil {
		if updateErr := fake.Tracker().Update(gvr, service, service.GetNamespace()); updateErr != nil {
			t.Fatalf("store service: %v; %v", err, updateErr)
		}
	}
}
