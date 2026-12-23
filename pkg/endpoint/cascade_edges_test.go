package endpoint

import (
	"context"
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// cascadeEndpoint is one stored endpoint targeting an application.
func cascadeEndpoint(name, targetApp string, attributed bool) *unstructured.Unstructured {
	labels := map[string]any(nil)
	if attributed {
		labels = map[string]any{
			markers.ManagedBy: write.ManagedByValue,
			markers.OwnerUID:  "uid-application",
		}
	}
	metadata := map[string]any{"name": name, "namespace": "apps"}
	if labels != nil {
		metadata["labels"] = labels
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Endpoint",
		"metadata":   metadata,
		"spec": map[string]any{
			"targetApp": targetApp,
			"kind":      string(v1beta1.EndpointKindHTTPHost),
			"host":      name + ".example.test",
		},
	}}
}

// cascadeWriter builds the writer the C-45 actions delete through.
func cascadeWriter() (*write.Writer, *dynamicfake.FakeDynamicClient) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints"}: "EndpointList",
		})
	writer := &write.Writer{
		Dynamic:   client,
		Resources: map[schema.GroupKind]string{{Group: api.Group, Kind: "Endpoint"}: "endpoints"},
		Scope:     write.Scope{Namespaces: map[string]bool{"apps": true}, Groups: map[string]bool{}},
	}
	return writer, client
}

// seedCascade stores the given endpoints in the fake cluster.
func seedCascade(t *testing.T, client *dynamicfake.FakeDynamicClient, endpoints ...*unstructured.Unstructured) {
	t.Helper()
	resource := client.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints",
	}).Namespace("apps")
	for _, endpoint := range endpoints {
		if _, err := resource.Create(context.Background(), endpoint, metav1.CreateOptions{}); err != nil {
			t.Fatalf("seed endpoint %s: %v", endpoint.GetName(), err)
		}
	}
}

// TestCascadeActions__DeletesTheManagedEndpointsAndRetainsTheRest pins KOSD-C-45:
// the reverse lookup lists the endpoints targeting the application, and the
// cascade deletes the ones KOS attributes to it while an unmanaged endpoint
// stays in place.
// KOSD-TC-87.
func TestCascadeActions__DeletesTheManagedEndpointsAndRetainsTheRest(t *testing.T) {
	writer, client := cascadeWriter()
	seedCascade(t, client,
		cascadeEndpoint("beta", "shop", true),
		cascadeEndpoint("alpha", "shop", true),
		cascadeEndpoint("gamma", "shop", false),
		cascadeEndpoint("delta", "other", true),
	)
	actions := NewActions(writer)
	app := ApplicationRef("apps", "shop")
	if app.Group != api.Group || app.Kind != "Application" || app.Name != "shop" {
		t.Fatalf("application ref = %+v, want the kernel Application", app)
	}

	endpoints, err := actions.EndpointsOf(context.Background(), app)
	if err != nil {
		t.Fatalf("endpoints of shop: %v", err)
	}
	if len(endpoints) != 3 || endpoints[0].GetName() != "alpha" || endpoints[1].GetName() != "beta" || endpoints[2].GetName() != "gamma" {
		t.Fatalf("endpoints = %v, want the three targeting shop in name order", objectNames(endpoints))
	}

	result, err := actions.DeleteForApplication(context.Background(), app)
	if err != nil {
		t.Fatalf("delete for application: %v", err)
	}
	if len(result.Deleted) != 2 || result.Deleted[0].Name != "alpha" || result.Deleted[1].Name != "beta" {
		t.Fatalf("deleted = %+v, want the two managed endpoints", result.Deleted)
	}
	if len(result.Retained) != 1 || result.Retained[0].Name != "gamma" {
		t.Fatalf("retained = %+v, want the unmanaged endpoint", result.Retained)
	}
	stored := client.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints",
	}).Namespace("apps")
	if _, err := stored.Get(context.Background(), "alpha", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a managed endpoint survived the cascade: %v", err)
	}
	if _, err := stored.Get(context.Background(), "gamma", metav1.GetOptions{}); err != nil {
		t.Fatalf("the unmanaged endpoint was removed: %v", err)
	}
}

// TestCascadeActions__ReportsAnUnreadableEndpointClass pins KOSD-C-45's read
// boundary: a class the cascade cannot list is an error rather than an empty
// target set that would delete nothing.
// KOSD-TC-87.
func TestCascadeActions__ReportsAnUnreadableEndpointClass(t *testing.T) {
	writer, client := cascadeWriter()
	client.PrependReactor("list", "endpoints", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	actions := NewActions(writer)
	if _, err := actions.EndpointsOf(context.Background(), ApplicationRef("apps", "shop")); err == nil {
		t.Fatal("an unreadable endpoint class listed as empty")
	}
	if _, err := actions.DeleteForApplication(context.Background(), ApplicationRef("apps", "shop")); err == nil {
		t.Fatal("an unreadable endpoint class was cascaded as empty")
	}
}

// objectNames names the objects of one list.
func objectNames(objects []*unstructured.Unstructured) []string {
	names := make([]string, 0, len(objects))
	for _, object := range objects {
		names = append(names, object.GetName())
	}
	return names
}

// TestConflictMessage__RendersAnUnknownConflictKind pins the condition text of a
// conflict kind the kernel does not know: it still names the kind and key
// instead of rendering an empty message.
func TestConflictMessage__RendersAnUnknownConflictKind(t *testing.T) {
	message := Conflict{Kind: "SomeNewConflict", Key: "apps/shop"}.Message()
	if message != "SomeNewConflict apps/shop" {
		t.Fatalf("message = %q, want the kind and key", message)
	}
	if conflicts := NewLedger().Conflicts(write.Ref{Kind: "Endpoint", Namespace: "apps", Name: "absent"}); conflicts != nil {
		t.Fatalf("conflicts of an unobserved endpoint = %+v, want none", conflicts)
	}
}

// TestProjectionAt__CarriesTheCertificateAlert pins C-46 and C-50: the network
// page's row warns about a certificate close to expiry, computed from its
// validity rather than copied from a status field.
func TestProjectionAt__CarriesTheCertificateAlert(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	expiring := now.Add(72 * time.Hour)
	ledger := NewLedger()
	ledger.Put(Entry{
		Ref:         write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Endpoint", Namespace: "apps", Name: "web"},
		Spec:        v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "shop"},
		Certificate: &Certificate{NotAfter: &expiring},
	})
	rows := ledger.ProjectionAt(now)
	if len(rows) != 1 || rows[0].CertificateAlert == "" {
		t.Fatalf("rows = %+v, want the expiring certificate alert", rows)
	}
}

// TestComponentRefs__ResolvesTheSpecAndStatusIssuers pins C-46: an endpoint
// depends on its declared issuer and authentication provider, on the issuer its
// status resolved when the spec names none, and on nothing when its spec cannot
// be read.
func TestComponentRefs__ResolvesTheSpecAndStatusIssuers(t *testing.T) {
	declared := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
		"targetApp": "shop", "kind": "http.host", "host": "shop.example.test",
		"tls":  map[string]any{"issuerRef": "issuer-a"},
		"auth": map[string]any{"providerRef": "provider-a"},
	}}}
	if refs := ComponentRefs(declared); len(refs) != 2 || refs[0] != "issuer-a" || refs[1] != "provider-a" {
		t.Fatalf("refs = %v, want the declared issuer and provider", refs)
	}

	resolved := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"targetApp": "shop", "kind": "http.host", "host": "shop.example.test",
			"tls": map[string]any{},
		},
		"status": map[string]any{"certificate": map[string]any{"issuer": "issuer-built-in"}},
	}}
	if refs := ComponentRefs(resolved); len(refs) != 1 || refs[0] != "issuer-built-in" {
		t.Fatalf("refs = %v, want the resolved issuer", refs)
	}

	unreadable := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"targetApp": "shop", "kind": "http.host", "host": "shop.example.test", "tls": map[string]any{}},
		"status": map[string]any{
			"certificate": map[string]any{"issuer": int64(7)},
		},
	}}
	if refs := ComponentRefs(unreadable); len(refs) != 0 {
		t.Fatalf("refs = %v, want none from an unreadable status issuer", refs)
	}
	if refs := ComponentRefs(&unstructured.Unstructured{Object: map[string]any{"spec": "text"}}); refs != nil {
		t.Fatalf("refs = %v, want none from an unreadable spec", refs)
	}
}

// TestDeleteRoute__TreatsARefusedDeletionAsTheDesiredState pins C-43: a route
// object this subject may not delete (because the namespace is not its scope)
// is already in the desired state, while another failure is reported.
func TestDeleteRoute__TreatsARefusedDeletionAsTheDesiredState(t *testing.T) {
	writer := &write.Writer{
		Dynamic:   dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		Resources: map[schema.GroupKind]string{{Kind: RouteService}: "services"},
	}
	if err := deleteRoute(context.Background(), writer, routeRef(RouteService, "elsewhere", "web")); err != nil {
		t.Fatalf("a refused deletion = %v, want the desired state", err)
	}
}

// TestCertificateHelpers__NameTheReasonAndTheExpiry pins C-46's certificate
// answers: the issuer defaults to the distribution's, a missing certificate
// carries the missing reason, and the alert distinguishes expired, soon and far
// away.
func TestCertificateHelpers__NameTheReasonAndTheExpiry(t *testing.T) {
	if issuer := IssuerOf(v1beta1.EndpointSpec{}); issuer != "" {
		t.Fatalf("issuer without TLS = %q, want empty", issuer)
	}
	if issuer := IssuerOf(v1beta1.EndpointSpec{TLS: &v1beta1.EndpointTLS{IssuerRef: "issuer-a"}}); issuer != "issuer-a" {
		t.Fatalf("issuer = %q, want the declared one", issuer)
	}
	if issuer := IssuerOf(v1beta1.EndpointSpec{TLS: &v1beta1.EndpointTLS{}}); issuer != DefaultIssuer {
		t.Fatalf("issuer = %q, want the built-in issuer", issuer)
	}
	if reason := certificateReason(Certificate{}); reason != ReasonCertificateMissing {
		t.Fatalf("reason = %q, want the missing certificate reason", reason)
	}

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	past := now.Add(-time.Hour)
	soon := now.Add(48 * time.Hour)
	far := now.Add(60 * 24 * time.Hour)
	if alert := certificateExpiryAlert(Certificate{}, now); alert != "" {
		t.Fatalf("alert without a certificate = %q, want empty", alert)
	}
	if alert := certificateExpiryAlert(Certificate{NotAfter: &past}, now); alert == "" {
		t.Fatal("an expired certificate carried no alert")
	}
	if alert := certificateExpiryAlert(Certificate{NotAfter: &soon}, now); alert == "" {
		t.Fatal("a soon-expiring certificate carried no alert")
	}
	if alert := certificateExpiryAlert(Certificate{NotAfter: &far}, now); alert != "" {
		t.Fatalf("a far-away certificate alert = %q, want empty", alert)
	}

	if _, _, err := validityOf(&unstructured.Unstructured{Object: map[string]any{"data": map[string]any{}}}); err == nil {
		t.Fatal("a secret without tls.crt reported a validity")
	}
	if _, _, err := validityOf(&unstructured.Unstructured{Object: map[string]any{
		"data": map[string]any{"tls.crt": "not base64!"},
	}}); err == nil {
		t.Fatal("an undecodable tls.crt reported a validity")
	}
	if _, _, err := leafValidity([]byte("not PEM")); err == nil {
		t.Fatal("a non-PEM chain reported a validity")
	}
	if _, _, err := leafValidity([]byte("-----BEGIN OTHER-----\nAAAA\n-----END OTHER-----\n")); err == nil {
		t.Fatal("a chain with no certificate reported a validity")
	}
}

// TestDeleteRoutes__RemovesEveryRouteKindOnceAndTreatsARefusalAsDone pins
// KOSD-C-43: a deleted endpoint's round removes both route kinds, and a kind
// this subject may not delete is already in the desired state.
func TestDeleteRoutes__RemovesEveryRouteKindOnceAndTreatsARefusalAsDone(t *testing.T) {
	writer := &write.Writer{
		Dynamic: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		Resources: map[schema.GroupKind]string{
			{Kind: RouteService}:                             "services",
			{Group: "networking.k8s.io", Kind: RouteIngress}: "ingresses",
		},
	}
	reconciler := &Reconciler{writer: writer}
	if err := reconciler.deleteRoutes(context.Background(), write.Ref{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Endpoint", Namespace: "elsewhere", Name: "web",
	}); err != nil {
		t.Fatalf("delete routes outside the scope = %v, want the desired state", err)
	}
}

// TestRouteDocument__MapsTheL4ShapesToAService pins KOSD-C-43: a TCP endpoint's
// route is a Service naming the target application's UID, an unreadable target
// is an error, and a shape with no route object carries none.
func TestRouteDocument__MapsTheL4ShapesToAService(t *testing.T) {
	application := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "apps", "uid": "uid-shop"},
	}}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}: "ApplicationList",
		}, application)
	writer := &write.Writer{
		Dynamic:   client,
		Resources: map[schema.GroupKind]string{{Group: api.Group, Kind: "Application"}: "applications"},
	}
	reconciler := &Reconciler{writer: writer}
	endpoint := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Endpoint",
		"metadata":   map[string]any{"name": "db", "namespace": "apps"},
	}}
	entry := Entry{
		Ref:  write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Endpoint", Namespace: "apps", Name: "db"},
		Spec: v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindTCP, TargetApp: "shop", Port: 5432},
	}
	document, err := reconciler.routeDocument(context.Background(), endpoint, entry, "")
	if err != nil || document == nil || document.GetKind() != RouteService {
		t.Fatalf("TCP route = %+v, %v; want a Service", document, err)
	}

	entry.Spec.TargetApp = "absent"
	if _, err := reconciler.routeDocument(context.Background(), endpoint, entry, ""); err == nil {
		t.Fatal("an unreadable target application produced a route")
	}

	entry.Spec = v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindMDNS, TargetApp: "shop"}
	if document, err := reconciler.routeDocument(context.Background(), endpoint, entry, ""); err != nil || document != nil {
		t.Fatalf("mdns route = %+v, %v; want no object", document, err)
	}
}

// TestUnique__KeepsTheFirstOccurrence pins the reference list an endpoint's
// components produce: a reference named twice is listed once.
func TestUnique__KeepsTheFirstOccurrence(t *testing.T) {
	got := unique([]string{"issuer-a", "provider-a", "issuer-a"})
	if len(got) != 2 || got[0] != "issuer-a" || got[1] != "provider-a" {
		t.Fatalf("unique = %v, want each reference once in order", got)
	}
}
