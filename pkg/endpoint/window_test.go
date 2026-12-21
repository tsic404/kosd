package endpoint

import (
	"context"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/windowrouting"
)

type memoryClaimStore struct {
	claims    windowrouting.OriginClaims
	readErr   error
	updateErr error
	updates   int
}

func newMemoryClaimStore(claims map[string]windowrouting.OriginClaim) *memoryClaimStore {
	return &memoryClaimStore{claims: windowrouting.OriginClaims{Claims: claims, UID: "claims-uid", ResourceVersion: "1"}}
}

func (s *memoryClaimStore) Read(context.Context) (windowrouting.OriginClaims, error) {
	if s.readErr != nil {
		return windowrouting.OriginClaims{}, s.readErr
	}
	return s.claims, nil
}

func (s *memoryClaimStore) CASUpdate(_ context.Context, expectedUID, expectedResourceVersion string, claims windowrouting.OriginClaims) (windowrouting.OriginClaims, error) {
	if s.updateErr != nil {
		return windowrouting.OriginClaims{}, s.updateErr
	}
	if expectedUID != s.claims.UID || expectedResourceVersion != s.claims.ResourceVersion {
		return windowrouting.OriginClaims{}, windowrouting.ErrClaimsConflict
	}
	s.updates++
	s.claims = windowrouting.OriginClaims{Claims: claims.Claims, UID: s.claims.UID, ResourceVersion: "2"}
	return s.claims, nil
}

type stubRoutingReader struct {
	routing windowrouting.Routing
	err     error
}

func (r stubRoutingReader) Read(context.Context) (windowrouting.Routing, error) {
	return r.routing, r.err
}

type stubIngressClassReader struct {
	controller string
	err        error
}

func (r stubIngressClassReader) IngressClassController(context.Context, string) (string, error) {
	return r.controller, r.err
}

type stubObservedSource struct {
	states map[string]windowrouting.ObservedState
	err    error
}

func (s stubObservedSource) Observe(_ context.Context, object windowrouting.ObservedObject) (windowrouting.ObservedState, error) {
	if s.err != nil {
		return windowrouting.ObservedState{}, s.err
	}
	return s.states[object.Kind+"/"+object.Name], nil
}

func declaredProfile() windowrouting.Profile {
	return windowrouting.Profile{
		ClassName:  "nginx-raw",
		Controller: "k8s.io/ingress-nginx",
		Mode:       windowrouting.ModeRawPass,
		ObservedObjects: []windowrouting.ObservedObject{
			{APIVersion: "networking.k8s.io/v1", Kind: "IngressClass", Name: "nginx-raw", UID: "class-uid", Version: "12"},
			{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "ingress-nginx", Name: "controller", UID: "deploy-uid", Version: "7"},
		},
	}
}

func claimedSite() map[string]windowrouting.OriginClaim {
	return map[string]windowrouting.OriginClaim{
		"https://site.test": {
			ComponentUID: "comp-site", PackageDigest: "sha256:site", AppID: "site",
			State: windowrouting.OriginActive,
		},
	}
}

// KOSD-TC-237
// TestWindowPolicyClassSelectsOnlyClaimedOrigins covers KOSD-C-130's endpoint
// half: an ordinary host keeps no IngressClass, a claimed origin gets the
// matched class only after the live IngressClass, profile and pinned objects
// verify, and a read failure is reported instead of silently dropping the
// claim.
func TestWindowPolicyClassSelectsOnlyClaimedOrigins(t *testing.T) {
	ctx := context.Background()
	spec := v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "site.test"}
	routing := windowrouting.Routing{
		AssetUpstream:    "https://assets.internal:8443",
		IngressClassName: "nginx-raw",
		Profiles:         []windowrouting.Profile{declaredProfile()},
	}
	observed := stubObservedSource{states: map[string]windowrouting.ObservedState{
		"IngressClass/nginx-raw": {UID: "class-uid", Version: "12"},
		"Deployment/controller":  {UID: "deploy-uid", Version: "7"},
	}}
	policy := WindowPolicy{
		Claims:   newMemoryClaimStore(claimedSite()),
		Routing:  stubRoutingReader{routing: routing},
		Classes:  stubIngressClassReader{controller: "k8s.io/ingress-nginx"},
		Observed: observed,
	}
	if class, err := policy.Class(ctx, nil, spec); err != nil || class != "nginx-raw" {
		t.Fatalf("claimed origin class = (%q, %v), want nginx-raw", class, err)
	}

	// A path endpoint and an unclaimed host stay ordinary routes.
	if class, err := policy.Class(ctx, nil, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPPath, Host: "site.test"}); err != nil || class != "" {
		t.Fatalf("http.path class = (%q, %v), want none", class, err)
	}
	if class, err := policy.Class(ctx, nil, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "other.test"}); err != nil || class != "" {
		t.Fatalf("unclaimed host class = (%q, %v), want none", class, err)
	}
	if class, err := policy.Class(ctx, nil, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: " "}); err != nil || class != "" {
		t.Fatalf("empty host class = (%q, %v), want none", class, err)
	}

	// An absent registry is not an error; the origin is simply unclaimed.
	missing := WindowPolicy{Claims: newMemoryClaimStore(nil)}
	missing.Claims.(*memoryClaimStore).readErr = windowrouting.ErrClaimsMissing
	if class, err := missing.Class(ctx, nil, spec); err != nil || class != "" {
		t.Fatalf("missing registry class = (%q, %v), want none", class, err)
	}

	// Every other read failure and assembly error is reported.
	failures := []struct {
		name   string
		policy WindowPolicy
	}{
		{"claims read", WindowPolicy{Claims: failingClaimReader{err: errors.New("apiserver down")}}},
		{"unconfigured policy", WindowPolicy{Claims: newMemoryClaimStore(claimedSite())}},
		{"routing read", WindowPolicy{Claims: newMemoryClaimStore(claimedSite()), Routing: stubRoutingReader{err: errors.New("routing down")}, Classes: policy.Classes, Observed: observed}},
		{"class read", WindowPolicy{Claims: newMemoryClaimStore(claimedSite()), Routing: policy.Routing, Classes: stubIngressClassReader{err: errors.New("class down")}, Observed: observed}},
		{"controller mismatch", WindowPolicy{Claims: newMemoryClaimStore(claimedSite()), Routing: policy.Routing, Classes: stubIngressClassReader{controller: "other"}, Observed: observed}},
		{"observed version", WindowPolicy{Claims: newMemoryClaimStore(claimedSite()), Routing: policy.Routing, Classes: policy.Classes, Observed: stubObservedSource{states: map[string]windowrouting.ObservedState{
			"IngressClass/nginx-raw": {UID: "class-uid", Version: "13"},
			"Deployment/controller":  {UID: "deploy-uid", Version: "7"},
		}}}},
	}
	for _, testCase := range failures {
		if class, err := testCase.policy.Class(ctx, nil, spec); err == nil || class != "" {
			t.Errorf("%s: class = (%q, %v), want an error", testCase.name, class, err)
		}
	}
}

type failingClaimReader struct{ err error }

func (r failingClaimReader) Read(context.Context) (windowrouting.OriginClaims, error) {
	return windowrouting.OriginClaims{}, r.err
}

// KOSD-TC-237
// TestWindowOriginBinderOnlyTouchesBindings covers KOSD-C-130's field
// ownership: the endpoint reconciler registers its binding before the route,
// records the Ingress UID after publication, releases it on withdrawal and
// detaches only the matching endpoint while keeping loader-owned fields.
func TestWindowOriginBinderOnlyTouchesBindings(t *testing.T) {
	ctx := context.Background()
	store := newMemoryClaimStore(map[string]windowrouting.OriginClaim{
		"https://site.test": {
			ComponentUID: "comp-site", PackageDigest: "sha256:site", AppID: "site",
			State: windowrouting.OriginActive,
		},
		"https://old.test": {
			ComponentUID: "comp-old", PackageDigest: "sha256:old", AppID: "old",
			State:   windowrouting.OriginDraining,
			Binding: &windowrouting.OriginBinding{EndpointUID: "uid-site", ApplicationUID: "uid-web"},
		},
		"https://other.test": {
			ComponentUID: "comp-other", PackageDigest: "sha256:other", AppID: "other",
			State:   windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{EndpointUID: "uid-other", ApplicationUID: "uid-other-app"},
		},
		"https://dead.test": {
			ComponentUID: "comp-dead", PackageDigest: "sha256:dead", AppID: "dead",
			State:   windowrouting.OriginDraining,
			Binding: &windowrouting.OriginBinding{EndpointUID: "uid-dead", ApplicationUID: "uid-dead-app"},
		},
	})
	binder := WindowOriginBinder{Store: store}
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, Host: "site.test",
	})
	if err := binder.Bind(ctx, site, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "site.test"}, "uid-web"); err != nil {
		t.Fatalf("bind: %v", err)
	}
	bound := store.claims.Claims["https://site.test"]
	if bound.Binding == nil || bound.Binding.EndpointUID != "uid-site" || bound.Binding.ApplicationUID != "uid-web" {
		t.Fatalf("bound claim = %+v, want endpoint and application UIDs", bound)
	}
	if err := binder.Published(ctx, site, "ingress-uid"); err != nil {
		t.Fatalf("published: %v", err)
	}
	if published := store.claims.Claims["https://site.test"]; published.Binding == nil || published.Binding.IngressUID != "ingress-uid" {
		t.Fatalf("published claim = %+v, want the Ingress UID", published)
	}

	// Non-http.host endpoints, empty targets and unknown origins are no-ops.
	before := store.updates
	if err := binder.Bind(ctx, site, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPPath, Host: "site.test"}, "uid-web"); err != nil {
		t.Fatalf("path bind: %v", err)
	}
	if err := binder.Bind(ctx, site, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "site.test"}, ""); err != nil {
		t.Fatalf("empty target bind: %v", err)
	}
	if err := binder.Bind(ctx, site, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "unknown.test"}, "uid-web"); err != nil {
		t.Fatalf("unknown origin bind: %v", err)
	}
	if store.updates != before {
		t.Fatal("no-op bind calls wrote the registry")
	}

	// Detaching the endpoint keeps the renamed origin and every other endpoint.
	if err := binder.Detach(ctx, "uid-site", "https://site.test"); err != nil {
		t.Fatalf("detach: %v", err)
	}
	if store.claims.Claims["https://site.test"].Binding == nil {
		t.Fatal("detach cleared the kept origin")
	}
	if store.claims.Claims["https://old.test"].Binding != nil {
		t.Fatal("detach kept a binding of the same endpoint on another origin")
	}
	if store.claims.Claims["https://other.test"].Binding == nil {
		t.Fatal("detach cleared another endpoint's binding")
	}

	// Unbinding clears the matching endpoint and leaves loader fields intact.
	if err := binder.Unbind(ctx, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "site.test"}, "uid-site"); err != nil {
		t.Fatalf("unbind: %v", err)
	}
	unbound := store.claims.Claims["https://site.test"]
	if unbound.Binding != nil || unbound.ComponentUID != "comp-site" || unbound.PackageDigest != "sha256:site" {
		t.Fatalf("unbound claim = %+v, want binding cleared and loader fields kept", unbound)
	}
	if err := binder.Unbind(ctx, v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, Host: "site.test"}, ""); err != nil {
		t.Fatalf("empty endpoint unbind: %v", err)
	}

	// Orphan detachment clears every binding whose endpoint is not live.
	if err := binder.DetachOrphans(ctx, map[string]bool{"uid-other": true}); err != nil {
		t.Fatalf("detach orphans: %v", err)
	}
	if store.claims.Claims["https://other.test"].Binding == nil {
		t.Fatal("detach orphans cleared a live endpoint")
	}
	if store.claims.Claims["https://dead.test"].Binding != nil {
		t.Fatal("detach orphans kept a dead endpoint")
	}
}

func TestSpecOfEndpointReadsTheAdmittedKindAndHost(t *testing.T) {
	if spec := specOfEndpoint(nil); spec.Kind != "" || spec.Host != "" {
		t.Fatalf("nil endpoint spec = %+v, want zero", spec)
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"kind": "http.host", "host": "Site.Test", "targetApp": "web"},
	}}
	if spec := specOfEndpoint(object); spec.Kind != v1beta1.EndpointKindHTTPHost || spec.Host != "Site.Test" {
		t.Fatalf("spec = %+v, want the kind and host", spec)
	}
}
