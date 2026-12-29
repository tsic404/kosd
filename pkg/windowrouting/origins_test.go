package windowrouting

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

type memoryClaimStore struct {
	claims    OriginClaims
	missing   bool
	readErr   error
	casErr    error
	conflicts int
	updates   int
}

func newMemoryClaimStore(claims map[string]OriginClaim) *memoryClaimStore {
	return &memoryClaimStore{claims: OriginClaims{Claims: claims, UID: "claims-uid", ResourceVersion: "1"}}
}

func cloneClaims(input map[string]OriginClaim) map[string]OriginClaim {
	output := make(map[string]OriginClaim, len(input))
	for origin, claim := range input {
		if claim.Binding != nil {
			copied := *claim.Binding
			claim.Binding = &copied
		}
		output[origin] = claim
	}
	return output
}

func (s *memoryClaimStore) Read(context.Context) (OriginClaims, error) {
	if s.readErr != nil {
		return OriginClaims{}, s.readErr
	}
	if s.missing {
		return OriginClaims{}, ErrClaimsMissing
	}
	return OriginClaims{
		Claims:          cloneClaims(s.claims.Claims),
		UID:             s.claims.UID,
		ResourceVersion: s.claims.ResourceVersion,
	}, nil
}

func (s *memoryClaimStore) CASUpdate(_ context.Context, expectedUID, expectedResourceVersion string, claims OriginClaims) (OriginClaims, error) {
	if s.casErr != nil {
		return OriginClaims{}, s.casErr
	}
	if s.conflicts > 0 {
		s.conflicts--
		s.claims.ResourceVersion += "x"
		return OriginClaims{}, ErrClaimsConflict
	}
	if s.missing {
		return OriginClaims{}, ErrClaimsMissing
	}
	if expectedUID != s.claims.UID || expectedResourceVersion != s.claims.ResourceVersion {
		return OriginClaims{}, ErrClaimsConflict
	}
	s.updates++
	s.claims.Claims = cloneClaims(claims.Claims)
	s.claims.ResourceVersion += "x"
	return OriginClaims{
		Claims:          cloneClaims(s.claims.Claims),
		UID:             s.claims.UID,
		ResourceVersion: s.claims.ResourceVersion,
	}, nil
}

func TestCanonicalOriginNormalizesAndRejectsNonOrigins(t *testing.T) {
	valid := map[string]string{
		"https://A.Example.:443": "https://a.example",
		"https://a.example:443":  "https://a.example",
		"https://a.example:8443": "https://a.example:8443",
		"https://[::1]:443":      "https://[::1]",
	}
	for input, want := range valid {
		got, err := CanonicalOrigin(input)
		if err != nil || got != want {
			t.Errorf("CanonicalOrigin(%q) = (%q, %v), want (%q, nil)", input, got, err, want)
		}
	}
	for _, input := range []string{
		"",
		"http://a.example",
		"https://a.example/path",
		"https://user@a.example",
		"https://a.example?query=1",
		"https://a.example#fragment",
	} {
		if got, err := CanonicalOrigin(input); err == nil {
			t.Errorf("CanonicalOrigin(%q) = %q, want rejection", input, got)
		}
	}
}

func TestOriginForHostAndClaimParsing(t *testing.T) {
	origin, err := OriginForHost("App.Example.")
	if err != nil || origin != "https://app.example" {
		t.Fatalf("OriginForHost = (%q, %v), want https://app.example", origin, err)
	}
	if _, err := OriginForHost("  "); err == nil {
		t.Fatal("OriginForHost accepted an empty host")
	}

	raw := `{"https://app.example":{"componentUID":"comp-a","packageDigest":"sha256:aa","appID":"shop","state":"active","binding":{"endpointUID":"ep-1","applicationUID":"app-1","ingressUID":"ing-1"}}}`
	claims, err := ParseOriginClaims(raw, "uid-1", "7")
	if err != nil {
		t.Fatalf("ParseOriginClaims: %v", err)
	}
	claim := claims.Claims["https://app.example"]
	if claim.ComponentUID != "comp-a" || claim.AppID != "shop" || claim.Binding == nil || claim.Binding.IngressUID != "ing-1" {
		t.Fatalf("parsed claim = %+v", claim)
	}
	encoded, err := claims.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	roundTrip, err := ParseOriginClaims(encoded, "uid-1", "7")
	if err != nil || len(roundTrip.Claims) != 1 || roundTrip.Claims["https://app.example"].Binding.EndpointUID != "ep-1" {
		t.Fatalf("round trip = %+v, %v", roundTrip, err)
	}

	malformed := []string{
		"",
		"[]",
		`{"https://App.Example":{"componentUID":"c","packageDigest":"d","appID":"a","state":"active"}}`,
		`{"https://app.example":{"packageDigest":"d","appID":"a","state":"active"}}`,
		`{"https://app.example":{"componentUID":"c","packageDigest":"d","appID":"a","state":"unknown"}}`,
		`{"https://app.example":{"componentUID":"c","packageDigest":"d","appID":"a","state":"active","binding":{"endpointUID":"ep"}}}`,
	}
	for _, input := range malformed {
		if _, err := ParseOriginClaims(input, "uid", "1"); err == nil {
			t.Errorf("ParseOriginClaims(%q) accepted malformed claims", input)
		}
	}
}

func TestReconcileClaimsCommitsAcceptedAppsAndRejectsConflicts(t *testing.T) {
	store := newMemoryClaimStore(map[string]OriginClaim{
		"https://a.example": {
			ComponentUID: "comp-a", PackageDigest: "sha:a", AppID: "a", State: OriginActive,
			Binding: &OriginBinding{EndpointUID: "ep-a", ApplicationUID: "app-a"},
		},
		"https://old-bound.example": {
			ComponentUID: "comp-old", PackageDigest: "sha:old", AppID: "old", State: OriginActive,
			Binding: &OriginBinding{EndpointUID: "ep-old", ApplicationUID: "app-old"},
		},
		"https://old-free.example": {
			ComponentUID: "comp-old", PackageDigest: "sha:old", AppID: "old2", State: OriginActive,
		},
	})
	accepted, conflicts, err := ReconcileClaims(context.Background(), store, []ClaimRequest{
		{ComponentUID: "comp-a", PackageDigest: "sha:a", AppID: "a", EntryOrigin: "https://a.example"},
		{ComponentUID: "comp-b", PackageDigest: "sha:b", AppID: "b", EntryOrigin: "https://a.example", BackendOrigin: "https://b.example"},
		{ComponentUID: "comp-c", PackageDigest: "sha:c", AppID: "c", EntryOrigin: "https://c.example"},
	})
	if err != nil {
		t.Fatalf("ReconcileClaims: %v", err)
	}
	if !accepted["comp-a|a"] || accepted["comp-b|b"] || !accepted["comp-c|c"] {
		t.Fatalf("accepted = %v, want a and c accepted, b rejected", accepted)
	}
	if len(conflicts) != 1 || conflicts[0].Field != "entry" || conflicts[0].Origin != "https://a.example" ||
		!strings.Contains(conflicts[0].Owner, "comp-a/a") {
		t.Fatalf("conflicts = %+v, want entry conflict naming comp-a/a", conflicts)
	}
	claims := store.claims.Claims
	if _, leaked := claims["https://b.example"]; leaked {
		t.Fatal("rejected app left its backend origin claimed")
	}
	if claims["https://a.example"].ComponentUID != "comp-a" || claims["https://a.example"].Binding.EndpointUID != "ep-a" {
		t.Fatalf("existing claim = %+v, want unchanged owner and binding", claims["https://a.example"])
	}
	if claims["https://c.example"].State != OriginActive {
		t.Fatalf("new claim = %+v, want active", claims["https://c.example"])
	}
	if claims["https://old-bound.example"].State != OriginDraining || claims["https://old-bound.example"].Binding == nil {
		t.Fatalf("unused bound claim = %+v, want draining with binding preserved", claims["https://old-bound.example"])
	}
	if _, present := claims["https://old-free.example"]; present {
		t.Fatal("unused unbound claim was not deleted")
	}
}

func TestReconcileClaimsLetsOnlyOneContenderClaimASharedOrigin(t *testing.T) {
	store := newMemoryClaimStore(nil)
	accepted, conflicts, err := ReconcileClaims(context.Background(), store, []ClaimRequest{
		{ComponentUID: "comp-2", PackageDigest: "sha:2", AppID: "two", EntryOrigin: "https://shared.example", BackendOrigin: "https://two.example"},
		{ComponentUID: "comp-1", PackageDigest: "sha:1", AppID: "one", EntryOrigin: "https://shared.example", BackendOrigin: "https://one.example"},
	})
	if err != nil {
		t.Fatalf("ReconcileClaims: %v", err)
	}
	if !accepted["comp-1|one"] || accepted["comp-2|two"] {
		t.Fatalf("accepted = %v, want deterministic first contender comp-1/one", accepted)
	}
	if len(conflicts) != 1 || conflicts[0].AppID != "two" || conflicts[0].Field != "entry" {
		t.Fatalf("conflicts = %+v", conflicts)
	}
	if _, leaked := store.claims.Claims["https://two.example"]; leaked {
		t.Fatal("losing contender left its exclusive origin claimed")
	}
	if store.claims.Claims["https://shared.example"].ComponentUID != "comp-1" ||
		store.claims.Claims["https://one.example"].ComponentUID != "comp-1" {
		t.Fatalf("claims = %+v, want both origins held by comp-1", store.claims.Claims)
	}
}

// TestReconcileClaimsWithholdsAnAtomicComponentBeforePartialAcceptance pins
// KOSD-C-130: when one application of an atomic component is free and another
// collides, the snapshot refuses the whole component before any commit, so a
// successful write never carries a claim of the refused candidate version.
func TestReconcileClaimsWithholdsAnAtomicComponentBeforePartialAcceptance(t *testing.T) {
	store := newMemoryClaimStore(map[string]OriginClaim{
		"https://shared.example": {
			ComponentUID: "comp-other", PackageDigest: "sha:other", AppID: "other", State: OriginActive,
		},
	})
	accepted, conflicts, withheld, err := ReconcileClaimsWithAtomicComponents(context.Background(), store, []ClaimRequest{
		{ComponentUID: "comp-a", PackageDigest: "sha:new", AppID: "a", EntryOrigin: "https://free.example"},
		{ComponentUID: "comp-a", PackageDigest: "sha:new", AppID: "b", EntryOrigin: "https://shared.example"},
	}, map[string]bool{"comp-a": true})
	if err != nil {
		t.Fatalf("ReconcileClaimsWithAtomicComponents: %v", err)
	}
	if !withheld["comp-a"] {
		t.Fatal("the partially conflicting atomic component was not withheld")
	}
	if !accepted["comp-a|a"] || accepted["comp-a|b"] {
		t.Fatalf("accepted = %v, want the free application accepted and the conflicting one refused", accepted)
	}
	if len(conflicts) != 1 || conflicts[0].AppID != "b" || conflicts[0].Origin != "https://shared.example" ||
		conflicts[0].Owner != "comp-other/other" {
		t.Fatalf("conflicts = %+v, want the shared origin conflict", conflicts)
	}
	if store.updates != 0 {
		t.Fatalf("updates = %d, want no commit for a withheld atomic component", store.updates)
	}
	if _, leaked := store.claims.Claims["https://free.example"]; leaked {
		t.Fatal("the withheld component left its free application's origin claimed")
	}
	if claim := store.claims.Claims["https://shared.example"]; claim.ComponentUID != "comp-other" || claim.State != OriginActive {
		t.Fatalf("shared claim = %+v, want the existing owner untouched", claim)
	}
}

func TestReconcileClaimsPreservesTheActiveVersionOnARejectedUpgrade(t *testing.T) {
	store := newMemoryClaimStore(map[string]OriginClaim{
		"https://old.example": {
			ComponentUID: "comp-a", PackageDigest: "sha:old", AppID: "a", State: OriginActive,
			Binding: &OriginBinding{EndpointUID: "ep-a", ApplicationUID: "app-a"},
		},
		"https://other.example": {
			ComponentUID: "comp-b", PackageDigest: "sha:b", AppID: "b", State: OriginActive,
		},
	})
	accepted, _, err := ReconcileClaims(context.Background(), store, []ClaimRequest{
		{ComponentUID: "comp-a", PackageDigest: "sha:new", AppID: "a", EntryOrigin: "https://other.example"},
	})
	if err != nil {
		t.Fatalf("ReconcileClaims: %v", err)
	}
	if accepted["comp-a|a"] {
		t.Fatal("conflicting upgrade was accepted")
	}
	old, present := store.claims.Claims["https://old.example"]
	if !present || old.State != OriginActive || old.Binding == nil || old.PackageDigest != "sha:old" {
		t.Fatalf("old claim = %+v (present=%v), want the previous active version untouched", old, present)
	}
}

// TestReconcileClaimsHoldsExistingClaimsForAProtectedComponent pins
// KOSD-C-73:19 with KOSD-C-130: a component whose served version could not be
// confirmed this pass keeps its existing claims — digest, state and binding —
// instead of being withdrawn, and the protection neither crosses UIDs nor
// blocks another component's normal retirement.
func TestReconcileClaimsHoldsExistingClaimsForAProtectedComponent(t *testing.T) {
	store := newMemoryClaimStore(map[string]OriginClaim{
		"https://held-bound.example": {
			ComponentUID: "comp-held", PackageDigest: "sha:held", AppID: "held", State: OriginActive,
			Binding: &OriginBinding{EndpointUID: "ep-held", ApplicationUID: "app-held"},
		},
		"https://held-free.example": {
			ComponentUID: "comp-held", PackageDigest: "sha:held", AppID: "held", State: OriginActive,
		},
		"https://retired.example": {
			ComponentUID: "comp-retired", PackageDigest: "sha:retired", AppID: "retired", State: OriginActive,
		},
	})
	accepted, conflicts, err := ReconcileClaims(context.Background(), store, []ClaimRequest{
		{ComponentUID: "comp-held", Hold: true},
		{ComponentUID: "comp-rival", PackageDigest: "sha:rival", AppID: "rival", EntryOrigin: "https://held-free.example"},
	})
	if err != nil {
		t.Fatalf("ReconcileClaims: %v", err)
	}
	if accepted["comp-rival|rival"] || len(conflicts) != 1 || conflicts[0].Owner != "comp-held/held" {
		t.Fatalf("rival accepted = %v conflicts = %+v, want the held origin refused", accepted["comp-rival|rival"], conflicts)
	}
	binding := OriginBinding{EndpointUID: "ep-held", ApplicationUID: "app-held"}
	bound, present := store.claims.Claims["https://held-bound.example"]
	if !present || bound.State != OriginActive || bound.PackageDigest != "sha:held" ||
		bound.AppID != "held" || bound.Binding == nil || *bound.Binding != binding {
		t.Fatalf("bound held claim = %+v (present=%v), want the served digest, state and binding", bound, present)
	}
	free, present := store.claims.Claims["https://held-free.example"]
	if !present || free.State != OriginActive || free.PackageDigest != "sha:held" {
		t.Fatalf("free held claim = %+v (present=%v), want the served claim kept active", free, present)
	}
	if _, present := store.claims.Claims["https://retired.example"]; present {
		t.Fatal("an unprotected component's unused claim was held instead of retiring")
	}
	for origin, claim := range store.claims.Claims {
		if claim.PackageDigest == "sha:rival" {
			t.Fatalf("rival claim %s = %+v was committed", origin, claim)
		}
	}
}

func TestReconcileClaimsDoesNotRebuildAMissingRegistry(t *testing.T) {
	store := &memoryClaimStore{missing: true}
	if _, _, err := ReconcileClaims(context.Background(), store, nil); !errors.Is(err, ErrClaimsMissing) {
		t.Fatalf("ReconcileClaims error = %v, want ErrClaimsMissing", err)
	}
	if store.updates != 0 {
		t.Fatal("ReconcileClaims wrote a missing registry")
	}
}

func TestReconcileClaimsRetriesACASConflictAndSkipsIdempotentWrites(t *testing.T) {
	store := newMemoryClaimStore(nil)
	store.conflicts = 2
	requests := []ClaimRequest{{ComponentUID: "comp-a", PackageDigest: "sha:a", AppID: "a", EntryOrigin: "https://a.example"}}
	accepted, _, err := ReconcileClaims(context.Background(), store, requests)
	if err != nil || !accepted["comp-a|a"] {
		t.Fatalf("ReconcileClaims = %v, %v, want accepted after CAS retries", accepted, err)
	}
	if store.updates != 1 {
		t.Fatalf("updates = %d, want one committed update", store.updates)
	}
	if _, _, err := ReconcileClaims(context.Background(), store, requests); err != nil {
		t.Fatalf("repeated ReconcileClaims: %v", err)
	}
	if store.updates != 1 {
		t.Fatalf("repeated identical pass updated the registry again (%d updates)", store.updates)
	}
}

func TestClaimBinderOnlyTouchesBindingsAndDetachesMatchingClaims(t *testing.T) {
	store := newMemoryClaimStore(map[string]OriginClaim{
		"https://a.example": {
			ComponentUID: "comp-a", PackageDigest: "sha:a", AppID: "a", State: OriginActive,
		},
		"https://b.example": {
			ComponentUID: "comp-b", PackageDigest: "sha:b", AppID: "b", State: OriginActive,
			Binding: &OriginBinding{EndpointUID: "ep-b", ApplicationUID: "app-b", IngressUID: "ing-b"},
		},
	})
	binder := ClaimBinder{Store: store}
	ctx := context.Background()

	if err := binder.Bind(ctx, "https://unclaimed.example", "ep-x", "app-x"); err != nil {
		t.Fatalf("Bind on an absent claim: %v", err)
	}
	if err := binder.Bind(ctx, "https://a.example", "ep-a", "app-a"); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := binder.Bind(ctx, "https://a.example", "ep-other", "app-a"); err == nil {
		t.Fatal("Bind replaced a binding owned by another endpoint")
	}
	if err := binder.Published(ctx, "https://a.example", "ep-a", "ing-a"); err != nil {
		t.Fatalf("Published: %v", err)
	}
	if err := binder.Published(ctx, "https://a.example", "ep-other", "ing-x"); err == nil {
		t.Fatal("Published accepted a mismatched endpoint")
	}
	claim := store.claims.Claims["https://a.example"]
	if claim.ComponentUID != "comp-a" || claim.PackageDigest != "sha:a" || claim.Binding.IngressUID != "ing-a" {
		t.Fatalf("claim = %+v, want loader fields preserved and ingress recorded", claim)
	}

	if err := binder.Unbind(ctx, "https://a.example", "ep-other"); err != nil {
		t.Fatalf("Unbind wrong endpoint: %v", err)
	}
	if store.claims.Claims["https://a.example"].Binding == nil {
		t.Fatal("Unbind cleared a binding owned by another endpoint")
	}
	if err := binder.Unbind(ctx, "https://a.example", "ep-a"); err != nil {
		t.Fatalf("Unbind: %v", err)
	}
	if store.claims.Claims["https://a.example"].Binding != nil {
		t.Fatal("Unbind kept the binding")
	}

	before := store.updates
	if err := binder.Detach(ctx, func(string, OriginBinding) bool { return false }); err != nil {
		t.Fatalf("Detach without matches: %v", err)
	}
	if store.updates != before {
		t.Fatal("Detach wrote the registry without matches")
	}
	if err := binder.Detach(ctx, func(origin string, binding OriginBinding) bool {
		return origin == "https://b.example" && binding.EndpointUID == "ep-b"
	}); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	remaining := store.claims.Claims["https://b.example"]
	if remaining.Binding != nil || remaining.ComponentUID != "comp-b" || remaining.State != OriginActive {
		t.Fatalf("claim after Detach = %+v, want only the binding cleared", remaining)
	}
}

func TestClaimBinderTreatsAMissingRegistryAsNoClaims(t *testing.T) {
	binder := ClaimBinder{Store: &memoryClaimStore{missing: true}}
	ctx := context.Background()
	if err := binder.Bind(ctx, "https://a.example", "ep-a", "app-a"); err != nil {
		t.Fatalf("Bind on missing registry: %v", err)
	}
	if err := binder.Unbind(ctx, "https://a.example", "ep-a"); err != nil {
		t.Fatalf("Unbind on missing registry: %v", err)
	}
	if err := binder.Detach(ctx, func(string, OriginBinding) bool { return true }); err != nil {
		t.Fatalf("Detach on missing registry: %v", err)
	}
}

func TestClusterClaimStoreReadsAndConditionsUpdatesByUIDAndVersion(t *testing.T) {
	ctx := context.Background()
	missing := ClusterClaimStore{Kube: fake.NewSimpleClientset(), Namespace: "kos-system"}
	if _, err := missing.Read(ctx); !errors.Is(err, ErrClaimsMissing) {
		t.Fatalf("Read missing = %v, want ErrClaimsMissing", err)
	}

	object := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: OriginsConfigMapName, Namespace: "kos-system",
			UID: types.UID("claims-uid"), ResourceVersion: "4",
		},
		Data: map[string]string{ClaimsKey: `{}`},
	}
	client := fake.NewSimpleClientset(object)
	store := ClusterClaimStore{Kube: client, Namespace: "kos-system"}
	current, err := store.Read(ctx)
	if err != nil || current.UID != "claims-uid" || current.ResourceVersion != "4" {
		t.Fatalf("Read = (%+v, %v)", current, err)
	}
	if _, err := store.CASUpdate(ctx, "wrong-uid", "4", OriginClaims{Claims: map[string]OriginClaim{}}); !errors.Is(err, ErrClaimsConflict) {
		t.Fatalf("CASUpdate wrong UID = %v, want ErrClaimsConflict", err)
	}
	if _, err := store.CASUpdate(ctx, "claims-uid", "3", OriginClaims{Claims: map[string]OriginClaim{}}); !errors.Is(err, ErrClaimsConflict) {
		t.Fatalf("CASUpdate stale version = %v, want ErrClaimsConflict", err)
	}
	desired := OriginClaims{Claims: map[string]OriginClaim{
		"https://a.example": {ComponentUID: "comp-a", PackageDigest: "sha:a", AppID: "a", State: OriginActive},
	}}
	if _, err := store.CASUpdate(ctx, "claims-uid", "4", desired); err != nil {
		t.Fatalf("CASUpdate: %v", err)
	}
	stored, err := client.CoreV1().ConfigMaps("kos-system").Get(ctx, OriginsConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated ConfigMap: %v", err)
	}
	if !strings.Contains(stored.Data[ClaimsKey], "https://a.example") {
		t.Fatalf("stored claims = %q, want the committed origin", stored.Data[ClaimsKey])
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "create" || action.GetVerb() == "delete" {
			t.Fatalf("the control-plane store performed %s; the install identity creates and deletes the registry", action.GetVerb())
		}
	}
}

func TestClusterClaimStoreMapsAConflictResponseToErrClaimsConflict(t *testing.T) {
	object := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: OriginsConfigMapName, Namespace: "kos-system",
			UID: types.UID("claims-uid"), ResourceVersion: "4",
		},
		Data: map[string]string{ClaimsKey: `{}`},
	}
	client := fake.NewSimpleClientset(object)
	client.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), OriginsConfigMapName, errors.New("stale"))
	})
	store := ClusterClaimStore{Kube: client, Namespace: "kos-system"}
	if _, err := store.CASUpdate(context.Background(), "claims-uid", "4", OriginClaims{Claims: map[string]OriginClaim{}}); !errors.Is(err, ErrClaimsConflict) {
		t.Fatalf("CASUpdate conflict = %v, want ErrClaimsConflict", err)
	}
}
