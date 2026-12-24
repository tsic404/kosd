package extension

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/windowrouting"
)

type testClaimStore struct {
	claims    map[string]windowrouting.OriginClaim
	uid       string
	version   string
	readErr   error
	updates   int
	conflicts int
	// history records every claims snapshot a successful CAS commit wrote, so
	// a test can assert what each committed version contained, not only the
	// final map.
	history []map[string]windowrouting.OriginClaim
}

func newTestClaimStore(claims map[string]windowrouting.OriginClaim) *testClaimStore {
	if claims == nil {
		claims = map[string]windowrouting.OriginClaim{}
	}
	return &testClaimStore{claims: claims, uid: "claims-uid", version: "1"}
}

func (s *testClaimStore) Read(context.Context) (windowrouting.OriginClaims, error) {
	if s.readErr != nil {
		return windowrouting.OriginClaims{}, s.readErr
	}
	copied := make(map[string]windowrouting.OriginClaim, len(s.claims))
	for origin, claim := range s.claims {
		if claim.Binding != nil {
			binding := *claim.Binding
			claim.Binding = &binding
		}
		copied[origin] = claim
	}
	return windowrouting.OriginClaims{Claims: copied, UID: s.uid, ResourceVersion: s.version}, nil
}

func (s *testClaimStore) CASUpdate(_ context.Context, expectedUID, expectedResourceVersion string, claims windowrouting.OriginClaims) (windowrouting.OriginClaims, error) {
	if s.conflicts > 0 {
		s.conflicts--
		s.version += "x"
		return windowrouting.OriginClaims{}, windowrouting.ErrClaimsConflict
	}
	if expectedUID != s.uid || expectedResourceVersion != s.version {
		return windowrouting.OriginClaims{}, windowrouting.ErrClaimsConflict
	}
	s.updates++
	s.claims = make(map[string]windowrouting.OriginClaim, len(claims.Claims))
	snapshot := make(map[string]windowrouting.OriginClaim, len(claims.Claims))
	for origin, claim := range claims.Claims {
		s.claims[origin] = claim
		snapshot[origin] = claim
	}
	s.history = append(s.history, snapshot)
	s.version += "x"
	return windowrouting.OriginClaims{Claims: s.claims, UID: s.uid, ResourceVersion: s.version}, nil
}

func testAppDeclaration(identifier string, apps ...App) Declaration {
	declaration := fullDeclaration(identifier)
	declaration.Contributions.Apps = apps
	return declaration
}

func testApp(id, entry string, backend *AppBackend) App {
	return App{
		ID:      id,
		Name:    strings.ToUpper(id),
		Version: "1.0.0",
		Icon:    "https://" + strings.TrimPrefix(strings.TrimPrefix(entry, "https://"), "http://") + "/icon.svg",
		Entry:   entry,
		Window: AppWindow{
			Width: 1024, Height: 720, MinWidth: 640, MinHeight: 480,
			Resizable: true, Mode: AppWindowSingle, DefaultState: AppStateNormal,
		},
		Permissions: []string{},
		Backend:     backend,
	}
}

func TestEvaluateReconcilesAcceptedAppsIntoTheClaimRegistry(t *testing.T) {
	store := newTestClaimStore(nil)
	request := packageRequest(t, "shop", testAppDeclaration("demo.shop",
		testApp("shop", "https://shop.example/index.html", &AppBackend{Type: "http", Health: "https://shop-backend.example:8443/healthz"})), time.Now())
	request.UID = "comp-shop"
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     "https://console.example",
		EnforceAppOrigins: true,
		Claims:            store,
	})
	result := assessment.Components[0]
	if result.Phase != PhaseReady {
		t.Fatalf("result = %s/%s (%v), want Ready", result.Phase, result.Reason, result.Problems)
	}
	if len(assessment.Registry.Apps()) != 1 || assessment.Registry.Apps()[0].Manifest.ID != "shop" {
		t.Fatalf("registry apps = %+v, want shop", assessment.Registry.Apps())
	}
	if origin, ok := assessment.Registry.AppOrigin("demo.shop", "shop"); !ok || origin != "https://shop.example" {
		t.Fatalf("AppOrigin = (%q, %v), want https://shop.example", origin, ok)
	}
	if backend, ok := assessment.Registry.AppBackendOrigin("demo.shop", "shop"); !ok || backend != "https://shop-backend.example:8443" {
		t.Fatalf("AppBackendOrigin = (%q, %v), want https://shop-backend.example:8443", backend, ok)
	}
	entryClaim, present := store.claims["https://shop.example"]
	if !present || entryClaim.ComponentUID != "comp-shop" || entryClaim.AppID != "shop" ||
		entryClaim.State != windowrouting.OriginActive || entryClaim.PackageDigest != result.Digest {
		t.Fatalf("entry claim = %+v (present=%v), want the active claim with the package digest", entryClaim, present)
	}
	if _, present := store.claims["https://shop-backend.example:8443"]; !present {
		t.Fatal("the backend origin was not claimed")
	}
}

func TestEvaluateRequiresAConsoleOriginAndRejectsConsoleHosts(t *testing.T) {
	store := newTestClaimStore(nil)
	request := packageRequest(t, "shop", testAppDeclaration("demo.shop", testApp("shop", "https://shop.example", nil)), time.Now())
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if result := assessment.Components[0]; result.Phase != PhaseDegraded || !problemsContain(result.Problems, ClassApps, "KOSD_CONSOLE_ORIGIN") {
		t.Fatalf("result = %s/%s (%v), want Degraded naming KOSD_CONSOLE_ORIGIN", result.Phase, result.Reason, result.Problems)
	}
	if len(assessment.Registry.Apps()) != 0 || len(store.claims) != 0 {
		t.Fatalf("apps = %v claims = %v, want no activation", assessment.Registry.Apps(), store.claims)
	}

	consoleStore := newTestClaimStore(nil)
	conflicting := packageRequest(t, "other", testAppDeclaration("demo.other", testApp("other", "https://other.example",
		&AppBackend{Type: "http", Health: "https://console.example:8443/healthz"})), time.Now())
	assessment = EvaluateWithOptions(context.Background(), []Request{conflicting}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     "https://console.example",
		EnforceAppOrigins: true,
		Claims:            consoleStore,
	})
	if result := assessment.Components[0]; result.Phase != PhaseDegraded || !problemsContain(result.Problems, ClassApps, "backend.health must not use the console origin or its host") {
		t.Fatalf("result = %s/%s (%v), want Degraded naming backend.health", result.Phase, result.Reason, result.Problems)
	}
	if len(consoleStore.claims) != 0 {
		t.Fatalf("claims = %v, want no claim for a console-host backend", consoleStore.claims)
	}
}

func TestEvaluateRejectsInvalidOriginFieldsWithTheFieldName(t *testing.T) {
	cases := []struct {
		name string
		app  App
		want string
	}{
		{"health scheme", testApp("bad", "https://shop.example", &AppBackend{Type: "http", Health: "http://api.example/healthz"}), "backend.health must be an absolute https URL"},
		{"health reserved path", testApp("bad", "https://shop.example", &AppBackend{Type: "http", Health: "https://api.example/app-assets/health"}), "backend.health path must not occupy the reserved /app-assets path"},
	}
	for _, testCase := range cases {
		request := packageRequest(t, "bad", testAppDeclaration("demo.bad", testCase.app), time.Now())
		assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
			ConsoleOrigin:     "https://console.example",
			EnforceAppOrigins: true,
			Claims:            newTestClaimStore(nil),
		})
		if result := assessment.Components[0]; result.Phase != PhaseDegraded || !problemsContain(result.Problems, ClassApps, testCase.want) {
			t.Errorf("%s: result = %s/%s (%v), want Degraded naming %q", testCase.name, result.Phase, result.Reason, result.Problems, testCase.want)
		}
	}
}

func TestEvaluateRejectsAnAppWhoseOriginIsHeldByTheRegistry(t *testing.T) {
	store := newTestClaimStore(map[string]windowrouting.OriginClaim{
		"https://taken.example": {
			ComponentUID: "comp-other", PackageDigest: "sha:other", AppID: "other", State: windowrouting.OriginActive,
		},
		"https://old.example": {
			ComponentUID: "comp-shop", PackageDigest: "sha:old", AppID: "shop", State: windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{EndpointUID: "ep-shop", ApplicationUID: "app-shop"},
		},
	})
	other := packageRequest(t, "other", testAppDeclaration("demo.other", testApp("other", "https://taken.example", nil)), time.Now())
	other.UID = "comp-other"
	request := packageRequest(t, "shop", testAppDeclaration("demo.shop", testApp("shop", "https://taken.example", nil)), time.Now())
	request.UID = "comp-shop"
	assessment := EvaluateWithOptions(context.Background(), []Request{other, request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     "https://console.example",
		EnforceAppOrigins: true,
		Claims:            store,
	})
	result := assessment.Components[1]
	if result.Phase != PhaseDegraded || !problemsContain(result.Problems, ClassApps, "entry origin https://taken.example is already used by demo.other/other") {
		t.Fatalf("result = %s/%s (%v), want Degraded naming the field and owning app", result.Phase, result.Reason, result.Problems)
	}
	apps := assessment.Registry.Apps()
	if len(apps) != 1 || apps[0].Manifest.ID != "other" {
		t.Fatalf("registry apps = %v, want only other", apps)
	}
	old := store.claims["https://old.example"]
	if old.State != windowrouting.OriginActive || old.Binding == nil || old.PackageDigest != "sha:old" {
		t.Fatalf("old claim = %+v, want the previously active version untouched", old)
	}
	if store.claims["https://taken.example"].ComponentUID != "comp-other" || store.claims["https://taken.example"].State != windowrouting.OriginActive {
		t.Fatalf("taken claim = %+v, want the other application's claim", store.claims["https://taken.example"])
	}
}

func TestEvaluateDropsAppContributionsWhenTheRegistryIsUnreadable(t *testing.T) {
	store := newTestClaimStore(nil)
	store.readErr = errors.New("registry unavailable")
	request := packageRequest(t, "shop", testAppDeclaration("demo.shop", testApp("shop", "https://shop.example", nil)), time.Now())
	request.UID = "comp-shop"
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     "https://console.example",
		EnforceAppOrigins: true,
		Claims:            store,
	})
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || !problemsContain(result.Problems, ClassApps, "origin claim registry is unavailable") {
		t.Fatalf("result = %s/%s (%v), want Degraded naming the unreadable registry", result.Phase, result.Reason, result.Problems)
	}
	if len(assessment.Registry.Apps()) != 0 || len(result.Contributions.Apps) != 0 {
		t.Fatalf("apps = %v / contributions = %v, want none", assessment.Registry.Apps(), result.Contributions.Apps)
	}
	if len(result.Contributions.Pages) == 0 {
		t.Fatal("an unreadable origin registry also dropped the component's non-App contributions")
	}
}

func TestEvaluateDropsOnlyTheRejectedApplicationOfAComponent(t *testing.T) {
	store := newTestClaimStore(nil)
	request := packageRequest(t, "shop", testAppDeclaration("demo.shop",
		testApp("good", "https://good.example", nil),
		testApp("bad", "https://console.example", nil)), time.Now())
	request.UID = "comp-shop"
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     "https://console.example",
		EnforceAppOrigins: true,
		Claims:            store,
	})
	apps := assessment.Registry.Apps()
	if len(apps) != 1 || apps[0].Manifest.ID != "good" {
		t.Fatalf("registry apps = %v, want only good", apps)
	}
	if _, present := store.claims["https://good.example"]; !present {
		t.Fatal("the accepted app's origin was not claimed")
	}
	if _, present := store.claims["https://console.example"]; present {
		t.Fatal("the rejected app's origin was claimed")
	}
	if result := assessment.Components[0]; result.Phase != PhaseDegraded || !problemsContain(result.Problems, ClassApps, "app bad") {
		t.Fatalf("result = %s/%s (%v), want Degraded naming only bad", result.Phase, result.Reason, result.Problems)
	}
}

func TestEvaluateRetiresClaimsWhenNoApplicationIsActive(t *testing.T) {
	store := newTestClaimStore(map[string]windowrouting.OriginClaim{
		"https://old-free.example": {ComponentUID: "comp-old", PackageDigest: "sha:old", AppID: "old", State: windowrouting.OriginActive},
		"https://old-bound.example": {
			ComponentUID: "comp-old", PackageDigest: "sha:old", AppID: "old", State: windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{EndpointUID: "ep-old", ApplicationUID: "app-old"},
		},
	})
	request := packageRequest(t, "plain", testAppDeclaration("demo.plain"), time.Now())
	EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     "https://console.example",
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if _, present := store.claims["https://old-free.example"]; present {
		t.Fatal("an unbound claim with no active application was not deleted")
	}
	bound := store.claims["https://old-bound.example"]
	if bound.State != windowrouting.OriginDraining || bound.Binding == nil {
		t.Fatalf("bound claim = %+v, want draining with binding preserved", bound)
	}
}

func TestParseConsoleOriginAcceptsOnlyTheBrowserSerializedOrigin(t *testing.T) {
	if origin, err := ParseConsoleOrigin(""); err != nil || origin != "" {
		t.Fatalf("empty = (%q, %v), want unconfigured", origin, err)
	}
	if origin, err := ParseConsoleOrigin("https://console.example"); err != nil || origin != "https://console.example" {
		t.Fatalf("valid = (%q, %v)", origin, err)
	}
	for _, raw := range []string{
		"http://console.example",
		"https://Console.example",
		"https://console.example:443",
		"https://console.example/",
		"https://console.example/path",
		"https://user@console.example",
		" https://console.example",
		"https://console.example?x=1",
	} {
		if origin, err := ParseConsoleOrigin(raw); err == nil {
			t.Errorf("ParseConsoleOrigin(%q) = %q, want rejection", raw, origin)
		}
	}
}

func problemsContain(problems []ClassProblem, class, want string) bool {
	for _, problem := range problems {
		if problem.Class != class {
			continue
		}
		for _, item := range problem.Items {
			if strings.Contains(item, want) {
				return true
			}
		}
	}
	return false
}
