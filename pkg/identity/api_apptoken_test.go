package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// windowVerifier is the token table the gate sees, with the failure class a
// case needs.
type windowVerifier struct {
	binding apptoken.Binding
	value   string
	err     error
}

// Verify implements apptoken.Verifier.
func (v windowVerifier) Verify(_ context.Context, value string) (apptoken.Binding, error) {
	if v.err != nil {
		return apptoken.Binding{}, v.err
	}
	if value != v.value {
		return apptoken.Binding{}, apptoken.ErrInvalid
	}
	return v.binding, nil
}

// openTokenAPI opens a private database with one Member account, an audit trail
// and the gate over the given token table.
func openTokenAPI(t *testing.T, verifier apptoken.Verifier, issuer *AppTokenIssuer, next http.Handler) (*Service, *Store, *httptest.Server) {
	t.Helper()
	clock := newTestClock()
	store, err := Open(context.Background(), OpenOptions{
		Path: t.TempDir() + "/kos.db",
		Now:  clock.Now,
	})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.CreateUser(context.Background(), User{
		ID: "user-member", Username: "member", Role: write.RoleMember,
		PasswordHash: "digest", CreatedAt: clock.Now(), UpdatedAt: clock.Now(),
	}); err != nil {
		t.Fatalf("seed the member account: %v", err)
	}
	service := New(store, Config{Now: clock.Now, Owned: &fakeOwned{}, Auditor: AuditTrail{Store: store}})
	server := httptest.NewServer(NewAPIWithAppTokens(service, verifier, issuer).Handler(next))
	t.Cleanup(server.Close)
	return service, store, server
}

// tokenCall sends one request under a bearer token with the given headers.
func tokenCall(t *testing.T, base, method, path, token string, headers map[string]string) (int, map[string]any) {
	t.Helper()
	request, err := http.NewRequest(method, base+path, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read answer: %v", err)
	}
	decoded := map[string]any{}
	if len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, &decoded); err != nil {
			t.Fatalf("%s %s answered %q: %v", method, path, payload, err)
		}
	}
	return response.StatusCode, decoded
}

// failureCodeOf reads the stable error code of an answer.
func failureCodeOf(t *testing.T, body map[string]any) string {
	t.Helper()
	failure, ok := body["error"].(map[string]any)
	if !ok {
		t.Fatalf("answer carries no error envelope: %v", body)
	}
	code, _ := failure["code"].(string)
	return code
}

// memberBinding is the token one Member's window holds.
func memberBinding(origin string) apptoken.Binding {
	return apptoken.Binding{
		AppID: "shop", Extension: "demo.widgets", Account: "member", WindowID: "w1",
		Origin: origin,
		Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}},
		Objects: []apptoken.Object{{
			Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop-app",
		}},
	}
}

// TestApplicationTokenGate__admits_only_the_read_surface_and_audits_each_outcome
// is KOSD-TC-153 / KOSD-AC-71 at the identity seam: a window token resolves to
// the account's current role, reads pass, and every write or out-of-set read is
// refused before a handler runs, with one audit record per outcome.
func TestApplicationTokenGate__admits_only_the_read_surface_and_audits_each_outcome(t *testing.T) {
	var seen struct {
		calls  int
		role   write.Role
		origin string
		app    string
		token  bool
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		app, ok := AppFromContext(r.Context())
		if !ok {
			http.Error(w, "no application identity", http.StatusInternalServerError)
			return
		}
		seen.calls++
		seen.role = app.Role
		seen.origin = app.Origin
		seen.app = app.Binding.AppID
		_, seen.token = TokenFromContext(r.Context())
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	})
	_, store, server := openTokenAPI(t, windowVerifier{binding: memberBinding("https://shop.example.test:443"), value: "window-1"}, nil, next)
	ctx := context.Background()

	status, body := tokenCall(t, server.URL, http.MethodGet,
		"/api/v1/resources/Application?namespace=default", "window-1",
		map[string]string{"Origin": "https://shop.example.test:443"})
	if status != http.StatusOK {
		t.Fatalf("an in-range read = %d %v, want 200", status, body)
	}
	if seen.calls != 1 || seen.role != write.RoleMember || seen.app != "shop" {
		t.Fatalf("the handler saw %+v, want the member's application identity", seen)
	}
	if seen.origin != "https://shop.example.test" {
		t.Fatalf("origin on the identity = %q, want the browser serialization", seen.origin)
	}
	if seen.token {
		t.Fatal("an application token also carried a session token into the request")
	}

	status, body = tokenCall(t, server.URL, http.MethodPost,
		"/api/v1/resources/Application", "window-1", nil)
	if status != http.StatusForbidden || failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("a write with an application token = %d %v, want 403 permission_denied", status, body)
	}

	status, body = tokenCall(t, server.URL, http.MethodGet, "/api/v1/accounts", "window-1", nil)
	if status != http.StatusForbidden || failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("the account surface with an application token = %d %v, want 403 permission_denied", status, body)
	}

	status, body = tokenCall(t, server.URL, http.MethodHead, "/api/v1/events", "window-1", nil)
	if status != http.StatusOK {
		t.Fatalf("a HEAD read = %d %v, want 200", status, body)
	}
	if seen.calls != 2 {
		t.Fatalf("handlers ran %d time(s), want only the two admitted reads", seen.calls)
	}

	entries, err := store.AuditEntries(ctx, 20)
	if err != nil {
		t.Fatalf("read the audit trail: %v", err)
	}
	want := []struct{ verb, result string }{
		{"read", controlplane.ResultAccepted},
		{"post", controlplane.ResultRejected},
		{"read", controlplane.ResultRejected},
		{"read", controlplane.ResultAccepted},
	}
	if len(entries) != len(want) {
		t.Fatalf("audit records = %+v, want one per request", entries)
	}
	for index, entry := range entries {
		if entry.Actor != "member" || entry.Extension != "demo.widgets" ||
			entry.Object != "kos.tsic.top/App/shop" {
			t.Fatalf("record %d = %+v, want it to name the account and the application", index, entry)
		}
		if entry.Verb != want[index].verb || entry.Result != want[index].result {
			t.Fatalf("record %d = %s/%s, want %s/%s",
				index, entry.Verb, entry.Result, want[index].verb, want[index].result)
		}
	}
}

// TestApplicationTokenGate__keeps_the_failure_classes_apart is KOSD-TC-153 /
// KOSD-AC-71's third class: an unusable table is service unavailable, never a
// pass and never unauthenticated, while an unknown token stays unauthenticated.
func TestApplicationTokenGate__keeps_the_failure_classes_apart(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a request with an unresolvable token reached the handler")
	})
	_, _, unavailable := openTokenAPI(t, windowVerifier{value: "window-1", err: apptoken.ErrUnavailable}, nil, next)
	status, body := tokenCall(t, unavailable.URL, http.MethodGet,
		"/api/v1/resources/Application", "window-1", nil)
	if status != http.StatusServiceUnavailable || failureCodeOf(t, body) != controlplane.CodeServiceUnavailable {
		t.Fatalf("an unreadable token table = %d %v, want 503 service_unavailable", status, body)
	}

	_, _, forged := openTokenAPI(t, windowVerifier{value: "window-1"}, nil, next)
	status, body = tokenCall(t, forged.URL, http.MethodGet,
		"/api/v1/resources/Application", "forged-token", nil)
	if status != http.StatusUnauthorized || failureCodeOf(t, body) != controlplane.CodeUnauthenticated {
		t.Fatalf("a forged token = %d %v, want 401 unauthenticated", status, body)
	}
}

// TestApplicationTokenGate__refuses_a_binding_the_account_no_longer_backs is
// KOSD-TC-153 / KOSD-AC-71's role rule: the account's state is read per request,
// so a binding without a usable account reads nothing.
func TestApplicationTokenGate__refuses_a_binding_the_account_no_longer_backs(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a request with an unusable account reached the handler")
	})
	binding := memberBinding("https://shop.example.test")

	_, _, unknown := openTokenAPI(t, windowVerifier{binding: func() apptoken.Binding {
		changed := binding
		changed.Account = "gone"
		return changed
	}(), value: "window-1"}, nil, next)
	if status, body := tokenCall(t, unknown.URL, http.MethodGet,
		"/api/v1/resources/Application", "window-1", nil); status != http.StatusForbidden ||
		failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("a binding whose account is gone = %d %v, want 403 permission_denied", status, body)
	}

	_, store, disabled := openTokenAPI(t, windowVerifier{binding: binding, value: "window-1"}, nil, next)
	disabledAccount := true
	if _, _, err := store.UpdateUserState(context.Background(), "member", nil, &disabledAccount); err != nil {
		t.Fatalf("disable the account: %v", err)
	}
	if status, body := tokenCall(t, disabled.URL, http.MethodGet,
		"/api/v1/resources/Application", "window-1", nil); status != http.StatusForbidden ||
		failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("a binding whose account is disabled = %d %v, want 403 permission_denied", status, body)
	}
}

// TestAppReadPath__admits_only_the_declared_read_surface is KOSD-TC-153 /
// KOSD-AC-71's callable set: resource, pod, page-projection, log, event and
// diagnostics reads, and nothing else.
func TestAppReadPath__admits_only_the_declared_read_surface(t *testing.T) {
	for _, path := range []string{
		"/api/v1/resources/Application",
		"/api/v1/resources/Widget/some-widget",
		"/api/v1/pods/default/shop-app",
		"/api/v1/logs/default/shop-app",
		"/api/v1/events",
		"/api/v1/diagnostics/default/shop-app",
		"/api/v1/pages",
		"/api/v1/pages/app-center",
	} {
		if !appReadPath(path) {
			t.Fatalf("%s is not admitted, want a declared read", path)
		}
	}
	for _, path := range []string{
		"/api/v1/accounts",
		"/api/v1/preferences/demo.dock",
		"/api/v1/auth/session",
		"/api/v1/bootstrap/owner",
		"/api/v1/resources",
		"/api/v1/events/extra",
		"/api/v1/resourcesX",
		"/api/v1/pagesX",
	} {
		if appReadPath(path) {
			t.Fatalf("%s is admitted, want no read surface", path)
		}
	}
}

// TestApplicationTokenGate__admits_page_reads covers KOSD-C-85's "read
// projection" entry at the identity seam: the page routes reach the handler
// under the application identity, while a write method and an out-of-set read
// are refused before it runs.
func TestApplicationTokenGate__admits_page_reads(t *testing.T) {
	var calls int
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		app, ok := AppFromContext(r.Context())
		if !ok || app.Binding.AppID != "shop" {
			http.Error(w, "no application identity", http.StatusInternalServerError)
			return
		}
		calls++
		writeJSON(w, http.StatusOK, map[string]any{"id": "app-center"})
	})
	_, _, server := openTokenAPI(t,
		windowVerifier{binding: memberBinding("https://shop.example.test"), value: "window-1"},
		nil, next)

	for _, path := range []string{"/api/v1/pages", "/api/v1/pages/app-center"} {
		status, body := tokenCall(t, server.URL, http.MethodGet, path, "window-1",
			map[string]string{"Origin": "https://shop.example.test"})
		if status != http.StatusOK {
			t.Fatalf("%s = %d %v, want 200", path, status, body)
		}
	}
	if calls != 2 {
		t.Fatalf("the page handler ran %d time(s), want the two admitted reads", calls)
	}

	status, body := tokenCall(t, server.URL, http.MethodPost, "/api/v1/pages/app-center", "window-1", nil)
	if status != http.StatusForbidden || failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("a write on the page surface = %d %v, want 403 permission_denied", status, body)
	}
	if status, body := tokenCall(t, server.URL, http.MethodGet, "/api/v1/pagesX", "window-1", nil); status != http.StatusForbidden ||
		failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("an out-of-set read = %d %v, want 403 permission_denied", status, body)
	}
	if calls != 2 {
		t.Fatalf("the page handler ran %d time(s) after refusals, want no more", calls)
	}
}

// TestApplicationTokenGate__refuses_instance_preflights_and_change_records
// pins KOSD-C-85 and APPSTORE-C-86: the instance preflight writes and the
// change-history read stay outside an application token's read surface.
func TestApplicationTokenGate__refuses_instance_preflights_and_change_records(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("%s %s reached the handler with an application token", r.Method, r.URL.Path)
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	})
	_, _, server := openTokenAPI(t,
		windowVerifier{binding: memberBinding("https://shop.example.test"), value: "window-1"},
		nil, next)
	requests := []struct {
		method string
		path   string
	}{
		{method: http.MethodPost, path: "/api/v1/instances/apps/shared/rollback-preflight"},
		{method: http.MethodPost, path: "/api/v1/instances/apps/shared/uninstall-preflight"},
		{method: http.MethodGet, path: "/api/v1/instances/apps/shared/changes"},
		{method: http.MethodGet, path: "/api/v1/instances/apps/shared/rollback-preflight"},
	}
	for _, request := range requests {
		status, body := tokenCall(t, server.URL, request.method, request.path, "window-1",
			map[string]string{"Origin": "https://shop.example.test"})
		if status != http.StatusForbidden || failureCodeOf(t, body) != controlplane.CodePermissionDenied {
			t.Fatalf("%s %s = %d %v, want 403 permission_denied", request.method, request.path, status, body)
		}
	}
}

// TestAuthorizerDecideApp__judges_the_token_and_reports_its_failure_class is
// KOSD-TC-153 / KOSD-AC-71 at the authorization seam: a missing rule set is
// unavailable, a collection filter hides an item, a named out-of-scope object
// is permission denied, and an unadmitted identity is refused.
func TestAuthorizerDecideApp__judges_the_token_and_reports_its_failure_class(t *testing.T) {
	binding := memberBinding("https://shop.example.test")
	declarations := fixedDeclarations{
		apps:  map[string]string{"shop": "https://shop.example.test"},
		reads: []access.DeclaredRead{{Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}}}},
	}
	objects := fixedObjects{applications: []map[string]any{
		applicationObject("shop-app", "owner", "member"),
		applicationObject("later-app", "owner"),
	}}
	authorizer := Authorizer{Policy: &access.Policy{Objects: objects, Extensions: declarations}}
	appContext := func(origin string) context.Context {
		return withApp(context.Background(), AppIdentity{Binding: binding, Role: write.RoleMember, Origin: origin})
	}
	shopRef := controlplane.ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop-app"}

	if _, err := (Authorizer{}).Decide(appContext("https://shop.example.test"),
		controlplane.Request{Verb: controlplane.VerbRead, Ref: shopRef}); !errors.Is(err, controlplane.ErrUnavailable) {
		t.Fatalf("an application identity without a rule set = %v, want unavailable", err)
	}

	grant, err := authorizer.Decide(appContext("https://shop.example.test"), controlplane.Request{
		Verb: controlplane.VerbRead, Ref: shopRef, Object: applicationObject("shop-app", "owner", "member"),
	})
	if err != nil {
		t.Fatalf("an in-range read = %v", err)
	}
	if grant.Actor != "member" || grant.Extension != "demo.widgets" {
		t.Fatalf("grant = %+v, want the account and its application", grant)
	}

	if _, err := authorizer.Decide(appContext("https://shop.example.test"), controlplane.Request{
		Verb: controlplane.VerbRead, Ref: shopRef, Object: applicationObject("shop-app", "owner"), Filter: true,
	}); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("an invisible item on a collection read = %v, want hidden", err)
	}

	outOfScope := controlplane.ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "later-app"}
	if _, err := authorizer.Decide(appContext("https://shop.example.test"), controlplane.Request{
		Verb: controlplane.VerbRead, Ref: outOfScope, Object: applicationObject("later-app", "owner"),
	}); !errors.Is(err, ErrPermissionDenied) || errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("a single read outside the issue-time range = %v, want permission denied", err)
	}

	if _, err := authorizer.Decide(appContext("https://admin.example.test"), controlplane.Request{
		Verb: controlplane.VerbRead, Ref: shopRef, Admit: true,
	}); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("a foreign origin = %v, want permission denied", err)
	}

	if _, err := authorizer.Decide(appContext("https://shop.example.test"), controlplane.Request{
		Verb: controlplane.VerbCreate, Ref: shopRef,
	}); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("a write with an application token = %v, want permission denied", err)
	}
}

// TestWindowTokenRoutes__mint_and_close_one_window is KOSD-TC-153 /
// KOSD-AC-71's console-host handshake: the session mints a token the same
// control plane verifies, and closing the window ends it.
func TestWindowTokenRoutes__mint_and_close_one_window(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, tokens := openTokenTable(t, clock, nil)
	declarations := fixedDeclarations{
		apps:  map[string]string{"shop": "https://shop.example.test"},
		reads: []access.DeclaredRead{{Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}}}},
	}
	policy := &access.Policy{
		Objects:    fixedObjects{applications: []map[string]any{applicationObject("shop-app", "owner")}},
		Extensions: declarations,
	}
	service := New(store, Config{Now: clock.Now, AppTokens: tokens})
	issuer := NewAppTokenIssuer(service, tokens, policy)
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	})
	server := httptest.NewServer(NewAPIWithAppTokens(service, tokens, issuer).Handler(next))
	t.Cleanup(server.Close)

	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("prepare the first Owner: %v", err)
	}
	first, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("first login: %v", err)
	}
	if err := service.ChangePassword(ctx, first.Token, bootstrap.OneTimePassword, "owner-password"); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	session, err := service.Login(ctx, "owner", "owner-password")
	if err != nil {
		t.Fatalf("login with the new password: %v", err)
	}

	status, body := apiCall(t, server.URL, http.MethodPost, windowTokenPath, map[string]any{
		"application": "shop", "extension": "demo.widgets", "windowId": "w1",
		"origin": "https://shop.example.test",
	}, session.Token)
	if status != http.StatusCreated {
		t.Fatalf("mint the window token = %d %v, want 201", status, body)
	}
	value, _ := body["token"].(string)
	if value == "" {
		t.Fatalf("the mint answer carries no token: %v", body)
	}
	if expiresAt, _ := body["expiresAt"].(string); expiresAt == "" {
		t.Fatalf("the mint answer carries no deadline: %v", body)
	}
	binding, err := tokens.Verify(ctx, value)
	if err != nil {
		t.Fatalf("verify the token the route minted: %v", err)
	}
	if binding.Account != "owner" || binding.WindowID != "w1" || binding.AppID != "shop" {
		t.Fatalf("binding = %+v, want the account's window of shop", binding)
	}
	if binding.Origin != "https://shop.example.test" {
		t.Fatalf("binding origin = %q, want the normalized entry", binding.Origin)
	}
	if len(binding.Grants) != 1 || binding.Grants[0].Kind != "Application" {
		t.Fatalf("binding grants = %+v, want the declared read", binding.Grants)
	}

	// The control plane verifies the value it just handed over, so the window
	// reads without a console session.
	status, body = tokenCall(t, server.URL, http.MethodGet,
		"/api/v1/resources/Application?namespace=default", value,
		map[string]string{"Origin": "https://shop.example.test"})
	if status != http.StatusOK {
		t.Fatalf("a read with the minted token = %d %v, want 200", status, body)
	}

	// Closing the window ends that token.
	if status, body := apiCall(t, server.URL, http.MethodDelete, windowTokenPath+"/w1", nil, session.Token); status != http.StatusNoContent {
		t.Fatalf("close the window = %d %v, want 204", status, body)
	}
	if _, err := tokens.Verify(ctx, value); !errors.Is(err, apptoken.ErrInvalid) {
		t.Fatalf("a closed window's token = %v, want it invalid", err)
	}

	// An issuer without a token table has nothing to end.
	if err := NewAppTokenIssuer(nil, nil, nil).RevokeWindow(ctx, "owner", "w1"); err != nil {
		t.Fatalf("revoking without a table = %v", err)
	}
}

// TestWindowTokenRoutes__refuse_an_uninstalled_application_and_a_broken_table
// covers KOSD-TC-153 / KOSD-AC-71's refusals on the handshake: an application
// the extension does not install mints nothing, and a token table that cannot
// answer fails the request instead of answering success.
func TestWindowTokenRoutes__refuse_an_uninstalled_application_and_a_broken_table(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, tokens := openTokenTable(t, clock, nil)
	service := New(store, Config{Now: clock.Now, AppTokens: tokens})
	issuer := NewAppTokenIssuer(service, tokens, &access.Policy{
		Objects: fixedObjects{},
		Extensions: fixedDeclarations{
			apps:  map[string]string{"shop": "https://shop.example.test"},
			reads: []access.DeclaredRead{{Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}}}},
		},
	})
	server := httptest.NewServer(NewAPIWithAppTokens(service, tokens, issuer).Handler(nil))
	t.Cleanup(server.Close)

	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	first, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("first login: %v", err)
	}
	if err := service.ChangePassword(ctx, first.Token, bootstrap.OneTimePassword, "owner-password"); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	session, err := service.Login(ctx, "owner", "owner-password")
	if err != nil {
		t.Fatalf("login with the new password: %v", err)
	}

	status, body := apiCall(t, server.URL, http.MethodPost, windowTokenPath, map[string]any{
		"application": "gone", "extension": "demo.widgets", "windowId": "w1",
		"origin": "https://shop.example.test",
	}, session.Token)
	if status != http.StatusForbidden || failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("an uninstalled application = %d %v, want 403 permission_denied", status, body)
	}

	if err := tokens.Close(); err != nil {
		t.Fatalf("stop the token table: %v", err)
	}
	status, body = apiCall(t, server.URL, http.MethodPost, windowTokenPath, map[string]any{
		"application": "shop", "extension": "demo.widgets", "windowId": "w1",
		"origin": "https://shop.example.test",
	}, session.Token)
	if status != http.StatusServiceUnavailable || failureCodeOf(t, body) != controlplane.CodeDatabaseUnavailable {
		t.Fatalf("a mint with the token table down = %d %v, want 503 database_unavailable", status, body)
	}
	status, body = apiCall(t, server.URL, http.MethodDelete, windowTokenPath+"/w1", nil, session.Token)
	if status != http.StatusServiceUnavailable || failureCodeOf(t, body) != controlplane.CodeDatabaseUnavailable {
		t.Fatalf("a close with the token table down = %d %v, want 503 database_unavailable", status, body)
	}
}

// TestAppTokenIssuer__refuses_malformed_requests_and_an_unconfigured_issuer
// covers KOSD-TC-153 / KOSD-AC-71's input and configuration refusals: a request
// that names no window is a validation failure, and an issuer that cannot judge
// the identity answers unavailable instead of minting.
func TestAppTokenIssuer__refuses_malformed_requests_and_an_unconfigured_issuer(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, tokens := openTokenTable(t, clock, nil)
	service := New(store, Config{Now: clock.Now, AppTokens: tokens})
	declarations := fixedDeclarations{
		apps:  map[string]string{"shop": "https://shop.example.test"},
		reads: []access.DeclaredRead{{Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}}}},
	}
	policy := &access.Policy{Objects: fixedObjects{}, Extensions: declarations}
	issuer := NewAppTokenIssuer(service, tokens, policy)
	session := Session{Username: "member", Role: write.RoleMember}
	origin := "https://shop.example.test"

	for _, request := range []WindowTokenRequest{
		{Extension: "demo.widgets", WindowID: "w1", Origin: origin},
		{Application: "shop", WindowID: "w1", Origin: origin},
		{Application: "shop", Extension: "demo.widgets", Origin: origin},
		{Application: "shop", Extension: "demo.widgets", WindowID: strings.Repeat("w", MaxUsernameLength+1), Origin: origin},
		{Application: strings.Repeat("a", MaxUsernameLength+1), Extension: "demo.widgets", WindowID: "w1", Origin: origin},
	} {
		var validation *ValidationError
		if _, err := issuer.Issue(ctx, session, request); !errors.As(err, &validation) {
			t.Fatalf("request %+v = %v, want a validation refusal", request, err)
		}
	}

	valid := WindowTokenRequest{Application: "shop", Extension: "demo.widgets", WindowID: "w1", Origin: origin}
	if _, err := NewAppTokenIssuer(service, nil, nil).Issue(ctx, session, valid); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("an unconfigured issuer = %v, want service unavailable", err)
	}
	unreadable := NewAppTokenIssuer(service, tokens, &access.Policy{Extensions: declarations})
	if _, err := unreadable.Issue(ctx, session, valid); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("an issuer without an object source = %v, want service unavailable", err)
	}
}
