package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// TestFailureEnvelope__maps_every_domain_failure is C-12's stable envelope at
// the identity seam: each domain failure carries its own code, and a lock
// carries the wait the caller must observe.
func TestFailureEnvelope__maps_every_domain_failure(t *testing.T) {
	cases := []struct {
		label string
		err   error
		code  string
	}{
		{"a lock", &LockedError{Remaining: 90 * time.Second}, controlplane.CodeAccountLocked},
		{"a lock that just ended", &LockedError{}, controlplane.CodeAccountLocked},
		{"owned objects", &HasObjectsError{Objects: []OwnedObject{{Kind: "Volume", Namespace: "default", Name: "data"}}}, controlplane.CodeAccountHasObjects},
		{"a validation", &ValidationError{Message: "invalid"}, controlplane.CodeInvalidField},
		{"a pending password change", ErrPasswordChangeRequired, controlplane.CodePasswordChangeRequired},
		{"a login failure", ErrLoginFailed, controlplane.CodeLoginFailed},
		{"an expired session", ErrUnauthenticated, controlplane.CodeUnauthenticated},
		{"a missing account", ErrNotFound, controlplane.CodeNotFound},
		{"an unknown preference domain", ErrPreferenceDomain, controlplane.CodeNotFound},
		{"a taken login name", ErrUsernameTaken, controlplane.CodeAccountExists},
		{"a refused role", ErrPermissionDenied, controlplane.CodePermissionDenied},
		{"a closed claim window", ErrBootstrapClosed, controlplane.CodeBootstrapClosed},
		{"the last Owner", ErrLastOwner, controlplane.CodeLastOwner},
		{"a wrong current password", ErrCurrentPassword, controlplane.CodeInvalidField},
		{"an unreadable ownership source", ErrOwnershipUnavailable, controlplane.CodeOwnershipCheckFailed},
		{"a stopped database", ErrUnavailable, controlplane.CodeDatabaseUnavailable},
		{"an unjudgeable token", ErrServiceUnavailable, controlplane.CodeServiceUnavailable},
		{"an unexpected failure", errors.New("boom"), controlplane.CodeInternal},
	}
	for _, test := range cases {
		failure := failureFor(test.err)
		if failure.Code != test.code {
			t.Fatalf("%s = %q, want %q", test.label, failure.Code, test.code)
		}
		if failure.Message == "" || failure.SideEffects != controlplane.SideEffectsNone {
			t.Fatalf("%s = %+v, want a message and no side effects", test.label, failure)
		}
	}

	locked := failureFor(&LockedError{Remaining: 90 * time.Second})
	if locked.RetryAfterSeconds != 90 {
		t.Fatalf("lock retryAfter = %d, want 90", locked.RetryAfterSeconds)
	}
	if ended := failureFor(&LockedError{}); ended.RetryAfterSeconds != 0 {
		t.Fatalf("ended lock retryAfter = %d, want 0", ended.RetryAfterSeconds)
	}
	owned := failureFor(&HasObjectsError{Objects: []OwnedObject{{Kind: "Volume", Namespace: "default", Name: "data"}}})
	if len(owned.OwnedObjects) != 1 || owned.OwnedObjects[0].Group != "kos.tsic.top" ||
		owned.OwnedObjects[0].Kind != "Volume" || owned.OwnedObjects[0].Name != "data" {
		t.Fatalf("owned objects = %+v, want the listed object", owned.OwnedObjects)
	}
}

// TestStatusRecorder__records_an_explicit_status proves the audit trail can tell
// an accepted read from a refused one (KOSD-TC-153 / KOSD-AC-71, KOSD-C-85).
func TestStatusRecorder__records_an_explicit_status(t *testing.T) {
	recorder := &statusRecorder{ResponseWriter: httptest.NewRecorder()}
	if got := recorder.statusCode(); got != http.StatusOK {
		t.Fatalf("unwritten status = %d, want 200", got)
	}
	recorder.WriteHeader(http.StatusForbidden)
	if got := recorder.statusCode(); got != http.StatusForbidden {
		t.Fatalf("written status = %d, want 403", got)
	}
}

// TestFromLoopback__requires_a_loopback_transport_address covers C-68's source
// rule: only the control plane's own host may serve a claim (KOSD-C-68, KOSD-C-54).
func TestFromLoopback__requires_a_loopback_transport_address(t *testing.T) {
	for address, want := range map[string]bool{
		"127.0.0.1:5000": true,
		"[::1]:5000":     true,
		"10.0.0.1:5000":  false,
		"garbage":        false,
		"":               false,
	} {
		request := httptest.NewRequest(http.MethodPost, BootstrapOwnerPath, nil)
		request.RemoteAddr = address
		if got := fromLoopback(request); got != want {
			t.Fatalf("fromLoopback(%q) = %v, want %v", address, got, want)
		}
	}
}

// openWriteSurface serves every account write route with an audit trail, a
// mutable token table, one declared preference domain and a window-token issuer.
func openWriteSurface(t *testing.T) (*Service, *Store, *httptest.Server) {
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
	tokens, err := NewAppTokens(store, nil)
	if err != nil {
		t.Fatalf("open the token table: %v", err)
	}
	t.Cleanup(func() { _ = tokens.Close() })
	service := New(store, Config{
		Now:         clock.Now,
		Owned:       &fakeOwned{objects: map[string][]OwnedObject{}},
		Preferences: schemaSet{"demo.dock": {"view"}},
		Auditor:     AuditTrail{Store: store},
		AppTokens:   tokens,
	})
	issuer := NewAppTokenIssuer(service, tokens, &access.Policy{
		Objects: fixedObjects{},
		Extensions: fixedDeclarations{
			apps:  map[string]string{"shop": "https://shop.example.test"},
			reads: []access.DeclaredRead{{Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}}}},
		},
	})
	server := httptest.NewServer(NewAPIWithAppTokens(service, tokens, issuer).Handler(nil))
	t.Cleanup(server.Close)
	return service, store, server
}

// rawBodyCall sends one request with a literal body.
func rawBodyCall(t *testing.T, base, method, path, token string, body []byte) (int, map[string]any) {
	t.Helper()
	request, err := http.NewRequest(method, base+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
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

// TestRequestBodies__every_write_endpoint_refuses_malformed_json keeps a broken
// body from reaching the account layer on any route.
func TestRequestBodies__every_write_endpoint_refuses_malformed_json(t *testing.T) {
	service, _, server := openWriteSurface(t)
	ownerName, ownerPassword := bootstrapOwner(t, service)
	token := signIn(t, server.URL, ownerName, ownerPassword)

	routes := []struct {
		method string
		path   string
		token  string
	}{
		{http.MethodPost, loginPath, ""},
		{http.MethodPut, passwordPath, token},
		{http.MethodPost, "/api/v1/accounts", token},
		{http.MethodPut, "/api/v1/accounts/alice", token},
		{http.MethodPut, "/api/v1/preferences/demo.dock/view", token},
		{http.MethodPost, windowTokenPath, token},
	}
	for _, route := range routes {
		status, body := rawBodyCall(t, server.URL, route.method, route.path, route.token, []byte(`{"broken":`))
		if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidRequest {
			t.Fatalf("%s %s with a broken body = %d %v, want 400 invalid_request", route.method, route.path, status, body)
		}
	}
}

// TestRequestBody__over_the_size_bound_is_refused keeps one request from
// reading an unbounded body.
func TestRequestBody__over_the_size_bound_is_refused(t *testing.T) {
	_, _, server := openWriteSurface(t)
	status, body := rawBodyCall(t, server.URL, http.MethodPost, loginPath, "",
		bytes.Repeat([]byte("a"), maxBodyBytes+1))
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidRequest {
		t.Fatalf("an oversized body = %d %v, want 400 invalid_request", status, body)
	}
}

// TestAuthorizerDecide__judges_a_session_through_the_policy is C-59's seam for
// a console session: a permitted read passes, a visibility refusal travels as
// hidden, and a role refusal is permission denied.
func TestAuthorizerDecide__judges_a_session_through_the_policy(t *testing.T) {
	declarations := fixedDeclarations{
		reads: []access.DeclaredRead{{Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}}}},
	}
	objects := fixedObjects{applications: []map[string]any{applicationObject("shop-app", "owner")}}
	authorizer := Authorizer{Policy: &access.Policy{Objects: objects, Extensions: declarations}}
	shopRef := controlplane.ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop-app"}

	memberContext := withSession(context.Background(), Session{Username: "member", Role: write.RoleMember})
	if _, err := (Authorizer{}).Decide(memberContext, controlplane.Request{Verb: controlplane.VerbCreate, Ref: shopRef}); err != nil {
		t.Fatalf("a Member write without a policy = %v, want it allowed", err)
	}

	ownerContext := withSession(context.Background(), Session{Username: "owner", Role: write.RoleOwner})
	grant, err := authorizer.Decide(ownerContext, controlplane.Request{Verb: controlplane.VerbRead, Ref: shopRef})
	if err != nil {
		t.Fatalf("the Owner's read = %v", err)
	}
	if grant.Actor != "owner" {
		t.Fatalf("grant actor = %q, want owner", grant.Actor)
	}

	guestContext := withSession(context.Background(), Session{Username: "guest", Role: write.RoleGuest})
	if _, err := authorizer.Decide(guestContext, controlplane.Request{
		Verb: controlplane.VerbRead, Ref: shopRef, Object: applicationObject("shop-app", "owner"),
	}); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("a Guest read of an application that excludes guests = %v, want hidden", err)
	}
	if _, err := authorizer.Decide(guestContext, controlplane.Request{
		Verb: controlplane.VerbCreate, Ref: shopRef, Object: applicationObject("shop-app", "guest"),
	}); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("a Guest write = %v, want permission denied", err)
	}
}

// TestAuthorizerDecide__keepsUnavailableWhenThePolicyCannotRead covers
// KOSD-C-53: an unreadable ownership source stays an unavailable judgement so
// a row can report the target's write right as unknown instead of denied.
func TestAuthorizerDecide__keepsUnavailableWhenThePolicyCannotRead(t *testing.T) {
	objects := fixedObjects{getErr: errors.New("the API server is unreachable")}
	authorizer := Authorizer{Policy: &access.Policy{Objects: objects}}
	memberContext := withSession(context.Background(), Session{Username: "member", Role: write.RoleMember})
	ref := controlplane.ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop-app"}
	application := applicationObject("shop-app", "member")
	application["spec"].(map[string]any)["volumes"] = []any{"data"}
	_, err := authorizer.Decide(memberContext, controlplane.Request{
		Verb: controlplane.VerbUpdate, Ref: ref, Object: application, Current: application,
	})
	if !errors.Is(err, controlplane.ErrUnavailable) {
		t.Fatalf("a policy read failure = %v, want unavailable", err)
	}
}

// brokenReader fails the first read, which is what a client that disconnects
// mid-body looks like to the handler.
type brokenReader struct{}

// Read implements io.Reader.
func (brokenReader) Read([]byte) (int, error) { return 0, errors.New("broken pipe") }

// TestRequestBody__an_unreadable_body_is_refused keeps a failed read from being
// handled as a request with no fields.
func TestRequestBody__an_unreadable_body_is_refused(t *testing.T) {
	service, _ := newTestService(t, &fakeOwned{})
	handler := NewAPI(service).Handler(nil)
	request := httptest.NewRequest(http.MethodPost, loginPath, brokenReader{})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("an unreadable body = %d %q, want 400", recorder.Code, recorder.Body.String())
	}
	decoded := map[string]any{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode the answer %q: %v", recorder.Body.String(), err)
	}
	if code := failureCodeOf(t, decoded); code != controlplane.CodeInvalidRequest {
		t.Fatalf("unreadable body code = %q, want %q", code, controlplane.CodeInvalidRequest)
	}
}
