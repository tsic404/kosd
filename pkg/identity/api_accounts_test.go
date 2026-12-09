package identity

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// startAccountAPI serves the account routes over a private database with an
// audit trail, so a case can read the records a refused write left behind.
func startAccountAPI(t *testing.T, preferences PreferenceSchemas) (*Service, *Store, string) {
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
	service := New(store, Config{
		Now:         clock.Now,
		Owned:       &fakeOwned{objects: map[string][]OwnedObject{}},
		Preferences: preferences,
		Auditor:     AuditTrail{Store: store},
	})
	server := httptest.NewServer(NewAPI(service).Handler(nil))
	t.Cleanup(server.Close)
	return service, store, server.URL
}

// TestAccountSurface__owner_manages_accounts_and_other_roles_are_refused covers
// KOSD-TC-118 / KOSD-AC-58's account administration: the Owner lists and
// creates accounts, every malformed or conflicting write is refused with its
// own code, and a Member reads no account list.
func TestAccountSurface__owner_manages_accounts_and_other_roles_are_refused(t *testing.T) {
	service, _, base := startAccountAPI(t, nil)
	ownerName, ownerPassword := bootstrapOwner(t, service)
	ownerToken := signIn(t, base, ownerName, ownerPassword)

	status, body := apiCall(t, base, http.MethodGet, "/api/v1/accounts", nil, ownerToken)
	if status != http.StatusOK {
		t.Fatalf("list accounts = %d %v, want 200", status, body)
	}
	items, _ := body["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("accounts = %v, want only the Owner", body["items"])
	}
	if item, _ := items[0].(map[string]any); item["username"] != ownerName || item["role"] != string(write.RoleOwner) {
		t.Fatalf("listed account = %v, want the Owner", items[0])
	}

	// A role outside the model is refused before the write.
	status, body = apiCall(t, base, http.MethodPost, "/api/v1/accounts", map[string]any{
		"username": "alice", "role": "Wizard",
	}, ownerToken)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("create with an unknown role = %d %v, want 400 invalid_field", status, body)
	}

	status, body = apiCall(t, base, http.MethodPost, "/api/v1/accounts", map[string]any{
		"username": "alice", "role": string(write.RoleMember),
	}, ownerToken)
	if status != http.StatusCreated {
		t.Fatalf("create alice = %d %v, want 201", status, body)
	}
	oneTime, _ := body["oneTimePassword"].(string)
	if oneTime == "" {
		t.Fatalf("create alice returned no one-time password: %v", body)
	}
	status, body = apiCall(t, base, http.MethodPost, "/api/v1/accounts", map[string]any{
		"username": "alice", "role": string(write.RoleMember),
	}, ownerToken)
	if status != http.StatusConflict || failureCodeOf(t, body) != controlplane.CodeAccountExists {
		t.Fatalf("create an existing name = %d %v, want 409 account_exists", status, body)
	}
	status, body = apiCall(t, base, http.MethodPost, "/api/v1/accounts", map[string]any{
		"username": strings.Repeat("a", MaxUsernameLength+1), "role": string(write.RoleMember),
	}, ownerToken)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("create an overlong name = %d %v, want 400 invalid_field", status, body)
	}

	// The Member signs in and is refused the account surface.
	aliceToken := signIn(t, base, "alice", oneTime)
	if status, body := apiCall(t, base, http.MethodPut, passwordPath, map[string]any{
		"currentPassword": oneTime, "newPassword": "alice-password",
	}, aliceToken); status != http.StatusNoContent {
		t.Fatalf("first password change = %d %v, want 204", status, body)
	}
	aliceToken = signIn(t, base, "alice", "alice-password")
	status, body = apiCall(t, base, http.MethodGet, "/api/v1/accounts", nil, aliceToken)
	if status != http.StatusForbidden || failureCodeOf(t, body) != controlplane.CodePermissionDenied {
		t.Fatalf("a Member's account list = %d %v, want 403 permission_denied", status, body)
	}

	// An invalid role change and an account that does not exist each answer
	// their own code.
	status, body = apiCall(t, base, http.MethodPut, "/api/v1/accounts/alice", map[string]any{
		"role": "Wizard",
	}, ownerToken)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("update with an unknown role = %d %v, want 400 invalid_field", status, body)
	}
	status, body = apiCall(t, base, http.MethodPut, "/api/v1/accounts/ghost", map[string]any{
		"disabled": true,
	}, ownerToken)
	if status != http.StatusNotFound || failureCodeOf(t, body) != controlplane.CodeNotFound {
		t.Fatalf("update a missing account = %d %v, want 404 not_found", status, body)
	}
	status, body = apiCall(t, base, http.MethodDelete, "/api/v1/accounts/ghost", nil, ownerToken)
	if status != http.StatusNotFound || failureCodeOf(t, body) != controlplane.CodeNotFound {
		t.Fatalf("delete a missing account = %d %v, want 404 not_found", status, body)
	}
	// A name the audit record cannot carry is refused before the write, on both
	// account routes that target one.
	unrecordable := strings.Repeat("a", controlplane.MaxRecordNameLength+1)
	status, body = apiCall(t, base, http.MethodPut, "/api/v1/accounts/"+unrecordable, map[string]any{
		"disabled": true,
	}, ownerToken)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("update with an unrecordable name = %d %v, want 400 invalid_field", status, body)
	}
	status, body = apiCall(t, base, http.MethodDelete, "/api/v1/accounts/"+unrecordable, nil, ownerToken)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("delete with an unrecordable name = %d %v, want 400 invalid_field", status, body)
	}

	// The delete that succeeds takes the account's sessions with it.
	if status, body := apiCall(t, base, http.MethodDelete, "/api/v1/accounts/alice", nil, ownerToken); status != http.StatusNoContent {
		t.Fatalf("delete alice = %d %v, want 204", status, body)
	}
	if status, _ := apiCall(t, base, http.MethodGet, sessionPath, nil, aliceToken); status != http.StatusUnauthorized {
		t.Fatalf("the deleted account's session = %d, want 401", status)
	}
}

// TestChangePasswordRefusal__records_the_attempt_and_keeps_the_session covers
// KOSD-TC-118 / KOSD-AC-58's password rule and C-14's trail: a wrong current
// password is refused with the validation code, the refusal is recorded, and the
// session and password stay usable.
func TestChangePasswordRefusal__records_the_attempt_and_keeps_the_session(t *testing.T) {
	service, store, base := startAccountAPI(t, nil)
	ownerName, ownerPassword := bootstrapOwner(t, service)
	token := signIn(t, base, ownerName, ownerPassword)
	ctx := context.Background()

	status, body := apiCall(t, base, http.MethodPut, passwordPath, map[string]any{
		"currentPassword": "wrong-password", "newPassword": "owner-next-password",
	}, token)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("change with a wrong current password = %d %v, want 400 invalid_field", status, body)
	}

	entries, err := store.AuditEntries(ctx, 20)
	if err != nil {
		t.Fatalf("read the audit trail: %v", err)
	}
	found := false
	for _, entry := range entries {
		if entry.Object == "kos.tsic.top/Account/"+ownerName && entry.Verb == "update" &&
			entry.Result == controlplane.ResultRejected {
			found = true
		}
	}
	if !found {
		t.Fatalf("the refused change left no rejected record: %+v", entries)
	}
	if status, _ := apiCall(t, base, http.MethodGet, sessionPath, nil, token); status != http.StatusOK {
		t.Fatalf("the session after a refused change = %d, want 200", status)
	}
	if signIn(t, base, ownerName, ownerPassword) == "" {
		t.Fatal("the old password stopped working after a refused change")
	}

	// A new password outside the length bound is refused as a validation failure.
	status, body = apiCall(t, base, http.MethodPut, passwordPath, map[string]any{
		"currentPassword": ownerPassword, "newPassword": "short",
	}, token)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("change to a short password = %d %v, want 400 invalid_field", status, body)
	}
}

// TestPreferenceSurface__declared_domain_round_trip_and_refusals covers C-27 on
// the HTTP surface: a declared key round-trips, an undeclared key is a
// validation failure and a domain no active extension declares is not found.
func TestPreferenceSurface__declared_domain_round_trip_and_refusals(t *testing.T) {
	service, _, base := startAccountAPI(t, schemaSet{"demo.dock": {"view"}})
	ownerName, ownerPassword := bootstrapOwner(t, service)
	token := signIn(t, base, ownerName, ownerPassword)

	status, body := apiCall(t, base, http.MethodPut, "/api/v1/preferences/demo.dock/view", map[string]any{
		"value": "grid",
	}, token)
	if status != http.StatusNoContent {
		t.Fatalf("write a declared preference = %d %v, want 204", status, body)
	}
	status, body = apiCall(t, base, http.MethodGet, "/api/v1/preferences/demo.dock", nil, token)
	if status != http.StatusOK {
		t.Fatalf("read preferences = %d %v, want 200", status, body)
	}
	if body["extension"] != "demo.dock" {
		t.Fatalf("preference domain = %v, want demo.dock", body["extension"])
	}
	items, _ := body["items"].(map[string]any)
	if items["view"] != "grid" {
		t.Fatalf("items = %v, want view=grid", body["items"])
	}

	status, body = apiCall(t, base, http.MethodPut, "/api/v1/preferences/demo.dock/undeclared", map[string]any{
		"value": "x",
	}, token)
	if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidField {
		t.Fatalf("write an undeclared key = %d %v, want 400 invalid_field", status, body)
	}
	status, body = apiCall(t, base, http.MethodGet, "/api/v1/preferences/other.dock", nil, token)
	if status != http.StatusNotFound || failureCodeOf(t, body) != controlplane.CodeNotFound {
		t.Fatalf("read an undeclared domain = %d %v, want 404 not_found", status, body)
	}
}

// TestRequestBody__empty_unknown_or_wrong_shape_is_refused keeps a malformed
// body from reaching the account layer.
func TestRequestBody__empty_unknown_or_wrong_shape_is_refused(t *testing.T) {
	_, _, base := startAccountAPI(t, nil)
	for _, call := range []struct {
		label string
		body  any
	}{
		{"an empty body", nil},
		{"an unknown field", map[string]any{"username": "owner", "password": "x", "extra": true}},
		{"a non-object body", "owner-password"},
	} {
		status, body := apiCall(t, base, http.MethodPost, loginPath, call.body, "")
		if status != http.StatusBadRequest || failureCodeOf(t, body) != controlplane.CodeInvalidRequest {
			t.Fatalf("%s = %d %v, want 400 invalid_request", call.label, status, body)
		}
	}
}

// TestTerminalRoute__a_missing_session_answers_in_the_terminal_vocabulary
// covers KOSD-C-91's seam: the terminal surface names an absent console session
// in its own code, while the account surface keeps the account code.
func TestTerminalRoute__a_missing_session_answers_in_the_terminal_vocabulary(t *testing.T) {
	_, _, base := startAccountAPI(t, nil)
	status, body := apiCall(t, base, http.MethodGet, "/api/v1/terminal/sessions", nil, "")
	if status != http.StatusUnauthorized || failureCodeOf(t, body) != controlplane.CodeTerminalUnauthenticated {
		t.Fatalf("a terminal read without a session = %d %v, want the terminal refusal", status, body)
	}
	status, body = apiCall(t, base, http.MethodGet, sessionPath, nil, "")
	if status != http.StatusUnauthorized || failureCodeOf(t, body) != controlplane.CodeUnauthenticated {
		t.Fatalf("the session read without a session = %d %v, want 401 unauthenticated", status, body)
	}
	if status, _ := apiCall(t, base, http.MethodPost, logoutPath, nil, ""); status != http.StatusUnauthorized {
		t.Fatalf("logout without a session = %d, want 401", status)
	}
}
