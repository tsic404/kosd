package identity

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/write"
)

func rawCall(t *testing.T, client *http.Client, method, url string, body any, headers map[string]string) (*http.Response, map[string]any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode request: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read answer: %v", err)
	}
	decoded := map[string]any{}
	if len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, &decoded); err != nil {
			t.Fatalf("decode answer %q: %v", payload, err)
		}
	}
	return response, decoded
}

// TestConsoleCookie__issuedOnlyWhenConfiguredAndMatchesTheFrozenShape covers
// KOSD-C-136 / KOSD-C-137: the cookie is a second opaque reference to the same
// session, is issued only with a configured origin, and logout clears it with
// the __Host- attributes.
func TestConsoleCookie__issuedOnlyWhenConfiguredAndMatchesTheFrozenShape(t *testing.T) {
	ctx := context.Background()
	service, _, _, base := startAPI(t, &fakeOwned{objects: map[string][]OwnedObject{}})

	// Unconfigured: login succeeds with a bearer token and no cookie.
	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	response, body := rawCall(t, http.DefaultClient, http.MethodPost, base+loginPath, map[string]any{
		"username": "owner", "password": bootstrap.OneTimePassword,
	}, nil)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("unconfigured login = %d %v", response.StatusCode, body)
	}
	if values := response.Header.Values("Set-Cookie"); len(values) != 0 {
		t.Fatalf("unconfigured login Set-Cookie = %v, want none", values)
	}
	token, _ := body["token"].(string)
	if token == "" {
		t.Fatal("unconfigured login returned no bearer token")
	}

	// Configured: login issues the frozen cookie alongside the unchanged token.
	service.consoleSessions = true
	response, body = rawCall(t, http.DefaultClient, http.MethodPost, base+loginPath, map[string]any{
		"username": "owner", "password": bootstrap.OneTimePassword,
	}, nil)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("configured login = %d %v", response.StatusCode, body)
	}
	loginToken, _ := body["token"].(string)
	if loginToken == "" {
		t.Fatal("configured login changed the token response")
	}
	cookies := response.Header.Values("Set-Cookie")
	if len(cookies) != 1 {
		t.Fatalf("configured login Set-Cookie = %v, want one cookie", cookies)
	}
	prefix := ConsoleSessionCookieName + "="
	if !strings.HasPrefix(cookies[0], prefix) {
		t.Fatalf("Set-Cookie = %q, want the %s prefix", cookies[0], prefix)
	}
	value := strings.TrimSuffix(strings.TrimPrefix(cookies[0], prefix),
		"; Path=/; Secure; HttpOnly; SameSite=Strict")
	if cookies[0] != prefix+value+"; Path=/; Secure; HttpOnly; SameSite=Strict" {
		t.Fatalf("Set-Cookie = %q, want the exact frozen attributes", cookies[0])
	}
	if len(value) != consoleCookieLength || strings.ContainsAny(value, "=+/") {
		t.Fatalf("cookie value %q is not 43-character unpadded base64url", value)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil || len(raw) != consoleCookieBytes {
		t.Fatalf("cookie value %q decodes to %d bytes (%v), want 32", value, len(raw), err)
	}
	if value == loginToken {
		t.Fatal("the console cookie repeated the bearer token")
	}

	// The same cookie resolves to the same KOSD-C-63 session and account ID.
	session, err := service.AuthenticateCookie(ctx, value)
	if err != nil {
		t.Fatalf("AuthenticateCookie: %v", err)
	}
	if session.Username != "owner" || session.AccountID == "" || session.AccountID != serviceSessionAccountID(t, service, loginToken) {
		t.Fatalf("cookie session = %+v, want the login session's account", session)
	}
	if _, err := service.AuthenticateCookie(ctx, loginToken); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("AuthenticateCookie(token) = %v, want unauthenticated", err)
	}

	// A failed login issues no cookie.
	response, _ = rawCall(t, http.DefaultClient, http.MethodPost, base+loginPath, map[string]any{
		"username": "owner", "password": "wrong-password",
	}, nil)
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("failed login = %d, want 401", response.StatusCode)
	}
	if values := response.Header.Values("Set-Cookie"); len(values) != 0 {
		t.Fatalf("failed login Set-Cookie = %v, want none", values)
	}

	// Logout clears the same host-only cookie and ends the session.
	response, _ = rawCall(t, http.DefaultClient, http.MethodPost, base+logoutPath, nil, map[string]string{
		"Authorization": "Bearer " + loginToken,
	})
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("logout = %d, want 204", response.StatusCode)
	}
	clear := response.Header.Values("Set-Cookie")
	if len(clear) != 1 || clear[0] != ConsoleSessionCookieName+"=; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=0" {
		t.Fatalf("logout Set-Cookie = %v, want the exact clearing header", clear)
	}
	if _, err := service.AuthenticateCookie(ctx, value); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("cookie after logout = %v, want unauthenticated", err)
	}
}

func serviceSessionAccountID(t *testing.T, service *Service, token string) string {
	t.Helper()
	session, err := service.Authenticate(context.Background(), token)
	if err != nil {
		t.Fatalf("Authenticate(%q): %v", token, err)
	}
	return session.AccountID
}

// TestConsoleCookie__extractRejectsDuplicatesAndMalformedValues covers the
// single-value, canonical-encoding rule of KOSD-C-136.
func TestConsoleCookie__extractRejectsDuplicatesAndMalformedValues(t *testing.T) {
	valid, _, err := newConsoleCookie()
	if err != nil {
		t.Fatalf("newConsoleCookie: %v", err)
	}
	cases := []struct {
		name    string
		headers []string
		wantOK  bool
	}{
		{"missing", nil, false},
		{"single", []string{ConsoleSessionCookieName + "=" + valid}, true},
		{"with other cookies", []string{"theme=dark; " + ConsoleSessionCookieName + "=" + valid + "; locale=zh"}, true},
		{"duplicate in one header", []string{ConsoleSessionCookieName + "=" + valid + "; " + ConsoleSessionCookieName + "=" + valid}, false},
		{"duplicate across headers", []string{ConsoleSessionCookieName + "=" + valid, ConsoleSessionCookieName + "=" + valid}, false},
		{"padded", []string{ConsoleSessionCookieName + "=" + valid + "="}, false},
		{"short", []string{ConsoleSessionCookieName + "=" + valid[:42]}, false},
		{"standard alphabet", []string{ConsoleSessionCookieName + "=" + strings.Repeat("+", 43)}, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", nil)
			for _, header := range testCase.headers {
				request.Header.Add("Cookie", header)
			}
			got, ok := ExtractConsoleSessionCookie(request)
			if ok != testCase.wantOK {
				t.Fatalf("ExtractConsoleSessionCookie = %q, %v; want ok=%v", got, ok, testCase.wantOK)
			}
			if ok && got != valid {
				t.Fatalf("ExtractConsoleSessionCookie = %q, want %q", got, valid)
			}
		})
	}
	if _, ok := consoleCookieHash("not-a-canonical-value"); ok {
		t.Fatal("consoleCookieHash accepted a malformed value")
	}
}

// TestConsoleCookie__sharesLifecycleWithBearerSessionAndKeepsAccountIDImmutable
// covers KOSD-C-136 / KOSD-C-139: idle and absolute expiry, password change,
// disable and delete invalidate the cookie and bearer together, while
// role/password/disable transitions never change an account's immutable
// accountId and a same-name recreated account receives a fresh accountId.
func TestConsoleCookie__sharesLifecycleWithBearerSessionAndKeepsAccountIDImmutable(t *testing.T) {
	ctx := context.Background()
	service, clock, store, _ := startAPI(t, &fakeOwned{objects: map[string][]OwnedObject{}})
	service.consoleSessions = true

	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	ownerLogin, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil || ownerLogin.Cookie == "" {
		t.Fatalf("login owner = %+v, %v; want a session cookie", ownerLogin, err)
	}
	if err := service.ChangePassword(ctx, ownerLogin.Token, bootstrap.OneTimePassword, "OwnerPass1234!"); err != nil {
		t.Fatalf("change owner password: %v", err)
	}
	ownerSession, err := service.Authenticate(ctx, ownerLogin.Token)
	if err != nil {
		t.Fatalf("authenticate owner: %v", err)
	}
	created, err := service.CreateAccount(ctx, ownerSession, NewAccount{Username: "alice", Role: write.RoleOwner})
	if err != nil {
		t.Fatalf("create alice: %v", err)
	}

	// Idle timeout (12h) expires cookie and bearer together.
	first, err := service.Login(ctx, "alice", created.OneTimePassword)
	if err != nil || first.Cookie == "" {
		t.Fatalf("first alice login = %+v, %v; want a session cookie", first, err)
	}
	if err := service.ChangePassword(ctx, first.Token, created.OneTimePassword, "AlicePass1234!"); err != nil {
		t.Fatalf("change alice password: %v", err)
	}
	aliceAccountID := first.Session.AccountID
	if aliceAccountID == "" {
		t.Fatal("alice received no immutable accountId")
	}
	clock.Advance(SessionIdleTimeout)
	if _, err := service.AuthenticateCookie(ctx, first.Cookie); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("cookie at idle expiry = %v, want unauthenticated", err)
	}
	if _, err := service.Authenticate(ctx, first.Token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("bearer at idle expiry = %v, want unauthenticated", err)
	}

	// Absolute timeout (7d) expires the session even with continuous activity.
	second, err := service.Login(ctx, "alice", "AlicePass1234!")
	if err != nil {
		t.Fatalf("second alice login: %v", err)
	}
	for step := 0; step < 20; step++ {
		clock.Advance(8 * time.Hour)
		if _, err := service.AuthenticateCookie(ctx, second.Cookie); err != nil {
			t.Fatalf("active cookie at step %d: %v", step, err)
		}
		if second.Session.AccountID != aliceAccountID {
			t.Fatalf("step %d accountId = %q, want %q", step, second.Session.AccountID, aliceAccountID)
		}
	}
	clock.Advance(8 * time.Hour)
	if _, err := service.AuthenticateCookie(ctx, second.Cookie); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("cookie past absolute expiry = %v, want unauthenticated", err)
	}
	if _, err := service.Authenticate(ctx, second.Token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("bearer past absolute expiry = %v, want unauthenticated", err)
	}

	// Password change revokes other sessions' cookies while keeping the current
	// session alive and keeping accountId unchanged.
	sessionA, err := service.Login(ctx, "alice", "AlicePass1234!")
	if err != nil {
		t.Fatalf("session A: %v", err)
	}
	sessionB, err := service.Login(ctx, "alice", "AlicePass1234!")
	if err != nil {
		t.Fatalf("session B: %v", err)
	}
	if err := service.ChangePassword(ctx, sessionA.Token, "AlicePass1234!", "alice-next-pw"); err != nil {
		t.Fatalf("change password on A: %v", err)
	}
	if _, err := service.AuthenticateCookie(ctx, sessionB.Cookie); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("other session cookie after password change = %v, want unauthenticated", err)
	}
	if current, err := service.AuthenticateCookie(ctx, sessionA.Cookie); err != nil || current.AccountID != aliceAccountID {
		t.Fatalf("current session cookie after password change = %+v, %v; want accountId %s", current, err, aliceAccountID)
	}

	// Disable invalidates active cookies; re-enable preserves the same accountId.
	freshOwner, err := service.Login(ctx, "owner", "OwnerPass1234!")
	if err != nil {
		t.Fatalf("fresh owner login: %v", err)
	}
	disabled := true
	if _, err := service.UpdateAccount(ctx, freshOwner.Session, "alice", AccountChange{Disabled: &disabled}); err != nil {
		t.Fatalf("disable alice: %v", err)
	}
	if _, err := service.AuthenticateCookie(ctx, sessionA.Cookie); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("cookie after disable = %v, want unauthenticated", err)
	}
	disabled = false
	if _, err := service.UpdateAccount(ctx, freshOwner.Session, "alice", AccountChange{Disabled: &disabled}); err != nil {
		t.Fatalf("re-enable alice: %v", err)
	}
	reEnabled, err := service.Login(ctx, "alice", "alice-next-pw")
	if err != nil {
		t.Fatalf("login after re-enable: %v", err)
	}
	if reEnabled.Session.AccountID != aliceAccountID {
		t.Fatalf("re-enabled accountId = %s, want unchanged %s", reEnabled.Session.AccountID, aliceAccountID)
	}

	// Role change preserves accountId and takes effect on the next cookie auth.
	member := write.RoleMember
	if _, err := service.UpdateAccount(ctx, freshOwner.Session, "alice", AccountChange{Role: &member}); err != nil {
		t.Fatalf("change role: %v", err)
	}
	roleChecked, err := service.AuthenticateCookie(ctx, reEnabled.Cookie)
	if err != nil || roleChecked.Role != write.RoleMember || roleChecked.AccountID != aliceAccountID {
		t.Fatalf("cookie after role change = %+v, %v; want Member with %s", roleChecked, err, aliceAccountID)
	}

	// Delete revokes the cookie; recreating the same username mints a distinct
	// immutable accountId.
	if err := service.DeleteAccount(ctx, freshOwner.Session, "alice"); err != nil {
		t.Fatalf("delete alice: %v", err)
	}
	if _, err := service.AuthenticateCookie(ctx, reEnabled.Cookie); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("cookie after delete = %v, want unauthenticated", err)
	}
	recreated, err := service.CreateAccount(ctx, freshOwner.Session, NewAccount{Username: "alice", Role: write.RoleOwner})
	if err != nil || recreated.Account.Username != "alice" {
		t.Fatalf("recreate alice = %+v, %v", recreated, err)
	}
	recreatedUser, err := store.UserByName(ctx, "alice")
	if err != nil {
		t.Fatalf("read recreated alice: %v", err)
	}
	if recreatedUser.AccountID == "" || recreatedUser.AccountID == aliceAccountID {
		t.Fatalf("recreated accountId = %q, want a new immutable ID distinct from %q", recreatedUser.AccountID, aliceAccountID)
	}
}

// TestConsoleOrigin__canonicalConfigValues covers KOSD-C-137's canonical
// HTTPS-origin grammar.
func TestConsoleOrigin__canonicalConfigValues(t *testing.T) {
	valid := map[string]string{
		"":                             "",
		"https://console.example":      "https://console.example",
		"https://console.example:8443": "https://console.example:8443",
		"https://127.0.0.1:8443":       "https://127.0.0.1:8443",
		"https://[::1]:8443":           "https://[::1]:8443",
	}
	for raw, want := range valid {
		got, err := ParseConsoleOrigin(raw)
		if err != nil || got != want {
			t.Fatalf("ParseConsoleOrigin(%q) = %q, %v; want %q", raw, got, err, want)
		}
	}
	invalid := []string{
		" ",
		" http://console.example",
		"http://console.example",
		"HTTPS://console.example",
		"https://CONSOLE.example",
		"https://console.example/",
		"https://console.example/path",
		"https://console.example?x=1",
		"https://console.example#fragment",
		"https://user@console.example",
		"https://console.example:443",
		"https://console.example:08443",
		"https://console.example:70000",
		"https://console.example, https://other.example",
		"https://*.example",
	}
	for _, raw := range invalid {
		if got, err := ParseConsoleOrigin(raw); err == nil {
			t.Fatalf("ParseConsoleOrigin(%q) = %q, want refusal", raw, got)
		}
	}
}
