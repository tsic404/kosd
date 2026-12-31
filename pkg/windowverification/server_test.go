package windowverification

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/apptoken"
)

// testApproval is one four-value approval plus the resolved backend identity
// the installation identity verified before approving it (KOSD-C-131).
func testApproval() ApprovalInput {
	return ApprovalInput{
		Install:              "kos-system",
		EnableID:             "enable-1",
		SystemComponentUID:   "component-uid",
		PackageDigest:        "sha256:package",
		AppID:                "kos-filemanager",
		ApplicationUID:       "application-uid",
		ApplicationNamespace: "team",
		ApplicationName:      "kos-filemanager",
		ServiceAccount:       "kos-filemanager",
		ServiceAccountUID:    "service-account-uid",
	}
}

func testAuthority(t *testing.T) Certificate {
	t.Helper()
	authority, err := EnsureAuthority(nil)
	if err != nil {
		t.Fatalf("authority: %v", err)
	}
	return Certificate{CertPEM: authority.CertificatePEM(), KeyPEM: authority.KeyPEM()}
}

// testApprovedBackend returns the parsed client certificate and the
// registration granting it its scope.
func testApprovedBackend(t *testing.T, input ApprovalInput) (*x509.Certificate, Binding) {
	t.Helper()
	authority := testAuthority(t)
	bindings, client, _, err := Approve(nil, authority, input)
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	block, _ := pem.Decode(client.CertPEM)
	if block == nil {
		t.Fatal("client certificate is not PEM")
	}
	parsed, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse client certificate: %v", err)
	}
	return parsed, bindings[0]
}

type staticBindings []Binding

func (s staticBindings) Bindings(context.Context) ([]Binding, error) { return []Binding(s), nil }

type failingBindings struct{}

func (failingBindings) Bindings(context.Context) ([]Binding, error) {
	return nil, errors.New("apiserver unavailable")
}

type staticClaims map[string]Claim

func (s staticClaims) Claims(context.Context) (map[string]Claim, error) {
	return map[string]Claim(s), nil
}

type failingClaims struct{}

func (failingClaims) Claims(context.Context) (map[string]Claim, error) {
	return nil, errors.New("claims unavailable")
}

type tokenVerifier struct {
	tokens map[string]apptoken.Binding
	err    error
}

func (v tokenVerifier) Verify(_ context.Context, value string) (apptoken.Binding, error) {
	if v.err != nil {
		return apptoken.Binding{}, v.err
	}
	binding, found := v.tokens[value]
	if !found {
		return apptoken.Binding{}, apptoken.ErrInvalid
	}
	return binding, nil
}

func activeClaims(input ApprovalInput) map[string]Claim {
	return map[string]Claim{
		"host": {
			ComponentUID:  input.SystemComponentUID,
			PackageDigest: input.PackageDigest,
			AppID:         input.AppID,
			State:         "active",
			Binding: &struct {
				ApplicationUID string `json:"applicationUID"`
			}{ApplicationUID: input.ApplicationUID},
		},
	}
}

func verificationRequest(peer *x509.Certificate, token string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, Path, nil)
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if peer != nil {
		request.TLS = &tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{peer},
			VerifiedChains:   [][]*x509.Certificate{{peer}},
		}
	}
	return request
}

func serveRequest(t *testing.T, handler *Handler, request *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func refusalCode(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var body ErrorBody
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode refusal %q: %v", recorder.Body.String(), err)
	}
	return body.Code
}

func validHandler(input ApprovalInput, binding Binding, tokens map[string]apptoken.Binding) *Handler {
	return &Handler{
		Bindings: staticBindings{binding},
		Claims:   staticClaims(activeClaims(input)),
		Tokens:   tokenVerifier{tokens: tokens},
	}
}

// KOSD-TC-234: a currently approved backend with a live token of its own
// scope learns only the account and window of that token (KOSD-C-131).
func TestHandlerReportsTheAccountAndWindowOfAnApprovedToken(t *testing.T) {
	input := testApproval()
	peer, binding := testApprovedBackend(t, input)
	tokens := map[string]apptoken.Binding{
		"token-a": {
			AppID:    input.AppID,
			Instance: input.SystemComponentUID,
			Account:  "alice",
			WindowID: "window-1",
		},
	}
	recorder := serveRequest(t, validHandler(input, binding, tokens), verificationRequest(peer, "token-a"))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if len(body) != 2 || body["account"] != "alice" || body["windowId"] != "window-1" {
		t.Fatalf("body = %v, want only account and windowId", body)
	}
	if strings.Contains(recorder.Body.String(), "token-a") {
		t.Fatal("the response echoes the requested token")
	}
}

// KOSD-TC-234: the registration is checked against the installation's
// current document, and a certificate that lost its approval or never had
// one gets no session data (KOSD-C-131).
func TestHandlerRefusesCallersWithoutAnEffectiveApproval(t *testing.T) {
	input := testApproval()
	peer, binding := testApprovedBackend(t, input)
	tokens := map[string]apptoken.Binding{
		"token-a": {AppID: input.AppID, Instance: input.SystemComponentUID, Account: "alice", WindowID: "window-1"},
	}
	otherPeer, _ := testApprovedBackend(t, input)

	revoked := binding
	revoked.Enabled = false

	cases := map[string]struct {
		handler *Handler
		peer    *x509.Certificate
		status  int
	}{
		"no client certificate": {
			handler: validHandler(input, binding, tokens),
			status:  http.StatusForbidden,
		},
		"unregistered certificate": {
			handler: &Handler{Bindings: staticBindings{binding}, Claims: staticClaims(activeClaims(input)), Tokens: tokenVerifier{tokens: tokens}},
			peer:    otherPeer,
			status:  http.StatusForbidden,
		},
		"revoked registration": {
			handler: &Handler{Bindings: staticBindings{revoked}, Claims: staticClaims(activeClaims(input)), Tokens: tokenVerifier{tokens: tokens}},
			peer:    peer,
			status:  http.StatusForbidden,
		},
		"registration document missing": {
			handler: &Handler{Bindings: failingBindings{}, Claims: staticClaims(activeClaims(input)), Tokens: tokenVerifier{tokens: tokens}},
			peer:    peer,
			status:  http.StatusServiceUnavailable,
		},
	}
	for name, tc := range cases {
		recorder := serveRequest(t, tc.handler, verificationRequest(tc.peer, "token-a"))
		if recorder.Code != tc.status {
			t.Fatalf("%s: status = %d, want %d: %s", name, recorder.Code, tc.status, recorder.Body.String())
		}
		if strings.Contains(recorder.Body.String(), "alice") || strings.Contains(recorder.Body.String(), "window-1") {
			t.Fatalf("%s: refusal carries session data: %s", name, recorder.Body.String())
		}
	}
}

// KOSD-TC-234: an approval only counts while its four values still name the
// active activation; an unobservable activation cannot be confirmed
// (KOSD-C-131).
func TestHandlerChecksTheApprovalAgainstTheCurrentActivation(t *testing.T) {
	input := testApproval()
	peer, binding := testApprovedBackend(t, input)
	tokens := map[string]apptoken.Binding{
		"token-a": {AppID: input.AppID, Instance: input.SystemComponentUID, Account: "alice", WindowID: "window-1"},
	}
	draining := activeClaims(input)
	claim := draining["host"]
	claim.State = "draining"
	draining["host"] = claim
	otherPackage := activeClaims(input)
	claim = otherPackage["host"]
	claim.PackageDigest = "sha256:upgraded"
	otherPackage["host"] = claim
	otherApplication := activeClaims(input)
	claim = otherApplication["host"]
	claim.Binding = &struct {
		ApplicationUID string `json:"applicationUID"`
	}{ApplicationUID: "replacement-application"}
	otherApplication["host"] = claim
	otherComponent := activeClaims(input)
	claim = otherComponent["host"]
	claim.ComponentUID = "other-component"
	otherComponent["host"] = claim

	cases := map[string]struct {
		claims ClaimSource
		status int
	}{
		"draining activation":    {claims: staticClaims(draining), status: http.StatusForbidden},
		"changed package digest": {claims: staticClaims(otherPackage), status: http.StatusForbidden},
		"replaced application":   {claims: staticClaims(otherApplication), status: http.StatusForbidden},
		"other component":        {claims: staticClaims(otherComponent), status: http.StatusForbidden},
		"unreadable activation":  {claims: failingClaims{}, status: http.StatusServiceUnavailable},
	}
	for name, tc := range cases {
		handler := &Handler{Bindings: staticBindings{binding}, Claims: tc.claims, Tokens: tokenVerifier{tokens: tokens}}
		recorder := serveRequest(t, handler, verificationRequest(peer, "token-a"))
		if recorder.Code != tc.status {
			t.Fatalf("%s: status = %d, want %d: %s", name, recorder.Code, tc.status, recorder.Body.String())
		}
	}
}

// KOSD-TC-234/235: a token the authoritative state rejects, and a token from
// another installation or application, get the same 401; an unreadable token
// state is 503 and never a fallback (KOSD-C-131).
func TestHandlerDistinguishesTokenRejectionFromUnavailability(t *testing.T) {
	input := testApproval()
	peer, binding := testApprovedBackend(t, input)
	unknown := serveRequest(t, validHandler(input, binding, nil), verificationRequest(peer, "unknown-token"))
	if unknown.Code != http.StatusUnauthorized {
		t.Fatalf("unknown token: status = %d, want 401: %s", unknown.Code, unknown.Body.String())
	}
	if code := refusalCode(t, unknown); code != CodeUnauthenticated {
		t.Fatalf("unknown token: code = %q", code)
	}
	foreign := map[string]apptoken.Binding{
		"foreign-token": {
			AppID:    input.AppID,
			Instance: "other-component-uid",
			Account:  "bob",
			WindowID: "window-2",
		},
		"other-app-token": {
			AppID:    "kos-dashboard",
			Instance: input.SystemComponentUID,
			Account:  "bob",
			WindowID: "window-2",
		},
	}
	for _, token := range []string{"foreign-token", "other-app-token"} {
		recorder := serveRequest(t, validHandler(input, binding, foreign), verificationRequest(peer, token))
		if recorder.Code != http.StatusUnauthorized {
			t.Fatalf("%s: status = %d, want 401: %s", token, recorder.Code, recorder.Body.String())
		}
		if code := refusalCode(t, recorder); code != CodeUnauthenticated {
			t.Fatalf("%s: code = %q, want the unknown-token code", token, code)
		}
	}
	unavailable := &Handler{
		Bindings: staticBindings{binding},
		Claims:   staticClaims(activeClaims(input)),
		Tokens:   tokenVerifier{err: apptoken.ErrUnavailable},
	}
	recorder := serveRequest(t, unavailable, verificationRequest(peer, "token-a"))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("unavailable state: status = %d, want 503: %s", recorder.Code, recorder.Body.String())
	}
	if code := refusalCode(t, recorder); code != CodeServiceUnavailable {
		t.Fatalf("unavailable state: code = %q", code)
	}
}

// KOSD-TC-233: an approved caller whose request does not have the fixed
// private shape is refused with 400 before any token lookup (KOSD-C-131).
func TestHandlerRefusesRequestsOutsideThePrivateShape(t *testing.T) {
	input := testApproval()
	peer, binding := testApprovedBackend(t, input)
	looked := false
	verifier := spyVerifier{onVerify: func() { looked = true }}
	handler := &Handler{Bindings: staticBindings{binding}, Claims: staticClaims(activeClaims(input)), Tokens: verifier}
	cases := map[string]func() *http.Request{
		"GET":           func() *http.Request { r := httptest.NewRequest(http.MethodGet, Path, nil); return r },
		"query":         func() *http.Request { return httptest.NewRequest(http.MethodPost, Path+"?account=alice", nil) },
		"body":          func() *http.Request { return httptest.NewRequest(http.MethodPost, Path, strings.NewReader("x")) },
		"missing token": func() *http.Request { return httptest.NewRequest(http.MethodPost, Path, nil) },
		"two headers": func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, Path, nil)
			r.Header.Add("Authorization", "Bearer token-a")
			r.Header.Add("Authorization", "Bearer token-b")
			return r
		},
	}
	for name, build := range cases {
		request := build()
		request.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{peer}, VerifiedChains: [][]*x509.Certificate{{peer}}}
		recorder := serveRequest(t, handler, request)
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400: %s", name, recorder.Code, recorder.Body.String())
		}
		if code := refusalCode(t, recorder); code != CodeRequestInvalid {
			t.Fatalf("%s: code = %q", name, code)
		}
		if looked {
			t.Fatalf("%s: the token table was consulted for a malformed request", name)
		}
	}
}

type spyVerifier struct {
	onVerify func()
}

func (v spyVerifier) Verify(context.Context, string) (apptoken.Binding, error) {
	if v.onVerify != nil {
		v.onVerify()
	}
	return apptoken.Binding{}, apptoken.ErrInvalid
}

// KOSD-C-131: the installation identity renders its own private entry, and a
// repeated approval replaces the earlier registration's certificate identity.
func TestDocumentsApprovalAndRevocation(t *testing.T) {
	documents, err := Documents(Spec{Namespace: "kos-system", Install: "kos-system"})
	if err != nil {
		t.Fatalf("render documents: %v", err)
	}
	if len(documents) != 3 {
		t.Fatalf("documents = %d, want authority, serving identity and registration", len(documents))
	}
	names := map[string]bool{}
	for _, document := range documents {
		names[document.Object.GetName()] = true
	}
	if !names[ClientCASecret] || !names[ServerSecret] || !names[BindingsConfigMap] {
		t.Fatalf("document names = %v", names)
	}
	if got := VerificationAddress("kos-system"); got != "https://kos-control-plane.kos-system.svc:9446/internal/v1/window-verification" {
		t.Fatalf("VerificationAddress = %q", got)
	}
	authority := testAuthority(t)
	input := testApproval()
	bindings, first, firstSHA, err := Approve(nil, authority, input)
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	if len(bindings) != 1 || !bindings[0].Enabled || bindings[0].ClientSecret != ClientSecretName(input.AppID) {
		t.Fatalf("bindings = %+v", bindings)
	}
	if bindings[0].CertificateSHA256 != firstSHA || firstSHA == "" {
		t.Fatalf("binding fingerprint = %q, issued = %q", bindings[0].CertificateSHA256, firstSHA)
	}
	if !bytes.Contains(first.CertPEM, []byte("BEGIN CERTIFICATE")) {
		t.Fatal("issued client identity is not PEM")
	}
	repeated, second, secondSHA, err := Approve(bindings, authority, input)
	if err != nil {
		t.Fatalf("re-approve: %v", err)
	}
	if len(repeated) != 1 || repeated[0].CertificateSHA256 != secondSHA || secondSHA == firstSHA {
		t.Fatalf("a repeated approval did not replace the certificate identity: %+v", repeated)
	}
	if bytes.Equal(second.CertPEM, first.CertPEM) {
		t.Fatal("a repeated approval reused the earlier client certificate")
	}
	revoked, changed := Revoke(repeated, input.SystemComponentUID, input.AppID)
	if !changed || revoked[0].Enabled || revoked[0].CertificateSHA256 != "" {
		t.Fatalf("revoked = %+v, changed = %v", revoked, changed)
	}
	if _, again := Revoke(revoked, input.SystemComponentUID, input.AppID); again {
		t.Fatal("a second revocation reported another effective change")
	}
}
