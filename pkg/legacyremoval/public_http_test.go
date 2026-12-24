package legacyremoval

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/write"
)

func assertErrorEnvelope(t *testing.T, response apiResponse, status int, code, stage string,
	retryable, requiresUserAction bool, sideEffects string) map[string]any {
	t.Helper()
	if response.status != status {
		t.Fatalf("status = %d, want %d (%s)", response.status, status, response.raw)
	}
	if got := response.header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	for _, forbidden := range []string{"selections", "legacyRemovalHandle", "state", "requestId"} {
		if _, present := response.body[forbidden]; present {
			t.Fatalf("error response leaked %q: %s", forbidden, response.raw)
		}
	}
	errorBody := response.errorBody(t)
	if errorBody["code"] != code || errorBody["stage"] != stage {
		t.Fatalf("error = %v, want code=%s stage=%s", errorBody, code, stage)
	}
	if errorBody["retryable"] != retryable || errorBody["requires_user_action"] != requiresUserAction {
		t.Fatalf("error flags = %v, want retryable=%v requires_user_action=%v",
			errorBody, retryable, requiresUserAction)
	}
	if errorBody["sideEffects"] != sideEffects {
		t.Fatalf("error sideEffects = %v, want %s", errorBody["sideEffects"], sideEffects)
	}
	if value, present := errorBody["objectRef"]; !present || value != nil {
		t.Fatalf("error objectRef = %v (present=%v), want null", value, present)
	}
	if _, ok := errorBody["message"].(string); !ok {
		t.Fatalf("error message missing: %v", errorBody)
	}
	return errorBody
}

func TestPublicHTTP__OriginPrecedesSessionAndSessionFailures(t *testing.T) {
	h := newHarness(t)
	entry := h.entry("apps-a", "legacy-one", "uid-a1", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")

	// Wrong, missing and literal-null origins are refused before the missing
	// session produces 401 (KOSD-C-133, KOSD-C-135).
	wrongOrigin := []struct {
		name    string
		headers map[string][]string
	}{
		{"foreign", map[string][]string{"Origin": {"https://elsewhere.example"}}},
		{"missing", nil},
		{"null", map[string][]string{"Origin": {"null"}}},
		{"wrong port", map[string][]string{"Origin": {"https://console.example:9443"}}},
		{"duplicate", map[string][]string{"Origin": {h.origin.OriginHeader(), h.origin.OriginHeader()}}},
	}
	for _, testCase := range wrongOrigin {
		t.Run("select/"+testCase.name, func(t *testing.T) {
			headers := map[string][]string{
				"Cookie": {identityCookieHeader(h.owner.Cookie)},
			}
			for key, values := range testCase.headers {
				headers[key] = values
			}
			response := h.requestWithHeaders(http.MethodPost, SelectionsPath, "{}", headers)
			assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSelect, false, true, SideEffectsNone)
		})
		t.Run("select/"+testCase.name+"/no cookie", func(t *testing.T) {
			response := h.requestWithHeaders(http.MethodPost, SelectionsPath, "{}", testCase.headers)
			assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSelect, false, true, SideEffectsNone)
		})
	}

	// With the configured origin the missing, malformed or duplicate session
	// cookie is 401 unauthenticated at stage authenticate (KOSD-C-135, C-136).
	validOrigin := map[string][]string{"Origin": {h.origin.OriginHeader()}}
	response := h.requestWithHeaders(http.MethodPost, SelectionsPath, "{}", validOrigin)
	assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)

	malformed := map[string][]string{
		"Origin": {h.origin.OriginHeader()},
		"Cookie": {identityCookieHeader("not-a-canonical-cookie")},
	}
	response = h.requestWithHeaders(http.MethodPost, SelectionsPath, "{}", malformed)
	assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)

	duplicateCookie := map[string][]string{
		"Origin": {h.origin.OriginHeader()},
		"Cookie": {
			identityCookieHeader(h.owner.Cookie),
			identityCookieHeader(h.owner.Cookie),
		},
	}
	response = h.requestWithHeaders(http.MethodPost, SelectionsPath, "{}", duplicateCookie)
	assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)

	// A bearer token is not accepted in place of the original console cookie.
	response = h.request(http.MethodPost, SelectionsPath, "{}", "", h.origin.OriginHeader(),
		map[string]string{"Authorization": "Bearer " + h.owner.Token})
	assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)

	// The same origin check applies to exchange and submit before the session.
	for _, testCase := range []struct {
		path  string
		stage string
		body  string
	}{
		{ExchangePath, StageExchange, `{"selectionToken":"whatever"}`},
		{RequestsPath, StageSubmit, `{"legacyRemovalHandle":"whatever","requestId":"R1"}`},
	} {
		response = h.requestWithHeaders(http.MethodPost, testCase.path, testCase.body, nil)
		assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, testCase.stage, false, true, SideEffectsNone)
		headers := map[string][]string{"Origin": {h.origin.OriginHeader()}}
		response = h.requestWithHeaders(http.MethodPost, testCase.path, testCase.body, headers)
		assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)
	}
}

func identityCookieHeader(value string) string {
	return "theme=dark; __Host-kos_console_session=" + value
}

func TestPublicHTTP__MethodsValidationAndErrorEnvelope(t *testing.T) {
	h := newHarness(t)

	// Known paths with other methods answer 405 with the Allow header.
	for _, testCase := range []struct {
		method string
		path   string
		allow  string
	}{
		{http.MethodGet, SelectionsPath, http.MethodPost},
		{http.MethodGet, ExchangePath, http.MethodPost},
		{http.MethodGet, RequestsPath, http.MethodPost},
		{http.MethodPost, RequestPrefix + "R1", http.MethodGet},
		{http.MethodPut, RequestPrefix + "R1", http.MethodGet},
	} {
		response := h.request(testCase.method, testCase.path, "", "", "", nil)
		if response.status != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s = %d, want 405", testCase.method, testCase.path, response.status)
		}
		if allow := response.header.Get("Allow"); allow != testCase.allow {
			t.Fatalf("%s %s Allow = %q, want %q", testCase.method, testCase.path, allow, testCase.allow)
		}
		assertErrorEnvelope(t, response, http.StatusMethodNotAllowed, CodeMethodNotAllowed, StageValidate, false, true, SideEffectsNone)
	}

	// Query parameters are rejected on public routes.
	response := h.post(SelectionsPath+"?x=1", "{}", h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)

	// Missing / half / wrongly typed application fields are validate errors.
	for _, body := range []string{
		`{"application":{"uid":"app-1"}}`,
		`{"application":{"resourceVersion":"3"}}`,
		`{"application":{"uid":1,"resourceVersion":"3"}}`,
		`{"application":null}`,
		`{"application":{"uid":"app-1","resourceVersion":"3","extra":true}}`,
		`{"selections":[]}`,
	} {
		response = h.post(SelectionsPath, body, h.owner.Cookie, h.origin.OriginHeader(), nil)
		assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)
	}

	// Override attempts classify as forbidden, not as body validation, and
	// undeclared keys are validate errors (KOSD-C-135).
	response = h.post(SelectionsPath, `{"namespace":"apps-a"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSelect, false, true, SideEffectsNone)
	response = h.post(SelectionsPath, `{"unexpected":true}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)
	response = h.post(SelectionsPath, `{} {}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)
	response = h.post(SelectionsPath, `{"application":{},"application":{}}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)

	// Bad request IDs on submit and readback are validate errors.
	response = h.post(RequestsPath, `{"legacyRemovalHandle":"h","requestId":"bad id"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)
	response = h.get(RequestPrefix+"bad%20id", h.owner.Cookie, nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)
	response = h.post(ExchangePath, `{"selectionToken":""}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusBadRequest, CodeInvalidRequest, StageValidate, false, true, SideEffectsNone)
	response = h.post(ExchangePath, `{"selectionToken":"x","application":{}}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageExchange, false, true, SideEffectsNone)
	response = h.post(RequestsPath, `{"legacyRemovalHandle":"x","requestId":"R1","application":{}}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)

	// A GET with a body is rejected.
	bodyRequest := httptest.NewRequest(http.MethodGet, RequestPrefix+"R1", bytes.NewBufferString("{}"))
	bodyRequest.Header.Set("Cookie", "__Host-kos_console_session="+h.owner.Cookie)
	recorder := httptest.NewRecorder()
	h.service.Origin()
	NewHandler(h.service).ServeHTTP(recorder, bodyRequest)
	if recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), CodeInvalidRequest) {
		t.Fatalf("GET with body = %d %s, want 400 invalid_request", recorder.Code, recorder.Body.String())
	}
}

func TestPublicHTTP__SelectionApplicationScopeAndEligibility(t *testing.T) {
	h := newHarness(t)
	app := h.addApp("apps-a", "files", "app-1", "3", true)

	eligibleA := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, appRef(app))
	eligibleB := h.entry("apps-b", "legacy-b", "uid-b", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(eligibleA, h.owner.Session.AccountID, "owner")
	h.addEphemeralEntry(eligibleB, h.owner.Session.AccountID, "owner")

	// Other account, unknown cleanup classification, incomplete ownership
	// evidence and placeholder objects never produce tokens (KOSD-C-104).
	other := h.entry("apps-a", "other-account", "uid-other", "alice", CleanupStateLegacyUnverifiable, appRef(app))
	h.addEphemeralEntry(other, "account-alice", "alice")
	classified := h.entry("apps-a", "classified", "uid-classified", "owner", "legacy_owner_unavailable", appRef(app))
	h.addEphemeralEntry(classified, h.owner.Session.AccountID, "owner")
	noEvidence := h.entry("apps-a", "no-evidence", "uid-no-evidence", "owner", CleanupStateLegacyUnverifiable, appRef(app))
	h.cluster.putEntry(noEvidence)
	placeholder := DesktopEntry{
		Namespace: "apps-a", Name: PlaceholderPrefix + "00000000-0000-4000-8000-000000000001",
		UID: "uid-placeholder", ResourceVersion: "1", Owner: "owner", CleanupState: CleanupStateLegacyUnverifiable,
		Labels:      map[string]string{PlaceholderLabel: "true"},
		Annotations: map[string]string{WriteOperationLabel: WriteOperationRemoval},
		Spec:        map[string]any{}, Status: map[string]any{}, Exists: true,
	}
	h.cluster.putEntry(placeholder)

	// Both namespaces: two eligible tokens only.
	response := h.post(SelectionsPath, `{}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	if response.status != http.StatusOK {
		t.Fatalf("select = %d %s", response.status, response.raw)
	}
	selections, ok := response.body["selections"].([]any)
	if !ok || len(selections) != 2 {
		t.Fatalf("selections = %v, want exactly two eligible tokens", response.body["selections"])
	}
	for _, raw := range selections {
		item, ok := raw.(map[string]any)
		if !ok || len(item) != 1 {
			t.Fatalf("selection item = %v, want only selectionToken", raw)
		}
		token, _ := item["selectionToken"].(string)
		if token == "" {
			t.Fatalf("selection item has no non-empty token: %v", item)
		}
	}

	// Application scope narrows to the matching namespace's entries and
	// inherits the exact UID/version binding.
	appBody, _ := json.Marshal(map[string]any{
		"application": map[string]string{"uid": app.UID, "resourceVersion": app.ResourceVersion},
	})
	response = h.post(SelectionsPath, string(appBody), h.owner.Cookie, h.origin.OriginHeader(), nil)
	if response.status != http.StatusOK {
		t.Fatalf("select with application = %d %s", response.status, response.raw)
	}
	selections, _ = response.body["selections"].([]any)
	if len(selections) != 1 {
		t.Fatalf("application selection count = %d, want 1", len(selections))
	}

	// A stale application version, invisible application or unknown UID is
	// forbidden and never falls back to the unscoped read (KOSD-C-133).
	for _, testCase := range []struct{ name, body string }{
		{"stale version", `{"application":{"uid":"app-1","resourceVersion":"2"}}`},
		{"unknown uid", `{"application":{"uid":"app-missing","resourceVersion":"3"}}`},
	} {
		response = h.post(SelectionsPath, testCase.body, h.owner.Cookie, h.origin.OriginHeader(), nil)
		assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSelect, false, true, SideEffectsNone)
	}
	invisible := h.addApp("apps-a", "hidden", "app-hidden", "1", false)
	invBody, _ := json.Marshal(map[string]any{
		"application": map[string]string{"uid": invisible.UID, "resourceVersion": invisible.ResourceVersion},
	})
	response = h.post(SelectionsPath, string(invBody), h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSelect, false, true, SideEffectsNone)

	// An empty eligible set is an explicit empty array, not a missing key.
	h.cluster.removeEntry("apps-a", "legacy-a")
	h.cluster.removeEntry("apps-b", "legacy-b")
	response = h.post(SelectionsPath, `{}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	if response.status != http.StatusOK {
		t.Fatalf("empty select = %d %s", response.status, response.raw)
	}
	empty, ok := response.body["selections"].([]any)
	if !ok || len(empty) != 0 {
		t.Fatalf("empty select selections = %v, want []", response.body["selections"])
	}

	// A session without entry write permission sees no eligible tokens.
	h.cluster.putEntry(eligibleA)
	h.cluster.mu.Lock()
	h.cluster.entryWrite = false
	h.cluster.mu.Unlock()
	response = h.post(SelectionsPath, `{}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	if response.status != http.StatusOK {
		t.Fatalf("select without write permission = %d %s", response.status, response.raw)
	}
	selections, _ = response.body["selections"].([]any)
	if len(selections) != 0 {
		t.Fatalf("select without write permission = %d tokens, want 0", len(selections))
	}
}

func TestPublicHTTP__ExchangeAndCredentialLifecycle(t *testing.T) {
	h := newHarness(t)
	entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")

	token := h.selectTokens(h.owner, `{}`)[0]
	handle := h.exchange(h.owner, token)
	if handle == "" {
		t.Fatal("exchange returned no handle")
	}
	if strings.Contains(handle, token) {
		t.Fatal("handle repeated the selection token")
	}

	// Reusing the consumed selection token is a stable consumed error.
	response := h.post(ExchangePath, `{"selectionToken":"`+token+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialConsumed, StageExchange, false, true, SideEffectsNone)

	// A different session cannot exchange a token, even a valid one.
	other := h.createAccount("alice", write.RoleOwner)
	freshToken := h.selectTokens(h.owner, `{}`)[0]
	response = h.post(ExchangePath, `{"selectionToken":"`+freshToken+`"}`, other.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageExchange, false, true, SideEffectsNone)
	// The rejected cross-session attempt did not consume the token.
	otherHandle := h.exchange(h.owner, freshToken)
	if otherHandle == "" {
		t.Fatal("token was consumed by a cross-session attempt")
	}

	// Exchanging the token must not have consumed it again; using the old
	// handle after the session's idleness remains bound to that session.
	response = h.post(ExchangePath, `{"selectionToken":"`+freshToken+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialConsumed, StageExchange, false, true, SideEffectsNone)

	// An unconsumed token expires at the five-minute boundary.
	expiringToken := h.selectTokens(h.owner, `{}`)[0]
	h.clock.Advance(CredentialTTL)
	response = h.post(ExchangePath, `{"selectionToken":"`+expiringToken+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialExpired, StageExchange, false, true, SideEffectsNone)

	// A handle expires at the five-minute boundary from exchange.
	h.clock.Advance(time.Second)
	expiringHandle := h.exchange(h.owner, h.selectTokens(h.owner, `{}`)[0])
	h.clock.Advance(CredentialTTL)
	response = h.submit(h.owner, expiringHandle, "R-expired")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialExpired, StageSubmit, false, true, SideEffectsNone)

	// Consumed wins over expired: the handle already consumed by a request
	// reports consumed for another request ID even after expiry.
	h.clock.Advance(-CredentialTTL)
	consumedHandle := h.exchange(h.owner, h.selectTokens(h.owner, `{}`)[0])
	acceptedResponse := h.submit(h.owner, consumedHandle, "R-consumed")
	if acceptedResponse.status != http.StatusAccepted {
		t.Fatalf("first submit = %d %s", acceptedResponse.status, acceptedResponse.raw)
	}
	h.clock.Advance(CredentialTTL)
	response = h.submit(h.owner, consumedHandle, "R-other")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialConsumed, StageSubmit, false, true, SideEffectsNone)

	// Gate pending closes admission and revokes both unconsumed tokens and
	// handles of that namespace; reopening never restores them (C-128).
	h.clock.Advance(-CredentialTTL)
	createsBeforeRejected, deletesBeforeRejected, _, _ := h.cluster.counts()
	pendingToken := h.selectTokens(h.owner, `{}`)[0]
	pendingHandle := h.exchange(h.owner, h.selectTokens(h.owner, `{}`)[0])
	h.setGatePending("apps-a")
	response = h.post(ExchangePath, `{"selectionToken":"`+pendingToken+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeCutoverPending, StageExchange, true, false, SideEffectsNone)
	response = h.submit(h.owner, pendingHandle, "R-pending")
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeCutoverPending, StageSubmit, true, false, SideEffectsNone)

	h.setGatePassed()
	response = h.post(ExchangePath, `{"selectionToken":"`+pendingToken+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialRevoked, StageExchange, false, true, SideEffectsNone)
	response = h.submit(h.owner, pendingHandle, "R-pending")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialRevoked, StageSubmit, false, true, SideEffectsNone)
	// Revoked takes precedence over later expiry.
	h.clock.Advance(CredentialTTL)
	response = h.post(ExchangePath, `{"selectionToken":"`+pendingToken+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialRevoked, StageExchange, false, true, SideEffectsNone)
	response = h.submit(h.owner, pendingHandle, "R-pending")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialRevoked, StageSubmit, false, true, SideEffectsNone)

	if creates, deletes, _, _ := h.cluster.counts(); creates != createsBeforeRejected || deletes != deletesBeforeRejected {
		t.Fatalf("rejected credentials created=%d deletes=%d, want unchanged %d/%d",
			creates, deletes, createsBeforeRejected, deletesBeforeRejected)
	}
}

func TestPublicHTTP__SubmitResultReadbackAndDeduplication(t *testing.T) {
	h := newHarness(t)
	entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")

	handle := h.exchange(h.owner, h.selectTokens(h.owner, `{}`)[0])
	response := h.submit(h.owner, handle, "R1")
	if response.status != http.StatusAccepted {
		t.Fatalf("first submit = %d %s, want 202", response.status, response.raw)
	}
	if got := response.header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if got := response.header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if response.body["requestId"] != "R1" ||
		response.body["resultPath"] != "/api/v1/desktop-entries/legacy-removal/requests/R1" ||
		response.body["state"] != StateAccepted {
		t.Fatalf("first submit body = %v, want accepted R1 with resultPath", response.body)
	}
	if _, present := response.body["error"]; present {
		t.Fatalf("accepted response carried error: %v", response.body)
	}
	observedText, _ := response.body["observedAt"].(string)
	if _, err := time.Parse(time.RFC3339, observedText); err != nil {
		t.Fatalf("observedAt = %q is not RFC3339 UTC: %v", observedText, err)
	}

	// The KOSD-C-138 placeholder exists next to the still-present target with a
	// distinct name/UID, marker label, operation annotation and empty spec.
	acceptedRow, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1")
	if err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if !strings.HasPrefix(acceptedRow.PlaceholderName, PlaceholderPrefix) ||
		acceptedRow.PlaceholderName == entry.Name || acceptedRow.PlaceholderUID == "" ||
		acceptedRow.PlaceholderUID == entry.UID {
		t.Fatalf("placeholder identity = name %q uid %q, want distinct legacy-removal-* UID",
			acceptedRow.PlaceholderName, acceptedRow.PlaceholderUID)
	}
	placeholder, found := h.cluster.snapshotEntry("apps-a", acceptedRow.PlaceholderName)
	if !found || placeholder.UID != acceptedRow.PlaceholderUID {
		t.Fatalf("placeholder not readable: found=%v %+v", found, placeholder)
	}
	if placeholder.Labels[PlaceholderLabel] != "true" ||
		placeholder.Annotations[WriteOperationLabel] != WriteOperationRemoval ||
		len(placeholder.Spec) != 0 || len(placeholder.Status) != 0 || placeholder.Owner != "" {
		t.Fatalf("placeholder shape = %+v, want frozen marker/annotation and empty spec/status", placeholder)
	}
	if _, stillThere := h.cluster.snapshotEntry("apps-a", entry.Name); !stillThere {
		t.Fatal("acceptance deleted the target before execution")
	}

	// GET reads back the accepted state without an Origin header.
	getResponse := h.get(RequestPrefix+"R1", h.owner.Cookie, nil)
	if getResponse.status != http.StatusOK || getResponse.body["state"] != StateAccepted ||
		getResponse.body["requestId"] != "R1" || getResponse.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET accepted = %d %v", getResponse.status, getResponse.body)
	}

	// Same binding + same R1 returns the same accepted view and never creates a
	// second placeholder or executes a second acceptance.
	retry := h.submit(h.owner, handle, "R1")
	if retry.status != http.StatusAccepted || retry.body["state"] != StateAccepted {
		t.Fatalf("same-binding R1 retry = %d %v", retry.status, retry.body)
	}
	creates, deletes, _, _ := h.cluster.counts()
	if creates != 1 || deletes != 0 {
		t.Fatalf("after retry creates=%d deletes=%d, want 1/0", creates, deletes)
	}
	acceptedAgain, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1")
	if err != nil || acceptedAgain.PlaceholderUID != acceptedRow.PlaceholderUID {
		t.Fatalf("retry changed the accepted reservation: %v %+v", err, acceptedAgain)
	}

	// A new request ID on the already-consumed handle is consumed, not accepted.
	response = h.submit(h.owner, handle, "R2")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialConsumed, StageSubmit, false, true, SideEffectsNone)

	// Another session (even another owner) cannot read R1 or reuse the handle.
	other := h.createAccount("alice", write.RoleOwner)
	response = h.get(RequestPrefix+"R1", other.Cookie, nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageResult, false, true, SideEffectsNone)
	response = h.submit(other, handle, "R1")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)
	// Unknown or never-accepted IDs do not reveal reservations.
	response = h.get(RequestPrefix+"R-unknown", h.owner.Cookie, nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageResult, false, true, SideEffectsNone)

	// Readback still works after credential expiry and after the target changes.
	h.clock.Advance(CredentialTTL)
	response = h.submit(h.owner, handle, "R1")
	if response.status != http.StatusAccepted || response.body["state"] != StateAccepted {
		t.Fatalf("expired handle R1 readback = %d %v", response.status, response.body)
	}
	getResponse = h.get(RequestPrefix+"R1", h.owner.Cookie, nil)
	if getResponse.status != http.StatusOK || getResponse.body["state"] != StateAccepted {
		t.Fatalf("expired GET R1 = %d %v", getResponse.status, getResponse.body)
	}
}

func TestPublicHTTP__AuthorizationAndTargetChecks(t *testing.T) {
	h := newHarness(t)
	entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")

	// Authorization source unavailable: 503, no consume; retry works once restored.
	token := h.selectTokens(h.owner, `{}`)[0]
	h.cluster.mu.Lock()
	h.cluster.evidenceErr = context.DeadlineExceeded
	h.cluster.mu.Unlock()
	response := h.post(ExchangePath, `{"selectionToken":"`+token+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeAuthorizationUnknown, StageExchange, true, false, SideEffectsNone)
	h.cluster.mu.Lock()
	h.cluster.evidenceErr = nil
	h.cluster.mu.Unlock()
	handle := h.exchange(h.owner, token)

	// Role source unavailable is also 503 authorization unavailable at submit.
	h.cluster.mu.Lock()
	h.cluster.roleErr = context.DeadlineExceeded
	h.cluster.mu.Unlock()
	response = h.submit(h.owner, handle, "R1")
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeAuthorizationUnknown, StageSubmit, true, false, SideEffectsNone)
	h.cluster.mu.Lock()
	h.cluster.roleErr = nil
	h.cluster.mu.Unlock()

	// Explicitly denied write permission is 403 forbidden and does not consume.
	h.cluster.mu.Lock()
	h.cluster.entryWrite = false
	h.cluster.mu.Unlock()
	response = h.submit(h.owner, handle, "R1")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)
	h.cluster.mu.Lock()
	h.cluster.entryWrite = true
	h.cluster.mu.Unlock()

	// Readable ownership evidence that is not the current immutable account is
	// also forbidden rather than 503 (KOSD-C-139).
	h.cluster.replaceEvidence(entry.UID, OwnershipEvidence{
		Actor: "owner", ActorAccountID: "another-account-id", ObjectUID: entry.UID,
		Group: DesktopEntryGroup, Resource: DesktopEntryResource,
		Namespace: entry.Namespace, Name: entry.Name,
		Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
	})
	response = h.submit(h.owner, handle, "R1")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)

	// Restore the evidence: the original handle is still unconsumed and accepted.
	h.cluster.replaceEvidence(entry.UID, OwnershipEvidence{
		Actor: "owner", ActorAccountID: h.owner.Session.AccountID, ObjectUID: entry.UID,
		Group: DesktopEntryGroup, Resource: DesktopEntryResource,
		Namespace: entry.Namespace, Name: entry.Name,
		Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
	})
	response = h.submit(h.owner, handle, "R1")
	if response.status != http.StatusAccepted {
		t.Fatalf("submit after restoring evidence = %d %s", response.status, response.raw)
	}

	// A mutation of the bound target returns 409 target_changed and never
	// deletes or accepts the changed object.
	for _, testCase := range []struct {
		name   string
		mutate func()
	}{
		{"resourceVersion", func() {
			current, _ := h.cluster.snapshotEntry("apps-a", entry.Name)
			current.ResourceVersion = "8"
			h.cluster.putEntry(current)
		}},
		{"uid", func() {
			current, _ := h.cluster.snapshotEntry("apps-a", entry.Name)
			current.UID = "uid-replaced"
			h.cluster.putEntry(current)
		}},
		{"cleanupState", func() {
			current, _ := h.cluster.snapshotEntry("apps-a", entry.Name)
			current.CleanupState = "legacy_owner_unavailable"
			h.cluster.putEntry(current)
		}},
		{"deleted", func() {
			h.cluster.removeEntry("apps-a", entry.Name)
		}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			local := newHarness(t)
			target := local.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
			local.addEphemeralEntry(target, local.owner.Session.AccountID, "owner")
			handle := local.exchange(local.owner, local.selectTokens(local.owner, `{}`)[0])
			// Apply the mutation against the local cluster by recreating it.
			switch testCase.name {
			case "resourceVersion":
				target.ResourceVersion = "8"
			case "uid":
				target.UID = "uid-replaced"
			case "cleanupState":
				target.CleanupState = "legacy_owner_unavailable"
			case "deleted":
				local.cluster.removeEntry("apps-a", target.Name)
			}
			if testCase.name != "deleted" {
				local.cluster.putEntry(target)
			}
			response := local.submit(local.owner, handle, "R-target")
			assertErrorEnvelope(t, response, http.StatusConflict, CodeTargetChanged, StageSubmit, false, true, SideEffectsNone)
			if creates, deletes, _, _ := local.cluster.counts(); creates != 0 || deletes != 0 {
				t.Fatalf("target change created=%d deleted=%d, want 0/0", creates, deletes)
			}
		})
	}
}

// pendingOnOpenGate models a concurrent round that closes the fence and marks
// the namespace pending between the passed verdict's Open step and token
// issuance (KOSD-C-128).
type pendingOnOpenGate struct {
	mu      sync.Mutex
	store   *Store
	install string
	opened  bool
}

func (g *pendingOnOpenGate) Evaluate(ctx context.Context, namespace string) (GateVerdict, error) {
	g.mu.Lock()
	opened := g.opened
	g.mu.Unlock()
	if opened {
		return GateVerdict{State: GatePending, Epoch: 2}, nil
	}
	return GateVerdict{
		State: GatePassed,
		Epoch: 1,
		Open: func(openCtx context.Context) error {
			g.mu.Lock()
			g.opened = true
			g.mu.Unlock()
			return g.store.MarkPending(openCtx, g.install, namespace, 1)
		},
	}, nil
}

// countLiveCredentials counts credentials that are still usable: unconsumed,
// unrevoked and unexpired.
func countLiveCredentials(t *testing.T, h *harness, namespace string) int {
	t.Helper()
	var count int
	err := h.storeL.db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM legacy_removal_credentials
		WHERE installation_uid = ? AND namespace = ? AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
		"installation-1", namespace, millis(h.clock.Now())).Scan(&count)
	if err != nil {
		t.Fatalf("count live credentials: %v", err)
	}
	return count
}

// TestSelect__PendingClosingBetweenOpenAndIssuanceRevokesIssuedTokens covers
// KOSD-C-128: a pending round that lands after the passed verdict's Open step
// and before token issuance must leave no unrevoked old-epoch token behind,
// and the selection answers cutover_pending.
func TestSelect__PendingClosingBetweenOpenAndIssuanceRevokesIssuedTokens(t *testing.T) {
	h := newHarness(t)
	entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")
	h.service.gate = &pendingOnOpenGate{store: h.storeL, install: "installation-1"}

	response := h.post(SelectionsPath, `{}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeCutoverPending, StageSelect, true, false, SideEffectsNone)
	if live := countLiveCredentials(t, h, "apps-a"); live != 0 {
		t.Fatalf("live old-epoch tokens after pending closed the round = %d, want 0", live)
	}
}

// TestSelect__MixedRangePrefersPendingOverUnavailable covers KOSD-C-128: with
// an approved namespace outside the readable range, a clearly pending
// approved namespace wins over source_unavailable, and only when all readable
// approved namespaces pass does the mixed range answer source_unavailable.
// Neither case issues a selection token.
func TestSelect__MixedRangePrefersPendingOverUnavailable(t *testing.T) {
	h := newHarness(t)
	h.cluster.mu.Lock()
	h.cluster.installation.ReadableNamespaces = []string{"apps-a"}
	h.cluster.mu.Unlock()

	// apps-b is approved but outside the readable range; apps-a is pending.
	h.setGatePending("apps-a")
	response := h.post(SelectionsPath, `{}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeCutoverPending, StageSelect, true, false, SideEffectsNone)
	if live := countLiveCredentials(t, h, "apps-a"); live != 0 {
		t.Fatalf("pending mixed range issued %d live tokens, want 0", live)
	}

	// apps-a passes, apps-b stays unreadable: source_unavailable, no tokens.
	h.setGatePassed()
	response = h.post(SelectionsPath, `{}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeSourceUnavailable, StageSelect, true, false, SideEffectsNone)
	if live := countLiveCredentials(t, h, "apps-a"); live != 0 {
		t.Fatalf("unavailable mixed range issued %d live tokens, want 0", live)
	}
}

// TestPublicHTTP__UnreadableAcceptedRecordIsForbidden covers KOSD-C-135 and
// KOSD-C-138: for an authenticated original session, an unreadable accepted
// record is the same public forbidden fact as an unknown request ID, not an
// internal error.
func TestPublicHTTP__UnreadableAcceptedRecordIsForbidden(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	h.accept(handle, "R1")

	ctx := context.Background()
	if _, err := h.storeL.db.ExecContext(ctx,
		`ALTER TABLE legacy_removal_requests RENAME TO legacy_removal_requests_unreadable`); err != nil {
		t.Fatalf("hide accepted record table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = h.storeL.db.ExecContext(ctx,
			`ALTER TABLE legacy_removal_requests_unreadable RENAME TO legacy_removal_requests`)
	})

	response := h.get(RequestPrefix+"R1", h.owner.Cookie, nil)
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageResult, false, true, SideEffectsNone)
}

// staleAfterOpenGate delegates to a real FenceGate but, after the passed
// verdict opens, starts and releases one new closed epoch as another replica
// would, making tokens issued for the old epoch stale before the service's
// post-issuance re-check.
type staleAfterOpenGate struct {
	real   *FenceGate
	store  *Store
	mu     sync.Mutex
	calls  int
	target string
}

func (g *staleAfterOpenGate) Evaluate(ctx context.Context, namespace string) (GateVerdict, error) {
	g.mu.Lock()
	g.calls++
	call := g.calls
	g.mu.Unlock()
	verdict, err := g.real.Evaluate(ctx, namespace)
	if err != nil || call != 1 || namespace != g.target {
		return verdict, err
	}
	open := verdict.Open
	verdict.Open = func(openCtx context.Context) error {
		if err := open(openCtx); err != nil {
			return err
		}
		if _, owned, err := g.store.ClaimFenceRound(openCtx, "installation-1", namespace, "other-replica", time.Minute); err == nil && owned {
			_ = g.store.ReleaseFenceRound(openCtx, "installation-1", namespace, "other-replica", 0)
		}
		return nil
	}
	return verdict, nil
}

// TestSelect__StaleReevaluationEndsItsRound covers KOSD-C-128: when token
// issuance loses the epoch and the re-check passes again, that new in-flight
// round must end on every return path (no leaked round), old-epoch tokens stay
// revoked, and later requests plus background driving can take the namespace
// round again.
func TestSelect__StaleReevaluationEndsItsRound(t *testing.T) {
	h := newHarness(t)
	entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")
	inventory := &fakeInventory{}
	realGate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	gate := &staleAfterOpenGate{real: realGate, store: h.storeL, target: "apps-a"}
	service := NewService(Config{
		Store: h.storeL, Sessions: h.accounts, Catalog: h.cluster, Gate: gate,
		Executor: h.cluster, Origin: h.origin, Now: h.clock.Now,
		Log: slog.New(slog.DiscardHandler),
	})

	_, failure := service.Select(context.Background(), h.owner.Session, nil)
	if failure == nil || failure.code != CodeSourceUnavailable {
		t.Fatalf("stale selection failure = %+v, want %s", failure, CodeSourceUnavailable)
	}
	if live := countLiveCredentials(t, h, "apps-a"); live != 0 {
		t.Fatalf("live stale-epoch tokens after reevaluation = %d, want 0", live)
	}

	// No in-flight round survived the stale return: a later request can start
	// and pass a new round.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	verdict, err := realGate.BeginRound(ctx, "apps-a")
	if err != nil || verdict.State != GatePassed {
		t.Fatalf("request after stale reevaluation = (%+v, %v), want passed (leaked round?)", verdict, err)
	}
	verdict.Release()

	// Background driving can also take the namespace round and open it.
	realGate.driveNamespace(context.Background(), "apps-a")
	if admitted, _ := realGate.AdmitUserWrite(context.Background(), "installation-1", "apps-a"); !admitted {
		t.Fatal("background driving did not open the namespace after the stale re-evaluation")
	}
}
