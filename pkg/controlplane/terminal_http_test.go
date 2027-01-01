package controlplane

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const terminalTestExtension = "kos-console"

// terminalTestClock is the one clock the test server and its service share, so
// token expiry and the idle bound advance together.
type terminalTestClock struct {
	mu      sync.Mutex
	current time.Time
}

func newTerminalTestClock() *terminalTestClock {
	return &terminalTestClock{current: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func (c *terminalTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

func (c *terminalTestClock) Advance(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = c.current.Add(duration)
}

type terminalTestSessionKey struct{}

// fakeTerminalConsole resolves one console session and its token binding.
type fakeTerminalConsole struct {
	mu      sync.Mutex
	session TerminalSession
	ok      bool
	alive   map[string]TerminalSession
	dead    map[string]bool
	failing map[string]bool
}

func newFakeTerminalConsole(username, role, hash string) *fakeTerminalConsole {
	return &fakeTerminalConsole{
		session: TerminalSession{Username: username, Role: role, ConsoleHash: hash},
		ok:      true,
	}
}

func (c *fakeTerminalConsole) Session(context.Context) (TerminalSession, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.session, c.ok
}

func (c *fakeTerminalConsole) Alive(_ context.Context, hash string) (TerminalSession, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing[hash] {
		return TerminalSession{}, false, errors.New("account store temporarily unavailable")
	}
	if c.dead[hash] {
		return TerminalSession{}, false, nil
	}
	if session, found := c.alive[hash]; found {
		return session, true, nil
	}
	if c.ok && hash == c.session.ConsoleHash {
		return c.session, true, nil
	}
	return TerminalSession{}, false, nil
}

func (c *fakeTerminalConsole) WithSession(ctx context.Context, session TerminalSession) context.Context {
	return context.WithValue(ctx, terminalTestSessionKey{}, session)
}

func (c *fakeTerminalConsole) setSession(username, role, hash string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.session = TerminalSession{Username: username, Role: role, ConsoleHash: hash}
	c.ok = true
}

func (c *fakeTerminalConsole) end(hash string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead == nil {
		c.dead = map[string]bool{}
	}
	c.dead[hash] = true
}

// failRecheck makes the account store answer an error for one console session
// digest until recoverRecheck restores it.
func (c *fakeTerminalConsole) failRecheck(hash string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing == nil {
		c.failing = map[string]bool{}
	}
	c.failing[hash] = true
}

func (c *fakeTerminalConsole) recoverRecheck(hash string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.failing, hash)
}

// fakeTerminalExtensions reports the components a deployment has installed.
type fakeTerminalExtensions struct {
	mu     sync.Mutex
	active map[string]bool
	phases map[string]string
}

func newFakeTerminalExtensions(identifiers ...string) *fakeTerminalExtensions {
	active := map[string]bool{}
	for _, identifier := range identifiers {
		active[identifier] = true
	}
	return &fakeTerminalExtensions{active: active}
}

func (e *fakeTerminalExtensions) IsActive(identifier string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.active[identifier]
}

func (e *fakeTerminalExtensions) set(identifier string, active bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active[identifier] = active
}

func (e *fakeTerminalExtensions) ExtensionPhase(identifier string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.phases[identifier]
}

func (e *fakeTerminalExtensions) setPhase(identifier, phase string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.phases == nil {
		e.phases = map[string]string{}
	}
	e.phases[identifier] = phase
}

// fakeTerminalBoundary is the credential-isolation judge of the test surface.
type fakeTerminalBoundary struct {
	failure *Error
}

func (b *fakeTerminalBoundary) Judge(context.Context, TerminalBoundaryTarget) *Error {
	return b.failure
}

type terminalTestSend struct {
	sequence uint64
	data     []byte
}

// fakeTerminalChannel records every delivered batch and its receipt.
type fakeTerminalChannel struct {
	mu           sync.Mutex
	input        terminalTestChannelCore
	sends        []terminalTestSend
	receipt      TerminalReceipt
	sendErr      error
	closeReceipt TerminalReceipt
	closeErr     error
	closes       int
}

func (c *fakeTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *fakeTerminalChannel) Seal() { c.input.seal() }

func (c *fakeTerminalChannel) send(sequence uint64, data []byte) (TerminalReceipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sendErr != nil {
		return TerminalReceipt{}, c.sendErr
	}
	recorded := make([]byte, len(data))
	copy(recorded, data)
	c.sends = append(c.sends, terminalTestSend{sequence: sequence, data: recorded})
	return c.receipt, nil
}

func (c *fakeTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closes++
	return c.closeReceipt, c.closeErr
}

func (c *fakeTerminalChannel) sent() []terminalTestSend {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]terminalTestSend(nil), c.sends...)
}

func (c *fakeTerminalChannel) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

// fakeTerminalExecutor opens the channel of one target and records what it was
// asked to reach.
type fakeTerminalExecutor struct {
	mu        sync.Mutex
	available *Error
	openErr   error
	channel   TerminalChannel
	opens     []TerminalTarget
}

func (e *fakeTerminalExecutor) Available(context.Context) *Error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.available
}

func (e *fakeTerminalExecutor) Open(_ context.Context, target TerminalTarget, _ string) (TerminalChannel, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.opens = append(e.opens, target)
	if e.openErr != nil {
		return nil, e.openErr
	}
	return e.channel, nil
}

func (e *fakeTerminalExecutor) opened() []TerminalTarget {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]TerminalTarget(nil), e.opens...)
}

type fakeTerminalRead struct {
	sessionID string
	after     int64
	limit     int
}

// fakeTerminalAudit is the in-memory trail of the test surface.
type fakeTerminalAudit struct {
	mu           sync.Mutex
	events       []TerminalEvent
	appendErr    error
	availableErr error
	readErr      error
	reads        []fakeTerminalRead
}

func (a *fakeTerminalAudit) Append(_ context.Context, event TerminalEvent) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.appendErr != nil {
		return a.appendErr
	}
	event.ID = int64(len(a.events) + 1)
	a.events = append(a.events, event)
	return nil
}

func (a *fakeTerminalAudit) Read(_ context.Context, sessionID string, after int64, limit int) ([]TerminalEvent, int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reads = append(a.reads, fakeTerminalRead{sessionID: sessionID, after: after, limit: limit})
	if a.readErr != nil {
		return nil, 0, a.readErr
	}
	matching := make([]TerminalEvent, 0)
	for _, event := range a.events {
		if event.SessionID == sessionID && event.ID > after {
			matching = append(matching, event)
		}
	}
	if len(matching) == 0 {
		return nil, 0, nil
	}
	page := matching
	if limit > 0 && len(page) > limit {
		page = page[:limit]
	}
	next := int64(0)
	if len(matching) > len(page) {
		next = page[len(page)-1].ID
	}
	return append([]TerminalEvent(nil), page...), next, nil
}

func (a *fakeTerminalAudit) Available(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.availableErr
}

func (a *fakeTerminalAudit) setAvailableErr(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.availableErr = err
}

func (a *fakeTerminalAudit) seed(events ...TerminalEvent) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, events...)
}

func (a *fakeTerminalAudit) eventsFor(sessionID string) []TerminalEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	matched := make([]TerminalEvent, 0)
	for _, event := range a.events {
		if event.SessionID == sessionID {
			matched = append(matched, event)
		}
	}
	return matched
}

func (a *fakeTerminalAudit) allEvents() []TerminalEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]TerminalEvent(nil), a.events...)
}

func (a *fakeTerminalAudit) readCalls() []fakeTerminalRead {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]fakeTerminalRead(nil), a.reads...)
}

// terminalTestServer is one control plane wired to the fake terminal seams, with
// only the terminal routes mounted.
type terminalTestServer struct {
	server     *Server
	clock      *terminalTestClock
	console    *fakeTerminalConsole
	audit      *fakeTerminalAudit
	extensions *fakeTerminalExtensions
	boundary   *fakeTerminalBoundary
	executor   *fakeTerminalExecutor
	channel    *fakeTerminalChannel
	source     *fakeSource
}

func newTerminalTestServer() *terminalTestServer {
	clock := newTerminalTestClock()
	channel := &fakeTerminalChannel{
		receipt:      TerminalReceipt{Result: TerminalReceiptAccepted, Output: []byte("ok")},
		closeReceipt: TerminalReceipt{Result: TerminalReceiptAccepted},
	}
	executor := &fakeTerminalExecutor{channel: channel}
	console := newFakeTerminalConsole("owner", "Owner", "console-owner")
	extensions := newFakeTerminalExtensions(terminalTestExtension)
	audit := &fakeTerminalAudit{}
	boundary := &fakeTerminalBoundary{}
	source := &fakeSource{}
	log := slog.New(slog.DiscardHandler)
	config := TerminalConfig{
		Console:    console,
		Audit:      audit,
		Extensions: extensions,
		Executor:   executor,
		Boundary:   boundary,
	}
	server := &Server{
		source:     source,
		authorizer: AllowAll{},
		now:        clock.Now,
		log:        log,
		terminal:   newTerminalService(config, clock.Now, log),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/terminal/sessions", server.handleTerminalCreate)
	mux.HandleFunc("GET /api/v1/terminal/sessions/{sessionId}", server.handleTerminalStatus)
	mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/renew", server.handleTerminalRenew)
	mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/attach", server.handleTerminalAttach)
	mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/input", server.handleTerminalInput)
	mux.HandleFunc("DELETE /api/v1/terminal/sessions/{sessionId}", server.handleTerminalEnd)
	mux.HandleFunc("GET /api/v1/terminal/sessions/{sessionId}/audit", server.handleTerminalAudit)
	mux.HandleFunc("GET /api/v1/terminal/nodes", server.handleTerminalNodes)
	server.mux = mux
	return &terminalTestServer{
		server:     server,
		clock:      clock,
		console:    console,
		audit:      audit,
		extensions: extensions,
		boundary:   boundary,
		executor:   executor,
		channel:    channel,
		source:     source,
	}
}

func (ts *terminalTestServer) request(t *testing.T, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		reader = bytes.NewReader(payload)
	}
	var request *http.Request
	if reader == nil {
		request = httptest.NewRequest(method, path, nil)
	} else {
		request = httptest.NewRequest(method, path, reader)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	ts.server.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (ts *terminalTestServer) addNode(name, uid string, ready bool) map[string]any {
	node := map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": name, "uid": uid},
	}
	if ready {
		node["status"] = map[string]any{"conditions": []any{
			map[string]any{"type": "Ready", "status": "True"},
		}}
	}
	ts.source.objects = append(ts.source.objects, observe(node))
	return node
}

func nodeCreateRequest(name, uid string) terminalCreateRequest {
	return terminalCreateRequest{
		Extension:  terminalTestExtension,
		TargetType: TerminalTargetTypeNode,
		TargetID:   name,
		TargetUID:  uid,
	}
}

func (ts *terminalTestServer) create(t *testing.T, request terminalCreateRequest, headers map[string]string) (string, string, terminalCreateResponse) {
	t.Helper()
	if request.Extension == "" {
		request.Extension = terminalTestExtension
	}
	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", request, headers)
	if recorder.Code != http.StatusCreated {
		failure := decodeTerminalError(t, recorder)
		t.Fatalf("create = %d %v, want 201", recorder.Code, failure)
	}
	response := decodeTerminalCreate(t, recorder)
	if response.SessionID == "" || response.Token == "" {
		t.Fatalf("create answer omits session or token: %+v", response)
	}
	return response.SessionID, response.Token, response
}

func (ts *terminalTestServer) attach(t *testing.T, sessionID, token string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	merged := map[string]string{}
	if token != "" {
		merged["Authorization"] = "Bearer " + token
	}
	for name, value := range headers {
		merged[name] = value
	}
	return ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach", nil, merged)
}

func (ts *terminalTestServer) input(t *testing.T, sessionID, token string, sequence uint64, data []byte, query string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	path := "/api/v1/terminal/sessions/" + sessionID + "/input"
	if query != "" {
		path += "?" + query
	}
	body := terminalInputRequest{Sequence: sequence, Data: base64.StdEncoding.EncodeToString(data)}
	merged := map[string]string{}
	if token != "" {
		merged["Authorization"] = "Bearer " + token
	}
	for name, value := range headers {
		merged[name] = value
	}
	return ts.request(t, http.MethodPost, path, body, merged)
}

func (ts *terminalTestServer) status(t *testing.T, sessionID string) *httptest.ResponseRecorder {
	t.Helper()
	return ts.request(t, http.MethodGet, "/api/v1/terminal/sessions/"+sessionID, nil, nil)
}

func (ts *terminalTestServer) end(t *testing.T, sessionID string) *httptest.ResponseRecorder {
	t.Helper()
	return ts.request(t, http.MethodDelete, "/api/v1/terminal/sessions/"+sessionID, nil, nil)
}

func (ts *terminalTestServer) session(t *testing.T, sessionID string) *terminalSession {
	t.Helper()
	session, ok := ts.server.terminal.registry.get(sessionID)
	if !ok {
		t.Fatalf("session %q is not in the registry", sessionID)
	}
	return session
}

func (ts *terminalTestServer) sessionState(session *terminalSession) (string, string) {
	session.mu.Lock()
	defer session.mu.Unlock()
	return session.state, session.reason
}

func decodeTerminalCreate(t *testing.T, recorder *httptest.ResponseRecorder) terminalCreateResponse {
	t.Helper()
	var response terminalCreateResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode create answer %q: %v", recorder.Body.String(), err)
	}
	return response
}

func decodeTerminalView(t *testing.T, recorder *httptest.ResponseRecorder) terminalView {
	t.Helper()
	var view terminalView
	if err := json.Unmarshal(recorder.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode view %q: %v", recorder.Body.String(), err)
	}
	return view
}

func decodeTerminalInput(t *testing.T, recorder *httptest.ResponseRecorder) terminalInputResponse {
	t.Helper()
	var response terminalInputResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode input answer %q: %v", recorder.Body.String(), err)
	}
	return response
}

func decodeTerminalAudit(t *testing.T, recorder *httptest.ResponseRecorder) terminalAuditResponse {
	t.Helper()
	var response terminalAuditResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode audit answer %q: %v", recorder.Body.String(), err)
	}
	return response
}

func decodeTerminalError(t *testing.T, recorder *httptest.ResponseRecorder) *Error {
	t.Helper()
	var envelope struct {
		Error *Error `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode failure %q: %v", recorder.Body.String(), err)
	}
	if envelope.Error == nil {
		t.Fatalf("answer %q carries no error envelope", recorder.Body.String())
	}
	return envelope.Error
}

func requireTerminalFailure(t *testing.T, recorder *httptest.ResponseRecorder, status int, code string) *Error {
	t.Helper()
	if recorder.Code != status {
		t.Fatalf("status = %d, want %d (body %s)", recorder.Code, status, recorder.Body.String())
	}
	failure := decodeTerminalError(t, recorder)
	if failure.Code != code {
		t.Fatalf("code = %s, want %s (%s)", failure.Code, code, failure.Message)
	}
	return failure
}

func requireTerminalOK(t *testing.T, recorder *httptest.ResponseRecorder, status int) {
	t.Helper()
	if recorder.Code != status {
		failure := decodeTerminalError(t, recorder)
		t.Fatalf("status = %d, want %d (%s: %s)", recorder.Code, status, failure.Code, failure.Message)
	}
}

// KOSD-TC-182 / KOSD-TC-188 / KOSD-AC-82: one create delivers exactly one
// plaintext token and a connecting node view with empty Pod scope fields.
func TestTerminalCreate__ReturnsOneTokenAndAConnectingView(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)

	sessionID, token, created := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)

	if created.TargetType != TerminalTargetTypeNode {
		t.Fatalf("targetType = %q, want node", created.TargetType)
	}
	if created.TargetID != "node-a" || created.TargetUID != "uid-a" {
		t.Fatalf("target identity = %q/%q", created.TargetID, created.TargetUID)
	}
	if created.Namespace != "" || created.Container != "" {
		t.Fatalf("node scope = %q/%q, want empty", created.Namespace, created.Container)
	}
	if created.ExecutionIdentity != TerminalNodeIdentity {
		t.Fatalf("identity = %q, want %q", created.ExecutionIdentity, TerminalNodeIdentity)
	}
	if created.State != TerminalStateConnecting {
		t.Fatalf("state = %q, want connecting", created.State)
	}
	if created.IdleTimeoutMinutes != TerminalDefaultIdleMinutes {
		t.Fatalf("idle = %d, want %d", created.IdleTimeoutMinutes, TerminalDefaultIdleMinutes)
	}
	if created.Limits.Account != TerminalAccountLimit || created.Limits.Target != TerminalTargetLimit {
		t.Fatalf("limits = %+v", created.Limits)
	}
	if created.Usage.Account != 1 || created.Usage.Target != 1 {
		t.Fatalf("usage = %+v, want 1/1", created.Usage)
	}
	if created.ExpiresAt.Sub(ts.clock.Now()) != TerminalTokenLifetime {
		t.Fatalf("expiresAt = %v, want %v", created.ExpiresAt, TerminalTokenLifetime)
	}

	session := ts.session(t, sessionID)
	session.mu.Lock()
	storedHash := session.tokenHash
	session.mu.Unlock()
	if storedHash != terminalTokenDigest(token) {
		t.Fatal("the registry did not store the delivered token's digest")
	}

	events := ts.audit.eventsFor(sessionID)
	if len(events) != 1 || events[0].Event != TerminalEventEstablish || events[0].Result != ResultAccepted {
		t.Fatalf("establish event = %+v", events)
	}
	if events[0].Actor != "owner" || events[0].Extension != terminalTestExtension {
		t.Fatalf("establish attribution = %+v", events[0])
	}
}

// KOSD-TC-186 / KOSD-TC-188: a repeated create for the same account, component,
// target and container reuses the live session and delivers no second token.
func TestTerminalCreate__ReusesALiveSessionWithoutSecondToken(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)

	sessionID, _, first := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	if first.Token == "" {
		t.Fatal("the first create delivered no token")
	}

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	repeated := decodeTerminalCreate(t, recorder)
	if repeated.SessionID != sessionID {
		t.Fatalf("repeat session = %q, want %q", repeated.SessionID, sessionID)
	}
	if repeated.Token != "" {
		t.Fatalf("repeat create delivered another token: %q", repeated.Token)
	}
	if repeated.Usage.Account != 1 || repeated.Usage.Target != 1 {
		t.Fatalf("repeat usage = %+v, want 1/1", repeated.Usage)
	}
	if len(ts.server.terminal.registry.snapshot()) != 1 {
		t.Fatalf("repeat create made %d sessions, want 1", len(ts.server.terminal.registry.snapshot()))
	}
}

// KOSD-TC-184: a create without a console session answers 401 and creates
// nothing.
func TestTerminalCreate__RejectsAnUnauthenticatedCallerWith401(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	ts.console.ok = false

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalFailure(t, recorder, http.StatusUnauthorized, CodeTerminalUnauthenticated)

	if len(ts.server.terminal.registry.snapshot()) != 0 {
		t.Fatal("an unauthenticated create made a session")
	}
	if events := ts.audit.allEvents(); len(events) != 0 {
		t.Fatalf("an unauthenticated create wrote audit events: %+v", events)
	}
}

// KOSD-TC-188 / KOSD-C-95: the submitted target fields decide whether a create
// reaches resolution at all; a malformed type or UID is a 400 with no session.
func TestTerminalTargetOf__RejectsMalformedTypeAndUID(t *testing.T) {
	validNode, failure := terminalTargetOf(terminalCreateRequest{
		TargetType: " NODE ", TargetID: " node-a ", TargetUID: " uid-a ",
	})
	if failure != nil {
		t.Fatalf("valid node: %v", failure)
	}
	if validNode.Type != TerminalTargetTypeNode || validNode.ID != "node-a" || validNode.UID != "uid-a" {
		t.Fatalf("normalized target = %+v", validNode)
	}

	cases := []struct {
		name    string
		request terminalCreateRequest
	}{
		{name: "node with a namespace", request: terminalCreateRequest{TargetType: "node", TargetID: "n", TargetUID: "u", Namespace: "default"}},
		{name: "node with a container", request: terminalCreateRequest{TargetType: "node", TargetID: "n", TargetUID: "u", Container: "shell"}},
		{name: "pod without a namespace", request: terminalCreateRequest{TargetType: "pod", TargetID: "p", TargetUID: "u", Container: "shell"}},
		{name: "pod without a container", request: terminalCreateRequest{TargetType: "pod", TargetID: "p", TargetUID: "u", Namespace: "default"}},
		{name: "unknown type", request: terminalCreateRequest{TargetType: "deployment", TargetID: "d", TargetUID: "u"}},
		{name: "empty target name", request: terminalCreateRequest{TargetType: "node", TargetID: "", TargetUID: "u"}},
		{name: "empty uid", request: terminalCreateRequest{TargetType: "node", TargetID: "n", TargetUID: "  "}},
		{name: "oversized uid", request: terminalCreateRequest{TargetType: "node", TargetID: "n", TargetUID: strings.Repeat("u", 129)}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, failure := terminalTargetOf(testCase.request); failure == nil || failure.Code != CodeInvalidField {
				t.Fatalf("terminalTargetOf(%+v) = %v, want invalid_field", testCase.request, failure)
			}
		})
	}

	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", terminalCreateRequest{
		Extension: terminalTestExtension, TargetType: "deployment", TargetID: "node-a", TargetUID: "uid-a",
	}, nil)
	requireTerminalFailure(t, recorder, http.StatusBadRequest, CodeInvalidField)
	if len(ts.server.terminal.registry.snapshot()) != 0 {
		t.Fatal("an invalid target made a session")
	}
}

// KOSD-TC-184 / KOSD-C-93: target authorization, existence, readiness, executor
// and boundary failures answer with the one failure envelope and leave no
// session behind.
func TestTerminalCreate__ReportsTargetFailuresInTheEnvelope(t *testing.T) {
	cases := []struct {
		name       string
		prepare    func(ts *terminalTestServer)
		request    terminalCreateRequest
		status     int
		code       string
		retryable  bool
		rejectCode string
	}{
		{
			name:    "absent node",
			prepare: func(*terminalTestServer) {},
			request: nodeCreateRequest("node-missing", "uid-missing"),
			status:  http.StatusForbidden, code: CodeTerminalTargetUnavailable, rejectCode: ResultRejected,
		},
		{
			name: "same-name replacement",
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-new", true)
			},
			request: nodeCreateRequest("node-a", "uid-old"),
			status:  http.StatusForbidden, code: CodeTerminalTargetUnavailable, rejectCode: ResultRejected,
		},
		{
			name: "node not ready",
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", false)
			},
			request: nodeCreateRequest("node-a", "uid-a"),
			status:  http.StatusServiceUnavailable, code: CodeTerminalNodeUnreachable, retryable: true, rejectCode: ResultFailed,
		},
		{
			name: "executor unavailable",
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", true)
				ts.executor.available = terminalFailure(CodeTerminalExecutorUnavailable, StageConnect, "executor down")
			},
			request: nodeCreateRequest("node-a", "uid-a"),
			status:  http.StatusServiceUnavailable, code: CodeTerminalExecutorUnavailable, retryable: true, rejectCode: ResultFailed,
		},
		{
			name: "boundary missing",
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", true)
				ts.server.terminal.config.Boundary = nil
			},
			request: nodeCreateRequest("node-a", "uid-a"),
			status:  http.StatusServiceUnavailable, code: CodeTerminalCredentialBoundaryUnavailable, rejectCode: ResultFailed,
		},
		{
			name: "target deleting",
			prepare: func(ts *terminalTestServer) {
				node := ts.addNode("node-a", "uid-a", true)
				node["metadata"].(map[string]any)["deletionTimestamp"] = "2026-01-02T03:00:00Z"
			},
			request: nodeCreateRequest("node-a", "uid-a"),
			status:  http.StatusConflict, code: CodeTerminalTargetEnded, rejectCode: ResultRejected,
		},
		{
			name: "member cannot reach a node",
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", true)
				ts.console.setSession("member", "Member", "console-member")
			},
			request: nodeCreateRequest("node-a", "uid-a"),
			status:  http.StatusForbidden, code: CodeTerminalTargetUnavailable, rejectCode: ResultRejected,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			testCase.prepare(ts)
			recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", testCase.request, nil)
			failure := requireTerminalFailure(t, recorder, testCase.status, testCase.code)
			if failure.Retryable != testCase.retryable {
				t.Fatalf("retryable = %v, want %v (%+v)", failure.Retryable, testCase.retryable, failure)
			}
			if failure.Object != nil || failure.Current != nil {
				t.Fatalf("a target refusal leaked target content: %+v", failure)
			}
			if len(ts.server.terminal.registry.snapshot()) != 0 {
				t.Fatal("a refused create made a session")
			}
			events := ts.audit.allEvents()
			if len(events) != 1 || events[0].Event != TerminalEventReject {
				t.Fatalf("refusal audit = %+v, want one reject event", events)
			}
			if events[0].Result != testCase.rejectCode {
				t.Fatalf("reject result = %q, want %q", events[0].Result, testCase.rejectCode)
			}
		})
	}
}

// KOSD-TC-184 / KOSD-C-12 / KOSD-C-93: an unreachable node or a missing or
// unavailable executor refuses a create with a retryable failure, audits the
// refusal, and lets the same create succeed once service returns.
func TestTerminalCreate__MarksUnavailableExecutorAndNodeRetryable(t *testing.T) {
	cases := []struct {
		name    string
		code    string
		prepare func(ts *terminalTestServer)
		restore func(ts *terminalTestServer)
	}{
		{
			name: "node not ready",
			code: CodeTerminalNodeUnreachable,
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", false)
			},
			restore: func(ts *terminalTestServer) {
				ts.source.objects[0].Object["status"] = map[string]any{"conditions": []any{
					map[string]any{"type": "Ready", "status": "True"},
				}}
			},
		},
		{
			name: "executor not configured",
			code: CodeTerminalExecutorUnavailable,
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", true)
				ts.server.terminal.config.Executor = nil
			},
			restore: func(ts *terminalTestServer) {
				ts.server.terminal.config.Executor = ts.executor
			},
		},
		{
			name: "executor reports unavailable",
			code: CodeTerminalExecutorUnavailable,
			prepare: func(ts *terminalTestServer) {
				ts.addNode("node-a", "uid-a", true)
				ts.executor.available = terminalFailure(CodeTerminalExecutorUnavailable, StageConnect, "executor down")
			},
			restore: func(ts *terminalTestServer) {
				ts.executor.available = nil
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			testCase.prepare(ts)

			request := nodeCreateRequest("node-a", "uid-a")
			recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", request, nil)
			failure := requireTerminalFailure(t, recorder, http.StatusServiceUnavailable, testCase.code)
			if !failure.Retryable || failure.RequiresUserAction || failure.Stage != StageConnect ||
				failure.SideEffects != SideEffectsNone {
				t.Fatalf("transient refusal = %+v, want a retryable connect failure", failure)
			}
			if len(ts.server.terminal.registry.snapshot()) != 0 {
				t.Fatal("an unavailable executor still registered a session")
			}
			events := ts.audit.allEvents()
			if len(events) != 1 || events[0].Event != TerminalEventReject || events[0].Result != ResultFailed {
				t.Fatalf("executor refusal audit = %+v, want one failed reject", events)
			}

			testCase.restore(ts)
			if sessionID, _, _ := ts.create(t, request, nil); sessionID == "" {
				t.Fatal("a create retried after the executor recovered made no session")
			}
		})
	}
}

// KOSD-TC-186 / KOSD-C-94: the fifth live session of one account is a 429 and
// still visible as a rejection, while the four accepted sessions stay.
func TestTerminalCreate__RefusesTheFifthAccountSessionWith429(t *testing.T) {
	ts := newTerminalTestServer()
	for index := range 5 {
		name := "node-" + string(rune('a'+index))
		ts.addNode(name, "uid-"+name, true)
	}

	for index := range TerminalAccountLimit {
		name := "node-" + string(rune('a'+index))
		ts.create(t, nodeCreateRequest(name, "uid-"+name), nil)
	}
	sessionIDs := make([]string, 0)
	for _, session := range ts.server.terminal.registry.snapshot() {
		sessionIDs = append(sessionIDs, session.id)
	}
	if len(sessionIDs) != TerminalAccountLimit {
		t.Fatalf("live sessions = %d, want %d", len(sessionIDs), TerminalAccountLimit)
	}

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", nodeCreateRequest("node-e", "uid-node-e"), nil)
	requireTerminalFailure(t, recorder, http.StatusTooManyRequests, CodeTerminalSessionLimit)
	if len(ts.server.terminal.registry.snapshot()) != TerminalAccountLimit {
		t.Fatal("a refused limit create changed the live session count")
	}
	events := ts.audit.allEvents()
	last := events[len(events)-1]
	if last.Event != TerminalEventReject || last.Result != ResultRejected {
		t.Fatalf("limit refusal audit = %+v", last)
	}
}

// KOSD-TC-183 / KOSD-C-92: a create with an unavailable trail is refused and
// leaves neither a session nor an establish event.
func TestTerminalCreate__ReportsAnUnavailableAuditTrailAndCreatesNothing(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer)
	}{
		{name: "configured trail fails", prepare: func(ts *terminalTestServer) {
			ts.audit.availableErr = errors.New("trail down")
		}},
		{name: "no trail configured", prepare: func(ts *terminalTestServer) {
			ts.server.terminal.config.Audit = nil
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			testCase.prepare(ts)
			recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", nodeCreateRequest("node-a", "uid-a"), nil)
			requireTerminalFailure(t, recorder, http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
			if len(ts.server.terminal.registry.snapshot()) != 0 {
				t.Fatal("a create without a trail made a session")
			}
			if events := ts.audit.allEvents(); len(events) != 0 {
				t.Fatalf("a create without a trail wrote events: %+v", events)
			}
		})
	}
}

// KOSD-TC-183 / KOSD-C-92: a session with a failed idle configuration is not
// created and the failure names the configuration.
func TestTerminalCreate__ReportsAnInvalidIdleSetting(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	ts.server.terminal.config.IdleTimeout = func(context.Context) (int, *Error) {
		return 0, nil
	}
	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalFailure(t, recorder, http.StatusInternalServerError, CodeInternal)
	if len(ts.server.terminal.registry.snapshot()) != 0 {
		t.Fatal("an invalid idle setting made a session")
	}
}

// KOSD-TC-183 / KOSD-TC-188: create, status, attach, input, duplicate input and
// end observe one session through its whole lifecycle.
func TestTerminalSessionLifecycle__RunsCreateAttachInputAndEnd(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)

	requireTerminalOK(t, ts.status(t, sessionID), http.StatusOK)
	if view := decodeTerminalView(t, ts.status(t, sessionID)); view.State != TerminalStateConnecting {
		t.Fatalf("state = %q, want connecting", view.State)
	}

	// A connecting session accepts no input and delivers nothing.
	requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("hello"), "", nil), http.StatusConflict, CodeConflict)
	if sent := ts.channel.sent(); len(sent) != 0 {
		t.Fatalf("a connecting session delivered %d batches", len(sent))
	}

	recorder := ts.attach(t, sessionID, token, nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	if view := decodeTerminalView(t, recorder); view.State != TerminalStateConnected {
		t.Fatalf("attached state = %q, want connected", view.State)
	}
	if len(ts.executor.opened()) != 1 {
		t.Fatalf("attach opened %d channels, want 1", len(ts.executor.opened()))
	}

	recorder = ts.input(t, sessionID, token, 1, []byte("id\n"), "", nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	receipt := decodeTerminalInput(t, recorder)
	if receipt.Result != TerminalReceiptAccepted || receipt.Duplicate {
		t.Fatalf("receipt = %+v, want accepted and not duplicate", receipt)
	}
	if want := base64.StdEncoding.EncodeToString([]byte("ok")); receipt.Output != want {
		t.Fatalf("output = %q, want %q", receipt.Output, want)
	}
	if sent := ts.channel.sent(); len(sent) != 1 || string(sent[0].data) != "id\n" {
		t.Fatalf("delivered batches = %+v", sent)
	}

	// The same sequence returns the first receipt without a second delivery.
	recorder = ts.input(t, sessionID, token, 1, []byte("ignored\n"), "", nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	duplicate := decodeTerminalInput(t, recorder)
	if !duplicate.Duplicate || duplicate.Result != TerminalReceiptAccepted {
		t.Fatalf("duplicate receipt = %+v", duplicate)
	}
	if sent := ts.channel.sent(); len(sent) != 1 {
		t.Fatalf("duplicate delivered %d batches, want 1", len(sent))
	}

	recorder = ts.end(t, sessionID)
	requireTerminalOK(t, recorder, http.StatusOK)
	ended := decodeTerminalView(t, recorder)
	if ended.State != TerminalStateClosed || ended.Reason != TerminalReasonEnded {
		t.Fatalf("ended view = %+v", ended)
	}
	if ended.Usage.Account != 0 || ended.Usage.Target != 0 {
		t.Fatalf("ended usage = %+v, want 0/0", ended.Usage)
	}

	// The token dies with the session, and a repeated end has no second effect.
	requireTerminalFailure(t, ts.input(t, sessionID, token, 2, []byte("id\n"), "", nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)

	endEvents := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			endEvents++
		}
	}
	if endEvents != 1 {
		t.Fatalf("end events = %d, want 1", endEvents)
	}
}

// KOSD-TC-183 / KOSD-C-92: a duplicate sequence is audited as duplicate with
// the original receipt and never reaches the executor again.
func TestTerminalInput__AuditsDuplicateSequenceWithoutRedelivery(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	requireTerminalOK(t, ts.input(t, sessionID, token, 1, []byte("one"), "", nil), http.StatusOK)
	requireTerminalOK(t, ts.input(t, sessionID, token, 1, []byte("two"), "", nil), http.StatusOK)
	if sent := ts.channel.sent(); len(sent) != 1 || string(sent[0].data) != "one" {
		t.Fatalf("delivered batches = %+v", sent)
	}

	inputEvents := 0
	duplicates := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event != TerminalEventInput {
			continue
		}
		inputEvents++
		if event.Result == TerminalReceiptDuplicate {
			duplicates++
			if event.Receipt != TerminalReceiptAccepted {
				t.Fatalf("duplicate audit receipt = %q", event.Receipt)
			}
		}
	}
	if inputEvents != 2 || duplicates != 1 {
		t.Fatalf("input events = %d, duplicate events = %d", inputEvents, duplicates)
	}
}

// KOSD-TC-183 / KOSD-C-92: a batch still in flight answers unknown without
// delivering the batch a second time.
func TestTerminalInput__AnswersUnknownForAnInFlightSequence(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	session := ts.session(t, sessionID)
	session.mu.Lock()
	session.pending[7] = true
	session.mu.Unlock()

	recorder := ts.input(t, sessionID, token, 7, []byte("batch"), "", nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	answer := decodeTerminalInput(t, recorder)
	if answer.Result != TerminalReceiptUnknown || !answer.Duplicate {
		t.Fatalf("in-flight answer = %+v", answer)
	}
	if sent := ts.channel.sent(); len(sent) != 0 {
		t.Fatalf("an in-flight duplicate delivered %d batches", len(sent))
	}
}

// KOSD-TC-183 / KOSD-C-92: one batch is bounded at 64 KiB; the boundary is
// accepted and one byte beyond it is refused before delivery.
func TestTerminalInput__EnforcesThe64KiBBatchBound(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	atLimit := bytes.Repeat([]byte("a"), maximumTerminalInputBytes)
	requireTerminalOK(t, ts.input(t, sessionID, token, 1, atLimit, "", nil), http.StatusOK)
	sent := ts.channel.sent()
	if len(sent) != 1 || len(sent[0].data) != maximumTerminalInputBytes {
		t.Fatalf("boundary batch = %d sends with %d bytes", len(sent), len(sent[0].data))
	}

	overLimit := bytes.Repeat([]byte("b"), maximumTerminalInputBytes+1)
	failure := requireTerminalFailure(t, ts.input(t, sessionID, token, 2, overLimit, "", nil), http.StatusBadRequest, CodeInvalidField)
	if !strings.Contains(failure.Message, "64 KiB") {
		t.Fatalf("oversize message = %q, want it to name the bound", failure.Message)
	}
	if sent := ts.channel.sent(); len(sent) != 1 {
		t.Fatalf("an oversize batch reached the executor: %d sends", len(sent))
	}
}

// KOSD-TC-183: malformed batches are refused with invalid_field and never
// reach the executor.
func TestTerminalInput__RejectsMalformedBatchesWithoutDelivery(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	cases := []struct {
		name     string
		sequence uint64
		data     string
	}{
		{name: "zero sequence", sequence: 0, data: base64.StdEncoding.EncodeToString([]byte("x"))},
		{name: "not base64", sequence: 1, data: "%%%"},
		{name: "empty batch", sequence: 2, data: ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			body := terminalInputRequest{Sequence: testCase.sequence, Data: testCase.data}
			recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/input", body, map[string]string{
				"Authorization": "Bearer " + token,
			})
			requireTerminalFailure(t, recorder, http.StatusBadRequest, CodeInvalidField)
		})
	}
	if sent := ts.channel.sent(); len(sent) != 0 {
		t.Fatalf("malformed batches reached the executor: %d sends", len(sent))
	}
}

// KOSD-TC-183 / KOSD-C-92: a batch whose delivery cannot be confirmed is a
// 409 conflict with unknown side effects; the session stays live, the audit
// records the sequence and the unknown receipt, and the sequence is never
// delivered again.
func TestTerminalInput__AnswersUnconfirmedDeliveryAsConflict(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	ts.channel.sendErr = errors.New("executor lost the batch")

	failure := requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), "", nil), http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || len(failure.Applied) != 0 {
		t.Fatalf("failure envelope = %+v", failure)
	}
	if !failure.RequiresUserAction {
		t.Fatalf("an unconfirmed batch must not be retried automatically: %+v", failure)
	}
	if failure.Retryable {
		t.Fatalf("an unconfirmed batch must not be retryable: %+v", failure)
	}
	session := ts.session(t, sessionID)
	if state, _ := ts.sessionState(session); state != TerminalStateConnected {
		t.Fatalf("state = %q, want connected", state)
	}
	session.mu.Lock()
	receipt, found := session.receipts[1]
	session.mu.Unlock()
	if !found || receipt.Result != TerminalReceiptUnknown {
		t.Fatalf("failed sequence receipt = %+v (found %v)", receipt, found)
	}
	if events := ts.audit.eventsFor(sessionID); len(events) != 2 || events[1].Event != TerminalEventInput ||
		events[1].Result != TerminalReceiptUnknown || events[1].Receipt != TerminalReceiptUnknown ||
		events[1].Sequence == nil || *events[1].Sequence != 1 {
		t.Fatalf("input audit after an unconfirmed batch = %+v", events)
	}
	// The already claimed sequence answers duplicate unknown without resending.
	ts.channel.sendErr = nil
	duplicate := ts.input(t, sessionID, token, 1, []byte("x"), "", nil)
	requireTerminalOK(t, duplicate, http.StatusOK)
	response := decodeTerminalInput(t, duplicate)
	if !response.Duplicate || response.Result != TerminalReceiptUnknown {
		t.Fatalf("duplicate after an unconfirmed batch = %+v", response)
	}
	if sends := ts.channel.sent(); len(sends) != 0 {
		t.Fatalf("a duplicate resent the batch: %d sends", len(sends))
	}
}

// KOSD-TC-183 / KOSD-C-92: a provable executor failure ends the session with
// its own error class and unknown side effects rather than claiming the batch
// was applied.
func TestTerminalInput__EndsTheSessionOnAProvableExecutorFailure(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	ts.channel.sendErr = ErrTerminalExecutorUnavailable

	failure := requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), "", nil), http.StatusServiceUnavailable, CodeTerminalExecutorUnavailable)
	if failure.SideEffects != SideEffectsUnknown || len(failure.Applied) != 0 {
		t.Fatalf("failure envelope = %+v", failure)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateFailed || reason != CodeTerminalExecutorUnavailable {
		t.Fatalf("close = %q/%q, want failed/%q", state, reason, CodeTerminalExecutorUnavailable)
	}
	if events := ts.audit.eventsFor(sessionID); len(events) != 3 || events[1].Event != TerminalEventInput ||
		events[1].Receipt != TerminalReceiptUnknown || events[2].Event != TerminalEventEnd || events[2].Reason != CodeTerminalExecutorUnavailable {
		t.Fatalf("audit after a provable failure = %+v", events)
	}
}

// KOSD-TC-183 / KOSD-C-92: a delivery whose audit record cannot be written
// ends every live session and answers 503.
func TestTerminalInput__EndsSessionsWhenTheAuditRecordFails(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	ts.audit.appendErr = errors.New("trail down")

	requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), "", nil), http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
	if sent := ts.channel.sent(); len(sent) != 1 {
		t.Fatalf("the batch was not delivered before the audit failure: %d sends", len(sent))
	}
	state, _ := ts.sessionState(ts.session(t, sessionID))
	if state != TerminalStateFailed {
		t.Fatalf("state = %q, want failed after a failed audit record", state)
	}
}

// KOSD-TC-188: a connected session whose channel disappeared ends as an
// executor failure instead of silently dropping the batch.
func TestTerminalInput__EndsASessionWithoutAChannel(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	session := ts.session(t, sessionID)
	session.mu.Lock()
	session.channel = nil
	session.mu.Unlock()

	failure := requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), "", nil), http.StatusServiceUnavailable, CodeTerminalExecutorUnavailable)
	if failure.Retryable {
		t.Fatalf("input on a session without a channel must not be retryable: %+v", failure)
	}
	if sent := ts.channel.sent(); len(sent) != 0 {
		t.Fatalf("a session without a channel delivered %d batches", len(sent))
	}
	state, _ := ts.sessionState(session)
	if state != TerminalStateFailed {
		t.Fatalf("state = %q, want failed", state)
	}
}

// KOSD-TC-186 / KOSD-C-94: an idle connected session is closed with the idle
// reason and refuses the next batch even while its token is still valid.
func TestTerminalInput__ClosesAnIdleSessionAndRefusesTheBatch(t *testing.T) {
	ts := newTerminalTestServer()
	ts.server.terminal.config.IdleTimeout = func(context.Context) (int, *Error) { return 1, nil }
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	ts.clock.Advance(2 * time.Minute)

	requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), "", nil), http.StatusConflict, CodeConflict)
	if sent := ts.channel.sent(); len(sent) != 0 {
		t.Fatalf("an idle session delivered %d batches", len(sent))
	}
	state, reason := ts.sessionState(ts.session(t, sessionID))
	if state != TerminalStateClosed || reason != TerminalReasonIdle {
		t.Fatalf("idle close = %q/%q", state, reason)
	}
}

// KOSD-TC-182 / KOSD-C-91: the token is the only credential; a foreign session,
// account, target or origin is forbidden, and the token never falls back to a
// cookie or another identity.
func TestTerminalToken__RefusesForeignSessionAndBindingMismatch(t *testing.T) {
	cases := []struct {
		name    string
		request func(t *testing.T, ts *terminalTestServer, sessionID, token, otherSession string) *httptest.ResponseRecorder
		status  int
		code    string
	}{
		{
			name: "no credential",
			request: func(t *testing.T, ts *terminalTestServer, sessionID, token, _ string) *httptest.ResponseRecorder {
				return ts.attach(t, sessionID, "", nil)
			},
			status: http.StatusUnauthorized, code: CodeTerminalUnauthenticated,
		},
		{
			name: "unknown token",
			request: func(t *testing.T, ts *terminalTestServer, sessionID, _, _ string) *httptest.ResponseRecorder {
				return ts.attach(t, sessionID, "not-a-token", nil)
			},
			status: http.StatusUnauthorized, code: CodeTerminalUnauthenticated,
		},
		{
			name: "token on another session path",
			request: func(t *testing.T, ts *terminalTestServer, _, token, otherSession string) *httptest.ResponseRecorder {
				return ts.attach(t, otherSession, token, nil)
			},
			status: http.StatusForbidden, code: CodeTerminalForbidden,
		},
		{
			name: "account query mismatch",
			request: func(t *testing.T, ts *terminalTestServer, sessionID, token, _ string) *httptest.ResponseRecorder {
				return ts.attach(t, sessionID, token, nil)
			},
			status: http.StatusForbidden, code: CodeTerminalForbidden,
		},
		{
			name: "target uid query mismatch",
			request: func(t *testing.T, ts *terminalTestServer, sessionID, token, _ string) *httptest.ResponseRecorder {
				return ts.attach(t, sessionID, token, nil)
			},
			status: http.StatusForbidden, code: CodeTerminalForbidden,
		},
		{
			name: "origin mismatch",
			request: func(t *testing.T, ts *terminalTestServer, sessionID, token, _ string) *httptest.ResponseRecorder {
				return ts.attach(t, sessionID, token, map[string]string{"Origin": "https://evil.example"})
			},
			status: http.StatusForbidden, code: CodeTerminalForbidden,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			ts.addNode("node-b", "uid-b", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), map[string]string{"Origin": "https://console.example"})
			otherSession, _, _ := ts.create(t, nodeCreateRequest("node-b", "uid-b"), map[string]string{"Origin": "https://console.example"})

			var recorder *httptest.ResponseRecorder
			switch testCase.name {
			case "account query mismatch":
				path := "/api/v1/terminal/sessions/" + sessionID + "/attach?account=someone-else"
				recorder = ts.request(t, http.MethodPost, path, nil, map[string]string{
					"Authorization": "Bearer " + token, "Origin": "https://console.example",
				})
			case "target uid query mismatch":
				path := "/api/v1/terminal/sessions/" + sessionID + "/attach?targetUid=uid-other"
				recorder = ts.request(t, http.MethodPost, path, nil, map[string]string{
					"Authorization": "Bearer " + token, "Origin": "https://console.example",
				})
			default:
				recorder = testCase.request(t, ts, sessionID, token, otherSession)
			}
			requireTerminalFailure(t, recorder, testCase.status, testCase.code)
		})
	}

	t.Run("lowercase bearer prefix", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach", nil, map[string]string{
			"Authorization": "bearer " + token,
		})
		requireTerminalOK(t, recorder, http.StatusOK)
	})
}

// KOSD-TC-182 / KOSD-C-91: a token dies with the console session, the
// declaring component's uninstall, or its own five-minute lifetime, and the
// session is closed with the matching reason.
func TestTerminalToken__DiesWithConsoleExtensionAndExpiry(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer)
		reason  string
	}{
		{
			name: "console session ended",
			prepare: func(ts *terminalTestServer) {
				ts.console.end("console-owner")
			},
			reason: TerminalReasonUnauthenticated,
		},
		{
			name: "component uninstalled",
			prepare: func(ts *terminalTestServer) {
				ts.extensions.set(terminalTestExtension, false)
			},
			reason: TerminalReasonComponentUninstalled,
		},
		{
			name: "token expired",
			prepare: func(ts *terminalTestServer) {
				ts.clock.Advance(TerminalTokenLifetime)
			},
			reason: TerminalReasonTokenExpired,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			testCase.prepare(ts)

			requireTerminalFailure(t, ts.attach(t, sessionID, token, nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)
			state, reason := ts.sessionState(ts.session(t, sessionID))
			if state != TerminalStateClosed || reason != testCase.reason {
				t.Fatalf("close = %q/%q, want closed/%q", state, reason, testCase.reason)
			}
			if len(ts.executor.opened()) != 0 {
				t.Fatalf("a dead token opened %d channels", len(ts.executor.opened()))
			}
		})
	}
}

// KOSD-TC-182 / KOSD-C-90: when more than one termination condition is true at
// the same check, the first row of the table decides the attach response, the
// settled session, the authorized GET and the single end audit.
func TestTerminalToken__SettlesCompositeConditionsByTerminationPriority(t *testing.T) {
	cases := []struct {
		name       string
		prepare    func(ts *terminalTestServer)
		statusCode int
		failure    string
		state      string
		reason     string
	}{
		{
			name: "login loss precedes component inactivity",
			prepare: func(ts *terminalTestServer) {
				ts.console.end("console-owner")
				ts.extensions.set(terminalTestExtension, false)
				ts.extensions.setPhase(terminalTestExtension, "Disabled")
			},
			statusCode: http.StatusUnauthorized,
			failure:    CodeTerminalUnauthenticated,
			state:      TerminalStateClosed,
			reason:     TerminalReasonUnauthenticated,
		},
		{
			name: "confirmed revocation precedes component inactivity",
			prepare: func(ts *terminalTestServer) {
				ts.console.setSession("owner", "Member", "console-owner")
				ts.extensions.set(terminalTestExtension, false)
				ts.extensions.setPhase(terminalTestExtension, "Disabled")
			},
			statusCode: http.StatusForbidden,
			failure:    CodeTerminalTargetUnavailable,
			state:      TerminalStateFailed,
			reason:     CodeTerminalTargetUnavailable,
		},
		{
			name: "component inactivity precedes token expiry",
			prepare: func(ts *terminalTestServer) {
				ts.extensions.set(terminalTestExtension, false)
				ts.extensions.setPhase(terminalTestExtension, "Disabled")
				ts.clock.Advance(TerminalTokenLifetime)
			},
			statusCode: http.StatusUnauthorized,
			failure:    CodeTerminalUnauthenticated,
			state:      TerminalStateClosed,
			reason:     TerminalReasonComponentDisabled,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			testCase.prepare(ts)
			requireTerminalFailure(t, ts.attach(t, sessionID, token, nil), testCase.statusCode, testCase.failure)
			state, reason := ts.sessionState(ts.session(t, sessionID))
			if state != testCase.state || reason != testCase.reason {
				t.Fatalf("session = %q/%q, want %q/%q", state, reason, testCase.state, testCase.reason)
			}
			if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != testCase.state || got.Reason != testCase.reason {
				t.Fatalf("authorized GET = %q/%q, want %q/%q", got.State, got.Reason, testCase.state, testCase.reason)
			}
			if len(ts.executor.opened()) != 0 {
				t.Fatalf("a refused attach opened %d channels", len(ts.executor.opened()))
			}
			ends := 0
			for _, event := range ts.audit.eventsFor(sessionID) {
				if event.Event == TerminalEventEnd {
					ends++
					if event.Reason != testCase.reason {
						t.Fatalf("end audit reason = %q, want %s", event.Reason, testCase.reason)
					}
				}
			}
			if ends != 1 {
				t.Fatalf("end audits = %d, want 1", ends)
			}
		})
	}
}

// KOSD-TC-182: renewing delivers a fresh token, invalidates the old one, and
// leaves the idle clock where attach set it.
func TestTerminalRenew__IssuesANewTokenWithoutResettingIdle(t *testing.T) {
	ts := newTerminalTestServer()
	ts.server.terminal.config.IdleTimeout = func(context.Context) (int, *Error) { return 1, nil }
	ts.addNode("node-a", "uid-a", true)
	sessionID, original, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, original, nil), http.StatusOK)
	ts.clock.Advance(30 * time.Second)

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/renew", nil, nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	renewed := decodeTerminalCreate(t, recorder)
	if renewed.SessionID != sessionID {
		t.Fatalf("renewed session = %q, want %q", renewed.SessionID, sessionID)
	}
	if renewed.Token == "" || renewed.Token == original {
		t.Fatalf("renewed token = %q, want a fresh one", renewed.Token)
	}
	if renewed.State != TerminalStateConnected {
		t.Fatalf("renewed state = %q, want connected", renewed.State)
	}
	if len(ts.audit.eventsFor(sessionID)) != 2 {
		t.Fatalf("audit events = %+v, want establish, renew", ts.audit.eventsFor(sessionID))
	}

	requireTerminalFailure(t, ts.attach(t, sessionID, original, nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)
	requireTerminalOK(t, ts.attach(t, sessionID, renewed.Token, nil), http.StatusOK)

	ts.clock.Advance(45 * time.Second)
	requireTerminalFailure(t, ts.input(t, sessionID, renewed.Token, 1, []byte("x"), "", nil), http.StatusConflict, CodeConflict)
	_, reason := ts.sessionState(ts.session(t, sessionID))
	if reason != TerminalReasonIdle {
		t.Fatalf("reason = %q, want idle; renewal must not reset the idle clock", reason)
	}
}

// KOSD-TC-182: only the session's own account may renew, even when an Owner
// may read the session.
func TestTerminalRenew__RefusesAnotherAccountsSession(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, _, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	ts.console.setSession("other", "Owner", "console-other")

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/renew", nil, nil)
	requireTerminalFailure(t, recorder, http.StatusForbidden, CodeTerminalForbidden)
	if state, _ := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateConnecting {
		t.Fatalf("state = %q, want the session untouched", state)
	}
}

// KOSD-TC-182: an expired token cannot renew and the session closes with the
// token-expiry reason.
func TestTerminalRenew__RefusesAnExpiredTokenAndClosesTheSession(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, _, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	ts.clock.Advance(TerminalTokenLifetime)

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/renew", nil, nil)
	requireTerminalFailure(t, recorder, http.StatusUnauthorized, CodeTerminalUnauthenticated)
	state, reason := ts.sessionState(ts.session(t, sessionID))
	if state != TerminalStateClosed || reason != TerminalReasonTokenExpired {
		t.Fatalf("close = %q/%q, want closed/token expired", state, reason)
	}
}

// KOSD-TC-188: reading a session expires its token and reports the closed view
// with the reason and the freed slot.
func TestTerminalStatus__ExpiresATokenAndReportsItInTheView(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, _, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	ts.clock.Advance(TerminalTokenLifetime)

	recorder := ts.status(t, sessionID)
	requireTerminalOK(t, recorder, http.StatusOK)
	view := decodeTerminalView(t, recorder)
	if view.State != TerminalStateClosed || view.Reason != TerminalReasonTokenExpired {
		t.Fatalf("expired view = %+v", view)
	}
	if view.Usage.Account != 0 || view.Usage.Target != 0 {
		t.Fatalf("expired usage = %+v, want 0/0", view.Usage)
	}
}

// KOSD-TC-184 / KOSD-C-96: a member cannot read another account's session,
// while the global Owner can read every session.
func TestTerminalStatus__HidesAnotherAccountsSessionFromMembers(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, _, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)

	ts.console.setSession("member", "Member", "console-member")
	requireTerminalFailure(t, ts.status(t, sessionID), http.StatusForbidden, CodeTerminalForbidden)

	ts.console.setSession("owner-two", "Owner", "console-owner-two")
	requireTerminalOK(t, ts.status(t, sessionID), http.StatusOK)

	requireTerminalFailure(t, ts.status(t, "ts-missing"), http.StatusForbidden, CodeTerminalForbidden)
}

// KOSD-TC-185 / KOSD-C-96: one audit page defaults to 50 events, an explicit
// limit is capped at 200, and a malformed limit is invalid_field.
func TestTerminalAudit__BoundsPagesAt50And200(t *testing.T) {
	cases := []struct {
		name      string
		query     string
		wantLimit int
		wantAfter int64
		invalid   bool
	}{
		{name: "default page", query: "", wantLimit: terminalAuditPageSize},
		{name: "explicit limit", query: "?limit=7", wantLimit: 7},
		{name: "limit above the cap", query: "?limit=500", wantLimit: terminalAuditMaxPage},
		{name: "cursor resumes after the event", query: "?limit=2&cursor=5", wantLimit: 2, wantAfter: 5},
		{name: "zero limit", query: "?limit=0", invalid: true},
		{name: "non-numeric limit", query: "?limit=abc", invalid: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			events := make([]TerminalEvent, 0, terminalAuditMaxPage+60)
			for index := 1; index <= terminalAuditMaxPage+60; index++ {
				events = append(events, TerminalEvent{
					ID: int64(index), Actor: "owner", SessionID: "ts-page",
					Event: TerminalEventInput, Result: ResultAccepted,
				})
			}
			ts.audit.seed(events...)

			recorder := ts.request(t, http.MethodGet, "/api/v1/terminal/sessions/ts-page/audit"+testCase.query, nil, nil)
			if testCase.invalid {
				requireTerminalFailure(t, recorder, http.StatusBadRequest, CodeInvalidField)
				return
			}
			requireTerminalOK(t, recorder, http.StatusOK)
			page := decodeTerminalAudit(t, recorder)
			if len(page.Items) != testCase.wantLimit {
				t.Fatalf("page items = %d, want %d", len(page.Items), testCase.wantLimit)
			}
			if testCase.wantLimit < len(events) && page.NextCursor == "" {
				t.Fatal("a truncated page carries no cursor")
			}
			reads := ts.audit.readCalls()
			if len(reads) != 2 || reads[1].limit != testCase.wantLimit || reads[1].after != testCase.wantAfter {
				t.Fatalf("audit reads = %+v, want a page with limit %d after %d", reads, testCase.wantLimit, testCase.wantAfter)
			}
		})
	}
}

// KOSD-TC-185 / KOSD-C-96: an absent session and another account's session
// answer alike, so a caller learns nothing about existence.
func TestTerminalAudit__HidesAbsentAndForeignSessionsAlike(t *testing.T) {
	ts := newTerminalTestServer()
	ts.audit.seed(
		TerminalEvent{ID: 1, Actor: "alice", SessionID: "ts-alice", Event: TerminalEventEstablish, Result: ResultAccepted},
		TerminalEvent{ID: 2, Actor: "alice", SessionID: "ts-alice", Event: TerminalEventEnd, Result: ResultAccepted},
	)

	ts.console.setSession("bob", "Member", "console-bob")
	foreign := decodeTerminalError(t, ts.request(t, http.MethodGet, "/api/v1/terminal/sessions/ts-alice/audit", nil, nil))
	absent := decodeTerminalError(t, ts.request(t, http.MethodGet, "/api/v1/terminal/sessions/ts-nobody/audit", nil, nil))
	if foreign.Code != CodeTerminalForbidden || absent.Code != CodeTerminalForbidden {
		t.Fatalf("codes = %s/%s, want terminal_forbidden", foreign.Code, absent.Code)
	}
	if foreign.Message != absent.Message {
		t.Fatalf("messages differ: %q vs %q, leaking existence", foreign.Message, absent.Message)
	}

	ts.console.setSession("owner", "Owner", "console-owner")
	recorder := ts.request(t, http.MethodGet, "/api/v1/terminal/sessions/ts-alice/audit", nil, nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	if page := decodeTerminalAudit(t, recorder); len(page.Items) == 0 {
		t.Fatal("the Owner read no audit events")
	}
}

// KOSD-TC-185: a missing or failing trail is a 503, never an empty page.
func TestTerminalAudit__ReportsAnUnavailableTrailAs503(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer)
	}{
		{name: "no trail configured", prepare: func(ts *terminalTestServer) {
			ts.server.terminal.config.Audit = nil
		}},
		{name: "trail read fails", prepare: func(ts *terminalTestServer) {
			ts.audit.readErr = errors.New("database down")
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			testCase.prepare(ts)
			recorder := ts.request(t, http.MethodGet, "/api/v1/terminal/sessions/ts-audit/audit", nil, nil)
			requireTerminalFailure(t, recorder, http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
		})
	}
}

// KOSD-TC-184 / KOSD-C-95: the global Owner reads the node inventory with one
// node identity per node and a stale marker from the observation time.
func TestTerminalNodes__ListsFreshAndStaleNodesForTheOwner(t *testing.T) {
	ts := newTerminalTestServer()
	now := ts.clock.Now()
	ts.source.objects = append(ts.source.objects,
		ObservedObject{Object: map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": "node-fresh", "uid": "uid-fresh"},
		}, ObservedAt: now},
		ObservedObject{Object: map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": "node-stale", "uid": "uid-stale"},
		}, ObservedAt: now.Add(-StaleThreshold - time.Second)},
	)

	recorder := ts.request(t, http.MethodGet, "/api/v1/terminal/nodes?extension="+terminalTestExtension, nil, nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	var list terminalNodeList
	if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode node list: %v", err)
	}
	if len(list.Items) != 2 {
		t.Fatalf("node items = %d, want 2", len(list.Items))
	}
	byName := map[string]terminalNodeTarget{}
	for _, item := range list.Items {
		byName[item.TargetID] = item
		if item.TargetType != TerminalTargetTypeNode || item.Namespace != "" || item.Container != "" {
			t.Fatalf("node item = %+v", item)
		}
		if len(item.ExecutionIdentities) != 1 || item.ExecutionIdentities[0] != TerminalNodeIdentity {
			t.Fatalf("node identities = %+v", item.ExecutionIdentities)
		}
	}
	fresh, found := byName["node-fresh"]
	if !found || fresh.Stale || fresh.TargetUID != "uid-fresh" {
		t.Fatalf("fresh node = %+v (found %v)", fresh, found)
	}
	stale, found := byName["node-stale"]
	if !found || !stale.Stale || stale.TargetUID != "uid-stale" {
		t.Fatalf("stale node = %+v (found %v)", stale, found)
	}
}

// KOSD-TC-184 / KOSD-C-95: only the global Owner reads the inventory, and a
// source failure is a 503 rather than an empty list.
func TestTerminalNodes__RefusesNonOwnersInactiveComponentsAndSourceFailures(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer)
		query   string
		status  int
		code    string
	}{
		{
			name: "member",
			prepare: func(ts *terminalTestServer) {
				ts.console.setSession("member", "Member", "console-member")
			},
			query: "?extension=" + terminalTestExtension, status: http.StatusForbidden, code: CodeTerminalForbidden,
		},
		{
			name: "inactive component",
			prepare: func(ts *terminalTestServer) {
				ts.extensions.set(terminalTestExtension, false)
			},
			query: "?extension=" + terminalTestExtension, status: http.StatusUnprocessableEntity, code: CodeCapabilityMissing,
		},
		{
			name:    "missing extension",
			prepare: func(*terminalTestServer) {},
			query:   "", status: http.StatusBadRequest, code: CodeInvalidField,
		},
		{
			name: "source failure",
			prepare: func(ts *terminalTestServer) {
				ts.source.listErr = errors.New("cluster unavailable")
			},
			query: "?extension=" + terminalTestExtension, status: http.StatusServiceUnavailable, code: CodeTerminalTargetSourceUnavailable,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			testCase.prepare(ts)
			recorder := ts.request(t, http.MethodGet, "/api/v1/terminal/nodes"+testCase.query, nil, nil)
			requireTerminalFailure(t, recorder, testCase.status, testCase.code)
		})
	}
}

// KOSD-TC-182 / KOSD-C-93: an attach whose executor cannot open the channel
// reports the mapped failure and leaves the session failed.
func TestTerminalAttach__MapsExecutorFailuresToTheEnvelope(t *testing.T) {
	cases := []struct {
		name    string
		openErr error
		status  int
		code    string
	}{
		{name: "node unreachable", openErr: ErrTerminalNodeUnreachable, status: http.StatusServiceUnavailable, code: CodeTerminalNodeUnreachable},
		{name: "target ended", openErr: ErrTerminalTargetEnded, status: http.StatusConflict, code: CodeTerminalTargetEnded},
		{name: "credential boundary", openErr: ErrTerminalCredentialBoundary, status: http.StatusServiceUnavailable, code: CodeTerminalCredentialBoundaryUnavailable},
		{name: "other executor failure", openErr: errors.New("executor crashed"), status: http.StatusServiceUnavailable, code: CodeTerminalExecutorUnavailable},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			ts.executor.openErr = testCase.openErr

			failure := requireTerminalFailure(t, ts.attach(t, sessionID, token, nil), testCase.status, testCase.code)
			if failure.Retryable {
				t.Fatalf("an attach that ended the session must not be retryable: %+v", failure)
			}
			if state, _ := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateFailed {
				t.Fatalf("state = %q, want failed", state)
			}
		})
	}
}

// KOSD-TC-186 / KOSD-C-94: the registry holds four slots per account and per
// target, releases them on close, and lets a repeated live create reuse one.
func TestTerminalRegistry__EnforcesAccountAndTargetLimits(t *testing.T) {
	registry := newTerminalRegistry()
	newSession := func(id, account, targetUID string) *terminalSession {
		return &terminalSession{
			id: id, account: account, extension: terminalTestExtension,
			target: TerminalTarget{Type: TerminalTargetTypeNode, ID: targetUID, UID: targetUID},
			state:  TerminalStateConnecting,
		}
	}

	for index := range TerminalAccountLimit {
		stored, failure := registry.insert(newSession("account-"+string(rune('a'+index)), "one-account", "target-"+string(rune('a'+index))))
		if failure != nil || stored == nil {
			t.Fatalf("insert %d = %v, %v", index, stored, failure)
		}
	}
	if _, failure := registry.insert(newSession("account-over", "one-account", "target-other")); failure == nil || failure.Code != CodeTerminalSessionLimit {
		t.Fatalf("fifth account session = %v, want a session-limit failure", failure)
	}

	otherRegistry := newTerminalRegistry()
	for index := range TerminalTargetLimit {
		stored, failure := otherRegistry.insert(newSession("target-"+string(rune('a'+index)), "account-"+string(rune('a'+index)), "shared-uid"))
		if failure != nil || stored == nil {
			t.Fatalf("target insert %d = %v, %v", index, stored, failure)
		}
	}
	if _, failure := otherRegistry.insert(newSession("target-over", "account-over", "shared-uid")); failure == nil || failure.Code != CodeTerminalSessionLimit {
		t.Fatalf("fifth target session = %v, want a session-limit failure", failure)
	}

	// A repeated create for the same account, component, target and container
	// reuses the live session and takes no second slot.
	repeated := newSession("account-repeat", "one-account", "target-b")
	stored, failure := registry.insert(repeated)
	if failure != nil {
		t.Fatalf("repeated insert: %v", failure)
	}
	if stored == nil || stored.account != "one-account" {
		t.Fatalf("repeated insert stored = %+v", stored)
	}

	// Closing frees the slot, so a later session may take it.
	session, ok := registry.get("account-a")
	if !ok {
		t.Fatal("the first account session is missing")
	}
	session.mu.Lock()
	session.state = TerminalStateClosed
	session.mu.Unlock()
	registry.release(session)
	if usage, _ := registry.counts("one-account", "target-a"); usage != TerminalAccountLimit-1 {
		t.Fatalf("account usage after release = %d", usage)
	}
	if _, failure := registry.insert(newSession("account-replacement", "one-account", "target-new")); failure != nil {
		t.Fatalf("insert after release: %v", failure)
	}
}

// KOSD-TC-186 / KOSD-C-94: the sweep closes sessions whose component stopped,
// whose token ran out, or whose idle bound elapsed.
func TestTerminalSweep__ClosesInactiveExpiredAndIdleSessions(t *testing.T) {
	clock := newTerminalTestClock()
	extensions := newFakeTerminalExtensions(terminalTestExtension)
	extensions.setPhase("disabled-ext", "Disabled")
	audit := &fakeTerminalAudit{}
	service := newTerminalService(TerminalConfig{
		Console:    newFakeTerminalConsole("owner", "Owner", "console-owner"),
		Audit:      audit,
		Extensions: extensions,
	}, clock.Now, slog.New(slog.DiscardHandler))
	now := clock.Now()

	sessions := []*terminalSession{
		{
			id: "sweep-inactive", account: "a1", extension: "uninstalled",
			target: TerminalTarget{Type: TerminalTargetTypeNode, ID: "n1", UID: "u1"},
			state:  TerminalStateConnecting, tokenExpires: now.Add(time.Hour),
			receipts: map[uint64]TerminalReceipt{}, pending: map[uint64]bool{},
		},
		{
			id: "sweep-expired", account: "a2", extension: terminalTestExtension,
			target: TerminalTarget{Type: TerminalTargetTypeNode, ID: "n2", UID: "u2"},
			state:  TerminalStateConnecting, tokenExpires: now.Add(-time.Second),
			receipts: map[uint64]TerminalReceipt{}, pending: map[uint64]bool{},
		},
		{
			id: "sweep-idle", account: "a3", extension: terminalTestExtension,
			target: TerminalTarget{Type: TerminalTargetTypeNode, ID: "n3", UID: "u3"},
			state:  TerminalStateConnected, idleMinutes: 1, lastActive: now.Add(-2 * time.Minute),
			tokenExpires: now.Add(time.Hour),
			receipts:     map[uint64]TerminalReceipt{}, pending: map[uint64]bool{},
		},
		{
			id: "sweep-live", account: "a4", extension: terminalTestExtension,
			target: TerminalTarget{Type: TerminalTargetTypeNode, ID: "n4", UID: "u4"},
			state:  TerminalStateConnecting, idleMinutes: 10, lastActive: now,
			tokenExpires: now.Add(time.Hour),
			receipts:     map[uint64]TerminalReceipt{}, pending: map[uint64]bool{},
		},
		{
			id: "sweep-disabled", account: "a5", extension: "disabled-ext",
			target: TerminalTarget{Type: TerminalTargetTypeNode, ID: "n5", UID: "u5"},
			state:  TerminalStateConnecting, tokenExpires: now.Add(time.Hour),
			receipts: map[uint64]TerminalReceipt{}, pending: map[uint64]bool{},
		},
	}
	for _, session := range sessions {
		if _, failure := service.registry.insert(session); failure != nil {
			t.Fatalf("insert %s: %v", session.id, failure)
		}
	}

	if closed := service.sweep(context.Background()); closed != 4 {
		t.Fatalf("sweep closed %d sessions, want 4", closed)
	}
	if state, reason := sessions[0].state, sessions[0].reason; state != TerminalStateClosed || reason != TerminalReasonComponentUninstalled {
		t.Fatalf("inactive close = %q/%q", state, reason)
	}
	if state, reason := sessions[1].state, sessions[1].reason; state != TerminalStateClosed || reason != TerminalReasonTokenExpired {
		t.Fatalf("expired close = %q/%q", state, reason)
	}
	if state, reason := sessions[2].state, sessions[2].reason; state != TerminalStateClosed || reason != TerminalReasonIdle {
		t.Fatalf("idle close = %q/%q", state, reason)
	}
	if state, _ := sessions[3].state, sessions[3].reason; state != TerminalStateConnecting {
		t.Fatalf("live session state = %q, want connecting", state)
	}
	if state, reason := sessions[4].state, sessions[4].reason; state != TerminalStateClosed || reason != TerminalReasonComponentDisabled {
		t.Fatalf("disabled close = %q/%q, want closed/%s", state, reason, TerminalReasonComponentDisabled)
	}
	if usage, _ := service.registry.counts("a4", "u4"); usage != 1 {
		t.Fatalf("live session usage = %d, want 1", usage)
	}
}

// KOSD-TC-188: shutdown ends every live session, closes its channel and frees
// the slot; Run takes the same path when its context ends.
func TestTerminalShutdown__EndsEveryLiveSessionAndClosesChannels(t *testing.T) {
	clock := newTerminalTestClock()
	service := newTerminalService(TerminalConfig{
		Console: newFakeTerminalConsole("owner", "Owner", "console-owner"),
		Audit:   &fakeTerminalAudit{},
	}, clock.Now, slog.New(slog.DiscardHandler))
	channel := &fakeTerminalChannel{closeReceipt: TerminalReceipt{Result: TerminalReceiptAccepted}}
	session := &terminalSession{
		id: "shutdown", account: "owner", extension: terminalTestExtension,
		target: TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"},
		state:  TerminalStateConnected, channel: channel,
		receipts: map[uint64]TerminalReceipt{}, pending: map[uint64]bool{},
	}
	if _, failure := service.registry.insert(session); failure != nil {
		t.Fatalf("insert: %v", failure)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	service.Run(ctx)

	if state, reason := session.state, session.reason; state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("shutdown close = %q/%q", state, reason)
	}
	channel.mu.Lock()
	closes := channel.closes
	channel.mu.Unlock()
	if closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}
	if usage, _ := service.registry.counts("owner", "uid-a"); usage != 0 {
		t.Fatalf("shutdown left usage = %d", usage)
	}
}

// KOSD-TC-186 / KOSD-C-94: the idle setting accepts only an empty value or an
// integer from 1 through 60.
func TestTerminalIdleSetting__AcceptsOnlyIntegersFrom1To60(t *testing.T) {
	cases := []struct {
		value string
		want  int
		ok    bool
	}{
		{value: "", want: TerminalDefaultIdleMinutes, ok: true},
		{value: "1", want: 1, ok: true},
		{value: "10", want: 10, ok: true},
		{value: "60", want: 60, ok: true},
		{value: "0", ok: false},
		{value: "61", ok: false},
		{value: "999", ok: false},
		{value: "-1", ok: false},
		{value: "1.5", ok: false},
		{value: "ten", ok: false},
	}
	for _, testCase := range cases {
		minutes, ok := TerminalIdleMinutes(testCase.value)
		if ok != testCase.ok || minutes != testCase.want {
			t.Fatalf("TerminalIdleMinutes(%q) = %d, %v; want %d, %v", testCase.value, minutes, ok, testCase.want, testCase.ok)
		}
	}
}

// KOSD-TC-186 / KOSD-C-94: only the global Owner may write the idle setting,
// and only as an integer inside the accepted range.
func TestValidateTerminalSetting__GatesTheIdleSettingOnTheOwner(t *testing.T) {
	if failure := ValidateTerminalSetting("other.setting", "Member", "not-a-number"); failure != nil {
		t.Fatalf("a foreign setting was gated: %v", failure)
	}
	if failure := ValidateTerminalSetting(TerminalIdleSettingID, "Member", "5"); failure == nil ||
		failure.Code != CodePermissionDenied || !failure.RequiresUserAction {
		t.Fatalf("member write = %v, want a permission_denied failure", failure)
	}
	for _, value := range []string{"0", "61", "abc"} {
		if failure := ValidateTerminalSetting(TerminalIdleSettingID, "Owner", value); failure == nil || failure.Code != CodeInvalidField {
			t.Fatalf("owner value %q = %v, want invalid_field", value, failure)
		}
	}
	if failure := ValidateTerminalSetting(TerminalIdleSettingID, "Owner", "12"); failure != nil {
		t.Fatalf("owner value 12 = %v", failure)
	}
}

// KOSD-TC-183 / KOSD-C-92: when the establish record itself cannot be written,
// the just-created session is ended and the create answers 503.
func TestTerminalCreate__FailsWhenTheEstablishRecordCannotBeWritten(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	ts.audit.appendErr = errors.New("trail down")

	recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalFailure(t, recorder, http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
	sessions := ts.server.terminal.registry.snapshot()
	if len(sessions) != 1 {
		t.Fatalf("sessions = %d, want the unestablished session to remain closed", len(sessions))
	}
	if state, _ := ts.sessionState(sessions[0]); state != TerminalStateFailed {
		t.Fatalf("failed create state = %q, want failed", state)
	}
}

// KOSD-TC-182: renewing re-checks the component, the current authorization and
// the trail before it issues a token.
func TestTerminalRenew__RechecksTheComponentAndAuthorization(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer)
		status  int
		code    string
		state   string
	}{
		{
			name: "component uninstalled",
			prepare: func(ts *terminalTestServer) {
				ts.extensions.set(terminalTestExtension, false)
			},
			status: http.StatusUnauthorized, code: CodeTerminalUnauthenticated, state: TerminalStateClosed,
		},
		{
			name: "authorization revoked",
			prepare: func(ts *terminalTestServer) {
				ts.source.objects = nil
			},
			status: http.StatusForbidden, code: CodeTerminalTargetUnavailable, state: TerminalStateFailed,
		},
		{
			name: "trail write fails",
			prepare: func(ts *terminalTestServer) {
				ts.audit.appendErr = errors.New("trail down")
			},
			status: http.StatusServiceUnavailable, code: CodeTerminalAuditUnavailable, state: TerminalStateFailed,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, _, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			testCase.prepare(ts)

			recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/renew", nil, nil)
			requireTerminalFailure(t, recorder, testCase.status, testCase.code)
			if state, _ := ts.sessionState(ts.session(t, sessionID)); state != testCase.state {
				t.Fatalf("state = %q, want %q", state, testCase.state)
			}
		})
	}
}

// KOSD-TC-183 / KOSD-C-92: ending a session whose end record cannot be written
// answers 503; the session is already closed and its channel released.
func TestTerminalEnd__ReportsAnUnwrittenAuditRecord(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	ts.audit.appendErr = errors.New("trail down")

	requireTerminalFailure(t, ts.end(t, sessionID), http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
	state, reason := ts.sessionState(ts.session(t, sessionID))
	if state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("close = %q/%q, want closed/ended", state, reason)
	}
	ts.channel.mu.Lock()
	closes := ts.channel.closes
	ts.channel.mu.Unlock()
	if closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}
}

// KOSD-TC-183 / KOSD-C-92: an executor that cannot confirm the channel's end
// leaves the end record's receipt unknown.
func TestTerminalEnd__RecordsAnUnknownChannelReceipt(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	ts.channel.closeReceipt = TerminalReceipt{Result: TerminalReceiptUnknown}

	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	var endEvent *TerminalEvent
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			recorded := event
			endEvent = &recorded
		}
	}
	if endEvent == nil {
		t.Fatal("ending wrote no end event")
	}
	if endEvent.Result != TerminalReceiptUnknown || endEvent.Receipt != TerminalReceiptUnknown {
		t.Fatalf("end event = %+v, want an unknown receipt", endEvent)
	}
}

// KOSD-TC-184 / KOSD-C-91: a request without a console seam, or a token whose
// rebuilt console account changed, is unauthenticated.
func TestTerminalConsoleForSession__RefusesAMissingOrChangedAccount(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer)
	}{
		{name: "no console seam", prepare: func(ts *terminalTestServer) {
			ts.server.terminal.config.Console = nil
		}},
		{name: "console account changed", prepare: func(ts *terminalTestServer) {
			ts.console.mu.Lock()
			ts.console.alive = map[string]TerminalSession{
				"console-owner": {Username: "intruder", ConsoleHash: "console-owner"},
			}
			ts.console.mu.Unlock()
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			testCase.prepare(ts)

			recorder := ts.attach(t, sessionID, token, nil)
			if testCase.name == "no console seam" {
				// The console seam is also the create gate; a token for an
				// already-created session reaches the token-path check.
				requireTerminalFailure(t, recorder, http.StatusUnauthorized, CodeTerminalUnauthenticated)
				return
			}
			requireTerminalFailure(t, recorder, http.StatusUnauthorized, CodeTerminalUnauthenticated)
		})
	}
}

// KOSD-TC-182 / KOSD-C-95: an origin longer than 512 bytes is truncated before
// it binds a session, so the stored binding is bounded.
func TestTerminalOriginOf__TruncatesAnOversizedOrigin(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	request.Header.Set("Origin", strings.Repeat("x", 600))
	if got := terminalOriginOf(request); len(got) != 512 || got != strings.Repeat("x", 512) {
		t.Fatalf("origin length = %d, want the 512-byte prefix", len(got))
	}
}

// KOSD-TC-188 / KOSD-C-93 / KOSD-C-95: the target renders one reference and
// one execution identity per kind.
func TestTerminalTarget__RendersNodeAndPodReferences(t *testing.T) {
	node := TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"}
	if ref := node.Ref(); ref.Kind != "Node" || ref.Name != "node-a" || ref.Namespace != "" {
		t.Fatalf("node ref = %+v", ref)
	}
	if identity := node.Identity(); identity != TerminalNodeIdentity {
		t.Fatalf("node identity = %q", identity)
	}
	pod := TerminalTarget{Type: TerminalTargetTypePod, ID: "web", UID: "uid-p", Namespace: "shop", Container: "shell"}
	if ref := pod.Ref(); ref.Kind != "Pod" || ref.Name != "web/shell" || ref.Namespace != "shop" {
		t.Fatalf("pod ref = %+v", ref)
	}
	if identity := pod.Identity(); identity != "container:shop/web/shell" {
		t.Fatalf("pod identity = %q", identity)
	}
}

// KOSD-TC-183 / KOSD-C-92: recording without a configured trail fails instead
// of silently dropping the event.
func TestTerminalServiceAppend__RequiresATrail(t *testing.T) {
	service := newTerminalService(TerminalConfig{}, time.Now, slog.New(slog.DiscardHandler))
	if err := service.append(context.Background(), TerminalEvent{}); err == nil {
		t.Fatal("append without a trail returned no error")
	}
}

// terminalCreatePayload encodes one create request for a raw-header request.
func terminalCreatePayload(t *testing.T, request terminalCreateRequest) []byte {
	t.Helper()
	if request.Extension == "" {
		request.Extension = terminalTestExtension
	}
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("marshal terminal create: %v", err)
	}
	return payload
}

// terminalCreateResponder sends one create request with the exact header
// values the test supplies, including repeated ones.
func terminalCreateResponder(server *Server, payload []byte, headers http.Header) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions", bytes.NewReader(payload))
	for name, values := range headers {
		for _, value := range values {
			request.Header.Add(name, value)
		}
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// singleIdempotencyKey builds the one-value header a retry sends.
func singleIdempotencyKey(key string) http.Header {
	headers := http.Header{}
	headers.Set(terminalIdempotencyHeader, key)
	return headers
}

type gatedTerminalSource struct {
	inner   ObjectSource
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGatedTerminalSource(inner ObjectSource) *gatedTerminalSource {
	return &gatedTerminalSource{
		inner:   inner,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *gatedTerminalSource) waitForAdmission(ctx context.Context) error {
	g.mu.Lock()
	g.calls++
	first := g.calls == 1
	g.mu.Unlock()
	if !first {
		return nil
	}
	close(g.entered)
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gatedTerminalSource) unblock() {
	g.once.Do(func() { close(g.release) })
}

func (g *gatedTerminalSource) List(ctx context.Context, object ObjectType, namespace string) ([]ObservedObject, error) {
	if err := g.waitForAdmission(ctx); err != nil {
		return nil, err
	}
	return g.inner.List(ctx, object, namespace)
}

func (g *gatedTerminalSource) Get(ctx context.Context, object ObjectType, namespace, name string) (ObservedObject, error) {
	if err := g.waitForAdmission(ctx); err != nil {
		return ObservedObject{}, err
	}
	return g.inner.Get(ctx, object, namespace, name)
}

type terminalSessionFingerprint struct {
	state        string
	reason       string
	tokenHash    string
	tokenExpires time.Time
	lastActive   time.Time
	idleMinutes  int
}

func terminalFingerprint(session *terminalSession) terminalSessionFingerprint {
	session.mu.Lock()
	defer session.mu.Unlock()
	return terminalSessionFingerprint{
		state:        session.state,
		reason:       session.reason,
		tokenHash:    session.tokenHash,
		tokenExpires: session.tokenExpires,
		lastActive:   session.lastActive,
		idleMinutes:  session.idleMinutes,
	}
}

func requireKeylessConflict(t *testing.T, recorder *httptest.ResponseRecorder, forbidden ...string) *Error {
	t.Helper()
	failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageValidate {
		t.Fatalf("stage = %q, want validate", failure.Stage)
	}
	if failure.SideEffects != SideEffectsNone {
		t.Fatalf("sideEffects = %q, want none", failure.SideEffects)
	}
	if failure.Retryable {
		t.Fatal("keyless conflict is retryable, want retryable=false")
	}
	if !failure.RequiresUserAction {
		t.Fatal("keyless conflict does not require user action")
	}
	if strings.TrimSpace(failure.Message) == "" {
		t.Fatal("keyless conflict carries an empty message")
	}
	if failure.Object != nil || failure.Current != nil {
		t.Fatalf("keyless conflict leaked object or current: %+v", failure)
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode keyless conflict %q: %v", recorder.Body.String(), err)
	}
	if len(envelope) != 1 {
		t.Fatalf("keyless conflict envelope keys = %v, want only error", envelope)
	}
	rawError, ok := envelope["error"]
	if !ok {
		t.Fatalf("keyless conflict envelope has no error: %s", recorder.Body.String())
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(rawError, &fields); err != nil {
		t.Fatalf("decode keyless conflict error %q: %v", rawError, err)
	}
	wantFields := map[string]bool{
		"code":               true,
		"message":            true,
		"stage":              true,
		"sideEffects":        true,
		"retryable":          true,
		"requiresUserAction": true,
	}
	if len(fields) != len(wantFields) {
		t.Fatalf("keyless conflict fields = %v, want %v", fields, wantFields)
	}
	for name := range wantFields {
		if _, ok := fields[name]; !ok {
			t.Fatalf("keyless conflict omits %q: %s", name, recorder.Body.String())
		}
	}
	body := recorder.Body.String()
	for _, name := range []string{`"token"`, `"sessionId"`, `"usage"`, `"object"`, `"current"`, `"targetId"`, `"targetUid"`, `"targetType"`, `"session"`} {
		if strings.Contains(body, name) {
			t.Fatalf("keyless conflict carries %s: %s", name, body)
		}
	}
	for _, value := range forbidden {
		if value != "" && strings.Contains(body, value) {
			t.Fatalf("keyless conflict discloses %q: %s", value, body)
		}
	}
	return failure
}

// KOSD-TC-188 / KOSD-C-90: the same key and target return the existing
// session view with no token, no renewal and no second establish event.
func TestTerminalCreate__ReplaysAnIdempotentKeyWithoutRenewalOrSecondToken(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
	headers := singleIdempotencyKey("confirm-1")

	firstRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, firstRecorder, http.StatusCreated)
	first := decodeTerminalCreate(t, firstRecorder)
	if first.Token == "" {
		t.Fatal("the first keyed create delivered no token")
	}

	ts.clock.Advance(2 * time.Minute)
	replayRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, replayRecorder, http.StatusOK)
	if strings.Contains(replayRecorder.Body.String(), `"token"`) {
		t.Fatalf("replay delivered a token: %s", replayRecorder.Body.String())
	}
	replayed := decodeTerminalCreate(t, replayRecorder)
	if replayed.SessionID != first.SessionID {
		t.Fatalf("replay session = %q, want %q", replayed.SessionID, first.SessionID)
	}
	if replayed.Token != "" {
		t.Fatalf("replay token = %q, want omitted", replayed.Token)
	}
	if !replayed.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatalf("replay expiresAt = %v, want the unchanged %v", replayed.ExpiresAt, first.ExpiresAt)
	}
	if replayed.State != TerminalStateConnecting {
		t.Fatalf("replay state = %q, want connecting", replayed.State)
	}
	if replayed.Usage.Account != 1 || replayed.Usage.Target != 1 {
		t.Fatalf("replay usage = %+v, want 1/1", replayed.Usage)
	}
	if len(ts.server.terminal.registry.snapshot()) != 1 {
		t.Fatalf("sessions = %d, want 1", len(ts.server.terminal.registry.snapshot()))
	}
	events := ts.audit.eventsFor(first.SessionID)
	if len(events) != 1 || events[0].Event != TerminalEventEstablish {
		t.Fatalf("replay audit = %+v, want one establish event", events)
	}
}

// KOSD-C-90 / KOSD-C-93: a keyed replay verifies the current target
// authorization before returning the existing view. A revoked permission
// refuses without a view or token and creates no session, while a still
// authorized replay keeps the 200 view without a token.
func TestTerminalCreate__RefusesAKeyedReplayAfterTargetAuthorizationRevoked(t *testing.T) {
	t.Run("pod application permission withdrawn", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		payload := terminalCreatePayload(t, coverPodTerminalRequest())
		headers := singleIdempotencyKey("confirm-revoked-pod")
		firstRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, firstRecorder, http.StatusCreated)
		first := decodeTerminalCreate(t, firstRecorder)
		if first.Token == "" {
			t.Fatal("the first keyed create delivered no token")
		}

		// The replay is still authorized before the permission is withdrawn.
		replayRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, replayRecorder, http.StatusOK)
		if replayed := decodeTerminalCreate(t, replayRecorder); replayed.SessionID != first.SessionID || replayed.Token != "" {
			t.Fatalf("authorized replay = %+v, want %q without a token", replayed, first.SessionID)
		}

		ts.server.authorizer = refusingAuthorizer{err: errors.New("access: refused")}
		revokedRecorder := terminalCreateResponder(ts.server, payload, headers)
		failure := requireTerminalFailure(t, revokedRecorder, http.StatusForbidden, CodeTerminalTargetUnavailable)
		if failure.Object != nil || failure.Current != nil {
			t.Fatalf("revoked replay leaked target content: %+v", failure)
		}
		if body := revokedRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
			t.Fatalf("revoked replay returned the old view or token: %s", body)
		}
		snapshot := ts.server.terminal.registry.snapshot()
		if len(snapshot) != 1 || snapshot[0].id != first.SessionID {
			t.Fatalf("sessions = %+v, want only the original %q", snapshot, first.SessionID)
		}
		bound := ts.session(t, first.SessionID)
		if state, reason := ts.sessionState(bound); state != TerminalStateFailed || reason != CodeTerminalTargetUnavailable {
			t.Fatalf("revoked session = %q/%q, want failed/%s", state, reason, CodeTerminalTargetUnavailable)
		}

		ts.server.authorizer = AllowAll{}
		restoredRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, restoredRecorder, http.StatusOK)
		restored := decodeTerminalCreate(t, restoredRecorder)
		if restored.SessionID != first.SessionID || restored.Token != "" || restored.State != TerminalStateFailed {
			t.Fatalf("restored replay = %+v, want the failed original session without a token", restored)
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatal("a revoked replay created another session")
		}
	})

	t.Run("node no longer owned", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("confirm-revoked-node")
		firstRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, firstRecorder, http.StatusCreated)
		first := decodeTerminalCreate(t, firstRecorder)

		ts.console.setSession("owner", "Member", "console-owner")
		revokedRecorder := terminalCreateResponder(ts.server, payload, headers)
		failure := requireTerminalFailure(t, revokedRecorder, http.StatusForbidden, CodeTerminalTargetUnavailable)
		if failure.Object != nil || failure.Current != nil {
			t.Fatalf("revoked replay leaked target content: %+v", failure)
		}
		if body := revokedRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
			t.Fatalf("revoked replay returned the old view or token: %s", body)
		}
		if snapshot := ts.server.terminal.registry.snapshot(); len(snapshot) != 1 || snapshot[0].id != first.SessionID {
			t.Fatalf("sessions = %+v, want only the original %q", snapshot, first.SessionID)
		}
	})
}

// KOSD-C-90 / KOSD-C-93: a target source that cannot answer refuses a keyed
// replay without settling or disclosing the existing session; once the source
// recovers the same key replays the original live view without a token.
func TestTerminalCreate__KeepsALiveSessionWhenAKeyedReplayCannotReadTheTarget(t *testing.T) {
	t.Run("node source unavailable", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("confirm-source-node")
		firstRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, firstRecorder, http.StatusCreated)
		first := decodeTerminalCreate(t, firstRecorder)

		ts.source.getErr = errors.New("api down")
		failedRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalFailure(t, failedRecorder, http.StatusServiceUnavailable, CodeTerminalTargetSourceUnavailable)
		if body := failedRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
			t.Fatalf("source refusal returned the old view or token: %s", body)
		}
		snapshot := ts.server.terminal.registry.snapshot()
		if len(snapshot) != 1 || snapshot[0].id != first.SessionID {
			t.Fatalf("sessions = %+v, want only the original %q", snapshot, first.SessionID)
		}
		bound := ts.session(t, first.SessionID)
		if state, reason := ts.sessionState(bound); state != TerminalStateConnecting || reason != "" {
			t.Fatalf("session after source failure = %q/%q, want connecting/live", state, reason)
		}
		if events := ts.audit.eventsFor(first.SessionID); len(events) != 1 || events[0].Event != TerminalEventEstablish {
			t.Fatalf("source failure settled the session: %+v", events)
		}

		ts.source.getErr = nil
		retryRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, retryRecorder, http.StatusOK)
		retried := decodeTerminalCreate(t, retryRecorder)
		if retried.SessionID != first.SessionID || retried.Token != "" || retried.State != TerminalStateConnecting {
			t.Fatalf("recovered replay = %+v, want the original live session without a token", retried)
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatal("a source failure created another session")
		}
	})

	t.Run("pod ownership source unavailable", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		payload := terminalCreatePayload(t, coverPodTerminalRequest())
		headers := singleIdempotencyKey("confirm-source-pod")
		firstRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, firstRecorder, http.StatusCreated)
		first := decodeTerminalCreate(t, firstRecorder)

		ts.source.listErr = errors.New("api down")
		failedRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalFailure(t, failedRecorder, http.StatusServiceUnavailable, CodeTerminalTargetSourceUnavailable)
		if body := failedRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
			t.Fatalf("source refusal returned the old view or token: %s", body)
		}
		snapshot := ts.server.terminal.registry.snapshot()
		if len(snapshot) != 1 || snapshot[0].id != first.SessionID {
			t.Fatalf("sessions = %+v, want only the original %q", snapshot, first.SessionID)
		}
		if state, reason := ts.sessionState(ts.session(t, first.SessionID)); state != TerminalStateConnecting || reason != "" {
			t.Fatalf("session after ownership read failure = %q/%q, want connecting/live", state, reason)
		}
		if events := ts.audit.eventsFor(first.SessionID); len(events) != 1 || events[0].Event != TerminalEventEstablish {
			t.Fatalf("ownership read failure settled the session: %+v", events)
		}

		ts.source.listErr = nil
		retryRecorder := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, retryRecorder, http.StatusOK)
		if retried := decodeTerminalCreate(t, retryRecorder); retried.SessionID != first.SessionID || retried.Token != "" || retried.State != TerminalStateConnecting {
			t.Fatalf("recovered replay = %+v, want the original live session without a token", retried)
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatal("a source failure created another session")
		}
	})
}

// KOSD-C-90 / KOSD-C-12: an account store that cannot answer leaves the
// initiating console session unknown, so a keyed replay neither forgets its
// binding nor falls back to a new create; once the store answers again the same
// key replays the original session without a second creation or token.
func TestTerminalCreate__KeepsAKeyedBindingWhenTheConsoleRecheckFails(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
	headers := singleIdempotencyKey("console-recheck-fails")
	firstRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, firstRecorder, http.StatusCreated)
	first := decodeTerminalCreate(t, firstRecorder)

	ts.console.failRecheck("console-owner")
	for attempt := range 2 {
		failedRecorder := terminalCreateResponder(ts.server, payload, headers)
		failure := requireTerminalFailure(t, failedRecorder, http.StatusServiceUnavailable, CodeServiceUnavailable)
		if !failure.Retryable {
			t.Fatalf("attempt %d failure = %+v, want a retryable service_unavailable", attempt+1, failure)
		}
		if body := failedRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
			t.Fatalf("attempt %d returned the old view or token: %s", attempt+1, body)
		}
		snapshot := ts.server.terminal.registry.snapshot()
		if len(snapshot) != 1 || snapshot[0].id != first.SessionID {
			t.Fatalf("attempt %d sessions = %+v, want only the original %q", attempt+1, snapshot, first.SessionID)
		}
		bound := ts.session(t, first.SessionID)
		if state, reason := ts.sessionState(bound); state != TerminalStateConnecting || reason != "" {
			t.Fatalf("attempt %d session = %q/%q, want connecting/live", attempt+1, state, reason)
		}
		if events := ts.audit.eventsFor(first.SessionID); len(events) != 1 || events[0].Event != TerminalEventEstablish {
			t.Fatalf("attempt %d audit = %+v, want one establish and no end", attempt+1, events)
		}
	}

	ts.console.recoverRecheck("console-owner")
	recoveredRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, recoveredRecorder, http.StatusOK)
	recovered := decodeTerminalCreate(t, recoveredRecorder)
	if recovered.SessionID != first.SessionID || recovered.Token != "" || recovered.State != TerminalStateConnecting {
		t.Fatalf("recovered replay = %+v, want the original session %q without a token", recovered, first.SessionID)
	}
	if snapshot := ts.server.terminal.registry.snapshot(); len(snapshot) != 1 || snapshot[0].id != first.SessionID {
		t.Fatalf("sessions after recovery = %+v, want only the original %q", snapshot, first.SessionID)
	}
	if events := ts.audit.eventsFor(first.SessionID); len(events) != 1 || events[0].Event != TerminalEventEstablish {
		t.Fatalf("recovery audit = %+v, want the single establish event", events)
	}
}

// KOSD-C-90 / KOSD-C-93: a target confirmed gone, replaced or ended during a
// keyed replay settles the existing session as failed/terminal_target_ended
// and refuses without disclosing the old view or token.
func TestTerminalCreate__SettlesAKeyedReplayWhenTheTargetEnded(t *testing.T) {
	dropObject := func(ts *terminalTestServer, kind, name string) {
		kept := ts.source.objects[:0]
		for _, object := range ts.source.objects {
			if text(object.Object["kind"]) == kind && nestedText(object.Object, "metadata", "name") == name {
				continue
			}
			kept = append(kept, object)
		}
		ts.source.objects = kept
	}
	pod := func(ts *terminalTestServer) map[string]any {
		for _, object := range ts.source.objects {
			if text(object.Object["kind"]) == "Pod" && nestedText(object.Object, "metadata", "name") == "shop-0" {
				return object.Object
			}
		}
		t.Fatal("the fixture Pod shop-0 is missing")
		return nil
	}

	cases := []struct {
		name    string
		prepare func(ts *terminalTestServer) (terminalCreateRequest, []byte)
		end     func(ts *terminalTestServer)
	}{
		{
			name: "node deleted",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, []byte) {
				ts.addNode("node-a", "uid-a", true)
				request := nodeCreateRequest("node-a", "uid-a")
				return request, terminalCreatePayload(t, request)
			},
			end: func(ts *terminalTestServer) {
				dropObject(ts, "Node", "node-a")
			},
		},
		{
			name: "node UID replaced",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, []byte) {
				ts.addNode("node-a", "uid-a", true)
				request := nodeCreateRequest("node-a", "uid-a")
				return request, terminalCreatePayload(t, request)
			},
			end: func(ts *terminalTestServer) {
				for _, object := range ts.source.objects {
					if text(object.Object["kind"]) == "Node" {
						object.Object["metadata"].(map[string]any)["uid"] = "uid-new"
					}
				}
			},
		},
		{
			name: "node deleting",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, []byte) {
				ts.addNode("node-a", "uid-a", true)
				request := nodeCreateRequest("node-a", "uid-a")
				return request, terminalCreatePayload(t, request)
			},
			end: func(ts *terminalTestServer) {
				for _, object := range ts.source.objects {
					if text(object.Object["kind"]) == "Node" {
						object.Object["metadata"].(map[string]any)["deletionTimestamp"] = "2026-01-02T03:00:00Z"
					}
				}
			},
		},
		{
			name: "pod deleted",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, []byte) {
				ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
				request := coverPodTerminalRequest()
				return request, terminalCreatePayload(t, request)
			},
			end: func(ts *terminalTestServer) {
				dropObject(ts, "Pod", "shop-0")
			},
		},
		{
			name: "pod UID replaced",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, []byte) {
				ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
				request := coverPodTerminalRequest()
				return request, terminalCreatePayload(t, request)
			},
			end: func(ts *terminalTestServer) {
				pod(ts)["metadata"].(map[string]any)["uid"] = "shop-0-new-uid"
			},
		},
		{
			name: "pod container gone",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, []byte) {
				ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
				request := coverPodTerminalRequest()
				return request, terminalCreatePayload(t, request)
			},
			end: func(ts *terminalTestServer) {
				pod(ts)["spec"].(map[string]any)["containers"] = []any{map[string]any{"name": "sidecar"}}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			_, payload := testCase.prepare(ts)
			headers := singleIdempotencyKey("confirm-ended-" + strings.ReplaceAll(testCase.name, " ", "-"))
			firstRecorder := terminalCreateResponder(ts.server, payload, headers)
			requireTerminalOK(t, firstRecorder, http.StatusCreated)
			first := decodeTerminalCreate(t, firstRecorder)

			testCase.end(ts)
			replayRecorder := terminalCreateResponder(ts.server, payload, headers)
			failure := requireTerminalFailure(t, replayRecorder, http.StatusConflict, CodeTerminalTargetEnded)
			if failure.Object != nil || failure.Current != nil {
				t.Fatalf("ended replay leaked target content: %+v", failure)
			}
			if body := replayRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
				t.Fatalf("ended replay returned the old view or token: %s", body)
			}
			snapshot := ts.server.terminal.registry.snapshot()
			if len(snapshot) != 1 || snapshot[0].id != first.SessionID {
				t.Fatalf("sessions = %+v, want only the original %q", snapshot, first.SessionID)
			}
			bound := ts.session(t, first.SessionID)
			if state, reason := ts.sessionState(bound); state != TerminalStateFailed || reason != CodeTerminalTargetEnded {
				t.Fatalf("ended session = %q/%q, want failed/%s", state, reason, CodeTerminalTargetEnded)
			}
			events := ts.audit.eventsFor(first.SessionID)
			if len(events) != 2 || events[1].Event != TerminalEventEnd || events[1].Result != ResultFailed {
				t.Fatalf("ended replay audit = %+v, want one establish and one failed end", events)
			}

			statusRecorder := ts.status(t, first.SessionID)
			requireTerminalOK(t, statusRecorder, http.StatusOK)
			view := decodeTerminalView(t, statusRecorder)
			if view.State != TerminalStateFailed || view.Reason != CodeTerminalTargetEnded {
				t.Fatalf("status view = %q/%q, want failed/%s", view.State, view.Reason, CodeTerminalTargetEnded)
			}
		})
	}
}

// KOSD-C-90: a node whose execution permission the console session lost is a
// confirmed revocation even when the node is also gone or replaced, so the
// replay settles once as failed/terminal_target_unavailable, the view and the
// single end event agree, and the target-gone reason never overwrites it.
func TestTerminalCreate__SettlesAKeyedReplayWithRevocationBeforeAnAbsentTarget(t *testing.T) {
	dropNode := func(ts *terminalTestServer) {
		kept := ts.source.objects[:0]
		for _, object := range ts.source.objects {
			if text(object.Object["kind"]) == "Node" {
				continue
			}
			kept = append(kept, object)
		}
		ts.source.objects = kept
	}
	cases := []struct {
		name   string
		remove func(ts *terminalTestServer)
	}{
		{
			name:   "node deleted and role revoked",
			remove: func(ts *terminalTestServer) { dropNode(ts) },
		},
		{
			name: "node UID replaced and role revoked",
			remove: func(ts *terminalTestServer) {
				for _, object := range ts.source.objects {
					if text(object.Object["kind"]) == "Node" {
						object.Object["metadata"].(map[string]any)["uid"] = "uid-new"
					}
				}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
			headers := singleIdempotencyKey("revoked-absent-" + strings.ReplaceAll(testCase.name, " ", "-"))
			firstRecorder := terminalCreateResponder(ts.server, payload, headers)
			requireTerminalOK(t, firstRecorder, http.StatusCreated)
			first := decodeTerminalCreate(t, firstRecorder)

			testCase.remove(ts)
			ts.console.setSession("owner", "Member", "console-owner")
			for attempt := range 2 {
				replayRecorder := terminalCreateResponder(ts.server, payload, headers)
				failure := requireTerminalFailure(t, replayRecorder, http.StatusForbidden, CodeTerminalTargetUnavailable)
				if failure.Object != nil || failure.Current != nil {
					t.Fatalf("attempt %d revoked replay leaked target content: %+v", attempt+1, failure)
				}
				if body := replayRecorder.Body.String(); strings.Contains(body, first.SessionID) || strings.Contains(body, `"token"`) {
					t.Fatalf("attempt %d revoked replay returned the old view or token: %s", attempt+1, body)
				}
				if snapshot := ts.server.terminal.registry.snapshot(); len(snapshot) != 1 || snapshot[0].id != first.SessionID {
					t.Fatalf("attempt %d sessions = %+v, want only the original %q", attempt+1, snapshot, first.SessionID)
				}
				bound := ts.session(t, first.SessionID)
				if state, reason := ts.sessionState(bound); state != TerminalStateFailed || reason != CodeTerminalTargetUnavailable {
					t.Fatalf("attempt %d session = %q/%q, want failed/%s", attempt+1, state, reason, CodeTerminalTargetUnavailable)
				}
				events := ts.audit.eventsFor(first.SessionID)
				if len(events) != 2 || events[1].Event != TerminalEventEnd || events[1].Result != ResultFailed {
					t.Fatalf("attempt %d audit = %+v, want one establish and one failed end", attempt+1, events)
				}
				statusRecorder := ts.status(t, first.SessionID)
				requireTerminalOK(t, statusRecorder, http.StatusOK)
				view := decodeTerminalView(t, statusRecorder)
				if view.State != TerminalStateFailed || view.Reason != CodeTerminalTargetUnavailable {
					t.Fatalf("attempt %d status view = %q/%q, want failed/%s", attempt+1, view.State, view.Reason, CodeTerminalTargetUnavailable)
				}
			}
		})
	}
}

// KOSD-TC-188 / KOSD-C-90: reusing one key for another target answers 409
// conflict, returns no existing view and creates no session.
func TestTerminalCreate__RejectsAReusedIdempotencyKeyForAnotherTarget__with409(t *testing.T) {
	t.Run("different node UID", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		ts.addNode("node-b", "uid-b", true)
		headers := singleIdempotencyKey("confirm-target")

		firstRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")), headers)
		requireTerminalOK(t, firstRecorder, http.StatusCreated)
		first := decodeTerminalCreate(t, firstRecorder)

		conflictRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-b", "uid-b")), headers)
		failure := requireTerminalFailure(t, conflictRecorder, http.StatusConflict, CodeConflict)
		if failure.Object != nil || failure.Current != nil {
			t.Fatalf("409 leaked a target or existing view: %+v", failure)
		}
		if strings.Contains(conflictRecorder.Body.String(), first.SessionID) {
			t.Fatalf("409 carried the existing session: %s", conflictRecorder.Body.String())
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatalf("sessions = %d, want only the first", len(ts.server.terminal.registry.snapshot()))
		}
	})

	t.Run("different Pod container", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		for _, object := range ts.source.objects {
			if text(object.Object["kind"]) != "Pod" {
				continue
			}
			spec := object.Object["spec"].(map[string]any)
			containers := spec["containers"].([]any)
			spec["containers"] = append(containers, map[string]any{"name": "debug"})
		}
		headers := singleIdempotencyKey("confirm-pod")
		firstRequest := coverPodTerminalRequest()
		firstRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, firstRequest), headers)
		requireTerminalOK(t, firstRecorder, http.StatusCreated)

		secondRequest := firstRequest
		secondRequest.Container = "debug"
		conflictRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, secondRequest), headers)
		requireTerminalFailure(t, conflictRecorder, http.StatusConflict, CodeConflict)
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatalf("sessions = %d, want only the first container's", len(ts.server.terminal.registry.snapshot()))
		}
	})
}

// KOSD-TC-188 / KOSD-C-90: the key is case-sensitive, 1 to 64 ASCII letters,
// digits, '-' or '_', and multiple or malformed values answer 400
// invalid_field without creating a session.
func TestTerminalCreate__ValidatesTheIdempotencyKeyHeader(t *testing.T) {
	payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
	invalidCases := []struct {
		name   string
		values []string
	}{
		{name: "empty", values: []string{""}},
		{name: "too long", values: []string{strings.Repeat("a", terminalIdempotencyMaxKeyLength+1)}},
		{name: "slash", values: []string{"key/value"}},
		{name: "space", values: []string{"key value"}},
		{name: "unicode", values: []string{"键"}},
		{name: "comma", values: []string{"first,second"}},
		{name: "multiple values", values: []string{"first", "second"}},
	}
	for _, testCase := range invalidCases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			headers := http.Header{}
			for _, value := range testCase.values {
				headers.Add(terminalIdempotencyHeader, value)
			}
			recorder := terminalCreateResponder(ts.server, payload, headers)
			requireTerminalFailure(t, recorder, http.StatusBadRequest, CodeInvalidField)
			if len(ts.server.terminal.registry.snapshot()) != 0 {
				t.Fatal("an invalid key created a session")
			}
			if events := ts.audit.allEvents(); len(events) != 0 {
				t.Fatalf("an invalid key wrote audit events: %+v", events)
			}
		})
	}

	t.Run("boundary lengths and case sensitivity", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		ts.addNode("node-b", "uid-b", true)
		ts.addNode("node-c", "uid-c", true)
		for _, testCase := range []struct {
			key   string
			bound string
		}{
			{key: "a", bound: "node-a"},
			{key: strings.Repeat("z", terminalIdempotencyMaxKeyLength), bound: "node-b"},
		} {
			recorder := terminalCreateResponder(ts.server,
				terminalCreatePayload(t, nodeCreateRequest(testCase.bound, "uid-"+strings.TrimPrefix(testCase.bound, "node-"))),
				singleIdempotencyKey(testCase.key))
			requireTerminalOK(t, recorder, http.StatusCreated)
		}
		upper := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-c", "uid-c")), singleIdempotencyKey("Case-Key"))
		requireTerminalOK(t, upper, http.StatusCreated)
		upperResponse := decodeTerminalCreate(t, upper)
		lower := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-c", "uid-c")), singleIdempotencyKey("case-key"))
		requireTerminalOK(t, lower, http.StatusCreated)
		lowerResponse := decodeTerminalCreate(t, lower)
		if lowerResponse.SessionID == upperResponse.SessionID {
			t.Fatal("a case-folded key matched another key")
		}
	})
}

// KOSD-TC-186 / KOSD-TC-188 / KOSD-C-90: a matching key is answered before the
// session limit, while a new key still hits the limit.
func TestTerminalCreate__MatchesAKeyedReplayBeforeTheSessionLimit(t *testing.T) {
	ts := newTerminalTestServer()
	for index := range TerminalAccountLimit {
		name := "node-" + string(rune('a'+index))
		ts.addNode(name, "uid-"+string(rune('a'+index)), true)
	}
	sessionID, _, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), map[string]string{terminalIdempotencyHeader: "limit-key-0"})
	for index := 1; index < TerminalAccountLimit; index++ {
		name := "node-" + string(rune('a'+index))
		ts.create(t, nodeCreateRequest(name, "uid-"+string(rune('a'+index))),
			map[string]string{terminalIdempotencyHeader: "limit-key-" + string(rune('0'+index))})
	}

	replayRecorder := terminalCreateResponder(ts.server,
		terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")),
		singleIdempotencyKey("limit-key-0"))
	requireTerminalOK(t, replayRecorder, http.StatusOK)
	replayed := decodeTerminalCreate(t, replayRecorder)
	if replayed.SessionID != sessionID || replayed.Token != "" || replayed.Usage.Account != TerminalAccountLimit {
		t.Fatalf("replay at the limit = %+v, want the original session at usage %d", replayed, TerminalAccountLimit)
	}

	ts.addNode("node-e", "uid-node-e", true)
	limited := terminalCreateResponder(ts.server,
		terminalCreatePayload(t, nodeCreateRequest("node-e", "uid-node-e")),
		singleIdempotencyKey("limit-key-new"))
	requireTerminalFailure(t, limited, http.StatusTooManyRequests, CodeTerminalSessionLimit)
	if len(ts.server.terminal.registry.snapshot()) != TerminalAccountLimit {
		t.Fatalf("sessions = %d, want %d", len(ts.server.terminal.registry.snapshot()), TerminalAccountLimit)
	}
}

// KOSD-TC-188 / KOSD-C-90: an ended session is replayed as a terminal view
// inside the retention window and its key is free again after five minutes.
func TestTerminalCreate__ReplaysAnEndedSessionWithinTheBindingWindow(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
	headers := singleIdempotencyKey("confirm-ended")
	firstRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, firstRecorder, http.StatusCreated)
	first := decodeTerminalCreate(t, firstRecorder)
	requireTerminalOK(t, ts.end(t, first.SessionID), http.StatusOK)

	ts.clock.Advance(TerminalIdempotencyRetention - time.Second)
	replayRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, replayRecorder, http.StatusOK)
	replayed := decodeTerminalCreate(t, replayRecorder)
	if replayed.SessionID != first.SessionID || replayed.Token != "" {
		t.Fatalf("ended replay = %+v, want the original session without a token", replayed)
	}
	if replayed.State != TerminalStateClosed || replayed.Reason != TerminalReasonEnded {
		t.Fatalf("ended replay state = %q/%q, want closed/%s", replayed.State, replayed.Reason, TerminalReasonEnded)
	}
	if replayed.Usage.Account != 0 || replayed.Usage.Target != 0 {
		t.Fatalf("ended replay usage = %+v, want 0/0", replayed.Usage)
	}
	if len(ts.server.terminal.registry.snapshot()) != 1 {
		t.Fatalf("sessions = %d, want 1", len(ts.server.terminal.registry.snapshot()))
	}

	ts.clock.Advance(2 * time.Second)
	freshRecorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, freshRecorder, http.StatusCreated)
	fresh := decodeTerminalCreate(t, freshRecorder)
	if fresh.SessionID == first.SessionID || fresh.Token == "" {
		t.Fatalf("expired binding = %+v, want a new session and token", fresh)
	}
}

// KOSD-TC-188 / KOSD-C-90: a create that fails before establishment leaves its
// key and slot free for the retry.
func TestTerminalCreate__LeavesAnIdempotencyKeyUnboundWhenTheCreateFails(t *testing.T) {
	t.Run("executor unavailable", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		ts.server.terminal.config.Executor = nil
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("confirm-executor")

		failed := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalFailure(t, failed, http.StatusServiceUnavailable, CodeTerminalExecutorUnavailable)
		if len(ts.server.terminal.registry.snapshot()) != 0 {
			t.Fatal("an unavailable executor created a session")
		}

		ts.server.terminal.config.Executor = ts.executor
		retried := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, retried, http.StatusCreated)
		if response := decodeTerminalCreate(t, retried); response.Token == "" {
			t.Fatal("the retry after an executor failure delivered no token")
		}
	})

	t.Run("establish audit failure", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		ts.audit.appendErr = errors.New("trail down")
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("confirm-audit")

		failed := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalFailure(t, failed, http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
		snapshot := ts.server.terminal.registry.snapshot()
		if len(snapshot) != 1 {
			t.Fatalf("sessions = %d, want the failed attempt only", len(snapshot))
		}
		failedSessionID := snapshot[0].id
		if _, bound := ts.server.terminal.registry.idempotencyBinding(terminalIdempotencyScope{
			account: "owner", consoleHash: "console-owner", extension: terminalTestExtension, key: "confirm-audit",
		}); bound {
			t.Fatal("a failed create left its idempotency key bound")
		}

		ts.audit.appendErr = nil
		retried := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, retried, http.StatusCreated)
		response := decodeTerminalCreate(t, retried)
		if response.SessionID == failedSessionID || response.Token == "" {
			t.Fatalf("retry = %+v, want a new established session and token", response)
		}
	})

	t.Run("limit refusal", func(t *testing.T) {
		ts := newTerminalTestServer()
		for index := range TerminalAccountLimit {
			name := "node-" + string(rune('a'+index))
			ts.addNode(name, "uid-"+string(rune('a'+index)), true)
		}
		for index := range TerminalAccountLimit {
			name := "node-" + string(rune('a'+index))
			ts.create(t, nodeCreateRequest(name, "uid-"+string(rune('a'+index))),
				map[string]string{terminalIdempotencyHeader: "filled-key-" + string(rune('0'+index))})
		}
		ts.addNode("node-e", "uid-node-e", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-e", "uid-node-e"))
		headers := singleIdempotencyKey("confirm-over-limit")
		requireTerminalFailure(t, terminalCreateResponder(ts.server, payload, headers),
			http.StatusTooManyRequests, CodeTerminalSessionLimit)

		requireTerminalOK(t, ts.end(t, ts.server.terminal.registry.snapshot()[0].id), http.StatusOK)
		retried := terminalCreateResponder(ts.server, payload, headers)
		requireTerminalOK(t, retried, http.StatusCreated)
		if response := decodeTerminalCreate(t, retried); response.Token == "" {
			t.Fatal("the retry after freeing a slot delivered no token")
		}
	})
}

// KOSD-TC-188 / KOSD-C-90: one key only matches the same immutable account,
// console session, origin and extension.
func TestTerminalCreate__ScopesAnIdempotencyKeyToAccountConsoleOriginAndExtension(t *testing.T) {
	t.Run("another console session", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("scope-console")
		first := decodeTerminalCreate(t, mustTerminalCreate(t, ts, payload, headers, http.StatusCreated))
		ts.console.setSession("owner", "Owner", "console-second")
		second := decodeTerminalCreate(t, mustTerminalCreate(t, ts, payload, headers, http.StatusCreated))
		if second.SessionID == first.SessionID {
			t.Fatal("a key from another console session matched the first session")
		}
	})

	t.Run("another origin", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		firstHeaders := singleIdempotencyKey("scope-origin")
		firstHeaders.Set("Origin", "https://console.example")
		first := decodeTerminalCreate(t, mustTerminalCreate(t, ts, payload, firstHeaders, http.StatusCreated))
		secondHeaders := singleIdempotencyKey("scope-origin")
		secondHeaders.Set("Origin", "https://other.example")
		second := decodeTerminalCreate(t, mustTerminalCreate(t, ts, payload, secondHeaders, http.StatusCreated))
		if second.SessionID == first.SessionID {
			t.Fatal("a key from another origin matched the first session")
		}
	})

	t.Run("another extension", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		ts.extensions.set("other-terminal", true)
		firstRequest := nodeCreateRequest("node-a", "uid-a")
		headers := singleIdempotencyKey("scope-extension")
		first := decodeTerminalCreate(t, mustTerminalCreate(t, ts, terminalCreatePayload(t, firstRequest), headers, http.StatusCreated))
		secondRequest := firstRequest
		secondRequest.Extension = "other-terminal"
		second := decodeTerminalCreate(t, mustTerminalCreate(t, ts, terminalCreatePayload(t, secondRequest), headers, http.StatusCreated))
		if second.SessionID == first.SessionID {
			t.Fatal("a key from another extension matched the first session")
		}
	})

	t.Run("another account", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("scope-account")
		first := decodeTerminalCreate(t, mustTerminalCreate(t, ts, payload, headers, http.StatusCreated))
		ts.console.setSession("owner-two", "Owner", "console-owner-two")
		second := decodeTerminalCreate(t, mustTerminalCreate(t, ts, payload, headers, http.StatusCreated))
		if second.SessionID == first.SessionID {
			t.Fatal("a key from another account matched the first session")
		}
	})
}

// mustTerminalCreate sends one create request and asserts its status.
func mustTerminalCreate(t *testing.T, ts *terminalTestServer, payload []byte, headers http.Header, status int) *httptest.ResponseRecorder {
	t.Helper()
	recorder := terminalCreateResponder(ts.server, payload, headers)
	requireTerminalOK(t, recorder, status)
	return recorder
}

// KOSD-TC-188 / KOSD-C-90: keyless requests merge only with live keyless
// sessions in the same account, console session, origin, extension, target UID
// and container scope, and never retrieve a keyed session.
func TestTerminalCreate__KeepsKeylessDeduplicationSeparateFromKeyedSessions(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	keylessRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")), nil)
	requireTerminalOK(t, keylessRecorder, http.StatusCreated)
	keyless := decodeTerminalCreate(t, keylessRecorder)
	if keyless.Token == "" {
		t.Fatalf("keyless create = %+v, want a token", keyless)
	}

	repeatRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")), nil)
	requireTerminalOK(t, repeatRecorder, http.StatusOK)
	repeated := decodeTerminalCreate(t, repeatRecorder)
	if repeated.SessionID != keyless.SessionID || repeated.Token != "" {
		t.Fatalf("keyless repeat = %+v, want %q without a token", repeated, keyless.SessionID)
	}

	keyedRecorder := terminalCreateResponder(ts.server,
		terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")),
		singleIdempotencyKey("keyed-1"))
	requireTerminalOK(t, keyedRecorder, http.StatusCreated)
	keyed := decodeTerminalCreate(t, keyedRecorder)
	if keyed.SessionID == keyless.SessionID || keyed.Token == "" {
		t.Fatalf("keyed create = %+v, want its own session and token", keyed)
	}

	replayRecorder := terminalCreateResponder(ts.server,
		terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")),
		singleIdempotencyKey("keyed-1"))
	requireTerminalOK(t, replayRecorder, http.StatusOK)
	replayed := decodeTerminalCreate(t, replayRecorder)
	if replayed.SessionID != keyed.SessionID || replayed.Token != "" {
		t.Fatalf("keyed replay = %+v, want %q without a token", replayed, keyed.SessionID)
	}
	if len(ts.server.terminal.registry.snapshot()) != 2 {
		t.Fatalf("sessions = %d, want the keyed and keyless sessions", len(ts.server.terminal.registry.snapshot()))
	}

	mergeRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")), nil)
	requireTerminalOK(t, mergeRecorder, http.StatusOK)
	merged := decodeTerminalCreate(t, mergeRecorder)
	if merged.SessionID != keyless.SessionID || merged.Token != "" {
		t.Fatalf("keyless merge beside a keyed session = %+v, want %q without a token", merged, keyless.SessionID)
	}

	ts.console.setSession("owner", "Owner", "console-second")
	newLoginRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")), nil)
	requireTerminalOK(t, newLoginRecorder, http.StatusCreated)
	if newLogin := decodeTerminalCreate(t, newLoginRecorder); newLogin.SessionID == keyless.SessionID {
		t.Fatal("a keyless request crossed into another console login's session")
	}
}

// KOSD-TC-188 / KOSD-C-90: a keyless create beside a live keyed session in the
// same account, console login, origin, extension, target UID and container is
// refused with the conflict envelope, reveals nothing, takes no slot, and
// leaves the existing session, token and idle timer untouched.
func TestTerminalCreate__RefusesAKeylessCreateBesideAKeyedSession(t *testing.T) {
	for _, state := range []string{TerminalStateConnecting, TerminalStateConnected} {
		t.Run(state, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
			payload := terminalCreatePayload(t, coverPodTerminalRequest())
			keyedRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("keyed-live"))
			requireTerminalOK(t, keyedRecorder, http.StatusCreated)
			keyed := decodeTerminalCreate(t, keyedRecorder)
			if keyed.Token == "" {
				t.Fatal("keyed create delivered no token")
			}
			if state == TerminalStateConnected {
				requireTerminalOK(t, ts.attach(t, keyed.SessionID, keyed.Token, nil), http.StatusOK)
			}
			session := ts.session(t, keyed.SessionID)
			if got, _ := ts.sessionState(session); got != state {
				t.Fatalf("state = %q, want %q", got, state)
			}
			before := terminalFingerprint(session)
			beforeEvents := ts.audit.allEvents()
			beforeSessionEvents := ts.audit.eventsFor(keyed.SessionID)
			ts.clock.Advance(time.Second)

			recorder := terminalCreateResponder(ts.server, payload, nil)
			requireKeylessConflict(t, recorder, keyed.SessionID, keyed.Token, "keyed-live", "shop-0", "shop-0-uid", "default", "web")

			if got := terminalFingerprint(session); got != before {
				t.Fatalf("keyless conflict changed the session: got %+v, want %+v", got, before)
			}
			if account, target := ts.server.terminal.registry.counts("owner", "shop-0-uid"); account != 1 || target != 1 {
				t.Fatalf("occupancy = %d/%d, want 1/1", account, target)
			}
			sessions := ts.server.terminal.registry.snapshot()
			if len(sessions) != 1 || sessions[0].id != keyed.SessionID {
				t.Fatalf("sessions = %+v, want only %q", sessions, keyed.SessionID)
			}
			afterEvents := ts.audit.allEvents()
			if len(afterEvents) != len(beforeEvents)+1 {
				t.Fatalf("audit events = %d, want %d", len(afterEvents), len(beforeEvents)+1)
			}
			reject := afterEvents[len(afterEvents)-1]
			if reject.Event != TerminalEventReject || reject.Result != ResultRejected {
				t.Fatalf("conflict audit event = %+v, want reject/rejected", reject)
			}
			if reject.Actor != "owner" || reject.Extension != terminalTestExtension ||
				reject.TargetType != TerminalTargetTypePod || reject.TargetID != "shop-0" ||
				reject.TargetUID != "shop-0-uid" || reject.Namespace != "default" ||
				reject.Container != "web" || reject.ExecutionIdentity != "container:default/shop-0/web" {
				t.Fatalf("conflict audit metadata = %+v", reject)
			}
			if reject.SessionID != "" || reject.Sequence != nil {
				t.Fatalf("conflict audit event attached to a session or input: %+v", reject)
			}
			if afterSessionEvents := ts.audit.eventsFor(keyed.SessionID); len(afterSessionEvents) != len(beforeSessionEvents) {
				t.Fatalf("conflict audit attached to original session: %+v", afterSessionEvents)
			}
			establish := 0
			for _, event := range afterEvents {
				if event.Event == TerminalEventEstablish {
					establish++
				}
			}
			if establish != 1 {
				t.Fatalf("establish events = %d, want 1", establish)
			}
			encoded, err := json.Marshal(reject)
			if err != nil {
				t.Fatalf("marshal conflict audit event: %v", err)
			}
			if text := string(encoded); strings.Contains(text, keyed.SessionID) || strings.Contains(text, keyed.Token) || strings.Contains(text, "keyed-live") {
				t.Fatalf("conflict audit event discloses session, token or key: %s", text)
			}

			if state == TerminalStateConnecting {
				requireTerminalOK(t, ts.attach(t, keyed.SessionID, keyed.Token, nil), http.StatusOK)
			} else {
				requireTerminalOK(t, ts.input(t, keyed.SessionID, keyed.Token, 1, []byte("echo ok\n"), "", nil), http.StatusOK)
			}
		})
	}
}

// KOSD-TC-184 / KOSD-C-90: target authorization is judged before the keyless
// conflict. A keyless create against a target whose permission was withdrawn
// answers 403 terminal_target_unavailable, not 409 conflict, and discloses
// nothing about the existing keyed session.
func TestTerminalCreate__AuthorizesTheTargetBeforeJudgingTheKeylessConflict(t *testing.T) {
	ts := newTerminalTestServer()
	ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
	payload := terminalCreatePayload(t, coverPodTerminalRequest())
	keyedRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("keyed-revoked"))
	requireTerminalOK(t, keyedRecorder, http.StatusCreated)
	keyed := decodeTerminalCreate(t, keyedRecorder)
	if keyed.Token == "" {
		t.Fatal("keyed create delivered no token")
	}

	ts.server.authorizer = refusingAuthorizer{err: errors.New("access: refused")}
	recorder := terminalCreateResponder(ts.server, payload, nil)
	failure := requireTerminalFailure(t, recorder, http.StatusForbidden, CodeTerminalTargetUnavailable)
	if failure.Code == CodeConflict {
		t.Fatal("keyless create after revocation returned a conflict")
	}
	if failure.Object != nil || failure.Current != nil {
		t.Fatalf("keyless create after revocation leaked target content: %+v", failure)
	}
	if body := recorder.Body.String(); strings.Contains(body, keyed.SessionID) || strings.Contains(body, keyed.Token) ||
		strings.Contains(body, `"token"`) || strings.Contains(body, `"sessionId"`) || strings.Contains(body, "shop-0") {
		t.Fatalf("keyless create after revocation disclosed the session or target: %s", body)
	}
	sessions := ts.server.terminal.registry.snapshot()
	if len(sessions) != 1 || sessions[0].id != keyed.SessionID {
		t.Fatalf("sessions = %+v, want only the original %q", sessions, keyed.SessionID)
	}
	if state, _ := ts.sessionState(sessions[0]); state != TerminalStateConnecting {
		t.Fatalf("original session state = %q, want connecting", state)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "shop-0-uid"); account != 1 || target != 1 {
		t.Fatalf("occupancy = %d/%d, want 1/1", account, target)
	}
	events := ts.audit.allEvents()
	reject := events[len(events)-1]
	if reject.Event != TerminalEventReject || reject.Result != ResultRejected || reject.SessionID != "" {
		t.Fatalf("authorization rejection audit = %+v, want an unattached reject", reject)
	}
}

// KOSD-TC-188 / KOSD-C-90: the keyless conflict is judged before the new
// session limits, so a full account or target still answers 409 for a keyless
// request and 429 for a keyed request without changing occupancy.
func TestTerminalCreate__ChecksTheKeylessConflictBeforeTheSessionLimit(t *testing.T) {
	t.Run("account limit 4/1", func(t *testing.T) {
		ts := newTerminalTestServer()
		for _, name := range []string{"node-a", "node-b", "node-c", "node-d"} {
			ts.addNode(name, "uid-"+strings.TrimPrefix(name, "node-"), true)
		}
		request := nodeCreateRequest("node-a", "uid-a")
		payload := terminalCreatePayload(t, request)
		firstID, firstToken, _ := ts.create(t, request, map[string]string{terminalIdempotencyHeader: "owner-a"})
		for _, name := range []string{"node-b", "node-c", "node-d"} {
			ts.create(t, nodeCreateRequest(name, "uid-"+strings.TrimPrefix(name, "node-")), map[string]string{terminalIdempotencyHeader: "owner-" + name})
		}
		session := ts.session(t, firstID)
		before := terminalFingerprint(session)
		beforeEvents := ts.audit.allEvents()

		limitRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("owner-new"))
		requireTerminalFailure(t, limitRecorder, http.StatusTooManyRequests, CodeTerminalSessionLimit)
		conflictRecorder := terminalCreateResponder(ts.server, payload, nil)
		requireKeylessConflict(t, conflictRecorder, firstID, firstToken, "owner-new", "node-a", "uid-a")

		if got := terminalFingerprint(session); got != before {
			t.Fatalf("limit/conflict changed the keyed session: got %+v, want %+v", got, before)
		}
		if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 4 || target != 1 {
			t.Fatalf("occupancy = %d/%d, want 4/1", account, target)
		}
		if sessions := ts.server.terminal.registry.snapshot(); len(sessions) != 4 {
			t.Fatalf("sessions = %d, want 4", len(sessions))
		}
		establish := 0
		for _, event := range ts.audit.allEvents() {
			if event.Event == TerminalEventEstablish {
				establish++
			}
		}
		if establish != len(beforeEvents) {
			t.Fatalf("establish events = %d, want %d", establish, len(beforeEvents))
		}
	})

	t.Run("target limit 1/4", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		request := nodeCreateRequest("node-a", "uid-a")
		payload := terminalCreatePayload(t, request)
		firstID, firstToken, _ := ts.create(t, request, map[string]string{terminalIdempotencyHeader: "owner-a"})

		ts.console.setSession("other", "Owner", "console-other")
		for _, key := range []string{"other-1", "other-2", "other-3"} {
			ts.create(t, request, map[string]string{terminalIdempotencyHeader: key})
		}
		ts.console.setSession("owner", "Owner", "console-owner")

		session := ts.session(t, firstID)
		before := terminalFingerprint(session)
		beforeEvents := ts.audit.allEvents()

		limitRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("owner-new"))
		requireTerminalFailure(t, limitRecorder, http.StatusTooManyRequests, CodeTerminalSessionLimit)
		conflictRecorder := terminalCreateResponder(ts.server, payload, nil)
		requireKeylessConflict(t, conflictRecorder, firstID, firstToken, "owner-new", "node-a", "uid-a")

		if got := terminalFingerprint(session); got != before {
			t.Fatalf("limit/conflict changed the keyed session: got %+v, want %+v", got, before)
		}
		if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 1 || target != 4 {
			t.Fatalf("occupancy = %d/%d, want 1/4", account, target)
		}
		if sessions := ts.server.terminal.registry.snapshot(); len(sessions) != 4 {
			t.Fatalf("sessions = %d, want 4", len(sessions))
		}
		establish := 0
		for _, event := range ts.audit.allEvents() {
			if event.Event == TerminalEventEstablish {
				establish++
			}
		}
		if establish != len(beforeEvents) {
			t.Fatalf("establish events = %d, want %d", establish, len(beforeEvents))
		}
	})
}

// KOSD-TC-188 / KOSD-C-90: a keyless request that started while empty must not
// take a slot when a keyed request occupies the scope first; admission is one
// serialized decision.
func TestTerminalCreate__AdmitsAKeyedCreateFirstBetweenOverlappingKeylessAndKeyedRequests(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	gate := newGatedTerminalSource(ts.source)
	ts.server.source = gate
	defer gate.unblock()

	payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
	keylessResult := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		keylessResult <- terminalCreateResponder(ts.server, payload, nil)
	}()
	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("keyless request did not reach the target read")
	}
	if sessions := ts.server.terminal.registry.snapshot(); len(sessions) != 0 {
		t.Fatalf("sessions = %d before keyed create, want 0", len(sessions))
	}

	keyedRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("interleaved-keyed"))
	requireTerminalOK(t, keyedRecorder, http.StatusCreated)
	keyed := decodeTerminalCreate(t, keyedRecorder)
	if keyed.SessionID == "" || keyed.Token == "" {
		t.Fatalf("keyed create = %+v, want session and token", keyed)
	}
	keyedSession := ts.session(t, keyed.SessionID)
	before := terminalFingerprint(keyedSession)
	gate.unblock()

	var keylessRecorder *httptest.ResponseRecorder
	select {
	case keylessRecorder = <-keylessResult:
	case <-time.After(2 * time.Second):
		t.Fatal("keyless request did not finish after keyed placement")
	}
	requireKeylessConflict(t, keylessRecorder, keyed.SessionID, keyed.Token, "interleaved-keyed", "node-a", "uid-a")

	if got := terminalFingerprint(keyedSession); got != before {
		t.Fatalf("keyless conflict changed the keyed session: got %+v, want %+v", got, before)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 1 || target != 1 {
		t.Fatalf("occupancy = %d/%d, want 1/1", account, target)
	}
	sessions := ts.server.terminal.registry.snapshot()
	if len(sessions) != 1 || sessions[0].id != keyed.SessionID {
		t.Fatalf("sessions = %+v, want only %q", sessions, keyed.SessionID)
	}
	establish := 0
	for _, event := range ts.audit.allEvents() {
		if event.Event == TerminalEventEstablish {
			establish++
		}
	}
	if establish != 1 {
		t.Fatalf("establish events = %d, want 1", establish)
	}
}

// KOSD-TC-183 / KOSD-C-92: when the conflict rejection cannot be audited the
// create answers 503 terminal_audit_unavailable, delivers no new session or
// token, and ends the existing live session under the audit-unavailable rule.
func TestTerminalCreate__RefusesAKeylessConflictWhenItsRejectAuditCannotBeWritten(t *testing.T) {
	ts := newTerminalTestServer()
	ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
	payload := terminalCreatePayload(t, coverPodTerminalRequest())
	keyedRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("keyed-audit-fail"))
	requireTerminalOK(t, keyedRecorder, http.StatusCreated)
	keyed := decodeTerminalCreate(t, keyedRecorder)
	beforeEvents := ts.audit.allEvents()

	ts.audit.appendErr = errors.New("trail down")
	recorder := terminalCreateResponder(ts.server, payload, nil)
	failure := requireTerminalFailure(t, recorder, http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
	if failure.Object != nil || failure.Current != nil {
		t.Fatalf("audit failure leaked object or current: %+v", failure)
	}
	if body := recorder.Body.String(); strings.Contains(body, keyed.SessionID) || strings.Contains(body, keyed.Token) || strings.Contains(body, `"token"`) {
		t.Fatalf("audit failure returned a session, token or token field: %s", body)
	}
	if afterEvents := ts.audit.allEvents(); len(afterEvents) != len(beforeEvents) {
		t.Fatalf("audit events = %d, want %d when the trail rejects writes", len(afterEvents), len(beforeEvents))
	}
	sessions := ts.server.terminal.registry.snapshot()
	if len(sessions) != 1 || sessions[0].id != keyed.SessionID {
		t.Fatalf("sessions = %+v, want only the existing %q", sessions, keyed.SessionID)
	}
	if state, reason := ts.sessionState(sessions[0]); state != TerminalStateFailed || reason == "" {
		t.Fatalf("existing session state/reason = %q/%q, want failed with a reason", state, reason)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "shop-0-uid"); account != 0 || target != 0 {
		t.Fatalf("occupancy = %d/%d, want 0/0 after audit failure", account, target)
	}
}

// KOSD-TC-188 / KOSD-C-90: the keyless conflict applies only inside the same
// account, console login, origin, extension, target UID and container scope.
func TestTerminalCreate__AppliesTheKeylessConflictOnlyInsideItsScope(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(ts *terminalTestServer) (terminalCreateRequest, http.Header)
	}{
		{
			name: "another origin",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, http.Header) {
				headers := http.Header{}
				headers.Set("Origin", "https://other.example")
				return coverPodTerminalRequest(), headers
			},
		},
		{
			name: "another extension",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, http.Header) {
				ts.extensions.set("other-terminal", true)
				request := coverPodTerminalRequest()
				request.Extension = "other-terminal"
				return request, nil
			},
		},
		{
			name: "another container",
			prepare: func(ts *terminalTestServer) (terminalCreateRequest, http.Header) {
				for _, object := range ts.source.objects {
					if text(object.Object["kind"]) != "Pod" {
						continue
					}
					spec := object.Object["spec"].(map[string]any)
					containers := spec["containers"].([]any)
					spec["containers"] = append(containers, map[string]any{"name": "debug"})
				}
				request := coverPodTerminalRequest()
				request.Container = "debug"
				return request, nil
			},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
			keyedRecorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, coverPodTerminalRequest()), singleIdempotencyKey("keyed-scope"))
			requireTerminalOK(t, keyedRecorder, http.StatusCreated)
			keyed := decodeTerminalCreate(t, keyedRecorder)

			request, headers := testCase.prepare(ts)
			recorder := terminalCreateResponder(ts.server, terminalCreatePayload(t, request), headers)
			requireTerminalOK(t, recorder, http.StatusCreated)
			created := decodeTerminalCreate(t, recorder)
			if created.SessionID == keyed.SessionID || created.Token == "" {
				t.Fatalf("keyless create = %+v, want a distinct session and token", created)
			}
			if account, target := ts.server.terminal.registry.counts("owner", "shop-0-uid"); account != 2 || target != 2 {
				t.Fatalf("occupancy = %d/%d, want 2/2", account, target)
			}
			if sessions := ts.server.terminal.registry.snapshot(); len(sessions) != 2 {
				t.Fatalf("sessions = %d, want 2", len(sessions))
			}
		})
	}
}

// KOSD-TC-188 / KOSD-C-90: once the keyed session is terminal, a keyless create
// takes a new session and token, and its retry merges without another token.
func TestTerminalCreate__AllowsAKeylessCreateAfterTheKeyedSessionEnds(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
	keyedRecorder := terminalCreateResponder(ts.server, payload, singleIdempotencyKey("keyed-ended"))
	requireTerminalOK(t, keyedRecorder, http.StatusCreated)
	keyed := decodeTerminalCreate(t, keyedRecorder)
	requireTerminalOK(t, ts.end(t, keyed.SessionID), http.StatusOK)

	keylessRecorder := terminalCreateResponder(ts.server, payload, nil)
	requireTerminalOK(t, keylessRecorder, http.StatusCreated)
	keyless := decodeTerminalCreate(t, keylessRecorder)
	if keyless.SessionID == keyed.SessionID || keyless.Token == "" {
		t.Fatalf("keyless create = %+v, want a new session and token", keyless)
	}
	repeatRecorder := terminalCreateResponder(ts.server, payload, nil)
	requireTerminalOK(t, repeatRecorder, http.StatusOK)
	repeated := decodeTerminalCreate(t, repeatRecorder)
	if repeated.SessionID != keyless.SessionID || repeated.Token != "" {
		t.Fatalf("keyless repeat = %+v, want %q without a token", repeated, keyless.SessionID)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 1 || target != 1 {
		t.Fatalf("occupancy = %d/%d, want 1/1", account, target)
	}
}

// KOSD-TC-188 / KOSD-C-90: concurrent keyed creates for one key establish at
// most one session and deliver one token; a concurrent reuse for another
// target answers 409 conflict.
func TestTerminalCreate__SerializesConcurrentKeyedCreates(t *testing.T) {
	t.Run("same target", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		headers := singleIdempotencyKey("concurrent-key")
		const callers = 8
		results := make(chan *httptest.ResponseRecorder, callers)
		var wait sync.WaitGroup
		for range callers {
			wait.Add(1)
			go func() {
				defer wait.Done()
				results <- terminalCreateResponder(ts.server, payload, headers)
			}()
		}
		wait.Wait()
		close(results)

		createdCount, replayedCount := 0, 0
		sessionIDs := map[string]bool{}
		for recorder := range results {
			switch recorder.Code {
			case http.StatusCreated:
				createdCount++
				response := decodeTerminalCreate(t, recorder)
				if response.Token == "" {
					t.Fatal("the created response carried no token")
				}
				sessionIDs[response.SessionID] = true
			case http.StatusOK:
				replayedCount++
				response := decodeTerminalCreate(t, recorder)
				if response.Token != "" {
					t.Fatalf("a replayed response delivered a token: %+v", response)
				}
				sessionIDs[response.SessionID] = true
			default:
				t.Fatalf("concurrent create = %d %s", recorder.Code, recorder.Body.String())
			}
		}
		if createdCount != 1 || replayedCount != callers-1 {
			t.Fatalf("created/replayed = %d/%d, want 1/%d", createdCount, replayedCount, callers-1)
		}
		if len(sessionIDs) != 1 {
			t.Fatalf("session ids = %v, want one", sessionIDs)
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatalf("sessions = %d, want 1", len(ts.server.terminal.registry.snapshot()))
		}
		establish := 0
		for _, event := range ts.audit.allEvents() {
			if event.Event == TerminalEventEstablish {
				establish++
			}
		}
		if establish != 1 {
			t.Fatalf("establish events = %d, want 1", establish)
		}
	})

	t.Run("another target", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		ts.addNode("node-b", "uid-b", true)
		headers := singleIdempotencyKey("concurrent-conflict")
		payloads := [][]byte{
			terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a")),
			terminalCreatePayload(t, nodeCreateRequest("node-b", "uid-b")),
		}
		results := make(chan *httptest.ResponseRecorder, len(payloads))
		var wait sync.WaitGroup
		for _, payload := range payloads {
			wait.Add(1)
			go func(payload []byte) {
				defer wait.Done()
				results <- terminalCreateResponder(ts.server, payload, headers)
			}(payload)
		}
		wait.Wait()
		close(results)

		createdCount, conflictedCount := 0, 0
		for recorder := range results {
			switch recorder.Code {
			case http.StatusCreated:
				createdCount++
			case http.StatusConflict:
				conflictedCount++
				if failure := decodeTerminalError(t, recorder); failure.Code != CodeConflict {
					t.Fatalf("conflict code = %q, want %q", failure.Code, CodeConflict)
				}
			default:
				t.Fatalf("concurrent conflict = %d %s", recorder.Code, recorder.Body.String())
			}
		}
		if createdCount != 1 || conflictedCount != 1 {
			t.Fatalf("created/conflicted = %d/%d, want 1/1", createdCount, conflictedCount)
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatalf("sessions = %d, want 1", len(ts.server.terminal.registry.snapshot()))
		}
	})

	t.Run("keyless requests", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		payload := terminalCreatePayload(t, nodeCreateRequest("node-a", "uid-a"))
		const callers = 8
		results := make(chan *httptest.ResponseRecorder, callers)
		var wait sync.WaitGroup
		for range callers {
			wait.Add(1)
			go func() {
				defer wait.Done()
				results <- terminalCreateResponder(ts.server, payload, nil)
			}()
		}
		wait.Wait()
		close(results)

		createdCount, replayedCount := 0, 0
		sessionIDs := map[string]bool{}
		for recorder := range results {
			switch recorder.Code {
			case http.StatusCreated:
				createdCount++
				response := decodeTerminalCreate(t, recorder)
				if response.Token == "" {
					t.Fatal("the created keyless response carried no token")
				}
				sessionIDs[response.SessionID] = true
			case http.StatusOK:
				replayedCount++
				response := decodeTerminalCreate(t, recorder)
				if response.Token != "" {
					t.Fatalf("a replayed keyless response delivered a token: %+v", response)
				}
				sessionIDs[response.SessionID] = true
			default:
				t.Fatalf("concurrent keyless create = %d %s", recorder.Code, recorder.Body.String())
			}
		}
		if createdCount != 1 || replayedCount != callers-1 {
			t.Fatalf("created/replayed = %d/%d, want 1/%d", createdCount, replayedCount, callers-1)
		}
		if len(sessionIDs) != 1 {
			t.Fatalf("session ids = %v, want one", sessionIDs)
		}
		if len(ts.server.terminal.registry.snapshot()) != 1 {
			t.Fatalf("sessions = %d, want 1", len(ts.server.terminal.registry.snapshot()))
		}
	})
}

// terminalInputResponder builds one input request without a testing helper so
// goroutines can receive the recorder through a channel.
func terminalInputResponder(ts *terminalTestServer, sessionID, token string, sequence uint64, data []byte, query string) *httptest.ResponseRecorder {
	return terminalInputResponderWithContext(context.Background(), ts, sessionID, token, sequence, data, query)
}

func terminalInputResponderWithContext(ctx context.Context, ts *terminalTestServer, sessionID, token string, sequence uint64, data []byte, query string) *httptest.ResponseRecorder {
	path := "/api/v1/terminal/sessions/" + sessionID + "/input"
	if query != "" {
		path += "?" + query
	}
	payload, _ := json.Marshal(terminalInputRequest{Sequence: sequence, Data: base64.StdEncoding.EncodeToString(data)})
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload)).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	ts.server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// blockingTerminalChannel blocks its first Send so a test can settle the
// session while one batch is in flight.
type blockingTerminalChannel struct {
	input   terminalTestChannelCore
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *blockingTerminalChannel) Seal() { c.input.seal() }

func (c *blockingTerminalChannel) send(_ uint64, _ []byte) (TerminalReceipt, error) {
	c.once.Do(func() {
		close(c.started)
		<-c.release
	})
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *blockingTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

// KOSD-TC-183 / KOSD-C-92: a batch the executor accepted while the session
// settled is answered as an unconfirmed conflict, never as a ended target, and
// the audit keeps the true receipt and the settlement reason.
func TestTerminalInput__AnswersASettledBatchWithoutClaimingTheTargetEnded(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &blockingTerminalChannel{started: make(chan struct{}), release: make(chan struct{})}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	result := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		result <- terminalInputResponder(ts, sessionID, token, 1, []byte("x"), "")
	}()
	select {
	case <-channel.started:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not reach the executor")
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	close(channel.release)
	var recorder *httptest.ResponseRecorder
	select {
	case recorder = <-result:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not finish after the session settled")
	}
	failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || len(failure.Applied) != 0 || !failure.RequiresUserAction {
		t.Fatalf("settled batch failure = %+v", failure)
	}
	events := ts.audit.eventsFor(sessionID)
	var input, end *TerminalEvent
	for index := range events {
		switch events[index].Event {
		case TerminalEventInput:
			input = &events[index]
		case TerminalEventEnd:
			end = &events[index]
		}
	}
	if input == nil || input.Result != TerminalReceiptAccepted || input.Sequence == nil || *input.Sequence != 1 ||
		input.Receipt != TerminalReceiptAccepted || end == nil || end.Reason != TerminalReasonEnded {
		t.Fatalf("audit for a settled accepted batch = %+v", events)
	}
}

// KOSD-TC-183 / KOSD-C-92: the final end audit records the stable reason for a
// normal end and for a dropped stream.
func TestTerminalEndAudit__RecordsStableReasonsForEndAndDisconnect(t *testing.T) {
	t.Run("normal end", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
		requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
		events := ts.audit.eventsFor(sessionID)
		if len(events) != 2 || events[1].Event != TerminalEventEnd || events[1].Reason != TerminalReasonEnded {
			t.Fatalf("normal end audit = %+v", events)
		}
		if view := decodeTerminalView(t, ts.status(t, sessionID)); view.State != TerminalStateClosed || view.Reason != TerminalReasonEnded {
			t.Fatalf("normal end view = %+v", view)
		}
	})
	t.Run("stream disconnect", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		channel := newStreamingTerminalChannel()
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, cancel := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
		cancel()
		deadline := time.Now().Add(3 * time.Second)
		for {
			state, reason := ts.sessionState(ts.session(t, sessionID))
			if state == TerminalStateClosed && reason == TerminalReasonConnectionLost {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("disconnect = %q/%q", state, reason)
			}
			time.Sleep(10 * time.Millisecond)
		}
		events := ts.audit.eventsFor(sessionID)
		if len(events) != 2 || events[1].Event != TerminalEventEnd || events[1].Reason != TerminalReasonConnectionLost {
			t.Fatalf("disconnect audit = %+v", events)
		}
		if view := decodeTerminalView(t, ts.status(t, sessionID)); view.State != TerminalStateClosed || view.Reason != TerminalReasonConnectionLost {
			t.Fatalf("disconnect view = %+v", view)
		}
	})
}

// KOSD-TC-183 / KOSD-C-92: a disabled component and an uninstalled component
// settle with distinct reasons in the final frame, the view and the end audit.
func TestTerminalComponent__ClosesWithItsOwnReasonAcrossFinalFrameViewAndAudit(t *testing.T) {
	cases := []struct {
		name   string
		phase  string
		reason string
	}{
		{name: "disabled", phase: "Disabled", reason: TerminalReasonComponentDisabled},
		{name: "uninstalled", phase: "", reason: TerminalReasonComponentUninstalled},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			channel := newStreamingTerminalChannel()
			ts.executor.channel = channel
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			srv := httptest.NewServer(ts.server.Handler())
			t.Cleanup(srv.Close)
			query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
			_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
			requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

			ts.extensions.set(terminalTestExtension, false)
			ts.extensions.setPhase(terminalTestExtension, testCase.phase)
			requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), query, nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)
			if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != testCase.reason {
				t.Fatalf("close = %q/%q, want closed/%s", state, reason, testCase.reason)
			}
			final := readTerminalStreamFrame(t, reader)
			view := requireTerminalStreamState(t, final, sessionID, TerminalStateClosed)
			if view["reason"] != testCase.reason {
				t.Fatalf("final frame reason = %v, want %s", view["reason"], testCase.reason)
			}
			if _, found := final["error"]; found {
				t.Fatalf("closed final frame carries an error: %v", final)
			}
			if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateClosed || got.Reason != testCase.reason {
				t.Fatalf("view = %+v, want closed/%s", got, testCase.reason)
			}
			events := ts.audit.eventsFor(sessionID)
			var end *TerminalEvent
			for index := range events {
				if events[index].Event == TerminalEventEnd {
					end = &events[index]
				}
			}
			if end == nil || end.Reason != testCase.reason {
				t.Fatalf("end audit = %+v, want reason %s", end, testCase.reason)
			}
		})
	}
}

// KOSD-TC-183 / KOSD-C-92: the first attach must confirm the audit trail
// before opening an executor, and the termination table settles an audit
// outage with terminal_audit_unavailable even when the token also expired.
func TestTerminalAttach__ChecksAuditBeforeOpeningAndPrioritizesAuditOverExpiry(t *testing.T) {
	testCases := []struct {
		name   string
		expire bool
	}{
		{name: "audit unavailable"},
		{name: "audit unavailable with an expired token", expire: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			if testCase.expire {
				ts.clock.Advance(TerminalTokenLifetime)
			}
			ts.audit.setAvailableErr(errors.New("trail down"))

			recorder := ts.attach(t, sessionID, token, nil)
			failure := requireTerminalFailure(t, recorder, http.StatusServiceUnavailable, CodeTerminalAuditUnavailable)
			if failure.Stage != StageApply || failure.SideEffects != SideEffectsNone {
				t.Fatalf("attach failure = %+v, want apply/none", failure)
			}
			if len(ts.executor.opened()) != 0 {
				t.Fatalf("attach opened %d executor channels, want 0", len(ts.executor.opened()))
			}
			if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateFailed || reason != CodeTerminalAuditUnavailable {
				t.Fatalf("settled session = %q/%q, want failed/%s", state, reason, CodeTerminalAuditUnavailable)
			}
			view := decodeTerminalView(t, ts.status(t, sessionID))
			if view.State != TerminalStateFailed || view.Reason != CodeTerminalAuditUnavailable {
				t.Fatalf("view = %+v, want failed/%s", view, CodeTerminalAuditUnavailable)
			}
			ends := 0
			for _, event := range ts.audit.eventsFor(sessionID) {
				if event.Event == TerminalEventEnd {
					ends++
					if event.Reason != CodeTerminalAuditUnavailable {
						t.Fatalf("end audit reason = %q, want %s", event.Reason, CodeTerminalAuditUnavailable)
					}
				}
			}
			if ends != 1 {
				t.Fatalf("end audits = %d, want exactly one settlement", ends)
			}
		})
	}
}
