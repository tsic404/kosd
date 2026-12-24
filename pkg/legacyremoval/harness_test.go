package legacyremoval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(duration)
}

type recordingDispatch struct {
	mu    sync.Mutex
	calls [][2]string
}

func (d *recordingDispatch) Record(_ context.Context, sessionHash, requestID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, [2]string{sessionHash, requestID})
}

func (d *recordingDispatch) Calls() [][2]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([][2]string(nil), d.calls...)
}

func (d *recordingDispatch) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = nil
}

// fakeCluster is the authoritative object source and the KOSD-C-103 executor
// fixture of one test.
type fakeCluster struct {
	mu sync.Mutex

	installation Installation
	store        *identity.Store

	entries  map[string]DesktopEntry
	apps     map[string]Application
	evidence map[string][]OwnershipEvidence

	installErr    error
	listErr       error
	readErr       error
	appErr        error
	evidenceErr   error
	roleErr       error
	entryWrite    bool
	entryWriteErr error

	createErr      error
	deleteErr      error
	deleteOutcome  DeleteOutcome
	terminalErr    error
	reclaimErr     error
	recoverOutcome DeleteOutcome
	recoverFound   bool
	recoverErr     error

	nextUID         int
	createCalls     int
	deleteCalls     int
	terminalCalls   int
	reclaimCalls    int
	terminalWritten []string
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{
		installation: Installation{
			UID: "installation-1", Declaration: "sha256:decl-1", Extension: "kos-dashboard",
			ApprovedDeleteNamespaces: []string{"apps-a", "apps-b"},
			ReadableNamespaces:       []string{"apps-a", "apps-b"},
		},
		entries:    map[string]DesktopEntry{},
		apps:       map[string]Application{},
		evidence:   map[string][]OwnershipEvidence{},
		entryWrite: true,
	}
}

func entryKey(namespace, name string) string { return namespace + "/" + name }

func copyEntry(entry DesktopEntry) DesktopEntry {
	entry.Labels = copyMap(entry.Labels)
	entry.Annotations = copyMap(entry.Annotations)
	entry.Spec = copyAnyMap(entry.Spec)
	entry.Status = copyAnyMap(entry.Status)
	entry.SpecApplication = copyAnyMap(entry.SpecApplication)
	if entry.ApplicationRef != nil {
		ref := *entry.ApplicationRef
		entry.ApplicationRef = &ref
	}
	return entry
}

func copyMap(values map[string]string) map[string]string {
	copied := make(map[string]string, len(values))
	for key, value := range values {
		copied[key] = value
	}
	return copied
}

func copyAnyMap(values map[string]any) map[string]any {
	if len(values) == 0 {
		return map[string]any{}
	}
	copied := make(map[string]any, len(values))
	for key, value := range values {
		copied[key] = value
	}
	return copied
}

func (c *fakeCluster) putEntry(entry DesktopEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry.Exists = true
	c.entries[entryKey(entry.Namespace, entry.Name)] = copyEntry(entry)
}

func (c *fakeCluster) addOwnership(accountID, username string, entry DesktopEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evidence[entry.UID] = append(c.evidence[entry.UID], OwnershipEvidence{
		Actor: username, ActorAccountID: accountID, ObjectUID: entry.UID,
		Group: DesktopEntryGroup, Resource: DesktopEntryResource,
		Namespace: entry.Namespace, Name: entry.Name,
		Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
	})
}

func (c *fakeCluster) putApp(app Application) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.apps[app.UID] = app
}

func (c *fakeCluster) replaceEvidence(uid string, evidence ...OwnershipEvidence) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evidence[uid] = append([]OwnershipEvidence(nil), evidence...)
}

func (c *fakeCluster) snapshotEntry(namespace, name string) (DesktopEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[entryKey(namespace, name)]
	if !ok {
		return DesktopEntry{}, false
	}
	return copyEntry(entry), true
}

func (c *fakeCluster) removeEntry(namespace, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, entryKey(namespace, name))
}

func (c *fakeCluster) counts() (creates, deletes, terminals, reclaims int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.createCalls, c.deleteCalls, c.terminalCalls, c.reclaimCalls
}

func (c *fakeCluster) Installation(context.Context) (Installation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.installErr != nil {
		return Installation{}, c.installErr
	}
	installation := c.installation
	installation.ApprovedDeleteNamespaces = append([]string(nil), installation.ApprovedDeleteNamespaces...)
	installation.ReadableNamespaces = append([]string(nil), installation.ReadableNamespaces...)
	return installation, nil
}

func (c *fakeCluster) ListDesktopEntries(_ context.Context, namespaces []string) ([]DesktopEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listErr != nil {
		return nil, c.listErr
	}
	allowed := map[string]bool{}
	for _, namespace := range namespaces {
		allowed[namespace] = true
	}
	entries := make([]DesktopEntry, 0, len(c.entries))
	for _, entry := range c.entries {
		if allowed[entry.Namespace] {
			entries = append(entries, copyEntry(entry))
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].UID < entries[j].UID })
	return entries, nil
}

func (c *fakeCluster) ReadDesktopEntry(_ context.Context, namespace, name string) (DesktopEntry, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readErr != nil {
		return DesktopEntry{}, false, c.readErr
	}
	entry, ok := c.entries[entryKey(namespace, name)]
	if !ok {
		return DesktopEntry{}, false, nil
	}
	return copyEntry(entry), true, nil
}

func (c *fakeCluster) FindApplication(_ context.Context, _ SessionIdentity, uid string) (Application, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.appErr != nil {
		return Application{}, false, c.appErr
	}
	app, ok := c.apps[uid]
	return app, ok, nil
}

func (c *fakeCluster) OwnershipEvidence(_ context.Context, uid string) ([]OwnershipEvidence, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.evidenceErr != nil {
		return nil, c.evidenceErr
	}
	return append([]OwnershipEvidence(nil), c.evidence[uid]...), nil
}

func (c *fakeCluster) EntryWrite(_ context.Context, _ SessionIdentity) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entryWrite, c.entryWriteErr
}

func (c *fakeCluster) Role(ctx context.Context, session SessionIdentity) (write.Role, error) {
	c.mu.Lock()
	roleErr := c.roleErr
	store := c.store
	c.mu.Unlock()
	if roleErr != nil {
		return "", roleErr
	}
	if store == nil {
		return "", ErrAuthorityUnavailable
	}
	user, err := store.UserByName(ctx, session.Username)
	if err != nil {
		if errors.Is(err, identity.ErrNotFound) {
			return "", ErrAuthorityDenied
		}
		return "", err
	}
	if user.Disabled || session.AccountID == "" || user.AccountID != session.AccountID {
		return "", ErrAuthorityDenied
	}
	return user.Role, nil
}

// store is attached after the identity database opens.
func (c *fakeCluster) useStore(store *identity.Store) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.store = store
}

func (c *fakeCluster) CreatePlaceholder(_ context.Context, _ ExecutionBinding, namespace, name string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.createCalls++
	if c.createErr != nil {
		return "", c.createErr
	}
	if _, exists := c.entries[entryKey(namespace, name)]; exists {
		return "", ErrPlaceholderNameTaken
	}
	if c.nextUID == 0 {
		c.nextUID = 1
	}
	uid := "placeholder-uid-" + strconv.Itoa(c.nextUID)
	c.nextUID++
	c.entries[entryKey(namespace, name)] = DesktopEntry{
		Namespace: namespace, Name: name, UID: uid, ResourceVersion: "1",
		Labels:      map[string]string{PlaceholderLabel: "true"},
		Annotations: map[string]string{WriteOperationLabel: WriteOperationRemoval},
		Spec:        map[string]any{}, Status: map[string]any{}, Exists: true,
	}
	return uid, nil
}

func (c *fakeCluster) DeleteTarget(_ context.Context, _ ExecutionBinding, namespace, name, uid, resourceVersion, _ string) (DeleteOutcome, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteCalls++
	if c.deleteErr != nil {
		return DeleteUnknown, c.deleteErr
	}
	if c.deleteOutcome != "" {
		return c.deleteOutcome, nil
	}
	key := entryKey(namespace, name)
	entry, ok := c.entries[key]
	if !ok || entry.UID != uid || entry.ResourceVersion != resourceVersion {
		return DeleteTargetChanged, nil
	}
	delete(c.entries, key)
	return DeleteSucceeded, nil
}

func (c *fakeCluster) RecoverDeleteOutcome(_ context.Context, _ ExecutionBinding, _ string, _ string, _ string, _ string, _ string) (DeleteOutcome, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.recoverErr != nil {
		return DeleteUnknown, false, c.recoverErr
	}
	return c.recoverOutcome, c.recoverFound, nil
}

func (c *fakeCluster) setRecover(outcome DeleteOutcome, found bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recoverOutcome = outcome
	c.recoverFound = found
}

func (c *fakeCluster) setDeleteOutcome(outcome DeleteOutcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteOutcome = outcome
}

func (c *fakeCluster) setEvidenceError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evidenceErr = err
}

func (c *fakeCluster) WriteTerminal(_ context.Context, _ ExecutionBinding, namespace, name, uid, resourceVersion, annotation, value string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.terminalCalls++
	c.terminalWritten = append(c.terminalWritten, annotation+"="+value)
	if c.terminalErr != nil {
		return c.terminalErr
	}
	key := entryKey(namespace, name)
	entry, ok := c.entries[key]
	if !ok || entry.UID != uid || entry.ResourceVersion != resourceVersion ||
		entry.Labels[PlaceholderLabel] != "true" ||
		entry.Annotations[WriteOperationLabel] != WriteOperationRemoval {
		return errors.New("fake: terminal target changed")
	}
	if annotation != WriteSuccessAnnotation && annotation != WriteFailureAnnotation {
		return errors.New("fake: unknown terminal annotation")
	}
	if _, success := entry.Annotations[WriteSuccessAnnotation]; success {
		if entry.Annotations[WriteSuccessAnnotation] != value && annotation == WriteSuccessAnnotation {
			return errors.New("fake: conflicting success annotation")
		}
		if annotation == WriteFailureAnnotation {
			return errors.New("fake: conflicting terminal annotations")
		}
	}
	if _, failure := entry.Annotations[WriteFailureAnnotation]; failure {
		if annotation == WriteSuccessAnnotation {
			return errors.New("fake: conflicting terminal annotations")
		}
	}
	entry.Annotations[annotation] = value
	entry.ResourceVersion = nextResourceVersion(entry.ResourceVersion)
	c.entries[key] = entry
	return nil
}

func nextResourceVersion(current string) string {
	if current == "1" {
		return "2"
	}
	return current + "1"
}

func (c *fakeCluster) ReclaimPlaceholder(_ context.Context, _ ExecutionBinding, namespace, name, uid, resourceVersion string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reclaimCalls++
	if c.reclaimErr != nil {
		return c.reclaimErr
	}
	key := entryKey(namespace, name)
	entry, ok := c.entries[key]
	if !ok || entry.UID != uid || entry.ResourceVersion != resourceVersion ||
		entry.Labels[PlaceholderLabel] != "true" ||
		entry.Annotations[WriteOperationLabel] != WriteOperationRemoval ||
		entry.Annotations[WriteFailureAnnotation] != "" {
		return errors.New("fake: placeholder cannot be reclaimed")
	}
	if success, present := entry.Annotations[WriteSuccessAnnotation]; present && success != "true" {
		return errors.New("fake: placeholder cannot be reclaimed")
	}
	delete(c.entries, key)
	return nil
}

// scriptedGate is a controllable switch gate.
type scriptedGate struct {
	mu      sync.Mutex
	verdict GateVerdict
	err     error
}

func passedGate() *scriptedGate {
	return &scriptedGate{verdict: GateVerdict{
		State: GatePassed, Epoch: 1,
		Open: func(context.Context) error { return nil },
	}}
}

func (g *scriptedGate) set(verdict GateVerdict, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.verdict = verdict
	g.err = err
}

func (g *scriptedGate) Evaluate(context.Context, string) (GateVerdict, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.verdict, g.err
}

type harness struct {
	t        *testing.T
	clock    *testClock
	store    *identity.Store
	accounts *identity.Service
	owner    identity.Login
	cluster  *fakeCluster
	gate     *scriptedGate
	dispatch *recordingDispatch
	storeL   *Store
	service  *Service
	server   *httptest.Server
	origin   ConsoleOrigin
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()
	clock := &testClock{now: time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)}
	store, err := identity.Open(ctx, identity.OpenOptions{
		Path: filepath.Join(t.TempDir(), "kos.db"), Now: clock.Now,
	})
	if err != nil {
		t.Fatalf("open identity store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	accounts := identity.New(store, identity.Config{
		Now: clock.Now, ConsoleSessions: true, Log: slog.New(slog.DiscardHandler),
	})
	bootstrap, err := accounts.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	first, err := accounts.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("first owner login: %v", err)
	}
	if err := accounts.ChangePassword(ctx, first.Token, bootstrap.OneTimePassword, "owner-password"); err != nil {
		t.Fatalf("change owner password: %v", err)
	}
	owner, err := accounts.Login(ctx, "owner", "owner-password")
	if err != nil {
		t.Fatalf("owner login: %v", err)
	}
	cluster := newFakeCluster()
	cluster.useStore(store)
	gate := passedGate()
	lstore := NewStore(store.DB(), clock.Now)
	for _, namespace := range []string{"apps-a", "apps-b"} {
		fence, err := lstore.BeginFenceRound(ctx, "installation-1", namespace)
		if err != nil {
			t.Fatalf("seed fence round: %v", err)
		}
		drained, err := lstore.MarkDrained(ctx, "installation-1", namespace, fence.Epoch)
		if err != nil || !drained {
			t.Fatalf("seed fence drained = %v, %v", drained, err)
		}
		if opened, err := lstore.OpenFence(ctx, "installation-1", namespace, fence.Epoch); err != nil || !opened {
			t.Fatalf("seed fence open = %v, %v", opened, err)
		}
	}
	dispatch := &recordingDispatch{}
	origin, err := ParseConsoleOrigin("https://console.example:8443")
	if err != nil {
		t.Fatalf("parse origin: %v", err)
	}
	service := NewService(Config{
		Store: lstore, Sessions: accounts, Catalog: cluster, Gate: gate,
		Executor: cluster, Origin: origin, Now: clock.Now,
		Log: slog.New(slog.DiscardHandler), Dispatch: dispatch.Record,
	})
	server := httptest.NewServer(NewHandler(service))
	t.Cleanup(server.Close)
	return &harness{
		t: t, clock: clock, store: store, accounts: accounts, owner: owner,
		cluster: cluster, gate: gate, dispatch: dispatch, storeL: lstore,
		service: service, server: server, origin: origin,
	}
}

func (h *harness) createAccount(username string, role write.Role) identity.Login {
	h.t.Helper()
	ctx := context.Background()
	created, err := h.accounts.CreateAccount(ctx, h.owner.Session, identity.NewAccount{
		Username: username, Role: role, OneTimePassword: username + "-one-time",
	})
	if err != nil {
		h.t.Fatalf("create account %s: %v", username, err)
	}
	if created.Account.Username != username {
		h.t.Fatalf("created account = %+v", created.Account)
	}
	first, err := h.accounts.Login(ctx, username, username+"-one-time")
	if err != nil {
		h.t.Fatalf("first login %s: %v", username, err)
	}
	if err := h.accounts.ChangePassword(ctx, first.Token, username+"-one-time", username+"-password"); err != nil {
		h.t.Fatalf("change password %s: %v", username, err)
	}
	login, err := h.accounts.Login(ctx, username, username+"-password")
	if err != nil {
		h.t.Fatalf("login %s: %v", username, err)
	}
	return login
}

func (h *harness) entry(namespace, name, uid, owner, cleanupState string, app *ApplicationRef) DesktopEntry {
	return DesktopEntry{
		Namespace: namespace, Name: name, UID: uid, ResourceVersion: "7",
		Owner: owner, CleanupState: cleanupState, ApplicationRef: app,
		Labels: map[string]string{}, Annotations: map[string]string{},
		Spec: map[string]any{"owner": owner, "title": name}, Status: map[string]any{},
		Exists: true,
	}
}

func (h *harness) addApp(namespace, name, uid, version string, visible bool) Application {
	app := Application{
		Namespace: namespace, Name: name, UID: uid, ResourceVersion: version, Visible: visible,
	}
	h.cluster.putApp(app)
	return app
}

// setGatePending emulates the trusted entry's fence round closing pending for
// one namespace: the same transaction revokes its unconsumed credentials
// (KOSD-C-128), then the gate reports pending.
func (h *harness) setGatePending(namespace string) {
	h.t.Helper()
	if err := h.storeL.MarkPending(context.Background(), "installation-1", namespace, 1); err != nil {
		h.t.Fatalf("mark gate pending: %v", err)
	}
	h.gate.set(GateVerdict{State: GatePending, Epoch: 1}, nil)
}

func (h *harness) setGatePassed() {
	h.t.Helper()
	for _, namespace := range []string{"apps-a", "apps-b"} {
		if _, err := h.storeL.db.ExecContext(context.Background(), `UPDATE legacy_removal_fences
			SET epoch = 1, state = ?, previous_opened_epoch = 1
			WHERE installation_uid = ? AND namespace = ?`, FenceOpen, "installation-1", namespace); err != nil {
			h.t.Fatalf("reset passed fence: %v", err)
		}
	}
	h.gate.set(passedGate().verdict, nil)
}

func appRef(app Application) *ApplicationRef {
	group, kind, namespace, name, uid, version :=
		api.Group, "Application", app.Namespace, app.Name, app.UID, app.ResourceVersion
	return &ApplicationRef{
		Group: &group, Kind: &kind, Namespace: &namespace,
		Name: &name, UID: &uid, ResourceVersion: &version,
	}
}

func (h *harness) addEphemeralEntry(entry DesktopEntry, accountID, username string) {
	h.cluster.putEntry(entry)
	h.cluster.addOwnership(accountID, username, entry)
}

type apiResponse struct {
	status int
	header http.Header
	raw    []byte
	body   map[string]any
}

func (h *harness) post(path, body, cookie, origin string, headers map[string]string) apiResponse {
	return h.request(http.MethodPost, path, body, cookie, origin, headers)
}

func (h *harness) get(path, cookie string, headers map[string]string) apiResponse {
	return h.request(http.MethodGet, path, "", cookie, "", headers)
}

func (h *harness) request(method, path, body, cookie, origin string, headers map[string]string) apiResponse {
	h.t.Helper()
	var reader io.Reader
	if body != "" {
		reader = bytes.NewBufferString(body)
	}
	request, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		h.t.Fatalf("build request: %v", err)
	}
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
	}
	if cookie != "" {
		request.Header.Set("Cookie", identity.ConsoleSessionCookieName+"="+cookie)
	}
	if origin != "" {
		request.Header.Set("Origin", origin)
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatalf("read response: %v", err)
	}
	answer := apiResponse{status: response.StatusCode, header: response.Header, raw: raw}
	if len(bytes.TrimSpace(raw)) > 0 {
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err == nil {
			answer.body = decoded
		}
	}
	return answer
}

func (h *harness) requestWithHeaders(method, path, body string, headers map[string][]string) apiResponse {
	h.t.Helper()
	var reader io.Reader
	if body != "" {
		reader = bytes.NewBufferString(body)
	}
	request, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		h.t.Fatalf("build request: %v", err)
	}
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
	}
	for key, values := range headers {
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatalf("read response: %v", err)
	}
	answer := apiResponse{status: response.StatusCode, header: response.Header, raw: raw}
	if len(bytes.TrimSpace(raw)) > 0 {
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err == nil {
			answer.body = decoded
		}
	}
	return answer
}

func (r apiResponse) errorBody(t *testing.T) map[string]any {
	t.Helper()
	envelope, ok := r.body["error"].(map[string]any)
	if !ok {
		t.Fatalf("response %d %s has no error envelope", r.status, r.raw)
	}
	return envelope
}

func (h *harness) selectTokens(login identity.Login, body string) []string {
	h.t.Helper()
	response := h.post(SelectionsPath, body, login.Cookie, h.origin.OriginHeader(), nil)
	if response.status != http.StatusOK {
		h.t.Fatalf("select = %d %s", response.status, response.raw)
	}
	rawSelections, ok := response.body["selections"].([]any)
	if !ok {
		h.t.Fatalf("select body has no selections array: %s", response.raw)
	}
	tokens := make([]string, 0, len(rawSelections))
	for _, item := range rawSelections {
		object, ok := item.(map[string]any)
		if !ok {
			h.t.Fatalf("selection item is not an object: %v", item)
		}
		token, ok := object["selectionToken"].(string)
		if !ok || token == "" {
			h.t.Fatalf("selection item has no selectionToken: %v", item)
		}
		tokens = append(tokens, token)
	}
	return tokens
}

func (h *harness) exchange(login identity.Login, token string) string {
	h.t.Helper()
	body, _ := json.Marshal(map[string]string{"selectionToken": token})
	response := h.post(ExchangePath, string(body), login.Cookie, h.origin.OriginHeader(), nil)
	if response.status != http.StatusOK {
		h.t.Fatalf("exchange = %d %s", response.status, response.raw)
	}
	handle, ok := response.body["legacyRemovalHandle"].(string)
	if !ok || handle == "" {
		h.t.Fatalf("exchange body has no handle: %s", response.raw)
	}
	return handle
}

func (h *harness) submit(login identity.Login, handle, requestID string) apiResponse {
	h.t.Helper()
	body, _ := json.Marshal(map[string]string{
		"legacyRemovalHandle": handle, "requestId": requestID,
	})
	return h.post(RequestsPath, string(body), login.Cookie, h.origin.OriginHeader(), nil)
}

var _ = api.Group
