package writeexec

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/write"
)

// recoveryHarness runs the trusted-entry service behind its public handler over
// a real writeexec executor and a fake cluster, so the production executor's
// response conversion and same-dispatch recovery path are exercised end to end
// (KOSD-C-138).
type recoveryHarness struct {
	t       *testing.T
	ctx     context.Context
	clock   time.Time
	owner   identity.Login
	store   *legacyremoval.Store
	service *legacyremoval.Service
	public  *httptest.Server
	client  *dynamicfake.FakeDynamicClient
	proxy   *executorProxy
	target  testEntry

	mu              sync.Mutex
	swallowTarget   bool
	targetDeleteRan int
}

type testEntry struct {
	namespace, name, uid, resourceVersion, cleanupState string
}

// executorProxy wraps the real writeexec server, recording each verb and
// allowing a test to replace or short-circuit one answer.
type executorProxy struct {
	server *Server

	mu      sync.Mutex
	verbs   []Verb
	handled []Verb
	short   map[Verb]func(http.ResponseWriter, *http.Request)
	after   map[Verb]func() (int, []byte)
}

func newExecutorProxy(t *testing.T, server *Server) *executorProxy {
	t.Helper()
	return &executorProxy{
		server: server,
		short:  map[Verb]func(http.ResponseWriter, *http.Request){},
		after:  map[Verb]func() (int, []byte){},
	}
}

func (p *executorProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != Path || r.Method != http.MethodPost {
		p.server.ServeHTTP(w, r)
		return
	}
	raw, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(raw))
	var decoded struct {
		Verb Verb `json:"verb"`
	}
	_ = json.Unmarshal(raw, &decoded)
	p.mu.Lock()
	p.verbs = append(p.verbs, decoded.Verb)
	short := p.short[decoded.Verb]
	after := p.after[decoded.Verb]
	p.mu.Unlock()
	if short != nil {
		short(w, r)
		return
	}
	p.mu.Lock()
	p.handled = append(p.handled, decoded.Verb)
	p.mu.Unlock()
	recorder := httptest.NewRecorder()
	p.server.ServeHTTP(recorder, r)
	if after != nil {
		status, payload := after()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(payload)
		return
	}
	for key, values := range recorder.Header() {
		w.Header()[key] = values
	}
	w.WriteHeader(recorder.Code)
	_, _ = w.Write(recorder.Body.Bytes())
}

func (p *executorProxy) count(verb Verb) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for _, recorded := range p.verbs {
		if recorded == verb {
			total++
		}
	}
	return total
}

func (p *executorProxy) serverCount(verb Verb) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for _, recorded := range p.handled {
		if recorded == verb {
			total++
		}
	}
	return total
}

func (p *executorProxy) replaceAfter(verb Verb, status int, code string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.after[verb] = func() (int, []byte) {
		return status, []byte(`{"error":{"code":"` + code + `","message":"replaced answer"}}`)
	}
}

// replaceAfterRaw replaces one answer with an arbitrary body, including an
// unreadable or empty one, while the real executor still records its result.
func (p *executorProxy) replaceAfterRaw(verb Verb, status int, payload []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	copied := append([]byte(nil), payload...)
	p.after[verb] = func() (int, []byte) {
		return status, copied
	}
}

// swapServer replaces the executor instance behind the proxy, as a process
// restart does while the durable outcome store stays on disk.
func (p *executorProxy) swapServer(replacement *Server) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.server = replacement
}

func (p *executorProxy) answerWithoutCallingServer(verb Verb, status int, code string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.short[verb] = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":{"code":"` + code + `","message":"short answer"}}`))
	}
}

func (p *executorProxy) passThrough(verb Verb) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.short, verb)
	delete(p.after, verb)
}

// recoveryCatalog reads DesktopEntry objects from the fake cluster and answers
// the authorization and ownership seams.
type recoveryCatalog struct {
	client    *dynamicfake.FakeDynamicClient
	entry     testEntry
	accountID string
}

func (c *recoveryCatalog) Installation(context.Context) (legacyremoval.Installation, error) {
	return legacyremoval.Installation{
		UID:                      "component-uid-1",
		Declaration:              "sha256:abc",
		Extension:                "kos-dashboard",
		ApprovedDeleteNamespaces: []string{"kos-system"},
		ReadableNamespaces:       []string{"kos-system"},
	}, nil
}

func (c *recoveryCatalog) ListDesktopEntries(ctx context.Context, namespaces []string) ([]legacyremoval.DesktopEntry, error) {
	if !containsNamespace(namespaces, c.entry.namespace) {
		return nil, nil
	}
	entry, found, err := readDesktopEntry(ctx, c.client, c.entry.namespace, c.entry.name)
	if err != nil || !found {
		return nil, err
	}
	return []legacyremoval.DesktopEntry{entry}, nil
}

func (c *recoveryCatalog) ReadDesktopEntry(ctx context.Context, namespace, name string) (legacyremoval.DesktopEntry, bool, error) {
	return readDesktopEntry(ctx, c.client, namespace, name)
}

func (c *recoveryCatalog) FindApplication(context.Context, legacyremoval.SessionIdentity, string) (legacyremoval.Application, bool, error) {
	return legacyremoval.Application{}, false, nil
}

func (c *recoveryCatalog) OwnershipEvidence(context.Context, string) ([]legacyremoval.OwnershipEvidence, error) {
	return []legacyremoval.OwnershipEvidence{{
		Actor: "owner", ActorAccountID: c.accountID, ObjectUID: c.entry.uid,
		Group: legacyremoval.DesktopEntryGroup, Resource: legacyremoval.DesktopEntryResource,
		Namespace: c.entry.namespace, Name: c.entry.name,
		Verb: legacyremoval.DesktopEntryOwnerRecorded, Result: legacyremoval.AcceptedResult,
	}}, nil
}

func (c *recoveryCatalog) EntryWrite(context.Context, legacyremoval.SessionIdentity) (bool, error) {
	return true, nil
}

func (c *recoveryCatalog) Role(context.Context, legacyremoval.SessionIdentity) (write.Role, error) {
	return write.RoleOwner, nil
}

// recoveryGate always reports one passed round whose Open callback opens the
// fence (KOSD-C-128).
type recoveryGate struct{}

func (recoveryGate) Evaluate(context.Context, string) (legacyremoval.GateVerdict, error) {
	return legacyremoval.GateVerdict{
		State: legacyremoval.GatePassed, Epoch: 1,
		Open:    func(context.Context) error { return nil },
		Release: func() {},
	}, nil
}

// recoverySessions returns the live owner session without re-reading a cookie.
type recoverySessions struct {
	session identity.Session
}

func (s recoverySessions) AuthenticateCookie(context.Context, string) (identity.Session, error) {
	return s.session, nil
}

func newRecoveryHarness(t *testing.T, entry testEntry) *recoveryHarness {
	t.Helper()
	ctx := context.Background()
	clock := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	store, err := identity.Open(ctx, identity.OpenOptions{
		Path: filepath.Join(t.TempDir(), "kos.db"), Now: func() time.Time { return clock },
	})
	if err != nil {
		t.Fatalf("open identity store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	accounts := identity.New(store, identity.Config{
		Now: func() time.Time { return clock }, ConsoleSessions: true,
		Log: slog.New(slog.DiscardHandler),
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
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{entryGVR: "DesktopEntryList"},
		newTestEntryObject(entry))
	client.PrependReactor("create", testResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		object, ok := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		if object.GetUID() == "" {
			object.SetUID(types.UID("uid-" + object.GetName()))
		}
		if object.GetResourceVersion() == "" {
			object.SetResourceVersion("1")
		}
		return false, nil, nil
	})
	writeServer, _ := testServer(t, desktopComponent())
	writeServer.Dynamic = client
	stored := ownerSession()
	stored.AccountID = owner.Session.AccountID
	writeServer.Sessions = testSessions{stored: stored}
	writeServer.Components = testComponents{component: desktopComponent()}.Components
	writeServer.Caller = testVerifier{username: testCallerName}
	writeServer.CallerAccount = testCallerName
	writeServer.Namespaces = []string{"kos-system"}
	writeServer.Now = func() time.Time { return clock }
	proxy := newExecutorProxy(t, writeServer)
	executorServer := httptest.NewServer(proxy)
	t.Cleanup(executorServer.Close)

	catalog := &recoveryCatalog{client: client, entry: entry, accountID: owner.Session.AccountID}
	lstore := legacyremoval.NewStore(store.DB(), func() time.Time { return clock })
	fence, err := lstore.BeginFenceRound(ctx, "component-uid-1", "kos-system")
	if err != nil {
		t.Fatalf("seed fence: %v", err)
	}
	drained, err := lstore.MarkDrained(ctx, "component-uid-1", "kos-system", fence.Epoch)
	if err != nil || !drained {
		t.Fatalf("seed drained fence = %v, %v", drained, err)
	}
	origin, err := legacyremoval.ParseConsoleOrigin("https://console.example:8443")
	if err != nil {
		t.Fatalf("parse origin: %v", err)
	}
	service := legacyremoval.NewService(legacyremoval.Config{
		Store: lstore, Sessions: recoverySessions{session: owner.Session}, Catalog: catalog,
		Gate: recoveryGate{}, Origin: origin, Now: func() time.Time { return clock },
		Executor: &LegacyExecutor{
			URL: executorServer.URL, CallerToken: "caller-token", HTTP: executorServer.Client(),
		},
		Log:      slog.New(slog.DiscardHandler),
		Dispatch: func(context.Context, string, string) {},
	})
	public := httptest.NewServer(legacyremoval.NewHandler(service))
	t.Cleanup(public.Close)
	return &recoveryHarness{
		t: t, ctx: ctx, clock: clock, owner: owner, store: lstore, service: service,
		public: public, client: client, proxy: proxy, target: entry,
	}
}

func containsNamespace(namespaces []string, target string) bool {
	for _, namespace := range namespaces {
		if namespace == target {
			return true
		}
	}
	return false
}

func readDesktopEntry(ctx context.Context, client *dynamicfake.FakeDynamicClient, namespace, name string) (legacyremoval.DesktopEntry, bool, error) {
	object, err := client.Resource(entryGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return legacyremoval.DesktopEntry{}, false, nil
	}
	if err != nil {
		return legacyremoval.DesktopEntry{}, false, err
	}
	spec, _ := object.Object["spec"].(map[string]any)
	status, _ := object.Object["status"].(map[string]any)
	entry := legacyremoval.DesktopEntry{
		Namespace:       object.GetNamespace(),
		Name:            object.GetName(),
		UID:             string(object.GetUID()),
		ResourceVersion: object.GetResourceVersion(),
		Labels:          copyStringMap(object.GetLabels()),
		Annotations:     copyStringMap(object.GetAnnotations()),
		Spec:            spec,
		Status:          status,
		Exists:          true,
	}
	if owner, ok := spec["owner"].(string); ok {
		entry.Owner = owner
	}
	if state, ok := status["cleanupState"].(string); ok {
		entry.CleanupState = state
	}
	return entry, true, nil
}

func copyStringMap(source map[string]string) map[string]string {
	copied := make(map[string]string, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}

func newTestEntryObject(entry testEntry) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": testGroup + "/" + testVersion,
		"kind":       testKind,
		"metadata": map[string]any{
			"name": entry.name, "namespace": entry.namespace,
			"uid": entry.uid, "resourceVersion": entry.resourceVersion,
		},
		"spec":   map[string]any{"owner": "owner"},
		"status": map[string]any{"cleanupState": entry.cleanupState},
	}}
}

func (h *recoveryHarness) seedHandle(secret string) string {
	h.t.Helper()
	credential := legacyremoval.Credential{
		ID: "handle-1", SecretHash: sha256Hex(secret), Kind: legacyremoval.CredentialKindHandle,
		Binding: legacyremoval.Binding{
			InstallationUID: "component-uid-1", Declaration: "sha256:abc",
			SessionHash: h.owner.Session.TokenHash(), Username: "owner", AccountID: h.owner.Session.AccountID,
			Operation: legacyremoval.OperationDelete, Namespace: h.target.namespace,
			Resource: legacyremoval.DesktopEntryResource, Name: h.target.name,
			TargetUID: h.target.uid, TargetResourceVersion: h.target.resourceVersion,
		},
		IssuedAt: h.clock, ExpiresAt: h.clock.Add(legacyremoval.CredentialTTL),
	}
	if err := h.store.InsertCredential(h.ctx, credential); err != nil {
		h.t.Fatalf("seed handle: %v", err)
	}
	return secret
}

func sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

type httpAnswer struct {
	status int
	header http.Header
	body   map[string]any
}

func (h *recoveryHarness) submit(handle, requestID string) httpAnswer {
	h.t.Helper()
	body, _ := json.Marshal(map[string]string{"legacyRemovalHandle": handle, "requestId": requestID})
	return h.jsonRequest(http.MethodPost, legacyremoval.RequestsPath, string(body))
}

func (h *recoveryHarness) result(requestID string) httpAnswer {
	h.t.Helper()
	return h.jsonRequest(http.MethodGet, legacyremoval.RequestPrefix+requestID, "")
}

func (h *recoveryHarness) jsonRequest(method, path, body string) httpAnswer {
	h.t.Helper()
	var reader io.Reader
	if body != "" {
		reader = bytes.NewBufferString(body)
	}
	request, err := http.NewRequest(method, h.public.URL+path, reader)
	if err != nil {
		h.t.Fatalf("build request: %v", err)
	}
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Origin", "https://console.example:8443")
	}
	request.Header.Set("Cookie", identity.ConsoleSessionCookieName+"=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	raw, _ := io.ReadAll(response.Body)
	answer := httpAnswer{status: response.StatusCode, header: response.Header}
	if len(bytes.TrimSpace(raw)) > 0 {
		_ = json.Unmarshal(raw, &answer.body)
	}
	return answer
}

func (h *recoveryHarness) expectAccepted(handle, requestID string) legacyremoval.Accepted {
	h.t.Helper()
	answer := h.submit(handle, requestID)
	if answer.status != http.StatusAccepted || answer.body["state"] != legacyremoval.StateAccepted {
		h.t.Fatalf("submit %s = %d %v, want 202 accepted", requestID, answer.status, answer.body)
	}
	accepted, err := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), requestID)
	if err != nil {
		h.t.Fatalf("read accepted %s: %v", requestID, err)
	}
	return accepted
}

func (h *recoveryHarness) expectResultState(requestID, state string) {
	h.t.Helper()
	answer := h.result(requestID)
	if answer.status != http.StatusOK || answer.body["state"] != state {
		h.t.Fatalf("GET %s = %d %v, want 200 %s", requestID, answer.status, answer.body, state)
	}
}

func (h *recoveryHarness) removeTarget() {
	h.t.Helper()
	if object, err := h.client.Resource(entryGVR).Namespace(h.target.namespace).Get(
		h.ctx, h.target.name, metav1.GetOptions{}); err == nil {
		_ = h.client.Resource(entryGVR).Namespace(h.target.namespace).Delete(
			h.ctx, object.GetName(), metav1.DeleteOptions{})
	}
}

// leaveTargetOnDeleteAnswer makes the executor's first delete report success
// while the target object remains readable, as when Storage is still deleting
// it (KOSD-C-138).
func (h *recoveryHarness) leaveTargetOnDeleteAnswer() {
	h.t.Helper()
	h.mu.Lock()
	h.swallowTarget = true
	h.mu.Unlock()
	h.client.PrependReactor("delete", testResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		deleteAction, ok := action.(k8stesting.DeleteAction)
		if !ok || deleteAction.GetName() != h.target.name {
			return false, nil, nil
		}
		h.mu.Lock()
		swallow := h.swallowTarget
		if swallow {
			h.swallowTarget = false
			h.targetDeleteRan++
		}
		h.mu.Unlock()
		if !swallow {
			return false, nil, nil
		}
		return true, nil, nil
	})
}

func TestLegacyExecutor__PlaceholderCreateAnswersDistinguishOutcomeUnknown(t *testing.T) {
	var status int
	var code string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": "refused"}})
	}))
	defer server.Close()
	executor := &LegacyExecutor{URL: server.URL, CallerToken: "caller-token", HTTP: server.Client()}
	bind := legacyremoval.ExecutionBinding{
		Session: legacyremoval.SessionIdentity{
			Username: "owner", AccountID: "account-1", Role: "Owner", Hash: "session-hash-1",
		},
		InstallationUID: "component-uid-1", Extension: "kos-dashboard", Declaration: "sha256:abc",
	}
	status, code = http.StatusServiceUnavailable, codeOutcomeUnknown
	if _, err := executor.CreatePlaceholder(context.Background(), bind, "kos-system",
		legacyremoval.PlaceholderPrefix+"00000000-0000-4000-8000-000000000001"); !errors.Is(err, legacyremoval.ErrPlaceholderOutcomeUnknown) {
		t.Fatalf("503 outcome_unknown = %v, want ErrPlaceholderOutcomeUnknown", err)
	}
	status, code = http.StatusServiceUnavailable, codeUnavailable
	if _, err := executor.CreatePlaceholder(context.Background(), bind, "kos-system",
		legacyremoval.PlaceholderPrefix+"00000000-0000-4000-8000-000000000001"); !errors.Is(err, legacyremoval.ErrExecutorUnavailable) {
		t.Fatalf("503 unavailable = %v, want ErrExecutorUnavailable", err)
	}
	status, code = http.StatusUnprocessableEntity, "invalid_request"
	if _, err := executor.CreatePlaceholder(context.Background(), bind, "kos-system",
		legacyremoval.PlaceholderPrefix+"00000000-0000-4000-8000-000000000001"); !errors.Is(err, legacyremoval.ErrExecutorUnavailable) {
		t.Fatalf("422 invalid_request = %v, want ErrExecutorUnavailable", err)
	}
}

func TestLegacyAcceptance__PlaceholderOutcomeUnknownKeepsReservationAndRetryReusesIt(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-one", uid: "target-uid",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	h.proxy.replaceAfter(VerbPlaceholderCreate, http.StatusServiceUnavailable, codeOutcomeUnknown)
	handle := h.seedHandle("handle-secret")

	answer := h.submit(handle, "R1")
	if answer.status != http.StatusServiceUnavailable {
		t.Fatalf("outcome_unknown submit = %d %v, want 503", answer.status, answer.body)
	}
	errorBody, _ := answer.body["error"].(map[string]any)
	if errorBody["code"] != legacyremoval.CodeAcceptanceUnknown ||
		errorBody["sideEffects"] != legacyremoval.SideEffectsUnknown {
		t.Fatalf("outcome_unknown error = %v, want %s with unknown side effects",
			errorBody, legacyremoval.CodeAcceptanceUnknown)
	}
	reservation, err := h.store.ReservationForRequest(h.ctx, h.owner.Session.TokenHash(), "R1")
	if err != nil || reservation.State != legacyremoval.ReservationCreating {
		t.Fatalf("reservation after outcome_unknown = %+v (err=%v), want retained in creating", reservation, err)
	}

	// The original request ID recovers the already-created placeholder and
	// accepts without creating a second one.
	accepted := h.expectAccepted(handle, "R1")
	if accepted.PlaceholderUID == "" {
		t.Fatal("accepted row lost the placeholder UID")
	}
	if calls := h.proxy.count(VerbPlaceholderCreate); calls != 1 {
		t.Fatalf("placeholder creates = %d, want 1", calls)
	}
}

func TestLegacyAcceptance__PlaceholderUnavailableReleasesReservationAndRetryCreatesFresh(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-two", uid: "target-uid-2",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	h.proxy.answerWithoutCallingServer(VerbPlaceholderCreate, http.StatusServiceUnavailable, codeUnavailable)
	handle := h.seedHandle("handle-secret")

	answer := h.submit(handle, "R2")
	if answer.status != http.StatusServiceUnavailable {
		t.Fatalf("unavailable submit = %d %v, want 503", answer.status, answer.body)
	}
	errorBody, _ := answer.body["error"].(map[string]any)
	if errorBody["code"] != legacyremoval.CodeExtensionWriteUnavail ||
		errorBody["sideEffects"] != legacyremoval.SideEffectsNone {
		t.Fatalf("unavailable error = %v, want %s with no side effects",
			errorBody, legacyremoval.CodeExtensionWriteUnavail)
	}
	if _, err := h.store.ReservationForRequest(h.ctx, h.owner.Session.TokenHash(), "R2"); err == nil {
		t.Fatal("unavailable placeholder create kept the reservation")
	}

	// The original request ID starts a fresh admission after the release.
	h.proxy.passThrough(VerbPlaceholderCreate)
	h.expectAccepted(handle, "R2")
	if calls := h.proxy.serverCount(VerbPlaceholderCreate); calls != 1 {
		t.Fatalf("executor placeholder creates after retry = %d, want 1", calls)
	}
}

// TestLegacyAcceptance__UnreadablePlaceholder503KeepsReservationAndRetryReusesIt
// covers the client-level conversion of a 503 whose body has no readable error
// code: the create already reached storage, so the reservation must stay for
// the original request ID to read back (KOSD-C-138).
func TestLegacyAcceptance__UnreadablePlaceholder503KeepsReservationAndRetryReusesIt(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-unreadable", uid: "target-uid-unreadable",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	h.proxy.replaceAfterRaw(VerbPlaceholderCreate, http.StatusServiceUnavailable, nil)
	handle := h.seedHandle("handle-unreadable")

	answer := h.submit(handle, "R6")
	if answer.status != http.StatusServiceUnavailable {
		t.Fatalf("empty 503 submit = %d %v, want 503", answer.status, answer.body)
	}
	errorBody, _ := answer.body["error"].(map[string]any)
	if errorBody["code"] != legacyremoval.CodeAcceptanceUnknown ||
		errorBody["sideEffects"] != legacyremoval.SideEffectsUnknown {
		t.Fatalf("empty 503 error = %v, want %s with unknown side effects",
			errorBody, legacyremoval.CodeAcceptanceUnknown)
	}
	reservation, err := h.store.ReservationForRequest(h.ctx, h.owner.Session.TokenHash(), "R6")
	if err != nil || reservation.State != legacyremoval.ReservationCreating {
		t.Fatalf("reservation after empty 503 = %+v (err=%v), want retained in creating", reservation, err)
	}

	// The original request ID reuses the placeholder the first create made.
	accepted := h.expectAccepted(handle, "R6")
	if accepted.PlaceholderUID == "" {
		t.Fatal("accepted row lost the placeholder UID")
	}
	if calls := h.proxy.count(VerbPlaceholderCreate); calls != 1 {
		t.Fatalf("placeholder creates = %d, want 1", calls)
	}
}

// TestLegacyRecovery__LostDeleteAnswerSurvivesExecutorReplacement covers the
// durable executor evidence: a replacement executor instance with the same
// outcome store still returns the original answer for the one recorded
// dispatch, and the terminal state advances only after the original UID is
// gone (KOSD-C-138).
func TestLegacyRecovery__LostDeleteAnswerSurvivesExecutorReplacement(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-replaced", uid: "target-uid-replaced",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	outcomePath := filepath.Join(t.TempDir(), "write-outcomes.json")
	outcomes, err := NewFileOutcomeStore(outcomePath)
	if err != nil {
		t.Fatalf("open outcome store: %v", err)
	}
	h.proxy.mu.Lock()
	original := h.proxy.server
	original.Outcomes = outcomes
	h.proxy.mu.Unlock()

	// The delete is accepted by storage, but the target still reads as present
	// and the control-plane answer is lost.
	h.leaveTargetOnDeleteAnswer()
	h.proxy.replaceAfterRaw(VerbDelete, http.StatusServiceUnavailable,
		[]byte(`{"error":{"code":"outcome_unknown","message":"lost answer"}}`))
	handle := h.seedHandle("handle-replaced")
	h.expectAccepted(handle, "R7")
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R7")
	h.expectResultState("R7", legacyremoval.StateAccepted)

	// Replace the executor process with a fresh Server that loads the same
	// durable outcome file.
	reloaded, err := NewFileOutcomeStore(outcomePath)
	if err != nil {
		t.Fatalf("reload outcome store: %v", err)
	}
	replacement := &Server{
		Dynamic: original.Dynamic, Sessions: original.Sessions, Components: original.Components,
		Caller: original.Caller, CallerAccount: original.CallerAccount, Namespaces: original.Namespaces,
		Now: original.Now, Log: original.Log, Outcomes: reloaded,
	}
	h.proxy.swapServer(replacement)

	// The replacement recovers the original answer for the same dispatch.
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R7")
	h.expectResultState("R7", legacyremoval.StateAccepted)
	if calls := h.proxy.count(VerbDelete); calls != 1 {
		t.Fatalf("deletes = %d, want 1", calls)
	}
	if queries := h.proxy.count(VerbDeleteOutcome); queries != 1 {
		t.Fatalf("recovery queries = %d, want 1", queries)
	}
	row, _ := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R7")
	if row.DispatchOutcome != string(legacyremoval.DeleteSucceeded) {
		t.Fatalf("recovered dispatch outcome = %q, want %q", row.DispatchOutcome, legacyremoval.DeleteSucceeded)
	}

	// Only after the original UID disappears does the retained answer advance
	// to succeeded without a second delete.
	h.removeTarget()
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R7")
	h.expectResultState("R7", legacyremoval.StateSucceeded)
	if calls := h.proxy.count(VerbDelete); calls != 1 {
		t.Fatalf("deletes after terminal = %d, want 1", calls)
	}
}

// TestLegacyRecovery__OverlappingExecutorHandoffRecoversOriginalDelete covers
// KOSD-C-138: when the replacement executor is opened on the same outcome path
// before the original records its lost delete answer, the replacement still
// reads that answer back, does not resend the delete, and only advances to
// succeeded once the original target UID disappears. Recording another outcome
// afterwards does not overwrite the original answer.
func TestLegacyRecovery__OverlappingExecutorHandoffRecoversOriginalDelete(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-overlap", uid: "target-uid-overlap",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	outcomePath := filepath.Join(t.TempDir(), "write-outcomes.json")
	originalOutcomes, err := NewFileOutcomeStore(outcomePath)
	if err != nil {
		t.Fatalf("open original outcome store: %v", err)
	}
	overlappingOutcomes, err := NewFileOutcomeStore(outcomePath)
	if err != nil {
		t.Fatalf("open overlapping replacement outcome store: %v", err)
	}
	h.proxy.mu.Lock()
	original := h.proxy.server
	original.Outcomes = originalOutcomes
	h.proxy.mu.Unlock()

	h.leaveTargetOnDeleteAnswer()
	h.proxy.replaceAfterRaw(VerbDelete, http.StatusServiceUnavailable,
		[]byte(`{"error":{"code":"outcome_unknown","message":"lost answer"}}`))
	handle := h.seedHandle("handle-overlap")
	h.expectAccepted(handle, "R8")
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R8")
	h.expectResultState("R8", legacyremoval.StateAccepted)

	// The replacement was already open on the same path before the delete ran.
	replacement := &Server{
		Dynamic: original.Dynamic, Sessions: original.Sessions, Components: original.Components,
		Caller: original.Caller, CallerAccount: original.CallerAccount, Namespaces: original.Namespaces,
		Now: original.Now, Log: original.Log, Outcomes: overlappingOutcomes,
	}
	h.proxy.swapServer(replacement)

	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R8")
	h.expectResultState("R8", legacyremoval.StateAccepted)
	if calls := h.proxy.count(VerbDelete); calls != 1 {
		t.Fatalf("deletes after overlapping handoff = %d, want 1", calls)
	}
	if queries := h.proxy.count(VerbDeleteOutcome); queries != 1 {
		t.Fatalf("recovery queries after overlapping handoff = %d, want 1", queries)
	}
	row, _ := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R8")
	if row.DispatchOutcome != string(legacyremoval.DeleteSucceeded) {
		t.Fatalf("recovered dispatch outcome = %q, want %q", row.DispatchOutcome, legacyremoval.DeleteSucceeded)
	}

	// A later outcome recorded through the overlapping executor must merge with
	// the original delete answer instead of replacing the whole file.
	second := OutcomeRecord{
		Key: "later-write", Verb: VerbCreate, Outcome: "succeeded",
		Namespace: "kos-system", Name: "legacy-other", WriteID: "write-later",
	}
	if err := overlappingOutcomes.Record(h.ctx, second); err != nil {
		t.Fatalf("record later outcome through replacement: %v", err)
	}
	reloaded, err := NewFileOutcomeStore(outcomePath)
	if err != nil {
		t.Fatalf("reload outcome store: %v", err)
	}
	if retained, found, err := reloaded.Lookup(h.ctx, row.DispatchEvidence); err != nil || !found || retained.Outcome != string(legacyremoval.DeleteSucceeded) {
		t.Fatalf("reloaded original delete outcome = (%+v, %v, %v)", retained, found, err)
	}
	if retained, found, err := reloaded.Lookup(h.ctx, second.Key); err != nil || !found || retained != second {
		t.Fatalf("reloaded later outcome = (%+v, %v, %v), want %+v", retained, found, err, second)
	}

	h.removeTarget()
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R8")
	h.expectResultState("R8", legacyremoval.StateSucceeded)
	if calls := h.proxy.count(VerbDelete); calls != 1 {
		t.Fatalf("deletes after target disappeared = %d, want 1", calls)
	}
}

func TestLegacyRecovery__ConfirmedAnswerSurvivesDelayedDisappearance(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-three", uid: "target-uid-3",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	h.leaveTargetOnDeleteAnswer()
	handle := h.seedHandle("handle-secret")
	accepted := h.expectAccepted(handle, "R3")

	// The executor answered success, but the target is still readable: the
	// answer must be retained and the result stays accepted (KOSD-C-138).
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R3")
	h.expectResultState("R3", legacyremoval.StateAccepted)
	row, _ := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R3")
	if row.DispatchOutcome != string(legacyremoval.DeleteSucceeded) {
		t.Fatalf("retained dispatch outcome = %q, want %q", row.DispatchOutcome, legacyremoval.DeleteSucceeded)
	}
	placeholder, found, _ := readDesktopEntry(h.ctx, h.client, entry.namespace, accepted.PlaceholderName)
	if !found || placeholder.Annotations[legacyremoval.WriteSuccessAnnotation] != "" {
		t.Fatalf("placeholder after delayed readback = %+v", placeholder)
	}

	// The target disappears later. Re-applying the retained answer advances
	// the terminal without a second delete or a recovery query.
	h.removeTarget()
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R3")
	h.expectResultState("R3", legacyremoval.StateSucceeded)
	if h.proxy.count(VerbDelete) != 1 {
		t.Fatalf("deletes = %d, want 1", h.proxy.count(VerbDelete))
	}
	if h.proxy.count(VerbDeleteOutcome) != 0 {
		t.Fatalf("recovery queries = %d, want 0 with a retained answer", h.proxy.count(VerbDeleteOutcome))
	}
	row, _ = h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R3")
	if row.SuccessReclaimedAt == nil {
		t.Fatal("succeeded placeholder was not reclaimed")
	}
}

func TestLegacyRecovery__LostDeleteAnswerRecoveredFromExecutor(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-four", uid: "target-uid-4",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	// The delete lands in Storage, but the control plane's answer is lost.
	h.proxy.replaceAfter(VerbDelete, http.StatusServiceUnavailable, codeOutcomeUnknown)
	handle := h.seedHandle("handle-secret")
	h.expectAccepted(handle, "R4")

	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R4")
	h.expectResultState("R4", legacyremoval.StateAccepted)
	row, _ := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R4")
	if row.DispatchOutcome != "" {
		t.Fatalf("lost answer retained %q, want empty", row.DispatchOutcome)
	}

	// Recovery asks the production executor for the same dispatch's answer;
	// it never re-sends the delete.
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R4")
	h.expectResultState("R4", legacyremoval.StateSucceeded)
	if h.proxy.count(VerbDelete) != 1 {
		t.Fatalf("deletes = %d, want 1", h.proxy.count(VerbDelete))
	}
	if h.proxy.count(VerbDeleteOutcome) != 1 {
		t.Fatalf("recovery queries = %d, want 1", h.proxy.count(VerbDeleteOutcome))
	}
	row, _ = h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R4")
	if row.DispatchOutcome != string(legacyremoval.DeleteSucceeded) || row.SuccessReclaimedAt == nil {
		t.Fatalf("recovered row = %+v, want retained success and reclaimed placeholder", row)
	}
}

func TestLegacyRecovery__TargetDisappearanceAloneDoesNotConfirmSuccess(t *testing.T) {
	entry := testEntry{
		namespace: "kos-system", name: "legacy-five", uid: "target-uid-5",
		resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
	}
	h := newRecoveryHarness(t, entry)
	// The delete request never reaches the executor, so no dispatch answer was
	// recorded anywhere.
	h.proxy.answerWithoutCallingServer(VerbDelete, http.StatusServiceUnavailable, codeOutcomeUnknown)
	handle := h.seedHandle("handle-secret")
	accepted := h.expectAccepted(handle, "R5")

	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R5")
	h.expectResultState("R5", legacyremoval.StateAccepted)
	// The target nevertheless disappears outside the dispatch.
	h.removeTarget()
	h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R5")
	h.expectResultState("R5", legacyremoval.StateAccepted)
	if h.proxy.count(VerbDeleteOutcome) != 1 {
		t.Fatalf("recovery queries = %d, want 1", h.proxy.count(VerbDeleteOutcome))
	}
	placeholder, found, _ := readDesktopEntry(h.ctx, h.client, entry.namespace, accepted.PlaceholderName)
	if !found || placeholder.Annotations[legacyremoval.WriteSuccessAnnotation] != "" ||
		placeholder.Annotations[legacyremoval.WriteFailureAnnotation] != "" {
		t.Fatalf("placeholder after unproven disappearance = %+v", placeholder)
	}
}

// sealedWithoutEvidenceStore strips the persisted refusal evidence from a
// sealed row, modelling a legacy seal that carries no confirmed refusal.
type sealedWithoutEvidenceStore struct{ OutcomeStore }

func (s sealedWithoutEvidenceStore) Seal(ctx context.Context, key, binding, operationBinding string, refusal OutcomeRefusal) (SealResult, error) {
	sealer, ok := s.OutcomeStore.(OutcomeSealer)
	if !ok {
		return SealResult{}, errors.New("writeexec: outcome store cannot seal")
	}
	result, err := sealer.Seal(ctx, key, binding, operationBinding, refusal)
	if err != nil || !result.Sealed {
		return result, err
	}
	record := result.Record
	record.RefusalStatus, record.RefusalCode, record.RefusalMessage = 0, "", ""
	if err := s.OutcomeStore.Record(ctx, record); err != nil {
		return SealResult{}, err
	}
	result.Record = record
	return result, nil
}

func disableRecoveryExecutorSessions(h *recoveryHarness) {
	h.proxy.mu.Lock()
	defer h.proxy.mu.Unlock()
	sessions, ok := h.proxy.server.Sessions.(testSessions)
	if !ok {
		h.t.Fatal("executor sessions are not the test store")
	}
	disabled := sessions.stored
	disabled.Disabled = true
	h.proxy.server.Sessions = testSessions{stored: disabled}
}

// failRecoveryExecutorSessions makes the executor's own session read fail, so
// verifySession refuses with 503 unavailable and the registered stage is
// sealed with that non-terminal refusal (server.go:596).
func failRecoveryExecutorSessions(h *recoveryHarness) {
	h.proxy.mu.Lock()
	defer h.proxy.mu.Unlock()
	h.proxy.server.Sessions = testSessions{err: errors.New("the session database is unreachable")}
}

func expectPublicAccepted(t *testing.T, h *recoveryHarness, requestID string) {
	t.Helper()
	answer := h.result(requestID)
	if answer.status != http.StatusOK || answer.body["state"] != legacyremoval.StateAccepted {
		t.Fatalf("public GET %s = %d %v, want 200 %s", requestID, answer.status, answer.body, legacyremoval.StateAccepted)
	}
}

func assertNoTerminalAnnotation(t *testing.T, h *recoveryHarness, accepted legacyremoval.Accepted) {
	t.Helper()
	placeholder, found, err := readDesktopEntry(h.ctx, h.client, h.target.namespace, accepted.PlaceholderName)
	if err != nil || !found {
		t.Fatalf("read placeholder = %v, %v", found, err)
	}
	if placeholder.Annotations[legacyremoval.WriteFailureAnnotation] != "" ||
		placeholder.Annotations[legacyremoval.WriteSuccessAnnotation] != "" {
		t.Fatalf("placeholder after unconfirmed removal = %+v", placeholder)
	}
}

func assertSealedSessionUnavailable(t *testing.T, h *recoveryHarness, requestID string) {
	t.Helper()
	row, err := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), requestID)
	if err != nil || row.DispatchEvidence == "" {
		t.Fatalf("accepted row %s = %+v (%v), want dispatch evidence", requestID, row, err)
	}
	record, found, err := h.proxy.server.outcomeStore().Lookup(h.ctx, row.DispatchEvidence)
	if err != nil || !found {
		t.Fatalf("sealed record for %s = %v, %v", requestID, found, err)
	}
	if record.State != OutcomeStateSealed || record.RefusalStatus != http.StatusServiceUnavailable ||
		record.RefusalCode != codeUnavailable {
		t.Fatalf("sealed record for %s = %+v, want 503 unavailable", requestID, record)
	}
}

func countDeleteActions(client *dynamicfake.FakeDynamicClient) int {
	total := 0
	for _, action := range client.Actions() {
		if action.GetVerb() == "delete" {
			total++
		}
	}
	return total
}

func expectPublicFailedCode(t *testing.T, h *recoveryHarness, requestID, code string) {
	t.Helper()
	answer := h.result(requestID)
	if answer.status != http.StatusOK || answer.body["state"] != legacyremoval.StateFailed {
		t.Fatalf("public GET %s = %d %v, want 200 %s", requestID, answer.status, answer.body, legacyremoval.StateFailed)
	}
	errorBody, _ := answer.body["error"].(map[string]any)
	if errorBody["code"] != code {
		t.Fatalf("public GET %s error code = %v (%v), want %s", requestID, errorBody["code"], answer.body, code)
	}
}

func assertTargetUnchanged(t *testing.T, h *recoveryHarness, entry testEntry) {
	t.Helper()
	object, err := h.client.Resource(entryGVR).Namespace(entry.namespace).Get(h.ctx, entry.name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read original target: %v", err)
	}
	if string(object.GetUID()) != entry.uid || object.GetResourceVersion() != entry.resourceVersion {
		t.Fatalf("original target changed to %q/%q, want %q/%q",
			object.GetUID(), object.GetResourceVersion(), entry.uid, entry.resourceVersion)
	}
}

// TestLegacyRecovery__SealedDeleteRefusalKeepsForbiddenCode covers KOSD-C-138:
// a sealed legacy delete replays the original persisted refusal. Normal
// delivery and recovery after a lost answer both project the same public
// failed/legacy_removal_forbidden result with zero storage deletes, and a
// sealed row without evidence keeps the request accepted.
func TestLegacyRecovery__SealedDeleteRefusalKeepsForbiddenCode(t *testing.T) {
	t.Run("delivered refusal", func(t *testing.T) {
		entry := testEntry{
			namespace: "kos-system", name: "legacy-refused-delivered", uid: "target-uid-refused-delivered",
			resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
		}
		h := newRecoveryHarness(t, entry)
		deletesBefore := countDeleteActions(h.client)
		handle := h.seedHandle("handle-refused-delivered")
		h.expectAccepted(handle, "R1")
		disableRecoveryExecutorSessions(h)
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R1")
		expectPublicFailedCode(t, h, "R1", legacyremoval.CodeForbidden)
		assertTargetUnchanged(t, h, entry)
		if got := countDeleteActions(h.client); got != deletesBefore {
			t.Fatalf("storage delete calls = %d, want %d (no delete sent)", got, deletesBefore)
		}
	})

	t.Run("sealed before dispatch outcome", func(t *testing.T) {
		entry := testEntry{
			namespace: "kos-system", name: "legacy-refused-sealed", uid: "target-uid-refused-sealed",
			resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
		}
		h := newRecoveryHarness(t, entry)
		deletesBefore := countDeleteActions(h.client)
		h.proxy.replaceAfter(VerbDelete, http.StatusServiceUnavailable, codeOutcomeUnknown)
		handle := h.seedHandle("handle-refused-sealed")
		h.expectAccepted(handle, "R2")
		disableRecoveryExecutorSessions(h)
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R2")
		h.expectResultState("R2", legacyremoval.StateAccepted)
		row, err := h.store.AcceptedForRequest(h.ctx, h.owner.Session.TokenHash(), "R2")
		if err != nil || row.DispatchOutcome != "" || row.DispatchEvidence == "" {
			t.Fatalf("accepted row after lost answer = %+v (%v), want dispatch evidence without an outcome", row, err)
		}

		h.proxy.passThrough(VerbDelete)
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R2")
		expectPublicFailedCode(t, h, "R2", legacyremoval.CodeForbidden)
		assertTargetUnchanged(t, h, entry)
		if got := h.proxy.count(VerbDelete); got != 1 {
			t.Fatalf("delete requests = %d, want 1 (never resent)", got)
		}
		if got := countDeleteActions(h.client); got != deletesBefore {
			t.Fatalf("storage delete calls = %d, want %d (no delete sent)", got, deletesBefore)
		}
	})

	t.Run("sealed without refusal evidence stays accepted", func(t *testing.T) {
		entry := testEntry{
			namespace: "kos-system", name: "legacy-refused-missing", uid: "target-uid-refused-missing",
			resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
		}
		h := newRecoveryHarness(t, entry)
		h.proxy.mu.Lock()
		h.proxy.server.Outcomes = sealedWithoutEvidenceStore{OutcomeStore: newMemoryOutcomeStore(64)}
		h.proxy.mu.Unlock()
		deletesBefore := countDeleteActions(h.client)
		handle := h.seedHandle("handle-refused-missing")
		h.expectAccepted(handle, "R3")
		disableRecoveryExecutorSessions(h)
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R3")
		h.expectResultState("R3", legacyremoval.StateAccepted)
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R3")
		h.expectResultState("R3", legacyremoval.StateAccepted)
		if got := h.proxy.count(VerbDelete); got != 1 {
			t.Fatalf("delete requests = %d, want 1 (never resent)", got)
		}
		if got := h.proxy.count(VerbDeleteOutcome); got != 1 {
			t.Fatalf("recovery queries = %d, want 1", got)
		}
		assertTargetUnchanged(t, h, entry)
		if got := countDeleteActions(h.client); got != deletesBefore {
			t.Fatalf("storage delete calls = %d, want %d (no delete sent)", got, deletesBefore)
		}
	})
}

// TestLegacyRecovery__SealedSessionUnavailableKeepsAccepted covers KOSD-C-138:
// a sealed legacy delete whose persisted refusal is the non-terminal 503
// unavailable never settles the removal. Both a delivered refusal and a
// refusal whose answer was lost keep the same public GET accepted after the
// result check, with zero storage deletes and no resend.
func TestLegacyRecovery__SealedSessionUnavailableKeepsAccepted(t *testing.T) {
	t.Run("delivered refusal", func(t *testing.T) {
		entry := testEntry{
			namespace: "kos-system", name: "legacy-unavailable-delivered", uid: "target-uid-unavailable-delivered",
			resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
		}
		h := newRecoveryHarness(t, entry)
		deletesBefore := countDeleteActions(h.client)
		handle := h.seedHandle("handle-unavailable-delivered")
		accepted := h.expectAccepted(handle, "R1")
		failRecoveryExecutorSessions(h)

		// The real first session read fails with 503 and seals the stage.
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R1")
		expectPublicAccepted(t, h, "R1")
		assertSealedSessionUnavailable(t, h, "R1")

		// The result check re-reads the sealed ledger; the same dispatch must
		// stay accepted instead of settling as unavailable.
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R1")
		expectPublicAccepted(t, h, "R1")
		assertTargetUnchanged(t, h, entry)
		assertNoTerminalAnnotation(t, h, accepted)
		if got := h.proxy.count(VerbDelete); got != 1 {
			t.Fatalf("delete requests = %d, want 1 (never resent)", got)
		}
		if got := h.proxy.count(VerbDeleteOutcome); got != 1 {
			t.Fatalf("recovery queries = %d, want 1", got)
		}
		if got := countDeleteActions(h.client); got != deletesBefore {
			t.Fatalf("storage delete calls = %d, want %d (no delete sent)", got, deletesBefore)
		}
	})

	t.Run("sealed before dispatch outcome", func(t *testing.T) {
		entry := testEntry{
			namespace: "kos-system", name: "legacy-unavailable-lost", uid: "target-uid-unavailable-lost",
			resourceVersion: "7", cleanupState: legacyremoval.CleanupStateLegacyUnverifiable,
		}
		h := newRecoveryHarness(t, entry)
		deletesBefore := countDeleteActions(h.client)
		handle := h.seedHandle("handle-unavailable-lost")
		accepted := h.expectAccepted(handle, "R2")
		failRecoveryExecutorSessions(h)
		// The executor seals the real 503, but the control plane loses the
		// answer and retains no dispatch outcome.
		h.proxy.replaceAfter(VerbDelete, http.StatusServiceUnavailable, codeOutcomeUnknown)

		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R2")
		h.expectResultState("R2", legacyremoval.StateAccepted)
		assertSealedSessionUnavailable(t, h, "R2")

		h.proxy.passThrough(VerbDelete)
		h.service.ExecuteAccepted(h.ctx, h.owner.Session.TokenHash(), "R2")
		expectPublicAccepted(t, h, "R2")
		assertTargetUnchanged(t, h, entry)
		assertNoTerminalAnnotation(t, h, accepted)
		if got := h.proxy.count(VerbDelete); got != 1 {
			t.Fatalf("delete requests = %d, want 1 (never resent)", got)
		}
		if got := h.proxy.count(VerbDeleteOutcome); got != 1 {
			t.Fatalf("recovery queries = %d, want 1", got)
		}
		if got := countDeleteActions(h.client); got != deletesBefore {
			t.Fatalf("storage delete calls = %d, want %d (no delete sent)", got, deletesBefore)
		}
	})
}
