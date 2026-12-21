package kernel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	apiv1beta1 "github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/pkg/writeexec"
)

const (
	applyDesktopGroup    = "desktop.kos.tsic.top"
	applyDesktopVersion  = "v1"
	applyDesktopKind     = "DesktopEntry"
	applyDesktopResource = "desktopentries"
	applyInstallUID      = "uid-1"
	applyNamespace       = "kos-system"
	applyCaller          = "system:serviceaccount:kos-system:kos-control-plane"
	applyCallerToken     = "caller-token"
	applySessionToken    = "session-token"
)

var applyEntryGVR = schema.GroupVersionResource{
	Group: applyDesktopGroup, Version: applyDesktopVersion, Resource: applyDesktopResource,
}

type applyKinds map[schema.GroupKind]controlplane.ExtensionObjectClass

func (k applyKinds) ObjectClass(group, kind string) (controlplane.ExtensionObjectClass, bool) {
	class, ok := k[schema.GroupKind{Group: group, Kind: kind}]
	return class, ok
}

type applyInstalls struct{}

func (applyInstalls) InstallOf(group, kind string) (controlplane.ExtensionInstall, bool) {
	if group != applyDesktopGroup || kind != applyDesktopKind {
		return controlplane.ExtensionInstall{}, false
	}
	return controlplane.ExtensionInstall{
		Identifier: "kos-dashboard", Component: "kos-dashboard",
		UID: applyInstallUID, Declaration: "sha256:abc",
	}, true
}

type applyAuthorizer struct{}

func (applyAuthorizer) Decide(context.Context, controlplane.Request) (controlplane.Grant, error) {
	return controlplane.Grant{
		Actor: "owner", AccountID: "account-1", Owner: "owner", Extension: "kos-dashboard",
		Role: string(write.RoleOwner), SessionHash: applySessionHash(),
	}, nil
}

func applySessionHash() string {
	sum := sha256.Sum256([]byte(applySessionToken))
	return hex.EncodeToString(sum[:])
}

type applySessionContextKey struct{}

type applySessions struct{}

func (applySessions) Session(context.Context, string) (identity.StoredSession, error) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	return identity.StoredSession{
		Username:          "owner",
		Role:              write.RoleOwner,
		AccountID:         "account-1",
		IdleExpiresAt:     now.Add(24 * time.Hour),
		AbsoluteExpiresAt: now.Add(48 * time.Hour),
	}, nil
}

func applyDesktopComponent() extension.InstalledComponent {
	return extension.InstalledComponent{
		Name:   "kos-dashboard",
		UID:    applyInstallUID,
		Phase:  extension.PhaseReady,
		Digest: "sha256:abc",
		Loaded: extension.Loaded{
			Identifier: "kos-dashboard",
			Contributions: extension.Contributions{ObjectClasses: []extension.ObjectClass{{
				Group: applyDesktopGroup, Kind: applyDesktopKind, Resource: applyDesktopResource,
				Versions: []string{applyDesktopVersion}, Namespaced: true,
			}}},
			Permissions: []extension.Permission{{
				Contribution:  applyDesktopKind,
				ObjectWriters: extension.RoleSet{write.RoleOwner},
			}},
		},
	}
}

type applyCatalog struct {
	install legacyremoval.Installation
}

func (c applyCatalog) Installation(context.Context) (legacyremoval.Installation, error) {
	return c.install, nil
}

func (applyCatalog) ListDesktopEntries(context.Context, []string) ([]legacyremoval.DesktopEntry, error) {
	return nil, nil
}

func (applyCatalog) ReadDesktopEntry(context.Context, string, string) (legacyremoval.DesktopEntry, bool, error) {
	return legacyremoval.DesktopEntry{}, false, nil
}

func (applyCatalog) FindApplication(context.Context, legacyremoval.SessionIdentity, string) (legacyremoval.Application, bool, error) {
	return legacyremoval.Application{}, false, nil
}

func (applyCatalog) OwnershipEvidence(context.Context, string) ([]legacyremoval.OwnershipEvidence, error) {
	return nil, nil
}

func (applyCatalog) EntryWrite(context.Context, legacyremoval.SessionIdentity) (bool, error) {
	return true, nil
}

func (applyCatalog) Role(context.Context, legacyremoval.SessionIdentity) (write.Role, error) {
	return write.RoleOwner, nil
}

type applyInventory struct {
	mu      sync.Mutex
	queries []legacyremoval.InventoryQuery
	onQuery func()
}

func (i *applyInventory) Query(_ context.Context, query legacyremoval.InventoryQuery) (legacyremoval.InventoryResponse, error) {
	i.mu.Lock()
	i.queries = append(i.queries, query)
	onQuery := i.onQuery
	i.mu.Unlock()
	if onQuery != nil {
		onQuery()
	}
	snapshot := "100"
	return legacyremoval.InventoryResponse{
		RequestID: query.RequestID, InstallationUID: query.InstallationUID,
		Namespace: query.Namespace, FenceEpoch: query.WriteFence.Epoch,
		GateState: legacyremoval.GatePassed, InventoryRevision: "revision-1",
		SnapshotResourceVersion: &snapshot,
	}, nil
}

func (i *applyInventory) count() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.queries)
}

type applyOutcomeRequest struct {
	WriteID     string
	OutcomeVerb string
}

type applyExecutorProxy struct {
	mu   sync.Mutex
	next http.Handler

	verbs              []writeexec.Verb
	writeIDs           []string
	outcomeRequests    []applyOutcomeRequest
	serverUpdateCount  int
	failureCount       int
	blockUpdate        bool
	blockFirstUpdate   bool
	firstUpdateSeen    atomic.Bool
	updateEntered      chan struct{}
	updateRelease      chan struct{}
	updateEnterOnce    sync.Once
	updateReleaseOnce  sync.Once
	dropUpdateResponse bool
	shortUpdate        bool
	dropCreateResponse bool
	dropCreateOnce     atomic.Bool
	createCount        int
	// blockCreateAfter holds the create answer after the executor committed
	// the object, so tests can observe the window between storage commit and
	// the control plane receiving the confirmed UID.
	blockCreateAfter       bool
	createAfterEntered     chan struct{}
	createAfterRelease     chan struct{}
	createAfterEnterOnce   sync.Once
	createAfterReleaseOnce sync.Once
	afterCreate            func()
	// blockDelete pauses a delete before it reaches the executor so tests can
	// observe the prepare-cleanup window while the call is still pending.
	blockDelete       bool
	deleteEntered     chan struct{}
	deleteRelease     chan struct{}
	deleteEnterOnce   sync.Once
	deleteReleaseOnce sync.Once
	// dropDeleteResponse keeps the executor's committed delete answer but
	// reports an unknown result to the control plane once.
	dropDeleteResponse bool
	dropDeleteOnce     atomic.Bool
	deleteCount        int
	deleteVersions     []string
}

func (p *applyExecutorProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(raw))
	var decoded struct {
		Verb            writeexec.Verb `json:"verb"`
		WriteID         string         `json:"writeID"`
		OutcomeVerb     string         `json:"outcomeVerb"`
		ResourceVersion string         `json:"resourceVersion"`
	}
	_ = json.Unmarshal(raw, &decoded)
	isUpdate := decoded.Verb == writeexec.VerbUpdate
	isDelete := decoded.Verb == writeexec.VerbDelete
	p.mu.Lock()
	p.verbs = append(p.verbs, decoded.Verb)
	p.writeIDs = append(p.writeIDs, decoded.WriteID)
	if decoded.Verb == writeexec.VerbWriteOutcome {
		p.outcomeRequests = append(p.outcomeRequests, applyOutcomeRequest{
			WriteID: decoded.WriteID, OutcomeVerb: decoded.OutcomeVerb,
		})
	}
	if isDelete {
		p.deleteVersions = append(p.deleteVersions, decoded.ResourceVersion)
	}
	block := p.blockUpdate
	blockFirst := isUpdate && p.blockFirstUpdate && p.firstUpdateSeen.CompareAndSwap(false, true)
	short := p.shortUpdate
	release := p.updateRelease
	dropCreate := isCreateVerb(decoded.Verb) && p.dropCreateResponse
	blockDelete := isDelete && p.blockDelete
	deleteEntered := p.deleteEntered
	deleteRelease := p.deleteRelease
	p.mu.Unlock()

	if isUpdate && (block || blockFirst) {
		p.updateEnterOnce.Do(func() { close(p.updateEntered) })
		<-release
	}
	if blockDelete && deleteEntered != nil && deleteRelease != nil {
		p.deleteEnterOnce.Do(func() { close(deleteEntered) })
		<-deleteRelease
	}
	if isUpdate && short {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"outcome_unknown","message":"lost answer"}}`))
		return
	}
	recorder := httptest.NewRecorder()
	p.next.ServeHTTP(recorder, r)
	if isUpdate {
		p.mu.Lock()
		p.serverUpdateCount++
		p.mu.Unlock()
	}
	if isCreateVerb(decoded.Verb) {
		p.mu.Lock()
		p.createCount++
		afterCreate := p.afterCreate
		p.mu.Unlock()
		if dropCreate && p.dropCreateOnce.CompareAndSwap(false, true) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"outcome_unknown","message":"lost answer"}}`))
			return
		}
		if afterCreate != nil {
			afterCreate()
		}
		p.mu.Lock()
		blockAfterCreate := p.blockCreateAfter
		releaseAfterCreate := p.createAfterRelease
		p.mu.Unlock()
		if blockAfterCreate {
			p.createAfterEnterOnce.Do(func() { close(p.createAfterEntered) })
			<-releaseAfterCreate
		}
	}
	if isDelete {
		p.mu.Lock()
		p.deleteCount++
		p.mu.Unlock()
		if p.dropDeleteResponse && p.dropDeleteOnce.CompareAndSwap(false, true) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"outcome_unknown","message":"lost answer"}}`))
			return
		}
	}
	if decoded.Verb == writeexec.VerbFailure {
		p.mu.Lock()
		p.failureCount++
		p.mu.Unlock()
	}
	p.mu.Lock()
	drop := p.dropUpdateResponse
	p.mu.Unlock()
	if isUpdate && drop {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"outcome_unknown","message":"lost answer"}}`))
		return
	}
	for key, values := range recorder.Header() {
		w.Header()[key] = values
	}
	w.WriteHeader(recorder.Code)
	_, _ = w.Write(recorder.Body.Bytes())
}

func isCreateVerb(verb writeexec.Verb) bool {
	return verb == writeexec.VerbCreate
}

func (p *applyExecutorProxy) verbCount(verb writeexec.Verb) int {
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

func (p *applyExecutorProxy) createsHandled() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.createCount
}

func (p *applyExecutorProxy) updatesHandled() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.serverUpdateCount
}

func (p *applyExecutorProxy) deletesHandled() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.deleteCount
}

func (p *applyExecutorProxy) deleteResourceVersions() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.deleteVersions...)
}

func (p *applyExecutorProxy) releaseBlockedDelete() {
	if p.deleteRelease == nil {
		return
	}
	p.deleteReleaseOnce.Do(func() { close(p.deleteRelease) })
}

func (p *applyExecutorProxy) failures() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failureCount
}

func (p *applyExecutorProxy) recoveryQueries() []applyOutcomeRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]applyOutcomeRequest(nil), p.outcomeRequests...)
}

func (p *applyExecutorProxy) updateWriteID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	for index, verb := range p.verbs {
		if verb == writeexec.VerbUpdate {
			return p.writeIDs[index]
		}
	}
	return ""
}

func (p *applyExecutorProxy) allowUpdateResponse(drop bool) {
	p.mu.Lock()
	p.blockUpdate = false
	p.blockFirstUpdate = false
	p.dropUpdateResponse = drop
	p.mu.Unlock()
}

func (p *applyExecutorProxy) releaseBlockedUpdate() {
	if p.updateRelease == nil {
		return
	}
	p.updateReleaseOnce.Do(func() { close(p.updateRelease) })
}

func (p *applyExecutorProxy) releaseCreateAfter() {
	if p.createAfterRelease == nil {
		return
	}
	p.createAfterReleaseOnce.Do(func() { close(p.createAfterRelease) })
}

type applyFenceHarness struct {
	t          *testing.T
	ctx        context.Context
	client     *dynamicfake.FakeDynamicClient
	proxy      *applyExecutorProxy
	gate       *legacyremoval.FenceGate
	store      *legacyremoval.Store
	db         *sql.DB
	inventory  *applyInventory
	domain     *controlplane.Server
	executor   *writeexec.Server
	execClient *writeexec.Client
	install    legacyremoval.Installation
	clock      func() time.Time
	wrap       func(controlplane.UserWriteAdmission) controlplane.UserWriteAdmission
	ownership  *applyOwnershipRecorder
}

type applyOwnershipRecorder struct {
	mu         sync.Mutex
	records    []controlplane.AuditRecord
	failBefore atomic.Bool
	failAfter  atomic.Bool
}

func (r *applyOwnershipRecorder) RecordOwnership(_ context.Context, record controlplane.AuditRecord) error {
	if r.failBefore.CompareAndSwap(true, false) {
		return errors.New("simulated ownership audit interruption before insert")
	}
	r.mu.Lock()
	for _, existing := range r.records {
		if existing.ObjectUID == record.ObjectUID && record.ObjectUID != "" {
			r.mu.Unlock()
			return nil
		}
	}
	r.records = append(r.records, record)
	r.mu.Unlock()
	if r.failAfter.CompareAndSwap(true, false) {
		return errors.New("simulated ownership audit interruption after insert")
	}
	return nil
}

func (r *applyOwnershipRecorder) OwnershipEvidence(_ context.Context, uid string) ([]controlplane.AuditRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var matches []controlplane.AuditRecord
	for _, record := range r.records {
		if record.ObjectUID == uid {
			matches = append(matches, record)
		}
	}
	return matches, nil
}

func (r *applyOwnershipRecorder) snapshot() []controlplane.AuditRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]controlplane.AuditRecord(nil), r.records...)
}

func newApplyFenceHarness(t *testing.T) *applyFenceHarness {
	return newApplyFenceHarnessWith(t, nil)
}

func newApplyFenceHarnessWith(t *testing.T, wrap func(controlplane.UserWriteAdmission) controlplane.UserWriteAdmission) *applyFenceHarness {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store, err := identity.Open(ctx, identity.OpenOptions{
		Path: filepath.Join(t.TempDir(), "kos.db"), Now: clock,
	})
	if err != nil {
		t.Fatalf("open identity store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	listKinds := map[schema.GroupVersionResource]string{applyEntryGVR: "DesktopEntryList"}
	for _, kind := range api.Kinds() {
		resource, ok := api.ResourceName(kind)
		if !ok {
			continue
		}
		listKinds[schema.GroupVersionResource{
			Group: api.Group, Version: apiv1beta1.GroupVersion.Version, Resource: resource,
		}] = kind + "List"
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
	client.PrependReactor("create", applyDesktopResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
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

	executor := &writeexec.Server{
		Dynamic:  client,
		Sessions: applySessions{},
		Components: func(context.Context) ([]extension.InstalledComponent, error) {
			return []extension.InstalledComponent{applyDesktopComponent()}, nil
		},
		Caller: writeexec.CallerVerifierFunc(func(_ context.Context, token string) (string, error) {
			if token != applyCallerToken {
				return "", errors.New("caller refused")
			}
			return applyCaller, nil
		}),
		CallerAccount: applyCaller,
		Namespaces:    []string{applyNamespace},
		Now:           clock,
		Log:           slog.New(slog.DiscardHandler),
	}
	proxy := &applyExecutorProxy{next: executor}
	proxyServer := httptest.NewServer(proxy)
	t.Cleanup(proxyServer.Close)
	execClient := &writeexec.Client{
		URL: proxyServer.URL, CallerToken: applyCallerToken, HTTP: proxyServer.Client(),
		Session: func(ctx context.Context) (string, string, string, bool) {
			if ctx.Value(applySessionContextKey{}) == nil {
				return "", "", "", false
			}
			return "owner", string(write.RoleOwner), applySessionToken, true
		},
	}

	lstore := legacyremoval.NewStore(store.DB(), clock)
	install := legacyremoval.Installation{
		UID: applyInstallUID, Declaration: "sha256:abc", Extension: "kos-dashboard",
		ApprovedDeleteNamespaces: []string{applyNamespace},
		ReadableNamespaces:       []string{applyNamespace},
	}
	inventory := &applyInventory{}
	gate := &legacyremoval.FenceGate{
		Store: lstore, Catalog: applyCatalog{install: install}, Inventory: inventory,
	}
	fence, err := lstore.BeginFenceRound(ctx, applyInstallUID, applyNamespace)
	if err != nil {
		t.Fatalf("seed fence round: %v", err)
	}
	drained, err := lstore.MarkDrained(ctx, applyInstallUID, applyNamespace, fence.Epoch)
	if err != nil || !drained {
		t.Fatalf("seed fence drained = %v, %v", drained, err)
	}
	opened, err := lstore.OpenFence(ctx, applyInstallUID, applyNamespace, fence.Epoch)
	if err != nil || !opened {
		t.Fatalf("seed fence open = %v, %v", opened, err)
	}

	h := &applyFenceHarness{
		t: t, ctx: ctx, client: client, proxy: proxy, gate: gate,
		store: lstore, db: store.DB(), inventory: inventory,
		executor: executor, execClient: execClient,
		install: install, clock: clock, wrap: wrap,
		ownership: &applyOwnershipRecorder{},
	}
	h.domain = h.newControlPlane(t)
	gate.RecoverWrites = recoverAdmittedWrite(h.domain)
	return h
}

func (h *applyFenceHarness) newControlPlane(t *testing.T) *controlplane.Server {
	t.Helper()
	return h.newControlPlaneWith(t, h.execClient)
}

func (h *applyFenceHarness) newControlPlaneWith(t *testing.T, writer controlplane.ExtensionWriter) *controlplane.Server {
	t.Helper()
	var admission controlplane.UserWriteAdmission = fenceAdmission{gate: h.gate}
	if h.wrap != nil {
		admission = h.wrap(admission)
	}
	domain, err := controlplane.New(controlplane.Config{
		Dynamic: h.client,
		Source:  controlplane.NewClusterSource(h.client),
		Extensions: applyKinds{
			{Group: applyDesktopGroup, Kind: applyDesktopKind}: {
				Versions: []string{applyDesktopVersion}, Resource: applyDesktopResource, Namespaced: true,
			},
		},
		ExtensionInstalls:  applyInstalls{},
		ExtensionWriter:    writer,
		Authorizer:         applyAuthorizer{},
		Ownership:          h.ownership,
		UserWriteAdmission: admission,
		Now:                h.clock,
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(domain.Close)
	return domain
}

// newWriteExecutor builds a separate executor instance over the shared cluster
// client, wired to its own session store and outcome ledger.
func (h *applyFenceHarness) newWriteExecutor(t *testing.T, sessions writeexec.Sessions, outcomes writeexec.OutcomeStore) *writeexec.Client {
	t.Helper()
	executor := &writeexec.Server{
		Dynamic:  h.client,
		Sessions: sessions,
		Components: func(context.Context) ([]extension.InstalledComponent, error) {
			return []extension.InstalledComponent{applyDesktopComponent()}, nil
		},
		Caller: writeexec.CallerVerifierFunc(func(_ context.Context, token string) (string, error) {
			if token != applyCallerToken {
				return "", errors.New("caller refused")
			}
			return applyCaller, nil
		}),
		CallerAccount: applyCaller,
		Namespaces:    []string{applyNamespace},
		Now:           h.clock,
		Log:           slog.New(slog.DiscardHandler),
		Outcomes:      outcomes,
	}
	gateway := httptest.NewServer(executor)
	t.Cleanup(gateway.Close)
	return &writeexec.Client{
		URL: gateway.URL, CallerToken: applyCallerToken, HTTP: gateway.Client(),
		Session: func(ctx context.Context) (string, string, string, bool) {
			if ctx.Value(applySessionContextKey{}) == nil {
				return "", "", "", false
			}
			return "owner", string(write.RoleOwner), applySessionToken, true
		},
	}
}

func (h *applyFenceHarness) restartControlPlane(t *testing.T) {
	t.Helper()
	h.domain.Close()
	h.gate = &legacyremoval.FenceGate{
		Store: h.store, Catalog: applyCatalog{install: h.install}, Inventory: h.inventory,
	}
	h.domain = h.newControlPlane(t)
	h.gate.RecoverWrites = recoverAdmittedWrite(h.domain)
}

type applyFinishFaultAdmission struct {
	controlplane.UserWriteAdmission
	failOnce *atomic.Bool
}

func (a applyFinishFaultAdmission) BeginUserWrite(ctx context.Context, installUID, namespace string, descriptor controlplane.UserWriteDescriptor) (controlplane.UserWriteLease, bool, error) {
	lease, admitted, err := a.UserWriteAdmission.BeginUserWrite(ctx, installUID, namespace, descriptor)
	if lease == nil || !admitted || err != nil {
		return lease, admitted, err
	}
	return applyFinishFaultLease{permitForwardingLease: permitForwardingLease{UserWriteLease: lease}, failOnce: a.failOnce}, admitted, nil
}

type applyFinishFaultLease struct {
	permitForwardingLease
	failOnce *atomic.Bool
}

// permitForwardingLease keeps the persisted dispatch-permit capabilities of a
// wrapped lease visible to the control plane (KOSD-C-105, KOSD-C-128).
type permitForwardingLease struct {
	controlplane.UserWriteLease
}

func (l permitForwardingLease) DispatchGeneration(ctx context.Context, writeID string) (int64, error) {
	if permitter, ok := l.UserWriteLease.(controlplane.UserWriteDispatchPermit); ok {
		return permitter.DispatchGeneration(ctx, writeID)
	}
	return 0, nil
}

func (l permitForwardingLease) PermitDispatch(ctx context.Context, writeID string, generation int64) (bool, error) {
	if permitter, ok := l.UserWriteLease.(controlplane.UserWriteDispatchPermit); ok {
		return permitter.PermitDispatch(ctx, writeID, generation)
	}
	return false, nil
}

func (l permitForwardingLease) FailureDispatchGeneration(ctx context.Context, resultID string) (int64, error) {
	if permitter, ok := l.UserWriteLease.(controlplane.UserWriteDispatchPermit); ok {
		return permitter.FailureDispatchGeneration(ctx, resultID)
	}
	return 0, nil
}

func (l permitForwardingLease) PermitFailureDispatch(ctx context.Context, resultID string, generation int64) (bool, error) {
	if permitter, ok := l.UserWriteLease.(controlplane.UserWriteDispatchPermit); ok {
		return permitter.PermitFailureDispatch(ctx, resultID, generation)
	}
	return false, nil
}

func (l applyFinishFaultLease) Finish(ctx context.Context, stage string) (bool, error) {
	if l.failOnce != nil && l.failOnce.CompareAndSwap(true, false) {
		return false, errors.New("simulated finish commit interruption")
	}
	return l.UserWriteLease.Finish(ctx, stage)
}

type applyFinishAfterCommitAdmission struct {
	controlplane.UserWriteAdmission
	once *atomic.Bool
}

func (a applyFinishAfterCommitAdmission) BeginUserWrite(ctx context.Context, installUID, namespace string, descriptor controlplane.UserWriteDescriptor) (controlplane.UserWriteLease, bool, error) {
	lease, admitted, err := a.UserWriteAdmission.BeginUserWrite(ctx, installUID, namespace, descriptor)
	if lease == nil || !admitted || err != nil {
		return lease, admitted, err
	}
	return applyFinishAfterCommitLease{permitForwardingLease: permitForwardingLease{UserWriteLease: lease}, once: a.once}, admitted, nil
}

type applyFinishAfterCommitLease struct {
	permitForwardingLease
	once *atomic.Bool
}

func (l applyFinishAfterCommitLease) Finish(ctx context.Context, stage string) (bool, error) {
	ok, err := l.UserWriteLease.Finish(ctx, stage)
	if err == nil && ok && l.once != nil && l.once.CompareAndSwap(true, false) {
		return ok, errors.New("simulated process exit after finish commit")
	}
	return ok, err
}

type applyDieAfterFormalizationIntentAdmission struct {
	controlplane.UserWriteAdmission
}

func (a applyDieAfterFormalizationIntentAdmission) BeginUserWrite(ctx context.Context, installUID, namespace string, descriptor controlplane.UserWriteDescriptor) (controlplane.UserWriteLease, bool, error) {
	lease, admitted, err := a.UserWriteAdmission.BeginUserWrite(ctx, installUID, namespace, descriptor)
	if lease == nil || !admitted || err != nil || !descriptor.Staged {
		return lease, admitted, err
	}
	return applyDieAfterFormalizationIntentLease{permitForwardingLease: permitForwardingLease{UserWriteLease: lease}}, admitted, nil
}

type applyDieAfterFormalizationIntentLease struct {
	permitForwardingLease
}

func (l applyDieAfterFormalizationIntentLease) PrepareFormalization(ctx context.Context, plan string) (string, bool, error) {
	_, prepared, err := l.UserWriteLease.PrepareFormalization(ctx, plan)
	if err != nil || !prepared {
		return "", prepared, err
	}
	return "", false, errors.New("simulated process exit after persisting the formalization intent")
}

func (h *applyFenceHarness) apply(body string) *httptest.ResponseRecorder {
	h.t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/apply-requests", bytes.NewBufferString(body))
	request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
	recorder := httptest.NewRecorder()
	h.domain.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (h *applyFenceHarness) singleCreate(name, query string) *httptest.ResponseRecorder {
	h.t.Helper()
	body := `{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
		`"metadata":{"name":"` + name + `","namespace":"` + applyNamespace + `"},` +
		`"spec":{"title":"Mail","owner":"owner"}}`
	target := "/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=" + applyNamespace
	if query != "" {
		target += "&" + query
	}
	request := httptest.NewRequest(http.MethodPost, target, bytes.NewBufferString(body))
	request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
	recorder := httptest.NewRecorder()
	h.domain.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (h *applyFenceHarness) singleUpdate(name, title, resourceVersion string) *httptest.ResponseRecorder {
	h.t.Helper()
	body := `{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
		`"metadata":{"name":"` + name + `","namespace":"` + applyNamespace + `","resourceVersion":"` + resourceVersion + `"},` +
		`"spec":{"title":"` + title + `","owner":"owner"}}`
	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/DesktopEntry/"+name+"?apiVersion=desktop.kos.tsic.top/v1&namespace="+applyNamespace,
		bytes.NewBufferString(body))
	request.Header.Set("If-Match", resourceVersion)
	request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
	recorder := httptest.NewRecorder()
	h.domain.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (h *applyFenceHarness) singleDelete(name, resourceVersion string) *httptest.ResponseRecorder {
	h.t.Helper()
	request := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/DesktopEntry/"+name+"?apiVersion=desktop.kos.tsic.top/v1&namespace="+applyNamespace, nil)
	request.Header.Set("If-Match", resourceVersion)
	request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
	recorder := httptest.NewRecorder()
	h.domain.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (h *applyFenceHarness) resultGet(resultPath string) *httptest.ResponseRecorder {
	h.t.Helper()
	request := httptest.NewRequest(http.MethodGet, resultPath, nil)
	request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
	recorder := httptest.NewRecorder()
	h.domain.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (h *applyFenceHarness) pending() []legacyremoval.AdmittedWrite {
	h.t.Helper()
	writes, err := h.store.PendingUserWrites(h.ctx, applyInstallUID, applyNamespace)
	if err != nil {
		h.t.Fatalf("list pending admitted writes: %v", err)
	}
	return writes
}

func (h *applyFenceHarness) entry(name string) (*unstructured.Unstructured, error) {
	return h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Get(h.ctx, name, metav1.GetOptions{})
}

func (h *applyFenceHarness) finishedWriteIDs() []string {
	h.t.Helper()
	rows, err := h.db.QueryContext(h.ctx, `SELECT id FROM legacy_removal_admitted_writes
		WHERE finished_at IS NOT NULL ORDER BY id`)
	if err != nil {
		h.t.Fatalf("list finished admitted writes: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			h.t.Fatalf("scan finished admitted write: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("read finished admitted writes: %v", err)
	}
	return ids
}

func (h *applyFenceHarness) allWriteIDs() []string {
	h.t.Helper()
	rows, err := h.db.QueryContext(h.ctx, `SELECT id FROM legacy_removal_admitted_writes ORDER BY id`)
	if err != nil {
		h.t.Fatalf("list admitted writes: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			h.t.Fatalf("scan admitted write: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("read admitted writes: %v", err)
	}
	return ids
}

// submitRegistered performs the explicit ledger registration the control plane
// commits before a dispatch may reach the executor (KOSD-C-105, KOSD-C-128).
func submitRegistered(t *testing.T, client *writeexec.Client, ctx context.Context, write controlplane.ExtensionWrite) *controlplane.Error {
	t.Helper()
	generation, err := client.RegisterWrite(ctx, write, 0)
	if err != nil {
		t.Fatalf("register executor write: %v", err)
	}
	write.Generation = generation
	_, failure := client.Submit(ctx, write)
	return failure
}

func (h *applyFenceHarness) requireInventoryAfterTerminal() {
	h.t.Helper()
	h.inventory.onQuery = func() {
		if pending := h.pending(); len(pending) != 0 {
			h.t.Errorf("inventory queried with %d pending admitted writes, want terminal", len(pending))
		}
		if records := h.ownership.snapshot(); len(records) != 1 {
			h.t.Errorf("inventory queried with %d ownership evidence records, want 1 readable record", len(records))
		}
	}
}

func (h *applyFenceHarness) drainUntilPassed() legacyremoval.GateVerdict {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
		if err != nil {
			h.t.Fatalf("drain round failed: %v", err)
		}
		if verdict.State == legacyremoval.GatePassed {
			return verdict
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("drain did not pass, last verdict = %+v", verdict)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (h *applyFenceHarness) assertFormalizedEntry(entryName, originalID string) {
	h.t.Helper()
	if creates := h.proxy.createsHandled(); creates != 1 {
		h.t.Fatalf("placeholder creates handled = %d, want exactly 1", creates)
	}
	if updates := h.proxy.updatesHandled(); updates != 1 {
		h.t.Fatalf("formalization updates handled = %d, want exactly 1", updates)
	}
	if failures := h.proxy.failures(); failures != 0 {
		h.t.Fatalf("failure result projections = %d, want 0", failures)
	}
	if pending := h.pending(); len(pending) != 0 {
		h.t.Fatalf("pending admitted writes = %+v, want none", pending)
	}
	object, err := h.entry(entryName)
	if err != nil {
		h.t.Fatalf("read formal %s: %v", entryName, err)
	}
	if annotation := object.GetAnnotations()[controlplane.WriteFailureAnnotation]; annotation != "" {
		h.t.Fatalf("formal %s carries erroneous failure annotation %q", entryName, annotation)
	}
	if label := object.GetLabels()[controlplane.PlaceholderLabel]; label != "" {
		h.t.Fatalf("formal %s still carries placeholder label %q", entryName, label)
	}
	evidence := h.ownership.snapshot()
	wantUID := "uid-" + entryName
	if len(evidence) != 1 ||
		evidence[0].Verb != "desktop_entry_owner_recorded" ||
		evidence[0].Result != controlplane.ResultAccepted ||
		evidence[0].Actor != "owner" ||
		evidence[0].ActorAccountID != "account-1" ||
		evidence[0].ObjectUID != wantUID ||
		evidence[0].ObjectNamespace != applyNamespace ||
		evidence[0].ObjectName != entryName {
		h.t.Fatalf("ownership evidence = %+v, want one accepted record for owner/account-1/uid %q", evidence, wantUID)
	}
	finished := h.finishedWriteIDs()
	if len(finished) != 1 || finished[0] != originalID {
		h.t.Fatalf("finished admitted writes = %v, want only the original lease %q", finished, originalID)
	}
}

func waitForApplyTest(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func applyCreateBody(name, title string) string {
	return `{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
		`"metadata":{"name":"` + name + `","namespace":"kos-system"},` +
		`"spec":{"title":"` + title + `"}}]}`
}

// TestApplyFence__FormalizationPendingBlocksDrainAndLostAnswerRecovers covers
// KOSD-C-128 / KOSD-C-105: a completed placeholder stage cannot let the drain
// query inventory before formalization completes; when the formalization
// answer is lost, recovery queries the executor's retained update answer and
// settles the original lease without resubmitting the write or projecting a
// failure annotation.
func TestApplyFence__FormalizationPendingBlocksDrainAndLostAnswerRecovers(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.requireInventoryAfterTerminal()
	h.proxy.blockUpdate = true
	h.proxy.updateEntered = make(chan struct{})
	h.proxy.updateRelease = make(chan struct{})
	t.Cleanup(h.proxy.releaseBlockedUpdate)

	response := h.apply(applyCreateBody("entry-apply", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	select {
	case <-h.proxy.updateEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("apply never dispatched the formalization update")
	}
	updateWriteID := h.proxy.updateWriteID()
	if updateWriteID == "" {
		t.Fatal("formalization update carried no write ID")
	}
	pending := h.pending()
	if len(pending) != 1 || pending[0].Operation != "create" ||
		pending[0].Stage != controlplane.UserWriteStageFormalizationIntent ||
		pending[0].WriteID != updateWriteID || pending[0].StagePlan == "" ||
		pending[0].RecoveryPlan == "" {
		t.Fatalf("pending write while formalization is in flight = %+v, want formalization intent %q", pending, updateWriteID)
	}
	originalID := pending[0].ID

	// Placeholder completed, formalization still blocked: the drain must not
	// query the inventory.
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePending {
		t.Fatalf("drain while formalization is blocked = (%+v, %v), want pending", verdict, err)
	}
	if queries := h.inventory.count(); queries != 0 {
		t.Fatalf("inventory queries while formalization is blocked = %d, want 0", queries)
	}

	// Let the executor commit the update but drop the control-plane answer.
	h.proxy.allowUpdateResponse(true)
	h.proxy.releaseBlockedUpdate()
	waitForApplyTest(t, "the lost formalization answer to stay pending", func() bool {
		writes := h.pending()
		return len(writes) == 1 && writes[0].Stage == controlplane.UserWriteStageFormalizationIntent &&
			writes[0].StagePlan != "" && h.proxy.updatesHandled() == 1
	})
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("lost formalization answer recorded %d failure results, want 0", failures)
	}
	object, err := h.entry("entry-apply")
	if err != nil {
		t.Fatalf("read formal object: %v", err)
	}
	if object.GetAnnotations()[controlplane.WriteFailureAnnotation] != "" {
		t.Fatalf("lost formalization answer wrote failure annotation: %v", object.GetAnnotations())
	}

	verdict = h.drainUntilPassed()
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after recovery = %d, want 1", queries)
	}
	if updates := h.proxy.updatesHandled(); updates != 1 {
		t.Fatalf("formalization updates handled = %d, want 1 (no resubmission)", updates)
	}
	if writes := h.pending(); len(writes) != 0 {
		t.Fatalf("pending writes after recovery = %+v, want none", writes)
	}
	recovery := h.proxy.recoveryQueries()
	if len(recovery) == 0 {
		t.Fatal("recovery did not query the executor's retained write outcome")
	}
	foundUpdate := false
	for _, query := range recovery {
		if query.WriteID == updateWriteID && query.OutcomeVerb == string(writeexec.VerbUpdate) {
			foundUpdate = true
		}
	}
	if !foundUpdate {
		t.Fatalf("recovery queries = %+v, want the final update stage %q", recovery, updateWriteID)
	}
	var finishedID string
	if err := h.db.QueryRowContext(h.ctx, `SELECT id FROM legacy_removal_admitted_writes
		WHERE finished_at IS NOT NULL`).Scan(&finishedID); err != nil {
		t.Fatalf("read finished admitted write: %v", err)
	}
	if finishedID != originalID {
		t.Fatalf("finished admitted write = %q, want the original lease %q", finishedID, originalID)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	h.assertFormalizedEntry("entry-apply", originalID)
}

// TestApplyFence__RestartAfterPlaceholderResumesFormalizationOnce covers
// KOSD-C-128: when the placeholder create succeeded and its retained answer
// survived a control-plane restart before the formalization update was
// dispatched, recovery dispatches exactly one update, settles the original
// lease, records ownership evidence, and lets the drain query inventory.
func TestApplyFence__RestartAfterPlaceholderResumesFormalizationOnce(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.requireInventoryAfterTerminal()
	identity := "plan-restart-1"
	desired := map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name":      "entry-restart",
			"namespace": applyNamespace,
			"labels":    map[string]any{"app.kubernetes.io/managed-by": "kos-control-plane"},
		},
		"spec": map[string]any{"title": "Mail", "owner": "owner"},
	}
	plan, err := json.Marshal(controlplane.UserWriteRecoveryPlan{
		PlanIdentity: identity, Object: desired,
		Actor: "owner", AccountID: "account-1", Role: string(write.RoleOwner),
		SessionHash: applySessionHash(), Extension: "kos-dashboard",
	})
	if err != nil {
		t.Fatalf("encode recovery plan: %v", err)
	}
	lease, admitted, err := h.gate.BeginUserWriteFor(h.ctx, applyInstallUID, applyNamespace, legacyremoval.UserWriteDescriptor{
		Operation: "create", Group: applyDesktopGroup, Version: applyDesktopVersion,
		Kind: applyDesktopKind, Resource: applyDesktopResource, Name: "entry-restart",
		RecoveryPlan: string(plan), Staged: true,
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("seed admitted write = (%v, %v, %v), want a lease", lease, admitted, err)
	}
	placeholder := map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-restart", "namespace": applyNamespace,
			"labels": map[string]any{
				controlplane.PlaceholderLabel:     "true",
				controlplane.PlaceholderPlanLabel: identity,
			},
		},
		"spec": map[string]any{},
	}
	placeholderPlan, err := json.Marshal(map[string]any{
		"verb": "create", "object": placeholder, "planIdentity": identity,
		"actor": "owner", "accountId": "account-1", "role": string(write.RoleOwner),
		"sessionHash": applySessionHash(), "extension": "kos-dashboard",
	})
	if err != nil {
		t.Fatalf("encode placeholder plan: %v", err)
	}
	createWriteID := lease.WriteID()
	if ok, err := lease.PreparePlaceholder(h.ctx, string(placeholderPlan)); err != nil || !ok {
		t.Fatalf("prepare placeholder intent = (%v, %v)", ok, err)
	}
	entryType := controlplane.ObjectType{
		Group: applyDesktopGroup, Version: applyDesktopVersion,
		Kind: applyDesktopKind, Resource: applyDesktopResource, Namespaced: true,
	}
	entryRef := controlplane.ObjectRef{
		Group: applyDesktopGroup, Kind: applyDesktopKind,
		Namespace: applyNamespace, Name: "entry-restart",
	}
	if failure := submitRegistered(h.t, h.execClient, h.ctx, controlplane.ExtensionWrite{
		Verb: controlplane.VerbCreate, Type: entryType, Ref: entryRef,
		Extension: "kos-dashboard", InstallUID: applyInstallUID, Declaration: "sha256:abc",
		Object: placeholder, WriteID: createWriteID,
		AccountID: "account-1", Username: "owner", Role: string(write.RoleOwner),
		SessionHash: applySessionHash(),
	}); failure != nil {
		t.Fatalf("create placeholder through the executor: %v", failure.Message)
	}
	created, err := h.entry("entry-restart")
	if err != nil {
		t.Fatalf("read created placeholder: %v", err)
	}
	if ok, err := lease.ConfirmPlaceholder(h.ctx, createWriteID, string(created.GetUID()), created.GetResourceVersion()); err != nil || !ok {
		t.Fatalf("confirm placeholder = (%v, %v)", ok, err)
	}

	// The process exits after confirming the placeholder but before formalization
	// is dispatched: the persisted write must still resume the one update.
	pending := h.pending()
	if len(pending) != 1 || pending[0].ID != lease.ID() ||
		pending[0].Stage != controlplane.UserWriteStagePlaceholderConfirmed ||
		pending[0].WriteID != createWriteID || pending[0].RecoveryPlan == "" ||
		pending[0].PlaceholderUID != string(created.GetUID()) {
		t.Fatalf("pending write before restart = %+v, want the confirmed placeholder stage and plan", pending)
	}
	originalID := lease.ID()

	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after control-plane restart = (%+v, %v), want passed", verdict, err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after restart recovery = %d, want 1", queries)
	}
	if creates := h.proxy.verbCount(writeexec.VerbCreate); creates != 1 {
		t.Fatalf("create dispatches after restart = %d, want only the original placeholder", creates)
	}
	if updates := h.proxy.verbCount(writeexec.VerbUpdate); updates != 1 {
		t.Fatalf("formalization updates after restart = %d, want exactly one", updates)
	}
	if handled := h.proxy.updatesHandled(); handled != 1 {
		t.Fatalf("formalization updates handled after restart = %d, want exactly one", handled)
	}
	if remaining := h.pending(); len(remaining) != 0 {
		t.Fatalf("pending writes after restart recovery = %+v, want none", remaining)
	}
	var finishedID string
	if err := h.db.QueryRowContext(h.ctx, `SELECT id FROM legacy_removal_admitted_writes
		WHERE finished_at IS NOT NULL`).Scan(&finishedID); err != nil {
		t.Fatalf("read finished admitted write: %v", err)
	}
	if finishedID != originalID {
		t.Fatalf("finished admitted write = %q, want the original lease %q", finishedID, originalID)
	}
	object, err := h.entry("entry-restart")
	if err != nil {
		t.Fatalf("read formalized entry: %v", err)
	}
	if object.GetLabels()[controlplane.PlaceholderLabel] != "" {
		t.Fatalf("formalized entry labels = %v, want the placeholder label removed", object.GetLabels())
	}
	if title, _, _ := unstructured.NestedString(object.Object, "spec", "title"); title != "Mail" {
		t.Fatalf("formalized entry title = %q, want Mail", title)
	}
	if object.GetAnnotations()[controlplane.WriteFailureAnnotation] != "" {
		t.Fatalf("formalized entry has failure annotation: %v", object.GetAnnotations())
	}
	ownership := h.ownership.snapshot()
	if len(ownership) != 1 || ownership[0].Actor != "owner" ||
		ownership[0].ActorAccountID != "account-1" ||
		ownership[0].ObjectUID != "uid-entry-restart" ||
		ownership[0].Verb != "desktop_entry_owner_recorded" {
		t.Fatalf("ownership evidence after restart = %+v, want the recovered create evidence", ownership)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	h.assertFormalizedEntry("entry-restart", originalID)
}

// TestApplyFence__StillUnknownBlocksDrainWithoutFailureAnnotation covers
// KOSD-C-105: when the executor has no retained formalization outcome, the
// admitted write stays pending and drains remain blocked, and no failure
// annotation is projected onto the placeholder.
func TestApplyFence__StillUnknownBlocksDrainWithoutFailureAnnotation(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.proxy.shortUpdate = true

	response := h.apply(applyCreateBody("entry-unknown", "Notes"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the unknown formalization to stay pending", func() bool {
		writes := h.pending()
		return len(writes) == 1 && writes[0].Stage == controlplane.UserWriteStageFormalizationIntent &&
			writes[0].StagePlan != ""
	})
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("unknown formalization recorded %d failure results, want 0", failures)
	}
	object, err := h.entry("entry-unknown")
	if err != nil {
		t.Fatalf("read placeholder: %v", err)
	}
	if object.GetLabels()[controlplane.PlaceholderLabel] == "" {
		t.Fatalf("placeholder labels = %v, want the staged placeholder", object.GetLabels())
	}
	if object.GetAnnotations()[controlplane.WriteFailureAnnotation] != "" {
		t.Fatalf("unknown formalization wrote failure annotation: %v", object.GetAnnotations())
	}

	for attempt := 0; attempt < 2; attempt++ {
		verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
		if err != nil || verdict.State != legacyremoval.GatePending {
			t.Fatalf("drain attempt %d = (%+v, %v), want pending", attempt+1, verdict, err)
		}
	}
	if queries := h.inventory.count(); queries != 0 {
		t.Fatalf("inventory queries with an unconfirmed formalization = %d, want 0", queries)
	}
}

// TestApplyFence__ConfirmedRefusalProjectsFailureTerminal covers KOSD-C-105:
// only a confirmed refusal records the failure annotation and lets the drain
// finish the admitted write.
func TestApplyFence__ConfirmedRefusalProjectsFailureTerminal(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.client.PrependReactor("update", applyDesktopResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).GetName()
		return true, nil, apierrors.NewConflict(
			schema.GroupResource{Group: applyDesktopGroup, Resource: applyDesktopResource}, name,
			errors.New("stale resourceVersion"))
	})

	response := h.apply(applyCreateBody("entry-refused", "Files"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the confirmed refusal terminal", func() bool {
		return len(h.pending()) == 0 && h.proxy.failures() == 1
	})
	object, err := h.entry("entry-refused")
	if err != nil {
		t.Fatalf("read failed placeholder: %v", err)
	}
	if object.GetLabels()[controlplane.PlaceholderLabel] == "" {
		t.Fatalf("failed placeholder labels = %v, want the placeholder kept", object.GetLabels())
	}
	if annotation := object.GetAnnotations()[controlplane.WriteFailureAnnotation]; annotation != controlplane.CodeConflict {
		t.Fatalf("failure annotation = %q, want %s", annotation, controlplane.CodeConflict)
	}

	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after confirmed failure = (%+v, %v), want passed", verdict, err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after confirmed failure = %d, want 1", queries)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open round after confirmed failure: %v", err)
	}
}

// TestApplyFence__FinishFailureRecoversOriginalLease covers KOSD-C-128: when
// the control plane's final lease finish does not land after a successful
// formalization, the persisted final dispatch is still recoverable from the
// executor's retained answer, settling only the original lease without a
// resubmitted write.
func TestApplyFence__FinishFailureRecoversOriginalLease(t *testing.T) {
	var failOnce atomic.Bool
	failOnce.Store(true)
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		return applyFinishFaultAdmission{UserWriteAdmission: inner, failOnce: &failOnce}
	})
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-finish", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the unfinished final lease after formalization", func() bool {
		return !failOnce.Load() && h.proxy.updatesHandled() == 1 && len(h.pending()) == 1
	})
	pending := h.pending()
	updateWriteID := h.proxy.updateWriteID()
	if pending[0].Stage != controlplane.UserWriteStageOwnershipConfirmed ||
		pending[0].WriteID != updateWriteID {
		t.Fatalf("pending write after skipped finish = %+v, want ownership-confirmed stage %q", pending[0], updateWriteID)
	}
	originalID := pending[0].ID

	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after skipped finish = (%+v, %v), want passed from executor recovery", verdict, err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after skipped finish recovery = %d, want 1", queries)
	}
	if updates := h.proxy.updatesHandled(); updates != 1 {
		t.Fatalf("formalization updates handled = %d, want 1 (no resubmission)", updates)
	}
	if remaining := h.pending(); len(remaining) != 0 {
		t.Fatalf("pending writes after recovery = %+v, want none", remaining)
	}
	var finishedID string
	if err := h.db.QueryRowContext(h.ctx, `SELECT id FROM legacy_removal_admitted_writes
		WHERE finished_at IS NOT NULL`).Scan(&finishedID); err != nil {
		t.Fatalf("read finished admitted write: %v", err)
	}
	if finishedID != originalID {
		t.Fatalf("finished admitted write = %q, want the original lease %q", finishedID, originalID)
	}
	object, err := h.entry("entry-finish")
	if err != nil {
		t.Fatalf("read formal object: %v", err)
	}
	if object.GetAnnotations()[controlplane.WriteFailureAnnotation] != "" {
		t.Fatalf("finished write got failure annotation: %v", object.GetAnnotations())
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	h.assertFormalizedEntry("entry-finish", originalID)
}

// TestApplyFence__LostPlaceholderAnswerRecoversFromRetainedOutcome covers the
// crash window where the placeholder create committed at the executor but its
// answer was lost before the control plane could persist placeholder_confirmed.
// Recovery confirms the placeholder from the executor's retained outcome,
// formalizes once, records one ownership evidence and releases only the
// original lease before inventory runs (KOSD-C-128, KOSD-C-139).
func TestApplyFence__LostPlaceholderAnswerRecoversFromRetainedOutcome(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.proxy.dropCreateResponse = true
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-placeholder-lost", "Mail"))
	// The placeholder answer was lost, so the control plane cannot claim the
	// original placeholder is readable and must not answer 202 (KOSD-C-104,
	// KOSD-C-105).
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("apply status = %d (%s), want 503 acceptance-unknown", response.Code, response.Body.String())
	}
	var envelope struct {
		Error struct {
			Code        string `json:"code"`
			SideEffects string `json:"sideEffects"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode acceptance-unknown envelope: %v", err)
	}
	if envelope.Error.Code != controlplane.CodeDesktopEntryWriteAcceptanceUnknown ||
		envelope.Error.SideEffects != string(controlplane.SideEffectsUnknown) {
		t.Fatalf("apply error = %+v, want desktop_entry_write_acceptance_unknown with unknown side effects", envelope.Error)
	}
	waitForApplyTest(t, "the lost placeholder answer to stay pending", func() bool {
		writes := h.pending()
		return len(writes) == 1 &&
			writes[0].Stage == controlplane.UserWriteStagePlaceholderIntent &&
			writes[0].StagePlan != "" && h.proxy.createsHandled() == 1
	})
	pending := h.pending()
	originalID := pending[0].ID
	if pending[0].PlaceholderUID != "" || pending[0].FinishedAt != nil {
		t.Fatalf("pending write after lost placeholder answer = %+v, want unconfirmed placeholder intent", pending[0])
	}
	if updates := h.proxy.updatesHandled(); updates != 0 {
		t.Fatalf("formalization updates before recovery = %d, want 0", updates)
	}
	if evidence := len(h.ownership.snapshot()); evidence != 0 {
		t.Fatalf("ownership evidence before recovery = %d, want 0", evidence)
	}

	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after placeholder recovery = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after placeholder recovery = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-placeholder-lost", originalID)
}

// TestApplyFence__RestartAfterFormalizationIntentDispatchesOnce covers the
// crash window where formalization_intent and its stable dispatch ID were
// persisted but the update was never sent. Recovery replays exactly that
// intent once, keeps the storage update single, records one ownership
// evidence and releases only the original lease before inventory runs.
func TestApplyFence__RestartAfterFormalizationIntentDispatchesOnce(t *testing.T) {
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		return applyDieAfterFormalizationIntentAdmission{UserWriteAdmission: inner}
	})
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-exit-before-send", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the persisted formalization intent before dispatch", func() bool {
		writes := h.pending()
		return len(writes) == 1 &&
			writes[0].Stage == controlplane.UserWriteStageFormalizationIntent &&
			writes[0].StagePlan != "" && h.proxy.createsHandled() == 1
	})
	pending := h.pending()
	originalID := pending[0].ID
	persistedWriteID := pending[0].WriteID
	if persistedWriteID == "" || pending[0].StagePlan == "" {
		t.Fatalf("persisted formalization intent = %+v, want a stable dispatch ID and plan", pending[0])
	}
	if updates := h.proxy.verbCount(writeexec.VerbUpdate); updates != 0 {
		t.Fatalf("update requests before the simulated exit = %d, want 0", updates)
	}

	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after formalization intent recovery = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if replayed := h.proxy.updateWriteID(); replayed != persistedWriteID {
		t.Fatalf("recovery update dispatch ID = %q, want the persisted stable ID %q", replayed, persistedWriteID)
	}
	if requests := h.proxy.verbCount(writeexec.VerbUpdate); requests != 1 {
		t.Fatalf("update requests after recovery = %d, want exactly 1", requests)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after recovery = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-exit-before-send", originalID)
}

// TestApplyFence__RestartAfterLostFormalizationAnswerDispatchesNoUpdate covers
// the crash window where the formalization update committed at the executor
// and the executor retained its answer, but the control plane never persisted
// formalization_confirmed before restarting. Recovery reads the retained
// outcome, settles the original lease without a second update request, and
// only then lets inventory run (KOSD-C-128, KOSD-C-139).
func TestApplyFence__RestartAfterLostFormalizationAnswerDispatchesNoUpdate(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.proxy.allowUpdateResponse(true)
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-update-lost", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the lost formalization answer to keep the intent pending", func() bool {
		writes := h.pending()
		return len(writes) == 1 &&
			writes[0].Stage == controlplane.UserWriteStageFormalizationIntent &&
			writes[0].StagePlan != "" && h.proxy.updatesHandled() == 1
	})
	pending := h.pending()
	originalID := pending[0].ID
	updateWriteID := pending[0].WriteID
	if evidence := len(h.ownership.snapshot()); evidence != 0 {
		t.Fatalf("ownership evidence after lost answer = %d, want 0 before recovery", evidence)
	}
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("failure projections after lost answer = %d, want 0", failures)
	}
	object, err := h.entry("entry-update-lost")
	if err != nil {
		t.Fatalf("read placeholder after lost answer: %v", err)
	}
	if annotation := object.GetAnnotations()[controlplane.WriteFailureAnnotation]; annotation != "" {
		t.Fatalf("lost formalization answer wrote failure annotation %q", annotation)
	}

	// A replay would now be forwarded, so the assertion below proves recovery
	// used the retained answer instead of resending the update.
	h.proxy.allowUpdateResponse(false)
	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after lost-answer restart = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if requests := h.proxy.verbCount(writeexec.VerbUpdate); requests != 1 {
		t.Fatalf("update requests after restart = %d, want the single original request", requests)
	}
	foundOutcome := false
	for _, query := range h.proxy.recoveryQueries() {
		if query.WriteID == updateWriteID && query.OutcomeVerb == string(writeexec.VerbUpdate) {
			foundOutcome = true
		}
	}
	if !foundOutcome {
		t.Fatalf("recovery queries = %+v, want the retained update outcome for %q", h.proxy.recoveryQueries(), updateWriteID)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after recovery = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-update-lost", originalID)
}

// TestApplyFence__ConcurrentDrainKeepsInFlightUpdateSingle covers the race
// between the original apply and a concurrent drain recovery. While the
// original update request is in flight in this process, recovery leaves the
// stage pending instead of dispatching a duplicate; once it lands, the write
// has one storage update, one ownership evidence and only the original lease
// settles, and inventory runs only after that terminal state (KOSD-C-128).
func TestApplyFence__ConcurrentDrainKeepsInFlightUpdateSingle(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.proxy.blockFirstUpdate = true
	h.proxy.updateEntered = make(chan struct{})
	h.proxy.updateRelease = make(chan struct{})
	t.Cleanup(h.proxy.releaseBlockedUpdate)
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-inflight", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	select {
	case <-h.proxy.updateEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("apply never dispatched the formalization update")
	}
	pending := h.pending()
	updateWriteID := h.proxy.updateWriteID()
	if len(pending) != 1 ||
		pending[0].Stage != controlplane.UserWriteStageFormalizationIntent ||
		pending[0].StagePlan == "" || pending[0].WriteID != updateWriteID {
		t.Fatalf("pending write with the update in flight = %+v, want formalization intent %q", pending, updateWriteID)
	}
	originalID := pending[0].ID

	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePending {
		t.Fatalf("drain while the original update is in flight = (%+v, %v), want pending", verdict, err)
	}
	if queries := h.inventory.count(); queries != 0 {
		t.Fatalf("inventory queries while the update is in flight = %d, want 0", queries)
	}
	if updates := h.proxy.verbCount(writeexec.VerbUpdate); updates != 1 {
		t.Fatalf("update requests while the original is in flight = %d, want only the original", updates)
	}
	if handled := h.proxy.updatesHandled(); handled != 0 {
		t.Fatalf("storage updates handled before release = %d, want 0", handled)
	}

	h.proxy.releaseBlockedUpdate()
	waitForApplyTest(t, "the in-flight update to settle", func() bool {
		return len(h.pending()) == 0 &&
			h.proxy.updatesHandled() == 1 &&
			len(h.ownership.snapshot()) == 1
	})
	verdict, err = h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after the in-flight update settled = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after the update settled = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-inflight", originalID)
}

// reauthRevokingSessions serves a live session until failOn and a disabled
// session from that check on, after the interleave releases.
type reauthRevokingSessions struct {
	stored  identity.StoredSession
	failOn  int
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
}

func (s *reauthRevokingSessions) Session(context.Context, string) (identity.StoredSession, error) {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if s.failOn == 0 || call < s.failOn {
		return s.stored, nil
	}
	select {
	case <-s.entered:
	default:
		close(s.entered)
	}
	<-s.release
	disabled := s.stored
	disabled.Disabled = true
	return disabled, nil
}

// pauseUpdateDynamic pauses the first update after the executor claimed the
// dispatch, without holding the fake client's action lock, so other reads and
// projections can still be observed while the storage call is in flight.
type pauseUpdateDynamic struct {
	dynamic.Interface
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (d *pauseUpdateDynamic) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return pauseUpdateNamespaced{NamespaceableResourceInterface: d.Interface.Resource(resource), parent: d}
}

type pauseUpdateNamespaced struct {
	dynamic.NamespaceableResourceInterface
	parent *pauseUpdateDynamic
}

func (n pauseUpdateNamespaced) Namespace(namespace string) dynamic.ResourceInterface {
	return pauseUpdateResource{ResourceInterface: n.NamespaceableResourceInterface.Namespace(namespace), parent: n.parent}
}

type pauseUpdateResource struct {
	dynamic.ResourceInterface
	parent *pauseUpdateDynamic
}

func (r pauseUpdateResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.parent.once.Do(func() {
		close(r.parent.entered)
		<-r.parent.release
	})
	return r.ResourceInterface.Update(ctx, object, options, subresources...)
}

// runReplicaRefusalInterleave covers KOSD-C-105 / KOSD-C-128: when executor A
// already claimed the persisted update intent, a replica B whose local
// authorization fails (at failOn: its claim-time recheck or its first
// verification) cannot project a confirmed failure. The original intent stays
// pending, the object keeps no write-failure annotation, and only A's same
// dispatch confirmation settles the write.
func runReplicaRefusalInterleave(t *testing.T, failOn int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	storeA, err := writeexec.NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open first executor outcome store: %v", err)
	}
	storeB, err := writeexec.NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open second executor outcome store: %v", err)
	}
	h := newApplyFenceHarness(t)
	h.executor.Outcomes = storeA
	now := h.clock()
	revoked := &reauthRevokingSessions{
		stored: identity.StoredSession{
			Username:          "owner",
			Role:              write.RoleOwner,
			AccountID:         "account-1",
			IdleExpiresAt:     now.Add(24 * time.Hour),
			AbsoluteExpiresAt: now.Add(48 * time.Hour),
		},
		failOn:  failOn,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	secondDomain := h.newControlPlaneWith(t, h.newWriteExecutor(t, revoked, storeB))

	seed := h.singleCreate("entry-seal-race", "")
	if seed.Code != http.StatusAccepted {
		t.Fatalf("seed create = %d (%s), want 202", seed.Code, seed.Body.String())
	}
	waitForApplyTest(t, "the seed entry to settle", func() bool {
		return len(h.pending()) == 0
	})
	current, err := h.entry("entry-seal-race")
	if err != nil {
		t.Fatalf("read seed entry: %v", err)
	}
	updatesBefore := h.proxy.updatesHandled()

	claimed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	h.executor.Dynamic = &pauseUpdateDynamic{Interface: h.client, entered: claimed, release: release}

	update := func(server *controlplane.Server) *httptest.ResponseRecorder {
		body := `{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
			`"metadata":{"name":"entry-seal-race","namespace":"` + applyNamespace + `","resourceVersion":"` + current.GetResourceVersion() + `"},` +
			`"spec":{"title":"Updated","owner":"owner"}}`
		request := httptest.NewRequest(http.MethodPut,
			"/api/v1/resources/DesktopEntry/entry-seal-race?apiVersion=desktop.kos.tsic.top/v1&namespace="+applyNamespace,
			bytes.NewBufferString(body))
		request.Header.Set("If-Match", current.GetResourceVersion())
		request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		return recorder
	}
	resultGetOn := func(server *controlplane.Server, resultPath string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodGet, resultPath, nil)
		request = request.WithContext(context.WithValue(request.Context(), applySessionContextKey{}, applySessionToken))
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		return recorder
	}

	secondResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { secondResult <- update(secondDomain) }()
	select {
	case <-revoked.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("second replica never reached its local authorization check")
	}
	firstResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstResult <- update(h.domain) }()
	select {
	case <-claimed:
	case <-time.After(3 * time.Second):
		t.Fatal("first replica never claimed the write and reached storage")
	}

	close(revoked.release)
	var responseB *httptest.ResponseRecorder
	select {
	case responseB = <-secondResult:
	case <-time.After(3 * time.Second):
		t.Fatal("second replica never answered the update")
	}
	if responseB.Code != http.StatusAccepted {
		t.Fatalf("second replica update = %d (%s), want 202 accepted", responseB.Code, responseB.Body.String())
	}
	var acceptedB struct {
		Accepted   bool   `json:"accepted"`
		ResultPath string `json:"resultPath"`
	}
	if err := json.Unmarshal(responseB.Body.Bytes(), &acceptedB); err != nil || !acceptedB.Accepted || acceptedB.ResultPath == "" {
		t.Fatalf("second replica response = %q, want an accepted result path", responseB.Body.String())
	}

	resultBefore := resultGetOn(secondDomain, acceptedB.ResultPath)
	var beforeBody map[string]any
	_ = json.Unmarshal(resultBefore.Body.Bytes(), &beforeBody)
	if resultBefore.Code != http.StatusOK || beforeBody["state"] != "accepted" {
		t.Fatalf("result before the claiming replica settles = %d %v, want 200 accepted", resultBefore.Code, beforeBody)
	}
	pending := h.pending()
	if len(pending) != 1 || pending[0].Stage != controlplane.UserWriteStageDispatchIntent || pending[0].ResultID == "" {
		t.Fatalf("pending intent while the claiming replica is in flight = %+v, want one dispatch intent", pending)
	}
	originalID := pending[0].ID
	pausedEntry, err := h.entry("entry-seal-race")
	if err != nil {
		t.Fatalf("read entry while the claiming replica is in flight: %v", err)
	}
	if annotation := pausedEntry.GetAnnotations()[controlplane.WriteFailureAnnotation]; annotation != "" {
		t.Fatalf("failure annotation before the claiming replica settled = %q, want none", annotation)
	}

	unblock()
	select {
	case responseA := <-firstResult:
		if responseA.Code != http.StatusAccepted {
			t.Fatalf("first replica update = %d (%s), want 202 accepted", responseA.Code, responseA.Body.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first replica never answered after storage was released")
	}
	waitForApplyTest(t, "the claimed update to settle", func() bool {
		return len(h.pending()) == 0
	})
	afterEntry, err := h.entry("entry-seal-race")
	if err != nil {
		t.Fatalf("read settled entry: %v", err)
	}
	if title, _, _ := unstructured.NestedString(afterEntry.Object, "spec", "title"); title != "Updated" {
		t.Fatalf("settled title = %q, want the single confirmed update", title)
	}
	if annotation := afterEntry.GetAnnotations()[controlplane.WriteFailureAnnotation]; annotation != "" {
		t.Fatalf("failure annotation after settlement = %q, want none", annotation)
	}
	settled, found, err := h.store.GetUserWrite(h.ctx, originalID)
	if err != nil || !found {
		t.Fatalf("read settled admitted write = (%v, %v), want found", found, err)
	}
	if settled.FinishedAt == nil || settled.FailureCode != "" {
		t.Fatalf("settled admitted write = %+v, want finished without a failure code", settled)
	}
	resultAfter := resultGetOn(h.domain, acceptedB.ResultPath)
	var afterBody map[string]any
	_ = json.Unmarshal(resultAfter.Body.Bytes(), &afterBody)
	if resultAfter.Code != http.StatusOK || afterBody["state"] != "succeeded" {
		t.Fatalf("result after settlement = %d %v, want 200 succeeded", resultAfter.Code, afterBody)
	}
	if updates := h.proxy.updatesHandled(); updates != updatesBefore+1 {
		t.Fatalf("storage update calls = %d, want %d (only the claimed update)", updates, updatesBefore+1)
	}
}

// TestApplyFence__SealLoserKeepsOriginalIntentPending covers a claim-time
// recheck refusal on the losing replica.
func TestApplyFence__SealLoserKeepsOriginalIntentPending(t *testing.T) {
	runReplicaRefusalInterleave(t, 2)
}

// TestApplyFence__FirstCheckRefusalKeepsOriginalIntentPending covers a first
// verification refusal on the losing replica, before it reads the ledger.
func TestApplyFence__FirstCheckRefusalKeepsOriginalIntentPending(t *testing.T) {
	runReplicaRefusalInterleave(t, 1)
}

// TestApplyFence__OwnershipAuditInterruptedBeforeWriteRecovers covers a crash
// after formalization_confirmed but before the ownership audit row is written.
// Recovery writes the one ownership record, reads it back and only then
// settles the original lease without resending the update.
func TestApplyFence__OwnershipAuditInterruptedBeforeWriteRecovers(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.ownership.failBefore.Store(true)
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-audit-before", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the write to wait for ownership evidence", func() bool {
		writes := h.pending()
		return len(writes) == 1 &&
			writes[0].Stage == controlplane.UserWriteStageFormalizationConfirmed &&
			len(h.ownership.snapshot()) == 0 &&
			!h.ownership.failBefore.Load() &&
			h.proxy.updatesHandled() == 1
	})
	originalID := h.pending()[0].ID
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("failure projections after audit interruption = %d, want 0", failures)
	}

	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after audit-before interruption = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after audit-before recovery = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-audit-before", originalID)
}

// TestApplyFence__OwnershipAuditWrittenBeforeRestartStaysSingle covers a crash
// after the ownership audit row was written but before ownership_confirmed
// was persisted. Recovery replays the idempotent audit insert, reads back the
// single record and releases the original lease without another update.
func TestApplyFence__OwnershipAuditWrittenBeforeRestartStaysSingle(t *testing.T) {
	h := newApplyFenceHarness(t)
	h.ownership.failAfter.Store(true)
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-audit-after", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the written audit row to wait for the ownership stage", func() bool {
		writes := h.pending()
		return len(writes) == 1 &&
			writes[0].Stage == controlplane.UserWriteStageFormalizationConfirmed &&
			len(h.ownership.snapshot()) == 1 &&
			!h.ownership.failAfter.Load() &&
			h.proxy.updatesHandled() == 1
	})
	originalID := h.pending()[0].ID
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("failure projections after audit interruption = %d, want 0", failures)
	}

	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after audit-after interruption = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after audit-after recovery = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-audit-after", originalID)
}

// TestApplyFence__RestartAfterFinishCommitStaysSettled covers a crash after the
// finish commit landed but before the caller observed success. A restarted
// control plane and a direct recovery call both recognize the finished lease,
// send no update or failure projection and keep the single ownership evidence.
func TestApplyFence__RestartAfterFinishCommitStaysSettled(t *testing.T) {
	var once atomic.Bool
	once.Store(true)
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		return applyFinishAfterCommitAdmission{UserWriteAdmission: inner, once: &once}
	})
	h.requireInventoryAfterTerminal()

	response := h.apply(applyCreateBody("entry-finish-committed", "Mail"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the finish commit before the simulated exit", func() bool {
		return !once.Load() &&
			len(h.pending()) == 0 &&
			h.proxy.updatesHandled() == 1 &&
			h.proxy.createsHandled() == 1 &&
			len(h.ownership.snapshot()) == 1
	})
	ids := h.allWriteIDs()
	if len(ids) != 1 {
		t.Fatalf("admitted writes = %v, want exactly one", ids)
	}
	originalID := ids[0]

	h.restartControlPlane(t)
	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePassed {
		t.Fatalf("drain after committed finish = (%+v, %v), want passed", verdict, err)
	}
	if err := verdict.Open(h.ctx); err != nil {
		t.Fatalf("open recovered round: %v", err)
	}
	if queries := h.inventory.count(); queries != 1 {
		t.Fatalf("inventory queries after committed finish = %d, want 1", queries)
	}
	h.assertFormalizedEntry("entry-finish-committed", originalID)

	write, found, err := h.store.GetUserWrite(h.ctx, originalID)
	if err != nil || !found {
		t.Fatalf("read finished admitted write = (%+v, %v, %v), want found", write, found, err)
	}
	confirmed, err := h.domain.RecoverAdmittedWrite(h.ctx, controlplaneUserWriteRecord(write))
	if err != nil || !confirmed {
		t.Fatalf("recovery of the finished write = (%v, %v), want confirmed without side effects", confirmed, err)
	}
	if requests := h.proxy.verbCount(writeexec.VerbUpdate); requests != 1 {
		t.Fatalf("update requests after finished-write recovery = %d, want 1", requests)
	}
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("failure projections after finished-write recovery = %d, want 0", failures)
	}
	if evidence := len(h.ownership.snapshot()); evidence != 1 {
		t.Fatalf("ownership evidence after finished-write recovery = %d, want 1", evidence)
	}
}
