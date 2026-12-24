package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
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
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// batchFaultAdmission forwards the whole-batch seams while injecting the
// unreadable-record and failure-persistence interruptions required by
// KOSD-TC-201.
type batchFaultAdmission struct {
	controlplane.UserWriteAdmission
	plan    controlplane.UserWriteBatchPlanAdmission
	lookup  controlplane.UserWriteBatchLookup
	arbiter controlplane.UserWriteBatchArbiter
	results controlplane.UserWriteResultLookup
	request controlplane.UserWriteRequestLookup
	binding controlplane.UserWriteBindingLookup
	mu      sync.Mutex
	// failLookup makes the batch record unreadable while positive.
	failLookup int
	// failPublish makes the publish commit report an error without committing.
	failPublish int
	// failFail persists nothing when a prepare failure is recorded.
	failFail int
}

func newBatchFaultAdmission(inner controlplane.UserWriteAdmission) *batchFaultAdmission {
	fa := &batchFaultAdmission{UserWriteAdmission: inner}
	fa.plan, _ = inner.(controlplane.UserWriteBatchPlanAdmission)
	fa.lookup, _ = inner.(controlplane.UserWriteBatchLookup)
	fa.arbiter, _ = inner.(controlplane.UserWriteBatchArbiter)
	fa.results, _ = inner.(controlplane.UserWriteResultLookup)
	fa.request, _ = inner.(controlplane.UserWriteRequestLookup)
	fa.binding, _ = inner.(controlplane.UserWriteBindingLookup)
	return fa
}

func (a *batchFaultAdmission) UserWriteResult(ctx context.Context, resultID string) (controlplane.UserWriteRecord, bool, error) {
	if a.results == nil {
		return controlplane.UserWriteRecord{}, false, nil
	}
	return a.results.UserWriteResult(ctx, resultID)
}

func (a *batchFaultAdmission) UserWriteRequest(ctx context.Context, requestKey string) (controlplane.UserWriteRecord, bool, error) {
	if a.request == nil {
		return controlplane.UserWriteRecord{}, false, nil
	}
	return a.request.UserWriteRequest(ctx, requestKey)
}

func (a *batchFaultAdmission) UserWriteBinding(ctx context.Context, bindingKey string) (controlplane.UserWriteRecord, bool, error) {
	if a.binding == nil {
		return controlplane.UserWriteRecord{}, false, nil
	}
	return a.binding.UserWriteBinding(ctx, bindingKey)
}

func (a *batchFaultAdmission) BeginUserWriteBatch(ctx context.Context, batch controlplane.UserWriteBatchDescriptor) ([]controlplane.UserWriteLease, bool, error) {
	if a.plan == nil {
		return nil, false, nil
	}
	return a.plan.BeginUserWriteBatch(ctx, batch)
}

func (a *batchFaultAdmission) UserWriteBatch(ctx context.Context, key string) (controlplane.UserWriteBatchRecord, bool, error) {
	if a.lookup == nil {
		return controlplane.UserWriteBatchRecord{}, false, nil
	}
	a.mu.Lock()
	fail := a.failLookup > 0
	if fail {
		a.failLookup--
	}
	a.mu.Unlock()
	if fail {
		return controlplane.UserWriteBatchRecord{}, false, errors.New("simulated unreadable batch record")
	}
	return a.lookup.UserWriteBatch(ctx, key)
}

func (a *batchFaultAdmission) UserWriteBatchWrites(ctx context.Context, key string) ([]controlplane.UserWriteRecord, error) {
	if a.lookup == nil {
		return nil, nil
	}
	return a.lookup.UserWriteBatchWrites(ctx, key)
}

func (a *batchFaultAdmission) PublishUserWriteBatch(ctx context.Context, key string) (bool, error) {
	if a.arbiter == nil {
		return false, nil
	}
	a.mu.Lock()
	fail := a.failPublish > 0
	if fail {
		a.failPublish--
	}
	a.mu.Unlock()
	if fail {
		return false, errors.New("simulated lost publish commit answer")
	}
	return a.arbiter.PublishUserWriteBatch(ctx, key)
}

func (a *batchFaultAdmission) FailUserWriteBatch(ctx context.Context, key string, failure controlplane.UserWriteBatchFailure) (bool, error) {
	if a.arbiter == nil {
		return false, nil
	}
	a.mu.Lock()
	fail := a.failFail > 0
	if fail {
		a.failFail--
	}
	a.mu.Unlock()
	if fail {
		return false, errors.New("simulated process exit before recording prepare failure")
	}
	return a.arbiter.FailUserWriteBatch(ctx, key, failure)
}

func (a *batchFaultAdmission) ReleaseUserWriteBatch(ctx context.Context, key string) (bool, error) {
	if a.arbiter == nil {
		return false, nil
	}
	return a.arbiter.ReleaseUserWriteBatch(ctx, key)
}

func (a *batchFaultAdmission) set(fn func(*batchFaultAdmission)) {
	a.mu.Lock()
	fn(a)
	a.mu.Unlock()
}

func installUniqueUIDs(h *applyFenceHarness) {
	var seq atomic.Int32
	h.client.PrependReactor("create", applyDesktopResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		object, ok := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		if object.GetUID() == "" {
			object.SetUID(types.UID(fmt.Sprintf("uid-%s-%d", object.GetName(), seq.Add(1))))
		}
		if object.GetResourceVersion() == "" {
			object.SetResourceVersion("1")
		}
		return false, nil, nil
	})
}

func batchApplyBody(creates []string, updateName, title, updateRV string) string {
	objects := make([]map[string]any, 0, len(creates)+1)
	for _, name := range creates {
		objects = append(objects, map[string]any{
			"apiVersion": "desktop.kos.tsic.top/v1",
			"kind":       "DesktopEntry",
			"metadata":   map[string]any{"name": name, "namespace": applyNamespace},
			"spec":       map[string]any{"title": "Mail", "owner": "owner"},
		})
	}
	if updateName != "" {
		meta := map[string]any{"name": updateName, "namespace": applyNamespace}
		if updateRV != "" {
			meta["resourceVersion"] = updateRV
		}
		objects = append(objects, map[string]any{
			"apiVersion": "desktop.kos.tsic.top/v1",
			"kind":       "DesktopEntry",
			"metadata":   meta,
			"spec":       map[string]any{"title": title, "owner": "owner"},
		})
	}
	body, _ := json.Marshal(map[string]any{"objects": objects})
	return string(body)
}

type batchPlanWire struct {
	Accepted bool `json:"accepted"`
	Plan     struct {
		Create []struct {
			Ref struct {
				Name string `json:"name"`
			} `json:"ref"`
		} `json:"create"`
		Update []struct {
			Ref struct {
				Name string `json:"name"`
			} `json:"ref"`
			ResultPath string `json:"resultPath"`
		} `json:"update"`
		Delete []struct {
			Ref struct {
				Name string `json:"name"`
			} `json:"ref"`
			ResultPath string `json:"resultPath"`
		} `json:"delete"`
	} `json:"plan"`
}

type errorWire struct {
	Error struct {
		Code               string `json:"code"`
		Stage              string `json:"stage"`
		SideEffects        string `json:"sideEffects"`
		Retryable          bool   `json:"retryable"`
		RequiresUserAction bool   `json:"requiresUserAction"`
	} `json:"error"`
}

func decodeErrorWire(t *testing.T, response *httptest.ResponseRecorder) (errorWire, map[string]any) {
	t.Helper()
	var envelope errorWire
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error envelope %q: %v", response.Body.String(), err)
	}
	var raw map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode raw error envelope: %v", err)
	}
	return envelope, raw
}

func requireCleanupPending(t *testing.T, response *httptest.ResponseRecorder) {
	t.Helper()
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d (%s), want 503 cleanup pending", response.Code, response.Body.String())
	}
	envelope, raw := decodeErrorWire(t, response)
	if envelope.Error.Code != controlplane.CodeDesktopEntryBatchPrepareCleanupPending ||
		envelope.Error.Stage != string(controlplane.StageApply) ||
		envelope.Error.SideEffects != string(controlplane.SideEffectsUnknown) ||
		!envelope.Error.Retryable || envelope.Error.RequiresUserAction {
		t.Fatalf("error envelope = %+v, want cleanup pending unknown envelope", envelope.Error)
	}
	if errorBody, ok := raw["error"].(map[string]any); ok {
		if _, hasObject := errorBody["object"]; hasObject {
			t.Fatalf("cleanup pending error exposed an object: %v", errorBody)
		}
	}
}

func requireAcceptanceUnknown(t *testing.T, response *httptest.ResponseRecorder) {
	t.Helper()
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d (%s), want 503 acceptance unknown", response.Code, response.Body.String())
	}
	envelope, _ := decodeErrorWire(t, response)
	if envelope.Error.Code != controlplane.CodeDesktopEntryWriteAcceptanceUnknown ||
		envelope.Error.Stage != string(controlplane.StageApply) ||
		envelope.Error.SideEffects != string(controlplane.SideEffectsUnknown) ||
		!envelope.Error.Retryable || envelope.Error.RequiresUserAction {
		t.Fatalf("error envelope = %+v, want acceptance unknown envelope", envelope.Error)
	}
}

func createCompetingEntry(t *testing.T, h *applyFenceHarness, name, uid string) {
	t.Helper()
	competitor := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": name, "namespace": applyNamespace,
			"uid": uid, "resourceVersion": "1",
		},
		"spec": map[string]any{"title": "Taken", "owner": "owner"},
	}}
	if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Create(h.ctx, competitor, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create competing entry %s: %v", name, err)
	}
}

func (h *applyFenceHarness) batches() []legacyremoval.UserWriteBatchRecord {
	h.t.Helper()
	rows, err := h.db.QueryContext(h.ctx, `SELECT key FROM legacy_removal_admitted_batches ORDER BY key`)
	if err != nil {
		h.t.Fatalf("list admitted batches: %v", err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			h.t.Fatalf("scan admitted batch key: %v", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("read admitted batch keys: %v", err)
	}
	batches := make([]legacyremoval.UserWriteBatchRecord, 0, len(keys))
	for _, key := range keys {
		batch, found, err := h.store.GetUserWriteBatch(h.ctx, key)
		if err != nil || !found {
			h.t.Fatalf("read admitted batch %s = (%v, %v)", key, found, err)
		}
		batches = append(batches, batch)
	}
	return batches
}

func (h *applyFenceHarness) cleanupFields(name string) (string, int64) {
	h.t.Helper()
	var state string
	var generation int64
	err := h.db.QueryRowContext(h.ctx, `SELECT cleanup_state, cleanup_dispatch_generation
		FROM legacy_removal_admitted_writes WHERE object_name = ?`, name).Scan(&state, &generation)
	if err != nil {
		h.t.Fatalf("read cleanup fields for %s: %v", name, err)
	}
	return state, generation
}

func seedBatchUpdateTarget(t *testing.T, h *applyFenceHarness, name string) string {
	t.Helper()
	seed := h.singleCreate(name, "")
	if seed.Code != http.StatusAccepted {
		t.Fatalf("seed update target = %d (%s), want 202", seed.Code, seed.Body.String())
	}
	waitForApplyTest(t, "the seeded update target to settle", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 1
	})
	target, err := h.entry(name)
	if err != nil {
		t.Fatalf("read seeded update target: %v", err)
	}
	return target.GetResourceVersion()
}

// TestApplyFence__BatchPrepareRefusalCleanupPendingAndRelease covers
// KOSD-C-104 batch prepare cleanup: a confirmed refusal of the second item
// blocks publication, keeps the first placeholder until a compensating delete
// is verified, keeps the drain blocked, and re-admits with a fresh UID only
// after release.
func TestApplyFence__BatchPrepareRefusalCleanupPendingAndRelease(t *testing.T) {
	h := newApplyFenceHarness(t)
	installUniqueUIDs(h)

	seed := h.singleCreate("entry-batch-update", "")
	if seed.Code != http.StatusAccepted {
		t.Fatalf("seed update target = %d (%s), want 202", seed.Code, seed.Body.String())
	}
	waitForApplyTest(t, "the seeded update target to settle", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 1
	})
	target, err := h.entry("entry-batch-update")
	if err != nil {
		t.Fatalf("read seeded update target: %v", err)
	}
	targetRV := target.GetResourceVersion()
	seedCreates := h.proxy.createsHandled()
	seedUpdates := h.proxy.updatesHandled()

	var competitorOnce sync.Once
	h.proxy.mu.Lock()
	h.proxy.blockDelete = true
	h.proxy.deleteEntered = make(chan struct{})
	h.proxy.deleteRelease = make(chan struct{})
	h.proxy.afterCreate = func() {
		competitorOnce.Do(func() {
			createCompetingEntry(t, h, "entry-batch-b", "uid-competitor-b")
		})
	}
	h.proxy.mu.Unlock()
	defer h.proxy.releaseBlockedDelete()

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstDone <- h.apply(body) }()
	select {
	case <-h.proxy.deleteEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("cleanup delete was never dispatched")
	}

	batches := h.batches()
	if len(batches) != 1 || batches[0].State != legacyremoval.BatchStatePrepareFailed || !batches[0].PublishBlocked {
		t.Fatalf("batches while cleanup is pending = %+v, want one blocked prepare failure", batches)
	}
	first, err := h.entry("entry-batch-a")
	if err != nil {
		t.Fatalf("read first placeholder: %v", err)
	}
	firstUID := first.GetUID()
	if first.GetLabels()[controlplane.PlaceholderLabel] == "" {
		t.Fatalf("first created object is not a placeholder: %v", first.GetLabels())
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("competing second item was not preserved: %v", err)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("placeholder create calls = %d, want %d", creates, seedCreates+2)
	}
	if updates := h.proxy.updatesHandled(); updates != seedUpdates {
		t.Fatalf("formal update calls while prepare failed = %d, want %d", updates, seedUpdates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 0 {
		t.Fatalf("cleanup delete calls before release = %d, want 0", deletes)
	}

	pendingRetry := h.apply(body)
	requireCleanupPending(t, pendingRetry)
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("retry dispatched another placeholder create: %d calls", creates)
	}
	if writes := h.pending(); len(writes) != 2 {
		t.Fatalf("pending admitted writes = %d, want the placeholder and the pending update member", len(writes))
	}

	verdict, err := h.gate.BeginRound(h.ctx, applyNamespace)
	if err != nil || verdict.State != legacyremoval.GatePending {
		t.Fatalf("drain while cleanup pending = (%+v, %v), want pending", verdict, err)
	}
	fence, found, err := h.store.FenceFor(h.ctx, applyInstallUID, applyNamespace)
	if err != nil || !found || fence.State != legacyremoval.FenceClosedDraining {
		t.Fatalf("fence while cleanup pending = (%+v, %v), want closed_draining", fence, err)
	}
	requireCleanupPending(t, h.apply(body))

	h.proxy.releaseBlockedDelete()
	var firstResponse *httptest.ResponseRecorder
	select {
	case firstResponse = <-firstDone:
	case <-time.After(3 * time.Second):
		t.Fatal("first apply did not finish after cleanup release")
	}
	if firstResponse.Code != http.StatusConflict {
		t.Fatalf("settled prepare failure status = %d (%s), want 409 conflict", firstResponse.Code, firstResponse.Body.String())
	}
	envelope, _ := decodeErrorWire(t, firstResponse)
	if envelope.Error.Code != controlplane.CodeConflict || envelope.Error.SideEffects != string(controlplane.SideEffectsNone) {
		t.Fatalf("settled refusal = %+v, want conflict with no side effects", envelope.Error)
	}
	if _, err := h.entry("entry-batch-a"); !apierrors.IsNotFound(err) {
		t.Fatalf("original placeholder after cleanup = %v, want not found", err)
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("competing second item was removed by cleanup: %v", err)
	}
	updated, err := h.entry("entry-batch-update")
	if err != nil {
		t.Fatalf("read update target after failed prepare: %v", err)
	}
	if got := updated.Object["spec"].(map[string]any)["title"]; got != "Mail" {
		t.Fatalf("update target title = %v, want unchanged Mail", got)
	}
	if batches := h.batches(); len(batches) != 0 {
		t.Fatalf("released batches = %+v, want none", batches)
	}

	closedRetry := h.apply(body)
	if closedRetry.Code != http.StatusServiceUnavailable {
		t.Fatalf("retry while fence closed = %d (%s), want cutover pending", closedRetry.Code, closedRetry.Body.String())
	}
	closedEnvelope, _ := decodeErrorWire(t, closedRetry)
	if closedEnvelope.Error.Code != controlplane.CodeDesktopEntryCutoverPending {
		t.Fatalf("retry while fence closed code = %s, want %s", closedEnvelope.Error.Code, controlplane.CodeDesktopEntryCutoverPending)
	}

	if err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Delete(h.ctx, "entry-batch-b", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove competing second item: %v", err)
	}
	passed := h.drainUntilPassed()
	if err := passed.Open(h.ctx); err != nil {
		t.Fatalf("open fence after drain: %v", err)
	}

	final := h.apply(body)
	if final.Code != http.StatusAccepted {
		t.Fatalf("retry after release = %d (%s), want 202", final.Code, final.Body.String())
	}
	waitForApplyTest(t, "the re-admitted batch to settle", func() bool {
		return len(h.pending()) == 0
	})
	recreated, err := h.entry("entry-batch-a")
	if err != nil {
		t.Fatalf("read re-admitted first placeholder: %v", err)
	}
	if recreated.GetUID() == firstUID {
		t.Fatalf("re-admitted first placeholder reused original UID %q", firstUID)
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("re-admitted second entry missing: %v", err)
	}
	updated, err = h.entry("entry-batch-update")
	if err != nil {
		t.Fatalf("read update target after re-admission: %v", err)
	}
	if got := updated.Object["spec"].(map[string]any)["title"]; got != "Updated" {
		t.Fatalf("update target title after re-admission = %v, want Updated", got)
	}
}

// TestApplyFence__BatchCleanupWaitsForDeleteEvidenceAndPreservesNewUID covers
// KOSD-C-104 batch prepare cleanup: a lost compensating-delete answer keeps
// cleanup pending; once the original dispatch evidence is readable, the
// original UID's disappearance settles cleanup without deleting a same-name
// object with another UID.
func TestApplyFence__BatchCleanupWaitsForDeleteEvidenceAndPreservesNewUID(t *testing.T) {
	h := newApplyFenceHarness(t)
	installUniqueUIDs(h)
	targetRV := seedBatchUpdateTarget(t, h, "entry-batch-update")
	seedCreates := h.proxy.createsHandled()

	var competitorOnce sync.Once
	h.proxy.mu.Lock()
	h.proxy.dropDeleteResponse = true
	h.proxy.afterCreate = func() {
		competitorOnce.Do(func() {
			createCompetingEntry(t, h, "entry-batch-b", "uid-competitor-b")
		})
	}
	h.proxy.mu.Unlock()

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	first := h.apply(body)
	requireCleanupPending(t, first)
	if _, err := h.entry("entry-batch-a"); !apierrors.IsNotFound(err) {
		t.Fatalf("placeholder after committed delete = %v, want not found", err)
	}
	state, generation := h.cleanupFields("entry-batch-a")
	if state != legacyremoval.BatchCleanupIntent || generation == 0 {
		t.Fatalf("cleanup fields = (%q, %d), want intent with a committed dispatch permit", state, generation)
	}
	if batches := h.batches(); len(batches) != 1 || batches[0].State != legacyremoval.BatchStatePrepareFailed {
		t.Fatalf("batch after lost delete answer = %+v, want blocked prepare failure", batches)
	}

	createCompetingEntry(t, h, "entry-batch-a", "uid-same-name-new")
	retry := h.apply(body)
	if retry.Code != http.StatusConflict {
		t.Fatalf("retry after recovered delete evidence = %d (%s), want 409 conflict", retry.Code, retry.Body.String())
	}
	envelope, _ := decodeErrorWire(t, retry)
	if envelope.Error.Code != controlplane.CodeConflict || envelope.Error.SideEffects != string(controlplane.SideEffectsNone) {
		t.Fatalf("settled refusal = %+v, want conflict with no side effects", envelope.Error)
	}
	replacement, err := h.entry("entry-batch-a")
	if err != nil {
		t.Fatalf("same-name new UID object was removed by cleanup: %v", err)
	}
	if string(replacement.GetUID()) != "uid-same-name-new" {
		t.Fatalf("same-name UID = %q, want the new object preserved", replacement.GetUID())
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("competing second item was not preserved: %v", err)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("create calls = %d, want %d", creates, seedCreates+2)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("delete calls = %d, want exactly the one compensating delete", deletes)
	}
	if batches := h.batches(); len(batches) != 0 {
		t.Fatalf("released batches = %+v, want none", batches)
	}
}

// TestApplyFence__BatchCleanupWaitsForOriginalUIDDisappearance covers
// KOSD-C-104 batch prepare cleanup: a same-dispatch delete receipt without the
// original UID's disappearance keeps cleanup pending and dispatch-free.
func TestApplyFence__BatchCleanupWaitsForOriginalUIDDisappearance(t *testing.T) {
	h := newApplyFenceHarness(t)
	installUniqueUIDs(h)
	targetRV := seedBatchUpdateTarget(t, h, "entry-batch-update")

	var suppressDelete atomic.Bool
	suppressDelete.Store(true)
	h.client.PrependReactor("delete", applyDesktopResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		if suppressDelete.Load() {
			return true, nil, nil
		}
		return false, nil, nil
	})

	var competitorOnce sync.Once
	h.proxy.mu.Lock()
	h.proxy.afterCreate = func() {
		competitorOnce.Do(func() {
			createCompetingEntry(t, h, "entry-batch-b", "uid-competitor-b")
		})
	}
	h.proxy.mu.Unlock()

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	requireCleanupPending(t, h.apply(body))
	placeholder, err := h.entry("entry-batch-a")
	if err != nil {
		t.Fatalf("placeholder vanished before readback: %v", err)
	}
	state, _ := h.cleanupFields("entry-batch-a")
	if state != legacyremoval.BatchCleanupDeleteConfirmed {
		t.Fatalf("cleanup state = %q, want delete_confirmed awaiting UID disappearance", state)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("delete calls = %d, want 1", deletes)
	}

	requireCleanupPending(t, h.apply(body))
	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("retry dispatched another delete: %d calls", deletes)
	}
	if _, err := h.entry("entry-batch-a"); err != nil {
		t.Fatalf("placeholder disappeared without verified delete: %v", err)
	}

	suppressDelete.Store(false)
	if err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Delete(h.ctx, placeholder.GetName(), metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove original placeholder: %v", err)
	}
	settled := h.apply(body)
	if settled.Code != http.StatusConflict {
		t.Fatalf("retry after UID disappearance = %d (%s), want 409 conflict", settled.Code, settled.Body.String())
	}
	envelope, _ := decodeErrorWire(t, settled)
	if envelope.Error.Code != controlplane.CodeConflict || envelope.Error.SideEffects != string(controlplane.SideEffectsNone) {
		t.Fatalf("settled refusal = %+v, want conflict with no side effects", envelope.Error)
	}
	if _, err := h.entry("entry-batch-a"); !apierrors.IsNotFound(err) {
		t.Fatalf("original placeholder after cleanup = %v, want not found", err)
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("competing second item was removed: %v", err)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("cleanup re-dispatched a delete after settlement: %d calls", deletes)
	}
}

// TestApplyFence__BatchCleanupDeleteNeverUsesNewResourceVersion covers
// KOSD-C-104 batch prepare cleanup: a precondition conflict on the original
// placeholder RV keeps cleanup blocked and never retries with the new RV.
func TestApplyFence__BatchCleanupDeleteNeverUsesNewResourceVersion(t *testing.T) {
	h := newApplyFenceHarness(t)
	installUniqueUIDs(h)
	targetRV := seedBatchUpdateTarget(t, h, "entry-batch-update")

	h.client.PrependReactor("delete", applyDesktopResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		deleteAction, ok := action.(k8stesting.DeleteAction)
		if !ok {
			return false, nil, nil
		}
		options := deleteAction.GetDeleteOptions()
		if options.Preconditions == nil || options.Preconditions.ResourceVersion == nil {
			return false, nil, nil
		}
		object, err := h.client.Tracker().Get(applyEntryGVR, applyNamespace, deleteAction.GetName())
		if err != nil {
			return false, nil, nil
		}
		current, ok := object.(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		if current.GetResourceVersion() != *options.Preconditions.ResourceVersion {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: applyDesktopGroup, Resource: applyDesktopResource},
				deleteAction.GetName(), errors.New("stale resourceVersion"))
		}
		return false, nil, nil
	})

	var mutateOnce sync.Once
	h.proxy.mu.Lock()
	h.proxy.afterCreate = func() {
		mutateOnce.Do(func() {
			createCompetingEntry(t, h, "entry-batch-b", "uid-competitor-b")
			placeholder, err := h.entry("entry-batch-a")
			if err != nil {
				t.Errorf("read placeholder to bump RV: %v", err)
				return
			}
			changed := placeholder.DeepCopy()
			changed.SetResourceVersion("2")
			changed.Object["spec"] = map[string]any{"title": "Edited"}
			if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Update(h.ctx, changed, metav1.UpdateOptions{}); err != nil {
				t.Errorf("bump placeholder RV: %v", err)
			}
		})
	}
	h.proxy.mu.Unlock()

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	requireCleanupPending(t, h.apply(body))
	requireCleanupPending(t, h.apply(body))

	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("delete calls = %d, want exactly one original-RV attempt", deletes)
	}
	versions := h.proxy.deleteResourceVersions()
	if len(versions) != 1 || versions[0] != "1" {
		t.Fatalf("cleanup delete resource versions = %v, want only the original placeholder RV 1", versions)
	}
	placeholder, err := h.entry("entry-batch-a")
	if err != nil {
		t.Fatalf("placeholder after precondition conflict: %v", err)
	}
	if placeholder.GetResourceVersion() != "2" {
		t.Fatalf("placeholder RV = %q, want unchanged 2", placeholder.GetResourceVersion())
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("competing second item was not preserved: %v", err)
	}
}

// TestApplyFence__BatchPublishLostAnswerReturnsOriginalPlan covers KOSD-C-104
// batch prepare cleanup: after the whole batch publishes and the 202 response
// is lost, an unreadable record answers acceptance-unknown and a readable retry
// returns the original references and result paths with no second admission.
func TestApplyFence__BatchPublishLostAnswerReturnsOriginalPlan(t *testing.T) {
	var fault *batchFaultAdmission
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		fault = newBatchFaultAdmission(inner)
		return fault
	})
	installUniqueUIDs(h)
	targetRV := seedBatchUpdateTarget(t, h, "entry-batch-update")
	seedCreates := h.proxy.createsHandled()
	seedOwnership := len(h.ownership.snapshot())

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	first := h.apply(body)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first batch apply = %d (%s), want 202", first.Code, first.Body.String())
	}
	var firstWire batchPlanWire
	if err := json.Unmarshal(first.Body.Bytes(), &firstWire); err != nil {
		t.Fatalf("decode first batch response: %v", err)
	}
	if len(firstWire.Plan.Create) != 2 || len(firstWire.Plan.Update) != 1 ||
		firstWire.Plan.Update[0].ResultPath == "" {
		t.Fatalf("first batch plan = %+v, want two creates and one update with a resultPath", firstWire.Plan)
	}

	waitForApplyTest(t, "the published batch to settle", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == seedOwnership+2
	})
	batches := h.batches()
	if len(batches) != 1 || batches[0].State != legacyremoval.BatchStateAccepted {
		t.Fatalf("batches after publication = %+v, want one accepted batch", batches)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("placeholder create calls = %d, want %d", creates, seedCreates+2)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 0 {
		t.Fatalf("compensating deletes after publication = %d, want 0", deletes)
	}

	fault.set(func(f *batchFaultAdmission) { f.failLookup = 1 })
	withheld := h.apply(body)
	requireAcceptanceUnknown(t, withheld)
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("withheld readback dispatched another create: %d calls", creates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 0 {
		t.Fatalf("withheld readback dispatched a delete: %d calls", deletes)
	}

	restored := h.apply(body)
	if restored.Code != http.StatusAccepted {
		t.Fatalf("restored retry = %d (%s), want original 202", restored.Code, restored.Body.String())
	}
	var restoredWire batchPlanWire
	if err := json.Unmarshal(restored.Body.Bytes(), &restoredWire); err != nil {
		t.Fatalf("decode restored batch response: %v", err)
	}
	var firstPlan, restoredPlan map[string]any
	_ = json.Unmarshal(first.Body.Bytes(), &firstPlan)
	_ = json.Unmarshal(restored.Body.Bytes(), &restoredPlan)
	if !reflect.DeepEqual(firstPlan["plan"], restoredPlan["plan"]) {
		t.Fatalf("restored plan = %v, want original %v", restoredPlan["plan"], firstPlan["plan"])
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("restored retry dispatched another create: %d calls", creates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 0 {
		t.Fatalf("restored retry dispatched a compensating delete: %d calls", deletes)
	}
	if batches := h.batches(); len(batches) != 1 || batches[0].State != legacyremoval.BatchStateAccepted {
		t.Fatalf("batches after restored retry = %+v, want the original accepted batch", batches)
	}

	result := h.resultGet(firstWire.Plan.Update[0].ResultPath)
	if result.Code != http.StatusOK {
		t.Fatalf("original update result GET = %d (%s), want 200", result.Code, result.Body.String())
	}
	var resultBody map[string]any
	_ = json.Unmarshal(result.Body.Bytes(), &resultBody)
	if resultBody["state"] != "succeeded" {
		t.Fatalf("original update result state = %v, want succeeded", resultBody["state"])
	}
}

// TestApplyFence__BatchPrepareFailureLostBeforePublishRecovers covers
// KOSD-C-104 batch prepare cleanup: a prepare failure that was not yet
// persisted recovers from its persisted member evidence, blocks publication,
// cleans up without a new placeholder or formal write, and returns the
// confirmed refusal only after cleanup is verified.
func TestApplyFence__BatchPrepareFailureLostBeforePublishRecovers(t *testing.T) {
	var fault *batchFaultAdmission
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		fault = newBatchFaultAdmission(inner)
		return fault
	})
	installUniqueUIDs(h)
	targetRV := seedBatchUpdateTarget(t, h, "entry-batch-update")
	seedCreates := h.proxy.createsHandled()
	seedUpdates := h.proxy.updatesHandled()

	var competitorOnce sync.Once
	h.proxy.mu.Lock()
	h.proxy.afterCreate = func() {
		competitorOnce.Do(func() {
			createCompetingEntry(t, h, "entry-batch-b", "uid-competitor-b")
		})
	}
	h.proxy.mu.Unlock()
	fault.set(func(f *batchFaultAdmission) { f.failFail = 1 })

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	first := h.apply(body)
	requireAcceptanceUnknown(t, first)
	if _, err := h.entry("entry-batch-a"); err != nil {
		t.Fatalf("first placeholder missing after lost prepare failure: %v", err)
	}
	batches := h.batches()
	if len(batches) != 1 || batches[0].State != legacyremoval.BatchStatePreparing || batches[0].PublishBlocked {
		t.Fatalf("batch after unpersisted prepare failure = %+v, want preparing and unblocked", batches)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("prepare create calls = %d, want %d", creates, seedCreates+2)
	}
	if updates := h.proxy.updatesHandled(); updates != seedUpdates {
		t.Fatalf("formal update calls during prepare = %d, want %d", updates, seedUpdates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 0 {
		t.Fatalf("cleanup deletes before failure persistence = %d, want 0", deletes)
	}

	fault.set(func(f *batchFaultAdmission) { f.failLookup = 1 })
	requireAcceptanceUnknown(t, h.apply(body))
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("withheld retry dispatched another create: %d calls", creates)
	}

	h.proxy.mu.Lock()
	h.proxy.dropDeleteResponse = true
	h.proxy.mu.Unlock()
	cleanup := h.apply(body)
	requireCleanupPending(t, cleanup)
	if _, err := h.entry("entry-batch-a"); !apierrors.IsNotFound(err) {
		t.Fatalf("placeholder after committed cleanup delete = %v, want not found", err)
	}
	if _, err := h.entry("entry-batch-b"); err != nil {
		t.Fatalf("competing second item was removed: %v", err)
	}
	batches = h.batches()
	if len(batches) != 1 || batches[0].State != legacyremoval.BatchStatePrepareFailed || !batches[0].PublishBlocked {
		t.Fatalf("batch after recovery = %+v, want one blocked prepare failure", batches)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("cleanup dispatched another create: %d calls", creates)
	}
	if updates := h.proxy.updatesHandled(); updates != seedUpdates {
		t.Fatalf("cleanup dispatched a formal update: %d calls", updates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("compensating delete calls = %d, want 1", deletes)
	}

	settled := h.apply(body)
	if settled.Code != http.StatusConflict {
		t.Fatalf("settled retry = %d (%s), want 409 conflict", settled.Code, settled.Body.String())
	}
	envelope, _ := decodeErrorWire(t, settled)
	if envelope.Error.Code != controlplane.CodeConflict || envelope.Error.SideEffects != string(controlplane.SideEffectsNone) {
		t.Fatalf("settled refusal = %+v, want conflict with no side effects", envelope.Error)
	}
	if batches := h.batches(); len(batches) != 0 {
		t.Fatalf("batches after cleanup release = %+v, want none", batches)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("settled retry dispatched another create: %d calls", creates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 1 {
		t.Fatalf("settled retry dispatched another delete: %d calls", deletes)
	}
}

// TestApplyFence__BatchPublishCommitLostBeforeAcceptancePublishesOnRetry covers
// KOSD-C-104: when the whole-batch publish commit cannot be confirmed, the
// batch stays preparing and a same-bound retry drives the original placement
// to publication without a second placeholder or formal write.
func TestApplyFence__BatchPublishCommitLostBeforeAcceptancePublishesOnRetry(t *testing.T) {
	var fault *batchFaultAdmission
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		fault = newBatchFaultAdmission(inner)
		return fault
	})
	installUniqueUIDs(h)
	targetRV := seedBatchUpdateTarget(t, h, "entry-batch-update")
	seedCreates := h.proxy.createsHandled()
	seedUpdates := h.proxy.updatesHandled()
	fault.set(func(f *batchFaultAdmission) { f.failPublish = 1 })

	body := batchApplyBody([]string{"entry-batch-a", "entry-batch-b"}, "entry-batch-update", "Updated", targetRV)
	first := h.apply(body)
	requireAcceptanceUnknown(t, first)
	batches := h.batches()
	if len(batches) != 1 || batches[0].State != legacyremoval.BatchStatePreparing || batches[0].PublishBlocked {
		t.Fatalf("batch after lost publish commit = %+v, want preparing and unblocked", batches)
	}
	for _, name := range []string{"entry-batch-a", "entry-batch-b"} {
		object, err := h.entry(name)
		if err != nil {
			t.Fatalf("original placeholder %s missing after lost publish commit: %v", name, err)
		}
		if object.GetLabels()[controlplane.PlaceholderLabel] == "" {
			t.Fatalf("%s is not a placeholder while publication is unconfirmed: %v", name, object.GetLabels())
		}
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("prepare create calls = %d, want %d", creates, seedCreates+2)
	}
	if updates := h.proxy.updatesHandled(); updates != seedUpdates {
		t.Fatalf("formal update calls before publication = %d, want %d", updates, seedUpdates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 0 {
		t.Fatalf("compensating deletes before publication = %d, want 0", deletes)
	}

	retry := h.apply(body)
	if retry.Code != http.StatusAccepted {
		t.Fatalf("retry after publish commit = %d (%s), want 202", retry.Code, retry.Body.String())
	}
	waitForApplyTest(t, "the accepted batch to settle", func() bool {
		return len(h.pending()) == 0
	})
	if batches := h.batches(); len(batches) != 1 || batches[0].State != legacyremoval.BatchStateAccepted {
		t.Fatalf("batches after retry = %+v, want one accepted batch", batches)
	}
	if creates := h.proxy.createsHandled(); creates != seedCreates+2 {
		t.Fatalf("retry dispatched another placeholder create: %d calls", creates)
	}
	for _, name := range []string{"entry-batch-a", "entry-batch-b"} {
		object, err := h.entry(name)
		if err != nil {
			t.Fatalf("published entry %s missing: %v", name, err)
		}
		if object.GetLabels()[controlplane.PlaceholderLabel] != "" {
			t.Fatalf("published entry %s is still a placeholder: %v", name, object.GetLabels())
		}
	}
	updated, err := h.entry("entry-batch-update")
	if err != nil {
		t.Fatalf("read updated target: %v", err)
	}
	if got := updated.Object["spec"].(map[string]any)["title"]; got != "Updated" {
		t.Fatalf("updated title = %v, want Updated", got)
	}
}

// TestApplyFence__OpenFenceReconcileProjectsResult covers KOSD-C-128 /
// KOSD-C-105: after a same-dispatch success is readable but the terminal
// result is not yet projected, one resident reconcile round under an open
// fence projects the original result path to succeeded without resubmitting.
// Disabling only the open-branch recovery advance leaves the same assertion
// (state=succeeded) failing because the result stays accepted.
func TestApplyFence__OpenFenceReconcileProjectsResult(t *testing.T) {
	reconcile := func(t *testing.T, disableAdvance bool) string {
		t.Helper()
		h := newApplyFenceHarness(t)
		installUniqueUIDs(h)
		seed := h.singleCreate("entry-open-fence", "")
		if seed.Code != http.StatusAccepted {
			t.Fatalf("seed create = %d (%s), want 202", seed.Code, seed.Body.String())
		}
		waitForApplyTest(t, "the seed entry to settle", func() bool {
			return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 1
		})
		current, err := h.entry("entry-open-fence")
		if err != nil {
			t.Fatalf("read seed entry: %v", err)
		}
		updatesBefore := h.proxy.updatesHandled()

		h.proxy.mu.Lock()
		h.proxy.dropUpdateResponse = true
		h.proxy.mu.Unlock()
		response := h.singleUpdate("entry-open-fence", "Updated", current.GetResourceVersion())
		if response.Code != http.StatusAccepted {
			t.Fatalf("single update = %d (%s), want 202 with an original result path", response.Code, response.Body.String())
		}
		var accepted struct {
			ResultPath string `json:"resultPath"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &accepted); err != nil || accepted.ResultPath == "" {
			t.Fatalf("decode update response %q: %v (resultPath %q)", response.Body.String(), err, accepted.ResultPath)
		}
		before := h.resultGet(accepted.ResultPath)
		if before.Code != http.StatusOK {
			t.Fatalf("result GET before restart = %d (%s), want 200 accepted", before.Code, before.Body.String())
		}
		var beforeBody map[string]any
		_ = json.Unmarshal(before.Body.Bytes(), &beforeBody)
		if beforeBody["state"] != "accepted" {
			t.Fatalf("result state before reconcile = %v, want accepted", beforeBody["state"])
		}

		h.restartControlPlane(t)
		fence, found, err := h.store.FenceFor(h.ctx, applyInstallUID, applyNamespace)
		if err != nil || !found || fence.State != legacyremoval.FenceOpen {
			t.Fatalf("fence after restart = (%+v, %v), want open", fence, err)
		}
		reached := make(chan struct{}, 1)
		if disableAdvance {
			h.gate.RecoverWrites = func(context.Context, legacyremoval.AdmittedWrite) (bool, error) {
				select {
				case reached <- struct{}{}:
				default:
				}
				return false, nil
			}
		}

		driveCtx, cancel := context.WithCancel(h.ctx)
		done := make(chan struct{})
		go func() {
			h.gate.Drive(driveCtx, func(context.Context) ([]string, error) {
				return []string{applyNamespace}, nil
			}, time.Hour)
			close(done)
		}()
		if disableAdvance {
			select {
			case <-reached:
			case <-time.After(3 * time.Second):
				cancel()
				t.Fatal("open-fence reconcile branch never invoked recovery")
			}
			cancel()
		} else {
			waitForApplyTest(t, "the open-fence reconcile round to settle", func() bool {
				return len(h.pending()) == 0
			})
			cancel()
		}
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("controlled reconcile round did not end")
		}

		after := h.resultGet(accepted.ResultPath)
		if after.Code != http.StatusOK {
			t.Fatalf("result GET after reconcile round = %d (%s), want 200", after.Code, after.Body.String())
		}
		var afterBody map[string]any
		_ = json.Unmarshal(after.Body.Bytes(), &afterBody)
		if updates := h.proxy.updatesHandled(); updates != updatesBefore+1 {
			t.Fatalf("storage update calls = %d, want %d (no resubmission)", updates, updatesBefore+1)
		}
		return fmt.Sprint(afterBody["state"])
	}

	assertSucceeded := func(fail func(string, ...any), state string) {
		if state != "succeeded" {
			fail("open-fence reconcile result state = %q, want succeeded", state)
		}
	}
	assertSucceeded(t.Fatalf, reconcile(t, false))
	var isolationFailure string
	assertSucceeded(func(format string, args ...any) {
		isolationFailure = fmt.Sprintf(format, args...)
	}, reconcile(t, true))
	if isolationFailure == "" {
		t.Fatal("disabled-recovery control passed the succeeded assertion, want failure on accepted")
	}
	if !strings.Contains(isolationFailure, `state = "accepted"`) {
		t.Fatalf("disabled-recovery control failed a different assertion: %s", isolationFailure)
	}
	t.Logf("disabled-recovery control failed the same state assertion: %s", isolationFailure)
}

func seedOwnedEntry(t *testing.T, h *applyFenceHarness, name, uid string) {
	t.Helper()
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": name, "namespace": applyNamespace, "uid": uid,
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "owner",
			},
		},
		"spec": map[string]any{"title": "Mail", "owner": "owner"},
	}}
	if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Create(h.ctx, object, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed owned entry %s: %v", name, err)
	}
}

// TestApplyFence__ScopeDeleteBatchRetryKeepsOriginalPlan covers KOSD-C-105 /
// KOSD-C-109: a pure-scope DesktopEntry delete batch keeps its original delete
// references and result paths when the collection changes and the readback is
// temporarily unavailable, without re-planning or deleting newly owned items.
func TestApplyFence__ScopeDeleteBatchRetryKeepsOriginalPlan(t *testing.T) {
	var fault *batchFaultAdmission
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		fault = newBatchFaultAdmission(inner)
		return fault
	})
	installUniqueUIDs(h)
	seedOwnedEntry(t, h, "entry-scope-a", "uid-scope-a")
	seedOwnedEntry(t, h, "entry-scope-b", "uid-scope-b")
	seedOwnedEntry(t, h, "entry-scope-keep", "uid-scope-keep")

	body := `{"scope":{"ownerUID":"owner"},"objects":[` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
		`"metadata":{"name":"entry-scope-keep","namespace":"kos-system",` +
		`"labels":{"managed-by":"kosd","owner-uid":"owner"}},` +
		`"spec":{"title":"Mail","owner":"owner"}}]}`
	first := h.apply(body)
	if first.Code != http.StatusAccepted {
		t.Fatalf("scope delete apply = %d (%s), want 202", first.Code, first.Body.String())
	}
	var firstWire batchPlanWire
	if err := json.Unmarshal(first.Body.Bytes(), &firstWire); err != nil {
		t.Fatalf("decode scope delete response: %v", err)
	}
	if len(firstWire.Plan.Delete) != 2 || len(firstWire.Plan.Create) != 0 || len(firstWire.Plan.Update) != 0 {
		t.Fatalf("scope delete plan = %+v, want exactly two deletes", firstWire.Plan)
	}
	originalPaths := map[string]string{}
	for _, item := range firstWire.Plan.Delete {
		originalPaths[item.Ref.Name] = item.ResultPath
	}
	if _, kept := originalPaths["entry-scope-keep"]; kept {
		t.Fatalf("scope delete plan deleted the desired kept object: %v", originalPaths)
	}
	waitForApplyTest(t, "the scope delete batch to settle", func() bool {
		return len(h.pending()) == 0
	})
	for _, name := range []string{"entry-scope-a", "entry-scope-b"} {
		if _, err := h.entry(name); !apierrors.IsNotFound(err) {
			t.Fatalf("original scope item %s after delete = %v, want not found", name, err)
		}
	}
	if _, err := h.entry("entry-scope-keep"); err != nil {
		t.Fatalf("kept scope item was deleted: %v", err)
	}

	seedOwnedEntry(t, h, "entry-scope-c", "uid-scope-c")
	fault.set(func(f *batchFaultAdmission) { f.failLookup = 1 })
	requireAcceptanceUnknown(t, h.apply(body))
	if _, err := h.entry("entry-scope-c"); err != nil {
		t.Fatalf("newly owned item was deleted while readback was unavailable: %v", err)
	}

	restored := h.apply(body)
	if restored.Code != http.StatusAccepted {
		t.Fatalf("restored scope retry = %d (%s), want original 202", restored.Code, restored.Body.String())
	}
	var restoredWire batchPlanWire
	if err := json.Unmarshal(restored.Body.Bytes(), &restoredWire); err != nil {
		t.Fatalf("decode restored scope response: %v", err)
	}
	if len(restoredWire.Plan.Delete) != 2 {
		t.Fatalf("restored scope plan = %+v, want the original two deletes", restoredWire.Plan)
	}
	for _, item := range restoredWire.Plan.Delete {
		if originalPaths[item.Ref.Name] != item.ResultPath || item.Ref.Name == "entry-scope-c" {
			t.Fatalf("restored scope delete item = %+v, want original ref and resultPath %q", item, originalPaths[item.Ref.Name])
		}
	}
	if _, err := h.entry("entry-scope-c"); err != nil {
		t.Fatalf("newly owned item was deleted by the original batch retry: %v", err)
	}
	if creates := h.proxy.createsHandled(); creates != 0 {
		t.Fatalf("scope delete batch dispatched %d creates, want 0", creates)
	}
	if deletes := h.proxy.deletesHandled(); deletes != 2 {
		t.Fatalf("scope delete batch dispatched %d deletes, want the original 2", deletes)
	}
	if batches := h.batches(); len(batches) != 1 || batches[0].State != legacyremoval.BatchStateAccepted {
		t.Fatalf("batches after scope retry = %+v, want one accepted batch", batches)
	}
	for name, path := range originalPaths {
		result := h.resultGet(path)
		if result.Code != http.StatusOK {
			t.Fatalf("original result GET for %s = %d (%s), want 200", name, result.Code, result.Body.String())
		}
		var resultBody map[string]any
		_ = json.Unmarshal(result.Body.Bytes(), &resultBody)
		if resultBody["state"] != "succeeded" {
			t.Fatalf("original result state for %s = %v, want succeeded", name, resultBody["state"])
		}
	}
}
