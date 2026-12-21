package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/write"
)

// seedConfirmedPlaceholder writes the exact persisted state of a staged create
// whose placeholder the executor confirmed and the control plane then lost
// before formalization (KOSD-C-105, KOSD-C-128).
func seedConfirmedPlaceholder(t *testing.T, h *applyFenceHarness, name, identity string) *legacyremoval.UserWriteLease {
	t.Helper()
	desired := map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name":      name,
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
		Kind: applyDesktopKind, Resource: applyDesktopResource, Name: name,
		RecoveryPlan: string(plan), Staged: true,
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("seed admitted write = (%v, %v, %v), want a lease", lease, admitted, err)
	}
	placeholder := map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": name, "namespace": applyNamespace,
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
		Namespace: applyNamespace, Name: name,
	}
	if failure := submitRegistered(t, h.execClient, h.ctx, controlplane.ExtensionWrite{
		Verb: controlplane.VerbCreate, Type: entryType, Ref: entryRef,
		Extension: "kos-dashboard", InstallUID: applyInstallUID, Declaration: "sha256:abc",
		Object: placeholder, WriteID: createWriteID,
		AccountID: "account-1", Username: "owner", Role: string(write.RoleOwner),
		SessionHash: applySessionHash(),
	}); failure != nil {
		t.Fatalf("create placeholder through the executor: %v", failure.Message)
	}
	created, err := h.entry(name)
	if err != nil {
		t.Fatalf("read created placeholder: %v", err)
	}
	if ok, err := lease.ConfirmPlaceholder(h.ctx, createWriteID, string(created.GetUID()), created.GetResourceVersion()); err != nil || !ok {
		t.Fatalf("confirm placeholder = (%v, %v)", ok, err)
	}
	return lease
}

// TestApplyFence__ReplacedPlaceholderUIDIsNeverFormalized covers KOSD-C-105:
// a same-name object with another UID never confirms, formalizes, records
// ownership or settles; the original placeholder remains recoverable.
func TestApplyFence__ReplacedPlaceholderUIDIsNeverFormalized(t *testing.T) {
	h := newApplyFenceHarness(t)
	identity := "plan-uid-replacement"
	lease := seedConfirmedPlaceholder(t, h, "entry-replaced", identity)
	original, err := h.entry("entry-replaced")
	if err != nil {
		t.Fatalf("read original placeholder: %v", err)
	}
	originalUID := original.GetUID()
	originalRV := original.GetResourceVersion()

	if err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Delete(h.ctx, "entry-replaced", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove original placeholder: %v", err)
	}
	replacement := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-replaced", "namespace": applyNamespace,
			"uid": "uid-replacement", "resourceVersion": "9",
			"labels": map[string]any{
				controlplane.PlaceholderLabel:     "true",
				controlplane.PlaceholderPlanLabel: identity,
			},
		},
		"spec": map[string]any{"title": "Mail", "owner": "owner"},
	}}
	if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Create(h.ctx, replacement, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create replaced object: %v", err)
	}

	pending := h.pending()
	if len(pending) != 1 || pending[0].ID != lease.ID() {
		t.Fatalf("pending writes = %+v, want the original lease", pending)
	}
	settled, err := h.domain.RecoverAdmittedWrite(h.ctx, controlplaneUserWriteRecord(pending[0]))
	if err != nil {
		t.Fatalf("recover with replaced UID: %v", err)
	}
	if settled {
		t.Fatal("recovery settled a write whose placeholder UID was replaced")
	}
	if updates := h.proxy.updatesHandled(); updates != 0 {
		t.Fatalf("formalization updates handled = %d, want 0 for a replaced UID", updates)
	}
	if evidence := h.ownership.snapshot(); len(evidence) != 0 {
		t.Fatalf("ownership evidence = %+v, want none for a replaced UID", evidence)
	}
	if len(h.pending()) != 1 {
		t.Fatalf("pending writes after refused recovery = %+v, want the original lease", h.pending())
	}

	// Restoring the admitted placeholder UID lets the exact original stage
	// machine formalize once and settle only the original lease.
	if err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Delete(h.ctx, "entry-replaced", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove replacement object: %v", err)
	}
	restored := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-replaced", "namespace": applyNamespace,
			"uid": string(originalUID), "resourceVersion": originalRV,
			"labels": map[string]any{
				controlplane.PlaceholderLabel:     "true",
				controlplane.PlaceholderPlanLabel: identity,
			},
		},
		"spec": map[string]any{},
	}}
	if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Create(h.ctx, restored, metav1.CreateOptions{}); err != nil {
		t.Fatalf("restore original placeholder: %v", err)
	}
	pending = h.pending()
	if len(pending) != 1 {
		t.Fatalf("pending writes before recovery = %+v, want one", pending)
	}
	if settled, err := h.domain.RecoverAdmittedWrite(h.ctx, controlplaneUserWriteRecord(pending[0])); err != nil || !settled {
		t.Fatalf("recover after restoring UID = (%v, %v), want settled", settled, err)
	}
	if updates := h.proxy.updatesHandled(); updates != 1 {
		t.Fatalf("formalization updates handled = %d, want exactly 1", updates)
	}
	if remaining := h.pending(); len(remaining) != 0 {
		t.Fatalf("pending writes after recovery = %+v, want none", remaining)
	}
	if evidence := h.ownership.snapshot(); len(evidence) != 1 || evidence[0].ObjectUID != string(originalUID) {
		t.Fatalf("ownership evidence = %+v, want one record for %q", evidence, originalUID)
	}
	finished := h.finishedWriteIDs()
	if len(finished) != 1 || finished[0] != lease.ID() {
		t.Fatalf("finished admitted writes = %v, want only %q", finished, lease.ID())
	}
}

type applyFailIntentFaultAdmission struct {
	controlplane.UserWriteAdmission
	once *atomic.Bool
}

func (a applyFailIntentFaultAdmission) BeginUserWrite(ctx context.Context, installUID, namespace string, descriptor controlplane.UserWriteDescriptor) (controlplane.UserWriteLease, bool, error) {
	lease, admitted, err := a.UserWriteAdmission.BeginUserWrite(ctx, installUID, namespace, descriptor)
	if lease == nil || !admitted || err != nil {
		return lease, admitted, err
	}
	return applyFailIntentFaultLease{permitForwardingLease: permitForwardingLease{UserWriteLease: lease}, once: a.once}, admitted, nil
}

type applyFailIntentFaultLease struct {
	permitForwardingLease
	once *atomic.Bool
}

// PrepareFailure persists failed_intent and then reports a process exit, so
// the failure annotation has not been projected yet (KOSD-C-105).
func (l applyFailIntentFaultLease) PrepareFailure(ctx context.Context, stage, writeID, code, message, resultID, targetUID, targetRV string) (bool, error) {
	ok, err := l.UserWriteLease.PrepareFailure(ctx, stage, writeID, code, message, resultID, targetUID, targetRV)
	if err != nil || !ok {
		return ok, err
	}
	if l.once != nil && l.once.CompareAndSwap(true, false) {
		return false, errors.New("simulated process exit after persisting failure_intent")
	}
	return true, nil
}

// TestApplyFence__FailureIntentProjectsBeforeSettlement covers KOSD-C-105:
// a persisted failure_intent without a readable annotation does not settle;
// recovery projects the one failure result and finishes only after readback.
func TestApplyFence__FailureIntentProjectsBeforeSettlement(t *testing.T) {
	var failOnce atomic.Bool
	failOnce.Store(true)
	h := newApplyFenceHarnessWith(t, func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		return applyFailIntentFaultAdmission{UserWriteAdmission: inner, once: &failOnce}
	})
	h.client.PrependReactor("update", applyDesktopResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).GetName()
		return true, nil, apierrors.NewConflict(
			schema.GroupResource{Group: applyDesktopGroup, Resource: applyDesktopResource}, name,
			errors.New("stale resourceVersion"))
	})

	response := h.singleCreate("entry-fail-intent", "")
	if response.Code != http.StatusAccepted {
		t.Fatalf("create status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the persisted failure_intent without a projection", func() bool {
		writes := h.pending()
		return !failOnce.Load() && len(writes) == 1 &&
			writes[0].Stage == controlplane.UserWriteStageFailedIntent &&
			writes[0].FailureResultID != ""
	})
	if failures := h.proxy.failures(); failures != 0 {
		t.Fatalf("failure results before projection = %d, want 0", failures)
	}
	pending := h.pending()
	object, err := h.entry("entry-fail-intent")
	if err != nil {
		t.Fatalf("read placeholder: %v", err)
	}
	if object.GetAnnotations()[controlplane.WriteFailureAnnotation] != "" {
		t.Fatalf("placeholder already has a failure annotation before projection: %v", object.GetAnnotations())
	}
	if len(h.finishedWriteIDs()) != 0 {
		t.Fatalf("failed_intent already settled: %v", h.finishedWriteIDs())
	}

	settled, err := h.domain.RecoverAdmittedWrite(h.ctx, controlplaneUserWriteRecord(pending[0]))
	if err != nil || !settled {
		t.Fatalf("recover failed_intent = (%v, %v), want settled", settled, err)
	}
	object, err = h.entry("entry-fail-intent")
	if err != nil {
		t.Fatalf("read projected placeholder: %v", err)
	}
	if annotation := object.GetAnnotations()[controlplane.WriteFailureAnnotation]; annotation != controlplane.CodeConflict {
		t.Fatalf("failure annotation = %q, want %s", annotation, controlplane.CodeConflict)
	}
	if failures := h.proxy.failures(); failures != 1 {
		t.Fatalf("failure results after recovery = %d, want exactly 1", failures)
	}
	finished := h.finishedWriteIDs()
	if len(finished) != 1 || finished[0] != pending[0].ID {
		t.Fatalf("finished admitted writes = %v, want only %q", finished, pending[0].ID)
	}
}

type applyStopAfterAdmissionAdmission struct {
	controlplane.UserWriteAdmission
	calls map[string]*atomic.Int32
	mu    sync.Mutex
}

func (a *applyStopAfterAdmissionAdmission) BeginUserWrite(ctx context.Context, installUID, namespace string, descriptor controlplane.UserWriteDescriptor) (controlplane.UserWriteLease, bool, error) {
	lease, admitted, err := a.UserWriteAdmission.BeginUserWrite(ctx, installUID, namespace, descriptor)
	if lease == nil || !admitted || err != nil {
		return lease, admitted, err
	}
	a.mu.Lock()
	if a.calls == nil {
		a.calls = map[string]*atomic.Int32{}
	}
	counter := a.calls[lease.ID()]
	if counter == nil {
		counter = &atomic.Int32{}
		a.calls[lease.ID()] = counter
	}
	a.mu.Unlock()
	return applyStopAfterAdmissionLease{permitForwardingLease: permitForwardingLease{UserWriteLease: lease}, calls: counter}, admitted, nil
}

type applyStopAfterAdmissionLease struct {
	permitForwardingLease
	calls *atomic.Int32
}

func (l applyStopAfterAdmissionLease) Current(ctx context.Context) (controlplane.UserWriteRecord, bool, error) {
	if l.calls.Add(1) > 1 {
		return controlplane.UserWriteRecord{}, false, errors.New("simulated process exit before the first dispatch")
	}
	return l.UserWriteLease.Current(ctx)
}

// TestApplyFence__OpenFenceRestartResumesAcceptedWrite covers KOSD-C-128: an
// accepted write interrupted before its first dispatch is driven forward while
// the fence stays open, without closing the gate or a user retry.
func TestApplyFence__OpenFenceRestartResumesAcceptedWrite(t *testing.T) {
	h := newApplyFenceHarness(t)
	stop := &applyStopAfterAdmissionAdmission{}
	h.wrap = func(inner controlplane.UserWriteAdmission) controlplane.UserWriteAdmission {
		stop.UserWriteAdmission = inner
		return stop
	}
	h.domain.Close()
	h.domain = h.newControlPlane(t)
	h.gate.RecoverWrites = recoverAdmittedWrite(h.domain)

	response := h.singleCreate("entry-open-restart", "createMode=direct")
	if response.Code != http.StatusAccepted {
		t.Fatalf("create status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the accepted write to remain pending before dispatch", func() bool {
		writes := h.pending()
		return len(writes) == 1 && writes[0].Stage == controlplane.UserWriteStageDispatchIntent &&
			writes[0].StagePlan != ""
	})
	if creates := h.proxy.createsHandled(); creates != 0 {
		t.Fatalf("dispatched creates before restart = %d, want 0", creates)
	}

	// Restart the control plane without the fault wrapper and drive the open
	// fence: the pending write must progress without a close round.
	h.wrap = nil
	h.restartControlPlane(t)
	driveCtx, cancelDrive := context.WithCancel(h.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.gate.Drive(driveCtx, func(context.Context) ([]string, error) {
			return []string{applyNamespace}, nil
		}, 5*time.Millisecond)
	}()
	waitForApplyTest(t, "open-fence recovery to settle the accepted write", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 1
	})
	cancelDrive()
	<-done
	if creates := h.proxy.createsHandled(); creates != 1 {
		t.Fatalf("create dispatches after open-fence recovery = %d, want exactly 1", creates)
	}
	if queries := h.inventory.count(); queries != 0 {
		t.Fatalf("inventory queries under an open fence = %d, want 0 (no close round)", queries)
	}
	if finished := h.finishedWriteIDs(); len(finished) != 1 {
		t.Fatalf("finished admitted writes = %v, want exactly 1", finished)
	}
	object, err := h.entry("entry-open-restart")
	if err != nil {
		t.Fatalf("read created entry: %v", err)
	}
	if object.GetUID() == "" || object.GetLabels()[controlplane.PlaceholderLabel] != "" {
		t.Fatalf("created entry = %+v, want a formal object", object.Object)
	}
}

// TestApplyFence__DeleteStaysPendingWhileOriginalUIDRemains covers KOSD-C-105:
// a delete answer is not success until the original UID is authoritatively
// absent; once it disappears the original lease settles without a second
// delete dispatch.
func TestApplyFence__DeleteStaysPendingWhileOriginalUIDRemains(t *testing.T) {
	h := newApplyFenceHarness(t)
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-delete", "namespace": applyNamespace,
			"uid": "uid-entry-delete", "resourceVersion": "7",
		},
		"spec": map[string]any{"title": "Files", "owner": "owner"},
	}}
	if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Create(h.ctx, object, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed desktop entry: %v", err)
	}
	var attempts atomic.Int32
	var allowDelete atomic.Bool
	h.client.PrependReactor("delete", applyDesktopResource, func(k8stesting.Action) (bool, runtime.Object, error) {
		if allowDelete.Load() {
			return false, nil, nil
		}
		attempts.Add(1)
		return true, nil, nil
	})

	response := h.singleDelete("entry-delete", "7")
	if response.Code != http.StatusAccepted {
		t.Fatalf("delete status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitForApplyTest(t, "the delete to remain pending while the original UID exists", func() bool {
		writes := h.pending()
		return len(writes) == 1 && writes[0].Stage == controlplane.UserWriteStageDispatchIntent
	})
	if finished := h.finishedWriteIDs(); len(finished) != 0 {
		t.Fatalf("finished admitted writes while the original UID remains = %v, want none", finished)
	}
	if attempts.Load() != 1 {
		t.Fatalf("storage delete attempts = %d, want 1", attempts.Load())
	}

	allowDelete.Store(true)
	if err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Delete(h.ctx, "entry-delete", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove original object: %v", err)
	}
	pending := h.pending()
	if len(pending) != 1 {
		t.Fatalf("pending delete writes = %+v, want one", pending)
	}
	if settled, err := h.domain.RecoverAdmittedWrite(h.ctx, controlplaneUserWriteRecord(pending[0])); err != nil || !settled {
		t.Fatalf("recover delete after disappearance = (%v, %v), want settled", settled, err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("storage delete attempts after recovery = %d, want 1 (no resubmission)", attempts.Load())
	}
	finished := h.finishedWriteIDs()
	if len(finished) != 1 || finished[0] != pending[0].ID {
		t.Fatalf("finished admitted writes = %v, want only %q", finished, pending[0].ID)
	}
}

// TestApplyFence__ConcurrentDefaultAndDirectCreateCollide covers KOSD-C-13:
// a default placeholder create and a direct create of the same entry race on
// one create-mode-free binding; exactly one is admitted and one gets a
// confirmed conflict with no side effects.
func TestApplyFence__ConcurrentDefaultAndDirectCreateCollide(t *testing.T) {
	h := newApplyFenceHarness(t)
	start := make(chan struct{})
	responses := make([]*httptestResponse, 2)
	var wg sync.WaitGroup
	modes := []string{"", "createMode=direct"}
	for index, query := range modes {
		wg.Add(1)
		go func(index int, query string) {
			defer wg.Done()
			<-start
			recorder := h.singleCreate("entry-mode-race", query)
			responses[index] = &httptestResponse{code: recorder.Code, body: recorder.Body.String()}
		}(index, query)
	}
	close(start)
	wg.Wait()

	accepted, conflicts := 0, 0
	for _, response := range responses {
		switch response.code {
		case http.StatusAccepted:
			accepted++
		case http.StatusConflict:
			conflicts++
			var envelope struct {
				Error struct {
					Code        string `json:"code"`
					SideEffects string `json:"sideEffects"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(response.body), &envelope); err != nil {
				t.Fatalf("decode conflict body %q: %v", response.body, err)
			}
			if envelope.Error.Code != controlplane.CodeConflict ||
				envelope.Error.SideEffects != string(controlplane.SideEffectsNone) {
				t.Fatalf("mode conflict envelope = %+v, want conflict with no side effects", envelope.Error)
			}
		default:
			t.Fatalf("unexpected create status = %d (%s)", response.code, response.body)
		}
	}
	if accepted != 1 || conflicts != 1 {
		t.Fatalf("create-mode race accepted=%d conflicts=%d, want one of each", accepted, conflicts)
	}
	waitForApplyTest(t, "the admitted create to settle", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 1
	})
	if ids := h.allWriteIDs(); len(ids) != 1 {
		t.Fatalf("admitted write IDs = %v, want exactly one binding", ids)
	}
	if creates := h.proxy.createsHandled(); creates != 1 {
		t.Fatalf("executor creates = %d, want exactly one", creates)
	}
}

type httptestResponse struct {
	code int
	body string
}

// TestApplyFence__PerObjectLookupDoesNotReplanBatch covers KOSD-C-105: a batch
// retry that finds one object's original single-object admission reuses the
// original create reference instead of re-planning it as an update or delete.
// TestApplyFence__BatchRetryDoesNotBorrowSingleObjectAdmission covers
// KOSD-C-105 / KOSD-C-128: a new batch never borrows an existing single-object
// admission. It plans and admits its own items under its batch key, leaving
// the original single admission and its result reference untouched.
func TestApplyFence__BatchRetryDoesNotBorrowSingleObjectAdmission(t *testing.T) {
	h := newApplyFenceHarness(t)
	first := h.singleCreate("entry-resumed", "")
	if first.Code != http.StatusAccepted {
		t.Fatalf("single create status = %d (%s), want 202", first.Code, first.Body.String())
	}
	waitForApplyTest(t, "the single create to settle", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 1
	})

	current, err := h.entry("entry-resumed")
	if err != nil {
		t.Fatalf("read created entry: %v", err)
	}
	changed := current.DeepCopy()
	changed.Object["spec"].(map[string]any)["title"] = "Changed elsewhere"
	if _, err := h.client.Resource(applyEntryGVR).Namespace(applyNamespace).Update(h.ctx, changed, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("change created entry: %v", err)
	}

	body := `{"objects":[` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
		`"metadata":{"name":"entry-resumed","namespace":"kos-system"},` +
		`"spec":{"title":"Mail","owner":"owner"}},` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry",` +
		`"metadata":{"name":"entry-new-batch","namespace":"kos-system"},` +
		`"spec":{"title":"Notes","owner":"owner"}}]}`
	response := h.apply(body)
	if response.Code != http.StatusAccepted {
		t.Fatalf("batch retry status = %d (%s), want 202", response.Code, response.Body.String())
	}
	var envelope struct {
		Plan struct {
			Create []struct {
				Ref struct {
					Name string `json:"name"`
				} `json:"ref"`
			} `json:"create"`
			Update []struct {
				Ref struct {
					Name string `json:"name"`
				} `json:"ref"`
			} `json:"update"`
			Delete []struct {
				Ref struct {
					Name string `json:"name"`
				} `json:"ref"`
			} `json:"delete"`
		} `json:"plan"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode batch plan: %v", err)
	}
	if len(envelope.Plan.Create) != 1 || len(envelope.Plan.Update) != 1 || len(envelope.Plan.Delete) != 0 {
		t.Fatalf("batch plan = %+v, want one create and one update", envelope.Plan)
	}
	names := map[string]bool{}
	for _, item := range append(envelope.Plan.Create, envelope.Plan.Update...) {
		names[item.Ref.Name] = true
	}
	if !names["entry-resumed"] || !names["entry-new-batch"] || envelope.Plan.Update[0].Ref.Name != "entry-resumed" {
		t.Fatalf("batch plan = %+v, want an update of entry-resumed and a create of entry-new-batch", envelope.Plan)
	}
	waitForApplyTest(t, "the batch to settle the new entry", func() bool {
		return len(h.pending()) == 0 && len(h.ownership.snapshot()) == 2
	})
	if ids := h.allWriteIDs(); len(ids) != 3 {
		t.Fatalf("admitted write IDs = %v, want the original single create and two batch admissions", ids)
	}
}
