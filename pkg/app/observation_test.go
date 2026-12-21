package app

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// controlledStore lets a case change the stored object between the round's
// reads or observe the finalizer writes it makes.
type controlledStore struct {
	*flowStore
	onGet           func(ref write.Ref) (*unstructured.Unstructured, bool, error)
	onSetFinalizers func(ref write.Ref, finalizers []string) (*unstructured.Unstructured, error)
}

func (s *controlledStore) Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	if s.onGet != nil {
		if object, handled, err := s.onGet(ref); handled {
			return object, err
		}
	}
	return s.flowStore.Get(ctx, ref)
}

func (s *controlledStore) SetFinalizers(ctx context.Context, ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
	if s.onSetFinalizers != nil {
		return s.onSetFinalizers(ref, finalizers)
	}
	current, err := s.flowStore.Get(ctx, ref)
	if err != nil {
		return nil, err
	}
	current.SetFinalizers(finalizers)
	s.flowStore.objects[roundKey(ref)] = current
	return current.DeepCopy(), nil
}

func retryUpgradeApplicationFor(t *testing.T) (*v1beta1.Application, *v1beta1.ApplicationDefinition, *unstructured.Unstructured) {
	t.Helper()
	candidate := flowDefinition(t, "2.0.0", "1")
	candidate.Name = "upgrade-b"
	old := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DefinitionRef = candidate.Name
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		UpgradeHold: &v1beta1.UpgradeHoldStatus{
			RollbackID:               "rollback-1",
			SuppressedDefinitionRef:  candidate.Name,
			SuppressedDigest:         candidate.Spec.Package.Digest,
			RestoredDefinitionDigest: baseline.applied.DefinitionDigest,
			RestoredRenderDigest:     baseline.applied.RenderDigest,
		},
	}
	record := retryUpgradeRecordFor(t, application, candidate, "confirmation-1", "rollback-1")
	return application, candidate, record
}

// TestReconcileRejudgesTheActionAfterAddingTheFinalizer covers KOSD-C-141 and
// C-06: a config change between establishing the uninstall gate and judging
// the pending action must be judged on the object read after the gate write,
// so the hold is not cleared from a stale observation. A quiet round still
// finishes the takeover once.
func TestReconcileRejudgesTheActionAfterAddingTheFinalizer(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	t.Run("configuration changed during the gate write", func(t *testing.T) {
		application, candidate, record := retryUpgradeApplicationFor(t)
		application.Finalizers = nil
		application.ResourceVersion = "1"
		originalRender := application.Status.UpgradeHold.RestoredRenderDigest
		originalDefinition := application.Status.UpgradeHold.RestoredDefinitionDigest
		store := &flowStore{
			objects: map[string]*unstructured.Unstructured{
				roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"}): unstructuredOf(t, application),
			},
			listed: []unstructured.Unstructured{*record.DeepCopy()},
		}
		storeDefinition(t, store, candidate)
		controlled := &controlledStore{flowStore: store}
		controlled.onSetFinalizers = func(ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
			changed := application.DeepCopy()
			changed.Finalizers = finalizers
			changed.ResourceVersion = "2"
			changed.Spec.Config = runtime.RawExtension{Raw: []byte(`{"mode":"changed"}`)}
			stored := unstructuredOf(t, changed)
			store.objects[roundKey(ref)] = stored
			return stored.DeepCopy(), nil
		}
		controller := NewController(controlled, Options{Clock: func() time.Time { return now }, Volumes: fixedVolumes{}})

		if _, err := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "web",
		}); err != nil {
			t.Fatalf("reconcile after the gate write: %v", err)
		}
		status := store.status
		if status == nil {
			t.Fatal("the round wrote no status")
		}
		hold := status.UpgradeHold
		if hold == nil {
			t.Fatal("the stale observation cleared the hold")
		}
		if hold.RollbackID == "" || hold.RollbackID == "rollback-1" {
			t.Fatalf("rollbackId = %q, want a fresh identity after the refused takeover", hold.RollbackID)
		}
		if hold.TakenOverConfirmationID != "" {
			t.Fatalf("takenOver = %q, want no confirmation taken over", hold.TakenOverConfirmationID)
		}
		if hold.RestoredDefinitionDigest != originalDefinition || hold.RestoredRenderDigest != originalRender {
			t.Fatalf("upgradeHold = %+v, want the restored baseline facts kept", hold)
		}
		condition, found := state.Find(status.Conditions, ConditionUpgradeFailed)
		if !found || !strings.Contains(condition.Message, "实例依据与确认绑定的预览依据不一致") {
			t.Fatalf("UpgradeFailed = %+v, want the changed basis reported", condition)
		}
		for _, existing := range status.Conditions {
			if existing.Type == api.ConditionReconciled && strings.Contains(existing.Message, "回滚保持已接管") {
				t.Fatalf("conditions = %+v, want no takeover from the stale observation", status.Conditions)
			}
		}
		if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
			t.Fatalf("deleted = %+v, want the refused record consumed", store.deleted)
		}
		stored, err := store.Get(context.Background(), write.Ref{Kind: "Application", Namespace: "default", Name: "web"})
		if err != nil {
			t.Fatalf("read the stored application: %v", err)
		}
		mode, _, _ := unstructured.NestedString(stored.Object, "spec", "config", "mode")
		if mode != "changed" {
			t.Fatalf("spec.config.mode = %q, want the concurrent write kept", mode)
		}
	})

	t.Run("quiet round takes over once", func(t *testing.T) {
		application, candidate, record := retryUpgradeApplicationFor(t)
		application.Finalizers = nil
		application.ResourceVersion = "1"
		store := &flowStore{
			objects: map[string]*unstructured.Unstructured{
				roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"}): unstructuredOf(t, application),
			},
			listed: []unstructured.Unstructured{*record.DeepCopy()},
		}
		storeDefinition(t, store, candidate)
		controlled := &controlledStore{flowStore: store}
		controlled.onSetFinalizers = func(ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
			added := application.DeepCopy()
			added.Finalizers = finalizers
			added.ResourceVersion = "2"
			stored := unstructuredOf(t, added)
			store.objects[roundKey(ref)] = stored
			return stored.DeepCopy(), nil
		}
		controller := NewController(controlled, Options{Clock: func() time.Time { return now }, Volumes: fixedVolumes{}})

		if _, err := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "web",
		}); err != nil {
			t.Fatalf("quiet reconcile: %v", err)
		}
		status := store.status
		if status == nil {
			t.Fatal("the quiet round wrote no status")
		}
		if status.UpgradeHold != nil {
			t.Fatalf("upgradeHold = %+v, want the hold cleared in one round", status.UpgradeHold)
		}
		if status.Phase != PhaseReady {
			t.Fatalf("phase = %q, want %q", status.Phase, PhaseReady)
		}
		tookOver := false
		for _, condition := range status.Conditions {
			if condition.Type == api.ConditionReconciled && strings.Contains(condition.Message, "回滚保持已接管") {
				tookOver = true
			}
		}
		if !tookOver {
			t.Fatalf("conditions = %+v, want the takeover reported", status.Conditions)
		}
		if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
			t.Fatalf("deleted = %+v, want the record consumed once", store.deleted)
		}
	})
}

// TestReconcileRechecksTheApplicationBeforeClearingTheFinalizer covers C-19
// and C-97: the gate opens only for the deleting object the round observed, so
// a replacement at the same name or a deletion that stopped keeps its own
// finalizers.
func TestReconcileRechecksTheApplicationBeforeClearingTheFinalizer(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	deleting := func(t *testing.T, uid string, finalizers ...string) *unstructured.Unstructured {
		t.Helper()
		stamp := metav1.NewTime(now)
		application := &v1beta1.Application{
			ObjectMeta: metav1.ObjectMeta{
				Name: "shop", Namespace: "default", UID: types.UID(uid),
				ResourceVersion: "7", DeletionTimestamp: &stamp, Finalizers: finalizers,
			},
		}
		return unstructuredOf(t, application)
	}

	t.Run("replacement object", func(t *testing.T) {
		original := deleting(t, "uid-1", Finalizer)
		replacement := deleting(t, "uid-2", Finalizer)
		store := &flowStore{objects: map[string]*unstructured.Unstructured{
			roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "shop"}): replacement,
		}}
		controlled := &controlledStore{flowStore: store}
		getCalls := 0
		controlled.onGet = func(ref write.Ref) (*unstructured.Unstructured, bool, error) {
			if ref.Kind != "Application" {
				return nil, false, nil
			}
			getCalls++
			if getCalls == 1 {
				return original.DeepCopy(), true, nil
			}
			return nil, false, nil
		}
		wrote := false
		controlled.onSetFinalizers = func(ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
			wrote = true
			current, err := store.Get(context.Background(), ref)
			if err != nil {
				return nil, err
			}
			current.SetFinalizers(finalizers)
			store.objects[roundKey(ref)] = current
			return current.DeepCopy(), nil
		}
		controller := NewController(controlled, Options{Clock: func() time.Time { return now }})

		if _, err := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "shop",
		}); err != nil {
			t.Fatalf("reconcile the deleting application: %v", err)
		}
		if wrote {
			t.Fatal("the replacement object had its finalizer cleared")
		}
		if got := replacement.GetFinalizers(); len(got) != 1 || got[0] != Finalizer {
			t.Fatalf("replacement finalizers = %v, want the gate kept", got)
		}
	})

	t.Run("deletion stopped", func(t *testing.T) {
		observed := deleting(t, "uid-1", Finalizer)
		stopped := &v1beta1.Application{
			ObjectMeta: metav1.ObjectMeta{
				Name: "shop", Namespace: "default", UID: "uid-1",
				ResourceVersion: "8", Finalizers: []string{Finalizer},
			},
		}
		store := &flowStore{objects: map[string]*unstructured.Unstructured{
			roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "shop"}): unstructuredOf(t, stopped),
		}}
		controlled := &controlledStore{flowStore: store}
		getCalls := 0
		controlled.onGet = func(ref write.Ref) (*unstructured.Unstructured, bool, error) {
			if ref.Kind != "Application" {
				return nil, false, nil
			}
			getCalls++
			if getCalls == 1 {
				return observed.DeepCopy(), true, nil
			}
			return nil, false, nil
		}
		wrote := false
		controlled.onSetFinalizers = func(ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
			wrote = true
			return nil, nil
		}
		controller := NewController(controlled, Options{Clock: func() time.Time { return now }})

		if _, err := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "shop",
		}); err != nil {
			t.Fatalf("reconcile the stopped deletion: %v", err)
		}
		if wrote {
			t.Fatal("a deletion that stopped had its finalizer cleared")
		}
	})

	t.Run("quiet uninstall releases the gate", func(t *testing.T) {
		original := deleting(t, "uid-1", Finalizer, "other")
		store := &flowStore{objects: map[string]*unstructured.Unstructured{
			roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "shop"}): original.DeepCopy(),
		}}
		controlled := &controlledStore{flowStore: store}
		var released []string
		controlled.onSetFinalizers = func(ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
			released = append([]string(nil), finalizers...)
			current, err := store.Get(context.Background(), ref)
			if err != nil {
				return nil, err
			}
			current.SetFinalizers(finalizers)
			store.objects[roundKey(ref)] = current
			return current.DeepCopy(), nil
		}
		controller := NewController(controlled, Options{Clock: func() time.Time { return now }})

		if _, err := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "shop",
		}); err != nil {
			t.Fatalf("quiet uninstall: %v", err)
		}
		if len(released) != 1 || released[0] != "other" {
			t.Fatalf("finalizers = %v, want only the uninstall gate removed", released)
		}
	})
}
