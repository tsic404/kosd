package migration

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// TestExpired__TreatsAnUnusableWindowAsNotExpired pins C-40's downtime bound:
// a window whose duration cannot be parsed or is not positive never expires, so
// the flow keeps waiting instead of rolling back on a malformed declaration.
func TestExpired__TreatsAnUnusableWindowAsNotExpired(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	for _, duration := range []string{"not a duration", "0s", "-5m"} {
		migration := &v1beta1.VolumeMigration{
			Spec:   v1beta1.VolumeMigrationSpec{Window: v1beta1.MigrationWindow{Duration: duration}},
			Status: v1beta1.VolumeMigrationStatus{WindowStartedAt: &started},
		}
		if expired(migration, started.Add(time.Minute)) {
			t.Errorf("duration %q expired the window", duration)
		}
	}
}

// TestJobState__IgnoresConditionEntriesThatAreNotObjects pins C-11's outcome
// read: a Job whose condition list carries a malformed entry and an unknown
// condition type is still running rather than complete or failed.
func TestJobState__IgnoresConditionEntriesThatAreNotObjects(t *testing.T) {
	job := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{"conditions": []any{
			"not a condition",
			map[string]any{"type": "Suspended", "status": "True"},
			map[string]any{"type": "Complete", "status": "False"},
		}},
	}}
	state, message := jobState(job)
	if state != jobRunning || message != "" {
		t.Fatalf("jobState = %q, %q; want the running outcome", state, message)
	}
}

// TestWriterStoreList__ReportsAnUnreadableClass pins C-40's read boundary: a
// step that cannot list its class reports the failure instead of an empty list
// that would look like no object.
func TestWriterStoreList__ReportsAnUnreadableClass(t *testing.T) {
	claimGVR := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{claimGVR: "PersistentVolumeClaimList"})
	fake.PrependReactor("list", "persistentvolumeclaims", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	store := NewWriterStore(&write.Writer{Dynamic: fake})
	if _, err := store.List(context.Background(), claimGVR, "apps", ""); err == nil {
		t.Fatal("an unreadable class was listed as empty")
	}
}

// TestNewController__DefaultsTheClockAndKeepsAConfiguredOne pins the flow's
// time source: a controller built without a clock reads the wall clock, while
// the configured one is used as given so a replay is deterministic.
func TestNewController__DefaultsTheClockAndKeepsAConfiguredOne(t *testing.T) {
	if NewController(nil, Options{}).clock == nil {
		t.Fatal("the controller has no clock")
	}
	fixed := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	if now := NewController(nil, Options{Clock: func() time.Time { return fixed }}).clock(); !now.Equal(fixed) {
		t.Fatalf("clock = %s, want the configured time", now)
	}
	if contains(nil, Finalizer) || hasFinalizer(&v1beta1.VolumeMigration{}) {
		t.Fatal("an object without the gate reported a finalizer")
	}
}

// reconcileStore injects one read or finalizer failure into the flow store.
type reconcileStore struct {
	*flowStore
	getObject *unstructured.Unstructured
	getErr    error
	setErr    error
	sets      int
}

// Get implements Store.
func (s *reconcileStore) Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	if s.getObject != nil {
		return s.getObject.DeepCopy(), nil
	}
	return s.flowStore.Get(ctx, ref)
}

// SetFinalizers implements Store.
func (s *reconcileStore) SetFinalizers(ctx context.Context, ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
	s.sets++
	if s.setErr != nil {
		return nil, s.setErr
	}
	return s.flowStore.SetFinalizers(ctx, ref, finalizers)
}

// storedMigration renders one stored migration for the injected reads.
func storedMigration(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(migrationObject(v1beta1.VolumeMigrationStatus{}))
	if err != nil {
		t.Fatalf("encode the migration: %v", err)
	}
	return &unstructured.Unstructured{Object: raw}
}

// TestReconcile__StopsBeforeTheFlowWhenTheRequestCannotProceed pins the round's
// guard order: another kind, a deleted object, an unreadable store and an
// undecodable declaration end the round without advancing the flow, and a gate
// write that fails is reported instead of being skipped.
func TestReconcile__StopsBeforeTheFlowWhenTheRequestCannotProceed(t *testing.T) {
	ctx := context.Background()
	request := reconcile.Request{Kind: "VolumeMigration", Namespace: "default", Name: "move"}

	controller := NewController(&reconcileStore{flowStore: newFlowStore()}, Options{})
	if _, err := controller.Reconcile(ctx, reconcile.Request{Kind: "Application"}); err != nil {
		t.Fatalf("another kind = %v, want no round", err)
	}
	if _, err := controller.Reconcile(ctx, request); err != nil {
		t.Fatalf("a missing migration = %v, want no round", err)
	}

	unreadable := &reconcileStore{flowStore: newFlowStore(), getErr: errors.New("the API server is unreachable")}
	if _, err := NewController(unreadable, Options{}).Reconcile(ctx, request); err == nil {
		t.Fatal("an unreadable store ended the round silently")
	}

	malformed := storedMigration(t)
	malformed.Object["spec"] = "not an object"
	controller = NewController(&reconcileStore{flowStore: newFlowStore(), getObject: malformed}, Options{})
	if _, err := controller.Reconcile(ctx, request); err == nil {
		t.Fatal("an undecodable migration was reconciled")
	}

	gate := &reconcileStore{flowStore: newFlowStore(), getObject: storedMigration(t), setErr: errors.New("the API server is unreachable")}
	if _, err := NewController(gate, Options{}).Reconcile(ctx, request); err == nil {
		t.Fatal("a failed gate write was reported as added")
	}
	if gate.sets != 1 {
		t.Fatalf("gate writes = %d, want one attempt", gate.sets)
	}
}
