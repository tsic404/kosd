package app

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/migration"
)

// volumeSourceFunc adapts a function to VolumeSource.
type volumeSourceFunc func(context.Context, string, string) (VolumeFacts, error)

// VolumeFacts implements VolumeSource.
func (f volumeSourceFunc) VolumeFacts(ctx context.Context, namespace, name string) (VolumeFacts, error) {
	return f(ctx, namespace, name)
}

// nodeSourceFunc adapts a function to NodeSource.
type nodeSourceFunc func(context.Context, string) (bool, error)

// IsUnschedulable implements NodeSource.
func (f nodeSourceFunc) IsUnschedulable(ctx context.Context, name string) (bool, error) {
	return f(ctx, name)
}

// Traceability: C-40 — a migration stops the application only from Quiesce
// through Cutover; Cleanup runs after the data moved.
func TestMigrationStopSpan__CoversTheMoveAndNotTheCleanup(t *testing.T) {
	for _, phase := range []string{migration.PhaseQuiesce, migration.PhaseCopy, migration.PhaseVerify, migration.PhaseCutover} {
		if !migrationStopSpan(phase) {
			t.Fatalf("phase %q does not stop the workloads", phase)
		}
	}
	for _, phase := range []string{"", migration.PhaseCleanup, "Completed", "Failed"} {
		if migrationStopSpan(phase) {
			t.Fatalf("phase %q stops the workloads", phase)
		}
	}
}

// Traceability: C-40 — the application quiesces for a migration of a volume it
// mounts, in a stopping phase; every other shape reads as no migration.
func TestQuiesceFor__FindsOnlyAStoppingMigrationOfAMountedVolume(t *testing.T) {
	migrationObject := func(name, volume, phase string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "VolumeMigration",
			"metadata": map[string]any{"name": name, "namespace": "apps"},
			"spec":     map[string]any{"volume": volume},
			"status":   map[string]any{"phase": phase},
		}}
	}
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "apps"},
		Spec:       v1beta1.ApplicationSpec{Namespace: "apps", Volumes: []string{"data"}},
	}

	controller := NewController(listOnlyStore{list: []unstructured.Unstructured{
		migrationObject("other", "logs", migration.PhaseCopy),
		migrationObject("settled", "data", migration.PhaseCleanup),
		migrationObject("moving", "data", migration.PhaseCutover),
	}}, Options{})
	name, err := controller.quiesceFor(context.Background(), application)
	if err != nil || name != "moving" {
		t.Fatalf("migration = %q/%v", name, err)
	}

	noVolumes := &v1beta1.Application{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "apps"}}
	if name, err := controller.quiesceFor(context.Background(), noVolumes); err != nil || name != "" {
		t.Fatalf("an application without volumes = %q/%v", name, err)
	}

	failing := NewController(listOnlyStore{listErr: errors.New("list failed")}, Options{})
	if _, err := failing.quiesceFor(context.Background(), application); err == nil {
		t.Fatal("a list failure reported no error")
	}

	malformedVolume := unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "VolumeMigration",
		"metadata": map[string]any{"name": "bad", "namespace": "apps"},
		"spec":     map[string]any{"volume": int64(1)},
	}}
	if _, err := NewController(listOnlyStore{list: []unstructured.Unstructured{malformedVolume}}, Options{}).
		quiesceFor(context.Background(), application); err == nil {
		t.Fatal("a malformed volume reference reported no error")
	}

	malformedPhase := unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "VolumeMigration",
		"metadata": map[string]any{"name": "bad", "namespace": "apps"},
		"spec":     map[string]any{"volume": "data"},
		"status":   map[string]any{"phase": int64(1)},
	}}
	if _, err := NewController(listOnlyStore{list: []unstructured.Unstructured{malformedPhase}}, Options{}).
		quiesceFor(context.Background(), application); err == nil {
		t.Fatal("a malformed migration phase reported no error")
	}
}

// Traceability: C-40/C-66 — a stop records its reason and holds the phase
// without writing the application spec.
func TestQuiesce__RecordsTheStopAndHoldsThePhase(t *testing.T) {
	store := &statusStore{}
	now := time.Unix(1_700_000_000, 0).UTC()
	controller := NewController(store, Options{Clock: func() time.Time { return now }})
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "apps", Generation: 4},
		Spec:       v1beta1.ApplicationSpec{Namespace: "apps"},
	}
	result, err := controller.quiesce(context.Background(), application, "moving", CapabilityResult{}, now)
	if err != nil {
		t.Fatalf("quiesce: %v", err)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %s", result.RequeueAfter)
	}
	if store.written == nil {
		t.Fatal("the stop wrote no status")
	}
	if store.written.Phase != PhasePending {
		t.Fatalf("phase = %q, want %q", store.written.Phase, PhasePending)
	}
	condition, found := stateCondition(store.written.Conditions, ConditionQuiesced)
	if !found || condition.Reason != ReasonMigrationInProgress || condition.ObservedGeneration != 4 {
		t.Fatalf("quiesced condition = %+v/%t", condition, found)
	}
}

// stateCondition returns one named status condition.
func stateCondition(conditions []metav1.Condition, conditionType string) (metav1.Condition, bool) {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition, true
		}
	}
	return metav1.Condition{}, false
}

// Traceability: C-35/C-40/C-66 — the stopped baseline records the pause and
// keeps the replica and resource facts the application had.
func TestStoppedBaseline__KeepsTheLifecycleFacts(t *testing.T) {
	replicas := int32(2)
	applied := &v1beta1.AppliedState{Lifecycle: &v1beta1.LifecycleState{
		Replicas: &replicas,
		Resources: &v1beta1.ResourceRequirements{
			Requests: v1beta1.ResourceList{CPU: "100m"},
		},
	}}
	stopped := stoppedBaseline(applied)
	if stopped.Lifecycle == nil || !stopped.Lifecycle.Paused || stopped.Lifecycle.Replicas == nil || *stopped.Lifecycle.Replicas != 2 {
		t.Fatalf("stopped baseline = %+v", stopped.Lifecycle)
	}
	if applied.Lifecycle.Paused {
		t.Fatal("the original baseline was mutated")
	}
	if stopped.Lifecycle.Resources == nil || stopped.Lifecycle.Resources.Requests.CPU != "100m" {
		t.Fatalf("resources dropped: %+v", stopped.Lifecycle.Resources)
	}

	plain := stoppedBaseline(&v1beta1.AppliedState{})
	if plain.Lifecycle == nil || !plain.Lifecycle.Paused || plain.Lifecycle.Replicas != nil {
		t.Fatalf("baseline without lifecycle = %+v", plain.Lifecycle)
	}
}

// Traceability: C-40 — a nil claim set and an empty one agree; any different
// binding is a change.
func TestSameClaims__ComparesTheBindingSets(t *testing.T) {
	if !sameClaims(nil, map[string]string{}) {
		t.Fatal("nil and empty claim sets disagree")
	}
	if !sameClaims(map[string]string{"data": "claim-a"}, map[string]string{"data": "claim-a"}) {
		t.Fatal("equal claim sets disagree")
	}
	if sameClaims(map[string]string{"data": "claim-a"}, map[string]string{"data": "claim-b"}) {
		t.Fatal("different claim sets agree")
	}
	if sameClaims(map[string]string{"data": "claim-a"}, map[string]string{}) {
		t.Fatal("a missing binding agrees")
	}
}

// Traceability: C-65 — maintenance reads the volume facts first and then the
// node state; a read failure propagates.
func TestMaintenanceNode__ReportsReadFailuresAndOnlyStopsNodeLocalVolumes(t *testing.T) {
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "apps"},
		Spec:       v1beta1.ApplicationSpec{Namespace: "apps", Volumes: []string{"data"}},
	}
	volumeError := NewController(&statusStore{}, Options{
		Volumes: volumeSourceFunc(func(context.Context, string, string) (VolumeFacts, error) {
			return VolumeFacts{}, errors.New("volume read failed")
		}),
	})
	if _, err := volumeError.maintenanceNode(context.Background(), application); err == nil {
		t.Fatal("a volume read failure reported no error")
	}

	nodeError := NewController(&statusStore{}, Options{
		Volumes: volumeSourceFunc(func(context.Context, string, string) (VolumeFacts, error) {
			return VolumeFacts{Mobility: v1beta1.VolumeMobilityNodeLocal, Node: "node-a"}, nil
		}),
		Nodes: nodeSourceFunc(func(context.Context, string) (bool, error) {
			return false, errors.New("node read failed")
		}),
	})
	if _, err := nodeError.maintenanceNode(context.Background(), application); err == nil {
		t.Fatal("a node read failure reported no error")
	}

	movable := NewController(&statusStore{}, Options{
		Volumes: volumeSourceFunc(func(context.Context, string, string) (VolumeFacts, error) {
			return VolumeFacts{Mobility: v1beta1.VolumeMobilityClusterMovable, Node: "node-a"}, nil
		}),
		Nodes: nodeSourceFunc(func(context.Context, string) (bool, error) { return true, nil }),
	})
	if node, err := movable.maintenanceNode(context.Background(), application); err != nil || node != "" {
		t.Fatalf("a movable volume = %q/%v", node, err)
	}

	unbound := NewController(&statusStore{}, Options{
		Volumes: volumeSourceFunc(func(context.Context, string, string) (VolumeFacts, error) {
			return VolumeFacts{Mobility: v1beta1.VolumeMobilityNodeLocal}, nil
		}),
		Nodes: nodeSourceFunc(func(context.Context, string) (bool, error) { return true, nil }),
	})
	if node, err := unbound.maintenanceNode(context.Background(), application); err != nil || node != "" {
		t.Fatalf("a volume without a node = %q/%v", node, err)
	}

	stopped := NewController(&statusStore{}, Options{
		Volumes: volumeSourceFunc(func(context.Context, string, string) (VolumeFacts, error) {
			return VolumeFacts{Mobility: v1beta1.VolumeMobilityNodeLocal, Node: "node-a"}, nil
		}),
		Nodes: nodeSourceFunc(func(context.Context, string) (bool, error) { return true, nil }),
	})
	if node, err := stopped.maintenanceNode(context.Background(), application); err != nil || node != "node-a" {
		t.Fatalf("a node-local volume on a draining node = %q/%v", node, err)
	}
}

// Traceability: C-56 — a crashed provider turns every requirement it serves
// into an unsatisfied guarantee.
func TestMarkUnavailableProviders__MarksTheRequirementsTheProviderServes(t *testing.T) {
	requirements := []v1beta1.CapabilityRequirement{
		{Name: "storage"}, {Name: "widgets"}, {Name: "other"},
	}
	comparison := CapabilityResult{}
	markUnavailableProviders(&comparison, []string{"storage", "widgets", "storage"}, requirements)
	if len(comparison.Unsatisfied) != 2 {
		t.Fatalf("unsatisfied = %v", comparison.Unsatisfied)
	}
	for _, name := range []string{"storage.provider-available", "widgets.provider-available"} {
		found := false
		for _, got := range comparison.Unsatisfied {
			if got == name {
				found = true
			}
		}
		if !found {
			t.Fatalf("unsatisfied %v lacks %q", comparison.Unsatisfied, name)
		}
	}
}
