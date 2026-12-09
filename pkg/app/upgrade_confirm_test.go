package app

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// TestUpgradePreflight__RefusesAStorageClassChangeWithoutAMigration covers
// UPDATER-TC-52 / UPDATER-AC-26: a bound volume that asks for another class
// needs a migration, so the upgrade is refused with the migration object named.
func TestUpgradePreflight__RefusesAStorageClassChangeWithoutAMigration(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.Volumes = []string{"data"}
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{
		"data": {Found: true, Bound: true, DesiredSize: "1Gi", ActualSize: "1Gi", DesiredPolicy: "fast", ActualPolicy: "slow"},
	}})

	if _, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, nil, CapabilityResult{}, now); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the refused upgrade wrote %d objects", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the refusal wrote no status")
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want the pre-upgrade %q", store.status.Phase, PhaseReady)
	}
	condition := requireCondition(t, store.status, ConditionMigrationRequired)
	if condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "VolumeMigration data") {
		t.Fatalf("MigrationRequired = %+v, want the migration object named", condition)
	}
	if store.status.Upgrade == nil || len(store.status.Upgrade.Migrations) != 1 ||
		store.status.Upgrade.Migrations[0].Kind != "VolumeMigration" {
		t.Fatalf("status.upgrade = %+v, want one migration", store.status.Upgrade)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept", store.status.Applied)
	}
}

// TestUpgradeWaitReconcilePolicy__WritesTheBaselineBackWhileTheTargetWaits
// covers KOSD-TC-116 / KOSD-AC-57: a reverted target that waits for a new
// package still answers an external write under the reconcile policy by
// re-applying the stored baseline.
func TestUpgradeWaitReconcilePolicy__WritesTheBaselineBackWhileTheTargetWaits(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Rendered:     refsOf(baseline.objects),
		Upgrade: &v1beta1.UpgradeStatus{
			Target:       nextTarget.applied.DefinitionDigest,
			SpecDigest:   nextTarget.applied.SpecDigest,
			RenderDigest: nextTarget.convergedDigest,
			RolledBack:   true,
		},
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, flowDrift(), CapabilityResult{}, now); err != nil {
		t.Fatalf("waiting upgrade: %v", err)
	}
	if len(store.applies) != 1 {
		t.Fatalf("applied %d objects, want the stored baseline written back", len(store.applies))
	}
	mode, _, _ := unstructured.NestedString(store.applies[0].Object, "data", "mode")
	if mode != "desired" {
		t.Fatalf("downstream mode = %q, want the desired %q written back", mode, "desired")
	}
	if store.status == nil {
		t.Fatal("the waiting round wrote no status")
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept", store.status.Applied)
	}
	if len(store.status.Drift) != 0 {
		t.Fatalf("status.drift = %v, want no record after the write-back", store.status.Drift)
	}
	condition := requireCondition(t, store.status, ConditionDrifted)
	if !strings.Contains(condition.Message, "written back") {
		t.Fatalf("Drifted = %+v, want the reconcile policy's write-back reported", condition)
	}
	if condition := requireCondition(t, store.status, ConditionUpgradeFailed); !strings.Contains(condition.Message, "rolled back") {
		t.Fatalf("UpgradeFailed = %+v, want the reverted target still reported", condition)
	}
}

// pausedConfirmation builds an application paused by an external change and the
// package that rendered the confirmed target.
func pausedConfirmation(t *testing.T) (*v1beta1.Application, *v1beta1.ApplicationDefinition, *target, *flowStore) {
	t.Helper()
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase:      PhaseReady,
			Conditions: []metav1.Condition{state.Blocked(application.Generation, ReasonExternalChangePending, "external changes await confirmation")},
		},
		Applied: baseline.applied,
	}
	store := &flowStore{}
	storeDefinition(t, store, next)
	return application, next, nextTarget, store
}

// TestConfirm__KeepsThePauseWhenTheRecordNamesNoTarget covers UPDATER-TC-53 /
// UPDATER-AC-26: a record without a target cannot accept the external change,
// so the pause stays and the record is consumed.
func TestConfirm__KeepsThePauseWhenTheRecordNamesNoTarget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, nextTarget, store := pausedConfirmation(t)
	record := confirmRecord(string(application.UID), "", nextTarget.applied.SpecDigest)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.confirm(context.Background(), application, record, now); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if store.status == nil {
		t.Fatal("the refused confirmation wrote no status")
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Reason != ReasonExternalChangePending || !strings.Contains(condition.Message, "names no target") {
		t.Fatalf("Reconciled = %+v, want the pause with the missing target named", condition)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != application.Status.Applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept", store.status.Applied)
	}
	if len(store.deleted) != 1 {
		t.Fatalf("deleted = %v, want the ineffective record consumed", store.deleted)
	}
}

// TestConfirm__KeepsThePauseWhenTheRecordNamesAnotherTarget covers UPDATER-TC-53
// / UPDATER-AC-26: a record for a target the stored spec does not request
// leaves the pause in place.
func TestConfirm__KeepsThePauseWhenTheRecordNamesAnotherTarget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, nextTarget, store := pausedConfirmation(t)
	record := confirmRecord(string(application.UID), "sha256:another-target", nextTarget.applied.SpecDigest)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.confirm(context.Background(), application, record, now); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if store.status == nil {
		t.Fatal("the refused confirmation wrote no status")
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Reason != ReasonExternalChangePending || !strings.Contains(condition.Message, "does not request") {
		t.Fatalf("Reconciled = %+v, want the pause with the unrelated target named", condition)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != application.Status.Applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept", store.status.Applied)
	}
}

// TestConfirm__KeepsThePauseWhenTheClusterHoldsAnotherValue covers UPDATER-TC-53
// / UPDATER-AC-26: the third condition is an observation of the downstream
// objects, so a value written after the record keeps the pause.
func TestConfirm__KeepsThePauseWhenTheClusterHoldsAnotherValue(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, nextTarget, store := pausedConfirmation(t)
	edited := nextTarget.objects[0].DeepCopy()
	_ = unstructured.SetNestedField(edited.Object, "edited", "data", "mode")
	storeLive(t, store, []*unstructured.Unstructured{edited})
	record := confirmRecord(string(application.UID), nextTarget.convergedDigest, nextTarget.applied.SpecDigest)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.confirm(context.Background(), application, record, now); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if store.status == nil {
		t.Fatal("the refused confirmation wrote no status")
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Reason != ReasonExternalChangePending || !strings.Contains(condition.Message, "do not hold the confirmed target") {
		t.Fatalf("Reconciled = %+v, want the pause with the observed difference named", condition)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != application.Status.Applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept", store.status.Applied)
	}
}

// restartTemplate renders one Deployment and the Service in front of it, so a
// restart has one workload to rebuild and one entry object to leave alone.
const restartTemplate = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  replicas: 2
  selector:
    matchLabels:
      app: {{ .Name }}
  template:
    metadata:
      labels:
        app: {{ .Name }}
    spec:
      containers:
        - name: app
          image: nginx:1.27
---
apiVersion: v1
kind: Service
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  selector:
    app: {{ .Name }}
  ports:
    - port: 80
      targetPort: 80
`

// TestRestart__RebuildsTheWorkloadOnceWithoutTouchingTheEntry covers
// KOSD-TC-124 / KOSD-AC-61 with C-66: a restart deletes and rebuilds the
// rendered workload once, leaves the Service and the user spec in place and
// consumes its record.
func TestRestart__RebuildsTheWorkloadOnceWithoutTouchingTheEntry(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := definitionWithConfig(t, nil, restartTemplate, "web")
	application := flowApplication(t, nil)
	baseline := targetFor(t, application, definition, map[string]any{})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Rendered:     refsOf(baseline.objects),
	}
	store := &flowStore{}
	storeDefinition(t, store, definition)
	storeLive(t, store, baseline.objects)
	store.objects[roundKey(write.Ref{Version: "v1", Kind: "Namespace", Name: "apps"})] = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"},
	}}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	record := flowRecord(ActionRestart)

	if _, err := controller.restart(context.Background(), application, record, now); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if len(store.deleted) != 2 {
		t.Fatalf("deleted = %v, want the workload and the consumed record only", store.deleted)
	}
	var deletedWorkload bool
	for _, ref := range store.deleted {
		if ref.Kind == "Service" {
			t.Fatalf("deleted = %v, want the Service left in place", store.deleted)
		}
		if ref.Kind == "Deployment" {
			deletedWorkload = true
		}
	}
	if !deletedWorkload {
		t.Fatalf("deleted = %v, want the rendered Deployment", store.deleted)
	}
	if len(store.applies) == 0 || store.applies[0].GetKind() != "Deployment" {
		t.Fatalf("applies = %v, want the rebuild to write the workload first", store.applies)
	}
	if store.status == nil {
		t.Fatal("the restart round wrote no status")
	}
	if store.status.Phase != PhaseReady || store.status.Applied == nil ||
		store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("status = %+v, want Ready on the unchanged baseline", store.status)
	}
}
