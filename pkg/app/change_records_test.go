package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/write"
)

// changeStates counts the records of one kind by state (C-123).
func changeStates(changes *recordedChanges, kind change.Kind) map[change.State]int {
	states := map[change.State]int{}
	for _, record := range changes.records {
		if record.Kind == kind {
			states[record.State]++
		}
	}
	return states
}

// storedInstall puts the definition and namespace one install round reads where
// the controller finds them.
func storedInstall(t *testing.T, definition *v1beta1.ApplicationDefinition) *flowStore {
	t.Helper()
	store := &flowStore{}
	storeDefinition(t, store, definition)
	store.objects[roundKey(write.Ref{Version: "v1", Kind: "Namespace", Name: "apps"})] = &unstructured.Unstructured{
		Object: map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"}},
	}
	return store
}

// TestInstallChange__RecordsAcceptedAndReady covers KOSD-C-123 / KOSD-TC-219: an
// install that reaches Ready leaves both the accepted record written on entry
// and its confirmable result, so a reader never sees a permanent acceptance.
func TestInstallChange__RecordsAcceptedAndReady(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	store := storedInstall(t, definition)
	changes := &recordedChanges{}
	controller := NewController(store, Options{Changes: changes, Clock: func() time.Time { return now }})

	if _, err := controller.install(context.Background(), application, now, false); err != nil {
		t.Fatalf("install round: %v", err)
	}
	if store.status == nil || store.status.Phase != PhaseInstalling {
		t.Fatalf("status = %+v, want the entry into %q", store.status, PhaseInstalling)
	}
	if states := changeStates(changes, change.KindInstall); states[change.StateAccepted] != 1 || states[change.StateReady] != 0 {
		t.Fatalf("records after the entry round = %+v, want one accepted install", changes.records)
	}

	application.Status = *store.status
	if _, err := controller.install(context.Background(), application, now.Add(time.Second), false); err != nil {
		t.Fatalf("install apply round: %v", err)
	}
	if store.status == nil || store.status.Phase != PhaseReady {
		t.Fatalf("status = %+v, want %q", store.status, PhaseReady)
	}
	states := changeStates(changes, change.KindInstall)
	if states[change.StateAccepted] != 1 || states[change.StateReady] != 1 {
		t.Fatalf("records = %+v, want one accepted and one ready install", changes.records)
	}
	ready := recordOf(t, changes, change.KindInstall, change.StateReady)
	if ready.ToVersion != definition.Spec.Package.Digest {
		t.Fatalf("ready record target = %q, want the installed package %q", ready.ToVersion, definition.Spec.Package.Digest)
	}
}

// TestInstallChange__RecordsAcceptedAndFailed covers KOSD-C-123 / KOSD-TC-220:
// an install that ends in a failure records that result with its reason next to
// the acceptance, so the history distinguishes accepted from failed.
func TestInstallChange__RecordsAcceptedAndFailed(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	store := storedInstall(t, definition)
	changes := &recordedChanges{}
	controller := NewController(store, Options{Changes: changes, Clock: func() time.Time { return now }})

	if _, err := controller.install(context.Background(), application, now, false); err != nil {
		t.Fatalf("install round: %v", err)
	}
	application.Status = *store.status
	if _, err := controller.fail(context.Background(), application, ConditionInvalidPackage, "the package cannot be read"); err != nil {
		t.Fatalf("fail the install: %v", err)
	}
	if store.status == nil || store.status.Phase != PhaseFailed {
		t.Fatalf("status = %+v, want %q", store.status, PhaseFailed)
	}
	states := changeStates(changes, change.KindInstall)
	if states[change.StateAccepted] != 1 || states[change.StateFailed] != 1 {
		t.Fatalf("records = %+v, want one accepted and one failed install", changes.records)
	}
	failed := recordOf(t, changes, change.KindInstall, change.StateFailed)
	if failed.Reason != "the package cannot be read" {
		t.Fatalf("failed record reason = %q, want the failure", failed.Reason)
	}
}

// TestInstallChange__FifthAttemptRecordsTheFailure covers KOSD-C-123 and C-33:
// the exhausted retry budget is the install's terminal failure and is recorded
// as one.
func TestInstallChange__FifthAttemptRecordsTheFailure(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseInstalling},
		RetryCount:   MaxAttempts - 1,
	}
	changes := &recordedChanges{}
	controller := NewController(&flowStore{}, Options{Changes: changes, Clock: func() time.Time { return now }})

	if _, err := controller.recordFailure(context.Background(), application, now, "the claim is not bound"); err != nil {
		t.Fatalf("record the failure: %v", err)
	}
	states := changeStates(changes, change.KindInstall)
	if states[change.StateFailed] != 1 {
		t.Fatalf("records = %+v, want the terminal install failure", changes.records)
	}
}

// autoRollbackApplication is an application whose upgrade is being reverted: the
// baseline is still effective and the failed target sits in the upgrade report
// (C-34).
func autoRollbackApplication(t *testing.T) *v1beta1.Application {
	t.Helper()
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, flowDefinition(t, "1.0.0", "1"), map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseUpgrading},
		Applied:      baseline.applied,
		Upgrade: &v1beta1.UpgradeStatus{
			Target:       "sha256:failed-target",
			RenderDigest: "sha256:failed-render",
		},
	}
	return application
}

// TestAutoRollbackChange__RecordsAcceptedAndReady covers KOSD-C-123 /
// KOSD-TC-219: the automatic rollback is a lifecycle change of its own and
// keeps both its acceptance and its result.
func TestAutoRollbackChange__RecordsAcceptedAndReady(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := autoRollbackApplication(t)
	store := &flowStore{}
	changes := &recordedChanges{}
	controller := NewController(store, Options{Changes: changes, Clock: func() time.Time { return now }})

	if _, err := controller.rollback(context.Background(), application, errors.New("the upgrade hook failed"), CapabilityResult{}, now); err != nil {
		t.Fatalf("roll the upgrade back: %v", err)
	}
	if store.status == nil || store.status.Phase != PhaseReady {
		t.Fatalf("status = %+v, want %q", store.status, PhaseReady)
	}
	states := changeStates(changes, change.KindAutoRollback)
	if states[change.StateAccepted] != 1 || states[change.StateReady] != 1 {
		t.Fatalf("records = %+v, want one accepted and one ready automatic rollback", changes.records)
	}
	accepted := recordOf(t, changes, change.KindAutoRollback, change.StateAccepted)
	if accepted.FromVersion != "sha256:failed-target" || accepted.ToVersion != application.Status.Applied.DefinitionDigest {
		t.Fatalf("accepted record = %+v, want the failed target and the restored baseline", accepted)
	}
	ready := recordOf(t, changes, change.KindAutoRollback, change.StateReady)
	if ready.Reason != "the upgrade hook failed" {
		t.Fatalf("ready record reason = %q, want the upgrade failure", ready.Reason)
	}
}

// TestAutoRollbackChange__RecordsAcceptedAndFailed covers KOSD-C-123: a rollback
// that cannot re-apply the previous manifests records the acceptance and the
// failure, so the pair stays distinguishable.
func TestAutoRollbackChange__RecordsAcceptedAndFailed(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := autoRollbackApplication(t)
	store := &flowStore{applyFailure: func(*unstructured.Unstructured) error { return errInjectedFailure }}
	changes := &recordedChanges{}
	controller := NewController(store, Options{Changes: changes, Clock: func() time.Time { return now }})

	if _, err := controller.rollback(context.Background(), application, errors.New("the upgrade hook failed"), CapabilityResult{}, now); err != nil {
		t.Fatalf("roll the upgrade back: %v", err)
	}
	if store.status == nil || store.status.Phase != PhaseFailed {
		t.Fatalf("status = %+v, want %q", store.status, PhaseFailed)
	}
	states := changeStates(changes, change.KindAutoRollback)
	if states[change.StateAccepted] != 1 || states[change.StateFailed] != 1 {
		t.Fatalf("records = %+v, want one accepted and one failed automatic rollback", changes.records)
	}
}

// recordOf returns the one record of a kind and state, failing the case when the
// history does not hold exactly one.
func recordOf(t *testing.T, changes *recordedChanges, kind change.Kind, state change.State) change.Record {
	t.Helper()
	var found []change.Record
	for _, record := range changes.records {
		if record.Kind == kind && record.State == state {
			found = append(found, record)
		}
	}
	if len(found) != 1 {
		t.Fatalf("records of %s/%s = %d, want one; history %+v", kind, state, len(found), changes.records)
	}
	return found[0]
}
