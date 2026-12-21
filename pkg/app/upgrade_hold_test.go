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
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/state"
)

// retryUpgradeRecordFor builds the one-shot action record the API process
// creates for a retryUpgrade confirmation (KOSD-C-141).
func retryUpgradeRecordFor(t *testing.T, application *v1beta1.Application, candidate *v1beta1.ApplicationDefinition, confirmationID, rollbackID string) *unstructured.Unstructured {
	t.Helper()
	basis, err := RetryUpgradeBasisDigest(application, candidate.Name, string(candidate.UID), candidate.Spec.Package.Digest)
	if err != nil {
		t.Fatalf("retry upgrade basis digest: %v", err)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      RetryUpgradeRecordName(string(application.UID), rollbackID),
			"namespace": api.SystemNamespace,
			"uid":       "retry-record-uid",
			"labels": map[string]any{
				ActionLabel:      ActionRetryUpgrade,
				ActionOwnerLabel: string(application.UID),
			},
		},
		"data": map[string]any{
			ActionDataKey:                 "default/web",
			ActionRetryConfirmationKey:    confirmationID,
			ActionRetryRollbackKey:        rollbackID,
			ActionRetryDefinitionRefKey:   candidate.Name,
			ActionRetryCandidateDigestKey: candidate.Spec.Package.Digest,
			ActionRetryBasisKey:           basis,
		},
	}}
}

// TestRollbackWritesTheUpgradeHoldWithTheRestoredBaseline covers KOSD-AC-112 /
// KOSD-TC-241: a completed rollback records the hold facts in the same status
// commit as the restored baseline, so a later retryUpgrade can confirm the
// takeover instead of the next round re-applying the suppressed target.
func TestRollbackWritesTheUpgradeHoldWithTheRestoredBaseline(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, previous, current := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	if _, err := controller.acceptRollback(context.Background(), application,
		rollbackRecord(previous.applied.RenderDigest, current.applied.RenderDigest), now); err != nil {
		t.Fatalf("accept rollback: %v", err)
	}
	application.Status = *store.status
	completed := now.Add(time.Second)
	if _, err := controller.performRollback(context.Background(), application, completed); err != nil {
		t.Fatalf("perform rollback: %v", err)
	}
	status := store.status
	hold := status.UpgradeHold
	if hold == nil {
		t.Fatal("a completed rollback wrote no upgradeHold")
	}
	if hold.RollbackID == "" || hold.RollbackID != holdRollbackID(status.Rollback, completed) {
		t.Fatalf("hold.rollbackId = %q, want the rollback identity", hold.RollbackID)
	}
	if hold.SuppressedDefinitionRef != application.Spec.DefinitionRef {
		t.Fatalf("suppressed ref = %q, want %q", hold.SuppressedDefinitionRef, application.Spec.DefinitionRef)
	}
	if hold.SuppressedDigest != current.applied.DefinitionDigest {
		t.Fatalf("suppressed digest = %q, want %q", hold.SuppressedDigest, current.applied.DefinitionDigest)
	}
	if hold.RestoredDefinitionDigest != previous.applied.DefinitionDigest ||
		hold.RestoredRenderDigest != previous.applied.RenderDigest {
		t.Fatalf("restored baseline = %s/%s, want %s/%s", hold.RestoredDefinitionDigest,
			hold.RestoredRenderDigest, previous.applied.DefinitionDigest, previous.applied.RenderDigest)
	}
	if hold.TakenOverConfirmationID != "" {
		t.Fatalf("takenOver = %q, want no confirmation taken over yet", hold.TakenOverConfirmationID)
	}
}

// TestHoldActiveTracksTheSpecReferenceAndEffectiveBaseline covers KOSD-C-141:
// the hold keeps the restored baseline effective only while the spec still
// names the suppressed definition and the effective baseline is still the
// restored one.
func TestHoldActiveTracksTheSpecReferenceAndEffectiveBaseline(t *testing.T) {
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DefinitionRef = "upgrade-b"
	application.Status.UpgradeHold = &v1beta1.UpgradeHoldStatus{
		RollbackID:               "rollback-1",
		SuppressedDefinitionRef:  "upgrade-b",
		SuppressedDigest:         "sha256:new",
		RestoredDefinitionDigest: "sha256:old",
		RestoredRenderDigest:     "render-old",
	}
	application.Status.Applied = &v1beta1.AppliedState{DefinitionDigest: "sha256:old"}
	if !holdActive(application, "spec-unchanged") {
		t.Fatal("the hold is inactive while the suppressed spec and restored baseline still match")
	}

	application.Spec.DefinitionRef = "web"
	if holdActive(application, "spec-unchanged") {
		t.Fatal("a spec that names another definition is still held")
	}

	application.Spec.DefinitionRef = "upgrade-b"
	application.Status.Applied.DefinitionDigest = "sha256:other"
	if holdActive(application, "spec-unchanged") {
		t.Fatal("a moved effective baseline is still held")
	}

	application.Status.UpgradeHold = nil
	if holdActive(application, "spec-unchanged") {
		t.Fatal("an instance without a hold or rollback status is held")
	}
}

// TestRetryUpgradeTakeoverClearsTheHoldOnce covers KOSD-AC-112 / KOSD-TC-241:
// a matching retryUpgrade record takes over the suppressed target in one status
// commit, clears the hold and consumes the record; the same confirmation
// observed again only consumes the record and never takes over twice.
func TestRetryUpgradeTakeoverClearsTheHoldOnce(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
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
	store := &flowStore{}
	storeDefinition(t, store, candidate)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	record := retryUpgradeRecordFor(t, application, candidate, "confirmation-1", "rollback-1")
	if _, err := controller.takeoverRetryUpgrade(context.Background(), application, record, now); err != nil {
		t.Fatalf("take over retryUpgrade: %v", err)
	}
	status := store.status
	if status == nil {
		t.Fatal("the takeover wrote no status")
	}
	if status.UpgradeHold != nil {
		t.Fatalf("upgradeHold = %+v, want the hold removed by the takeover", status.UpgradeHold)
	}
	if status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", status.Phase, PhaseReady)
	}
	if condition, found := state.Find(status.Conditions, api.ConditionReconciled); !found ||
		condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "回滚保持已接管") {
		t.Fatalf("conditions = %+v, want the takeover reported", status.Conditions)
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
		t.Fatalf("deleted = %+v, want the consumed retryUpgrade record", store.deleted)
	}

	// The hold already names this confirmation as taken over: observing the same
	// record again only consumes it, with no second status commit.
	store.status = nil
	store.deleted = nil
	application.Status.UpgradeHold.TakenOverConfirmationID = "confirmation-1"
	if _, err := controller.takeoverRetryUpgrade(context.Background(), application, record, now); err != nil {
		t.Fatalf("repeat takeover: %v", err)
	}
	if store.status != nil {
		t.Fatal("a repeated observation took the hold over a second time")
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
		t.Fatalf("deleted = %+v, want the repeated record consumed", store.deleted)
	}
}

// TestRetryUpgradeRefusesAHoldThatNoLongerMatches covers KOSD-AC-112 /
// KOSD-TC-241: a confirmation whose rollback identity, suppressed reference,
// candidate digest or restored baseline moved is refused, marks the hold as
// consumed and records the failure instead of applying the target.
func TestRetryUpgradeRefusesAHoldThatNoLongerMatches(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name             string
		mutate           func(*v1beta1.Application, *v1beta1.ApplicationDefinition)
		reason           string
		replacedRollback string
	}{
		{
			name: "another rollback identity",
			mutate: func(application *v1beta1.Application, _ *v1beta1.ApplicationDefinition) {
				application.Status.UpgradeHold.RollbackID = "other-rollback"
			},
			reason:           "回滚保持事实已被新的回滚替换",
			replacedRollback: "other-rollback",
		},
		{
			name: "the spec reference moved",
			mutate: func(application *v1beta1.Application, _ *v1beta1.ApplicationDefinition) {
				application.Spec.DefinitionRef = "web"
			},
			reason: "期望定义引用已变化",
		},
		{
			name: "the restored baseline moved",
			mutate: func(application *v1beta1.Application, _ *v1beta1.ApplicationDefinition) {
				application.Status.Applied.DefinitionDigest = "sha256:moved"
			},
			reason: "实际生效基线已变化",
		},
		{
			name: "the candidate digest moved",
			mutate: func(_ *v1beta1.Application, candidate *v1beta1.ApplicationDefinition) {
				candidate.Spec.Package.Digest = "sha256:moved"
			},
			reason: "候选定义与确认绑定的摘要不一致",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			candidate := flowDefinition(t, "2.0.0", "1")
			candidate.Name = "upgrade-b"
			old := flowDefinition(t, "1.0.0", "1")
			application := flowApplication(t, map[string]any{"mode": "desired"})
			application.Spec.DefinitionRef = candidate.Name
			baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
			suppressedRef := candidate.Name
			suppressedDigest := candidate.Spec.Package.Digest
			restoredDigest := baseline.applied.DefinitionDigest
			restoredRender := baseline.applied.RenderDigest
			application.Status = v1beta1.ApplicationStatus{
				ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
				Applied:      baseline.applied,
				UpgradeHold: &v1beta1.UpgradeHoldStatus{
					RollbackID:               "rollback-1",
					SuppressedDefinitionRef:  suppressedRef,
					SuppressedDigest:         suppressedDigest,
					RestoredDefinitionDigest: restoredDigest,
					RestoredRenderDigest:     restoredRender,
				},
			}
			record := retryUpgradeRecordFor(t, application, candidate, "confirmation-1", "rollback-1")
			testCase.mutate(application, candidate)
			store := &flowStore{}
			storeDefinition(t, store, candidate)
			changes := &recordedChanges{}
			controller := NewController(store, Options{Volumes: fixedVolumes{}, Changes: changes})

			if _, err := controller.takeoverRetryUpgrade(context.Background(), application, record, now); err != nil {
				t.Fatalf("refuse retryUpgrade: %v", err)
			}
			status := store.status
			if status == nil {
				t.Fatal("the refusal wrote no status")
			}
			if len(store.applies) != 0 {
				t.Fatalf("the refused retryUpgrade wrote %d objects", len(store.applies))
			}
			if status.UpgradeHold == nil {
				t.Fatal("the refusal dropped the upgrade hold")
			}
			if status.UpgradeHold.TakenOverConfirmationID != "" {
				t.Fatalf("takenOver = %q, want no confirmation taken over", status.UpgradeHold.TakenOverConfirmationID)
			}
			if testCase.replacedRollback != "" {
				if status.UpgradeHold.RollbackID != testCase.replacedRollback {
					t.Fatalf("rollbackId = %q, want the replacement hold %q kept", status.UpgradeHold.RollbackID, testCase.replacedRollback)
				}
			} else {
				if status.UpgradeHold.RollbackID == "" || status.UpgradeHold.RollbackID == "rollback-1" {
					t.Fatalf("rollbackId = %q, want a fresh identity for the corrected preflight", status.UpgradeHold.RollbackID)
				}
				if status.UpgradeHold.SuppressedDefinitionRef != suppressedRef ||
					status.UpgradeHold.SuppressedDigest != suppressedDigest ||
					status.UpgradeHold.RestoredDefinitionDigest != restoredDigest ||
					status.UpgradeHold.RestoredRenderDigest != restoredRender {
					t.Fatalf("upgradeHold = %+v, want the restored baseline facts kept", status.UpgradeHold)
				}
			}
			condition := requireCondition(t, status, ConditionUpgradeFailed)
			if !strings.Contains(condition.Message, testCase.reason) {
				t.Fatalf("UpgradeFailed = %+v, want reason %q", condition, testCase.reason)
			}
			failed := false
			for _, recorded := range changes.records {
				failed = failed || (recorded.Kind == change.KindUpgrade && recorded.State == change.StateFailed)
			}
			if !failed {
				t.Fatalf("change records = %+v, want a failed upgrade", changes.records)
			}
			if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
				t.Fatalf("deleted = %+v, want the refused record consumed", store.deleted)
			}
		})
	}
}
