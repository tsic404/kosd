package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
)

// RetryUpgradeBasisDigest binds the instance and candidate facts a retryUpgrade
// takeover verifies before taking over (KOSD-C-141). Both the API process and
// the application reconciler derive it from the Application and the candidate
// definition; the catalogue listing state is ordered at confirmation and is
// deliberately not re-verified here.
func RetryUpgradeBasisDigest(application *v1beta1.Application, candidateName, candidateUID, candidateDigest string) (string, error) {
	specDigest, err := SpecDigest(application.Spec)
	if err != nil {
		return "", err
	}
	appliedDigest, appliedRender := "", ""
	if application.Status.Applied != nil {
		appliedDigest = application.Status.Applied.DefinitionDigest
		appliedRender = application.Status.Applied.RenderDigest
	}
	previousDigest, previousRender := "", ""
	if application.Status.PreviousApplied != nil {
		previousDigest = application.Status.PreviousApplied.DefinitionDigest
		previousRender = application.Status.PreviousApplied.RenderDigest
	}
	rollbackID, suppressedRef, suppressedDigest, restoredDigest, restoredRender := "", "", "", "", ""
	if hold := application.Status.UpgradeHold; hold != nil {
		rollbackID = hold.RollbackID
		suppressedRef = hold.SuppressedDefinitionRef
		suppressedDigest = hold.SuppressedDigest
		restoredDigest = hold.RestoredDefinitionDigest
		restoredRender = hold.RestoredRenderDigest
	}
	return digestOf([]byte(strings.Join([]string{
		string(application.UID), specDigest, appliedDigest, appliedRender,
		previousDigest, previousRender, rollbackID, suppressedRef, suppressedDigest,
		restoredDigest, restoredRender, candidateName, candidateUID, candidateDigest,
	}, "\x00"))), nil
}

// writeRollbackHold records the C-141 hold of one completed rollback on the
// status the same commit writes: the rollback identity, the spec definitionRef
// the rollback kept from being re-applied and the package and render digests of
// the restored baseline (KOSD-C-141).
func writeRollbackHold(status *v1beta1.ApplicationStatus, suppressedRef, suppressedDigest,
	restoredDigest, restoredRenderDigest, rollbackID string) {
	status.UpgradeHold = &v1beta1.UpgradeHoldStatus{
		RollbackID:               rollbackID,
		SuppressedDefinitionRef:  suppressedRef,
		SuppressedDigest:         suppressedDigest,
		RestoredDefinitionDigest: restoredDigest,
		RestoredRenderDigest:     restoredRenderDigest,
	}
}

// holdRollbackID draws the identity of one completed rollback from the rollback
// status and its completion instant. A new rollback gets a new identity, so a
// retryUpgrade confirms the hold that produced it (KOSD-C-141).
func holdRollbackID(rollback *v1beta1.RollbackStatus, completed time.Time) string {
	key := rollbackRequestKey(rollback)
	if completed.IsZero() {
		return key
	}
	return key + "@" + completed.UTC().Format(time.RFC3339Nano)
}

// rollbackCycleRequest draws the identity of one automatic rollback cycle from
// the failed target it rolled back and its completion instant (KOSD-C-141).
func rollbackCycleRequest(application *v1beta1.Application, completed time.Time) string {
	request, _ := rollbackCycle(application)
	if completed.IsZero() {
		return request
	}
	return request + "@" + completed.UTC().Format(time.RFC3339Nano)
}

// holdActive reports whether the restored baseline must be kept because a
// rollback hold is in force. It is true through the C-120 rollback status while
// the spec that asked for the rollback is unchanged, or through the C-141
// hold while the spec definitionRef is still the suppressed one and the
// effective baseline is still the restored one (KOSD-C-141).
func holdActive(application *v1beta1.Application, specDigest string) bool {
	if rollbackHolds(application, specDigest) {
		return true
	}
	hold := application.Status.UpgradeHold
	if hold == nil || hold.SuppressedDefinitionRef == "" {
		return false
	}
	if application.Spec.DefinitionRef != hold.SuppressedDefinitionRef {
		return false
	}
	if application.Status.Applied == nil || application.Status.Applied.DefinitionDigest != hold.RestoredDefinitionDigest {
		return false
	}
	return true
}

// takeoverRetryUpgrade consumes one retryUpgrade action record: it verifies the
// hold the confirmation bound still holds, takes over the spec target in the
// same status commit that removes the hold, and lets the C-34 upgrade proceed.
// A confirmation of a hold that was already taken over, or one whose facts no
// longer match, fails and advances the hold so a fresh preflight is allowed
// (KOSD-C-141).
func (c *Controller) takeoverRetryUpgrade(ctx context.Context, application *v1beta1.Application, record *unstructured.Unstructured, now time.Time) (reconcile.Result, error) {
	request := string(record.GetUID())
	confirmationID, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryConfirmationKey)
	rollbackID, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryRollbackKey)
	recordRef, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryDefinitionRefKey)
	candidateDigest, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryCandidateDigestKey)
	hold := application.Status.UpgradeHold

	status := baseStatus(application)
	switch {
	case hold == nil:
		return c.failRetryUpgrade(ctx, application, record, status, request, "该实例没有可接管的回滚保持事实")
	case rollbackID != "" && hold.RollbackID != rollbackID:
		return c.failRetryUpgrade(ctx, application, record, status, request, "回滚保持事实已被新的回滚替换")
	case recordRef != application.Spec.DefinitionRef:
		return c.failRetryUpgrade(ctx, application, record, status, request, "期望定义引用已变化，回滚保持事实不再匹配")
	case application.Status.Applied == nil || application.Status.Applied.DefinitionDigest != hold.RestoredDefinitionDigest ||
		application.Status.Applied.RenderDigest != hold.RestoredRenderDigest:
		return c.failRetryUpgrade(ctx, application, record, status, request, "实际生效基线已变化，回滚保持事实不再匹配")
	case hold.TakenOverConfirmationID == confirmationID:
		// The same confirmation was already taken over: consuming the record is
		// the only idempotent action (KOSD-C-141).
		if err := c.deleteRecord(ctx, record); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{RequeueAfter: readyResync}, nil
	case hold.TakenOverConfirmationID != "":
		return c.failRetryUpgrade(ctx, application, record, status, request, "该回滚保持已被另一确认接管")
	}

	// Verify the candidate the confirmation previewed is still the definition the
	// suppressed reference resolves to: a definition whose digest moved makes the
	// takeover stale (KOSD-C-141).
	candidate, err := c.definition(ctx, application.Spec.DefinitionRef)
	if err != nil {
		return reconcile.Result{}, err
	}
	if candidate == nil || candidate.Spec.Package.Digest != candidateDigest {
		return c.failRetryUpgrade(ctx, application, record, status, request, "候选定义与确认绑定的摘要不一致")
	}
	basisDigest, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryBasisKey)
	expectedBasis, basisErr := RetryUpgradeBasisDigest(application, candidate.Name, string(candidate.UID), candidate.Spec.Package.Digest)
	if basisErr != nil {
		return reconcile.Result{}, basisErr
	}
	if basisDigest == "" || basisDigest != expectedBasis {
		return c.failRetryUpgrade(ctx, application, record, status, request, "实例依据与确认绑定的预览依据不一致")
	}

	// The takeover persists in one status commit: the hold is removed and the
	// reverted-target report is cleared, so the next round runs the C-34 upgrade
	// from the restored baseline (KOSD-C-141).
	status.Phase = PhaseReady
	status.UpgradeHold = nil
	status.Upgrade = nil
	status.Conditions = state.Set(status.Conditions, state.Applied(
		application.Generation, "回滚保持已接管，升级按 C-34 继续推进"))
	if err := c.writeStatus(ctx, application, status); err != nil {
		return reconcile.Result{}, err
	}
	if err := c.deleteRecord(ctx, record); err != nil {
		return reconcile.Result{}, err
	}
	return reconcile.Result{RequeueAfter: time.Second}, nil
}

// failRetryUpgrade records why a retryUpgrade action cannot take over the spec
// target. When the hold the confirmation bound is still in force, its restored
// baseline facts are kept and the rollback identity advances, so a corrected
// preflight gets a fresh receipt key and can be confirmed once (KOSD-C-141).
// The record is consumed so it cannot fire again.
func (c *Controller) failRetryUpgrade(ctx context.Context, application *v1beta1.Application, record *unstructured.Unstructured, status v1beta1.ApplicationStatus, request, reason string) (reconcile.Result, error) {
	rollbackID, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryRollbackKey)
	confirmationID, _, _ := unstructured.NestedString(record.Object, "data", ActionRetryConfirmationKey)
	if application.Status.UpgradeHold != nil && rollbackID != "" &&
		application.Status.UpgradeHold.RollbackID == rollbackID {
		held := *application.Status.UpgradeHold
		held.RollbackID = refusedRollbackID(held.RollbackID, confirmationID, request)
		held.TakenOverConfirmationID = ""
		status.UpgradeHold = &held
	}
	status.Phase = application.Status.Phase
	status.Health = application.Status.Health
	status.Conditions = withFailure(status.Conditions, application.Generation, ConditionUpgradeFailed, reason)
	c.recordChange(ctx, application, change.KindUpgrade, change.StateFailed, request,
		application.Status.Applied.DefinitionDigest, "", reason)
	if err := c.writeStatus(ctx, application, status); err != nil {
		return reconcile.Result{}, err
	}
	if err := c.deleteRecord(ctx, record); err != nil {
		return reconcile.Result{}, err
	}
	return reconcile.Result{RequeueAfter: readyResync}, nil
}

// refusedRollbackID advances the identity of a hold whose retryUpgrade
// takeover was refused. The restored baseline stays held, but the refused
// confirmation must not reserve the receipt key of the corrected one
// (KOSD-C-141).
func refusedRollbackID(rollbackID, confirmationID, recordUID string) string {
	key := confirmationID
	if key == "" {
		key = recordUID
	}
	if key == "" {
		key = "refused"
	}
	sum := sha256.Sum256([]byte(rollbackID + "\x00" + key))
	return rollbackID + "@refused-" + hex.EncodeToString(sum[:6])
}
