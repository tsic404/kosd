package app

import (
	"context"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// Rollback refusal codes (C-120). A caller can branch on them, so they are
// stable like the control plane's error codes.
const (
	// RollbackRefusedNoTarget marks an instance without a recoverable previous
	// version.
	RollbackRefusedNoTarget = "noPreviousVersion"
	// RollbackRefusedConcurrent marks a version that moved, an upgrade in
	// flight, or a volume cut over since the target baseline.
	RollbackRefusedConcurrent = "concurrentChange"
	// RollbackRefusedConfig marks a baseline whose config cannot be restored.
	RollbackRefusedConfig = "configUnrecoverable"
	// RollbackRefusedIrreversible marks a rollback that would undo a change
	// C-34 refuses in the other direction.
	RollbackRefusedIrreversible = "irreversible"
)

// Rollback plan warning codes (C-62, C-120).
const (
	// RollbackWarningDataKept marks the fact that a version rollback restores
	// objects only: volume, file and database content stays as it is.
	RollbackWarningDataKept = "data-kept"
	// RollbackWarningRedacted marks config fields whose values the preflight
	// does not read back (C-14, C-120).
	RollbackWarningRedacted = "redacted"
)

// RollbackTarget is the previous successful version a rollback returns to, as
// the preflight binds it: the package digest, the successful manifest set and
// the config field names (C-120). Config values are not part of the answer: a
// preflight never reads a sensitive parameter back.
type RollbackTarget struct {
	// DefinitionDigest is the package digest of the target version.
	DefinitionDigest string `json:"definitionDigest"`
	// RenderDigest is the render digest of the manifest set it wrote.
	RenderDigest string `json:"renderDigest"`
	// SpecDigest is the digest of the spec that requested it.
	SpecDigest string `json:"specDigest,omitempty"`
	// DataFormat is the data format the package declared.
	DataFormat string `json:"dataFormat,omitempty"`
	// Manifests is the number of objects the successful manifest set holds.
	Manifests int `json:"manifests"`
	// Volumes are the volume declarations it was rendered with.
	Volumes []string `json:"volumes,omitempty"`
	// ConfigFields are the config fields the bound-in config carries.
	ConfigFields []string `json:"configFields,omitempty"`
}

// PlanWarning is a condition the preflight reports without refusing (C-62).
type PlanWarning struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// RollbackPlan is what a user rollback would do, computed without writing
// anything (C-62, C-120).
type RollbackPlan struct {
	// Target is the previous successful version.
	Target RollbackTarget `json:"target"`
	// Baseline is the render digest of the effective version the request was
	// judged against; a confirmation names it so a later change is visible.
	Baseline string `json:"baseline"`
	// ConfigChanges lists the config fields the rollback rewrites.
	ConfigChanges []v1beta1.ConfigChange `json:"configChanges,omitempty"`
	// RenderChanges lists the manifests the rollback creates, rewrites or
	// drops.
	RenderChanges []v1beta1.RenderChange `json:"renderChanges,omitempty"`
	// Irreversible lists the items that refuse the rollback (C-34, C-120).
	Irreversible []v1beta1.IrreversibleItem `json:"irreversible,omitempty"`
	// Warnings are the conditions that do not refuse it.
	Warnings []PlanWarning `json:"warnings,omitempty"`
}

// RollbackRefusal is one reason a rollback may not run, with the class of the
// reason (C-120).
type RollbackRefusal struct {
	// Code is one of the RollbackRefused constants.
	Code string `json:"code"`
	// Reason is the user-facing explanation.
	Reason string `json:"reason"`
}

// PlanRollback computes what a rollback to the previous successful version
// would change (C-120). It reads the stored baselines and the definition's
// config structure only; it writes nothing, and it returns no config value of a
// field the definition marks sensitive.
func PlanRollback(application *v1beta1.Application, definition *v1beta1.ApplicationDefinition) (RollbackPlan, *RollbackRefusal, error) {
	return planRollback(application, definition, false)
}

// PlanRollbackV1 computes the same rollback plan under the C-84 refusal
// priority the preview-confirm-v1 envelope requires (APPSTORE-C-88): a
// conflicting change is reported before a missing previous version, and a
// config that cannot be restored comes after both.
func PlanRollbackV1(application *v1beta1.Application, definition *v1beta1.ApplicationDefinition) (RollbackPlan, *RollbackRefusal, error) {
	return planRollback(application, definition, true)
}

func planRollback(application *v1beta1.Application, definition *v1beta1.ApplicationDefinition, v1 bool) (RollbackPlan, *RollbackRefusal, error) {
	plan := RollbackPlan{}
	current := application.Status.Applied
	previous := application.Status.PreviousApplied
	noTarget := current == nil || previous == nil || previous.DefinitionDigest == "" || previous.RenderDigest == ""
	concurrentPhase := application.Status.Phase != PhaseReady
	concurrentRollback := inFlightRollback(application)
	if !v1 && noTarget {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedNoTarget,
			Reason: "该实例没有可恢复的上一成功版本",
		}, nil
	}
	if concurrentPhase {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedConcurrent,
			Reason: "实例当前不在就绪状态，正在进行的变更会与回滚冲突",
		}, nil
	}
	if concurrentRollback {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedConcurrent,
			Reason: "该实例已有回滚在执行",
		}, nil
	}
	if v1 && noTarget {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedNoTarget,
			Reason: "该实例没有可恢复的上一成功版本",
		}, nil
	}
	claimsChanged := !noTarget && !sameClaims(current.Claims, previous.Claims)
	if v1 && claimsChanged {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedConcurrent,
			Reason: "卷迁移已经改变了绑定的声明，上一成功版本的清单不再适用",
		}, nil
	}
	if len(previous.Render) == 0 || previous.SpecDigest == "" {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedConfig,
			Reason: "上一成功版本没有保留可恢复的配置与清单",
		}, nil
	}
	previousConfig, err := decodeConfigValues(previous.Config)
	if err != nil {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedConfig,
			Reason: "上一成功版本的配置无法读取",
		}, nil
	}
	if !v1 && claimsChanged {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedConcurrent,
			Reason: "卷迁移已经改变了绑定的声明，上一成功版本的清单不再适用",
		}, nil
	}

	plan.Baseline = current.RenderDigest
	plan.Target = RollbackTarget{
		DefinitionDigest: previous.DefinitionDigest,
		RenderDigest:     previous.RenderDigest,
		SpecDigest:       previous.SpecDigest,
		DataFormat:       previous.DataFormat,
		Manifests:        len(previous.Render),
		Volumes:          append([]string(nil), previous.Volumes...),
		ConfigFields:     sortedKeys(previousConfig),
	}

	irreversible, err := volumeItems(context.Background(), nil, application, current.Volumes, previous.Volumes)
	if err != nil {
		return plan, nil, err
	}
	plan.Irreversible = append(plan.Irreversible, dataFormatItem(current, &target{applied: previous})...)
	plan.Irreversible = append(plan.Irreversible, irreversible.Irreversible...)

	configChanges, err := configDiff(current.Config, previous.Config)
	if err != nil {
		return plan, nil, err
	}
	sensitive := sensitiveFields(definition)
	redacted := false
	for index := range configChanges {
		if sensitive[configChanges[index].Field] {
			configChanges[index].From = ""
			configChanges[index].To = ""
			redacted = true
		}
	}
	plan.ConfigChanges = configChanges

	currentObjects, err := convergeApplied(current)
	if err != nil {
		return plan, nil, err
	}
	currentManifests, err := encodeManifests(currentObjects)
	if err != nil {
		return plan, nil, err
	}
	targetObjects, err := decodeManifests(previous.Render)
	if err != nil {
		return plan, nil, err
	}
	renderChanges, err := manifestDiff(currentManifests, targetObjects)
	if err != nil {
		return plan, nil, err
	}
	plan.RenderChanges = renderChanges

	plan.Warnings = append(plan.Warnings, PlanWarning{
		Code:    RollbackWarningDataKept,
		Message: "版本回滚只恢复对象与配置，不恢复卷、文件或数据库内容",
	})
	if redacted {
		plan.Warnings = append(plan.Warnings, PlanWarning{
			Code:    RollbackWarningRedacted,
			Message: "预检不回读敏感配置值；相关字段只给出字段名",
		})
	}
	if len(plan.Irreversible) > 0 {
		return plan, &RollbackRefusal{
			Code:   RollbackRefusedIrreversible,
			Reason: "回滚涉及不可逆项：" + describeIrreversible(plan.Irreversible),
		}, nil
	}
	return plan, nil, nil
}

// RollbackMatches reports whether one request still names the effective version
// and its predecessor (C-120). The control plane judges a submitted
// confirmation with it, and the reconciler judges the same pair again before
// any write, so a version that moved between the two is refused instead of
// being applied to the wrong state.
func RollbackMatches(application *v1beta1.Application, target, baseline string) bool {
	current := application.Status.Applied
	previous := application.Status.PreviousApplied
	if current == nil || previous == nil || target == "" || baseline == "" {
		return false
	}
	return target == previous.RenderDigest && baseline == current.RenderDigest
}

// inFlightRollback reports whether a rollback was accepted and has neither
// completed nor failed (C-120).
func inFlightRollback(application *v1beta1.Application) bool {
	rollback := application.Status.Rollback
	return rollback != nil && rollback.CompletedAt == nil && rollback.Failed == ""
}

// rollbackHolds reports whether the rolled-back baseline is still the effective
// one: it is, while the spec that asked for the rollback has not been written
// again (C-120). A later write is a new request and reconciles as one.
func rollbackHolds(application *v1beta1.Application, specDigest string) bool {
	rollback := application.Status.Rollback
	if rollback == nil || rollback.CompletedAt == nil || rollback.SpecDigest == "" {
		return false
	}
	return rollback.SpecDigest == specDigest
}

// acceptRollback consumes a rollback request: it judges the pair the
// confirmation named, records the target on the status and moves the phase to
// Upgrading so the next round performs it (C-120). Nothing is written to the
// cluster here, so a stale request leaves every object unchanged.
func (c *Controller) acceptRollback(ctx context.Context, application *v1beta1.Application, record *unstructured.Unstructured, now time.Time) (reconcile.Result, error) {
	target, _, _ := unstructured.NestedString(record.Object, "data", ActionTargetDigestKey)
	baseline, _, _ := unstructured.NestedString(record.Object, "data", ActionRollbackBaselineKey)
	request := string(record.GetUID())
	if inFlightRollback(application) || application.Status.Phase != PhaseReady {
		// Another change or rollback is already in flight: this queued request
		// must not overwrite the accepted state (C-120).
		if err := c.deleteRecord(ctx, record); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{RequeueAfter: readyResync}, nil
	}
	if !RollbackMatches(application, target, baseline) {
		if err := c.deleteRecord(ctx, record); err != nil {
			return reconcile.Result{}, err
		}
		return c.refuseRollback(ctx, application, "目标版本或生效版本已被其他变更替换，回滚未执行", target, baseline)
	}
	accepted := metav1.NewTime(now)
	status := baseStatus(application)
	status.Phase = PhaseUpgrading
	status.Rollback = &v1beta1.RollbackStatus{
		Target:       application.Status.PreviousApplied.DefinitionDigest,
		RenderDigest: target,
		Baseline:     baseline,
		SpecDigest:   application.Status.Applied.SpecDigest,
		AcceptedAt:   &accepted,
	}
	status.Upgrade = nil
	status.Conditions = state.Set(status.Conditions, state.Blocked(
		application.Generation, PhaseUpgrading, "回滚已受理，上一成功版本的清单正在应用"))
	c.recordChange(ctx, application, change.KindUserRollback, change.StateAccepted, request,
		application.Status.Applied.DefinitionDigest, application.Status.PreviousApplied.DefinitionDigest, "")
	if err := c.writeStatus(ctx, application, status); err != nil {
		return reconcile.Result{}, err
	}
	if err := c.deleteRecord(ctx, record); err != nil {
		return reconcile.Result{}, err
	}
	return reconcile.Result{RequeueAfter: time.Second}, nil
}

// refuseRollback reports a rollback request that no longer matches the stored
// state without writing any downstream object or changing the effective
// baseline (C-120).
func (c *Controller) refuseRollback(ctx context.Context, application *v1beta1.Application, reason, target, baseline string) (reconcile.Result, error) {
	status := baseStatus(application)
	status.Phase = application.Status.Phase
	if status.Phase == PhaseUpgrading {
		status.Phase = PhaseReady
	}
	status.Rollback = &v1beta1.RollbackStatus{RenderDigest: target, Target: target, Baseline: baseline, Failed: reason}
	status.Health = application.Status.Health
	status.Conditions = state.Set(status.Conditions, state.Blocked(application.Generation, ConditionRollbackFailed, reason))
	status.Conditions = withFailure(status.Conditions, application.Generation, ConditionRollbackFailed, reason)
	c.recordChange(ctx, application, change.KindUserRollback, change.StateFailed, "", "", "", reason)
	return reconcile.Result{RequeueAfter: readyResync}, c.writeStatus(ctx, application, status)
}

// performRollback applies the previous successful manifest set and makes it the
// effective baseline (C-120). The objects the effective version added and the
// target does not hold are removed, so the cluster carries the target version
// rather than the union of both. A version rollback restores objects and
// config, never volume, file or database content.
func (c *Controller) performRollback(ctx context.Context, application *v1beta1.Application, now time.Time) (reconcile.Result, error) {
	rollback := application.Status.Rollback
	current := application.Status.Applied
	previous := application.Status.PreviousApplied
	request := rollbackRequestKey(rollback)
	if current == nil || previous == nil || rollback.RenderDigest != previous.RenderDigest || rollback.Baseline != current.RenderDigest {
		return c.failRollback(ctx, application, "受理后生效版本已变化，回滚未执行", request)
	}
	targetObjects, err := decodeManifests(previous.Render)
	if err != nil {
		return c.failRollback(ctx, application, "上一成功版本的清单无法读取："+err.Error(), request)
	}
	resources := convergeManifests(application, frozenDefaults(application), targetObjects)
	observed, rendered, err := c.applyManifests(ctx, application, targetObjects, nil)
	if err != nil {
		return c.restoreAfterRollback(ctx, application, "回滚无法写入目标清单："+err.Error(), request, targetObjects)
	}
	if err := c.removeRolledBackObjects(ctx, application, targetObjects); err != nil {
		return c.restoreAfterRollback(ctx, application, "回滚无法撤除新版本的对象："+err.Error(), request, targetObjects)
	}
	completed := metav1.NewTime(now)
	status := baseStatus(application)
	status.Phase = PhaseReady
	status.Rendered = rendered
	status.Applied = withLifecycle(previous, application, resources)
	status.PreviousApplied = withLifecycle(current, application, resources)
	// The rollback keeps the restored baseline effective while the spec still
	// names the version it suppressed; the hold facts let a new preflight
	// confirm the takeover instead of re-applying the spec (KOSD-C-141).
	writeRollbackHold(&status, application.Spec.DefinitionRef, current.DefinitionDigest,
		previous.DefinitionDigest, previous.RenderDigest, holdRollbackID(rollback, completed.Time))
	status.Rollback = &v1beta1.RollbackStatus{
		Target:       previous.DefinitionDigest,
		RenderDigest: previous.RenderDigest,
		Baseline:     current.RenderDigest,
		SpecDigest:   rollback.SpecDigest,
		AcceptedAt:   rollback.AcceptedAt,
		CompletedAt:  &completed,
	}
	status.Upgrade = nil
	status.Drift = nil
	resetBudget(&status)
	status.Health = v1beta1.Health{State: c.applicationHealth(ctx, application, observed, CapabilityResult{}, application.Spec.Paused)}
	status.Resources, err = c.resourceStatus(ctx, application, resources)
	if err != nil {
		return reconcile.Result{}, err
	}
	status.Conditions = state.Set(status.Conditions, state.Applied(application.Generation, "上一成功版本重新成为生效基线"))
	status.Conditions = clearFailures(status.Conditions)
	c.recordChange(ctx, application, change.KindUserRollback, change.StateReady, request,
		current.DefinitionDigest, previous.DefinitionDigest, "")
	return reconcile.Result{RequeueAfter: readyResync}, c.writeStatus(ctx, application, status)
}

// removeRolledBackObjects deletes the objects the effective version wrote and
// the target version does not (C-120). A missing object is already gone and
// keeps the rollback idempotent.
func (c *Controller) removeRolledBackObjects(ctx context.Context, application *v1beta1.Application, target []*unstructured.Unstructured) error {
	kept := make(map[string]bool, len(target))
	for _, object := range target {
		kept[identityOfRef(objectRefOf(object))] = true
	}
	current := application.Status.Applied
	if current == nil {
		return nil
	}
	objects, err := convergeApplied(current)
	if err != nil {
		return err
	}
	for _, object := range objects {
		if kept[identityOfRef(objectRefOf(object))] {
			continue
		}
		ref := referenceOf(objectRefOf(object))
		namespace := ref.Namespace
		if namespace == "" {
			namespace = application.Spec.Namespace
		}
		if err := c.store.Delete(ctx, namespace, ref); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// restoreAfterRollback puts the effective version back after a rollback could
// not complete. It is the step C-120 makes mandatory: a failed rollback leaves
// the version the user had. Only a restore that fails as well ends in Failed.
func (c *Controller) restoreAfterRollback(ctx context.Context, application *v1beta1.Application, reason, request string, target []*unstructured.Unstructured) (reconcile.Result, error) {
	current := application.Status.Applied
	if current == nil {
		return c.failRollback(ctx, application, reason, request)
	}
	restore, err := decodeManifests(current.Render)
	if err != nil {
		return c.failRollback(ctx, application, reason+"；恢复发起前的版本失败："+err.Error(), request)
	}
	resources := convergeManifests(application, frozenDefaults(application), restore)
	observed, rendered, err := c.applyManifests(ctx, application, restore, nil)
	if err != nil {
		return c.failRollback(ctx, application, reason+"；恢复发起前的版本失败："+err.Error(), request)
	}
	// The target manifests may already be written when the rollback fails: the
	// restore removes the ones the restored baseline does not hold, so the
	// cluster ends on the version the user had rather than on both (C-120).
	if err := c.removeTargetOnlyObjects(ctx, application, target, restore); err != nil {
		return c.failRollback(ctx, application, reason+"；清理回滚目标对象失败："+err.Error(), request)
	}
	status := baseStatus(application)
	status.Phase = PhaseReady
	status.Rendered = rendered
	status.Applied = withLifecycle(current, application, resources)
	status.Rollback = rollbackFailure(application.Status.Rollback, reason)
	status.Health = v1beta1.Health{State: c.applicationHealth(ctx, application, observed, CapabilityResult{}, application.Spec.Paused)}
	status.Resources, err = c.resourceStatus(ctx, application, resources)
	if err != nil {
		return reconcile.Result{}, err
	}
	status.Conditions = state.Set(status.Conditions, state.Blocked(application.Generation, ConditionRollbackFailed, reason))
	status.Conditions = withFailure(status.Conditions, application.Generation, ConditionRollbackFailed, reason)
	c.recordChange(ctx, application, change.KindUserRollback, change.StateFailed, request, "", "", reason)
	return reconcile.Result{RequeueAfter: readyResync}, c.writeStatus(ctx, application, status)
}

// failRollback writes the one state a rollback that could not be completed
// leaves: the reason is kept, the phase never claims success, and the object is
// not shown as rolled back (C-120).
func (c *Controller) failRollback(ctx context.Context, application *v1beta1.Application, reason, request string) (reconcile.Result, error) {
	status := baseStatus(application)
	status.Phase = PhaseFailed
	status.NextRetryAt = nil
	status.Rollback = rollbackFailure(application.Status.Rollback, reason)
	status.Health = v1beta1.Health{State: v1beta1.HealthStateUnavailable}
	status.Conditions = state.Set(status.Conditions, state.Blocked(application.Generation, ConditionRollbackFailed, reason))
	status.Conditions = withFailure(status.Conditions, application.Generation, ConditionRollbackFailed, reason)
	c.recordChange(ctx, application, change.KindUserRollback, change.StateFailed, request, "", "", reason)
	return reconcile.Result{}, c.writeStatus(ctx, application, status)
}

// rollbackFailure keeps the request facts of a failed rollback and adds the
// reason, so a reader sees which target was not reached.
func rollbackFailure(rollback *v1beta1.RollbackStatus, reason string) *v1beta1.RollbackStatus {
	if rollback == nil {
		return &v1beta1.RollbackStatus{Failed: reason}
	}
	failed := rollback.DeepCopy()
	failed.Failed = reason
	failed.CompletedAt = nil
	return failed
}

// rollbackRequestKey identifies the request a rollback status belongs to, so
// the records of two rollbacks of the same target stay two records (C-123).
func rollbackRequestKey(rollback *v1beta1.RollbackStatus) string {
	if rollback == nil {
		return ""
	}
	return rollback.RenderDigest + "|" + rollback.Baseline
}

// recordChange writes one instance change record when the process keeps a
// history (C-123). A nil recorder keeps none and never fails the round.
func (c *Controller) recordChange(ctx context.Context, application *v1beta1.Application, kind change.Kind, state change.State, request, from, to, reason string) {
	if c.changes == nil {
		return
	}
	c.changes.Record(ctx, change.New(application, kind, state, request, from, to, reason, string(write.SubjectAPIProcess), c.clock()))
}

// sortedKeys lists the keys of a decoded config in sorted order, so a preflight
// answer is stable.
func sortedKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// sensitiveFields names the config fields whose values the read path must not
// return (C-31, C-14). The field list is where the marker lives, so a
// definition the caller does not hold redacts nothing it can name.
func sensitiveFields(definition *v1beta1.ApplicationDefinition) map[string]bool {
	sensitive := map[string]bool{}
	if definition == nil {
		return sensitive
	}
	for _, field := range definition.Spec.Config {
		if field.Sensitive {
			sensitive[field.Name] = true
		}
	}
	return sensitive
}

// InFlightRollback reports whether a rollback was accepted and has neither
// completed nor failed (C-120).
func InFlightRollback(application *v1beta1.Application) bool { return inFlightRollback(application) }

// promoteBaseline returns the baseline a completed change makes effective and
// the one it replaces (C-120). A change that re-records the same baseline — a
// claim cut-over, for instance — keeps the existing rollback target instead of
// losing it.
func promoteBaseline(application *v1beta1.Application, next *v1beta1.AppliedState) (*v1beta1.AppliedState, *v1beta1.AppliedState) {
	current := application.Status.Applied
	if current != nil && current.SpecDigest == next.SpecDigest && current.RenderDigest == next.RenderDigest {
		return next, application.Status.PreviousApplied
	}
	return next, current
}

// baselineVersion names the package digest the effective baseline was rendered
// from, for a change record that has to say what the instance ran before.
func baselineVersion(application *v1beta1.Application) string {
	if application.Status.Applied == nil {
		return ""
	}
	return application.Status.Applied.DefinitionDigest
}

// removeTargetOnlyObjects deletes the objects the rollback target wrote that the
// restored baseline does not hold, so a restore leaves the version the user had
// instead of the union of both (C-120). A missing object is already gone and
// keeps the restore idempotent.
func (c *Controller) removeTargetOnlyObjects(ctx context.Context, application *v1beta1.Application, target, restore []*unstructured.Unstructured) error {
	if len(target) == 0 {
		return nil
	}
	kept := make(map[string]bool, len(restore))
	for _, object := range restore {
		kept[identityOfRef(objectRefOf(object))] = true
	}
	for _, object := range target {
		if kept[identityOfRef(objectRefOf(object))] {
			continue
		}
		ref := referenceOf(objectRefOf(object))
		namespace := ref.Namespace
		if namespace == "" {
			namespace = application.Spec.Namespace
		}
		if err := c.store.Delete(ctx, namespace, ref); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// installPending reports whether the application has not reached a ready
// baseline yet, so a terminal failure ends its install rather than a later
// lifecycle change (C-123).
func installPending(application *v1beta1.Application) bool {
	switch application.Status.Phase {
	case "", PhasePending, PhaseInstalling:
		return true
	}
	return false
}
