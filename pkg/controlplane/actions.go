package controlplane

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/backup/drill"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// actionRequest is one user action on one application (C-33, C-66).
type actionRequest struct {
	// Kind is the object kind the action applies to: an Application, a
	// SystemComponent, or a BackupPolicy.
	Kind string `json:"kind"`
	// Namespace is the application's namespace.
	Namespace string `json:"namespace"`
	// Name is the application's name.
	Name string `json:"name"`
	// Action is one of the application actions.
	Action string `json:"action"`
	// TargetDigest is the digest a confirmation accepts as the new baseline
	// (C-35); only confirm carries it.
	TargetDigest string `json:"targetDigest,omitempty"`
	// BaselineDigest is the render digest of the effective version the rollback
	// preflight judged (C-120); only rollback carries it, and a confirmation
	// whose baseline is no longer the effective one is refused.
	BaselineDigest string `json:"baselineDigest,omitempty"`
	// Replicas is the target count of a scale action (C-66).
	Replicas *int32 `json:"replicas,omitempty"`
}

// actionResponse accepts an action and names the records it wrote (C-12).
type actionResponse struct {
	// Accepted is always true: a failed action is an error response.
	Accepted bool `json:"accepted"`
	// Ref is the one-shot action record the reconciler consumes.
	Ref *ObjectRef `json:"ref"`
	// Idempotent tells that the record was already in place.
	Idempotent bool `json:"idempotent,omitempty"`
}

// handleAction accepts a user action on an application. A lifecycle action
// travels as a one-shot record in the KOS namespace; the application reconciler
// reads it and deletes it. Stop, start and scale are spec writes the API
// performs on the user's behalf. Neither path puts a restart or an action
// trigger into the user spec (C-04, C-33, C-66).
func (s *Server) handleAction(w http.ResponseWriter, r *http.Request) {
	if s.refuseWrite(w) {
		return
	}
	var request actionRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		writeError(w, invalid("请求体不是合法的动作请求"))
		return
	}
	if request.Kind == "" {
		request.Kind = "Application"
	}
	if request.Kind == "SystemComponent" {
		s.handleComponentRelease(w, r, request)
		return
	}
	if request.Kind == "BackupPolicy" {
		s.handleBackupPolicyAction(w, r, request)
		return
	}
	if request.Kind != "Application" {
		writeError(w, invalidField("只有应用、系统组件与备份策略接受动作"))
		return
	}
	if request.Name == "" || request.Namespace == "" {
		writeError(w, invalidField("动作必须给出应用的名字与命名空间"))
		return
	}
	if !acceptsAction(request.Action) {
		writeError(w, invalidField("未知动作 "+request.Action))
		return
	}
	if request.Action == app.ActionConfirm && request.TargetDigest == "" {
		writeError(w, invalidField("确认必须给出目标摘要"))
		return
	}
	applicationType, ok := kernelType("Application")
	if !ok {
		writeError(w, internal(StageRead, "应用不是内核对象类"))
		return
	}
	ref := kernelRef("Application", request.Namespace, request.Name)
	ctx, cancel := context.WithTimeout(s.operations, s.timeout)
	defer cancel()

	stored, err := s.source.Get(ctx, applicationType, ref.Namespace, ref.Name)
	if err != nil {
		writeError(w, s.readFailure(err, ref))
		return
	}
	// An action is a write to the application's lifecycle, so the ownership
	// rules of C-59 judge it against the stored object (retry and orphan are
	// its owner's, or the global Owner's).
	grant, failure := s.authorize(r.Context(), VerbUpdate, ref, nil, stored.Object)
	if failure != nil {
		writeError(w, failure)
		return
	}
	actor := s.actorOfGrant(r.Context(), grant)
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, application); err != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, internal(StageRead, "读取应用状态失败").about(ref)))
		return
	}
	if application.DeletionTimestamp != nil && request.Action != app.ActionOrphan {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
			invalidField("应用正在卸载，不接受动作 "+request.Action).about(ref)))
		return
	}
	if failure := acceptAction(request, application); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, failure))
		return
	}
	if recordAction(request.Action) {
		record, created, failure := s.writeActionRecord(ctx, request.Action, application, request.TargetDigest, request.BaselineDigest)
		if failure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, failure))
			return
		}
		s.audit(ctx, actor, grant.Extension, ref, request.Action, ResultAccepted)
		writeJSON(w, http.StatusAccepted, actionResponse{Accepted: true, Ref: new(refOfObject(record)), Idempotent: !created})
		return
	}
	updated, changed, failure := s.writeApplicationAction(ctx, applicationType, request, stored.Object)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, failure))
		return
	}
	s.audit(ctx, actor, grant.Extension, ref, request.Action, ResultAccepted)
	response := actionResponse{Accepted: true, Ref: new(ref), Idempotent: !changed}
	if updated != nil {
		response.Ref = new(refOfObject(updated))
	}
	writeJSON(w, http.StatusAccepted, response)
}

// handleBackupPolicyAction accepts the on-demand drill (KOSD-C-83). The request
// names only the policy and the action: the target is the policy's newest
// successful run, and the deterministic RestoreJob name makes a repeated
// submission the same drill regardless of who asked.
func (s *Server) handleBackupPolicyAction(w http.ResponseWriter, r *http.Request, request actionRequest) {
	if request.Action != "drill" {
		writeError(w, invalidField("备份策略只接受 drill 动作"))
		return
	}
	if request.Name == "" || request.Namespace == "" {
		writeError(w, invalidField("动作必须给出策略的名字与命名空间"))
		return
	}
	policyType, ok := kernelType("BackupPolicy")
	if !ok {
		writeError(w, internal(StageRead, "备份策略不是内核对象类"))
		return
	}
	ref := kernelRef("BackupPolicy", request.Namespace, request.Name)
	ctx, cancel := context.WithTimeout(s.operations, s.timeout)
	defer cancel()
	stored, err := s.source.Get(ctx, policyType, ref.Namespace, ref.Name)
	if err != nil {
		writeError(w, s.readFailure(err, ref))
		return
	}
	grant, failure := s.authorize(r.Context(), VerbUpdate, ref, nil, stored.Object)
	if failure != nil {
		writeError(w, failure)
		return
	}
	actor := s.actorOfGrant(r.Context(), grant)
	policy := &v1beta1.BackupPolicy{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, policy); err != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
			internal(StageRead, "读取备份策略状态失败").about(ref)))
		return
	}
	if policy.DeletionTimestamp != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
			invalidField("策略正在删除，不接受动作 "+request.Action).about(ref)))
		return
	}
	run, found := drill.LatestSuccessfulRun(policy.Status)
	if !found {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
			invalidField("备份策略没有成功完成的运行，不能演练").about(ref)))
		return
	}
	restoreType, ok := kernelType("RestoreJob")
	if !ok {
		writeError(w, internal(StageApply, "恢复作业不是内核对象类"))
		return
	}
	name := drill.JobName(string(policy.UID), policy.Namespace, policy.Name, run.Path)
	job := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "RestoreJob",
		"metadata": map[string]any{
			"name":      name,
			"namespace": policy.Namespace,
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				drill.Label:       "true",
			},
		},
		"spec": map[string]any{
			"owner":  actor,
			"policy": policy.Name,
			"run":    run.Path,
			"drill":  true,
		},
	}}
	resource := s.dynamic.Resource(restoreType.GVR()).Namespace(policy.Namespace)
	idempotent := false
	if _, err := resource.Create(ctx, job, metav1.CreateOptions{}); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
				s.writeFailure(ctx, restoreType, err, refOfObject(job))))
			return
		}
		existing, readErr := resource.Get(ctx, name, metav1.GetOptions{})
		if readErr != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
				s.writeFailure(ctx, restoreType, readErr, refOfObject(job))))
			return
		}
		if !sameDrillJob(existing, job) {
			failure := conflict(refOfObject(job), fmt.Sprintf(
				"RestoreJob %q 已被其他对象占用，不是策略 %q 对运行 %q 的演练",
				name, policy.Name, run.Path), existing.Object)
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, failure))
			return
		}
		idempotent = true
	}
	s.audit(ctx, actor, grant.Extension, ref, request.Action, ResultAccepted)
	writeJSON(w, http.StatusAccepted, actionResponse{Accepted: true, Ref: new(ref), Idempotent: idempotent})
}

// sameDrillJob reports whether an object already holding the deterministic
// drill name is this policy's drill of this run. The owner is not compared:
// the first creation owns the job and a repeated submission by another
// authorized session addresses the same drill (KOSD-C-60, KOSD-C-83).
func sameDrillJob(existing, desired *unstructured.Unstructured) bool {
	if existing.GetName() != desired.GetName() || existing.GetNamespace() != desired.GetNamespace() {
		return false
	}
	labels := existing.GetLabels()
	if labels[markers.ManagedBy] != write.ManagedByValue || labels[drill.Label] != "true" {
		return false
	}
	for _, field := range [][]string{{"spec", "drill"}, {"spec", "policy"}, {"spec", "run"}} {
		want, _, _ := unstructured.NestedFieldCopy(desired.Object, field...)
		got, _, _ := unstructured.NestedFieldCopy(existing.Object, field...)
		if !reflect.DeepEqual(got, want) {
			return false
		}
	}
	return true
}

// AcceptsAction reports whether the action endpoint accepts one action value
// (C-22, C-56). A page entry names its action identity; this is the value the
// control plane accepts, so an entry that names another one is observable here
// before it is ever offered.
func AcceptsAction(action string) bool { return acceptsAction(action) }

// acceptsAction is the action whitelist itself: the endpoint and the exported
// predicate cannot drift apart (C-33, C-56, C-66).
func acceptsAction(action string) bool {
	switch action {
	case app.ActionRetry, app.ActionOrphan, app.ActionRestart, app.ActionReinstall,
		app.ActionStop, app.ActionStart, app.ActionScale, app.ActionConfirm,
		app.ActionRollback:
		return true
	}
	return false
}

// recordAction reports whether an action travels as a one-shot record instead of
// a spec write (C-33, C-66, C-120).
func recordAction(action string) bool {
	switch action {
	case app.ActionRetry, app.ActionOrphan, app.ActionRestart, app.ActionReinstall,
		app.ActionConfirm, app.ActionRollback:
		return true
	default:
		return false
	}
}

// writeApplicationAction performs the spec write of stop, start or scale. It
// updates the stored object under its resourceVersion, so a concurrent write
// loses with a 409 instead of being silently overwritten (C-05, C-66).
func (s *Server) writeApplicationAction(ctx context.Context, applicationType ObjectType, request actionRequest, live map[string]any) (*unstructured.Unstructured, bool, *Error) {
	before := &unstructured.Unstructured{Object: live}
	ref := refOfObject(before)
	updated := before.DeepCopy()
	spec, found, err := unstructured.NestedMap(updated.Object, "spec")
	if err != nil {
		return nil, false, invalidField("spec 无法读取: " + err.Error()).about(ref)
	}
	if !found {
		spec = map[string]any{}
	}
	changed := false
	switch request.Action {
	case app.ActionStop:
		if paused, _, _ := unstructured.NestedBool(spec, "paused"); !paused {
			spec["paused"] = true
			changed = true
		}
	case app.ActionStart:
		if _, present := spec["paused"]; present {
			delete(spec, "paused")
			changed = true
		}
	case app.ActionScale:
		if request.Replicas == nil {
			return nil, false, invalidField("scale 必须给出 replicas").about(ref)
		}
		storedReplicas, present, _ := unstructured.NestedInt64(spec, "replicas")
		if !present || storedReplicas != int64(*request.Replicas) {
			spec["replicas"] = int64(*request.Replicas)
			changed = true
		}
	}
	if !changed {
		return before, false, nil
	}
	if err := unstructured.SetNestedMap(updated.Object, spec, "spec"); err != nil {
		return nil, false, internal(StageApply, "动作无法写入应用").about(ref)
	}
	resource := s.dynamic.Resource(applicationType.GVR()).Namespace(ref.Namespace)
	result, err := resource.Update(ctx, updated, metav1.UpdateOptions{FieldManager: "kos-api"})
	if err != nil {
		return nil, false, s.writeFailure(ctx, applicationType, err, ref)
	}
	return result, true, nil
}

// acceptAction checks the phase an action may leave (C-33, C-66).
func acceptAction(request actionRequest, application *v1beta1.Application) *Error {
	switch request.Action {
	case app.ActionRetry:
		if application.Status.Phase != app.PhaseFailed {
			// A rolled-back upgrade is retried the same way: the application
			// stays Ready and the record clears the failed attempt (C-34).
			if application.Status.Upgrade == nil || !application.Status.Upgrade.RolledBack {
				return invalidField("retry 只对 Failed 或已回滚升级的应用有效")
			}
		}
	case app.ActionOrphan:
		if application.Status.Phase != app.PhaseUninstalling {
			return invalidField("orphan 只对 Uninstalling 的应用有效")
		}
		if application.Status.Uninstall == nil || len(application.Status.Uninstall.Blocked) == 0 {
			return invalidField("orphan 需要非空的卸载阻塞清单")
		}
		if !application.Status.Uninstall.Stalled {
			return invalidField("orphan 只在卸载阻塞超过十分钟后可用；先修复阻塞对象")
		}
	case app.ActionConfirm:
		condition, present := state.Find(application.Status.Conditions, api.ConditionReconciled)
		if !present || condition.Status != metav1.ConditionFalse || condition.Reason != app.ReasonExternalChangePending {
			return invalidField("confirm 只对外部改动待确认的应用有效")
		}
	case app.ActionRestart:
		if application.Status.Phase != app.PhaseReady && application.Status.Phase != app.PhaseUpgrading {
			return invalidField("restart 只对已安装的应用有效")
		}
	case app.ActionReinstall:
		// A crashed provider leaves a Ready application Degraded and a failed
		// install leaves it Failed: both are reinstalled from the current spec
		// (C-56). An upgrade in flight keeps its own flow (C-34): a reinstall
		// would apply the new render without its preflight.
		switch application.Status.Phase {
		case app.PhaseReady, app.PhaseFailed:
		default:
			return invalidField("reinstall 只对已安装或失败的应用有效")
		}
	case app.ActionScale:
		if request.Replicas == nil || *request.Replicas < 0 {
			return invalidField("scale 必须给出非负的 replicas")
		}
	case app.ActionRollback:
		// A rollback returns the instance to the version immediately before
		// the effective one; both digests come from the stored status, never
		// from the request, and the request must name the pair the preflight
		// judged (C-120).
		if application.Status.Phase != app.PhaseReady {
			return invalidField("rollback 只对就绪的实例有效")
		}
		if app.InFlightRollback(application) {
			return invalidField("该实例已有回滚在执行")
		}
		if application.Status.Applied == nil || application.Status.PreviousApplied == nil {
			return invalidField("该实例没有可恢复的上一成功版本")
		}
		if !app.RollbackMatches(application, request.TargetDigest, request.BaselineDigest) {
			return conflict(kernelRef("Application", application.Namespace, application.Name),
				"回滚预检已失效：目标版本或生效版本已变化，请重新预检", nil)
		}
	}
	return nil
}

// systemNamespace is the installation namespace the API process writes its
// action records into (KOSD-C-102).
func (s *Server) systemNamespace() string {
	if s.namespace != "" {
		return s.namespace
	}
	return api.SystemNamespace
}

// writeActionRecord writes the one-shot record of one action. A record already
// in place makes the request idempotent (C-12). A confirmation also carries the
// digest of the spec that was stored when the user submitted it, so the
// reconciler judges the three-way agreement of C-35.
func (s *Server) writeActionRecord(ctx context.Context, action string, application *v1beta1.Application, targetDigest, baselineDigest string) (*unstructured.Unstructured, bool, *Error) {
	uid := string(application.UID)
	data := map[string]any{
		app.ActionDataKey: application.Namespace + "/" + application.Name,
	}
	switch action {
	case app.ActionConfirm:
		digest, err := app.SpecDigest(application.Spec)
		if err != nil {
			return nil, false, internal(StageApply, "计算应用 spec 摘要失败").about(kernelRef("Application", application.Namespace, application.Name))
		}
		data[app.ActionTargetDigestKey] = targetDigest
		data[app.ActionSpecDigestKey] = digest
	case app.ActionRollback:
		data[app.ActionTargetDigestKey] = targetDigest
		data[app.ActionRollbackBaselineKey] = baselineDigest
	}
	name := app.ActionRecordName(uid, action)
	switch action {
	case app.ActionConfirm:
		name = app.ConfirmRecordName(uid, targetDigest)
	case app.ActionRollback:
		name = app.RollbackRecordName(uid, targetDigest, baselineDigest)
	}
	namespace := s.systemNamespace()
	record := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
			"labels": map[string]any{
				markers.ManagedBy:    write.ManagedByValue,
				app.ActionLabel:      action,
				app.ActionOwnerLabel: uid,
			},
		},
		"data": data,
	}}
	resource := s.dynamic.Resource(configMapType.GVR()).Namespace(namespace)
	created, err := resource.Create(ctx, record, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			stored, readErr := resource.Get(ctx, record.GetName(), metav1.GetOptions{})
			if readErr != nil {
				return nil, false, s.writeFailure(ctx, configMapType, readErr, refOfObject(record))
			}
			return stored, false, nil
		}
		return nil, false, s.writeFailure(ctx, configMapType, err, refOfObject(record))
	}
	return created, true, nil
}

// refOfObject reads the identity of an object into the API's reference shape.
func refOfObject(object *unstructured.Unstructured) ObjectRef {
	return ObjectRef{
		Group:     object.GroupVersionKind().Group,
		Kind:      object.GetKind(),
		Namespace: object.GetNamespace(),
		Name:      object.GetName(),
	}
}

// configMapType is the class the action records live in (C-04).
var configMapType = ObjectType{Group: "", Version: "v1", Kind: "ConfigMap", Resource: "configmaps", Namespaced: true}
