package controlplane

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// PlaceholderLabel marks an object an accepted set wrote as a placeholder: the
// object exists so a caller reads its terminal state from it, and the read
// projections hide it until it carries the desired state (C-13). It is a plain
// label, not a C-02 marker: the object is coordination state the control plane
// owns, and the label disappears with the placeholder.
const PlaceholderLabel = "kos.tsic.top/placeholder"

// PlaceholderPlanLabel names the accepted plan that staged a placeholder. Two
// concurrent plans can aim at the same name; the label keeps one from adopting
// the other's staging state (C-05, C-13).
const PlaceholderPlanLabel = "kos.tsic.top/placeholder-plan"

// placeholderCondition records the terminal state of a placeholder whose
// materialization failed, so the reason is readable from the object (C-13).
const placeholderCondition = "PlaceholderFailed"

func (s *Server) preparePlaceholderPlan(ctx context.Context, lease UserWriteLease, placeholder *unstructured.Unstructured, identity string) *Error {
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return pendingWriteError("读取占位阶段失败")
	}
	if record.StagePlan != "" {
		return nil
	}
	if record.Stage != UserWriteStagePlaceholderIntent {
		return pendingWriteError("当前阶段不接受占位派发")
	}
	plan := stagePlanFor(ctx, VerbCreate, placeholder.Object, "", "", "")
	plan.PlanIdentity = identity
	encoded, failure := encodeStagePlan(plan)
	if failure != nil {
		return failure
	}
	ok, err := lease.PreparePlaceholder(ctx, encoded)
	if err != nil || !ok {
		return pendingWriteError("记录占位派发阶段失败")
	}
	return nil
}

// confirmPlaceholderStage advances placeholder_intent only when the executor
// confirmed the exact placeholder UID and the authoritative readback still has
// that UID and the original plan's placeholder labels (KOSD-C-105,
// KOSD-C-128). A same-name object with another UID never confirms.
func (s *Server) confirmPlaceholderStage(ctx context.Context, lease UserWriteLease, result ExtensionWriteResult, object desiredObject, identity string) (types.UID, *Error) {
	if result.UID == "" {
		return "", pendingWriteError("占位缺少执行器确证的 UID")
	}
	if result.ResourceVersion == "" {
		return "", pendingWriteError("占位缺少执行器确证的提交版本")
	}
	current, err := s.authoritativeGet(ctx, object.Type, object.Ref)
	if err != nil || current.GetUID() == "" {
		return "", pendingWriteError("读取已创建占位失败")
	}
	if string(current.GetUID()) != string(result.UID) {
		return "", pendingWriteError("占位对象 UID 与执行器确证不一致")
	}
	labels := current.GetLabels()
	if labels[PlaceholderLabel] == "" || labels[PlaceholderPlanLabel] != identity {
		return "", pendingWriteError("占位标签与原计划绑定不一致")
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return "", pendingWriteError("读取占位阶段失败")
	}
	ok, err := lease.ConfirmPlaceholder(ctx, record.WriteID, string(result.UID), result.ResourceVersion)
	if err != nil || !ok {
		return "", pendingWriteError("确认占位阶段失败")
	}
	return result.UID, nil
}

func (s *Server) failPlaceholderIntent(ctx context.Context, lease UserWriteLease, failure *Error) {
	if lease == nil || failure == nil || failure.SideEffects == SideEffectsUnknown {
		return
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return
	}
	if record.StagePlan == "" {
		return
	}
	s.failUserWriteStage(ctx, lease, UserWriteStagePlaceholderIntent, record.WriteID, failure,
		desiredObject{Ref: record.Ref, Type: record.Type}, "", "")
}

// stagePlaceholder writes the placeholder of one accepted create: identity,
// attribution and the owner the request was granted under, but no spec, so it
// carries no reference while it waits (C-13, C-97). An object that already
// exists is left alone: it is not this request's placeholder.
func (s *Server) stagePlaceholder(ctx context.Context, object desiredObject, identity string) (types.UID, *Error) {
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	placeholder := s.placeholderFor(object, identity)

	lease := userWriteLeaseFrom(ctx)
	if lease != nil {
		if failure := s.preparePlaceholderPlan(ctx, lease, placeholder, identity); failure != nil {
			return "", failure
		}
	}

	if staged, handled, failure := s.submitExtensionResult(ctx, VerbCreate, object.Type, object.Ref, placeholder.Object, "", "", "", false); handled {
		if failure == nil {
			if lease != nil {
				return s.confirmPlaceholderStage(ctx, lease, staged, object, identity)
			}
			if staged.UID != "" {
				return staged.UID, nil
			}
			existing, readErr := s.awaitObject(ctx, object.Type, object.Ref)
			if readErr != nil {
				return "", s.writeFailure(ctx, object.Type, readErr, object.Ref)
			}
			return types.UID(textIn(existing.Object, "metadata", "uid")), nil
		}
		if failure.SideEffects == SideEffectsUnknown {
			return "", failure
		}
		if failure.Code == CodeConflict || failure.Code == CodeObjectExists {
			existing, readErr := s.authoritativeGet(ctx, object.Type, object.Ref)
			if readErr == nil &&
				existing.GetLabels()[PlaceholderLabel] != "" &&
				existing.GetLabels()[PlaceholderPlanLabel] == identity {
				if lease == nil {
					return existing.GetUID(), nil
				}
				// An admitted replay still needs the executor's confirmed UID
				// for this exact dispatch before it can confirm the
				// placeholder (KOSD-C-105, KOSD-C-128).
				if recovered, ok := s.recoverPlaceholderResult(ctx, lease, object, identity, existing.GetUID()); ok {
					return s.confirmPlaceholderStage(ctx, lease, recovered, object, identity)
				}
				return "", pendingWriteError("占位对象存在，但执行器尚未确证本次派发")
			}
			if lease != nil {
				s.failPlaceholderIntent(ctx, lease, failure)
			}
			return "", (&Error{
				Code:               CodeObjectExists,
				Message:            "对象 " + object.Ref.String() + " 已被另一个写入创建，本次批量创建不覆盖它",
				Stage:              StageApply,
				RequiresUserAction: true,
				SideEffects:        SideEffectsNone,
			}).about(object.Ref)
		}
		if lease != nil {
			s.failPlaceholderIntent(ctx, lease, failure)
		}
		return "", failure
	}

	created, err := resource.Create(ctx, placeholder, metav1.CreateOptions{})
	if err == nil {
		if lease != nil {
			if created != nil {
				return s.confirmPlaceholderStage(ctx, lease, ExtensionWriteResult{
					UID: created.GetUID(), ResourceVersion: created.GetResourceVersion(),
				}, object, identity)
			}
			return "", pendingWriteError("占位创建没有返回 UID")
		}
		return created.GetUID(), nil
	}
	if !apierrors.IsAlreadyExists(err) {
		failure := s.writeFailure(ctx, object.Type, err, object.Ref)
		if lease != nil && failure.SideEffects != SideEffectsUnknown {
			s.failPlaceholderIntent(ctx, lease, failure)
		}
		return "", failure
	}
	// The name is taken. A placeholder this request wrote earlier is its own
	// staging state and is adopted; a formal object is not, and this request must
	// not rewrite it (C-05, C-12, C-60).
	existing, readErr := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if readErr != nil {
		failure := s.writeFailure(ctx, object.Type, readErr, object.Ref)
		if lease != nil && failure.SideEffects != SideEffectsUnknown {
			s.failPlaceholderIntent(ctx, lease, failure)
		}
		return "", failure
	}
	if existing.GetLabels()[PlaceholderLabel] == "" || existing.GetLabels()[PlaceholderPlanLabel] != identity {
		failure := (&Error{
			Code:               CodeObjectExists,
			Message:            "对象 " + object.Ref.String() + " 已被另一个写入创建，本次批量创建不覆盖它",
			Stage:              StageApply,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(object.Ref)
		if lease != nil {
			s.failPlaceholderIntent(ctx, lease, failure)
		}
		return "", failure
	}
	if lease != nil {
		if recovered, ok := s.recoverPlaceholderResult(ctx, lease, object, identity, existing.GetUID()); ok {
			return s.confirmPlaceholderStage(ctx, lease, recovered, object, identity)
		}
		return "", pendingWriteError("占位对象存在，但执行器尚未确证本次派发")
	}
	return existing.GetUID(), nil
}

// recoverPlaceholderResult queries the executor for a confirmed result of the
// current placeholder dispatch and accepts it only when the UID matches the
// authoritative object (KOSD-C-105).
func (s *Server) recoverPlaceholderResult(ctx context.Context, lease UserWriteLease, object desiredObject, identity string, authoritativeUID types.UID) (ExtensionWriteResult, bool) {
	if s.extensionWriter == nil {
		return ExtensionWriteResult{}, false
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found || record.StagePlan == "" {
		return ExtensionWriteResult{}, false
	}
	plan, ok := decodeStagePlan(record.StagePlan)
	if !ok || plan.Verb != VerbCreate || plan.PlanIdentity != identity {
		return ExtensionWriteResult{}, false
	}
	recoverer, ok := s.extensionWriter.(ExtensionWriteStateRecovery)
	if !ok {
		return ExtensionWriteResult{}, false
	}
	state, err := recoverer.RecoverWriteState(ctx, s.extensionWriteForStage(record, plan, s.installFor(object.Type)))
	if err != nil || state.State != WriteRecoveryConfirmed || state.Failure != nil {
		return ExtensionWriteResult{}, false
	}
	if state.UID == "" || state.UID != authoritativeUID {
		return ExtensionWriteResult{}, false
	}
	return ExtensionWriteResult{UID: state.UID, ResourceVersion: state.ResourceVersion}, true
}

// placeholderFor builds the exact placeholder object one staged create
// dispatches and persists before acceptance (KOSD-C-13, KOSD-C-105).
func (s *Server) placeholderFor(object desiredObject, identity string) *unstructured.Unstructured {
	placeholder := object.Object.DeepCopy()
	// The placeholder keeps the desired spec minus every declared reference
	// path, so the class's own schema accepts it and it carries no reference
	// while it waits (C-13, C-97). A field the class requires can therefore
	// never be dropped by staging: the desired object already carries it.
	if class, ok := s.referenceClass(object.Object); ok {
		for _, declaration := range class.References {
			unstructured.RemoveNestedField(placeholder.Object, strings.Split(declaration.Path, ".")...)
		}
	}
	labels := placeholder.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[PlaceholderLabel] = "true"
	labels[PlaceholderPlanLabel] = identity
	placeholder.SetLabels(labels)
	return placeholder
}

// materializePlaceholder turns one placeholder into the object the set asked
// for: the desired state is applied and the placeholder label drops, which is the
// only read-side difference between the two (C-13).
func (s *Server) materializePlaceholder(ctx context.Context, object desiredObject, staged types.UID) (failure *Error) {
	_, _, failure = s.materializePlaceholderTracked(ctx, object, staged)
	return failure
}

func (s *Server) materializeStageMeta(ctx context.Context, record UserWriteRecord) userWriteStageMeta {
	meta := userWriteStageMetaFrom(ctx)
	if record.RecoveryPlan != "" {
		var plan UserWriteRecoveryPlan
		if err := json.Unmarshal([]byte(record.RecoveryPlan), &plan); err == nil {
			if meta.PlanIdentity == "" {
				meta.PlanIdentity = plan.PlanIdentity
			}
			if meta.Actor == "" {
				meta.Actor = plan.Actor
			}
			if meta.AccountID == "" {
				meta.AccountID = plan.AccountID
			}
			if meta.Role == "" {
				meta.Role = plan.Role
			}
			if meta.SessionHash == "" {
				meta.SessionHash = plan.SessionHash
			}
			if meta.Extension == "" {
				meta.Extension = plan.Extension
			}
		}
	}
	return meta
}

func (s *Server) prepareFormalizationStage(ctx context.Context, lease UserWriteLease, current *unstructured.Unstructured, updated *unstructured.Unstructured) (string, *Error) {
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return "", pendingWriteError("读取正式化阶段失败")
	}
	if record.Stage == UserWriteStageFormalizationIntent && record.StagePlan != "" {
		return record.WriteID, nil
	}
	if record.Stage != UserWriteStagePlaceholderConfirmed {
		return "", pendingWriteError("当前阶段不接受正式化派发")
	}
	meta := s.materializeStageMeta(ctx, record)
	plan := userWriteStagePlan{
		Verb:                  VerbUpdate,
		Object:                updated.Object,
		ResourceVersion:       current.GetResourceVersion(),
		AnchorUID:             string(current.GetUID()),
		AnchorResourceVersion: current.GetResourceVersion(),
		PlanIdentity:          meta.PlanIdentity,
		Actor:                 meta.Actor,
		AccountID:             meta.AccountID,
		Role:                  meta.Role,
		SessionHash:           meta.SessionHash,
		Extension:             meta.Extension,
	}
	encoded, failure := encodeStagePlan(plan)
	if failure != nil {
		return "", failure
	}
	writeID, ok, err := lease.PrepareFormalization(ctx, encoded)
	if err != nil || !ok {
		return "", pendingWriteError("记录正式化派发阶段失败")
	}
	return writeID, nil
}

func (s *Server) failFormalizationStage(ctx context.Context, lease UserWriteLease, writeID string, object desiredObject, anchorUID types.UID, anchorRV string, failure *Error) {
	if lease == nil || failure == nil || failure.SideEffects == SideEffectsUnknown {
		return
	}
	s.failUserWriteStage(ctx, lease, UserWriteStageFormalizationIntent, writeID, failure, object, anchorUID, anchorRV)
}

// materializePlaceholderTracked turns one placeholder into the desired object
// under the channel-write lock and reports the confirmed formal UID and whether
// this call established the first formal object (KOSD-C-13, KOSD-C-139).
func (s *Server) materializePlaceholderTracked(ctx context.Context, object desiredObject, staged types.UID) (types.UID, bool, *Error) {
	unlock := s.lockChannelWrite(object.Type, object.Ref)
	defer unlock()
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	current, err := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if lease := userWriteLeaseFrom(ctx); lease != nil {
			conflict := (&Error{
				Code:               CodeConflict,
				Message:            "对象 " + object.Ref.String() + " 在受理后已不存在，本次批量创建不改写它",
				Stage:              StageApply,
				RequiresUserAction: true,
				SideEffects:        SideEffectsNone,
			}).about(object.Ref)
			s.failPlaceholderConfirmed(ctx, lease, conflict)
			return "", false, conflict
		}
		return s.createLocked(ctx, object)
	}
	if err != nil {
		return "", false, s.writeFailure(ctx, object.Type, err, object.Ref)
	}
	if current.GetLabels()[PlaceholderLabel] == "" || current.GetUID() != staged {
		conflict := (&Error{
			Code:               CodeConflict,
			Message:            "对象 " + object.Ref.String() + " 在受理后已被其他写入替换，本次批量创建不改写它",
			Stage:              StageApply,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(object.Ref)
		if lease := userWriteLeaseFrom(ctx); lease != nil {
			s.failPlaceholderConfirmed(ctx, lease, conflict)
		}
		return "", false, conflict
	}
	revision, restore, failure := s.commitChannelCredential(ctx, object, true)
	if failure != nil {
		return "", false, failure
	}
	if channelClass(object.Type) {
		projected, projectFailure := projectChannelCredentialRevision(object, revision)
		if projectFailure != nil {
			return "", false, s.settleChannelProjectionFailure(ctx, object, nil, revision, restore, projectFailure)
		}
		object = projected
	}
	updated := applyDesired(current, object.Object)
	if labels := updated.GetLabels(); labels != nil {
		delete(labels, PlaceholderLabel)
		if len(labels) == 0 {
			unstructured.RemoveNestedField(updated.Object, "metadata", "labels")
		} else {
			updated.SetLabels(labels)
		}
	}

	if lease := userWriteLeaseFrom(ctx); lease != nil {
		writeID, failure := s.prepareFormalizationStage(ctx, lease, current, updated)
		if failure != nil {
			return "", false, failure
		}
		if _, handled, failure := s.submitExtensionResult(ctx, VerbUpdate, object.Type, object.Ref, updated.Object, current.GetResourceVersion(), "", "", true); handled {
			if failure != nil {
				if failure.SideEffects == SideEffectsUnknown {
					return "", false, failure
				}
				s.failFormalizationStage(ctx, lease, writeID, object, current.GetUID(), current.GetResourceVersion(), failure)
				return "", false, failure
			}
			ok, err := lease.ConfirmFormalization(ctx, writeID)
			if err != nil || !ok {
				return "", false, pendingWriteError("确认正式化阶段失败")
			}
			return current.GetUID(), true, nil
		}
		if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
			settled := s.settleChannelProjectionFailure(ctx, object, updated, revision, restore,
				s.writeFailure(ctx, object.Type, err, object.Ref))
			if settled.SideEffects != SideEffectsUnknown {
				s.failFormalizationStage(ctx, lease, writeID, object, current.GetUID(), current.GetResourceVersion(), settled)
			}
			return "", false, settled
		}
		ok, err := lease.ConfirmFormalization(ctx, writeID)
		if err != nil || !ok {
			return "", false, pendingWriteError("确认正式化阶段失败")
		}
		return current.GetUID(), true, nil
	}

	if _, handled, failure := s.submitExtension(ctx, VerbUpdate, object.Type, object.Ref, updated.Object, current.GetResourceVersion(), "", "", true); handled {
		if failure != nil {
			return "", false, s.settleChannelProjectionFailure(ctx, object, updated, revision, restore, failure)
		}
		return current.GetUID(), true, nil
	}
	if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		settled := s.settleChannelProjectionFailure(ctx, object, updated, revision, restore,
			s.writeFailure(ctx, object.Type, err, object.Ref))
		if channelClass(object.Type) && settled == nil {
			return current.GetUID(), true, nil
		}
		return "", false, settled
	}
	return current.GetUID(), true, nil
}

func (s *Server) failPlaceholderConfirmed(ctx context.Context, lease UserWriteLease, failure *Error) {
	if lease == nil || failure == nil || failure.SideEffects == SideEffectsUnknown {
		return
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return
	}
	if record.Stage == UserWriteStagePlaceholderConfirmed {
		s.failUserWriteStage(ctx, lease, UserWriteStagePlaceholderConfirmed, record.WriteID, failure,
			desiredObject{Ref: record.Ref, Type: record.Type},
			types.UID(record.PlaceholderUID), record.PlaceholderResourceVersion)
	}
}

// projectFailure writes why one accepted object did not reach its desired
// state onto the original accepted UID and confirms the exact result
// annotation is readable back before settlement (KOSD-C-105, KOSD-C-128). It
// only runs for a confirmed refusal and never adopts a same-name object with
// another UID or version.
func (s *Server) projectFailure(ctx context.Context, object desiredObject, staged types.UID, anchorRV, resultID string, failure *Error) bool {
	if failure == nil || failure.SideEffects == SideEffectsUnknown {
		return false
	}
	reason := failure.Code
	if reason == "" {
		reason = CodeWriteFailed
	}
	if s.extensionClass(object.Type) && s.extensionWriter != nil {
		// The result belongs to the object this plan accepted: a staged
		// placeholder of a create or the stored object of an update. The
		// trusted entry checks that identity before the executor records it,
		// so another plan's state is left alone (KOSD-C-05, KOSD-C-105).
		current, err := s.authoritativeGet(ctx, object.Type, object.Ref)
		if err != nil {
			s.log.Error("read the accepted object to record a failure", "object", object.Ref.String(), "error", err)
			return false
		}
		if staged != "" && current.GetUID() != staged {
			s.log.Warn("skip recording a failure on an object this plan does not own", "object", object.Ref.String())
			return false
		}
		existing := current.GetAnnotations()
		if staged != "" && existing[WriteFailureAnnotation] == reason &&
			resultID != "" && existing[WriteFailureResultAnnotation] == resultID {
			// This result already projected the bound annotation; the patch
			// advanced the object version, so the original precondition must
			// not be re-checked (KOSD-C-105, KOSD-C-128).
			return true
		}
		if success, present := existing[WriteSuccessAnnotation]; present && success != "" {
			s.log.Warn("skip recording a failure on an object with a success terminal", "object", object.Ref.String())
			return false
		}
		existingReason := existing[WriteFailureAnnotation]
		existingResult := existing[WriteFailureResultAnnotation]
		if existingReason != "" {
			// The terminal annotation is immutable once written: the executor
			// holds no read on the class, so the trusted entry refuses a
			// different failure or a different bound result here (KOSD-C-105).
			if existingReason != reason || existingResult != resultID {
				s.log.Warn("skip recording a failure over another failure annotation", "object", object.Ref.String())
				return false
			}
		} else if existingResult != "" {
			s.log.Warn("skip recording a failure over a bound failure result", "object", object.Ref.String())
			return false
		}
		if anchorRV != "" && current.GetResourceVersion() != anchorRV {
			s.log.Warn("skip recording a failure on a changed object version", "object", object.Ref.String())
			return false
		}
		if anchorRV == "" {
			// The executor writes the failure annotation with the object
			// version as a precondition; the admitted version is the one just
			// read.
			anchorRV = current.GetResourceVersion()
		}
		if err := s.recordFailureResult(ctx, object, staged, anchorRV, resultID, reason, failure, userWriteStageMetaFrom(ctx)); err != nil {
			s.log.Error("record the failure result through the executor", "object", object.Ref.String(), "error", err.Message)
			return false
		}
		projected, readErr := s.authoritativeGet(ctx, object.Type, object.Ref)
		if readErr != nil {
			s.log.Error("read back the failure result", "object", object.Ref.String(), "error", readErr)
			return false
		}
		if staged != "" && projected.GetUID() != staged {
			return false
		}
		projectedAnnotations := projected.GetAnnotations()
		if projectedAnnotations[WriteFailureAnnotation] != reason {
			return false
		}
		if resultID != "" && projectedAnnotations[WriteFailureResultAnnotation] != resultID {
			return false
		}
		return true
	}
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	current, err := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if err != nil {
		s.log.Error("read the object to record a failure", "object", object.Ref.String(), "error", err)
		return false
	}
	if staged != "" && current.GetUID() != staged {
		// The object is not the placeholder this plan staged: writing this
		// plan's failure onto it would relabel another writer's state (C-05).
		s.log.Warn("skip recording a failure on an object this plan does not own", "object", object.Ref.String())
		return false
	}
	conditions, _, _ := unstructured.NestedSlice(current.Object, "status", "conditions")
	conditions = append(conditions, map[string]any{
		"type":               placeholderCondition,
		"status":             "True",
		"reason":             reason,
		"message":            failure.Message,
		"lastTransitionTime": s.now().UTC().Format(time.RFC3339),
	})
	if err := unstructured.SetNestedSlice(current.Object, conditions, "status", "conditions"); err != nil {
		s.log.Error("record the failure condition", "object", object.Ref.String(), "error", err)
		return false
	}
	if _, err := resource.UpdateStatus(ctx, current, metav1.UpdateOptions{}); err != nil {
		if !apierrors.IsNotFound(err) && !apierrors.IsMethodNotSupported(err) && !apierrors.IsBadRequest(err) {
			s.log.Error("write the failure status", "object", object.Ref.String(), "error", err)
			return false
		}
		// The class serves no status subresource; the condition goes with the
		// object itself.
		if _, err := resource.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
			s.log.Error("record the failure condition", "object", object.Ref.String(), "error", err)
			return false
		}
	}
	return true
}

// recordFailure writes why one accepted object did not reach its desired state,
// so the caller reads the terminal state from the object the answer named (C-13).
// The condition goes through the status subresource when the class serves it, and
// through the object itself otherwise.
func (s *Server) recordFailure(ctx context.Context, object desiredObject, staged types.UID, failure *Error) {
	s.projectFailure(ctx, object, staged, "", "", failure)
}

// placeholderOf reports whether one stored object is still a placeholder, so a
// read projection hides it (C-13).
func placeholderOf(object map[string]any) bool {
	metadata, _ := object["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	value, _ := labels[PlaceholderLabel].(string)
	return value != ""
}

// labelsOf reads the labels of one stored object.
func labelsOf(object map[string]any) map[string]string {
	metadata, _ := object["metadata"].(map[string]any)
	raw, _ := metadata["labels"].(map[string]any)
	labels := make(map[string]string, len(raw))
	for key, value := range raw {
		if text, ok := value.(string); ok {
			labels[key] = text
		}
	}
	return labels
}

// textIn reads one nested string from a stored object.
func textIn(object map[string]any, path ...string) string {
	value, _, err := unstructured.NestedString(object, path...)
	if err != nil {
		return ""
	}
	return value
}
