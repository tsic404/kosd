package controlplane

import (
	"context"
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

// stagePlaceholder writes the placeholder of one accepted create: identity,
// attribution and the owner the request was granted under, but no spec, so it
// carries no reference while it waits (C-13, C-97). An object that already
// exists is left alone: it is not this request's placeholder.
func (s *Server) stagePlaceholder(ctx context.Context, object desiredObject, identity string) (types.UID, *Error) {
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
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
	if staged, handled, failure := s.submitExtension(ctx, VerbCreate, object.Type, object.Ref, placeholder.Object, "", "", ""); handled {
		if failure == nil {
			if staged != "" {
				return staged, nil
			}
			existing, readErr := s.awaitObject(ctx, object.Type, object.Ref)
			if readErr != nil {
				return "", s.writeFailure(ctx, object.Type, readErr, object.Ref)
			}
			return types.UID(textIn(existing.Object, "metadata", "uid")), nil
		}
		if failure.Code != CodeConflict && failure.Code != CodeObjectExists {
			return "", failure
		}
		existing, readErr := s.source.Get(ctx, object.Type, object.Ref.Namespace, object.Ref.Name)
		if readErr != nil {
			return "", s.writeFailure(ctx, object.Type, readErr, object.Ref)
		}
		if existing.Object == nil || labelsOf(existing.Object)[PlaceholderLabel] == "" || labelsOf(existing.Object)[PlaceholderPlanLabel] != identity {
			return "", (&Error{
				Code:               CodeObjectExists,
				Message:            "对象 " + object.Ref.String() + " 已被另一个写入创建，本次批量创建不覆盖它",
				Stage:              StageApply,
				RequiresUserAction: true,
				SideEffects:        SideEffectsNone,
			}).about(object.Ref)
		}
		return types.UID(textIn(existing.Object, "metadata", "uid")), nil
	}
	created, err := resource.Create(ctx, placeholder, metav1.CreateOptions{})
	if err == nil {
		return created.GetUID(), nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return "", s.writeFailure(ctx, object.Type, err, object.Ref)
	}
	// The name is taken. A placeholder this request wrote earlier is its own
	// staging state and is adopted; a formal object is not, and this request must
	// not rewrite it (C-05, C-12, C-60).
	existing, readErr := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if readErr != nil {
		return "", s.writeFailure(ctx, object.Type, readErr, object.Ref)
	}
	if existing.GetLabels()[PlaceholderLabel] == "" || existing.GetLabels()[PlaceholderPlanLabel] != identity {
		return "", (&Error{
			Code:               CodeObjectExists,
			Message:            "对象 " + object.Ref.String() + " 已被另一个写入创建，本次批量创建不覆盖它",
			Stage:              StageApply,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(object.Ref)
	}
	return existing.GetUID(), nil
}

// materializePlaceholder turns one placeholder into the object the set asked
// for: the desired state is applied and the placeholder label drops, which is the
// only read-side difference between the two (C-13).
func (s *Server) materializePlaceholder(ctx context.Context, object desiredObject, staged types.UID) (failure *Error) {
	unlock := s.lockChannelWrite(object.Type, object.Ref)
	defer unlock()
	return s.materializePlaceholderLocked(ctx, object, staged)
}

func (s *Server) materializePlaceholderLocked(ctx context.Context, object desiredObject, staged types.UID) (failure *Error) {
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	current, err := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return s.createLocked(ctx, object)
	}
	if err != nil {
		return s.writeFailure(ctx, object.Type, err, object.Ref)
	}
	if current.GetLabels()[PlaceholderLabel] == "" || current.GetUID() != staged {
		// The object is no longer the placeholder this request staged: a formal
		// object was created or the placeholder was replaced. Turning it into this
		// request's object would overwrite state this request never owned.
		return (&Error{
			Code:               CodeConflict,
			Message:            "对象 " + object.Ref.String() + " 在受理后已被其他写入替换，本次批量创建不改写它",
			Stage:              StageApply,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(object.Ref)
	}
	revision, restore, failure := s.commitChannelCredential(ctx, object, true)
	if failure != nil {
		return failure
	}
	if channelClass(object.Type) {
		projected, projectFailure := projectChannelCredentialRevision(object, revision)
		if projectFailure != nil {
			return s.settleChannelProjectionFailure(ctx, object, nil, revision, restore, projectFailure)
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
	if _, handled, failure := s.submitExtension(ctx, VerbUpdate, object.Type, object.Ref, updated.Object, current.GetResourceVersion(), "", ""); handled {
		if failure != nil {
			return s.settleChannelProjectionFailure(ctx, object, updated, revision, restore, failure)
		}
		return nil
	}
	if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		settled := s.settleChannelProjectionFailure(ctx, object, updated, revision, restore,
			s.writeFailure(ctx, object.Type, err, object.Ref))
		if channelClass(object.Type) && settled == nil {
			return nil
		}
		return settled
	}
	return nil
}

// recordFailure writes why one accepted object did not reach its desired state,
// so the caller reads the terminal state from the object the answer named (C-13).
// The condition goes through the status subresource when the class serves it, and
// through the object itself otherwise.
func (s *Server) recordFailure(ctx context.Context, object desiredObject, staged types.UID, failure *Error) {
	reason := failure.Code
	if reason == "" {
		reason = CodeWriteFailed
	}
	if s.extensionClass(object.Type) {
		// The result belongs to the object this plan accepted: a staged
		// placeholder of a create or the stored object of an update. The
		// trusted entry checks that identity before the executor records it,
		// so another plan's state is left alone (KOSD-C-05, KOSD-C-105).
		current, err := s.source.Get(ctx, object.Type, object.Ref.Namespace, object.Ref.Name)
		if err != nil {
			s.log.Error("read the placeholder to record a failure", "object", object.Ref.String(), "error", err)
			return
		}
		if staged != "" && types.UID(textIn(current.Object, "metadata", "uid")) != staged {
			s.log.Warn("skip recording a failure on an object this plan does not own", "object", object.Ref.String())
			return
		}
	}
	if _, handled, err := s.submitExtension(ctx, VerbFailure, object.Type, object.Ref, nil, "", object.Ref.Name, reason); handled {
		if err != nil {
			s.log.Error("record the failure result through the executor", "object", object.Ref.String(), "error", err.Message)
		}
		return
	}
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	current, err := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if err != nil {
		s.log.Error("read the object to record a failure", "object", object.Ref.String(), "error", err)
		return
	}
	if staged != "" && current.GetUID() != staged {
		// The object is not the placeholder this plan staged: writing this
		// plan's failure onto it would relabel another writer's state (C-05).
		s.log.Warn("skip recording a failure on an object this plan does not own", "object", object.Ref.String())
		return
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
		return
	}
	if _, err := resource.UpdateStatus(ctx, current, metav1.UpdateOptions{}); err != nil {
		if !apierrors.IsNotFound(err) && !apierrors.IsMethodNotSupported(err) && !apierrors.IsBadRequest(err) {
			s.log.Error("write the failure status", "object", object.Ref.String(), "error", err)
			return
		}
		// The class serves no status subresource; the condition goes with the
		// object itself.
		if _, err := resource.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
			s.log.Error("record the failure condition", "object", object.Ref.String(), "error", err)
		}
	}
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
