package controlplane

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
)

// Merged reasons the session projection reports in place of blockers the
// session may not read. They carry no object identity, count or removal entry
// (KOSD-C-19, KOSD-C-33; DASH-C-84).
const (
	UninstallMergedExtensionReason = "仍有扩展对象引用阻塞卸载"
	UninstallMergedDesktopReason   = "仍有桌面快捷方式引用阻塞卸载"
	// DesktopEntryGroup and DesktopEntryKind name the domain class whose
	// per-object visibility rule is applied after the class grant (DASH-C-84).
	DesktopEntryGroup = "desktop.kos.tsic.top"
	DesktopEntryKind  = "DesktopEntry"
)

// BlockerLookup reads one blocked object the session projection needs to judge
// a per-object domain rule. A desktop entry needs its spec.owner; other classes
// are judged from the class declaration alone.
type BlockerLookup func(ref ObjectRef) (map[string]any, bool)

// UninstallBlockerProjection is one session's view of the authoritative
// uninstall block list: the readable entries and the merged reason that stands
// in for every hidden entry. The kernel gate keeps using the full list.
type UninstallBlockerProjection struct {
	// Visible are the blockers the session may see, in the authoritative order.
	Visible []v1beta1.ObjectRef
	// Message names the visible blockers and the merged reasons. It never
	// carries an identifier of a hidden blocker.
	Message string
}

// ProjectUninstallBlockers filters one authoritative block list for a session.
// A kernel object stays visible with its application; an extension object is
// visible only when the session's current class read rule admits it, with the
// desktop entry's per-object rule applied when the lookup supplies it. Any
// refused or undeterminable extension read is treated as unreadable, never as
// absent evidence (KOSD-C-18, KOSD-C-33).
func ProjectUninstallBlockers(ctx context.Context, authorizer Authorizer, blockers []v1beta1.ObjectRef, lookup BlockerLookup) UninstallBlockerProjection {
	projection := UninstallBlockerProjection{Visible: make([]v1beta1.ObjectRef, 0, len(blockers))}
	hiddenExtension := false
	hiddenDesktop := false
	for _, blocked := range blockers {
		ref := ObjectRef{
			Group: blocked.Group, Kind: blocked.Kind,
			Namespace: blocked.Namespace, Name: blocked.Name,
		}
		if ref.Group == api.Group {
			projection.Visible = append(projection.Visible, blocked)
			continue
		}
		var object map[string]any
		if lookup != nil {
			object, _ = lookup(ref)
		}
		allowed := authorizer == nil
		if authorizer != nil {
			_, err := authorizer.Decide(ctx, Request{Verb: VerbRead, Ref: ref, Object: object, Filter: true})
			allowed = err == nil
		}
		if allowed {
			projection.Visible = append(projection.Visible, blocked)
			continue
		}
		if ref.Group == DesktopEntryGroup && ref.Kind == DesktopEntryKind {
			hiddenDesktop = true
		} else {
			hiddenExtension = true
		}
	}
	parts := make([]string, 0, 3)
	if len(projection.Visible) > 0 {
		parts = append(parts, "the uninstall is blocked by "+DescribeObjectRefs(projection.Visible))
	}
	if hiddenDesktop {
		parts = append(parts, UninstallMergedDesktopReason)
	}
	if hiddenExtension {
		parts = append(parts, UninstallMergedExtensionReason)
	}
	projection.Message = strings.Join(parts, "; ")
	return projection
}

// DescribeObjectRefs renders blocked objects for a condition message. Hidden
// objects never reach this function.
func DescribeObjectRefs(objects []v1beta1.ObjectRef) string {
	names := make([]string, 0, len(objects))
	for _, object := range objects {
		name := object.Kind + " " + object.Name
		if object.Namespace != "" {
			name = object.Kind + " " + object.Namespace + "/" + object.Name
		}
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

// ProjectUninstallObject returns a session view of one Application projection:
// status.uninstall.blocked keeps only readable blockers, and the
// UninstallBlocked condition message carries the merged reason instead of a
// hidden identifier. The stored object is never mutated, and the block itself
// (phase, condition status, blockedSince, stalled) is unchanged.
func (s *Server) ProjectUninstallObject(ctx context.Context, object map[string]any) map[string]any {
	if object == nil {
		return object
	}
	status, isStatus := object["status"].(map[string]any)
	if !isStatus {
		return object
	}
	uninstall, isUninstall := status["uninstall"].(map[string]any)
	if !isUninstall {
		return object
	}
	rawBlocked, _ := uninstall["blocked"].([]any)
	blockers := make([]v1beta1.ObjectRef, 0, len(rawBlocked))
	for _, entry := range rawBlocked {
		fields, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		blocked := v1beta1.ObjectRef{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, &blocked); err != nil {
			continue
		}
		blockers = append(blockers, blocked)
	}
	if len(blockers) == 0 {
		return object
	}
	projection := ProjectUninstallBlockers(ctx, s.authorizer, blockers, s.blockerLookup(ctx))
	copied := copyUninstallProjection(object, status, uninstall, projection)
	return copied
}

// blockerLookup reads the object behind a reference when a per-object domain
// rule needs it. The class must still be declared and the read must succeed;
// an unreadable object contributes nothing to the decision.
func (s *Server) blockerLookup(ctx context.Context) BlockerLookup {
	return func(ref ObjectRef) (map[string]any, bool) {
		if ref.Group != DesktopEntryGroup || ref.Kind != DesktopEntryKind {
			return nil, false
		}
		if s.extensions == nil {
			return nil, false
		}
		class, ok := s.extensions.ObjectClass(ref.Group, ref.Kind)
		if !ok || class.Resource == "" {
			return nil, false
		}
		version := "v1alpha1"
		if len(class.Versions) > 0 && class.Versions[0] != "" {
			version = class.Versions[0]
		}
		observed, err := s.readSource.Get(ctx, ObjectType{
			Group: ref.Group, Version: version, Kind: ref.Kind,
			Resource: class.Resource, Namespaced: class.Namespaced,
		}, ref.Namespace, ref.Name)
		if err != nil {
			return nil, false
		}
		return observed.Object, true
	}
}

// copyUninstallProjection writes the filtered block list and merged condition
// message into a copy of the Application projection.
func copyUninstallProjection(object, status, uninstall map[string]any, projection UninstallBlockerProjection) map[string]any {
	copiedStatus := copyMap(status)
	copiedUninstall := copyMap(uninstall)
	if len(projection.Visible) == 0 {
		delete(copiedUninstall, "blocked")
	} else {
		blocked := make([]any, 0, len(projection.Visible))
		for _, entry := range projection.Visible {
			value, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&entry)
			if err != nil {
				continue
			}
			blocked = append(blocked, value)
		}
		copiedUninstall["blocked"] = blocked
	}
	copiedStatus["uninstall"] = copiedUninstall
	copiedObject := copyMap(object)
	copiedObject["status"] = copiedStatus
	if conditions, ok := copiedStatus["conditions"].([]any); ok {
		updated := make([]any, 0, len(conditions))
		for _, raw := range conditions {
			condition, ok := raw.(map[string]any)
			if !ok {
				updated = append(updated, raw)
				continue
			}
			kind, _ := condition["type"].(string)
			reason, _ := condition["reason"].(string)
			if kind == "UninstallBlocked" || (kind == "Reconciled" && reason == "UninstallBlocked") {
				copiedCondition := copyMap(condition)
				copiedCondition["message"] = projection.Message
				updated = append(updated, copiedCondition)
				continue
			}
			updated = append(updated, raw)
		}
		copiedStatus["conditions"] = updated
	}
	return copiedObject
}

// copyMap copies one unstructured object level. The projection path never hands
// a caller a map it could mutate underneath the cached source.
func copyMap(source map[string]any) map[string]any {
	copied := make(map[string]any, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}
