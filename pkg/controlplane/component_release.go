package controlplane

import (
	"context"
	"net/http"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// The reasons a release request is refused (KOSD-C-102). Each one is a distinct
// blocked state, so the three are never merged into one message.
const (
	// ReleaseRefusedNotFound reports that no component carries the name.
	ReleaseRefusedNotFound = "component-not-found"
	// ReleaseRefusedNotDeleting reports that the deletion has not started.
	ReleaseRefusedNotDeleting = "deletion-not-started"
	// ReleaseRefusedReadable reports that the declaration can be read, so the
	// uninstall follows the declared retention.
	ReleaseRefusedReadable = "declaration-readable"
	// ReleaseRefusedDependents reports that known dependents still hold the
	// component; the refusal lists them.
	ReleaseRefusedDependents = "dependents"
)

// ComponentReleaseVerdict is the answer to one release request (KOSD-C-102).
type ComponentReleaseVerdict struct {
	// Accepted reports that the one-shot release may be recorded.
	Accepted bool
	// Reason is the refusal, one of the ReleaseRefused values; empty when
	// accepted.
	Reason string
	// Dependents lists the objects that block a release, ordered.
	Dependents []ObjectRef
}

// ComponentRelease judges one control-plane release request for a system
// component whose declaration cannot be read (KOSD-C-102). The judge reads the
// live facts, so the refusals distinguish a component that is not deleting, a
// readable declaration and the dependents that still hold it.
type ComponentRelease interface {
	// JudgeRelease returns the verdict for one component name.
	JudgeRelease(ctx context.Context, name string) (ComponentReleaseVerdict, error)
}

// handleComponentRelease accepts the one-shot release of one deleting system
// component whose declaration cannot be read (KOSD-C-102). The action is a
// record in the KOS namespace, never a component spec write.
func (s *Server) handleComponentRelease(w http.ResponseWriter, r *http.Request, request actionRequest) {
	if request.Namespace != "" {
		writeError(w, invalidField("系统组件是集群对象，不接受命名空间"))
		return
	}
	if request.Name == "" {
		writeError(w, invalidField("释放必须给出系统组件的名字"))
		return
	}
	if request.Action != write.ComponentReleaseAction {
		writeError(w, invalidField("系统组件只接受 "+write.ComponentReleaseAction+" 动作"))
		return
	}
	componentType, ok := kernelType("SystemComponent")
	if !ok {
		writeError(w, internal(StageRead, "系统组件不是内核对象类"))
		return
	}
	ref := kernelRef("SystemComponent", "", request.Name)
	ctx, cancel := context.WithTimeout(s.operations, s.timeout)
	defer cancel()
	stored, err := s.source.Get(ctx, componentType, "", request.Name)
	if err != nil {
		writeError(w, s.readFailure(err, ref))
		return
	}
	// The release is a lifecycle write to the component, so the ownership rules
	// of C-59 judge it against the stored object.
	grant, failure := s.authorize(r.Context(), VerbUpdate, ref, nil, stored.Object)
	if failure != nil {
		writeError(w, failure)
		return
	}
	actor := s.actorOfGrant(r.Context(), grant)
	if s.componentRelease == nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
			internal(StageRead, "释放判定没有接入").about(ref)))
		return
	}
	verdict, err := s.componentRelease.JudgeRelease(ctx, request.Name)
	if err != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action,
			internal(StageRead, "判断系统组件能否释放失败").about(ref)))
		return
	}
	if !verdict.Accepted {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, releaseRefusal(ref, verdict)))
		return
	}
	record, created, failure := s.writeComponentReleaseRecord(ctx, stored.Object)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, request.Action, failure))
		return
	}
	s.audit(ctx, actor, grant.Extension, ref, request.Action, ResultAccepted)
	writeJSON(w, http.StatusAccepted, actionResponse{Accepted: true, Ref: new(refOfObject(record)), Idempotent: !created})
}

// releaseRefusal renders the verdict as the error the client sees: each blocked
// state names its own reason, and a dependent-driven refusal lists the
// dependents (KOSD-C-102).
func releaseRefusal(ref ObjectRef, verdict ComponentReleaseVerdict) *Error {
	switch verdict.Reason {
	case ReleaseRefusedNotFound:
		return notFound("系统组件 " + ref.Name + " 不存在").about(ref)
	case ReleaseRefusedNotDeleting:
		return invalidField("系统组件没有处于删除中：删除尚未发起").about(ref)
	case ReleaseRefusedReadable:
		return invalidField("系统组件的声明可读：卸载按保留语义处理，不接受释放").about(ref)
	case ReleaseRefusedDependents:
		names := make([]string, 0, len(verdict.Dependents))
		for _, dependent := range verdict.Dependents {
			names = append(names, dependent.String())
		}
		return invalidField("释放被依赖者阻塞：依赖者 " + strings.Join(names, ", ")).about(ref)
	}
	return invalidField("释放被拒绝：当前阻塞状态未知").about(ref)
}

// writeComponentReleaseRecord writes the one-shot record of one release. A
// record already in place makes the request idempotent (C-12, C-102).
func (s *Server) writeComponentReleaseRecord(ctx context.Context, component map[string]any) (*unstructured.Unstructured, bool, *Error) {
	name, _, err := unstructured.NestedString(component, "metadata", "name")
	if err != nil || name == "" {
		return nil, false, internal(StageRead, "读取系统组件名字失败")
	}
	uid, _, err := unstructured.NestedString(component, "metadata", "uid")
	if err != nil || uid == "" {
		return nil, false, internal(StageRead, "读取系统组件 UID 失败")
	}
	record := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      write.ComponentReleaseRecord(types.UID(uid)),
			"namespace": api.SystemNamespace,
			"labels": map[string]any{
				markers.ManagedBy:       write.ManagedByValue,
				write.ActionRecordLabel: write.ComponentReleaseAction,
				write.ActionOwnerLabel:  uid,
			},
		},
		"data": map[string]any{write.ComponentReleaseDataKey: name},
	}}
	resource := s.dynamic.Resource(configMapType.GVR()).Namespace(api.SystemNamespace)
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
