package controlplane

import (
	"context"
	"errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/pkg/reference"
)

// judgeReferences refuses a write that introduces a declarative reference whose
// basis no longer holds (C-97). The judgement reads the referenced object once:
// a basis that is missing, names a gone or replaced object, has moved past its
// version, or names an object whose removal started is refused. A reference the
// stored object already carries is retained and not judged again (C-19).
//
// Once the introduced references hold, the admission configuration that
// carries the same rule for every writer is checked: when it is absent, disabled or
// configured to allow a failed evaluation, the control plane refuses the write
// instead of relying on a gate that would admit it (C-97, ADR-044 option B).
func (s *Server) judgeReferences(ctx context.Context, desired, stored *unstructured.Unstructured) *Error {
	class, ok := s.referenceClass(desired)
	if !ok {
		return nil
	}
	introduced := reference.Introduced(desired, stored, class.References)
	if len(introduced) == 0 {
		return nil
	}
	for _, target := range introduced {
		live, failure := s.readReferenceTarget(ctx, target)
		if failure != nil {
			return failure
		}
		if err := reference.Judge(target, live); err != nil {
			return refusedReference(target, err)
		}
	}
	operation := "CREATE"
	if stored != nil {
		operation = "UPDATE"
	}
	gate := s.referenceGate(ctx, class, reference.Write{
		Group:     desired.GroupVersionKind().Group,
		Version:   desired.GroupVersionKind().Version,
		Resource:  class.Resource,
		Operation: operation,
		Namespace: desired.GetNamespace(),
	})
	if !gate.Available {
		return referenceGateUnavailable(gate.Reason)
	}
	return nil
}

// referenceClass resolves the declared references of one submitted object's
// class. A class that declares none, or an object whose class this control plane
// does not serve, has no reference rule to apply.
func (s *Server) referenceClass(object *unstructured.Unstructured) (reference.Class, bool) {
	if s.extensions == nil || object == nil {
		return reference.Class{}, false
	}
	class, ok := s.extensions.ObjectClass(object.GroupVersionKind().Group, object.GetKind())
	if !ok || len(class.References) == 0 {
		return reference.Class{}, false
	}
	return reference.Class{
		Group:      object.GroupVersionKind().Group,
		Kind:       object.GetKind(),
		Versions:   class.Versions,
		Resource:   class.Resource,
		Namespaced: class.Namespaced,
		References: class.References,
	}, true
}

// readReferenceTarget reads the referenced object as the cluster holds it now.
// A target class the kernel does not serve is left unjudged: the removal rule
// this judgement orders is the kernel's, and a reference to a class whose
// objects the kernel does not interpret has no removal to be ordered against.
func (s *Server) readReferenceTarget(ctx context.Context, target reference.Target) (*unstructured.Unstructured, *Error) {
	objectType, known := kernelType(target.Kind)
	if !known || objectType.Group != target.Group {
		return nil, nil
	}
	if target.Basis.UID == "" || target.Basis.Version == "" {
		// No read can turn a missing basis into a held one.
		return nil, nil
	}
	object, err := resourceOf(s.dynamic, objectType, target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		// A target the control plane cannot read before submitting is the
		// gate's unavailable answer, not a generic write failure: the write
		// would be judged against a basis nobody can confirm (C-100).
		s.log.Error("read the referenced object", "object", target.Key(), "error", err)
		return nil, referenceGateUnavailable("被引用对象无法读取")
	}
	return object, nil
}

// referenceGate reads the admission configuration state of one class. A
// configuration the cluster does not hold, or one that would admit a write the
// control plane would refuse, is reported as unavailable (C-99, C-100).
func (s *Server) referenceGate(ctx context.Context, class reference.Class, write reference.Write) reference.Gate {
	if s.references == nil {
		return reference.Gate{Reason: reference.ReasonConfigMissing}
	}
	if !s.references.Available() {
		return reference.Gate{Reason: reference.ReasonEndpointNotReady}
	}
	if err := s.references.CanRecord(ctx); err != nil {
		s.log.Error("read the reference pending registry", "error", err)
		return reference.Gate{Reason: reference.ReasonRegistryUnavailable}
	}
	gvr := schema.GroupVersionResource{Group: reference.WebhookGroup, Version: reference.WebhookVersion, Resource: reference.WebhookConfigResource}
	configuration, err := s.dynamic.Resource(gvr).Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return reference.Gate{Reason: reference.ReasonConfigMissing}
	}
	if err != nil {
		s.log.Error("read the reference admission configuration", "error", err)
		return reference.Gate{Reason: reference.ReasonConfigUnreadable}
	}
	return reference.GateState(configuration, class, write, s.references.Endpoint)
}

// refusedReference answers a reference introduction the judgement does not
// allow: 409 with reference_refused, no object written, and no side effect (C-97).
func refusedReference(target reference.Target, err error) *Error {
	reason := "引用的依据不成立"
	switch {
	case errors.Is(err, reference.ErrNoBasis):
		reason = "引用没有给出被引用对象的标识与读取版本"
	case errors.Is(err, reference.ErrReplaced):
		reason = "被引用对象已不存在，或同名对象已是另一个对象"
	case errors.Is(err, reference.ErrStale):
		reason = "被引用对象的版本已前进，引用的依据已过期"
	case errors.Is(err, reference.ErrRemoving):
		reason = "被引用对象已开始删除，不能再写入指向它的引用"
	}
	ref := ObjectRef{Group: target.Group, Kind: target.Kind, Namespace: target.Namespace, Name: target.Name}
	return (&Error{
		Code:               CodeReferenceRefused,
		Message:            "不能写入指向 " + ref.String() + " 的引用：" + reason,
		Stage:              StageValidate,
		RequiresUserAction: true,
		SideEffects:        SideEffectsNone,
	}).about(ref)
}

// referenceGateUnavailable answers a reference introduction the cluster's
// admission configuration would not judge: 503 with reference_gate_unavailable,
// retryable once the gate is restored (C-97).
func referenceGateUnavailable(reason string) *Error {
	return &Error{
		Code:        CodeReferenceGateUnavailable,
		Message:     "引用准入判定不可用（" + reason + "），引用写入暂不进行",
		Stage:       StageApply,
		Retryable:   true,
		SideEffects: SideEffectsNone,
	}
}
