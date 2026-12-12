package instance

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
)

// kernelRef converts one status reference into the control plane's reference
// shape, so both surfaces name the same object.
func kernelRef(ref v1beta1.ObjectRef) controlplane.ObjectRef {
	return controlplane.ObjectRef{
		Group: ref.Group, Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name,
	}
}

// isNotFound reports a missing object.
func isNotFound(err error) bool { return apierrors.IsNotFound(err) }

// notFoundFailure answers a missing instance and one the session may not see
// the same way, so a hidden instance is not an existence oracle (C-59).
func notFoundFailure(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeNotFound,
		Message:            "实例不存在，或当前身份看不到它",
		Stage:              controlplane.StageRead,
		Object:             new(kernelRef(ref)),
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// permissionFailure answers a session that may not act on the instance (C-59).
func permissionFailure(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodePermissionDenied,
		Message:            "当前身份不能对该实例执行此操作",
		Stage:              controlplane.StageAuthorize,
		Object:             new(kernelRef(ref)),
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// clusterFailure answers an unreadable cluster: the cause is stated instead of
// an empty preview, and a retry may work (C-13, C-64).
func clusterFailure(err error, ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeClusterUnavailable,
		Message:     "无法读取集群对象：" + err.Error(),
		Stage:       controlplane.StageRead,
		Object:      new(kernelRef(ref)),
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// internalFailure answers a preview the control plane could not compute.
func internalFailure(message string, ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeInternal,
		Message:            message,
		Stage:              controlplane.StageRead,
		Object:             new(kernelRef(ref)),
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// unavailableFailure answers a surface whose change history is not wired: an
// empty list would claim the instance never changed (C-123).
func unavailableFailure() *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeServiceUnavailable,
		Message:     "控制面数据库不可用，无法读取实例变更记录",
		Stage:       controlplane.StageRead,
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// unauthenticatedFailure answers a request without a session (C-63).
func unauthenticatedFailure() *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeUnauthenticated,
		Message:            "会话无效或已过期，请重新登录",
		Stage:              controlplane.StageAuthorize,
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// instanceRef builds the reference of one application the caller named.
func instanceRef(namespace, name string) v1beta1.ObjectRef {
	return v1beta1.ObjectRef{
		Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: namespace, Name: name,
	}
}
