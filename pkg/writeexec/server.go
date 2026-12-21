package writeexec

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// Sessions reads the sessions the control plane stores. The executor opens the
// database read-only, so it reads the same records without the power to mint
// one (KOSD-C-104).
type Sessions interface {
	Session(ctx context.Context, tokenHash string) (identity.StoredSession, error)
}

// CallerVerifier authenticates the process that calls the executor. It is the
// channel's guard, separate from the user authorization below.
type CallerVerifier interface {
	VerifyCaller(ctx context.Context, token string) (username string, err error)
}

// CallerVerifierFunc adapts a function to CallerVerifier.
type CallerVerifierFunc func(ctx context.Context, token string) (string, error)

// VerifyCaller implements CallerVerifier.
func (f CallerVerifierFunc) VerifyCaller(ctx context.Context, token string) (string, error) {
	return f(ctx, token)
}

// Server is the extension executor: it verifies one bound request against the
// current session, role, declaration and install instance, then submits it with
// its own cluster identity (ADR-048, KOSD-C-103, KOSD-C-104).
type Server struct {
	// Dynamic is the executor's own client; its permissions are exactly the
	// dedicated grants the installation wrote for it.
	Dynamic dynamic.Interface
	// Sessions reads sessions.
	Sessions Sessions
	// Components reads the installed components and their declarations.
	Components func(ctx context.Context) ([]extension.InstalledComponent, error)
	// Caller verifies the control plane's service-account token.
	Caller CallerVerifier
	// CallerAccount is the only identity admitted as the caller.
	CallerAccount string
	// Namespaces are the approved namespaces for namespaced writes.
	Namespaces []string
	// Now supplies the clock; defaults to time.Now.
	Now func() time.Time
	// Log records refused writes; nil discards them.
	Log *slog.Logger
}

// ServeHTTP answers the write endpoint.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if trimPath(r.URL.Path) != Path {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeFailure(w, http.StatusMethodNotAllowed, "invalid_request", "只接受一次写入")
		return
	}
	if failure := s.verifyCaller(r); failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	request, failure := decode(r)
	if failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	if failure := s.verifyBinding(request); failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	component, failure := s.verifySession(r.Context(), request)
	if failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	if failure := s.verifyInstallation(request, component); failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	uid, failure := s.submit(r.Context(), request)
	if failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"uid": string(uid)})
}

// The error codes the executor returns. "unavailable" means the write was not
// submitted; "outcome_unknown" means submission may have committed and its
// result could not be confirmed (KOSD-C-104, NOTIFY-C-10).
const (
	codeUnavailable    = "unavailable"
	codeOutcomeUnknown = "outcome_unknown"
)

// refusal is one answer the executor gives.
type refusal struct {
	status  int
	code    string
	message string
}

// verifyCaller admits only the control plane's service account.
func (s *Server) verifyCaller(r *http.Request) *refusal {
	if s.Caller == nil || s.CallerAccount == "" {
		return &refusal{http.StatusServiceUnavailable, codeUnavailable, "执行方没有配置调用方核实"}
	}
	scheme, token, found := strings.Cut(r.Header.Get("Authorization"), " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return &refusal{http.StatusUnauthorized, "unauthenticated", "缺少调用方凭据"}
	}
	username, err := s.Caller.VerifyCaller(r.Context(), token)
	if err != nil {
		return &refusal{http.StatusUnauthorized, "unauthenticated", "调用方凭据不可核实"}
	}
	if username != s.CallerAccount {
		// A foreign caller is not a user refusal: the execution path is not
		// usable for this installation, so the answer is the retryable
		// unavailable class (KOSD-C-104).
		return &refusal{http.StatusServiceUnavailable, codeUnavailable, "调用方不是本安装的控制面"}
	}
	return nil
}

// decode reads and checks the request's own shape.
func decode(r *http.Request) (Request, *refusal) {
	body := http.MaxBytesReader(nil, r.Body, MaxRequestBytes)
	var request Request
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "请求不是一次可核实的写入"}
	}
	if request.Object != nil {
		name, _, _ := unstructured.NestedString(request.Object, "metadata", "name")
		if name != "" && name != request.Name {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "对象名与绑定目标不一致"}
		}
		objectNamespace, _, _ := unstructured.NestedString(request.Object, "metadata", "namespace")
		if request.Namespaced {
			if objectNamespace != "" && objectNamespace != request.Namespace {
				return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "对象命名空间与绑定目标不一致"}
			}
		} else if objectNamespace != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "集群作用域对象不带命名空间"}
		}
	}
	switch request.Verb {
	case VerbCreate, VerbUpdate:
		if request.Object == nil || request.Name == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "写入缺少对象或对象名"}
		}
		if carriesFailureAnnotation(request.Object) {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request",
				"写入不得设置失败结果注解"}
		}
	case VerbDelete:
		if request.Name == "" || request.ResourceVersion == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "删除缺少对象名或版本前提"}
		}
	case VerbFailure:
		if request.Placeholder == "" || request.Failure == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "失败结果缺少占位或原因"}
		}
	default:
		return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "未知的写入动作"}
	}
	return request, nil
}

// verifyBinding recomputes the seal over the request as received.
func (s *Server) verifyBinding(request Request) *refusal {
	if request.Binding == "" || request.Binding != request.Digest() {
		return &refusal{http.StatusForbidden, "permission_denied", "授权绑定与请求内容不符"}
	}
	return nil
}

// verifySession re-reads the original session and its current role. The control
// plane's relayed facts are only accepted when they match what this process
// reads itself (KOSD-C-104).
func (s *Server) verifySession(ctx context.Context, request Request) (extension.InstalledComponent, *refusal) {
	if s.Sessions == nil || request.SessionToken == "" {
		return extension.InstalledComponent{}, &refusal{http.StatusUnauthorized, "unauthenticated", "缺少可核实的会话"}
	}
	stored, err := s.Sessions.Session(ctx, sessionHash(request.SessionToken))
	if err != nil {
		if errors.Is(err, identity.ErrNotFound) {
			return extension.InstalledComponent{}, &refusal{http.StatusUnauthorized, "unauthenticated", "会话不存在或已结束"}
		}
		return extension.InstalledComponent{}, &refusal{http.StatusServiceUnavailable, codeUnavailable, "会话存储不可用"}
	}
	now := time.Now()
	if s.Now != nil {
		now = s.Now()
	}
	if !now.Before(stored.IdleExpiresAt) || !now.Before(stored.AbsoluteExpiresAt) {
		return extension.InstalledComponent{}, &refusal{http.StatusUnauthorized, "unauthenticated", "会话已过期"}
	}
	if stored.Disabled || stored.MustChangePassword {
		return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "账号不能提交扩展写入"}
	}
	if stored.Username != request.Username {
		return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "会话与请求的账号不符"}
	}
	if stored.Role != write.Role(request.Role) {
		return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "会话角色与请求不符"}
	}
	components, err := s.components(ctx)
	if err != nil {
		return extension.InstalledComponent{}, &refusal{http.StatusServiceUnavailable, codeUnavailable, "扩展声明不可读取"}
	}
	for _, component := range components {
		if component.UID == request.InstallUID {
			return component, nil
		}
	}
	return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "声明的安装实例已不存在"}
}

// verifyInstallation checks the declaration, class and role the request names.
func (s *Server) verifyInstallation(request Request, component extension.InstalledComponent) *refusal {
	if !component.Active() {
		return &refusal{http.StatusForbidden, "permission_denied", "该扩展已停用或正在卸载"}
	}
	if component.Loaded.Identifier != request.Extension || component.Digest != request.Declaration {
		return &refusal{http.StatusForbidden, "permission_denied", "声明版本与请求不符"}
	}
	class, declared := component.Class(request.Group, request.Kind)
	if !declared {
		return &refusal{http.StatusForbidden, "permission_denied", "该扩展不再声明此对象类"}
	}
	if class.Resource != request.Resource || class.Namespaced != request.Namespaced {
		return &refusal{http.StatusForbidden, "permission_denied", "对象类与请求不符"}
	}
	if !servesVersion(class, request.Version) {
		return &refusal{http.StatusForbidden, "permission_denied", "对象类不提供该版本"}
	}
	if !component.AllowsWrite(request.Group, request.Kind, write.Role(request.Role)) {
		return &refusal{http.StatusForbidden, "permission_denied", "声明的写入角色不包含该会话角色"}
	}
	if class.Namespaced && !s.approvedNamespace(request.Namespace) {
		return &refusal{http.StatusForbidden, "permission_denied", "该命名空间未被安装批准"}
	}
	if !class.Namespaced && (request.Namespace != "") {
		return &refusal{http.StatusForbidden, "permission_denied", "集群作用域对象不带命名空间"}
	}
	return nil
}

// submit carries out the verified write with the executor's own client.
func (s *Server) submit(ctx context.Context, request Request) (types.UID, *refusal) {
	resource := s.resource(request)
	switch request.Verb {
	case VerbCreate:
		object := &unstructured.Unstructured{Object: request.Object}
		created, err := resource.Create(ctx, object, metav1.CreateOptions{FieldManager: FieldManager})
		if err != nil {
			return "", submitFailure(err)
		}
		return created.GetUID(), nil
	case VerbUpdate:
		object := &unstructured.Unstructured{Object: request.Object}
		if request.ResourceVersion != "" {
			object.SetResourceVersion(request.ResourceVersion)
		}
		if _, err := resource.Update(ctx, object, metav1.UpdateOptions{FieldManager: FieldManager}); err != nil {
			return "", submitFailure(err)
		}
		return "", nil
	case VerbDelete:
		version := request.ResourceVersion
		if err := resource.Delete(ctx, request.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{ResourceVersion: &version},
		}); err != nil && !apierrors.IsNotFound(err) {
			return "", submitFailure(err)
		}
		return "", nil
	case VerbFailure:
		return "", s.recordFailure(ctx, request)
	}
	return "", &refusal{http.StatusUnprocessableEntity, "invalid_request", "未知的写入动作"}
}

// recordFailure writes the stable failure reason onto the accepted placeholder
// (KOSD-C-105). It changes metadata.annotations only: neither the business spec
// nor status is touched.
func (s *Server) recordFailure(ctx context.Context, request Request) *refusal {
	// A merge patch writes the one annotation and nothing else: the executor
	// holds no read on the class and must not rewrite the business spec or the
	// status (KOSD-C-105).
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"annotations": map[string]any{controlplane.WriteFailureAnnotation: request.Failure},
	}})
	if err != nil {
		return submitFailure(err)
	}
	if _, err := s.resource(request).Patch(ctx, request.Placeholder, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return submitFailure(err)
	}
	return nil
}

// carriesFailureAnnotation reports whether a submitted object tries to set the
// executor's result annotation. Only the executor writes it (KOSD-C-105).
func carriesFailureAnnotation(object map[string]any) bool {
	annotations, _, _ := unstructured.NestedStringMap(object, "metadata", "annotations")
	_, present := annotations[controlplane.WriteFailureAnnotation]
	return present
}

// components reads the live declarations.
func (s *Server) components(ctx context.Context) ([]extension.InstalledComponent, error) {
	if s.Components == nil {
		return nil, errors.New("writeexec: no component source")
	}
	return s.Components(ctx)
}

// approvedNamespace reports whether the installation approved one namespace.
func (s *Server) approvedNamespace(namespace string) bool {
	if namespace == "" {
		return false
	}
	for _, approved := range s.Namespaces {
		if approved == namespace {
			return true
		}
	}
	return false
}

// resource resolves the executor's client for the request's class.
func (s *Server) resource(request Request) dynamic.ResourceInterface {
	resource := s.Dynamic.Resource(schema.GroupVersionResource{
		Group: request.Group, Version: request.Version, Resource: request.Resource,
	})
	if request.Namespaced {
		return resource.Namespace(request.Namespace)
	}
	return resource.Namespace("")
}

// servesVersion reports whether the class serves one version.
func servesVersion(class extension.ObjectClass, version string) bool {
	for _, served := range class.Versions {
		if served == version {
			return true
		}
	}
	return false
}

// submitFailure maps one cluster error to the executor's answer.
func submitFailure(err error) *refusal {
	switch {
	case apierrors.IsConflict(err):
		return &refusal{http.StatusConflict, "conflict", "对象已被其他写入修改，请重新读取后再提交"}
	case apierrors.IsForbidden(err):
		return &refusal{http.StatusForbidden, "permission_denied", "执行身份没有该对象类的写权"}
	case apierrors.IsAlreadyExists(err):
		return &refusal{http.StatusConflict, "conflict", "对象已存在"}
	case apierrors.IsNotFound(err):
		return &refusal{http.StatusNotFound, "not_found", "对象或对象类不存在"}
	case apierrors.IsInvalid(err):
		return &refusal{http.StatusUnprocessableEntity, "invalid_request", "对象被 API server 拒绝"}
	case confirmedRejection(err):
		return &refusal{http.StatusServiceUnavailable, codeUnavailable, "执行方提交被拒绝：" + err.Error()}
	default:
		return &refusal{http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方提交结果未知：" + err.Error()}
	}
}

// confirmedRejection reports whether the API server answered with a 4xx
// refusal: the request was rejected before commit. Timeouts, 5xx answers and
// transport failures may follow a committed write and stay unknown.
func confirmedRejection(err error) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return false
	}
	code := status.Status().Code
	return code >= 400 && code < 500
}

// writeFailure answers one refusal.
func writeFailure(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"code": code, "message": message},
	})
}
