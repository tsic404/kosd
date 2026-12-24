package writeexec

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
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
	"github.com/tsic404/kosd/pkg/legacyremoval"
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
	// Outcomes retains the storage answers this executor records so a lost
	// control-plane answer can be recovered after a process replacement
	// without re-sending the write (KOSD-C-138, KOSD-C-128). Nil keeps an
	// in-process store; production wires a durable file store.
	Outcomes  OutcomeStore
	outcomeMu sync.Mutex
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
	if request.Verb == VerbWriteRegister {
		// Registration only records the immutable stage plan in the shared
		// ledger. Registration needs no live session authorization; the
		// executor re-checks the session when the stage is actually claimed
		// (KOSD-C-105, KOSD-C-128).
		record := outcomeRecordForRequest(request, submitResult{}, nil)
		record.Verb = request.OutcomeVerb
		record.Generation = request.Generation
		record.State = OutcomeStateRegistered
		record.Outcome = ""
		existing, created, err := s.outcomeStore().Register(r.Context(), record)
		if err != nil {
			if errors.Is(err, ErrOutcomeBindingConflict) || errors.Is(err, ErrOutcomeGeneration) {
				writeFailure(w, http.StatusConflict, "binding_conflict", "同一写入标识不能绑定不同的请求内容")
				return
			}
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方未能登记写入阶段："+err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"registered": created, "state": existing.State, "generation": existing.Generation,
		})
		return
	}
	key := outcomeKey(request)
	keyedWrite := key != "" && !isOutcomeQueryVerb(request.Verb)
	var component extension.InstalledComponent
	if isResultVerb(request.Verb) {
		component, failure = s.verifyResultComponent(r.Context(), request)
	} else {
		component, failure = s.verifySession(r.Context(), request)
	}
	if failure != nil {
		if keyedWrite {
			s.answerUnverifiedRefusal(w, r.Context(), key, request, failure)
			return
		}
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	if failure := s.verifyInstallation(request, component); failure != nil {
		if keyedWrite {
			s.answerUnverifiedRefusal(w, r.Context(), key, request, failure)
			return
		}
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	if request.Verb == VerbDeleteOutcome {
		outcome, found, err := s.lookupDeleteOutcome(r.Context(), request)
		if err != nil {
			if errors.Is(err, ErrOutcomeBindingConflict) {
				writeFailure(w, http.StatusConflict, "binding_conflict", "同一写入标识绑定了不同请求")
				return
			}
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果存储不可读："+err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"outcome": string(outcome), "found": found})
		return
	}
	if request.Verb == VerbWriteOutcome {
		record, found, err := s.lookupWriteOutcome(r.Context(), request)
		if err != nil {
			if errors.Is(err, ErrOutcomeBindingConflict) {
				writeFailure(w, http.StatusConflict, "binding_conflict", "同一写入标识绑定了不同请求")
				return
			}
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果存储不可读："+err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"outcome": record.Outcome, "uid": record.UID, "found": found,
			"resourceVersion": record.ResultResourceVersion, "state": record.State,
			"refusalStatus": record.RefusalStatus, "refusalCode": record.RefusalCode,
			"refusalMessage": record.RefusalMessage,
		})
		return
	}
	if request.Verb == VerbWriteSeal {
		sealer, ok := s.outcomeStore().(OutcomeSealer)
		if !ok {
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果存储不支持封存")
			return
		}
		// The seal query is sealed under its own verb; the stored claim is
		// bound to the original operation. Match it by the token-free
		// operation binding, never by the raw-token transport seal
		// (KOSD-C-105, KOSD-C-128).
		result, err := sealer.Seal(r.Context(), request.WriteID, "",
			originalOperationBinding(request, request.OutcomeVerb),
			OutcomeRefusal{Status: http.StatusServiceUnavailable, Code: codeUnavailable, Message: "执行方已封存该写入，未发出存储调用"})
		if err != nil {
			if errors.Is(err, ErrOutcomeBindingConflict) {
				writeFailure(w, http.StatusConflict, "binding_conflict", "同一写入标识绑定了不同请求")
				return
			}
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果存储不可读："+err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sealed": result.Sealed})
		return
	}
	if key != "" {
		claim := outcomeRecordForRequest(request, submitResult{}, nil)
		claim.Generation = request.Generation
		claim.Outcome = OutcomePending
		claim.State = OutcomeStateClaimed
		claim.UID = ""
		claim.ResultResourceVersion = ""
		// A dispatch is permitted only for a row the control plane already
		// registered. A missing row, unreadable ledger or mismatched
		// generation is a ledger anomaly that blocks the call (KOSD-C-105).
		existing, found, err := s.outcomeStore().Lookup(r.Context(), key)
		if err != nil {
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果存储不可读："+err.Error())
			return
		}
		if !found {
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方账本没有该派发行的登记")
			return
		}
		if existing.Generation != 0 && request.Generation != existing.Generation {
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方账本世代与派发许可不符")
			return
		}
		if existing.State == OutcomeStateRegistered {
			// Authorization is re-checked before the claim so an
			// unauthorized attempt can seal the unclaimed stage instead of
			// holding a claim it will never call storage with (KOSD-C-105).
			if r.Context().Err() != nil {
				s.answerRefusalAfterSeal(w, r.Context(), key, request,
					&refusal{http.StatusServiceUnavailable, codeUnavailable, "写入在调用存储前已取消"})
				return
			}
			if failure := s.authorizeClaimedWrite(r.Context(), request); failure != nil {
				s.answerRefusalAfterSeal(w, r.Context(), key, request, failure)
				return
			}
		}
		claimedRecord, claimed, claimErr := s.outcomeStore().Claim(r.Context(), claim)
		if claimErr != nil {
			if errors.Is(claimErr, ErrOutcomeBindingConflict) {
				writeFailure(w, http.StatusConflict, "binding_conflict", "同一写入标识不能绑定不同的请求内容")
				return
			}
			if errors.Is(claimErr, ErrOutcomeGeneration) || errors.Is(claimErr, ErrOutcomeUnregistered) {
				writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方未能认领写入阶段："+claimErr.Error())
				return
			}
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方未能留存写入声明："+claimErr.Error())
			return
		}
		if !claimed {
			writeRetainedOutcome(w, claimedRecord)
			return
		}
		// The claim is never transferred and never sealed after the fact: a
		// write that may have been sent stays unknown until its same-dispatch
		// evidence is recovered (KOSD-C-105).
		result, failure := s.submit(r.Context(), request)
		completed := outcomeRecordForRequest(request, result, failure)
		completed.Generation = firstNonZero(claimedRecord.Generation, request.Generation)
		completed.State = OutcomeStateFinal
		if failure != nil && failure.code == codeUnavailable {
			// A claimed stage cannot be reported as never sent.
			failure = &refusal{http.StatusServiceUnavailable, codeOutcomeUnknown, "写入已认领但未确认发出，结果未知"}
		} else if recordErr := s.outcomeStore().Complete(r.Context(), completed); recordErr != nil {
			failure = &refusal{http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果未留存：" + recordErr.Error()}
		}
		if failure != nil {
			writeFailure(w, failure.status, failure.code, failure.message)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"uid": string(result.UID), "resourceVersion": result.ResourceVersion,
		})
		return
	}
	result, failure := s.submit(r.Context(), request)
	if recordErr := s.recordWriteOutcome(r.Context(), request, result, failure); recordErr != nil {
		failure = &refusal{http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方结果未留存：" + recordErr.Error()}
	}
	if failure != nil {
		writeFailure(w, failure.status, failure.code, failure.message)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"uid": string(result.UID), "resourceVersion": result.ResourceVersion,
	})
}

// authorizeClaimedWrite rechecks the session and declaration after this
// process won the claim and before it calls storage. A loser of the atomic
// claim never reaches this check (KOSD-C-104, KOSD-C-105).
func (s *Server) authorizeClaimedWrite(ctx context.Context, request Request) *refusal {
	if isResultVerb(request.Verb) {
		return nil
	}
	component, failure := s.verifySession(ctx, request)
	if failure != nil {
		return failure
	}
	return s.verifyInstallation(request, component)
}

// writeRetainedOutcome answers with the executor's already retained answer for
// one idempotent dispatch key without resubmitting the write (KOSD-C-128).
func writeRetainedOutcome(w http.ResponseWriter, record OutcomeRecord) {
	if record.State == OutcomeStateSealed {
		writePersistedRefusal(w, record)
		return
	}
	if record.State == OutcomeStateClaimed || record.Outcome == OutcomePending {
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "扩展写入执行方的写入结果未知")
		return
	}
	switch record.Outcome {
	case "succeeded", "deleted":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"uid": record.UID, "resourceVersion": record.ResultResourceVersion,
		})
	case "forbidden":
		writeFailure(w, http.StatusForbidden, "permission_denied", "执行方拒绝了这次扩展写入")
	case "target_changed":
		writeFailure(w, http.StatusConflict, "conflict", "扩展对象已被其他写入修改")
	case "unavailable":
		writeFailure(w, http.StatusServiceUnavailable, codeUnavailable, "扩展写入执行方不可用")
	default:
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "扩展写入执行方的写入结果未知")
	}
}

// writePersistedRefusal answers from the original row's persisted seal
// evidence; a sealed row without evidence keeps the write pending instead of
// confirming a failure from another attempt (KOSD-C-105, KOSD-C-128).
func writePersistedRefusal(w http.ResponseWriter, record OutcomeRecord) {
	if record.State != OutcomeStateSealed || record.RefusalStatus == 0 || record.RefusalCode == "" {
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "执行方已封存但缺少原确证，写入结果未知")
		return
	}
	writeFailure(w, record.RefusalStatus, record.RefusalCode, record.RefusalMessage)
}

func (s *Server) sealRefusal(ctx context.Context, key string, request Request, failure *refusal) (SealResult, error) {
	sealer, ok := s.outcomeStore().(OutcomeSealer)
	if !ok {
		return SealResult{}, errors.New("writeexec: outcome store cannot seal")
	}
	return sealer.Seal(ctx, key, request.Binding, request.OperationBinding,
		OutcomeRefusal{Status: failure.status, Code: failure.code, Message: failure.message})
}

// answerRefusalAfterSeal projects a pre-storage refusal only when this
// executor wins the registered -> sealed transition. A dispatch another
// replica already claimed may still commit, so a lost seal answers from the
// original ledger state instead of reporting the local refusal as a confirmed
// failure (KOSD-C-105, KOSD-C-128).
func (s *Server) answerRefusalAfterSeal(w http.ResponseWriter, ctx context.Context, key string, request Request, failure *refusal) {
	result, err := s.sealRefusal(ctx, key, request, failure)
	if err != nil {
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "写入封存未确证，执行方结果未知")
		return
	}
	if result.Sealed {
		writePersistedRefusal(w, result.Record)
		return
	}
	record, found, lookupErr := s.outcomeStore().Lookup(ctx, key)
	if lookupErr != nil || !found ||
		!sameOutcomeBinding(record, OutcomeRecord{Binding: request.Binding, OperationBinding: request.OperationBinding}) {
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "写入封存未确证，执行方结果未知")
		return
	}
	writeRetainedOutcome(w, record)
}

// answerUnverifiedRefusal answers a local refusal for a registered dispatch
// whose caller failed the first verification. A confirmed refusal can only
// come from the original row's persisted seal evidence: a registered row with
// this exact binding may be sealed atomically, while claimed or final rows
// answer unknown so the unverified caller neither settles the write nor
// learns its retained result (KOSD-C-105, KOSD-C-128).
func (s *Server) answerUnverifiedRefusal(w http.ResponseWriter, ctx context.Context, key string, request Request, failure *refusal) {
	record, found, err := s.outcomeStore().Lookup(ctx, key)
	if err != nil || !found ||
		!sameOutcomeBinding(record, OutcomeRecord{Binding: request.Binding, OperationBinding: request.OperationBinding}) {
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "写入未通过核验，原派发结果未知")
		return
	}
	switch record.State {
	case OutcomeStateSealed:
		writePersistedRefusal(w, record)
	case OutcomeStateRegistered:
		result, sealErr := s.sealRefusal(ctx, key, request, failure)
		if sealErr != nil || !result.Sealed {
			writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "写入未通过核验，原派发结果未知")
			return
		}
		writePersistedRefusal(w, result.Record)
	default:
		writeFailure(w, http.StatusServiceUnavailable, codeOutcomeUnknown, "写入未通过核验，原派发结果未知")
	}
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
		query := request.Verb == VerbWriteOutcome || request.Verb == VerbWriteSeal
		if !query && name != "" && name != request.Name {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "对象名与绑定目标不一致"}
		}
		objectNamespace, _, _ := unstructured.NestedString(request.Object, "metadata", "namespace")
		if !query && request.Namespaced {
			if objectNamespace != "" && objectNamespace != request.Namespace {
				return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "对象命名空间与绑定目标不一致"}
			}
		} else if !query && objectNamespace != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "集群作用域对象不带命名空间"}
		}
	}
	switch request.Verb {
	case VerbWriteRegister:
		if (request.WriteID == "" && request.DispatchEvidence == "") ||
			(request.OutcomeVerb != VerbCreate && request.OutcomeVerb != VerbUpdate &&
				request.OutcomeVerb != VerbDelete && request.OutcomeVerb != VerbFailure) {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "阶段登记缺少原操作或标识"}
		}
	case VerbCreate, VerbUpdate:
		if request.Object == nil || request.Name == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "写入缺少对象或对象名"}
		}
		if carriesReservedMarker(request.Object) {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request",
				"写入不得设置占位标记或结果注解"}
		}
	case VerbDelete:
		if request.Name == "" || request.ResourceVersion == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "删除缺少对象名或版本前提"}
		}
	case VerbFailure:
		if request.Placeholder == "" || request.Failure == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "失败结果缺少占位或原因"}
		}
		if request.PlaceholderUID != "" && request.PlaceholderResourceVersion == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "失败结果缺少占位版本前提"}
		}
	case VerbSuccess:
		if request.Placeholder == "" || request.PlaceholderUID == "" || request.PlaceholderResourceVersion == "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "成功结果缺少占位"}
		}
	case VerbPlaceholderCreate:
		if request.Name == "" || request.Namespace == "" || !request.Namespaced ||
			request.Group != legacyremoval.DesktopEntryGroup ||
			request.Kind != legacyremoval.DesktopEntryKind ||
			request.Resource != legacyremoval.DesktopEntryResource ||
			request.Version != "v1" ||
			!strings.HasPrefix(request.Name, legacyremoval.PlaceholderPrefix) ||
			request.Object != nil || request.Placeholder != "" || request.Failure != "" ||
			request.ResourceVersion != "" || request.UID != "" || request.PlaceholderUID != "" ||
			request.PlaceholderResourceVersion != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "占位创建缺少完整身份"}
		}
	case VerbPlaceholderReclaim:
		if request.Name == "" || request.UID == "" || request.ResourceVersion == "" ||
			!request.Namespaced ||
			request.Group != legacyremoval.DesktopEntryGroup ||
			request.Kind != legacyremoval.DesktopEntryKind ||
			request.Resource != legacyremoval.DesktopEntryResource ||
			request.Version != "v1" ||
			!strings.HasPrefix(request.Name, legacyremoval.PlaceholderPrefix) ||
			request.Object != nil || request.Placeholder != "" || request.Failure != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "占位回收缺少 UID 或版本前提"}
		}
	case VerbDeleteOutcome:
		if request.Namespace == "" || request.Name == "" || request.UID == "" ||
			request.ResourceVersion == "" || request.DispatchEvidence == "" ||
			!request.Namespaced ||
			request.Group != legacyremoval.DesktopEntryGroup ||
			request.Kind != legacyremoval.DesktopEntryKind ||
			request.Resource != legacyremoval.DesktopEntryResource ||
			request.Version != "v1" ||
			request.Object != nil || request.Placeholder != "" || request.Failure != "" ||
			request.PlaceholderUID != "" || request.PlaceholderResourceVersion != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "删除结果查询缺少完整绑定"}
		}
	case VerbWriteOutcome:
		if request.Namespace == "" || request.Name == "" || request.WriteID == "" ||
			(request.OutcomeVerb != VerbCreate && request.OutcomeVerb != VerbUpdate && request.OutcomeVerb != VerbDelete) ||
			!request.Namespaced ||
			request.Group != legacyremoval.DesktopEntryGroup ||
			request.Kind != legacyremoval.DesktopEntryKind ||
			request.Resource != legacyremoval.DesktopEntryResource ||
			request.Version != "v1" ||
			request.Placeholder != "" || request.Failure != "" ||
			request.PlaceholderUID != "" || request.PlaceholderResourceVersion != "" ||
			request.DispatchEvidence != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "写入结果查询缺少完整绑定"}
		}
	case VerbWriteSeal:
		if request.Namespace == "" || request.Name == "" || request.WriteID == "" ||
			(request.OutcomeVerb != VerbCreate && request.OutcomeVerb != VerbUpdate && request.OutcomeVerb != VerbDelete) ||
			!request.Namespaced ||
			request.Group != legacyremoval.DesktopEntryGroup ||
			request.Kind != legacyremoval.DesktopEntryKind ||
			request.Resource != legacyremoval.DesktopEntryResource ||
			request.Version != "v1" ||
			request.Placeholder != "" || request.Failure != "" ||
			request.PlaceholderUID != "" || request.PlaceholderResourceVersion != "" ||
			request.DispatchEvidence != "" {
			return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "写入封存缺少完整绑定"}
		}
	default:
		return Request{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "未知的写入动作"}
	}
	return request, nil
}

// verifyBinding recomputes the seal over the request as received.
func (s *Server) verifyBinding(request Request) *refusal {
	if request.Binding == "" || request.Binding != request.Digest() ||
		request.OperationBinding == "" || request.OperationBinding != request.OperationDigest() {
		return &refusal{http.StatusForbidden, "permission_denied", "授权绑定与请求内容不符"}
	}
	return nil
}

// verifySession re-reads the original session and its current role. The control
// plane's relayed facts are only accepted when they match what this process
// reads itself (KOSD-C-104).
func (s *Server) verifySession(ctx context.Context, request Request) (extension.InstalledComponent, *refusal) {
	if s.Sessions == nil || (request.SessionToken == "" && request.SessionHash == "") {
		return extension.InstalledComponent{}, &refusal{http.StatusUnauthorized, "unauthenticated", "缺少可核实的会话"}
	}
	hash := request.SessionHash
	if hash == "" {
		hash = sessionHash(request.SessionToken)
	}
	stored, err := s.Sessions.Session(ctx, hash)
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
	if request.AccountID != "" && stored.AccountID != request.AccountID {
		return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "会话与请求的账号身份不符"}
	}
	return s.componentForInstall(ctx, request.InstallUID)
}

// verifyResultComponent resolves the install binding of a terminal result
// write. Result recording stays possible while an accepted removal's session,
// role or component enablement is being withdrawn (KOSD-C-103, KOSD-C-138).
func (s *Server) verifyResultComponent(ctx context.Context, request Request) (extension.InstalledComponent, *refusal) {
	if request.InstallUID == "" {
		return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "缺少安装实例绑定"}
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
	// A terminal result write or query remains bound to the original install
	// and declaration even after that component is withdrawn or its
	// declaration changes (KOSD-C-103, KOSD-C-105).
	return extension.InstalledComponent{}, nil
}

func (s *Server) componentForInstall(ctx context.Context, installUID string) (extension.InstalledComponent, *refusal) {
	components, err := s.components(ctx)
	if err != nil {
		return extension.InstalledComponent{}, &refusal{http.StatusServiceUnavailable, codeUnavailable, "扩展声明不可读取"}
	}
	for _, component := range components {
		if component.UID == installUID {
			return component, nil
		}
	}
	return extension.InstalledComponent{}, &refusal{http.StatusForbidden, "permission_denied", "声明的安装实例已不存在"}
}

// verifyInstallation checks the declaration, class and role the request names.
func (s *Server) verifyInstallation(request Request, component extension.InstalledComponent) *refusal {
	result := isResultVerb(request.Verb)
	if result {
		if component.UID != "" {
			if component.Loaded.Identifier != "" && request.Extension != "" &&
				component.Loaded.Identifier != request.Extension {
				return &refusal{http.StatusForbidden, "permission_denied", "声明版本与请求不符"}
			}
		}
		if request.Namespaced && !s.approvedNamespace(request.Namespace) {
			return &refusal{http.StatusForbidden, "permission_denied", "该命名空间未被安装批准"}
		}
		if !request.Namespaced && request.Namespace != "" {
			return &refusal{http.StatusForbidden, "permission_denied", "集群作用域对象不带命名空间"}
		}
		return nil
	}
	if !result && !component.Active() {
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
	if !result && !component.AllowsWrite(request.Group, request.Kind, write.Role(request.Role)) {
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

type submitResult struct {
	UID             types.UID
	ResourceVersion string
}

// submit carries out the verified write with the executor's own client.
func (s *Server) submit(ctx context.Context, request Request) (submitResult, *refusal) {
	resource := s.resource(request)
	switch request.Verb {
	case VerbCreate:
		object := &unstructured.Unstructured{Object: request.Object}
		created, err := resource.Create(ctx, object, metav1.CreateOptions{FieldManager: FieldManager})
		if err != nil {
			return submitResult{}, submitFailure(err)
		}
		return submitResult{UID: created.GetUID(), ResourceVersion: created.GetResourceVersion()}, nil
	case VerbUpdate:
		object := &unstructured.Unstructured{Object: request.Object}
		if request.ResourceVersion != "" {
			object.SetResourceVersion(request.ResourceVersion)
		}
		updated, err := resource.Update(ctx, object, metav1.UpdateOptions{FieldManager: FieldManager})
		if err != nil {
			return submitResult{}, submitFailure(err)
		}
		return submitResult{UID: updated.GetUID(), ResourceVersion: updated.GetResourceVersion()}, nil
	case VerbDelete:
		version := request.ResourceVersion
		preconditions := &metav1.Preconditions{ResourceVersion: &version}
		if request.UID != "" {
			uid := types.UID(request.UID)
			preconditions.UID = &uid
		}
		if err := resource.Delete(ctx, request.Name, metav1.DeleteOptions{
			Preconditions: preconditions,
		}); err != nil {
			if !apierrors.IsNotFound(err) || request.UID != "" {
				return submitResult{}, submitFailure(err)
			}
		}
		return submitResult{}, nil
	case VerbFailure:
		return submitResult{}, s.recordFailure(ctx, request)
	case VerbSuccess:
		return submitResult{}, s.recordSuccess(ctx, request)
	case VerbPlaceholderCreate:
		uid, failure := s.createPlaceholder(ctx, request)
		if failure != nil {
			return submitResult{}, failure
		}
		current, err := s.resource(request).Get(ctx, request.Name, metav1.GetOptions{})
		if err == nil {
			return submitResult{UID: uid, ResourceVersion: current.GetResourceVersion()}, nil
		}
		return submitResult{UID: uid}, nil
	case VerbPlaceholderReclaim:
		return submitResult{}, s.reclaimPlaceholder(ctx, request)
	}
	return submitResult{}, &refusal{http.StatusUnprocessableEntity, "invalid_request", "未知的写入动作"}
}

// recordFailure writes the stable failure reason onto the accepted placeholder
// (KOSD-C-105). It changes metadata.annotations only: neither the business spec
// nor status is touched.
func (s *Server) recordFailure(ctx context.Context, request Request) *refusal {
	// A merge patch writes the one annotation and nothing else: the executor
	// holds no read on the class and must not rewrite the business spec or the
	// status (KOSD-C-105).
	resourceVersion := request.PlaceholderResourceVersion
	annotations := map[string]string{controlplane.WriteFailureAnnotation: request.Failure}
	if request.PlaceholderUID != "" {
		var failure *refusal
		resourceVersion, failure = s.verifyFailureTarget(ctx, request)
		if failure != nil {
			return failure
		}
		// The internal result identity is written in the same patch as the
		// public reason so a later recovery can prove this result projected
		// the annotation (KOSD-C-105, KOSD-C-128).
		if request.WriteID != "" {
			annotations[controlplane.WriteFailureResultAnnotation] = request.WriteID
		}
	}
	patch, err := terminalPatch(annotations, request.PlaceholderUID, resourceVersion)
	if err != nil {
		return submitFailure(err)
	}
	if _, err := s.resource(request).Patch(ctx, request.Placeholder, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		if request.PlaceholderUID != "" || !apierrors.IsNotFound(err) {
			return submitFailure(err)
		}
	}
	return nil
}

// verifyFailureTarget pins an ordinary placeholder failure annotation to the
// exact object and version the control plane admitted (KOSD-C-105,
// KOSD-C-128). A legacy removal placeholder keeps the stricter KOSD-C-138
// terminal verification.
func (s *Server) verifyFailureTarget(ctx context.Context, request Request) (string, *refusal) {
	current, err := s.resource(request).Get(ctx, request.Placeholder, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", &refusal{http.StatusNotFound, "not_found", "占位对象不存在"}
	}
	if err != nil {
		return "", submitFailure(err)
	}
	if current.GetAnnotations()[legacyremoval.WriteOperationLabel] == legacyremoval.WriteOperationRemoval {
		return s.verifyLegacyTerminal(ctx, request, controlplane.WriteFailureAnnotation, request.Failure)
	}
	if string(current.GetUID()) != request.PlaceholderUID {
		return "", &refusal{http.StatusConflict, "conflict", "占位对象身份已变化"}
	}
	annotations := current.GetAnnotations()
	if success, present := annotations[legacyremoval.WriteSuccessAnnotation]; present && success != "" {
		return "", &refusal{http.StatusConflict, "conflict", "占位已记录成功终态"}
	}
	existingReason := annotations[controlplane.WriteFailureAnnotation]
	existingResult := annotations[controlplane.WriteFailureResultAnnotation]
	if existingReason != "" {
		// A same-reason annotation is only this result's projection when it
		// carries the bound result identity; an isolated same-code annotation
		// never settles or re-labels it (KOSD-C-105).
		if existingReason != request.Failure || existingResult != request.WriteID {
			return "", &refusal{http.StatusConflict, "conflict", "占位失败注解不可修改"}
		}
		// The annotation is already the confirmed projection of this result;
		// the patch that wrote it advanced the version, so the original
		// precondition no longer applies.
		return current.GetResourceVersion(), nil
	}
	if existingResult != "" {
		return "", &refusal{http.StatusConflict, "conflict", "占位失败注解不可修改"}
	}
	if request.PlaceholderResourceVersion != "" && current.GetResourceVersion() != request.PlaceholderResourceVersion {
		return "", &refusal{http.StatusConflict, "conflict", "占位对象版本已变化"}
	}
	return current.GetResourceVersion(), nil
}

// recordSuccess writes the success annotation on the exact placeholder object
// after storage confirmed the original target UID is gone (KOSD-C-138).
func (s *Server) recordSuccess(ctx context.Context, request Request) *refusal {
	resourceVersion, failure := s.verifyLegacyTerminal(ctx, request, legacyremoval.WriteSuccessAnnotation, "true")
	if failure != nil {
		return failure
	}
	patch, err := terminalPatch(map[string]string{legacyremoval.WriteSuccessAnnotation: "true"},
		request.PlaceholderUID, resourceVersion)
	if err != nil {
		return submitFailure(err)
	}
	if _, err := s.resource(request).Patch(ctx, request.Placeholder, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return submitFailure(err)
	}
	return nil
}

// verifyLegacyTerminal reads the exact placeholder before a legacy removal
// terminal annotation is written and refuses a different object, a moved
// version, a conflicting terminal annotation or a non-placeholder
// (KOSD-C-138). It returns the version the patch must name as its
// precondition.
func (s *Server) verifyLegacyTerminal(ctx context.Context, request Request, annotation, value string) (string, *refusal) {
	current, err := s.resource(request).Get(ctx, request.Placeholder, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", &refusal{http.StatusNotFound, "not_found", "占位对象不存在"}
	}
	if err != nil {
		return "", submitFailure(err)
	}
	if string(current.GetUID()) != request.PlaceholderUID {
		return "", &refusal{http.StatusConflict, "conflict", "占位对象身份已变化"}
	}
	if request.PlaceholderResourceVersion != "" && current.GetResourceVersion() != request.PlaceholderResourceVersion {
		return "", &refusal{http.StatusConflict, "conflict", "占位对象版本已变化"}
	}
	labels := current.GetLabels()
	annotations := current.GetAnnotations()
	if labels[legacyremoval.PlaceholderLabel] != "true" ||
		annotations[legacyremoval.WriteOperationLabel] != legacyremoval.WriteOperationRemoval {
		return "", &refusal{http.StatusConflict, "conflict", "目标对象不是本次受理的占位"}
	}
	success, hasSuccess := annotations[legacyremoval.WriteSuccessAnnotation]
	failure, hasFailure := annotations[legacyremoval.WriteFailureAnnotation]
	if hasSuccess && hasFailure {
		return "", &refusal{http.StatusConflict, "conflict", "占位已存在冲突的终态注解"}
	}
	if annotation == legacyremoval.WriteSuccessAnnotation {
		if hasFailure {
			return "", &refusal{http.StatusConflict, "conflict", "占位已记录失败终态"}
		}
		if hasSuccess && success != value {
			return "", &refusal{http.StatusConflict, "conflict", "占位成功注解不可修改"}
		}
	} else {
		if hasSuccess {
			return "", &refusal{http.StatusConflict, "conflict", "占位已记录成功终态"}
		}
		if hasFailure && failure != value {
			return "", &refusal{http.StatusConflict, "conflict", "占位失败注解不可修改"}
		}
	}
	return current.GetResourceVersion(), nil
}

func terminalPatch(annotations map[string]string, uid, resourceVersion string) ([]byte, error) {
	metadata := map[string]any{
		"annotations": annotations,
	}
	if uid != "" {
		metadata["uid"] = uid
	}
	if resourceVersion != "" {
		metadata["resourceVersion"] = resourceVersion
	}
	return json.Marshal(map[string]any{"metadata": metadata})
}

// createPlaceholder creates the independent KOSD-C-138 placeholder object.
// Only the executor builds its labels, annotations and empty spec; a caller
// cannot submit marker labels or business fields.
func (s *Server) createPlaceholder(ctx context.Context, request Request) (types.UID, *refusal) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": request.Group + "/" + request.Version,
		"kind":       request.Kind,
		"metadata": map[string]any{
			"name":      request.Name,
			"namespace": request.Namespace,
			"labels": map[string]any{
				legacyremoval.PlaceholderLabel: "true",
			},
			"annotations": map[string]any{
				legacyremoval.WriteOperationLabel: legacyremoval.WriteOperationRemoval,
			},
		},
		"spec": map[string]any{},
	}}
	created, err := s.resource(request).Create(ctx, object, metav1.CreateOptions{FieldManager: FieldManager})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return "", &refusal{http.StatusConflict, "name_taken", "占位名称已被占用"}
		}
		return "", submitFailure(err)
	}
	return created.GetUID(), nil
}

// reclaimPlaceholder removes a successful placeholder by its own UID and
// version precondition (KOSD-C-138).
func (s *Server) reclaimPlaceholder(ctx context.Context, request Request) *refusal {
	current, err := s.resource(request).Get(ctx, request.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return submitFailure(err)
	}
	if string(current.GetUID()) != request.UID || current.GetResourceVersion() != request.ResourceVersion {
		return &refusal{http.StatusConflict, "conflict", "占位对象身份或版本已变化"}
	}
	annotations := current.GetAnnotations()
	if current.GetLabels()[legacyremoval.PlaceholderLabel] != "true" ||
		annotations[legacyremoval.WriteOperationLabel] != legacyremoval.WriteOperationRemoval ||
		annotations[legacyremoval.WriteFailureAnnotation] != "" {
		return &refusal{http.StatusConflict, "conflict", "不能回收失败占位或非占位对象"}
	}
	if success, present := annotations[legacyremoval.WriteSuccessAnnotation]; present && success != "true" {
		return &refusal{http.StatusConflict, "conflict", "占位成功注解不合法"}
	}
	version := request.ResourceVersion
	uid := types.UID(request.UID)
	err = s.resource(request).Delete(ctx, request.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version},
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return submitFailure(err)
	}
	return nil
}

// carriesReservedMarker reports whether a submitted object tries to set the
// executor's placeholder or result markers. Only the executor writes them
// (KOSD-C-105, KOSD-C-138).
func carriesReservedMarker(object map[string]any) bool {
	labels, _, _ := unstructured.NestedStringMap(object, "metadata", "labels")
	if _, present := labels[legacyremoval.PlaceholderLabel]; present {
		return true
	}
	annotations, _, _ := unstructured.NestedStringMap(object, "metadata", "annotations")
	for _, key := range []string{
		controlplane.WriteFailureAnnotation,
		legacyremoval.WriteSuccessAnnotation,
		legacyremoval.WriteOperationLabel,
	} {
		if _, present := annotations[key]; present {
			return true
		}
	}
	return false
}

// isResultVerb reports whether one request records the terminal outcome of an
// already accepted write rather than submitting a new user write.
func isResultVerb(verb Verb) bool {
	switch verb {
	case VerbFailure, VerbSuccess, VerbPlaceholderReclaim, VerbDeleteOutcome, VerbWriteOutcome, VerbWriteSeal:
		return true
	default:
		return false
	}
}

// isOutcomeQueryVerb reports outcome-only verbs that read or seal the shared
// ledger rather than dispatch a write; their local refusals never confirm an
// original dispatch failure.
func isOutcomeQueryVerb(verb Verb) bool {
	switch verb {
	case VerbDeleteOutcome, VerbWriteOutcome, VerbWriteSeal:
		return true
	default:
		return false
	}
}

// maxDispatchOutcomes bounds the default in-process outcome records.
const maxDispatchOutcomes = 4096

func (s *Server) outcomeStore() OutcomeStore {
	s.outcomeMu.Lock()
	defer s.outcomeMu.Unlock()
	if s.Outcomes == nil {
		s.Outcomes = newMemoryOutcomeStore(maxDispatchOutcomes)
	}
	return s.Outcomes
}

// outcomeForFailure maps one executor answer to the stable outcome recorded
// for recovery (KOSD-C-138, KOSD-C-128).
func outcomeForFailure(verb Verb, failure *refusal) string {
	if failure == nil {
		if verb == VerbDelete {
			return string(legacyremoval.DeleteSucceeded)
		}
		return "succeeded"
	}
	switch failure.status {
	case http.StatusForbidden, http.StatusUnauthorized:
		if verb == VerbDelete {
			return string(legacyremoval.DeleteForbidden)
		}
		return "forbidden"
	case http.StatusNotFound, http.StatusConflict:
		if verb == VerbDelete {
			return string(legacyremoval.DeleteTargetChanged)
		}
		return "target_changed"
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		if verb == VerbDelete {
			return string(legacyremoval.DeleteUnavailable)
		}
		return "unavailable"
	case http.StatusServiceUnavailable:
		if failure.code == codeUnavailable {
			if verb == VerbDelete {
				return string(legacyremoval.DeleteUnavailable)
			}
			return "unavailable"
		}
		return "unknown"
	default:
		return "unknown"
	}
}

func outcomeKey(request Request) string {
	if request.DispatchEvidence != "" {
		return request.DispatchEvidence
	}
	return request.WriteID
}

// recordWriteOutcome retains the storage answer of one submitted write before
// the executor answers the control plane (KOSD-C-138, KOSD-C-128).
func (s *Server) recordWriteOutcome(ctx context.Context, request Request, result submitResult, failure *refusal) error {
	if isResultVerb(request.Verb) {
		return nil
	}
	key := outcomeKey(request)
	if key == "" {
		return nil
	}
	record := outcomeRecordForRequest(request, result, failure)
	record.State = OutcomeStateFinal
	return s.outcomeStore().Record(ctx, record)
}

func outcomeRecordForRequest(request Request, result submitResult, failure *refusal) OutcomeRecord {
	return OutcomeRecord{
		Key: outcomeKey(request), Verb: request.Verb, Outcome: outcomeForFailure(request.Verb, failure),
		UID: string(result.UID), ResultResourceVersion: result.ResourceVersion,
		SessionHash: request.SessionHash, AccountID: request.AccountID,
		Username: request.Username, Role: request.Role, Extension: request.Extension, InstallationUID: request.InstallUID,
		Declaration: request.Declaration, Group: request.Group, Version: request.Version,
		Kind: request.Kind, Resource: request.Resource, Namespaced: request.Namespaced,
		Namespace: request.Namespace, Name: request.Name, TargetUID: request.UID,
		ResourceVersion: request.ResourceVersion, DispatchEvidence: request.DispatchEvidence,
		WriteID: request.WriteID, Generation: request.Generation,
		Binding: request.Binding, OperationBinding: request.OperationBinding,
		PlaceholderUID:             request.PlaceholderUID,
		PlaceholderResourceVersion: request.PlaceholderResourceVersion, RecordedAt: time.Now().UTC(),
	}
}

func outcomeRecordMatches(record OutcomeRecord, request Request) bool {
	if request.OutcomeVerb != "" && record.Verb != request.OutcomeVerb {
		return false
	}
	if request.WriteID != "" && record.WriteID != request.WriteID {
		return false
	}
	if request.DispatchEvidence != "" && record.DispatchEvidence != request.DispatchEvidence {
		return false
	}
	fields := []struct{ record, request string }{
		{record.InstallationUID, request.InstallUID},
		{record.Declaration, request.Declaration},
		{record.Extension, request.Extension},
		{record.Group, request.Group},
		{record.Version, request.Version},
		{record.Kind, request.Kind},
		{record.Resource, request.Resource},
		{record.Namespace, request.Namespace},
		{record.Name, request.Name},
		{record.TargetUID, request.UID},
		{record.ResourceVersion, request.ResourceVersion},
		{record.SessionHash, request.SessionHash},
		{record.AccountID, request.AccountID},
		{record.Username, request.Username},
		{record.Role, request.Role},
		{record.PlaceholderUID, request.PlaceholderUID},
		{record.PlaceholderResourceVersion, request.PlaceholderResourceVersion},
	}
	for _, field := range fields {
		if field.request != "" && field.record != field.request {
			return false
		}
	}
	if request.Namespaced && !record.Namespaced {
		return false
	}
	return true
}

func (s *Server) lookupDeleteOutcome(ctx context.Context, request Request) (legacyremoval.DeleteOutcome, bool, error) {
	record, found, err := s.outcomeStore().Lookup(ctx, request.DispatchEvidence)
	if err != nil {
		return legacyremoval.DeleteUnknown, false, err
	}
	if !found {
		return legacyremoval.DeleteUnknown, false, nil
	}
	if record.Verb != VerbDelete || !outcomeRecordMatches(record, request) {
		return legacyremoval.DeleteUnknown, false, ErrOutcomeBindingConflict
	}
	if record.OperationBinding != "" && record.OperationBinding != originalOperationBinding(request, record.Verb) {
		return legacyremoval.DeleteUnknown, false, ErrOutcomeBindingConflict
	}
	if record.State == OutcomeStateSealed {
		// A sealed row was sealed before the delete was dispatched, so no
		// storage outcome ever confirmed it. Classify only by the original
		// persisted refusal: 401/403 is the same confirmed forbidden refusal
		// the delivered path reports, and every other state (missing evidence,
		// non-terminal or unlisted statuses such as 503) stays pending instead
		// of settling the removal (KOSD-C-138).
		if record.RefusalStatus == 0 || record.RefusalCode == "" {
			// A sealed row without persisted refusal evidence cannot settle the
			// removal; the accepted request stays pending (KOSD-C-138).
			return legacyremoval.DeleteUnknown, false, nil
		}
		if record.RefusalStatus == http.StatusForbidden || record.RefusalStatus == http.StatusUnauthorized {
			// The same persisted refusal the normal delete path reports as
			// forbidden; recovery must not drift to unavailable (KOSD-C-138).
			return legacyremoval.DeleteForbidden, true, nil
		}
		return legacyremoval.DeleteUnknown, false, nil
	}
	if record.State == OutcomeStateClaimed || record.Outcome == OutcomePending {
		return legacyremoval.DeleteUnknown, true, nil
	}
	switch legacyremoval.DeleteOutcome(record.Outcome) {
	case legacyremoval.DeleteSucceeded, legacyremoval.DeleteForbidden,
		legacyremoval.DeleteTargetChanged, legacyremoval.DeleteUnavailable,
		legacyremoval.DeleteUnknown:
		return legacyremoval.DeleteOutcome(record.Outcome), true, nil
	default:
		return legacyremoval.DeleteUnknown, true, nil
	}
}

func (s *Server) lookupWriteOutcome(ctx context.Context, request Request) (OutcomeRecord, bool, error) {
	record, found, err := s.outcomeStore().Lookup(ctx, request.WriteID)
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	if !found {
		return OutcomeRecord{}, false, nil
	}
	if !outcomeRecordMatches(record, request) {
		return OutcomeRecord{}, false, ErrOutcomeBindingConflict
	}
	if record.Generation != 0 && request.Generation != 0 && record.Generation != request.Generation {
		return OutcomeRecord{}, false, ErrOutcomeGeneration
	}
	if record.OperationBinding != "" && record.OperationBinding != originalOperationBinding(request, record.Verb) {
		return OutcomeRecord{}, false, ErrOutcomeBindingConflict
	}
	return record, true, nil
}

// originalOperationBinding recomputes the stable operation binding of the
// original write from a query that carries the same bound fields
// (KOSD-C-105, KOSD-C-128).
func originalOperationBinding(request Request, verb Verb) string {
	original := request
	original.OutcomeVerb = verb
	return original.OperationDigest()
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
