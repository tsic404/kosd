package legacyremoval

import (
	"encoding/json"
	"net/http"
	"time"
)

// apiFailure is one KOSD-C-135 failure response.
type apiFailure struct {
	status             int
	code               string
	message            string
	stage              string
	retryable          bool
	requiresUserAction bool
	sideEffects        string
	allow              string
}

func invalidRequest(message string) *apiFailure {
	return &apiFailure{
		status: http.StatusBadRequest, code: CodeInvalidRequest, message: message,
		stage: StageValidate, requiresUserAction: true, sideEffects: SideEffectsNone,
	}
}

func methodNotAllowed(allow string) *apiFailure {
	return &apiFailure{
		status: http.StatusMethodNotAllowed, code: CodeMethodNotAllowed,
		message: "该路径不接受此 HTTP 方法", stage: StageValidate,
		requiresUserAction: true, sideEffects: SideEffectsNone, allow: allow,
	}
}

func unauthenticated() *apiFailure {
	return &apiFailure{
		status: http.StatusUnauthorized, code: CodeUnauthenticated,
		message: "原控制台会话缺失或已失效", stage: StageAuthenticate,
		requiresUserAction: true, sideEffects: SideEffectsNone,
	}
}

func forbidden(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusForbidden, code: CodeForbidden,
		message: "当前请求不能执行该匿名移除操作", stage: stage,
		requiresUserAction: true, sideEffects: SideEffectsNone,
	}
}

func credentialRefusal(code, stage string) *apiFailure {
	message := "匿名移除凭据已失效"
	switch code {
	case CodeCredentialExpired:
		message = "匿名移除凭据已过期"
	case CodeCredentialConsumed:
		message = "匿名移除凭据已使用"
	case CodeCredentialRevoked:
		message = "匿名移除凭据已被切换门撤销"
	}
	return &apiFailure{
		status: http.StatusForbidden, code: code, message: message, stage: stage,
		requiresUserAction: true, sideEffects: SideEffectsNone,
	}
}

func targetChanged(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusConflict, code: CodeTargetChanged,
		message: "目标条目已经变化，请重新读取匿名选择", stage: stage,
		requiresUserAction: true, sideEffects: SideEffectsNone,
	}
}

func cutoverPending(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusServiceUnavailable, code: CodeCutoverPending,
		message: "桌面条目切换门尚未通过，请稍后重试", stage: stage,
		retryable: true, sideEffects: SideEffectsNone,
	}
}

func sourceUnavailable(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusServiceUnavailable, code: CodeSourceUnavailable,
		message: "桌面条目来源暂不可判定，请稍后重试", stage: stage,
		retryable: true, sideEffects: SideEffectsNone,
	}
}

func authorizationUnavailable(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusServiceUnavailable, code: CodeAuthorizationUnknown,
		message: "当前授权暂不可判定，请稍后重试", stage: stage,
		retryable: true, sideEffects: SideEffectsNone,
	}
}

func extensionWriteUnavailable(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusServiceUnavailable, code: CodeExtensionWriteUnavail,
		message: "扩展写入执行方暂不可用，请稍后重试", stage: stage,
		retryable: true, sideEffects: SideEffectsNone,
	}
}

func acceptanceUnknown() *apiFailure {
	return &apiFailure{
		status: http.StatusServiceUnavailable, code: CodeAcceptanceUnknown,
		message: "受理结果尚未确认，请以原请求 ID 查回并用原 ID 与原句柄重试",
		stage:   StageSubmit, retryable: true, sideEffects: SideEffectsUnknown,
	}
}

func internalFailure(stage string) *apiFailure {
	return &apiFailure{
		status: http.StatusInternalServerError, code: CodeInternal,
		message: "内部处理失败", stage: stage, retryable: true,
		requiresUserAction: true, sideEffects: SideEffectsNone,
	}
}

func failureBody(failure *apiFailure) ErrorBody {
	stage := failure.stage
	if stage == "" {
		stage = StageValidate
	}
	sideEffects := failure.sideEffects
	if sideEffects == "" {
		sideEffects = SideEffectsNone
	}
	return ErrorBody{
		Code: failure.code, Message: failure.message, Stage: stage,
		ObjectRef: nil, Retryable: failure.retryable,
		RequiresUserAction: failure.requiresUserAction, SideEffects: sideEffects,
	}
}

// writeFailure writes one KOSD-C-135 error response with Cache-Control:
// no-store.
func writeFailure(w http.ResponseWriter, failure *apiFailure) {
	if failure.allow != "" {
		w.Header().Set("Allow", failure.allow)
	}
	writeJSON(w, failure.status, ErrorEnvelope{Error: failureBody(failure)})
}

// writeJSON writes one UTF-8 JSON response with Cache-Control: no-store.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// observedAt formats one result observation timestamp (KOSD-C-134).
func observedAt(now time.Time) string {
	return now.UTC().Format(time.RFC3339)
}

// resultPath is the same-origin absolute path for one request ID.
func resultPath(requestID string) string {
	return RequestPrefix + requestID
}

// acceptedResult builds the public result object of one stored accepted
// request (KOSD-C-134, KOSD-C-135).
func acceptedResult(accepted Accepted, now time.Time) Result {
	state := accepted.TerminalState
	if state == "" {
		state = StateAccepted
	}
	result := Result{
		RequestID:  accepted.RequestID,
		ResultPath: resultPath(accepted.RequestID),
		ObservedAt: observedAt(now),
		State:      state,
	}
	if state == StateFailed {
		result.Error = &ErrorBody{
			Code:               accepted.TerminalCode,
			Message:            "该次遗留条目移除已确认失败",
			Stage:              StageExecute,
			ObjectRef:          nil,
			Retryable:          false,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}
	}
	return result
}
