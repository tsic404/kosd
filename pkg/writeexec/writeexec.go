// Package writeexec carries user writes of extension object classes from the
// control plane to an executor running as its own cluster identity (ADR-048).
//
// The control plane is the trusted entry: it verifies the session, the role and
// the extension declaration and binds that judgement to the exact request. The
// executor independently re-verifies the same session, role, declaration and
// install instance before it submits the write, so a claim the control plane
// relays cannot by itself authorize anything (KOSD-C-103, KOSD-C-104).
package writeexec

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/pkg/controlplane"
)

// The wire protocol: one request, one answer.
const (
	// Path is where the executor accepts one write.
	Path = "/api/v1/writes"
	// MaxRequestBytes bounds one request body.
	MaxRequestBytes = 4 << 20
	// FieldManager is what the executor writes as. It is not the control
	// plane's manager: the executor identity is the writer of record (C-14).
	FieldManager = "kos-extension-writer"
)

// Verb is what one request does to one object.
type Verb string

const (
	// VerbCreate creates an object.
	VerbCreate Verb = "create"
	// VerbUpdate rewrites an object.
	VerbUpdate Verb = "update"
	// VerbDelete removes one object.
	VerbDelete Verb = "delete"
	// VerbFailure records the terminal result on an accepted placeholder.
	VerbFailure Verb = "failure"
)

// Request is one write the executor verifies and submits. Every field is part
// of the binding the control plane seals; the executor recomputes it before it
// trusts the request (KOSD-C-104).
type Request struct {
	// Verb is the operation.
	Verb Verb `json:"verb"`
	// SessionToken is the raw bearer token of the original session. The
	// executor hashes it and reads the session itself.
	SessionToken string `json:"sessionToken"`
	// Username and Role are the session facts the control plane judged. The
	// executor re-reads both and refuses a mismatch.
	Username string `json:"username"`
	Role     string `json:"role"`
	// Extension, InstallUID and Declaration name the install instance and the
	// declaration version the write is bound to.
	Extension   string `json:"extension"`
	InstallUID  string `json:"installUID"`
	Declaration string `json:"declaration"`
	// Group, Version, Kind, Resource and Namespaced name the exact class.
	Group      string `json:"group"`
	Version    string `json:"version"`
	Kind       string `json:"kind"`
	Resource   string `json:"resource"`
	Namespaced bool   `json:"namespaced"`
	// Namespace and Name name the target.
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	// Object is the desired object for a create or update.
	Object map[string]any `json:"object,omitempty"`
	// ResourceVersion is the version the write must apply to.
	ResourceVersion string `json:"resourceVersion,omitempty"`
	// Placeholder is the accepted placeholder object the failure result is
	// recorded on; it is empty for a normal write.
	Placeholder string `json:"placeholder,omitempty"`
	// Failure is the stable reason code a failure request records.
	Failure string `json:"failure,omitempty"`
	// Binding seals every field above (KOSD-C-104).
	Binding string `json:"binding"`
}

// Seal binds the request to its exact session, install instance, target,
// operation and content (KOSD-C-104).
func (r *Request) Seal() {
	r.Binding = r.Digest()
}

// Digest is the binding value of the request as it stands.
func (r Request) Digest() string {
	sealed := r
	sealed.Binding = ""
	encoded, err := json.Marshal(sealed)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// Client sends one write to the executor. It runs in the control plane and
// never holds the executor's cluster credentials (KOSD-C-103).
type Client struct {
	// URL is the executor's write endpoint.
	URL string
	// CallerToken authenticates this process to the executor. It is this
	// process's own service-account token, not the executor's.
	CallerToken string
	// CallerTokenFile, when set, is re-read for every request: a projected
	// service-account token rotates, and a cached one would stop working.
	CallerTokenFile string
	// Session reads the verified session facts of the original request from
	// its context: the account, its current role and the raw token. The
	// executor re-reads all three itself (KOSD-C-104).
	Session func(ctx context.Context) (username, role, token string, ok bool)
	// HTTP is the client; defaults to a bounded one.
	HTTP *http.Client
}

// Submit delivers one write. A failure before sending or a confirmed refusal
// reports no side effects; a lost or unreadable answer after the request was
// sent may follow a committed write, so it reports unknown side effects and
// callers must not compensate as if nothing happened (KOSD-C-104, NOTIFY-C-10).
func (c *Client) Submit(ctx context.Context, write controlplane.ExtensionWrite) (types.UID, *controlplane.Error) {
	if c == nil || c.URL == "" {
		return "", unavailable("扩展写入执行方不可用")
	}
	if c.Session == nil {
		return "", unavailable("控制面没有配置会话核实")
	}
	username, role, token, ok := c.Session(ctx)
	if !ok || username == "" || token == "" {
		return "", &controlplane.Error{
			Code:        controlplane.CodeUnauthenticated,
			Message:     "扩展写入缺少已核实的会话",
			Stage:       controlplane.StageAuthorize,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
	request := Request{
		Verb:            verbOf(write.Verb),
		SessionToken:    token,
		Username:        username,
		Role:            role,
		Extension:       write.Extension,
		InstallUID:      write.InstallUID,
		Declaration:     write.Declaration,
		Group:           write.Type.Group,
		Version:         write.Type.Version,
		Kind:            write.Type.Kind,
		Resource:        write.Type.Resource,
		Namespaced:      write.Type.Namespaced,
		Namespace:       write.Ref.Namespace,
		Name:            write.Ref.Name,
		Object:          write.Object,
		ResourceVersion: write.ResourceVersion,
		Placeholder:     write.Placeholder,
		Failure:         write.Failure,
	}
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		return "", internalFailure(err)
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+Path, bytes.NewReader(body))
	if err != nil {
		return "", internalFailure(err)
	}
	caller := c.CallerToken
	if c.CallerTokenFile != "" {
		rotated, readErr := os.ReadFile(c.CallerTokenFile)
		if readErr != nil {
			return "", unavailable("读取调用方凭据失败：" + readErr.Error())
		}
		caller = strings.TrimSpace(string(rotated))
		if caller == "" {
			return "", unavailable("调用方凭据为空")
		}
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+caller)
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	var wroteRequest atomic.Bool
	httpRequest = httpRequest.WithContext(httptrace.WithClientTrace(httpRequest.Context(), &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				wroteRequest.Store(true)
			}
		},
	}))
	response, err := client.Do(httpRequest)
	if err != nil {
		if wroteRequest.Load() {
			return "", unknownAnswer("扩展写入执行方的应答未能确认：" + err.Error())
		}
		return "", unavailable("扩展写入执行方不可达：" + err.Error())
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return "", unknownAnswer("扩展写入执行方没有给出结果")
	}
	var answer struct {
		UID   string `json:"uid"`
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &answer); err != nil {
			return "", unknownAnswer("扩展写入执行方给出了无法解析的结果")
		}
	}
	switch response.StatusCode {
	case http.StatusOK, http.StatusAccepted:
		return types.UID(answer.UID), nil
	case http.StatusUnauthorized:
		// The channel credential failed: the execution path cannot be used,
		// so the caller retries instead of reading this as a user refusal
		// (KOSD-C-104).
		return "", unavailable(firstNonEmpty(answer.Error.Message, "执行方未能核实调用方凭据"))
	case http.StatusForbidden:
		return "", &controlplane.Error{
			Code:        controlplane.CodePermissionDenied,
			Message:     firstNonEmpty(answer.Error.Message, "执行方拒绝了这次扩展写入"),
			Stage:       controlplane.StageAuthorize,
			SideEffects: controlplane.SideEffectsNone,
		}
	case http.StatusConflict:
		return "", &controlplane.Error{
			Code:               controlplane.CodeConflict,
			Message:            firstNonEmpty(answer.Error.Message, "扩展对象已被其他写入修改"),
			Stage:              controlplane.StageApply,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case http.StatusServiceUnavailable:
		if answer.Error.Code == codeUnavailable {
			return "", unavailable(firstNonEmpty(answer.Error.Message, "扩展写入执行方不可用"))
		}
		// A timeout or any other 503 without an explicit pre-submit refusal
		// may follow a committed write; never report it as no side effects.
		return "", unknownAnswer(firstNonEmpty(answer.Error.Message, "扩展写入执行方的写入结果未知"))
	default:
		return "", &controlplane.Error{
			Code:        controlplane.CodeWriteFailed,
			Message:     firstNonEmpty(answer.Error.Message, "扩展写入执行方未能完成写入"),
			Stage:       controlplane.StageApply,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
}

// verbOf maps the API's verb to the wire's.
func verbOf(verb controlplane.Verb) Verb {
	switch verb {
	case controlplane.VerbCreate:
		return VerbCreate
	case controlplane.VerbUpdate:
		return VerbUpdate
	case controlplane.VerbDelete:
		return VerbDelete
	case controlplane.VerbFailure:
		return VerbFailure
	}
	return Verb(verb)
}

// unavailable builds the retryable pre-acceptance failure (KOSD-C-104).
func unavailable(message string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeExtensionWriteUnavailable,
		Message:     message,
		Stage:       controlplane.StageApply,
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// unknownAnswer builds the retryable failure for a request whose response was
// lost after the executor may already have committed it (KOSD-C-104,
// NOTIFY-C-10).
func unknownAnswer(message string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeExtensionWriteUnavailable,
		Message:     message,
		Stage:       controlplane.StageApply,
		Retryable:   true,
		SideEffects: controlplane.SideEffectsUnknown,
	}
}

// internalFailure reports a failure on this side of the request.
func internalFailure(err error) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInternal,
		Message:     err.Error(),
		Stage:       controlplane.StageApply,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// firstNonEmpty returns the first non-empty text.
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// ErrMalformed marks a request the executor cannot decode.
var ErrMalformed = errors.New("writeexec: malformed request")

// sessionHash is the stored form of a session token (C-63).
func sessionHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// trimPath normalizes the request path.
func trimPath(path string) string {
	return strings.TrimSuffix(path, "/")
}
