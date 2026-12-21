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
	"fmt"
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
	// VerbSuccess records the confirmed success result on a placeholder
	// (KOSD-C-138).
	VerbSuccess Verb = "success"
	// VerbPlaceholderCreate creates one independent legacy removal placeholder.
	VerbPlaceholderCreate Verb = "placeholder-create"
	// VerbPlaceholderReclaim removes a successful placeholder by its own
	// UID/version precondition.
	VerbPlaceholderReclaim Verb = "placeholder-reclaim"
	// VerbDeleteOutcome returns the storage answer the executor recorded for
	// one already-dispatched legacy removal delete, without re-sending it
	// (KOSD-C-138).
	VerbDeleteOutcome Verb = "delete-outcome"
	// VerbWriteOutcome returns the recorded answer of one ordinary bound
	// extension write so a control plane restart can settle the admitted
	// write's drain lease without re-submitting it (KOSD-C-128).
	VerbWriteOutcome Verb = "write-outcome"
	// VerbWriteSeal atomically turns one still-registered dispatch into a
	// sealed record proving no storage call was made (KOSD-C-105, KOSD-C-128).
	VerbWriteSeal Verb = "write-seal"
	// VerbWriteRegister registers the first dispatch intent of one stage in
	// the shared ledger before it may be permitted or dispatched (KOSD-C-105,
	// KOSD-C-128).
	VerbWriteRegister Verb = "write-register"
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
	// Executor is the executor identity bound by the original admission.
	Executor string `json:"executor,omitempty"`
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
	// OperationBinding seals the stable operation independently of the raw
	// bearer token, so recovery after a process replacement matches the
	// original persisted plan (KOSD-C-105, KOSD-C-128).
	OperationBinding string `json:"operationBinding,omitempty"`
	// SessionHash is the stored digest of the original session, used by an
	// accepted legacy removal whose raw bearer token is not retained
	// (KOSD-C-136, KOSD-C-138).
	SessionHash string `json:"sessionHash,omitempty"`
	// AccountID is the immutable account identity bound to that session.
	AccountID string `json:"accountID,omitempty"`
	// UID is the storage-assigned UID precondition of a delete or reclaim.
	UID string `json:"uid,omitempty"`
	// PlaceholderUID and PlaceholderResourceVersion pin the terminal
	// annotation write to the exact placeholder object (KOSD-C-138).
	PlaceholderUID             string `json:"placeholderUID,omitempty"`
	PlaceholderResourceVersion string `json:"placeholderResourceVersion,omitempty"`
	// DispatchEvidence identifies one recorded legacy removal delete dispatch
	// so its storage answer can be recovered after a lost response
	// (KOSD-C-138).
	DispatchEvidence string `json:"dispatchEvidence,omitempty"`
	// WriteID identifies one ordinary bound extension write whose terminal
	// answer is retained for drain recovery (KOSD-C-128).
	WriteID string `json:"writeID,omitempty"`
	// Generation is the control plane's persisted permit generation of one
	// write stage. The executor claims or seals only a registered row whose
	// generation matches (KOSD-C-105, KOSD-C-128).
	Generation int64 `json:"generation,omitempty"`
	// OutcomeVerb names the original write verb an outcome query asks about.
	OutcomeVerb Verb `json:"outcomeVerb,omitempty"`
}

// Seal binds the request to its exact session, install instance, target,
// operation and content (KOSD-C-104).
func (r *Request) Seal() {
	r.OperationBinding = r.OperationDigest()
	r.Binding = r.Digest()
}

// OperationDigest omits the bearer token while keeping the original session
// digest, installation declaration, executor identity and exact request.
func (r Request) OperationDigest() string {
	stable := r
	if stable.OutcomeVerb != "" {
		stable.Verb = stable.OutcomeVerb
	}
	stable.OutcomeVerb = ""
	stable.Binding = ""
	stable.OperationBinding = ""
	stable.SessionToken = ""
	stable.Generation = 0
	encoded, err := json.Marshal(stable)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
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
	result, failure := c.SubmitResult(ctx, write)
	return result.UID, failure
}

// SubmitResult delivers one write and returns the confirmed storage UID and
// resource version.
func (c *Client) SubmitResult(ctx context.Context, write controlplane.ExtensionWrite) (controlplane.ExtensionWriteResult, *controlplane.Error) {
	if c == nil || c.URL == "" {
		return controlplane.ExtensionWriteResult{}, unavailable("扩展写入执行方不可用")
	}
	username, role, token, hash := write.Username, write.Role, "", write.SessionHash
	if c.Session != nil {
		if sessionUser, sessionRole, sessionToken, ok := c.Session(ctx); ok &&
			sessionUser != "" && sessionToken != "" {
			token = sessionToken
			if username == "" {
				username = sessionUser
			}
			if role == "" {
				role = sessionRole
			}
			if hash == "" {
				hash = sessionHash(sessionToken)
			}
		}
	}
	if hash == "" || username == "" || role == "" {
		// Recovery after a process replacement has no request token left; the
		// admitted binding keeps the original session digest and facts so the
		// executor still re-verifies the same session (KOSD-C-104, KOSD-C-128).
		if c.Session == nil {
			return controlplane.ExtensionWriteResult{}, unavailable("控制面没有配置会话核实")
		}
		return controlplane.ExtensionWriteResult{}, &controlplane.Error{
			Code:        controlplane.CodeUnauthenticated,
			Message:     "扩展写入缺少已核实的会话",
			Stage:       controlplane.StageAuthorize,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
	request := requestForWrite(write)
	request.SessionToken = token
	request.Username = username
	request.Role = role
	request.SessionHash = hash
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		return controlplane.ExtensionWriteResult{}, internalFailure(err)
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+Path, bytes.NewReader(body))
	if err != nil {
		return controlplane.ExtensionWriteResult{}, internalFailure(err)
	}
	caller := c.CallerToken
	if c.CallerTokenFile != "" {
		rotated, readErr := os.ReadFile(c.CallerTokenFile)
		if readErr != nil {
			return controlplane.ExtensionWriteResult{}, unavailable("读取调用方凭据失败：" + readErr.Error())
		}
		caller = strings.TrimSpace(string(rotated))
		if caller == "" {
			return controlplane.ExtensionWriteResult{}, unavailable("调用方凭据为空")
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
			return controlplane.ExtensionWriteResult{}, unknownAnswer("扩展写入执行方的应答未能确认：" + err.Error())
		}
		return controlplane.ExtensionWriteResult{}, unavailable("扩展写入执行方不可达：" + err.Error())
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return controlplane.ExtensionWriteResult{}, unknownAnswer("扩展写入执行方没有给出结果")
	}
	var answer struct {
		UID             string `json:"uid"`
		ResourceVersion string `json:"resourceVersion"`
		Error           struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &answer); err != nil {
			return controlplane.ExtensionWriteResult{}, unknownAnswer("扩展写入执行方给出了无法解析的结果")
		}
	}
	switch response.StatusCode {
	case http.StatusOK, http.StatusAccepted:
		return controlplane.ExtensionWriteResult{UID: types.UID(answer.UID), ResourceVersion: answer.ResourceVersion}, nil
	default:
		return controlplane.ExtensionWriteResult{}, executorAnswerFailure(response.StatusCode, answer.Error.Code, answer.Error.Message)
	}
}

// RegisterWrite records the immutable first dispatch intent of one stage in
// the executor's shared ledger before the control plane permits any call
// (KOSD-C-105, KOSD-C-128). Registering again only verifies the original
// record: a lost ledger is never recreated from a dispatch.
func (c *Client) RegisterWrite(ctx context.Context, write controlplane.ExtensionWrite, generation int64) (int64, error) {
	if c == nil || c.URL == "" || write.WriteID == "" {
		return 0, errors.New("writeexec: write registration is not configured")
	}
	if write.SessionHash == "" && c.Session != nil {
		if sessionUser, sessionRole, sessionToken, ok := c.Session(ctx); ok &&
			sessionUser != "" && sessionToken != "" {
			write.Username = firstNonEmpty(write.Username, sessionUser)
			write.Role = firstNonEmpty(write.Role, sessionRole)
			write.SessionHash = sessionHash(sessionToken)
		}
	}
	request := requestForWrite(write)
	request.Verb = VerbWriteRegister
	request.OutcomeVerb = verbOf(write.Verb)
	request.Generation = generation
	answer, err := c.sealAndSend(ctx, &request)
	if err != nil {
		return 0, err
	}
	if answer.status != http.StatusOK {
		return 0, &controlplane.Error{
			Code:        controlplane.CodeExtensionWriteUnavailable,
			Message:     firstNonEmpty(answer.message, "扩展写入执行方未能登记原计划"),
			Stage:       controlplane.StageApply,
			Retryable:   true,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
	if answer.generation == 0 {
		return 0, errors.New("writeexec: registration returned no ledger generation")
	}
	return answer.generation, nil
}

// requestForWrite builds the immutable dispatch request of one extension
// write. The persisted plan supplies every bound field so registration,
// dispatch and recovery compute the same operation binding.
func requestForWrite(write controlplane.ExtensionWrite) Request {
	return Request{
		Verb:                       verbOf(write.Verb),
		Extension:                  write.Extension,
		InstallUID:                 write.InstallUID,
		Declaration:                write.Declaration,
		Executor:                   write.Executor,
		Group:                      write.Type.Group,
		Version:                    write.Type.Version,
		Kind:                       write.Type.Kind,
		Resource:                   write.Type.Resource,
		Namespaced:                 write.Type.Namespaced,
		Namespace:                  write.Ref.Namespace,
		Name:                       write.Ref.Name,
		Object:                     write.Object,
		UID:                        write.UID,
		ResourceVersion:            write.ResourceVersion,
		Placeholder:                write.Placeholder,
		Failure:                    write.Failure,
		SessionHash:                write.SessionHash,
		AccountID:                  write.AccountID,
		Username:                   write.Username,
		Role:                       write.Role,
		WriteID:                    write.WriteID,
		Generation:                 write.Generation,
		PlaceholderUID:             write.PlaceholderUID,
		PlaceholderResourceVersion: write.PlaceholderResourceVersion,
	}
}

// sealAndSend posts one sealed executor request and decodes its answer.
func (c *Client) sealAndSend(ctx context.Context, request *Request) (executorAnswer, error) {
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		return executorAnswer{}, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+Path, bytes.NewReader(body))
	if err != nil {
		return executorAnswer{}, err
	}
	caller := c.CallerToken
	if c.CallerTokenFile != "" {
		rotated, readErr := os.ReadFile(c.CallerTokenFile)
		if readErr != nil {
			return executorAnswer{}, readErr
		}
		caller = strings.TrimSpace(string(rotated))
	}
	if caller == "" {
		return executorAnswer{}, errors.New("writeexec: caller credential is empty")
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+caller)
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	response, err := client.Do(httpRequest)
	if err != nil {
		return executorAnswer{}, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return executorAnswer{status: response.StatusCode}, err
	}
	var answer struct {
		UID        string `json:"uid"`
		Outcome    string `json:"outcome"`
		Found      bool   `json:"found"`
		Generation int64  `json:"generation"`
		Error      struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	decoded := false
	if len(payload) > 0 {
		if decodeErr := json.Unmarshal(payload, &answer); decodeErr == nil {
			decoded = true
		}
	}
	return executorAnswer{
		status: response.StatusCode, decoded: decoded, uid: answer.UID, outcome: answer.Outcome,
		found: answer.Found, generation: answer.Generation, code: answer.Error.Code, message: answer.Error.Message,
	}, nil
}

// SealWrite atomically seals one claimed dispatch that has not called storage,
// proving it will never produce a side effect (KOSD-C-105, KOSD-C-128).
func (c *Client) SealWrite(ctx context.Context, write controlplane.ExtensionWrite) (bool, error) {
	if c == nil || c.URL == "" || write.WriteID == "" {
		return false, errors.New("writeexec: write seal is not configured")
	}
	request := requestForWrite(write)
	request.Verb = VerbWriteSeal
	request.OutcomeVerb = verbOf(write.Verb)
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		return false, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+Path, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	caller := c.CallerToken
	if c.CallerTokenFile != "" {
		rotated, readErr := os.ReadFile(c.CallerTokenFile)
		if readErr != nil {
			return false, readErr
		}
		caller = strings.TrimSpace(string(rotated))
	}
	if caller == "" {
		return false, errors.New("writeexec: caller credential is empty")
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+caller)
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	response, err := client.Do(httpRequest)
	if err != nil {
		return false, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return false, errors.New("writeexec: write seal failed")
	}
	var answer struct {
		Sealed bool `json:"sealed"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&answer); err != nil {
		return false, err
	}
	return answer.Sealed, nil
}

// RecoverWrite asks the executor for the terminal answer it retained for one
// admitted ordinary write ID, without submitting the write again
// (KOSD-C-128). It reports found=false when no retained answer exists.
func (c *Client) RecoverWrite(ctx context.Context, write controlplane.ExtensionWrite) (types.UID, *controlplane.Error, bool) {
	result, failure, found, err := c.RecoverWriteResult(ctx, write)
	if err != nil {
		if errors.Is(err, ErrOutcomeBindingConflict) {
			return "", nil, false
		}
		return "", unknownAnswer("执行方的写入结果暂不可读：" + err.Error()), true
	}
	return result.UID, failure, found
}

// RecoverWriteResult distinguishes a retained answer, a genuinely absent key
// and an unreadable outcome store. An unreadable store returns err and never
// authorizes a resubmission.
func (c *Client) RecoverWriteResult(ctx context.Context, write controlplane.ExtensionWrite) (controlplane.ExtensionWriteResult, *controlplane.Error, bool, error) {
	state, err := c.RecoverWriteState(ctx, write)
	if err != nil {
		return controlplane.ExtensionWriteResult{}, nil, false, err
	}
	switch state.State {
	case controlplane.WriteRecoveryUnclaimed:
		return controlplane.ExtensionWriteResult{}, nil, false, nil
	case controlplane.WriteRecoverySealed:
		failure := state.Failure
		if failure == nil {
			failure = unavailable("执行方已封存该写入，未发出存储调用")
		}
		return controlplane.ExtensionWriteResult{}, failure, true, nil
	case controlplane.WriteRecoveryClaimed:
		return controlplane.ExtensionWriteResult{}, unknownAnswer("执行方的写入尚未确认"), true, nil
	case controlplane.WriteRecoveryConfirmed:
		return controlplane.ExtensionWriteResult{UID: state.UID, ResourceVersion: state.ResourceVersion}, state.Failure, true, nil
	default:
		return controlplane.ExtensionWriteResult{}, unknownAnswer("执行方的写入结果仍未知"), true, nil
	}
}

// RecoverWriteState returns the executor's explicit claim state for one
// admitted write ID: unclaimed, sealed, claimed (unknown), or confirmed. An
// error means the evidence could not be read and never permits resubmission
// (KOSD-C-105, KOSD-C-128).
func (c *Client) RecoverWriteState(ctx context.Context, write controlplane.ExtensionWrite) (controlplane.ExtensionWriteRecoveryState, error) {
	if c == nil || c.URL == "" || write.WriteID == "" {
		return controlplane.ExtensionWriteRecoveryState{}, errors.New("writeexec: write outcome query is not configured")
	}
	username, role, hash := write.Username, write.Role, write.SessionHash
	if hash == "" && c.Session != nil {
		if sessionUser, sessionRole, sessionToken, ok := c.Session(ctx); ok &&
			sessionUser != "" && sessionToken != "" {
			username, role, hash = sessionUser, sessionRole, sessionHash(sessionToken)
		}
	}
	if hash == "" {
		return controlplane.ExtensionWriteRecoveryState{}, errors.New("writeexec: outcome query has no verified session binding")
	}
	request := requestForWrite(write)
	request.Verb = VerbWriteOutcome
	request.OutcomeVerb = verbOf(write.Verb)
	request.SessionHash = hash
	request.Username = username
	request.Role = role
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		return controlplane.ExtensionWriteRecoveryState{}, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+Path, bytes.NewReader(body))
	if err != nil {
		return controlplane.ExtensionWriteRecoveryState{}, err
	}
	caller := c.CallerToken
	if c.CallerTokenFile != "" {
		rotated, readErr := os.ReadFile(c.CallerTokenFile)
		if readErr != nil {
			return controlplane.ExtensionWriteRecoveryState{}, readErr
		}
		caller = strings.TrimSpace(string(rotated))
	}
	if caller == "" {
		return controlplane.ExtensionWriteRecoveryState{}, errors.New("writeexec: caller credential is empty")
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+caller)
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	response, err := client.Do(httpRequest)
	if err != nil {
		return controlplane.ExtensionWriteRecoveryState{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if response.StatusCode == http.StatusConflict {
			return controlplane.ExtensionWriteRecoveryState{}, ErrOutcomeBindingConflict
		}
		return controlplane.ExtensionWriteRecoveryState{}, fmt.Errorf("writeexec: outcome query failed (%d): %s", response.StatusCode, strings.TrimSpace(string(detail)))
	}
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return controlplane.ExtensionWriteRecoveryState{}, err
	}
	var answer struct {
		Outcome         string `json:"outcome"`
		State           string `json:"state"`
		UID             string `json:"uid"`
		ResourceVersion string `json:"resourceVersion"`
		Found           bool   `json:"found"`
		RefusalStatus   int    `json:"refusalStatus"`
		RefusalCode     string `json:"refusalCode"`
		RefusalMessage  string `json:"refusalMessage"`
	}
	if err := json.Unmarshal(payload, &answer); err != nil {
		return controlplane.ExtensionWriteRecoveryState{}, err
	}
	if !answer.Found {
		if write.Generation != 0 {
			// A committed dispatch permit makes a missing ledger row an
			// anomaly, never a fresh unclaimed stage (KOSD-C-105, KOSD-C-128).
			return controlplane.ExtensionWriteRecoveryState{}, ErrOutcomeUnregistered
		}
		return controlplane.ExtensionWriteRecoveryState{State: controlplane.WriteRecoveryUnclaimed}, nil
	}
	if answer.State == OutcomeStateSealed {
		if answer.RefusalStatus == 0 || answer.RefusalCode == "" {
			// A sealed row without persisted refusal evidence cannot confirm a
			// failure; the dispatch stays pending (KOSD-C-105, KOSD-C-128).
			return controlplane.ExtensionWriteRecoveryState{}, ErrOutcomeSealedWithoutEvidence
		}
		return controlplane.ExtensionWriteRecoveryState{
			State:   controlplane.WriteRecoverySealed,
			Failure: executorAnswerFailure(answer.RefusalStatus, answer.RefusalCode, answer.RefusalMessage),
		}, nil
	}
	if answer.State == OutcomeStateRegistered {
		return controlplane.ExtensionWriteRecoveryState{State: controlplane.WriteRecoveryUnclaimed}, nil
	}
	if answer.State == OutcomeStateClaimed || answer.Outcome == OutcomePending || answer.Outcome == "" {
		return controlplane.ExtensionWriteRecoveryState{
			State:   controlplane.WriteRecoveryClaimed,
			Failure: unknownAnswer("执行方的写入尚未确认"),
		}, nil
	}
	switch answer.Outcome {
	case "succeeded", "deleted":
		return controlplane.ExtensionWriteRecoveryState{
			State:           controlplane.WriteRecoveryConfirmed,
			UID:             types.UID(answer.UID),
			ResourceVersion: answer.ResourceVersion,
		}, nil
	case "forbidden":
		return controlplane.ExtensionWriteRecoveryState{
			State: controlplane.WriteRecoveryConfirmed,
			Failure: &controlplane.Error{
				Code:        controlplane.CodePermissionDenied,
				Message:     "执行方确认该写入未被授权",
				Stage:       controlplane.StageApply,
				SideEffects: controlplane.SideEffectsNone,
			},
		}, nil
	case "target_changed":
		return controlplane.ExtensionWriteRecoveryState{
			State: controlplane.WriteRecoveryConfirmed,
			Failure: &controlplane.Error{
				Code:               controlplane.CodeConflict,
				Message:            "执行方确认目标已变化",
				Stage:              controlplane.StageApply,
				RequiresUserAction: true,
				SideEffects:        controlplane.SideEffectsNone,
			},
		}, nil
	case "unavailable":
		return controlplane.ExtensionWriteRecoveryState{
			State:   controlplane.WriteRecoveryConfirmed,
			Failure: unavailable("执行方确认该写入未提交"),
		}, nil
	default:
		return controlplane.ExtensionWriteRecoveryState{
			State:   controlplane.WriteRecoveryClaimed,
			Failure: unknownAnswer("执行方的写入结果仍未知"),
		}, nil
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

// executorAnswerFailure maps one executor HTTP refusal into the control
// plane's error class. The same mapping answers persisted seal evidence so a
// recovered refusal keeps its original code and message (KOSD-C-105,
// KOSD-C-128).
func executorAnswerFailure(status int, code, message string) *controlplane.Error {
	switch status {
	case http.StatusUnauthorized:
		// The channel credential failed: the execution path cannot be used,
		// so the caller retries instead of reading this as a user refusal
		// (KOSD-C-104).
		return unavailable(firstNonEmpty(message, "执行方未能核实调用方凭据"))
	case http.StatusForbidden:
		return &controlplane.Error{
			Code:        controlplane.CodePermissionDenied,
			Message:     firstNonEmpty(message, "执行方拒绝了这次扩展写入"),
			Stage:       controlplane.StageAuthorize,
			SideEffects: controlplane.SideEffectsNone,
		}
	case http.StatusConflict:
		if code == "binding_conflict" {
			return unknownAnswer(firstNonEmpty(message, "同一次写入标识绑定了不同计划"))
		}
		return &controlplane.Error{
			Code:               controlplane.CodeConflict,
			Message:            firstNonEmpty(message, "扩展对象已被其他写入修改"),
			Stage:              controlplane.StageApply,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case http.StatusServiceUnavailable:
		if code == codeUnavailable {
			return unavailable(firstNonEmpty(message, "扩展写入执行方不可用"))
		}
		// A timeout or any other 503 without an explicit pre-submit refusal
		// may follow a committed write; never report it as no side effects.
		return unknownAnswer(firstNonEmpty(message, "扩展写入执行方的写入结果未知"))
	default:
		return &controlplane.Error{
			Code:        controlplane.CodeWriteFailed,
			Message:     firstNonEmpty(message, "扩展写入执行方未能完成写入"),
			Stage:       controlplane.StageApply,
			SideEffects: controlplane.SideEffectsNone,
		}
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
