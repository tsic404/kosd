package controlplane

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// maximumTerminalInputBytes bounds one input batch, so a single request cannot
// grow the session's memory without bound.
const maximumTerminalInputBytes = 64 * 1024

// terminalInputHandoffHook is nil outside tests; it lets a test pause one
// batch after its first live check and before the handoff boundary.
var terminalInputHandoffHook func(sequence uint64)

// terminalInputHandoffCommitHook is nil outside tests; it runs inside the
// final handoff critical section after the last recheck and before the batch
// enters the executor's slot.
var terminalInputHandoffCommitHook func(session *terminalSession, sequence uint64)

// Create idempotency (KOSD-C-90).
const (
	// terminalIdempotencyHeader names the create idempotency key.
	terminalIdempotencyHeader = "Idempotency-Key"
	// terminalIdempotencyMaxKeyLength bounds one accepted key.
	terminalIdempotencyMaxKeyLength = 64
)

// One audit read page (KOSD-C-96).
const (
	terminalAuditPageSize = 50
	terminalAuditMaxPage  = 200
)

// terminalCreateRequest is one session creation (KOSD-C-90, KOSD-C-95). The
// caller submits the target's name and UID, because a same-name replacement
// must not inherit the session.
type terminalCreateRequest struct {
	// Extension is the terminal component the caller acts for.
	Extension string `json:"extension"`
	// TargetType is node or pod.
	TargetType string `json:"targetType"`
	// TargetID and TargetUID are the object's name and immutable identity.
	TargetID  string `json:"targetId"`
	TargetUID string `json:"targetUid"`
	// Namespace and Container scope a Pod; a node submits both empty.
	Namespace string `json:"namespace"`
	Container string `json:"container"`
}

// terminalCreateResponse carries the view and the one plaintext token
// delivery (KOSD-C-91).
type terminalCreateResponse struct {
	terminalView
	Token string `json:"token,omitempty"`
}

// terminalInputRequest is one input batch (KOSD-C-92).
type terminalInputRequest struct {
	// Sequence is the caller's per-session batch number.
	Sequence uint64 `json:"sequence"`
	// Data is the batch bytes, base64 encoded.
	Data string `json:"data"`
}

// terminalInputResponse is the executor's receipt for one batch.
type terminalInputResponse struct {
	Sequence  uint64 `json:"sequence"`
	Result    string `json:"result"`
	Duplicate bool   `json:"duplicate,omitempty"`
	Output    string `json:"output,omitempty"`
}

// terminalAuditResponse is one page of a session's audit events (KOSD-C-96).
type terminalAuditResponse struct {
	Items      []TerminalEvent `json:"items"`
	NextCursor string          `json:"nextCursor,omitempty"`
}

// terminalNodeTarget is one node inventory item (KOSD-C-95).
type terminalNodeTarget struct {
	TargetType          string    `json:"targetType"`
	TargetID            string    `json:"targetId"`
	TargetUID           string    `json:"targetUid"`
	Namespace           string    `json:"namespace"`
	Container           string    `json:"container"`
	ExecutionIdentities []string  `json:"executionIdentities"`
	ObservedAt          time.Time `json:"observedAt"`
	Stale               bool      `json:"stale"`
}

// terminalNodeList is the node inventory one extension reads (KOSD-C-95).
type terminalNodeList struct {
	Items []terminalNodeTarget `json:"items"`
}

// terminalConsoleOf resolves the console session of one gated request. A
// request without one answers terminal_unauthenticated (KOSD-C-91).
func (s *Server) terminalConsoleOf(r *http.Request) (TerminalSession, *Error) {
	if s.terminal == nil || s.terminal.config.Console == nil {
		return TerminalSession{}, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端会话缺少控制台登录")
	}
	session, ok := s.terminal.config.Console.Session(r.Context())
	if !ok || session.Username == "" {
		return TerminalSession{}, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端会话缺少控制台登录")
	}
	return session, nil
}

// terminalByToken resolves the session one terminal token names (KOSD-C-91).
// The token is the only credential this path accepts: no cookie and no console
// session is consulted.
func (s *Server) terminalByToken(r *http.Request) (*terminalSession, *Error) {
	if s.terminal == nil {
		return nil, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "缺少终端令牌")
	}
	token := bearerOf(r)
	if token == "" {
		return nil, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "缺少终端令牌")
	}
	session, ok := s.terminal.registry.byToken(terminalTokenDigest(token))
	if !ok {
		return nil, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端令牌无效或已失效")
	}
	return session, nil
}

// terminalSessionPath checks that a token is used on the session it names
// (KOSD-C-91): a token for another session is forbidden, not silently
// redirected.
func terminalSessionPath(r *http.Request, session *terminalSession) *Error {
	if id := r.PathValue("sessionId"); id != "" && id != session.id {
		return terminalFailure(CodeTerminalForbidden, StageAuthorize, "令牌与终端会话不符")
	}
	return nil
}

// terminalExtensionActive reports whether the component a session acts for is
// still active (KOSD-F-16). An uninstalled component's tokens die with it.
func (s *Server) terminalExtensionActive(session *terminalSession) bool {
	return s.terminal.config.Extensions != nil &&
		s.terminal.config.Extensions.IsActive(session.extension)
}

// closeTerminalSession ends one session and logs an audit failure, which the
// caller cannot repair at that point.
func (s *Server) closeTerminalSession(ctx context.Context, session *terminalSession, state, reason string) {
	if err := s.terminal.close(ctx, session, state, reason); err != nil {
		s.log.Error("terminal session close could not be audited", "session", session.id, "reason", reason, "error", err)
	}
}

// closeTerminalProcessExit ends a session whose executor reported a normal
// process exit, so the realtime stream still delivers its handed-over tail
// output before the terminal frame (KOSD-C-90).
func (s *Server) closeTerminalProcessExit(ctx context.Context, session *terminalSession) {
	if err := s.terminal.closeProcessExit(ctx, session); err != nil {
		s.log.Error("terminal process exit could not be audited", "session", session.id, "error", err)
	}
}

// terminalAuditReady checks the trail before a request changes execution state
// (KOSD-C-92): no new session, input batch or token is accepted untrailed.
func (s *Server) terminalAuditReady(ctx context.Context) *Error {
	if s.terminal.config.Audit == nil {
		return terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，已拒绝请求")
	}
	if err := s.terminal.config.Audit.Available(ctx); err != nil {
		s.log.Error("terminal audit unavailable", "error", err)
		return terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，已拒绝请求")
	}
	return nil
}

// handleTerminalCreate creates one terminal session (KOSD-C-90).
func (s *Server) handleTerminalCreate(w http.ResponseWriter, r *http.Request) {
	console, failure := s.terminalConsoleOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	var request terminalCreateRequest
	if failure := decodeBody(r, true, &request); failure != nil {
		writeError(w, failure)
		return
	}
	target, failure := terminalTargetOf(request)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if request.Extension == "" || !RecordableName(request.Extension) {
		writeError(w, invalidField("必须给出终端组件标识"))
		return
	}
	key, failure := terminalIdempotencyKeyOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	scope := terminalIdempotencyScope{
		account:     console.Username,
		consoleHash: console.ConsoleHash,
		origin:      terminalOriginOf(r),
		extension:   request.Extension,
		key:         key,
	}
	if key != "" {
		release := s.terminal.lockIdempotency(scope)
		defer release()
	}
	if s.terminal.config.Extensions == nil || !s.terminal.config.Extensions.IsActive(request.Extension) {
		writeError(w, &Error{
			Code:        CodeCapabilityMissing,
			Message:     "终端组件未激活，不能建立会话",
			Stage:       StageCapability,
			SideEffects: SideEffectsNone,
		})
		return
	}
	if key != "" {
		binding, bound, matched, failure := s.terminal.idempotencyMatch(r.Context(), scope, s.terminal.now())
		if failure != nil {
			s.rejectTerminal(r, console, request.Extension, target, failure)
			writeError(w, failure)
			return
		}
		if matched {
			if binding.target != target {
				conflictFailure := terminalFailure(CodeConflict, StageValidate, "Idempotency-Key 已绑定到另一目标")
				conflictFailure.RequiresUserAction = true
				s.rejectTerminal(r, console, request.Extension, target, conflictFailure)
				writeError(w, conflictFailure)
				return
			}
			if failure, settle := s.authorizeTerminalReplay(r.Context(), console, bound); failure != nil {
				if settle {
					s.failTerminalSession(r.Context(), bound, failure.Code)
				}
				s.rejectTerminal(r, console, request.Extension, target, failure)
				writeError(w, failure)
				return
			}
			s.expireTerminal(r.Context(), bound)
			writeJSON(w, http.StatusOK, terminalCreateResponse{terminalView: s.terminal.view(bound)})
			return
		}
	}
	resolved, failure := s.resolveTerminalTarget(r.Context(), target)
	if failure != nil {
		s.rejectTerminal(r, console, request.Extension, target, failure)
		writeError(w, failure)
		return
	}
	if resolved.absent {
		failure := terminalUnavailable()
		s.rejectTerminal(r, console, request.Extension, target, failure)
		writeError(w, failure)
		return
	}
	if failure := s.authorizeTerminalTarget(r.Context(), console, resolved); failure != nil {
		s.rejectTerminal(r, console, request.Extension, target, failure)
		writeError(w, failure)
		return
	}
	if failure := s.terminalExecutorReady(r.Context(), resolved); failure != nil {
		s.rejectTerminal(r, console, request.Extension, target, failure)
		writeError(w, failure)
		return
	}
	if failure := s.judgeTerminalBoundary(r.Context(), resolved); failure != nil {
		s.rejectTerminal(r, console, request.Extension, target, failure)
		writeError(w, failure)
		return
	}
	if failure := s.terminalAuditReady(r.Context()); failure != nil {
		s.failAllSessions(r.Context(), CodeTerminalAuditUnavailable)
		writeError(w, failure)
		return
	}
	idle, failure := s.terminal.idleMinutes(r.Context())
	if failure != nil {
		writeError(w, failure)
		return
	}
	token, digest, err := newTerminalToken()
	if err != nil {
		writeError(w, internal(StageConnect, "生成终端令牌失败"))
		return
	}
	now := s.now()
	session := &terminalSession{
		id:           newTerminalSessionID(),
		account:      console.Username,
		role:         console.Role,
		extension:    request.Extension,
		origin:       scope.origin,
		consoleHash:  console.ConsoleHash,
		target:       target,
		identity:     target.Identity(),
		state:        TerminalStateConnecting,
		idleMinutes:  idle,
		lastActive:   now,
		tokenHash:    digest,
		tokenExpires: now.Add(TerminalTokenLifetime),
		created:      now,
		receipts:     map[uint64]TerminalReceipt{},
		pending:      map[uint64]bool{},
		keyed:        key != "",
		done:         make(chan struct{}),
	}
	stored, failure := s.terminal.registry.insert(session)
	if failure != nil {
		if err := s.rejectTerminal(r, console, request.Extension, target, failure); err != nil && failure.Code == CodeConflict {
			s.failAllSessions(r.Context(), CodeTerminalAuditUnavailable)
			writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，会话未建立"))
			return
		}
		writeError(w, failure)
		return
	}
	if stored != session {
		// A repeated create answers the existing session without a second
		// token delivery (KOSD-C-94).
		writeJSON(w, http.StatusOK, terminalCreateResponse{terminalView: s.terminal.view(stored)})
		return
	}
	if err := s.terminal.append(r.Context(), s.terminal.event(session, TerminalEventEstablish, ResultAccepted)); err != nil {
		s.failAllSessions(r.Context(), CodeTerminalAuditUnavailable)
		writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，会话未建立"))
		return
	}
	if key != "" {
		s.terminal.registry.bindIdempotency(scope, target, session.id)
	}
	writeJSON(w, http.StatusCreated, terminalCreateResponse{terminalView: s.terminal.view(session), Token: token})
}

// handleTerminalStatus reads one session (KOSD-C-90).
func (s *Server) handleTerminalStatus(w http.ResponseWriter, r *http.Request) {
	console, failure := s.terminalConsoleOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	session, failure := s.terminalSessionFor(console, r.PathValue("sessionId"))
	if failure != nil {
		writeError(w, failure)
		return
	}
	s.expireTerminal(r.Context(), session)
	writeJSON(w, http.StatusOK, s.terminal.view(session))
}

// handleTerminalRenew issues a new token for one session after re-checking its
// scope and the current authorization (KOSD-C-91). It does not reset the idle
// bound (KOSD-C-94).
func (s *Server) handleTerminalRenew(w http.ResponseWriter, r *http.Request) {
	console, failure := s.terminalConsoleOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	session, failure := s.terminalSessionFor(console, r.PathValue("sessionId"))
	if failure != nil {
		writeError(w, failure)
		return
	}
	// A renewal delivers a plaintext token bound to the session's account, so
	// only that account may ask for one. An Owner may read another session's
	// status and audit, but a token issued to the Owner would misattribute
	// later input and revoke the account's own token (KOSD-C-91, KOSD-C-92).
	if session.account != console.Username {
		writeError(w, terminalFailure(CodeTerminalForbidden, StageAuthorize, "只有会话所属账号可以续期"))
		return
	}
	session.mu.Lock()
	live := terminalStateIsLive(session.state)
	session.mu.Unlock()
	if !live {
		writeError(w, terminalFailure(CodeTerminalTargetEnded, StageConnect, "会话已结束，不能续期"))
		return
	}
	if failure := s.verifyTerminalSession(r.Context(), console, session, true); failure != nil {
		writeError(w, failure)
		return
	}
	token, digest, err := newTerminalToken()
	if err != nil {
		writeError(w, internal(StageConnect, "生成终端令牌失败"))
		return
	}
	session.mu.Lock()
	session.tokenHash = digest
	session.tokenExpires = s.now().Add(TerminalTokenLifetime)
	session.mu.Unlock()
	if err := s.terminal.append(r.Context(), s.terminal.event(session, TerminalEventRenew, ResultAccepted)); err != nil {
		s.failAllSessions(r.Context(), CodeTerminalAuditUnavailable)
		writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，续期未生效"))
		return
	}
	writeJSON(w, http.StatusOK, terminalCreateResponse{terminalView: s.terminal.view(session), Token: token})
}

// handleTerminalAttach connects one session with a terminal token
// (KOSD-C-91). It is served ahead of the console gate: the token is the only
// accepted credential and the request never falls back to a cookie.
func (s *Server) handleTerminalAttach(w http.ResponseWriter, r *http.Request) {
	session, failure := s.terminalByToken(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if failure := terminalSessionPath(r, session); failure != nil {
		writeError(w, failure)
		return
	}
	session.mu.Lock()
	live := terminalStateIsLive(session.state)
	requestedLockedMode := session.mode
	session.mu.Unlock()
	// The binding always comes first: a mismatched request is refused 403
	// before any authorization check can settle the original stream or before
	// an unsupported Accept is negotiated (KOSD-C-90).
	mode, negotiationFailure := negotiateTerminalAttachMode(r)
	bindingRequired := requestedLockedMode == TerminalAttachModeStream || mode == TerminalAttachModeStream
	if failure := s.checkTerminalBinding(r, session, bindingRequired); failure != nil {
		writeError(w, failure)
		return
	}
	if live {
		if _, failure := s.verifyTerminalAccess(r.Context(), session, true); failure != nil {
			writeError(w, failure)
			return
		}
		session.mu.Lock()
		live = terminalStateIsLive(session.state)
		session.mu.Unlock()
	}
	if !live {
		writeError(w, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "会话已结束，令牌已失效"))
		return
	}
	if negotiationFailure != nil {
		writeJSON(w, http.StatusNotAcceptable, map[string]any{"error": negotiationFailure})
		return
	}
	session.attachMu.Lock()
	attachHeld := true
	defer func() {
		if attachHeld {
			session.attachMu.Unlock()
		}
	}()
	session.mu.Lock()
	if !terminalStateIsLive(session.state) {
		session.mu.Unlock()
		writeError(w, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "会话已结束，令牌已失效"))
		return
	}
	lockedMode := session.mode
	if lockedMode != "" {
		if failure := s.checkTerminalBinding(r, session, lockedMode == TerminalAttachModeStream); failure != nil {
			session.mu.Unlock()
			writeError(w, failure)
			return
		}
		session.mu.Unlock()
		if lockedMode == TerminalAttachModeJSON && mode == TerminalAttachModeJSON {
			// A repeated JSON attach returns the current view and does not
			// reset the idle bound (KOSD-C-90).
			writeJSON(w, http.StatusOK, s.terminal.view(session))
			return
		}
		writeError(w, terminalFailure(CodeConflict, StageConnect, "会话已锁定接入模式，不能切换或重复接入实时流"))
		return
	}
	if failure := s.checkTerminalBinding(r, session, mode == TerminalAttachModeStream); failure != nil {
		session.mu.Unlock()
		writeError(w, failure)
		return
	}
	if session.done == nil {
		session.done = make(chan struct{})
	}
	channel := session.channel
	session.mu.Unlock()
	var outputCh <-chan []byte
	if channel == nil {
		opened, failure := s.openTerminalChannel(r.Context(), session)
		if failure != nil {
			writeError(w, failure)
			return
		}
		session.mu.Lock()
		if !terminalStateIsLive(session.state) {
			session.mu.Unlock()
			_, _ = opened.Close(r.Context())
			writeError(w, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "会话已结束"))
			return
		}
		session.channel = opened
		channel = opened
		session.mu.Unlock()
	}
	if mode == TerminalAttachModeStream {
		if streamChannel, ok := channel.(TerminalOutputStream); ok {
			outputCh = streamChannel.Output()
		}
	}
	session.mu.Lock()
	if !terminalStateIsLive(session.state) {
		session.mu.Unlock()
		writeError(w, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "会话已结束，令牌已失效"))
		return
	}
	session.mode = mode
	if mode == TerminalAttachModeJSON {
		if batch, ok := channel.(terminalBatchOutput); ok {
			batch.UseBatchOutput()
		}
	}
	if session.state == TerminalStateConnecting {
		session.state = TerminalStateConnected
		// The idle bound starts at the successful attach (KOSD-C-94).
		session.lastActive = s.now()
	}
	if mode == TerminalAttachModeStream {
		session.streamOutput = make(chan []byte, 64)
	}
	done := session.done
	initialView := s.terminal.viewOf(session, session.state, session.reason, session.tokenExpires, session.idleMinutes)
	session.mu.Unlock()
	if mode == TerminalAttachModeJSON {
		attachHeld = false
		session.attachMu.Unlock()
		writeJSON(w, http.StatusOK, initialView)
		return
	}
	attachHeld = false
	session.attachMu.Unlock()
	s.serveTerminalStream(w, r, session, channel, outputCh, done, initialView)
}

// handleTerminalInput receives one input batch with a terminal token
// (KOSD-C-92). A duplicate sequence returns the original receipt without
// delivering the batch again.
func (s *Server) handleTerminalInput(w http.ResponseWriter, r *http.Request) {
	session, failure := s.terminalByToken(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if failure := terminalSessionPath(r, session); failure != nil {
		writeError(w, failure)
		return
	}
	session.mu.Lock()
	streamMode := session.mode == TerminalAttachModeStream
	session.mu.Unlock()
	if failure := s.checkTerminalBinding(r, session, streamMode); failure != nil {
		writeError(w, failure)
		return
	}
	if _, failure := s.verifyTerminalAccess(r.Context(), session, true); failure != nil {
		writeError(w, failure)
		return
	}
	sequence, data, failure := decodeTerminalInputBody(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	now := s.now()
	session.mu.Lock()
	// The mode is decided under this admission lock: an interleaved first
	// attach decides whether this batch is bound to a real-time stream
	// (KOSD-C-90).
	streamMode = session.mode == TerminalAttachModeStream
	if failure := s.checkTerminalBinding(r, session, streamMode); failure != nil {
		session.mu.Unlock()
		writeError(w, failure)
		return
	}
	if streamMode && sequence > terminalStreamMaxSequence {
		session.mu.Unlock()
		writeError(w, invalidField("流模式输入序号超过最大值"))
		return
	}
	if session.state == TerminalStateConnected &&
		now.Sub(session.lastActive) >= time.Duration(session.idleMinutes)*time.Minute {
		session.mu.Unlock()
		if err := s.terminal.close(r.Context(), session, TerminalStateClosed, TerminalReasonIdle); err != nil {
			s.log.Error("terminal idle close could not be audited", "session", session.id, "error", err)
		}
		writeError(w, terminalFailure(CodeConflict, StageConnect, "会话已因空闲结束，不再接受输入"))
		return
	}
	if session.state != TerminalStateConnected {
		session.mu.Unlock()
		writeError(w, terminalFailure(CodeConflict, StageConnect, "只有已连接的会话接受输入"))
		return
	}
	if receipt, duplicate := session.receipts[sequence]; duplicate {
		session.mu.Unlock()
		if failure := s.auditDuplicateInput(r, session, sequence, receipt); failure != nil {
			writeError(w, failure)
			return
		}
		writeJSON(w, http.StatusOK, terminalInputResponse{
			Sequence: sequence, Result: receipt.Result, Duplicate: true,
		})
		return
	}
	// A sequence whose delivery is still in flight is already claimed. The
	// second request must not wait for or repeat the Send, and its receipt is
	// unknown until the first delivery reports (KOSD-C-92).
	if session.pending[sequence] {
		session.mu.Unlock()
		if failure := s.auditDuplicateInput(r, session, sequence, TerminalReceipt{Result: TerminalReceiptUnknown}); failure != nil {
			writeError(w, failure)
			return
		}
		writeJSON(w, http.StatusOK, terminalInputResponse{
			Sequence: sequence, Result: TerminalReceiptUnknown, Duplicate: true,
		})
		return
	}
	// A stream sequence canceled before handoff leaves a vacant slot; a
	// resubmission reuses it so successors keep waiting behind it instead of
	// overtaking or the sequence being lost (KOSD-C-90).
	var (
		previousSend chan struct{}
		sendDone     chan struct{}
		reusedSlot   bool
	)
	if streamMode {
		if slot, vacant := session.vacantInputs[sequence]; vacant {
			delete(session.vacantInputs, sequence)
			previousSend = slot.previous
			sendDone = slot.done
			reusedSlot = true
		}
	}
	if !reusedSlot && streamMode && sequence != session.nextSequence+1 {
		session.mu.Unlock()
		writeError(w, invalidField("流模式输入序号必须从 1 起逐一递增"))
		return
	}
	channel := session.channel
	if channel == nil {
		session.mu.Unlock()
		s.failTerminalSession(r.Context(), session, CodeTerminalExecutorUnavailable)
		writeError(w, terminalFailure(CodeTerminalExecutorUnavailable, StageConnect, "执行服务不可用，会话已结束"))
		return
	}
	// Claim the sequence under the same lock that saw it absent, so a
	// concurrent duplicate cannot reach Send (KOSD-C-92).
	session.pending[sequence] = true
	if !reusedSlot {
		if streamMode {
			session.nextSequence = sequence
		}
		// Deliver claimed sequences to the executor in claim order: a later
		// sequence waits for the previous Send to return (KOSD-C-92).
		previousSend = session.sendTail
		sendDone = make(chan struct{})
		session.sendTail = sendDone
	}
	session.mu.Unlock()
	releaseAtReturn := true
	releaseSend := func() { close(sendDone) }
	defer func() {
		if releaseAtReturn {
			releaseSend()
		}
	}()
	// cleanup drops the claimed sequence after the request leaves without
	// handing a batch to the executor. The caller holds session.mu.
	cleanup := func(live, preserveSequence bool) {
		delete(session.pending, sequence)
		if !streamMode {
			releaseAtReturn = false
			if previousSend == nil {
				releaseSend()
			} else {
				go func() {
					<-previousSend
					releaseSend()
				}()
			}
			return
		}
		if live && preserveSequence {
			if session.nextSequence == sequence {
				// No successor waits on this batch, so the sequence was never
				// consumed: roll the counter back and let it be submitted again.
				session.nextSequence = sequence - 1
				session.sendTail = previousSend
				delete(session.vacantInputs, sequence)
				return
			}
			// Successors already queued behind this sequence. Keep their
			// chain blocked on the same done channel until the sequence is
			// resubmitted.
			if session.vacantInputs == nil {
				session.vacantInputs = make(map[uint64]*terminalInputSlot)
			}
			session.vacantInputs[sequence] = &terminalInputSlot{
				sequence: sequence,
				previous: previousSend,
				done:     sendDone,
			}
			releaseAtReturn = false
			return
		}
		// A settled session never keeps a vacant slot: release the successor
		// immediately so it reaches the final recheck and refuses with no side
		// effects.
		releaseAtReturn = false
		releaseSend()
	}
	canceled := false
	if previousSend != nil {
		select {
		case <-previousSend:
			if r.Context().Err() != nil {
				canceled = true
			}
		case <-r.Context().Done():
			canceled = true
		}
	}
	if !canceled && r.Context().Err() != nil {
		canceled = true
	}
	if canceled {
		session.mu.Lock()
		live := terminalStateIsLive(session.state) && !session.closing
		cleanup(live, live)
		session.mu.Unlock()
		message := "会话已结束，输入未送出"
		if live {
			message = "请求已取消，输入未送出"
		}
		writeError(w, terminalFailure(CodeConflict, StageConnect, message))
		return
	}
	// Every batch, including the first, commits its handoff under handoffMu,
	// which settlement also takes before sealing the channel (KOSD-C-90). The
	// final recheck, cancellation decision, and non-blocking slot submission
	// share that one short critical section. A batch that loses this boundary
	// yields with no side effects; a batch that wins it handed ownership to the
	// executor and waits for its single result outside both locks.
	if terminalInputHandoffHook != nil {
		terminalInputHandoffHook(sequence)
	}
	session.handoffMu.Lock()
	session.mu.Lock()
	live := terminalStateIsLive(session.state) && !session.closing && session.channel == channel
	canceled = r.Context().Err() != nil
	if !live || canceled {
		cleanup(live, live)
		session.mu.Unlock()
		session.handoffMu.Unlock()
		message := "会话已结束，输入未送出"
		if canceled && live {
			message = "请求已取消，输入未送出"
		}
		writeError(w, terminalFailure(CodeConflict, StageConnect, message))
		return
	}
	if terminalInputHandoffCommitHook != nil {
		terminalInputHandoffCommitHook(session, sequence)
	}
	if r.Context().Err() != nil {
		cleanup(live, live)
		session.mu.Unlock()
		session.handoffMu.Unlock()
		writeError(w, terminalFailure(CodeConflict, StageConnect, "请求已取消，输入未送出"))
		return
	}
	resultCh, handedOff := channel.Submit(r.Context(), sequence, data)
	if !handedOff {
		live = terminalStateIsLive(session.state) && !session.closing && session.channel == channel
		canceled = r.Context().Err() != nil
		cleanup(live, live && canceled)
	}
	session.mu.Unlock()
	session.handoffMu.Unlock()
	if !handedOff {
		if canceled && live {
			writeError(w, terminalFailure(CodeConflict, StageConnect, "请求已取消，输入未送出"))
			return
		}
		writeError(w, terminalFailure(CodeConflict, StageConnect, "会话已结束，输入未送出"))
		return
	}
	_, continuousOutput := channel.(TerminalOutputStream)
	result := <-resultCh
	receipt, err := result.Receipt, result.Err
	if err != nil {
		// Keep the sequence claimed with an unknown receipt: a duplicate must
		// not deliver it again (KOSD-C-92).
		session.mu.Lock()
		delete(session.pending, sequence)
		session.receipts[sequence] = TerminalReceipt{Result: TerminalReceiptUnknown}
		session.mu.Unlock()
		if failure := s.auditTerminalInput(r.Context(), session, sequence, TerminalReceiptUnknown); failure != nil {
			writeError(w, failure)
			return
		}
		failure := terminalInputDeliveryFailure(err)
		if errors.Is(err, ErrTerminalProcessExited) {
			s.closeTerminalProcessExit(r.Context(), session)
		} else if failure.Code != CodeConflict {
			s.failTerminalSession(r.Context(), session, failure.Code)
		}
		writeError(w, failure)
		return
	}
	if receipt.Result == "" {
		receipt.Result = TerminalReceiptAccepted
	}
	session.mu.Lock()
	delete(session.pending, sequence)
	stillLive := terminalStateIsLive(session.state)
	if stillLive {
		session.receipts[sequence] = receipt
	}
	if stillLive && receipt.Result == TerminalReceiptAccepted {
		session.lastActive = s.now()
	}
	session.mu.Unlock()
	if failure := s.auditTerminalInput(r.Context(), session, sequence, receipt.Result); failure != nil {
		writeError(w, failure)
		return
	}
	if !stillLive {
		session.mu.Lock()
		session.receipts[sequence] = receipt
		session.mu.Unlock()
		failure := terminalFailure(CodeConflict, StageConnect, "会话已结束，无法确认该批次是否生效")
		failure.SideEffects = SideEffectsUnknown
		failure.RequiresUserAction = true
		writeError(w, failure)
		return
	}
	if streamMode && !continuousOutput && len(receipt.Output) > 0 {
		s.publishTerminalOutput(session, receipt.Output)
	}
	response := terminalInputResponse{Sequence: sequence, Result: receipt.Result}
	if !streamMode && len(receipt.Output) > 0 {
		response.Output = base64.StdEncoding.EncodeToString(receipt.Output)
	}
	writeJSON(w, http.StatusOK, response)
}

// auditTerminalInput records one delivered batch with its sequence and
// receipt classification (KOSD-C-92). A trail that cannot append ends every
// live session and answers 503 instead of accepting the batch.
func (s *Server) auditTerminalInput(ctx context.Context, session *terminalSession, sequence uint64, result string) *Error {
	event := s.terminal.event(session, TerminalEventInput, result)
	event.Sequence = &sequence
	event.Receipt = result
	if err := s.terminal.append(ctx, event); err != nil {
		s.failAllSessions(ctx, CodeTerminalAuditUnavailable)
		return terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，会话已结束")
	}
	return nil
}

// terminalInputDeliveryFailure separates a provable executor or target
// failure from a batch whose delivery cannot be confirmed (KOSD-C-92). The
// unconfirmed case is a 409 conflict with unknown side effects and must never
// be resent automatically.
func terminalInputDeliveryFailure(err error) *Error {
	switch {
	case errors.Is(err, ErrTerminalChannelClosed), errors.Is(err, ErrTerminalProcessExited):
		failure := terminalFailure(CodeConflict, StageConnect, "会话已结束，无法确认该批次是否生效")
		failure.SideEffects = SideEffectsUnknown
		failure.RequiresUserAction = true
		return failure
	case errors.Is(err, ErrTerminalNodeUnreachable),
		errors.Is(err, ErrTerminalTargetEnded),
		errors.Is(err, ErrTerminalCredentialBoundary),
		errors.Is(err, ErrTerminalExecutorUnavailable):
		failure := terminalExecutorFailure(err)
		failure.SideEffects = SideEffectsUnknown
		failure.Applied = nil
		return failure
	default:
		failure := terminalFailure(CodeConflict, StageConnect, "输入已送出但未获确认，请勿重试该批次")
		failure.SideEffects = SideEffectsUnknown
		failure.RequiresUserAction = true
		return failure
	}
}

// auditDuplicateInput records a repeated sequence without delivering it again
// (KOSD-C-92). A trail that stops answering ends every session.
func (s *Server) auditDuplicateInput(r *http.Request, session *terminalSession, sequence uint64, receipt TerminalReceipt) *Error {
	event := s.terminal.event(session, TerminalEventInput, TerminalReceiptDuplicate)
	event.Sequence = &sequence
	event.Receipt = receipt.Result
	if err := s.terminal.append(r.Context(), event); err != nil {
		s.failAllSessions(r.Context(), CodeTerminalAuditUnavailable)
		return terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，重复输入未记录")
	}
	return nil
}

// handleTerminalEnd ends one session and releases its slot (KOSD-C-90,
// KOSD-C-94). A repeated end has no second effect.
func (s *Server) handleTerminalEnd(w http.ResponseWriter, r *http.Request) {
	console, failure := s.terminalConsoleOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	session, failure := s.terminalSessionFor(console, r.PathValue("sessionId"))
	if failure != nil {
		writeError(w, failure)
		return
	}
	session.mu.Lock()
	live := terminalStateIsLive(session.state)
	session.mu.Unlock()
	if live {
		if err := s.terminal.close(r.Context(), session, TerminalStateClosed, TerminalReasonEnded); err != nil {
			s.failAllSessions(r.Context(), CodeTerminalAuditUnavailable)
			writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageApply, "终端审计不可用，结束未能记录"))
			return
		}
	}
	writeJSON(w, http.StatusOK, s.terminal.view(session))
}

// handleTerminalAudit reads one session's audit events (KOSD-C-96). The
// operator reads its own session and the global Owner reads every session;
// any other caller learns nothing, including whether the session exists.
func (s *Server) handleTerminalAudit(w http.ResponseWriter, r *http.Request) {
	console, failure := s.terminalConsoleOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if s.terminal.config.Audit == nil {
		writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageRead, "终端审计不可用"))
		return
	}
	sessionID := r.PathValue("sessionId")
	first, _, err := s.terminal.config.Audit.Read(r.Context(), sessionID, 0, 1)
	if err != nil {
		writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageRead, "终端审计不可用"))
		return
	}
	if len(first) == 0 || (console.Username != first[0].Actor && console.Role != "Owner") {
		writeError(w, terminalFailure(CodeTerminalForbidden, StageAuthorize, "没有可读的会话审计"))
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("cursor"), 10, 64)
	limit := terminalAuditPageSize
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			writeError(w, invalidField("limit 必须是正整数"))
			return
		}
		limit = min(parsed, terminalAuditMaxPage)
	}
	events, next, err := s.terminal.config.Audit.Read(r.Context(), sessionID, after, limit)
	if err != nil {
		writeError(w, terminalFailure(CodeTerminalAuditUnavailable, StageRead, "终端审计不可用"))
		return
	}
	response := terminalAuditResponse{Items: events}
	if next > 0 {
		response.NextCursor = strconv.FormatInt(next, 10)
	}
	writeJSON(w, http.StatusOK, response)
}

// handleTerminalNodes lists the node targets one extension may offer
// (KOSD-C-95). Only the current global Owner reads it; a source failure is
// never answered with an empty list.
func (s *Server) handleTerminalNodes(w http.ResponseWriter, r *http.Request) {
	console, failure := s.terminalConsoleOf(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if console.Role != "Owner" {
		writeError(w, terminalFailure(CodeTerminalForbidden, StageAuthorize, "只有全局 Owner 可以读取节点目标清单"))
		return
	}
	extension := r.URL.Query().Get("extension")
	if extension == "" || !RecordableName(extension) {
		writeError(w, invalidField("必须给出终端组件标识"))
		return
	}
	if s.terminal.config.Extensions == nil || !s.terminal.config.Extensions.IsActive(extension) {
		writeError(w, &Error{
			Code:        CodeCapabilityMissing,
			Message:     "终端组件未激活，不能读取节点清单",
			Stage:       StageCapability,
			SideEffects: SideEffectsNone,
		})
		return
	}
	nodeType := ObjectType{Group: "", Version: "v1", Kind: "Node", Resource: "nodes"}
	observed, err := s.source.List(r.Context(), nodeType, "")
	if err != nil {
		s.log.Error("terminal node inventory read failed", "error", err)
		writeError(w, terminalFailure(CodeTerminalTargetSourceUnavailable, StageRead, "节点目标来源不可用"))
		return
	}
	now := s.now()
	items := make([]terminalNodeTarget, 0, len(observed))
	for _, node := range observed {
		items = append(items, terminalNodeTarget{
			TargetType:          TerminalTargetTypeNode,
			TargetID:            nestedText(node.Object, "metadata", "name"),
			TargetUID:           nestedText(node.Object, "metadata", "uid"),
			Namespace:           "",
			Container:           "",
			ExecutionIdentities: []string{TerminalNodeIdentity},
			ObservedAt:          node.ObservedAt.UTC(),
			Stale:               now.Sub(node.ObservedAt) > StaleThreshold,
		})
	}
	writeJSON(w, http.StatusOK, terminalNodeList{Items: items})
}

// failAllSessions ends every live session, which KOSD-C-92 requires once the
// audit trail stops answering.
func (s *Server) failAllSessions(ctx context.Context, reason string) {
	for _, session := range s.terminal.registry.snapshot() {
		session.mu.Lock()
		live := terminalStateIsLive(session.state)
		session.mu.Unlock()
		if !live {
			continue
		}
		if err := s.terminal.close(ctx, session, TerminalStateFailed, reason); err != nil {
			s.log.Error("terminal session could not be closed after an audit failure", "session", session.id, "error", err)
		}
	}
}

// rejectTerminal records a refused create, so a rejection is as visible as an
// accepted session (KOSD-C-92). A trail that cannot record the refusal is
// itself reported, never hidden.
func (s *Server) rejectTerminal(r *http.Request, console TerminalSession, extension string, target TerminalTarget, failure *Error) error {
	event := TerminalEvent{
		Actor:             console.Username,
		Extension:         extension,
		TargetType:        target.Type,
		TargetID:          target.ID,
		TargetUID:         target.UID,
		Namespace:         target.Namespace,
		Container:         target.Container,
		ExecutionIdentity: target.Identity(),
		Event:             TerminalEventReject,
		Result:            terminalRejectResult(failure),
	}
	if err := s.terminal.append(r.Context(), event); err != nil {
		s.log.Error("terminal rejection could not be audited", "code", failure.Code, "error", err)
		return err
	}
	return nil
}

// terminalRejectResult names why a create was refused without leaking the
// target: authorization and existence answer alike (KOSD-C-93).
func terminalRejectResult(failure *Error) string {
	switch failure.Code {
	case CodeTerminalCredentialBoundaryUnavailable, CodeTerminalExecutorUnavailable, CodeTerminalNodeUnreachable:
		return ResultFailed
	}
	return ResultRejected
}

// terminalSessionFor returns the session one console caller may act on. A
// session another account holds answers forbidden (KOSD-C-96).
func (s *Server) terminalSessionFor(console TerminalSession, id string) (*terminalSession, *Error) {
	session, ok := s.terminal.registry.get(id)
	if !ok {
		return nil, terminalFailure(CodeTerminalForbidden, StageAuthorize, "没有这个终端会话")
	}
	if console.Username != session.account && console.Role != "Owner" {
		return nil, terminalFailure(CodeTerminalForbidden, StageAuthorize, "没有这个终端会话")
	}
	return session, nil
}

// consoleForSession rebuilds the console session a token is bound to, so the
// binding survives the token-auth path without trusting a cookie.
func (s *Server) consoleForSession(ctx context.Context, session *terminalSession) (TerminalSession, *Error) {
	if session.consoleHash == "" {
		return TerminalSession{}, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "控制台会话已结束")
	}
	current, alive, failure := consoleRecheck(ctx, s.terminal.config.Console, session.consoleHash)
	if failure != nil {
		return TerminalSession{}, failure
	}
	if !alive || current.Username != session.account {
		return TerminalSession{}, terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "控制台会话已结束")
	}
	return current, nil
}

// checkTerminalBinding compares what a token-bound request repeats of its
// binding (KOSD-C-91). A mismatch is forbidden and never falls back to another
// identity. The binding travels in the query string, because the input body is
// the batch itself. A realtime stream requires all five target parameters,
// including empty node fields; the JSON mode keeps them optional.
func (s *Server) checkTerminalBinding(r *http.Request, session *terminalSession, requireTarget bool) *Error {
	query := r.URL.Query()
	check := func(name, expected string, required bool) *Error {
		provided, present := query[name]
		if !present {
			if required {
				return terminalFailure(CodeTerminalForbidden, StageAuthorize, "令牌缺少"+name+"绑定")
			}
			return nil
		}
		if len(provided) != 1 || (required && provided[0] != expected) || (!required && provided[0] != "" && provided[0] != expected) {
			return terminalFailure(CodeTerminalForbidden, StageAuthorize, "令牌与"+name+"不符")
		}
		return nil
	}
	if failure := check("account", session.account, false); failure != nil {
		return failure
	}
	if failure := check("targetType", session.target.Type, requireTarget); failure != nil {
		return failure
	}
	if failure := check("targetId", session.target.ID, requireTarget); failure != nil {
		return failure
	}
	if failure := check("targetUid", session.target.UID, requireTarget); failure != nil {
		return failure
	}
	if failure := check("namespace", session.target.Namespace, requireTarget); failure != nil {
		return failure
	}
	if failure := check("container", session.target.Container, requireTarget); failure != nil {
		return failure
	}
	if terminalOriginOf(r) != session.origin {
		return terminalFailure(CodeTerminalForbidden, StageAuthorize, "令牌与入口来源不符")
	}
	return nil
}

// verifyTerminalAccess checks the console session first, then the remaining
// termination conditions in KOSD-C-90 table order. A confirmed loss settles
// the session once; a store that cannot answer leaves it live.
func (s *Server) verifyTerminalAccess(ctx context.Context, session *terminalSession, requireAudit bool) (TerminalSession, *Error) {
	console, failure := s.consoleForSession(ctx, session)
	if failure != nil {
		if !terminalStreamVerificationTransient(failure) {
			s.closeTerminalSession(ctx, session, TerminalStateClosed, TerminalReasonUnauthenticated)
		}
		return TerminalSession{}, failure
	}
	if failure := s.verifyTerminalSession(ctx, console, session, requireAudit); failure != nil {
		return TerminalSession{}, failure
	}
	return console, nil
}

// verifyTerminalSession applies the termination table after the console and
// session account are already confirmed: revocation, inactive component,
// audit availability, target authorization, then token expiry. The first
// confirmed condition settles the session once and supplies the reason used
// by the response, final stream frame, GET view and end audit.
func (s *Server) verifyTerminalSession(ctx context.Context, console TerminalSession, session *terminalSession, requireAudit bool) *Error {
	if failure := terminalRevocationOf(console, session.target); failure != nil {
		s.failTerminalSession(ctx, session, failure.Code)
		return failure
	}
	if !s.terminalExtensionActive(session) {
		s.closeTerminalSession(ctx, session, TerminalStateClosed, s.terminal.componentReason(session.extension))
		return terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端组件未激活，令牌已失效")
	}
	if requireAudit {
		if failure := s.terminalAuditReady(ctx); failure != nil {
			s.failAllSessions(ctx, CodeTerminalAuditUnavailable)
			return failure
		}
	}
	if failure := s.reauthorizeTerminal(ctx, console, session); failure != nil {
		if !terminalStreamVerificationTransient(failure) {
			s.failTerminalSession(ctx, session, failure.Code)
		}
		return failure
	}
	session.mu.Lock()
	hash, expires := session.tokenHash, session.tokenExpires
	session.mu.Unlock()
	if hash == "" || !s.now().Before(expires) {
		s.closeTerminalSession(ctx, session, TerminalStateClosed, TerminalReasonTokenExpired)
		return terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端令牌已失效")
	}
	return nil
}

// checkTerminalToken checks the token's own validity and the console session it
// is bound to (KOSD-C-91), using the termination table's priority: login loss,
// then revocation, then component inactivity, then token expiry.
func (s *Server) checkTerminalToken(ctx context.Context, session *terminalSession) *Error {
	console, failure := s.consoleForSession(ctx, session)
	if failure != nil {
		if !terminalStreamVerificationTransient(failure) {
			s.closeTerminalSession(ctx, session, TerminalStateClosed, TerminalReasonUnauthenticated)
		}
		return failure
	}
	if failure := terminalRevocationOf(console, session.target); failure != nil {
		s.failTerminalSession(ctx, session, failure.Code)
		return failure
	}
	if !s.terminalExtensionActive(session) {
		s.closeTerminalSession(ctx, session, TerminalStateClosed, s.terminal.componentReason(session.extension))
		return terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端组件未激活，令牌已失效")
	}
	session.mu.Lock()
	hash, expires := session.tokenHash, session.tokenExpires
	session.mu.Unlock()
	if hash == "" || !s.now().Before(expires) {
		s.closeTerminalSession(ctx, session, TerminalStateClosed, TerminalReasonTokenExpired)
		return terminalFailure(CodeTerminalUnauthenticated, StageAuthorize, "终端令牌已失效")
	}
	return nil
}

// consoleRecheck checks the console session a terminal session is bound to. A
// nil failure with alive false is a confirmed end; a non-nil failure means the
// account store could not answer, so the console session is unknown and the
// caller must neither settle a terminal session nor forget its binding, and
// answers a retryable service_unavailable (KOSD-C-12, KOSD-C-86). A deployment
// without the console seam has no live console session.
func consoleRecheck(ctx context.Context, console TerminalConsole, hash string) (TerminalSession, bool, *Error) {
	if console == nil {
		return TerminalSession{}, false, nil
	}
	current, alive, err := console.Alive(ctx, hash)
	if err != nil {
		return TerminalSession{}, false, terminalConsoleUnknown()
	}
	return current, alive, nil
}

// terminalConsoleUnknown is the retryable refusal for a console session whose
// state the account store cannot answer for right now.
func terminalConsoleUnknown() *Error {
	failure := terminalFailure(CodeServiceUnavailable, StageAuthorize, "暂时无法确认控制台会话，请稍后重试")
	failure.Retryable = true
	return failure
}

// expireTerminal closes a session whose token or idle bound ran out without a
// renewal (KOSD-C-91, KOSD-C-94).
func (s *Server) expireTerminal(ctx context.Context, session *terminalSession) {
	now := s.now()
	session.mu.Lock()
	if !terminalStateIsLive(session.state) {
		session.mu.Unlock()
		return
	}
	expires := session.tokenExpires
	connected := session.state == TerminalStateConnected
	lastActive := session.lastActive
	idleMinutes := session.idleMinutes
	session.mu.Unlock()
	switch {
	case !expires.IsZero() && !now.Before(expires):
		s.failTerminalSessionBestEffort(session, TerminalStateClosed, TerminalReasonTokenExpired)
	case connected && now.Sub(lastActive) >= time.Duration(idleMinutes)*time.Minute:
		s.failTerminalSessionBestEffort(session, TerminalStateClosed, TerminalReasonIdle)
	}
}

// failTerminalSession ends a session after a failure and records it.
func (s *Server) failTerminalSession(ctx context.Context, session *terminalSession, reason string) {
	if err := s.terminal.close(ctx, session, TerminalStateFailed, reason); err != nil {
		s.log.Error("terminal failure could not be audited", "session", session.id, "error", err)
	}
}

// failTerminalSessionBestEffort is failTerminalSession for a path that carries
// no request to audit on.
func (s *Server) failTerminalSessionBestEffort(session *terminalSession, state, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.terminal.close(ctx, session, state, reason); err != nil {
		s.log.Error("terminal expiration could not be audited", "session", session.id, "error", err)
	}
}

// reauthorizeTerminal re-runs the target judgement before a renewal or a
// reattach (KOSD-C-91): a revoked permission ends the session instead of
// extending it.
func (s *Server) reauthorizeTerminal(ctx context.Context, console TerminalSession, session *terminalSession) *Error {
	if failure := terminalRevocationOf(console, session.target); failure != nil {
		return failure
	}
	resolved, failure := s.resolveTerminalTarget(ctx, session.target)
	if failure != nil {
		return failure
	}
	if resolved.absent {
		return terminalUnavailable()
	}
	if failure := s.authorizeTerminalTarget(ctx, console, resolved); failure != nil {
		return failure
	}
	return s.judgeTerminalBoundary(ctx, resolved)
}

// authorizeTerminalReplay re-judges the target behind an existing keyed
// session before its view is replayed (KOSD-C-90, KOSD-C-93). A confirmed
// target ending or revoked permission settles the session under its own
// reason; an unreadable target source refuses the replay without touching the
// session.
func (s *Server) authorizeTerminalReplay(ctx context.Context, console TerminalSession, session *terminalSession) (*Error, bool) {
	if failure := terminalRevocationOf(console, session.target); failure != nil {
		return failure, true
	}
	resolved, failure := s.resolveTerminalTarget(ctx, session.target)
	if failure != nil {
		return failure, false
	}
	if resolved.absent {
		return terminalFailure(CodeTerminalTargetEnded, StageConnect, "目标已终止，需重新选择"), true
	}
	if failure := s.authorizeTerminalTarget(ctx, console, resolved); failure != nil {
		return failure, true
	}
	if resolved.ended {
		return terminalFailure(CodeTerminalTargetEnded, StageConnect, "目标已终止，需重新选择"), true
	}
	return nil, false
}

// terminalRevocationOf settles a node target whose execution permission the
// console session no longer carries. The account's current role alone confirms
// the revocation, so it holds even when the node is also gone or replaced, and
// outranks the target-gone row of the termination table (KOSD-C-90).
func terminalRevocationOf(console TerminalSession, target TerminalTarget) *Error {
	if target.Type == TerminalTargetTypeNode && console.Role != "Owner" {
		return terminalUnavailable()
	}
	return nil
}

// openTerminalChannel opens the executor channel of one attach.
func (s *Server) openTerminalChannel(ctx context.Context, session *terminalSession) (TerminalChannel, *Error) {
	if s.terminal.config.Executor == nil {
		s.failTerminalSession(ctx, session, CodeTerminalExecutorUnavailable)
		return nil, terminalFailure(CodeTerminalExecutorUnavailable, StageConnect, "执行服务不可用，会话已结束")
	}
	channel, err := s.terminal.config.Executor.Open(ctx, session.target, session.identity)
	if err != nil {
		failure := terminalExecutorFailure(err)
		s.failTerminalSession(ctx, session, failure.Code)
		return nil, failure
	}
	return channel, nil
}

// terminalExecutorReady reports whether a create may start: an ended target is
// a conflict, an unreachable node or a missing executor is unavailable
// (KOSD-C-93). It does not open a channel; that happens at attach.
func (s *Server) terminalExecutorReady(ctx context.Context, resolved terminalResolvedTarget) *Error {
	if resolved.ended {
		return terminalFailure(CodeTerminalTargetEnded, StageConnect, "目标已终止，需重新选择")
	}
	// An unreachable node or an unavailable executor can recover while the
	// target and account stay unchanged, so repeating this create can succeed;
	// an attach or input failure ends the session and is not retryable
	// (KOSD-C-12, KOSD-C-93).
	if resolved.target.Type == TerminalTargetTypeNode && !resolved.nodeReady {
		failure := terminalFailure(CodeTerminalNodeUnreachable, StageConnect, "节点失联，暂不能建立会话")
		failure.Retryable = true
		return failure
	}
	if s.terminal.config.Executor == nil {
		failure := terminalFailure(CodeTerminalExecutorUnavailable, StageConnect, "执行服务不可用，暂不能建立会话")
		failure.Retryable = true
		return failure
	}
	if failure := s.terminal.config.Executor.Available(ctx); failure != nil {
		normalized := *failure
		normalized.Stage = StageConnect
		normalized.SideEffects = SideEffectsNone
		if normalized.Code == CodeTerminalExecutorUnavailable || normalized.Code == CodeTerminalNodeUnreachable {
			normalized.Retryable = true
		}
		return &normalized
	}
	return nil
}

// terminalExecutorFailure maps an executor error to KOSD-C-93's envelope.
func terminalExecutorFailure(err error) *Error {
	switch {
	case errors.Is(err, ErrTerminalNodeUnreachable):
		return terminalFailure(CodeTerminalNodeUnreachable, StageConnect, "节点失联，会话已结束")
	case errors.Is(err, ErrTerminalTargetEnded):
		return terminalFailure(CodeTerminalTargetEnded, StageConnect, "目标已终止，需重新选择")
	case errors.Is(err, ErrTerminalCredentialBoundary):
		return terminalFailure(CodeTerminalCredentialBoundaryUnavailable, StageConnect, "无法保证凭据隔离，已拒绝连接")
	default:
		return terminalFailure(CodeTerminalExecutorUnavailable, StageConnect, "执行服务不可用，会话已结束")
	}
}

// terminalTargetOf validates the submitted target fields (KOSD-C-95).
func terminalTargetOf(request terminalCreateRequest) (TerminalTarget, *Error) {
	target := TerminalTarget{
		Type:      strings.ToLower(strings.TrimSpace(request.TargetType)),
		ID:        strings.TrimSpace(request.TargetID),
		UID:       strings.TrimSpace(request.TargetUID),
		Namespace: strings.TrimSpace(request.Namespace),
		Container: strings.TrimSpace(request.Container),
	}
	switch target.Type {
	case TerminalTargetTypeNode:
		if target.Namespace != "" || target.Container != "" {
			return TerminalTarget{}, invalidField("节点目标的命名空间与容器必须是空字符串")
		}
	case TerminalTargetTypePod:
		if target.Namespace == "" || target.Container == "" {
			return TerminalTarget{}, invalidField("Pod 目标必须给出命名空间与容器")
		}
	default:
		return TerminalTarget{}, invalidField("目标类型只能是 node 或 pod")
	}
	if !RecordableName(target.ID) {
		return TerminalTarget{}, invalidField("目标名称不合法")
	}
	if target.UID == "" || len(target.UID) > 128 {
		return TerminalTarget{}, invalidField("必须给出目标对象的 metadata.uid")
	}
	return target, nil
}

// terminalOriginOf reads the entry origin a browser sends (KOSD-C-91).
func terminalOriginOf(r *http.Request) string {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if len(origin) > 512 {
		origin = origin[:512]
	}
	return origin
}

// terminalIdempotencyKeyOf reads the create idempotency key (KOSD-C-90). A
// missing header is a keyless request; several values or a value outside the
// accepted ASCII set are invalid_field.
func terminalIdempotencyKeyOf(r *http.Request) (string, *Error) {
	values := r.Header.Values(terminalIdempotencyHeader)
	if len(values) == 0 {
		return "", nil
	}
	if len(values) > 1 {
		return "", invalidField("Idempotency-Key 只能出现一个值")
	}
	key := values[0]
	if len(key) == 0 || len(key) > terminalIdempotencyMaxKeyLength {
		return "", invalidField("Idempotency-Key 必须是 1 至 64 位 ASCII 字母、数字、- 或 _")
	}
	for index := 0; index < len(key); index++ {
		character := key[index]
		switch {
		case character >= 'a' && character <= 'z',
			character >= 'A' && character <= 'Z',
			character >= '0' && character <= '9',
			character == '-', character == '_':
		default:
			return "", invalidField("Idempotency-Key 必须是 1 至 64 位 ASCII 字母、数字、- 或 _")
		}
	}
	return key, nil
}

// bearerOf reads one bearer token; no cookie is consulted (KOSD-C-91).
func bearerOf(r *http.Request) string {
	header := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(header[len(prefix):])
}
