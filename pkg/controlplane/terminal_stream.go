package controlplane

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	terminalStreamMediaType     = "application/x-ndjson"
	terminalJSONMediaType       = "application/json"
	terminalStreamTypeState     = "state"
	terminalStreamTypeOutput    = "output"
	terminalStreamTypeHeartbeat = "heartbeat"
	// terminalStreamMaxSequence is JavaScript's largest safe integer; stream
	// input sequences must stay within it (KOSD-C-90).
	terminalStreamMaxSequence = 9007199254740991
)

// terminalStreamFrame is one line of the terminal-v1 realtime stream
// (KOSD-C-90). Every frame carries its type and the session it belongs to.
type terminalStreamFrame struct {
	Type      string        `json:"type"`
	SessionID string        `json:"sessionId"`
	View      *terminalView `json:"view,omitempty"`
	Data      string        `json:"data,omitempty"`
	Error     *Error        `json:"error,omitempty"`
}

// terminalBatchOutput is implemented by execution channels that can switch
// their collector to legacy per-batch output once JSON attach locks the mode.
type terminalBatchOutput interface {
	UseBatchOutput()
}

// negotiateTerminalAttachMode resolves the attach mode from Accept
// (KOSD-C-90): an acceptable application/x-ndjson selects the realtime stream,
// otherwise an absent or JSON-compatible Accept selects the legacy JSON mode;
// anything else is refused with the 406 invalid_request envelope. Only valid
// top-level media ranges with a valid HTTP qvalue count; quoted parameter
// fragments cannot become independent entries.
func negotiateTerminalAttachMode(r *http.Request) (string, *Error) {
	values := r.Header.Values("Accept")
	if len(values) == 0 || trimTerminalOWS(strings.Join(values, ",")) == "" {
		return TerminalAttachModeJSON, nil
	}
	parts, quotedClosed := splitTerminalAccept(strings.Join(values, ","), ',')
	if !quotedClosed && len(parts) > 0 {
		parts = parts[:len(parts)-1]
	}
	streamAllowed := false
	jsonAllowed := false
	jsonSpecificity := -1
	considerJSON := func(specificity int, allowed bool) {
		if specificity > jsonSpecificity {
			jsonSpecificity = specificity
			jsonAllowed = allowed
		} else if specificity == jsonSpecificity && allowed {
			jsonAllowed = true
		}
	}
	for _, part := range parts {
		if trimTerminalOWS(part) == "" {
			continue
		}
		media, quality, ok := parseTerminalAcceptRange(part)
		if !ok {
			continue
		}
		switch media {
		case terminalStreamMediaType:
			if quality > 0 {
				streamAllowed = true
			}
		case terminalJSONMediaType:
			considerJSON(2, quality > 0)
		case "application/*":
			considerJSON(1, quality > 0)
		case "*/*":
			considerJSON(0, quality > 0)
		}
	}
	if streamAllowed {
		return TerminalAttachModeStream, nil
	}
	if jsonAllowed {
		return TerminalAttachModeJSON, nil
	}
	failure := terminalFailure(CodeInvalidRequest, StageValidate, "Accept 必须接受 application/x-ndjson 或 application/json")
	failure.RequiresUserAction = true
	return "", failure
}

func splitTerminalAccept(raw string, separator byte) ([]string, bool) {
	parts := make([]string, 0, 4)
	start := 0
	quoted := false
	for index := 0; index < len(raw); index++ {
		switch raw[index] {
		case '\\':
			if quoted {
				if index+1 >= len(raw) {
					parts = append(parts, raw[start:])
					return parts, false
				}
				index++
			}
		case '"':
			quoted = !quoted
		default:
			if raw[index] == separator && !quoted {
				parts = append(parts, raw[start:index])
				start = index + 1
			}
		}
	}
	parts = append(parts, raw[start:])
	return parts, !quoted
}

// trimTerminalOWS strips HTTP optional whitespace, which RFC 9110 §5.6.3
// defines as SP and HTAB only. Other Unicode spaces stay in place so they fail
// the token checks instead of being silently accepted.
func trimTerminalOWS(value string) string {
	return strings.Trim(value, " \t")
}

func parseTerminalAcceptRange(raw string) (string, float64, bool) {
	pieces, ok := splitTerminalAccept(raw, ';')
	if !ok || len(pieces) == 0 {
		return "", 0, false
	}
	media := strings.ToLower(trimTerminalOWS(pieces[0]))
	if !validTerminalAcceptMedia(media) {
		return "", 0, false
	}
	quality := 1.0
	seenQuality := false
	for _, rawParameter := range pieces[1:] {
		parameter := trimTerminalOWS(rawParameter)
		if parameter == "" {
			return "", 0, false
		}
		key, value, found := strings.Cut(parameter, "=")
		if !found {
			return "", 0, false
		}
		// RFC 9110 §12.4.2: weight is OWS ";" OWS "q=" qvalue, with no
		// whitespace around the equal sign; media parameters share that
		// exact "token=value" shape.
		if key != trimTerminalOWS(key) || value != trimTerminalOWS(value) {
			return "", 0, false
		}
		key = strings.ToLower(key)
		if !validTerminalAcceptToken(key) || !validTerminalAcceptParameter(value) {
			return "", 0, false
		}
		if key != "q" {
			continue
		}
		if seenQuality {
			return "", 0, false
		}
		seenQuality = true
		parsed, valid := parseTerminalQValue(value)
		if !valid {
			return "", 0, false
		}
		quality = parsed
	}
	return media, quality, true
}

func validTerminalAcceptMedia(media string) bool {
	mediaType, subtype, found := strings.Cut(media, "/")
	if !found || strings.Contains(subtype, "/") {
		return false
	}
	if mediaType == "*" {
		return subtype == "*"
	}
	if !validTerminalAcceptToken(mediaType) {
		return false
	}
	return subtype == "*" || validTerminalAcceptToken(subtype)
}

func validTerminalAcceptToken(value string) bool {
	if value == "" {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' {
			continue
		}
		switch character {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		}
		return false
	}
	return true
}

func validTerminalAcceptParameter(value string) bool {
	if value == "" {
		return false
	}
	if value[0] != '"' {
		return validTerminalAcceptToken(value)
	}
	if len(value) < 2 || value[len(value)-1] != '"' {
		return false
	}
	escaped := false
	for index := 1; index < len(value)-1; index++ {
		character := value[index]
		if escaped {
			escaped = false
			continue
		}
		if character == '\\' {
			escaped = true
			continue
		}
		if character == '"' {
			return false
		}
	}
	return !escaped
}

func parseTerminalQValue(value string) (float64, bool) {
	if len(value) == 0 {
		return 0, false
	}
	switch value[0] {
	case '0':
		if len(value) == 1 {
			return 0, true
		}
		if value[1] != '.' || len(value) > 5 {
			return 0, false
		}
		for index := 2; index < len(value); index++ {
			if value[index] < '0' || value[index] > '9' {
				return 0, false
			}
		}
		if len(value) == 2 {
			return 0, true
		}
		parsed, err := strconv.ParseFloat(value, 64)
		return parsed, err == nil
	case '1':
		if len(value) == 1 {
			return 1, true
		}
		if value[1] != '.' || len(value) > 5 {
			return 0, false
		}
		for index := 2; index < len(value); index++ {
			if value[index] != '0' {
				return 0, false
			}
		}
		return 1, true
	default:
		return 0, false
	}
}

// serveTerminalStream runs one terminal-v1 response after the attach has
// locked the stream mode and made the session connected (KOSD-C-90). The
// initial view is captured with that attach decision, so the first frame is
// always the connected state even if the session ends before it is written.
func (s *Server) serveTerminalStream(w http.ResponseWriter, r *http.Request, session *terminalSession, channel TerminalChannel, outputCh <-chan []byte, done <-chan struct{}, initialView terminalView) {
	w.Header().Set("Content-Type", terminalStreamMediaType)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	lastFrameAt := time.Now()
	writeFrame := func(frame terminalStreamFrame) error {
		payload, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		payload = append(payload, '\n')
		_ = controller.SetWriteDeadline(lastFrameAt.Add(s.terminalStreamWriteTimeout()))
		if _, err := w.Write(payload); err != nil {
			return err
		}
		if err := controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		lastFrameAt = time.Now()
		return nil
	}

	view := initialView
	if err := writeFrame(terminalStreamFrame{Type: terminalStreamTypeState, SessionID: session.id, View: &view}); err != nil {
		s.closeTerminalStream(session)
		return
	}

	heartbeat := s.terminalStreamHeartbeat()
	timer := time.NewTimer(heartbeat)
	defer timer.Stop()
	resetHeartbeat := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(heartbeat)
	}

	var endCh <-chan struct{}
	var endError func() error
	if endStream, ok := channel.(TerminalEndStream); ok {
		endCh = endStream.Ended()
		endError = endStream.EndError
	}
	session.mu.Lock()
	fallbackOutput := session.streamOutput
	session.mu.Unlock()
	writeFailed := false
	writeOutput := func(chunk []byte) bool {
		for _, part := range terminalStreamParts(chunk) {
			frame := terminalStreamFrame{
				Type:      terminalStreamTypeOutput,
				SessionID: session.id,
				Data:      base64.StdEncoding.EncodeToString(part),
			}
			if err := writeFrame(frame); err != nil {
				s.closeTerminalStream(session)
				writeFailed = true
				return false
			}
			resetHeartbeat()
		}
		return true
	}
	// drainOutput delivers queued output that the executor handed over before
	// a normal process exit, in order. It shares the ordinary pre-send
	// eligibility checks; an approved active end or a failed check never
	// appends tail output (KOSD-C-90).
	drainOutput := func() bool {
		for {
			var chunk []byte
			var ok bool
			select {
			case chunk, ok = <-outputCh:
				if !ok {
					outputCh = nil
					continue
				}
			case chunk, ok = <-fallbackOutput:
				if !ok {
					fallbackOutput = nil
					continue
				}
			default:
				return true
			}
			if r.Context().Err() != nil {
				s.closeTerminalStream(session)
				return false
			}
			write, stop := s.admitTerminalOutputChunk(r.Context(), session)
			if stop {
				return false
			}
			if !write {
				continue
			}
			if !writeOutput(chunk) {
				return false
			}
		}
	}
	// waitSettled waits until the settling close finished its end audit and
	// closed the session's done signal, so the terminal frame follows the
	// trail in every notification order (KOSD-C-90).
	waitSettled := func() bool {
		select {
		case <-done:
			return true
		case <-r.Context().Done():
			s.closeTerminalStream(session)
			return false
		}
	}
	// finishDone writes the terminal frame once the session is settled. A
	// normal process exit may be settled before the executor's end event is
	// observed, so wait for that event and drain the output handed over before
	// it, in order, before the single terminal frame (KOSD-C-90).
	finishDone := func() {
		if s.terminalStreamEndedNormally(session) {
			if endCh != nil {
				select {
				case <-endCh:
					endCh = nil
					var endErr error
					if endError != nil {
						endErr = endError()
					}
					// The session already settled as a normal exit; its
					// state is final and must not be rewritten by an
					// unexpected error.
					if endErr != nil {
						if !waitSettled() {
							return
						}
						s.writeTerminalStreamFinalFrame(w, session, writeFrame)
						return
					}
				case <-r.Context().Done():
					s.closeTerminalStream(session)
					return
				}
			}
			if !drainOutput() {
				if !writeFailed {
					if !waitSettled() {
						return
					}
					s.writeTerminalStreamFinalFrame(w, session, writeFrame)
				}
				return
			}
		}
		if !waitSettled() {
			return
		}
		s.writeTerminalStreamFinalFrame(w, session, writeFrame)
	}

	for {
		// A confirmed termination sends only the terminal frame; output and
		// heartbeats never overtake it.
		select {
		case <-done:
			finishDone()
			return
		default:
		}
		select {
		case <-done:
			finishDone()
			return
		case <-endCh:
			endCh = nil
			var endErr error
			if endError != nil {
				endErr = endError()
			}
			// Only an executor-reported normal exit drains the output it
			// handed over before its end; a failure settles without tail
			// output (KOSD-C-90).
			if endErr == nil {
				if !drainOutput() {
					if !writeFailed {
						s.writeTerminalStreamFinalFrame(w, session, writeFrame)
					}
					return
				}
				s.closeTerminalStreamForEnd(session, nil)
			} else {
				s.closeTerminalStreamForEnd(session, endErr)
			}
			if !waitSettled() {
				return
			}
			s.writeTerminalStreamFinalFrame(w, session, writeFrame)
			return
		case <-r.Context().Done():
			s.closeTerminalStream(session)
			return
		case chunk, ok := <-outputCh:
			if !ok {
				outputCh = nil
				continue
			}
			write, stop := s.admitTerminalOutputChunk(r.Context(), session)
			if stop {
				if !writeFailed {
					s.writeTerminalStreamFinalFrame(w, session, writeFrame)
				}
				return
			}
			if !write {
				continue
			}
			if !writeOutput(chunk) {
				return
			}
		case chunk, ok := <-fallbackOutput:
			if !ok {
				fallbackOutput = nil
				continue
			}
			write, stop := s.admitTerminalOutputChunk(r.Context(), session)
			if stop {
				if !writeFailed {
					s.writeTerminalStreamFinalFrame(w, session, writeFrame)
				}
				return
			}
			if !write {
				continue
			}
			if !writeOutput(chunk) {
				return
			}
		case <-timer.C:
			if s.terminalStreamConnected(session) {
				if !s.revalidateTerminalStream(r.Context(), session) {
					// A normal process exit can settle and clear the token
					// hash while this query is in flight; share the same
					// drain path so its delivered tail still precedes
					// the single terminal frame (KOSD-C-90).
					finishDone()
					return
				}
				if !s.terminalStreamConnected(session) {
					continue
				}
				frame := terminalStreamFrame{Type: terminalStreamTypeHeartbeat, SessionID: session.id}
				if err := writeFrame(frame); err != nil {
					s.closeTerminalStream(session)
					return
				}
			}
			timer.Reset(heartbeat)
		}
	}
}

// revalidateTerminalStream confirms the account, token, component, target and
// authorization before the stream delivers output or a heartbeat (KOSD-C-90).
// A confirmed loss settles the session with the table's reason; a check that
// cannot answer closes the stream rather than continuing to deliver.
func (s *Server) revalidateTerminalStream(ctx context.Context, session *terminalSession) bool {
	session.mu.Lock()
	live := terminalStateIsLive(session.state)
	session.mu.Unlock()
	if !live {
		return false
	}
	if !s.checkTerminalStreamAccess(ctx, session) {
		return false
	}
	session.mu.Lock()
	hash, expires := session.tokenHash, session.tokenExpires
	session.mu.Unlock()
	if hash == "" || !s.now().Before(expires) {
		s.closeTerminalSession(ctx, session, TerminalStateClosed, TerminalReasonTokenExpired)
		return false
	}
	return true
}

// revalidateTerminalStreamTail runs the same pre-send eligibility checks for
// tail output after the executor reported a normal process exit. That
// settlement is final, so a lost account, target, permission or validity stops
// tail output without rewriting the state (KOSD-C-90).
func (s *Server) revalidateTerminalStreamTail(ctx context.Context, session *terminalSession) bool {
	if !s.terminalStreamEndedNormally(session) {
		return false
	}
	if !s.checkTerminalStreamAccess(ctx, session) {
		return false
	}
	session.mu.Lock()
	expires := session.tokenExpires
	session.mu.Unlock()
	return !expires.IsZero() && s.now().Before(expires)
}

// checkTerminalStreamAccess confirms the account, component, audit trail,
// target and authorization that stream output and its tail drain share.
func (s *Server) checkTerminalStreamAccess(ctx context.Context, session *terminalSession) bool {
	console, failure := s.consoleForSession(ctx, session)
	if failure != nil {
		if terminalStreamVerificationTransient(failure) {
			s.closeTerminalStream(session)
		} else {
			s.closeTerminalSession(ctx, session, TerminalStateClosed, TerminalReasonUnauthenticated)
		}
		return false
	}
	if failure := terminalRevocationOf(console, session.target); failure != nil {
		s.failTerminalSession(ctx, session, failure.Code)
		return false
	}
	if !s.terminalExtensionActive(session) {
		s.closeTerminalSession(ctx, session, TerminalStateClosed, s.terminal.componentReason(session.extension))
		return false
	}
	// A read-only stream has no new request to carry an audit check, so output
	// and heartbeat revalidation must confirm the trail itself. A confirmed
	// outage settles every live session and stops all further frames.
	if failure := s.terminalAuditReady(ctx); failure != nil {
		s.failAllSessions(ctx, CodeTerminalAuditUnavailable)
		return false
	}
	resolved, failure := s.resolveTerminalTarget(ctx, session.target)
	if failure != nil {
		s.closeTerminalStream(session)
		return false
	}
	if resolved.absent || resolved.ended {
		s.failTerminalSession(ctx, session, CodeTerminalTargetEnded)
		return false
	}
	if failure := s.authorizeTerminalTarget(ctx, console, resolved); failure != nil {
		s.failTerminalSession(ctx, session, failure.Code)
		return false
	}
	if failure := s.judgeTerminalBoundary(ctx, resolved); failure != nil {
		s.failTerminalSession(ctx, session, failure.Code)
		return false
	}
	return true
}

// admitTerminalOutputChunk applies the stream's pre-send eligibility checks to
// one executor chunk. It reports write when the chunk may be written now and
// stop when the stream must end with the terminal frame; a chunk for a session
// settled by an approved active end or a failure is dropped without tail
// output (KOSD-C-90).
func (s *Server) admitTerminalOutputChunk(ctx context.Context, session *terminalSession) (write bool, stop bool) {
	if s.terminalStreamConnected(session) {
		if s.revalidateTerminalStream(ctx, session) {
			if s.terminalStreamConnected(session) {
				return true, false
			}
		} else if !s.terminalStreamEndedNormally(session) {
			return false, true
		}
	}
	if !s.terminalStreamEndedNormally(session) {
		return false, false
	}
	if !s.revalidateTerminalStreamTail(ctx, session) {
		return false, true
	}
	return true, false
}

// terminalStreamVerificationTransient reports a revalidation that could not
// answer right now, as opposed to a confirmed loss of access.
func terminalStreamVerificationTransient(failure *Error) bool {
	if failure == nil {
		return false
	}
	switch failure.Code {
	case CodeServiceUnavailable, CodeTerminalTargetSourceUnavailable:
		return true
	}
	return failure.Retryable
}

// writeTerminalStreamFinalFrame sends the one terminal state frame and ends
// the response (KOSD-C-90). A failed stream carries the matching error object.
func (s *Server) writeTerminalStreamFinalFrame(w http.ResponseWriter, session *terminalSession, writeFrame func(terminalStreamFrame) error) {
	view := s.terminal.view(session)
	frame := terminalStreamFrame{Type: terminalStreamTypeState, SessionID: session.id, View: &view}
	if view.State == TerminalStateFailed {
		frame.Error = terminalStreamEndFailure(view.Reason)
	}
	_ = writeFrame(frame)
}

// terminalStreamEndFailure is the KOSD-C-12 error attached to a failed terminal
// state frame; its code is the stable reason and it is never retryable.
func terminalStreamEndFailure(reason string) *Error {
	stage := StageConnect
	message := "终端会话已失败"
	switch reason {
	case CodeTerminalTargetUnavailable:
		stage = StageAuthorize
		message = "目标不存在或当前身份不可访问"
	case CodeTerminalAuditUnavailable:
		stage = StageApply
		message = "终端审计不可用，会话已结束"
	case CodeTerminalTargetEnded:
		message = "目标已终止，需重新选择"
	case CodeTerminalNodeUnreachable:
		message = "节点失联，会话已结束"
	case CodeTerminalExecutorUnavailable:
		message = "执行服务不可用，会话已结束"
	case CodeTerminalCredentialBoundaryUnavailable:
		message = "无法保证凭据隔离，已拒绝连接"
	}
	failure := terminalFailure(reason, stage, message)
	failure.Retryable = false
	return failure
}

// terminalStreamParts splits one chunk so every output frame carries 1 to
// 65536 decoded bytes (KOSD-C-90).
func terminalStreamParts(data []byte) [][]byte {
	if len(data) == 0 {
		return nil
	}
	parts := make([][]byte, 0, (len(data)+maximumTerminalInputBytes-1)/maximumTerminalInputBytes)
	for len(data) > 0 {
		size := min(len(data), maximumTerminalInputBytes)
		parts = append(parts, data[:size])
		data = data[size:]
	}
	return parts
}

// terminalStreamHeartbeat and terminalStreamWriteTimeout expose the stream
// bounds to the handler while keeping tests able to shorten them.
func (s *Server) terminalStreamHeartbeat() time.Duration {
	if s.terminal.streamHeartbeat > 0 {
		return s.terminal.streamHeartbeat
	}
	return TerminalStreamHeartbeatInterval
}

func (s *Server) terminalStreamWriteTimeout() time.Duration {
	if s.terminal.streamWriteTimeout > 0 {
		return s.terminal.streamWriteTimeout
	}
	return TerminalStreamTimeout
}

func (s *Server) terminalStreamConnected(session *terminalSession) bool {
	session.mu.Lock()
	defer session.mu.Unlock()
	return session.state == TerminalStateConnected
}

// terminalStreamEndedNormally reports whether the session was settled by an
// executor-reported normal process exit, whose delivered output still precedes
// the terminal frame. An approved active end shares the state and reason but
// never drains tail output (KOSD-C-90).
func (s *Server) terminalStreamEndedNormally(session *terminalSession) bool {
	session.mu.Lock()
	defer session.mu.Unlock()
	return session.state == TerminalStateClosed && session.reason == TerminalReasonEnded && session.processExited
}

// closeTerminalStream settles a stream that disconnected or could no longer
// write a frame as closed/terminal_connection_lost (KOSD-C-90).
func (s *Server) closeTerminalStream(session *terminalSession) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.terminal.close(ctx, session, TerminalStateClosed, TerminalReasonConnectionLost); err != nil {
		s.log.Error("terminal stream close could not be audited", "session", session.id, "error", err)
	}
}

// closeTerminalStreamForEnd settles a session when the executor's own stream
// ended: a normal process exit closes it, any executor failure fails it.
func (s *Server) closeTerminalStreamForEnd(session *terminalSession, endErr error) {
	state, reason := TerminalStateClosed, TerminalReasonEnded
	if endErr != nil {
		state = TerminalStateFailed
		switch {
		case errors.Is(endErr, ErrTerminalTargetEnded):
			reason = CodeTerminalTargetEnded
		case errors.Is(endErr, ErrTerminalNodeUnreachable):
			reason = CodeTerminalNodeUnreachable
		case errors.Is(endErr, ErrTerminalCredentialBoundary):
			reason = CodeTerminalCredentialBoundaryUnavailable
		default:
			reason = CodeTerminalExecutorUnavailable
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var err error
	if endErr == nil {
		err = s.terminal.closeProcessExit(ctx, session)
	} else {
		err = s.terminal.close(ctx, session, state, reason)
	}
	if err != nil {
		s.log.Error("terminal stream end could not be audited", "session", session.id, "reason", reason, "error", err)
	}
}

// publishTerminalOutput forwards output from a channel without a continuous
// output seam into the session's realtime stream without dropping it.
func (s *Server) publishTerminalOutput(session *terminalSession, data []byte) {
	if len(data) == 0 {
		return
	}
	session.mu.Lock()
	out := session.streamOutput
	done := session.done
	session.mu.Unlock()
	if out == nil || done == nil {
		return
	}
	copied := append([]byte(nil), data...)
	select {
	case out <- copied:
	case <-done:
	}
}
