package controlplane

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func terminalInputAudits(ts *terminalTestServer, sessionID string, sequence uint64) []TerminalEvent {
	var events []TerminalEvent
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventInput && event.Sequence != nil && *event.Sequence == sequence {
			events = append(events, event)
		}
	}
	return events
}

func terminalEndAudits(ts *terminalTestServer, sessionID string) []TerminalEvent {
	var events []TerminalEvent
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			events = append(events, event)
		}
	}
	return events
}

// gatedEndTerminalAudit blocks the end record of one session so a test can
// hold the session's done signal open after its state settled.
type gatedEndTerminalAudit struct {
	inner       *fakeTerminalAudit
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func (g *gatedEndTerminalAudit) Append(ctx context.Context, event TerminalEvent) error {
	if event.Event == TerminalEventEnd {
		g.enteredOnce.Do(func() {
			close(g.entered)
			<-g.release
		})
	}
	return g.inner.Append(ctx, event)
}

func (g *gatedEndTerminalAudit) Read(ctx context.Context, sessionID string, after int64, limit int) ([]TerminalEvent, int64, error) {
	return g.inner.Read(ctx, sessionID, after, limit)
}

func (g *gatedEndTerminalAudit) Available(ctx context.Context) error {
	return g.inner.Available(ctx)
}

func (g *gatedEndTerminalAudit) releaseBlocked() {
	g.releaseOnce.Do(func() { close(g.release) })
}

func waitForTerminalStreamFrames(t *testing.T, writer *gatedTerminalStreamWriter, count int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		frames := writer.frames(t)
		if len(frames) >= count {
			return frames
		}
		if time.Now().After(deadline) {
			t.Fatalf("stream frames = %d, want at least %d: %+v", len(frames), count, frames)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// KOSD-TC-188 / KOSD-C-90: when the executor reports its normal end before the
// input path closes the session's done signal, the tail output handed over
// before that end is still delivered in order, followed by one terminal frame.
func TestTerminalInput__DrainsTailOutputWhenExecutorEndsBeforeSessionDone(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newScriptedEndTerminalChannel(true)
	ts.executor.channel = channel
	gate := &gatedEndTerminalAudit{inner: ts.audit, entered: make(chan struct{}), release: make(chan struct{})}
	ts.server.terminal.config.Audit = gate
	t.Cleanup(gate.releaseBlocked)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", terminalStreamMediaType)
	writer := &gatedTerminalStreamWriter{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(writer, request)
		close(finished)
	}()
	select {
	case <-writer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not write its first frame")
	}

	inputResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("in flight"), query) }()
	select {
	case <-channel.sendStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not reach the executor write")
	}

	channel.emit([]byte("tail-one"))
	channel.emit([]byte("tail-two"))
	channel.recordEnd(nil)
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("normal exit did not reach its end audit")
	}
	session := ts.session(t, sessionID)
	session.mu.Lock()
	done, state, reason, processExited := session.done, session.state, session.reason, session.processExited
	session.mu.Unlock()
	if state != TerminalStateClosed || reason != TerminalReasonEnded || !processExited {
		t.Fatalf("settled session = %q/%q processExited=%v, want closed/%s from the executor exit", state, reason, processExited, TerminalReasonEnded)
	}
	select {
	case <-done:
		t.Fatal("session done closed before its end audit was recorded")
	default:
	}

	close(writer.release)
	frames := waitForTerminalStreamFrames(t, writer, 3)
	if len(frames) != 3 {
		t.Fatalf("stream frames before the end audit = %d, want connected and two tail outputs: %+v", len(frames), frames)
	}
	requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
	requireStreamOutput(t, frames[1], sessionID, []byte("tail-one"))
	requireStreamOutput(t, frames[2], sessionID, []byte("tail-two"))

	gate.releaseBlocked()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after the normal exit")
	}
	frames = writer.frames(t)
	if len(frames) != 4 {
		t.Fatalf("stream frames = %d, want connected, two tail outputs and one terminal frame: %+v", len(frames), frames)
	}
	last := requireTerminalStreamState(t, frames[3], sessionID, TerminalStateClosed)
	if last["reason"] != TerminalReasonEnded {
		t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
	}
	var recorder *httptest.ResponseRecorder
	select {
	case recorder = <-inputResult:
	case <-time.After(3 * time.Second):
		t.Fatal("normal exit did not release the input")
	}
	failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("normal-exit released input = %+v, want 409/connect/unknown/requiresUserAction", failure)
	}
	got := decodeTerminalView(t, ts.status(t, sessionID))
	if got.State != last["state"] || got.Reason != TerminalReasonEnded {
		t.Fatalf("GET view = %+v, terminal frame = %v", got, last)
	}
	if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
		t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
	}
}

// KOSD-TC-188 / KOSD-C-90: an approved active end never appends tail output,
// even when the executor reports its own end afterwards with output queued.
func TestTerminalStream__ActiveEndDeliversNoTailOutput(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newScriptedEndTerminalChannel(false)
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", terminalStreamMediaType)
	writer := &gatedTerminalStreamWriter{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(writer, request)
		close(finished)
	}()
	select {
	case <-writer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not write its first frame")
	}
	channel.emit([]byte("late-tail"))
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	session := ts.session(t, sessionID)
	if state, reason := ts.sessionState(session); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("active end = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
	}
	session.mu.Lock()
	processExited := session.processExited
	session.mu.Unlock()
	if processExited {
		t.Fatal("an approved active end was marked as an executor process exit")
	}
	channel.recordEnd(nil)
	close(writer.release)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after the active end")
	}
	frames := writer.frames(t)
	if len(frames) != 2 {
		t.Fatalf("stream frames = %d, want connected and one terminal frame with no tail output: %+v", len(frames), frames)
	}
	requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
	last := requireTerminalStreamState(t, frames[1], sessionID, TerminalStateClosed)
	if last["reason"] != TerminalReasonEnded {
		t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
	}
	if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
		t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
	}
}

// KOSD-TC-188 / KOSD-C-90: tail output keeps its pre-send eligibility checks;
// losing the console session, target permission or token validity before the
// drain appends no tail output.
func TestTerminalInput__OutputEligibilityLossAppendsNoTailOutput(t *testing.T) {
	for _, testCase := range []struct {
		name string
		lose func(ts *terminalTestServer)
	}{
		{
			name: "console session ended",
			lose: func(ts *terminalTestServer) { ts.console.end("console-owner") },
		},
		{
			name: "target permission revoked",
			lose: func(ts *terminalTestServer) { ts.console.setSession("owner", "Member", "console-owner") },
		},
		{
			name: "token expired",
			lose: func(ts *terminalTestServer) { ts.clock.Advance(24 * time.Hour) },
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			channel := newScriptedEndTerminalChannel(true)
			ts.executor.channel = channel
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
			request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
			request.Header.Set("Authorization", "Bearer "+token)
			request.Header.Set("Accept", terminalStreamMediaType)
			writer := &gatedTerminalStreamWriter{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}
			finished := make(chan struct{})
			go func() {
				ts.server.Handler().ServeHTTP(writer, request)
				close(finished)
			}()
			select {
			case <-writer.started:
			case <-time.After(3 * time.Second):
				t.Fatal("stream did not write its first frame")
			}
			inputResult := make(chan *httptest.ResponseRecorder, 1)
			go func() { inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("in flight"), query) }()
			select {
			case <-channel.sendStarted:
			case <-time.After(3 * time.Second):
				t.Fatal("input did not reach the executor write")
			}
			channel.emit([]byte("tail-one"))
			channel.emit([]byte("tail-two"))
			channel.recordEnd(nil)
			select {
			case <-inputResult:
			case <-time.After(3 * time.Second):
				t.Fatal("normal exit did not release the input")
			}
			if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
				t.Fatalf("settled session = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
			}
			testCase.lose(ts)
			close(writer.release)
			select {
			case <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("stream did not finish after the eligibility loss")
			}
			frames := writer.frames(t)
			if len(frames) != 2 {
				t.Fatalf("stream frames = %d, want connected and one terminal frame with no tail output: %+v", len(frames), frames)
			}
			requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
			last := requireTerminalStreamState(t, frames[1], sessionID, TerminalStateClosed)
			if last["reason"] != TerminalReasonEnded {
				t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
			}
			if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
				t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
			}
		})
	}
}

type terminalHeartbeatRace struct {
	ts          *terminalTestServer
	channel     *scriptedEndTerminalChannel
	writer      *gatedTerminalStreamWriter
	finished    chan struct{}
	sessionID   string
	token       string
	query       string
	inputResult chan *httptest.ResponseRecorder
	releaseGate func()
}

func startTerminalHeartbeatRace(t *testing.T, withInput bool) *terminalHeartbeatRace {
	t.Helper()
	ts := newTerminalTestServer()
	ts.server.terminal.streamHeartbeat = 300 * time.Millisecond
	ts.addNode("node-a", "uid-a", true)
	channel := newScriptedEndTerminalChannel(true)
	ts.executor.channel = channel
	gate := &blockingTerminalConsole{inner: ts.console, entered: make(chan struct{}), release: make(chan struct{})}
	ts.server.terminal.config.Console = gate
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate.release) }) }
	t.Cleanup(release)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", terminalStreamMediaType)
	writer := &gatedTerminalStreamWriter{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(writer, request)
		close(finished)
	}()
	select {
	case <-writer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not write its first frame")
	}
	close(writer.release)
	waitForTerminalStreamFrames(t, writer, 1)

	race := &terminalHeartbeatRace{
		ts:          ts,
		channel:     channel,
		writer:      writer,
		finished:    finished,
		sessionID:   sessionID,
		token:       token,
		query:       query,
		releaseGate: release,
	}
	if withInput {
		race.inputResult = make(chan *httptest.ResponseRecorder, 1)
		go func() {
			race.inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("in flight"), query)
		}()
		select {
		case <-channel.sendStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("input did not reach the executor write")
		}
	}
	gate.mu.Lock()
	gate.armed = true
	gate.mu.Unlock()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("heartbeat revalidation did not enter the console check")
	}
	if frames := writer.frames(t); len(frames) != 1 {
		t.Fatalf("stream frames while the heartbeat query is blocked = %d, want only connected: %+v", len(frames), frames)
	}
	return race
}

func (race *terminalHeartbeatRace) waitFinished(t *testing.T) []map[string]any {
	t.Helper()
	select {
	case <-race.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after the heartbeat failure")
	}
	return race.writer.frames(t)
}

// KOSD-TC-188 / KOSD-C-90: a heartbeat revalidation that observes the token
// hash cleared by a normal process exit must still drain the delivered tail
// before its single terminal frame; active end or lost eligibility still
// appends no tail output.
func TestTerminalStream__HeartbeatFailureUsesTheSharedTailDrain(t *testing.T) {
	t.Run("normal exit during the query keeps the delivered tail", func(t *testing.T) {
		race := startTerminalHeartbeatRace(t, true)
		race.channel.emit([]byte("tail-one"))
		race.channel.emit([]byte("tail-two"))
		race.channel.recordEnd(nil)
		var recorder *httptest.ResponseRecorder
		select {
		case recorder = <-race.inputResult:
		case <-time.After(3 * time.Second):
			t.Fatal("normal exit did not release the input")
		}
		failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
		if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
			t.Fatalf("normal-exit released input = %+v, want 409/connect/unknown/requiresUserAction", failure)
		}
		session := race.ts.session(t, race.sessionID)
		if state, reason := race.ts.sessionState(session); state != TerminalStateClosed || reason != TerminalReasonEnded {
			t.Fatalf("settled session = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
		}
		session.mu.Lock()
		processExited, tokenHash := session.processExited, session.tokenHash
		session.mu.Unlock()
		if !processExited || tokenHash != "" {
			t.Fatalf("session after normal exit = processExited %v tokenHash %q, want true and cleared", processExited, tokenHash)
		}
		race.releaseGate()
		frames := race.waitFinished(t)
		if len(frames) != 4 {
			t.Fatalf("stream frames = %d, want connected, two tail outputs and one terminal frame: %+v", len(frames), frames)
		}
		requireTerminalStreamState(t, frames[0], race.sessionID, TerminalStateConnected)
		requireStreamOutput(t, frames[1], race.sessionID, []byte("tail-one"))
		requireStreamOutput(t, frames[2], race.sessionID, []byte("tail-two"))
		last := requireTerminalStreamState(t, frames[3], race.sessionID, TerminalStateClosed)
		if last["reason"] != TerminalReasonEnded {
			t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
		}
		got := decodeTerminalView(t, race.ts.status(t, race.sessionID))
		if got.State != TerminalStateClosed || got.Reason != last["reason"] {
			t.Fatalf("GET view = %+v, terminal frame = %v", got, last)
		}
		if ends := terminalEndAudits(race.ts, race.sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
			t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
		}
	})

	t.Run("active end during the query appends no tail", func(t *testing.T) {
		race := startTerminalHeartbeatRace(t, false)
		race.channel.emit([]byte("late-tail"))
		requireTerminalOK(t, race.ts.end(t, race.sessionID), http.StatusOK)
		if state, reason := race.ts.sessionState(race.ts.session(t, race.sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
			t.Fatalf("active end = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
		}
		race.releaseGate()
		frames := race.waitFinished(t)
		if len(frames) != 2 {
			t.Fatalf("stream frames = %d, want connected and one terminal frame with no tail: %+v", len(frames), frames)
		}
		requireTerminalStreamState(t, frames[0], race.sessionID, TerminalStateConnected)
		last := requireTerminalStreamState(t, frames[1], race.sessionID, TerminalStateClosed)
		if last["reason"] != TerminalReasonEnded {
			t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
		}
		got := decodeTerminalView(t, race.ts.status(t, race.sessionID))
		if got.State != TerminalStateClosed || got.Reason != last["reason"] {
			t.Fatalf("GET view = %+v, terminal frame = %v", got, last)
		}
		if ends := terminalEndAudits(race.ts, race.sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
			t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
		}
	})

	t.Run("eligibility loss during the query appends no tail", func(t *testing.T) {
		race := startTerminalHeartbeatRace(t, false)
		race.channel.emit([]byte("late-tail"))
		race.ts.clock.Advance(24 * time.Hour)
		race.releaseGate()
		frames := race.waitFinished(t)
		if len(frames) != 2 {
			t.Fatalf("stream frames = %d, want connected and one terminal frame with no tail: %+v", len(frames), frames)
		}
		requireTerminalStreamState(t, frames[0], race.sessionID, TerminalStateConnected)
		last := requireTerminalStreamState(t, frames[1], race.sessionID, TerminalStateClosed)
		if last["reason"] != TerminalReasonTokenExpired {
			t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonTokenExpired)
		}
		got := decodeTerminalView(t, race.ts.status(t, race.sessionID))
		if got.State != TerminalStateClosed || got.Reason != last["reason"] {
			t.Fatalf("GET view = %+v, terminal frame = %v", got, last)
		}
		if ends := terminalEndAudits(race.ts, race.sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonTokenExpired {
			t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonTokenExpired)
		}
	})

	t.Run("normal exit then eligibility loss before the drain appends no tail", func(t *testing.T) {
		race := startTerminalHeartbeatRace(t, true)
		race.channel.emit([]byte("tail-one"))
		race.channel.recordEnd(nil)
		select {
		case recorder := <-race.inputResult:
			requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
		case <-time.After(3 * time.Second):
			t.Fatal("normal exit did not release the input")
		}
		race.ts.console.end("console-owner")
		race.releaseGate()
		frames := race.waitFinished(t)
		if len(frames) != 2 {
			t.Fatalf("stream frames = %d, want connected and one terminal frame with no tail: %+v", len(frames), frames)
		}
		requireTerminalStreamState(t, frames[0], race.sessionID, TerminalStateConnected)
		last := requireTerminalStreamState(t, frames[1], race.sessionID, TerminalStateClosed)
		if last["reason"] != TerminalReasonEnded {
			t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
		}
		got := decodeTerminalView(t, race.ts.status(t, race.sessionID))
		if got.State != TerminalStateClosed || got.Reason != last["reason"] {
			t.Fatalf("GET view = %+v, terminal frame = %v", got, last)
		}
		if ends := terminalEndAudits(race.ts, race.sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
			t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
		}
	})
}

// KOSD-TC-188 / KOSD-C-90: the first batch and a queued successor share the
// same final handoff boundary. Settlement cannot interleave between the last
// check and executor acceptance; otherwise the same assertions fail through
// the real envelope, submission, or audit result.
func TestTerminalInput__CommitsFirstAndSuccessorThroughTheSameFinalHandoffBoundary(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		predecessor bool
		target      uint64
	}{
		{name: "first batch", target: 1},
		{name: "queued successor", predecessor: true, target: 2},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			channel := &fakeTerminalChannel{}
			ts.executor.channel = channel
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
			if testCase.predecessor {
				requireTerminalOK(t, terminalInputResponder(ts, sessionID, token, 1, []byte("first"), ""), http.StatusOK)
			}

			settled := make(chan struct{}, 1)
			var settleErr error
			previous := terminalInputHandoffCommitHook
			terminalInputHandoffCommitHook = func(current *terminalSession, sequence uint64) {
				if sequence != testCase.target {
					return
				}
				if !current.handoffMu.TryLock() {
					return
				}
				current.handoffMu.Unlock()
				settleErr = ts.server.terminal.close(context.Background(), current, TerminalStateClosed, TerminalReasonEnded)
				settled <- struct{}{}
			}
			defer func() { terminalInputHandoffCommitHook = previous }()

			recorder := terminalInputResponder(ts, sessionID, token, testCase.target, []byte("payload"), "")
			requireTerminalOK(t, recorder, http.StatusOK)
			if response := decodeTerminalInput(t, recorder); response.Result != TerminalReceiptAccepted {
				t.Fatalf("input response = %+v, want accepted", response)
			}
			if settleErr != nil {
				t.Fatalf("settlement failed: %v", settleErr)
			}
			select {
			case <-settled:
				t.Fatal("settlement interleaved between the final recheck and executor acceptance")
			default:
			}
			if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != int(testCase.target) || handed != int(testCase.target) {
				t.Fatalf("submissions = %d handed off %d, want %d", submitted, handed, testCase.target)
			}
			if sent := channel.sent(); len(sent) != int(testCase.target) {
				t.Fatalf("executor sends = %d, want %d", len(sent), testCase.target)
			}
			audits := terminalInputAudits(ts, sessionID, testCase.target)
			if len(audits) != 1 || audits[0].Result != TerminalReceiptAccepted {
				t.Fatalf("input audits for sequence %d = %+v, want one accepted", testCase.target, audits)
			}
			if ends := terminalEndAudits(ts, sessionID); len(ends) != 0 {
				t.Fatalf("end audits = %d, want none", len(ends))
			}
		})
	}
}

// KOSD-TC-188 / KOSD-C-92: a request canceled after its predecessor finished
// but before the final handoff decision is never submitted or audited. It
// keeps its sequence resubmittable and its queued successor stays behind it.
func TestTerminalInput__CancellationAtTheFinalHandoffWindowAllowsResubmission(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), query)
	}()
	select {
	case <-channel.firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not reach the executor")
	}

	ctx, cancel := context.WithCancel(context.Background())
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponderWithContext(ctx, ts, sessionID, token, 2, []byte("two"), query)
	}()
	waitForTerminalNextSequence(t, ts, sessionID, 2)
	third := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		third <- terminalInputResponder(ts, sessionID, token, 3, []byte("three"), query)
	}()
	waitForTerminalPending(t, ts, sessionID, 3)

	hookEntered := make(chan struct{})
	hookRelease := make(chan struct{})
	var enteredOnce sync.Once
	var hookOnce sync.Once
	releaseHook := func() { hookOnce.Do(func() { close(hookRelease) }) }
	defer releaseHook()
	previous := terminalInputHandoffHook
	terminalInputHandoffHook = func(sequence uint64) {
		if sequence != 2 {
			return
		}
		enteredOnce.Do(func() { close(hookEntered) })
		<-hookRelease
	}
	defer func() { terminalInputHandoffHook = previous }()

	var releaseOnce sync.Once
	releaseFirst := func() { releaseOnce.Do(func() { close(channel.releaseFirst) }) }
	releaseFirst()
	select {
	case <-hookEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 2 did not reach the final handoff window")
	}
	cancel()
	releaseHook()
	var canceledRecorder *httptest.ResponseRecorder
	select {
	case canceledRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled input did not answer")
	}
	failure := requireTerminalFailure(t, canceledRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("canceled input failure = %+v, want 409/connect/none", failure)
	}
	if sent := channel.sent(); len(sent) != 1 || sent[0] != 1 {
		t.Fatalf("executor sends after cancel = %v, want [1]", sent)
	}
	if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 1 || handed != 1 {
		t.Fatalf("submissions = %d handed off %d, want only sequence 1", submitted, handed)
	}
	session := ts.session(t, sessionID)
	session.mu.Lock()
	next, pendingTwo, pendingThree := session.nextSequence, session.pending[2], session.pending[3]
	_, receiptRecorded := session.receipts[2]
	vacant := session.vacantInputs[2] != nil
	session.mu.Unlock()
	if next != 3 || pendingTwo || !pendingThree || receiptRecorded || !vacant {
		t.Fatalf("after cancel next=%d pending2=%v pending3=%v receipt=%v vacant=%v", next, pendingTwo, pendingThree, receiptRecorded, vacant)
	}
	if audits := terminalInputAudits(ts, sessionID, 2); len(audits) != 0 {
		t.Fatalf("canceled sequence wrote input audit: %+v", audits)
	}
	select {
	case recorder := <-third:
		t.Fatalf("successor overtook the vacant sequence: %+v", recorder)
	default:
	}

	resubmitted := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		resubmitted <- terminalInputResponder(ts, sessionID, token, 2, []byte("two-again"), query)
	}()
	for _, result := range []chan *httptest.ResponseRecorder{first, resubmitted, third} {
		var recorder *httptest.ResponseRecorder
		select {
		case recorder = <-result:
		case <-time.After(3 * time.Second):
			t.Fatal("resubmitted sequence and successor did not finish")
		}
		requireTerminalOK(t, recorder, http.StatusOK)
		if response := decodeTerminalInput(t, recorder); response.Result != TerminalReceiptAccepted || response.Duplicate {
			t.Fatalf("ordered input response = %+v", response)
		}
	}
	if sent := channel.sent(); len(sent) != 3 || sent[0] != 1 || sent[1] != 2 || sent[2] != 3 {
		t.Fatalf("executor send order = %v, want [1 2 3]", sent)
	}
	if audits := terminalInputAudits(ts, sessionID, 2); len(audits) != 1 || audits[0].Result != TerminalReceiptAccepted {
		t.Fatalf("resubmitted sequence audits = %+v, want one accepted", audits)
	}
	if audits := terminalInputAudits(ts, sessionID, 3); len(audits) != 1 || audits[0].Result != TerminalReceiptAccepted {
		t.Fatalf("successor audits = %+v, want one accepted", audits)
	}
}

// KOSD-TC-188 / KOSD-C-92: settlement racing a canceled predecessor must not
// leave an empty vacant slot behind. The successor wakes and refuses at its
// final handoff without submitting, sending, or writing an input audit.
func TestTerminalInput__LeavesNoVacantSlotWhenSettlementRacesACanceledPredecessor(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), query)
	}()
	select {
	case <-channel.firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not reach the executor")
	}
	ctx, cancel := context.WithCancel(context.Background())
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponderWithContext(ctx, ts, sessionID, token, 2, []byte("two"), query)
	}()
	waitForTerminalNextSequence(t, ts, sessionID, 2)
	third := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		third <- terminalInputResponder(ts, sessionID, token, 3, []byte("three"), query)
	}()
	waitForTerminalPending(t, ts, sessionID, 3)

	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	cancel()
	var secondRecorder *httptest.ResponseRecorder
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled predecessor did not answer after settlement")
	}
	if failure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict); failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("canceled predecessor failure = %+v, want 409/connect/none", failure)
	}
	session := ts.session(t, sessionID)
	session.mu.Lock()
	vacant := session.vacantInputs[2] != nil
	session.mu.Unlock()
	if vacant {
		t.Fatal("settled session kept a vacant slot for the canceled sequence")
	}
	var thirdRecorder *httptest.ResponseRecorder
	select {
	case thirdRecorder = <-third:
	case <-time.After(3 * time.Second):
		t.Fatal("queued successor did not answer after settlement")
	}
	if failure := requireTerminalFailure(t, thirdRecorder, http.StatusConflict, CodeConflict); failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("queued successor failure = %+v, want 409/connect/none", failure)
	}
	if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 1 || handed != 1 {
		t.Fatalf("submissions = %d handed off %d, want only sequence 1", submitted, handed)
	}
	session.mu.Lock()
	_, pendingTwo := session.pending[2]
	_, pendingThree := session.pending[3]
	vacant = session.vacantInputs[2] != nil
	session.mu.Unlock()
	if pendingTwo || pendingThree || vacant {
		t.Fatalf("settled session kept slots: pending2=%v pending3=%v vacant2=%v", pendingTwo, pendingThree, vacant)
	}
	for _, sequence := range []uint64{2, 3} {
		if audits := terminalInputAudits(ts, sessionID, sequence); len(audits) != 0 {
			t.Fatalf("sequence %d wrote input audit after settlement: %+v", sequence, audits)
		}
	}
	if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 {
		t.Fatalf("end audits = %d, want 1", len(ends))
	}

	close(channel.releaseFirst)
	select {
	case recorder := <-first:
		failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
		if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
			t.Fatalf("late sequence 1 failure = %+v, want 409/connect/unknown", failure)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked sequence 1 did not answer after release")
	}
}

// KOSD-TC-183 / KOSD-C-90: a batch submitted to the executor's single slot but
// not yet dequeued never starts when settlement seals the channel. The HTTP
// result is an unconfirmed conflict, and the executor recorded no send.
func TestTerminalInput__SettlesASubmittedBatchBeforeDequeueWithoutStartingIt(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &fakeTerminalChannel{}
	paused := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorker := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseWorker()
	channel.input.beforeDequeue = func(sequence uint64) {
		if sequence != 1 {
			return
		}
		close(paused)
		<-release
	}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	result := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		result <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), "")
	}()
	select {
	case <-paused:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 was not submitted to the executor slot")
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("queued batch already reached the executor: %+v", sent)
	}
	if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 1 || handed != 1 {
		t.Fatalf("submissions = %d handed off %d, want 1/1", submitted, handed)
	}
	if audits := terminalInputAudits(ts, sessionID, 1); len(audits) != 0 {
		t.Fatalf("queued batch wrote input audit before dequeue: %+v", audits)
	}

	endRecorder := ts.end(t, sessionID)
	requireTerminalOK(t, endRecorder, http.StatusOK)
	if view := decodeTerminalView(t, endRecorder); view.State != TerminalStateClosed || view.Reason != TerminalReasonEnded {
		t.Fatalf("ended view = %+v", view)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 0 || target != 0 {
		t.Fatalf("occupancy after end = %d/%d, want 0/0", account, target)
	}
	var inputRecorder *httptest.ResponseRecorder
	select {
	case inputRecorder = <-result:
	case <-time.After(3 * time.Second):
		t.Fatal("queued batch did not settle with the session")
	}
	failure := requireTerminalFailure(t, inputRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("sealed queued batch failure = %+v, want 409/connect/unknown/requiresUserAction/not retryable", failure)
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("sealed queued batch started in the executor: %+v", sent)
	}
	if audits := terminalInputAudits(ts, sessionID, 1); len(audits) != 1 || audits[0].Result != TerminalReceiptUnknown {
		t.Fatalf("sealed queued batch audits = %+v, want one unknown", audits)
	}
	if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 {
		t.Fatalf("end audits = %d, want 1", len(ends))
	}
	releaseWorker()
}

// closeBarrierTerminalChannel pauses its Close after sealing so a test can
// prove the final handoff lock stays free while channel closure is blocked.
type closeBarrierTerminalChannel struct {
	input        terminalTestChannelCore
	mu           sync.Mutex
	sends        int
	closeStarted chan struct{}
	closeRelease chan struct{}
	closeOnce    sync.Once
}

func (c *closeBarrierTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *closeBarrierTerminalChannel) Seal() { c.input.seal() }

func (c *closeBarrierTerminalChannel) send(uint64, []byte) (TerminalReceipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sends++
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *closeBarrierTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	c.closeOnce.Do(func() {
		close(c.closeStarted)
		<-c.closeRelease
	})
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

// KOSD-TC-188 / KOSD-C-90: while Close is paused after settlement sealed and
// detached the channel, a later input still crosses the final handoff lock,
// sees the settled session, and refuses with no side effects.
func TestTerminalInput__FinalHandoffStillRejectsWhileCloseIsPaused(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &closeBarrierTerminalChannel{
		closeStarted: make(chan struct{}),
		closeRelease: make(chan struct{}),
	}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	requireTerminalOK(t, terminalInputResponder(ts, sessionID, token, 1, []byte("one"), ""), http.StatusOK)

	hookEntered := make(chan struct{})
	hookRelease := make(chan struct{})
	var hookOnce sync.Once
	releaseHook := func() { hookOnce.Do(func() { close(hookRelease) }) }
	defer releaseHook()
	previous := terminalInputHandoffHook
	terminalInputHandoffHook = func(sequence uint64) {
		if sequence != 2 {
			return
		}
		close(hookEntered)
		<-hookRelease
	}
	defer func() { terminalInputHandoffHook = previous }()

	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), "")
	}()
	select {
	case <-hookEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 2 did not reach the final handoff window")
	}

	var closeOnce sync.Once
	releaseClose := func() { closeOnce.Do(func() { close(channel.closeRelease) }) }
	defer releaseClose()
	ended := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		ended <- terminalEndResponder(ts, sessionID)
	}()
	select {
	case <-channel.closeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement did not reach channel close")
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("session while close paused = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
	}
	requireTerminalFailure(t, ts.input(t, sessionID, token, 3, []byte("three"), "", nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)

	releaseHook()
	var secondRecorder *httptest.ResponseRecorder
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 2 did not cross the final handoff lock while close was paused")
	}
	failure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("late input failure = %+v, want 409/connect/none", failure)
	}
	if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 1 || handed != 1 {
		t.Fatalf("submissions = %d handed off %d, want only sequence 1", submitted, handed)
	}
	if audits := terminalInputAudits(ts, sessionID, 2); len(audits) != 0 {
		t.Fatalf("rejected input wrote an audit: %+v", audits)
	}
	releaseClose()
	var endRecorder *httptest.ResponseRecorder
	select {
	case endRecorder = <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("end did not finish after close was released")
	}
	requireTerminalOK(t, endRecorder, http.StatusOK)
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 0 || target != 0 {
		t.Fatalf("occupancy after end = %d/%d, want 0/0", account, target)
	}
	if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 {
		t.Fatalf("end audits = %d, want 1", len(ends))
	}
}

// scriptedEndTerminalChannel mirrors the real executor's single slot while
// letting a test record a concrete stream end and release an in-flight write
// on demand.
type scriptedEndTerminalChannel struct {
	mu          sync.Mutex
	input       terminalTestChannelCore
	sends       []uint64
	closes      int
	ended       chan struct{}
	endErrMu    sync.Mutex
	endErr      error
	endSeen     bool
	endOnce     sync.Once
	blockSend   bool
	sendStarted chan struct{}
	startOnce   sync.Once
	releaseSend chan struct{}
	releaseOnce sync.Once
	output      chan []byte
}

func newScriptedEndTerminalChannel(blockSend bool) *scriptedEndTerminalChannel {
	channel := &scriptedEndTerminalChannel{
		ended:       make(chan struct{}),
		blockSend:   blockSend,
		sendStarted: make(chan struct{}),
		releaseSend: make(chan struct{}),
		output:      make(chan []byte, 8),
	}
	channel.input.sealError = channel.streamEnd
	return channel
}

func (c *scriptedEndTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *scriptedEndTerminalChannel) Seal() { c.input.seal() }

func (c *scriptedEndTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	c.mu.Lock()
	c.closes++
	c.mu.Unlock()
	c.releaseOnce.Do(func() { close(c.releaseSend) })
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *scriptedEndTerminalChannel) send(sequence uint64, _ []byte) (TerminalReceipt, error) {
	c.mu.Lock()
	c.sends = append(c.sends, sequence)
	c.mu.Unlock()
	c.startOnce.Do(func() { close(c.sendStarted) })
	if c.blockSend {
		<-c.releaseSend
	}
	if end := c.streamEnd(); end != nil {
		return TerminalReceipt{}, end
	}
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *scriptedEndTerminalChannel) streamEnd() error {
	c.endErrMu.Lock()
	defer c.endErrMu.Unlock()
	if !c.endSeen {
		return nil
	}
	if c.endErr != nil {
		return c.endErr
	}
	return ErrTerminalProcessExited
}

func (c *scriptedEndTerminalChannel) recordEnd(err error) {
	c.endErrMu.Lock()
	c.endErr = err
	c.endSeen = true
	c.endErrMu.Unlock()
	c.endOnce.Do(func() { close(c.ended) })
	c.releaseOnce.Do(func() { close(c.releaseSend) })
}

func (c *scriptedEndTerminalChannel) Output() <-chan []byte { return c.output }

func (c *scriptedEndTerminalChannel) emit(chunk []byte) {
	c.output <- append([]byte(nil), chunk...)
}

func (c *scriptedEndTerminalChannel) Ended() <-chan struct{} { return c.ended }

func (c *scriptedEndTerminalChannel) EndError() error {
	c.endErrMu.Lock()
	defer c.endErrMu.Unlock()
	return c.endErr
}

func (c *scriptedEndTerminalChannel) sent() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.sends...)
}

func (c *scriptedEndTerminalChannel) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

// KOSD-TC-188 / KOSD-C-92: cancellation observed after the final handoff
// check, but before real slot admission, is part of the same handoff decision.
// The request is refused with no submission, write, audit or receipt, and the
// same sequence can be resubmitted without a successor overtaking it.
func TestTerminalInput__CancellationAfterTheFinalCheckNeverAdmitsTheBatch(t *testing.T) {
	t.Run("first batch", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
		close(channel.releaseFirst)
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

		ctx, cancel := context.WithCancel(context.Background())
		var once sync.Once
		previous := terminalInputHandoffCommitHook
		terminalInputHandoffCommitHook = func(_ *terminalSession, sequence uint64) {
			if sequence != 1 {
				return
			}
			once.Do(cancel)
		}
		defer func() { terminalInputHandoffCommitHook = previous }()

		recorder := terminalInputResponderWithContext(ctx, ts, sessionID, token, 1, []byte("one"), query)
		failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
		if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
			t.Fatalf("canceled first batch = %+v, want 409/connect/none", failure)
		}
		if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 0 || handed != 0 {
			t.Fatalf("canceled first batch submitted %d handed off %d, want 0/0", submitted, handed)
		}
		if sent := channel.sent(); len(sent) != 0 {
			t.Fatalf("canceled first batch reached the executor: %v", sent)
		}
		if audits := terminalInputAudits(ts, sessionID, 1); len(audits) != 0 {
			t.Fatalf("canceled first batch wrote input audit: %+v", audits)
		}
		session := ts.session(t, sessionID)
		session.mu.Lock()
		next, pending, receipt := session.nextSequence, session.pending[1], session.receipts[1]
		session.mu.Unlock()
		if next != 0 || pending || receipt.Result != "" {
			t.Fatalf("canceled first batch left sequence state next=%d pending=%v receipt=%+v", next, pending, receipt)
		}

		requireTerminalOK(t, terminalInputResponder(ts, sessionID, token, 1, []byte("one-again"), query), http.StatusOK)
		if sent := channel.sent(); len(sent) != 1 || sent[0] != 1 {
			t.Fatalf("resubmitted first batch sends = %v, want [1]", sent)
		}
		if audits := terminalInputAudits(ts, sessionID, 1); len(audits) != 1 || audits[0].Result != TerminalReceiptAccepted {
			t.Fatalf("resubmitted first batch audits = %+v, want one accepted", audits)
		}
	})

	t.Run("queued successor", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

		first := make(chan *httptest.ResponseRecorder, 1)
		go func() { first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), query) }()
		select {
		case <-channel.firstStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("sequence 1 did not reach the executor")
		}

		ctx, cancel := context.WithCancel(context.Background())
		second := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			second <- terminalInputResponderWithContext(ctx, ts, sessionID, token, 2, []byte("two"), query)
		}()
		waitForTerminalNextSequence(t, ts, sessionID, 2)
		third := make(chan *httptest.ResponseRecorder, 1)
		go func() { third <- terminalInputResponder(ts, sessionID, token, 3, []byte("three"), query) }()
		waitForTerminalPending(t, ts, sessionID, 3)

		hookEntered := make(chan struct{})
		var hookOnce sync.Once
		var enteredOnce sync.Once
		previous := terminalInputHandoffCommitHook
		terminalInputHandoffCommitHook = func(_ *terminalSession, sequence uint64) {
			if sequence != 2 {
				return
			}
			hookOnce.Do(cancel)
			enteredOnce.Do(func() { close(hookEntered) })
		}
		defer func() { terminalInputHandoffCommitHook = previous }()

		var releaseOnce sync.Once
		releaseFirst := func() { releaseOnce.Do(func() { close(channel.releaseFirst) }) }
		defer releaseFirst()
		releaseFirst()
		select {
		case <-hookEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("sequence 2 did not reach the final commit hook")
		}
		var secondRecorder *httptest.ResponseRecorder
		select {
		case secondRecorder = <-second:
		case <-time.After(3 * time.Second):
			t.Fatal("canceled successor did not finish")
		}
		failure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict)
		if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
			t.Fatalf("canceled successor = %+v, want 409/connect/none", failure)
		}
		if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 1 || handed != 1 {
			t.Fatalf("canceled successor reached submission: submitted=%d handed=%d, want 1/1", submitted, handed)
		}
		if sent := channel.sent(); len(sent) != 1 || sent[0] != 1 {
			t.Fatalf("executor sends after canceled successor = %v, want [1]", sent)
		}
		session := ts.session(t, sessionID)
		session.mu.Lock()
		next, pendingTwo, pendingThree := session.nextSequence, session.pending[2], session.pending[3]
		_, recorded := session.receipts[2]
		vacant := session.vacantInputs[2] != nil
		session.mu.Unlock()
		if next != 3 || pendingTwo || !pendingThree || recorded || !vacant {
			t.Fatalf("canceled successor state next=%d pending2=%v pending3=%v receipt=%v vacant=%v", next, pendingTwo, pendingThree, recorded, vacant)
		}
		if audits := terminalInputAudits(ts, sessionID, 2); len(audits) != 0 {
			t.Fatalf("canceled successor wrote input audit: %+v", audits)
		}
		select {
		case recorder := <-third:
			t.Fatalf("successor overtook the canceled sequence: %+v", recorder)
		default:
		}

		resubmitted := make(chan *httptest.ResponseRecorder, 1)
		go func() { resubmitted <- terminalInputResponder(ts, sessionID, token, 2, []byte("two-again"), query) }()
		for _, result := range []chan *httptest.ResponseRecorder{first, resubmitted, third} {
			select {
			case recorder := <-result:
				requireTerminalOK(t, recorder, http.StatusOK)
				if response := decodeTerminalInput(t, recorder); response.Result != TerminalReceiptAccepted || response.Duplicate {
					t.Fatalf("input response = %+v, want accepted non-duplicate", response)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("resubmitted sequence did not finish in order")
			}
		}
		if sent := channel.sent(); len(sent) != 3 || sent[0] != 1 || sent[1] != 2 || sent[2] != 3 {
			t.Fatalf("ordered sends = %v, want [1 2 3]", sent)
		}
		for _, sequence := range []uint64{2, 3} {
			audits := terminalInputAudits(ts, sessionID, sequence)
			if len(audits) != 1 || audits[0].Result != TerminalReceiptAccepted {
				t.Fatalf("input audits for sequence %d = %+v, want one accepted", sequence, audits)
			}
		}
	})
}

// KOSD-TC-188 / KOSD-C-93: a batch still waiting in the executor slot when the
// stream ends keeps the concrete failure classification instead of being
// downgraded to the generic settlement conflict. Seal completes it once and
// never starts its write.
func TestTerminalInput__PreservesAKnownFailureForABatchStillInTheSlot(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newScriptedEndTerminalChannel(false)
	dequeueEntered := make(chan struct{})
	releaseDequeue := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDequeue) }) }
	t.Cleanup(release)
	var enteredOnce sync.Once
	channel.input.beforeDequeue = func(sequence uint64) {
		if sequence != 1 {
			return
		}
		enteredOnce.Do(func() { close(dequeueEntered) })
		<-releaseDequeue
	}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	inputResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("blocked"), query) }()
	select {
	case <-dequeueEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("batch did not wait in the executor slot")
	}

	channel.recordEnd(ErrTerminalTargetEnded)
	var recorder *httptest.ResponseRecorder
	select {
	case recorder = <-inputResult:
	case <-time.After(3 * time.Second):
		t.Fatal("pending batch did not answer after the stream ended")
	}
	failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeTerminalTargetEnded)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("pending batch failure = %+v, want 409/connect/unknown concrete target-ended classification", failure)
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("Seal started a pending write: %v", sent)
	}
	release()

	final := readTerminalStreamFrame(t, reader)
	view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
	if view["reason"] != CodeTerminalTargetEnded {
		t.Fatalf("final stream reason = %v, want %s", view["reason"], CodeTerminalTargetEnded)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateFailed || reason != CodeTerminalTargetEnded {
		t.Fatalf("session = %q/%q, want failed/%s", state, reason, CodeTerminalTargetEnded)
	}
	if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateFailed || got.Reason != CodeTerminalTargetEnded {
		t.Fatalf("GET view = %+v, want failed/%s", got, CodeTerminalTargetEnded)
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("released pending batch wrote after Seal: %v", sent)
	}
	inputs := terminalInputAudits(ts, sessionID, 1)
	if len(inputs) != 1 || inputs[0].Result != TerminalReceiptUnknown {
		t.Fatalf("input audits = %+v, want one unknown", inputs)
	}
	ends := terminalEndAudits(ts, sessionID)
	if len(ends) != 1 || ends[0].Reason != CodeTerminalTargetEnded {
		t.Fatalf("end audits = %+v, want one %s", ends, CodeTerminalTargetEnded)
	}
}

// KOSD-TC-188 / KOSD-C-93: a normal process exit that releases an in-flight
// write settles the session closed/terminal_session_ended from the input path.
// The HTTP envelope, final stream frame, GET view and unique end audit agree
// and never report terminal_target_ended.
func TestTerminalInput__SettlesANormalExitReleasedWriteAsClosed(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newScriptedEndTerminalChannel(true)
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", terminalStreamMediaType)
	writer := &gatedTerminalStreamWriter{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(writer, request)
		close(finished)
	}()
	select {
	case <-writer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not write its first frame")
	}

	inputResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("in flight"), query) }()
	select {
	case <-channel.sendStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not reach the executor write")
	}

	channel.recordEnd(nil)
	var recorder *httptest.ResponseRecorder
	select {
	case recorder = <-inputResult:
	case <-time.After(3 * time.Second):
		t.Fatal("normal exit did not release the input")
	}
	failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("normal-exit released input = %+v, want 409/connect/unknown/requiresUserAction", failure)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("session = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
	}
	if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateClosed || got.Reason != TerminalReasonEnded {
		t.Fatalf("GET view = %+v, want closed/%s", got, TerminalReasonEnded)
	}
	inputs := terminalInputAudits(ts, sessionID, 1)
	if len(inputs) != 1 || inputs[0].Result != TerminalReceiptUnknown {
		t.Fatalf("input audits = %+v, want one unknown", inputs)
	}
	ends := terminalEndAudits(ts, sessionID)
	if len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
		t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
	}
	if closes := channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}

	close(writer.release)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after the normal exit")
	}
	frames := writer.frames(t)
	if len(frames) != 2 {
		t.Fatalf("stream frames = %d, want 2", len(frames))
	}
	requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
	last := requireTerminalStreamState(t, frames[1], sessionID, TerminalStateClosed)
	if last["reason"] != TerminalReasonEnded {
		t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
	}
	got := decodeTerminalView(t, ts.status(t, sessionID))
	if got.State != TerminalStateClosed || got.Reason != TerminalReasonEnded {
		t.Fatalf("final GET view = %+v, want closed/%s", got, TerminalReasonEnded)
	}
}

// KOSD-TC-188 / KOSD-C-90: when the input path observes a normal process exit
// first, buffered output handed over before that end is still delivered in
// order ahead of the single terminal frame.
func TestTerminalInput__DrainsBufferedOutputBeforeANormalExitTerminalFrame(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newScriptedEndTerminalChannel(true)
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", terminalStreamMediaType)
	writer := &gatedTerminalStreamWriter{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(writer, request)
		close(finished)
	}()
	select {
	case <-writer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not write its first frame")
	}

	inputResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("in flight"), query) }()
	select {
	case <-channel.sendStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not reach the executor write")
	}

	channel.emit([]byte("tail-one"))
	channel.emit([]byte("tail-two"))
	channel.recordEnd(nil)
	var recorder *httptest.ResponseRecorder
	select {
	case recorder = <-inputResult:
	case <-time.After(3 * time.Second):
		t.Fatal("normal exit did not release the input")
	}
	failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("normal-exit released input = %+v, want 409/connect/unknown/requiresUserAction", failure)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("session = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
	}
	if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateClosed || got.Reason != TerminalReasonEnded {
		t.Fatalf("GET view before stream release = %+v, want closed/%s", got, TerminalReasonEnded)
	}
	inputs := terminalInputAudits(ts, sessionID, 1)
	if len(inputs) != 1 || inputs[0].Result != TerminalReceiptUnknown {
		t.Fatalf("input audits = %+v, want one unknown", inputs)
	}
	ends := terminalEndAudits(ts, sessionID)
	if len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
		t.Fatalf("end audits = %+v, want one %s", ends, TerminalReasonEnded)
	}

	close(writer.release)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after the normal exit")
	}
	frames := writer.frames(t)
	if len(frames) != 4 {
		t.Fatalf("stream frames = %d, want connected, two tail outputs and one terminal frame: %+v", len(frames), frames)
	}
	requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
	requireStreamOutput(t, frames[1], sessionID, []byte("tail-one"))
	requireStreamOutput(t, frames[2], sessionID, []byte("tail-two"))
	last := requireTerminalStreamState(t, frames[3], sessionID, TerminalStateClosed)
	if last["reason"] != TerminalReasonEnded {
		t.Fatalf("final stream reason = %v, want %s", last["reason"], TerminalReasonEnded)
	}
	got := decodeTerminalView(t, ts.status(t, sessionID))
	if got.State != TerminalStateClosed || got.Reason != TerminalReasonEnded {
		t.Fatalf("final GET view = %+v, want closed/%s", got, TerminalReasonEnded)
	}
	if ends := terminalEndAudits(ts, sessionID); len(ends) != 1 || ends[0].Reason != TerminalReasonEnded {
		t.Fatalf("final end audits = %+v, want one %s", ends, TerminalReasonEnded)
	}
}
