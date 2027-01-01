package controlplane

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func terminalStreamQuery(target TerminalTarget) string {
	values := url.Values{}
	values.Set("targetType", target.Type)
	values.Set("targetId", target.ID)
	values.Set("targetUid", target.UID)
	values.Set("namespace", target.Namespace)
	values.Set("container", target.Container)
	return values.Encode()
}

func openTerminalStream(t *testing.T, srv *httptest.Server, sessionID, token, query, accept, origin string) (*http.Response, *bufio.Reader, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	target := srv.URL + "/api/v1/terminal/sessions/" + sessionID + "/attach"
	if query != "" {
		target += "?" + query
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, nil)
	if err != nil {
		cancel()
		t.Fatalf("new attach request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	if origin != "" {
		request.Header.Set("Origin", origin)
	}
	response, err := srv.Client().Do(request)
	if err != nil {
		cancel()
		t.Fatalf("attach stream: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = response.Body.Close()
	})
	return response, bufio.NewReader(response.Body), cancel
}

func readTerminalStreamFrame(t *testing.T, reader *bufio.Reader) map[string]any {
	t.Helper()
	type result struct {
		line string
		err  error
	}
	reads := make(chan result, 1)
	go func() {
		line, err := reader.ReadString('\n')
		reads <- result{line: line, err: err}
	}()
	select {
	case loaded := <-reads:
		if loaded.err != nil {
			t.Fatalf("read stream frame: %v", loaded.err)
		}
		if !strings.HasSuffix(loaded.line, "\n") {
			t.Fatalf("stream frame missing LF: %q", loaded.line)
		}
		var frame map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSuffix(loaded.line, "\n")), &frame); err != nil {
			t.Fatalf("decode stream frame %q: %v", loaded.line, err)
		}
		return frame
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a stream frame")
		return nil
	}
}

func requireTerminalStreamState(t *testing.T, frame map[string]any, sessionID, state string) map[string]any {
	t.Helper()
	if frame["type"] != terminalStreamTypeState || frame["sessionId"] != sessionID {
		t.Fatalf("stream frame = %v, want state for %s", frame, sessionID)
	}
	view, ok := frame["view"].(map[string]any)
	if !ok {
		t.Fatalf("state frame view = %v", frame["view"])
	}
	if view["state"] != state {
		t.Fatalf("state frame view.state = %v, want %s", view["state"], state)
	}
	if _, found := view["token"]; found {
		t.Fatalf("stream view carries a token: %v", view)
	}
	return view
}

func requireStreamOutput(t *testing.T, frame map[string]any, sessionID string, want []byte) {
	t.Helper()
	if frame["type"] != terminalStreamTypeOutput || frame["sessionId"] != sessionID {
		t.Fatalf("stream frame = %v, want output for %s", frame, sessionID)
	}
	data, err := base64.StdEncoding.DecodeString(frame["data"].(string))
	if err != nil {
		t.Fatalf("output frame data is not base64: %v", err)
	}
	if len(data) < 1 || len(data) > maximumTerminalInputBytes {
		t.Fatalf("output frame length = %d, want 1..%d", len(data), maximumTerminalInputBytes)
	}
	if string(data) != string(want) {
		t.Fatalf("output frame = %q, want %q", data, want)
	}
}

func postTerminalInputRaw(t *testing.T, ts *terminalTestServer, sessionID, token, query, body string) *httptest.ResponseRecorder {
	t.Helper()
	path := "/api/v1/terminal/sessions/" + sessionID + "/input"
	if query != "" {
		path += "?" + query
	}
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	ts.server.Handler().ServeHTTP(recorder, request)
	return recorder
}

func TestTerminalAttach__NegotiatesTheModeByAccept(t *testing.T) {
	t.Run("absent Accept selects the legacy JSON mode", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		recorder := ts.attach(t, sessionID, token, nil)
		requireTerminalOK(t, recorder, http.StatusOK)
		if contentType := recorder.Header().Get("Content-Type"); !strings.HasPrefix(contentType, terminalJSONMediaType) {
			t.Fatalf("Content-Type = %q, want JSON", contentType)
		}
		view := decodeTerminalView(t, recorder)
		if view.State != TerminalStateConnected {
			t.Fatalf("JSON attach state = %q, want connected", view.State)
		}
	})
	t.Run("application/json and wildcard select the legacy JSON mode", func(t *testing.T) {
		for _, accept := range []string{"application/json", "*/*", "application/*"} {
			t.Run(accept, func(t *testing.T) {
				ts := newTerminalTestServer()
				ts.addNode("node-a", "uid-a", true)
				sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
				recorder := ts.attach(t, sessionID, token, map[string]string{"Accept": accept})
				requireTerminalOK(t, recorder, http.StatusOK)
				if view := decodeTerminalView(t, recorder); view.State != TerminalStateConnected {
					t.Fatalf("JSON attach state = %q", view.State)
				}
			})
		}
	})
	t.Run("application/x-ndjson selects the realtime stream", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		request := nodeCreateRequest("node-a", "uid-a")
		sessionID, token, _ := ts.create(t, request, nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		response, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		if response.StatusCode != http.StatusOK {
			t.Fatalf("stream attach = %d", response.StatusCode)
		}
		if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, terminalStreamMediaType) {
			t.Fatalf("Content-Type = %q, want %s", contentType, terminalStreamMediaType)
		}
		frame := readTerminalStreamFrame(t, reader)
		view := requireTerminalStreamState(t, frame, sessionID, TerminalStateConnected)
		if view["targetId"] != "node-a" || view["executionIdentity"] != TerminalNodeIdentity {
			t.Fatalf("connected view = %v", view)
		}
		requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
		final := readTerminalStreamFrame(t, reader)
		requireTerminalStreamState(t, final, sessionID, TerminalStateClosed)
	})
	t.Run("explicit stream wins when both stream and JSON are accepted", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		response, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType+", "+terminalJSONMediaType, "")
		if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, terminalStreamMediaType) {
			t.Fatalf("Content-Type = %q, want stream", contentType)
		}
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
		requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateClosed)
	})
	t.Run("unsupported Accept is 406 and leaves the session untouched", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		recorder := ts.attach(t, sessionID, token, map[string]string{"Accept": "text/plain"})
		if recorder.Code != http.StatusNotAcceptable {
			t.Fatalf("status = %d, want 406 (body %s)", recorder.Code, recorder.Body.String())
		}
		failure := decodeTerminalError(t, recorder)
		if failure.Code != CodeInvalidRequest || failure.Stage != StageValidate || !failure.RequiresUserAction || failure.Retryable || failure.SideEffects != SideEffectsNone {
			t.Fatalf("406 failure = %+v", failure)
		}
		session := ts.session(t, sessionID)
		if state, _ := ts.sessionState(session); state != TerminalStateConnecting {
			t.Fatalf("session state = %q, want connecting", state)
		}
		session.mu.Lock()
		mode := session.mode
		session.mu.Unlock()
		if mode != "" || len(ts.executor.opened()) != 0 {
			t.Fatalf("unsupported Accept changed the session: mode=%q opens=%d", mode, len(ts.executor.opened()))
		}
		requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	})
}

func TestTerminalAttach__LocksTheFirstSuccessfulMode(t *testing.T) {
	t.Run("a JSON session refuses stream mode and allows repeated JSON attach", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil, map[string]string{
			"Authorization": "Bearer " + token, "Accept": terminalStreamMediaType,
		})
		requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
		requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
		if opens := len(ts.executor.opened()); opens != 1 {
			t.Fatalf("executor opens = %d, want 1", opens)
		}
	})
	t.Run("a stream session refuses a second stream or JSON attach without replacing its stream", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
		second := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil, map[string]string{
			"Authorization": "Bearer " + token, "Accept": terminalStreamMediaType,
		})
		requireTerminalFailure(t, second, http.StatusConflict, CodeConflict)
		jsonRepeat := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil, map[string]string{
			"Authorization": "Bearer " + token, "Accept": terminalJSONMediaType,
		})
		requireTerminalFailure(t, jsonRepeat, http.StatusConflict, CodeConflict)
		requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateClosed)
		if opens := len(ts.executor.opened()); opens != 1 {
			t.Fatalf("executor opens = %d, want 1", opens)
		}
	})
}

func TestTerminalStream__CarriesOutputAndTheTerminalFrame(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	ts.channel.receipt.Output = []byte("A")
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	recorder := ts.input(t, sessionID, token, 1, []byte("id\n"), query, nil)
	requireTerminalOK(t, recorder, http.StatusOK)
	var receipt map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &receipt); err != nil {
		t.Fatalf("decode input answer: %v", err)
	}
	if _, found := receipt["output"]; found {
		t.Fatalf("stream input receipt carries output: %v", receipt)
	}
	requireStreamOutput(t, readTerminalStreamFrame(t, reader), sessionID, []byte("A"))

	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	final := readTerminalStreamFrame(t, reader)
	view := requireTerminalStreamState(t, final, sessionID, TerminalStateClosed)
	if view["reason"] != TerminalReasonEnded {
		t.Fatalf("terminal reason = %v, want %s", view["reason"], TerminalReasonEnded)
	}
	if _, found := final["error"]; found {
		t.Fatalf("closed terminal frame carries an error: %v", final)
	}
	if closes := ts.channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}
	ends := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			ends++
		}
	}
	if ends != 1 {
		t.Fatalf("end audits = %d, want 1", ends)
	}
}

func TestTerminalStream__ClosesTheChannelOnAKnownExecutorFailure(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newStreamingTerminalChannel()
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	channel.finish(errors.Join(ErrTerminalExecutorUnavailable, errors.New("exec stream broke")))
	final := readTerminalStreamFrame(t, reader)
	view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
	if view["reason"] != CodeTerminalExecutorUnavailable {
		t.Fatalf("failed view reason = %v, want %s", view["reason"], CodeTerminalExecutorUnavailable)
	}
	if closes := channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}
	ends := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			ends++
		}
	}
	if ends != 1 {
		t.Fatalf("end audits = %d, want 1", ends)
	}
}

func TestTerminalStream__ForwardsContinuousExecutorOutput(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newStreamingTerminalChannel()
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	channel.emit([]byte("banner\n"))
	requireStreamOutput(t, readTerminalStreamFrame(t, reader), sessionID, []byte("banner\n"))
	large := []byte(strings.Repeat("x", maximumTerminalInputBytes+1))
	channel.emit(large)
	first := readTerminalStreamFrame(t, reader)
	second := readTerminalStreamFrame(t, reader)
	var joined []byte
	for _, frame := range []map[string]any{first, second} {
		if frame["type"] != terminalStreamTypeOutput {
			t.Fatalf("split output frame = %v", frame)
		}
		part, err := base64.StdEncoding.DecodeString(frame["data"].(string))
		if err != nil || len(part) < 1 || len(part) > maximumTerminalInputBytes {
			t.Fatalf("split output part invalid: len=%d err=%v", len(part), err)
		}
		joined = append(joined, part...)
	}
	if string(joined) != string(large) {
		t.Fatalf("split output = %d bytes, want %d", len(joined), len(large))
	}

	channel.finish(nil)
	final := readTerminalStreamFrame(t, reader)
	view := requireTerminalStreamState(t, final, sessionID, TerminalStateClosed)
	if view["reason"] != TerminalReasonEnded {
		t.Fatalf("executor-exit terminal reason = %v, want %s", view["reason"], TerminalReasonEnded)
	}
}

func TestTerminalStream__CarriesAFailedTerminalFrameWithItsError(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
	ts.console.setSession("owner", "Member", "console-owner")
	recorder := ts.input(t, sessionID, token, 1, []byte("id\n"), query, nil)
	requireTerminalFailure(t, recorder, http.StatusForbidden, CodeTerminalTargetUnavailable)
	final := readTerminalStreamFrame(t, reader)
	view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
	if view["reason"] != CodeTerminalTargetUnavailable {
		t.Fatalf("failed view reason = %v, want %s", view["reason"], CodeTerminalTargetUnavailable)
	}
	failure, ok := final["error"].(map[string]any)
	if !ok {
		t.Fatalf("failed terminal frame lacks error: %v", final)
	}
	if failure["code"] != CodeTerminalTargetUnavailable || failure["retryable"] != false || failure["sideEffects"] != string(SideEffectsNone) {
		t.Fatalf("failed terminal frame error = %v", failure)
	}
	if view["usage"].(map[string]any)["account"] != float64(0) || view["usage"].(map[string]any)["target"] != float64(0) {
		t.Fatalf("failed terminal usage = %v, want 0/0", view["usage"])
	}
}

func TestTerminalStream__HeartbeatsWithoutChangingIdle(t *testing.T) {
	if TerminalStreamHeartbeatInterval > 15*time.Second || TerminalStreamTimeout != 45*time.Second {
		t.Fatalf("stream bounds = %s/%s, want heartbeat within 15s and timeout 45s", TerminalStreamHeartbeatInterval, TerminalStreamTimeout)
	}
	ts := newTerminalTestServer()
	ts.server.terminal.streamHeartbeat = 25 * time.Millisecond
	ts.addNode("node-a", "uid-a", true)
	session, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	_, reader, _ := openTerminalStream(t, srv, session, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), session, TerminalStateConnected)
	stored := ts.session(t, session)
	stored.mu.Lock()
	lastActive := stored.lastActive
	stored.mu.Unlock()
	previous := time.Now()
	for range 3 {
		frame := readTerminalStreamFrame(t, reader)
		arrived := time.Now()
		if frame["type"] != terminalStreamTypeHeartbeat || frame["sessionId"] != session {
			t.Fatalf("heartbeat frame = %v", frame)
		}
		if len(frame) != 2 {
			t.Fatalf("heartbeat frame carries extra payload: %v", frame)
		}
		if arrived.Sub(previous) > 500*time.Millisecond {
			t.Fatalf("heartbeat gap = %s, want a short configured interval", arrived.Sub(previous))
		}
		previous = arrived
	}
	stored.mu.Lock()
	after := stored.lastActive
	stored.mu.Unlock()
	if !after.Equal(lastActive) {
		t.Fatalf("heartbeats changed lastActive from %s to %s", lastActive, after)
	}
}

func TestTerminalStream__ConnectionLostOnDisconnectAndUnwritableFrame(t *testing.T) {
	t.Run("client disconnect settles connection lost", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, cancel := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
		cancel()
		deadline := time.Now().Add(3 * time.Second)
		for {
			state, reason := ts.sessionState(ts.session(t, sessionID))
			if state == TerminalStateClosed && reason == TerminalReasonConnectionLost {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("session = %q/%q, want closed/%s", state, reason, TerminalReasonConnectionLost)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	t.Run("a frame that cannot be written for the timeout settles connection lost", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.server.terminal.streamHeartbeat = 20 * time.Millisecond
		ts.server.terminal.streamWriteTimeout = 80 * time.Millisecond
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Accept", terminalStreamMediaType)
		writer := &blockingTerminalStreamWriter{header: http.Header{}}
		finished := make(chan struct{})
		go func() {
			ts.server.Handler().ServeHTTP(writer, request)
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("stream handler did not settle after its write timeout")
		}
		state, reason := ts.sessionState(ts.session(t, sessionID))
		if state != TerminalStateClosed || reason != TerminalReasonConnectionLost {
			t.Fatalf("session = %q/%q, want closed/%s", state, reason, TerminalReasonConnectionLost)
		}
	})
}

func TestTerminalStream__ChecksQueryBindingAndInputRules(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	target := TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"}
	validQuery := terminalStreamQuery(target)
	parsedValid := mustQuery(t, validQuery)
	missingContainer := url.Values{}
	for _, key := range []string{"targetType", "targetId", "targetUid", "namespace"} {
		missingContainer.Set(key, parsedValid.Get(key))
	}
	missingQuery := missingContainer.Encode()
	mismatch := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-other"})
	missingResponse := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+missingQuery, nil, map[string]string{
		"Authorization": "Bearer " + token, "Accept": terminalStreamMediaType,
	})
	requireTerminalFailure(t, missingResponse, http.StatusForbidden, CodeTerminalForbidden)
	session := ts.session(t, sessionID)
	if state, _ := ts.sessionState(session); state != TerminalStateConnecting {
		t.Fatalf("stream attach with missing binding changed state: %q", state)
	}

	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, validQuery, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), missingQuery, nil), http.StatusForbidden, CodeTerminalForbidden)
	requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), mismatch, nil), http.StatusForbidden, CodeTerminalForbidden)
	if sends := ts.sends(); sends != 0 {
		t.Fatalf("stream binding mismatch sent %d batches", sends)
	}
	requireTerminalOK(t, ts.input(t, sessionID, token, 1, []byte("x"), validQuery, nil), http.StatusOK)
	if sends := ts.sends(); sends != 1 {
		t.Fatalf("valid stream input sent %d batches, want 1", sends)
	}

	requireTerminalFailure(t, postTerminalInputRaw(t, ts, sessionID, token, validQuery, `{"sequence":3,"data":"eA=="}`), http.StatusBadRequest, CodeInvalidField)
	requireTerminalFailure(t, postTerminalInputRaw(t, ts, sessionID, token, validQuery, `not json`), http.StatusBadRequest, CodeInvalidRequest)
	requireTerminalFailure(t, postTerminalInputRaw(t, ts, sessionID, token, validQuery, `{"sequence":1.5,"data":"eA=="}`), http.StatusBadRequest, CodeInvalidField)
	requireTerminalFailure(t, postTerminalInputRaw(t, ts, sessionID, token, validQuery, `{"sequence":9007199254740992,"data":"eA=="}`), http.StatusBadRequest, CodeInvalidField)
	requireTerminalFailure(t, postTerminalInputRaw(t, ts, sessionID, token, validQuery, `{"sequence":1,"data":"eA==","extra":true}`), http.StatusBadRequest, CodeInvalidRequest)
	duplicate := ts.input(t, sessionID, token, 1, []byte("y"), validQuery, nil)
	requireTerminalOK(t, duplicate, http.StatusOK)
	if receipt := decodeTerminalInput(t, duplicate); !receipt.Duplicate || receipt.Result != TerminalReceiptAccepted {
		t.Fatalf("duplicate stream input receipt = %+v", receipt)
	}
	if sends := ts.sends(); sends != 1 {
		t.Fatalf("duplicate batch reached executor: %d sends", sends)
	}
	requireTerminalOK(t, ts.input(t, sessionID, token, 2, []byte("z"), validQuery, nil), http.StatusOK)
	if sends := ts.sends(); sends != 2 {
		t.Fatalf("stream sequence 2 sent %d total batches, want 2", sends)
	}
}

func TestTerminalStream__RenewalKeepsTheStreamAndRejectsTheOldToken(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	renewed := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/renew", nil, nil)
	requireTerminalOK(t, renewed, http.StatusOK)
	newToken := decodeTerminalCreate(t, renewed).Token
	if newToken == "" || newToken == token {
		t.Fatalf("renewed token = %q, want a fresh token", newToken)
	}
	requireTerminalFailure(t, ts.input(t, sessionID, token, 1, []byte("x"), query, nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)
	requireTerminalOK(t, ts.input(t, sessionID, newToken, 1, []byte("x"), query, nil), http.StatusOK)
	requireStreamOutput(t, readTerminalStreamFrame(t, reader), sessionID, []byte("ok"))
	if opens := len(ts.executor.opened()); opens != 1 {
		t.Fatalf("renewal rebuilt the stream: executor opens = %d", opens)
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateClosed)
}

func TestTerminalInput__JSONModeAcceptsSkippedSequences(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	ts.channel.receipt.Output = nil
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	requireTerminalOK(t, ts.input(t, sessionID, token, 5, []byte("x"), "", nil), http.StatusOK)
	duplicate := ts.input(t, sessionID, token, 5, []byte("y"), "", nil)
	requireTerminalOK(t, duplicate, http.StatusOK)
	if receipt := decodeTerminalInput(t, duplicate); !receipt.Duplicate || receipt.Result != TerminalReceiptAccepted {
		t.Fatalf("JSON duplicate receipt = %+v", receipt)
	}
	if sends := ts.sends(); sends != 1 {
		t.Fatalf("JSON skipped sequence sent %d batches, want 1", sends)
	}
}

func mustQuery(t *testing.T, raw string) url.Values {
	t.Helper()
	values, err := url.ParseQuery(raw)
	if err != nil {
		t.Fatalf("parse query %q: %v", raw, err)
	}
	return values
}

func (ts *terminalTestServer) sends() int {
	return len(ts.channel.sent())
}

// streamingTerminalChannel is a channel that delivers output continuously and
// reports its own end.
type streamingTerminalChannel struct {
	mu      sync.Mutex
	input   terminalTestChannelCore
	output  chan []byte
	ended   chan struct{}
	endErr  error
	endOnce sync.Once
	sends   int
	closes  int
}

// blockingOutputTerminalChannel blocks the stream activation so a test can
// settle the session before the attach makes its mode decision.
type blockingOutputTerminalChannel struct {
	*streamingTerminalChannel
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingOutputTerminalChannel) Output() <-chan []byte {
	c.once.Do(func() {
		close(c.started)
		<-c.release
	})
	return c.streamingTerminalChannel.Output()
}

func newStreamingTerminalChannel() *streamingTerminalChannel {
	return &streamingTerminalChannel{
		output: make(chan []byte, 8),
		ended:  make(chan struct{}),
	}
}

func (c *streamingTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *streamingTerminalChannel) Seal() { c.input.seal() }

func (c *streamingTerminalChannel) send(_ uint64, _ []byte) (TerminalReceipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sends++
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *streamingTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	c.mu.Lock()
	c.closes++
	c.mu.Unlock()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *streamingTerminalChannel) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

func (c *streamingTerminalChannel) Output() <-chan []byte { return c.output }

func (c *streamingTerminalChannel) Ended() <-chan struct{} { return c.ended }

func (c *streamingTerminalChannel) EndError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.endErr
}

func (c *streamingTerminalChannel) emit(data []byte) {
	c.output <- append([]byte(nil), data...)
}

func (c *streamingTerminalChannel) finish(err error) {
	c.endOnce.Do(func() {
		c.mu.Lock()
		c.endErr = err
		c.mu.Unlock()
		close(c.ended)
	})
}

// blockingTerminalStreamWriter lets the first frame through and blocks every
// later write until its write deadline.
type blockingTerminalStreamWriter struct {
	header   http.Header
	mu       sync.Mutex
	writes   int
	deadline time.Time
}

func (w *blockingTerminalStreamWriter) Header() http.Header { return w.header }

func (w *blockingTerminalStreamWriter) WriteHeader(int) {}

func (w *blockingTerminalStreamWriter) Write(payload []byte) (int, error) {
	w.mu.Lock()
	w.writes++
	write := w.writes
	deadline := w.deadline
	w.mu.Unlock()
	if write == 1 {
		return len(payload), nil
	}
	wait := time.Until(deadline)
	if wait <= 0 {
		return 0, os.ErrDeadlineExceeded
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	<-timer.C
	return 0, os.ErrDeadlineExceeded
}

func (w *blockingTerminalStreamWriter) SetWriteDeadline(deadline time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadline = deadline
	return nil
}

func (w *blockingTerminalStreamWriter) Flush() {}

// gatedTerminalStreamWriter blocks its first write so a test can settle or
// close a session before the initial state frame reaches the wire.
type gatedTerminalStreamWriter struct {
	header  http.Header
	mu      sync.Mutex
	writes  int
	started chan struct{}
	release chan struct{}
	buffer  bytes.Buffer
}

func (w *gatedTerminalStreamWriter) Header() http.Header { return w.header }

func (w *gatedTerminalStreamWriter) WriteHeader(int) {}

func (w *gatedTerminalStreamWriter) Write(payload []byte) (int, error) {
	w.mu.Lock()
	w.writes++
	write := w.writes
	w.mu.Unlock()
	if write == 1 {
		close(w.started)
		<-w.release
	}
	w.mu.Lock()
	w.buffer.Write(payload)
	w.mu.Unlock()
	return len(payload), nil
}

func (w *gatedTerminalStreamWriter) SetWriteDeadline(time.Time) error { return nil }

func (w *gatedTerminalStreamWriter) Flush() {}

func (w *gatedTerminalStreamWriter) frames(t *testing.T) []map[string]any {
	t.Helper()
	w.mu.Lock()
	raw := strings.TrimSpace(w.buffer.String())
	w.mu.Unlock()
	if raw == "" {
		return nil
	}
	var frames []map[string]any
	for _, line := range strings.Split(raw, "\n") {
		var frame map[string]any
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("decode stream frame %q: %v", line, err)
		}
		frames = append(frames, frame)
	}
	return frames
}

// blockingTerminalConsole blocks the first console liveness check it sees so a
// test can attach the stream between an input's early snapshot and admission.
type blockingTerminalConsole struct {
	inner   *fakeTerminalConsole
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (c *blockingTerminalConsole) Session(ctx context.Context) (TerminalSession, bool) {
	return c.inner.Session(ctx)
}

func (c *blockingTerminalConsole) Alive(ctx context.Context, hash string) (TerminalSession, bool, error) {
	c.mu.Lock()
	block := c.armed
	if block {
		c.armed = false
	}
	c.mu.Unlock()
	if block {
		close(c.entered)
		<-c.release
	}
	return c.inner.Alive(ctx, hash)
}

func (c *blockingTerminalConsole) WithSession(ctx context.Context, session TerminalSession) context.Context {
	return c.inner.WithSession(ctx, session)
}

// orderedTerminalChannel blocks its first sequence so a test can observe a
// later sequence waiting instead of overtaking it.
type orderedTerminalChannel struct {
	mu           sync.Mutex
	input        terminalTestChannelCore
	firstStarted chan struct{}
	releaseFirst chan struct{}
	sends        []uint64
}

func (c *orderedTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *orderedTerminalChannel) Seal() { c.input.seal() }

func (c *orderedTerminalChannel) send(sequence uint64, _ []byte) (TerminalReceipt, error) {
	if sequence == 1 {
		close(c.firstStarted)
		<-c.releaseFirst
	}
	c.mu.Lock()
	c.sends = append(c.sends, sequence)
	c.mu.Unlock()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *orderedTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *orderedTerminalChannel) sent() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.sends...)
}

// KOSD-TC-188 / KOSD-C-90: output and heartbeats re-check the login, target and
// authorization without a new request; a confirmed or temporary loss stops the
// stream before it delivers another byte.
func TestTerminalStream__RevalidatesWithoutANewRequest(t *testing.T) {
	t.Run("revoked output is not delivered", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		channel := newStreamingTerminalChannel()
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

		ts.console.setSession("owner", "Member", "console-owner")
		channel.emit([]byte("secret"))
		final := readTerminalStreamFrame(t, reader)
		view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
		if view["reason"] != CodeTerminalTargetUnavailable {
			t.Fatalf("failed reason = %v, want %s", view["reason"], CodeTerminalTargetUnavailable)
		}
		if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateFailed || got.Reason != CodeTerminalTargetUnavailable {
			t.Fatalf("view = %+v, want failed/%s", got, CodeTerminalTargetUnavailable)
		}
	})

	t.Run("a heartbeat rechecks and does not keep streaming", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.server.terminal.streamHeartbeat = 30 * time.Millisecond
		ts.addNode("node-a", "uid-a", true)
		channel := newStreamingTerminalChannel()
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		ts.console.setSession("owner", "Member", "console-owner")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
		final := readTerminalStreamFrame(t, reader)
		view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
		if view["reason"] != CodeTerminalTargetUnavailable {
			t.Fatalf("heartbeat revalidation reason = %v, want %s", view["reason"], CodeTerminalTargetUnavailable)
		}
	})

	t.Run("a replaced target stops output", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		channel := newStreamingTerminalChannel()
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

		ts.source.objects = nil
		ts.addNode("node-a", "uid-new", true)
		channel.emit([]byte("secret"))
		final := readTerminalStreamFrame(t, reader)
		view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
		if view["reason"] != CodeTerminalTargetEnded {
			t.Fatalf("replaced target reason = %v, want %s", view["reason"], CodeTerminalTargetEnded)
		}
	})

	t.Run("a temporary verification failure stops output", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		channel := newStreamingTerminalChannel()
		ts.executor.channel = channel
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		srv := httptest.NewServer(ts.server.Handler())
		t.Cleanup(srv.Close)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
		requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

		ts.console.failRecheck("console-owner")
		channel.emit([]byte("secret"))
		final := readTerminalStreamFrame(t, reader)
		view := requireTerminalStreamState(t, final, sessionID, TerminalStateClosed)
		if view["reason"] != TerminalReasonConnectionLost {
			t.Fatalf("transient failure reason = %v, want %s", view["reason"], TerminalReasonConnectionLost)
		}
		if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateClosed || got.Reason != TerminalReasonConnectionLost {
			t.Fatalf("view = %+v, want closed/%s", got, TerminalReasonConnectionLost)
		}
	})
}

// KOSD-TC-188 / KOSD-C-90: attach checks the five bindings before negotiating
// Accept or running authorization that could settle the original stream.
func TestTerminalAttach__ChecksBindingBeforeNegotiationAndAuthorization(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newStreamingTerminalChannel()
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	valid := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	mismatch := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-other"})
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, valid, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	requireTerminalFailure(t, ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+mismatch, nil, map[string]string{
		"Authorization": "Bearer " + token, "Accept": "text/plain",
	}), http.StatusForbidden, CodeTerminalForbidden)

	ts.console.setSession("owner", "Member", "console-owner")
	requireTerminalFailure(t, ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+mismatch, nil, map[string]string{
		"Authorization": "Bearer " + token, "Accept": terminalStreamMediaType,
	}), http.StatusForbidden, CodeTerminalForbidden)
	if state, _ := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateConnected {
		t.Fatalf("a mismatched attach settled the original stream: %q", state)
	}

	ts.console.setSession("owner", "Owner", "console-owner")
	requireTerminalFailure(t, ts.request(t, http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+valid, nil, map[string]string{
		"Authorization": "Bearer " + token, "Accept": "text/plain",
	}), http.StatusNotAcceptable, CodeInvalidRequest)
	if state, _ := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateConnected {
		t.Fatalf("an unsupported Accept settled the original stream: %q", state)
	}

	channel.emit([]byte("still"))
	requireStreamOutput(t, readTerminalStreamFrame(t, reader), sessionID, []byte("still"))
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateClosed)
}

// KOSD-TC-188 / KOSD-C-90: input decides its mode under the admission lock; a
// stream attach that interleaved before admission makes the missing binding a
// 403 and a skipped sequence a 400, both with zero delivery.
func TestTerminalInput__UsesTheModeLockedBeforeAdmission(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	gate := &blockingTerminalConsole{inner: ts.console, entered: make(chan struct{}), release: make(chan struct{})}
	ts.server.terminal.config.Console = gate
	gate.mu.Lock()
	gate.armed = true
	gate.mu.Unlock()

	inputResult := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		inputResult <- terminalInputResponder(ts, sessionID, token, 1, []byte("x"), "")
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not reach its early console check")
	}

	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	srv := httptest.NewServer(ts.server.Handler())
	t.Cleanup(srv.Close)
	_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
	requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

	close(gate.release)
	var recorder *httptest.ResponseRecorder
	select {
	case recorder = <-inputResult:
	case <-time.After(3 * time.Second):
		t.Fatal("input did not resume after the stream locked")
	}
	requireTerminalFailure(t, recorder, http.StatusForbidden, CodeTerminalForbidden)
	if sends := ts.sends(); sends != 0 {
		t.Fatalf("a stream-locked input without binding sent %d batches", sends)
	}

	requireTerminalFailure(t, ts.input(t, sessionID, token, 3, []byte("x"), query, nil), http.StatusBadRequest, CodeInvalidField)
	if sends := ts.sends(); sends != 0 {
		t.Fatalf("a skipped stream sequence sent %d batches", sends)
	}
	accepted := ts.input(t, sessionID, token, 1, []byte("x"), query, nil)
	requireTerminalOK(t, accepted, http.StatusOK)
	var receipt map[string]any
	if err := json.Unmarshal(accepted.Body.Bytes(), &receipt); err != nil {
		t.Fatalf("decode stream input receipt: %v", err)
	}
	if _, found := receipt["output"]; found {
		t.Fatalf("a stream input receipt carried output: %v", receipt)
	}
	requireStreamOutput(t, readTerminalStreamFrame(t, reader), sessionID, []byte("ok"))
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
}

// KOSD-TC-188 / KOSD-C-90: a termination racing the first stream frame still
// produces a tokenless connected frame first and exactly one matching terminal
// frame.
func TestTerminalStream__KeepsTheFirstFrameConnectedThroughATerminationRace(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newStreamingTerminalChannel()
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
		t.Fatal("stream did not start")
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	close(writer.release)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after termination")
	}
	frames := writer.frames(t)
	if len(frames) != 2 {
		t.Fatalf("frames = %v, want connected then terminal", frames)
	}
	first := requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
	if _, found := frames[0]["token"]; found {
		t.Fatalf("first frame carries a token: %v", frames[0])
	}
	if _, found := first["token"]; found {
		t.Fatalf("first view carries a token: %v", first)
	}
	last := requireTerminalStreamState(t, frames[1], sessionID, TerminalStateClosed)
	if last["reason"] != TerminalReasonEnded {
		t.Fatalf("terminal reason = %v, want %s", last["reason"], TerminalReasonEnded)
	}
	if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != last["state"] || got.Reason != last["reason"] {
		t.Fatalf("GET view = %+v, terminal frame = %v", got, last)
	}
}

// KOSD-TC-188 / KOSD-C-90: when the session settles before the attach makes its
// mode decision, the attach does not report a successful stream at all.
func TestTerminalAttach__RefusesWhenTheSessionSettlesBeforeTheModeDecision(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &blockingOutputTerminalChannel{
		streamingTerminalChannel: newStreamingTerminalChannel(),
		started:                  make(chan struct{}),
		release:                  make(chan struct{}),
	}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/"+sessionID+"/attach?"+query, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", terminalStreamMediaType)
	recorder := httptest.NewRecorder()
	finished := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(recorder, request)
		close(finished)
	}()
	select {
	case <-channel.started:
	case <-time.After(3 * time.Second):
		t.Fatal("attach did not reach stream activation")
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	close(channel.release)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("attach did not finish after the session settled")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("attach after settlement = %d %s, want 401", recorder.Code, recorder.Body.String())
	}
	if contentType := recorder.Header().Get("Content-Type"); strings.HasPrefix(contentType, terminalStreamMediaType) {
		t.Fatalf("settled attach returned a stream response: %q", contentType)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("session = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
	}
}

// KOSD-TC-188 / KOSD-C-90: output handed over before the executor's normal end
// is delivered in order before the single terminal frame.
func TestTerminalStream__DrainsDeliveredOutputBeforeTheTerminalFrame(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newStreamingTerminalChannel()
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
		t.Fatal("stream did not start")
	}
	chunks := make([]string, 8)
	for index := range chunks {
		chunks[index] = "chunk-" + string(rune('a'+index))
		channel.emit([]byte(chunks[index]))
	}
	channel.finish(nil)
	close(writer.release)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish after the executor ended")
	}
	frames := writer.frames(t)
	if len(frames) != len(chunks)+2 {
		t.Fatalf("frames = %d, want %d output frames and one terminal frame", len(frames), len(chunks)+1)
	}
	requireTerminalStreamState(t, frames[0], sessionID, TerminalStateConnected)
	for index, want := range chunks {
		requireStreamOutput(t, frames[index+1], sessionID, []byte(want))
	}
	final := frames[len(frames)-1]
	view := requireTerminalStreamState(t, final, sessionID, TerminalStateClosed)
	if view["reason"] != TerminalReasonEnded {
		t.Fatalf("terminal reason = %v, want %s", view["reason"], TerminalReasonEnded)
	}
}

// KOSD-TC-188 / KOSD-C-92: concurrent distinct sequences reach the executor in
// claim order, while an in-flight duplicate answers unknown without resending.
func TestTerminalInput__DeliversConcurrentSequencesInClaimOrder(t *testing.T) {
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
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), query)
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		session := ts.session(t, sessionID)
		session.mu.Lock()
		next, pending := session.nextSequence, session.pending[2]
		session.mu.Unlock()
		if next == 2 && pending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sequence 2 was not admitted while sequence 1 was in flight (next=%d pending=%v)", next, pending)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("sequence 2 overtook sequence 1: %v", sent)
	}
	duplicate := terminalInputResponder(ts, sessionID, token, 1, []byte("again"), query)
	requireTerminalOK(t, duplicate, http.StatusOK)
	if response := decodeTerminalInput(t, duplicate); !response.Duplicate || response.Result != TerminalReceiptUnknown {
		t.Fatalf("in-flight duplicate = %+v", response)
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("an in-flight duplicate resent the batch: %v", sent)
	}

	close(channel.releaseFirst)
	for _, result := range []chan *httptest.ResponseRecorder{first, second} {
		var recorder *httptest.ResponseRecorder
		select {
		case recorder = <-result:
		case <-time.After(3 * time.Second):
			t.Fatal("input did not finish after sequence 1 was released")
		}
		requireTerminalOK(t, recorder, http.StatusOK)
		if response := decodeTerminalInput(t, recorder); response.Result != TerminalReceiptAccepted || response.Duplicate {
			t.Fatalf("ordered input response = %+v", response)
		}
	}
	if sent := channel.sent(); len(sent) != 2 || sent[0] != 1 || sent[1] != 2 {
		t.Fatalf("executor send order = %v, want [1 2]", sent)
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
}

// KOSD-TC-188 / KOSD-C-92: canceling a request that waits behind a predecessor
// must not release its successors early, must not roll the stream sequence
// back into an unfillable gap, and must not allow the canceled sequence to be
// sent later by a retry.
func waitForTerminalNextSequence(t *testing.T, ts *terminalTestServer, sessionID string, sequence uint64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		session := ts.session(t, sessionID)
		session.mu.Lock()
		next, pending := session.nextSequence, session.pending[sequence]
		session.mu.Unlock()
		if next == sequence && pending {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("sequence %d was not admitted (next=%d pending=%v)", sequence, next, pending)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// KOSD-TC-188 / KOSD-C-92: a stream sequence canceled before handoff was never
// delivered, so it must not consume the sequence or record an unknown
// receipt: the same sequence can be submitted again, a later sequence cannot
// skip past it, and once delivered a duplicate sequence is still not resent.
func TestTerminalInput__CancellationBeforeHandoffAllowsResubmission(t *testing.T) {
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
	cancel()
	var canceledRecorder *httptest.ResponseRecorder
	select {
	case canceledRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled input did not answer")
	}
	failure := requireTerminalFailure(t, canceledRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("canceled input failure = %+v", failure)
	}
	session := ts.session(t, sessionID)
	session.mu.Lock()
	next, pending := session.nextSequence, session.pending[2]
	_, receiptRecorded := session.receipts[2]
	session.mu.Unlock()
	if next != 1 || pending || receiptRecorded {
		t.Fatalf("after cancel next=%d pending=%v receiptRecorded=%v, want next=1 pending=false receipt=false", next, pending, receiptRecorded)
	}

	// The canceled sequence was never delivered, so the next stream sequence
	// cannot skip past it.
	skipped := terminalInputResponder(ts, sessionID, token, 3, []byte("three"), query)
	requireTerminalFailure(t, skipped, http.StatusBadRequest, CodeInvalidField)

	// Resubmitting the canceled sequence is allowed and stays ordered behind
	// the predecessor still in flight.
	resubmitted := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		resubmitted <- terminalInputResponder(ts, sessionID, token, 2, []byte("two-again"), query)
	}()
	waitForTerminalPending(t, ts, sessionID, 2)
	third := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		third <- terminalInputResponder(ts, sessionID, token, 3, []byte("three"), query)
	}()
	waitForTerminalPending(t, ts, sessionID, 3)
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("canceled sequence released its successor before the predecessor finished: %v", sent)
	}

	close(channel.releaseFirst)
	for _, result := range []chan *httptest.ResponseRecorder{first, resubmitted, third} {
		var recorder *httptest.ResponseRecorder
		select {
		case recorder = <-result:
		case <-time.After(3 * time.Second):
			t.Fatal("input did not finish after sequence 1 was released")
		}
		requireTerminalOK(t, recorder, http.StatusOK)
		if response := decodeTerminalInput(t, recorder); response.Result != TerminalReceiptAccepted || response.Duplicate {
			t.Fatalf("ordered input response = %+v", response)
		}
	}
	if sent := channel.sent(); len(sent) != 3 || sent[0] != 1 || sent[1] != 2 || sent[2] != 3 {
		t.Fatalf("executor send order = %v, want [1 2 3]", sent)
	}

	// Once delivered, the sequence is occupied: a repeat is a duplicate and
	// never reaches the executor again.
	duplicate := terminalInputResponder(ts, sessionID, token, 2, []byte("two-again"), query)
	requireTerminalOK(t, duplicate, http.StatusOK)
	if response := decodeTerminalInput(t, duplicate); !response.Duplicate || response.Result != TerminalReceiptAccepted {
		t.Fatalf("delivered sequence repeat = %+v, want duplicate accepted", response)
	}
	if sent := channel.sent(); len(sent) != 3 {
		t.Fatalf("duplicate sequence reached the executor: %v", sent)
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
}

// KOSD-TC-188 / KOSD-C-92: when a canceled sequence already has a queued
// successor, the successor stays blocked behind the vacant slot until the
// sequence is resubmitted; it never overtakes or is delivered out of order.
func TestTerminalInput__CanceledSequenceBlocksItsQueuedSuccessorUntilResubmitted(t *testing.T) {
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
	cancel()
	select {
	case recorder := <-second:
		failure := requireTerminalFailure(t, recorder, http.StatusConflict, CodeConflict)
		if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
			t.Fatalf("canceled input failure = %+v, want 409/connect/none", failure)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled input did not answer")
	}
	session := ts.session(t, sessionID)
	session.mu.Lock()
	next, pending3 := session.nextSequence, session.pending[3]
	_, pending2 := session.pending[2]
	_, receipt2 := session.receipts[2]
	_, vacant2 := session.vacantInputs[2]
	session.mu.Unlock()
	if next != 3 || !pending3 || pending2 || receipt2 || !vacant2 {
		t.Fatalf("after cancel next=%d pending2=%v pending3=%v receipt2=%v vacant2=%v, want next=3 pending3=true pending2=false receipt2=false vacant2=true",
			next, pending2, pending3, receipt2, vacant2)
	}
	close(channel.releaseFirst)
	select {
	case recorder := <-first:
		requireTerminalOK(t, recorder, http.StatusOK)
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not finish after release")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if sent := channel.sent(); len(sent) == 1 && sent[0] == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("executor sends = %v, want [1] before resubmission", channel.sent())
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case recorder := <-third:
		t.Fatalf("queued successor overtook the canceled sequence: %+v", decodeTerminalInput(t, recorder))
	case <-time.After(100 * time.Millisecond):
	}

	resubmitted := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		resubmitted <- terminalInputResponder(ts, sessionID, token, 2, []byte("two-again"), query)
	}()
	for _, result := range []chan *httptest.ResponseRecorder{resubmitted, third} {
		var recorder *httptest.ResponseRecorder
		select {
		case recorder = <-result:
		case <-time.After(3 * time.Second):
			t.Fatal("resubmitted sequence or its successor did not finish")
		}
		requireTerminalOK(t, recorder, http.StatusOK)
		if response := decodeTerminalInput(t, recorder); response.Result != TerminalReceiptAccepted || response.Duplicate {
			t.Fatalf("ordered input response = %+v", response)
		}
	}
	if sent := channel.sent(); len(sent) != 3 || sent[0] != 1 || sent[1] != 2 || sent[2] != 3 {
		t.Fatalf("executor send order = %v, want [1 2 3]", sent)
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
}

// KOSD-TC-188 / KOSD-C-92: a batch queued behind another send is rechecked
// before delivery; once the session has settled it receives a no-side-effect
// conflict and never reaches the executor.
func TestTerminalInput__RefusesAQueuedBatchAfterTheSessionSettles(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), "")
	}()
	select {
	case <-channel.firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not reach the executor")
	}
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), "")
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		session := ts.session(t, sessionID)
		session.mu.Lock()
		pending := session.pending[2]
		session.mu.Unlock()
		if pending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sequence 2 was not queued while sequence 1 was in flight")
		}
		time.Sleep(5 * time.Millisecond)
	}
	requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
	close(channel.releaseFirst)

	var firstRecorder, secondRecorder *httptest.ResponseRecorder
	select {
	case firstRecorder = <-first:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not finish after release")
	}
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("queued sequence did not finish after the predecessor")
	}
	sentFailure := requireTerminalFailure(t, firstRecorder, http.StatusConflict, CodeConflict)
	if sentFailure.Stage != StageConnect || sentFailure.SideEffects != SideEffectsUnknown || !sentFailure.RequiresUserAction {
		t.Fatalf("in-flight batch failure = %+v", sentFailure)
	}
	queuedFailure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict)
	if queuedFailure.Stage != StageConnect || queuedFailure.SideEffects != SideEffectsNone {
		t.Fatalf("queued batch after settlement = %+v, want 409 connect none", queuedFailure)
	}
	if sent := channel.sent(); len(sent) != 1 || sent[0] != 1 {
		t.Fatalf("executor sends = %v, want only the in-flight batch [1]", sent)
	}
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventInput && event.Sequence != nil && *event.Sequence == 2 {
			t.Fatalf("queued batch after settlement was audited as sent: %+v", event)
		}
	}
}

// KOSD-TC-183 / KOSD-C-90: a read-only stream checks the audit trail itself on
// output and heartbeat; a confirmed outage settles the session and stops all
// further frames without a new input request.
func TestTerminalStream__AuditFailureSettlesOutputAndHeartbeatRevalidation(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, ts *terminalTestServer, channel *streamingTerminalChannel)
	}{
		{
			name: "output",
			run: func(_ *testing.T, _ *terminalTestServer, channel *streamingTerminalChannel) {
				channel.emit([]byte("after audit outage"))
			},
		},
		{
			name: "heartbeat",
			run:  func(_ *testing.T, _ *terminalTestServer, _ *streamingTerminalChannel) {},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			if testCase.name == "heartbeat" {
				ts.server.terminal.streamHeartbeat = 50 * time.Millisecond
			}
			ts.addNode("node-a", "uid-a", true)
			channel := newStreamingTerminalChannel()
			ts.executor.channel = channel
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			srv := httptest.NewServer(ts.server.Handler())
			t.Cleanup(srv.Close)
			query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
			_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
			requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

			ts.audit.setAvailableErr(errors.New("audit down"))
			testCase.run(t, ts, channel)
			final := readTerminalStreamFrame(t, reader)
			view := requireTerminalStreamState(t, final, sessionID, TerminalStateFailed)
			if view["reason"] != CodeTerminalAuditUnavailable {
				t.Fatalf("final reason = %v, want %s", view["reason"], CodeTerminalAuditUnavailable)
			}
			errorFrame, ok := final["error"].(map[string]any)
			if !ok || errorFrame["code"] != CodeTerminalAuditUnavailable {
				t.Fatalf("final error = %v, want code %s", final["error"], CodeTerminalAuditUnavailable)
			}
			if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != TerminalStateFailed || got.Reason != CodeTerminalAuditUnavailable {
				t.Fatalf("view = %+v, want failed/%s", got, CodeTerminalAuditUnavailable)
			}
			ends := 0
			for _, event := range ts.audit.eventsFor(sessionID) {
				if event.Event == TerminalEventEnd {
					ends++
					if event.Reason != CodeTerminalAuditUnavailable {
						t.Fatalf("end audit reason = %q, want %s", event.Reason, CodeTerminalAuditUnavailable)
					}
				}
			}
			if ends != 1 {
				t.Fatalf("end audits = %d, want 1", ends)
			}
		})
	}
}

// KOSD-TC-190 / KOSD-C-90: Accept negotiation only honours valid top-level
// media ranges with a valid qvalue; malformed qvalues cannot default to 1 and
// quoted parameter fragments cannot become acceptable media entries.
func TestTerminalAttach__OnlyAcceptsValidTopLevelMediaRanges(t *testing.T) {
	fallbackCases := []struct {
		name   string
		accept string
	}{
		{name: "NaN quality falls back to JSON", accept: "application/x-ndjson;q=NaN, application/json"},
		{name: "out-of-range quality falls back to JSON", accept: "application/x-ndjson;q=1.5, application/json"},
		{name: "quoted comma does not hide a rejected range before JSON", accept: `application/x-ndjson;foo="x, application/json";q=0, application/json;q=0.5`},
		{name: "space before the weight equals falls back to JSON", accept: "application/x-ndjson;q = 1, application/json"},
		{name: "space after the weight equals falls back to JSON", accept: "application/x-ndjson;q= 1, application/json"},
		{name: "non-breaking space before the weight falls back to JSON", accept: "application/x-ndjson;\u00a0q=1, application/json"},
	}
	for _, testCase := range fallbackCases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			recorder := terminalAttachWithTimeout(t, ts, sessionID, token, terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"}), testCase.accept, 2*time.Second)
			requireTerminalOK(t, recorder, http.StatusOK)
			if contentType := recorder.Header().Get("Content-Type"); !strings.HasPrefix(contentType, terminalJSONMediaType) {
				t.Fatalf("Content-Type = %q, want JSON", contentType)
			}
			if view := decodeTerminalView(t, recorder); view.State != TerminalStateConnected {
				t.Fatalf("JSON attach state = %q, want connected", view.State)
			}
			session := ts.session(t, sessionID)
			session.mu.Lock()
			mode := session.mode
			session.mu.Unlock()
			if mode != TerminalAttachModeJSON || len(ts.executor.opened()) != 1 {
				t.Fatalf("fallback attach: mode=%q opens=%d, want json/1", mode, len(ts.executor.opened()))
			}
		})
	}
	rejectedCases := []struct {
		name   string
		accept string
	}{
		{name: "NaN quality leaves no acceptable media", accept: "application/x-ndjson;q=NaN"},
		{name: "quoted JSON fragment is not a media entry", accept: `text/plain;foo="x, application/json";q=1`},
		{name: "zero quality is not acceptable", accept: "application/x-ndjson;q=0"},
		{name: "space before the weight equals is not valid syntax", accept: "application/x-ndjson;q = 1"},
		{name: "space after the weight equals is not valid syntax", accept: "application/x-ndjson;q= 1"},
		{name: "spaces around the weight equals are not valid syntax", accept: "application/x-ndjson;q = 1; foo=bar"},
		{name: "non-breaking space before the weight leaves no acceptable media", accept: "application/x-ndjson;\u00a0q=1"},
		{name: "non-breaking space before the media leaves no acceptable media", accept: "\u00a0application/x-ndjson;q=1"},
	}
	for _, testCase := range rejectedCases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			recorder := terminalAttachWithTimeout(t, ts, sessionID, token, terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"}), testCase.accept, 2*time.Second)
			if recorder.Code != http.StatusNotAcceptable {
				t.Fatalf("status = %d, want 406 (body %s)", recorder.Code, recorder.Body.String())
			}
			failure := decodeTerminalError(t, recorder)
			if failure.Code != CodeInvalidRequest || failure.Stage != StageValidate || !failure.RequiresUserAction || failure.Retryable || failure.SideEffects != SideEffectsNone {
				t.Fatalf("406 failure = %+v", failure)
			}
			session := ts.session(t, sessionID)
			if state, _ := ts.sessionState(session); state != TerminalStateConnecting {
				t.Fatalf("session state = %q, want connecting", state)
			}
			session.mu.Lock()
			mode := session.mode
			session.mu.Unlock()
			if mode != "" || len(ts.executor.opened()) != 0 {
				t.Fatalf("rejected Accept changed the session: mode=%q opens=%d", mode, len(ts.executor.opened()))
			}
		})
	}
}

// KOSD-TC-190 / KOSD-C-90: a more specific media range exclusion wins over a
// wildcard, while wildcards still fall back to JSON and never explicitly
// allow NDJSON.
func TestTerminalAttach__SpecificAcceptExclusionOverridesWildcards(t *testing.T) {
	refused := []struct {
		name   string
		accept string
	}{
		{name: "exact JSON zero beats application wildcard", accept: "application/json;q=0, application/*;q=0.5"},
		{name: "exact JSON zero beats full wildcard", accept: "application/json;q=0, */*;q=0.5"},
		{name: "application wildcard zero beats full wildcard", accept: "application/*;q=0, */*;q=0.5"},
		{name: "both exact exclusions beat full wildcard", accept: "application/x-ndjson;q=0, application/json;q=0, */*;q=0.5"},
	}
	for _, testCase := range refused {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			recorder := terminalAttachWithTimeout(t, ts, sessionID, token, terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"}), testCase.accept, 2*time.Second)
			if recorder.Code != http.StatusNotAcceptable {
				t.Fatalf("status = %d, want 406 (body %s)", recorder.Code, recorder.Body.String())
			}
			failure := decodeTerminalError(t, recorder)
			if failure.Code != CodeInvalidRequest || failure.Stage != StageValidate || !failure.RequiresUserAction || failure.Retryable || failure.SideEffects != SideEffectsNone {
				t.Fatalf("406 failure = %+v", failure)
			}
			session := ts.session(t, sessionID)
			if state, _ := ts.sessionState(session); state != TerminalStateConnecting {
				t.Fatalf("session state = %q, want connecting", state)
			}
			session.mu.Lock()
			mode := session.mode
			session.mu.Unlock()
			if mode != "" || len(ts.executor.opened()) != 0 {
				t.Fatalf("rejected Accept changed the session: mode=%q opens=%d", mode, len(ts.executor.opened()))
			}
		})
	}
	t.Run("session remains attachable after a refused exclusion", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		recorder := terminalAttachWithTimeout(t, ts, sessionID, token, query, "application/json;q=0, application/*;q=0.5", 2*time.Second)
		if recorder.Code != http.StatusNotAcceptable {
			t.Fatalf("status = %d, want 406", recorder.Code)
		}
		recorder = terminalAttachWithTimeout(t, ts, sessionID, token, query, "application/json", 2*time.Second)
		requireTerminalOK(t, recorder, http.StatusOK)
		if view := decodeTerminalView(t, recorder); view.State != TerminalStateConnected {
			t.Fatalf("JSON attach state = %q, want connected", view.State)
		}
		session := ts.session(t, sessionID)
		session.mu.Lock()
		mode := session.mode
		session.mu.Unlock()
		if mode != TerminalAttachModeJSON || len(ts.executor.opened()) != 1 {
			t.Fatalf("follow-up attach: mode=%q opens=%d, want json/1", mode, len(ts.executor.opened()))
		}
	})
	t.Run("NDJSON zero is not revived by wildcard but wildcard still falls back to JSON", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.addNode("node-a", "uid-a", true)
		sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
		query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
		recorder := terminalAttachWithTimeout(t, ts, sessionID, token, query, "application/x-ndjson;q=0, application/*;q=0.5", 2*time.Second)
		requireTerminalOK(t, recorder, http.StatusOK)
		if contentType := recorder.Header().Get("Content-Type"); !strings.HasPrefix(contentType, terminalJSONMediaType) {
			t.Fatalf("Content-Type = %q, want JSON", contentType)
		}
		session := ts.session(t, sessionID)
		session.mu.Lock()
		mode := session.mode
		session.mu.Unlock()
		if mode != TerminalAttachModeJSON || len(ts.executor.opened()) != 1 {
			t.Fatalf("wildcard fallback: mode=%q opens=%d, want json/1", mode, len(ts.executor.opened()))
		}
	})
}

// KOSD-TC-190 / KOSD-C-90: the Accept parser alone applies specific exclusion
// precedence over wildcards and keeps explicit NDJSON distinct from wildcards.
func TestTerminalAttach__AcceptSpecificityMatrix(t *testing.T) {
	cases := []struct {
		name    string
		accept  string
		mode    string
		refused bool
	}{
		{name: "exact JSON zero beats application wildcard", accept: "application/json;q=0, application/*;q=0.5", refused: true},
		{name: "exact JSON zero beats full wildcard", accept: "application/json;q=0, */*;q=0.5", refused: true},
		{name: "application wildcard zero beats full wildcard", accept: "application/*;q=0, */*;q=0.5", refused: true},
		{name: "exact JSON positive beats application wildcard zero", accept: "application/json;q=0.5, application/*;q=0", mode: TerminalAttachModeJSON},
		{name: "application wildcard positive beats full wildcard zero", accept: "application/*;q=0.5, */*;q=0", mode: TerminalAttachModeJSON},
		{name: "exact NDJSON zero is not revived by application wildcard", accept: "application/x-ndjson;q=0, application/*;q=0.5", mode: TerminalAttachModeJSON},
		{name: "explicit NDJSON selects stream despite JSON exclusion", accept: "application/x-ndjson;q=0.5, application/json;q=0", mode: TerminalAttachModeStream},
		{name: "normal application wildcard falls back to JSON", accept: "application/*", mode: TerminalAttachModeJSON},
		{name: "explicit NDJSON selects stream", accept: "application/x-ndjson", mode: TerminalAttachModeStream},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", nil)
			request.Header.Set("Accept", testCase.accept)
			mode, failure := negotiateTerminalAttachMode(request)
			if testCase.refused {
				if failure == nil || failure.Code != CodeInvalidRequest || mode != "" {
					t.Fatalf("mode = %q failure = %+v, want 406 invalid_request", mode, failure)
				}
				return
			}
			if failure != nil || mode != testCase.mode {
				t.Fatalf("mode = %q failure = %+v, want %s", mode, failure, testCase.mode)
			}
		})
	}
}

// KOSD-TC-190 / KOSD-C-90: the Accept parser itself only accepts the raw
// RFC 9110 weight syntax "q=" qvalue; whitespace around the equal sign is not
// a weight, so the range falls back to JSON or is refused.
func TestTerminalAttach__ParsesAcceptWeightsStrictly(t *testing.T) {
	cases := []struct {
		name    string
		accept  string
		mode    string
		refused bool
	}{
		{name: "valid unit weight selects stream", accept: "application/x-ndjson;q=1", mode: TerminalAttachModeStream},
		{name: "space OWS before the weight selects stream", accept: "application/x-ndjson; q=1", mode: TerminalAttachModeStream},
		{name: "tab OWS before the weight selects stream", accept: "application/x-ndjson;\tq=1", mode: TerminalAttachModeStream},
		{name: "space before equals falls back to JSON", accept: "application/x-ndjson;q = 1, application/json", mode: TerminalAttachModeJSON},
		{name: "space after equals falls back to JSON", accept: "application/x-ndjson;q= 1, application/json", mode: TerminalAttachModeJSON},
		{name: "space before equals alone is refused", accept: "application/x-ndjson;q = 1", refused: true},
		{name: "space after equals alone is refused", accept: "application/x-ndjson;q= 1", refused: true},
		{name: "non-breaking space before the weight falls back to JSON", accept: "application/x-ndjson;\u00a0q=1, application/json", mode: TerminalAttachModeJSON},
		{name: "non-breaking space before the weight alone is refused", accept: "application/x-ndjson;\u00a0q=1", refused: true},
		{name: "non-breaking space before the media alone is refused", accept: "\u00a0application/x-ndjson;q=1", refused: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", nil)
			request.Header.Set("Accept", testCase.accept)
			mode, failure := negotiateTerminalAttachMode(request)
			if testCase.refused {
				if failure == nil || failure.Code != CodeInvalidRequest || mode != "" {
					t.Fatalf("mode = %q failure = %+v, want 406 invalid_request", mode, failure)
				}
				return
			}
			if failure != nil || mode != testCase.mode {
				t.Fatalf("mode = %q failure = %+v, want %s", mode, failure, testCase.mode)
			}
		})
	}
}

// KOSD-TC-190 / KOSD-C-90: RFC 9110 OWS is SP or HTAB only, and those legal
// blanks before a weight parameter still select the realtime stream.
func TestTerminalAttach__AcceptsBlankOWSBeforeTheWeight(t *testing.T) {
	cases := []struct {
		name   string
		accept string
	}{
		{name: "space OWS", accept: "application/x-ndjson; q=1"},
		{name: "tab OWS", accept: "application/x-ndjson;\tq=1"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			channel := newStreamingTerminalChannel()
			ts.executor.channel = channel
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			srv := httptest.NewServer(ts.server.Handler())
			t.Cleanup(srv.Close)
			query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
			response, reader, _ := openTerminalStream(t, srv, sessionID, token, query, testCase.accept, "")
			if response.StatusCode != http.StatusOK {
				t.Fatalf("attach status = %d, want 200", response.StatusCode)
			}
			if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, terminalStreamMediaType) {
				t.Fatalf("Content-Type = %q, want %s", contentType, terminalStreamMediaType)
			}
			requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)
			session := ts.session(t, sessionID)
			session.mu.Lock()
			mode := session.mode
			session.mu.Unlock()
			if mode != TerminalAttachModeStream || len(ts.executor.opened()) != 1 {
				t.Fatalf("OWS attach: mode=%q opens=%d, want stream/1", mode, len(ts.executor.opened()))
			}
			requireTerminalOK(t, ts.end(t, sessionID), http.StatusOK)
		})
	}
}

func terminalAttachWithTimeout(t *testing.T, ts *terminalTestServer, sessionID, token, query, accept string, wait time.Duration) *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	path := "/api/v1/terminal/sessions/" + sessionID + "/attach"
	if query != "" {
		path += "?" + query
	}
	request := httptest.NewRequest(http.MethodPost, path, nil).WithContext(ctx)
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	recorder := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		ts.server.Handler().ServeHTTP(recorder, request)
		close(done)
	}()
	select {
	case <-done:
		return recorder
	case <-time.After(wait):
		cancel()
		select {
		case <-done:
		case <-time.After(wait):
		}
		t.Fatalf("attach with Accept %q did not answer within %s", accept, wait)
		return recorder
	}
}

type gatedTerminalAudit struct {
	inner       *fakeTerminalAudit
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func (g *gatedTerminalAudit) Append(ctx context.Context, event TerminalEvent) error {
	if event.Event == TerminalEventInput && event.Result == TerminalReceiptUnknown {
		g.enteredOnce.Do(func() {
			close(g.entered)
			<-g.release
		})
	}
	return g.inner.Append(ctx, event)
}

func (g *gatedTerminalAudit) Read(ctx context.Context, sessionID string, after int64, limit int) ([]TerminalEvent, int64, error) {
	return g.inner.Read(ctx, sessionID, after, limit)
}

func (g *gatedTerminalAudit) Available(ctx context.Context) error {
	return g.inner.Available(ctx)
}

func (g *gatedTerminalAudit) releaseBlocked() {
	g.releaseOnce.Do(func() { close(g.release) })
}

type failingOrderedTerminalChannel struct {
	mu           sync.Mutex
	input        terminalTestChannelCore
	firstStarted chan struct{}
	releaseFirst chan struct{}
	secondSent   chan struct{}
	firstErr     error
	sends        []uint64
}

func (c *failingOrderedTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *failingOrderedTerminalChannel) Seal() { c.input.seal() }

func (c *failingOrderedTerminalChannel) send(sequence uint64, _ []byte) (TerminalReceipt, error) {
	if sequence == 1 {
		close(c.firstStarted)
		<-c.releaseFirst
		c.mu.Lock()
		c.sends = append(c.sends, sequence)
		c.mu.Unlock()
		return TerminalReceipt{Result: TerminalReceiptUnknown}, c.firstErr
	}
	c.mu.Lock()
	c.sends = append(c.sends, sequence)
	c.mu.Unlock()
	if sequence == 2 {
		close(c.secondSent)
	}
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *failingOrderedTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *failingOrderedTerminalChannel) sent() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.sends...)
}

func waitForTerminalPending(t *testing.T, ts *terminalTestServer, sessionID string, sequence uint64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		session := ts.session(t, sessionID)
		session.mu.Lock()
		pending := session.pending[sequence]
		session.mu.Unlock()
		if pending {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("sequence %d was not queued", sequence)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func terminalEndResponder(ts *terminalTestServer, sessionID string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/terminal/sessions/"+sessionID, nil)
	recorder := httptest.NewRecorder()
	ts.server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// KOSD-TC-188 / KOSD-C-92: a deterministic executor failure must settle the
// session before releasing the next queued batch; the successor then gets a
// no-side-effect conflict, never reaches Send and writes no input audit.
func TestTerminalInput__SettlesADeterministicFailureBeforeReleasingTheSuccessor(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &failingOrderedTerminalChannel{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		secondSent:   make(chan struct{}),
		firstErr:     ErrTerminalExecutorUnavailable,
	}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	gate := &gatedTerminalAudit{inner: ts.audit, entered: make(chan struct{}), release: make(chan struct{})}
	ts.server.terminal.config.Audit = gate
	t.Cleanup(gate.releaseBlocked)

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), "")
	}()
	select {
	case <-channel.firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not reach the executor")
	}
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), "")
	}()
	waitForTerminalPending(t, ts, sessionID, 2)
	close(channel.releaseFirst)
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("predecessor did not enter its failure audit")
	}
	select {
	case <-channel.secondSent:
		t.Fatal("the successor reached the executor before the failure settled")
	case <-time.After(250 * time.Millisecond):
	}
	gate.releaseBlocked()

	var firstRecorder, secondRecorder *httptest.ResponseRecorder
	select {
	case firstRecorder = <-first:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not answer")
	}
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 2 did not answer")
	}
	firstFailure := requireTerminalFailure(t, firstRecorder, http.StatusServiceUnavailable, CodeTerminalExecutorUnavailable)
	if firstFailure.Stage != StageConnect || firstFailure.SideEffects != SideEffectsUnknown {
		t.Fatalf("predecessor failure = %+v, want connect/unknown", firstFailure)
	}
	secondFailure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict)
	if secondFailure.Stage != StageConnect || secondFailure.SideEffects != SideEffectsNone {
		t.Fatalf("successor failure = %+v, want 409/connect/none", secondFailure)
	}
	if sent := channel.sent(); len(sent) != 1 || sent[0] != 1 {
		t.Fatalf("executor sends = %v, want only [1]", sent)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateFailed || reason != CodeTerminalExecutorUnavailable {
		t.Fatalf("settled session = %q/%q, want failed/%s", state, reason, CodeTerminalExecutorUnavailable)
	}
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventInput && event.Sequence != nil && *event.Sequence == 2 {
			t.Fatalf("successor was audited as input: %+v", event)
		}
	}
}

// KOSD-TC-188 / KOSD-C-92: if the session end races a queued batch after its
// live check but before executor handoff, the successor still gets a
// no-side-effect conflict and never touches the old channel.
func TestTerminalInput__RefusesAQueuedBatchWhenEndRacesBeforeHandoff(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	hookEntered := make(chan struct{})
	hookRelease := make(chan struct{})
	var hookEnteredOnce, hookReleaseOnce sync.Once
	previousHook := terminalInputHandoffHook
	terminalInputHandoffHook = func(sequence uint64) {
		if sequence != 2 {
			return
		}
		hookEnteredOnce.Do(func() {
			close(hookEntered)
			<-hookRelease
		})
	}
	releaseHook := func() { hookReleaseOnce.Do(func() { close(hookRelease) }) }
	t.Cleanup(func() {
		releaseHook()
		terminalInputHandoffHook = previousHook
	})

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), "")
	}()
	select {
	case <-channel.firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not reach the executor")
	}
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), "")
	}()
	waitForTerminalPending(t, ts, sessionID, 2)
	close(channel.releaseFirst)
	select {
	case <-hookEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("queued successor did not reach the handoff boundary")
	}

	ended := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		ended <- terminalEndResponder(ts, sessionID)
	}()
	session := ts.session(t, sessionID)
	deadline := time.Now().Add(3 * time.Second)
	for {
		session.mu.Lock()
		closing := session.closing
		session.mu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("session end did not request settlement")
		}
		time.Sleep(5 * time.Millisecond)
	}
	releaseHook()

	var secondRecorder *httptest.ResponseRecorder
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("queued successor did not answer")
	}
	failure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("queued successor failure = %+v, want 409/connect/none", failure)
	}
	select {
	case <-first:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 1 did not answer")
	}
	select {
	case endRecorder := <-ended:
		requireTerminalOK(t, endRecorder, http.StatusOK)
	case <-time.After(3 * time.Second):
		t.Fatal("session end did not answer")
	}
	if sent := channel.sent(); len(sent) != 1 || sent[0] != 1 {
		t.Fatalf("executor sends = %v, want only [1]", sent)
	}
	if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 1 || handed != 1 {
		t.Fatalf("executor submissions = %d handed off %d, want only sequence 1", submitted, handed)
	}
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventInput && event.Sequence != nil && *event.Sequence == 2 {
			t.Fatalf("queued successor was audited as input: %+v", event)
		}
	}
	ends := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			ends++
		}
	}
	if ends != 1 {
		t.Fatalf("end audits = %d, want 1", ends)
	}
}

// blockedSecondSendTerminalChannel lets sequence 1 return at once and blocks
// sequence 2 inside Send without watching its context, like a Pod stdin write
// that has not returned its receipt yet.
type blockedSecondSendTerminalChannel struct {
	mu            sync.Mutex
	input         terminalTestChannelCore
	sends         []uint64
	closes        int
	secondStarted chan struct{}
	releaseSecond chan struct{}
}

func (c *blockedSecondSendTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *blockedSecondSendTerminalChannel) Seal() { c.input.seal() }

func (c *blockedSecondSendTerminalChannel) send(sequence uint64, _ []byte) (TerminalReceipt, error) {
	c.mu.Lock()
	c.sends = append(c.sends, sequence)
	c.mu.Unlock()
	if sequence == 2 {
		close(c.secondStarted)
		<-c.releaseSecond
	}
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *blockedSecondSendTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	c.mu.Lock()
	c.closes++
	c.mu.Unlock()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *blockedSecondSendTerminalChannel) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

func (c *blockedSecondSendTerminalChannel) sent() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.sends...)
}

// KOSD-TC-188 / KOSD-C-92: the first batch shares the same handoff boundary
// as queued batches. When the session end settles first, the first batch
// returns 409 conflict (stage connect, sideEffects none), reaches the old
// channel zero times and writes no input audit.
func TestTerminalInput__RefusesAFirstBatchWhenEndSettlesBeforeHandoff(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &orderedTerminalChannel{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{})}
	close(channel.releaseFirst)
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)

	hookEntered := make(chan struct{})
	hookRelease := make(chan struct{})
	var hookEnteredOnce, hookReleaseOnce sync.Once
	previousHook := terminalInputHandoffHook
	terminalInputHandoffHook = func(sequence uint64) {
		if sequence != 1 {
			return
		}
		hookEnteredOnce.Do(func() {
			close(hookEntered)
			<-hookRelease
		})
	}
	releaseHook := func() { hookReleaseOnce.Do(func() { close(hookRelease) }) }
	t.Cleanup(func() {
		releaseHook()
		terminalInputHandoffHook = previousHook
	})

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- terminalInputResponder(ts, sessionID, token, 1, []byte("one"), "")
	}()
	select {
	case <-hookEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("the first batch did not reach the handoff boundary")
	}

	endRecorder := terminalEndResponder(ts, sessionID)
	requireTerminalOK(t, endRecorder, http.StatusOK)
	if view := decodeTerminalView(t, endRecorder); view.State != TerminalStateClosed || view.Reason != TerminalReasonEnded {
		t.Fatalf("ended view = %+v", view)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 0 || target != 0 {
		t.Fatalf("occupancy after end = %d/%d, want 0/0", account, target)
	}
	releaseHook()

	var firstRecorder *httptest.ResponseRecorder
	select {
	case firstRecorder = <-first:
	case <-time.After(3 * time.Second):
		t.Fatal("the first batch did not answer after the session ended")
	}
	failure := requireTerminalFailure(t, firstRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsNone {
		t.Fatalf("first batch failure = %+v, want 409/connect/none", failure)
	}
	if sent := channel.sent(); len(sent) != 0 {
		t.Fatalf("first batch reached the old executor: %v", sent)
	}
	if submitted, handed := channel.input.submitCount(), channel.input.handedOffCount(); submitted != 0 || handed != 0 {
		t.Fatalf("first batch submissions = %d handed off %d, want zero", submitted, handed)
	}
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventInput && event.Sequence != nil && *event.Sequence == 1 {
			t.Fatalf("first batch was audited as input: %+v", event)
		}
	}
	ends := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			ends++
			if event.Reason != TerminalReasonEnded {
				t.Fatalf("end audit reason = %q, want %s", event.Reason, TerminalReasonEnded)
			}
		}
	}
	if ends != 1 {
		t.Fatalf("end audits = %d, want 1", ends)
	}
}

// KOSD-TC-188 / KOSD-C-90: an input already handed to the executor whose Send
// has not returned its receipt must not block settlement. The session still
// ends, the old token is revoked, the slot is released and the end is
// recorded once without waiting for Send.
func TestTerminalInput__EndSettlesWhileAHandedOffSendIsBlocked(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := &blockedSecondSendTerminalChannel{secondStarted: make(chan struct{}), releaseSecond: make(chan struct{})}
	ts.executor.channel = channel
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(channel.releaseSecond) }) }
	t.Cleanup(release)
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	requireTerminalOK(t, terminalInputResponder(ts, sessionID, token, 1, []byte("one"), ""), http.StatusOK)

	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), "")
	}()
	select {
	case <-channel.secondStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 2 did not reach the executor")
	}

	ended := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		ended <- terminalEndResponder(ts, sessionID)
	}()
	var endRecorder *httptest.ResponseRecorder
	select {
	case endRecorder = <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("session end did not finish while a handed-off input was still blocked")
	}
	requireTerminalOK(t, endRecorder, http.StatusOK)
	if view := decodeTerminalView(t, endRecorder); view.State != TerminalStateClosed || view.Reason != TerminalReasonEnded {
		t.Fatalf("ended view = %+v", view)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("session = %q/%q, want closed/%s", state, reason, TerminalReasonEnded)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 0 || target != 0 {
		t.Fatalf("occupancy after end = %d/%d, want 0/0", account, target)
	}
	if closes := channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}
	if sent := channel.sent(); len(sent) != 2 || sent[0] != 1 || sent[1] != 2 {
		t.Fatalf("executor sends = %v, want [1 2]", sent)
	}
	requireTerminalFailure(t, ts.input(t, sessionID, token, 3, []byte("three"), "", nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)

	release()
	var secondRecorder *httptest.ResponseRecorder
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("the blocked input did not answer after release")
	}
	if failure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict); failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("late handed-off input failure = %+v, want 409/connect/unknown/requiresUserAction/not retryable", failure)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("late input changed the settled session: %q/%q", state, reason)
	}
	if closes := channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes after late input = %d, want 1", closes)
	}
	ends := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventEnd {
			ends++
			if event.Reason != TerminalReasonEnded {
				t.Fatalf("end audit reason = %q, want %s", event.Reason, TerminalReasonEnded)
			}
		}
	}
	if ends != 1 {
		t.Fatalf("end audits = %d, want 1", ends)
	}
}

// settlementClosedTerminalChannel blocks sequence 2 inside a pipe write whose
// reader never consumes, the way a Pod stdin write blocks until settlement
// closes the channel; released by Close, it returns the channel-closed
// sentinel like the Kubernetes executor.
type settlementClosedTerminalChannel struct {
	mu            sync.Mutex
	input         terminalTestChannelCore
	sends         []uint64
	closes        int
	closed        bool
	reader        *io.PipeReader
	writer        *io.PipeWriter
	secondStarted chan struct{}
}

func newSettlementClosedTerminalChannel() *settlementClosedTerminalChannel {
	reader, writer := io.Pipe()
	return &settlementClosedTerminalChannel{reader: reader, writer: writer, secondStarted: make(chan struct{})}
}

func (c *settlementClosedTerminalChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan TerminalBatchResult, bool) {
	return c.input.submit(ctx, sequence, data, c.send)
}

func (c *settlementClosedTerminalChannel) Seal() { c.input.seal() }

func (c *settlementClosedTerminalChannel) send(sequence uint64, data []byte) (TerminalReceipt, error) {
	c.mu.Lock()
	c.sends = append(c.sends, sequence)
	c.mu.Unlock()
	if sequence == 1 {
		return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
	}
	close(c.secondStarted)
	if _, err := c.writer.Write(data); err != nil {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return TerminalReceipt{}, errors.Join(ErrTerminalChannelClosed, err)
		}
		return TerminalReceipt{}, errors.Join(ErrTerminalExecutorUnavailable, err)
	}
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *settlementClosedTerminalChannel) Close(context.Context) (TerminalReceipt, error) {
	c.input.seal()
	c.mu.Lock()
	c.closes++
	c.closed = true
	c.mu.Unlock()
	_ = c.writer.Close()
	return TerminalReceipt{Result: TerminalReceiptAccepted}, nil
}

func (c *settlementClosedTerminalChannel) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

func (c *settlementClosedTerminalChannel) sent() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.sends...)
}

// KOSD-TC-188 / KOSD-C-93: an explicit end releases a handed-off stdin write
// by closing the channel; that batch was never confirmed, so it answers 409
// conflict (stage connect, sideEffects unknown) without changing the settled
// session or resending, while an independent executor failure keeps its own
// classification.
func TestTerminalInput__MapsASettlementClosedSendToAConflict(t *testing.T) {
	ts := newTerminalTestServer()
	ts.addNode("node-a", "uid-a", true)
	channel := newSettlementClosedTerminalChannel()
	t.Cleanup(func() {
		_ = channel.reader.Close()
		_ = channel.writer.Close()
	})
	ts.executor.channel = channel
	sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
	requireTerminalOK(t, ts.attach(t, sessionID, token, nil), http.StatusOK)
	requireTerminalOK(t, terminalInputResponder(ts, sessionID, token, 1, []byte("one"), ""), http.StatusOK)

	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- terminalInputResponder(ts, sessionID, token, 2, []byte("two"), "")
	}()
	select {
	case <-channel.secondStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("sequence 2 did not reach the executor")
	}

	ended := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		ended <- terminalEndResponder(ts, sessionID)
	}()
	var endRecorder *httptest.ResponseRecorder
	select {
	case endRecorder = <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("session end did not finish while a handed-off input was blocked")
	}
	requireTerminalOK(t, endRecorder, http.StatusOK)
	if view := decodeTerminalView(t, endRecorder); view.State != TerminalStateClosed || view.Reason != TerminalReasonEnded {
		t.Fatalf("ended view = %+v", view)
	}
	if account, target := ts.server.terminal.registry.counts("owner", "uid-a"); account != 0 || target != 0 {
		t.Fatalf("occupancy after end = %d/%d, want 0/0", account, target)
	}
	if closes := channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes = %d, want 1", closes)
	}
	if sent := channel.sent(); len(sent) != 2 || sent[0] != 1 || sent[1] != 2 {
		t.Fatalf("executor sends = %v, want [1 2]", sent)
	}

	var secondRecorder *httptest.ResponseRecorder
	select {
	case secondRecorder = <-second:
	case <-time.After(3 * time.Second):
		t.Fatal("the settlement-released input did not answer")
	}
	failure := requireTerminalFailure(t, secondRecorder, http.StatusConflict, CodeConflict)
	if failure.Stage != StageConnect || failure.SideEffects != SideEffectsUnknown || !failure.RequiresUserAction || failure.Retryable {
		t.Fatalf("released input failure = %+v, want 409/connect/unknown/requiresUserAction", failure)
	}
	if state, reason := ts.sessionState(ts.session(t, sessionID)); state != TerminalStateClosed || reason != TerminalReasonEnded {
		t.Fatalf("released input changed the settled session: %q/%q", state, reason)
	}
	if closes := channel.closeCount(); closes != 1 {
		t.Fatalf("channel closes after late input = %d, want 1", closes)
	}
	if sent := channel.sent(); len(sent) != 2 || sent[0] != 1 || sent[1] != 2 {
		t.Fatalf("late input resent to the executor: %v", sent)
	}
	session := ts.session(t, sessionID)
	session.mu.Lock()
	receipt, recorded := session.receipts[2]
	pending := session.pending[2]
	session.mu.Unlock()
	if pending || !recorded || receipt.Result != TerminalReceiptUnknown {
		t.Fatalf("sequence 2 after released write: pending=%v receipt=%+v recorded=%v, want unknown", pending, receipt, recorded)
	}
	requireTerminalFailure(t, ts.input(t, sessionID, token, 2, []byte("two"), "", nil), http.StatusUnauthorized, CodeTerminalUnauthenticated)
	inputs := 0
	for _, event := range ts.audit.eventsFor(sessionID) {
		if event.Event == TerminalEventInput && event.Sequence != nil && *event.Sequence == 2 {
			inputs++
			if event.Result != TerminalReceiptUnknown {
				t.Fatalf("sequence 2 input audit = %+v, want unknown", event)
			}
		}
	}
	if inputs != 1 {
		t.Fatalf("sequence 2 input audits = %d, want 1", inputs)
	}
}

// KOSD-TC-183 / KOSD-C-90: when several termination conditions hold at once,
// the first row of the termination table settles the session once, and the
// stream's final frame, the authorized GET and the single end audit agree.
func TestTerminalStream__SettlesCompositeCausesByTerminationPriority(t *testing.T) {
	cases := []struct {
		name      string
		prepare   func(ts *terminalTestServer)
		state     string
		reason    string
		wantError string
	}{
		{
			name: "login loss precedes component inactivity",
			prepare: func(ts *terminalTestServer) {
				ts.console.end("console-owner")
				ts.extensions.set(terminalTestExtension, false)
				ts.extensions.setPhase(terminalTestExtension, "Disabled")
			},
			state:  TerminalStateClosed,
			reason: TerminalReasonUnauthenticated,
		},
		{
			name: "confirmed revocation precedes component inactivity",
			prepare: func(ts *terminalTestServer) {
				ts.console.setSession("owner", "Member", "console-owner")
				ts.extensions.set(terminalTestExtension, false)
				ts.extensions.setPhase(terminalTestExtension, "Disabled")
			},
			state:     TerminalStateFailed,
			reason:    CodeTerminalTargetUnavailable,
			wantError: CodeTerminalTargetUnavailable,
		},
		{
			name: "component inactivity precedes token expiry",
			prepare: func(ts *terminalTestServer) {
				ts.extensions.set(terminalTestExtension, false)
				ts.extensions.setPhase(terminalTestExtension, "Disabled")
				ts.clock.Advance(TerminalTokenLifetime)
			},
			state:  TerminalStateClosed,
			reason: TerminalReasonComponentDisabled,
		},
		{
			name: "audit outage precedes token expiry",
			prepare: func(ts *terminalTestServer) {
				ts.audit.setAvailableErr(errors.New("audit down"))
				ts.clock.Advance(TerminalTokenLifetime)
			},
			state:     TerminalStateFailed,
			reason:    CodeTerminalAuditUnavailable,
			wantError: CodeTerminalAuditUnavailable,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ts := newTerminalTestServer()
			ts.addNode("node-a", "uid-a", true)
			channel := newStreamingTerminalChannel()
			ts.executor.channel = channel
			sessionID, token, _ := ts.create(t, nodeCreateRequest("node-a", "uid-a"), nil)
			srv := httptest.NewServer(ts.server.Handler())
			t.Cleanup(srv.Close)
			query := terminalStreamQuery(TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "uid-a"})
			_, reader, _ := openTerminalStream(t, srv, sessionID, token, query, terminalStreamMediaType, "")
			requireTerminalStreamState(t, readTerminalStreamFrame(t, reader), sessionID, TerminalStateConnected)

			testCase.prepare(ts)
			channel.emit([]byte("after composite condition"))
			final := readTerminalStreamFrame(t, reader)
			view := requireTerminalStreamState(t, final, sessionID, testCase.state)
			if view["reason"] != testCase.reason {
				t.Fatalf("final reason = %v, want %s", view["reason"], testCase.reason)
			}
			if testCase.wantError != "" {
				errorFrame, ok := final["error"].(map[string]any)
				if !ok || errorFrame["code"] != testCase.wantError {
					t.Fatalf("final error = %v, want code %s", final["error"], testCase.wantError)
				}
			} else if _, found := final["error"]; found {
				t.Fatalf("closed final frame carries an error: %v", final)
			}
			if got := decodeTerminalView(t, ts.status(t, sessionID)); got.State != testCase.state || got.Reason != testCase.reason {
				t.Fatalf("view = %+v, want %s/%s", got, testCase.state, testCase.reason)
			}
			ends := 0
			for _, event := range ts.audit.eventsFor(sessionID) {
				if event.Event == TerminalEventEnd {
					ends++
					if event.Reason != testCase.reason {
						t.Fatalf("end audit reason = %q, want %s", event.Reason, testCase.reason)
					}
				}
			}
			if ends != 1 {
				t.Fatalf("end audits = %d, want 1", ends)
			}
		})
	}
}
