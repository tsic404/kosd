package terminal

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"github.com/tsic404/kosd/pkg/controlplane"
)

// exitError is one non-zero shell exit the exec stream reports.
type exitError struct{ status int }

func (e exitError) Error() string   { return "exit status" }
func (e exitError) ExitStatus() int { return e.status }

// newChannel builds one exec channel over a pipe whose reader consumes input.
func newChannel(t *testing.T, done chan error) *kubernetesChannel {
	t.Helper()
	reader, writer := io.Pipe()
	go func() { _, _ = io.Copy(io.Discard, reader) }()
	t.Cleanup(func() { _ = reader.Close(); _ = writer.Close() })
	return &kubernetesChannel{stdin: writer, output: &lockedBuffer{}, done: done, cancel: func() {}}
}

// TestKubernetesOpen__RefusesTargetsWithoutAnIsolatedExecStream pins ADR-043 and
// KOSD-C-93 at the executor seam: a node target, a pod target without a
// connection, and a pod target without a client have no exec channel.
// KOSD-TC-182.
func TestKubernetesOpen__RefusesTargetsWithoutAnIsolatedExecStream(t *testing.T) {
	if failure := (&Kubernetes{}).Available(context.Background()); failure != nil {
		t.Fatalf("Available = %+v, want the executor available", failure)
	}
	cases := []struct {
		name     string
		executor *Kubernetes
		target   controlplane.TerminalTarget
	}{
		{name: "node target", executor: &Kubernetes{Client: fake.NewSimpleClientset(), Config: &rest.Config{}},
			target: controlplane.TerminalTarget{Type: controlplane.TerminalTargetTypeNode, ID: "node-a"}},
		{name: "missing client", executor: &Kubernetes{Config: &rest.Config{}},
			target: controlplane.TerminalTarget{Type: controlplane.TerminalTargetTypePod, ID: "pod"}},
		{name: "missing connection", executor: &Kubernetes{Client: fake.NewSimpleClientset()},
			target: controlplane.TerminalTarget{Type: controlplane.TerminalTargetTypePod, ID: "pod"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			channel, err := testCase.executor.Open(context.Background(), testCase.target, "token")
			if channel != nil || !errors.Is(err, controlplane.ErrTerminalExecutorUnavailable) {
				t.Fatalf("Open = %v, %v, want the executor-unavailable refusal", channel, err)
			}
		})
	}
}

// TestChannelSend__ReportsTheBatchAcceptedWithItsOutput pins KOSD-C-92's receipt:
// a delivered batch carries its collected output, an ended target is not written
// to, and the collector never keeps output across batches.
// KOSD-TC-182.
func TestChannelSend__ReportsTheBatchAcceptedWithItsOutput(t *testing.T) {
	done := make(chan error, 1)
	channel := newChannel(t, done)
	channel.output.Write([]byte("old output"))
	if _, err := submitTerminalBatch(t, channel, context.Background(), 1, []byte("echo hi\n")); err != nil {
		t.Fatalf("send: %v", err)
	}
	if output := channel.output.snapshot(); len(output) != 0 {
		t.Fatalf("output after a batch = %q, want the previous batch dropped", output)
	}

	// An ended stream is reported as the target gone, before anything is
	// written.
	broken := newChannel(t, make(chan error, 1))
	broken.recordEnd(apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "pod"))
	if receipt, err := submitTerminalBatch(t, broken, context.Background(), 2, []byte("ls\n")); err == nil ||
		!errors.Is(err, controlplane.ErrTerminalTargetEnded) || receipt.Result != "" {
		t.Fatalf("send to an ended target = %+v, %v, want the target-ended refusal", receipt, err)
	}
	if output := broken.output.snapshot(); len(output) != 0 {
		t.Fatalf("a refused batch collected output %q", output)
	}

	// Cancellation before admission leaves the slot untouched; a batch admitted
	// before cancellation still reports the receipt it delivered.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if result, accepted := newChannel(t, make(chan error, 1)).Submit(cancelled, 3, []byte("pwd\n")); accepted || result != nil {
		t.Fatalf("submit with a cancelled context = %v, %v, want the slot refused", result, accepted)
	}
	admittedCtx, cancelAdmitted := context.WithCancel(context.Background())
	admitted := newChannel(t, make(chan error, 1))
	admitted.beforeWrite = func() { cancelAdmitted() }
	receipt, err := submitTerminalBatch(t, admitted, admittedCtx, 3, []byte("pwd\n"))
	if err != nil || receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("send admitted before cancellation = %+v, %v, want the delivered batch", receipt, err)
	}
}

// KOSD-TC-188 / KOSD-C-90: a request canceled before the executor admits its
// batch must not enter the pending slot or reach stdin, and it leaves the slot
// available for the next live request.
func TestChannelSubmit__RefusesACanceledRequestBeforeSlotAdmission(t *testing.T) {
	done := make(chan error, 1)
	channel := newChannel(t, done)
	wrote := make(chan struct{}, 1)
	channel.beforeWrite = func() { wrote <- struct{}{} }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if result, accepted := channel.Submit(ctx, 1, []byte("echo canceled\n")); accepted || result != nil {
		t.Fatalf("canceled submit = %v, %v, want no slot admission", result, accepted)
	}
	channel.inputMu.Lock()
	pending, sealed := channel.pending, channel.sealed
	channel.inputMu.Unlock()
	if pending != nil || sealed {
		t.Fatalf("canceled submit left pending=%v sealed=%v", pending, sealed)
	}
	select {
	case <-wrote:
		t.Fatal("a canceled request reached stdin")
	default:
	}
	receipt, err := submitTerminalBatch(t, channel, context.Background(), 1, []byte("echo live\n"))
	if err != nil || receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("live submit after a canceled one = %+v, %v, want accepted", receipt, err)
	}
	select {
	case <-wrote:
	case <-time.After(3 * time.Second):
		t.Fatal("the live request never reached stdin")
	}
}

// KOSD-TC-188 / KOSD-C-93: a batch still waiting in the executor's pending
// slot is completed once by Seal with the recorded end classification: a
// normal process exit is the process-exited sentinel, a specific executor or
// target failure keeps that classification, and settlement without any end
// uses the generic closed sentinel. Seal never starts the pending write.
func TestChannelSeal__PreservesTheRecordedEndForAPendingBatch(t *testing.T) {
	cases := []struct {
		name      string
		record    bool
		end       error
		want      error
		forbidden error
	}{
		{name: "normal process exit", record: true, end: nil, want: controlplane.ErrTerminalProcessExited, forbidden: controlplane.ErrTerminalTargetEnded},
		{name: "target ended", record: true, end: apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "pod"), want: controlplane.ErrTerminalTargetEnded},
		{name: "executor unavailable", record: true, end: errors.New("the exec stream broke"), want: controlplane.ErrTerminalExecutorUnavailable},
		{name: "settlement without an end", record: false, want: controlplane.ErrTerminalChannelClosed},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			reader, writer := io.Pipe()
			t.Cleanup(func() { _ = reader.Close(); _ = writer.Close() })
			channel := &kubernetesChannel{stdin: writer, output: &lockedBuffer{}, done: make(chan error, 1), ended: make(chan struct{}), cancel: func() {}}
			wrote := false
			channel.beforeWrite = func() { wrote = true }
			result := make(chan controlplane.TerminalBatchResult, 1)
			channel.inputMu.Lock()
			channel.pending = &submittedTerminalBatch{ctx: context.Background(), sequence: 1, data: []byte("echo pending\n"), result: result}
			channel.inputMu.Unlock()
			if testCase.record {
				channel.recordEnd(testCase.end)
			}
			channel.Seal()
			var answer controlplane.TerminalBatchResult
			select {
			case answer = <-result:
			case <-time.After(3 * time.Second):
				t.Fatal("Seal did not complete the pending batch")
			}
			if !errors.Is(answer.Err, testCase.want) {
				t.Fatalf("pending batch error = %v, want %v", answer.Err, testCase.want)
			}
			if testCase.forbidden != nil && errors.Is(answer.Err, testCase.forbidden) {
				t.Fatalf("pending batch error = %v, must not be %v", answer.Err, testCase.forbidden)
			}
			if wrote {
				t.Fatal("Seal started writing a pending batch")
			}
			select {
			case extra := <-result:
				t.Fatalf("pending batch received a second result: %+v", extra)
			default:
			}
			channel.inputMu.Lock()
			pending, sealed := channel.pending, channel.sealed
			channel.inputMu.Unlock()
			if pending != nil || !sealed {
				t.Fatalf("after Seal pending=%v sealed=%v, want nil/sealed", pending, sealed)
			}
			if _, accepted := channel.Submit(context.Background(), 2, []byte("late\n")); accepted {
				t.Fatal("a batch entered after Seal")
			}
		})
	}
}

func submitTerminalBatch(t *testing.T, channel *kubernetesChannel, ctx context.Context, sequence uint64, data []byte) (controlplane.TerminalReceipt, error) {
	t.Helper()
	result, accepted := channel.Submit(ctx, sequence, data)
	if !accepted || result == nil {
		t.Fatalf("sequence %d was not handed to the executor slot", sequence)
	}
	select {
	case answer := <-result:
		return answer.Receipt, answer.Err
	case <-time.After(3 * time.Second):
		t.Fatalf("sequence %d produced no executor result", sequence)
		return controlplane.TerminalReceipt{}, nil
	}
}

// TestChannelSend__DistinguishesASettlementClosedWrite pins KOSD-C-90 and
// KOSD-C-93 at the executor seam: a stdin write released because settlement
// closed the channel is an unconfirmed batch rather than an independent
// executor failure, while an independent stream failure keeps its own
// classification.
// KOSD-TC-182.
func TestChannelSend__DistinguishesASettlementClosedWrite(t *testing.T) {
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	channel := &kubernetesChannel{stdin: writer, output: &lockedBuffer{}, done: done, cancel: func() {}}
	t.Cleanup(func() { _ = reader.Close(); _ = writer.Close() })

	started := make(chan struct{})
	channel.beforeWrite = func() { close(started) }
	result, accepted := channel.Submit(context.Background(), 1, []byte("blocked\n"))
	if !accepted {
		t.Fatal("sequence 1 was not handed to the executor slot")
	}
	<-started
	done <- nil
	if receipt, err := channel.Close(context.Background()); err != nil || receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("close = %+v, %v, want accepted", receipt, err)
	}
	var sendErr error
	select {
	case answer := <-result:
		sendErr = answer.Err
	case <-time.After(3 * time.Second):
		t.Fatal("the handed-off write did not return after settlement closed the channel")
	}
	if !errors.Is(sendErr, controlplane.ErrTerminalChannelClosed) || !errors.Is(sendErr, io.ErrClosedPipe) {
		t.Fatalf("send after close error = %v, want the channel-closed sentinel with io.ErrClosedPipe", sendErr)
	}
	if errors.Is(sendErr, controlplane.ErrTerminalExecutorUnavailable) {
		t.Fatalf("settlement close was classified as an executor failure: %v", sendErr)
	}
	if _, accepted := channel.Submit(context.Background(), 2, []byte("late\n")); accepted {
		t.Fatal("a batch entered after settlement sealed the channel")
	}

	brokenReader, brokenWriter := io.Pipe()
	t.Cleanup(func() { _ = brokenReader.Close(); _ = brokenWriter.Close() })
	_ = brokenReader.CloseWithError(errors.New("stream broke"))
	broken := &kubernetesChannel{stdin: brokenWriter, output: &lockedBuffer{}, done: make(chan error, 1), cancel: func() {}}
	if _, err := submitTerminalBatch(t, broken, context.Background(), 1, []byte("ls\n")); !errors.Is(err, controlplane.ErrTerminalExecutorUnavailable) || errors.Is(err, controlplane.ErrTerminalChannelClosed) {
		t.Fatalf("independent executor failure = %v, want executor unavailable only", err)
	}
}

// TestChannelSend__PreservesAKnownStreamEndAndReleasesBlockedWrites pins
// KOSD-C-90/KOSD-C-93 attribution: a blocked stdin write released by an actual
// stream end or known executor failure keeps that classification, instead of
// being mistaken for a settlement close.
// KOSD-TC-182.
func TestChannelSend__PreservesAKnownStreamEndAndReleasesBlockedWrites(t *testing.T) {
	run := func(t *testing.T, end error, want error, closed bool, forbidden error) {
		t.Helper()
		reader, writer := io.Pipe()
		t.Cleanup(func() { _ = reader.Close(); _ = writer.Close() })
		done := make(chan error, 1)
		channel := &kubernetesChannel{stdin: writer, output: &lockedBuffer{}, done: done, cancel: func() {}}
		started := make(chan struct{})
		channel.beforeWrite = func() { close(started) }
		result, accepted := channel.Submit(context.Background(), 1, []byte("blocked\n"))
		if !accepted {
			t.Fatal("sequence 1 was not handed to the executor slot")
		}
		<-started
		if closed {
			channel.closed.Store(true)
		}
		channel.recordEnd(end)
		select {
		case answer := <-result:
			if !errors.Is(answer.Err, want) {
				t.Fatalf("released write error = %v, want %v", answer.Err, want)
			}
			if errors.Is(answer.Err, controlplane.ErrTerminalChannelClosed) {
				t.Fatalf("released write error = %v, want the original stream classification", answer.Err)
			}
			if forbidden != nil && errors.Is(answer.Err, forbidden) {
				t.Fatalf("released write error = %v, must not be %v", answer.Err, forbidden)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the blocked write was not released by the stream end")
		}
	}
	t.Run("active normal end", func(t *testing.T) {
		run(t, nil, controlplane.ErrTerminalProcessExited, false, controlplane.ErrTerminalTargetEnded)
	})
	t.Run("known executor failure", func(t *testing.T) {
		run(t, errors.New("the exec stream broke"), controlplane.ErrTerminalExecutorUnavailable, false, controlplane.ErrTerminalChannelClosed)
	})
	t.Run("known executor failure while settlement closes", func(t *testing.T) {
		run(t, errors.New("the exec stream broke"), controlplane.ErrTerminalExecutorUnavailable, true, controlplane.ErrTerminalChannelClosed)
	})
}

// TestChannelClose__MapsTheStreamsEndToTheExecutorVocabulary pins KOSD-C-93:
// a clean end, EOF and a non-zero shell exit are all an ended session, while an
// executor failure is unknown with the unavailable error.
// KOSD-TC-182.
func TestChannelClose__MapsTheStreamsEndToTheExecutorVocabulary(t *testing.T) {
	clean := newChannel(t, make(chan error, 1))
	clean.recordEnd(nil)
	if receipt, err := clean.Close(context.Background()); err != nil ||
		receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("clean end = %+v, %v", receipt, err)
	}

	eof := newChannel(t, make(chan error, 1))
	eof.recordEnd(io.EOF)
	if receipt, err := eof.Close(context.Background()); err != nil ||
		receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("EOF = %+v, %v, want an ended session", receipt, err)
	}

	shell := newChannel(t, make(chan error, 1))
	shell.recordEnd(exitError{status: 2})
	if receipt, err := shell.Close(context.Background()); err != nil ||
		receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("shell exit = %+v, %v, want an ended session", receipt, err)
	}

	broken := newChannel(t, make(chan error, 1))
	broken.recordEnd(errors.New("the exec stream broke"))
	if receipt, err := broken.Close(context.Background()); err == nil ||
		!errors.Is(err, controlplane.ErrTerminalExecutorUnavailable) ||
		receipt.Result != controlplane.TerminalReceiptUnknown {
		t.Fatalf("executor failure = %+v, %v, want the unknown receipt", receipt, err)
	}

	// A stream that never ends is reported as unknown rather than hung forever.
	silent := newChannel(t, make(chan error, 1))
	receipt, err := silent.Close(context.Background())
	if err != nil || receipt.Result != controlplane.TerminalReceiptUnknown {
		t.Fatalf("silent stream = %+v, %v, want an unknown receipt", receipt, err)
	}
}

// TestClassifyAndIsExit__SeparateAnEndedTargetFromAnExecutorFailure pins the
// executor error vocabulary: absence and EOF are the target ended, a non-zero
// exit is not an executor failure, and anything else is unavailable.
// KOSD-TC-182.
func TestClassifyAndIsExit__SeparateAnEndedTargetFromAnExecutorFailure(t *testing.T) {
	if err := classify(nil); err != nil {
		t.Fatalf("classify(nil) = %v", err)
	}
	notFound := apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "pod")
	if err := classify(notFound); !errors.Is(err, controlplane.ErrTerminalTargetEnded) ||
		!errors.Is(err, notFound) {
		t.Fatalf("classify(not found) = %v, want the target ended carrying the cause", err)
	}
	if err := classify(io.EOF); !errors.Is(err, controlplane.ErrTerminalTargetEnded) {
		t.Fatalf("classify(EOF) = %v, want the target ended", err)
	}
	if err := classify(errors.New("connection reset")); !errors.Is(err, controlplane.ErrTerminalExecutorUnavailable) {
		t.Fatalf("classify(generic) = %v, want the executor unavailable", err)
	}
	if !isExit(exitError{status: 1}) {
		t.Fatal("a shell exit was not recognised")
	}
	if isExit(io.EOF) {
		t.Fatal("EOF was read as a shell exit")
	}
}

// TestLockedBuffer__KeepsBatchesApartAndReturnsCopies pins the output collector:
// one batch's output is cleared before the next, and a snapshot is a copy that
// a later write cannot change.
// KOSD-TC-182.
func TestLockedBuffer__KeepsBatchesApartAndReturnsCopies(t *testing.T) {
	buffer := &lockedBuffer{}
	if written, err := buffer.Write([]byte("first")); err != nil || written != 5 {
		t.Fatalf("write = %d, %v", written, err)
	}
	first := buffer.snapshot()
	buffer.reset()
	buffer.Write([]byte("second"))
	if string(first) != "first" {
		t.Fatalf("snapshot changed to %q after a later write", first)
	}
	if string(buffer.snapshot()) != "second" {
		t.Fatalf("second batch = %q, want only its own output", buffer.snapshot())
	}
}

// TestChannelOutput__DeliversContinuousOutputInOrder pins KOSD-C-90's stream
// output seam: output written without a batch is delivered in order, and
// stopping the stream releases a writer that no longer has a reader.
// KOSD-TC-188.
func TestChannelOutput__DeliversContinuousOutputInOrder(t *testing.T) {
	channel := newChannel(t, make(chan error, 1))
	output := channel.Output()
	if output == nil {
		t.Fatal("Output returned no channel")
	}
	if _, err := channel.output.Write([]byte("first")); err != nil {
		t.Fatalf("write first: %v", err)
	}
	if _, err := channel.output.Write([]byte("second")); err != nil {
		t.Fatalf("write second: %v", err)
	}
	for _, want := range []string{"first", "second"} {
		select {
		case got := <-output:
			if string(got) != want {
				t.Fatalf("stream output = %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %q", want)
		}
	}
	channel.output.stopStream()
	if _, err := channel.output.Write([]byte("after")); err != nil {
		t.Fatalf("write after stopStream: %v", err)
	}
}

// KOSD-TC-188 / KOSD-C-90: bytes collected before the stream is enabled are
// delivered first, in order, and the legacy batch buffer stops growing once
// continuous output owns them.
func TestLockedBuffer__FlushesPreStreamBytesBeforeContinuousOutput(t *testing.T) {
	buffer := &lockedBuffer{}
	if _, err := buffer.Write([]byte("before")); err != nil {
		t.Fatalf("write before stream: %v", err)
	}
	stream := buffer.enableStream()
	if snapshot := buffer.snapshot(); len(snapshot) != 0 {
		t.Fatalf("legacy buffer kept pre-stream bytes %q", snapshot)
	}
	select {
	case got := <-stream:
		if string(got) != "before" {
			t.Fatalf("pre-stream output = %q, want before", got)
		}
	case <-time.After(time.Second):
		t.Fatal("pre-stream bytes were not delivered")
	}
	if _, err := buffer.Write([]byte("after")); err != nil {
		t.Fatalf("write after stream: %v", err)
	}
	select {
	case got := <-stream:
		if string(got) != "after" {
			t.Fatalf("continuous output = %q, want after", got)
		}
	case <-time.After(time.Second):
		t.Fatal("continuous bytes were not delivered")
	}
	buffer.stopStream()
}

// KOSD-TC-188 / KOSD-C-90: the stream backlog stays bounded and applies
// backpressure while a reader consumes continuous output without drops.
func TestLockedBuffer__BoundsTheBacklogAndStreamsEveryChunk(t *testing.T) {
	t.Run("a full backlog blocks the writer", func(t *testing.T) {
		buffer := &lockedBuffer{}
		stream := buffer.enableStream()
		total := terminalStreamBufferChunks + 4
		completed := make(chan int, total)
		go func() {
			for index := range total {
				_, _ = buffer.Write([]byte{byte(index)})
				completed <- index + 1
			}
		}()
		for range terminalStreamBufferChunks {
			select {
			case <-completed:
			case <-time.After(time.Second):
				t.Fatal("a write within the backlog bound did not complete")
			}
		}
		select {
		case done := <-completed:
			t.Fatalf("write %d completed while the bounded stream was full", done)
		case <-time.After(50 * time.Millisecond):
		}
		buffer.stopStream()
		for range total - terminalStreamBufferChunks {
			select {
			case <-completed:
			case <-time.After(time.Second):
				t.Fatal("stopping the stream did not release the blocked writer")
			}
		}
		_ = stream
	})

	t.Run("continuous output is delivered without drops", func(t *testing.T) {
		buffer := &lockedBuffer{}
		stream := buffer.enableStream()
		const total = 64
		written := make(chan struct{})
		go func() {
			for index := range total {
				_, _ = buffer.Write([]byte{byte(index)})
			}
			close(written)
		}()
		for index := range total {
			select {
			case got := <-stream:
				if len(got) != 1 || got[0] != byte(index) {
					t.Fatalf("chunk %d = %v, want [%d]", index, got, index)
				}
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for chunk %d", index)
			}
		}
		select {
		case <-written:
		case <-time.After(time.Second):
			t.Fatal("writer did not finish after all chunks were consumed")
		}
		buffer.stopStream()
	})

	t.Run("legacy mode keeps per-batch output", func(t *testing.T) {
		buffer := &lockedBuffer{}
		if _, err := buffer.Write([]byte("batch-one")); err != nil {
			t.Fatalf("write batch one: %v", err)
		}
		if string(buffer.snapshot()) != "batch-one" {
			t.Fatalf("legacy snapshot = %q", buffer.snapshot())
		}
		buffer.reset()
		if _, err := buffer.Write([]byte("batch-two")); err != nil {
			t.Fatalf("write batch two: %v", err)
		}
		if string(buffer.snapshot()) != "batch-two" {
			t.Fatalf("legacy snapshot after reset = %q", buffer.snapshot())
		}
	})
}

// KOSD-TC-188 / KOSD-C-90: the output backlog is bounded from executor start,
// before the realtime stream enables, and enabling delivers the prefix in
// order without merging it into one oversized slot.
func TestLockedBuffer__BoundsPreStreamOutputAndPreservesChunkOrder(t *testing.T) {
	t.Run("pre-stream output blocks and then drains in order", func(t *testing.T) {
		buffer := &lockedBuffer{}
		total := terminalStreamBufferChunks + 1
		completed := make(chan int, total)
		go func() {
			for index := range total {
				_, _ = buffer.Write([]byte{byte(index)})
				completed <- index + 1
			}
		}()
		for range terminalStreamBufferChunks {
			select {
			case <-completed:
			case <-time.After(time.Second):
				t.Fatal("a pre-stream write within the backlog bound did not complete")
			}
		}
		select {
		case done := <-completed:
			t.Fatalf("pre-stream write %d completed while the backlog was full", done)
		case <-time.After(50 * time.Millisecond):
		}

		stream := buffer.enableStream()
		for index := range total {
			select {
			case got := <-stream:
				if len(got) != 1 || got[0] != byte(index) {
					t.Fatalf("pre-stream chunk %d = %v, want [%d]", index, got, index)
				}
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for pre-stream chunk %d", index)
			}
		}
		select {
		case <-completed:
		case <-time.After(time.Second):
			t.Fatal("the blocked pre-stream writer did not finish after draining")
		}
		if snapshot := buffer.snapshot(); len(snapshot) != 0 {
			t.Fatalf("legacy buffer kept pre-stream bytes %q", snapshot)
		}
		buffer.stopStream()
	})

	t.Run("a large pre-stream write is split into bounded chunks", func(t *testing.T) {
		buffer := &lockedBuffer{}
		written := append(make([]byte, 0, terminalStreamChunkBytes+5), make([]byte, terminalStreamChunkBytes+5)...)
		for index := range written {
			written[index] = byte(index)
		}
		if _, err := buffer.Write(written); err != nil {
			t.Fatalf("write before stream: %v", err)
		}
		stream := buffer.enableStream()
		receive := func(label string) []byte {
			select {
			case chunk := <-stream:
				return chunk
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for the %s", label)
				return nil
			}
		}
		first := receive("first chunk")
		if len(first) != terminalStreamChunkBytes {
			t.Fatalf("first pre-stream chunk is %d bytes, want %d", len(first), terminalStreamChunkBytes)
		}
		second := receive("second chunk")
		if len(first) != terminalStreamChunkBytes || len(second) != 5 {
			t.Fatalf("pre-stream chunk sizes = %d, %d; want %d, 5", len(first), len(second), terminalStreamChunkBytes)
		}
		for index := range first {
			if first[index] != byte(index) {
				t.Fatalf("first chunk byte %d = %d, want %d", index, first[index], byte(index))
			}
		}
		for index := range second {
			if second[index] != byte(terminalStreamChunkBytes+index) {
				t.Fatalf("second chunk byte %d = %d", index, second[index])
			}
		}
		buffer.stopStream()
	})
}

// KOSD-TC-188 / KOSD-C-90: a JSON session that never enables the stream keeps
// full per-batch output past the realtime backlog bound; reset keeps batches
// apart without blocking or truncating the snapshot.
func TestLockedBuffer__KeepsFullJSONBatchesBeyondStreamBacklog(t *testing.T) {
	channel := newChannel(t, make(chan error, 1))
	channel.UseBatchOutput()
	buffer := channel.output
	if stream := buffer.enableStream(); stream != nil {
		t.Fatal("a JSON batch collector offered a realtime stream")
	}
	const chunks = terminalStreamBufferChunks + 8
	writeBatch := func(seed byte) []byte {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			for index := 0; index < chunks; index++ {
				if _, err := buffer.Write([]byte{seed + byte(index)}); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("batch write: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("a full JSON batch blocked on the realtime backlog bound")
		}
		want := make([]byte, 0, chunks)
		for index := 0; index < chunks; index++ {
			want = append(want, seed+byte(index))
		}
		return want
	}
	first := writeBatch(1)
	if got := buffer.snapshot(); string(got) != string(first) {
		t.Fatalf("first JSON batch = %q, want all %d chunks %q", got, chunks, first)
	}
	buffer.reset()
	second := writeBatch(101)
	if got := buffer.snapshot(); string(got) != string(second) {
		t.Fatalf("second JSON batch = %q, want only %q", got, second)
	}
}

// TestChannelEnd__PublishesNormalExitAndExecutorFailures pins the end signal
// that lets a realtime stream write its terminal frame (KOSD-C-90, KOSD-C-93).
// KOSD-TC-188.
func TestChannelEnd__PublishesNormalExitAndExecutorFailures(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantEnded error
	}{
		{name: "clean exit"},
		{name: "EOF", err: io.EOF},
		{name: "shell exit", err: exitError{status: 2}},
		{name: "target ended", err: apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "pod"), wantEnded: controlplane.ErrTerminalTargetEnded},
		{name: "executor unavailable", err: errors.New("stream broke"), wantEnded: controlplane.ErrTerminalExecutorUnavailable},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			done := make(chan error, 1)
			channel := &kubernetesChannel{output: &lockedBuffer{}, done: done, ended: make(chan struct{})}
			channel.recordEnd(testCase.err)
			select {
			case <-channel.Ended():
			case <-time.After(time.Second):
				t.Fatal("Ended was not closed")
			}
			if got := channel.EndError(); (testCase.wantEnded == nil && got != nil) ||
				(testCase.wantEnded != nil && !errors.Is(got, testCase.wantEnded)) {
				t.Fatalf("EndError = %v, want %v", got, testCase.wantEnded)
			}
			if raw := <-done; raw != testCase.err {
				t.Fatalf("done = %v, want the raw stream error %v", raw, testCase.err)
			}
		})
	}
}
