package terminal

import (
	"context"
	"errors"
	"io"
	"testing"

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
	if _, err := channel.Send(context.Background(), 1, []byte("echo hi\n")); err != nil {
		t.Fatalf("send: %v", err)
	}
	if output := channel.output.snapshot(); len(output) != 0 {
		t.Fatalf("output after a batch = %q, want the previous batch dropped", output)
	}

	// An ended stream is reported as the target gone, before anything is
	// written.
	broken := newChannel(t, make(chan error, 1))
	broken.done <- apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "pod")
	if receipt, err := broken.Send(context.Background(), 2, []byte("ls\n")); err == nil ||
		!errors.Is(err, controlplane.ErrTerminalTargetEnded) || receipt.Result != "" {
		t.Fatalf("send to an ended target = %+v, %v, want the target-ended refusal", receipt, err)
	}
	if output := broken.output.snapshot(); len(output) != 0 {
		t.Fatalf("a refused batch collected output %q", output)
	}

	// A cancelled context still returns the batch that was delivered.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	receipt, err := newChannel(t, make(chan error, 1)).Send(cancelled, 3, []byte("pwd\n"))
	if err != nil || receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("send with a cancelled context = %+v, %v, want the delivered batch", receipt, err)
	}
}

// TestChannelClose__MapsTheStreamsEndToTheExecutorVocabulary pins KOSD-C-93:
// a clean end, EOF and a non-zero shell exit are all an ended session, while an
// executor failure is unknown with the unavailable error.
// KOSD-TC-182.
func TestChannelClose__MapsTheStreamsEndToTheExecutorVocabulary(t *testing.T) {
	clean := newChannel(t, make(chan error, 1))
	clean.done <- nil
	if receipt, err := clean.Close(context.Background()); err != nil ||
		receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("clean end = %+v, %v", receipt, err)
	}

	eof := newChannel(t, make(chan error, 1))
	eof.done <- io.EOF
	if receipt, err := eof.Close(context.Background()); err != nil ||
		receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("EOF = %+v, %v, want an ended session", receipt, err)
	}

	shell := newChannel(t, make(chan error, 1))
	shell.done <- exitError{status: 2}
	if receipt, err := shell.Close(context.Background()); err != nil ||
		receipt.Result != controlplane.TerminalReceiptAccepted {
		t.Fatalf("shell exit = %+v, %v, want an ended session", receipt, err)
	}

	broken := newChannel(t, make(chan error, 1))
	broken.done <- errors.New("the exec stream broke")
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
