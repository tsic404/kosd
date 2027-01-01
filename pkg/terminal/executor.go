// Package terminal implements the control plane's execution responsibility
// (ADR-043): a Pod session is an exec channel into the container the session
// names, and the credential boundary judge refuses a target whose isolation
// cannot be guaranteed.
package terminal

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/install"
)

// outputGrace bounds how long one batch waits for the target to produce output.
// A receipt says the batch was received, not that a command finished
// (KOSD-C-92), so this is a delivery window rather than a completion wait.
const outputGrace = 25 * time.Millisecond

// closeGrace bounds the wait for a channel to end once its input is closed.
const closeGrace = 2 * time.Second

// terminalStreamBufferChunks bounds the continuous output backlog; a full
// channel applies backpressure to the exec stream instead of growing with the
// total output (KOSD-C-90).
const terminalStreamBufferChunks = 16

// terminalStreamChunkBytes bounds one output chunk so a stream slot cannot
// carry unbounded bytes.
const terminalStreamChunkBytes = 64 * 1024

// terminalStreamBufferBytes bounds the whole continuous output backlog,
// including bytes produced before the realtime stream starts reading.
const terminalStreamBufferBytes = terminalStreamBufferChunks * terminalStreamChunkBytes

// Kubernetes executes Pod sessions through the runtime's exec subresource. It
// never runs a node shell: a node session's root shell can read the control
// plane's own credentials, which ADR-043 makes a boundary failure.
type Kubernetes struct {
	// Client reaches the runtime API.
	Client kubernetes.Interface
	// Config is the cluster connection the exec stream dials.
	Config *rest.Config
}

// Available implements controlplane.TerminalExecutor.
func (k *Kubernetes) Available(context.Context) *controlplane.Error { return nil }

// Open implements controlplane.TerminalExecutor. Only a Pod target has a
// container to exec into; a node target names an execution identity this
// executor cannot isolate.
func (k *Kubernetes) Open(ctx context.Context, target controlplane.TerminalTarget, _ string) (controlplane.TerminalChannel, error) {
	if k.Client == nil || k.Config == nil || target.Type != controlplane.TerminalTargetTypePod {
		return nil, controlplane.ErrTerminalExecutorUnavailable
	}
	request := k.Client.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(target.Namespace).
		Name(target.ID).
		SubResource("exec")
	request.VersionedParams(&corev1.PodExecOptions{
		Container: target.Container,
		Command:   []string{"/bin/sh"},
		Stdin:     true,
		Stdout:    true,
		Stderr:    true,
		TTY:       false,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(k.Config, http.MethodPost, request.URL())
	if err != nil {
		return nil, errors.Join(controlplane.ErrTerminalExecutorUnavailable, err)
	}
	stdinReader, stdinWriter := io.Pipe()
	output := &lockedBuffer{}
	done := make(chan error, 1)
	ended := make(chan struct{})
	streamContext, cancel := context.WithCancel(context.WithoutCancel(ctx))
	channel := &kubernetesChannel{stdin: stdinWriter, output: output, done: done, ended: ended, cancel: cancel}
	go func() {
		channel.recordEnd(executor.StreamWithContext(streamContext, remotecommand.StreamOptions{
			Stdin:  stdinReader,
			Stdout: output,
			Stderr: output,
		}))
	}()
	return channel, nil
}

// kubernetesChannel is one exec stream. Input is written to the container's
// stdin; output is collected between batches and never stored.
type kubernetesChannel struct {
	stdin    *io.PipeWriter
	output   *lockedBuffer
	done     chan error
	ended    chan struct{}
	endErrMu sync.Mutex
	endErr   error
	endSeen  bool
	cancel   context.CancelFunc
	stdinMu  sync.Once
	// closed records that settlement closed the channel. A write released by
	// that close is an unconfirmed batch, not an independent executor
	// failure (KOSD-C-90, KOSD-C-93).
	closed      atomic.Bool
	inputMu     sync.Mutex
	inputCond   *sync.Cond
	pending     *submittedTerminalBatch
	sealed      bool
	workerOnce  sync.Once
	beforeWrite func()
}

type submittedTerminalBatch struct {
	ctx      context.Context
	sequence uint64
	data     []byte
	result   chan controlplane.TerminalBatchResult
}

// Submit implements controlplane.TerminalChannel. The batch enters the single
// pending slot without waiting for the worker, stdin I/O, or a receipt.
func (c *kubernetesChannel) Submit(ctx context.Context, sequence uint64, data []byte) (<-chan controlplane.TerminalBatchResult, bool) {
	c.inputMu.Lock()
	defer c.inputMu.Unlock()
	if c.sealed || c.pending != nil || ctx.Err() != nil {
		return nil, false
	}
	if c.inputCond == nil {
		c.inputCond = sync.NewCond(&c.inputMu)
	}
	batch := &submittedTerminalBatch{
		ctx:      ctx,
		sequence: sequence,
		data:     append([]byte(nil), data...),
		result:   make(chan controlplane.TerminalBatchResult, 1),
	}
	c.pending = batch
	c.workerOnce.Do(func() { go c.runInputs() })
	c.inputCond.Signal()
	return batch.result, true
}

// Seal implements controlplane.TerminalChannel. Admission and dequeue stop in
// this one short critical section; a batch still waiting in the slot is
// completed once and never starts.
func (c *kubernetesChannel) Seal() {
	c.inputMu.Lock()
	defer c.inputMu.Unlock()
	if c.sealed {
		return
	}
	c.sealed = true
	if c.pending != nil {
		batch := c.pending
		c.pending = nil
		err := c.streamEnd()
		if err == nil {
			err = errors.Join(controlplane.ErrTerminalChannelClosed, io.ErrClosedPipe)
		}
		batch.result <- controlplane.TerminalBatchResult{
			Err: err,
		}
	}
	if c.inputCond != nil {
		c.inputCond.Broadcast()
	}
}

func (c *kubernetesChannel) runInputs() {
	for {
		c.inputMu.Lock()
		for c.pending == nil && !c.sealed {
			if c.inputCond == nil {
				c.inputCond = sync.NewCond(&c.inputMu)
			}
			c.inputCond.Wait()
		}
		if c.sealed {
			c.inputMu.Unlock()
			return
		}
		batch := c.pending
		c.pending = nil
		c.inputMu.Unlock()
		receipt, err := c.send(batch.ctx, batch.data)
		batch.result <- controlplane.TerminalBatchResult{Receipt: receipt, Err: err}
	}
}

// send executes one already-dequeued batch. It holds no channel input lock, so
// settlement's Seal stays non-blocking while Close releases a blocked write.
func (c *kubernetesChannel) send(ctx context.Context, data []byte) (controlplane.TerminalReceipt, error) {
	if err := c.finished(); err != nil {
		return controlplane.TerminalReceipt{}, err
	}
	c.output.reset()
	if c.beforeWrite != nil {
		c.beforeWrite()
	}
	if _, err := c.stdin.Write(data); err != nil {
		return controlplane.TerminalReceipt{}, c.writeFailure(err)
	}
	select {
	case <-ctx.Done():
		return controlplane.TerminalReceipt{Result: controlplane.TerminalReceiptAccepted, Output: c.output.snapshot()}, nil
	case <-time.After(outputGrace):
	}
	return controlplane.TerminalReceipt{
		Result: controlplane.TerminalReceiptAccepted,
		Output: c.output.snapshot(),
	}, nil
}

func (c *kubernetesChannel) writeFailure(err error) error {
	if end := c.streamEnd(); end != nil {
		return end
	}
	if c.closed.Load() {
		return errors.Join(controlplane.ErrTerminalChannelClosed, err)
	}
	return classify(err)
}

func (c *kubernetesChannel) streamEnd() error {
	c.endErrMu.Lock()
	seen, endErr := c.endSeen, c.endErr
	c.endErrMu.Unlock()
	if !seen {
		return nil
	}
	if endErr != nil {
		return endErr
	}
	return controlplane.ErrTerminalProcessExited
}

// Close implements controlplane.TerminalChannel. The stream ending is the
// channel's end; a target that was already gone is reported as ended.
func (c *kubernetesChannel) Close(context.Context) (controlplane.TerminalReceipt, error) {
	defer c.cancel()
	c.output.stopStream()
	c.Seal()
	c.closed.Store(true)
	c.closeStdin()
	select {
	case err := <-c.done:
		if err != nil && !errors.Is(err, io.EOF) && !isExit(err) {
			return controlplane.TerminalReceipt{Result: controlplane.TerminalReceiptUnknown}, classify(err)
		}
		return controlplane.TerminalReceipt{Result: controlplane.TerminalReceiptAccepted}, nil
	case <-time.After(closeGrace):
		return controlplane.TerminalReceipt{Result: controlplane.TerminalReceiptUnknown}, nil
	}
}

func (c *kubernetesChannel) closeStdin() {
	if c.stdin == nil {
		return
	}
	c.stdinMu.Do(func() { _ = c.stdin.Close() })
}

// Output implements controlplane.TerminalOutputStream: it turns on the
// continuous output collector for a terminal-v1 stream (KOSD-C-90).
func (c *kubernetesChannel) Output() <-chan []byte {
	return c.output.enableStream()
}

// UseBatchOutput switches the collector to legacy per-batch output once JSON
// attach locks that mode, so startup output is never blocked waiting for a
// realtime stream that will not be enabled.
func (c *kubernetesChannel) UseBatchOutput() {
	c.output.enableBatch()
}

// Ended implements controlplane.TerminalEndStream.
func (c *kubernetesChannel) Ended() <-chan struct{} { return c.ended }

// EndError reports the normalized failure that ended the execution stream, or
// nil for a normal process exit (KOSD-C-90, KOSD-C-93).
func (c *kubernetesChannel) EndError() error {
	c.endErrMu.Lock()
	defer c.endErrMu.Unlock()
	return c.endErr
}

// recordEnd publishes the exec stream's end to the batch and stream readers.
func (c *kubernetesChannel) recordEnd(err error) {
	var normalized error
	if err != nil && !errors.Is(err, io.EOF) && !isExit(err) {
		normalized = classify(err)
	}
	c.endErrMu.Lock()
	c.endErr = normalized
	c.endSeen = true
	c.endErrMu.Unlock()
	c.closeStdin()
	if c.done != nil {
		c.done <- err
	}
	if c.ended != nil {
		close(c.ended)
	}
}

// finished reports the stream's error once it ended.
func (c *kubernetesChannel) finished() error {
	if end := c.streamEnd(); end != nil {
		return end
	}
	return nil
}

// classify maps an exec failure to the executor vocabulary (KOSD-C-93).
func classify(err error) error {
	switch {
	case err == nil:
		return nil
	case apierrors.IsNotFound(err), errors.Is(err, io.EOF):
		return errors.Join(controlplane.ErrTerminalTargetEnded, err)
	default:
		return errors.Join(controlplane.ErrTerminalExecutorUnavailable, err)
	}
}

// isExit reports a non-zero shell exit, which ends the channel but is not an
// executor failure.
func isExit(err error) bool {
	var exit interface{ ExitStatus() int }
	return errors.As(err, &exit)
}

// lockedBuffer collects output between two batches for legacy JSON mode and
// hands output to a bounded stream channel once terminal-v1 is enabled.
type lockedBuffer struct {
	mu            sync.Mutex
	sendMu        sync.Mutex
	cond          *sync.Cond
	buf           []byte
	prefixChunks  [][]byte
	prefixBytes   int
	streamEnabled bool
	batchMode     bool
	stopped       bool
	stream        chan []byte
	streamDone    chan struct{}
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	b.sendMu.Lock()
	defer b.sendMu.Unlock()
	for offset := 0; offset < len(data); {
		size := min(len(data)-offset, terminalStreamChunkBytes)
		chunk := append([]byte(nil), data[offset:offset+size]...)
		b.writeChunk(chunk)
		offset += size
	}
	return len(data), nil
}

func (b *lockedBuffer) writeChunk(chunk []byte) {
	b.mu.Lock()
	for {
		if b.stopped {
			b.mu.Unlock()
			return
		}
		if b.streamEnabled {
			stream, done := b.stream, b.streamDone
			b.mu.Unlock()
			if stream != nil {
				select {
				case stream <- chunk:
				case <-done:
				}
			} else if done != nil {
				<-done
			}
			return
		}
		if b.batchMode {
			b.buf = append(b.buf, chunk...)
			b.mu.Unlock()
			return
		}
		if len(b.prefixChunks) < terminalStreamBufferChunks && b.prefixBytes+len(chunk) <= terminalStreamBufferBytes {
			b.prefixChunks = append(b.prefixChunks, chunk)
			b.prefixBytes += len(chunk)
			b.buf = append(b.buf, chunk...)
			b.mu.Unlock()
			return
		}
		if b.cond == nil {
			b.cond = sync.NewCond(&b.mu)
		}
		b.cond.Wait()
	}
}

// enableBatch switches an unopened collector to legacy JSON batch semantics:
// per-batch output is unbounded until reset, never split or blocked on the
// startup stream bound.
func (b *lockedBuffer) enableBatch() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.streamEnabled || b.batchMode {
		return
	}
	b.batchMode = true
	b.prefixChunks = nil
	b.prefixBytes = 0
	if b.cond != nil {
		b.cond.Broadcast()
	}
}

// enableStream turns on continuous output collection and returns the channel
// the realtime stream reads (KOSD-C-90). Bytes collected before enabling are
// delivered first, in order, and the legacy batch buffer stops growing.
func (b *lockedBuffer) enableStream() <-chan []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.streamEnabled {
		return b.stream
	}
	if b.batchMode {
		return nil
	}
	b.stream = make(chan []byte, terminalStreamBufferChunks)
	b.streamDone = make(chan struct{})
	b.streamEnabled = true
	for _, chunk := range b.prefixChunks {
		b.stream <- chunk
	}
	b.prefixChunks = nil
	b.prefixBytes = 0
	b.buf = nil
	if b.cond != nil {
		b.cond.Broadcast()
	}
	return b.stream
}

// stopStream releases a writer blocked on a stream that no longer has a
// reader (for example when the session ends).
func (b *lockedBuffer) stopStream() {
	b.mu.Lock()
	b.stopped = true
	done := b.streamDone
	b.stream = nil
	b.streamDone = nil
	b.streamEnabled = false
	b.prefixChunks = nil
	b.prefixBytes = 0
	b.buf = nil
	if b.cond != nil {
		b.cond.Broadcast()
	}
	b.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (b *lockedBuffer) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.streamEnabled {
		return
	}
	b.batchMode = true
	b.buf = b.buf[:0]
	b.prefixChunks = nil
	b.prefixBytes = 0
	if b.cond != nil {
		b.cond.Broadcast()
	}
}

func (b *lockedBuffer) snapshot() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.streamEnabled {
		return nil
	}
	return append([]byte(nil), b.buf...)
}

// Boundary is the ADR-043 credential-isolation judge. A node shell is
// root@node and a container shell runs as the Pod's container; either can read
// values KOSD-C-14 keeps away from the browser. The judge refuses a node until
// the deployment declares its isolation, and refuses a Pod whose container can
// read the control plane's credential, an application sensitive parameter, or
// host files that carry either.
type Boundary struct {
	// NodeIsolated asserts that root@node cannot read the control plane's
	// credentials or application sensitive parameters.
	NodeIsolated bool
}

// Judge implements controlplane.CredentialBoundary.
func (b Boundary) Judge(_ context.Context, observed controlplane.TerminalBoundaryTarget) *controlplane.Error {
	if observed.Target.Type == controlplane.TerminalTargetTypeNode {
		if !b.NodeIsolated {
			return boundaryRefusal("节点执行身份无法与控制面凭据隔离，已拒绝连接")
		}
		return nil
	}
	if observed.Sensitive {
		return boundaryRefusal("应用敏感参数可被容器读取，已拒绝连接")
	}
	if podExposesProtectedValues(observed.Pod, observed.Target.Container) {
		return boundaryRefusal("容器可读取控制面凭据或受保护的存储值，已拒绝连接")
	}
	return nil
}

// boundaryRefusal is the one KOSD-C-93 answer for a target whose isolation
// cannot be guaranteed.
func boundaryRefusal(message string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeTerminalCredentialBoundaryUnavailable,
		Message:     message,
		Stage:       controlplane.StageConnect,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// podExposesProtectedValues reports whether the selected container can read
// the control plane's credential, a service account token, or a Secret that may
// carry one (ADR-043, KOSD-C-14, KOSD-F-9). An application sensitive parameter
// is judged from the owning application's definition before this check, so a
// plain ConfigMap mount is not itself a refusal. A fact the judge cannot read
// is a refusal, never an assumption of isolation.
func podExposesProtectedValues(pod map[string]any, container string) bool {
	if len(pod) == 0 {
		return true
	}
	if nestedString(pod, "metadata", "labels", "app") == install.ControlPlaneName ||
		nestedString(pod, "spec", "serviceAccountName") == install.ControlPlaneServiceAccount {
		return true
	}
	spec, _ := pod["spec"].(map[string]any)
	if spec == nil {
		return true
	}
	if truthy(spec["hostNetwork"]) || truthy(spec["hostPID"]) || truthy(spec["hostIPC"]) {
		return true
	}
	volumes := map[string]map[string]any{}
	for _, volume := range mapsOf(spec["volumes"]) {
		if name := stringOf(volume["name"]); name != "" {
			volumes[name] = volume
		}
	}
	for _, declared := range mapsOf(spec["containers"]) {
		if stringOf(declared["name"]) != container {
			continue
		}
		if security, ok := declared["securityContext"].(map[string]any); ok && truthy(security["privileged"]) {
			return true
		}
		for _, env := range mapsOf(declared["env"]) {
			if stringOf(env["name"]) == "KUBECONFIG" && strings.HasPrefix(stringOf(env["value"]), "/etc/kos/managed") {
				return true
			}
			if valueFrom, ok := env["valueFrom"].(map[string]any); ok {
				if valueFrom["secretKeyRef"] != nil {
					return true
				}
			}
		}
		for _, from := range mapsOf(declared["envFrom"]) {
			if from["secretRef"] != nil {
				return true
			}
		}
		for _, mount := range mapsOf(declared["volumeMounts"]) {
			volume := volumes[stringOf(mount["name"])]
			if volume == nil {
				continue
			}
			if volume["hostPath"] != nil || volume["secret"] != nil {
				return true
			}
			if projected, ok := volume["projected"].(map[string]any); ok {
				for _, source := range mapsOf(projected["sources"]) {
					// A projected service account token is the default
					// kube-api-access volume shape, so it cannot be filtered
					// by the control plane's own ServiceAccount name.
					if source["secret"] != nil || source["serviceAccountToken"] != nil {
						return true
					}
				}
			}
		}
		return false
	}
	return true
}

// nestedString reads one nested string field; a missing field is empty.
func nestedString(object map[string]any, path ...string) string {
	current := any(object)
	for _, key := range path {
		nested, ok := current.(map[string]any)
		if !ok {
			return ""
		}
		current = nested[key]
	}
	return stringOf(current)
}

// stringOf reads a string value; any other type is empty.
func stringOf(value any) string {
	text, _ := value.(string)
	return text
}

// truthy reports a boolean field's value; a non-boolean is false.
func truthy(value any) bool {
	flag, _ := value.(bool)
	return flag
}

// mapsOf reads a list of objects; a non-list is empty.
func mapsOf(value any) []map[string]any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	objects := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if object, ok := item.(map[string]any); ok {
			objects = append(objects, object)
		}
	}
	return objects
}
