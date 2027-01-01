package controlplane

import (
	"context"
	"errors"
	"io"
	"sync"
)

type terminalTestBatch struct {
	sequence uint64
	data     []byte
	result   chan TerminalBatchResult
}

// terminalTestChannelCore is the executor side shared by every test channel:
// one non-blocking pending slot, one serialized worker, and a seal that closes
// admission and dequeue together.
type terminalTestChannelCore struct {
	mu            sync.Mutex
	cond          *sync.Cond
	pending       *terminalTestBatch
	sealed        bool
	workerOnce    sync.Once
	executor      func(sequence uint64, data []byte) (TerminalReceipt, error)
	beforeDequeue func(sequence uint64)
	beforeExecute func(sequence uint64)
	sealError     func() error
	submitCalls   int
	handedOff     int
}

func (c *terminalTestChannelCore) initLocked() {
	if c.cond == nil {
		c.cond = sync.NewCond(&c.mu)
	}
}

func (c *terminalTestChannelCore) submit(
	ctx context.Context,
	sequence uint64,
	data []byte,
	execute func(sequence uint64, data []byte) (TerminalReceipt, error),
) (<-chan TerminalBatchResult, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	c.submitCalls++
	if c.sealed || c.pending != nil {
		return nil, false
	}
	c.executor = execute
	batch := &terminalTestBatch{
		sequence: sequence,
		data:     append([]byte(nil), data...),
		result:   make(chan TerminalBatchResult, 1),
	}
	c.pending = batch
	c.handedOff++
	c.workerOnce.Do(func() { go c.worker() })
	c.cond.Signal()
	return batch.result, true
}

func (c *terminalTestChannelCore) worker() {
	for {
		c.mu.Lock()
		c.initLocked()
		for c.pending == nil && !c.sealed {
			c.cond.Wait()
		}
		if c.sealed {
			c.mu.Unlock()
			return
		}
		batch := c.pending
		beforeDequeue := c.beforeDequeue
		c.mu.Unlock()
		if beforeDequeue != nil {
			beforeDequeue(batch.sequence)
		}
		c.mu.Lock()
		if c.sealed {
			c.mu.Unlock()
			return
		}
		if c.pending != batch {
			c.mu.Unlock()
			continue
		}
		c.pending = nil
		execute := c.executor
		beforeExecute := c.beforeExecute
		c.mu.Unlock()
		if beforeExecute != nil {
			beforeExecute(batch.sequence)
		}
		receipt, err := execute(batch.sequence, batch.data)
		batch.result <- TerminalBatchResult{Receipt: receipt, Err: err}
	}
}

func (c *terminalTestChannelCore) seal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	if c.sealed {
		return
	}
	c.sealed = true
	if c.pending != nil {
		batch := c.pending
		c.pending = nil
		failure := errors.Join(ErrTerminalChannelClosed, io.ErrClosedPipe)
		if c.sealError != nil {
			if known := c.sealError(); known != nil {
				failure = known
			}
		}
		batch.result <- TerminalBatchResult{
			Err: failure,
		}
	}
	c.cond.Broadcast()
}

func (c *terminalTestChannelCore) submitCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.submitCalls
}

func (c *terminalTestChannelCore) handedOffCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handedOff
}
