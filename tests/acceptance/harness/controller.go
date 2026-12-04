package harness

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/reconcile"
)

// ReconcileRound is one completed round a recorded controller saw.
type ReconcileRound struct {
	Kind      string
	Namespace string
	Name      string
	Started   time.Time
	Finished  time.Time
}

// RecordedController is a reconciler an acceptance case supplies as the
// implementation of one declared extension controller. It records every round
// and can hold a round open, so a case observes the merge and disable rules of
// KOSD-C-79 and KOSD-C-80 from the outside.
//
// It implements reconcile.Reconciler; every mutation is safe for the controller
// loop's worker goroutine.
type RecordedController struct {
	mu         sync.Mutex
	rounds     []ReconcileRound
	active     int
	peak       int
	gate       chan struct{}
	wake       chan struct{}
	canceled   bool
	cancelOnce sync.Once
	onRound    func(context.Context, reconcile.Request)
	finished   chan struct{}
}

// NewRecordedController builds an empty recording reconciler.
func NewRecordedController() *RecordedController {
	return &RecordedController{
		wake: make(chan struct{}, 1),
	}
}

// Reconcile implements reconcile.Reconciler: it records the round, optionally
// runs the case's write, and holds the round open while a gate is installed.
func (r *RecordedController) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	round := ReconcileRound{Kind: request.Kind, Namespace: request.Namespace, Name: request.Name, Started: time.Now()}
	r.mu.Lock()
	r.rounds = append(r.rounds, round)
	r.active++
	if r.active > r.peak {
		r.peak = r.active
	}
	index := len(r.rounds) - 1
	gate := r.gate
	hook := r.onRound
	r.mu.Unlock()
	r.wakeUp()

	if hook != nil {
		hook(ctx, request)
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			// The controller loop was cancelled while this round was open,
			// which is what a disabled component does (KOSD-C-80). A round
			// that merely spent its own budget is not the loop's withdrawal,
			// so only a cancelled parent counts. Let the round finish normally
			// either way.
			if errors.Is(ctx.Err(), context.Canceled) {
				r.markCanceled()
			}
			<-gate
		}
	}

	r.mu.Lock()
	r.rounds[index].Finished = time.Now()
	r.active--
	r.mu.Unlock()
	return reconcile.Result{}, nil
}

// OnRound installs the write one round performs. The hook runs inside the
// controller's worker, so a case can attempt a write as the extension
// controller's own subject (KOSD-C-03).
func (r *RecordedController) OnRound(hook func(context.Context, reconcile.Request)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onRound = hook
}

// Hold keeps every round that starts from now open until the returned release
// runs. The release is idempotent and registered with the case, so a failed
// assertion cannot leave a worker blocked.
func (r *RecordedController) Hold(t *testing.T) func() {
	t.Helper()
	gate := make(chan struct{})
	r.mu.Lock()
	r.gate = gate
	r.mu.Unlock()
	var once sync.Once
	release := func() {
		once.Do(func() {
			r.mu.Lock()
			if r.gate == gate {
				r.gate = nil
			}
			r.mu.Unlock()
			close(gate)
		})
	}
	t.Cleanup(release)
	return release
}

// markCanceled records that a held round saw its controller cancelled.
func (r *RecordedController) markCanceled() {
	r.cancelOnce.Do(func() {
		r.mu.Lock()
		r.canceled = true
		r.mu.Unlock()
		r.wakeUp()
	})
}

// WaitCanceled waits until a held round observed its controller cancelled. A
// case uses it as the synchronization point that a disabled component's loop
// is gone, which the component status write alone does not prove.
func (r *RecordedController) WaitCanceled(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r.mu.Lock()
		canceled := r.canceled
		r.mu.Unlock()
		if canceled {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the held round never observed its controller cancelled")
		}
		select {
		case <-r.wake:
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Rounds returns a copy of every round so far.
func (r *RecordedController) Rounds() []ReconcileRound {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]ReconcileRound(nil), r.rounds...)
}

// PeakConcurrency reports the greatest number of rounds that ran at once.
func (r *RecordedController) PeakConcurrency() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.peak
}

// WaitForRounds waits until at least count rounds completed.
func (r *RecordedController) WaitForRounds(t *testing.T, count int, timeout time.Duration) []ReconcileRound {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rounds := r.Rounds()
		if len(rounds) >= count {
			return rounds
		}
		if time.Now().After(deadline) {
			t.Fatalf("controller saw %d rounds %v, want at least %d", len(rounds), names(rounds), count)
		}
		select {
		case <-r.wake:
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// WaitForObject waits until at least one round names the object.
func (r *RecordedController) WaitForObject(t *testing.T, name string, timeout time.Duration) ReconcileRound {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, round := range r.Rounds() {
			if round.Name == name {
				return round
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("controller never reconciled %q; rounds = %v", name, names(r.Rounds()))
		}
		select {
		case <-r.wake:
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// RequireNoRounds asserts no further round starts inside the window. The wait
// is what gives a wrongly delivered change time to arrive.
func (r *RecordedController) RequireNoRounds(t *testing.T, window time.Duration) {
	t.Helper()
	before := len(r.Rounds())
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		if len(r.Rounds()) != before {
			t.Fatalf("controller ran a round it should not have: %v", names(r.Rounds()))
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// WaitIdle waits until no round is running.
func (r *RecordedController) WaitIdle(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r.mu.Lock()
		active := r.active
		r.mu.Unlock()
		if active == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("controller still runs %d rounds", active)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (r *RecordedController) wakeUp() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func names(rounds []ReconcileRound) []string {
	out := make([]string, 0, len(rounds))
	for _, round := range rounds {
		out = append(out, round.Kind+"/"+round.Namespace+"/"+round.Name)
	}
	return out
}
