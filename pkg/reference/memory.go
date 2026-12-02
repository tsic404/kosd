package reference

import (
	"context"
	"sort"
	"sync"
)

// MemoryRegistry keeps pending writes for one process. It is the test double for
// a persistent registry and the fallback a process without a cluster store uses;
// a production process wires a durable one.
type MemoryRegistry struct {
	mu      sync.Mutex
	entries map[string]Pending
}

// Put records one request's pending writes. The whole group is stored or none
// of it is (C-101).
func (r *MemoryRegistry) Put(_ context.Context, pendings []Pending) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries == nil {
		r.entries = map[string]Pending{}
	}
	for _, pending := range pendings {
		r.entries[pending.ID+"|"+pending.Target] = pending
	}
	return nil
}

// Delete removes one record of one request.
func (r *MemoryRegistry) Delete(_ context.Context, requestID, target string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, requestID+"|"+target)
	return nil
}

// List returns the pending writes ordered by creation.
func (r *MemoryRegistry) List(context.Context) ([]Pending, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entries := make([]Pending, 0, len(r.entries))
	for _, pending := range r.entries {
		entries = append(entries, pending)
	}
	sort.SliceStable(entries, func(left, right int) bool {
		return entries[left].CreatedAt.Before(entries[right].CreatedAt)
	})
	return entries, nil
}

// MemoryTerminal reports outcomes a case set for the running kernel's record.
type MemoryTerminal struct {
	mu       sync.Mutex
	outcomes map[string]Outcome
}

// Record stores one request's terminal outcome.
func (t *MemoryTerminal) Record(requestID string, outcome Outcome) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.outcomes == nil {
		t.outcomes = map[string]Outcome{}
	}
	t.outcomes[requestID] = outcome
}

// Outcome implements Terminal.
func (t *MemoryTerminal) Outcome(_ context.Context, requestID string) (Outcome, bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	outcome, ok := t.outcomes[requestID]
	return outcome, ok, nil
}
