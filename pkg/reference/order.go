package reference

import (
	"context"
	"time"
)

// Pending is one admitted reference write whose result the uninstall side must
// know before it releases the referenced object (C-101). The record is written
// before the admission response allows the write, so a restart resumes from it.
type Pending struct {
	// ID is the running kernel's identifier of the request.
	ID string `json:"id"`
	// Target is the referenced object's key (group/kind/namespace/name).
	Target string `json:"target"`
	// TargetRef is the same object with its version.
	TargetRef ObjectRef `json:"targetRef"`
	// Referrer is the object the write creates or updates.
	Referrer ObjectRef `json:"referrer"`
	// Operation is CREATE or UPDATE.
	Operation string `json:"operation"`
	// BaseVersion is the referrer's version an update was based on; empty for a
	// create.
	BaseVersion string `json:"baseVersion"`
	// CreatedAt orders records for messages and cleanup.
	CreatedAt time.Time `json:"createdAt"`
}

// Outcome is the running kernel's terminal record of one request (C-101). A
// record is known only when the request has a storage terminal: committed means
// the write landed, rejected means the request was refused before it could
// commit. A timeout, an absent status or an unreadable record is unknown.
type Outcome struct {
	// Committed reports that the request changed the stored state.
	Committed bool `json:"committed"`
	// Rejected reports that the request terminally did not commit.
	Rejected bool `json:"rejected"`
}

// Known reports whether the record is a terminal the uninstall side may act on.
func (o Outcome) Known() bool {
	return o.Committed || o.Rejected
}

// Terminal reports the running kernel's terminal record of one request by the
// identifier the admission layer handed the gate (C-101). known is false when
// the record is not available; the caller keeps blocking, never releases.
type Terminal interface {
	Outcome(ctx context.Context, requestID string) (outcome Outcome, known bool, err error)
}

// Registry persists the pending writes across restarts (C-101). Implementations
// must keep a record until it is deleted, and Put must store the whole group of
// one request's records or none of them: a request that names several objects
// leaves no half-record set the uninstall side could never settle.
type Registry interface {
	// Put stores all records of one admission request atomically.
	Put(ctx context.Context, pendings []Pending) error
	// Delete removes one pending record: a request that names several
	// referenced objects has one record per object, and settling one object
	// must not release another (C-101).
	Delete(ctx context.Context, requestID, target string) error
	List(ctx context.Context) ([]Pending, error)
}
