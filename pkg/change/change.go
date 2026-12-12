// Package change keeps the instance change records of KOSD-C-123: one row per
// accepted lifecycle change and one per confirmable result, together with the
// instance identity and the visibility the instance had when the record was
// written. Keeping the identity is what stops a same-name reinstall from
// inheriting the history of an instance that is gone.
package change

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/tsic404/kosd/api/v1beta1"
)

// Kind names the lifecycle change one record describes (C-123). An automatic
// rollback and a rollback the user asked for are different kinds, so a reader
// never has to infer one from the other.
type Kind string

const (
	// KindInstall is an application's first installation.
	KindInstall Kind = "install"
	// KindUpgrade is an upgrade the spec requested.
	KindUpgrade Kind = "upgrade"
	// KindAutoRollback is the rollback the reconciler runs after a failed
	// upgrade (C-34).
	KindAutoRollback Kind = "autoRollback"
	// KindUserRollback is the rollback a user preflighted and confirmed
	// (C-120).
	KindUserRollback Kind = "userRollback"
	// KindUninstall is an uninstall of the instance (C-122).
	KindUninstall Kind = "uninstall"
)

// State is how far one change got (C-123). Accepted means the change entered
// execution; ready and failed are its confirmable results.
type State string

const (
	// StateAccepted marks a change that was accepted and is running.
	StateAccepted State = "accepted"
	// StateReady marks a change whose result is confirmed.
	StateReady State = "ready"
	// StateFailed marks a change that did not reach its result; Reason says
	// why.
	StateFailed State = "failed"
)

// Record is one instance change as the control plane keeps it (C-123). It
// carries no config value: the redaction rule of C-14 applies to the record
// exactly as it applies to the audit trail.
type Record struct {
	// ID is the stable identity of the record.
	ID string `json:"id"`
	// Kind is the lifecycle change.
	Kind Kind `json:"kind"`
	// State is the point the change reached.
	State State `json:"state"`
	// Instance identifies the application instance the change belongs to.
	Instance v1beta1.ObjectRef `json:"instance"`
	// InstanceUID is the instance identity the record was written for, which
	// a same-name reinstall never reuses.
	InstanceUID string `json:"instanceUID"`
	// Owner is the owner the instance had when the change happened (C-60).
	Owner string `json:"owner,omitempty"`
	// FromVersion and ToVersion are the package digests the change moved
	// between; either may be empty for an install or an uninstall.
	FromVersion string `json:"fromVersion,omitempty"`
	ToVersion   string `json:"toVersion,omitempty"`
	// Reason explains a failed change. It never carries a config value.
	Reason string `json:"reason,omitempty"`
	// Actor is the principal the change is attributed to.
	Actor string `json:"actor,omitempty"`
	// OccurredAt is when the change reached this state.
	OccurredAt time.Time `json:"occurredAt"`
	// Members and AllowGuests are the visibility the instance had when the
	// record was written, so its history stays readable by the rule that
	// applied (C-59, C-123).
	Members     []string `json:"members,omitempty"`
	AllowGuests bool     `json:"allowGuests,omitempty"`
	// DedupeKey identifies one logical change: a reconciler round that repeats
	// is stored once, so a bounded requeue never grows the history (C-12).
	DedupeKey string `json:"-"`
}

// Store keeps the records. A nil store keeps no history; the lifecycle itself
// is unaffected.
type Store interface {
	// Append stores one record and reports whether it created a new row. A
	// record whose DedupeKey is already stored changes nothing.
	Append(ctx context.Context, record Record) (bool, error)
	// Changes returns the records of every instance that has been called
	// namespace/name, oldest first. The caller filters by instance identity,
	// because a deleted instance's records outlive its name.
	Changes(ctx context.Context, namespace, name string) ([]Record, error)
}

// Recorder receives the records the application reconciler writes (C-123). A
// nil recorder keeps no history and never blocks a round: the record is a read
// fact, not part of the correctness path of the objects.
type Recorder interface {
	Record(ctx context.Context, record Record)
}

// New builds the record of one change of one instance (C-123). request
// identifies the request cycle a change belongs to, so two rollbacks of the same
// target stay two records; an empty value is a change the lifecycle state alone
// identifies.
func New(application *v1beta1.Application, kind Kind, state State, request, from, to, reason, actor string, at time.Time) Record {
	identity := string(application.UID)
	if identity == "" {
		identity = application.Namespace + "/" + application.Name
	}
	key := identity + "|" + string(kind) + "|" + string(state) + "|" + request + "|" + from + "|" + to
	sum := sha256.Sum256([]byte(key))
	digest := hex.EncodeToString(sum[:12])
	return Record{
		ID:          "change-" + digest,
		DedupeKey:   key,
		Kind:        kind,
		State:       state,
		Instance:    v1beta1.ObjectRef{Group: "kos.tsic.top", Version: "v1beta1", Kind: "Application", Namespace: application.Namespace, Name: application.Name},
		InstanceUID: string(application.UID),
		Owner:       application.Spec.Owner,
		FromVersion: from,
		ToVersion:   to,
		Reason:      reason,
		Actor:       actor,
		OccurredAt:  at.UTC(),
		Members:     append([]string(nil), application.Spec.Visibility.Members...),
		AllowGuests: application.Spec.Visibility.AllowGuests,
	}
}
