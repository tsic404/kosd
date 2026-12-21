package change

import (
	"context"
	"time"
)

// Errors the offer ledger distinguishes (KOSD-C-141). The catalogue sync is the
// sole writer of the published state; a withdrawal that would break a
// pending confirmation is refused, so the confirmation can finish against the
// offered facts.
var (
	// ErrOfferStale marks a claim whose offer no longer matches the offered
	// digest and snapshot.
	ErrOfferStale = errOffer("the catalogue offer no longer matches")
	// ErrInstancePending marks a claim that would give an instance a second
	// pending confirmation while its first is still unknown.
	ErrInstancePending = errOffer("the instance already has a pending confirmation")
	// ErrRetryAccepted marks a retryUpgrade claim whose rollback already has an
	// accepted retry.
	ErrRetryAccepted = errOffer("a retryUpgrade of this rollback is already accepted")
	// ErrOfferNotPublished marks a claim against an offer the catalogue no
	// longer publishes.
	ErrOfferNotPublished = errOffer("the catalogue offer is not published")
	// ErrOfferPending marks a withdrawal that must wait for a confirmation to
	// finish, so the catalogue sync can defer it to a later round.
	ErrOfferPending = errOffer("the catalogue offer is held by a pending confirmation")
)

// errOffer is the shared carrier of the offer-claim errors.
type errOffer string

// Error implements the error interface.
func (e errOffer) Error() string { return string(e) }

// Offer is one catalogue offer fact as the control-plane database keeps it
// (KOSD-C-141). It is the published state of one (source, entry) pair: what the
// catalogue currently offers, the digest, the snapshot name and UID the
// definitionRef would point at, the offered version, and the monotonic offer
// revision that orders withdrawals against confirmations. The optional pending
// key holds the confirmation that reserved the offer; it is cleared when the
// confirmation is attributed.
type Offer struct {
	// Source and Entry identify the catalogue source and entry.
	Source string
	Entry  string
	// Digest is the currently offered package digest.
	Digest string
	// SnapshotName is the name of the upgrade-<base32> snapshot the offer
	// references.
	SnapshotName string
	// SnapshotUID is the UID of that snapshot object.
	SnapshotUID string
	// Version is the offered package version string.
	Version string
	// OfferRevision is the monotonic revision of the published state. It is
	// the shared ordering point of a withdrawal and a confirmation.
	OfferRevision int64
	// Published tells whether the offer is currently offered.
	Published bool
	// PendingKey is the confirmation that reserved the offer, or empty.
	PendingKey string
	// UpdatedAt is when the offer was last written.
	UpdatedAt time.Time
}

// OfferFacts is the minimal offer fact a confirmation claim carries: the
// facts the claim compares against the stored offer.
type OfferFacts struct {
	// Source, Entry and Digest identify the offer.
	Source string
	Entry  string
	Digest string
	// SnapshotName and SnapshotUID are the snapshot the confirmation is
	// ordering against.
	SnapshotName string
	SnapshotUID  string
	// OfferRevision is the revision the claim expects the offer to be at.
	OfferRevision int64
}

// OfferStore keeps the catalogue offer records in the control-plane database.
type OfferStore interface {
	// Get returns the offer of one (source, entry) pair, or nil when none is
	// stored.
	Get(ctx context.Context, source, entry string) (*Offer, error)
	// Put stores or replaces one offer, bumping its revision. The published
	// state and the offered facts are written atomically.
	Put(ctx context.Context, offer Offer, now time.Time) error
	// Withdraw unpublishes one offer. It returns ErrOfferNotPublished when the
	// offer is absent, and ErrOfferPending when a pending confirmation holds
	// it, so a withdrawal never commits while a confirmation is in flight
	// (KOSD-C-141).
	Withdraw(ctx context.Context, source, entry string, now time.Time) error
	// List returns every stored offer, so the catalogue sync can withdraw the
	// ones it no longer offers.
	List(ctx context.Context) ([]Offer, error)
}
