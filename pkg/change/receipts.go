package change

import (
	"context"
	"time"
)

// Receipt state. A receipt starts pending: the storage result of a first
// submission is not yet known. It becomes accepted only when the completed
// write can be attributed (KOSD-C-141). A receipt is never deleted while it is
// readable: the C-123 history and the resubmission readback need it at least
// until the preview reference it was issued for has expired (C-123).
const (
	// ReceiptPending marks a confirmation whose storage result is unknown.
	ReceiptPending ReceiptState = "pending"
	// ReceiptAccepted marks a confirmation whose write was attributed.
	ReceiptAccepted ReceiptState = "accepted"
)

// ReceiptState is the state of one instance action receipt.
type ReceiptState string

// Receipt is one C-123 acceptance fact of an instance action confirmation
// (KOSD-C-123, KOSD-C-141). It never stores the preview reference itself; the
// response is the 202 body the confirmation returned, which is the public
// receipt a resubmission reads back. The retry key is the
// (instance UID, rollback ID) pair of a retryUpgrade confirmation, which the
// shared ordering transaction uses to refuse a second accepted retry under the
// same rollback (KOSD-C-141).
type Receipt struct {
	// InstanceUID binds the receipt to the instance UID the confirmation was
	// issued for. The UID is the hard precondition of the write.
	InstanceUID string
	// ConfirmationID is the one-time confirmation identifier of the preview
	// reference.
	ConfirmationID string
	// Namespace and Name identify the instance as the caller named it.
	Namespace string
	Name      string
	// Action is upgrade, rollback, uninstall or retryUpgrade.
	Action string
	// Account and SessionID are the stable account and session the original
	// confirmation acted for. A receipt is readable after deletion only by the
	// original session's account (and the global Owner) (C-123).
	Account   string
	SessionID string
	// State is pending or accepted.
	State ReceiptState
	// Response is the accepted 202 body, or empty while pending.
	Response string
	// StorageKey identifies the storage result the receipt corresponds to:
	// the CAS update, action record or delete the confirmation wrote.
	StorageKey string
	// OfferSource and OfferEntry name the catalogue offer the receipt reserved,
	// so the completion transaction can release the offer's pending key
	// (KOSD-C-141). Empty for rollback and uninstall confirmations.
	OfferSource string
	OfferEntry  string
	// Owner, Members and AllowGuests are the visibility the instance had when
	// the confirmation was accepted, so a readback after deletion judges the
	// original facts (C-123).
	Owner       string
	Members     []string
	AllowGuests bool
	// RetryKey is the (instance UID, rollback ID) pair of a retryUpgrade
	// confirmation, or empty for the other actions.
	RetryKey string
	// AcceptedAt is when the write was attributed, or nil while pending.
	AcceptedAt *time.Time
	// ExpiresAt is the preview reference expiry: issuedAt plus the 5 minute
	// validity (KOSD-C-140). The receipt is not used for confirmation after
	// this instant, but it is not deleted.
	ExpiresAt time.Time
}

// ReceiptStore keeps the instance action receipts in the control-plane
// database. The transaction operations are the shared ordering point between a
// first confirmation and the catalogue withdrawal, and between a confirmation
// and the C-123 history (KOSD-C-141).
type ReceiptStore interface {
	// Get returns the receipt of one (instance UID, confirmation ID) pair, or
	// nil when no receipt exists.
	Get(ctx context.Context, instanceUID, confirmationID string) (*Receipt, error)
	// Put stores or replaces one receipt, keyed by (instance UID, confirmation
	// ID).
	Put(ctx context.Context, receipt Receipt) error
	// ReserveClaim atomically starts a first confirmation under the shared
	// ordering: it checks the offer revision and snapshot against the offered
	// facts and claims the instance's single pending confirmation. It returns
	// a fresh reservation when the claim succeeded; ErrOfferStale when the
	// offer no longer matches; ErrInstancePending when another confirmation of
	// the instance is pending; and ErrRetryAccepted when a retryUpgrade of the
	// same rollback is already accepted. An accepted receipt for the same
	// (instance UID, confirmation ID) is returned as the replay result without
	// issuing a fresh storage key or touching the offer.
	ReserveClaim(ctx context.Context, claim ReceiptClaim) (ClaimReservation, error)
	// CompleteClaim atomically finishes an accepted confirmation: it marks the
	// receipt accepted, stores the response and the visibility, marks a
	// retryUpgrade retry as accepted when the retry key is present, and clears
	// the offer pending key the claim reserved.
	CompleteClaim(ctx context.Context, instanceUID, confirmationID, response, storageKey string, visibility Visibility, now time.Time) error
	// ReleaseClaim clears a pending claim whose storage result was attributed
	// as a no-write, but only when the stored claim still carries the same
	// storage key. A late release for an older claim therefore cannot clear a
	// newer request's placeholder or catalogue hold. The receipt row is kept
	// as accepted only when the caller completed it; a pure release removes
	// the pending state only.
	ReleaseClaim(ctx context.Context, instanceUID, confirmationID, storageKey string) error
	// Pending lists every receipt whose storage result is still unknown, so
	// recovery can resolve it from the authoritative terminal record without
	// the original preview reference (KOSD-C-123, KOSD-C-141).
	Pending(ctx context.Context) ([]Receipt, error)
}

// ClaimReservation is the outcome of ReserveClaim (KOSD-C-141). Exactly one
// of StorageKey or Replay is set: StorageKey is the new storage request
// correlation identifier a first confirmation must write under, while Replay
// is an already accepted receipt for the same confirmation that must be read
// back without another write.
type ClaimReservation struct {
	StorageKey string
	Replay     *Receipt
}

// ReceiptClaim is the atomic claim of a first confirmation (KOSD-C-141).
type ReceiptClaim struct {
	// InstanceUID, Namespace and Name identify the target instance.
	InstanceUID string
	Namespace   string
	Name        string
	// ConfirmationID is the one-time confirmation identifier.
	ConfirmationID string
	// Action is upgrade, rollback, uninstall or retryUpgrade.
	Action string
	// Account and SessionID are the acting session's stable facts.
	Account   string
	SessionID string
	// ExpiresAt is the preview reference expiry.
	ExpiresAt time.Time
	// Offer is the catalogue offer the confirmation is ordering against, or nil
	// for rollback and uninstall confirmations.
	Offer *OfferFacts
	// RetryKey is the (instance UID, rollback ID) pair of a retryUpgrade
	// confirmation, or empty otherwise.
	RetryKey string
	// Visibility is the instance visibility the receipt should carry.
	Visibility Visibility
}

// Visibility is the instance visibility facts copied into a receipt.
type Visibility struct {
	Owner       string
	Members     []string
	AllowGuests bool
}
