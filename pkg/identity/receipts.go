package identity

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/tsic404/kosd/pkg/change"
)

// ReceiptLedger adapts the account database to change.ReceiptStore (C-123,
// C-141): the instance action receipts live in the same control-plane database
// as the audit trail and the change records, so they export and restore with it
// (C-61). The claim, completion and release operations run in one transaction so
// the catalogue offer and the instance receipt are ordered together.
type ReceiptLedger struct {
	// Store is the account database; required.
	Store *Store
}

// Get implements change.ReceiptStore.
func (l ReceiptLedger) Get(ctx context.Context, instanceUID, confirmationID string) (*change.Receipt, error) {
	if l.Store == nil {
		return nil, errors.New("identity: a receipt ledger needs a store")
	}
	row := l.Store.db.QueryRowContext(ctx, `SELECT instance_uid, confirmation_id, namespace, name, action,
		account, session_id, state, response, storage_key, offer_source, offer_entry,
		owner, members, allow_guests, retry_key, accepted_at, expires_at
		FROM instance_receipts WHERE instance_uid = ? AND confirmation_id = ?`, instanceUID, confirmationID)
	receipt, found, err := scanReceipt(row)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}
	return &receipt, nil
}

// Put implements change.ReceiptStore.
func (l ReceiptLedger) Put(ctx context.Context, receipt change.Receipt) error {
	if l.Store == nil {
		return errors.New("identity: a receipt ledger needs a store")
	}
	members, err := json.Marshal(receipt.Members)
	if err != nil {
		return fmt.Errorf("identity: encode the receipt visibility: %w", err)
	}
	accepted := sql.NullInt64{}
	if receipt.AcceptedAt != nil {
		accepted = sql.NullInt64{Int64: toMillis(*receipt.AcceptedAt), Valid: true}
	}
	_, err = l.Store.db.ExecContext(ctx, `INSERT INTO instance_receipts
		(instance_uid, confirmation_id, namespace, name, action, account, session_id, state,
		 response, storage_key, offer_source, offer_entry, owner, members, allow_guests,
		 retry_key, accepted_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(instance_uid, confirmation_id) DO UPDATE SET
			namespace = excluded.namespace, name = excluded.name, action = excluded.action,
			account = excluded.account, session_id = excluded.session_id, state = excluded.state,
			response = excluded.response, storage_key = excluded.storage_key,
			offer_source = excluded.offer_source, offer_entry = excluded.offer_entry,
			owner = excluded.owner, members = excluded.members, allow_guests = excluded.allow_guests,
			retry_key = excluded.retry_key, accepted_at = excluded.accepted_at,
			expires_at = excluded.expires_at`,
		receipt.InstanceUID, receipt.ConfirmationID, receipt.Namespace, receipt.Name, receipt.Action,
		receipt.Account, receipt.SessionID, string(receipt.State), receipt.Response, receipt.StorageKey,
		receipt.OfferSource, receipt.OfferEntry, receipt.Owner, string(members), boolInt(receipt.AllowGuests),
		receipt.RetryKey, accepted, toMillis(receipt.ExpiresAt))
	if err != nil {
		return fmt.Errorf("identity: store the receipt: %w", err)
	}
	return nil
}

// ReserveClaim implements change.ReceiptStore. It is the shared ordering point
// of a first confirmation and a catalogue withdrawal (KOSD-C-141): in one
// transaction it first returns an already accepted receipt for the same
// confirmation as a replay, otherwise checks the offer revision and snapshot,
// claims the instance's single pending confirmation and writes the offer's
// pending key, so a withdrawal cannot commit while the confirmation is in
// flight.
func (l ReceiptLedger) ReserveClaim(ctx context.Context, claim change.ReceiptClaim) (change.ClaimReservation, error) {
	if l.Store == nil {
		return change.ClaimReservation{}, errors.New("identity: a receipt ledger needs a store")
	}
	storageKey, err := drawStorageKey()
	if err != nil {
		return change.ClaimReservation{}, err
	}
	tx, err := l.Store.db.BeginTx(ctx, nil) // immediate: the write lock is held from here
	if err != nil {
		return change.ClaimReservation{}, fmt.Errorf("identity: begin the claim transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	existing, found, err := scanReceipt(tx.QueryRowContext(ctx, `SELECT instance_uid, confirmation_id,
		namespace, name, action, account, session_id, state, response, storage_key,
		offer_source, offer_entry, owner, members, allow_guests, retry_key,
		accepted_at, expires_at
		FROM instance_receipts WHERE instance_uid = ? AND confirmation_id = ?`,
		claim.InstanceUID, claim.ConfirmationID))
	if err != nil {
		return change.ClaimReservation{}, fmt.Errorf("identity: read the confirmation receipt: %w", err)
	}
	if found {
		switch existing.State {
		case change.ReceiptAccepted:
			if existing.Account != claim.Account || existing.SessionID != claim.SessionID {
				return change.ClaimReservation{}, fmt.Errorf("identity: the accepted confirmation does not match the claiming session")
			}
			return change.ClaimReservation{Replay: &existing}, nil
		case change.ReceiptPending:
			return change.ClaimReservation{}, change.ErrInstancePending
		default:
			return change.ClaimReservation{}, fmt.Errorf("identity: unsupported receipt state %q", existing.State)
		}
	}

	var pending int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM instance_receipts
		WHERE instance_uid = ? AND state = 'pending'`, claim.InstanceUID).Scan(&pending); err != nil {
		return change.ClaimReservation{}, fmt.Errorf("identity: read the instance pending claims: %w", err)
	}
	if pending > 0 {
		return change.ClaimReservation{}, change.ErrInstancePending
	}

	var offerSource, offerEntry string
	if claim.Offer != nil {
		offer, err := scanOffer(tx.QueryRowContext(ctx, `SELECT source, entry, digest, snapshot_name,
			snapshot_uid, version, offer_revision, published, pending_key, updated_at
			FROM catalogue_offers WHERE source = ? AND entry = ?`, claim.Offer.Source, claim.Offer.Entry))
		if err != nil {
			return change.ClaimReservation{}, err
		}
		if !offer.found {
			return change.ClaimReservation{}, change.ErrOfferNotPublished
		}
		if !offer.published || offer.digest != claim.Offer.Digest ||
			offer.snapshotName != claim.Offer.SnapshotName || offer.snapshotUID != claim.Offer.SnapshotUID ||
			offer.revision != claim.Offer.OfferRevision {
			return change.ClaimReservation{}, change.ErrOfferStale
		}
		if offer.pendingKey != "" && offer.pendingKey != claim.ConfirmationID {
			return change.ClaimReservation{}, change.ErrOfferPending
		}
		offerSource = offer.source
		offerEntry = offer.entry
		res, err := tx.ExecContext(ctx, `UPDATE catalogue_offers SET pending_key = ?
			WHERE source = ? AND entry = ? AND offer_revision = ? AND pending_key = ''`,
			claim.ConfirmationID, offerSource, offerEntry, offer.revision)
		if err != nil {
			return change.ClaimReservation{}, fmt.Errorf("identity: reserve the offer: %w", err)
		}
		if rows, err := res.RowsAffected(); err == nil && rows == 0 {
			return change.ClaimReservation{}, change.ErrOfferPending
		}
	}

	if claim.RetryKey != "" {
		var accepted int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM instance_receipts
			WHERE retry_key = ? AND state = 'accepted'`, claim.RetryKey).Scan(&accepted); err != nil {
			return change.ClaimReservation{}, fmt.Errorf("identity: read the accepted retries: %w", err)
		}
		if accepted > 0 {
			return change.ClaimReservation{}, change.ErrRetryAccepted
		}
	}

	members, err := json.Marshal(claim.Visibility.Members)
	if err != nil {
		return change.ClaimReservation{}, fmt.Errorf("identity: encode the receipt visibility: %w", err)
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO instance_receipts
		(instance_uid, confirmation_id, namespace, name, action, account, session_id, state,
		 response, storage_key, offer_source, offer_entry, owner, members, allow_guests,
		 retry_key, accepted_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', '', ?, ?, ?, ?, ?, ?, ?, NULL, ?)
		ON CONFLICT(instance_uid, confirmation_id) DO NOTHING`,
		claim.InstanceUID, claim.ConfirmationID, claim.Namespace, claim.Name, claim.Action,
		claim.Account, claim.SessionID, storageKey, offerSource, offerEntry,
		claim.Visibility.Owner, string(members), boolInt(claim.Visibility.AllowGuests),
		claim.RetryKey, toMillis(claim.ExpiresAt))
	if err != nil {
		return change.ClaimReservation{}, fmt.Errorf("identity: store the pending receipt: %w", err)
	}
	if rows, rowsErr := res.RowsAffected(); rowsErr == nil && rows == 0 {
		// Another request already holds this (instance UID, confirmation ID)
		// pair. Never hand out a fresh storage key for it: read the winner back
		// inside the same transaction and replay an accepted receipt or report
		// the pending winner, rolling back any offer hold this attempt took.
		existing, found, readErr := scanReceipt(tx.QueryRowContext(ctx, `SELECT instance_uid, confirmation_id,
			namespace, name, action, account, session_id, state, response, storage_key,
			offer_source, offer_entry, owner, members, allow_guests, retry_key,
			accepted_at, expires_at
			FROM instance_receipts WHERE instance_uid = ? AND confirmation_id = ?`,
			claim.InstanceUID, claim.ConfirmationID))
		if readErr != nil {
			return change.ClaimReservation{}, fmt.Errorf("identity: read the concurrent confirmation receipt: %w", readErr)
		}
		if !found {
			return change.ClaimReservation{}, fmt.Errorf("identity: the confirmation could not be reserved")
		}
		if existing.State == change.ReceiptAccepted {
			if existing.Account != claim.Account || existing.SessionID != claim.SessionID {
				return change.ClaimReservation{}, fmt.Errorf("identity: the accepted confirmation does not match the claiming session")
			}
			return change.ClaimReservation{Replay: &existing}, nil
		}
		return change.ClaimReservation{}, change.ErrInstancePending
	}
	if err := tx.Commit(); err != nil {
		return change.ClaimReservation{}, fmt.Errorf("identity: commit the claim: %w", err)
	}
	return change.ClaimReservation{StorageKey: storageKey}, nil
}

// CompleteClaim implements change.ReceiptStore. It attributes a confirmed
// write: in one transaction it marks the receipt accepted, stores the response
// and visibility, marks a retryUpgrade retry as accepted and clears the offer
// pending key the claim reserved (KOSD-C-141).
func (l ReceiptLedger) CompleteClaim(ctx context.Context, instanceUID, confirmationID, response, storageKey string, visibility change.Visibility, now time.Time) error {
	if l.Store == nil {
		return errors.New("identity: a receipt ledger needs a store")
	}
	tx, err := l.Store.db.BeginTx(ctx, nil) // immediate: the write lock is held from here
	if err != nil {
		return fmt.Errorf("identity: begin the completion transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	row := tx.QueryRowContext(ctx, `SELECT state, storage_key, offer_source, offer_entry
		FROM instance_receipts WHERE instance_uid = ? AND confirmation_id = ?`, instanceUID, confirmationID)
	var state, storedKey, offerSource, offerEntry string
	if err := row.Scan(&state, &storedKey, &offerSource, &offerEntry); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("identity: complete an unknown confirmation: %w", change.ErrOfferStale)
		}
		return fmt.Errorf("identity: read the pending receipt: %w", err)
	}
	if state != string(change.ReceiptPending) || storedKey != storageKey {
		// The storage result cannot be attributed to this claim, so the outcome
		// is unknown and no receipt is generated (KOSD-C-141).
		return fmt.Errorf("identity: the confirmation result is not attributable")
	}
	members, err := json.Marshal(visibility.Members)
	if err != nil {
		return fmt.Errorf("identity: encode the receipt visibility: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE instance_receipts SET
		state = 'accepted', response = ?, owner = ?, members = ?, allow_guests = ?, accepted_at = ?
		WHERE instance_uid = ? AND confirmation_id = ?`,
		response, visibility.Owner, string(members), boolInt(visibility.AllowGuests),
		toMillis(now), instanceUID, confirmationID); err != nil {
		return fmt.Errorf("identity: store the accepted receipt: %w", err)
	}
	if offerSource != "" && offerEntry != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE catalogue_offers SET pending_key = ''
			WHERE source = ? AND entry = ? AND pending_key = ?`,
			offerSource, offerEntry, confirmationID); err != nil {
			return fmt.Errorf("identity: release the offer: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("identity: commit the completion: %w", err)
	}
	return nil
}

// ReleaseClaim implements change.ReceiptStore. It clears a pending claim whose
// storage result was attributed as a no-write only when the stored claim still
// carries the same storage key, so a late release cannot clear a newer request
// for the same confirmation; the offer hold is cleared in the same
// transaction (KOSD-C-141).
func (l ReceiptLedger) ReleaseClaim(ctx context.Context, instanceUID, confirmationID, storageKey string) error {
	if l.Store == nil {
		return errors.New("identity: a receipt ledger needs a store")
	}
	tx, err := l.Store.db.BeginTx(ctx, nil) // immediate: the write lock is held from here
	if err != nil {
		return fmt.Errorf("identity: begin the release transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var state, storedKey, offerSource, offerEntry string
	err = tx.QueryRowContext(ctx, `SELECT state, storage_key, offer_source, offer_entry FROM instance_receipts
		WHERE instance_uid = ? AND confirmation_id = ?`, instanceUID, confirmationID).
		Scan(&state, &storedKey, &offerSource, &offerEntry)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("identity: read the pending receipt: %w", err)
	}
	if err != nil || state != string(change.ReceiptPending) || storedKey != storageKey {
		// A completed receipt is an authoritative fact, and a release carrying
		// another claim's storage key belongs to an older request; neither may
		// clear the current pending row or its catalogue hold (KOSD-C-123,
		// KOSD-C-141).
		return nil
	}
	if offerSource != "" && offerEntry != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE catalogue_offers SET pending_key = ''
			WHERE source = ? AND entry = ? AND pending_key = ?`,
			offerSource, offerEntry, confirmationID); err != nil {
			return fmt.Errorf("identity: release the offer: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM instance_receipts
		WHERE instance_uid = ? AND confirmation_id = ? AND state = 'pending' AND storage_key = ?`,
		instanceUID, confirmationID, storageKey); err != nil {
		return fmt.Errorf("identity: clear the pending receipt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("identity: commit the release: %w", err)
	}
	return nil
}

// Pending implements change.ReceiptStore: it lists every receipt whose
// storage result is still unknown so the kernel can settle it from the
// authoritative terminal record after a restart, an expiry or a session end
// (KOSD-C-123, KOSD-C-141).
func (l ReceiptLedger) Pending(ctx context.Context) ([]change.Receipt, error) {
	if l.Store == nil {
		return nil, errors.New("identity: a receipt ledger needs a store")
	}
	rows, err := l.Store.db.QueryContext(ctx, `SELECT instance_uid, confirmation_id, namespace, name, action,
		account, session_id, state, response, storage_key, offer_source, offer_entry,
		owner, members, allow_guests, retry_key, accepted_at, expires_at
		FROM instance_receipts WHERE state = ? ORDER BY expires_at, instance_uid, confirmation_id`,
		string(change.ReceiptPending))
	if err != nil {
		return nil, fmt.Errorf("identity: list the pending receipts: %w", err)
	}
	defer rows.Close()
	receipts := make([]change.Receipt, 0, 4)
	for rows.Next() {
		receipt, found, err := scanReceipt(rows)
		if err != nil {
			return nil, err
		}
		if found {
			receipts = append(receipts, receipt)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("identity: read the pending receipts: %w", err)
	}
	return receipts, nil
}

// OfferLedger adapts the account database to change.OfferStore (C-141). The
// catalogue sync is the sole writer of the published state; the offer revision
// is the shared ordering point between a publish, a withdrawal and a
// confirmation.
type OfferLedger struct {
	// Store is the account database; required.
	Store *Store
}

// Get implements change.OfferStore.
func (l OfferLedger) Get(ctx context.Context, source, entry string) (*change.Offer, error) {
	if l.Store == nil {
		return nil, errors.New("identity: an offer ledger needs a store")
	}
	offer, err := scanOffer(l.Store.db.QueryRowContext(ctx, `SELECT source, entry, digest,
		snapshot_name, snapshot_uid, version, offer_revision, published, pending_key, updated_at
		FROM catalogue_offers WHERE source = ? AND entry = ?`, source, entry))
	if err != nil {
		return nil, err
	}
	if !offer.found {
		return nil, nil
	}
	return &change.Offer{
		Source:        offer.source,
		Entry:         offer.entry,
		Digest:        offer.digest,
		SnapshotName:  offer.snapshotName,
		SnapshotUID:   offer.snapshotUID,
		Version:       offer.version,
		OfferRevision: offer.revision,
		Published:     offer.published,
		PendingKey:    offer.pendingKey,
		UpdatedAt:     offer.updatedAt,
	}, nil
}

// Put implements change.OfferStore. It writes the published state and the
// offered facts in one transaction, bumping the revision (C-141).
func (l OfferLedger) Put(ctx context.Context, offer change.Offer, now time.Time) error {
	if l.Store == nil {
		return errors.New("identity: an offer ledger needs a store")
	}
	tx, err := l.Store.db.BeginTx(ctx, nil) // immediate: the write lock is held from here
	if err != nil {
		return fmt.Errorf("identity: begin the offer write: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	current, err := scanOffer(tx.QueryRowContext(ctx, `SELECT source, entry, digest,
		snapshot_name, snapshot_uid, version, offer_revision, published, pending_key, updated_at
		FROM catalogue_offers WHERE source = ? AND entry = ?`, offer.Source, offer.Entry))
	if err != nil {
		return err
	}
	factsChanged := !current.found ||
		current.digest != offer.Digest || current.snapshotName != offer.SnapshotName ||
		current.snapshotUID != offer.SnapshotUID || current.version != offer.Version ||
		current.published != offer.Published
	if !factsChanged {
		// A repeated sync with the same offered facts is not a new publish: it
		// leaves the revision and the pending claim untouched (KOSD-C-141).
		if _, err := tx.ExecContext(ctx, `UPDATE catalogue_offers SET updated_at = ?
			WHERE source = ? AND entry = ?`, toMillis(now), offer.Source, offer.Entry); err != nil {
			return fmt.Errorf("identity: store the offer: %w", err)
		}
		return tx.Commit()
	}
	if current.found && current.pendingKey != "" {
		// The entry is held by a pending confirmation: the sync may not commit a
		// new published state until the confirmation's storage result is known
		// (KOSD-C-141).
		return change.ErrOfferPending
	}
	revision := offer.OfferRevision
	if current.found && offer.OfferRevision == 0 {
		// A new write without an explicit revision continues the previous one,
		// so a repeated publish does not reset the ordering (C-141).
		revision = current.revision + 1
	} else if !current.found {
		revision = 1
	}
	published := 0
	if offer.Published {
		published = 1
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO catalogue_offers
		(source, entry, digest, snapshot_name, snapshot_uid, version, offer_revision,
		 published, pending_key, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(source, entry) DO UPDATE SET
			digest = excluded.digest, snapshot_name = excluded.snapshot_name,
			snapshot_uid = excluded.snapshot_uid, version = excluded.version,
			offer_revision = excluded.offer_revision, published = excluded.published,
			updated_at = excluded.updated_at`,
		offer.Source, offer.Entry, offer.Digest, offer.SnapshotName, offer.SnapshotUID,
		offer.Version, revision, published, offer.PendingKey, toMillis(now)); err != nil {
		return fmt.Errorf("identity: store the offer: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("identity: commit the offer write: %w", err)
	}
	return nil
}

// Withdraw implements change.OfferStore. It refuses a withdrawal that would
// break a pending confirmation, so the confirmation can finish against the
// offered facts (KOSD-C-141).
func (l OfferLedger) Withdraw(ctx context.Context, source, entry string, now time.Time) error {
	if l.Store == nil {
		return errors.New("identity: an offer ledger needs a store")
	}
	tx, err := l.Store.db.BeginTx(ctx, nil) // immediate: the write lock is held from here
	if err != nil {
		return fmt.Errorf("identity: begin the withdrawal: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	offer, err := scanOffer(tx.QueryRowContext(ctx, `SELECT source, entry, digest,
		snapshot_name, snapshot_uid, version, offer_revision, published, pending_key, updated_at
		FROM catalogue_offers WHERE source = ? AND entry = ?`, source, entry))
	if err != nil {
		return err
	}
	if !offer.found {
		return change.ErrOfferNotPublished
	}
	if offer.pendingKey != "" {
		return change.ErrOfferPending
	}
	if _, err := tx.ExecContext(ctx, `UPDATE catalogue_offers SET published = 0,
		offer_revision = offer_revision + 1, updated_at = ?
		WHERE source = ? AND entry = ? AND offer_revision = ?`,
		toMillis(now), source, entry, offer.revision); err != nil {
		return fmt.Errorf("identity: withdraw the offer: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("identity: commit the withdrawal: %w", err)
	}
	return nil
}

// List implements change.OfferStore.
func (l OfferLedger) List(ctx context.Context) ([]change.Offer, error) {
	if l.Store == nil {
		return nil, errors.New("identity: an offer ledger needs a store")
	}
	rows, err := l.Store.db.QueryContext(ctx, `SELECT source, entry, digest, snapshot_name,
		snapshot_uid, version, offer_revision, published, pending_key, updated_at
		FROM catalogue_offers ORDER BY source, entry`)
	if err != nil {
		return nil, fmt.Errorf("identity: read the offers: %w", err)
	}
	defer rows.Close()
	offers := make([]change.Offer, 0, 8)
	for rows.Next() {
		var (
			offer     change.Offer
			published int
			updatedAt int64
		)
		if err := rows.Scan(&offer.Source, &offer.Entry, &offer.Digest, &offer.SnapshotName,
			&offer.SnapshotUID, &offer.Version, &offer.OfferRevision, &published,
			&offer.PendingKey, &updatedAt); err != nil {
			return nil, fmt.Errorf("identity: read the offer: %w", err)
		}
		offer.Published = published != 0
		offer.UpdatedAt = fromMillis(updatedAt)
		offers = append(offers, offer)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("identity: read the offers: %w", err)
	}
	return offers, nil
}

// offerRow is one stored offer as the scan reads it.
type offerRow struct {
	source       string
	entry        string
	digest       string
	snapshotName string
	snapshotUID  string
	version      string
	revision     int64
	published    bool
	pendingKey   string
	updatedAt    time.Time
	found        bool
}

func scanOffer(row rowScanner) (offerRow, error) {
	var (
		rowOffer  offerRow
		published int
		updatedAt int64
	)
	err := row.Scan(&rowOffer.source, &rowOffer.entry, &rowOffer.digest, &rowOffer.snapshotName,
		&rowOffer.snapshotUID, &rowOffer.version, &rowOffer.revision, &published,
		&rowOffer.pendingKey, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return offerRow{}, nil
	}
	if err != nil {
		return offerRow{}, fmt.Errorf("identity: read the offer: %w", err)
	}
	rowOffer.published = published != 0
	rowOffer.updatedAt = fromMillis(updatedAt)
	rowOffer.found = true
	return rowOffer, nil
}

// scanReceipt reads one receipt row; found reports whether the row exists.
func scanReceipt(row rowScanner) (change.Receipt, bool, error) {
	var (
		receipt   change.Receipt
		state     string
		members   string
		guests    int
		accepted  sql.NullInt64
		expiresAt int64
	)
	err := row.Scan(&receipt.InstanceUID, &receipt.ConfirmationID, &receipt.Namespace, &receipt.Name,
		&receipt.Action, &receipt.Account, &receipt.SessionID, &state, &receipt.Response,
		&receipt.StorageKey, &receipt.OfferSource, &receipt.OfferEntry, &receipt.Owner,
		&members, &guests, &receipt.RetryKey, &accepted, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return change.Receipt{}, false, nil
	}
	if err != nil {
		return change.Receipt{}, false, fmt.Errorf("identity: read the receipt: %w", err)
	}
	receipt.State = change.ReceiptState(state)
	if err := json.Unmarshal([]byte(members), &receipt.Members); err != nil {
		return change.Receipt{}, false, fmt.Errorf("identity: read the receipt visibility: %w", err)
	}
	receipt.AllowGuests = guests != 0
	if accepted.Valid {
		at := fromMillis(accepted.Int64)
		receipt.AcceptedAt = &at
	}
	receipt.ExpiresAt = fromMillis(expiresAt)
	return receipt, true, nil
}

// drawStorageKey draws the storage request correlation identifier of one
// pending claim (KOSD-C-141).
func drawStorageKey() (string, error) {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("identity: draw the storage key: %w", err)
	}
	return hex.EncodeToString(raw), nil
}
