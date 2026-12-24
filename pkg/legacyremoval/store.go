package legacyremoval

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Fence states persisted for one (installation, namespace) pair (KOSD-C-128).
const (
	FenceOpen           = "open"
	FenceClosedDraining = "closed_draining"
	FenceClosedDrained  = "closed_drained"
)

// Reservation states of one (session, requestId) and handle pair (KOSD-C-138).
const (
	ReservationReserved  = "reserved"
	ReservationCreating  = "creating"
	ReservationCreated   = "created"
	ReservationAccepting = "accepting"
	ReservationAccepted  = "accepted"
	ReservationReleased  = "released"
)

// Sentinel errors the service maps to the frozen public outcomes.
var (
	ErrNotFound        = errors.New("legacyremoval: not found")
	ErrAcceptConflict  = errors.New("legacyremoval: acceptance conflict")
	ErrReserveConflict = errors.New("legacyremoval: reservation conflict")
	// ErrWriteModeConflict reports a concurrent create for the same original
	// binding that selected the other creation path (KOSD-C-13).
	ErrWriteModeConflict = errors.New("legacyremoval: creation mode conflict")
)

// Fence is the persistent admission fence of one (install, namespace) pair
// (KOSD-C-128).
type Fence struct {
	InstallationUID     string
	Namespace           string
	Epoch               int64
	State               string
	PreviousOpenedEpoch *int64
	RoundOwner          string
	RoundLeaseUntil     time.Time
}

// Credential is one persisted selection token or legacy removal handle
// (KOSD-C-128).
type Credential struct {
	ID           string
	SecretHash   string
	Kind         string
	Binding      Binding
	IssuedAt     time.Time
	ExpiresAt    time.Time
	ConsumedAt   *time.Time
	ConsumedBy   string
	RevokedAt    *time.Time
	RevokedEpoch *int64
}

// Reservation is the exclusive placeholder reservation of one request ID and
// handle (KOSD-C-138).
type Reservation struct {
	SessionHash     string
	RequestID       string
	HandleID        string
	HandleHash      string
	PlaceholderName string
	PlaceholderUID  string
	PlaceholderRV   string
	FenceEpoch      int64
	State           string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// Accepted is one persisted accepted removal request (KOSD-C-138).
type Accepted struct {
	SessionHash                string
	Username                   string
	AccountID                  string
	RequestID                  string
	HandleID                   string
	RequestBinding             string
	InstallationUID            string
	Declaration                string
	Operation                  string
	Namespace                  string
	Resource                   string
	Name                       string
	TargetUID                  string
	TargetResourceVersion      string
	ApplicationGroup           string
	ApplicationKind            string
	ApplicationNamespace       string
	ApplicationName            string
	ApplicationUID             string
	ApplicationVersion         string
	PlaceholderName            string
	PlaceholderUID             string
	PlaceholderResourceVersion string
	PlaceholderAnnotations     string
	AcceptedAt                 time.Time
	DispatchEvidence           string
	// DispatchOutcome is the authoritative answer of the one recorded delete
	// dispatch, kept so a delayed disappearance readback can advance the
	// terminal without a second delete (KOSD-C-138).
	DispatchOutcome    string
	TerminalState      string
	TerminalCode       string
	TerminalEvidence   string
	TerminalObservedAt *time.Time
	SuccessReclaimedAt *time.Time
}

// Store persists the legacy removal state in the control-plane database.
type Store struct {
	db  *sql.DB
	now func() time.Time
}

// NewStore builds a store over the shared control-plane database.
func NewStore(db *sql.DB, now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{db: db, now: now}
}

func millis(at time.Time) int64 { return at.UnixMilli() }

func fromMillis(value int64) time.Time { return time.UnixMilli(value).UTC() }

func nullableMillis(value *time.Time) any {
	if value == nil {
		return nil
	}
	return millis(*value)
}

func nullableInt64(value *int64) any {
	if value == nil {
		return nil
	}
	return *value
}

func scanTimePtr(value sql.NullInt64) *time.Time {
	if !value.Valid {
		return nil
	}
	at := fromMillis(value.Int64)
	return &at
}

func scanInt64Ptr(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	copied := value.Int64
	return &copied
}

// FenceFor reads the current fence; ok is false when no round ever ran.
func (s *Store) FenceFor(ctx context.Context, install, namespace string) (Fence, bool, error) {
	return readFenceQuery(ctx, s.db, install, namespace)
}

// BeginFenceRound atomically closes admission for one namespace and allocates
// the next monotonic epoch (KOSD-C-128). A new install starts closed.
func (s *Store) BeginFenceRound(ctx context.Context, install, namespace string) (Fence, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Fence{}, fmt.Errorf("legacyremoval: begin fence round: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	fence, found, err := readFenceQuery(ctx, tx, install, namespace)
	if err != nil {
		return Fence{}, err
	}
	if !found {
		fence = Fence{InstallationUID: install, Namespace: namespace, State: FenceClosedDraining}
	}
	fence.Epoch++
	fence.State = FenceClosedDraining
	if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_fences
		(installation_uid, namespace, epoch, state, previous_opened_epoch, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(installation_uid, namespace) DO UPDATE SET
			epoch = excluded.epoch,
			state = excluded.state,
			updated_at = excluded.updated_at`,
		fence.InstallationUID, fence.Namespace, fence.Epoch, fence.State,
		nullableInt64(fence.PreviousOpenedEpoch), millis(s.now())); err != nil {
		return Fence{}, fmt.Errorf("legacyremoval: close admission: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Fence{}, fmt.Errorf("legacyremoval: commit fence close: %w", err)
	}
	return fence, nil
}

// ClaimFenceRound atomically takes the shared ownership of one namespace's
// fence round and closes admission with a new epoch, so every replica and
// background driver serializes the same namespace round (KOSD-C-128). Only an
// idle owner or an expired lease can be taken over; false reports that another
// live owner still holds the round.
func (s *Store) ClaimFenceRound(ctx context.Context, install, namespace, owner string, lease time.Duration) (Fence, bool, error) {
	if owner == "" {
		return Fence{}, false, errors.New("legacyremoval: fence round owner is required")
	}
	if lease <= 0 {
		lease = 2 * time.Minute
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Fence{}, false, fmt.Errorf("legacyremoval: begin fence claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := s.now()
	fence, found, err := readFenceQuery(ctx, tx, install, namespace)
	if err != nil {
		return Fence{}, false, err
	}
	if !found {
		fence = Fence{
			InstallationUID: install, Namespace: namespace, Epoch: 1,
			State: FenceClosedDraining, RoundOwner: owner, RoundLeaseUntil: now.Add(lease),
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_fences
			(installation_uid, namespace, epoch, state, previous_opened_epoch, updated_at,
			 round_owner, round_lease_until)
			VALUES (?, ?, ?, ?, NULL, ?, ?, ?)
			ON CONFLICT(installation_uid, namespace) DO NOTHING`,
			fence.InstallationUID, fence.Namespace, fence.Epoch, fence.State,
			millis(now), fence.RoundOwner, millis(fence.RoundLeaseUntil)); err != nil {
			return Fence{}, false, fmt.Errorf("legacyremoval: claim fresh fence round: %w", err)
		}
		claimed, _, err := readFenceQuery(ctx, tx, install, namespace)
		if err != nil {
			return Fence{}, false, err
		}
		if claimed.RoundOwner != owner {
			return claimed, false, nil
		}
		if err := tx.Commit(); err != nil {
			return Fence{}, false, fmt.Errorf("legacyremoval: commit fence claim: %w", err)
		}
		return claimed, true, nil
	}
	if fence.RoundOwner != "" && fence.RoundOwner != owner && fence.RoundLeaseUntil.After(now) {
		return fence, false, nil
	}
	next := fence
	next.Epoch++
	next.State = FenceClosedDraining
	next.RoundOwner = owner
	next.RoundLeaseUntil = now.Add(lease)
	result, err := tx.ExecContext(ctx, `UPDATE legacy_removal_fences
		SET epoch = ?, state = ?, round_owner = ?, round_lease_until = ?, updated_at = ?
		WHERE installation_uid = ? AND namespace = ? AND epoch = ?
		  AND (round_owner = '' OR round_owner = ? OR round_lease_until <= ?)`,
		next.Epoch, next.State, next.RoundOwner, millis(next.RoundLeaseUntil), millis(now),
		install, namespace, fence.Epoch, owner, millis(now))
	if err != nil {
		return Fence{}, false, fmt.Errorf("legacyremoval: claim fence round: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return Fence{}, false, fmt.Errorf("legacyremoval: claim fence round: %w", err)
	}
	if affected != 1 {
		current, found, readErr := readFenceQuery(ctx, tx, install, namespace)
		if readErr != nil {
			return Fence{}, false, readErr
		}
		if !found {
			return Fence{}, false, nil
		}
		return current, false, nil
	}
	if err := tx.Commit(); err != nil {
		return Fence{}, false, fmt.Errorf("legacyremoval: commit fence claim: %w", err)
	}
	return next, true, nil
}

// ReleaseFenceRound clears the shared ownership of one namespace's round when
// the initiating owner ends it, whether it opened, stayed pending or failed
// (KOSD-C-128). The epoch guard keeps a stale owner from clearing a newer
// owner's lease.
func (s *Store) ReleaseFenceRound(ctx context.Context, install, namespace, owner string, epoch int64) error {
	if owner == "" {
		return nil
	}
	query := `UPDATE legacy_removal_fences
		SET round_owner = '', round_lease_until = 0, updated_at = ?
		WHERE installation_uid = ? AND namespace = ? AND round_owner = ?`
	args := []any{millis(s.now()), install, namespace, owner}
	if epoch > 0 {
		query += ` AND epoch = ?`
		args = append(args, epoch)
	}
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("legacyremoval: release fence round: %w", err)
	}
	return nil
}

// RenewFenceRound extends one live round ownership lease. A stale owner whose
// lease already expired or was taken over cannot renew it (KOSD-C-128).
func (s *Store) RenewFenceRound(ctx context.Context, install, namespace, owner string, epoch int64, lease time.Duration) (bool, error) {
	if owner == "" || epoch <= 0 {
		return false, nil
	}
	if lease <= 0 {
		lease = 2 * time.Minute
	}
	now := s.now()
	result, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_fences
		SET round_lease_until = ?, updated_at = ?
		WHERE installation_uid = ? AND namespace = ? AND round_owner = ?
		  AND epoch = ? AND round_lease_until > ?`,
		millis(now.Add(lease)), millis(now), install, namespace, owner, epoch, millis(now))
	if err != nil {
		return false, fmt.Errorf("legacyremoval: renew fence round: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("legacyremoval: renew fence round: %w", err)
	}
	return affected == 1, nil
}

type queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func readFenceQuery(ctx context.Context, q queryer, install, namespace string) (Fence, bool, error) {
	var (
		fence      Fence
		previous   sql.NullInt64
		leaseUntil int64
	)
	err := q.QueryRowContext(ctx, `SELECT installation_uid, namespace, epoch, state, previous_opened_epoch,
		round_owner, round_lease_until
		FROM legacy_removal_fences WHERE installation_uid = ? AND namespace = ?`,
		install, namespace).Scan(&fence.InstallationUID, &fence.Namespace, &fence.Epoch, &fence.State, &previous,
		&fence.RoundOwner, &leaseUntil)
	if errors.Is(err, sql.ErrNoRows) {
		return Fence{}, false, nil
	}
	if err != nil {
		return Fence{}, false, fmt.Errorf("legacyremoval: read fence: %w", err)
	}
	fence.PreviousOpenedEpoch = scanInt64Ptr(previous)
	if leaseUntil > 0 {
		fence.RoundLeaseUntil = fromMillis(leaseUntil)
	}
	return fence, true, nil
}

// MarkDrained changes a closed round to closed_drained only when every
// accepted write reached a confirmed terminal state, successful placeholders
// were reclaimed, and no unresolved reservation remains (KOSD-C-128,
// KOSD-C-138).
func (s *Store) MarkDrained(ctx context.Context, install, namespace string, epoch int64) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: begin drain: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var state string
	err = tx.QueryRowContext(ctx, `SELECT state FROM legacy_removal_fences
		WHERE installation_uid = ? AND namespace = ? AND epoch = ?`, install, namespace, epoch).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("legacyremoval: read drain fence: %w", err)
	}
	if state != FenceClosedDraining {
		return false, nil
	}
	var blocked int
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM legacy_removal_requests
		WHERE installation_uid = ? AND namespace = ?
		  AND (terminal_state = '' OR (terminal_state = ? AND success_reclaimed_at IS NULL))`,
		install, namespace, StateSucceeded).Scan(&blocked)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: check drained requests: %w", err)
	}
	if blocked != 0 {
		return false, nil
	}
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM legacy_removal_reservations r
		JOIN legacy_removal_credentials c ON c.id = r.handle_id
		WHERE c.installation_uid = ? AND c.namespace = ? AND r.state IN (?, ?, ?, ?)`,
		install, namespace, ReservationReserved, ReservationCreating, ReservationCreated, ReservationAccepting).Scan(&blocked)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: check drained reservations: %w", err)
	}
	if blocked != 0 {
		return false, nil
	}
	// An accepted ordinary DesktopEntry write keeps the namespace draining
	// until it reaches a verifiable terminal state (KOSD-C-128).
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM legacy_removal_admitted_writes
		WHERE installation_uid = ? AND namespace = ? AND finished_at IS NULL`,
		install, namespace).Scan(&blocked)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: check drained writes: %w", err)
	}
	if blocked != 0 {
		return false, nil
	}
	result, err := tx.ExecContext(ctx, `UPDATE legacy_removal_fences
		SET state = ?, updated_at = ?
		WHERE installation_uid = ? AND namespace = ? AND epoch = ? AND state = ?`,
		FenceClosedDrained, millis(s.now()), install, namespace, epoch, FenceClosedDraining)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: mark drained: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("legacyremoval: mark drained: %w", err)
	}
	if affected != 1 {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("legacyremoval: commit drain: %w", err)
	}
	return true, nil
}

// UserWriteDescriptor identifies the ordinary DesktopEntry object operation an
// admitted drain lease covers (KOSD-C-128).
type UserWriteDescriptor struct {
	Operation    string
	Group        string
	Version      string
	Kind         string
	Resource     string
	Name         string
	RecoveryPlan string
	// StagePlan is the complete first dispatch plan persisted in the same
	// transaction as the admission so a public acceptance never exists without
	// the exact next side effect (KOSD-C-105).
	StagePlan string
	// ResultID is the opaque result reference of a placeholder-free write
	// (KOSD-C-105). Empty for a placeholder-staged create.
	ResultID string
	// Namespace is the target namespace used by batch admission. Single
	// admission passes the namespace separately and ignores this field.
	Namespace string
	// AccountID and SessionHash retain the original session binding so a
	// placeholder-free result is readable only by that same account and
	// session (KOSD-C-105).
	AccountID   string
	SessionHash string
	// RequestKey is the canonical digest of the original request binding, so
	// a retry reads the original admission instead of admitting a second
	// write (KOSD-C-12, KOSD-C-104).
	RequestKey string
	// CreateMode is the frozen creation path of an ordinary create
	// (KOSD-C-13). Batch and default single creates leave it empty; an
	// explicit single direct create records "direct".
	CreateMode string
	// Staged marks a create that first stages a placeholder and later
	// formalizes it, instead of one direct dispatch.
	Staged bool
	// Declaration, Extension, Executor and BindingKey retain the original
	// declared install binding and the create-mode-independent operation
	// binding at admission (KOSD-C-13, KOSD-C-105, KOSD-C-128).
	Declaration string
	Extension   string
	Executor    string
	BindingKey  string
	// BatchKey identifies the original admitted batch of one apply request.
	BatchKey string
}

// UserWriteAdmissionItem is one item of an atomic batch admission. A batch
// commits every admitted write and its first plan together or none of them
// (KOSD-C-105).
type UserWriteAdmissionItem struct {
	InstallationUID string
	Namespace       string
	ID              string
	WriteID         string
	Descriptor      UserWriteDescriptor
}

// UserWriteBatchRecord is the persisted original plan of one admitted apply
// batch (KOSD-C-105, KOSD-C-128).
type UserWriteBatchRecord struct {
	Key             string
	InstallationUID string
	AccountID       string
	SessionHash     string
	Plan            string
	// State is preparing until the whole batch is published as accepted or
	// confirmed as a prepare failure (KOSD-C-104).
	State                     string
	PublishBlocked            bool
	FailureStatus             int
	FailureCode               string
	FailureMessage            string
	FailureStage              string
	FailureSideEffects        string
	FailureRetryable          bool
	FailureRequiresUserAction bool
	CreatedAt                 time.Time
}

// Whole-batch prepare states (KOSD-C-104 batch prepare cleanup).
const (
	BatchStatePreparing     = "preparing"
	BatchStateAccepted      = "accepted"
	BatchStatePrepareFailed = "prepare_failed"
)

// BatchFailure is the original confirmed refusal persisted on a batch whose
// prepare failed. It is returned after compensating cleanup settles
// (KOSD-C-104).
type BatchFailure struct {
	Status             int
	Code               string
	Message            string
	Stage              string
	SideEffects        string
	Retryable          bool
	RequiresUserAction bool
}

// Per-member cleanup states of a failed batch prepare.
const (
	BatchCleanupIntent          = "intent"
	BatchCleanupDeleteConfirmed = "delete_confirmed"
	BatchCleanupDone            = "done"
)

// Admitted ordinary write stages (KOSD-C-128). Each stage advances only
// through the compare-and-set transition that expects it.
const (
	WriteStagePlaceholderIntent      = "placeholder_intent"
	WriteStagePlaceholderConfirmed   = "placeholder_confirmed"
	WriteStageFormalizationIntent    = "formalization_intent"
	WriteStageFormalizationConfirmed = "formalization_confirmed"
	WriteStageOwnershipConfirmed     = "ownership_confirmed"
	WriteStageDispatchIntent         = "dispatch_intent"
	WriteStageDispatchConfirmed      = "dispatch_confirmed"
	WriteStageFailedIntent           = "failed_intent"
	WriteStageFinished               = "finished"
	WriteStageFailedConfirmed        = "failed_confirmed"
)

// AdmittedWrite is one persisted ordinary DesktopEntry write the drain waits
// for, carrying enough object and write identity to recover its terminal
// state after a process replacement (KOSD-C-128).
type AdmittedWrite struct {
	ID                         string
	InstallationUID            string
	Namespace                  string
	Operation                  string
	ObjectGroup                string
	ObjectVersion              string
	ObjectKind                 string
	ObjectResource             string
	ObjectName                 string
	RecoveryPlan               string
	Stage                      string
	WriteID                    string
	StagePlan                  string
	PlaceholderUID             string
	PlaceholderResourceVersion string
	ResultUID                  string
	FailureCode                string
	FailureMessage             string
	ResultID                   string
	AccountID                  string
	SessionHash                string
	RequestKey                 string
	CreateMode                 string
	Declaration                string
	Extension                  string
	Executor                   string
	BindingKey                 string
	BatchKey                   string
	FailureResultID            string
	ResultResourceVersion      string
	DispatchGeneration         int64
	FailureDispatchGeneration  int64
	PrepareRefused             bool
	PrepareFailureCode         string
	PrepareFailureMessage      string
	CleanupState               string
	CleanupWriteID             string
	CleanupDispatchGeneration  int64
	AcceptedAt                 time.Time
	UpdatedAt                  time.Time
	FinishedAt                 *time.Time
}

// AdmitUserWrite atomically checks the open fence and records one admitted
// ordinary DesktopEntry write until its terminal state, so a close-drain
// cannot report closed_drained before that write finishes (KOSD-C-128).
func (s *Store) AdmitUserWrite(ctx context.Context, install, namespace, id, writeID string, descriptor UserWriteDescriptor, at time.Time) (bool, error) {
	admitted, err := s.AdmitUserWrites(ctx, []UserWriteAdmissionItem{{
		InstallationUID: install,
		Namespace:       namespace,
		ID:              id,
		WriteID:         writeID,
		Descriptor:      descriptor,
	}}, at)
	if err != nil || !admitted {
		return admitted, err
	}
	return true, nil
}

// AdmitUserWrites atomically checks every open fence and records each admitted
// ordinary DesktopEntry write with its complete first plan (KOSD-C-105). If
// any item cannot be admitted, no record from the batch is kept.
func (s *Store) AdmitUserWrites(ctx context.Context, items []UserWriteAdmissionItem, at time.Time) (bool, error) {
	return s.admitUserWrites(ctx, items, nil, at)
}

// AdmitUserWriteBatch atomically records an entire batch with its original
// plan and every admitted write (KOSD-C-105, KOSD-C-128).
func (s *Store) AdmitUserWriteBatch(ctx context.Context, batch UserWriteBatchRecord, items []UserWriteAdmissionItem, at time.Time) (bool, error) {
	if batch.Key == "" {
		return s.AdmitUserWrites(ctx, items, at)
	}
	return s.admitUserWrites(ctx, items, &batch, at)
}

func (s *Store) admitUserWrites(ctx context.Context, items []UserWriteAdmissionItem, batch *UserWriteBatchRecord, at time.Time) (bool, error) {
	if len(items) == 0 {
		return true, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: begin write admission: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	checked := make(map[string]bool, len(items))
	for _, item := range items {
		scope := item.InstallationUID + "\x00" + item.Namespace
		if checked[scope] {
			continue
		}
		fence, found, err := readFenceQuery(ctx, tx, item.InstallationUID, item.Namespace)
		if err != nil {
			return false, err
		}
		if !found || fence.State != FenceOpen {
			return false, nil
		}
		checked[scope] = true
	}
	for _, item := range items {
		if item.Descriptor.BindingKey != "" {
			var existingMode string
			err := tx.QueryRowContext(ctx, `SELECT create_mode FROM legacy_removal_admitted_writes
				WHERE binding_key = ?`, item.Descriptor.BindingKey).Scan(&existingMode)
			if err == nil {
				if existingMode != item.Descriptor.CreateMode {
					return false, ErrWriteModeConflict
				}
				return false, ErrAcceptConflict
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return false, fmt.Errorf("legacyremoval: check write binding: %w", err)
			}
		}
		stage := WriteStageDispatchIntent
		if item.Descriptor.Staged {
			stage = WriteStagePlaceholderIntent
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_admitted_writes
			(id, installation_uid, namespace, accepted_at, operation, object_group, object_version,
			 object_kind, object_resource, object_name, recovery_plan, stage, write_id,
			 stage_plan, result_id, account_id, session_hash, request_key, create_mode,
			 declaration, extension, executor, binding_key, batch_key, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			item.ID, item.InstallationUID, item.Namespace, millis(at),
			item.Descriptor.Operation, item.Descriptor.Group,
			item.Descriptor.Version, item.Descriptor.Kind, item.Descriptor.Resource, item.Descriptor.Name,
			item.Descriptor.RecoveryPlan, stage, item.WriteID,
			item.Descriptor.StagePlan, item.Descriptor.ResultID,
			item.Descriptor.AccountID, item.Descriptor.SessionHash,
			item.Descriptor.RequestKey, item.Descriptor.CreateMode,
			item.Descriptor.Declaration, item.Descriptor.Extension, item.Descriptor.Executor,
			item.Descriptor.BindingKey, item.Descriptor.BatchKey, millis(at)); err != nil {
			return false, fmt.Errorf("legacyremoval: record admitted write: %w", err)
		}
	}
	if batch != nil {
		var existing string
		err := tx.QueryRowContext(ctx, `SELECT key FROM legacy_removal_admitted_batches WHERE key = ?`, batch.Key).Scan(&existing)
		if err == nil {
			return false, ErrAcceptConflict
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("legacyremoval: check batch admission: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_admitted_batches
			(key, installation_uid, account_id, session_hash, plan, write_ids, created_at,
			 state, publish_blocked, updated_at)
			VALUES (?, ?, ?, ?, ?, '[]', ?, ?, 0, ?)`,
			batch.Key, batch.InstallationUID, batch.AccountID, batch.SessionHash, batch.Plan, millis(at),
			BatchStatePreparing, millis(at)); err != nil {
			return false, fmt.Errorf("legacyremoval: record admitted batch: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("legacyremoval: commit write admission: %w", err)
	}
	return true, nil
}

// GetUserWrite reads one admitted ordinary write by its lease ID.
func (s *Store) GetUserWrite(ctx context.Context, id string) (AdmittedWrite, bool, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+admittedWriteColumns+`
		FROM legacy_removal_admitted_writes WHERE id = ?`, id)
	write, err := scanAdmittedWrite(row)
	if errors.Is(err, sql.ErrNoRows) {
		return AdmittedWrite{}, false, nil
	}
	if err != nil {
		return AdmittedWrite{}, false, fmt.Errorf("legacyremoval: read admitted write: %w", err)
	}
	return write, true, nil
}

// GetUserWriteByResultID reads one admitted ordinary write by the opaque result
// reference returned for a placeholder-free write (KOSD-C-105).
func (s *Store) GetUserWriteByResultID(ctx context.Context, resultID string) (AdmittedWrite, bool, error) {
	if resultID == "" {
		return AdmittedWrite{}, false, nil
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+admittedWriteColumns+`
		FROM legacy_removal_admitted_writes WHERE result_id = ?`, resultID)
	write, err := scanAdmittedWrite(row)
	if errors.Is(err, sql.ErrNoRows) {
		return AdmittedWrite{}, false, nil
	}
	if err != nil {
		return AdmittedWrite{}, false, fmt.Errorf("legacyremoval: read admitted write result: %w", err)
	}
	return write, true, nil
}

// GetUserWriteByRequestKey reads the original admitted write of one canonical
// request binding so a retry never admits or dispatches a second write
// (KOSD-C-12).
func (s *Store) GetUserWriteByRequestKey(ctx context.Context, requestKey string) (AdmittedWrite, bool, error) {
	if requestKey == "" {
		return AdmittedWrite{}, false, nil
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+admittedWriteColumns+`
		FROM legacy_removal_admitted_writes WHERE request_key = ?`, requestKey)
	write, err := scanAdmittedWrite(row)
	if errors.Is(err, sql.ErrNoRows) {
		return AdmittedWrite{}, false, nil
	}
	if err != nil {
		return AdmittedWrite{}, false, fmt.Errorf("legacyremoval: read admitted write request: %w", err)
	}
	return write, true, nil
}

// GetUserWriteByBindingKey reads one admitted write by its create-mode-free
// original binding (KOSD-C-13).
func (s *Store) GetUserWriteByBindingKey(ctx context.Context, bindingKey string) (AdmittedWrite, bool, error) {
	if bindingKey == "" {
		return AdmittedWrite{}, false, nil
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+admittedWriteColumns+`
		FROM legacy_removal_admitted_writes WHERE binding_key = ?`, bindingKey)
	write, err := scanAdmittedWrite(row)
	if errors.Is(err, sql.ErrNoRows) {
		return AdmittedWrite{}, false, nil
	}
	if err != nil {
		return AdmittedWrite{}, false, fmt.Errorf("legacyremoval: read admitted write binding: %w", err)
	}
	return write, true, nil
}

// GetUserWriteBatch reads one persisted original batch plan (KOSD-C-105).
func (s *Store) GetUserWriteBatch(ctx context.Context, key string) (UserWriteBatchRecord, bool, error) {
	if key == "" {
		return UserWriteBatchRecord{}, false, nil
	}
	var (
		batch                                     UserWriteBatchRecord
		publishBlocked, retryable, requiresAction int
		createdAt, updatedAt                      int64
	)
	err := s.db.QueryRowContext(ctx, `SELECT key, installation_uid, account_id, session_hash, plan,
		state, publish_blocked, failure_status, failure_code, failure_message,
		failure_stage, failure_side_effects, failure_retryable,
		failure_requires_user_action, created_at, updated_at
		FROM legacy_removal_admitted_batches WHERE key = ?`, key).
		Scan(&batch.Key, &batch.InstallationUID, &batch.AccountID, &batch.SessionHash, &batch.Plan,
			&batch.State, &publishBlocked, &batch.FailureStatus, &batch.FailureCode,
			&batch.FailureMessage, &batch.FailureStage, &batch.FailureSideEffects,
			&retryable, &requiresAction, &createdAt, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return UserWriteBatchRecord{}, false, nil
	}
	if err != nil {
		return UserWriteBatchRecord{}, false, fmt.Errorf("legacyremoval: read admitted batch: %w", err)
	}
	batch.CreatedAt = fromMillis(createdAt)
	batch.PublishBlocked = publishBlocked != 0
	batch.FailureRetryable = retryable != 0
	batch.FailureRequiresUserAction = requiresAction != 0
	if batch.State == "" {
		batch.State = BatchStateAccepted
	}
	return batch, true, nil
}

// UserWritesByBatch lists the writes admitted as one original batch.
func (s *Store) UserWritesByBatch(ctx context.Context, key string) ([]AdmittedWrite, error) {
	if key == "" {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+admittedWriteColumns+`
		FROM legacy_removal_admitted_writes WHERE batch_key = ? ORDER BY accepted_at, id`, key)
	if err != nil {
		return nil, fmt.Errorf("legacyremoval: list admitted batch writes: %w", err)
	}
	defer rows.Close()
	var writes []AdmittedWrite
	for rows.Next() {
		write, scanErr := scanAdmittedWrite(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("legacyremoval: read admitted batch write: %w", scanErr)
		}
		writes = append(writes, write)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("legacyremoval: list admitted batch writes: %w", err)
	}
	return writes, nil
}

const admittedWriteColumns = `id, installation_uid, namespace, operation,
	object_group, object_version, object_kind, object_resource, object_name,
	recovery_plan, stage, write_id, stage_plan, placeholder_uid,
	placeholder_resource_version, result_uid, failure_code, failure_message,
	accepted_at, updated_at, finished_at, result_id, account_id, session_hash,
	request_key, create_mode, declaration, extension, executor, binding_key,
	batch_key, failure_result_id, result_resource_version, dispatch_generation,
	failure_dispatch_generation, prepare_refused, prepare_failure_code,
	prepare_failure_message, cleanup_state, cleanup_write_id,
	cleanup_dispatch_generation`

type admittedWriteScanner interface {
	Scan(dest ...any) error
}

func scanAdmittedWrite(row admittedWriteScanner) (AdmittedWrite, error) {
	var (
		write          AdmittedWrite
		acceptedAt     int64
		updatedAt      int64
		finishedAt     sql.NullInt64
		prepareRefused int
	)
	if err := row.Scan(&write.ID, &write.InstallationUID, &write.Namespace, &write.Operation,
		&write.ObjectGroup, &write.ObjectVersion, &write.ObjectKind, &write.ObjectResource,
		&write.ObjectName, &write.RecoveryPlan, &write.Stage, &write.WriteID, &write.StagePlan,
		&write.PlaceholderUID, &write.PlaceholderResourceVersion, &write.ResultUID,
		&write.FailureCode, &write.FailureMessage, &acceptedAt, &updatedAt, &finishedAt,
		&write.ResultID, &write.AccountID, &write.SessionHash, &write.RequestKey,
		&write.CreateMode, &write.Declaration, &write.Extension, &write.Executor,
		&write.BindingKey, &write.BatchKey, &write.FailureResultID,
		&write.ResultResourceVersion, &write.DispatchGeneration,
		&write.FailureDispatchGeneration, &prepareRefused, &write.PrepareFailureCode,
		&write.PrepareFailureMessage, &write.CleanupState, &write.CleanupWriteID,
		&write.CleanupDispatchGeneration); err != nil {
		return AdmittedWrite{}, err
	}
	write.PrepareRefused = prepareRefused != 0
	write.AcceptedAt = fromMillis(acceptedAt)
	write.UpdatedAt = fromMillis(updatedAt)
	write.FinishedAt = scanTimePtr(finishedAt)
	return write, nil
}

// execUserWriteUpdate runs one stage compare-and-set and reports whether this
// caller won it.
func (s *Store) execUserWriteUpdate(ctx context.Context, query string, args ...any) (bool, error) {
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: advance admitted write: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("legacyremoval: advance admitted write: %w", err)
	}
	return affected == 1, nil
}

func (s *Store) prepareUserWriteStagePlan(ctx context.Context, id, writeID, stage, plan string, at time.Time) (bool, error) {
	ok, err := s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage_plan = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND write_id = ? AND stage_plan = '' AND finished_at IS NULL`,
		plan, millis(at), id, stage, writeID)
	if err != nil || ok || plan == "" {
		return ok, err
	}
	write, found, readErr := s.GetUserWrite(ctx, id)
	if readErr != nil || !found {
		return false, readErr
	}
	if write.Stage == stage && write.WriteID == writeID && write.StagePlan == plan {
		return true, nil
	}
	return false, nil
}

// PrepareUserWritePlaceholder records the exact placeholder create payload of
// a staged create before it is dispatched (KOSD-C-128).
func (s *Store) PrepareUserWritePlaceholder(ctx context.Context, id, writeID, plan string, at time.Time) (bool, error) {
	return s.prepareUserWriteStagePlan(ctx, id, writeID, WriteStagePlaceholderIntent, plan, at)
}

// PrepareUserWriteDispatchPlan records the exact update/delete/direct-create
// payload of one admitted write before it is dispatched (KOSD-C-128).
func (s *Store) PrepareUserWriteDispatchPlan(ctx context.Context, id, writeID, plan string, at time.Time) (bool, error) {
	return s.prepareUserWriteStagePlan(ctx, id, writeID, WriteStageDispatchIntent, plan, at)
}

// ConfirmUserWritePlaceholder advances placeholder_intent to
// placeholder_confirmed with the storage-assigned UID and version.
func (s *Store) ConfirmUserWritePlaceholder(ctx context.Context, id, writeID, uid, resourceVersion string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, placeholder_uid = ?, placeholder_resource_version = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND write_id = ? AND stage_plan != '' AND finished_at IS NULL`,
		WriteStagePlaceholderConfirmed, uid, resourceVersion, millis(at),
		id, WriteStagePlaceholderIntent, writeID)
}

// PrepareUserWriteFormalization advances placeholder_confirmed to
// formalization_intent with a fresh stable dispatch ID and the exact update
// payload (KOSD-C-128).
func (s *Store) PrepareUserWriteFormalization(ctx context.Context, id, plan string, at time.Time) (string, bool, error) {
	writeID, err := newUUID()
	if err != nil {
		return "", false, err
	}
	ok, err := s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, write_id = ?, stage_plan = ?, dispatch_generation = 0, updated_at = ?
		WHERE id = ? AND stage = ? AND finished_at IS NULL`,
		WriteStageFormalizationIntent, writeID, plan, millis(at), id, WriteStagePlaceholderConfirmed)
	if err != nil || !ok {
		return "", false, err
	}
	return writeID, true, nil
}

// ConfirmUserWriteFormalization advances formalization_intent to
// formalization_confirmed.
func (s *Store) ConfirmUserWriteFormalization(ctx context.Context, id, writeID string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND write_id = ? AND finished_at IS NULL`,
		WriteStageFormalizationConfirmed, millis(at), id, WriteStageFormalizationIntent, writeID)
}

// ConfirmUserWriteOwnership advances the expected confirmed stage to
// ownership_confirmed once the ownership evidence is readable (KOSD-C-139).
func (s *Store) ConfirmUserWriteOwnership(ctx context.Context, id, fromStage string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND finished_at IS NULL`,
		WriteStageOwnershipConfirmed, millis(at), id, fromStage)
}

// ConfirmUserWriteDispatch advances dispatch_intent to dispatch_confirmed and
// retains the confirmed result UID and version for ownership evidence
// (KOSD-C-128, KOSD-C-139).
func (s *Store) ConfirmUserWriteDispatch(ctx context.Context, id, writeID, resultUID, resultResourceVersion string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, result_uid = ?, result_resource_version = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND write_id = ? AND stage_plan != '' AND finished_at IS NULL`,
		WriteStageDispatchConfirmed, resultUID, resultResourceVersion, millis(at), id, WriteStageDispatchIntent, writeID)
}

// PrepareUserWriteFailure records the failure intent with its own stable result
// ID and the exact original object UID/version before any projection is sent
// (KOSD-C-105, KOSD-C-128). It preserves previously confirmed placeholder
// identity when the caller does not supply a new one.
func (s *Store) PrepareUserWriteFailure(ctx context.Context, id, stage, writeID, code, message, resultID, targetUID, targetRV string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, failure_code = ?, failure_message = ?, failure_result_id = ?,
			placeholder_uid = CASE WHEN ? <> '' THEN ? ELSE placeholder_uid END,
			placeholder_resource_version = CASE WHEN ? <> '' THEN ? ELSE placeholder_resource_version END,
			updated_at = ?
		WHERE id = ? AND stage = ? AND write_id = ? AND finished_at IS NULL`,
		WriteStageFailedIntent, code, message, resultID, targetUID, targetUID, targetRV, targetRV,
		millis(at), id, stage, writeID)
}

// ConfirmUserWriteFailure advances failed_intent to failed_confirmed only after
// the failure projection was verified readable (KOSD-C-105, KOSD-C-128).
func (s *Store) ConfirmUserWriteFailure(ctx context.Context, id, resultID string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND failure_result_id = ? AND finished_at IS NULL`,
		WriteStageFailedConfirmed, millis(at), id, WriteStageFailedIntent, resultID)
}

// FinishUserWriteFrom advances the expected stage to the finished terminal,
// which releases the drain only after every stage and evidence is confirmed.
func (s *Store) FinishUserWriteFrom(ctx context.Context, id, stage string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, finished_at = ?, updated_at = ?
		WHERE id = ? AND stage = ? AND finished_at IS NULL`,
		WriteStageFinished, millis(at), millis(at), id, stage)
}

// AbandonUserWrite settles an admitted write that never prepared a dispatch
// plan, so it can never have produced a storage side effect (KOSD-C-128).
func (s *Store) AbandonUserWrite(ctx context.Context, id, writeID string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET stage = ?, finished_at = ?, updated_at = ?
		WHERE id = ? AND stage IN (?, ?) AND write_id = ? AND stage_plan = '' AND finished_at IS NULL`,
		WriteStageFinished, millis(at), millis(at), id,
		WriteStagePlaceholderIntent, WriteStageDispatchIntent, writeID)
}

// UserWriteDispatchGeneration reads the persisted ledger generation permitted
// for one stage; zero means no dispatch permit was committed (KOSD-C-105).
func (s *Store) UserWriteDispatchGeneration(ctx context.Context, id, writeID string) (int64, error) {
	var generation int64
	err := s.db.QueryRowContext(ctx, `SELECT dispatch_generation
		FROM legacy_removal_admitted_writes WHERE id = ? AND write_id = ?`, id, writeID).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("legacyremoval: read dispatch permit: %w", err)
	}
	return generation, nil
}

// PermitUserWriteDispatch commits the shared ledger generation as the one
// dispatch permit of the stage. Once committed, a missing ledger row is an
// anomaly and is never re-registered (KOSD-C-105, KOSD-C-128).
func (s *Store) PermitUserWriteDispatch(ctx context.Context, id, writeID string, generation int64, at time.Time) (bool, error) {
	if generation == 0 {
		return false, nil
	}
	ok, err := s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET dispatch_generation = ?, updated_at = ?
		WHERE id = ? AND write_id = ? AND stage_plan != '' AND dispatch_generation = 0 AND finished_at IS NULL`,
		generation, millis(at), id, writeID)
	if err != nil || ok {
		return ok, err
	}
	current, found, readErr := s.GetUserWrite(ctx, id)
	if readErr != nil || !found {
		return false, readErr
	}
	return current.WriteID == writeID && current.DispatchGeneration == generation, nil
}

// UserWriteFailureDispatchGeneration reads the ledger generation permitted
// for the one failure projection of an admitted write (KOSD-C-105).
func (s *Store) UserWriteFailureDispatchGeneration(ctx context.Context, id, resultID string) (int64, error) {
	var generation int64
	err := s.db.QueryRowContext(ctx, `SELECT failure_dispatch_generation
		FROM legacy_removal_admitted_writes WHERE id = ? AND failure_result_id = ?`, id, resultID).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("legacyremoval: read failure dispatch permit: %w", err)
	}
	return generation, nil
}

// PermitUserWriteFailureDispatch commits the shared ledger generation as the
// one failure-projection dispatch permit. Once committed, a missing ledger row
// is an anomaly and is never re-registered (KOSD-C-105, KOSD-C-128).
func (s *Store) PermitUserWriteFailureDispatch(ctx context.Context, id, resultID string, generation int64, at time.Time) (bool, error) {
	if generation == 0 {
		return false, nil
	}
	ok, err := s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET failure_dispatch_generation = ?, updated_at = ?
		WHERE id = ? AND failure_result_id = ? AND failure_dispatch_generation = 0 AND finished_at IS NULL`,
		generation, millis(at), id, resultID)
	if err != nil || ok {
		return ok, err
	}
	current, found, readErr := s.GetUserWrite(ctx, id)
	if readErr != nil || !found {
		return false, readErr
	}
	return current.FailureResultID == resultID && current.FailureDispatchGeneration == generation, nil
}

// PublishUserWriteBatch commits the whole-batch acceptance after every
// required placeholder is authoritatively readable. It is mutually exclusive
// with FailUserWriteBatch on the same original batch key (KOSD-C-104).
func (s *Store) PublishUserWriteBatch(ctx context.Context, key string, at time.Time) (bool, error) {
	if key == "" {
		return false, nil
	}
	ok, err := s.execUserWriteBatchUpdate(ctx, `UPDATE legacy_removal_admitted_batches
		SET state = ?, updated_at = ?
		WHERE key = ? AND state = ? AND publish_blocked = 0`,
		BatchStateAccepted, millis(at), key, BatchStatePreparing)
	if err != nil || ok {
		return ok, err
	}
	batch, found, readErr := s.GetUserWriteBatch(ctx, key)
	if readErr != nil || !found {
		return false, readErr
	}
	return batch.State == BatchStateAccepted && !batch.PublishBlocked, nil
}

// FailUserWriteBatch persists a confirmed prepare failure and blocks
// publication on the original batch key. A batch already published as
// accepted is never blocked after the fact (KOSD-C-104).
func (s *Store) FailUserWriteBatch(ctx context.Context, key string, failure BatchFailure, at time.Time) (bool, error) {
	if key == "" {
		return false, nil
	}
	retryable := 0
	if failure.Retryable {
		retryable = 1
	}
	requiresAction := 0
	if failure.RequiresUserAction {
		requiresAction = 1
	}
	ok, err := s.execUserWriteBatchUpdate(ctx, `UPDATE legacy_removal_admitted_batches
		SET state = ?, publish_blocked = 1, failure_status = ?, failure_code = ?,
			failure_message = ?, failure_stage = ?, failure_side_effects = ?,
			failure_retryable = ?, failure_requires_user_action = ?, updated_at = ?
		WHERE key = ? AND state = ? AND publish_blocked = 0`,
		BatchStatePrepareFailed, failure.Status, failure.Code, failure.Message,
		failure.Stage, failure.SideEffects, retryable, requiresAction, millis(at),
		key, BatchStatePreparing)
	if err != nil || ok {
		return ok, err
	}
	batch, found, readErr := s.GetUserWriteBatch(ctx, key)
	if readErr != nil || !found {
		return false, readErr
	}
	if batch.State == BatchStateAccepted {
		return false, ErrAcceptConflict
	}
	if batch.State != BatchStatePrepareFailed || !batch.PublishBlocked {
		return false, nil
	}
	if batch.FailureCode != failure.Code || batch.FailureMessage != failure.Message {
		return false, ErrAcceptConflict
	}
	return true, nil
}

func (s *Store) execUserWriteBatchUpdate(ctx context.Context, query string, args ...any) (bool, error) {
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: advance admitted batch: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("legacyremoval: advance admitted batch: %w", err)
	}
	return affected == 1, nil
}

// ReleaseUserWriteBatch settles a failed prepare only after every original
// placeholder cleaned up and no acceptance was committed, clearing the
// reservation and its drain block (KOSD-C-104).
func (s *Store) ReleaseUserWriteBatch(ctx context.Context, key string) (bool, error) {
	if key == "" {
		return false, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: begin batch release: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var state string
	var blocked int
	err = tx.QueryRowContext(ctx, `SELECT state, publish_blocked
		FROM legacy_removal_admitted_batches WHERE key = ?`, key).Scan(&state, &blocked)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("legacyremoval: read admitted batch: %w", err)
	}
	if state != BatchStatePrepareFailed || blocked == 0 {
		return false, nil
	}
	var pending int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM legacy_removal_admitted_writes
		WHERE batch_key = ? AND operation = 'create' AND create_mode <> 'direct'
			AND cleanup_state <> ?`,
		key, BatchCleanupDone).Scan(&pending); err != nil {
		return false, fmt.Errorf("legacyremoval: count batch cleanup: %w", err)
	}
	if pending > 0 {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM legacy_removal_admitted_writes WHERE batch_key = ?`, key); err != nil {
		return false, fmt.Errorf("legacyremoval: release batch writes: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM legacy_removal_admitted_batches WHERE key = ? AND state = ?`,
		key, BatchStatePrepareFailed); err != nil {
		return false, fmt.Errorf("legacyremoval: release batch: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("legacyremoval: commit batch release: %w", err)
	}
	return true, nil
}

// RecordBatchPrepareRefusal persists same-dispatch refusal evidence for one
// member whose placeholder creation could not proceed.
func (s *Store) RecordBatchPrepareRefusal(ctx context.Context, id, code, message string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET prepare_refused = 1, prepare_failure_code = ?, prepare_failure_message = ?,
			cleanup_state = ?, updated_at = ?
		WHERE id = ? AND operation = 'create' AND batch_key <> ''`,
		code, message, BatchCleanupDone, millis(at), id)
}

// MarkBatchMemberNotSent records that one prepared member's placeholder
// creation is confirmed never sent, so it needs no compensating delete.
func (s *Store) MarkBatchMemberNotSent(ctx context.Context, id string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET cleanup_state = ?, updated_at = ?
		WHERE id = ? AND batch_key <> '' AND cleanup_state = ''`,
		BatchCleanupDone, millis(at), id)
}

// BeginBatchCleanup allocates the stable dispatch ID of one compensating
// placeholder delete. A second call returns the already persisted ID so the
// same dispatch is never re-created.
func (s *Store) BeginBatchCleanup(ctx context.Context, id, cleanupWriteID string, at time.Time) (string, bool, error) {
	if cleanupWriteID == "" {
		return "", false, nil
	}
	ok, err := s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET cleanup_state = ?, cleanup_write_id = ?, updated_at = ?
		WHERE id = ? AND batch_key <> '' AND placeholder_uid <> ''
			AND cleanup_state IN ('', ?) AND (cleanup_write_id = '' OR cleanup_write_id = ?)`,
		BatchCleanupIntent, cleanupWriteID, millis(at), id, BatchCleanupIntent, cleanupWriteID)
	if err != nil {
		return "", false, err
	}
	current, found, readErr := s.GetUserWrite(ctx, id)
	if readErr != nil || !found {
		return "", false, readErr
	}
	if current.CleanupWriteID == cleanupWriteID && current.CleanupState != "" &&
		current.CleanupState != BatchCleanupDone {
		return current.CleanupWriteID, true, nil
	}
	return "", ok && current.CleanupState != BatchCleanupDone, nil
}

// BatchCleanupDispatchGeneration reads the persisted ledger generation
// permitted for one compensating delete.
func (s *Store) BatchCleanupDispatchGeneration(ctx context.Context, id, writeID string) (int64, error) {
	var generation int64
	err := s.db.QueryRowContext(ctx, `SELECT cleanup_dispatch_generation
		FROM legacy_removal_admitted_writes WHERE id = ? AND cleanup_write_id = ?`, id, writeID).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("legacyremoval: read cleanup permit: %w", err)
	}
	return generation, nil
}

// PermitBatchCleanupDispatch commits the shared ledger generation as the one
// dispatch permit of a compensating placeholder delete (KOSD-C-104).
func (s *Store) PermitBatchCleanupDispatch(ctx context.Context, id, writeID string, generation int64, at time.Time) (bool, error) {
	if generation == 0 {
		return false, nil
	}
	ok, err := s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET cleanup_dispatch_generation = ?, updated_at = ?
		WHERE id = ? AND cleanup_write_id = ? AND cleanup_state = ?
			AND cleanup_dispatch_generation = 0`,
		generation, millis(at), id, writeID, BatchCleanupIntent)
	if err != nil || ok {
		return ok, err
	}
	current, found, readErr := s.GetUserWrite(ctx, id)
	if readErr != nil || !found {
		return false, readErr
	}
	return current.CleanupWriteID == writeID && current.CleanupDispatchGeneration == generation, nil
}

// ConfirmBatchCleanupDispatch records the same-dispatch delete receipt before
// the authoritative original-UID readback may settle cleanup (KOSD-C-104).
func (s *Store) ConfirmBatchCleanupDispatch(ctx context.Context, id string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET cleanup_state = ?, updated_at = ?
		WHERE id = ? AND cleanup_state = ?`,
		BatchCleanupDeleteConfirmed, millis(at), id, BatchCleanupIntent)
}

// CompleteBatchCleanup settles one member only after its same-dispatch delete
// receipt and the original UID's disappearance were both verified.
func (s *Store) CompleteBatchCleanup(ctx context.Context, id string, at time.Time) (bool, error) {
	return s.execUserWriteUpdate(ctx, `UPDATE legacy_removal_admitted_writes
		SET cleanup_state = ?, updated_at = ?
		WHERE id = ? AND cleanup_state = ?`,
		BatchCleanupDone, millis(at), id, BatchCleanupDeleteConfirmed)
}

// PendingUserWrites lists admitted ordinary writes of one namespace whose
// terminal state is not yet confirmed (KOSD-C-128).
func (s *Store) PendingUserWrites(ctx context.Context, install, namespace string) ([]AdmittedWrite, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+admittedWriteColumns+`
		FROM legacy_removal_admitted_writes
		WHERE installation_uid = ? AND namespace = ? AND finished_at IS NULL
		ORDER BY accepted_at, id`, install, namespace)
	if err != nil {
		return nil, fmt.Errorf("legacyremoval: list pending admitted writes: %w", err)
	}
	defer rows.Close()
	var writes []AdmittedWrite
	for rows.Next() {
		write, scanErr := scanAdmittedWrite(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("legacyremoval: read pending admitted write: %w", scanErr)
		}
		writes = append(writes, write)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("legacyremoval: list pending admitted writes: %w", err)
	}
	return writes, nil
}

// RevokeCredentialsByID revokes just the named unconsumed, still-valid
// credentials at one epoch so a selection read that lost its epoch cannot
// leave a usable old-round token behind (KOSD-C-128).
func (s *Store) RevokeCredentialsByID(ctx context.Context, ids []string, epoch int64, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("legacyremoval: begin credential revoke: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `UPDATE legacy_removal_credentials
			SET revoked_at = ?, revoked_epoch = ?
			WHERE id = ? AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
			millis(at), epoch, id, millis(at)); err != nil {
			return fmt.Errorf("legacyremoval: revoke credential: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("legacyremoval: commit credential revoke: %w", err)
	}
	return nil
}

// MarkPending records a pending gate judgement for one closed epoch and
// revokes every unconsumed, unrevoked and still-valid token and handle of
// that namespace in the same transaction (KOSD-C-128). Already-expired
// credentials keep their expiry path: after the gate re-passes they must
// still report legacy_removal_credential_expired, not revoked. A stale epoch
// is ignored so an old round cannot close a newer round. Revocation covers
// only the named namespace.
func (s *Store) MarkPending(ctx context.Context, install, namespace string, epoch int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("legacyremoval: begin pending: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := s.now()
	fence, found, err := readFenceQuery(ctx, tx, install, namespace)
	if err != nil {
		return err
	}
	if !found {
		if epoch <= 0 {
			epoch = 1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_fences
			(installation_uid, namespace, epoch, state, updated_at)
			VALUES (?, ?, ?, ?, ?)`,
			install, namespace, epoch, FenceClosedDraining, millis(now)); err != nil {
			return fmt.Errorf("legacyremoval: insert pending fence: %w", err)
		}
		fence = Fence{InstallationUID: install, Namespace: namespace, Epoch: epoch, State: FenceClosedDraining}
	} else {
		if epoch > 0 && fence.Epoch != epoch {
			return nil
		}
		if fence.State == FenceOpen {
			// Closing an open epoch always starts an epoch the old query
			// responses cannot name, so a stale response cannot reopen it.
			fence.Epoch++
			if _, err := tx.ExecContext(ctx, `UPDATE legacy_removal_fences
				SET epoch = ?, state = ?, updated_at = ?
				WHERE installation_uid = ? AND namespace = ? AND epoch = ? AND state = ?`,
				fence.Epoch, FenceClosedDraining, millis(now),
				install, namespace, fence.Epoch-1, FenceOpen); err != nil {
				return fmt.Errorf("legacyremoval: rotate pending fence: %w", err)
			}
		} else if fence.State != FenceClosedDraining {
			result, err := tx.ExecContext(ctx, `UPDATE legacy_removal_fences
				SET state = ?, updated_at = ?
				WHERE installation_uid = ? AND namespace = ? AND epoch = ?`,
				FenceClosedDraining, millis(now), install, namespace, fence.Epoch)
			if err != nil {
				return fmt.Errorf("legacyremoval: mark fence pending: %w", err)
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("legacyremoval: mark fence pending: %w", err)
			}
			if affected != 1 {
				return nil
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE legacy_removal_credentials
		SET revoked_at = ?, revoked_epoch = ?
		WHERE installation_uid = ? AND namespace = ? AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
		millis(now), fence.Epoch, install, namespace, millis(now)); err != nil {
		return fmt.Errorf("legacyremoval: revoke namespace credentials: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("legacyremoval: commit pending: %w", err)
	}
	return nil
}

// OpenFence atomically opens admission at the already drawn closed_drained
// epoch (KOSD-C-128). A different epoch or state leaves it closed.
func (s *Store) OpenFence(ctx context.Context, install, namespace string, epoch int64) (bool, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_fences
		SET state = ?, previous_opened_epoch = ?, round_owner = '', round_lease_until = 0, updated_at = ?
		WHERE installation_uid = ? AND namespace = ? AND epoch = ? AND state = ?`,
		FenceOpen, epoch, millis(s.now()), install, namespace, epoch, FenceClosedDrained)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: open fence: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("legacyremoval: open fence: %w", err)
	}
	return affected == 1, nil
}

const credentialColumns = `SELECT id, secret_hash, kind, session_hash, username, account_id,
	installation_uid, declaration, operation, namespace, resource, name, target_uid,
	target_resource_version, application_group, application_kind, application_namespace,
	application_name, application_uid, application_version, issued_at, expires_at,
	consumed_at, consumed_by, revoked_at, revoked_epoch FROM legacy_removal_credentials`

func scanCredential(row interface{ Scan(...any) error }) (Credential, error) {
	var (
		credential   Credential
		issuedAt     int64
		expiresAt    int64
		consumedAt   sql.NullInt64
		revokedAt    sql.NullInt64
		revokedEpoch sql.NullInt64
	)
	err := row.Scan(&credential.ID, &credential.SecretHash, &credential.Kind,
		&credential.Binding.SessionHash, &credential.Binding.Username, &credential.Binding.AccountID,
		&credential.Binding.InstallationUID, &credential.Binding.Declaration,
		&credential.Binding.Operation, &credential.Binding.Namespace,
		&credential.Binding.Resource, &credential.Binding.Name,
		&credential.Binding.TargetUID, &credential.Binding.TargetResourceVersion,
		&credential.Binding.ApplicationGroup, &credential.Binding.ApplicationKind,
		&credential.Binding.ApplicationNamespace, &credential.Binding.ApplicationName,
		&credential.Binding.ApplicationUID, &credential.Binding.ApplicationVersion,
		&issuedAt, &expiresAt, &consumedAt, &credential.ConsumedBy, &revokedAt, &revokedEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return Credential{}, ErrNotFound
	}
	if err != nil {
		return Credential{}, fmt.Errorf("legacyremoval: read credential: %w", err)
	}
	credential.IssuedAt = fromMillis(issuedAt)
	credential.ExpiresAt = fromMillis(expiresAt)
	credential.ConsumedAt = scanTimePtr(consumedAt)
	credential.RevokedAt = scanTimePtr(revokedAt)
	credential.RevokedEpoch = scanInt64Ptr(revokedEpoch)
	return credential, nil
}

// CredentialByHash reads one credential by the hash of its opaque secret.
func (s *Store) CredentialByHash(ctx context.Context, hash string) (Credential, error) {
	return scanCredential(s.db.QueryRowContext(ctx, credentialColumns+` WHERE secret_hash = ?`, hash))
}

func insertCredentialTx(ctx context.Context, tx *sql.Tx, credential Credential) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_credentials
		(id, secret_hash, kind, session_hash, username, account_id, installation_uid,
		 declaration, operation, namespace, resource, name, target_uid, target_resource_version,
		 application_group, application_kind, application_namespace, application_name,
		 application_uid, application_version, issued_at, expires_at, consumed_at, consumed_by,
		 revoked_at, revoked_epoch)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		credential.ID, credential.SecretHash, credential.Kind,
		credential.Binding.SessionHash, credential.Binding.Username, credential.Binding.AccountID,
		credential.Binding.InstallationUID, credential.Binding.Declaration, credential.Binding.Operation,
		credential.Binding.Namespace, credential.Binding.Resource, credential.Binding.Name,
		credential.Binding.TargetUID, credential.Binding.TargetResourceVersion,
		credential.Binding.ApplicationGroup, credential.Binding.ApplicationKind,
		credential.Binding.ApplicationNamespace, credential.Binding.ApplicationName,
		credential.Binding.ApplicationUID, credential.Binding.ApplicationVersion,
		millis(credential.IssuedAt), millis(credential.ExpiresAt),
		nullableMillis(credential.ConsumedAt), credential.ConsumedBy,
		nullableMillis(credential.RevokedAt), nullableInt64(credential.RevokedEpoch))
	if err != nil {
		return fmt.Errorf("legacyremoval: insert credential: %w", err)
	}
	return nil
}

// InsertCredential stores one new selection token or handle.
func (s *Store) InsertCredential(ctx context.Context, credential Credential) error {
	return s.InsertCredentials(ctx, []Credential{credential})
}

// InsertCredentials stores every selection token of one read atomically: one
// failed insert leaves no partial token issuance (KOSD-C-104, KOSD-C-134).
func (s *Store) InsertCredentials(ctx context.Context, credentials []Credential) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("legacyremoval: begin credential create: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, credential := range credentials {
		if err := insertCredentialTx(ctx, tx, credential); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("legacyremoval: commit credential create: %w", err)
	}
	return nil
}

// ExchangeTokenResult consumes one selection token, persists the handle issued
// from it and opens the same closed_drained fence epoch in one commit
// (KOSD-C-128). It returns one of "ok", "consumed", "revoked", "expired",
// "fence" or "forbidden".
func (s *Store) ExchangeTokenResult(ctx context.Context, tokenID string, fenceEpoch int64, now time.Time, handle Credential) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("legacyremoval: begin exchange: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var (
		fenceState   string
		fenceCurrent int64
	)
	err = tx.QueryRowContext(ctx, `SELECT epoch, state FROM legacy_removal_fences
		WHERE installation_uid = ? AND namespace = ?`,
		handle.Binding.InstallationUID, handle.Binding.Namespace).Scan(&fenceCurrent, &fenceState)
	if errors.Is(err, sql.ErrNoRows) {
		return "fence", nil
	}
	if err != nil {
		return "", fmt.Errorf("legacyremoval: read exchange fence: %w", err)
	}
	if fenceCurrent != fenceEpoch || (fenceState != FenceClosedDrained && fenceState != FenceOpen) {
		return "fence", nil
	}
	result, err := tx.ExecContext(ctx, `UPDATE legacy_removal_credentials
		SET consumed_at = ?, consumed_by = ?
		WHERE id = ? AND kind = 'token' AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
		millis(now), handle.ID, tokenID, millis(now))
	if err != nil {
		return "", fmt.Errorf("legacyremoval: consume token: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return "", fmt.Errorf("legacyremoval: consume token: %w", err)
	}
	if affected != 1 {
		var consumedAt, revokedAt sql.NullInt64
		var expiresAt int64
		err := tx.QueryRowContext(ctx, `SELECT consumed_at, revoked_at, expires_at
			FROM legacy_removal_credentials WHERE id = ?`, tokenID).Scan(&consumedAt, &revokedAt, &expiresAt)
		if errors.Is(err, sql.ErrNoRows) {
			return "forbidden", nil
		}
		if err != nil {
			return "", fmt.Errorf("legacyremoval: classify consumed token: %w", err)
		}
		switch {
		case consumedAt.Valid:
			return "consumed", nil
		case revokedAt.Valid:
			return "revoked", nil
		case !now.Before(fromMillis(expiresAt)):
			return "expired", nil
		default:
			return "forbidden", nil
		}
	}
	if err := insertCredentialTx(ctx, tx, handle); err != nil {
		return "", err
	}
	if fenceState == FenceClosedDrained {
		opened, err := tx.ExecContext(ctx, `UPDATE legacy_removal_fences
			SET state = ?, previous_opened_epoch = ?, round_owner = '', round_lease_until = 0, updated_at = ?
			WHERE installation_uid = ? AND namespace = ? AND epoch = ? AND state = ?`,
			FenceOpen, fenceEpoch, millis(now),
			handle.Binding.InstallationUID, handle.Binding.Namespace, fenceEpoch, FenceClosedDrained)
		if err != nil {
			return "", fmt.Errorf("legacyremoval: open exchange fence: %w", err)
		}
		openedRows, err := opened.RowsAffected()
		if err != nil {
			return "", fmt.Errorf("legacyremoval: open exchange fence: %w", err)
		}
		if openedRows != 1 {
			return "fence", nil
		}
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("legacyremoval: commit exchange: %w", err)
	}
	return "ok", nil
}

// ReserveOrRead atomically reserves (session, requestId) and the handle.
// ErrReserveConflict reports that an existing reservation or consumed handle
// won the race; the caller re-reads the rows to classify it.
func (s *Store) ReserveOrRead(ctx context.Context, reservation Reservation) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("legacyremoval: begin reservation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `INSERT INTO legacy_removal_reservations
		(session_hash, request_id, handle_id, handle_hash, placeholder_name, placeholder_uid,
		 placeholder_resource_version, fence_epoch, state, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING`,
		reservation.SessionHash, reservation.RequestID, reservation.HandleID, reservation.HandleHash,
		reservation.PlaceholderName, reservation.PlaceholderUID, reservation.PlaceholderRV,
		reservation.FenceEpoch, ReservationReserved, millis(reservation.CreatedAt), millis(reservation.UpdatedAt))
	if err != nil {
		return fmt.Errorf("legacyremoval: reserve request: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: reserve request: %w", err)
	}
	if affected != 1 {
		return ErrReserveConflict
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("legacyremoval: commit reservation: %w", err)
	}
	return nil
}

const reservationColumns = `SELECT session_hash, request_id, handle_id, handle_hash, placeholder_name,
	placeholder_uid, placeholder_resource_version, fence_epoch, state, created_at, updated_at
	FROM legacy_removal_reservations`

func scanReservation(row interface{ Scan(...any) error }) (Reservation, error) {
	var (
		reservation          Reservation
		fenceEpoch           int64
		createdAt, updatedAt int64
	)
	err := row.Scan(&reservation.SessionHash, &reservation.RequestID, &reservation.HandleID,
		&reservation.HandleHash, &reservation.PlaceholderName, &reservation.PlaceholderUID,
		&reservation.PlaceholderRV, &fenceEpoch, &reservation.State, &createdAt, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Reservation{}, ErrNotFound
	}
	if err != nil {
		return Reservation{}, fmt.Errorf("legacyremoval: read reservation: %w", err)
	}
	reservation.CreatedAt = fromMillis(createdAt)
	reservation.UpdatedAt = fromMillis(updatedAt)
	reservation.FenceEpoch = fenceEpoch
	return reservation, nil
}

// ReservationForRequest reads one reservation by session and request ID.
func (s *Store) ReservationForRequest(ctx context.Context, sessionHash, requestID string) (Reservation, error) {
	return scanReservation(s.db.QueryRowContext(ctx, reservationColumns+` WHERE session_hash = ? AND request_id = ?`,
		sessionHash, requestID))
}

// ReservationForHandle reads the unique reservation of one handle.
func (s *Store) ReservationForHandle(ctx context.Context, handleID string) (Reservation, error) {
	return scanReservation(s.db.QueryRowContext(ctx, reservationColumns+` WHERE handle_id = ?`, handleID))
}

// UpdateReservation records the placeholder state of one reservation.
func (s *Store) UpdateReservation(ctx context.Context, reservation Reservation) error {
	_, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_reservations
		SET state = ?, placeholder_name = ?, placeholder_uid = ?, placeholder_resource_version = ?,
			fence_epoch = ?, updated_at = ?
		WHERE session_hash = ? AND request_id = ? AND handle_id = ?`,
		reservation.State, reservation.PlaceholderName, reservation.PlaceholderUID, reservation.PlaceholderRV,
		reservation.FenceEpoch,
		millis(s.now()), reservation.SessionHash, reservation.RequestID, reservation.HandleID)
	if err != nil {
		return fmt.Errorf("legacyremoval: update reservation: %w", err)
	}
	return nil
}

// ReleaseReservation deletes a non-accepted reservation (KOSD-C-138).
func (s *Store) ReleaseReservation(ctx context.Context, sessionHash, requestID, handleID string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM legacy_removal_reservations
		WHERE session_hash = ? AND request_id = ? AND handle_id = ? AND state <> ?`,
		sessionHash, requestID, handleID, ReservationAccepted)
	if err != nil {
		return fmt.Errorf("legacyremoval: release reservation: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: release reservation: %w", err)
	}
	if affected != 1 {
		return ErrNotFound
	}
	return nil
}

const acceptedColumns = `SELECT session_hash, username, account_id, request_id, handle_id, request_binding, installation_uid,
	declaration, operation, namespace, resource, name, target_uid, target_resource_version,
	application_group, application_kind, application_namespace, application_name,
	application_uid, application_version, placeholder_name, placeholder_uid,
	placeholder_resource_version, placeholder_annotations, accepted_at, dispatch_evidence,
	dispatch_outcome, terminal_state, terminal_code, terminal_evidence, terminal_observed_at, success_reclaimed_at
	FROM legacy_removal_requests`

func scanAccepted(row interface{ Scan(...any) error }) (Accepted, error) {
	var (
		accepted                               Accepted
		acceptedAt                             int64
		terminalObservedAt, successReclaimedAt sql.NullInt64
	)
	err := row.Scan(&accepted.SessionHash, &accepted.Username, &accepted.AccountID, &accepted.RequestID, &accepted.HandleID,
		&accepted.RequestBinding, &accepted.InstallationUID, &accepted.Declaration,
		&accepted.Operation, &accepted.Namespace, &accepted.Resource, &accepted.Name,
		&accepted.TargetUID, &accepted.TargetResourceVersion,
		&accepted.ApplicationGroup, &accepted.ApplicationKind, &accepted.ApplicationNamespace,
		&accepted.ApplicationName, &accepted.ApplicationUID,
		&accepted.ApplicationVersion, &accepted.PlaceholderName, &accepted.PlaceholderUID,
		&accepted.PlaceholderResourceVersion, &accepted.PlaceholderAnnotations, &acceptedAt,
		&accepted.DispatchEvidence, &accepted.DispatchOutcome, &accepted.TerminalState, &accepted.TerminalCode,
		&accepted.TerminalEvidence, &terminalObservedAt, &successReclaimedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Accepted{}, ErrNotFound
	}
	if err != nil {
		return Accepted{}, fmt.Errorf("legacyremoval: read accepted request: %w", err)
	}
	accepted.AcceptedAt = fromMillis(acceptedAt)
	accepted.TerminalObservedAt = scanTimePtr(terminalObservedAt)
	accepted.SuccessReclaimedAt = scanTimePtr(successReclaimedAt)
	return accepted, nil
}

// AcceptedForRequest reads one accepted request by original session and
// request ID.
func (s *Store) AcceptedForRequest(ctx context.Context, sessionHash, requestID string) (Accepted, error) {
	return scanAccepted(s.db.QueryRowContext(ctx, acceptedColumns+` WHERE session_hash = ? AND request_id = ?`,
		sessionHash, requestID))
}

// AcceptedForHandle reads the accepted request a consumed handle bound.
func (s *Store) AcceptedForHandle(ctx context.Context, handleID string) (Accepted, error) {
	return scanAccepted(s.db.QueryRowContext(ctx, acceptedColumns+` WHERE handle_id = ?`, handleID))
}

// AcceptRequest atomically persists the acceptance reference, accepted request
// ID and handle consumption, marks the reservation accepted and opens admission
// for the same closed_drained fence epoch (KOSD-C-128, KOSD-C-138). It returns
// ErrAcceptConflict when any prerequisite no longer holds.
func (s *Store) AcceptRequest(ctx context.Context, accepted Accepted, fenceEpoch int64, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("legacyremoval: begin accept: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `UPDATE legacy_removal_reservations
		SET state = ?, updated_at = ?
		WHERE session_hash = ? AND request_id = ? AND handle_id = ?`,
		ReservationAccepting, millis(now), accepted.SessionHash, accepted.RequestID, accepted.HandleID); err != nil {
		return fmt.Errorf("legacyremoval: order acceptance reservation: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE legacy_removal_credentials
		SET consumed_at = ?, consumed_by = ?
		WHERE id = ? AND kind = 'handle' AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > ?`,
		millis(now), accepted.RequestID, accepted.HandleID, millis(now))
	if err != nil {
		return fmt.Errorf("legacyremoval: consume handle: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: consume handle: %w", err)
	}
	if affected != 1 {
		return ErrAcceptConflict
	}
	var fenceState string
	var fenceCurrent int64
	err = tx.QueryRowContext(ctx, `SELECT epoch, state FROM legacy_removal_fences
		WHERE installation_uid = ? AND namespace = ?`, accepted.InstallationUID, accepted.Namespace).
		Scan(&fenceCurrent, &fenceState)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrAcceptConflict
	}
	if err != nil {
		return fmt.Errorf("legacyremoval: read acceptance fence: %w", err)
	}
	if fenceCurrent != fenceEpoch || (fenceState != FenceClosedDrained && fenceState != FenceOpen) {
		return ErrAcceptConflict
	}
	result, err = tx.ExecContext(ctx, `INSERT INTO legacy_removal_requests
		(session_hash, username, account_id, request_id, handle_id, request_binding, installation_uid, declaration,
		 operation, namespace, resource, name, target_uid, target_resource_version,
		 application_group, application_kind, application_namespace, application_name,
		 application_uid, application_version, placeholder_name, placeholder_uid,
		 placeholder_resource_version, placeholder_annotations, accepted_at, dispatch_evidence, dispatch_outcome)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING`,
		accepted.SessionHash, accepted.Username, accepted.AccountID, accepted.RequestID, accepted.HandleID, accepted.RequestBinding,
		accepted.InstallationUID, accepted.Declaration, accepted.Operation, accepted.Namespace,
		accepted.Resource, accepted.Name, accepted.TargetUID, accepted.TargetResourceVersion,
		accepted.ApplicationGroup, accepted.ApplicationKind, accepted.ApplicationNamespace,
		accepted.ApplicationName,
		accepted.ApplicationUID, accepted.ApplicationVersion, accepted.PlaceholderName,
		accepted.PlaceholderUID, accepted.PlaceholderResourceVersion, accepted.PlaceholderAnnotations,
		millis(accepted.AcceptedAt), accepted.DispatchEvidence, accepted.DispatchOutcome)
	if err != nil {
		return fmt.Errorf("legacyremoval: insert accepted request: %w", err)
	}
	affected, err = result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: insert accepted request: %w", err)
	}
	if affected != 1 {
		return ErrAcceptConflict
	}
	result, err = tx.ExecContext(ctx, `UPDATE legacy_removal_reservations
		SET state = ?, placeholder_name = ?, placeholder_uid = ?, placeholder_resource_version = ?, updated_at = ?
		WHERE session_hash = ? AND request_id = ? AND handle_id = ? AND state <> ?`,
		ReservationAccepted, accepted.PlaceholderName, accepted.PlaceholderUID,
		accepted.PlaceholderResourceVersion, millis(now),
		accepted.SessionHash, accepted.RequestID, accepted.HandleID, ReservationAccepted)
	if err != nil {
		return fmt.Errorf("legacyremoval: mark reservation accepted: %w", err)
	}
	affected, err = result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: mark reservation accepted: %w", err)
	}
	if affected != 1 {
		return ErrAcceptConflict
	}
	if fenceState == FenceClosedDrained {
		opened, err := tx.ExecContext(ctx, `UPDATE legacy_removal_fences
			SET state = ?, previous_opened_epoch = ?, round_owner = '', round_lease_until = 0, updated_at = ?
			WHERE installation_uid = ? AND namespace = ? AND epoch = ? AND state = ?`,
			FenceOpen, fenceEpoch, millis(now), accepted.InstallationUID, accepted.Namespace, fenceEpoch, FenceClosedDrained)
		if err != nil {
			return fmt.Errorf("legacyremoval: open acceptance fence: %w", err)
		}
		openedRows, err := opened.RowsAffected()
		if err != nil {
			return fmt.Errorf("legacyremoval: open acceptance fence: %w", err)
		}
		if openedRows != 1 {
			return ErrAcceptConflict
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("legacyremoval: commit accept: %w", err)
	}
	return nil
}

// UpdateAcceptedTerminal persists the terminal evidence of one accepted
// request (KOSD-C-138).
func (s *Store) UpdateAcceptedTerminal(ctx context.Context, sessionHash, requestID, state, code, evidence string, observedAt time.Time) error {
	result, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_requests
		SET terminal_state = ?, terminal_code = ?, terminal_evidence = ?, terminal_observed_at = ?
		WHERE session_hash = ? AND request_id = ? AND terminal_state = ''`,
		state, code, evidence, millis(observedAt), sessionHash, requestID)
	if err != nil {
		return fmt.Errorf("legacyremoval: persist terminal evidence: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: persist terminal evidence: %w", err)
	}
	if affected == 1 {
		return nil
	}
	existing, readErr := s.AcceptedForRequest(ctx, sessionHash, requestID)
	if readErr != nil {
		return readErr
	}
	if existing.TerminalState == state && existing.TerminalCode == code {
		return nil
	}
	return ErrAcceptConflict
}

// UpdateDispatchEvidence records the dispatch binding before a delete is sent
// (KOSD-C-138).
func (s *Store) UpdateDispatchEvidence(ctx context.Context, sessionHash, requestID, evidence string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_requests
		SET dispatch_evidence = ?
		WHERE session_hash = ? AND request_id = ? AND dispatch_evidence = ''`,
		evidence, sessionHash, requestID)
	if err != nil {
		return fmt.Errorf("legacyremoval: record dispatch evidence: %w", err)
	}
	return nil
}

// UpdateDispatchOutcome retains the authoritative answer of the one recorded
// delete dispatch (KOSD-C-138). A repeated identical answer is idempotent; a
// terminal row keeps its first answer.
func (s *Store) UpdateDispatchOutcome(ctx context.Context, sessionHash, requestID, outcome string) error {
	result, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_requests
		SET dispatch_outcome = ?
		WHERE session_hash = ? AND request_id = ? AND dispatch_outcome = '' AND terminal_state = ''`,
		outcome, sessionHash, requestID)
	if err != nil {
		return fmt.Errorf("legacyremoval: retain dispatch outcome: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("legacyremoval: retain dispatch outcome: %w", err)
	}
	if affected == 1 {
		return nil
	}
	existing, readErr := s.AcceptedForRequest(ctx, sessionHash, requestID)
	if readErr != nil {
		return readErr
	}
	if existing.DispatchOutcome == outcome || existing.TerminalState != "" {
		return nil
	}
	return ErrAcceptConflict
}

// MarkSuccessReclaimed records that the successful placeholder was confirmed
// reclaimed by its own UID/version (KOSD-C-138).
func (s *Store) MarkSuccessReclaimed(ctx context.Context, sessionHash, requestID string, at time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_requests
		SET success_reclaimed_at = ? WHERE session_hash = ? AND request_id = ? AND terminal_state = ? AND success_reclaimed_at IS NULL`,
		millis(at), sessionHash, requestID, StateSucceeded)
	if err != nil {
		return fmt.Errorf("legacyremoval: mark success reclaimed: %w", err)
	}
	return nil
}

// PendingAccepted lists accepted requests that still need reconciliation
// (KOSD-C-138).
func (s *Store) PendingAccepted(ctx context.Context) ([]Accepted, error) {
	rows, err := s.db.QueryContext(ctx, acceptedColumns+` WHERE terminal_state = ''
		OR (terminal_state = ? AND success_reclaimed_at IS NULL)`, StateSucceeded)
	if err != nil {
		return nil, fmt.Errorf("legacyremoval: list pending accepted: %w", err)
	}
	defer rows.Close()
	var records []Accepted
	for rows.Next() {
		record, err := scanAccepted(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("legacyremoval: list pending accepted: %w", err)
	}
	return records, nil
}

// ClaimDispatch atomically records the dispatch binding of one accepted
// request before a delete is sent (KOSD-C-138). It returns false when another
// dispatch was already recorded, so the same acceptance never sends a second
// delete.
func (s *Store) ClaimDispatch(ctx context.Context, sessionHash, requestID, evidence string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE legacy_removal_requests
		SET dispatch_evidence = ?
		WHERE session_hash = ? AND request_id = ? AND dispatch_evidence = '' AND terminal_state = ''`,
		evidence, sessionHash, requestID)
	if err != nil {
		return false, fmt.Errorf("legacyremoval: claim dispatch: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("legacyremoval: claim dispatch: %w", err)
	}
	return affected == 1, nil
}
