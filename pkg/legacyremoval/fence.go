package legacyremoval

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"
)

// FenceGate holds the persistent per-namespace admission fence and drives the
// controller inventory query over the private channel (KOSD-C-128).
type FenceGate struct {
	Store     *Store
	Catalog   Catalog
	Inventory InventoryClient
	// RecoverWrites verifies an admitted ordinary write's terminal state
	// through the executor's retained answer after a lost response or a
	// process replacement; the drain finishes only a confirmed write
	// (KOSD-C-128).
	RecoverWrites AdmittedWriteRecovery
	// mu serializes rounds in this process; the database epoch compares
	// writes across replicas.
	mu sync.Mutex
	// inFlight tracks a passed round whose caller has not finished the
	// current request's object re-read and authorization checks; background
	// driving must not open, rotate or revoke such a round (KOSD-C-128).
	inFlight map[string]*inFlightRound
	// roundLease overrides the shared ownership lease for tests; zero uses
	// fenceRoundLease.
	roundLease time.Duration
}

// AdmittedWriteRecovery reports whether one admitted ordinary write has a
// confirmed terminal state (true) or still needs verification (false).
type AdmittedWriteRecovery func(ctx context.Context, write AdmittedWrite) (bool, error)

// Ordinary write side-effect classifications shared with the trusted entry.
const (
	UserWriteSideEffectsNone    = "none"
	UserWriteSideEffectsUnknown = "unknown"
)

// inFlightRound is one passed gate round owned by an active request until
// the request ends its admission order by opening or releasing it.
type inFlightRound struct {
	id       string
	epoch    int64
	done     chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
	stop     chan struct{}
	hbDone   chan struct{}
	lost     chan struct{}
	stopOnce sync.Once
	lostOnce sync.Once
}

const (
	fenceRoundLease = 2 * time.Minute
	fenceRoundPoll  = 20 * time.Millisecond
)

// AdmitUserWrite reports whether the current approved solution may accept new
// user creates, updates and deletes of DesktopEntry in one namespace
// (KOSD-C-128). Only an open fence of the current installation approval
// admits writes; a missing fence, a closed round or an unapproved namespace
// refuses.
func (g *FenceGate) AdmitUserWrite(ctx context.Context, installUID, namespace string) (bool, error) {
	if g == nil || g.Store == nil || g.Catalog == nil || installUID == "" || namespace == "" {
		return false, nil
	}
	install, err := g.Catalog.Installation(ctx)
	if err != nil {
		return false, err
	}
	if install.UID != installUID ||
		!containsString(install.ApprovedDeleteNamespaces, namespace) ||
		!containsString(install.ReadableNamespaces, namespace) {
		return false, nil
	}
	fence, found, err := g.Store.FenceFor(ctx, install.UID, namespace)
	if err != nil {
		return false, err
	}
	return found && fence.State == FenceOpen, nil
}

// UserWriteLease drives one admitted ordinary DesktopEntry write through its
// persisted stages. Every transition is a compare-and-set expecting the stage
// that performs it: a loser re-reads the persisted stage and exits, and never
// settles an unknown write (KOSD-C-128).
type UserWriteLease struct {
	store   *Store
	id      string
	writeID string
	mu      sync.Mutex
}

// ID returns the admitted write's lease identity.
func (l *UserWriteLease) ID() string { return l.id }

// Current reads the persisted state of this admitted write.
func (l *UserWriteLease) Current(ctx context.Context) (AdmittedWrite, bool, error) {
	if l == nil || l.store == nil {
		return AdmittedWrite{}, false, errors.New("legacyremoval: write lease has no store")
	}
	return l.store.GetUserWrite(ctx, l.id)
}

// WriteID returns the stable dispatch ID of the current stage.
func (l *UserWriteLease) WriteID() string {
	if l == nil {
		return ""
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.writeID
}

func (l *UserWriteLease) stageContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

// PreparePlaceholder records the exact placeholder create payload before it is
// dispatched (KOSD-C-128).
func (l *UserWriteLease) PreparePlaceholder(ctx context.Context, plan string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.PrepareUserWritePlaceholder(stageCtx, l.id, l.WriteID(), plan, l.store.now())
}

// ConfirmPlaceholder advances placeholder_intent to placeholder_confirmed.
func (l *UserWriteLease) ConfirmPlaceholder(ctx context.Context, writeID, uid, resourceVersion string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.ConfirmUserWritePlaceholder(stageCtx, l.id, writeID, uid, resourceVersion, l.store.now())
}

// PrepareFormalization advances placeholder_confirmed to formalization_intent
// and returns its fresh stable dispatch ID.
func (l *UserWriteLease) PrepareFormalization(ctx context.Context, plan string) (string, bool, error) {
	if l == nil || l.store == nil {
		return "", false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	writeID, ok, err := l.store.PrepareUserWriteFormalization(stageCtx, l.id, plan, l.store.now())
	if err != nil || !ok {
		return "", false, err
	}
	l.mu.Lock()
	l.writeID = writeID
	l.mu.Unlock()
	return writeID, true, nil
}

// ConfirmFormalization advances formalization_intent to
// formalization_confirmed.
func (l *UserWriteLease) ConfirmFormalization(ctx context.Context, writeID string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.ConfirmUserWriteFormalization(stageCtx, l.id, writeID, l.store.now())
}

// ConfirmOwnership advances the confirmed create stage to ownership_confirmed.
func (l *UserWriteLease) ConfirmOwnership(ctx context.Context, fromStage string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.ConfirmUserWriteOwnership(stageCtx, l.id, fromStage, l.store.now())
}

// PrepareDispatch records the exact update/delete/direct-create payload before
// it is dispatched (KOSD-C-128).
func (l *UserWriteLease) PrepareDispatch(ctx context.Context, plan string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.PrepareUserWriteDispatchPlan(stageCtx, l.id, l.WriteID(), plan, l.store.now())
}

// ConfirmDispatch advances dispatch_intent to dispatch_confirmed.
func (l *UserWriteLease) ConfirmDispatch(ctx context.Context, writeID, resultUID, resultRV string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.ConfirmUserWriteDispatch(stageCtx, l.id, writeID, resultUID, resultRV, l.store.now())
}

// PrepareFailure records the failure intent for the expected stage before any
// annnotation projection (KOSD-C-105).
func (l *UserWriteLease) PrepareFailure(ctx context.Context, stage, writeID, code, message, resultID, targetUID, targetRV string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.PrepareUserWriteFailure(stageCtx, l.id, stage, writeID, code, message, resultID, targetUID, targetRV, l.store.now())
}

// ConfirmFailure advances failed_intent to failed_confirmed after the original
// object's projection is readable (KOSD-C-105).
func (l *UserWriteLease) ConfirmFailure(ctx context.Context, resultID string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.ConfirmUserWriteFailure(stageCtx, l.id, resultID, l.store.now())
}

// Finish settles the expected terminal stage and releases the drain lease.
func (l *UserWriteLease) Finish(ctx context.Context, stage string) (bool, error) {
	if l == nil || l.store == nil {
		return false, errors.New("legacyremoval: write lease has no store")
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.FinishUserWriteFrom(stageCtx, l.id, stage, l.store.now())
}

// Abandon settles a write that never prepared a dispatch plan; it can only
// succeed while no side effect could have been dispatched (KOSD-C-128).
func (l *UserWriteLease) Abandon(ctx context.Context) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	stageCtx, cancel := l.stageContext(ctx)
	defer cancel()
	return l.store.AbandonUserWrite(stageCtx, l.id, l.WriteID(), l.store.now())
}

// DispatchGeneration reads the persisted ledger generation permitted for one
// stage of this lease; zero means no dispatch permit was committed.
func (l *UserWriteLease) DispatchGeneration(ctx context.Context, writeID string) (int64, error) {
	if l == nil || l.store == nil {
		return 0, nil
	}
	return l.store.UserWriteDispatchGeneration(ctx, l.id, writeID)
}

// PermitDispatch persists the verified ledger generation as this stage's one
// dispatch permit before any execution call is allowed (KOSD-C-105).
func (l *UserWriteLease) PermitDispatch(ctx context.Context, writeID string, generation int64) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.PermitUserWriteDispatch(ctx, l.id, writeID, generation, l.store.now())
}

// FailureDispatchGeneration reads the persisted ledger generation permitted
// for one failure projection (KOSD-C-105).
func (l *UserWriteLease) FailureDispatchGeneration(ctx context.Context, resultID string) (int64, error) {
	if l == nil || l.store == nil {
		return 0, nil
	}
	return l.store.UserWriteFailureDispatchGeneration(ctx, l.id, resultID)
}

// PermitFailureDispatch persists the verified ledger generation as the one
// failure-projection dispatch permit before its Patch may be sent.
func (l *UserWriteLease) PermitFailureDispatch(ctx context.Context, resultID string, generation int64) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.PermitUserWriteFailureDispatch(ctx, l.id, resultID, generation, l.store.now())
}

// RecordPrepareRefusal persists the confirmed refusal evidence of one batch
// member whose placeholder creation could not proceed (KOSD-C-104).
func (l *UserWriteLease) RecordPrepareRefusal(ctx context.Context, code, message string) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.RecordBatchPrepareRefusal(ctx, l.id, code, message, l.store.now())
}

// MarkNotSent settles a batch member whose placeholder creation is confirmed
// never sent, so it needs no compensating delete (KOSD-C-104).
func (l *UserWriteLease) MarkNotSent(ctx context.Context) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.MarkBatchMemberNotSent(ctx, l.id, l.store.now())
}

// BeginCleanup records the stable dispatch ID of one compensating placeholder
// delete and returns the ID that can still be dispatched (KOSD-C-104).
func (l *UserWriteLease) BeginCleanup(ctx context.Context, cleanupWriteID string) (string, bool, error) {
	if l == nil || l.store == nil {
		return "", false, nil
	}
	return l.store.BeginBatchCleanup(ctx, l.id, cleanupWriteID, l.store.now())
}

// CleanupDispatchGeneration reads the persisted ledger generation permitted
// for the compensating placeholder delete (KOSD-C-104).
func (l *UserWriteLease) CleanupDispatchGeneration(ctx context.Context, writeID string) (int64, error) {
	if l == nil || l.store == nil {
		return 0, nil
	}
	return l.store.BatchCleanupDispatchGeneration(ctx, l.id, writeID)
}

// PermitCleanup persists the verified ledger generation as the compensating
// delete's one dispatch permit before it may be sent (KOSD-C-104).
func (l *UserWriteLease) PermitCleanup(ctx context.Context, writeID string, generation int64) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.PermitBatchCleanupDispatch(ctx, l.id, writeID, generation, l.store.now())
}

// ConfirmCleanup records the same-dispatch delete receipt of one compensating
// placeholder delete (KOSD-C-104).
func (l *UserWriteLease) ConfirmCleanup(ctx context.Context) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.ConfirmBatchCleanupDispatch(ctx, l.id, l.store.now())
}

// CompleteCleanup settles the member after the delete receipt and the
// original UID's disappearance were both verified (KOSD-C-104).
func (l *UserWriteLease) CompleteCleanup(ctx context.Context) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	return l.store.CompleteBatchCleanup(ctx, l.id, l.store.now())
}

// BeginUserWrite atomically checks the open fence and records the admitted
// ordinary write until its terminal state (KOSD-C-128). A write admitted
// before the close shares the admission order with the drain: the fence close
// refuses new admissions while already-admitted writes keep draining.
func (g *FenceGate) BeginUserWrite(ctx context.Context, installUID, namespace string) (*UserWriteLease, bool, error) {
	return g.BeginUserWriteFor(ctx, installUID, namespace, UserWriteDescriptor{})
}

// BeginUserWriteFor atomically checks the open fence and records the object
// operation this admitted write covers until its terminal state (KOSD-C-128).
func (g *FenceGate) BeginUserWriteFor(ctx context.Context, installUID, namespace string, descriptor UserWriteDescriptor) (*UserWriteLease, bool, error) {
	if g == nil || g.Store == nil || g.Catalog == nil || installUID == "" || namespace == "" {
		return nil, false, nil
	}
	install, err := g.Catalog.Installation(ctx)
	if err != nil {
		return nil, false, err
	}
	if install.UID != installUID ||
		!containsString(install.ApprovedDeleteNamespaces, namespace) ||
		!containsString(install.ReadableNamespaces, namespace) {
		return nil, false, nil
	}
	id, err := newUUID()
	if err != nil {
		return nil, false, err
	}
	writeID, err := newUUID()
	if err != nil {
		return nil, false, err
	}
	admitted, err := g.Store.AdmitUserWrite(ctx, install.UID, namespace, id, writeID, descriptor, g.Store.now())
	if err != nil || !admitted {
		return nil, admitted, err
	}
	return &UserWriteLease{store: g.Store, id: id, writeID: writeID}, true, nil
}

// UserWriteBatchItem is one write in an atomic batch admission. Every item is
// committed with its complete first plan in one transaction or none is kept
// (KOSD-C-105).
type UserWriteBatchItem struct {
	Namespace  string
	Descriptor UserWriteDescriptor
}

// UserWriteBatchPlan is one atomic batch admission carrying the original plan.
type UserWriteBatchPlan struct {
	Key             string
	InstallationUID string
	AccountID       string
	SessionHash     string
	Plan            string
	Items           []UserWriteBatchItem
}

// BeginUserWrites atomically admits an entire ordinary DesktopEntry batch
// after checking the approved namespaces and every open fence under one
// database transaction (KOSD-C-105).
func (g *FenceGate) BeginUserWrites(ctx context.Context, installUID string, items []UserWriteBatchItem) ([]*UserWriteLease, bool, error) {
	return g.BeginUserWriteBatch(ctx, UserWriteBatchPlan{
		InstallationUID: installUID,
		Items:           items,
	})
}

// BeginUserWriteBatch atomically admits a whole batch and persists its original
// plan in the same transaction (KOSD-C-105, KOSD-C-128).
func (g *FenceGate) BeginUserWriteBatch(ctx context.Context, batch UserWriteBatchPlan) ([]*UserWriteLease, bool, error) {
	installUID := batch.InstallationUID
	items := batch.Items
	if g == nil || g.Store == nil || g.Catalog == nil || installUID == "" {
		return nil, false, nil
	}
	if len(items) == 0 {
		return nil, true, nil
	}
	install, err := g.Catalog.Installation(ctx)
	if err != nil {
		return nil, false, err
	}
	if install.UID != installUID {
		return nil, false, nil
	}
	admissions := make([]UserWriteAdmissionItem, 0, len(items))
	leases := make([]*UserWriteLease, 0, len(items))
	for _, item := range items {
		if item.Namespace == "" ||
			!containsString(install.ApprovedDeleteNamespaces, item.Namespace) ||
			!containsString(install.ReadableNamespaces, item.Namespace) {
			return nil, false, nil
		}
		id, err := newUUID()
		if err != nil {
			return nil, false, err
		}
		writeID, err := newUUID()
		if err != nil {
			return nil, false, err
		}
		admissions = append(admissions, UserWriteAdmissionItem{
			InstallationUID: install.UID,
			Namespace:       item.Namespace,
			ID:              id,
			WriteID:         writeID,
			Descriptor:      item.Descriptor,
		})
		leases = append(leases, &UserWriteLease{store: g.Store, id: id, writeID: writeID})
	}
	var admitted bool
	if batch.Key != "" {
		admitted, err = g.Store.AdmitUserWriteBatch(ctx, UserWriteBatchRecord{
			Key: batch.Key, InstallationUID: install.UID,
			AccountID: batch.AccountID, SessionHash: batch.SessionHash, Plan: batch.Plan,
		}, admissions, g.Store.now())
	} else {
		admitted, err = g.Store.AdmitUserWrites(ctx, admissions, g.Store.now())
	}
	if err != nil || !admitted {
		return nil, admitted, err
	}
	return leases, true, nil
}

// PendingUserWrites lists the namespace's admitted writes whose terminal
// state is not confirmed yet (KOSD-C-128).
func (g *FenceGate) PendingUserWrites(ctx context.Context, installUID, namespace string) ([]AdmittedWrite, error) {
	if g == nil || g.Store == nil {
		return nil, nil
	}
	return g.Store.PendingUserWrites(ctx, installUID, namespace)
}

// UserWrite reads one admitted ordinary write after a process replacement.
func (g *FenceGate) UserWrite(ctx context.Context, id string) (AdmittedWrite, bool, error) {
	if g == nil || g.Store == nil {
		return AdmittedWrite{}, false, nil
	}
	return g.Store.GetUserWrite(ctx, id)
}

// UserWriteResult reads one admitted write by its opaque result reference
// (KOSD-C-105).
func (g *FenceGate) UserWriteResult(ctx context.Context, resultID string) (AdmittedWrite, bool, error) {
	if g == nil || g.Store == nil {
		return AdmittedWrite{}, false, nil
	}
	return g.Store.GetUserWriteByResultID(ctx, resultID)
}

// UserWriteRequest reads the original admitted write of one canonical request
// binding (KOSD-C-12).
func (g *FenceGate) UserWriteRequest(ctx context.Context, requestKey string) (AdmittedWrite, bool, error) {
	if g == nil || g.Store == nil {
		return AdmittedWrite{}, false, nil
	}
	return g.Store.GetUserWriteByRequestKey(ctx, requestKey)
}

// UserWriteBinding reads one admitted write by its create-mode-free original
// binding (KOSD-C-13).
func (g *FenceGate) UserWriteBinding(ctx context.Context, bindingKey string) (AdmittedWrite, bool, error) {
	if g == nil || g.Store == nil {
		return AdmittedWrite{}, false, nil
	}
	return g.Store.GetUserWriteByBindingKey(ctx, bindingKey)
}

// UserWriteBatch reads the original persisted batch plan (KOSD-C-105).
func (g *FenceGate) UserWriteBatch(ctx context.Context, key string) (UserWriteBatchRecord, bool, error) {
	if g == nil || g.Store == nil {
		return UserWriteBatchRecord{}, false, nil
	}
	return g.Store.GetUserWriteBatch(ctx, key)
}

// UserWriteBatchWrites lists the writes admitted as one original batch.
func (g *FenceGate) UserWriteBatchWrites(ctx context.Context, key string) ([]AdmittedWrite, error) {
	if g == nil || g.Store == nil {
		return nil, nil
	}
	return g.Store.UserWritesByBatch(ctx, key)
}

// PublishUserWriteBatch commits the whole-batch acceptance after every
// required placeholder is readable (KOSD-C-104).
func (g *FenceGate) PublishUserWriteBatch(ctx context.Context, key string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.PublishUserWriteBatch(ctx, key, g.Store.now())
}

// FailUserWriteBatch persists a confirmed prepare failure and blocks
// publication on the original batch (KOSD-C-104).
func (g *FenceGate) FailUserWriteBatch(ctx context.Context, key string, failure BatchFailure) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.FailUserWriteBatch(ctx, key, failure, g.Store.now())
}

// ReleaseUserWriteBatch settles a failed prepare after cleanup evidence is
// complete, clearing the reservation and its drain block (KOSD-C-104).
func (g *FenceGate) ReleaseUserWriteBatch(ctx context.Context, key string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.ReleaseUserWriteBatch(ctx, key)
}

// PrepareUserWritePlaceholder records the placeholder payload before dispatch.
func (g *FenceGate) PrepareUserWritePlaceholder(ctx context.Context, id, writeID, plan string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.PrepareUserWritePlaceholder(ctx, id, writeID, plan, g.Store.now())
}

// ConfirmUserWritePlaceholder advances placeholder_intent to confirmed.
func (g *FenceGate) ConfirmUserWritePlaceholder(ctx context.Context, id, writeID, uid, resourceVersion string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.ConfirmUserWritePlaceholder(ctx, id, writeID, uid, resourceVersion, g.Store.now())
}

// PrepareUserWriteFormalization advances placeholder_confirmed to
// formalization_intent with a new stable dispatch ID.
func (g *FenceGate) PrepareUserWriteFormalization(ctx context.Context, id, plan string) (string, bool, error) {
	if g == nil || g.Store == nil {
		return "", false, nil
	}
	return g.Store.PrepareUserWriteFormalization(ctx, id, plan, g.Store.now())
}

// ConfirmUserWriteFormalization advances formalization_intent to confirmed.
func (g *FenceGate) ConfirmUserWriteFormalization(ctx context.Context, id, writeID string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.ConfirmUserWriteFormalization(ctx, id, writeID, g.Store.now())
}

// ConfirmUserWriteOwnership advances the confirmed create to ownership
// evidence confirmed.
func (g *FenceGate) ConfirmUserWriteOwnership(ctx context.Context, id, fromStage string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.ConfirmUserWriteOwnership(ctx, id, fromStage, g.Store.now())
}

// PrepareUserWriteDispatchPlan records the update/delete/direct-create payload
// before dispatch.
func (g *FenceGate) PrepareUserWriteDispatchPlan(ctx context.Context, id, writeID, plan string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.PrepareUserWriteDispatchPlan(ctx, id, writeID, plan, g.Store.now())
}

// ConfirmUserWriteDispatch advances dispatch_intent to confirmed.
func (g *FenceGate) ConfirmUserWriteDispatch(ctx context.Context, id, writeID, resultUID, resultRV string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.ConfirmUserWriteDispatch(ctx, id, writeID, resultUID, resultRV, g.Store.now())
}

// PrepareUserWriteFailure records the failure intent for the expected stage.
func (g *FenceGate) PrepareUserWriteFailure(ctx context.Context, id, stage, writeID, code, message, resultID, targetUID, targetRV string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.PrepareUserWriteFailure(ctx, id, stage, writeID, code, message, resultID, targetUID, targetRV, g.Store.now())
}

// ConfirmUserWriteFailure advances failed_intent to failed_confirmed after the
// original object's projection is readable.
func (g *FenceGate) ConfirmUserWriteFailure(ctx context.Context, id, resultID string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.ConfirmUserWriteFailure(ctx, id, resultID, g.Store.now())
}

// FinishUserWriteFrom settles the expected terminal stage.
func (g *FenceGate) FinishUserWriteFrom(ctx context.Context, id, stage string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.FinishUserWriteFrom(ctx, id, stage, g.Store.now())
}

// AbandonUserWrite settles a write that never prepared a dispatch plan.
func (g *FenceGate) AbandonUserWrite(ctx context.Context, id, writeID string) (bool, error) {
	if g == nil || g.Store == nil {
		return false, nil
	}
	return g.Store.AbandonUserWrite(ctx, id, writeID, g.Store.now())
}

// Lease reads one admitted write as a lease handle so recovery can drive its
// persisted stage machine after a process replacement (KOSD-C-128).
func (g *FenceGate) Lease(ctx context.Context, id string) (*UserWriteLease, bool, error) {
	if g == nil || g.Store == nil {
		return nil, false, nil
	}
	write, found, err := g.Store.GetUserWrite(ctx, id)
	if err != nil || !found {
		return nil, found, err
	}
	return &UserWriteLease{store: g.Store, id: write.ID, writeID: write.WriteID}, true, nil
}

// Evaluate returns the current gate verdict for one namespace. A passed
// verdict carries an Open callback that the caller invokes only after the
// current request's object re-read and authorization checks have finished
// (KOSD-C-128).
func (g *FenceGate) Evaluate(ctx context.Context, namespace string) (GateVerdict, error) {
	if g == nil || g.Store == nil || g.Catalog == nil {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	install, err := g.Catalog.Installation(ctx)
	if err != nil || install.UID == "" {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	if !containsString(install.ApprovedDeleteNamespaces, namespace) ||
		!containsString(install.ReadableNamespaces, namespace) {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	round, ok := g.acquireRound(ctx, namespace)
	if !ok {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	fence, owned := g.claimRound(ctx, install.UID, namespace, round, true)
	if !owned {
		g.clearInFlight(namespace, round)
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	return g.holdRound(ctx, install, namespace, fence, round)
}

// BeginRound atomically closes admission with a new epoch and then drives the
// drain and inventory query (KOSD-C-128). A periodic or install-enable caller
// uses it to keep the gate evidence current without waiting for a user write.
func (g *FenceGate) BeginRound(ctx context.Context, namespace string) (GateVerdict, error) {
	if g == nil || g.Store == nil || g.Catalog == nil {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	install, err := g.Catalog.Installation(ctx)
	if err != nil || install.UID == "" {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	if !containsString(install.ApprovedDeleteNamespaces, namespace) ||
		!containsString(install.ReadableNamespaces, namespace) {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	round, ok := g.acquireRound(ctx, namespace)
	if !ok {
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	fence, owned := g.claimRound(ctx, install.UID, namespace, round, true)
	if !owned {
		g.clearInFlight(namespace, round)
		return GateVerdict{State: GateSourceUnavailable}, nil
	}
	return g.holdRound(ctx, install, namespace, fence, round)
}

// acquireRound atomically checks and takes ownership of the one in-flight
// round of a namespace, waiting for a previous owner to finish first. The
// check and the registration happen under the same lock, so two callers
// racing an idle fence cannot both proceed to draw a new epoch (KOSD-C-128).
func (g *FenceGate) acquireRound(ctx context.Context, namespace string) (*inFlightRound, bool) {
	for {
		g.mu.Lock()
		round, ok := g.inFlight[namespace]
		if !ok {
			if g.inFlight == nil {
				g.inFlight = map[string]*inFlightRound{}
			}
			id, _ := newUUID()
			round = &inFlightRound{id: id, done: make(chan struct{})}
			g.inFlight[namespace] = round
			g.mu.Unlock()
			return round, true
		}
		g.mu.Unlock()
		select {
		case <-round.done:
		case <-ctx.Done():
			return nil, false
		}
	}
}

// tryAcquireRound takes ownership of the in-flight slot only when it is idle;
// background driving uses it to skip a round rather than wait for it
// (KOSD-C-128).
func (g *FenceGate) tryAcquireRound(namespace string) *inFlightRound {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, busy := g.inFlight[namespace]; busy {
		return nil
	}
	if g.inFlight == nil {
		g.inFlight = map[string]*inFlightRound{}
	}
	id, _ := newUUID()
	round := &inFlightRound{id: id, done: make(chan struct{})}
	g.inFlight[namespace] = round
	return round
}

// claimRound takes the shared ownership of one namespace's round. A waiting
// caller holds off until the current owner releases or its lease expires, so
// replicas never rotate the epoch or run a second inventory query at once; a
// background driver skips instead of waiting (KOSD-C-128).
func (g *FenceGate) claimRound(ctx context.Context, installUID, namespace string, round *inFlightRound, wait bool) (Fence, bool) {
	for {
		fence, owned, err := g.Store.ClaimFenceRound(ctx, installUID, namespace, round.id, g.leaseDuration())
		if err != nil {
			return Fence{}, false
		}
		if owned {
			round.epoch = fence.Epoch
			g.startRoundOwnership(ctx, installUID, namespace, round, fence.Epoch)
			return fence, true
		}
		if !wait {
			return Fence{}, false
		}
		select {
		case <-ctx.Done():
			return Fence{}, false
		case <-time.After(fenceRoundPoll):
		}
	}
}

func (g *FenceGate) leaseDuration() time.Duration {
	if g != nil && g.roundLease > 0 {
		return g.roundLease
	}
	return fenceRoundLease
}

// startRoundOwnership renews the shared lease for the whole in-flight round
// and cancels the round's operations if ownership is lost (KOSD-C-128).
func (g *FenceGate) startRoundOwnership(ctx context.Context, installUID, namespace string, round *inFlightRound, epoch int64) {
	if ctx == nil {
		ctx = context.Background()
	}
	lease := g.leaseDuration()
	interval := lease / 4
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	roundCtx, cancel := context.WithCancel(ctx)
	round.ctx = roundCtx
	round.cancel = cancel
	round.stop = make(chan struct{})
	round.hbDone = make(chan struct{})
	round.lost = make(chan struct{})
	go func() {
		defer close(round.hbDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-round.stop:
				return
			case <-ticker.C:
				renewCtx, renewCancel := context.WithTimeout(context.Background(), 5*time.Second)
				ok, err := g.Store.RenewFenceRound(renewCtx, installUID, namespace, round.id, epoch, lease)
				renewCancel()
				if err != nil || !ok {
					round.lostOnce.Do(func() { close(round.lost) })
					cancel()
					return
				}
			}
		}
	}()
}

func (g *FenceGate) stopRoundHeartbeat(round *inFlightRound) {
	round.stopOnce.Do(func() {
		if round.stop != nil {
			close(round.stop)
		}
	})
	if round.hbDone != nil {
		<-round.hbDone
	}
}

func roundLost(round *inFlightRound) bool {
	if round == nil || round.lost == nil {
		return false
	}
	select {
	case <-round.lost:
		return true
	default:
		return false
	}
}

// releaseRound clears shared ownership and the local in-flight slot. A
// release that cannot reach the database is retried by the lease expiry.
func (g *FenceGate) releaseRound(ctx context.Context, installUID, namespace string, round *inFlightRound, epoch int64) {
	g.stopRoundHeartbeat(round)
	if round.cancel != nil {
		round.cancel()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = g.Store.ReleaseFenceRound(releaseCtx, installUID, namespace, round.id, epoch)
	g.clearInFlight(namespace, round)
}

// holdRound runs one closed round and, when it passes, keeps the round
// in-flight until the caller's verification and admission order end so no
// other actor may open, rotate or revoke it meanwhile (KOSD-C-128).
func (g *FenceGate) holdRound(ctx context.Context, install Installation, namespace string, fence Fence, round *inFlightRound) (GateVerdict, error) {
	round.epoch = fence.Epoch
	roundCtx := round.ctx
	if roundCtx == nil {
		roundCtx = ctx
	}
	verdict, err := g.advanceLocked(roundCtx, install, namespace, fence)
	if (roundLost(round) || roundCtx.Err() != nil) && verdict.State == GatePassed {
		verdict = GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}
	}
	if err != nil || verdict.State != GatePassed || verdict.Open == nil {
		g.releaseRound(ctx, install.UID, namespace, round, fence.Epoch)
		return verdict, err
	}
	round.epoch = verdict.Epoch
	open := verdict.Open
	verdict.Open = func(openCtx context.Context) error {
		if err := g.verifyRoundOwner(openCtx, install.UID, namespace, round); err != nil {
			g.releaseRound(openCtx, install.UID, namespace, round, round.epoch)
			return err
		}
		err := open(openCtx)
		g.releaseRound(openCtx, install.UID, namespace, round, round.epoch)
		return err
	}
	verdict.Release = func() {
		g.releaseRound(context.Background(), install.UID, namespace, round, round.epoch)
	}
	return verdict, nil
}

func (g *FenceGate) verifyRoundOwner(ctx context.Context, installUID, namespace string, round *inFlightRound) error {
	if roundLost(round) {
		return ErrAcceptConflict
	}
	if ctx == nil {
		ctx = context.Background()
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	owned, err := g.Store.RenewFenceRound(checkCtx, installUID, namespace, round.id, round.epoch, g.leaseDuration())
	if err != nil {
		return err
	}
	if !owned {
		return ErrAcceptConflict
	}
	return nil
}

// clearInFlight ends one in-flight round exactly once.
func (g *FenceGate) clearInFlight(namespace string, round *inFlightRound) {
	g.mu.Lock()
	if g.inFlight[namespace] == round {
		delete(g.inFlight, namespace)
		close(round.done)
	}
	g.mu.Unlock()
}

func (g *FenceGate) advanceLocked(ctx context.Context, install Installation, namespace string, fence Fence) (GateVerdict, error) {
	if fence.State == FenceOpen {
		return GateVerdict{State: GatePassed, Epoch: fence.Epoch, Open: func(context.Context) error { return nil }}, nil
	}
	if fence.State == FenceClosedDraining {
		g.recoverPendingWrites(ctx, install.UID, namespace)
		drained, err := g.Store.MarkDrained(ctx, install.UID, namespace, fence.Epoch)
		if err != nil {
			return GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}, nil
		}
		if !drained {
			_ = g.Store.MarkPending(ctx, install.UID, namespace, fence.Epoch)
			return GateVerdict{State: GatePending, Epoch: fence.Epoch}, nil
		}
		fence.State = FenceClosedDrained
	}
	if fence.State != FenceClosedDrained {
		_ = g.Store.MarkPending(ctx, install.UID, namespace, fence.Epoch)
		return GateVerdict{State: GatePending, Epoch: fence.Epoch}, nil
	}
	if g.Inventory == nil {
		return GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}, nil
	}
	requestID, err := newUUID()
	if err != nil {
		return GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}, nil
	}
	var previous *string
	if fence.PreviousOpenedEpoch != nil {
		encoded := strconv.FormatInt(*fence.PreviousOpenedEpoch, 10)
		previous = &encoded
	}
	query := InventoryQuery{
		RequestID:       requestID,
		InstallationUID: install.UID,
		Namespace:       namespace,
		WriteFence: InventoryFence{
			Epoch:               strconv.FormatInt(fence.Epoch, 10),
			State:               FenceClosedDrained,
			PreviousOpenedEpoch: previous,
		},
	}
	response, err := g.Inventory.Query(ctx, query)
	if err != nil {
		return GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}, nil
	}
	switch response.GateState {
	case GatePending:
		_ = g.Store.MarkPending(ctx, install.UID, namespace, fence.Epoch)
		return GateVerdict{State: GatePending, Epoch: fence.Epoch}, nil
	case GateSourceUnavailable:
		return GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}, nil
	case GatePassed:
		epoch := fence.Epoch
		return GateVerdict{
			State: GatePassed,
			Epoch: epoch,
			Open: func(openCtx context.Context) error {
				opened, err := g.Store.OpenFence(openCtx, install.UID, namespace, epoch)
				if err != nil {
					return err
				}
				if !opened {
					return ErrAcceptConflict
				}
				return nil
			},
		}, nil
	default:
		return GateVerdict{State: GateSourceUnavailable, Epoch: fence.Epoch}, nil
	}
}

// recoverPendingWrites asks the configured executor-backed verifier to drive
// every admitted write that has not confirmed its terminal state. The
// verifier advances the persisted stage machine itself; this function never
// finishes a write on its behalf, so an unconfirmed write keeps blocking the
// drain (KOSD-C-128).
func (g *FenceGate) recoverPendingWrites(ctx context.Context, installUID, namespace string) {
	if g.RecoverWrites == nil || g.Store == nil {
		return
	}
	writes, err := g.Store.PendingUserWrites(ctx, installUID, namespace)
	if err != nil {
		return
	}
	for _, write := range writes {
		_, _ = g.RecoverWrites(ctx, write)
	}
}

// Drive runs the gate query on process start and while any approved namespace
// remains closed, so passing does not wait for the first user request
// (KOSD-C-128).
func (g *FenceGate) Drive(ctx context.Context, namespaces func(context.Context) ([]string, error), interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	runOnce := func() {
		if namespaces == nil {
			return
		}
		approved, err := namespaces(ctx)
		if err != nil {
			return
		}
		for _, namespace := range approved {
			g.driveNamespace(ctx, namespace)
		}
	}
	runOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

// driveNamespace advances one closed namespace without drawing a new epoch
// on every background tick: only an unseen namespace starts a round
// (KOSD-C-128).
func (g *FenceGate) driveNamespace(ctx context.Context, namespace string) {
	install, err := g.Catalog.Installation(ctx)
	if err != nil || install.UID == "" ||
		!containsString(install.ApprovedDeleteNamespaces, namespace) ||
		!containsString(install.ReadableNamespaces, namespace) {
		return
	}
	// A passed round owned by an active request keeps the same epoch closed
	// until its admission order ends; background driving must not open,
	// rotate or revoke it (KOSD-C-128).
	round := g.tryAcquireRound(namespace)
	if round == nil {
		return
	}
	defer g.clearInFlight(namespace, round)
	fence, found, err := g.Store.FenceFor(ctx, install.UID, namespace)
	if err != nil {
		return
	}
	if found && fence.State == FenceOpen {
		// Admitted writes still progress under an open fence without waiting
		// for a close round or a user retry (KOSD-C-128).
		g.recoverPendingWrites(ctx, install.UID, namespace)
		return
	}
	fence, owned := g.claimRound(ctx, install.UID, namespace, round, false)
	if !owned {
		return
	}
	round.epoch = fence.Epoch
	roundCtx := round.ctx
	if roundCtx == nil {
		roundCtx = ctx
	}
	verdict, _ := g.advanceLocked(roundCtx, install, namespace, fence)
	if verdict.State == GatePassed && verdict.Open != nil && !roundLost(round) && roundCtx.Err() == nil {
		if err := g.verifyRoundOwner(ctx, install.UID, namespace, round); err == nil {
			_ = verdict.Open(roundCtx)
		}
	}
	g.releaseRound(ctx, install.UID, namespace, round, fence.Epoch)
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
