package identity

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/change"
)

// TestOfferLedgerPublishesWithdrawsAndOrdersPendingClaims covers KOSD-C-141:
// a repeated sync with the same facts does not move the revision, a new
// publish does, and a pending confirmation blocks both a new published state
// and a withdrawal until its storage result is attributed.
func TestOfferLedgerPublishesWithdrawsAndOrdersPendingClaims(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	first := change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", Version: "1.0.0", Published: true,
	}
	if err := offers.Put(ctx, first, t0); err != nil {
		t.Fatalf("publish the first offer: %v", err)
	}
	stored, err := offers.Get(ctx, "demo", "web")
	if err != nil || stored == nil {
		t.Fatalf("read the offer: %+v (err %v)", stored, err)
	}
	if stored.OfferRevision != 1 || !stored.Published || stored.Digest != "sha256:a" ||
		stored.SnapshotName != "upgrade-a" || stored.SnapshotUID != "uid-a" {
		t.Fatalf("offer = %+v, want the published first version", stored)
	}

	// A repeated sync with the same facts is not a new publish.
	if err := offers.Put(ctx, first, t0.Add(time.Minute)); err != nil {
		t.Fatalf("repeat the same offer: %v", err)
	}
	repeated, _ := offers.Get(ctx, "demo", "web")
	if repeated.OfferRevision != stored.OfferRevision {
		t.Fatalf("repeated publish revision = %d, want %d", repeated.OfferRevision, stored.OfferRevision)
	}

	// Publishing a new version moves the revision so an older confirmation can
	// no longer claim the offer.
	second := first
	second.Digest, second.SnapshotName, second.SnapshotUID, second.Version = "sha256:b", "upgrade-b", "uid-b", "1.1.0"
	if err := offers.Put(ctx, second, t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("publish the second version: %v", err)
	}
	stored, _ = offers.Get(ctx, "demo", "web")
	if stored.OfferRevision != 2 || stored.Digest != "sha256:b" {
		t.Fatalf("offer after the second publish = %+v, want revision 2 at sha256:b", stored)
	}

	claim := change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: t0.Add(5 * time.Minute),
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	}
	reservation, err := receipts.ReserveClaim(ctx, claim)
	if err != nil || reservation.StorageKey == "" {
		t.Fatalf("reserve the claim: %+v (err %v)", reservation, err)
	}
	storageKey := reservation.StorageKey
	held, _ := offers.Get(ctx, "demo", "web")
	if held.PendingKey != "confirmation-1" {
		t.Fatalf("pending key = %q, want the confirmation", held.PendingKey)
	}

	// Another instance cannot reserve the held entry.
	other := claim
	other.InstanceUID, other.ConfirmationID = "uid-2", "confirmation-2"
	if _, err := receipts.ReserveClaim(ctx, other); !errors.Is(err, change.ErrOfferPending) {
		t.Fatalf("claim of a held offer = %v, want ErrOfferPending", err)
	}

	// A pending confirmation blocks a new published state and a withdrawal.
	third := second
	third.Digest, third.SnapshotName, third.SnapshotUID, third.Version = "sha256:c", "upgrade-c", "uid-c", "1.2.0"
	if err := offers.Put(ctx, third, t0.Add(3*time.Minute)); !errors.Is(err, change.ErrOfferPending) {
		t.Fatalf("publish while pending = %v, want ErrOfferPending", err)
	}
	if err := offers.Withdraw(ctx, "demo", "web", t0.Add(3*time.Minute)); !errors.Is(err, change.ErrOfferPending) {
		t.Fatalf("withdraw while pending = %v, want ErrOfferPending", err)
	}
	still, _ := offers.Get(ctx, "demo", "web")
	if still.Digest != "sha256:b" || still.OfferRevision != 2 || !still.Published || still.PendingKey != "confirmation-1" {
		t.Fatalf("held offer changed = %+v, want the published facts kept", still)
	}

	// Completion must carry the claim's storage key; a wrong key leaves the
	// pending claim in place so the result stays unknown.
	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		"another-write", change.Visibility{Owner: "alice"}, t0.Add(4*time.Minute)); err == nil {
		t.Fatal("completion with a foreign storage key was attributed")
	}
	pending, _ := receipts.Get(ctx, "uid-1", "confirmation-1")
	if pending == nil || pending.State != change.ReceiptPending {
		t.Fatalf("receipt after the refused completion = %+v, want pending", pending)
	}

	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		storageKey, change.Visibility{Owner: "alice", Members: []string{"bob"}, AllowGuests: true},
		t0.Add(4*time.Minute)); err != nil {
		t.Fatalf("complete the claim: %v", err)
	}
	accepted, _ := receipts.Get(ctx, "uid-1", "confirmation-1")
	if accepted == nil || accepted.State != change.ReceiptAccepted || accepted.Response != `{"accepted":true}` ||
		accepted.AcceptedAt == nil || !accepted.AcceptedAt.Equal(t0.Add(4*time.Minute)) {
		t.Fatalf("accepted receipt = %+v", accepted)
	}
	if accepted.Owner != "alice" || len(accepted.Members) != 1 || accepted.Members[0] != "bob" || !accepted.AllowGuests {
		t.Fatalf("receipt visibility = %+v, want the completed visibility", accepted)
	}
	released, _ := offers.Get(ctx, "demo", "web")
	if released.PendingKey != "" {
		t.Fatalf("pending key after completion = %q, want cleared", released.PendingKey)
	}

	// Once the pending key is cleared, the withdrawal commits and moves the
	// revision.
	if err := offers.Withdraw(ctx, "demo", "web", t0.Add(5*time.Minute)); err != nil {
		t.Fatalf("withdraw after completion: %v", err)
	}
	withdrawn, _ := offers.Get(ctx, "demo", "web")
	if withdrawn.Published || withdrawn.OfferRevision != 3 {
		t.Fatalf("withdrawn offer = %+v, want unpublished at revision 3", withdrawn)
	}
	if err := offers.Withdraw(ctx, "demo", "missing", t0); !errors.Is(err, change.ErrOfferNotPublished) {
		t.Fatalf("withdraw an absent offer = %v, want ErrOfferNotPublished", err)
	}
}

// TestReceiptLedgerClaimsOncePerInstanceAndRollback covers KOSD-C-141: an
// instance gets one pending confirmation at a time, and a rollback gets one
// accepted retryUpgrade even when a second reference is presented.
func TestReceiptLedgerClaimsOncePerInstanceAndRollback(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	offer := change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", Version: "1.0.0", Published: true,
	}
	if err := offers.Put(ctx, offer, t0); err != nil {
		t.Fatalf("publish the offer: %v", err)
	}
	stored, _ := offers.Get(ctx, "demo", "web")
	base := change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: t0.Add(5 * time.Minute),
		RetryKey: "uid-1|rollback-1",
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	}
	reservation, err := receipts.ReserveClaim(ctx, base)
	if err != nil {
		t.Fatalf("reserve the first claim: %v", err)
	}
	storageKey := reservation.StorageKey
	secondClaim := base
	secondClaim.ConfirmationID = "confirmation-2"
	if _, err := receipts.ReserveClaim(ctx, secondClaim); !errors.Is(err, change.ErrInstancePending) {
		t.Fatalf("second claim of the instance = %v, want ErrInstancePending", err)
	}
	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		storageKey, change.Visibility{Owner: "alice"}, t0.Add(time.Minute)); err != nil {
		t.Fatalf("complete the first claim: %v", err)
	}

	// The same rollback identity cannot be accepted a second time under another
	// confirmation.
	retry := base
	retry.ConfirmationID = "confirmation-2"
	if _, err := receipts.ReserveClaim(ctx, retry); !errors.Is(err, change.ErrRetryAccepted) {
		t.Fatalf("second retry of the rollback = %v, want ErrRetryAccepted", err)
	}

	// A different rollback identity is a new retry and may claim.
	next := base
	next.ConfirmationID, next.RetryKey = "confirmation-3", "uid-1|rollback-2"
	if _, err := receipts.ReserveClaim(ctx, next); err != nil {
		t.Fatalf("retry of a new rollback: %v", err)
	}
}

// TestReceiptLedgerRejectsAStaleOfferAndReleasesANoWriteClaim covers
// KOSD-C-141: a claim against a moved offer is refused without writing a
// receipt, and releasing a pending claim lets a later confirmation reserve the
// instance and the catalogue withdraw the entry again.
func TestReceiptLedgerRejectsAStaleOfferAndReleasesANoWriteClaim(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	if err := offers.Put(ctx, change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", Version: "1.0.0", Published: true,
	}, t0); err != nil {
		t.Fatalf("publish the offer: %v", err)
	}
	stored, _ := offers.Get(ctx, "demo", "web")
	claim := change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: t0.Add(5 * time.Minute),
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	}

	stale := claim
	stale.Offer = &change.OfferFacts{
		Source: "demo", Entry: "web", Digest: "sha256:other",
		SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
		OfferRevision: stored.OfferRevision,
	}
	if _, err := receipts.ReserveClaim(ctx, stale); !errors.Is(err, change.ErrOfferStale) {
		t.Fatalf("claim with a changed digest = %v, want ErrOfferStale", err)
	}
	missing := claim
	missing.Offer = &change.OfferFacts{
		Source: "demo", Entry: "missing", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", OfferRevision: 1,
	}
	if _, err := receipts.ReserveClaim(ctx, missing); !errors.Is(err, change.ErrOfferNotPublished) {
		t.Fatalf("claim of an absent offer = %v, want ErrOfferNotPublished", err)
	}
	if receipt, err := receipts.Get(ctx, "uid-1", "confirmation-1"); err != nil || receipt != nil {
		t.Fatalf("a refused claim stored a receipt: %+v (err %v)", receipt, err)
	}

	reservation, err := receipts.ReserveClaim(ctx, claim)
	if err != nil || reservation.StorageKey == "" {
		t.Fatalf("reserve the claim: %+v (err %v)", reservation, err)
	}
	storageKey := reservation.StorageKey
	// A no-write result releases the claim, so the instance and the offer are
	// free again and the withdrawal can commit.
	if err := receipts.ReleaseClaim(ctx, "uid-1", "confirmation-1", storageKey); err != nil {
		t.Fatalf("release the pending claim: %v", err)
	}
	if receipt, err := receipts.Get(ctx, "uid-1", "confirmation-1"); err != nil || receipt != nil {
		t.Fatalf("released receipt = %+v (err %v), want it cleared", receipt, err)
	}
	released, _ := offers.Get(ctx, "demo", "web")
	if released.PendingKey != "" {
		t.Fatalf("pending key after release = %q, want cleared", released.PendingKey)
	}
	if _, err := receipts.ReserveClaim(ctx, claim); err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	if err := receipts.CompleteClaim(ctx, "uid-1", "unknown", "", "", change.Visibility{}, t0); err == nil {
		t.Fatal("completing an unknown confirmation succeeded")
	}
}

// TestReceiptLedgerPutReplacesAndOfferLedgerListOrders covers the read-back
// surface the C-123 history and the catalogue sync use: a receipt is keyed by
// instance and confirmation, a repeated put replaces it, and the stored offers
// list deterministically by source and entry.
func TestReceiptLedgerPutReplacesAndOfferLedgerListOrders(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	for _, entry := range []string{"web", "alpha"} {
		if err := offers.Put(ctx, change.Offer{
			Source: "demo", Entry: entry, Digest: "sha256:" + entry,
			SnapshotName: "upgrade-" + entry, SnapshotUID: "uid-" + entry,
			Version: "1.0.0", Published: true,
		}, t0); err != nil {
			t.Fatalf("publish %s: %v", entry, err)
		}
	}
	listed, err := offers.List(ctx)
	if err != nil || len(listed) != 2 {
		t.Fatalf("List = %+v (err %v), want two offers", listed, err)
	}
	if listed[0].Entry != "alpha" || listed[1].Entry != "web" || !listed[0].Published || listed[0].OfferRevision != 1 {
		t.Fatalf("List order = %+v, want alpha then web at revision 1", listed)
	}

	acceptedAt := t0.Add(time.Minute)
	receipt := change.Receipt{
		InstanceUID: "uid-1", ConfirmationID: "confirmation-1", Namespace: "default", Name: "web",
		Action: "upgrade", Account: "alice", SessionID: "session-1", State: change.ReceiptAccepted,
		Response: `{"accepted":true}`, StorageKey: "write-1", OfferSource: "demo", OfferEntry: "web",
		Owner: "alice", Members: []string{"bob"}, AllowGuests: true, AcceptedAt: &acceptedAt,
		ExpiresAt: t0.Add(5 * time.Minute),
	}
	if err := receipts.Put(ctx, receipt); err != nil {
		t.Fatalf("put the receipt: %v", err)
	}
	stored, err := receipts.Get(ctx, "uid-1", "confirmation-1")
	if err != nil || stored == nil {
		t.Fatalf("Get = %+v (err %v)", stored, err)
	}
	if stored.State != change.ReceiptAccepted || stored.Response != `{"accepted":true}` ||
		stored.Owner != "alice" || !stored.AllowGuests || len(stored.Members) != 1 ||
		stored.AcceptedAt == nil || !stored.AcceptedAt.Equal(acceptedAt) ||
		!stored.ExpiresAt.Equal(t0.Add(5*time.Minute)) {
		t.Fatalf("stored receipt = %+v", stored)
	}

	// A repeated put replaces the receipt in place instead of failing on the
	// key.
	receipt.Response, receipt.Members = `{"accepted":true,"retry":true}`, []string{}
	if err := receipts.Put(ctx, receipt); err != nil {
		t.Fatalf("replace the receipt: %v", err)
	}
	replaced, err := receipts.Get(ctx, "uid-1", "confirmation-1")
	if err != nil || replaced == nil || replaced.Response != `{"accepted":true,"retry":true}` || len(replaced.Members) != 0 {
		t.Fatalf("replaced receipt = %+v (err %v)", replaced, err)
	}
}

// TestReceiptLedgerListsPendingAndKeepsAcceptedOnLateRelease covers
// KOSD-C-123 / KOSD-C-141: pending receipts are listable for recovery without
// the original reference, and a late no-write release never deletes a receipt
// whose write was already attributed.
func TestReceiptLedgerListsPendingAndKeepsAcceptedOnLateRelease(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	acceptedAt := t0.Add(time.Minute)

	if err := receipts.Put(ctx, change.Receipt{
		InstanceUID: "uid-1", ConfirmationID: "confirmation-accepted", Namespace: "default", Name: "web",
		Action: "upgrade", Account: "alice", SessionID: "session-1", State: change.ReceiptAccepted,
		Response: `{"accepted":true}`, StorageKey: "write-1", OfferSource: "demo", OfferEntry: "web",
		Owner: "alice", Members: []string{}, AcceptedAt: &acceptedAt, ExpiresAt: t0.Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("put the accepted receipt: %v", err)
	}
	if err := receipts.Put(ctx, change.Receipt{
		InstanceUID: "uid-2", ConfirmationID: "confirmation-pending", Namespace: "default", Name: "web",
		Action: "upgrade", Account: "alice", SessionID: "session-1", State: change.ReceiptPending,
		StorageKey: "write-2", OfferSource: "demo", OfferEntry: "web",
		Owner: "alice", Members: []string{}, ExpiresAt: t0.Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("put the pending receipt: %v", err)
	}

	pending, err := receipts.Pending(ctx)
	if err != nil || len(pending) != 1 || pending[0].ConfirmationID != "confirmation-pending" ||
		pending[0].StorageKey != "write-2" {
		t.Fatalf("Pending = %+v (err %v), want only the pending receipt", pending, err)
	}
	if err := receipts.ReleaseClaim(ctx, "uid-1", "confirmation-accepted", "write-1"); err != nil {
		t.Fatalf("late release of an accepted receipt: %v", err)
	}
	kept, err := receipts.Get(ctx, "uid-1", "confirmation-accepted")
	if err != nil || kept == nil || kept.State != change.ReceiptAccepted {
		t.Fatalf("receipt after late release = %+v (err %v), want the accepted receipt kept", kept, err)
	}
}

// TestReceiptLedgerReleaseIsBoundToTheStorageKey covers KOSD-C-123 / KOSD-C-141:
// a release only clears the pending claim carrying the same storage key, so a
// late result from an older request cannot clear a newer pending request or
// its catalogue hold.
func TestReceiptLedgerReleaseIsBoundToTheStorageKey(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	if err := offers.Put(ctx, change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", Version: "1.0.0", Published: true,
	}, t0); err != nil {
		t.Fatalf("publish the offer: %v", err)
	}
	stored, _ := offers.Get(ctx, "demo", "web")
	claim := change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: t0.Add(5 * time.Minute),
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	}
	first, err := receipts.ReserveClaim(ctx, claim)
	if err != nil || first.StorageKey == "" {
		t.Fatalf("reserve the first claim: %+v (err %v)", first, err)
	}
	if err := receipts.ReleaseClaim(ctx, "uid-1", "confirmation-1", "an-older-key"); err != nil {
		t.Fatalf("release with a foreign key: %v", err)
	}
	held, _ := receipts.Get(ctx, "uid-1", "confirmation-1")
	if held == nil || held.State != change.ReceiptPending || held.StorageKey != first.StorageKey {
		t.Fatalf("receipt after a foreign-key release = %+v, want the pending claim kept", held)
	}
	offer, _ := offers.Get(ctx, "demo", "web")
	if offer == nil || offer.PendingKey != "confirmation-1" {
		t.Fatalf("offer after a foreign-key release = %+v, want the pending key kept", offer)
	}

	if err := receipts.ReleaseClaim(ctx, "uid-1", "confirmation-1", first.StorageKey); err != nil {
		t.Fatalf("release with the claim key: %v", err)
	}
	if cleared, _ := receipts.Get(ctx, "uid-1", "confirmation-1"); cleared != nil {
		t.Fatalf("receipt after the keyed release = %+v, want it cleared", cleared)
	}
	if offer, _ := offers.Get(ctx, "demo", "web"); offer == nil || offer.PendingKey != "" {
		t.Fatalf("offer after the keyed release = %+v, want the pending key cleared", offer)
	}

	second, err := receipts.ReserveClaim(ctx, claim)
	if err != nil || second.StorageKey == "" || second.StorageKey == first.StorageKey {
		t.Fatalf("reserve a newer claim = %+v (err %v), want a fresh storage key", second, err)
	}
	if err := receipts.ReleaseClaim(ctx, "uid-1", "confirmation-1", first.StorageKey); err != nil {
		t.Fatalf("late release with the older key: %v", err)
	}
	newer, _ := receipts.Get(ctx, "uid-1", "confirmation-1")
	if newer == nil || newer.State != change.ReceiptPending || newer.StorageKey != second.StorageKey {
		t.Fatalf("receipt after a late older-key release = %+v, want the newer pending claim kept", newer)
	}
	offer, _ = offers.Get(ctx, "demo", "web")
	if offer == nil || offer.PendingKey != "confirmation-1" {
		t.Fatalf("offer after a late older-key release = %+v, want the hold kept", offer)
	}

	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		second.StorageKey, change.Visibility{Owner: "alice"}, t0.Add(time.Minute)); err != nil {
		t.Fatalf("complete the newer claim: %v", err)
	}
	if err := receipts.ReleaseClaim(ctx, "uid-1", "confirmation-1", second.StorageKey); err != nil {
		t.Fatalf("release an accepted receipt: %v", err)
	}
	accepted, _ := receipts.Get(ctx, "uid-1", "confirmation-1")
	if accepted == nil || accepted.State != change.ReceiptAccepted {
		t.Fatalf("receipt after releasing an accepted claim = %+v, want it kept", accepted)
	}
}

// TestReceiptLedgerReserveReturnsAcceptedReplay covers KOSD-C-141: a repeated
// reservation for an already accepted (instance UID, confirmation ID) returns
// the original receipt without a fresh storage key, another pending row or a
// new catalogue hold.
func TestReceiptLedgerReserveReturnsAcceptedReplay(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	if err := offers.Put(ctx, change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", Version: "1.0.0", Published: true,
	}, t0); err != nil {
		t.Fatalf("publish the offer: %v", err)
	}
	stored, _ := offers.Get(ctx, "demo", "web")
	claim := change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: t0.Add(5 * time.Minute),
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	}
	reservation, err := receipts.ReserveClaim(ctx, claim)
	if err != nil || reservation.StorageKey == "" {
		t.Fatalf("reserve the claim: %+v (err %v)", reservation, err)
	}
	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		reservation.StorageKey, change.Visibility{Owner: "alice", Members: []string{"bob"}},
		t0.Add(time.Minute)); err != nil {
		t.Fatalf("complete the claim: %v", err)
	}

	replay, err := receipts.ReserveClaim(ctx, claim)
	if err != nil {
		t.Fatalf("reserve an accepted confirmation: %v", err)
	}
	if replay.StorageKey != "" || replay.Replay == nil {
		t.Fatalf("replay = %+v, want the accepted receipt without a new key", replay)
	}
	if replay.Replay.State != change.ReceiptAccepted || replay.Replay.Response != `{"accepted":true}` ||
		replay.Replay.StorageKey != reservation.StorageKey || replay.Replay.Owner != "alice" ||
		len(replay.Replay.Members) != 1 || replay.Replay.Members[0] != "bob" {
		t.Fatalf("replayed receipt = %+v, want the original accepted receipt", replay.Replay)
	}
	if pending, _ := receipts.Pending(ctx); len(pending) != 0 {
		t.Fatalf("pending receipts after replay = %+v, want none", pending)
	}
	if offer, _ := offers.Get(ctx, "demo", "web"); offer == nil || offer.PendingKey != "" {
		t.Fatalf("offer after replay = %+v, want the pending key untouched", offer)
	}
	var count int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM instance_receipts`).Scan(&count); err != nil {
		t.Fatalf("count the receipts: %v", err)
	}
	if count != 1 {
		t.Fatalf("receipt count = %d, want the one original receipt", count)
	}

	foreign := claim
	foreign.Account, foreign.SessionID = "bob", "session-2"
	if _, err := receipts.ReserveClaim(ctx, foreign); err == nil {
		t.Fatal("replaying an accepted receipt from another session succeeded")
	}
}

// TestReceiptLedgerConcurrentReserveYieldsOneClaim covers KOSD-C-141: two
// concurrent reservations for the same confirmation yield exactly one storage
// key; the other observes the pending winner and no second placeholder is left
// behind. Once the winner completes, the same reference replays its receipt.
func TestReceiptLedgerConcurrentReserveYieldsOneClaim(t *testing.T) {
	ctx := context.Background()
	store := changeStore(t)
	offers := OfferLedger{Store: store}
	receipts := ReceiptLedger{Store: store}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	if err := offers.Put(ctx, change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:a",
		SnapshotName: "upgrade-a", SnapshotUID: "uid-a", Version: "1.0.0", Published: true,
	}, t0); err != nil {
		t.Fatalf("publish the offer: %v", err)
	}
	stored, _ := offers.Get(ctx, "demo", "web")
	claim := change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: t0.Add(5 * time.Minute),
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	}

	type outcome struct {
		reservation change.ClaimReservation
		err         error
	}
	results := make(chan outcome, 2)
	var group sync.WaitGroup
	for index := 0; index < 2; index++ {
		group.Add(1)
		go func() {
			defer group.Done()
			reservation, err := receipts.ReserveClaim(ctx, claim)
			results <- outcome{reservation: reservation, err: err}
		}()
	}
	group.Wait()
	close(results)

	var winner change.ClaimReservation
	keys := 0
	pendingErrors := 0
	for result := range results {
		switch {
		case result.err == nil && result.reservation.StorageKey != "":
			keys++
			winner = result.reservation
		case errors.Is(result.err, change.ErrInstancePending):
			pendingErrors++
		default:
			t.Fatalf("unexpected concurrent reservation result: %+v (err %v)", result.reservation, result.err)
		}
	}
	if keys != 1 || pendingErrors != 1 {
		t.Fatalf("concurrent reservations = %d keys, %d pending, want exactly one of each", keys, pendingErrors)
	}
	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		winner.StorageKey, change.Visibility{Owner: "alice"}, t0.Add(time.Minute)); err != nil {
		t.Fatalf("complete the winning claim: %v", err)
	}
	replay, err := receipts.ReserveClaim(ctx, claim)
	if err != nil || replay.Replay == nil || replay.StorageKey != "" ||
		replay.Replay.Response != `{"accepted":true}` {
		t.Fatalf("replay after the concurrent claim = %+v (err %v), want the original receipt", replay, err)
	}
	var count int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM instance_receipts`).Scan(&count); err != nil {
		t.Fatalf("count the receipts: %v", err)
	}
	if count != 1 {
		t.Fatalf("receipt count after concurrent claim = %d, want one", count)
	}
}
