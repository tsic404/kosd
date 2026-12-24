package legacyremoval

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func seedReservation(t *testing.T, h *harness, credential Credential, requestID, placeholderName string,
	fenceEpoch int64, state string, placeholderUID, placeholderRV string) {
	t.Helper()
	reservation := Reservation{
		SessionHash: credential.Binding.SessionHash, RequestID: requestID,
		HandleID: credential.ID, HandleHash: credential.SecretHash,
		PlaceholderName: placeholderName, PlaceholderUID: placeholderUID,
		PlaceholderRV: placeholderRV, FenceEpoch: fenceEpoch, State: ReservationReserved,
		CreatedAt: h.clock.Now(), UpdatedAt: h.clock.Now(),
	}
	if err := h.storeL.ReserveOrRead(context.Background(), reservation); err != nil {
		t.Fatalf("seed reservation %s: %v", requestID, err)
	}
	if state != ReservationReserved {
		reservation.State = state
		if err := h.storeL.UpdateReservation(context.Background(), reservation); err != nil {
			t.Fatalf("update reservation state %s: %v", state, err)
		}
	}
}

func TestReconcile__UnresolvedAcceptanceIsUnknownBeforeGateOrExpiry(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	credential, err := h.storeL.CredentialByHash(context.Background(), secretHash(handle))
	if err != nil {
		t.Fatalf("read handle credential: %v", err)
	}
	// A reservation whose create was observed but whose acceptance commit was
	// never confirmed leaves the original request unresolved.
	seedReservation(t, h, credential, "R1", PlaceholderPrefix+"00000000-0000-4000-8000-000000000021",
		1, ReservationAccepting, "", "")

	// Even after the gate goes pending and the handle expires, the same
	// binding reads back acceptance unknown, not cutover_pending/expired, and
	// no result object or side-effect-free claim is returned.
	h.setGatePending("apps-a")
	h.clock.Advance(CredentialTTL)
	response := h.submit(h.owner, handle, "R1")
	errorBody := assertErrorEnvelope(t, response, http.StatusServiceUnavailable,
		CodeAcceptanceUnknown, StageSubmit, true, false, SideEffectsUnknown)
	_ = errorBody
	for _, forbidden := range []string{"state", "resultPath", "observedAt"} {
		if _, present := response.body[forbidden]; present {
			t.Fatalf("acceptance-unknown response carried %q: %s", forbidden, response.raw)
		}
	}

	// Another request ID on the same handle is a binding conflict even while
	// the gate is pending and the handle is revoked/expired. It never reveals
	// the occupied R1.
	response = h.submit(h.owner, handle, "R2")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)
	if creates, deletes, terminals, reclaims := h.cluster.counts(); creates != 0 || deletes != 0 || terminals != 0 || reclaims != 0 {
		t.Fatalf("unknown acceptance wrote objects: creates=%d deletes=%d terminals=%d reclaims=%d",
			creates, deletes, terminals, reclaims)
	}
}

func TestReconcile__ReservationConflictAndCleanRecovery(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	credential, err := h.storeL.CredentialByHash(context.Background(), secretHash(handle))
	if err != nil {
		t.Fatalf("read handle credential: %v", err)
	}
	placeholderName := PlaceholderPrefix + "00000000-0000-4000-8000-000000000031"
	seedReservation(t, h, credential, "R1", placeholderName, 1, ReservationReserved, "", "")

	// A different request ID cannot take the handle another request reserved.
	response := h.submit(h.owner, handle, "R2")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)
	if creates, _, _, _ := h.cluster.counts(); creates != 0 {
		t.Fatalf("conflicting request created %d placeholders", creates)
	}

	// The original request reuses its own reservation and placeholder name,
	// creates one placeholder and accepts one removal.
	response = h.submit(h.owner, handle, "R1")
	if response.status != http.StatusAccepted || response.body["state"] != StateAccepted {
		t.Fatalf("recovered R1 = %d %s, want 202 accepted", response.status, response.raw)
	}
	accepted, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1")
	if err != nil || accepted.PlaceholderName != placeholderName || accepted.PlaceholderUID == "" {
		t.Fatalf("recovered accepted = %+v (%v), want reserved placeholder name %s", accepted, err, placeholderName)
	}
	if creates, _, _, _ := h.cluster.counts(); creates != 1 {
		t.Fatalf("recovered R1 creates = %d, want 1", creates)
	}
	// A same-binding retry reads back the accepted view without another create.
	response = h.submit(h.owner, handle, "R1")
	if response.status != http.StatusAccepted || response.body["state"] != StateAccepted {
		t.Fatalf("recovered R1 retry = %d %s", response.status, response.raw)
	}
	if creates, _, _, _ := h.cluster.counts(); creates != 1 {
		t.Fatalf("retry created another placeholder: %d", creates)
	}
}

func TestReconcile__UnacceptedReservationCleansPendingPlaceholderThenRechecksAdmission(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	credential, err := h.storeL.CredentialByHash(context.Background(), secretHash(handle))
	if err != nil {
		t.Fatalf("read handle credential: %v", err)
	}
	placeholderName := PlaceholderPrefix + "00000000-0000-4000-8000-000000000041"
	uid, err := h.cluster.CreatePlaceholder(context.Background(), ExecutionBinding{}, "apps-a", placeholderName)
	if err != nil {
		t.Fatalf("create pending placeholder: %v", err)
	}
	placeholder, found := h.cluster.snapshotEntry("apps-a", placeholderName)
	if !found {
		t.Fatal("seeded placeholder missing")
	}
	seedReservation(t, h, credential, "R1", placeholderName, 1,
		ReservationCreated, uid, placeholder.ResourceVersion)

	// The gate closes and revokes the handle before acceptance: the unaccepted
	// reservation is cleaned by its own UID/version and released, then the
	// fresh admission check reports the pending gate.
	h.setGatePending("apps-a")
	response := h.submit(h.owner, handle, "R1")
	assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeCutoverPending, StageSubmit, true, false, SideEffectsNone)
	if _, found := h.cluster.snapshotEntry("apps-a", placeholderName); found {
		t.Fatal("unaccepted reservation left its pending placeholder behind")
	}
	if _, err := h.storeL.ReservationForRequest(context.Background(), h.owner.Session.TokenHash(), "R1"); err == nil {
		t.Fatal("unaccepted reservation was not released")
	}
	if _, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1"); err == nil {
		t.Fatal("cleaned reservation became an accepted request")
	}
	if _, deletes, _, reclaims := h.cluster.counts(); deletes != 0 || reclaims != 1 {
		t.Fatalf("cleanup deletes=%d reclaims=%d, want 0/1", deletes, reclaims)
	}

	// Once the gate passes again, the original handle was revoked and cannot
	// admit a new removal.
	h.setGatePassed()
	h.clock.Advance(time.Second)
	response = h.submit(h.owner, handle, "R1")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialRevoked, StageSubmit, false, true, SideEffectsNone)
}
