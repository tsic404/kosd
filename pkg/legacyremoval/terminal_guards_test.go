package legacyremoval

import (
	"context"
	"testing"
)

func TestRemoval__SuccessWithNonCanonicalValueBlocksConfirmation(t *testing.T) {
	h := newHarness(t)
	entry, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")
	h.cluster.removeEntry("apps-a", entry.Name)

	placeholder, found := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	if !found {
		t.Fatal("accepted placeholder is missing")
	}
	placeholder.Annotations[WriteSuccessAnnotation] = "yes"
	h.cluster.putEntry(placeholder)

	install, failure := h.service.installation(context.Background(), StageExecute)
	if failure != nil {
		t.Fatalf("installation = %v", failure)
	}
	if h.service.confirmSuccess(context.Background(), accepted, install) {
		t.Fatal("confirmSuccess accepted a non-canonical success annotation")
	}
	if _, _, terminals, reclaims := h.cluster.counts(); terminals != 0 || reclaims != 0 {
		t.Fatalf("terminals=%d reclaims=%d, want no successor write after a malformed terminal", terminals, reclaims)
	}
	row, err := h.storeL.AcceptedForRequest(context.Background(), accepted.SessionHash, accepted.RequestID)
	if err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if row.TerminalState != "" || row.SuccessReclaimedAt != nil {
		t.Fatalf("row = %+v, want no terminal recorded", row)
	}
}

func TestRemoval__FailureAnnotationBlocksSuccessConfirmation(t *testing.T) {
	h := newHarness(t)
	entry, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")
	h.cluster.removeEntry("apps-a", entry.Name)

	placeholder, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	placeholder.Annotations[WriteFailureAnnotation] = FailureTargetChanged
	h.cluster.putEntry(placeholder)

	install, failure := h.service.installation(context.Background(), StageExecute)
	if failure != nil {
		t.Fatalf("installation = %v", failure)
	}
	if h.service.confirmSuccess(context.Background(), accepted, install) {
		t.Fatal("confirmSuccess overwrote an existing failure terminal")
	}
	if _, _, terminals, _ := h.cluster.counts(); terminals != 0 {
		t.Fatalf("terminals = %d, want 0", terminals)
	}
	after, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	if after.Annotations[WriteSuccessAnnotation] != "" {
		t.Fatalf("placeholder annotations = %v, want no success annotation", after.Annotations)
	}
}

func TestRemoval__ExistingFailureIsNotOverwritten(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")

	placeholder, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	placeholder.Annotations[WriteFailureAnnotation] = FailureForbidden
	h.cluster.putEntry(placeholder)

	install, failure := h.service.installation(context.Background(), StageExecute)
	if failure != nil {
		t.Fatalf("installation = %v", failure)
	}
	h.service.recordFailure(context.Background(), accepted, install, FailureTargetChanged)
	if _, _, terminals, _ := h.cluster.counts(); terminals != 0 {
		t.Fatalf("terminals = %d, want no rewrite of a different failure code", terminals)
	}
	after, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	if after.Annotations[WriteFailureAnnotation] != FailureForbidden {
		t.Fatalf("failure annotation = %q, want %s", after.Annotations[WriteFailureAnnotation], FailureForbidden)
	}
	row, err := h.storeL.AcceptedForRequest(context.Background(), accepted.SessionHash, accepted.RequestID)
	if err != nil {
		t.Fatalf("read accepted row: %v", err)
	}
	if row.TerminalState != "" {
		t.Fatalf("terminal state = %q, want no failure recorded", row.TerminalState)
	}
}

func TestRemoval__SuccessAnnotationBlocksFailureRecord(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")

	placeholder, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	placeholder.Annotations[WriteSuccessAnnotation] = "true"
	h.cluster.putEntry(placeholder)

	install, failure := h.service.installation(context.Background(), StageExecute)
	if failure != nil {
		t.Fatalf("installation = %v", failure)
	}
	h.service.recordFailure(context.Background(), accepted, install, FailureTargetChanged)
	if _, _, terminals, _ := h.cluster.counts(); terminals != 0 {
		t.Fatalf("terminals = %d, want no failure record beside success", terminals)
	}
	after, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	if after.Annotations[WriteFailureAnnotation] != "" {
		t.Fatalf("placeholder annotations = %v, want no failure annotation", after.Annotations)
	}
}

func TestRemoval__ReclaimRefusesPlaceholderWithFailureKey(t *testing.T) {
	h := newHarness(t)
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")

	placeholder, _ := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	placeholder.Annotations[WriteSuccessAnnotation] = "true"
	placeholder.Annotations[WriteFailureAnnotation] = ""
	h.cluster.putEntry(placeholder)

	accepted.TerminalState = StateSucceeded
	if h.service.reclaimAccepted(context.Background(), accepted) {
		t.Fatal("reclaimAccepted removed a placeholder carrying a failure annotation key")
	}
	if _, _, _, reclaims := h.cluster.counts(); reclaims != 0 {
		t.Fatalf("reclaims = %d, want 0", reclaims)
	}
	if _, found := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName); !found {
		t.Fatal("placeholder was removed despite the failure annotation key")
	}
}
