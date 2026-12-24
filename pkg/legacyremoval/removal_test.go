package legacyremoval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/write"
)

func (h *harness) accept(handle, requestID string) Accepted {
	h.t.Helper()
	response := h.submit(h.owner, handle, requestID)
	if response.status != http.StatusAccepted {
		h.t.Fatalf("submit %s = %d %s, want 202", requestID, response.status, response.raw)
	}
	accepted, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), requestID)
	if err != nil {
		h.t.Fatalf("read accepted %s: %v", requestID, err)
	}
	return accepted
}

func (h *harness) preparedEntry(namespace, name, uid string) (DesktopEntry, string) {
	h.t.Helper()
	entry := h.entry(namespace, name, uid, "owner", CleanupStateLegacyUnverifiable, nil)
	h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")
	handle := h.exchange(h.owner, h.selectTokens(h.owner, `{}`)[0])
	return entry, handle
}

func failuresEnvelope(t *testing.T, response apiResponse, state, code string) map[string]any {
	t.Helper()
	if response.status != http.StatusOK {
		t.Fatalf("terminal readback = %d %s, want 200", response.status, response.raw)
	}
	if response.body["state"] != state {
		t.Fatalf("state = %v, want %s", response.body["state"], state)
	}
	errorBody, ok := response.body["error"].(map[string]any)
	if !ok {
		t.Fatalf("terminal body has no error: %v", response.body)
	}
	if errorBody["code"] != code || errorBody["stage"] != StageExecute ||
		errorBody["retryable"] != false || errorBody["requires_user_action"] != true ||
		errorBody["sideEffects"] != SideEffectsNone {
		t.Fatalf("terminal error = %v, want %s/execute with no side effects", errorBody, code)
	}
	if value, present := errorBody["objectRef"]; !present || value != nil {
		t.Fatalf("terminal objectRef = %v (present=%v), want null", value, present)
	}
	return errorBody
}

func TestRemoval__AcceptancePlaceholderSuccessAndReclaim(t *testing.T) {
	h := newHarness(t)
	entry, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")

	if calls := h.dispatch.Calls(); len(calls) != 1 || calls[0][1] != "R1" {
		t.Fatalf("dispatch calls = %v, want one R1", calls)
	}
	if accepted.PlaceholderUID == "" || accepted.PlaceholderUID == accepted.TargetUID ||
		accepted.TargetUID != entry.UID || accepted.Namespace != entry.Namespace ||
		accepted.PlaceholderName == entry.Name ||
		!strings.HasPrefix(accepted.PlaceholderName, PlaceholderPrefix) {
		t.Fatalf("accepted = %+v, want distinct placeholder/target identities", accepted)
	}

	// The pending placeholder never enters anonymous selection.
	tokens := h.selectTokens(h.owner, `{}`)
	if len(tokens) != 1 {
		t.Fatalf("selection count with pending placeholder = %d, want only the legacy target", len(tokens))
	}
	reissued, err := h.storeL.CredentialByHash(context.Background(), secretHash(tokens[0]))
	if err != nil {
		t.Fatalf("read selection credential: %v", err)
	}
	if reissued.Binding.TargetUID != entry.UID || reissued.Binding.Name != entry.Name ||
		reissued.Binding.TargetResourceVersion != entry.ResourceVersion {
		t.Fatalf("selection bound %+v, want the formal target", reissued.Binding)
	}

	// Execute the one dispatched delete and its success readback.
	h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
	creates, deletes, terminals, reclaims := h.cluster.counts()
	if creates != 1 || deletes != 1 || terminals != 1 || reclaims != 1 {
		t.Fatalf("counts creates=%d deletes=%d terminals=%d reclaims=%d, want 1/1/1/1",
			creates, deletes, terminals, reclaims)
	}
	if _, found := h.cluster.snapshotEntry("apps-a", entry.Name); found {
		t.Fatal("succeeded removal left the original target")
	}
	if _, found := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName); found {
		t.Fatal("confirmed success placeholder was not reclaimed")
	}
	terminal, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1")
	if err != nil {
		t.Fatalf("read terminal row: %v", err)
	}
	if terminal.TerminalState != StateSucceeded || terminal.SuccessReclaimedAt == nil {
		t.Fatalf("terminal row = %+v, want confirmed succeeded and reclaimed", terminal)
	}
	if !strings.Contains(terminal.TerminalEvidence, `"targetUIDAbsent":true`) ||
		!strings.Contains(terminal.TerminalEvidence, WriteSuccessAnnotation) {
		t.Fatalf("terminal evidence = %s, want retained success evidence", terminal.TerminalEvidence)
	}

	// Both POST retry and GET project the succeeded terminal at 200.
	retry := h.submit(h.owner, handle, "R1")
	if retry.status != http.StatusOK || retry.body["state"] != StateSucceeded ||
		retry.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("R1 POST after success = %d %v", retry.status, retry.body)
	}
	if _, present := retry.body["error"]; present {
		t.Fatalf("succeeded result carried an error: %v", retry.body)
	}
	get := h.get(RequestPrefix+"R1", h.owner.Cookie, nil)
	if get.status != http.StatusOK || get.body["state"] != StateSucceeded {
		t.Fatalf("R1 GET after success = %d %v", get.status, get.body)
	}

	// Re-executing or retrying never sends a second delete.
	h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
	_, deletes, _, reclaims = h.cluster.counts()
	if deletes != 1 || reclaims != 1 {
		t.Fatalf("after retry deletes=%d reclaims=%d, want 1/1", deletes, reclaims)
	}

	// A restarted process reads the persisted terminal back unchanged.
	restarted := restartServer(t, h)
	freshGet := requestTo(t, restarted.URL, http.MethodGet, RequestPrefix+"R1", "", h.owner.Cookie, "")
	if freshGet.status != http.StatusOK || freshGet.body["state"] != StateSucceeded {
		t.Fatalf("restarted GET R1 = %d %v", freshGet.status, freshGet.body)
	}
	freshPost := requestTo(t, restarted.URL, http.MethodPost, RequestsPath,
		`{"legacyRemovalHandle":"`+handle+`","requestId":"R1"}`, h.owner.Cookie, h.origin.OriginHeader())
	if freshPost.status != http.StatusOK || freshPost.body["state"] != StateSucceeded {
		t.Fatalf("restarted POST R1 = %d %v", freshPost.status, freshPost.body)
	}
}

func TestRemoval__FailedTerminalAndStableFailureCode(t *testing.T) {
	cases := []struct {
		name    string
		outcome DeleteOutcome
		code    string
	}{
		{"target changed", DeleteTargetChanged, CodeTargetChanged},
		{"forbidden", DeleteForbidden, CodeForbidden},
		{"unavailable", DeleteUnavailable, CodeExtensionWriteUnavail},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			h := newHarness(t)
			entry, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
			accepted := h.accept(handle, "R1")
			h.cluster.setDeleteOutcome(testCase.outcome)

			h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
			_, deletes, terminals, reclaims := h.cluster.counts()
			if deletes != 1 || terminals != 1 || reclaims != 0 {
				t.Fatalf("counts deletes=%d terminals=%d reclaims=%d, want 1/1/0", deletes, terminals, reclaims)
			}
			placeholder, found := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
			if !found {
				t.Fatal("failed terminal reclaimed its placeholder")
			}
			if placeholder.Annotations[WriteFailureAnnotation] != testCase.code ||
				placeholder.Annotations[WriteSuccessAnnotation] != "" {
				t.Fatalf("placeholder annotations = %v, want only write-failure=%s",
					placeholder.Annotations, testCase.code)
			}
			if _, targetPresent := h.cluster.snapshotEntry("apps-a", entry.Name); !targetPresent {
				t.Fatal("failed terminal removed the target")
			}
			row, err := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1")
			if err != nil || row.TerminalState != StateFailed || row.TerminalCode != testCase.code {
				t.Fatalf("terminal row = %+v (%v), want failed/%s", row, err, testCase.code)
			}

			get := h.get(RequestPrefix+"R1", h.owner.Cookie, nil)
			failuresEnvelope(t, get, StateFailed, testCase.code)
			retry := h.submit(h.owner, handle, "R1")
			failuresEnvelope(t, retry, StateFailed, testCase.code)

			// Confirmed failure is immutable and never executes again.
			h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
			_, deletes, terminals, reclaims = h.cluster.counts()
			if deletes != 1 || terminals != 1 || reclaims != 0 {
				t.Fatalf("retry on failed terminal deletes=%d terminals=%d reclaims=%d", deletes, terminals, reclaims)
			}
			h.clock.Advance(6 * time.Minute)
			get = h.get(RequestPrefix+"R1", h.owner.Cookie, nil)
			failuresEnvelope(t, get, StateFailed, testCase.code)
			restarted := restartServer(t, h)
			fresh := requestTo(t, restarted.URL, http.MethodGet, RequestPrefix+"R1", "", h.owner.Cookie, "")
			failuresEnvelope(t, fresh, StateFailed, testCase.code)
		})
	}
}

func TestRemoval__PreDispatchChecksAndApplicationBinding(t *testing.T) {
	// A target version change before dispatch records a confirmed failure
	// without deleting the changed object.
	t.Run("target changed pre-dispatch", func(t *testing.T) {
		h := newHarness(t)
		entry, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
		accepted := h.accept(handle, "R1")
		current, _ := h.cluster.snapshotEntry("apps-a", entry.Name)
		current.ResourceVersion = "8"
		h.cluster.putEntry(current)

		h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
		_, deletes, terminals, _ := h.cluster.counts()
		if deletes != 0 || terminals != 1 {
			t.Fatalf("pre-dispatch changed target deletes=%d terminals=%d, want 0/1", deletes, terminals)
		}
		placeholder, found := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
		if !found || placeholder.Annotations[WriteFailureAnnotation] != CodeTargetChanged {
			t.Fatalf("failed placeholder = %+v, want %s", placeholder, CodeTargetChanged)
		}
		if updated, _ := h.cluster.snapshotEntry("apps-a", entry.Name); updated.ResourceVersion != "8" {
			t.Fatalf("failed removal rewrote the changed target: %+v", updated)
		}
		failuresEnvelope(t, h.get(RequestPrefix+"R1", h.owner.Cookie, nil), StateFailed, CodeTargetChanged)
	})

	// Denied current authorization records the forbidden failure without a
	// delete. An unavailable source blocks without recording a terminal.
	t.Run("authorization", func(t *testing.T) {
		h := newHarness(t)
		_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
		h.accept(handle, "R1")
		h.cluster.mu.Lock()
		h.cluster.entryWrite = false
		h.cluster.mu.Unlock()
		h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
		if _, deletes, _, _ := h.cluster.counts(); deletes != 0 {
			t.Fatalf("denied authorization deleted %d times", deletes)
		}
		failuresEnvelope(t, h.get(RequestPrefix+"R1", h.owner.Cookie, nil), StateFailed, CodeForbidden)

		h.cluster.mu.Lock()
		h.cluster.entryWrite = true
		h.cluster.mu.Unlock()

		other := newHarness(t)
		_, otherHandle := other.preparedEntry("apps-b", "legacy-b", "uid-b")
		other.accept(otherHandle, "R2")
		other.cluster.setEvidenceError(errors.New("evidence source down"))
		other.service.ExecuteAccepted(context.Background(), other.owner.Session.TokenHash(), "R2")
		if row, err := other.storeL.AcceptedForRequest(context.Background(),
			other.owner.Session.TokenHash(), "R2"); err != nil || row.TerminalState != "" {
			t.Fatalf("unavailable authorization terminal = %+v (%v), want still accepted", row, err)
		}
		if get := other.get(RequestPrefix+"R2", other.owner.Cookie, nil); get.status != http.StatusOK || get.body["state"] != StateAccepted {
			t.Fatalf("unavailable authorization GET = %d %v, want accepted", get.status, get.body)
		}
		other.cluster.setEvidenceError(nil)
		other.service.ExecuteAccepted(context.Background(), other.owner.Session.TokenHash(), "R2")
		if get := other.get(RequestPrefix+"R2", other.owner.Cookie, nil); get.status != http.StatusOK || get.body["state"] != StateSucceeded {
			t.Fatalf("recovered authorization GET = %d %v, want succeeded", get.status, get.body)
		}
	})

	// A changed authoritative application version blocks the bound action
	// with 409 rather than binding to the new version.
	t.Run("application binding", func(t *testing.T) {
		h := newHarness(t)
		app := h.addApp("apps-a", "files", "app-1", "3", true)
		entry := h.entry("apps-a", "legacy-app", "uid-app", "owner", CleanupStateLegacyUnverifiable, appRef(app))
		h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")
		body, _ := json.Marshal(map[string]any{
			"application": map[string]string{"uid": app.UID, "resourceVersion": app.ResourceVersion},
		})
		token := h.selectTokens(h.owner, string(body))[0]
		handle := h.exchange(h.owner, token)
		app.ResourceVersion = "4"
		h.cluster.putApp(app)
		response := h.submit(h.owner, handle, "R-app")
		assertErrorEnvelope(t, response, http.StatusConflict, CodeTargetChanged, StageSubmit, false, true, SideEffectsNone)
		app.ResourceVersion = "3"
		h.cluster.putApp(app)
		if retry := h.submit(h.owner, handle, "R-app"); retry.status != http.StatusAccepted {
			t.Fatalf("restored application submit = %d %s", retry.status, retry.raw)
		}
	})
}

func TestRemoval__UnknownOutcomeRecoveryAndSuccessReadback(t *testing.T) {
	h := newHarness(t)
	entry, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	accepted := h.accept(handle, "R1")

	// A lost delete answer leaves the request accepted with no terminal
	// annotation and no second delete.
	h.cluster.setDeleteOutcome(DeleteUnknown)
	h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
	_, deletes, _, _ := h.cluster.counts()
	if deletes != 1 {
		t.Fatalf("deletes = %d, want 1", deletes)
	}
	placeholder, found := h.cluster.snapshotEntry("apps-a", accepted.PlaceholderName)
	if !found || placeholder.Annotations[WriteSuccessAnnotation] != "" ||
		placeholder.Annotations[WriteFailureAnnotation] != "" {
		t.Fatalf("ambiguous delete wrote a terminal annotation: %+v", placeholder)
	}
	if get := h.get(RequestPrefix+"R1", h.owner.Cookie, nil); get.status != http.StatusOK || get.body["state"] != StateAccepted {
		t.Fatalf("ambiguous delete GET = %d %v, want accepted", get.status, get.body)
	}
	if retry := h.submit(h.owner, handle, "R1"); retry.status != http.StatusAccepted || retry.body["state"] != StateAccepted {
		t.Fatalf("ambiguous delete POST = %d %v, want 202 accepted", retry.status, retry.body)
	}

	// A restart without recovery evidence does not re-send the delete.
	restarted := restartServer(t, h)
	fresh := requestTo(t, restarted.URL, http.MethodGet, RequestPrefix+"R1", "", h.owner.Cookie, "")
	if fresh.status != http.StatusOK || fresh.body["state"] != StateAccepted {
		t.Fatalf("restarted ambiguous GET = %d %v, want accepted", fresh.status, fresh.body)
	}
	h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
	if _, deletes, _, _ = h.cluster.counts(); deletes != 1 {
		t.Fatalf("ambiguous request sent a second delete: %d", deletes)
	}

	// Even with the target absent, success is only projected after recovery
	// evidence confirms same-dispatch deletion.
	h.cluster.removeEntry("apps-a", entry.Name)
	h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
	if get := h.get(RequestPrefix+"R1", h.owner.Cookie, nil); get.body["state"] != StateAccepted {
		t.Fatalf("absent target without recovery evidence reported %v, want accepted", get.body["state"])
	}
	h.cluster.setRecover(DeleteSucceeded, true)
	h.service.ExecuteAccepted(context.Background(), h.owner.Session.TokenHash(), "R1")
	if get := h.get(RequestPrefix+"R1", h.owner.Cookie, nil); get.status != http.StatusOK || get.body["state"] != StateSucceeded {
		t.Fatalf("recovered success GET = %d %v, want succeeded", get.status, get.body)
	}
	if _, deletes, _, _ = h.cluster.counts(); deletes != 1 {
		t.Fatalf("recovery sent another delete: %d", deletes)
	}
	row, _ := h.storeL.AcceptedForRequest(context.Background(), h.owner.Session.TokenHash(), "R1")
	if row.TerminalState != StateSucceeded || row.SuccessReclaimedAt == nil {
		t.Fatalf("recovered row = %+v, want succeeded and reclaimed", row)
	}

	// Storage answered success while the original UID remained readable:
	// the result must stay accepted until the authoritative readback shows
	// the original UID gone.
	other := newHarness(t)
	otherEntry, otherHandle := other.preparedEntry("apps-a", "legacy-b", "uid-b")
	otherAccept := other.accept(otherHandle, "R9")
	other.cluster.setDeleteOutcome(DeleteSucceeded)
	other.service.ExecuteAccepted(context.Background(), other.owner.Session.TokenHash(), "R9")
	if get := other.get(RequestPrefix+"R9", other.owner.Cookie, nil); get.body["state"] != StateAccepted {
		t.Fatalf("target still readable reported %v, want accepted", get.body["state"])
	}
	if _, found := other.cluster.snapshotEntry("apps-a", otherAccept.PlaceholderName); !found {
		t.Fatal("success annotated or reclaimed before target readback")
	}
	other.cluster.removeEntry("apps-a", otherEntry.Name)
	other.cluster.setRecover(DeleteSucceeded, true)
	other.service.ExecuteAccepted(context.Background(), other.owner.Session.TokenHash(), "R9")
	if get := other.get(RequestPrefix+"R9", other.owner.Cookie, nil); get.body["state"] != StateSucceeded {
		t.Fatalf("after target readback reported %v, want succeeded", get.body["state"])
	}
	if _, found := other.cluster.snapshotEntry("apps-a", otherEntry.Name); found {
		t.Fatal("test fixture target unexpectedly present")
	}
}

func TestRemoval__OwnershipEvidenceAndSameNameRecreation(t *testing.T) {
	t.Run("conflicting or incomplete evidence forbids without consuming", func(t *testing.T) {
		h := newHarness(t)
		entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
		h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")
		token := h.selectTokens(h.owner, `{}`)[0]
		valid := OwnershipEvidence{
			Actor: "owner", ActorAccountID: h.owner.Session.AccountID, ObjectUID: entry.UID,
			Group: DesktopEntryGroup, Resource: DesktopEntryResource,
			Namespace: entry.Namespace, Name: entry.Name,
			Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
		}
		mutations := map[string][]OwnershipEvidence{
			"only username": {{
				Actor: "owner", ObjectUID: entry.UID, Group: DesktopEntryGroup,
				Resource: DesktopEntryResource, Namespace: entry.Namespace, Name: entry.Name,
				Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
			}},
			"uid mismatch": {{
				Actor: "owner", ActorAccountID: h.owner.Session.AccountID, ObjectUID: "other-uid",
				Group: DesktopEntryGroup, Resource: DesktopEntryResource,
				Namespace: entry.Namespace, Name: entry.Name,
				Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
			}},
			"conflicting evidence": {
				valid,
				{
					Actor: "owner", ActorAccountID: "another-account", ObjectUID: entry.UID,
					Group: DesktopEntryGroup, Resource: DesktopEntryResource,
					Namespace: entry.Namespace, Name: entry.Name,
					Verb: DesktopEntryOwnerRecorded, Result: AcceptedResult,
				},
			},
		}
		for name, evidence := range mutations {
			t.Run(name, func(t *testing.T) {
				h.cluster.replaceEvidence(entry.UID, evidence...)
				response := h.post(ExchangePath, `{"selectionToken":"`+token+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
				assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageExchange, false, true, SideEffectsNone)
			})
		}
		// None of the readable rejections consumed the token.
		h.cluster.replaceEvidence(entry.UID, valid)
		handle := h.exchange(h.owner, token)

		// The same re-evaluation runs before first submission.
		h.cluster.replaceEvidence(entry.UID, mutations["conflicting evidence"]...)
		response := h.submit(h.owner, handle, "R1")
		assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)
		if creates, _, _, _ := h.cluster.counts(); creates != 0 {
			t.Fatalf("forbidden evidence created %d placeholders", creates)
		}
		h.cluster.replaceEvidence(entry.UID, valid)
		if accepted := h.submit(h.owner, handle, "R1"); accepted.status != http.StatusAccepted {
			t.Fatalf("submit after restoring evidence = %d %s", accepted.status, accepted.raw)
		}
	})

	t.Run("same username recreated account does not inherit", func(t *testing.T) {
		h := newHarness(t)
		old := h.createAccount("carol", write.RoleOwner)
		oldEntry := h.entry("apps-a", "legacy-carol", "uid-carol", "carol", CleanupStateLegacyUnverifiable, nil)
		h.addEphemeralEntry(oldEntry, old.Session.AccountID, "carol")
		oldToken := h.selectTokens(old, `{}`)[0]
		oldHandle := h.exchange(old, oldToken)

		// Delete and recreate the same username: a new immutable account ID.
		if err := h.store.DeleteUser(context.Background(), "carol"); err != nil {
			t.Fatalf("delete carol: %v", err)
		}
		// The old session is unauthenticated after account deletion.
		response := h.post(ExchangePath, `{"selectionToken":"`+oldToken+`"}`, old.Cookie, h.origin.OriginHeader(), nil)
		assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)
		response = h.submit(old, oldHandle, "R-old")
		assertErrorEnvelope(t, response, http.StatusUnauthorized, CodeUnauthenticated, StageAuthenticate, false, true, SideEffectsNone)

		current := h.createAccount("carol", write.RoleOwner)
		if current.Session.AccountID == old.Session.AccountID || current.Session.AccountID == "" {
			t.Fatalf("recreated account reused identity: old=%q new=%q",
				old.Session.AccountID, current.Session.AccountID)
		}
		// Same username and role, but the old entry's evidence names the old
		// account ID, so selection omits it.
		if tokens := h.selectTokens(current, `{}`); len(tokens) != 0 {
			t.Fatalf("recreated same-name account saw %d old tokens, want 0", len(tokens))
		}
		// Old credentials and result IDs fail for the new session.
		response = h.post(ExchangePath, `{"selectionToken":"`+oldToken+`"}`, current.Cookie, h.origin.OriginHeader(), nil)
		assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageExchange, false, true, SideEffectsNone)
		response = h.submit(current, oldHandle, "R-old")
		assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageSubmit, false, true, SideEffectsNone)
		response = h.get(RequestPrefix+"R-old", current.Cookie, nil)
		assertErrorEnvelope(t, response, http.StatusForbidden, CodeForbidden, StageResult, false, true, SideEffectsNone)
		if creates, deletes, _, _ := h.cluster.counts(); creates != 0 || deletes != 0 {
			t.Fatalf("recreated account rejected actions creates=%d deletes=%d, want 0/0", creates, deletes)
		}

		// A new entry whose ownership evidence names the new account ID works.
		newEntry := h.entry("apps-a", "legacy-carol-new", "uid-carol-new", "carol", CleanupStateLegacyUnverifiable, nil)
		h.addEphemeralEntry(newEntry, current.Session.AccountID, "carol")
		tokens := h.selectTokens(current, `{}`)
		if len(tokens) != 1 {
			t.Fatalf("new account selection = %d, want 1", len(tokens))
		}
		handle := h.exchange(current, tokens[0])
		if accepted := h.submit(current, handle, "R-new"); accepted.status != http.StatusAccepted {
			t.Fatalf("new account submit = %d %s", accepted.status, accepted.raw)
		}
		if creates, deletes, _, _ := h.cluster.counts(); creates != 1 || deletes != 0 {
			t.Fatalf("new account actions creates=%d deletes=%d, want 1/0", creates, deletes)
		}
		// The old entry was never touched or selected.
		if _, found := h.cluster.snapshotEntry("apps-a", oldEntry.Name); !found {
			t.Fatal("same-name recreation modified the old entry")
		}
	})

	t.Run("evidence source unavailable is retryable without consuming", func(t *testing.T) {
		h := newHarness(t)
		entry := h.entry("apps-a", "legacy-a", "uid-a", "owner", CleanupStateLegacyUnverifiable, nil)
		h.addEphemeralEntry(entry, h.owner.Session.AccountID, "owner")
		token := h.selectTokens(h.owner, `{}`)[0]
		h.cluster.setEvidenceError(errors.New("audit store offline"))
		response := h.post(ExchangePath, `{"selectionToken":"`+token+`"}`, h.owner.Cookie, h.origin.OriginHeader(), nil)
		assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeAuthorizationUnknown, StageExchange, true, false, SideEffectsNone)
		h.cluster.setEvidenceError(nil)
		handle := h.exchange(h.owner, token)

		h.cluster.setEvidenceError(errors.New("audit store offline"))
		response = h.submit(h.owner, handle, "R1")
		assertErrorEnvelope(t, response, http.StatusServiceUnavailable, CodeAuthorizationUnknown, StageSubmit, true, false, SideEffectsNone)
		if creates, _, _, _ := h.cluster.counts(); creates != 0 {
			t.Fatalf("unavailable evidence created %d placeholders", creates)
		}
		h.cluster.setEvidenceError(nil)
		if accepted := h.submit(h.owner, handle, "R1"); accepted.status != http.StatusAccepted {
			t.Fatalf("submit after evidence recovery = %d %s", accepted.status, accepted.raw)
		}
	})
}

func restartServer(t *testing.T, h *harness) *httptest.Server {
	t.Helper()
	store := NewStore(h.store.DB(), h.clock.Now)
	service := NewService(Config{
		Store: store, Sessions: h.accounts, Catalog: h.cluster, Gate: h.gate,
		Executor: h.cluster, Origin: h.origin, Now: h.clock.Now,
		Log: slog.New(slog.DiscardHandler),
	})
	server := httptest.NewServer(NewHandler(service))
	t.Cleanup(server.Close)
	return server
}

func requestTo(t *testing.T, baseURL, method, path, body, cookie, origin string) apiResponse {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = bytes.NewBufferString(body)
	}
	request, err := http.NewRequest(method, baseURL+path, reader)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
	}
	if cookie != "" {
		request.Header.Set("Cookie", "__Host-kos_console_session="+cookie)
	}
	if origin != "" {
		request.Header.Set("Origin", origin)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	answer := apiResponse{status: response.StatusCode, header: response.Header, raw: raw}
	if len(bytes.TrimSpace(raw)) > 0 {
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err == nil {
			answer.body = decoded
		}
	}
	return answer
}

func TestRemoval__PendingGateRevokesOnlyStillValidCredentials(t *testing.T) {
	h := newHarness(t)

	// A handle that already expired before the gate went pending keeps its
	// expiry path: after the gate re-passes it reports expired, not revoked
	// (KOSD-C-128, KOSD-TC-231).
	_, expiredHandle := h.preparedEntry("apps-a", "legacy-expired", "uid-expired")
	h.clock.Advance(CredentialTTL + time.Second)

	// A still-valid handle in the same namespace is revoked by the same
	// pending judgement.
	_, validHandle := h.preparedEntry("apps-a", "legacy-valid", "uid-valid")

	h.setGatePending("apps-a")

	expired, err := h.storeL.CredentialByHash(context.Background(), secretHash(expiredHandle))
	if err != nil {
		t.Fatalf("read expired handle: %v", err)
	}
	if expired.RevokedAt != nil {
		t.Fatal("pending gate revoked an already-expired handle")
	}
	valid, err := h.storeL.CredentialByHash(context.Background(), secretHash(validHandle))
	if err != nil {
		t.Fatalf("read valid handle: %v", err)
	}
	if valid.RevokedAt == nil {
		t.Fatal("pending gate did not revoke a still-valid handle")
	}

	h.setGatePassed()

	response := h.submit(h.owner, expiredHandle, "R-expired")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialExpired, StageSubmit, false, true, SideEffectsNone)
	response = h.submit(h.owner, validHandle, "R-revoked")
	assertErrorEnvelope(t, response, http.StatusForbidden, CodeCredentialRevoked, StageSubmit, false, true, SideEffectsNone)
}
