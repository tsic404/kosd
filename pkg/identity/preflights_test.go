package identity

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// openPreflightStore opens a private database for the record cases.
func openPreflightStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(context.Background(), OpenOptions{
		Path: filepath.Join(t.TempDir(), "kos.db"),
		Now:  newTestClock().Now,
	})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// TestPreflightRecord__repeated_request_keeps_one_row_and_the_newer_supersedes
// is KOSD-TC-179 / KOSD-AC-79 at the store seam: the same signature returns the
// stored record untouched, a different request supersedes the earlier one in
// the same write, and superseded records stay readable.
func TestPreflightRecord__repeated_request_keeps_one_row_and_the_newer_supersedes(t *testing.T) {
	ctx := context.Background()
	store := openPreflightStore(t)
	observed := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

	first, created, err := store.AppendPreflight(ctx, PreflightCandidate{
		Signature: "target-v1", Payload: []byte(`{"target":"v1"}`), ObservedAt: observed,
	})
	if err != nil {
		t.Fatalf("append the first record: %v", err)
	}
	if !created {
		t.Fatal("the first submission did not create a record")
	}
	if first.ID != "preflight-1" || first.Sequence != 1 {
		t.Fatalf("first record = %s/%d, want preflight-1/1", first.ID, first.Sequence)
	}
	if first.IsSuperseded {
		t.Fatal("a fresh record is marked superseded")
	}
	if !first.ObservedAt.Equal(observed) {
		t.Fatalf("observed at = %s, want %s", first.ObservedAt, observed)
	}

	// The same request again keeps the stored record instead of adding one.
	repeated, created, err := store.AppendPreflight(ctx, PreflightCandidate{
		Signature: "target-v1", Payload: []byte(`{"target":"rewritten"}`), ObservedAt: observed.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("repeat the same request: %v", err)
	}
	if created {
		t.Fatal("a repeated request created a second record")
	}
	if repeated.ID != first.ID || repeated.Sequence != first.Sequence {
		t.Fatalf("repeated record = %s/%d, want the stored %s/%d", repeated.ID, repeated.Sequence, first.ID, first.Sequence)
	}
	if string(repeated.Payload) != `{"target":"v1"}` || !repeated.ObservedAt.Equal(observed) {
		t.Fatalf("repeated record = %+v, want the stored payload and observation", repeated)
	}
	if rows, err := store.Preflights(ctx); err != nil {
		t.Fatalf("read records: %v", err)
	} else if len(rows) != 1 {
		t.Fatalf("records after a repeated request = %d, want 1", len(rows))
	}

	// A different request becomes the newest record and marks the earlier one
	// stale without deleting it.
	second, created, err := store.AppendPreflight(ctx, PreflightCandidate{
		Signature: "target-v2", Payload: []byte(`{"target":"v2"}`), ObservedAt: observed.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("append the later record: %v", err)
	}
	if !created || second.ID != "preflight-2" || second.Sequence != 2 || second.IsSuperseded {
		t.Fatalf("second record = %+v (created %v), want preflight-2/2 current", second, created)
	}
	rows, err := store.Preflights(ctx)
	if err != nil {
		t.Fatalf("read records: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("records after the later request = %d, want 2", len(rows))
	}
	if rows[0].ID != second.ID || rows[0].IsSuperseded {
		t.Fatalf("newest record = %+v, want the later request current", rows[0])
	}
	if rows[1].ID != first.ID || !rows[1].IsSuperseded {
		t.Fatalf("older record = %+v, want the first request superseded", rows[1])
	}
	if string(rows[1].Payload) != `{"target":"v1"}` || !rows[1].ObservedAt.Equal(observed) {
		t.Fatalf("superseding changed the older record: %+v", rows[1])
	}
}

// TestPreflightRecord__refuses_a_request_without_a_signature_or_payload is
// KOSD-TC-179 / KOSD-AC-79's input refusal: a record that cannot identify its
// request stores nothing.
func TestPreflightRecord__refuses_a_request_without_a_signature_or_payload(t *testing.T) {
	ctx := context.Background()
	store := openPreflightStore(t)
	for _, candidate := range []PreflightCandidate{
		{Payload: []byte(`{}`)},
		{Signature: "target-v1"},
		{Signature: "target-v1", Payload: []byte{}},
	} {
		if _, created, err := store.AppendPreflight(ctx, candidate); err == nil || created {
			t.Fatalf("candidate %+v = created %v, err %v, want a refusal", candidate, created, err)
		}
	}
	rows, err := store.Preflights(ctx)
	if err != nil {
		t.Fatalf("read records: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("refused submissions left %d record(s)", len(rows))
	}
}

// TestPreflightRecord__amendment_rewrites_the_named_row_only is KOSD-TC-179 /
// KOSD-AC-79's merge rule: one record absorbs every node's result, and a
// missing identity changes nothing.
func TestPreflightRecord__amendment_rewrites_the_named_row_only(t *testing.T) {
	ctx := context.Background()
	store := openPreflightStore(t)
	observed := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	first, _, err := store.AppendPreflight(ctx, PreflightCandidate{
		Signature: "target-v1", Payload: []byte(`{"nodes":["a"]}`), ObservedAt: observed,
	})
	if err != nil {
		t.Fatalf("append a record: %v", err)
	}

	amended, found, err := store.AmendPreflight(ctx, first.ID, func(payload []byte) ([]byte, error) {
		return append(payload, []byte(`;{"nodes":["b"]}`)...), nil
	})
	if err != nil {
		t.Fatalf("amend the record: %v", err)
	}
	if !found {
		t.Fatalf("amend %s reported the record missing", first.ID)
	}
	want := `{"nodes":["a"]};{"nodes":["b"]}`
	if string(amended.Payload) != want {
		t.Fatalf("amended payload = %q, want %q", amended.Payload, want)
	}
	if amended.Sequence != first.Sequence || amended.Signature != first.Signature || !amended.ObservedAt.Equal(observed) {
		t.Fatalf("amendment changed the record identity: %+v", amended)
	}
	rows, err := store.Preflights(ctx)
	if err != nil {
		t.Fatalf("read records: %v", err)
	}
	if len(rows) != 1 || string(rows[0].Payload) != want {
		t.Fatalf("stored records = %+v, want the amended payload", rows)
	}

	if _, found, err := store.AmendPreflight(ctx, "preflight-99", func(payload []byte) ([]byte, error) {
		return payload, nil
	}); err != nil || found {
		t.Fatalf("amending a missing record = found %v, err %v, want no change", found, err)
	}

	failure := errors.New("the node result cannot be encoded")
	if _, found, err := store.AmendPreflight(ctx, first.ID, func([]byte) ([]byte, error) {
		return nil, failure
	}); !errors.Is(err, failure) || found {
		t.Fatalf("amendment that fails to encode = found %v, err %v, want the encoder error", found, err)
	}
	rows, err = store.Preflights(ctx)
	if err != nil {
		t.Fatalf("read records: %v", err)
	}
	if len(rows) != 1 || string(rows[0].Payload) != want {
		t.Fatalf("a failed amendment changed the stored payload: %+v", rows)
	}
}

// TestPreflightRecord__reports_a_stopped_database_as_failures is KOSD-TC-179 /
// KOSD-AC-79's failure surface: an unreadable store answers with an error rather
// than with no current record.
func TestPreflightRecord__reports_a_stopped_database_as_failures(t *testing.T) {
	ctx := context.Background()
	store := openPreflightStore(t)
	if err := store.Close(); err != nil {
		t.Fatalf("stop the database: %v", err)
	}
	candidate := PreflightCandidate{Signature: "target-v1", Payload: []byte(`{}`)}
	if _, _, err := store.AppendPreflight(ctx, candidate); err == nil {
		t.Fatal("an append into a stopped database reported a record")
	}
	if _, err := store.Preflights(ctx); err == nil {
		t.Fatal("a read of a stopped database reported an empty list")
	}
	if _, _, err := store.AmendPreflight(ctx, "preflight-1", func(payload []byte) ([]byte, error) {
		return payload, nil
	}); err == nil {
		t.Fatal("an amendment of a stopped database reported success")
	}
}
