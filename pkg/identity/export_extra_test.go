package identity

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestExporterFailure__records_the_reason_and_writes_no_snapshot covers C-61's
// failure surface (KOSD-TC-72): an unusable target fails the attempt, the status
// carries why, and no half-written file is published.
func TestExporterFailure__records_the_reason_and_writes_no_snapshot(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, err := Open(ctx, OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db"), Now: clock.Now})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// A file where the exporter expects its directory makes MkdirAll fail.
	target := filepath.Join(t.TempDir(), "backup")
	if err := os.WriteFile(target, []byte("in the way"), 0o600); err != nil {
		t.Fatalf("seed the blocking file: %v", err)
	}
	exporter := &Exporter{Store: store, Target: target, Now: clock.Now}
	result, err := exporter.Export(ctx)
	if err == nil {
		t.Fatal("an export into a file path reported success")
	}
	if result.Path != "" {
		t.Fatalf("failed export reported path %q", result.Path)
	}
	status := exporter.Status()
	if status.LastSuccessAt != (time.Time{}) {
		t.Fatalf("a failed attempt recorded a success at %s", status.LastSuccessAt)
	}
	if !status.LastAttemptAt.Equal(clock.Now()) {
		t.Fatalf("last attempt = %s, want %s", status.LastAttemptAt, clock.Now())
	}
	if status.Skipped || status.Reason == "" {
		t.Fatalf("failed attempt status = %+v, want an unscheduled failure with a reason", status)
	}
	if !strings.Contains(status.Reason, "create backup target") {
		t.Fatalf("reason = %q, want the directory failure", status.Reason)
	}
}

// TestExporterWithoutStore__refuses_before_reading_the_clock keeps a
// misconfigured exporter from drawing a timestamp or touching the status.
func TestExporterWithoutStore__refuses_before_reading_the_clock(t *testing.T) {
	exporter := &Exporter{Target: t.TempDir()}
	if _, err := exporter.Export(context.Background()); err == nil {
		t.Fatal("an exporter without a store reported success")
	}
	if status := exporter.Status(); !status.LastAttemptAt.IsZero() {
		t.Fatalf("a refused export recorded an attempt: %+v", status)
	}
}

// TestRestoreRefusals__reject_an_incomplete_or_foreign_source covers the
// offline restore's guards (KOSD-TC-72): missing paths, a file that holds no
// applied schema, and an export newer than this build all leave the target
// alone.
func TestRestoreRefusals__reject_an_incomplete_or_foreign_source(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	target := filepath.Join(directory, "kos.db")
	if err := os.WriteFile(target, []byte("current"), 0o600); err != nil {
		t.Fatalf("seed the target: %v", err)
	}
	exported := filepath.Join(directory, "export.db")

	if err := Restore(ctx, "", target); err == nil {
		t.Fatal("a restore without an export path was accepted")
	}
	if err := Restore(ctx, exported, ""); err == nil {
		t.Fatal("a restore without a database path was accepted")
	}

	// A valid SQLite file that never applied a schema is not a backup.
	empty, err := sql.Open("sqlite", writableDSN(exported))
	if err != nil {
		t.Fatalf("create the empty database: %v", err)
	}
	if err := empty.PingContext(ctx); err != nil {
		t.Fatalf("write the empty database: %v", err)
	}
	if err := empty.Close(); err != nil {
		t.Fatalf("close the empty database: %v", err)
	}
	if err := Restore(ctx, exported, target); err == nil {
		t.Fatal("a database holding no applied schema was accepted as an export")
	}

	// An export written by a newer build cannot be read by this one, so the
	// current database stays in place.
	store, err := Open(ctx, OpenOptions{Path: exported, Now: newTestClock().Now})
	if err != nil {
		t.Fatalf("build a current-version database: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close the current-version database: %v", err)
	}
	raw, err := sql.Open("sqlite", writableDSN(exported))
	if err != nil {
		t.Fatalf("open the export for doctoring: %v", err)
	}
	if _, err := raw.ExecContext(ctx,
		`INSERT INTO schema_migrations (version, applied_at) VALUES (999, 0)`); err != nil {
		t.Fatalf("record a newer schema version: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close the doctored export: %v", err)
	}
	if err := Restore(ctx, exported, target); err == nil || !strings.Contains(err.Error(), "newer than this build") {
		t.Fatalf("a newer export = %v, want the schema-version refusal", err)
	}
	current, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read the target: %v", err)
	}
	if string(current) != "current" {
		t.Fatalf("a refused restore replaced the target with %q", current)
	}
}

// TestRunStopsWhenTheContextEnds__with_the_real_timer covers the production
// waiter: with no injected After the loop installs a timer and returns as soon
// as the context ends, without exporting (C-61).
func TestRunStopsWhenTheContextEnds__with_the_real_timer(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db"), Now: newTestClock().Now})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	target := filepath.Join(t.TempDir(), "backup")
	exporter := &Exporter{Store: store, Target: target, Now: newTestClock().Now}

	runContext, cancel := context.WithCancel(ctx)
	cancel()
	exporter.Run(runContext, 12*time.Hour)

	if status := exporter.Status(); !status.LastAttemptAt.IsZero() {
		t.Fatalf("a stopped scheduler exported: %+v", status)
	}
	if entries, err := os.ReadDir(target); err == nil && len(entries) != 0 {
		t.Fatalf("a stopped scheduler wrote %d file(s)", len(entries))
	}
}

// TestExporterFailure__refuses_to_overwrite_a_partial_directory keeps a leftover
// partial export from masking the next attempt (KOSD-TC-72).
func TestExporterFailure__refuses_to_overwrite_a_partial_directory(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, err := Open(ctx, OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db"), Now: clock.Now})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	target := filepath.Join(t.TempDir(), "backup")
	partial := filepath.Join(target, "kos-db-"+clock.Now().UTC().Format("20060102")+".db.tmp")
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatalf("seed the partial export directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(partial, "blocker"), []byte("x"), 0o600); err != nil {
		t.Fatalf("seed the blocker: %v", err)
	}
	exporter := &Exporter{Store: store, Target: target, Now: clock.Now}
	if _, err := exporter.Export(ctx); err == nil {
		t.Fatal("an export over an uncleared partial directory reported success")
	}
	if status := exporter.Status(); status.Reason == "" || !strings.Contains(status.Reason, "clear partial export") {
		t.Fatalf("status = %+v, want the partial-export failure", status)
	}
}

// TestExportOfAStoppedDatabase__records_the_failure covers C-61's failure
// surface when the snapshot cannot be written, including the configured logger
// branch.
func TestExportOfAStoppedDatabase__records_the_failure(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, err := Open(ctx, OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db"), Now: clock.Now})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("stop the database: %v", err)
	}
	exporter := &Exporter{
		Store:  store,
		Target: filepath.Join(t.TempDir(), "backup"),
		Now:    clock.Now,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if _, err := exporter.Export(ctx); err == nil {
		t.Fatal("an export of a stopped database reported success")
	}
	status := exporter.Status()
	if status.LastSuccessAt != (time.Time{}) || status.Reason == "" {
		t.Fatalf("status = %+v, want a recorded failure", status)
	}
}

// TestRunRecordsAFailedExport__and_keeps_waiting covers the scheduler's error
// path: a failed daily export is recorded and the loop waits for the next
// instant instead of exiting (C-61).
func TestRunRecordsAFailedExport__and_keeps_waiting(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, err := Open(ctx, OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db"), Now: clock.Now})
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("stop the database: %v", err)
	}
	exporter := &Exporter{Store: store, Target: filepath.Join(t.TempDir(), "backup"), Now: clock.Now}
	fired := make(chan time.Time, 1)
	fired <- clock.Now()
	close(fired)
	waited := make(chan struct{})
	var calls int
	exporter.After = func(context.Context, time.Duration) <-chan time.Time {
		calls++
		if calls == 1 {
			return fired
		}
		select {
		case waited <- struct{}{}:
		default:
		}
		return make(chan time.Time)
	}
	runContext, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		exporter.Run(runContext, 3*time.Hour)
		close(done)
	}()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("the scheduler did not ask for its next wait after a failed export")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after the context ended")
	}
	status := exporter.Status()
	if status.LastSuccessAt != (time.Time{}) || status.Reason == "" {
		t.Fatalf("status = %+v, want the failed attempt recorded", status)
	}
}

// TestRestoreRefusals__reject_an_unreadable_source_and_an_unusable_target keeps
// an offline restore from touching the live database when either side is
// unusable (KOSD-TC-72).
func TestRestoreRefusals__reject_an_unreadable_source_and_an_unusable_target(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	source := filepath.Join(directory, "export.db")
	store, err := Open(ctx, OpenOptions{Path: source, Now: newTestClock().Now})
	if err != nil {
		t.Fatalf("build a valid export: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close the valid export: %v", err)
	}

	// A directory is not a database this build can open.
	if err := Restore(ctx, directory, filepath.Join(directory, "a.db")); err == nil {
		t.Fatal("a directory was accepted as an export")
	}
	// A schema table with no applied version is not a backup.
	empty := filepath.Join(directory, "empty-version.db")
	raw, err := sql.Open("sqlite", writableDSN(empty))
	if err != nil {
		t.Fatalf("create the empty-schema database: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `CREATE TABLE schema_migrations (
		version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)`); err != nil {
		t.Fatalf("create the empty schema table: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close the empty-schema database: %v", err)
	}
	if err := Restore(ctx, empty, filepath.Join(directory, "b.db")); err == nil {
		t.Fatal("a database with no applied schema was accepted as an export")
	}

	// A database path under a plain file cannot be created.
	blocking := filepath.Join(directory, "blocking")
	if err := os.WriteFile(blocking, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed the blocking file: %v", err)
	}
	if err := Restore(ctx, source, filepath.Join(blocking, "kos.db")); err == nil {
		t.Fatal("a restore into a path under a file reported success")
	}

	// A directory cannot be replaced by the restored file.
	target := filepath.Join(directory, "target")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatalf("seed the target directory: %v", err)
	}
	if err := Restore(ctx, source, target); err == nil {
		t.Fatal("a restore over a directory reported success")
	}
}

// TestRestoreRefusals__keep_a_blocked_target_or_sidecar_from_being_replaced
// covers the offline restore's atomic steps (KOSD-TC-72): a leftover partial
// file, an empty placeholder directory and a stale write-ahead sidecar each
// abort the install instead of leaving a half-restored database.
func TestRestoreRefusals__keep_a_blocked_target_or_sidecar_from_being_replaced(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	source := filepath.Join(directory, "export.db")
	store, err := Open(ctx, OpenOptions{Path: source, Now: newTestClock().Now})
	if err != nil {
		t.Fatalf("build a valid export: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close the valid export: %v", err)
	}

	// A non-empty leftover at the temporary path cannot be cleared.
	blocked := filepath.Join(directory, "blocked.db")
	partial := blocked + ".restore"
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatalf("seed the partial restore directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(partial, "blocker"), []byte("x"), 0o600); err != nil {
		t.Fatalf("seed the partial restore blocker: %v", err)
	}
	if err := Restore(ctx, source, blocked); err == nil {
		t.Fatal("a restore over an uncleared partial file reported success")
	}

	// An empty leftover at the temporary path is cleared, so a crash between
	// the copy and the rename does not block the next attempt.
	occupied := filepath.Join(directory, "occupied.db")
	if err := os.MkdirAll(occupied+".restore", 0o700); err != nil {
		t.Fatalf("seed the placeholder directory: %v", err)
	}
	if err := Restore(ctx, source, occupied); err != nil {
		t.Fatalf("a restore over an empty placeholder = %v, want it cleared", err)
	}
	if info, err := os.Stat(occupied); err != nil || info.Size() == 0 {
		t.Fatalf("the restored database = %v (%v), want a written file", info, err)
	}

	// A stale write-ahead log that cannot be removed aborts before the rename.
	stale := filepath.Join(directory, "stale.db")
	if err := os.MkdirAll(stale+"-wal", 0o700); err != nil {
		t.Fatalf("seed the stale sidecar directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stale+"-wal", "blocker"), []byte("x"), 0o600); err != nil {
		t.Fatalf("seed the sidecar blocker: %v", err)
	}
	if err := Restore(ctx, source, stale); err == nil {
		t.Fatal("a restore over an uncleared sidecar reported success")
	}
}
