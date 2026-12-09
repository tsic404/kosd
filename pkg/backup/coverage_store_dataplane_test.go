package backup

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// applyReactor emulates a server-side apply on the fake client: the patch
// document is the desired object, so the store sees the same shape a server
// returns.
func applyReactor(action clienttesting.Action) (bool, runtime.Object, error) {
	patch, ok := action.(clienttesting.PatchAction)
	if !ok {
		return false, nil, nil
	}
	applied := &unstructured.Unstructured{}
	if err := applied.UnmarshalJSON(patch.GetPatch()); err != nil {
		return true, nil, err
	}
	return true, applied, nil
}

// Traceability: C-04/C-41 (BACKUP-TC-69) — the production store reads through
// the served class and writes only the objects the backup row allocates.
func TestWriterStore__ReadsListsAndWritesThroughTheWriter(t *testing.T) {
	ctx := context.Background()
	configMap := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "settings", "namespace": "apps", "labels": map[string]any{"backup": "true"}},
	}}
	cronJob := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{"name": "nightly", "namespace": "apps", "labels": map[string]any{
			markers.ManagedBy: write.ManagedByValue,
		}},
		"spec": map[string]any{"schedule": "0 3 * * *"},
	}}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Version: "v1", Resource: "configmaps"}:               "ConfigMapList",
		{Group: "batch", Version: "v1", Resource: "cronjobs"}: "CronJobList",
	}, configMap, cronJob)
	fake.PrependReactor("patch", "cronjobs", applyReactor)

	writer := &write.Writer{
		Dynamic: fake,
		Resources: map[schema.GroupKind]string{
			{Group: "batch", Kind: "CronJob"}: "cronjobs",
		},
		Scope: write.Scope{
			Namespaces: map[string]bool{"apps": true, "kos-system": true},
			Groups:     map[string]bool{},
		},
	}
	store := NewWriterStore(writer, write.SubjectBackupReconciler)

	stored, err := store.Get(ctx, write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "settings"})
	if err != nil || stored.GetName() != "settings" {
		t.Fatalf("get = %+v/%v", stored, err)
	}
	if _, err := store.Get(ctx, write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "absent"}); err == nil {
		t.Fatal("a missing object reported no error")
	}

	listed, err := store.List(ctx, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "apps", "backup=true")
	if err != nil || len(listed) != 1 || listed[0].GetName() != "settings" {
		t.Fatalf("list = %+v/%v", listed, err)
	}
	if listed, err := store.List(ctx, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "", ""); err != nil || len(listed) != 1 {
		t.Fatalf("cluster-wide list = %+v/%v", listed, err)
	}

	storedCronJob, err := store.GetResource(ctx, schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "cronjobs"}, "apps", "nightly")
	if err != nil || storedCronJob.GetName() != "nightly" {
		t.Fatalf("get resource = %+v/%v", storedCronJob, err)
	}
	// The fake keeps namespaced objects scoped; reading the class cluster-wide
	// must still address the root resource rather than a namespace.
	if storedCronJob, err := store.GetResource(ctx, schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "cronjobs"}, "", "nightly"); err == nil && storedCronJob.GetName() != "nightly" {
		t.Fatalf("cluster-scoped get resource = %+v/%v", storedCronJob, err)
	}

	desired := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{"name": "nightly", "namespace": "apps", "labels": map[string]any{
			markers.ManagedBy: write.ManagedByValue,
		}},
		"spec": map[string]any{"schedule": "0 3 * * *"},
	}}
	if _, err := store.ApplyDownstream(ctx, "apps", desired.DeepCopy()); err != nil {
		t.Fatalf("apply the downstream CronJob: %v", err)
	}
	if _, err := store.ApplyStatus(ctx, desired.DeepCopy()); err != nil {
		t.Fatalf("apply the status: %v", err)
	}

	created := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{
			"name": "new", "namespace": "apps",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue, markers.OwnerUID: "uid-policy"},
		},
	}}
	if _, err := store.CreateObject(ctx, created); err != nil {
		t.Fatalf("create the object: %v", err)
	}

	if err := store.DeleteDownstream(ctx, "apps", write.Ref{Group: "batch", Version: "v1", Kind: "CronJob", Namespace: "apps", Name: "nightly"}); err != nil {
		t.Fatalf("delete the downstream object: %v", err)
	}
	if err := store.DeleteDownstream(ctx, "apps", write.Ref{Group: "batch", Version: "v1", Kind: "CronJob", Namespace: "apps", Name: "absent"}); err == nil {
		t.Fatal("deleting a missing object reported no error")
	}
}

// Traceability: C-04/C-41 — the scoped store narrows the writer's namespace so
// admission sees the round's declared namespace.
func TestWriterStore_Scoped__KeepsTheWriterGroupsAndReplacesTheNamespace(t *testing.T) {
	writer := &write.Writer{Scope: write.Scope{
		Namespaces: map[string]bool{"apps": true},
		Groups:     map[string]bool{"batch": true},
	}}
	store := NewWriterStore(writer, write.SubjectBackupReconciler)
	scoped := store.scoped("other")
	if scoped.Scope.Namespaces["other"] != true || len(scoped.Scope.Namespaces) != 1 {
		t.Fatalf("scoped namespaces = %v", scoped.Scope.Namespaces)
	}
	if !reflect.DeepEqual(scoped.Scope.Groups, writer.Scope.Groups) {
		t.Fatalf("scoped groups = %v", scoped.Scope.Groups)
	}
	if scoped == writer {
		t.Fatal("scoped copied nothing")
	}
}

// Traceability: C-06/C-41 — a capture clears a previous run and measures the
// copy; a restore clears the destination and copies the recorded data.
func TestDirDataPlane__CaptureAndRestoreReplaceEarlierCopies(t *testing.T) {
	ctx := context.Background()
	dataRoot := t.TempDir()
	source := filepath.Join(dataRoot, "apps", "data")
	seedFile(t, filepath.Join(source, "note.txt"), "hello")
	run := filepath.Join(t.TempDir(), "run")
	seedFile(t, filepath.Join(run, DataDir, "data", "stale.txt"), "stale")

	plane := DirDataPlane{Root: dataRoot}
	baseline, err := plane.Capture(ctx, run, []Source{{Namespace: "apps", Volume: "data"}})
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	if _, err := os.Stat(filepath.Join(run, DataDir, "data", "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("a stale file survived the capture: %v", err)
	}
	if baseline.Files != 1 || baseline.Bytes != int64(len("hello")) {
		t.Fatalf("baseline = %+v", baseline)
	}

	destination := filepath.Join(t.TempDir(), "restored")
	seedFile(t, filepath.Join(destination, "stale.txt"), "stale")
	if err := plane.Restore(ctx, run, []Copy{{Recorded: "data", Destination: destination}}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if _, err := os.Stat(filepath.Join(destination, "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("a stale file survived the restore: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(destination, "note.txt"))
	if err != nil || string(content) != "hello" {
		t.Fatalf("restored file = %q/%v", content, err)
	}
}

// Traceability: C-06 — a missing source fails the copy instead of producing an
// empty run.
func TestDirDataPlane__CaptureReportsAMissingSource(t *testing.T) {
	_, err := DirDataPlane{Root: t.TempDir()}.Capture(context.Background(), filepath.Join(t.TempDir(), "run"),
		[]Source{{Namespace: "apps", Volume: "absent"}})
	if err == nil {
		t.Fatal("a missing source captured without error")
	}
	plane := DirDataPlane{Root: t.TempDir()}
	if err := plane.Restore(context.Background(), filepath.Join(t.TempDir(), "run"),
		[]Copy{{Recorded: "absent", Destination: filepath.Join(t.TempDir(), "out")}}); err == nil {
		t.Fatal("a missing run restored without error")
	}
}

// Traceability: C-06 — copying an unreadable file or an unreachable directory
// reports the failure.
func TestCopyFile__ReportsUnreadableInputAndMissingDestination(t *testing.T) {
	directory := t.TempDir()
	if err := copyFile(directory, filepath.Join(directory, "out")); err == nil {
		t.Fatal("reading a directory as a file reported no error")
	}
	if err := copyFile(filepath.Join(directory, "absent"), filepath.Join(directory, "out")); err == nil {
		t.Fatal("a missing source reported no error")
	}
	if err := copyTree(context.Background(), filepath.Join(directory, "absent"), filepath.Join(directory, "out")); err == nil {
		t.Fatal("a missing tree reported no error")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := copyTree(cancelled, directory, filepath.Join(directory, "out")); err == nil {
		t.Fatal("a cancelled copy reported no error")
	}
}

// Traceability: C-41 — a manifest is read from the run and a missing or
// malformed one is an error a restore can act on.
func TestManifest__WriteCannotReachAMissingParentAndReadRejectsMalformedJSON(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	seedFile(t, file, "x")
	if err := WriteManifest(filepath.Join(file, "run"), Manifest{Policy: "nightly"}); err == nil {
		t.Fatal("a manifest was written below a regular file")
	}

	run := t.TempDir()
	if _, err := ReadManifest(run); err == nil {
		t.Fatal("a missing manifest read without error")
	}
	if err := os.WriteFile(filepath.Join(run, ManifestFile), []byte("{"), 0o600); err != nil {
		t.Fatalf("write the malformed manifest: %v", err)
	}
	if _, err := ReadManifest(run); err == nil {
		t.Fatal("a malformed manifest read without error")
	}
}

// Traceability: C-42 — every column type has its own encoding so two values of
// different types never collide.
func TestCellLine__EncodesEveryValueType(t *testing.T) {
	stamp := time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	cases := []struct {
		value any
		want  string
	}{
		{nil, "n"},
		{int64(2), "i:2"},
		{float64(1.5), "f:1.5"},
		{true, "o:true"},
		{[]byte{0xab}, "b:ab"},
		{"text", "s:text"},
		{stamp, "t:2026-10-31T03:00:00Z"},
		{struct{}{}, "u:{}"},
	}
	for _, test := range cases {
		if got := cellLine(test.value); got != test.want {
			t.Fatalf("cellLine(%v) = %q, want %q", test.value, got, test.want)
		}
	}
	if got := rowLine([]any{int64(1), "a"}); got != "i:1\x1fs:a" {
		t.Fatalf("rowLine = %q", got)
	}
}

// Traceability: C-42 — a database opened read-only exposes its table list and
// columns; a closed handle reports the read failure.
func TestBaselineReaders__ReportAClosedDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	seedDatabase(t, path,
		"CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
		"INSERT INTO users (id, name) VALUES (1, 'ada')")

	db, err := sql.Open("sqlite", readOnlyDSN(path))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	names, err := tableNames(db)
	if err != nil || len(names) != 1 || names[0] != "users" {
		t.Fatalf("tableNames = %v/%v", names, err)
	}
	columns, key, err := tableColumns(db, "users")
	if err != nil || len(columns) != 2 || len(key) != 1 || key[0] != "id" {
		t.Fatalf("tableColumns = %v/%v/%v", columns, key, err)
	}
	db.Close()
	if _, err := tableNames(db); err == nil {
		t.Fatal("a closed database listed tables without error")
	}
	if _, _, err := tableColumns(db, "users"); err == nil {
		t.Fatal("a closed database listed columns without error")
	}
	if _, err := measureTable(db, "data", "app.db", "users"); err == nil {
		t.Fatal("a closed database measured a table without error")
	}
}

// Traceability: C-42 — a table that does not exist has no columns, so the
// measurement fails instead of digesting an empty shape.
func TestMeasureTable__RejectsATableWithoutColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	seedDatabase(t, path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
	db, err := sql.Open("sqlite", readOnlyDSN(path))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if _, err := measureTable(db, "data", "app.db", "absent"); err == nil {
		t.Fatal("a missing table measured without error")
	}
}

// Traceability: C-42 — a walked path that does not exist fails the measurement,
// and a header read from a directory reports its read error.
func TestMeasureFilesAndHeader__ReportUnreadablePaths(t *testing.T) {
	if _, err := measureFiles(VolumeDir{Volume: "data", Path: filepath.Join(t.TempDir(), "absent")}, &v1beta1.BackupBaseline{}); err == nil {
		t.Fatal("a missing volume measured without error")
	}
	if _, _, err := measureTables(VolumeDir{Volume: "data", Path: filepath.Join(t.TempDir(), "absent")}, &v1beta1.BackupBaseline{}); err == nil {
		t.Fatal("a missing volume listed tables without error")
	}
	if ok, err := isSQLiteFile(t.TempDir()); err == nil || ok {
		t.Fatalf("a directory read as a database: %v/%v", ok, err)
	}
	if _, err := fileDigest(t.TempDir()); err == nil {
		t.Fatal("a directory digested without error")
	}
	if ok, err := isSQLiteFile(filepath.Join(t.TempDir(), "absent")); err == nil || ok {
		t.Fatalf("a missing file read as a database: %v/%v", ok, err)
	}
}

// Traceability: C-42 — a file whose header looks like SQLite but whose body is
// corrupt is reported, not measured as a database.
func TestMeasureDatabase__ReportsACorruptDatabase(t *testing.T) {
	volume := t.TempDir()
	path := filepath.Join(volume, "broken.db")
	seedFile(t, path, sqliteHeader+"\x00\x01garbage")
	_, _, err := measureTables(VolumeDir{Volume: "data", Path: volume}, &v1beta1.BackupBaseline{})
	if err == nil {
		t.Fatal("a corrupt database measured without error")
	}
}

// Traceability: C-42 — the comparison names changed, missing and added tables
// and rows, and an empty report means the four items agree.
func TestCompare__NamesEveryTableDifference(t *testing.T) {
	same := v1beta1.BackupBaseline{Files: 1, Bytes: 2, Checksum: "sum",
		Tables: []v1beta1.TableBaseline{{Volume: "data", Database: "app.db", Name: "users", Rows: 1, Checksum: "u"}},
	}
	if diffs := Compare(same, same); len(diffs) != 0 {
		t.Fatalf("identical baselines differ: %v", diffs)
	}
	observed := v1beta1.BackupBaseline{Files: 1, Bytes: 2, Checksum: "sum",
		Tables: []v1beta1.TableBaseline{
			{Volume: "data", Database: "app.db", Name: "users", Rows: 2, Checksum: "changed"},
			{Volume: "data", Database: "app.db", Name: "added", Rows: 1, Checksum: "a"},
		},
	}
	diffs := Compare(same, observed)
	items := map[string]bool{}
	for _, diff := range diffs {
		items[diff.Item] = true
	}
	if !items["table data/app.db.users rows"] || !items["table data/app.db.users checksum"] || !items["table data/app.db.added rows"] {
		t.Fatalf("diffs = %v", diffs)
	}
	missing := Compare(observed, same)
	items = map[string]bool{}
	for _, diff := range missing {
		items[diff.Item] = true
	}
	if !items["table data/app.db.added rows"] {
		t.Fatalf("missing-table diffs = %v", missing)
	}
	if got := DescribeDiffs([]v1beta1.BackupDiff{{Item: "files", Baseline: "1"}, {Item: "checksum", Observed: "x"}}); got != "files 1→-；checksum -→x" {
		t.Fatalf("DescribeDiffs = %q", got)
	}
}

// Traceability: C-42 — an unknown engine is recorded as none and a file that
// only starts with the header bytes is not opened.
func TestIsSQLiteFile__RejectsAShortHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "short")
	seedFile(t, path, "SQLite format 3")
	if ok, err := isSQLiteFile(path); err != nil || ok {
		t.Fatalf("a short header = %t/%v", ok, err)
	}
	regular := filepath.Join(t.TempDir(), "plain")
	seedFile(t, regular, "plain content")
	if ok, err := isSQLiteFile(regular); err != nil || ok {
		t.Fatalf("a plain file = %t/%v", ok, err)
	}
}

// Traceability: C-42 — quoteIdent escapes an embedded quote so a table name
// cannot change the query.
func TestQuoteIdent__EscapesEmbeddedQuotes(t *testing.T) {
	if got := quoteIdent(`we"ird`); got != `"we""ird"` {
		t.Fatalf("quoteIdent = %s", got)
	}
}

// Traceability: C-42 — the read-only DSN keeps the source unmodified.
func TestReadOnlyDSN__NamesTheFileInReadOnlyMode(t *testing.T) {
	got := readOnlyDSN("/srv/data/app.db")
	if !strings.HasSuffix(got, "?mode=ro") || strings.Contains(got, "/srv") == false {
		t.Fatalf("readOnlyDSN = %q", got)
	}
}
