package backup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestMeasure__CountsEveryFileRowAndByteAcrossVolumes pins the four baseline
// items of BACKUP-TC-69/BACKUP-AC-34: one entry per table with its row count,
// the number of files, the total bytes and a deterministic checksum over every
// row and file, across more than one volume and a table without a primary key.
func TestMeasure__CountsEveryFileRowAndByteAcrossVolumes(t *testing.T) {
	root := t.TempDir()
	first := filepath.Join(root, "first")
	seedFile(t, filepath.Join(first, "a.txt"), "alpha")
	seedDatabase(t, filepath.Join(first, "app.db"),
		"CREATE TABLE metrics (name TEXT, score REAL, payload BLOB, note TEXT)",
		"INSERT INTO metrics VALUES ('cpu', 1.5, x'00ff', NULL)",
		"INSERT INTO metrics VALUES ('mem', 2.25, x'0102', 'ok')",
	)
	second := filepath.Join(root, "second")
	seedFile(t, filepath.Join(second, "b.bin"), "bravo")
	volumes := []VolumeDir{{Volume: "first", Path: first}, {Volume: "second", Path: second}}

	baseline, err := Measure(volumes)
	if err != nil {
		t.Fatalf("measure the volumes: %v", err)
	}

	if baseline.Files != 3 {
		t.Fatalf("files = %d, want the three regular files", baseline.Files)
	}
	var bytes int64
	for _, path := range []string{
		filepath.Join(first, "a.txt"),
		filepath.Join(first, "app.db"),
		filepath.Join(second, "b.bin"),
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		bytes += info.Size()
	}
	if baseline.Bytes != bytes {
		t.Fatalf("bytes = %d, want the total size %d", baseline.Bytes, bytes)
	}
	if len(baseline.Tables) != 1 {
		t.Fatalf("tables = %+v, want the one table", baseline.Tables)
	}
	table := baseline.Tables[0]
	if table.Volume != "first" || table.Database != "app.db" || table.Name != "metrics" {
		t.Fatalf("table = %+v, want first/app.db.metrics", table)
	}
	if table.Rows != 2 || table.Checksum == "" {
		t.Fatalf("table rows/checksum = %d/%q, want two digested rows", table.Rows, table.Checksum)
	}
	if baseline.Checksum == "" || len(baseline.Checksum) != 64 {
		t.Fatalf("checksum = %q, want a sha256 digest", baseline.Checksum)
	}
	if baseline.Engines != "sqlite" || baseline.Order != BaselineOrder {
		t.Fatalf("engines/order = %q/%q", baseline.Engines, baseline.Order)
	}

	repeated, err := Measure(volumes)
	if err != nil {
		t.Fatalf("measure the volumes again: %v", err)
	}
	if diffs := Compare(baseline, repeated); len(diffs) != 0 {
		t.Fatalf("a repeated measure differs: %s", DescribeDiffs(diffs))
	}

	// One extra file changes the file count, the bytes and the checksum, and
	// the difference names those items.
	seedFile(t, filepath.Join(second, "extra.txt"), "tampered")
	tampered, err := Measure(volumes)
	if err != nil {
		t.Fatalf("measure the tampered volumes: %v", err)
	}
	diffs := Compare(baseline, tampered)
	items := make(map[string]bool, len(diffs))
	for _, diff := range diffs {
		items[diff.Item] = true
	}
	for _, want := range []string{"files", "bytes", "checksum"} {
		if !items[want] {
			t.Fatalf("differences %+v do not name %q", diffs, want)
		}
	}
	for _, diff := range diffs {
		if strings.HasPrefix(diff.Item, "table ") {
			t.Fatalf("an unchanged table was reported as different: %+v", diff)
		}
	}
	if reason := DescribeDiffs(diffs); !strings.Contains(reason, "files") || !strings.Contains(reason, "→") {
		t.Fatalf("reason %q does not render the changed items", reason)
	}
}
