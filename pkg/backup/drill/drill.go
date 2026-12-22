// Package drill holds the shared identity of on-demand restore drills: the
// label that marks their RestoreJobs, the deterministic job name that makes a
// repeated submission the same drill, and the run selection KOSD-C-83 fixes.
package drill

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/tsic404/kosd/api/v1beta1"
)

// Label marks the RestoreJobs an on-demand drill creates.
const Label = "kos.tsic.top/backup-drill"

// JobName derives the deterministic RestoreJob name for one policy's drill of
// one run. The identity depends only on the policy and the run, never on the
// caller, so a repeated submission addresses the same drill (KOSD-C-83).
func JobName(policyUID, namespace, name, run string) string {
	identity := policyUID
	if identity == "" {
		identity = namespace + "/" + name
	}
	sum := sha256.Sum256([]byte(identity + "\x00" + run))
	return "drill-" + hex.EncodeToString(sum[:12])
}

// LatestSuccessfulRun returns the run a drill targets: the newest completed
// run whose result succeeded. A failed run never qualifies (KOSD-C-83).
func LatestSuccessfulRun(status v1beta1.BackupPolicyStatus) (v1beta1.BackupRecord, bool) {
	runs := make([]v1beta1.BackupRecord, 0, len(status.Runs)+1)
	indexByPath := make(map[string]int, len(status.Runs)+1)
	add := func(record v1beta1.BackupRecord) {
		if record.Path == "" {
			return
		}
		if index, ok := indexByPath[record.Path]; ok {
			runs[index] = record
			return
		}
		indexByPath[record.Path] = len(runs)
		runs = append(runs, record)
	}
	for _, run := range status.Runs {
		add(run)
	}
	if status.LastBackup != nil {
		add(*status.LastBackup)
	}
	var latest *v1beta1.BackupRecord
	for index := range runs {
		run := runs[index]
		if !run.Succeeded || run.Path == "" {
			continue
		}
		if latest == nil {
			candidate := run
			latest = &candidate
			continue
		}
		if newerRun(latest, &run) {
			candidate := run
			latest = &candidate
		}
	}
	if latest == nil {
		return v1beta1.BackupRecord{}, false
	}
	return *latest, true
}

// newerRun reports whether candidate is a later successful run than current.
// CompletedAt orders runs; a run without one only wins when the current one has
// none either, and then the later recorded entry wins.
func newerRun(current, candidate *v1beta1.BackupRecord) bool {
	if candidate.CompletedAt != nil && current.CompletedAt != nil {
		if candidate.CompletedAt.After(current.CompletedAt.Time) {
			return true
		}
		if candidate.CompletedAt.Before(current.CompletedAt) {
			return false
		}
	}
	if candidate.CompletedAt != nil && current.CompletedAt == nil {
		return true
	}
	if candidate.CompletedAt == nil && current.CompletedAt != nil {
		return false
	}
	return strings.Compare(candidate.Path, current.Path) >= 0
}
