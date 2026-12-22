package drill

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/tsic404/kosd/api/v1beta1"
)

// TestJobName__IsDeterministicAndPolicyScoped pins the deduplication identity:
// the same policy and run address one RestoreJob no matter who submits, while a
// different run or a recreated policy gets its own drill (KOSD-C-83).
func TestJobName__IsDeterministicAndPolicyScoped(t *testing.T) {
	first := JobName("uid-1", "apps", "nightly", "/backup/apps/nightly/20261101T030000Z")
	again := JobName("uid-1", "apps", "nightly", "/backup/apps/nightly/20261101T030000Z")
	if first != again {
		t.Fatalf("same policy and run produced %q and %q", first, again)
	}
	if problems := validation.IsDNS1123Label(first); len(problems) > 0 {
		t.Fatalf("job name %q is not a valid DNS label: %v", first, problems)
	}
	if other := JobName("uid-1", "apps", "nightly", "/backup/apps/nightly/20261102T030000Z"); other == first {
		t.Fatalf("two runs shared the job name %q", first)
	}
	if recreated := JobName("uid-2", "apps", "nightly", "/backup/apps/nightly/20261101T030000Z"); recreated == first {
		t.Fatalf("a recreated policy shared the job name %q", first)
	}
}

// TestLatestSuccessfulRun__SkipsFailedRuns pins the drill target: the newest
// completed success is chosen, a newer failure never qualifies, and a policy
// without a recorded history falls back to its last run (KOSD-C-83).
func TestLatestSuccessfulRun__SkipsFailedRuns(t *testing.T) {
	at := func(hour int) *metav1.Time {
		value := metav1.NewTime(time.Date(2026, 11, 1, hour, 0, 0, 0, time.UTC))
		return &value
	}
	status := v1beta1.BackupPolicyStatus{
		Runs: []v1beta1.BackupRecord{
			{Path: "/runs/older", Succeeded: true, CompletedAt: at(1)},
			{Path: "/runs/newer", Succeeded: true, CompletedAt: at(3)},
			{Path: "/runs/failed", Succeeded: false, CompletedAt: at(4), Reason: "复制失败"},
		},
	}
	latest, ok := LatestSuccessfulRun(status)
	if !ok || latest.Path != "/runs/newer" {
		t.Fatalf("latest successful run = %q (%t), want /runs/newer", latest.Path, ok)
	}

	fallback := v1beta1.BackupPolicyStatus{
		LastBackup: &v1beta1.BackupRecord{Path: "/runs/last", Succeeded: true},
	}
	latest, ok = LatestSuccessfulRun(fallback)
	if !ok || latest.Path != "/runs/last" {
		t.Fatalf("fallback run = %q (%t), want /runs/last", latest.Path, ok)
	}

	onlyFailed := v1beta1.BackupPolicyStatus{
		Runs: []v1beta1.BackupRecord{{Path: "/runs/failed", Succeeded: false}},
	}
	if _, ok := LatestSuccessfulRun(onlyFailed); ok {
		t.Fatal("a failed run was selected as the drill target")
	}

	lastNewer := v1beta1.BackupPolicyStatus{
		Runs:       []v1beta1.BackupRecord{{Path: "/runs/older", Succeeded: true, CompletedAt: at(1)}},
		LastBackup: &v1beta1.BackupRecord{Path: "/runs/last", Succeeded: true, CompletedAt: at(2)},
	}
	latest, ok = LatestSuccessfulRun(lastNewer)
	if !ok || latest.Path != "/runs/last" {
		t.Fatalf("last backup candidate = %q (%t), want /runs/last", latest.Path, ok)
	}

	deduped := v1beta1.BackupPolicyStatus{
		Runs: []v1beta1.BackupRecord{
			{Path: "/runs/older", Succeeded: true, CompletedAt: at(1)},
			{Path: "/runs/current", Succeeded: true, CompletedAt: at(2)},
		},
		LastBackup: &v1beta1.BackupRecord{
			Path: "/runs/current", Succeeded: false, CompletedAt: at(2), Reason: "演练不一致",
		},
	}
	latest, ok = LatestSuccessfulRun(deduped)
	if !ok || latest.Path != "/runs/older" {
		t.Fatalf("deduped candidate = %q (%t), want /runs/older", latest.Path, ok)
	}
}
