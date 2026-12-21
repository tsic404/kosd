package backup

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// TestRestoreJob__RestoresToNewInstanceMatchingTheBaseline pins BACKUP-TC-69:
// the run is restored into a new application and a new volume, the measured
// four items equal the recorded baseline, and the source application is not
// touched.
func TestRestoreJob__RestoresToNewInstanceMatchingTheBaseline(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := &DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)

	putTyped(t, store, &v1beta1.Application{
		TypeMeta:   metav1TypeMeta("Application"),
		ObjectMeta: metav1ObjectMeta("media", "apps"),
		Spec: v1beta1.ApplicationSpec{
			Owner: "alice", Namespace: "apps", DefinitionRef: "media", Volumes: []string{"data"},
		},
	})
	sourceBefore := mustDecode[v1beta1.Application](t, store, "Application", "apps", "media")

	_, baseline := seedRestoreRun(t, store, plane, dataRoot, "alice", "nightly")
	store.putRestoreJob("apps", "restore-1", "uid-restore-1", "alice", "nightly", "media-restored")

	controller := NewRestoreController(store, plane, worker, Options{})
	for range 8 {
		reconcileRestore(t, controller, worker, "apps", "restore-1")
		if terminal(store.storedRestoreJob(t, "apps", "restore-1").Status.Phase) {
			break
		}
	}

	job := store.storedRestoreJob(t, "apps", "restore-1")
	if job.Status.Phase != v1beta1.RestorePhaseSucceeded {
		t.Fatalf("restore phase = %q (%s), want Succeeded", job.Status.Phase, failureText(job))
	}
	if job.Status.TargetApplication != "media-restored" {
		t.Fatalf("target application = %q", job.Status.TargetApplication)
	}
	if len(job.Status.TargetVolumes) != 1 || job.Status.TargetVolumes[0] != "media-restored-data" {
		t.Fatalf("target volumes = %v, want the remapped new volume", job.Status.TargetVolumes)
	}
	if job.Status.Baseline == nil {
		t.Fatal("the restore recorded no baseline")
	}
	if diffs := Compare(baseline, *job.Status.Baseline); len(diffs) != 0 {
		t.Fatalf("recorded baseline differs: %s", DescribeDiffs(diffs))
	}
	if job.Status.Observed == nil {
		t.Fatal("the restore recorded no measurement")
	}
	if diffs := Compare(baseline, *job.Status.Observed); len(diffs) != 0 {
		t.Fatalf("observed measurement differs from the baseline: %s", DescribeDiffs(diffs))
	}
	if len(job.Status.Diffs) != 0 {
		t.Fatalf("a successful restore reports differences: %v", job.Status.Diffs)
	}

	instance := mustDecode[v1beta1.Application](t, store, "Application", "apps", "media-restored")
	if instance.Spec.Owner != "alice" || len(instance.Spec.Volumes) != 1 || instance.Spec.Volumes[0] != "media-restored-data" {
		t.Fatalf("restored application = %+v, want alice's remapped instance", instance.Spec)
	}
	if instance.Labels[markers.ManagedBy] != write.ManagedByValue {
		t.Fatalf("restored application labels = %v, want the managed-by marker", instance.Labels)
	}
	restoredVolume := mustDecode[v1beta1.Volume](t, store, "Volume", "apps", "media-restored-data")
	if restoredVolume.Spec.Owner != "alice" {
		t.Fatalf("restored volume owner = %q", restoredVolume.Spec.Owner)
	}

	observed, err := Measure([]VolumeDir{{Volume: "data", Path: filepath.Join(dataRoot, "apps", "media-restored-data")}})
	if err != nil {
		t.Fatalf("measure the restored volume: %v", err)
	}
	if diffs := Compare(baseline, observed); len(diffs) != 0 {
		t.Fatalf("restored data differs from the baseline: %s", DescribeDiffs(diffs))
	}
	if observed.Files != baseline.Files || observed.Bytes != baseline.Bytes || observed.Checksum != baseline.Checksum {
		t.Fatalf("restored = %d files/%d bytes/%s, want %d/%d/%s",
			observed.Files, observed.Bytes, observed.Checksum, baseline.Files, baseline.Bytes, baseline.Checksum)
	}

	sourceAfter := mustDecode[v1beta1.Application](t, store, "Application", "apps", "media")
	if !reflect.DeepEqual(sourceBefore.Spec, sourceAfter.Spec) {
		t.Fatalf("the source application changed: before %+v, after %+v", sourceBefore.Spec, sourceAfter.Spec)
	}
}

// TestBackupDrill__VerifiesTheRestoredCopyAgainstTheBaseline pins BACKUP-TC-69's
// drill comparison: the run is copied into the drill destination, measured, and
// a match settles the drill as Succeeded while the backup stays a success.
func TestBackupDrill__VerifiesTheRestoredCopyAgainstTheBaseline(t *testing.T) {
	store, worker, controller, _, _, instant := seedDrillBackup(t, true)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	store.scheduleCronJob(t, "apps", "nightly", instant)
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastBackup != nil {
		t.Fatalf("the run was recorded before its capture finished: %+v", stored.Status.LastBackup)
	}
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastBackup == nil || !stored.Status.LastBackup.Succeeded {
		t.Fatalf("the backup did not succeed: %+v", stored.Status.LastBackup)
	}
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Phase != v1beta1.DrillPhaseRestoring {
		t.Fatalf("the drill did not start: %+v", stored.Status.LastDrill)
	}
	run := stored.Status.LastBackup.Path
	baseline := *stored.Status.LastBackup.Baseline

	for range 4 {
		reconcilePolicy(t, controller, worker, "apps", "nightly")
		if drill := store.storedPolicy(t, "apps", "nightly").Status.LastDrill; drill != nil &&
			(drill.Phase == v1beta1.DrillPhaseSucceeded || drill.Phase == v1beta1.DrillPhaseFailed) {
			break
		}
	}
	stored = store.storedPolicy(t, "apps", "nightly")
	drill := stored.Status.LastDrill
	if drill == nil || drill.Phase != v1beta1.DrillPhaseSucceeded || !drill.Succeeded {
		t.Fatalf("drill = %+v, want a succeeded drill", drill)
	}
	if drill.Run != run || drill.CompletedAt == nil {
		t.Fatalf("drill record = %+v, want the run and a completion time", drill)
	}
	if len(drill.Diffs) != 0 {
		t.Fatalf("a passing drill reports differences: %v", drill.Diffs)
	}
	if !stored.Status.LastBackup.Succeeded {
		t.Fatalf("a passing drill left the backup failed: %+v", stored.Status.LastBackup)
	}
	if condition, found := conditionNamed(stored.Status.Conditions, ConditionDrillMismatch); found {
		t.Fatalf("a passing drill reports %s: %+v", ConditionDrillMismatch, condition)
	}
	if stored.Status.Phase != PhaseScheduled || stored.Status.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("settled status = %s/%s", stored.Status.Phase, stored.Status.Health.State)
	}
	measured, err := Measure([]VolumeDir{{Volume: "data", Path: automaticDrillDestination(run, "data")}})
	if err != nil {
		t.Fatalf("measure the drill copy: %v", err)
	}
	if diffs := Compare(baseline, measured); len(diffs) != 0 {
		t.Fatalf("the drill copy differs from the baseline: %s", DescribeDiffs(diffs))
	}
}

// TestBackupDrill__FailsWhenTheDrillCopyWasTamperedWith pins BACKUP-TC-71:
// writing one extra file into the drill destination fails the drill, names the
// differing items, and the backup it verified is no longer reported as a
// success.
func TestBackupDrill__FailsWhenTheDrillCopyWasTamperedWith(t *testing.T) {
	store, worker, controller, _, _, instant := seedDrillBackup(t, true)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	store.scheduleCronJob(t, "apps", "nightly", instant)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastBackup == nil || !stored.Status.LastBackup.Succeeded {
		t.Fatalf("the backup did not succeed: %+v", stored.Status.LastBackup)
	}
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Phase != v1beta1.DrillPhaseRestoring {
		t.Fatalf("the drill copy did not start: %+v", stored.Status.LastDrill)
	}

	// The drill copied the run into its scratch directory before the last round
	// returned; writing into that copy is what the verification reads.
	run := stored.Status.LastBackup.Path
	seedFile(t, filepath.Join(automaticDrillDestination(run, "data"), "extra.txt"), "tampered")

	for range 4 {
		reconcilePolicy(t, controller, worker, "apps", "nightly")
		if drill := store.storedPolicy(t, "apps", "nightly").Status.LastDrill; drill != nil &&
			(drill.Phase == v1beta1.DrillPhaseSucceeded || drill.Phase == v1beta1.DrillPhaseFailed) {
			break
		}
	}
	stored = store.storedPolicy(t, "apps", "nightly")
	drill := stored.Status.LastDrill
	if drill == nil || drill.Phase != v1beta1.DrillPhaseFailed || drill.Succeeded {
		t.Fatalf("drill = %+v, want a failed drill", drill)
	}
	if !strings.Contains(drill.Reason, "演练") || !strings.Contains(drill.Reason, "不一致") {
		t.Fatalf("drill reason %q does not point at the drill inconsistency", drill.Reason)
	}
	if stored.Status.LastBackup.Succeeded {
		t.Fatal("a failed drill left the backup reported as a success")
	}
	if !strings.Contains(stored.Status.LastBackup.Reason, "演练") {
		t.Fatalf("backup reason %q does not point at the drill", stored.Status.LastBackup.Reason)
	}
	items := make(map[string]bool, len(stored.Status.LastBackup.Diffs))
	for _, diff := range stored.Status.LastBackup.Diffs {
		items[diff.Item] = true
	}
	if !items["files"] || !items["bytes"] {
		t.Fatalf("the differences do not name the file count and the bytes: %+v", stored.Status.LastBackup.Diffs)
	}
	condition, found := conditionNamed(stored.Status.Conditions, ConditionDrillMismatch)
	if !found || condition.Status != "True" {
		t.Fatalf("%s condition = %+v (found %t), want True", ConditionDrillMismatch, condition, found)
	}
	if stored.Status.Phase != PhaseFailed || stored.Status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("settled status = %s/%s, want Failed/Degraded", stored.Status.Phase, stored.Status.Health.State)
	}
}

// metav1TypeMeta and metav1ObjectMeta keep the restore fixture readable.
func metav1TypeMeta(kind string) metav1.TypeMeta {
	return metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: kind}
}

func metav1ObjectMeta(name, namespace string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: namespace}
}

// mustDecode reads and decodes one stored typed object.
func mustDecode[T any](t *testing.T, store *fakeStore, kind, namespace, name string) *T {
	t.Helper()
	stored, err := store.lookup(kind, namespace, name)
	if err != nil {
		t.Fatalf("read %s %s/%s: %v", kind, namespace, name, err)
	}
	decoded := new(T)
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, decoded); err != nil {
		t.Fatalf("decode %s %s/%s: %v", kind, namespace, name, err)
	}
	return decoded
}
