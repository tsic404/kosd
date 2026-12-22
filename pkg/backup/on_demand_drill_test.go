package backup

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/backup/drill"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// TestRestore__SelectsNewestSuccessfulRunAndRejectsFailedRun pins the restore
// point rules: without a named run the newest successful run is restored even
// when a newer run failed, an older success stays selectable, and a failed or
// unknown run is refused with a readable reason and creates no instance
// (C-41, BACKUP-C-4).
func TestRestore__SelectsNewestSuccessfulRunAndRejectsFailedRun(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := &countingPlane{DataPlane: DirDataPlane{Root: dataRoot}}
	worker := &trackingWorker{LocalWorker: NewLocalWorker(plane)}
	target := filepath.Join(t.TempDir(), "backups")
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true, false})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, false)
	seedSourceObjects(t, store)

	controller := NewRestoreController(store, plane, worker, Options{})
	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-default", Namespace: "apps", UID: "uid-default"},
		Spec: v1beta1.RestoreJobSpec{
			Owner: "alice", Policy: "nightly", TargetApplication: "media-restored",
		},
	})
	driveRestore(t, store, controller, worker, "apps", "restore-default")

	job := store.storedRestoreJob(t, "apps", "restore-default")
	if job.Status.Phase != v1beta1.RestorePhaseSucceeded {
		t.Fatalf("default restore phase = %q (%s), want Succeeded", job.Status.Phase, failureText(job))
	}
	if job.Status.BackupPath != runs[1].Path {
		t.Fatalf("default restore read %q, want the newest successful run %q", job.Status.BackupPath, runs[1].Path)
	}
	if job.Status.Reason != "" {
		t.Fatalf("a successful restore kept a reason: %q", job.Status.Reason)
	}
	if job.Status.Observed == nil || len(Compare(*runs[1].Baseline, *job.Status.Observed)) != 0 {
		t.Fatalf("observed = %+v, want the newest successful run's baseline %+v", job.Status.Observed, runs[1].Baseline)
	}
	if job.Status.Created == nil || job.Status.Created.Application != "media-restored" ||
		len(job.Status.Created.Volumes) != 1 || job.Status.Created.Volumes[0] != "media-restored-data" {
		t.Fatalf("created = %+v, want the new application and volume", job.Status.Created)
	}
	if job.Status.Source == nil || job.Status.Source.Application != "media" ||
		len(job.Status.Source.Volumes) != 1 || job.Status.Source.Volumes[0] != "data" ||
		job.Status.Source.PVC != "data" || !job.Status.Source.Retained {
		t.Fatalf("source = %+v, want the retained source application, volume and claim", job.Status.Source)
	}
	restored, err := os.ReadFile(filepath.Join(dataRoot, "apps", "media-restored-data", "note.txt"))
	if err != nil || string(restored) != "run-1" {
		t.Fatalf("restored data = %q (%v), want the newest successful run's content", restored, err)
	}

	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-older", Namespace: "apps", UID: "uid-older"},
		Spec: v1beta1.RestoreJobSpec{
			Owner: "alice", Policy: "nightly", Run: runs[0].Path, TargetApplication: "media-old",
		},
	})
	driveRestore(t, store, controller, worker, "apps", "restore-older")
	older := store.storedRestoreJob(t, "apps", "restore-older")
	if older.Status.Phase != v1beta1.RestorePhaseSucceeded || older.Status.BackupPath != runs[0].Path {
		t.Fatalf("explicit older run restore = %q (%s), want Succeeded on %q",
			older.Status.Phase, failureText(older), runs[0].Path)
	}
	olderData, err := os.ReadFile(filepath.Join(dataRoot, "apps", "media-old-data", "note.txt"))
	if err != nil || string(olderData) != "run-0" {
		t.Fatalf("older run restored data = %q (%v), want the selected run's content", olderData, err)
	}

	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-failed", Namespace: "apps", UID: "uid-failed"},
		Spec: v1beta1.RestoreJobSpec{
			Owner: "alice", Policy: "nightly", Run: runs[2].Path, TargetApplication: "media-failed",
		},
	})
	tasksBefore := len(worker.submittedTasks())
	_, copiesBefore := plane.counts()
	keysBefore := store.keys()
	treeBefore := treeSnapshot(t, dataRoot)
	reconcileRestore(t, controller, worker, "apps", "restore-failed")
	failed := store.storedRestoreJob(t, "apps", "restore-failed")
	if failed.Status.Phase != v1beta1.RestorePhaseFailed || !strings.Contains(failed.Status.Reason, "不是成功的运行") {
		t.Fatalf("failed run restore = %q (%q), want a preflight refusal", failed.Status.Phase, failed.Status.Reason)
	}
	assertNoRestoreSideEffects(t, store, worker, plane, dataRoot, "apps", "media-failed", tasksBefore, copiesBefore, keysBefore, treeBefore)
	if failed.Status.Created != nil {
		t.Fatalf("a refused restore recorded a created instance: %+v", failed.Status.Created)
	}

	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-missing", Namespace: "apps", UID: "uid-missing"},
		Spec: v1beta1.RestoreJobSpec{
			Owner: "alice", Policy: "nightly", Run: filepath.Join(target, "apps", "nightly", "missing"), TargetApplication: "media-missing",
		},
	})
	tasksBefore = len(worker.submittedTasks())
	_, copiesBefore = plane.counts()
	keysBefore = store.keys()
	treeBefore = treeSnapshot(t, dataRoot)
	reconcileRestore(t, controller, worker, "apps", "restore-missing")
	missing := store.storedRestoreJob(t, "apps", "restore-missing")
	if missing.Status.Phase != v1beta1.RestorePhaseFailed || !strings.Contains(missing.Status.Reason, "没有运行") {
		t.Fatalf("unknown run restore = %q (%q), want a preflight refusal", missing.Status.Phase, missing.Status.Reason)
	}
	assertNoRestoreSideEffects(t, store, worker, plane, dataRoot, "apps", "media-missing", tasksBefore, copiesBefore, keysBefore, treeBefore)
	if missing.Status.Created != nil {
		t.Fatalf("an unknown run restore recorded a created instance: %+v", missing.Status.Created)
	}
}

// TestRestore__ReportsSourceRetentionOnlyForObservedObjects pins KOSD-C-39 and
// BACKUP-TC-69: restoring from a deleted or unreadable source still creates a
// new instance, while status.source reports a claim and retention only for
// objects it observed in the cluster.
func TestRestore__ReportsSourceRetentionOnlyForObservedObjects(t *testing.T) {
	cases := []struct {
		name         string
		seed         func(*testing.T, *fakeStore)
		wrap         func(*fakeStore) Store
		wantPVC      string
		wantRetained bool
	}{
		{
			name: "observed binding",
			seed: func(t *testing.T, store *fakeStore) {
				seedSourceObjectsWithClaim(t, store, "data-claim")
			},
			wrap:         func(store *fakeStore) Store { return store },
			wantPVC:      "data-claim",
			wantRetained: true,
		},
		{
			name:         "deleted source",
			seed:         func(*testing.T, *fakeStore) {},
			wrap:         func(store *fakeStore) Store { return store },
			wantPVC:      "",
			wantRetained: false,
		},
		{
			name: "missing bound claim",
			seed: func(t *testing.T, store *fakeStore) {
				store.putApplication("apps", "media", "alice", []string{"data"})
				putTyped(t, store, &v1beta1.Volume{
					TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
					ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{"backup": "true", markers.ManagedBy: write.ManagedByValue}},
					Spec:       v1beta1.VolumeSpec{Owner: "alice", Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi"},
					Status:     v1beta1.VolumeStatus{BoundClaim: "missing-claim"},
				})
			},
			wrap:         func(store *fakeStore) Store { return store },
			wantPVC:      "",
			wantRetained: false,
		},
		{
			name: "unreadable source",
			seed: func(t *testing.T, store *fakeStore) {
				seedSourceObjects(t, store)
			},
			wrap: func(store *fakeStore) Store {
				return &unreadableSourceStore{fakeStore: store}
			},
			wantPVC:      "",
			wantRetained: false,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			base := newFakeStore()
			dataRoot := t.TempDir()
			plane := DirDataPlane{Root: dataRoot}
			worker := NewLocalWorker(plane)
			target := filepath.Join(t.TempDir(), "backups")
			runs := seedBackupRuns(t, base, plane, dataRoot, "apps", "nightly", target, []bool{true})
			putPolicyWithRuns(t, base, "apps", "nightly", "uid-nightly", "alice", target, runs, false)
			test.seed(t, base)
			putRestoreJobRecord(t, base, &v1beta1.RestoreJob{
				TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
				ObjectMeta: metav1.ObjectMeta{Name: "restore-source", Namespace: "apps", UID: "uid-restore-source"},
				Spec: v1beta1.RestoreJobSpec{
					Owner: "alice", Policy: "nightly", TargetApplication: "media-restored",
				},
			})
			controller := NewRestoreController(test.wrap(base), plane, worker, Options{})
			driveRestore(t, base, controller, worker, "apps", "restore-source")
			restored := base.storedRestoreJob(t, "apps", "restore-source")
			if restored.Status.Phase != v1beta1.RestorePhaseSucceeded {
				t.Fatalf("restore phase = %q (%s), want Succeeded", restored.Status.Phase, failureText(restored))
			}
			source := restored.Status.Source
			if source == nil {
				t.Fatal("a completed restore recorded no source")
			}
			if source.Application != "media" || len(source.Volumes) != 1 || source.Volumes[0] != "data" {
				t.Fatalf("source = %+v, want the manifest's application and volume names", source)
			}
			if source.PVC != test.wantPVC || source.Retained != test.wantRetained {
				t.Fatalf("source PVC/retained = %q/%t, want %q/%t", source.PVC, source.Retained, test.wantPVC, test.wantRetained)
			}
			if restored.Status.Created == nil || restored.Status.Created.Application != "media-restored" {
				t.Fatalf("created = %+v, want the new instance", restored.Status.Created)
			}
			if data, err := os.ReadFile(filepath.Join(dataRoot, "apps", "media-restored-data", "note.txt")); err != nil || string(data) != "run-0" {
				t.Fatalf("restored data = %q (%v), want run-0", data, err)
			}
		})
	}
}

// TestPolicy__KeepsFailedRunInHistoryAndBoundsRunsByRetention pins run history:
// a failed run stays in the list next to the earlier success, the policy
// reports the failure, and retention bounds available backups without letting
// a failure hide a restore point (C-41, BACKUP-C-4).
func TestPolicy__KeepsFailedRunInHistoryAndBoundsRunsByRetention(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	sourceDir := filepath.Join(dataRoot, "apps", "data")
	seedFile(t, filepath.Join(sourceDir, "note.txt"), "first")
	policy := &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: "uid-nightly"},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyCrash,
			Target:      v1beta1.BackupTarget{Path: target},
			Retention:   v1beta1.BackupRetention{Keep: 2},
		},
	}
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(policy)
	if err != nil {
		t.Fatalf("encode policy: %v", err)
	}
	store.put(&unstructured.Unstructured{Object: document})
	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	scheduled := time.Date(2026, 11, 1, 3, 0, 0, 0, time.UTC)
	store.scheduleCronJob(t, "apps", "nightly", scheduled)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	if len(stored.Status.Runs) != 1 || !stored.Status.Runs[0].Succeeded || stored.Status.LastBackup == nil || !stored.Status.LastBackup.Succeeded {
		t.Fatalf("first run history = %+v", stored.Status.Runs)
	}

	if err := os.RemoveAll(sourceDir); err != nil {
		t.Fatalf("remove source data: %v", err)
	}
	store.scheduleCronJob(t, "apps", "nightly", scheduled.Add(time.Minute))
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if len(stored.Status.Runs) != 2 {
		t.Fatalf("run history after a failure = %+v, want both runs", stored.Status.Runs)
	}
	if !stored.Status.Runs[0].Succeeded || stored.Status.Runs[1].Succeeded {
		t.Fatalf("run history = %+v, want an earlier success and the newer failure", stored.Status.Runs)
	}
	if stored.Status.LastBackup == nil || stored.Status.LastBackup.Succeeded || stored.Status.LastBackup.Path != stored.Status.Runs[1].Path {
		t.Fatalf("last backup = %+v, want the failed run", stored.Status.LastBackup)
	}
	if stored.Status.Phase != PhaseFailed || stored.Status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("policy status = %s/%s, want Failed/Degraded", stored.Status.Phase, stored.Status.Health.State)
	}
	failedRun := stored.Status.Runs[1].Path

	seedFile(t, filepath.Join(sourceDir, "note.txt"), "third")
	store.scheduleCronJob(t, "apps", "nightly", scheduled.Add(2*time.Minute))
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if len(stored.Status.Runs) != 3 {
		t.Fatalf("run history after a second success = %+v, want both backups and the failure", stored.Status.Runs)
	}
	if !stored.Status.Runs[0].Succeeded || stored.Status.Runs[1].Path != failedRun || stored.Status.Runs[1].Succeeded || !stored.Status.Runs[2].Succeeded {
		t.Fatalf("retained history = %+v, want the earlier success, failure and newest success", stored.Status.Runs)
	}
	if stored.Status.LastBackup == nil || stored.Status.LastBackup.Path != stored.Status.Runs[2].Path {
		t.Fatalf("last backup after retention = %+v", stored.Status.LastBackup)
	}
	expiredRun := stored.Status.Runs[0].Path

	store.scheduleCronJob(t, "apps", "nightly", scheduled.Add(3*time.Minute))
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if len(stored.Status.Runs) != 3 {
		t.Fatalf("run history after pruning = %+v, want two backups and the failure", stored.Status.Runs)
	}
	for _, run := range stored.Status.Runs {
		if run.Path == expiredRun {
			t.Fatalf("a pruned run is still listed as a restore point: %+v", stored.Status.Runs)
		}
	}
	if stored.Status.Runs[0].Path != failedRun || stored.Status.Runs[0].Succeeded ||
		!stored.Status.Runs[1].Succeeded || !stored.Status.Runs[2].Succeeded {
		t.Fatalf("retained history = %+v, want the failure and the two available successes", stored.Status.Runs)
	}
	if _, err := os.Stat(expiredRun); !os.IsNotExist(err) {
		t.Fatalf("an expired run directory still exists: %v", err)
	}
	if stored.Status.LastBackup == nil || stored.Status.LastBackup.Path != stored.Status.Runs[2].Path {
		t.Fatalf("last backup after pruning = %+v", stored.Status.LastBackup)
	}
}

// TestPolicy__FailureDoesNotHideAnAvailableRestorePoint pins BACKUP-C-4 and
// KOSD-C-41 with keep=1: a newer failed run leaves an earlier still-present
// backup listed, selectable, restorable and drillable until retention actually
// prunes that backup's run directory.
func TestPolicy__FailureDoesNotHideAnAvailableRestorePoint(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	sourceDir := filepath.Join(dataRoot, "apps", "data")
	seedFile(t, filepath.Join(sourceDir, "note.txt"), "kept")
	policy := &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: "uid-nightly"},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyCrash,
			Target:      v1beta1.BackupTarget{Path: target},
			Retention:   v1beta1.BackupRetention{Keep: 1},
		},
	}
	putTyped(t, store, policy)
	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	scheduled := time.Date(2026, 11, 1, 3, 0, 0, 0, time.UTC)
	store.scheduleCronJob(t, "apps", "nightly", scheduled)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastBackup == nil || !stored.Status.LastBackup.Succeeded {
		t.Fatalf("the first backup did not succeed: %+v", stored.Status.LastBackup)
	}
	available := stored.Status.LastBackup.Path

	if err := os.RemoveAll(sourceDir); err != nil {
		t.Fatalf("remove source data: %v", err)
	}
	store.scheduleCronJob(t, "apps", "nightly", scheduled.Add(time.Minute))
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if len(stored.Status.Runs) != 2 {
		t.Fatalf("run history after the failure = %+v, want the available backup and the failure", stored.Status.Runs)
	}
	if stored.Status.Runs[0].Path != available || !stored.Status.Runs[0].Succeeded {
		t.Fatalf("the still-present backup disappeared: %+v", stored.Status.Runs)
	}
	if stored.Status.Runs[1].Succeeded || stored.Status.Runs[1].Reason == "" {
		t.Fatalf("the failed run = %+v, want a readable failure", stored.Status.Runs[1])
	}
	if stored.Status.LastBackup == nil || stored.Status.LastBackup.Succeeded || stored.Status.LastBackup.Path != stored.Status.Runs[1].Path {
		t.Fatalf("last backup = %+v, want the independently readable failure", stored.Status.LastBackup)
	}
	if condition, found := conditionNamed(stored.Status.Conditions, ConditionBackupFailed); !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("%s condition = %+v (%t), want True", ConditionBackupFailed, condition, found)
	}
	if latest, ok := drill.LatestSuccessfulRun(stored.Status); !ok || latest.Path != available {
		t.Fatalf("latest drillable run = %q (%t), want the available backup %q", latest.Path, ok, available)
	}
	if selected, problem := selectRestoreRun(stored, ""); problem != "" || selected.Path != available {
		t.Fatalf("default restore run = %q (%q), want %q", selected.Path, problem, available)
	}
	if selected, problem := selectRestoreRun(stored, available); problem != "" || selected.Path != available {
		t.Fatalf("explicit restore run = %q (%q), want %q", selected.Path, problem, available)
	}

	restore := NewRestoreController(store, plane, worker, Options{})
	for _, fixture := range []struct{ name, target, run string }{
		{"restore-default", "media-restored", ""},
		{"restore-explicit", "media-old", available},
	} {
		putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
			TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
			ObjectMeta: metav1.ObjectMeta{Name: fixture.name, Namespace: "apps", UID: types.UID("uid-" + fixture.name)},
			Spec:       v1beta1.RestoreJobSpec{Owner: "alice", Policy: "nightly", Run: fixture.run, TargetApplication: fixture.target},
		})
		driveRestore(t, store, restore, worker, "apps", fixture.name)
		restored := store.storedRestoreJob(t, "apps", fixture.name)
		if restored.Status.Phase != v1beta1.RestorePhaseSucceeded || restored.Status.BackupPath != available {
			t.Fatalf("%s restored %q (%s), want Succeeded from %q", fixture.name, restored.Status.BackupPath, failureText(restored), available)
		}
	}

	seedFile(t, filepath.Join(sourceDir, "note.txt"), "new")
	store.scheduleCronJob(t, "apps", "nightly", scheduled.Add(2*time.Minute))
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if _, err := os.Stat(available); !os.IsNotExist(err) {
		t.Fatalf("the expired run directory still exists: %v", err)
	}
	for _, run := range stored.Status.Runs {
		if run.Path == available {
			t.Fatalf("an expired run is still listed as available: %+v", stored.Status.Runs)
		}
	}
	if stored.Status.LastBackup == nil || !stored.Status.LastBackup.Succeeded {
		t.Fatalf("the newer backup did not succeed: %+v", stored.Status.LastBackup)
	}
	newest := stored.Status.LastBackup.Path
	if latest, ok := drill.LatestSuccessfulRun(stored.Status); !ok || latest.Path != newest {
		t.Fatalf("latest drillable run after expiration = %q (%t), want %q", latest.Path, ok, newest)
	}
	if selected, problem := selectRestoreRun(stored, ""); problem != "" || selected.Path != newest {
		t.Fatalf("default restore after expiration = %q (%q), want %q", selected.Path, problem, newest)
	}
	if _, problem := selectRestoreRun(stored, available); problem == "" {
		t.Fatalf("the expired run %q is still selectable", available)
	}
}

// TestOnDemandDrill__PolicyMirrorsJobConclusionWhenAutomaticDrillIsDisabled
// pins KOSD-C-83: an on-demand drill runs as one RestoreJob even when the
// policy's drill setting is off, verifies the latest successful run without
// creating an instance, and its conclusion and completion time settle on the
// policy without changing on a repeated observation.
func TestOnDemandDrill__PolicyMirrorsJobConclusionWhenAutomaticDrillIsDisabled(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, false)
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")

	job := onDemandDrillJob("apps", "drill-1", "uid-drill-1", "alice", "nightly", runs[1].Path)
	putRestoreJobRecord(t, store, job)
	restore := NewRestoreController(store, plane, worker, Options{})
	driveRestore(t, store, restore, worker, "apps", "drill-1")

	storedJob := store.storedRestoreJob(t, "apps", "drill-1")
	if storedJob.Status.Phase != v1beta1.RestorePhaseSucceeded {
		t.Fatalf("drill job phase = %q (%s), want Succeeded", storedJob.Status.Phase, failureText(storedJob))
	}
	if storedJob.Status.BackupPath != runs[1].Path {
		t.Fatalf("drill read %q, want the latest successful run %q", storedJob.Status.BackupPath, runs[1].Path)
	}
	if storedJob.Status.Created != nil {
		t.Fatalf("a drill created an instance: %+v", storedJob.Status.Created)
	}

	policyController := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, policyController, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	record := stored.Status.LastDrill
	if record == nil || record.Phase != v1beta1.DrillPhaseSucceeded || !record.Succeeded || record.Run != runs[1].Path {
		t.Fatalf("policy drill record = %+v, want the job's success on %q", record, runs[1].Path)
	}
	if record.CompletedAt == nil || storedJob.Status.CompletedAt == nil || !record.CompletedAt.Equal(storedJob.Status.CompletedAt) {
		t.Fatalf("policy drill completion = %v, want the job's %v", record.CompletedAt, storedJob.Status.CompletedAt)
	}
	if len(stored.Status.Runs) != 2 || !stored.Status.Runs[0].Succeeded || !stored.Status.Runs[1].Succeeded {
		t.Fatalf("a passing drill changed the run history: %+v", stored.Status.Runs)
	}

	completedAt := *record.CompletedAt
	reconcilePolicy(t, policyController, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.CompletedAt == nil || !stored.Status.LastDrill.CompletedAt.Equal(&completedAt) {
		t.Fatalf("repeated observation rewrote the drill completion time: %+v", stored.Status.LastDrill)
	}
	items, err := store.List(context.Background(), restoreJobResource, "apps", "")
	if err != nil {
		t.Fatalf("list restore jobs: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("restore jobs = %d, want the one on-demand drill job", len(items))
	}
}

// TestOnDemandDrill__MismatchFailsRunAndKeepsEarlierRestorePoints pins
// KOSD-C-42 / KOSD-C-83: a drill whose restored copy differs fails the job with
// differences, marks the verified run failed on the policy, and leaves the
// earlier successful run as the restore point.
func TestOnDemandDrill__MismatchFailsRunAndKeepsEarlierRestorePoints(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, false)
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")

	job := onDemandDrillJob("apps", "drill-1", "uid-drill-1", "alice", "nightly", runs[1].Path)
	putRestoreJobRecord(t, store, job)
	restore := NewRestoreController(store, plane, worker, Options{})
	reconcileRestore(t, restore, worker, "apps", "drill-1") // preflight
	reconcileRestore(t, restore, worker, "apps", "drill-1") // copy handed off and finished
	seedFile(t, filepath.Join(onDemandDrillDestination(runs[1].Path, job.Name, "data"), "extra.txt"), "tampered")
	for range 4 {
		reconcileRestore(t, restore, worker, "apps", "drill-1")
		if terminal(store.storedRestoreJob(t, "apps", "drill-1").Status.Phase) {
			break
		}
	}
	failedJob := store.storedRestoreJob(t, "apps", "drill-1")
	if failedJob.Status.Phase != v1beta1.RestorePhaseFailed {
		t.Fatalf("tampered drill phase = %q (%s), want Failed", failedJob.Status.Phase, failureText(failedJob))
	}
	if len(failedJob.Status.Diffs) == 0 {
		t.Fatal("the failed drill recorded no differences")
	}
	if !strings.Contains(failedJob.Status.Reason, "演练") || !strings.Contains(failedJob.Status.Reason, "不一致") {
		t.Fatalf("drill reason = %q, want the mismatch pointed at", failedJob.Status.Reason)
	}

	policyController := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, policyController, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Phase != v1beta1.DrillPhaseFailed ||
		stored.Status.LastDrill.Run != runs[1].Path || len(stored.Status.LastDrill.Diffs) == 0 {
		t.Fatalf("policy drill record = %+v, want the failed drill with differences", stored.Status.LastDrill)
	}
	if len(stored.Status.Runs) != 2 {
		t.Fatalf("run history = %+v, want both runs", stored.Status.Runs)
	}
	if !stored.Status.Runs[0].Succeeded {
		t.Fatalf("the earlier restore point disappeared: %+v", stored.Status.Runs[0])
	}
	if stored.Status.Runs[1].Succeeded || !strings.Contains(stored.Status.Runs[1].Reason, "演练") {
		t.Fatalf("the verified run = %+v, want it failed by the drill", stored.Status.Runs[1])
	}
	if stored.Status.LastBackup == nil || stored.Status.LastBackup.Succeeded {
		t.Fatalf("last backup = %+v, want it failed by the drill", stored.Status.LastBackup)
	}
	if stored.Status.Phase != PhaseFailed || stored.Status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("policy status = %s/%s, want Failed/Degraded", stored.Status.Phase, stored.Status.Health.State)
	}
	if condition, found := conditionNamed(stored.Status.Conditions, ConditionDrillMismatch); !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("%s condition = %+v (%t), want True", ConditionDrillMismatch, condition, found)
	}

	selected, problem := selectRestoreRun(stored, "")
	if problem != "" || selected.Path != runs[0].Path {
		t.Fatalf("selected restore run = %q (%q), want the earlier success %q", selected.Path, problem, runs[0].Path)
	}
	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-after-drill", Namespace: "apps", UID: "uid-after-drill"},
		Spec: v1beta1.RestoreJobSpec{
			Owner: "alice", Policy: "nightly", TargetApplication: "media-recovered",
		},
	})
	driveRestore(t, store, restore, worker, "apps", "restore-after-drill")
	restored := store.storedRestoreJob(t, "apps", "restore-after-drill")
	if restored.Status.Phase != v1beta1.RestorePhaseSucceeded || restored.Status.BackupPath != runs[0].Path {
		t.Fatalf("restore after drill failure = %q (%s) on %q, want Succeeded on %q",
			restored.Status.Phase, failureText(restored), restored.Status.BackupPath, runs[0].Path)
	}
}

// TestOnDemandDrill__StaleRecordNeverInterruptsANewerAutomaticDrill pins the
// interaction when a policy enables automatic drills and also has a settled
// on-demand drill for an older run: the automatic drill of the newer run must
// reach Succeeded instead of being replaced by the older record every round
// (KOSD-C-42, KOSD-C-83).
func TestOnDemandDrill__StaleRecordNeverInterruptsANewerAutomaticDrill(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, true)
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")

	oldJob := onDemandDrillJob("apps", "drill-old", "uid-drill-old", "alice", "nightly", runs[0].Path)
	putRestoreJobRecord(t, store, oldJob)
	restore := NewRestoreController(store, plane, worker, Options{})
	driveRestore(t, store, restore, worker, "apps", "drill-old")
	settled := store.storedRestoreJob(t, "apps", "drill-old")
	if settled.Status.Phase != v1beta1.RestorePhaseSucceeded {
		t.Fatalf("old on-demand drill phase = %q (%s), want Succeeded", settled.Status.Phase, failureText(settled))
	}

	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	for range 12 {
		reconcilePolicy(t, controller, worker, "apps", "nightly")
		worker.Wait()
		stored := store.storedPolicy(t, "apps", "nightly")
		if stored.Status.LastDrill != nil && stored.Status.LastDrill.Run == runs[1].Path &&
			stored.Status.LastDrill.Phase == v1beta1.DrillPhaseSucceeded && stored.Status.LastDrill.Succeeded {
			return
		}
	}
	stored := store.storedPolicy(t, "apps", "nightly")
	t.Fatalf("automatic drill never settled on the newer run: %+v", stored.Status.LastDrill)
}

// TestOnDemandDrill__OlderFailureStaysFailedWhileNewestDrillIsDisplayed pins
// KOSD-C-42 and KOSD-C-83: every failed drill marks the run it verified as
// failed with its differences, even when a newer pending or succeeded drill
// owns the displayed drill record, and the failed run cannot be restored.
func TestOnDemandDrill__OlderFailureStaysFailedWhileNewestDrillIsDisplayed(t *testing.T) {
	baseTime := time.Date(2026, 11, 1, 4, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name         string
		phase        string
		wantPhase    string
		wantComplete bool
	}{
		{name: "newer active", phase: v1beta1.RestorePhaseRestoring, wantPhase: v1beta1.DrillPhaseRestoring},
		{name: "newer succeeded", phase: v1beta1.RestorePhaseSucceeded, wantPhase: v1beta1.DrillPhaseSucceeded, wantComplete: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			dataRoot := t.TempDir()
			plane := DirDataPlane{Root: dataRoot}
			worker := NewLocalWorker(plane)
			target := filepath.Join(t.TempDir(), "backups")
			runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
			putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, false)
			store.putApplication("apps", "media", "alice", []string{"data"})
			store.putVolume("apps", "data", "alice")

			failed := onDemandDrillJob("apps", "drill-old", "uid-drill-old", "alice", "nightly", runs[0].Path)
			failed.CreationTimestamp = metav1.NewTime(baseTime)
			completedAt := metav1.NewTime(baseTime.Add(time.Minute))
			failed.Status = v1beta1.RestoreJobStatus{
				Phase:       v1beta1.RestorePhaseFailed,
				Reason:      "演练数据与基线不一致：文件数",
				Diffs:       []v1beta1.BackupDiff{{Item: "files", Baseline: "1", Observed: "2"}},
				CompletedAt: &completedAt,
			}
			putRestoreJobRecord(t, store, failed)

			newest := onDemandDrillJob("apps", "drill-new", "uid-drill-new", "alice", "nightly", runs[1].Path)
			newest.CreationTimestamp = metav1.NewTime(baseTime.Add(time.Minute))
			newest.Status.Phase = test.phase
			if test.wantComplete {
				newestCompleted := metav1.NewTime(baseTime.Add(2 * time.Minute))
				newest.Status.CompletedAt = &newestCompleted
			}
			putRestoreJobRecord(t, store, newest)

			controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
			reconcilePolicy(t, controller, worker, "apps", "nightly")
			stored := store.storedPolicy(t, "apps", "nightly")
			if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != runs[1].Path ||
				stored.Status.LastDrill.Phase != test.wantPhase || stored.Status.LastDrill.Succeeded != test.wantComplete {
				t.Fatalf("displayed drill = %+v, want the newest job on %q in %s", stored.Status.LastDrill, runs[1].Path, test.wantPhase)
			}
			older, found := recordOfRun(stored.Status, runs[0].Path)
			if !found || older.Succeeded || !strings.Contains(older.Reason, "不一致") || len(older.Diffs) == 0 {
				t.Fatalf("older failed run = %+v (found %t), want the failed drill reason and differences", older, found)
			}
			if _, problem := selectRestoreRun(stored, runs[0].Path); !strings.Contains(problem, "不是成功的运行") {
				t.Fatalf("restoring the failed drill's run = %q, want a preflight refusal", problem)
			}
			if selected, problem := selectRestoreRun(stored, ""); problem != "" || selected.Path != runs[1].Path {
				t.Fatalf("default restore run = %q (%q), want the unaffected newest run %q", selected.Path, problem, runs[1].Path)
			}
			newer, found := recordOfRun(stored.Status, runs[1].Path)
			if !found || !newer.Succeeded {
				t.Fatalf("newer run = %+v (found %t), want it left successful", newer, found)
			}
		})
	}
}

// TestDrills__AutomaticAndOnDemandScratchAndProgressStayIsolated pins
// KOSD-C-42 and KOSD-C-83 with a fixed interleaving: automatic and on-demand
// drills on one run copy and measure separate scratch trees, an on-demand
// result does not replace an in-flight automatic drill's progress, and only
// one on-demand RestoreJob exists.
func TestDrills__AutomaticAndOnDemandScratchAndProgressStayIsolated(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := &scriptedWorker{plane: plane}
	target := filepath.Join(t.TempDir(), "backups")
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, true)
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	run := runs[0].Path

	policyController := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	restoreController := NewRestoreController(store, plane, worker, Options{})
	reconcilePolicyRound(t, policyController, "apps", "nightly")
	autoCopy := worker.takeTask(t, "uid-nightly", TaskCopy)
	if len(autoCopy.Copies) != 1 || autoCopy.Copies[0].Destination != automaticDrillDestination(run, "data") {
		t.Fatalf("automatic copy = %+v, want the automatic drill scratch destination", autoCopy.Copies)
	}

	job := onDemandDrillJob("apps", "drill-job", "uid-drill-job", "alice", "nightly", run)
	putRestoreJobRecord(t, store, job)
	reconcileRestoreRound(t, restoreController, "apps", job.Name)
	reconcileRestoreRound(t, restoreController, "apps", job.Name)
	onDemandCopy := worker.takeTask(t, "uid-drill-job", TaskCopy)
	if len(onDemandCopy.Copies) != 1 || onDemandCopy.Copies[0].Destination != onDemandDrillDestination(run, job.Name, "data") {
		t.Fatalf("on-demand copy = %+v, want the job's on-demand scratch destination", onDemandCopy.Copies)
	}
	if onDemandCopy.Copies[0].Destination == autoCopy.Copies[0].Destination {
		t.Fatalf("both drills address the same scratch directory %q", autoCopy.Copies[0].Destination)
	}

	worker.run(t, autoCopy)
	progress := filepath.Join(autoCopy.Copies[0].Destination, "partial.tmp")
	seedFile(t, progress, "automatic progress")
	worker.run(t, onDemandCopy)
	if _, err := os.Stat(progress); err != nil {
		t.Fatalf("the on-demand copy removed the automatic scratch progress: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(onDemandCopy.Copies[0].Destination, "note.txt")); err != nil || string(data) != "run-0" {
		t.Fatalf("on-demand scratch data = %q (%v), want run-0", data, err)
	}
	if err := os.Remove(progress); err != nil {
		t.Fatalf("remove progress marker: %v", err)
	}

	reconcilePolicyRound(t, policyController, "apps", "nightly")
	autoMeasure := worker.takeTask(t, "uid-nightly", TaskMeasure)
	if len(autoMeasure.Directories) != 1 || autoMeasure.Directories[0].Path != automaticDrillDestination(run, "data") {
		t.Fatalf("automatic measure = %+v, want the automatic scratch destination", autoMeasure.Directories)
	}
	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.Running == nil || stored.Status.Running.Kind != TaskMeasure ||
		stored.Status.LastDrill == nil || stored.Status.LastDrill.Phase != v1beta1.DrillPhaseVerifying {
		t.Fatalf("automatic drill progress = running %+v, drill %+v; want measure verifying", stored.Status.Running, stored.Status.LastDrill)
	}

	reconcileRestoreRound(t, restoreController, "apps", job.Name)
	reconcileRestoreRound(t, restoreController, "apps", job.Name)
	onDemandMeasure := worker.takeTask(t, "uid-drill-job", TaskMeasure)
	if len(onDemandMeasure.Directories) != 1 || onDemandMeasure.Directories[0].Path != onDemandDrillDestination(run, job.Name, "data") {
		t.Fatalf("on-demand measure = %+v, want the job's scratch destination", onDemandMeasure.Directories)
	}
	worker.run(t, onDemandMeasure)
	reconcileRestoreRound(t, restoreController, "apps", job.Name)
	onDemandStored := store.storedRestoreJob(t, "apps", job.Name)
	if onDemandStored.Status.Phase != v1beta1.RestorePhaseSucceeded {
		t.Fatalf("on-demand drill phase = %q (%s), want Succeeded", onDemandStored.Status.Phase, failureText(onDemandStored))
	}

	reconcilePolicyRound(t, policyController, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.Running == nil || stored.Status.Running.Kind != TaskMeasure ||
		stored.Status.LastDrill == nil || stored.Status.LastDrill.Phase != v1beta1.DrillPhaseVerifying || stored.Status.LastDrill.Run != run {
		t.Fatalf("on-demand result replaced automatic progress: running %+v, drill %+v", stored.Status.Running, stored.Status.LastDrill)
	}

	worker.run(t, autoMeasure)
	reconcilePolicyRound(t, policyController, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.Running != nil || stored.Status.LastDrill == nil ||
		stored.Status.LastDrill.Phase != v1beta1.DrillPhaseSucceeded || stored.Status.LastDrill.Run != run {
		t.Fatalf("settled drills = running %+v, drill %+v; want the newest succeeded drill", stored.Status.Running, stored.Status.LastDrill)
	}
	if onDemandStored.Status.CompletedAt == nil || stored.Status.LastDrill.CompletedAt == nil ||
		!stored.Status.LastDrill.CompletedAt.Equal(onDemandStored.Status.CompletedAt) {
		t.Fatalf("displayed drill completion = %v, want the on-demand job's %v", stored.Status.LastDrill.CompletedAt, onDemandStored.Status.CompletedAt)
	}
	items, err := store.List(context.Background(), restoreJobResource, "apps", drill.Label+"=true")
	if err != nil {
		t.Fatalf("list on-demand drills: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("on-demand drill jobs = %d, want one", len(items))
	}
}

// TestOnDemandDrill__ActiveOlderJobDoesNotBlockANewerAutomaticDrill pins
// KOSD-C-42 and KOSD-C-83: an old on-demand job that stays non-terminal blocks
// only its own run, so a newer run still completes its automatic copy, measure
// and conclusion, while an on-demand job on the current run does suppress the
// automatic drill.
func TestOnDemandDrill__ActiveOlderJobDoesNotBlockANewerAutomaticDrill(t *testing.T) {
	t.Run("older active job leaves the newer run's automatic drill free", func(t *testing.T) {
		store := newFakeStore()
		dataRoot := t.TempDir()
		plane := DirDataPlane{Root: dataRoot}
		worker := &scriptedWorker{plane: plane}
		target := filepath.Join(t.TempDir(), "backups")
		runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
		putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, true)
		store.putApplication("apps", "media", "alice", []string{"data"})
		store.putVolume("apps", "data", "alice")

		older := onDemandDrillJob("apps", "drill-old", "uid-drill-old", "alice", "nightly", runs[0].Path)
		older.Status.Phase = v1beta1.RestorePhaseRestoring
		putRestoreJobRecord(t, store, older)
		controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})

		reconcilePolicyRound(t, controller, "apps", "nightly")
		autoCopy := worker.takeTask(t, "uid-nightly", TaskCopy)
		if autoCopy.Run != runs[1].Path || len(autoCopy.Copies) != 1 ||
			autoCopy.Copies[0].Destination != automaticDrillDestination(runs[1].Path, "data") {
			t.Fatalf("automatic copy = %+v, want the newer run's automatic scratch", autoCopy)
		}
		worker.run(t, autoCopy)

		reconcilePolicyRound(t, controller, "apps", "nightly")
		autoMeasure := worker.takeTask(t, "uid-nightly", TaskMeasure)
		if autoMeasure.Run != runs[1].Path || len(autoMeasure.Directories) != 1 ||
			autoMeasure.Directories[0].Path != automaticDrillDestination(runs[1].Path, "data") {
			t.Fatalf("automatic measure = %+v, want the newer run's automatic scratch", autoMeasure)
		}
		reconcilePolicyRound(t, controller, "apps", "nightly")
		stored := store.storedPolicy(t, "apps", "nightly")
		if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != runs[1].Path ||
			stored.Status.LastDrill.Phase != v1beta1.DrillPhaseVerifying {
			t.Fatalf("progress while the older job is active = %+v, want Verifying on %q", stored.Status.LastDrill, runs[1].Path)
		}

		worker.run(t, autoMeasure)
		reconcilePolicyRound(t, controller, "apps", "nightly")
		stored = store.storedPolicy(t, "apps", "nightly")
		if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != runs[1].Path ||
			stored.Status.LastDrill.Phase != v1beta1.DrillPhaseSucceeded || !stored.Status.LastDrill.Succeeded {
			t.Fatalf("automatic drill = %+v, want Succeeded on %q", stored.Status.LastDrill, runs[1].Path)
		}
		if stored.Status.LastBackup == nil || stored.Status.LastBackup.Path != runs[1].Path || !stored.Status.LastBackup.Succeeded {
			t.Fatalf("last backup = %+v, want the newer run unaffected", stored.Status.LastBackup)
		}
		if old := store.storedRestoreJob(t, "apps", "drill-old"); old.Status.Phase != v1beta1.RestorePhaseRestoring {
			t.Fatalf("older job phase = %q, want it still non-terminal", old.Status.Phase)
		}
		if queued := worker.pendingTasks(); len(queued) != 0 {
			t.Fatalf("unexpected extra drill tasks: %+v", queued)
		}
	})

	t.Run("on-demand job on the current run suppresses the automatic drill", func(t *testing.T) {
		store := newFakeStore()
		dataRoot := t.TempDir()
		plane := DirDataPlane{Root: dataRoot}
		worker := &scriptedWorker{plane: plane}
		target := filepath.Join(t.TempDir(), "backups")
		runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
		putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, true)
		store.putApplication("apps", "media", "alice", []string{"data"})
		store.putVolume("apps", "data", "alice")

		current := onDemandDrillJob("apps", "drill-current", "uid-drill-current", "alice", "nightly", runs[1].Path)
		current.Status.Phase = v1beta1.RestorePhaseVerifying
		putRestoreJobRecord(t, store, current)
		controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})

		reconcilePolicyRound(t, controller, "apps", "nightly")
		stored := store.storedPolicy(t, "apps", "nightly")
		if stored.Status.Running != nil {
			t.Fatalf("automatic drill started despite the current run's on-demand job: %+v", stored.Status.Running)
		}
		if queued := worker.pendingTasks(); len(queued) != 0 {
			t.Fatalf("automatic drill submitted tasks for a run with an on-demand job: %+v", queued)
		}
		if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != runs[1].Path ||
			stored.Status.LastDrill.Phase != v1beta1.DrillPhaseVerifying {
			t.Fatalf("displayed drill = %+v, want the on-demand job's Verifying state on %q", stored.Status.LastDrill, runs[1].Path)
		}
	})
}

// TestPolicy__FailedDrillDoesNotEvictARestorableRun pins BACKUP-C-4 and
// KOSD-C-42 with keep=2: a complete run directory whose drill failed does not
// consume a retention slot, and a new run whose drill is unsettled or later
// fails cannot evict the last restorable run. Failed runs keep their reason but
// are refused as restore points.
func TestPolicy__FailedDrillDoesNotEvictARestorableRun(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	seedSourceObjects(t, store)
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, true)
	policy := store.storedPolicy(t, "apps", "nightly")
	policy.Spec.Retention.Keep = 2
	putTyped(t, store, policy)

	failedDrill := onDemandDrillJob("apps", "drill-b", "uid-drill-b", "alice", "nightly", runs[1].Path)
	failedAt := metav1.NewTime(time.Date(2026, 11, 2, 5, 0, 0, 0, time.UTC))
	failedDrill.Status = v1beta1.RestoreJobStatus{
		Phase:       v1beta1.RestorePhaseFailed,
		Reason:      "演练与基线不一致：files",
		Diffs:       []v1beta1.BackupDiff{{Item: "files", Baseline: "1", Observed: "2"}},
		CompletedAt: &failedAt,
	}
	putRestoreJobRecord(t, store, failedDrill)

	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	if _, err := os.Stat(runs[1].Path); err != nil {
		t.Fatalf("the failed drill's complete directory disappeared before pruning: %v", err)
	}
	if record, found := recordOfRun(stored.Status, runs[1].Path); !found || record.Succeeded || !strings.Contains(record.Reason, "不一致") {
		t.Fatalf("failed drill record = %+v (found %t), want a readable failure", record, found)
	}

	cScheduled := time.Date(2026, 11, 3, 3, 0, 0, 0, time.UTC)
	store.scheduleCronJob(t, "apps", "nightly", cScheduled)
	cRun := filepath.Join(target, "apps", "nightly", cScheduled.Format("20060102T150405Z"))

	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.Running == nil || stored.Status.Running.Kind != TaskCapture || stored.Status.Running.Run != cRun {
		t.Fatalf("capture C = %+v, want capture on %q", stored.Status.Running, cRun)
	}

	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != cRun || stored.Status.LastDrill.Phase != v1beta1.DrillPhaseRestoring {
		t.Fatalf("C drill copy = %+v, want Restoring on %q", stored.Status.LastDrill, cRun)
	}
	scratch := automaticDrillDestination(cRun, "data")
	if info, err := os.Stat(scratch); err != nil || !info.IsDir() {
		t.Fatalf("C automatic scratch %q missing after copy: %v", scratch, err)
	}
	seedFile(t, filepath.Join(scratch, "extra.txt"), "tampered")

	for range 3 {
		reconcilePolicy(t, controller, worker, "apps", "nightly")
		stored = store.storedPolicy(t, "apps", "nightly")
		if stored.Status.LastDrill != nil && stored.Status.LastDrill.Run == cRun && stored.Status.LastDrill.Phase == v1beta1.DrillPhaseFailed {
			break
		}
	}
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != cRun ||
		stored.Status.LastDrill.Phase != v1beta1.DrillPhaseFailed || len(stored.Status.LastDrill.Diffs) == 0 {
		t.Fatalf("C drill = %+v, want a failed drill with differences", stored.Status.LastDrill)
	}
	if _, err := os.Stat(runs[0].Path); err != nil {
		t.Fatalf("restorable run A was pruned after C's failed drill: %v", err)
	}
	if _, err := os.Stat(cRun); err != nil {
		t.Fatalf("failed C lost its complete directory while retained as history: %v", err)
	}
	if a, found := recordOfRun(stored.Status, runs[0].Path); !found || !a.Succeeded {
		t.Fatalf("run A = %+v (found %t), want it kept as a restore point", a, found)
	}
	if b, found := recordOfRun(stored.Status, runs[1].Path); !found || b.Succeeded || !strings.Contains(b.Reason, "不一致") {
		t.Fatalf("run B = %+v (found %t), want the failed drill reason kept", b, found)
	}
	if c, found := recordOfRun(stored.Status, cRun); !found || c.Succeeded || !strings.Contains(c.Reason, "演练") {
		t.Fatalf("run C = %+v (found %t), want the failed drill reason kept", c, found)
	}
	if selected, problem := selectRestoreRun(stored, ""); problem != "" || selected.Path != runs[0].Path {
		t.Fatalf("default restore = %q (%q), want the restorable run A %q", selected.Path, problem, runs[0].Path)
	}
	if selected, problem := selectRestoreRun(stored, runs[0].Path); problem != "" || selected.Path != runs[0].Path {
		t.Fatalf("explicit restore = %q (%q), want run A %q", selected.Path, problem, runs[0].Path)
	}
	for _, failed := range []string{runs[1].Path, cRun} {
		if _, problem := selectRestoreRun(stored, failed); !strings.Contains(problem, "不是成功的运行") {
			t.Fatalf("restoring failed run %q = %q, want a preflight refusal", failed, problem)
		}
	}

	restore := NewRestoreController(store, plane, worker, Options{})
	for _, fixture := range []struct{ name, target, run string }{
		{"restore-default", "media-restored", ""},
		{"restore-explicit", "media-old", runs[0].Path},
	} {
		putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
			TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
			ObjectMeta: metav1.ObjectMeta{Name: fixture.name, Namespace: "apps", UID: types.UID("uid-" + fixture.name)},
			Spec:       v1beta1.RestoreJobSpec{Owner: "alice", Policy: "nightly", Run: fixture.run, TargetApplication: fixture.target},
		})
		driveRestore(t, store, restore, worker, "apps", fixture.name)
		restored := store.storedRestoreJob(t, "apps", fixture.name)
		if restored.Status.Phase != v1beta1.RestorePhaseSucceeded || restored.Status.BackupPath != runs[0].Path {
			t.Fatalf("%s restored %q (%s), want Succeeded from %q", fixture.name, restored.Status.BackupPath, failureText(restored), runs[0].Path)
		}
		if data, err := os.ReadFile(filepath.Join(dataRoot, "apps", fixture.target+"-data", "note.txt")); err != nil || string(data) != "run-0" {
			t.Fatalf("%s restored data = %q (%v), want run-0", fixture.name, data, err)
		}
	}
}

// TestPolicy__PendingOnDemandDrillDoesNotEvictARestorableRun pins BACKUP-C-4,
// KOSD-C-42 and KOSD-C-83 with keep=1 and automatic drills disabled: a run
// whose on-demand drill is still in flight does not consume the only
// restore-point slot, so an older restorable run survives until the drill
// settles. Once the drill fails, the older run is still restorable while the
// failed run keeps its reason and is refused as a restore point.
func TestPolicy__PendingOnDemandDrillDoesNotEvictARestorableRun(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	seedSourceObjects(t, store)
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true, true})
	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, false)
	policy := store.storedPolicy(t, "apps", "nightly")
	policy.Spec.Retention.Keep = 1
	putTyped(t, store, policy)

	pending := onDemandDrillJob("apps", "drill-b", "uid-drill-b", "alice", "nightly", runs[1].Path)
	pending.Status = v1beta1.RestoreJobStatus{Phase: v1beta1.RestorePhaseRestoring}
	putRestoreJobRecord(t, store, pending)

	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	if info, err := os.Stat(runs[0].Path); err != nil || !info.IsDir() {
		t.Fatalf("restorable run A was pruned while B's on-demand drill was pending: %v", err)
	}
	for _, run := range runs {
		if record, found := recordOfRun(stored.Status, run.Path); !found || !record.Succeeded {
			t.Fatalf("run %q = %+v (found %t), want it kept as a restore point while B's drill is pending",
				run.Path, record, found)
		}
	}
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != runs[1].Path ||
		stored.Status.LastDrill.Phase != v1beta1.DrillPhaseRestoring {
		t.Fatalf("pending drill = %+v, want Restoring on B %q", stored.Status.LastDrill, runs[1].Path)
	}

	failed := store.storedRestoreJob(t, "apps", "drill-b")
	failedAt := metav1.NewTime(time.Date(2026, 11, 3, 5, 0, 0, 0, time.UTC))
	failed.Status = v1beta1.RestoreJobStatus{
		Phase:       v1beta1.RestorePhaseFailed,
		Reason:      "演练与基线不一致：files",
		Diffs:       []v1beta1.BackupDiff{{Item: "files", Baseline: "1", Observed: "2"}},
		CompletedAt: &failedAt,
	}
	putRestoreJobRecord(t, store, failed)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")

	if _, err := os.Stat(runs[0].Path); err != nil {
		t.Fatalf("restorable run A was pruned after B's drill failed: %v", err)
	}
	if a, found := recordOfRun(stored.Status, runs[0].Path); !found || !a.Succeeded {
		t.Fatalf("run A = %+v (found %t), want it kept as a restore point", a, found)
	}
	if b, found := recordOfRun(stored.Status, runs[1].Path); !found || b.Succeeded || !strings.Contains(b.Reason, "不一致") {
		t.Fatalf("run B = %+v (found %t), want its failed drill reason kept", b, found)
	}
	if selected, problem := selectRestoreRun(stored, ""); problem != "" || selected.Path != runs[0].Path {
		t.Fatalf("default restore = %q (%q), want the restorable run A %q", selected.Path, problem, runs[0].Path)
	}
	if selected, problem := selectRestoreRun(stored, runs[0].Path); problem != "" || selected.Path != runs[0].Path {
		t.Fatalf("explicit restore = %q (%q), want run A %q", selected.Path, problem, runs[0].Path)
	}
	if _, problem := selectRestoreRun(stored, runs[1].Path); !strings.Contains(problem, "不是成功的运行") {
		t.Fatalf("restoring failed run B = %q, want a preflight refusal", problem)
	}

	restore := NewRestoreController(store, plane, worker, Options{})
	for _, fixture := range []struct{ name, target, run string }{
		{"restore-default", "media-restored", ""},
		{"restore-explicit", "media-old", runs[0].Path},
	} {
		putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
			TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
			ObjectMeta: metav1.ObjectMeta{Name: fixture.name, Namespace: "apps", UID: types.UID("uid-" + fixture.name)},
			Spec:       v1beta1.RestoreJobSpec{Owner: "alice", Policy: "nightly", Run: fixture.run, TargetApplication: fixture.target},
		})
		driveRestore(t, store, restore, worker, "apps", fixture.name)
		restored := store.storedRestoreJob(t, "apps", fixture.name)
		if restored.Status.Phase != v1beta1.RestorePhaseSucceeded || restored.Status.BackupPath != runs[0].Path {
			t.Fatalf("%s restored %q (%s), want Succeeded from %q", fixture.name, restored.Status.BackupPath, failureText(restored), runs[0].Path)
		}
		if data, err := os.ReadFile(filepath.Join(dataRoot, "apps", fixture.target+"-data", "note.txt")); err != nil || string(data) != "run-0" {
			t.Fatalf("%s restored data = %q (%v), want run-0", fixture.name, data, err)
		}
	}
	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-failed-b", Namespace: "apps", UID: "uid-restore-failed-b"},
		Spec:       v1beta1.RestoreJobSpec{Owner: "alice", Policy: "nightly", Run: runs[1].Path, TargetApplication: "media-failed-b"},
	})
	reconcileRestore(t, restore, worker, "apps", "restore-failed-b")
	refused := store.storedRestoreJob(t, "apps", "restore-failed-b")
	if refused.Status.Phase != v1beta1.RestorePhaseFailed || !strings.Contains(refused.Status.Reason, "不是成功的运行") {
		t.Fatalf("explicit failed run restore = %q (%q), want a preflight refusal", refused.Status.Phase, refused.Status.Reason)
	}
	if refused.Status.Created != nil {
		t.Fatalf("a refused restore created an instance from a failed run: %+v", refused.Status.Created)
	}

	t.Run("automatic drill disabled without an active on-demand drill", func(t *testing.T) {
		plainStore := newFakeStore()
		plainData := t.TempDir()
		plainPlane := DirDataPlane{Root: plainData}
		plainWorker := NewLocalWorker(plainPlane)
		plainTarget := filepath.Join(t.TempDir(), "backups")
		seedSourceObjects(t, plainStore)
		plainRuns := seedBackupRuns(t, plainStore, plainPlane, plainData, "apps", "nightly", plainTarget, []bool{true, true})
		putPolicyWithRuns(t, plainStore, "apps", "nightly", "uid-nightly", "alice", plainTarget, plainRuns, false)
		plainPolicy := plainStore.storedPolicy(t, "apps", "nightly")
		plainPolicy.Spec.Retention.Keep = 1
		putTyped(t, plainStore, plainPolicy)
		plainController := NewController(plainStore, plainWorker, Options{WorkerImage: testWorkerImage})
		reconcilePolicy(t, plainController, plainWorker, "apps", "nightly")
		plainStored := plainStore.storedPolicy(t, "apps", "nightly")
		if _, err := os.Stat(plainRuns[0].Path); !os.IsNotExist(err) {
			t.Fatalf("an expired run directory still exists without an active on-demand drill: %v", err)
		}
		if _, found := recordOfRun(plainStored.Status, plainRuns[0].Path); found {
			t.Fatalf("an expired run is still listed: %+v", plainStored.Status.Runs)
		}
		if record, found := recordOfRun(plainStored.Status, plainRuns[1].Path); !found || !record.Succeeded {
			t.Fatalf("the newest run = %+v (found %t), want it retained", record, found)
		}
	})
}

// TestPolicy__ResumesLegacyAutomaticVerificationFromTheOldScratchTree pins the
// upgrade path of KOSD-C-42: a persisted Verifying/TaskMeasure state written
// by a release that copied automatic scratch to <run>/drill/<volume> completes
// successfully from that tree, keeps the backup restorable, and never borrows
// the on-demand scratch tree.
func TestPolicy__ResumesLegacyAutomaticVerificationFromTheOldScratchTree(t *testing.T) {
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")
	seedSourceObjects(t, store)
	runs := seedBackupRuns(t, store, plane, dataRoot, "apps", "nightly", target, []bool{true})
	run := runs[0].Path
	seedFile(t, filepath.Join(run, DrillDir, "data", "note.txt"), "run-0")

	putPolicyWithRuns(t, store, "apps", "nightly", "uid-nightly", "alice", target, runs, true)
	policy := store.storedPolicy(t, "apps", "nightly")
	started := metav1.NewTime(time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC))
	policy.Status.LastDrill = &v1beta1.DrillRecord{Run: run, Phase: v1beta1.DrillPhaseVerifying}
	policy.Status.Running = &v1beta1.Running{
		Kind: TaskMeasure, Run: run, Scope: "data", Sequence: 11, StartedAt: &started,
	}
	putTyped(t, store, policy)

	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastDrill == nil || stored.Status.LastDrill.Run != run ||
		stored.Status.LastDrill.Phase != v1beta1.DrillPhaseSucceeded || !stored.Status.LastDrill.Succeeded {
		t.Fatalf("resumed legacy drill = %+v, want Succeeded on %q", stored.Status.LastDrill, run)
	}
	if stored.Status.LastBackup == nil || stored.Status.LastBackup.Path != run || !stored.Status.LastBackup.Succeeded {
		t.Fatalf("legacy run = %+v, want it kept as a successful restore point", stored.Status.LastBackup)
	}
	if condition, found := conditionNamed(stored.Status.Conditions, ConditionDrillMismatch); found {
		t.Fatalf("a resumed legacy verification reported %s: %+v", ConditionDrillMismatch, condition)
	}
	if _, err := os.Stat(automaticDrillDestination(run, "data")); !os.IsNotExist(err) {
		t.Fatalf("the compatibility verification wrote a new automatic tree: %v", err)
	}

	restore := NewRestoreController(store, plane, worker, Options{})
	putRestoreJobRecord(t, store, &v1beta1.RestoreJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "restore-legacy", Namespace: "apps", UID: "uid-restore-legacy"},
		Spec:       v1beta1.RestoreJobSpec{Owner: "alice", Policy: "nightly", TargetApplication: "media-legacy"},
	})
	driveRestore(t, store, restore, worker, "apps", "restore-legacy")
	restored := store.storedRestoreJob(t, "apps", "restore-legacy")
	if restored.Status.Phase != v1beta1.RestorePhaseSucceeded || restored.Status.BackupPath != run {
		t.Fatalf("restore from the upgraded run = %q (%s) on %q, want Succeeded on %q",
			restored.Status.Phase, failureText(restored), restored.Status.BackupPath, run)
	}

	both := t.TempDir()
	if err := WriteManifest(both, Manifest{Policy: "nightly", Namespace: "apps", Volumes: []Snapshot{{Name: "data"}}}); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	seedFile(t, filepath.Join(automaticDrillDestination(both, "data"), "note.txt"), "new")
	seedFile(t, filepath.Join(both, DrillDir, "data", "note.txt"), "legacy")
	measure, err := controller.taskFor("uid", v1beta1.Running{Kind: TaskMeasure, Run: both, Sequence: 1, Scope: "data"}, nil)
	if err != nil || len(measure.Directories) != 1 || measure.Directories[0].Path != automaticDrillDestination(both, "data") {
		t.Fatalf("new automatic measure = %+v/%v, want the current automatic scratch", measure, err)
	}
	onDemandOnly := t.TempDir()
	if err := WriteManifest(onDemandOnly, Manifest{Policy: "nightly", Namespace: "apps", Volumes: []Snapshot{{Name: "data"}}}); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	seedFile(t, filepath.Join(onDemandDrillDestination(onDemandOnly, "drill-job", "data"), "note.txt"), "ondemand")
	measure, err = controller.taskFor("uid", v1beta1.Running{Kind: TaskMeasure, Run: onDemandOnly, Sequence: 2, Scope: "data"}, nil)
	if err != nil || len(measure.Directories) != 1 || measure.Directories[0].Path != automaticDrillDestination(onDemandOnly, "data") {
		t.Fatalf("on-demand-only measure = %+v/%v, want automatic scratch, not on-demand", measure, err)
	}
}

// putPolicyWithRuns stores a policy whose status already records the given
// runs, with the last run as the newest one.
func putPolicyWithRuns(t *testing.T, store *fakeStore, namespace, name, uid, owner, target string, runs []v1beta1.BackupRecord, drillEnabled bool) {
	t.Helper()
	policy := &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID(uid)},
		Spec: v1beta1.BackupPolicySpec{
			Owner: owner, Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyCrash,
			Target:      v1beta1.BackupTarget{Path: target, FailureDomain: "node:node-b"},
			Drill:       v1beta1.BackupDrill{Enabled: drillEnabled},
		},
	}
	if len(runs) > 0 {
		policy.Status.Runs = make([]v1beta1.BackupRecord, len(runs))
		for index := range runs {
			policy.Status.Runs[index] = *runs[index].DeepCopy()
		}
		last := *runs[len(runs)-1].DeepCopy()
		policy.Status.LastBackup = &last
	}
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(policy)
	if err != nil {
		t.Fatalf("encode policy: %v", err)
	}
	store.put(&unstructured.Unstructured{Object: document})
}

// seedBackupRuns writes one run directory and manifest per successful outcome
// and records one entry per outcome in the order the caller asks.
func seedBackupRuns(t *testing.T, store *fakeStore, plane DataPlane, dataRoot, namespace, policyName, target string, outcomes []bool) []v1beta1.BackupRecord {
	t.Helper()
	base := time.Date(2026, 11, 1, 3, 0, 0, 0, time.UTC)
	runs := make([]v1beta1.BackupRecord, 0, len(outcomes))
	for index, succeeded := range outcomes {
		scheduled := base.Add(time.Duration(index) * 24 * time.Hour)
		completed := scheduled.Add(2 * time.Minute)
		path := filepath.Join(target, namespace, policyName, scheduled.Format("20060102T150405Z"))
		scheduledAt := metav1.NewTime(scheduled)
		startedAt := metav1.NewTime(scheduled.Add(time.Second))
		completedAt := metav1.NewTime(completed)
		record := v1beta1.BackupRecord{
			ScheduledAt: &scheduledAt, StartedAt: &startedAt, CompletedAt: &completedAt,
			Consistency: v1beta1.BackupConsistencyCrash, Path: path, Succeeded: succeeded,
		}
		if succeeded {
			seedFile(t, filepath.Join(dataRoot, namespace, "data", "note.txt"), fmt.Sprintf("run-%d", index))
			baseline, err := plane.Capture(context.Background(), path, []Source{{Namespace: namespace, Volume: "data"}})
			if err != nil {
				t.Fatalf("capture run %d: %v", index, err)
			}
			manifest := Manifest{
				Policy: policyName, Namespace: namespace, CreatedAt: completed,
				Consistency: v1beta1.BackupConsistencyCrash, Baseline: baseline,
				Volumes:      []Snapshot{{Name: "data", Spec: map[string]any{}}},
				Applications: []Snapshot{{Name: "media", Spec: map[string]any{"volumes": []any{"data"}, "namespace": namespace}}},
			}
			if err := WriteManifest(path, manifest); err != nil {
				t.Fatalf("write manifest for run %d: %v", index, err)
			}
			record.Baseline = &baseline
		} else {
			record.Reason = "备份写入失败"
		}
		runs = append(runs, record)
	}
	return runs
}

// putRestoreJobRecord stores one typed restore job.
func putRestoreJobRecord(t *testing.T, store *fakeStore, job *v1beta1.RestoreJob) {
	t.Helper()
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
	if err != nil {
		t.Fatalf("encode restore job: %v", err)
	}
	store.put(&unstructured.Unstructured{Object: document})
}

// onDemandDrillJob builds the RestoreJob the control plane writes for an
// on-demand drill.
func onDemandDrillJob(namespace, name, uid, owner, policy, run string) *v1beta1.RestoreJob {
	return &v1beta1.RestoreJob{
		TypeMeta: metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "RestoreJob"},
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace, UID: types.UID(uid),
			Labels: map[string]string{markers.ManagedBy: write.ManagedByValue, drill.Label: "true"},
		},
		Spec: v1beta1.RestoreJobSpec{
			Owner: owner, Policy: policy, Run: run, Drill: true,
		},
	}
}

// driveRestore runs restore rounds until the job settles.
func driveRestore(t *testing.T, store *fakeStore, controller *RestoreController, worker interface{ Wait() }, namespace, name string) {
	t.Helper()
	for range 12 {
		reconcileRestore(t, controller, worker, namespace, name)
		if terminal(store.storedRestoreJob(t, namespace, name).Status.Phase) {
			return
		}
	}
	t.Fatalf("restore job %s/%s did not settle", namespace, name)
}

// trackingWorker records every task handed to the worker before running it, so
// a refusal can prove no worker action was dispatched.
type trackingWorker struct {
	*LocalWorker
	mutex sync.Mutex
	tasks []Task
}

// Submit implements Worker.
func (w *trackingWorker) Submit(task Task) {
	w.mutex.Lock()
	w.tasks = append(w.tasks, task)
	w.mutex.Unlock()
	w.LocalWorker.Submit(task)
}

func (w *trackingWorker) submittedTasks() []Task {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return append([]Task(nil), w.tasks...)
}

// scriptedWorker queues tasks for the test to execute in a fixed order and
// returns their outcomes only to the owning reconciler.
type scriptedWorker struct {
	plane   DataPlane
	mutex   sync.Mutex
	tasks   []Task
	results []Result
}

// Submit implements Worker.
func (w *scriptedWorker) Submit(task Task) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.tasks = append(w.tasks, task)
}

// Completed implements Worker.
func (w *scriptedWorker) Completed(owner string) []Result {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	var mine, others []Result
	for _, result := range w.results {
		if result.Task.Owner == owner {
			mine = append(mine, result)
		} else {
			others = append(others, result)
		}
	}
	w.results = others
	return mine
}

// takeTask removes the first queued task for one owner and kind.
func (w *scriptedWorker) takeTask(t *testing.T, owner, kind string) Task {
	t.Helper()
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for index, task := range w.tasks {
		if task.Owner != owner || task.Kind != kind {
			continue
		}
		w.tasks = append(w.tasks[:index], w.tasks[index+1:]...)
		return task
	}
	t.Fatalf("no queued %s task for %s; queued tasks = %+v", kind, owner, w.tasks)
	return Task{}
}

// pendingTasks lists the tasks queued but not yet taken.
func (w *scriptedWorker) pendingTasks() []Task {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return append([]Task(nil), w.tasks...)
}

// run executes one queued task locally and queues its outcome.
func (w *scriptedWorker) run(t *testing.T, task Task) {
	t.Helper()
	result := (&LocalWorker{plane: w.plane}).execute(task)
	if result.Err != nil {
		t.Fatalf("execute %s task: %v", task.Kind, result.Err)
	}
	w.mutex.Lock()
	w.results = append(w.results, result)
	w.mutex.Unlock()
}

// reconcilePolicyRound runs one policy round without waiting for tasks.
func reconcilePolicyRound(t *testing.T, controller *Controller, namespace, name string) {
	t.Helper()
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: namespace, Name: name}); err != nil {
		t.Fatalf("reconcile policy %s: %v", name, err)
	}
}

// reconcileRestoreRound runs one restore round without waiting for tasks.
func reconcileRestoreRound(t *testing.T, controller *RestoreController, namespace, name string) {
	t.Helper()
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "RestoreJob", Namespace: namespace, Name: name}); err != nil {
		t.Fatalf("reconcile restore job %s: %v", name, err)
	}
}

// seedSourceObjects stores the source application, volume binding and claim a
// restore observes when the source still exists.
func seedSourceObjects(t *testing.T, store *fakeStore) {
	seedSourceObjectsWithClaim(t, store, "data")
}

// seedSourceObjectsWithClaim stores a source volume bound to the named claim
// and the claim object itself.
func seedSourceObjectsWithClaim(t *testing.T, store *fakeStore, claimName string) {
	t.Helper()
	store.putApplication("apps", "media", "alice", []string{"data"})
	putTyped(t, store, &v1beta1.Volume{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{"backup": "true", markers.ManagedBy: write.ManagedByValue}},
		Spec:       v1beta1.VolumeSpec{Owner: "alice", Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi"},
		Status:     v1beta1.VolumeStatus{BoundClaim: claimName},
	})
	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{"name": claimName, "namespace": "apps"},
	}})
}

// unreadableSourceStore makes reads of the source application, volume and
// claim fail while leaving every other store read working.
type unreadableSourceStore struct {
	*fakeStore
}

// GetResource implements Store.
func (s *unreadableSourceStore) GetResource(ctx context.Context, resource schema.GroupVersionResource, namespace, name string) (*unstructured.Unstructured, error) {
	if namespace == "apps" && (name == "media" || name == "data") {
		return nil, errors.New("source object unreadable")
	}
	return s.fakeStore.GetResource(ctx, resource, namespace, name)
}

// assertNoRestoreSideEffects proves a refused restore submitted no worker
// action, created no target object and wrote no target data.
func assertNoRestoreSideEffects(t *testing.T, store *fakeStore, worker *trackingWorker, plane *countingPlane, dataRoot, namespace, target string, tasksBefore, copiesBefore int, keysBefore, treeBefore []string) {
	t.Helper()
	if tasks := worker.submittedTasks(); len(tasks) != tasksBefore {
		t.Fatalf("a refused restore dispatched %d worker task(s): %+v", len(tasks)-tasksBefore, tasks[tasksBefore:])
	}
	if _, copies := plane.counts(); copies != copiesBefore {
		t.Fatalf("a refused restore copied %d time(s), want %d", copies-copiesBefore, copiesBefore)
	}
	if keysAfter := store.keys(); !reflect.DeepEqual(keysAfter, keysBefore) {
		t.Fatalf("a refused restore changed stored objects: before %v, after %v", keysBefore, keysAfter)
	}
	for _, targetObject := range []struct{ kind, name string }{
		{"Application", target},
		{"Volume", target + "-data"},
		{"PersistentVolumeClaim", target + "-data"},
	} {
		if _, err := store.lookup(targetObject.kind, namespace, targetObject.name); err == nil {
			t.Fatalf("a refused restore created %s %s/%s", targetObject.kind, namespace, targetObject.name)
		}
	}
	if _, err := os.Stat(filepath.Join(dataRoot, namespace, target+"-data")); !os.IsNotExist(err) {
		t.Fatalf("a refused restore wrote target data for %s: %v", target, err)
	}
	if treeAfter := treeSnapshot(t, dataRoot); !reflect.DeepEqual(treeAfter, treeBefore) {
		t.Fatalf("a refused restore changed the data root: before %v, after %v", treeBefore, treeAfter)
	}
}

// treeSnapshot lists every path below one root so a case can assert the data
// tree did not change.
func treeSnapshot(t *testing.T, root string) []string {
	t.Helper()
	var paths []string
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if relative != "." {
			paths = append(paths, relative)
		}
		return nil
	}); err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	sort.Strings(paths)
	return paths
}
