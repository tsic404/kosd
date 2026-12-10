package backup

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// TestBackupPolicyReconcile__RejectsTargetInSourceFailureDomain pins
// BACKUP-TC-70: a target on the failure domain the source volume lives in is
// refused as SameFailureDomain, records no run, materializes no schedule, and
// the refusal says a same-domain copy is a snapshot, not a backup.
func TestBackupPolicyReconcile__RejectsTargetInSourceFailureDomain(t *testing.T) {
	store := newFakeStore()
	plane := DirDataPlane{Root: t.TempDir()}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")

	policy := &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: types.UID("uid-nightly")},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyCrash,
			Target:      v1beta1.BackupTarget{Path: target, FailureDomain: "node:node-a"},
		},
	}
	putTyped(t, store, policy)
	volume := &v1beta1.Volume{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{"backup": "true", "managed-by": write.ManagedByValue}},
		Spec:       v1beta1.VolumeSpec{Owner: "alice", Mobility: v1beta1.VolumeMobilityNodeLocal, Capacity: "1Gi"},
		Status:     v1beta1.VolumeStatus{BoundClaim: "data"},
	}
	putTyped(t, store, volume)
	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"volumeName": "pv-data"},
	}})
	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pv-data"},
		"spec": map[string]any{"nodeAffinity": map[string]any{"required": map[string]any{
			"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{map[string]any{
				"key": "kubernetes.io/hostname", "operator": "In", "values": []any{"node-a"},
			}}}},
		}}},
	}})

	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	result, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "nightly"})
	if err != nil {
		t.Fatalf("reconcile the policy: %v", err)
	}
	if result.RequeueAfter != pendingResync {
		t.Fatalf("requeue = %s, want the blocked resync %s", result.RequeueAfter, pendingResync)
	}

	stored := store.storedPolicy(t, "apps", "nightly")
	blocked, found := conditionNamed(stored.Status.Conditions, api.ConditionReconciled)
	if !found {
		t.Fatalf("the policy carries no %s condition: %+v", api.ConditionReconciled, stored.Status.Conditions)
	}
	if blocked.Status != metav1.ConditionFalse || blocked.Reason != ConditionSameFailureDomain {
		t.Fatalf("Reconciled = %s/%s, want False/%s", blocked.Status, blocked.Reason, ConditionSameFailureDomain)
	}
	for _, want := range []string{"node:node-a", "快照", "不是备份"} {
		if !strings.Contains(blocked.Message, want) {
			t.Fatalf("refusal %q does not say %q", blocked.Message, want)
		}
	}
	if stored.Status.LastBackup != nil || stored.Status.Running != nil || stored.Status.NextRunTime != nil {
		t.Fatalf("a refused policy records work: %+v", stored.Status)
	}
	if stored.Status.Phase != PhasePending || stored.Status.Health.State != v1beta1.HealthStateUnavailable {
		t.Fatalf("blocked status = %s/%s", stored.Status.Phase, stored.Status.Health.State)
	}
	if _, err := store.lookup("CronJob", "apps", "nightly"); !apierrors.IsNotFound(err) {
		t.Fatalf("a refused policy materialized its schedule CronJob (err = %v)", err)
	}
}

// TestBackupPolicyReconcile__RunsOnlyAfterTheScheduledInstant pins the schedule
// decision of BACKUP-TC-69: the policy materializes its CronJob but takes no run
// before the cluster's cron controller records an instant, then answers that
// instant with a run whose baseline carries the four items.
func TestBackupPolicyReconcile__RunsOnlyAfterTheScheduledInstant(t *testing.T) {
	store, worker, controller, _, target, instant := seedDrillBackup(t, false)

	reconcilePolicy(t, controller, worker, "apps", "nightly")
	cronJob, err := store.lookup("CronJob", "apps", "nightly")
	if err != nil {
		t.Fatalf("the schedule CronJob was not created: %v", err)
	}
	if schedule, _, _ := unstructured.NestedString(cronJob.Object, "spec", "schedule"); schedule != "0 3 * * *" {
		t.Fatalf("CronJob schedule = %q, want the policy's schedule", schedule)
	}
	stored := store.storedPolicy(t, "apps", "nightly")
	if stored.Status.LastBackup != nil {
		t.Fatalf("a run happened before the schedule triggered one: %+v", stored.Status.LastBackup)
	}

	// A round that observes no new instant owes no run.
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	if stored = store.storedPolicy(t, "apps", "nightly"); stored.Status.LastBackup != nil {
		t.Fatalf("a run happened without a scheduled instant: %+v", stored.Status.LastBackup)
	}

	store.scheduleCronJob(t, "apps", "nightly", instant)
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	if stored.Status.Running == nil || stored.Status.Running.Kind != TaskCapture {
		t.Fatalf("the scheduled instant did not start a capture: %+v", stored.Status.Running)
	}

	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored = store.storedPolicy(t, "apps", "nightly")
	record := stored.Status.LastBackup
	if record == nil || !record.Succeeded {
		t.Fatalf("the backup did not succeed: %+v", record)
	}
	if record.ScheduledAt == nil || !record.ScheduledAt.Time.Equal(instant) {
		t.Fatalf("scheduledAt = %v, want %s", record.ScheduledAt, instant)
	}
	if !withinDirectory(target, record.Path) {
		t.Fatalf("run %q is not below the policy's target %q", record.Path, target)
	}
	baseline := record.Baseline
	if baseline == nil {
		t.Fatal("the run recorded no baseline")
	}
	if baseline.Files != 2 {
		t.Fatalf("baseline files = %d, want the two seeded files", baseline.Files)
	}
	if baseline.Bytes == 0 || baseline.Checksum == "" || baseline.Engines != "sqlite" {
		t.Fatalf("baseline items = bytes %d/checksum %q/engines %q", baseline.Bytes, baseline.Checksum, baseline.Engines)
	}
	if len(baseline.Tables) != 1 || baseline.Tables[0].Name != "users" || baseline.Tables[0].Rows != 2 {
		t.Fatalf("baseline tables = %+v, want users with two rows", baseline.Tables)
	}
	manifest, err := ReadManifest(record.Path)
	if err != nil {
		t.Fatalf("read the run manifest: %v", err)
	}
	if manifest.Baseline.Checksum != baseline.Checksum || len(manifest.Volumes) != 1 || manifest.Volumes[0].Name != "data" {
		t.Fatalf("manifest = %+v, want the run's baseline and covered volume", manifest)
	}
}

// seedDrillBackup seeds one drill-enabled policy over a volume holding a file
// and a SQLite table, and returns the controller and the first scheduled
// instant.
func seedDrillBackup(t *testing.T, drill bool) (*fakeStore, *LocalWorker, *Controller, *DirDataPlane, string, time.Time) {
	t.Helper()
	store := newFakeStore()
	dataRoot := t.TempDir()
	plane := &DirDataPlane{Root: dataRoot}
	worker := NewLocalWorker(plane)
	target := filepath.Join(t.TempDir(), "backups")

	policy := &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: types.UID("uid-nightly")},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyCrash,
			Target:      v1beta1.BackupTarget{Path: target, FailureDomain: "node:node-b"},
			Drill:       v1beta1.BackupDrill{Enabled: drill},
		},
	}
	putTyped(t, store, policy)
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	seedFile(t, filepath.Join(dataRoot, "apps", "data", "note.txt"), "hello")
	seedDatabase(t, filepath.Join(dataRoot, "apps", "data", "app.db"),
		"CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
		"INSERT INTO users (id, name) VALUES (1, 'ada'), (2, 'grace')")
	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	return store, worker, controller, plane, target, time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
}

// putTyped stores one typed kernel object.
func putTyped(t *testing.T, store *fakeStore, object any) {
	t.Helper()
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(object)
	if err != nil {
		t.Fatalf("encode %T: %v", object, err)
	}
	store.put(&unstructured.Unstructured{Object: document})
}

// conditionNamed returns the condition of one type.
func conditionNamed(conditions []metav1.Condition, conditionType string) (metav1.Condition, bool) {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition, true
		}
	}
	return metav1.Condition{}, false
}

// TestBackupPolicyReconcile__FailsWhenAHookBackupHasNoHook pins BACKUP-TC-69's
// hook consistency: a covered application whose definition declares no backup
// hook makes the run fail with a readable reason; the policy never silently
// falls back to a weaker consistency level.
func TestBackupPolicyReconcile__FailsWhenAHookBackupHasNoHook(t *testing.T) {
	store := newFakeStore()
	worker := NewLocalWorker(DirDataPlane{Root: t.TempDir()})
	target := filepath.Join(t.TempDir(), "backups")

	putTyped(t, store, &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: types.UID("uid-nightly")},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyHook,
			Target:      v1beta1.BackupTarget{Path: target, FailureDomain: "node:node-b"},
		},
	})
	putTyped(t, store, &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "media"},
	})
	putTyped(t, store, &v1beta1.Application{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Application"},
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", Labels: map[string]string{"backup": "true"}},
		Spec: v1beta1.ApplicationSpec{
			Owner: "alice", Namespace: "apps", DefinitionRef: "media", Volumes: []string{"data"},
		},
	})
	store.putVolume("apps", "data", "alice")

	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	reconcilePolicy(t, controller, worker, "apps", "nightly")
	instant := time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	store.scheduleCronJob(t, "apps", "nightly", instant)
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	stored := store.storedPolicy(t, "apps", "nightly")
	record := stored.Status.LastBackup
	if record == nil || record.Succeeded {
		t.Fatalf("a hook backup without a hook did not fail: %+v", record)
	}
	if !strings.Contains(record.Reason, "未声明备份钩子") {
		t.Fatalf("failure reason %q does not name the missing hook", record.Reason)
	}
	if stored.Status.Running != nil {
		t.Fatalf("a failed hook left an action in flight: %+v", stored.Status.Running)
	}
	if stored.Status.Phase != PhaseFailed || stored.Status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("status = %s/%s, want a failed run", stored.Status.Phase, stored.Status.Health.State)
	}
	if condition, found := conditionNamed(stored.Status.Conditions, ConditionBackupFailed); !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("%s condition = %+v (found %t)", ConditionBackupFailed, condition, found)
	}
}

// TestBackupPolicyReconcile__ReportsAFailedScheduleJob pins the trigger
// decision of BACKUP-TC-69: a schedule job that failed is reported on the
// policy instead of the policy reporting itself healthy.
func TestBackupPolicyReconcile__ReportsAFailedScheduleJob(t *testing.T) {
	store, worker, controller, _, _, _ := seedDrillBackup(t, false)
	reconcilePolicy(t, controller, worker, "apps", "nightly")

	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name": "nightly-trigger", "namespace": "apps",
			"labels":            map[string]any{PolicyLabel: scheduleLabelValue("nightly")},
			"creationTimestamp": "2026-10-31T03:00:00Z",
		},
		"status": map[string]any{"conditions": []any{map[string]any{
			"type": "Failed", "status": "True", "message": "container exited 1",
		}}},
	}})

	reconcilePolicy(t, controller, worker, "apps", "nightly")
	stored := store.storedPolicy(t, "apps", "nightly")
	condition, found := conditionNamed(stored.Status.Conditions, ConditionScheduleJobFailed)
	if !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("%s condition = %+v (found %t), want True", ConditionScheduleJobFailed, condition, found)
	}
	if !strings.Contains(condition.Message, "nightly-trigger") || !strings.Contains(condition.Message, "container exited 1") {
		t.Fatalf("condition message %q does not name the failed job", condition.Message)
	}
	if stored.Status.LastBackup != nil {
		t.Fatalf("a failed trigger recorded a run: %+v", stored.Status.LastBackup)
	}
}
