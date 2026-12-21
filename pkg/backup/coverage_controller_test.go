package backup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// faultStore wraps the in-memory store and injects one read, write or apply
// fault at a time.
type faultStore struct {
	*fakeStore
	getErr              error
	getResourceErr      error
	listErr             error
	applyStatusErr      error
	applyDownstreamErr  error
	deleteDownstreamErr error
}

// Get implements Store.
func (s *faultStore) Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.fakeStore.Get(ctx, ref)
}

// List implements Store.
func (s *faultStore) List(ctx context.Context, resource schema.GroupVersionResource, namespace, selector string) ([]unstructured.Unstructured, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.fakeStore.List(ctx, resource, namespace, selector)
}

// GetResource implements Store.
func (s *faultStore) GetResource(ctx context.Context, resource schema.GroupVersionResource, namespace, name string) (*unstructured.Unstructured, error) {
	if s.getResourceErr != nil {
		return nil, s.getResourceErr
	}
	return s.fakeStore.GetResource(ctx, resource, namespace, name)
}

// ApplyStatus implements Store.
func (s *faultStore) ApplyStatus(ctx context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if s.applyStatusErr != nil {
		return nil, s.applyStatusErr
	}
	return s.fakeStore.ApplyStatus(ctx, document)
}

// ApplyDownstream implements Store.
func (s *faultStore) ApplyDownstream(ctx context.Context, namespace string, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if s.applyDownstreamErr != nil {
		return nil, s.applyDownstreamErr
	}
	return s.fakeStore.ApplyDownstream(ctx, namespace, document)
}

// DeleteDownstream implements Store.
func (s *faultStore) DeleteDownstream(ctx context.Context, namespace string, ref write.Ref) error {
	if s.deleteDownstreamErr != nil {
		return s.deleteDownstreamErr
	}
	return s.fakeStore.DeleteDownstream(ctx, namespace, ref)
}

// queuedWorker serves the results a case queues and records the tasks it
// receives.
type queuedWorker struct {
	results []Result
	tasks   []Task
}

// Submit implements Worker.
func (w *queuedWorker) Submit(task Task) { w.tasks = append(w.tasks, task) }

// Completed implements Worker.
func (w *queuedWorker) Completed(string) []Result {
	results := w.results
	w.results = nil
	return results
}

// policyForCase builds one policy whose selector, schedule and target are the
// values the case exercises.
func policyForCase(selector, schedule string, consistency v1beta1.BackupConsistency, target v1beta1.BackupTarget, keep int32) *v1beta1.BackupPolicy {
	return &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: types.UID("uid-nightly")},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: selector, Schedule: schedule,
			Consistency: consistency, Target: target, Retention: v1beta1.BackupRetention{Keep: keep},
		},
	}
}

// Traceability: C-41 — every malformed policy shape is reported with a
// readable problem instead of being scheduled.
func TestValidatePolicy__ReportsEveryMalformedShape(t *testing.T) {
	now := time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	valid := v1beta1.BackupPolicySpec{
		Selector: "backup=true", Schedule: "0 3 * * *",
		Consistency: v1beta1.BackupConsistencyCrash,
		Target:      v1beta1.BackupTarget{Path: "/backups"},
	}
	if _, _, problem := validatePolicy(valid, "", now); problem != "" {
		t.Fatalf("valid policy reported %q", problem)
	}
	cases := []struct {
		name          string
		spec          v1beta1.BackupPolicySpec
		defaultTarget string
		want          string
	}{
		{"empty selector", v1beta1.BackupPolicySpec{Selector: " ", Schedule: valid.Schedule, Consistency: valid.Consistency, Target: valid.Target}, "", "selector"},
		{"invalid selector", v1beta1.BackupPolicySpec{Selector: "=bad", Schedule: valid.Schedule, Consistency: valid.Consistency, Target: valid.Target}, "", "selector"},
		{"invalid schedule", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: "0 3 * *", Consistency: valid.Consistency, Target: valid.Target}, "", "schedule"},
		{"never matching schedule", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: "0 0 31 2 *", Consistency: valid.Consistency, Target: valid.Target}, "", "不会运行"},
		{"empty consistency", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: valid.Schedule, Target: valid.Target}, "", "consistency"},
		{"unknown consistency", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: valid.Schedule, Consistency: "eventual", Target: valid.Target}, "", "不是崩溃一致"},
		{"no target", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: valid.Schedule, Consistency: valid.Consistency}, "", "target.path"},
		{"malformed failure domain", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: valid.Schedule, Consistency: valid.Consistency, Target: v1beta1.BackupTarget{Path: "/backups", FailureDomain: "node:"}}, "", "failureDomain"},
		{"negative retention", v1beta1.BackupPolicySpec{Selector: valid.Selector, Schedule: valid.Schedule, Consistency: valid.Consistency, Target: valid.Target, Retention: v1beta1.BackupRetention{Keep: -1}}, "", "retention"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if _, _, problem := validatePolicy(test.spec, test.defaultTarget, now); !strings.Contains(problem, test.want) {
				t.Fatalf("problem = %q, want it to contain %q", problem, test.want)
			}
		})
	}
	if _, _, problem := validatePolicy(valid, "", now); problem != "" {
		t.Fatalf("a policy with a declared target reported %q", problem)
	}
}

// Traceability: C-41 — a failure domain names the source and storage sides the
// backup must differ from.
func TestValidateFailureDomain__AcceptsOnlyTheSourceForm(t *testing.T) {
	cases := []struct{ value, want string }{
		{"", ""},
		{"  ", ""},
		{"node:node-a", ""},
		{"storage:fast", ""},
		{"node:", "必须形如"},
		{"storage: ", "必须形如"},
		{"zone:a", "必须形如"},
	}
	for _, test := range cases {
		if got := validateFailureDomain(test.value); (test.want == "" && got != "") || (test.want != "" && !strings.Contains(got, test.want)) {
			t.Fatalf("validateFailureDomain(%q) = %q, want %q", test.value, got, test.want)
		}
	}
}

// Traceability: C-17/C-41 — the schedule image must be digest pinned.
func TestValidateWorkerImage__RequiresADigestPinnedReference(t *testing.T) {
	digest := strings.Repeat("a", 64)
	cases := []struct{ image, want string }{
		{"", "未配置"},
		{"example.test/kos-backup:latest", "摘要"},
		{"example.test/kos-backup@sha256:" + "abc", "64"},
		{"example.test/kos-backup@sha256:" + strings.Repeat("z", 64), "64"},
		{"example.test/kos-backup@sha256:" + digest, ""},
	}
	for _, test := range cases {
		if got := validateWorkerImage(test.image); !strings.Contains(got, test.want) && !(test.want == "" && got == "") {
			t.Fatalf("validateWorkerImage(%q) = %q, want %q", test.image, got, test.want)
		}
	}
}

// Traceability: C-41 — a policy writes where it declares and otherwise uses
// the deployment's reserved disk.
func TestPolicyTarget__PrefersTheDeclaredPathAndFallsBack(t *testing.T) {
	if got := policyTarget(policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/declared"}, 0), "/default"); got != "/declared" {
		t.Fatalf("declared target = %q", got)
	}
	if got := policyTarget(policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{}, 0), "/default"); got != "/default" {
		t.Fatalf("default target = %q", got)
	}
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{DefaultTarget: "/default"})
	if got := controller.targetPath(policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{}, 0)); got != "/default" {
		t.Fatalf("controller target = %q", got)
	}
}

// Traceability: C-41 — a long policy name keeps a valid label prefix; a name
// whose prefix carries only separators falls back to a fixed word.
func TestScheduleLabelValue__TrimsPunctuationAndFallsBack(t *testing.T) {
	if value := scheduleLabelValue("nightly"); value != "nightly" {
		t.Fatalf("short name = %q", value)
	}
	separators := strings.Repeat("-", 70)
	if value := scheduleLabelValue(separators); !strings.HasPrefix(value, "policy-") {
		t.Fatalf("separator-only name produced %q", value)
	}
	if value := scheduleLabelValue(strings.Repeat(".", 70)); !strings.HasPrefix(value, "policy-") {
		t.Fatalf("a punctuation-only prefix produced %q", value)
	}
}

// Traceability: C-06 — a task scope is the sorted volume set, and a run
// directory names its scheduled instant.
func TestTaskScopeAndRunDirectory__NameTheStableIdentities(t *testing.T) {
	if got := taskScope([]string{"b", "a"}); got != "a,b" {
		t.Fatalf("scope = %q", got)
	}
	volumes := []v1beta1.Volume{{ObjectMeta: metav1.ObjectMeta{Name: "data"}}, {ObjectMeta: metav1.ObjectMeta{Name: "logs"}}}
	if got := volumeNames(volumes); len(got) != 2 || got[0] != "data" {
		t.Fatalf("volume names = %v", got)
	}
	if got := snapshotNames([]Snapshot{{Name: "logs"}, {Name: "data"}}); len(got) != 2 {
		t.Fatalf("snapshot names = %v", got)
	}
	scheduled := time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	if got := runDirectory("/backups", "apps", "nightly", scheduled); got != "/backups/apps/nightly/20261031T030000Z" {
		t.Fatalf("run directory = %q", got)
	}
}

// Traceability: C-41 — pruning keeps the retained readable backups, removes a
// partial run that has no manifest unless an action still needs it, ignores
// files and treats a missing directory as nothing to prune.
func TestPruneRuns__KeepsTheNewestRunDirectories(t *testing.T) {
	target := t.TempDir()
	directory := filepath.Join(target, "apps", "nightly")
	for _, name := range []string{"20261029T030000Z", "20261030T030000Z", "20261031T030000Z"} {
		run := filepath.Join(directory, name)
		if err := os.MkdirAll(run, 0o700); err != nil {
			t.Fatalf("create run %s: %v", name, err)
		}
		if err := WriteManifest(run, Manifest{Policy: "nightly", Namespace: "apps"}); err != nil {
			t.Fatalf("write manifest for %s: %v", name, err)
		}
	}
	partial := filepath.Join(directory, "20261101T030000Z")
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatalf("create partial run: %v", err)
	}
	if err := os.WriteFile(filepath.Join(directory, "README"), []byte("x"), 0o600); err != nil {
		t.Fatalf("write a plain file: %v", err)
	}
	retain := map[string]bool{
		filepath.Join(directory, "20261030T030000Z"): true,
		filepath.Join(directory, "20261031T030000Z"): true,
	}
	if err := pruneRuns(target, "apps", "nightly", retain, nil); err != nil {
		t.Fatalf("prune: %v", err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatalf("read runs: %v", err)
	}
	var runs []string
	for _, entry := range entries {
		if entry.IsDir() {
			runs = append(runs, entry.Name())
		}
	}
	if len(runs) != 2 || runs[0] != "20261030T030000Z" {
		t.Fatalf("remaining runs = %v", runs)
	}
	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Fatalf("a partial run without a manifest still exists: %v", err)
	}
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatalf("recreate partial run: %v", err)
	}
	retain[partial] = true
	if err := pruneRuns(target, "apps", "nightly", retain, nil); err != nil {
		t.Fatalf("prune with a retained incomplete run: %v", err)
	}
	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Fatalf("a retained run without a manifest still exists: %v", err)
	}
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatalf("recreate the needed run: %v", err)
	}
	if err := pruneRuns(target, "apps", "nightly", retain, func(run string) bool { return run == partial }); err != nil {
		t.Fatalf("prune while an action needs the run: %v", err)
	}
	if _, err := os.Stat(partial); err != nil {
		t.Fatalf("an in-flight run was removed: %v", err)
	}
	if err := pruneRuns(target, "apps", "absent", nil, nil); err != nil {
		t.Fatalf("a missing policy directory reported %v", err)
	}
	file := filepath.Join(target, "apps", "nightly", "README")
	if err := pruneRuns(file, ".", ".", nil, nil); err == nil {
		// The path is a file, so reading it as a policy directory must fail.
		t.Fatal("a policy directory that is a file reported no error")
	}
}

// Traceability: C-41 — one volume's failure domain comes from its node, its
// claim's persistent volume, or the storage driver.
func TestFailureDomainOf__ResolvesNodeClaimAndDriver(t *testing.T) {
	store := newFakeStore()
	claim := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{"name": "data", "namespace": "apps"},
		"spec":     map[string]any{"volumeName": "pv-data"},
	}}
	pinned := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolume",
		"metadata": map[string]any{"name": "pv-data"},
		"spec": map[string]any{"nodeAffinity": map[string]any{"required": map[string]any{
			"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{map[string]any{
				"key": hostnameLabel, "operator": "In", "values": []any{"node-b"},
			}}}},
		}}},
	}}
	store.put(claim)
	store.put(pinned)

	controller := NewController(store, &queuedWorker{}, Options{})
	nodeVolume := v1beta1.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"},
		Status:     v1beta1.VolumeStatus{Node: "node-a"},
	}
	if domain, known, err := controller.failureDomainOf(context.Background(), nodeVolume); err != nil || !known || domain != "node:node-a" {
		t.Fatalf("node domain = %q/%t/%v", domain, known, err)
	}
	boundVolume := v1beta1.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "apps"},
		Status:     v1beta1.VolumeStatus{BoundClaim: "data"},
	}
	if domain, known, err := controller.failureDomainOf(context.Background(), boundVolume); err != nil || !known || domain != "node:node-b" {
		t.Fatalf("claim domain = %q/%t/%v", domain, known, err)
	}
	if domain, known, err := controller.failureDomainOf(context.Background(), v1beta1.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "absent", Namespace: "apps"},
	}); err != nil || known || domain != "" {
		t.Fatalf("missing claim = %q/%t/%v", domain, known, err)
	}

	driverVolume := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{"name": "logs", "namespace": "apps"},
		"spec":     map[string]any{"volumeName": "pv-logs"},
	}}
	driverPV := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolume",
		"metadata": map[string]any{"name": "pv-logs"},
		"spec":     map[string]any{"csi": map[string]any{"driver": "fast-storage"}},
	}}
	store.put(driverVolume)
	store.put(driverPV)
	driver := v1beta1.Volume{ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "apps"}}
	if domain, known, err := controller.failureDomainOf(context.Background(), driver); err != nil || !known || domain != "storage:fast-storage" {
		t.Fatalf("driver domain = %q/%t/%v", domain, known, err)
	}

	unbound := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{"name": "loose", "namespace": "apps"},
		"spec":     map[string]any{},
	}}
	store.put(unbound)
	if domain, known, _ := controller.failureDomainOf(context.Background(), v1beta1.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "loose", Namespace: "apps"},
	}); known || domain != "" {
		t.Fatalf("an unbound claim resolved %q/%t", domain, known)
	}

	failing := &faultStore{fakeStore: newFakeStore(), getResourceErr: errors.New("read failed")}
	if _, _, err := NewController(failing, &queuedWorker{}, Options{}).failureDomainOf(context.Background(), driver); err == nil {
		t.Fatal("a read failure reported no error")
	}
}

// Traceability: C-38 — a persistent volume pinned to a node resolves that node;
// every other shape resolves none.
func TestNodeAffinityOf__SkipsMalformedTermsAndExpressions(t *testing.T) {
	pinned := func(terms []any) string {
		return nodeAffinityOf(&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
			"nodeAffinity": map[string]any{"required": map[string]any{"nodeSelectorTerms": terms}},
		}}})
	}
	cases := []struct {
		name  string
		terms []any
		want  string
	}{
		{"pinned", []any{map[string]any{"matchExpressions": []any{
			map[string]any{"key": hostnameLabel, "operator": "In", "values": []any{"node-a"}},
		}}}, "node-a"},
		{"malformed term", []any{"x"}, ""},
		{"no expressions", []any{map[string]any{}}, ""},
		{"malformed expression", []any{map[string]any{"matchExpressions": []any{"x"}}}, ""},
		{"other key", []any{map[string]any{"matchExpressions": []any{
			map[string]any{"key": "other", "operator": "In", "values": []any{"node-a"}},
		}}}, ""},
		{"other operator", []any{map[string]any{"matchExpressions": []any{
			map[string]any{"key": hostnameLabel, "operator": "NotIn", "values": []any{"node-a"}},
		}}}, ""},
		{"empty values", []any{map[string]any{"matchExpressions": []any{
			map[string]any{"key": hostnameLabel, "operator": "In", "values": []any{}},
		}}}, ""},
		{"non-string value", []any{map[string]any{"matchExpressions": []any{
			map[string]any{"key": hostnameLabel, "operator": "In", "values": []any{int64(1)}},
		}}}, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := pinned(test.terms); got != test.want {
				t.Fatalf("node affinity = %q, want %q", got, test.want)
			}
		})
	}
	if got := nodeAffinityOf(&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
		"nodeAffinity": "malformed",
	}}}); got != "" {
		t.Fatalf("a malformed affinity resolved %q", got)
	}
}

// Traceability: C-04/C-41 — a schedule instant is due only when it is newer
// than the recorded run.
func TestDueRun__AnswersOnlyANewerScheduleInstant(t *testing.T) {
	store := newFakeStore()
	controller := NewController(store, &queuedWorker{}, Options{})
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0)
	status := &v1beta1.BackupPolicyStatus{}

	if scheduled, err := controller.dueRun(context.Background(), policy, status); err != nil || scheduled != nil {
		t.Fatalf("a missing CronJob answered %v/%v", scheduled, err)
	}

	cronJob := &batchv1.CronJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps"},
	}
	putTyped(t, store, cronJob)
	if scheduled, err := controller.dueRun(context.Background(), policy, status); err != nil || scheduled != nil {
		t.Fatalf("a CronJob without an instant answered %v/%v", scheduled, err)
	}

	instant := time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	cronJob.Status.LastScheduleTime = &metav1.Time{Time: instant}
	putTyped(t, store, cronJob)
	status.LastBackup = &v1beta1.BackupRecord{ScheduledAt: &metav1.Time{Time: instant}}
	if scheduled, err := controller.dueRun(context.Background(), policy, status); err != nil || scheduled != nil {
		t.Fatalf("an already-run instant answered %v/%v", scheduled, err)
	}

	status.LastBackup = &v1beta1.BackupRecord{ScheduledAt: &metav1.Time{Time: instant.Add(-time.Hour)}}
	scheduled, err := controller.dueRun(context.Background(), policy, status)
	if err != nil || scheduled == nil || !scheduled.Equal(instant) {
		t.Fatalf("a new instant answered %v/%v", scheduled, err)
	}

	corrupt := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{"name": "nightly", "namespace": "apps"},
		"status":   map[string]any{"lastScheduleTime": "not-a-time"},
	}}
	store.put(corrupt)
	if _, err := controller.dueRun(context.Background(), policy, status); err == nil {
		t.Fatal("an undecodable CronJob reported no error")
	}
}

// Traceability: C-04/C-41 — a failed schedule job is reported, so a trigger
// that never ran does not read as healthy.
func TestFailedScheduleJob__ReportsTheNewestFailure(t *testing.T) {
	store := newFakeStore()
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0)
	if failure, err := failedScheduleJob(context.Background(), store, policy); err != nil || failure != "" {
		t.Fatalf("no job reported %q/%v", failure, err)
	}

	failed := &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly-1", Namespace: "apps", CreationTimestamp: metav1.Unix(200, 0), Labels: map[string]string{PolicyLabel: scheduleLabelValue("nightly")}},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "backoff limit exceeded",
		}}},
	}
	counted := &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly-0", Namespace: "apps", CreationTimestamp: metav1.Unix(100, 0), Labels: map[string]string{PolicyLabel: scheduleLabelValue("nightly")}},
		Status:     batchv1.JobStatus{Failed: 2},
	}
	putTyped(t, store, failed)
	putTyped(t, store, counted)
	failure, err := failedScheduleJob(context.Background(), store, policy)
	if err != nil || !strings.Contains(failure, "成败") && !strings.Contains(failure, "失败") {
		t.Fatalf("failure = %q/%v", failure, err)
	}
	if !strings.Contains(failure, "backoff limit exceeded") {
		t.Fatalf("failure %q does not carry the condition message", failure)
	}

	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": "corrupt", "namespace": "apps"},
		"status":   "not-a-status",
	}})
	failure, err = failedScheduleJob(context.Background(), store, policy)
	if err != nil || !strings.Contains(failure, "backoff limit") {
		t.Fatalf("an undecodable job changed the answer to %q/%v", failure, err)
	}

	failing := &faultStore{fakeStore: newFakeStore(), listErr: errors.New("list failed")}
	if _, err := failedScheduleJob(context.Background(), failing, policy); err == nil {
		t.Fatal("a list failure reported no error")
	}

	clean := newFakeStore()
	healthy := &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly-2", Namespace: "apps", Labels: map[string]string{PolicyLabel: scheduleLabelValue("nightly")}},
	}
	putTyped(t, clean, healthy)
	if failure, err := failedScheduleJob(context.Background(), clean, policy); err != nil || failure != "" {
		t.Fatalf("a successful job reported %q/%v", failure, err)
	}
}

// Traceability: C-06 — a task carries the recorded identity and the objects the
// action touches; an unknown kind is refused.
func TestTaskFor__BuildsEachWorkerTaskAndRejectsUnknownKind(t *testing.T) {
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{})
	run := t.TempDir()
	if err := WriteManifest(run, Manifest{Policy: "nightly", Namespace: "apps", Volumes: []Snapshot{{Name: "data"}}}); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	capture, err := controller.taskFor("uid", v1beta1.Running{Kind: TaskCapture, Run: run, Sequence: 1, Scope: "data"}, []v1beta1.Volume{
		{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}},
	})
	if err != nil || len(capture.Sources) != 1 || capture.Sources[0].Volume != "data" {
		t.Fatalf("capture task = %+v/%v", capture, err)
	}
	copyTask, err := controller.taskFor("uid", v1beta1.Running{Kind: TaskCopy, Run: run, Sequence: 1, Scope: "data"}, nil)
	if err != nil || len(copyTask.Copies) != 1 || copyTask.Copies[0].Recorded != "data" {
		t.Fatalf("copy task = %+v/%v", copyTask, err)
	}
	measure, err := controller.taskFor("uid", v1beta1.Running{Kind: TaskMeasure, Run: run, Sequence: 1, Scope: "data"}, nil)
	if err != nil || len(measure.Directories) != 1 || measure.Directories[0].Path == "" {
		t.Fatalf("measure task = %+v/%v", measure, err)
	}
	if _, err := controller.taskFor("uid", v1beta1.Running{Kind: "unknown"}, nil); err == nil {
		t.Fatal("an unknown task kind was accepted")
	}
	if _, err := controller.taskFor("uid", v1beta1.Running{Kind: TaskCopy, Run: filepath.Join(t.TempDir(), "absent")}, nil); err == nil {
		t.Fatal("a copy without a manifest was accepted")
	}
}

// Traceability: C-42 — an action that cannot be handed off is settled, so it
// never stays in flight forever.
func TestSettleTaskFailure__SettlesACaptureAndADrill(t *testing.T) {
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{})
	started := metav1.NewTime(time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC))
	status := &v1beta1.BackupPolicyStatus{}
	controller.settleTaskFailure(status, v1beta1.Running{
		Kind: TaskCapture, Run: "/run", ScheduledAt: nil, StartedAt: &started,
	}, errors.New("worker unavailable"))
	if status.LastBackup == nil || status.LastBackup.Succeeded || status.Running != nil {
		t.Fatalf("status after a capture failure = %+v", status)
	}
	if status.LastBackup.StartedAt == nil {
		t.Fatal("the recorded start time was dropped")
	}

	scheduled := v1beta1.Running{Kind: TaskCapture, Run: "/run", ScheduledAt: &started}
	other := &v1beta1.BackupPolicyStatus{}
	controller.settleTaskFailure(other, scheduled, errors.New("worker unavailable"))
	if other.LastBackup == nil || other.Running != nil {
		t.Fatalf("status with a scheduled capture = %+v", other)
	}

	drillStatus := &v1beta1.BackupPolicyStatus{LastDrill: &v1beta1.DrillRecord{Run: "/run"}}
	controller.settleTaskFailure(drillStatus, v1beta1.Running{Kind: TaskCopy, Run: "/run"}, errors.New("worker unavailable"))
	if drillStatus.LastDrill.Phase != v1beta1.DrillPhaseFailed || drillStatus.Running != nil {
		t.Fatalf("status after a drill failure = %+v", drillStatus)
	}

	noDrill := &v1beta1.BackupPolicyStatus{}
	controller.settleTaskFailure(noDrill, v1beta1.Running{Kind: TaskCopy, Run: "/run"}, errors.New("worker unavailable"))
	if noDrill.Running != nil {
		t.Fatal("a drillless failure left the action in flight")
	}
}

// Traceability: C-32/C-41 — an application hook run reads the definition, the
// hook and its exit status; a missing piece fails the whole run.
func TestRunHooks__ReportsMissingDefinitionHookAndExitStatus(t *testing.T) {
	store := newFakeStore()
	controller := NewController(store, &queuedWorker{}, Options{})

	noDefinition := []v1beta1.Application{{ObjectMeta: metav1.ObjectMeta{Name: "media"},
		Spec: v1beta1.ApplicationSpec{DefinitionRef: "absent"}}}
	failure, err := controller.runHooks(context.Background(), noDefinition)
	if err != nil || !strings.Contains(failure, "不存在") {
		t.Fatalf("missing definition = %q/%v", failure, err)
	}

	putTyped(t, store, &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "nohook"},
		Spec:       v1beta1.ApplicationDefinitionSpec{},
	})
	application := []v1beta1.Application{{ObjectMeta: metav1.ObjectMeta{Name: "media"},
		Spec: v1beta1.ApplicationSpec{DefinitionRef: "nohook"}}}
	failure, err = controller.runHooks(context.Background(), application)
	if err != nil || !strings.Contains(failure, "钩子") {
		t.Fatalf("missing hook = %q/%v", failure, err)
	}

	putTyped(t, store, &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "failing"},
		Spec: v1beta1.ApplicationDefinitionSpec{Hooks: []v1beta1.Hook{
			{Name: BackupHook, Command: []string{"false"}},
		}},
	})
	application[0].Spec.DefinitionRef = "failing"
	failure, err = controller.runHooks(context.Background(), application)
	if err != nil || !strings.Contains(failure, "备份钩子失败") {
		t.Fatalf("failing hook = %q/%v", failure, err)
	}

	putTyped(t, store, &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "working"},
		Spec: v1beta1.ApplicationDefinitionSpec{Hooks: []v1beta1.Hook{
			{Name: BackupHook, Command: []string{"true"}},
		}},
	})
	application[0].Spec.DefinitionRef = "working"
	if failure, err := controller.runHooks(context.Background(), application); err != nil || failure != "" {
		t.Fatalf("working hook = %q/%v", failure, err)
	}
}

// Traceability: C-32 — a definition is read by name; an absent name, a missing
// object and an undecodable one are distinct answers.
func TestDefinitionOf__DistinguishesMissingNamesAndObjects(t *testing.T) {
	store := newFakeStore()
	controller := NewController(store, &queuedWorker{}, Options{})
	if definition, err := controller.definitionOf(context.Background(), ""); err != nil || definition != nil {
		t.Fatalf("empty name = %+v/%v", definition, err)
	}
	if definition, err := controller.definitionOf(context.Background(), "absent"); err != nil || definition != nil {
		t.Fatalf("missing definition = %+v/%v", definition, err)
	}
	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "ApplicationDefinition",
		"metadata": map[string]any{"name": "corrupt"},
		"spec":     "not-a-spec",
	}})
	if _, err := controller.definitionOf(context.Background(), "corrupt"); err == nil {
		t.Fatal("an undecodable definition reported no error")
	}
	failing := &faultStore{fakeStore: newFakeStore(), getResourceErr: errors.New("read failed")}
	if _, err := NewController(failing, &queuedWorker{}, Options{}).definitionOf(context.Background(), "data"); err == nil {
		t.Fatal("a read failure reported no error")
	}
}

// Traceability: C-41 — a hook-consistency capture whose hook fails records the
// failure instead of handing a weaker run to the worker.
func TestStartCapture__FailsAHookRunBeforeHandingItOff(t *testing.T) {
	store := newFakeStore()
	worker := &queuedWorker{}
	controller := NewController(store, worker, Options{WorkerImage: testWorkerImage})
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "media"},
		Spec: v1beta1.ApplicationDefinitionSpec{Hooks: []v1beta1.Hook{
			{Name: BackupHook, Command: []string{"false"}},
		}},
	}
	putTyped(t, store, definition)
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyHook, v1beta1.BackupTarget{Path: t.TempDir()}, 0)
	status := &v1beta1.BackupPolicyStatus{}
	applications := []v1beta1.Application{{ObjectMeta: metav1.ObjectMeta{Name: "media"},
		Spec: v1beta1.ApplicationSpec{DefinitionRef: "media"}}}
	scheduled := time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	if err := controller.startCapture(context.Background(), policy, status, applications, nil, scheduled); err != nil {
		t.Fatalf("start capture: %v", err)
	}
	if status.LastBackup == nil || status.LastBackup.Succeeded || !strings.Contains(status.LastBackup.Reason, "备份钩子") {
		t.Fatalf("capture record = %+v", status.LastBackup)
	}
	if len(worker.tasks) != 0 {
		t.Fatalf("a failed hook still handed off %+v", worker.tasks)
	}
}

// Traceability: C-42 — a drill starts only from a succeeded run with a
// baseline, and its phase selects the copy or the measure action.
func TestStartDrill__SelectsTheActionFromTheDrillPhase(t *testing.T) {
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{})
	status := &v1beta1.BackupPolicyStatus{}
	if err := controller.startDrill(policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{}, 0), status); err != nil {
		t.Fatalf("disabled drill: %v", err)
	}

	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{}, 0)
	policy.Spec.Drill.Enabled = true
	if err := controller.startDrill(policy, status); err != nil || status.Running != nil {
		t.Fatalf("no backup drill = %+v/%v", status.Running, err)
	}

	run := t.TempDir()
	if err := WriteManifest(run, Manifest{Policy: "nightly", Volumes: []Snapshot{{Name: "data"}}}); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	baseline := v1beta1.BackupBaseline{Files: 1}
	status.LastBackup = &v1beta1.BackupRecord{Succeeded: true, Path: run, Baseline: &baseline}
	status.LastDrill = nil
	if err := controller.startDrill(policy, status); err != nil {
		t.Fatalf("drill start: %v", err)
	}
	if status.LastDrill == nil || status.LastDrill.Phase != v1beta1.DrillPhaseRestoring {
		t.Fatalf("drill record = %+v", status.LastDrill)
	}
	status.Running = nil
	if err := controller.startDrill(policy, status); err != nil {
		t.Fatalf("drill copy action: %v", err)
	}
	if status.Running == nil || status.Running.Kind != TaskCopy {
		t.Fatalf("restoring action = %+v", status.Running)
	}

	status.Running = nil
	status.LastDrill.Phase = v1beta1.DrillPhaseVerifying
	if err := controller.startDrill(policy, status); err != nil {
		t.Fatalf("drill measure action: %v", err)
	}
	if status.Running == nil || status.Running.Kind != TaskMeasure {
		t.Fatalf("verifying action = %+v", status.Running)
	}

	status.LastDrill.Phase = v1beta1.DrillPhaseSucceeded
	status.Running = nil
	if err := controller.startDrill(policy, status); err != nil || status.Running != nil {
		t.Fatalf("a settled drill restarted %+v/%v", status.Running, err)
	}

	missingRun := filepath.Join(t.TempDir(), "absent")
	status.LastBackup.Path = missingRun
	status.LastDrill.Phase = v1beta1.DrillPhaseRestoring
	status.LastDrill.Run = missingRun
	status.Running = nil
	if err := controller.startDrill(policy, status); err != nil {
		t.Fatalf("a missing manifest did not settle the drill: %v", err)
	}
	if status.LastDrill.Phase != v1beta1.DrillPhaseFailed {
		t.Fatalf("drill after a missing manifest = %+v", status.LastDrill)
	}
}

// Traceability: C-41/C-42 — a finished capture writes the run manifest and
// records the baseline; a write failure keeps the run failed.
func TestCompleteCapture__WritesTheManifestOrRecordsWhyItFailed(t *testing.T) {
	store := newFakeStore()
	controller := NewController(store, &queuedWorker{}, Options{})
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: t.TempDir()}, 0)
	running := v1beta1.Running{Run: t.TempDir(), Sequence: 1}
	applications := []v1beta1.Application{{ObjectMeta: metav1.ObjectMeta{Name: "media"},
		Spec: v1beta1.ApplicationSpec{Namespace: "apps", Volumes: []string{"data"}}}}
	baseline := v1beta1.BackupBaseline{Files: 1, Bytes: 2, Checksum: "sum"}
	volumes := []v1beta1.Volume{{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}}
	record := controller.completeCapture(policy, running, Result{Baseline: baseline}, applications, volumes)
	if !record.Succeeded || record.Baseline == nil {
		t.Fatalf("capture record = %+v", record)
	}
	manifest, err := ReadManifest(running.Run)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if len(manifest.Applications) != 1 || len(manifest.Volumes) != 1 {
		t.Fatalf("manifest = %+v", manifest)
	}

	failed := controller.completeCapture(policy, running, Result{Err: errors.New("copy failed")}, nil, nil)
	if failed.Succeeded || !strings.Contains(failed.Reason, "复制卷数据失败") {
		t.Fatalf("failed capture record = %+v", failed)
	}

	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatalf("write the file: %v", err)
	}
	unwritable := controller.completeCapture(policy, v1beta1.Running{Run: filepath.Join(file, "run")}, Result{Baseline: baseline}, nil, nil)
	if unwritable.Succeeded || !strings.Contains(unwritable.Reason, "写入备份清单失败") {
		t.Fatalf("unwritable run record = %+v", unwritable)
	}
}

// Traceability: C-06 — an observation applies only the result that pairs with
// the recorded action, and each kind settles its own status.
func TestObserveResults__PairsOnlyTheRecordedAction(t *testing.T) {
	store := newFakeStore()
	worker := &queuedWorker{}
	controller := NewController(store, worker, Options{Clock: func() time.Time {
		return time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)
	}})
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: t.TempDir()}, 0)
	status := &v1beta1.BackupPolicyStatus{}

	worker.results = []Result{{Task: Task{Owner: string(policy.UID)}}}
	controller.observeResults(policy, status, nil, nil)
	if status.Running != nil || status.LastBackup != nil {
		t.Fatalf("a stale result changed the status: %+v", status)
	}

	running := v1beta1.Running{Kind: TaskCapture, Run: t.TempDir(), Sequence: 1, Scope: "data"}
	status.Running = &running
	worker.results = []Result{{
		Task: Task{Owner: string(policy.UID), Sequence: 1, Scope: "data", Kind: TaskCapture, Run: running.Run},
		Err:  errors.New("copy failed"),
	}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastBackup == nil || status.LastBackup.Succeeded || status.Running != nil {
		t.Fatalf("capture failure status = %+v", status)
	}

	run := t.TempDir()
	if err := WriteManifest(run, Manifest{Policy: "nightly", Volumes: []Snapshot{{Name: "data"}}}); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	copyRunning := v1beta1.Running{Kind: TaskCopy, Run: run, Sequence: 2, Scope: "data"}
	status.Running = &copyRunning
	status.LastDrill = &v1beta1.DrillRecord{Run: run, Phase: v1beta1.DrillPhaseRestoring}
	worker.results = []Result{{Task: Task{Owner: string(policy.UID), Sequence: 2, Scope: "data", Kind: TaskCopy, Run: run}, Err: errors.New("copy failed")}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastDrill.Phase != v1beta1.DrillPhaseFailed {
		t.Fatalf("copy failure drill = %+v", status.LastDrill)
	}

	status.LastDrill = &v1beta1.DrillRecord{Run: run, Phase: v1beta1.DrillPhaseRestoring}
	copyRunning.Sequence = 3
	status.Running = &copyRunning
	worker.results = []Result{{Task: Task{Owner: string(policy.UID), Sequence: 3, Scope: "data", Kind: TaskCopy, Run: run}}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastDrill.Phase != v1beta1.DrillPhaseVerifying || status.Running != nil {
		t.Fatalf("copy success drill = %+v", status.LastDrill)
	}

	status.LastDrill = &v1beta1.DrillRecord{Run: run, Phase: v1beta1.DrillPhaseVerifying}
	measureRunning := v1beta1.Running{Kind: TaskMeasure, Run: run, Sequence: 4, Scope: "data"}
	status.Running = &measureRunning
	worker.results = []Result{{Task: Task{Owner: string(policy.UID), Sequence: 4, Scope: "data", Kind: TaskMeasure, Run: run}, Err: errors.New("measure failed")}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastDrill.Phase != v1beta1.DrillPhaseFailed {
		t.Fatalf("measure failure drill = %+v", status.LastDrill)
	}

	manifestBaseline, err := ReadManifest(run)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	manifestBaseline.Baseline = v1beta1.BackupBaseline{Files: 1}
	if err := WriteManifest(run, manifestBaseline); err != nil {
		t.Fatalf("rewrite manifest: %v", err)
	}
	status.LastDrill = &v1beta1.DrillRecord{Run: run, Phase: v1beta1.DrillPhaseVerifying}
	measureRunning.Sequence = 5
	status.Running = &measureRunning
	worker.results = []Result{{Task: Task{Owner: string(policy.UID), Sequence: 5, Scope: "data", Kind: TaskMeasure, Run: run},
		Baseline: v1beta1.BackupBaseline{Files: 2}}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastDrill.Phase != v1beta1.DrillPhaseFailed || len(status.LastDrill.Diffs) == 0 {
		t.Fatalf("mismatched drill = %+v", status.LastDrill)
	}

	status.LastDrill = &v1beta1.DrillRecord{Run: run, Phase: v1beta1.DrillPhaseVerifying}
	measureRunning.Sequence = 6
	status.Running = &measureRunning
	worker.results = []Result{{Task: Task{Owner: string(policy.UID), Sequence: 6, Scope: "data", Kind: TaskMeasure, Run: run},
		Baseline: v1beta1.BackupBaseline{Files: 1}}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastDrill.Phase != v1beta1.DrillPhaseSucceeded || !status.LastDrill.Succeeded {
		t.Fatalf("passing drill = %+v", status.LastDrill)
	}

	status.LastDrill.Phase = v1beta1.DrillPhaseVerifying
	missing := v1beta1.Running{Kind: TaskMeasure, Run: filepath.Join(t.TempDir(), "absent"), Sequence: 7, Scope: "data"}
	status.Running = &missing
	worker.results = []Result{{Task: Task{Owner: string(policy.UID), Sequence: 7, Scope: "data", Kind: TaskMeasure, Run: missing.Run}}}
	controller.observeResults(policy, status, nil, nil)
	if status.LastDrill.Phase != v1beta1.DrillPhaseFailed {
		t.Fatalf("a missing manifest left the drill %+v", status.LastDrill)
	}
}

// Traceability: C-07/C-41 — a settled round derives its phase, health and next
// instant from the records it holds.
func TestSettleStatusAndNextRequeue__FollowTheRecordsAndTheSchedule(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 10, 31, 4, 0, 0, 0, time.UTC) }
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{Clock: now})
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0)
	schedule, err := ParseSchedule(policy.Spec.Schedule)
	if err != nil {
		t.Fatalf("parse schedule: %v", err)
	}
	status := &v1beta1.BackupPolicyStatus{}
	controller.settleStatus(policy, schedule, status)
	if status.Phase != PhaseScheduled || status.NextRunTime == nil || !strings.Contains(status.Conditions[len(status.Conditions)-1].Message, "下次计划") {
		t.Fatalf("settings = %+v", status)
	}

	status.LastBackup = &v1beta1.BackupRecord{Succeeded: false, Reason: "copy failed", Path: "/run"}
	status.LastDrill = &v1beta1.DrillRecord{Run: "/run", Phase: v1beta1.DrillPhaseFailed}
	controller.settleStatus(policy, schedule, status)
	if status.Phase != PhaseFailed || status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("failed settings = %+v", status)
	}
	if condition, found := conditionNamed(status.Conditions, ConditionDrillMismatch); !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("drill condition = %+v/%t", condition, found)
	}

	status.LastDrill = nil
	controller.settleStatus(policy, schedule, status)
	if condition, found := conditionNamed(status.Conditions, ConditionBackupFailed); !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("backup condition = %+v/%t", condition, found)
	}

	status.Running = &v1beta1.Running{Kind: TaskCapture}
	controller.settleStatus(policy, schedule, status)
	if status.Phase != PhaseRunning {
		t.Fatalf("running settings = %+v", status)
	}
	if got := controller.nextRequeue(status, false); got != time.Second {
		t.Fatalf("running requeue = %s", got)
	}
	if got := controller.nextRequeue(&v1beta1.BackupPolicyStatus{}, true); got != time.Second {
		t.Fatalf("active drill requeue = %s", got)
	}
	status.Running = nil
	if got := controller.nextRequeue(&v1beta1.BackupPolicyStatus{}, false); got != pendingResync {
		t.Fatalf("empty requeue = %s", got)
	}
	soon := metav1.NewTime(now().Add(2 * time.Minute))
	if got := controller.nextRequeue(&v1beta1.BackupPolicyStatus{NextRunTime: &soon}, false); got != 2*time.Minute {
		t.Fatalf("scheduled requeue = %s", got)
	}
	past := metav1.NewTime(now().Add(-time.Minute))
	if got := controller.nextRequeue(&v1beta1.BackupPolicyStatus{NextRunTime: &past}, false); got != time.Second {
		t.Fatalf("past requeue = %s", got)
	}
	far := metav1.NewTime(now().Add(3 * time.Hour))
	if got := controller.nextRequeue(&v1beta1.BackupPolicyStatus{NextRunTime: &far}, false); got != time.Hour {
		t.Fatalf("far requeue = %s", got)
	}
}

// Traceability: C-41 — the selector is the only binding path; owner filtering
// keeps another account's objects out of the range.
func TestCovered__FiltersByOwnerAndSortsTheRange(t *testing.T) {
	store := newFakeStore()
	store.putApplication("apps", "z-app", "alice", []string{"data"})
	store.putApplication("apps", "a-app", "alice", []string{"data"})
	store.putApplication("apps", "foreign", "bob", []string{"data"})
	store.putVolume("apps", "z-data", "alice")
	store.putVolume("apps", "a-data", "alice")
	store.putVolume("apps", "foreign-data", "bob")
	controller := NewController(store, &queuedWorker{}, Options{})
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0)

	applications, volumes, err := controller.covered(context.Background(), policy, mustSelector(t, "backup=true"))
	if err != nil {
		t.Fatalf("covered: %v", err)
	}
	if len(applications) != 2 || applications[0].Name != "a-app" || len(volumes) != 2 || volumes[0].Name != "a-data" {
		t.Fatalf("covered = %+v / %+v", applications, volumes)
	}

	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Application",
		"metadata": map[string]any{"name": "undecodable", "namespace": "apps", "labels": map[string]any{"backup": "true"}},
		"spec":     "not-a-spec",
	}})
	if _, _, err := controller.covered(context.Background(), policy, mustSelector(t, "backup=true")); err == nil {
		t.Fatal("an undecodable application reported no error")
	}

	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
		"metadata": map[string]any{"name": "bad-volume", "namespace": "apps", "labels": map[string]any{"backup": "true"}},
		"spec":     "not-a-spec",
	}})
	if _, _, err := controller.covered(context.Background(), policy, mustSelector(t, "backup=true")); err == nil {
		t.Fatal("an undecodable volume reported no error")
	}

	failing := &faultStore{fakeStore: newFakeStore(), listErr: errors.New("list failed")}
	if _, _, err := NewController(failing, &queuedWorker{}, Options{}).covered(context.Background(), policy, mustSelector(t, "backup=true")); err == nil {
		t.Fatal("a list failure reported no error")
	}
}

// mustSelector parses the selector a case uses.
func mustSelector(t *testing.T, text string) labels.Selector {
	t.Helper()
	parsed, err := labels.Parse(text)
	if err != nil {
		t.Fatalf("parse selector %q: %v", text, err)
	}
	return parsed
}

// Traceability: C-41 — an unreadable failure domain fails the round instead of
// being reported as a known domain.
func TestSourceDomains__PropagatesAReadFailure(t *testing.T) {
	failing := &faultStore{fakeStore: newFakeStore(), getResourceErr: errors.New("read failed")}
	controller := NewController(failing, &queuedWorker{}, Options{})
	volume := v1beta1.Volume{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	domains, unknown, err := controller.sourceDomains(context.Background(), []v1beta1.Volume{volume})
	if err == nil || domains != nil || unknown {
		t.Fatalf("source domains = %v/%t/%v", domains, unknown, err)
	}
}

// Traceability: C-41/C-65 — the reconcile preflight blocks each shape before
// anything is scheduled or copied.
func TestReconcile__BlocksEachPreflightProblem(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC) }
	cases := []struct {
		name    string
		prepare func(*fakeStore)
		image   string
		want    string
	}{
		{
			name:  "no worker image",
			image: "",
			want:  ConditionInvalidSpec,
		},
		{
			name:  "empty selector",
			image: testWorkerImage,
			prepare: func(store *fakeStore) {
				putTyped(t, store, policyForCase(" ", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0))
			},
			want: ConditionInvalidSpec,
		},
		{
			name:  "no covered volumes",
			image: testWorkerImage,
			prepare: func(store *fakeStore) {
				putTyped(t, store, policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0))
				store.putApplication("apps", "media", "alice", []string{"data"})
			},
			want: ConditionNoCoveredObjects,
		},
		{
			name:  "target in the source failure domain",
			image: testWorkerImage,
			prepare: func(store *fakeStore) {
				policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash,
					v1beta1.BackupTarget{Path: "/backups", FailureDomain: "node:node-a"}, 0)
				putTyped(t, store, policy)
				store.putApplication("apps", "media", "alice", []string{"data"})
				putTyped(t, store, &v1beta1.Volume{
					TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
					ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{"backup": "true", markers.ManagedBy: write.ManagedByValue}},
					Spec:       v1beta1.VolumeSpec{Owner: "alice"},
					Status:     v1beta1.VolumeStatus{Node: "node-a"},
				})
			},
			want: ConditionSameFailureDomain,
		},
		{
			name:  "quiesced consistency needs a stopped application",
			image: testWorkerImage,
			prepare: func(store *fakeStore) {
				putTyped(t, store, policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyQuiesced, v1beta1.BackupTarget{Path: "/backups"}, 0))
				store.putApplication("apps", "media", "alice", []string{"data"})
				store.putVolume("apps", "data", "alice")
			},
			want: ConditionQuiesceRequired,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			if test.prepare != nil {
				test.prepare(store)
			} else {
				putTyped(t, store, policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0))
			}
			image := testWorkerImage
			if test.image == "" {
				image = ""
			}
			controller := NewController(store, &queuedWorker{}, Options{WorkerImage: image, Clock: now, DefaultTarget: ""})
			result, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "nightly"})
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if result.RequeueAfter == 0 {
				t.Fatal("a blocked policy did not requeue")
			}
			stored := store.storedPolicy(t, "apps", "nightly")
			condition, found := conditionNamed(stored.Status.Conditions, api.ConditionReconciled)
			if !found || condition.Status != metav1.ConditionFalse || condition.Reason != test.want {
				t.Fatalf("%s condition = %+v/%t (conditions %+v)", test.want, condition, found, stored.Status.Conditions)
			}
			if stored.Status.Running != nil || stored.Status.NextRunTime != nil {
				t.Fatalf("a blocked policy kept work: %+v", stored.Status)
			}
		})
	}
}

// Traceability: C-06/C-41 — the round ignores another kind and a missing
// object, and reports a decode or read failure.
func TestReconcile__IgnoresAnotherKindAndReportsUnreadablePolicies(t *testing.T) {
	store := newFakeStore()
	controller := NewController(store, &queuedWorker{}, Options{WorkerImage: testWorkerImage})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "absent"}); err != nil {
		t.Fatalf("a missing policy: %v", err)
	}
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "apps", Name: "absent"}); err != nil {
		t.Fatalf("another kind: %v", err)
	}

	store.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "BackupPolicy",
		"metadata": map[string]any{"name": "corrupt", "namespace": "apps"},
		"spec":     "not-a-spec",
	}})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "corrupt"}); err == nil {
		t.Fatal("an undecodable policy reported no error")
	}

	deleting := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0)
	deleting.Name = "deleting"
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	putTyped(t, store, deleting)
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "deleting"}); err != nil {
		t.Fatalf("a deleting policy: %v", err)
	}

	failing := &faultStore{fakeStore: newFakeStore(), getErr: errors.New("read failed")}
	if _, err := NewController(failing, &queuedWorker{}, Options{WorkerImage: testWorkerImage}).Reconcile(
		context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "nightly"}); err == nil {
		t.Fatal("a read failure reported no error")
	}
}

// Traceability: C-07 — a blocked round reports every owned condition as gone
// when the policy is healthy again.
func TestBaseStatus__ClearsTheOwnedConditions(t *testing.T) {
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: "/backups"}, 0)
	policy.Status.Conditions = []metav1.Condition{
		{Type: ConditionBackupFailed, Status: metav1.ConditionTrue},
		{Type: ConditionDrillMismatch, Status: metav1.ConditionTrue},
		{Type: ConditionFailureDomainUnknown, Status: metav1.ConditionTrue},
		{Type: ConditionScheduleJobFailed, Status: metav1.ConditionTrue},
		{Type: "Other", Status: metav1.ConditionTrue},
	}
	status := baseStatus(policy)
	if len(status.Conditions) != 1 || status.Conditions[0].Type != "Other" {
		t.Fatalf("base status conditions = %+v", status.Conditions)
	}
}

// TestReconcile__SettlesAStaleFailedScheduleJob keeps one failed job from
// holding the policy after the round reports it and clears it again.
func TestReconcile__ReportsAFailedScheduleJobInTheStatus(t *testing.T) {
	store := newFakeStore()
	policy := policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: t.TempDir()}, 0)
	putTyped(t, store, policy)
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	job := &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly-1", Namespace: "apps", Labels: map[string]string{PolicyLabel: scheduleLabelValue("nightly")}},
		Status:     batchv1.JobStatus{Failed: 1},
	}
	putTyped(t, store, job)
	controller := NewController(store, &queuedWorker{}, Options{WorkerImage: testWorkerImage,
		Clock: func() time.Time { return time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC) }})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "nightly"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	stored := store.storedPolicy(t, "apps", "nightly")
	if condition, found := conditionNamed(stored.Status.Conditions, ConditionScheduleJobFailed); !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("schedule job condition = %+v/%t", condition, found)
	}
}

// Traceability: C-06/C-41 — a round that cannot write its status reports the
// failure instead of pretending it settled.
func TestReconcile__ReportsAStatusWriteFailure(t *testing.T) {
	store := newFakeStore()
	putTyped(t, store, policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: t.TempDir()}, 0))
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	failing := &faultStore{fakeStore: store, applyStatusErr: errors.New("write failed")}
	controller := NewController(failing, &queuedWorker{}, Options{WorkerImage: testWorkerImage,
		Clock: func() time.Time { return time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC) }})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "nightly"}); err == nil {
		t.Fatal("a status write failure reported no error")
	}
}

// Traceability: C-04 — a schedule that cannot materialize fails the round while
// a refused policy removes its schedule without failing.
func TestReconcile__ReportsScheduleMaterializationAndRemovalFailures(t *testing.T) {
	store := newFakeStore()
	putTyped(t, store, policyForCase("backup=true", "0 3 * * *", v1beta1.BackupConsistencyCrash, v1beta1.BackupTarget{Path: t.TempDir()}, 0))
	store.putApplication("apps", "media", "alice", []string{"data"})
	store.putVolume("apps", "data", "alice")
	failing := &faultStore{fakeStore: store, applyDownstreamErr: errors.New("apply failed")}
	controller := NewController(failing, &queuedWorker{}, Options{WorkerImage: testWorkerImage,
		Clock: func() time.Time { return time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC) }})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "nightly"}); err == nil {
		t.Fatal("a schedule apply failure reported no error")
	}

	blocked := newFakeStore()
	blocked.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "BackupPolicy",
		"metadata": map[string]any{"name": "invalid", "namespace": "apps"},
		"spec":     map[string]any{},
	}})
	deleteFailing := &faultStore{fakeStore: blocked, deleteDownstreamErr: errors.New("delete failed")}
	blockedController := NewController(deleteFailing, &queuedWorker{}, Options{WorkerImage: testWorkerImage})
	if _, err := blockedController.Reconcile(context.Background(), reconcile.Request{Kind: "BackupPolicy", Namespace: "apps", Name: "invalid"}); err == nil {
		t.Fatal("a schedule removal failure reported no error")
	}
}

// TestTaskFor__CarriesTheRunScope keeps the identity fields a result pairs on.
func TestTaskFor__CarriesTheRunScope(t *testing.T) {
	run := t.TempDir()
	if err := WriteManifest(run, Manifest{Volumes: []Snapshot{{Name: "data"}}}); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{})
	task, err := controller.taskFor("uid", v1beta1.Running{
		Kind: TaskCapture, Run: run, Sequence: 9, Scope: "data,logs",
	}, nil)
	if err != nil {
		t.Fatalf("task: %v", err)
	}
	if task.Owner != "uid" || task.Sequence != 9 || task.Scope != "data,logs" || task.Run != run {
		t.Fatalf("task identity = %+v", task)
	}
}

// TestFailDrill__IgnoresAnAbsentDrill keeps a run failure from changing a drill
// record that does not exist.
func TestFailDrill__IgnoresAnAbsentDrill(t *testing.T) {
	controller := NewController(newFakeStore(), &queuedWorker{}, Options{})
	if err := controller.failDrill(nil, nil, "reason"); err != nil {
		t.Fatalf("failDrill(nil) = %v", err)
	}
	last := &v1beta1.BackupRecord{Succeeded: true}
	if err := controller.failDrill(nil, last, "reason"); err != nil {
		t.Fatalf("failDrill without a drill = %v", err)
	}
	if !last.Succeeded {
		t.Fatal("a drillless failure changed the run record")
	}
	withLast := &v1beta1.BackupRecord{Succeeded: true}
	drill := &v1beta1.DrillRecord{Phase: v1beta1.DrillPhaseVerifying}
	if err := controller.failDrill(drill, withLast, "mismatch"); err != nil {
		t.Fatalf("failDrill = %v", err)
	}
	if drill.Phase != v1beta1.DrillPhaseFailed || withLast.Succeeded || withLast.Reason != "mismatch" {
		t.Fatalf("drill failure = %+v/%+v", drill, withLast)
	}
}
