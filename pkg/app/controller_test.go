package app

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/nodehealth"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// workload builds one stored workload object with its observed replica counts.
func workload(kind string, desired, ready int64) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       kind,
		"spec":       map[string]any{"replicas": desired},
		"status":     map[string]any{"readyReplicas": ready},
	}}
}

// TestApplicationHealthReadsObservedStatus covers C-08: health follows the
// stored workload status, not the desired documents a render produces.
func TestApplicationHealthReadsObservedStatus(t *testing.T) {
	cases := []struct {
		name       string
		objects    []*unstructured.Unstructured
		comparison CapabilityResult
		want       v1beta1.HealthState
	}{
		{
			name:    "all replicas ready",
			objects: []*unstructured.Unstructured{workload("Deployment", 2, 2)},
			want:    v1beta1.HealthStateHealthy,
		},
		{
			name:    "no replica ready",
			objects: []*unstructured.Unstructured{workload("Deployment", 2, 0)},
			want:    v1beta1.HealthStateUnavailable,
		},
		{
			name:    "part of the replicas ready",
			objects: []*unstructured.Unstructured{workload("Deployment", 2, 1)},
			want:    v1beta1.HealthStateDegraded,
		},
		{
			name: "workload status not observed yet",
			objects: []*unstructured.Unstructured{{Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"spec":       map[string]any{"replicas": int64(2)},
				"status":     map[string]any{},
			}}},
			want: v1beta1.HealthStateUnknown,
		},
		{
			name:       "a guarantee is not met",
			objects:    []*unstructured.Unstructured{workload("Deployment", 1, 1)},
			comparison: CapabilityResult{Unsatisfied: []string{"storage.block.snapshot"}},
			want:       v1beta1.HealthStateDegraded,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := workloadHealth(test.objects, test.comparison, false); got != test.want {
				t.Fatalf("health = %q, want %q", got, test.want)
			}
		})
	}
}

// recordStore serves a fixed record set and records deletions.
type recordStore struct {
	Store
	objects []unstructured.Unstructured
	deleted []string
}

// List returns the fixed record set.
func (s *recordStore) List(context.Context, schema.GroupVersionResource, string, string) ([]unstructured.Unstructured, error) {
	return s.objects, nil
}

// Delete records the consumed record.
func (s *recordStore) Delete(_ context.Context, _ string, ref write.Ref) error {
	s.deleted = append(s.deleted, ref.Name)
	return nil
}

// TestPendingActionIgnoresTheAbandonmentManifest covers C-04/C-33: only a
// one-shot action record bound to this application is consumed; the immutable
// abandonment manifest and records for other applications are left alone.
func TestPendingActionIgnoresTheAbandonmentManifest(t *testing.T) {
	application := &v1beta1.Application{ObjectMeta: metav1.ObjectMeta{
		Name: "web", Namespace: "default", UID: "uid-1",
	}}
	record := func(name, owner, target string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name": name,
				"labels": map[string]any{
					ActionLabel:      ActionOrphan,
					ActionOwnerLabel: owner,
				},
			},
			"data": map[string]any{ActionDataKey: target},
		}}
	}
	manifest := unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name": AbandonmentName("uid-1"),
			"labels": map[string]any{
				ActionOwnerLabel:       "uid-1",
				write.AbandonmentLabel: "uid-1",
			},
		},
	}}

	store := &recordStore{objects: []unstructured.Unstructured{
		manifest,
		record("kos-action-uid-1-aaa", "uid-1", "other/name"),
		record(ActionRecordName("uid-1", ActionOrphan), "uid-1", "default/web"),
	}}
	action, got, err := NewController(store, Options{}).pendingAction(context.Background(), application)
	if err != nil {
		t.Fatalf("pending action: %v", err)
	}
	if action != ActionOrphan || got == nil || got.GetName() != ActionRecordName("uid-1", ActionOrphan) {
		t.Fatalf("pending action = %q/%v, want the application's orphan record", action, got)
	}
}

// TestBlockedStatusKeepsPhaseAndBudget covers the C-33 rule this change
// restores: a prerequisite that disappears after the application started does
// not roll the phase back and does not hand out a fresh retry budget.
func TestBlockedStatusKeepsPhaseAndBudget(t *testing.T) {
	next := metav1.NewTime(time.Unix(0, 0))
	running := &v1beta1.Application{Status: v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase:  PhaseReady,
			Health: v1beta1.Health{State: v1beta1.HealthStateHealthy},
		},
		RetryCount:  3,
		NextRetryAt: &next,
	}}
	status := blockedStatus(running, ConditionDefinitionMissing, "the definition is gone")
	if status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", status.Phase, PhaseReady)
	}
	if status.RetryCount != 3 || status.NextRetryAt == nil {
		t.Fatalf("retry facts = %d/%v, want 3 and the schedule kept", status.RetryCount, status.NextRetryAt)
	}
	if status.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q, want the observed %q", status.Health.State, v1beta1.HealthStateHealthy)
	}
	fresh := &v1beta1.Application{}
	if status := blockedStatus(fresh, ConditionNamespaceMissing, "the namespace is gone"); status.Phase != PhasePending {
		t.Fatalf("a first block wrote phase %q, want %q", status.Phase, PhasePending)
	}
}

// statusStore captures the status a round writes.
type statusStore struct {
	Store
	written *v1beta1.ApplicationStatus
}

// ApplyStatus records the submitted status.
func (s *statusStore) ApplyStatus(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	raw, found, err := unstructured.NestedMap(document.Object, "status")
	if err != nil || !found {
		return document, nil
	}
	status := v1beta1.ApplicationStatus{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &status); err != nil {
		return document, nil
	}
	s.written = &status
	return document, nil
}

// TestRecordFailureKeepsReadyPhaseAndObservedHealth covers C-33/C-08: a failed
// re-apply on a ready application does not roll the phase back and does not
// overwrite the observed health, and it does not spend the retry budget.
func TestRecordFailureKeepsReadyPhaseAndObservedHealth(t *testing.T) {
	store := &statusStore{}
	now := time.Unix(1_700_000_000, 0)
	controller := NewController(store, Options{Clock: func() time.Time { return now }})
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{
				Phase:  PhaseReady,
				Health: v1beta1.Health{State: v1beta1.HealthStateHealthy},
			},
			RetryCount: 2,
		},
	}
	result, err := controller.recordFailure(context.Background(), application, now, "the downstream write failed")
	if err != nil {
		t.Fatalf("record failure: %v", err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatal("a failed re-apply must schedule another round")
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want the ready resync %v", result.RequeueAfter, readyResync)
	}
	if store.written == nil {
		t.Fatal("no status was written")
	}
	if store.written.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", store.written.Phase, PhaseReady)
	}
	if store.written.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q, want the observed %q", store.written.Health.State, v1beta1.HealthStateHealthy)
	}
	if store.written.RetryCount != 2 {
		t.Fatalf("retryCount = %d, want 2 (a ready application spends no budget)", store.written.RetryCount)
	}
	failure, found := state.Find(store.written.Conditions, ConditionRetrying)
	if !found || failure.Status != metav1.ConditionTrue {
		t.Fatalf("the retrying condition is missing or not True: %v", store.written.Conditions)
	}
}

// TestFailKeepsReadyPhaseAndObservedHealth covers C-33/C-08 on the
// non-retryable path: a ready application whose re-render hits an unfixable
// error keeps its phase and observed health and only gains the failure
// condition; an application that never became ready still ends in Failed.
func TestFailKeepsReadyPhaseAndObservedHealth(t *testing.T) {
	store := &statusStore{}
	controller := NewController(store, Options{})
	running := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{
				Phase:  PhaseReady,
				Health: v1beta1.Health{State: v1beta1.HealthStateHealthy},
			},
			RetryCount: 2,
		},
	}
	result, err := controller.fail(context.Background(), running, ConditionInvalidPackage, "the package became invalid")
	if err != nil {
		t.Fatalf("fail: %v", err)
	}
	if store.written == nil {
		t.Fatal("no status was written")
	}
	if store.written.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", store.written.Phase, PhaseReady)
	}
	if store.written.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q, want the observed %q", store.written.Health.State, v1beta1.HealthStateHealthy)
	}
	failure, found := state.Find(store.written.Conditions, ConditionInvalidPackage)
	if !found || failure.Status != metav1.ConditionTrue {
		t.Fatalf("the failure condition is missing or not True: %v", store.written.Conditions)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want the ready resync %v", result.RequeueAfter, readyResync)
	}

	if _, err := controller.fail(context.Background(), &v1beta1.Application{}, ConditionInvalidPackage, "broken"); err != nil {
		t.Fatalf("fail on a pending application: %v", err)
	}
	if store.written.Phase != PhaseFailed {
		t.Fatalf("a pending application wrote phase %q, want %q", store.written.Phase, PhaseFailed)
	}
}

// job builds one stored batch Job with the given conditions.
func job(conditions ...map[string]any) *unstructured.Unstructured {
	status := map[string]any{}
	if len(conditions) > 0 {
		items := make([]any, 0, len(conditions))
		for _, condition := range conditions {
			items = append(items, condition)
		}
		status["conditions"] = items
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"status":     status,
	}}
}

// TestApplicationHealthReadsJobConditions covers C-11's job-only rule: a
// package that renders only Jobs is judged by the Job conditions, not by the
// replica aggregate.
func TestApplicationHealthReadsJobConditions(t *testing.T) {
	cases := []struct {
		name       string
		objects    []*unstructured.Unstructured
		comparison CapabilityResult
		want       v1beta1.HealthState
	}{
		{
			name:    "complete job",
			objects: []*unstructured.Unstructured{job(map[string]any{"type": "Complete", "status": "True"})},
			want:    v1beta1.HealthStateHealthy,
		},
		{
			name:    "failed job",
			objects: []*unstructured.Unstructured{job(map[string]any{"type": "Failed", "status": "True"})},
			want:    v1beta1.HealthStateUnavailable,
		},
		{
			name:    "running job",
			objects: []*unstructured.Unstructured{job(map[string]any{"type": "Complete", "status": "False"})},
			want:    v1beta1.HealthStateDegraded,
		},
		{
			name:    "job without status",
			objects: []*unstructured.Unstructured{job()},
			want:    v1beta1.HealthStateUnknown,
		},
		{
			name:       "complete job with an unmet guarantee",
			objects:    []*unstructured.Unstructured{job(map[string]any{"type": "Complete", "status": "True"})},
			comparison: CapabilityResult{Unsatisfied: []string{"storage.block.snapshot"}},
			want:       v1beta1.HealthStateDegraded,
		},
		{
			name: "a replica workload decides instead",
			objects: []*unstructured.Unstructured{
				job(map[string]any{"type": "Failed", "status": "True"}),
				workload("Deployment", 1, 1),
			},
			want: v1beta1.HealthStateHealthy,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := workloadHealth(test.objects, test.comparison, false); got != test.want {
				t.Fatalf("health = %q, want %q", got, test.want)
			}
		})
	}
}

// TestPermanentCoversUnservedResources covers the C-33 budget rule: a write the
// cluster cannot serve fails at once instead of spending all five attempts.
func TestPermanentCoversUnservedResources(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "denied write", err: &write.Denied{Subject: write.SubjectApplicationReconciler, Reason: "no"}, want: true},
		{name: "unknown resource", err: &write.UnknownResource{Ref: write.Ref{Group: "example.com", Kind: "Widget"}}, want: true},
		{name: "unserved resource", err: apierrors.NewNotFound(schema.GroupResource{Group: "example.com", Resource: "widgets"}, "one"), want: true},
		{name: "transient failure", err: errors.New("connection reset by peer")},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := permanent(test.err); got != test.want {
				t.Fatalf("permanent = %v, want %v", got, test.want)
			}
		})
	}
}

// objectStore serves a fixed object set by kind and name.
type objectStore struct {
	Store
	objects map[string]*unstructured.Unstructured
}

// Get returns one stored object; a missing one is NotFound.
func (s objectStore) Get(_ context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	object, found := s.objects[ref.Kind+"/"+ref.Name]
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: ref.Kind}, ref.Name)
	}
	return object.DeepCopy(), nil
}

// TestVolumeBindingsUsesTheConfiguredGrace covers C-38: the application dates a
// node-local loss with the same heartbeat grace the volume reconciler is wired
// with, so a deployment that configures another grace keeps one timeline instead
// of judging the same binding Lost while the volume is still Bound.
func TestVolumeBindingsUsesTheConfiguredGrace(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	since := now.Add(-(nodehealth.DefaultGrace + nodehealth.ConfirmationWindow + time.Minute))
	grace := 4 * time.Minute
	store := objectStore{objects: map[string]*unstructured.Unstructured{
		"Volume/data": {Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1",
			"kind":       "Volume",
			"metadata":   map[string]any{"name": "data", "namespace": "default"},
			"spec":       map[string]any{"mobility": "node-local"},
			"status":     map[string]any{"phase": "Bound", "node": "node-a"},
		}},
		"Node/node-a": {Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata":   map[string]any{"name": "node-a"},
			"status": map[string]any{"conditions": []any{map[string]any{
				"type":              "Ready",
				"status":            "False",
				"lastHeartbeatTime": since.Format(time.RFC3339),
			}}},
		}},
	}}
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec:       v1beta1.ApplicationSpec{Namespace: "default", Volumes: []string{"data"}},
	}
	clock := func() time.Time { return now }

	configured := NewController(store, Options{Clock: clock, NodeGrace: grace}).volumeBindings(context.Background(), application)
	if configured.isLost || !configured.isUnobservable {
		t.Fatalf("bindings = %+v, want a binding still inside the configured window", configured)
	}
	def := NewController(store, Options{Clock: clock}).volumeBindings(context.Background(), application)
	if !def.isLost {
		t.Fatalf("bindings = %+v with the default grace, want a lost binding", def)
	}
}

// TestClaimNames__KeepsTheVolumeNameUntilAMigrationRebindsTheClaim covers
// KOSD-TC-223's render-side observable: a declared volume renders against a
// claim of its own name, and only a binding a migration wrote moves it (C-38,
// C-40).
func TestClaimNames__KeepsTheVolumeNameUntilAMigrationRebindsTheClaim(t *testing.T) {
	store := &roundStore{objects: map[string]*unstructured.Unstructured{
		"Volume|apps|data": {Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1",
			"kind":       "Volume",
			"metadata":   map[string]any{"name": "data", "namespace": "apps"},
			"status":     map[string]any{"boundClaim": "data-moved"},
		}},
	}}
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec:       v1beta1.ApplicationSpec{Namespace: "apps", Volumes: []string{"data", "logs"}},
	}
	claims, err := NewController(store, Options{}).claimNames(context.Background(), application)
	if err != nil {
		t.Fatalf("resolve the claims: %v", err)
	}
	if claims["data"] != "data-moved" || claims["logs"] != "logs" {
		t.Fatalf("claims = %v, want data following its binding and logs on its own name", claims)
	}
}

// roundStore serves the application, its action records and the objects a round
// reads, and keeps the status the round writes.
type roundStore struct {
	Store
	objects map[string]*unstructured.Unstructured
	records []unstructured.Unstructured
	status  *v1beta1.ApplicationStatus
	// applies keeps every downstream document a round submitted, so a case can
	// judge the shape the controller actually wrote.
	applies []*unstructured.Unstructured
}

// roundKey is the identity a stored object is served under.
func roundKey(ref write.Ref) string { return ref.Kind + "|" + ref.Namespace + "|" + ref.Name }

// Get serves one stored object.
func (s *roundStore) Get(_ context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	object, found := s.objects[roundKey(ref)]
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: ref.Kind}, ref.Name)
	}
	return object.DeepCopy(), nil
}

// List serves the action records the round may consume.
func (s *roundStore) List(context.Context, schema.GroupVersionResource, string, string) ([]unstructured.Unstructured, error) {
	return s.records, nil
}

// Delete drops a consumed record.
func (s *roundStore) Delete(_ context.Context, _ string, _ write.Ref) error { return nil }

// Apply accepts a rendered object and answers with the stored copy, so a round
// sees the status the server already reported for it.
func (s *roundStore) Apply(_ context.Context, _ string, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	s.applies = append(s.applies, document.DeepCopy())
	if stored, found := s.objects[roundKey(referenceOf(objectRefOf(document)))]; found {
		return stored.DeepCopy(), nil
	}
	return document, nil
}

// ApplyStatus keeps the status the round wrote.
func (s *roundStore) ApplyStatus(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(document.Object, application); err != nil {
		return nil, err
	}
	status := application.Status
	s.status = &status
	return document, nil
}

// RecordEvent accepts the event a round writes.
func (s *roundStore) RecordEvent(context.Context, *v1beta1.Application, string, string, string, time.Time) error {
	return nil
}

// TestReinstallKeepsTheBaselineWhenTheRoundBlocks covers C-56 and C-35: a
// reinstall that stops before the apply keeps the stored baseline, so the
// following round judges downstream writes against it instead of recording a
// fresh baseline and clearing the retry budget.
func TestReinstallKeepsTheBaselineWhenTheRoundBlocks(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	template := `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
data:
  mode: fixed
`
	definition := definitionWith(t, "web", "", template, nil)
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: "uid-1", Generation: 1, Finalizers: []string{Finalizer}},
		Spec:       v1beta1.ApplicationSpec{DefinitionRef: "web", Namespace: "apps"},
	}
	baseline := targetFor(t, application, definition, map[string]any{}).applied
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		RetryCount:   3,
		Applied:      baseline,
	}
	stored, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode the application: %v", err)
	}
	store := &roundStore{
		objects: map[string]*unstructured.Unstructured{
			roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"}): {Object: stored},
		},
		records: []unstructured.Unstructured{{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      ActionRecordName("uid-1", ActionReinstall),
				"namespace": api.SystemNamespace,
				"labels":    map[string]any{ActionLabel: ActionReinstall, ActionOwnerLabel: "uid-1"},
			},
			"data": map[string]any{ActionDataKey: "default/web"},
		}}},
	}
	controller := NewController(store, Options{Clock: func() time.Time { return now }})
	request := reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"}

	// The definition is gone, so the reinstall round blocks before the apply.
	if _, err := controller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("blocked reinstall round: %v", err)
	}
	blocked := store.status
	if blocked == nil {
		t.Fatal("the blocked round wrote no status")
	}
	if blocked.Applied == nil || blocked.Applied.SpecDigest != baseline.SpecDigest {
		t.Fatalf("applied = %+v after a blocked reinstall, want the stored baseline", blocked.Applied)
	}
	if blocked.RetryCount != 3 || blocked.Phase != PhaseReady {
		t.Fatalf("status = %+v after a blocked reinstall, want Ready with the retry budget intact", blocked)
	}
	if _, found := state.Find(blocked.Conditions, ConditionDefinitionMissing); !found {
		t.Fatalf("conditions = %v, want the missing definition", blocked.Conditions)
	}

	// The definition returns: the next round judges the stored baseline and
	// keeps it, instead of recording a fresh one and clearing the budget.
	store.records = nil
	definitionObject, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		t.Fatalf("encode the definition: %v", err)
	}
	store.objects[roundKey(write.Ref{Kind: "ApplicationDefinition", Name: "web"})] = &unstructured.Unstructured{Object: definitionObject}
	store.objects[roundKey(write.Ref{Kind: "Namespace", Name: "apps"})] = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"},
	}}
	rendered, err := decodeManifests(baseline.Render)
	if err != nil {
		t.Fatalf("decode the baseline render: %v", err)
	}
	for _, object := range rendered {
		store.objects[roundKey(referenceOf(objectRefOf(object)))] = object
	}
	if _, err := controller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("unblocked round: %v", err)
	}
	settled := store.status
	if settled == nil {
		t.Fatal("the unblocked round wrote no status")
	}
	if settled.Applied == nil || settled.Applied.SpecDigest != baseline.SpecDigest {
		t.Fatalf("applied = %+v after the block cleared, want the stored baseline", settled.Applied)
	}
	if settled.RetryCount != 3 {
		t.Fatalf("retryCount = %d after the block cleared, want the budget untouched", settled.RetryCount)
	}
	if settled.Phase != PhaseReady {
		t.Fatalf("phase = %s after the block cleared, want Ready", settled.Phase)
	}
}

// TestReinstallDoesNotSkipTheUpgradePreflight covers C-34 and C-56: a spec that
// changed after the baseline was taken makes the round an upgrade request, so
// consuming a reinstall record still runs the preflight and refuses an
// irreversible change instead of recording the new render as a baseline. The
// phase the last round wrote does not matter: a record consumed while it reads
// Upgrading takes the same gate.
func TestReinstallDoesNotSkipTheUpgradePreflight(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	template := `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
data:
  mode: fixed
`
	definition := definitionWith(t, "web", "", template, nil)
	for _, phase := range []string{PhaseReady, PhaseUpgrading} {
		t.Run(phase, func(t *testing.T) {
			application := &v1beta1.Application{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: "uid-1", Generation: 2, Finalizers: []string{Finalizer}},
				Spec:       v1beta1.ApplicationSpec{DefinitionRef: "web", Namespace: "apps", Volumes: []string{"cache", "logs"}},
			}
			baseline := targetFor(t, application, definition, map[string]any{}).applied
			// The user's PUT dropped one volume declaration; the stored phase is
			// still the one the last round wrote.
			application.Spec.Volumes = []string{"logs"}
			application.Status = v1beta1.ApplicationStatus{
				ObjectStatus: v1beta1.ObjectStatus{Phase: phase},
				Applied:      baseline,
			}
			stored, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
			if err != nil {
				t.Fatalf("encode the application: %v", err)
			}
			store := &roundStore{
				objects: map[string]*unstructured.Unstructured{
					roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"}): {Object: stored},
					roundKey(write.Ref{Kind: "Namespace", Name: "apps"}): {Object: map[string]any{
						"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"},
					}},
				},
				records: []unstructured.Unstructured{{Object: map[string]any{
					"apiVersion": "v1",
					"kind":       "ConfigMap",
					"metadata": map[string]any{
						"name":      ActionRecordName("uid-1", ActionReinstall),
						"namespace": api.SystemNamespace,
						"labels":    map[string]any{ActionLabel: ActionReinstall, ActionOwnerLabel: "uid-1"},
					},
					"data": map[string]any{ActionDataKey: "default/web"},
				}}},
			}
			definitionObject, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
			if err != nil {
				t.Fatalf("encode the definition: %v", err)
			}
			store.objects[roundKey(write.Ref{Kind: "ApplicationDefinition", Name: "web"})] = &unstructured.Unstructured{Object: definitionObject}
			rendered, err := decodeManifests(baseline.Render)
			if err != nil {
				t.Fatalf("decode the baseline render: %v", err)
			}
			for _, object := range rendered {
				store.objects[roundKey(referenceOf(objectRefOf(object)))] = object
			}

			controller := NewController(store, Options{Clock: func() time.Time { return now }})
			if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"}); err != nil {
				t.Fatalf("reinstall round: %v", err)
			}
			status := store.status
			if status == nil {
				t.Fatal("the round wrote no status")
			}
			if _, found := state.Find(status.Conditions, ConditionIrreversibleUpgrade); !found {
				t.Fatalf("conditions = %v, want the irreversible upgrade refusal", status.Conditions)
			}
			if status.Applied == nil || status.Applied.SpecDigest != baseline.SpecDigest {
				t.Fatalf("applied = %+v after the refusal, want the stored baseline", status.Applied)
			}
			if status.Upgrade == nil || len(status.Upgrade.Irreversible) == 0 {
				t.Fatalf("upgrade = %+v after the refusal, want the preflight report", status.Upgrade)
			}
			if status.Phase != PhaseReady {
				t.Fatalf("phase = %s after the refusal, want Ready", status.Phase)
			}
		})
	}
}

// storeDefinitionObject puts one definition where a round reads it.
func storeDefinitionObject(t *testing.T, store *roundStore, definition *v1beta1.ApplicationDefinition) {
	t.Helper()
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		t.Fatalf("encode the definition %q: %v", definition.Name, err)
	}
	store.objects[roundKey(write.Ref{Kind: "ApplicationDefinition", Name: definition.Name})] = &unstructured.Unstructured{Object: document}
}

// reconcileRound drives one application round.
func reconcileRound(t *testing.T, controller *Controller, name string) {
	t.Helper()
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: name}); err != nil {
		t.Fatalf("round of %q: %v", name, err)
	}
}

// TestDefinitionReplacement__KeepsTheInstalledVolumeSet covers KOSD-TC-224: a
// definition whose declared volumes changed reaches neither the installed
// application's spec nor the render it applied; a new installation is the only
// place the new names take effect.
func TestDefinitionReplacement__KeepsTheInstalledVolumeSet(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	template := `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
data:
  claim: {{ index .Volumes "data" }}
`
	installed := definitionWithConfig(t, nil, template, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Volumes = []string{"data"}
	}, "web")
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: "uid-1", Generation: 1, Finalizers: []string{Finalizer}},
		Spec:       v1beta1.ApplicationSpec{DefinitionRef: "web", Namespace: "apps", Volumes: []string{"data"}},
	}
	baseline := targetFor(t, application, installed, map[string]any{}).applied
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline,
	}
	storedApplication, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode the application: %v", err)
	}
	store := &roundStore{objects: map[string]*unstructured.Unstructured{
		roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"}): {Object: storedApplication},
		roundKey(write.Ref{Kind: "Namespace", Name: "apps"}): {Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"},
		}},
	}}
	storeDefinitionObject(t, store, installed)
	rendered, err := decodeManifests(baseline.Render)
	if err != nil {
		t.Fatalf("decode the baseline render: %v", err)
	}
	for _, object := range rendered {
		store.objects[roundKey(referenceOf(objectRefOf(object)))] = object
	}
	controller := NewController(store, Options{Clock: func() time.Time { return now }})
	first := len(store.applies)
	reconcileRound(t, controller, "web")
	assertNoApplicationRewrite(t, store, first, []string{"data"})

	// The definition now declares logs instead of data, under the same name.
	replacement := definitionWithConfig(t, nil, template, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Volumes = []string{"logs"}
	}, "web")
	storeDefinitionObject(t, store, replacement)
	second := len(store.applies)
	reconcileRound(t, controller, "web")
	assertNoApplicationRewrite(t, store, second, []string{"data"})

	got, _, err := unstructured.NestedStringSlice(storedApplicationOf(t, store).Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the installed volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want the frozen %v", got, want)
	}
	if store.status == nil || store.status.Applied == nil {
		t.Fatal("the round recorded no applied baseline")
	}
	render := ""
	for _, raw := range store.status.Applied.Render {
		render += string(raw.Raw)
	}
	if !strings.Contains(render, `"claim":"data"`) || strings.Contains(render, `"claim":"logs"`) {
		t.Fatalf("applied render = %q, want the frozen claim", render)
	}
}

// storedApplicationOf reads the stored application of the one-application store.
func storedApplicationOf(t *testing.T, store *roundStore) *unstructured.Unstructured {
	t.Helper()
	object, found := store.objects[roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"})]
	if !found {
		t.Fatal("the store holds no application")
	}
	return object
}

// TestVolumeRecovery__HealthFollowsTheVolumeTheUserCreates covers KOSD-TC-225:
// the submitted workload references the declared claim, no PVC exists while the
// volume is absent, health is not Healthy then, and only a bound volume with a
// ready workload restores it — the application's volume set stays exactly as
// installed throughout.
func TestVolumeRecovery__HealthFollowsTheVolumeTheUserCreates(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	template := `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: {{ .Name }}
  template:
    metadata:
      labels:
        app: {{ .Name }}
    spec:
      containers:
        - name: app
          image: busybox
          volumeMounts:
            - name: data
              mountPath: /data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: {{ index .Volumes "data" }}
`
	definition := definitionWithConfig(t, nil, template, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Volumes = []string{"data"}
	}, "web")
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: "uid-1", Generation: 1, Finalizers: []string{Finalizer}},
		Spec:       v1beta1.ApplicationSpec{DefinitionRef: "web", Namespace: "apps", Volumes: []string{"data"}},
	}
	baseline := targetFor(t, application, definition, map[string]any{}).applied
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline,
	}
	storedApplication, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode the application: %v", err)
	}
	store := &roundStore{objects: map[string]*unstructured.Unstructured{
		roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"}): {Object: storedApplication},
		roundKey(write.Ref{Kind: "Namespace", Name: "apps"}): {Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"},
		}},
	}}
	storeDefinitionObject(t, store, definition)
	rendered, err := decodeManifests(baseline.Render)
	if err != nil {
		t.Fatalf("decode the baseline render: %v", err)
	}
	for _, object := range rendered {
		object.Object["status"] = map[string]any{"replicas": int64(1), "readyReplicas": int64(0)}
		store.objects[roundKey(referenceOf(objectRefOf(object)))] = object
	}
	claimRef := write.Ref{Group: api.Group, Version: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "data"}
	controller := NewController(store, Options{Clock: func() time.Time { return now }})

	// The declared volume does not exist yet: the workload still names the
	// declared claim, the round creates no claim of its own, and the
	// application is not Healthy.
	first := len(store.applies)
	reconcileRound(t, controller, "web")
	firstRound := store.applies[first:]
	if store.status == nil {
		t.Fatal("the round wrote no status")
	}
	if store.status.Health.State == v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q with the declared volume absent, want not Healthy", store.status.Health.State)
	}
	if claim := submittedClaimName(t, firstRound); claim != "data" {
		t.Fatalf("submitted claim name = %q, want the declared volume name", claim)
	}
	assertNoClaimSubmitted(t, firstRound)
	if _, found := store.objects[roundKey(claimRef)]; found {
		t.Fatal("a PVC exists before the user created the volume")
	}
	assertVolumeSet(t, store, []string{"data"})

	// The user creates the declared volume; a migration bound its claim under
	// another name, and the workload that mounts that claim is ready.
	store.objects[roundKey(write.Ref{Group: api.Group, Version: "v1beta1", Kind: "Volume", Namespace: "apps", Name: "data"})] =
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1",
			"kind":       "Volume",
			"metadata":   map[string]any{"name": "data", "namespace": "apps"},
			"spec":       map[string]any{"mobility": string(v1beta1.VolumeMobilityClusterMovable)},
			"status":     map[string]any{"boundClaim": "data-migrated"},
		}}
	for _, object := range rendered {
		store.objects[roundKey(referenceOf(objectRefOf(object)))].Object["status"] = map[string]any{"replicas": int64(1), "readyReplicas": int64(1)}
	}
	second := len(store.applies)
	reconcileRound(t, controller, "web")
	secondRound := store.applies[second:]
	if store.status == nil {
		t.Fatal("the recovery round wrote no status")
	}
	if store.status.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q after the volume is bound and the workload is ready, want Healthy", store.status.Health.State)
	}
	if claim := submittedClaimName(t, secondRound); claim != "data-migrated" {
		t.Fatalf("submitted claim name = %q after recovery, want the bound claim", claim)
	}
	assertNoClaimSubmitted(t, secondRound)
	assertVolumeSet(t, store, []string{"data"})
	if store.status.Applied == nil {
		t.Fatal("the recovery round recorded no applied baseline")
	}
	applied := ""
	for _, raw := range store.status.Applied.Render {
		applied += string(raw.Raw)
	}
	if !strings.Contains(applied, `"claimName":"data-migrated"`) {
		t.Fatalf("applied render = %q, want the workload mounted on the bound claim", applied)
	}
}

// submittedClaimName reads the claim one round's submissions use for the
// workload. It reads only that round, so a case never judges a previous round's
// document as this round's write.
func submittedClaimName(t *testing.T, submitted []*unstructured.Unstructured) string {
	t.Helper()
	for index := len(submitted) - 1; index >= 0; index-- {
		object := submitted[index]
		if object.GetKind() != "Deployment" {
			continue
		}
		volumes, _, _ := unstructured.NestedSlice(object.Object, "spec", "template", "spec", "volumes")
		if len(volumes) != 1 {
			t.Fatalf("the submitted workload carries %d volumes, want one", len(volumes))
		}
		entry, _ := volumes[0].(map[string]any)
		claim, _, _ := unstructured.NestedString(entry, "persistentVolumeClaim", "claimName")
		return claim
	}
	t.Fatal("the round submitted no workload")
	return ""
}

// assertNoClaimSubmitted refuses a round that wrote a claim of its own: the
// declared volume stays the user's object (C-32, KOSD-TC-225).
func assertNoClaimSubmitted(t *testing.T, submitted []*unstructured.Unstructured) {
	t.Helper()
	for _, object := range submitted {
		if object.GetKind() == "PersistentVolumeClaim" {
			t.Fatalf("the round submitted the claim %q; the declared volume is the user's object",
				object.GetName())
		}
	}
}

// assertNoApplicationRewrite refuses a round that submitted the installed
// application with another volume set: a reconcile that backfills the
// definition's current defaults would show up here even if it kept the applied
// render (C-32, KOSD-TC-224).
func assertNoApplicationRewrite(t *testing.T, store *roundStore, from int, want []string) {
	t.Helper()
	for _, object := range store.applies[from:] {
		if object.GetKind() != "Application" {
			continue
		}
		volumes, _, err := unstructured.NestedStringSlice(object.Object, "spec", "volumes")
		if err != nil || !slices.Equal(volumes, want) {
			t.Fatalf("the round rewrote the installed volume set: %v, want %v", volumes, want)
		}
	}
}

// assertVolumeSet checks the installed application's exact volume list.
func assertVolumeSet(t *testing.T, store *roundStore, want []string) {
	t.Helper()
	got, _, err := unstructured.NestedStringSlice(storedApplicationOf(t, store).Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the installed volume set: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want %v", got, want)
	}
}
