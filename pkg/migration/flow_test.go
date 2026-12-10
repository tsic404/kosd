package migration

import (
	"context"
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
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// flowStore is an in-memory Store: one migration round reads and writes
// unstructured objects without an API server.
type flowStore struct {
	kernel       map[string]*unstructured.Unstructured
	objects      map[string]*unstructured.Unstructured
	lists        map[string][]unstructured.Unstructured
	statusWrites int
	events       []string
}

func newFlowStore() *flowStore {
	return &flowStore{
		kernel:  map[string]*unstructured.Unstructured{},
		objects: map[string]*unstructured.Unstructured{},
		lists:   map[string][]unstructured.Unstructured{},
	}
}

func kernelKey(kind, namespace, name string) string {
	return kind + "/" + namespace + "/" + name
}

func resourceKey(resource schema.GroupVersionResource, namespace, name string) string {
	return resource.String() + "/" + namespace + "/" + name
}

// Get implements Store.
func (s *flowStore) Get(_ context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	object, ok := s.kernel[kernelKey(ref.Kind, ref.Namespace, ref.Name)]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: ref.Group, Resource: ref.Kind}, ref.Name)
	}
	return object.DeepCopy(), nil
}

// GetResource implements Store.
func (s *flowStore) GetResource(_ context.Context, resource schema.GroupVersionResource, namespace, name string) (*unstructured.Unstructured, error) {
	object, ok := s.objects[resourceKey(resource, namespace, name)]
	if !ok {
		return nil, apierrors.NewNotFound(resource.GroupResource(), name)
	}
	return object.DeepCopy(), nil
}

// List implements Store.
func (s *flowStore) List(_ context.Context, resource schema.GroupVersionResource, namespace, _ string) ([]unstructured.Unstructured, error) {
	return append([]unstructured.Unstructured(nil), s.lists[resourceKey(resource, namespace, "")]...), nil
}

// CreateClaim implements Store.
func (s *flowStore) CreateClaim(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	s.objects[resourceKey(pvcResource, document.GetNamespace(), document.GetName())] = document.DeepCopy()
	return document, nil
}

// DeleteClaim implements Store.
func (s *flowStore) DeleteClaim(_ context.Context, ref write.Ref) error {
	delete(s.objects, resourceKey(pvcResource, ref.Namespace, ref.Name))
	return nil
}

// CreateJob implements Store.
func (s *flowStore) CreateJob(_ context.Context, namespace string, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	s.objects[resourceKey(jobResource, namespace, document.GetName())] = document.DeepCopy()
	return document, nil
}

// DeleteJob implements Store.
func (s *flowStore) DeleteJob(_ context.Context, _ string, ref write.Ref) error {
	delete(s.objects, resourceKey(jobResource, ref.Namespace, ref.Name))
	return nil
}

// MarkOn implements Store.
func (s *flowStore) MarkOn(_ context.Context, current *unstructured.Unstructured, set map[string]string, remove []string) (*unstructured.Unstructured, error) {
	updated := current.DeepCopy()
	labels := updated.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	for key, value := range set {
		labels[key] = value
	}
	for _, key := range remove {
		delete(labels, key)
	}
	updated.SetLabels(labels)
	s.objects[resourceKey(pvcResource, updated.GetNamespace(), updated.GetName())] = updated
	return updated, nil
}

// ApplyStatus implements Store.
func (s *flowStore) ApplyStatus(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	status, _, err := unstructured.NestedMap(document.Object, "status")
	if err != nil {
		return nil, err
	}
	stored, ok := s.kernel[kernelKey("VolumeMigration", document.GetNamespace(), document.GetName())]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: api.Group, Resource: "volumemigrations"}, document.GetName())
	}
	s.statusWrites++
	stored.Object["status"] = status
	return stored.DeepCopy(), nil
}

// ApplyVolumeStatus implements Store.
func (s *flowStore) ApplyVolumeStatus(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	status, _, err := unstructured.NestedMap(document.Object, "status")
	if err != nil {
		return nil, err
	}
	stored, ok := s.kernel[kernelKey("Volume", document.GetNamespace(), document.GetName())]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: api.Group, Resource: "volumes"}, document.GetName())
	}
	current, _, err := unstructured.NestedMap(stored.Object, "status")
	if err != nil {
		return nil, err
	}
	if current == nil {
		current = map[string]any{}
	}
	for key, value := range status {
		current[key] = value
	}
	stored.Object["status"] = current
	return stored.DeepCopy(), nil
}

// SetFinalizers implements Store.
func (s *flowStore) SetFinalizers(_ context.Context, ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
	stored, ok := s.kernel[kernelKey(ref.Kind, ref.Namespace, ref.Name)]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: ref.Group, Resource: ref.Kind}, ref.Name)
	}
	values := make([]any, 0, len(finalizers))
	for _, finalizer := range finalizers {
		values = append(values, finalizer)
	}
	stored.Object["metadata"].(map[string]any)["finalizers"] = values
	return stored.DeepCopy(), nil
}

// RecordEvent implements Store.
func (s *flowStore) RecordEvent(_ context.Context, _ *unstructured.Unstructured, _, reason, _ string, _ time.Time) error {
	s.events = append(s.events, reason)
	return nil
}

// seed stores one kernel object by its kind.
func (s *flowStore) seed(object *unstructured.Unstructured) {
	s.kernel[kernelKey(object.GetKind(), object.GetNamespace(), object.GetName())] = object
}

// seedResource stores one native object under its resource.
func (s *flowStore) seedResource(resource schema.GroupVersionResource, object *unstructured.Unstructured) {
	s.objects[resourceKey(resource, object.GetNamespace(), object.GetName())] = object
}

// seedList stores the list a round reads for one resource.
func (s *flowStore) seedList(resource schema.GroupVersionResource, objects ...unstructured.Unstructured) {
	s.lists[resourceKey(resource, "", "")] = objects
}

// status decodes the stored migration status.
func (s *flowStore) status(t *testing.T) v1beta1.VolumeMigrationStatus {
	t.Helper()
	stored, ok := s.kernel[kernelKey("VolumeMigration", "default", "move")]
	if !ok {
		t.Fatal("the migration is not stored")
	}
	migration := &v1beta1.VolumeMigration{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, migration); err != nil {
		t.Fatalf("decode the migration: %v", err)
	}
	return migration.Status
}

// volumeStatus decodes the stored volume status.
func (s *flowStore) volumeStatus(t *testing.T) v1beta1.VolumeStatus {
	t.Helper()
	stored, ok := s.kernel[kernelKey("Volume", "default", "data")]
	if !ok {
		t.Fatal("the volume is not stored")
	}
	volume := &v1beta1.Volume{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, volume); err != nil {
		t.Fatalf("decode the volume: %v", err)
	}
	return volume.Status
}

// maybeVolumeStatus decodes the stored volume status when the volume exists.
func (s *flowStore) maybeVolumeStatus(t *testing.T) (v1beta1.VolumeStatus, bool) {
	t.Helper()
	if _, ok := s.kernel[kernelKey("Volume", "default", "data")]; !ok {
		return v1beta1.VolumeStatus{}, false
	}
	return s.volumeStatus(t), true
}

// hasObject reports whether one resource holds the named object.
func (s *flowStore) hasObject(resource schema.GroupVersionResource, name string) bool {
	_, ok := s.objects[resourceKey(resource, "default", name)]
	return ok
}

// condition returns one condition of the stored migration.
func (s *flowStore) condition(t *testing.T, conditionType string) *metav1.Condition {
	t.Helper()
	for index := range s.status(t).Conditions {
		condition := &s.status(t).Conditions[index]
		if condition.Type == conditionType {
			return condition
		}
	}
	return nil
}

// migrationObject renders one migration in the default namespace.
func migrationObject(status v1beta1.VolumeMigrationStatus) *v1beta1.VolumeMigration {
	return &v1beta1.VolumeMigration{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "VolumeMigration"},
		ObjectMeta: metav1.ObjectMeta{Name: "move", Namespace: "default", UID: "uid-migration", Generation: 3},
		Spec: v1beta1.VolumeMigrationSpec{
			Volume:             "data",
			TargetStorageClass: "fast",
			Window:             v1beta1.MigrationWindow{Duration: "30m"},
		},
		Status: status,
	}
}

// seedMigration stores one migration.
func (s *flowStore) seedMigration(migration *v1beta1.VolumeMigration) {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(migration)
	if err != nil {
		panic(err)
	}
	s.seed(&unstructured.Unstructured{Object: raw})
}

// seedVolume stores one bound volume.
func (s *flowStore) seedVolume(phase, boundClaim, class string) {
	volume := &v1beta1.Volume{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "default", UID: "uid-volume"},
		Spec:       v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi", StorageClass: class},
		Status:     v1beta1.VolumeStatus{BoundClaim: boundClaim},
	}
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(volume)
	if err != nil {
		panic(err)
	}
	object := &unstructured.Unstructured{Object: raw}
	unstructured.SetNestedField(object.Object, phase, "status", "phase")
	s.seed(object)
}

// claimObject renders one claim.
func claimObject(name, class, capacity string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec": map[string]any{
			"storageClassName": class,
			"accessModes":      []any{"ReadWriteOnce"},
			"resources":        map[string]any{"requests": map[string]any{"storage": capacity}},
		},
	}}
}

// seedBase stores the volume, its source claim and the target class every case
// needs.
func (s *flowStore) seedBase() {
	s.seedVolume("Bound", "data", "fast")
	s.seedResource(pvcResource, claimObject("data", "slow", "1Gi"))
	s.seedResource(storageClassResource, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.k8s.io/v1",
		"kind":       "StorageClass",
		"metadata":   map[string]any{"name": "fast"},
	}})
}

// flowController builds a controller with a fixed clock.
func flowController(store *flowStore, now time.Time, image string) *Controller {
	return NewController(store, Options{RunnerImage: image, Clock: func() time.Time { return now }})
}

// reconcileMigration runs one round and fails the test on error.
func reconcileMigration(t *testing.T, controller *Controller) {
	t.Helper()
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{
		Kind: "VolumeMigration", Namespace: "default", Name: "move",
	}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

// requirePhase requires the stored phase.
func requirePhase(t *testing.T, store *flowStore, want string) {
	t.Helper()
	if phase := store.status(t).Phase; phase != want {
		t.Fatalf("phase = %q, want %q (failure %+v)", phase, want, store.status(t).Failure)
	}
}

// requireFailure requires the recorded failure phase and a message fragment.
func requireFailure(t *testing.T, store *flowStore, phase, fragment string) {
	t.Helper()
	failure := store.status(t).Failure
	if failure == nil {
		t.Fatalf("the migration records no failure, want %s", phase)
	}
	if failure.Phase != phase || !strings.Contains(failure.Message, fragment) {
		t.Fatalf("failure = %+v, want phase %q naming %q", failure, phase, fragment)
	}
}

// requireCondition requires one condition whose message names a fragment.
func requireCondition(t *testing.T, store *flowStore, conditionType, fragment string) {
	t.Helper()
	condition := store.condition(t, conditionType)
	if condition == nil {
		t.Fatalf("no %s condition in %+v", conditionType, store.status(t).Conditions)
	}
	if !strings.Contains(condition.Message, fragment) {
		t.Fatalf("%s = %+v, want a message naming %q", conditionType, condition, fragment)
	}
}

// requireFailureCondition requires one condition whose True value reports a
// failure.
func requireFailureCondition(t *testing.T, store *flowStore, conditionType, fragment string) {
	t.Helper()
	requireCondition(t, store, conditionType, fragment)
	if condition := store.condition(t, conditionType); condition.Status != metav1.ConditionTrue {
		t.Fatalf("%s = %+v, want True", conditionType, condition)
	}
}

// TestPreflight__InvalidRequestFailsWithInvalidSpecAndTouchesNothing covers the
// request the flow refuses before it changes anything (KOSD-TC-41, C-40).
func TestPreflight__InvalidRequestFailsWithInvalidSpecAndTouchesNothing(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		mutate func(store *flowStore, migration *v1beta1.VolumeMigration)
		want   string
	}{
		{
			name: "volume is required",
			mutate: func(_ *flowStore, migration *v1beta1.VolumeMigration) {
				migration.Spec.Volume = ""
			},
			want: "volume is required",
		},
		{
			name: "target storage class is required",
			mutate: func(_ *flowStore, migration *v1beta1.VolumeMigration) {
				migration.Spec.TargetStorageClass = ""
			},
			want: "targetStorageClass is required",
		},
		{
			name: "window is not a positive duration",
			mutate: func(_ *flowStore, migration *v1beta1.VolumeMigration) {
				migration.Spec.Window.Duration = "-5m"
			},
			want: "is not a positive duration",
		},
		{
			name: "volume does not exist",
			mutate: func(store *flowStore, _ *v1beta1.VolumeMigration) {
				delete(store.kernel, kernelKey("Volume", "default", "data"))
			},
			want: `volume "data" does not exist`,
		},
		{
			name: "target policy is not the declared policy",
			mutate: func(store *flowStore, _ *v1beta1.VolumeMigration) {
				store.seedVolume("Bound", "data", "slow")
			},
			want: "is not the policy the volume declares",
		},
		{
			name: "volume is not bound",
			mutate: func(store *flowStore, _ *v1beta1.VolumeMigration) {
				store.seedVolume("Pending", "", "fast")
			},
			want: "is not bound",
		},
		{
			name: "source claim is missing",
			mutate: func(store *flowStore, _ *v1beta1.VolumeMigration) {
				delete(store.objects, resourceKey(pvcResource, "default", "data"))
			},
			want: `the claim "data" the volume is bound to is missing`,
		},
		{
			name: "volume already uses the target policy",
			mutate: func(store *flowStore, _ *v1beta1.VolumeMigration) {
				store.seedResource(pvcResource, claimObject("data", "fast", "1Gi"))
			},
			want: "is already bound with the target policy",
		},
		{
			name: "target storage class is missing",
			mutate: func(store *flowStore, _ *v1beta1.VolumeMigration) {
				delete(store.objects, resourceKey(storageClassResource, "", "fast"))
			},
			want: `storage class "fast" does not exist`,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFlowStore()
			store.seedBase()
			migration := migrationObject(v1beta1.VolumeMigrationStatus{})
			test.mutate(store, migration)
			store.seedMigration(migration)
			before, existed := store.maybeVolumeStatus(t)

			reconcileMigration(t, flowController(store, now, "runner:1"))

			requirePhase(t, store, PhaseFailed)
			requireFailure(t, store, PhasePreflight, test.want)
			requireFailureCondition(t, store, ConditionInvalidSpec, test.want)
			if store.status(t).RollbackPoint != "" {
				t.Fatalf("an unattemptable request wrote a rollback point %q", store.status(t).RollbackPoint)
			}
			if store.hasObject(pvcResource, "move-target") || store.hasObject(jobResource, "move-target-copy") {
				t.Fatal("an unattemptable request created the target claim or a step Job")
			}
			after, present := store.maybeVolumeStatus(t)
			if present != existed || (present && (after.BoundClaim != before.BoundClaim || after.StorageClass != before.StorageClass)) {
				t.Fatalf("an unattemptable request wrote the binding %+v", after)
			}
		})
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestPreflight__MissingRunnerImageRefusesTheRequest states that a request
// without a runnable step never creates a Job that cannot run (C-40).
func TestPreflight__MissingRunnerImageRefusesTheRequest(t *testing.T) {
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{}))

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), ""))

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhasePreflight, "no migration runner image is configured")
	if store.hasObject(jobResource, "move-target-copy") {
		t.Fatal("a request without a runner image created a step Job")
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestPreflight__RecordsTheRollbackPointAndTheSourceBinding states what the
// attempt starts from: the binding a rollback returns to and the window it
// counts from (C-40).
func TestPreflight__RecordsTheRollbackPointAndTheSourceBinding(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{}))

	reconcileMigration(t, flowController(store, now, "runner:1"))

	status := store.status(t)
	requirePhase(t, store, PhaseQuiesce)
	if status.RollbackPoint != PhaseQuiesce {
		t.Fatalf("rollback point = %q, want Quiesce", status.RollbackPoint)
	}
	if status.SourceClaim != "data" || status.TargetClaim != "move-target" {
		t.Fatalf("claims = %q -> %q, want data -> move-target", status.SourceClaim, status.TargetClaim)
	}
	if status.WindowStartedAt == nil || !status.WindowStartedAt.Time.Equal(now) {
		t.Fatalf("window started at %v, want %v", status.WindowStartedAt, now)
	}
	volume := store.volumeStatus(t)
	if volume.BoundClaim != "data" || volume.StorageClass != "slow" {
		t.Fatalf("binding = %q/%q, want data/slow", volume.BoundClaim, volume.StorageClass)
	}
	requireCondition(t, store, api.ConditionReconciled, "waiting for the workloads")
}

// KOSD-TC-48 / KOSD-AC-24
// TestPreflight__WaitsForAFutureWindow states that a window that has not opened
// changes nothing but the request's own wait (C-40).
func TestPreflight__WaitsForAFutureWindow(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	start := now.Add(time.Hour)
	store := newFlowStore()
	store.seedBase()
	migration := migrationObject(v1beta1.VolumeMigrationStatus{})
	migration.Spec.Window.Start = &metav1.Time{Time: start}
	store.seedMigration(migration)

	reconcileMigration(t, flowController(store, now, "runner:1"))

	status := store.status(t)
	requirePhase(t, store, PhasePreflight)
	if status.Failure != nil {
		t.Fatalf("a waiting window recorded a failure: %+v", status.Failure)
	}
	if status.WindowStartedAt != nil {
		t.Fatal("a waiting window started the downtime clock")
	}
	if volume := store.volumeStatus(t); volume.BoundClaim != "data" {
		t.Fatalf("a waiting window wrote the binding %+v", volume)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestPreflight__ClosedWindowFailsWithoutChangingTheVolume states that a window
// that closed before quiesce ends the attempt untouched (C-40).
func TestPreflight__ClosedWindowFailsWithoutChangingTheVolume(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	closed := now.Add(-time.Hour)
	store := newFlowStore()
	store.seedBase()
	migration := migrationObject(v1beta1.VolumeMigrationStatus{})
	migration.Spec.Window.Start = &metav1.Time{Time: closed}
	store.seedMigration(migration)

	reconcileMigration(t, flowController(store, now, "runner:1"))

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhasePreflight, "the window closed before the migration could quiesce")
	requireFailureCondition(t, store, ConditionInvalidSpec, "nothing was changed")
	if volume := store.volumeStatus(t); volume.BoundClaim != "data" || volume.StorageClass != "" {
		t.Fatalf("a closed window wrote the binding %+v", volume)
	}
}

// quiesceStore builds a round in Quiesce with one application that declares
// the volume.
func quiesceStore(t *testing.T, rendered []any, holdsVolume bool) *flowStore {
	t.Helper()
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:           PhaseQuiesce,
		SourceClaim:     "data",
		TargetClaim:     "move-target",
		RollbackPoint:   PhaseQuiesce,
		WindowStartedAt: &metav1.Time{Time: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)},
	}))
	volumes := []any{}
	if holdsVolume {
		volumes = append(volumes, "data")
	}
	store.seedList(applicationResource, unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "media", "namespace": "elsewhere"},
		"spec": map[string]any{
			"namespace": "default",
			"volumes":   volumes,
		},
		"status": map[string]any{"rendered": rendered},
	}})
	return store
}

// deploymentRef is one rendered scalable workload reference.
func deploymentRef(name string) map[string]any {
	return map[string]any{"group": "apps", "version": "v1", "kind": "Deployment", "name": name, "namespace": "default"}
}

// seedDeployment stores one rendered Deployment.
func (s *flowStore) seedDeployment(name string, replicas any, ready any) {
	spec := map[string]any{}
	if replicas != nil {
		spec["replicas"] = replicas
	}
	status := map[string]any{}
	if ready != nil {
		status["readyReplicas"] = ready
	}
	s.seed(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec":       spec,
		"status":     status,
	}})
}

// TestQuiesce__WaitsOnlyForWorkloadsOfApplicationsThatDeclareTheVolume covers
// the condition that moves the flow on: every scalable workload of every
// declaring application asked for zero and reports none ready (C-40, C-66,
// KOSD-TC-123).
func TestQuiesce__WaitsOnlyForWorkloadsOfApplicationsThatDeclareTheVolume(t *testing.T) {
	cases := []struct {
		name     string
		rendered []any
		holds    bool
		seed     func(store *flowStore)
		want     string
	}{
		{
			name:     "a running workload keeps the flow in quiesce",
			rendered: []any{deploymentRef("web")},
			holds:    true,
			seed: func(store *flowStore) {
				store.seedDeployment("web", int64(2), int64(0))
			},
			want: PhaseQuiesce,
		},
		{
			name:     "an unset replica count is not a stop",
			rendered: []any{deploymentRef("web")},
			holds:    true,
			seed: func(store *flowStore) {
				store.seedDeployment("web", nil, nil)
			},
			want: PhaseQuiesce,
		},
		{
			name:     "a workload that disappeared no longer blocks",
			rendered: []any{deploymentRef("web")},
			holds:    true,
			seed:     func(*flowStore) {},
			want:     PhaseCopy,
		},
		{
			name:     "an application that does not declare the volume is ignored",
			rendered: []any{deploymentRef("web")},
			holds:    false,
			seed: func(store *flowStore) {
				store.seedDeployment("web", int64(2), int64(2))
			},
			want: PhaseCopy,
		},
		{
			name:     "a non-scalable rendered kind is not waited for",
			rendered: []any{map[string]any{"group": "", "version": "v1", "kind": "Service", "name": "web", "namespace": "default"}},
			holds:    true,
			seed:     func(*flowStore) {},
			want:     PhaseCopy,
		},
		{
			name:     "a stopped workload releases the phase",
			rendered: []any{deploymentRef("web")},
			holds:    true,
			seed: func(store *flowStore) {
				store.seedDeployment("web", int64(0), int64(0))
			},
			want: PhaseCopy,
		},
	}
	now := time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC)
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := quiesceStore(t, test.rendered, test.holds)
			test.seed(store)
			reconcileMigration(t, flowController(store, now, "runner:1"))
			requirePhase(t, store, test.want)
			if test.want == PhaseCopy && store.status(t).RollbackPoint != PhaseCopy {
				t.Fatalf("rollback point = %q, want Copy", store.status(t).RollbackPoint)
			}
		})
	}
}

// KOSD-TC-123 / KOSD-AC-61
// TestQuiesce__ExpiredWindowRollsBackToTheSourceBinding states the failure
// record and the rollback of the first phase that wrote a rollback point
// (C-40).
func TestQuiesce__ExpiredWindowRollsBackToTheSourceBinding(t *testing.T) {
	now := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	store := quiesceStore(t, []any{deploymentRef("web")}, true)
	store.seedDeployment("web", int64(2), int64(1))
	migration := migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:           PhaseQuiesce,
		SourceClaim:     "data",
		TargetClaim:     "move-target",
		RollbackPoint:   PhaseQuiesce,
		WindowStartedAt: &metav1.Time{Time: now.Add(-31 * time.Minute)},
	})
	store = newFlowStore()
	store.seedBase()
	store.seedMigration(migration)

	reconcileMigration(t, flowController(store, now, "runner:1"))

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhaseQuiesce, "the downtime window expired")
	if store.status(t).RollbackPoint != "" {
		t.Fatalf("a rolled-back attempt kept the rollback point %q", store.status(t).RollbackPoint)
	}
	requireFailureCondition(t, store, ConditionFailed, "downtime window expired")
	if volume := store.volumeStatus(t); volume.BoundClaim != "data" || volume.StorageClass != "slow" {
		t.Fatalf("rollback binding = %q/%q, want data/slow", volume.BoundClaim, volume.StorageClass)
	}
}

// copyStore builds a round in Copy with everything the phase resolves.
func copyStore(t *testing.T) *flowStore {
	t.Helper()
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:           PhaseCopy,
		SourceClaim:     "data",
		TargetClaim:     "move-target",
		RollbackPoint:   PhaseCopy,
		WindowStartedAt: &metav1.Time{Time: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)},
	}))
	return store
}

// KOSD-TC-48 / KOSD-AC-24
// TestCopy__CreatesTheTargetClaimAndTheCopyJobOnce describes the target
// declaration and the step Job the flow owns: the source's size and mode under
// the target policy, and a Job whose arguments are the step and the two claims
// (C-04, C-40).
func TestCopy__CreatesTheTargetClaimAndTheCopyJobOnce(t *testing.T) {
	store := copyStore(t)
	controller := flowController(store, time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC), "runner:1")

	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseCopy)

	target := store.objects[resourceKey(pvcResource, "default", "move-target")]
	if target == nil {
		t.Fatal("the copy phase created no target claim")
	}
	class, _, _ := unstructured.NestedString(target.Object, "spec", "storageClassName")
	size, _, _ := unstructured.NestedString(target.Object, "spec", "resources", "requests", "storage")
	modes, _, _ := unstructured.NestedStringSlice(target.Object, "spec", "accessModes")
	if class != "fast" || size != "1Gi" || len(modes) != 1 || modes[0] != "ReadWriteOnce" {
		t.Fatalf("target claim = class %q size %q modes %v, want fast/1Gi/[ReadWriteOnce]", class, size, modes)
	}
	if target.GetLabels()[markers.OwnerUID] != "uid-migration" {
		t.Fatalf("target owner = %q, want the migration UID", target.GetLabels()[markers.OwnerUID])
	}

	job := store.objects[resourceKey(jobResource, "default", "move-target-copy")]
	if job == nil {
		t.Fatal("the copy phase created no copy Job")
	}
	if job.GetLabels()[markers.OwnerUID] != "uid-migration" {
		t.Fatalf("copy Job owner = %q", job.GetLabels()[markers.OwnerUID])
	}
	containers, _, _ := unstructured.NestedSlice(job.Object, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("copy Job has %d containers, want 1", len(containers))
	}
	container, _ := containers[0].(map[string]any)
	args, _, _ := unstructured.NestedStringSlice(container, "args")
	if len(args) != 3 || args[0] != StepCopy || args[1] != sourceMountPath || args[2] != targetMountPath {
		t.Fatalf("copy Job args = %v, want the step and the two mount paths", args)
	}
	mounts, _, _ := unstructured.NestedSlice(container, "volumeMounts")
	for _, raw := range mounts {
		mount, _ := raw.(map[string]any)
		if mount["name"] == "source" {
			if readOnly, _, _ := unstructured.NestedBool(mount, "readOnly"); !readOnly {
				t.Fatal("the source claim is not mounted read-only")
			}
		}
	}

	// A repeated round observes the Job it owns instead of creating a second.
	reconcileMigration(t, controller)
	if store.status(t).Phase != PhaseCopy {
		t.Fatalf("phase = %q, want Copy while the Job runs", store.status(t).Phase)
	}
	requireCondition(t, store, api.ConditionReconciled, "copy Job is running")

	// The round wrote exactly one claim and one Job.
	claims := 0
	for key := range store.objects {
		if strings.HasPrefix(key, pvcResource.String()+"/default/") {
			claims++
		}
	}
	if claims != 2 {
		t.Fatalf("%d claims stored, want the source and one target", claims)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestCopy__ForeignTargetClaimFailsTheAttempt states that a claim the flow does
// not own under the target name is a problem it cannot fix (C-04, C-40).
func TestCopy__ForeignTargetClaimFailsTheAttempt(t *testing.T) {
	store := copyStore(t)
	foreign := claimObject("move-target", "fast", "1Gi")
	foreign.SetLabels(map[string]string{markers.OwnerUID: "someone-else"})
	store.seedResource(pvcResource, foreign)

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC), "runner:1"))

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhaseCopy, `the claim "move-target" exists and is not this migration's target`)
	if store.hasObject(jobResource, "move-target-copy") {
		t.Fatal("a refused target claim still created the copy Job")
	}
}

// setJobCondition writes a step Job outcome the way the runner reports it.
func (s *flowStore) setJobCondition(step, conditionType, message string) {
	job, ok := s.objects[resourceKey(jobResource, "default", "move-target-"+step)]
	if !ok {
		panic("the step Job does not exist: " + step)
	}
	job.Object["status"] = map[string]any{"conditions": []any{map[string]any{
		"type": conditionType, "status": "True", "message": message,
	}}}
}

// KOSD-TC-48 / KOSD-AC-24
// TestCopy__FailedJobRollsBackTheTargetAndTheBinding states the rollback unit:
// the step Jobs and the target claim go away and the volume returns to the
// claim the attempt started from (C-40).
func TestCopy__FailedJobRollsBackTheTargetAndTheBinding(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 10, 0, 0, time.UTC)
	store := copyStore(t)
	controller := flowController(store, now, "runner:1")
	reconcileMigration(t, controller)
	store.setJobCondition(StepCopy, "Failed", "the target class refuses writes")

	reconcileMigration(t, controller)

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhaseCopy, "the copy Job failed: the target class refuses writes")
	if store.hasObject(pvcResource, "move-target") {
		t.Fatal("the rollback left the target claim behind")
	}
	if store.hasObject(jobResource, "move-target-copy") {
		t.Fatal("the rollback left the step Job behind")
	}
	if volume := store.volumeStatus(t); volume.BoundClaim != "data" || volume.StorageClass != "slow" {
		t.Fatalf("rollback binding = %q/%q, want data/slow", volume.BoundClaim, volume.StorageClass)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestCopy__CompletedJobAdvancesToVerify states the only exit from Copy (C-40).
func TestCopy__CompletedJobAdvancesToVerify(t *testing.T) {
	store := copyStore(t)
	controller := flowController(store, time.Date(2026, 12, 1, 10, 10, 0, 0, time.UTC), "runner:1")
	reconcileMigration(t, controller)
	store.setJobCondition(StepCopy, "Complete", "")

	reconcileMigration(t, controller)

	requirePhase(t, store, PhaseVerify)
	if store.status(t).RollbackPoint != PhaseVerify {
		t.Fatalf("rollback point = %q, want Verify", store.status(t).RollbackPoint)
	}
}

// verifyStore builds a round in Verify over an existing target claim.
func verifyStore(t *testing.T) *flowStore {
	t.Helper()
	store := copyStore(t)
	store.seedResource(pvcResource, claimObject("move-target", "fast", "1Gi"))
	migration := migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:           PhaseVerify,
		SourceClaim:     "data",
		TargetClaim:     "move-target",
		RollbackPoint:   PhaseVerify,
		WindowStartedAt: &metav1.Time{Time: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)},
	})
	store.seedMigration(migration)
	return store
}

// KOSD-TC-48 / KOSD-AC-24
// TestVerify__FailedJobFailsTheAttemptInsteadOfCuttingOver states why
// verification exists: a target that does not match the source never reaches
// the cutover (C-40).
func TestVerify__FailedJobFailsTheAttemptInsteadOfCuttingOver(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 10, 0, 0, time.UTC)
	store := verifyStore(t)
	controller := flowController(store, now, "runner:1")
	reconcileMigration(t, controller)
	if store.status(t).Phase != PhaseVerify {
		t.Fatalf("phase = %q, want Verify while the Job runs", store.status(t).Phase)
	}
	store.setJobCondition(StepVerify, "Failed", "an extra file appeared")

	reconcileMigration(t, controller)

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhaseVerify, "the verification Job failed: an extra file appeared")
	requireFailureCondition(t, store, ConditionFailed, "an extra file appeared")
	if volume := store.volumeStatus(t); volume.BoundClaim != "data" {
		t.Fatalf("a failed verification left the binding at %q", volume.BoundClaim)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestCutover__RefusesToCutOverWithoutABoundTargetClaim covers the two facts
// cutover insists on before it writes the binding (C-40).
func TestCutover__RefusesToCutOverWithoutABoundTargetClaim(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 10, 0, 0, time.UTC)
	reachCutover := func(t *testing.T) (*flowStore, *Controller) {
		t.Helper()
		store := verifyStore(t)
		controller := flowController(store, now, "runner:1")
		reconcileMigration(t, controller)
		store.setJobCondition(StepVerify, "Complete", "")
		reconcileMigration(t, controller)
		requirePhase(t, store, PhaseCutover)
		return store, controller
	}

	t.Run("missing target claim fails", func(t *testing.T) {
		store, controller := reachCutover(t)
		delete(store.objects, resourceKey(pvcResource, "default", "move-target"))
		reconcileMigration(t, controller)
		requirePhase(t, store, PhaseFailed)
		requireFailure(t, store, PhaseCutover, "the target claim is missing")
	})

	t.Run("unbound target claim waits", func(t *testing.T) {
		store, controller := reachCutover(t)
		reconcileMigration(t, controller)
		requirePhase(t, store, PhaseCutover)
		requireCondition(t, store, api.ConditionReconciled, "not bound yet")
		if condition := store.condition(t, api.ConditionReconciled); condition.Status != metav1.ConditionFalse {
			t.Fatalf("Reconciled = %+v, want False while the claim is unbound", condition)
		}
		if volume := store.volumeStatus(t); volume.BoundClaim != "data" {
			t.Fatalf("an unbound target cut the binding over to %q", volume.BoundClaim)
		}
	})
}

// TestSixPhaseFlow__ReachesSucceededWithTheSourceReleasedAndTheBindingCutOver
// drives one migration through all six phases and checks each transition's
// observable fact, the step Jobs, the cut-over binding and the release marker
// (KOSD-TC-123, C-40).
func TestSixPhaseFlow__ReachesSucceededWithTheSourceReleasedAndTheBindingCutOver(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	store := newFlowStore()
	store.seedBase()
	store.seedList(applicationResource, unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "media", "namespace": "default"},
		"spec":       map[string]any{"namespace": "default", "volumes": []any{"data"}},
		"status":     map[string]any{"rendered": []any{deploymentRef("web")}},
	}})
	store.seedDeployment("web", int64(0), int64(0))
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{}))
	controller := flowController(store, now, "runner:1")

	// Preflight -> Quiesce.
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseQuiesce)

	// Quiesce -> Copy.
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseCopy)

	// Copy creates the target and the Job, then waits.
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseCopy)
	if !store.hasObject(pvcResource, "move-target") || !store.hasObject(jobResource, "move-target-copy") {
		t.Fatal("the copy phase did not create its target claim and Job")
	}

	// The copy Job completes; the flow verifies.
	store.setJobCondition(StepCopy, "Complete", "")
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseVerify)

	// Verify creates its own Job and waits.
	reconcileMigration(t, controller)
	if !store.hasObject(jobResource, "move-target-verify") {
		t.Fatal("the verify phase created no verification Job")
	}

	// The verification Job completes; the flow is ready to cut over.
	store.setJobCondition(StepVerify, "Complete", "")
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseCutover)

	// The target binds; the cutover writes the binding.
	bound := claimObject("move-target", "fast", "1Gi")
	unstructured.SetNestedField(bound.Object, "Bound", "status", "phase")
	unstructured.SetNestedField(bound.Object, "pv-target", "spec", "volumeName")
	store.seedResource(pvcResource, bound)
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseCleanup)
	if volume := store.volumeStatus(t); volume.BoundClaim != "move-target" || volume.StorageClass != "fast" {
		t.Fatalf("cut-over binding = %q/%q, want move-target/fast", volume.BoundClaim, volume.StorageClass)
	}

	// Cleanup releases the source, removes the Jobs and completes.
	reconcileMigration(t, controller)
	requirePhase(t, store, PhaseSucceeded)
	status := store.status(t)
	if status.RollbackPoint != "" {
		t.Fatalf("the completed flow keeps the rollback point %q", status.RollbackPoint)
	}
	if status.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q, want Healthy", status.Health.State)
	}
	source := store.objects[resourceKey(pvcResource, "default", "data")]
	if source.GetLabels()[markers.Released] != ReleasedValue {
		t.Fatalf("source claim labels = %v, want the release marker", source.GetLabels())
	}
	if store.hasObject(jobResource, "move-target-copy") || store.hasObject(jobResource, "move-target-verify") {
		t.Fatal("the completed flow left a step Job behind")
	}
	if store.hasObject(pvcResource, "move-target") == false {
		t.Fatal("the completed flow deleted the claim the volume is bound to")
	}
	if len(store.events) != 1 || store.events[0] != EventSourceReleased {
		t.Fatalf("events = %v, want one %s", store.events, EventSourceReleased)
	}
	requireCondition(t, store, api.ConditionReconciled, "the source claim")

	// A settled migration asks for no further round.
	result, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "VolumeMigration", Namespace: "default", Name: "move"})
	if err != nil || result.RequeueAfter != 0 {
		t.Fatalf("a succeeded migration asked for another round: %v %v", result, err)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestCleanup__MissingSourceClaimWaitsInsteadOfCompleting states that a release
// the flow can no longer write keeps it observable (C-40, F6).
func TestCleanup__MissingSourceClaimWaitsInsteadOfCompleting(t *testing.T) {
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:         PhaseCleanup,
		SourceClaim:   "data",
		TargetClaim:   "move-target",
		RollbackPoint: "",
	}))
	delete(store.objects, resourceKey(pvcResource, "default", "data"))

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), "runner:1"))

	requirePhase(t, store, PhaseCleanup)
	requireCondition(t, store, api.ConditionReconciled, "cannot be marked released")
}

// KOSD-TC-48 / KOSD-AC-24
// TestConverge__UnknownPhaseFailsTheMigration states that an unattemptable
// stage is reported instead of retried forever (C-07, C-40).
func TestConverge__UnknownPhaseFailsTheMigration(t *testing.T) {
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{Phase: "Steady"}))

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), "runner:1"))

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhasePreflight, `phase "Steady" is not one of the six stages`)
	requireFailureCondition(t, store, ConditionInvalidSpec, "not one of the six stages")
}

// KOSD-TC-48 / KOSD-AC-24
// TestWriteStatus__RepeatedObservationWritesNothing states C-06's repeat rule:
// a round that resolves the same wait does not rewrite the status.
func TestWriteStatus__RepeatedObservationWritesNothing(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	store := copyStore(t)
	controller := flowController(store, now, "runner:1")

	reconcileMigration(t, controller)
	writes := store.statusWrites
	reconcileMigration(t, controller)

	if store.statusWrites != writes {
		t.Fatalf("a repeat observation wrote the status %d extra times", store.statusWrites-writes)
	}
	if store.status(t).Phase != PhaseCopy {
		t.Fatalf("phase = %q, want Copy", store.status(t).Phase)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestDelete__RemovesTheStepJobsAndTargetThenReleasesTheFinalizer states the
// deletion path before the cutover (C-40).
func TestDelete__RemovesTheStepJobsAndTargetThenReleasesTheFinalizer(t *testing.T) {
	store := copyStore(t)
	controller := flowController(store, time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), "runner:1")
	reconcileMigration(t, controller)
	if !store.hasObject(pvcResource, "move-target") {
		t.Fatal("the copy phase created no target claim")
	}

	migration := migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:         PhaseCopy,
		SourceClaim:   "data",
		TargetClaim:   "move-target",
		RollbackPoint: PhaseCopy,
	})
	migration.Finalizers = []string{Finalizer, "example.com/keep"}
	migration.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC)}
	store.seedMigration(migration)

	reconcileMigration(t, controller)

	if store.hasObject(jobResource, "move-target-copy") {
		t.Fatal("the deletion path left the step Job behind")
	}
	if store.hasObject(pvcResource, "move-target") {
		t.Fatal("the deletion path left the unbound target claim behind")
	}
	stored := store.kernel[kernelKey("VolumeMigration", "default", "move")]
	finalizers := stored.GetFinalizers()
	if len(finalizers) != 1 || finalizers[0] != "example.com/keep" {
		t.Fatalf("finalizers = %v, want only the unrelated gate", finalizers)
	}
	if !store.hasObject(pvcResource, "data") {
		t.Fatal("the deletion path deleted the source claim")
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestDelete__KeepsTheTargetClaimTheVolumeIsBoundTo states delete protection
// after the cutover: the claim belongs to the volume then (C-40, F6).
func TestDelete__KeepsTheTargetClaimTheVolumeIsBoundTo(t *testing.T) {
	store := newFlowStore()
	store.seedBase()
	store.seedVolume("Bound", "move-target", "fast")
	store.seedResource(pvcResource, claimObject("move-target", "fast", "1Gi"))
	migration := migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:       PhaseCleanup,
		SourceClaim: "data",
		TargetClaim: "move-target",
	})
	migration.Finalizers = []string{Finalizer}
	migration.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC)}
	store.seedMigration(migration)

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 6, 0, 0, time.UTC), "runner:1"))

	if !store.hasObject(pvcResource, "move-target") {
		t.Fatal("the deletion path deleted the claim the volume is bound to")
	}
	if finalizers := store.kernel[kernelKey("VolumeMigration", "default", "move")].GetFinalizers(); len(finalizers) != 0 {
		t.Fatalf("finalizers = %v, want the gate released", finalizers)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestDelete__KeepsTheTargetClaimWhenTheVolumeDisappearedAfterTheCutover
// states that the flow never deletes data it cannot prove it still owns
// (C-40, F6).
func TestDelete__KeepsTheTargetClaimWhenTheVolumeDisappearedAfterTheCutover(t *testing.T) {
	store := newFlowStore()
	store.seedResource(pvcResource, claimObject("move-target", "fast", "1Gi"))
	migration := migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:       PhaseSucceeded,
		SourceClaim: "data",
		TargetClaim: "move-target",
	})
	migration.Spec.Volume = "data"
	migration.Finalizers = []string{Finalizer}
	migration.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC)}
	store.seedMigration(migration)

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 6, 0, 0, time.UTC), "runner:1"))

	if !store.hasObject(pvcResource, "move-target") {
		t.Fatal("the deletion path deleted data of a volume it could no longer read")
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestDelete__ReleasesTheFinalizerWhenTheTargetClaimIsAlreadyGone states that a
// missing target is already the wanted state (C-40).
func TestDelete__ReleasesTheFinalizerWhenTheTargetClaimIsAlreadyGone(t *testing.T) {
	store := newFlowStore()
	store.seedBase()
	migration := migrationObject(v1beta1.VolumeMigrationStatus{
		Phase:       PhaseCopy,
		SourceClaim: "data",
		TargetClaim: "move-target",
	})
	migration.Finalizers = []string{Finalizer}
	migration.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 12, 1, 10, 5, 0, 0, time.UTC)}
	store.seedMigration(migration)

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 6, 0, 0, time.UTC), "runner:1"))

	if finalizers := store.kernel[kernelKey("VolumeMigration", "default", "move")].GetFinalizers(); len(finalizers) != 0 {
		t.Fatalf("finalizers = %v, want the gate released", finalizers)
	}
	if !store.hasObject(pvcResource, "data") {
		t.Fatal("the deletion path deleted the source claim")
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestReconcile__AddsTheDeletionGateOnTheFirstRound states that every observed
// migration carries the finalizer the deletion path needs (C-40).
func TestReconcile__AddsTheDeletionGateOnTheFirstRound(t *testing.T) {
	store := newFlowStore()
	store.seedBase()
	store.seedMigration(migrationObject(v1beta1.VolumeMigrationStatus{Phase: PhaseSucceeded}))

	reconcileMigration(t, flowController(store, time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), "runner:1"))

	finalizers := store.kernel[kernelKey("VolumeMigration", "default", "move")].GetFinalizers()
	if len(finalizers) != 1 || finalizers[0] != Finalizer {
		t.Fatalf("finalizers = %v, want the migration gate", finalizers)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestRollback__RestoresThePolicyTheSourceClaimResolved states the actual
// policy a rollback writes back, read from the source claim (C-40).
func TestRollback__RestoresThePolicyTheSourceClaimResolved(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 10, 0, 0, time.UTC)
	store := verifyStore(t)
	controller := flowController(store, now, "runner:1")
	reconcileMigration(t, controller)
	store.setJobCondition(StepVerify, "Failed", "the target differs")

	reconcileMigration(t, controller)

	requirePhase(t, store, PhaseFailed)
	requireFailure(t, store, PhaseVerify, "the target differs")
	if volume := store.volumeStatus(t); volume.BoundClaim != "data" || volume.StorageClass != "slow" {
		t.Fatalf("rollback binding = %q/%q, want data/slow", volume.BoundClaim, volume.StorageClass)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestTargetClaimName__IsDerivedFromTheMigrationName states the stable target
// name a retry addresses (C-06).
func TestTargetClaimName__IsDerivedFromTheMigrationName(t *testing.T) {
	migration := migrationObject(v1beta1.VolumeMigrationStatus{})
	if got := targetClaimName(migration); got != "move-target" {
		t.Fatalf("target claim = %q, want move-target", got)
	}
	if got := jobName("move-target", StepVerify); got != "move-target-verify" {
		t.Fatalf("job name = %q, want move-target-verify", got)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestDesiredJob__StaysUnprivilegedAndMountsOnlyTheClaims states the step
// runner's contract: no API token, a read-only root and the two claims as its
// only input (C-40).
func TestDesiredJob__StaysUnprivilegedAndMountsOnlyTheClaims(t *testing.T) {
	migration := migrationObject(v1beta1.VolumeMigrationStatus{})
	next := &attempt{sourceClaim: "data", targetClaim: "move-target"}
	job := desiredJob(migration, "move-target-copy", StepCopy, "runner:1", next)

	template, _, _ := unstructured.NestedMap(job.Object, "spec", "template", "spec")
	if automount, _, _ := unstructured.NestedBool(template, "automountServiceAccountToken"); automount {
		t.Fatal("the step Job automounts an API token")
	}
	containers, _, _ := unstructured.NestedSlice(template, "containers")
	container, _ := containers[0].(map[string]any)
	security, _ := container["securityContext"].(map[string]any)
	if security["readOnlyRootFilesystem"] != true || security["allowPrivilegeEscalation"] != false {
		t.Fatalf("container security = %v, want a read-only root without privilege escalation", security)
	}
	volumes, _, _ := unstructured.NestedSlice(template, "volumes")
	if len(volumes) != 2 {
		t.Fatalf("step Job volumes = %v, want the source and the target", volumes)
	}
	first, _ := volumes[0].(map[string]any)
	claim, _ := first["persistentVolumeClaim"].(map[string]any)
	if claim["claimName"] != "data" || claim["readOnly"] != true {
		t.Fatalf("source volume = %v, want data read-only", first)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestContains__MatchesOnlyAWholeName guards the declaration check against a
// prefix match (C-40).
func TestContains__MatchesOnlyAWholeName(t *testing.T) {
	if !contains([]string{"data", "logs"}, "data") {
		t.Fatal("an exact name was not found")
	}
	if contains([]string{"database"}, "data") {
		t.Fatal("a prefix matched a whole-name check")
	}
}
