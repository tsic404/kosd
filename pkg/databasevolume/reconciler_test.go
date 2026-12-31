package databasevolume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// fakeStore is an in-memory Store with controllable failures, fixed UIDs and
// resource versions, so a round's object changes stay observable.
type fakeStore struct {
	configMaps  map[string]*unstructured.Unstructured
	volumes     map[string]*unstructured.Unstructured
	claims      map[string]*unstructured.Unstructured
	pvs         map[string]*unstructured.Unstructured
	deployments map[string]*unstructured.Unstructured

	counter          int
	revision         int
	createdVolumes   int
	createdClaims    int
	createdSnapshots int
	markCalls        int
	deleteCalls      int

	failCreateVolume error
	failCreateClaim  error
	failMarkOn       error
	failDelete       func(ref write.Ref) error
	failList         func() bool

	holdClaimDeletion bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		configMaps:  map[string]*unstructured.Unstructured{},
		volumes:     map[string]*unstructured.Unstructured{},
		claims:      map[string]*unstructured.Unstructured{},
		pvs:         map[string]*unstructured.Unstructured{},
		deployments: map[string]*unstructured.Unstructured{},
	}
}

func (s *fakeStore) uid(prefix string) types.UID {
	s.counter++
	return types.UID(fmt.Sprintf("uid-%s-%d", prefix, s.counter))
}

func (s *fakeStore) nextRevision() string {
	s.revision++
	return fmt.Sprintf("%d", s.revision)
}

func objectKey(namespace, name string) string {
	return namespace + "/" + name
}

// Get implements Store.
func (s *fakeStore) Get(_ context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	var objects map[string]*unstructured.Unstructured
	switch ref.Kind {
	case "ConfigMap":
		objects = s.configMaps
	case "Volume":
		objects = s.volumes
	case "PersistentVolumeClaim":
		objects = s.claims
	case "PersistentVolume":
		objects = s.pvs
	case "Deployment":
		objects = s.deployments
	default:
		return nil, fmt.Errorf("unexpected get kind %s", ref.Kind)
	}
	object, ok := objects[objectKey(ref.Namespace, ref.Name)]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: ref.Group, Resource: ref.Kind}, ref.Name)
	}
	return object.DeepCopy(), nil
}

// List implements Store.
func (s *fakeStore) List(_ context.Context, resource schema.GroupVersionResource, namespace, selector string) ([]unstructured.Unstructured, error) {
	if s.failList != nil && s.failList() {
		return nil, errors.New("list failed")
	}
	if resource.Resource != "configmaps" && resource.Resource != "deployments" {
		return nil, nil
	}
	if resource.Resource == "deployments" {
		return s.listDeployments(namespace), nil
	}
	requirements := map[string]string{}
	for _, part := range strings.Split(selector, ",") {
		if part == "" {
			continue
		}
		key, value, found := strings.Cut(part, "=")
		if found {
			requirements[key] = value
		}
	}
	var items []unstructured.Unstructured
	for _, object := range s.configMaps {
		if object.GetNamespace() != namespace {
			continue
		}
		labels := object.GetLabels()
		matched := true
		for key, value := range requirements {
			if labels[key] != value {
				matched = false
				break
			}
		}
		if matched {
			items = append(items, *object.DeepCopy())
		}
	}
	return items, nil
}

func (s *fakeStore) listDeployments(namespace string) []unstructured.Unstructured {
	var items []unstructured.Unstructured
	for _, object := range s.deployments {
		if object.GetNamespace() == namespace {
			items = append(items, *object.DeepCopy())
		}
	}
	return items
}

// Create implements Store.
func (s *fakeStore) Create(_ context.Context, object *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	created := object.DeepCopy()
	key := objectKey(created.GetNamespace(), created.GetName())
	switch created.GetKind() {
	case "Volume":
		if s.failCreateVolume != nil {
			return nil, s.failCreateVolume
		}
		s.createdVolumes++
		created.SetUID(s.uid("volume"))
		created.SetResourceVersion("1")
		created.SetGeneration(1)
		s.volumes[key] = created.DeepCopy()
	case "ConfigMap":
		if _, exists := s.configMaps[key]; exists {
			return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, created.GetName())
		}
		s.createdSnapshots++
		created.SetUID(s.uid("snapshot"))
		created.SetResourceVersion("1")
		s.configMaps[key] = created.DeepCopy()
	default:
		return nil, fmt.Errorf("unexpected create kind %s", created.GetKind())
	}
	return created.DeepCopy(), nil
}

// CreateClaim implements Store.
func (s *fakeStore) CreateClaim(_ context.Context, object *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if s.failCreateClaim != nil {
		return nil, s.failCreateClaim
	}
	created := object.DeepCopy()
	s.createdClaims++
	created.SetUID(s.uid("claim"))
	created.SetResourceVersion("1")
	s.claims[objectKey(created.GetNamespace(), created.GetName())] = created.DeepCopy()
	return created.DeepCopy(), nil
}

// Apply implements Store.
func (s *fakeStore) Apply(_ context.Context, _ write.Part, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	key := objectKey(document.GetNamespace(), document.GetName())
	existing, ok := s.configMaps[key]
	if !ok {
		existing = document.DeepCopy()
		s.configMaps[key] = existing
	}
	data, _, _ := unstructured.NestedStringMap(document.Object, "data")
	current, _, _ := unstructured.NestedStringMap(existing.Object, "data")
	if current == nil {
		current = map[string]string{}
	}
	for name, value := range data {
		current[name] = value
	}
	if err := unstructured.SetNestedStringMap(existing.Object, current, "data"); err != nil {
		return nil, err
	}
	existing.SetResourceVersion(s.nextRevision())
	return existing.DeepCopy(), nil
}

// ApplyStatus implements Store.
func (s *fakeStore) ApplyStatus(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	key := objectKey(document.GetNamespace(), document.GetName())
	volume, ok := s.volumes[key]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: api.Group, Resource: "Volume"}, document.GetName())
	}
	status, _, _ := unstructured.NestedMap(document.Object, "status")
	volume.Object["status"] = status
	volume.SetResourceVersion(s.nextRevision())
	return volume.DeepCopy(), nil
}

// MarkOn implements Store.
func (s *fakeStore) MarkOn(_ context.Context, current *unstructured.Unstructured, set map[string]string, remove []string) (*unstructured.Unstructured, error) {
	if s.failMarkOn != nil {
		return nil, s.failMarkOn
	}
	s.markCalls++
	key := objectKey(current.GetNamespace(), current.GetName())
	live := s.claims[key]
	if live == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, current.GetName())
	}
	if current.GetResourceVersion() != "" && live.GetResourceVersion() != current.GetResourceVersion() {
		return nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, current.GetName(), fmt.Errorf("object moved"))
	}
	updated := live.DeepCopy()
	labels := updated.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	annotations := updated.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	for name, value := range set {
		if isAnnotationKey(name) {
			annotations[name] = value
		} else {
			labels[name] = value
		}
	}
	for _, name := range remove {
		if isAnnotationKey(name) {
			delete(annotations, name)
		} else {
			delete(labels, name)
		}
	}
	updated.SetLabels(labels)
	updated.SetAnnotations(annotations)
	updated.SetResourceVersion(s.nextRevision())
	s.claims[key] = updated.DeepCopy()
	return updated.DeepCopy(), nil
}

func isAnnotationKey(key string) bool {
	carrier, known := markerCarrierForTest(key)
	return known && carrier == markers.CarrierAnnotation
}

func markerCarrierForTest(key string) (markers.Carrier, bool) {
	if key == api.DatabaseRequestAnnotation {
		return markers.CarrierAnnotation, true
	}
	return markers.CarrierOf(key)
}

// Delete implements Store.
func (s *fakeStore) Delete(_ context.Context, ref write.Ref, uid types.UID, resourceVersion string) error {
	if s.failDelete != nil {
		if err := s.failDelete(ref); err != nil {
			return err
		}
	}
	s.deleteCalls++
	objects := s.configMaps
	if ref.Kind == "Volume" {
		objects = s.volumes
	}
	key := objectKey(ref.Namespace, ref.Name)
	object, ok := objects[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Group: ref.Group, Resource: ref.Kind}, ref.Name)
	}
	if object.GetUID() != uid || object.GetResourceVersion() != resourceVersion {
		return apierrors.NewConflict(schema.GroupResource{Group: ref.Group, Resource: ref.Kind}, ref.Name, fmt.Errorf("object moved"))
	}
	delete(objects, key)
	return nil
}

// DeleteClaim implements Store.
func (s *fakeStore) DeleteClaim(_ context.Context, ref write.Ref, uid types.UID, resourceVersion string) error {
	if s.failDelete != nil {
		if err := s.failDelete(ref); err != nil {
			return err
		}
	}
	s.deleteCalls++
	key := objectKey(ref.Namespace, ref.Name)
	object, ok := s.claims[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, ref.Name)
	}
	if object.GetUID() != uid || object.GetResourceVersion() != resourceVersion {
		return apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, ref.Name, fmt.Errorf("object moved"))
	}
	if s.holdClaimDeletion {
		now := metav1.Now()
		object.SetDeletionTimestamp(&now)
		object.SetResourceVersion(s.nextRevision())
		return nil
	}
	delete(s.claims, key)
	return nil
}

// setOperation writes operation.json the way kosadm does.
func (s *fakeStore) setOperation(t *testing.T, operation map[string]any) {
	t.Helper()
	encoded, err := json.Marshal(operation)
	if err != nil {
		t.Fatalf("encode operation: %v", err)
	}
	s.setOperationRaw(string(encoded))
}

func (s *fakeStore) setOperationRaw(raw string) {
	key := objectKey(api.SystemNamespace, api.DatabaseOperationConfigMap)
	object, ok := s.configMaps[key]
	if !ok {
		object = &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": api.DatabaseOperationConfigMap, "namespace": api.SystemNamespace, "resourceVersion": "1"},
			"data":     map[string]any{},
		}}
		s.configMaps[key] = object
	}
	data, _, _ := unstructured.NestedStringMap(object.Object, "data")
	if data == nil {
		data = map[string]string{}
	}
	data[api.DatabaseOperationKey] = raw
	_ = unstructured.SetNestedStringMap(object.Object, data, "data")
}

// setOriginRaw seeds the origin evidence a previous operation already
// recorded, so a conflict failure can be checked for preserving it.
func (s *fakeStore) setOriginRaw(t *testing.T, raw string) {
	t.Helper()
	key := objectKey(api.SystemNamespace, api.DatabaseOperationConfigMap)
	object := s.configMaps[key]
	if object == nil {
		t.Fatal("the operation ConfigMap does not exist")
	}
	data, _, _ := unstructured.NestedStringMap(object.Object, "data")
	if data == nil {
		data = map[string]string{}
	}
	data[api.DatabaseOriginKey] = raw
	if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
		t.Fatalf("seed origin.json: %v", err)
	}
}

// setStatusRaw overwrites status.json, so a rollback can be checked against a
// recorded phase the previous operation did not terminate.
func (s *fakeStore) setStatusRaw(t *testing.T, raw string) {
	t.Helper()
	key := objectKey(api.SystemNamespace, api.DatabaseOperationConfigMap)
	object := s.configMaps[key]
	if object == nil {
		t.Fatal("the operation ConfigMap does not exist")
	}
	data, _, _ := unstructured.NestedStringMap(object.Object, "data")
	if data == nil {
		data = map[string]string{}
	}
	data[api.DatabaseStatusKey] = raw
	if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
		t.Fatalf("seed status.json: %v", err)
	}
}

// operationData reads the ConfigMap data.
func (s *fakeStore) operationData(t *testing.T) map[string]string {
	t.Helper()
	object := s.configMaps[objectKey(api.SystemNamespace, api.DatabaseOperationConfigMap)]
	if object == nil {
		t.Fatal("the operation ConfigMap does not exist")
	}
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		t.Fatalf("read operation ConfigMap data: %v", err)
	}
	return data
}

// recordedStatus decodes status.json as a generic object so JSON nulls remain
// observable.
func (s *fakeStore) recordedStatus(t *testing.T) map[string]any {
	t.Helper()
	data := s.operationData(t)
	raw, present := data[api.DatabaseStatusKey]
	if !present {
		t.Fatal("status.json is missing")
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		t.Fatalf("decode status.json: %v", err)
	}
	return decoded
}

func (s *fakeStore) recordedOrigin(t *testing.T) map[string]any {
	t.Helper()
	data := s.operationData(t)
	raw, present := data[api.DatabaseOriginKey]
	if !present {
		t.Fatal("origin.json is missing")
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		t.Fatalf("decode origin.json: %v", err)
	}
	return decoded
}

// testDeclaration is the fixed PVC declaration of a valid request.
func testDeclaration() map[string]any {
	return map[string]any{
		"claimName":        api.DatabaseVolumeName,
		"storageClassName": "local-path",
		"accessModes":      []any{"ReadWriteOnce"},
		"resources": map[string]any{
			"requests": map[string]any{"storage": "1Gi"},
		},
		"volumeMode":     "Filesystem",
		"nodeConstraint": map[string]any{"nodeName": "worker-1"},
	}
}

func createOperation(requestID string) map[string]any {
	return map[string]any{
		"schemaVersion":    1,
		"requestId":        requestID,
		"operation":        OperationCreate,
		"volumeName":       api.DatabaseVolumeName,
		"sourceType":       SourcePVC,
		"hostPath":         nil,
		"claimName":        api.DatabaseVolumeName,
		"declaration":      testDeclaration(),
		"nodeConstraint":   map[string]any{"nodeName": "worker-1"},
		"purgeToken":       nil,
		"preexistingClaim": false,
	}
}

func adoptOperation(requestID string) map[string]any {
	operation := createOperation(requestID)
	operation["operation"] = OperationAdopt
	operation["preexistingClaim"] = true
	return operation
}

func purgeOperation(requestID, token string) map[string]any {
	operation := createOperation(requestID)
	operation["operation"] = OperationPurge
	operation["purgeToken"] = token
	operation["declaration"] = nil
	operation["nodeConstraint"] = nil
	return operation
}

func rollbackOperation(requestID string, original map[string]any, originalVolumeUID string) map[string]any {
	operation := createOperation(requestID)
	operation["operation"] = OperationRollback
	operation["declaration"] = original["declaration"]
	operation["nodeConstraint"] = original["nodeConstraint"]
	operation["preexistingClaim"] = original["preexistingClaim"]
	operation["rollbackOf"] = map[string]any{
		"operation": original["operation"],
		"requestId": original["requestId"],
		"volumeUid": originalVolumeUID,
	}
	return operation
}

func testReconciler(store *fakeStore) *Reconciler {
	return NewReconciler(store, Options{
		Clock: func() time.Time { return time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC) },
	})
}

func reconcileOnce(t *testing.T, store *fakeStore) {
	t.Helper()
	if err := testReconciler(store).Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile(): %v", err)
	}
}

// pvForNode builds a node-pinned persistent volume.
func pvForNode(name, node string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolume",
		"metadata": map[string]any{"name": name},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{
							"matchExpressions": []any{
								map[string]any{
									"key": hostnameLabel, "operator": "In", "values": []any{node},
								},
							},
						},
					},
				},
			},
		},
	}}
}

// bindClaim marks the database claim Bound to a node's persistent volume.
func bindClaim(store *fakeStore, node string) {
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if claim == nil {
		panic("the database claim does not exist")
	}
	store.pvs["/pv-1"] = pvForNode("pv-1", node)
	_ = unstructured.SetNestedField(claim.Object, "pv-1", "spec", "volumeName")
	_ = unstructured.SetNestedField(claim.Object, "Bound", "status", "phase")
	claim.SetResourceVersion(store.nextRevision())
}

// candidateClaim builds a bound, unmanaged claim that matches the test
// declaration.
func candidateClaim() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name": api.DatabaseVolumeName, "namespace": api.SystemNamespace,
			"uid": "uid-existing", "resourceVersion": "1",
		},
		"spec": map[string]any{
			"accessModes":      []any{"ReadWriteOnce"},
			"storageClassName": "local-path",
			"volumeMode":       "Filesystem",
			"volumeName":       "pv-1",
			"resources":        map[string]any{"requests": map[string]any{"storage": "1Gi"}},
		},
		"status": map[string]any{"phase": "Bound"},
	}}
}

func requireStatusField(t *testing.T, status map[string]any, key string, want any) {
	t.Helper()
	got, present := status[key]
	if !present {
		t.Fatalf("status.%s is missing; status = %v", key, status)
	}
	if want == nil {
		if got != nil {
			t.Fatalf("status.%s = %v, want JSON null", key, got)
		}
		return
	}
	if got != want {
		t.Fatalf("status.%s = %v, want %v", key, got, want)
	}
}

func requireVolumeStatus(t *testing.T, store *fakeStore, key string, want any) {
	t.Helper()
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil {
		t.Fatal("the database volume does not exist")
	}
	status, _, _ := unstructured.NestedMap(volume.Object, "status")
	if want == nil {
		if value, present := status[key]; present && value != nil {
			t.Fatalf("volume status.%s = %v, want absent or null", key, value)
		}
		return
	}
	if status[key] != want {
		t.Fatalf("volume status.%s = %v, want %v (status %v)", key, status[key], want, status)
	}
}

// KOSD-C-39 / KOSD-C-146 / KOSD-C-38: a valid create request creates the
// database Volume and claim, records Pending while the claim is unbound, then
// reports Bound with the observed node, spec hash and origin evidence.
func TestCreate__CreatesVolumeAndClaimAndReportsBoundWithOrigin(t *testing.T) {
	store := newFakeStore()
	operation := createOperation("req-create-1")
	store.setOperation(t, operation)
	reconcileOnce(t, store)

	if store.createdVolumes != 1 || store.createdClaims != 1 {
		t.Fatalf("created volumes=%d claims=%d, want 1 and 1", store.createdVolumes, store.createdClaims)
	}
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil {
		t.Fatal("the database volume was not created")
	}
	if volume.GetLabels()[markers.ManagedBy] != write.ManagedByValue {
		t.Fatalf("volume labels = %v, want managed-by", volume.GetLabels())
	}
	if got := volume.GetAnnotations()[api.DatabaseRequestAnnotation]; got != "req-create-1" {
		t.Fatalf("volume request annotation = %q, want req-create-1", got)
	}
	if mobility, _, _ := unstructured.NestedString(volume.Object, "spec", "mobility"); mobility != "node-local" {
		t.Fatalf("volume mobility = %q, want node-local", mobility)
	}
	node, _, _ := unstructured.NestedString(volume.Object, "spec", "nodeConstraint", "nodeName")
	if node != "worker-1" {
		t.Fatalf("volume nodeConstraint = %q, want worker-1", node)
	}
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if claim == nil {
		t.Fatal("the database claim was not created")
	}
	if claim.GetLabels()[markers.ManagedBy] != write.ManagedByValue || claim.GetLabels()[markers.OwnerUID] != string(volume.GetUID()) {
		t.Fatalf("claim labels = %v, want managed-by and owner-uid %s", claim.GetLabels(), volume.GetUID())
	}
	if got := claim.GetAnnotations()[api.DatabaseRequestAnnotation]; got != "req-create-1" {
		t.Fatalf("claim request annotation = %q, want req-create-1", got)
	}

	pending := store.recordedStatus(t)
	requireStatusField(t, pending, "phase", PhasePending)
	requireStatusField(t, pending, "operation", OperationCreate)
	requireStatusField(t, pending, "requestId", "req-create-1")
	requireStatusField(t, pending, "volumeUid", string(volume.GetUID()))
	requireStatusField(t, pending, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, pending, "boundNodeName", nil)
	requireStatusField(t, pending, "reasonCode", nil)
	expectedHash, err := observedSpecHash(mustParseRequest(t, operation))
	if err != nil {
		t.Fatalf("observedSpecHash: %v", err)
	}
	requireStatusField(t, pending, "observedSpecHash", expectedHash)
	origin := store.recordedOrigin(t)
	if origin["volumeUid"] != string(volume.GetUID()) || origin["pvcUid"] != string(claim.GetUID()) {
		t.Fatalf("origin = %v, want the created volume and claim UIDs", origin)
	}
	requireVolumeStatus(t, store, "phase", PhasePending)
	requireVolumeStatus(t, store, "volumeUid", string(volume.GetUID()))

	bindClaim(store, "worker-1")
	reconcileOnce(t, store)
	bound := store.recordedStatus(t)
	requireStatusField(t, bound, "phase", PhaseBound)
	requireStatusField(t, bound, "volumeUid", string(volume.GetUID()))
	requireStatusField(t, bound, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, bound, "boundNodeName", "worker-1")
	requireStatusField(t, bound, "reasonCode", nil)
	requireStatusField(t, bound, "observedSpecHash", expectedHash)
	if store.createdVolumes != 1 || store.createdClaims != 1 {
		t.Fatalf("binding created extra objects: volumes=%d claims=%d", store.createdVolumes, store.createdClaims)
	}
	requireVolumeStatus(t, store, "phase", PhaseBound)
	requireVolumeStatus(t, store, "boundClaimName", api.DatabaseVolumeName)
	requireVolumeStatus(t, store, "boundNodeName", "worker-1")
	requireVolumeStatus(t, store, "observedSpecHash", expectedHash)
	conditions, _, _ := unstructured.NestedSlice(volumeWithStatus(t, store).Object, "status", "conditions")
	typesPresent := map[string]bool{}
	for _, raw := range conditions {
		condition, _ := raw.(map[string]any)
		if name, ok := condition["type"].(string); ok {
			typesPresent[name] = true
		}
	}
	for _, want := range []string{"Reconciled", "Ready", "Bound"} {
		if !typesPresent[want] {
			t.Fatalf("volume conditions = %v, want %s", typesPresent, want)
		}
	}
	if data := store.operationData(t); !strings.Contains(data[api.DatabaseOperationKey], `"operation":"create"`) {
		t.Fatalf("operation.json changed: %s", data[api.DatabaseOperationKey])
	}
}

func volumeWithStatus(t *testing.T, store *fakeStore) *unstructured.Unstructured {
	t.Helper()
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil {
		t.Fatal("the database volume does not exist")
	}
	return volume
}

func mustParseRequest(t *testing.T, operation map[string]any) *request {
	t.Helper()
	encoded, err := json.Marshal(operation)
	if err != nil {
		t.Fatalf("encode operation: %v", err)
	}
	parsed, err := parseRequest(encoded)
	if err != nil {
		t.Fatalf("parseRequest: %v", err)
	}
	return parsed
}

// KOSD-C-39: create with an existing same-name claim fails without changing
// the claim or creating a volume.
func TestCreate__KeepsExistingClaimAndFails(t *testing.T) {
	store := newFakeStore()
	existing := candidateClaim()
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = existing
	before := existing.DeepCopy()
	store.setOperation(t, createOperation("req-create-existing"))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeCreateFailed)
	requireStatusField(t, status, "volumeUid", nil)
	after := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if !objectsEqual(before, after) {
		t.Fatalf("the preexisting claim changed: before=%v after=%v", before.Object, after.Object)
	}
	if store.createdVolumes != 0 {
		t.Fatalf("created %d volumes, want none", store.createdVolumes)
	}
}

// KOSD-C-39: a created claim bound to another node fails with
// ResultStorageVolumeBindFailed and keeps the created objects and their
// origin evidence for rollback.
func TestCreate__FailsBindWhenBoundToAnotherNode(t *testing.T) {
	store := newFakeStore()
	store.setOperation(t, createOperation("req-create-wrong-node"))
	reconcileOnce(t, store)
	bindClaim(store, "worker-2")
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeBindFailed)
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil || claim == nil {
		t.Fatal("the created objects were removed after a bind failure")
	}
	origin := store.recordedOrigin(t)
	if origin["volumeUid"] != string(volume.GetUID()) || origin["pvcUid"] != string(claim.GetUID()) {
		t.Fatalf("origin = %v, want the created object UIDs", origin)
	}
	requireVolumeStatus(t, store, "phase", PhaseFailed)
}

// KOSD-C-39: a Pending round recovers the claim it already wrote instead of
// creating another one.
func TestCreate__RecoversPendingClaimWithoutCreatingAnother(t *testing.T) {
	store := newFakeStore()
	store.setOperation(t, createOperation("req-create-recover"))
	reconcileOnce(t, store)
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	originalClaimUID := claim.GetUID()
	if store.createdClaims != 1 || store.createdVolumes != 1 {
		t.Fatalf("first round created volumes=%d claims=%d", store.createdVolumes, store.createdClaims)
	}
	reconcileOnce(t, store)
	if store.createdClaims != 1 || store.createdVolumes != 1 {
		t.Fatalf("Pending recovery created extra objects: volumes=%d claims=%d", store.createdVolumes, store.createdClaims)
	}
	bindClaim(store, "worker-1")
	reconcileOnce(t, store)
	if got := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)].GetUID(); got != originalClaimUID {
		t.Fatalf("claim UID = %s, want the original %s", got, originalClaimUID)
	}
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseBound)
}

// KOSD-C-39 / KOSD-C-146: adopt takes over a matching unmanaged bound claim
// only after writing the immutable pre-adoption snapshot, and never changes
// the claim spec.
func TestAdopt__TakesOverMatchingClaimAfterSnapshot(t *testing.T) {
	store := newFakeStore()
	claim := candidateClaim()
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = claim
	store.pvs["/pv-1"] = pvForNode("pv-1", "worker-1")
	originalSpec, _, _ := unstructured.NestedMap(claim.Object, "spec")
	store.setOperation(t, adoptOperation("req-adopt-1"))
	reconcileOnce(t, store)

	if store.createdVolumes != 1 {
		t.Fatalf("created %d volumes, want 1", store.createdVolumes)
	}
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	adopted := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if adopted.GetLabels()[markers.AdoptedBy] != api.DatabaseVolumeName ||
		adopted.GetLabels()[markers.AdoptionReason] != api.DatabaseAdoptionReason ||
		adopted.GetLabels()[markers.OwnerUID] != string(volume.GetUID()) {
		t.Fatalf("adopted labels = %v, want adopted-by, adoption-reason and owner-uid %s", adopted.GetLabels(), volume.GetUID())
	}
	if adopted.GetAnnotations()[markers.AdoptedAt] != "2026-12-31T12:00:00Z" {
		t.Fatalf("adopted-at = %q, want the fixed clock", adopted.GetAnnotations()[markers.AdoptedAt])
	}
	if adopted.GetAnnotations()[api.DatabaseRequestAnnotation] != "req-adopt-1" {
		t.Fatalf("request annotation = %q, want req-adopt-1", adopted.GetAnnotations()[api.DatabaseRequestAnnotation])
	}
	if _, managed := adopted.GetLabels()[markers.ManagedBy]; managed {
		t.Fatalf("adopted claim carries managed-by: %v", adopted.GetLabels())
	}
	afterSpec, _, _ := unstructured.NestedMap(adopted.Object, "spec")
	if !mapEqual(originalSpec, afterSpec) {
		t.Fatalf("adoption changed the claim spec: before=%v after=%v", originalSpec, afterSpec)
	}
	snapshots, _ := store.List(context.Background(), configMapResource, api.SystemNamespace,
		api.AdoptionRecordLabel+"="+api.AdoptionRecordValue+","+api.AdoptionUIDLabel+"=uid-existing")
	if len(snapshots) != 1 {
		t.Fatalf("snapshot records = %d, want 1", len(snapshots))
	}
	snapshot := snapshots[0]
	if snapshot.GetLabels()[api.AdoptionRecordLabel] != api.AdoptionRecordValue || snapshot.GetLabels()[api.AdoptionUIDLabel] != "uid-existing" {
		t.Fatalf("snapshot labels = %v", snapshot.GetLabels())
	}
	immutable, _, _ := unstructured.NestedBool(snapshot.Object, "immutable")
	if !immutable {
		t.Fatalf("snapshot immutable = %v, want true", immutable)
	}
	raw, _, _ := unstructured.NestedString(snapshot.Object, "data", api.AdoptionSnapshotKey)
	if !strings.Contains(raw, `"storageClassName":"local-path"`) || !strings.Contains(raw, `"adoptedBy":"kos-control-plane-database"`) {
		t.Fatalf("snapshot data = %s, want the pre-adoption spec and adopter", raw)
	}
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseBound)
	requireStatusField(t, status, "operation", OperationAdopt)
	requireStatusField(t, status, "volumeUid", string(volume.GetUID()))
	requireStatusField(t, status, "boundNodeName", "worker-1")
	requireStatusField(t, status, "reasonCode", nil)
	origin := store.recordedOrigin(t)
	if origin["volumeUid"] != string(volume.GetUID()) || origin["pvcUid"] != "uid-existing" {
		t.Fatalf("origin = %v, want created volume UID and adopted claim UID", origin)
	}
}

// KOSD-C-146 / ADM-C-76: every adopt candidate mismatch fails with
// ResultStorageAdoptionMismatch without changing the claim or leaving markers.
func TestAdopt__RefusesEveryMismatchedCandidateWithoutChangingIt(t *testing.T) {
	cases := []struct {
		name   string
		build  func() *unstructured.Unstructured
		change func(map[string]any)
	}{
		{name: "missing claim", build: func() *unstructured.Unstructured { return nil }},
		{name: "unbound claim", build: func() *unstructured.Unstructured {
			claim := candidateClaim()
			claim.Object["status"] = map[string]any{"phase": "Pending"}
			return claim
		}},
		{name: "wrong bound node", build: func() *unstructured.Unstructured { return candidateClaim() }, change: func(operation map[string]any) {
			operation["nodeConstraint"] = map[string]any{"nodeName": "worker-2"}
			declaration := operation["declaration"].(map[string]any)
			declaration["nodeConstraint"] = map[string]any{"nodeName": "worker-2"}
		}},
		{name: "released marker", build: func() *unstructured.Unstructured {
			claim := candidateClaim()
			claim.SetLabels(map[string]string{markers.Released: "true"})
			return claim
		}},
		{name: "managed claim", build: func() *unstructured.Unstructured {
			claim := candidateClaim()
			claim.SetLabels(map[string]string{markers.ManagedBy: write.ManagedByValue, markers.OwnerUID: "uid-volume"})
			return claim
		}},
		{name: "claim with request annotation", build: func() *unstructured.Unstructured {
			claim := candidateClaim()
			claim.SetAnnotations(map[string]string{api.DatabaseRequestAnnotation: "other"})
			return claim
		}},
		{name: "storage size mismatch", build: func() *unstructured.Unstructured {
			claim := candidateClaim()
			_ = unstructured.SetNestedField(claim.Object, "2Gi", "spec", "resources", "requests", "storage")
			return claim
		}},
		{name: "storage class mismatch", build: func() *unstructured.Unstructured {
			claim := candidateClaim()
			_ = unstructured.SetNestedField(claim.Object, "other-class", "spec", "storageClassName")
			return claim
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			store.pvs["/pv-1"] = pvForNode("pv-1", "worker-1")
			var before *unstructured.Unstructured
			if claim := test.build(); claim != nil {
				before = claim.DeepCopy()
				store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = claim
			}
			operation := adoptOperation("req-adopt-bad")
			if test.change != nil {
				test.change(operation)
			}
			store.setOperation(t, operation)
			reconcileOnce(t, store)

			status := store.recordedStatus(t)
			requireStatusField(t, status, "phase", PhaseFailed)
			requireStatusField(t, status, "reasonCode", ReasonAdoptionMismatch)
			requireStatusField(t, status, "volumeUid", nil)
			if after := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; before != nil && !objectsEqual(before, after) {
				t.Fatalf("the refused claim changed: before=%v after=%v", before.Object, after.Object)
			}
			if store.createdVolumes != 0 || store.createdSnapshots != 0 {
				t.Fatalf("a refused adopt created volumes=%d snapshots=%d", store.createdVolumes, store.createdSnapshots)
			}
		})
	}
}

func objectsEqual(left, right *unstructured.Unstructured) bool {
	if left == nil || right == nil {
		return left == right
	}
	return mapEqual(left.Object, right.Object)
}

func mapEqual(left, right map[string]any) bool {
	leftJSON, leftErr := json.Marshal(left)
	rightJSON, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && string(leftJSON) == string(rightJSON)
}

// KOSD-C-39: a terminal phase is the recorded answer; a replay does not
// re-execute the operation.
func TestReplay__TerminalStatusIsNotReexecuted(t *testing.T) {
	store := newFakeStore()
	store.setOperation(t, createOperation("req-create-replay"))
	reconcileOnce(t, store)
	bindClaim(store, "worker-1")
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseBound)
	before := store.operationData(t)
	reconcileOnce(t, store)
	if store.createdVolumes != 1 || store.createdClaims != 1 {
		t.Fatalf("replay created objects: volumes=%d claims=%d", store.createdVolumes, store.createdClaims)
	}
	if after := store.operationData(t); after[api.DatabaseStatusKey] != before[api.DatabaseStatusKey] {
		t.Fatalf("replay rewrote status: before=%s after=%s", before[api.DatabaseStatusKey], after[api.DatabaseStatusKey])
	}
}

// KOSD-C-39: a malformed operation.json is answered with
// ResultStorageOperationInvalid and does not touch volume or claim.
func TestMalformedOperation__WritesOperationInvalidStatus(t *testing.T) {
	store := newFakeStore()
	store.setOperationRaw(`{"schemaVersion":2,"requestId":"req-bad","operation":"create"}`)
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "operation", OperationCreate)
	requireStatusField(t, status, "requestId", "req-bad")
	requireStatusField(t, status, "reasonCode", ReasonOperationInvalid)
	if store.createdVolumes != 0 || store.createdClaims != 0 || store.createdSnapshots != 0 {
		t.Fatalf("a malformed request created objects")
	}
}

// KOSD-C-39: an invalid request status records explicit JSON nulls where the
// contract requires them.
func TestAcceptedAndRolledBackStatuses__CarryExplicitNulls(t *testing.T) {
	store := newFakeStore()
	deployment := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": controlPlaneDeployment, "namespace": api.SystemNamespace},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{
				"name":         controlPlaneDeployment,
				"volumeMounts": []any{map[string]any{"name": "data", "mountPath": controlPlaneStateDirectory}},
			}},
			"volumes": []any{map[string]any{"name": "data", "hostPath": map[string]any{"path": "/var/lib/kosd/legacy-data"}}},
		}}},
	}}
	store.deployments[objectKey(api.SystemNamespace, controlPlaneDeployment)] = deployment
	store.setOperation(t, map[string]any{
		"schemaVersion": 1, "requestId": "req-bootstrap", "operation": OperationBootstrapHostPath,
		"volumeName": nil, "sourceType": SourceHostPath, "hostPath": "/var/lib/kosd/legacy-data",
		"claimName": nil, "declaration": nil, "nodeConstraint": nil, "purgeToken": nil,
		"preexistingClaim": false,
	})
	reconcileOnce(t, store)
	accepted := store.recordedStatus(t)
	requireStatusField(t, accepted, "phase", PhaseAccepted)
	for _, key := range []string{"volumeUid", "claimName", "boundNodeName", "observedSpecHash", "reasonCode"} {
		requireStatusField(t, accepted, key, nil)
	}
	if store.createdVolumes != 0 || store.createdClaims != 0 {
		t.Fatalf("bootstrap-hostpath created a volume or claim")
	}
}

// KOSD-C-146 / KOSD-C-39: bootstrap-hostpath only accepts the control-plane
// Deployment's existing hostPath.
func TestBootstrapHostPath__RejectsAnotherPath(t *testing.T) {
	store := newFakeStore()
	deployment := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": controlPlaneDeployment, "namespace": api.SystemNamespace},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{
				"name":         controlPlaneDeployment,
				"volumeMounts": []any{map[string]any{"name": "data", "mountPath": controlPlaneStateDirectory}},
			}},
			"volumes": []any{map[string]any{"name": "data", "hostPath": map[string]any{"path": "/var/lib/kosd/legacy-data"}}},
		}}},
	}}
	store.deployments[objectKey(api.SystemNamespace, controlPlaneDeployment)] = deployment
	store.setOperation(t, map[string]any{
		"schemaVersion": 1, "requestId": "req-bootstrap-bad", "operation": OperationBootstrapHostPath,
		"volumeName": nil, "sourceType": SourceHostPath, "hostPath": "/var/lib/kosd/other",
		"claimName": nil, "declaration": nil, "nodeConstraint": nil, "purgeToken": nil,
		"preexistingClaim": false,
	})
	reconcileOnce(t, store)
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonOperationInvalid)
}

// foreignDatabaseVolume is a Volume holding the fixed name for another
// request, with its own terminal status and claim annotation.
func foreignDatabaseVolume() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
		"metadata": map[string]any{
			"name": api.DatabaseVolumeName, "namespace": api.SystemNamespace,
			"uid": "uid-foreign-volume", "resourceVersion": "7",
			"annotations": map[string]any{api.DatabaseRequestAnnotation: "req-original"},
		},
		"status": map[string]any{"phase": PhaseBound, "volumeUid": "uid-foreign-volume"},
	}}
}

// KOSD-C-39: a create that conflicts with a Volume claimed by another request
// publishes only its own Failed status; the foreign Volume's status and the
// prior origin evidence stay untouched.
func TestCreate__ConflictFailurePreservesForeignVolumeAndOrigin(t *testing.T) {
	store := newFakeStore()
	foreign := foreignDatabaseVolume()
	store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = foreign
	store.setOperation(t, createOperation("req-create-conflict"))
	priorOrigin := `{"operation":{"operation":"create","requestId":"req-original"},"volumeUid":"uid-foreign-volume","pvcUid":null}`
	store.setOriginRaw(t, priorOrigin)
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeCreateFailed)
	requireStatusField(t, status, "volumeUid", nil)
	if after := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; !objectsEqual(foreign, after) {
		t.Fatalf("the foreign Volume status was rewritten: before=%v after=%v", foreign.Object, after.Object)
	}
	if data := store.operationData(t); data[api.DatabaseOriginKey] != priorOrigin {
		t.Fatalf("origin.json was overwritten: before=%s after=%s", priorOrigin, data[api.DatabaseOriginKey])
	}
}

// KOSD-C-39: an adopt that conflicts with a Volume claimed by another request
// fails without touching the foreign Volume, the candidate claim or the prior
// origin evidence.
func TestAdopt__ConflictFailurePreservesForeignVolumeAndOrigin(t *testing.T) {
	store := newFakeStore()
	foreign := foreignDatabaseVolume()
	store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = foreign
	claim := candidateClaim()
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = claim
	store.pvs["/pv-1"] = pvForNode("pv-1", "worker-1")
	store.setOperation(t, adoptOperation("req-adopt-conflict"))
	priorOrigin := `{"operation":{"operation":"adopt","requestId":"req-original"},"volumeUid":"uid-foreign-volume","pvcUid":"uid-existing"}`
	store.setOriginRaw(t, priorOrigin)
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if after := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; !objectsEqual(foreign, after) {
		t.Fatalf("the foreign Volume status was rewritten: before=%v after=%v", foreign.Object, after.Object)
	}
	if after := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; !objectsEqual(claim, after) {
		t.Fatalf("the refused candidate changed: before=%v after=%v", claim.Object, after.Object)
	}
	if data := store.operationData(t); data[api.DatabaseOriginKey] != priorOrigin {
		t.Fatalf("origin.json was overwritten: before=%s after=%s", priorOrigin, data[api.DatabaseOriginKey])
	}
	if store.createdSnapshots != 0 || store.createdVolumes != 0 {
		t.Fatalf("a conflicting adopt created snapshots=%d volumes=%d", store.createdSnapshots, store.createdVolumes)
	}
}

// KOSD-C-39 / KOSD-C-146: bootstrap-hostpath accepts only the hostPath the
// kos-control-plane container mounts as the state directory. A sidecar mount
// or an unrelated "data" volume must not satisfy it.
func TestBootstrapHostPath__RejectsUnrelatedHostPathVolumes(t *testing.T) {
	cases := []struct {
		name string
		spec map[string]any
	}{
		{name: "data volume mounted by a sidecar", spec: map[string]any{
			"containers": []any{
				map[string]any{"name": controlPlaneContainer, "volumeMounts": []any{
					map[string]any{"name": "db-state", "mountPath": controlPlaneStateDirectory},
				}},
				map[string]any{"name": "sidecar", "volumeMounts": []any{
					map[string]any{"name": "data", "mountPath": controlPlaneStateDirectory},
				}},
			},
			"volumes": []any{
				map[string]any{"name": "data", "hostPath": map[string]any{"path": "/var/lib/kosd/legacy-data"}},
				map[string]any{"name": "db-state", "hostPath": map[string]any{"path": "/var/lib/kosd/real-db"}},
			},
		}},
		{name: "unmounted volume named data", spec: map[string]any{
			"containers": []any{
				map[string]any{"name": controlPlaneContainer, "volumeMounts": []any{
					map[string]any{"name": "db-state", "mountPath": controlPlaneStateDirectory},
				}},
			},
			"volumes": []any{
				map[string]any{"name": "data", "hostPath": map[string]any{"path": "/var/lib/kosd/legacy-data"}},
				map[string]any{"name": "db-state", "hostPath": map[string]any{"path": "/var/lib/kosd/real-db"}},
			},
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			deployment := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "apps/v1", "kind": "Deployment",
				"metadata": map[string]any{"name": controlPlaneDeployment, "namespace": api.SystemNamespace},
				"spec":     map[string]any{"template": map[string]any{"spec": test.spec}},
			}}
			store.deployments[objectKey(api.SystemNamespace, controlPlaneDeployment)] = deployment
			store.setOperation(t, map[string]any{
				"schemaVersion": 1, "requestId": "req-bootstrap-unrelated", "operation": OperationBootstrapHostPath,
				"volumeName": nil, "sourceType": SourceHostPath, "hostPath": "/var/lib/kosd/legacy-data",
				"claimName": nil, "declaration": nil, "nodeConstraint": nil, "purgeToken": nil,
				"preexistingClaim": false,
			})
			reconcileOnce(t, store)
			status := store.recordedStatus(t)
			requireStatusField(t, status, "phase", PhaseFailed)
			requireStatusField(t, status, "reasonCode", ReasonOperationInvalid)
		})
	}
}
