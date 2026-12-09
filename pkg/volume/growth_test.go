package volume

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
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

// listStore adds the list observation the residuals path needs to the shared
// in-memory store.
type listStore struct {
	*fakeStore
	lists map[string][]unstructured.Unstructured
}

// List implements Store from the seeded lists.
func (s *listStore) List(_ context.Context, resource schema.GroupVersionResource, namespace, selector string) ([]unstructured.Unstructured, error) {
	return s.lists[objectKey(resource, namespace, selector)], nil
}

// failingApplyStore reports a permanent claim write refusal.
type failingApplyStore struct {
	*fakeStore
}

// ApplyClaim implements Store.
func (s *failingApplyStore) ApplyClaim(context.Context, *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return nil, &write.Denied{
		Subject: write.SubjectVolumeReconciler,
		Object:  write.Ref{Group: api.Group, Version: "v1beta1", Kind: "Volume", Namespace: "default", Name: "data"},
		Reason:  "the claim is immutable",
	}
}

// referenceGate reports one extension object holding a volume.
type referenceGate struct {
	refs []v1beta1.ObjectRef
	err  error
}

// Referrers implements ReferenceGate.
func (g referenceGate) Referrers(context.Context, write.Ref) ([]v1beta1.ObjectRef, error) {
	return g.refs, g.err
}

// volumeWithStatus is one stored volume with an explicit status.
func volumeWithStatus(t *testing.T, spec v1beta1.VolumeSpec, status v1beta1.VolumeStatus) *unstructured.Unstructured {
	t.Helper()
	volume := &v1beta1.Volume{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "default", UID: "uid-volume"},
		Spec:       spec,
		Status:     status,
	}
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(volume)
	if err != nil {
		t.Fatalf("render volume: %v", err)
	}
	return &unstructured.Unstructured{Object: raw}
}

// seedVolumeStatus seeds one volume with the given phase and binding.
func seedVolumeStatus(t *testing.T, store *fakeStore, phase, boundClaim string) {
	t.Helper()
	volume := volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi",
	}, v1beta1.VolumeStatus{BoundClaim: boundClaim})
	unstructured.SetNestedField(volume.Object, phase, "status", "phase")
	store.volume = volume
}

// requireStatusCondition requires one written condition naming a fragment,
// whatever its value; a blocked round writes Reconciled=False.
func requireStatusCondition(t *testing.T, store *fakeStore, conditionType, fragment string) map[string]any {
	t.Helper()
	if store.status == nil {
		t.Fatal("the round wrote no status")
	}
	conditions, _ := store.status["conditions"].([]any)
	for _, raw := range conditions {
		condition, _ := raw.(map[string]any)
		if condition["type"] != conditionType {
			continue
		}
		if message := textValue(condition["message"]); !strings.Contains(message, fragment) {
			t.Fatalf("%s message %q does not name %q", conditionType, message, fragment)
		}
		return condition
	}
	t.Fatalf("no %s condition in %v", conditionType, store.status["conditions"])
	return nil
}

// KOSD-TC-48 / KOSD-AC-24
// TestExpansionPreflight__OnlineBackendAndFilesystemPromisesNoDowntime states
// the three answers C-38 requires before a claim grows (C-38).
func TestExpansionPreflight__OnlineBackendAndFilesystemPromisesNoDowntime(t *testing.T) {
	store := newFakeStore(volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "10Gi", StorageClass: "standard",
	}, v1beta1.VolumeStatus{}))
	store.objects[objectKey(pvcResource, "default", "data")] = claimObject("4Gi", "pv-data", "Bound")
	store.objects[objectKey(storageClassResource, "", "standard")] = &unstructured.Unstructured{Object: map[string]any{
		"provisioner":          "standard.example",
		"allowVolumeExpansion": true,
		"parameters":           map[string]any{"fsType": "ext4"},
	}}

	plan, err := NewController(store, Options{}).ExpansionPreflight(context.Background(), "default", "data")
	if err != nil {
		t.Fatalf("ExpansionPreflight: %v", err)
	}
	if !plan.BackendOnline || !plan.FilesystemOnline || plan.DowntimeRequired {
		t.Fatalf("plan = %+v, want online growth with no downtime", plan)
	}
	delta := resource.MustParse("6Gi")
	want := time.Duration(delta.Value()) * time.Second / expansionRate
	if plan.EstimatedDuration != want {
		t.Fatalf("estimate = %v, want %v for the added size", plan.EstimatedDuration, want)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestExpansionPreflight__UnknownSizeOrOfflineFilesystemRequiresDowntime states
// that an unanswerable question never promises online growth (C-38).
func TestExpansionPreflight__UnknownSizeOrOfflineFilesystemRequiresDowntime(t *testing.T) {
	cases := []struct {
		name  string
		spec  v1beta1.VolumeSpec
		class map[string]any
		claim *unstructured.Unstructured
	}{
		{
			name:  "claim cannot be read",
			spec:  v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "10Gi", StorageClass: "standard"},
			class: map[string]any{"allowVolumeExpansion": true, "parameters": map[string]any{"fsType": "ext4"}},
		},
		{
			name:  "filesystem does not grow online",
			spec:  v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "10Gi", StorageClass: "standard"},
			class: map[string]any{"allowVolumeExpansion": true, "parameters": map[string]any{"fsType": "btrfs"}},
			claim: claimObject("4Gi", "pv-data", "Bound"),
		},
		{
			name:  "backend does not expand",
			spec:  v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "10Gi", StorageClass: "standard"},
			class: map[string]any{"allowVolumeExpansion": false},
			claim: claimObject("4Gi", "pv-data", "Bound"),
		},
		{
			name: "invalid spec",
			spec: v1beta1.VolumeSpec{Capacity: "10Gi"},
		},
		{
			name: "class is missing",
			spec: v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "10Gi", StorageClass: "missing"},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore(volumeWithStatus(t, test.spec, v1beta1.VolumeStatus{}))
			if test.class != nil {
				store.objects[objectKey(storageClassResource, "", "standard")] = &unstructured.Unstructured{Object: test.class}
			}
			if test.claim != nil {
				store.objects[objectKey(pvcResource, "default", "data")] = test.claim
			}
			plan, err := NewController(store, Options{}).ExpansionPreflight(context.Background(), "default", "data")
			if err != nil {
				t.Fatalf("ExpansionPreflight: %v", err)
			}
			if !plan.DowntimeRequired {
				t.Fatalf("plan = %+v, want downtime for an unanswerable question", plan)
			}
			if test.claim == nil && plan.EstimatedDuration != 0 {
				t.Fatalf("estimate = %v, want none without a readable size", plan.EstimatedDuration)
			}
		})
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestResiduals__ListsEveryReleasedClaimNoVolumeBinds states the uninstall
// list: a released claim stays out while a volume names it, whether by the
// volume's own name or by its bound claim (C-39, C-54).
func TestResiduals__ListsEveryReleasedClaimNoVolumeBinds(t *testing.T) {
	store := &listStore{fakeStore: newFakeStore(nil), lists: map[string][]unstructured.Unstructured{}}
	releasedClaim := func(name string) unstructured.Unstructured {
		return *claimObject("1Gi", "pv-"+name, "Bound")
	}
	for _, name := range []string{"old", "own", "imported", "data"} {
		claim := releasedClaim(name)
		claim.Object["metadata"].(map[string]any)["name"] = name
		claim.SetLabels(map[string]string{markers.Released: "true"})
		store.lists[objectKey(pvcResource, "default", markers.Released)] = append(
			store.lists[objectKey(pvcResource, "default", markers.Released)], claim)
	}
	store.lists[objectKey(volumeResource, "default", "")] = []unstructured.Unstructured{
		*volumeWithStatus(t, v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi"},
			v1beta1.VolumeStatus{BoundClaim: "imported"}),
	}
	own := volumeWithStatus(t, v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi"}, v1beta1.VolumeStatus{})
	own.SetName("own")
	store.lists[objectKey(volumeResource, "default", "")] = append(store.lists[objectKey(volumeResource, "default", "")], *own)

	residuals, err := NewController(store, Options{}).Residuals(context.Background(), "default")
	if err != nil {
		t.Fatalf("Residuals: %v", err)
	}
	if len(residuals) != 1 || residuals[0].Name != "old" {
		t.Fatalf("residuals = %+v, want only the claimed released claim", residuals)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestDesiredClaim__SharedRWXRequestsManyModes states the declaration a shared
// volume creates: the many-writer access mode, the requested size, the policy
// and the volume UID as owner (C-32, C-38).
func TestDesiredClaim__SharedRWXRequestsManyModes(t *testing.T) {
	volume := &v1beta1.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default", UID: "uid-shared"},
		Spec:       v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilitySharedRWX, Capacity: "5Gi", StorageClass: "nfs"},
	}
	claim := desiredClaim(volume, "shared", resource.MustParse("5Gi"))
	modes, _, _ := unstructured.NestedStringSlice(claim.Object, "spec", "accessModes")
	if len(modes) != 1 || modes[0] != "ReadWriteMany" {
		t.Fatalf("access modes = %v, want ReadWriteMany", modes)
	}
	class, _, _ := unstructured.NestedString(claim.Object, "spec", "storageClassName")
	if class != "nfs" {
		t.Fatalf("policy = %q, want nfs", class)
	}
	size, _, _ := unstructured.NestedString(claim.Object, "spec", "resources", "requests", "storage")
	if size != "5Gi" {
		t.Fatalf("size = %q, want 5Gi", size)
	}
	if claim.GetLabels()[markers.OwnerUID] != "uid-shared" || claim.GetLabels()[markers.ManagedBy] != write.ManagedByValue {
		t.Fatalf("labels = %v, want the volume UID and managed-by", claim.GetLabels())
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestObserve__BoundClaimRecordsTheResolvedProviderAndPolicy states the binding
// observation C-38 makes: the persistent volume's driver and reclaim policy win
// over the class, and the baseline capability is always listed (C-38).
func TestObserve__BoundClaimRecordsTheResolvedProviderAndPolicy(t *testing.T) {
	cases := []struct {
		name     string
		pv       map[string]any
		class    map[string]any
		provider string
		reclaim  string
	}{
		{
			name:     "the persistent volume wins",
			pv:       map[string]any{"spec": map[string]any{"csi": map[string]any{"driver": "csi.example"}, "persistentVolumeReclaimPolicy": "Delete"}},
			class:    map[string]any{"provisioner": "standard.example", "reclaimPolicy": "Retain"},
			provider: "csi.example",
			reclaim:  "Delete",
		},
		{
			name:     "the class supplies what the volume omits",
			pv:       map[string]any{"spec": map[string]any{}},
			class:    map[string]any{"provisioner": "standard.example", "reclaimPolicy": "Retain"},
			provider: "standard.example",
			reclaim:  "Retain",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore(volumeWithStatus(t, v1beta1.VolumeSpec{
				Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi", StorageClass: "standard",
			}, v1beta1.VolumeStatus{}))
			store.objects[objectKey(storageClassResource, "", "standard")] = &unstructured.Unstructured{Object: test.class}
			store.objects[objectKey(pvcResource, "default", "data")] = claimObject("1Gi", "pv-data", "Bound")
			store.objects[objectKey(pvResource, "", "pv-data")] = &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "PersistentVolume",
				"metadata": map[string]any{"name": "pv-data"},
				"spec":     test.pv["spec"],
			}}

			reconcileVolume(t, NewController(store, Options{}))

			requirePhase(t, store, PhaseBound)
			requireCondition(t, store, api.ConditionReconciled, "bound")
			if provider := statusText(store.status, "provider", "name"); provider != test.provider {
				t.Fatalf("provider = %q, want %q", provider, test.provider)
			}
			if reclaim := textValue(store.status["reclaimPolicy"]); reclaim != test.reclaim {
				t.Fatalf("reclaim policy = %q, want %q", reclaim, test.reclaim)
			}
			capabilities, _ := store.status["capabilities"].([]any)
			if len(capabilities) == 0 {
				t.Fatal("the bound volume lists no capability")
			}
			first, _ := capabilities[0].(map[string]any)
			if first["name"] != CapabilityVolume || first["version"] != CapabilityVersionV1 {
				t.Fatalf("first capability = %v, want the volume baseline", first)
			}
		})
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestObserve__UnboundClaimStaysPending states that a claim not yet bound keeps
// the volume Pending with what it waits for (C-38).
func TestObserve__UnboundClaimStaysPending(t *testing.T) {
	store := newFakeStore(volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi",
	}, v1beta1.VolumeStatus{}))
	store.objects[objectKey(pvcResource, "default", "data")] = claimObject("1Gi", "", "Pending")

	reconcileVolume(t, NewController(store, Options{}))

	requirePhase(t, store, PhasePending)
	requireStatusCondition(t, store, api.ConditionReconciled, "not bound yet")
	if store.status["health"].(map[string]any)["state"] != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %v, want Unavailable", store.status["health"])
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestConverge__SharedRWXRecordsTheRegisteredCapability states the capability
// the backend resolved and the consistency a shared volume can promise (C-09,
// C-38).
func TestConverge__SharedRWXRecordsTheRegisteredCapability(t *testing.T) {
	store := newFakeStore(volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilitySharedRWX, Capacity: "1Gi",
	}, v1beta1.VolumeStatus{}))
	store.objects[objectKey(pvcResource, "default", "data")] = claimObject("1Gi", "pv-data", "Bound")
	store.objects[objectKey(pvResource, "", "pv-data")] = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolume",
		"metadata": map[string]any{"name": "pv-data"},
		"spec":     map[string]any{},
	}}
	controller := NewController(store, Options{Capabilities: Registered{
		{Name: CapabilitySharedRWX, Version: "v2"},
	}})

	reconcileVolume(t, controller)

	requirePhase(t, store, PhaseBound)
	capabilities, _ := store.status["capabilities"].([]any)
	found := false
	for _, raw := range capabilities {
		capability, _ := raw.(map[string]any)
		if capability["name"] == CapabilitySharedRWX && capability["version"] == "v2" {
			found = true
		}
	}
	if !found {
		t.Fatalf("capabilities = %v, want the registered shared-rwx v2", capabilities)
	}
	if consistency := textValue(store.status["snapshotConsistency"]); consistency != SnapshotConsistencyCrash {
		t.Fatalf("snapshot consistency = %q, want %q", consistency, SnapshotConsistencyCrash)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestConverge__PermanentClaimWriteKeepsTheBoundPhase states that a failed
// expansion reports the claim without unbinding a bound volume (C-38).
func TestConverge__PermanentClaimWriteKeepsTheBoundPhase(t *testing.T) {
	base := newFakeStore(volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "10Gi",
	}, v1beta1.VolumeStatus{Phase: PhaseBound, BoundClaim: "data"}))
	base.objects[objectKey(pvcResource, "default", "data")] = claimObject("4Gi", "pv-data", "Bound")
	store := &failingApplyStore{fakeStore: base}

	reconcileVolume(t, NewController(store, Options{}))

	requirePhase(t, store.fakeStore, PhaseBound)
	requireStatusCondition(t, store.fakeStore, ConditionClaimBlocked, "the claim is immutable")
	if store.fakeStore.status["health"].(map[string]any)["state"] != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %v, want Unavailable", store.fakeStore.status["health"])
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestRelease__PurgeTokenDeletesTheClaimAndClearsTheGate states the one path
// that deletes data: the purge token names the volume (C-39).
func TestRelease__PurgeTokenDeletesTheClaimAndClearsTheGate(t *testing.T) {
	volume := volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi", PurgeToken: "data",
	}, v1beta1.VolumeStatus{Phase: PhaseBound, BoundClaim: "data"})
	volume.SetFinalizers([]string{Finalizer})
	volume.SetDeletionTimestamp(&metav1.Time{Time: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)})
	store := newFakeStore(volume)
	store.objects[objectKey(pvcResource, "default", "data")] = claimObject("1Gi", "pv-data", "Bound")

	reconcileVolume(t, NewController(store, Options{}))

	if _, ok := store.objects[objectKey(pvcResource, "default", "data")]; ok {
		t.Fatal("the purge token did not delete the claim")
	}
	for _, finalizer := range store.finalizers {
		if finalizer == Finalizer {
			t.Fatalf("the volume kept its gate after the purge: %v", store.finalizers)
		}
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestRelease__ReferencedVolumeKeepsItsClaim states C-19's hold: a deleting
// volume an extension object references records the referrers and keeps its
// claim and gate (C-19).
func TestRelease__ReferencedVolumeKeepsItsClaim(t *testing.T) {
	volume := volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi",
	}, v1beta1.VolumeStatus{Phase: PhaseBound, BoundClaim: "data"})
	volume.SetFinalizers([]string{Finalizer})
	volume.SetDeletionTimestamp(&metav1.Time{Time: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)})
	store := newFakeStore(volume)
	store.objects[objectKey(pvcResource, "default", "data")] = claimObject("1Gi", "pv-data", "Bound")
	controller := NewController(store, Options{References: referenceGate{refs: []v1beta1.ObjectRef{
		{Group: "media.example.com", Version: "v1", Kind: "Library", Namespace: "apps", Name: "media"},
	}}})

	reconcileVolume(t, controller)

	condition := requireStatusCondition(t, store, ConditionDeletionBlocked, "Library apps/media")
	if condition["status"] != "True" {
		t.Fatalf("%s = %v, want True", ConditionDeletionBlocked, condition["status"])
	}
	if _, ok := store.objects[objectKey(pvcResource, "default", "data")]; !ok {
		t.Fatal("a referenced volume released its claim")
	}
	if store.finalizers != nil {
		t.Fatalf("a referenced volume rewrote its gate: %v", store.finalizers)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestResiduals__EmptyWhenNoClaimCarriesTheMarker states the ordinary case: no
// released claim means nothing to clean up (C-39).
func TestResiduals__EmptyWhenNoClaimCarriesTheMarker(t *testing.T) {
	store := &listStore{fakeStore: newFakeStore(nil), lists: map[string][]unstructured.Unstructured{}}
	residuals, err := NewController(store, Options{}).Residuals(context.Background(), "default")
	if err != nil {
		t.Fatalf("Residuals: %v", err)
	}
	if len(residuals) != 0 {
		t.Fatalf("residuals = %+v, want none", residuals)
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestObserve__LostClaimIsNeverRecreated states that a bound volume whose claim
// disappeared reports the loss instead of creating an empty claim (C-38).
func TestObserve__LostClaimIsNeverRecreated(t *testing.T) {
	volume := volumeWithStatus(t, v1beta1.VolumeSpec{
		Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi",
	}, v1beta1.VolumeStatus{Phase: PhaseBound})
	store := newFakeStore(volume)

	reconcileVolume(t, NewController(store, Options{}))

	requirePhase(t, store, PhaseLost)
	requireCondition(t, store, ConditionLost, "missing")
	if len(store.claims) != 0 {
		t.Fatalf("a lost volume recreated %d claims", len(store.claims))
	}
}

// KOSD-TC-48 / KOSD-AC-24
// TestReconcile__OtherKindsAreNotObserved states the round's own scope: only a
// volume request is one of this controller's rounds (C-06).
func TestReconcile__OtherKindsAreNotObserved(t *testing.T) {
	store := newFakeStore(nil)
	result, err := NewController(store, Options{}).Reconcile(context.Background(), reconcile.Request{Kind: "Endpoint", Namespace: "default", Name: "data"})
	if err != nil || result.RequeueAfter != 0 {
		t.Fatalf("a foreign kind produced %v %v", result, err)
	}
	if store.status != nil {
		t.Fatal("a foreign kind wrote a volume status")
	}
}
