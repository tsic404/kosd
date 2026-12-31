package databasevolume

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// createdAndBound runs a create request through bind and returns the object
// identities the origin evidence records.
func createdAndBound(t *testing.T, store *fakeStore, requestID string) (string, string) {
	t.Helper()
	store.setOperation(t, createOperation(requestID))
	reconcileOnce(t, store)
	bindClaim(store, "worker-1")
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseBound)
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil || claim == nil {
		t.Fatal("create did not leave the database volume and claim")
	}
	return string(volume.GetUID()), string(claim.GetUID())
}

// adoptedAndBound runs an adopt request over an existing unmanaged bound claim.
func adoptedAndBound(t *testing.T, store *fakeStore, requestID string) (string, string) {
	t.Helper()
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = candidateClaim()
	store.pvs["/pv-1"] = pvForNode("pv-1", "worker-1")
	store.setOperation(t, adoptOperation(requestID))
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseBound)
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil || claim == nil {
		t.Fatal("adopt did not leave the database volume and claim")
	}
	return string(volume.GetUID()), string(claim.GetUID())
}

// KOSD-C-39: a create rollback deletes only the Volume and claim this request
// created, preserves origin.json, and echoes the rollback requestId, original
// Volume UID, fixed claimName and explicit JSON nulls.
func TestRollbackCreate__DeletesOnlyClaimedVolumeAndClaimAndEchoesStatus(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-1")
	originalData := store.operationData(t)
	originalOrigin := originalData[api.DatabaseOriginKey]
	originalOperation := originalData[api.DatabaseOperationKey]

	rollback := rollbackOperation("rb-create-1", createOperation("req-create-1"), volumeUID)
	store.setOperation(t, rollback)
	reconcileOnce(t, store)

	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("rollback left the created volume")
	}
	if store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("rollback left the created claim")
	}
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseRolledBack)
	requireStatusField(t, status, "requestId", "rb-create-1")
	requireStatusField(t, status, "operation", OperationRollback)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, status, "boundNodeName", nil)
	requireStatusField(t, status, "observedSpecHash", nil)
	requireStatusField(t, status, "reasonCode", nil)

	data := store.operationData(t)
	if data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatalf("origin.json changed during rollback: before=%s after=%s", originalOrigin, data[api.DatabaseOriginKey])
	}
	if data[api.DatabaseOperationKey] != stringMustMarshal(t, rollback) {
		t.Fatalf("operation.json was overwritten by the reconciler")
	}
	if data[api.DatabaseOperationKey] == originalOperation {
		t.Fatal("test setup did not replace operation.json")
	}

	beforeReplay := store.operationData(t)
	deletesBefore := store.deleteCalls
	reconcileOnce(t, store)
	if store.deleteCalls != deletesBefore {
		t.Fatalf("rollback replay deleted %d more objects", store.deleteCalls-deletesBefore)
	}
	if afterReplay := store.operationData(t); afterReplay[api.DatabaseStatusKey] != beforeReplay[api.DatabaseStatusKey] {
		t.Fatalf("rollback replay rewrote status: before=%s after=%s", beforeReplay[api.DatabaseStatusKey], afterReplay[api.DatabaseStatusKey])
	}
}

func stringMustMarshal(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return string(encoded)
}

// KOSD-C-39: a create rollback refuses a same-name claim that replaced the
// created one and does not delete or rewrite either claim.
func TestRollbackCreate__KeepsForeignClaimAndFails(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-replace")
	replacement := candidateClaim()
	replacement.SetUID("uid-replaced")
	replacement.SetResourceVersion("99")
	replacement.SetLabels(map[string]string{markers.OwnerUID: volumeUID})
	replacement.SetAnnotations(map[string]string{api.DatabaseRequestAnnotation: "req-create-replace"})
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = replacement
	before := replacement.DeepCopy()

	store.setOperation(t, rollbackOperation("rb-create-replace", createOperation("req-create-replace"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonRollbackExistingClaim)
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("rollback deleted the volume although the claim was replaced")
	}
	if after := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; !objectsEqual(before, after) {
		t.Fatalf("rollback changed the replacement claim")
	}
}

// KOSD-C-39: a rollback of create that carries preexistingClaim=true fails
// with ResultStorageRollbackExistingClaim before any object change.
func TestRollbackCreate__RejectsPreexistingClaimRollback(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-flag")
	rollback := rollbackOperation("rb-create-flag", createOperation("req-create-flag"), volumeUID)
	rollback["preexistingClaim"] = true
	store.setOperation(t, rollback)
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonRollbackExistingClaim)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("a refused rollback changed the database objects")
	}
}

// KOSD-C-39: rollback fields copied from the original request must match
// field-by-field; a changed declaration fails with ResultStorageOperationInvalid
// and leaves objects and evidence untouched.
func TestRollback__FailsOnInvalidCopiedFields(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-copy")
	rollback := rollbackOperation("rb-create-copy", createOperation("req-create-copy"), volumeUID)
	declaration := rollback["declaration"].(map[string]any)
	declaration["resources"] = map[string]any{"requests": map[string]any{"storage": "2Gi"}}
	store.setOperation(t, rollback)
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonOperationInvalid)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("an invalid rollback changed the database objects")
	}
}

// KOSD-C-39: rollbackOf must carry exactly operation, requestId and volumeUid;
// an extra key makes the request invalid.
func TestRollback__RejectsMalformedRollbackOf(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-malformed")
	rollback := rollbackOperation("rb-malformed", createOperation("req-create-malformed"), volumeUID)
	rollback["rollbackOf"].(map[string]any)["extra"] = "field"
	store.setOperation(t, rollback)
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonOperationInvalid)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
	}
}

// KOSD-C-39: without origin.json evidence a rollback cannot establish
// ownership and fails with ResultStorageVolumeOwnershipMismatch without object
// changes.
func TestRollback__FailsWithoutOriginEvidence(t *testing.T) {
	store := newFakeStore()
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = candidateClaim()
	store.setOperation(t, rollbackOperation("rb-no-evidence", createOperation("req-missing"), "uid-original"))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 || store.markCalls != 0 {
		t.Fatalf("deleteCalls=%d markCalls=%d, want no object change", store.deleteCalls, store.markCalls)
	}
	if store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("rollback without evidence removed the claim")
	}
}

// KOSD-C-39: rollbackOf must match the recorded origin evidence; a wrong
// original requestId or Volume UID fails with OwnershipMismatch.
func TestRollback__FailsOnRollbackOfMismatch(t *testing.T) {
	cases := []struct {
		name  string
		build func(volumeUID string) map[string]any
	}{
		{name: "wrong requestId", build: func(volumeUID string) map[string]any {
			operation := rollbackOperation("rb-wrong-request", createOperation("req-create-1"), volumeUID)
			operation["rollbackOf"].(map[string]any)["requestId"] = "req-other"
			return operation
		}},
		{name: "wrong volumeUid", build: func(volumeUID string) map[string]any {
			return rollbackOperation("rb-wrong-uid", createOperation("req-create-1"), "uid-other-volume")
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			volumeUID, _ := createdAndBound(t, store, "req-create-1")
			store.setOperation(t, test.build(volumeUID))
			reconcileOnce(t, store)

			status := store.recordedStatus(t)
			requireStatusField(t, status, "phase", PhaseFailed)
			requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
			if store.deleteCalls != 0 {
				t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
			}
			if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
				store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
				t.Fatal("a mismatched rollback changed the database objects")
			}
		})
	}
}

// KOSD-C-39 / KOSD-C-146: an adopt rollback deletes the Volume created by the
// adopt, restores the adopted claim to an unmanaged terminal state with spec
// and UID intact, removes even the released marker and the snapshot, and
// reports RolledBack with explicit nulls.
func TestRollbackAdopt__RemovesMarkersAndSnapshotAndKeepsClaimSpec(t *testing.T) {
	store := newFakeStore()
	volumeUID, claimUID := adoptedAndBound(t, store, "req-adopt-1")
	originalData := store.operationData(t)
	originalOrigin := originalData[api.DatabaseOriginKey]
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	originalSpec, _, _ := unstructured.NestedMap(claim.Object, "spec")
	// A Volume delete previously wrote the released marker; the same rollback
	// transaction must still remove it.
	labels := claim.GetLabels()
	labels[markers.Released] = "true"
	claim.SetLabels(labels)
	claim.SetResourceVersion(store.nextRevision())

	rollback := rollbackOperation("rb-adopt-1", adoptOperation("req-adopt-1"), volumeUID)
	store.setOperation(t, rollback)
	reconcileOnce(t, store)

	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("adopt rollback left the volume")
	}
	cleaned := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if cleaned == nil {
		t.Fatal("adopt rollback deleted the adopted claim")
	}
	if cleaned.GetUID() != types.UID(claimUID) {
		t.Fatalf("claim UID = %s, want the original %s", cleaned.GetUID(), claimUID)
	}
	afterSpec, _, _ := unstructured.NestedMap(cleaned.Object, "spec")
	if !mapEqual(originalSpec, afterSpec) {
		t.Fatalf("adopt rollback changed the claim spec: before=%v after=%v", originalSpec, afterSpec)
	}
	cleanedLabels := cleaned.GetLabels()
	for _, key := range []string{markers.ManagedBy, markers.AdoptedBy, markers.AdoptionReason, markers.OwnerUID, markers.Released} {
		if _, present := cleanedLabels[key]; present {
			t.Fatalf("label %q survived the adopt rollback: %v", key, cleanedLabels)
		}
	}
	cleanedAnnotations := cleaned.GetAnnotations()
	for _, key := range []string{markers.AdoptedAt, api.DatabaseRequestAnnotation} {
		if _, present := cleanedAnnotations[key]; present {
			t.Fatalf("annotation %q survived the adopt rollback: %v", key, cleanedAnnotations)
		}
	}
	remaining, err := store.List(context.Background(), configMapResource, api.SystemNamespace,
		api.AdoptionRecordLabel+"="+api.AdoptionRecordValue+","+api.AdoptionUIDLabel+"="+claimUID)
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("snapshots remaining = %d, want 0", len(remaining))
	}
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseRolledBack)
	requireStatusField(t, status, "requestId", "rb-adopt-1")
	requireStatusField(t, status, "operation", OperationRollback)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, status, "boundNodeName", nil)
	requireStatusField(t, status, "observedSpecHash", nil)
	requireStatusField(t, status, "reasonCode", nil)
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatalf("origin.json changed during adopt rollback")
	}
}

// KOSD-C-39: when marker or snapshot removal fails, an adopt rollback records
// ResultStorageAdoptionRollbackFailed and keeps the claim markers and snapshot
// for retry.
func TestRollbackAdopt__KeepsMarkersAndSnapshotWhenRemovalFails(t *testing.T) {
	store := newFakeStore()
	volumeUID, claimUID := adoptedAndBound(t, store, "req-adopt-fail")
	store.failMarkOn = errors.New("markers conflict")

	store.setOperation(t, rollbackOperation("rb-adopt-fail", adoptOperation("req-adopt-fail"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonAdoptionRollbackFailed)
	requireStatusField(t, status, "volumeUid", volumeUID)
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if claim == nil {
		t.Fatal("failed adopt rollback deleted the adopted claim")
	}
	if claim.GetLabels()[markers.AdoptedBy] != api.DatabaseVolumeName ||
		claim.GetLabels()[markers.OwnerUID] != volumeUID ||
		claim.GetAnnotations()[api.DatabaseRequestAnnotation] != "req-adopt-fail" {
		t.Fatalf("failed adopt rollback lost the claim markers: labels=%v annotations=%v", claim.GetLabels(), claim.GetAnnotations())
	}
	remaining, err := store.List(context.Background(), configMapResource, api.SystemNamespace,
		api.AdoptionRecordLabel+"="+api.AdoptionRecordValue+","+api.AdoptionUIDLabel+"="+claimUID)
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(remaining) != 1 {
		t.Fatalf("snapshots remaining = %d, want 1", len(remaining))
	}
}

// KOSD-C-39: an adopt rollback fails with OwnershipMismatch when a same-name
// claim replaced the adopted claim, without touching the replacement.
func TestRollbackAdopt__KeepsReplacedClaimAndFails(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := adoptedAndBound(t, store, "req-adopt-replace")
	replacement := candidateClaim()
	replacement.SetUID("uid-replacement")
	replacement.SetResourceVersion("99")
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = replacement
	before := replacement.DeepCopy()
	store.deleteCalls, store.markCalls = 0, 0

	store.setOperation(t, rollbackOperation("rb-adopt-replace", adoptOperation("req-adopt-replace"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 || store.markCalls != 0 {
		t.Fatalf("deleteCalls=%d markCalls=%d, want no object change", store.deleteCalls, store.markCalls)
	}
	if after := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; !objectsEqual(before, after) {
		t.Fatal("mismatched adopt rollback changed the replacement claim")
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("mismatched adopt rollback deleted the volume")
	}
}

// KOSD-C-39 / KOSD-C-146: a purge with the exact token deletes the Volume and
// claim and records Purged; the origin evidence stays.
func TestPurge__DeletesVolumeAndClaimWithMatchingToken(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-purge")
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	store.setOperation(t, purgeOperation("req-purge-1", api.DatabaseVolumeName))
	reconcileOnce(t, store)

	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("purge left the database volume or claim")
	}
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhasePurged)
	requireStatusField(t, status, "requestId", "req-purge-1")
	requireStatusField(t, status, "operation", OperationPurge)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, status, "reasonCode", nil)
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatalf("origin.json changed during purge")
	}
}

// KOSD-C-39: a purge with a missing or wrong token fails with
// ResultStoragePurgeTokenInvalid and keeps the objects.
func TestPurge__FailsOnInvalidTokenAndKeepsObjects(t *testing.T) {
	cases := []struct {
		name  string
		token any
	}{
		{name: "wrong token", token: "wrong-token"},
		{name: "missing token", token: nil},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			volumeUID, _ := createdAndBound(t, store, "req-create-token")
			operation := purgeOperation("req-purge-bad", "")
			operation["purgeToken"] = test.token
			store.setOperation(t, operation)
			reconcileOnce(t, store)

			status := store.recordedStatus(t)
			requireStatusField(t, status, "phase", PhaseFailed)
			requireStatusField(t, status, "reasonCode", ReasonPurgeTokenInvalid)
			requireStatusField(t, status, "volumeUid", volumeUID)
			if store.deleteCalls != 0 {
				t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
			}
			if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
				store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
				t.Fatal("an invalid purge token changed the database objects")
			}
		})
	}
}

// KOSD-C-39: an unconfirmed delete leaves a purge at
// ResultStorageVolumeDeleteUncertain and keeps the objects for retry.
func TestPurge__FailsUncertainWhenDeleteFails(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-uncertain")
	store.failDelete = func(ref write.Ref) error {
		return errors.New("api unavailable")
	}
	store.setOperation(t, purgeOperation("req-purge-uncertain", api.DatabaseVolumeName))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeDeleteUncertain)
	requireStatusField(t, status, "volumeUid", volumeUID)
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("an uncertain delete removed the database objects from the store")
	}
}

// KOSD-C-39 / KOSD-C-146: purge refuses when the claim no longer belongs to
// the recorded Volume and leaves both objects untouched.
func TestPurge__FailsOwnershipMismatchWhenClaimBelongsToAnotherVolume(t *testing.T) {
	store := newFakeStore()
	_, _ = createdAndBound(t, store, "req-create-foreign")
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	labels := claim.GetLabels()
	labels[markers.OwnerUID] = "uid-another-volume"
	claim.SetLabels(labels)
	claim.SetResourceVersion(store.nextRevision())

	store.setOperation(t, purgeOperation("req-purge-foreign", api.DatabaseVolumeName))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("an ownership mismatch changed the database objects")
	}
}

// committedDeployment is an installation Deployment already present in the
// KOS namespace, which closes rollback eligibility.
func committedDeployment() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": controlPlaneDeployment, "namespace": api.SystemNamespace},
	}}
}

// KOSD-C-39: once any installation Deployment is committed the original
// request can no longer be rolled back; the objects and origin evidence stay.
func TestRollback__KeepsObjectsWhenInstallCommitted(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-committed")
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	store.deployments[objectKey(api.SystemNamespace, controlPlaneDeployment)] = committedDeployment()

	store.setOperation(t, rollbackOperation("rb-committed", createOperation("req-create-committed"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none after commit", store.deleteCalls)
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("a committed installation's database objects were deleted")
	}
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatalf("origin.json changed when rollback was refused")
	}
}

// KOSD-C-39: an unknown install commitment state (Deployment list fails)
// fails the round without changing any object.
func TestRollback__KeepsObjectsWhenCommitStateUnknown(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-unknown")
	store.setOperation(t, rollbackOperation("rb-unknown", createOperation("req-create-unknown"), volumeUID))
	store.failList = func() bool { return true }

	err := testReconciler(store).Reconcile(context.Background())
	if err == nil {
		t.Fatal("Reconcile() succeeded although the Deployment list failed")
	}
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none when commit state is unknown", store.deleteCalls)
	}
	if _, present := store.operationData(t)[api.DatabaseStatusKey]; present {
		// An earlier Bound status may already be present; make sure it was not
		// replaced by a rollback outcome.
		if status := store.recordedStatus(t); status["phase"] == PhaseRolledBack || status["phase"] == PhaseFailed && status["operation"] == OperationRollback {
			t.Fatalf("an uncertain rollback wrote a terminal status: %v", status)
		}
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("an uncertain rollback deleted the database objects")
	}
}

// KOSD-C-39: serialization spans the original request until it is terminated;
// a rollback submitted while the original is Pending is never taken over, so
// its unfinished status and evidence stay untouched.
func TestRollback__WaitsWhileOriginalIsUnfinished(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-pending")
	store.setStatusRaw(t, `{"schemaVersion":1,"requestId":"req-create-pending","phase":"Pending","operation":"create","volumeUid":"`+volumeUID+`","claimName":"`+api.DatabaseVolumeName+`","boundNodeName":null,"reasonCode":null,"observedSpecHash":null}`)
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	store.setOperation(t, rollbackOperation("rb-pending", createOperation("req-create-pending"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhasePending)
	requireStatusField(t, status, "requestId", "req-create-pending")
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none for a non-terminal original", store.deleteCalls)
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("a non-terminal original rollback deleted the database objects")
	}
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("a non-terminal original rollback replaced origin.json")
	}
}

// KOSD-C-39: only a recorded terminated original request (Bound or Failed
// with a verifiable Volume UID) whose identity matches rollbackOf may be taken
// over; a recorded Bound status of another request is not evidence.
func TestRollback__RefusesMismatchedOriginalTerminus(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-mismatch")
	store.setStatusRaw(t, `{"schemaVersion":1,"requestId":"req-create-other","phase":"Bound","operation":"create","volumeUid":"`+volumeUID+`","claimName":"`+api.DatabaseVolumeName+`","boundNodeName":"worker-1","reasonCode":null,"observedSpecHash":null}`)
	store.setOperation(t, rollbackOperation("rb-mismatch", createOperation("req-create-mismatch"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none for a mismatched original terminus", store.deleteCalls)
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("a mismatched original rollback deleted the database objects")
	}
}

// KOSD-C-39: an adopt rollback verifies this transaction's snapshot before its
// first write; a missing snapshot fails OwnershipMismatch and changes nothing.
func TestRollbackAdopt__RefusesWhenSnapshotMissing(t *testing.T) {
	store := newFakeStore()
	volumeUID, claimUID := adoptedAndBound(t, store, "req-adopt-nosnap")
	for key, object := range store.configMaps {
		if object.GetLabels()[api.AdoptionUIDLabel] == claimUID {
			delete(store.configMaps, key)
		}
	}
	store.markCalls, store.deleteCalls = 0, 0
	store.setOperation(t, rollbackOperation("rb-adopt-nosnap", adoptOperation("req-adopt-nosnap"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.markCalls != 0 || store.deleteCalls != 0 {
		t.Fatalf("markCalls=%d deleteCalls=%d, want no object change", store.markCalls, store.deleteCalls)
	}
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if claim == nil || claim.GetLabels()[markers.AdoptedBy] != api.DatabaseVolumeName {
		t.Fatal("a refused adopt rollback removed the claim markers")
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("a refused adopt rollback deleted the volume")
	}
}

// KOSD-C-39: an adopt rollback deletes only snapshots labelled with the
// original claim UID; another transaction's snapshot stays.
func TestRollbackAdopt__KeepsAnotherTransactionSnapshot(t *testing.T) {
	store := newFakeStore()
	volumeUID, claimUID := adoptedAndBound(t, store, "req-adopt-other-snapshot")
	other := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": "adoption-snapshot-uid-other-1", "namespace": api.SystemNamespace,
			"uid": "uid-other-snapshot", "resourceVersion": "3",
			"labels": map[string]any{
				api.AdoptionRecordLabel: api.AdoptionRecordValue,
				api.AdoptionUIDLabel:    "uid-other",
			},
		},
	}}
	store.configMaps[objectKey(api.SystemNamespace, other.GetName())] = other
	store.setOperation(t, rollbackOperation("rb-adopt-other", adoptOperation("req-adopt-other-snapshot"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseRolledBack)
	for key, object := range store.configMaps {
		if object.GetLabels()[api.AdoptionUIDLabel] == "uid-other" {
			if key != objectKey(api.SystemNamespace, other.GetName()) {
				t.Fatalf("unexpected snapshot key %s", key)
			}
			continue
		}
		if object.GetLabels()[api.AdoptionUIDLabel] == claimUID {
			t.Fatalf("the rolled back transaction's snapshot survived: %s", key)
		}
	}
	if store.configMaps[objectKey(api.SystemNamespace, other.GetName())] == nil {
		t.Fatal("the adopt rollback deleted another transaction's snapshot")
	}
}

// KOSD-C-39: a purge must match the recorded PVC UID. A replacement claim that
// reuses the name and markers but has another UID is not deleted and the
// Volume is kept.
func TestPurge__RejectsReplacementClaimWithDifferentUID(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-replacement")
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	replacement := candidateClaim()
	replacement.SetUID("uid-replacement")
	replacement.SetResourceVersion("99")
	replacement.SetLabels(map[string]string{markers.OwnerUID: volumeUID})
	replacement.SetAnnotations(map[string]string{api.DatabaseRequestAnnotation: "req-create-replacement"})
	store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] = replacement
	before := replacement.DeepCopy()

	store.setOperation(t, purgeOperation("req-purge-replacement", api.DatabaseVolumeName))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none for a replaced claim", store.deleteCalls)
	}
	if after := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]; !objectsEqual(before, after) {
		t.Fatal("the replacement claim changed")
	}
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
		t.Fatal("purge deleted the volume although the recorded PVC was replaced")
	}
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("origin.json changed during the refused purge")
	}
}

// KOSD-C-39: a Failed original with verifiable residual objects is a
// terminated request and may be taken over without an installation commit.
func TestRollbackCreate__TakesOverFailedOriginalWithResidualObjects(t *testing.T) {
	store := newFakeStore()
	store.setOperation(t, createOperation("req-create-failed"))
	reconcileOnce(t, store)
	bindClaim(store, "worker-2")
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseFailed)
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil {
		t.Fatal("the failed original left no verifiable volume")
	}
	volumeUID := string(volume.GetUID())

	store.setOperation(t, rollbackOperation("rb-failed", createOperation("req-create-failed"), volumeUID))
	reconcileOnce(t, store)

	requireStatusField(t, store.recordedStatus(t), "phase", PhaseRolledBack)
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("the failed original's residual objects survived the rollback")
	}
}

// KOSD-C-39: a Failed original whose origin.json and status.json still record
// UIDs but whose Volume and claim are both gone has no verifiable residual
// object, so the rollback fails with OwnershipMismatch instead of reporting an
// empty RolledBack.
func TestRollbackCreate__RejectsEmptyRollbackWhenResidualObjectsAreGone(t *testing.T) {
	store := newFakeStore()
	store.setOperation(t, createOperation("req-create-empty"))
	reconcileOnce(t, store)
	bindClaim(store, "worker-2")
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseFailed)
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil {
		t.Fatal("the failed original left no recorded volume UID")
	}
	volumeUID := string(volume.GetUID())
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	delete(store.volumes, objectKey(api.SystemNamespace, api.DatabaseVolumeName))
	delete(store.claims, objectKey(api.SystemNamespace, api.DatabaseVolumeName))
	store.deleteCalls = 0

	store.setOperation(t, rollbackOperation("rb-empty", createOperation("req-create-empty"), volumeUID))
	reconcileOnce(t, store)

	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseFailed)
	requireStatusField(t, status, "requestId", "rb-empty")
	requireStatusField(t, status, "operation", OperationRollback)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
	if store.deleteCalls != 0 {
		t.Fatalf("deleteCalls = %d, want none", store.deleteCalls)
	}
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("origin.json changed during the refused empty rollback")
	}
}

// KOSD-C-39: an adopt rollback verifies the claim's own attribution before its
// first write; an emptied or foreign claim is refused without changes.
func TestRollbackAdopt__RefusesClaimWithoutThisTransactionAttribution(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*unstructured.Unstructured)
	}{
		{name: "empty request annotation", mutate: func(claim *unstructured.Unstructured) {
			claim.SetAnnotations(map[string]string{})
		}},
		{name: "empty owner-uid", mutate: func(claim *unstructured.Unstructured) {
			labels := claim.GetLabels()
			delete(labels, markers.OwnerUID)
			claim.SetLabels(labels)
		}},
		{name: "foreign adoption-reason", mutate: func(claim *unstructured.Unstructured) {
			labels := claim.GetLabels()
			labels[markers.AdoptionReason] = "another-reason"
			claim.SetLabels(labels)
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			volumeUID, claimUID := adoptedAndBound(t, store, "req-adopt-attribution")
			test.mutate(store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)])
			store.deleteCalls, store.markCalls = 0, 0

			store.setOperation(t, rollbackOperation("rb-adopt-attribution", adoptOperation("req-adopt-attribution"), volumeUID))
			reconcileOnce(t, store)

			status := store.recordedStatus(t)
			requireStatusField(t, status, "phase", PhaseFailed)
			requireStatusField(t, status, "reasonCode", ReasonVolumeOwnershipMismatch)
			if store.deleteCalls != 0 || store.markCalls != 0 {
				t.Fatalf("deleteCalls=%d markCalls=%d, want no object change", store.deleteCalls, store.markCalls)
			}
			if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] == nil {
				t.Fatal("the refused adopt rollback deleted the volume")
			}
			snapshots, err := store.List(context.Background(), configMapResource, api.SystemNamespace,
				api.AdoptionRecordLabel+"="+api.AdoptionRecordValue+","+api.AdoptionUIDLabel+"="+claimUID)
			if err != nil {
				t.Fatalf("list snapshots: %v", err)
			}
			if len(snapshots) != 1 {
				t.Fatalf("snapshots remaining = %d, want 1", len(snapshots))
			}
		})
	}
}

// KOSD-C-39: a claim deleted by the API stays Terminating until the PVC
// protection finalizer is removed. The rollback must wait through that state
// instead of reporting ResultStorageVolumeDeleteUncertain while the object is
// already going away.
func TestRollbackCreate__WaitsForTerminatingClaimThenReportsRolledBack(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-terminating")
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	store.holdClaimDeletion = true
	store.setOperation(t, rollbackOperation("rb-create-terminating", createOperation("req-create-terminating"), volumeUID))
	reconcileOnce(t, store)

	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("rollback left the created volume")
	}
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if claim == nil || claim.GetDeletionTimestamp() == nil {
		t.Fatal("the claim is not in the expected Terminating state")
	}
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhasePending)
	requireStatusField(t, status, "requestId", "rb-create-terminating")
	requireStatusField(t, status, "operation", OperationRollback)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, status, "reasonCode", nil)
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("origin.json changed while waiting for the claim deletion")
	}

	delete(store.claims, objectKey(api.SystemNamespace, api.DatabaseVolumeName))
	reconcileOnce(t, store)

	if store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("rollback left the created claim")
	}
	status = store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseRolledBack)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "reasonCode", nil)
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("origin.json changed across the completed rollback")
	}
}

// KOSD-C-39: the same Terminating wait also preserves the empty-rollback guard
// for a Failed original: once the rollback has verified the residual objects,
// their final disappearance completes the transaction instead of looking like
// an empty rollback.
func TestRollbackCreate__WaitsForTerminatingClaimAfterFailedOriginal(t *testing.T) {
	store := newFakeStore()
	store.setOperation(t, createOperation("req-create-failed-terminating"))
	reconcileOnce(t, store)
	bindClaim(store, "worker-2")
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhaseFailed)
	volume := store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if volume == nil {
		t.Fatal("the failed original left no verifiable volume")
	}
	volumeUID := string(volume.GetUID())
	store.holdClaimDeletion = true
	store.setOperation(t, rollbackOperation("rb-failed-terminating", createOperation("req-create-failed-terminating"), volumeUID))
	reconcileOnce(t, store)
	requireStatusField(t, store.recordedStatus(t), "phase", PhasePending)

	delete(store.claims, objectKey(api.SystemNamespace, api.DatabaseVolumeName))
	reconcileOnce(t, store)
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhaseRolledBack)
	requireStatusField(t, status, "reasonCode", nil)
	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil ||
		store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("the failed original's residual objects survived the rollback")
	}
}

// KOSD-C-39: purge likewise waits for a Terminating claim and reports Purged
// only after the claim is gone; it must not write Failed/Uncertain while the
// API is still completing the accepted delete.
func TestPurge__WaitsForTerminatingClaimThenReportsPurged(t *testing.T) {
	store := newFakeStore()
	volumeUID, _ := createdAndBound(t, store, "req-create-purge-terminating")
	originalOrigin := store.operationData(t)[api.DatabaseOriginKey]
	store.holdClaimDeletion = true
	store.setOperation(t, purgeOperation("req-purge-terminating", api.DatabaseVolumeName))
	reconcileOnce(t, store)

	if store.volumes[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("purge left the database volume")
	}
	claim := store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)]
	if claim == nil || claim.GetDeletionTimestamp() == nil {
		t.Fatal("the claim is not in the expected Terminating state")
	}
	status := store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhasePending)
	requireStatusField(t, status, "requestId", "req-purge-terminating")
	requireStatusField(t, status, "operation", OperationPurge)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "claimName", api.DatabaseVolumeName)
	requireStatusField(t, status, "reasonCode", nil)
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("origin.json changed while waiting for the claim purge")
	}

	delete(store.claims, objectKey(api.SystemNamespace, api.DatabaseVolumeName))
	reconcileOnce(t, store)

	if store.claims[objectKey(api.SystemNamespace, api.DatabaseVolumeName)] != nil {
		t.Fatal("purge left the database claim")
	}
	status = store.recordedStatus(t)
	requireStatusField(t, status, "phase", PhasePurged)
	requireStatusField(t, status, "volumeUid", volumeUID)
	requireStatusField(t, status, "reasonCode", nil)
	if data := store.operationData(t); data[api.DatabaseOriginKey] != originalOrigin {
		t.Fatal("origin.json changed across the completed purge")
	}
}
