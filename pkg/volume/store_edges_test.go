package volume

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// volumeApplyReactor emulates a server-side apply: the patch body is the
// desired object.
func volumeApplyReactor(action clienttesting.Action) (bool, runtime.Object, error) {
	patch, ok := action.(clienttesting.PatchAction)
	if !ok {
		return false, nil, nil
	}
	applied := &unstructured.Unstructured{}
	if err := applied.UnmarshalJSON(patch.GetPatch()); err != nil {
		return true, nil, err
	}
	return true, applied, nil
}

// volumeStoreFixture is the stored volume and its bound claim.
func volumeStoreFixture() (*unstructured.Unstructured, *unstructured.Unstructured) {
	volume := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Volume",
		"metadata": map[string]any{
			"name": "data", "namespace": "apps", "uid": "uid-volume",
			"finalizers": []any{Finalizer},
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "uid-volume",
			},
		},
		"spec":   map[string]any{"mobility": "cluster-movable", "capacity": "1Gi"},
		"status": map[string]any{"phase": PhaseBound, "boundClaim": "data"},
	}}
	claim := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name": "data", "namespace": "apps",
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "uid-volume",
			},
		},
		"spec": map[string]any{"resources": map[string]any{"requests": map[string]any{"storage": "1Gi"}}},
	}}
	return volume, claim
}

// TestWriterStore__ReadsAndWritesThroughTheAdmittedPath pins C-04 and C-38's
// production allocation: the store reads the served class and the bound claim,
// creates, applies and deletes that claim, writes the release marker, the
// status and the deletion gate.
func TestWriterStore__ReadsAndWritesThroughTheAdmittedPath(t *testing.T) {
	ctx := context.Background()
	volume, claim := volumeStoreFixture()
	volumeGVR := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "volumes"}
	claimGVR := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			volumeGVR: "VolumeList",
			claimGVR:  "PersistentVolumeClaimList",
		}, volume, claim)
	fake.PrependReactor("patch", "*", volumeApplyReactor)
	writer := &write.Writer{
		Dynamic: fake,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "Volume"}: "volumes",
			{Kind: "PersistentVolumeClaim"}:    "persistentvolumeclaims",
		},
		Scope: write.Scope{Namespaces: map[string]bool{"apps": true}, Groups: map[string]bool{}},
	}
	store := NewWriterStore(writer)
	volumeRef := write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "apps", Name: "data"}

	if read, err := store.Get(ctx, volumeRef); err != nil || read.GetName() != "data" {
		t.Fatalf("get volume = %+v, %v", read, err)
	}
	if _, err := store.Get(ctx, write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "apps", Name: "absent"}); err == nil {
		t.Fatal("a missing volume read as an object")
	}
	if read, err := store.GetResource(ctx, claimGVR, "apps", "data"); err != nil || read.GetName() != "data" {
		t.Fatalf("get claim = %+v, %v", read, err)
	}
	if _, err := store.GetResource(ctx, claimGVR, "", "data"); err == nil {
		t.Fatal("a namespaced claim read cluster-wide resolved")
	}
	if listed, err := store.List(ctx, claimGVR, "apps", ""); err != nil || len(listed) != 1 {
		t.Fatalf("namespaced list = %+v, %v", listed, err)
	}
	if listed, err := store.List(ctx, claimGVR, "", ""); err != nil || len(listed) != 1 {
		t.Fatalf("cluster-wide list = %+v, %v", listed, err)
	}

	desired := claim.DeepCopy()
	desired.SetName("data-expanded")
	if _, err := store.CreateClaim(ctx, desired); err != nil {
		t.Fatalf("create the bound claim: %v", err)
	}
	expanding := claim.DeepCopy()
	expanding.SetLabels(nil)
	if _, err := store.ApplyClaim(ctx, expanding); err != nil {
		t.Fatalf("expand the bound claim: %v", err)
	}
	if err := store.DeleteClaim(ctx, write.Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "data-expanded"}); err != nil {
		t.Fatalf("delete the bound claim: %v", err)
	}
	if _, err := store.MarkOn(ctx, claim, map[string]string{markers.Released: ReleasedValue}, nil); err != nil {
		t.Fatalf("mark the claim released: %v", err)
	}
	statusDoc := volume.DeepCopy()
	statusDoc.SetLabels(nil)
	statusDoc.Object["status"] = map[string]any{"phase": PhaseBound}
	if _, err := store.ApplyStatus(ctx, statusDoc); err != nil {
		t.Fatalf("apply the volume status: %v", err)
	}
	if _, err := store.SetFinalizers(ctx, volumeRef, []string{"kos.tsic.top/protect"}); err != nil {
		t.Fatalf("set the deletion gate: %v", err)
	}
}

// TestStoredReferrers__AnswersNoneWithoutAGateAndTheGatesAnswerWithOne pins
// C-19's read seam: a controller with no reference gate holds no extension
// reference, while a wired gate answers with what it reads.
func TestStoredReferrers__AnswersNoneWithoutAGateAndTheGatesAnswerWithOne(t *testing.T) {
	target := write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "apps", Name: "data"}
	if referrers, err := (&Controller{}).storedReferrers(context.Background(), target); err != nil || referrers != nil {
		t.Fatalf("no gate = %+v, %v; want no referrer", referrers, err)
	}
	held := v1beta1.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	controller := &Controller{references: referenceGate{refs: []v1beta1.ObjectRef{held}}}
	if referrers, err := controller.storedReferrers(context.Background(), target); err != nil || len(referrers) != 1 || referrers[0].Name != "shop" {
		t.Fatalf("wired gate = %+v, %v; want the held reference", referrers, err)
	}
}

// TestPermanent__ReportsTheWritesRetryingCannotFix pins C-38's retry decision:
// a refused write, an unknown resource, an invalid object and a missing object
// are permanent, while a transport failure is retried.
func TestPermanent__ReportsTheWritesRetryingCannotFix(t *testing.T) {
	ref := write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Volume", Namespace: "apps", Name: "data"}
	for name, err := range map[string]error{
		"denied":     &write.Denied{Subject: write.SubjectVolumeReconciler, Object: ref, Reason: "not this writer"},
		"unknown":    &write.UnknownResource{Ref: ref},
		"invalid":    apierrors.NewInvalid(schema.GroupKind{Group: api.Group, Kind: "Volume"}, "data", nil),
		"badrequest": apierrors.NewBadRequest("malformed"),
		"forbidden":  apierrors.NewForbidden(schema.GroupResource{Group: api.Group, Resource: "volumes"}, "data", errors.New("no write")),
	} {
		if !permanent(err) {
			t.Errorf("%s error = %v, want a permanent refusal", name, err)
		}
	}
	if permanent(errors.New("the API server is unreachable")) {
		t.Fatal("a transport failure was reported as permanent")
	}
}

// TestHasFinalizerAndError__CarryTheirOwnAnswers pins the two small seams: the
// deletion gate is reported only when present, and a lost-claim error carries
// the message it was built with.
func TestHasFinalizerAndError__CarryTheirOwnAnswers(t *testing.T) {
	if hasFinalizer(&v1beta1.Volume{}) {
		t.Fatal("a volume without the gate reported a finalizer")
	}
	if !hasFinalizer(&v1beta1.Volume{ObjectMeta: metav1.ObjectMeta{Finalizers: []string{Finalizer}}}) {
		t.Fatal("a volume with the gate reported none")
	}
	if message := (&lostClaimError{message: "the claim is gone"}).Error(); message != "the claim is gone" {
		t.Fatalf("error = %q, want the stored message", message)
	}
	if !isStorageFull(errors.New("write failed: no space left on device")) {
		t.Fatal("an ENOSPC message was not recognised as storage full")
	}
}

// TestWriteStatus__SkipsAnUnchangedStatusAndBlockReferencesDefaultsThePhase pins
// C-06 and C-19: a repeated observation writes nothing, and a blocked deletion
// on a volume with no observed state reports Pending/Unavailable with the
// referrers named.
func TestWriteStatus__SkipsAnUnchangedStatusAndBlockReferencesDefaultsThePhase(t *testing.T) {
	ctx := context.Background()
	volume := &v1beta1.Volume{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Volume"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Generation: 1},
		Spec:       v1beta1.VolumeSpec{Mobility: v1beta1.VolumeMobilityClusterMovable, Capacity: "1Gi"},
	}
	store := newFakeStore(nil)
	controller := NewController(store, Options{})
	if err := controller.writeStatus(ctx, volume, volume.Status); err != nil {
		t.Fatalf("unchanged status write = %v, want no write", err)
	}
	if store.status != nil {
		t.Fatal("an unchanged status was written")
	}

	result, err := controller.blockReferences(ctx, volume, []v1beta1.ObjectRef{
		{Kind: "Application", Namespace: "apps", Name: "shop"},
		{Kind: "Volume", Name: "cluster-scoped"},
	})
	if err != nil || result.RequeueAfter == 0 {
		t.Fatalf("blocked deletion = %+v, %v; want a pending requeue", result, err)
	}
	requirePhase(t, store, PhasePending)
	if health := textValue(store.status["health"].(map[string]any)["state"]); health != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %q, want unavailable", health)
	}
	requireCondition(t, store, ConditionDeletionBlocked, "Application apps/shop")
}

// TestIsStorageFull__RecognizesTheKernelError pins C-56: the kernel's ENOSPC is
// reported as a full backend even when the text names no disk.
func TestIsStorageFull__RecognizesTheKernelError(t *testing.T) {
	if !isStorageFull(fmt.Errorf("write the claim: %w", syscall.ENOSPC)) {
		t.Fatal("ENOSPC was not recognised as storage full")
	}
	if isStorageFull(errors.New("the API server is unreachable")) {
		t.Fatal("a transport failure was reported as storage full")
	}
}
