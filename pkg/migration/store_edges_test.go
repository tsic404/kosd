package migration

import (
	"context"
	"testing"
	"time"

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

// migrationApplyReactor emulates a server-side apply: the patch body is the
// desired object, which is the shape the store expects back.
func migrationApplyReactor(action clienttesting.Action) (bool, runtime.Object, error) {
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

// migrationStoreObjects are the objects the production store reads and writes.
func migrationStoreObjects() (*unstructured.Unstructured, *unstructured.Unstructured) {
	migration := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "VolumeMigration",
		"metadata": map[string]any{
			"name": "move", "namespace": "apps", "uid": "uid-migration",
			"finalizers": []any{"kos.tsic.top/volume-migration"},
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "uid-migration",
			},
		},
		"spec":   map[string]any{"volume": "data", "targetStorageClass": "fast"},
		"status": map[string]any{"phase": PhasePreflight},
	}}
	volume := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Volume",
		"metadata": map[string]any{
			"name": "data", "namespace": "apps", "uid": "uid-volume",
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "uid-volume",
			},
		},
		"spec":   map[string]any{"capacity": "1Gi"},
		"status": map[string]any{"boundClaim": "data"},
	}}
	return migration, volume
}

// migrationTargetClaim is the target claim the flow creates.
func migrationTargetClaim() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name": "move-target", "namespace": "apps",
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "uid-migration",
			},
		},
		"spec": map[string]any{"storageClassName": "fast"},
	}}
}

// migrationStepJob is one step Job of the flow.
func migrationStepJob() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{
			"name": "move-copy", "namespace": "apps",
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  "uid-migration",
			},
		},
		"spec": map[string]any{"backoffLimit": int64(0)},
	}}
}

// TestWriterStore__ReadsAndWritesThroughTheAdmittedPath pins C-04 and C-40's
// production allocation: the store reads the served classes, creates and
// deletes the target claim and step Jobs, writes the two statuses and the
// release marker, and records the flow's events.
func TestWriterStore__ReadsAndWritesThroughTheAdmittedPath(t *testing.T) {
	ctx := context.Background()
	migration, volume := migrationStoreObjects()
	claimGVR := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
	jobGVR := schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}
	migrationGVR := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "volumemigrations"}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			migrationGVR: "VolumeMigrationList",
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "volumes"}: "VolumeList",
			claimGVR:                            "PersistentVolumeClaimList",
			jobGVR:                              "JobList",
			{Version: "v1", Resource: "events"}: "EventList",
		},
		migration, volume,
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "data", "namespace": "apps"},
		}},
		migrationStepJob(),
	)
	fake.PrependReactor("patch", "*", migrationApplyReactor)
	writer := &write.Writer{
		Dynamic: fake,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "VolumeMigration"}: "volumemigrations",
			{Group: api.Group, Kind: "Volume"}:          "volumes",
			{Kind: "PersistentVolumeClaim"}:             "persistentvolumeclaims",
			{Group: "batch", Kind: "Job"}:               "jobs",
		},
		Scope: write.Scope{Namespaces: map[string]bool{"apps": true}, Groups: map[string]bool{}},
	}
	store := NewWriterStore(writer)
	migrationRef := write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "VolumeMigration", Namespace: "apps", Name: "move"}

	if read, err := store.Get(ctx, migrationRef); err != nil || read.GetName() != "move" {
		t.Fatalf("get migration = %+v, %v", read, err)
	}
	if _, err := store.Get(ctx, write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "VolumeMigration", Namespace: "apps", Name: "absent"}); err == nil {
		t.Fatal("a missing migration read as an object")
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

	if _, err := store.CreateClaim(ctx, migrationTargetClaim()); err != nil {
		t.Fatalf("create the target claim: %v", err)
	}
	if err := store.DeleteClaim(ctx, write.Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "move-target"}); err != nil {
		t.Fatalf("delete the target claim: %v", err)
	}
	created := migrationStepJob()
	created.SetName("move-verify")
	if _, err := store.CreateJob(ctx, "apps", created); err != nil {
		t.Fatalf("create the step Job: %v", err)
	}
	if err := store.DeleteJob(ctx, "apps", write.Ref{Group: "batch", Version: "v1", Kind: "Job", Namespace: "apps", Name: "move-copy"}); err != nil {
		t.Fatalf("delete the step Job: %v", err)
	}

	if _, err := store.MarkOn(ctx, volume, map[string]string{markers.Released: ReleasedValue}, nil); err != nil {
		t.Fatalf("mark the source released: %v", err)
	}
	if _, err := store.ApplyStatus(ctx, migration.DeepCopy()); err != nil {
		t.Fatalf("apply the migration status: %v", err)
	}
	if _, err := store.ApplyVolumeStatus(ctx, volume.DeepCopy()); err != nil {
		t.Fatalf("apply the volume binding status: %v", err)
	}
	if _, err := store.SetFinalizers(ctx, migrationRef, []string{"kos.tsic.top/volume-migration", "kos.tsic.top/protect"}); err != nil {
		t.Fatalf("set the finalizers: %v", err)
	}
	if err := store.RecordEvent(ctx, migration, "Normal", EventSourceReleased, "source released", time.Now()); err != nil {
		t.Fatalf("record the release event: %v", err)
	}
}
