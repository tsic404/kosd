package device

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// deviceCluster is the fake cluster the fact writes and lists read.
func deviceCluster(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nodeDeviceResource: "NodeDeviceList"}, objects...)
}

// deviceWriter is the write path the device rules use.
func deviceWriter(client *dynamicfake.FakeDynamicClient) *write.Writer {
	return &write.Writer{Dynamic: client, Resources: map[schema.GroupKind]string{
		{Group: api.Group, Kind: "NodeDevice"}: "nodedevices",
	}}
}

// fact builds one stored NodeDevice fact.
func fact(name, node, observedAt string) *unstructured.Unstructured {
	spec := map[string]any{"node": node}
	if observedAt != "" {
		spec["observedAt"] = observedAt
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "NodeDevice",
		"metadata": map[string]any{"name": name, "labels": map[string]any{
			markers.ManagedBy: write.ManagedByValue,
		}},
		"spec": spec,
	}}
	object.SetCreationTimestamp(metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)))
	return object
}

// storedFact reads one fact back.
func storedFact(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := client.Resource(nodeDeviceResource).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the fact %s: %v", name, err)
	}
	return object
}

// TestCheckBoundary__MarksAFactWhoseNodeDiffersAndIsIdempotent pins C-37's
// stored boundary rule: a fact whose spec.node differs from its name is
// invalid, the mark is written once, and a matching fact is left untouched.
// KOSD-TC-155.
func TestCheckBoundary__MarksAFactWhoseNodeDiffersAndIsIdempotent(t *testing.T) {
	violating := fact("node-a", "node-b", "2026-03-01T00:00:00Z")
	client := deviceCluster(violating)
	validator := &Validator{Writer: deviceWriter(client)}
	if found, err := validator.CheckBoundary(context.Background(), violating); err != nil || !found {
		t.Fatalf("CheckBoundary = %v, %v, want a violation marked", found, err)
	}
	stored := storedFact(t, client, "node-a")
	if stored.GetLabels()[markers.Invalid] == "" {
		t.Fatalf("labels = %v, want the invalid mark", stored.GetLabels())
	}

	// A second check of the same fact writes nothing.
	updates := 0
	client.PrependReactor("update", "nodedevices", func(k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		return false, nil, nil
	})
	if found, err := validator.CheckBoundary(context.Background(), stored); err != nil || !found {
		t.Fatalf("repeat CheckBoundary = %v, %v, want the violation still reported", found, err)
	}
	if updates != 0 {
		t.Fatalf("repeat check wrote %d updates, want none", updates)
	}

	matching := fact("node-c", "node-c", "2026-03-01T00:00:00Z")
	if found, err := validator.CheckBoundary(context.Background(), matching); err != nil || found {
		t.Fatalf("CheckBoundary of a matching fact = %v, %v, want no violation", found, err)
	}
}

// TestValidatorMarks__SetAndClearOnlyWhenTheStoredValueDiffers pins C-06's
// no-op rule: a stale mark and a cleared mark are written only when the label
// state actually changes, and a validator without a writer refuses.
// KOSD-TC-155.
func TestValidatorMarks__SetAndClearOnlyWhenTheStoredValueDiffers(t *testing.T) {
	client := deviceCluster(fact("node-a", "node-a", "2026-03-01T00:00:00Z"))
	validator := &Validator{Writer: deviceWriter(client)}
	ref := write.RefOf(fact("node-a", "node-a", ""))
	if err := validator.MarkStale(context.Background(), ref); err != nil {
		t.Fatalf("mark stale: %v", err)
	}
	if storedFact(t, client, "node-a").GetLabels()[markers.Stale] == "" {
		t.Fatal("the stale mark was not stored")
	}
	if err := validator.MarkStale(context.Background(), ref); err != nil {
		t.Fatalf("repeat mark stale: %v", err)
	}
	updates := 0
	client.PrependReactor("update", "nodedevices", func(k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		return false, nil, nil
	})
	if err := validator.MarkStale(context.Background(), ref); err != nil {
		t.Fatalf("third mark stale: %v", err)
	}
	if updates != 0 {
		t.Fatalf("a present mark was rewritten %d times", updates)
	}
	if err := validator.ClearStale(context.Background(), ref); err != nil {
		t.Fatalf("clear stale: %v", err)
	}
	if storedFact(t, client, "node-a").GetLabels()[markers.Stale] != "" {
		t.Fatal("the stale mark was not cleared")
	}

	if err := (&Validator{}).MarkInvalid(context.Background(), ref); err == nil {
		t.Fatal("a validator without a writer wrote a mark")
	}
}

// TestMaintainerRun__MarksStaleAndInvalidFactsAndReclaimsAVanishedNode pins
// C-37's maintenance round: an old observation is marked stale, a fresh one is
// cleared, a boundary violation is marked invalid, and the fact of a node gone
// past the reclaim window is deleted while a node seen missing only now is kept.
// KOSD-TC-155.
func TestMaintainerRun__MarksStaleAndInvalidFactsAndReclaimsAVanishedNode(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	client := deviceCluster(
		fact("node-stale", "node-stale", "2026-02-28T00:00:00Z"),
		fact("node-fresh", "node-fresh", "2026-03-01T11:00:00Z"),
		fact("node-invalid", "other-node", "2026-03-01T11:00:00Z"),
		fact("node-gone", "node-gone", "2026-03-01T11:00:00Z"),
	)
	writer := deviceWriter(client)
	maintainer := NewMaintainer(writer, func(_ context.Context, name string) (bool, error) {
		return name != "node-gone", nil
	})
	maintainer.Now = func() time.Time { return now }
	if err := maintainer.Run(ctx); err != nil {
		t.Fatalf("first round: %v", err)
	}
	if storedFact(t, client, "node-stale").GetLabels()[markers.Stale] == "" {
		t.Fatal("an old observation was not marked stale")
	}
	if storedFact(t, client, "node-fresh").GetLabels()[markers.Stale] != "" {
		t.Fatal("a fresh observation was marked stale")
	}
	if storedFact(t, client, "node-invalid").GetLabels()[markers.Invalid] == "" {
		t.Fatal("a boundary violation was not marked invalid")
	}
	// The reused fact's node now matches, so the invalid mark stays: C-37 makes
	// it sticky rather than trusted again.
	if _, err := client.Resource(nodeDeviceResource).Get(ctx, "node-gone", metav1.GetOptions{}); err != nil {
		t.Fatalf("a node seen missing only now was reclaimed: %v", err)
	}

	// Past the reclaim window the same fact is deleted.
	maintainer.Now = func() time.Time { return now.Add(ReclaimAfter + time.Second) }
	if err := maintainer.Run(ctx); err != nil {
		t.Fatalf("second round: %v", err)
	}
	if _, err := client.Resource(nodeDeviceResource).Get(ctx, "node-gone", metav1.GetOptions{}); err == nil {
		t.Fatal("a fact past the reclaim window was kept")
	}
	// The node coming back resets the absence window.
	maintainer.NodeExists = func(context.Context, string) (bool, error) { return true, nil }
	maintainer.Now = func() time.Time { return now.Add(2*ReclaimAfter + time.Second) }
	if err := maintainer.Run(ctx); err != nil {
		t.Fatalf("reclaim with every node present: %v", err)
	}
}

// TestMaintainerRun__KeepsGoingAfterOneObjectFails pins C-37's isolation: a
// node lookup failure is collected, the other facts are still marked, and a
// round without a writer or client refuses.
// KOSD-TC-155.
func TestMaintainerRun__KeepsGoingAfterOneObjectFails(t *testing.T) {
	ctx := context.Background()
	client := deviceCluster(
		fact("node-a", "node-a", "2026-03-01T11:00:00Z"),
		fact("node-b", "node-b", "2026-03-01T11:00:00Z"),
	)
	lookups := 0
	maintainer := NewMaintainer(deviceWriter(client), func(_ context.Context, name string) (bool, error) {
		lookups++
		if name == "node-a" {
			return false, errors.New("the node read failed")
		}
		return true, nil
	})
	maintainer.Now = func() time.Time { return time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC) }
	err := maintainer.Run(ctx)
	if err == nil || lookups != 2 {
		t.Fatalf("round = %v after %d lookups, want one failure collected and both facts visited", err, lookups)
	}
	if _, exists := storedFact(t, client, "node-b").GetLabels()[markers.Stale]; exists {
		t.Fatal("a fresh fact was marked stale")
	}

	if err := (&Maintainer{}).Run(ctx); err == nil {
		t.Fatal("a maintainer without a writer ran a round")
	}
	if err := (&Maintainer{Writer: &write.Writer{}}).Run(ctx); err == nil {
		t.Fatal("a maintainer without a dynamic client ran a round")
	}
}

// TestBuildView__WarnsAndExcludesInvalidOrOccupiedDevices pins C-37's read
// projection: the four layers are reported independently, an occupied or
// invalid device is not allocatable, and both states are surfaced as warnings.
// KOSD-TC-155.
func TestBuildView__WarnsAndExcludesInvalidOrOccupiedDevices(t *testing.T) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "NodeDevice",
		"metadata":   map[string]any{"name": "node-a", "labels": map[string]any{}},
		"spec": map[string]any{
			"node":       "node-a",
			"observedAt": "2026-03-01T11:00:00Z",
			"devices": []any{
				map[string]any{"name": "free", "present": true, "recognized": true, "driverReady": true, "published": true},
				map[string]any{"name": "held", "present": true, "recognized": true, "driverReady": true, "published": true,
					"occupancy": map[string]any{"source": "storage", "reference": "pool-1"}},
				map[string]any{"name": "absent", "present": false, "recognized": true, "driverReady": true, "published": true},
			},
		},
	}}
	view := BuildView([]*unstructured.Unstructured{object}, now)
	if len(view.Devices) != 3 {
		t.Fatalf("devices = %+v, want the three reported facts", view.Devices)
	}
	if !view.Devices[0].IsAllocatable {
		t.Fatalf("free device = %+v, want allocatable", view.Devices[0])
	}
	for _, device := range view.Devices[1:] {
		if device.IsAllocatable {
			t.Fatalf("device %+v is presented as free", device)
		}
	}
	if !view.Devices[1].IsOccupied || view.Devices[1].OccupancySource != "storage" ||
		view.Devices[1].OccupancyReference != "pool-1" {
		t.Fatalf("held device = %+v, want the occupancy source and reference", view.Devices[1])
	}
	free := view.Allocatable()
	if len(free) != 1 || free[0].Name != "free" {
		t.Fatalf("allocatable = %+v, want only the free device", free)
	}

	// A fact outside the boundary is invalid even before the marker is written,
	// and both its devices and the warning say so.
	invalid := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "NodeDevice",
		"metadata":   map[string]any{"name": "node-b", "labels": map[string]any{}},
		"spec": map[string]any{"node": "node-c", "observedAt": "2026-03-01T11:00:00Z",
			"devices": []any{map[string]any{"name": "disk", "present": true, "recognized": true,
				"driverReady": true, "published": true}}},
	}}
	view = BuildView([]*unstructured.Unstructured{invalid}, now)
	if len(view.Warnings) != 1 || view.Devices[0].IsAllocatable {
		t.Fatalf("invalid fact warnings = %v device %+v, want one warning and no free device", view.Warnings, view.Devices)
	}

	// A stale fact is marked stale on every presented device and warned about,
	// while a fact that cannot be decoded only contributes a warning.
	stale := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "NodeDevice",
		"metadata":   map[string]any{"name": "node-c", "labels": map[string]any{}},
		"spec": map[string]any{"node": "node-c", "observedAt": "2026-02-20T00:00:00Z",
			"devices": []any{map[string]any{"name": "disk"}}},
	}}
	view = BuildView([]*unstructured.Unstructured{stale, {Object: map[string]any{"metadata": map[string]any{"name": "broken"}, "spec": "not-an-object"}}}, now)
	if !view.Devices[0].IsStale {
		t.Fatalf("stale device = %+v, want the stale marker", view.Devices[0])
	}
	if len(view.Warnings) != 2 {
		t.Fatalf("warnings = %v, want the stale and decode warnings", view.Warnings)
	}
}
