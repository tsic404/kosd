package install

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
)

// snapshotResources is the discovered shape with one listable collection, one
// resource that cannot be listed and one subresource.
func snapshotResources() []*metav1.APIResourceList {
	return []*metav1.APIResourceList{
		{GroupVersion: "v1", APIResources: []metav1.APIResource{
			{Name: "configmaps", Kind: "ConfigMap", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
			{Name: "bindings", Kind: "Binding", Namespaced: true, Verbs: metav1.Verbs{"get"}},
			{Name: "configmaps/status", Kind: "ConfigMap", Namespaced: true, Verbs: metav1.Verbs{"list"}},
		}},
		{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{
			{Name: "deployments", Kind: "Deployment", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
		}},
	}
}

// snapshotConfigMap builds one object with the fields the diff reads.
func snapshotConfigMap() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": "settings", "namespace": "apps", "uid": "uid-settings",
			"labels":            map[string]any{"app": "shop"},
			"managedFields":     []any{map[string]any{"manager": "kosd"}},
			"resourceVersion":   "42",
			"generation":        int64(3),
			"creationTimestamp": "2026-01-01T00:00:00Z",
		},
		"data": map[string]any{"value": "on", "items": []any{"a", "b"}},
	}}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSnapshotterTake__recordsListedObjectsAndSkipsUnlistableResources(t *testing.T) {
	world := newUnitWorld(t, snapshotResources(), []runtime.Object{snapshotConfigMap()}, nil, nil)
	at := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	snapshot, err := (&Snapshotter{Dynamic: world.dynamic, Discovery: world.discovery, Now: func() time.Time { return at }}).Take(context.Background())
	if err != nil {
		t.Fatalf("Take(): %v", err)
	}
	if !snapshot.At.Equal(at) {
		t.Fatalf("At = %s, want %s", snapshot.At, at)
	}
	key := ObjectKey{Kind: "ConfigMap", Namespace: "apps", Name: "settings"}
	state, found := snapshot.Lookup(key)
	if !found {
		t.Fatalf("snapshot = %+v, want the config map recorded", snapshot.Objects)
	}
	if state.UID != types.UID("uid-settings") || state.Labels["app"] != "shop" {
		t.Fatalf("state = %+v, want the identity and labels", state)
	}
	if state.Fields["data.value"] != "on" || state.Fields["data.items"] != "array[2]" || state.Fields["data.items[0]"] != "a" {
		t.Fatalf("fields = %+v, want the data leaves and array shape", state.Fields)
	}
	for _, path := range []string{"metadata.managedFields", "metadata.resourceVersion", "metadata.generation", "metadata.creationTimestamp"} {
		if _, present := state.Fields[path]; present {
			t.Fatalf("fields carry server bookkeeping %q: %+v", path, state.Fields)
		}
	}
	if _, found := snapshot.Lookup(ObjectKey{Kind: "Binding", Namespace: "apps", Name: "unused"}); found {
		t.Fatal("snapshot recorded a resource discovery does not allow listing")
	}
	if len(snapshot.Objects) != 1 {
		t.Fatalf("snapshot holds %d objects, want the one listable object", len(snapshot.Objects))
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSnapshotterTake__failsInsteadOfReportingAPartialPicture(t *testing.T) {
	at := time.Time{}
	if _, err := (&Snapshotter{}).Take(context.Background()); err == nil || !strings.Contains(err.Error(), "dynamic client and discovery") {
		t.Fatalf("Take() without clients error = %v, want the client requirement", err)
	}
	world := newUnitWorld(t, snapshotResources(), nil, nil, nil)
	if _, err := (&Snapshotter{Dynamic: world.dynamic, Discovery: unitDiscovery{err: errors.New("discovery broke")}}).Take(context.Background()); err == nil || !strings.Contains(err.Error(), "discover resources for the snapshot") {
		t.Fatalf("Take() discovery error = %v, want the discovery failure", err)
	}
	world.dynamic.PrependReactor("list", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list refused")
	})
	if _, err := (&Snapshotter{Dynamic: world.dynamic, Discovery: world.discovery, Now: func() time.Time { return at }}).Take(context.Background()); err == nil || !strings.Contains(err.Error(), "list apps/v1/deployments") {
		t.Fatalf("Take() list error = %v, want the refused collection named", err)
	}
	// A collection the server answers as method-not-supported is outside the
	// snapshot, just like a resource that never existed there.
	world = newUnitWorld(t, snapshotResources(), nil, nil, nil)
	world.dynamic.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewMethodNotSupported(schema.GroupResource{Resource: "configmaps"}, "list")
	})
	snapshot, err := (&Snapshotter{Dynamic: world.dynamic, Discovery: world.discovery}).Take(context.Background())
	if err != nil {
		t.Fatalf("Take() with an unsupported collection: %v", err)
	}
	if len(snapshot.Objects) != 0 {
		t.Fatalf("snapshot = %+v, want the unsupported collection outside the picture", snapshot.Objects)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestFlatten__excludesServerBookkeepingAndChangedFieldsNamesPaths(t *testing.T) {
	fields := flatten(map[string]any{
		"metadata": map[string]any{"resourceVersion": "1", "generation": int64(2), "managedFields": []any{}},
		"spec":     map[string]any{"replicas": int64(1)},
	})
	if _, present := fields["metadata.resourceVersion"]; present {
		t.Fatalf("flatten kept a bookkeeping path: %+v", fields)
	}
	if fields["spec.replicas"] != "1" || fields["spec"] != "object" {
		t.Fatalf("fields = %+v, want the spec leaf and container", fields)
	}
	if len(flatten(map[string]any{})) != 0 {
		t.Fatal("an empty object flattened to fields")
	}

	before := map[string]string{"spec.replicas": "1", "keep": "same"}
	after := map[string]string{"spec.replicas": "2", "added": "new", "keep": "same"}
	changed := changedFields(before, after)
	want := []string{"added", "spec.replicas"}
	if !reflect.DeepEqual(changed, want) {
		t.Fatalf("changedFields() = %v, want %v", changed, want)
	}
	if got := changedFields(map[string]string{"gone": "x"}, nil); !reflect.DeepEqual(got, []string{"gone"}) {
		t.Fatalf("changedFields() = %v, want the removed path", got)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestObjectKeyAndLookup__nameAndFindTheObject(t *testing.T) {
	if got := (ObjectKey{Kind: "ConfigMap", Namespace: "apps", Name: "settings"}).String(); got != "core/ConfigMap/apps/settings" {
		t.Fatalf("String() = %q, want the core-qualified name", got)
	}
	if got := (ObjectKey{Group: "apps", Kind: "Deployment", Name: "web"}).String(); got != "apps/Deployment/web" {
		t.Fatalf("String() = %q, want the group-qualified name", got)
	}
	snapshot := &Snapshot{Objects: map[ObjectKey]ObjectState{
		{Group: "apps", Kind: "Deployment", Namespace: "apps", Name: "web"}: {UID: "uid-web"},
	}}
	key := ObjectKey{Group: "apps", Kind: "Deployment", Namespace: "apps", Name: "web"}
	if state, found := snapshot.Lookup(key); !found || state.UID != "uid-web" {
		t.Fatalf("Lookup() = %+v (found %v), want the recorded object", state, found)
	}
	var nilSnapshot *Snapshot
	if _, found := nilSnapshot.Lookup(key); found {
		t.Fatal("a nil snapshot reported an object")
	}
	if _, found := snapshot.Lookup(ObjectKey{Kind: "ConfigMap", Name: "absent"}); found {
		t.Fatal("Lookup() found an unrecorded object")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSnapshotterNow__usesTheConfiguredClockOrTheWallClock(t *testing.T) {
	fixed := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	if got := (&Snapshotter{Now: func() time.Time { return fixed }}).now(); !got.Equal(fixed) {
		t.Fatalf("now() = %s, want %s", got, fixed)
	}
	if got := (&Snapshotter{}).now(); got.IsZero() {
		t.Fatal("now() returned the zero time without a configured clock")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSnapshotterTake__returnsAMalformedGroupVersion(t *testing.T) {
	world := newUnitWorld(t, []*metav1.APIResourceList{{GroupVersion: "bad//"}}, nil, nil, nil)
	if _, err := (&Snapshotter{Dynamic: world.dynamic, Discovery: world.discovery}).Take(context.Background()); err == nil || !strings.Contains(err.Error(), "parse discovered group version") {
		t.Fatalf("Take() error = %v, want the malformed group version", err)
	}
}
