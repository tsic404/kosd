package adoption

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// adoptionApplicationResource is the resource the actions address.
var adoptionApplicationResource = schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: "applications"}

// adoptionConfigMapResource is the resource the snapshot records live under.
var adoptionConfigMapResource = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

// adoptionCluster builds a fake cluster that serves the kernel class and the
// snapshot records.
func adoptionCluster(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		adoptionApplicationResource: "ApplicationList",
		adoptionConfigMapResource:   "ConfigMapList",
	}, objects...)
}

// adoptionObject builds one kernel object with the given labels.
func adoptionObject(name string, uid types.UID, labels map[string]any) *unstructured.Unstructured {
	metadata := map[string]any{"name": name, "namespace": "apps", "uid": string(uid)}
	if labels != nil {
		metadata["labels"] = labels
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Application",
		"metadata": metadata,
		"spec":     map[string]any{"owner": "alice", "replicas": int64(1)},
	}}
}

// adoptionRef names the object the actions take over.
func adoptionRef(name string) write.Ref {
	return write.Ref{Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "apps", Name: name}
}

// adoptionActions builds the actions over one fake cluster with a fixed clock.
func adoptionActions(client *dynamicfake.FakeDynamicClient, clock func() time.Time) *Actions {
	actions := New(&write.Writer{Dynamic: client, Resources: map[schema.GroupKind]string{
		{Group: api.Group, Kind: "Application"}: "applications",
	}})
	actions.Clock = clock
	return actions
}

// adoptionSession is one signed-in member.
func adoptionSession() write.Session {
	return write.Session{Username: "alice", Role: write.RoleMember}
}

// adoptionRecords lists the snapshot records one object has.
func adoptionRecords(t *testing.T, client *dynamicfake.FakeDynamicClient, uid types.UID) []unstructured.Unstructured {
	t.Helper()
	list, err := client.Resource(adoptionConfigMapResource).Namespace(api.SystemNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list snapshot records: %v", err)
	}
	records := make([]unstructured.Unstructured, 0)
	for _, item := range list.Items {
		if item.GetLabels()[adoptedUIDKey] == string(uid) {
			records = append(records, item)
		}
	}
	return records
}

// KOSD-TC-11 / KOSD-AC-5 / KOSD-TC-17 / KOSD-AC-8
func TestAdopt__writesAttributionAndAnImmutableSnapshot(t *testing.T) {
	adoptedAt := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return adoptedAt })
	ref := adoptionRef("shop")

	adopted, err := actions.Adopt(context.Background(), adoptionSession(), ref, "keep-data")
	if err != nil {
		t.Fatalf("Adopt(): %v", err)
	}
	if adopted.GetLabels()[markers.AdoptedBy] != "alice" || adopted.GetLabels()[markers.AdoptionReason] != "keep-data" {
		t.Fatalf("labels = %v, want the adopting identity and reason", adopted.GetLabels())
	}
	if got := adopted.GetAnnotations()[markers.AdoptedAt]; got != adoptedAt.Format(time.RFC3339) {
		t.Fatalf("adopted-at = %q, want %q", got, adoptedAt.Format(time.RFC3339))
	}

	records := adoptionRecords(t, client, "uid-shop")
	if len(records) != 1 {
		t.Fatalf("records = %v, want one snapshot", records)
	}
	record := records[0]
	if record.GetLabels()[RecordLabel] != RecordValue {
		t.Fatalf("record labels = %v, want the adoption record marker", record.GetLabels())
	}
	if record.GetLabels()[adoptedUIDKey] != "uid-shop" || record.GetName() != snapshotName("uid-shop", adoptedAt) {
		t.Fatalf("record = %s %v, want the object's UID and adoption time", record.GetName(), record.GetLabels())
	}
	immutable, found, err := unstructured.NestedBool(record.Object, "immutable")
	if err != nil || !found || !immutable {
		t.Fatalf("record immutable = %v (found %v, err %v), want an immutable snapshot", immutable, found, err)
	}

	snapshot, err := actions.SnapshotOf(context.Background(), ref)
	if err != nil {
		t.Fatalf("SnapshotOf(): %v", err)
	}
	if snapshot.Object != ref || snapshot.Reason != "keep-data" || snapshot.AdoptedBy != "alice" || !snapshot.AdoptedAt.Equal(adoptedAt) {
		t.Fatalf("snapshot = %+v, want the pre-adoption record", snapshot)
	}
	if replicas, ok := snapshot.Spec["replicas"].(float64); !ok || replicas != 1 {
		t.Fatalf("snapshot spec = %v, want the pre-adoption spec", snapshot.Spec)
	}

	// The record is written once: a later change of the object does not move it.
	changed := object.DeepCopy()
	changed.Object["spec"] = map[string]any{"replicas": int64(5)}
	if _, err := client.Resource(adoptionApplicationResource).Namespace("apps").Update(context.Background(), changed, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("change the adopted object: %v", err)
	}
	snapshot, err = actions.SnapshotOf(context.Background(), ref)
	if err != nil {
		t.Fatalf("SnapshotOf() after the change: %v", err)
	}
	if replicas, ok := snapshot.Spec["replicas"].(float64); !ok || replicas != 1 {
		t.Fatalf("snapshot replicas = %v, want the spec at adoption time", snapshot.Spec["replicas"])
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestAdopt__refusesAnObjectKOSAlreadyManagesWithoutASnapshot(t *testing.T) {
	managed := adoptionObject("shop", "uid-shop", map[string]any{markers.ManagedBy: write.ManagedByValue})
	client := adoptionCluster(managed)
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })

	_, err := actions.Adopt(context.Background(), adoptionSession(), adoptionRef("shop"), "keep-data")
	var denied *write.Denied
	if !errors.As(err, &denied) || !strings.Contains(denied.Reason, "already managed") {
		t.Fatalf("Adopt() error = %v, want a refusal naming the existing attribution", err)
	}
	if records := adoptionRecords(t, client, "uid-shop"); len(records) != 0 {
		t.Fatalf("records = %v, want no snapshot for a refused adoption", records)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestAdopt__refusesAReasonTheLabelCannotCarry(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })

	for _, reason := range []string{"", "why not?"} {
		_, err := actions.Adopt(context.Background(), adoptionSession(), adoptionRef("shop"), reason)
		var denied *write.Denied
		if !errors.As(err, &denied) {
			t.Fatalf("Adopt(%q) error = %v, want a refusal", reason, err)
		}
	}
	if records := adoptionRecords(t, client, "uid-shop"); len(records) != 0 {
		t.Fatalf("records = %v, want no snapshot for a refused reason", records)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestRelease__removesTheAttributionAndKeepsTheSnapshot(t *testing.T) {
	adoptedAt := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return adoptedAt })
	ref := adoptionRef("shop")
	if _, err := actions.Adopt(context.Background(), adoptionSession(), ref, "keep-data"); err != nil {
		t.Fatalf("Adopt(): %v", err)
	}

	released, err := actions.Release(context.Background(), adoptionSession(), ref)
	if err != nil {
		t.Fatalf("Release(): %v", err)
	}
	for _, key := range []string{markers.AdoptedBy, markers.AdoptionReason} {
		if _, present := released.GetLabels()[key]; present {
			t.Fatalf("label %q survived the release: %v", key, released.GetLabels())
		}
	}
	if _, present := released.GetAnnotations()[markers.AdoptedAt]; present {
		t.Fatalf("annotation %q survived the release", markers.AdoptedAt)
	}
	if records := adoptionRecords(t, client, "uid-shop"); len(records) != 1 {
		t.Fatalf("records = %v, want the release to keep the pre-adoption snapshot", records)
	}
	if _, err := actions.SnapshotOf(context.Background(), ref); err != nil {
		t.Fatalf("SnapshotOf() after release: %v", err)
	}
	adoptable, err := Adoptable(released.GetLabels())
	if err != nil || !adoptable {
		t.Fatalf("Adoptable(released) = %v, %v, want the object offered again", adoptable, err)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestRelease__refusesAnObjectThatWasNotAdopted(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
	_, err := actions.Release(context.Background(), adoptionSession(), adoptionRef("shop"))
	var denied *write.Denied
	if !errors.As(err, &denied) || !strings.Contains(denied.Reason, "not adopted") {
		t.Fatalf("Release() error = %v, want a refusal naming the attribution", err)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestDecline__recordsTheDecisionAndStopsOfferingTheObject(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
	declined, err := actions.Decline(context.Background(), adoptionSession(), adoptionRef("shop"))
	if err != nil {
		t.Fatalf("Decline(): %v", err)
	}
	if declined.GetLabels()[markers.Declined] != "true" {
		t.Fatalf("labels = %v, want the decline marker", declined.GetLabels())
	}
	adoptable, err := Adoptable(declined.GetLabels())
	if err != nil || adoptable {
		t.Fatalf("Adoptable(declined) = %v, %v, want the object no longer offered", adoptable, err)
	}
	if records := adoptionRecords(t, client, "uid-shop"); len(records) != 0 {
		t.Fatalf("records = %v, want a decline to write no snapshot", records)
	}

	managed := adoptionObject("managed", "uid-managed", map[string]any{markers.ManagedBy: write.ManagedByValue})
	managedClient := adoptionCluster(managed)
	managedActions := adoptionActions(managedClient, func() time.Time { return time.Now().UTC() })
	_, err = managedActions.Decline(context.Background(), adoptionSession(), adoptionRef("managed"))
	var denied *write.Denied
	if !errors.As(err, &denied) || !strings.Contains(denied.Reason, "already managed") {
		t.Fatalf("Decline(managed) error = %v, want a refusal naming the attribution", err)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestSnapshotOf__returnsTheNewestRecordAfterAReadoption(t *testing.T) {
	first := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	second := first.Add(time.Second)
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	now := first
	actions := adoptionActions(client, func() time.Time { return now })
	ref := adoptionRef("shop")
	if _, err := actions.Adopt(context.Background(), adoptionSession(), ref, "first"); err != nil {
		t.Fatalf("first Adopt(): %v", err)
	}
	if _, err := actions.Release(context.Background(), adoptionSession(), ref); err != nil {
		t.Fatalf("Release(): %v", err)
	}
	now = second
	if _, err := actions.Adopt(context.Background(), adoptionSession(), ref, "second"); err != nil {
		t.Fatalf("second Adopt(): %v", err)
	}
	records := adoptionRecords(t, client, "uid-shop")
	if len(records) != 2 {
		t.Fatalf("records = %v, want one record per adoption", records)
	}
	snapshot, err := actions.SnapshotOf(context.Background(), ref)
	if err != nil {
		t.Fatalf("SnapshotOf(): %v", err)
	}
	if snapshot.Reason != "second" || !snapshot.AdoptedAt.Equal(second) {
		t.Fatalf("snapshot = %+v, want the adoption in force", snapshot)
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestSnapshotOf__reportsMissingOrUnreadableRecords(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
	if _, err := actions.SnapshotOf(context.Background(), adoptionRef("shop")); !apierrors.IsNotFound(err) {
		t.Fatalf("SnapshotOf() error = %v, want not found without a record", err)
	}
	if _, err := actions.SnapshotOf(context.Background(), adoptionRef("absent")); err == nil {
		t.Fatal("SnapshotOf() accepted an object that does not exist")
	}

	record := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": "record", "namespace": api.SystemNamespace,
			"labels": map[string]any{adoptedUIDKey: "uid-shop"},
		},
	}}
	if _, err := client.Resource(adoptionConfigMapResource).Namespace(api.SystemNamespace).Create(context.Background(), record, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the incomplete record: %v", err)
	}
	if _, err := actions.SnapshotOf(context.Background(), adoptionRef("shop")); err == nil || !strings.Contains(err.Error(), "carries no snapshot") {
		t.Fatalf("SnapshotOf() error = %v, want the incomplete record named", err)
	}

	record.Object["data"] = map[string]any{dataKey: "not json"}
	if _, err := client.Resource(adoptionConfigMapResource).Namespace(api.SystemNamespace).Update(context.Background(), record, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("write the malformed record: %v", err)
	}
	if _, err := actions.SnapshotOf(context.Background(), adoptionRef("shop")); err == nil || !strings.Contains(err.Error(), "decode snapshot record") {
		t.Fatalf("SnapshotOf() error = %v, want the malformed record named", err)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestAdoptable__offersOnlyUnmanagedObjectsTheUserDidNotDecline(t *testing.T) {
	cases := []struct {
		name   string
		labels map[string]string
		want   bool
		err    bool
	}{
		{name: "unmanaged", labels: nil, want: true},
		{name: "unmanaged with unrelated labels", labels: map[string]string{"app": "shop"}, want: true},
		{name: "managed", labels: map[string]string{markers.ManagedBy: write.ManagedByValue}, want: false},
		{name: "adopted", labels: map[string]string{markers.AdoptedBy: "alice", markers.AdoptionReason: "kept"}, want: false},
		{name: "declined", labels: map[string]string{markers.Declined: "true"}, want: false},
		{name: "half-written attribution", labels: map[string]string{markers.AdoptedBy: "alice"}, err: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := Adoptable(testCase.labels)
			if testCase.err {
				if err == nil {
					t.Fatalf("Adoptable() = %v, want the unreadable attribution refused", got)
				}
				return
			}
			if err != nil || got != testCase.want {
				t.Fatalf("Adoptable() = %v, %v, want %v", got, err, testCase.want)
			}
		})
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestNew__buildsTheGateAndTheWallClock(t *testing.T) {
	actions := New(&write.Writer{Dynamic: adoptionCluster()})
	if actions.Gate == nil {
		t.Fatal("New() built no serialization gate")
	}
	if got := actions.now(); got.IsZero() || got.Location() != time.UTC {
		t.Fatalf("now() = %s, want a UTC wall-clock instant", got)
	}
	if got := (&Actions{}).now(); got.IsZero() {
		t.Fatal("now() without a configured clock returned zero")
	}
}

// KOSD-TC-11 / KOSD-AC-5 / KOSD-TC-17 / KOSD-AC-8
func TestActions__returnTheReadSnapshotAndWriteFailures(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	broken := adoptionObject("broken", "uid-broken", map[string]any{markers.AdoptedBy: "alice"})
	ref := adoptionRef("shop")

	cases := []struct {
		name    string
		prepare func(*dynamicfake.FakeDynamicClient)
		objects []runtime.Object
		action  func(context.Context, *Actions, write.Ref) error
		want    string
	}{
		{
			name: "adopt reads a missing object",
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Adopt(ctx, adoptionSession(), adoptionRef("absent"), "keep")
				return err
			},
			want: "not found",
		},
		{
			name:    "adopt reads a half-written attribution",
			objects: []runtime.Object{broken},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Adopt(ctx, adoptionSession(), adoptionRef("broken"), "keep")
				return err
			},
			want: "incomplete adoption",
		},
		{
			name: "adopt refuses when the snapshot cannot be written",
			prepare: func(client *dynamicfake.FakeDynamicClient) {
				client.PrependReactor("create", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("snapshot refused")
				})
			},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Adopt(ctx, adoptionSession(), ref, "keep")
				return err
			},
			want: "snapshot refused",
		},
		{
			name: "adopt leaves the snapshot behind when the marker write fails",
			prepare: func(client *dynamicfake.FakeDynamicClient) {
				client.PrependReactor("update", "applications", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("marker write refused")
				})
			},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Adopt(ctx, adoptionSession(), ref, "keep")
				return err
			},
			want: "marker write refused",
		},
		{
			name: "adopt refuses a spec that is not an object",
			objects: []runtime.Object{&unstructured.Unstructured{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1", "kind": "Application",
				"metadata": map[string]any{"name": "bad-spec", "namespace": "apps", "uid": "uid-bad-spec"},
				"spec":     "not-an-object",
			}}},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Adopt(ctx, adoptionSession(), adoptionRef("bad-spec"), "keep")
				return err
			},
			want: "read spec of",
		},
		{
			name: "release reads a missing object",
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Release(ctx, adoptionSession(), adoptionRef("absent"))
				return err
			},
			want: "not found",
		},
		{
			name:    "release reads a half-written attribution",
			objects: []runtime.Object{broken},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Release(ctx, adoptionSession(), adoptionRef("broken"))
				return err
			},
			want: "incomplete adoption",
		},
		{
			name: "release returns the marker write failure",
			objects: []runtime.Object{adoptionObject("adopted-shop", "uid-adopted", map[string]any{
				markers.AdoptedBy: "alice", markers.AdoptionReason: "kept",
			})},
			prepare: func(client *dynamicfake.FakeDynamicClient) {
				client.PrependReactor("update", "applications", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("release refused")
				})
			},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Release(ctx, adoptionSession(), adoptionRef("adopted-shop"))
				return err
			},
			want: "release refused",
		},
		{
			name: "decline reads a missing object",
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Decline(ctx, adoptionSession(), adoptionRef("absent"))
				return err
			},
			want: "not found",
		},
		{
			name:    "decline reads a half-written attribution",
			objects: []runtime.Object{broken},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Decline(ctx, adoptionSession(), adoptionRef("broken"))
				return err
			},
			want: "incomplete adoption",
		},
		{
			name: "decline returns the marker write failure",
			prepare: func(client *dynamicfake.FakeDynamicClient) {
				client.PrependReactor("update", "applications", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("decline refused")
				})
			},
			action: func(ctx context.Context, actions *Actions, ref write.Ref) error {
				_, err := actions.Decline(ctx, adoptionSession(), ref)
				return err
			},
			want: "decline refused",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			objects := append([]runtime.Object{object}, testCase.objects...)
			client := adoptionCluster(objects...)
			if testCase.prepare != nil {
				testCase.prepare(client)
			}
			actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
			err := testCase.action(context.Background(), actions, ref)
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("action error = %v, want one naming %q", err, testCase.want)
			}
		})
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestSnapshotOf__returnsTheListFailure(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	client.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("record listing refused")
	})
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
	if _, err := actions.SnapshotOf(context.Background(), adoptionRef("shop")); err == nil || !strings.Contains(err.Error(), "record listing refused") {
		t.Fatalf("SnapshotOf() error = %v, want the list failure", err)
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestAdopt__stopsWhenTheObjectGateIsHeld(t *testing.T) {
	client := adoptionCluster(adoptionObject("shop", "uid-shop", nil))
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
	ref := adoptionRef("shop")
	held := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_ = actions.Gate.Do(context.Background(), ref.Key(), func(context.Context) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := actions.Adopt(ctx, adoptionSession(), ref, "keep")
	close(release)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Adopt() error = %v, want the cancelled context while the object is held", err)
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestAdopt__recordsAnObjectWithoutASpecAsAnEmptySnapshot(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	delete(object.Object, "spec")
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC) })
	if _, err := actions.Adopt(context.Background(), adoptionSession(), adoptionRef("shop"), "keep"); err != nil {
		t.Fatalf("Adopt(): %v", err)
	}
	snapshot, err := actions.SnapshotOf(context.Background(), adoptionRef("shop"))
	if err != nil {
		t.Fatalf("SnapshotOf(): %v", err)
	}
	if snapshot.Spec == nil || len(snapshot.Spec) != 0 {
		t.Fatalf("snapshot spec = %v, want the empty spec recorded", snapshot.Spec)
	}
}

// KOSD-TC-11 / KOSD-AC-5
func TestAdopt__refusesASpecThatCannotBeEncoded(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	object.Object["spec"] = map[string]any{"value": math.NaN()}
	client := adoptionCluster(object)
	actions := adoptionActions(client, func() time.Time { return time.Now().UTC() })
	_, err := actions.Adopt(context.Background(), adoptionSession(), adoptionRef("shop"), "keep")
	if err == nil || !strings.Contains(err.Error(), "encode snapshot of") {
		t.Fatalf("Adopt() error = %v, want the unencodable snapshot refused", err)
	}
}

// KOSD-TC-17 / KOSD-AC-8
func TestSnapshotOf__returnsTheRecordWithTheNewestCreationTime(t *testing.T) {
	object := adoptionObject("shop", "uid-shop", nil)
	client := adoptionCluster(object)
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	first := now
	actions := adoptionActions(client, func() time.Time { return now })
	ref := adoptionRef("shop")
	if _, err := actions.Adopt(context.Background(), adoptionSession(), ref, "first"); err != nil {
		t.Fatalf("Adopt(): %v", err)
	}
	if _, err := actions.Release(context.Background(), adoptionSession(), ref); err != nil {
		t.Fatalf("Release(): %v", err)
	}
	now = first.Add(time.Second)
	if _, err := actions.Adopt(context.Background(), adoptionSession(), ref, "second"); err != nil {
		t.Fatalf("second Adopt(): %v", err)
	}
	records := adoptionRecords(t, client, "uid-shop")
	if len(records) != 2 {
		t.Fatalf("records = %v, want two", records)
	}
	newestReason := ""
	for index := range records {
		raw, _, err := unstructured.NestedString(records[index].Object, "data", dataKey)
		if err != nil {
			t.Fatalf("read record data: %v", err)
		}
		snapshot := Snapshot{}
		if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		created := metav1.NewTime(first.Add(time.Duration(index) * time.Hour))
		if index == 1 {
			newestReason = snapshot.Reason
		}
		records[index].SetCreationTimestamp(created)
		if _, err := client.Resource(adoptionConfigMapResource).Namespace(api.SystemNamespace).Update(context.Background(), &records[index], metav1.UpdateOptions{}); err != nil {
			t.Fatalf("date the record: %v", err)
		}
	}
	snapshot, err := actions.SnapshotOf(context.Background(), ref)
	if err != nil {
		t.Fatalf("SnapshotOf(): %v", err)
	}
	if snapshot.Reason != newestReason {
		t.Fatalf("snapshot reason = %q, want the newest record %q", snapshot.Reason, newestReason)
	}
}
