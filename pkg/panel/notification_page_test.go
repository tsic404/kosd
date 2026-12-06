package panel

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// TestNotificationPage__DeletedSourceKeepsRecordsWithTheirMarkers verifies
// NOTIFY-C-6's retention rule on the page read: a record outlives the source
// and the subscription it names, the Owner still reads it, and the two
// existence markers are false rather than the record disappearing.
func TestNotificationPage__DeletedSourceKeepsRecordsWithTheirMarkers(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(recordResource, "", "delivery-1-1", map[string]any{
		"spec": map[string]any{
			"channel":      "hooks",
			"subscription": "apps",
			"source": map[string]any{
				"apiGroup": "kos.tsic.top", "kind": "Application", "namespace": "apps", "name": "shop",
			},
			"attempt": int64(1),
			"result":  notification.ResultFailed,
			"reason":  "渠道 hooks 未设置凭据",
		},
	})
	readings := newNotificationReadings(cluster, nil, func() time.Time { return time.Unix(0, 0) })

	views := readRecords(t, readings, identity.Session{Username: "owner", Role: write.RoleOwner})
	if len(views) != 1 {
		t.Fatalf("owner read %d records, want 1", len(views))
	}
	if views[0].SourceExists {
		t.Errorf("record of a deleted source reports the source exists")
	}
	if views[0].SubscriptionExists {
		t.Errorf("record of a deleted subscription reports it exists")
	}
	if views[0].Spec.Reason == "" || views[0].Spec.Result != notification.ResultFailed {
		t.Errorf("record lost its result or reason: %+v", views[0].Spec)
	}

	if views := readRecords(t, readings, identity.Session{Username: "alice", Role: write.RoleMember}); len(views) != 0 {
		t.Fatalf("a member read %d records of a deleted source, want 0", len(views))
	}
}

// TestNotificationPage__ApplicationOwnerSeesRecordsWithoutMembership verifies
// KOSD-C-59's owner rule in front of the visibility list: the account that owns
// an application reads its records even when the member list does not name it.
func TestNotificationPage__ApplicationOwnerSeesRecordsWithoutMembership(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(applicationResource(), "apps", "shop", map[string]any{
		"spec": map[string]any{
			"owner":      "alice",
			"visibility": map[string]any{"members": []any{"bob"}},
		},
	})
	cluster.put(subscriptionResource, "", "apps", map[string]any{"spec": map[string]any{}})
	cluster.put(recordResource, "", "delivery-2-1", map[string]any{
		"spec": map[string]any{
			"channel":      "hooks",
			"subscription": "apps",
			"source": map[string]any{
				"kind": "Application", "namespace": "apps", "name": "shop",
			},
			"attempt": int64(1),
			"result":  notification.ResultDelivered,
		},
	})
	readings := newNotificationReadings(cluster, nil, func() time.Time { return time.Unix(0, 0) })

	for _, viewer := range []identity.Session{
		{Username: "alice", Role: write.RoleMember},
		{Username: "bob", Role: write.RoleMember},
	} {
		views := readRecords(t, readings, viewer)
		if len(views) != 1 {
			t.Fatalf("%s read %d records, want 1", viewer.Username, len(views))
		}
		if !views[0].SourceExists || !views[0].SubscriptionExists {
			t.Errorf("%s read markers %+v, want both present", viewer.Username, views[0])
		}
	}

	if views := readRecords(t, readings, identity.Session{Username: "carol", Role: write.RoleMember}); len(views) != 0 {
		t.Fatalf("an unrelated member read %d records, want 0", len(views))
	}
}

// readRecords reads the notification page's record item as one session.
func readRecords(t *testing.T, readings *notificationReadings, session identity.Session) []notification.RecordView {
	t.Helper()
	reading, failure := readings.Read(context.Background(), session, extension.PageItem{ID: notification.ItemDeliveryRecords})
	if failure != nil {
		t.Fatalf("read the delivery records: %v", failure)
	}
	if reading.ObservedAt.IsZero() {
		t.Fatalf("the read carries no observation time")
	}
	views, ok := reading.Value.([]notification.RecordView)
	if !ok {
		t.Fatalf("record item value is %T, want []notification.RecordView", reading.Value)
	}
	return views
}

// applicationResource is the kernel Application class the reader resolves.
func applicationResource() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}
}

// pageCluster is the dynamic client the page reader reads.
type pageCluster struct {
	objects map[schema.GroupVersionResource]map[string]map[string]any
}

// newPageCluster returns an empty cluster.
func newPageCluster() *pageCluster {
	return &pageCluster{objects: map[schema.GroupVersionResource]map[string]map[string]any{}}
}

// Resource implements dynamic.Interface.
func (c *pageCluster) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return pageResource{cluster: c, resource: resource}
}

// put stores one object under its namespace and name.
func (c *pageCluster) put(resource schema.GroupVersionResource, namespace, name string, object map[string]any) {
	if c.objects[resource] == nil {
		c.objects[resource] = map[string]map[string]any{}
	}
	stored := &unstructured.Unstructured{Object: object}
	stored.SetNamespace(namespace)
	stored.SetName(name)
	c.objects[resource][namespace+"/"+name] = stored.DeepCopy().Object
}

// pageResource is one resource of the fake cluster.
type pageResource struct {
	cluster   *pageCluster
	resource  schema.GroupVersionResource
	namespace string
}

// Namespace implements dynamic.NamespaceableResourceInterface.
func (r pageResource) Namespace(namespace string) dynamic.ResourceInterface {
	r.namespace = namespace
	return r
}

// Create implements dynamic.ResourceInterface.
func (r pageResource) Create(_ context.Context, object *unstructured.Unstructured, _ metav1.CreateOptions, _ ...string) (*unstructured.Unstructured, error) {
	if r.cluster.objects[r.resource] == nil {
		r.cluster.objects[r.resource] = map[string]map[string]any{}
	}
	key := r.namespace + "/" + object.GetName()
	if _, exists := r.cluster.objects[r.resource][key]; exists {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: r.resource.Resource}, object.GetName())
	}
	stored := object.DeepCopy()
	r.cluster.objects[r.resource][key] = stored.Object
	return stored, nil
}

// Get implements dynamic.ResourceInterface.
func (r pageResource) Get(_ context.Context, name string, _ metav1.GetOptions, _ ...string) (*unstructured.Unstructured, error) {
	object, found := r.cluster.objects[r.resource][r.namespace+"/"+name]
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: r.resource.Resource}, name)
	}
	return &unstructured.Unstructured{Object: object}, nil
}

// List implements dynamic.ResourceInterface.
func (r pageResource) List(_ context.Context, _ metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	keys := make([]string, 0, len(r.cluster.objects[r.resource]))
	for key := range r.cluster.objects[r.resource] {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	list := &unstructured.UnstructuredList{}
	for _, key := range keys {
		list.Items = append(list.Items, unstructured.Unstructured{Object: r.cluster.objects[r.resource][key]})
	}
	return list, nil
}

// Update implements dynamic.ResourceInterface.
func (r pageResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	return nil, errors.New("page cluster: update is not supported")
}

// UpdateStatus implements dynamic.ResourceInterface.
func (r pageResource) UpdateStatus(context.Context, *unstructured.Unstructured, metav1.UpdateOptions) (*unstructured.Unstructured, error) {
	return nil, errors.New("page cluster: update status is not supported")
}

// Delete implements dynamic.ResourceInterface.
func (r pageResource) Delete(_ context.Context, name string, _ metav1.DeleteOptions, _ ...string) error {
	delete(r.cluster.objects[r.resource], r.namespace+"/"+name)
	return nil
}

// DeleteCollection implements dynamic.ResourceInterface.
func (r pageResource) DeleteCollection(context.Context, metav1.DeleteOptions, metav1.ListOptions) error {
	return errors.New("page cluster: delete collection is not supported")
}

// Watch implements dynamic.ResourceInterface.
func (r pageResource) Watch(context.Context, metav1.ListOptions) (watch.Interface, error) {
	return nil, errors.New("page cluster: watch is not supported")
}

// Patch implements dynamic.ResourceInterface.
func (r pageResource) Patch(context.Context, string, types.PatchType, []byte, metav1.PatchOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, errors.New("page cluster: patch is not supported")
}

// Apply implements dynamic.ResourceInterface.
func (r pageResource) Apply(context.Context, string, *unstructured.Unstructured, metav1.ApplyOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, errors.New("page cluster: apply is not supported")
}

// ApplyStatus implements dynamic.ResourceInterface.
func (r pageResource) ApplyStatus(context.Context, string, *unstructured.Unstructured, metav1.ApplyOptions) (*unstructured.Unstructured, error) {
	return nil, errors.New("page cluster: apply status is not supported")
}
