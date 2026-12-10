package panel

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// getFailCluster fails every object read while its list reads stay real.
type getFailCluster struct {
	inner *pageCluster
}

// Resource implements dynamic.Interface.
func (c getFailCluster) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return getFailResource{NamespaceableResourceInterface: c.inner.Resource(resource)}
}

// getFailResource overrides the single-object read of one class.
type getFailResource struct {
	dynamic.NamespaceableResourceInterface
}

// Namespace implements dynamic.NamespaceableResourceInterface.
func (r getFailResource) Namespace(namespace string) dynamic.ResourceInterface {
	return getFailReads{ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace)}
}

// Get implements dynamic.ResourceInterface.
func (r getFailResource) Get(context.Context, string, metav1.GetOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, errors.New("the API server is unreachable")
}

// getFailReads overrides the namespaced single-object read.
type getFailReads struct {
	dynamic.ResourceInterface
}

// Get implements dynamic.ResourceInterface.
func (r getFailReads) Get(context.Context, string, metav1.GetOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, errors.New("the API server is unreachable")
}

// TestNotificationChannels__ReportsAnUndecodableSpec pins the page boundary:
// a channel whose spec cannot be decoded is a read failure, not a channel
// without configuration.
// KOSD-TC-155.
func TestNotificationChannels__ReportsAnUndecodableSpec(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(channelResource, "", "broken", map[string]any{"spec": "not an object"})
	readings := newNotificationReadings(cluster, nil, nil)
	_, failure := readings.Read(context.Background(), identity.Session{},
		extension.PageItem{ID: notification.ItemChannels})
	if failure == nil || failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("undecodable channel = %+v, want the retryable read failure", failure)
	}
}

// TestNotificationSubscriptions__ReportsAnUnreadableClassAndAnUndecodableSpec
// pins the same boundary for the subscription item: a class the host cannot
// list and a spec it cannot decode are both read failures.
// KOSD-TC-155.
func TestNotificationSubscriptions__ReportsAnUnreadableClassAndAnUndecodableSpec(t *testing.T) {
	unreadable := newNotificationReadings(&failingPageCluster{}, nil, nil)
	if _, failure := unreadable.Read(context.Background(), identity.Session{},
		extension.PageItem{ID: notification.ItemSubscriptions}); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unreadable subscription class = %+v, want the retryable read failure", failure)
	}

	cluster := newPageCluster()
	cluster.put(subscriptionResource, "", "broken", map[string]any{"spec": "not an object"})
	readings := newNotificationReadings(cluster, nil, nil)
	if _, failure := readings.Read(context.Background(), identity.Session{},
		extension.PageItem{ID: notification.ItemSubscriptions}); failure == nil {
		t.Fatal("an undecodable subscription was projected")
	}
}

// TestNotificationRecords__KeepsStoredOrderAndReportsAnUndecodableRecord pins
// NOTIFY-C-3: the record item is ordered by name and a record whose spec cannot
// be decoded is a read failure rather than a record without a result.
// KOSD-TC-155.
func TestNotificationRecords__KeepsStoredOrderAndReportsAnUndecodableRecord(t *testing.T) {
	cluster := newPageCluster()
	for _, name := range []string{"delivery-a", "delivery-b"} {
		cluster.put(recordResource, "", name, map[string]any{
			"spec": map[string]any{"channel": "hooks", "subscription": "apps"},
		})
	}
	readings := newNotificationReadings(cluster, nil, nil)
	views := readRecords(t, readings, identity.Session{Username: "owner", Role: write.RoleOwner})
	if len(views) != 2 || views[0].Record.Name != "delivery-a" || views[1].Record.Name != "delivery-b" {
		t.Fatalf("records = %+v, want the stored name order", views)
	}

	broken := newPageCluster()
	broken.put(recordResource, "", "delivery-a", map[string]any{"spec": "not an object"})
	if _, failure := newNotificationReadings(broken, nil, nil).Read(context.Background(),
		identity.Session{Username: "owner", Role: write.RoleOwner},
		extension.PageItem{ID: notification.ItemDeliveryRecords}); failure == nil {
		t.Fatal("an undecodable record was projected")
	}

	if _, failure := newNotificationReadings(&failingPageCluster{}, nil, nil).Read(context.Background(),
		identity.Session{Username: "owner", Role: write.RoleOwner},
		extension.PageItem{ID: notification.ItemDeliveryRecords}); failure == nil {
		t.Fatal("an unreadable record class was projected")
	}
}

// TestNotificationDeliveryRecords__ReportsAnUnreadableSourceAndSubscription
// pins NOTIFY-C-6's read boundary: a source object or a subscription that
// cannot be read is a retryable failure, never a record marked deleted.
// KOSD-TC-155.
func TestNotificationDeliveryRecords__ReportsAnUnreadableSourceAndSubscription(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(recordResource, "", "delivery-1-1", map[string]any{
		"spec": map[string]any{
			"channel":      "hooks",
			"subscription": "apps",
			"source":       map[string]any{"kind": "Volume", "name": "data"},
		},
	})
	readings := newNotificationReadings(getFailCluster{inner: cluster}, nil, nil)
	if _, failure := readings.Read(context.Background(),
		identity.Session{Username: "owner", Role: write.RoleOwner},
		extension.PageItem{ID: notification.ItemDeliveryRecords}); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unreadable source = %+v, want the retryable read failure", failure)
	}

	sourceLess := newPageCluster()
	sourceLess.put(recordResource, "", "delivery-1-1", map[string]any{
		"spec": map[string]any{"channel": "hooks", "subscription": "apps", "source": map[string]any{}},
	})
	readings = newNotificationReadings(getFailCluster{inner: sourceLess}, nil, nil)
	if _, failure := readings.Read(context.Background(),
		identity.Session{Username: "owner", Role: write.RoleOwner},
		extension.PageItem{ID: notification.ItemDeliveryRecords}); failure == nil {
		t.Fatal("an unreadable subscription was projected")
	}
}

// TestNotificationDeliveryRecords__LeavesAnUnknownClassUnjudgedAndReportsAnAbsentObject
// pins NOTIFY-C-6's marker rules: a source class this host cannot resolve is
// not claimed deleted, while a served class with the object gone is marked
// absent and keeps the Owner's record.
// KOSD-TC-155.
func TestNotificationDeliveryRecords__LeavesAnUnknownClassUnjudgedAndReportsAnAbsentObject(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(recordResource, "", "delivery-unknown", map[string]any{
		"spec": map[string]any{"channel": "hooks", "subscription": "apps", "source": map[string]any{"kind": "Widget"}},
	})
	cluster.put(recordResource, "", "delivery-volume", map[string]any{
		"spec": map[string]any{
			"channel": "hooks", "subscription": "apps",
			"source": map[string]any{"kind": "Volume", "name": "gone"},
		},
	})
	readings := newNotificationReadings(cluster, nil, nil)
	views := readRecords(t, readings, identity.Session{Username: "owner", Role: write.RoleOwner})
	if len(views) != 2 {
		t.Fatalf("owner read %d records, want both", len(views))
	}
	for _, view := range views {
		switch view.Record.Name {
		case "delivery-unknown":
			if !view.SourceExists {
				t.Error("a source class this host cannot resolve was claimed deleted")
			}
		case "delivery-volume":
			if view.SourceExists {
				t.Error("an absent cluster object was reported present")
			}
		}
	}
}

// TestNotificationSubscriptionExists__TreatsAnEmptyReferenceAsAbsent pins
// NOTIFY-C-6: a record that names no subscription is not one whose subscription
// still exists, and the read does not fail.
// KOSD-TC-155.
func TestNotificationSubscriptionExists__TreatsAnEmptyReferenceAsAbsent(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(recordResource, "", "delivery-1-1", map[string]any{
		"spec": map[string]any{"channel": "hooks", "source": map[string]any{}},
	})
	views := readRecords(t, newNotificationReadings(cluster, nil, nil),
		identity.Session{Username: "owner", Role: write.RoleOwner})
	if len(views) != 1 || views[0].SubscriptionExists {
		t.Fatalf("views = %+v, want one record with no live subscription", views)
	}
}

// TestNotificationSourceVisible__AppliesTheApplicationAndOwnershipRules pins
// NOTIFY-C-6 and KOSD-C-59: an Application's records follow its visibility
// rule, another kernel object's records belong to the recording Member, and a
// role that is neither Owner nor Member sees no object's records.
// KOSD-TC-155.
func TestNotificationSourceVisible__AppliesTheApplicationAndOwnershipRules(t *testing.T) {
	application := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	object := map[string]any{"spec": map[string]any{
		"owner":      "alice",
		"visibility": map[string]any{"allowGuests": true},
	}}
	if !sourceVisible(identity.Session{Username: "guest", Role: write.RoleGuest}, application, object, true) {
		t.Fatal("an application open to guests hid its record from a guest")
	}
	if sourceVisible(identity.Session{Username: "guest", Role: write.RoleGuest}, application,
		map[string]any{"spec": map[string]any{}}, true) {
		t.Fatal("a guest read an application that admits no guest")
	}

	volume := notification.ObjectRef{Kind: "Volume", Name: "data"}
	owned := map[string]any{"spec": map[string]any{"owner": "member"}}
	if !sourceVisible(identity.Session{Username: "member", Role: write.RoleMember}, volume, owned, true) {
		t.Fatal("the recording member did not read their object's record")
	}
	if sourceVisible(identity.Session{Username: "other", Role: write.RoleGuest}, volume, owned, true) {
		t.Fatal("a guest read another account's object record")
	}
	if !sourceVisible(identity.Session{Username: "owner", Role: write.RoleOwner}, volume, owned, true) {
		t.Fatal("the Owner did not read every record")
	}
}

// TestNotificationDecodeSpec__RefusesAnUnencodableAndMistypedSpec pins the
// decode boundary: a spec that cannot be encoded or does not fit the product's
// spec type is a read failure rather than an empty projection.
// KOSD-TC-155.
func TestNotificationDecodeSpec__RefusesAnUnencodableAndMistypedSpec(t *testing.T) {
	unencodable := unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"bad": make(chan int)}}}
	if failure := decodeSpec(unencodable, &notification.ChannelSpec{}); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unencodable spec = %+v, want the read failure", failure)
	}
	mistyped := unstructured.Unstructured{Object: map[string]any{"spec": "not an object"}}
	if failure := decodeSpec(mistyped, &notification.SubscriptionSpec{}); failure == nil {
		t.Fatal("a mistyped spec decoded into the product's spec")
	}
	if err := decodeRecordSpec(map[string]any{"spec": make(chan int)}, &notification.RecordSpec{}); err == nil {
		t.Fatal("an unencodable record spec was accepted")
	}
}
