package panel

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	credentialpkg "github.com/tsic404/kosd/pkg/credential"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/write"
)

// The notification page's object classes, as the cluster serves them
// (KOSD-C-19).
var (
	channelResource      = schema.GroupVersionResource{Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceChannel}
	subscriptionResource = schema.GroupVersionResource{Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceSubscription}
	recordResource       = schema.GroupVersionResource{Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceDeliveryRecord}
)

// notificationReadings resolves the notification page's items from the declared
// object classes (NOTIFY-C-7): the channel and subscription projections and the
// delivery records the controller wrote. The page and the controller read the
// same objects, so a record the page shows is one the controller stored.
type notificationReadings struct {
	// dynamic reads the declared object classes.
	dynamic dynamic.Interface
	// secrets reports whether a channel has a registered credential; nil
	// reports none set, because the host holds no credential store.
	secrets notification.SecretSource
	// now supplies the observation time; nil reads the clock at request time.
	now func() time.Time
}

// newNotificationReadings builds the page reader over the cluster's declared
// objects.
func newNotificationReadings(client dynamic.Interface, secrets notification.SecretSource, now func() time.Time) *notificationReadings {
	return &notificationReadings{dynamic: client, secrets: secrets, now: now}
}

// Read implements pages.Readings.
func (r *notificationReadings) Read(ctx context.Context, session identity.Session, item extension.PageItem) (pages.Reading, *controlplane.Error) {
	value, failure := r.value(ctx, session, item.ID)
	if failure != nil {
		return pages.Reading{}, failure
	}
	return pages.Reading{Value: value, ObservedAt: r.clock()}, nil
}

// value resolves one declared item. An item this reader does not serve is a
// programming error, not a page without a source.
func (r *notificationReadings) value(ctx context.Context, session identity.Session, item string) (any, *controlplane.Error) {
	switch item {
	case notification.ItemChannels:
		return r.channels(ctx)
	case notification.ItemSubscriptions:
		return r.subscriptions(ctx)
	case notification.ItemDeliveryRecords:
		return r.deliveryRecords(ctx, session)
	default:
		return nil, &controlplane.Error{
			Code:        controlplane.CodeInternal,
			Message:     "通知页条目 " + item + " 没有来源",
			Stage:       controlplane.StageRead,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
}

// channels projects every channel configuration. The credential value never
// enters the projection, only whether one is registered (NOTIFY-C-5).
func (r *notificationReadings) channels(ctx context.Context) (any, *controlplane.Error) {
	objects, failure := r.list(ctx, channelResource)
	if failure != nil {
		return nil, failure
	}
	channels := make([]notification.Channel, 0, len(objects))
	for _, object := range objects {
		var spec notification.ChannelSpec
		if failure := decodeSpec(object, &spec); failure != nil {
			return nil, failure
		}
		isSet, failure := r.isCredentialSet(ctx, object.GetName())
		if failure != nil {
			return nil, failure
		}
		channels = append(channels, notification.ProjectChannel(object.GetName(), spec, isSet))
	}
	return channels, nil
}

// subscriptions projects every subscription's match condition and targets
// (NOTIFY-C-1).
func (r *notificationReadings) subscriptions(ctx context.Context) (any, *controlplane.Error) {
	objects, failure := r.list(ctx, subscriptionResource)
	if failure != nil {
		return nil, failure
	}
	subscriptions := make([]notification.Subscription, 0, len(objects))
	for _, object := range objects {
		var spec notification.SubscriptionSpec
		if failure := decodeSpec(object, &spec); failure != nil {
			return nil, failure
		}
		subscriptions = append(subscriptions, notification.ProjectSubscription(object.GetName(), spec))
	}
	return subscriptions, nil
}

// deliveryRecords projects the records the session may see, each carrying
// whether the source and the subscription it names still exist (NOTIFY-C-3,
// NOTIFY-C-6). A record outlives both objects, so the Owner keeps reading a
// deleted source's records with the marker set instead of losing them.
func (r *notificationReadings) deliveryRecords(ctx context.Context, session identity.Session) (any, *controlplane.Error) {
	records, err := r.records(ctx)
	if err != nil {
		return nil, notificationReadFailure("投递记录来源不可用", err)
	}
	views := make([]notification.RecordView, 0, len(records))
	for _, record := range records {
		object, exists, known, failure := r.sourceObject(ctx, record.Spec.Source)
		if failure != nil {
			return nil, failure
		}
		if !sourceVisible(session, record.Spec.Source, object, exists) {
			continue
		}
		isSubscriptionLive, failure := r.subscriptionExists(ctx, record.Spec.Subscription)
		if failure != nil {
			return nil, failure
		}
		views = append(views, notification.RecordView{
			Record:             record,
			SourceExists:       !known || exists,
			SubscriptionExists: isSubscriptionLive,
		})
	}
	return views, nil
}

// records lists every stored delivery record, oldest first.
func (r *notificationReadings) records(ctx context.Context) ([]notification.Record, error) {
	objects, err := r.dynamic.Resource(recordResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	records := make([]notification.Record, 0, len(objects.Items))
	for index := range objects.Items {
		object := &objects.Items[index]
		var spec notification.RecordSpec
		if err := decodeRecordSpec(object.Object, &spec); err != nil {
			return nil, err
		}
		records = append(records, notification.Record{Name: object.GetName(), Spec: spec})
	}
	sort.SliceStable(records, func(left, right int) bool {
		return records[left].Name < records[right].Name
	})
	return records, nil
}

// sourceObject resolves one record's source. exists is false when the class is
// served and the object is gone; known is false when this host cannot resolve
// the class, and the read then does not claim a deletion it cannot observe.
func (r *notificationReadings) sourceObject(ctx context.Context, ref notification.ObjectRef) (map[string]any, bool, bool, *controlplane.Error) {
	resource, known := sourceResource(ref)
	if !known {
		return nil, false, false, nil
	}
	client := r.dynamic.Resource(resource)
	var (
		object *unstructured.Unstructured
		err    error
	)
	if ref.Namespace == "" {
		object, err = client.Get(ctx, ref.Name, metav1.GetOptions{})
	} else {
		object, err = client.Namespace(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	}
	switch {
	case apierrors.IsNotFound(err):
		return nil, false, true, nil
	case err != nil:
		return nil, false, true, notificationReadFailure("投递记录的来源对象不可读", err)
	}
	return object.Object, true, true, nil
}

// sourceResource resolves the class one record's source names.
func sourceResource(ref notification.ObjectRef) (schema.GroupVersionResource, bool) {
	if ref.Kind == "" {
		return schema.GroupVersionResource{}, false
	}
	if isApplicationRef(ref) {
		return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}, true
	}
	if ref.APIGroup != "" && ref.APIGroup != api.Group {
		return schema.GroupVersionResource{}, false
	}
	resource, known := api.ResourceName(ref.Kind)
	if !known {
		return schema.GroupVersionResource{}, false
	}
	return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: resource}, true
}

// isApplicationRef reports whether a reference names the kernel Application
// class. The kernel group may be written explicitly by an event source or left
// empty by a subscription author; both name the same class.
func isApplicationRef(ref notification.ObjectRef) bool {
	return ref.Kind == "Application" && (ref.APIGroup == "" || ref.APIGroup == api.Group)
}

// sourceVisible judges one record against the visibility of its source
// (KOSD-C-59, NOTIFY-C-6). The Owner sees every record, including one whose
// source is gone; an Application's records follow its owner, members and guest
// rule; another kernel object's records belong to the recording Member.
func sourceVisible(session identity.Session, ref notification.ObjectRef, object map[string]any, exists bool) bool {
	if session.Role == write.RoleOwner {
		return true
	}
	if session.Username == "" || !exists {
		return false
	}
	if isApplicationRef(ref) {
		return applicationVisible(object, session)
	}
	if session.Role != write.RoleMember {
		return false
	}
	return nestedString(object, "spec", "owner") == session.Username
}

// applicationVisible applies an Application's declared visibility to one
// account (KOSD-C-59): the object's owner always sees it, then the member list
// and the guest rule decide.
func applicationVisible(object map[string]any, session identity.Session) bool {
	if owner := nestedString(object, "spec", "owner"); owner != "" && owner == session.Username {
		return true
	}
	if session.Role == write.RoleGuest {
		allowGuests, _, _ := unstructured.NestedBool(object, "spec", "visibility", "allowGuests")
		return allowGuests
	}
	members, _, _ := unstructured.NestedStringSlice(object, "spec", "visibility", "members")
	for _, member := range members {
		if member == session.Username {
			return true
		}
	}
	return false
}

// subscriptionExists reports whether the subscription a record names still
// exists; a deleted subscription leaves its records readable (NOTIFY-C-6).
func (r *notificationReadings) subscriptionExists(ctx context.Context, name string) (bool, *controlplane.Error) {
	if name == "" {
		return false, nil
	}
	_, err := r.dynamic.Resource(subscriptionResource).Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, notificationReadFailure("投递记录的订阅不可读", err)
	}
	return true, nil
}

// isCredentialSet reports whether a channel has a registered credential
// (NOTIFY-C-5). A host with no credential store reports none set instead of
// inventing one.
func (r *notificationReadings) isCredentialSet(ctx context.Context, channel string) (bool, *controlplane.Error) {
	if r.secrets == nil {
		return false, nil
	}
	_, isSet, err := r.secrets.Secret(ctx, channel)
	if err != nil {
		if errors.Is(err, credentialpkg.ErrStoreUnavailable) {
			return false, &controlplane.Error{
				Code:               controlplane.CodeCredentialStoreUnavailable,
				Message:            "渠道凭据存储暂不可用",
				Stage:              controlplane.StageRead,
				Retryable:          true,
				RequiresUserAction: false,
				SideEffects:        controlplane.SideEffectsNone,
			}
		}
		return false, notificationReadFailure("渠道凭据状态不可读", err)
	}
	return isSet, nil
}

// list reads one declared class.
func (r *notificationReadings) list(ctx context.Context, resource schema.GroupVersionResource) ([]unstructured.Unstructured, *controlplane.Error) {
	list, err := r.dynamic.Resource(resource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, notificationReadFailure("通知对象来源不可用", err)
	}
	return list.Items, nil
}

// notificationReadFailure is the page's answer to a cluster read that failed: a
// reason and a retryable read stage, never an empty projection that would look
// like no configuration (KOSD-C-64).
func notificationReadFailure(message string, err error) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeClusterUnavailable,
		Message:     message + "：" + err.Error(),
		Stage:       controlplane.StageRead,
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// decodeSpec reads one object's spec into the product's typed spec.
func decodeSpec(object unstructured.Unstructured, into any) *controlplane.Error {
	encoded, err := json.Marshal(object.Object["spec"])
	if err != nil {
		return notificationReadFailure("对象 spec 无法读取", err)
	}
	if err := json.Unmarshal(encoded, into); err != nil {
		return notificationReadFailure("对象 spec 无法解析", err)
	}
	return nil
}

// decodeRecordSpec reads one delivery record's spec. A record whose spec cannot
// be read is an error, not a record without a result (NOTIFY-C-3).
func decodeRecordSpec(object map[string]any, into *notification.RecordSpec) error {
	encoded, err := json.Marshal(object["spec"])
	if err != nil {
		return err
	}
	return json.Unmarshal(encoded, into)
}

// nestedString reads one string field of an object.
func nestedString(object map[string]any, fields ...string) string {
	value, _, _ := unstructured.NestedString(object, fields...)
	return value
}

// clock returns the moment this read observed its values (KOSD-C-13).
func (r *notificationReadings) clock() time.Time {
	if r.now == nil {
		return time.Now()
	}
	return r.now()
}
