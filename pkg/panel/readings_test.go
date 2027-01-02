package panel

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	notification "github.com/tsic404/kos-notification/pkg/notification"
	"github.com/tsic404/kos-sdk/manifest"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	credentialpkg "github.com/tsic404/kosd/pkg/credential"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// pageSecrets answers one channel's credential state.
type pageSecrets struct {
	secret string
	isSet  bool
	err    error
}

func TestNotificationChannels__MapExternalCredentialStoreUnavailable(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(channelResource, "", "hooks", map[string]any{"spec": map[string]any{
		"kind": "webhook", "endpoint": "https://hooks.example.test/notify",
	}})
	readings := newNotificationReadings(cluster, pageSecrets{err: credentialpkg.ErrStoreUnavailable},
		func() time.Time { return time.Unix(0, 0) })
	_, failure := readings.Read(context.Background(), identity.Session{Username: "owner", Role: write.RoleOwner},
		extension.PageItem{ID: notification.ItemChannels})
	if failure == nil || failure.Code != controlplane.CodeCredentialStoreUnavailable ||
		failure.Stage != controlplane.StageRead || !failure.Retryable || failure.RequiresUserAction ||
		failure.SideEffects != controlplane.SideEffectsNone {
		t.Fatalf("unavailable external credential store = %+v, want credential_store_unavailable read failure", failure)
	}
}

// Secret implements notification.SecretSource.
func (s pageSecrets) Secret(_ context.Context, _ string) (string, bool, error) {
	return s.secret, s.isSet, s.err
}

// readItem reads one notification page item.
func readItem(t *testing.T, readings *notificationReadings, session identity.Session, item string) any {
	t.Helper()
	reading, failure := readings.Read(context.Background(), session, extension.PageItem{ID: item})
	if failure != nil {
		t.Fatalf("read item %q: %+v", item, failure)
	}
	if reading.ObservedAt.IsZero() {
		t.Fatalf("item %q carries no observation time", item)
	}
	return reading.Value
}

// TestNotificationChannels__ProjectTheConfigurationAndOnlyWhetherACredentialIsSet
// pins NOTIFY-C-5: the channel item carries the non-sensitive configuration and
// a boolean credential marker, never the stored credential value.
// KOSD-TC-155.
func TestNotificationChannels__ProjectTheConfigurationAndOnlyWhetherACredentialIsSet(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(channelResource, "", "hooks", map[string]any{"spec": map[string]any{
		"kind": "webhook", "endpoint": "https://hooks.example.test/notify",
	}})
	readings := newNotificationReadings(cluster, pageSecrets{secret: "s3cr3t", isSet: true},
		func() time.Time { return time.Unix(0, 0) })
	value := readItem(t, readings, identity.Session{Username: "owner", Role: write.RoleOwner}, notification.ItemChannels)
	channels, ok := value.([]notification.Channel)
	if !ok {
		t.Fatalf("channels item = %T, want []notification.Channel", value)
	}
	if len(channels) != 1 {
		t.Fatalf("channels = %+v, want one", channels)
	}
	channel := channels[0]
	if channel.Name != "hooks" || channel.Kind != "webhook" ||
		channel.Endpoint != "https://hooks.example.test/notify" || !channel.CredentialSet {
		t.Fatalf("channel = %+v, want the projection with the credential marker set", channel)
	}

	// A host with no credential store reports none set, not an error.
	value = readItem(t, newNotificationReadings(cluster, nil, nil),
		identity.Session{Username: "owner", Role: write.RoleOwner}, notification.ItemChannels)
	channels = value.([]notification.Channel)
	if channels[0].CredentialSet {
		t.Fatal("a host without a credential store reported a credential set")
	}

	// An unreadable credential state is reported as a failed read.
	broken := newNotificationReadings(cluster, pageSecrets{err: errors.New("store down")},
		func() time.Time { return time.Unix(0, 0) })
	if _, failure := broken.Read(context.Background(), identity.Session{},
		extension.PageItem{ID: notification.ItemChannels}); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unreadable credential state = %+v, want the read failure", failure)
	}
}

// TestNotificationSubscriptions__ProjectSourceReasonsAndChannels pins NOTIFY-C-1:
// the subscription item carries the declared match condition and the target
// channel set, without inventing one.
// KOSD-TC-155.
func TestNotificationSubscriptions__ProjectSourceReasonsAndChannels(t *testing.T) {
	cluster := newPageCluster()
	cluster.put(subscriptionResource, "", "apps", map[string]any{"spec": map[string]any{
		"source":   map[string]any{"kind": "Application", "namespace": "apps", "name": "shop"},
		"reasons":  []any{"Failed"},
		"channels": []any{"hooks"},
	}})
	readings := newNotificationReadings(cluster, nil, func() time.Time { return time.Unix(0, 0) })
	value := readItem(t, readings, identity.Session{Username: "owner", Role: write.RoleOwner}, notification.ItemSubscriptions)
	subscriptions, ok := value.([]notification.Subscription)
	if !ok || len(subscriptions) != 1 {
		t.Fatalf("subscriptions item = %T %+v, want one projected subscription", value, value)
	}
	subscription := subscriptions[0]
	if subscription.Name != "apps" || subscription.Source.Kind != "Application" ||
		subscription.Source.Name != "shop" || len(subscription.Channels) != 1 ||
		subscription.Channels[0] != "hooks" || len(subscription.Reasons) != 1 {
		t.Fatalf("subscription = %+v, want the declared match and target", subscription)
	}
}

// TestNotificationRead__RefusesAnUnservedItemAndAnUnreadableClass pins the page
// source boundary: an item this reader does not serve is an internal error, and
// an unreadable class is a retryable read failure rather than an empty page.
// KOSD-TC-155.
func TestNotificationRead__RefusesAnUnservedItemAndAnUnreadableClass(t *testing.T) {
	readings := newNotificationReadings(newPageCluster(), nil, nil)
	_, failure := readings.Read(context.Background(), identity.Session{}, extension.PageItem{ID: "unknown"})
	if failure == nil || failure.Code != controlplane.CodeInternal {
		t.Fatalf("unserved item = %+v, want an internal source error", failure)
	}

	failing := &failingPageCluster{}
	broken := newNotificationReadings(failing, nil, nil)
	_, failure = broken.Read(context.Background(), identity.Session{}, extension.PageItem{ID: notification.ItemChannels})
	if failure == nil || failure.Code != controlplane.CodeClusterUnavailable || !failure.Retryable {
		t.Fatalf("unreadable class = %+v, want a retryable cluster failure", failure)
	}
}

// failingPageCluster refuses every class read.
type failingPageCluster struct{}

func (failingPageCluster) Resource(schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return failingPageResource{}
}

// failingPageResource is one class whose list read fails.
type failingPageResource struct{ pageResource }

func (failingPageResource) List(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	return nil, errors.New("the API server is unreachable")
}

// TestNotificationSourceResource__ResolvesKernelAndForeignReferences pins the
// delivery record's source identity: the kernel group resolves through the kind
// table, the Application class is served under its resource, and a foreign
// group or unknown kind has no resource.
// KOSD-TC-155.
func TestNotificationSourceResource__ResolvesKernelAndForeignReferences(t *testing.T) {
	application := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	resource, known := sourceResource(application)
	if !known || resource.Resource != "applications" || resource.Group != api.Group {
		t.Fatalf("application source = %+v (%v), want the applications resource", resource, known)
	}
	volume := notification.ObjectRef{APIGroup: api.Group, Kind: "Volume", Name: "data"}
	resource, known = sourceResource(volume)
	if !known || resource.Resource != "volumes" {
		t.Fatalf("volume source = %+v (%v), want the volumes resource", resource, known)
	}
	if _, known := sourceResource(notification.ObjectRef{APIGroup: "other.example.test", Kind: "Volume"}); known {
		t.Fatal("a foreign group resolved to a kernel resource")
	}
	if _, known := sourceResource(notification.ObjectRef{Kind: "Widget"}); known {
		t.Fatal("an unknown kind resolved to a resource")
	}
	if _, known := sourceResource(notification.ObjectRef{}); known {
		t.Fatal("an empty reference resolved to a resource")
	}
}

// TestWindowApplications__CarriesManifestIdentityAndPermissions pins KOSD-C-73:
// the app-center reader receives each installed window application's manifest
// id and its declared permission set, not the host's declaration shape.
// KOSD-TC-155.
func TestWindowApplications__CarriesManifestIdentityAndPermissions(t *testing.T) {
	apps := []extension.InstalledApp{
		{Manifest: extension.App{ID: "kos.files", Permissions: []string{"files.read", "files.write"}}},
		{Manifest: extension.App{ID: "kos.notes"}},
	}
	converted := WindowApplications(apps)
	if len(converted) != 2 {
		t.Fatalf("converted %d applications, want 2", len(converted))
	}
	first := converted[0]
	if first.ID != "kos.files" || len(first.Permissions) != 2 ||
		first.Permissions[0] != manifest.Permission("files.read") ||
		first.Permissions[1] != manifest.Permission("files.write") {
		t.Fatalf("manifest = %+v, want the declared id and permissions", first)
	}
	if converted[1].ID != "kos.notes" || len(converted[1].Permissions) != 0 {
		t.Fatalf("manifest without permissions = %+v", converted[1])
	}
}

// terminalSourceStub answers the terminal page's items.
type terminalSourceStub struct {
	sessions []controlplane.TerminalSessionView
	events   []controlplane.TerminalEvent
	err      error
	pods     []controlplane.PodCandidate
	podFail  *controlplane.Error
}

func (s terminalSourceStub) TerminalSessions(account string) []controlplane.TerminalSessionView {
	return s.sessions
}

func (s terminalSourceStub) TerminalAuditEvents(context.Context, string, int) ([]controlplane.TerminalEvent, error) {
	return s.events, s.err
}

func (s terminalSourceStub) ApplicationPodCandidates(context.Context, string, string) ([]controlplane.PodCandidate, *controlplane.Error) {
	return s.pods, s.podFail
}

// TestTerminalAdapters__CarryTheHostsSessionsPodsAndAuditEvents pins KOSD-C-90,
// KOSD-C-96 and KOSD-C-76 at the panel seam: the page receives the host's own
// session, pod and audit values, and an unreadable audit trail is a retryable
// failure rather than an empty event list.
// KOSD-TC-182.
func TestTerminalAdapters__CarryTheHostsSessionsPodsAndAuditEvents(t *testing.T) {
	source := terminalSourceStub{
		sessions: []controlplane.TerminalSessionView{{
			SessionID: "session-1", TargetType: "pod", TargetID: "pod-1",
			Namespace: "apps", Container: "app", State: "open",
			IdleTimeoutMinutes: 10,
		}},
		pods: []controlplane.PodCandidate{{
			Namespace: "apps", Name: "shop-1", UID: "uid-1", Containers: []string{"app"},
			ObservedAt: time.Unix(0, 0),
		}},
		events: []controlplane.TerminalEvent{{
			ID: 1, Actor: "alice", SessionID: "session-1", Event: "open",
			Result: "accepted", OccurredAt: time.Unix(0, 0),
		}},
	}

	sessions, failure := terminalSessions{source: source}.List(context.Background(),
		identity.Session{Username: "alice", Role: write.RoleMember})
	if failure != nil {
		t.Fatalf("list sessions: %+v", failure)
	}
	if len(sessions) != 1 || sessions[0].SessionID != "session-1" ||
		sessions[0].TargetID != "pod-1" || sessions[0].IdleTimeoutMinutes != 10 {
		t.Fatalf("sessions = %+v, want the host's session", sessions)
	}

	pods, podFailure := podCandidates{source: source}.Pods(context.Background(), "apps", "shop")
	if podFailure != nil {
		t.Fatalf("list pods: %+v", podFailure)
	}
	if len(pods) != 1 || pods[0].UID != "uid-1" || pods[0].Name != "shop-1" ||
		len(pods[0].Containers) != 1 || !pods[0].ObservedAt.Equal(time.Unix(0, 0)) {
		t.Fatalf("pods = %+v, want the host's Pod candidate", pods)
	}

	events, auditFailure := terminalAudits{source: source}.Events(context.Background(),
		identity.Session{Username: "alice"}, "session-1")
	if auditFailure != nil {
		t.Fatalf("read audit events: %+v", auditFailure)
	}
	if len(events) != 1 || events[0].EventID != 1 || events[0].Actor != "alice" {
		t.Fatalf("events = %+v, want the host's audit event", events)
	}

	broken := terminalAudits{source: terminalSourceStub{err: errors.New("audit store down")}}
	if _, failure := broken.Events(context.Background(), identity.Session{}, "session-1"); failure == nil ||
		failure.Code != controlplane.CodeTerminalAuditUnavailable || !failure.Retryable {
		t.Fatalf("unreadable audit trail = %+v, want the retryable audit failure", failure)
	}

	refusing := podCandidates{source: terminalSourceStub{podFail: &controlplane.Error{Code: controlplane.CodeNotFound}}}
	if _, failure := refusing.Pods(context.Background(), "apps", "missing"); failure == nil ||
		failure.Code != controlplane.CodeNotFound {
		t.Fatalf("refused pod read = %+v, want the host's failure", failure)
	}
}

// TestConsoleReadings__WithoutATerminalSourceLeavesTheItemsUnrouted pins the host
// seam: a panel with no terminal surface wires no session, pod or audit reader,
// so the page states no source instead of reading another host's sessions.
// KOSD-TC-182.
func TestConsoleReadings__WithoutATerminalSourceLeavesTheItemsUnrouted(t *testing.T) {
	readings := consoleReadings(Config{})
	if readings.Targets != nil || readings.Sessions != nil || readings.Audits != nil {
		t.Fatalf("readings = %+v, want no terminal readers", readings)
	}
}
