package install

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
)

// auditLine encodes one audit event the way the API server writes it.
func auditLine(t *testing.T, record map[string]any) string {
	t.Helper()
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode audit record: %v", err)
	}
	return string(encoded)
}

// auditEventRecord builds one ResponseComplete audit record.
func auditEventRecord(stage, verb, user, group, version, resource, namespace, name, subresource string, at time.Time) map[string]any {
	objectRef := map[string]any{
		"resource": resource, "namespace": namespace, "name": name,
		"apiGroup": group, "apiVersion": version, "subresource": subresource,
	}
	return map[string]any{
		"stage": stage, "verb": verb,
		"user":           map[string]any{"username": user},
		"objectRef":      objectRef,
		"stageTimestamp": at.Format(time.RFC3339Nano),
	}
}

// auditKindResolver resolves the resources the audit file names.
func auditKindResolver(apiVersion, resource string) (schema.GroupKind, bool) {
	group, _, _ := strings.Cut(apiVersion, "/")
	switch {
	case group == "" && resource == "configmaps":
		return schema.GroupKind{Kind: "ConfigMap"}, true
	case group == "apps" && resource == "deployments":
		return schema.GroupKind{Group: "apps", Kind: "Deployment"}, true
	default:
		return schema.GroupKind{}, false
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestAuditLogEvents__readsOnlyJudgedWritesInsideTheWindow(t *testing.T) {
	from := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	lines := []string{
		"",
		auditLine(t, auditEventRecord("ResponseComplete", "create", "alice", "", "v1", "configmaps", "apps", "settings", "", from.Add(time.Minute))),
		auditLine(t, auditEventRecord("RequestReceived", "create", "alice", "", "v1", "configmaps", "apps", "ignored", "", from.Add(3*time.Minute))),
		auditLine(t, auditEventRecord("ResponseComplete", "get", "alice", "", "v1", "configmaps", "apps", "ignored", "", from.Add(4*time.Minute))),
		auditLine(t, auditEventRecord("ResponseComplete", "create", "alice", "", "v1", "configmaps", "apps", "ignored", "exec", from.Add(5*time.Minute))),
		auditLine(t, auditEventRecord("ResponseComplete", "create", "alice", "", "v1", "configmaps", "apps", "before", "", from.Add(-time.Minute))),
		auditLine(t, auditEventRecord("ResponseComplete", "create", "alice", "", "v1", "configmaps", "apps", "after", "", to.Add(time.Minute))),
	}
	// The impersonated request acts as the impersonated identity.
	record := auditEventRecord("ResponseComplete", "update", "admin", "apps", "v1", "deployments", "apps", "web", "", time.Time{})
	record["impersonatedUser"] = map[string]any{"username": "bob"}
	record["requestReceivedTimestamp"] = from.Add(2 * time.Minute).Format(time.RFC3339Nano)
	lines = append(lines, auditLine(t, record))
	lines = append(lines, `{"stage":"ResponseComplete","verb":"create","objectRef":null}`)

	path := filepath.Join(t.TempDir(), "audit.log")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		t.Fatalf("write the audit log: %v", err)
	}
	log := &AuditLog{Path: path, Kinds: auditKindResolver}
	events, err := log.Events(context.Background(), from, to)
	if err != nil {
		t.Fatalf("AuditLog.Events(): %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %+v, want the two judged writes", events)
	}
	if events[0].User != "alice" || events[0].Verb != "create" || events[0].Object.Kind != "ConfigMap" ||
		events[0].Object.Namespace != "apps" || events[0].Object.Name != "settings" {
		t.Fatalf("first event = %+v, want alice's ConfigMap create", events[0])
	}
	if events[1].User != "bob" || events[1].Object.Group != "apps" || events[1].Object.Kind != "Deployment" ||
		events[1].Object.Name != "web" || !events[1].At.Equal(from.Add(2*time.Minute)) {
		t.Fatalf("second event = %+v, want the impersonated Deployment update", events[1])
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestAuditLogEvents__reportsAnUnreadableLogAsUnavailable(t *testing.T) {
	from := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	var missing *AuditLog
	if _, err := missing.Events(context.Background(), from, from.Add(time.Hour)); !errors.Is(err, ErrAuditUnavailable) {
		t.Fatalf("nil log error = %v, want the unavailable measurement", err)
	}
	if _, err := (&AuditLog{}).Events(context.Background(), from, from.Add(time.Hour)); !errors.Is(err, ErrAuditUnavailable) {
		t.Fatalf("empty path error = %v, want the unavailable measurement", err)
	}
	missingFile := &AuditLog{Path: filepath.Join(t.TempDir(), "absent.log"), Kinds: auditKindResolver}
	_, err := missingFile.Events(context.Background(), from, from.Add(time.Hour))
	if !errors.Is(err, ErrAuditUnavailable) || !IsUnavailable(err) {
		t.Fatalf("missing log error = %v, want an unavailable measurement", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestAuditLogEvents__refusesMalformedAndUnresolvableRecords(t *testing.T) {
	from := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name        string
		content     string
		want        string
		unavailable bool
	}{
		{
			name:    "malformed JSON",
			content: "{not json",
			want:    "decode audit event",
		},
		{
			name:        "unknown resource",
			content:     auditLine(t, auditEventRecord("ResponseComplete", "create", "alice", "", "v1", "secrets", "apps", "s", "", from.Add(time.Minute))),
			want:        "unknown resource",
			unavailable: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "audit.log")
			if err := os.WriteFile(path, []byte(testCase.content+"\n"), 0o600); err != nil {
				t.Fatalf("write the audit log: %v", err)
			}
			log := &AuditLog{Path: path, Kinds: auditKindResolver}
			_, err := log.Events(context.Background(), from, from.Add(time.Hour))
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("AuditLog.Events() error = %v, want one naming %q", err, testCase.want)
			}
			if IsUnavailable(err) != testCase.unavailable {
				t.Fatalf("IsUnavailable(%v) = %v, want %v", err, IsUnavailable(err), testCase.unavailable)
			}
		})
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestDiscoveryKinds__resolvesResourcesAndRediscoversANewClass(t *testing.T) {
	client := kubefake.NewSimpleClientset()
	discovery := client.Discovery().(*fakediscovery.FakeDiscovery)
	discovery.Resources = []*metav1.APIResourceList{{
		GroupVersion: "apps/v1",
		APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment"}},
	}}
	kinds, err := DiscoveryKinds(discovery)
	if err != nil {
		t.Fatalf("DiscoveryKinds(): %v", err)
	}
	if kind, ok := kinds("apps/v1", "deployments"); !ok || kind != (schema.GroupKind{Group: "apps", Kind: "Deployment"}) {
		t.Fatalf("resolved = %v (ok %v), want apps/Deployment", kind, ok)
	}
	if _, ok := kinds("apps/v1", "widgets"); ok {
		t.Fatal("an undiscovered resource resolved")
	}
	discovery.Resources = append(discovery.Resources, &metav1.APIResourceList{
		GroupVersion: "widgets.example.test/v1",
		APIResources: []metav1.APIResource{{Name: "widgets", Kind: "Widget"}},
	})
	if kind, ok := kinds("widgets.example.test/v1", "widgets"); !ok || kind.Kind != "Widget" {
		t.Fatalf("red resolved = %v (ok %v), want the newly discovered Widget", kind, ok)
	}
	if _, err := DiscoveryKinds(nil); err == nil {
		t.Fatal("DiscoveryKinds() accepted a nil client")
	}
	bad := kubefake.NewSimpleClientset()
	badDiscovery := bad.Discovery().(*fakediscovery.FakeDiscovery)
	badDiscovery.Resources = []*metav1.APIResourceList{{GroupVersion: "bad//"}}
	if _, err := DiscoveryKinds(badDiscovery); err == nil {
		t.Fatal("DiscoveryKinds() accepted a malformed group version")
	}
	failing := kubefake.NewSimpleClientset()
	failingDiscovery := failing.Discovery().(*fakediscovery.FakeDiscovery)
	failingDiscovery.PrependReactor("get", "group", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("discovery refused")
	})
	if _, err := DiscoveryKinds(failingDiscovery); err == nil || !strings.Contains(err.Error(), "discover audit resources") {
		t.Fatalf("DiscoveryKinds() error = %v, want the discovery failure", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWriteVerbAndObjectWrite__acceptOnlyPersistedObjectWrites(t *testing.T) {
	for _, verb := range []string{"create", "update", "patch", "delete", "deletecollection"} {
		if !writeVerb(verb) {
			t.Fatalf("writeVerb(%q) = false, want a judged write", verb)
		}
	}
	for _, verb := range []string{"get", "list", "watch", ""} {
		if writeVerb(verb) {
			t.Fatalf("writeVerb(%q) = true, want a read", verb)
		}
	}
	for _, subresource := range []string{"", "status", "scale"} {
		if !objectWrite(subresource) {
			t.Fatalf("objectWrite(%q) = false, want a persisted object write", subresource)
		}
	}
	for _, subresource := range []string{"exec", "proxy", "portforward"} {
		if objectWrite(subresource) {
			t.Fatalf("objectWrite(%q) = true, want a request that touches no object state", subresource)
		}
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestRequester__prefersTheImpersonatedIdentity(t *testing.T) {
	record := auditRecord{User: auditUser{Username: "admin"}}
	if got := requester(record); got != "admin" {
		t.Fatalf("requester() = %q, want admin", got)
	}
	record.ImpersonatedUser = &auditUser{Username: "bob"}
	if got := requester(record); got != "bob" {
		t.Fatalf("requester() = %q, want the impersonated bob", got)
	}
	record.ImpersonatedUser = &auditUser{}
	if got := requester(record); got != "admin" {
		t.Fatalf("requester() = %q, want the authenticated admin", got)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestInstallerAuditEvents__treatsNoAuditSourceAsUnavailable(t *testing.T) {
	installer := &Installer{}
	if _, err := installer.auditEvents(context.Background(), time.Now(), time.Now()); !errors.Is(err, ErrAuditUnavailable) {
		t.Fatalf("auditEvents() error = %v, want the unavailable measurement", err)
	}
	audit := &unitAudit{}
	from := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	installer.config.Audit = audit
	if _, err := installer.auditEvents(context.Background(), from, from); err != nil {
		t.Fatalf("auditEvents(): %v", err)
	}
	if !audit.to.Equal(from.Add(time.Second)) || !audit.from.Equal(from) {
		t.Fatalf("audit range = %s..%s, want %s..%s", audit.from, audit.to, from, from.Add(time.Second))
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestDecodeAuditRecord__readsTheReducedEventShape(t *testing.T) {
	record, err := decodeAuditRecord([]byte(auditLine(t, auditEventRecord("ResponseComplete", "patch", "alice", "apps", "v1", "deployments", "apps", "web", "scale", time.Time{}))))
	if err != nil {
		t.Fatalf("decodeAuditRecord(): %v", err)
	}
	if record.Verb != "patch" || record.User.Username != "alice" || record.ObjectRef.Resource != "deployments" ||
		record.ObjectRef.Subresource != "scale" {
		t.Fatalf("record = %+v, want the reduced audit fields", record)
	}
	if _, err := decodeAuditRecord([]byte("{")); err == nil {
		t.Fatal("decodeAuditRecord() accepted malformed JSON")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestAuditLogEvents__refusesAnEventWithoutAResolver(t *testing.T) {
	from := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "audit.log")
	line := auditLine(t, auditEventRecord("ResponseComplete", "create", "alice", "", "v1", "configmaps", "apps", "settings", "", from.Add(time.Minute)))
	if err := os.WriteFile(path, []byte(line+"\n"), 0o600); err != nil {
		t.Fatalf("write the audit log: %v", err)
	}
	log := &AuditLog{Path: path}
	if _, err := log.Events(context.Background(), from, from.Add(time.Hour)); err == nil || !strings.Contains(err.Error(), "unknown resource") {
		t.Fatalf("AuditLog.Events() error = %v, want the missing resolver to make the write unreadable", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestDiscoveryKinds__ignoresResourcesWithoutANameOrKind(t *testing.T) {
	client := kubefake.NewSimpleClientset()
	discovery := client.Discovery().(*fakediscovery.FakeDiscovery)
	discovery.Resources = []*metav1.APIResourceList{{
		GroupVersion: "apps/v1",
		APIResources: []metav1.APIResource{
			{Name: "", Kind: "Deployment"},
			{Name: "broken", Kind: ""},
		},
	}}
	kinds, err := DiscoveryKinds(discovery)
	if err != nil {
		t.Fatalf("DiscoveryKinds(): %v", err)
	}
	if _, ok := kinds("apps/v1", "broken"); ok {
		t.Fatal("a resource without a kind resolved")
	}
	if _, ok := kinds("apps/v1", ""); ok {
		t.Fatal("a resource without a name resolved")
	}
}

// quietAudit returns one audit event on its first read and records the window
// each read asked for, so a test can see the quiet window reset.
type quietAudit struct {
	events []AuditEvent
	first  bool
	sent   time.Time
	froms  []time.Time
}

// Events implements AuditSource.
func (a *quietAudit) Events(_ context.Context, from, to time.Time) ([]AuditEvent, error) {
	a.froms = append(a.froms, from)
	if a.first {
		return nil, nil
	}
	a.first = true
	event := a.events[0]
	event.At = time.Now()
	a.sent = event.At
	return []AuditEvent{event}, nil
}

// TestAuditLog__collectsTheComponentStatusPatch pins the C-15 evidence for the
// C-17 diagnostic: a real audit record naming the control-plane requester and
// the status subresource is collected, judged inside the whitelist, and counted
// as a KOS write by the quiet window (KOSD-AC-105).
func TestAuditLog__collectsTheComponentStatusPatch(t *testing.T) {
	controller := "system:serviceaccount:kos-system:kos-control-plane"
	at := time.Now().UTC()
	path := filepath.Join(t.TempDir(), "audit.log")
	line := auditLine(t, auditEventRecord("ResponseComplete", "patch", controller, api.Group, "v1beta1", "systemcomponents", "", "stray", "status", at))
	if err := os.WriteFile(path, []byte(line), 0o600); err != nil {
		t.Fatalf("write the audit log: %v", err)
	}
	kinds := func(_ string, resource string) (schema.GroupKind, bool) {
		if resource != "systemcomponents" {
			return schema.GroupKind{}, false
		}
		return schema.GroupKind{Group: api.Group, Kind: "SystemComponent"}, true
	}
	log := &AuditLog{Path: path, Kinds: kinds}
	events, err := log.Events(context.Background(), at.Add(-time.Minute), at.Add(time.Minute))
	if err != nil {
		t.Fatalf("read the audit log: %v", err)
	}
	if len(events) != 1 || events[0].Verb != "patch" || events[0].User != controller {
		t.Fatalf("events = %+v, want the control plane's status patch", events)
	}
	if events[0].Object.Group != api.Group || events[0].Object.Kind != "SystemComponent" || events[0].Object.Name != "stray" {
		t.Fatalf("object = %+v, want the system component the patch touched", events[0].Object)
	}
	verdict := Judgement{
		Before:    snapshotOf(map[ObjectKey]ObjectState{}),
		After:     snapshotOf(map[ObjectKey]ObjectState{}),
		Events:    events,
		Subjects:  []string{controller},
		Namespace: "kos-system",
	}.Verdict()
	if !verdict.Measured || !verdict.Passed {
		t.Fatalf("verdict = %+v, want a measured window with the status patch whitelisted", verdict)
	}

	source := &quietAudit{events: events}
	if err := WaitQuiet(context.Background(), source, []string{controller}, 30*time.Millisecond); err != nil {
		t.Fatalf("quiet window: %v", err)
	}
	if source.sent.IsZero() || len(source.froms) < 2 {
		t.Fatalf("quiet reads = %v (sent %v), want a read after the status patch", source.froms, source.sent)
	}
	counted := false
	for _, from := range source.froms {
		if !from.Before(source.sent) {
			counted = true
		}
	}
	if !counted {
		t.Fatalf("the quiet window never resumed after the status patch: froms %v, sent %v", source.froms, source.sent)
	}
}
