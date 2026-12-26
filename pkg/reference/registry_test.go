package reference

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/pkg/write"
)

// configMapGVR is the collection the pending registry lives in.
var configMapGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

// registryWorld returns a fake cluster the pending registry persists in.
func registryWorld(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		configMapGVR: "ConfigMapList",
	}, objects...)
}

// pending records one admitted reference write of one request and target.
func pending(id, target, referrer string, createdAt time.Time) Pending {
	return Pending{
		ID:          id,
		Target:      target,
		TargetRef:   ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "apps", Name: "shop"},
		Referrer:    ObjectRef{Group: "widgets.example.test", Kind: "Widget", Namespace: "apps", Name: referrer},
		Operation:   "CREATE",
		CreatedAt:   createdAt,
		BaseVersion: "",
	}
}

// TestConfigMapRegistry__persists_one_record_per_request_and_target covers
// KOSD-TC-193: the pending write is cluster state, one record per referenced
// object, so a restarted process resumes from it and settling one target leaves
// the other's record.
func TestConfigMapRegistry__persists_one_record_per_request_and_target(t *testing.T) {
	ctx := context.Background()
	client := registryWorld()
	now := time.Now()
	registry := newRegistry(client)
	if err := registry.Put(ctx, []Pending{
		pending("request-1", "kos.tsic.top/Application/apps/shop", "first", now),
		pending("request-1", "kos.tsic.top/Application/apps/billing", "first", now.Add(time.Second)),
	}); err != nil {
		t.Fatalf("put the pending writes: %v", err)
	}

	// A second registry over the same cluster is the restarted process.
	restarted := &ConfigMapRegistry{Dynamic: client}
	entries, err := restarted.List(ctx)
	if err != nil {
		t.Fatalf("list after a restart: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("pending entries after a restart = %v, want two", entries)
	}
	if entries[0].Target != "kos.tsic.top/Application/apps/shop" {
		t.Fatalf("entries are not in creation order: %v", entries)
	}

	// Settling one target of the request keeps the other record.
	if err := restarted.Delete(ctx, "request-1", "kos.tsic.top/Application/apps/shop"); err != nil {
		t.Fatalf("settle one target: %v", err)
	}
	remaining, err := restarted.List(ctx)
	if err != nil {
		t.Fatalf("list the remaining entries: %v", err)
	}
	if len(remaining) != 1 || remaining[0].Target != "kos.tsic.top/Application/apps/billing" {
		t.Fatalf("remaining entries = %v, want only billing", remaining)
	}
}

// TestConfigMapRegistry__reads_a_missing_object_as_an_empty_set covers
// KOSD-TC-193's cold start: a process that has never admitted a related write reads no pending
// record and is not an error.
func TestConfigMapRegistry__reads_a_missing_object_as_an_empty_set(t *testing.T) {
	ctx := context.Background()
	registry := newRegistry(registryWorld())
	entries, err := registry.List(ctx)
	if err != nil {
		t.Fatalf("list an absent registry: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("absent registry = %v, want none", entries)
	}
}

// TestConfigMapRegistry__reports_a_corrupt_record_instead_of_releasing_it covers
// KOSD-TC-193 and the failure direction of C-101: an unreadable registry is an error, never an
// empty pending set an uninstall could read as "nothing blocks".
func TestConfigMapRegistry__reports_a_corrupt_record(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": RegistryName, "namespace": RegistryNamespace},
		"data":       map[string]any{RegistryKey: "{not-json"},
	}}
	registry := newRegistry(registryWorld(object))
	if _, err := registry.List(context.Background()); err == nil || !strings.Contains(err.Error(), "decode the reference pending registry") {
		t.Fatalf("a corrupt pending registry = %v, want the decode failure", err)
	}
}

// TestConfigMapRegistry__writes_the_project_defaults covers KOSD-TC-193's default
// location: a process with no configured namespace/name writes and reads the
// documented collection.
func TestConfigMapRegistry__writes_the_project_defaults(t *testing.T) {
	ctx := context.Background()
	client := registryWorld()
	registry := newRegistry(client)
	if err := registry.Put(ctx, []Pending{pending("request-2", "kos.tsic.top/Application/apps/shop", "first", time.Now())}); err != nil {
		t.Fatalf("put a pending write: %v", err)
	}
	object, err := client.Resource(configMapGVR).Namespace(RegistryNamespace).Get(ctx, RegistryName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the registry object: %v", err)
	}
	encoded, _, _ := unstructured.NestedString(object.Object, "data", RegistryKey)
	decoded := map[string]Pending{}
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatalf("decode the stored registry: %v", err)
	}
	if _, found := decoded["request-2|kos.tsic.top/Application/apps/shop"]; !found {
		t.Fatalf("stored registry = %v, want the request's record", decoded)
	}
}

// auditEventLine renders one running-kernel audit record.
func auditEventLine(t *testing.T, requestID string, code int) string {
	t.Helper()
	line, err := json.Marshal(map[string]any{
		"stage":       "ResponseComplete",
		"annotations": map[string]string{"entry.example.test/" + WebhookAnnotation: requestID},
		"responseStatus": map[string]any{
			"code": code,
		},
	})
	if err != nil {
		t.Fatalf("encode the audit event: %v", err)
	}
	return string(line)
}

// auditLog writes one audit log file with the given events.
func auditLog(t *testing.T, lines ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.log")
	body := ""
	for _, line := range lines {
		body += line + "\n"
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write the audit log: %v", err)
	}
	return path
}

// TestAuditTerminal__reads_the_requests_terminal_record covers KOSD-TC-193 /
// KOSD-AC-87: only the request's own ResponseComplete record settles a pending
// write, a 2xx committed it and a 4xx refused it.
func TestAuditTerminal__reads_the_requests_terminal_record(t *testing.T) {
	cases := []struct {
		name      string
		events    []string
		want      Outcome
		wantKnown bool
	}{
		{
			name: "committed",
			events: []string{
				auditEventLine(t, "other-request", http.StatusCreated),
				auditEventLine(t, "request-1", http.StatusCreated),
				auditEventLine(t, "request-1", http.StatusInternalServerError),
			},
			want:      Outcome{Committed: true},
			wantKnown: true,
		},
		{
			name:      "rejected",
			events:    []string{auditEventLine(t, "request-1", http.StatusUnprocessableEntity)},
			want:      Outcome{Rejected: true},
			wantKnown: true,
		},
		{
			// A timeout filter may answer 5xx before the write settled, so it
			// proves nothing and must keep the block (C-101).
			name:   "a server failure is unknown",
			events: []string{auditEventLine(t, "request-1", http.StatusServiceUnavailable)},
		},
		{
			name:   "no record of the request",
			events: []string{auditEventLine(t, "other-request", http.StatusCreated)},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			terminal := AuditTerminal{Path: auditLog(t, test.events...)}
			outcome, known, err := terminal.Outcome(context.Background(), "request-1")
			if err != nil {
				t.Fatalf("read the terminal: %v", err)
			}
			if known != test.wantKnown || outcome != test.want {
				t.Fatalf("terminal = %+v known=%v, want %+v known=%v", outcome, known, test.want, test.wantKnown)
			}
		})
	}
}

// TestAuditTerminal__answers_unknown_when_it_cannot_read covers KOSD-TC-193's
// unknown result and the cases where
// no record can be read: an unconfigured path, a path that vanished and an
// unreadable file all keep the pending write blocking (C-101).
func TestAuditTerminal__answers_unknown(t *testing.T) {
	if _, known, err := (AuditTerminal{}).Outcome(context.Background(), "request-1"); err != nil || known {
		t.Fatalf("unconfigured terminal = known %v, err %v; want unknown", known, err)
	}
	missing := filepath.Join(t.TempDir(), "rotated-away.log")
	if _, known, err := (AuditTerminal{Path: missing}).Outcome(context.Background(), "request-1"); err != nil || known {
		t.Fatalf("rotated-away terminal = known %v, err %v; want unknown", known, err)
	}
	if _, _, err := (AuditTerminal{Path: t.TempDir()}).Outcome(context.Background(), "request-1"); err == nil {
		t.Fatal("a directory as the audit log was accepted")
	}
	// An event that names no request identifier never matches.
	malformed := auditLog(t, `{"stage":"ResponseComplete","responseStatus":{"code":201}}`, "not-json")
	if _, known, err := (AuditTerminal{Path: malformed}).Outcome(context.Background(), "request-1"); err != nil || known {
		t.Fatalf("malformed log = known %v, err %v; want unknown", known, err)
	}
}

// TestAuditTerminal__matches_the_annotation_by_its_name_part covers KOSD-TC-193
// and the
// admission layer's annotation prefix: the record carries
// "<webhook entry>/kos-reference-request", not the bare key.
func TestAuditTerminal__matches_the_annotation_by_its_name_part(t *testing.T) {
	for _, key := range []string{WebhookAnnotation, "kos-reference-pending.example.test/" + WebhookAnnotation} {
		line, err := json.Marshal(map[string]any{
			"stage":          "ResponseComplete",
			"annotations":    map[string]string{key: "request-1"},
			"responseStatus": map[string]any{"code": http.StatusOK},
		})
		if err != nil {
			t.Fatalf("encode the audit event: %v", err)
		}
		outcome, known, err := (AuditTerminal{Path: auditLog(t, string(line))}).Outcome(context.Background(), "request-1")
		if err != nil {
			t.Fatalf("%s: read the terminal: %v", key, err)
		}
		if !known || !outcome.Committed {
			t.Fatalf("%s: terminal = %+v known=%v, want committed", key, outcome, known)
		}
	}
	// A value that names another request under the same key does not match.
	line, _ := json.Marshal(map[string]any{
		"stage":          "ResponseComplete",
		"annotations":    map[string]string{WebhookAnnotation: "other-request"},
		"responseStatus": map[string]any{"code": http.StatusOK},
	})
	if _, known, _ := (AuditTerminal{Path: auditLog(t, string(line))}).Outcome(context.Background(), "request-1"); known {
		t.Fatal("another request's terminal settled this request")
	}
}

// TestService__reports_endpoint_and_registry_readiness covers KOSD-TC-192 /
// KOSD-TC-193 / KOSD-TC-197: the control plane asks these two questions before it submits, and
// an unreadable registry must answer with an error rather than look ready.
func TestService__reports_endpoint_and_registry_readiness(t *testing.T) {
	available := NewService(&Service{})
	if !available.Available() {
		t.Fatal("a gate with no readiness override reported its endpoint unavailable")
	}
	unavailable := NewService(&Service{Ready: func() bool { return false }})
	if unavailable.Available() {
		t.Fatal("a stopped endpoint reported itself available")
	}
	ctx := context.Background()
	if err := available.CanRecord(ctx); err == nil {
		t.Fatal("a gate without a pending registry reported it can record")
	}
	if err := NewService(&Service{Registry: failingRegistry{}}).CanRecord(ctx); err == nil {
		t.Fatal("an unreadable pending registry reported it can record")
	}
	if err := NewService(&Service{Registry: &MemoryRegistry{}}).CanRecord(ctx); err != nil {
		t.Fatalf("a readable pending registry = %v, want nil", err)
	}
	if _, err := available.PendingBlockers(ctx, write.Ref{Group: "kos.tsic.top", Kind: "Application", Namespace: "apps", Name: "shop"}); err == nil {
		t.Fatal("settling without a pending registry was accepted")
	}
}

// TestAdmissionHandler__serves_only_its_published_path covers KOSD-TC-198 /
// KOSD-C-99: a listener reachable without the path this process published
// answers 404 instead of judging a request the running kernel did not send.
func TestAdmissionHandler__serves_only_its_published_path(t *testing.T) {
	unconfigured := NewService(&Service{}).AdmissionHandler()
	recorder := httptest.NewRecorder()
	unconfigured.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, WebhookPath+"/token", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("an unconfigured endpoint answered %d, want 404", recorder.Code)
	}

	published := NewService(&Service{Endpoint: WebhookEndpoint{URL: "https://kos.internal" + WebhookPath + "/secret"}}).AdmissionHandler()
	recorder = httptest.NewRecorder()
	published.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, WebhookPath+"/other", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("an unpublished path answered %d, want 404", recorder.Code)
	}
}

// TestAdmissionHandler__serves_the_published_service_path covers KOSD-TC-198 /
// KOSD-C-99/C-100: the standard deployment publishes an in-cluster Service
// whose path lives in Endpoint.Service.Path while Endpoint.URL is empty. A
// matching call must reach the judgement (a malformed body is the handler's
// 400, not a 404), and a call on another path must still be refused.
func TestAdmissionHandler__serves_the_published_service_path(t *testing.T) {
	published := NewService(&Service{Endpoint: WebhookEndpoint{Service: &WebhookService{
		Namespace: "kos-system", Name: "kos-control-plane", Port: 9443,
		Path: WebhookPath + "/secret",
	}}}).AdmissionHandler()

	recorder := httptest.NewRecorder()
	published.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, WebhookPath+"/secret", nil))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("the published Service path answered %d, want the handler's 400", recorder.Code)
	}

	recorder = httptest.NewRecorder()
	published.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, WebhookPath+"/other", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("an unpublished Service path answered %d, want 404", recorder.Code)
	}

	withoutPath := NewService(&Service{Endpoint: WebhookEndpoint{Service: &WebhookService{
		Namespace: "kos-system", Name: "kos-control-plane", Port: 9443,
	}}}).AdmissionHandler()
	recorder = httptest.NewRecorder()
	withoutPath.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, WebhookPath+"/", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("a Service endpoint without a published path answered %d, want 404", recorder.Code)
	}
}

// TestJudgementReason__explains_each_refusal_kind covers KOSD-TC-197's error
// surface: each judgement the gate can reach names its own cause, and an
// unknown cause is reported verbatim.
func TestJudgementReason__explains_each_refusal_kind(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{ErrNoBasis, "引用没有给出被引用对象的标识与读取版本"},
		{ErrReplaced, "被引用对象已不存在，或同名对象已是另一个对象"},
		{ErrStale, "被引用对象的版本已前进，引用的依据已过期"},
		{ErrRemoving, "被引用对象已开始删除，不能再写入指向它的引用"},
		{errors.New("读不到对象"), "读不到对象"},
	}
	for _, test := range cases {
		if got := judgementReason(test.err); got != test.want {
			t.Fatalf("judgementReason(%v) = %q, want %q", test.err, got, test.want)
		}
	}
}

// newRegistry builds a registry over one fake cluster with the project
// defaults.
func newRegistry(client *dynamicfake.FakeDynamicClient) *ConfigMapRegistry {
	return &ConfigMapRegistry{Dynamic: client}
}
