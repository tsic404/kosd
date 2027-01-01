package kernel

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/instance"
)

type previewClusterRequest struct {
	method        string
	path          string
	authorization string
}

type previewClusterLog struct {
	mu       sync.Mutex
	requests []previewClusterRequest
}

func (l *previewClusterLog) record(r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests = append(l.requests, previewClusterRequest{
		method: r.Method, path: r.URL.Path, authorization: r.Header.Get("Authorization"),
	})
}

func (l *previewClusterLog) snapshot() []previewClusterRequest {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]previewClusterRequest(nil), l.requests...)
}

func (l *previewClusterLog) ringReads() []previewClusterRequest {
	var reads []previewClusterRequest
	for _, request := range l.snapshot() {
		if request.method == http.MethodGet && strings.HasSuffix(request.path, "/secrets/"+instance.PreviewKeysSecretName) {
			reads = append(reads, request)
		}
	}
	return reads
}

func (l *previewClusterLog) configMapCreates() int {
	count := 0
	for _, request := range l.snapshot() {
		if request.method == http.MethodPost && strings.HasSuffix(request.path, "/configmaps") {
			count++
		}
	}
	return count
}

// previewCluster serves one distinguishable cluster API for a started process:
// its preview key ring Secret and, when it stands for the managed cluster, one
// Application and the action record ConfigMap write a rollback confirmation
// makes. A hosting-only cluster serves the ring and nothing else.
type previewCluster struct {
	server        *httptest.Server
	namespace     string
	ring          []byte
	servesManaged bool
	base          http.Handler
	requests      *previewClusterLog
	denyRing      atomic.Bool
}

func newPreviewCluster(t *testing.T, namespace string, ring []byte) *previewCluster {
	t.Helper()
	base := newLoggedCluster(t)
	cluster := &previewCluster{
		namespace: namespace,
		ring:      ring,
		base:      base.Config.Handler,
		requests:  &previewClusterLog{},
	}
	cluster.server = httptest.NewServer(http.HandlerFunc(cluster.serve))
	t.Cleanup(cluster.server.Close)
	return cluster
}

func (c *previewCluster) serve(w http.ResponseWriter, r *http.Request) {
	c.requests.record(r)
	if strings.HasSuffix(r.URL.Path, "/secrets/"+instance.PreviewKeysSecretName) {
		switch {
		case r.Method != http.MethodGet:
			writePreviewClusterStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "only GET is served")
		case c.denyRing.Load():
			writePreviewClusterStatus(w, http.StatusForbidden, metav1.StatusReasonForbidden, "the preview key ring is not readable")
		case c.ring == nil:
			writePreviewClusterStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "the preview key ring does not exist")
		default:
			writePreviewClusterJSON(w, map[string]any{
				"apiVersion": "v1",
				"kind":       "Secret",
				"metadata": map[string]any{
					"name": instance.PreviewKeysSecretName, "namespace": c.namespace,
					"uid": "preview-ring-uid", "resourceVersion": "7",
				},
				"data": map[string]string{
					instance.PreviewKeysDataKey: base64.StdEncoding.EncodeToString(c.ring),
				},
			})
		}
		return
	}
	if c.servesManaged {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/"+api.Group+"/v1beta1/namespaces/default/applications/web":
			writePreviewClusterJSON(w, previewTestApplication())
			return
		case r.Method == http.MethodGet && r.URL.Path == "/apis/"+api.Group+"/v1beta1/applicationdefinitions/web":
			writePreviewClusterStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "the application definition does not exist")
			return
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/configmaps"):
			c.createConfigMap(w, r)
			return
		}
	}
	c.base.ServeHTTP(w, r)
}

func (c *previewCluster) createConfigMap(w http.ResponseWriter, r *http.Request) {
	var object map[string]any
	if err := json.NewDecoder(r.Body).Decode(&object); err != nil {
		writePreviewClusterStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return
	}
	metadata, _ := object["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
		object["metadata"] = metadata
	}
	metadata["uid"] = "created-action-record"
	metadata["resourceVersion"] = "1"
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(object)
}

func writePreviewClusterJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

func writePreviewClusterStatus(w http.ResponseWriter, code int, reason metav1.StatusReason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(metav1.Status{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status:   metav1.StatusFailure,
		Message:  message,
		Reason:   reason,
		Code:     int32(code),
	})
}

// previewTestApplication is one Ready instance whose effective version
// replaced a previous successful one, so a rollback preflight is executable.
func previewTestApplication() map[string]any {
	render := []any{map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "web", "namespace": "apps"},
	}}
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata": map[string]any{
			"name": "web", "namespace": "default", "uid": "uid-web", "resourceVersion": "42",
		},
		"spec": map[string]any{
			"owner": "owner", "definitionRef": "web", "namespace": "apps", "volumes": []any{"data"},
		},
		"status": map[string]any{
			"phase": "Ready",
			"applied": map[string]any{
				"renderDigest": "sha256:effective", "definitionDigest": "sha256:new-package",
				"specDigest": "sha256:spec", "config": map[string]any{"mode": "new"}, "render": render,
			},
			"previousApplied": map[string]any{
				"renderDigest": "sha256:previous", "definitionDigest": "sha256:old-package",
				"specDigest": "sha256:spec", "config": map[string]any{"mode": "old"}, "render": render,
			},
		},
	}
}

func useInClusterConfig(t *testing.T, config *rest.Config, err error) {
	t.Helper()
	previous := inClusterConfig
	inClusterConfig = func() (*rest.Config, error) {
		if err != nil {
			return nil, err
		}
		copied := *config
		return &copied, nil
	}
	t.Cleanup(func() { inClusterConfig = previous })
}

func startedPreviewProcess(t *testing.T, options Options) (*Process, context.Context) {
	t.Helper()
	dir := t.TempDir()
	packages := filepath.Join(dir, "packages")
	if err := os.MkdirAll(packages, 0o755); err != nil {
		t.Fatalf("create the packages directory: %v", err)
	}
	options.DatabasePath = filepath.Join(dir, "kos.db")
	options.PackagesPath = packages
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	process, err := start(ctx, options, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("start the process: %v", err)
	}
	t.Cleanup(process.Close)
	return process, ctx
}

func postInstanceRequest(t *testing.T, process *Process, token, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	reader := bytes.NewReader(nil)
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode the request body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request := httptest.NewRequest(http.MethodPost, path, reader)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set(controlplane.InstanceActionProtocolHeader, controlplane.InstanceActionProtocolV1)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	process.Server.Handler.ServeHTTP(recorder, request)
	return recorder
}

func instanceErrorCode(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode the error envelope %q: %v", response.Body.String(), err)
	}
	return envelope.Error.Code
}

func issuePreviewReference(t *testing.T, process *Process, token string) string {
	t.Helper()
	response := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback-preflight", nil)
	if response.Code != http.StatusOK {
		t.Fatalf("rollback preflight answered %d: %s", response.Code, response.Body.String())
	}
	var envelope instance.PreflightResponse
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode the preflight envelope: %v", err)
	}
	if envelope.Confirmation == nil {
		t.Fatalf("preflight returned no confirmation: %s", response.Body.String())
	}
	reference, _ := envelope.Confirmation.Body["previewRef"].(string)
	if reference == "" {
		t.Fatalf("preflight confirmation carries no preview reference: %s", response.Body.String())
	}
	return reference
}

func TestPreviewKeyring__reads_from_the_hosting_cluster_in_external_form(t *testing.T) {
	namespace := "ops-system"
	hosting := newPreviewCluster(t, namespace, previewKeyringDocument(t, "k1", []byte("0123456789abcdef0123456789abcdef")))
	managed := newPreviewCluster(t, namespace, previewKeyringDocument(t, "k1", []byte("abcdef0123456789abcdef0123456789")))
	managed.servesManaged = true
	useInClusterConfig(t, &rest.Config{Host: hosting.server.URL, BearerToken: "hosting-identity"}, nil)

	dir := t.TempDir()
	process, ctx := startedPreviewProcess(t, Options{
		Namespace:  namespace,
		Kubeconfig: writeKubeconfig(t, dir, managed.server.URL),
	})
	token := ownerToken(t, ctx, process)

	reference := issuePreviewReference(t, process, token)

	reads := hosting.requests.ringReads()
	if len(reads) != 1 || reads[0].authorization != "Bearer hosting-identity" {
		t.Fatalf("hosting ring reads = %+v, want one read with the hosting ServiceAccount credential", reads)
	}
	if hosted := managed.requests.ringReads(); len(hosted) != 0 {
		t.Fatalf("managed cluster received ring reads: %+v", hosted)
	}

	// Denying the hosting read while the managed cluster still serves a
	// same-named ring proves the ring is read through the hosting identity
	// alone: neither the preflight nor the confirmation falls back to the
	// managed cluster.
	hosting.denyRing.Store(true)
	deniedPreflight := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback-preflight", nil)
	if deniedPreflight.Code != http.StatusServiceUnavailable ||
		instanceErrorCode(t, deniedPreflight) != controlplane.CodeInstancePreflightUnavailable {
		t.Fatalf("preflight with the hosting ring denied = %d %q, want 503 %s",
			deniedPreflight.Code, instanceErrorCode(t, deniedPreflight), controlplane.CodeInstancePreflightUnavailable)
	}
	deniedConfirm := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback",
		map[string]any{"previewRef": reference})
	if deniedConfirm.Code != http.StatusServiceUnavailable ||
		instanceErrorCode(t, deniedConfirm) != controlplane.CodeInstanceConfirmationUnavailable {
		t.Fatalf("confirmation with the hosting ring denied = %d %q, want 503 %s",
			deniedConfirm.Code, instanceErrorCode(t, deniedConfirm), controlplane.CodeInstanceConfirmationUnavailable)
	}
	if managed.requests.configMapCreates() != 0 {
		t.Fatal("a denied hosting ring read still wrote the managed action record")
	}
	if hosted := managed.requests.ringReads(); len(hosted) != 0 {
		t.Fatalf("managed cluster received ring reads while hosting was denied: %+v", hosted)
	}

	// Restoring the hosting read path restores confirmation of the unexpired
	// reference without rebuilding the ring or the reference.
	hosting.denyRing.Store(false)
	confirmed := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback",
		map[string]any{"previewRef": reference})
	if confirmed.Code != http.StatusAccepted {
		t.Fatalf("confirmation after restoring the hosting ring = %d: %s", confirmed.Code, confirmed.Body.String())
	}
	var accepted instance.ConfirmationResponse
	if err := json.Unmarshal(confirmed.Body.Bytes(), &accepted); err != nil {
		t.Fatalf("decode the confirmation response: %v", err)
	}
	if !accepted.Accepted || accepted.Application.UID != "uid-web" {
		t.Fatalf("confirmation = %+v, want the managed Application uid-web accepted", accepted)
	}
	if managed.requests.configMapCreates() != 1 {
		t.Fatalf("managed action record creates = %d, want one", managed.requests.configMapCreates())
	}
	if hosted := managed.requests.ringReads(); len(hosted) != 0 {
		t.Fatalf("managed cluster received ring reads: %+v", hosted)
	}
}

func TestPreviewKeyring__stays_on_the_cluster_when_no_kubeconfig_is_configured(t *testing.T) {
	cluster := newPreviewCluster(t, api.SystemNamespace, previewKeyringDocument(t, "k1", []byte("0123456789abcdef0123456789abcdef")))
	cluster.servesManaged = true
	useInClusterConfig(t, &rest.Config{Host: cluster.server.URL, BearerToken: "in-cluster-service-account-token"}, nil)

	process, ctx := startedPreviewProcess(t, Options{})
	token := ownerToken(t, ctx, process)

	reference := issuePreviewReference(t, process, token)
	confirmed := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback",
		map[string]any{"previewRef": reference})
	if confirmed.Code != http.StatusAccepted {
		t.Fatalf("single-cluster confirmation = %d: %s", confirmed.Code, confirmed.Body.String())
	}
	reads := cluster.requests.ringReads()
	if len(reads) < 2 {
		t.Fatalf("single-cluster ring reads = %+v, want the in-cluster reads of preflight and confirmation", reads)
	}
	for _, read := range reads {
		if read.path != "/api/v1/namespaces/"+api.SystemNamespace+"/secrets/"+instance.PreviewKeysSecretName {
			t.Fatalf("single-cluster ring read path = %q, want the system namespace ring", read.path)
		}
	}
}

func TestPreviewKeyring__is_unavailable_without_an_in_cluster_identity(t *testing.T) {
	managed := newPreviewCluster(t, api.SystemNamespace, previewKeyringDocument(t, "k1", []byte("0123456789abcdef0123456789abcdef")))
	managed.servesManaged = true
	useInClusterConfig(t, nil, rest.ErrNotInCluster)

	dir := t.TempDir()
	process, ctx := startedPreviewProcess(t, Options{
		Kubeconfig: writeKubeconfig(t, dir, managed.server.URL),
	})
	token := ownerToken(t, ctx, process)

	preflight := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback-preflight", nil)
	if preflight.Code != http.StatusServiceUnavailable ||
		instanceErrorCode(t, preflight) != controlplane.CodeInstancePreflightUnavailable {
		t.Fatalf("preflight without an in-cluster identity = %d %q, want 503 %s",
			preflight.Code, instanceErrorCode(t, preflight), controlplane.CodeInstancePreflightUnavailable)
	}
	if reads := managed.requests.ringReads(); len(reads) != 0 {
		t.Fatalf("managed cluster received ring reads without an in-cluster identity: %+v", reads)
	}
}
