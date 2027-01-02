package kernel

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/pkg/install"
)

type managedWriteRequest struct {
	method        string
	path          string
	authorization string
}

type managedWriteCluster struct {
	server     *httptest.Server
	caPEM      []byte
	mu         sync.Mutex
	requests   []managedWriteRequest
	putCount   int
	watchAuth  chan string
	rotateFunc func()
	committed  map[string]any
}

func newManagedWriteCluster(t *testing.T) *managedWriteCluster {
	t.Helper()
	cluster := &managedWriteCluster{watchAuth: make(chan string, 8)}
	cluster.server = httptest.NewTLSServer(http.HandlerFunc(cluster.serve))
	t.Cleanup(cluster.server.Close)
	cluster.caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cluster.server.Certificate().Raw})
	return cluster
}

func (c *managedWriteCluster) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	request := managedWriteRequest{method: r.Method, path: r.URL.RequestURI(), authorization: r.Header.Get("Authorization")}
	c.mu.Lock()
	c.requests = append(c.requests, request)
	puts := c.putCount
	rotate := c.rotateFunc
	c.mu.Unlock()
	if r.URL.Query().Get("watch") == "true" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case c.watchAuth <- request.authorization:
		default:
		}
		<-r.Context().Done()
		return
	}
	switch r.Method {
	case http.MethodPut:
		var object map[string]any
		if err := json.Unmarshal(body, &object); err == nil {
			c.mu.Lock()
			c.committed = object
			c.mu.Unlock()
		}
		c.mu.Lock()
		c.putCount++
		c.mu.Unlock()
		if puts == 0 {
			if rotate != nil {
				rotate()
			}
			w.Header().Set("Retry-After", "1")
			writePreviewClusterStatus(w, http.StatusServiceUnavailable, metav1.StatusReasonInternalError, "injected unknown write: "+string(body))
			return
		}
		writePreviewClusterStatus(w, http.StatusConflict, metav1.StatusReasonConflict, "the write was replayed")
	case http.MethodGet:
		c.mu.Lock()
		committed := c.committed
		c.mu.Unlock()
		if committed != nil {
			writePreviewClusterJSON(w, committed)
			return
		}
		writePreviewClusterJSON(w, map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name": "web", "namespace": "default", "resourceVersion": "2",
			},
			"data": map[string]any{},
		})
	default:
		writePreviewClusterStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
	}
}

func (c *managedWriteCluster) requestsFor(method string) []managedWriteRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	var requests []managedWriteRequest
	for _, request := range c.requests {
		if request.method == method {
			requests = append(requests, request)
		}
	}
	return requests
}

func (c *managedWriteCluster) lastRequestFor(method string) (managedWriteRequest, bool) {
	requests := c.requestsFor(method)
	if len(requests) == 0 {
		return managedWriteRequest{}, false
	}
	return requests[len(requests)-1], true
}

// TestManagedProjection__doesNotReplayAnUnknownManagedWriteAfterRotation pins
// KOSD-C-14 on the general managed dynamic client: a PUT committed by the API
// but answered with Retry-After must be tried once under the token that sent
// it, even when the projection rotates before the answer is processed.
func TestManagedProjection__doesNotReplayAnUnknownManagedWriteAfterRotation(t *testing.T) {
	cluster := newManagedWriteCluster(t)
	dir := t.TempDir()
	expiresAt := time.Now().Add(time.Hour)
	writeProjectionFiles(t, dir, projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-1"), expiresAt)
	projection := newManagedProjection(dir, time.Now, slog.New(slog.DiscardHandler))
	projection.refresh()
	renewed := projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-2")
	renewedExpiry := expiresAt.Add(time.Hour).UTC().Format(time.RFC3339)
	cluster.rotateFunc = func() {
		_ = os.WriteFile(filepath.Join(dir, install.ManagedCredentialKey), renewed, 0o600)
		_ = os.WriteFile(filepath.Join(dir, install.ManagedCredentialExpiryKey), []byte(renewedExpiry), 0o600)
		projection.refresh()
	}
	client, err := dynamic.NewForConfig(projection.restConfig())
	if err != nil {
		t.Fatalf("build the general managed dynamic client: %v", err)
	}
	resource := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": "web", "namespace": "default"},
		"data":       map[string]any{"value": "updated"},
	}}
	_, err = resource.Update(context.Background(), object, metav1.UpdateOptions{})
	if err == nil {
		t.Fatal("an unknown managed write was reported as successful")
	}
	var statusErr *apierrors.StatusError
	if !errors.As(err, &statusErr) || statusErr.ErrStatus.Code != http.StatusServiceUnavailable {
		t.Fatalf("unknown managed write error = %v, want the API's 503 status", err)
	}
	puts := cluster.requestsFor(http.MethodPut)
	if len(puts) != 1 {
		t.Fatalf("managed PUT requests = %d, want exactly one after the unknown write", len(puts))
	}
	if puts[0].authorization != "Bearer access-token-1" {
		t.Fatalf("managed PUT authorization = %q, want the token that sent the original write", puts[0].authorization)
	}

	stored, err := resource.Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("independent managed request after rotation: %v", err)
	}
	if value, _, _ := unstructured.NestedString(stored.Object, "data", "value"); value != "updated" {
		t.Fatalf("committed write value = %q, want the original update kept intact", value)
	}
	get, ok := cluster.lastRequestFor(http.MethodGet)
	if !ok || get.authorization != "Bearer access-token-2" {
		t.Fatalf("independent managed GET authorization = %q, want the renewed token", get.authorization)
	}

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcher, err := resource.Watch(watchCtx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("start the rebuilt managed watch: %v", err)
	}
	defer watcher.Stop()
	select {
	case authorization := <-cluster.watchAuth:
		if authorization != "Bearer access-token-2" {
			t.Fatalf("rebuilt managed watch authorization = %q, want the renewed token", authorization)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the rebuilt managed watch did not reach the managed cluster")
	}
}
