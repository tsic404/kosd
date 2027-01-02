package kernel

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/client-go/rest"

	"github.com/tsic404/kosd/pkg/install"
	"github.com/tsic404/kosd/pkg/instance"
)

func newProjectedManagedCluster(t *testing.T, namespace string) *previewCluster {
	t.Helper()
	base := newLoggedCluster(t)
	cluster := &previewCluster{
		namespace:     namespace,
		base:          base.Config.Handler,
		requests:      &previewClusterLog{},
		servesManaged: true,
	}
	cluster.server = httptest.NewTLSServer(http.HandlerFunc(cluster.serve))
	t.Cleanup(cluster.server.Close)
	return cluster
}

func projectedClusterCA(cluster *previewCluster) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cluster.server.Certificate().Raw})
}

func managedRequestAuthorizations(cluster *previewCluster) []string {
	var auths []string
	for _, request := range cluster.requests.snapshot() {
		if request.path != "/api/v1/namespaces/"+cluster.namespace+"/secrets/"+instance.PreviewKeysSecretName {
			auths = append(auths, request.authorization)
		}
	}
	return auths
}

func TestExternalForm__adoptsTheProjectedCredentialWithoutReplacingTheProcess(t *testing.T) {
	namespace := "ops-system"
	hosting := newPreviewCluster(t, namespace, previewKeyringDocument(t, "k1", []byte("0123456789abcdef0123456789abcdef")))
	managed := newProjectedManagedCluster(t, namespace)
	useInClusterConfig(t, &rest.Config{Host: hosting.server.URL, BearerToken: "hosting-identity"}, nil)

	dir := t.TempDir()
	expiresAt := time.Now().Add(time.Hour)
	writeProjectionFiles(t, dir, projectionKubeconfig(t, managed.server.URL, projectedClusterCA(managed), "managed-token-1"), expiresAt)
	process, ctx := startedPreviewProcess(t, Options{
		Namespace:            namespace,
		Kubeconfig:           filepath.Join(dir, install.ManagedCredentialKey),
		ManagedCredentialDir: dir,
		CredentialRecordsDir: t.TempDir(),
	})
	token := ownerToken(t, ctx, process)

	first := issuePreviewReference(t, process, token)
	confirmed := postInstanceRequest(t, process, token, "/api/v1/instances/default/web/rollback", map[string]any{"previewRef": first})
	if confirmed.Code != http.StatusAccepted {
		t.Fatalf("confirmation with the initial projection = %d: %s", confirmed.Code, confirmed.Body.String())
	}
	if got := hosting.requests.ringReads(); len(got) == 0 || got[0].authorization != "Bearer hosting-identity" {
		t.Fatalf("hosting ring reads = %+v, want the hosting ServiceAccount identity", got)
	}
	if got := managedRequestAuthorizations(managed); len(got) == 0 || got[len(got)-1] != "Bearer managed-token-1" {
		t.Fatalf("managed request authorizations = %v, want the projected token", got)
	}

	writeProjectionFiles(t, dir, projectionKubeconfig(t, managed.server.URL, projectedClusterCA(managed), "managed-token-2"), expiresAt.Add(time.Hour))
	deadline := time.Now().Add(5 * time.Second)
	rotated := false
	for time.Now().Before(deadline) {
		reference := issuePreviewReference(t, process, token)
		auths := managedRequestAuthorizations(managed)
		if len(auths) > 0 && auths[len(auths)-1] == "Bearer managed-token-2" {
			rotated = true
			break
		}
		_ = reference
		time.Sleep(100 * time.Millisecond)
	}
	if !rotated {
		t.Fatalf("managed requests never adopted the renewed token: %v", managedRequestAuthorizations(managed))
	}
	if got := hosting.requests.ringReads(); len(got) == 0 || got[len(got)-1].authorization != "Bearer hosting-identity" {
		t.Fatalf("hosting ring reads after rotation = %+v, want the hosting identity unchanged", got)
	}
}
