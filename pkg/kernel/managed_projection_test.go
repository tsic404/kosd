package kernel

import (
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/tsic404/kosd/pkg/install"
)

type projectionTestCluster struct {
	server *httptest.Server
	caPEM  []byte
	mu     sync.Mutex
	auths  []string
	watch  chan string
	gate   chan struct{}
}

func newProjectionTestCluster(t *testing.T) *projectionTestCluster {
	t.Helper()
	cluster := &projectionTestCluster{watch: make(chan string, 8)}
	cluster.server = httptest.NewTLSServer(http.HandlerFunc(cluster.serve))
	t.Cleanup(cluster.server.Close)
	cluster.caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cluster.server.Certificate().Raw})
	return cluster
}

func (c *projectionTestCluster) serve(w http.ResponseWriter, r *http.Request) {
	authorization := r.Header.Get("Authorization")
	c.mu.Lock()
	c.auths = append(c.auths, authorization)
	c.mu.Unlock()
	if r.URL.Query().Get("watch") == "true" {
		c.mu.Lock()
		gate := c.gate
		c.mu.Unlock()
		select {
		case c.watch <- authorization:
		default:
		}
		if gate != nil {
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"List","items":[]}`))
}

func (c *projectionTestCluster) holdWatchResponses() func() {
	c.mu.Lock()
	gate := make(chan struct{})
	c.gate = gate
	c.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() { close(gate) })
	}
}

func (c *projectionTestCluster) authorizations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.auths...)
}

func projectionKubeconfig(t *testing.T, server string, caPEM []byte, token string) []byte {
	t.Helper()
	config := clientcmdapi.NewConfig()
	config.Clusters["managed"] = &clientcmdapi.Cluster{Server: server, CertificateAuthorityData: caPEM}
	config.AuthInfos["managed"] = &clientcmdapi.AuthInfo{Token: token}
	config.Contexts["managed"] = &clientcmdapi.Context{Cluster: "managed", AuthInfo: "managed"}
	config.CurrentContext = "managed"
	data, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatalf("encode projection kubeconfig: %v", err)
	}
	return data
}

func writeProjectionFiles(t *testing.T, dir string, kubeconfig []byte, expiresAt time.Time) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, install.ManagedCredentialKey), kubeconfig, 0o600); err != nil {
		t.Fatalf("write projected kubeconfig: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, install.ManagedCredentialExpiryKey), []byte(expiresAt.UTC().Format(time.RFC3339)), 0o600); err != nil {
		t.Fatalf("write projected expiration: %v", err)
	}
}

func projectionGET(projection *managedProjection) (*http.Response, error) {
	request, err := http.NewRequest(http.MethodGet, "https://managed-credential.invalid/api/v1/pods", nil)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Transport: projection.WrapTransport(nil)}
	return client.Do(request)
}

func TestManagedProjection__rotatesTheTokenAndKeepsThePinnedEndpoint(t *testing.T) {
	first := newProjectionTestCluster(t)
	second := newProjectionTestCluster(t)
	dir := t.TempDir()
	expiresAt := time.Now().Add(time.Hour)
	writeProjectionFiles(t, dir, projectionKubeconfig(t, first.server.URL, first.caPEM, "access-token-1"), expiresAt)
	projection := newManagedProjection(dir, time.Now, slog.New(slog.DiscardHandler))
	projection.refresh()
	response, err := projectionGET(projection)
	if err != nil {
		t.Fatalf("request with the initial projection: %v", err)
	}
	_ = response.Body.Close()

	// A renewal changes only token and expiration; the next request uses it.
	writeProjectionFiles(t, dir, projectionKubeconfig(t, first.server.URL, first.caPEM, "access-token-2"), expiresAt.Add(time.Hour))
	projection.refresh()
	response, err = projectionGET(projection)
	if err != nil {
		t.Fatalf("request after renewal: %v", err)
	}
	_ = response.Body.Close()
	if got := first.authorizations(); len(got) < 2 || got[len(got)-1] != "Bearer access-token-2" {
		t.Fatalf("authorizations = %v, want the renewed token on the next request", got)
	}

	// A changed address or CA must not replace the pinned endpoint.
	writeProjectionFiles(t, dir, projectionKubeconfig(t, second.server.URL, second.caPEM, "access-token-3"), expiresAt.Add(2*time.Hour))
	projection.refresh()
	response, err = projectionGET(projection)
	if err != nil {
		t.Fatalf("request after an endpoint change: %v", err)
	}
	_ = response.Body.Close()
	if got := second.authorizations(); len(got) != 0 {
		t.Fatalf("the changed endpoint received requests: %v", got)
	}
	if got := first.authorizations(); got[len(got)-1] != "Bearer access-token-2" {
		t.Fatalf("authorization after endpoint change = %q, want the previous pinned token", got[len(got)-1])
	}

	// An invalid update keeps the still-valid previous credential.
	if err := os.WriteFile(filepath.Join(dir, install.ManagedCredentialExpiryKey), []byte("not-a-time"), 0o600); err != nil {
		t.Fatalf("write invalid expiration: %v", err)
	}
	projection.refresh()
	response, err = projectionGET(projection)
	if err != nil {
		t.Fatalf("request after an invalid update: %v", err)
	}
	_ = response.Body.Close()
}

func TestManagedProjection__refusesMixedVersionsAndStopsAtExpiry(t *testing.T) {
	cluster := newProjectionTestCluster(t)
	dir := t.TempDir()
	versionOne := filepath.Join(dir, "..2027_01_02_01")
	versionTwo := filepath.Join(dir, "..2027_01_02_02")
	for _, version := range []string{versionOne, versionTwo} {
		if err := os.Mkdir(version, 0o700); err != nil {
			t.Fatalf("create projection version: %v", err)
		}
	}
	expiry := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := os.WriteFile(filepath.Join(versionOne, install.ManagedCredentialKey), projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-1"), 0o600); err != nil {
		t.Fatalf("write version one kubeconfig: %v", err)
	}
	if err := os.WriteFile(filepath.Join(versionOne, install.ManagedCredentialExpiryKey), []byte(expiry.Format(time.RFC3339)), 0o600); err != nil {
		t.Fatalf("write version one expiration: %v", err)
	}
	if err := os.WriteFile(filepath.Join(versionTwo, install.ManagedCredentialKey), projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-2"), 0o600); err != nil {
		t.Fatalf("write version two kubeconfig: %v", err)
	}
	if err := os.WriteFile(filepath.Join(versionTwo, install.ManagedCredentialExpiryKey), []byte(expiry.Add(time.Hour).Format(time.RFC3339)), 0o600); err != nil {
		t.Fatalf("write version two expiration: %v", err)
	}
	if err := os.Symlink(filepath.Join(versionOne, install.ManagedCredentialKey), filepath.Join(dir, install.ManagedCredentialKey)); err != nil {
		t.Fatalf("link version one kubeconfig: %v", err)
	}
	if err := os.Symlink(filepath.Join(versionTwo, install.ManagedCredentialExpiryKey), filepath.Join(dir, install.ManagedCredentialExpiryKey)); err != nil {
		t.Fatalf("link version two expiration: %v", err)
	}
	now := expiry.Add(-time.Hour)
	projection := newManagedProjection(dir, func() time.Time { return now }, slog.New(slog.DiscardHandler))
	projection.refresh()
	if _, err := projectionGET(projection); err == nil {
		t.Fatal("a mixed projection version was adopted")
	}

	// Replacing both links with one version adopts it.
	if err := os.Remove(filepath.Join(dir, install.ManagedCredentialKey)); err != nil {
		t.Fatalf("remove mixed kubeconfig link: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, install.ManagedCredentialExpiryKey)); err != nil {
		t.Fatalf("remove mixed expiration link: %v", err)
	}
	if err := os.Symlink(filepath.Join(versionTwo, install.ManagedCredentialKey), filepath.Join(dir, install.ManagedCredentialKey)); err != nil {
		t.Fatalf("link version two kubeconfig: %v", err)
	}
	if err := os.Symlink(filepath.Join(versionTwo, install.ManagedCredentialExpiryKey), filepath.Join(dir, install.ManagedCredentialExpiryKey)); err != nil {
		t.Fatalf("link version two expiration: %v", err)
	}
	projection.refresh()
	response, err := projectionGET(projection)
	if err != nil {
		t.Fatalf("request with a complete new version: %v", err)
	}
	_ = response.Body.Close()
	if got := cluster.authorizations(); len(got) == 0 || got[len(got)-1] != "Bearer access-token-2" {
		t.Fatalf("authorizations = %v, want the new version token", got)
	}

	// Exactly at expiry the old token is refused.
	now = expiry.Add(time.Hour)
	if _, err := projectionGET(projection); err == nil {
		t.Fatal("the old token was used at its exact expiry")
	}
}

func TestManagedProjection__stopsWatchesBuiltWithTheOldToken(t *testing.T) {
	cluster := newProjectionTestCluster(t)
	dir := t.TempDir()
	expiresAt := time.Now().Add(time.Hour)
	writeProjectionFiles(t, dir, projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-1"), expiresAt)
	projection := newManagedProjection(dir, time.Now, slog.New(slog.DiscardHandler))
	projection.refresh()
	request, err := http.NewRequest(http.MethodGet, "https://managed-credential.invalid/api/v1/events?watch=true", nil)
	if err != nil {
		t.Fatalf("build watch request: %v", err)
	}
	client := &http.Client{Transport: projection.WrapTransport(nil)}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("start watch: %v", err)
	}
	select {
	case auth := <-cluster.watch:
		if auth != "Bearer access-token-1" {
			t.Fatalf("watch authorization = %q, want the initial token", auth)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the watch request did not reach the managed cluster")
	}
	readDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, response.Body)
		close(readDone)
	}()

	writeProjectionFiles(t, dir, projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-2"), expiresAt.Add(time.Hour))
	projection.refresh()
	select {
	case <-readDone:
	case <-time.After(2 * time.Second):
		t.Fatal("the watch built with the old token was not stopped on rotation")
	}

	request, _ = http.NewRequest(http.MethodGet, "https://managed-credential.invalid/api/v1/events?watch=true", nil)
	response, err = client.Do(request)
	if err != nil {
		t.Fatalf("start watch after rotation: %v", err)
	}
	select {
	case auth := <-cluster.watch:
		if auth != "Bearer access-token-2" {
			t.Fatalf("rebuilt watch authorization = %q, want the renewed token", auth)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the rebuilt watch request did not reach the managed cluster")
	}
	_ = response.Body.Close()
}

func TestManagedProjection__abortsALateWatchOnRotationAndRebuildsWithTheNewToken(t *testing.T) {
	cluster := newProjectionTestCluster(t)
	dir := t.TempDir()
	expiresAt := time.Now().Add(time.Hour)
	writeProjectionFiles(t, dir, projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-1"), expiresAt)
	projection := newManagedProjection(dir, time.Now, slog.New(slog.DiscardHandler))
	projection.refresh()
	release := cluster.holdWatchResponses()
	t.Cleanup(release)
	client := &http.Client{Transport: projection.WrapTransport(nil)}
	request, err := http.NewRequest(http.MethodGet, "https://managed-credential.invalid/api/v1/events?watch=true", nil)
	if err != nil {
		t.Fatalf("build watch request: %v", err)
	}
	watchDone := make(chan error, 1)
	go func() {
		response, err := client.Do(request)
		if err == nil {
			_ = response.Body.Close()
		}
		watchDone <- err
	}()
	select {
	case auth := <-cluster.watch:
		if auth != "Bearer access-token-1" {
			t.Fatalf("late watch authorization = %q, want the initial token", auth)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the late watch request did not reach the managed cluster")
	}

	writeProjectionFiles(t, dir, projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-2"), expiresAt.Add(time.Hour))
	projection.refresh()
	select {
	case err := <-watchDone:
		if err == nil {
			t.Fatal("the watch awaiting response headers was not aborted on rotation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the watch awaiting response headers escaped the rotation cleanup")
	}

	release()
	request, _ = http.NewRequest(http.MethodGet, "https://managed-credential.invalid/api/v1/events?watch=true", nil)
	rebuilt, err := client.Do(request)
	if err != nil {
		t.Fatalf("start watch after rotation: %v", err)
	}
	select {
	case auth := <-cluster.watch:
		if auth != "Bearer access-token-2" {
			t.Fatalf("rebuilt watch authorization = %q, want the renewed token", auth)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the rebuilt watch request did not reach the managed cluster")
	}
	_ = rebuilt.Body.Close()
}

func TestManagedProjection__abortsALateWatchAtExpiry(t *testing.T) {
	cluster := newProjectionTestCluster(t)
	dir := t.TempDir()
	base := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	var clock struct {
		mu sync.Mutex
		at time.Time
	}
	clock.at = base
	now := func() time.Time {
		clock.mu.Lock()
		defer clock.mu.Unlock()
		return clock.at
	}
	expiresAt := base.Add(time.Hour)
	writeProjectionFiles(t, dir, projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-1"), expiresAt)
	projection := newManagedProjection(dir, now, slog.New(slog.DiscardHandler))
	projection.refresh()
	release := cluster.holdWatchResponses()
	t.Cleanup(release)
	client := &http.Client{Transport: projection.WrapTransport(nil)}
	request, err := http.NewRequest(http.MethodGet, "https://managed-credential.invalid/api/v1/events?watch=true", nil)
	if err != nil {
		t.Fatalf("build watch request: %v", err)
	}
	watchDone := make(chan error, 1)
	go func() {
		response, err := client.Do(request)
		if err == nil {
			_ = response.Body.Close()
		}
		watchDone <- err
	}()
	select {
	case <-cluster.watch:
	case <-time.After(2 * time.Second):
		t.Fatal("the late watch request did not reach the managed cluster")
	}
	clock.mu.Lock()
	clock.at = expiresAt
	clock.mu.Unlock()
	projection.expireIfNeeded()
	select {
	case err := <-watchDone:
		if err == nil {
			t.Fatal("the watch awaiting response headers outlived the credential expiry")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the watch awaiting response headers escaped the expiry cleanup")
	}
}

func TestManagedProjectionDirectory__keepsAnOrdinaryKubeconfigSymlinkStatic(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "ordinary.conf")
	if err := os.WriteFile(real, []byte("data"), 0o600); err != nil {
		t.Fatalf("write ordinary kubeconfig: %v", err)
	}
	link := filepath.Join(dir, install.ManagedCredentialKey)
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("link ordinary kubeconfig: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, install.ManagedCredentialExpiryKey), []byte("2030-01-02T03:04:05Z"), 0o600); err != nil {
		t.Fatalf("write sibling expiration: %v", err)
	}
	if err := os.Symlink(dir, filepath.Join(dir, "..data")); err != nil {
		t.Fatalf("link sibling version: %v", err)
	}
	if got, external := managedProjectionDirectory(Options{Kubeconfig: link}); external || got != "" {
		t.Fatalf("ordinary kubeconfig symlink selected projection %q, want the static path", got)
	}
	if got, external := managedProjectionDirectory(Options{Kubeconfig: link, CredentialRecordsDir: t.TempDir()}); external || got != "" {
		t.Fatalf("ordinary kubeconfig with an access directory selected projection %q, want the static path", got)
	}
	formal := filepath.Join(install.ManagedCredentialDirectory, install.ManagedCredentialKey)
	if got, external := managedProjectionDirectory(Options{Kubeconfig: formal}); !external || got != install.ManagedCredentialDirectory {
		t.Fatalf("formal projected kubeconfig selected (%q, %v), want (%q, true)", got, external, install.ManagedCredentialDirectory)
	}
	if got, external := managedProjectionDirectory(Options{ManagedCredentialDir: dir}); !external || got != dir {
		t.Fatalf("explicit projection directory selected (%q, %v), want (%q, true)", got, external, dir)
	}
	if got, external := managedProjectionDirectory(Options{ControllerRuntimeMode: ControllerRuntimeExternal}); !external || got != install.ManagedCredentialDirectory {
		t.Fatalf("external controller runtime selected (%q, %v), want (%q, true)", got, external, install.ManagedCredentialDirectory)
	}
}

func TestManagedProjection__rejectsUnsupportedKubeconfigInputs(t *testing.T) {
	cluster := newProjectionTestCluster(t)
	expiry := time.Now().Add(time.Hour)
	base := projectionKubeconfig(t, cluster.server.URL, cluster.caPEM, "access-token-1")
	if _, err := parseManagedProjection(base, []byte(expiry.Format(time.RFC3339)), time.Now()); err != nil {
		t.Fatalf("valid kubeconfig rejected: %v", err)
	}
	config, err := clientcmd.Load(base)
	if err != nil {
		t.Fatalf("load test kubeconfig: %v", err)
	}
	config.AuthInfos["managed"].Username = "user"
	config.AuthInfos["managed"].Password = "pass"
	withPassword, _ := clientcmd.Write(*config)
	if _, err := parseManagedProjection(withPassword, []byte(expiry.Format(time.RFC3339)), time.Now()); err == nil {
		t.Fatal("a kubeconfig with basic authentication was accepted")
	}
	config, _ = clientcmd.Load(base)
	config.Clusters["managed"].InsecureSkipTLSVerify = true
	config.Clusters["managed"].CertificateAuthorityData = nil
	insecure, _ := clientcmd.Write(*config)
	if _, err := parseManagedProjection(insecure, []byte(expiry.Format(time.RFC3339)), time.Now()); err == nil {
		t.Fatal("a kubeconfig that skips TLS verification was accepted")
	}
	config, _ = clientcmd.Load(base)
	config.Contexts["another"] = &clientcmdapi.Context{Cluster: "managed", AuthInfo: "managed"}
	multiple, _ := clientcmd.Write(*config)
	if _, err := parseManagedProjection(multiple, []byte(expiry.Format(time.RFC3339)), time.Now()); err == nil {
		t.Fatal("a kubeconfig with multiple contexts was accepted")
	}
	if _, err := parseManagedProjection(base, []byte(expiry.Add(-time.Hour).Format(time.RFC3339)), time.Now()); err == nil {
		t.Fatal("an expired projection credential was accepted")
	}
	if strings.TrimSpace(string(base)) == "" {
		t.Fatal("test kubeconfig unexpectedly empty")
	}
}
