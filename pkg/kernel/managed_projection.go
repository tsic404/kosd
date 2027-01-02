package kernel

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/tsic404/kosd/pkg/install"
)

const managedProjectionRefreshInterval = time.Second

type managedProjectionConfig struct {
	server    string
	caBundle  []byte
	token     string
	expiresAt time.Time
}

type managedProjection struct {
	dir string
	now func() time.Time
	log *slog.Logger

	mu           sync.Mutex
	current      *managedProjectionConfig
	expired      bool
	epoch        uint64
	pinned       bool
	pinnedServer string
	pinnedCA     string
	base         *http.Transport
	watches      map[*managedWatch]struct{}
	onChange     func()
}

type managedProjectionTransport struct {
	projection *managedProjection
}

// managedWatch is one managed watch registered before its request is sent, so
// a watch still waiting for response headers is aborted and closed when the
// credential rotates or expires (KOSD-C-14).
type managedWatch struct {
	projection *managedProjection
	cancel     context.CancelFunc

	mu     sync.Mutex
	body   io.ReadCloser
	closed bool
}

func (w *managedWatch) attach(body io.ReadCloser) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}
	w.body = body
	return true
}

func (w *managedWatch) close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	body := w.body
	w.mu.Unlock()
	w.cancel()
	if body != nil {
		return body.Close()
	}
	return nil
}

type managedWatchBody struct {
	io.ReadCloser
	watch *managedWatch
}

func (b *managedWatchBody) Close() error {
	b.watch.projection.removeWatch(b.watch)
	return b.watch.close()
}

func newManagedProjection(dir string, now func() time.Time, log *slog.Logger) *managedProjection {
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &managedProjection{
		dir:     dir,
		now:     now,
		log:     log,
		watches: map[*managedWatch]struct{}{},
	}
}

// managedProjectionDirectory selects the external projection only for an
// explicitly projected directory, the formal projected kubeconfig path, or an
// explicit controller-runtime marker. An ordinary kubeconfig, including a
// symlink or a file beside an unrelated expiration key, stays on the static
// configuration path.
func managedProjectionDirectory(options Options) (string, bool) {
	if options.ManagedCredentialDir != "" {
		return options.ManagedCredentialDir, true
	}
	if options.Kubeconfig != "" {
		formal := filepath.Join(install.ManagedCredentialDirectory, install.ManagedCredentialKey)
		if filepath.Clean(options.Kubeconfig) == formal {
			return install.ManagedCredentialDirectory, true
		}
	}
	if options.ControllerRuntimeMode == ControllerRuntimeExternal {
		return install.ManagedCredentialDirectory, true
	}
	return "", false
}

func (p *managedProjection) restConfig() *rest.Config {
	config := &rest.Config{
		Host:  "https://managed-credential.invalid",
		QPS:   controlPlaneQPS,
		Burst: controlPlaneBurst,
	}
	config.WrapTransport = p.WrapTransport
	return config
}

// WrapTransport returns a transport that always uses the current valid
// projection credential and pinned managed endpoint (KOSD-C-14).
func (p *managedProjection) WrapTransport(http.RoundTripper) http.RoundTripper {
	return &managedProjectionTransport{projection: p}
}

func (p *managedProjection) SetOnChange(callback func()) {
	p.mu.Lock()
	p.onChange = callback
	p.mu.Unlock()
}

func (p *managedProjection) notify() {
	p.mu.Lock()
	callback := p.onChange
	p.mu.Unlock()
	if callback != nil {
		callback()
	}
}

func (p *managedProjection) Run(ctx context.Context) {
	p.refresh()
	p.expireIfNeeded()
	ticker := time.NewTicker(managedProjectionRefreshInterval)
	defer ticker.Stop()
	for {
		next := p.nextExpiry()
		var timer *time.Timer
		var expiry <-chan time.Time
		if !next.IsZero() {
			wait := next.Sub(p.now())
			if wait < 0 {
				wait = 0
			}
			timer = time.NewTimer(wait)
			expiry = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return
		case <-ticker.C:
			if timer != nil {
				timer.Stop()
			}
			p.refresh()
			p.expireIfNeeded()
		case <-expiry:
			p.expireIfNeeded()
			p.refresh()
		}
	}
}

func (p *managedProjection) nextExpiry() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.current == nil || p.expired {
		return time.Time{}
	}
	return p.current.expiresAt
}

func (p *managedProjection) refresh() {
	kubeconfig, expiration, err := readManagedProjectionPair(p.dir)
	if err != nil {
		p.log.Warn("managed credential projection is unreadable", "error", err)
		return
	}
	config, err := parseManagedProjection(kubeconfig, expiration, p.now())
	if err != nil {
		p.log.Warn("managed credential projection is invalid", "error", err)
		return
	}
	p.apply(config)
}

func (p *managedProjection) apply(config managedProjectionConfig) {
	now := p.now()
	if !now.Before(config.expiresAt) {
		return
	}
	changed := false
	p.mu.Lock()
	if !p.pinned {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(config.caBundle) {
			p.mu.Unlock()
			return
		}
		var transport *http.Transport
		if defaultTransport, ok := http.DefaultTransport.(*http.Transport); ok {
			transport = defaultTransport.Clone()
		} else {
			transport = &http.Transport{}
		}
		transport.Proxy = nil
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		p.pinned = true
		p.pinnedServer = config.server
		p.pinnedCA = string(config.caBundle)
		p.base = transport
		changed = true
	} else if config.server != p.pinnedServer || string(config.caBundle) != p.pinnedCA {
		p.mu.Unlock()
		p.log.Warn("managed credential projection changed the pinned endpoint or CA")
		return
	}
	if p.current == nil || p.current.token != config.token || !p.current.expiresAt.Equal(config.expiresAt) {
		copy := config
		p.current = &copy
		p.expired = false
		changed = true
	}
	if changed {
		p.epoch++
	}
	p.mu.Unlock()
	if changed {
		p.closeWatches()
		p.notify()
	}
}

func (p *managedProjection) expireIfNeeded() {
	p.mu.Lock()
	if p.current == nil || p.expired || p.now().Before(p.current.expiresAt) {
		p.mu.Unlock()
		return
	}
	p.expired = true
	p.epoch++
	p.mu.Unlock()
	p.log.Warn("managed credential projection expired")
	p.closeWatches()
	p.notify()
}

func (p *managedProjection) currentConfig() (*managedProjectionConfig, *http.Transport, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.current == nil || p.expired || !p.now().Before(p.current.expiresAt) {
		return nil, nil, 0
	}
	copy := *p.current
	return &copy, p.base, p.epoch
}

func (p *managedProjection) addWatch(watch *managedWatch, epoch uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.current == nil || p.expired || p.epoch != epoch || !p.now().Before(p.current.expiresAt) {
		return false
	}
	if p.watches == nil {
		p.watches = map[*managedWatch]struct{}{}
	}
	p.watches[watch] = struct{}{}
	return true
}

func (p *managedProjection) removeWatch(watch *managedWatch) {
	p.mu.Lock()
	delete(p.watches, watch)
	p.mu.Unlock()
}

func (p *managedProjection) closeWatches() {
	p.mu.Lock()
	watches := make([]*managedWatch, 0, len(p.watches))
	for watch := range p.watches {
		watches = append(watches, watch)
	}
	p.watches = map[*managedWatch]struct{}{}
	p.mu.Unlock()
	for _, watch := range watches {
		_ = watch.close()
	}
}

func (t *managedProjectionTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	config, transport, epoch := t.projection.currentConfig()
	if config == nil || transport == nil {
		return nil, errors.New("managed cluster credential is unavailable")
	}
	target, err := url.Parse(config.server)
	if err != nil || target.Scheme != "https" || target.Host == "" {
		return nil, errors.New("managed cluster endpoint is unavailable")
	}
	cloned := request.Clone(request.Context())
	cloned.URL = cloneURL(request.URL)
	cloned.URL.Scheme = target.Scheme
	cloned.URL.Host = target.Host
	cloned.Host = target.Host
	if basePath := strings.TrimSuffix(target.Path, "/"); basePath != "" {
		cloned.URL.Path = basePath + request.URL.Path
	}
	cloned.Header = request.Header.Clone()
	cloned.Header.Set("Authorization", "Bearer "+config.token)
	var watch *managedWatch
	if isWatchRequest(request) {
		watchCtx, cancel := context.WithCancel(cloned.Context())
		watch = &managedWatch{projection: t.projection, cancel: cancel}
		cloned = cloned.WithContext(watchCtx)
		if !t.projection.addWatch(watch, epoch) {
			cancel()
			return nil, errors.New("managed cluster credential rotated before the watch started")
		}
	}
	response, err := transport.RoundTrip(cloned)
	if err != nil {
		if watch != nil {
			t.projection.removeWatch(watch)
			_ = watch.close()
		}
		return nil, err
	}
	// client-go retries a write that answers a 5xx with Retry-After. Replaying
	// that write would send the same unknown result again, possibly with a
	// token adopted after a rotation; leave the decision to the caller instead
	// (KOSD-C-14). Read and watch retries keep their normal behavior.
	if response != nil && response.Header != nil && writesManagedState(request.Method) &&
		(response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= http.StatusInternalServerError) {
		response.Header.Del("Retry-After")
	}
	if watch != nil {
		if response.Body == nil || !watch.attach(response.Body) {
			if response.Body != nil {
				_ = response.Body.Close()
			}
			t.projection.removeWatch(watch)
			_ = watch.close()
			return nil, errors.New("managed cluster credential rotated before the watch started")
		}
		response.Body = &managedWatchBody{ReadCloser: response.Body, watch: watch}
	}
	return response, nil
}

func writesManagedState(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}

func cloneURL(original *url.URL) *url.URL {
	if original == nil {
		return &url.URL{}
	}
	copy := *original
	return &copy
}

func isWatchRequest(request *http.Request) bool {
	if request == nil || request.URL == nil {
		return false
	}
	query := request.URL.Query()
	if !query.Has("watch") {
		return false
	}
	value := query.Get("watch")
	return value != "false" && value != "0"
}

func readManagedProjectionPair(dir string) ([]byte, []byte, error) {
	if dir == "" {
		return nil, nil, errors.New("the managed credential directory is empty")
	}
	kubePath := filepath.Join(dir, install.ManagedCredentialKey)
	expiryPath := filepath.Join(dir, install.ManagedCredentialExpiryKey)
	resolvedKube, err := filepath.EvalSymlinks(kubePath)
	if err != nil {
		return nil, nil, err
	}
	resolvedExpiry, err := filepath.EvalSymlinks(expiryPath)
	if err != nil {
		return nil, nil, err
	}
	if filepath.Dir(resolvedKube) != filepath.Dir(resolvedExpiry) {
		return nil, nil, errors.New("the projected files belong to different versions")
	}
	kubePath = resolvedKube
	expiryPath = resolvedExpiry
	for attempt := 0; attempt < 3; attempt++ {
		kubeBefore, err := os.Stat(kubePath)
		if err != nil {
			return nil, nil, err
		}
		expiryBefore, err := os.Stat(expiryPath)
		if err != nil {
			return nil, nil, err
		}
		kubeconfig, err := os.ReadFile(kubePath)
		if err != nil {
			return nil, nil, err
		}
		expiration, err := os.ReadFile(expiryPath)
		if err != nil {
			return nil, nil, err
		}
		kubeAfter, kubeStatErr := os.Stat(kubePath)
		expiryAfter, expiryStatErr := os.Stat(expiryPath)
		if kubeStatErr == nil && expiryStatErr == nil &&
			kubeBefore.ModTime().Equal(kubeAfter.ModTime()) && expiryBefore.ModTime().Equal(expiryAfter.ModTime()) &&
			kubeBefore.Size() == kubeAfter.Size() && expiryBefore.Size() == expiryAfter.Size() {
			return kubeconfig, expiration, nil
		}
	}
	return nil, nil, errors.New("the projected files changed while they were read")
}

func parseManagedProjection(kubeconfig, expiration []byte, now time.Time) (managedProjectionConfig, error) {
	expiresAt, err := time.Parse(time.RFC3339, strings.TrimSpace(string(expiration)))
	if err != nil {
		return managedProjectionConfig{}, errors.New("the projected expiration is not RFC 3339")
	}
	if !now.Before(expiresAt) {
		return managedProjectionConfig{}, errors.New("the projected credential is expired")
	}
	parsed, err := clientcmd.Load(kubeconfig)
	if err != nil {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig cannot be decoded")
	}
	if parsed.CurrentContext == "" || len(parsed.Contexts) != 1 || len(parsed.AuthInfos) != 1 || len(parsed.Clusters) != 1 {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig must carry one context")
	}
	context := parsed.Contexts[parsed.CurrentContext]
	if context == nil || context.Cluster == "" || context.AuthInfo == "" || len(context.Extensions) != 0 {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig context is invalid")
	}
	auth := parsed.AuthInfos[context.AuthInfo]
	cluster := parsed.Clusters[context.Cluster]
	if auth == nil || cluster == nil {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig references missing entries")
	}
	if auth.Token == "" || strings.ContainsAny(auth.Token, " \t\r\n") || auth.TokenFile != "" || auth.Username != "" || auth.Password != "" ||
		auth.ClientCertificate != "" || len(auth.ClientCertificateData) != 0 || auth.ClientKey != "" || len(auth.ClientKeyData) != 0 ||
		auth.Exec != nil || auth.AuthProvider != nil || auth.Impersonate != "" || auth.ImpersonateUID != "" ||
		len(auth.ImpersonateGroups) != 0 || len(auth.ImpersonateUserExtra) != 0 || len(auth.Extensions) != 0 {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig carries unsupported authentication")
	}
	if cluster.InsecureSkipTLSVerify || cluster.CertificateAuthority != "" || len(cluster.CertificateAuthorityData) == 0 ||
		cluster.TLSServerName != "" || cluster.ProxyURL != "" || cluster.DisableCompression || len(cluster.Extensions) != 0 {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig carries unsupported cluster configuration")
	}
	server, err := validateProjectionServer(cluster.Server)
	if err != nil {
		return managedProjectionConfig{}, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(cluster.CertificateAuthorityData) {
		return managedProjectionConfig{}, errors.New("the projected kubeconfig CA is invalid")
	}
	return managedProjectionConfig{
		server:    server,
		caBundle:  append([]byte(nil), cluster.CertificateAuthorityData...),
		token:     auth.Token,
		expiresAt: expiresAt,
	}, nil
}

func validateProjectionServer(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() || parsed.Scheme != "https" || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" || parsed.ForceQuery {
		return "", errors.New("the projected managed endpoint must be an absolute HTTPS API URL")
	}
	if strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, "\r\n\t") {
		return "", errors.New("the projected managed endpoint carries whitespace")
	}
	return raw, nil
}
