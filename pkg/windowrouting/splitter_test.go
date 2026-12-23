package windowrouting

import (
	"bytes"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func splitterEnv(upstream, caPEM string) map[string]string {
	return map[string]string{
		EnvAssetUpstream:      upstream,
		EnvAssetUpstreamCA:    caPEM,
		EnvAssetConfigUID:     "config-uid",
		EnvAssetConfigVersion: "12",
		EnvAssetPodUID:        "pod-uid",
	}
}

func splitterConfig(t *testing.T) SplitterConfig {
	t.Helper()
	_, caPEM := testCA(t, "bff-ca")
	env := splitterEnv("https://assets.internal:8443", string(caPEM))
	config := LoadSplitterConfig(func(key string) string { return env[key] })
	if !config.Valid {
		t.Fatalf("LoadSplitterConfig = %+v, want valid", config)
	}
	return config
}

// splitterRequest builds a server-side request whose RequestURI keeps the raw
// path a client sent, which net/http would otherwise normalize.
func splitterRequest(t *testing.T, method, rawPath, query string, body io.Reader) *http.Request {
	t.Helper()
	request := httptest.NewRequest(method, "https://app.example/", body)
	request.Host = "app.example"
	request.RequestURI = rawPath
	if query != "" {
		request.RequestURI += "?" + query
	}
	decoded, err := url.PathUnescape(rawPath)
	if err != nil {
		decoded = rawPath
	}
	request.URL = &url.URL{
		Scheme:   "https",
		Host:     "app.example",
		Path:     decoded,
		RawPath:  rawPath,
		RawQuery: query,
	}
	return request
}

func TestLoadSplitterConfigRequiresEveryInjectedValue(t *testing.T) {
	_, caPEM := testCA(t, "bff-ca")
	base := splitterEnv("https://assets.internal:8443", string(caPEM))
	for _, key := range []string{EnvAssetUpstream, EnvAssetUpstreamCA, EnvAssetConfigUID, EnvAssetConfigVersion, EnvAssetPodUID} {
		env := make(map[string]string, len(base))
		for k, v := range base {
			env[k] = v
		}
		delete(env, key)
		config := LoadSplitterConfig(func(name string) string { return env[name] })
		if config.Valid || config.Reason == "" {
			t.Errorf("missing %s: config = %+v, want invalid with a reason", key, config)
		}
	}

	for _, upstream := range []string{"http://assets.internal:8443", "https://assets.internal:8443/path", "https://user@assets.internal:8443"} {
		env := splitterEnv(upstream, string(caPEM))
		if config := LoadSplitterConfig(func(key string) string { return env[key] }); config.Valid {
			t.Errorf("upstream %q accepted, want invalid", upstream)
		}
	}
	env := splitterEnv("https://assets.internal:8443", "not a certificate")
	if config := LoadSplitterConfig(func(key string) string { return env[key] }); config.Valid {
		t.Fatal("a non-PEM CA was accepted")
	}
}

func TestSplitterPublicHandlerRoutesPathsBeforeAnyRewrite(t *testing.T) {
	config := splitterConfig(t)
	var assetRequest *http.Request
	var assetBody string
	assetTransport := transportFunc(func(request *http.Request) (*http.Response, error) {
		assetRequest = request
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/javascript"}},
			Body:       io.NopCloser(strings.NewReader(assetBody)),
		}, nil
	})
	var backendRequest *http.Request
	var backendBody string
	backend := http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		backendRequest = request
		body, _ := io.ReadAll(request.Body)
		backendBody = string(body)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("backend"))
	})
	splitter, err := NewSplitter(config, backend)
	if err != nil {
		t.Fatalf("NewSplitter: %v", err)
	}
	splitter.AssetTransport = assetTransport
	assetBody = "asset-content"

	assetRawPath := "/%61pp-assets/ext/app/1.0.0/sha/file.js"
	asset := splitterRequest(t, http.MethodGet, assetRawPath, "version=2", nil)
	asset.Header.Set("Authorization", "Bearer app-token")
	asset.Header.Set("Cookie", "asset-credential=1; console-session=2")
	recorder := httptest.NewRecorder()
	splitter.PublicHandler().ServeHTTP(recorder, asset)
	if recorder.Code != http.StatusOK || recorder.Body.String() != "asset-content" {
		t.Fatalf("asset response = %d %q", recorder.Code, recorder.Body.String())
	}
	if assetRequest == nil {
		t.Fatal("the asset upstream received no request")
	}
	if assetRequest.URL.Scheme != "https" || assetRequest.URL.Host != "assets.internal:8443" {
		t.Fatalf("asset upstream = %s://%s, want the configured upstream", assetRequest.URL.Scheme, assetRequest.URL.Host)
	}
	if assetRequest.Host != "app.example" {
		t.Fatalf("asset Host = %q, want the public authority app.example", assetRequest.Host)
	}
	if assetRequest.URL.EscapedPath() != assetRawPath || assetRequest.URL.Path != "/app-assets/ext/app/1.0.0/sha/file.js" || assetRequest.URL.RawQuery != "version=2" {
		t.Fatalf("asset target = escaped %q path %q query %q, want the original raw path and query",
			assetRequest.URL.EscapedPath(), assetRequest.URL.Path, assetRequest.URL.RawQuery)
	}
	if got := assetRequest.Header.Get("Authorization"); got != "" {
		t.Fatalf("asset upstream received Authorization %q, want none", got)
	}
	if got := assetRequest.Header.Get("Cookie"); !strings.Contains(got, "asset-credential=1") {
		t.Fatalf("asset upstream Cookie = %q, want the asset credential preserved", got)
	}
	if backendRequest != nil {
		t.Fatal("an asset request reached the business backend")
	}

	backendReq := splitterRequest(t, http.MethodPost, "/files/window", "x=1", bytes.NewBufferString("payload"))
	backendReq.Header.Set("Authorization", "Bearer app-token")
	backendReq.Header.Set("Cookie", "asset-credential=1; console-session=2")
	backendReq.Header.Set("Origin", "https://app.example")
	recorder = httptest.NewRecorder()
	splitter.PublicHandler().ServeHTTP(recorder, backendReq)
	if recorder.Code != http.StatusCreated || recorder.Body.String() != "backend" {
		t.Fatalf("backend response = %d %q", recorder.Code, recorder.Body.String())
	}
	if backendRequest == nil || backendBody != "payload" {
		t.Fatalf("backend request = %v body %q, want POST payload", backendRequest, backendBody)
	}
	if backendRequest.URL.Path != "/files/window" || backendRequest.URL.RawQuery != "x=1" {
		t.Fatalf("backend target = %q?%q, want the original path and query", backendRequest.URL.Path, backendRequest.URL.RawQuery)
	}
	if got := backendRequest.Header.Get("Authorization"); got != "Bearer app-token" {
		t.Fatalf("backend Authorization = %q, want the app bearer preserved", got)
	}
	if got := backendRequest.Header.Get("Cookie"); got != "" {
		t.Fatalf("backend Cookie = %q, want credentials stripped", got)
	}
	if got := backendRequest.Header.Get("Origin"); got != "https://app.example" {
		t.Fatalf("backend Origin = %q, want the original origin", got)
	}
}

func TestSplitterPublicHandlerRejectsRawViolationsBeforeEitherUpstream(t *testing.T) {
	config := splitterConfig(t)
	assetCalled, backendCalled := false, false
	splitter, err := NewSplitter(config, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { backendCalled = true }))
	if err != nil {
		t.Fatalf("NewSplitter: %v", err)
	}
	splitter.AssetTransport = transportFunc(func(*http.Request) (*http.Response, error) {
		assetCalled = true
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	for _, rawPath := range []string{
		"/app-assets/%2e%2e/files/window",
		"/files/../app-assets/x",
		"//app-assets/x",
		"/app-assets//x",
		"/app-assets%2Fx",
		"/files/%5Cx",
		"/app-assets/%252e",
		"/files/%ZZ",
		"/files/%2",
		"/files/%00",
	} {
		assetCalled, backendCalled = false, false
		request := splitterRequest(t, http.MethodGet, rawPath, "", nil)
		recorder := httptest.NewRecorder()
		splitter.PublicHandler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("path %q status = %d, want 400", rawPath, recorder.Code)
		}
		if assetCalled || backendCalled {
			t.Errorf("path %q reached asset=%v backend=%v, want neither", rawPath, assetCalled, backendCalled)
		}
	}
}

func TestSplitterDoesNotFallBackBetweenBranches(t *testing.T) {
	config := splitterConfig(t)
	backendCalls := 0
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		backendCalls++
		w.WriteHeader(http.StatusOK)
	})
	splitter, err := NewSplitter(config, backend)
	if err != nil {
		t.Fatalf("NewSplitter: %v", err)
	}
	splitter.AssetTransport = transportFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("asset upstream unavailable")
	})
	request := splitterRequest(t, http.MethodGet, "/app-assets/ext/app/1/index.html", "", nil)
	recorder := httptest.NewRecorder()
	splitter.PublicHandler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("asset failure status = %d, want 503", recorder.Code)
	}
	if backendCalls != 0 {
		t.Fatalf("asset failure reached the backend %d times", backendCalls)
	}

	unbound, err := NewSplitter(SplitterConfig{Reason: "unbound"}, backend)
	if err != nil {
		t.Fatalf("NewSplitter unbound: %v", err)
	}
	unbound.AssetTransport = transportFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("an unbound splitter forwarded an asset request")
		return nil, nil
	})
	recorder = httptest.NewRecorder()
	unbound.PublicHandler().ServeHTTP(recorder, splitterRequest(t, http.MethodGet, "/app-assets/ext/app/index.html", "", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("unbound asset status = %d, want 503", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	unbound.PublicHandler().ServeHTTP(recorder, splitterRequest(t, http.MethodGet, "/healthz", "", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("unbound business status = %d, want the business branch to keep serving", recorder.Code)
	}

	noBackend, err := NewSplitter(config, nil)
	if err != nil {
		t.Fatalf("NewSplitter without backend: %v", err)
	}
	recorder = httptest.NewRecorder()
	noBackend.PublicHandler().ServeHTTP(recorder, splitterRequest(t, http.MethodGet, "/healthz", "", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("a nil backend status = %d, want 503", recorder.Code)
	}
}

func TestSplitterStatusHandlerProbesTheUpstreamReadyEndpoint(t *testing.T) {
	readyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != AssetReadyPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer readyServer.Close()

	config := splitterConfig(t)
	config.Upstream = readyServer.URL
	splitter := &Splitter{Config: config, ProbeClient: readyServer.Client(), Now: func() time.Time { return time.Now() }}
	recorder := httptest.NewRecorder()
	splitter.StatusHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://splitter.local"+AssetStatusPath, nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", recorder.Code)
	}
	status, err := ParseAssetStatus(recorder.Body.Bytes())
	if err != nil {
		t.Fatalf("ParseAssetStatus: %v", err)
	}
	if status.PodUID != "pod-uid" || status.ConfigUID != "config-uid" ||
		status.ConfigResourceVersion != "12" || status.Result != "ready" {
		t.Fatalf("status = %+v, want the loaded snapshot and ready result", status)
	}
	if strings.Contains(recorder.Body.String(), "BEGIN CERTIFICATE") {
		t.Fatal("the status report leaked the CA")
	}

	notReady := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer notReady.Close()
	config.Upstream = notReady.URL
	splitter = &Splitter{Config: config, ProbeClient: notReady.Client()}
	recorder = httptest.NewRecorder()
	splitter.StatusHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://splitter.local"+AssetStatusPath, nil))
	if status, err := ParseAssetStatus(recorder.Body.Bytes()); err != nil || status.Result != "unavailable" {
		t.Fatalf("non-204 probe = (%+v, %v), want unavailable", status, err)
	}

	config.Valid = false
	splitter = &Splitter{Config: config}
	recorder = httptest.NewRecorder()
	splitter.StatusHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://splitter.local"+AssetStatusPath, nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("invalid config status = %d, want 503", recorder.Code)
	}
}

func TestParseBearerAcceptsOnlyOneRfc6750Value(t *testing.T) {
	valid := [][]string{
		{"Bearer abc"},
		{"bearer abc"},
		{"Bearer   abc-_~+/=="},
	}
	for _, values := range valid {
		if token, ok := ParseBearer(values); !ok || token == "" {
			t.Errorf("ParseBearer(%v) = (%q, %v), want accepted", values, token, ok)
		}
	}
	invalid := [][]string{
		nil,
		{""},
		{"Bearer"},
		{"Bearer "},
		{"Bearertoken"},
		{"Basic abc"},
		{"Bearer a b"},
		{"Bearer a=b"},
		{"Bearer a\tb"},
		{"Bearer =="},
		{"Bearer a%20b"},
		{"Bearer abc", "Bearer def"},
	}
	for _, values := range invalid {
		if token, ok := ParseBearer(values); ok {
			t.Errorf("ParseBearer(%v) = %q, want rejection", values, token)
		}
	}
}

func TestBusinessOriginOrderAndCORSGrants(t *testing.T) {
	entry := "https://app.example"
	api := "https://api.example"
	cases := []struct {
		method string
		origin []string
		req    string
		want   OriginRejection
	}{
		{http.MethodGet, nil, entry, OriginAllowed},
		{http.MethodHead, nil, entry, OriginAllowed},
		{http.MethodPost, nil, entry, OriginMissing},
		{http.MethodPost, []string{entry}, entry, OriginAllowed},
		{http.MethodGet, []string{"null"}, entry, OriginNull},
		{http.MethodGet, []string{api}, entry, OriginMismatch},
		{http.MethodGet, nil, api, OriginMissing},
		{http.MethodPost, []string{entry}, api, OriginAllowed},
		{http.MethodPost, []string{"null"}, api, OriginNull},
		{http.MethodPost, []string{api}, api, OriginMismatch},
	}
	for _, testCase := range cases {
		if got := CheckBusinessOrigin(testCase.method, testCase.origin, testCase.req, entry); got != testCase.want {
			t.Errorf("CheckBusinessOrigin(%s, %v, %s) = %v, want %v", testCase.method, testCase.origin, testCase.req, got, testCase.want)
		}
	}

	if headers := CORSHeaders(http.MethodGet, []string{entry}, entry, entry, nil, nil); len(headers) != 0 {
		t.Fatalf("same-origin CORS headers = %v, want none", headers)
	}
	headers := CORSHeaders(http.MethodPost, []string{entry}, api, entry, nil, nil)
	if headers.Get("Access-Control-Allow-Origin") != entry || headers.Get("Vary") != "Origin" ||
		headers.Get("Access-Control-Allow-Credentials") != "" {
		t.Fatalf("cross-origin headers = %v, want the exact entry origin and no credentials", headers)
	}
	if headers := CORSHeaders(http.MethodPost, []string{api}, api, entry, nil, nil); len(headers) != 0 {
		t.Fatalf("forbidden CORS headers = %v, want none", headers)
	}

	request := httptest.NewRequest(http.MethodOptions, "https://api.example/x", nil)
	request.Header.Set("Origin", entry)
	request.Header.Set("Access-Control-Request-Method", "POST")
	request.Header.Set("Access-Control-Request-Headers", "Authorization, Content-Type")
	preflight, ok := PreflightForRequest(request, api, entry, []string{"GET", "POST"}, []string{"Authorization", "Content-Type"})
	if !ok || preflight.Get("Access-Control-Allow-Origin") != entry ||
		preflight.Get("Access-Control-Allow-Methods") != "POST" ||
		preflight.Get("Access-Control-Allow-Headers") != "Authorization, Content-Type" {
		t.Fatalf("preflight = (%v, %v)", preflight, ok)
	}
	request.Header.Set("Access-Control-Request-Headers", "X-Other")
	if _, ok := PreflightForRequest(request, api, entry, []string{"POST"}, []string{"Authorization"}); ok {
		t.Fatal("preflight allowed an undeclared request header")
	}

	recorder := httptest.NewRecorder()
	WriteOriginRejection(recorder, OriginAllowed, true, entry)
	if recorder.Code != http.StatusOK {
		t.Fatalf("allowed rejection wrote status %d", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	WriteOriginRejection(recorder, OriginMismatch, true, entry)
	if recorder.Code != http.StatusForbidden || recorder.Header().Get("Access-Control-Allow-Origin") != entry {
		t.Fatalf("rejection = %d %v, want 403 with the entry origin grant", recorder.Code, recorder.Header())
	}
}

func TestStatusSerializationRoundTrip(t *testing.T) {
	encoded, err := MarshalStatus("pod-1", "config-1", "3", "ready")
	if err != nil {
		t.Fatalf("MarshalStatus: %v", err)
	}
	status, err := ParseAssetStatus(encoded)
	if err != nil || status.PodUID != "pod-1" || status.Result != "ready" {
		t.Fatalf("ParseAssetStatus = (%+v, %v)", status, err)
	}
	if _, err := MarshalStatus("", "config", "1", "ready"); err == nil {
		t.Fatal("MarshalStatus accepted an empty Pod UID")
	}
	if _, err := MarshalStatus("pod", "config", "1", "other"); err == nil {
		t.Fatal("MarshalStatus accepted an unknown result")
	}
	if _, err := ParseAssetStatus([]byte(`{"podUID":"p","configUID":"c","configResourceVersion":"1","result":"other"}`)); err == nil {
		t.Fatal("ParseAssetStatus accepted an unknown result")
	}
}

func TestUpstreamTransportTrustsOnlyTheConfiguredCA(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	certificate := server.Certificate()
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw})

	transport, err := UpstreamTransport(server.URL, string(caPEM))
	if err != nil {
		t.Fatalf("UpstreamTransport: %v", err)
	}
	client := &http.Client{Transport: transport}
	response, err := client.Get(server.URL + AssetReadyPath)
	if err != nil {
		t.Fatalf("trusted request: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", response.StatusCode)
	}

	_, otherCA := testCA(t, "other-ca")
	untrusted, err := UpstreamTransport(server.URL, string(otherCA))
	if err != nil {
		t.Fatalf("UpstreamTransport other CA: %v", err)
	}
	if _, err := (&http.Client{Transport: untrusted}).Get(server.URL + AssetReadyPath); err == nil {
		t.Fatal("the transport trusted an unrelated CA")
	}
	if _, err := UpstreamTransport("https://assets.internal", "not a certificate"); err == nil {
		t.Fatal("UpstreamTransport accepted an invalid CA bundle")
	}
}

func TestSplitterContainerAndEnvInjection(t *testing.T) {
	podTemplate := func(annotation string, containers ...any) map[string]any {
		metadata := map[string]any{}
		if annotation != "" {
			metadata["annotations"] = map[string]any{SplitterPodAnnotation: annotation}
		}
		return map[string]any{
			"metadata": metadata,
			"spec":     map[string]any{"containers": containers},
		}
	}
	container := func(name string, httpPort, statusPort int) map[string]any {
		ports := make([]any, 0, 2)
		if httpPort > 0 {
			ports = append(ports, map[string]any{"name": AssetHTTPPortName, "containerPort": int64(httpPort)})
		}
		if statusPort > 0 {
			ports = append(ports, map[string]any{"name": AssetStatusPortName, "containerPort": int64(statusPort)})
		}
		return map[string]any{"name": name, "ports": ports}
	}

	template := podTemplate("app", container("app", 8080, 9090), container("sidecar", 8081, 9091))
	template["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["env"] = []any{
		map[string]any{"name": "KEEP", "value": "1"},
		map[string]any{"name": EnvAssetUpstream, "value": "https://stale.example"},
	}
	index, err := SplitterContainer(template)
	if err != nil || index != 0 {
		t.Fatalf("SplitterContainer = (%d, %v), want index 0", index, err)
	}
	if err := InjectSplitterEnv(template, SplitterValues{
		Upstream: "https://assets.internal:8443", UpstreamCA: "CA", ConfigUID: "cfg", ConfigVersion: "3",
	}); err != nil {
		t.Fatalf("InjectSplitterEnv: %v", err)
	}
	containers := template["spec"].(map[string]any)["containers"].([]any)
	appEnv := containers[0].(map[string]any)["env"].([]any)
	names := map[string]map[string]any{}
	for _, raw := range appEnv {
		entry := raw.(map[string]any)
		names[entry["name"].(string)] = entry
	}
	if names["KEEP"] == nil || len(names) != 6 {
		t.Fatalf("injected env names = %v, want the package env plus five managed values", names)
	}
	if names[EnvAssetUpstream]["value"] != "https://assets.internal:8443" ||
		names[EnvAssetUpstreamCA]["value"] != "CA" ||
		names[EnvAssetConfigUID]["value"] != "cfg" ||
		names[EnvAssetConfigVersion]["value"] != "3" {
		t.Fatalf("injected values = %v", names)
	}
	fieldRef := names[EnvAssetPodUID]["valueFrom"].(map[string]any)["fieldRef"].(map[string]any)
	if fieldRef["fieldPath"] != "metadata.uid" {
		t.Fatalf("Pod UID source = %v, want metadata.uid", fieldRef)
	}
	if sidecarEnv, _ := containers[1].(map[string]any)["env"].([]any); len(sidecarEnv) != 0 {
		t.Fatalf("the sidecar received splitter env %v", sidecarEnv)
	}
	if err := StripSplitterEnv(template); err != nil {
		t.Fatalf("StripSplitterEnv: %v", err)
	}
	after := containers[0].(map[string]any)["env"].([]any)
	if len(after) != 1 || after[0].(map[string]any)["name"] != "KEEP" {
		t.Fatalf("env after StripSplitterEnv = %v, want only KEEP", after)
	}

	invalid := map[string]map[string]any{
		"missing annotation": podTemplate("", container("app", 8080, 9090)),
		"unknown container":  podTemplate("missing", container("app", 8080, 9090)),
		"missing http port":  podTemplate("app", container("app", 0, 9090)),
		"missing status":     podTemplate("app", container("app", 8080, 0)),
		"shared port":        podTemplate("app", container("app", 8080, 8080)),
	}
	for name, value := range invalid {
		if _, err := SplitterContainer(value); err == nil {
			t.Errorf("%s: SplitterContainer accepted an invalid assembly", name)
		}
	}
}

func TestObservedGRVAndIngressClassParameters(t *testing.T) {
	if got := observedGVR("networking.k8s.io/v1", "IngressClass"); got.Resource != "ingressclasses" || got.Group != "networking.k8s.io" {
		t.Fatalf("observedGVR = %+v, want networking.k8s.io/v1 ingressclasses", got)
	}
	if got := observedGVR("apps/v1", "Deployment"); got.Resource != "deployments" {
		t.Fatalf("observedGVR Deployment = %+v", got)
	}
	if group, version := splitAPIVersion("v1"); group != "" || version != "v1" {
		t.Fatalf("splitAPIVersion(v1) = (%q, %q)", group, version)
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"parameters": map[string]any{
			"apiGroup": "k8s.example.test", "kind": "ControllerConfig", "namespace": "ingress", "name": "cfg",
		}},
	}}
	ref := ingressClassParameters(object)
	if ref == nil || ref.APIVersion != "k8s.example.test/v1" || ref.Kind != "ControllerConfig" ||
		ref.Namespace != "ingress" || ref.Name != "cfg" {
		t.Fatalf("ingressClassParameters = %+v", ref)
	}
	core := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"parameters": map[string]any{"kind": "ConfigMap", "name": "cfg"}},
	}}
	if coreRef := ingressClassParameters(core); coreRef == nil || coreRef.APIVersion != "v1" {
		t.Fatalf("core parameters = %+v, want v1", coreRef)
	}
	if ingressClassParameters(&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}) != nil {
		t.Fatal("parameters were invented for a class without any")
	}
}
