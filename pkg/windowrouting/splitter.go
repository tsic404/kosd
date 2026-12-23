package windowrouting

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

// PathClass is the single ownership a public application path resolves to.
type PathClass int

const (
	// PathBackend is the application's own backend.
	PathBackend PathClass = iota
	// PathAsset is the reserved /app-assets subtree served by the BFF.
	PathAsset
)

// ClassifyPath applies the KOSD-C-130 raw-path rules before any rewrite. The
// returned class is the decoded first segment's exact match; ok is false when
// the path must be rejected with 400 and sent to neither upstream.
func ClassifyPath(rawPath string) (class PathClass, ok bool) {
	if rawPath == "" || rawPath[0] != '/' {
		return PathBackend, false
	}
	// Require a single leading slash: a second slash is an empty middle segment.
	if strings.HasPrefix(rawPath, "//") {
		return PathBackend, false
	}
	rest := rawPath[1:]
	var segments []string
	if rest == "" {
		segments = nil
	} else {
		segments = strings.Split(rest, "/")
	}
	decoded := make([]string, len(segments))
	for index, segment := range segments {
		if segment == "" {
			// Only the final trailing empty segment is allowed.
			if index != len(segments)-1 {
				return PathBackend, false
			}
			decoded[index] = ""
			continue
		}
		value, valid := decodeSegmentOnce(segment)
		if !valid {
			return PathBackend, false
		}
		decoded[index] = value
	}
	if len(decoded) > 0 && decoded[0] == "app-assets" {
		return PathAsset, true
	}
	return PathBackend, true
}

// decodeSegmentOnce decodes %HH escapes exactly once and rejects every shape
// KOSD-C-130 forbids: bad escapes, invalid UTF-8, control characters,
// backslash, a decoded slash or percent, and whole-segment dot segments.
func decodeSegmentOnce(segment string) (string, bool) {
	decoded := make([]byte, 0, len(segment))
	for index := 0; index < len(segment); index++ {
		character := segment[index]
		if character == '%' {
			if index+2 >= len(segment) {
				return "", false
			}
			high, okHigh := hexValue(segment[index+1])
			low, okLow := hexValue(segment[index+2])
			if !okHigh || !okLow {
				return "", false
			}
			decoded = append(decoded, high<<4|low)
			index += 2
			continue
		}
		decoded = append(decoded, character)
	}
	if !utf8.Valid(decoded) {
		return "", false
	}
	value := string(decoded)
	if value == "." || value == ".." {
		return "", false
	}
	if strings.ContainsAny(value, "/\\%") {
		return "", false
	}
	for _, runeValue := range value {
		if runeValue < 0x20 || runeValue == 0x7f {
			return "", false
		}
	}
	return value, true
}

func hexValue(character byte) (byte, bool) {
	switch {
	case character >= '0' && character <= '9':
		return character - '0', true
	case character >= 'a' && character <= 'f':
		return character - 'a' + 10, true
	case character >= 'A' && character <= 'F':
		return character - 'A' + 10, true
	default:
		return 0, false
	}
}

// SplitterConfig is the snapshot one splitter instance loads from its injected
// environment. Valid is false when any required value is missing or malformed;
// an unbound splitter still serves the business branch and refuses asset
// requests with 503.
type SplitterConfig struct {
	Valid      bool
	Reason     string
	Upstream   string
	UpstreamCA string
	Roots      []*x509.Certificate
	ConfigUID  string
	Version    string
	PodUID     string
}

// LoadSplitterConfig reads the five injected values from a getenv function.
// Injection is the deployment's only source: package defaults or application
// config cannot supply these values (KOSD-C-130).
func LoadSplitterConfig(getenv func(string) string) SplitterConfig {
	config := SplitterConfig{
		Upstream:   getenv(EnvAssetUpstream),
		UpstreamCA: getenv(EnvAssetUpstreamCA),
		ConfigUID:  getenv(EnvAssetConfigUID),
		Version:    getenv(EnvAssetConfigVersion),
		PodUID:     getenv(EnvAssetPodUID),
	}
	if config.Upstream == "" || config.UpstreamCA == "" || config.ConfigUID == "" ||
		config.Version == "" || config.PodUID == "" {
		config.Reason = "splitter configuration is incomplete"
		return config
	}
	if _, err := validateUpstreamOrigin(config.Upstream); err != nil {
		config.Reason = "asset upstream is invalid"
		return config
	}
	roots, err := parseUpstreamCA(config.UpstreamCA)
	if err != nil {
		config.Reason = "asset upstream CA is invalid"
		return config
	}
	config.Roots = roots
	config.Valid = true
	return config
}

// Splitter serves the public application path split and the private readiness
// handler. It is the KOSD-C-130 reference implementation the package splitter
// follows; the control plane only injects configuration and observes it.
type Splitter struct {
	Config         SplitterConfig
	Backend        http.Handler
	AssetTransport http.RoundTripper
	ProbeClient    *http.Client
	Now            func() time.Time
}

// NewSplitter builds a splitter for one loaded snapshot. Backend receives the
// non-asset branch; nil makes that branch return 503.
func NewSplitter(config SplitterConfig, backend http.Handler) (*Splitter, error) {
	splitter := &Splitter{Config: config, Backend: backend, Now: time.Now}
	if config.Valid {
		transport, err := UpstreamTransport(config.Upstream, config.UpstreamCA)
		if err != nil {
			return nil, err
		}
		splitter.AssetTransport = transport
		splitter.ProbeClient = &http.Client{Transport: transport, Timeout: 5 * time.Second}
	}
	return splitter, nil
}

// UpstreamTransport builds a TLS client that trusts only the configured CA
// bundle and verifies the peer against the configured DNS name.
func UpstreamTransport(upstream, caPEM string) (*http.Transport, error) {
	parsed, err := url.Parse(upstream)
	if err != nil {
		return nil, err
	}
	roots, err := parseUpstreamCA(caPEM)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	for _, certificate := range roots {
		pool.AddCert(certificate)
	}
	return &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout: 5 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
			ServerName: parsed.Hostname(),
		},
	}, nil
}

// PublicHandler serves the public application path. Raw paths are judged before
// any rewrite; an invalid path returns 400 and reaches neither upstream.
func (s *Splitter) PublicHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawPath := rawPathOf(r)
		class, ok := ClassifyPath(rawPath)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if class == PathAsset {
			s.serveAsset(w, r, rawPath)
			return
		}
		s.serveBackend(w, r, rawPath)
	})
}

func rawPathOf(r *http.Request) string {
	target := r.RequestURI
	if target == "" {
		if r.URL.RawPath != "" {
			return r.URL.RawPath
		}
		return r.URL.EscapedPath()
	}
	if index := strings.IndexByte(target, '?'); index >= 0 {
		return target[:index]
	}
	return target
}

func (s *Splitter) serveAsset(w http.ResponseWriter, r *http.Request, rawPath string) {
	if !s.Config.Valid || s.AssetTransport == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	upstream, err := url.Parse(s.Config.Upstream)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	decodedPath, err := url.PathUnescape(rawPath)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	target := &url.URL{
		Scheme:   upstream.Scheme,
		Host:     upstream.Host,
		Path:     decodedPath,
		RawPath:  rawPath,
		RawQuery: r.URL.RawQuery,
	}
	outgoing, err := http.NewRequestWithContext(r.Context(), r.Method, target.String(), r.Body)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// Preserve the public application authority, path, query and asset
	// credential; never forward the console session or app bearer.
	outgoing.Host = r.Host
	outgoing.Header = r.Header.Clone()
	outgoing.Header.Del("Authorization")
	outgoing.ContentLength = r.ContentLength
	response, err := s.AssetTransport.RoundTrip(outgoing)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer response.Body.Close()
	for key, values := range response.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(response.StatusCode)
	_, _ = io.Copy(w, response.Body)
}

func (s *Splitter) serveBackend(w http.ResponseWriter, r *http.Request, rawPath string) {
	if s.Backend == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	copied := r.Clone(r.Context())
	copied.URL = &url.URL{Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery}
	if r.URL.RawPath == "" {
		if decoded, err := url.PathUnescape(rawPath); err == nil {
			copied.URL.Path = decoded
		}
	}
	// The business branch never sees the asset credential cookie; it keeps the
	// method, path, body, Authorization and Origin untouched.
	copied.Header = r.Header.Clone()
	copied.Header.Del("Cookie")
	s.Backend.ServeHTTP(w, copied)
}

// StatusHandler answers the private readiness endpoint (KOSD-C-130). It is
// mounted only on the asset-status container port and is never exposed through
// a Service or Ingress.
func (s *Splitter) StatusHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+AssetStatusPath, func(w http.ResponseWriter, r *http.Request) {
		if !s.Config.Valid {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		result := "unavailable"
		if s.probeReady(r.Context()) {
			result = "ready"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"podUID":                s.Config.PodUID,
			"configUID":             s.Config.ConfigUID,
			"configResourceVersion": s.Config.Version,
			"result":                result,
		})
	})
	return mux
}

func (s *Splitter) probeReady(ctx context.Context) bool {
	if s.ProbeClient == nil {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(probeCtx, http.MethodGet, strings.TrimSuffix(s.Config.Upstream, "/")+AssetReadyPath, nil)
	if err != nil {
		return false
	}
	response, err := s.ProbeClient.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode == http.StatusNoContent
}

// ParseBearer applies the single-valued RFC 6750 token shape KOSD-C-130 fixes
// before any verification call. It never decodes the token.
func ParseBearer(values []string) (string, bool) {
	if len(values) != 1 {
		return "", false
	}
	value := values[0]
	if len(value) < 7 || !strings.EqualFold(value[:6], "Bearer") {
		return "", false
	}
	index := 6
	spaces := 0
	for index < len(value) && value[index] == ' ' {
		index++
		spaces++
	}
	if spaces == 0 {
		return "", false
	}
	token := value[index:]
	if token == "" {
		return "", false
	}
	body := strings.TrimRight(token, "=")
	if body == "" {
		return "", false
	}
	for _, character := range body {
		if !bearerTokenCharacter(character) {
			return "", false
		}
	}
	return token, true
}

func bearerTokenCharacter(character rune) bool {
	switch {
	case character >= 'a' && character <= 'z',
		character >= 'A' && character <= 'Z',
		character >= '0' && character <= '9':
		return true
	case strings.ContainsRune("-._~+/", character):
		return true
	default:
		return false
	}
}

// OriginRejection explains a source check before any credential lookup.
type OriginRejection int

const (
	OriginAllowed OriginRejection = iota
	OriginMissing
	OriginNull
	OriginMismatch
)

// CheckBusinessOrigin applies KOSD-C-130's source order: a business request is
// judged by Origin before its Bearer and authorization. A same-origin request
// may omit Origin only for GET and HEAD; a cross-origin request must present
// the application's exact entry origin for every method. No request receives a
// CORS grant from a same-origin check.
func CheckBusinessOrigin(method string, originHeader []string, requestOrigin, entryOrigin string) OriginRejection {
	method = strings.ToUpper(method)
	origin := ""
	if len(originHeader) > 0 {
		origin = originHeader[0]
	}
	normalizedRequest, err := CanonicalOrigin(requestOrigin)
	if err != nil {
		return OriginMismatch
	}
	normalizedEntry, err := CanonicalOrigin(entryOrigin)
	if err != nil {
		return OriginMismatch
	}
	if normalizedRequest == normalizedEntry {
		if len(originHeader) == 0 || origin == "" {
			if method == http.MethodGet || method == http.MethodHead {
				return OriginAllowed
			}
			return OriginMissing
		}
		if origin == "null" {
			return OriginNull
		}
		normalized, err := CanonicalOrigin(origin)
		if err != nil || normalized != normalizedEntry {
			return OriginMismatch
		}
		return OriginAllowed
	}
	if len(originHeader) == 0 || origin == "" {
		return OriginMissing
	}
	if origin == "null" {
		return OriginNull
	}
	normalized, err := CanonicalOrigin(origin)
	if err != nil || normalized != normalizedEntry {
		return OriginMismatch
	}
	return OriginAllowed
}

// CORSHeaders returns the exact CORS grant for one allowed cross-origin
// business response. A same-origin request and a forbidden request receive no
// grant; credentials are never allowed.
func CORSHeaders(method string, originHeader []string, requestOrigin, entryOrigin string, allowedMethods, allowedHeaders []string) http.Header {
	headers := http.Header{}
	if CheckBusinessOrigin(method, originHeader, requestOrigin, entryOrigin) != OriginAllowed {
		return headers
	}
	normalizedRequest, _ := CanonicalOrigin(requestOrigin)
	normalizedEntry, _ := CanonicalOrigin(entryOrigin)
	if normalizedRequest == normalizedEntry {
		return headers
	}
	headers.Set("Access-Control-Allow-Origin", normalizedEntry)
	headers.Set("Vary", "Origin")
	return headers
}

// PreflightForRequest evaluates the Access-Control-Request-Method and
// Access-Control-Request-Headers of one preflight request.
func PreflightForRequest(r *http.Request, requestOrigin, entryOrigin string, allowedMethods, allowedHeaders []string) (http.Header, bool) {
	if r.Method != http.MethodOptions {
		return nil, false
	}
	origins := r.Header.Values("Origin")
	if len(origins) != 1 {
		return nil, false
	}
	normalizedOrigin, err := CanonicalOrigin(origins[0])
	if err != nil {
		return nil, false
	}
	normalizedEntry, err := CanonicalOrigin(entryOrigin)
	if err != nil || normalizedOrigin != normalizedEntry {
		return nil, false
	}
	normalizedRequest, err := CanonicalOrigin(requestOrigin)
	if err != nil || normalizedRequest == normalizedEntry {
		return nil, false
	}
	requestedMethod := strings.ToUpper(strings.TrimSpace(r.Header.Get("Access-Control-Request-Method")))
	if requestedMethod == "" || requestedMethod == http.MethodOptions || !containsString(allowedMethods, requestedMethod) {
		return nil, false
	}
	requestedHeaders := splitHeaderList(r.Header.Get("Access-Control-Request-Headers"))
	for _, header := range requestedHeaders {
		if !containsFold(allowedHeaders, header) {
			return nil, false
		}
	}
	headers := http.Header{}
	headers.Set("Access-Control-Allow-Origin", normalizedEntry)
	headers.Set("Access-Control-Allow-Methods", requestedMethod)
	if len(requestedHeaders) > 0 {
		headers.Set("Access-Control-Allow-Headers", strings.Join(requestedHeaders, ", "))
	}
	headers.Set("Vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
	return headers, true
}

func splitHeaderList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	headers := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			headers = append(headers, trimmed)
		}
	}
	return headers
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func containsFold(values []string, want string) bool {
	for _, value := range values {
		if strings.EqualFold(value, want) {
			return true
		}
	}
	return false
}

// WriteOriginRejection writes the 403 C-130 requires for a missing, null or
// mismatched origin before any credential or business work.
func WriteOriginRejection(w http.ResponseWriter, rejection OriginRejection, crossOriginAllowed bool, entryOrigin string) {
	if rejection == OriginAllowed {
		return
	}
	if crossOriginAllowed && entryOrigin != "" {
		w.Header().Set("Access-Control-Allow-Origin", entryOrigin)
		w.Header().Set("Vary", "Origin")
	}
	w.WriteHeader(http.StatusForbidden)
}

// ErrInvalidPath is the sentinel for a rejected raw path.
var ErrInvalidPath = errors.New("windowrouting: invalid raw path")

// MarshalStatus renders one readiness report. All four fields are required
// strings; no CA, credential or session data is included.
func MarshalStatus(podUID, configUID, configVersion, result string) ([]byte, error) {
	if podUID == "" || configUID == "" || configVersion == "" || (result != "ready" && result != "unavailable") {
		return nil, fmt.Errorf("windowrouting: incomplete status report")
	}
	return json.Marshal(map[string]string{
		"podUID":                podUID,
		"configUID":             configUID,
		"configResourceVersion": configVersion,
		"result":                result,
	})
}

// AssetStatus is one parsed readiness report.
type AssetStatus struct {
	PodUID                string `json:"podUID"`
	ConfigUID             string `json:"configUID"`
	ConfigResourceVersion string `json:"configResourceVersion"`
	Result                string `json:"result"`
}

// ParseAssetStatus validates the four exact fields of a readiness report.
func ParseAssetStatus(raw []byte) (AssetStatus, error) {
	var status AssetStatus
	if err := json.Unmarshal(raw, &status); err != nil {
		return AssetStatus{}, err
	}
	if status.PodUID == "" || status.ConfigUID == "" || status.ConfigResourceVersion == "" ||
		(status.Result != "ready" && status.Result != "unavailable") {
		return AssetStatus{}, fmt.Errorf("windowrouting: invalid asset status report")
	}
	return status, nil
}
