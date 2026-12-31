package windowverification

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/windowrouting"
)

// Handler answers the private per-request window token check (KOSD-C-131). It
// verifies the caller's certificate against the installation registration, the
// registration against the current activation, and the presented token against
// the control plane's authoritative token table.
type Handler struct {
	// Bindings reports the installation's current registrations; required.
	Bindings BindingSource
	// Claims reports the current activation claims; required.
	Claims ClaimSource
	// Tokens is the authoritative window token table; required.
	Tokens apptoken.Verifier
	// Log records refusals without tokens or digests; nil discards them.
	Log *slog.Logger
}

// maxBodyBytes bounds the request body: a valid check carries none.
const maxBodyBytes = 1

// ServeHTTP implements the private entry.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	log := h.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if r.URL.Path != Path {
		http.NotFound(w, r)
		return
	}
	peer := peerCertificate(r)
	if peer == nil {
		h.refuse(w, log, http.StatusForbidden, CodeForbidden, "no verified client certificate")
		return
	}
	if h.Bindings == nil || h.Tokens == nil || h.Claims == nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeServiceUnavailable, "window verification is not assembled")
		return
	}
	bindings, err := h.Bindings.Bindings(r.Context())
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeServiceUnavailable, "read the installation registrations")
		return
	}
	binding, found := matchBinding(bindings, peer)
	if !found {
		h.refuse(w, log, http.StatusForbidden, CodeForbidden, "the certificate has no effective approval")
		return
	}
	claims, err := h.Claims.Claims(r.Context())
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeServiceUnavailable, "read the current activation")
		return
	}
	if !claimMatches(claims, binding) {
		h.refuse(w, log, http.StatusForbidden, CodeForbidden, "the approval does not match the current activation")
		return
	}
	token, ok := requestToken(r)
	if !ok {
		h.refuse(w, log, http.StatusBadRequest, CodeRequestInvalid, "the request shape does not match the private check")
		return
	}
	verified, err := h.Tokens.Verify(r.Context(), token)
	if err != nil {
		if errors.Is(err, apptoken.ErrInvalid) {
			h.refuse(w, log, http.StatusUnauthorized, CodeUnauthenticated, "the token is not valid for this scope")
			return
		}
		h.refuse(w, log, http.StatusServiceUnavailable, CodeServiceUnavailable, "the token state cannot be determined")
		return
	}
	// The registered scope is only the bound SystemComponent UID and App.id; a
	// token from another installation or application is refused exactly like an
	// unknown token (KOSD-C-131).
	if verified.AppID != binding.AppID || verified.Instance != binding.SystemComponentUID {
		h.refuse(w, log, http.StatusUnauthorized, CodeUnauthenticated, "the token is not valid for this scope")
		return
	}
	if verified.Account == "" || verified.WindowID == "" {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeServiceUnavailable, "the token binding is incomplete")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(struct {
		Account  string `json:"account"`
		WindowID string `json:"windowId"`
	}{Account: verified.Account, WindowID: verified.WindowID})
}

// matchBinding finds the enabled registration owning one presented certificate.
func matchBinding(bindings []Binding, peer *x509.Certificate) (Binding, bool) {
	fingerprint := sha256.Sum256(peer.Raw)
	encoded := hex.EncodeToString(fingerprint[:])
	for _, binding := range bindings {
		if binding.Enabled && binding.CertificateSHA256 == encoded {
			return binding, true
		}
	}
	return Binding{}, false
}

// claimMatches checks that the registration still names the currently active
// origin binding of its component and application.
func claimMatches(claims map[string]Claim, binding Binding) bool {
	for _, claim := range claims {
		if claim.ComponentUID != binding.SystemComponentUID || claim.AppID != binding.AppID {
			continue
		}
		if claim.State != "active" || claim.PackageDigest != binding.PackageDigest {
			return false
		}
		return claim.Binding != nil && claim.Binding.ApplicationUID == binding.ApplicationUID
	}
	return false
}

// requestToken checks the exact request shape C-131 fixes for a valid caller:
// one POST, no query, no body and one strictly formed Bearer value.
func requestToken(r *http.Request) (string, bool) {
	if r.Method != http.MethodPost || r.URL.RawQuery != "" {
		return "", false
	}
	if r.ContentLength > 0 {
		return "", false
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil || len(raw) > 0 {
		return "", false
	}
	return windowrouting.ParseBearer(r.Header.Values("Authorization"))
}

// peerCertificate returns the verified client certificate, or nil when the
// connection is not mutually authenticated.
func peerCertificate(r *http.Request) *x509.Certificate {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || len(r.TLS.VerifiedChains) == 0 {
		return nil
	}
	return r.TLS.PeerCertificates[0]
}

// refuse answers one code with its status and records the refusal without the
// requested token or digest.
func (h *Handler) refuse(w http.ResponseWriter, log *slog.Logger, status int, code, reason string) {
	log.Warn("window verification refused", "status", status, "code", code, "reason", reason)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorBody{Code: code})
}

// ServerOptions assembles the private listener (KOSD-C-131).
type ServerOptions struct {
	Address      string
	Handler      http.Handler
	CertFile     string
	KeyFile      string
	ClientCAFile string
	Log          *slog.Logger
}

// Serve runs the private mutual-TLS listener until ctx ends. A client
// certificate the installation did not sign is refused during the handshake,
// so the request never reaches an HTTP handler (KOSD-C-131).
func Serve(ctx context.Context, options ServerOptions) error {
	log := options.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	certificate, err := tls.LoadX509KeyPair(options.CertFile, options.KeyFile)
	if err != nil {
		return fmt.Errorf("load the window-verification serving certificate: %w", err)
	}
	pem, err := os.ReadFile(options.ClientCAFile)
	if err != nil {
		return fmt.Errorf("read the window-verification client CA: %w", err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(pem) {
		return errors.New("the window-verification client CA carries no usable certificate")
	}
	server := &http.Server{
		Addr:    options.Address,
		Handler: options.Handler,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{certificate},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clientCAs,
			MinVersion:   tls.VersionTLS12,
		},
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	log.Info("window verification listening", "address", options.Address)
	if err := server.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
