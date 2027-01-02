package credential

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
)

// Handler serves the private single-use credential entry (KOSD-C-112 to
// KOSD-C-114). It answers only a mutually authenticated, installation-approved
// backend, refuses everything else with a code and no configuration.
type Handler struct {
	// Bindings reports the installation's current approvals.
	Bindings BindingSource
	// Channels resolves the channel and its stored credential.
	Channels ChannelSource
	// Ledger records issued attempts.
	Ledger Ledger
	// Now overrides the clock; nil reads the clock at request time.
	Now func() time.Time
	// Log records refusals without credentials; nil discards them.
	Log *slog.Logger
}

// maxRequestBytes bounds one request body; the body is four short strings.
const maxRequestBytes = 4 << 10

// ServeHTTP implements the private entry.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != Path {
		http.NotFound(w, r)
		return
	}
	log := h.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	peer := peerCertificate(r)
	if peer == nil {
		h.refuse(w, log, http.StatusForbidden, CodeForbidden, "no verified client certificate")
		return
	}
	binding, found, err := h.binding(r.Context(), peer)
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "read the installation bindings")
		return
	}
	if !found {
		h.refuse(w, log, http.StatusForbidden, CodeForbidden, "the certificate has no effective approval")
		return
	}
	request, ok := decodeRequest(r.Body)
	if !ok {
		h.refuse(w, log, http.StatusBadRequest, CodeRequestInvalid, "the request fields are not four non-empty strings")
		return
	}
	owner, ok := h.Ledger.AttemptOwner(binding)
	if !ok {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "the binding carries no attempt identity")
		return
	}
	now := time.Now
	if h.Now != nil {
		now = h.Now
	}
	// A failed read of the channel or credential must not consume the attempt,
	// so the ledger is only written once the answer is ready (KOSD-C-140
	// external credentials). A verifiably consumed attempt still answers closed
	// before any record is read.
	consumed, err := h.Ledger.Consumed(r.Context(), owner, request.AttemptID)
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "read the attempt ledger")
		return
	}
	if consumed {
		h.refuse(w, log, http.StatusConflict, CodeAttemptClosed, "the attempt was already issued")
		return
	}
	channel, err := h.Channels.Channel(r.Context(), request.ChannelUID)
	if errors.Is(err, ErrChannelNotFound) {
		h.refuse(w, log, http.StatusConflict, CodeChannelNotDeliverable, "the channel is not deliverable")
		return
	}
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "resolve the channel")
		return
	}
	// A channel belongs to the installation that stores it. The control plane
	// serves one installation, so a channel without the annotation is this
	// installation's; a channel stamped with another instance is not
	// deliverable (KOSD-C-112).
	if channel.Install != "" && channel.Install != binding.Install {
		h.refuse(w, log, http.StatusConflict, CodeChannelNotDeliverable, "the channel belongs to another installation")
		return
	}
	if channel.Revision < 0 || channel.ConfigVersion != request.ConfigVersion || channel.Destination != request.Destination {
		h.refuse(w, log, http.StatusConflict, CodeTargetMismatch, "the request does not match the channel")
		return
	}
	credential, storedRevision, exists, err := h.Channels.Stored(r.Context(), channel.Name)
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "read the stored credential")
		return
	}
	if storedRevision != channel.Revision {
		h.refuse(w, log, http.StatusConflict, CodeTargetMismatch, "the projected credential revision does not match the store")
		return
	}
	if !exists || credential == "" {
		h.refuse(w, log, http.StatusUnprocessableEntity, CodeCredentialMissing, "the channel credential is not set")
		return
	}
	token, present, err := normalizeStoredCredential(credential)
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "read the channel credential")
		return
	}
	if !present {
		h.refuse(w, log, http.StatusUnprocessableEntity, CodeCredentialMissing, "the channel credential is not set")
		return
	}
	credentialPayload, err := json.Marshal(struct {
		BearerToken string `json:"bearerToken"`
	}{BearerToken: token})
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "encode the channel credential")
		return
	}
	// The expiry is the issuance window, not the request start: all reads are
	// done before the clock is sampled, and the same instant is written to the
	// ledger and the answer (KOSD-C-114).
	expiresAt := now().UTC().Truncate(time.Second).Add(CredentialTTL)
	body, err := json.Marshal(Response{
		AttemptID:     request.AttemptID,
		ChannelUID:    request.ChannelUID,
		ConfigVersion: request.ConfigVersion,
		Destination:   request.Destination,
		ExpiresAt:     expiresAt.UTC().Format(time.RFC3339),
		Credential:    credentialPayload,
	})
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "encode the answer")
		return
	}
	issued, err := h.Ledger.Claim(r.Context(), owner, request.AttemptID, expiresAt)
	if err != nil {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "record the attempt")
		return
	}
	if !issued {
		h.refuse(w, log, http.StatusConflict, CodeAttemptClosed, "the attempt was already issued")
		return
	}
	if !now().Before(expiresAt) {
		h.refuse(w, log, http.StatusServiceUnavailable, CodeUseUnavailable, "the credential window closed before issuance")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// binding finds the enabled approval whose certificate this connection
// presented. The control plane re-reads it on every request instead of trusting
// the established connection (KOSD-C-113).
func (h *Handler) binding(ctx context.Context, peer *x509.Certificate) (Binding, bool, error) {
	bindings, err := h.Bindings.Bindings(ctx)
	if err != nil {
		return Binding{}, false, err
	}
	fingerprint := sha256.Sum256(peer.Raw)
	encoded := hex.EncodeToString(fingerprint[:])
	for _, binding := range bindings {
		if binding.Enabled && binding.Controller == ControllerDelivery && binding.CertificateSHA256 == encoded {
			return binding, true, nil
		}
	}
	return Binding{}, false, nil
}

// refuse answers one code with its status and records it without the request.
func (h *Handler) refuse(w http.ResponseWriter, log *slog.Logger, status int, code, reason string) {
	log.Warn("credential delivery refused", "status", status, "code", code, "reason", reason)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorBody{Code: code})
}

// peerCertificate returns the verified client certificate, or nil when the
// connection is not mutually authenticated.
func peerCertificate(r *http.Request) *x509.Certificate {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || len(r.TLS.VerifiedChains) == 0 {
		return nil
	}
	return r.TLS.PeerCertificates[0]
}

// decodeRequest reads the four-field body and rejects anything else.
func decodeRequest(body io.ReadCloser) (Request, bool) {
	defer body.Close()
	decoder := json.NewDecoder(io.LimitReader(body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	var request Request
	if err := decoder.Decode(&request); err != nil {
		return Request{}, false
	}
	if request.AttemptID == "" || request.ChannelUID == "" ||
		request.ConfigVersion == "" || request.Destination == "" {
		return Request{}, false
	}
	return request, true
}

// ServerOptions assembles the private listener (KOSD-C-112, KOSD-C-113).
type ServerOptions struct {
	// Address is the listen address.
	Address string
	// Handler is the private entry.
	Handler http.Handler
	// CertFile and KeyFile are the control plane's serving certificate.
	CertFile string
	// KeyFile is the serving key.
	KeyFile string
	// ClientCAFile is the PEM bundle signing approved backend certificates.
	ClientCAFile string
	// Log records start and stop; nil discards them.
	Log *slog.Logger
}

// Serve runs the private mutual-TLS listener until ctx ends. A client
// certificate the installation did not sign is refused during the handshake, so
// the request never reaches an HTTP handler (KOSD-C-114).
func Serve(ctx context.Context, options ServerOptions) error {
	log := options.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	certificate, err := tls.LoadX509KeyPair(options.CertFile, options.KeyFile)
	if err != nil {
		return fmt.Errorf("load the credential serving certificate: %w", err)
	}
	pem, err := os.ReadFile(options.ClientCAFile)
	if err != nil {
		return fmt.Errorf("read the credential client CA: %w", err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(pem) {
		return errors.New("the credential client CA carries no usable certificate")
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
	log.Info("credential delivery listening", "address", options.Address)
	if err := server.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
