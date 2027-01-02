package credential

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func peerRequestForCertificate(t *testing.T, raw []byte, body string) *http.Request {
	t.Helper()
	request := peerRequest(t, body)
	peer := &x509.Certificate{Raw: raw}
	request.TLS = &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{peer},
		VerifiedChains:   [][]*x509.Certificate{{peer}},
	}
	return request
}

func bindingsForCertificate(raw []byte, activationUID string) stubBindings {
	fingerprint := sha256.Sum256(raw)
	return stubBindings{bindings: []Binding{{
		Install:           "install-1",
		ActivationUID:     activationUID,
		Controller:        ControllerDelivery,
		CertificateSHA256: hex.EncodeToString(fingerprint[:]),
		Enabled:           true,
	}}}
}

// TestExternalCredentialEntry__keepsOneActivationClosedAcrossRenewalRestartAndExpiry
// pins the external attempt ledger's activation lifecycle at the entry: a
// renewed certificate keeps the same activation, a restarted process still
// refuses the old attempt id at its original expiry, and only a new enablement
// may use that id again (KOSD-C-140 external credentials).
func TestExternalCredentialEntry__keepsOneActivationClosedAcrossRenewalRestartAndExpiry(t *testing.T) {
	cluster, dir, credentials := newExternalTestStore(t)
	channels := externalEntryChannel(t, credentials)
	const activationOne = "123e4567-e89b-42d3-a456-426614174010"
	const activationTwo = "123e4567-e89b-42d3-a456-426614174011"
	initialCertificate := []byte("activation-one-initial-certificate")
	renewedCertificate := []byte("activation-one-renewed-certificate")
	nextCertificate := []byte("activation-two-certificate")
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	first := &Handler{
		Bindings: bindingsForCertificate(initialCertificate, activationOne),
		Channels: channels,
		Ledger:   credentials.Ledger(),
		Now:      func() time.Time { return now },
	}
	deliveredRecorder := httptest.NewRecorder()
	first.ServeHTTP(deliveredRecorder, peerRequestForCertificate(t, initialCertificate, matchingRequest()))
	if deliveredRecorder.Code != http.StatusOK {
		t.Fatalf("initial issuance = %d (%s), want 200", deliveredRecorder.Code, deliveredRecorder.Body.String())
	}
	var delivered Response
	if err := json.Unmarshal(deliveredRecorder.Body.Bytes(), &delivered); err != nil {
		t.Fatalf("decode initial issuance: %v", err)
	}
	if delivered.ExpiresAt != "2026-12-07T12:00:30Z" {
		t.Fatalf("expiresAt = %q, want the issuance clock plus the credential TTL", delivered.ExpiresAt)
	}
	readAttempts := func() map[string]string {
		t.Helper()
		var attempts map[string]string
		if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
			t.Fatalf("decode attempt ledger: %v", err)
		}
		return attempts
	}
	attempts := readAttempts()
	if attempts[activationOne+"/attempt-1"] != delivered.ExpiresAt {
		t.Fatalf("ledger value = %q, want the issuance expiry %q", attempts[activationOne+"/attempt-1"], delivered.ExpiresAt)
	}

	// The same enablement renews its client certificate; the old attempt id
	// stays closed because the ledger is keyed by the activation, not the cert.
	renewed := &Handler{
		Bindings: bindingsForCertificate(renewedCertificate, activationOne),
		Channels: channels,
		Ledger:   credentials.Ledger(),
		Now:      func() time.Time { return now },
	}
	replay := httptest.NewRecorder()
	renewed.ServeHTTP(replay, peerRequestForCertificate(t, renewedCertificate, matchingRequest()))
	if replay.Code != http.StatusConflict || !strings.Contains(replay.Body.String(), CodeAttemptClosed) {
		t.Fatalf("replay after certificate renewal = %d (%s), want 409 %s", replay.Code, replay.Body.String(), CodeAttemptClosed)
	}
	if strings.Contains(replay.Body.String(), "bearerToken") || strings.Contains(replay.Body.String(), "current") {
		t.Fatalf("replay after certificate renewal leaked credential data: %s", replay.Body.String())
	}

	// A restarted process reads the same ledger. At the original expiry it must
	// still refuse the old attempt instead of pruning it back to unused.
	expiresAt, err := time.Parse(time.RFC3339, delivered.ExpiresAt)
	if err != nil {
		t.Fatalf("parse issuance expiry: %v", err)
	}
	now = expiresAt
	restartedCredentials := NewExternalCredentials(dir)
	restarted := &Handler{
		Bindings: bindingsForCertificate(renewedCertificate, activationOne),
		Channels: channels,
		Ledger:   restartedCredentials.Ledger(),
		Now:      func() time.Time { return now },
	}
	afterRestart := httptest.NewRecorder()
	restarted.ServeHTTP(afterRestart, peerRequestForCertificate(t, renewedCertificate, matchingRequest()))
	if afterRestart.Code != http.StatusConflict || !strings.Contains(afterRestart.Body.String(), CodeAttemptClosed) {
		t.Fatalf("replay after restart at expiry = %d (%s), want 409 %s", afterRestart.Code, afterRestart.Body.String(), CodeAttemptClosed)
	}
	if strings.Contains(afterRestart.Body.String(), "bearerToken") || strings.Contains(afterRestart.Body.String(), "current") {
		t.Fatalf("replay after restart leaked credential data: %s", afterRestart.Body.String())
	}

	// A new enablement has a new activation identity, so the same attempt id is
	// issued once under its own ledger key while the earlier enablement stays closed.
	next := &Handler{
		Bindings: bindingsForCertificate(nextCertificate, activationTwo),
		Channels: channels,
		Ledger:   restartedCredentials.Ledger(),
		Now:      func() time.Time { return now },
	}
	nextRecorder := httptest.NewRecorder()
	next.ServeHTTP(nextRecorder, peerRequestForCertificate(t, nextCertificate, matchingRequest()))
	if nextRecorder.Code != http.StatusOK {
		t.Fatalf("new enablement = %d (%s), want 200", nextRecorder.Code, nextRecorder.Body.String())
	}
	var nextDelivered Response
	if err := json.Unmarshal(nextRecorder.Body.Bytes(), &nextDelivered); err != nil {
		t.Fatalf("decode new enablement answer: %v", err)
	}
	if nextDelivered.ExpiresAt != "2026-12-07T12:01:00Z" {
		t.Fatalf("new enablement expiresAt = %q, want the issuance clock plus the credential TTL", nextDelivered.ExpiresAt)
	}
	attempts = readAttempts()
	if attempts[activationOne+"/attempt-1"] != delivered.ExpiresAt {
		t.Fatalf("earlier activation ledger value = %q, want it preserved", attempts[activationOne+"/attempt-1"])
	}
	if attempts[activationTwo+"/attempt-1"] != nextDelivered.ExpiresAt {
		t.Fatalf("new activation ledger value = %q, want %q", attempts[activationTwo+"/attempt-1"], nextDelivered.ExpiresAt)
	}
}

type advancingChannels struct {
	next    ChannelSource
	advance func()
}

func (c advancingChannels) Channel(ctx context.Context, uid string) (Channel, error) {
	return c.next.Channel(ctx, uid)
}

func (c advancingChannels) Stored(ctx context.Context, name string) (string, int64, bool, error) {
	credential, revision, exists, err := c.next.Stored(ctx, name)
	c.advance()
	return credential, revision, exists, err
}

type advancingClaimLedger struct {
	next    Ledger
	advance func()
}

func (l advancingClaimLedger) AttemptOwner(binding Binding) (string, bool) {
	return l.next.AttemptOwner(binding)
}

func (l advancingClaimLedger) Consumed(ctx context.Context, owner, attemptID string) (bool, error) {
	return l.next.Consumed(ctx, owner, attemptID)
}

func (l advancingClaimLedger) Claim(ctx context.Context, owner, attemptID string, expiresAt time.Time) (bool, error) {
	issued, err := l.next.Claim(ctx, owner, attemptID, expiresAt)
	if err == nil && issued {
		l.advance()
	}
	return issued, err
}

// TestExternalCredentialEntry__expiresFromIssuanceAfterASlowRead pins that a
// slow dependency read moves the credential window to the actual issuance
// time, so the answer and ledger agree and the answer is not already expired.
func TestExternalCredentialEntry__expiresFromIssuanceAfterASlowRead(t *testing.T) {
	cluster, _, credentials := newExternalTestStore(t)
	channels := externalEntryChannel(t, credentials)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	slow := advancingChannels{next: channels, advance: func() { now = now.Add(45 * time.Second) }}
	handler := &Handler{
		Bindings: approvedBindings(),
		Channels: slow,
		Ledger:   credentials.Ledger(),
		Now:      func() time.Time { return now },
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, peerRequest(t, matchingRequest()))
	if recorder.Code != http.StatusOK {
		t.Fatalf("issuance after a slow read = %d (%s), want 200", recorder.Code, recorder.Body.String())
	}
	var delivered Response
	if err := json.Unmarshal(recorder.Body.Bytes(), &delivered); err != nil {
		t.Fatalf("decode answer: %v", err)
	}
	if delivered.ExpiresAt != "2026-12-07T12:01:15Z" {
		t.Fatalf("expiresAt = %q, want thirty seconds after the slow read finished", delivered.ExpiresAt)
	}
	if !now.Before(mustParseExternalTime(t, delivered.ExpiresAt)) {
		t.Fatalf("answer expiry %q is not after the issuance clock %s", delivered.ExpiresAt, now)
	}
	var attempts map[string]string
	if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
		t.Fatalf("decode attempt ledger: %v", err)
	}
	if attempts[approvedActivationUID+"/attempt-1"] != delivered.ExpiresAt {
		t.Fatalf("ledger expiry = %q, want the delivered expiry %q", attempts[approvedActivationUID+"/attempt-1"], delivered.ExpiresAt)
	}
}

// TestExternalCredentialEntry__doesNotDeliverAnExpiredAnswerAfterASlowCommit
// pins that a ledger commit that crosses the issuance window returns no
// credential and still records the same expiry the answer would have carried.
func TestExternalCredentialEntry__doesNotDeliverAnExpiredAnswerAfterASlowCommit(t *testing.T) {
	cluster, _, credentials := newExternalTestStore(t)
	channels := externalEntryChannel(t, credentials)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	ledger := advancingClaimLedger{
		next:    credentials.Ledger(),
		advance: func() { now = now.Add(CredentialTTL + time.Second) },
	}
	handler := &Handler{
		Bindings: approvedBindings(),
		Channels: channels,
		Ledger:   ledger,
		Now:      func() time.Time { return now },
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, peerRequest(t, matchingRequest()))
	if recorder.Code != http.StatusServiceUnavailable || !strings.Contains(recorder.Body.String(), CodeUseUnavailable) {
		t.Fatalf("issuance after a slow commit = %d (%s), want 503 %s", recorder.Code, recorder.Body.String(), CodeUseUnavailable)
	}
	if strings.Contains(recorder.Body.String(), "bearerToken") || strings.Contains(recorder.Body.String(), "current") {
		t.Fatalf("expired issuance leaked credential data: %s", recorder.Body.String())
	}
	var attempts map[string]string
	if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
		t.Fatalf("decode attempt ledger: %v", err)
	}
	if attempts[approvedActivationUID+"/attempt-1"] != "2026-12-07T12:00:30Z" {
		t.Fatalf("ledger expiry = %q, want the issuance window end", attempts[approvedActivationUID+"/attempt-1"])
	}
	replay := httptest.NewRecorder()
	handler.ServeHTTP(replay, peerRequest(t, matchingRequest()))
	if replay.Code != http.StatusConflict || !strings.Contains(replay.Body.String(), CodeAttemptClosed) {
		t.Fatalf("replay after the expired commit = %d (%s), want 409 %s", replay.Code, replay.Body.String(), CodeAttemptClosed)
	}
}

func mustParseExternalTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse RFC 3339 time %q: %v", value, err)
	}
	return parsed
}
