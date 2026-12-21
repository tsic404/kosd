package instance

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/api"
)

func previewKeyringJSON(t *testing.T, active string, keys map[string][]byte, retiring map[string]*time.Time) []byte {
	t.Helper()
	encodedKeys := map[string]string{}
	for id, key := range keys {
		encodedKeys[id] = base64.StdEncoding.EncodeToString(key)
	}
	if retiring == nil {
		retiring = map[string]*time.Time{}
	}
	document, err := json.Marshal(map[string]any{
		"active":       active,
		"keys":         encodedKeys,
		"retiring":     retiring,
		"lastRotation": nil,
	})
	if err != nil {
		t.Fatalf("encode keyring: %v", err)
	}
	return document
}

func previewKeyringSource(t *testing.T, document []byte) PreviewKeySource {
	t.Helper()
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: PreviewKeysSecretName},
		Data:       map[string][]byte{PreviewKeysDataKey: document},
	})
	return ClusterPreviewKeys{Kube: kube, Namespace: api.SystemNamespace}
}

func previewClaimsFor(now time.Time) PreviewClaims {
	return PreviewClaims{
		Protocol:       "preview-confirm-v1",
		ConfirmationID: "cid-1",
		IssuedAt:       now,
		SessionID:      "session-1",
		Account:        "owner-1",
		Action:         "upgrade",
		Namespace:      "default",
		Name:           "web",
		TargetUID:      "uid-1",
		BasisDigest:    "basis-1",
		TargetDigest:   "sha256:target",
	}
}

func TestPreviewRefsSignVerifyRotateAndExpire(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	keyA := []byte("0123456789abcdef0123456789abcdef")
	keyB := []byte("abcdef0123456789abcdef0123456789")
	document := previewKeyringJSON(t, "k1", map[string][]byte{"k1": keyA}, nil)
	source := previewKeyringSource(t, document)
	refs := NewPreviewRefs(source, "install-1", func() time.Time { return now })

	reference, err := refs.Issue(context.Background(), previewClaimsFor(now))
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	parts := strings.Split(reference, ".")
	if len(parts) != 3 {
		t.Fatalf("compact JWS has %d segments, want 3", len(parts))
	}
	headerBytes, _ := base64.RawURLEncoding.DecodeString(parts[0])
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		t.Fatalf("decode header: %v", err)
	}
	if header.Alg != "HS256" || header.Kid != "k1" {
		t.Fatalf("header = %+v, want HS256/k1", header)
	}

	claims, err := refs.Verify(context.Background(), reference, now.Add(PreviewRefTTL-time.Second))
	if err != nil {
		t.Fatalf("verify before expiry: %v", err)
	}
	if claims.ConfirmationID != "cid-1" || claims.Action != "upgrade" || claims.Namespace != "default" {
		t.Fatalf("claims = %+v", claims)
	}
	// At exactly 5 minutes the reference is expired.
	if _, err := refs.Verify(context.Background(), reference, now.Add(PreviewRefTTL)); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("verify at expiry = %v, want ErrPreviewStale", err)
	}

	// Rotation: k2 becomes active while k1 remains in the ring during the switch,
	// so references signed by k1 still verify (KOSD-C-140).
	rotated := previewKeyringJSON(t, "k2", map[string][]byte{"k1": keyA, "k2": keyB}, nil)
	source = previewKeyringSource(t, rotated)
	refs = NewPreviewRefs(source, "install-1", func() time.Time { return now })
	if _, err := refs.Verify(context.Background(), reference, now.Add(time.Minute)); err != nil {
		t.Fatalf("verify k1 during rotation: %v", err)
	}
	newReference, err := refs.Issue(context.Background(), previewClaimsFor(now.Add(time.Minute)))
	if err != nil {
		t.Fatalf("issue after rotation: %v", err)
	}
	newHeaderBytes, _ := base64.RawURLEncoding.DecodeString(strings.Split(newReference, ".")[0])
	var newHeader struct {
		Kid string `json:"kid"`
	}
	_ = json.Unmarshal(newHeaderBytes, &newHeader)
	if newHeader.Kid != "k2" {
		t.Fatalf("post-rotation kid = %q, want k2", newHeader.Kid)
	}
	// Once k1 is retired (removed from keys), old references are stale.
	retired := previewKeyringJSON(t, "k2", map[string][]byte{"k2": keyB}, nil)
	source = previewKeyringSource(t, retired)
	refs = NewPreviewRefs(source, "install-1", func() time.Time { return now })
	if _, err := refs.Verify(context.Background(), reference, now.Add(time.Minute)); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("verify retired key = %v, want ErrPreviewStale", err)
	}
}

func TestPreviewRefsRejectTamperingWrongInstallationAndBadHeaders(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	key := []byte("0123456789abcdef0123456789abcdef")
	source := previewKeyringSource(t, previewKeyringJSON(t, "k1", map[string][]byte{"k1": key}, nil))
	refs := NewPreviewRefs(source, "install-1", func() time.Time { return now })
	reference, err := refs.Issue(context.Background(), previewClaimsFor(now))
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	parts := strings.Split(reference, ".")

	// Tampered payload.
	tamperedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"protocol":"preview-confirm-v1","confirmationId":"cid-1","sessionId":"session-1","account":"owner-1","action":"upgrade","namespace":"default","name":"web","targetUID":"uid-1","basisDigest":"basis-1","issuedAt":"2026-12-22T10:00:00Z","installation":"install-1"}`))
	if _, err := refs.Verify(context.Background(), parts[0]+"."+tamperedPayload+"."+parts[2], now); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("tampered payload = %v, want ErrPreviewStale", err)
	}
	// Non-HS256 alg.
	badHeader := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","kid":"k1"}`))
	if _, err := refs.Verify(context.Background(), badHeader+"."+parts[1]+"."+parts[2], now); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("alg none = %v, want ErrPreviewStale", err)
	}
	// Wrong installation identity.
	other := NewPreviewRefs(source, "install-2", func() time.Time { return now })
	if _, err := other.Verify(context.Background(), reference, now); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("wrong installation = %v, want ErrPreviewStale", err)
	}
	// Signature computed with a different key but claiming k1.
	payloadJSON, _ := json.Marshal(previewClaimsFor(now))
	payload := base64.RawURLEncoding.EncodeToString(payloadJSON)
	wrongKey := []byte("ffffffffffffffffffffffffffffffff")
	mac := hmac.New(sha256.New, wrongKey)
	_, _ = mac.Write([]byte(parts[0] + "." + payload))
	badSig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if _, err := refs.Verify(context.Background(), parts[0]+"."+payload+"."+badSig, now); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("wrong signature = %v, want ErrPreviewStale", err)
	}
}

func TestPreviewKeyringUnavailableIsDistinctFromStale(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	// Missing Secret.
	missing := ClusterPreviewKeys{Kube: fake.NewSimpleClientset(), Namespace: api.SystemNamespace}
	missingRefs := &PreviewRefs{Source: missing}
	if _, err := missingRefs.Issue(context.Background(), previewClaimsFor(now)); !errors.Is(err, ErrPreviewKeyringUnavailable) {
		t.Fatalf("issue with missing secret = %v, want ErrPreviewKeyringUnavailable", err)
	}
	if _, err := missingRefs.Verify(context.Background(), "a.b.c", now); !errors.Is(err, ErrPreviewKeyringUnavailable) {
		t.Fatalf("verify with missing secret = %v, want ErrPreviewKeyringUnavailable", err)
	}
	// Malformed keyring JSON.
	badSource := previewKeyringSource(t, []byte(`{"active":"k1"}`))
	badRefs := &PreviewRefs{Source: badSource}
	if _, err := badRefs.Issue(context.Background(), previewClaimsFor(now)); !errors.Is(err, ErrPreviewKeyringUnavailable) {
		t.Fatalf("issue with malformed keyring = %v, want ErrPreviewKeyringUnavailable", err)
	}
	// Malformed JWS is stale even when a valid ring exists.
	validSource := previewKeyringSource(t, previewKeyringJSON(t, "k1", map[string][]byte{"k1": make([]byte, 32)}, nil))
	refs := NewPreviewRefs(validSource, "install-1", func() time.Time { return now })
	if _, err := refs.Verify(context.Background(), "not-a-jws", now); !errors.Is(err, ErrPreviewStale) {
		t.Fatalf("malformed reference = %v, want ErrPreviewStale", err)
	}
}
