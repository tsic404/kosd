package instance

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
)

// The install-provisioned preview key ring (KOSD-C-140).
const (
	// PreviewKeysSecretName is the Secret the installation provisions in the
	// control-plane namespace for every instance action replica to read.
	PreviewKeysSecretName = "kosd-instance-preview-keys"
	// PreviewKeysDataKey is the entry of the ring inside that Secret.
	PreviewKeysDataKey = "keyring.json"
	// PreviewRefTTL is how long a preview reference stays valid. A reference is
	// expired when now >= issuedAt + 5 minutes.
	PreviewRefTTL = 5 * time.Minute
	// previewKeyBytes is the fixed HMAC key length the key ring carries.
	previewKeyBytes = 32
)

// Errors the preview reference path distinguishes. A broken or unreadable key
// ring is an unavailable dependency (503); a reference that fails verification,
// has expired, or names a retired key is stale (409). APPSTORE-C-84,
// KOSD-C-140.
var (
	// ErrPreviewKeyringUnavailable marks a ring that is missing, unreadable,
	// malformed or unparseable.
	ErrPreviewKeyringUnavailable = errors.New("instance: the preview key ring is unavailable")
	// ErrPreviewStale marks a reference that is not valid now.
	ErrPreviewStale = errors.New("instance: the preview reference is stale")
)

// PreviewKeyRotation records the most recent rotation (KOSD-C-140).
type PreviewKeyRotation struct {
	From        string     `json:"from"`
	To          string     `json:"to"`
	RetireAfter *time.Time `json:"retireAfter"`
}

// PreviewKeyring is the parsed key ring of one authoritative Secret read. The
// ring is never cached: every sign and verify reads the live Secret, and the
// rotation CAS orders that read (KOSD-C-140).
type PreviewKeyring struct {
	// Active is the key ID new references are signed with.
	Active string
	// Keys maps every key ID still in the ring to its 32-byte HMAC key.
	Keys map[string][]byte
	// Retiring maps a key ID that is still in the ring to the earliest moment it
	// may be retired; nil waits for the installation to confirm the switch.
	Retiring map[string]*time.Time
	// LastRotation is the most recent rotation, or nil on a fresh install.
	LastRotation *PreviewKeyRotation
	// SecretUID and ResourceVersion are the version carriers of the Secret.
	SecretUID       string
	ResourceVersion string
}

// PreviewKeySource reads the current preview key ring. An implementation must
// read the authoritative Secret on every call: no informer or local cache
// (KOSD-C-140).
type PreviewKeySource interface {
	Read(ctx context.Context) (PreviewKeyring, error)
}

// ClusterPreviewKeys reads the ring from the installation's Secret.
type ClusterPreviewKeys struct {
	// Kube is the typed Kubernetes client; required.
	Kube kubernetes.Interface
	// Namespace is the control-plane namespace; empty selects the system
	// namespace.
	Namespace string
}

// Read implements PreviewKeySource.
func (c ClusterPreviewKeys) Read(ctx context.Context) (PreviewKeyring, error) {
	if c.Kube == nil {
		return PreviewKeyring{}, fmt.Errorf("%w: no cluster client", ErrPreviewKeyringUnavailable)
	}
	namespace := c.Namespace
	if namespace == "" {
		namespace = api.SystemNamespace
	}
	secret, err := c.Kube.CoreV1().Secrets(namespace).Get(ctx, PreviewKeysSecretName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return PreviewKeyring{}, fmt.Errorf("%w: Secret %s/%s does not exist", ErrPreviewKeyringUnavailable, namespace, PreviewKeysSecretName)
		}
		return PreviewKeyring{}, fmt.Errorf("%w: %v", ErrPreviewKeyringUnavailable, err)
	}
	raw, ok := secret.Data[PreviewKeysDataKey]
	if !ok {
		return PreviewKeyring{}, fmt.Errorf("%w: Secret has no %s", ErrPreviewKeyringUnavailable, PreviewKeysDataKey)
	}
	return ParsePreviewKeyring(raw, string(secret.UID), secret.ResourceVersion)
}

// ParsePreviewKeyring decodes and validates one keyring.json document.
func ParsePreviewKeyring(raw []byte, uid, resourceVersion string) (PreviewKeyring, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return PreviewKeyring{}, fmt.Errorf("%w: keyring.json is not a JSON object", ErrPreviewKeyringUnavailable)
	}
	for key := range fields {
		switch key {
		case "active", "keys", "retiring", "lastRotation":
		default:
			return PreviewKeyring{}, fmt.Errorf("%w: keyring.json carries unknown field %q", ErrPreviewKeyringUnavailable, key)
		}
	}
	rawActive, ok := fields["active"]
	if !ok {
		return PreviewKeyring{}, fmt.Errorf("%w: keyring.json has no active key", ErrPreviewKeyringUnavailable)
	}
	var active string
	if err := json.Unmarshal(rawActive, &active); err != nil || strings.TrimSpace(active) == "" {
		return PreviewKeyring{}, fmt.Errorf("%w: active must be a non-empty string", ErrPreviewKeyringUnavailable)
	}
	rawKeys, ok := fields["keys"]
	if !ok {
		return PreviewKeyring{}, fmt.Errorf("%w: keyring.json has no keys", ErrPreviewKeyringUnavailable)
	}
	var encodedKeys map[string]string
	if err := json.Unmarshal(rawKeys, &encodedKeys); err != nil || len(encodedKeys) == 0 {
		return PreviewKeyring{}, fmt.Errorf("%w: keys must be a non-empty object", ErrPreviewKeyringUnavailable)
	}
	keys := make(map[string][]byte, len(encodedKeys))
	for id, encoded := range encodedKeys {
		if id == "" {
			return PreviewKeyring{}, fmt.Errorf("%w: a key ID is empty", ErrPreviewKeyringUnavailable)
		}
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(decoded) != previewKeyBytes {
			return PreviewKeyring{}, fmt.Errorf("%w: key %q is not standard base64 of %d bytes", ErrPreviewKeyringUnavailable, id, previewKeyBytes)
		}
		keys[id] = decoded
	}
	if _, ok := keys[active]; !ok {
		return PreviewKeyring{}, fmt.Errorf("%w: active key %q is not in keys", ErrPreviewKeyringUnavailable, active)
	}
	rawRetiring, ok := fields["retiring"]
	if !ok {
		return PreviewKeyring{}, fmt.Errorf("%w: keyring.json has no retiring object", ErrPreviewKeyringUnavailable)
	}
	var retiring map[string]*time.Time
	if err := json.Unmarshal(rawRetiring, &retiring); err != nil {
		return PreviewKeyring{}, fmt.Errorf("%w: retiring must map key IDs to RFC 3339 or null", ErrPreviewKeyringUnavailable)
	}
	for id := range retiring {
		if _, ok := keys[id]; !ok {
			return PreviewKeyring{}, fmt.Errorf("%w: retiring key %q is not in keys", ErrPreviewKeyringUnavailable, id)
		}
		if id == active {
			return PreviewKeyring{}, fmt.Errorf("%w: active key %q cannot be retiring", ErrPreviewKeyringUnavailable, active)
		}
	}
	rawRotation, ok := fields["lastRotation"]
	if !ok {
		return PreviewKeyring{}, fmt.Errorf("%w: keyring.json has no lastRotation", ErrPreviewKeyringUnavailable)
	}
	var rotation *PreviewKeyRotation
	if string(rawRotation) != "null" {
		var parsed PreviewKeyRotation
		if err := json.Unmarshal(rawRotation, &parsed); err != nil {
			return PreviewKeyring{}, fmt.Errorf("%w: lastRotation is malformed", ErrPreviewKeyringUnavailable)
		}
		if parsed.From == "" || parsed.To == "" {
			return PreviewKeyring{}, fmt.Errorf("%w: lastRotation needs from and to", ErrPreviewKeyringUnavailable)
		}
		rotation = &parsed
	}
	return PreviewKeyring{
		Active:          active,
		Keys:            keys,
		Retiring:        retiring,
		LastRotation:    rotation,
		SecretUID:       uid,
		ResourceVersion: resourceVersion,
	}, nil
}

// PreviewClaims is the signed payload of one preview reference (KOSD-C-140).
// It carries no configuration, credential, token or raw session cookie.
type PreviewClaims struct {
	// Protocol is the negotiated protocol the reference was issued for.
	Protocol string `json:"protocol"`
	// Installation is the installation identity the ring belongs to.
	Installation string `json:"installation"`
	// ConfirmationID is the one-time random confirmation identifier.
	ConfirmationID string `json:"confirmationId"`
	// IssuedAt is the UTC issue time. Expiry is now >= IssuedAt + 5 minutes.
	IssuedAt time.Time `json:"issuedAt"`
	// SessionID is the original session's internal identifier.
	SessionID string `json:"sessionId"`
	// Account is the stable account identifier of the original session.
	Account string `json:"account"`
	// Action is upgrade, rollback or uninstall.
	Action string `json:"action"`
	// Namespace, Name and TargetUID bind the exact instance.
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	TargetUID string `json:"targetUID"`
	// BasisDigest is the domain preview basis digest.
	BasisDigest string `json:"basisDigest"`
	// TargetDigest is the update-only target package digest.
	TargetDigest string `json:"targetDigest,omitempty"`
}

// PreviewRefs signs and verifies preview references (KOSD-C-140).
type PreviewRefs struct {
	// Source reads the current key ring; required.
	Source PreviewKeySource
	// Installation is the installation identity bound into every payload.
	Installation string
	// Now supplies the clock; defaults to time.Now.
	Now func() time.Time
}

// previewHeader is the fixed protected header: HS256 and the signing key ID.
// Verification never trusts an algorithm named by the reference itself.
type previewHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
}

// NewPreviewRefs builds a signer/verifier.
func NewPreviewRefs(source PreviewKeySource, installation string, now func() time.Time) *PreviewRefs {
	if now == nil {
		now = time.Now
	}
	if installation == "" {
		installation = api.SystemNamespace
	}
	return &PreviewRefs{Source: source, Installation: installation, Now: now}
}

// ConfirmationID draws the one-time random confirmation identifier.
func ConfirmationID() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("instance: draw a confirmation identifier: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// Issue signs one preview reference with the active key. issuedAt is taken
// before the ring read, so a rotation that commits during this call changes the
// chosen key but never widens or renews the validity window (KOSD-C-140).
func (p *PreviewRefs) Issue(ctx context.Context, claims PreviewClaims) (string, error) {
	if p == nil || p.Source == nil {
		return "", fmt.Errorf("%w: no key source", ErrPreviewKeyringUnavailable)
	}
	clock := p.Now
	if clock == nil {
		clock = time.Now
	}
	if claims.IssuedAt.IsZero() {
		claims.IssuedAt = clock().UTC()
	} else {
		claims.IssuedAt = claims.IssuedAt.UTC()
	}
	if claims.Protocol == "" {
		claims.Protocol = "preview-confirm-v1"
	}
	if claims.Installation == "" {
		claims.Installation = p.Installation
	}
	if claims.ConfirmationID == "" {
		id, err := ConfirmationID()
		if err != nil {
			return "", err
		}
		claims.ConfirmationID = id
	}
	ring, err := p.Source.Read(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrPreviewKeyringUnavailable, err)
	}
	key, ok := ring.Keys[ring.Active]
	if !ok {
		return "", fmt.Errorf("%w: active key %q is missing", ErrPreviewKeyringUnavailable, ring.Active)
	}
	if !clock().UTC().Before(claims.IssuedAt.Add(PreviewRefTTL)) {
		return "", fmt.Errorf("%w: the reference would be issued already expired", ErrPreviewStale)
	}
	return signPreviewRef(ring.Active, key, claims)
}

// Verify checks the reference signature with the key named by its kid, then
// validates the payload. A missing, unreadable or malformed ring is
// ErrPreviewKeyringUnavailable; every invalid, expired, unknown-kid or retired
// reference is ErrPreviewStale.
func (p *PreviewRefs) Verify(ctx context.Context, reference string, now time.Time) (PreviewClaims, error) {
	if p == nil || p.Source == nil {
		return PreviewClaims{}, fmt.Errorf("%w: no key source", ErrPreviewKeyringUnavailable)
	}
	// Read the live ring first: an unavailable ring is 503 under a complete
	// ring's absence, whereas only a valid ring judges a reference stale
	// (KOSD-C-140).
	ring, err := p.Source.Read(ctx)
	if err != nil {
		return PreviewClaims{}, fmt.Errorf("%w: %v", ErrPreviewKeyringUnavailable, err)
	}
	header, headerRaw, payload, signature, err := splitPreviewRef(reference)
	if err != nil {
		return PreviewClaims{}, ErrPreviewStale
	}
	key, ok := ring.Keys[header.Kid]
	if !ok {
		return PreviewClaims{}, ErrPreviewStale
	}
	expected := hmacSHA256(key, headerRaw.raw+"."+payload.raw)
	if !hmac.Equal(expected, signature) {
		return PreviewClaims{}, ErrPreviewStale
	}
	claims, err := decodePreviewClaims(payload.raw)
	if err != nil {
		return PreviewClaims{}, ErrPreviewStale
	}
	if claims.Protocol != "preview-confirm-v1" {
		return PreviewClaims{}, ErrPreviewStale
	}
	if p.Installation != "" && claims.Installation != p.Installation {
		return PreviewClaims{}, ErrPreviewStale
	}
	if !now.Before(claims.IssuedAt.Add(PreviewRefTTL)) {
		return PreviewClaims{}, ErrPreviewStale
	}
	return claims, nil
}

// VerifyExpired returns the authenticated claims of a reference that has
// passed its validity window. A missing or unreadable key ring, a forged
// reference or a still-valid reference reports false. The expired reference
// itself stays stale for the caller's answer; the claims only let an already
// persisted pending receipt be settled from its authoritative terminal record
// without a live reference or session (KOSD-C-123, KOSD-C-141).
func (p *PreviewRefs) VerifyExpired(ctx context.Context, reference string, now time.Time) (PreviewClaims, bool) {
	if p == nil || p.Source == nil {
		return PreviewClaims{}, false
	}
	ring, err := p.Source.Read(ctx)
	if err != nil {
		return PreviewClaims{}, false
	}
	header, headerRaw, payload, signature, err := splitPreviewRef(reference)
	if err != nil {
		return PreviewClaims{}, false
	}
	key, ok := ring.Keys[header.Kid]
	if !ok {
		return PreviewClaims{}, false
	}
	expected := hmacSHA256(key, headerRaw.raw+"."+payload.raw)
	if !hmac.Equal(expected, signature) {
		return PreviewClaims{}, false
	}
	claims, err := decodePreviewClaims(payload.raw)
	if err != nil {
		return PreviewClaims{}, false
	}
	if claims.Protocol != "preview-confirm-v1" {
		return PreviewClaims{}, false
	}
	if p.Installation != "" && claims.Installation != p.Installation {
		return PreviewClaims{}, false
	}
	if now.Before(claims.IssuedAt.Add(PreviewRefTTL)) {
		return PreviewClaims{}, false
	}
	return claims, true
}

// rawToken is one decoded compact JWS part and its original encoding, because
// the HMAC covers the encoded text.
type rawToken struct {
	raw string
}

func signPreviewRef(kid string, key []byte, claims PreviewClaims) (string, error) {
	header, err := json.Marshal(previewHeader{Alg: "HS256", Kid: kid})
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	encodedHeader := base64.RawURLEncoding.EncodeToString(header)
	encodedPayload := base64.RawURLEncoding.EncodeToString(payload)
	signature := hmacSHA256(key, encodedHeader+"."+encodedPayload)
	return encodedHeader + "." + encodedPayload + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func hmacSHA256(key []byte, content string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(content))
	return mac.Sum(nil)
}

func splitPreviewRef(reference string) (previewHeader, rawToken, rawToken, []byte, error) {
	parts := strings.Split(reference, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return previewHeader{}, rawToken{}, rawToken{}, nil, ErrPreviewStale
	}
	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return previewHeader{}, rawToken{}, rawToken{}, nil, ErrPreviewStale
	}
	var header previewHeader
	if err := json.Unmarshal(headerRaw, &header); err != nil {
		return previewHeader{}, rawToken{}, rawToken{}, nil, ErrPreviewStale
	}
	// The protocol fixes HS256; an algorithm chosen by the reference is not
	// trusted (KOSD-C-140).
	if header.Alg != "HS256" || header.Kid == "" {
		return previewHeader{}, rawToken{}, rawToken{}, nil, ErrPreviewStale
	}
	if _, err := base64.RawURLEncoding.DecodeString(parts[1]); err != nil {
		return previewHeader{}, rawToken{}, rawToken{}, nil, ErrPreviewStale
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return previewHeader{}, rawToken{}, rawToken{}, nil, ErrPreviewStale
	}
	return header, rawToken{raw: parts[0]}, rawToken{raw: parts[1]}, signature, nil
}

func decodePreviewClaims(raw string) (PreviewClaims, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return PreviewClaims{}, ErrPreviewStale
	}
	var claims PreviewClaims
	if err := json.Unmarshal(decoded, &claims); err != nil {
		return PreviewClaims{}, ErrPreviewStale
	}
	if claims.Protocol == "" || claims.Installation == "" || claims.ConfirmationID == "" ||
		claims.IssuedAt.IsZero() || claims.SessionID == "" || claims.Account == "" ||
		claims.Action == "" || claims.Namespace == "" || claims.Name == "" ||
		claims.TargetUID == "" || claims.BasisDigest == "" {
		return PreviewClaims{}, ErrPreviewStale
	}
	claims.IssuedAt = claims.IssuedAt.UTC()
	return claims, nil
}
