package credential

import (
	"encoding/json"
	"time"
)

const (
	// Path is the private entry every channel type shares (KOSD-C-112). It
	// mirrors the notification backend's client constant; the two sides must
	// name the same path.
	Path = "/internal/v1/channel-credential-use"
	// CredentialTTL is how long one issued input may be used (KOSD-C-114).
	CredentialTTL = 30 * time.Second

	// BindingConfigMap is the installation-rendered registration document.
	BindingConfigMap = "kos-credential-bindings"
	// BindingConfigKey is the ConfigMap key carrying the JSON array.
	BindingConfigKey = "bindings"
	// ClientCASecret holds the certificate authority that signs backend client
	// certificates (KOSD-C-113).
	ClientCASecret = "kos-credential-client-ca"
	// ClientCAKey is the Secret key carrying the PEM bundle.
	ClientCAKey = "ca.crt"
	// InstallAnnotation names the installation instance a channel belongs to.
	InstallAnnotation = "kos.tsic.top/install-id"
	// CredentialRevisionAnnotation is the control-plane-maintained projection
	// of the channel's credential revision (KOSD-C-16, NOTIFY-C-10).
	CredentialRevisionAnnotation = "kosd.tsic.top/credential-revision"
	// ControllerDelivery is the only controller ADR-049 approves.
	ControllerDelivery = "delivery"
)

// Error codes of the private entry (KOSD-C-114). The strings are the protocol;
// callers match them byte for byte.
const (
	CodeForbidden             = "credential_use_forbidden"
	CodeRequestInvalid        = "credential_request_invalid"
	CodeAttemptClosed         = "credential_attempt_closed"
	CodeChannelNotDeliverable = "credential_channel_not_deliverable"
	CodeTargetMismatch        = "credential_target_mismatch"
	CodeCredentialMissing     = "channel_credential_missing"
	CodeUseUnavailable        = "credential_use_unavailable"
)

// Request is the only body the entry accepts (KOSD-C-112). Every field is a
// non-empty string; no product name, credential reference or channel type is
// accepted.
type Request struct {
	AttemptID     string `json:"attemptID"`
	ChannelUID    string `json:"channelUID"`
	ConfigVersion string `json:"configVersion"`
	Destination   string `json:"destination"`
}

// Response is one issued input (KOSD-C-114): the request echoed back, the
// instant after which it may not be used, and the channel type's authentication
// object as raw JSON.
type Response struct {
	AttemptID     string          `json:"attemptID"`
	ChannelUID    string          `json:"channelUID"`
	ConfigVersion string          `json:"configVersion"`
	Destination   string          `json:"destination"`
	ExpiresAt     string          `json:"expiresAt"`
	Credential    json.RawMessage `json:"credential"`
}

// ErrorBody is the only error shape the entry returns: a code, never a
// credential or channel configuration (KOSD-C-114).
type ErrorBody struct {
	Code string `json:"code"`
}

// Binding is one installation approval (KOSD-C-113): the install instance, the
// controller identity, its dedicated service account, and the SHA-256 of the
// client certificate the installation issued. Disabling a binding is how a
// stop or uninstall revokes delivery.
type Binding struct {
	Install string `json:"install"`
	// ActivationUID is the canonical lowercase UUID of this enablement in the
	// external path; the attempt ledger is partitioned by it so a later
	// re-enable never inherits an earlier enablement's consumed attempts.
	ActivationUID     string `json:"activationUid,omitempty"`
	Controller        string `json:"controller"`
	ServiceAccount    string `json:"serviceAccount"`
	Namespace         string `json:"namespace"`
	CertificateSHA256 string `json:"certificateSHA256"`
	Enabled           bool   `json:"enabled"`
}
