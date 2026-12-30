// Package windowverification serves the private per-request window token check
// of KOSD-C-131. A backend approved by the installation identity presents its
// dedicated mutual-TLS client certificate and the opaque bearer token of one
// window; the control plane answers only whether that token is currently valid
// for the bound SystemComponent UID and App.id.
package windowverification

// Names of the independent window-verification entry (KOSD-C-131). It reuses
// none of the channel credential entry's names, registrations or certificates.
const (
	// Path is the private HTTPS path of the window token check.
	Path = "/internal/v1/window-verification"
	// Port is where the control-plane service exposes the private entry.
	Port = 9446
	// BindingsConfigMap is the installation-owned registration document.
	BindingsConfigMap = "kos-window-verification-bindings"
	// BindingsKey is the JSON array key inside the registration document.
	BindingsKey = "bindings"
	// ClientCASecret carries the certificate authority that signs approved
	// backend client certificates.
	ClientCASecret = "kos-window-verification-client-ca"
	// ClientCAKey is the server-side trust bundle key.
	ClientCAKey = "ca.crt"
	// ClientCAKeyKey is the authority private key key, kept out of workloads.
	ClientCAKeyKey = "ca.key"
	// ServerSecret carries the control plane's serving identity.
	ServerSecret = "kos-window-verification-server"
	// ServerCertKey and ServerKeyKey are the serving certificate and key keys.
	ServerCertKey = "tls.crt"
	ServerKeyKey  = "tls.key"
	// ClientCertKey and ClientKeyKey are the backend's dedicated client
	// identity keys, mounted only into its workload.
	ClientCertKey = "tls.crt"
	ClientKeyKey  = "tls.key"
	// AddressKey is the private HTTPS verification address delivered with the
	// client identity.
	AddressKey = "address"
	// ClientSecretSuffix names the per-application delivered identity secret:
	// <application>-window-verification.
	ClientSecretSuffix = "-window-verification"
	// ClientMountPath is where the backend mounts its delivered identity.
	ClientMountPath = "/var/run/kos/window-verification"
	// ControlPlaneName is the control-plane workload and service name.
	ControlPlaneName = "kos-control-plane"
)

// Errors the private entry answers with. No response echoes a token or digest
// (KOSD-C-131).
const (
	CodeUnauthenticated    = "window_token_unauthenticated"
	CodeForbidden          = "window_verification_forbidden"
	CodeRequestInvalid     = "window_verification_request_invalid"
	CodeServiceUnavailable = "window_verification_unavailable"
)

// Binding is one installation-owned window-verification registration
// (KOSD-C-131). It records the enable identity, the ServiceAccount UID and the
// certificate identity beside the four values the installation identity
// verified before approving it.
type Binding struct {
	Install              string `json:"install"`
	EnableID             string `json:"enableID"`
	SystemComponentUID   string `json:"systemComponentUID"`
	PackageDigest        string `json:"packageDigest"`
	AppID                string `json:"appID"`
	ApplicationUID       string `json:"applicationUID"`
	ApplicationNamespace string `json:"applicationNamespace"`
	ApplicationName      string `json:"applicationName"`
	ServiceAccount       string `json:"serviceAccount"`
	ServiceAccountUID    string `json:"serviceAccountUID"`
	ClientSecret         string `json:"clientSecret,omitempty"`
	CertificateSHA256    string `json:"certificateSHA256"`
	Enabled              bool   `json:"enabled"`
}

// ErrorBody is the only failure shape the private entry returns.
type ErrorBody struct {
	Code string `json:"code"`
}
