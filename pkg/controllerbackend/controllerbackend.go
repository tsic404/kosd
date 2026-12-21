// Package controllerbackend renders the installation-owned objects of an
// extension controller backend: one workload and identity per approved backend,
// the registration the kernel reads, and the single-use credential binding the
// private entry enforces (ADR-049, KOSD-C-106 to KOSD-C-114).
//
// The install command and the resident installation loop both call Documents,
// so the two entries cannot drift into two renderings (ADR-051). A caller that
// already holds issued certificate material passes it in; otherwise the
// renderer mints it, which is what makes a resident round reuse the identity a
// running backend presents instead of rotating it (KOSD-C-113).
package controllerbackend

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

const (
	// ControllerRuntimeConfigMap is the registration document the kernel reads.
	ControllerRuntimeConfigMap = "kos-controller-runtimes"
	// ControllerRuntimeConfigKey is its JSON array key.
	ControllerRuntimeConfigKey = "controllers"
	// CredentialBindingConfigMap is the approval document the private entry
	// reads (KOSD-C-113).
	CredentialBindingConfigMap = "kos-credential-bindings"
	// CredentialBindingConfigKey is its JSON array key.
	CredentialBindingConfigKey = "bindings"
	// CredentialClientCASecret carries the certificate authority the private
	// entry verifies backend client certificates with.
	CredentialClientCASecret = "kos-credential-client-ca"
	// CredentialClientCAKey is the Secret key carrying the authority
	// certificate the private entry verifies backend client certificates with.
	// CredentialClientCAKeyKey is the authority's private key; the installation
	// reads it to sign backend certificates and the control plane never mounts
	// it.
	CredentialClientCAKey    = "ca.crt"
	CredentialClientCAKeyKey = "ca.key"
	// CredentialClientCertKey and CredentialClientKeyKey are the backend's
	// client certificate and key, mounted only into its workload.
	CredentialClientCertKey = "tls.crt"
	CredentialClientKeyKey  = "tls.key"
	// CredentialServerSecret is the control plane's serving certificate for the
	// private entry; the backend verifies it with control-plane-ca.
	CredentialServerSecret = "kos-credential-server"
	// KernelClientSecret is the kernel's client certificate for the backend's
	// /reconcile endpoint; the backend trusts it with --client-ca.
	KernelClientSecret = "kos-controller-runtimes-client"
	// CredentialPort is where the control plane serves the private entry.
	CredentialPort = 9445
	// ControllerBackendLabel marks every object the installation renders for a
	// controller backend, so revocation finds them together (KOSD-C-111).
	ControllerBackendLabel = "kos.tsic.top/controller-backend"
	// InstallLabel names the install instance every rendered object belongs
	// to. Revocation selects by it, so the same instance's install-command
	// objects are revoked together and another instance keeps its own
	// (KOSD-C-115).
	InstallLabel = "kos.tsic.top/install-id"
	// ControlPlaneName is the control-plane workload and its service. The
	// backend dials its private entry through it.
	ControlPlaneName = "kos-control-plane"
)

// Document is one rendered object and the resource it is written through.
type Document struct {
	// GVR is the resource the object is served under.
	GVR schema.GroupVersionResource
	// Object is the manifest.
	Object *unstructured.Unstructured
}

// Spec is everything rendering reads: where the installation keeps its
// objects, which install instance approves the backends, the namespaces the
// installation may grant namespaced permissions in, and the approved backends.
type Spec struct {
	// Namespace is the KOS namespace the installation owns.
	Namespace string
	// Install names the install instance the approvals belong to. A revocation
	// selects objects by this identity, so it is never inferred from a caller.
	Install string
	// Applications are the application namespaces the installation approved;
	// namespaced grants are written in them too (KOSD-C-107).
	Applications []string
	// Backends are the approved controller backends to render.
	Backends []Backend
	// ServingCertificate is the control plane's already-issued serving
	// identity. Nil mints a new one; a resident round passes the stored one so
	// a running mutual-TLS peer keeps verifying.
	ServingCertificate *Certificate
	// KernelCertificate is the kernel's already-issued client identity. Nil
	// mints a new one.
	KernelCertificate *Certificate
	// CertificateAuthority is the already-issued authority that signs backend
	// client certificates. Nil mints a new one; a resident round passes the
	// stored one so every backend keeps verifying against the same authority
	// (KOSD-C-113).
	CertificateAuthority *Certificate
	// ObservedAt is when this round reconciled the backends. Each run
	// registration entry carries it as its own last valid observation, so one
	// backend's refresh cannot extend another's (KOSD-C-116). Zero leaves the
	// entry unobserved until a resident round stamps it.
	ObservedAt time.Time
	// RetainedRegistrations are stored run-registration entries this round
	// keeps without reconciling their backend. An unreadable declaration
	// leaves its backend registered exactly as it was (KOSD-C-102).
	RetainedRegistrations []RetainedRegistration
	// RetainedBindings are the stored credential-binding entries of the
	// retained registrations. They stay independent of the run registration
	// and are withdrawn with it (KOSD-C-113, KOSD-C-116).
	RetainedBindings []RetainedBinding
	// ApprovalData carries the already-validated ledger and diagnostic values
	// for the run registration document (KOSD-C-125, KOSD-C-126).
	ApprovalData map[string]string
}

// RetainedRegistration is one stored run-registration entry a round keeps
// without reconciling the backend behind it.
type RetainedRegistration struct {
	// Component is the SystemComponent that declared the controller.
	Component string
	// ComponentUID is the SystemComponent identity the enablement belongs to;
	// a same-name rebuild is a different enablement (KOSD-C-127).
	ComponentUID string
	// Identifier is the extension identifier the declaration belongs to.
	Identifier string
	// Controller is the declared controller ID.
	Controller string
	// Install names the install instance the backend belongs to.
	Install string
	// PackageDigest is the verified package digest of the enablement this
	// entry describes, so the kernel can match it to the current approval
	// binding instead of reusing an older enablement's evidence (KOSD-C-110,
	// KOSD-C-116).
	PackageDigest string
	// ServiceAccount is the dedicated account the enablement runs as.
	ServiceAccount string
	// Endpoint is the backend's private HTTPS base URL.
	Endpoint string
	// CABundle is the base64-encoded trust anchor of the backend certificate.
	CABundle string
	// PermissionsVerified reports the installation's permission check.
	PermissionsVerified bool
	// PermissionsProblem explains a declaration or approval the installation
	// could not grant; empty when the declaration was grantable (KOSD-C-108).
	PermissionsProblem string
	// PermissionsUnverifiable reports that the permission check could not be
	// answered rather than answered as denied (KOSD-C-110).
	PermissionsUnverifiable bool
	// Reads is the read range the round that wrote the entry resolved, kept as
	// it was while the declaration is unreadable (KOSD-C-118).
	Reads []ReadGrant `json:"reads,omitempty"`
	// ObservedAt is the entry's own last valid observation, RFC3339 UTC.
	ObservedAt string
}

// RetainedBinding is one stored credential-binding entry a round keeps without
// reconciling the backend behind it.
type RetainedBinding struct {
	// Install names the install instance the binding belongs to.
	Install string
	// Controller is the declared controller ID.
	Controller string
	// ServiceAccount is the dedicated backend identity.
	ServiceAccount string
	// Namespace is where the identity lives.
	Namespace string
	// CertificateSHA256 is the fingerprint of the approved client identity.
	CertificateSHA256 string
	// Enabled reports whether the binding approves delivery.
	Enabled bool
}

// ReadGrant is one resource a backend may read, as the run registration
// carries it. The installation grants it through the Role or ClusterRole it
// writes; naming it in the registration lets an operator see the range the
// declared scope produced (KOSD-C-118).
type ReadGrant struct {
	// Group is the API group the resource belongs to.
	Group string `json:"group"`
	// Resource is the served resource name.
	Resource string `json:"resource"`
	// Scope is "Namespaced" or "Cluster", matching where the grant lives.
	Scope string `json:"scope"`
	// Namespaces lists the approved namespaces a namespaced read grant covers
	// (KOSD-C-118); cluster-scoped grants carry none.
	Namespaces []string `json:"namespaces,omitempty"`
}

// Backend is one installation-approved extension controller backend
// (ADR-049, KOSD-C-106). The installation runs it as its own workload and
// identity; the control plane never writes the extension's objects.
type Backend struct {
	// Component is the SystemComponent that declares the controller.
	Component string
	// ComponentUID is the SystemComponent identity the enablement belongs to;
	// the kernel matches readiness evidence to the approval binding's UID
	// (KOSD-C-127).
	ComponentUID string
	// Identifier is the extension identifier the declaration belongs to.
	Identifier string
	// Controller is the declared controller ID.
	Controller string
	// Group is the extension API group the controller writes.
	Group string
	// Manages are the classes the controller writes.
	Manages []Class
	// Observes are the classes whose changes trigger a round.
	Observes []Class
	// Reads are the classes the identity may read directly. They come from
	// the contribution's declared read scope, not from what triggers a round:
	// observing a class grants nothing (KOSD-C-078, KOSD-C-118).
	Reads []Class
	// Image is the digest-pinned OCI reference the workload runs.
	Image string
	// PackageDigest is the verified package digest this backend was rendered
	// for; the kernel matches it to the current approval binding (KOSD-C-110,
	// KOSD-C-116).
	PackageDigest string
	// Endpoint is the private HTTPS base URL the kernel reaches.
	Endpoint string
	// ServiceAccount is the dedicated identity the workload runs as.
	ServiceAccount string
	// Namespace is where the workload and its identity live.
	Namespace string
	// PermissionsVerified reports that the installation checked the account's
	// effective permissions against the declared scope.
	PermissionsVerified bool
	// PermissionsProblem explains a declaration or approval the installation
	// could not grant; it keeps the backend unready (KOSD-C-108).
	PermissionsProblem string
	// PermissionsUnverifiable reports that the permission check could not be
	// answered; readiness is unobserved rather than unavailable (KOSD-C-110).
	PermissionsUnverifiable bool
	// ClientCertificate is the already-issued client identity of this backend.
	// Nil mints a new one; a resident round passes the stored one so the
	// binding fingerprint stays the one the running backend presents.
	ClientCertificate *Certificate
}

// Class is one object class a controller declares.
type Class struct {
	// Group is the API group; the kernel group for a kernel class.
	Group string
	// Kind is the object kind.
	Kind string
	// Resource is the served resource name.
	Resource string
	// Namespaced reports that the class lives inside a namespace, so its
	// authorization is a Role. A cluster-scoped class needs a ClusterRole: a
	// Role grants nothing outside its namespace (KOSD-C-107).
	Namespaced bool
	// Exclusive reports that the class's main resource is written only by
	// this controller and its declared user writer set is explicitly empty
	// (KOSD-C-107). Only an exclusive class gets the main-resource write verbs.
	Exclusive bool
	// Status reports that the class definition provides the status subresource
	// the controller may update or patch (KOSD-C-107).
	Status bool
	// DeleteNamespaces lists the approved namespaces where the ADR-059
	// single-object delete exception was granted for a namespaced shared class.
	DeleteNamespaces []string
	// ReadNamespaces lists the approved namespaces a namespaced read class is
	// granted in (KOSD-C-118). Empty keeps the pre-1.3 unrestricted form: every
	// approved namespace.
	ReadNamespaces []string
}

// Certificate is issued identity material: the certificate and its private
// key in PEM. The certificate is its own trust anchor, so no separate CA
// material is carried.
type Certificate struct {
	// CertPEM is the PEM-encoded certificate.
	CertPEM []byte
	// KeyPEM is the PEM-encoded private key.
	KeyPEM []byte
}

// certificate is one issued identity with its derived fingerprint.
type certificate struct {
	certPEM []byte
	keyPEM  []byte
	caPEM   []byte
	sha256  string
}

// CertificateFromPEM accepts stored identity material a caller already holds.
// It refuses material that is not a parseable certificate and key, so a caller
// can fall back to minting instead of writing a broken Secret.
func CertificateFromPEM(certPEM, keyPEM []byte) (Certificate, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		return Certificate{}, fmt.Errorf("certificate material is not a PEM certificate")
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return Certificate{}, fmt.Errorf("parse certificate: %w", err)
	}
	keyBlock, _ := pem.Decode(keyPEM)
	if keyBlock == nil {
		return Certificate{}, fmt.Errorf("key material is not PEM")
	}
	return Certificate{CertPEM: certPEM, KeyPEM: keyPEM}, nil
}

// DigestPinned reports whether an OCI reference names a digest. A tag alone
// never identifies the approved package (KOSD-C-106).
func DigestPinned(image string) bool {
	reference, digest, found := strings.Cut(image, "@sha256:")
	return found && reference != "" && len(digest) == 64 && isLowerHex(digest)
}

func isLowerHex(value string) bool {
	for _, character := range value {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

// Documents renders every approved controller backend, its registration and
// the credential binding the private entry reads (KOSD-C-106 to KOSD-C-114).
// The entry material - the three credential Secrets and the two registration
// documents - is rendered even when no backend is approved, because the install
// command pre-creates it and the control plane mounts it before the first late
// backend appears (KOSD-C-116). A zero-backend call therefore yields exactly
// that material, with empty registration arrays.
func Documents(spec Spec) ([]Document, error) {
	if spec.Namespace == "" {
		return nil, fmt.Errorf("controller backends need the installation namespace")
	}
	if len(spec.Backends) > 0 && spec.Install == "" {
		return nil, fmt.Errorf("controller backends name an empty install instance")
	}
	backendLabels := map[string]any{
		markers.ManagedBy:      write.ManagedByValue,
		ControllerBackendLabel: "true",
		InstallLabel:           spec.Install,
	}
	var documents []Document
	registrations := make([]map[string]any, 0, len(spec.Backends)+len(spec.RetainedRegistrations))
	bindings := make([]map[string]any, 0, len(spec.Backends)+len(spec.RetainedBindings))
	authority, err := certificateAuthority(spec.CertificateAuthority)
	if err != nil {
		return nil, err
	}
	for _, backend := range spec.Backends {
		if err := validateBackend(spec, backend); err != nil {
			return nil, err
		}
		issued, err := clientCertificate(authority, backend)
		if err != nil {
			return nil, err
		}
		clientSecret := backend.ServiceAccount + "-client"
		documents = append(documents,
			Document{
				GVR: schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"},
				Object: object("v1", "ServiceAccount", backend.ServiceAccount, backend.Namespace, map[string]any{
					"metadata": map[string]any{"labels": backendLabels},
				}),
			},
			Document{
				GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"},
				Object: object("v1", "Secret", clientSecret, backend.Namespace, map[string]any{
					"metadata": map[string]any{"labels": backendLabels},
					"type":     "kubernetes.io/tls",
					"data": map[string]any{
						CredentialClientCertKey: base64String(issued.certPEM),
						CredentialClientKeyKey:  base64String(issued.keyPEM),
						CredentialClientCAKey:   base64String(authority.certPEM),
					},
				}),
			},
			Document{
				GVR:    schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
				Object: backendDeployment(backend, clientSecret, backendLabels),
			},
			Document{
				GVR:    schema.GroupVersionResource{Version: "v1", Resource: "services"},
				Object: backendService(backend, backendLabels),
			},
		)
		documents = append(documents, backendAuthorization(backend, grantNamespaces(spec), backendLabels)...)
		registrations = append(registrations, map[string]any{
			"component":               backend.Component,
			"componentUID":            backend.ComponentUID,
			"identifier":              backend.Identifier,
			"controller":              backend.Controller,
			"install":                 spec.Install,
			"packageDigest":           backend.PackageDigest,
			"serviceAccount":          backend.ServiceAccount,
			"endpoint":                backend.Endpoint,
			"caBundle":                base64String(authority.certPEM),
			"permissionsVerified":     backend.PermissionsVerified,
			"permissionsProblem":      backend.PermissionsProblem,
			"permissionsUnverifiable": backend.PermissionsUnverifiable,
			"reads":                   readGrants(backend.Reads),
			"observedAt":              observationTime(spec.ObservedAt),
		})
		bindings = append(bindings, map[string]any{
			"install":           spec.Install,
			"controller":        backend.Controller,
			"serviceAccount":    backend.ServiceAccount,
			"namespace":         backend.Namespace,
			"certificateSHA256": issued.sha256,
			"enabled":           true,
		})
	}
	// A backend an unreadable declaration keeps in place stays registered with
	// its own last observation, which is why this round does not restamp it
	// (KOSD-C-102, KOSD-C-116).
	for _, retained := range spec.RetainedRegistrations {
		registrations = append(registrations, map[string]any{
			"component":               retained.Component,
			"componentUID":            retained.ComponentUID,
			"identifier":              retained.Identifier,
			"controller":              retained.Controller,
			"install":                 retained.Install,
			"packageDigest":           retained.PackageDigest,
			"serviceAccount":          retained.ServiceAccount,
			"endpoint":                retained.Endpoint,
			"caBundle":                retained.CABundle,
			"permissionsVerified":     retained.PermissionsVerified,
			"permissionsProblem":      retained.PermissionsProblem,
			"permissionsUnverifiable": retained.PermissionsUnverifiable,
			"reads":                   retained.Reads,
			"observedAt":              retained.ObservedAt,
		})
	}
	for _, retained := range spec.RetainedBindings {
		bindings = append(bindings, map[string]any{
			"install":           retained.Install,
			"controller":        retained.Controller,
			"serviceAccount":    retained.ServiceAccount,
			"namespace":         retained.Namespace,
			"certificateSHA256": retained.CertificateSHA256,
			"enabled":           retained.Enabled,
		})
	}
	serving, err := servingCertificate(spec.ServingCertificate, "kos-control-plane-credential",
		[]string{ControlPlaneName, ControlPlaneName + "." + spec.Namespace, ControlPlaneName + "." + spec.Namespace + ".svc"})
	if err != nil {
		return nil, err
	}
	kernelClient, err := servingCertificate(spec.KernelCertificate, "kos-control-plane", nil)
	if err != nil {
		return nil, err
	}
	documents = append(documents, Document{
		GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"},
		Object: object("v1", "Secret", CredentialClientCASecret, spec.Namespace, map[string]any{
			"metadata": map[string]any{"labels": backendLabels},
			"type":     "Opaque",
			"data": map[string]any{
				CredentialClientCAKey:    base64String(authority.certPEM),
				CredentialClientCAKeyKey: base64String(authority.keyPEM),
			},
		}),
	}, Document{
		GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"},
		Object: object("v1", "Secret", CredentialServerSecret, spec.Namespace, map[string]any{
			"metadata": map[string]any{"labels": backendLabels},
			"type":     "kubernetes.io/tls",
			"data": map[string]any{
				CredentialClientCertKey: base64String(serving.certPEM),
				CredentialClientKeyKey:  base64String(serving.keyPEM),
			},
		}),
	}, Document{
		GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"},
		Object: object("v1", "Secret", KernelClientSecret, spec.Namespace, map[string]any{
			"metadata": map[string]any{"labels": backendLabels},
			"type":     "kubernetes.io/tls",
			"data": map[string]any{
				CredentialClientCertKey: base64String(kernelClient.certPEM),
				CredentialClientKeyKey:  base64String(kernelClient.keyPEM),
			},
		}),
	})
	runtimeData := map[string]any{ControllerRuntimeConfigKey: registrations}
	for key, value := range spec.ApprovalData {
		runtimeData[key] = rawConfigValue(value)
	}
	documents = append(documents,
		Document{
			GVR:    schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
			Object: configMap(ControllerRuntimeConfigMap, spec.Namespace, runtimeData, backendLabels),
		},
		Document{
			GVR:    schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
			Object: configMap(CredentialBindingConfigMap, spec.Namespace, map[string]any{CredentialBindingConfigKey: bindings}, backendLabels),
		},
	)
	return documents, nil
}

// observationTime renders the instant a round reconciled the backends, in the
// wire form the kernel parses. A zero instant renders an empty value, which the
// kernel treats as unobserved rather than as current evidence.
func observationTime(observed time.Time) string {
	if observed.IsZero() {
		return ""
	}
	return observed.UTC().Format(time.RFC3339)
}

// validateBackend refuses a backend the installation cannot run: an image
// without its digest, a malformed identity, or an endpoint that is not the
// private HTTPS base URL.
func validateBackend(spec Spec, backend Backend) error {
	if backend.Component == "" || backend.Identifier == "" || backend.Controller == "" {
		return fmt.Errorf("controller backend %q names an empty component, identifier or controller", backend.Controller)
	}
	if !DigestPinned(backend.Image) {
		return fmt.Errorf("controller backend %q image %q is not pinned by digest", backend.Controller, backend.Image)
	}
	for _, name := range []string{backend.ServiceAccount, backend.Namespace} {
		if problems := validation.IsDNS1123Subdomain(name); len(problems) > 0 {
			return fmt.Errorf("controller backend %q name %q is not a DNS name: %s", backend.Controller, name, problems[0])
		}
	}
	parsed, err := url.Parse(backend.Endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return fmt.Errorf("controller backend %q endpoint %q is not an https URL", backend.Controller, backend.Endpoint)
	}
	return nil
}

// backendDeployment runs one backend with its client certificate mounted
// read-only and no credential in the environment.
func backendDeployment(backend Backend, clientSecret string, backendLabels map[string]any) *unstructured.Unstructured {
	return object("apps/v1", "Deployment", backend.ServiceAccount, backend.Namespace, map[string]any{
		"metadata": map[string]any{"labels": backendLabels},
		"spec": map[string]any{
			"replicas": int64(1),
			// A replacement must stop the old pods before the new ones start;
			// a rolling update would let both instances run together
			// (KOSD-C-111, KOSD-C-127).
			"strategy": map[string]any{"type": "Recreate"},
			"selector": map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/name": backend.ServiceAccount}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{
					"app.kubernetes.io/name": backend.ServiceAccount,
					markers.ManagedBy:        write.ManagedByValue,
				}},
				"spec": map[string]any{
					"serviceAccountName": backend.ServiceAccount,
					"containers": []any{map[string]any{
						"name":  "controller",
						"image": backend.Image,
						"args": []any{
							"--address", ":8443",
							"--tls-cert", "/var/run/kos/client/tls.crt",
							"--tls-key", "/var/run/kos/client/tls.key",
							"--client-ca", "/var/run/kos/kernel/kernel-ca.crt",
							"--control-plane-url", "https://" + ControlPlaneName + "." + backend.Namespace + ".svc:" + strconv.Itoa(CredentialPort),
							"--control-plane-ca", "/var/run/kos/control-plane/ca.crt",
						},
						"ports": []any{map[string]any{"name": "https", "containerPort": int64(8443)}},
						"volumeMounts": []any{
							map[string]any{
								"name": "client-certificate", "mountPath": "/var/run/kos/client",
								"readOnly": true,
							},
							map[string]any{
								"name": "client-ca", "mountPath": "/var/run/kos/kernel",
								"readOnly": true,
							},
							map[string]any{
								"name": "control-plane-ca", "mountPath": "/var/run/kos/control-plane",
								"readOnly": true,
							},
						},
					}},
					"volumes": []any{
						map[string]any{
							"name": "client-certificate",
							"secret": map[string]any{
								"secretName": clientSecret,
								"items": []any{
									map[string]any{"key": CredentialClientCertKey, "path": "tls.crt"},
									map[string]any{"key": CredentialClientKeyKey, "path": "tls.key"},
									map[string]any{"key": CredentialClientCAKey, "path": "ca.crt"},
								},
							},
						},
						map[string]any{
							"name": "client-ca",
							"secret": map[string]any{
								"secretName": KernelClientSecret,
								"items": []any{
									map[string]any{"key": CredentialClientCertKey, "path": "kernel-ca.crt"},
								},
							},
						},
						map[string]any{
							"name": "control-plane-ca",
							"secret": map[string]any{
								"secretName": CredentialServerSecret,
								"items": []any{
									map[string]any{"key": CredentialClientCertKey, "path": "ca.crt"},
								},
							},
						},
					},
				},
			},
		},
	})
}

// configMap renders one installation-owned ConfigMap document.
// rawConfigValue is a ConfigMap value already encoded as its final string.
type rawConfigValue string

func configMap(name, namespace string, data map[string]any, backendLabels map[string]any) *unstructured.Unstructured {
	encoded := map[string]any{}
	for key, value := range data {
		if raw, ok := value.(rawConfigValue); ok {
			encoded[key] = string(raw)
			continue
		}
		serialized, err := jsonString(value)
		if err != nil {
			serialized = "[]"
		}
		encoded[key] = serialized
	}
	return object("v1", "ConfigMap", name, namespace, map[string]any{
		"metadata": map[string]any{"labels": backendLabels},
		"data":     encoded,
	})
}

// jsonString serializes one ConfigMap value; the arrays are documents, so a
// failure is a programming error rather than input.
func jsonString(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// clientCertificate returns the backend's already-issued identity or mints a
// new one. The installation is the authority (KOSD-C-113): the private entry
// trusts this certificate, and revoking the binding is what withdraws
// delivery. No authority key is kept in the cluster, so a stolen Secret cannot
// issue another identity.
func clientCertificate(authority certificate, backend Backend) (certificate, error) {
	if backend.ClientCertificate != nil {
		issued, err := certificateOf(*backend.ClientCertificate)
		if err == nil && signedBy(issued.certPEM, authority.certPEM) {
			return issued, nil
		}
		// Stored material from before the authority existed, or signed by
		// another one, can no longer be verified: the backend is reissued.
	}
	return issueClientCertificate(authority, backend)
}

// certificateAuthority returns the stored authority or mints one. The authority
// exists before the first backend, because the control plane mounts its
// certificate from the entry material alone (KOSD-C-116).
func certificateAuthority(existing *Certificate) (certificate, error) {
	if existing != nil {
		return certificateOf(*existing)
	}
	return issueSelfSigned("kos-controller-backends-ca", "", nil)
}

// issueClientCertificate mints one backend identity signed by the installation
// authority. The backend serves and dials with it, so it carries both usages
// and the names its peers verify.
func issueClientCertificate(authority certificate, backend Backend) (certificate, error) {
	caBlock, _ := pem.Decode(authority.certPEM)
	if caBlock == nil || caBlock.Type != "CERTIFICATE" {
		return certificate{}, fmt.Errorf("the certificate authority is not a PEM certificate")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		return certificate{}, fmt.Errorf("parse the certificate authority: %w", err)
	}
	keyBlock, _ := pem.Decode(authority.keyPEM)
	if keyBlock == nil {
		return certificate{}, fmt.Errorf("the certificate authority key is not PEM")
	}
	caKey, err := x509.ParseECPrivateKey(keyBlock.Bytes)
	if err != nil {
		return certificate{}, fmt.Errorf("parse the certificate authority key: %w", err)
	}
	if !caKey.PublicKey.Equal(caCert.PublicKey) {
		return certificate{}, fmt.Errorf("the certificate authority key does not match its certificate")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return certificate{}, fmt.Errorf("%q key: %w", backend.ServiceAccount, err)
	}
	notAfter := time.Now().AddDate(1, 0, 0)
	if caCert.NotAfter.Before(notAfter) {
		notAfter = caCert.NotAfter
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: backend.ServiceAccount, Organization: organizationSlice(backend.Namespace)},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		// One identity serves both directions of the private conversation:
		// the backend presents it as a client and serves its own endpoint with
		// it, so both usages are granted and the names its peers verify are in
		// the certificate (KOSD-C-112, KOSD-C-113).
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		DNSNames: []string{
			backend.ServiceAccount,
			backend.ServiceAccount + "." + backend.Namespace,
			backend.ServiceAccount + "." + backend.Namespace + ".svc",
		},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		return certificate{}, fmt.Errorf("%q certificate: %w", backend.ServiceAccount, err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return certificate{}, fmt.Errorf("%q key encoding: %w", backend.ServiceAccount, err)
	}
	digest := sha256.Sum256(der)
	return certificate{
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		caPEM:   authority.certPEM,
		sha256:  hex.EncodeToString(digest[:]),
	}, nil
}

// signedBy reports whether one stored certificate verifies against the
// authority.
func signedBy(certPEM, caPEM []byte) bool {
	certBlock, _ := pem.Decode(certPEM)
	caBlock, _ := pem.Decode(caPEM)
	if certBlock == nil || caBlock == nil {
		return false
	}
	cert, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return false
	}
	ca, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		return false
	}
	return cert.CheckSignatureFrom(ca) == nil
}

// servingCertificate returns the already-issued serving identity or mints one.
func servingCertificate(existing *Certificate, name string, dnsNames []string) (certificate, error) {
	if existing != nil {
		return certificateOf(*existing)
	}
	return issueSelfSigned(name, "", dnsNames)
}

// certificateOf derives the fingerprint and trust anchor of stored material.
func certificateOf(stored Certificate) (certificate, error) {
	block, _ := pem.Decode(stored.CertPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		return certificate{}, fmt.Errorf("stored certificate is not a PEM certificate")
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return certificate{}, fmt.Errorf("parse the stored certificate: %w", err)
	}
	keyBlock, _ := pem.Decode(stored.KeyPEM)
	if keyBlock == nil {
		return certificate{}, fmt.Errorf("stored key is not PEM")
	}
	digest := sha256.Sum256(block.Bytes)
	return certificate{
		certPEM: stored.CertPEM,
		keyPEM:  stored.KeyPEM,
		caPEM:   stored.CertPEM,
		sha256:  hex.EncodeToString(digest[:]),
	}, nil
}

// issueSelfSigned mints one self-signed identity with the given common name.
func issueSelfSigned(name, organization string, dnsNames []string) (certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return certificate{}, fmt.Errorf("%q key: %w", name, err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name, Organization: organizationSlice(organization)},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().AddDate(1, 0, 0),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		// One identity serves both directions of the private conversation:
		// the backend presents it as a client and the control plane presents
		// its own as a server, so both usages are granted and the names the
		// peer verifies are in the certificate (KOSD-C-112, KOSD-C-113).
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		DNSNames:              dnsNames,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return certificate{}, fmt.Errorf("%q certificate: %w", name, err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return certificate{}, fmt.Errorf("%q key encoding: %w", name, err)
	}
	digest := sha256.Sum256(der)
	return certificate{
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		caPEM:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		sha256:  hex.EncodeToString(digest[:]),
	}, nil
}

// base64String encodes one Secret value.
func base64String(value []byte) string {
	return base64.StdEncoding.EncodeToString(value)
}

// backendService exposes the backend's private HTTPS endpoint to the kernel
// inside the cluster.
func backendService(backend Backend, backendLabels map[string]any) *unstructured.Unstructured {
	return object("v1", "Service", backend.ServiceAccount, backend.Namespace, map[string]any{
		"metadata": map[string]any{"labels": backendLabels},
		"spec": map[string]any{
			"selector": map[string]any{"app.kubernetes.io/name": backend.ServiceAccount},
			"ports": []any{map[string]any{
				"name": "https", "port": int64(8443), "targetPort": int64(8443),
			}},
		},
	})
}

// backendAuthorization renders the grants exactly as the declaration names
// them: write on the managed classes, read on the declared read scope, and
// nothing else (KOSD-C-106 to KOSD-C-108, KOSD-C-118). The same rules serve a
// first-party and a third-party controller, because they come from the
// declaration.
//
// Namespaced classes are granted in every namespace the installation approved
// - its own and the declared application namespaces - by one Role and
// RoleBinding per namespace; a single Role in the backend's own namespace
// would leave the application namespaces the controller actually writes
// unauthorized (KOSD-C-107). Cluster-scoped classes are granted by a
// ClusterRole and ClusterRoleBinding, because a Role grants nothing outside
// its namespace.
func backendAuthorization(backend Backend, namespaces []string, backendLabels map[string]any) []Document {
	namespaced := Backend{
		Manages:  namespacedClasses(backend.Manages),
		Observes: namespacedClasses(backend.Observes),
		Reads:    namespacedClasses(backend.Reads),
	}
	clusterScoped := Backend{
		Manages:  clusterScopedClasses(backend.Manages),
		Observes: clusterScopedClasses(backend.Observes),
		Reads:    clusterScopedClasses(backend.Reads),
	}
	var documents []Document
	for _, namespace := range namespaces {
		rules := backendRules(namespaced, namespace)
		if len(rules) == 0 {
			continue
		}
		documents = append(documents,
			Document{
				GVR: schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"},
				Object: object("rbac.authorization.k8s.io/v1", "Role", backend.ServiceAccount, namespace, map[string]any{
					"metadata": map[string]any{"labels": backendLabels},
					"rules":    rules,
				}),
			},
			Document{
				GVR: schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
				Object: object("rbac.authorization.k8s.io/v1", "RoleBinding", backend.ServiceAccount, namespace, map[string]any{
					"metadata": map[string]any{"labels": backendLabels},
					"roleRef": map[string]any{
						"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": backend.ServiceAccount,
					},
					"subjects": []any{map[string]any{
						"kind": "ServiceAccount", "name": backend.ServiceAccount, "namespace": backend.Namespace,
					}},
				}),
			},
		)
	}
	if rules := backendRules(clusterScoped, ""); len(rules) > 0 {
		documents = append(documents,
			Document{
				GVR: schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"},
				Object: object("rbac.authorization.k8s.io/v1", "ClusterRole", backend.ServiceAccount, "", map[string]any{
					"metadata": map[string]any{"labels": backendLabels},
					"rules":    rules,
				}),
			},
			Document{
				GVR: schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"},
				Object: object("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", backend.ServiceAccount, "", map[string]any{
					"metadata": map[string]any{"labels": backendLabels},
					"roleRef": map[string]any{
						"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": backend.ServiceAccount,
					},
					"subjects": []any{map[string]any{
						"kind": "ServiceAccount", "name": backend.ServiceAccount, "namespace": backend.Namespace,
					}},
				}),
			},
		)
	}
	return documents
}

// backendRules renders the write and read grants of one scope and namespace, or
// nothing when the backend declares no class there. Reading is granted only for
// the declared read scope: an observed class triggers a round but carries no
// read grant of its own (KOSD-C-078, KOSD-C-118). Main-resource verbs are
// granted only to an exclusive class; a shared class gets at most its status
// subresource and the explicitly approved single-object delete exception
// (KOSD-C-107).
func backendRules(backend Backend, namespace string) []any {
	exclusive := make([]Class, 0)
	status := make([]Class, 0)
	deletes := make([]Class, 0)
	for _, class := range backend.Manages {
		if class.Exclusive {
			exclusive = append(exclusive, class)
		}
		if class.Status {
			status = append(status, class)
		}
		if !class.Exclusive && namespace != "" && containsString(class.DeleteNamespaces, namespace) {
			deletes = append(deletes, class)
		}
	}
	rules := []any{}
	if write := classRules(exclusive, []any{"create", "update", "patch"}); len(write) > 0 {
		rules = append(rules, write...)
	}
	if write := classSubresourceRules(status, "status", []any{"update", "patch"}); len(write) > 0 {
		rules = append(rules, write...)
	}
	if write := classRules(deletes, []any{"delete"}); len(write) > 0 {
		rules = append(rules, write...)
	}
	reads := make([]Class, 0, len(backend.Reads))
	for _, class := range backend.Reads {
		if class.Namespaced && len(class.ReadNamespaces) > 0 && !containsString(class.ReadNamespaces, namespace) {
			continue
		}
		reads = append(reads, class)
	}
	if read := classRules(reads, []any{"get", "list", "watch"}); len(read) > 0 {
		rules = append(rules, read...)
	}
	return rules
}

// readGrants renders the read classes as registration entries: the exact
// resource and the scope its grant lives in (KOSD-C-118).
func readGrants(classes []Class) []ReadGrant {
	grants := make([]ReadGrant, 0, len(classes))
	for _, class := range classes {
		if class.Resource == "" {
			continue
		}
		scope := "Cluster"
		if class.Namespaced {
			scope = "Namespaced"
		}
		var namespaces []string
		if class.Namespaced && len(class.ReadNamespaces) > 0 {
			namespaces = append([]string(nil), class.ReadNamespaces...)
		}
		grants = append(grants, ReadGrant{
			Group: class.Group, Resource: class.Resource, Scope: scope, Namespaces: namespaces,
		})
	}
	return grants
}

// namespacedClasses keeps the classes a Role can grant.
func namespacedClasses(classes []Class) []Class {
	return classesOfScope(classes, true)
}

// clusterScopedClasses keeps the classes only a ClusterRole can grant.
func clusterScopedClasses(classes []Class) []Class {
	return classesOfScope(classes, false)
}

// classesOfScope filters the classes by the scope their authorization needs.
func classesOfScope(classes []Class, namespaced bool) []Class {
	kept := make([]Class, 0, len(classes))
	for _, class := range classes {
		if class.Namespaced == namespaced {
			kept = append(kept, class)
		}
	}
	return kept
}

// classRules groups declared classes by API group into one rule each.
func classRules(classes []Class, verbs []any) []any {
	byGroup := map[string][]string{}
	order := []string{}
	for _, class := range classes {
		if class.Resource == "" {
			continue
		}
		if _, seen := byGroup[class.Group]; !seen {
			order = append(order, class.Group)
		}
		byGroup[class.Group] = append(byGroup[class.Group], class.Resource)
	}
	rules := make([]any, 0, len(order))
	for _, group := range order {
		resources := make([]any, 0, len(byGroup[group]))
		for _, resource := range byGroup[group] {
			resources = append(resources, resource)
		}
		rules = append(rules, map[string]any{
			"apiGroups": []any{group},
			"resources": resources,
			"verbs":     verbs,
		})
	}
	return rules
}

// classSubresourceRules groups classes by API group into one rule per
// subresource (KOSD-C-107).
func classSubresourceRules(classes []Class, subresource string, verbs []any) []any {
	scoped := make([]Class, 0, len(classes))
	for _, class := range classes {
		copied := class
		if copied.Resource != "" {
			copied.Resource = copied.Resource + "/" + subresource
		}
		scoped = append(scoped, copied)
	}
	return classRules(scoped, verbs)
}

// containsString reports whether list contains value.
func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// organizationSlice keeps the certificate subject shape stable when no
// organization is named.
func organizationSlice(organization string) []string {
	if organization == "" {
		return nil
	}
	return []string{organization}
}

// grantNamespaces lists the namespaces the installation may write namespaced
// permissions in: its own and the namespaces the applications declared.
func grantNamespaces(spec Spec) []string {
	namespaces := append([]string{spec.Namespace}, spec.Applications...)
	sort.Strings(namespaces)
	return namespaces
}

// object builds a document around metadata and the fields a caller adds.
func object(apiVersion, kind, name, namespace string, fields map[string]any) *unstructured.Unstructured {
	manifest := map[string]any{
		"apiVersion": apiVersion,
		"kind":       kind,
	}
	metadata := map[string]any{"name": name}
	if namespace != "" {
		metadata["namespace"] = namespace
	}
	manifest["metadata"] = metadata
	for key, value := range fields {
		if key == "metadata" {
			for metadataKey, metadataValue := range value.(map[string]any) {
				metadata[metadataKey] = metadataValue
			}
			continue
		}
		manifest[key] = value
	}
	return &unstructured.Unstructured{Object: manifest}
}
