package windowverification

import (
	"encoding/json"
	"fmt"
	"strconv"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// Document is one rendered object and the resource it is written through.
type Document struct {
	GVR    schema.GroupVersionResource
	Object *unstructured.Unstructured
}

// Spec is the installation-owned material of the private window token check:
// the authority, the serving identity and the current registration document.
// The installation identity is the only writer of all three (KOSD-C-131).
type Spec struct {
	Namespace            string
	Install              string
	CertificateAuthority *Certificate
	ServingCertificate   *Certificate
	Bindings             []Binding
}

// ApprovalInput is the four-value approval the installation identity has
// already verified, plus the backend workload identity it resolved from the
// target Application.
type ApprovalInput struct {
	Install              string
	EnableID             string
	SystemComponentUID   string
	PackageDigest        string
	AppID                string
	ApplicationUID       string
	ApplicationNamespace string
	ApplicationName      string
	ServiceAccount       string
	ServiceAccountUID    string
}

// Documents renders the authority, the serving identity and the registration
// document. The install command pre-creates it with empty registrations so
// the control plane can mount the private entry before the first approval.
func Documents(spec Spec) ([]Document, error) {
	if spec.Namespace == "" {
		return nil, fmt.Errorf("window verification needs the installation namespace")
	}
	labels := map[string]any{
		markers.ManagedBy: write.ManagedByValue,
	}
	authority, err := EnsureAuthority(spec.CertificateAuthority)
	if err != nil {
		return nil, err
	}
	serving, err := EnsureServing(spec.ServingCertificate, spec.Namespace)
	if err != nil {
		return nil, err
	}
	bindings := spec.Bindings
	if bindings == nil {
		bindings = []Binding{}
	}
	encoded, err := json.Marshal(bindings)
	if err != nil {
		return nil, fmt.Errorf("encode window-verification bindings: %w", err)
	}
	return []Document{
		{
			GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"},
			Object: object("v1", "Secret", ClientCASecret, spec.Namespace, map[string]any{
				"metadata": map[string]any{"labels": labels},
				"type":     "Opaque",
				"data": map[string]any{
					ClientCAKey:    base64String(authority.certPEM),
					ClientCAKeyKey: base64String(authority.keyPEM),
				},
			}),
		},
		{
			GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"},
			Object: object("v1", "Secret", ServerSecret, spec.Namespace, map[string]any{
				"metadata": map[string]any{"labels": labels},
				"type":     "kubernetes.io/tls",
				"data": map[string]any{
					ServerCertKey: base64String(serving.certPEM),
					ServerKeyKey:  base64String(serving.keyPEM),
				},
			}),
		},
		{
			GVR: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
			Object: object("v1", "ConfigMap", BindingsConfigMap, spec.Namespace, map[string]any{
				"metadata": map[string]any{"labels": labels},
				"data":     map[string]any{BindingsKey: string(encoded)},
			}),
		},
	}, nil
}

// ClientSecretName is the delivered identity secret of one approved
// application.
func ClientSecretName(appID string) string {
	return appID + ClientSecretSuffix
}

// VerificationAddress is the private HTTPS address the approved backend
// dials. It is never exposed to a browser, the BFF or the asset entry
// (KOSD-C-131).
func VerificationAddress(namespace string) string {
	return "https://" + ControlPlaneName + "." + namespace + ".svc:" +
		strconv.Itoa(Port) + Path
}

// Approve writes one effective registration and mints the dedicated client
// identity of its backend. A repeated approval of the same component and
// application replaces the earlier registration, so the previous certificate
// stops being accepted (KOSD-C-131).
func Approve(bindings []Binding, authority Certificate, input ApprovalInput) ([]Binding, Certificate, string, error) {
	issued, err := IssueClient(authority, input.ServiceAccount, input.ApplicationNamespace)
	if err != nil {
		return nil, Certificate{}, "", err
	}
	binding := Binding{
		Install:              input.Install,
		EnableID:             input.EnableID,
		SystemComponentUID:   input.SystemComponentUID,
		PackageDigest:        input.PackageDigest,
		AppID:                input.AppID,
		ApplicationUID:       input.ApplicationUID,
		ApplicationNamespace: input.ApplicationNamespace,
		ApplicationName:      input.ApplicationName,
		ServiceAccount:       input.ServiceAccount,
		ServiceAccountUID:    input.ServiceAccountUID,
		ClientSecret:         ClientSecretName(input.AppID),
		CertificateSHA256:    issued.sha256,
		Enabled:              true,
	}
	updated := make([]Binding, 0, len(bindings)+1)
	replaced := false
	for _, existing := range bindings {
		if existing.SystemComponentUID == binding.SystemComponentUID && existing.AppID == binding.AppID {
			if !replaced {
				updated = append(updated, binding)
				replaced = true
			}
			continue
		}
		updated = append(updated, existing)
	}
	if !replaced {
		updated = append(updated, binding)
	}
	return updated, Certificate{CertPEM: issued.certPEM, KeyPEM: issued.keyPEM}, issued.sha256, nil
}

// Revoke withdraws the registration of one component and application. The
// withdrawn entry stays in the document as a record, but no certificate it
// named is accepted any more.
func Revoke(bindings []Binding, systemComponentUID, appID string) ([]Binding, bool) {
	updated := make([]Binding, 0, len(bindings))
	revoked := false
	for _, existing := range bindings {
		if existing.SystemComponentUID == systemComponentUID && existing.AppID == appID {
			if existing.Enabled {
				existing.Enabled = false
				revoked = true
			}
			existing.CertificateSHA256 = ""
		}
		updated = append(updated, existing)
	}
	return updated, revoked
}

// object builds one document around metadata and caller-provided fields.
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
