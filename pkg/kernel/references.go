package kernel

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// referenceResolver answers the reference gate's two questions over the kernel
// projection: the references a class declares and where its objects live
// (C-98). A kernel class resolves through the kernel's kind table; an extension
// class resolves through the served declaration.
type referenceResolver struct {
	projection *Projection
}

// Class implements reference.Resolver.
func (r referenceResolver) Class(group, kind string) (reference.Class, bool) {
	if r.projection == nil {
		return reference.Class{}, false
	}
	class, ok := r.projection.ObjectClass(group, kind)
	if !ok {
		return reference.Class{}, false
	}
	return reference.Class{
		Group:      group,
		Kind:       kind,
		Versions:   class.Versions,
		Resource:   class.Resource,
		Namespaced: class.Namespaced,
		References: class.References,
	}, true
}

// Resource implements reference.Resolver.
func (r referenceResolver) Resource(group, kind string) (schema.GroupVersionResource, bool) {
	if group == api.Group {
		name, ok := api.ResourceName(kind)
		if !ok {
			return schema.GroupVersionResource{}, false
		}
		return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: name}, true
	}
	class, ok := r.Class(group, kind)
	if !ok || len(class.Versions) == 0 {
		return schema.GroupVersionResource{}, false
	}
	return schema.GroupVersionResource{Group: group, Version: class.Versions[0], Resource: class.Resource}, true
}

// referenceGateWithOrdering combines the stored-reference gate with the pending
// writes and the release step (C-101). The volume gate uses only the stored
// answers; the application gate also settles the pending writes.
type referenceGateWithOrdering struct {
	stored referenceGate
	order  *reference.Service
}

// Referrers implements volume.ReferenceGate and the application stored scan.
func (g referenceGateWithOrdering) Referrers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	return g.stored.Referrers(ctx, target)
}

// PendingBlockers implements app.ReferencePending.
func (g referenceGateWithOrdering) PendingBlockers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	if g.order == nil {
		return nil, nil
	}
	return g.order.PendingBlockers(ctx, target)
}

// Release implements app.ReferenceRelease.
func (g referenceGateWithOrdering) Release(ctx context.Context, target write.Ref, stored func(context.Context) ([]v1beta1.ObjectRef, error), release func() error) ([]v1beta1.ObjectRef, error) {
	if g.order == nil {
		referrers, err := stored(ctx)
		if err != nil {
			return nil, err
		}
		if len(referrers) > 0 {
			return referrers, nil
		}
		return nil, release()
	}
	return g.order.Release(ctx, target, stored, release)
}

// webhookEndpoint builds the admission endpoint the running kernel calls and a
// self-signed certificate it trusts. The endpoint path carries a token this
// process minted, so a listener reachable without it answers 404 (C-99, C-100).
// A Service reference is the shape a real deployment uses: the running kernel
// does not promise to resolve a cluster DNS name from a URL.
func webhookEndpoint(address, publicURL, serviceRef string) (reference.WebhookEndpoint, *tls.Certificate, error) {
	if address == "" {
		return reference.WebhookEndpoint{}, nil, nil
	}
	token, err := endpointToken()
	if err != nil {
		return reference.WebhookEndpoint{}, nil, err
	}
	path := reference.WebhookPath + "/" + token
	if serviceRef != "" {
		service, err := parseWebhookService(serviceRef)
		if err != nil {
			return reference.WebhookEndpoint{}, nil, err
		}
		service.Path = path
		host := service.Name + "." + service.Namespace + ".svc"
		certificate, bundle, err := selfSignedCertificate(host)
		if err != nil {
			return reference.WebhookEndpoint{}, nil, err
		}
		return reference.WebhookEndpoint{Service: service, CABundle: bundle}, &certificate, nil
	}
	if publicURL == "" {
		return reference.WebhookEndpoint{}, nil, errors.New("a served reference webhook needs its address")
	}
	parsed, err := url.Parse(publicURL)
	if err != nil || parsed.Host == "" {
		return reference.WebhookEndpoint{}, nil, fmt.Errorf("parse the reference webhook URL %q: %w", publicURL, err)
	}
	certificate, bundle, err := selfSignedCertificate(parsed.Hostname())
	if err != nil {
		return reference.WebhookEndpoint{}, nil, err
	}
	full := strings.TrimSuffix(publicURL, "/") + path
	return reference.WebhookEndpoint{URL: full, CABundle: bundle}, &certificate, nil
}

// parseWebhookService reads the "namespace/name:port" form of the endpoint a
// deployment publishes.
func parseWebhookService(value string) (*reference.WebhookService, error) {
	qualified, portText, found := strings.Cut(value, ":")
	if !found {
		return nil, fmt.Errorf("reference webhook service %q needs a port", value)
	}
	namespace, name, found := strings.Cut(qualified, "/")
	if !found || namespace == "" || name == "" {
		return nil, fmt.Errorf("reference webhook service %q needs namespace/name", value)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		return nil, fmt.Errorf("reference webhook service %q has an invalid port", value)
	}
	return &reference.WebhookService{Namespace: namespace, Name: name, Port: int32(port)}, nil
}

// endpointToken mints the unguessable path segment of this process's endpoint.
func endpointToken() (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

// selfSignedCertificate mints the process's webhook serving certificate. The
// CA bundle is the certificate itself: the process installs it into the
// admission configuration it writes, so the running kernel trusts exactly this
// process (C-99).
func selfSignedCertificate(host string) (tls.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "kosd reference admission"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           nil,
	}
	if host != "" && host != "localhost" {
		template.DNSNames = append(template.DNSNames, host, host+".cluster.local")
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	certificate, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encoded}), privateKeyPEM(key))
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	return certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encoded}), nil
}

// privateKeyPEM renders one ECDSA private key.
func privateKeyPEM(key *ecdsa.PrivateKey) []byte {
	encoded, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: encoded})
}

// webhookOf returns the endpoint as the install pass needs it, or nil when the
// process serves none (C-99).
func webhookOf(endpoint reference.WebhookEndpoint) *reference.WebhookEndpoint {
	if endpoint.URL == "" && endpoint.Service == nil {
		return nil
	}
	return &endpoint
}
