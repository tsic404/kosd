package windowverification

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"time"
)

// Certificate is one issued identity. The installation identity mints these;
// the control plane reads the trusted authority and serves the server
// identity (KOSD-C-131).
type Certificate struct {
	CertPEM []byte
	KeyPEM  []byte
}

// IssuedCertificate pairs the PEM material of one issued identity with the
// fingerprint its registration records.
type IssuedCertificate struct {
	certPEM []byte
	keyPEM  []byte
	caPEM   []byte
	sha256  string
}

// CertificateFromPEM accepts stored identity material a caller already holds.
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

// EnsureAuthority returns the stored authority or mints one. The authority
// exists before any approval, because the control plane mounts the trust
// bundle alone from the entry material (KOSD-C-131).
func EnsureAuthority(existing *Certificate) (IssuedCertificate, error) {
	if existing != nil {
		return certificateOf(*existing)
	}
	return issueSelfSigned("kos-window-verification-ca", nil, true)
}

// EnsureServing returns the stored serving identity or mints one for the
// control-plane service.
func EnsureServing(existing *Certificate, namespace string) (IssuedCertificate, error) {
	if existing != nil {
		return certificateOf(*existing)
	}
	return issueSelfSigned("kos-control-plane-window-verification", []string{
		ControlPlaneName,
		ControlPlaneName + "." + namespace,
		ControlPlaneName + "." + namespace + ".svc",
	}, false)
}

// IssueClient mints the dedicated client identity for one approved backend.
// Only that workload receives the private key (KOSD-C-131).
func IssueClient(authority Certificate, serviceAccount, namespace string) (IssuedCertificate, error) {
	issued, err := certificateOf(authority)
	if err != nil {
		return IssuedCertificate{}, err
	}
	return issueSigned(issued, serviceAccount, namespace, []string{
		serviceAccount,
		serviceAccount + "." + namespace,
		serviceAccount + "." + namespace + ".svc",
	}, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
}

// CertificatePEM returns the certificate PEM of an issued identity.
func (c IssuedCertificate) CertificatePEM() []byte { return c.certPEM }

// KeyPEM returns the private key PEM of an issued identity.
func (c IssuedCertificate) KeyPEM() []byte { return c.keyPEM }

// Fingerprint returns the SHA-256 fingerprint a registration records.
func (c IssuedCertificate) Fingerprint() string { return c.sha256 }

// certificateOf derives the fingerprint and trust anchor of stored material.
func certificateOf(stored Certificate) (IssuedCertificate, error) {
	block, _ := pem.Decode(stored.CertPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		return IssuedCertificate{}, fmt.Errorf("stored certificate is not a PEM certificate")
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return IssuedCertificate{}, fmt.Errorf("parse the stored certificate: %w", err)
	}
	keyBlock, _ := pem.Decode(stored.KeyPEM)
	if keyBlock == nil {
		return IssuedCertificate{}, fmt.Errorf("stored key is not PEM")
	}
	digest := sha256.Sum256(block.Bytes)
	return IssuedCertificate{
		certPEM: stored.CertPEM,
		keyPEM:  stored.KeyPEM,
		caPEM:   stored.CertPEM,
		sha256:  hex.EncodeToString(digest[:]),
	}, nil
}

// issueSigned mints one identity signed by the installation authority.
func issueSigned(authority IssuedCertificate, commonName, organization string, dnsNames []string, usages []x509.ExtKeyUsage) (IssuedCertificate, error) {
	caBlock, _ := pem.Decode(authority.certPEM)
	if caBlock == nil || caBlock.Type != "CERTIFICATE" {
		return IssuedCertificate{}, fmt.Errorf("the certificate authority is not a PEM certificate")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("parse the certificate authority: %w", err)
	}
	keyBlock, _ := pem.Decode(authority.keyPEM)
	if keyBlock == nil {
		return IssuedCertificate{}, fmt.Errorf("the certificate authority key is not PEM")
	}
	caKey, err := x509.ParseECPrivateKey(keyBlock.Bytes)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("parse the certificate authority key: %w", err)
	}
	if !caKey.PublicKey.Equal(caCert.PublicKey) {
		return IssuedCertificate{}, fmt.Errorf("the certificate authority key does not match its certificate")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("%q key: %w", commonName, err)
	}
	notAfter := time.Now().AddDate(1, 0, 0)
	if caCert.NotAfter.Before(notAfter) {
		notAfter = caCert.NotAfter
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: commonName, Organization: organizationSlice(organization)},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		DNSNames:     dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("%q certificate: %w", commonName, err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("%q key encoding: %w", commonName, err)
	}
	digest := sha256.Sum256(der)
	return IssuedCertificate{
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		caPEM:   authority.certPEM,
		sha256:  hex.EncodeToString(digest[:]),
	}, nil
}

// issueSelfSigned mints one self-signed identity with the given common name.
func issueSelfSigned(name string, dnsNames []string, authority bool) (IssuedCertificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("%q key: %w", name, err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().AddDate(1, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:              dnsNames,
		BasicConstraintsValid: authority,
		IsCA:                  authority,
	}
	if authority {
		template.KeyUsage |= x509.KeyUsageCertSign
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("%q certificate: %w", name, err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return IssuedCertificate{}, fmt.Errorf("%q key encoding: %w", name, err)
	}
	digest := sha256.Sum256(der)
	return IssuedCertificate{
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		caPEM:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		sha256:  hex.EncodeToString(digest[:]),
	}, nil
}

// organizationSlice keeps an empty organization empty, not one blank entry.
func organizationSlice(organization string) []string {
	if organization == "" {
		return nil
	}
	return []string{organization}
}

// base64String encodes one Secret value.
func base64String(value []byte) string {
	return base64.StdEncoding.EncodeToString(value)
}
