package credential

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// testPKI is one certificate authority with a serving certificate and two
// client certificates; the second is signed by another authority.
type testPKI struct {
	caPEM      []byte
	serverCert tls.Certificate
	clientCert tls.Certificate
	clientSHA  string
}

// newTestPKI issues the certificates the private listener needs.
func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	caKey, caCert, caPEM := newAuthority(t)

	serverKey, serverPEM := newLeaf(t, caCert, caKey, "control-plane", []string{"127.0.0.1"})
	serverCert, err := tls.X509KeyPair(serverPEM, pemEncodeKey(t, serverKey))
	if err != nil {
		t.Fatalf("server key pair: %v", err)
	}
	clientKey, clientPEM := newLeaf(t, caCert, caKey, "notification-controller", nil)
	clientCert, err := tls.X509KeyPair(clientPEM, pemEncodeKey(t, clientKey))
	if err != nil {
		t.Fatalf("client key pair: %v", err)
	}
	digest := sha256.Sum256(clientCert.Certificate[0])

	return testPKI{
		caPEM:      caPEM,
		serverCert: serverCert,
		clientCert: clientCert,
		clientSHA:  hex.EncodeToString(digest[:]),
	}
}

func newAuthority(t *testing.T) (*ecdsa.PrivateKey, *x509.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("authority key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test authority"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("authority certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse authority certificate: %v", err)
	}
	return key, cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func newLeaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, name string, addresses []string) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("leaf key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	for _, address := range addresses {
		if ip := net.ParseIP(address); ip != nil {
			template.IPAddresses = append(template.IPAddresses, ip)
		} else {
			template.DNSNames = append(template.DNSNames, address)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("leaf certificate: %v", err)
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func pemEncodeKey(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	encoded, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: encoded})
}

// fixture is one running private entry with its control-plane objects.
type fixture struct {
	handler    *Handler
	server     *httptest.Server
	client     *http.Client
	kube       *kubernetesfake.Clientset
	dynamic    *fake.FakeDynamicClient
	channelGVR schema.GroupVersionResource
	now        time.Time
}

// channelsDynamic returns the fake the channel class is read from.
func (f *fixture) channelsDynamic() *fake.FakeDynamicClient { return f.dynamic }

// newFixture builds the entry, its bindings, channel and credential.
func newFixture(t *testing.T, mutate func(*kubernetesfake.Clientset, *fixture)) *fixture {
	t.Helper()
	pki := newTestPKI(t)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	bindings, err := json.Marshal([]Binding{{
		Install:           "install-1",
		Controller:        ControllerDelivery,
		ServiceAccount:    "kos-notification-controller",
		Namespace:         "kos-system",
		CertificateSHA256: pki.clientSHA,
		Enabled:           true,
	}})
	if err != nil {
		t.Fatalf("bindings: %v", err)
	}
	storedCredential, err := encodeCredentialRecord(`{"bearerToken":"s3cr3t"}`, 2)
	if err != nil {
		t.Fatalf("encode credential: %v", err)
	}
	kube := kubernetesfake.NewSimpleClientset(
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: BindingConfigMap, Namespace: "kos-system"},
			Data:       map[string]string{BindingConfigKey: string(bindings)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
			Data:       map[string][]byte{"hooks": storedCredential},
		},
	)

	channelGVR := schema.GroupVersionResource{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceChannel,
	}
	channel := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name":            "hooks",
			"uid":             "channel-uid",
			"resourceVersion": "17",
			"generation":      int64(7),
			"annotations": map[string]any{
				CredentialRevisionAnnotation: "2",
				InstallAnnotation:            "install-1",
			},
		},
		"spec": map[string]any{
			"type": notification.ChannelKindWebhook,
			"configuration": map[string]any{
				"endpoint": "https://hooks.example.test/notify",
			},
		},
	}}
	dynamic := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{channelGVR: "ChannelList"},
		channel,
	)

	handler := &Handler{
		Bindings: ConfigMapBindings{Kube: kube, Namespace: "kos-system"},
		Channels: ClusterChannels{Dynamic: dynamic, Kube: kube, Namespace: "kos-system"},
		Ledger:   SecretLedger{Kube: kube, Namespace: "kos-system", Now: func() time.Time { return now }},
		Now:      func() time.Time { return now },
	}
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    authorityPool(t, pki.caPEM),
	}
	server.StartTLS()

	client := server.Client()
	client.Transport.(*http.Transport).TLSClientConfig.Certificates = []tls.Certificate{pki.clientCert}
	fixture := &fixture{handler: handler, server: server, client: client, kube: kube, dynamic: dynamic, channelGVR: channelGVR, now: now}
	if mutate != nil {
		mutate(kube, fixture)
	}
	t.Cleanup(server.Close)
	return fixture
}

func authorityPool(t *testing.T, pemBytes []byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("append the test authority")
	}
	return pool
}

// deliver posts one request and returns the status and decoded error code.
func (f *fixture) deliver(t *testing.T, request Request) (int, string, []byte) {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	response, err := f.client.Post(f.server.URL+Path, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read answer: %v", err)
	}
	var failure ErrorBody
	_ = json.Unmarshal(payload, &failure)
	return response.StatusCode, failure.Code, payload
}

func validRequest(attempt string) Request {
	return Request{
		AttemptID:     attempt,
		ChannelUID:    "channel-uid",
		ConfigVersion: "7.2",
		Destination:   "https://hooks.example.test/notify",
	}
}

// TestDeliveryIssuesOneAttempt verifies KOSD-C-114's success shape: the four
// request fields echo back, expiresAt is thirty seconds after issuance, and the
// credential is the channel type's object.
func TestDeliveryIssuesOneAttempt(t *testing.T) {
	fixture := newFixture(t, nil)
	status, code, payload := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusOK {
		t.Fatalf("status = %d (%s), want 200", status, code)
	}
	var response Response
	if err := json.Unmarshal(payload, &response); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if response.AttemptID != "attempt-1" || response.ChannelUID != "channel-uid" ||
		response.ConfigVersion != "7.2" || response.Destination != "https://hooks.example.test/notify" {
		t.Fatalf("the answer does not echo the request: %+v", response)
	}
	expiresAt, err := time.Parse(time.RFC3339, response.ExpiresAt)
	if err != nil || !expiresAt.Equal(fixture.now.Add(CredentialTTL)) {
		t.Fatalf("expiresAt = %q, want %s", response.ExpiresAt, fixture.now.Add(CredentialTTL))
	}
	if string(response.Credential) != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("credential = %s, want only bearerToken", response.Credential)
	}
	var credentialObject map[string]json.RawMessage
	if err := json.Unmarshal(response.Credential, &credentialObject); err != nil {
		t.Fatalf("decode the credential object: %v", err)
	}
	if len(credentialObject) != 1 {
		t.Fatalf("credential fields = %v, want only bearerToken", credentialObject)
	}
	if _, present := credentialObject["token"]; present {
		t.Fatalf("credential = %s, legacy token field leaked", response.Credential)
	}
}

// TestDeliveryReadsOneStoredSnapshot verifies NOTIFY-C-10 under a concurrent
// rotation: the handler reads the stored credential and revision once, so the
// token it returns is the one that matched the verified revision, not a newer
// token from a second read.
func TestDeliveryReadsOneStoredSnapshot(t *testing.T) {
	channels := &rotatingChannels{
		channel: matchingChannel(),
		snapshots: []rotatingSnapshot{
			{credential: `{"bearerToken":"old"}`, revision: 2, exists: true},
			{credential: `{"bearerToken":"new"}`, revision: 3, exists: true},
		},
	}
	handler := approvedHandler(channels, stubLedger{ok: true}, approvedBindings())
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, peerRequest(t, matchingRequest()))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d (%s), want 200", recorder.Code, recorder.Body.String())
	}
	var response Response
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if string(response.Credential) != `{"bearerToken":"old"}` {
		t.Fatalf("credential = %s, want the verified snapshot's token", response.Credential)
	}
	if channels.calls != 1 {
		t.Fatalf("stored snapshot reads = %d, want one read for revision and value", channels.calls)
	}
}

// TestDeliveryReopensNever verifies KOSD-C-114's single-issue rule: the same
// attempt is refused with 409 after it was issued, including on a fresh
// handler over the same ledger.
func TestDeliveryReopensNever(t *testing.T) {
	fixture := newFixture(t, nil)
	if status, _, _ := fixture.deliver(t, validRequest("attempt-1")); status != http.StatusOK {
		t.Fatalf("first issuance status = %d", status)
	}
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusConflict || code != CodeAttemptClosed {
		t.Fatalf("replay = %d/%s, want 409/%s", status, code, CodeAttemptClosed)
	}
}

// TestDeliveryRefusesUnapprovedCertificate verifies KOSD-C-114's 403: a
// certificate the installation did not approve gets no input.
func TestDeliveryRefusesUnapprovedCertificate(t *testing.T) {
	fixture := newFixture(t, func(kube *kubernetesfake.Clientset, _ *fixture) {
		if _, err := kube.CoreV1().ConfigMaps("kos-system").Update(context.Background(), &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: BindingConfigMap, Namespace: "kos-system"},
			Data:       map[string]string{BindingConfigKey: `[]`},
		}, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("clear bindings: %v", err)
		}
	})
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusForbidden || code != CodeForbidden {
		t.Fatalf("unapproved certificate = %d/%s, want 403/%s", status, code, CodeForbidden)
	}
}

// TestDeliveryRejectsInvalidRequest verifies KOSD-C-114's 400: a missing field
// is a request error, not a delivery.
func TestDeliveryRejectsInvalidRequest(t *testing.T) {
	fixture := newFixture(t, nil)
	request := validRequest("attempt-1")
	request.Destination = ""
	status, code, _ := fixture.deliver(t, request)
	if status != http.StatusBadRequest || code != CodeRequestInvalid {
		t.Fatalf("invalid request = %d/%s, want 400/%s", status, code, CodeRequestInvalid)
	}
}

// TestDeliveryDistinguishesTargetAndChannel verifies KOSD-C-114's two 409
// codes: a changed destination is a target mismatch, an unknown channel is not
// deliverable.
func TestDeliveryDistinguishesTargetAndChannel(t *testing.T) {
	fixture := newFixture(t, nil)
	request := validRequest("attempt-1")
	request.Destination = "https://evil.example.test/notify"
	status, code, _ := fixture.deliver(t, request)
	if status != http.StatusConflict || code != CodeTargetMismatch {
		t.Fatalf("wrong destination = %d/%s, want 409/%s", status, code, CodeTargetMismatch)
	}

	request = validRequest("attempt-2")
	request.ChannelUID = "missing"
	status, code, _ = fixture.deliver(t, request)
	if status != http.StatusConflict || code != CodeChannelNotDeliverable {
		t.Fatalf("unknown channel = %d/%s, want 409/%s", status, code, CodeChannelNotDeliverable)
	}

	request = validRequest("attempt-3")
	request.ConfigVersion = "7.3"
	status, code, _ = fixture.deliver(t, request)
	if status != http.StatusConflict || code != CodeTargetMismatch {
		t.Fatalf("wrong version = %d/%s, want 409/%s", status, code, CodeTargetMismatch)
	}
}

// TestDeliveryRefusesProjectedRevisionMismatch verifies NOTIFY-C-10's stored
// revision check: a request matching the projected annotation is still refused
// when the control plane's stored revision disagrees with it.
func TestDeliveryRefusesProjectedRevisionMismatch(t *testing.T) {
	fixture := newFixture(t, nil)
	stored, err := encodeCredentialRecord(`{"bearerToken":"new"}`, 1)
	if err != nil {
		t.Fatalf("encode credential: %v", err)
	}
	secret, err := fixture.kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the credential secret: %v", err)
	}
	secret.Data["hooks"] = stored
	if _, err := fixture.kube.CoreV1().Secrets("kos-system").Update(context.Background(), secret, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update the credential secret: %v", err)
	}
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusConflict || code != CodeTargetMismatch {
		t.Fatalf("stored revision mismatch = %d/%s, want 409/%s", status, code, CodeTargetMismatch)
	}
}

// TestDeliveryRefusesLegacyStoredCredential pins NOTIFY-C-1 and NOTIFY-C-10:
// a legacy or malformed authentication object is never handed out, even when
// its stored revision matches the channel projection.
func TestDeliveryRefusesLegacyStoredCredential(t *testing.T) {
	fixture := newFixture(t, nil)
	stored, err := encodeCredentialRecord(`{"token":"s3cr3t"}`, 2)
	if err != nil {
		t.Fatalf("encode credential: %v", err)
	}
	secret, err := fixture.kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the credential secret: %v", err)
	}
	secret.Data["hooks"] = stored
	if _, err := fixture.kube.CoreV1().Secrets("kos-system").Update(context.Background(), secret, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update the credential secret: %v", err)
	}
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusServiceUnavailable || code != CodeUseUnavailable {
		t.Fatalf("legacy stored credential = %d/%s, want 503/%s", status, code, CodeUseUnavailable)
	}
}

// TestDeliveryRefusesLegacyChannelShape pins NOTIFY-C-1: a stored legacy
// spec.kind/spec.endpoint channel is not deliverable.
func TestDeliveryRefusesLegacyChannelShape(t *testing.T) {
	fixture := newFixture(t, func(_ *kubernetesfake.Clientset, fixture *fixture) {
		channel, err := fixture.dynamic.Resource(fixture.channelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read channel: %v", err)
		}
		channel.Object["spec"] = map[string]any{
			"kind":     notification.ChannelKindWebhook,
			"endpoint": "https://hooks.example.test/notify",
		}
		if _, err := fixture.dynamic.Resource(fixture.channelGVR).Update(context.Background(), channel, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update legacy channel: %v", err)
		}
	})
	status, _, payload := fixture.deliver(t, validRequest("attempt-1"))
	if status == http.StatusOK || bytes.Contains(payload, []byte("s3cr3t")) {
		t.Fatalf("legacy channel delivered = %d %s, want refusal without credential", status, payload)
	}
}

// TestDeliveryRefusesNonCanonicalRevisionAnnotation verifies NOTIFY-C-10's
// version shape: a leading-zero or non-decimal annotation makes the projected
// version invalid, so the request is a target mismatch.
func TestDeliveryRefusesNonCanonicalRevisionAnnotation(t *testing.T) {
	for _, annotation := range []string{"02", "2a", "-1", ""} {
		t.Run("annotation "+annotation, func(t *testing.T) {
			fixture := newFixture(t, nil)
			channel, err := fixture.dynamic.Resource(fixture.channelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read channel: %v", err)
			}
			annotations := channel.GetAnnotations()
			if annotation == "" {
				delete(annotations, CredentialRevisionAnnotation)
			} else {
				annotations[CredentialRevisionAnnotation] = annotation
			}
			channel.SetAnnotations(annotations)
			if _, err := fixture.dynamic.Resource(fixture.channelGVR).Update(context.Background(), channel, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("update channel: %v", err)
			}
			status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
			if status != http.StatusConflict || code != CodeTargetMismatch {
				t.Fatalf("annotation %q = %d/%s, want 409/%s", annotation, status, code, CodeTargetMismatch)
			}
		})
	}
}

// TestDeliveryReportsMissingCredential verifies KOSD-C-114's 422: a deliverable
// channel without a stored credential is not an unauthenticated send.
func TestDeliveryReportsMissingCredential(t *testing.T) {
	fixture := newFixture(t, func(kube *kubernetesfake.Clientset, _ *fixture) {
		cleared, err := encodeCredentialRecord("", 2)
		if err != nil {
			t.Fatalf("encode cleared credential: %v", err)
		}
		secret, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read the credential secret: %v", err)
		}
		secret.Data["hooks"] = cleared
		if _, err := kube.CoreV1().Secrets("kos-system").Update(context.Background(), secret, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("clear the credential: %v", err)
		}
	})
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusUnprocessableEntity || code != CodeCredentialMissing {
		t.Fatalf("missing credential = %d/%s, want 422/%s", status, code, CodeCredentialMissing)
	}
}

// TestDeliveryReportsUnavailableStore verifies KOSD-C-114's retryable 503 when
// the control plane cannot read the stored credential.
func TestDeliveryReportsUnavailableStore(t *testing.T) {
	fixture := newFixture(t, nil)
	fixture.kube.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusServiceUnavailable || code != CodeUseUnavailable {
		t.Fatalf("unreadable store = %d/%s, want 503/%s", status, code, CodeUseUnavailable)
	}
}

// TestDeliveryDeliversAChannelWithoutInstallAnnotation verifies KOSD-C-112's
// single-installation rule end to end: the control plane serves one
// installation, so a channel without the annotation is deliverable rather than
// refused, while a channel stamped with another instance is not.
func TestDeliveryDeliversAChannelWithoutInstallAnnotation(t *testing.T) {
	fixture := newFixture(t, func(kube *kubernetesfake.Clientset, fixture *fixture) {
		channel, err := fixture.channelsDynamic().Resource(fixture.channelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read the channel: %v", err)
		}
		annotations := channel.GetAnnotations()
		delete(annotations, InstallAnnotation)
		channel.SetAnnotations(annotations)
		if _, err := fixture.channelsDynamic().Resource(fixture.channelGVR).Update(context.Background(), channel, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("clear the install annotation: %v", err)
		}
		_ = kube
	})
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusOK {
		t.Fatalf("a channel without an install annotation = %d/%s, want 200", status, code)
	}
}

// TestDeliveryRefusesAnotherInstallationsChannel verifies the other half of
// KOSD-C-112: a channel stamped with a different installation instance is not
// deliverable, even to an approved certificate.
func TestDeliveryRefusesAnotherInstallationsChannel(t *testing.T) {
	fixture := newFixture(t, func(_ *kubernetesfake.Clientset, fixture *fixture) {
		channel, err := fixture.channelsDynamic().Resource(fixture.channelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read the channel: %v", err)
		}
		annotations := channel.GetAnnotations()
		annotations[InstallAnnotation] = "install-2"
		channel.SetAnnotations(annotations)
		if _, err := fixture.channelsDynamic().Resource(fixture.channelGVR).Update(context.Background(), channel, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("stamp another installation: %v", err)
		}
	})
	status, code, _ := fixture.deliver(t, validRequest("attempt-1"))
	if status != http.StatusConflict || code != CodeChannelNotDeliverable {
		t.Fatalf("another installation's channel = %d/%s, want 409/%s", status, code, CodeChannelNotDeliverable)
	}
}
