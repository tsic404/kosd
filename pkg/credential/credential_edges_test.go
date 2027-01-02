package credential

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// channelClassClient builds a fake channel class holding the given channels.
func channelClassClient(t *testing.T, objects ...runtime.Object) *fake.FakeDynamicClient {
	t.Helper()
	return fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{channelResource: "ChannelList"},
		objects...,
	)
}

// channelObject is one declared channel with the fields a delivery request
// matches.
func channelObject(name, uid string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name":            name,
			"uid":             uid,
			"resourceVersion": "17",
		},
		"spec": spec,
	}}
}

// unreadableDynamic fails every read of the channel class.
func unreadableDynamic() *fake.FakeDynamicClient {
	client := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{channelResource: "ChannelList"},
	)
	client.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	return client
}

// TestClusterChannels__ReportsAnUnreadableChannelClass pins KOSD-C-114: a
// channel class the control plane cannot read is a read failure, not a channel
// that does not exist.
// KOSD-TC-182.
func TestClusterChannels__ReportsAnUnreadableChannelClass(t *testing.T) {
	channels := ClusterChannels{Dynamic: unreadableDynamic(), Kube: kubernetesfake.NewSimpleClientset()}
	if _, err := channels.Channel(context.Background(), "channel-uid"); err == nil ||
		errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("unreadable channel class = %v, want a read failure distinct from not-deliverable", err)
	}
}

// TestClusterChannels__RefusesAChannelWhoseEndpointIsNotAString pins the
// projection boundary: a channel whose endpoint is not a string cannot be
// matched, so it is a read failure rather than an empty destination.
// KOSD-TC-182.
func TestClusterChannels__RefusesAChannelWhoseEndpointIsNotAString(t *testing.T) {
	malformed := channelObject("hooks", "channel-uid", map[string]any{
		"type": "webhook",
		"configuration": map[string]any{
			"endpoint": int64(7),
		},
	})
	channels := ClusterChannels{
		Dynamic: channelClassClient(t, malformed),
		Kube:    kubernetesfake.NewSimpleClientset(),
	}
	if _, err := channels.Channel(context.Background(), "channel-uid"); err == nil {
		t.Fatal("a channel with a non-string endpoint was projected")
	}
}

// TestClusterChannels__RefusesLegacyChannelShape pins NOTIFY-C-1: the old
// spec.kind/spec.endpoint shape is not deliverable through the formal
// spec.type/spec.configuration fields.
func TestClusterChannels__RefusesLegacyChannelShape(t *testing.T) {
	legacy := channelObject("hooks", "channel-uid", map[string]any{
		"kind":     notification.ChannelKindWebhook,
		"endpoint": "https://hooks.example.test/notify",
	})
	channels := ClusterChannels{
		Dynamic: channelClassClient(t, legacy),
		Kube:    kubernetesfake.NewSimpleClientset(),
	}
	if _, err := channels.Channel(context.Background(), "channel-uid"); err == nil {
		t.Fatal("a legacy channel shape was projected as deliverable")
	}
}

// stubBindings is one installation's approval document.
type stubBindings struct {
	bindings []Binding
	err      error
}

// Bindings implements BindingSource.
func (s stubBindings) Bindings(context.Context) ([]Binding, error) { return s.bindings, s.err }

// stubChannels is one channel lookup and credential answer.
type stubChannels struct {
	channel     Channel
	channelErr  error
	credential  string
	storedErr   error
	revision    int64
	revisionSet bool
	exists      bool
	existsSet   bool
}

// Channel implements ChannelSource.
func (s stubChannels) Channel(context.Context, string) (Channel, error) {
	return s.channel, s.channelErr
}

// Stored implements ChannelSource.
func (s stubChannels) Stored(context.Context, string) (string, int64, bool, error) {
	if s.storedErr != nil {
		return "", 0, false, s.storedErr
	}
	revision := s.revision
	if !s.revisionSet {
		revision = s.channel.Revision
	}
	exists := s.exists
	if !s.existsSet {
		exists = true
	}
	return s.credential, revision, exists, nil
}

// rotatingSnapshot is one stored record a rotation test serves.
type rotatingSnapshot struct {
	credential string
	revision   int64
	exists     bool
}

// rotatingChannels serves a different stored snapshot on every read, so a
// handler that read the revision and credential separately would mix an old
// revision with a new token during a rotation (NOTIFY-C-10).
type rotatingChannels struct {
	channel   Channel
	calls     int
	snapshots []rotatingSnapshot
}

// Channel implements ChannelSource.
func (c *rotatingChannels) Channel(context.Context, string) (Channel, error) {
	return c.channel, nil
}

// Stored implements ChannelSource.
func (c *rotatingChannels) Stored(context.Context, string) (string, int64, bool, error) {
	index := c.calls
	if index >= len(c.snapshots) {
		index = len(c.snapshots) - 1
	}
	c.calls++
	snapshot := c.snapshots[index]
	return snapshot.credential, snapshot.revision, snapshot.exists, nil
}

// stubLedger answers one attempt claim without touching the cluster.
type stubLedger struct {
	consumed bool
	ok       bool
	err      error
}

// AttemptOwner implements Ledger.
func (s stubLedger) AttemptOwner(binding Binding) (string, bool) {
	return binding.Install, true
}

// Consumed implements Ledger.
func (s stubLedger) Consumed(context.Context, string, string) (bool, error) {
	return s.consumed, s.err
}

// Claim implements Ledger.
func (s stubLedger) Claim(context.Context, string, string, time.Time) (bool, error) {
	return s.ok, s.err
}

// peerRequest is a delivery request whose connection presented a verified
// client certificate.
func peerRequest(t *testing.T, body string) *http.Request {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(body))
	peer := &x509.Certificate{Raw: approvedPeerRaw}
	request.TLS = &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{peer},
		VerifiedChains:   [][]*x509.Certificate{{peer}},
	}
	return request
}

// approvedHandler is a handler that reaches the credential read for one
// matching request; each case overrides only the source it exercises.
func approvedHandler(channels ChannelSource, ledger Ledger, bindings BindingSource) *Handler {
	return &Handler{
		Bindings: bindings,
		Channels: channels,
		Ledger:   ledger,
		Now:      func() time.Time { return time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC) },
	}
}

// matchingChannel is the channel the approved request names.
func matchingChannel() Channel {
	return Channel{
		Name:          "hooks",
		UID:           "channel-uid",
		ConfigVersion: "7.2",
		Revision:      2,
		Destination:   "https://hooks.example.test/notify",
		Install:       "install-1",
	}
}

// matchingRequest is the request body the delivery entry accepts.
func matchingRequest() string {
	return `{"attemptID":"attempt-1","channelUID":"channel-uid",` +
		`"configVersion":"7.2","destination":"https://hooks.example.test/notify"}`
}

// approvedPeerRaw is the client certificate the approved bindings name.
var approvedPeerRaw = []byte("approved-peer")

// approvedBindings approves the peer certificate for one installation.
const approvedActivationUID = "123e4567-e89b-42d3-a456-426614174000"

func approvedBindings() stubBindings {
	fingerprint := sha256.Sum256(approvedPeerRaw)
	return stubBindings{bindings: []Binding{{
		Install:           "install-1",
		ActivationUID:     approvedActivationUID,
		Controller:        ControllerDelivery,
		CertificateSHA256: hex.EncodeToString(fingerprint[:]),
		Enabled:           true,
	}}}
}

// TestDeliveryEntry__AnswersNotFoundOutsideThePrivatePath pins KOSD-C-112's
// surface: the entry serves one path and one method, so anything else is a
// plain not-found and never a credential answer.
func TestDeliveryEntry__AnswersNotFoundOutsideThePrivatePath(t *testing.T) {
	handler := approvedHandler(stubChannels{channel: matchingChannel()}, stubLedger{ok: true}, approvedBindings())
	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodGet, Path, nil),
		httptest.NewRequest(http.MethodPost, Path+"/extra", nil),
	} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("%s %s = %d, want 404", request.Method, request.URL.Path, recorder.Code)
		}
	}
}

// TestDeliveryEntry__RefusesAConnectionWithoutAVerifiedPeer pins KOSD-C-114's
// mutual-authentication rule: a connection without a verified client
// certificate, including one whose chain is empty, gets no input.
func TestDeliveryEntry__RefusesAConnectionWithoutAVerifiedPeer(t *testing.T) {
	handler := approvedHandler(stubChannels{channel: matchingChannel()}, stubLedger{ok: true}, approvedBindings())
	for name, tune := range map[string]func(*http.Request){
		"no TLS": func(*http.Request) {},
		"no verified chain": func(request *http.Request) {
			request.TLS = &tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{{Raw: []byte("peer")}},
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(matchingRequest()))
			tune(request)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403", recorder.Code)
			}
			var failure ErrorBody
			if err := json.Unmarshal(recorder.Body.Bytes(), &failure); err != nil || failure.Code != CodeForbidden {
				t.Fatalf("answer = %+v (%v), want %s", failure, err, CodeForbidden)
			}
		})
	}
}

// TestDeliveryEntry__ReportsUnreadableSourcesAsUnavailable pins KOSD-C-114's
// retryable 503: the approvals, the attempt ledger, the channel lookup and the
// stored credential are each read failures rather than refusals of the caller.
func TestDeliveryEntry__ReportsUnreadableSourcesAsUnavailable(t *testing.T) {
	unreadable := errors.New("the API server is unreachable")
	cases := map[string]*Handler{
		"bindings": approvedHandler(stubChannels{channel: matchingChannel()}, stubLedger{ok: true},
			stubBindings{err: unreadable}),
		"ledger": approvedHandler(stubChannels{channel: matchingChannel()}, stubLedger{err: unreadable},
			approvedBindings()),
		"channel": approvedHandler(stubChannels{channelErr: unreadable}, stubLedger{ok: true},
			approvedBindings()),
		"credential": approvedHandler(stubChannels{channel: matchingChannel(), storedErr: unreadable},
			stubLedger{ok: true}, approvedBindings()),
	}
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, peerRequest(t, matchingRequest()))
			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", recorder.Code)
			}
			var failure ErrorBody
			if err := json.Unmarshal(recorder.Body.Bytes(), &failure); err != nil || failure.Code != CodeUseUnavailable {
				t.Fatalf("answer = %+v (%v), want %s", failure, err, CodeUseUnavailable)
			}
		})
	}
}

// TestDeliveryEntry__RefusesAnAnswerItCannotEncode pins KOSD-C-114's answer
// shape: a stored credential that is not valid JSON cannot be handed out, so
// the entry answers the retryable code instead of a body without a credential.
func TestDeliveryEntry__RefusesAnAnswerItCannotEncode(t *testing.T) {
	handler := approvedHandler(stubChannels{channel: matchingChannel(), credential: "{"},
		stubLedger{ok: true}, approvedBindings())
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, peerRequest(t, matchingRequest()))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
	var failure ErrorBody
	if err := json.Unmarshal(recorder.Body.Bytes(), &failure); err != nil || failure.Code != CodeUseUnavailable {
		t.Fatalf("answer = %+v (%v), want %s", failure, err, CodeUseUnavailable)
	}
}

// TestClusterChannelsCredential__RefusesAnUnreadableOrMalformedRegistration pins
// KOSD-C-114's credential read: an unreadable Secret and a value that is not a
// JSON object are errors, while a missing key is the missing-credential answer.
// KOSD-TC-182.
func TestClusterChannelsCredential__RefusesAnUnreadableOrMalformedRegistration(t *testing.T) {
	broken := kubernetesfake.NewSimpleClientset()
	broken.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	channels := ClusterChannels{Kube: broken, Namespace: "kos-system"}
	if _, _, _, err := channels.Stored(context.Background(), "hooks"); err == nil {
		t.Fatalf("unreadable Secret = %v, want a read failure distinct from missing", err)
	}
	if _, _, err := (SecretSource{Channels: channels}).Secret(context.Background(), "hooks"); err == nil {
		t.Fatal("the projection reported an unreadable registration as unset")
	}

	malformed := kubernetesfake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte("not a JSON object")},
	})
	channels = ClusterChannels{Kube: malformed, Namespace: "kos-system"}
	if _, _, _, err := channels.Stored(context.Background(), "hooks"); err == nil {
		t.Fatal("a credential that is not JSON was handed out")
	}

	legacyShape := kubernetesfake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte(`{"token":"s3cr3t"}`)},
	})
	channels = ClusterChannels{Kube: legacyShape, Namespace: "kos-system"}
	if _, _, _, err := channels.Stored(context.Background(), "hooks"); err == nil {
		t.Fatal("a legacy stored credential was handed out")
	}

	empty := kubernetesfake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte("")},
	})
	channels = ClusterChannels{Kube: empty, Namespace: "kos-system"}
	if _, ok, err := (SecretSource{Channels: channels}).Secret(context.Background(), "hooks"); err != nil || ok {
		t.Fatalf("empty registration = %v, %v, want unset and no error", ok, err)
	}
}

// TestConfigMapBindings__ReportsAnUnreadableOrEmptyApprovalDocument pins
// KOSD-C-113: a ConfigMap that cannot be read is an error, while one that
// carries no approval key approves no controller.
// KOSD-TC-182.
func TestConfigMapBindings__ReportsAnUnreadableOrEmptyApprovalDocument(t *testing.T) {
	broken := kubernetesfake.NewSimpleClientset()
	broken.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, err := (ConfigMapBindings{Kube: broken, Namespace: "kos-system"}).
		Bindings(context.Background()); err == nil {
		t.Fatal("an unreadable approval document was read as no approval")
	}

	empty := kubernetesfake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: BindingConfigMap, Namespace: "kos-system"},
	})
	if bindings, err := (ConfigMapBindings{Kube: empty, Namespace: "kos-system"}).
		Bindings(context.Background()); err != nil || len(bindings) != 0 {
		t.Fatalf("empty document = %+v, %v, want no approval and no error", bindings, err)
	}
}

// TestSecretLedger__RefusesAnUndecodableLedger pins KOSD-C-114's replay
// protection: an attempt ledger the control plane cannot decode refuses the
// claim instead of issuing an input that may already be spent.
func TestSecretLedger__RefusesAnUndecodableLedger(t *testing.T) {
	kube := kubernetesfake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: AttemptLedger, Namespace: "kos-system"},
		Data:       map[string][]byte{AttemptLedgerKey: []byte("{")},
	})
	ledger := SecretLedger{Kube: kube, Namespace: "kos-system"}
	if _, err := ledger.Claim(context.Background(), "install-1", "attempt-1", time.Now()); err == nil {
		t.Fatal("an undecodable ledger issued an attempt")
	}
}

// TestSecretLedger__PrunesMalformedAndExpiredAttempts pins KOSD-C-114's bounded
// ledger: a stored entry whose timestamp cannot be parsed, and one whose
// retention has passed, are dropped while a live entry keeps blocking its
// attempt.
func TestSecretLedger__PrunesMalformedAndExpiredAttempts(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	stored, err := json.Marshal(map[string]string{
		"install-1/malformed": "not a timestamp",
		"install-1/expired":   now.Add(-time.Hour).Format(time.RFC3339),
		"install-1/live":      now.Add(time.Hour).Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("encode the ledger: %v", err)
	}
	kube := kubernetesfake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: AttemptLedger, Namespace: "kos-system"},
		Data:       map[string][]byte{AttemptLedgerKey: stored},
	})
	ledger := SecretLedger{Kube: kube, Namespace: "kos-system", Now: func() time.Time { return now }}
	if issued, err := ledger.Claim(context.Background(), "install-1", "attempt-1", now.Add(CredentialTTL)); err != nil || !issued {
		t.Fatalf("claim = %v, %v, want the new attempt issued", issued, err)
	}

	secret, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), AttemptLedger, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the ledger: %v", err)
	}
	attempts := map[string]string{}
	if err := json.Unmarshal(secret.Data[AttemptLedgerKey], &attempts); err != nil {
		t.Fatalf("decode the ledger: %v", err)
	}
	for _, pruned := range []string{"install-1/malformed", "install-1/expired"} {
		if _, kept := attempts[pruned]; kept {
			t.Fatalf("the ledger kept %q: %v", pruned, attempts)
		}
	}
	for _, kept := range []string{"install-1/live", "install-1/attempt-1"} {
		if _, present := attempts[kept]; !present {
			t.Fatalf("the ledger dropped %q: %v", kept, attempts)
		}
	}
}

// TestClusterCredentials__ReportsAnUnreadableStore pins KOSD-C-14's store
// boundary: a failed read or write is reported to the caller so the refused
// channel write is not mistaken for a stored registration.
func TestClusterCredentials__ReportsAnUnreadableStore(t *testing.T) {
	broken := kubernetesfake.NewSimpleClientset()
	broken.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	store := ClusterCredentials{Kube: broken, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"bearerToken":"s3cr3t"}`)); err == nil {
		t.Fatal("a write over an unreadable store succeeded")
	}
	if _, err := store.Configured(context.Background(), "hooks"); err == nil {
		t.Fatal("an unreadable store reported a registration state")
	}

	refusing := kubernetesfake.NewSimpleClientset()
	refusing.PrependReactor("patch", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server refuses the patch")
	})
	store = ClusterCredentials{Kube: refusing, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"bearerToken":"s3cr3t"}`)); err == nil {
		t.Fatal("a refused patch was reported as a stored registration")
	}
}

// TestClusterCredentials__RefusesAnEmptyChannel pins the store's own input
// boundary: a registration without a channel name cannot be stored, so it is
// refused instead of writing a Secret key named "".
func TestClusterCredentials__RefusesAnEmptyChannel(t *testing.T) {
	kube := kubernetesfake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "", notification.NewCredential(`{"bearerToken":"s3cr3t"}`)); err == nil {
		t.Fatal("an empty channel name was stored")
	}
	if _, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("credential Secret = %v, want none written", err)
	}
}

// TestClusterCredentials__RevokesARegistrationThatWasNeverStored pins the
// restore contract on an empty cluster: revoking a channel that had no stored
// registration is a successful no-op rather than an error.
func TestClusterCredentials__RevokesARegistrationThatWasNeverStored(t *testing.T) {
	kube := kubernetesfake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential("")); err != nil {
		t.Fatalf("revoking an absent registration: %v", err)
	}
	if _, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("credential Secret = %v, want none created by a revoke", err)
	}
}

// TestClusterCredentials__ReappliesThePatchWhenAnotherWriteCreatedTheSecret
// pins the store's race handling: when another channel's write creates the
// Secret between this call's patch and create, the patch is applied to the
// object that write created.
func TestClusterCredentials__ReappliesThePatchWhenAnotherWriteCreatedTheSecret(t *testing.T) {
	kube := kubernetesfake.NewSimpleClientset()
	patches := 0
	kube.PrependReactor("patch", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		if patches == 1 {
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, CredentialSecret)
		}
		return true, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
			Data:       map[string][]byte{"hooks": []byte(`{"bearerToken":"s3cr3t"}`)},
		}, nil
	})
	kube.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "secrets"}, CredentialSecret)
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"bearerToken":"s3cr3t"}`)); err != nil {
		t.Fatalf("put after the concurrent create: %v", err)
	}
	if patches != 2 {
		t.Fatalf("patch attempts = %d, want the patch retried after the create raced", patches)
	}
}

// TestClusterCredentials__ReportsAFailedCreate pins the store's last failure
// surface: a Secret that cannot be created and a patch that keeps answering
// not-found is an error, never a silent success.
func TestClusterCredentials__ReportsAFailedCreate(t *testing.T) {
	kube := kubernetesfake.NewSimpleClientset()
	kube.PrependReactor("patch", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, CredentialSecret)
	})
	kube.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"bearerToken":"s3cr3t"}`)); err == nil {
		t.Fatal("a failed Secret creation was reported as a stored registration")
	}
}

// TestClusterCredentials__ReportsARestoreThatCannotReadTheStore pins the
// restore contract: a restore that cannot read the current registration is an
// error so a refused write is not reported as rolled back.
func TestClusterCredentials__ReportsARestoreThatCannotReadTheStore(t *testing.T) {
	kube := kubernetesfake.NewSimpleClientset()
	reads := 0
	kube.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		reads++
		if reads == 1 {
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, CredentialSecret)
		}
		return true, nil, errors.New("the API server is unreachable")
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	restore, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"bearerToken":"s3cr3t"}`))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := restore(context.Background()); err == nil {
		t.Fatal("a restore over an unreadable store was reported as rolled back")
	}
}

// TestServe__ReportsUnusableCertificateMaterial pins KOSD-C-113's listener
// setup: the entry refuses to start when the serving key pair cannot be loaded,
// the client CA file cannot be read, or the CA bundle carries no certificate.
func TestServe__ReportsUnusableCertificateMaterial(t *testing.T) {
	dir := t.TempDir()
	caKey, caCert := authorityMaterial(t)
	key, certPEM := newLeaf(t, caCert, caKey, "control-plane", nil)
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	writeFile(t, certPath, certPEM)
	writeFile(t, keyPath, pemEncodeKey(t, key))

	cases := map[string]ServerOptions{
		"missing key pair": {
			CertFile: filepath.Join(dir, "absent.crt"),
			KeyFile:  filepath.Join(dir, "absent.key"),
		},
		"missing client CA": {
			CertFile:     certPath,
			KeyFile:      keyPath,
			ClientCAFile: filepath.Join(dir, "absent-ca.crt"),
		},
		"empty client CA": {
			CertFile:     certPath,
			KeyFile:      keyPath,
			ClientCAFile: writeTemp(t, dir, "empty-ca.crt", "not a certificate"),
		},
	}
	for name, options := range cases {
		t.Run(name, func(t *testing.T) {
			if err := Serve(context.Background(), options); err == nil {
				t.Fatal("the entry started with unusable certificate material")
			}
		})
	}
}

// authorityMaterial returns a fresh test authority's key and certificate.
func authorityMaterial(t *testing.T) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, certificate, _ := newAuthority(t)
	return key, certificate
}

// writeFile writes one test file.
func writeFile(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// writeTemp writes one test file into dir and returns its path.
func writeTemp(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	writeFile(t, path, []byte(content))
	return path
}
