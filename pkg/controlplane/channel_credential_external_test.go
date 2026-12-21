package controlplane_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	"github.com/tsic404/kosd/pkg/controlplane"
	credentialpkg "github.com/tsic404/kosd/pkg/credential"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/pkg/writeexec"
)

const (
	externalChannelNamespace = "kos-system"
	externalChannelEndpoint  = "https://hooks.example.test/notify"
	externalChannelUID       = "channel-uid"
	externalExecutorCaller   = "system:serviceaccount:kos-system:kos-control-plane"
	externalExecutorToken    = "caller-token"
)

var externalChannelGVR = schema.GroupVersionResource{
	Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceChannel,
}

// externalChannelKinds serves the notification Channel class.
type externalChannelKinds struct{}

func (externalChannelKinds) ObjectClass(group, kind string) (controlplane.ExtensionObjectClass, bool) {
	if group != notification.APIGroup || kind != notification.KindChannel {
		return controlplane.ExtensionObjectClass{}, false
	}
	return controlplane.ExtensionObjectClass{
		Versions: []string{notification.ObjectVersion}, Resource: notification.ResourceChannel,
	}, true
}

// externalChannelInstall binds the Channel class to its install instance.
type externalChannelInstall struct{}

func (externalChannelInstall) InstallOf(group, kind string) (controlplane.ExtensionInstall, bool) {
	if group != notification.APIGroup || kind != notification.KindChannel {
		return controlplane.ExtensionInstall{}, false
	}
	return controlplane.ExtensionInstall{
		Identifier: "kos-notification", UID: "component-uid", Declaration: "sha256:abc",
	}, true
}

// channelWriteBody renders one channel update carrying a write-only token.
func channelWriteBody(t *testing.T, endpoint, token, resourceVersion string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata":   map[string]any{"name": "hooks", "resourceVersion": resourceVersion},
		"spec": map[string]any{
			"type":          notification.ChannelKindWebhook,
			"configuration": map[string]any{"endpoint": endpoint, "bearerToken": token},
		},
	})
	if err != nil {
		t.Fatalf("encode the channel body: %v", err)
	}
	return string(body)
}

// deliverExternalCredential posts one credential request through the private
// delivery entry with a verified peer certificate.
func deliverExternalCredential(t *testing.T, handler *credentialpkg.Handler, rawPeer []byte, request credentialpkg.Request) (int, credentialpkg.Response, []byte) {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode the delivery request: %v", err)
	}
	httpRequest := httptest.NewRequest(http.MethodPost, credentialpkg.Path, bytes.NewReader(body))
	peer := &x509.Certificate{Raw: rawPeer}
	httpRequest.TLS = &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{peer},
		VerifiedChains:   [][]*x509.Certificate{{peer}},
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httpRequest)
	payload, err := io.ReadAll(recorder.Body)
	if err != nil {
		t.Fatalf("read the delivery answer: %v", err)
	}
	var response credentialpkg.Response
	_ = json.Unmarshal(payload, &response)
	return recorder.Code, response, payload
}

// externalChannelFixture wires the real control plane write path, the
// production Secret store and the private delivery entry over one fake cluster.
type externalChannelFixture struct {
	dynamic *dynamicfake.FakeDynamicClient
	kube    *k8sfake.Clientset
	store   credentialpkg.ClusterCredentials
	handler *credentialpkg.Handler
	peerRaw []byte
}

func newExternalChannelFixture(t *testing.T) *externalChannelFixture {
	t.Helper()
	channel := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name":            "hooks",
			"uid":             externalChannelUID,
			"resourceVersion": "7",
			"generation":      int64(2),
			"annotations":     map[string]any{credentialpkg.CredentialRevisionAnnotation: "1"},
		},
		"spec": map[string]any{
			"type":          notification.ChannelKindWebhook,
			"configuration": map[string]any{"endpoint": externalChannelEndpoint},
		},
	}}
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{externalChannelGVR: "ChannelList"}, channel)
	kube := k8sfake.NewSimpleClientset()
	store := credentialpkg.ClusterCredentials{Kube: kube, Namespace: externalChannelNamespace}
	if revision, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"previous"}`); err != nil || revision != 1 {
		t.Fatalf("seed the stored credential = revision %d, %v; want revision 1", revision, err)
	}
	peerRaw := []byte("external-approved-peer")
	digest := sha256.Sum256(peerRaw)
	bindings, err := json.Marshal([]credentialpkg.Binding{{
		Install:           "install-1",
		Controller:        credentialpkg.ControllerDelivery,
		CertificateSHA256: hex.EncodeToString(digest[:]),
		Enabled:           true,
	}})
	if err != nil {
		t.Fatalf("encode bindings: %v", err)
	}
	if _, err := kube.CoreV1().ConfigMaps(externalChannelNamespace).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: credentialpkg.BindingConfigMap, Namespace: externalChannelNamespace},
		Data:       map[string]string{credentialpkg.BindingConfigKey: string(bindings)},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed bindings: %v", err)
	}
	handler := &credentialpkg.Handler{
		Bindings: credentialpkg.ConfigMapBindings{Kube: kube, Namespace: externalChannelNamespace},
		Channels: credentialpkg.ClusterChannels{Dynamic: dynamicClient, Kube: kube, Namespace: externalChannelNamespace},
		Ledger:   credentialpkg.SecretLedger{Kube: kube, Namespace: externalChannelNamespace},
	}
	return &externalChannelFixture{
		dynamic: dynamicClient, kube: kube, store: store, handler: handler, peerRaw: peerRaw,
	}
}

func (f *externalChannelFixture) server(t *testing.T, writer controlplane.ExtensionWriter) *controlplane.Server {
	t.Helper()
	server, err := controlplane.New(controlplane.Config{
		Dynamic:            f.dynamic,
		Extensions:         externalChannelKinds{},
		ExtensionInstalls:  externalChannelInstall{},
		ExtensionWriter:    writer,
		ChannelCredentials: f.store,
		Log:                slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

func (f *externalChannelFixture) update(t *testing.T, server *controlplane.Server, token string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/Channel/hooks?apiVersion="+notification.APIGroup+"/"+notification.ObjectVersion,
		strings.NewReader(channelWriteBody(t, externalChannelEndpoint, token, "7")))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}

func (f *externalChannelFixture) revision(t *testing.T) string {
	t.Helper()
	saved, err := f.dynamic.Resource(externalChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the saved channel: %v", err)
	}
	return saved.GetAnnotations()[credentialpkg.CredentialRevisionAnnotation]
}

func (f *externalChannelFixture) stored(t *testing.T) (string, int64, bool) {
	t.Helper()
	stored, revision, exists, err := f.store.Stored(context.Background(), "hooks")
	if err != nil {
		t.Fatalf("read the stored credential: %v", err)
	}
	return stored, revision, exists
}

func (f *externalChannelFixture) deliver(t *testing.T, attemptID, configVersion string) (int, credentialpkg.Response, []byte) {
	t.Helper()
	return deliverExternalCredential(t, f.handler, f.peerRaw, credentialpkg.Request{
		AttemptID: attemptID, ChannelUID: externalChannelUID,
		ConfigVersion: configVersion, Destination: externalChannelEndpoint,
	})
}

// projectionFailure reads the control plane's projection failure answer.
func projectionFailure(t *testing.T, response *httptest.ResponseRecorder) (string, controlplane.SideEffects) {
	t.Helper()
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("update = %d (%s), want the retryable projection failure",
			response.Code, response.Body.String())
	}
	var failure struct {
		Error struct {
			Code        string                   `json:"code"`
			SideEffects controlplane.SideEffects `json:"sideEffects"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil {
		t.Fatalf("decode the failure answer %s: %v", response.Body.String(), err)
	}
	return failure.Error.Code, failure.Error.SideEffects
}

// externalChannelSessions answers one stored executor session or its failure.
type externalChannelSessions struct {
	session identity.StoredSession
	err     error
}

func (s externalChannelSessions) Session(context.Context, string) (identity.StoredSession, error) {
	if s.err != nil {
		return identity.StoredSession{}, s.err
	}
	return s.session, nil
}

func externalOwnerSession() identity.StoredSession {
	return identity.StoredSession{
		Username:          "owner",
		Role:              write.RoleOwner,
		IdleExpiresAt:     time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC),
		AbsoluteExpiresAt: time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC),
	}
}

func externalChannelComponents(context.Context) ([]extension.InstalledComponent, error) {
	return []extension.InstalledComponent{{
		Name:   "kos-notification",
		UID:    "component-uid",
		Phase:  extension.PhaseReady,
		Digest: "sha256:abc",
		Loaded: extension.Loaded{
			Identifier: "kos-notification",
			Contributions: extension.Contributions{ObjectClasses: []extension.ObjectClass{{
				Group:      notification.APIGroup,
				Kind:       notification.KindChannel,
				Resource:   notification.ResourceChannel,
				Versions:   []string{notification.ObjectVersion},
				Namespaced: false,
			}}},
		},
	}}, nil
}

func newExternalChannelExecutor(dynamic dynamic.Interface, sessions writeexec.Sessions) *writeexec.Server {
	now := time.Date(2026, 12, 22, 3, 0, 0, 0, time.UTC)
	return &writeexec.Server{
		Dynamic:       dynamic,
		Sessions:      sessions,
		Components:    externalChannelComponents,
		Caller:        externalExecutorCallerVerifier{},
		CallerAccount: externalExecutorCaller,
		Now:           func() time.Time { return now },
	}
}

type externalExecutorCallerVerifier struct{}

func (externalExecutorCallerVerifier) VerifyCaller(_ context.Context, token string) (string, error) {
	if token != externalExecutorToken {
		return "", errors.New("unknown caller")
	}
	return externalExecutorCaller, nil
}

func externalExecutorClient(url string) *writeexec.Client {
	return &writeexec.Client{
		URL: url, CallerToken: externalExecutorToken,
		Session: func(context.Context) (string, string, string, bool) {
			return "owner", string(write.RoleOwner), "session-token", true
		},
	}
}

// timeoutUpdateDynamic captures the executor's update and answers the client
// with an API server timeout without committing, so the test can land the
// object late like an API server still finishing the request.
type timeoutUpdateDynamic struct {
	dynamic.Interface
	mu      sync.Mutex
	pending *unstructured.Unstructured
	updates int
}

func (d *timeoutUpdateDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return timeoutUpdateResource{NamespaceableResourceInterface: d.Interface.Resource(gvr), parent: d}
}

type timeoutUpdateResource struct {
	dynamic.NamespaceableResourceInterface
	parent *timeoutUpdateDynamic
}

func (r timeoutUpdateResource) Namespace(namespace string) dynamic.ResourceInterface {
	return timeoutUpdateScopedResource{
		ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace),
		parent:            r.parent,
	}
}

func (r timeoutUpdateResource) Update(_ context.Context, object *unstructured.Unstructured, _ metav1.UpdateOptions, _ ...string) (*unstructured.Unstructured, error) {
	return r.parent.timeout(object)
}

type timeoutUpdateScopedResource struct {
	dynamic.ResourceInterface
	parent *timeoutUpdateDynamic
}

func (r timeoutUpdateScopedResource) Update(_ context.Context, object *unstructured.Unstructured, _ metav1.UpdateOptions, _ ...string) (*unstructured.Unstructured, error) {
	return r.parent.timeout(object)
}

func (d *timeoutUpdateDynamic) timeout(object *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	encoded, err := json.Marshal(object.Object)
	if err != nil {
		return nil, err
	}
	normalized := &unstructured.Unstructured{}
	if err := normalized.UnmarshalJSON(encoded); err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.updates++
	d.pending = normalized
	d.mu.Unlock()
	return nil, apierrors.NewTimeoutError("the API server timed out", 1)
}

func (d *timeoutUpdateDynamic) attempts() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.updates
}

func (d *timeoutUpdateDynamic) land(t *testing.T) {
	t.Helper()
	d.mu.Lock()
	pending := d.pending.DeepCopy()
	d.mu.Unlock()
	if pending == nil {
		t.Fatal("the executor did not attempt the channel update")
	}
	if _, err := d.Interface.Resource(externalChannelGVR).Update(
		context.Background(), pending, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("land the late update: %v", err)
	}
}

// TestChannelCredentialWrite__keepsTheRevisionAlignedWhenTheRealExecutorLosesItsAnswer
// pins NOTIFY-C-10 / KOSD-TC-236 through the real writeexec.Client: a request
// fully delivered to the executor whose answer is lost may still commit, so the
// client reports unknown side effects and the control plane keeps the stored
// revision instead of restoring the Secret. When the write lands late, the
// object annotation and stored revision stay aligned, the old version is not
// deliverable and the new version delivers.
func TestChannelCredentialWrite__keepsTheRevisionAlignedWhenTheRealExecutorLosesItsAnswer(
	t *testing.T,
) {
	fixture := newExternalChannelFixture(t)
	var (
		submittedMu sync.Mutex
		submitted   *unstructured.Unstructured
	)
	executor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != writeexec.Path {
			http.NotFound(w, r)
			return
		}
		var request writeexec.Request
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode the executor request: %v", err)
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		encoded, err := json.Marshal(request.Object)
		if err != nil {
			t.Errorf("encode the executor object: %v", err)
			return
		}
		object := &unstructured.Unstructured{}
		if err := object.UnmarshalJSON(encoded); err != nil {
			t.Errorf("decode the executor object: %v", err)
			return
		}
		if request.ResourceVersion != "" {
			object.SetResourceVersion(request.ResourceVersion)
		}
		submittedMu.Lock()
		submitted = object
		submittedMu.Unlock()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack the executor connection: %v", err)
			return
		}
		_ = conn.Close()
	}))
	t.Cleanup(executor.Close)

	server := fixture.server(t, externalExecutorClient(executor.URL))
	response := fixture.update(t, server, "s3cr3t")
	code, sideEffects := projectionFailure(t, response)
	if code != "credential_revision_projection_failed" || sideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("failure = %q / %q, want the projection failure with unknown side effects", code, sideEffects)
	}
	stored, revision, exists := fixture.stored(t)
	if !exists || revision != 2 || stored != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("stored record before landing = %q revision %d exists %v, want the new token kept at revision 2",
			stored, revision, exists)
	}

	submittedMu.Lock()
	late := submitted.DeepCopy()
	submittedMu.Unlock()
	if late == nil {
		t.Fatal("the executor did not receive the channel update")
	}
	if _, err := fixture.dynamic.Resource(externalChannelGVR).Update(
		context.Background(), late, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("land the late update: %v", err)
	}
	if got := fixture.revision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the late landing", got)
	}
	stored, revision, exists = fixture.stored(t)
	if !exists || revision != 2 || stored != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("stored record after landing = %q revision %d exists %v, want the new token at revision 2",
			stored, revision, exists)
	}

	oldStatus, _, oldPayload := fixture.deliver(t, "attempt-old", "2.1")
	if oldStatus != http.StatusConflict || bytes.Contains(oldPayload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", oldStatus, oldPayload)
	}
	newStatus, delivered, newPayload := fixture.deliver(t, "attempt-new", "2.2")
	if newStatus != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("new-version delivery = %d %s, want the new token", newStatus, newPayload)
	}
}

// TestChannelCredentialWrite__restoresTheCredentialWhenTheRealExecutorRefusesBeforeSubmission
// pins NOTIFY-C-10's pre-submit refusal: the executor answers 503 before it
// submits anything, so the client reports no side effects, the control plane
// restores the previous Secret and the old version still delivers.
func TestChannelCredentialWrite__restoresTheCredentialWhenTheRealExecutorRefusesBeforeSubmission(
	t *testing.T,
) {
	fixture := newExternalChannelFixture(t)
	executor := newExternalChannelExecutor(fixture.dynamic,
		externalChannelSessions{err: errors.New("the session store is unreachable")})
	served := httptest.NewServer(executor)
	t.Cleanup(served.Close)

	server := fixture.server(t, externalExecutorClient(served.URL))
	response := fixture.update(t, server, "s3cr3t")
	code, sideEffects := projectionFailure(t, response)
	if code != "credential_revision_projection_failed" || sideEffects != controlplane.SideEffectsNone {
		t.Fatalf("failure = %q / %q, want the rolled-back projection failure", code, sideEffects)
	}
	if got := fixture.revision(t); got != "1" {
		t.Fatalf("saved annotation = %q, want the old revision 1", got)
	}
	stored, revision, exists := fixture.stored(t)
	if !exists || revision != 1 || stored != `{"bearerToken":"previous"}` {
		t.Fatalf("stored record = %q revision %d exists %v, want the previous record at revision 1",
			stored, revision, exists)
	}
	status, delivered, payload := fixture.deliver(t, "attempt-old", "2.1")
	if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"previous"}` {
		t.Fatalf("old-version delivery = %d %s, want the previous token", status, payload)
	}
}

// TestChannelCredentialWrite__keepsTheRevisionWhenTheRealExecutorSubmitTimesOut
// pins NOTIFY-C-10's post-submit unknown outcome through the real executor and
// client: an API server timeout may follow a committed write, so the executor
// answers an explicit unknown result, the client reports unknown side effects,
// the control plane does not restore the Secret, and a late landing keeps object
// annotation and stored revision aligned so the new version delivers.
func TestChannelCredentialWrite__keepsTheRevisionWhenTheRealExecutorSubmitTimesOut(
	t *testing.T,
) {
	fixture := newExternalChannelFixture(t)
	timeout := &timeoutUpdateDynamic{Interface: fixture.dynamic}
	executor := newExternalChannelExecutor(timeout, externalChannelSessions{session: externalOwnerSession()})
	served := httptest.NewServer(executor)
	t.Cleanup(served.Close)

	server := fixture.server(t, externalExecutorClient(served.URL))
	response := fixture.update(t, server, "s3cr3t")
	code, sideEffects := projectionFailure(t, response)
	if code != "credential_revision_projection_failed" || sideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("failure = %q / %q, want unknown side effects after the executor timeout", code, sideEffects)
	}
	if got := timeout.attempts(); got != 1 {
		t.Fatalf("executor submit attempts = %d, want 1", got)
	}
	if got := fixture.revision(t); got != "1" {
		t.Fatalf("saved annotation = %q, want the old revision 1 before the late landing", got)
	}
	stored, revision, exists := fixture.stored(t)
	if !exists || revision != 2 || stored != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("stored record before landing = %q revision %d exists %v, want the new token kept at revision 2",
			stored, revision, exists)
	}

	timeout.land(t)
	if got := fixture.revision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the late landing", got)
	}
	stored, revision, exists = fixture.stored(t)
	if !exists || revision != 2 || stored != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("stored record after landing = %q revision %d exists %v, want the new token at revision 2",
			stored, revision, exists)
	}
	oldStatus, _, oldPayload := fixture.deliver(t, "attempt-old", "2.1")
	if oldStatus != http.StatusConflict || bytes.Contains(oldPayload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", oldStatus, oldPayload)
	}
	newStatus, delivered, newPayload := fixture.deliver(t, "attempt-new", "2.2")
	if newStatus != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("new-version delivery = %d %s, want the new token", newStatus, newPayload)
	}
}
