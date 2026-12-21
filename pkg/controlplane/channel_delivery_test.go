package controlplane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	credentialpkg "github.com/tsic404/kosd/pkg/credential"
)

var integrationChannelGVR = schema.GroupVersionResource{
	Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceChannel,
}

const integrationNamespace = "kos-system"

// integrationPeerRaw is the verified client certificate the delivery entry
// sees in these tests.
var integrationPeerRaw = []byte("integration-approved-peer")

// lostAnswerDynamics wraps a dynamic client so an update can land and still
// report failure, as when the answer is lost after the API server commits it.
type lostAnswerDynamic struct {
	dynamic.Interface
	state     *lostAnswerState
	updateErr error
	getErr    error
}

type lostAnswerState struct {
	updated bool
}

// blockingUpdateDynamic holds the first object update until the test releases
// it, so a second same-channel write can be started while the first holds the
// channel serialization point. It also advances resourceVersion and refuses a
// stale precondition like the API server, so compensation after a conflict is
// exercised against real version semantics.
type blockingUpdateDynamic struct {
	dynamic.Interface
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	mu        sync.Mutex
	currentRV string
}

// Resource implements dynamic.Interface.
func (d *blockingUpdateDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return blockingUpdateResource{
		NamespaceableResourceInterface: d.Interface.Resource(gvr),
		parent:                         d,
	}
}

type blockingUpdateResource struct {
	dynamic.NamespaceableResourceInterface
	parent *blockingUpdateDynamic
}

func (r blockingUpdateResource) Namespace(namespace string) dynamic.ResourceInterface {
	return blockingUpdateScopedResource{
		ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace),
		parent:            r.parent,
	}
}

func (r blockingUpdateResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	return r.parent.update(ctx, object, options, func() (*unstructured.Unstructured, error) {
		return r.NamespaceableResourceInterface.Update(ctx, object, options, subresources...)
	})
}

type blockingUpdateScopedResource struct {
	dynamic.ResourceInterface
	parent *blockingUpdateDynamic
}

func (r blockingUpdateScopedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	return r.parent.update(ctx, object, options, func() (*unstructured.Unstructured, error) {
		return r.ResourceInterface.Update(ctx, object, options, subresources...)
	})
}

func (d *blockingUpdateDynamic) update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, delegate func() (*unstructured.Unstructured, error)) (*unstructured.Unstructured, error) {
	first := false
	d.enterOnce.Do(func() {
		first = true
		close(d.entered)
	})
	if first {
		select {
		case <-d.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	incoming := object.GetResourceVersion()
	if d.currentRV == "" {
		d.currentRV = incoming
	}
	if incoming != "" && incoming != d.currentRV {
		return nil, apierrors.NewConflict(
			schema.GroupResource{Group: notification.APIGroup, Resource: notification.ResourceChannel},
			object.GetName(), errors.New("the object has been modified"))
	}
	next := nextResourceVersion(d.currentRV)
	object.SetResourceVersion(next)
	updated, err := delegate()
	if err != nil {
		return nil, err
	}
	d.currentRV = next
	return updated, nil
}

func nextResourceVersion(current string) string {
	value, err := strconv.Atoi(current)
	if err != nil {
		return current + "1"
	}
	return strconv.Itoa(value + 1)
}

// Resource implements dynamic.Interface.
func (d lostAnswerDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return lostAnswerResource{
		NamespaceableResourceInterface: d.Interface.Resource(gvr),
		state:                          d.state,
		updateErr:                      d.updateErr,
		getErr:                         d.getErr,
	}
}

// lostAnswerResource overrides Update and Get on the cluster-scoped resource.
type lostAnswerResource struct {
	dynamic.NamespaceableResourceInterface
	state     *lostAnswerState
	updateErr error
	getErr    error
}

// Namespace returns the namespaced resource with the same intercepted calls.
func (r lostAnswerResource) Namespace(namespace string) dynamic.ResourceInterface {
	return lostAnswerScopedResource{
		ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace),
		state:             r.state,
		updateErr:         r.updateErr,
		getErr:            r.getErr,
	}
}

// Update commits first, marks the write as landed, then reports its lost answer.
func (r lostAnswerResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	updated, err := r.NamespaceableResourceInterface.Update(ctx, object, options, subresources...)
	if r.state != nil {
		r.state.updated = true
	}
	if err != nil {
		return nil, err
	}
	if r.updateErr != nil {
		return nil, r.updateErr
	}
	return updated, nil
}

// Get fails only after the update landed, so the initial read still succeeds.
func (r lostAnswerResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.getErr != nil && (r.state == nil || r.state.updated) {
		return nil, r.getErr
	}
	return r.NamespaceableResourceInterface.Get(ctx, name, options, subresources...)
}

// lostAnswerScopedResource overrides Update and Get on one namespace's resource.
type lostAnswerScopedResource struct {
	dynamic.ResourceInterface
	state     *lostAnswerState
	updateErr error
	getErr    error
}

// Update commits first, marks the write as landed, then reports its lost answer.
func (r lostAnswerScopedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	updated, err := r.ResourceInterface.Update(ctx, object, options, subresources...)
	if r.state != nil {
		r.state.updated = true
	}
	if err != nil {
		return nil, err
	}
	if r.updateErr != nil {
		return nil, r.updateErr
	}
	return updated, nil
}

// Get fails only after the update landed, so the initial read still succeeds.
func (r lostAnswerScopedResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.getErr != nil && (r.state == nil || r.state.updated) {
		return nil, r.getErr
	}
	return r.ResourceInterface.Get(ctx, name, options, subresources...)
}

// landingExtensionWriter applies an update through the cluster client and then
// returns the executor failure, modelling a committed write whose answer was
// lost before the control plane saw it.
type landingExtensionWriter struct {
	dynamic dynamic.Interface
	failure *Error
	writes  []ExtensionWrite
}

// Submit implements ExtensionWriter.
func (w *landingExtensionWriter) Submit(ctx context.Context, write ExtensionWrite) (types.UID, *Error) {
	w.writes = append(w.writes, write)
	object := (&unstructured.Unstructured{Object: write.Object}).DeepCopy()
	if write.ResourceVersion != "" {
		object.SetResourceVersion(write.ResourceVersion)
	}
	resource := w.dynamic.Resource(integrationChannelGVR)
	switch write.Verb {
	case VerbCreate:
		if _, err := resource.Create(ctx, object, metav1.CreateOptions{}); err != nil {
			return "", &Error{Code: CodeWriteFailed, Message: "执行方创建对象失败", Stage: StageApply}
		}
	case VerbUpdate:
		if _, err := resource.Update(ctx, object, metav1.UpdateOptions{}); err != nil {
			return "", &Error{Code: CodeWriteFailed, Message: "执行方更新对象失败", Stage: StageApply}
		}
	}
	return "", w.failure
}

// pendingExtensionWriter keeps the submitted object unlanded until the test
// releases it, modelling an executor whose write is still in flight after it
// reports an unknown answer.
type pendingExtensionWriter struct {
	dynamic dynamic.Interface
	failure *Error
	pending *unstructured.Unstructured
	writes  []ExtensionWrite
}

// Submit implements ExtensionWriter.
func (w *pendingExtensionWriter) Submit(_ context.Context, write ExtensionWrite) (types.UID, *Error) {
	w.writes = append(w.writes, write)
	object := (&unstructured.Unstructured{Object: write.Object}).DeepCopy()
	if write.ResourceVersion != "" {
		object.SetResourceVersion(write.ResourceVersion)
	}
	w.pending = object
	return "", w.failure
}

func (w *pendingExtensionWriter) commit(ctx context.Context) error {
	_, err := w.dynamic.Resource(integrationChannelGVR).Update(ctx, w.pending, metav1.UpdateOptions{})
	return err
}

// cancelingLandingExtensionWriter lands the object update, cancels the
// original request, and reports an unknown answer so the control plane must
// confirm the landed projection without inheriting the canceled context.
type cancelingLandingExtensionWriter struct {
	dynamic dynamic.Interface
	cancel  context.CancelFunc
	writes  []ExtensionWrite
}

// Submit implements ExtensionWriter.
func (w *cancelingLandingExtensionWriter) Submit(ctx context.Context, write ExtensionWrite) (types.UID, *Error) {
	w.writes = append(w.writes, write)
	object := (&unstructured.Unstructured{Object: write.Object}).DeepCopy()
	if write.ResourceVersion != "" {
		object.SetResourceVersion(write.ResourceVersion)
	}
	if _, err := w.dynamic.Resource(integrationChannelGVR).Update(ctx, object, metav1.UpdateOptions{}); err != nil {
		return "", &Error{Code: CodeWriteFailed, Message: "执行方更新对象失败", Stage: StageApply}
	}
	w.cancel()
	<-ctx.Done()
	return "", &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方应答丢失",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsUnknown,
	}
}

// unconfirmedProjectionDynamic makes one update fail without committing and
// hides the object from readback until the test allows it, leaving the store
// ahead of the stored object.
type unconfirmedProjectionDynamic struct {
	dynamic.Interface
	mu         sync.Mutex
	attempted  bool
	failUpdate bool
	failGet    bool
	updateErr  error
}

func (d *unconfirmedProjectionDynamic) allowReadback() {
	d.mu.Lock()
	d.failGet = false
	d.mu.Unlock()
}

func (d *unconfirmedProjectionDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return unconfirmedProjectionResource{
		NamespaceableResourceInterface: d.Interface.Resource(gvr),
		parent:                         d,
	}
}

type unconfirmedProjectionResource struct {
	dynamic.NamespaceableResourceInterface
	parent *unconfirmedProjectionDynamic
}

func (r unconfirmedProjectionResource) Namespace(namespace string) dynamic.ResourceInterface {
	return unconfirmedProjectionScopedResource{
		ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace),
		parent:            r.parent,
	}
}

func (r unconfirmedProjectionResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.parent.mu.Lock()
	r.parent.attempted = true
	fail := r.parent.failUpdate
	r.parent.failUpdate = false
	err := r.parent.updateErr
	r.parent.mu.Unlock()
	if fail {
		return nil, err
	}
	return r.NamespaceableResourceInterface.Update(ctx, object, options, subresources...)
}

func (r unconfirmedProjectionResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.parent.mu.Lock()
	unreadable := r.parent.attempted && r.parent.failGet
	r.parent.mu.Unlock()
	if unreadable {
		return nil, errors.New("the projection readback is unavailable")
	}
	return r.NamespaceableResourceInterface.Get(ctx, name, options, subresources...)
}

type unconfirmedProjectionScopedResource struct {
	dynamic.ResourceInterface
	parent *unconfirmedProjectionDynamic
}

func (r unconfirmedProjectionScopedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.parent.mu.Lock()
	r.parent.attempted = true
	fail := r.parent.failUpdate
	r.parent.failUpdate = false
	err := r.parent.updateErr
	r.parent.mu.Unlock()
	if fail {
		return nil, err
	}
	return r.ResourceInterface.Update(ctx, object, options, subresources...)
}

func (r unconfirmedProjectionScopedResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.parent.mu.Lock()
	unreadable := r.parent.attempted && r.parent.failGet
	r.parent.mu.Unlock()
	if unreadable {
		return nil, errors.New("the projection readback is unavailable")
	}
	return r.ResourceInterface.Get(ctx, name, options, subresources...)
}

// cancelAwareKube makes Secret reads and writes honor context cancellation
// like a real API server, so rollback tests fail if restore inherits the
// canceled request context instead of a bounded replacement (NOTIFY-C-10).
type cancelAwareKube struct {
	kubernetes.Interface
}

func (k cancelAwareKube) CoreV1() coreclient.CoreV1Interface {
	return cancelAwareCoreV1{CoreV1Interface: k.Interface.CoreV1()}
}

type cancelAwareCoreV1 struct {
	coreclient.CoreV1Interface
}

func (c cancelAwareCoreV1) Secrets(namespace string) coreclient.SecretInterface {
	return cancelAwareSecrets{SecretInterface: c.CoreV1Interface.Secrets(namespace)}
}

type cancelAwareSecrets struct {
	coreclient.SecretInterface
}

func (s cancelAwareSecrets) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Secret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.SecretInterface.Get(ctx, name, opts)
}

func (s cancelAwareSecrets) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*corev1.Secret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.SecretInterface.Patch(ctx, name, pt, data, opts, subresources...)
}

func (s cancelAwareSecrets) Create(ctx context.Context, secret *corev1.Secret, opts metav1.CreateOptions) (*corev1.Secret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.SecretInterface.Create(ctx, secret, opts)
}

// hookedDynamic intercepts Update on a dynamic client so a test can fail the
// projection without changing the stored channel object.
type hookedDynamic struct {
	dynamic.Interface
	update func(context.Context) error
}

// Resource implements dynamic.Interface.
func (h hookedDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return hookedResource{NamespaceableResourceInterface: h.Interface.Resource(gvr), update: h.update}
}

// hookedResource overrides Update on the cluster-scoped resource.
type hookedResource struct {
	dynamic.NamespaceableResourceInterface
	update func(context.Context) error
}

// Update fails the projection when the hook asks for it.
func (r hookedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.update != nil {
		if err := r.update(ctx); err != nil {
			return nil, err
		}
	}
	return r.NamespaceableResourceInterface.Update(ctx, object, options, subresources...)
}

// Namespace returns the namespaced resource with the same override.
func (r hookedResource) Namespace(namespace string) dynamic.ResourceInterface {
	return hookedScopedResource{ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace), update: r.update}
}

// hookedScopedResource overrides Update on one namespace's resource.
type hookedScopedResource struct {
	dynamic.ResourceInterface
	update func(context.Context) error
}

// Update fails the projection when the hook asks for it.
func (r hookedScopedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.update != nil {
		if err := r.update(ctx); err != nil {
			return nil, err
		}
	}
	return r.ResourceInterface.Update(ctx, object, options, subresources...)
}

// channelIntegration wires the real control plane write path, the production
// Secret store and the private delivery entry over the same fake cluster.
type channelIntegration struct {
	server  *Server
	handler *credentialpkg.Handler
	dynamic *dynamicfake.FakeDynamicClient
	kube    *k8sfake.Clientset
	store   credentialpkg.ClusterCredentials
}

// newChannelIntegration seeds one stored channel and its previous credential.
func newChannelIntegration(t *testing.T, update func(context.Context) error) *channelIntegration {
	t.Helper()
	channel := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name":            "hooks",
			"uid":             "channel-uid",
			"resourceVersion": "7",
			"generation":      int64(2),
			"annotations":     map[string]any{credentialRevisionKey: "1"},
		},
		"spec": map[string]any{
			"type":          notification.ChannelKindWebhook,
			"configuration": map[string]any{"endpoint": channelEndpoint},
		},
	}}
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{integrationChannelGVR: "ChannelList"}, channel)
	kube := k8sfake.NewSimpleClientset()
	store := credentialpkg.ClusterCredentials{Kube: cancelAwareKube{kube}, Namespace: integrationNamespace}
	if revision, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"previous"}`); err != nil || revision != 1 {
		t.Fatalf("seed the stored credential = revision %d, %v; want revision 1", revision, err)
	}
	digest := sha256.Sum256(integrationPeerRaw)
	bindings, err := json.Marshal([]credentialpkg.Binding{{
		Install:           "install-1",
		Controller:        credentialpkg.ControllerDelivery,
		CertificateSHA256: hex.EncodeToString(digest[:]),
		Enabled:           true,
	}})
	if err != nil {
		t.Fatalf("encode bindings: %v", err)
	}
	if _, err := kube.CoreV1().ConfigMaps(integrationNamespace).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: credentialpkg.BindingConfigMap, Namespace: integrationNamespace},
		Data:       map[string]string{credentialpkg.BindingConfigKey: string(bindings)},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed bindings: %v", err)
	}
	var written dynamic.Interface = dynamicClient
	if update != nil {
		written = hookedDynamic{Interface: dynamicClient, update: update}
	}
	server, err := New(Config{
		Dynamic:    written,
		Extensions: extensionKinds{{Group: notification.APIGroup, Kind: notification.KindChannel}: {Versions: []string{notification.ObjectVersion}, Resource: notification.ResourceChannel}},
		ExtensionInstalls: fakeInstalls{install: ExtensionInstall{
			Identifier: "kos-notification", UID: "component-uid", Declaration: "sha256:abc",
		}},
		ChannelCredentials: store,
		Log:                slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	handler := &credentialpkg.Handler{
		Bindings: credentialpkg.ConfigMapBindings{Kube: kube, Namespace: integrationNamespace},
		Channels: credentialpkg.ClusterChannels{Dynamic: dynamicClient, Kube: kube, Namespace: integrationNamespace},
		Ledger:   credentialpkg.SecretLedger{Kube: kube, Namespace: integrationNamespace},
	}
	return &channelIntegration{server: server, handler: handler, dynamic: dynamicClient, kube: kube, store: store}
}

// storedChannelRevision reads the projected annotation from the saved object.
func (c *channelIntegration) storedChannelRevision(t *testing.T) string {
	t.Helper()
	object, err := c.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the saved channel: %v", err)
	}
	return object.GetAnnotations()[credentialRevisionKey]
}

// channelConfigVersion renders <generation>.<credentialRevision> from the
// saved object as the notification backend reads it.
func (c *channelIntegration) channelConfigVersion(t *testing.T) (string, string) {
	t.Helper()
	object, err := c.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the saved channel: %v", err)
	}
	revision := object.GetAnnotations()[credentialRevisionKey]
	return string(object.GetUID()), fmt.Sprintf("%d.%s", object.GetGeneration(), revision)
}

// update posts one channel update with a request context the test controls.
func (c *channelIntegration) update(ctx context.Context, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/Channel/hooks?apiVersion="+notification.APIGroup+"/"+notification.ObjectVersion,
		strings.NewReader(body)).WithContext(ctx)
	response := httptest.NewRecorder()
	c.server.Handler().ServeHTTP(response, request)
	return response
}

// deliver sends one credential request through the private entry.
func (c *channelIntegration) deliver(t *testing.T, request credentialpkg.Request) (int, credentialpkg.Response, []byte) {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode the delivery request: %v", err)
	}
	httpRequest := httptest.NewRequest(http.MethodPost, credentialpkg.Path, bytes.NewReader(body))
	peer := &x509.Certificate{Raw: integrationPeerRaw}
	httpRequest.TLS = &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{peer},
		VerifiedChains:   [][]*x509.Certificate{{peer}},
	}
	recorder := httptest.NewRecorder()
	c.handler.ServeHTTP(recorder, httpRequest)
	payload, err := io.ReadAll(recorder.Body)
	if err != nil {
		t.Fatalf("read the delivery answer: %v", err)
	}
	var response credentialpkg.Response
	_ = json.Unmarshal(payload, &response)
	return recorder.Code, response, payload
}

// TestChannelCredentialWrite__deliversTheOfficialProjectionSavedByTheWritePath
// pins KOSD-C-16 and NOTIFY-C-10 across the write and delivery entries: the
// control plane stamps the frozen literal annotation key, and the delivery
// entry reads the same saved object and stored record, returning only
// bearerToken. An old-version request cannot obtain the new credential.
func TestChannelCredentialWrite__deliversTheOfficialProjectionSavedByTheWritePath(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	if uid != "channel-uid" || oldVersion != "2.1" {
		t.Fatalf("seeded channel = uid %q version %q, want channel-uid 2.1", uid, oldVersion)
	}

	status, response, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(response.Credential) != `{"bearerToken":"previous"}` {
		t.Fatalf("old-version delivery = %d %s, want the previous token", status, payload)
	}

	update := updateChannel(t, integration.server, "hooks",
		channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if update.Code != http.StatusAccepted {
		t.Fatalf("channel update = %d (%s), want the accepted write", update.Code, update.Body.String())
	}
	saved, err := integration.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the saved channel: %v", err)
	}
	annotations := saved.GetAnnotations()
	if got := annotations[credentialRevisionKey]; got != "2" {
		t.Fatalf("projected revision annotation = %q, want the literal key %q at 2", got, credentialRevisionKey)
	}
	if _, legacy := annotations[notification.CredentialRevisionAnnotation]; legacy {
		t.Fatalf("the write path projected the dependency's key %q instead of %q",
			notification.CredentialRevisionAnnotation, credentialRevisionKey)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the new token at revision 2",
			stored, revision, exists, err)
	}

	_, newVersion := integration.channelConfigVersion(t)
	status, response, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK {
		t.Fatalf("new-version delivery = %d %s, want 200", status, payload)
	}
	if string(response.Credential) != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("delivered credential = %s, want only bearerToken", response.Credential)
	}
	var credentialFields map[string]json.RawMessage
	if err := json.Unmarshal(response.Credential, &credentialFields); err != nil || len(credentialFields) != 1 {
		t.Fatalf("delivered credential fields = %v (%v), want only bearerToken", credentialFields, err)
	}
	if _, present := credentialFields["bearerToken"]; !present {
		t.Fatalf("delivered credential = %s, want bearerToken", response.Credential)
	}

	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old-after", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusConflict || !bytes.Contains(payload, []byte(credentialpkg.CodeTargetMismatch)) ||
		bytes.Contains(payload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery after rotation = %d %s, want a mismatch without the new token", status, payload)
	}
}

// TestChannelCredentialWrite__rollsBackAProjectionFailureAndRetries pins
// NOTIFY-C-10 / KOSD-TC-236: a definite projection rejection while the request
// is canceled or past its deadline still restores the stored credential with a
// bounded context that is not the canceled request's, keeps the old object and
// lets the old version deliver; after the failure is removed the retry projects
// the new revision and the new version delivers.
func TestChannelCredentialWrite__rollsBackAProjectionFailureAndRetries(t *testing.T) {
	refused := func() error {
		return apierrors.NewForbidden(
			schema.GroupResource{Group: notification.APIGroup, Resource: notification.ResourceChannel},
			"hooks", errors.New("the cluster refused the projection"))
	}
	cases := map[string]struct {
		hook    func(cancel context.CancelFunc) func(context.Context) error
		timeout time.Duration
	}{
		"request canceled": {
			hook: func(cancel context.CancelFunc) func(context.Context) error {
				return func(ctx context.Context) error {
					cancel()
					<-ctx.Done()
					return refused()
				}
			},
		},
		"operation deadline": {
			hook: func(context.CancelFunc) func(context.Context) error {
				return func(ctx context.Context) error {
					<-ctx.Done()
					return refused()
				}
			},
			timeout: time.Second,
		},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			integration := newChannelIntegration(t, testCase.hook(cancel))
			if testCase.timeout > 0 {
				integration.server.timeout = testCase.timeout
			}
			body := channelManifest("hooks", channelEndpoint, channelBearerToken, "7")

			response := integration.update(ctx, body)
			if response.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d (%s), want the retryable projection failure", response.Code, response.Body.String())
			}
			if code := errorCodeOf(t, response); code != CodeCredentialRevisionProjectionFailed {
				t.Fatalf("error code = %q, want %q", code, CodeCredentialRevisionProjectionFailed)
			}
			var failure struct {
				Error struct {
					SideEffects SideEffects `json:"sideEffects"`
				} `json:"error"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil ||
				failure.Error.SideEffects != SideEffectsNone {
				t.Fatalf("failure side effects = %q (%v), want %q after a confirmed restore",
					failure.Error.SideEffects, err, SideEffectsNone)
			}

			// The object keeps the old projection and the store keeps the old
			// token and revision, so the old version still delivers.
			if got := integration.storedChannelRevision(t); got != "1" {
				t.Fatalf("saved annotation after rollback = %q, want the old revision 1", got)
			}
			stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
			if err != nil || !exists || revision != 1 || stored != `{"bearerToken":"previous"}` {
				t.Fatalf("stored record after rollback = %q revision %d exists %v (%v), want the previous record at revision 1",
					stored, revision, exists, err)
			}
			uid, oldVersion := integration.channelConfigVersion(t)
			status, delivered, payload := integration.deliver(t, credentialpkg.Request{
				AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
			})
			if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"previous"}` {
				t.Fatalf("old-version delivery after rollback = %d %s, want the previous token", status, payload)
			}

			// Removing the failure lets the same update land revision 2 and the
			// new version deliver.
			integration.server.dynamic = integration.dynamic
			integration.server.timeout = defaultOperationTimeout
			retried := integration.update(context.Background(), body)
			if retried.Code != http.StatusAccepted {
				t.Fatalf("retried update = %d (%s), want the accepted write", retried.Code, retried.Body.String())
			}
			if got := integration.storedChannelRevision(t); got != "2" {
				t.Fatalf("saved annotation after retry = %q, want 2", got)
			}
			_, newVersion := integration.channelConfigVersion(t)
			status, delivered, payload = integration.deliver(t, credentialpkg.Request{
				AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
			})
			if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"s3cr3t"}` {
				t.Fatalf("new-version delivery after retry = %d %s, want the new token", status, payload)
			}
			status, _, payload = integration.deliver(t, credentialpkg.Request{
				AttemptID: "attempt-old-again", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
			})
			if status != http.StatusConflict || bytes.Contains(payload, []byte("s3cr3t")) {
				t.Fatalf("old-version delivery after retry = %d %s, want a mismatch without the new token", status, payload)
			}
		})
	}
}

// failingReadDynamic hides every object readback after the test switches it on,
// modelling an API server that temporarily cannot serve the channel GET.
type failingReadDynamic struct {
	dynamic.Interface
	mu      sync.Mutex
	failGet bool
}

func (d *failingReadDynamic) failReads() {
	d.mu.Lock()
	d.failGet = true
	d.mu.Unlock()
}

func (d *failingReadDynamic) unreadable() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.failGet
}

// Resource implements dynamic.Interface.
func (d *failingReadDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return failingReadResource{NamespaceableResourceInterface: d.Interface.Resource(gvr), parent: d}
}

type failingReadResource struct {
	dynamic.NamespaceableResourceInterface
	parent *failingReadDynamic
}

// Namespace returns the namespaced resource with the same readback failure.
func (r failingReadResource) Namespace(namespace string) dynamic.ResourceInterface {
	return failingReadScopedResource{
		ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace),
		parent:            r.parent,
	}
}

// Get fails while the test hides the object readback.
func (r failingReadResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.parent.unreadable() {
		return nil, errors.New("the channel object readback is unavailable")
	}
	return r.NamespaceableResourceInterface.Get(ctx, name, options, subresources...)
}

type failingReadScopedResource struct {
	dynamic.ResourceInterface
	parent *failingReadDynamic
}

// Get fails while the test hides the object readback.
func (r failingReadScopedResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.parent.unreadable() {
		return nil, errors.New("the channel object readback is unavailable")
	}
	return r.ResourceInterface.Get(ctx, name, options, subresources...)
}

// rejectingExtensionWriter hides the object readback and returns a confirmed
// rejection, so the control plane must restore the Secret without reading the
// object back.
type rejectingExtensionWriter struct {
	failure *Error
	before  func()
	writes  int
}

// Submit implements ExtensionWriter.
func (w *rejectingExtensionWriter) Submit(context.Context, ExtensionWrite) (types.UID, *Error) {
	w.writes++
	if w.before != nil {
		w.before()
	}
	return "", w.failure
}

// TestChannelCredentialWrite__restoresAfterAConfirmedRejectionWithoutObjectReadback
// pins NOTIFY-C-10's rollback path: an executor's confirmed rejection never
// committed the object, so the Secret must return to the previous revision even
// when the object GET is unavailable; the old version stays deliverable. A
// failed Secret restore instead reports unknown side effects.
func TestChannelCredentialWrite__restoresAfterAConfirmedRejectionWithoutObjectReadback(t *testing.T) {
	t.Run("object readback unavailable", func(t *testing.T) {
		integration := newChannelIntegration(t, nil)
		uid, oldVersion := integration.channelConfigVersion(t)
		reads := &failingReadDynamic{Interface: integration.dynamic}
		integration.server.dynamic = reads
		writer := &rejectingExtensionWriter{
			failure: &Error{
				Code: CodePermissionDenied, Message: "执行方拒绝写入",
				Stage: StageAuthorize, SideEffects: SideEffectsNone,
			},
			before: reads.failReads,
		}
		integration.server.extensionWriter = writer

		response := integration.update(context.Background(),
			channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
		if response.Code != http.StatusServiceUnavailable ||
			errorCodeOf(t, response) != CodeCredentialRevisionProjectionFailed {
			t.Fatalf("write answer = %d (%s), want the projection failure",
				response.Code, response.Body.String())
		}
		var body struct {
			Error struct {
				SideEffects SideEffects `json:"sideEffects"`
			} `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil ||
			body.Error.SideEffects != SideEffectsNone {
			t.Fatalf("failure side effects = %q (%v), want %q after the confirmed restore",
				body.Error.SideEffects, err, SideEffectsNone)
		}
		if writer.writes != 1 {
			t.Fatalf("executor writes = %d, want one", writer.writes)
		}
		if got := integration.storedChannelRevision(t); got != "1" {
			t.Fatalf("saved annotation = %q, want the old revision 1", got)
		}
		stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
		if err != nil || !exists || revision != 1 || stored != `{"bearerToken":"previous"}` {
			t.Fatalf("stored record = %q revision %d exists %v (%v), want the previous record at revision 1",
				stored, revision, exists, err)
		}
		status, delivered, payload := integration.deliver(t, credentialpkg.Request{
			AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
		})
		if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"previous"}` {
			t.Fatalf("old-version delivery = %d %s, want the previous token", status, payload)
		}
	})

	t.Run("secret restore also unavailable", func(t *testing.T) {
		stored := storedChannel(channelEndpoint, "7", "1")
		store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
		store.restoreErr = errors.New("the Secret store is unreachable")
		reads := &failingReadDynamic{Interface: &writeRecorder{current: &unstructured.Unstructured{Object: stored}}}
		writer := &rejectingExtensionWriter{failure: &Error{
			Code: CodePermissionDenied, Message: "执行方拒绝写入",
			Stage: StageAuthorize, SideEffects: SideEffectsNone,
		}, before: reads.failReads}
		server := channelServer(store, writer, nil,
			&fakeSource{objects: []ObservedObject{observe(stored)}}, nil, nil)
		server.dynamic = reads

		response := updateChannel(t, server, "hooks",
			channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
		if response.Code != http.StatusServiceUnavailable ||
			errorCodeOf(t, response) != CodeCredentialRevisionProjectionFailed {
			t.Fatalf("write answer = %d (%s), want the projection failure",
				response.Code, response.Body.String())
		}
		var body struct {
			Error struct {
				SideEffects SideEffects `json:"sideEffects"`
			} `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil ||
			body.Error.SideEffects != SideEffectsUnknown {
			t.Fatalf("failure side effects = %q (%v), want %q when the Secret restore fails",
				body.Error.SideEffects, err, SideEffectsUnknown)
		}
		if _, revision, exists, err := store.Stored(context.Background(), "hooks"); err != nil ||
			!exists || revision != 2 {
			t.Fatalf("stored record = revision %d exists %v (%v), want the unrestored revision 2",
				revision, exists, err)
		}
	})
}

// TestChannelCredentialWrite__keepsTheLandedProjectionWhenTheUpdateAnswerIsLost
// pins NOTIFY-C-10 / KOSD-TC-236: when the direct update lands but its answer is
// lost, the control plane keeps the stored revision and projection instead of
// restoring the Secret and leaving the object and store mismatched.
func TestChannelCredentialWrite__keepsTheLandedProjectionWhenTheUpdateAnswerIsLost(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	integration.server.dynamic = lostAnswerDynamic{
		Interface: integration.dynamic,
		state:     &lostAnswerState{},
		updateErr: errors.New("the update answer was lost after commit"),
	}

	response := integration.update(context.Background(),
		channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusAccepted {
		t.Errorf("status = %d (%s), want the accepted write after the landed update lost its answer",
			response.Code, response.Body.String())
	}
	if got := integration.storedChannelRevision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the landed update", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the new token at revision 2",
			stored, revision, exists, err)
	}

	_, newVersion := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != channelCredential {
		t.Fatalf("new-version delivery = %d %s, want the new token", status, payload)
	}
	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusConflict || bytes.Contains(payload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", status, payload)
	}
}

// TestChannelCredentialWrite__keepsTheLandedProjectionWhenTheExecutorAnswerIsLost
// pins the same invariant on the executor path: the executed object write
// committed before the executor's failure answer, so the control plane must
// keep the projection and stored revision and deliver the new credential.
func TestChannelCredentialWrite__keepsTheLandedProjectionWhenTheExecutorAnswerIsLost(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	writer := &landingExtensionWriter{
		dynamic: integration.dynamic,
		failure: &Error{
			Code: CodeExtensionWriteUnavailable, Message: "执行方应答丢失",
			Stage: StageApply, Retryable: true, SideEffects: SideEffectsUnknown,
		},
	}
	integration.server.extensionWriter = writer

	response := integration.update(context.Background(),
		channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusAccepted {
		t.Errorf("status = %d (%s), want the accepted write after the executor lost its answer",
			response.Code, response.Body.String())
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one", len(writer.writes))
	}
	if got := integration.storedChannelRevision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the landed executor write", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the new token at revision 2",
			stored, revision, exists, err)
	}

	_, newVersion := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != channelCredential {
		t.Fatalf("new-version delivery = %d %s, want the new token", status, payload)
	}
	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusConflict || bytes.Contains(payload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", status, payload)
	}
}

// TestChannelCredentialWrite__serializesConcurrentWritesAndDeliversTheSuccessfulProjection
// pins NOTIFY-C-10's same-channel exclusivity across the whole projection: a
// second write waits for the first to finish, then meets the API server's
// resourceVersion conflict and compensates its own stored revision without
// disturbing the winner's object, Secret or delivery. A later write using the
// current version still succeeds.
func TestChannelCredentialWrite__serializesConcurrentWritesAndDeliversTheSuccessfulProjection(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	blocking := &blockingUpdateDynamic{
		Interface: integration.dynamic,
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	integration.server.dynamic = blocking

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- integration.update(context.Background(),
			channelManifest("hooks", channelEndpoint, "first-token", "7"))
	}()
	select {
	case <-blocking.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the first write to reach the projection")
	}

	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		second <- integration.update(context.Background(),
			channelManifest("hooks", channelEndpoint, "second-token", "7"))
	}()
	select {
	case response := <-second:
		if response != nil {
			close(blocking.release)
		}
		t.Fatalf("second write completed while the first held the channel: %d %s",
			response.Code, response.Body.String())
	case <-time.After(100 * time.Millisecond):
	}
	close(blocking.release)

	firstResponse := <-first
	secondResponse := <-second
	if firstResponse.Code != http.StatusAccepted {
		t.Fatalf("first write = %d (%s), want the winner accepted",
			firstResponse.Code, firstResponse.Body.String())
	}
	if secondResponse.Code != http.StatusServiceUnavailable ||
		errorCodeOf(t, secondResponse) != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("second write = %d (%s), want its stale-version projection rolled back",
			secondResponse.Code, secondResponse.Body.String())
	}
	saved, err := integration.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the winning channel: %v", err)
	}
	if got := saved.GetAnnotations()[credentialRevisionKey]; got != "2" {
		t.Fatalf("saved annotation = %q, want the winner's revision 2", got)
	}
	if got := saved.GetResourceVersion(); got != "8" {
		t.Fatalf("saved resourceVersion = %q, want 8 after the winning update", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != `{"bearerToken":"first-token"}` {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the winner's first token at revision 2",
			stored, revision, exists, err)
	}
	_, winnerVersion := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-winner", ChannelUID: uid, ConfigVersion: winnerVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"first-token"}` {
		t.Fatalf("winner-version delivery = %d %s, want the winner's token", status, payload)
	}
	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusConflict || bytes.Contains(payload, []byte("first-token")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", status, payload)
	}

	third := integration.update(context.Background(),
		channelManifest("hooks", channelEndpoint, "third-token", saved.GetResourceVersion()))
	if third.Code != http.StatusAccepted {
		t.Fatalf("fresh-version write = %d (%s), want the accepted update", third.Code, third.Body.String())
	}
	stored, revision, exists, err = integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 3 || stored != `{"bearerToken":"third-token"}` {
		t.Fatalf("stored record after fresh write = %q revision %d exists %v (%v), want the third token at revision 3",
			stored, revision, exists, err)
	}
	if got := integration.storedChannelRevision(t); got != "3" {
		t.Fatalf("saved annotation = %q, want 3 after the fresh-version write", got)
	}
	_, freshVersion := integration.channelConfigVersion(t)
	status, delivered, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-fresh", ChannelUID: uid, ConfigVersion: freshVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"third-token"}` {
		t.Fatalf("fresh-version delivery = %d %s, want the third token", status, payload)
	}
}

// TestChannelCredentialWrite__doesNotRollBackWhileTheProjectionOutcomeIsUnknown
// pins NOTIFY-C-10's confirmed-rejection rule: an unfinished or canceled write
// whose object still shows the old state may still land later, so the control
// plane keeps the stored revision and reports unknown instead of restoring the
// Secret. Releasing the unfinished write afterward leaves object and store
// aligned for delivery.
func TestChannelCredentialWrite__doesNotRollBackWhileTheProjectionOutcomeIsUnknown(t *testing.T) {
	t.Run("unfinished executor write", func(t *testing.T) {
		integration := newChannelIntegration(t, nil)
		uid, _ := integration.channelConfigVersion(t)
		writer := &pendingExtensionWriter{
			dynamic: integration.dynamic,
			failure: &Error{
				Code: CodeExtensionWriteUnavailable, Message: "执行方应答丢失",
				Stage: StageApply, Retryable: true, SideEffects: SideEffectsUnknown,
			},
		}
		integration.server.extensionWriter = writer

		response := integration.update(context.Background(),
			channelManifest("hooks", channelEndpoint, "pending-token", "7"))
		if response.Code != http.StatusServiceUnavailable ||
			errorCodeOf(t, response) != CodeCredentialRevisionProjectionFailed {
			t.Fatalf("write answer = %d (%s), want the unconfirmed projection failure",
				response.Code, response.Body.String())
		}
		var body struct {
			Error struct {
				SideEffects SideEffects `json:"sideEffects"`
			} `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil ||
			body.Error.SideEffects != SideEffectsUnknown {
			t.Fatalf("side effects = %q (%v), want %q while the write is unfinished",
				body.Error.SideEffects, err, SideEffectsUnknown)
		}
		if got := integration.storedChannelRevision(t); got != "1" {
			t.Fatalf("saved annotation = %q, want the old revision 1 while the write is unfinished", got)
		}
		stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
		if err != nil || !exists || revision != 2 || stored != `{"bearerToken":"pending-token"}` {
			t.Fatalf("stored record = %q revision %d exists %v (%v), want the pending token kept at revision 2",
				stored, revision, exists, err)
		}
		if len(writer.writes) != 1 {
			t.Fatalf("executor writes = %d, want one pending write", len(writer.writes))
		}

		if err := writer.commit(context.Background()); err != nil {
			t.Fatalf("release the unfinished write: %v", err)
		}
		if got := integration.storedChannelRevision(t); got != "2" {
			t.Fatalf("saved annotation after the pending write landed = %q, want 2", got)
		}
		_, version := integration.channelConfigVersion(t)
		status, delivered, payload := integration.deliver(t, credentialpkg.Request{
			AttemptID: "attempt-pending", ChannelUID: uid, ConfigVersion: version, Destination: channelEndpoint,
		})
		if status != http.StatusOK || string(delivered.Credential) != `{"bearerToken":"pending-token"}` {
			t.Fatalf("delivery after the pending write landed = %d %s, want the pending token", status, payload)
		}
	})

	t.Run("canceled request with unfinished write", func(t *testing.T) {
		integration := newChannelIntegration(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		integration.server.dynamic = hookedDynamic{
			Interface: integration.dynamic,
			update: func(ctx context.Context) error {
				cancel()
				<-ctx.Done()
				return ctx.Err()
			},
		}
		response := integration.update(ctx,
			channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
		if response.Code != http.StatusServiceUnavailable ||
			errorCodeOf(t, response) != CodeCredentialRevisionProjectionFailed {
			t.Fatalf("canceled write = %d (%s), want the unconfirmed projection failure",
				response.Code, response.Body.String())
		}
		var body struct {
			Error struct {
				SideEffects SideEffects `json:"sideEffects"`
			} `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil ||
			body.Error.SideEffects != SideEffectsUnknown {
			t.Fatalf("side effects = %q (%v), want %q for the unfinished canceled write",
				body.Error.SideEffects, err, SideEffectsUnknown)
		}
		if got := integration.storedChannelRevision(t); got != "1" {
			t.Fatalf("saved annotation = %q, want the old revision 1", got)
		}
		stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
		if err != nil || !exists || revision != 2 || stored != channelCredential {
			t.Fatalf("stored record = %q revision %d exists %v (%v), want the unconfirmed revision 2 kept",
				stored, revision, exists, err)
		}
	})
}

// TestChannelCredentialWrite__confirmsTheLandedProjectionAfterRequestCancellation
// pins the bounded readback on the landed branch: even when the original
// request is already canceled, reading the object and the Secret must use a
// replacement context so a landed projection reports success instead of
// unknown.
func TestChannelCredentialWrite__confirmsTheLandedProjectionAfterRequestCancellation(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writer := &cancelingLandingExtensionWriter{dynamic: integration.dynamic, cancel: cancel}
	integration.server.extensionWriter = writer

	response := integration.update(ctx,
		channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("canceled landed write = %d (%s), want the accepted write",
			response.Code, response.Body.String())
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one", len(writer.writes))
	}
	if got := integration.storedChannelRevision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the landed projection", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the new token at revision 2",
			stored, revision, exists, err)
	}
	_, newVersion := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != channelCredential {
		t.Fatalf("new-version delivery = %d %s, want the new token", status, payload)
	}
	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusConflict || bytes.Contains(payload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", status, payload)
	}
}

// TestChannelCredentialWrite__doesNotAdoptAnUnconfirmedRevisionOnAnOmittedTokenUpdate
// pins NOTIFY-C-10's unknown-state recovery: after a projection outcome is
// unknown and the object never landed, readback recovery must not let a
// credential-omitting update commit the unconfirmed stored revision. Retrying
// the credential converges object and store without incrementing the revision.
func TestChannelCredentialWrite__doesNotAdoptAnUnconfirmedRevisionOnAnOmittedTokenUpdate(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, _ := integration.channelConfigVersion(t)
	projection := &unconfirmedProjectionDynamic{
		Interface:  integration.dynamic,
		failUpdate: true,
		failGet:    true,
		updateErr:  errors.New("the projection outcome is unknown"),
	}
	integration.server.dynamic = projection
	body := channelManifest("hooks", channelEndpoint, channelBearerToken, "7")

	first := integration.update(context.Background(), body)
	if first.Code != http.StatusServiceUnavailable ||
		errorCodeOf(t, first) != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("first write = %d (%s), want the unconfirmed projection failure",
			first.Code, first.Body.String())
	}
	if got := integration.storedChannelRevision(t); got != "1" {
		t.Fatalf("saved annotation = %q, want the old revision 1 while unconfirmed", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the unconfirmed revision 2 kept",
			stored, revision, exists, err)
	}

	// Readback recovers while the object still has not landed the projection.
	projection.allowReadback()
	normal := integration.update(context.Background(),
		renderChannelManifest("hooks", "7", channelSpec(channelEndpoint, nil),
			map[string]any{"example.test/note": "edited"}))
	if normal.Code != http.StatusServiceUnavailable ||
		errorCodeOf(t, normal) != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("omitted-token update = %d (%s), want the unconfirmed revision refused",
			normal.Code, normal.Body.String())
	}
	saved, err := integration.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the channel after the refused update: %v", err)
	}
	if got := saved.GetAnnotations()[credentialRevisionKey]; got != "1" {
		t.Fatalf("saved annotation = %q, want the unconfirmed revision not adopted", got)
	}
	if got := saved.GetAnnotations()["example.test/note"]; got != "" {
		t.Fatalf("saved note annotation = %q, want the refused update to leave the object untouched", got)
	}
	stored, revision, exists, err = integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record after refused update = %q revision %d exists %v (%v), want revision 2 kept",
			stored, revision, exists, err)
	}

	// An explicit credential retry converges the projection without bumping
	// the revision because the stored value is unchanged.
	converged := integration.update(context.Background(), body)
	if converged.Code != http.StatusAccepted {
		t.Fatalf("credential retry = %d (%s), want the converged write",
			converged.Code, converged.Body.String())
	}
	if got := integration.storedChannelRevision(t); got != "2" {
		t.Fatalf("saved annotation after convergence = %q, want 2", got)
	}
	stored, revision, exists, err = integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record after convergence = %q revision %d exists %v (%v), want revision 2",
			stored, revision, exists, err)
	}
	_, version := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-converged", ChannelUID: uid, ConfigVersion: version, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != channelCredential {
		t.Fatalf("converged delivery = %d %s, want the new token", status, payload)
	}
}

// TestChannelCredentialWrite__reportsUnknownWhenTheProjectionReadbackFails
// pins the ambiguous outcome: when the write answer is lost and the live
// object cannot be read back, the control plane must not restore the Secret or
// claim a rollback; the stored revision stays aligned with the landed object
// and the answer reports unknown side effects.
func TestChannelCredentialWrite__reportsUnknownWhenTheProjectionReadbackFails(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, _ := integration.channelConfigVersion(t)
	integration.server.dynamic = lostAnswerDynamic{
		Interface: integration.dynamic,
		state:     &lostAnswerState{},
		updateErr: errors.New("the update answer was lost after commit"),
		getErr:    errors.New("the readback is unavailable"),
	}

	response := integration.update(context.Background(),
		channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d (%s), want the retryable projection failure",
			response.Code, response.Body.String())
	}
	var body struct {
		Error struct {
			Code        string      `json:"code"`
			SideEffects SideEffects `json:"sideEffects"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode the failure answer %s: %v", response.Body.String(), err)
	}
	if body.Error.Code != CodeCredentialRevisionProjectionFailed ||
		body.Error.SideEffects != SideEffectsUnknown {
		t.Fatalf("failure = %q / %q, want %q with unknown side effects",
			body.Error.Code, body.Error.SideEffects, CodeCredentialRevisionProjectionFailed)
	}
	if got := integration.storedChannelRevision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 kept while the outcome is unknown", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the landed revision 2 kept",
			stored, revision, exists, err)
	}

	_, newVersion := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != channelCredential {
		t.Fatalf("new-version delivery = %d %s, want the landed new token", status, payload)
	}
}

// TestChannelCredentialMaterialize__keepsTheLandedProjectionWhenTheAnswerIsLost
// pins the shared materialization path: when the terminal placeholder update
// landed but its answer was lost, the placeholder labels drop with the desired
// state, the stored revision stays aligned, and the new version delivers.
func TestChannelCredentialMaterialize__keepsTheLandedProjectionWhenTheAnswerIsLost(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	current, err := integration.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the seeded channel: %v", err)
	}
	placeholder := current.DeepCopy()
	placeholder.SetLabels(map[string]string{
		PlaceholderLabel: "true", PlaceholderPlanLabel: "plan-1",
	})
	if _, err := integration.dynamic.Resource(integrationChannelGVR).Update(
		context.Background(), placeholder, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("stage the placeholder: %v", err)
	}
	writer := &landingExtensionWriter{
		dynamic: integration.dynamic,
		failure: &Error{
			Code: CodeExtensionWriteUnavailable, Message: "执行方应答丢失",
			Stage: StageApply, Retryable: true, SideEffects: SideEffectsUnknown,
		},
	}
	integration.server.extensionWriter = writer
	manifest := map[string]any{}
	if err := json.Unmarshal([]byte(channelManifest("hooks", channelEndpoint, channelBearerToken, "")), &manifest); err != nil {
		t.Fatalf("decode the manifest: %v", err)
	}
	object, failure := decodeObject(channelType(), "", manifest)
	if failure != nil {
		t.Fatalf("decode the channel: %s", failure.Message)
	}
	if failure := integration.server.materializePlaceholder(
		context.Background(), object, types.UID(uid)); failure != nil {
		t.Errorf("materialize = %+v, want the landed write accepted", failure)
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one terminal materialization write", len(writer.writes))
	}
	if got := integration.storedChannelRevision(t); got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the landed materialization", got)
	}
	saved, err := integration.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the materialized channel: %v", err)
	}
	if saved.GetLabels()[PlaceholderLabel] != "" || saved.GetLabels()[PlaceholderPlanLabel] != "" {
		t.Fatalf("saved labels = %v, want the placeholder labels removed", saved.GetLabels())
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != channelCredential {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want the new token at revision 2",
			stored, revision, exists, err)
	}

	_, newVersion := integration.channelConfigVersion(t)
	status, delivered, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: channelEndpoint,
	})
	if status != http.StatusOK || string(delivered.Credential) != channelCredential {
		t.Fatalf("new-version delivery = %d %s, want the new token", status, payload)
	}
	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: channelEndpoint,
	})
	if status != http.StatusConflict || bytes.Contains(payload, []byte("s3cr3t")) {
		t.Fatalf("old-version delivery = %d %s, want a mismatch without the new token", status, payload)
	}
}

// TestChannelCredentialWrite__clearsTheStoredCredentialWhenTheEndpointChanges
// pins NOTIFY-C-1 and NOTIFY-C-10 across the write and delivery entries:
// changing the endpoint while omitting bearerToken clears the previous
// registration, bumps the projected revision, refuses the old version and
// reports the new version as missing a credential.
func TestChannelCredentialWrite__clearsTheStoredCredentialWhenTheEndpointChanges(t *testing.T) {
	integration := newChannelIntegration(t, nil)
	uid, oldVersion := integration.channelConfigVersion(t)
	if uid != "channel-uid" || oldVersion != "2.1" {
		t.Fatalf("seeded channel = uid %q version %q, want channel-uid 2.1", uid, oldVersion)
	}
	newEndpoint := "https://hooks.example.test/rotated"

	update := updateChannel(t, integration.server, "hooks",
		channelManifest("hooks", newEndpoint, "", "7"))
	if update.Code != http.StatusAccepted {
		t.Fatalf("channel update = %d (%s), want the accepted write", update.Code, update.Body.String())
	}
	saved, err := integration.dynamic.Resource(integrationChannelGVR).Get(context.Background(), "hooks", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the saved channel: %v", err)
	}
	if got := nestedText(saved.Object, "spec", "configuration", "endpoint"); got != newEndpoint {
		t.Fatalf("saved endpoint = %q, want %q", got, newEndpoint)
	}
	if got := saved.GetAnnotations()[credentialRevisionKey]; got != "2" {
		t.Fatalf("saved annotation = %q, want 2 after the implicit clear", got)
	}
	stored, revision, exists, err := integration.store.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 2 || stored != "" {
		t.Fatalf("stored record = %q revision %d exists %v (%v), want a cleared record at revision 2",
			stored, revision, exists, err)
	}

	status, _, payload := integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-old", ChannelUID: uid, ConfigVersion: oldVersion, Destination: newEndpoint,
	})
	if status != http.StatusConflict || !bytes.Contains(payload, []byte(credentialpkg.CodeTargetMismatch)) {
		t.Fatalf("old-version delivery after clear = %d %s, want a target mismatch", status, payload)
	}

	_, newVersion := integration.channelConfigVersion(t)
	status, _, payload = integration.deliver(t, credentialpkg.Request{
		AttemptID: "attempt-new", ChannelUID: uid, ConfigVersion: newVersion, Destination: newEndpoint,
	})
	if status != http.StatusUnprocessableEntity || !bytes.Contains(payload, []byte(credentialpkg.CodeCredentialMissing)) {
		t.Fatalf("new-version delivery after clear = %d %s, want %s", status, payload, credentialpkg.CodeCredentialMissing)
	}
}

// cancelingWriter cancels the request while the executor write is in flight
// and then reports the retryable executor refusal.
type cancelingWriter struct {
	cancel context.CancelFunc
	writes int
}

// Submit implements ExtensionWriter.
func (w *cancelingWriter) Submit(ctx context.Context, _ ExtensionWrite) (types.UID, *Error) {
	w.writes++
	if w.cancel != nil {
		w.cancel()
		<-ctx.Done()
		return "", &Error{
			Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
			Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
		}
	}
	return "", nil
}

// TestChannelCredentialCreate__restoresTheStoreAfterACanceledProjection pins
// NOTIFY-C-5 / NOTIFY-C-10 on the create path: a projection that fails after
// the Secret write restores the store through a bounded context that survives
// request cancellation, and a retry lands the new credential.
func TestChannelCredentialCreate__restoresTheStoreAfterACanceledProjection(t *testing.T) {
	kube := k8sfake.NewSimpleClientset()
	store := credentialpkg.ClusterCredentials{Kube: cancelAwareKube{kube}, Namespace: integrationNamespace}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writer := &cancelingWriter{cancel: cancel}
	server := channelServer(store, writer, nil, nil, nil, nil)
	body := channelManifest("hooks", channelEndpoint, channelBearerToken, "")
	request := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/Channel?apiVersion="+notification.APIGroup+"/"+notification.ObjectVersion,
		strings.NewReader(body)).WithContext(ctx)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable ||
		errorCodeOf(t, response) != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("canceled create = %d %s, want the retryable projection failure", response.Code, response.Body.String())
	}
	if _, revision, exists, err := store.Stored(context.Background(), "hooks"); err != nil || exists || revision != 0 {
		t.Fatalf("stored record after canceled create = revision %d exists %v (%v), want the restored absence",
			revision, exists, err)
	}

	writer.cancel = nil
	retried := createChannel(t, server, body)
	if retried.Code != http.StatusAccepted {
		t.Fatalf("retried create = %d (%s), want the accepted write", retried.Code, retried.Body.String())
	}
	if credential, revision, exists, err := store.Stored(context.Background(), "hooks"); err != nil || !exists ||
		revision != 1 || credential != channelCredential {
		t.Fatalf("stored record after retry = %q revision %d exists %v (%v), want the new token at revision 1",
			credential, revision, exists, err)
	}
}

// TestChannelCredentialMaterialize__restoresAfterACanceledProjection pins the
// same rollback on the placeholder materialization path: the credential lands
// with the terminal write, so a canceled projection restores the previous
// record and leaves the placeholder unchanged.
func TestChannelCredentialMaterialize__restoresAfterACanceledProjection(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writer := &cancelingWriter{cancel: cancel}
	placeholder := map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name": "hooks", "uid": "channel-uid", "resourceVersion": "7",
			"labels":      map[string]any{PlaceholderLabel: "true", PlaceholderPlanLabel: "plan-1"},
			"annotations": map[string]any{credentialRevisionKey: "1"},
		},
		"spec": stored["spec"],
	}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: placeholder}}
	server := channelServer(store, writer, nil, nil, recorder, nil)
	manifest := map[string]any{}
	if err := json.Unmarshal([]byte(channelManifest("hooks", channelEndpoint, channelBearerToken, "")), &manifest); err != nil {
		t.Fatalf("decode the manifest: %v", err)
	}
	object, failure := decodeObject(channelType(), "", manifest)
	if failure != nil {
		t.Fatalf("decode the channel: %s", failure.Message)
	}
	failure = server.materializePlaceholder(ctx, object, "channel-uid")
	if failure == nil || failure.Code != CodeCredentialRevisionProjectionFailed || failure.SideEffects != SideEffectsNone {
		t.Fatalf("materialize failure = %+v, want the rolled-back projection failure", failure)
	}
	if writer.writes != 1 {
		t.Fatalf("executor writes = %d, want one attempted terminal write", writer.writes)
	}
	if store.restores != 1 || store.values["hooks"] != `{"bearerToken":"previous"}` || store.revisions["hooks"] != 1 {
		t.Fatalf("restores = %d record = %q revision %d, want the previous credential put back",
			store.restores, store.values["hooks"], store.revisions["hooks"])
	}
	if recorder.submitted != nil {
		t.Fatalf("the failed materialization landed an object: %v", recorder.submitted)
	}
	if got := nestedText(recorder.current.Object, "metadata", "annotations", credentialRevisionKey); got != "1" {
		t.Fatalf("placeholder annotation = %q, want the old revision 1", got)
	}
}
