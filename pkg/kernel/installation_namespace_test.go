package kernel

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/credential"
	"github.com/tsic404/kosd/pkg/endpoint"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/instance"
	"github.com/tsic404/kosd/pkg/panel"
	"github.com/tsic404/kosd/pkg/windowrouting"
	"github.com/tsic404/kosd/pkg/write"
)

// TestInstallationSources__read_preview_keys_and_channel_credentials_from_the_installation_namespace
// covers KOSD-C-140 / KOSD-TC-240: with a non-default installation namespace,
// the preview key ring signs with that namespace's key and the notification
// credential read returns that namespace's Secret.
func TestInstallationSources__read_preview_keys_and_channel_credentials_from_the_installation_namespace(t *testing.T) {
	namespace := nonDefaultInstallationNamespace(t)

	key := []byte("0123456789abcdef0123456789abcdef")
	otherKey := []byte("abcdef0123456789abcdef0123456789")
	kube := fake.NewSimpleClientset(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: instance.PreviewKeysSecretName},
			Data:       map[string][]byte{instance.PreviewKeysDataKey: previewKeyringDocument(t, "k1", key)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: instance.PreviewKeysSecretName},
			Data:       map[string][]byte{instance.PreviewKeysDataKey: previewKeyringDocument(t, "k1", otherKey)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: credential.CredentialSecret},
			Data:       map[string][]byte{"hooks": []byte(`{"bearerToken":"installation-token"}`)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: credential.CredentialSecret},
			Data:       map[string][]byte{"hooks": []byte(`{"bearerToken":"system-token"}`)},
		},
	)
	dynamicClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())

	secrets := installationSecrets(namespace, dynamicClient, kube)
	value, set, err := secrets.Secret(context.Background(), "hooks")
	if err != nil {
		t.Fatalf("read the channel credential: %v", err)
	}
	if !set || value != `{"bearerToken":"installation-token"}` {
		t.Fatalf("channel credential = (%q, %v), want the installation namespace credential", value, set)
	}

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	refs := installationPreviewRefs(namespace, kube)
	refs.Now = func() time.Time { return now }
	reference, err := refs.Issue(context.Background(), instance.PreviewClaims{
		Protocol:       "preview-confirm-v1",
		ConfirmationID: "cid-1",
		IssuedAt:       now,
		SessionID:      "session-1",
		Account:        "owner-1",
		Action:         "upgrade",
		Namespace:      "default",
		Name:           "web",
		TargetUID:      "uid-1",
		BasisDigest:    "basis-1",
	})
	if err != nil {
		t.Fatalf("issue a preview reference from the installation namespace ring: %v", err)
	}
	claims, err := refs.Verify(context.Background(), reference, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("verify the preview reference: %v", err)
	}
	if claims.Installation != namespace {
		t.Fatalf("installation claim = %q, want %q", claims.Installation, namespace)
	}

	// The system namespace carries a different key, so a ring read from the
	// wrong namespace cannot verify this reference.
	otherRefs := instance.NewPreviewRefs(
		instance.ClusterPreviewKeys{Kube: kube, Namespace: api.SystemNamespace},
		namespace,
		func() time.Time { return now },
	)
	if _, err := otherRefs.Verify(context.Background(), reference, now.Add(time.Minute)); !errors.Is(err, instance.ErrPreviewStale) {
		t.Fatalf("verification with the system namespace ring = %v, want ErrPreviewStale", err)
	}
}

// TestInstallationSources__keep_reads_in_the_system_namespace_without_configuration
// covers KOSD-C-140's default namespace behavior: an unconfigured process keeps
// reading the preview key ring and channel credentials from the system namespace.
func TestInstallationSources__keep_reads_in_the_system_namespace_without_configuration(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	kube := fake.NewSimpleClientset(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: instance.PreviewKeysSecretName},
			Data:       map[string][]byte{instance.PreviewKeysDataKey: previewKeyringDocument(t, "k1", key)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: credential.CredentialSecret},
			Data:       map[string][]byte{"hooks": []byte(`{"bearerToken":"system-token"}`)},
		},
	)
	dynamicClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	options, err := parseOptions(nil, filepath.Join(t.TempDir(), "missing"))
	if err != nil {
		t.Fatalf("parse the default installation arguments: %v", err)
	}
	namespace := options.Namespace
	if namespace != api.SystemNamespace {
		t.Fatalf("default installation namespace = %q, want %q", namespace, api.SystemNamespace)
	}

	secrets := installationSecrets(namespace, dynamicClient, kube)
	value, set, err := secrets.Secret(context.Background(), "hooks")
	if err != nil || !set || value != `{"bearerToken":"system-token"}` {
		t.Fatalf("channel credential = (%q, %v, %v), want the system namespace credential", value, set, err)
	}

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	refs := installationPreviewRefs(namespace, kube)
	refs.Now = func() time.Time { return now }
	reference, err := refs.Issue(context.Background(), instance.PreviewClaims{
		Protocol:       "preview-confirm-v1",
		ConfirmationID: "cid-1",
		IssuedAt:       now,
		SessionID:      "session-1",
		Account:        "owner-1",
		Action:         "upgrade",
		Namespace:      "default",
		Name:           "web",
		TargetUID:      "uid-1",
		BasisDigest:    "basis-1",
	})
	if err != nil {
		t.Fatalf("issue a preview reference from the default ring: %v", err)
	}
	if _, err := refs.Verify(context.Background(), reference, now.Add(time.Minute)); err != nil {
		t.Fatalf("verify the default-namespace preview reference: %v", err)
	}
}

func previewKeyringDocument(t *testing.T, active string, key []byte) []byte {
	t.Helper()
	document, err := json.Marshal(map[string]any{
		"active":       active,
		"keys":         map[string]string{active: base64.StdEncoding.EncodeToString(key)},
		"retiring":     map[string]*time.Time{},
		"lastRotation": nil,
	})
	if err != nil {
		t.Fatalf("encode the preview key ring: %v", err)
	}
	return document
}

// nonDefaultInstallationNamespace resolves the installation namespace from the
// Pod-mounted service-account namespace through the process option parser.
func nonDefaultInstallationNamespace(t *testing.T) string {
	t.Helper()
	mounted := filepath.Join(t.TempDir(), "namespace")
	if err := os.WriteFile(mounted, []byte("ops-system\n"), 0o600); err != nil {
		t.Fatalf("write the service-account namespace: %v", err)
	}
	options, err := parseOptions(nil, mounted)
	if err != nil {
		t.Fatalf("parse the installation arguments: %v", err)
	}
	if options.Namespace != "ops-system" {
		t.Fatalf("installation namespace = %q, want ops-system", options.Namespace)
	}
	return options.Namespace
}

// installationBackend is one approved controller backend the installation
// renders for the credential and registration documents.
func installationBackend() controllerbackend.Backend {
	return controllerbackend.Backend{
		Component:           "widgets",
		ComponentUID:        "uid-widgets",
		Identifier:          "example.widgets",
		Controller:          "widget",
		Group:               "widgets.example.test",
		Image:               "registry.example.test/widgets@sha256:" + strings.Repeat("a", 64),
		Endpoint:            "https://127.0.0.1:1",
		ServiceAccount:      "widget-controller",
		Namespace:           "apps",
		PermissionsVerified: true,
	}
}

// renderedDocument finds one installation-rendered object.
func renderedDocument(t *testing.T, documents []controllerbackend.Document, kind, name string) controllerbackend.Document {
	t.Helper()
	for _, document := range documents {
		if document.Object.GetKind() == kind && document.Object.GetName() == name {
			return document
		}
	}
	t.Fatalf("rendered documents carry no %s %s", kind, name)
	return controllerbackend.Document{}
}

// renderedConfigMap converts one rendered ConfigMap into the object a cluster
// stores.
func renderedConfigMap(t *testing.T, document controllerbackend.Document) *corev1.ConfigMap {
	t.Helper()
	data, found, err := unstructured.NestedStringMap(document.Object.Object, "data")
	if err != nil || !found {
		t.Fatalf("rendered %s/%s carries no string data: %v", document.Object.GetNamespace(), document.Object.GetName(), err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: document.Object.GetName(), Namespace: document.Object.GetNamespace()},
		Data:       data,
	}
}

// installationPageDeclarations is a fixed page projection for a page read.
type installationPageDeclarations struct {
	page extension.Page
}

// Pages implements pages.Declarations.
func (d installationPageDeclarations) Pages() []extension.Page { return []extension.Page{d.page} }

// PageFor implements pages.Declarations.
func (d installationPageDeclarations) PageFor(id string, role write.Role) (extension.Page, bool) {
	if d.page.ID != id || !d.page.Allows(role) {
		return extension.Page{}, false
	}
	return d.page, true
}

// TestInstallationCredentialSeams__share_one_installation_namespace pins
// KOSD-C-113, KOSD-C-114 and KOSD-C-140: saving a channel credential through
// the control plane's store, reading the page's credential state and handing
// the credential to the private entry all target the same installation
// namespace record. The bindings and attempt ledger are read back from the
// installation same-namespace write path, so a namespace mismatch surfaces as a
// different object rather than a pre-seeded Secret.
func TestInstallationCredentialSeams__share_one_installation_namespace(t *testing.T) {
	ctx := context.Background()
	namespace := nonDefaultInstallationNamespace(t)

	channelGVR := schema.GroupVersionResource{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceChannel,
	}
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{channelGVR: "ChannelList"},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
			"kind":       notification.KindChannel,
			"metadata":   map[string]any{"name": "hooks"},
			"spec":       map[string]any{"kind": "webhook", "endpoint": "https://hooks.example.test/notify"},
		}},
	)

	documents, err := controllerbackend.Documents(controllerbackend.Spec{
		Namespace: namespace,
		Install:   "install-1",
		Backends:  []controllerbackend.Backend{installationBackend()},
	})
	if err != nil {
		t.Fatalf("render the installation credential entry: %v", err)
	}
	bindingsDocument := renderedDocument(t, documents, "ConfigMap", controllerbackend.CredentialBindingConfigMap)

	// The system namespace carries sentinels for every credential seam, so a
	// read or write that targets the wrong namespace hits a different record.
	systemBindings := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: credential.BindingConfigMap, Namespace: api.SystemNamespace},
		Data: map[string]string{
			credential.BindingConfigKey: `[{"install":"system-install","controller":"system","serviceAccount":"system-account","namespace":"apps","certificateSHA256":"` + strings.Repeat("b", 64) + `","enabled":true}]`,
		},
	}
	kube := fake.NewSimpleClientset(
		renderedConfigMap(t, bindingsDocument),
		systemBindings,
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: credential.CredentialSecret},
			Data:       map[string][]byte{"mail": []byte(`{"bearerToken":"system-token"}`)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: api.SystemNamespace, Name: credential.AttemptLedger},
			Data:       map[string][]byte{credential.AttemptLedgerKey: []byte(`{"install-1/attempt-2":"2099-01-01T00:00:00Z"}`)},
		},
	)
	seams := newInstallationCredentialSeams(namespace, dynamicClient, kube, slog.New(slog.DiscardHandler))

	// Save and rotate through the production write path.
	if _, _, err := seams.Store.PutRevision(ctx, "hooks", `{"bearerToken":"installation-token"}`); err != nil {
		t.Fatalf("save the channel credential: %v", err)
	}
	revision, _, err := seams.Store.PutRevision(ctx, "hooks", `{"bearerToken":"rotated-token"}`)
	if err != nil {
		t.Fatalf("rotate the channel credential: %v", err)
	}
	if revision != 2 {
		t.Fatalf("stored revision = %d, want 2", revision)
	}
	systemSecret, err := kube.CoreV1().Secrets(api.SystemNamespace).Get(ctx, credential.CredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the system namespace credential: %v", err)
	}
	if _, present := systemSecret.Data["hooks"]; present {
		t.Fatal("the save path wrote the channel credential into the system namespace")
	}
	if got := string(systemSecret.Data["mail"]); got != `{"bearerToken":"system-token"}` {
		t.Fatalf("system namespace credential = %q, want the untouched sentinel", got)
	}

	page := panel.New(installationPageDeclarations{page: extension.Page{
		ID: "notifications", Title: "通知", Location: "panel", ReadOnly: true,
		Items: []extension.PageItem{{
			ID: notification.ItemChannels, Label: "渠道",
			Source:    notification.SourceObject,
			Reference: notification.Identifier + "/" + notification.ItemChannels,
		}},
	}}, panel.Config{
		Dynamic:             dynamicClient,
		NotificationSecrets: seams.Page,
		Now:                 func() time.Time { return time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC) },
	})
	rendered, failure := page.Read(ctx, identity.Session{Username: "owner", Role: write.RoleOwner}, "notifications")
	if failure != nil {
		t.Fatalf("read the notification page: %+v", failure)
	}
	if len(rendered.Items) != 1 {
		t.Fatalf("notification page items = %d, want the channels item", len(rendered.Items))
	}
	channels, ok := rendered.Items[0].Value.([]notification.Channel)
	if !ok || len(channels) != 1 {
		t.Fatalf("notification channels = %T %+v, want one projected channel", rendered.Items[0].Value, rendered.Items[0].Value)
	}
	if !channels[0].CredentialSet {
		t.Fatal("the page reported no credential although the installation save path stored one")
	}
	encoded, err := json.Marshal(rendered)
	if err != nil {
		t.Fatalf("encode the page: %v", err)
	}
	if strings.Contains(string(encoded), "rotated-token") || strings.Contains(string(encoded), "bearerToken") {
		t.Fatalf("the page leaked the stored credential: %s", encoded)
	}

	value, deliveredRevision, exists, err := seams.Entry.Channels.Stored(ctx, "hooks")
	if err != nil {
		t.Fatalf("read the delivery credential: %v", err)
	}
	if !exists || deliveredRevision != revision || value != `{"bearerToken":"rotated-token"}` {
		t.Fatalf("delivery credential = (%q, %d, %v), want the rotated installation credential at revision %d", value, deliveredRevision, exists, revision)
	}

	bindings, err := seams.Entry.Bindings.Bindings(ctx)
	if err != nil {
		t.Fatalf("read the installation bindings: %v", err)
	}
	if len(bindings) != 1 || bindings[0].Install != "install-1" || bindings[0].Controller != "widget" ||
		bindings[0].ServiceAccount != "widget-controller" || !bindings[0].Enabled {
		t.Fatalf("bindings = %+v, want the rendered installation approval", bindings)
	}

	first, err := seams.Entry.Ledger.Claim(ctx, "install-1", "attempt-2", time.Now().Add(time.Minute))
	if err != nil || !first {
		t.Fatalf("first ledger claim = (%v, %v), want the attempt recorded in the installation namespace", first, err)
	}
	replay, err := seams.Entry.Ledger.Claim(ctx, "install-1", "attempt-2", time.Now().Add(time.Minute))
	if err != nil || replay {
		t.Fatalf("replay ledger claim = (%v, %v), want the recorded attempt refused", replay, err)
	}
	if _, err := kube.CoreV1().Secrets(namespace).Get(ctx, credential.AttemptLedger, metav1.GetOptions{}); err != nil {
		t.Fatalf("read the installation attempt ledger: %v", err)
	}
	systemLedger, err := kube.CoreV1().Secrets(api.SystemNamespace).Get(ctx, credential.AttemptLedger, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the system attempt ledger: %v", err)
	}
	if got := string(systemLedger.Data[credential.AttemptLedgerKey]); got != `{"install-1/attempt-2":"2099-01-01T00:00:00Z"}` {
		t.Fatalf("system attempt ledger = %q, want the untouched sentinel", got)
	}
}

// TestRuntimeManager__reads_registration_and_client_secret_from_the_installation_namespace
// pins KOSD-C-110's installation seam: a non-default installation reads the
// controller run registration and the kernel's client certificate from its own
// namespace, not the system namespace.
func TestRuntimeManager__reads_registration_and_client_secret_from_the_installation_namespace(t *testing.T) {
	ctx := context.Background()
	namespace := nonDefaultInstallationNamespace(t)

	documents, err := controllerbackend.Documents(controllerbackend.Spec{
		Namespace: namespace,
		Install:   "install-1",
		Backends:  []controllerbackend.Backend{installationBackend()},
	})
	if err != nil {
		t.Fatalf("render the controller registration: %v", err)
	}
	registration := renderedConfigMap(t, renderedDocument(t, documents, "ConfigMap", controllerbackend.ControllerRuntimeConfigMap))
	systemRegistration := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: api.SystemNamespace},
		Data: map[string]string{
			ControllerRuntimeConfigKey: `[{"identifier":"example.system","controller":"system","endpoint":"https://system.example.test:8443"}]`,
		},
	}
	pki := newRuntimePKI(t)
	expected, err := tls.X509KeyPair(pki.clientCert, pki.clientKey)
	if err != nil {
		t.Fatalf("build the expected client identity: %v", err)
	}
	kube := fake.NewSimpleClientset(
		registration,
		systemRegistration,
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: namespace},
			Data:       map[string][]byte{"tls.crt": pki.clientCert, "tls.key": pki.clientKey},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: api.SystemNamespace},
			Data:       map[string][]byte{"tls.crt": []byte("not a certificate")},
		},
	)
	manager := NewRuntimeManager(RuntimeManagerOptions{
		Kube:      kube,
		Namespace: namespace,
		Log:       slog.New(slog.DiscardHandler),
		Now:       func() time.Time { return time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC) },
	})
	manager.Refresh(ctx)
	manager.mu.Lock()
	registrations := append([]ControllerRegistration(nil), manager.registrations...)
	registrationErr := manager.registrationErr
	certificate := manager.certificate
	manager.mu.Unlock()
	if registrationErr != nil {
		t.Fatalf("refresh the controller registration: %v", registrationErr)
	}
	if len(registrations) != 1 || registrations[0].Identifier != "example.widgets" || registrations[0].Controller != "widget" {
		t.Fatalf("registrations = %+v, want the entry rendered in the installation namespace", registrations)
	}
	if certificate == nil || len(certificate.Certificate) == 0 || !bytes.Equal(certificate.Certificate[0], expected.Certificate[0]) {
		t.Fatal("the client certificate was not read from the installation namespace")
	}
}

// TestKernelLoops__reads_window_routing_from_the_installation_namespace pins
// KOSD-C-130: the routing snapshot and origin claims the install command
// renders in the control-plane namespace are the ones every window routing
// reader reads, including the asset observation read path.
func TestKernelLoops__reads_window_routing_from_the_installation_namespace(t *testing.T) {
	ctx := context.Background()
	namespace := nonDefaultInstallationNamespace(t)
	pki := newRuntimePKI(t)
	routingData := map[string]string{
		windowrouting.AssetUpstreamKey:    "https://asset.internal:8443",
		windowrouting.AssetUpstreamCAKey:  string(pki.caPEM),
		windowrouting.IngressClassNameKey: "nginx-raw",
		windowrouting.IngressProfilesKey: `[{"className":"nginx-raw","controller":"k8s.io/ingress-nginx","mode":"raw-pass","observedObjects":[` +
			`{"apiVersion":"networking.k8s.io/v1","kind":"IngressClass","namespace":"","name":"nginx-raw","uid":"class-uid","version":"12"},` +
			`{"apiVersion":"apps/v1","kind":"Deployment","namespace":"ingress-nginx","name":"controller","uid":"deploy-uid","version":"7"}]}]`,
	}
	claimsData := map[string]string{
		windowrouting.ClaimsKey: `{"https://site.test":{"componentUID":"comp","packageDigest":"sha256:site","appID":"site","state":"active","binding":{"endpointUID":"ep-1","applicationUID":"uid-app"}}}`,
	}
	kube := fake.NewSimpleClientset(
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: windowrouting.RoutingConfigMapName, Namespace: namespace, UID: "routing-ops", ResourceVersion: "1"},
			Data:       routingData,
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: windowrouting.OriginsConfigMapName, Namespace: namespace, UID: "claims-ops", ResourceVersion: "1"},
			Data:       claimsData,
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: windowrouting.RoutingConfigMapName, Namespace: api.SystemNamespace, UID: "routing-system", ResourceVersion: "1"},
			Data:       routingData,
		},
	)
	applicationsGVR := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{applicationsGVR: "ApplicationList"},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
			"kind":       "Application",
			"metadata":   map[string]any{"name": "shop", "namespace": "apps", "uid": "uid-app"},
		}},
	)
	observer := windowrouting.NewClusterAssetObserver(kube, nil, func() time.Time {
		return time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	})
	loops, err := newKernelLoops(loopConfig{
		Dynamic:       dynamicClient,
		Writer:        &write.Writer{Dynamic: dynamicClient},
		Projection:    NewProjection(),
		Kube:          kube,
		Namespace:     namespace,
		AssetObserver: observer,
		Logger:        slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("assemble the kernel loops: %v", err)
	}

	loops.observeWindowApplications(ctx)
	observation, observed := observer.Latest("apps", "shop")
	if !observed {
		t.Fatal("the asset observer did not read the installation namespace routing and claims")
	}
	if observation.ConfigUID != "routing-ops" {
		t.Fatalf("observed routing ConfigMap UID = %q, want the installation namespace routing-ops", observation.ConfigUID)
	}

	installerClaims, ok := loops.installInstaller().Claims.(windowrouting.ClusterClaimStore)
	if !ok || installerClaims.Namespace != namespace {
		t.Fatalf("installer claim store = %+v, want namespace %q", installerClaims, namespace)
	}
	policy, ok := loops.endpoint.Policy.(endpoint.WindowPolicy)
	if !ok {
		t.Fatalf("endpoint policy = %T, want endpoint.WindowPolicy", loops.endpoint.Policy)
	}
	policyClaims, ok := policy.Claims.(windowrouting.ClusterClaimStore)
	if !ok || policyClaims.Namespace != namespace {
		t.Fatalf("endpoint claim store = %+v, want namespace %q", policyClaims, namespace)
	}
	policyRouting, ok := policy.Routing.(windowrouting.ClusterRoutingReader)
	if !ok || policyRouting.Namespace != namespace {
		t.Fatalf("endpoint routing reader = %+v, want namespace %q", policyRouting, namespace)
	}
	origins, ok := loops.endpoint.Origins.(endpoint.WindowOriginBinder)
	if !ok {
		t.Fatalf("endpoint origin binder = %T, want endpoint.WindowOriginBinder", loops.endpoint.Origins)
	}
	originsStore, ok := origins.Store.(windowrouting.ClusterClaimStore)
	if !ok || originsStore.Namespace != namespace {
		t.Fatalf("endpoint origin binder store = %+v, want namespace %q", originsStore, namespace)
	}
	if loops.windowRouting.Namespace != namespace || loops.windowClaims.Namespace != namespace {
		t.Fatalf("application window readers = (%q, %q), want the installation namespace %q", loops.windowRouting.Namespace, loops.windowClaims.Namespace, namespace)
	}
}
