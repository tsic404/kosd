package endpoint

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// endpointResources are the native and kernel resources a round reads.
var endpointResources = map[schema.GroupVersionResource]string{
	{Group: api.Group, Version: "v1beta1", Resource: "endpoints"}:      "EndpointList",
	{Group: api.Group, Version: "v1beta1", Resource: "applications"}:   "ApplicationList",
	{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
	{Version: "v1", Resource: "services"}:                              "ServiceList",
	{Version: "v1", Resource: "secrets"}:                               "SecretList",
}

// endpointWriter builds the write path over a fake cluster.
func endpointWriter(objects ...*unstructured.Unstructured) (*write.Writer, *dynamicfake.FakeDynamicClient) {
	raw := make([]runtime.Object, 0, len(objects))
	for _, object := range objects {
		raw = append(raw, object)
	}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), endpointResources, raw...)
	fake.PrependReactor("patch", "*", applyPatchReactor(fake))
	return &write.Writer{
		Dynamic: fake,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "Endpoint"}:          "endpoints",
			{Group: api.Group, Kind: "Application"}:       "applications",
			{Group: "networking.k8s.io", Kind: "Ingress"}: "ingresses",
			{Kind: "Service"}:                             "services",
			{Kind: "Secret"}:                              "secrets",
		},
	}, fake
}

// applyPatchReactor stores a server-side apply as a merge of the submitted
// document into the tracked object; the fake tracker refuses a strategic merge
// patch on an unstructured custom resource.
func applyPatchReactor(fake *dynamicfake.FakeDynamicClient) clienttesting.ReactionFunc {
	return func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok {
			return false, nil, nil
		}
		resource, namespace, name := patch.GetResource(), patch.GetNamespace(), patch.GetName()
		current := map[string]any{}
		exists := true
		if stored, err := fake.Tracker().Get(resource, namespace, name); err != nil {
			exists = false
		} else if object, ok := stored.(*unstructured.Unstructured); ok {
			current = object.Object
		}
		incoming := map[string]any{}
		if err := json.Unmarshal(patch.GetPatch(), &incoming); err != nil {
			return true, nil, err
		}
		object := &unstructured.Unstructured{Object: mergeMaps(current, incoming)}
		object.SetNamespace(namespace)
		object.SetName(name)
		var err error
		if exists {
			err = fake.Tracker().Update(resource, object, namespace)
		} else {
			err = fake.Tracker().Create(resource, object, namespace)
		}
		if err != nil {
			return true, nil, err
		}
		return true, object, nil
	}
}

// mergeMaps merges incoming into current; objects merge recursively and arrays
// replace, which is how a partial apply reaches the stored object.
func mergeMaps(current, incoming map[string]any) map[string]any {
	merged := make(map[string]any, len(current)+len(incoming))
	for key, value := range current {
		merged[key] = value
	}
	for key, value := range incoming {
		if nested, ok := value.(map[string]any); ok {
			if existing, ok := merged[key].(map[string]any); ok {
				merged[key] = mergeMaps(existing, nested)
				continue
			}
		}
		merged[key] = value
	}
	return merged
}

// endpointFixture renders one stored endpoint.
func endpointFixture(name, uid string, managed bool, spec v1beta1.EndpointSpec) *unstructured.Unstructured {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&spec)
	if err != nil {
		panic(err)
	}
	labels := map[string]any{}
	if managed {
		labels[markers.ManagedBy] = write.ManagedByValue
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Endpoint",
		"metadata": map[string]any{
			"name": name, "namespace": "default", "uid": uid,
			"generation": int64(1), "labels": labels,
		},
		"spec": raw,
	}}
}

// applicationFixture renders one stored application.
func applicationFixture(name, uid string, paused bool) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": "default", "uid": uid},
		"spec":       map[string]any{"paused": paused},
	}}
}

// serviceFixture renders the target Service an HTTP endpoint refers to, with
// the named ports C-129 observes.
func serviceFixture(namespace, name string, ports ...string) *unstructured.Unstructured {
	rawPorts := make([]any, 0, len(ports))
	for index, port := range ports {
		rawPorts = append(rawPorts, map[string]any{
			"name": port, "port": int64(8080 + index), "targetPort": int64(8080 + index),
		})
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata":   map[string]any{"name": name, "namespace": namespace, "uid": "uid-service-" + name},
		"spec":       map[string]any{"ports": rawPorts},
	}}
}

// storedEndpoint reads one endpoint through the fake cluster.
func storedEndpoint(t *testing.T, fake *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := fake.Resource(schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: "endpoints"}).
		Namespace("default").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read endpoint %s: %v", name, err)
	}
	return object
}

// storedAction reports whether one named object exists under a resource.
func storedAction(t *testing.T, fake *dynamicfake.FakeDynamicClient, resource schema.GroupVersionResource, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := fake.Resource(resource).Namespace("default").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return object
}

// writeActions counts the writes one round made; reads and lists are excluded.
func writeActions(fake *dynamicfake.FakeDynamicClient) int {
	writes := 0
	for _, action := range fake.Actions() {
		switch action.GetVerb() {
		case "get", "list", "watch":
		default:
			writes++
		}
	}
	return writes
}

// reconcileRequest runs one round of one object.
func reconcileEndpointObject(t *testing.T, reconciler *Reconciler, kind, name string) reconcile.Result {
	t.Helper()
	result, err := reconciler.Reconcile(context.Background(), reconcile.Request{Kind: kind, Namespace: "default", Name: name})
	if err != nil {
		t.Fatalf("reconcile %s %s: %v", kind, name, err)
	}
	return result
}

// conditionOf returns one condition of a stored endpoint.
func conditionOf(t *testing.T, object *unstructured.Unstructured, conditionType string) *metav1.Condition {
	t.Helper()
	conditions, err := conditionsOf(object)
	if err != nil {
		t.Fatalf("read conditions: %v", err)
	}
	for index := range conditions {
		if conditions[index].Type == conditionType {
			return &conditions[index]
		}
	}
	return nil
}

// requireEndpointCondition requires one condition and its status.
func requireEndpointCondition(t *testing.T, object *unstructured.Unstructured, conditionType string, status metav1.ConditionStatus) *metav1.Condition {
	t.Helper()
	condition := conditionOf(t, object, conditionType)
	if condition == nil {
		t.Fatalf("no %s condition on %s", conditionType, object.GetName())
	}
	if condition.Status != status {
		t.Fatalf("%s = %+v, want %s", conditionType, condition, status)
	}
	return condition
}

// certPEM renders one self-signed certificate as the base64 of a PEM chain.
func certPEM(t *testing.T, notBefore, notAfter time.Time) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		DNSNames:     []string{"site.test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// certificateSecret renders the TLS secret an issuer writes.
func certificateSecret(name, encoded string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"data":       map[string]any{"tls.crt": encoded},
	}}
}

// KOSD-TC-16 / KOSD-AC-8
// TestLedgerForms__FiveFormsHoldDistinctKeysAndDoNotConflict states C-44's key
// space: the five shapes each allocate their own key, so one namespace carries
// a TCP, a UDP, an HTTP host, a sibling HTTP path and an mDNS advertisement at
// once (C-43, C-44).
func TestLedgerForms__FiveFormsHoldDistinctKeysAndDoNotConflict(t *testing.T) {
	ledger := NewLedger()
	forms := []struct {
		name string
		spec v1beta1.EndpointSpec
		key  string
	}{
		{"tcp", v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindTCP, TargetApp: "web", Port: 8080}, "tcp/8080"},
		{"udp", v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindUDP, TargetApp: "web", Port: 8080}, "udp/8080"},
		{"host", v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test"}, "host/site.test"},
		{"path", v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindHTTPPath, TargetApp: "web", Host: "other.test", Path: "/api"}, "path/other.test/api"},
		{"mdns", v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindMDNS, TargetApp: "web", ServiceName: "web", Port: 5353}, "mdns/web:5353"},
	}
	for _, form := range forms {
		ledger.Put(entry(form.name, form.spec))
	}
	for _, form := range forms {
		conflicts := ledger.Conflicts(entry(form.name, v1beta1.EndpointSpec{}).Ref)
		if len(conflicts) != 0 {
			t.Fatalf("%s conflicts = %v, want none across the five forms", form.name, conflicts)
		}
		stored, ok := ledger.Entry(entry(form.name, v1beta1.EndpointSpec{}).Ref)
		if !ok {
			t.Fatalf("%s is not in the ledger", form.name)
		}
		held := stored.Keys()
		if len(held) != 1 || held[0].String() != form.key {
			t.Fatalf("%s keys = %v, want %s", form.name, held, form.key)
		}
	}

	// The projection is the panel's read model: every form appears once and
	// only the shared-medium form carries its security note (C-43, C-50).
	rows := ledger.Projection()
	if len(rows) != len(forms) {
		t.Fatalf("projection has %d rows, want %d", len(rows), len(forms))
	}
	for _, row := range rows {
		if row.Spec.Kind == v1beta1.EndpointKindMDNS {
			if !row.SharedMedium || row.Note != SharedMediumNote {
				t.Fatalf("mdns row = %+v, want the shared-medium note", row)
			}
		} else if row.SharedMedium {
			t.Fatalf("%s row carries a shared-medium note", row.Ref.Name)
		}
	}
}

// KOSD-TC-16 / KOSD-AC-8
// TestConflict__MessageNamesTheOffendingKeyAndEveryPeer states the message a
// blocked condition carries: the key, the reason and the other holders (C-44).
func TestConflict__MessageNamesTheOffendingKeyAndEveryPeer(t *testing.T) {
	first := entry("first", v1beta1.EndpointSpec{Kind: v1beta1.EndpointKindTCP, TargetApp: "web", Port: 8080}).Ref
	duplicate := Conflict{Kind: ConflictDuplicateKey, Key: "tcp/8080", With: []write.Ref{first}}
	if message := duplicate.Message(); message != "duplicate key tcp/8080 shared with default/first" {
		t.Fatalf("duplicate message = %q", message)
	}
	exclusive := Conflict{Kind: ConflictHostExclusive, Key: "site.test", With: []write.Ref{first}}
	if message := exclusive.Message(); message != "host site.test is held by an http.host endpoint default/first" {
		t.Fatalf("exclusive message = %q", message)
	}
	missing := Conflict{Kind: ConflictTargetMissing, Key: "default/web"}
	if message := missing.Message(); message != "target application default/web does not exist" {
		t.Fatalf("missing message = %q", message)
	}
}

// KOSD-TC-41 / KOSD-AC-21
// TestCertificateState__ReportsTheValidityBoundaryAndUnreadableSecrets states
// C-46's certificate observation: a served certificate reports its issuer,
// expiry and whether it already sits in the warning window, while an expired,
// future or unreadable certificate names why it is not ready (C-46).
func TestCertificateState__ReportsTheValidityBoundaryAndUnreadableSecrets(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	spec := v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
		TLS: &v1beta1.EndpointTLS{},
	}
	item := entry("site", spec)

	cases := []struct {
		name        string
		secret      *unstructured.Unstructured
		ready       bool
		reason      string
		warn        bool
		notAfter    bool
		missingCert bool
	}{
		{
			name:     "valid certificate inside the warning window",
			secret:   certificateSecret("site-tls", certPEM(t, now.Add(-time.Hour), now.Add(10*time.Hour))),
			ready:    true,
			warn:     true,
			notAfter: true,
		},
		{
			name:     "valid certificate outside the warning window",
			secret:   certificateSecret("site-tls", certPEM(t, now.Add(-time.Hour), now.Add(60*24*time.Hour))),
			ready:    true,
			notAfter: true,
		},
		{
			name:     "expired certificate",
			secret:   certificateSecret("site-tls", certPEM(t, now.Add(-48*time.Hour), now.Add(-time.Hour))),
			reason:   ReasonCertificateExpired,
			notAfter: true,
		},
		{
			name:     "certificate whose validity starts later",
			secret:   certificateSecret("site-tls", certPEM(t, now.Add(time.Hour), now.Add(48*time.Hour))),
			reason:   ReasonCertificateNotYetValid,
			notAfter: true,
		},
		{
			name:   "secret carries no readable certificate",
			secret: certificateSecret("site-tls", "bm90IGEgY2VydGlmaWNhdGU="),
			reason: ReasonCertificateUnreadable,
		},
		{
			name:        "issuer wrote no secret yet",
			missingCert: true,
			reason:      ReasonCertificateMissing,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			var writer *write.Writer
			if test.missingCert {
				writer, _ = endpointWriter()
			} else {
				writer, _ = endpointWriter(test.secret)
			}
			reconciler := NewReconciler(writer, nil)
			reconciler.Now = func() time.Time { return now }

			certificate, err := reconciler.certificateState(context.Background(), item)
			if err != nil {
				t.Fatalf("certificateState: %v", err)
			}
			if certificate == nil {
				t.Fatal("a TLS endpoint observed no certificate state")
			}
			if certificate.Issuer != DefaultIssuer {
				t.Fatalf("issuer = %q, want the built-in issuer", certificate.Issuer)
			}
			if certificate.Ready != test.ready || certificate.Reason != test.reason || certificate.ExpiringSoon != test.warn {
				t.Fatalf("certificate = %+v, want ready=%v reason=%q warn=%v", certificate, test.ready, test.reason, test.warn)
			}
			if (certificate.NotAfter != nil) != test.notAfter {
				t.Fatalf("notAfter = %v, want observed=%v", certificate.NotAfter, test.notAfter)
			}
			condition := certificateCondition(*certificate, 1)
			if condition.Type != ConditionCertificateReady {
				t.Fatalf("condition type = %q", condition.Type)
			}
			if certificate.Ready && condition.Status != metav1.ConditionTrue {
				t.Fatalf("a ready certificate reports %s", condition.Status)
			}
			if !certificate.Ready && condition.Status != metav1.ConditionFalse {
				t.Fatalf("an unready certificate reports %s", condition.Status)
			}
		})
	}
}

// KOSD-TC-41 / KOSD-AC-21
// TestCertificateState__EndpointWithoutTLSOrCertificateShapeHasNoCertificate
// states that only the two HTTP shapes with TLS serve a certificate (C-43,
// C-46).
func TestCertificateState__EndpointWithoutTLSOrCertificateShapeHasNoCertificate(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	writer, _ := endpointWriter()
	reconciler := NewReconciler(writer, nil)
	reconciler.Now = func() time.Time { return now }

	for _, spec := range []v1beta1.EndpointSpec{
		{Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test"},
		{Kind: v1beta1.EndpointKindTCP, TargetApp: "web", Port: 8080, TLS: &v1beta1.EndpointTLS{}},
	} {
		certificate, err := reconciler.certificateState(context.Background(), entry("site", spec))
		if err != nil {
			t.Fatalf("certificateState: %v", err)
		}
		if certificate != nil {
			t.Fatalf("%s observed the certificate %+v, want none", spec.Kind, certificate)
		}
	}
}

// TestReconcileEndpoint__UnmanagedEndpointStaysReadOnly states the endpoint half
// of KOSD-AC-8: an endpoint KOS never adopted gets no status, no condition, no
// marker and no downstream object (KOSD-TC-16, C-02, C-45).
func TestReconcileEndpoint__UnmanagedEndpointStaysReadOnly(t *testing.T) {
	unmanaged := endpointFixture("legacy", "uid-legacy", false, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "legacy.test",
	})
	writer, fake := endpointWriter(unmanaged, applicationFixture("web", "uid-web", false))
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "legacy")

	stored := storedEndpoint(t, fake, "legacy")
	before := unmanaged.DeepCopy()
	unstructured.RemoveNestedField(before.Object, "metadata", "resourceVersion")
	after := stored.DeepCopy()
	unstructured.RemoveNestedField(after.Object, "metadata", "resourceVersion")
	if !reflect.DeepEqual(before.Object, after.Object) {
		t.Fatalf("the unmanaged endpoint changed:\nbefore %v\nafter  %v", before.Object, after.Object)
	}
	if writes := writeActions(fake); writes != 0 {
		t.Fatalf("reconciling an unmanaged endpoint made %d writes", writes)
	}
	if ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "legacy"); ingress != nil {
		t.Fatal("the unmanaged endpoint owns a downstream ingress")
	}
	row, ok := reconciler.Ledger().Entry(entry("legacy", v1beta1.EndpointSpec{}).Ref)
	if !ok || row.Attribution != markers.AttributionUnmanaged {
		t.Fatalf("ledger entry = %+v, want the unmanaged attribution", row)
	}
}

// KOSD-TC-16 / KOSD-AC-8
// TestReconcileEndpoint__ManagedEndpointAppliesItsRouteAndStatus states the
// admitted path: the status reports Reconciled=True and the route object
// carries the shape's host and backend (C-43, C-44).
func TestReconcileEndpoint__ManagedEndpointAppliesItsRouteAndStatus(t *testing.T) {
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
	})
	writer, fake := endpointWriter(site, applicationFixture("web", "uid-web", false), serviceFixture("default", "web", "http"))
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")

	stored := storedEndpoint(t, fake, "site")
	requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionTrue)
	health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state")
	if health != string(v1beta1.HealthStateHealthy) {
		t.Fatalf("health = %q, want Healthy", health)
	}

	ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "site")
	if ingress == nil {
		t.Fatal("an admitted endpoint wrote no route")
	}
	rules, _, _ := unstructured.NestedSlice(ingress.Object, "spec", "rules")
	rule, _ := rules[0].(map[string]any)
	if rule["host"] != "site.test" {
		t.Fatalf("route host = %v, want site.test", rule["host"])
	}
	if ingress.GetLabels()[markers.OwnerUID] != "uid-site" {
		t.Fatalf("route owner = %q, want the endpoint UID", ingress.GetLabels()[markers.OwnerUID])
	}
}

// KOSD-TC-16 / KOSD-AC-8
// TestReconcileEndpoint__DuplicateKeyBlocksBothHolders states C-44's uniqueness
// rule: two endpoints on one key are both unadmitted, each names the other and
// neither keeps a route (C-43, C-44).
func TestReconcileEndpoint__DuplicateKeyBlocksBothHolders(t *testing.T) {
	first := endpointFixture("first", "uid-first", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindTCP, TargetApp: "web", Port: 8080,
	})
	second := endpointFixture("second", "uid-second", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindTCP, TargetApp: "web", Port: 8080,
	})
	writer, fake := endpointWriter(first, second, applicationFixture("web", "uid-web", false))
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "first")
	reconcileEndpointObject(t, reconciler, "Endpoint", "second")

	for _, name := range []string{"first", "second"} {
		stored := storedEndpoint(t, fake, name)
		condition := requireEndpointCondition(t, stored, ConditionConflict, metav1.ConditionTrue)
		if condition.Reason != ReasonConflict {
			t.Fatalf("%s conflict reason = %q", name, condition.Reason)
		}
		if service := storedAction(t, fake, schema.GroupVersionResource{Version: "v1", Resource: "services"}, name); service != nil {
			t.Fatalf("%s keeps a route although it is not admitted", name)
		}
	}
	if conflicts := reconciler.Ledger().Conflicts(entry("first", v1beta1.EndpointSpec{}).Ref); len(conflicts) != 1 || conflicts[0].Key != "tcp/8080" {
		t.Fatalf("ledger conflicts = %v, want the duplicate key", conflicts)
	}
}

// TestReconcileApplication__MarksEveryReversedEndpointAndKeepsUnmanagedOnesReadOnly
// states C-45's reverse lookup: an application's disappearance marks every
// managed endpoint that targets it, while an unmanaged endpoint keeps its
// object untouched (KOSD-TC-16, C-45).
func TestReconcileApplication__MarksEveryReversedEndpointAndKeepsUnmanagedOnesReadOnly(t *testing.T) {
	managed := endpointFixture("managed", "uid-managed", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "managed.test",
	})
	legacy := endpointFixture("legacy", "uid-legacy", false, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "legacy.test",
	})
	writer, fake := endpointWriter(managed, legacy)
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Application", "web")

	stored := storedEndpoint(t, fake, "managed")
	condition := requireEndpointCondition(t, stored, ConditionConflict, metav1.ConditionTrue)
	if condition.Message != "target application default/web does not exist" {
		t.Fatalf("conflict message = %q, want the missing target", condition.Message)
	}
	health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state")
	if health != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %q, want Unavailable", health)
	}

	legacyStored := storedEndpoint(t, fake, "legacy")
	if condition := conditionOf(t, legacyStored, ConditionConflict); condition != nil {
		t.Fatalf("the unmanaged endpoint gained a condition: %+v", condition)
	}
	for _, name := range []string{"managed", "legacy"} {
		row, ok := reconciler.Ledger().Entry(entry(name, v1beta1.EndpointSpec{}).Ref)
		if !ok || !row.TargetMissing {
			t.Fatalf("%s ledger entry = %+v, want the missing target", name, row)
		}
	}
}

// TestReconcileEndpoint__PausedTargetKeepsTheRouteAndReportsPaused states the
// stopped-application edge of C-66 on the endpoint: the route stays in place and
// the condition names the pause (KOSD-TC-123, C-66).
func TestReconcileEndpoint__PausedTargetKeepsTheRouteAndReportsPaused(t *testing.T) {
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
	})
	writer, fake := endpointWriter(site, applicationFixture("web", "uid-web", true), serviceFixture("default", "web", "http"))
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")

	stored := storedEndpoint(t, fake, "site")
	requireEndpointCondition(t, stored, ConditionApplicationPaused, metav1.ConditionTrue)
	requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionTrue)
	if ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "site"); ingress == nil {
		t.Fatal("a paused application lost the endpoint's route")
	}
}

// KOSD-TC-16 / KOSD-AC-8
// TestReconcileEndpoint__InvalidShapeReportsInvalidSpec states that an object
// created around the API is marked instead of admitted (C-43).
func TestReconcileEndpoint__InvalidShapeReportsInvalidSpec(t *testing.T) {
	// http.path needs both declaration facts; a nil Facts refuses that shape.
	badPath := endpointFixture("bad", "uid-bad", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPPath, TargetApp: "web", Host: "site.test", Path: "/api",
	})
	writer, fake := endpointWriter(badPath, applicationFixture("web", "uid-web", false))
	reconciler := NewReconciler(writer, nil)

	reconcileEndpointObject(t, reconciler, "Endpoint", "bad")

	stored := storedEndpoint(t, fake, "bad")
	condition := requireEndpointCondition(t, stored, ConditionInvalidSpec, metav1.ConditionTrue)
	if condition.Reason != ReasonInvalidSpec {
		t.Fatalf("reason = %q, want %q", condition.Reason, ReasonInvalidSpec)
	}
	if ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "bad"); ingress != nil {
		t.Fatal("an invalid endpoint was admitted to a route")
	}
}

// KOSD-TC-16 / KOSD-AC-8
// TestReconcileEndpoint__TLSReportsTheServedCertificate states the status field
// C-46 makes first-class: the endpoint's status carries the issuer, the expiry
// and the CertificateReady condition (C-46).
func TestReconcileEndpoint__TLSReportsTheServedCertificate(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
		TLS: &v1beta1.EndpointTLS{},
	})
	secret := certificateSecret("site-tls", certPEM(t, now.Add(-time.Hour), now.Add(7*time.Hour)))
	writer, fake := endpointWriter(site, secret, applicationFixture("web", "uid-web", false), serviceFixture("default", "web", "http"))
	reconciler := NewReconciler(writer, nil)
	reconciler.Now = func() time.Time { return now }

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")

	stored := storedEndpoint(t, fake, "site")
	condition := requireEndpointCondition(t, stored, ConditionCertificateReady, metav1.ConditionTrue)
	if !strings.Contains(condition.Message, DefaultIssuer) {
		t.Fatalf("certificate condition message %q does not name the issuer", condition.Message)
	}
	issuer, _, _ := unstructured.NestedString(stored.Object, "status", "certificate", "issuer")
	if issuer != DefaultIssuer {
		t.Fatalf("status issuer = %q, want %q", issuer, DefaultIssuer)
	}
	ready, _, _ := unstructured.NestedBool(stored.Object, "status", "certificate", "ready")
	if !ready {
		t.Fatal("a served certificate is not Ready in the status")
	}
	expiringSoon, _, _ := unstructured.NestedBool(stored.Object, "status", "certificate", "expiringSoon")
	if !expiringSoon {
		t.Fatal("a certificate inside the warning window does not report expiringSoon")
	}
}

// KOSD-TC-41 / KOSD-AC-21
// TestComponentRefs__BindsIssuerAndAuthProviderEdges states the dependency edges
// of C-46: a named issuer, the issuer the status resolved, and the auth
// provider, each listed once (C-46).
func TestComponentRefs__BindsIssuerAndAuthProviderEdges(t *testing.T) {
	named := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"kind": "http.host", "targetApp": "web", "host": "site.test",
			"tls":  map[string]any{"issuerRef": "issuer"},
			"auth": map[string]any{"providerRef": "sso"},
		},
		"status": map[string]any{"certificate": map[string]any{"issuer": DefaultIssuer}},
	}}
	refs := ComponentRefs(named)
	if len(refs) != 2 || refs[0] != "issuer" || refs[1] != "sso" {
		t.Fatalf("refs = %v, want the spec issuer and the auth provider", refs)
	}

	resolved := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"kind": "http.host", "targetApp": "web", "host": "site.test",
			"tls": map[string]any{},
		},
		"status": map[string]any{"certificate": map[string]any{"issuer": DefaultIssuer}},
	}}
	if refs := ComponentRefs(resolved); len(refs) != 1 || refs[0] != DefaultIssuer {
		t.Fatalf("refs = %v, want the status-resolved issuer", refs)
	}

	// A duplicate edge is listed once.
	bothPaths := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"kind": "http.host", "targetApp": "web", "host": "site.test",
			"tls": map[string]any{"issuerRef": DefaultIssuer},
		},
		"status": map[string]any{"certificate": map[string]any{"issuer": DefaultIssuer}},
	}}
	if refs := ComponentRefs(bothPaths); len(refs) != 1 || refs[0] != DefaultIssuer {
		t.Fatalf("refs = %v, want the issuer once", refs)
	}
}
