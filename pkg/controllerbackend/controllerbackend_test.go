package controllerbackend

import (
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// backendSpec is one approved backend with a cluster-scoped class.
func backendSpec() Spec {
	return Spec{
		Namespace:    "kos-system",
		Install:      "install-1",
		Applications: []string{"team-a"},
		ObservedAt:   time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC),
		Backends: []Backend{{
			Component:  "kos-notification",
			Identifier: "example.notification",
			Controller: "delivery",
			Group:      "notification.kos.tsic.top",
			Manages: []Class{{
				Group: "notification.kos.tsic.top", Kind: "Channel", Resource: "channels",
			}},
			Image:               "registry.example.test/notification@sha256:" + strings.Repeat("a", 64),
			Endpoint:            "https://kos-notification-controller.kos-system.svc:8443",
			ServiceAccount:      "kos-notification-controller",
			Namespace:           "kos-system",
			PermissionsVerified: true,
		}},
	}
}

// documentByName finds one rendered object.
func documentByName(t *testing.T, documents []Document, kind, name string) Document {
	t.Helper()
	for _, document := range documents {
		if document.Object.GetKind() == kind && document.Object.GetName() == name {
			return document
		}
	}
	t.Fatalf("rendered documents carry no %s %s", kind, name)
	return Document{}
}

// TestDocuments__renders_the_backend_registration_and_binding pins the
// installation-owned shape: the workload, its identity, the cluster-wide grant
// and the two registration documents, every object labelled for revocation
// (KOSD-C-106, KOSD-C-111).
func TestDocuments__renders_the_backend_registration_and_binding(t *testing.T) {
	spec := backendSpec()
	documents, err := Documents(spec)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	const account = "kos-notification-controller"
	for _, wanted := range []struct{ kind, name string }{
		{"ServiceAccount", account},
		{"Secret", account + "-client"},
		{"Deployment", account},
		{"Service", account},
		{"ClusterRole", account},
		{"ClusterRoleBinding", account},
		{"Secret", CredentialClientCASecret},
		{"Secret", CredentialServerSecret},
		{"Secret", KernelClientSecret},
		{"ConfigMap", ControllerRuntimeConfigMap},
		{"ConfigMap", CredentialBindingConfigMap},
	} {
		document := documentByName(t, documents, wanted.kind, wanted.name)
		labels := document.Object.GetLabels()
		if labels[ControllerBackendLabel] != "true" {
			t.Fatalf("%s %s labels = %v, want the revocation label", wanted.kind, wanted.name, labels)
		}
		if labels[InstallLabel] != "install-1" {
			t.Fatalf("%s %s install label = %q", wanted.kind, wanted.name, labels[InstallLabel])
		}
		if labels[markers.ManagedBy] != write.ManagedByValue {
			t.Fatalf("%s %s managed-by = %q", wanted.kind, wanted.name, labels[markers.ManagedBy])
		}
	}
	clientSecret := documentByName(t, documents, "Secret", account+"-client")
	data, _, err := unstructured.NestedStringMap(clientSecret.Object.Object, "data")
	if err != nil {
		t.Fatalf("read the client certificate Secret: %v", err)
	}
	for _, key := range []string{CredentialClientCertKey, CredentialClientKeyKey, CredentialClientCAKey} {
		if data[key] == "" {
			t.Fatalf("client certificate Secret misses %s", key)
		}
	}
	deployment := documentByName(t, documents, "Deployment", account)
	containers, _, err := unstructured.NestedSlice(deployment.Object.Object, "spec", "template", "spec", "containers")
	if err != nil || len(containers) != 1 {
		t.Fatalf("deployment containers = %v (%v)", containers, err)
	}
	command := containers[0].(map[string]any)["args"].([]any)
	if command[0] != "--address" {
		t.Fatalf("deployment args = %v", command)
	}

	registrations := documentByName(t, documents, "ConfigMap", ControllerRuntimeConfigMap)
	encoded, _, _ := unstructured.NestedString(registrations.Object.Object, "data", ControllerRuntimeConfigKey)
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registrations: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("registrations = %v, want one entry", entries)
	}
	entry := entries[0]
	if entry["install"] != "install-1" || entry["controller"] != "delivery" || entry["permissionsVerified"] != true {
		t.Fatalf("registration = %v", entry)
	}
	if entry["observedAt"] != "2026-12-08T12:00:00Z" {
		t.Fatalf("observedAt = %v, want the round's instant", entry["observedAt"])
	}
	bindings := documentByName(t, documents, "ConfigMap", CredentialBindingConfigMap)
	encoded, _, _ = unstructured.NestedString(bindings.Object.Object, "data", CredentialBindingConfigKey)
	var bound []map[string]any
	if err := json.Unmarshal([]byte(encoded), &bound); err != nil {
		t.Fatalf("decode the bindings: %v", err)
	}
	if len(bound) != 1 || bound[0]["serviceAccount"] != account || bound[0]["enabled"] != true {
		t.Fatalf("bindings = %v", bound)
	}
	if fingerprint, _ := bound[0]["certificateSHA256"].(string); len(fingerprint) != 64 {
		t.Fatalf("certificateSHA256 = %q, want a hex digest", fingerprint)
	}
}

// TestDocuments__renders_entry_material_without_backends pins KOSD-C-116's
// pre-created entry material: a round that approves nothing still renders the
// three credential Secrets and both registration documents, with empty arrays,
// so the control plane never mounts material that does not exist.
func TestDocuments__renders_entry_material_without_backends(t *testing.T) {
	documents, err := Documents(Spec{Namespace: "kos-system"})
	if err != nil {
		t.Fatalf("render the entry material: %v", err)
	}
	if len(documents) != 5 {
		t.Fatalf("documents = %d, want the three entry Secrets and both registrations", len(documents))
	}
	for _, name := range []string{CredentialServerSecret, KernelClientSecret, CredentialClientCASecret} {
		documentByName(t, documents, "Secret", name)
	}
	for _, registration := range []struct{ name, key string }{
		{ControllerRuntimeConfigMap, ControllerRuntimeConfigKey},
		{CredentialBindingConfigMap, CredentialBindingConfigKey},
	} {
		document := documentByName(t, documents, "ConfigMap", registration.name)
		encoded, _, err := unstructured.NestedString(document.Object.Object, "data", registration.key)
		if err != nil || encoded != "[]" {
			t.Fatalf("%s[%s] = %q (%v), want an empty array", registration.name, registration.key, encoded, err)
		}
	}
}

// TestDocuments__reuses_issued_identity pins the resident-round input: material
// the installation already holds is rendered unchanged, so an update does not
// rotate the certificate or the binding fingerprint of a running backend.
func TestDocuments__reuses_issued_identity(t *testing.T) {
	spec := backendSpec()
	first, err := Documents(spec)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	clientSecret := documentByName(t, first, "Secret", spec.Backends[0].ServiceAccount+"-client")
	client, err := certificateFromDocument(clientSecret.Object)
	if err != nil {
		t.Fatalf("read the issued client identity: %v", err)
	}
	serving, err := certificateFromDocument(documentByName(t, first, "Secret", CredentialServerSecret).Object)
	if err != nil {
		t.Fatalf("read the issued serving identity: %v", err)
	}
	kernel, err := certificateFromDocument(documentByName(t, first, "Secret", KernelClientSecret).Object)
	if err != nil {
		t.Fatalf("read the issued kernel identity: %v", err)
	}
	authority, err := certificateFromKeys(documentByName(t, first, "Secret", CredentialClientCASecret).Object, CredentialClientCAKey, CredentialClientCAKeyKey)
	if err != nil {
		t.Fatalf("read the issued authority: %v", err)
	}
	spec.Backends[0].ClientCertificate = client
	spec.ServingCertificate = serving
	spec.KernelCertificate = kernel
	spec.CertificateAuthority = authority
	second, err := Documents(spec)
	if err != nil {
		t.Fatalf("render with stored identities: %v", err)
	}
	for _, secret := range []string{
		spec.Backends[0].ServiceAccount + "-client", CredentialServerSecret, KernelClientSecret,
	} {
		before, _, _ := unstructured.NestedStringMap(documentByName(t, first, "Secret", secret).Object.Object, "data")
		after, _, _ := unstructured.NestedStringMap(documentByName(t, second, "Secret", secret).Object.Object, "data")
		if before[CredentialClientCertKey] != after[CredentialClientCertKey] ||
			before[CredentialClientKeyKey] != after[CredentialClientKeyKey] {
			t.Fatalf("%s was reissued although the material was already held", secret)
		}
	}
	// The authority itself is part of the held material: a resident round must
	// not rotate it, or every backend would need a new certificate.
	before, _, _ := unstructured.NestedStringMap(documentByName(t, first, "Secret", CredentialClientCASecret).Object.Object, "data")
	after, _, _ := unstructured.NestedStringMap(documentByName(t, second, "Secret", CredentialClientCASecret).Object.Object, "data")
	if before[CredentialClientCAKey] != after[CredentialClientCAKey] || before[CredentialClientCAKeyKey] != after[CredentialClientCAKeyKey] {
		t.Fatal("the certificate authority was reissued although the material was already held")
	}
}

// TestDocuments__signs_backends_with_the_authority pins KOSD-C-113's trust
// chain: the entry material carries a client-verifiable authority even before
// the first backend, and each backend certificate verifies against it.
func TestDocuments__signs_backends_with_the_authority(t *testing.T) {
	entry, err := Documents(Spec{Namespace: "kos-system", Install: "install-1"})
	if err != nil {
		t.Fatalf("render the entry material: %v", err)
	}
	authoritySecret := documentByName(t, entry, "Secret", CredentialClientCASecret)
	data, _, err := unstructured.NestedStringMap(authoritySecret.Object.Object, "data")
	if err != nil {
		t.Fatalf("read the authority Secret: %v", err)
	}
	caPEM, err := base64.StdEncoding.DecodeString(data[CredentialClientCAKey])
	if err != nil {
		t.Fatalf("decode the authority certificate: %v", err)
	}
	if data[CredentialClientCAKeyKey] == "" {
		t.Fatal("the authority Secret carries no private key")
	}
	caBlock, _ := pem.Decode(caPEM)
	if caBlock == nil {
		t.Fatal("the authority certificate is not PEM")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("parse the authority certificate: %v", err)
	}
	if !caCert.IsCA || caCert.KeyUsage&x509.KeyUsageCertSign == 0 {
		t.Fatalf("authority basic constraints = CA %v, key usage %v, want a signing CA", caCert.IsCA, caCert.KeyUsage)
	}

	authority, err := certificateFromKeys(authoritySecret.Object, CredentialClientCAKey, CredentialClientCAKeyKey)
	if err != nil {
		t.Fatalf("read the authority: %v", err)
	}
	spec := backendSpec()
	spec.CertificateAuthority = authority
	documents, err := Documents(spec)
	if err != nil {
		t.Fatalf("render the backend: %v", err)
	}
	clientSecret := documentByName(t, documents, "Secret", spec.Backends[0].ServiceAccount+"-client")
	clientData, _, err := unstructured.NestedStringMap(clientSecret.Object.Object, "data")
	if err != nil {
		t.Fatalf("read the client Secret: %v", err)
	}
	leafPEM, err := base64.StdEncoding.DecodeString(clientData[CredentialClientCertKey])
	if err != nil {
		t.Fatalf("decode the client certificate: %v", err)
	}
	leafBlock, _ := pem.Decode(leafPEM)
	if leafBlock == nil {
		t.Fatal("the client certificate is not PEM")
	}
	leaf, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("parse the client certificate: %v", err)
	}
	if err := leaf.CheckSignatureFrom(caCert); err != nil {
		t.Fatalf("the backend certificate does not verify against the authority: %v", err)
	}
	if !hasClientUsage(leaf.ExtKeyUsage) {
		t.Fatalf("the backend certificate usages = %v, want client authentication", leaf.ExtKeyUsage)
	}
	registrations := documentByName(t, documents, "ConfigMap", ControllerRuntimeConfigMap)
	encoded, _, _ := unstructured.NestedString(registrations.Object.Object, "data", ControllerRuntimeConfigKey)
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registration: %v", err)
	}
	if len(entries) != 1 || entries[0]["caBundle"] != base64.StdEncoding.EncodeToString(caPEM) {
		t.Fatalf("registration = %v, want the authority as its trust anchor", entries)
	}
}

// hasClientUsage reports whether a certificate grants client authentication.
func hasClientUsage(usages []x509.ExtKeyUsage) bool {
	for _, usage := range usages {
		if usage == x509.ExtKeyUsageClientAuth {
			return true
		}
	}
	return false
}

// certificateFromDocument decodes one rendered tls Secret.
func certificateFromDocument(object *unstructured.Unstructured) (*Certificate, error) {
	return certificateFromKeys(object, CredentialClientCertKey, CredentialClientKeyKey)
}

// certificateFromKeys decodes one rendered Secret under its own key names.
func certificateFromKeys(object *unstructured.Unstructured, certKey, keyKey string) (*Certificate, error) {
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		return nil, err
	}
	certPEM, err := base64.StdEncoding.DecodeString(data[certKey])
	if err != nil {
		return nil, err
	}
	keyPEM, err := base64.StdEncoding.DecodeString(data[keyKey])
	if err != nil {
		return nil, err
	}
	certificate, err := CertificateFromPEM(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	return &certificate, nil
}

// documentInNamespace finds one rendered object by kind, namespace and name.
func documentInNamespace(t *testing.T, documents []Document, kind, namespace, name string) Document {
	t.Helper()
	for _, document := range documents {
		if document.Object.GetKind() == kind && document.Object.GetNamespace() == namespace && document.Object.GetName() == name {
			return document
		}
	}
	t.Fatalf("rendered documents carry no %s %s/%s", kind, namespace, name)
	return Document{}
}

// ruleStrings reads one string list out of a rendered RBAC rule.
func ruleStrings(t *testing.T, rule map[string]any, key string) []string {
	t.Helper()
	raw, ok := rule[key].([]any)
	if !ok {
		t.Fatalf("rule %v carries no %s list", rule, key)
	}
	values := make([]string, 0, len(raw))
	for _, item := range raw {
		value, ok := item.(string)
		if !ok {
			t.Fatalf("rule %v carries a non-string %s entry", rule, key)
		}
		values = append(values, value)
	}
	return values
}

// rulesOf reads the rendered rules of a Role or ClusterRole.
func rulesOf(t *testing.T, document Document) []map[string]any {
	t.Helper()
	raw, _, err := unstructured.NestedSlice(document.Object.Object, "rules")
	if err != nil {
		t.Fatalf("read the rules of %s %s: %v", document.Object.GetKind(), document.Object.GetName(), err)
	}
	rules := make([]map[string]any, 0, len(raw))
	for _, item := range raw {
		rule, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("rule %v is not an object", item)
		}
		rules = append(rules, rule)
	}
	return rules
}

// TestDocuments__grants_reads_from_the_declared_scope pins KOSD-C-118 in the
// rendered RBAC: a namespaced read class is granted in every approved
// namespace with get/list/watch only, a cluster-scoped one in the ClusterRole,
// and neither grant reaches beyond the declared classes.
func TestDocuments__grants_reads_from_the_declared_scope(t *testing.T) {
	spec := backendSpec()
	spec.Backends[0].Reads = []Class{
		{Kind: "Event", Resource: "events", Namespaced: true},
		{Group: "widgets.example.test", Kind: "ClusterWidget", Resource: "clusterwidgets"},
	}
	documents, err := Documents(spec)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	const account = "kos-notification-controller"
	for _, namespace := range []string{"kos-system", "team-a"} {
		role := documentInNamespace(t, documents, "Role", namespace, account)
		found := false
		for _, rule := range rulesOf(t, role) {
			if resources := ruleStrings(t, rule, "resources"); len(resources) == 1 && resources[0] == "events" {
				found = true
				if got := ruleStrings(t, rule, "verbs"); strings.Join(got, ",") != "get,list,watch" {
					t.Fatalf("events verbs in %s = %v, want get/list/watch only", namespace, got)
				}
				if got := ruleStrings(t, rule, "apiGroups"); strings.Join(got, ",") != "" {
					t.Fatalf("events apiGroups in %s = %v, want the core group", namespace, got)
				}
			}
		}
		if !found {
			t.Fatalf("Role %s/%s grants no events read", namespace, account)
		}
	}
	clusterRole := documentByName(t, documents, "ClusterRole", account)
	clusterResources := map[string][]string{}
	for _, rule := range rulesOf(t, clusterRole) {
		for _, resource := range ruleStrings(t, rule, "resources") {
			clusterResources[resource] = ruleStrings(t, rule, "verbs")
		}
	}
	if _, granted := clusterResources["events"]; granted {
		t.Fatalf("ClusterRole %s grants a cluster-wide events read: %v", account, clusterResources)
	}
	if verbs := clusterResources["clusterwidgets"]; strings.Join(verbs, ",") != "get,list,watch" {
		t.Fatalf("cluster-scoped read verbs = %v, want get/list/watch only", verbs)
	}
}

// TestDocuments__does_not_read_what_it_only_observes pins KOSD-C-078 and
// KOSD-C-118 together: an observed class triggers rounds but carries no read
// grant, so observing alone renders no authorization at all.
func TestDocuments__does_not_read_what_it_only_observes(t *testing.T) {
	spec := backendSpec()
	spec.Backends[0].Manages = nil
	spec.Backends[0].Observes = []Class{{
		Group: "widgets.example.test", Kind: "Widget", Resource: "widgets", Namespaced: true,
	}}
	documents, err := Documents(spec)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	for _, document := range documents {
		switch document.Object.GetKind() {
		case "Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding":
			t.Fatalf("an observed class rendered %s %s, want no authorization", document.Object.GetKind(), document.Object.GetName())
		}
	}
}

// TestDocuments__registers_the_read_range pins KOSD-C-118's registration
// entry: the resolved read classes are named with their exact resource and the
// scope the grant lives in, so the handoff shape shows what the declaration
// produced instead of leaving it implicit in the RBAC.
func TestDocuments__registers_the_read_range(t *testing.T) {
	spec := backendSpec()
	spec.Backends[0].Reads = []Class{
		{Kind: "Event", Resource: "events", Namespaced: true},
		{Group: "widgets.example.test", Kind: "ClusterWidget", Resource: "clusterwidgets"},
	}
	documents, err := Documents(spec)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	registration := documentByName(t, documents, "ConfigMap", ControllerRuntimeConfigMap)
	encoded, _, err := unstructured.NestedString(registration.Object.Object, "data", ControllerRuntimeConfigKey)
	if err != nil {
		t.Fatalf("read the registration entries: %v", err)
	}
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registration entries: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("registrations = %v, want one entry", entries)
	}
	raw, ok := entries[0]["reads"].([]any)
	if !ok {
		t.Fatalf("registration entry carries no read range: %v", entries[0])
	}
	grants := map[string]string{}
	for _, item := range raw {
		grant, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("read grant %v is not an object", item)
		}
		grants[grant["resource"].(string)] = grant["group"].(string) + "/" + grant["scope"].(string)
	}
	for resource, want := range map[string]string{
		"events":         "/Namespaced",
		"clusterwidgets": "widgets.example.test/Cluster",
	} {
		if got, ok := grants[resource]; !ok || got != want {
			t.Fatalf("registration read grant %s = %q, want %q (all: %v)", resource, got, want, grants)
		}
	}
	if len(grants) != 2 {
		t.Fatalf("registration read grants = %v, want exactly the resolved classes", grants)
	}
}
