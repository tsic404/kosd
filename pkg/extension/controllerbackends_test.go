package extension

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// controllerBackendListKinds lets the fake cluster list every resource the
// resident producer reads.
var controllerBackendListKinds = map[schema.GroupVersionResource]string{
	{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}: "SystemComponentList",
	{Group: "apps", Version: "v1", Resource: "deployments"}:                                 "DeploymentList",
	{Version: "v1", Resource: "services"}:                                                   "ServiceList",
	{Version: "v1", Resource: "serviceaccounts"}:                                            "ServiceAccountList",
	{Version: "v1", Resource: "secrets"}:                                                    "SecretList",
	{Version: "v1", Resource: "configmaps"}:                                                 "ConfigMapList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:                  "RoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:           "RoleBindingList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:           "ClusterRoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}:    "ClusterRoleBindingList",
}

// registrationConfigMaps are the two documents the install command
// pre-creates. The installation identity updates them by name and has no
// ConfigMap create (ADR-051, KOSD-C-116), so a cluster the loop works in
// already carries them.
func registrationConfigMaps() []runtime.Object {
	backendLabels := map[string]any{
		markers.ManagedBy:                        write.ManagedByValue,
		controllerbackend.ControllerBackendLabel: "true",
	}
	return []runtime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": controllerbackend.ControllerRuntimeConfigMap, "namespace": "kos-system", "labels": backendLabels},
			"data":     map[string]any{controllerbackend.ControllerRuntimeConfigKey: "[]"},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": controllerbackend.CredentialBindingConfigMap, "namespace": "kos-system", "labels": backendLabels},
			"data":     map[string]any{controllerbackend.CredentialBindingConfigKey: "[]"},
		}},
	}
}

// controllerBackendClient builds the fake cluster a backend round reads and
// writes, with the registration documents the installation pre-created.
func controllerBackendClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	seeded := append(registrationConfigMaps(), objects...)
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), controllerBackendListKinds, seeded...)
}

// controllerDeclaration is one extension declaring a namespaced class and a
// digest-pinned controller runtime.
func controllerDeclaration(identifier string) Declaration {
	return Declaration{
		Identifier: identifier,
		Version:    "1.0.0",
		APIGroup:   "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: "widgets.example.test", Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []Controller{{
				ID:      "widget",
				Manages: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
				Runtime: &ControllerRuntime{Image: "registry.example.test/widgets@sha256:" + strings.Repeat("a", 64)},
			}},
		},
	}
}

// controllerBackendComponent stores one verified package and returns the
// SystemComponent that names it.
func controllerBackendComponent(t *testing.T, name string, artifacts MemoryArtifacts) *unstructured.Unstructured {
	t.Helper()
	return controllerBackendComponentOf(t, name, controllerDeclaration("example."+name), artifacts)
}

// controllerBackendComponentOf stores one verified package with the supplied
// declaration and returns the SystemComponent that names it.
func controllerBackendComponentOf(t *testing.T, name string, declaration Declaration, artifacts MemoryArtifacts) *unstructured.Unstructured {
	t.Helper()
	reference := "test://" + name
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack %s: %v", name, err)
	}
	artifacts[reference] = content
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":   name,
			"uid":    "uid-" + name,
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec":   map[string]any{"package": map[string]any{"reference": reference, "digest": digest}},
		"status": map[string]any{"phase": PhaseReady},
	}}
}

// controllerReadDeclaration is one extension whose contribution declares the
// kernel's event class as a read, the way the delivery controller declares the
// event window it matches (KOSD-C-118).
func controllerReadDeclaration(identifier string) Declaration {
	declaration := controllerDeclaration(identifier)
	declaration.Permissions = []Permission{{
		Contribution: "widget",
		ReadScope:    ReadScope{Groups: []string{""}, Kinds: []GroupKind{{Kind: "Event"}}},
	}}
	return declaration
}

// controllerBackendOptions is one round's installation identity.
func controllerBackendOptions(artifacts ArtifactSource) ControllerBackendOptions {
	return ControllerBackendOptions{
		Namespace:    "kos-system",
		Install:      "install-1",
		Applications: []string{"team-a"},
		Artifacts:    artifacts,
	}
}

// systemComponentResource is where installed components are listed.
var systemComponentResource = schema.GroupVersionResource{
	Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents",
}

// storedObject reads one object back.
func storedObject(t *testing.T, client *dynamicfake.FakeDynamicClient, gvr schema.GroupVersionResource, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	var resource dynamic.ResourceInterface = client.Resource(gvr)
	if namespace != "" {
		resource = client.Resource(gvr).Namespace(namespace)
	}
	object, err := resource.Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read %s %s/%s: %v", gvr.Resource, namespace, name, err)
	}
	return object
}

// missingObject reports whether an object is absent.
func missingObject(t *testing.T, client *dynamicfake.FakeDynamicClient, gvr schema.GroupVersionResource, namespace, name string) bool {
	t.Helper()
	var resource dynamic.ResourceInterface = client.Resource(gvr)
	if namespace != "" {
		resource = client.Resource(gvr).Namespace(namespace)
	}
	_, err := resource.Get(context.Background(), name, metav1.GetOptions{})
	return apierrors.IsNotFound(err)
}

// registrations decodes the run-registration document.
func registrations(t *testing.T, client *dynamicfake.FakeDynamicClient, namespace string) []map[string]any {
	t.Helper()
	object := storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, namespace, controllerbackend.ControllerRuntimeConfigMap)
	encoded, _, err := unstructured.NestedString(object.Object, "data", controllerbackend.ControllerRuntimeConfigKey)
	if err != nil {
		t.Fatalf("read the registration entries: %v", err)
	}
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registration entries: %v", err)
	}
	return entries
}

// bindings decodes the credential-binding document.
func bindings(t *testing.T, client *dynamicfake.FakeDynamicClient, namespace string) []map[string]any {
	t.Helper()
	object := storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, namespace, controllerbackend.CredentialBindingConfigMap)
	encoded, _, err := unstructured.NestedString(object.Object, "data", controllerbackend.CredentialBindingConfigKey)
	if err != nil {
		t.Fatalf("read the credential bindings: %v", err)
	}
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the credential bindings: %v", err)
	}
	return entries
}

// TestReconcileControllerBackends__produces_a_late_component pins ADR-051's
// resident producer: a component installed after an empty round gets its
// workload, identity, certificate, grants and registration entries on the next
// round, without another installer run (KOSD-C-106).
func TestReconcileControllerBackends__produces_a_late_component(t *testing.T) {
	artifacts := MemoryArtifacts{}
	client := controllerBackendClient()
	options := controllerBackendOptions(artifacts)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("empty round: %v", err)
	}
	component := controllerBackendComponent(t, "kos-notification", artifacts)
	if _, err := client.Resource(systemComponentResource).Create(context.Background(), component, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install the component: %v", err)
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("late round: %v", err)
	}
	const account = "kos-notification-controller"
	wanted := map[string]schema.GroupVersionResource{
		"deployment":     {Group: "apps", Version: "v1", Resource: "deployments"},
		"service":        {Version: "v1", Resource: "services"},
		"serviceaccount": {Version: "v1", Resource: "serviceaccounts"},
		"client secret":  {Version: "v1", Resource: "secrets"},
	}
	for label, gvr := range wanted {
		name := account
		if gvr.Resource == "secrets" {
			name = account + "-client"
		}
		object := storedObject(t, client, gvr, "kos-system", name)
		labels := object.GetLabels()
		if labels[controllerbackend.ControllerBackendLabel] != "true" {
			t.Fatalf("%s labels = %v, want the revocation label", label, labels)
		}
		if labels[controllerbackend.InstallLabel] != "install-1" {
			t.Fatalf("%s install label = %q, want the install instance", label, labels[controllerbackend.InstallLabel])
		}
		if labels[markers.ManagedBy] != write.ManagedByValue {
			t.Fatalf("%s managed-by = %q", label, labels[markers.ManagedBy])
		}
	}
	// A namespaced class is granted in the installation namespace and in every
	// approved application namespace (KOSD-C-107).
	for _, namespace := range []string{"kos-system", "team-a"} {
		storedObject(t, client, schema.GroupVersionResource{
			Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles",
		}, namespace, account)
		storedObject(t, client, schema.GroupVersionResource{
			Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings",
		}, namespace, account)
	}
	entries := registrations(t, client, "kos-system")
	if len(entries) != 1 {
		t.Fatalf("registrations = %v, want one backend", entries)
	}
	entry := entries[0]
	if entry["identifier"] != "example.kos-notification" || entry["controller"] != "widget" {
		t.Fatalf("registration = %v, want the declared extension and controller", entry)
	}
	if entry["install"] != "install-1" {
		t.Fatalf("registration install = %v, want the install instance", entry["install"])
	}
	if observedAt, _ := entry["observedAt"].(string); observedAt == "" {
		t.Fatal("the registration entry carries no observation time")
	} else if _, err := time.Parse(time.RFC3339, observedAt); err != nil {
		t.Fatalf("observedAt = %q, want an RFC3339 instant", observedAt)
	}
	bound := bindings(t, client, "kos-system")
	if len(bound) != 1 || bound[0]["serviceAccount"] != account || bound[0]["enabled"] != true {
		t.Fatalf("bindings = %v, want the backend account enabled", bound)
	}
}

// TestReconcileControllerBackends__keeps_a_reconciled_backend_stable pins the
// resident-round bound: the next round reuses the issued certificates and does
// not rewrite the workload or its identity, so a running backend keeps the
// material its binding names (KOSD-C-113).
func TestReconcileControllerBackends__keeps_a_reconciled_backend_stable(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponent(t, "kos-notification", artifacts)
	client := controllerBackendClient(component)
	options := controllerBackendOptions(artifacts)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("first round: %v", err)
	}
	authorityBefore, _, _ := unstructured.NestedStringMap(storedObject(t, client,
		schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, "kos-system",
		controllerbackend.CredentialClientCASecret).Object, "data")
	client.ClearActions()
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("second round: %v", err)
	}
	authorityAfter, _, _ := unstructured.NestedStringMap(storedObject(t, client,
		schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, "kos-system",
		controllerbackend.CredentialClientCASecret).Object, "data")
	if authorityBefore[controllerbackend.CredentialClientCAKey] != authorityAfter[controllerbackend.CredentialClientCAKey] ||
		authorityBefore[controllerbackend.CredentialClientCAKeyKey] != authorityAfter[controllerbackend.CredentialClientCAKeyKey] {
		t.Fatal("the second round reissued the certificate authority")
	}
	for _, action := range client.Actions() {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete":
		default:
			continue
		}
		resource := action.GetResource().Resource
		if resource == "deployments" || resource == "secrets" || resource == "services" || resource == "serviceaccounts" {
			t.Fatalf("an unchanged round wrote %s %s", action.GetVerb(), resource)
		}
	}
}

// subjectAccessReviewReactor answers every permission question one way.
func subjectAccessReviewReactor(allowed bool) clienttesting.ReactionFunc {
	return func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		review, ok := create.GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		answered := review.DeepCopy()
		answered.Object["status"] = map[string]any{"allowed": allowed}
		return true, answered, nil
	}
}

// subjectAccessReviewNamespaces lists the namespaces the round asked about.
func subjectAccessReviewNamespaces(t *testing.T, client *dynamicfake.FakeDynamicClient) map[string]bool {
	t.Helper()
	namespaces := map[string]bool{}
	for _, action := range client.Actions() {
		if action.GetVerb() != "create" || action.GetResource().Resource != "subjectaccessreviews" {
			continue
		}
		create, ok := action.(clienttesting.CreateAction)
		if !ok {
			continue
		}
		review, _ := create.GetObject().(*unstructured.Unstructured)
		namespace, _, _ := unstructured.NestedString(review.Object, "spec", "resourceAttributes", "namespace")
		namespaces[namespace] = true
	}
	return namespaces
}

// TestReconcileControllerBackends__registers_a_verified_account pins
// KOSD-C-107 and KOSD-C-110: once the round's grants are written, the
// installation asks the API server whether the backend account's effective
// permissions cover the declaration in every approved namespace, and only an
// allowed answer registers the backend as verified.
func TestReconcileControllerBackends__registers_a_verified_account(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponent(t, "kos-notification", artifacts)
	client := controllerBackendClient(component)
	client.PrependReactor("create", "subjectaccessreviews", subjectAccessReviewReactor(true))
	if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err != nil {
		t.Fatalf("round: %v", err)
	}
	entries := registrations(t, client, "kos-system")
	if len(entries) != 1 || entries[0]["permissionsVerified"] != true {
		t.Fatalf("registrations = %v, want the backend verified", entries)
	}
	asked := subjectAccessReviewNamespaces(t, client)
	if !asked["kos-system"] || !asked["team-a"] {
		t.Fatalf("permission questions covered %v, want the installation and approved application namespaces", asked)
	}
}

// TestReconcileControllerBackends__registers_a_denied_account_unverified pins
// the refusing half: a denied check does not abort the round, but the backend
// is registered unverified so the kernel reports it unavailable (KOSD-C-110).
func TestReconcileControllerBackends__registers_a_denied_account_unverified(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponent(t, "kos-notification", artifacts)
	client := controllerBackendClient(component)
	client.PrependReactor("create", "subjectaccessreviews", subjectAccessReviewReactor(false))
	if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err != nil {
		t.Fatalf("round: %v", err)
	}
	entries := registrations(t, client, "kos-system")
	if len(entries) != 1 || entries[0]["permissionsVerified"] != false {
		t.Fatalf("registrations = %v, want the backend registered unverified", entries)
	}
}

// eventReadReactor answers the permission questions of one round: it denies
// only events/list in the approved application namespace when denyList is set,
// allows every other question, and records what was asked.
func eventReadReactor(denyList bool, questions *[]map[string]string) clienttesting.ReactionFunc {
	return func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		review, ok := create.GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		resource, _, _ := unstructured.NestedString(review.Object, "spec", "resourceAttributes", "resource")
		verb, _, _ := unstructured.NestedString(review.Object, "spec", "resourceAttributes", "verb")
		namespace, _, _ := unstructured.NestedString(review.Object, "spec", "resourceAttributes", "namespace")
		user, _, _ := unstructured.NestedString(review.Object, "spec", "user")
		*questions = append(*questions, map[string]string{
			"resource": resource, "verb": verb, "namespace": namespace, "user": user,
		})
		answered := review.DeepCopy()
		allowed := !(denyList && resource == "events" && verb == "list" && namespace == "team-a")
		answered.Object["status"] = map[string]any{"allowed": allowed}
		return true, answered, nil
	}
}

// askedEventList asserts the round asked the backend's own account about
// listing events in the approved application namespace, so a pass cannot come
// from asking a different identity or scope (KOSD-C-118).
func askedEventList(t *testing.T, questions []map[string]string) {
	t.Helper()
	for _, question := range questions {
		if question["resource"] != "events" || question["verb"] != "list" || question["namespace"] != "team-a" {
			continue
		}
		if question["user"] != "system:serviceaccount:kos-system:kos-notification-controller" {
			t.Fatalf("the read question asked as %q, want the backend's own account", question["user"])
		}
		return
	}
	t.Fatalf("the round never asked about events/list in the approved namespace: %v", questions)
}

// TestReconcileControllerBackends__registers_a_denied_event_list_read_unverified
// pins KOSD-C-118 in the production round: a package declaring the kernel's
// event class reads it through the installation's grants, and when the backend
// account may not list those events in an approved namespace the registration
// records the backend unverified instead of claiming coverage (KOSD-C-107,
// KOSD-C-108).
func TestReconcileControllerBackends__registers_a_denied_event_list_read_unverified(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponentOf(t, "kos-notification",
		controllerReadDeclaration("example.kos-notification"), artifacts)
	client := controllerBackendClient(component)
	var questions []map[string]string
	client.PrependReactor("create", "subjectaccessreviews", eventReadReactor(true, &questions))
	if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err != nil {
		t.Fatalf("round: %v", err)
	}
	entries := registrations(t, client, "kos-system")
	if len(entries) != 1 || entries[0]["permissionsVerified"] != false {
		t.Fatalf("registrations = %v, want the backend unverified when its declared events/list is denied", entries)
	}
	askedEventList(t, questions)
}

// TestReconcileControllerBackends__registers_a_granted_event_list_read_verified
// pins the passing half of the same round: with every permission answered the
// same declaration reads back verified, so the unverified result above comes
// from the denial of events/list and not from reading the class at all
// (KOSD-C-107, KOSD-C-118).
func TestReconcileControllerBackends__registers_a_granted_event_list_read_verified(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponentOf(t, "kos-notification",
		controllerReadDeclaration("example.kos-notification"), artifacts)
	client := controllerBackendClient(component)
	var questions []map[string]string
	client.PrependReactor("create", "subjectaccessreviews", eventReadReactor(false, &questions))
	if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err != nil {
		t.Fatalf("round: %v", err)
	}
	entries := registrations(t, client, "kos-system")
	if len(entries) != 1 || entries[0]["permissionsVerified"] != true {
		t.Fatalf("registrations = %v, want the backend verified when every declared read is granted", entries)
	}
	askedEventList(t, questions)
}

// TestReconcileControllerBackends__revokes_this_instances_backends pins
// KOSD-C-111 and KOSD-C-115: withdrawal removes the same installation's
// backends, including objects the install command created before the loop
// started, while another install instance keeps its own.
func TestReconcileControllerBackends__revokes_this_instances_backends(t *testing.T) {
	artifacts := MemoryArtifacts{}
	preInstalled := []*unstructured.Unstructured{
		backendObject("apps/v1", "Deployment", "pre-installed-controller", "kos-system", "install-1"),
		backendObject("v1", "Service", "pre-installed-controller", "kos-system", "install-1"),
		backendObject("v1", "ServiceAccount", "pre-installed-controller", "kos-system", "install-1"),
		backendObject("v1", "Secret", "pre-installed-controller-client", "kos-system", "install-1"),
	}
	foreign := []*unstructured.Unstructured{
		backendObject("apps/v1", "Deployment", "foreign-controller", "other-system", "install-2"),
		backendObject("rbac.authorization.k8s.io/v1", "ClusterRole", "foreign-controller", "", "install-2"),
	}
	objects := make([]runtime.Object, 0, len(preInstalled)+len(foreign))
	for _, object := range append(preInstalled, foreign...) {
		objects = append(objects, object)
	}
	client := controllerBackendClient(objects...)
	options := controllerBackendOptions(artifacts)

	// The first round does not know the pre-installed backend: the component
	// that declared it is gone, so its objects are revoked (KOSD-C-111).
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("revoking round: %v", err)
	}
	if !missingObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", "pre-installed-controller") {
		t.Fatal("a backend object of this install instance survived revocation")
	}
	if !missingObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, "kos-system", "pre-installed-controller-client") {
		t.Fatal("a pre-installed certificate survived revocation")
	}
	for _, object := range foreign {
		if missingObject(t, client, schema.GroupVersionResource{
			Group: object.GroupVersionKind().Group, Version: object.GroupVersionKind().Version,
			Resource: map[string]string{"Deployment": "deployments", "ClusterRole": "clusterroles"}[object.GetKind()],
		}, object.GetNamespace(), object.GetName()) {
			t.Fatalf("%s %s of another install instance was revoked", object.GetKind(), object.GetName())
		}
	}

	// A late component gets a backend, and removing it revokes that backend
	// again without touching the other instance.
	component := controllerBackendComponent(t, "kos-notification", artifacts)
	if _, err := client.Resource(systemComponentResource).Create(context.Background(), component, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install the component: %v", err)
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("producing round: %v", err)
	}
	if len(registrations(t, client, "kos-system")) != 1 {
		t.Fatal("the late component's backend was not registered")
	}
	if err := client.Resource(systemComponentResource).Delete(context.Background(), "kos-notification", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove the component: %v", err)
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("withdrawing round: %v", err)
	}
	const account = "kos-notification-controller"
	for _, gvr := range []schema.GroupVersionResource{
		{Group: "apps", Version: "v1", Resource: "deployments"},
		{Version: "v1", Resource: "services"},
		{Version: "v1", Resource: "serviceaccounts"},
		{Version: "v1", Resource: "secrets"},
	} {
		name := account
		if gvr.Resource == "secrets" {
			name = account + "-client"
		}
		if !missingObject(t, client, gvr, "kos-system", name) {
			t.Fatalf("the late backend's %s survived revocation", gvr.Resource)
		}
	}
	if entries := registrations(t, client, "kos-system"); len(entries) != 0 {
		t.Fatalf("registrations = %v, want the withdrawn backend unregistered", entries)
	}
	storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "other-system", "foreign-controller")
}

// TestReconcileControllerBackends__reports_a_failed_apply pins the honesty of
// a partially applied round: a failed write returns an error and leaves the
// backend unregistered instead of reporting it started.
func TestReconcileControllerBackends__reports_a_failed_apply(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponent(t, "kos-notification", artifacts)
	client := controllerBackendClient(component)
	client.PrependReactor("create", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(fmt.Errorf("injected deployment failure"))
	})
	if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err == nil {
		t.Fatal("a round whose deployment write failed reported success")
	}
	// The document the installation pre-created is still there, carrying no
	// entry for the backend whose apply failed.
	if entries := registrations(t, client, "kos-system"); len(entries) != 0 {
		t.Fatalf("registrations = %v, want the failed backend unregistered", entries)
	}
}

// backendObject renders one stored backend object with the installation
// markers.
func backendObject(apiVersion, kind, name, namespace, install string) *unstructured.Unstructured {
	manifest := map[string]any{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata": map[string]any{
			"name": name,
			"labels": map[string]any{
				controllerbackend.ControllerBackendLabel: "true",
				controllerbackend.InstallLabel:           install,
				markers.ManagedBy:                        write.ManagedByValue,
			},
		},
	}
	if namespace != "" {
		manifest["metadata"].(map[string]any)["namespace"] = namespace
	}
	return &unstructured.Unstructured{Object: manifest}
}

// TestReconcileControllerBackends__names_a_missing_registration verifies the
// round does not try to create the registration document. The installation
// identity has no ConfigMap create (ADR-051, KOSD-C-116), so a missing
// document names the repair instead of retrying a write the API server refuses
// on every round.
func TestReconcileControllerBackends__names_a_missing_registration(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component := controllerBackendComponent(t, "widget", artifacts)
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), controllerBackendListKinds, component)
	err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts))
	if err == nil {
		t.Fatalf("the round reported success without the registration document")
	}
	if !strings.Contains(err.Error(), "re-run the installation") {
		t.Fatalf("round error = %v, want the missing registration named", err)
	}
	if !missingObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "kos-system", controllerbackend.ControllerRuntimeConfigMap) {
		t.Fatalf("the round created the registration document it may not create")
	}
}

// readScopeLoaded is one controller declaration whose read scope names a
// served extension class, a core class with an explicit table entry, two
// classes nothing can resolve, and a group entry with no class.
func readScopeLoaded() Loaded {
	return Loaded{
		Identifier: "example.notification",
		Version:    "1.0.0",
		APIGroup:   "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{
				{Group: "widgets.example.test", Kind: "Widget", Resource: "widgets", Versions: []string{"v1"}, Namespaced: true},
				{Group: "widgets.example.test", Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true},
			},
			Controllers: []Controller{{
				ID:      "widget",
				Manages: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
				Runtime: &ControllerRuntime{Image: "registry.example.test/widgets@sha256:" + strings.Repeat("a", 64)},
			}},
		},
		Permissions: []Permission{{
			Contribution: "delivery",
			ReadScope: ReadScope{
				Groups: []string{"widgets.example.test", ""},
				Kinds: []GroupKind{
					{Group: "widgets.example.test", Kind: "Widget"},
					{Group: "widgets.example.test", Kind: "Gadget"},
					{Kind: "Event"},
					{Group: api.Group, Kind: "Application"},
					{Kind: "Ingress"},
					{Group: "other.test", Kind: "Widget"},
				},
			},
		}},
	}
}

// TestControllerBackendsOf__carries_the_declared_read_scope pins KOSD-C-118 at
// the producer: the backend identity carries the declared read classes resolved
// to exact resources, with the core class taken from the explicit table.
func TestControllerBackendsOf__carries_the_declared_read_scope(t *testing.T) {
	backends := controllerBackendsOf("kos-notification", readScopeLoaded(), "kos-system", "install-1")
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	reads := map[string]controllerbackend.Class{}
	for _, class := range backends[0].Reads {
		reads[class.Group+"/"+class.Kind] = class
	}
	for key, want := range map[string]controllerbackend.Class{
		"widgets.example.test/Widget": {Group: "widgets.example.test", Kind: "Widget", Resource: "widgets", Namespaced: true},
		"widgets.example.test/Gadget": {Group: "widgets.example.test", Kind: "Gadget", Resource: "gadgets", Namespaced: true},
		"/Event":                      {Kind: "Event", Resource: "events", Namespaced: true},
		"kos.tsic.top/Application":    {Group: api.Group, Kind: "Application", Resource: "applications", Namespaced: true},
	} {
		got, ok := reads[key]
		if !ok {
			t.Fatalf("read scope misses %s: %v", key, reads)
		}
		if got.Resource != want.Resource || got.Namespaced != want.Namespaced {
			t.Fatalf("read class %s = %+v, want %+v", key, got, want)
		}
	}
	if len(reads) != 4 {
		t.Fatalf("reads = %v, want only the resolvable classes", reads)
	}
}

// TestControllerBackendsOf__grants_nothing_from_a_bare_group pins the empty
// group's meaning: it names the core group and nothing else, so a read scope
// that only lists groups yields no read class instead of widening into every
// non-core group (KOSD-C-118).
func TestControllerBackendsOf__grants_nothing_from_a_bare_group(t *testing.T) {
	declaration := readScopeLoaded()
	declaration.Permissions = []Permission{{
		Contribution: "delivery",
		ReadScope:    ReadScope{Groups: []string{"widgets.example.test", ""}},
	}}
	backends := controllerBackendsOf("kos-notification", declaration, "kos-system", "install-1")
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	if len(backends[0].Reads) != 0 {
		t.Fatalf("reads = %v, want no class from a bare group", backends[0].Reads)
	}
}

// TestControllerBackendsOf__keeps_an_unmapped_core_class_out pins the explicit
// core table: a core class the table does not name grants nothing, so no
// guessed plural ever reaches the API (KOSD-C-118).
func TestControllerBackendsOf__keeps_an_unmapped_core_class_out(t *testing.T) {
	declaration := readScopeLoaded()
	declaration.Permissions = []Permission{{
		Contribution: "delivery",
		ReadScope:    ReadScope{Kinds: []GroupKind{{Kind: "Ingress"}, {Kind: "Policy"}}},
	}}
	backends := controllerBackendsOf("kos-notification", declaration, "kos-system", "install-1")
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	if len(backends[0].Reads) != 0 {
		t.Fatalf("reads = %v, want no guessed resource", backends[0].Reads)
	}
}
