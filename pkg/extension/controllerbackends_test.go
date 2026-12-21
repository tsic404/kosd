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
	{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}:   "CustomResourceDefinitionList",
	{Version: "v1", Resource: "namespaces"}:                                                 "NamespaceList",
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
	reference := "test://" + name
	content, digest, err := Pack(controllerDeclaration("example."+name), nil)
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

// TestReconcileControllerBackends__skips_and_revokes_an_incompatible_component
// pins KOSD-C-28 and KOSD-TC-205: a component rejected for framework
// incompatibility activates no contribution, so its round creates no workload,
// identity, Role/RoleBinding or registration and asks no SubjectAccessReview.
// A component that becomes incompatible after being ready loses the same
// backend objects it previously had.
func TestReconcileControllerBackends__skips_and_revokes_an_incompatible_component(t *testing.T) {
	const componentName = "gate-widened"
	const account = componentName + "-controller"
	type backendObject struct {
		gvr       schema.GroupVersionResource
		namespace string
		name      string
	}
	backendObjects := []backendObject{
		{gvr: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, namespace: "kos-system", name: account},
		{gvr: schema.GroupVersionResource{Version: "v1", Resource: "services"}, namespace: "kos-system", name: account},
		{gvr: schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}, namespace: "kos-system", name: account},
		{gvr: schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, namespace: "kos-system", name: account + "-client"},
	}
	for _, namespace := range []string{"kos-system", "team-a"} {
		backendObjects = append(backendObjects,
			backendObject{gvr: schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, namespace: namespace, name: account},
			backendObject{gvr: schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}, namespace: namespace, name: account},
		)
	}
	assertNoBackend := func(t *testing.T, client *dynamicfake.FakeDynamicClient) {
		t.Helper()
		for _, object := range backendObjects {
			if !missingObject(t, client, object.gvr, object.namespace, object.name) {
				t.Errorf("incompatible component kept %s %s/%s", object.gvr.Resource, object.namespace, object.name)
			}
		}
		if entries := registrations(t, client, "kos-system"); len(entries) != 0 {
			t.Errorf("registrations = %v, want no incompatible backend", entries)
		}
		if bound := bindings(t, client, "kos-system"); len(bound) != 0 {
			t.Errorf("bindings = %v, want no incompatible backend", bound)
		}
		for _, action := range client.Actions() {
			if action.GetResource().Resource == "subjectaccessreviews" {
				t.Errorf("incompatible component asked a SubjectAccessReview: %v", action)
			}
		}
	}
	newComponent := func(t *testing.T, artifacts MemoryArtifacts) *unstructured.Unstructured {
		t.Helper()
		component, _ := controllerBackendComponentFor(t, componentName, controllerClassDeclaration("example.classes"), artifacts)
		if err := unstructured.SetNestedField(component.Object, PhaseIncompatible, "status", "phase"); err != nil {
			t.Fatalf("mark the component incompatible: %v", err)
		}
		return component
	}

	t.Run("rejected before any backend exists", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component := newComponent(t, artifacts)
		client := controllerBackendClient(component)
		if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err != nil {
			t.Fatalf("round: %v", err)
		}
		assertNoBackend(t, client)
	})

	t.Run("incompatible after the backend is running", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, _ := controllerBackendComponentFor(t, componentName, controllerClassDeclaration("example.classes"), artifacts)
		client := controllerBackendClient(component)
		options := controllerBackendOptions(artifacts)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("ready round: %v", err)
		}
		stored := storedObject(t, client, systemComponentResource, "", componentName)
		if err := unstructured.SetNestedField(stored.Object, PhaseIncompatible, "status", "phase"); err != nil {
			t.Fatalf("mark the component incompatible: %v", err)
		}
		if _, err := client.Resource(systemComponentResource).Update(context.Background(), stored, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("store the incompatible phase: %v", err)
		}
		client.ClearActions()
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("incompatible round: %v", err)
		}
		assertNoBackend(t, client)
	})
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
		status := map[string]any{"allowed": allowed}
		if !allowed {
			status["denied"] = true
		}
		answered.Object["status"] = status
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
	backends := controllerBackendsOf("kos-notification", "", readScopeLoaded(), "", "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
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
	} {
		got, ok := reads[key]
		if !ok {
			t.Fatalf("read scope misses %s: %v", key, reads)
		}
		if got.Resource != want.Resource || got.Namespaced != want.Namespaced {
			t.Fatalf("read class %s = %+v, want %+v", key, got, want)
		}
	}
	if len(reads) != 3 {
		t.Fatalf("reads = %v, want only the resolvable classes", reads)
	}
}

// TestControllerBackendsOf__resolves_core_event_observation pins KOSD-C-78 and
// KOSD-C-118 together at the producer: an observed core Event resolves to
// events, its read scope becomes a per-approved-namespace read grant, and the
// registration names the grant with the approved namespaces only.
func TestControllerBackendsOf__resolves_core_event_observation(t *testing.T) {
	declaration := readScopeLoaded()
	declaration.Contributions.Controllers[0].Observes = []GroupKind{{Kind: "Event"}}
	declaration.Permissions = []Permission{{
		Contribution: "delivery",
		ReadScope: ReadScope{
			Kinds:      []GroupKind{{Kind: "Event"}},
			Namespaces: []string{"kos-system", "team-a", "team-c"},
		},
	}}
	backends := controllerBackendsOf("kos-notification", "", declaration, "", "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	observed := false
	for _, class := range backends[0].Observes {
		if class.Group == "" && class.Kind == "Event" && class.Resource == "events" && class.Namespaced {
			observed = true
		}
	}
	if !observed {
		t.Fatalf("observes = %+v, want the resolved core Event", backends[0].Observes)
	}
	var eventRead *controllerbackend.Class
	for index := range backends[0].Reads {
		if backends[0].Reads[index].Group == "" && backends[0].Reads[index].Kind == "Event" {
			eventRead = &backends[0].Reads[index]
		}
	}
	if eventRead == nil || eventRead.Resource != "events" || !eventRead.Namespaced {
		t.Fatalf("reads = %+v, want the core Event read grant", backends[0].Reads)
	}
	if strings.Join(eventRead.ReadNamespaces, ",") != "kos-system,team-a" {
		t.Fatalf("event read namespaces = %v, want the approved namespaces only", eventRead.ReadNamespaces)
	}

	documents, err := controllerbackend.Documents(controllerbackend.Spec{
		Namespace: "kos-system", Install: "install-1", Applications: []string{"team-a"},
		Backends: backends,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	for _, namespace := range []string{"kos-system", "team-a"} {
		role := documentForTest(t, documents, "Role", namespace)
		if got := strings.Join(resourceVerbs(role, "events"), ","); got != "get,list,watch" {
			t.Fatalf("%s events verbs = %v, want get/list/watch", namespace, got)
		}
	}
	for _, document := range documents {
		if document.Object.GetKind() != "ClusterRole" {
			continue
		}
		if got := resourceVerbs(document, "events"); len(got) != 0 {
			t.Fatalf("ClusterRole events verbs = %v, want no cluster-wide events grant", got)
		}
	}
	registration := documentForTest(t, documents, "ConfigMap", "kos-system")
	encoded, _, _ := unstructured.NestedString(registration.Object.Object, "data", controllerbackend.ControllerRuntimeConfigKey)
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode registration: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("registrations = %v, want one", entries)
	}
	foundGrant := false
	for _, raw := range entries[0]["reads"].([]any) {
		grant, _ := raw.(map[string]any)
		if grant["group"] == "" && grant["resource"] == "events" && grant["scope"] == "Namespaced" {
			foundGrant = true
			namespaces, _ := grant["namespaces"].([]any)
			got := make([]string, 0, len(namespaces))
			for _, namespace := range namespaces {
				got = append(got, namespace.(string))
			}
			if strings.Join(got, ",") != "kos-system,team-a" {
				t.Fatalf("registered event namespaces = %v, want approved namespaces only", got)
			}
		}
	}
	if !foundGrant {
		t.Fatalf("registered reads = %v, want the core Event grant", entries[0]["reads"])
	}
}

// TestControllerBackendsOf__drops_an_unapproved_core_event_read pins
// KOSD-C-78/KOSD-C-118: a read scope declared outside the installation grants
// no Event read, so the backend has no approved namespace to observe.
func TestControllerBackendsOf__drops_an_unapproved_core_event_read(t *testing.T) {
	declaration := readScopeLoaded()
	declaration.Contributions.Controllers[0].Observes = []GroupKind{{Kind: "Event"}}
	declaration.Permissions = []Permission{{
		Contribution: "delivery",
		ReadScope: ReadScope{
			Kinds:      []GroupKind{{Kind: "Event"}},
			Namespaces: []string{"team-c"},
		},
	}}
	backends := controllerBackendsOf("kos-notification", "", declaration, "", "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	if len(backends[0].Reads) != 0 {
		t.Fatalf("reads = %+v, want no grant outside the approved namespaces", backends[0].Reads)
	}
}

// TestControllerBackendsOf__refuses_core_event_as_a_managed_class pins
// KOSD-C-78: even a hand-built declaration that names core Event as managed
// produces no backend, so Event can never be claimed as an extension class.
func TestControllerBackendsOf__refuses_core_event_as_a_managed_class(t *testing.T) {
	declaration := readScopeLoaded()
	declaration.Contributions.Controllers[0].Manages = []GroupKind{{Kind: "Event"}}
	backends := controllerBackendsOf("kos-notification", "", declaration, "", "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
	if len(backends) != 0 {
		t.Fatalf("backends = %v, want none for a core Event managed class", backends)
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
	backends := controllerBackendsOf("kos-notification", "", declaration, "", "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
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
	backends := controllerBackendsOf("kos-notification", "", declaration, "", "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	if len(backends[0].Reads) != 0 {
		t.Fatalf("reads = %v, want no guessed resource", backends[0].Reads)
	}
}

// controllerClassDeclaration is one extension with three namespaced classes:
// Widget is declared with an explicitly empty user writer set, Gadget with an
// Owner writer and Note with no writer set at all.
func controllerClassDeclaration(identifier string) Declaration {
	image := "registry.example.test/widgets@sha256:" + strings.Repeat("a", 64)
	return Declaration{
		Identifier: identifier,
		Version:    "1.0.0",
		APIGroup:   "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{
				{Group: "widgets.example.test", Kind: "Widget", Resource: "widgets", Versions: []string{"v1"}, Namespaced: true},
				{Group: "widgets.example.test", Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true},
				{Group: "widgets.example.test", Kind: "Note", Resource: "notes", Versions: []string{"v1"}, Namespaced: true},
			},
			Controllers: []Controller{{
				ID: "widget",
				Manages: []GroupKind{
					{Group: "widgets.example.test", Kind: "Widget"},
					{Group: "widgets.example.test", Kind: "Gadget"},
					{Group: "widgets.example.test", Kind: "Note"},
				},
				Runtime: &ControllerRuntime{Image: image},
			}},
		},
		Permissions: []Permission{
			{Contribution: "Widget", ObjectWriters: RoleSet{}},
			{Contribution: "Gadget", ObjectWriters: RoleSet{write.RoleOwner}},
		},
	}
}

// loadedDeclaration loads one test declaration and fails on a load error.
func loadedDeclaration(t *testing.T, declaration Declaration) Loaded {
	t.Helper()
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load declaration: %v", err)
	}
	return loaded
}

// TestControllerBackendsOf__classifies_exclusive_and_shared pins KOSD-C-107:
// only a class written by one controller with an explicitly empty user writer
// set is exclusive; a non-empty set and an omitted set are shared. Every
// managed class carries the status subresource permission.
func TestControllerBackendsOf__classifies_exclusive_and_shared(t *testing.T) {
	backends := controllerBackendsOf("demo.classes", "", loadedDeclaration(t, controllerClassDeclaration("example.classes")),
		"sha256:"+strings.Repeat("b", 64), "kos-system", "install-1", nil, []string{"kos-system", "team-a"})
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	byKind := map[string]controllerbackend.Class{}
	for _, class := range backends[0].Manages {
		byKind[class.Kind] = class
	}
	if !byKind["Widget"].Exclusive || !byKind["Widget"].Status {
		t.Fatalf("Widget = %+v, want an exclusive class with status", byKind["Widget"])
	}
	for _, kind := range []string{"Gadget", "Note"} {
		if byKind[kind].Exclusive {
			t.Fatalf("%s = %+v, want a shared class", kind, byKind[kind])
		}
		if !byKind[kind].Status {
			t.Fatalf("%s = %+v, want the status permission", kind, byKind[kind])
		}
	}
}

// TestControllerBackendsOf__grants_shared_delete_only_from_a_matching_approval
// pins ADR-059 and KOSD-C-107: the declared sharedClassDelete request grants a
// delete namespace only when the approved package digest, controller, class and
// namespace all match; the rendered Role carries the delete verb only in that
// namespace, while the status grant stays separate.
func TestControllerBackendsOf__grants_shared_delete_only_from_a_matching_approval(t *testing.T) {
	declaration := controllerClassDeclaration("example.classes")
	declaration.Contributions.Controllers[0].Runtime.SharedClassDelete = []SharedClassDelete{
		{Group: "widgets.example.test", Resource: "gadgets"},
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	approval := ControllerApproval{
		Digest:     digest,
		Controller: "widget",
		SharedClassDelete: []SharedClassDeleteApproval{{
			Group: "widgets.example.test", Resource: "gadgets",
			Namespaces: []string{"team-a", "team-b"},
		}},
	}
	backends := controllerBackendsOf("demo.classes", "", loadedDeclaration(t, declaration), digest, "kos-system", "install-1",
		[]ControllerApproval{approval}, []string{"kos-system", "team-a"})
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	var gadget controllerbackend.Class
	for _, class := range backends[0].Manages {
		if class.Kind == "Gadget" {
			gadget = class
		}
	}
	if strings.Join(gadget.DeleteNamespaces, ",") != "team-a" {
		t.Fatalf("delete namespaces = %v, want only the installation-approved team-a", gadget.DeleteNamespaces)
	}
	if backends[0].PermissionsProblem != "" {
		t.Fatalf("permission problem = %q, want a fully approved backend", backends[0].PermissionsProblem)
	}

	documents, err := controllerbackend.Documents(controllerbackend.Spec{
		Namespace: "kos-system", Install: "install-1", Applications: []string{"team-a"},
		Backends: backends,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	for _, namespace := range []string{"kos-system", "team-a"} {
		role := documentForTest(t, documents, "Role", namespace)
		verbs := resourceVerbs(role, "gadgets")
		if namespace == "team-a" && !contains(verbs, "delete") {
			t.Fatalf("team-a role verbs = %v, want the approved delete", verbs)
		}
		if namespace == "kos-system" && contains(verbs, "delete") {
			t.Fatalf("kos-system role verbs = %v, want no unapproved delete", verbs)
		}
	}
	// A missing or mismatched approval grants no delete and keeps the backend
	// unready (KOSD-C-108).
	unapproved := controllerBackendsOf("demo.classes", "", loadedDeclaration(t, declaration), digest, "kos-system", "install-1",
		nil, []string{"kos-system", "team-a"})
	if len(unapproved) != 1 || unapproved[0].PermissionsProblem == "" {
		t.Fatalf("unapproved backend = %+v, want a permission problem", unapproved)
	}
	for _, class := range unapproved[0].Manages {
		if class.Kind == "Gadget" && len(class.DeleteNamespaces) != 0 {
			t.Fatalf("unapproved delete namespaces = %v, want none", class.DeleteNamespaces)
		}
	}
}

// TestControllerBackendsOf__revokes_the_grant_for_a_duplicate_delete_request
// pins ADR-059 and KOSD-C-107: a repeated sharedClassDelete entry is invalid,
// so the first entry's grant is withdrawn too; no Role grants the shared class
// delete and the backend stays unready with a diagnostic.
func TestControllerBackendsOf__revokes_the_grant_for_a_duplicate_delete_request(t *testing.T) {
	declaration := controllerClassDeclaration("example.classes")
	declaration.Contributions.Controllers[0].Runtime.SharedClassDelete = []SharedClassDelete{
		{Group: "widgets.example.test", Resource: "gadgets"},
		{Group: "widgets.example.test", Resource: "gadgets"},
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	approval := ControllerApproval{
		Digest:     digest,
		Controller: "widget",
		SharedClassDelete: []SharedClassDeleteApproval{{
			Group: "widgets.example.test", Resource: "gadgets",
			Namespaces: []string{"team-a"},
		}},
	}
	backends := controllerBackendsOf("demo.classes", "", loadedDeclaration(t, declaration), digest, "kos-system", "install-1",
		[]ControllerApproval{approval}, []string{"kos-system", "team-a"})
	if len(backends) != 1 {
		t.Fatalf("backends = %v, want one", backends)
	}
	if !strings.Contains(backends[0].PermissionsProblem, "重复") {
		t.Fatalf("permission problem = %q, want the duplicate diagnostic", backends[0].PermissionsProblem)
	}
	for _, class := range backends[0].Manages {
		if class.Kind == "Gadget" && len(class.DeleteNamespaces) != 0 {
			t.Fatalf("duplicate request kept delete namespaces = %v, want none", class.DeleteNamespaces)
		}
	}
	documents, err := controllerbackend.Documents(controllerbackend.Spec{
		Namespace: "kos-system", Install: "install-1", Applications: []string{"team-a"},
		Backends: backends,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	role := documentForTest(t, documents, "Role", "team-a")
	if verbs := resourceVerbs(role, "gadgets"); contains(verbs, "delete") {
		t.Fatalf("team-a role verbs = %v, want no shared delete after a duplicate request", verbs)
	}
	if ok, _, problem := controllerPermissionsVerified(context.Background(), controllerBackendClient(), backends[0],
		[]string{"kos-system", "team-a"}); ok || problem == "" {
		t.Fatalf("duplicate request verification = %v/%q, want unready with the duplicate diagnostic", ok, problem)
	}
}

// TestControllerBackendsOf__keeps_declared_read_namespaces_in_role_and_check
// pins KOSD-C-118 through the producer, renderer, registration and permission
// check: two read scopes for the same class merge their declared namespaces,
// the intersection with the approved installation namespaces bounds both the
// Role and the SubjectAccessReview, and a pre-1.3 declaration without a
// namespace list keeps every approved namespace.
func TestControllerBackendsOf__keeps_declared_read_namespaces_in_role_and_check(t *testing.T) {
	approved := []string{"kos-system", "team-a", "team-b"}
	withReadScopes := func(scopes ...ReadScope) Loaded {
		declaration := controllerClassDeclaration("example.classes")
		declaration.Permissions = make([]Permission, 0, len(scopes))
		for index, scope := range scopes {
			declaration.Permissions = append(declaration.Permissions, Permission{
				Contribution: fmt.Sprintf("reader-%d", index),
				ReadScope:    scope,
			})
		}
		return loadedDeclaration(t, declaration)
	}

	for _, test := range []struct {
		name  string
		reads Loaded
		want  []string
	}{
		{
			name: "single declared namespace",
			reads: withReadScopes(ReadScope{
				Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
				Namespaces: []string{"team-a"},
			}),
			want: []string{"team-a"},
		},
		{
			name: "two scopes for the same class merge",
			reads: withReadScopes(
				ReadScope{Kinds: []GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}}, Namespaces: []string{"team-a"}},
				ReadScope{Kinds: []GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}}, Namespaces: []string{"team-b"}},
			),
			want: []string{"team-a", "team-b"},
		},
		{
			name: "legacy declaration without namespaces",
			reads: withReadScopes(ReadScope{
				Kinds: []GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
			}),
			want: []string{"kos-system", "team-a", "team-b"},
		},
		{
			name: "declared namespace outside the installation is dropped",
			reads: withReadScopes(ReadScope{
				Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
				Namespaces: []string{"team-a", "team-c"},
			}),
			want: []string{"team-a"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			backends := controllerBackendsOf("demo.classes", "", test.reads, "", "kos-system", "install-1", nil, approved)
			if len(backends) != 1 {
				t.Fatalf("backends = %v, want one", backends)
			}
			var gadget controllerbackend.Class
			for _, class := range backends[0].Reads {
				if class.Kind == "Gadget" {
					gadget = class
				}
			}
			if strings.Join(gadget.ReadNamespaces, ",") != strings.Join(test.want, ",") {
				t.Fatalf("read namespaces = %v, want %v", gadget.ReadNamespaces, test.want)
			}
			if len(backends[0].Reads) != 1 {
				t.Fatalf("reads = %v, want exactly the declared class", backends[0].Reads)
			}

			documents, err := controllerbackend.Documents(controllerbackend.Spec{
				Namespace: "kos-system", Install: "install-1", Applications: []string{"team-a", "team-b"},
				Backends: backends,
			})
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			for _, namespace := range approved {
				role := documentForTest(t, documents, "Role", namespace)
				verbs := resourceVerbs(role, "gadgets")
				grantsRead := contains(verbs, "get") || contains(verbs, "list") || contains(verbs, "watch")
				if contains(test.want, namespace) != grantsRead {
					t.Fatalf("Role %s gadgets verbs = %v, want read granted=%v", namespace, verbs, contains(test.want, namespace))
				}
			}
			registration := registrationReadNamespaces(t, documents, "gadgets")
			if strings.Join(registration, ",") != strings.Join(test.want, ",") {
				t.Fatalf("registered read namespaces = %v, want %v", registration, test.want)
			}

			var asked []map[string]any
			client := controllerBackendClient()
			client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
				review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
				attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
				if attributes != nil {
					asked = append(asked, attributes)
				}
				answer := review.DeepCopy()
				answer.Object["status"] = map[string]any{"allowed": true}
				return true, answer, nil
			})
			if ok, unverifiable, problem := controllerPermissionsVerified(context.Background(), client, backends[0], approved); !ok || unverifiable || problem != "" {
				t.Fatalf("permissions = %v/%v/%q, want verified", ok, unverifiable, problem)
			}
			for _, namespace := range approved {
				wantAsked := contains(test.want, namespace)
				for _, verb := range []string{"get", "list", "watch"} {
					if got := hasQuestion(asked, "gadgets", "", verb, namespace); got != wantAsked {
						t.Fatalf("SAR %s in %s = %v, want %v (asked: %v)", verb, namespace, got, wantAsked, asked)
					}
				}
			}
		})
	}
}

// registrationReadNamespaces reads the namespaces one resource's registration
// read grant carries.
func registrationReadNamespaces(t *testing.T, documents []controllerbackend.Document, resource string) []string {
	t.Helper()
	var registration controllerbackend.Document
	found := false
	for _, document := range documents {
		if document.Object.GetKind() == "ConfigMap" && document.Object.GetName() == controllerbackend.ControllerRuntimeConfigMap {
			registration = document
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("rendered documents carry no %s", controllerbackend.ControllerRuntimeConfigMap)
	}
	encoded, _, _ := unstructured.NestedString(registration.Object.Object, "data", controllerbackend.ControllerRuntimeConfigKey)
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registrations: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("registrations = %v, want one", entries)
	}
	raw, _ := entries[0]["reads"].([]any)
	for _, item := range raw {
		grant, _ := item.(map[string]any)
		if grant["resource"] != resource {
			continue
		}
		values, _ := grant["namespaces"].([]any)
		namespaces := make([]string, 0, len(values))
		for _, value := range values {
			if text, ok := value.(string); ok {
				namespaces = append(namespaces, text)
			}
		}
		return namespaces
	}
	t.Fatalf("registration carries no read grant for %s: %s", resource, encoded)
	return nil
}

// controllerBackendComponentFor packs one custom declaration and returns the
// component naming it plus its verified digest.
func controllerBackendComponentFor(t *testing.T, name string, declaration Declaration, artifacts MemoryArtifacts) (*unstructured.Unstructured, string) {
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
	}}, digest
}

// TestReconcileControllerBackends__distinguishesDeniedDeleteFromUnansweredSAR
// pins KOSD-C-107/108/110/116 through the complete verification path: the round
// writes the approved Role, asks SubjectAccessReview for every grant, and
// records False with the delete diagnostic when only delete is denied, or
// Unknown when the API server cannot answer, without attempting a business
// write.
func TestReconcileControllerBackends__distinguishesDeniedDeleteFromUnansweredSAR(t *testing.T) {
	declaration := controllerClassDeclaration("example.classes")
	declaration.Contributions.Controllers[0].Runtime.SharedClassDelete = []SharedClassDelete{
		{Group: "widgets.example.test", Resource: "gadgets"},
	}
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", declaration, artifacts)
	options := controllerBackendOptions(artifacts)
	options.Approvals = []ControllerApproval{{
		Digest:     digest,
		Controller: "widget",
		SharedClassDelete: []SharedClassDeleteApproval{{
			Group: "widgets.example.test", Resource: "gadgets",
			Namespaces: []string{"team-a"},
		}},
	}}

	t.Run("delete alone denied", func(t *testing.T) {
		client := controllerBackendClient(component)
		client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
			review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
			denied := text(attributes["resource"]) == "gadgets" && text(attributes["verb"]) == "delete" &&
				text(attributes["namespace"]) == "team-a"
			answer := review.DeepCopy()
			answer.Object["status"] = map[string]any{"allowed": !denied, "denied": denied}
			return true, answer, nil
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("round: %v", err)
		}
		role := storedObject(t, client, schema.GroupVersionResource{
			Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles",
		}, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("team-a role verbs = %v, want the approved delete grant written before the check", verbs)
		}
		entries := registrations(t, client, "kos-system")
		if len(entries) != 1 {
			t.Fatalf("registrations = %v, want one", entries)
		}
		entry := entries[0]
		if entry["permissionsVerified"] != false || entry["permissionsUnverifiable"] != false {
			t.Fatalf("registration = %v, want confirmed denial (verified false, unverifiable false)", entry)
		}
		problem, _ := entry["permissionsProblem"].(string)
		for _, want := range []string{"gadgets", "delete", "team-a"} {
			if !strings.Contains(problem, want) {
				t.Fatalf("permissionsProblem = %q, want it to name %q", problem, want)
			}
		}
		for _, action := range client.Actions() {
			if action.GetVerb() == "delete" {
				t.Fatalf("the permission check attempted a business delete: %v", action)
			}
		}
	})

	t.Run("SAR cannot answer", func(t *testing.T) {
		client := controllerBackendClient(component)
		client.PrependReactor("create", "subjectaccessreviews", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(fmt.Errorf("subjectaccessreviews unavailable"))
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("round: %v", err)
		}
		entries := registrations(t, client, "kos-system")
		if len(entries) != 1 {
			t.Fatalf("registrations = %v, want one", entries)
		}
		entry := entries[0]
		if entry["permissionsVerified"] != false || entry["permissionsUnverifiable"] != true {
			t.Fatalf("registration = %v, want unanswered evidence (verified false, unverifiable true)", entry)
		}
		if problem, _ := entry["permissionsProblem"].(string); problem != "" {
			t.Fatalf("permissionsProblem = %q, want no confirmed denial for an unanswered review", problem)
		}
	})

	t.Run("SAR evaluation error leaves the decision undecided", func(t *testing.T) {
		client := controllerBackendClient(component)
		client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
			review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
			answer := review.DeepCopy()
			if text(attributes["resource"]) == "gadgets" && text(attributes["verb"]) == "delete" &&
				text(attributes["namespace"]) == "team-a" {
				answer.Object["status"] = map[string]any{
					"allowed": false, "denied": false, "evaluationError": "authorization evaluation failed",
				}
			} else {
				answer.Object["status"] = map[string]any{"allowed": true}
			}
			return true, answer, nil
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("round: %v", err)
		}
		entries := registrations(t, client, "kos-system")
		if len(entries) != 1 {
			t.Fatalf("registrations = %v, want one", entries)
		}
		entry := entries[0]
		if entry["permissionsVerified"] != false || entry["permissionsUnverifiable"] != true {
			t.Fatalf("registration = %v, want undecided evidence (verified false, unverifiable true)", entry)
		}
		if problem, _ := entry["permissionsProblem"].(string); problem != "" {
			t.Fatalf("permissionsProblem = %q, want no confirmed denial for an evaluation error with no decision", problem)
		}
	})

	t.Run("clear decision with evaluation error stays confirmed", func(t *testing.T) {
		client := controllerBackendClient(component)
		client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
			review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
			denied := text(attributes["resource"]) == "gadgets" && text(attributes["verb"]) == "delete" &&
				text(attributes["namespace"]) == "team-a"
			answer := review.DeepCopy()
			answer.Object["status"] = map[string]any{
				"allowed": !denied, "denied": denied, "evaluationError": "partial evaluation failure",
			}
			return true, answer, nil
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("round: %v", err)
		}
		entries := registrations(t, client, "kos-system")
		if len(entries) != 1 {
			t.Fatalf("registrations = %v, want one", entries)
		}
		entry := entries[0]
		if entry["permissionsVerified"] != false || entry["permissionsUnverifiable"] != false {
			t.Fatalf("registration = %v, want confirmed denial despite the evaluation error", entry)
		}
		problem, _ := entry["permissionsProblem"].(string)
		for _, want := range []string{"gadgets", "delete", "team-a"} {
			if !strings.Contains(problem, want) {
				t.Fatalf("permissionsProblem = %q, want it to name %q", problem, want)
			}
		}
	})
}

// TestReconcileControllerBackends__leaves_observed_classes_out_of_read_grants
// pins KOSD-C-078, KOSD-C-107 and KOSD-C-118 through a complete round: an
// observed class triggers rounds but grants no read permission, so an observed
// class with no read declaration or a read scope wholly outside the
// installation never enters a read Role, the registration or a
// SubjectAccessReview, while the controller's legitimate writes still verify.
func TestReconcileControllerBackends__leaves_observed_classes_out_of_read_grants(t *testing.T) {
	for _, test := range []struct {
		name   string
		scopes []ReadScope
	}{
		{name: "observed class has no read declaration"},
		{
			name: "observed class read scope is outside the installation",
			scopes: []ReadScope{{
				Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
				Namespaces: []string{"team-c"},
			}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			declaration := controllerClassDeclaration("example.classes")
			declaration.Contributions.Controllers[0].Manages = []GroupKind{
				{Group: "widgets.example.test", Kind: "Widget"},
			}
			declaration.Contributions.Controllers[0].Observes = []GroupKind{
				{Group: "widgets.example.test", Kind: "Gadget"},
				{Group: "widgets.example.test", Kind: "Note"},
			}
			for index, scope := range test.scopes {
				declaration.Permissions = append(declaration.Permissions, Permission{
					Contribution: fmt.Sprintf("reader-%d", index),
					ReadScope:    scope,
				})
			}
			artifacts := MemoryArtifacts{}
			component, _ := controllerBackendComponentFor(t, "demo-classes", declaration, artifacts)
			client := controllerBackendClient(component)
			var asked []map[string]any
			client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
				review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
				attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
				asked = append(asked, attributes)
				answer := review.DeepCopy()
				allowed := text(attributes["resource"]) == "widgets"
				answer.Object["status"] = map[string]any{"allowed": allowed, "denied": !allowed}
				return true, answer, nil
			})
			if err := ReconcileControllerBackends(context.Background(), client, controllerBackendOptions(artifacts)); err != nil {
				t.Fatalf("round: %v", err)
			}
			for _, namespace := range []string{"kos-system", "team-a"} {
				role := storedObject(t, client, schema.GroupVersionResource{
					Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles",
				}, namespace, "demo-classes-controller")
				verbs := resourceVerbs(controllerbackend.Document{Object: role}, "widgets")
				for _, verb := range []string{"create", "update", "patch"} {
					if !contains(verbs, verb) {
						t.Fatalf("%s role widgets verbs = %v, want the legitimate write %s", namespace, verbs, verb)
					}
				}
				for _, observed := range []string{"gadgets", "notes"} {
					if got := resourceVerbs(controllerbackend.Document{Object: role}, observed); len(got) != 0 {
						t.Fatalf("%s role %s verbs = %v, want no grant for an observed class", namespace, observed, got)
					}
				}
			}
			entries := registrations(t, client, "kos-system")
			if len(entries) != 1 {
				t.Fatalf("registrations = %v, want one", entries)
			}
			entry := entries[0]
			if entry["permissionsVerified"] != true || entry["permissionsUnverifiable"] != false {
				t.Fatalf("registration = %v, want verified writes", entry)
			}
			if problem, _ := entry["permissionsProblem"].(string); problem != "" {
				t.Fatalf("permissionsProblem = %q, want verified writes", problem)
			}
			if reads, _ := entry["reads"].([]any); len(reads) != 0 {
				t.Fatalf("registered reads = %v, want no read grant for the observed classes", reads)
			}
			for _, question := range asked {
				if resource, _ := question["resource"].(string); resource != "widgets" {
					t.Fatalf("SubjectAccessReview asked %v, want only the managed class write check", question)
				}
			}
			for _, verb := range []string{"create", "update", "patch"} {
				if !hasQuestion(asked, "widgets", "", verb, "team-a") {
					t.Fatalf("SubjectAccessReviews = %v, want the %s write in team-a", asked, verb)
				}
			}
		})
	}
}

// TestControllerPermissionsVerified__asks_every_approved_verb_and_subresource
// pins KOSD-C-107's SubjectAccessReview set: a shared class asks status
// update/patch and its approved delete, never create/update/patch on the main
// resource; an exclusive class asks the main-resource write verbs.
func TestControllerPermissionsVerified__asks_every_approved_verb_and_subresource(t *testing.T) {
	var asked []map[string]any
	client := controllerBackendClient()
	client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
		if attributes != nil {
			asked = append(asked, attributes)
		}
		answer := review.DeepCopy()
		answer.Object["status"] = map[string]any{"allowed": true}
		return true, answer, nil
	})
	shared := controllerbackend.Backend{
		Namespace: "kos-system", ServiceAccount: "demo-controller",
		Manages: []controllerbackend.Class{{
			Group: "widgets.example.test", Kind: "Gadget", Resource: "gadgets", Namespaced: true,
			Status: true, DeleteNamespaces: []string{"team-a"},
		}},
	}
	if ok, unverifiable, problem := controllerPermissionsVerified(context.Background(), client, shared,
		[]string{"kos-system", "team-a"}); !ok || unverifiable || problem != "" {
		t.Fatalf("shared permissions = %v/%v/%q, want verified", ok, unverifiable, problem)
	}
	if !hasQuestion(asked, "gadgets", "status", "update", "kos-system") ||
		!hasQuestion(asked, "gadgets", "status", "patch", "team-a") ||
		!hasQuestion(asked, "gadgets", "", "delete", "team-a") {
		t.Fatalf("shared permission questions = %v, want status in both namespaces and delete in team-a", asked)
	}
	if hasQuestion(asked, "gadgets", "", "delete", "kos-system") {
		t.Fatalf("shared permission questions = %v, want no delete in the unapproved namespace", asked)
	}
	for _, verb := range []string{"create", "update", "patch"} {
		if hasQuestion(asked, "gadgets", "", verb, "team-a") {
			t.Fatalf("shared permission questions = %v, want no main-resource %s", asked, verb)
		}
	}

	asked = nil
	exclusive := controllerbackend.Backend{
		Namespace: "kos-system", ServiceAccount: "demo-controller",
		Manages: []controllerbackend.Class{{
			Group: "widgets.example.test", Kind: "Widget", Resource: "widgets", Namespaced: true,
			Exclusive: true,
		}},
	}
	if ok, unverifiable, problem := controllerPermissionsVerified(context.Background(), client, exclusive,
		[]string{"kos-system", "team-a"}); !ok || unverifiable || problem != "" {
		t.Fatalf("exclusive permissions = %v/%v/%q, want verified", ok, unverifiable, problem)
	}
	for _, verb := range []string{"create", "update", "patch"} {
		if !hasQuestion(asked, "widgets", "", verb, "team-a") {
			t.Fatalf("exclusive permission questions = %v, want %s", asked, verb)
		}
	}
}

// documentForTest finds one rendered object by kind and namespace.
func documentForTest(t *testing.T, documents []controllerbackend.Document, kind, namespace string) controllerbackend.Document {
	t.Helper()
	for _, document := range documents {
		if document.Object.GetKind() == kind && document.Object.GetNamespace() == namespace {
			return document
		}
	}
	t.Fatalf("rendered documents carry no %s in %s", kind, namespace)
	return controllerbackend.Document{}
}

// resourceVerbs reads the verbs of the rule that names one resource.
func resourceVerbs(document controllerbackend.Document, resource string) []string {
	rules, _, _ := unstructured.NestedSlice(document.Object.Object, "rules")
	var verbs []string
	for _, raw := range rules {
		rule, _ := raw.(map[string]any)
		for _, value := range stringValues(rule["resources"]) {
			if value != resource {
				continue
			}
			verbs = append(verbs, stringValues(rule["verbs"])...)
		}
	}
	return verbs
}

// stringValues reads one string list from an unstructured rule.
func stringValues(value any) []string {
	raw, _ := value.([]any)
	values := make([]string, 0, len(raw))
	for _, item := range raw {
		if text, ok := item.(string); ok {
			values = append(values, text)
		}
	}
	return values
}

// contains reports whether values carries one string.
func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// hasQuestion reports whether one SubjectAccessReview question matches.
func hasQuestion(asked []map[string]any, resource, subresource, verb, namespace string) bool {
	for _, attributes := range asked {
		if text(attributes["resource"]) != resource || text(attributes["verb"]) != verb || text(attributes["namespace"]) != namespace {
			continue
		}
		wantSubresource, _ := attributes["subresource"].(string)
		if wantSubresource == subresource {
			return true
		}
	}
	return false
}

// text reads one unstructured string value.
func text(value any) string {
	text, _ := value.(string)
	return text
}
