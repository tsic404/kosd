// Package configuration_scope verifies KOSD-TC-196: KOS creates one validation-class
// admission configuration whose rules, selector and match condition cover only
// the declared classes, only KOS-created instances and only writes that
// introduce a reference. Third-party validation, mutation and conversion
// configurations are preserved and never counted (KOSD-AC-88, KOSD-C-99).
package configuration_scope

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	entryGroup      = "desktop.example.test"
	entryVersion    = "v1"
	entryKind       = "DesktopEntry"
	entryPlural     = "desktopentries"
	entryNamespace  = "desktop"
	applicationName = "shop"
	definitionRef   = "plain"
	entryPath       = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	requestTimeout  = 30 * time.Second
)

func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "thirdparty.desktop", Version: "1.0.0", APIGroup: entryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: entryGroup, Kind: entryKind, Resource: entryPlural,
				Versions: []string{entryVersion}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
		},
	}
}

func entry(name string, reference map[string]any, managedBy string) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": managedBy}},
		"spec": map[string]any{"applicationRef": reference},
	}
}

// thirdPartyConfigurations writes one validation, one mutation and one
// conversion configuration that no test request uses.
func thirdPartyConfigurations(t *testing.T, cluster *harness.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	none := admissionregistrationv1.SideEffectClassNone
	fail := admissionregistrationv1.Fail
	url := "https://thirdparty.example.test/hook"
	_, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx, &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "third-party-validation", Labels: map[string]string{"managed-by": "thirdparty"}},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name: "validation.thirdparty.example.test", AdmissionReviewVersions: []string{"v1"},
			SideEffects: &none, FailurePolicy: &fail,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: []byte("third-party-ca")},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
				APIGroups:  []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"},
			}},
		}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create the third-party validation configuration: %v", err)
	}
	_, err = cluster.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "third-party-mutation", Labels: map[string]string{"managed-by": "thirdparty"}},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name: "mutation.thirdparty.example.test", AdmissionReviewVersions: []string{"v1"},
			SideEffects: &none, FailurePolicy: &fail,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: []byte("third-party-ca")},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
				APIGroups:  []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"},
			}},
		}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create the third-party mutation configuration: %v", err)
	}
	path := "/convert"
	port := int32(443)
	_, err = cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "legacyobjects.legacy.example.test", Labels: map[string]string{"managed-by": "thirdparty"}},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "legacy.example.test", Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "legacyobjects", Singular: "legacyobject", Kind: "LegacyObject", ListKind: "LegacyObjectList"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{Name: "v1", Served: true, Storage: true, Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: boolPtr(true)}}},
				{Name: "v2", Served: true, Storage: false, Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: boolPtr(true)}}},
			},
			Conversion: &apiextensionsv1.CustomResourceConversion{
				Strategy: apiextensionsv1.WebhookConverter,
				Webhook: &apiextensionsv1.WebhookConversion{
					ConversionReviewVersions: []string{"v1"},
					ClientConfig: &apiextensionsv1.WebhookClientConfig{
						Service:  &apiextensionsv1.ServiceReference{Namespace: harness.Namespace, Name: "thirdparty", Path: &path, Port: &port},
						CABundle: []byte("third-party-ca"),
					},
				},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create the third-party conversion configuration: %v", err)
	}
}

func boolPtr(value bool) *bool { return &value }

// kosConfigurationCounts reports how many configurations of each class carry the
// KOS attribution, and how many conversion webhooks do.
func kosConfigurationCounts(t *testing.T, cluster *harness.Cluster) (validation, mutation, conversion int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	validations, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list validation configurations: %v", err)
	}
	for _, item := range validations.Items {
		if item.Labels["managed-by"] == "kosd" {
			validation++
		}
	}
	mutations, err := cluster.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list mutation configurations: %v", err)
	}
	for _, item := range mutations.Items {
		if item.Labels["managed-by"] == "kosd" {
			mutation++
		}
	}
	definitions, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list object definitions: %v", err)
	}
	for _, definition := range definitions.Items {
		if definition.Labels["managed-by"] == "kosd" && definition.Spec.Conversion != nil && definition.Spec.Conversion.Strategy == apiextensionsv1.WebhookConverter {
			conversion++
		}
	}
	return validation, mutation, conversion
}

// TestConfigurationScope__serves_third_party_definitions runs the case.
func TestConfigurationScope__serves_third_party_definitions(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	thirdPartyConfigurations(t, cluster)
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	beforeValidation, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, "third-party-validation", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the third-party validation configuration: %v", err)
	}
	beforeMutation, err := cluster.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(ctx, "third-party-mutation", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the third-party mutation configuration: %v", err)
	}
	beforeConversion, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, "legacyobjects.legacy.example.test", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the third-party conversion configuration: %v", err)
	}

	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
	})
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	cluster.CreateApplication(t, applicationName, definitionRef, harness.Namespace)
	if phase := cluster.SettleApplication(t, controller, applicationName, 15); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseReady)
	}
	cluster.WaitForReferenceGate(t, entryGroup, entryVersion, entryPlural, entryNamespace, "gate-canary", entry("gate-canary", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	}, "kosd"))
	basis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)

	validation, mutation, conversion := kosConfigurationCounts(t, cluster)
	if validation != 1 || mutation != 0 || conversion != 0 {
		t.Fatalf("KOS configurations = validation %d, mutation %d, conversion %d; want 1, 0, 0", validation, mutation, conversion)
	}
	configuration, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the KOS configuration: %v", err)
	}
	if len(configuration.Webhooks) != 1 || configuration.Webhooks[0].Rules[0].Resources[0] != entryPlural {
		t.Fatalf("KOS configuration webhooks = %+v, want one entry for the declared class", configuration.Webhooks)
	}
	if configuration.Webhooks[0].ObjectSelector == nil || configuration.Webhooks[0].ObjectSelector.MatchLabels["managed-by"] != "kosd" {
		t.Fatalf("KOS configuration selector = %+v, want the KOS attribution", configuration.Webhooks[0].ObjectSelector)
	}
	afterValidation, _ := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, "third-party-validation", metav1.GetOptions{})
	afterMutation, _ := cluster.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(ctx, "third-party-mutation", metav1.GetOptions{})
	afterConversion, _ := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, "legacyobjects.legacy.example.test", metav1.GetOptions{})
	if !reflect.DeepEqual(beforeValidation.Webhooks, afterValidation.Webhooks) ||
		!reflect.DeepEqual(beforeMutation.Webhooks, afterMutation.Webhooks) ||
		!reflect.DeepEqual(beforeConversion.Spec.Conversion, afterConversion.Spec.Conversion) {
		t.Fatal("install changed a third-party admission or conversion configuration")
	}

	// The declared class's other writes are not matched: a delete completes, a
	// write to the kernel classes and a write to a non-KOS same-group object
	// carry no basis and still succeed.
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("held", basis, "kosd"), nil); status != http.StatusAccepted {
		t.Fatalf("create a reference entry: status %d, body %v", status, body)
	}
	entries := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace)
	if err := entries.Delete(ctx, "held", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete a declared-class object: %v", err)
	}
	application := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", applicationName)
	labels := application.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels["checked"] = "yes"
	application.SetLabels(labels)
	if _, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Update(ctx, application, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("a kernel-class write was matched by the reference configuration: %v", err)
	}
	if _, err := entries.Create(ctx, &unstructured.Unstructured{Object: entry("foreign", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	}, "thirdparty")}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("a non-KOS same-group object was matched by the reference configuration: %v", err)
	}
	undeclared := entry("undeclared", map[string]any{"kind": "Application", "group": api.Group, "name": applicationName}, "kosd")
	undeclared["spec"] = map[string]any{"sameShape": map[string]any{"kind": "Application", "name": applicationName}}
	if _, err := entries.Create(ctx, &unstructured.Unstructured{Object: undeclared}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("an undeclared path was matched by the reference configuration: %v", err)
	}

	// The reference is established through the protected path while the gate is
	// up, so the object the removal below edits is a KOS object the target rule
	// really covers (C-99).
	basis = cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)
	seed := entry("removable", basis, "kosd")
	stored, err := entries.Create(ctx, &unstructured.Unstructured{Object: seed}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("establish the removable entry: %v", err)
	}
	// With the endpoint down, an introduction is refused and an update that
	// removes the reference from the same KOS object is not selected and still
	// succeeds.
	referenceGate.Stop()
	if _, err := entries.Create(ctx, &unstructured.Unstructured{Object: entry("introduced-down", basis, "kosd")}, metav1.CreateOptions{}); err == nil {
		t.Fatal("an introduction with the endpoint down was admitted")
	}
	removed := stored.DeepCopy()
	removed.Object["spec"] = map[string]any{}
	if _, err := entries.Update(ctx, removed, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("a KOS update removing the reference while the endpoint is down: %v", err)
	}
	reread, err := entries.Get(ctx, "removable", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the entry with the reference removed: %v", err)
	}
	if _, found, _ := unstructured.NestedMap(reread.Object, "spec", "applicationRef"); found {
		t.Fatalf("the removal did not store: %v", reread.Object["spec"])
	}
}
