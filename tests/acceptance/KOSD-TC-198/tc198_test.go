// Package kosdtc198 verifies KOSD-TC-198: the reference admission configuration
// is written only after the endpoint is ready and removed before the endpoint
// stops. KOS creates no mutating or conversion configuration, and the
// third-party ones present before the installation are untouched
// (KOSD-AC-88, KOSD-C-99, KOSD-C-100).
package kosdtc198

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/tests/acceptance/harness"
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
	gateCode        = "reference_gate_unavailable"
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

func entry(name string, basis map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"}},
		"spec": map[string]any{"applicationRef": basis},
	}
}

// thirdParty creates the three configurations the case preserves.
func thirdParty(t *testing.T, cluster *harness.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	none := admissionregistrationv1.SideEffectClassNone
	ignore := admissionregistrationv1.Ignore
	url := "https://thirdparty.example.test/hook"
	if _, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx, &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "third-party-validation", Labels: map[string]string{"managed-by": "thirdparty"}},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name: "validation.thirdparty.example.test", AdmissionReviewVersions: []string{"v1"},
			SideEffects: &none, FailurePolicy: &ignore,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: []byte("third-party-ca")},
			Rules: []admissionregistrationv1.RuleWithOperations{{Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
				APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}}},
		}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the third-party validation configuration: %v", err)
	}
	if _, err := cluster.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "third-party-mutation", Labels: map[string]string{"managed-by": "thirdparty"}},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name: "mutation.thirdparty.example.test", AdmissionReviewVersions: []string{"v1"},
			SideEffects: &none, FailurePolicy: &ignore,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: []byte("third-party-ca")},
			Rules: []admissionregistrationv1.RuleWithOperations{{Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
				APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"}}},
		}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the third-party mutation configuration: %v", err)
	}
	path := "/convert"
	port := int32(443)
	open := true
	if _, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "legacyobjects.legacy.example.test", Labels: map[string]string{"managed-by": "thirdparty"}},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "legacy.example.test", Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "legacyobjects", Singular: "legacyobject", Kind: "LegacyObject", ListKind: "LegacyObjectList"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{Name: "v1", Served: true, Storage: true, Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: &open}}},
				{Name: "v2", Served: true, Storage: false, Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: &open}}},
			},
			Conversion: &apiextensionsv1.CustomResourceConversion{Strategy: apiextensionsv1.WebhookConverter, Webhook: &apiextensionsv1.WebhookConversion{
				ConversionReviewVersions: []string{"v1"},
				ClientConfig:             &apiextensionsv1.WebhookClientConfig{Service: &apiextensionsv1.ServiceReference{Namespace: harness.Namespace, Name: "thirdparty", Path: &path, Port: &port}, CABundle: []byte("third-party-ca")},
			}},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the third-party conversion configuration: %v", err)
	}
}

// configPresent reports whether KOS's configuration exists.
func configPresent(t *testing.T, cluster *harness.Cluster) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	_, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read the reference configuration: %v", err)
	}
	return true
}

// TestTC198TheDeploymentOrder runs the case.
func TestTC198TheDeploymentOrder(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	thirdParty(t, cluster)
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	beforeValidation, err := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, "third-party-validation", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the third-party validation configuration: %v", err)
	}
	beforeConversion, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, "legacyobjects.legacy.example.test", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the third-party conversion configuration: %v", err)
	}

	// The installation runs before the endpoint serves: no configuration is
	// written.
	artifacts := extension.MemoryArtifacts{}
	installed := cluster.InstallPackage(t, "desktop", declaration(), artifacts)
	if configPresent(t, cluster) {
		t.Fatal("an installation without an endpoint wrote an admission configuration")
	}
	referenceGate := cluster.StartReferenceGate(t)
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
	})
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	cluster.CreateApplication(t, applicationName, definitionRef, harness.Namespace)
	if phase := cluster.SettleApplication(t, controller, applicationName, 6); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseReady)
	}
	basis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)
	status, body := gateway.Call(t, http.MethodPost, entryPath, entry("before-ready", basis), nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("an introduction before the configuration exists: status %d, body %v, want 503", status, body)
	}
	if failure, _ := body["error"].(map[string]any); failure["code"] != gateCode {
		t.Fatalf("error = %v, want %q", body["error"], gateCode)
	}

	// The ready endpoint makes the next install pass write the configuration.
	referenceGate.Use(cluster.ExtensionState(t, artifacts).Registry())
	if !configPresent(t, cluster) {
		t.Fatal("a ready endpoint did not produce an admission configuration")
	}
	if status, body := gateway.Call(t, http.MethodPost, entryPath, entry("after-ready", basis), nil); status != http.StatusAccepted {
		t.Fatalf("an introduction after the configuration appeared: status %d, body %v", status, body)
	}

	// Withdrawing the class removes the configuration while the endpoint still
	// serves, so there is no window where the configuration points at a stopped
	// endpoint.
	cluster.DeleteComponent(t, "desktop")
	cluster.ExtensionState(t, artifacts)
	if configPresent(t, cluster) {
		t.Fatal("the configuration outlived the served class")
	}
	if !referenceGate.Service.Available() {
		t.Fatal("the endpoint stopped before the configuration was removed")
	}
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("after-removal", basis), nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("an introduction after the configuration was removed: status %d, body %v", status, body)
	}

	// KOS created no mutating or conversion configuration, and the third-party
	// ones are untouched.
	afterValidation, _ := cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, "third-party-validation", metav1.GetOptions{})
	afterConversion, _ := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, "legacyobjects.legacy.example.test", metav1.GetOptions{})
	if !reflect.DeepEqual(beforeValidation.Webhooks, afterValidation.Webhooks) ||
		!reflect.DeepEqual(beforeConversion.Spec.Conversion, afterConversion.Spec.Conversion) {
		t.Fatal("the installation changed a third-party configuration")
	}
	mutations, err := cluster.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list mutation configurations: %v", err)
	}
	for _, item := range mutations.Items {
		if item.Labels["managed-by"] == "kosd" {
			t.Fatalf("KOS created a mutation configuration: %s", item.Name)
		}
	}
	definitions, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list object definitions: %v", err)
	}
	for _, definition := range definitions.Items {
		if definition.Labels["managed-by"] == "kosd" && definition.Spec.Conversion != nil && definition.Spec.Conversion.Strategy == apiextensionsv1.WebhookConverter {
			t.Fatalf("KOS created a conversion configuration: %s", definition.Name)
		}
	}
}
