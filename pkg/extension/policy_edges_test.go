package extension

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// referenceRegistry builds the served projection of one class that declares a
// reference to the kernel's Application.
func referenceRegistry(t *testing.T, class ObjectClass) *Registry {
	t.Helper()
	declaration := Declaration{
		Identifier: "demo.desktop", Version: "1.0.0", APIGroup: class.Group,
		Contributions: Contributions{ObjectClasses: []ObjectClass{class}},
	}
	assessment := Evaluate([]Request{packageRequest(t, "desktop", declaration, time.Now())})
	result := assessment.Components[0]
	if result.Phase != PhaseReady || len(result.Contributions.ObjectClasses) != 1 {
		t.Fatalf("declaration did not load: %+v", result)
	}
	return assessment.Registry
}

// desktopClass is one class declaring a reference to the Application kind.
func desktopClass() ObjectClass {
	return ObjectClass{
		Group: "desktop.example.test", Kind: "DesktopEntry", Resource: "desktopentries",
		Versions: []string{"v1"}, Namespaced: true,
		References: []Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
	}
}

// desktopListKinds lets the fake cluster list the declared class.
func desktopListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"}: "DesktopEntryList",
	}
}

// KOSD-TC-111 / KOSD-C-19: the referrer list follows only the declared reference paths and
// names the objects that still point at the target.
func TestReferrers__lists_the_objects_that_declare_the_target(t *testing.T) {
	registry := referenceRegistry(t, desktopClass())
	value := func(name, namespace string) map[string]any {
		return map[string]any{
			"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
			"kind":       "Application", "name": name, "namespace": namespace,
		}
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), desktopListKinds(),
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
			"metadata": map[string]any{"name": "shop", "namespace": "apps"},
			"spec":     map[string]any{"applicationRef": value("shop", "apps")},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
			"metadata": map[string]any{"name": "other", "namespace": "apps"},
			"spec":     map[string]any{"applicationRef": value("other", "apps")},
		}},
	)
	target := write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Namespace: "apps", Name: "shop"}
	referrers, err := Referrers(context.Background(), client, registry, target)
	if err != nil {
		t.Fatalf("referrers: %v", err)
	}
	want := []v1beta1.ObjectRef{{
		Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Namespace: "apps", Name: "shop",
	}}
	if !reflect.DeepEqual(referrers, want) {
		t.Fatalf("referrers = %+v, want %+v", referrers, want)
	}
	if referrers, err := Referrers(context.Background(), client, registry, write.Ref{
		Group: api.Group, Kind: "Application", Namespace: "apps", Name: "gone",
	}); err != nil || len(referrers) != 0 {
		t.Fatalf("referrers of a missing target = %+v (err %v)", referrers, err)
	}
	if referrers, err := Referrers(context.Background(), nil, registry, target); err != nil || referrers != nil {
		t.Fatalf("referrers without a client = %+v (err %v)", referrers, err)
	}
	if referrers, err := Referrers(context.Background(), client, nil, target); err != nil || referrers != nil {
		t.Fatalf("referrers without a registry = %+v (err %v)", referrers, err)
	}
	if referrers, err := (ReferenceGate{}).Referrers(context.Background(), target); err != nil || referrers != nil {
		t.Fatalf("empty reference gate = %+v (err %v)", referrers, err)
	}
}

// KOSD-TC-111 / KOSD-C-97 / KOSD-C-99: publishing writes the managed admission
// configuration, keeps it idempotent, and withdraws only what this kernel
// wrote.
func TestInstallerPublishReferenceWebhook__writes_and_withdraws_only_its_own_configuration(t *testing.T) {
	ctx := context.Background()
	admission := fake.NewSimpleClientset()
	installer := &Installer{
		Admission: admission,
		Webhook:   &reference.WebhookEndpoint{URL: "https://gate.example.test" + reference.WebhookPath, CABundle: []byte("test-ca")},
	}
	registry := referenceRegistry(t, desktopClass())
	if err := installer.PublishReferenceWebhook(ctx, registry); err != nil {
		t.Fatalf("publish: %v", err)
	}
	configuration, err := admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().
		Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the published configuration: %v", err)
	}
	if configuration.Labels[markers.ManagedBy] != write.ManagedByValue {
		t.Fatalf("labels = %v, want the managed-by marker", configuration.Labels)
	}
	if len(configuration.Webhooks) != 1 {
		t.Fatalf("webhooks = %+v, want one for the declared class", configuration.Webhooks)
	}
	if configuration.Webhooks[0].ClientConfig.URL == nil ||
		*configuration.Webhooks[0].ClientConfig.URL != installer.Webhook.URL {
		t.Fatalf("webhook endpoint = %+v, want the served URL", configuration.Webhooks[0].ClientConfig)
	}
	// A second publish updates the same object instead of failing on a create.
	if err := installer.PublishReferenceWebhook(ctx, registry); err != nil {
		t.Fatalf("republish: %v", err)
	}

	// A class whose declaration is withdrawn drops the configuration.
	empty := &Registry{}
	if err := installer.PublishReferenceWebhook(ctx, empty); err != nil {
		t.Fatalf("publish without a referenced class: %v", err)
	}
	if _, err := admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().
		Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{}); err == nil {
		t.Fatal("the configuration survived the withdrawal of its only class")
	}

	// A configuration another writer owns is reported, never taken over or
	// deleted.
	foreign := &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: reference.WebhookConfigurationName},
	}
	admission = fake.NewSimpleClientset(foreign)
	installer.Admission = admission
	if err := installer.PublishReferenceWebhook(ctx, registry); err == nil ||
		!strings.Contains(err.Error(), "not managed by KOS") {
		t.Fatalf("publish over a foreign configuration = %v, want the ownership reported", err)
	}
	if err := installer.WithdrawReferenceWebhook(ctx); err != nil {
		t.Fatalf("withdraw over a foreign configuration: %v", err)
	}
	if _, err := admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().
		Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{}); err != nil {
		t.Fatalf("the foreign configuration was deleted: %v", err)
	}

	// Publishing with a registry but no served class leaves nothing behind,
	// and a withdraw without an admission client is a no-op.
	admission = fake.NewSimpleClientset()
	noReferences := referenceRegistry(t, ObjectClass{
		Group: "plain.example.test", Kind: "Plain", Resource: "plains",
		Versions: []string{"v1"}, Namespaced: true,
	})
	installer.Admission = admission
	if err := installer.PublishReferenceWebhook(ctx, noReferences); err != nil {
		t.Fatalf("publish without references: %v", err)
	}
	if _, err := admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().
		Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{}); err == nil {
		t.Fatal("a class without references wrote an admission configuration")
	}
	if err := (&Installer{}).WithdrawReferenceWebhook(ctx); err != nil {
		t.Fatalf("withdraw without an admission client: %v", err)
	}
	if err := installer.PublishReferenceWebhook(ctx, nil); err != nil {
		t.Fatalf("publish without a registry: %v", err)
	}
}
