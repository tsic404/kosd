package extension

import (
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/reference"
)

// referenceClasses is one served class that declares a reference, so rendering
// produces a webhook entry.
func referenceClasses() []reference.Class {
	return []reference.Class{{
		Group: "desktop.example.test", Kind: "DesktopEntry", Versions: []string{"v1"},
		Resource: "desktopentries", Namespaced: true,
		References: []reference.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
	}}
}

// convertReferenceConfiguration renders the configuration for endpoint and
// converts it into the typed object the installer writes.
func convertReferenceConfiguration(t *testing.T, endpoint reference.WebhookEndpoint) *admissionregistrationv1.ValidatingWebhookConfiguration {
	t.Helper()
	document, err := reference.WebhookConfiguration(referenceClasses(), endpoint)
	if err != nil {
		t.Fatalf("render the reference admission configuration: %v", err)
	}
	configuration, err := webhookConfigurationOf(document)
	if err != nil {
		t.Fatalf("convert the reference admission configuration: %v", err)
	}
	if len(configuration.Webhooks) != 1 {
		t.Fatalf("webhooks = %d, want one entry for the declared class", len(configuration.Webhooks))
	}
	return configuration
}

// TestWebhookConfigurationOfKeepsTheServiceEndpoint pins KOSD-C-99 and
// KOSD-C-100 for the cluster deployment: the rendered endpoint is a Service
// reference, and the API server refuses an entry with neither url nor service,
// so the conversion must carry every Service field.
func TestWebhookConfigurationOfKeepsTheServiceEndpoint(t *testing.T) {
	path := reference.WebhookPath + "/token"
	configuration := convertReferenceConfiguration(t, reference.WebhookEndpoint{
		Service:  &reference.WebhookService{Namespace: "kos-system", Name: "kos-control-plane", Port: 9443, Path: path},
		CABundle: []byte("test-ca"),
	})

	webhook := configuration.Webhooks[0]
	if webhook.ClientConfig.URL != nil {
		t.Fatalf("url = %q, want no url for a Service endpoint", *webhook.ClientConfig.URL)
	}
	service := webhook.ClientConfig.Service
	if service == nil {
		t.Fatalf("the conversion dropped the Service reference, so the API server rejects the configuration")
	}
	if service.Namespace != "kos-system" || service.Name != "kos-control-plane" || service.Path == nil || *service.Path != path {
		t.Fatalf("service = %+v, want kos-system/kos-control-plane%s", service, path)
	}
	if service.Port == nil || *service.Port != 9443 {
		t.Fatalf("service port = %v, want 9443", service.Port)
	}
	if string(webhook.ClientConfig.CABundle) != "test-ca" {
		t.Fatalf("caBundle = %q, want the rendered bundle", webhook.ClientConfig.CABundle)
	}
	if len(webhook.Rules) != 1 || len(webhook.Rules[0].APIGroups) != 1 || webhook.Rules[0].APIGroups[0] != "desktop.example.test" ||
		len(webhook.Rules[0].Resources) != 1 || webhook.Rules[0].Resources[0] != "desktopentries" {
		t.Fatalf("rules = %+v, want the declared class", webhook.Rules)
	}
}

// TestWebhookConfigurationOfKeepsTheURLEndpoint pins the other endpoint form:
// an address outside the cluster is carried as the url, with no Service
// reference beside it.
func TestWebhookConfigurationOfKeepsTheURLEndpoint(t *testing.T) {
	url := "https://gate.example.test" + reference.WebhookPath + "/token"
	configuration := convertReferenceConfiguration(t, reference.WebhookEndpoint{
		URL:      url,
		CABundle: []byte("test-ca"),
	})

	webhook := configuration.Webhooks[0]
	if webhook.ClientConfig.Service != nil {
		t.Fatalf("service = %+v, want none for a URL endpoint", webhook.ClientConfig.Service)
	}
	if webhook.ClientConfig.URL == nil || *webhook.ClientConfig.URL != url {
		t.Fatalf("url = %v, want %q", webhook.ClientConfig.URL, url)
	}
}
