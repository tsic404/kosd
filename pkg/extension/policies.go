package extension

import (
	"context"
	"encoding/base64"
	"fmt"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// PublishReferenceWebhook writes the admission configuration after the served
// classes are projected, so the process can resolve every class the
// configuration points at before the running kernel calls it (C-99).
func (i *Installer) PublishReferenceWebhook(ctx context.Context, registry *Registry) error {
	return i.reconcileReferenceWebhook(ctx, registry)
}

// WithdrawReferenceWebhook removes the configuration this installation wrote,
// before the process stops serving the endpoint it names (C-99).
func (i *Installer) WithdrawReferenceWebhook(ctx context.Context) error {
	if i.Admission == nil || i.Webhook == nil {
		return nil
	}
	return i.dropReferenceWebhook(ctx)
}

// reconcileReferenceWebhook keeps the one admission configuration KOS owns in
// step with the served classes (C-99): every class that declares references
// gets its webhook entry, and a class whose declaration is withdrawn leaves the
// configuration. Without a served class the configuration is removed, so a
// stopped gate does not keep denying writes (C-98, C-100).
func (i *Installer) reconcileReferenceWebhook(ctx context.Context, registry *Registry) error {
	if i.Admission == nil || i.Webhook == nil || registry == nil {
		return nil
	}
	classes := make([]reference.Class, 0)
	for _, class := range registry.ObjectClasses() {
		if len(class.References) == 0 {
			continue
		}
		classes = append(classes, reference.Class{
			Group:      class.Group,
			Kind:       class.Kind,
			Versions:   class.Versions,
			Resource:   class.Resource,
			Namespaced: class.Namespaced,
			References: referenceDeclarations(class.References),
		})
	}
	document, err := reference.WebhookConfiguration(classes, *i.Webhook)
	if err != nil {
		return fmt.Errorf("render the reference admission configuration: %w", err)
	}
	if document == nil {
		return i.dropReferenceWebhook(ctx)
	}
	configuration, err := webhookConfigurationOf(document)
	if err != nil {
		return err
	}
	stored, err := i.Admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, configuration.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = i.Admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx, configuration, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if stored.Labels[markers.ManagedBy] != write.ManagedByValue {
		// The name is KOS's, but the object is not: a third-party configuration
		// that happens to use it stays untouched, and the gate reports the
		// class unavailable instead of being taken over (C-99, AC-88).
		return fmt.Errorf("the validating webhook configuration %s is not managed by KOS", configuration.Name)
	}
	configuration.ResourceVersion = stored.ResourceVersion
	_, err = i.Admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().Update(ctx, configuration, metav1.UpdateOptions{})
	return err
}

// webhookConfigurationOf converts the rendered object into the typed
// configuration the client writes. The conversion is explicit because the CA
// bundle travels as a base64 string in the rendered document and as bytes in
// the typed object.
func webhookConfigurationOf(document *unstructured.Unstructured) (*admissionregistrationv1.ValidatingWebhookConfiguration, error) {
	configuration := &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: document.GetName(), Labels: document.GetLabels()},
	}
	webhooks, _, _ := unstructured.NestedSlice(document.Object, "webhooks")
	for _, raw := range webhooks {
		entry, _ := raw.(map[string]any)
		if entry == nil {
			continue
		}
		webhook := admissionregistrationv1.ValidatingWebhook{}
		webhook.Name, _, _ = unstructured.NestedString(entry, "name")
		if versions, _, _ := unstructured.NestedStringSlice(entry, "admissionReviewVersions"); len(versions) > 0 {
			for _, version := range versions {
				webhook.AdmissionReviewVersions = append(webhook.AdmissionReviewVersions, version)
			}
		}
		if sideEffects, _, _ := unstructured.NestedString(entry, "sideEffects"); sideEffects != "" {
			effect := admissionregistrationv1.SideEffectClass(sideEffects)
			webhook.SideEffects = &effect
		}
		if policy, _, _ := unstructured.NestedString(entry, "failurePolicy"); policy != "" {
			failure := admissionregistrationv1.FailurePolicyType(policy)
			webhook.FailurePolicy = &failure
		}
		if timeout, found, _ := unstructured.NestedInt64(entry, "timeoutSeconds"); found {
			seconds := int32(timeout)
			webhook.TimeoutSeconds = &seconds
		}
		if url, _, _ := unstructured.NestedString(entry, "clientConfig", "url"); url != "" {
			webhook.ClientConfig.URL = &url
		}
		// A cluster deployment names the endpoint by Service reference, and
		// the API server refuses a webhook with neither url nor service: the
		// dropped reference left every publish invalid (C-99, C-100).
		if service, found, _ := unstructured.NestedMap(entry, "clientConfig", "service"); found {
			converted := &admissionregistrationv1.ServiceReference{}
			converted.Namespace, _, _ = unstructured.NestedString(service, "namespace")
			converted.Name, _, _ = unstructured.NestedString(service, "name")
			if path, found, _ := unstructured.NestedString(service, "path"); found {
				converted.Path = &path
			}
			if port, found, _ := unstructured.NestedInt64(service, "port"); found {
				value := int32(port)
				converted.Port = &value
			}
			webhook.ClientConfig.Service = converted
		}
		if encoded, _, _ := unstructured.NestedString(entry, "clientConfig", "caBundle"); encoded != "" {
			bundle, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return nil, fmt.Errorf("decode the reference webhook CA bundle: %w", err)
			}
			webhook.ClientConfig.CABundle = bundle
		}
		rules, _, _ := unstructured.NestedSlice(entry, "rules")
		for _, rawRule := range rules {
			rule, _ := rawRule.(map[string]any)
			if rule == nil {
				continue
			}
			converted := admissionregistrationv1.RuleWithOperations{}
			operations, _, _ := unstructured.NestedStringSlice(rule, "operations")
			for _, operation := range operations {
				converted.Operations = append(converted.Operations, admissionregistrationv1.OperationType(operation))
			}
			converted.APIGroups, _, _ = unstructured.NestedStringSlice(rule, "apiGroups")
			converted.APIVersions, _, _ = unstructured.NestedStringSlice(rule, "apiVersions")
			converted.Resources, _, _ = unstructured.NestedStringSlice(rule, "resources")
			if scope, _, _ := unstructured.NestedString(rule, "scope"); scope != "" {
				parsed := admissionregistrationv1.ScopeType(scope)
				converted.Scope = &parsed
			}
			webhook.Rules = append(webhook.Rules, converted)
		}
		conditions, _, _ := unstructured.NestedSlice(entry, "matchConditions")
		for _, rawCondition := range conditions {
			condition, _ := rawCondition.(map[string]any)
			if condition == nil {
				continue
			}
			converted := admissionregistrationv1.MatchCondition{}
			converted.Name, _, _ = unstructured.NestedString(condition, "name")
			converted.Expression, _, _ = unstructured.NestedString(condition, "expression")
			webhook.MatchConditions = append(webhook.MatchConditions, converted)
		}
		if labels, found, _ := unstructured.NestedStringMap(entry, "objectSelector", "matchLabels"); found {
			webhook.ObjectSelector = &metav1.LabelSelector{MatchLabels: labels}
		}
		configuration.Webhooks = append(configuration.Webhooks, webhook)
	}
	return configuration, nil
}

// dropReferenceWebhook removes the configuration this installation wrote. Only
// an object carrying the managed-by marker and the reference name is a
// candidate; an unrelated configuration is never touched (C-99).
func (i *Installer) dropReferenceWebhook(ctx context.Context) error {
	stored, err := i.Admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if stored.Labels[markers.ManagedBy] != write.ManagedByValue {
		return nil
	}
	err = i.Admission.AdmissionregistrationV1().ValidatingWebhookConfigurations().Delete(ctx, stored.Name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
