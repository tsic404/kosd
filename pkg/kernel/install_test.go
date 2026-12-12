package kernel

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	admissionregistrationclient "k8s.io/client-go/kubernetes/typed/admissionregistration/v1"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// contextHonouringKube makes the admission client fail on a cancelled context
// the way a real API call does. The fake tracker ignores the context, so a
// publish that inherited a cancelled one would otherwise look successful.
type contextHonouringKube struct {
	kubernetes.Interface
	configurations admissionregistrationclient.ValidatingWebhookConfigurationInterface
}

// AdmissionregistrationV1 returns the group interface with the context check.
func (k contextHonouringKube) AdmissionregistrationV1() admissionregistrationclient.AdmissionregistrationV1Interface {
	return contextHonouringAdmission{k.Interface.AdmissionregistrationV1(), k.configurations}
}

// contextHonouringAdmission serves the one wrapped collection.
type contextHonouringAdmission struct {
	admissionregistrationclient.AdmissionregistrationV1Interface
	configurations admissionregistrationclient.ValidatingWebhookConfigurationInterface
}

// ValidatingWebhookConfigurations returns the context-checking collection.
func (a contextHonouringAdmission) ValidatingWebhookConfigurations() admissionregistrationclient.ValidatingWebhookConfigurationInterface {
	return a.configurations
}

// contextHonouringConfigurations refuses every call a cancelled context would
// fail before reaching the API server.
type contextHonouringConfigurations struct {
	admissionregistrationclient.ValidatingWebhookConfigurationInterface
}

// Get returns the context's own error first.
func (c contextHonouringConfigurations) Get(ctx context.Context, name string, options metav1.GetOptions) (*admissionregistrationv1.ValidatingWebhookConfiguration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.ValidatingWebhookConfigurationInterface.Get(ctx, name, options)
}

// Create returns the context's own error first.
func (c contextHonouringConfigurations) Create(ctx context.Context, configuration *admissionregistrationv1.ValidatingWebhookConfiguration, options metav1.CreateOptions) (*admissionregistrationv1.ValidatingWebhookConfiguration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.ValidatingWebhookConfigurationInterface.Create(ctx, configuration, options)
}

// Update returns the context's own error first.
func (c contextHonouringConfigurations) Update(ctx context.Context, configuration *admissionregistrationv1.ValidatingWebhookConfiguration, options metav1.UpdateOptions) (*admissionregistrationv1.ValidatingWebhookConfiguration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.ValidatingWebhookConfigurationInterface.Update(ctx, configuration, options)
}

// installApplyReactor lets the fake tracker take an apply patch the way the
// API server does for these fixtures: an applied top-level field replaces the
// stored one. The fake's own apply cannot read an apply patch of an
// unstructured object, so a pass that writes status would fail for a reason
// this case does not exercise.
func installApplyReactor(client *dynamicfake.FakeDynamicClient, gvr schema.GroupVersionResource) {
	client.PrependReactor("patch", gvr.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &applied.Object); err != nil {
			return true, nil, err
		}
		stored, err := client.Tracker().Get(gvr, patch.GetNamespace(), patch.GetName())
		if apierrors.IsNotFound(err) && patch.GetSubresource() == "" {
			created := applied.DeepCopy()
			created.SetName(patch.GetName())
			if err := client.Tracker().Create(gvr, created, patch.GetNamespace()); err != nil {
				return true, nil, err
			}
			return true, created.DeepCopy(), nil
		}
		if err != nil {
			return true, nil, err
		}
		existing, ok := stored.(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		merged := existing.DeepCopy()
		if patch.GetSubresource() == "status" {
			status, found, err := unstructured.NestedMap(applied.Object, "status")
			if err != nil {
				return true, nil, err
			}
			if found {
				if err := unstructured.SetNestedMap(merged.Object, status, "status"); err != nil {
					return true, nil, err
				}
			}
		} else {
			// The API server keeps the attribution marker a manager does not
			// repeat (write.keepsAttribution), which the fake has no managed
			// fields to model: merge the labels the patch names so a record the
			// kernel created stays writable, as it does against a real server.
			if labels := applied.GetLabels(); len(labels) > 0 {
				mergedLabels := merged.GetLabels()
				if mergedLabels == nil {
					mergedLabels = map[string]string{}
				}
				for key, value := range labels {
					mergedLabels[key] = value
				}
				merged.SetLabels(mergedLabels)
			}
			spec, found, err := unstructured.NestedMap(applied.Object, "spec")
			if err != nil {
				return true, nil, err
			}
			if found {
				if err := unstructured.SetNestedMap(merged.Object, spec, "spec"); err != nil {
					return true, nil, err
				}
			}
		}
		if err := client.Tracker().Update(gvr, merged, patch.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, merged.DeepCopy(), nil
	})
}

// TestInstallPassPublishesTheReferenceConfigurationAfterThePassEnds pins
// KOSD-C-99: the configuration is written after the pass that produced it. The
// pass context is cancelled as soon as Install returns, so the publish must get
// a live context of its own instead of inheriting the cancelled one.
func TestInstallPassPublishesTheReferenceConfigurationAfterThePassEnds(t *testing.T) {
	classResource := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}
	providerResource := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}
	resources := map[schema.GroupKind]string{
		{Group: api.Group, Kind: "SystemComponent"}: "systemcomponents",
		{Group: api.Group, Kind: "Endpoint"}:        "endpoints",
		{Group: api.Group, Kind: "Provider"}:        "providers",
	}

	declaration := extension.Declaration{
		Identifier: "desktop.example", Version: "1.0.0", APIGroup: "desktop.example.test",
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: "desktop.example.test", Kind: "DesktopEntry", Resource: "desktopentries",
				Versions: []string{"v1"}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
		},
	}
	content, digest, err := extension.Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	artifacts := extension.MemoryArtifacts{"test://desktop": content}
	component := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":   "desktop",
			"uid":    "desktop-uid",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec": map[string]any{"package": map[string]any{"reference": "test://desktop", "digest": digest}},
	}}
	cluster := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			classResource:    "SystemComponentList",
			providerResource: "ProviderList",
			endpointResource: "EndpointList",
			{Group: "", Version: "v1", Resource: "configmaps"}: "ConfigMapList",
		}, component)
	installApplyReactor(cluster, classResource)
	installApplyReactor(cluster, providerResource)
	installApplyReactor(cluster, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"})
	kubeClient := kubefake.NewSimpleClientset()
	admission := contextHonouringKube{
		Interface:      kubeClient,
		configurations: contextHonouringConfigurations{kubeClient.AdmissionregistrationV1().ValidatingWebhookConfigurations()},
	}
	webhook := &reference.WebhookEndpoint{URL: "https://kos-control-plane.kos.svc:8443", CABundle: []byte("test-ca")}
	writer := &write.Writer{Dynamic: cluster, Resources: resources}
	loops := &kernelLoops{config: loopConfig{
		Dynamic:    cluster,
		Resources:  resources,
		Writer:     writer,
		Projection: NewProjection(),
		Kube:       admission,
		Webhook:    webhook,
		Logger:     slog.New(slog.DiscardHandler),
	}}
	installer := &extension.Installer{
		Dynamic:   cluster,
		Resources: resources,
		Artifacts: artifacts,
		Status:    writer,
		Admission: admission,
		Webhook:   webhook,
		Log:       loops.config.Logger,
	}

	loops.installPass(context.Background(), installer)

	ctx := context.Background()
	stored, err := kubeClient.AdmissionregistrationV1().ValidatingWebhookConfigurations().
		Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the install pass published no reference admission configuration: %v", err)
	}
	if len(stored.Webhooks) != 1 {
		t.Fatalf("the configuration carries %d webhook entries, want one per declared class", len(stored.Webhooks))
	}
	rule := stored.Webhooks[0].Rules
	if len(rule) != 1 || len(rule[0].APIGroups) != 1 || rule[0].APIGroups[0] != "desktop.example.test" ||
		len(rule[0].Resources) != 1 || rule[0].Resources[0] != "desktopentries" {
		t.Fatalf("the published rule = %+v, want the desktopentries class", rule)
	}
}
