package extension

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

func providerGVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{
		Group:    api.Group,
		Version:  v1beta1.GroupVersion.Version,
		Resource: "providers",
	}
}

func providerGK() schema.GroupKind {
	return schema.GroupKind{Group: api.Group, Kind: "Provider"}
}

func newProvider(name, ownerUID, componentRef string, spec map[string]any, labels map[string]string) *unstructured.Unstructured {
	mergedLabels := map[string]any{}
	for key, value := range labels {
		mergedLabels[key] = value
	}
	if ownerUID != "" {
		mergedLabels[markers.OwnerUID] = ownerUID
	}
	mergedSpec := map[string]any{}
	for key, value := range spec {
		mergedSpec[key] = value
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Provider",
		"metadata": map[string]any{
			"name":   name,
			"labels": mergedLabels,
		},
		"spec": mergedSpec,
	}}
	if componentRef != "" {
		if err := unstructured.SetNestedField(object.Object, componentRef, "spec", "componentRef"); err != nil {
			panic(err)
		}
	}
	return object
}

// installProviderApplyReactor models the server-side apply shape the component
// registry uses for Provider.spec: the applied spec replaces the managed spec
// fields, while labels not carried by the apply are preserved.
func installProviderApplyReactor(client *dynamicfake.FakeDynamicClient) {
	gvr := providerGVR()
	client.PrependReactor("patch", "providers", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patchAction, ok := action.(clienttesting.PatchAction)
		if !ok || patchAction.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patchAction.GetPatch(), &applied.Object); err != nil {
			return true, nil, err
		}
		existingObj, err := client.Tracker().Get(gvr, patchAction.GetNamespace(), patchAction.GetName())
		if err != nil {
			return true, nil, err
		}
		existing, ok := existingObj.(*unstructured.Unstructured)
		if !ok {
			return true, nil, nil
		}
		merged := existing.DeepCopy()
		if labels := applied.GetLabels(); len(labels) > 0 {
			mergedLabels := merged.GetLabels()
			for key, value := range labels {
				mergedLabels[key] = value
			}
			merged.SetLabels(mergedLabels)
		}
		if appliedSpec, found, err := unstructured.NestedMap(applied.Object, "spec"); err == nil && found {
			if err := unstructured.SetNestedMap(merged.Object, appliedSpec, "spec"); err != nil {
				return true, nil, err
			}
		}
		if err := client.Tracker().Update(gvr, merged, patchAction.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, merged.DeepCopy(), nil
	})
}

func newClearRegistrationWriter(client *dynamicfake.FakeDynamicClient) *write.Writer {
	return &write.Writer{
		Dynamic: client,
		Resources: map[schema.GroupKind]string{
			providerGK(): "providers",
		},
	}
}

func TestClearRegistrationSkipsProviderOwnedByAnotherComponent(t *testing.T) {
	t.Parallel()

	provider := newProvider(
		"uninstalled-component",
		"uid-other-component",
		"other-component",
		map[string]any{
			"version":        "1.2.3",
			"storageClasses": []any{"fast"},
			"capabilities": []any{
				map[string]any{"name": "block", "version": "v1"},
			},
			"selfReported": []any{
				map[string]any{"case": "storage-basic", "result": "pass"},
			},
		},
		map[string]string{
			markers.ManagedBy: write.ManagedByValue,
			"example.test/k":  "keep",
		},
	)

	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		scheme,
		map[schema.GroupVersionResource]string{providerGVR(): "ProviderList"},
		provider.DeepCopy(),
	)
	installProviderApplyReactor(client)
	writer := newClearRegistrationWriter(client)

	err := clearRegistration(context.Background(), client, map[schema.GroupKind]string{
		providerGK(): "providers",
	}, writer, "uninstalled-component", types.UID("uid-uninstalled-component"))
	if err != nil {
		t.Fatalf("clearRegistration: %v", err)
	}

	got, err := client.Resource(providerGVR()).Get(context.Background(), "uninstalled-component", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get provider: %v", err)
	}

	wantLabels := map[string]string{
		markers.ManagedBy: write.ManagedByValue,
		markers.OwnerUID:  "uid-other-component",
		"example.test/k":  "keep",
	}
	if !reflect.DeepEqual(got.GetLabels(), wantLabels) {
		t.Fatalf("labels changed for provider owned by another component:\n got: %#v\nwant: %#v", got.GetLabels(), wantLabels)
	}

	spec, found, err := unstructured.NestedMap(got.Object, "spec")
	if err != nil || !found {
		t.Fatalf("spec missing after clearRegistration: found=%v err=%v", found, err)
	}
	wantSpec := map[string]any{
		"componentRef":   "other-component",
		"version":        "1.2.3",
		"storageClasses": []any{"fast"},
		"capabilities": []any{
			map[string]any{"name": "block", "version": "v1"},
		},
		"selfReported": []any{
			map[string]any{"case": "storage-basic", "result": "pass"},
		},
	}
	if !reflect.DeepEqual(spec, wantSpec) {
		t.Fatalf("spec changed for provider owned by another component:\n got: %#v\nwant: %#v", spec, wantSpec)
	}
}

func TestClearRegistrationClearsOwnedProvider(t *testing.T) {
	t.Parallel()

	provider := newProvider(
		"storage",
		"uid-owned-component",
		"storage",
		map[string]any{
			"version":        "1.2.3",
			"storageClasses": []any{"fast"},
			"capabilities": []any{
				map[string]any{"name": "block", "version": "v1"},
			},
			"selfReported": []any{
				map[string]any{"case": "storage-basic", "result": "pass"},
			},
		},
		map[string]string{
			markers.ManagedBy: write.ManagedByValue,
			"example.test/k":  "keep",
		},
	)

	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		scheme,
		map[schema.GroupVersionResource]string{providerGVR(): "ProviderList"},
		provider.DeepCopy(),
	)
	installProviderApplyReactor(client)
	writer := newClearRegistrationWriter(client)

	err := clearRegistration(context.Background(), client, map[schema.GroupKind]string{
		providerGK(): "providers",
	}, writer, "storage", types.UID("uid-owned-component"))
	if err != nil {
		t.Fatalf("clearRegistration: %v", err)
	}

	got, err := client.Resource(providerGVR()).Get(context.Background(), "storage", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get provider: %v", err)
	}

	wantLabels := map[string]string{
		markers.ManagedBy: write.ManagedByValue,
		markers.OwnerUID:  "uid-owned-component",
		"example.test/k":  "keep",
	}
	if !reflect.DeepEqual(got.GetLabels(), wantLabels) {
		t.Fatalf("labels changed for owned provider:\n got: %#v\nwant: %#v", got.GetLabels(), wantLabels)
	}

	spec, found, err := unstructured.NestedMap(got.Object, "spec")
	if err != nil || !found {
		t.Fatalf("spec missing after clearRegistration: found=%v err=%v", found, err)
	}
	wantSpec := map[string]any{
		"componentRef": "",
	}
	if !reflect.DeepEqual(spec, wantSpec) {
		t.Fatalf("spec not cleared for owned provider:\n got: %#v\nwant: %#v", spec, wantSpec)
	}
}

// TestClearRegistrationClearsProviderDeclaredByComponentRef pins the AND of the
// owner guard: KOSD-C-47 makes spec.componentRef a registration path of its own,
// so a Provider whose owner-uid names another component is still cleared when
// componentRef names the uninstalled component.
func TestClearRegistrationClearsProviderDeclaredByComponentRef(t *testing.T) {
	t.Parallel()

	provider := newProvider(
		"storage",
		"uid-other-component",
		"storage",
		map[string]any{"version": "1.2.3"},
		map[string]string{markers.ManagedBy: write.ManagedByValue},
	)

	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		scheme,
		map[schema.GroupVersionResource]string{providerGVR(): "ProviderList"},
		provider.DeepCopy(),
	)
	installProviderApplyReactor(client)
	writer := newClearRegistrationWriter(client)

	err := clearRegistration(context.Background(), client, map[schema.GroupKind]string{
		providerGK(): "providers",
	}, writer, "storage", types.UID("uid-uninstalled-component"))
	if err != nil {
		t.Fatalf("clearRegistration: %v", err)
	}

	got, err := client.Resource(providerGVR()).Get(context.Background(), "storage", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get provider: %v", err)
	}

	wantLabels := map[string]string{
		markers.ManagedBy: write.ManagedByValue,
		markers.OwnerUID:  "uid-other-component",
	}
	if !reflect.DeepEqual(got.GetLabels(), wantLabels) {
		t.Fatalf("labels changed for componentRef-declared provider:\n got: %#v\nwant: %#v", got.GetLabels(), wantLabels)
	}

	spec, found, err := unstructured.NestedMap(got.Object, "spec")
	if err != nil || !found {
		t.Fatalf("spec missing after clearRegistration: found=%v err=%v", found, err)
	}
	wantSpec := map[string]any{"componentRef": ""}
	if !reflect.DeepEqual(spec, wantSpec) {
		t.Fatalf("spec not cleared for componentRef-declared provider:\n got: %#v\nwant: %#v", spec, wantSpec)
	}
}
