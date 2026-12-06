package extension

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

var (
	installComponentResource = schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents",
	}
	installProviderResource = schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers",
	}
)

// installComponentApplyReactor lets the fake tracker take the apply patches an
// install pass writes. The fake cannot decode an apply patch of an
// unstructured document, so without this every write would fail for a reason
// these cases do not exercise.
func installComponentApplyReactor(client *dynamicfake.FakeDynamicClient) {
	gvr := installComponentResource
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
			merged.SetLabels(applied.GetLabels())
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

// installProviderCreateReactor lets the fake tracker take the Provider applies
// the install pass writes: an apply creates the registration on first use and
// replaces its spec afterwards.
func installProviderCreateReactor(client *dynamicfake.FakeDynamicClient) {
	gvr := installProviderResource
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
		if apierrors.IsNotFound(err) {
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
		labels := merged.GetLabels()
		for key, value := range applied.GetLabels() {
			labels[key] = value
		}
		merged.SetLabels(labels)
		spec, found, err := unstructured.NestedMap(applied.Object, "spec")
		if err != nil {
			return true, nil, err
		}
		if found {
			if err := unstructured.SetNestedMap(merged.Object, spec, "spec"); err != nil {
				return true, nil, err
			}
		}
		if err := client.Tracker().Update(gvr, merged, patch.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, merged.DeepCopy(), nil
	})
}

// installSet builds count managed components whose packages all verify. Each
// object carries its finalizer already, so the gate has nothing to write.
func installSet(t *testing.T, count int) ([]runtime.Object, MemoryArtifacts) {
	t.Helper()
	artifacts := MemoryArtifacts{}
	objects := make([]runtime.Object, 0, count)
	for index := range count {
		name := fmt.Sprintf("app-%02d", index)
		reference := "test://" + name
		content, digest, err := Pack(Declaration{
			Identifier: "example." + name,
			Version:    "1.0.0",
			APIGroup:   name + ".example.test",
		}, nil)
		if err != nil {
			t.Fatalf("pack %s: %v", name, err)
		}
		artifacts[reference] = content
		objects = append(objects, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
			"kind":       "SystemComponent",
			"metadata": map[string]any{
				"name":       name,
				"uid":        "uid-" + name,
				"finalizers": []any{ComponentFinalizer},
				"labels":     map[string]any{markers.ManagedBy: write.ManagedByValue},
			},
			"spec": map[string]any{"package": map[string]any{"reference": reference, "digest": digest}},
		}})
	}
	return objects, artifacts
}

// newInstallCluster builds the fake cluster an install pass reads and writes.
func newInstallCluster(t *testing.T, objects []runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			installComponentResource: "SystemComponentList",
			installProviderResource:  "ProviderList",
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints"}: "EndpointList",
		}, objects...)
	installComponentApplyReactor(client)
	installProviderCreateReactor(client)
	return client
}

// installResources names the resources the install writer allocates.
func installResources() map[schema.GroupKind]string {
	return map[schema.GroupKind]string{
		{Group: api.Group, Kind: "SystemComponent"}: "systemcomponents",
		{Group: api.Group, Kind: "Endpoint"}:        "endpoints",
		{Group: api.Group, Kind: "Provider"}:        "providers",
	}
}

// TestInstall__one_failed_component_does_not_starve_the_rest pins the install
// channel's fairness under a multi-component set: a component whose status
// write fails leaves every later component's registration written in the same
// pass, and the failure is returned so the next pass retries only that one
// (C-28).
func TestInstall__one_failed_component_does_not_starve_the_rest(t *testing.T) {
	t.Parallel()

	const count = 12
	failing := "app-05"
	isFailing := true
	objects, artifacts := installSet(t, count)
	client := newInstallCluster(t, objects)
	// The failure reactor runs before the apply reactor, so one component's
	// status write is the only one that fails.
	client.PrependReactor("patch", installComponentResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		if isFailing && patch.GetName() == failing {
			return true, nil, apierrors.NewInternalError(fmt.Errorf("injected status failure"))
		}
		return false, nil, nil
	})
	resources := installResources()
	installer := &Installer{
		Dynamic:   client,
		Resources: resources,
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: resources},
	}

	installation, err := installer.Install(context.Background())
	if err == nil {
		t.Fatal("the pass reported success although one component's status write failed")
	}
	if !strings.Contains(err.Error(), failing) {
		t.Fatalf("the pass error = %q, want it to name %s", err, failing)
	}
	if installation == nil {
		t.Fatal("a pass whose reads succeeded returned no installation, so the settled components would be withheld")
	}

	for index := range count {
		name := fmt.Sprintf("app-%02d", index)
		if !providersHave(t, client, name) {
			t.Errorf("%s has no registration after a pass in which another component failed", name)
		}
		phase := componentPhase(t, client, name)
		if name == failing {
			if phase != "" {
				t.Errorf("%s reached phase %q although its status write failed", name, phase)
			}
			continue
		}
		if phase != PhaseInstalled {
			t.Errorf("%s phase = %q, want %q; the failing component starved it", name, phase, PhaseInstalled)
		}
	}

	// The next pass retries the component that failed and settles it.
	isFailing = false
	installation, err = installer.Install(context.Background())
	if err != nil {
		t.Fatalf("the retry pass failed: %v", err)
	}
	if installation == nil {
		t.Fatal("the retry pass returned no installation")
	}
	if phase := componentPhase(t, client, failing); phase != PhaseInstalled {
		t.Fatalf("%s phase after the retry pass = %q, want %q", failing, phase, PhaseInstalled)
	}
}

// providersHave reports whether the component's Provider registration exists.
func providersHave(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) bool {
	t.Helper()
	_, err := client.Resource(installProviderResource).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read provider %s: %v", name, err)
	}
	return true
}

// componentPhase reads one component's stored phase; empty when no pass wrote a
// status yet.
func componentPhase(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) string {
	t.Helper()
	stored, err := client.Resource(installComponentResource).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read component %s: %v", name, err)
	}
	phase, _, err := unstructured.NestedString(stored.Object, "status", "phase")
	if err != nil {
		t.Fatalf("read %s status.phase: %v", name, err)
	}
	return phase
}
