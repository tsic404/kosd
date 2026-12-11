package kernel

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// TestClusterConfig__raises_the_client_budget_for_a_full_install_pass pins the
// request budget the control-plane clients run with. client-go's CLI default
// (5 QPS, burst 10) cannot carry one install pass over the full
// system-application set, so the pass spent its deadline waiting on the limiter
// and cancelled the components behind the last one it served.
func TestClusterConfig__raises_the_client_budget_for_a_full_install_pass(t *testing.T) {
	// The pass writes a status, an inventory and a registration per component;
	// the full system-application set leaves the 5/10 CLI default far behind a
	// one-pass deadline. The budget is pinned so a regression back to that
	// default fails here.
	const (
		wantQPS   = 50
		wantBurst = 100
	)
	path := writeKubeconfig(t, t.TempDir(), "https://127.0.0.1:6443")
	config, err := clusterConfig(path)
	if err != nil {
		t.Fatalf("build the client configuration: %v", err)
	}
	if config.QPS != wantQPS || config.Burst != wantBurst {
		t.Fatalf("client budget = %v QPS / burst %d, want %d/%d so a full pass fits its deadline",
			config.QPS, config.Burst, wantQPS, wantBurst)
	}
}

// TestInstallPass__serves_the_settled_classes_when_one_write_fails pins the
// install pass's fairness: a component whose status write fails is retried next
// round, but it must not withhold the components whose writes succeeded from
// the served projection (C-28).
func TestInstallPass__serves_the_settled_classes_when_one_write_fails(t *testing.T) {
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
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints"}: "EndpointList",
			{Group: "", Version: "v1", Resource: "configmaps"}:                               "ConfigMapList",
		}, component)
	installApplyReactor(cluster, classResource)
	installApplyReactor(cluster, providerResource)
	installApplyReactor(cluster, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"})
	// The injected failure runs before the apply reactors, so only this
	// component's status write is refused.
	cluster.PrependReactor("patch", classResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(fmt.Errorf("injected status failure"))
	})
	kubeClient := kubefake.NewSimpleClientset()
	writer := &write.Writer{Dynamic: cluster, Resources: resources}
	loops := &kernelLoops{config: loopConfig{
		Dynamic:    cluster,
		Resources:  resources,
		Writer:     writer,
		Projection: NewProjection(),
		Kube:       kubeClient,
		Logger:     slog.New(slog.DiscardHandler),
	}}
	installer := &extension.Installer{
		Dynamic:   cluster,
		Resources: resources,
		Artifacts: artifacts,
		Status:    writer,
		Admission: kubeClient,
		Webhook:   &reference.WebhookEndpoint{URL: "https://kos-control-plane.kos.svc:8443", CABundle: []byte("test-ca")},
		Log:       loops.config.Logger,
	}

	loops.installPass(context.Background(), installer)

	if _, found := loops.config.Projection.ObjectClass("desktop.example.test", "DesktopEntry"); !found {
		t.Fatal("the projection served no class after a pass whose reads succeeded but whose status write failed")
	}
}
