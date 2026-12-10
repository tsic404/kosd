package extension

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

// installerDeclaration is one extension contributing a class, its controller,
// a capability, a page and a setting.
func installerDeclaration(identifier string) Declaration {
	return Declaration{
		Identifier: identifier, Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: "widgets.example.test", Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []Controller{{
				ID:      "widget-controller",
				Manages: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{
				Name: identifier + "/api", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}},
			Pages: []Page{{
				ID: "widgets", Title: "Widgets", Location: "panel",
				Items: []PageItem{{ID: "all", Label: "All", Source: PageSourceObject, Reference: "Widget", Reason: "acceptance"}},
			}},
			Settings: []Setting{{ID: "widget-endpoint", Scope: SettingScopeCluster, Writer: SettingWriterUser}},
		},
	}
}

// installerComponent seeds one verified package and the system component that
// names it.
func installerComponent(t *testing.T, artifacts MemoryArtifacts, identifier string) *unstructured.Unstructured {
	t.Helper()
	content, digest, err := Pack(installerDeclaration(identifier), nil)
	if err != nil {
		t.Fatalf("pack %s: %v", identifier, err)
	}
	artifacts["test://widgets"] = content
	return gateComponent("widgets", "uid-widgets", "test://widgets", digest, false)
}

// installerControllerSet registers the declared controller and starts it.
func installerControllerSet(t *testing.T, rounds *atomic.Int64) *ControllerSet {
	t.Helper()
	set := NewControllerSet(1)
	if err := set.Register("widgets", lifecycleContribution("widget-controller", "widgets.example.test", "Widget"),
		countingReconciler{rounds: rounds}); err != nil {
		t.Fatalf("register the controller: %v", err)
	}
	startControllerSet(t, set)
	return set
}

// setComponentDisabled edits the stored disable request of one component.
func setComponentDisabled(t *testing.T, client *dynamicfake.FakeDynamicClient, name string, disabled bool) {
	t.Helper()
	object := gateStoredComponent(t, client, name)
	if err := unstructured.SetNestedField(object.Object, disabled, "spec", "disable"); err != nil {
		t.Fatalf("set spec.disable: %v", err)
	}
	if _, err := client.Resource(installComponentResource).Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update component %s: %v", name, err)
	}
}

// providerCapabilities reads the stored capability registrations of one
// Provider.
func providerCapabilities(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) []any {
	t.Helper()
	provider, err := client.Resource(installProviderResource).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider %s: %v", name, err)
	}
	capabilities, _, err := unstructured.NestedSlice(provider.Object, "spec", "capabilities")
	if err != nil {
		t.Fatalf("read provider capabilities: %v", err)
	}
	return capabilities
}

// assertWithdrawn checks that every contribution class left the projection.
func assertWithdrawn(t *testing.T, registry *Registry) {
	t.Helper()
	if registry.IsServing("widgets.example.test", "Widget") || len(registry.ObjectClasses()) != 0 {
		t.Fatalf("classes = %+v, want none served", registry.ObjectClasses())
	}
	if len(registry.Controllers()) != 0 {
		t.Fatalf("controllers = %+v, want none contributed", registry.Controllers())
	}
	if len(registry.Pages()) != 0 || len(registry.Settings()) != 0 {
		t.Fatalf("pages = %+v settings = %+v, want none", registry.Pages(), registry.Settings())
	}
	if len(registry.ExtensionCapabilities()) != 0 {
		t.Fatalf("capabilities = %+v, want none", registry.ExtensionCapabilities())
	}
	if len(registry.CatalogueSources()) != 0 || len(registry.DiscoveryAdapters()) != 0 ||
		len(registry.DiagnosticAdapters()) != 0 || len(registry.Preferences()) != 0 {
		t.Fatal("a withdrawn component kept another contribution class")
	}
}

// KOSD-TC-110 / KOSD-AC-54: disabling a component withdraws every contribution
// and stops its controllers while the stored objects and the kernel object stay,
// and enabling it again resumes both.
func TestInstallerInstall__disable_withdraws_contributions_and_stops_controllers(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	component := installerComponent(t, artifacts, "demo.widgets")
	widget := gateObject("widgets.example.test", "v1", "Widget", "data", "kept-one",
		map[string]any{markers.ManagedBy: write.ManagedByValue}, nil)
	client := newInstallCluster(t, []runtime.Object{component, widget})
	var rounds atomic.Int64
	installer := &Installer{
		Dynamic:     client,
		Resources:   installResources(),
		Artifacts:   artifacts,
		Status:      &write.Writer{Dynamic: client, Resources: installResources()},
		Controllers: installerControllerSet(t, &rounds),
	}

	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	result, found := installation.Component("widgets")
	if !found || result.Phase != PhaseReady {
		t.Fatalf("installed component = %+v (found %v), want ready", result, found)
	}
	registry := installation.Registry()
	if !registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the installed class is not served")
	}
	if _, found := registry.PageFor("widgets", write.RoleMember); !found {
		t.Fatal("the installed page is not visible")
	}
	if _, found := registry.Setting("widget-endpoint"); !found {
		t.Fatal("the installed setting is missing")
	}
	if len(registry.ExtensionCapabilities()) != 1 {
		t.Fatalf("capabilities = %+v, want one", registry.ExtensionCapabilities())
	}
	if got := providerCapabilities(t, client, "widgets"); len(got) != 1 {
		t.Fatalf("registered capabilities = %+v, want one", got)
	}
	request := reconcile.Request{Kind: "Widget", Namespace: "data", Name: "kept-one"}
	if err := installer.Controllers.(*ControllerSet).Enqueue("widgets", "widget-controller", request); err != nil {
		t.Fatalf("enqueue the enabled controller: %v", err)
	}
	waitFor(t, "the enabled controller to run", func() bool { return rounds.Load() == 1 })

	// Disable: the contributions disappear and the controller stops.
	setComponentDisabled(t, client, "widgets", true)
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("disable pass: %v", err)
	}
	result, found = installation.Component("widgets")
	if !found || result.Phase != PhaseDisabled {
		t.Fatalf("disabled component = %+v (found %v), want %s", result, found, PhaseDisabled)
	}
	assertWithdrawn(t, installation.Registry())
	if got := providerCapabilities(t, client, "widgets"); len(got) != 0 {
		t.Fatalf("registered capabilities = %+v, want the registration withdrawn", got)
	}
	if _, err := client.Resource(installProviderResource).Get(ctx, "widgets", metav1.GetOptions{}); err != nil {
		t.Fatalf("the disabled component's Provider object is gone: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: "widgets.example.test", Version: "v1", Resource: "widgets"}).Namespace("data").Get(ctx, "kept-one", metav1.GetOptions{}); err != nil {
		t.Fatalf("the disabled component's object is gone: %v", err)
	}
	if err := installer.Controllers.(*ControllerSet).Enqueue("widgets", "widget-controller", request); !errors.Is(err, ErrControllerDisabled) {
		t.Fatalf("enqueue on a disabled controller = %v, want %v", err, ErrControllerDisabled)
	}
	if rounds.Load() != 1 {
		t.Fatalf("the disabled controller ran %d rounds", rounds.Load()-1)
	}
	if inFlight := installer.Controllers.(*ControllerSet).InFlight("widgets"); inFlight != 0 {
		t.Fatalf("in-flight rounds = %d, want none", inFlight)
	}

	// Enable: the contributions return and the controller resumes.
	setComponentDisabled(t, client, "widgets", false)
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("enable pass: %v", err)
	}
	result, found = installation.Component("widgets")
	if !found || result.Phase != PhaseReady {
		t.Fatalf("re-enabled component = %+v (found %v), want ready", result, found)
	}
	registry = installation.Registry()
	if !registry.IsServing("widgets.example.test", "Widget") || len(registry.ExtensionCapabilities()) != 1 {
		t.Fatalf("re-enabled contributions = %+v", registry.ExtensionCapabilities())
	}
	if got := providerCapabilities(t, client, "widgets"); len(got) != 1 {
		t.Fatalf("re-enabled registration = %+v, want one capability", got)
	}
	if err := installer.Controllers.(*ControllerSet).Enqueue("widgets", "widget-controller", request); err != nil {
		t.Fatalf("enqueue the re-enabled controller: %v", err)
	}
	waitFor(t, "the re-enabled controller to run", func() bool { return rounds.Load() == 2 })
}

// KOSD-TC-112 / KOSD-AC-55: a target framework version this kernel does not
// serve is refused, named, and contributes or registers nothing.
func TestInstallerInstall__incompatible_framework_contributes_nothing(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	declaration := installerDeclaration("demo.widgets")
	declaration.FrameworkVersion = ">=2.0"
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	artifacts["test://widgets"] = content
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("widgets", "uid-widgets", "test://widgets", digest, false),
	})
	var rounds atomic.Int64
	installer := &Installer{
		Dynamic:     client,
		Resources:   installResources(),
		Artifacts:   artifacts,
		Status:      &write.Writer{Dynamic: client, Resources: installResources()},
		Controllers: installerControllerSet(t, &rounds),
	}

	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	result, found := installation.Component("widgets")
	if !found || result.Phase != PhaseIncompatible || result.Reason != ReasonIncompatibleFramework {
		t.Fatalf("component = %+v (found %v), want incompatible", result, found)
	}
	if len(result.Incompatible) == 0 || !strings.Contains(result.Incompatible[0], ">=2.0") {
		t.Fatalf("incompatible items = %v, want the target range named", result.Incompatible)
	}
	assertWithdrawn(t, installation.Registry())
	if _, err := client.Resource(installProviderResource).Get(ctx, "widgets", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the refused install registered a provider (err %v)", err)
	}
	condition := gateCondition(gateConditions(t, client, "widgets"), ConditionFrameworkCompatible)
	if condition == nil || condition.Status != metav1.ConditionFalse ||
		condition.Reason != ReasonIncompatibleFramework {
		t.Fatalf("FrameworkCompatible condition = %+v, want False/%s", condition, ReasonIncompatibleFramework)
	}
	if err := installer.Controllers.(*ControllerSet).Enqueue("widgets", "widget-controller", reconcile.Request{Kind: "Widget", Namespace: "data", Name: "kept-one"}); !errors.Is(err, ErrControllerDisabled) {
		t.Fatalf("enqueue on an incompatible component = %v, want %v", err, ErrControllerDisabled)
	}
	if rounds.Load() != 0 {
		t.Fatalf("the refused controller ran %d rounds", rounds.Load())
	}
}
