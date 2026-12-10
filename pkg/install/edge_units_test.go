package install

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// edgeWorld seeds the application namespace the plans declare.
func edgeWorld(t *testing.T) *unitWorld {
	t.Helper()
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	return world
}

// KOSD-TC-97 / KOSD-AC-49
func TestInstallForms__refuseAPlanOfAnotherForm(t *testing.T) {
	existing := &Installer{plan: Plan{Mode: ModeExisting, Owner: "owner"}}
	if _, err := existing.Bootstrap(context.Background()); err == nil || !strings.Contains(err.Error(), "not a bootstrap installation") {
		t.Fatalf("Bootstrap(existing) error = %v, want a form refusal", err)
	}
	if _, err := existing.InstallExternal(context.Background()); err == nil || !strings.Contains(err.Error(), "not an external-control-plane") {
		t.Fatalf("InstallExternal(existing) error = %v, want a form refusal", err)
	}
	bootstrap := &Installer{plan: Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 1}}
	if _, err := bootstrap.Install(context.Background()); err == nil || !strings.Contains(err.Error(), "not an existing-cluster") {
		t.Fatalf("Install(bootstrap) error = %v, want a form refusal", err)
	}
	if got := existing.Plan(); got.Mode != ModeExisting || got.Owner != "owner" {
		t.Fatalf("Plan() = %+v, want the normalized plan", got)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestControlPlane__defaultsToTheManagedCluster(t *testing.T) {
	dynamicClient := edgeWorld(t).dynamic
	kubeClient := kubefake.NewSimpleClientset()
	extensions := apiextensionsfake.NewSimpleClientset()
	installer := &Installer{config: Config{Dynamic: dynamicClient, Kube: kubeClient, APIExtensions: extensions}}
	cluster := installer.controlPlane()
	if cluster.Dynamic != dynamicClient || cluster.Kube != kubeClient || cluster.APIExtensions != extensions {
		t.Fatalf("controlPlane() = %+v, want the configured cluster", cluster)
	}
	external := &Cluster{Dynamic: dynamicClient}
	installer.config.ControlPlaneCluster = external
	if got := installer.controlPlane(); got != external {
		t.Fatalf("controlPlane() = %p, want the configured control-plane cluster", got)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestRunInstall__stopsAtEveryStepInjectionPoint(t *testing.T) {
	steps := []string{StepPreflight, StepNamespace, StepDefinitions, StepPermissions, StepControlPlane, StepReady, StepFirstOwner}
	for _, point := range steps {
		t.Run(point, func(t *testing.T) {
			world := edgeWorld(t)
			config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
			config.Ready = unitReady{}.Ready
			config.Snapshotter = &unitSnapshots{}
			config.Injections = []Injection{{Point: point, Hit: 1}}
			runner, err := New(config)
			if err != nil {
				t.Fatalf("build the installer: %v", err)
			}
			result, err := runner.Install(context.Background())
			var injected *InjectedFailure
			if !errors.As(err, &injected) || injected.Point != point {
				t.Fatalf("install error = %v, want the injected failure at %q", err, point)
			}
			if result.StoppedAt != point || !result.RolledBack {
				t.Fatalf("result = %+v, want the run stopped at %q and rolled back", result, point)
			}
		})
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestRun__reportsACallerIdentityFailure(t *testing.T) {
	world := edgeWorld(t)
	unitCaller(world.kube, "", errors.New("authentication refused"))
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}
	result, err := runner.Install(context.Background())
	if err == nil || !strings.Contains(err.Error(), "read the installation identity") {
		t.Fatalf("install error = %v, want the identity failure", err)
	}
	if len(result.Steps) != 0 || !strings.Contains(result.Window.Reason, "read the installation identity") {
		t.Fatalf("result = %+v, want no step and the failure in the window reason", result)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestRun__reportsABeforeSnapshotFailure(t *testing.T) {
	world := edgeWorld(t)
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Snapshotter = &unitSnapshots{errs: []error{errors.New("snapshot refused")}}
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}
	result, err := runner.Install(context.Background())
	if err == nil || !strings.Contains(err.Error(), "snapshot before install") {
		t.Fatalf("install error = %v, want the before-snapshot failure", err)
	}
	if !strings.Contains(result.Window.Reason, "snapshot refused") {
		t.Fatalf("window reason = %q, want the snapshot failure", result.Window.Reason)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestRun__joinsARollbackFailureIntoTheResult(t *testing.T) {
	world := edgeWorld(t)
	world.dynamic.PrependReactor("delete", "serviceaccounts", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("delete refused")
	})
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Snapshotter = &unitSnapshots{}
	config.Injections = []Injection{{Point: StepControlPlane, Hit: 1}}
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}
	result, err := runner.Install(context.Background())
	if err == nil || !strings.Contains(err.Error(), "delete refused") {
		t.Fatalf("install error = %v, want the rollback failure joined", err)
	}
	if result.RolledBack {
		t.Fatalf("result = %+v, want a reported incomplete rollback", result)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitWindow__treatsUnavailableAuditAsUnmeasuredAndReturnsOtherFailures(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner"},
		config: Config{Dynamic: world.dynamic, Kube: unitKube{Interface: world.kube, discovery: world.discovery}, QuietWindow: time.Millisecond},
	}
	if err := installer.waitWindow(context.Background(), nil); err != nil {
		t.Fatalf("waitWindow() without audit: %v", err)
	}
	installer.config.Audit = &unitAudit{err: ErrAuditUnavailable}
	if err := installer.waitWindow(context.Background(), nil); err != nil {
		t.Fatalf("waitWindow() with unavailable audit = %v, want the installation unaffected", err)
	}
	installer.config.Audit = &unitAudit{err: errors.New("audit refused")}
	if err := installer.waitWindow(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "audit refused") {
		t.Fatalf("waitWindow() error = %v, want the audit failure", err)
	}
	installer.config.Audit = nil
	installer.config.Kube = unitKube{Interface: world.kube, discovery: unitDiscovery{err: errors.New("discovery down")}}
	if err := installer.waitWindow(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "discover objects") {
		t.Fatalf("waitWindow() error = %v, want the settle discovery failure", err)
	}

	unsettled := newUnitWorld(t, settleResources(), []runtime.Object{
		settleApplication("shop", []any{settleCondition("Reconciled", "False")}),
	}, nil, nil)
	installer.plan = Plan{Mode: ModeExisting, Owner: "owner"}
	installer.config.Dynamic = unsettled.dynamic
	installer.config.Kube = unitKube{Interface: unsettled.kube, discovery: unsettled.discovery}
	installer.config.SettleTimeout = time.Nanosecond
	if err := installer.waitWindow(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "did not settle") {
		t.Fatalf("waitWindow() error = %v, want the unsettled object to fail the window", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestPreflight__returnsTheNamespaceReadFailure(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	world.kube.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("read refused")
	})
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}},
		config: Config{Kube: world.kube},
	}
	if err := installer.preflight(context.Background()); err == nil || !strings.Contains(err.Error(), "read declared namespace") {
		t.Fatalf("preflight() error = %v, want the read failure", err)
	}
}

// KOSD-TC-158 / KOSD-AC-73
func TestCreateNamespace__createsTheInstallationNamespaceInBothClusters(t *testing.T) {
	managed := newUnitWorld(t, unitResources(), nil, nil, nil)
	control := newUnitWorld(t, unitResources(), nil, nil, nil)
	installer := &Installer{
		plan: Plan{Mode: ModeExternal, Owner: "owner", Namespace: DefaultNamespace, Managed: ManagedEndpoint{Server: "https://managed.test"}},
		config: Config{
			Dynamic: managed.dynamic, Kube: unitKube{Interface: managed.kube, discovery: managed.discovery},
			APIExtensions:       managed.extensions,
			ControlPlaneCluster: &Cluster{Dynamic: control.dynamic, Kube: control.kube, APIExtensions: control.extensions},
		},
	}
	if err := installer.createNamespace(context.Background()); err != nil {
		t.Fatalf("createNamespace(): %v", err)
	}
	namespace := schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	unitGet(t, managed.dynamic, namespace, "", DefaultNamespace)
	unitGet(t, control.dynamic, namespace, "", DefaultNamespace)
	if len(installer.created) != 2 {
		t.Fatalf("created = %+v, want one namespace per cluster", installer.created)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestEnsureNamespaceIn__returnsTheClientFailures(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner"},
		config: Config{Dynamic: world.dynamic, Kube: unitKube{Interface: world.kube, discovery: world.discovery}},
	}
	world.kube.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("read refused")
	})
	cluster := installer.managed()
	if err := installer.ensureNamespaceIn(context.Background(), cluster); err == nil || !strings.Contains(err.Error(), "read namespace") {
		t.Fatalf("ensureNamespaceIn() error = %v, want the read failure", err)
	}

	world = newUnitWorld(t, unitResources(), nil, nil, nil)
	installer.config.Dynamic = world.dynamic
	installer.config.Kube = unitKube{Interface: world.kube, discovery: world.discovery}
	world.dynamic.PrependReactor("create", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("create refused")
	})
	cluster = installer.managed()
	if err := installer.ensureNamespaceIn(context.Background(), cluster); err == nil || !strings.Contains(err.Error(), "create namespaces") {
		t.Fatalf("ensureNamespaceIn() error = %v, want the create failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestCreateDefinitions__returnsTheStoredReadFailure(t *testing.T) {
	crd := unitEstablished(unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.NamespaceScoped))
	extensions := apiextensionsfake.NewSimpleClientset(crd)
	extensions.PrependReactor("get", "customresourcedefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("read refused")
	})
	installer := &Installer{config: Config{
		APIExtensions: extensions,
		Definitions:   unitDefinitions{items: []*unstructured.Unstructured{unitDefinitionManifest(t, crd)}},
	}}
	if err := installer.createDefinitions(context.Background()); err == nil || !strings.Contains(err.Error(), "read object definition") {
		t.Fatalf("createDefinitions() error = %v, want the stored read failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestSameDefinition__comparesTheServedSchema(t *testing.T) {
	base := unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.NamespaceScoped)
	if !sameDefinition(base, base.DeepCopy()) {
		t.Fatal("the same definition compared unequal")
	}
	if conversion := conversionOf(base); conversion.Strategy != apiextensionsv1.NoneConverter {
		t.Fatalf("conversionOf() = %+v, want the server's None default", conversion)
	}
	webhook := base.DeepCopy()
	webhook.Spec.Conversion = &apiextensionsv1.CustomResourceConversion{
		Strategy: apiextensionsv1.WebhookConverter,
		Webhook:  &apiextensionsv1.WebhookConversion{ConversionReviewVersions: []string{"v1"}},
	}
	if sameDefinition(base, webhook) {
		t.Fatal("a webhook converter was treated as the same definition")
	}
	otherScope := base.DeepCopy()
	otherScope.Spec.Scope = apiextensionsv1.ClusterScoped
	if sameDefinition(base, otherScope) {
		t.Fatal("a different scope was treated as the same definition")
	}
	otherNames := base.DeepCopy()
	otherNames.Spec.Names.Kind = "Gadget"
	if sameDefinition(base, otherNames) {
		t.Fatal("different names were treated as the same definition")
	}
	otherVersions := base.DeepCopy()
	otherVersions.Spec.Versions[0].Name = "v2"
	if sameDefinition(base, otherVersions) {
		t.Fatal("different versions were treated as the same definition")
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestEstablished__requiresTheEstablishedTrueCondition(t *testing.T) {
	if established(unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.NamespaceScoped)) {
		t.Fatal("a definition without conditions was reported established")
	}
	crd := unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.NamespaceScoped)
	crd.Status.Conditions = []apiextensionsv1.CustomResourceDefinitionCondition{{Type: "NamesAccepted", Status: apiextensionsv1.ConditionTrue}}
	if established(crd) {
		t.Fatal("an unrelated true condition was reported established")
	}
	if !established(unitEstablished(crd)) {
		t.Fatal("the Established=True condition was not reported")
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestWaitEstablished__returnsTheReadFailure(t *testing.T) {
	extensions := apiextensionsfake.NewSimpleClientset()
	extensions.PrependReactor("get", "customresourcedefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("read refused")
	})
	installer := &Installer{config: Config{APIExtensions: extensions}}
	if err := installer.waitEstablished(context.Background(), "widgets.example.test"); err == nil || !strings.Contains(err.Error(), "read object definition") {
		t.Fatalf("waitEstablished() error = %v, want the read failure", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestCreatePermissions__returnsRenderAndWriteFailures(t *testing.T) {
	badPlan := &Installer{plan: Plan{Mode: "somewhere", Owner: "owner"}}
	if err := badPlan.createPermissions(context.Background()); err == nil {
		t.Fatal("createPermissions() accepted a plan the render cannot normalize")
	}
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	world.dynamic.PrependReactor("create", "serviceaccounts", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("write refused")
	})
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner", Namespace: DefaultNamespace},
		config: Config{Dynamic: world.dynamic, Kube: unitKube{Interface: world.kube, discovery: world.discovery}},
	}
	if err := installer.createPermissions(context.Background()); err == nil || !strings.Contains(err.Error(), "write refused") {
		t.Fatalf("createPermissions() error = %v, want the write failure", err)
	}
}

// KOSD-TC-158 / KOSD-AC-73
func TestCreateControlPlane__returnsRenderAndWriteFailures(t *testing.T) {
	badPlan := &Installer{plan: Plan{Mode: "somewhere", Owner: "owner"}}
	if err := badPlan.createControlPlane(context.Background()); err == nil {
		t.Fatal("createControlPlane() accepted a plan the render cannot normalize")
	}
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	world.dynamic.PrependReactor("create", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("write refused")
	})
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner", Namespace: DefaultNamespace},
		config: Config{Dynamic: world.dynamic, Kube: unitKube{Interface: world.kube, discovery: world.discovery}},
	}
	if err := installer.createControlPlane(context.Background()); err == nil || !strings.Contains(err.Error(), "write refused") {
		t.Fatalf("createControlPlane() error = %v, want the write failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestEnsureDynamic__leavesAnExistingObjectAndReturnsTheCreateFailure(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	installer := &Installer{config: Config{Dynamic: world.dynamic}}
	resource := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "settings", "namespace": "apps"},
	}}
	if _, err := world.dynamic.Resource(resource).Namespace("apps").Create(context.Background(), object, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the existing object: %v", err)
	}
	created, err := installer.ensureDynamic(context.Background(), installer.managed(), resource, object)
	if err != nil || created {
		t.Fatalf("ensureDynamic(existing) = %v, %v, want the object left as it is", created, err)
	}
	world.dynamic.PrependReactor("create", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("create refused")
	})
	if _, err := installer.ensureDynamic(context.Background(), installer.managed(), resource, object); err == nil || !strings.Contains(err.Error(), "create configmaps") {
		t.Fatalf("ensureDynamic() error = %v, want the create failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestCreateCredential__returnsMintAndStoreFailures(t *testing.T) {
	managed := newUnitWorld(t, unitResources(), nil, nil, nil)
	control := newUnitWorld(t, unitResources(), nil, nil, nil)
	managed.kube.PrependReactor("create", "serviceaccounts", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("token refused")
	})
	installer := &Installer{
		plan: Plan{Mode: ModeExternal, Owner: "owner", Namespace: DefaultNamespace, Managed: ManagedEndpoint{Server: "https://managed.test"}},
		config: Config{
			Dynamic: managed.dynamic, Kube: unitKube{Interface: managed.kube, discovery: managed.discovery},
			APIExtensions:       managed.extensions,
			ControlPlaneCluster: &Cluster{Dynamic: control.dynamic, Kube: control.kube, APIExtensions: control.extensions},
		},
	}
	if err := installer.createCredential(context.Background()); err == nil || !strings.Contains(err.Error(), "mint the managed-cluster credential") {
		t.Fatalf("createCredential() error = %v, want the mint failure", err)
	}

	managed.kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok || create.GetSubresource() != "token" {
			return false, nil, nil
		}
		request := create.GetObject().(*authv1.TokenRequest)
		request.Status = authv1.TokenRequestStatus{Token: "managed-token", ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour))}
		return true, request, nil
	})
	control.kube.PrependReactor("create", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("store refused")
	})
	if err := installer.createCredential(context.Background()); err == nil || !strings.Contains(err.Error(), "write the managed-cluster credential") {
		t.Fatalf("createCredential() error = %v, want the storage failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestCreateFirstOwner__returnsTheAccountServiceFailures(t *testing.T) {
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner"},
		config: Config{Accounts: unitAccounts{err: errors.New("owner refused")}},
	}
	if err := installer.createFirstOwner(context.Background()); err == nil || !strings.Contains(err.Error(), "create the first Owner") {
		t.Fatalf("createFirstOwner() error = %v, want the account failure", err)
	}
	external := &Installer{
		plan:   Plan{Mode: ModeExternal, Owner: "owner"},
		config: Config{ExternalAccounts: &unitExternalAccounts{prepareErr: errors.New("prepare refused")}},
	}
	if err := external.createFirstOwner(context.Background()); err == nil || !strings.Contains(err.Error(), "prepare the first Owner") {
		t.Fatalf("createFirstOwner(external) error = %v, want the prepare failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestWaitNodes__returnsTheNodeSourceFailure(t *testing.T) {
	installer := &Installer{
		plan:   Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 2},
		config: Config{Nodes: unitNodes{err: errors.New("node source refused")}},
	}
	if err := installer.waitNodes(context.Background()); err == nil || !strings.Contains(err.Error(), "read the bootstrap nodes") {
		t.Fatalf("waitNodes() error = %v, want the node source failure", err)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestRollback__joinsEveryRemovalFailure(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	installer := &Installer{
		config: Config{Dynamic: world.dynamic},
		created: []createdObject{
			{gvr: schema.GroupVersionResource{Version: "v1", Resource: "services"}, namespace: "apps", name: "web"},
			{gvr: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, namespace: "apps", name: "web"},
		},
	}
	world.dynamic.PrependReactor("delete", "services", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("service delete refused")
	})
	world.dynamic.PrependReactor("delete", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("deployment delete refused")
	})
	err := installer.rollback(context.Background())
	if err == nil || !strings.Contains(err.Error(), "service delete refused") || !strings.Contains(err.Error(), "deployment delete refused") {
		t.Fatalf("rollback() error = %v, want every removal failure joined", err)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestRemove__returnsDeleteAndReadFailures(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	installer := &Installer{config: Config{Dynamic: world.dynamic}}
	created := createdObject{gvr: schema.GroupVersionResource{Version: "v1", Resource: "services"}, namespace: "apps", name: "web"}
	world.dynamic.PrependReactor("delete", "services", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("delete refused")
	})
	if err := installer.remove(context.Background(), created); err == nil || !strings.Contains(err.Error(), "delete services web") {
		t.Fatalf("remove() error = %v, want the delete failure", err)
	}
	if err := installer.waitGone(context.Background(), created, func(context.Context) error {
		return errors.New("read refused")
	}); err == nil || !strings.Contains(err.Error(), "read services web after deletion") {
		t.Fatalf("waitGone() error = %v, want the read failure", err)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestDeleteNamespace__finalizesTheNamespaceItCreated(t *testing.T) {
	namespace := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "kos-system",
			DeletionTimestamp: &metav1.Time{Time: time.Now()},
			Finalizers:        []string{"kubernetes"},
		},
		Spec: corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
	}
	kube := kubefake.NewSimpleClientset(namespace)
	kube.PrependReactor("delete", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	finalized := false
	kube.PrependReactor("create", "namespaces", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok || create.GetSubresource() != "finalize" {
			return false, nil, nil
		}
		finalized = true
		if err := kube.Tracker().Delete(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, "", "kos-system"); err != nil {
			return true, nil, err
		}
		return true, create.GetObject(), nil
	})
	installer := &Installer{config: Config{Kube: kube}}
	if err := installer.deleteNamespace(context.Background(), installer.managed(), "kos-system"); err != nil {
		t.Fatalf("deleteNamespace(): %v", err)
	}
	if !finalized {
		t.Fatal("the namespace was not finalized")
	}

	kube = kubefake.NewSimpleClientset(namespace.DeepCopy())
	kube.PrependReactor("delete", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	kube.PrependReactor("create", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("finalize refused")
	})
	installer.config.Kube = kube
	if err := installer.deleteNamespace(context.Background(), installer.managed(), "kos-system"); err == nil || !strings.Contains(err.Error(), "finalize namespace") {
		t.Fatalf("deleteNamespace() error = %v, want the finalize failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestPlanAndSubjectUsers__fillTheDefaults(t *testing.T) {
	plan := Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop", "shop", "apps"}}
	normalized, err := plan.Normalize()
	if err != nil {
		t.Fatalf("Normalize(): %v", err)
	}
	if normalized.Namespace != DefaultNamespace || normalized.Image != DefaultImage {
		t.Fatalf("normalized = %+v, want the default namespace and image", normalized)
	}
	if !reflect.DeepEqual(normalized.Applications, []string{"apps", "shop"}) {
		t.Fatalf("applications = %v, want the deduplicated sorted names", normalized.Applications)
	}
	installer := &Installer{plan: normalized}
	if got := installer.Plan(); !reflect.DeepEqual(got, normalized) {
		t.Fatalf("Plan() = %+v, want the normalized plan", got)
	}
	want := []string{
		"system:serviceaccount:" + DefaultNamespace + ":" + InstallerServiceAccount,
		"system:serviceaccount:" + DefaultNamespace + ":" + ControlPlaneServiceAccount,
	}
	if got := SubjectUsers(""); !reflect.DeepEqual(got, want) {
		t.Fatalf("SubjectUsers(\"\") = %v, want the default namespace identities", got)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestManagedToken__reportsMintFailuresAndEmptyCredentials(t *testing.T) {
	namespace := ""
	kube := kubefake.NewSimpleClientset()
	kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok || create.GetSubresource() != "token" {
			return false, nil, nil
		}
		namespace = create.GetNamespace()
		request := create.GetObject().(*authv1.TokenRequest)
		request.Status = authv1.TokenRequestStatus{Token: "managed-token", ExpirationTimestamp: metav1.NewTime(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))}
		return true, request, nil
	})
	token, expiresAt, err := ManagedToken(context.Background(), kube, "")
	if err != nil || token != "managed-token" || !expiresAt.Equal(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("ManagedToken() = %q, %s, %v, want the issued credential", token, expiresAt, err)
	}
	if namespace != DefaultNamespace {
		t.Fatalf("token namespace = %q, want the default namespace", namespace)
	}

	kube = kubefake.NewSimpleClientset()
	kube.PrependReactor("create", "serviceaccounts", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("mint refused")
	})
	if _, _, err := ManagedToken(context.Background(), kube, "kos-system"); err == nil || !strings.Contains(err.Error(), "mint the managed-cluster credential") {
		t.Fatalf("ManagedToken() error = %v, want the mint failure", err)
	}
	kube = kubefake.NewSimpleClientset()
	kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create := action.(clienttesting.CreateAction)
		return true, create.GetObject(), nil
	})
	if _, _, err := ManagedToken(context.Background(), kube, "kos-system"); err == nil || !strings.Contains(err.Error(), "issued an empty credential") {
		t.Fatalf("ManagedToken() error = %v, want the empty credential refused", err)
	}
}

// KOSD-TC-184 / KOSD-AC-84 (C-14 credential boundary)
func TestStoreCredential__createsThenReplacesTheSecret(t *testing.T) {
	expiresAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	kube := kubefake.NewSimpleClientset()
	created, err := storeCredential(context.Background(), kube, "kos-system", []byte("kubeconfig-one"), expiresAt)
	if err != nil || !created {
		t.Fatalf("storeCredential() = %v, %v, want the first write to create the secret", created, err)
	}
	secret, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), ManagedCredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored credential: %v", err)
	}
	if string(secret.Data[ManagedCredentialKey]) != "kubeconfig-one" || string(secret.Data[ManagedCredentialExpiryKey]) != expiresAt.Format(time.RFC3339) {
		t.Fatalf("secret data = %v, want the credential and expiry", secret.Data)
	}
	created, err = storeCredential(context.Background(), kube, "kos-system", []byte("kubeconfig-two"), time.Time{})
	if err != nil || created {
		t.Fatalf("storeCredential() = %v, %v, want the repeated write to replace the secret", created, err)
	}
	secret, _ = kube.CoreV1().Secrets("kos-system").Get(context.Background(), ManagedCredentialSecret, metav1.GetOptions{})
	if string(secret.Data[ManagedCredentialKey]) != "kubeconfig-two" {
		t.Fatalf("credential = %q, want the replacement token", secret.Data[ManagedCredentialKey])
	}
	if _, present := secret.Data[ManagedCredentialExpiryKey]; present {
		t.Fatal("a credential without an expiry kept the stored deadline")
	}

	failing := kubefake.NewSimpleClientset()
	failing.PrependReactor("create", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("write refused")
	})
	if _, err := storeCredential(context.Background(), failing, "kos-system", []byte("kubeconfig"), time.Time{}); err == nil || !strings.Contains(err.Error(), "write the managed-cluster credential") {
		t.Fatalf("storeCredential() error = %v, want the write failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestDiscoverResources__readsKernelDefinitionsAndNativeClasses(t *testing.T) {
	crd := unitCRD("widgets.kos.tsic.top", api.Group, "Widget", "widgets", apiextensionsv1.NamespaceScoped)
	extensions := apiextensionsfake.NewSimpleClientset(crd)
	kube := kubefake.NewSimpleClientset()
	discovery := kube.Discovery().(*fakediscovery.FakeDiscovery)
	discovery.Resources = []*metav1.APIResourceList{
		{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Kind: "ConfigMap", Verbs: metav1.Verbs{"get"}}}},
		{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment", Verbs: metav1.Verbs{"get"}}}},
		{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{{Name: "jobs", Kind: "Job", Verbs: metav1.Verbs{"get"}}}},
	}
	resources, err := discoverResources(context.Background(), extensions, kube)
	if err != nil {
		t.Fatalf("discoverResources(): %v", err)
	}
	if resources[schema.GroupKind{Group: api.Group, Kind: "Widget"}] != "widgets" {
		t.Fatalf("kernel resources = %v, want the served definition plural", resources)
	}
	for _, kind := range []schema.GroupKind{{Kind: "ConfigMap"}, {Group: "apps", Kind: "Deployment"}, {Group: "batch", Kind: "Job"}} {
		if resources[kind] == "" {
			t.Fatalf("resources = %v, want the native class %v", resources, kind)
		}
	}
	extensions.PrependReactor("list", "customresourcedefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list refused")
	})
	if _, err := discoverResources(context.Background(), extensions, kube); err == nil || !strings.Contains(err.Error(), "list the object definitions") {
		t.Fatalf("discoverResources() error = %v, want the definition list failure", err)
	}
}

// KOSD-TC-184 / KOSD-AC-84
func TestCredentialAndFailureErrors__nameTheInputs(t *testing.T) {
	expiresAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	expiry := (&ExpiryError{ExpiresAt: expiresAt}).Error()
	if !strings.Contains(expiry, expiresAt.Format(time.RFC3339)) || !strings.Contains(expiry, "renew") {
		t.Fatalf("ExpiryError = %q, want the deadline and the action", expiry)
	}
	mismatch := (&CredentialClusterMismatchError{Stored: "https://stored.test", Offered: "https://offered.test"}).Error()
	if !strings.Contains(mismatch, "https://stored.test") || !strings.Contains(mismatch, "https://offered.test") {
		t.Fatalf("CredentialClusterMismatchError = %q, want both addresses", mismatch)
	}
	injected := (&InjectedFailure{Point: StepDefinitions, Attempt: 2}).Error()
	if !strings.Contains(injected, StepDefinitions) || !strings.Contains(injected, "2") {
		t.Fatalf("InjectedFailure = %q, want the point and attempt", injected)
	}
	violation := Violation{
		Object:    v1beta1.ObjectRef{Group: "apps", Kind: "Deployment", Namespace: "apps", Name: "web"},
		Verb:      "update",
		Requester: "system:serviceaccount:kos-system:kos-installer",
	}
	if got := violation.String(); !strings.Contains(got, "web") || !strings.Contains(got, "update") || !strings.Contains(got, "kos-installer") {
		t.Fatalf("Violation.String() = %q, want the object, verb and requester", got)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestExtensionClasses__returnsTheComponentReadFailure(t *testing.T) {
	lists := []*metav1.APIResourceList{{GroupVersion: api.Group + "/v1beta1", APIResources: []metav1.APIResource{
		{Name: "systemcomponents", Kind: "SystemComponent", Verbs: metav1.Verbs{"get", "list", "watch"}},
	}}}
	component := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "SystemComponent",
		"metadata": map[string]any{"name": "desktop", "labels": map[string]any{markers.ManagedBy: write.ManagedByValue}},
		"spec":     map[string]any{"package": map[string]any{"reference": "test://desktop"}},
	}}
	world := newUnitWorld(t, lists, []runtime.Object{component}, nil, nil)
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner"},
		config: Config{Dynamic: world.dynamic, Artifacts: extension.MemoryArtifacts{}},
	}
	if _, err := installer.extensionClasses(context.Background()); err == nil || !strings.Contains(err.Error(), "read installed extension classes") {
		t.Fatalf("extensionClasses() error = %v, want the component read failure", err)
	}
	world.dynamic.PrependReactor("list", "systemcomponents", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list refused")
	})
	if _, err := ComponentClasses(context.Background(), world.dynamic, extension.MemoryArtifacts{"test://desktop": []byte("not a package")}); err == nil || !strings.Contains(err.Error(), "list system components") {
		t.Fatalf("ComponentClasses() error = %v, want the list failure", err)
	}
	world = newUnitWorld(t, lists, []runtime.Object{component}, nil, nil)
	if _, err := ComponentClasses(context.Background(), world.dynamic, extension.MemoryArtifacts{"test://desktop": []byte("not a package")}); err == nil || !strings.Contains(err.Error(), "read the package of component desktop") {
		t.Fatalf("ComponentClasses() error = %v, want the undecodable package failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestCreateNamespace__returnsTheNamespaceWriteFailure(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	world.dynamic.PrependReactor("create", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("create refused")
	})
	installer := &Installer{
		plan:   Plan{Mode: ModeExisting, Owner: "owner", Namespace: DefaultNamespace},
		config: Config{Dynamic: world.dynamic, Kube: unitKube{Interface: world.kube, discovery: world.discovery}},
	}
	if err := installer.createNamespace(context.Background()); err == nil || !strings.Contains(err.Error(), "create refused") {
		t.Fatalf("createNamespace() error = %v, want the write failure", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestDecodeInto__returnsTheEncodingFailure(t *testing.T) {
	installer := &Installer{config: Config{
		APIExtensions: apiextensionsfake.NewSimpleClientset(),
		Definitions: unitDefinitions{items: []*unstructured.Unstructured{{Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
			"metadata": map[string]any{"name": "bad.example.test", "labels": (func())(nil)},
		}}}},
	}}
	if err := installer.createDefinitions(context.Background()); err == nil || !strings.Contains(err.Error(), "encode CustomResourceDefinition") {
		t.Fatalf("createDefinitions() error = %v, want the encoding failure", err)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestInjections__refuseMalformedTextAndAnUncountedPoint(t *testing.T) {
	if _, err := ParseInjections("definitions"); err == nil || !strings.Contains(err.Error(), "names no hit count") {
		t.Fatalf("ParseInjections() error = %v, want the missing count named", err)
	}
	injections, err := ParseInjections(" , control-plane=1, ")
	if err != nil || len(injections) != 1 || injections[0].Point != StepControlPlane {
		t.Fatalf("ParseInjections() = %+v, %v, want the empty entries skipped", injections, err)
	}
	if err := ValidateInjections([]Injection{{Point: StepDefinitions, Hit: 0}}); err == nil || !strings.Contains(err.Error(), "at least one") {
		t.Fatalf("ValidateInjections() error = %v, want the hit count refused", err)
	}
	var injector *Injector
	if err := injector.At(StepDefinitions); err != nil {
		t.Fatalf("nil Injector.At() = %v, want no injection", err)
	}
}

// KOSD-TC-54 / KOSD-AC-27
func TestRunStep__returnsTheAfterStepFailure(t *testing.T) {
	world := edgeWorld(t)
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Snapshotter = &unitSnapshots{}
	config.AfterStep = func(_ context.Context, step string) error {
		if step == StepNamespace {
			return errors.New("observer refused")
		}
		return nil
	}
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}
	result, err := runner.Install(context.Background())
	if err == nil || !strings.Contains(err.Error(), "observer refused") {
		t.Fatalf("install error = %v, want the after-step failure", err)
	}
	if result.StoppedAt != StepNamespace || !result.RolledBack {
		t.Fatalf("result = %+v, want the run stopped at %q and rolled back", result, StepNamespace)
	}
}

// KOSD-TC-158 / KOSD-AC-73
func TestExternalInstall__stopsAtTheCredentialInjectionPoint(t *testing.T) {
	managed := edgeWorld(t)
	control := newUnitWorld(t, unitResources(), nil, nil, nil)
	config := managed.installConfig(Plan{
		Mode: ModeExternal, Owner: "owner", Namespace: DefaultNamespace, Applications: []string{"shop"},
		Managed: ManagedEndpoint{Server: "https://managed.test"},
	})
	config.ExternalAccounts = &unitExternalAccounts{}
	config.ControlPlaneCluster = &Cluster{Dynamic: control.dynamic, Kube: control.kube, APIExtensions: control.extensions}
	config.Snapshotter = &unitSnapshots{}
	config.Injections = []Injection{{Point: StepCredential, Hit: 1}}
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}
	result, err := runner.InstallExternal(context.Background())
	var injected *InjectedFailure
	if !errors.As(err, &injected) || injected.Point != StepCredential {
		t.Fatalf("install error = %v, want the injected failure at %q", err, StepCredential)
	}
	if result.StoppedAt != StepCredential || !result.RolledBack {
		t.Fatalf("result = %+v, want the run stopped at the credential step and rolled back", result)
	}
}
