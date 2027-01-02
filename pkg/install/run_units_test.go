package install

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/identity"
)

// unitGet reads one object from the fake dynamic client.
func unitGet(t *testing.T, client dynamic.Interface, resource schema.GroupVersionResource, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	var reader dynamic.ResourceInterface = client.Resource(resource)
	if namespace != "" {
		reader = client.Resource(resource).Namespace(namespace)
	}
	object, err := reader.Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read %s %s/%s: %v", resource.Resource, namespace, name, err)
	}
	return object
}

// unitMissing reports whether one object is absent from the fake dynamic client.
func unitMissing(t *testing.T, client dynamic.Interface, resource schema.GroupVersionResource, namespace, name string) bool {
	t.Helper()
	var reader dynamic.ResourceInterface = client.Resource(resource)
	if namespace != "" {
		reader = client.Resource(resource).Namespace(namespace)
	}
	_, err := reader.Get(context.Background(), name, metav1.GetOptions{})
	return apierrors.IsNotFound(err)
}

// KOSD-TC-97 / KOSD-AC-49
func TestNew__refusesIncompleteWiring(t *testing.T) {
	base := func() Config {
		return Config{
			Plan:          Plan{Mode: ModeExisting, Owner: "owner"},
			Dynamic:       newUnitWorld(t, unitResources(), nil, nil, nil).dynamic,
			Kube:          kubefake.NewSimpleClientset(),
			APIExtensions: newUnitWorld(t, unitResources(), nil, nil, nil).extensions,
			Definitions:   unitDefinitions{},
			Accounts:      unitAccounts{},
		}
	}
	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{name: "no dynamic client", mutate: func(c *Config) { c.Dynamic = nil }, want: "dynamic client"},
		{name: "no kubernetes client", mutate: func(c *Config) { c.Kube = nil }, want: "kubernetes client"},
		{name: "no definitions", mutate: func(c *Config) { c.Definitions = nil }, want: "object definitions"},
		{name: "no apiextensions client", mutate: func(c *Config) { c.APIExtensions = nil }, want: "apiextensions client"},
		{name: "no accounts", mutate: func(c *Config) { c.Accounts = nil }, want: "account service"},
		{name: "bootstrap without provisioner", mutate: func(c *Config) {
			c.Plan = Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 1}
			c.Accounts = unitAccounts{}
		}, want: "provisioner"},
		{name: "bootstrap without nodes", mutate: func(c *Config) {
			c.Plan = Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 1}
			c.Provisioner = unitProvisioner{}
			c.Accounts = unitAccounts{}
		}, want: "node source"},
		{name: "external without claim window", mutate: func(c *Config) {
			c.Plan = Plan{Mode: ModeExternal, Owner: "owner", Managed: ManagedEndpoint{Server: "https://managed.test"}}
			c.Accounts = nil
			c.ControlPlaneCluster = &Cluster{}
		}, want: "claim-window account service"},
		{name: "external without control-plane cluster", mutate: func(c *Config) {
			c.Plan = Plan{Mode: ModeExternal, Owner: "owner", Managed: ManagedEndpoint{Server: "https://managed.test"}}
			c.Accounts = nil
			c.ExternalAccounts = &unitExternalAccounts{}
		}, want: "control-plane cluster"},
		{name: "existing form with a control-plane cluster", mutate: func(c *Config) {
			c.ControlPlaneCluster = &Cluster{}
		}, want: "runs its control plane in the cluster it reconciles"},
		{name: "unknown injection point", mutate: func(c *Config) {
			c.Injections = []Injection{{Point: "nowhere", Hit: 1}}
		}, want: "not an install step"},
		{name: "unknown install form", mutate: func(c *Config) {
			c.Plan = Plan{Mode: "somewhere", Owner: "owner"}
		}, want: "not an installation form"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			config := base()
			testCase.mutate(&config)
			_, err := New(config)
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("New() error = %v, want one naming %q", err, testCase.want)
			}
		})
	}
}

// KOSD-TC-97 / KOSD-AC-49 / KOSD-TC-158 / KOSD-AC-73
func TestExistingInstall__writesRenderedObjectsAndReportsEveryStep(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	audit := &unitAudit{}
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Ready = unitReady{}.Ready
	config.Audit = audit
	config.QuietWindow = time.Millisecond
	config.Clock = func() time.Time { return clock }
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Install(context.Background())
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	wantSteps := []string{StepPreflight, StepNamespace, StepDefinitions, StepPermissions, StepControlPlane, StepReady, StepFirstOwner}
	if !reflect.DeepEqual(result.Steps, wantSteps) {
		t.Fatalf("steps = %v, want %v", result.Steps, wantSteps)
	}
	if result.Mode != ModeExisting || result.Namespace != DefaultNamespace || result.Owner != "owner" {
		t.Fatalf("result = %+v, want the existing-form installation", result)
	}
	if result.OneTimePassword != "one-time" || !result.ControlPlaneReady || result.StoppedAt != "" || result.RolledBack {
		t.Fatalf("result = %+v, want a completed single-owner run", result)
	}
	if !result.Window.Measured || !result.Window.Passed {
		t.Fatalf("window = %+v, want a measured pass", result.Window)
	}
	if !audit.from.Equal(clock) || !audit.to.Equal(clock.Add(time.Second)) {
		t.Fatalf("audit range = %s..%s, want %s..%s", audit.from, audit.to, clock, clock.Add(time.Second))
	}

	namespace := schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	if got := unitGet(t, world.dynamic, namespace, "", DefaultNamespace); got.GetName() != DefaultNamespace {
		t.Fatalf("namespace = %v, want %s created", got, DefaultNamespace)
	}
	serviceAccount := schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
	unitGet(t, world.dynamic, serviceAccount, DefaultNamespace, ControlPlaneServiceAccount)
	clusterRole := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	unitGet(t, world.dynamic, clusterRole, "", ControlPlaneName)
	role := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	for _, namespaceName := range []string{DefaultNamespace, "shop"} {
		unitGet(t, world.dynamic, role, namespaceName, ControlPlaneName)
	}
	deploymentResource := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	deployment := unitGet(t, world.dynamic, deploymentResource, DefaultNamespace, ControlPlaneName)
	if got := nestedString(t, deployment, "spec", "template", "spec", "serviceAccountName"); got != ControlPlaneServiceAccount {
		t.Fatalf("deployment identity = %q, want %q", got, ControlPlaneServiceAccount)
	}
	if got := unitContainerString(t, deployment, "image"); got != DefaultImage {
		t.Fatalf("deployment image = %q, want the pinned %q", got, DefaultImage)
	}
	if replicas, _, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas"); replicas != 1 {
		t.Fatalf("deployment replicas = %d, want one", replicas)
	}
	claimResource := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
	unitGet(t, world.dynamic, claimResource, DefaultNamespace, DataClaimName)
	serviceResource := schema.GroupVersionResource{Version: "v1", Resource: "services"}
	unitGet(t, world.dynamic, serviceResource, DefaultNamespace, ControlPlaneName)
}

// KOSD-TC-54 / KOSD-AC-27 (C-58 injection and rollback)
func TestExistingInstall__rollsBackEveryCreatedObjectAfterInjectedFailure(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	unitServeEstablished(world.extensions)
	crd := unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.NamespaceScoped)
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Definitions = unitDefinitions{items: []*unstructured.Unstructured{unitDefinitionManifest(t, crd)}}
	config.Injections = []Injection{{Point: StepFirstOwner, Hit: 1}}
	config.Audit = &unitAudit{}
	config.QuietWindow = time.Millisecond
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Install(context.Background())
	var injected *InjectedFailure
	if !errors.As(err, &injected) || injected.Point != StepFirstOwner {
		t.Fatalf("install error = %v, want the injected failure at %q", err, StepFirstOwner)
	}
	if result.StoppedAt != StepFirstOwner || !result.RolledBack {
		t.Fatalf("result = %+v, want the run stopped at %q and rolled back", result, StepFirstOwner)
	}
	if containsString(result.Steps, StepFirstOwner) {
		t.Fatalf("steps = %v, want the injected step absent", result.Steps)
	}

	deploymentResource := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	if !unitMissing(t, world.dynamic, deploymentResource, DefaultNamespace, ControlPlaneName) {
		t.Fatal("the deployment survived the rollback")
	}
	serviceResource := schema.GroupVersionResource{Version: "v1", Resource: "services"}
	if !unitMissing(t, world.dynamic, serviceResource, DefaultNamespace, ControlPlaneName) {
		t.Fatal("the service survived the rollback")
	}
	serviceAccount := schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
	if !unitMissing(t, world.dynamic, serviceAccount, DefaultNamespace, ControlPlaneServiceAccount) {
		t.Fatal("the service account survived the rollback")
	}
	clusterRole := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	if !unitMissing(t, world.dynamic, clusterRole, "", ControlPlaneName) {
		t.Fatal("the cluster role survived the rollback")
	}
	if _, err := world.extensions.ApiextensionsV1().CustomResourceDefinitions().Get(context.Background(), crd.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("object definition error = %v, want it removed by the rollback", err)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestExistingInstall__createsNothingWhenPreflightFindsNoApplicationNamespace(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Install(context.Background())
	if err == nil || !strings.Contains(err.Error(), `declared namespace "shop" does not exist`) {
		t.Fatalf("install error = %v, want the missing application namespace", err)
	}
	if result.StoppedAt != StepPreflight || len(result.Steps) != 0 {
		t.Fatalf("result = %+v, want the run stopped before any step", result)
	}
	serviceAccount := schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
	if !unitMissing(t, world.dynamic, serviceAccount, DefaultNamespace, ControlPlaneServiceAccount) {
		t.Fatal("the failed preflight still wrote a service account")
	}
}

// KOSD-TC-120 / KOSD-AC-59 / KOSD-TC-87 / KOSD-AC-43
func TestExistingInstall__reportsAnUnmeasuredWindowWithoutAudit(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Audit = nil
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Install(context.Background())
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	if result.Window.Measured || result.Window.Passed {
		t.Fatalf("window = %+v, want unmeasured and not passed", result.Window)
	}
	if result.Window.Reason != ErrAuditUnavailable.Error() {
		t.Fatalf("window reason = %q, want %q", result.Window.Reason, ErrAuditUnavailable.Error())
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestExistingInstall__failsTheWindowWhenTheAfterSnapshotFails(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	config := world.installConfig(Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}})
	config.Audit = &unitAudit{}
	config.QuietWindow = time.Millisecond
	config.Snapshotter = &unitSnapshots{
		snapshots: []*Snapshot{{}, {}},
		errs:      []error{nil, errors.New("snapshot broke")},
	}
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Install(context.Background())
	if err == nil || !strings.Contains(err.Error(), "snapshot after install") {
		t.Fatalf("install error = %v, want the after-snapshot failure", err)
	}
	if !result.Window.Measured || result.Window.Passed {
		t.Fatalf("window = %+v, want measured and failed", result.Window)
	}
	if !strings.Contains(result.Window.Reason, "snapshot after install") {
		t.Fatalf("window reason = %q, want the snapshot failure", result.Window.Reason)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestBootstrapInstall__waitsForTheDeclaredNodeCount(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	config := world.installConfig(Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 2, Applications: []string{"shop"}})
	config.Provisioner = unitProvisioner{}
	config.Nodes = unitNodes{nodes: []string{"node-a", "node-b"}}
	config.NodeTimeout = time.Second
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Bootstrap(context.Background())
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	if result.Nodes != 2 {
		t.Fatalf("nodes = %d, want the declared two", result.Nodes)
	}
	if len(result.Steps) < 2 || result.Steps[0] != StepProvision || result.Steps[1] != StepNodes {
		t.Fatalf("steps = %v, want provision and nodes first", result.Steps)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestBootstrapInstall__stopsWhenTheNodeCountNeverMatches(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	unitCaller(world.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	config := world.installConfig(Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 2})
	config.Provisioner = unitProvisioner{}
	config.Nodes = unitNodes{nodes: []string{"node-a"}}
	config.NodeTimeout = time.Millisecond
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Bootstrap(context.Background())
	if err == nil || !strings.Contains(err.Error(), "bootstrap declares 2 nodes") {
		t.Fatalf("bootstrap error = %v, want the unmet node count", err)
	}
	if result.StoppedAt != StepNodes || !reflect.DeepEqual(result.Steps, []string{StepProvision}) {
		t.Fatalf("result = %+v, want the run stopped at %q", result, StepNodes)
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestBootstrapInstall__stopsWhenProvisioningFails(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, nil, nil)
	config := world.installConfig(Plan{Mode: ModeBootstrap, Owner: "owner", Nodes: 1})
	config.Provisioner = unitProvisioner{err: errors.New("no kernel")}
	config.Nodes = unitNodes{}
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.Bootstrap(context.Background())
	if err == nil || !strings.Contains(err.Error(), "no kernel") {
		t.Fatalf("bootstrap error = %v, want the provisioning failure", err)
	}
	if result.StoppedAt != StepProvision || len(result.Steps) != 0 {
		t.Fatalf("result = %+v, want the run stopped at provisioning", result)
	}
}

// KOSD-TC-158 / KOSD-AC-73
func TestExternalInstall__keepsWorkloadAndCredentialOnTheControlPlaneCluster(t *testing.T) {
	managed := newUnitWorld(t, unitResources(), nil, []runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}},
	}, nil)
	control := newUnitWorld(t, unitResources(), nil, nil, nil)
	unitCaller(managed.kube, "system:serviceaccount:kos-system:kos-installer", nil)
	expiresAt := time.Date(2027, 11, 1, 12, 0, 0, 0, time.UTC)
	tokenRequests := 0
	managed.kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok || create.GetSubresource() != "token" {
			return false, nil, nil
		}
		request, ok := create.GetObject().(*authv1.TokenRequest)
		if !ok {
			return false, nil, nil
		}
		tokenRequests++
		request.Status = authv1.TokenRequestStatus{Token: "managed-token", ExpirationTimestamp: metav1.NewTime(expiresAt)}
		return true, request, nil
	})
	accounts := &unitExternalAccounts{bootstrap: identity.Bootstrap{Username: "owner"}}
	config := managed.installConfig(Plan{
		Mode: ModeExternal, Owner: "owner", Applications: []string{"shop"},
		Managed: ManagedEndpoint{Server: "https://managed.test", Authority: []byte("test-ca")},
	})
	config.ExternalAccounts = accounts
	config.ControlPlaneCluster = &Cluster{
		Dynamic: control.dynamic, Kube: control.kube, APIExtensions: control.extensions,
	}
	config.Audit = &unitAudit{}
	config.QuietWindow = time.Millisecond
	runner, err := New(config)
	if err != nil {
		t.Fatalf("build the installer: %v", err)
	}

	result, err := runner.InstallExternal(context.Background())
	if err != nil {
		t.Fatalf("install external: %v", err)
	}
	if tokenRequests != 1 {
		t.Fatalf("token requests = %d, want one for the control-plane identity", tokenRequests)
	}
	if !accounts.opened {
		t.Fatal("the first-Owner claim window was not opened after the completed installation")
	}
	if result.OneTimePassword != "" {
		t.Fatalf("one-time password = %q, want none for the external form", result.OneTimePassword)
	}
	if result.OwnerClaim.URL != DefaultAddress+identity.BootstrapOwnerPath || result.OwnerClaim.Instruction == "" {
		t.Fatalf("owner claim = %+v, want the claim address and instruction", result.OwnerClaim)
	}

	deploymentResource := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	deployment := unitGet(t, control.dynamic, deploymentResource, DefaultNamespace, ControlPlaneName)
	if got := unitArgValue(t, deployment, "-kubeconfig"); got != ManagedCredentialDirectory+"/"+ManagedCredentialKey {
		t.Fatalf("-kubeconfig = %q, want the mounted managed credential", got)
	}
	if !unitMissing(t, managed.dynamic, deploymentResource, DefaultNamespace, ControlPlaneName) {
		t.Fatal("the managed cluster received the control-plane workload")
	}
	claimResource := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
	unitGet(t, control.dynamic, claimResource, DefaultNamespace, DataClaimName)

	secret, err := control.kube.CoreV1().Secrets(DefaultNamespace).Get(context.Background(), ManagedCredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored credential: %v", err)
	}
	if string(secret.Data[ManagedCredentialKey]) == "" {
		t.Fatal("the stored credential carries no kubeconfig")
	}
	if got := string(secret.Data[ManagedCredentialExpiryKey]); got != expiresAt.Format(time.RFC3339) {
		t.Fatalf("credential expiry = %q, want %q", got, expiresAt.Format(time.RFC3339))
	}
}

// KOSD-TC-97 / KOSD-AC-49
func TestCreateDefinitions__appliesEstablishedManifestsAndRejectsSchemaDrift(t *testing.T) {
	newDefinition := func() *apiextensionsv1.CustomResourceDefinition {
		return unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.NamespaceScoped)
	}
	cases := []struct {
		name    string
		seeded  []runtime.Object
		items   []*unstructured.Unstructured
		source  error
		reactor func(*apiextensionsfake.Clientset)
		wantErr string
		created bool
	}{
		{
			name:    "creates a new definition",
			items:   []*unstructured.Unstructured{unitDefinitionManifest(t, newDefinition())},
			reactor: unitServeEstablished,
			created: true,
		},
		{
			name:   "accepts the identical stored definition",
			seeded: []runtime.Object{unitEstablished(newDefinition())},
			items:  []*unstructured.Unstructured{unitDefinitionManifest(t, unitEstablished(newDefinition()))},
		},
		{
			name:    "refuses a stored definition with another scope",
			seeded:  []runtime.Object{unitEstablished(newDefinition())},
			items:   []*unstructured.Unstructured{unitDefinitionManifest(t, unitCRD("widgets.example.test", "example.test", "Widget", "widgets", apiextensionsv1.ClusterScoped))},
			wantErr: "differs from the release",
		},
		{
			name: "refuses an undecodable manifest",
			items: []*unstructured.Unstructured{{Object: map[string]any{
				"apiVersion": "apiextensions.k8s.io/v1",
				"kind":       "CustomResourceDefinition",
				"metadata":   map[string]any{"name": "bad.example.test"},
				"spec":       "not-an-object",
			}}},
			wantErr: "decode CustomResourceDefinition",
		},
		{
			name:    "propagates the definition source error",
			source:  errors.New("release unreadable"),
			wantErr: "release unreadable",
		},
		{
			name:  "refuses a create failure",
			items: []*unstructured.Unstructured{unitDefinitionManifest(t, newDefinition())},
			reactor: func(client *apiextensionsfake.Clientset) {
				client.PrependReactor("create", "customresourcedefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("apiserver refused")
				})
			},
			wantErr: "apiserver refused",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			extensions := apiextensionsfake.NewSimpleClientset(testCase.seeded...)
			if testCase.reactor != nil {
				testCase.reactor(extensions)
			}
			installer := &Installer{config: Config{APIExtensions: extensions, Definitions: unitDefinitions{items: testCase.items, err: testCase.source}}}
			err := installer.createDefinitions(context.Background())
			if testCase.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
					t.Fatalf("createDefinitions() error = %v, want one naming %q", err, testCase.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("createDefinitions(): %v", err)
			}
			if testCase.created != (len(installer.created) == 1) {
				t.Fatalf("created = %+v, want created=%v", installer.created, testCase.created)
			}
		})
	}
}

// KOSD-TC-158 / KOSD-AC-73
func TestCRDDirectory__ordersManifestsAndSkipsNonDefinitions(t *testing.T) {
	files := fstest.MapFS{
		"crds/b.yaml":    {Data: []byte("apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: a.example.test\n")},
		"crds/a.yaml":    {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: ignored\n---\napiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: b.example.test\n")},
		"crds/notes.txt": {Data: []byte("not a manifest")},
	}
	definitions, err := CRDDirectory{FS: files, Dir: "crds"}.Definitions(context.Background())
	if err != nil {
		t.Fatalf("read definitions: %v", err)
	}
	if len(definitions) != 2 || definitions[0].GetName() != "a.example.test" || definitions[1].GetName() != "b.example.test" {
		t.Fatalf("definitions = %v, want the two CRDs ordered by name", definitions)
	}
	if _, err := (CRDDirectory{}).Definitions(context.Background()); err == nil || !strings.Contains(err.Error(), "filesystem") {
		t.Fatalf("empty directory source error = %v, want a filesystem requirement", err)
	}
	if _, err := (CRDDirectory{FS: files, Dir: "missing"}).Definitions(context.Background()); err == nil {
		t.Fatal("a missing definition directory was accepted")
	}
	malformed := fstest.MapFS{"crds/bad.yaml": {Data: []byte("kind: [")}}
	if _, err := (CRDDirectory{FS: malformed, Dir: "crds"}).Definitions(context.Background()); err == nil {
		t.Fatal("a malformed definition manifest was accepted")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestCallerIdentity__readsTheServerReviewedIdentity(t *testing.T) {
	client := kubefake.NewSimpleClientset()
	unitCaller(client, "kubernetes-admin", nil)
	username, err := CallerIdentity(context.Background(), client)
	if err != nil || username != "kubernetes-admin" {
		t.Fatalf("CallerIdentity() = %q, %v, want the reviewed identity", username, err)
	}
	if _, err := CallerIdentity(context.Background(), nil); err == nil {
		t.Fatal("CallerIdentity() accepted a nil client")
	}
	failing := kubefake.NewSimpleClientset()
	unitCaller(failing, "", errors.New("server down"))
	if _, err := CallerIdentity(context.Background(), failing); err == nil || !strings.Contains(err.Error(), "read the installation identity") {
		t.Fatalf("CallerIdentity() error = %v, want the review failure", err)
	}
	if _, err := CallerIdentity(context.Background(), kubefake.NewSimpleClientset()); err == nil {
		t.Fatal("CallerIdentity() accepted an empty identity")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSubjects__sortsConfiguredCallerAndNamespaceIdentities(t *testing.T) {
	installer := &Installer{
		plan:   Plan{Namespace: DefaultNamespace},
		config: Config{Subjects: []string{"b", "a", "b", ""}},
		caller: "z",
	}
	got := installer.subjects()
	want := []string{"a", "b", "system:serviceaccount:kos-system:kos-control-plane", "system:serviceaccount:kos-system:kos-installer", "z"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("subjects() = %v, want %v", got, want)
	}
}
