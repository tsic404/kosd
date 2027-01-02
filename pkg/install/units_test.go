package install

import (
	"context"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/identity"
)

// unitDiscovery answers discovery from a fixed resource list: the dynamic
// fakes the unit tests run against serve exactly these resources, and the
// install window must judge the same shape a API server would report.
type unitDiscovery struct {
	discovery.DiscoveryInterfaces
	lists []*metav1.APIResourceList
	err   error
}

// ServerPreferredResourcesWithContext returns the fixed lists.
func (d unitDiscovery) ServerPreferredResourcesWithContext(context.Context) ([]*metav1.APIResourceList, error) {
	return d.lists, d.err
}

// ServerPreferredResources returns the fixed lists.
func (d unitDiscovery) ServerPreferredResources() ([]*metav1.APIResourceList, error) {
	return d.lists, d.err
}

// ServerGroupsAndResourcesWithContext returns the fixed lists with their groups.
func (d unitDiscovery) ServerGroupsAndResourcesWithContext(context.Context) ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	return d.ServerGroupsAndResources()
}

// ServerGroupsAndResources returns the fixed lists with their groups.
func (d unitDiscovery) ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	if d.err != nil {
		return nil, nil, d.err
	}
	groups := make([]*metav1.APIGroup, 0, len(d.lists))
	for _, list := range d.lists {
		groupVersion, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			return nil, nil, err
		}
		if groupVersion.Group == "" {
			continue
		}
		groups = append(groups, &metav1.APIGroup{
			Name:     groupVersion.Group,
			Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: list.GroupVersion, Version: groupVersion.Version}},
		})
	}
	return groups, d.lists, nil
}

// ServerResourcesForGroupVersionWithContext returns one fixed list.
func (d unitDiscovery) ServerResourcesForGroupVersionWithContext(_ context.Context, groupVersion string) (*metav1.APIResourceList, error) {
	return d.ServerResourcesForGroupVersion(groupVersion)
}

// ServerResourcesForGroupVersion returns one fixed list.
func (d unitDiscovery) ServerResourcesForGroupVersion(groupVersion string) (*metav1.APIResourceList, error) {
	for _, list := range d.lists {
		if list.GroupVersion == groupVersion {
			return list, nil
		}
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "resources"}, groupVersion)
}

// unitKube serves the fake API surface with the unit discovery answer.
type unitKube struct {
	kubernetes.Interface
	discovery unitDiscovery
}

// Discovery returns the fixed discovery answer.
func (k unitKube) Discovery() discovery.DiscoveryInterfaces { return k.discovery }

// unitWorld is one fake cluster: the dynamic and typed clients share the
// resource shape discovery reports, so settle and snapshot see what the
// installation wrote.
type unitWorld struct {
	dynamic    *dynamicfake.FakeDynamicClient
	kube       *kubefake.Clientset
	extensions *apiextensionsfake.Clientset
	discovery  unitDiscovery
}

// unitResources is the discovered shape of the install tests: the kernel
// Application class, which is all the empty window settle needs to observe.
func unitResources() []*metav1.APIResourceList {
	return []*metav1.APIResourceList{{
		GroupVersion: api.Group + "/" + v1beta1.GroupVersion.Version,
		APIResources: []metav1.APIResource{
			{Name: "applications", Kind: "Application", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
		},
	}}
}

// unitListKinds maps every discovered resource to its list kind, so the fake
// dynamic client can list what discovery advertised.
func unitListKinds(lists []*metav1.APIResourceList) map[schema.GroupVersionResource]string {
	kinds := make(map[schema.GroupVersionResource]string)
	for _, list := range lists {
		groupVersion, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			continue
		}
		for _, resource := range list.APIResources {
			if len(resource.Verbs) == 0 && resource.Kind == "" {
				continue
			}
			kinds[schema.GroupVersionResource{
				Group: groupVersion.Group, Version: groupVersion.Version, Resource: resource.Name,
			}] = resource.Kind + "List"
		}
	}
	return kinds
}

// newUnitWorld builds one fake cluster from the discovered resources and the
// seeded objects of each client.
func newUnitWorld(t *testing.T, lists []*metav1.APIResourceList, dynamicObjects, kubeObjects, extensionObjects []runtime.Object) *unitWorld {
	t.Helper()
	return &unitWorld{
		dynamic:    dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), unitListKinds(lists), dynamicObjects...),
		kube:       kubefake.NewSimpleClientset(kubeObjects...),
		extensions: apiextensionsfake.NewSimpleClientset(extensionObjects...),
		discovery:  unitDiscovery{lists: lists},
	}
}

// installConfig wires a valid installation around one fake cluster.
func (w *unitWorld) installConfig(plan Plan) Config {
	return Config{
		Plan:          plan,
		Dynamic:       w.dynamic,
		Kube:          unitKube{Interface: w.kube, discovery: w.discovery},
		APIExtensions: w.extensions,
		Definitions:   unitDefinitions{},
		Accounts:      unitAccounts{bootstrap: identity.Bootstrap{Username: "owner", Created: true, OneTimePassword: "one-time"}},
	}
}

// unitAccounts is the account service double: it reports the first Owner and
// its one-time password the installation keeps for its output.
type unitAccounts struct {
	bootstrap identity.Bootstrap
	err       error
}

// BootstrapOwner returns the fixed first Owner.
func (a unitAccounts) BootstrapOwner(context.Context, string) (identity.Bootstrap, error) {
	return a.bootstrap, a.err
}

// unitExternalAccounts is the external form's account service double; the
// opened flag records that the claim window was opened only after the run.
type unitExternalAccounts struct {
	bootstrap  identity.Bootstrap
	prepareErr error
	openErr    error
	opened     bool
}

// PrepareFirstOwner returns the fixed first Owner without a password.
func (a *unitExternalAccounts) PrepareFirstOwner(context.Context, string) (identity.Bootstrap, error) {
	return a.bootstrap, a.prepareErr
}

// OpenBootstrapWindow records the completed installation.
func (a *unitExternalAccounts) OpenBootstrapWindow(context.Context) error {
	a.opened = true
	return a.openErr
}

// unitDefinitions serves the release's object definition manifests.
type unitDefinitions struct {
	items []*unstructured.Unstructured
	err   error
}

// Definitions returns the fixed manifests.
func (d unitDefinitions) Definitions(context.Context) ([]*unstructured.Unstructured, error) {
	return d.items, d.err
}

// unitReady is one readiness check.
type unitReady struct{ err error }

// Ready reports the fixed readiness.
func (r unitReady) Ready(context.Context) error { return r.err }

// unitProvisioner is the bootstrap double.
type unitProvisioner struct{ err error }

// Provision reports the fixed result.
func (p unitProvisioner) Provision(context.Context, int) error { return p.err }

// unitNodes reports the joined bootstrap nodes.
type unitNodes struct {
	nodes []string
	err   error
}

// ReadyNodes returns the fixed node list.
func (n unitNodes) ReadyNodes(context.Context) ([]string, error) { return n.nodes, n.err }

// unitAudit answers the writes of the window and captures the range.
type unitAudit struct {
	events   []AuditEvent
	err      error
	from, to time.Time
	calls    int
}

// Events returns the fixed writes and records the measured range.
func (a *unitAudit) Events(_ context.Context, from, to time.Time) ([]AuditEvent, error) {
	a.calls++
	a.from, a.to = from, to
	return a.events, a.err
}

// unitSnapshots serves one snapshot per call and can fail chosen calls.
type unitSnapshots struct {
	snapshots []*Snapshot
	errs      []error
	calls     int
}

// Take returns the next snapshot or its configured error.
func (s *unitSnapshots) Take(context.Context) (*Snapshot, error) {
	index := s.calls
	s.calls++
	if index < len(s.errs) && s.errs[index] != nil {
		return nil, s.errs[index]
	}
	if index < len(s.snapshots) {
		return s.snapshots[index], nil
	}
	return &Snapshot{At: time.Now(), Objects: map[ObjectKey]ObjectState{}}, nil
}

// unitCaller makes the fake API server answer a SelfSubjectReview with one
// identity, which is what CallerIdentity reads.
func unitCaller(kube *kubefake.Clientset, username string, err error) {
	kube.PrependReactor("create", "selfsubjectreviews", func(clienttesting.Action) (bool, runtime.Object, error) {
		if err != nil {
			return true, nil, err
		}
		return true, &authv1.SelfSubjectReview{
			Status: authv1.SelfSubjectReviewStatus{UserInfo: authv1.UserInfo{Username: username}},
		}, nil
	})
}

// unitCRD builds one typed definition the installation applies.
func unitCRD(name, group, kind, plural string, scope apiextensionsv1.ResourceScope) *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apiextensions.k8s.io/v1", Kind: "CustomResourceDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: group,
			Scope: scope,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: plural, Singular: kind, Kind: kind},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{Name: "v1", Served: true, Storage: true, Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object"},
				}},
			},
		},
	}
}

// unitEstablished marks a definition as served.
func unitEstablished(crd *apiextensionsv1.CustomResourceDefinition) *apiextensionsv1.CustomResourceDefinition {
	crd.Status.Conditions = []apiextensionsv1.CustomResourceDefinitionCondition{
		{Type: apiextensionsv1.Established, Status: apiextensionsv1.ConditionTrue},
	}
	return crd
}

// unitDefinitionManifest converts a typed definition to the release's
// unstructured manifest.
func unitDefinitionManifest(t *testing.T, crd *apiextensionsv1.CustomResourceDefinition) *unstructured.Unstructured {
	t.Helper()
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(crd)
	if err != nil {
		t.Fatalf("convert definition %s: %v", crd.Name, err)
	}
	object := &unstructured.Unstructured{Object: raw}
	object.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	object.SetName(crd.Name)
	return object
}

// unitServeEstablished makes the fake apiextensions server report a definition
// as established once it exists, the way the API server does after it starts
// serving the schema.
func unitServeEstablished(client *apiextensionsfake.Clientset) {
	gvr := schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	client.PrependReactor("get", "customresourcedefinitions", func(action clienttesting.Action) (bool, runtime.Object, error) {
		get := action.(clienttesting.GetAction)
		object, err := client.Tracker().Get(gvr, "", get.GetName())
		if err != nil {
			return true, nil, err
		}
		crd := object.(*apiextensionsv1.CustomResourceDefinition).DeepCopy()
		return true, unitEstablished(crd), nil
	})
}

// namespaceObject builds one namespace manifest.
func namespaceObject(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace",
		"metadata": map[string]any{"name": name},
	}}
}

// nestedString reads one nested string field of a rendered object.
func nestedString(t *testing.T, object *unstructured.Unstructured, path ...string) string {
	t.Helper()
	value, found, err := unstructured.NestedString(object.Object, path...)
	if err != nil || !found {
		t.Fatalf("read %v: found=%v err=%v", path, found, err)
	}
	return value
}

// unitContainer reads the single control-plane container of one workload.
func unitContainer(t *testing.T, object *unstructured.Unstructured) map[string]any {
	t.Helper()
	containers := nestedSlice(t, object, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("workload carries %d containers, want one", len(containers))
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("container = %v, want an object", containers[0])
	}
	return container
}

// unitContainerString reads one string field of the control-plane container.
func unitContainerString(t *testing.T, object *unstructured.Unstructured, field string) string {
	t.Helper()
	value, ok := unitContainer(t, object)[field].(string)
	if !ok {
		t.Fatalf("container field %q = %v, want a string", field, unitContainer(t, object)[field])
	}
	return value
}

// unitEnvValue reads one environment value of the control-plane container.
func unitEnvValue(t *testing.T, object *unstructured.Unstructured, name string) string {
	t.Helper()
	entries, _ := unitContainer(t, object)["env"].([]any)
	for _, entry := range entries {
		variable, _ := entry.(map[string]any)
		if variable["name"] == name {
			value, _ := variable["value"].(string)
			return value
		}
	}
	t.Fatalf("container carries no environment variable %q", name)
	return ""
}

// unitArgValue reads the value following one flag of the control-plane
// container arguments.
func unitArgValue(t *testing.T, object *unstructured.Unstructured, flag string) string {
	t.Helper()
	entries, _ := unitContainer(t, object)["args"].([]any)
	for index := 0; index < len(entries); index++ {
		value, _ := entries[index].(string)
		if value != flag {
			continue
		}
		if index+1 >= len(entries) {
			t.Fatalf("container flag %q carries no value", flag)
		}
		next, _ := entries[index+1].(string)
		return next
	}
	t.Fatalf("container carries no argument %q", flag)
	return ""
}
