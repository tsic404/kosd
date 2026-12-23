package windowrouting

import (
	"context"
	"fmt"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
)

// ClusterRoutingReader reads the authoritative ConfigMap/kosd-window-routing
// snapshot by name on every call (KOSD-C-130). The control plane never writes
// this object.
type ClusterRoutingReader struct {
	Kube      kubernetes.Interface
	Namespace string
}

// Read implements the routing source used by the endpoint policy.
func (r ClusterRoutingReader) Read(ctx context.Context) (Routing, error) {
	if r.Kube == nil {
		return Routing{}, fmt.Errorf("windowrouting: no cluster client")
	}
	namespace := r.Namespace
	if namespace == "" {
		namespace = api.SystemNamespace
	}
	object, err := r.Kube.CoreV1().ConfigMaps(namespace).Get(ctx, RoutingConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return Routing{}, fmt.Errorf("%w: ConfigMap %s/%s does not exist", ErrRoutingMissing, namespace, RoutingConfigMapName)
		}
		return Routing{}, err
	}
	return ParseRouting(object.Data, string(object.UID), object.ResourceVersion)
}

// DynamicObservedSource verifies the profile-pinned objects against the live
// cluster (KOSD-C-130).
type DynamicObservedSource struct {
	Dynamic dynamic.Interface
}

// Observe implements ObservedObjectSource. Deployment versions are the decimal
// metadata.generation; every other object uses metadata.resourceVersion.
func (s DynamicObservedSource) Observe(ctx context.Context, object ObservedObject) (ObservedState, error) {
	if s.Dynamic == nil {
		return ObservedState{}, fmt.Errorf("no cluster client")
	}
	gvr := observedGVR(object.APIVersion, object.Kind)
	var resource dynamic.ResourceInterface = s.Dynamic.Resource(gvr)
	if object.Namespace != "" {
		resource = s.Dynamic.Resource(gvr).Namespace(object.Namespace)
	}
	live, err := resource.Get(ctx, object.Name, metav1.GetOptions{})
	if err != nil {
		return ObservedState{}, err
	}
	state := ObservedState{UID: string(live.GetUID())}
	if object.Kind == "Deployment" {
		state.Version = strconv.FormatInt(live.GetGeneration(), 10)
	} else {
		state.Version = live.GetResourceVersion()
	}
	if object.Kind == "IngressClass" {
		state.Parameters = ingressClassParameters(live)
	}
	return state, nil
}

// IngressClassController reads the controller name of one live IngressClass.
func (s DynamicObservedSource) IngressClassController(ctx context.Context, name string) (string, error) {
	if s.Dynamic == nil {
		return "", fmt.Errorf("no cluster client")
	}
	object, err := s.Dynamic.Resource(schema.GroupVersionResource{
		Group: "networking.k8s.io", Version: "v1", Resource: "ingressclasses",
	}).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	controller, _, _ := unstructured.NestedString(object.Object, "spec", "controller")
	if controller == "" {
		return "", fmt.Errorf("IngressClass %s carries no controller", name)
	}
	return controller, nil
}

func observedGVR(apiVersion, kind string) schema.GroupVersionResource {
	group, version := splitAPIVersion(apiVersion)
	gvk := schema.GroupVersionKind{Group: group, Version: version, Kind: kind}
	plural, _ := meta.UnsafeGuessKindToResource(gvk)
	return schema.GroupVersionResource{Group: plural.Group, Version: plural.Version, Resource: plural.Resource}
}

func splitAPIVersion(apiVersion string) (string, string) {
	for index, character := range apiVersion {
		if character == '/' {
			return apiVersion[:index], apiVersion[index+1:]
		}
	}
	return "", apiVersion
}

func ingressClassParameters(object *unstructured.Unstructured) *ObservedReference {
	parameters, found, err := unstructured.NestedMap(object.Object, "spec", "parameters")
	if err != nil || !found {
		return nil
	}
	kind, _ := parameters["kind"].(string)
	name, _ := parameters["name"].(string)
	if kind == "" || name == "" {
		return nil
	}
	apiGroup, _ := parameters["apiGroup"].(string)
	namespace, _ := parameters["namespace"].(string)
	apiVersion := apiGroup + "/v1"
	if apiGroup == "" {
		apiVersion = "v1"
	}
	return &ObservedReference{APIVersion: apiVersion, Kind: kind, Namespace: namespace, Name: name}
}
