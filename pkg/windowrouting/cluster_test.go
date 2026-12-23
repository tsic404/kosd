package windowrouting

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/api"
)

// TestClusterRoutingReaderReadsTheAuthoritativeConfigMap covers KOSD-C-130:
// the reader reports a missing or malformed ConfigMap distinctly and keeps the
// UID and resourceVersion of the read.
func TestClusterRoutingReaderReadsTheAuthoritativeConfigMap(t *testing.T) {
	ctx := context.Background()
	config := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: RoutingConfigMapName, Namespace: api.SystemNamespace,
			UID: "cm-uid", ResourceVersion: "42",
		},
		Data: validRoutingData(t),
	}
	reader := ClusterRoutingReader{Kube: fake.NewSimpleClientset(config), Namespace: api.SystemNamespace}
	routing, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("read routing: %v", err)
	}
	if routing.UID != "cm-uid" || routing.ResourceVersion != "42" || routing.IngressClassName != "nginx-raw" {
		t.Fatalf("routing = %+v", routing)
	}

	missing := ClusterRoutingReader{Kube: fake.NewSimpleClientset(), Namespace: api.SystemNamespace}
	if _, err := missing.Read(ctx); !errors.Is(err, ErrRoutingMissing) {
		t.Fatalf("missing ConfigMap = %v, want ErrRoutingMissing", err)
	}
	if _, err := (ClusterRoutingReader{}).Read(ctx); err == nil {
		t.Fatal("a reader without a client returned a routing snapshot")
	}

	invalid := config.DeepCopy()
	invalid.ObjectMeta.UID = "cm-uid-2"
	delete(invalid.Data, IngressClassNameKey)
	broken := ClusterRoutingReader{Kube: fake.NewSimpleClientset(invalid), Namespace: api.SystemNamespace}
	if _, err := broken.Read(ctx); !errors.Is(err, ErrRoutingInvalid) {
		t.Fatalf("invalid ConfigMap = %v, want ErrRoutingInvalid", err)
	}
}

func testObservedObjects() []runtime.Object {
	deployment := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{
			"name": "controller", "namespace": "ingress-nginx",
			"uid": "deploy-uid", "generation": int64(7), "resourceVersion": "should-not-be-used",
		},
	}}
	ingressClass := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "networking.k8s.io/v1", "kind": "IngressClass",
		"metadata": map[string]any{"name": "nginx-raw", "uid": "class-uid", "resourceVersion": "12"},
		"spec": map[string]any{
			"controller": "k8s.io/ingress-nginx",
			"parameters": map[string]any{
				"apiGroup": "k8s.example.com", "kind": "IngressParameters",
				"name": "params", "namespace": "ingress",
			},
		},
	}}
	return []runtime.Object{deployment, ingressClass}
}

// TestDynamicObservedSourceReportsUIDVersionAndParameters covers KOSD-C-130:
// Deployments compare metadata.generation while every other object compares
// metadata.resourceVersion, and the IngressClass parameters reference is read
// from the live object.
func TestDynamicObservedSourceReportsUIDVersionAndParameters(t *testing.T) {
	ctx := context.Background()
	source := DynamicObservedSource{Dynamic: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), testObservedObjects()...)}

	deployment, err := source.Observe(ctx, ObservedObject{
		APIVersion: "apps/v1", Kind: "Deployment", Namespace: "ingress-nginx", Name: "controller",
	})
	if err != nil {
		t.Fatalf("observe Deployment: %v", err)
	}
	if deployment.UID != "deploy-uid" || deployment.Version != "7" {
		t.Fatalf("Deployment state = %+v, want generation 7", deployment)
	}
	class, err := source.Observe(ctx, ObservedObject{
		APIVersion: "networking.k8s.io/v1", Kind: "IngressClass", Name: "nginx-raw",
	})
	if err != nil {
		t.Fatalf("observe IngressClass: %v", err)
	}
	if class.UID != "class-uid" || class.Version != "12" {
		t.Fatalf("IngressClass state = %+v, want resourceVersion 12", class)
	}
	if class.Parameters == nil || class.Parameters.APIVersion != "k8s.example.com/v1" ||
		class.Parameters.Kind != "IngressParameters" || class.Parameters.Namespace != "ingress" ||
		class.Parameters.Name != "params" {
		t.Fatalf("IngressClass parameters = %+v", class.Parameters)
	}

	if _, err := (DynamicObservedSource{}).Observe(ctx, ObservedObject{}); err == nil {
		t.Fatal("a source without a dynamic client observed an object")
	}
	if _, err := source.Observe(ctx, ObservedObject{
		APIVersion: "apps/v1", Kind: "Deployment", Namespace: "ingress-nginx", Name: "missing",
	}); err == nil {
		t.Fatal("observing a missing object succeeded")
	}

	controller, err := source.IngressClassController(ctx, "nginx-raw")
	if err != nil || controller != "k8s.io/ingress-nginx" {
		t.Fatalf("IngressClassController = (%q, %v)", controller, err)
	}
	if _, err := (DynamicObservedSource{}).IngressClassController(ctx, "nginx-raw"); err == nil {
		t.Fatal("a source without a dynamic client read a controller")
	}
	withoutController := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "networking.k8s.io/v1", "kind": "IngressClass",
		"metadata": map[string]any{"name": "bare"},
	}})
	if _, err := (DynamicObservedSource{Dynamic: withoutController}).IngressClassController(ctx, "bare"); err == nil {
		t.Fatal("an IngressClass without spec.controller succeeded")
	}
	if got := observedGVR("v1", "ConfigMap"); got != (schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}) {
		t.Fatalf("observedGVR = %+v", got)
	}
}
