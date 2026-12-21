package kernel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

var permissionPathImage = "registry.example.test/gadgets@sha256:" + strings.Repeat("a", 64)

// permissionPathDeclaration is one shared class whose controller requests the
// ADR-059 single-object delete exception.
func permissionPathDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "demo.classes",
		Version:    "1.0.0",
		APIGroup:   "widgets.example.test",
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: "widgets.example.test", Kind: "Gadget", Resource: "gadgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      "gadget",
				Manages: []extension.GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
				Runtime: &extension.ControllerRuntime{
					Image:             permissionPathImage,
					SharedClassDelete: []extension.SharedClassDelete{{Group: "widgets.example.test", Resource: "gadgets"}},
				},
			}},
		},
		Permissions: []extension.Permission{
			{Contribution: "Gadget", ObjectWriters: extension.RoleSet{write.RoleOwner}},
		},
	}
}

// permissionPathComponent is the active component the kernel judges.
func permissionPathComponent() extension.ComponentResult {
	return extension.ComponentResult{
		Name:       "demo-classes",
		UID:        "uid-demo-classes",
		Generation: 1,
		Identifier: "demo.classes",
		Phase:      extension.PhaseReady,
		Contributions: extension.Contributions{
			ObjectClasses: permissionPathDeclaration().Contributions.ObjectClasses,
			Controllers: []extension.Controller{{
				ID:      "gadget",
				Manages: []extension.GroupKind{{Group: "widgets.example.test", Kind: "Gadget"}},
				Runtime: &extension.ControllerRuntime{Image: permissionPathImage},
			}},
		},
	}
}

// permissionPathComponentObject packs the declaration and returns the
// SystemComponent that names it plus the verified package digest.
func permissionPathComponentObject(t *testing.T, artifacts extension.MemoryArtifacts) (*unstructured.Unstructured, string) {
	t.Helper()
	reference := "test://demo-classes"
	content, digest, err := extension.Pack(permissionPathDeclaration(), nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	artifacts[reference] = content
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name": "demo-classes", "uid": "uid-demo-classes",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec":   map[string]any{"package": map[string]any{"reference": reference, "digest": digest}},
		"status": map[string]any{"phase": extension.PhaseReady},
	}}, digest
}

// permissionPathCluster builds the installation's fake cluster with the two
// registration documents the install command pre-creates.
func permissionPathCluster(component *unstructured.Unstructured) *dynamicfake.FakeDynamicClient {
	listKinds := map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}: "SystemComponentList",
		{Group: "apps", Version: "v1", Resource: "deployments"}:                                 "DeploymentList",
		{Version: "v1", Resource: "serviceaccounts"}:                                            "ServiceAccountList",
	}
	backendLabels := map[string]any{
		markers.ManagedBy:                        write.ManagedByValue,
		controllerbackend.ControllerBackendLabel: "true",
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds,
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": controllerbackend.ControllerRuntimeConfigMap, "namespace": api.SystemNamespace, "labels": backendLabels},
			"data":     map[string]any{controllerbackend.ControllerRuntimeConfigKey: "[]"},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": controllerbackend.CredentialBindingConfigMap, "namespace": api.SystemNamespace, "labels": backendLabels},
			"data":     map[string]any{controllerbackend.CredentialBindingConfigKey: "[]"},
		}},
		component,
	)
}

// storedRegistrationDocument reads back the registration entry the round
// rendered.
func storedRegistrationDocument(t *testing.T, client *dynamicfake.FakeDynamicClient) string {
	t.Helper()
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(api.SystemNamespace).
		Get(context.Background(), controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the registration document: %v", err)
	}
	encoded, found, err := unstructured.NestedString(object.Object, "data", controllerbackend.ControllerRuntimeConfigKey)
	if err != nil || !found {
		t.Fatalf("registration document carries no %s: %v", controllerbackend.ControllerRuntimeConfigKey, err)
	}
	return encoded
}

// retargetRegistration points the rendered registration at the test backend and
// gives it the test CA, so the kernel can probe the same entry the reconcile
// round wrote without changing any permission evidence.
func retargetRegistration(t *testing.T, encoded, endpoint string, caPEM []byte) string {
	t.Helper()
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registration entries: %v", err)
	}
	for index := range entries {
		entries[index]["endpoint"] = endpoint
		entries[index]["caBundle"] = base64.StdEncoding.EncodeToString(caPEM)
	}
	rewritten, err := json.Marshal(entries)
	if err != nil {
		t.Fatalf("encode the registration entries: %v", err)
	}
	return string(rewritten)
}

// TestControllerReady__followsReconciledDeleteDenialAndUnansweredSAR pins
// KOSD-C-107/108/110/115/116 across the full verification path: a real
// reconcile round writes the approved Role, asks SubjectAccessReview for every
// grant and renders the registration, and the kernel reads that same
// registration to report False/ControllerUnavailable when only delete is
// denied, or Unknown/ControllerUnobserved when the API server cannot answer.
func TestControllerReady__followsReconciledDeleteDenialAndUnansweredSAR(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	artifacts := extension.MemoryArtifacts{}
	component, digest := permissionPathComponentObject(t, artifacts)
	options := extension.ControllerBackendOptions{
		Namespace:    api.SystemNamespace,
		Install:      "install-1",
		Applications: []string{"team-a"},
		Artifacts:    artifacts,
		Approvals: []extension.ControllerApproval{{
			Digest:     digest,
			Controller: "gadget",
			SharedClassDelete: []extension.SharedClassDeleteApproval{{
				Group: "widgets.example.test", Resource: "gadgets",
				Namespaces: []string{"team-a"},
			}},
		}},
	}
	conditionFor := func(t *testing.T, client *dynamicfake.FakeDynamicClient) *metav1.Condition {
		t.Helper()
		if err := extension.ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile controller backends: %v", err)
		}
		kube := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: api.SystemNamespace},
			Data: map[string]string{
				ControllerRuntimeConfigKey: retargetRegistration(t, storedRegistrationDocument(t, client), server.URL, pki.caPEM),
			},
		}, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: api.SystemNamespace},
			Data:       map[string][]byte{"tls.crt": pki.clientCert, "tls.key": pki.clientKey},
		})
		manager := runtimeManager(kube, nil, false, nil)
		manager.Refresh(context.Background())
		return manager.ControllerReady(context.Background(), permissionPathComponent())
	}

	t.Run("delete alone denied", func(t *testing.T) {
		client := permissionPathCluster(component)
		client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
			review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
			resource, _ := attributes["resource"].(string)
			verb, _ := attributes["verb"].(string)
			namespace, _ := attributes["namespace"].(string)
			denied := resource == "gadgets" && verb == "delete" && namespace == "team-a"
			answer := review.DeepCopy()
			answer.Object["status"] = map[string]any{
				"allowed": !denied, "denied": denied,
			}
			return true, answer, nil
		})
		condition := conditionFor(t, client)
		if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
			t.Fatalf("condition = %+v, want False/%s", condition, extension.ReasonControllerUnavailable)
		}
		for _, want := range []string{"gadgets", "delete", "team-a"} {
			if !strings.Contains(condition.Message, want) {
				t.Fatalf("condition message = %q, want it to name %q", condition.Message, want)
			}
		}
		for _, action := range client.Actions() {
			if action.GetVerb() == "delete" {
				t.Fatalf("the permission check attempted a business delete: %v", action)
			}
		}
	})

	t.Run("SAR evaluation error leaves the decision undecided", func(t *testing.T) {
		client := permissionPathCluster(component)
		client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
			review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
			resource, _ := attributes["resource"].(string)
			verb, _ := attributes["verb"].(string)
			namespace, _ := attributes["namespace"].(string)
			answer := review.DeepCopy()
			if resource == "gadgets" && verb == "delete" && namespace == "team-a" {
				answer.Object["status"] = map[string]any{
					"allowed": false, "denied": false, "evaluationError": "authorization evaluation failed",
				}
			} else {
				answer.Object["status"] = map[string]any{"allowed": true}
			}
			return true, answer, nil
		})
		condition := conditionFor(t, client)
		if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerUnobserved {
			t.Fatalf("condition = %+v, want Unknown/%s", condition, extension.ReasonControllerUnobserved)
		}
		if !strings.Contains(condition.Message, "无法核实控制器权限") {
			t.Fatalf("condition message = %q, want the unverifiable permission reason", condition.Message)
		}
	})

	t.Run("SAR cannot answer", func(t *testing.T) {
		client := permissionPathCluster(component)
		client.PrependReactor("create", "subjectaccessreviews", func(clienttesting.Action) (bool, k8sruntime.Object, error) {
			return true, nil, apierrors.NewInternalError(fmt.Errorf("subjectaccessreviews unavailable"))
		})
		condition := conditionFor(t, client)
		if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != extension.ReasonControllerUnobserved {
			t.Fatalf("condition = %+v, want Unknown/%s", condition, extension.ReasonControllerUnobserved)
		}
		if !strings.Contains(condition.Message, "无法核实控制器权限") {
			t.Fatalf("condition message = %q, want the unverifiable permission reason", condition.Message)
		}
	})
}
