package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

// coverPodWorkloads is one application's render without its Pods.
func coverPodWorkloads() []map[string]any {
	return []map[string]any{
		logApplication("shop", renderedWorkload("Deployment", "shop")),
		labelledDeployment("shop", "shop"),
		ownedReplicaSet("shop-rs", "shop"),
	}
}

// coverPodWorld is the application world a Pod delete case reads: the render
// plus the live Pod it controls.
func coverPodWorld() []map[string]any {
	return append(coverPodWorkloads(), logPod("shop-0", "shop"))
}

// coverPodDeleteServer builds the API over one source and one Pod set.
func coverPodDeleteServer(t *testing.T, appObjects []map[string]any, pods ...map[string]any) (*Server, *fakeSource) {
	t.Helper()
	existing := make([]*unstructured.Unstructured, 0, len(pods))
	for _, pod := range pods {
		existing = append(existing, &unstructured.Unstructured{Object: pod})
	}
	client := seededDynamic(t, existing...)
	source := sourceWorld(appObjects)
	server := actionServer(t, client, func(config *Config) {
		config.Source = source
	})
	return server, source
}

// TestPodDelete__removesTheNamedPodBehindItsUID covers C-77: an owned Pod is
// deleted behind its immutable identity, and the answer names the render
// namespace the Pod actually lives in.
func TestPodDelete__removesTheNamedPodBehindItsUID(t *testing.T) {
	server, _ := coverPodDeleteServer(t, coverPodWorld(), logPod("shop-0", "shop"))
	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/shop-0", nil)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("delete = %d %s, want 202", recorder.Code, recorder.Body)
	}
	if recorder.Body.String() == "" {
		t.Fatal("the delete answered with no body")
	}
	_, err := server.dynamic.Resource(workloadClass["Pod"].GVR()).Namespace("default").
		Get(context.Background(), "shop-0", metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("the Pod still exists after the delete: %v", err)
	}
}

// TestPodDelete__acceptsAGonePodAsIdempotent covers C-77's repeat rule: a Pod
// neither the application nor the cluster holds any more is an accepted no-op.
func TestPodDelete__acceptsAGonePodAsIdempotent(t *testing.T) {
	server, _ := coverPodDeleteServer(t, coverPodWorkloads())
	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/shop-0", nil)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("delete = %d %s, want 202", recorder.Code, recorder.Body)
	}
	answer := writeAnswer(t, recorder)
	if !answer.Idempotent || answer.Ref == nil || answer.Ref.Kind != "Pod" {
		t.Fatalf("answer = %+v, want an idempotent Pod answer", answer)
	}
}

// TestPodDelete__refusesAPodOfAnotherApplication covers C-77's isolation rule:
// a Pod of another application in the same namespace is refused, never deleted.
func TestPodDelete__refusesAPodOfAnotherApplication(t *testing.T) {
	server, _ := coverPodDeleteServer(t, coverPodWorld(), logPod("blog-0", "blog"))
	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/blog-0", nil)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("delete = %d %s, want 404", recorder.Code, recorder.Body)
	}
	_, err := server.dynamic.Resource(workloadClass["Pod"].GVR()).Namespace("default").
		Get(context.Background(), "blog-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the refused delete removed the other application's Pod: %v", err)
	}
}

// TestPodDelete__treatsATerminatingPodAsAlreadyDeleted covers C-77: a Pod the
// runtime is already deleting takes no second delete request.
func TestPodDelete__treatsATerminatingPodAsAlreadyDeleted(t *testing.T) {
	pod := logPod("shop-0", "shop")
	pod["metadata"].(map[string]any)["deletionTimestamp"] = "2026-11-01T12:00:00Z"
	server, _ := coverPodDeleteServer(t, append(coverPodWorkloads(), pod), pod)
	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/shop-0", nil)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("delete = %d %s, want 202", recorder.Code, recorder.Body)
	}
	if !writeAnswer(t, recorder).Idempotent {
		t.Fatal("a terminating Pod was reported as freshly deleted")
	}
}

// TestPodDelete__namesTheRuntimeWhenItCannotAnswer covers C-64 and C-77: an
// unreadable runtime and an unreadable existence probe are failures with a
// reason, never a silent success.
func TestPodDelete__namesTheRuntimeWhenItCannotAnswer(t *testing.T) {
	t.Run("projection unreadable", func(t *testing.T) {
		server, source := coverPodDeleteServer(t, coverPodWorld(), logPod("shop-0", "shop"))
		source.listErr = errors.New("api down")
		recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/shop-0", nil)
		if recorder.Code != http.StatusBadGateway {
			t.Fatalf("delete = %d %s, want 502", recorder.Code, recorder.Body)
		}
	})
	t.Run("existence probe unreadable", func(t *testing.T) {
		server, _ := coverPodDeleteServer(t, coverPodWorkloads(), logPod("shop-0", "shop"))
		server.dynamic.(*dynamicfake.FakeDynamicClient).PrependReactor("get", "pods",
			func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("api down")
			})
		recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/shop-0", nil)
		if recorder.Code != http.StatusBadGateway {
			t.Fatalf("delete = %d %s, want 502", recorder.Code, recorder.Body)
		}
	})
}

// TestPodDelete__refusesAnInvalidTargetName covers C-12's request shape: a Pod
// name a record could not carry is refused before any read.
func TestPodDelete__refusesAnInvalidTargetName(t *testing.T) {
	server, _ := coverPodDeleteServer(t, coverPodWorld())
	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/pods/default/shop/a%2Fb", nil)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("delete = %d %s, want 400", recorder.Code, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("code = %q, want %q", failure.Code, CodeInvalidField)
	}
}

// TestApplicationPods__skipsWorkloadsItCannotResolve covers C-76's projection
// walk: an unknown rendered kind and a workload that is gone contribute nothing,
// while an unreadable Pod list stays a failure.
func TestApplicationPods__skipsWorkloadsItCannotResolve(t *testing.T) {
	application := map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "default"},
		"spec":       map[string]any{"namespace": "default"},
		"status": map[string]any{"rendered": []any{
			map[string]any{"group": "apps", "version": "v1", "kind": "Mystery", "name": "unknown"},
			map[string]any{"group": "apps", "version": "v1", "kind": "Deployment", "name": "gone"},
			map[string]any{"group": "apps", "version": "v1", "kind": "Deployment", "name": "shop"},
		}},
	}
	objects := append([]map[string]any{application}, coverPodWorkloads()[1:]...)
	objects = append(objects, logPod("shop-0", "shop"))
	server := actionServer(t, seededDynamic(t), func(config *Config) {
		config.Source = sourceWorld(objects)
	})

	pods, err := server.applicationPods(context.Background(), application)
	if err != nil {
		t.Fatalf("applicationPods: %v", err)
	}
	if len(pods) != 1 || pods[0].Name != "shop-0" {
		t.Fatalf("pods = %+v, want only the resolvable workload's Pod", pods)
	}

	source := sourceWorld(objects)
	source.listErr = errors.New("api down")
	server = actionServer(t, seededDynamic(t), func(config *Config) { config.Source = source })
	if _, err := server.applicationPods(context.Background(), application); err == nil {
		t.Fatal("an unreadable Pod list answered with an empty projection")
	}
}

// TestPodHelpers__readDeletingAndExistenceStates covers the helpers of C-76 and
// C-77: the terminating marker, the existence probe's three answers and a
// delete that is already satisfied.
func TestPodHelpers__readDeletingAndExistenceStates(t *testing.T) {
	if podIsTerminating(map[string]any{"metadata": map[string]any{"deletionTimestamp": "now"}}) != true {
		t.Fatal("a Pod being deleted is not reported as terminating")
	}
	if podIsTerminating(logPod("shop-0", "shop")) {
		t.Fatal("a live Pod is reported as terminating")
	}

	server := actionServer(t, seededDynamic(t,
		&unstructured.Unstructured{Object: logPod("shop-0", "shop")},
	), nil)
	if exists, failure := server.podExists(context.Background(), "default", "shop-0"); failure != nil || !exists {
		t.Fatalf("podExists = %v %v, want true", exists, failure)
	}
	if exists, failure := server.podExists(context.Background(), "default", "absent"); failure != nil || exists {
		t.Fatalf("podExists of a gone Pod = %v %v, want false", exists, failure)
	}

	gone := selectedPod{Namespace: "default", Name: "absent", Object: map[string]any{
		"metadata": map[string]any{"name": "absent", "namespace": "default"},
	}}
	if failure := server.deletePod(context.Background(), gone); failure != nil {
		t.Fatalf("delete of a gone Pod = %v, want nil", failure)
	}

	conflictClient := seededDynamic(t, &unstructured.Unstructured{Object: logPod("shop-0", "shop")})
	conflictClient.(*dynamicfake.FakeDynamicClient).PrependReactor("delete", "pods",
		func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, "shop-0", errors.New("replaced"))
		})
	conflictServer := actionServer(t, conflictClient, nil)
	live := selectedPod{Namespace: "default", Name: "shop-0", Object: logPod("shop-0", "shop")}
	if failure := conflictServer.deletePod(context.Background(), live); failure != nil {
		t.Fatalf("delete of a replaced Pod = %v, want nil", failure)
	}

	failingClient := seededDynamic(t, &unstructured.Unstructured{Object: logPod("shop-0", "shop")})
	failingClient.(*dynamicfake.FakeDynamicClient).PrependReactor("delete", "pods",
		func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("api down")
		})
	failingServer := actionServer(t, failingClient, nil)
	if failure := failingServer.deletePod(context.Background(), live); failure == nil {
		t.Fatal("an unreadable delete answered as accepted")
	}
}

// writeAnswer decodes one accepted write answer.
func writeAnswer(t *testing.T, recorder *httptest.ResponseRecorder) writeResponse {
	t.Helper()
	answer := writeResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the write answer %q: %v", recorder.Body, err)
	}
	return answer
}
