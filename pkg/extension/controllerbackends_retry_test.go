package extension

import (
	"context"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"
)

// TestReconcileControllerBackends__RegistersBackendsAfterTheObstacleIsRemoved
// pins the recoverable half of KOSD-TC-216: a resident round that cannot write
// one backend's deployment reports an error, and the next round after the
// conflicting writer is gone writes every backend's objects and registration
// entries exactly once (KOSD-C-106, KOSD-C-111).
func TestReconcileControllerBackends__RegistersBackendsAfterTheObstacleIsRemoved(t *testing.T) {
	artifacts := MemoryArtifacts{}
	first := controllerBackendComponent(t, "kos-notification", artifacts)
	second := controllerBackendComponent(t, "widget", artifacts)
	client := controllerBackendClient(first, second)
	options := controllerBackendOptions(artifacts)

	blocked := true
	client.PrependReactor("create", "deployments", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object, _ := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if blocked && object.GetName() == "kos-notification-controller" {
			// A same-named object the installation does not own: the writer
			// behind it must be removed before the round can apply.
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: "apps", Resource: "deployments"},
				object.GetName(), fmt.Errorf("held by another writer"))
		}
		return false, nil, nil
	})

	if err := ReconcileControllerBackends(context.Background(), client, options); err == nil {
		t.Fatal("a round whose deployment was refused by another writer reported success")
	}

	blocked = false
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("the retry round after the obstacle was removed: %v", err)
	}
	entries := registrations(t, client, "kos-system")
	if len(entries) != 2 {
		t.Fatalf("registrations = %v, want both backends after the retry", entries)
	}
	seen := map[string]bool{}
	for _, entry := range entries {
		component, _ := entry["component"].(string)
		seen[component] = true
		if observedAt, _ := entry["observedAt"].(string); observedAt == "" {
			t.Fatalf("registration %v carries no observation time", entry)
		}
	}
	if !seen["kos-notification"] || !seen["widget"] {
		t.Fatalf("registrations = %v, want both installed components", entries)
	}

	// The retry leaves one object per backend and no half-applied duplicate.
	for _, account := range []string{"kos-notification-controller", "widget-controller"} {
		storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", account)
		storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "services"}, "kos-system", account)
		storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}, "kos-system", account)
	}
	for _, gvr := range []schema.GroupVersionResource{
		{Group: "apps", Version: "v1", Resource: "deployments"},
		{Version: "v1", Resource: "services"},
		{Version: "v1", Resource: "serviceaccounts"},
	} {
		list, err := client.Resource(gvr).Namespace("kos-system").List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list %s: %v", gvr.Resource, err)
		}
		if len(list.Items) != 2 {
			t.Fatalf("%s objects = %d, want one per backend and no residue", gvr.Resource, len(list.Items))
		}
	}
}
