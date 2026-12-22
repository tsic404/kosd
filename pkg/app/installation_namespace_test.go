package app

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
)

// TestOrphanAbandonmentUsesTheInstallationNamespace covers KOSD-C-115 and
// KOSD-C-116: the abandonment manifest of a non-default installation is written
// into the installation namespace.
func TestOrphanAbandonmentUsesTheInstallationNamespace(t *testing.T) {
	deployment := v1beta1.ObjectRef{
		Group: "apps", Version: "v1", Kind: "Deployment", Namespace: "default", Name: "shop",
	}
	store := &orphanStore{
		objects: map[string]*unstructured.Unstructured{
			"Application|default|shop": orphanApplication("shop", "7"),
			"Deployment|default|shop":  orphanDownstream("shop"),
		},
		finalizers: map[string][]string{},
	}
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name: "shop", Namespace: "default", UID: "uid-1", Generation: 1,
			Finalizers: []string{Finalizer}, ResourceVersion: "7",
		},
		Spec: v1beta1.ApplicationSpec{Namespace: "default", Volumes: []string{"data"}},
		Status: v1beta1.ApplicationStatus{
			Rendered: []v1beta1.ObjectRef{deployment},
		},
	}
	controller := NewController(store, Options{
		Namespace:  "ops-system",
		References: fixedGate{},
	})
	if _, err := controller.uninstall(context.Background(), application, ActionOrphan, orphanRecord("uid-1"), time.Now()); err != nil {
		t.Fatalf("orphan uninstall: %v", err)
	}
	if len(store.records) != 1 {
		t.Fatalf("records = %d, want the abandonment manifest", len(store.records))
	}
	if got := store.records[0].GetNamespace(); got != "ops-system" {
		t.Fatalf("abandonment manifest namespace = %q, want %q", got, "ops-system")
	}
}
