package endpoint

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/write"
)

type recoveringLister struct {
	endpoints []*unstructured.Unstructured
}

func (l recoveringLister) List(_ context.Context, kind, _ string) ([]*unstructured.Unstructured, error) {
	if kind == "Endpoint" {
		return l.endpoints, nil
	}
	return nil, nil
}

// TestRebuildRemovesRouteOfDeletedEndpoint pins KOSD-C-43 and KOSD-C-44 across
// a restart: a route whose owner endpoint no longer exists must be removed when
// the ledger rebuilds from stored objects, so the host key is released even
// though the delete event was never observed by this process.
func TestRebuildRemovesRouteOfDeletedEndpoint(t *testing.T) {
	stale := ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/")
	spec := hostSpec()
	spec.TargetApp = ""
	surviving := endpointObject("alive", types.UID("uid-alive"), spec)
	aliveRoute := ingressRoute(surviving, spec, "/")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
			{Group: "", Version: "v1", Resource: "services"}:                   "ServiceList",
		}, stale, aliveRoute, surviving)
	reconciler := &Reconciler{
		writer: &write.Writer{
			Dynamic: client,
			Resources: map[schema.GroupKind]string{
				{Group: api.Group, Kind: "Endpoint"}: "endpoints",
			},
		},
		lister:  recoveringLister{endpoints: []*unstructured.Unstructured{surviving}},
		ledger:  NewLedger(),
		pending: map[string]*pendingEntry{},
		refused: map[string]*refusedEntry{},
	}

	if err := reconciler.Rebuild(context.Background()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{
		Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
	}).Namespace("default").Get(context.Background(), "stale", metav1.GetOptions{}); err == nil {
		t.Fatal("the stale route survived the rebuild")
	}
	if len(reconciler.Ledger().Entries()) != 1 {
		t.Fatalf("ledger = %v, want only the surviving endpoint", reconciler.Ledger().Entries())
	}
	if _, err := client.Resource(schema.GroupVersionResource{
		Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
	}).Namespace("default").Get(context.Background(), "alive", metav1.GetOptions{}); err != nil {
		t.Fatal("the surviving endpoint's route was removed")
	}
}
