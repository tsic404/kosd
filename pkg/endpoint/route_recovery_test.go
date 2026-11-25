package endpoint

import (
	"context"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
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

// endpointWritten stamps the field-owner record a route gets from the endpoint
// reconciler's server-side apply, so restart cleanup can prove its provenance.
func endpointWritten(route *unstructured.Unstructured) *unstructured.Unstructured {
	route.SetManagedFields([]metav1.ManagedFieldsEntry{{
		Manager:    "kos-endpoint-reconciler",
		Operation:  metav1.ManagedFieldsOperationApply,
		FieldsType: "FieldsV1",
		FieldsV1:   &metav1.FieldsV1{Raw: []byte(`{"f:spec":{}}`)},
	}})
	return route
}

// TestRebuildRemovesRouteOfDeletedEndpoint pins KOSD-C-43 and KOSD-C-44 across
// a restart: a route whose owner endpoint no longer exists must be removed when
// the ledger rebuilds from stored objects, so the host key is released even
// though the delete event was never observed by this process.
func TestRebuildRemovesRouteOfDeletedEndpoint(t *testing.T) {
	stale := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/"))
	stale.SetUID("uid-stale")
	spec := hostSpec()
	spec.TargetApp = ""
	surviving := endpointObject("alive", types.UID("uid-alive"), spec)
	aliveRoute := endpointWritten(ingressRoute(surviving, spec, "/"))
	aliveRoute.SetUID("uid-alive-route")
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

// TestRebuildKeepsForeignWriterRoutes pins the boundary of startup cleanup:
// managed-by alone does not prove that the endpoint reconciler wrote a route.
// The application reconciler's Service and an unrelated managed Ingress keep
// their UID, while the endpoint's own orphan still gets removed (C-02/C-04).
func TestRebuildKeepsForeignWriterRoutes(t *testing.T) {
	stale := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/"))
	stale.SetUID("uid-stale")
	appService := serviceRoute(endpointObject("web", types.UID("uid-web"), v1beta1.EndpointSpec{}), 8080, "TCP", "uid-app")
	foreignIngress := ingressRoute(endpointObject("foreign", types.UID("uid-foreign"), hostSpec()), hostSpec(), "/")
	appService.SetUID("uid-web")
	foreignIngress.SetUID("uid-foreign")
	appService.SetManagedFields([]metav1.ManagedFieldsEntry{{
		Manager:    "kos-application-reconciler",
		Operation:  metav1.ManagedFieldsOperationApply,
		FieldsType: "FieldsV1",
		FieldsV1:   &metav1.FieldsV1{Raw: []byte(`{"f:metadata":{"f:labels":{"f:managed-by":{},"f:owner-uid":{}}}}`)},
	}})
	foreignIngress.SetManagedFields([]metav1.ManagedFieldsEntry{{
		Manager:    "external-writer",
		Operation:  metav1.ManagedFieldsOperationApply,
		FieldsType: "FieldsV1",
		FieldsV1:   &metav1.FieldsV1{Raw: []byte(`{"f:metadata":{"f:labels":{"f:managed-by":{},"f:owner-uid":{}}}}`)},
	}})
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
			{Group: "", Version: "v1", Resource: "services"}:                   "ServiceList",
		}, stale, appService.DeepCopy(), foreignIngress.DeepCopy())
	reconciler := &Reconciler{
		writer: &write.Writer{
			Dynamic: client,
			Resources: map[schema.GroupKind]string{
				{Group: api.Group, Kind: "Endpoint"}:          "endpoints",
				{Group: "", Kind: "Service"}:                  "services",
				{Group: "networking.k8s.io", Kind: "Ingress"}: "ingresses",
			},
		},
		lister:  recoveringLister{},
		ledger:  NewLedger(),
		pending: map[string]*pendingEntry{},
		refused: map[string]*refusedEntry{},
	}

	if err := reconciler.Rebuild(context.Background()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	ingresses := client.Resource(schema.GroupVersionResource{
		Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
	}).Namespace("default")
	if _, err := ingresses.Get(context.Background(), "stale", metav1.GetOptions{}); err == nil {
		t.Fatal("the stale route survived the rebuild")
	}
	for _, ref := range []struct {
		resource schema.GroupVersionResource
		name     string
		uid      types.UID
	}{
		{schema.GroupVersionResource{Group: "", Version: "v1", Resource: "services"}, "web", "uid-web"},
		{schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "foreign", "uid-foreign"},
	} {
		list, err := client.Resource(ref.resource).Namespace("default").List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list %s: %v", ref.resource.Resource, err)
		}
		var stored *unstructured.Unstructured
		for index := range list.Items {
			if list.Items[index].GetName() == ref.name {
				stored = &list.Items[index]
				break
			}
		}
		if stored == nil {
			t.Fatalf("foreign route %s/%s was removed", ref.resource.Resource, ref.name)
		}
		if stored.GetUID() != ref.uid {
			t.Fatalf("foreign route %s UID = %q, want %q", ref.name, stored.GetUID(), ref.uid)
		}
	}
}

// TestRebuildDoesNotDeleteSameNameReplacement pins the list-to-delete window:
// once the listed route is replaced under the same name, its UID no longer
// matches the scanned object and the new route must survive (C-04/C-43/C-44).
func TestRebuildDoesNotDeleteSameNameReplacement(t *testing.T) {
	stale := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/"))
	stale.SetUID("uid-old")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
			{Group: "", Version: "v1", Resource: "services"}:                   "ServiceList",
		}, stale)
	replacement := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-new"), hostSpec()), hostSpec(), "/"))
	replacement.SetUID("uid-new")
	replaced := false
	client.PrependReactor("get", "ingresses", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if replaced || action.GetVerb() != "get" {
			return false, nil, nil
		}
		replaced = true
		if err := client.Tracker().Update(schema.GroupVersionResource{
			Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
		}, replacement, "default"); err != nil {
			return true, nil, fmt.Errorf("replace route: %w", err)
		}
		return false, nil, nil
	})
	reconciler := &Reconciler{
		writer: &write.Writer{
			Dynamic: client,
			Resources: map[schema.GroupKind]string{
				{Group: api.Group, Kind: "Endpoint"}:          "endpoints",
				{Group: "", Kind: "Service"}:                  "services",
				{Group: "networking.k8s.io", Kind: "Ingress"}: "ingresses",
			},
		},
		lister:  recoveringLister{},
		ledger:  NewLedger(),
		pending: map[string]*pendingEntry{},
		refused: map[string]*refusedEntry{},
	}

	if err := reconciler.Rebuild(context.Background()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	stored, err := client.Resource(schema.GroupVersionResource{
		Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
	}).Namespace("default").Get(context.Background(), "stale", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the replacement route was removed: %v", err)
	}
	if stored.GetUID() != types.UID("uid-new") {
		t.Fatalf("replacement UID = %q, want uid-new", stored.GetUID())
	}
}

// TestRebuildDoesNotDeleteInPlaceOwnershipChange pins the same-UID window on
// the cleanup path: a route whose spec is taken over by another field manager
// after the list must survive even though its UID and labels are unchanged
// (C-04/C-43/C-44).
func TestRebuildDoesNotDeleteInPlaceOwnershipChange(t *testing.T) {
	stale := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/"))
	stale.SetUID("uid-old")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
			{Group: "", Version: "v1", Resource: "services"}:                   "ServiceList",
		}, stale)
	takenOver := false
	client.PrependReactor("get", "ingresses", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if takenOver {
			return false, nil, nil
		}
		takenOver = true
		stored, err := client.Tracker().Get(schema.GroupVersionResource{
			Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
		}, "default", "stale")
		if err != nil {
			return true, nil, fmt.Errorf("read route: %w", err)
		}
		current := stored.(*unstructured.Unstructured).DeepCopy()
		current.SetManagedFields([]metav1.ManagedFieldsEntry{{
			Manager:    "external-writer",
			Operation:  metav1.ManagedFieldsOperationApply,
			FieldsType: "FieldsV1",
			FieldsV1:   &metav1.FieldsV1{Raw: []byte(`{"f:spec":{}}`)},
		}})
		if err := client.Tracker().Update(schema.GroupVersionResource{
			Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
		}, current, "default"); err != nil {
			return true, nil, fmt.Errorf("take over route: %w", err)
		}
		return false, nil, nil
	})
	reconciler := &Reconciler{
		writer: &write.Writer{
			Dynamic: client,
			Resources: map[schema.GroupKind]string{
				{Group: api.Group, Kind: "Endpoint"}:          "endpoints",
				{Group: "", Kind: "Service"}:                  "services",
				{Group: "networking.k8s.io", Kind: "Ingress"}: "ingresses",
			},
		},
		lister:  recoveringLister{},
		ledger:  NewLedger(),
		pending: map[string]*pendingEntry{},
		refused: map[string]*refusedEntry{},
	}

	if err := reconciler.Rebuild(context.Background()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	stored, err := client.Resource(schema.GroupVersionResource{
		Group: "networking.k8s.io", Version: "v1", Resource: "ingresses",
	}).Namespace("default").Get(context.Background(), "stale", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the route taken over in place was removed: %v", err)
	}
	if stored.GetUID() != types.UID("uid-old") {
		t.Fatalf("route UID = %q, want uid-old", stored.GetUID())
	}
	if managerRaw, _, err := unstructured.NestedSlice(stored.Object, "metadata", "managedFields"); err != nil || len(managerRaw) == 0 {
		t.Fatal("the field-owner record disappeared from the preserved route")
	}
}

// TestRebuildDeleteOwnedCarriesVersionPrecondition inspects the DELETE that
// cleanup actually sends: the re-read UID and resourceVersion must both be
// preconditions, so the delete is bound to the version that passed ownership
// inspection (C-04/C-43/C-44).
func TestRebuildDeleteOwnedCarriesVersionPrecondition(t *testing.T) {
	stale := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/"))
	stale.SetUID("uid-stale")
	stale.SetResourceVersion("7")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
			{Group: "", Version: "v1", Resource: "services"}:                   "ServiceList",
		}, stale)
	var preconditions *metav1.Preconditions
	client.PrependReactor("delete", "ingresses", func(action clienttesting.Action) (bool, runtime.Object, error) {
		deleteAction, ok := action.(clienttesting.DeleteAction)
		if !ok {
			return true, nil, fmt.Errorf("unexpected action %T", action)
		}
		preconditions = deleteAction.GetDeleteOptions().Preconditions
		return false, nil, nil
	})
	reconciler := &Reconciler{
		writer: &write.Writer{
			Dynamic: client,
			Resources: map[schema.GroupKind]string{
				{Group: api.Group, Kind: "Endpoint"}:          "endpoints",
				{Group: "", Kind: "Service"}:                  "services",
				{Group: "networking.k8s.io", Kind: "Ingress"}: "ingresses",
			},
		},
		lister:  recoveringLister{},
		ledger:  NewLedger(),
		pending: map[string]*pendingEntry{},
		refused: map[string]*refusedEntry{},
	}

	if err := reconciler.Rebuild(context.Background()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if preconditions == nil || preconditions.UID == nil || *preconditions.UID != types.UID("uid-stale") {
		t.Fatalf("delete UID precondition = %+v, want uid-stale", preconditions)
	}
	if preconditions.ResourceVersion == nil || *preconditions.ResourceVersion != "7" {
		t.Fatalf("delete resourceVersion precondition = %+v, want 7", preconditions)
	}
}

// TestRebuildKeepsRouteWhenVersionChangesBeforeDelete simulates the gap after
// DeleteOwned's re-read and before the DELETE takes effect. A resourceVersion
// mismatch must be answered with Conflict and leave the route in place; without
// the precondition the fake delete would proceed and the test would fail.
func TestRebuildKeepsRouteWhenVersionChangesBeforeDelete(t *testing.T) {
	stale := endpointWritten(ingressRoute(endpointObject("stale", types.UID("uid-gone"), hostSpec()), hostSpec(), "/"))
	stale.SetUID("uid-old")
	stale.SetResourceVersion("1")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}: "IngressList",
			{Group: "", Version: "v1", Resource: "services"}:                   "ServiceList",
		}, stale)
	gvr := schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}
	client.PrependReactor("delete", "ingresses", func(action clienttesting.Action) (bool, runtime.Object, error) {
		deleteAction, ok := action.(clienttesting.DeleteAction)
		if !ok {
			return true, nil, fmt.Errorf("unexpected action %T", action)
		}
		stored, err := client.Tracker().Get(gvr, "default", "stale")
		if err != nil {
			return true, nil, fmt.Errorf("read route before delete: %w", err)
		}
		current := stored.(*unstructured.Unstructured).DeepCopy()
		current.SetResourceVersion("2")
		if err := client.Tracker().Update(gvr, current, "default"); err != nil {
			return true, nil, fmt.Errorf("change route version before delete: %w", err)
		}
		preconditions := deleteAction.GetDeleteOptions().Preconditions
		if preconditions == nil || preconditions.ResourceVersion == nil {
			return false, nil, nil
		}
		if *preconditions.ResourceVersion != "2" {
			return true, nil, apierrors.NewConflict(gvr.GroupResource(), "stale", fmt.Errorf("resourceVersion precondition"))
		}
		return false, nil, nil
	})
	reconciler := &Reconciler{
		writer: &write.Writer{
			Dynamic: client,
			Resources: map[schema.GroupKind]string{
				{Group: api.Group, Kind: "Endpoint"}:          "endpoints",
				{Group: "", Kind: "Service"}:                  "services",
				{Group: "networking.k8s.io", Kind: "Ingress"}: "ingresses",
			},
		},
		lister:  recoveringLister{},
		ledger:  NewLedger(),
		pending: map[string]*pendingEntry{},
		refused: map[string]*refusedEntry{},
	}

	if err := reconciler.Rebuild(context.Background()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	stored, err := client.Resource(gvr).Namespace("default").Get(context.Background(), "stale", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the route changed before delete was removed: %v", err)
	}
	if stored.GetResourceVersion() != "2" {
		t.Fatalf("route resourceVersion = %q, want 2", stored.GetResourceVersion())
	}
}
