package app

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
)

var finalizerApplicationGVR = schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: "applications"}

// swapOnReadStore lets a case replace the stored object right after one read
// returns, so the next read inside the write path sees the replacement.
type swapOnReadStore struct {
	*WriterStore
	onRead func(ref write.Ref)
}

func (s *swapOnReadStore) Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	object, err := s.WriterStore.Get(ctx, ref)
	if err == nil && s.onRead != nil {
		s.onRead(ref)
	}
	return object, err
}

func finalizerTestClient(t *testing.T, objects ...*unstructured.Unstructured) (*dynamicfake.FakeDynamicClient, *write.Writer) {
	t.Helper()
	seeded := make([]runtime.Object, 0, len(objects))
	for _, object := range objects {
		seeded = append(seeded, object)
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		finalizerApplicationGVR:                 "ApplicationList",
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
	}, seeded...)
	writer := &write.Writer{
		Dynamic: client,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "Application"}: "applications",
		},
		Scope: write.Scope{Namespaces: map[string]bool{"default": true, api.SystemNamespace: true}},
	}
	return client, writer
}

// TestReconcileKeepsAReplacementFinalizerWhenTheGateReleaseRaces covers C-02
// and C-06: a replacement at the same name between the uninstall round's read
// and the write path's own read keeps both its KOS gate and its other
// finalizers. A quiet uninstall still releases only the KOS gate.
func TestReconcileKeepsAReplacementFinalizerWhenTheGateReleaseRaces(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	deleting := func(uid, resourceVersion string, finalizers ...string) *unstructured.Unstructured {
		t.Helper()
		stamp := metav1.NewTime(now)
		application := &v1beta1.Application{
			ObjectMeta: metav1.ObjectMeta{
				Name: "shop", Namespace: "default", UID: types.UID(uid),
				ResourceVersion: resourceVersion, DeletionTimestamp: &stamp, Finalizers: finalizers,
				Labels: map[string]string{markers.ManagedBy: write.ManagedByValue},
			},
		}
		object := unstructuredOf(t, application)
		object.SetAPIVersion(api.Group + "/v1beta1")
		object.SetKind("Application")
		return object
	}

	t.Run("replacement between the uninstall read and the write path read", func(t *testing.T) {
		original := deleting("uid-1", "7", Finalizer, "old-other")
		replacement := deleting("uid-2", "9", Finalizer, "replacement-other")
		client, writer := finalizerTestClient(t, original)
		store := &swapOnReadStore{WriterStore: NewWriterStore(writer)}
		applicationReads := 0
		store.onRead = func(ref write.Ref) {
			if ref.Kind != "Application" {
				return
			}
			applicationReads++
			if applicationReads != 2 {
				return
			}
			if err := client.Tracker().Delete(finalizerApplicationGVR, "default", "shop"); err != nil {
				t.Fatalf("remove the observed application: %v", err)
			}
			if err := client.Tracker().Add(replacement.DeepCopy()); err != nil {
				t.Fatalf("store the replacement application: %v", err)
			}
		}
		controller := NewController(store, Options{Clock: func() time.Time { return now }})

		_, reconcileErr := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "shop",
		})
		if applicationReads < 2 {
			t.Fatalf("application reads = %d, want the uninstall and gate reads", applicationReads)
		}
		stored, err := writer.Get(context.Background(), write.Ref{
			Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "default", Name: "shop",
		})
		if err != nil {
			t.Fatalf("read the stored application: %v", err)
		}
		if stored.GetUID() != replacement.GetUID() {
			t.Fatalf("stored uid = %q, want the replacement %q", stored.GetUID(), replacement.GetUID())
		}
		got := stored.GetFinalizers()
		if len(got) != 2 || got[0] != Finalizer || got[1] != "replacement-other" {
			t.Fatalf("replacement finalizers = %v, want its own gate and finalizer kept", got)
		}
		if !apierrors.IsConflict(reconcileErr) {
			t.Fatalf("reconcile the racing uninstall = %v, want a conflict", reconcileErr)
		}
	})

	t.Run("quiet uninstall releases only the gate", func(t *testing.T) {
		original := deleting("uid-1", "7", Finalizer, "other")
		_, writer := finalizerTestClient(t, original)
		controller := NewController(NewWriterStore(writer), Options{Clock: func() time.Time { return now }})

		if _, err := controller.Reconcile(context.Background(), reconcile.Request{
			Kind: "Application", Namespace: "default", Name: "shop",
		}); err != nil {
			t.Fatalf("quiet uninstall: %v", err)
		}
		stored, err := writer.Get(context.Background(), write.Ref{
			Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "default", Name: "shop",
		})
		if err != nil {
			t.Fatalf("read the stored application: %v", err)
		}
		got := stored.GetFinalizers()
		if len(got) != 1 || got[0] != "other" {
			t.Fatalf("finalizers = %v, want only the uninstall gate removed", got)
		}
	})
}
