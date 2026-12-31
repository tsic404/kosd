package write

import (
	"context"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
)

func databaseScope() Scope { return namespaces(api.SystemNamespace) }

func databaseVolumeRef() Ref {
	return Ref{Group: api.Group, Version: "v1beta1", Kind: "Volume", Namespace: api.SystemNamespace, Name: api.DatabaseVolumeName}
}

func databaseClaimRef() Ref {
	return Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: api.SystemNamespace, Name: api.DatabaseVolumeName}
}

func operationConfigMapRef() Ref {
	return Ref{Version: "v1", Kind: "ConfigMap", Namespace: api.SystemNamespace, Name: api.DatabaseOperationConfigMap}
}

func requestAnnotationMarker(value string) MarkerWrite {
	return MarkerWrite{Key: api.DatabaseRequestAnnotation, Carrier: markers.CarrierAnnotation, Value: value, Present: true}
}

// databaseVolumeObject is the database Volume the reconciler creates with its
// request claim.
func databaseVolumeObject(requestID string) *unstructured.Unstructured {
	object := objectStored(api.Group+"/v1beta1", "Volume", api.SystemNamespace, api.DatabaseVolumeName, map[string]string{markers.ManagedBy: ManagedByValue})
	object.Object["spec"] = map[string]any{"mobility": "node-local"}
	object.SetAnnotations(map[string]string{api.DatabaseRequestAnnotation: requestID})
	return object
}

// databaseClaimObject is the claim the reconciler creates for the database
// Volume.
func databaseClaimObject(requestID, volumeUID string) *unstructured.Unstructured {
	object := nativeStored("PersistentVolumeClaim", api.SystemNamespace, api.DatabaseVolumeName, map[string]string{
		markers.ManagedBy: ManagedByValue,
		markers.OwnerUID:  volumeUID,
	})
	object.SetAnnotations(map[string]string{api.DatabaseRequestAnnotation: requestID})
	return object
}

// TestDatabaseVolumeAdmissions covers KOSD-C-39 / KOSD-C-146's exception to
// C-03/C-04: the volume reconciler writes only the database Volume, its claim,
// the operation ConfigMap's status/evidence keys and the adoption snapshots;
// every other KOS-namespace write and the request annotation on another object
// stays refused.
func TestDatabaseVolumeAdmissions(t *testing.T) {
	allowed := []struct {
		name string
		req  Request
	}{
		{
			name: "volume reconciler creates the database Volume with its request annotation",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseVolumeRef(),
				Verb:    VerbCreate,
				Parts:   []Part{PartSpec, PartMarker},
				Scope:   databaseScope(),
				Labels:  databaseVolumeObject("req-1").GetLabels(),
				Markers: []MarkerWrite{
					{Key: markers.ManagedBy, Carrier: markers.CarrierLabel, Value: ManagedByValue, Present: true},
					requestAnnotationMarker("req-1"),
				},
			},
		},
		{
			name: "volume reconciler deletes the database Volume",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseVolumeRef(),
				Verb:    VerbDelete,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
				Current: databaseVolumeObject("req-1"),
			},
		},
		{
			name: "volume reconciler applies the operation ConfigMap",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  operationConfigMapRef(),
				Verb:    VerbApply,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
				Current: nativeStored("ConfigMap", api.SystemNamespace, api.DatabaseOperationConfigMap, nil),
			},
		},
		{
			name: "volume reconciler creates an adoption snapshot",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  Ref{Version: "v1", Kind: "ConfigMap", Namespace: api.SystemNamespace, Name: api.AdoptionSnapshotPrefix + "uid-1"},
				Verb:    VerbCreate,
				Parts:   []Part{PartObject, PartMarker},
				Scope:   databaseScope(),
				Labels:  map[string]string{api.AdoptionRecordLabel: api.AdoptionRecordValue, api.AdoptionUIDLabel: "uid-1", markers.ManagedBy: ManagedByValue},
				Markers: []MarkerWrite{{Key: markers.ManagedBy, Carrier: markers.CarrierLabel, Value: ManagedByValue, Present: true}},
			},
		},
		{
			name: "volume reconciler deletes an adoption snapshot",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  Ref{Version: "v1", Kind: "ConfigMap", Namespace: api.SystemNamespace, Name: api.AdoptionSnapshotPrefix + "uid-1"},
				Verb:    VerbDelete,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
				Current: nativeStored("ConfigMap", api.SystemNamespace, api.AdoptionSnapshotPrefix+"uid-1", map[string]string{api.AdoptionRecordLabel: api.AdoptionRecordValue, api.AdoptionUIDLabel: "uid-1", markers.ManagedBy: ManagedByValue}),
			},
		},
		{
			name: "volume reconciler creates the database claim",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbCreate,
				Parts:   []Part{PartObject, PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Labels:  databaseClaimObject("req-1", "uid-1").GetLabels(),
				Markers: []MarkerWrite{
					{Key: markers.ManagedBy, Carrier: markers.CarrierLabel, Value: ManagedByValue, Present: true},
					{Key: markers.OwnerUID, Carrier: markers.CarrierLabel, Value: "uid-1", Present: true},
					requestAnnotationMarker("req-1"),
				},
			},
		},
		{
			name: "volume reconciler marks an adopted database claim",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbApply,
				Parts:   []Part{PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Current: nativeStored("PersistentVolumeClaim", api.SystemNamespace, api.DatabaseVolumeName, nil),
				Markers: []MarkerWrite{
					{Key: markers.AdoptedBy, Carrier: markers.CarrierLabel, Value: api.DatabaseVolumeName, Present: true},
					{Key: markers.AdoptionReason, Carrier: markers.CarrierLabel, Value: api.DatabaseAdoptionReason, Present: true},
					{Key: markers.OwnerUID, Carrier: markers.CarrierLabel, Value: "uid-1", Present: true},
					{Key: markers.AdoptedAt, Carrier: markers.CarrierAnnotation, Value: "2026-12-31T12:00:00Z", Present: true},
					requestAnnotationMarker("req-2"),
				},
			},
		},
		{
			name: "volume reconciler returns a rolled-back database claim to unmanaged",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbApply,
				Parts:   []Part{PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Current: nativeStored("PersistentVolumeClaim", api.SystemNamespace, api.DatabaseVolumeName, map[string]string{
					markers.AdoptedBy:      api.DatabaseVolumeName,
					markers.AdoptionReason: api.DatabaseAdoptionReason,
					markers.OwnerUID:       "uid-1",
				}),
				Markers: []MarkerWrite{
					{Key: markers.ManagedBy, Carrier: markers.CarrierLabel, Present: false},
					{Key: markers.AdoptedBy, Carrier: markers.CarrierLabel, Present: false},
					{Key: markers.AdoptionReason, Carrier: markers.CarrierLabel, Present: false},
					{Key: markers.OwnerUID, Carrier: markers.CarrierLabel, Present: false},
					{Key: markers.AdoptedAt, Carrier: markers.CarrierAnnotation, Present: false},
					{Key: markers.Released, Carrier: markers.CarrierLabel, Present: false},
					{Key: api.DatabaseRequestAnnotation, Carrier: markers.CarrierAnnotation, Present: false},
				},
			},
		},
	}
	for _, test := range allowed {
		t.Run(test.name, func(t *testing.T) {
			if err := Admit(test.req); err != nil {
				t.Fatalf("admitted write was refused: %v", err)
			}
		})
	}

	denied := []struct {
		name string
		req  Request
	}{
		{
			name: "the volume reconciler does not rewrite the database Volume spec",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseVolumeRef(),
				Verb:    VerbApply,
				Parts:   []Part{PartSpec},
				Scope:   databaseScope(),
				Current: databaseVolumeObject("req-1"),
			},
		},
		{
			name: "the volume reconciler does not delete another Volume",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  Ref{Group: api.Group, Version: "v1beta1", Kind: "Volume", Namespace: api.SystemNamespace, Name: "other"},
				Verb:    VerbDelete,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
				Current: objectStored(api.Group+"/v1beta1", "Volume", api.SystemNamespace, "other", nil),
			},
		},
		{
			name: "the volume reconciler does not create the operation ConfigMap",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  operationConfigMapRef(),
				Verb:    VerbCreate,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
			},
		},
		{
			name: "the volume reconciler does not delete the operation ConfigMap",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  operationConfigMapRef(),
				Verb:    VerbDelete,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
				Current: nativeStored("ConfigMap", api.SystemNamespace, api.DatabaseOperationConfigMap, nil),
			},
		},
		{
			name: "the volume reconciler does not apply an adoption snapshot",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  Ref{Version: "v1", Kind: "ConfigMap", Namespace: api.SystemNamespace, Name: api.AdoptionSnapshotPrefix + "uid-1"},
				Verb:    VerbApply,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
				Current: nativeStored("ConfigMap", api.SystemNamespace, api.AdoptionSnapshotPrefix+"uid-1", map[string]string{api.AdoptionRecordLabel: api.AdoptionRecordValue, api.AdoptionUIDLabel: "uid-1", markers.ManagedBy: ManagedByValue}),
			},
		},
		{
			name: "the volume reconciler does not create another KOS namespace ConfigMap",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  Ref{Version: "v1", Kind: "ConfigMap", Namespace: api.SystemNamespace, Name: "unrelated"},
				Verb:    VerbCreate,
				Parts:   []Part{PartObject},
				Scope:   databaseScope(),
			},
		},
		{
			name: "the volume reconciler does not annotate another claim with the request id",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: api.SystemNamespace, Name: "other"},
				Verb:    VerbApply,
				Parts:   []Part{PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Current: nativeStored("PersistentVolumeClaim", api.SystemNamespace, "other", nil),
				Markers: []MarkerWrite{requestAnnotationMarker("req-1")},
			},
		},
		{
			name: "the request annotation belongs on the annotation carrier",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbCreate,
				Parts:   []Part{PartObject, PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Markers: []MarkerWrite{{Key: api.DatabaseRequestAnnotation, Carrier: markers.CarrierLabel, Value: "req-1", Present: true}},
			},
		},
		{
			name: "the application reconciler does not write the request annotation",
			req: Request{
				Subject: SubjectApplicationReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbApply,
				Parts:   []Part{PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Current: nativeStored("PersistentVolumeClaim", api.SystemNamespace, api.DatabaseVolumeName, nil),
				Markers: []MarkerWrite{requestAnnotationMarker("req-1")},
			},
		},
		{
			name: "the volume reconciler does not create the database claim without an owner",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbCreate,
				Parts:   []Part{PartObject, PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Labels:  map[string]string{markers.ManagedBy: ManagedByValue},
				Markers: []MarkerWrite{{Key: markers.ManagedBy, Carrier: markers.CarrierLabel, Value: ManagedByValue, Present: true}},
			},
		},
		{
			name: "the volume reconciler does not set managed-by on an adopted claim",
			req: Request{
				Subject: SubjectVolumeReconciler,
				Object:  databaseClaimRef(),
				Verb:    VerbApply,
				Parts:   []Part{PartMarker},
				Claim:   ClaimBound,
				Scope:   databaseScope(),
				Current: nativeStored("PersistentVolumeClaim", api.SystemNamespace, api.DatabaseVolumeName, map[string]string{
					markers.AdoptedBy:      api.DatabaseVolumeName,
					markers.AdoptionReason: api.DatabaseAdoptionReason,
				}),
				Markers: []MarkerWrite{{Key: markers.ManagedBy, Carrier: markers.CarrierLabel, Value: ManagedByValue, Present: true}},
			},
		},
	}
	for _, test := range denied {
		t.Run(test.name, func(t *testing.T) {
			err := Admit(test.req)
			var refusal *Denied
			if !errors.As(err, &refusal) {
				t.Fatalf("write was not refused: %v", err)
			}
			if refusal.Code() != 403 {
				t.Fatalf("refusal code = %d, want 403", refusal.Code())
			}
		})
	}
}

// databaseWorld is a writer over a fake cluster that can store the database
// Volume, its claim and the operation ConfigMap.
func databaseWorld(t *testing.T) (*Writer, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	gvrs := map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: "v1beta1", Resource: "volumes"}: "VolumeList",
		{Version: "v1", Resource: "configmaps"}:                     "ConfigMapList",
		{Version: "v1", Resource: "persistentvolumeclaims"}:         "PersistentVolumeClaimList",
	}
	scheme := runtime.NewScheme()
	for gvr, listKind := range gvrs {
		gvk := gvr.GroupVersion().WithKind(strings.TrimSuffix(listKind, "List"))
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		scheme.AddKnownTypeWithName(gvr.GroupVersion().WithKind(listKind), &unstructured.UnstructuredList{})
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, gvrs)
	tracker := clienttesting.NewFieldManagedObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder(), managedfields.NewDeducedTypeConverter())
	client.PrependReactor("*", "*", clienttesting.ObjectReaction(tracker))
	client.PrependReactor("create", "volumes", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		object.SetUID(types.UID("uid-" + object.GetName()))
		object.SetResourceVersion("1")
		return false, nil, nil
	})
	return &Writer{
		Dynamic: client,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "Volume"}: "volumes",
			{Kind: "ConfigMap"}:                "configmaps",
			{Kind: "PersistentVolumeClaim"}:    "persistentvolumeclaims",
		},
		Scope: Scope{Namespaces: map[string]bool{api.SystemNamespace: true}},
	}, client
}

// TestDatabaseVolumeWriteCarriesRequestAnnotation covers the requestId claim:
// creating the database Volume stores the request annotation on the annotation
// carrier, the delete is bound to the inspected UID and resourceVersion, and a
// replaced object is not deleted.
func TestDatabaseVolumeWriteCarriesRequestAnnotation(t *testing.T) {
	ctx := context.Background()
	writer, _ := databaseWorld(t)
	created, err := writer.Create(ctx, SubjectVolumeReconciler, Session{}, databaseVolumeObject("req-1"))
	if err != nil {
		t.Fatalf("create database Volume: %v", err)
	}
	if got := created.GetAnnotations()[api.DatabaseRequestAnnotation]; got != "req-1" {
		t.Fatalf("request annotation = %q, want req-1", got)
	}
	if _, found := created.GetLabels()[api.DatabaseRequestAnnotation]; found {
		t.Fatalf("request id leaked into labels: %v", created.GetLabels())
	}
	if got := created.GetLabels()[markers.ManagedBy]; got != ManagedByValue {
		t.Fatalf("managed-by = %q, want %q", got, ManagedByValue)
	}

	err = writer.DeleteObserved(ctx, SubjectVolumeReconciler, Session{}, "", RefOf(created), types.UID("stale-uid"), created.GetResourceVersion())
	if !apierrors.IsConflict(err) {
		t.Fatalf("delete with stale UID = %v, want conflict", err)
	}
	if err := writer.DeleteObserved(ctx, SubjectVolumeReconciler, Session{}, "", RefOf(created), created.GetUID(), created.GetResourceVersion()); err != nil {
		t.Fatalf("delete database Volume: %v", err)
	}
	if _, err := writer.Get(ctx, databaseVolumeRef()); !apierrors.IsNotFound(err) {
		t.Fatalf("database Volume still present after delete: %v", err)
	}
}

// TestDatabaseClaimAdoptionMarkersRouteToLabelsAndAnnotation covers the
// adopted claim's markers and their cleanup: adopt writes labels plus the
// adopted-at annotation and request annotation, and rollback clears them all,
// returning the claim to the unmanaged state.
func TestDatabaseClaimAdoptionMarkersRouteToLabelsAndAnnotation(t *testing.T) {
	ctx := context.Background()
	writer, client := databaseWorld(t)
	claim := nativeStored("PersistentVolumeClaim", api.SystemNamespace, api.DatabaseVolumeName, nil)
	claim.SetLabels(map[string]string{"app": "database"})
	stored, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}).Namespace(api.SystemNamespace).Create(ctx, claim, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("seed unmanaged claim: %v", err)
	}

	adopted, err := writer.MarkOn(ctx, SubjectVolumeReconciler, Session{}, stored, map[string]string{
		markers.AdoptedBy:             api.DatabaseVolumeName,
		markers.AdoptionReason:        api.DatabaseAdoptionReason,
		markers.OwnerUID:              "uid-volume",
		markers.AdoptedAt:             "2026-12-31T12:00:00Z",
		api.DatabaseRequestAnnotation: "req-adopt",
	}, nil)
	if err != nil {
		t.Fatalf("mark adopted claim: %v", err)
	}
	if adopted.GetAnnotations()[markers.AdoptedAt] != "2026-12-31T12:00:00Z" {
		t.Fatalf("adopted-at annotation missing: %v", adopted.GetAnnotations())
	}
	if _, found := adopted.GetLabels()[markers.AdoptedAt]; found {
		t.Fatalf("adopted-at stored as label: %v", adopted.GetLabels())
	}
	if adopted.GetAnnotations()[api.DatabaseRequestAnnotation] != "req-adopt" {
		t.Fatalf("request annotation missing after adopt: %v", adopted.GetAnnotations())
	}

	cleaned, err := writer.MarkOn(ctx, SubjectVolumeReconciler, Session{}, adopted, nil, []string{
		markers.ManagedBy,
		markers.AdoptedBy,
		markers.AdoptionReason,
		markers.OwnerUID,
		markers.AdoptedAt,
		markers.Released,
		api.DatabaseRequestAnnotation,
	})
	if err != nil {
		t.Fatalf("clear adopted markers: %v", err)
	}
	if len(cleaned.GetLabels()) != 1 || cleaned.GetLabels()["app"] != "database" {
		t.Fatalf("labels after cleanup = %v, want only the claim's own label", cleaned.GetLabels())
	}
	if len(cleaned.GetAnnotations()) != 0 {
		t.Fatalf("annotations after cleanup = %v, want none", cleaned.GetAnnotations())
	}
}
