package extension

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
)

// readGrantBackendListKinds covers every resource one resident read-grant
// pass lists or reads, including the controller-backend pass.
func readGrantBackendListKinds() map[schema.GroupVersionResource]string {
	kinds := map[schema.GroupVersionResource]string{}
	for gvr, kind := range readGrantListKinds {
		kinds[gvr] = kind
	}
	for gvr, kind := range controllerBackendListKinds {
		kinds[gvr] = kind
	}
	return kinds
}

// readGrantTestClient builds the cluster the resident read-grant entry reads:
// the pre-created registration documents, the control-plane role, the served
// definition, the installation namespaces and the same identity reactors the
// controller-backend tests use (no namespaces read grant, dry-run Role probe,
// account UIDs).
func readGrantTestClient(t *testing.T, ledger *approval.Ledger, objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	base := registrationConfigMaps()
	registration := base[0].(*unstructured.Unstructured).DeepCopy()
	data := map[string]any{
		controllerbackend.ControllerRuntimeConfigKey: "[]",
		approval.DiagnosticsKey:                      "[]",
	}
	if ledger != nil {
		ledgerData, err := approval.LedgerData(*ledger)
		if err != nil {
			t.Fatalf("ledger data: %v", err)
		}
		for key, value := range ledgerData {
			data[key] = value
		}
	}
	registration.Object["data"] = data
	seeded := append([]runtime.Object{registration, base[1], readGrantRole()}, approvalTestClusterObjects()...)
	seeded = append(seeded, objects...)
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), readGrantBackendListKinds(), seeded...)
	client.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, "", errors.New("namespaces read is not granted"))
	})
	client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		options := metav1.CreateOptions{}
		if withOptions, ok := action.(interface {
			GetCreateOptions() metav1.CreateOptions
		}); ok {
			options = withOptions.GetCreateOptions()
		}
		if len(options.DryRun) == 0 {
			return false, nil, nil
		}
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		namespace := object.GetNamespace()
		if _, err := client.Tracker().Get(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, "", namespace); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, namespace)
			}
			return true, nil, err
		}
		return true, object.DeepCopy(), nil
	})
	client.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if object.GetUID() == "" {
			object.SetUID(types.UID("sa-uid-" + object.GetName()))
		}
		return false, nil, nil
	})
	return client
}

func writeGrantRolePresent(t *testing.T, client *dynamicfake.FakeDynamicClient, namespace, name string) bool {
	t.Helper()
	_, err := client.Resource(rolesGVRTest).Namespace(namespace).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read write grant role %s/%s: %v", namespace, name, err)
	}
	return true
}

// TestReconcileReadGrant__unreadable_application_namespace_is_isolated pins
// KOSD-C-126/C-127 through the resident entry: a declared namespace whose
// probe cannot answer never aborts user-write or backend reconciliation for
// the other namespaces, and a grant issued before its probe failed is still
// withdrawn while an unrelated new backend completes authorization, SAR and
// registration in the same round.
func TestReconcileReadGrant__unreadable_application_namespace_is_isolated(t *testing.T) {
	declaration := sharedApprovalDeclaration()

	t.Run("a never approved missing namespace is not written and does not block the round", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := packApprovalComponent(t, "other-classes", "uid-other-classes", "test://other-classes", declaration, artifacts)
		entry := approvalEntryFor("other-classes", digest)
		client := readGrantTestClient(t, approval.InitialLedger(), component)
		model := installApprovalSARModel(t, client)
		// The API server refuses a namespaced write into the absent namespace.
		client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
			object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			if len(createDryRun(action)) == 0 && object.GetNamespace() == "team-missing" {
				return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, "team-missing")
			}
			return false, nil, nil
		})
		options := ReadGrantOptions{
			Namespace:    "kos-system",
			Applications: []string{"team-a", "team-missing"},
			Artifacts:    artifacts,
			SharedClassDeleteApprovals: &approval.Input{
				Revision: "1", Entries: []approval.Entry{entry},
			},
		}
		if err := ReconcileReadGrant(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile with a missing application namespace: %v", err)
		}
		if writeGrantRolePresent(t, client, "team-missing", WriteGrantPrefix+"other-classes") {
			t.Fatal("a user write grant was written into the missing namespace")
		}
		if !storedAccountCanDelete(t, client, "team-a", "other-classes-controller", "gadgets") {
			t.Fatal("the valid backend received no delete grant")
		}
		if !model.askedDelete("team-a", "other-classes-controller") {
			t.Fatal("the valid backend's delete permission was not verified by SubjectAccessReview")
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "other-classes", "widget")
		if registration["permissionsVerified"] != true {
			t.Fatalf("valid backend registration = %+v, want verified", registration)
		}
		ledger := approvalBindingRecord(t, approvalRegistrationData(t, client))
		if ledger.States[entry.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, entry) {
			t.Fatalf("valid entry state = %q bindings = %+v, want active and enabled", ledger.States[entry.CanonicalKey()], ledger.Bindings)
		}
	})

	t.Run("a previously granted namespace whose probe fails still loses its grants while a new backend completes", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		badComponent, badDigest := packApprovalComponent(t, "bad-classes", "uid-bad-classes", "test://bad-classes", declaration, artifacts)
		badA := approvalEntryFor("bad-classes", badDigest)
		badB := badA
		badB.Namespace = "team-b"
		client := readGrantTestClient(t, approval.InitialLedger(), badComponent)
		model := installApprovalSARModel(t, client)
		options := ReadGrantOptions{
			Namespace:    "kos-system",
			Applications: []string{"team-a", "team-b", "team-missing"},
			Artifacts:    artifacts,
			SharedClassDeleteApprovals: &approval.Input{
				Revision: "1", Entries: []approval.Entry{badA, badB},
			},
		}
		if err := ReconcileReadGrant(context.Background(), client, options); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		if !storedAccountCanDelete(t, client, "team-b", "bad-classes-controller", "gadgets") {
			t.Fatal("the initial team-b grant was not issued")
		}
		if !writeGrantRolePresent(t, client, "team-b", WriteGrantPrefix+"bad-classes") {
			t.Fatal("the initial team-b user write grant was not issued")
		}

		goodComponent, goodDigest := packApprovalComponent(t, "other-classes", "uid-other-classes", "test://other-classes", declaration, artifacts)
		if _, err := client.Resource(systemComponentResource).Create(context.Background(), goodComponent, metav1.CreateOptions{}); err != nil {
			t.Fatalf("install the unrelated component: %v", err)
		}
		good := approvalEntryFor("other-classes", goodDigest)
		client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
			object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			if len(createDryRun(action)) > 0 && object.GetNamespace() == "team-b" {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "roles"}, object.GetName(), errors.New("the probe cannot observe team-b"))
			}
			return false, nil, nil
		})
		options.SharedClassDeleteApprovals = &approval.Input{
			Revision: "2", Entries: []approval.Entry{badA, badB, good},
		}
		if err := ReconcileReadGrant(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile with an unreadable namespace probe: %v", err)
		}

		if storedAccountCanDelete(t, client, "team-b", "bad-classes-controller", "gadgets") {
			t.Fatal("the old team-b delete grant survived an unreadable namespace probe")
		}
		for _, gvr := range []schema.GroupVersionResource{rolesGVRTest, roleBindingsGVRTest} {
			if _, err := client.Resource(gvr).Namespace("team-b").Get(context.Background(), "bad-classes-controller", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("old team-b %s read = %v, want NotFound", gvr.Resource, err)
			}
		}
		if writeGrantRolePresent(t, client, "team-b", WriteGrantPrefix+"bad-classes") {
			t.Fatal("the old team-b user write grant survived an unreadable namespace probe")
		}
		if !storedAccountCanDelete(t, client, "team-a", "bad-classes-controller", "gadgets") {
			t.Fatal("the kept team-a grant was withdrawn with the unreadable namespace")
		}
		if !writeGrantRolePresent(t, client, "team-a", WriteGrantPrefix+"bad-classes") {
			t.Fatal("the kept team-a user write grant was withdrawn")
		}

		diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionUnverified ||
			diagnostics[0].Component != "bad-classes" || diagnostics[0].Namespace != "team-b" {
			t.Fatalf("diagnostics = %+v, want one %s for bad-classes/team-b", diagnostics, approval.CodePermissionUnverified)
		}
		badRegistration := registrationEntryOf(t, registrations(t, client, "kos-system"), "bad-classes", "widget")
		if badRegistration["permissionsProblem"] != approval.CodePermissionUnverified {
			t.Fatalf("bad backend registration = %+v, want %s", badRegistration, approval.CodePermissionUnverified)
		}

		if !storedAccountCanDelete(t, client, "team-a", "other-classes-controller", "gadgets") {
			t.Fatal("the unrelated new backend received no delete grant")
		}
		if !model.askedDelete("team-a", "other-classes-controller") {
			t.Fatal("the unrelated new backend's delete permission was not verified by SubjectAccessReview")
		}
		goodRegistration := registrationEntryOf(t, registrations(t, client, "kos-system"), "other-classes", "widget")
		if goodRegistration["permissionsVerified"] != true {
			t.Fatalf("unrelated new backend registration = %+v, want verified", goodRegistration)
		}
		ledger := approvalBindingRecord(t, approvalRegistrationData(t, client))
		if ledger.LastAcceptedRevision != "2" || ledger.States[good.CanonicalKey()] != approval.StateActive ||
			!entryBindingEnabled(ledger, good) {
			t.Fatalf("ledger = revision %q states %+v bindings %+v, want revision 2 with the new entry active and bound",
				ledger.LastAcceptedRevision, ledger.States, ledger.Bindings)
		}
		if ledger.States[badA.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, badA) {
			t.Fatalf("kept entry state = %q bindings = %+v, want active and bound", ledger.States[badA.CanonicalKey()], ledger.Bindings)
		}
	})
}
