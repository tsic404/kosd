package extension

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
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/write"
)

// gateReleaseRecordFor stores a release record carrying the given owner UID.
func gateReleaseRecordFor(t *testing.T, uid, owner string) *unstructured.Unstructured {
	t.Helper()
	record := gateReleaseRecord(t, types.UID(uid))
	labels := record.GetLabels()
	labels[write.ActionOwnerLabel] = owner
	record.SetLabels(labels)
	return record
}

// KOSD-TC-111 / KOSD-C-102: a second release waits for the next round with its
// registered inventory still held, so the withdrawal's projection stays exact.
func TestGateReconcile__releases_one_unreadable_component_per_pass(t *testing.T) {
	artifacts := MemoryArtifacts{}
	content, _, err := Pack(Declaration{}, nil)
	if err != nil {
		t.Fatalf("pack the empty declaration: %v", err)
	}
	artifacts["test://broken"] = content
	digest := "sha256:" + strings.Repeat("0", 64)
	objects := []runtime.Object{
		gateComponent("one", "uid-one", "test://broken", digest, true, ComponentFinalizer),
		gateComponent("two", "uid-two", "test://broken", digest, true, ComponentFinalizer),
		gateInventory(t, "uid-one", Registered{Identifier: "demo.one"}),
		gateInventory(t, "uid-two", Registered{Identifier: "demo.two"}),
		gateReleaseRecord(t, "uid-one"),
		gateReleaseRecord(t, "uid-two"),
	}
	_, gate := newDeprovisionGate(t, artifacts, objects...)
	ctx := context.Background()

	blocked, releases, err := gate.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(releases) != 1 || len(blocked) != 1 {
		t.Fatalf("releases = %+v, blocked = %+v, want one release and one held", releases, blocked)
	}
	if blocked[0].Name == releases[0].Name {
		t.Fatalf("the same component is released and held: %+v", releases[0])
	}
	if blocked[0].Held == nil {
		t.Fatal("the waiting component lost its registered inventory")
	}
	if err := gate.FinishRelease(ctx, releases[0].Component); err != nil {
		t.Fatalf("finish the first release: %v", err)
	}

	blocked, releases, err = gate.Reconcile(ctx)
	if err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if len(releases) != 1 || len(blocked) != 0 {
		t.Fatalf("releases = %+v, blocked = %+v, want the second release alone", releases, blocked)
	}
	if releases[0].Name == "" || releases[0].Held == nil {
		t.Fatalf("second release = %+v, want the waiting component with its inventory", releases[0])
	}
}

// KOSD-TC-111 / KOSD-C-102: a component that never registered an inventory has
// nothing to withdraw, so its accepted release reaches the terminal state
// instead of waiting for facts that never existed.
func TestGateReconcile__releases_an_unreadable_component_without_its_inventory(t *testing.T) {
	artifacts := MemoryArtifacts{}
	content, digest, err := Pack(Declaration{}, nil)
	if err != nil {
		t.Fatalf("pack the empty declaration: %v", err)
	}
	artifacts["test://broken"] = content
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("broken", "uid-broken", "test://broken", digest, true, ComponentFinalizer),
		gateReleaseRecord(t, "uid-broken"),
	)
	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(blocked) != 0 || len(releases) != 1 || releases[0].Name != "broken" {
		t.Fatalf("releases = %+v, blocked = %+v, want the release to run", releases, blocked)
	}
	if releases[0].Held != nil {
		t.Fatalf("held inventory = %+v, want none recorded", releases[0].Held)
	}
	if err := gate.FinishRelease(context.Background(), releases[0].Component); err != nil {
		t.Fatalf("finish the release: %v", err)
	}
	if stored := gateStoredComponent(t, client, "broken"); hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the released component kept the finalizer that made the deletion hang")
	}
}

// KOSD-TC-111 / KOSD-C-102: one component never consumes another's release.
func TestGateReleaseRecord__ignores_a_record_of_another_component(t *testing.T) {
	artifacts := MemoryArtifacts{}
	content, digest, err := Pack(Declaration{}, nil)
	if err != nil {
		t.Fatalf("pack the empty declaration: %v", err)
	}
	artifacts["test://broken"] = content
	_, gate := newDeprovisionGate(t, artifacts,
		gateComponent("broken", "uid-broken", "test://broken", digest, true, ComponentFinalizer),
		gateInventory(t, "uid-broken", Registered{Identifier: "demo.broken"}),
		gateReleaseRecordFor(t, "uid-broken", "uid-other"),
	)
	blocked, releases, err := gate.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(releases) != 0 || len(blocked) != 1 {
		t.Fatalf("releases = %+v, blocked = %+v, want the foreign record ignored", releases, blocked)
	}
}

// KOSD-TC-111 / KOSD-C-102: a release without an inventory still leaves a
// readable empty final record.
func TestGateFinishRelease__writes_an_empty_manifest_without_an_inventory(t *testing.T) {
	uid := types.UID("uid-release")
	client, gate := newDeprovisionGate(t, MemoryArtifacts{},
		gateComponent("broken", string(uid), "", "", true, ComponentFinalizer),
		gateReleaseRecord(t, uid),
	)
	if err := gate.FinishRelease(context.Background(), gateStoredComponent(t, client, "broken")); err != nil {
		t.Fatalf("finish release: %v", err)
	}
	if stored := gateStoredComponent(t, client, "broken"); hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the released component kept the gate finalizer")
	}
	manifest, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the abandonment manifest: %v", err)
	}
	encoded, _, _ := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	residuals, err := DecodeResiduals(encoded)
	if err != nil || len(residuals) != 0 {
		t.Fatalf("manifest entries = %+v (err %v), want an empty readable record", residuals, err)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the consumed action record survived (err %v)", err)
	}
}

// KOSD-TC-111 / KOSD-C-29: a transient read failure keeps the uninstall open
// instead of dropping data.
func TestGateReconcile__fails_the_round_when_a_class_cannot_be_listed(t *testing.T) {
	artifacts := MemoryArtifacts{}
	declaration := Declaration{
		Identifier: "demo.flaky", Version: "1.0.0", APIGroup: "flaky.example.test",
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: "flaky.example.test", Kind: "Widget", Resource: "widgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
		Retention: []Retention{{Resource: ClassObjectClasses, Keep: true}},
	}
	digest := publishUpgradePackage(t, artifacts, "test://flaky", declaration)
	listKinds := gateListKinds()
	classResource := schema.GroupVersionResource{Group: "flaky.example.test", Version: "v1", Resource: "widgets"}
	listKinds[classResource] = "FlakyWidgetList"
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds,
		gateComponent("flaky", "uid-flaky", "test://flaky", digest, true, ComponentFinalizer))
	installComponentApplyReactor(client)
	installProviderApplyReactor(client)
	client.PrependReactor("list", "widgets", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetResource().Group != classResource.Group {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected list failure"))
	})
	resources := gateResources()
	gate := &Gate{
		Dynamic:   client,
		Resources: resources,
		Status:    &write.Writer{Dynamic: client, Resources: resources},
		Artifacts: artifacts,
	}
	if _, _, err := gate.Reconcile(context.Background()); err == nil {
		t.Fatal("a class that cannot be listed reported a successful uninstall")
	}
	stored := gateStoredComponent(t, client, "flaky")
	if !hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the finalizer was released although the data fate could not be judged")
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName("uid-flaky"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a residual manifest was written for an unjudged uninstall (err %v)", err)
	}
}
