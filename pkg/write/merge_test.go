package write

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// mergeGVRs is every class the merge tests read or write, with the list kind the
// fake tracker needs.
var mergeGVRs = map[schema.GroupVersionResource]string{
	{Group: api.Group, Version: "v1beta1", Resource: "applications"}:              "ApplicationList",
	{Version: "v1", Resource: "services"}:                                         "ServiceList",
	{Version: "v1", Resource: "configmaps"}:                                       "ConfigMapList",
	{Version: "v1", Resource: "persistentvolumeclaims"}:                           "PersistentVolumeClaimList",
	{Group: "media.example.com", Version: "v1", Resource: "libraries"}:            "LibraryList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:        "RoleList",
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}: "RoleBindingList",
}

// mergeWorld builds a writer over a fake cluster whose tracker evaluates a
// server-side apply with field ownership: the default fake tracker cannot, and
// C-05's merge rules are exactly what these tests judge.
func mergeWorld(t *testing.T, objects ...runtime.Object) (*dynamicfake.FakeDynamicClient, *Writer) {
	t.Helper()
	scheme := runtime.NewScheme()
	for gvr, listKind := range mergeGVRs {
		gvk := gvr.GroupVersion().WithKind(strings.TrimSuffix(listKind, "List"))
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		scheme.AddKnownTypeWithName(gvr.GroupVersion().WithKind(listKind), &unstructured.UnstructuredList{})
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, mergeGVRs)
	tracker := clienttesting.NewFieldManagedObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder(), managedfields.NewDeducedTypeConverter())
	for _, object := range objects {
		if err := tracker.Add(object); err != nil {
			t.Fatalf("seed the fake cluster with %T: %v", object, err)
		}
	}
	client.PrependReactor("*", "*", clienttesting.ObjectReaction(tracker))
	return client, &Writer{
		Dynamic: client,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "Application"}:       "applications",
			{Kind: "Service"}:                             "services",
			{Group: "media.example.com", Kind: "Library"}: "libraries",
		},
		Scope: Scope{Namespaces: map[string]bool{"apps": true}},
	}
}

// applicationDoc is a user's created application: attribution plus its owner.
func applicationDoc(name string) *unstructured.Unstructured {
	object := objectStored(api.Group+"/v1beta1", "Application", "apps", name, map[string]string{markers.ManagedBy: ManagedByValue})
	object.SetUID(types.UID("uid-" + name))
	return object
}

// membersDocument applies the visibility member list alone.
func membersDocument(name string, members ...string) *unstructured.Unstructured {
	list := make([]any, 0, len(members))
	for _, member := range members {
		list = append(list, member)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": "apps"},
		"spec":       map[string]any{"visibility": map[string]any{"members": list}},
	}}
}

// ObjectRef is the reference a test addresses an application by.
func applicationRef(name string) Ref {
	return Ref{Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "apps", Name: name}
}

// storedApplication reads one application back.
func storedApplication(t *testing.T, writer *Writer, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := writer.Get(context.Background(), applicationRef(name))
	if err != nil {
		t.Fatalf("read application %s: %v", name, err)
	}
	return object
}

// memberList reads the stored visibility member list.
func memberList(t *testing.T, object *unstructured.Unstructured) []any {
	t.Helper()
	members, _, err := unstructured.NestedSlice(object.Object, "spec", "visibility", "members")
	if err != nil {
		t.Fatalf("read members of %s: %v", object.GetName(), err)
	}
	return members
}

// TestApply__one_field_set_has_one_winner_and_the_other_writer_gets_409 covers
// KOSD-TC-24 / KOSD-AC-12: the second writer of one field set loses with a
// conflict that carries the object the server holds, and the stored field set is
// the winner's.
func TestApply__one_field_set_has_one_winner_and_the_other_writer_gets_409(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	bob := Session{Username: "bob", Role: RoleOwner}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("shared")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	created, err := writer.Apply(ctx, SubjectUser, alice, PartSpec, membersDocument("shared", "alice"))
	if err != nil {
		t.Fatalf("the owner's apply: %v", err)
	}

	_, err = writer.Apply(ctx, SubjectUser, bob, PartSpec, membersDocument("shared", "bob"))
	var conflict *Conflict
	if !errors.As(err, &conflict) {
		t.Fatalf("the second writer of one field set = %v, want a 409 conflict", err)
	}
	if conflict.Code() != 409 {
		t.Fatalf("conflict code = %d, want 409", conflict.Code())
	}
	if conflict.Current == nil || conflict.Current.GetUID() != created.GetUID() {
		t.Fatalf("conflict carries %v, want the stored object %s", conflict.Current, created.GetUID())
	}
	if members := memberList(t, storedApplication(t, writer, "shared")); len(members) != 1 || members[0] != "alice" {
		t.Fatalf("stored members = %v, want alice's", members)
	}
}

// TestApply__keeps_the_owner_the_creator_omitted covers KOSD-TC-24 / KOSD-AC-12
// and C-60: a merged write drops the fields its manager owns and the document
// omits, so the creator's manager refills spec.owner instead of erasing it.
func TestApply__keeps_the_owner_the_creator_omitted(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("shared")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	if _, err := writer.Apply(ctx, SubjectUser, alice, PartSpec, membersDocument("shared", "alice")); err != nil {
		t.Fatalf("apply members: %v", err)
	}
	owner, found, err := unstructured.NestedString(storedApplication(t, writer, "shared").Object, "spec", "owner")
	if err != nil || !found || owner != "alice" {
		t.Fatalf("owner = %q (found %v, err %v), want the creator alice", owner, found, err)
	}
}

// TestApply__assigns_the_session_owner_when_it_creates covers KOSD-TC-24 /
// KOSD-AC-12: a merged apply can create too, and C-60 still has the API write
// spec.owner from the session.
func TestApply__assigns_the_session_owner_when_it_creates(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata": map[string]any{
			"name":      "applied",
			"namespace": "apps",
			"labels":    map[string]any{markers.ManagedBy: ManagedByValue},
		},
		"spec": map[string]any{"visibility": map[string]any{"allowGuests": true}},
	}}
	created, err := writer.Apply(ctx, SubjectUser, alice, PartSpec, document)
	if err != nil {
		t.Fatalf("apply-create: %v", err)
	}
	owner, _, err := unstructured.NestedString(created.Object, "spec", "owner")
	if err != nil || owner != "alice" {
		t.Fatalf("apply-created owner = %q, want alice", owner)
	}
}

// TestApply__refuses_a_member_who_owns_neither_object covers KOSD-TC-24 /
// KOSD-AC-12: a non-owner's merged write is a 403 refusal and reaches no write,
// so the object keeps its version.
func TestApply__refuses_a_member_who_owns_neither_object(t *testing.T) {
	ctx := context.Background()
	client, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	carol := Session{Username: "carol", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("shared")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	before := storedApplication(t, writer, "shared")

	_, err := writer.Apply(ctx, SubjectUser, carol, PartSpec, membersDocument("shared", "carol"))
	var denied *Denied
	if !errors.As(err, &denied) || denied.Code() != 403 {
		t.Fatalf("a non-owner write = %v, want a 403 refusal", err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "patch" {
			t.Fatal("a refused write reached the API server")
		}
	}
	after := storedApplication(t, writer, "shared")
	if after.GetResourceVersion() != before.GetResourceVersion() {
		t.Fatal("the refused write changed the object")
	}
}

// TestApply__transfer_moves_the_owner_alone_and_the_other_field_set_loses covers
// KOSD-TC-24 / KOSD-AC-12 and C-60: a transfer of spec.owner carries no other
// field, so another writer's field still ends in a 409, and the owner-only
// document is the one force-applied under the owner manager.
func TestApply__transfer_moves_the_owner_alone(t *testing.T) {
	ctx := context.Background()
	client, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	bob := Session{Username: "bob", Role: RoleOwner}
	carol := Session{Username: "carol", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("transfer")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	if _, err := writer.Apply(ctx, SubjectUser, alice, PartSpec, membersDocument("transfer", "alice")); err != nil {
		t.Fatalf("alice writes her own members: %v", err)
	}
	mixed := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "transfer", "namespace": "apps"},
		"spec": map[string]any{
			"owner":      "carol",
			"visibility": map[string]any{"members": []any{"bob"}},
		},
	}}
	_, err := writer.Apply(ctx, SubjectUser, bob, PartSpec, mixed)
	var conflict *Conflict
	if !errors.As(err, &conflict) || conflict.Code() != 409 {
		t.Fatalf("a transfer overwrote another writer's field set: %v", err)
	}
	held := storedApplication(t, writer, "transfer")
	if owner, _, _ := unstructured.NestedString(held.Object, "spec", "owner"); owner != "alice" {
		t.Fatalf("a failed transfer changed the owner to %q", owner)
	}

	// The owner alone moves, written by the owner manager and forced.
	ownerDocument := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "transfer", "namespace": "apps"},
		"spec":       map[string]any{"owner": "carol"},
	}}
	if _, err := writer.Apply(ctx, SubjectUser, bob, PartSpec, ownerDocument); err != nil {
		t.Fatalf("transfer the owner: %v", err)
	}
	moved := storedApplication(t, writer, "transfer")
	if owner, _, _ := unstructured.NestedString(moved.Object, "spec", "owner"); owner != "carol" {
		t.Fatalf("owner after the transfer = %q, want carol", owner)
	}
	if members := memberList(t, moved); len(members) != 1 || members[0] != "alice" {
		t.Fatalf("the transfer changed the other field set: %v", members)
	}
	applies := 0
	for _, action := range client.Actions() {
		patch, ok := action.(clienttesting.PatchActionImpl)
		if !ok || patch.GetPatchType() != types.ApplyPatchType {
			continue
		}
		applies++
		if patch.GetPatchOptions().FieldManager != ownerManager {
			continue
		}
		if patch.GetPatchOptions().Force == nil || !*patch.GetPatchOptions().Force {
			t.Fatal("the owner transfer was not forced")
		}
		var document map[string]any
		if err := json.Unmarshal(patch.GetPatch(), &document); err != nil {
			t.Fatalf("decode the owner transfer document: %v", err)
		}
		spec, _ := document["spec"].(map[string]any)
		if len(spec) != 1 || spec["owner"] != "carol" {
			t.Fatalf("the owner transfer document = %v, want spec.owner alone", spec)
		}
	}
	if applies == 0 {
		t.Fatal("no server-side apply reached the API server")
	}

	// The new owner writes its own field set, and the owner stays.
	guests := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "transfer", "namespace": "apps"},
		"spec":       map[string]any{"visibility": map[string]any{"allowGuests": true}},
	}}
	if _, err := writer.Apply(ctx, SubjectUser, carol, PartSpec, guests); err != nil {
		t.Fatalf("the new owner writes its visibility: %v", err)
	}
	final := storedApplication(t, writer, "transfer")
	if owner, _, _ := unstructured.NestedString(final.Object, "spec", "owner"); owner != "carol" {
		t.Fatalf("the new owner's merged write erased the owner: %q", owner)
	}
	if guests, _, _ := unstructured.NestedBool(final.Object, "spec", "visibility", "allowGuests"); !guests {
		t.Fatal("the new owner's write was lost")
	}
}

// TestMarkers__set_and_remove_a_marker_on_its_carrier covers KOSD-TC-24 /
// KOSD-AC-12 and C-02/C-33: a
// marker write reads the stored object first, sets the declared carrier and
// removes the key on an empty value.
func TestMarkers__sets_and_removes_a_marker_on_its_carrier(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("marked")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	ref := applicationRef("marked")
	current, err := writer.Markers(ctx, SubjectUser, alice, ref, map[string]string{markers.Declined: "true"}, nil)
	if err != nil {
		t.Fatalf("set the decline marker: %v", err)
	}
	if got := current.GetLabels()[markers.Declined]; got != "true" {
		t.Fatalf("declined = %q, want true", got)
	}
	stored := storedApplication(t, writer, "marked")
	if stored.GetLabels()[markers.Declined] != "true" {
		t.Fatal("the marker did not reach the stored object")
	}
	removed, err := writer.MarkOn(ctx, SubjectUser, alice, stored, nil, []string{markers.Declined})
	if err != nil {
		t.Fatalf("remove the decline marker: %v", err)
	}
	if _, present := removed.GetLabels()[markers.Declined]; present {
		t.Fatal("the removed marker is still on the object")
	}
	if storedApplication(t, writer, "marked").GetLabels()[markers.Declined] != "" {
		t.Fatal("the removal did not reach the stored object")
	}
}

// TestMarkers__refuses_a_key_that_is_not_a_marker covers KOSD-TC-24 and the
// other half of C-02:
// a key outside the marker table is refused instead of written.
func TestMarkers__refuses_a_key_that_is_not_a_marker(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("marked")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	_, err := writer.Markers(ctx, SubjectUser, alice, applicationRef("marked"), map[string]string{"not-a-marker": "x"}, nil)
	var denied *Denied
	if !errors.As(err, &denied) {
		t.Fatalf("a non-marker key = %v, want a refusal", err)
	}
	if storedApplication(t, writer, "marked").GetLabels()["not-a-marker"] != "" {
		t.Fatal("a non-marker key was written")
	}
}

// TestSetFinalizers__gates_the_object_for_its_reconciler covers KOSD-TC-199 /
// KOSD-AC-89 and C-33/C-54: the
// object's own status writer sets the finalizer that keeps it observable, and
// releases it again.
func TestSetFinalizers__gates_the_object_for_its_reconciler(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("gated")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	ref := applicationRef("gated")
	finalizers := []string{"kos.tsic.top/application"}
	stored, err := writer.SetFinalizers(ctx, SubjectApplicationReconciler, ref, finalizers)
	if err != nil {
		t.Fatalf("set finalizers: %v", err)
	}
	if len(stored.GetFinalizers()) != 1 || stored.GetFinalizers()[0] != finalizers[0] {
		t.Fatalf("finalizers = %v, want %v", stored.GetFinalizers(), finalizers)
	}
	released, err := writer.SetFinalizers(ctx, SubjectApplicationReconciler, ref, nil)
	if err != nil {
		t.Fatalf("release finalizers: %v", err)
	}
	if len(released.GetFinalizers()) != 0 {
		t.Fatalf("finalizers after release = %v, want none", released.GetFinalizers())
	}
}

// TestSetFinalizers__refusesAReplacementAtTheObservedName covers C-02/C-06:
// when the caller passes the UID it observed, the write path compares it with
// the object it reads itself, so a replacement at the same name keeps its own
// finalizers instead of inheriting the caller's list.
func TestSetFinalizers__refusesAReplacementAtTheObservedName(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t, applicationDoc("gated"))
	stale := applicationRef("gated")
	stale.UID = "uid-observed-before"
	if _, err := writer.SetFinalizers(ctx, SubjectApplicationReconciler, stale, []string{"other"}); !apierrors.IsConflict(err) {
		t.Fatalf("set finalizers with a stale UID = %v, want a conflict", err)
	}
	stored := storedApplication(t, writer, "gated")
	if finalizers := stored.GetFinalizers(); len(finalizers) != 0 {
		t.Fatalf("finalizers = %v, want the stored object untouched", finalizers)
	}
	current := applicationRef("gated")
	current.UID = string(stored.GetUID())
	if _, err := writer.SetFinalizers(ctx, SubjectApplicationReconciler, current, []string{"other"}); err != nil {
		t.Fatalf("set finalizers with the observed UID: %v", err)
	}
}

// TestApply__writes_the_status_through_the_status_subresource covers KOSD-TC-24
// and C-03/C-07:
// the one status writer of a kind writes status without touching spec or
// metadata.
func TestApply__writes_the_status_through_the_status_subresource(t *testing.T) {
	ctx := context.Background()
	client, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("status")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "status", "namespace": "apps"},
		"status":     map[string]any{"phase": "Ready"},
	}}
	if _, err := writer.Apply(ctx, SubjectApplicationReconciler, Session{}, PartStatus, document); err != nil {
		t.Fatalf("write status: %v", err)
	}
	stored := storedApplication(t, writer, "status")
	if phase, _, _ := unstructured.NestedString(stored.Object, "status", "phase"); phase != "Ready" {
		t.Fatalf("status.phase = %q, want Ready", phase)
	}
	owner, _, _ := unstructured.NestedString(stored.Object, "spec", "owner")
	if owner != "alice" {
		t.Fatalf("the status write changed the spec owner to %q", owner)
	}
	subresource := false
	for _, action := range client.Actions() {
		patch, ok := action.(clienttesting.PatchAction)
		if ok && patch.GetSubresource() == "status" {
			subresource = true
		}
	}
	if !subresource {
		t.Fatal("the status write did not use the status subresource")
	}
}

// TestDeleteOwned__refuses_a_replaced_or_reowned_object covers KOSD-TC-24 and
// C-43/C-44: the
// delete is bound to the inspected UID and field ownership, so a replacement or
// an ownership change under the same name survives.
func TestDeleteOwned__refuses_a_replaced_or_reowned_object(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	document := applicationDoc("owned")
	document.SetUID("uid-owned")
	if _, err := writer.Create(ctx, SubjectUser, alice, document); err != nil {
		t.Fatalf("create application: %v", err)
	}
	if _, err := writer.Apply(ctx, SubjectUser, alice, PartSpec, membersDocument("owned", "alice")); err != nil {
		t.Fatalf("apply members: %v", err)
	}
	ref := applicationRef("owned")
	if err := writer.DeleteOwned(ctx, SubjectUser, alice, ref, ""); !apierrors.IsInvalid(err) {
		t.Fatalf("DeleteOwned without a UID = %v, want Invalid", err)
	}
	if err := writer.DeleteOwned(ctx, SubjectUser, alice, ref, "uid-replacement", "spec", "visibility", "members"); !apierrors.IsConflict(err) {
		t.Fatalf("DeleteOwned of a replaced object = %v, want Conflict", err)
	}
	if err := writer.DeleteOwned(ctx, SubjectUser, alice, ref, "uid-owned", "spec", "does-not-exist"); !apierrors.IsConflict(err) {
		t.Fatalf("DeleteOwned of a field the caller does not own = %v, want Conflict", err)
	}
	if err := writer.DeleteOwned(ctx, SubjectUser, alice, ref, "uid-owned", "spec", "visibility", "members"); err != nil {
		t.Fatalf("DeleteOwned of the inspected object: %v", err)
	}
	if _, err := writer.Get(ctx, ref); !apierrors.IsNotFound(err) {
		t.Fatalf("the owned object was not deleted: %v", err)
	}
}

// TestOwnsField__judges_the_field_manager_of_the_stored_object covers KOSD-TC-24
// and C-60's
// writer identity: ownership is read from managedFields, which a restart can
// verify, rather than from a label any object may carry.
func TestOwnsField__judges_the_field_manager_of_the_stored_object(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	alice := Session{Username: "alice", Role: RoleMember}
	if _, err := writer.Create(ctx, SubjectUser, alice, applicationDoc("fields")); err != nil {
		t.Fatalf("create application: %v", err)
	}
	if _, err := writer.Apply(ctx, SubjectUser, alice, PartSpec, membersDocument("fields", "alice")); err != nil {
		t.Fatalf("apply members: %v", err)
	}
	stored := storedApplication(t, writer, "fields")
	if !OwnsField(stored, SubjectUser, alice, "spec", "visibility", "members") {
		t.Fatal("the writer that applied the field does not own it")
	}
	if OwnsField(stored, SubjectUser, Session{Username: "bob", Role: RoleOwner}, "spec", "visibility", "members") {
		t.Fatal("a field set is owned by a manager that never wrote it")
	}
	if OwnsField(nil, SubjectUser, alice, "spec") {
		t.Fatal("ownership was reported for no object")
	}
}

// TestResourceName__resolves_a_discovered_kind_before_the_native_table covers
// KOSD-TC-35 / KOSD-AC-17 and C-33: a discovered name wins, the native table is the fallback, and a kind
// outside both is refused with the object named.
func TestResourceName__resolves_a_discovered_kind_before_the_native_table(t *testing.T) {
	_, writer := mergeWorld(t)
	name, err := writer.ResourceName(Ref{Group: "media.example.com", Version: "v1", Kind: "Library"})
	if err != nil || name != "libraries" {
		t.Fatalf("discovered Library = %q (%v), want libraries", name, err)
	}
	name, err = writer.ResourceName(Ref{Version: "v1", Kind: "ConfigMap"})
	if err != nil || name != "configmaps" {
		t.Fatalf("native ConfigMap = %q (%v), want configmaps", name, err)
	}
	_, err = writer.ResourceName(Ref{Group: "unknown.example.com", Version: "v1", Kind: "Thing"})
	var unknown *UnknownResource
	if !errors.As(err, &unknown) {
		t.Fatalf("unknown kind = %v, want an UnknownResource", err)
	}
	if !strings.Contains(unknown.Error(), "Thing") {
		t.Fatalf("the refusal does not name the object: %v", unknown)
	}
}

// TestApply__renders_namespaced_role_and_rolebinding covers KOSD-C-04 and
// KOSD-C-32: a package render may carry the namespaced Role and RoleBinding
// that authorize its own workload inside the declared application namespace.
func TestApply__renders_namespaced_role_and_rolebinding(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	labels := map[string]any{markers.ManagedBy: ManagedByValue, markers.OwnerUID: "uid-application"}
	role := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "Role",
		"metadata":   map[string]any{"name": "kos-filemanager", "namespace": "apps", "labels": labels},
		"rules": []any{map[string]any{
			"apiGroups": []any{"kos.tsic.top"}, "resources": []any{"volumes"}, "verbs": []any{"get", "list"},
		}},
	}}
	binding := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "RoleBinding",
		"metadata":   map[string]any{"name": "kos-filemanager", "namespace": "apps", "labels": labels},
		"roleRef":    map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "kos-filemanager"},
		"subjects":   []any{map[string]any{"kind": "ServiceAccount", "name": "kos-filemanager", "namespace": "apps"}},
	}}
	for _, object := range []*unstructured.Unstructured{role, binding} {
		if _, err := writer.Apply(ctx, SubjectApplicationReconciler, Session{}, PartSpec, object); err != nil {
			t.Fatalf("apply rendered %s: %v", object.GetKind(), err)
		}
		ref := RefOf(object)
		stored, err := writer.Get(ctx, ref)
		if err != nil {
			t.Fatalf("read rendered %s: %v", object.GetKind(), err)
		}
		if stored.GetLabels()[markers.OwnerUID] != "uid-application" {
			t.Fatalf("%s owner-uid = %q, want the application UID", object.GetKind(), stored.GetLabels()[markers.OwnerUID])
		}
	}
}

// TestApplyForce__takes_the_field_set_its_reconcile_policy_has_to_win covers
// KOSD-TC-35 / KOSD-AC-17 and C-04/C-35: the application reconciler's forced apply takes a downstream field
// set from another writer, while a subject the allocation does not grant force
// is refused.
func TestApplyForce__takes_the_field_set_its_reconcile_policy_has_to_win(t *testing.T) {
	ctx := context.Background()
	service := objectStored("v1", "Service", "apps", "web", map[string]string{
		markers.ManagedBy: ManagedByValue,
		markers.OwnerUID:  "uid-application",
	})
	service.Object["spec"] = map[string]any{"selector": map[string]any{"app": "old"}}
	_, writer := mergeWorld(t, service)
	selector := func(value string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Service",
			"metadata":   map[string]any{"name": "web", "namespace": "apps"},
			"spec":       map[string]any{"selector": map[string]any{"app": value}},
		}}
	}
	ref := Ref{Version: "v1", Kind: "Service", Namespace: "apps", Name: "web"}
	if _, err := writer.Apply(ctx, SubjectInstaller, Session{}, PartObject, selector("old")); err != nil {
		t.Fatalf("installer writes the service: %v", err)
	}
	if _, err := writer.ApplyForce(ctx, SubjectApplicationReconciler, Session{}, PartSpec, selector("new")); err != nil {
		t.Fatalf("forced reconcile write: %v", err)
	}
	stored, err := writer.Get(ctx, ref)
	if err != nil {
		t.Fatalf("read the service: %v", err)
	}
	if app, _, _ := unstructured.NestedString(stored.Object, "spec", "selector", "app"); app != "new" {
		t.Fatalf("selector = %q, want the reconcile policy's new", app)
	}
	_, err = writer.ApplyForce(ctx, SubjectEndpointReconciler, Session{}, PartSpec, selector("route"))
	var denied *Denied
	if !errors.As(err, &denied) || !strings.Contains(denied.Reason, "force") {
		t.Fatalf("a subject outside the force allocation = %v, want a refusal", err)
	}
}

// TestApplyClaim__keeps_the_two_claim_rows_apart covers KOSD-TC-24's write
// allocation and C-04/C-39/C-40: a bound
// claim is the volume reconciler's row, a migration target the migration flow's,
// and neither subject writes or deletes the other's claim.
func TestApplyClaim__keeps_the_two_claim_rows_apart(t *testing.T) {
	ctx := context.Background()
	_, writer := mergeWorld(t)
	claimDocument := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name":      "data",
			"namespace": "apps",
			"labels": map[string]any{
				markers.ManagedBy: ManagedByValue,
				markers.OwnerUID:  "uid-volume",
			},
		},
		"spec": map[string]any{"storageClassName": "local-path"},
	}}
	ref := Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "data"}
	if _, err := writer.ApplyClaim(ctx, SubjectVolumeReconciler, Session{}, ClaimBound, claimDocument); err != nil {
		t.Fatalf("volume reconciler applies its bound claim: %v", err)
	}
	_, err := writer.ApplyClaim(ctx, SubjectMigrationReconciler, Session{}, ClaimMigrationTarget, claimDocument)
	var denied *Denied
	if !errors.As(err, &denied) || denied.Code() != 403 {
		t.Fatalf("the migration flow applied a bound claim: %v", err)
	}
	// The migration flow's own row is created and deleted by it, so a target
	// claim belongs to the flow and not to a volume.
	scratch := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name":      "scratch",
			"namespace": "apps",
			"labels": map[string]any{
				markers.ManagedBy: ManagedByValue,
				markers.OwnerUID:  "uid-restore",
			},
		},
		"spec": map[string]any{"storageClassName": "local-path"},
	}}
	scratchRef := Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "scratch"}
	if _, err := writer.CreateClaim(ctx, SubjectMigrationReconciler, Session{}, ClaimMigrationTarget, scratch); err != nil {
		t.Fatalf("the migration flow applies its target claim: %v", err)
	}
	if err := writer.DeleteClaim(ctx, SubjectMigrationReconciler, Session{}, ClaimMigrationTarget, scratchRef); err != nil {
		t.Fatalf("the migration flow deletes its target claim: %v", err)
	}
	if err := writer.DeleteClaim(ctx, SubjectVolumeReconciler, Session{}, ClaimBound, ref); err != nil {
		t.Fatalf("the volume reconciler deletes its bound claim: %v", err)
	}
	if _, err := writer.Get(ctx, ref); !apierrors.IsNotFound(err) {
		t.Fatalf("the bound claim was not deleted: %v", err)
	}
}

// TestOwnedKinds__lists_every_kind_that_carries_an_owner covers KOSD-TC-24 and
// C-60/C-63: the
// owner-carrying kinds are the five C-60 names, sorted so the answer is stable.
func TestOwnedKinds__lists_every_kind_that_carries_an_owner(t *testing.T) {
	want := []string{"Application", "BackupPolicy", "RestoreJob", "Volume", "VolumeMigration"}
	got := OwnedKinds()
	if len(got) != len(want) {
		t.Fatalf("owned kinds = %v, want %v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("owned kinds = %v, want %v", got, want)
		}
	}
}

// TestErrors__name_the_refusal_and_keep_the_server_explanation covers KOSD-TC-24,
// KOSD-TC-29 and C-03/C-05/C-12's error surface: a denial names subject and object, a conflict carries the
// current object and unwraps to the server error.
func TestErrors__name_the_refusal_and_keep_the_server_explanation(t *testing.T) {
	ref := Ref{Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "apps", Name: "shared"}
	denied := &Denied{Subject: SubjectUser, Object: ref, Reason: "not the owner"}
	if denied.Code() != 403 {
		t.Fatalf("denial code = %d, want 403", denied.Code())
	}
	if !strings.Contains(denied.Error(), string(SubjectUser)) || !strings.Contains(denied.Error(), "shared") {
		t.Fatalf("denial does not name subject and object: %v", denied)
	}
	server := apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "applications"}, "shared", errors.New("field owned by another manager"))
	conflict := &Conflict{Object: ref, Current: applicationDoc("shared"), Err: server}
	if conflict.Code() != 409 {
		t.Fatalf("conflict code = %d, want 409", conflict.Code())
	}
	if !errors.Is(conflict, server) {
		t.Fatalf("the server error is not exposed: %v", conflict.Unwrap())
	}
	if !strings.Contains(conflict.Error(), "shared") {
		t.Fatalf("the conflict does not name the object: %v", conflict)
	}
	if conflict.Object.Key() != ref.Key() {
		t.Fatalf("conflict key = %q, want %q", conflict.Object.Key(), ref.Key())
	}
}

// TestRef__renders_the_object_the_errors_and_keys_name covers KOSD-TC-24 and
// C-05's identity
// rendering: a namespaced object and a cluster object read differently, and the
// key is the wire form C-05 uses.
func TestRef__renders_the_object_the_errors_and_keys_name(t *testing.T) {
	namespaced := Ref{Group: "", Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "record"}
	if got := namespaced.String(); got != "core ConfigMap apps/record" {
		t.Fatalf("namespaced rendering = %q", got)
	}
	cluster := Ref{Group: api.Group, Version: "v1beta1", Kind: "Provider", Name: "builtin"}
	if got := cluster.String(); got != api.Group+" Provider builtin" {
		t.Fatalf("cluster rendering = %q", got)
	}
	if key := namespaced.Key(); key != "/ConfigMap/apps/record" {
		t.Fatalf("key = %q", key)
	}
}
