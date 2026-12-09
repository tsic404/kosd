package access_test

import (
	"context"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// listingSource answers both object reads; the list carries the objects a
// selector or a scope walks.
type listingSource struct {
	objects map[string]map[string]any
	list    []map[string]any
	listErr error
}

// Get implements controlplane.ObjectSource.
func (s listingSource) Get(_ context.Context, object controlplane.ObjectType, namespace, name string) (controlplane.ObservedObject, error) {
	found, ok := s.objects[sourceKey(object, namespace, name)]
	if !ok {
		return controlplane.ObservedObject{}, apierrors.NewNotFound(schema.GroupResource{Group: object.Group, Resource: object.Resource}, name)
	}
	return controlplane.ObservedObject{Object: found}, nil
}

// List implements controlplane.ObjectSource.
func (s listingSource) List(context.Context, controlplane.ObjectType, string) ([]controlplane.ObservedObject, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	observed := make([]controlplane.ObservedObject, 0, len(s.list))
	for _, object := range s.list {
		observed = append(observed, controlplane.ObservedObject{Object: object})
	}
	return observed, nil
}

// objectRef names one kernel object for a request.
func objectRef(kind, namespace, name string) controlplane.ObjectRef {
	return controlplane.ObjectRef{Group: api.Group, Kind: kind, Namespace: namespace, Name: name}
}

// specObject builds a raw object with the fields a case sets.
func specObject(fields map[string]any) map[string]any {
	return map[string]any{"spec": fields}
}

// TestUnansweredRole__RefusesEveryDecision pins C-59's identity gate: a session
// with no account or with a role the policy does not know is refused before any
// object is judged, while a pre-authorization carries the grant it already has.
// KOSD-TC-31.
func TestUnansweredRole__RefusesEveryDecision(t *testing.T) {
	policy := &access.Policy{}
	for _, session := range []access.Session{
		{},
		{Username: "alice"},
		{Username: "alice", Role: write.Role("operator")},
	} {
		grant, err := policy.Decide(context.Background(), session, controlplane.Request{Verb: controlplane.VerbRead})
		if err == nil {
			t.Fatalf("session %+v was admitted", session)
		}
		if grant.Actor != session.Username {
			t.Fatalf("grant actor = %q, want the refused account %q", grant.Actor, session.Username)
		}
	}
	// A signed-in session's pre-authorization asks only about identity, so it
	// completes before the object is read.
	grant, err := policy.Decide(context.Background(), access.Session{Username: "alice", Role: write.RoleMember},
		controlplane.Request{Verb: controlplane.VerbRead, Preauth: true})
	if err != nil || grant.Actor != "alice" {
		t.Fatalf("pre-authorization = %+v, %v", grant, err)
	}
	// An unjudged verb is an error, not a silent allow.
	if _, err := policy.Decide(context.Background(), access.Session{Username: "alice", Role: write.RoleMember},
		controlplane.Request{Verb: controlplane.Verb("observe")}); err == nil {
		t.Fatal("an unknown verb was admitted")
	}
}

// TestApplicationVisibility__FollowsOwnerMembersAndGuests pins C-59's read
// predicate: the owner and the global Owner always read an application, a
// member reads it only when the member list names it, and a guest only when the
// object allows guests.
// KOSD-TC-30.
func TestApplicationVisibility__FollowsOwnerMembersAndGuests(t *testing.T) {
	policy := &access.Policy{}
	application := specObject(map[string]any{
		"owner":      "alice",
		"visibility": map[string]any{"members": []any{"bob", 7}, "allowGuests": true},
	})
	ref := objectRef("Application", "apps", "shop")
	cases := []struct {
		name    string
		session access.Session
		object  map[string]any
		hidden  bool
	}{
		{name: "owner", session: access.Session{Username: "alice", Role: write.RoleMember}, object: application},
		{name: "global owner", session: access.Session{Username: "root", Role: write.RoleOwner}, object: application},
		{name: "listed member", session: access.Session{Username: "bob", Role: write.RoleMember}, object: application},
		{name: "unlisted member", session: access.Session{Username: "carol", Role: write.RoleMember}, object: application, hidden: true},
		{name: "guest allowed", session: access.Session{Username: "guest", Role: write.RoleGuest}, object: application},
		{name: "guest denied", session: access.Session{Username: "guest", Role: write.RoleGuest},
			object: specObject(map[string]any{"owner": "alice"}), hidden: true},
		{name: "member of an object without a list", session: access.Session{Username: "bob", Role: write.RoleMember},
			object: specObject(map[string]any{"owner": "alice"}), hidden: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := policy.Decide(context.Background(), testCase.session, controlplane.Request{
				Verb: controlplane.VerbRead, Ref: ref, Object: testCase.object,
			})
			if testCase.hidden && err != controlplane.ErrHidden {
				t.Fatalf("decision = %v, want the application hidden", err)
			}
			if !testCase.hidden && err != nil {
				t.Fatalf("decision = %v, want the application visible", err)
			}
		})
	}
	// Every other class is visible to every signed-in role.
	if _, err := policy.Decide(context.Background(), access.Session{Username: "guest", Role: write.RoleGuest},
		controlplane.Request{Verb: controlplane.VerbRead, Ref: objectRef("Volume", "apps", "data"),
			Object: specObject(map[string]any{"owner": "alice"})}); err != nil {
		t.Fatalf("a guest read of a volume = %v, want visible", err)
	}
}

// TestGuestWrites__AreRefusedOnEverySurface pins C-59's guest rule: a guest
// writes no kernel object and no extension object, whatever its declaration.
// KOSD-TC-31 / KOSD-TC-34.
func TestGuestWrites__AreRefusedOnEverySurface(t *testing.T) {
	policy := &access.Policy{Extensions: declaredClasses{
		group: "records.example.test", kind: "Record", writers: []write.Role{write.RoleMember}, declared: true,
	}}
	guest := access.Session{Username: "guest", Role: write.RoleGuest}
	for _, verb := range []controlplane.Verb{controlplane.VerbCreate, controlplane.VerbDelete} {
		if _, err := policy.Decide(context.Background(), guest, controlplane.Request{
			Verb: verb, Ref: objectRef("Volume", "apps", "data"), Object: specObject(nil),
		}); err == nil {
			t.Fatalf("a guest's %s of a volume was admitted", verb)
		}
		// An extension class follows its declaration: the guest is not a
		// declared writer, so the same refusal applies.
		if _, err := policy.Decide(context.Background(), guest, controlplane.Request{
			Verb: verb, Ref: controlplane.ObjectRef{Group: "records.example.test", Kind: "Record", Namespace: "apps", Name: "one"},
			Object: specObject(nil),
		}); err == nil {
			t.Fatalf("a guest's %s of an extension class was admitted", verb)
		}
	}
}

// TestMemberWrites__StayInsideMemberKindsAndOwnedObjects pins C-59 and C-60 for
// a member: only the member kinds are writable, an object must already belong to
// the member, an unowned object belongs to the global Owner, and a new object is
// stamped with the session.
// KOSD-TC-31.
func TestMemberWrites__StayInsideMemberKindsAndOwnedObjects(t *testing.T) {
	member := access.Session{Username: "alice", Role: write.RoleMember}
	policy := &access.Policy{}
	writeRequest := func(kind string, current, object map[string]any) controlplane.Request {
		return controlplane.Request{Verb: controlplane.VerbUpdate, Ref: objectRef(kind, "apps", "one"),
			Current: current, Object: object}
	}

	grant, err := policy.Decide(context.Background(), member, writeRequest("Volume", nil, specObject(nil)))
	if err != nil || grant.Owner != "alice" {
		t.Fatalf("a member's new volume = %+v, %v, want alice as owner", grant, err)
	}
	if _, err := policy.Decide(context.Background(), member,
		writeRequest("Provider", nil, specObject(nil))); err == nil {
		t.Fatal("a member wrote an owner-only kind")
	}
	grant, err = policy.Decide(context.Background(), member,
		writeRequest("Volume", specObject(map[string]any{"owner": "alice"}), specObject(map[string]any{"owner": "alice"})))
	if err != nil || grant.Owner != "alice" {
		t.Fatalf("a member's own volume = %+v, %v", grant, err)
	}
	if _, err := policy.Decide(context.Background(), member,
		writeRequest("Volume", specObject(map[string]any{"owner": "bob"}), specObject(map[string]any{"owner": "bob"}))); err == nil {
		t.Fatal("a member wrote another account's volume")
	}
	if _, err := policy.Decide(context.Background(), member,
		writeRequest("Volume", specObject(nil), specObject(nil))); err == nil {
		t.Fatal("a member wrote an object without an owner")
	}
	if _, err := policy.Decide(context.Background(), member,
		writeRequest("Volume", specObject(map[string]any{"owner": "alice"}), specObject(map[string]any{"owner": "bob"}))); err == nil {
		t.Fatal("a member transferred an owner field")
	}
	// A delete of an object that is already gone is still judged by role.
	if _, err := policy.Decide(context.Background(), member, controlplane.Request{
		Verb: controlplane.VerbDelete, Ref: objectRef("Volume", "apps", "gone"),
	}); err != nil {
		t.Fatalf("a repeat delete = %v, want it idempotent", err)
	}
	// A non-member kind cannot be deleted even when the member owns it.
	if _, err := policy.Decide(context.Background(), member, controlplane.Request{
		Verb: controlplane.VerbDelete, Ref: objectRef("Provider", "apps", "one"),
		Current: specObject(map[string]any{"owner": "alice"}),
	}); err == nil {
		t.Fatal("a member deleted an owner-only kind")
	}
}

// TestOwnerTransfer__OnlyTheGlobalOwnerMovesOwnerField pins C-60: the global
// Owner writes every kind and is the only role that may move spec.owner, while
// a member moving it is refused.
// KOSD-TC-33.
func TestOwnerTransfer__OnlyTheGlobalOwnerMovesOwnerField(t *testing.T) {
	owner := access.Session{Username: "root", Role: write.RoleOwner}
	policy := &access.Policy{}
	grant, err := policy.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbUpdate, Ref: objectRef("Application", "apps", "shop"),
		Current: specObject(map[string]any{"owner": "alice"}),
		Object:  specObject(map[string]any{"owner": "bob"}),
	})
	if err != nil || grant.Owner != "bob" {
		t.Fatalf("transfer = %+v, %v, want bob as owner", grant, err)
	}
	grant, err = policy.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbUpdate, Ref: objectRef("Application", "apps", "shop"),
		Current: specObject(map[string]any{"owner": "alice"}),
		Object:  specObject(map[string]any{}),
	})
	if err != nil || grant.Owner != "alice" {
		t.Fatalf("a write that omits owner = %+v, %v, want the stored owner kept", grant, err)
	}
	if _, err := policy.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbDelete, Ref: objectRef("Provider", "apps", "one"),
	}); err != nil {
		t.Fatalf("the global Owner's delete = %v", err)
	}
}

// TestEndpointWrites__ResolveTheTargetApplicationsOwner pins C-60's endpoint
// rule: an endpoint has no owner field; its write is judged by the owner of the
// application it exposes, and an unresolved target is refused.
// KOSD-TC-31.
func TestEndpointWrites__ResolveTheTargetApplicationsOwner(t *testing.T) {
	source := fixedSource{objects: map[string]map[string]any{
		"Application/apps/shop": {"spec": map[string]any{"owner": "alice"}},
	}}
	policy := &access.Policy{Objects: source}
	member := access.Session{Username: "alice", Role: write.RoleMember}
	endpoint := func(target string) controlplane.Request {
		return controlplane.Request{Verb: controlplane.VerbCreate,
			Ref:    objectRef("Endpoint", "apps", "entry"),
			Object: specObject(map[string]any{"targetApp": target}),
		}
	}
	if _, err := policy.Decide(context.Background(), member, endpoint("shop")); err != nil {
		t.Fatalf("the target application's owner was refused: %v", err)
	}
	bob := access.Session{Username: "bob", Role: write.RoleMember}
	if _, err := policy.Decide(context.Background(), bob, endpoint("shop")); err == nil {
		t.Fatal("a member wrote an endpoint of another account's application")
	}
	if _, err := policy.Decide(context.Background(), member, endpoint("")); err == nil {
		t.Fatal("an endpoint without a target application was admitted")
	}
	if _, err := policy.Decide(context.Background(), member, endpoint("missing")); err == nil {
		t.Fatal("an endpoint of a missing application was admitted")
	}
	if _, err := policy.Decide(context.Background(), member, controlplane.Request{
		Verb: controlplane.VerbDelete, Ref: objectRef("Endpoint", "apps", "entry"),
		Current: specObject(map[string]any{"targetApp": "shop"}),
	}); err != nil {
		t.Fatalf("the owner's endpoint delete = %v", err)
	}
}

// TestReferenceGuards__RefuseAnotherOwnersObjects pins C-60's cross-owner
// reference rules: an application may not reference another account's volume, a
// restore needs an existing policy of its own, and a backup selector may not
// reach another account's applications or volumes.
// KOSD-TC-31.
func TestReferenceGuards__RefuseAnotherOwnersObjects(t *testing.T) {
	source := listingSource{
		objects: map[string]map[string]any{
			"Volume/apps/mine":         {"spec": map[string]any{"owner": "alice"}},
			"Volume/apps/theirs":       {"spec": map[string]any{"owner": "bob"}},
			"BackupPolicy/apps/policy": {"spec": map[string]any{"owner": "alice"}},
		},
		list: []map[string]any{
			{"metadata": map[string]any{"name": "shop", "namespace": "apps", "labels": map[string]any{"team": "blue"}},
				"spec": map[string]any{"owner": "bob"}},
		},
	}
	policy := &access.Policy{Objects: source}
	member := access.Session{Username: "alice", Role: write.RoleMember}
	create := func(kind string, spec map[string]any) controlplane.Request {
		return controlplane.Request{Verb: controlplane.VerbCreate, Ref: objectRef(kind, "apps", "one"),
			Object: specObject(spec)}
	}
	if _, err := policy.Decide(context.Background(), member, create("Application",
		map[string]any{"volumes": []any{"mine"}})); err != nil {
		t.Fatalf("a reference to the member's own volume was refused: %v", err)
	}
	if _, err := policy.Decide(context.Background(), member, create("Application",
		map[string]any{"volumes": []any{"theirs"}})); err == nil {
		t.Fatal("an application referenced another account's volume")
	}
	if _, err := policy.Decide(context.Background(), member, create("RestoreJob",
		map[string]any{"policy": ""})); err == nil {
		t.Fatal("a restore without a policy was admitted")
	}
	if _, err := policy.Decide(context.Background(), member, create("RestoreJob",
		map[string]any{"policy": "missing"})); err == nil {
		t.Fatal("a restore of a missing policy was admitted")
	}
	if _, err := policy.Decide(context.Background(), member, create("BackupPolicy",
		map[string]any{"selector": "team=blue"})); err == nil {
		t.Fatal("a backup selector reached another account's application")
	}
	if _, err := policy.Decide(context.Background(), member, create("BackupPolicy",
		map[string]any{"selector": "team in ("})); err == nil {
		t.Fatal("an unparsable selector was admitted")
	}
	// Without a reader the selector cannot be judged, so the write is refused.
	if _, err := (&access.Policy{}).Decide(context.Background(), member,
		create("BackupPolicy", map[string]any{"selector": "team=blue"})); err == nil {
		t.Fatal("a selector was judged without an object reader")
	}
}

// TestExtensionWrites__FollowTheDeclaredWriterSet pins C-18's three declaration
// forms on both write and delete: a declared member role writes, an empty set
// denies every session role, and an absent set leaves the class to the global
// Owner.
// KOSD-TC-34.
func TestExtensionWrites__FollowTheDeclaredWriterSet(t *testing.T) {
	const group = "records.example.test"
	member := access.Session{Username: "alice", Role: write.RoleMember}
	owner := access.Session{Username: "root", Role: write.RoleOwner}
	ref := controlplane.ObjectRef{Group: group, Kind: "Record", Namespace: "apps", Name: "one"}

	declared := &access.Policy{Extensions: declaredClasses{group: group, kind: "Record",
		writers: []write.Role{write.RoleMember}, declared: true}}
	grant, err := declared.Decide(context.Background(), member, controlplane.Request{
		Verb: controlplane.VerbCreate, Ref: ref, Object: specObject(nil)})
	if err != nil || grant.Extension != "demo.records" {
		t.Fatalf("a member's declared write = %+v, %v", grant, err)
	}
	if _, err := declared.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbCreate, Ref: ref, Object: specObject(nil)}); err == nil {
		t.Fatal("a role outside the declared writer set wrote the class")
	}

	empty := &access.Policy{Extensions: declaredClasses{group: group, kind: "Record",
		writers: nil, declared: true}}
	if _, err := empty.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbCreate, Ref: ref, Object: specObject(nil)}); err == nil {
		t.Fatal("an explicitly empty writer set admitted the global Owner")
	}

	absent := &access.Policy{}
	if _, err := absent.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbCreate, Ref: ref, Object: specObject(nil)}); err != nil {
		t.Fatalf("an absent declaration refused the global Owner: %v", err)
	}
	if _, err := absent.Decide(context.Background(), member, controlplane.Request{
		Verb: controlplane.VerbDelete, Ref: ref,
	}); err == nil {
		t.Fatal("a member wrote an undeclared extension class")
	}
}

// TestApplicationReadScope__RefusesAnUndeterminableRange pins KOSD-C-86: a
// token is never minted with a range the policy cannot determine, a declaration
// the role does not satisfy carries nothing, and an object without a name
// contributes no readable range.
// KOSD-TC-30.
func TestApplicationReadScope__RefusesAnUndeterminableRange(t *testing.T) {
	install := access.AppInstall{
		Reads: []access.DeclaredRead{
			{Grants: []apptoken.Grant{{Group: api.Group, Kind: "Application"}}, RequiredRole: write.RoleMember},
			{Grants: []apptoken.Grant{{Group: api.Group, Kind: "Volume"}}, RequiredRole: write.RoleOwner},
		},
	}
	member := access.Session{Username: "alice", Role: write.RoleMember}
	policy := &access.Policy{Objects: listingSource{list: []map[string]any{
		{"metadata": map[string]any{"name": "shop", "namespace": "apps"}, "spec": map[string]any{"owner": "alice"}},
		{"metadata": map[string]any{"namespace": "apps"}, "spec": map[string]any{"owner": "alice"}},
		{"metadata": map[string]any{"name": "hidden", "namespace": "apps"}, "spec": map[string]any{"owner": "bob"}},
	}}}
	grants, objects, err := policy.AppReadScope(context.Background(), member, install)
	if err != nil {
		t.Fatalf("read the scope: %v", err)
	}
	if len(grants) != 1 || grants[0].Kind != "Application" {
		t.Fatalf("grants = %+v, want only the role's class", grants)
	}
	if len(objects) != 1 || objects[0].Name != "shop" {
		t.Fatalf("objects = %+v, want the visible named application", objects)
	}

	// A list failure is answered as unavailable, never as an empty range.
	failing := &access.Policy{Objects: listingSource{listErr: context.Canceled}}
	if _, _, err := failing.AppReadScope(context.Background(), member, install); err == nil ||
		!strings.Contains(err.Error(), controlplane.ErrUnavailable.Error()) {
		t.Fatalf("an unreadable application list = %v, want unavailable", err)
	}

	// A role the declaration does not satisfy contributes no grant.
	guest := access.Session{Username: "guest", Role: write.RoleGuest}
	grants, objects, err = policy.AppReadScope(context.Background(), guest, install)
	if err != nil || len(grants) != 0 || len(objects) != 0 {
		t.Fatalf("guest scope = %+v %+v %v, want an empty range", grants, objects, err)
	}
}
