package access_test

import (
	"context"
	"errors"
	"testing"

	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// sessionClasses is one active extension declaration as the console read rule
// sees it: which extension declares a class, the class read scopes and the
// declared user writer sets.
type sessionClasses struct {
	declares map[string]string
	reads    map[string][]access.DeclaredRead
	writers  map[string][]write.Role
	declared map[string]bool
}

func (s sessionClasses) DeclaredBy(group, kind string) (string, bool) {
	identifier, ok := s.declares[group+"/"+kind]
	return identifier, ok
}

func (s sessionClasses) ReadScopes(identifier string) []access.DeclaredRead {
	return s.reads[identifier]
}

func (s sessionClasses) ObjectWriters(group, kind string) ([]write.Role, bool) {
	key := group + "/" + kind
	writers, ok := s.writers[key]
	if !ok || !s.declared[key] {
		return nil, false
	}
	return writers, true
}

func (s sessionClasses) AppInstall(string, string) (access.AppInstall, bool) {
	return access.AppInstall{}, false
}

func (s sessionClasses) AppOrigin(string, string) (string, bool) { return "", false }

// TestSessionExtensionRead__follows_the_current_class_scope_and_role pins
// KOSD-C-18: a console session reads an extension object only when the
// extension's current declaration covers the exact class, namespace and role.
// The class grant is not narrowed by spec.owner; the desktop entry's domain
// rule is the one per-object narrowing added on top.
func TestSessionExtensionRead__follows_the_current_class_scope_and_role(t *testing.T) {
	const extension = "demo.widgets"
	declarations := sessionClasses{
		declares: map[string]string{
			"widgets.example.test/Widget":                            extension,
			"widgets.example.test/Gadget":                            extension,
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: extension,
		},
		reads: map[string][]access.DeclaredRead{extension: {
			{
				Grants:       []apptoken.Grant{{Group: "widgets.example.test", Kind: "Widget"}},
				RequiredRole: write.RoleMember,
				Namespaces:   []string{"apps"},
			},
			{
				Grants:       []apptoken.Grant{{Group: "widgets.example.test", Kind: "Gadget"}},
				RequiredRole: write.RoleOwner,
			},
			{
				Grants:     []apptoken.Grant{{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind}},
				Namespaces: []string{"apps"},
			},
		}},
		writers: map[string][]write.Role{
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: {write.RoleOwner},
		},
		declared: map[string]bool{
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: true,
		},
	}
	policy := &access.Policy{Extensions: declarations}
	member := access.Session{Username: "alice", Role: write.RoleMember}
	owner := access.Session{Username: "alice", Role: write.RoleOwner}
	decide := func(session access.Session, group, kind, namespace string, object map[string]any) error {
		_, err := policy.Decide(context.Background(), session, controlplane.Request{
			Verb:   controlplane.VerbRead,
			Ref:    controlplane.ObjectRef{Group: group, Kind: kind, Namespace: namespace, Name: "one"},
			Object: object,
		})
		return err
	}
	widget := map[string]any{"metadata": map[string]any{"name": "one", "namespace": "apps"},
		"spec": map[string]any{"owner": "someone-else"}}

	if err := decide(member, "widgets.example.test", "Widget", "apps", widget); err != nil {
		t.Fatalf("an in-scope class read = %v", err)
	}
	// The class-level grant is not filtered by spec.owner.
	if err := decide(member, "widgets.example.test", "Widget", "apps", map[string]any{
		"metadata": map[string]any{"name": "one", "namespace": "apps"},
		"spec":     map[string]any{"owner": "bob"},
	}); err != nil {
		t.Fatalf("the class grant was filtered by spec.owner: %v", err)
	}
	for _, testCase := range []struct {
		name      string
		session   access.Session
		group     string
		kind      string
		namespace string
		object    map[string]any
	}{
		{"a namespace outside the read scope", member, "widgets.example.test", "Widget", "other", widget},
		{"a role the class requires none of", member, "widgets.example.test", "Gadget", "apps", widget},
		{"an undeclared class", member, "widgets.example.test", "Unknown", "apps", widget},
		{"a declaration read through no class grant", member, "other.example.test", "Widget", "apps", widget},
	} {
		if err := decide(testCase.session, testCase.group, testCase.kind, testCase.namespace, testCase.object); !errors.Is(err, controlplane.ErrHidden) {
			t.Fatalf("%s = %v, want hidden", testCase.name, err)
		}
	}
	if err := decide(owner, "widgets.example.test", "Gadget", "apps", widget); err != nil {
		t.Fatalf("the Owner read of the Owner-only class = %v", err)
	}

	// A blocker check carries only the reference: the class rule still answers,
	// and an out-of-scope blocker is hidden rather than leaked (KOSD-C-33).
	if err := decide(member, "widgets.example.test", "Widget", "apps", nil); err != nil {
		t.Fatalf("an in-scope reference read = %v", err)
	}
	if err := decide(member, "widgets.example.test", "Widget", "other", nil); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("an out-of-scope reference read = %v, want hidden", err)
	}

	// Desktop entries add DASH-C-84's per-object owner rule on top of the class
	// grant; an object the projection cannot read fails closed.
	ownEntry := map[string]any{"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec": map[string]any{"owner": "alice"}}
	otherEntry := map[string]any{"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec": map[string]any{"owner": "bob"}}
	if err := decide(owner, access.DesktopEntryGroup, access.DesktopEntryKind, "apps", ownEntry); err != nil {
		t.Fatalf("the owner's own desktop entry = %v", err)
	}
	if err := decide(owner, access.DesktopEntryGroup, access.DesktopEntryKind, "apps", otherEntry); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("another account's desktop entry = %v, want hidden", err)
	}
	if err := decide(member, access.DesktopEntryGroup, access.DesktopEntryKind, "apps", ownEntry); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("a Member's desktop entry = %v, want hidden", err)
	}
	if err := decide(owner, access.DesktopEntryGroup, access.DesktopEntryKind, "apps", nil); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("an unverifiable desktop entry = %v, want hidden", err)
	}
}

// TestSessionExtensionRead__hidesReferencesWithoutACurrentDeclaration pins
// KOSD-C-18/33's fail-closed rule for a blocker check that carries only the
// reference: when the class declaration is missing or the registry cannot be
// read, Member and Owner both see hidden rather than the object identity.
func TestSessionExtensionRead__hidesReferencesWithoutACurrentDeclaration(t *testing.T) {
	const extension = "demo.widgets"
	declarations := sessionClasses{
		declares: map[string]string{
			"widgets.example.test/Widget": extension,
		},
		reads: map[string][]access.DeclaredRead{extension: {
			{
				Grants:       []apptoken.Grant{{Group: "widgets.example.test", Kind: "Widget"}},
				RequiredRole: write.RoleMember,
				Namespaces:   []string{"apps"},
			},
		}},
	}
	sessions := map[string]access.Session{
		"Member": {Username: "alice", Role: write.RoleMember},
		"Owner":  {Username: "root", Role: write.RoleOwner},
	}
	for name, session := range sessions {
		policy := &access.Policy{Extensions: declarations}
		_, err := policy.Decide(context.Background(), session, controlplane.Request{
			Verb: controlplane.VerbRead,
			Ref:  controlplane.ObjectRef{Group: "widgets.example.test", Kind: "Widget", Namespace: "apps", Name: "one"},
		})
		if err != nil {
			t.Fatalf("%s declared reference = %v, want readable", name, err)
		}
		_, err = policy.Decide(context.Background(), session, controlplane.Request{
			Verb: controlplane.VerbRead,
			Ref:  controlplane.ObjectRef{Group: "widgets.example.test", Kind: "Gadget", Namespace: "apps", Name: "removed"},
		})
		if !errors.Is(err, controlplane.ErrHidden) {
			t.Fatalf("%s reference of a missing class declaration = %v, want hidden", name, err)
		}
		_, err = policy.Decide(context.Background(), session, controlplane.Request{
			Verb: controlplane.VerbRead,
			Ref:  controlplane.ObjectRef{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind, Namespace: "apps", Name: "removed"},
		})
		if !errors.Is(err, controlplane.ErrHidden) {
			t.Fatalf("%s reference of a missing desktop declaration = %v, want hidden", name, err)
		}
		unreadable := &access.Policy{}
		_, err = unreadable.Decide(context.Background(), session, controlplane.Request{
			Verb: controlplane.VerbRead,
			Ref:  controlplane.ObjectRef{Group: "widgets.example.test", Kind: "Widget", Namespace: "apps", Name: "one"},
		})
		if !errors.Is(err, controlplane.ErrHidden) {
			t.Fatalf("%s reference with an unreadable registry = %v, want hidden", name, err)
		}
		_, err = policy.Decide(context.Background(), session, controlplane.Request{
			Verb: controlplane.VerbRead,
			Ref:  controlplane.ObjectRef{Kind: "Event", Namespace: "apps"},
		})
		if err != nil {
			t.Fatalf("%s core Event collection read = %v, want readable", name, err)
		}
	}
}
