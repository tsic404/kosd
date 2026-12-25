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

// TestSessionExtensionRead__collectionReadUsesTheClassGrantBeforeTheDesktopEntryRule
// pins KOSD-C-18 with DASH-C-84: a collection read names the class and no
// object, so the declared class read scope admits it and DASH-C-84 filters the
// returned items; the per-object desktop rule cannot reject the class itself.
func TestSessionExtensionRead__collectionReadUsesTheClassGrantBeforeTheDesktopEntryRule(t *testing.T) {
	const extension = "demo.desktop"
	declarations := sessionClasses{
		declares: map[string]string{
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: extension,
		},
		reads: map[string][]access.DeclaredRead{extension: {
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
	owner := access.Session{Username: "alice", Role: write.RoleOwner}

	collection := func(session access.Session, namespace string) error {
		_, err := policy.Decide(context.Background(), session, controlplane.Request{
			Verb: controlplane.VerbRead,
			Ref:  controlplane.ObjectRef{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind, Namespace: namespace},
		})
		return err
	}
	if err := collection(owner, "apps"); err != nil {
		t.Fatalf("an in-scope desktop entry collection read = %v", err)
	}
	if err := collection(owner, "elsewhere"); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("an out-of-scope desktop entry collection read = %v, want hidden", err)
	}

	// A named reference still asks DASH-C-84's per-object rule: an object the
	// projection cannot read (object nil) stays hidden even for its Owner.
	if _, err := policy.Decide(context.Background(), owner, controlplane.Request{
		Verb: controlplane.VerbRead,
		Ref:  controlplane.ObjectRef{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind, Namespace: "apps", Name: "one"},
	}); !errors.Is(err, controlplane.ErrHidden) {
		t.Fatalf("an unverifiable named desktop entry = %v, want hidden", err)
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

// sessionOwnership serves the confirmed DesktopEntry ownership evidence one
// policy case reads (KOSD-C-139).
type sessionOwnership struct {
	records map[string][]controlplane.AuditRecord
	err     error
}

func (s sessionOwnership) OwnershipEvidence(_ context.Context, uid string) ([]controlplane.AuditRecord, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.records[uid], nil
}

// desktopOwnershipRecord builds one confirmed DesktopEntry ownership record.
func desktopOwnershipRecord(name, owner, accountID, uid string) controlplane.AuditRecord {
	return controlplane.AuditRecord{
		Actor:           owner,
		ActorAccountID:  accountID,
		Object:          controlplane.ObjectRef{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind, Namespace: "apps", Name: name},
		ObjectUID:       uid,
		ObjectGroup:     access.DesktopEntryGroup,
		ObjectResource:  controlplane.DesktopEntryEvidenceResource,
		ObjectNamespace: "apps",
		ObjectName:      name,
		Verb:            controlplane.DesktopEntryOwnerRecorded,
		Result:          controlplane.ResultAccepted,
	}
}

// TestSessionExtensionRead__desktopEntryListItemsRequireOwnershipEvidence pins
// DASH-C-84 with KOSD-C-139: the collection filter discloses a desktop entry
// only when authoritative ownership evidence proves it belongs to this session's
// immutable account; missing, conflicting or unreadable evidence stays hidden.
// Named reads keep their existing per-object rule.
func TestSessionExtensionRead__desktopEntryListItemsRequireOwnershipEvidence(t *testing.T) {
	const extension = "demo.desktop"
	const accountID = "11111111-1111-4111-8111-111111111111"
	declarations := sessionClasses{
		declares: map[string]string{
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: extension,
		},
		reads: map[string][]access.DeclaredRead{extension: {{
			Grants:     []apptoken.Grant{{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind}},
			Namespaces: []string{"apps"},
		}}},
		writers: map[string][]write.Role{
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: {write.RoleOwner},
		},
		declared: map[string]bool{
			access.DesktopEntryGroup + "/" + access.DesktopEntryKind: true,
		},
	}
	owner := access.Session{Username: "alice", AccountID: accountID, Role: write.RoleOwner}
	entry := func(name, uid string) map[string]any {
		return map[string]any{
			"metadata": map[string]any{"name": name, "namespace": "apps", "uid": uid},
			"spec":     map[string]any{"owner": "alice"},
		}
	}
	decide := func(policy *access.Policy, name, uid string, filter bool) error {
		_, err := policy.Decide(context.Background(), owner, controlplane.Request{
			Verb:   controlplane.VerbRead,
			Ref:    controlplane.ObjectRef{Group: access.DesktopEntryGroup, Kind: access.DesktopEntryKind, Namespace: "apps", Name: name},
			Object: entry(name, uid),
			Filter: filter,
		})
		return err
	}

	verified := desktopOwnershipRecord("entry", "alice", accountID, "uid-entry")
	policy := &access.Policy{
		Extensions: declarations,
		Ownership:  sessionOwnership{records: map[string][]controlplane.AuditRecord{"uid-entry": {verified}}},
	}
	if err := decide(policy, "entry", "uid-entry", true); err != nil {
		t.Fatalf("verified own desktop entry item = %v", err)
	}

	otherAccount := desktopOwnershipRecord("entry", "alice", "22222222-2222-4222-8222-222222222222", "uid-entry")
	mismatched := desktopOwnershipRecord("other-entry", "alice", accountID, "uid-entry")
	for _, testCase := range []struct {
		name    string
		records map[string][]controlplane.AuditRecord
		err     error
	}{
		{"missing evidence", nil, nil},
		{"evidence of another account", map[string][]controlplane.AuditRecord{"uid-entry": {otherAccount}}, nil},
		{"evidence of another object", map[string][]controlplane.AuditRecord{"uid-entry": {mismatched}}, nil},
		{"conflicting evidence", map[string][]controlplane.AuditRecord{"uid-entry": {verified, verified}}, nil},
		{"unreadable evidence", nil, errors.New("audit store unavailable")},
	} {
		hidden := &access.Policy{Extensions: declarations, Ownership: sessionOwnership{records: testCase.records, err: testCase.err}}
		if err := decide(hidden, "entry", "uid-entry", true); !errors.Is(err, controlplane.ErrHidden) {
			t.Fatalf("%s = %v, want hidden", testCase.name, err)
		}
	}

	// A named read keeps the pre-existing per-object rule; the list-only
	// evidence check does not change it.
	if err := decide(&access.Policy{Extensions: declarations}, "entry", "uid-entry", false); err != nil {
		t.Fatalf("named desktop entry read = %v, want unchanged", err)
	}
}
