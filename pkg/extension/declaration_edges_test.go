package extension

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/write"
)

// KOSD-TC-181 / KOSD-C-59: a page admits every signed-in role unless it names
// one, and an action admits every role unless it names one.
func TestAllows__ranks_the_session_roles(t *testing.T) {
	roles := []write.Role{write.RoleGuest, write.RoleMember, write.RoleOwner}
	for _, required := range []string{"", string(write.RoleGuest), string(write.RoleMember), string(write.RoleOwner)} {
		for _, role := range roles {
			want := required == "" || required == string(role)
			if got := (Action{RequiredRole: required}).Allows(role); got != want {
				t.Fatalf("action required %q allows %s = %v, want %v", required, role, got, want)
			}
		}
	}
	if (Action{RequiredRole: "member"}).Allows(write.Role("")) {
		t.Fatal("an unsigned session submitted a role-restricted action")
	}

	cases := []struct {
		required string
		role     write.Role
		want     bool
	}{
		{"", write.RoleGuest, true},
		{"", write.RoleMember, true},
		{"", write.RoleOwner, true},
		{"Guest", write.RoleGuest, true},
		{"Member", write.RoleGuest, false},
		{"Member", write.RoleMember, true},
		{"Member", write.RoleOwner, true},
		{"Owner", write.RoleMember, false},
		{"Owner", write.RoleOwner, true},
		{"admin", write.RoleOwner, false},
		{"", write.Role(""), false},
	}
	for _, condition := range cases {
		if got := (Page{RequiredRole: condition.required}).Allows(condition.role); got != condition.want {
			t.Fatalf("page required %q allows %s = %v, want %v", condition.required, condition.role, got, condition.want)
		}
	}
}

// KOSD-TC-113 / KOSD-C-18: the artifact encoder and parser carry the same declaration in
// both directions.
func TestMarshal__round_trips_every_declared_item(t *testing.T) {
	declaration := Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", FrameworkVersion: ">=1.0 <2.0",
		APIGroup: "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: "widgets.example.test", Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{Name: "demo.widgets/api", Version: "v1"}}},
			Pages:        []Page{{ID: "widgets", Title: "Widgets", Location: "panel"}},
			Settings:     []Setting{{ID: "widget-endpoint", Scope: SettingScopeCluster, Writer: SettingWriterUser}},
		},
		Dependencies: Dependencies{
			Components:   []ComponentRequirement{{Identifier: "demo.base", Versions: ">=1.0"}},
			Capabilities: []CapabilityRequirement{{Name: "demo.base/api", Versions: ">=v1"}},
		},
		Retention: []Retention{{Resource: ClassObjectClasses, Keep: true}},
	}
	encoded, err := Marshal(declaration)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !bytes.HasSuffix(encoded, []byte("\n")) {
		t.Fatal("the encoded declaration carries no trailing newline")
	}
	parsed, err := Parse(encoded)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.Identifier != declaration.Identifier || parsed.Version != declaration.Version ||
		parsed.APIGroup != declaration.APIGroup || parsed.FrameworkVersion != declaration.FrameworkVersion {
		t.Fatalf("parsed declaration = %+v", parsed)
	}
	if !reflect.DeepEqual(parsed.Contributions, declaration.Contributions) {
		t.Fatalf("contributions = %+v, want %+v", parsed.Contributions, declaration.Contributions)
	}
	if !reflect.DeepEqual(parsed.Dependencies, declaration.Dependencies) ||
		!reflect.DeepEqual(parsed.Retention, declaration.Retention) {
		t.Fatalf("dependencies/retention = %+v/%+v", parsed.Dependencies, parsed.Retention)
	}
	again, err := Marshal(parsed)
	if err != nil {
		t.Fatalf("marshal the parsed declaration: %v", err)
	}
	if !bytes.Equal(encoded, again) {
		t.Fatalf("round trip changed the artifact:\n%s\n%s", encoded, again)
	}
}

// KOSD-TC-113 / KOSD-C-18 / KOSD-C-19: a reference reads from both the path-only form earlier
// packages carry and the object form this kernel declares.
func TestReferenceUnmarshalJSON__reads_both_declared_forms(t *testing.T) {
	var legacy Reference
	if err := json.Unmarshal([]byte(`"spec.applicationRef"`), &legacy); err != nil {
		t.Fatalf("decode the legacy form: %v", err)
	}
	if legacy != (Reference{Path: "spec.applicationRef"}) {
		t.Fatalf("legacy reference = %+v", legacy)
	}
	var object Reference
	if err := json.Unmarshal([]byte(`{"path":"spec.widgetRef","group":"g.example.test","kind":"Widget"}`), &object); err != nil {
		t.Fatalf("decode the object form: %v", err)
	}
	want := Reference{Path: "spec.widgetRef", Group: "g.example.test", Kind: "Widget"}
	if object != want {
		t.Fatalf("object reference = %+v, want %+v", object, want)
	}
	var invalid Reference
	if err := json.Unmarshal([]byte(`{"path":1}`), &invalid); err == nil {
		t.Fatal("a reference with a numeric path was accepted")
	}
}

// KOSD-TC-111 / KOSD-C-19: a reference declaration the reader cannot follow is refused with
// the exact reason.
func TestCheckReference__refuses_each_unfollowable_declaration(t *testing.T) {
	cases := map[string]struct {
		entry Reference
		want  string
	}{
		"path only":        {entry: Reference{Path: "spec.applicationRef"}},
		"object form":      {entry: Reference{Path: "spec.widgetRef", Group: "g.example.test", Kind: "Widget"}},
		"half named":       {entry: Reference{Path: "spec.widgetRef", Group: "g.example.test"}, want: "must name both"},
		"invalid group":    {entry: Reference{Path: "spec.widgetRef", Group: "Not A Group", Kind: "Widget"}, want: "invalid group"},
		"invalid kind":     {entry: Reference{Path: "spec.widgetRef", Group: "g.example.test", Kind: "wrong kind"}, want: "invalid kind"},
		"outside spec":     {entry: Reference{Path: "metadata.name"}, want: "must start with spec."},
		"empty segment":    {entry: Reference{Path: "spec..name"}, want: "empty segment"},
		"indexed segment":  {entry: Reference{Path: "spec.items.0.widgetRef"}, want: "cannot be read"},
		"bracketed":        {entry: Reference{Path: "spec.items[0].widgetRef"}, want: "cannot be read"},
		"empty path":       {entry: Reference{}, want: "non-empty"},
		"surrounding tabs": {entry: Reference{Path: " spec.widgetRef"}, want: "surrounding whitespace"},
	}
	for name, condition := range cases {
		t.Run(name, func(t *testing.T) {
			problem := checkReference(condition.entry)
			if condition.want == "" {
				if problem != "" {
					t.Fatalf("reference %+v reported %q, want it accepted", condition.entry, problem)
				}
				return
			}
			if !strings.Contains(problem, condition.want) {
				t.Fatalf("reference %+v reported %q, want %q", condition.entry, problem, condition.want)
			}
		})
	}
}

// KOSD-TC-110 / KOSD-C-59: the class is found by its exact group and kind, and a declared
// writer set decides who may write while an absent set leaves the global Owner.
func TestInstalledComponent__resolves_classes_and_writers(t *testing.T) {
	component := InstalledComponent{Loaded: Loaded{
		Contributions: Contributions{ObjectClasses: []ObjectClass{
			{Group: "g.example.test", Kind: "Widget", Resource: "widgets"},
			{Group: "g.example.test", Kind: "Gadget", Resource: "gadgets"},
		}},
	}}
	class, found := component.Class("g.example.test", "Gadget")
	if !found || class.Resource != "gadgets" {
		t.Fatalf("class = %+v (found %v)", class, found)
	}
	if _, found := component.Class("g.example.test", "Thing"); found {
		t.Fatal("a class the component does not declare was found")
	}

	if !component.AllowsWrite("g.example.test", "Widget", write.RoleOwner) {
		t.Fatal("an undeclared writer set refused the global Owner")
	}
	if component.AllowsWrite("g.example.test", "Widget", write.RoleMember) {
		t.Fatal("an undeclared writer set admitted a Member")
	}
	if !component.Writable("g.example.test", "Widget") {
		t.Fatal("an undeclared writer set left the class unwritable")
	}

	declared := InstalledComponent{Loaded: Loaded{Permissions: []Permission{{
		Contribution: "Widget", ObjectWriters: RoleSet{write.RoleMember},
	}}}}
	if writers, ok := declared.ObjectWriters("g.example.test", "Widget"); !ok ||
		!reflect.DeepEqual(writers, []write.Role{write.RoleMember}) {
		t.Fatalf("writers = %v (ok %v)", writers, ok)
	}
	if !declared.AllowsWrite("g.example.test", "Widget", write.RoleMember) {
		t.Fatal("a declared writer role was refused")
	}
	if declared.AllowsWrite("g.example.test", "Widget", write.RoleOwner) {
		t.Fatal("a role outside the declared set was admitted")
	}

	closed := InstalledComponent{Loaded: Loaded{Permissions: []Permission{{
		Contribution: "g.example.test/Widget", ObjectWriters: RoleSet{},
	}}}}
	if closed.Writable("g.example.test", "Widget") {
		t.Fatal("a declared empty writer set left the class writable")
	}
	if closed.AllowsWrite("g.example.test", "Widget", write.RoleOwner) {
		t.Fatal("a declared empty writer set admitted the global Owner")
	}
	// Another contribution's writer set does not apply to this class.
	if _, ok := closed.ObjectWriters("g.example.test", "Gadget"); ok {
		t.Fatal("another contribution's writer set applied")
	}
}

// KOSD-TC-112 / KOSD-AC-55 / KOSD-C-16: a framework target is one version, never a range.
func TestIsFrameworkVersion__accepts_one_spelling_only(t *testing.T) {
	cases := map[string]bool{
		"1.1":        true,
		"v1.1":       true,
		"1.1.0":      true,
		" 1.1 ":      true,
		">=1.0 <2.0": false,
		"1.x":        false,
		"":           false,
		"one":        false,
	}
	for text, want := range cases {
		if got := IsFrameworkVersion(text); got != want {
			t.Fatalf("IsFrameworkVersion(%q) = %v, want %v", text, got, want)
		}
	}
}

// KOSD-TC-113 / KOSD-AC-55: the preflight blocks only an extension whose range
// admits a removed version and no target version, and names it.
func TestPreflightUpgrade__blocks_only_the_extension_that_cannot_survive(t *testing.T) {
	installed := []FrameworkDeclaration{
		{Component: "old", Identifier: "demo.old", FrameworkVersion: ">=1.0 <2.0"},
		{Component: "both", Identifier: "demo.both", FrameworkVersion: ">=1.0"},
		{Component: "unreadable", Identifier: "demo.bad", FrameworkVersion: "not a version"},
		{Component: "any", Identifier: "demo.any"},
	}
	preflight, err := PreflightUpgrade([]string{"2.0"}, installed)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	if !reflect.DeepEqual(preflight.Target, []string{"2.0"}) ||
		!reflect.DeepEqual(preflight.Removed, []string{FrameworkVersion}) {
		t.Fatalf("preflight = %+v, want the served version removed", preflight)
	}
	want := []FrameworkDependent{
		{Component: "old", Identifier: "demo.old", FrameworkVersion: ">=1.0 <2.0"},
		{Component: "unreadable", Identifier: "demo.bad", FrameworkVersion: "not a version"},
	}
	if !reflect.DeepEqual(preflight.Dependents, want) {
		t.Fatalf("dependents = %+v, want %+v", preflight.Dependents, want)
	}
	if !preflight.IsBlocked {
		t.Fatal("the preflight is not blocked while an extension cannot survive")
	}

	cleared, err := PreflightUpgrade([]string{FrameworkVersion}, installed)
	if err != nil {
		t.Fatalf("preflight against the served version: %v", err)
	}
	if len(cleared.Removed) != 0 || cleared.IsBlocked || len(cleared.Dependents) != 0 {
		t.Fatalf("preflight = %+v, want nothing removed and nothing blocked", cleared)
	}
	if _, err := PreflightUpgrade(nil, installed); err == nil {
		t.Fatal("a preflight without a target version reported success")
	}
}
