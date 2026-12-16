package extension

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/write"
)

// roleSetPage builds one page whose single action carries the role declaration
// under test, so the matrix exercises the action and not the page read gate.
func roleSetPage(action Action) Page {
	return Page{
		ID: "roles", Title: "Roles", Location: "panel",
		Items:   []PageItem{{ID: "value", Label: "Value", Source: PageSourceLocal, Store: "value", Reason: "只读展示"}},
		Actions: []Action{action},
	}
}

// TestActionAllows__admits_the_declared_role_set_and_no_other covers
// KOSD-TC-229 / KOSD-C-18: every row of the role matrix admits exactly the roles
// it names, the empty set admits none, and the legacy single role keeps its
// exact match.
func TestActionAllows__admits_the_declared_role_set_and_no_other(t *testing.T) {
	everyone := []write.Role{write.RoleGuest, write.RoleMember, write.RoleOwner}
	cases := []struct {
		name   string
		action Action
		want   []write.Role
	}{
		{name: "both keys omitted", want: everyone},
		{name: "legacy empty string", action: Action{HasRequiredRole: true}, want: everyone},
		{name: "legacy guest", action: Action{RequiredRole: string(write.RoleGuest)}, want: []write.Role{write.RoleGuest}},
		{name: "legacy member", action: Action{RequiredRole: string(write.RoleMember)}, want: []write.Role{write.RoleMember}},
		{name: "legacy owner", action: Action{RequiredRole: string(write.RoleOwner)}, want: []write.Role{write.RoleOwner}},
		{name: "empty set", action: Action{RequiredRoles: ActionRoles()}},
		{name: "owner only", action: Action{RequiredRoles: ActionRoles(write.RoleOwner)}, want: []write.Role{write.RoleOwner}},
		{name: "owner and member", action: Action{RequiredRoles: ActionRoles(write.RoleOwner, write.RoleMember)},
			want: []write.Role{write.RoleOwner, write.RoleMember}},
		// The Owner does not pass a set that names only Member (KOSD-C-59).
		{name: "member only", action: Action{RequiredRoles: ActionRoles(write.RoleMember)},
			want: []write.Role{write.RoleMember}},
		{name: "guest and owner", action: Action{RequiredRoles: ActionRoles(write.RoleGuest, write.RoleOwner)},
			want: []write.Role{write.RoleGuest, write.RoleOwner}},
		// Order carries no meaning, so the reversed spelling admits the same set
		// (KOSD-C-18).
		{name: "reversed guest and owner", action: Action{RequiredRoles: ActionRoles(write.RoleOwner, write.RoleGuest)},
			want: []write.Role{write.RoleGuest, write.RoleOwner}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			for _, role := range everyone {
				want := slices.Contains(testCase.want, role)
				if got := testCase.action.Allows(role); got != want {
					t.Fatalf("allows %s = %v, want %v", role, got, want)
				}
			}
			// An action that names no role admits every role the page admits;
			// page admission is what refuses an unsigned session (C-59).
			if len(testCase.want) < len(everyone) && testCase.action.Allows(write.Role("")) {
				t.Fatal("an unsigned session was admitted to a restricted action")
			}
		})
	}
}

// manifestWithPageAction renders a one-page package whose action carries the
// role fragment under test.
func manifestWithPageAction(roleFields string) []byte {
	return []byte(fmt.Sprintf(`{
		"identifier": "demo.roles",
		"version": "1.0.0",
		"contributions": {"pages": [{
			"id": "roles", "title": "Roles", "location": "panel",
			"items": [{"id": "value", "label": "Value", "source": "local", "store": "value", "reason": "只读展示"}],
			"actions": [{"id": "apply", "method": "POST", "path": "/api/v1/action-requests"%s}]
		}]}
	}`, roleFields))
}

// parsedAction returns the one action of the declaration the artifact carries.
func parsedAction(t *testing.T, content []byte) (Declaration, Action) {
	t.Helper()
	declaration, err := Parse(content)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(declaration.Contributions.Pages) != 1 || len(declaration.Contributions.Pages[0].Actions) != 1 {
		t.Fatalf("declaration carries %+v", declaration.Contributions.Pages)
	}
	return declaration, declaration.Contributions.Pages[0].Actions[0]
}

// TestParse__keeps_an_absent_role_set_apart_from_an_empty_one covers KOSD-C-18:
// packing, loading and judging never read `[]` as a missing key, and a carried
// null stays a declaration problem instead of an absent key.
func TestParse__keeps_an_absent_role_set_apart_from_an_empty_one(t *testing.T) {
	cases := []struct {
		name         string
		roleFields   string
		wantDeclared bool
		wantRoles    []string
		wantProblem  string
		wantPacked   string
	}{
		{name: "absent", wantDeclared: false, wantPacked: ""},
		{name: "empty set", roleFields: `, "requiredRoles": []`, wantDeclared: true, wantRoles: []string{},
			wantPacked: `"requiredRoles":[]`},
		{name: "named set", roleFields: `, "requiredRoles": ["Owner", "Member"]`, wantDeclared: true,
			wantRoles: []string{"Owner", "Member"}, wantPacked: `"requiredRoles":["Owner","Member"]`},
		{name: "null", roleFields: `, "requiredRoles": null`, wantDeclared: true,
			wantProblem: "requiredRoles is null, not a role array", wantPacked: `"requiredRoles":null`},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			declaration, action := parsedAction(t, manifestWithPageAction(testCase.roleFields))
			if action.declaresRoles() != testCase.wantDeclared {
				t.Fatalf("declaresRoles = %v, want %v", action.declaresRoles(), testCase.wantDeclared)
			}
			if !slices.Equal(action.RequiredRoles, testCase.wantRoles) {
				t.Fatalf("roles = %#v, want %#v", action.RequiredRoles, testCase.wantRoles)
			}
			if action.roleSetProblem != testCase.wantProblem {
				t.Fatalf("problem = %q, want %q", action.roleSetProblem, testCase.wantProblem)
			}
			packed, err := Marshal(declaration)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if got := strings.Contains(string(packed), `"requiredRoles"`); got != (testCase.wantPacked != "") {
				t.Fatalf("packed role key present = %v, want %v in %s", got, testCase.wantPacked != "", packed)
			}
			if testCase.wantPacked != "" && !strings.Contains(string(packed), testCase.wantPacked) {
				t.Fatalf("packed declaration %s does not carry %s", packed, testCase.wantPacked)
			}
			if _, again := parsedAction(t, packed); again.declaresRoles() != testCase.wantDeclared ||
				!slices.Equal(again.RequiredRoles, testCase.wantRoles) || again.roleSetProblem != testCase.wantProblem {
				t.Fatalf("round trip changed the role declaration: %#v", again)
			}
		})
	}
}

// TestParse__recordsAWrittenLegacyRoleKey covers KOSD-C-18: an explicit null or
// an empty legacy key still counts as written, so it collides with the new key,
// while on its own it keeps every role the page admits.
func TestParse__recordsAWrittenLegacyRoleKey(t *testing.T) {
	cases := []struct {
		legacy   string
		wantsAll bool
		admits   map[string]bool
	}{
		{legacy: `null`, wantsAll: true},
		{legacy: `""`, wantsAll: true},
		{legacy: `"Member"`, admits: map[string]bool{"Member": true}},
	}
	for _, testCase := range cases {
		t.Run(testCase.legacy, func(t *testing.T) {
			_, action := parsedAction(t, manifestWithPageAction(`, "requiredRole": `+testCase.legacy))
			if !action.HasRequiredRole {
				t.Fatal("a written legacy key was read as absent")
			}
			if action.declaresRoles() {
				t.Fatal("the legacy key was read as the new role set")
			}
			for _, role := range []write.Role{write.RoleGuest, write.RoleMember, write.RoleOwner} {
				want := testCase.wantsAll || testCase.admits[string(role)]
				if got := action.Allows(role); got != want {
					t.Fatalf("allows %s = %v, want %v", role, got, want)
				}
			}
		})
	}
}

// manifestWithTwoPages puts the action fragment under test on one page beside a
// legal page and a legal setting, which is what KOSD-C-28 keeps loadable.
func manifestWithTwoPages(roleFields string) []byte {
	return []byte(fmt.Sprintf(`{
		"identifier": "demo.roles",
		"version": "1.0.0",
		"contributions": {
			"pages": [
				{"id": "broken", "title": "Broken", "location": "panel",
				 "items": [{"id": "value", "label": "Value", "source": "local", "store": "value", "reason": "只读展示"}],
				 "actions": [{"id": "apply", "method": "POST", "path": "/api/v1/action-requests"%s}]},
				{"id": "legal", "title": "Legal", "location": "panel",
				 "items": [{"id": "value", "label": "Value", "source": "local", "store": "value", "reason": "只读展示"}],
				 "actions": [{"id": "apply", "method": "POST", "path": "/api/v1/action-requests", "requiredRoles": ["Owner"]}]}
			],
			"settings": [{"id": "endpoint", "scope": "Cluster", "writer": "User"}]
		}
	}`, roleFields))
}

// TestLoadRejectsEachIllegalRoleDeclaration__onePageOnly covers KOSD-C-18 and
// KOSD-C-28: every illegal role shape rejects only the page that holds the
// action, names the page, action and field, and leaves the other page and the
// setting loadable.
func TestLoadRejectsEachIllegalRoleDeclaration__onePageOnly(t *testing.T) {
	cases := []struct {
		name        string
		roleFields  string
		wantProblem string
	}{
		{name: "null", roleFields: `, "requiredRoles": null`, wantProblem: "requiredRoles is null, not a role array"},
		{name: "lowercase element", roleFields: `, "requiredRoles": ["owner"]`, wantProblem: `requiredRoles[0] "owner" is not a session role`},
		{name: "repeated element", roleFields: `, "requiredRoles": ["Owner", "Owner"]`, wantProblem: "requiredRoles declares Owner twice"},
		{name: "not an array", roleFields: `, "requiredRoles": "Owner"`, wantProblem: "requiredRoles is not a role array"},
		{name: "both keys with a null legacy value", roleFields: `, "requiredRole": null, "requiredRoles": ["Owner"]`,
			wantProblem: "requiredRole and requiredRoles are declared together"},
		{name: "both keys with an empty legacy value", roleFields: `, "requiredRole": "", "requiredRoles": ["Owner"]`,
			wantProblem: "requiredRole and requiredRoles are declared together"},
		{name: "both keys with a legacy value", roleFields: `, "requiredRole": "Member", "requiredRoles": ["Owner"]`,
			wantProblem: "requiredRole and requiredRoles are declared together"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			declaration, err := Parse(manifestWithTwoPages(testCase.roleFields))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			loaded, err := declaration.Load()
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if !loaded.UsesRequiredRoles {
				t.Fatal("the carried requiredRoles key did not reach the framework gate")
			}
			if len(loaded.Problems) != 1 || loaded.Problems[0].Class != ClassPages {
				t.Fatalf("problems = %v, want one page problem", loaded.Problems)
			}
			want := "pages[0]: actions[0]: " + testCase.wantProblem
			if !containsProblem(loaded.Problems[0].Items, want) {
				t.Fatalf("problem = %v, want %q", loaded.Problems[0].Items, want)
			}
			if len(loaded.Contributions.Pages) != 1 || loaded.Contributions.Pages[0].ID != "legal" {
				t.Fatalf("pages = %+v, want only the legal page", loaded.Contributions.Pages)
			}
			if len(loaded.Contributions.Settings) != 1 {
				t.Fatal("an illegal page took the setting down with it")
			}
			if !loaded.Contributions.Pages[0].Projection12 {
				t.Fatal("the legal page did not keep the API 1.2 projection")
			}
		})
	}
}

// TestLoadIsolatesBothRoleKeys__whenTheLegacyValueIsNotAString covers KOSD-C-28:
// a version-qualified artifact that names both keys decodes even when the legacy
// value is not a string, and only the page that holds the action is rejected; a
// non-string legacy key on its own keeps failing the whole package.
func TestLoadIsolatesBothRoleKeys__whenTheLegacyValueIsNotAString(t *testing.T) {
	declaration, err := Parse(manifestWithTwoPages(` , "requiredRole": 12, "requiredRoles": ["Owner"]`))
	if err != nil {
		t.Fatalf("parse the artifact: %v", err)
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load the artifact: %v", err)
	}
	if len(loaded.Problems) != 1 || loaded.Problems[0].Class != ClassPages {
		t.Fatalf("problems = %v, want one page problem", loaded.Problems)
	}
	if !containsProblem(loaded.Problems[0].Items, "pages[0]: actions[0]: requiredRole and requiredRoles are declared together") {
		t.Fatalf("problem = %v, want it to locate both keys", loaded.Problems[0].Items)
	}
	if len(loaded.Contributions.Pages) != 1 || loaded.Contributions.Pages[0].ID != "legal" {
		t.Fatalf("pages = %+v, want only the legal page", loaded.Contributions.Pages)
	}
	if len(loaded.Contributions.Settings) != 1 {
		t.Fatal("the rejected page took the setting down")
	}

	if _, err := Parse(manifestWithPageAction(` , "requiredRole": 12`)); err == nil {
		t.Fatal("a non-string legacy role without the new key was accepted")
	}
}

// TestParse__loadsAnEarlierArtifact__spelledWithTheDecoderFields covers
// KOSD-C-18: the struct decoder matched action field names case-insensitively, so
// an earlier artifact written that way still parses, loads and keeps the single
// role's exact match.
func TestParse__loadsAnEarlierArtifact__spelledWithTheDecoderFields(t *testing.T) {
	content := []byte(`{
		"identifier": "demo.legacy",
		"version": "1.0.0",
		"contributions": {"pages": [{
			"ID": "legacy", "Title": "Legacy", "Location": "panel",
			"Items": [{"Id": "value", "Label": "Value", "Source": "local", "Store": "value", "Reason": "只读展示"}],
			"Actions": [{"Id": "apply", "Method": "POST", "Path": "/api/v1/action-requests", "RequiredRole": "Member"}]
		}]}
	}`)
	declaration, err := Parse(content)
	if err != nil {
		t.Fatalf("parse the earlier artifact: %v", err)
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load the earlier artifact: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("the earlier artifact produced %v", loaded.Problems)
	}
	action := loaded.Contributions.Pages[0].Actions[0]
	if action.ID != "apply" || action.Method != "POST" || action.Path != "/api/v1/action-requests" ||
		action.RequiredRole != "Member" {
		t.Fatalf("action = %+v, want every field read", action)
	}
	if !action.Allows(write.RoleMember) || action.Allows(write.RoleOwner) || action.Allows(write.RoleGuest) {
		t.Fatal("the single role stopped matching exactly")
	}
	if declaration.Contributions.Pages[0].Actions[0].HasRequiredRoles {
		t.Fatal("a page without the role set was read as carrying it")
	}
}

// TestParse__keepsTheLastSpellingOfAFieldInDocumentOrder covers KOSD-C-18: the
// struct decoder assigned a field once per member in document order, so an old
// artifact that spells the same field in two cases ends at its last member. The
// exact role match must follow the last member whichever order the two spellings
// appear in.
func TestParse__keepsTheLastSpellingOfAFieldInDocumentOrder(t *testing.T) {
	cases := []struct {
		name       string
		roleFields string
		wantRole   write.Role
	}{
		{name: "capitalized first", roleFields: `"RequiredRole": "Owner", "requiredRole": "Member"`,
			wantRole: write.RoleMember},
		{name: "lowercase first", roleFields: `"requiredRole": "Member", "RequiredRole": "Owner"`,
			wantRole: write.RoleOwner},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			content := []byte(`{
				"identifier": "demo.legacy",
				"version": "1.0.0",
				"frameworkVersion": "1.1",
				"contributions": {"pages": [{
					"id": "legacy", "title": "Legacy", "location": "panel",
					"items": [{"id": "value", "label": "Value", "source": "local", "store": "value", "reason": "只读展示"}],
					"actions": [{"id": "apply", "method": "POST", "path": "/api/v1/action-requests", ` +
				testCase.roleFields + `}]
				}]}
			}`)
			declaration, err := Parse(content)
			if err != nil {
				t.Fatalf("parse the earlier artifact: %v", err)
			}
			loaded, err := declaration.Load()
			if err != nil {
				t.Fatalf("load the earlier artifact: %v", err)
			}
			if len(loaded.Problems) != 0 {
				t.Fatalf("the earlier artifact produced %v", loaded.Problems)
			}
			action := loaded.Contributions.Pages[0].Actions[0]
			if action.RequiredRole != string(testCase.wantRole) {
				t.Fatalf("role = %q, want %q from the last member", action.RequiredRole, testCase.wantRole)
			}
			for _, role := range []write.Role{write.RoleOwner, write.RoleMember, write.RoleGuest} {
				if action.Allows(role) != (role == testCase.wantRole) {
					t.Fatalf("allows %s = %v, want only %s", role, action.Allows(role), testCase.wantRole)
				}
			}
		})
	}
}

// TestParse__keepsTheStructDecodersValueSemantics covers KOSD-C-18 for an
// earlier artifact: a later null leaves the role an earlier member assigned, and
// a duplicate member does not hide the type error the first one caused. Both
// shapes are what the struct decoder gave an artifact that only targets 1.1.
func TestParse__keepsTheStructDecodersValueSemantics(t *testing.T) {
	artifact := func(action string) []byte {
		return []byte(`{
			"identifier": "demo.legacy",
			"version": "1.0.0",
			"frameworkVersion": "1.1",
			"contributions": {"pages": [{
				"id": "legacy", "title": "Legacy", "location": "panel",
				"items": [{"id": "value", "label": "Value", "source": "local", "store": "value", "reason": "只读展示"}],
				"actions": [` + action + `]
			}]}
		}`)
	}

	t.Run("a later null keeps the assigned role", func(t *testing.T) {
		for _, roleFields := range []string{
			`"requiredRole": "Owner", "requiredRole": null`,
			`"requiredRole": "Owner", "RequiredRole": null`,
		} {
			content := artifact(`{"id": "apply", "method": "POST", "path": "/api/v1/action-requests", ` + roleFields + `}`)
			declaration, err := Parse(content)
			if err != nil {
				t.Fatalf("parse %s: %v", roleFields, err)
			}
			loaded, err := declaration.Load()
			if err != nil {
				t.Fatalf("load %s: %v", roleFields, err)
			}
			if len(loaded.Problems) != 0 {
				t.Fatalf("%s produced %v", roleFields, loaded.Problems)
			}
			action := loaded.Contributions.Pages[0].Actions[0]
			if action.RequiredRole != "Owner" {
				t.Fatalf("%s role = %q, want the role the earlier member assigned", roleFields, action.RequiredRole)
			}
			if !action.HasRequiredRole || action.HasRequiredRoles {
				t.Fatalf("%s presence = %v/%v, want only the legacy key", roleFields, action.HasRequiredRole, action.HasRequiredRoles)
			}
			if !action.Allows(write.RoleOwner) || action.Allows(write.RoleMember) || action.Allows(write.RoleGuest) {
				t.Fatalf("%s allows = Owner:%v Member:%v Guest:%v, want only Owner",
					roleFields, action.Allows(write.RoleOwner), action.Allows(write.RoleMember), action.Allows(write.RoleGuest))
			}
		}
	})

	t.Run("a duplicate member keeps the earlier type error", func(t *testing.T) {
		for _, action := range []string{
			`{"id": "apply", "method": "POST", "path": "/api/v1/action-requests", "requiredRole": 12, "requiredRole": "Owner"}`,
			`{"id": "apply", "method": "POST", "path": "/api/v1/action-requests", "path": 12}`,
		} {
			if _, err := Parse(artifact(action)); err == nil {
				t.Fatalf("a later member hid the type error of an earlier one in %s", action)
			}
		}
	})
}

// TestLoad__recovers_the_page_after_the_role_declaration_is_fixed covers
// KOSD-C-28: a corrected artifact loads the page again and reports no problem.
func TestLoad__recovers_the_page_after_the_role_declaration_is_fixed(t *testing.T) {
	declaration, err := Parse(manifestWithTwoPages(` , "requiredRoles": null`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	broken, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(broken.Problems) == 0 || len(broken.Contributions.Pages) != 1 {
		t.Fatalf("broken declaration loaded %+v", broken.Contributions.Pages)
	}
	declaration.Contributions.Pages[0].Actions[0] = Action{
		ID: "apply", Method: "POST", Path: "/api/v1/action-requests",
		RequiredRoles: ActionRoles(write.RoleOwner, write.RoleMember),
	}
	fixed, err := declaration.Load()
	if err != nil {
		t.Fatalf("load the fixed declaration: %v", err)
	}
	if len(fixed.Problems) != 0 {
		t.Fatalf("the fixed declaration still reports %v", fixed.Problems)
	}
	if len(fixed.Contributions.Pages) != 2 {
		t.Fatalf("pages = %+v, want both", fixed.Contributions.Pages)
	}
}

// TestCompatiblePageActions__requires_the_12_floor covers KOSD-C-16: a package
// carrying requiredRoles must target a present, readable and satisfiable range
// whose major.minor floor is 1.2, so an exclusive endpoint above 1.1 and a patch
// tail above it still qualify. Every refusal names the submitted range and the
// floor.
func TestCompatiblePageActions__requires_the_12_floor(t *testing.T) {
	qualified := []string{
		"1.2", "v1.2", "1.2.0", ">=1.2 <2.0", ">=1.2", ">1.2", ">=2.0",
		// On the major.minor axis these start at 1.2.
		">1.1 <2.0", ">=1.1.5", ">1.1.0", ">1.1",
	}
	for _, target := range qualified {
		if ok, problem := compatiblePageActions(target); !ok {
			t.Errorf("range %q refused: %s", target, problem)
		}
	}
	refused := []struct {
		target     string
		namesFloor bool
	}{
		{target: "", namesFloor: true},
		{target: "1.1", namesFloor: true},
		{target: ">=1.0 <2.0", namesFloor: true},
		{target: "<2.0", namesFloor: true},
		{target: ">=1.1", namesFloor: true},
		{target: ">1.0", namesFloor: true},
		// An empty interval cannot satisfy the declaration whatever this kernel
		// serves, so it is refused with the same diagnosis.
		{target: ">=1.2 <1.2", namesFloor: true},
		{target: "1.2 1.3", namesFloor: true},
		{target: "~>1", namesFloor: true},
		// Not empty, but it stops inside the 1.1 line: the major.minor axis has
		// no version left, so the field's first served version is never
		// admitted and the diagnosis has to say so (KOSD-C-16).
		{target: ">1.1 <1.2", namesFloor: true},
		// An exact target below the floor allows no 1.2 on the axis either, so
		// the role-set gate is what refuses it; the diagnosis names the floor
		// instead of leaving it to the served-versions intersection.
		{target: "1.1.5", namesFloor: true},
	}
	for _, testCase := range refused {
		ok, problem := compatiblePageActions(testCase.target)
		if ok {
			t.Errorf("range %q qualified", testCase.target)
		}
		if testCase.target != "" && !strings.Contains(problem, testCase.target) {
			t.Errorf("diagnosis for %q does not name the submitted range: %s", testCase.target, problem)
		}
		if testCase.namesFloor && !strings.Contains(problem, FrameworkVersionPageActions) {
			t.Errorf("diagnosis for %q does not name the floor: %s", testCase.target, problem)
		}
	}
}

// TestCompatiblePageActions__judgesSingleSegmentRangesLikeTheirMajorZeroSpelling
// covers KOSD-C-16: a bound written as one segment is the same target as
// major.0, and the floor calculation must not fail on it.
func TestCompatiblePageActions__judgesSingleSegmentRangesLikeTheirMajorZeroSpelling(t *testing.T) {
	pairs := [][2]string{
		{">=1", ">=1.0"},
		{">1", ">1.0"},
		{"1", "1.0"},
		{">=2", ">=2.0"},
	}
	for _, pair := range pairs {
		first, firstProblem := compatiblePageActions(pair[0])
		second, secondProblem := compatiblePageActions(pair[1])
		if first != second {
			t.Fatalf("%q = %v and %q = %v, want the same verdict", pair[0], first, pair[1], second)
		}
		if !first && (firstProblem == "" || secondProblem == "") {
			t.Fatalf("%q/%q refused without a diagnosis", pair[0], pair[1])
		}
	}
	for _, target := range []string{">=1", ">1", "1"} {
		if ok, problem := compatiblePageActions(target); ok || !strings.Contains(problem, FrameworkVersionPageActions) {
			t.Fatalf("range %q = %v (%s), want it refused with the 1.2 floor", target, ok, problem)
		}
	}
	if ok, problem := compatiblePageActions(">=2"); !ok {
		t.Fatalf("range >=2 refused by the role-set gate: %s", problem)
	}
}

// TestEvaluate__answersASingleSegmentRangeWithAStatus covers KOSD-C-16/C-28: a
// package carrying requiredRoles whose range only names a major version is judged
// like its major.0 spelling and reports a normal incompatible component with both
// conditions and the 1.2 floor.
func TestEvaluate__answersASingleSegmentRangeWithAStatus(t *testing.T) {
	declaration := roleSetDeclaration()
	declaration.FrameworkVersion = ">=1"
	declaration.Contributions.Settings = []Setting{{ID: "endpoint", Scope: SettingScopeCluster, Writer: SettingWriterUser}}
	assessment := Evaluate([]Request{packageRequest(t, "roles", declaration, time.Now())})
	result := assessment.Components[0]
	if result.Phase != PhaseIncompatible || result.Reason != ReasonIncompatibleFramework {
		t.Fatalf("result = %s/%s, want the package refused as incompatible", result.Phase, result.Reason)
	}
	if len(result.Incompatible) != 1 || !strings.Contains(result.Incompatible[0], ">=1") ||
		!strings.Contains(result.Incompatible[0], FrameworkVersionPageActions) {
		t.Fatalf("diagnosis = %v, want the range and the 1.2 floor", result.Incompatible)
	}
	if len(result.Contributions.Pages) != 0 || len(result.Contributions.Settings) != 0 ||
		len(assessment.Registry.Pages()) != 0 {
		t.Fatal("an incompatible package activated a contribution")
	}
	status := StatusFor(result, nil)
	for _, conditionType := range []string{ConditionFrameworkCompatible, ConditionContributionsLoaded} {
		condition, found := conditionOfType(status.Conditions, conditionType)
		if !found || condition.Status != "False" || condition.Reason != ReasonIncompatibleFramework {
			t.Fatalf("%s = %+v, want False with %q", conditionType, condition, ReasonIncompatibleFramework)
		}
	}
}

// roleSetDeclaration is a package that targets 1.2 and declares one page whose
// action admits Owner and Member.
func roleSetDeclaration() Declaration {
	declaration := fullDeclaration("demo.roles")
	declaration.FrameworkVersion = ">=1.2 <2.0"
	declaration.Contributions.Pages = []Page{{
		ID: "roles", Title: "Roles", Location: "panel",
		Items: []PageItem{{ID: "value", Label: "Value", Source: PageSourceLocal, Store: "value", Action: "apply"}},
		Actions: []Action{{
			ID: "apply", Method: "POST", Path: "/api/v1/action-requests",
			RequiredRoles: ActionRoles(write.RoleOwner, write.RoleMember),
		}},
	}}
	return declaration
}

// TestEvaluate__refuses_the_role_set_package_below_framework_12 covers
// KOSD-C-16 and KOSD-AC-106: a range that admits 1.1, an unreadable range and an
// empty range are all refused even when they overlap this kernel, each with the
// range, the 1.2 floor and no activated contribution; the compliant package is
// refused by a 1.1-only framework through the plain intersection and runs on
// both served versions.
func TestEvaluate__refuses_the_role_set_package_below_framework_12(t *testing.T) {
	ranges := []string{">=1.0 <2.0", "bogus", ">=1.2 <1.2", ">1.1 <1.2"}
	for _, target := range ranges {
		t.Run(target, func(t *testing.T) {
			declaration := roleSetDeclaration()
			declaration.FrameworkVersion = target
			declaration.Contributions.Settings = []Setting{{ID: "endpoint", Scope: SettingScopeCluster, Writer: SettingWriterUser}}
			assessment := Evaluate([]Request{packageRequest(t, "roles", declaration, time.Now())})
			result := assessment.Components[0]
			if result.Phase != PhaseIncompatible || result.Reason != ReasonIncompatibleFramework {
				t.Fatalf("result = %s/%s, want the package refused as incompatible", result.Phase, result.Reason)
			}
			if len(result.Incompatible) != 1 || !strings.Contains(result.Incompatible[0], target) ||
				!strings.Contains(result.Incompatible[0], FrameworkVersionPageActions) {
				t.Fatalf("diagnosis = %v, want the range %q and the 1.2 floor", result.Incompatible, target)
			}
			if len(result.Contributions.Pages) != 0 || len(result.Contributions.Settings) != 0 ||
				len(result.Contributions.Capabilities.Items) != 0 ||
				len(assessment.Registry.Pages()) != 0 || len(assessment.Registry.Settings()) != 0 {
				t.Fatal("an incompatible package activated a contribution")
			}
			status := StatusFor(result, nil)
			compatible, found := conditionOfType(status.Conditions, ConditionFrameworkCompatible)
			if !found || compatible.Status != "False" || compatible.Reason != ReasonIncompatibleFramework {
				t.Fatalf("framework condition = %+v, want False with %q", compatible, ReasonIncompatibleFramework)
			}
			loaded, found := conditionOfType(status.Conditions, ConditionContributionsLoaded)
			if !found || loaded.Status != "False" || loaded.Reason != ReasonIncompatibleFramework {
				t.Fatalf("contributions condition = %+v, want False with %q", loaded, ReasonIncompatibleFramework)
			}
		})
	}

	compliant := roleSetDeclaration()
	only11 := EvaluateWith([]Request{packageRequest(t, "roles", compliant, time.Now())}, []string{FrameworkVersion})
	if got := only11.Components[0]; got.Phase != PhaseIncompatible || !strings.Contains(got.Message, FrameworkVersion) {
		t.Fatalf("a 1.1-only framework served the compliant package: %s/%s %s", got.Phase, got.Reason, got.Message)
	}

	both := Evaluate([]Request{packageRequest(t, "roles", compliant, time.Now())})
	if got := both.Components[0]; got.Phase != PhaseReady {
		t.Fatalf("package = %s/%s %s", got.Phase, got.Reason, got.Message)
	}
	if len(both.Registry.Pages()) != 1 || !both.Registry.Pages()[0].Projection12 {
		t.Fatalf("pages = %+v, want the role-set page on the API 1.2 projection", both.Registry.Pages())
	}
}

// TestEvaluate__degrades_one_page_and_recovers covers KOSD-C-28: the page with
// an illegal role declaration disappears while the legal page and the setting
// stay served, and a corrected artifact brings it back to ready.
func TestEvaluate__degrades_one_page_and_recovers(t *testing.T) {
	declaration := roleSetDeclaration()
	declaration.Contributions.Settings = []Setting{{ID: "endpoint", Scope: SettingScopeCluster, Writer: SettingWriterUser}}
	declaration.Contributions.Pages = append(declaration.Contributions.Pages, Page{
		ID: "second", Title: "Second", Location: "panel",
		Items: []PageItem{{ID: "value", Label: "Value", Source: PageSourceLocal, Store: "value", Reason: "只读展示"}},
	})
	declaration.Contributions.Pages[0].Actions[0] = Action{
		ID: "apply", Method: "POST", Path: "/api/v1/action-requests", HasRequiredRoles: true,
	}
	assessment := Evaluate([]Request{packageRequest(t, "roles", declaration, time.Now())})
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("result = %s/%s, want the page class degraded", result.Phase, result.Reason)
	}
	loaded, found := conditionOfType(StatusFor(result, nil).Conditions, ConditionContributionsLoaded)
	if !found || loaded.Status != "False" || loaded.Reason != ReasonContributionFailed {
		t.Fatalf("contributions condition = %+v (found %v), want False with the failed class", loaded, found)
	}
	if _, served := assessment.Registry.PageFor("roles", write.RoleOwner); served {
		t.Fatal("the rejected page is still served")
	}
	if _, served := assessment.Registry.PageFor("second", write.RoleOwner); !served {
		t.Fatal("the legal page fell with the rejected one")
	}
	if len(assessment.Registry.Settings()) != 1 {
		t.Fatal("the rejected page took the setting down")
	}

	fixed := roleSetDeclaration()
	fixed.Contributions.Settings = declaration.Contributions.Settings
	fixed.Contributions.Pages = append(fixed.Contributions.Pages, declaration.Contributions.Pages[1])
	recovered := Evaluate([]Request{packageRequest(t, "roles", fixed, time.Now())})
	if got := recovered.Components[0]; got.Phase != PhaseReady {
		t.Fatalf("fixed package = %s/%s %s", got.Phase, got.Reason, got.Message)
	}
	if _, served := recovered.Registry.PageFor("roles", write.RoleOwner); !served {
		t.Fatal("the fixed page did not come back")
	}
}

// TestLoadFlagsTheRoleSetForTheFrameworkGate checks that the gate input survives
// a page the loader rejects, because a null still commits the package to 1.2.
func TestLoadFlagsTheRoleSetForTheFrameworkGate(t *testing.T) {
	declaration, err := Parse(manifestWithTwoPages(` , "requiredRoles": null`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !loaded.UsesRequiredRoles {
		t.Fatal("the rejected page hid the requiredRoles key from the version gate")
	}
	plain, err := fullDeclaration("demo.plain").Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if plain.UsesRequiredRoles {
		t.Fatal("a declaration without the role set was flagged for the gate")
	}
}
