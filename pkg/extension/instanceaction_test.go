package extension

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/write"
)

// validInstanceActionProtocolJSON is the exact APPSTORE-C-87 declaration.
const validInstanceActionProtocolJSON = `{
	"version": "preview-confirm-v1",
	"entries": {
		"upgrade": {
			"preflight": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/upgrade-preflight"},
			"confirmation": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/upgrade"}
		},
		"rollback": {
			"preflight": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/rollback-preflight"},
			"confirmation": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/rollback"}
		},
		"uninstall": {
			"preflight": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/uninstall-preflight"},
			"confirmation": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/uninstall"}
		}
	}
}`

// instanceActionPage builds the three same-ID actions APPSTORE-C-87 requires.
func instanceActionPage() Page {
	return Page{
		ID: "appcenter",
		Actions: []Action{
			{ID: InstanceActionUpgrade, Method: "POST", Path: InstanceActionGenericPath,
				RequiredRoles: ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
			{ID: InstanceActionRollback, Method: "POST", Path: InstanceActionGenericPath,
				RequiredRoles: ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
			{ID: InstanceActionUninstall, Method: "POST", Path: InstanceActionGenericPath,
				RequiredRoles: ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
		},
	}
}

// TestParseInstanceActionProtocolAcceptsTheExactV1Shape covers APPSTORE-C-87 /
// APPSTORE-TC-176: the literal version and three action entries with the C-84
// prototype paths are valid, and the routes are exposed as method plus path.
func TestParseInstanceActionProtocolAcceptsTheExactV1Shape(t *testing.T) {
	protocol := ParseInstanceActionProtocol(json.RawMessage(validInstanceActionProtocolJSON))
	if !protocol.Valid() {
		t.Fatalf("valid declaration reported problems: %v", protocol.Problems())
	}
	if protocol.Version != InstanceActionProtocolVersion {
		t.Fatalf("version = %q, want %q", protocol.Version, InstanceActionProtocolVersion)
	}
	for _, action := range []string{InstanceActionUpgrade, InstanceActionRollback, InstanceActionUninstall} {
		entry, found := protocol.Entries[action]
		if !found {
			t.Fatalf("entries = %v, want %q", protocol.Entries, action)
		}
		if entry.Preflight.Method != "POST" || entry.Preflight.Path != InstanceActionPrototypePath(action, "preflight") {
			t.Fatalf("%s preflight = %+v, want the C-84 prototype", action, entry.Preflight)
		}
		if entry.Confirmation.Method != "POST" || entry.Confirmation.Path != InstanceActionPrototypePath(action, "confirmation") {
			t.Fatalf("%s confirmation = %+v, want the C-84 prototype", action, entry.Confirmation)
		}
	}
	routes := InstanceActionRoutePrototypes()
	if len(routes) != 6 {
		t.Fatalf("routes = %v, want the six v1 handlers", routes)
	}
}

// TestParseInstanceActionProtocolKeepsEveryShapeProblem covers APPSTORE-C-87:
// a malformed declaration is not silently ignored and never panics; every
// problem is kept so diagnostics name the missing or wrong field.
func TestParseInstanceActionProtocolKeepsEveryShapeProblem(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "null", raw: `null`, want: "must be an object"},
		{name: "array", raw: `[]`, want: "must be an object"},
		{name: "unknown version", raw: `{"version":"preview-confirm-v2","entries":{}}`, want: "is not supported"},
		{name: "unknown top-level field", raw: `{"version":"preview-confirm-v1","entries":{},"extra":true}`, want: "unknown field extra"},
		{name: "missing entry", raw: `{"version":"preview-confirm-v1","entries":{"upgrade":{}}}`, want: "entries.rollback is required"},
		{name: "wrong method", raw: `{"version":"preview-confirm-v1","entries":{"upgrade":{"preflight":{"method":"GET","path":"/api/v1/instances/{ns}/{name}/upgrade-preflight"},"confirmation":{"method":"POST","path":"/api/v1/instances/{ns}/{name}/upgrade"}}}}`, want: "must be POST"},
		{name: "wrong path", raw: `{"version":"preview-confirm-v1","entries":{"upgrade":{"preflight":{"method":"POST","path":"/api/v1/instances/{ns}/{name}/old-upgrade"},"confirmation":{"method":"POST","path":"/api/v1/instances/{ns}/{name}/upgrade"}}}}`, want: "path must be /api/v1/instances/{ns}/{name}/upgrade-preflight"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			protocol := ParseInstanceActionProtocol(json.RawMessage(testCase.raw))
			if protocol == nil {
				t.Fatal("ParseInstanceActionProtocol returned nil")
			}
			if protocol.Valid() {
				t.Fatalf("malformed declaration %q is valid", testCase.raw)
			}
			joined := InstanceActionProtocolProblems(protocol.Problems())
			if !strings.Contains(joined, testCase.want) {
				t.Fatalf("problems = %q, want %q", joined, testCase.want)
			}
		})
	}
}

// TestDeclaredInstanceActionProtocolChecksTheSameIDActions covers APPSTORE-C-87:
// readiness requires the protocol shape plus exactly one upgrade, rollback and
// uninstall Page.actions entry with POST /api/v1/instances and the two write
// roles; a missing, duplicated or legacy-routed action is refused.
func TestDeclaredInstanceActionProtocolChecksTheSameIDActions(t *testing.T) {
	page := instanceActionPage()
	page.InstanceActionProtocol = ParseInstanceActionProtocol(json.RawMessage(validInstanceActionProtocolJSON))
	if _, problems := DeclaredInstanceActionProtocol(page); len(problems) != 0 {
		t.Fatalf("valid page reported problems: %v", problems)
	}

	cases := []struct {
		name   string
		mutate func(*Page)
		want   string
	}{
		{
			name:   "missing protocol",
			mutate: func(page *Page) { page.InstanceActionProtocol = nil },
			want:   "instanceActionProtocol is absent",
		},
		{
			name: "missing upgrade action",
			mutate: func(page *Page) {
				page.Actions = page.Actions[1:]
			},
			want: "must declare exactly one upgrade action",
		},
		{
			name: "duplicated rollback action",
			mutate: func(page *Page) {
				page.Actions = append(page.Actions, page.Actions[1])
			},
			want: "must declare exactly one rollback action",
		},
		{
			name: "legacy path",
			mutate: func(page *Page) {
				page.Actions[0].Path = "/api/v1/applications"
			},
			want: "must be POST /api/v1/instances",
		},
		{
			name: "missing role",
			mutate: func(page *Page) {
				page.Actions[2].RequiredRoles = ActionRoles(write.RoleOwner)
			},
			want: "must declare requiredRoles [Owner, Member]",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			broken := page
			broken.Actions = append([]Action(nil), page.Actions...)
			testCase.mutate(&broken)
			_, problems := DeclaredInstanceActionProtocol(broken)
			joined := InstanceActionProtocolProblems(problems)
			if !strings.Contains(joined, testCase.want) {
				t.Fatalf("problems = %q, want %q", joined, testCase.want)
			}
		})
	}
}

// TestPageRoundTripKeepsTheInstanceActionProtocol covers APPSTORE-C-87: the
// declaration survives marshaling and unmarshaling of the page it belongs to,
// so a package read back from its manifest keeps its readiness input.
func TestPageRoundTripKeepsTheInstanceActionProtocol(t *testing.T) {
	page := instanceActionPage()
	page.InstanceActionProtocol = ParseInstanceActionProtocol(json.RawMessage(validInstanceActionProtocolJSON))
	encoded, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("encode the page: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("decode the encoded page: %v", err)
	}
	if _, present := fields["instanceActionProtocol"]; !present {
		t.Fatal("the page round trip dropped instanceActionProtocol")
	}
	var decoded Page
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("decode the page: %v", err)
	}
	if _, problems := DeclaredInstanceActionProtocol(decoded); len(problems) != 0 {
		t.Fatalf("round-tripped page = %v, want a ready declaration", problems)
	}
}
