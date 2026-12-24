package extension

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/tsic404/kosd/pkg/write"
)

// Instance action protocol constants (APPSTORE-C-84, APPSTORE-C-87).
const (
	// InstanceActionProtocolVersion is the only protocol version this release
	// serves.
	InstanceActionProtocolVersion = "preview-confirm-v1"
	// InstanceActionUpgrade, InstanceActionRollback and InstanceActionUninstall
	// are the three instance actions the protocol covers.
	InstanceActionUpgrade   = "upgrade"
	InstanceActionRollback  = "rollback"
	InstanceActionUninstall = "uninstall"
	// InstanceActionGenericPath is the single declared route of all three
	// instance actions; it is an admission declaration, not a write target.
	InstanceActionGenericPath = "/api/v1/instances"
	// InstanceActionContributor is the extension identifier that owns the
	// app-center page and the instance action surface behind preview-confirm-v1
	// (KOSD-C-18, APPSTORE-C-87).
	InstanceActionContributor = "kos-appstore"
)

// InstanceActionStep is one preflight or confirmation descriptor a package
// declares for an instance action (APPSTORE-C-87).
type InstanceActionStep struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

// InstanceActionEntry is the preflight and confirmation descriptor pair of one
// instance action.
type InstanceActionEntry struct {
	Preflight    InstanceActionStep `json:"preflight"`
	Confirmation InstanceActionStep `json:"confirmation"`
}

// InstanceActionProtocol is the optional declaration that tells the control
// plane which prototype routes the package expects for the three instance
// actions (KOSD-C-18, APPSTORE-C-87). Parsing keeps every problem instead of
// rejecting the package, because an unsupported or malformed declaration only
// closes the instance write surface of the page.
type InstanceActionProtocol struct {
	Version string
	Entries map[string]InstanceActionEntry

	problems []string
}

// Problems returns why this declaration is not usable, empty when it is valid.
func (p *InstanceActionProtocol) Problems() []string {
	if p == nil {
		return []string{"instanceActionProtocol is absent"}
	}
	return append([]string(nil), p.problems...)
}

// Valid reports that the declaration has the exact shape APPSTORE-C-87 fixes.
func (p *InstanceActionProtocol) Valid() bool {
	return p != nil && len(p.problems) == 0
}

// InstanceActionPrototypePath is the literal C-84 route table entry of one
// action step.
func InstanceActionPrototypePath(action, step string) string {
	base := "/api/v1/instances/{ns}/{name}/" + action
	if step == "preflight" {
		return base + "-preflight"
	}
	return base
}

// InstanceActionRoutePrototypes lists the six v1 routes the protocol fixes,
// keyed as method plus path. A contribution is ready only when every route is
// registered, which the readiness checker verifies (APPSTORE-C-87).
func InstanceActionRoutePrototypes() []string {
	routes := make([]string, 0, 6)
	for _, action := range []string{InstanceActionUpgrade, InstanceActionRollback, InstanceActionUninstall} {
		for _, step := range []string{"preflight", "confirmation"} {
			routes = append(routes, http.MethodPost+" "+InstanceActionPrototypePath(action, step))
		}
	}
	return routes
}

// ParseInstanceActionProtocol reads the raw JSON value of one page's
// instanceActionProtocol key. It never fails: every shape violation is kept for
// readiness diagnostics.
func ParseInstanceActionProtocol(raw json.RawMessage) *InstanceActionProtocol {
	protocol := &InstanceActionProtocol{}
	if len(raw) == 0 || string(raw) == "null" {
		protocol.problems = []string{"instanceActionProtocol must be an object"}
		return protocol
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		protocol.problems = []string{"instanceActionProtocol must be an object"}
		return protocol
	}
	for key := range fields {
		if key != "version" && key != "entries" {
			protocol.problems = append(protocol.problems, "instanceActionProtocol carries unknown field "+key)
		}
	}
	rawVersion, ok := fields["version"]
	if !ok {
		protocol.problems = append(protocol.problems, "instanceActionProtocol.version is required")
	} else if err := json.Unmarshal(rawVersion, &protocol.Version); err != nil {
		protocol.problems = append(protocol.problems, "instanceActionProtocol.version must be a string")
	} else if protocol.Version != InstanceActionProtocolVersion {
		protocol.problems = append(protocol.problems, "instanceActionProtocol.version "+protocol.Version+" is not supported")
	}
	rawEntries, ok := fields["entries"]
	if !ok {
		protocol.problems = append(protocol.problems, "instanceActionProtocol.entries is required")
		return protocol
	}
	var entryFields map[string]json.RawMessage
	if err := json.Unmarshal(rawEntries, &entryFields); err != nil {
		protocol.problems = append(protocol.problems, "instanceActionProtocol.entries must be an object")
		return protocol
	}
	for key := range entryFields {
		if key != InstanceActionUpgrade && key != InstanceActionRollback && key != InstanceActionUninstall {
			protocol.problems = append(protocol.problems, "instanceActionProtocol.entries carries unknown action "+key)
		}
	}
	protocol.Entries = map[string]InstanceActionEntry{}
	for _, action := range []string{InstanceActionUpgrade, InstanceActionRollback, InstanceActionUninstall} {
		rawEntry, present := entryFields[action]
		if !present {
			protocol.problems = append(protocol.problems, "instanceActionProtocol.entries."+action+" is required")
			continue
		}
		entry, problems := parseInstanceActionEntry(action, rawEntry)
		protocol.problems = append(protocol.problems, problems...)
		protocol.Entries[action] = entry
	}
	return protocol
}

func parseInstanceActionEntry(action string, raw json.RawMessage) (InstanceActionEntry, []string) {
	var problems []string
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return InstanceActionEntry{}, []string{"instanceActionProtocol.entries." + action + " must be an object"}
	}
	for key := range fields {
		if key != "preflight" && key != "confirmation" {
			problems = append(problems, "instanceActionProtocol.entries."+action+" carries unknown field "+key)
		}
	}
	entry := InstanceActionEntry{}
	for _, step := range []string{"preflight", "confirmation"} {
		rawStep, present := fields[step]
		if !present {
			problems = append(problems, "instanceActionProtocol.entries."+action+"."+step+" is required")
			continue
		}
		parsed, stepProblems := parseInstanceActionStep(action, step, rawStep)
		problems = append(problems, stepProblems...)
		if step == "preflight" {
			entry.Preflight = parsed
		} else {
			entry.Confirmation = parsed
		}
	}
	return entry, problems
}

func parseInstanceActionStep(action, step string, raw json.RawMessage) (InstanceActionStep, []string) {
	var problems []string
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return InstanceActionStep{}, []string{"instanceActionProtocol.entries." + action + "." + step + " must be an object"}
	}
	for key := range fields {
		if key != "method" && key != "path" {
			problems = append(problems, "instanceActionProtocol.entries."+action+"."+step+" carries unknown field "+key)
		}
	}
	prefix := "instanceActionProtocol.entries." + action + "." + step
	var parsed InstanceActionStep
	rawMethod, ok := fields["method"]
	if !ok {
		problems = append(problems, prefix+".method is required")
	} else if err := json.Unmarshal(rawMethod, &parsed.Method); err != nil {
		problems = append(problems, prefix+".method must be a string")
	} else if parsed.Method != http.MethodPost {
		problems = append(problems, prefix+".method must be POST")
	}
	rawPath, ok := fields["path"]
	if !ok {
		problems = append(problems, prefix+".path is required")
	} else if err := json.Unmarshal(rawPath, &parsed.Path); err != nil {
		problems = append(problems, prefix+".path must be a string")
	} else if parsed.Path != InstanceActionPrototypePath(action, step) {
		problems = append(problems, prefix+".path must be "+InstanceActionPrototypePath(action, step))
	}
	return parsed, problems
}

// DeclaredInstanceActionProtocol returns the page's declaration and whether the
// page and its actions together satisfy APPSTORE-C-87. It checks the wire shape
// and the matching Page.actions entries; handler registration and binding are
// judged by the control plane.
func DeclaredInstanceActionProtocol(page Page) (*InstanceActionProtocol, []string) {
	protocol := page.InstanceActionProtocol
	if protocol == nil {
		return nil, []string{"instanceActionProtocol is absent"}
	}
	problems := protocol.Problems()
	if !protocol.Valid() {
		return protocol, problems
	}
	for _, action := range []string{InstanceActionUpgrade, InstanceActionRollback, InstanceActionUninstall} {
		matches := make([]Action, 0, 1)
		for _, declared := range page.Actions {
			if declared.ID == action {
				matches = append(matches, declared)
			}
		}
		if len(matches) != 1 {
			problems = append(problems, "page.actions must declare exactly one "+action+" action")
			continue
		}
		declared := matches[0]
		if declared.Method != http.MethodPost || declared.Path != InstanceActionGenericPath {
			problems = append(problems, "page.actions "+action+" must be POST "+InstanceActionGenericPath)
		}
		if !exactInstanceActionRoles(declared) {
			problems = append(problems, "page.actions "+action+" must declare requiredRoles [Owner, Member]")
		}
	}
	return protocol, problems
}

// exactInstanceActionRoles reports the exact role set APPSTORE-C-84 fixes for
// the instance actions: Owner and Member, declared through requiredRoles.
func exactInstanceActionRoles(action Action) bool {
	if !action.HasRequiredRoles || len(action.RequiredRoles) != 2 {
		return false
	}
	seen := map[string]bool{}
	for _, role := range action.RequiredRoles {
		seen[role] = true
	}
	return seen[string(write.RoleOwner)] && seen[string(write.RoleMember)]
}

// InstanceActionProtocolProblems renders the declaration problems as one
// diagnostic string.
func InstanceActionProtocolProblems(problems []string) string {
	return strings.Join(problems, "; ")
}
