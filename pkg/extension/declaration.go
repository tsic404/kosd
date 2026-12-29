package extension

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// Contribution class names: the unit of activation. One class fails without
// taking the others down (C-28).
const (
	ClassObjectClasses      = "objectClasses"
	ClassControllers        = "controllers"
	ClassCapabilities       = "capabilities"
	ClassPages              = "pages"
	ClassSettings           = "settings"
	ClassCatalogueSources   = "catalogueSources"
	ClassDiscoveryAdapters  = "discoveryAdapters"
	ClassDiagnosticAdapters = "diagnosticAdapters"
	ClassPreferences        = "preferences"
	ClassApps               = "apps"
)

// Setting scopes and writers a declaration names (C-23).
const (
	SettingScopeCluster = "Cluster"
	SettingScopeNode    = "Node"
	SettingScopeUser    = "User"

	SettingWriterController = "Controller"
	SettingWriterUser       = "User"
	SettingWriterKernel     = "Kernel"
)

// Declaration is what an extension package declares (C-18). The kernel loads
// contributions from it and never identifies an extension by name (C-17).
type Declaration struct {
	// Identifier is the extension's identity across versions.
	Identifier string `json:"identifier"`
	// Version is the package version this declaration belongs to.
	Version string `json:"version"`
	// FrameworkVersion is the target framework API version range. It is
	// carried, not judged: framework compatibility is a separate contract.
	FrameworkVersion string `json:"frameworkVersion,omitempty"`
	// APIGroup is the extension's own API group. Every object class it
	// declares belongs to it, and it is never the kernel group (C-19).
	APIGroup string `json:"apiGroup,omitempty"`
	// Contributions is the ten-class contribution list.
	Contributions Contributions `json:"contributions,omitempty"`
	// Dependencies are the edges that gate activation (C-28).
	Dependencies Dependencies `json:"dependencies,omitempty"`
	// Permissions are the declared read scopes, control-plane roles and object
	// write roles (C-18). Carried, not judged: C-59 owns enforcement.
	Permissions []Permission `json:"permissions,omitempty"`
	// Configuration is the component configuration structure and the status
	// interface extension objects expose (C-18). Carried, not judged.
	Configuration Configuration `json:"configuration,omitempty"`
	// Retention is the uninstall retention semantics of each contribution
	// (C-18). Carried, not judged: uninstall is a separate contract.
	Retention []Retention `json:"retention,omitempty"`
}

// Contributions is the contribution list C-18 fixes: ten classes, each loaded
// on its own.
type Contributions struct {
	ObjectClasses      []ObjectClass           `json:"objectClasses,omitempty"`
	Controllers        []Controller            `json:"controllers,omitempty"`
	Capabilities       CapabilityContributions `json:"capabilities,omitempty"`
	Pages              []Page                  `json:"pages,omitempty"`
	Settings           []Setting               `json:"settings,omitempty"`
	CatalogueSources   []CatalogueSource       `json:"catalogueSources,omitempty"`
	DiscoveryAdapters  []DiscoveryAdapter      `json:"discoveryAdapters,omitempty"`
	DiagnosticAdapters []DiagnosticAdapter     `json:"diagnosticAdapters,omitempty"`
	Preferences        []PreferenceSchema      `json:"preferences,omitempty"`
	Apps               []App                   `json:"apps,omitempty"`
}

// GroupKind names one object class; an empty group is the run kernel's core
// group.
type GroupKind struct {
	Group string `json:"group,omitempty"`
	Kind  string `json:"kind"`
}

// Schema returns the class as the key the write path uses.
func (g GroupKind) Schema() schema.GroupKind {
	return schema.GroupKind{Group: g.Group, Kind: g.Kind}
}

// String renders the class for messages.
func (g GroupKind) String() string {
	if g.Group == "" {
		return g.Kind
	}
	return g.Group + "/" + g.Kind
}

// ObjectClass is an extension object class (C-19). It belongs to the
// extension's own group and is served only while its component is active.
type ObjectClass struct {
	Group      string   `json:"group"`
	Kind       string   `json:"kind"`
	Resource   string   `json:"resource"`
	Versions   []string `json:"versions"`
	Namespaced bool     `json:"namespaced,omitempty"`
	// References are the declarative references inside an object of this class
	// (C-19, C-98). Each entry names the dotted field path and the referenced
	// object class. Only object fields are followed: bracket indexes
	// (items[0]) and numeric segments (items.0) are rejected, and the kernel
	// does not interpret the rest of the spec.
	References []Reference `json:"references,omitempty"`
}

// GroupKind returns the class identity.
func (c ObjectClass) GroupKind() GroupKind {
	return GroupKind{Group: c.Group, Kind: c.Kind}
}

// Controller is a controller contribution and the write scope it was granted
// (C-18, C-20).
type Controller struct {
	ID string `json:"id"`
	// Manages lists the declared object classes this controller serves.
	Manages []GroupKind `json:"manages,omitempty"`
	// Observes lists the other object classes whose changes trigger a round.
	// Observation decides when a controller reconciles and grants no write
	// permission (KOSD-C-78).
	Observes []GroupKind `json:"observes,omitempty"`
	// Scope is the write scope declared for it.
	Scope WriteScope `json:"scope,omitempty"`
	// Runtime is the independent backend the installation runs for this
	// controller (KOSD-C-106). nil means the package declares no runtime, which
	// is reported as missing, never as ready.
	Runtime *ControllerRuntime `json:"runtime,omitempty"`
}

// ControllerRuntime is the declared controller backend (KOSD-C-106). Image is
// an OCI reference pinned by digest; a tag alone cannot identify the approved
// package.
type ControllerRuntime struct {
	Image string `json:"image"`
	// SharedClassDelete requests the ADR-059 exception for named namespaced
	// shared classes (KOSD-C-107). An entry is only a request; the installation
	// approval decides whether it is granted.
	SharedClassDelete []SharedClassDelete `json:"sharedClassDelete,omitempty"`
	// HasSharedClassDelete reports that the artifact carried the key, including
	// an explicit null, which is invalid rather than an absent request.
	HasSharedClassDelete bool `json:"-"`
	// SharedClassDeleteInvalid reports a present value that is not an array of
	// {group, resource} objects. Such a declaration grants nothing.
	SharedClassDeleteInvalid bool `json:"-"`
}

// SharedClassDelete is one controller request for the ADR-059 single-object
// delete exception. Group and Resource must name one namespaced shared class
// the same declaration serves (KOSD-C-107).
type SharedClassDelete struct {
	Group    string `json:"group"`
	Resource string `json:"resource"`
}

// UnmarshalJSON reads the runtime declaration and keeps the three forms of
// sharedClassDelete apart: absent, an array, and a present invalid value
// (including null). The artifact keeps the presence information so load and
// authorization do not read null as an empty request (KOSD-C-107).
func (r *ControllerRuntime) UnmarshalJSON(data []byte) error {
	var values struct {
		Image             string          `json:"image"`
		SharedClassDelete json.RawMessage `json:"sharedClassDelete"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&values); err != nil {
		return err
	}
	*r = ControllerRuntime{Image: values.Image}
	if len(values.SharedClassDelete) == 0 {
		return nil
	}
	r.HasSharedClassDelete = true
	if string(bytes.TrimSpace(values.SharedClassDelete)) == "null" {
		r.SharedClassDeleteInvalid = true
		return nil
	}
	var entries []SharedClassDelete
	if err := json.Unmarshal(values.SharedClassDelete, &entries); err != nil {
		r.SharedClassDeleteInvalid = true
		return nil
	}
	r.SharedClassDelete = entries
	return nil
}

// digestPinnedImage matches an OCI reference whose digest replaces any tag.
var digestPinnedImage = regexp.MustCompile(`^[^@\s]+@sha256:[a-f0-9]{64}$`)

// WriteScope is the declared reach of an extension controller: API groups,
// downstream kinds and namespaces (C-04, C-18, C-20).
type WriteScope struct {
	Groups     []string    `json:"groups,omitempty"`
	Kinds      []GroupKind `json:"kinds,omitempty"`
	Namespaces []string    `json:"namespaces,omitempty"`
}

// Admit converts the declared scope into the allocation the write path checks.
func (s WriteScope) Admit() write.Scope {
	scope := write.Scope{
		Groups:     map[string]bool{},
		Kinds:      map[schema.GroupKind]bool{},
		Namespaces: map[string]bool{},
	}
	for _, group := range s.Groups {
		scope.Groups[group] = true
	}
	for _, kind := range s.Kinds {
		scope.Kinds[schema.GroupKind{Group: kind.Group, Kind: kind.Kind}] = true
	}
	for _, namespace := range s.Namespaces {
		scope.Namespaces[namespace] = true
	}
	return scope
}

// Permission is one declared permission (C-18): what a contribution may read,
// the control-plane role it needs, and the roles that may write the extension's
// objects. The kernel carries it here; C-59 judges it.
type Permission struct {
	// Contribution names the page or object class the entry belongs to.
	Contribution string `json:"contribution"`
	// ReadScope is the API groups, kinds and namespaces the contribution reads.
	ReadScope ReadScope `json:"readScope,omitempty"`
	// RequiredRole is the control-plane session role it needs.
	RequiredRole string `json:"requiredRole,omitempty"`
	// ObjectWriters lists the session roles that may write the extension's
	// objects. The nil set is the form that does not declare the writers, and
	// C-59's default applies; a present set with no roles declares that no
	// session role writes the class, the global Owner included (C-18, C-59).
	ObjectWriters RoleSet `json:"objectWriters,omitzero"`
}

// RoleSet is the declared writer role set of one object class (C-18). A nil
// set is the form a declaration omits; a non-nil set with no roles is the
// declaration that no session role may write the class. The two forms mean
// different things (C-59), so the set keeps them apart from the artifact
// through the judgement instead of folding an empty set into an absent one.
type RoleSet []write.Role

// IsZero reports the omitted form. A declared empty set is not zero, so the
// artifact keeps carrying it as an empty array.
func (s RoleSet) IsZero() bool { return s == nil }

// ReadScope is the read side of a declared permission: API groups, kinds and
// the namespaces the grant covers. An empty namespace list leaves the class
// scope unrestricted, which is how pre-1.3 declarations read (KOSD-C-18).
type ReadScope struct {
	Groups     []string    `json:"groups,omitempty"`
	Kinds      []GroupKind `json:"kinds,omitempty"`
	Namespaces []string    `json:"namespaces,omitempty"`
}

// Configuration is the declared component configuration structure and the
// status interface its objects expose (C-18).
type Configuration struct {
	// Schema is the extension's configuration structure, carried verbatim.
	Schema map[string]any `json:"schema,omitempty"`
	// StatusWriters lists the session roles that may write extension object
	// status.
	StatusWriters []write.Role `json:"statusWriters,omitempty"`
	// Conditions are the condition types the extension's objects carry (C-07).
	Conditions []string `json:"conditions,omitempty"`
}

// Retention is the declared fate of one contribution's data when its component
// is uninstalled (C-18, C-29).
type Retention struct {
	// Resource names the contribution the entry covers.
	Resource string `json:"resource"`
	// Keep tells whether the data survives the uninstall.
	Keep bool `json:"keep"`
	// ExternalReference names data held outside the cluster, which KOS never
	// deletes.
	ExternalReference string `json:"externalReference,omitempty"`
}

// CapabilityContributions is the capability contribution class: the capability
// entries a component contributes together with the provider registration C-47
// derives from them (C-18).
type CapabilityContributions struct {
	// Items are the contributed capability entries.
	Items []Capability `json:"items,omitempty"`
	// StorageClasses are the storage classes the provider supplies (C-47).
	StorageClasses []string `json:"storageClasses,omitempty"`
	// SelfReported is the provider's own conformance result; it is a
	// declaration and never verification (C-10).
	SelfReported []SelfReport `json:"selfReported,omitempty"`
}

// Capability is a capability an extension contributes. A new capability carries
// the extension identifier as a prefix; a kernel baseline name is contributed as
// it is (C-09, C-21).
type Capability struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	// Scope is where the capability's guarantee holds (C-09). A baseline
	// capability may omit it and take the kernel baseline's value; an
	// extension capability must declare one.
	// +optional
	Scope v1beta1.CapabilityScope `json:"scope,omitempty"`
	// Parameters is the parameter structure the capability accepts (C-09).
	Parameters []v1beta1.CapabilityParameter `json:"parameters,omitempty"`
	// Guarantees are the boolean and enum values the capability promises
	// (C-09).
	Guarantees []v1beta1.CapabilityGuarantee `json:"guarantees,omitempty"`
	// CaseSet names the conformance case set (C-09).
	CaseSet string `json:"caseSet,omitempty"`
	// CaseSetDigest pins the case set contents (C-10).
	CaseSetDigest string `json:"caseSetDigest,omitempty"`
}

// SelfReport is one conformance result a component declares about itself
// (C-10).
type SelfReport struct {
	Capability  string   `json:"capability"`
	Version     string   `json:"version"`
	FailedCases []string `json:"failedCases,omitempty"`
}

// Page is a page and its actions (C-22). A page declares where the shell shows
// it, who may see it, the items it displays with their source types (C-53), and
// the actions that write through the control plane. A read-only page states why
// and carries no action.
type Page struct {
	ID             string     `json:"id"`
	Title          string     `json:"title"`
	Location       string     `json:"location"`
	RequiredRole   string     `json:"requiredRole,omitempty"`
	ReadOnly       bool       `json:"readOnly,omitempty"`
	ReadOnlyReason string     `json:"readOnlyReason,omitempty"`
	Items          []PageItem `json:"items,omitempty"`
	Actions        []Action   `json:"actions,omitempty"`
	// InstanceActionProtocol is the optional APPSTORE-C-87 declaration of the
	// instance action routes. The loader keeps it apart from the artifact's
	// strict shape so a malformed declaration only closes the instance write
	// surface of one page (KOSD-C-18).
	InstanceActionProtocol *InstanceActionProtocol `json:"-"`
	// Contributor is the extension identifier that declared this page. Only
	// the owning contribution can make the APPSTORE-C-87 instance actions
	// ready, so another component cannot forge readiness through a same-named
	// page.
	Contributor string `json:"-"`
	// ContributorDigest is the package digest of the declaring component.
	ContributorDigest string `json:"-"`
	// Projection12 reports that this page uses the framework API 1.2 action
	// projection (KOSD-C-53): it declares an action role set, or its package
	// stops at 1.2 and later. The loader derives it from the declaration and the
	// artifact never carries it, so a page built for 1.1 keeps the earlier
	// projection.
	Projection12 bool `json:"-"`
}

// UnmarshalJSON reads a declared page and keeps the raw instanceActionProtocol
// value for readiness checking, so a shape problem is reported instead of
// failing the whole package (APPSTORE-C-87).
func (p *Page) UnmarshalJSON(content []byte) error {
	type pageAlias Page
	var alias pageAlias
	if err := json.Unmarshal(content, &alias); err != nil {
		return err
	}
	*p = Page(alias)
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(content, &fields); err != nil {
		return err
	}
	if raw, present := fields["instanceActionProtocol"]; present {
		p.InstanceActionProtocol = ParseInstanceActionProtocol(raw)
	}
	return nil
}

// MarshalJSON writes a page back with the protocol domain it carries, so a
// round-tripped declaration keeps its instance action declaration.
func (p Page) MarshalJSON() ([]byte, error) {
	type pageAlias Page
	fields := map[string]any{}
	encoded, err := json.Marshal(pageAlias(p))
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return nil, err
	}
	if p.InstanceActionProtocol != nil {
		fields["instanceActionProtocol"] = map[string]any{
			"version": p.InstanceActionProtocol.Version,
			"entries": p.InstanceActionProtocol.Entries,
		}
	}
	return json.Marshal(fields)
}

// Source types a page item declares (C-53): the shell renders every item by the
// type its source belongs to, and applies one freshness bound to all of them
// (C-13).
const (
	// PageSourceObject reads a cluster object or its projection.
	PageSourceObject = "object"
	// PageSourceComputed reads a value the control plane computes from objects.
	PageSourceComputed = "computed"
	// PageSourceMetric reads a resource metric inside its sampling window.
	PageSourceMetric = "metric"
	// PageSourceProbe reads the result of a probe performed at read time.
	PageSourceProbe = "probe"
	// PageSourceRead reads at read time; logs belong here.
	PageSourceRead = "read"
	// PageSourceLocal reads browser storage; it never enters a cluster
	// projection.
	PageSourceLocal = "local"
	// PageSourceDatabase reads control-plane database records.
	PageSourceDatabase = "database"
)

// pageSources is the source vocabulary C-53 fixes.
var pageSources = map[string]bool{
	PageSourceObject:   true,
	PageSourceComputed: true,
	PageSourceMetric:   true,
	PageSourceProbe:    true,
	PageSourceRead:     true,
	PageSourceLocal:    true,
	PageSourceDatabase: true,
}

// IsPageSource reports whether source is one of C-53's seven source types.
func IsPageSource(source string) bool { return pageSources[source] }

// PageItem is one display item a page promises (C-53): its label, the source
// type that judges it, and the input that source resolves. Object, computed,
// metric, probe, read and database items carry a reference the control plane
// resolves; a local item carries the browser storage key instead. Action names
// the page action that modifies the item; a read-only page declares none.
type PageItem struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	Source    string `json:"source"`
	Reference string `json:"reference,omitempty"`
	Store     string `json:"store,omitempty"`
	Action    string `json:"action,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// Action is one executable action of a page (C-22). It names the control-plane
// API write the shell offers; the browser submits it with its own session, so
// the shell never proxies a native resource write.
//
// The role admission is either the legacy single role or the exact set C-18
// adds, and the declaration keeps the two apart: an absent requiredRoles key
// leaves requiredRole in force, while a declared empty set admits nobody. The
// decoder records which keys the artifact carried so packing, loading and
// admission never read an empty set as a missing key (KOSD-C-18, ADR-057).
type Action struct {
	ID     string `json:"id"`
	Method string `json:"method"`
	Path   string `json:"path"`
	// RequiredRole narrows the action to exactly one role, for an entry C-59
	// gives a single role to; empty admits every role the page admits.
	RequiredRole string `json:"requiredRole,omitempty"`
	// RequiredRoles is the exact role set the action admits. A nil slice with
	// HasRequiredRoles false means the key is absent; an empty, not nil slice
	// admits no role at all (KOSD-C-18).
	RequiredRoles []string `json:"-"`
	// HasRequiredRoles reports that the artifact carried the requiredRoles key,
	// whatever its value, so an explicit null stays invalid instead of reading
	// as an absent key.
	HasRequiredRoles bool `json:"-"`
	// HasRequiredRole reports that the artifact carried the requiredRole key.
	// Declaring both keys is invalid even when the legacy one is empty.
	HasRequiredRole bool `json:"-"`
	// roleSetProblem explains a carried requiredRoles value that is not a role
	// array; loadPages rejects the page that holds it (KOSD-C-28).
	roleSetProblem string
}

// roleRank orders the three session roles; an unknown or empty role is
// unsigned and sees no page (C-59).
var roleRank = map[write.Role]int{
	write.RoleGuest:  0,
	write.RoleMember: 1,
	write.RoleOwner:  2,
}

// Allows reports whether a session role sees this page (C-59). An empty
// required role admits every signed-in role.
func (p Page) Allows(role write.Role) bool {
	session, isSignedIn := roleRank[role]
	if !isSignedIn {
		return false
	}
	required := write.RoleGuest
	if p.RequiredRole != "" {
		required = write.Role(p.RequiredRole)
	}
	minimum, known := roleRank[required]
	if !known {
		return false
	}
	return session >= minimum
}

// ActionRoles declares the exact role set an action admits, as requiredRoles
// does in an artifact (KOSD-C-18). Passing no role declares the empty set,
// which admits nobody; an action that leaves the key out keeps RequiredRoles
// nil.
func ActionRoles(roles ...write.Role) []string {
	declared := make([]string, 0, len(roles))
	for _, role := range roles {
		declared = append(declared, string(role))
	}
	return declared
}

// declaresRoles reports that the action carries the requiredRoles key. An
// explicit empty set counts, because C-18 keeps it apart from an absent key.
func (a Action) declaresRoles() bool {
	return a.HasRequiredRoles || a.RequiredRoles != nil
}

// MarshalJSON writes the action with the role keys the declaration carried, so
// a declared empty set stays an empty array instead of becoming a missing key
// (KOSD-C-18).
func (a Action) MarshalJSON() ([]byte, error) {
	type actionJSON struct {
		ID            string    `json:"id"`
		Method        string    `json:"method"`
		Path          string    `json:"path"`
		RequiredRole  *string   `json:"requiredRole,omitempty"`
		RequiredRoles *[]string `json:"requiredRoles,omitempty"`
	}
	encoded := actionJSON{ID: a.ID, Method: a.Method, Path: a.Path}
	if a.HasRequiredRole || a.RequiredRole != "" {
		role := a.RequiredRole
		encoded.RequiredRole = &role
	}
	if a.declaresRoles() {
		roles := a.RequiredRoles
		encoded.RequiredRoles = &roles
	}
	return json.Marshal(encoded)
}

// UnmarshalJSON reads the action in two halves. Values keep the semantics the
// earlier struct decoder gave them, so a later null leaves the string an
// earlier member assigned and a type error from an earlier member is not hidden
// by a later one. Key presence is judged on the raw members instead, because an
// explicit null is not an absent key: it still collides with the requiredRoles
// key (KOSD-C-18).
//
// A role value that is not a string, or a role array that is not one, is kept as
// a problem for loadPages instead of failing the whole package, so only the page
// that holds the action is rejected (KOSD-C-28).
func (a *Action) UnmarshalJSON(content []byte) error {
	fields, err := actionMembers(content)
	if err != nil {
		return err
	}
	var values actionValues
	valueErr := json.Unmarshal(content, &values)
	*a = Action{ID: values.ID, Method: values.Method, Path: values.Path, RequiredRole: values.RequiredRole}
	if _, present := fields["requiredRole"]; present {
		a.HasRequiredRole = true
	}
	if value, present := fields["requiredRoles"]; present {
		a.HasRequiredRoles = true
		a.RequiredRoles, a.roleSetProblem = readRequiredRoles(value)
	}
	if valueErr != nil {
		// A legacy role value that is not a string is reported beside a valid
		// role set as the two-key conflict, so only the page that holds it is
		// isolated instead of the package failing.
		var typeErr *json.UnmarshalTypeError
		if !errors.As(valueErr, &typeErr) || !strings.EqualFold(typeErr.Field, "requiredRole") ||
			!a.HasRequiredRoles {
			return valueErr
		}
	}
	return nil
}

// actionValues is the value half of an action. The declaration decoder used to
// be a struct, and an earlier artifact's values depend on how a struct decoder
// reads them: case-insensitive names assigned member by member in document
// order (KOSD-C-18).
type actionValues struct {
	ID           string `json:"id"`
	Method       string `json:"method"`
	Path         string `json:"path"`
	RequiredRole string `json:"requiredRole"`
}

// actionMembers reads the declared member names in document order and keeps the
// last value written for each field, so key presence is judged on the artifact
// rather than on the decoded value.
func actionMembers(content []byte) (map[string]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(content))
	opening, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := opening.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("json: cannot unmarshal %v into Go value of type extension.Action", opening)
	}
	fields := map[string]json.RawMessage{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		key, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("json: action field name is %v, not a string", token)
		}
		name, known := actionField(key)
		if !known {
			// Keep the decoder's wording so a mistyped action field reads the
			// same as before this type decoded itself.
			return nil, fmt.Errorf("json: unknown field %q", key)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		fields[name] = value
	}
	return fields, nil
}

// actionField maps one declared action key to its field name. The earlier
// decoder compared field names case-insensitively, so an old artifact that
// spells RequiredRole or Method differently still loads.
func actionField(key string) (string, bool) {
	names := []string{"id", "method", "path", "requiredRole", "requiredRoles"}
	for _, name := range names {
		if strings.EqualFold(key, name) {
			return name, true
		}
	}
	return "", false
}

// readRequiredRoles reads the declared role set and reports a value that is not
// one. The elements are checked against the three session roles and for repeats
// when the page is judged, so a programmatically built declaration gets the same
// answer as a parsed one (KOSD-C-18).
func readRequiredRoles(content []byte) ([]string, string) {
	if bytes.Equal(bytes.TrimSpace(content), []byte("null")) {
		return nil, "requiredRoles is null, not a role array"
	}
	var roles []string
	if err := json.Unmarshal(content, &roles); err != nil {
		return nil, "requiredRoles is not a role array"
	}
	return roles, ""
}

// isRoleSetMember reports whether role is one of the three names an exact role
// set accepts. The names are case-sensitive and no other value is a role.
func isRoleSetMember(role string) bool {
	switch write.Role(role) {
	case write.RoleOwner, write.RoleMember, write.RoleGuest:
		return true
	default:
		return false
	}
}

// roleSetProblems reports how a declared role set breaks KOSD-C-18: an element
// outside the three roles or a repeated element.
func roleSetProblems(roles []string) []string {
	var problems []string
	seen := map[string]bool{}
	for index, role := range roles {
		if !isRoleSetMember(role) {
			problems = append(problems, fmt.Sprintf("requiredRoles[%d] %q is not a session role", index, role))
			continue
		}
		if seen[role] {
			problems = append(problems, "requiredRoles declares "+role+" twice")
		}
		seen[role] = true
	}
	return problems
}

// checkActionRoles reports how one action's role declaration breaks KOSD-C-18.
// Both keys together, a value that is not a role array, an element outside the
// three roles and a repeat all make the action invalid, so the page is rejected
// rather than an action silently widening.
func checkActionRoles(action Action) []string {
	var problems []string
	if action.roleSetProblem != "" {
		problems = append(problems, action.roleSetProblem)
	}
	// A declaration built in Go names the legacy key by carrying a value, so the
	// two-key rule reads the value as well as the artifact's key record.
	if action.declaresRoles() && (action.HasRequiredRole || action.RequiredRole != "") {
		problems = append(problems, "requiredRole and requiredRoles are declared together")
	}
	if action.declaresRoles() && action.roleSetProblem == "" {
		problems = append(problems, roleSetProblems(action.RequiredRoles)...)
	}
	if !action.declaresRoles() && !isDeclaredRole(action.RequiredRole) {
		problems = append(problems, "requiredRole "+action.RequiredRole+" is not a session role")
	}
	return problems
}

// Allows reports whether a session role may submit this action (C-59,
// KOSD-C-18). A declared exact set admits only the roles it lists and the empty
// set admits none, so no role gets an entry the declaration did not give it. An
// absent set leaves the legacy single role in force, whose empty value admits
// every role the page admits.
func (a Action) Allows(role write.Role) bool {
	if a.declaresRoles() {
		return slices.Contains(a.RequiredRoles, string(role))
	}
	if a.RequiredRole == "" {
		return true
	}
	return a.RequiredRole == string(role)
}

// App is the window application declaration KOSD-C-73 fixes. It is an
// independent UI document, not a Page variant: the same extension may contribute
// both, and neither replaces the other (C-18).
type App struct {
	// ID identifies the application among the installed extensions.
	ID string `json:"id"`
	// Name is the application's display name.
	Name string `json:"name"`
	// Version is the UI document's version, which also addresses its assets.
	Version string `json:"version"`
	// Icon is taken from this package's UI assets or from the application's own
	// origin; no other source is loaded (KOSD-C-73).
	Icon string `json:"icon"`
	// Entry is the HTTPS address on an origin of its own.
	Entry string `json:"entry"`
	// Window carries the default and minimum sizes, the resize flag, the
	// instance mode and the state the window opens in.
	Window AppWindow `json:"window"`
	// Permissions is the declared subset of the fixed application permission
	// set; it may be empty but must be declared (KOSD-C-73).
	Permissions []string `json:"permissions"`
	// Backend is optional; its absence means the application is UI-only.
	Backend *AppBackend `json:"backend,omitempty"`
	// DeepLinks is optional; absent or empty means the application opens no
	// deep link.
	DeepLinks []string `json:"deepLinks,omitempty"`
}

// AppWindow is the window declaration of one application; sizes are pixels
// (KOSD-C-73).
type AppWindow struct {
	Width        float64 `json:"width"`
	Height       float64 `json:"height"`
	MinWidth     float64 `json:"minWidth"`
	MinHeight    float64 `json:"minHeight"`
	Resizable    bool    `json:"resizable"`
	Mode         string  `json:"mode"`
	DefaultState string  `json:"defaultState"`
}

// AppBackend is the optional backend an application declares (KOSD-C-73).
type AppBackend struct {
	Type   string `json:"type"`
	Health string `json:"health"`
}

// The fixed values KOSD-C-73 and DASH-C-74 give the window declaration.
const (
	// AppWindowSingle is the single-instance mode: a second open focuses the
	// existing window (DASH-C-74).
	AppWindowSingle = "single"
	// AppWindowMulti is the multi-instance mode: each deep link opens a window
	// with its own instance key (DASH-C-74).
	AppWindowMulti = "multi"

	// AppStateNormal opens the window at its default size.
	AppStateNormal = "normal"
	// AppStateMaximized opens the window maximized.
	AppStateMaximized = "maximized"
	// AppStateFullscreen opens the window fullscreen.
	AppStateFullscreen = "fullscreen"
)

// AppWindowModes are the instance modes DASH-C-74 fixes.
var AppWindowModes = []string{AppWindowSingle, AppWindowMulti}

// AppDefaultStates are the states DASH-C-74 lets the declaration open into.
var AppDefaultStates = []string{AppStateNormal, AppStateMaximized, AppStateFullscreen}

// AppPermissionNames is the fixed application permission set of KOSD-C-75, as
// its wire names. It aliases the list the catalogue definition validates
// against so the two declarations cannot accept different sets (KOSD-C-73).
var AppPermissionNames = app.PermissionNames

// Setting is an extension-contributed setting item (C-23).
type Setting struct {
	ID       string `json:"id"`
	Scope    string `json:"scope"`
	Writer   string `json:"writer"`
	Editable bool   `json:"editable,omitempty"`
	// Reason explains why the item cannot be modified; it is a declaration
	// input, because the writer kind alone cannot explain an item the runtime
	// kernel neither reads nor writes. An empty reason leaves the derived one.
	Reason string `json:"reason,omitempty"`
}

// CatalogueSource is an application catalogue source (C-24): the entries it
// offers and how it keeps them current.
type CatalogueSource struct {
	ID      string           `json:"id"`
	Sync    string           `json:"sync,omitempty"`
	Entries []CatalogueEntry `json:"entries,omitempty"`
}

// CatalogueEntry is one installable offer of a catalogue source (C-24). The
// definition is what installing the entry writes; Display is what the catalogue
// shows for it. A malformed definition is not a declaration mistake: the entry
// stays visible and reports why it cannot be installed.
type CatalogueEntry struct {
	ID         string                            `json:"id"`
	Display    CatalogueDisplay                  `json:"display"`
	Definition v1beta1.ApplicationDefinitionSpec `json:"definition"`
}

// CatalogueDisplay is the display information of one catalogue entry (C-24).
type CatalogueDisplay struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Icon        string `json:"icon,omitempty"`
}

// DiscoveryAdapter is a discovery adapter contribution (C-25).
type DiscoveryAdapter struct {
	ID     string      `json:"id"`
	Covers []GroupKind `json:"covers,omitempty"`
	// Scope limits the objects the adapter reports.
	Scope DiscoveryScope `json:"scope,omitempty"`
	// Collector is the collection identity the adapter writes device facts as.
	Collector string `json:"collector,omitempty"`
	// Fields is the reported field set, as dotted paths inside each object.
	Fields []string `json:"fields,omitempty"`
}

// DiscoveryScope is the reach of one discovery adapter (C-25): an empty
// namespace list means every namespace, and an empty selector matches every
// object of a covered class.
type DiscoveryScope struct {
	Namespaces    []string `json:"namespaces,omitempty"`
	LabelSelector string   `json:"labelSelector,omitempty"`
}

// DiagnosticAdapter is a diagnostic adapter contribution (C-26). It names what
// it observes, where its evidence segment sits and what source its evidence
// carries.
type DiagnosticAdapter struct {
	ID     string      `json:"id"`
	Covers []GroupKind `json:"covers,omitempty"`
	// Components lists the extension components the adapter reports on; each
	// covered component contributes a segment of its own state.
	Components []string `json:"components,omitempty"`
	// Segment is the reference-chain link the evidence is inserted at; empty
	// means the dependency segment.
	Segment string `json:"segment,omitempty"`
	// Source is the data source every evidence entry names; empty means the
	// adapter identifier.
	Source string `json:"source,omitempty"`
}

// DiagnosticSegments returns the reference-chain links a diagnostic adapter may
// target (C-26). The dependency segment is the default.
func DiagnosticSegments() []string {
	return append([]string(nil), diagnosticSegments...)
}

// diagnosticSegments is the closed set of chain links an adapter may name.
var diagnosticSegments = []string{
	"application", "endpoint", "route", "backend", "workload", "node", "extension",
}

// PreferenceSchema is the preference key set an extension declares (C-27).
type PreferenceSchema struct {
	ID   string   `json:"id"`
	Keys []string `json:"keys"`
}

// Dependencies are the capability and component edges gating activation
// (C-18, C-28). Framework-version edges are declared in the declaration but not
// judged here.
type Dependencies struct {
	Capabilities []CapabilityRequirement `json:"capabilities,omitempty"`
	Components   []ComponentRequirement  `json:"components,omitempty"`
}

// CapabilityRequirement is one capability edge; an empty Versions admits every
// version.
type CapabilityRequirement struct {
	Name     string `json:"name"`
	Versions string `json:"versions,omitempty"`
}

// ComponentRequirement is one component edge; an empty Versions admits every
// version.
type ComponentRequirement struct {
	Identifier string `json:"identifier"`
	Versions   string `json:"versions,omitempty"`
}

// ClassProblem names one contribution class that failed to load and why
// (C-28).
type ClassProblem struct {
	Class string
	Items []string
}

// Loaded is the activatable part of a declaration. Entries that failed
// validation are absent; Problems names each failed class.
type Loaded struct {
	Identifier       string
	Version          string
	FrameworkVersion string
	APIGroup         string
	Contributions    Contributions
	Dependencies     Dependencies
	Permissions      []Permission
	Configuration    Configuration
	Retention        []Retention
	Problems         []ClassProblem
	// UsesRequiredRoles reports that an action of the declaration carries the
	// requiredRoles key, whatever the page turned out to be worth. The framework
	// version gate reads it even when the page itself is rejected, because the
	// version floor belongs to the artifact (KOSD-C-16).
	UsesRequiredRoles bool
	// UsesSharedClassDelete reports that a controller runtime carried the
	// sharedClassDelete key, even when its value is invalid (KOSD-C-16).
	UsesSharedClassDelete bool
	// UsesMatchTargetUID reports that a reference enabled UID matching
	// (KOSD-C-16).
	UsesMatchTargetUID bool
}

// Marshal encodes a declaration as the artifact a package carries.
func Marshal(declaration Declaration) ([]byte, error) {
	encoded, err := json.Marshal(declaration)
	if err != nil {
		return nil, fmt.Errorf("encode declaration: %w", err)
	}
	return append(encoded, '\n'), nil
}

// Parse reads a declaration document, which is the package's manifest.json.
// Unknown fields are rejected, so a mistyped declaration is reported instead of
// silently dropped. The App block is required by fields, not only by value,
// because a zero number or a false flag is not a missing declaration
// (KOSD-C-73).
func Parse(content []byte) (Declaration, error) {
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.DisallowUnknownFields()
	declaration := Declaration{}
	if err := decoder.Decode(&declaration); err != nil {
		// A type error inside one App entry is that entry's declaration
		// failure: the package stays refused, but the other classes and the
		// valid App entries still load and an upgrade keeps its active version
		// (KOSD-C-73:18, :19). Every other decode error stays a declaration
		// error.
		if declaration, problems, ok := decodeAppFieldTypes(content); ok {
			return Declaration{}, fmt.Errorf("read declaration: %w", &appFieldError{
				problems:    problems,
				declaration: declaration,
			})
		}
		return Declaration{}, fmt.Errorf("read declaration: %w", err)
	}
	if problems := checkAppFields(content, nil); len(problems) > 0 {
		return Declaration{}, fmt.Errorf("read declaration: %w", &appFieldError{
			problems:    problems,
			declaration: declaration,
		})
	}
	return declaration, nil
}

// decodeAppFieldTypes extracts the App entries whose JSON values have the
// wrong type while keeping every other class strictly decoded. It reports false
// when the document cannot be explained by App-local type errors alone, so
// package validation stays as strict as the typed decoder made it.
func decodeAppFieldTypes(content []byte) (Declaration, []appFieldProblem, bool) {
	var document map[string]json.RawMessage
	if err := json.Unmarshal(content, &document); err != nil {
		return Declaration{}, nil, false
	}
	var contributions map[string]json.RawMessage
	rawContributions, present := document["contributions"]
	if !present {
		return Declaration{}, nil, false
	}
	if err := json.Unmarshal(rawContributions, &contributions); err != nil {
		return Declaration{}, nil, false
	}
	rawApps, present := contributions["apps"]
	if !present {
		return Declaration{}, nil, false
	}
	var entries []json.RawMessage
	var apps []App
	var problems []appFieldProblem
	if err := json.Unmarshal(rawApps, &entries); err != nil {
		var typeErr *json.UnmarshalTypeError
		if !errors.As(err, &typeErr) {
			return Declaration{}, nil, false
		}
		problems = append(problems, appFieldProblem{
			index:   -1,
			message: fmt.Sprintf("contributions.apps has the wrong type (KOSD-C-73): %v", err),
		})
	} else {
		apps = make([]App, 0, len(entries))
		for index, entry := range entries {
			var app App
			appDecoder := json.NewDecoder(bytes.NewReader(entry))
			appDecoder.DisallowUnknownFields()
			if err := appDecoder.Decode(&app); err != nil {
				var typeErr *json.UnmarshalTypeError
				if !errors.As(err, &typeErr) {
					return Declaration{}, nil, false
				}
				field := fmt.Sprintf("contributions.apps[%d]", index)
				if typeErr.Field != "" {
					field += "." + typeErr.Field
				}
				problems = append(problems, appFieldProblem{
					index:   index,
					message: fmt.Sprintf("%s has the wrong type (KOSD-C-73): %v", field, err),
				})
				apps = append(apps, App{})
				continue
			}
			apps = append(apps, app)
		}
	}
	if len(problems) == 0 {
		return Declaration{}, nil, false
	}
	// Decode every other class strictly with the App entries removed, so an
	// unknown field or a type error outside `apps` still fails the package.
	delete(contributions, "apps")
	encodedContributions, err := json.Marshal(contributions)
	if err != nil {
		return Declaration{}, nil, false
	}
	document["contributions"] = encodedContributions
	encoded, err := json.Marshal(document)
	if err != nil {
		return Declaration{}, nil, false
	}
	rest := json.NewDecoder(bytes.NewReader(encoded))
	rest.DisallowUnknownFields()
	declaration := Declaration{}
	if err := rest.Decode(&declaration); err != nil {
		return Declaration{}, nil, false
	}
	declaration.Contributions.Apps = apps
	// A type-refused entry already names its own field, so the required-field
	// scan skips it instead of reporting the same entry twice.
	typed := make(map[int]bool, len(problems))
	for _, problem := range problems {
		typed[problem.index] = true
	}
	problems = append(problems, checkAppFields(content, typed)...)
	return declaration, problems, true
}

// errAppFields marks an App declaration that omits a required field. The
// package validation still rejects it, but the install pipeline can route it to
// the App class failure instead of rejecting the whole declaration (KOSD-C-73).
var errAppFields = errors.New("App declaration omits a required field")

// appFieldError carries the parsed declaration beside the missing-field
// problem, so a first install can still load the package's other classes while
// an upgrade keeps the previously served version (KOSD-C-73:18, :19).
type appFieldError struct {
	problems    []appFieldProblem
	declaration Declaration
	digest      string
	assets      []Asset
}

// appFieldProblem locates one App entry that omitted a required field.
type appFieldProblem struct {
	index   int
	message string
}

// Error renders the missing-field problems.
func (e *appFieldError) Error() string {
	messages := make([]string, 0, len(e.problems))
	for _, problem := range e.problems {
		messages = append(messages, problem.message)
	}
	return strings.Join(messages, "; ")
}

// Unwrap reports the App field category.
func (e *appFieldError) Unwrap() error {
	return errAppFields
}

// loaded projects the declaration without the invalid App entries and records
// the missing-field problems in the App class (KOSD-C-73:18).
func (e *appFieldError) loaded() (Loaded, error) {
	declaration := e.declaration
	invalid := map[int]bool{}
	items := make([]string, 0, len(e.problems))
	for _, problem := range e.problems {
		invalid[problem.index] = true
		items = append(items, problem.message)
	}
	apps := make([]App, 0, len(declaration.Contributions.Apps))
	for index, app := range declaration.Contributions.Apps {
		if invalid[index] {
			continue
		}
		apps = append(apps, app)
	}
	declaration.Contributions.Apps = apps
	loaded, err := declaration.Load()
	if err != nil {
		return Loaded{}, err
	}
	loaded.Problems = append(loaded.Problems, ClassProblem{Class: ClassApps, Items: items})
	return loaded, nil
}

// appFields is the App declaration's required field set (KOSD-C-73).
var appFields = []string{"id", "name", "version", "icon", "entry", "window", "permissions"}

// appWindowFields is the window declaration's required field set (KOSD-C-73).
var appWindowFields = []string{"width", "height", "minWidth", "minHeight", "resizable", "mode", "defaultState"}

// checkAppFields reports every App entry that omits a required field. A
// required field with a null value is present: KOSD-C-73 lets permissions be
// empty, and a null size is judged invalid by the class loader. Each raw entry
// is judged on its own, so one non-object entry neither aborts the scan nor
// hides another entry's missing field; skip names entries a type check already
// reported.
func checkAppFields(content []byte, skip map[int]bool) []appFieldProblem {
	var raw struct {
		Contributions struct {
			Apps []json.RawMessage `json:"apps"`
		} `json:"contributions"`
	}
	if err := json.Unmarshal(content, &raw); err != nil {
		// The typed decode already reported an invalid document.
		return nil
	}
	var problems []appFieldProblem
	for index, entry := range raw.Contributions.Apps {
		if skip[index] {
			continue
		}
		var app map[string]json.RawMessage
		if err := json.Unmarshal(entry, &app); err != nil || app == nil {
			problems = append(problems, appFieldProblem{
				index:   index,
				message: fmt.Sprintf("contributions.apps[%d] must be a JSON object (KOSD-C-73)", index),
			})
			continue
		}
		for _, field := range appFields {
			if _, present := app[field]; !present {
				problems = append(problems, appFieldProblem{
					index:   index,
					message: fmt.Sprintf("contributions.apps[%d] has no %s (KOSD-C-73)", index, field),
				})
			}
		}
		var window map[string]json.RawMessage
		if err := json.Unmarshal(app["window"], &window); err != nil {
			continue
		}
		for _, field := range appWindowFields {
			if _, present := window[field]; !present {
				problems = append(problems, appFieldProblem{
					index:   index,
					message: fmt.Sprintf("contributions.apps[%d].window has no %s (KOSD-C-73)", index, field),
				})
			}
		}
	}
	return problems
}

// Load validates a declaration class by class (C-28). A declaration-level
// failure rejects the package; a class failure leaves the other classes
// loadable.
func (d Declaration) Load() (Loaded, error) {
	if strings.TrimSpace(d.Identifier) == "" || strings.TrimSpace(d.Identifier) != d.Identifier {
		return Loaded{}, errors.New("declaration names no identifier")
	}
	if strings.TrimSpace(d.Version) == "" || strings.TrimSpace(d.Version) != d.Version {
		return Loaded{}, errors.New("declaration names no version")
	}
	apiGroup := strings.TrimSpace(d.APIGroup)
	if apiGroup != d.APIGroup {
		return Loaded{}, errors.New("declaration apiGroup must not carry whitespace")
	}
	if apiGroup != "" {
		if problems := validation.IsDNS1123Subdomain(apiGroup); len(problems) > 0 {
			return Loaded{}, fmt.Errorf("apiGroup %q is not a DNS subdomain: %s", apiGroup, problems[0])
		}
		if apiGroup == api.Group {
			return Loaded{}, fmt.Errorf("apiGroup %s is the kernel group", apiGroup)
		}
	}
	dependencies, err := d.Dependencies.load()
	if err != nil {
		return Loaded{}, err
	}
	contributions, problems := d.Contributions.load(d.Identifier, apiGroup, d.Permissions)
	// A page that uses the exact role set or a package that stops at 1.2 and
	// later reads the API 1.2 action projection; a package that still runs on
	// 1.1 keeps the earlier one (KOSD-C-18, KOSD-C-53).
	projection12 := pageActionProjection(d.FrameworkVersion)
	for index := range contributions.Pages {
		contributions.Pages[index].Projection12 = projection12 || declaresRoleSet(contributions.Pages[index])
	}
	return Loaded{
		Identifier:            d.Identifier,
		Version:               d.Version,
		FrameworkVersion:      strings.TrimSpace(d.FrameworkVersion),
		APIGroup:              apiGroup,
		Contributions:         contributions,
		Dependencies:          dependencies,
		Permissions:           append([]Permission(nil), d.Permissions...),
		Configuration:         d.Configuration,
		Retention:             append([]Retention(nil), d.Retention...),
		Problems:              problems,
		UsesRequiredRoles:     usesRequiredRoles(d.Contributions.Pages),
		UsesSharedClassDelete: d.usesSharedClassDelete(),
		UsesMatchTargetUID:    d.usesMatchTargetUID(),
	}, nil
}

// usesSharedClassDelete reports that any controller runtime carried the
// sharedClassDelete key, including a present invalid value (KOSD-C-16).
func (d Declaration) usesSharedClassDelete() bool {
	for _, controller := range d.Contributions.Controllers {
		if controller.Runtime == nil {
			continue
		}
		if controller.Runtime.HasSharedClassDelete || len(controller.Runtime.SharedClassDelete) > 0 {
			return true
		}
	}
	return false
}

// usesMatchTargetUID reports that any declared reference enabled UID matching
// (KOSD-C-16).
func (d Declaration) usesMatchTargetUID() bool {
	for _, class := range d.Contributions.ObjectClasses {
		for _, declaration := range class.References {
			if declaration.MatchTargetUID {
				return true
			}
		}
	}
	return false
}

// declaresRoleSet reports that one page carries the exact role set, so its
// projection follows the API 1.2 rules whatever the package targets.
func declaresRoleSet(page Page) bool {
	for _, action := range page.Actions {
		if action.declaresRoles() {
			return true
		}
	}
	return false
}

// usesRequiredRoles reports that any action of the declaration carries the
// requiredRoles key, including one a page was rejected for (KOSD-C-16).
func usesRequiredRoles(pages []Page) bool {
	for _, page := range pages {
		if declaresRoleSet(page) {
			return true
		}
	}
	return false
}

// load validates every contribution class independently (C-28).
func (c Contributions) load(identifier, apiGroup string, permissions []Permission) (Contributions, []ClassProblem) {
	loaded := Contributions{}
	var problems []ClassProblem

	objectClasses, classProblems := c.loadObjectClasses(apiGroup)
	loaded.ObjectClasses = objectClasses
	problems = appendProblem(problems, ClassObjectClasses, classProblems)

	controllers, controllerProblems := c.loadControllers(objectClasses, permissions)
	loaded.Controllers = controllers
	problems = appendProblem(problems, ClassControllers, controllerProblems)

	capabilities, capabilityProblems := c.loadCapabilities(identifier)
	loaded.Capabilities = CapabilityContributions{
		Items:          capabilities,
		StorageClasses: append([]string(nil), c.Capabilities.StorageClasses...),
		SelfReported:   append([]SelfReport(nil), c.Capabilities.SelfReported...),
	}
	problems = appendProblem(problems, ClassCapabilities, capabilityProblems)

	pages, pageProblems := loadPages(c.Pages)
	loaded.Pages = pages
	problems = appendProblem(problems, ClassPages, pageProblems)

	settings, settingProblems := loadSettings(c.Settings)
	loaded.Settings = settings
	problems = appendProblem(problems, ClassSettings, settingProblems)

	sources, sourceProblems := loadCatalogueSources(c.CatalogueSources)
	loaded.CatalogueSources = sources
	problems = appendProblem(problems, ClassCatalogueSources, sourceProblems)

	discovery, discoveryProblems := loadDiscoveryAdapters(c.DiscoveryAdapters)
	loaded.DiscoveryAdapters = discovery
	problems = appendProblem(problems, ClassDiscoveryAdapters, discoveryProblems)

	diagnostics, diagnosticProblems := loadDiagnosticAdapters(c.DiagnosticAdapters)
	loaded.DiagnosticAdapters = diagnostics
	problems = appendProblem(problems, ClassDiagnosticAdapters, diagnosticProblems)

	preferences, preferenceProblems := loadPreferences(c.Preferences)
	loaded.Preferences = preferences
	problems = appendProblem(problems, ClassPreferences, preferenceProblems)

	apps, appProblems := loadApps(c.Apps)
	loaded.Apps = apps
	problems = appendProblem(problems, ClassApps, appProblems)

	return loaded, problems
}

// appendProblem records a class only when it has items.
func appendProblem(problems []ClassProblem, class string, items []string) []ClassProblem {
	if len(items) == 0 {
		return problems
	}
	return append(problems, ClassProblem{Class: class, Items: items})
}

// where prefixes every item of one entry with its position.
func where(prefix string, items []string) []string {
	located := make([]string, 0, len(items))
	for _, item := range items {
		located = append(located, prefix+": "+item)
	}
	return located
}

// loadObjectClasses validates the object class declarations (C-19).
func (c Contributions) loadObjectClasses(apiGroup string) ([]ObjectClass, []string) {
	kept := make([]ObjectClass, 0, len(c.ObjectClasses))
	problems := []string{}
	seen := map[GroupKind]bool{}
	for index, entry := range c.ObjectClasses {
		entryProblems := checkObjectClass(entry, apiGroup)
		key := entry.GroupKind()
		if seen[key] {
			entryProblems = append(entryProblems, "class "+key.String()+" is declared twice")
		}
		seen[key] = true
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("objectClasses[%d]", index), entryProblems)...)
			continue
		}
		kept = append(kept, entry)
	}
	return kept, problems
}

// checkObjectClass reports the rules C-19 puts on one class: it belongs to the
// extension's own API group and never to the kernel group or a kernel kind.
func checkObjectClass(entry ObjectClass, apiGroup string) []string {
	var problems []string
	switch {
	case entry.Group == "":
		problems = append(problems, "group is required")
	case entry.Group == api.Group:
		problems = append(problems, "group "+api.Group+" is the kernel group")
	case apiGroup == "":
		problems = append(problems, "class group "+entry.Group+" needs the declaration's apiGroup")
	case entry.Group != apiGroup:
		problems = append(problems, "group "+entry.Group+" must equal the declaration's apiGroup "+apiGroup)
	}
	if entry.Kind == "" {
		problems = append(problems, "kind is required")
	} else if _, isKernel := api.ScopeOf(entry.Kind); isKernel {
		problems = append(problems, "kind "+entry.Kind+" is a kernel kind")
	}
	switch {
	case entry.Resource == "":
		problems = append(problems, "resource is required")
	case len(validation.IsDNS1123Label(entry.Resource)) > 0:
		problems = append(problems, "resource "+entry.Resource+" is not a lowercase plural name")
	}
	if len(entry.Versions) == 0 {
		problems = append(problems, "at least one version is required")
	}
	seen := map[string]bool{}
	for _, version := range entry.Versions {
		switch {
		case strings.TrimSpace(version) == "" || strings.TrimSpace(version) != version:
			problems = append(problems, "version entries must be non-empty")
		case seen[version]:
			problems = append(problems, "version "+version+" is listed twice")
		}
		seen[version] = true
	}
	paths := map[string]bool{}
	for _, declaration := range entry.References {
		problem := checkReference(declaration)
		if problem != "" {
			problems = append(problems, problem)
			continue
		}
		if paths[declaration.Path] {
			problems = append(problems, "reference path "+declaration.Path+" is declared twice")
		}
		paths[declaration.Path] = true
	}
	return problems
}

// Reference is one declarative reference an object class carries (C-98): the
// field path inside objects of the class and the referenced object class.
type Reference struct {
	// Path is the dotted spec path the reference value lives at.
	Path string `json:"path"`
	// Group and Kind name the referenced object class. An entry that names
	// neither comes from the path-only form earlier packages shipped, and its
	// referenced class is read from each value.
	Group string `json:"group"`
	Kind  string `json:"kind"`
	// MatchTargetUID enables UID matching for this path (KOSD-C-98). A stored
	// reference without a UID still blocks by its name key.
	MatchTargetUID bool `json:"matchTargetUID,omitempty"`
}

// UnmarshalJSON reads both declaration forms: the object form this kernel
// declares today, and the path-only string form already-published packages
// carry. Decoding the older form keeps an installed desktop class served across
// the kernel upgrade (C-18, C-19).
func (r *Reference) UnmarshalJSON(data []byte) error {
	var path string
	if err := json.Unmarshal(data, &path); err == nil {
		*r = Reference{Path: path}
		return nil
	}
	type plain Reference
	var parsed plain
	if err := json.Unmarshal(data, &parsed); err != nil {
		return err
	}
	*r = Reference(parsed)
	return nil
}

// checkReference reports a reference declaration the kernel could not follow.
func checkReference(entry Reference) string {
	if problem := checkReferencePath(entry.Path); problem != "" {
		return problem
	}
	if entry.Group == "" && entry.Kind == "" {
		// The path-only form earlier packages ship: the referenced class is read
		// from each value.
		return ""
	}
	if entry.Group == "" || entry.Kind == "" {
		return "reference " + entry.Path + " must name both the referenced object's group and kind, or neither"
	}
	if problems := validation.IsDNS1123Subdomain(entry.Group); len(problems) > 0 {
		return "reference " + entry.Path + " names an invalid group: " + problems[0]
	}
	if !reference.IsKind(entry.Kind) {
		return "reference " + entry.Path + " names an invalid kind " + entry.Kind
	}
	return ""
}

// checkReferencePath reports a reference path that is not a dotted spec path
// (C-19). The kernel follows only these declared locations.
func checkReferencePath(path string) string {
	if strings.TrimSpace(path) != path || path == "" {
		return "reference paths must be non-empty and carry no surrounding whitespace"
	}
	segments := strings.Split(path, ".")
	if len(segments) < 2 || segments[0] != "spec" {
		return "reference path " + path + " must start with spec."
	}
	for _, segment := range segments {
		if segment == "" {
			return "reference path " + path + " has an empty segment"
		}
		if !reference.IsIdentifier(segment) {
			return "reference path " + path + " must name plain object fields; segment " + segment + " cannot be read"
		}
		if strings.ContainsAny(segment, "[]") || isNumericSegment(segment) {
			// The reader walks object fields only; an indexed path would pass
			// validation and never resolve, silently disabling C-19.
			return "reference path " + path + " must name object fields only; index segments are not followed"
		}
	}
	return ""
}

// isNumericSegment reports whether a path segment is a bare array index. The
// reader cannot walk a list by index, so such a segment is a declaration error.
func isNumericSegment(segment string) bool {
	for _, character := range segment {
		if character < '0' || character > '9' {
			return false
		}
	}
	return segment != ""
}

// loadControllers validates controller declarations and their scope (C-20).
func (c Contributions) loadControllers(objectClasses []ObjectClass, permissions []Permission) ([]Controller, []string) {
	declared := map[GroupKind]bool{}
	for _, class := range objectClasses {
		declared[class.GroupKind()] = true
	}
	readScope := map[GroupKind]bool{}
	for _, permission := range permissions {
		for _, class := range permission.ReadScope.Kinds {
			readScope[class] = true
		}
	}
	served := map[GroupKind]bool{}
	ids := map[string]bool{}
	kept := make([]Controller, 0, len(c.Controllers))
	problems := []string{}
	for index, entry := range c.Controllers {
		entryProblems := checkController(entry, declared, served, readScope)
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "controller "+entry.ID+" is declared twice")
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("controllers[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		for _, managed := range entry.Manages {
			served[managed] = true
		}
		kept = append(kept, entry)
	}
	return kept, problems
}

// checkController reports the rules C-20 puts on one controller.
func checkController(entry Controller, declared, served, readScope map[GroupKind]bool) []string {
	var problems []string
	if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
		problems = append(problems, "id is required")
	}
	for _, managed := range entry.Manages {
		switch {
		case managed.Kind == "":
			problems = append(problems, "managed class names no kind")
		case managed == coreEventClass:
			problems = append(problems, "core Event cannot be managed")
		case !declared[managed]:
			problems = append(problems, "manages undeclared class "+managed.String())
		case served[managed]:
			problems = append(problems, "class "+managed.String()+" is already managed by another controller")
		}
	}
	for _, observed := range entry.Observes {
		switch {
		case observed.Kind == "":
			problems = append(problems, "observed class names no kind")
		case observed == coreEventClass:
			if !readScope[observed] {
				problems = append(problems, "observed core Event requires a read scope with the exact class "+observed.String())
			}
		case observed.Group == api.Group:
			if _, kernel := api.ScopeOf(observed.Kind); !kernel {
				problems = append(problems, "observed kernel group has no kernel kind "+observed.String())
			}
		case observed.Group == "":
			problems = append(problems, "observed class has no group "+observed.String())
		case declared[observed]:
			if _, kernel := api.ScopeOf(observed.Kind); kernel {
				problems = append(problems, "observed kernel class must use the kernel group "+observed.String())
			}
		default:
			problems = append(problems, "observed class "+observed.String()+" is not declared by this extension")
		}
	}
	for _, group := range entry.Scope.Groups {
		if strings.TrimSpace(group) == "" {
			problems = append(problems, "scope names an empty group")
		}
	}
	for _, kind := range entry.Scope.Kinds {
		if kind.Kind == "" {
			problems = append(problems, "scope names a downstream kind without a kind")
		}
	}
	for _, namespace := range entry.Scope.Namespaces {
		if strings.TrimSpace(namespace) == "" {
			problems = append(problems, "scope names an empty namespace")
		}
	}
	if entry.Runtime != nil {
		switch {
		case strings.TrimSpace(entry.Runtime.Image) == "":
			problems = append(problems, "runtime names no image")
		case !digestPinnedImage.MatchString(entry.Runtime.Image):
			problems = append(problems, "runtime image is not pinned by digest")
		}
	}
	return problems
}

// coreEventClass is the one core v1 observation special case (KOSD-C-78): it is
// not a kernel object class, cannot be managed, and must be matched exactly.
var coreEventClass = GroupKind{Group: "", Kind: "Event"}

// loadCapabilities validates capability declarations. A new capability carries
// the extension identifier as a prefix; a kernel baseline name is contributed
// as it is, because the baseline belongs to no extension (C-09, C-21).
func (c Contributions) loadCapabilities(identifier string) ([]Capability, []string) {
	prefix := identifier + "/"
	seen := map[string]bool{}
	kept := make([]Capability, 0, len(c.Capabilities.Items))
	problems := []string{}
	for index, entry := range c.Capabilities.Items {
		var entryProblems []string
		switch {
		case strings.TrimSpace(entry.Name) == "" || strings.TrimSpace(entry.Name) != entry.Name:
			entryProblems = append(entryProblems, "name is required")
		case !strings.HasPrefix(entry.Name, prefix) && !isBaselineCapability(entry.Name):
			entryProblems = append(entryProblems, "name must be prefixed with "+prefix+" or be a kernel baseline capability")
		}
		if entry.Version == "" {
			entryProblems = append(entryProblems, "version is required")
		}
		key := entry.Name + "@" + entry.Version
		if seen[key] {
			entryProblems = append(entryProblems, "capability "+entry.Name+"@"+entry.Version+" is declared twice")
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("capabilities[%d]", index), entryProblems)...)
			seen[key] = true
			continue
		}
		seen[key] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// loadPages validates page, item and action declarations (C-22, C-53).
func loadPages(entries []Page) ([]Page, []string) {
	ids := map[string]bool{}
	kept := make([]Page, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		var entryProblems []string
		if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
			entryProblems = append(entryProblems, "id is required")
		}
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "page "+entry.ID+" is declared twice")
		}
		if strings.TrimSpace(entry.Title) == "" {
			entryProblems = append(entryProblems, "title is required")
		}
		if strings.TrimSpace(entry.Location) == "" || strings.TrimSpace(entry.Location) != entry.Location {
			entryProblems = append(entryProblems, "location is required")
		}
		if entry.RequiredRole != "" {
			if _, known := roleRank[write.Role(entry.RequiredRole)]; !known {
				entryProblems = append(entryProblems, "required role "+entry.RequiredRole+" is not a session role")
			}
		}
		switch {
		case entry.ReadOnly && strings.TrimSpace(entry.ReadOnlyReason) == "":
			entryProblems = append(entryProblems, "a read-only page must state why")
		case !entry.ReadOnly && entry.ReadOnlyReason != "":
			entryProblems = append(entryProblems, "readOnlyReason requires readOnly")
		}
		if entry.ReadOnly && len(entry.Actions) > 0 {
			entryProblems = append(entryProblems, "a read-only page declares no action")
		}
		if len(entry.Items) == 0 {
			entryProblems = append(entryProblems, "at least one item is required")
		}
		actionIDs := map[string]bool{}
		for actionIndex, action := range entry.Actions {
			var actionProblems []string
			if strings.TrimSpace(action.ID) == "" {
				actionProblems = append(actionProblems, "id is required")
			}
			if actionIDs[action.ID] {
				actionProblems = append(actionProblems, "action "+action.ID+" is declared twice")
			}
			actionIDs[action.ID] = true
			if !isWriteMethod(action.Method) {
				actionProblems = append(actionProblems, "method "+action.Method+" is not a control-plane write method")
			}
			if !isControlPlanePath(action.Path) {
				actionProblems = append(actionProblems, "path "+action.Path+" is not a control-plane API path")
			}
			actionProblems = append(actionProblems, checkActionRoles(action)...)
			entryProblems = append(entryProblems, where(fmt.Sprintf("actions[%d]", actionIndex), actionProblems)...)
		}
		itemIDs := map[string]bool{}
		for itemIndex, item := range entry.Items {
			var itemProblems []string
			if strings.TrimSpace(item.ID) == "" || strings.TrimSpace(item.ID) != item.ID {
				itemProblems = append(itemProblems, "id is required")
			}
			if itemIDs[item.ID] {
				itemProblems = append(itemProblems, "item "+item.ID+" is declared twice")
			}
			itemIDs[item.ID] = true
			if strings.TrimSpace(item.Label) == "" {
				itemProblems = append(itemProblems, "label is required")
			}
			if !IsPageSource(item.Source) {
				itemProblems = append(itemProblems, "source "+item.Source+" is not a page source type")
			}
			itemProblems = append(itemProblems, checkItemReference(item)...)
			if entry.ReadOnly {
				if item.Action != "" {
					itemProblems = append(itemProblems, "a read-only page item has no modification entry")
				}
			} else {
				switch {
				case item.Action != "" && item.Reason != "":
					itemProblems = append(itemProblems, "an item with a modification entry must not declare a reason")
				case item.Action == "" && strings.TrimSpace(item.Reason) == "":
					itemProblems = append(itemProblems, "a writable page item needs a modification entry or a reason")
				case strings.TrimSpace(item.Reason) != item.Reason:
					itemProblems = append(itemProblems, "reason must not carry surrounding whitespace")
				}
				if item.Action != "" && !actionIDs[item.Action] {
					itemProblems = append(itemProblems, "item action "+item.Action+" is not a declared action")
				}
			}
			entryProblems = append(entryProblems, where(fmt.Sprintf("items[%d]", itemIndex), itemProblems)...)
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("pages[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// checkItemReference reports how one item's declared source names its input:
// a local item holds a browser storage key and no control-plane reference, and
// every server source holds a reference and no browser key.
func checkItemReference(item PageItem) []string {
	var problems []string
	switch item.Source {
	case PageSourceLocal:
		if strings.TrimSpace(item.Store) == "" {
			problems = append(problems, "a local item needs the browser storage key")
		}
		if item.Reference != "" {
			problems = append(problems, "a local item has no control-plane reference")
		}
	default:
		if strings.TrimSpace(item.Reference) == "" {
			problems = append(problems, "a server item needs a reference")
		}
		if item.Store != "" {
			problems = append(problems, "only a local item names browser storage")
		}
	}
	return problems
}

// isWriteMethod reports whether method is one of the write verbs a control-plane
// action may use (C-22).
func isWriteMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

// isDeclaredRole reports whether value is one of C-59's session roles; empty
// leaves the action open to every role the page admits.
func isDeclaredRole(value string) bool {
	switch write.Role(value) {
	case "", write.RoleOwner, write.RoleMember, write.RoleGuest:
		return true
	default:
		return false
	}
}

// isControlPlanePath reports whether path addresses the control-plane API
// itself. An action can never name an external URL or a bare native resource
// path, so the page cannot smuggle a proxy for native writes (F9).
func isControlPlanePath(raw string) bool {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "" || parsed.Host != "" || parsed.Fragment != "" {
		return false
	}
	if !strings.HasPrefix(parsed.Path, "/api/v1/") || path.Clean(parsed.Path) != parsed.Path {
		return false
	}
	return true
}

// loadSettings validates setting declarations (C-23).
func loadSettings(entries []Setting) ([]Setting, []string) {
	ids := map[string]bool{}
	scopes := map[string]bool{SettingScopeCluster: true, SettingScopeNode: true, SettingScopeUser: true}
	writers := map[string]bool{SettingWriterController: true, SettingWriterUser: true, SettingWriterKernel: true}
	kept := make([]Setting, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		var entryProblems []string
		if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
			entryProblems = append(entryProblems, "id is required")
		}
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "setting "+entry.ID+" is declared twice")
		}
		if !scopes[entry.Scope] {
			entryProblems = append(entryProblems, "scope "+entry.Scope+" is not a setting scope")
		}
		if !writers[entry.Writer] {
			entryProblems = append(entryProblems, "writer "+entry.Writer+" is not a setting writer")
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("settings[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// loadCatalogueSources validates catalogue source declarations (C-24). Entry
// identity is checked here because an entry names an application definition; its
// package content is judged by the catalogue, which reports a bad package as an
// entry that cannot be installed.
func loadCatalogueSources(entries []CatalogueSource) ([]CatalogueSource, []string) {
	ids := map[string]bool{}
	kept := make([]CatalogueSource, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		var entryProblems []string
		if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
			entryProblems = append(entryProblems, "id is required")
		}
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "source "+entry.ID+" is declared twice")
		}
		entryIDs := map[string]bool{}
		for entryIndex, offer := range entry.Entries {
			if strings.TrimSpace(offer.ID) == "" || strings.TrimSpace(offer.ID) != offer.ID {
				entryProblems = append(entryProblems, fmt.Sprintf("entries[%d]: id is required", entryIndex))
			} else if problems := validation.IsDNS1123Subdomain(offer.ID); len(problems) > 0 {
				entryProblems = append(entryProblems, fmt.Sprintf("entries[%d]: id %q is not a DNS subdomain: %s", entryIndex, offer.ID, problems[0]))
			}
			if entryIDs[offer.ID] {
				entryProblems = append(entryProblems, fmt.Sprintf("entries[%d]: entry %s is declared twice", entryIndex, offer.ID))
			}
			entryIDs[offer.ID] = true
			if strings.TrimSpace(offer.Display.Name) == "" {
				entryProblems = append(entryProblems, fmt.Sprintf("entries[%d]: display.name is required", entryIndex))
			}
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("catalogueSources[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// loadDiscoveryAdapters validates discovery adapter declarations (C-25).
func loadDiscoveryAdapters(entries []DiscoveryAdapter) ([]DiscoveryAdapter, []string) {
	ids := map[string]bool{}
	kept := make([]DiscoveryAdapter, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		var entryProblems []string
		if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
			entryProblems = append(entryProblems, "id is required")
		}
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "adapter "+entry.ID+" is declared twice")
		}
		for _, cover := range entry.Covers {
			if cover.Kind == "" {
				entryProblems = append(entryProblems, "covers names a class without a kind")
			}
		}
		for _, namespace := range entry.Scope.Namespaces {
			if problems := validation.IsDNS1123Label(namespace); len(problems) > 0 {
				entryProblems = append(entryProblems, fmt.Sprintf("scope.namespaces names an invalid namespace %q", namespace))
			}
		}
		if entry.Scope.LabelSelector != "" {
			if _, err := labels.Parse(entry.Scope.LabelSelector); err != nil {
				entryProblems = append(entryProblems, fmt.Sprintf("scope.labelSelector is invalid: %v", err))
			}
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("discoveryAdapters[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// loadDiagnosticAdapters validates diagnostic adapter declarations (C-26).
func loadDiagnosticAdapters(entries []DiagnosticAdapter) ([]DiagnosticAdapter, []string) {
	ids := map[string]bool{}
	kept := make([]DiagnosticAdapter, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		var entryProblems []string
		if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
			entryProblems = append(entryProblems, "id is required")
		}
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "adapter "+entry.ID+" is declared twice")
		}
		for _, cover := range entry.Covers {
			if cover.Kind == "" {
				entryProblems = append(entryProblems, "covers names a class without a kind")
			}
		}
		for _, component := range entry.Components {
			if strings.TrimSpace(component) == "" || strings.TrimSpace(component) != component {
				entryProblems = append(entryProblems, "components entries must be non-empty identifiers")
			}
		}
		if entry.Segment != "" && !slices.Contains(diagnosticSegments, entry.Segment) {
			entryProblems = append(entryProblems, "segment is not a reference-chain link")
		}
		if entry.Source != "" && strings.TrimSpace(entry.Source) != entry.Source {
			entryProblems = append(entryProblems, "source must be trimmed")
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("diagnosticAdapters[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// loadPreferences validates preference schema declarations (C-27).
func loadPreferences(entries []PreferenceSchema) ([]PreferenceSchema, []string) {
	ids := map[string]bool{}
	kept := make([]PreferenceSchema, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		var entryProblems []string
		if strings.TrimSpace(entry.ID) == "" || strings.TrimSpace(entry.ID) != entry.ID {
			entryProblems = append(entryProblems, "id is required")
		}
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "preference "+entry.ID+" is declared twice")
		}
		if len(entry.Keys) == 0 {
			entryProblems = append(entryProblems, "at least one key is required")
		}
		keys := map[string]bool{}
		for _, key := range entry.Keys {
			if strings.TrimSpace(key) == "" {
				entryProblems = append(entryProblems, "key entries must be non-empty")
				continue
			}
			if keys[key] {
				entryProblems = append(entryProblems, "key "+key+" is declared twice")
			}
			keys[key] = true
		}
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("preferences[%d]", index), entryProblems)...)
			ids[entry.ID] = true
			continue
		}
		ids[entry.ID] = true
		kept = append(kept, entry)
	}
	return kept, problems
}

// loadApps validates the window application declarations (C-18, KOSD-C-73).
// An application id is unique among the installed extension's applications.
func loadApps(entries []App) ([]App, []string) {
	ids := map[string]bool{}
	kept := make([]App, 0, len(entries))
	problems := []string{}
	for index, entry := range entries {
		entryProblems := checkApp(entry)
		if ids[entry.ID] {
			entryProblems = append(entryProblems, "application "+entry.ID+" is declared twice")
		}
		ids[entry.ID] = true
		if len(entryProblems) > 0 {
			problems = append(problems, where(fmt.Sprintf("apps[%d]", index), entryProblems)...)
			continue
		}
		kept = append(kept, entry)
	}
	return kept, problems
}

// checkApp reports the rules KOSD-C-73 puts on one application declaration.
func checkApp(entry App) []string {
	var problems []string
	for _, field := range []struct {
		name  string
		value string
	}{
		{"id", entry.ID},
		{"version", entry.Version},
	} {
		switch {
		case strings.TrimSpace(field.value) == "":
			problems = append(problems, field.name+" is required")
		case strings.TrimSpace(field.value) != field.value:
			problems = append(problems, field.name+" must not carry surrounding whitespace")
		}
	}
	if strings.TrimSpace(entry.Name) == "" {
		problems = append(problems, "name is required")
	}
	switch {
	case strings.TrimSpace(entry.Icon) == "":
		problems = append(problems, "icon is required")
	case strings.HasPrefix(entry.Icon, AssetPrefix) && !isAssetPath(entry.Icon):
		problems = append(problems, "icon "+entry.Icon+" is not a clean path under "+AssetPrefix)
	}
	problems = append(problems, checkAppEntry(entry.Entry)...)

	window := entry.Window
	for _, size := range []struct {
		name  string
		value float64
	}{
		{"width", window.Width},
		{"height", window.Height},
		{"minWidth", window.MinWidth},
		{"minHeight", window.MinHeight},
	} {
		if math.IsNaN(size.value) || math.IsInf(size.value, 0) || size.value <= 0 {
			problems = append(problems, "window."+size.name+" must be a positive pixel count")
		}
	}
	if !slices.Contains(AppWindowModes, window.Mode) {
		problems = append(problems, "window.mode "+strconv.Quote(window.Mode)+" is not one of "+strings.Join(AppWindowModes, ", "))
	}
	if !slices.Contains(AppDefaultStates, window.DefaultState) {
		problems = append(problems, "window.defaultState "+strconv.Quote(window.DefaultState)+" is not one of "+strings.Join(AppDefaultStates, ", "))
	}
	seenPermissions := make(map[string]bool, len(entry.Permissions))
	for index, permission := range entry.Permissions {
		if !slices.Contains(AppPermissionNames, permission) {
			problems = append(problems, fmt.Sprintf("permissions[%d]: %q is not in the fixed permission set", index, permission))
			continue
		}
		if seenPermissions[permission] {
			problems = append(problems, fmt.Sprintf("permissions[%d]: %q is declared twice", index, permission))
			continue
		}
		seenPermissions[permission] = true
	}
	if entry.Backend != nil {
		if strings.TrimSpace(entry.Backend.Type) == "" {
			problems = append(problems, "backend.type is required")
		}
		if strings.TrimSpace(entry.Backend.Health) == "" {
			problems = append(problems, "backend.health is required")
		}
	}
	for index, link := range entry.DeepLinks {
		if strings.TrimSpace(link) == "" {
			problems = append(problems, fmt.Sprintf("deepLinks[%d] is empty", index))
		}
	}
	return problems
}

// checkAppEntry reports whether one entry is an absolute HTTPS address with no
// credentials (KOSD-C-73).
func checkAppEntry(entry string) []string {
	if strings.TrimSpace(entry) == "" {
		return []string{"entry is required"}
	}
	parsed, err := url.Parse(entry)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return []string{"entry must be an absolute https URL (KOSD-C-73)"}
	}
	if parsed.User != nil {
		return []string{"entry is an origin address and must not carry credentials (KOSD-C-73)"}
	}
	return nil
}

// load validates dependency edges and their version ranges (C-28).
func (d Dependencies) load() (Dependencies, error) {
	loaded := Dependencies{}
	seenCapabilities := map[string]bool{}
	for _, requirement := range d.Capabilities {
		if strings.TrimSpace(requirement.Name) == "" || strings.TrimSpace(requirement.Name) != requirement.Name {
			return Dependencies{}, errors.New("capability dependency names no capability")
		}
		if _, err := ParseConstraint(requirement.Versions); err != nil {
			return Dependencies{}, fmt.Errorf("capability %s: %w", requirement.Name, err)
		}
		key := requirement.Name + "@" + requirement.Versions
		if seenCapabilities[key] {
			continue
		}
		seenCapabilities[key] = true
		loaded.Capabilities = append(loaded.Capabilities, requirement)
	}
	seenComponents := map[string]bool{}
	for _, requirement := range d.Components {
		if strings.TrimSpace(requirement.Identifier) == "" || strings.TrimSpace(requirement.Identifier) != requirement.Identifier {
			return Dependencies{}, errors.New("component dependency names no component")
		}
		if _, err := ParseConstraint(requirement.Versions); err != nil {
			return Dependencies{}, fmt.Errorf("component %s: %w", requirement.Identifier, err)
		}
		key := requirement.Identifier + "@" + requirement.Versions
		if seenComponents[key] {
			continue
		}
		seenComponents[key] = true
		loaded.Components = append(loaded.Components, requirement)
	}
	return loaded, nil
}
