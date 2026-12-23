package catalogue

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	appstorecatalogue "github.com/tsic404/kos-appstore/catalogue"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
)

// template renders one ConfigMap; the catalogue only checks that a translation
// template exists.
const template = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n"

// definition builds one valid definition and returns it with its digest.
func definition(t *testing.T, requires []v1beta1.CapabilityRequirement) v1beta1.ApplicationDefinitionSpec {
	t.Helper()
	spec := v1beta1.ApplicationDefinitionSpec{
		Package:  v1beta1.PackageIdentity{Version: "1.0.0"},
		Template: template,
		Requires: requires,
	}
	digest, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	spec.Package.Digest = digest
	return spec
}

// tampered builds one definition whose content no longer matches its digest.
func tampered(t *testing.T) v1beta1.ApplicationDefinitionSpec {
	t.Helper()
	spec := definition(t, nil)
	spec.Template = template + "data:\n  extra: \"x\"\n"
	return spec
}

// TestJudgeEntryReportsWhyAnEntryCannotBeInstalled checks the two refusals C-24
// names and the cause each one carries: a package that does not match its digest
// and a missing dependency (C-24, C-12).
func TestJudgeEntryReportsWhyAnEntryCannotBeInstalled(t *testing.T) {
	available := []app.Capability{{Name: "storage.volume", Version: "v1"}}

	valid := definition(t, nil)
	entry, cause := judgeEntry("demo", offer("ok", valid), available)
	if !entry.Installable || entry.Reason != "" || cause != "" {
		t.Fatalf("valid entry = %+v (cause %q), want installable", entry, cause)
	}

	entry, cause = judgeEntry("demo", offer("tampered", tampered(t)), available)
	if entry.Installable || !strings.Contains(entry.Reason, "digest") {
		t.Fatalf("tampered entry = %+v, want the digest refusal", entry)
	}
	if cause != controlplane.CatalogueRefusalPackage {
		t.Fatalf("cause = %q, want the package refusal", cause)
	}

	missing := definition(t, []v1beta1.CapabilityRequirement{{Name: "compute.gpu", Version: "v1"}})
	entry, cause = judgeEntry("demo", offer("needs-gpu", missing), available)
	if entry.Installable || !strings.Contains(entry.Reason, "compute.gpu") {
		t.Fatalf("entry with a missing dependency = %+v, want the dependency named", entry)
	}
	if cause != controlplane.CatalogueRefusalCapability {
		t.Fatalf("cause = %q, want the capability refusal", cause)
	}

	optional := definition(t, []v1beta1.CapabilityRequirement{{Name: "compute.gpu", Version: "v1", Optional: true}})
	entry, cause = judgeEntry("demo", offer("optional-gpu", optional), available)
	if !entry.Installable || cause != "" {
		t.Fatalf("entry with an optional missing dependency = %+v (cause %q), want installable", entry, cause)
	}
}

// TestEntriesCarryTheDeclaredStructure checks every field C-24 requires of an
// entry.
func TestEntriesCarryTheDeclaredStructure(t *testing.T) {
	spec := definition(t, []v1beta1.CapabilityRequirement{{Name: "storage.volume", Version: "v1"}})
	declarations := fixedDeclarations{[]extension.CatalogueSource{{
		ID: "demo",
		Entries: []extension.CatalogueEntry{{
			ID:         "blog",
			Display:    extension.CatalogueDisplay{Name: "Blog", Description: "notes", Icon: "blog"},
			Definition: spec,
		}},
	}}}
	service := New(declarations, nil)

	entries := service.Entries()
	if len(entries) != 1 {
		t.Fatalf("entries = %v", entries)
	}
	entry := entries[0]
	if entry.Source != "demo" || entry.ID != "blog" || entry.Name != "Blog" ||
		entry.Description != "notes" || entry.Version != "1.0.0" ||
		entry.Digest != spec.Package.Digest || entry.Definition != "blog" ||
		len(entry.Dependencies) != 1 || !entry.Installable {
		t.Fatalf("entry = %+v", entry)
	}
}

// TestJudgeInstallReportsAnEntryThatCannotBeInstalled checks the judgement the
// write path reads before anything is written (C-24, C-31): a missing
// capability is reported with its name and cause, a package that no longer
// matches its digest reports the package cause, and a definition no source
// offers is not a catalogue install at all.
func TestJudgeInstallReportsAnEntryThatCannotBeInstalled(t *testing.T) {
	declarations := fixedDeclarations{[]extension.CatalogueSource{{
		ID: "demo",
		Entries: []extension.CatalogueEntry{
			offer("needs-gpu", definition(t, []v1beta1.CapabilityRequirement{{Name: "compute.gpu", Version: "v1"}})),
			offer("tampered", tampered(t)),
			offer("ok", definition(t, nil)),
		},
	}}}
	service := New(declarations, nil)

	verdict, found := service.JudgeInstall("needs-gpu")
	if !found || verdict.Installable {
		t.Fatalf("verdict = %+v (found %v), want a refused install", verdict, found)
	}
	if len(verdict.Missing) != 1 || verdict.Missing[0] != "compute.gpu" {
		t.Fatalf("missing = %v, want compute.gpu", verdict.Missing)
	}
	if !strings.Contains(verdict.Reason, "compute.gpu") {
		t.Fatalf("reason = %q, want the capability named", verdict.Reason)
	}
	if verdict.Cause != controlplane.CatalogueRefusalCapability {
		t.Fatalf("cause = %q, want the capability refusal", verdict.Cause)
	}

	verdict, found = service.JudgeInstall("tampered")
	if !found || verdict.Installable {
		t.Fatalf("verdict = %+v (found %v), want a refused install", verdict, found)
	}
	if verdict.Cause != controlplane.CatalogueRefusalPackage {
		t.Fatalf("cause = %q, want the package refusal, not a missing capability", verdict.Cause)
	}
	if len(verdict.Missing) != 0 {
		t.Fatalf("missing = %v, want no missing capability for a broken package", verdict.Missing)
	}

	verdict, found = service.JudgeInstall("ok")
	if !found || !verdict.Installable || verdict.Reason != "" || verdict.Cause != "" {
		t.Fatalf("verdict = %+v (found %v), want an installable entry", verdict, found)
	}

	if _, found := service.JudgeInstall("absent"); found {
		t.Fatal("a definition no source offers was judged as a catalogue entry")
	}
}

// TestCapabilityScopeTravelsWithTheRegistration checks that a cluster-wide
// requirement is served by a cluster-wide registration (C-11): dropping the
// scope would report a satisfied dependency as missing and refuse the install.
func TestCapabilityScopeTravelsWithTheRegistration(t *testing.T) {
	available := catalogueCapabilities([]extension.Capability{{
		Name: "network.http-endpoint", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
	}})
	result, err := app.Compare([]v1beta1.CapabilityRequirement{{
		Name: "network.http-endpoint", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
	}}, available)
	if err != nil {
		t.Fatalf("compare the requirement: %v", err)
	}
	if len(result.Missing) != 0 || len(result.Unsatisfied) != 0 {
		t.Fatalf("result = %+v, want the cluster-wide registration to satisfy it", result)
	}
}

// fixedDeclarations is a declaration set with a fixed source list.
type fixedDeclarations struct {
	sources []extension.CatalogueSource
}

// CatalogueSources implements Declarations.
func (d fixedDeclarations) CatalogueSources() []extension.CatalogueSource {
	return d.sources
}

// Capabilities implements Declarations.
func (fixedDeclarations) Capabilities() []extension.Capability {
	return []extension.Capability{{Name: "storage.volume", Version: "v1"}}
}

// offer builds one declared entry around a definition.
func offer(id string, spec v1beta1.ApplicationDefinitionSpec) extension.CatalogueEntry {
	return extension.CatalogueEntry{
		ID:         id,
		Display:    extension.CatalogueDisplay{Name: id},
		Definition: spec,
	}
}

// defined builds one valid definition carrying a permission declaration.
func defined(t *testing.T, permissions []string) v1beta1.ApplicationDefinitionSpec {
	t.Helper()
	spec := v1beta1.ApplicationDefinitionSpec{
		Package:     v1beta1.PackageIdentity{Version: "1.0.0"},
		Template:    template,
		Permissions: permissions,
	}
	digest, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	spec.Package.Digest = digest
	return spec
}

// TestEntriesProjectPermissionsInThreeStates covers APPSTORE-C-77's projection:
// an omitted declaration is the empty set, a declared set travels as declared,
// and a declaration that cannot be verified projects to null with a reason that
// keeps the entry uninstallable.
func TestEntriesProjectPermissionsInThreeStates(t *testing.T) {
	declarations := fixedDeclarations{[]extension.CatalogueSource{{
		ID: "demo",
		Entries: []extension.CatalogueEntry{
			offer("omitted", defined(t, nil)),
			offer("declared", defined(t, []string{"notifications", "clipboard-read"})),
			offer("duplicate", defined(t, []string{"notifications", "notifications"})),
			offer("tampered", tampered(t)),
		},
	}}}
	service := New(declarations, nil)
	entries := service.Entries()
	if len(entries) != 4 {
		t.Fatalf("entries = %d, want 4", len(entries))
	}
	byID := map[string]Entry{}
	for _, entry := range entries {
		byID[entry.ID] = entry
	}

	omitted := byID["omitted"]
	if !omitted.Installable || omitted.Permissions == nil || len(omitted.Permissions) != 0 {
		t.Fatalf("omitted entry = %+v, want installable with the empty determined set", omitted)
	}
	assertPermissionsJSON(t, omitted, `[]`)

	declared := byID["declared"]
	if !declared.Installable || len(declared.Permissions) != 2 ||
		declared.Permissions[0] != "notifications" || declared.Permissions[1] != "clipboard-read" {
		t.Fatalf("declared entry = %+v, want the declared set", declared)
	}
	assertPermissionsJSON(t, declared, `["notifications","clipboard-read"]`)

	duplicate := byID["duplicate"]
	if duplicate.Installable || duplicate.Permissions != nil {
		t.Fatalf("duplicate entry = %+v, want uninstallable with null permissions", duplicate)
	}
	if !strings.Contains(duplicate.Reason, "notifications") || !strings.Contains(duplicate.Reason, "twice") {
		t.Fatalf("duplicate reason = %q, want the repeated permission named", duplicate.Reason)
	}
	assertPermissionsJSON(t, duplicate, `null`)

	tamperedEntry := byID["tampered"]
	if tamperedEntry.Installable || tamperedEntry.Permissions != nil {
		t.Fatalf("tampered entry = %+v, want uninstallable with null permissions", tamperedEntry)
	}
	if tamperedEntry.Reason == duplicate.Reason || !strings.Contains(tamperedEntry.Reason, "digest") {
		t.Fatalf("tampered reason = %q, want a digest reason distinct from the duplicate one", tamperedEntry.Reason)
	}
	assertPermissionsJSON(t, tamperedEntry, `null`)

	verdict, found := service.JudgeInstall("duplicate")
	if !found || verdict.Installable || verdict.Cause != controlplane.CatalogueRefusalPackage {
		t.Fatalf("duplicate verdict = %+v (found %v), want the package refusal", verdict, found)
	}
	if !strings.Contains(verdict.Reason, "twice") {
		t.Fatalf("duplicate verdict reason = %q, want the repeated permission named", verdict.Reason)
	}
}

// TestEntriesRejectPermissionsOutsideTheFixedSetAndRecover checks the catalogue
// side of KOSD-C-73:17 and KOSD-C-73:50: every member must be one of the five
// wire names; an empty, translated, old-spelling, unknown or repeated name
// leaves the entry uninstallable with null permissions, and correcting the
// declaration restores the installable projection.
func TestEntriesRejectPermissionsOutsideTheFixedSetAndRecover(t *testing.T) {
	fixed := []string{"notifications", "clipboard-read", "clipboard-write", "file-picker", "external-link"}
	for _, permission := range fixed {
		entry, cause := judgeEntry("demo", offer("one", defined(t, []string{permission})), nil)
		if !entry.Installable || cause != "" || len(entry.Permissions) != 1 || entry.Permissions[0] != permission {
			t.Errorf("permission %q: entry = %+v (cause %q), want installable with the declared name", permission, entry, cause)
		}
	}

	rejected := []struct {
		name       string
		permission string
	}{
		{"empty", ""},
		{"chinese", "通知"},
		{"old spelling", "file-selection"},
		{"unknown", "camera"},
	}
	for _, testCase := range rejected {
		t.Run(testCase.name, func(t *testing.T) {
			entry, cause := judgeEntry("demo", offer("bad", defined(t, []string{"notifications", testCase.permission})), nil)
			if entry.Installable || entry.Permissions != nil {
				t.Fatalf("entry = %+v (cause %q), want uninstallable with null permissions", entry, cause)
			}
			if cause != controlplane.CatalogueRefusalPackage {
				t.Fatalf("cause = %q, want the package refusal", cause)
			}
			if !strings.Contains(entry.Reason, "spec.permissions[1]") ||
				!strings.Contains(entry.Reason, strconv.Quote(testCase.permission)) {
				t.Fatalf("reason = %q, want the position and value named", entry.Reason)
			}
			assertPermissionsJSON(t, entry, `null`)
		})
	}

	duplicate, cause := judgeEntry("demo", offer("duplicate", defined(t, []string{"notifications", "notifications"})), nil)
	if duplicate.Installable || duplicate.Permissions != nil || cause != controlplane.CatalogueRefusalPackage ||
		!strings.Contains(duplicate.Reason, "twice") {
		t.Fatalf("duplicate entry = %+v (cause %q), want uninstallable with null permissions naming the repeat", duplicate, cause)
	}

	recovered := defined(t, []string{"notifications", "file-picker"})
	entry, cause := judgeEntry("demo", offer("fixed", recovered), nil)
	if !entry.Installable || cause != "" || len(entry.Permissions) != 2 ||
		entry.Permissions[0] != "notifications" || entry.Permissions[1] != "file-picker" {
		t.Fatalf("recovered entry = %+v (cause %q), want the corrected set installable", entry, cause)
	}
	assertPermissionsJSON(t, entry, `["notifications","file-picker"]`)

	service := New(fixedDeclarations{[]extension.CatalogueSource{{
		ID: "demo",
		Entries: []extension.CatalogueEntry{
			offer("bad-name", defined(t, []string{"file-selection"})),
			offer("fixed", recovered),
		},
	}}}, nil)
	verdict, found := service.JudgeInstall("bad-name")
	if !found || verdict.Installable || verdict.Cause != controlplane.CatalogueRefusalPackage ||
		!strings.Contains(verdict.Reason, strconv.Quote("file-selection")) {
		t.Fatalf("verdict = %+v (found %v), want the invalid permission refused", verdict, found)
	}
	verdict, found = service.JudgeInstall("fixed")
	if !found || !verdict.Installable || verdict.Cause != "" {
		t.Fatalf("fixed verdict = %+v (found %v), want the corrected entry installable", verdict, found)
	}
}

// assertPermissionsJSON pins the wire shape the page distinguishes: an empty
// declared set is [], an unverifiable declaration is null.
func assertPermissionsJSON(t *testing.T, entry Entry, want string) {
	t.Helper()
	raw, err := json.Marshal(entry)
	if err != nil {
		t.Fatalf("marshal %s: %v", entry.ID, err)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal %s: %v", entry.ID, err)
	}
	if got := string(decoded["permissions"]); got != want {
		t.Fatalf("%s permissions = %s, want %s", entry.ID, got, want)
	}
}

// TestShippedAppstoreDefinitionsKeepTheirPinnedDigests pins APPSTORE-C-77's
// digest invariant against real product data: the definitions kos-appstore
// shipped with their digests pinned before the permissions field existed still
// serialize to the same bytes and pass ValidateDefinition.
func TestShippedAppstoreDefinitionsKeepTheirPinnedDigests(t *testing.T) {
	definitions, err := appstorecatalogue.Definitions()
	if err != nil {
		t.Fatalf("load the shipped definitions: %v", err)
	}
	if len(definitions) == 0 {
		t.Fatal("the shipped catalogue carries no definitions")
	}
	for _, definition := range definitions {
		if err := app.ValidateDefinition(definition.Spec); err != nil {
			t.Errorf("%s no longer passes ValidateDefinition: %v", definition.Name, err)
		}
	}
}
