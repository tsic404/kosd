package extension

import (
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/diagnostics"
)

// fullDeclaration is a declaration that uses every contribution class.
func fullDeclaration(identifier string) Declaration {
	return Declaration{
		Identifier: identifier,
		Version:    "1.0.0",
		APIGroup:   "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: "widgets.example.test", Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []Controller{{
				ID:      "widget-controller",
				Manages: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
				Scope: WriteScope{
					Groups:     []string{"widgets.example.test"},
					Kinds:      []GroupKind{{Kind: "Deployment"}},
					Namespaces: []string{"default"},
				},
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{Name: identifier + "/widgets", Version: "v1"}}},
			Pages: []Page{{
				ID: "widgets", Title: "Widgets", Location: "panel",
				Items: []PageItem{{
					ID: "widgets", Label: "Widgets", Source: PageSourceLocal, Store: "widgets", Action: "create",
				}},
				Actions: []Action{{ID: "create", Method: "POST", Path: "/api/v1/action-requests"}},
			}},
			Settings:           []Setting{{ID: "widget-endpoint", Scope: SettingScopeCluster, Writer: SettingWriterUser, Editable: true}},
			CatalogueSources:   []CatalogueSource{{ID: "widgets", Sync: "pull"}},
			DiscoveryAdapters:  []DiscoveryAdapter{{ID: "widget-discovery", Covers: []GroupKind{{Kind: "Node"}}}},
			DiagnosticAdapters: []DiagnosticAdapter{{ID: "widget-diagnostics", Covers: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}}}},
			Preferences:        []PreferenceSchema{{ID: "widget-view", Keys: []string{"view", "columns"}}},
			Apps: []App{{
				ID: "widgets", Name: "Widgets", Version: "1.0.0",
				Icon:  "https://widgets.example.test/icon.svg",
				Entry: "https://widgets.example.test/",
				Window: AppWindow{
					Width: 1024, Height: 720, MinWidth: 640, MinHeight: 480,
					Resizable: true, Mode: AppWindowSingle, DefaultState: AppStateNormal,
				},
				Permissions: []string{"notifications"},
			}},
		},
	}
}

// TestLoadKeepsEveryContributionClass checks that one valid entry of each class
// survives loading (C-18).
func TestLoadKeepsEveryContributionClass(t *testing.T) {
	loaded, err := fullDeclaration("demo.widgets").Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("valid declaration has problems: %v", loaded.Problems)
	}
	contributions := loaded.Contributions
	counts := map[string]int{
		ClassObjectClasses:      len(contributions.ObjectClasses),
		ClassControllers:        len(contributions.Controllers),
		ClassCapabilities:       len(contributions.Capabilities.Items),
		ClassPages:              len(contributions.Pages),
		ClassSettings:           len(contributions.Settings),
		ClassCatalogueSources:   len(contributions.CatalogueSources),
		ClassDiscoveryAdapters:  len(contributions.DiscoveryAdapters),
		ClassDiagnosticAdapters: len(contributions.DiagnosticAdapters),
		ClassPreferences:        len(contributions.Preferences),
		ClassApps:               len(contributions.Apps),
	}
	for class, count := range counts {
		if count != 1 {
			t.Errorf("%s kept %d entries, want 1", class, count)
		}
	}
	if got := contributions.ObjectClasses[0].GroupKind().String(); got != "widgets.example.test/Widget" {
		t.Fatalf("object class = %s", got)
	}
}

// TestLoadFailsOneClassWithoutTakingOthersDown checks C-28's class isolation:
// invalid entries are dropped by class, the rest stays loadable.
func TestLoadFailsOneClassWithoutTakingOthersDown(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.ObjectClasses = append(declaration.Contributions.ObjectClasses, ObjectClass{
		Group: "kos.tsic.top", Kind: "Secret", Resource: "secrets", Versions: []string{"v1"},
	})
	declaration.Contributions.Capabilities.Items = append(declaration.Contributions.Capabilities.Items,
		Capability{Name: "unprefixed", Version: "v1"})
	declaration.Contributions.Pages = append(declaration.Contributions.Pages,
		Page{ID: "bad-role", Title: "Bad", Location: "panel", RequiredRole: "admin",
			Items: []PageItem{{ID: "bad", Label: "Bad", Source: PageSourceLocal, Store: "bad", Reason: "只读展示"}}})
	declaration.Contributions.Settings = append(declaration.Contributions.Settings,
		Setting{ID: "bad-scope", Scope: "galaxy", Writer: SettingWriterUser})

	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	problems := map[string]bool{}
	for _, problem := range loaded.Problems {
		problems[problem.Class] = true
	}
	for _, class := range []string{ClassObjectClasses, ClassCapabilities, ClassPages, ClassSettings} {
		if !problems[class] {
			t.Errorf("%s did not report its invalid entry: %v", class, loaded.Problems)
		}
	}
	if len(loaded.Contributions.ObjectClasses) != 1 || len(loaded.Contributions.Pages) != 1 ||
		len(loaded.Contributions.Settings) != 1 || len(loaded.Contributions.Capabilities.Items) != 1 {
		t.Fatalf("valid entries were dropped with the invalid ones: %+v", loaded.Contributions)
	}
}

// TestLoadRejectsKernelRedefinition checks that an object class may not take the
// kernel group or a kernel kind (C-19).
func TestLoadRejectsKernelRedefinition(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.ObjectClasses = []ObjectClass{{Group: "kos.tsic.top", Kind: "Application", Resource: "applications", Versions: []string{"v1"}}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Contributions.ObjectClasses) != 0 {
		t.Fatal("a kernel class was accepted as an extension class")
	}
	if len(loaded.Problems) == 0 || loaded.Problems[0].Class != ClassObjectClasses {
		t.Fatalf("problems = %v", loaded.Problems)
	}
}

// TestLoadBindsObjectClassesToTheDeclaredAPIGroup checks that a class outside
// the extension's own group is refused, so a package cannot have the control
// plane write another group's resources with its credentials (C-19).
func TestLoadBindsObjectClassesToTheDeclaredAPIGroup(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.ObjectClasses = append(declaration.Contributions.ObjectClasses, ObjectClass{
		Group: "apps", Kind: "Deployment", Resource: "deployments", Versions: []string{"v1"},
	})
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	classes := loaded.Contributions.ObjectClasses
	if len(classes) != 1 || classes[0].Group != declaration.APIGroup {
		t.Fatalf("kept classes = %v, want only the declared group", classes)
	}
	if len(loaded.Problems) == 0 || loaded.Problems[0].Class != ClassObjectClasses {
		t.Fatalf("problems = %v", loaded.Problems)
	}
	if !strings.Contains(strings.Join(loaded.Problems[0].Items, "; "), declaration.APIGroup) {
		t.Fatalf("problem does not name the declared group: %v", loaded.Problems[0].Items)
	}
}

// TestLoadRejectsTheKernelAPIGroup checks that an extension never declares
// itself as the kernel group (C-19).
func TestLoadRejectsTheKernelAPIGroup(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.APIGroup = "kos.tsic.top"
	if _, err := declaration.Load(); err == nil || !strings.Contains(err.Error(), "kernel group") {
		t.Fatalf("kernel apiGroup error = %v", err)
	}
}

// TestLoadRefusesClassesWithoutAnAPIGroup keeps a declaration from serving a
// class whose group it never declared (C-19).
func TestLoadRefusesClassesWithoutAnAPIGroup(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.APIGroup = ""
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Contributions.ObjectClasses) != 0 {
		t.Fatalf("classes loaded without an apiGroup: %v", loaded.Contributions.ObjectClasses)
	}
	if len(loaded.Problems) == 0 || loaded.Problems[0].Class != ClassObjectClasses {
		t.Fatalf("problems = %v", loaded.Problems)
	}
}

// TestParseCarriesTheDeclarationItems parses a package that names the read
// scope, the configuration structure and the retention semantics: the carriers
// must survive parsing instead of being rejected as unknown fields (C-18).
func TestParseCarriesTheDeclarationItems(t *testing.T) {
	content := []byte(`{
		"identifier": "demo.carriers",
		"version": "1.0.0",
		"apiGroup": "carriers.example.test",
		"permissions": [{
			"contribution": "overview",
			"readScope": {"groups": ["metrics.example.test"], "kinds": [{"kind": "Node"}]},
			"requiredRole": "Member",
			"objectWriters": ["Owner", "Member"]
		}],
		"configuration": {
			"schema": {"type": "object"},
			"statusWriters": ["Owner"],
			"conditions": ["Reconciled"]
		},
		"retention": [{"resource": "overview", "keep": true, "externalReference": "metrics.example.test/overview"}]
	}`)
	declaration, err := Parse(content)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("carriers produced problems: %v", loaded.Problems)
	}
	if len(loaded.Permissions) != 1 || loaded.Permissions[0].ReadScope.Groups[0] != "metrics.example.test" ||
		loaded.Permissions[0].RequiredRole != "Member" || len(loaded.Permissions[0].ObjectWriters) != 2 {
		t.Fatalf("permissions = %+v", loaded.Permissions)
	}
	if loaded.Configuration.Schema["type"] != "object" || len(loaded.Configuration.Conditions) != 1 {
		t.Fatalf("configuration = %+v", loaded.Configuration)
	}
	if len(loaded.Retention) != 1 || !loaded.Retention[0].Keep {
		t.Fatalf("retention = %+v", loaded.Retention)
	}
	if loaded.APIGroup != "carriers.example.test" {
		t.Fatalf("apiGroup = %q", loaded.APIGroup)
	}
}

// TestParseRejectsUnknownFields keeps a mistyped declaration from being loaded
// as if the field were absent.
func TestParseRejectsUnknownFields(t *testing.T) {
	if _, err := Parse([]byte(`{"identifier":"demo","version":"1","contribution":{}}`)); err == nil {
		t.Fatal("an unknown declaration field was accepted")
	}
}

// TestLoadRejectsMalformedDependency keeps a package with an unreadable version
// range from being activated.
func TestLoadRejectsMalformedDependency(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Dependencies = Dependencies{
		Capabilities: []CapabilityRequirement{{Name: "storage.volume", Versions: ">=one"}},
	}
	if _, err := declaration.Load(); err == nil || !strings.Contains(err.Error(), "storage.volume") {
		t.Fatalf("malformed constraint error = %v", err)
	}
}

// TestControllerScopeBecomesTheWriteAllocation checks the declaration's scope is
// what the write path checks extension writes against (C-20).
func TestControllerScopeBecomesTheWriteAllocation(t *testing.T) {
	loaded, err := fullDeclaration("demo.widgets").Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	scope := loaded.Contributions.Controllers[0].Scope.Admit()
	if !scope.Groups["widgets.example.test"] || !scope.Namespaces["default"] {
		t.Fatalf("scope = %+v", scope)
	}
	if scope.Groups["other.example.test"] {
		t.Fatal("a group outside the declaration is writable")
	}
}

// TestParseCarriesControllerRuntimeImage pins KOSD-C-106's declaration seam: a
// digest-pinned runtime image survives parsing and loading, and a tag-only
// image is rejected as an invalid controller declaration.
func TestParseCarriesControllerRuntimeImage(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	content := []byte(`{
		"identifier": "demo.widgets",
		"version": "1.0.0",
		"apiGroup": "widgets.example.test",
		"contributions": {
			"objectClasses": [{
				"group": "widgets.example.test",
				"kind": "Widget",
				"resource": "widgets",
				"versions": ["v1"],
				"namespaced": true
			}],
			"controllers": [{
				"id": "widget",
				"manages": [{"group": "widgets.example.test", "kind": "Widget"}],
				"runtime": {"image": "registry.kos.tsic.test/widgets-controller@` + digest + `"}
			}]
		}
	}`)
	declaration, err := Parse(content)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	runtime := declaration.Contributions.Controllers[0].Runtime
	if runtime == nil || runtime.Image != "registry.kos.tsic.test/widgets-controller@"+digest {
		t.Fatalf("runtime = %+v", runtime)
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("valid runtime declaration has problems: %v", loaded.Problems)
	}
	if got := loaded.Contributions.Controllers[0].Runtime; got == nil || got.Image != runtime.Image {
		t.Fatalf("loaded runtime = %+v", got)
	}

	invalid := []byte(`{
		"identifier": "demo.widgets",
		"version": "1.0.0",
		"apiGroup": "widgets.example.test",
		"contributions": {
			"objectClasses": [{"group": "widgets.example.test", "kind": "Widget", "resource": "widgets", "versions": ["v1"]}],
			"controllers": [{
				"id": "widget",
				"manages": [{"group": "widgets.example.test", "kind": "Widget"}],
				"runtime": {"image": "registry.kos.tsic.test/widgets-controller:latest"}
			}]
		}
	}`)
	tagOnly, err := Parse(invalid)
	if err != nil {
		t.Fatalf("parse tag-only runtime: %v", err)
	}
	loaded, err = tagOnly.Load()
	if err != nil {
		t.Fatalf("load tag-only runtime: %v", err)
	}
	if len(loaded.Contributions.Controllers) != 0 {
		t.Fatalf("a tag-only runtime was loaded: %+v", loaded.Contributions.Controllers)
	}
	found := false
	for _, problem := range loaded.Problems {
		if problem.Class == ClassControllers {
			found = true
		}
	}
	if !found {
		t.Fatalf("problems = %v, want a controller problem", loaded.Problems)
	}
}

// TestDiagnosticAdapterCarriesSegmentSourceAndComponents pins the C-26
// declaration content: an adapter names the component it covers, the chain link
// its evidence sits at and the source its evidence carries.
func TestDiagnosticAdapterCarriesSegmentSourceAndComponents(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.DiagnosticAdapters = []DiagnosticAdapter{{
		ID:         "widget-diagnostics",
		Covers:     []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
		Components: []string{"demo.widgets"},
		Segment:    "workload",
		Source:     "widgets.example.test diagnostics",
	}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("valid declaration has problems: %v", loaded.Problems)
	}
	adapter := loaded.Contributions.DiagnosticAdapters[0]
	if adapter.Segment != "workload" || adapter.Source != "widgets.example.test diagnostics" {
		t.Fatalf("adapter = %+v", adapter)
	}
	if len(adapter.Components) != 1 || adapter.Components[0] != "demo.widgets" {
		t.Fatalf("adapter components = %v", adapter.Components)
	}
}

// TestDiagnosticAdapterRejectsUnknownSegment pins that a segment outside the
// chain links drops the adapter without taking other classes down (C-28).
func TestDiagnosticAdapterRejectsUnknownSegment(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.DiagnosticAdapters = []DiagnosticAdapter{{
		ID: "widget-diagnostics", Segment: "sidecar", Source: " padded ",
	}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Contributions.DiagnosticAdapters) != 0 {
		t.Fatalf("an invalid adapter was kept: %+v", loaded.Contributions.DiagnosticAdapters)
	}
	found := false
	for _, problem := range loaded.Problems {
		if problem.Class == ClassDiagnosticAdapters {
			found = true
			if len(problem.Items) < 2 {
				t.Fatalf("adapter problems = %v, want both invalid fields", problem.Items)
			}
		}
	}
	if !found {
		t.Fatalf("problems = %v, want a diagnostic-adapter problem", loaded.Problems)
	}
}

// TestDiagnosticSegmentsMatchChainLinks guards the one vocabulary the
// declaration and the evidence chain share (C-26).
func TestDiagnosticSegmentsMatchChainLinks(t *testing.T) {
	links := map[string]bool{}
	for _, link := range []diagnostics.Link{
		diagnostics.LinkApplication, diagnostics.LinkEndpoint, diagnostics.LinkRoute,
		diagnostics.LinkBackend, diagnostics.LinkWorkload, diagnostics.LinkNode, diagnostics.LinkExtension,
	} {
		links[string(link)] = true
	}
	segments := DiagnosticSegments()
	if len(segments) != len(links) {
		t.Fatalf("declared segments = %v, want the chain links %v", segments, links)
	}
	for _, segment := range segments {
		if !links[segment] {
			t.Fatalf("declared segment %q is not a chain link", segment)
		}
	}
}

// TestLoadKeepsKernelAndOwnObservationClasses pins KOSD-C-78: an extension
// controller may observe a kernel class or its own served class, and the
// declaration keeps both without granting a write scope.
func TestLoadKeepsKernelAndOwnObservationClasses(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Controllers[0].Observes = []GroupKind{
		{Group: "kos.tsic.top", Kind: "Endpoint"},
		{Group: "widgets.example.test", Kind: "Widget"},
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("valid observation set reported problems: %v", loaded.Problems)
	}
	observed := loaded.Contributions.Controllers[0].Observes
	if len(observed) != 2 {
		t.Fatalf("observation set = %v, want the kernel and own classes", observed)
	}
}

// TestLoadRejectsAnotherExtensionsObservationClass pins the declaration rule of
// KOSD-C-78: an observation item may not name a class contributed by another
// extension.
func TestLoadRejectsAnotherExtensionsObservationClass(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Controllers[0].Observes = []GroupKind{{Group: "other.example.test", Kind: "Gadget"}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	found := false
	for _, problem := range loaded.Problems {
		if problem.Class == ClassControllers {
			found = true
		}
	}
	if !found {
		t.Fatalf("an observation of another extension's class was accepted: %v", loaded.Problems)
	}
}

// TestLoadAcceptsCoreEventObservationWithReadScope pins KOSD-C-78's one empty
// group special case: a controller may observe core v1 Event when its read
// scope names the same exact class.
func TestLoadAcceptsCoreEventObservationWithReadScope(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Controllers[0].Observes = []GroupKind{{Kind: "Event"}}
	declaration.Permissions = []Permission{{
		Contribution: "widget-controller",
		ReadScope:    ReadScope{Kinds: []GroupKind{{Kind: "Event"}}, Namespaces: []string{"team-a"}},
	}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("a core Event observation with a read scope reported problems: %v", loaded.Problems)
	}
}

// TestLoadRejectsCoreEventWithoutReadScope pins KOSD-C-78's read-scope
// pairing: observing core Event without the exact class in the read scope
// makes the declaration invalid.
func TestLoadRejectsCoreEventWithoutReadScope(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Controllers[0].Observes = []GroupKind{{Kind: "Event"}}
	declaration.Permissions = []Permission{{
		Contribution: "widget-controller",
		ReadScope:    ReadScope{Kinds: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}}},
	}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	found := false
	for _, problem := range loaded.Problems {
		if problem.Class == ClassControllers {
			found = true
		}
	}
	if !found {
		t.Fatalf("a core Event observation without its read class was accepted: %v", loaded.Problems)
	}
}

// TestLoadRejectsCoreEventAsManagedClass pins KOSD-C-78: core Event is only an
// observation special case and is never a managed class.
func TestLoadRejectsCoreEventAsManagedClass(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Controllers[0].Manages = []GroupKind{{Kind: "Event"}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	found := false
	for _, problem := range loaded.Problems {
		if problem.Class == ClassControllers {
			found = true
		}
	}
	if !found {
		t.Fatalf("core Event was accepted as a managed class: %v", loaded.Problems)
	}
}

// TestLoadRejectsOtherEmptyGroupObservation pins KOSD-C-78's boundary: only
// core Event is special; another empty-group class is not an observation item.
func TestLoadRejectsOtherEmptyGroupObservation(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Controllers[0].Observes = []GroupKind{{Kind: "Pod"}}
	declaration.Permissions = []Permission{{
		Contribution: "widget-controller",
		ReadScope:    ReadScope{Kinds: []GroupKind{{Kind: "Pod"}}},
	}}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	found := false
	for _, problem := range loaded.Problems {
		if problem.Class == ClassControllers {
			found = true
		}
	}
	if !found {
		t.Fatalf("an empty-group class other than Event was accepted: %v", loaded.Problems)
	}
}

// TestParse__KeepsTheVolumeNamesACatalogueEntryDeclares covers KOSD-C-32's
// strict import: a bundled entry carries the volume names its definition
// declares through the declaration decoder, and a misspelled sibling field is
// still refused, so the names cannot arrive as free-form JSON.
func TestParse__KeepsTheVolumeNamesACatalogueEntryDeclares(t *testing.T) {
	document := `{
  "identifier": "demo.widgets",
  "version": "1.0.0",
  "contributions": {
    "catalogueSources": [{
      "id": "demo",
      "entries": [{
        "id": "db",
        "display": {"name": "Database"},
        "definition": {
          "package": {"version": "1.0.0", "digest": "sha256:0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f"},
          "config": [{"name": "user", "type": "string"}],
          "template": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
          "volumes": ["data", "logs"]
        }
      }]
    }]
  }
}`
	declaration, err := Parse([]byte(document))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(declaration.Contributions.CatalogueSources) != 1 || len(declaration.Contributions.CatalogueSources[0].Entries) != 1 {
		t.Fatalf("catalogue sources = %+v, want the one entry", declaration.Contributions.CatalogueSources)
	}
	got := declaration.Contributions.CatalogueSources[0].Entries[0].Definition.Volumes
	if len(got) != 2 || got[0] != "data" || got[1] != "logs" {
		t.Fatalf("declared volumes = %v, want [data logs]", got)
	}

	misspelled := strings.Replace(document, `"volumes"`, `"volume"`, 1)
	if _, err := Parse([]byte(misspelled)); err == nil {
		t.Fatal("a misspelled declaration field was accepted")
	}
}

// TestParse__carries_the_13_fields pins the framework 1.3 declaration shape:
// the controller's sharedClassDelete requests, a reference's matchTargetUID and
// a read scope's namespaces survive parsing and are visible to the load and
// authorization paths (KOSD-C-16, KOSD-C-18, KOSD-C-107).
func TestParse__carries_the_13_fields(t *testing.T) {
	document := `{
		"identifier": "demo.thirteen",
		"version": "1.0.0",
		"frameworkVersion": ">=1.3 <2.0",
		"apiGroup": "widgets.example.test",
		"contributions": {
			"objectClasses": [{
				"group": "widgets.example.test", "kind": "Widget", "resource": "widgets",
				"versions": ["v1"], "namespaced": true,
				"references": [{"path": "spec.applicationRef", "group": "kos.tsic.top",
					"kind": "Application", "matchTargetUID": true}]
			}],
			"controllers": [{
				"id": "widget",
				"manages": [{"group": "widgets.example.test", "kind": "Widget"}],
				"runtime": {"image": "registry.example.test/widgets@sha256:` + strings.Repeat("a", 64) + `",
					"sharedClassDelete": [{"group": "widgets.example.test", "resource": "widgets"}]}
			}]
		},
		"permissions": [{
			"contribution": "Widget",
			"readScope": {"groups": ["widgets.example.test"], "namespaces": ["team-a"]},
			"objectWriters": []
		}]
	}`
	parsed, err := Parse([]byte(document))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	loaded, err := parsed.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !loaded.UsesSharedClassDelete || !loaded.UsesMatchTargetUID {
		t.Fatalf("13 fields = sharedDelete %v matchUID %v, want both set",
			loaded.UsesSharedClassDelete, loaded.UsesMatchTargetUID)
	}
	runtime := loaded.Contributions.Controllers[0].Runtime
	if runtime == nil || len(runtime.SharedClassDelete) != 1 ||
		runtime.SharedClassDelete[0].Group != "widgets.example.test" || runtime.SharedClassDelete[0].Resource != "widgets" {
		t.Fatalf("runtime = %+v, want the shared class delete request", runtime)
	}
	reference := loaded.Contributions.ObjectClasses[0].References[0]
	if !reference.MatchTargetUID {
		t.Fatal("matchTargetUID did not survive parsing")
	}
	if got := loaded.Permissions[0].ReadScope.Namespaces; len(got) != 1 || got[0] != "team-a" {
		t.Fatalf("read scope namespaces = %v, want [team-a]", got)
	}

	// An explicit null is not an empty request: it grants nothing and keeps the
	// backend unready (KOSD-C-107).
	nullDocument := strings.Replace(document, `[{"group": "widgets.example.test", "resource": "widgets"}]`, `null`, 1)
	nullParsed, err := Parse([]byte(nullDocument))
	if err != nil {
		t.Fatalf("parse the null form: %v", err)
	}
	nullLoaded, err := nullParsed.Load()
	if err != nil {
		t.Fatalf("load the null form: %v", err)
	}
	nullRuntime := nullLoaded.Contributions.Controllers[0].Runtime
	if !nullLoaded.UsesSharedClassDelete || nullRuntime == nil || !nullRuntime.HasSharedClassDelete || !nullRuntime.SharedClassDeleteInvalid {
		t.Fatalf("null runtime = %+v (uses %v), want a present invalid request", nullRuntime, nullLoaded.UsesSharedClassDelete)
	}
}
