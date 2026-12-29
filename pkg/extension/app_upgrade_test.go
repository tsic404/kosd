package extension

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/windowrouting"
	"github.com/tsic404/kosd/pkg/write"
)

const testConsoleOrigin = "https://console.example"

// versionedAppDeclaration carries one window application plus a page, a setting
// and an object class whose identities distinguish two versions.
func versionedAppDeclaration(identifier, version, classKind, pageID, settingID string, apps ...App) Declaration {
	return Declaration{
		Identifier: identifier,
		Version:    version,
		APIGroup:   "widgets.example.test",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: "widgets.example.test", Kind: classKind, Resource: strings.ToLower(classKind) + "s",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Pages: []Page{{
				ID: pageID, Title: pageID, Location: "panel",
				ReadOnly: true, ReadOnlyReason: "只读展示",
				Items: []PageItem{{ID: pageID, Label: pageID, Source: PageSourceLocal, Store: pageID}},
			}},
			Settings: []Setting{{ID: settingID, Scope: SettingScopeCluster, Writer: SettingWriterUser, Editable: true}},
			Apps:     apps,
		},
	}
}

// windowEntryApp builds one window application outside the console host.
func windowEntryApp(id, version, origin string, permissions ...string) App {
	return App{
		ID:      id,
		Name:    strings.ToUpper(id),
		Version: version,
		Icon:    origin + "icon.svg",
		Entry:   origin,
		Window: AppWindow{
			Width: 1024, Height: 720, MinWidth: 640, MinHeight: 480,
			Resizable: true, Mode: AppWindowSingle, DefaultState: AppStateNormal,
		},
		Permissions: permissions,
	}
}

// registeredVersion projects one evaluated result into the inventory a later
// upgrade pass reads as the active version.
func registeredVersion(identifier, version string, result ComponentResult) Registered {
	return Registered{
		Identifier:       identifier,
		Version:          version,
		FrameworkVersion: result.FrameworkVersion,
		Permissions:      append([]Permission(nil), result.Permissions...),
		Contributions:    result.Contributions,
		Dependencies:     result.Dependencies,
		Retention:        result.Retention,
		Served:           true,
		ServedKnown:      true,
		EdgesRecorded:    true,
		Digest:           result.Digest,
	}
}

// TestEvaluate__keeps_the_active_version_when_the_upgrade_app_is_invalid pins
// KOSD-C-73:19 and KOSD-C-130: an invalid App declaration in a candidate fails
// the upgrade, publishes none of the candidate's contributions and keeps the
// active version's applications, page, setting and origin claim, while the
// diagnostic names the candidate artifact version.
func TestEvaluate__keeps_the_active_version_when_the_upgrade_app_is_invalid(t *testing.T) {
	store := newTestClaimStore(nil)
	active := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	activeRequest := packageRequest(t, "files", active, time.Now())
	activeRequest.UID = "comp-files"
	first := EvaluateWithOptions(context.Background(), []Request{activeRequest}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if result := first.Components[0]; result.Phase != PhaseReady {
		t.Fatalf("active version = %s/%s (%v), want Ready", result.Phase, result.Reason, result.Problems)
	}
	previous := registeredVersion("demo.files", "1.0.0", first.Components[0])

	candidate := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	candidateRequest := packageRequest(t, "files", candidate, time.Now().Add(time.Second))
	candidateRequest.UID = "comp-files"
	upgrade := EvaluateWithOptions(context.Background(), []Request{candidateRequest}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
		Previous:          map[string]Registered{"files": previous},
	})
	result := upgrade.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("upgrade result = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("message = %q, want the candidate version and the invalid permission name", result.Message)
	}
	if result.Version != "1.0.0" || result.Digest != previous.Digest {
		t.Fatalf("result serves %s/%s, want the active version %s/%s", result.Version, result.Digest, previous.Version, previous.Digest)
	}
	if len(result.Contributions.Pages) != 1 || result.Contributions.Pages[0].ID != "v1-page" {
		t.Fatalf("pages = %+v, want the active version's page", result.Contributions.Pages)
	}
	if len(result.Contributions.Settings) != 1 || result.Contributions.Settings[0].ID != "v1-setting" {
		t.Fatalf("settings = %+v, want the active version's setting", result.Contributions.Settings)
	}

	registry := upgrade.Registry
	apps := registry.Apps()
	if len(apps) != 1 || apps[0].Manifest.ID != "files" || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != previous.Digest {
		t.Fatalf("registry apps = %+v, want the active version's application", apps)
	}
	if _, found := registry.PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active version's page left the projection")
	}
	if _, found := registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := registry.Setting("v1-setting"); !found {
		t.Fatal("the active version's setting left the projection")
	}
	if _, found := registry.Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	if origin, ok := registry.AppOrigin("demo.files", "files"); !ok || origin != "https://files-v1.example" {
		t.Fatalf("AppOrigin = (%q, %v), want https://files-v1.example", origin, ok)
	}

	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.ComponentUID != "comp-files" || claim.AppID != "files" ||
		claim.State != "active" || claim.PackageDigest != previous.Digest {
		t.Fatalf("active claim = %+v (present %v), want the active version's claim", claim, present)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed")
	}
}

// TestEvaluate__names_the_candidate_version_on_a_first_install_app_failure
// keeps KOSD-C-73:18 unchanged: without an active version the valid classes
// activate, the invalid App contributes no window and the diagnostic names the
// artifact version and the rejected permission name.
func TestEvaluate__names_the_candidate_version_on_a_first_install_app_failure(t *testing.T) {
	store := newTestClaimStore(nil)
	declaration := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "page", "setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	request := packageRequest(t, "files", declaration, time.Now())
	request.UID = "comp-files"
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("first install = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("message = %q, want the artifact version and the invalid permission name", result.Message)
	}
	if len(assessment.Registry.Apps()) != 0 {
		t.Fatalf("apps = %+v, want no application from the invalid entry", assessment.Registry.Apps())
	}
	if _, found := assessment.Registry.PageFor("page", write.RoleMember); !found {
		t.Fatal("the valid page did not activate on first install")
	}
	if _, found := assessment.Registry.Setting("setting"); !found {
		t.Fatal("the valid setting did not activate on first install")
	}
	if !assessment.Registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the valid object class did not activate on first install")
	}
	if assessment.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("an object class outside the package was published")
	}
	if len(store.claims) != 0 {
		t.Fatalf("claims = %+v, want none for the rejected application", store.claims)
	}
}

// TestInstall__keeps_the_active_version_when_the_upgrade_app_is_invalid runs
// the install pass: an active version keeps its applications, page, setting,
// inventory, provider registration and origin claim across a failed upgrade,
// then hands over to the corrected version (KOSD-C-73:19, KOSD-C-130).
func TestInstall__keeps_the_active_version_when_the_upgrade_app_is_invalid(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1Declaration := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2Declaration := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	v3Declaration := versionedAppDeclaration("demo.files", "3.0.0", "Notebook", "v3-page", "v3-setting",
		windowEntryApp("files", "3.0.0", "https://files-v3.example/", "notifications"))

	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1Declaration)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2Declaration)
	v3Digest := publishUpgradePackage(t, artifacts, "test://files-v3", v3Declaration)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}

	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("first install: %v", err)
	}
	if result, found := installation.Component("files"); !found || result.Phase != PhaseReady {
		t.Fatalf("first install = %+v (found %v), want Ready", result, found)
	}
	active := installation.Registry().Apps()
	if len(active) != 1 || active[0].Manifest.Version != "1.0.0" || active[0].Digest != v1Digest {
		t.Fatalf("active applications = %+v, want the 1.0.0 application", active)
	}
	if claim := store.claims["https://files-v1.example"]; claim.State != "active" || claim.PackageDigest != v1Digest {
		t.Fatalf("active claim = %+v, want the 1.0.0 claim", claim)
	}
	rawInventory := func() string {
		object, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
			Get(ctx, ContributionName("uid-files"), metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read inventory object: %v", err)
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		return encoded
	}
	beforeInventory := rawInventory()

	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("failed upgrade = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("message = %q, want the candidate version and the invalid permission name", result.Message)
	}
	condition := gateCondition(gateConditions(t, client, "files"), ConditionContributionsLoaded)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonContributionFailed {
		t.Fatalf("ContributionsLoaded = %+v, want False/%s", condition, ReasonContributionFailed)
	}
	if !strings.Contains(condition.Message, "2.0.0") || !strings.Contains(condition.Message, `"camera"`) {
		t.Fatalf("condition message = %q, want the candidate version and the invalid permission name", condition.Message)
	}

	apps := installation.Registry().Apps()
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" || apps[0].Digest != v1Digest ||
		apps[0].Manifest.Entry != "https://files-v1.example/" {
		t.Fatalf("applications after failed upgrade = %+v, want the 1.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	claim := store.claims["https://files-v1.example"]
	if claim.State != "active" || claim.PackageDigest != v1Digest || claim.AppID != "files" {
		t.Fatalf("active claim after failed upgrade = %+v, want the 1.0.0 claim", claim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed")
	}
	if after := rawInventory(); after != beforeInventory {
		t.Fatalf("failed upgrade changed the served inventory:\nbefore %s\nafter  %s", beforeInventory, after)
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" {
		t.Fatalf("inventory = %+v, want the 1.0.0 facts", stored)
	}
	provider, err := client.Resource(installProviderResource).Get(ctx, "files", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if version, _, _ := unstructured.NestedString(provider.Object, "spec", "version"); version != "1.0.0" {
		t.Fatalf("provider version = %q, want 1.0.0", version)
	}

	setUpgradePackage(t, installer, "files", "test://files-v3", v3Digest)
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("corrected upgrade: %v", err)
	}
	if result, found := installation.Component("files"); !found || result.Phase != PhaseReady {
		t.Fatalf("corrected upgrade = %+v (found %v), want Ready", result, found)
	}
	apps = installation.Registry().Apps()
	if len(apps) != 1 || apps[0].Manifest.Version != "3.0.0" || apps[0].Digest != v3Digest ||
		apps[0].Manifest.Entry != "https://files-v3.example/" {
		t.Fatalf("applications after corrected upgrade = %+v, want the 3.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v3-page", write.RoleMember); !found {
		t.Fatal("the corrected page was not published")
	}
	if _, found := installation.Registry().Setting("v3-setting"); !found {
		t.Fatal("the corrected setting was not published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Notebook") {
		t.Fatal("the corrected object class was not published")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class stayed in the projection")
	}
	if claim := store.claims["https://files-v3.example"]; claim.State != "active" || claim.PackageDigest != v3Digest {
		t.Fatalf("corrected claim = %+v, want the 3.0.0 claim", claim)
	}
	if _, present := store.claims["https://files-v1.example"]; present {
		t.Fatal("the replaced version's claim was kept")
	}
}

// setUpgradePackage edits a stored component to name another package.
func setUpgradePackage(t *testing.T, installer *Installer, name, reference, digest string) {
	t.Helper()
	editUpgradeComponent(t, installer, name, func(object *unstructured.Unstructured) {
		if err := unstructured.SetNestedField(object.Object, reference, "spec", "package", "reference"); err != nil {
			t.Fatalf("set package reference: %v", err)
		}
		if err := unstructured.SetNestedField(object.Object, digest, "spec", "package", "digest"); err != nil {
			t.Fatalf("set package digest: %v", err)
		}
	})
}

// TestEvaluate__keeps_the_active_version_when_an_upgrade_app_omits_a_required_field
// pins KOSD-C-73:19 for a required App field the package still refuses: the
// upgrade keeps the active version, its claim and its contributions, while
// none of the candidate's valid entries or origins are published.
func TestEvaluate__keeps_the_active_version_when_an_upgrade_app_omits_a_required_field(t *testing.T) {
	store := newTestClaimStore(nil)
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	active := requestFromDeclaration(t, "files", "comp-files", v1, time.Now())
	first := EvaluateWithOptions(context.Background(), []Request{active}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if result := first.Components[0]; result.Phase != PhaseReady {
		t.Fatalf("active version = %s/%s (%v), want Ready", result.Phase, result.Reason, result.Problems)
	}
	previous := registeredVersion("demo.files", "1.0.0", first.Components[0])

	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://viewer-v2.example/", "notifications"))
	content, digest := packWithManifestEdit(t, v2, omitAppWindowField(0, "resizable"))
	candidate := requestForPackage("files", "comp-files", "test://files-v2", digest, content, time.Now().Add(time.Second))
	if _, err := candidate.Package.Verify(); !errors.Is(err, ErrDeclaration) {
		t.Fatalf("verify missing field = %v, want the package still refused as an invalid declaration", err)
	}
	upgrade := EvaluateWithOptions(context.Background(), []Request{candidate}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
		Previous:          map[string]Registered{"files": previous},
	})
	result := upgrade.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("upgrade result = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") ||
		!strings.Contains(result.Message, ClassApps) {
		t.Fatalf("message = %q, want the candidate version, the missing field and its App class", result.Message)
	}
	if result.Version != "1.0.0" || result.Digest != previous.Digest {
		t.Fatalf("result serves %s/%s, want the active version %s/%s", result.Version, result.Digest, previous.Version, previous.Digest)
	}
	registry := upgrade.Registry
	if apps := registry.AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != previous.Digest {
		t.Fatalf("applications = %+v, want the active version's application only", apps)
	}
	if _, found := registry.PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active version's page left the projection")
	}
	if _, found := registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := registry.Setting("v1-setting"); !found {
		t.Fatal("the active version's setting left the projection")
	}
	if _, found := registry.Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.ComponentUID != "comp-files" || claim.AppID != "files" ||
		claim.State != windowrouting.OriginActive || claim.PackageDigest != previous.Digest {
		t.Fatalf("active claim = %+v (present %v), want the active version's claim", claim, present)
	}
	for origin := range store.claims {
		if origin == "https://files-v2.example" || origin == "https://viewer-v2.example" {
			t.Fatalf("candidate origin %s was claimed", origin)
		}
	}
}

// TestEvaluate__names_the_candidate_version_when_a_first_install_app_omits_a_required_field
// keeps KOSD-C-73:18 unchanged for a missing App field: the valid classes load,
// the invalid App has no window or claim, and the diagnostic names the version
// and field.
func TestEvaluate__names_the_candidate_version_when_a_first_install_app_omits_a_required_field(t *testing.T) {
	store := newTestClaimStore(nil)
	declaration := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "page", "setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	content, digest := packWithManifestEdit(t, declaration, omitAppWindowField(0, "resizable"))
	request := requestForPackage("files", "comp-files", "test://files-v2", digest, content, time.Now())
	if _, err := request.Package.Verify(); !errors.Is(err, ErrDeclaration) {
		t.Fatalf("verify missing field = %v, want the package still refused as an invalid declaration", err)
	}
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("first install = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") ||
		!strings.Contains(result.Message, ClassApps) {
		t.Fatalf("message = %q, want the artifact version, the missing field and its App class", result.Message)
	}
	if len(assessment.Registry.Apps()) != 0 {
		t.Fatalf("apps = %+v, want no application from the invalid entry", assessment.Registry.Apps())
	}
	if _, found := assessment.Registry.PageFor("page", write.RoleMember); !found {
		t.Fatal("the valid page did not activate on first install")
	}
	if _, found := assessment.Registry.Setting("setting"); !found {
		t.Fatal("the valid setting did not activate on first install")
	}
	if !assessment.Registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the valid object class did not activate on first install")
	}
	if assessment.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("an object class outside the package was published")
	}
	if len(store.claims) != 0 {
		t.Fatalf("claims = %+v, want none for the rejected application", store.claims)
	}
}

// TestInstall__keeps_the_active_version_when_an_upgrade_app_omits_a_required_field
// runs the install pass with a required App field missing from the candidate:
// the old version keeps its inventory, Provider, contribution projection and
// origin claim, while the diagnostic names the candidate version and field.
func TestInstall__keeps_the_active_version_when_an_upgrade_app_omits_a_required_field(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://viewer-v2.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Content, v2Digest := packWithManifestEdit(t, v2, omitAppWindowField(0, "resizable"))
	artifacts["test://files-v2"] = v2Content

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("failed upgrade = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") ||
		!strings.Contains(result.Message, ClassApps) {
		t.Fatalf("message = %q, want the candidate version, missing field and App class", result.Message)
	}
	condition := gateCondition(gateConditions(t, client, "files"), ConditionContributionsLoaded)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonContributionFailed ||
		!strings.Contains(condition.Message, "2.0.0") || !strings.Contains(condition.Message, "resizable") {
		t.Fatalf("ContributionsLoaded = %+v, want False/%s naming 2.0.0 and resizable", condition, ReasonContributionFailed)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("applications after failed upgrade = %+v, want the 1.0.0 application only", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.State != windowrouting.OriginActive || claim.PackageDigest != v1Digest || claim.AppID != "files" {
		t.Fatalf("active claim after failed upgrade = %+v (present %v), want the 1.0.0 claim", claim, present)
	}
	for origin, storedClaim := range store.claims {
		if origin == "https://files-v2.example" || origin == "https://viewer-v2.example" {
			t.Fatalf("candidate origin %s was claimed: %+v", origin, storedClaim)
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" {
		t.Fatalf("inventory = %+v, want the 1.0.0 facts", stored)
	}
	provider, err := client.Resource(installProviderResource).Get(ctx, "files", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if version, _, _ := unstructured.NestedString(provider.Object, "spec", "version"); version != "1.0.0" {
		t.Fatalf("provider version = %q, want 1.0.0", version)
	}
}

// TestEvaluate__keeps_the_active_version_when_an_upgrade_app_conflicts_on_an_origin
// pins KOSD-C-130's atomic replacement: an origin conflict rejects the whole
// upgrade, leaving the old App, claim and other contributions in service and
// publishing neither candidate pages, classes nor the candidate's other valid
// applications.
func TestEvaluate__keeps_the_active_version_when_an_upgrade_app_conflicts_on_an_origin(t *testing.T) {
	store := newTestClaimStore(nil)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	filesV1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	other := versionedAppDeclaration("demo.other", "1.0.0", "Thing", "other-page", "other-setting",
		windowEntryApp("other", "1.0.0", "https://files-v2.example/", "notifications"))
	filesActive := requestFromDeclaration(t, "files", "comp-files", filesV1, base)
	otherActive := requestFromDeclaration(t, "other", "comp-other", other, base.Add(time.Second))
	baseline := EvaluateWithOptions(context.Background(), []Request{filesActive, otherActive}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	for _, component := range baseline.Components {
		if component.Phase != PhaseReady {
			t.Fatalf("baseline component %s = %s/%s (%v), want Ready", component.Name, component.Phase, component.Reason, component.Problems)
		}
	}
	previous := map[string]Registered{
		"files": registeredVersion("demo.files", "1.0.0", evaluatedComponent(t, baseline, "files")),
		"other": registeredVersion("demo.other", "1.0.0", evaluatedComponent(t, baseline, "other")),
	}

	filesV2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://viewer-v2.example/", "notifications"))
	filesCandidate := requestFromDeclaration(t, "files", "comp-files", filesV2, base.Add(3*time.Second))
	otherAgain := requestFromDeclaration(t, "other", "comp-other", other, base.Add(time.Second))
	upgrade := EvaluateWithOptions(context.Background(), []Request{filesCandidate, otherAgain}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
		Previous:          previous,
	})
	filesResult := evaluatedComponent(t, upgrade, "files")
	if filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed {
		t.Fatalf("files upgrade = %s/%s (%v), want Degraded/%s", filesResult.Phase, filesResult.Reason, filesResult.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(filesResult.Message, "2.0.0") ||
		!strings.Contains(filesResult.Message, "https://files-v2.example") ||
		!strings.Contains(filesResult.Message, "demo.other/other") {
		t.Fatalf("message = %q, want the candidate version, conflicting origin and owning application", filesResult.Message)
	}
	if filesResult.Version != "1.0.0" || filesResult.Digest != previous["files"].Digest {
		t.Fatalf("files result serves %s/%s, want the active version", filesResult.Version, filesResult.Digest)
	}
	if otherResult := evaluatedComponent(t, upgrade, "other"); otherResult.Phase != PhaseReady {
		t.Fatalf("other component = %s/%s (%v), want Ready", otherResult.Phase, otherResult.Reason, otherResult.Problems)
	}
	registry := upgrade.Registry
	if apps := registry.AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != previous["files"].Digest {
		t.Fatalf("files applications = %+v, want the active version's application only", apps)
	}
	if apps := registry.AppsOf("demo.other"); len(apps) != 1 || apps[0].Manifest.ID != "other" {
		t.Fatalf("other applications = %+v, want the unchanged application", apps)
	}
	if _, found := registry.PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := registry.Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := registry.Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active object class left the projection")
	}
	if registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class was published")
	}
	if !registry.IsServing("widgets.example.test", "Thing") {
		t.Fatal("the unchanged component's object class left the projection")
	}
	oldFilesClaim := store.claims["https://files-v1.example"]
	if oldFilesClaim.State != windowrouting.OriginActive || oldFilesClaim.ComponentUID != "comp-files" ||
		oldFilesClaim.PackageDigest != previous["files"].Digest {
		t.Fatalf("active files claim = %+v, want the 1.0.0 claim", oldFilesClaim)
	}
	otherClaim := store.claims["https://files-v2.example"]
	if otherClaim.State != windowrouting.OriginActive || otherClaim.ComponentUID != "comp-other" ||
		otherClaim.PackageDigest != previous["other"].Digest {
		t.Fatalf("other claim = %+v, want the unchanged component's claim", otherClaim)
	}
	if _, present := store.claims["https://viewer-v2.example"]; present {
		t.Fatal("the candidate's other valid application claimed an origin")
	}
	for origin, claim := range store.claims {
		if claim.ComponentUID == "comp-files" && origin != "https://files-v1.example" {
			t.Fatalf("candidate claim %s = %+v, want no candidate origin recorded", origin, claim)
		}
	}
}

// TestEvaluate__keeps_the_active_version_when_claim_reconciliation_fails_on_an_upgrade
// covers the claim registry refusing the candidate after admission: the same
// whole-upgrade rollback keeps the active version and its claim instead of
// publishing the candidate's pages, settings and classes without its App.
func TestEvaluate__keeps_the_active_version_when_claim_reconciliation_fails_on_an_upgrade(t *testing.T) {
	store := newTestClaimStore(nil)
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	active := requestFromDeclaration(t, "files", "comp-files", v1, time.Now())
	first := EvaluateWithOptions(context.Background(), []Request{active}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if result := first.Components[0]; result.Phase != PhaseReady {
		t.Fatalf("active version = %s/%s (%v), want Ready", result.Phase, result.Reason, result.Problems)
	}
	previous := registeredVersion("demo.files", "1.0.0", first.Components[0])

	// The next claim commit conflicts every retry, so the registry refuses the
	// candidate after the read-only admission preview saw no conflict.
	store.conflicts = 5
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	candidate := requestFromDeclaration(t, "files", "comp-files", v2, time.Now().Add(time.Second))
	upgrade := EvaluateWithOptions(context.Background(), []Request{candidate}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
		Previous:          map[string]Registered{"files": previous},
	})
	result := upgrade.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("upgrade result = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") {
		t.Fatalf("message = %q, want the candidate version", result.Message)
	}
	if result.Version != "1.0.0" || result.Digest != previous.Digest {
		t.Fatalf("result serves %s/%s, want the active version %s/%s", result.Version, result.Digest, previous.Version, previous.Digest)
	}
	if _, found := upgrade.Registry.PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := upgrade.Registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := upgrade.Registry.Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := upgrade.Registry.Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !upgrade.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active object class left the projection")
	}
	if upgrade.Registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class was published")
	}
	apps := upgrade.Registry.AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" || apps[0].Digest != previous.Digest {
		t.Fatalf("applications = %+v, want the active version's application", apps)
	}
	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.State != windowrouting.OriginActive || claim.PackageDigest != previous.Digest {
		t.Fatalf("active claim = %+v (present %v), want the active version's claim", claim, present)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed")
	}
}

// TestInstall__keeps_the_active_version_when_an_upgrade_app_conflicts_on_an_origin
// runs the install pass over a registered competing application: the conflict
// keeps the active files package, its claim, Provider and inventory unchanged
// and publishes none of the candidate's contributions or new claims.
func TestInstall__keeps_the_active_version_when_an_upgrade_app_conflicts_on_an_origin(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	filesV1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	other := versionedAppDeclaration("demo.other", "1.0.0", "Thing", "other-page", "other-setting",
		windowEntryApp("other", "1.0.0", "https://files-v2.example/", "notifications"))
	filesV2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://viewer-v2.example/", "notifications"))
	filesV1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", filesV1)
	otherDigest := publishUpgradePackage(t, artifacts, "test://other-v1", other)
	filesV2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", filesV2)

	otherComponent := gateComponent("other", "uid-other", "test://other-v1", otherDigest, false, ComponentFinalizer)
	otherComponent.SetCreationTimestamp(metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)))
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", filesV1Digest, false, ComponentFinalizer),
		otherComponent,
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	if claim := store.claims["https://files-v2.example"]; claim.ComponentUID != "uid-other" || claim.State != windowrouting.OriginActive {
		t.Fatalf("competing claim = %+v, want the other component's active claim", claim)
	}
	setUpgradePackage(t, installer, "files", "test://files-v2", filesV2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	filesResult, found := installation.Component("files")
	if !found || filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed {
		t.Fatalf("files result = %+v (found %v), want Degraded/%s", filesResult, found, ReasonContributionFailed)
	}
	if !strings.Contains(filesResult.Message, "2.0.0") ||
		!strings.Contains(filesResult.Message, "https://files-v2.example") ||
		!strings.Contains(filesResult.Message, "demo.other/other") {
		t.Fatalf("message = %q, want the candidate version, conflicting origin and owning application", filesResult.Message)
	}
	if otherResult, found := installation.Component("other"); !found || otherResult.Phase != PhaseReady {
		t.Fatalf("other result = %+v (found %v), want Ready", otherResult, found)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != filesV1Digest {
		t.Fatalf("files applications = %+v, want the 1.0.0 application only", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class was published")
	}
	oldFilesClaim := store.claims["https://files-v1.example"]
	if oldFilesClaim.State != windowrouting.OriginActive || oldFilesClaim.ComponentUID != "uid-files" ||
		oldFilesClaim.PackageDigest != filesV1Digest {
		t.Fatalf("active files claim = %+v, want the 1.0.0 claim", oldFilesClaim)
	}
	otherClaim := store.claims["https://files-v2.example"]
	if otherClaim.State != windowrouting.OriginActive || otherClaim.ComponentUID != "uid-other" ||
		otherClaim.PackageDigest != otherDigest {
		t.Fatalf("other claim = %+v, want the unchanged component's claim", otherClaim)
	}
	if _, present := store.claims["https://viewer-v2.example"]; present {
		t.Fatal("the candidate's other valid application claimed an origin")
	}
	for origin, claim := range store.claims {
		if claim.PackageDigest == filesV2Digest {
			t.Fatalf("candidate claim %s = %+v, want no candidate origin recorded", origin, claim)
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != filesV1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" {
		t.Fatalf("inventory = %+v, want the 1.0.0 facts", stored)
	}
	provider, err := client.Resource(installProviderResource).Get(ctx, "files", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if version, _, _ := unstructured.NestedString(provider.Object, "spec", "version"); version != "1.0.0" {
		t.Fatalf("provider version = %q, want 1.0.0", version)
	}
}

// TestInstall__restores_permissions_and_page_projection_from_the_served_inventory
// pins KOSD-C-73:19 together with KOSD-C-18 and KOSD-C-53: the served inventory
// retains the writer sets, read scopes and framework range so a failed upgrade
// restores the exact projection the active version was served under.
func TestInstall__restores_permissions_and_page_projection_from_the_served_inventory(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v1.FrameworkVersion = ">=1.2"
	v1.Permissions = []Permission{{
		Contribution:  "Widget",
		RequiredRole:  "Member",
		ObjectWriters: RoleSet{write.RoleMember},
		ReadScope: ReadScope{
			Groups:     []string{"widgets.example.test"},
			Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
			Namespaces: []string{"team-a"},
		},
	}}
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	first, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("first install: %v", err)
	}
	if result, found := first.Component("files"); !found || result.Phase != PhaseReady {
		t.Fatalf("first install = %+v (found %v), want Ready", result, found)
	}
	assertServedProjection(t, first.Registry())

	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("failed upgrade = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.FrameworkVersion != ">=1.2" || result.Digest != v1Digest {
		t.Fatalf("restored result = version %s framework %s digest %s, want the served 1.0.0", result.Version, result.FrameworkVersion, result.Digest)
	}
	assertServedProjection(t, installation.Registry())

	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.FrameworkVersion != ">=1.2" || len(stored.Permissions) != 1 {
		t.Fatalf("stored inventory = %+v, want the served version, framework range and permissions", stored)
	}
	permission := stored.Permissions[0]
	if permission.Contribution != "Widget" || permission.RequiredRole != "Member" ||
		len(permission.ObjectWriters) != 1 || permission.ObjectWriters[0] != write.RoleMember ||
		len(permission.ReadScope.Namespaces) != 1 || permission.ReadScope.Namespaces[0] != "team-a" {
		t.Fatalf("stored permission = %+v, want the declared writer set and read scope", permission)
	}
}

// assertServedProjection checks the active version's declared writer set, read
// scope and API 1.2 page projection after the inventory round trip.
func assertServedProjection(t *testing.T, registry *Registry) {
	t.Helper()
	page, found := registry.PageFor("v1-page", write.RoleMember)
	if !found || !page.Projection12 {
		t.Fatalf("page = %+v (found %v), want the active page with the 1.2 projection", page, found)
	}
	writers, declared := registry.ObjectWriters("widgets.example.test", "Widget")
	if !declared || len(writers) != 1 || writers[0] != write.RoleMember {
		t.Fatalf("object writers = %v (declared %v), want [Member]", writers, declared)
	}
	reads := registry.ReadScopes("demo.files")
	if len(reads) != 1 {
		t.Fatalf("read scopes = %+v, want the declared scope", reads)
	}
	scope := reads[0]
	if scope.RequiredRole != write.RoleMember || len(scope.Namespaces) != 1 || scope.Namespaces[0] != "team-a" {
		t.Fatalf("read scope = %+v, want Member in team-a", scope)
	}
	grants := map[string]bool{}
	for _, grant := range scope.Grants {
		grants[grant.Group+"/"+grant.Kind] = true
	}
	if len(scope.Grants) != 2 || !grants["widgets.example.test/"] || !grants["widgets.example.test/Widget"] {
		t.Fatalf("read grants = %+v, want the group and Widget kind", scope.Grants)
	}
}

// TestInstall__recovers_a_legacy_inventory_version_from_the_provider pins
// KOSD-C-73:19 for an inventory written before versions were recorded: the
// existing Provider supplies the served version, so a dependent constrained to
// >=1.0.0 stays active while a failed candidate is not published.
func TestInstall__recovers_a_legacy_inventory_version_from_the_provider(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	filesV1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	filesV2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	keeper := Declaration{
		Identifier: "demo.keeper",
		Version:    "1.0.0",
		APIGroup:   "keepers.example.test",
		Dependencies: Dependencies{Components: []ComponentRequirement{{
			Identifier: "demo.files", Versions: ">=1.0.0",
		}}},
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: "keepers.example.test", Kind: "Keeper", Resource: "keepers",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Pages: []Page{{
				ID: "keeper-page", Title: "Keeper", Location: "panel", ReadOnly: true, ReadOnlyReason: "只读展示",
				Items: []PageItem{{ID: "keeper-page", Label: "Keeper", Source: PageSourceLocal, Store: "keeper-page"}},
			}},
			Settings: []Setting{{ID: "keeper-setting", Scope: SettingScopeCluster, Writer: SettingWriterUser, Editable: true}},
		},
	}
	filesV1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", filesV1)
	filesV2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", filesV2)
	keeperDigest := publishUpgradePackage(t, artifacts, "test://keeper", keeper)

	legacy := Registered{
		Identifier:    "demo.files",
		Contributions: filesV1.Contributions,
		Dependencies:  filesV1.Dependencies,
		Retention:     filesV1.Retention,
		Digest:        filesV1Digest,
	}
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v2", filesV2Digest, false, ComponentFinalizer),
		gateComponent("files-keeper", "uid-keeper", "test://keeper", keeperDigest, false, ComponentFinalizer),
		newProvider("files", "uid-files", "files", map[string]any{"version": "1.0.0"}, map[string]string{
			"managed-by": "kosd",
		}),
		gateBaselineInventory(t, "uid-files", legacy),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	filesResult, found := installation.Component("files")
	if !found || filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed {
		t.Fatalf("files result = %+v (found %v), want Degraded/%s", filesResult, found, ReasonContributionFailed)
	}
	if filesResult.Version != "1.0.0" || filesResult.Digest != filesV1Digest {
		t.Fatalf("files result serves %s/%s, want the recovered 1.0.0", filesResult.Version, filesResult.Digest)
	}
	if !strings.Contains(filesResult.Message, "2.0.0") || !strings.Contains(filesResult.Message, `"camera"`) {
		t.Fatalf("message = %q, want the candidate version and invalid permission", filesResult.Message)
	}
	keeperResult, found := installation.Component("files-keeper")
	if !found || keeperResult.Phase != PhaseReady {
		t.Fatalf("dependent = %+v (found %v), want Ready on the recovered version", keeperResult, found)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active version's page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	if !installation.Registry().IsServing("keepers.example.test", "Keeper") {
		t.Fatal("the dependent's object class lost service")
	}
	if _, found := installation.Registry().PageFor("keeper-page", write.RoleMember); !found {
		t.Fatal("the dependent's page lost service")
	}
	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.ComponentUID != "uid-files" || claim.PackageDigest != filesV1Digest ||
		claim.State != windowrouting.OriginActive {
		t.Fatalf("active claim = %+v (present %v), want the recovered version's claim", claim, present)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed")
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != filesV1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" {
		t.Fatalf("inventory = %+v, want the recovered 1.0.0 facts", stored)
	}
	provider, err := client.Resource(installProviderResource).Get(ctx, "files", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if version, _, _ := unstructured.NestedString(provider.Object, "spec", "version"); version != "1.0.0" {
		t.Fatalf("provider version = %q, want the recovered 1.0.0", version)
	}
}

// TestInstall__treats_a_recreated_component_as_a_first_install pins the UID
// boundary: when a component is deleted and recreated under the same name with
// a new UID between the pass's two reads, the old inventory is not reused as
// its active version, so the new UID follows first-install behaviour and does
// not inherit the old contributions or claim.
func TestInstall__treats_a_recreated_component_as_a_first_install(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "old-page", "old-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "new-page", "new-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Content, v2Digest := packWithManifestEdit(t, v2, omitAppWindowField(0, "resizable"))
	artifacts["test://files-v2"] = v2Content

	oldObject := gateComponent("files", "uid-old", "test://files-v1", v1Digest, false, ComponentFinalizer)
	oldObject.SetCreationTimestamp(metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)))
	oldInventory := gateInventory(t, "uid-old", Registered{
		Identifier:    "demo.files",
		Version:       "1.0.0",
		Contributions: v1.Contributions,
		Dependencies:  v1.Dependencies,
		Retention:     v1.Retention,
		Digest:        v1Digest,
	})
	newObject := gateComponent("files", "uid-new", "test://files-v2", v2Digest, false, ComponentFinalizer)
	client := newInstallCluster(t, []runtime.Object{newObject, oldInventory})
	listedOld := false
	client.PrependReactor("list", "systemcomponents", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if listedOld {
			return false, nil, nil
		}
		listedOld = true
		return true, &unstructured.UnstructuredList{
			Object: map[string]any{"apiVersion": oldObject.GetAPIVersion(), "kind": "SystemComponentList"},
			Items:  []unstructured.Unstructured{*oldObject.DeepCopy()},
		}, nil
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("recreated component = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "2.0.0" || result.Digest != v2Digest {
		t.Fatalf("recreated component serves %s/%s, want first-install candidate 2.0.0/%s", result.Version, result.Digest, v2Digest)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") {
		t.Fatalf("message = %q, want the candidate version and missing field", result.Message)
	}
	if _, found := installation.Registry().PageFor("new-page", write.RoleMember); !found {
		t.Fatal("the new UID's page did not activate as a first install")
	}
	if _, found := installation.Registry().PageFor("old-page", write.RoleMember); found {
		t.Fatal("the recreated component inherited the old UID's page")
	}
	if _, found := installation.Registry().Setting("new-setting"); !found {
		t.Fatal("the new UID's setting did not activate as a first install")
	}
	if _, found := installation.Registry().Setting("old-setting"); found {
		t.Fatal("the recreated component inherited the old UID's setting")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the new UID's object class did not activate as a first install")
	}
	if installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the recreated component inherited the old UID's object class")
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 0 {
		t.Fatalf("recreated applications = %+v, want no inherited application", apps)
	}
	for origin, claim := range store.claims {
		if claim.ComponentUID == "uid-new" || claim.PackageDigest == v1Digest || claim.PackageDigest == v2Digest {
			t.Fatalf("claim %s = %+v, want no inherited or candidate claim for the new UID", origin, claim)
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-new"))
	if err != nil || !found {
		t.Fatalf("read new inventory: found %v err %v", found, err)
	}
	if stored.Version != "2.0.0" || stored.Digest != v2Digest || len(stored.Contributions.Pages) != 1 ||
		stored.Contributions.Pages[0].ID != "new-page" {
		t.Fatalf("new inventory = %+v, want the first-install candidate facts", stored)
	}
	oldStored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-old"))
	if err != nil || !found {
		t.Fatalf("read old inventory: found %v err %v", found, err)
	}
	if oldStored.Version != "1.0.0" || len(oldStored.Contributions.Pages) != 1 ||
		oldStored.Contributions.Pages[0].ID != "old-page" {
		t.Fatalf("old inventory = %+v, want the old UID's facts untouched", oldStored)
	}
}

// TestEvaluate__keeps_the_active_version_when_an_upgrade_app_field_has_the_wrong_type
// pins KOSD-C-73:19 for an App field whose JSON value has the wrong type: the
// upgrade keeps the active version, its contributions, claim and registry
// entries while the diagnostic names the candidate version and the field.
func TestEvaluate__keeps_the_active_version_when_an_upgrade_app_field_has_the_wrong_type(t *testing.T) {
	store := newTestClaimStore(nil)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	active := requestFromDeclaration(t, "files", "comp-files", v1, base)
	first := EvaluateWithOptions(context.Background(), []Request{active}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if result := first.Components[0]; result.Phase != PhaseReady {
		t.Fatalf("active version = %s/%s (%v), want Ready", result.Phase, result.Reason, result.Problems)
	}
	previous := registeredVersion("demo.files", "1.0.0", first.Components[0])
	updatesBefore := store.updates
	historyBefore := len(store.history)

	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	content, digest := packWithManifestEdit(t, v2, setAppWindowFieldValue(0, "resizable", "yes"))
	candidate := requestForPackage("files", "comp-files", "test://files-v2", digest, content, base.Add(time.Second))
	if _, err := candidate.Package.Verify(); !errors.Is(err, ErrDeclaration) {
		t.Fatalf("verify wrong field type = %v, want the package still refused as an invalid declaration", err)
	}
	upgrade := EvaluateWithOptions(context.Background(), []Request{candidate}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
		Previous:          map[string]Registered{"files": previous},
	})
	result := upgrade.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("upgrade result = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") ||
		!strings.Contains(result.Message, "contributions.apps[0]") {
		t.Fatalf("message = %q, want the candidate version, the field path and the App class", result.Message)
	}
	if result.Version != "1.0.0" || result.Digest != previous.Digest {
		t.Fatalf("result serves %s/%s, want the active version %s/%s", result.Version, result.Digest, previous.Version, previous.Digest)
	}
	registry := upgrade.Registry
	if apps := registry.AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != previous.Digest {
		t.Fatalf("applications = %+v, want the active version's application only", apps)
	}
	if _, found := registry.PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active version's page left the projection")
	}
	if _, found := registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := registry.Setting("v1-setting"); !found {
		t.Fatal("the active version's setting left the projection")
	}
	if _, found := registry.Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.State != windowrouting.OriginActive || claim.PackageDigest != previous.Digest {
		t.Fatalf("active claim = %+v (present %v), want the active version's claim", claim, present)
	}
	if store.updates != updatesBefore || len(store.history) != historyBefore {
		t.Fatalf("claim commits = %d (history %d), want no commit for a rejected upgrade", store.updates, len(store.history))
	}
	for origin := range store.claims {
		if strings.Contains(origin, "files-v2") {
			t.Fatalf("candidate origin %s was claimed", origin)
		}
	}
}

// TestEvaluate__keeps_valid_classes_when_a_first_install_app_field_has_the_wrong_type
// keeps KOSD-C-73:18 unchanged for a wrong App field type: the package stays
// refused, the valid classes and valid App entries activate, and the
// diagnostic names the candidate version, field and class.
func TestEvaluate__keeps_valid_classes_when_a_first_install_app_field_has_the_wrong_type(t *testing.T) {
	store := newTestClaimStore(nil)
	declaration := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "page", "setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://viewer-v2.example/", "notifications"))
	content, digest := packWithManifestEdit(t, declaration, setAppWindowFieldValue(0, "resizable", "yes"))
	request := requestForPackage("files", "comp-files", "test://files-v2", digest, content, time.Now())
	if _, err := request.Package.Verify(); !errors.Is(err, ErrDeclaration) {
		t.Fatalf("verify wrong field type = %v, want the package still refused as an invalid declaration", err)
	}
	assessment := EvaluateWithOptions(context.Background(), []Request{request}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("first install = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") ||
		!strings.Contains(result.Message, "contributions.apps[0]") {
		t.Fatalf("message = %q, want the artifact version, field path and App class", result.Message)
	}
	if apps := assessment.Registry.AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.ID != "viewer" ||
		apps[0].Manifest.Entry != "https://viewer-v2.example/" {
		t.Fatalf("applications = %+v, want only the valid viewer entry", apps)
	}
	if _, found := assessment.Registry.PageFor("page", write.RoleMember); !found {
		t.Fatal("the valid page did not activate on first install")
	}
	if _, found := assessment.Registry.Setting("setting"); !found {
		t.Fatal("the valid setting did not activate on first install")
	}
	if !assessment.Registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the valid object class did not activate on first install")
	}
	if assessment.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("an object class outside the package was published")
	}
	if claim := store.claims["https://viewer-v2.example"]; claim.State != windowrouting.OriginActive || claim.AppID != "viewer" {
		t.Fatalf("viewer claim = %+v, want the valid entry's active claim", claim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the invalid entry claimed its origin")
	}
}

// TestInstall__keeps_the_active_version_when_an_upgrade_app_field_has_the_wrong_type
// runs the install pass with a wrong App field type: the active version keeps
// its application, inventory, Provider and claim while the diagnostic names
// the candidate version and field; none of the candidate contributions publish.
func TestInstall__keeps_the_active_version_when_an_upgrade_app_field_has_the_wrong_type(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://viewer-v2.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Content, v2Digest := packWithManifestEdit(t, v2, setAppWindowFieldValue(0, "resizable", "yes"))
	artifacts["test://files-v2"] = v2Content

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("failed upgrade = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "resizable") ||
		!strings.Contains(result.Message, "contributions.apps[0]") {
		t.Fatalf("message = %q, want the candidate version, field path and App class", result.Message)
	}
	condition := gateCondition(gateConditions(t, client, "files"), ConditionContributionsLoaded)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonContributionFailed ||
		!strings.Contains(condition.Message, "2.0.0") || !strings.Contains(condition.Message, "resizable") {
		t.Fatalf("ContributionsLoaded = %+v, want False/%s naming 2.0.0 and resizable", condition, ReasonContributionFailed)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("applications after failed upgrade = %+v, want the 1.0.0 application only", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active version's object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	if claim, present := store.claims["https://files-v1.example"]; !present || claim.State != windowrouting.OriginActive ||
		claim.PackageDigest != v1Digest || claim.AppID != "files" {
		t.Fatalf("active claim = %+v (present %v), want the 1.0.0 claim", claim, present)
	}
	for origin := range store.claims {
		if strings.Contains(origin, "files-v2") || strings.Contains(origin, "viewer-v2") {
			t.Fatalf("candidate origin %s was claimed", origin)
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" ||
		len(stored.Contributions.Apps) != 1 || stored.Contributions.Apps[0].ID != "files" {
		t.Fatalf("inventory = %+v, want the 1.0.0 facts", stored)
	}
	provider, err := client.Resource(installProviderResource).Get(ctx, "files", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if version, _, _ := unstructured.NestedString(provider.Object, "spec", "version"); version != "1.0.0" {
		t.Fatalf("provider version = %q, want 1.0.0", version)
	}
}

// TestEvaluate__writes_no_candidate_claim_when_an_atomic_upgrade_partially_conflicts
// pins KOSD-C-130's whole-component admission: one candidate application's
// origin is free and another's canonical origin collides, so a partial CAS
// would publish the free one. Every committed snapshot must stay free of the
// failed candidate, and the active version keeps its claim and projection.
func TestEvaluate__writes_no_candidate_claim_when_an_atomic_upgrade_partially_conflicts(t *testing.T) {
	store := newTestClaimStore(nil)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	active := requestFromDeclaration(t, "files", "comp-files", v1, base)
	first := EvaluateWithOptions(context.Background(), []Request{active}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
	})
	if result := first.Components[0]; result.Phase != PhaseReady {
		t.Fatalf("active version = %s/%s (%v), want Ready", result.Phase, result.Reason, result.Problems)
	}
	previous := registeredVersion("demo.files", "1.0.0", first.Components[0])
	updatesBefore := store.updates
	historyBefore := len(store.history)

	// The trailing dot keeps the browser-normalized origins distinct during
	// in-memory admission while both canonicalize to the same registry origin.
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"),
		windowEntryApp("viewer", "2.0.0", "https://files-v2.example./", "notifications"))
	candidate := requestFromDeclaration(t, "files", "comp-files", v2, base.Add(time.Second))
	upgrade := EvaluateWithOptions(context.Background(), []Request{candidate}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            store,
		Previous:          map[string]Registered{"files": previous},
	})
	result := upgrade.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("upgrade result = %s/%s (%v), want Degraded/%s", result.Phase, result.Reason, result.Problems, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, "https://files-v2.example") ||
		!strings.Contains(result.Message, "demo.files/files") {
		t.Fatalf("message = %q, want the candidate version, the conflicting origin and its owner", result.Message)
	}
	for _, snapshot := range store.history {
		for origin, claim := range snapshot {
			if claim.PackageDigest == candidate.Package.Digest || strings.Contains(origin, "files-v2") {
				t.Fatalf("committed claim %s = %+v carries the failed candidate", origin, claim)
			}
		}
	}
	if store.updates != updatesBefore || len(store.history) != historyBefore {
		t.Fatalf("claim commits = %d (history %d), want no commit for a partially refused upgrade", store.updates, len(store.history))
	}
	if result.Version != "1.0.0" || result.Digest != previous.Digest {
		t.Fatalf("result serves %s/%s, want the active version", result.Version, result.Digest)
	}
	if apps := upgrade.Registry.AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != previous.Digest {
		t.Fatalf("applications = %+v, want the active version's application only", apps)
	}
	if _, found := upgrade.Registry.PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := upgrade.Registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := upgrade.Registry.Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := upgrade.Registry.Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !upgrade.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active object class left the projection")
	}
	if upgrade.Registry.IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class was published")
	}
	if claim, present := store.claims["https://files-v1.example"]; !present || claim.State != windowrouting.OriginActive ||
		claim.PackageDigest != previous.Digest {
		t.Fatalf("active claim = %+v (present %v), want the active version's claim", claim, present)
	}
}

// TestInstall__keeps_the_served_inventory_and_claim_while_the_claim_registry_is_unreadable
// pins KOSD-C-130's outage boundary: a first-install admission closes while the
// registry cannot be read, but a served version keeps its inventory, window and
// claim instead of a trimmed projection. Once the registry is readable again
// the unchanged package still serves the old window and claim.
func TestInstall__keeps_the_served_inventory_and_claim_while_the_claim_registry_is_unreadable(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	updatesBefore := store.updates
	historyBefore := len(store.history)
	store.readErr = errors.New("injected claim registry outage")
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("upgrade during outage: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("outage result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("message = %q, want the candidate version and invalid permission", result.Message)
	}
	if result.Version != "1.0.0" || result.Digest != v1Digest {
		t.Fatalf("outage serves %s/%s, want the active 1.0.0", result.Version, result.Digest)
	}
	if len(result.Contributions.Apps) != 1 || result.Contributions.Apps[0].ID != "files" {
		t.Fatalf("outage contributions apps = %+v, want the served window", result.Contributions.Apps)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("outage applications = %+v, want the served application", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the served page left the projection during the outage")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published during the outage")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the served object class left the projection during the outage")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published during the outage")
	}
	claim, present := store.claims["https://files-v1.example"]
	if !present || claim.State != windowrouting.OriginActive || claim.PackageDigest != v1Digest || claim.AppID != "files" {
		t.Fatalf("served claim = %+v (present %v), want the 1.0.0 claim", claim, present)
	}
	if store.updates != updatesBefore || len(store.history) != historyBefore {
		t.Fatalf("claim commits = %d (history %d), want none while the registry is unreadable", store.updates, len(store.history))
	}
	for origin := range store.claims {
		if strings.Contains(origin, "files-v2") {
			t.Fatalf("candidate origin %s was claimed during the outage", origin)
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" ||
		len(stored.Contributions.Apps) != 1 || stored.Contributions.Apps[0].ID != "files" {
		t.Fatalf("inventory during outage = %+v, want the served facts with its window", stored)
	}

	// The registry recovers, and the same unchanged package is evaluated
	// again: the served window and claim are still in place.
	store.readErr = nil
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("install after recovery: %v", err)
	}
	result, found = installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("recovered result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.Digest != v1Digest ||
		!strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("recovered result = %+v, want the 1.0.0 served facts naming the 2.0.0 failure", result)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("recovered applications = %+v, want the served application", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the served page was not restored after read recovery")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published after read recovery")
	}
	if claim, present := store.claims["https://files-v1.example"]; !present || claim.State != windowrouting.OriginActive ||
		claim.PackageDigest != v1Digest {
		t.Fatalf("recovered claim = %+v (present %v), want the served claim", claim, present)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed after read recovery")
	}
	stored, found, err = readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read recovered inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || len(stored.Contributions.Apps) != 1 || stored.Contributions.Apps[0].ID != "files" {
		t.Fatalf("recovered inventory = %+v, want the served window preserved", stored)
	}
}

// TestInstall__restores_legacy_inventory_permissions_and_page_projection pins
// KOSD-C-73:19 with KOSD-C-18, KOSD-C-53 and KOSD-C-59: an inventory written
// in the baseline format names only the served artifact's digest, so the
// restored projection recovers its framework range, writer sets (including an
// explicit empty set) and read scope from that verified artifact, and the
// rewritten record round-trips the same facts.
func TestInstall__restores_legacy_inventory_permissions_and_page_projection(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v1.FrameworkVersion = ">=1.2"
	v1.Contributions.ObjectClasses = append(v1.Contributions.ObjectClasses, ObjectClass{
		Group: "widgets.example.test", Kind: "Note", Resource: "notes",
		Versions: []string{"v1"}, Namespaced: true,
	})
	v1.Permissions = []Permission{
		{
			Contribution:  "Widget",
			RequiredRole:  "Member",
			ObjectWriters: RoleSet{write.RoleMember},
			ReadScope: ReadScope{
				Groups:     []string{"widgets.example.test"},
				Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
				Namespaces: []string{"team-a"},
			},
		},
		{
			Contribution:  "Note",
			RequiredRole:  "Member",
			ObjectWriters: RoleSet{},
		},
	}
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)

	legacy := Registered{
		Identifier:    "demo.files",
		Contributions: v1.Contributions,
		Dependencies:  v1.Dependencies,
		Retention:     v1.Retention,
		Digest:        v1Digest,
	}
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v2", v2Digest, false, ComponentFinalizer),
		newProvider("files", "uid-files", "files", map[string]any{"version": "1.0.0"}, map[string]string{"managed-by": "kosd"}),
		gateBaselineInventory(t, "uid-files", legacy),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install over legacy inventory: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("legacy result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.FrameworkVersion != ">=1.2" || result.Digest != v1Digest {
		t.Fatalf("legacy result = version %s framework %s digest %s, want the served 1.0.0", result.Version, result.FrameworkVersion, result.Digest)
	}
	if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("message = %q, want the candidate version and invalid permission", result.Message)
	}
	assertServedProjection(t, installation.Registry())
	writers, declared := installation.Registry().ObjectWriters("widgets.example.test", "Note")
	if !declared || len(writers) != 0 {
		t.Fatalf("Note writers = %v (declared %v), want the explicit empty set declared", writers, declared)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("applications = %+v, want the served 1.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	if claim, present := store.claims["https://files-v1.example"]; !present || claim.State != windowrouting.OriginActive ||
		claim.PackageDigest != v1Digest {
		t.Fatalf("served claim = %+v (present %v), want the recovered version's claim", claim, present)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed")
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.FrameworkVersion != ">=1.2" || stored.Digest != v1Digest ||
		len(stored.Permissions) != 2 || len(stored.Contributions.Apps) != 1 {
		t.Fatalf("stored inventory = %+v, want the recovered version, framework range, permissions and window", stored)
	}
	var noteWriters RoleSet
	noteDeclared := false
	for _, permission := range stored.Permissions {
		if permission.Contribution == "Widget" && (len(permission.ObjectWriters) != 1 || permission.ObjectWriters[0] != write.RoleMember) {
			t.Fatalf("Widget permission = %+v, want [Member]", permission)
		}
		if permission.Contribution == "Note" {
			noteWriters = permission.ObjectWriters
			noteDeclared = true
		}
	}
	if !noteDeclared || noteWriters == nil || len(noteWriters) != 0 {
		t.Fatalf("Note objectWriters = %v (declared %v), want the explicit empty set preserved", noteWriters, noteDeclared)
	}

	// The rewritten inventory is read back on the next pass and keeps the same
	// projection without the legacy artifact lookup.
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("pass over rewritten inventory: %v", err)
	}
	result, found = installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Version != "1.0.0" || result.FrameworkVersion != ">=1.2" {
		t.Fatalf("round-trip result = %+v (found %v), want the served 1.0.0 projection", result, found)
	}
	assertServedProjection(t, installation.Registry())
	if writers, declared := installation.Registry().ObjectWriters("widgets.example.test", "Note"); !declared || len(writers) != 0 {
		t.Fatalf("round-trip Note writers = %v (declared %v), want the explicit empty set declared", writers, declared)
	}
}

// TestInstall__a_failed_legacy_provider_lookup_keeps_other_components_installed
// pins the failure boundary for a legacy inventory: one component's Provider
// lookup failing leaves its record untouched and out of service, while an
// unrelated component still installs in the same pass. Once the lookup
// recovers, the legacy component serves its old version with its claim.
func TestInstall__a_failed_legacy_provider_lookup_keeps_other_components_installed(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		binding *windowrouting.OriginBinding
	}{
		{name: "unbound"},
		{name: "bound", binding: &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			artifacts := MemoryArtifacts{}
			filesV1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
				windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
			filesV2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
				windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
			notes := versionedAppDeclaration("demo.notes", "1.0.0", "Note", "notes-page", "notes-setting")
			filesV1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", filesV1)
			filesV2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", filesV2)
			notesDigest := publishUpgradePackage(t, artifacts, "test://notes-v1", notes)

			legacy := Registered{
				Identifier:    "demo.files",
				Contributions: filesV1.Contributions,
				Dependencies:  filesV1.Dependencies,
				Retention:     filesV1.Retention,
				Digest:        filesV1Digest,
			}
			client := newInstallCluster(t, []runtime.Object{
				gateComponent("files", "uid-files", "test://files-v2", filesV2Digest, false, ComponentFinalizer),
				gateComponent("notes", "uid-notes", "test://notes-v1", notesDigest, false, ComponentFinalizer),
				newProvider("files", "uid-files", "files", map[string]any{"version": "1.0.0"}, map[string]string{"managed-by": "kosd"}),
				gateBaselineInventory(t, "uid-files", legacy),
			})
			failing := true
			client.PrependReactor("get", "providers", func(action clienttesting.Action) (bool, runtime.Object, error) {
				if !failing {
					return false, nil, nil
				}
				get, ok := action.(clienttesting.GetAction)
				if !ok || get.GetName() != "files" {
					return false, nil, nil
				}
				return true, nil, apierrors.NewInternalError(errors.New("injected provider lookup failure"))
			})
			store := newTestClaimStore(map[string]windowrouting.OriginClaim{
				"https://files-v1.example": {
					ComponentUID: "uid-files", PackageDigest: filesV1Digest,
					AppID: "files", State: windowrouting.OriginActive, Binding: testCase.binding,
				},
			})
			installer := &Installer{
				Dynamic:       client,
				Resources:     installResources(),
				Artifacts:     artifacts,
				Status:        &write.Writer{Dynamic: client, Resources: installResources()},
				ConsoleOrigin: testConsoleOrigin,
				Claims:        store,
			}
			installation, err := installer.Install(ctx)
			if err != nil {
				t.Fatalf("install with a failed provider lookup aborted the pass: %v", err)
			}
			filesResult, found := installation.Component("files")
			if !found || filesResult.Phase != PhaseUnavailable || filesResult.Reason != ReasonServedVersionUnavailable {
				t.Fatalf("files result = %+v (found %v), want Unavailable/%s", filesResult, found, ReasonServedVersionUnavailable)
			}
			notesResult, found := installation.Component("notes")
			if !found || notesResult.Phase != PhaseReady {
				t.Fatalf("notes result = %+v (found %v), want Ready", notesResult, found)
			}
			if _, found := installation.Registry().PageFor("notes-page", write.RoleMember); !found {
				t.Fatal("the unrelated component's page did not activate")
			}
			if !installation.Registry().IsServing("widgets.example.test", "Note") {
				t.Fatal("the unrelated component's object class did not activate")
			}
			stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
			if err != nil || !found {
				t.Fatalf("read legacy inventory: found %v err %v", found, err)
			}
			if stored.Version != "" || stored.Digest != filesV1Digest || len(stored.Contributions.Pages) != 1 ||
				stored.Contributions.Pages[0].ID != "v1-page" || len(stored.Contributions.Apps) != 1 ||
				stored.Contributions.Apps[0].ID != "files" {
				t.Fatalf("legacy inventory = %+v, want the untouched served facts", stored)
			}
			failedClaim, present := store.claims["https://files-v1.example"]
			if !present || failedClaim.State != windowrouting.OriginActive || failedClaim.PackageDigest != filesV1Digest ||
				failedClaim.AppID != "files" {
				t.Fatalf("claim during the failure = %+v (present %v), want the served claim active", failedClaim, present)
			}
			if (failedClaim.Binding == nil) != (testCase.binding == nil) ||
				(failedClaim.Binding != nil && *failedClaim.Binding != *testCase.binding) {
				t.Fatalf("claim binding during the failure = %+v, want %+v", failedClaim.Binding, testCase.binding)
			}
			if store.updates != 0 || len(store.history) != 0 {
				t.Fatalf("claim commits = %d (history %d), want no commit while the provider lookup fails", store.updates, len(store.history))
			}
			for origin, claim := range store.claims {
				if claim.PackageDigest == filesV2Digest || strings.Contains(origin, "files-v2") {
					t.Fatalf("candidate claim %s = %+v, want none while the provider lookup fails", origin, claim)
				}
			}

			failing = false
			installation, err = installer.Install(ctx)
			if err != nil {
				t.Fatalf("install after provider recovery: %v", err)
			}
			filesResult, found = installation.Component("files")
			if !found || filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed {
				t.Fatalf("recovered files = %+v (found %v), want Degraded/%s", filesResult, found, ReasonContributionFailed)
			}
			if filesResult.Version != "1.0.0" || filesResult.Digest != filesV1Digest ||
				!strings.Contains(filesResult.Message, "2.0.0") || !strings.Contains(filesResult.Message, `"camera"`) {
				t.Fatalf("recovered files = %+v, want the 1.0.0 served facts naming the 2.0.0 failure", filesResult)
			}
			if notesResult, found := installation.Component("notes"); !found || notesResult.Phase != PhaseReady {
				t.Fatalf("notes after recovery = %+v (found %v), want Ready", notesResult, found)
			}
			if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
				t.Fatal("the recovered version's page did not serve")
			}
			if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
				t.Fatal("the candidate's page was published after recovery")
			}
			if !installation.Registry().IsServing("widgets.example.test", "Widget") {
				t.Fatal("the recovered version's object class did not serve")
			}
			if installation.Registry().IsServing("widgets.example.test", "Gadget") {
				t.Fatal("the candidate's object class was published after recovery")
			}
			recoveredClaim, present := store.claims["https://files-v1.example"]
			if !present || recoveredClaim.State != windowrouting.OriginActive || recoveredClaim.PackageDigest != filesV1Digest {
				t.Fatalf("recovered claim = %+v (present %v), want the served claim", recoveredClaim, present)
			}
			if (recoveredClaim.Binding == nil) != (testCase.binding == nil) ||
				(recoveredClaim.Binding != nil && *recoveredClaim.Binding != *testCase.binding) {
				t.Fatalf("recovered claim binding = %+v, want %+v", recoveredClaim.Binding, testCase.binding)
			}
			if _, present := store.claims["https://files-v2.example"]; present {
				t.Fatal("the candidate's origin was claimed after recovery")
			}
		})
	}
}

// evaluatedComponent returns one evaluated component by name.
func evaluatedComponent(t *testing.T, assessment Assessment, name string) ComponentResult {
	t.Helper()
	for _, component := range assessment.Components {
		if component.Name == name {
			return component
		}
	}
	t.Fatalf("assessment has no component %s", name)
	return ComponentResult{}
}

// requestFromDeclaration packs one declaration into a named install request.
func requestFromDeclaration(t *testing.T, name, uid string, declaration Declaration, created time.Time) Request {
	t.Helper()
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack %s: %v", name, err)
	}
	return requestForPackage(name, uid, "test://"+name, digest, content, created)
}

// requestForPackage builds an install request naming one package artifact.
func requestForPackage(name, uid, reference, digest string, content []byte, created time.Time) Request {
	return Request{
		Name:    name,
		UID:     uid,
		Created: created,
		Package: &Package{Reference: reference, Digest: digest, Content: content},
	}
}

// packWithManifestEdit repacks a declaration after mutating its JSON document,
// so a case can omit a required App field the typed declaration cannot express.
func packWithManifestEdit(t *testing.T, declaration Declaration, edit func(map[string]any)) ([]byte, string) {
	t.Helper()
	encoded, err := json.Marshal(declaration)
	if err != nil {
		t.Fatalf("encode declaration: %v", err)
	}
	document := decodeDocument(t, encoded)
	edit(document)
	content, digest, err := PackManifest(encodeDocument(t, document), nil)
	if err != nil {
		t.Fatalf("pack edited declaration: %v", err)
	}
	return content, digest
}

// omitAppWindowField removes one required window field from the named App.
func omitAppWindowField(index int, field string) func(map[string]any) {
	return func(document map[string]any) {
		apps := document["contributions"].(map[string]any)["apps"].([]any)
		window := apps[index].(map[string]any)["window"].(map[string]any)
		delete(window, field)
	}
}

// setAppWindowFieldValue replaces one App window field with a value the typed
// declaration cannot express, so a case can model a wrong JSON type.
func setAppWindowFieldValue(index int, field string, value any) func(map[string]any) {
	return func(document map[string]any) {
		apps := document["contributions"].(map[string]any)["apps"].([]any)
		window := apps[index].(map[string]any)["window"].(map[string]any)
		window[field] = value
	}
}

// mixedAppFailures turns one App entry into a non-object and removes one
// required window field from another, so the same package carries a broken
// type, a missing field and a valid entry side by side.
func mixedAppFailures(nonObject, missingField int, field string) func(map[string]any) {
	return func(document map[string]any) {
		apps := document["contributions"].(map[string]any)["apps"].([]any)
		apps[nonObject] = "not-an-app"
		window := apps[missingField].(map[string]any)["window"].(map[string]any)
		delete(window, field)
	}
}

// TestInstall__publishes_only_valid_apps_when_a_first_install_mixes_app_failures
// pins KOSD-C-73:18 per entry: a non-object entry must neither abort the
// required-field scan nor let another incomplete entry activate, so only the
// valid App and the other valid contributions publish while the diagnostic
// names the candidate version and both original entries.
func TestInstall__publishes_only_valid_apps_when_a_first_install_mixes_app_failures(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	candidate := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "page", "setting",
		windowEntryApp("broken", "2.0.0", "https://broken-v2.example/", "notifications"),
		windowEntryApp("missing", "2.0.0", "https://missing-v2.example/", "notifications"),
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	content, digest := packWithManifestEdit(t, candidate, mixedAppFailures(0, 1, "resizable"))
	artifacts["test://files-v2"] = content
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v2", digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("first install: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed || contributionsLoaded(result) {
		t.Fatalf("first install = %+v (found %v), want Degraded/%s with ContributionsLoaded=false", result, found, ReasonContributionFailed)
	}
	for _, want := range []string{"2.0.0", "contributions.apps[0]", "contributions.apps[1].window", "resizable"} {
		if !strings.Contains(result.Message, want) {
			t.Fatalf("message = %q, want %q", result.Message, want)
		}
	}
	condition := gateCondition(gateConditions(t, client, "files"), ConditionContributionsLoaded)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonContributionFailed {
		t.Fatalf("ContributionsLoaded = %+v, want False/%s", condition, ReasonContributionFailed)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.ID != "files" ||
		apps[0].Manifest.Entry != "https://files-v2.example/" || apps[0].Digest != digest {
		t.Fatalf("applications = %+v, want only the valid entry", apps)
	}
	if claim, present := store.claims["https://files-v2.example"]; !present || claim.AppID != "files" || claim.PackageDigest != digest {
		t.Fatalf("valid claim = %+v (present %v), want the valid entry's claim", claim, present)
	}
	for _, origin := range []string{"https://broken-v2.example", "https://missing-v2.example"} {
		if _, present := store.claims[origin]; present {
			t.Fatalf("claim %s = %+v, want none for an invalid entry", origin, store.claims[origin])
		}
	}
	if _, found := installation.Registry().PageFor("page", write.RoleMember); !found {
		t.Fatal("the valid page did not activate")
	}
	if _, found := installation.Registry().Setting("setting"); !found {
		t.Fatal("the valid setting did not activate")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the valid object class did not activate")
	}

	// A digest mismatch still refuses the whole package, so the App-local
	// contribution handling cannot mask an unverified artifact.
	wrong := requestForPackage("files", "uid-files", "test://files-v2", "sha256:"+strings.Repeat("0", 64), content, time.Now())
	rejected := EvaluateWithOptions(context.Background(), []Request{wrong}, SupportedFrameworks(), nil, EvaluationOptions{
		ConsoleOrigin:     testConsoleOrigin,
		EnforceAppOrigins: true,
		Claims:            newTestClaimStore(nil),
	})
	if result := rejected.Components[0]; result.Phase != PhaseUnavailable || result.Reason != ReasonDigestMismatch {
		t.Fatalf("digest mismatch = %s/%s, want Unavailable/%s", result.Phase, result.Reason, ReasonDigestMismatch)
	}
	if len(rejected.Registry.Apps()) != 0 || len(rejected.Registry.Pages()) != 0 || len(rejected.Registry.ObjectClasses()) != 0 {
		t.Fatal("a digest mismatch published contributions")
	}
}

// TestInstall__keeps_the_active_version_when_an_upgrade_mixes_app_failures
// pins KOSD-C-73:19 with per-entry isolation: the candidate mixes a non-object
// entry, a missing required field and a valid entry, and the whole candidate —
// its valid App and every other contribution — stays unpublished while the
// active version, its claim and its inventory keep serving.
func TestInstall__keeps_the_active_version_when_an_upgrade_mixes_app_failures(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("broken", "2.0.0", "https://broken-v2.example/", "notifications"),
		windowEntryApp("missing", "2.0.0", "https://missing-v2.example/", "notifications"),
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Content, v2Digest := packWithManifestEdit(t, v2, mixedAppFailures(0, 1, "resizable"))
	artifacts["test://files-v2"] = v2Content

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed || contributionsLoaded(result) {
		t.Fatalf("failed upgrade = %+v (found %v), want Degraded/%s with ContributionsLoaded=false", result, found, ReasonContributionFailed)
	}
	for _, want := range []string{"2.0.0", "contributions.apps[0]", "contributions.apps[1].window", "resizable"} {
		if !strings.Contains(result.Message, want) {
			t.Fatalf("message = %q, want %q", result.Message, want)
		}
	}
	condition := gateCondition(gateConditions(t, client, "files"), ConditionContributionsLoaded)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonContributionFailed {
		t.Fatalf("ContributionsLoaded = %+v, want False/%s", condition, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.Digest != v1Digest {
		t.Fatalf("result serves %s/%s, want the active 1.0.0", result.Version, result.Digest)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("applications = %+v, want the active 1.0.0 application only", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the active page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the active setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the active object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	if claim, present := store.claims["https://files-v1.example"]; !present || claim.State != windowrouting.OriginActive ||
		claim.PackageDigest != v1Digest {
		t.Fatalf("active claim = %+v (present %v), want the 1.0.0 claim", claim, present)
	}
	for origin := range store.claims {
		if strings.Contains(origin, "files-v2") || strings.Contains(origin, "broken-v2") || strings.Contains(origin, "missing-v2") {
			t.Fatalf("candidate origin %s was claimed", origin)
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" ||
		len(stored.Contributions.Apps) != 1 || stored.Contributions.Apps[0].ID != "files" {
		t.Fatalf("inventory = %+v, want the active 1.0.0 facts", stored)
	}
}

// TestInstall__keeps_the_served_origin_when_an_earlier_competitor_claims_it
// pins KOSD-C-130's ownership order: component A, created earlier and admitted
// as a first install this round, claims the origin B's served version still
// holds while B rolls back from an invalid App. B's old window, inventory and
// bound claim stay unchanged, A's conflicting window does not publish, and no
// committed claim snapshot carries the failed candidate digest.
func TestInstall__keeps_the_served_origin_when_an_earlier_competitor_claims_it(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	rival := versionedAppDeclaration("demo.rival", "1.0.0", "Rival", "rival-page", "rival-setting",
		windowEntryApp("rival", "1.0.0", "https://files-v1.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)
	rivalDigest := publishUpgradePackage(t, artifacts, "test://rival", rival)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	claim := store.claims["https://files-v1.example"]
	claim.Binding = &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}
	store.claims["https://files-v1.example"] = claim

	// The competitor exists before the served component and needs its origin.
	rivalObject := gateComponent("rival", "uid-rival", "test://rival", rivalDigest, false, ComponentFinalizer)
	rivalObject.Object["metadata"].(map[string]any)["creationTimestamp"] = "2026-01-01T00:00:00Z"
	if err := client.Tracker().Create(installComponentResource, rivalObject, ""); err != nil {
		t.Fatalf("create the rival component: %v", err)
	}
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	updatesBefore := store.updates
	historyBefore := len(store.history)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("upgrade with a competitor: %v", err)
	}

	rivalResult, found := installation.Component("rival")
	if !found || rivalResult.Phase != PhaseDegraded || rivalResult.Reason != ReasonContributionFailed {
		t.Fatalf("rival result = %+v (found %v), want Degraded/%s", rivalResult, found, ReasonContributionFailed)
	}
	if !strings.Contains(rivalResult.Message, "files-v1.example") || !strings.Contains(rivalResult.Message, "demo.files/files") {
		t.Fatalf("rival message = %q, want the conflicting origin and its owner", rivalResult.Message)
	}
	if apps := installation.Registry().AppsOf("demo.rival"); len(apps) != 0 {
		t.Fatalf("rival applications = %+v, want the conflicting window unpublished", apps)
	}

	filesResult, found := installation.Component("files")
	if !found || filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed {
		t.Fatalf("files result = %+v (found %v), want Degraded/%s", filesResult, found, ReasonContributionFailed)
	}
	if filesResult.Version != "1.0.0" || filesResult.Digest != v1Digest ||
		!strings.Contains(filesResult.Message, "2.0.0") || !strings.Contains(filesResult.Message, `"camera"`) {
		t.Fatalf("files result = %+v, want the 1.0.0 served facts naming the 2.0.0 failure", filesResult)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("files applications = %+v, want the served 1.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the served page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate's page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the served setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate's setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the served object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate's object class was published")
	}
	servedClaim := store.claims["https://files-v1.example"]
	if servedClaim.ComponentUID != "uid-files" || servedClaim.AppID != "files" ||
		servedClaim.State != windowrouting.OriginActive || servedClaim.PackageDigest != v1Digest ||
		servedClaim.Binding == nil || *servedClaim.Binding != (windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}) {
		t.Fatalf("served claim = %+v, want the active bound 1.0.0 claim", servedClaim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate's origin was claimed")
	}
	if store.updates != updatesBefore || len(store.history) != historyBefore {
		t.Fatalf("claim commits = %d (history %d), want no commit for the refused competition", store.updates, len(store.history))
	}
	for _, snapshot := range store.history {
		for origin, committed := range snapshot {
			if committed.PackageDigest == v2Digest || strings.Contains(origin, "files-v2") {
				t.Fatalf("committed claim %s = %+v carries the failed candidate", origin, committed)
			}
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest ||
		len(stored.Contributions.Apps) != 1 || stored.Contributions.Apps[0].ID != "files" ||
		len(stored.Contributions.Pages) != 1 || stored.Contributions.Pages[0].ID != "v1-page" {
		t.Fatalf("inventory = %+v, want the unchanged 1.0.0 facts", stored)
	}
}

// TestInstall__keeps_an_unrecoverable_legacy_inventory_untouched pins
// KOSD-C-73:19 with KOSD-C-102: a legacy inventory whose artifact is
// temporarily unreadable must not be rolled back with default permissions or
// page projection. The pass leaves the inventory and bound claim untouched,
// publishes no candidate contribution and retries once the artifact returns.
func TestInstall__keeps_an_unrecoverable_legacy_inventory_untouched(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v1.FrameworkVersion = ">=1.2"
	v1.Contributions.ObjectClasses = append(v1.Contributions.ObjectClasses, ObjectClass{
		Group: "widgets.example.test", Kind: "Note", Resource: "notes",
		Versions: []string{"v1"}, Namespaced: true,
	})
	v1.Permissions = []Permission{
		{
			Contribution:  "Widget",
			RequiredRole:  "Member",
			ObjectWriters: RoleSet{write.RoleMember},
			ReadScope: ReadScope{
				Groups:     []string{"widgets.example.test"},
				Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
				Namespaces: []string{"team-a"},
			},
		},
		{
			Contribution:  "Note",
			RequiredRole:  "Member",
			ObjectWriters: RoleSet{},
		},
	}
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v1Content := artifacts["test://files-v1"]
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)

	legacy := Registered{
		Identifier:    "demo.files",
		Contributions: v1.Contributions,
		Dependencies:  v1.Dependencies,
		Retention:     v1.Retention,
		Digest:        v1Digest,
	}
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v2", v2Digest, false, ComponentFinalizer),
		newProvider("files", "uid-files", "files", map[string]any{"version": "1.0.0"}, map[string]string{"managed-by": "kosd"}),
		gateBaselineInventory(t, "uid-files", legacy),
	})
	store := newTestClaimStore(map[string]windowrouting.OriginClaim{
		"https://files-v1.example": {
			ComponentUID: "uid-files", PackageDigest: v1Digest, AppID: "files",
			State:   windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"},
		},
	})
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	rawInventory := func() string {
		object, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
			Get(ctx, ContributionName("uid-files"), metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read inventory object: %v", err)
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		return encoded
	}
	beforeInventory := rawInventory()
	beforeClaim := *store.claims["https://files-v1.example"].Binding

	// The served artifact is temporarily gone while the invalid candidate stays.
	delete(artifacts, "test://files-v1")
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install during the artifact outage: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseUnavailable || result.Reason != ReasonServedVersionUnavailable {
		t.Fatalf("outage result = %+v (found %v), want Unavailable/%s", result, found, ReasonServedVersionUnavailable)
	}
	for _, want := range []string{"2.0.0", `"camera"`, v1Digest, "下轮重试"} {
		if !strings.Contains(result.Message, want) {
			t.Fatalf("outage message = %q, want %q", result.Message, want)
		}
	}
	registry := installation.Registry()
	if len(registry.Apps()) != 0 {
		t.Fatalf("outage applications = %+v, want none published", registry.Apps())
	}
	if _, found := registry.PageFor("v1-page", write.RoleMember); found {
		t.Fatal("a page was projected while the served declaration was unconfirmed")
	}
	if _, found := registry.PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate page was projected")
	}
	if registry.IsServing("widgets.example.test", "Widget") || registry.IsServing("widgets.example.test", "Gadget") ||
		registry.IsServing("widgets.example.test", "Note") {
		t.Fatal("object classes were projected while the served declaration was unconfirmed")
	}
	if _, declared := registry.ObjectWriters("widgets.example.test", "Widget"); declared {
		t.Fatal("a default writer set was applied to the unconfirmed version")
	}
	if scopes := registry.ReadScopes("demo.files"); len(scopes) != 0 {
		t.Fatalf("read scopes = %+v, want no default scope", scopes)
	}
	if after := rawInventory(); after != beforeInventory {
		t.Fatalf("inventory changed during the outage:\nbefore %s\nafter  %s", beforeInventory, after)
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "" || stored.FrameworkVersion != "" || len(stored.Permissions) != 0 {
		t.Fatalf("inventory = %+v, want the legacy record untouched", stored)
	}
	claim := store.claims["https://files-v1.example"]
	if claim.State != windowrouting.OriginActive || claim.PackageDigest != v1Digest || claim.Binding == nil ||
		*claim.Binding != beforeClaim {
		t.Fatalf("claim = %+v, want the bound served claim unchanged", claim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate origin was claimed during the outage")
	}
	if store.updates != 0 || len(store.history) != 0 {
		t.Fatalf("claim commits = %d (history %d), want none during the outage", store.updates, len(store.history))
	}

	// The artifact returns; the unchanged candidate now recovers the served
	// facts and rolls back to them instead of writing defaults.
	artifacts["test://files-v1"] = v1Content
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("install after the artifact returned: %v", err)
	}
	result, found = installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("recovered result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.FrameworkVersion != ">=1.2" || result.Digest != v1Digest ||
		!strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
		t.Fatalf("recovered result = %+v, want the recovered 1.0.0 naming the 2.0.0 failure", result)
	}
	assertServedProjection(t, installation.Registry())
	if writers, declared := installation.Registry().ObjectWriters("widgets.example.test", "Note"); !declared || len(writers) != 0 {
		t.Fatalf("Note writers = %v (declared %v), want the explicit empty set preserved", writers, declared)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("recovered applications = %+v, want the served 1.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate page was published after recovery")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class was published after recovery")
	}
	stored, found, err = readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read recovered inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.FrameworkVersion != ">=1.2" || stored.Digest != v1Digest ||
		len(stored.Permissions) != 2 || len(stored.Contributions.Apps) != 1 {
		t.Fatalf("recovered inventory = %+v, want the verified 1.0.0 facts", stored)
	}
	var noteWriters RoleSet
	noteDeclared := false
	for _, permission := range stored.Permissions {
		if permission.Contribution == "Note" {
			noteWriters = permission.ObjectWriters
			noteDeclared = true
		}
	}
	if !noteDeclared || noteWriters == nil || len(noteWriters) != 0 {
		t.Fatalf("Note objectWriters = %v (declared %v), want the explicit empty set preserved", noteWriters, noteDeclared)
	}
	claim = store.claims["https://files-v1.example"]
	if claim.State != windowrouting.OriginActive || claim.PackageDigest != v1Digest || claim.Binding == nil ||
		*claim.Binding != beforeClaim {
		t.Fatalf("recovered claim = %+v, want the served claim with its binding", claim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate origin was claimed after recovery")
	}
}

// TestInstall__keeps_a_historical_app_out_when_it_no_longer_passes_the_permission_rules
// pins KOSD-C-75 with KOSD-C-73:19: an inventory written before #87 may carry
// the old file-selection spelling, and a rollback must not resurrect that
// window. Its permissions are not rewritten into the current set, the other
// compliant applications and contributions keep serving, the historical claim
// stays as ownership only, and the diagnostic names the served-version problem
// beside the candidate failure. The failed candidate only filters the public
// projection: the stored served snapshot keeps the historical application
// (KOSD-C-73:19, KOSD-C-102).
func TestInstall__keeps_a_historical_app_out_when_it_no_longer_passes_the_permission_rules(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "file-selection"),
		windowEntryApp("viewer", "1.0.0", "https://viewer-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)

	legacy := Registered{
		Identifier:    "demo.files",
		Contributions: v1.Contributions,
		Dependencies:  v1.Dependencies,
		Retention:     v1.Retention,
		Digest:        v1Digest,
	}
	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v2", v2Digest, false, ComponentFinalizer),
		newProvider("files", "uid-files", "files", map[string]any{"version": "1.0.0"}, map[string]string{"managed-by": "kosd"}),
		gateBaselineInventory(t, "uid-files", legacy),
	})
	store := newTestClaimStore(map[string]windowrouting.OriginClaim{
		"https://files-v1.example": {
			ComponentUID: "uid-files", PackageDigest: v1Digest, AppID: "files",
			State:   windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"},
		},
		"https://viewer-v1.example": {
			ComponentUID: "uid-files", PackageDigest: v1Digest, AppID: "viewer",
			State: windowrouting.OriginActive,
		},
	})
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.Digest != v1Digest {
		t.Fatalf("result serves %s/%s, want the served 1.0.0", result.Version, result.Digest)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.ID != "viewer" ||
		apps[0].Manifest.Entry != "https://viewer-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("applications = %+v, want only the compliant viewer entry", apps)
	}
	if _, found := installation.Registry().AppOrigin("demo.files", "files"); found {
		t.Fatal("the historical file-selection window was projected again")
	}
	for _, want := range []string{"2.0.0", `"camera"`, "served version", `"file-selection"`} {
		if !strings.Contains(result.Message, want) {
			t.Fatalf("message = %q, want %q", result.Message, want)
		}
	}
	if _, found := installation.Registry().PageFor("v1-page", write.RoleMember); !found {
		t.Fatal("the served page left the projection")
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the candidate page was published")
	}
	if _, found := installation.Registry().Setting("v1-setting"); !found {
		t.Fatal("the served setting left the projection")
	}
	if _, found := installation.Registry().Setting("v2-setting"); found {
		t.Fatal("the candidate setting was published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Widget") {
		t.Fatal("the served object class left the projection")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the candidate object class was published")
	}
	historical := store.claims["https://files-v1.example"]
	if historical.State != windowrouting.OriginActive || historical.PackageDigest != v1Digest ||
		historical.Binding == nil || *historical.Binding != (windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}) {
		t.Fatalf("historical claim = %+v, want the served ownership and binding kept", historical)
	}
	if viewer := store.claims["https://viewer-v1.example"]; viewer.State != windowrouting.OriginActive || viewer.PackageDigest != v1Digest {
		t.Fatalf("viewer claim = %+v, want the compliant application's claim", viewer)
	}
	for origin := range store.claims {
		if strings.Contains(origin, "files-v2") {
			t.Fatalf("candidate origin %s was claimed", origin)
		}
	}
	for _, snapshot := range store.history {
		for origin, committed := range snapshot {
			if committed.PackageDigest == v2Digest || strings.Contains(origin, "files-v2") {
				t.Fatalf("committed claim %s = %+v carries the failed candidate", origin, committed)
			}
		}
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
	if err != nil || !found {
		t.Fatalf("read inventory: found %v err %v", found, err)
	}
	if stored.Version != "1.0.0" || stored.Digest != v1Digest || !stored.ServedFacts() ||
		len(stored.Contributions.Apps) != 2 {
		t.Fatalf("inventory = %+v, want the recovered served snapshot with both recorded applications", stored)
	}
	storedApps := map[string][]string{}
	for _, app := range stored.Contributions.Apps {
		storedApps[app.ID] = app.Permissions
	}
	if permissions := storedApps["files"]; len(permissions) != 1 || permissions[0] != "file-selection" {
		t.Fatalf("stored historical permissions = %v, want the served record unchanged", permissions)
	}
	if permissions := storedApps["viewer"]; len(permissions) != 1 || permissions[0] != "notifications" {
		t.Fatalf("stored viewer permissions = %v, want the declared wire name unchanged", permissions)
	}
}

// TestInstall__keeps_the_served_origin_when_an_earlier_contender_wants_it_during_an_upgrade
// pins KOSD-C-130's ownership order: an origin a served version holds stays
// reserved while its own candidate is judged, so an earlier-created
// first-install contender cannot displace an upgrade that keeps using the same
// origin.
func TestInstall__keeps_the_served_origin_when_an_earlier_contender_wants_it_during_an_upgrade(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v1.example/", "notifications"))
	rival := versionedAppDeclaration("demo.rival", "1.0.0", "Rival", "rival-page", "rival-setting",
		windowEntryApp("rival", "1.0.0", "https://files-v1.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)
	rivalDigest := publishUpgradePackage(t, artifacts, "test://rival", rival)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	binding := &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}
	claim := store.claims["https://files-v1.example"]
	claim.Binding = binding
	store.claims["https://files-v1.example"] = claim

	rivalObject := gateComponent("rival", "uid-rival", "test://rival", rivalDigest, false, ComponentFinalizer)
	rivalObject.Object["metadata"].(map[string]any)["creationTimestamp"] = "2026-01-01T00:00:00Z"
	if err := client.Tracker().Create(installComponentResource, rivalObject, ""); err != nil {
		t.Fatalf("create the rival component: %v", err)
	}
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("upgrade with an earlier contender: %v", err)
	}

	filesResult, found := installation.Component("files")
	if !found || filesResult.Phase != PhaseReady || filesResult.Version != "2.0.0" || filesResult.Digest != v2Digest {
		t.Fatalf("files result = %+v (found %v), want Ready 2.0.0 on its served origin", filesResult, found)
	}
	rivalResult, found := installation.Component("rival")
	if !found || rivalResult.Phase != PhaseDegraded || rivalResult.Reason != ReasonContributionFailed {
		t.Fatalf("rival result = %+v (found %v), want Degraded/%s", rivalResult, found, ReasonContributionFailed)
	}
	if !strings.Contains(rivalResult.Message, "files-v1.example") || !strings.Contains(rivalResult.Message, "demo.files/files") {
		t.Fatalf("rival message = %q, want the reserved origin and its served owner", rivalResult.Message)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "2.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v2Digest {
		t.Fatalf("files applications = %+v, want the upgraded 2.0.0 application", apps)
	}
	if apps := installation.Registry().AppsOf("demo.rival"); len(apps) != 0 {
		t.Fatalf("rival applications = %+v, want none published", apps)
	}
	servedClaim := store.claims["https://files-v1.example"]
	if servedClaim.ComponentUID != "uid-files" || servedClaim.AppID != "files" ||
		servedClaim.State != windowrouting.OriginActive || servedClaim.PackageDigest != v2Digest ||
		servedClaim.Binding == nil || *servedClaim.Binding != *binding {
		t.Fatalf("served claim = %+v, want the upgraded claim with its binding", servedClaim)
	}
	for origin, claim := range store.claims {
		if claim.ComponentUID == "uid-rival" {
			t.Fatalf("rival claim %s = %+v, want none", origin, claim)
		}
	}
	for _, snapshot := range store.history {
		for origin, committed := range snapshot {
			if committed.ComponentUID == "uid-rival" || committed.PackageDigest == rivalDigest {
				t.Fatalf("committed claim %s = %+v, want no contender claim", origin, committed)
			}
		}
	}
}

// TestInstall__keeps_the_served_origin_when_the_candidate_fails_on_a_third_party_origin
// pins KOSD-C-130 with KOSD-C-73:19: a served component whose valid candidate
// moves to a third party's origin rolls back to the served version, and an
// earlier-created first-install contender cannot take that served version's
// old origin in the same installation round.
func TestInstall__keeps_the_served_origin_when_the_candidate_fails_on_a_third_party_origin(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		preclaimed bool
	}{
		{name: "local-third-party"},
		{name: "authoritative-third-party", preclaimed: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			artifacts := MemoryArtifacts{}
			v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
				windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
			v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
				windowEntryApp("files", "2.0.0", "https://shared.example/", "notifications"))
			rival := versionedAppDeclaration("demo.rival", "1.0.0", "Rival", "rival-page", "rival-setting",
				windowEntryApp("rival", "1.0.0", "https://files-v1.example/", "notifications"))
			owner := versionedAppDeclaration("demo.owner", "1.0.0", "Owner", "owner-page", "owner-setting",
				windowEntryApp("owner", "1.0.0", "https://shared.example/", "notifications"))
			v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
			v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)
			rivalDigest := publishUpgradePackage(t, artifacts, "test://rival", rival)
			ownerDigest := publishUpgradePackage(t, artifacts, "test://owner", owner)

			client := newInstallCluster(t, []runtime.Object{
				gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
			})
			store := newTestClaimStore(nil)
			installer := &Installer{
				Dynamic:       client,
				Resources:     installResources(),
				Artifacts:     artifacts,
				Status:        &write.Writer{Dynamic: client, Resources: installResources()},
				ConsoleOrigin: testConsoleOrigin,
				Claims:        store,
			}
			if _, err := installer.Install(ctx); err != nil {
				t.Fatalf("first install: %v", err)
			}
			binding := &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}
			claim := store.claims["https://files-v1.example"]
			claim.Binding = binding
			store.claims["https://files-v1.example"] = claim

			rivalObject := gateComponent("rival", "uid-rival", "test://rival", rivalDigest, false, ComponentFinalizer)
			rivalObject.Object["metadata"].(map[string]any)["creationTimestamp"] = "2026-01-01T00:00:00Z"
			if err := client.Tracker().Create(installComponentResource, rivalObject, ""); err != nil {
				t.Fatalf("create the rival component: %v", err)
			}
			ownerObject := gateComponent("owner", "uid-owner", "test://owner", ownerDigest, false, ComponentFinalizer)
			ownerObject.Object["metadata"].(map[string]any)["creationTimestamp"] = "2026-01-01T00:00:01Z"
			if err := client.Tracker().Create(installComponentResource, ownerObject, ""); err != nil {
				t.Fatalf("create the owner component: %v", err)
			}
			if testCase.preclaimed {
				store.claims["https://shared.example"] = windowrouting.OriginClaim{
					ComponentUID: "uid-owner", PackageDigest: ownerDigest, AppID: "owner",
					State: windowrouting.OriginActive,
				}
			}
			rawInventory := func() string {
				object, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
					Get(ctx, ContributionName("uid-files"), metav1.GetOptions{})
				if err != nil {
					t.Fatalf("read inventory object: %v", err)
				}
				encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
				return encoded
			}
			beforeInventory := rawInventory()
			setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
			installation, err := installer.Install(ctx)
			if err != nil {
				t.Fatalf("upgrade with a third-party origin conflict: %v", err)
			}

			rivalResult, found := installation.Component("rival")
			if !found || rivalResult.Phase != PhaseDegraded || rivalResult.Reason != ReasonContributionFailed {
				t.Fatalf("rival result = %+v (found %v), want Degraded/%s", rivalResult, found, ReasonContributionFailed)
			}
			if !strings.Contains(rivalResult.Message, "files-v1.example") || !strings.Contains(rivalResult.Message, "demo.files/files") {
				t.Fatalf("rival message = %q, want the served origin and its owner", rivalResult.Message)
			}
			if apps := installation.Registry().AppsOf("demo.rival"); len(apps) != 0 {
				t.Fatalf("rival applications = %+v, want none published", apps)
			}
			filesResult, found := installation.Component("files")
			if !found || filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed ||
				filesResult.Version != "1.0.0" || filesResult.Digest != v1Digest {
				t.Fatalf("files result = %+v (found %v), want the rolled-back 1.0.0", filesResult, found)
			}
			if !strings.Contains(filesResult.Message, "2.0.0") || !strings.Contains(filesResult.Message, "shared.example") {
				t.Fatalf("files message = %q, want the candidate version and conflicting origin", filesResult.Message)
			}
			apps := installation.Registry().AppsOf("demo.files")
			if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
				apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
				t.Fatalf("files applications = %+v, want the served 1.0.0 application", apps)
			}
			if ownerResult, found := installation.Component("owner"); !found || ownerResult.Phase != PhaseReady {
				t.Fatalf("owner result = %+v (found %v), want Ready", ownerResult, found)
			}
			servedClaim := store.claims["https://files-v1.example"]
			if servedClaim.ComponentUID != "uid-files" || servedClaim.AppID != "files" ||
				servedClaim.State != windowrouting.OriginActive || servedClaim.PackageDigest != v1Digest ||
				servedClaim.Binding == nil || *servedClaim.Binding != *binding {
				t.Fatalf("served claim = %+v, want the unchanged bound 1.0.0 claim", servedClaim)
			}
			if shared := store.claims["https://shared.example"]; shared.ComponentUID != "uid-owner" ||
				shared.PackageDigest != ownerDigest || shared.State != windowrouting.OriginActive {
				t.Fatalf("shared claim = %+v, want the third party's claim", shared)
			}
			for origin, claim := range store.claims {
				if claim.ComponentUID == "uid-files" && origin != "https://files-v1.example" {
					t.Fatalf("files claimed %s = %+v, want no candidate claim", origin, claim)
				}
			}
			for _, snapshot := range store.history {
				for origin, committed := range snapshot {
					if committed.PackageDigest == v2Digest || committed.ComponentUID == "uid-rival" ||
						(committed.ComponentUID == "uid-files" && origin != "https://files-v1.example") {
						t.Fatalf("committed claim %s = %+v, want no candidate or contender claim", origin, committed)
					}
				}
			}
			if after := rawInventory(); after != beforeInventory {
				t.Fatalf("failed upgrade changed the served inventory:\nbefore %s\nafter  %s", beforeInventory, after)
			}
		})
	}
}

// TestInstall__keeps_the_served_origin_when_the_claim_commit_fails pins
// KOSD-C-130 with KOSD-C-73:19: when the authoritative commit fails, a served
// component whose candidate moves to another origin rolls back, and an earlier
// contender cannot take the served origin its previous version still holds.
func TestInstall__keeps_the_served_origin_when_the_claim_commit_fails(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	rival := versionedAppDeclaration("demo.rival", "1.0.0", "Rival", "rival-page", "rival-setting",
		windowEntryApp("rival", "1.0.0", "https://files-v1.example/", "notifications"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)
	rivalDigest := publishUpgradePackage(t, artifacts, "test://rival", rival)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}
	binding := &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}
	claim := store.claims["https://files-v1.example"]
	claim.Binding = binding
	store.claims["https://files-v1.example"] = claim

	rivalObject := gateComponent("rival", "uid-rival", "test://rival", rivalDigest, false, ComponentFinalizer)
	rivalObject.Object["metadata"].(map[string]any)["creationTimestamp"] = "2026-01-01T00:00:00Z"
	if err := client.Tracker().Create(installComponentResource, rivalObject, ""); err != nil {
		t.Fatalf("create the rival component: %v", err)
	}
	rawInventory := func() string {
		object, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
			Get(ctx, ContributionName("uid-files"), metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read inventory object: %v", err)
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		return encoded
	}
	beforeInventory := rawInventory()
	updatesBefore := store.updates
	historyBefore := len(store.history)
	store.conflicts = 20
	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("upgrade with a failing claim commit: %v", err)
	}

	filesResult, found := installation.Component("files")
	if !found || filesResult.Phase != PhaseDegraded || filesResult.Reason != ReasonContributionFailed ||
		filesResult.Version != "1.0.0" || filesResult.Digest != v1Digest {
		t.Fatalf("files result = %+v (found %v), want the rolled-back 1.0.0", filesResult, found)
	}
	if !strings.Contains(filesResult.Message, "2.0.0") || !strings.Contains(filesResult.Message, "origin claim registry changed") {
		t.Fatalf("files message = %q, want the candidate version and the failed commit", filesResult.Message)
	}
	rivalResult, found := installation.Component("rival")
	if !found || rivalResult.Phase != PhaseDegraded || rivalResult.Reason != ReasonContributionFailed {
		t.Fatalf("rival result = %+v (found %v), want Degraded/%s", rivalResult, found, ReasonContributionFailed)
	}
	if !strings.Contains(rivalResult.Message, "files-v1.example") || !strings.Contains(rivalResult.Message, "demo.files/files") {
		t.Fatalf("rival message = %q, want the served origin and its owner", rivalResult.Message)
	}
	if apps := installation.Registry().AppsOf("demo.rival"); len(apps) != 0 {
		t.Fatalf("rival applications = %+v, want none published", apps)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("files applications = %+v, want the served 1.0.0 application", apps)
	}
	servedClaim := store.claims["https://files-v1.example"]
	if servedClaim.ComponentUID != "uid-files" || servedClaim.AppID != "files" ||
		servedClaim.State != windowrouting.OriginActive || servedClaim.PackageDigest != v1Digest ||
		servedClaim.Binding == nil || *servedClaim.Binding != *binding {
		t.Fatalf("served claim = %+v, want the unchanged bound 1.0.0 claim", servedClaim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the candidate origin was claimed")
	}
	if store.updates != updatesBefore || len(store.history) != historyBefore {
		t.Fatalf("claim commits = %d (history %d), want no commit for the failed upgrade", store.updates, len(store.history))
	}
	if after := rawInventory(); after != beforeInventory {
		t.Fatalf("failed upgrade changed the served inventory:\nbefore %s\nafter  %s", beforeInventory, after)
	}
}

// TestInstall__keeps_an_unconfirmed_inventory_when_a_valid_candidate_conflicts
// pins KOSD-C-73:19 with KOSD-C-102 and KOSD-C-130: when a served inventory
// cannot be recovered but its candidate's declaration is valid, an origin or
// claim conflict still blocks the whole candidate instead of publishing it as
// a first install. The component reports Unavailable/ServedVersionUnavailable
// and keeps its standing inventory and bound claim.
func TestInstall__keeps_an_unconfirmed_inventory_when_a_valid_candidate_conflicts(t *testing.T) {
	for _, testCase := range []struct {
		name              string
		ownerCreation     string
		preclaimed        bool
		claimRegistryDown bool
		message           []string
	}{
		{
			name:          "local-origin-conflict",
			ownerCreation: "2026-01-01T00:00:01Z",
			message:       []string{"shared.example", "已服务版本无法确认", "下轮重试"},
		},
		{
			name:          "authoritative-origin-conflict",
			ownerCreation: "2026-01-03T00:00:00Z",
			preclaimed:    true,
			message:       []string{"shared.example", "已服务版本无法确认", "下轮重试"},
		},
		{
			name:              "claim-registry-conflict",
			claimRegistryDown: true,
			message:           []string{"origin claim registry changed", "已服务版本无法确认", "下轮重试"},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			artifacts := MemoryArtifacts{}
			v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
				windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
			v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
				windowEntryApp("files", "2.0.0", "https://shared.example/", "notifications"),
				windowEntryApp("extra", "2.0.0", "https://extra-v2.example/", "notifications"))
			owner := versionedAppDeclaration("demo.owner", "1.0.0", "Owner", "owner-page", "owner-setting",
				windowEntryApp("owner", "1.0.0", "https://shared.example/", "notifications"))
			v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
			v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)
			ownerDigest := publishUpgradePackage(t, artifacts, "test://owner", owner)
			// The served artifact is temporarily unavailable, so the standing
			// record cannot be confirmed as a complete snapshot this pass.
			delete(artifacts, "test://files-v1")
			legacy := Registered{
				Identifier:    "demo.files",
				Contributions: v1.Contributions,
				Dependencies:  v1.Dependencies,
				Retention:     v1.Retention,
				Digest:        v1Digest,
			}
			objects := []runtime.Object{
				gateComponent("files", "uid-files", "test://files-v2", v2Digest, false, ComponentFinalizer),
				newProvider("files", "uid-files", "files", map[string]any{"version": "1.0.0"}, map[string]string{"managed-by": "kosd"}),
				gateBaselineInventory(t, "uid-files", legacy),
			}
			if testCase.ownerCreation != "" {
				ownerObject := gateComponent("owner", "uid-owner", "test://owner", ownerDigest, false, ComponentFinalizer)
				ownerObject.Object["metadata"].(map[string]any)["creationTimestamp"] = testCase.ownerCreation
				objects = append(objects, ownerObject)
			}
			client := newInstallCluster(t, objects)
			binding := &windowrouting.OriginBinding{EndpointUID: "ep-files", ApplicationUID: "app-files"}
			store := newTestClaimStore(map[string]windowrouting.OriginClaim{
				"https://files-v1.example": {
					ComponentUID: "uid-files", PackageDigest: v1Digest, AppID: "files",
					State: windowrouting.OriginActive, Binding: binding,
				},
			})
			if testCase.preclaimed {
				store.claims["https://shared.example"] = windowrouting.OriginClaim{
					ComponentUID: "uid-owner", PackageDigest: ownerDigest, AppID: "owner",
					State: windowrouting.OriginActive,
				}
			}
			if testCase.claimRegistryDown {
				store.conflicts = 20
			}
			installer := &Installer{
				Dynamic:       client,
				Resources:     installResources(),
				Artifacts:     artifacts,
				Status:        &write.Writer{Dynamic: client, Resources: installResources()},
				ConsoleOrigin: testConsoleOrigin,
				Claims:        store,
			}
			rawInventory := func() string {
				object, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
					Get(ctx, ContributionName("uid-files"), metav1.GetOptions{})
				if err != nil {
					t.Fatalf("read inventory object: %v", err)
				}
				encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
				return encoded
			}
			beforeInventory := rawInventory()
			installation, err := installer.Install(ctx)
			if err != nil {
				t.Fatalf("install with an unconfirmed inventory: %v", err)
			}

			filesResult, found := installation.Component("files")
			if !found || filesResult.Phase != PhaseUnavailable || filesResult.Reason != ReasonServedVersionUnavailable {
				t.Fatalf("files result = %+v (found %v), want Unavailable/%s", filesResult, found, ReasonServedVersionUnavailable)
			}
			for _, want := range append([]string{"2.0.0"}, testCase.message...) {
				if !strings.Contains(filesResult.Message, want) {
					t.Fatalf("files message = %q, want %q", filesResult.Message, want)
				}
			}
			registry := installation.Registry()
			for _, app := range []string{"files", "extra"} {
				if _, found := registry.AppOrigin("demo.files", app); found {
					t.Fatalf("candidate application %s was projected over an unconfirmed inventory", app)
				}
			}
			if _, found := registry.PageFor("v2-page", write.RoleMember); found {
				t.Fatal("the candidate page was published")
			}
			if _, found := registry.Setting("v2-setting"); found {
				t.Fatal("the candidate setting was published")
			}
			if registry.IsServing("widgets.example.test", "Gadget") {
				t.Fatal("the candidate object class was published")
			}
			if testCase.ownerCreation != "" {
				if ownerResult, found := installation.Component("owner"); !found || ownerResult.Phase != PhaseReady {
					t.Fatalf("owner result = %+v (found %v), want Ready", ownerResult, found)
				}
			}
			servedClaim := store.claims["https://files-v1.example"]
			if servedClaim.ComponentUID != "uid-files" || servedClaim.AppID != "files" ||
				servedClaim.State != windowrouting.OriginActive || servedClaim.PackageDigest != v1Digest ||
				servedClaim.Binding == nil || *servedClaim.Binding != *binding {
				t.Fatalf("served claim = %+v, want the unchanged bound 1.0.0 claim", servedClaim)
			}
			for origin, claim := range store.claims {
				if claim.ComponentUID == "uid-files" && origin != "https://files-v1.example" {
					t.Fatalf("unconfirmed component claimed %s = %+v, want no candidate claim", origin, claim)
				}
			}
			for _, snapshot := range store.history {
				for origin, committed := range snapshot {
					if committed.PackageDigest == v2Digest ||
						(committed.ComponentUID == "uid-files" && origin != "https://files-v1.example") {
						t.Fatalf("committed claim %s = %+v, want no candidate claim", origin, committed)
					}
				}
			}
			if after := rawInventory(); after != beforeInventory {
				t.Fatalf("unconfirmed inventory changed:\nbefore %s\nafter  %s", beforeInventory, after)
			}
		})
	}
}

// TestInstall__recovers_a_versioned_inventory_missing_declaration_facts pins
// KOSD-C-102 with KOSD-C-73:19: a record that names a version but lacks the
// framework range or the permission facts (including an explicitly empty
// writer set) is not a complete served snapshot. The pass recovers those facts
// from the artifact its digest names instead of serving defaults.
func TestInstall__recovers_a_versioned_inventory_missing_declaration_facts(t *testing.T) {
	for _, testCase := range []struct {
		name  string
		build func(digest string, declaration Declaration) Registered
	}{
		{
			name: "missing-framework-range",
			build: func(digest string, declaration Declaration) Registered {
				return Registered{
					Identifier:    "demo.files",
					Version:       "1.0.0",
					Digest:        digest,
					Contributions: declaration.Contributions,
					Dependencies:  declaration.Dependencies,
					Retention:     declaration.Retention,
					Permissions:   append([]Permission(nil), declaration.Permissions...),
				}
			},
		},
		{
			name: "missing-permission-facts",
			build: func(digest string, declaration Declaration) Registered {
				return Registered{
					Identifier:       "demo.files",
					Version:          "1.0.0",
					FrameworkVersion: ">=1.2",
					Digest:           digest,
					Contributions:    declaration.Contributions,
					Dependencies:     declaration.Dependencies,
					Retention:        declaration.Retention,
				}
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			artifacts := MemoryArtifacts{}
			v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
				windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
			v1.FrameworkVersion = ">=1.2"
			v1.Contributions.ObjectClasses = append(v1.Contributions.ObjectClasses, ObjectClass{
				Group: "widgets.example.test", Kind: "Note", Resource: "notes",
				Versions: []string{"v1"}, Namespaced: true,
			})
			v1.Permissions = []Permission{
				{
					Contribution:  "Widget",
					RequiredRole:  "Member",
					ObjectWriters: RoleSet{write.RoleMember},
					ReadScope: ReadScope{
						Groups:     []string{"widgets.example.test"},
						Kinds:      []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
						Namespaces: []string{"team-a"},
					},
				},
				{
					Contribution:  "Note",
					RequiredRole:  "Member",
					ObjectWriters: RoleSet{},
				},
			}
			v2 := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
				windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
			v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
			v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", v2)

			client := newInstallCluster(t, []runtime.Object{
				gateComponent("files", "uid-files", "test://files-v2", v2Digest, false, ComponentFinalizer),
				gateInventory(t, "uid-files", testCase.build(v1Digest, v1)),
			})
			store := newTestClaimStore(map[string]windowrouting.OriginClaim{
				"https://files-v1.example": {
					ComponentUID: "uid-files", PackageDigest: v1Digest, AppID: "files",
					State: windowrouting.OriginActive,
				},
			})
			installer := &Installer{
				Dynamic:       client,
				Resources:     installResources(),
				Artifacts:     artifacts,
				Status:        &write.Writer{Dynamic: client, Resources: installResources()},
				ConsoleOrigin: testConsoleOrigin,
				Claims:        store,
			}
			installation, err := installer.Install(ctx)
			if err != nil {
				t.Fatalf("install over an incomplete inventory: %v", err)
			}
			result, found := installation.Component("files")
			if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
				t.Fatalf("result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
			}
			if result.Version != "1.0.0" || result.FrameworkVersion != ">=1.2" || result.Digest != v1Digest {
				t.Fatalf("result = version %s framework %s digest %s, want the recovered 1.0.0", result.Version, result.FrameworkVersion, result.Digest)
			}
			if !strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"camera"`) {
				t.Fatalf("message = %q, want the candidate version and invalid permission", result.Message)
			}
			assertServedProjection(t, installation.Registry())
			if writers, declared := installation.Registry().ObjectWriters("widgets.example.test", "Note"); !declared || len(writers) != 0 {
				t.Fatalf("Note writers = %v (declared %v), want the explicit empty set preserved", writers, declared)
			}
			if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" {
				t.Fatalf("applications = %+v, want the served 1.0.0 application", apps)
			}
			stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-files"))
			if err != nil || !found {
				t.Fatalf("read inventory: found %v err %v", found, err)
			}
			if stored.Version != "1.0.0" || stored.FrameworkVersion != ">=1.2" || stored.Digest != v1Digest ||
				!stored.FactsRecorded || len(stored.Permissions) != 2 {
				t.Fatalf("stored inventory = %+v, want the complete recovered snapshot", stored)
			}
			var noteWriters RoleSet
			noteDeclared := false
			for _, permission := range stored.Permissions {
				if permission.Contribution == "Note" {
					noteWriters = permission.ObjectWriters
					noteDeclared = true
				}
			}
			if !noteDeclared || noteWriters == nil || len(noteWriters) != 0 {
				t.Fatalf("Note objectWriters = %v (declared %v), want the explicit empty set preserved", noteWriters, noteDeclared)
			}
			claim := store.claims["https://files-v1.example"]
			if claim.State != windowrouting.OriginActive || claim.PackageDigest != v1Digest {
				t.Fatalf("claim = %+v, want the served claim", claim)
			}
			if _, present := store.claims["https://files-v2.example"]; present {
				t.Fatal("the candidate origin was claimed")
			}
		})
	}
}

// TestInstall__rejects_the_old_permission_spelling_and_accepts_the_wire_name
// pins KOSD-C-75 with KOSD-C-73: an upgrade to file-selection fails and keeps
// the served version, a corrected file-picker version then serves; a first
// install with file-selection publishes the other classes without a window and
// a corrected first install publishes the window.
func TestInstall__rejects_the_old_permission_spelling_and_accepts_the_wire_name(t *testing.T) {
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	v1 := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	oldSpelling := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "file-selection"))
	corrected := versionedAppDeclaration("demo.files", "3.0.0", "Notebook", "v3-page", "v3-setting",
		windowEntryApp("files", "3.0.0", "https://files-v3.example/", "file-picker"))
	v1Digest := publishUpgradePackage(t, artifacts, "test://files-v1", v1)
	v2Digest := publishUpgradePackage(t, artifacts, "test://files-v2", oldSpelling)
	v3Digest := publishUpgradePackage(t, artifacts, "test://files-v3", corrected)

	client := newInstallCluster(t, []runtime.Object{
		gateComponent("files", "uid-files", "test://files-v1", v1Digest, false, ComponentFinalizer),
	})
	store := newTestClaimStore(nil)
	installer := &Installer{
		Dynamic:       client,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: client, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        store,
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("first install: %v", err)
	}

	setUpgradePackage(t, installer, "files", "test://files-v2", v2Digest)
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("upgrade to the old spelling: %v", err)
	}
	result, found := installation.Component("files")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("old-spelling result = %+v (found %v), want Degraded/%s", result, found, ReasonContributionFailed)
	}
	if result.Version != "1.0.0" || result.Digest != v1Digest ||
		!strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"file-selection"`) {
		t.Fatalf("old-spelling result = %+v, want the served 1.0.0 naming 2.0.0 and file-selection", result)
	}
	apps := installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "1.0.0" ||
		apps[0].Manifest.Entry != "https://files-v1.example/" || apps[0].Digest != v1Digest {
		t.Fatalf("old-spelling applications = %+v, want the served 1.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); found {
		t.Fatal("the old-spelling candidate page was published")
	}
	if installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the old-spelling candidate object class was published")
	}
	if claim := store.claims["https://files-v1.example"]; claim.State != windowrouting.OriginActive || claim.PackageDigest != v1Digest {
		t.Fatalf("served claim = %+v, want the 1.0.0 claim", claim)
	}
	for origin := range store.claims {
		if strings.Contains(origin, "files-v2") {
			t.Fatalf("old-spelling origin %s was claimed", origin)
		}
	}

	setUpgradePackage(t, installer, "files", "test://files-v3", v3Digest)
	installation, err = installer.Install(ctx)
	if err != nil {
		t.Fatalf("upgrade to the corrected spelling: %v", err)
	}
	result, found = installation.Component("files")
	if !found || result.Phase != PhaseReady {
		t.Fatalf("corrected result = %+v (found %v), want Ready", result, found)
	}
	apps = installation.Registry().AppsOf("demo.files")
	if len(apps) != 1 || apps[0].Manifest.Version != "3.0.0" ||
		apps[0].Manifest.Entry != "https://files-v3.example/" || apps[0].Digest != v3Digest {
		t.Fatalf("corrected applications = %+v, want the 3.0.0 application", apps)
	}
	if _, found := installation.Registry().PageFor("v3-page", write.RoleMember); !found {
		t.Fatal("the corrected page was not published")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Notebook") {
		t.Fatal("the corrected object class was not published")
	}
	if claim := store.claims["https://files-v3.example"]; claim.State != windowrouting.OriginActive || claim.PackageDigest != v3Digest {
		t.Fatalf("corrected claim = %+v, want the 3.0.0 claim", claim)
	}

	// First install: the old spelling activates the other classes but never a
	// window, and the corrected package activates the window.
	fresh := newInstallCluster(t, []runtime.Object{
		gateComponent("fresh", "uid-fresh", "test://files-v2", v2Digest, false, ComponentFinalizer),
	})
	freshStore := newTestClaimStore(nil)
	freshInstaller := &Installer{
		Dynamic:       fresh,
		Resources:     installResources(),
		Artifacts:     artifacts,
		Status:        &write.Writer{Dynamic: fresh, Resources: installResources()},
		ConsoleOrigin: testConsoleOrigin,
		Claims:        freshStore,
	}
	installation, err = freshInstaller.Install(ctx)
	if err != nil {
		t.Fatalf("first install with the old spelling: %v", err)
	}
	result, found = installation.Component("fresh")
	if !found || result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed ||
		!strings.Contains(result.Message, "2.0.0") || !strings.Contains(result.Message, `"file-selection"`) {
		t.Fatalf("first install result = %+v (found %v), want Degraded naming 2.0.0 and file-selection", result, found)
	}
	if len(installation.Registry().Apps()) != 0 || len(freshStore.claims) != 0 {
		t.Fatalf("apps = %+v claims = %+v, want no window or claim for the old spelling", installation.Registry().Apps(), freshStore.claims)
	}
	if _, found := installation.Registry().PageFor("v2-page", write.RoleMember); !found {
		t.Fatal("the first install's valid page did not activate")
	}
	if !installation.Registry().IsServing("widgets.example.test", "Gadget") {
		t.Fatal("the first install's valid object class did not activate")
	}
	setUpgradePackage(t, freshInstaller, "fresh", "test://files-v3", v3Digest)
	installation, err = freshInstaller.Install(ctx)
	if err != nil {
		t.Fatalf("corrected first install: %v", err)
	}
	result, found = installation.Component("fresh")
	if !found || result.Phase != PhaseReady {
		t.Fatalf("corrected first install = %+v (found %v), want Ready", result, found)
	}
	if apps := installation.Registry().AppsOf("demo.files"); len(apps) != 1 || apps[0].Manifest.Version != "3.0.0" {
		t.Fatalf("corrected first-install applications = %+v, want the 3.0.0 application", apps)
	}
	if claim := freshStore.claims["https://files-v3.example"]; claim.State != windowrouting.OriginActive || claim.PackageDigest != v3Digest {
		t.Fatalf("corrected first-install claim = %+v, want the 3.0.0 claim", claim)
	}
}

// TestUpgradePreflight__judges_the_candidate_declaration_without_writing_claims
// pins KOSD-C-130 with KOSD-C-73: the read-only preflight shares the install
// evaluation, and a candidate whose App declaration is invalid is reported as
// a blocking problem while an installed App's origin claim stays untouched and
// no claim is written.
func TestUpgradePreflight__judges_the_candidate_declaration_without_writing_claims(t *testing.T) {
	artifacts := MemoryArtifacts{}
	current := versionedAppDeclaration("demo.files", "1.0.0", "Widget", "v1-page", "v1-setting",
		windowEntryApp("files", "1.0.0", "https://files-v1.example/", "notifications"))
	fromDigest := publishUpgradePackage(t, artifacts, "test://files-v1", current)
	valid := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "notifications"))
	validDigest := publishUpgradePackage(t, artifacts, "test://files-v2", valid)
	invalid := versionedAppDeclaration("demo.files", "2.0.0", "Gadget", "v2-page", "v2-setting",
		windowEntryApp("files", "2.0.0", "https://files-v2.example/", "camera"))
	invalidDigest := publishUpgradePackage(t, artifacts, "test://files-bad", invalid)

	store := newTestClaimStore(map[string]windowrouting.OriginClaim{
		"https://files-v1.example": {
			ComponentUID: "uid-files", PackageDigest: fromDigest, AppID: "files",
			State: windowrouting.OriginActive,
		},
	})
	installer := upgradeInstaller(t, artifacts,
		upgradeComponent("files", "test://files-v1", fromDigest, managedLabels()))
	installer.Claims = store
	installer.ConsoleOrigin = testConsoleOrigin

	for _, testCase := range []struct {
		name      string
		reference string
		digest    string
		blocked   bool
	}{
		{name: "valid candidate", reference: "test://files-v2", digest: validDigest},
		{name: "invalid permission name", reference: "test://files-bad", digest: invalidDigest, blocked: true},
	} {
		preflight, err := installer.UpgradePreflight(context.Background(), []UpgradeTarget{{
			Component: "files", Reference: testCase.reference, Digest: testCase.digest,
		}})
		if err != nil {
			t.Fatalf("%s: preflight: %v", testCase.name, err)
		}
		upgrade := preflight.Components[0]
		if upgrade.IsBlocked != testCase.blocked || preflight.IsBlocked != testCase.blocked {
			t.Fatalf("%s: upgrade = %+v preflight blocked = %v, want blocked %v", testCase.name, upgrade, preflight.IsBlocked, testCase.blocked)
		}
		if testCase.blocked {
			if problems := strings.Join(upgrade.Problems, "; "); !strings.Contains(problems, "camera") || !strings.Contains(problems, "2.0.0") {
				t.Fatalf("%s: problems = %q, want the candidate version and the invalid permission name", testCase.name, problems)
			}
		}
	}
	if store.updates != 0 || len(store.history) != 0 {
		t.Fatalf("preflight claim commits = %d (history %d), want none", store.updates, len(store.history))
	}
	claim := store.claims["https://files-v1.example"]
	if claim.ComponentUID != "uid-files" || claim.PackageDigest != fromDigest || claim.State != windowrouting.OriginActive {
		t.Fatalf("claim = %+v, want the served claim untouched", claim)
	}
	if _, present := store.claims["https://files-v2.example"]; present {
		t.Fatal("the preflight wrote the candidate's claim")
	}
}
