// Package kosdtc157 verifies that a system application the distribution
// preinstalls is an ordinary system component: it appears with its declared
// page and window application, can be uninstalled on its own, is reinstalled
// through the same package channel as a third-party extension, carries no
// preinstall-specific API or field, and produces the same install and uninstall
// result as that third-party extension (KOSD-AC-72, KOSD-TC-157).
//
// "No dedicated API or field" is judged on the served API surface, not on an
// object this case built: the SystemComponent definition the API server serves
// must carry exactly the frozen install fields, no property anywhere in it may
// be named after preinstall, and the install request stays the SystemComponent
// resource alone. A dedicated field — top level or nested below spec.package —
// or a dedicated install endpoint therefore fails the case.
//
// The distribution's install run is tsic404/kosadm's; what this case drives is
// the kernel step that run performs: the artifact is a real file in the package
// directory, the component names it, and one install pass loads it. Preinstall
// is not a kernel concept here — the component is created exactly the way any
// other install creates one, which is the property under test.
package kosdtc157

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/acceptance/harness"

	taskmanager "github.com/tsic404/kos-taskmanager/app"
)

const (
	ownerName     = "owner"
	ownerPassword = "owner-password"

	preinstalledComponent = "kos-taskmanager"
	preinstalledReference = "dist/kos-taskmanager-0.1.0.tar.gz"

	thirdPartyComponent = "acme-notes"
	thirdPartyExtension = "acme.notes"
	thirdPartyReference = "extensions/acme-notes-1.0.0.tar.gz"
	thirdPartyPage      = "notes"
	thirdPartyApp       = "notes"
)

// TestTC157PreinstalledApplicationUsesTheSameChannel drives the preinstalled
// system application and a third-party extension through the same directory
// channel and compares every observable step.
func TestTC157PreinstalledApplicationUsesTheSameChannel(t *testing.T) {
	cluster := harness.Start(t)
	shell := cluster.StartShell(t)
	owner := shell.SignInOwner(t, ownerName, ownerPassword)
	root := t.TempDir()
	artifacts := extension.DirectoryArtifacts{Root: root}

	// The distribution preinstalls the system application: its package is one
	// file in the package directory and the component names it (C-17).
	preinstalled := harness.TaskmanagerDeclaration(t)
	preinstalledDigest := writePackage(t, root, preinstalledReference, preinstalled, systemAssets())
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(
		preinstalledComponent, preinstalledReference, preinstalledDigest)})

	installation := cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	requireReady(t, installation, preinstalledComponent)
	requireSurface(t, shell, owner, taskmanager.PageOverview, true)
	requireApp(t, shell, owner, taskmanager.AppID, true)

	// The preinstalled application is a system component whose install request
	// is the package reference and its digest, and nothing else. The request
	// shape is judged against the definition the API server serves, so a
	// dedicated preinstall field or subresource fails here even though this
	// case's own objects would not show it (KOSD-C-17).
	schema := assertInstallSchema(t, cluster)
	assertInstallSurface(t, cluster)
	preinstalledObject := cluster.Get(t, "v1beta1", "SystemComponent", preinstalledComponent)
	assertInstallRequestShape(t, schema, preinstalledObject)
	if got := harness.String(componentSpec(t, preinstalledObject), "package", "reference"); got != preinstalledReference {
		t.Fatalf("the preinstalled component names %q, want the distribution artifact %q", got, preinstalledReference)
	}

	// A third-party extension is installed through the same channel.
	thirdParty := notesDeclaration()
	thirdPartyDigest := writePackage(t, root, thirdPartyReference, thirdParty, nil)
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(
		thirdPartyComponent, thirdPartyReference, thirdPartyDigest)})
	installation = cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	requireReady(t, installation, thirdPartyComponent)
	requireSurface(t, shell, owner, thirdPartyPage, true)
	requireApp(t, shell, owner, thirdPartyApp, true)

	// Both install requests use the same served shape and the same conditions,
	// and the console API offers no install entry of its own (KOSD-C-17).
	thirdPartyObject := cluster.Get(t, "v1beta1", "SystemComponent", thirdPartyComponent)
	assertInstallRequestShape(t, schema, thirdPartyObject)
	assertSameInstallShape(t, preinstalledObject, thirdPartyObject)
	assertNoPreinstallEntry(t, shell, owner)
	assertSameProjectionShape(t, appProjection(t, shell, owner, taskmanager.AppID),
		appProjection(t, shell, owner, thirdPartyApp))

	// Uninstalling the preinstalled application removes only its page and
	// window; the third-party extension keeps its own.
	cluster.DeleteComponent(t, preinstalledComponent)
	installation = cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	requireSurface(t, shell, owner, taskmanager.PageOverview, false)
	requireApp(t, shell, owner, taskmanager.AppID, false)
	requireSurface(t, shell, owner, thirdPartyPage, true)
	requireApp(t, shell, owner, thirdPartyApp, true)

	// Reinstalling a package whose bytes do not match the named digest is
	// refused, and the refusal is the same for the preinstalled application and
	// the third-party extension: preinstall gets no bypass on the shared channel
	// (C-17).
	mismatch := "sha256:" + strings.Repeat("0", 64)
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(
		preinstalledComponent, preinstalledReference, mismatch)})
	installation = cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	preinstalledRefusal, found := installation.Component(preinstalledComponent)
	if !found || preinstalledRefusal.Phase != extension.PhaseUnavailable || preinstalledRefusal.Reason != extension.ReasonDigestMismatch {
		t.Fatalf("the preinstalled reinstall = %+v (found %v), want unavailable on a digest mismatch", preinstalledRefusal, found)
	}
	requireSurface(t, shell, owner, taskmanager.PageOverview, false)

	cluster.RepointComponent(t, thirdPartyComponent, thirdPartyReference, mismatch)
	installation = cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	thirdPartyRefusal, found := installation.Component(thirdPartyComponent)
	if !found || thirdPartyRefusal.Phase != preinstalledRefusal.Phase || thirdPartyRefusal.Reason != preinstalledRefusal.Reason {
		t.Fatalf("the third-party refusal = %+v, the preinstalled refusal = %+v; the channel differs", thirdPartyRefusal, preinstalledRefusal)
	}
	requireSurface(t, shell, owner, thirdPartyPage, false)

	// Restoring the correct digest reinstalls both from the same channel.
	cluster.RepointComponent(t, preinstalledComponent, preinstalledReference, preinstalledDigest)
	cluster.RepointComponent(t, thirdPartyComponent, thirdPartyReference, thirdPartyDigest)
	installation = cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	requireReady(t, installation, preinstalledComponent)
	requireReady(t, installation, thirdPartyComponent)
	requireSurface(t, shell, owner, taskmanager.PageOverview, true)
	requireSurface(t, shell, owner, thirdPartyPage, true)
	requireApp(t, shell, owner, taskmanager.AppID, true)
	requireApp(t, shell, owner, thirdPartyApp, true)

	// The two installed components still have one install shape after the
	// reinstall, so a reinstall does not change what a system component is.
	assertSameInstallShape(t, cluster.Get(t, "v1beta1", "SystemComponent", preinstalledComponent),
		cluster.Get(t, "v1beta1", "SystemComponent", thirdPartyComponent))

	// Uninstalling the third-party extension removes only its own page and
	// window; the preinstalled application stays, which is the same withdrawal
	// result observed on the preinstalled one.
	cluster.DeleteComponent(t, thirdPartyComponent)
	installation = cluster.ExtensionState(t, artifacts)
	shell.Use(installation)
	requireSurface(t, shell, owner, thirdPartyPage, false)
	requireApp(t, shell, owner, thirdPartyApp, false)
	requireSurface(t, shell, owner, taskmanager.PageOverview, true)
	requireApp(t, shell, owner, taskmanager.AppID, true)
}

// notesDeclaration is the third-party extension the preinstalled application is
// compared against: one page and one window application through the same
// contribution classes.
func notesDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier:       thirdPartyExtension,
		Version:          "1.0.0",
		FrameworkVersion: ">=1.0 <2.0",
		Contributions: extension.Contributions{
			Pages: []extension.Page{{
				ID: thirdPartyPage, Title: "Notes", Location: "panel",
				Items: []extension.PageItem{{
					ID: thirdPartyPage, Label: "Notes", Source: extension.PageSourceLocal,
					Store: thirdPartyPage, Reason: "笔记只保存在浏览器",
				}},
			}},
			Apps: []extension.App{{
				ID: thirdPartyApp, Name: "Notes", Version: "1.0.0",
				Icon: "https://notes.example.test/assets/icon.svg", Entry: "https://notes.example.test/assets/index.html",
				Window: extension.AppWindow{
					Width: 900, Height: 600, MinWidth: 480, MinHeight: 320,
					Resizable: true, Mode: extension.AppWindowSingle, DefaultState: extension.AppStateNormal,
				},
				Permissions: []string{},
			}},
		},
	}
}

// systemAssets are the UI files the system application's window document reads.
func systemAssets() []extension.Asset {
	return []extension.Asset{
		{Path: taskmanager.IconAsset, Content: []byte("<svg><!-- taskmanager --></svg>")},
		{Path: taskmanager.DocumentAsset, Content: []byte("<!doctype html><title>运行视图</title>")},
	}
}

// writePackage packs one declaration with its assets and writes the artifact
// below root, which is the package directory an install reads (C-17).
func writePackage(t *testing.T, root, reference string, declaration extension.Declaration, assets []extension.Asset) string {
	t.Helper()
	content, digest, err := extension.Pack(declaration, assets)
	if err != nil {
		t.Fatalf("pack %s: %v", reference, err)
	}
	path := filepath.Join(root, filepath.FromSlash(reference))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create the package directory for %s: %v", reference, err)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write the package %s: %v", reference, err)
	}
	return digest
}

// requireReady checks one component installed with its contributions loaded.
func requireReady(t *testing.T, installation *extension.Installation, name string) {
	t.Helper()
	result, found := installation.Component(name)
	if !found || result.Phase != extension.PhaseReady {
		t.Fatalf("component %s = %+v (found %v), want ready", name, result, found)
	}
}

// requireSurface checks whether the page is served to one session.
func requireSurface(t *testing.T, shell *harness.Shell, token, page string, want bool) {
	t.Helper()
	status, body := shell.Call(t, http.MethodGet, "/api/v1/pages", nil, token)
	if status != http.StatusOK {
		t.Fatalf("list pages = %d %v", status, body)
	}
	found := false
	for _, item := range harness.Items(t, body) {
		if harness.String(item, "id") == page {
			found = true
		}
	}
	if found != want {
		t.Fatalf("page %q served = %v, want %v: %v", page, found, want, body)
	}
}

// requireApp checks whether the window application is projected to one session.
func requireApp(t *testing.T, shell *harness.Shell, token, id string, want bool) {
	t.Helper()
	_, found := appProjectionFound(t, shell, token, id)
	if found != want {
		t.Fatalf("application %q projected = %v, want %v", id, found, want)
	}
}

// appProjection reads the projection item declaring one application id.
func appProjection(t *testing.T, shell *harness.Shell, token, id string) map[string]any {
	t.Helper()
	item, found := appProjectionFound(t, shell, token, id)
	if !found {
		t.Fatalf("application %q is not projected", id)
	}
	return item
}

// appProjectionFound reports one projected application by its manifest id.
func appProjectionFound(t *testing.T, shell *harness.Shell, token, id string) (map[string]any, bool) {
	t.Helper()
	status, body := shell.Call(t, http.MethodGet, "/api/v1/apps", nil, token)
	if status != http.StatusOK {
		t.Fatalf("list applications = %d %v", status, body)
	}
	for _, item := range harness.Items(t, body) {
		if harness.String(item, "manifest", "id") == id {
			return item, true
		}
	}
	return nil, false
}

// componentSpec reads the stored spec of one system component.
func componentSpec(t *testing.T, object *unstructured.Unstructured) map[string]any {
	t.Helper()
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil || !found {
		t.Fatalf("component %s carries no spec: found=%v err=%v", object.GetName(), found, err)
	}
	return spec
}

// systemComponentCRDName is the served definition of one install request.
const systemComponentCRDName = "systemcomponents.kos.tsic.top"

// assertInstallSchema reads the SystemComponent definition the API server
// serves and checks the install request shape there, not in an object this case
// built: every served version carries exactly the frozen spec fields, no
// property anywhere in the schema is named after preinstall, and the only
// subresource is the status one. A dedicated preinstall field — top level or
// nested below spec.package — or an install subresource fails this assertion
// (KOSD-C-17). It returns the storage version's spec schema.
func assertInstallSchema(t *testing.T, cluster *harness.Cluster) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	crd, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, systemComponentCRDName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the served %s definition: %v", systemComponentCRDName, err)
	}
	var served *apiextensionsv1.JSONSchemaProps
	for _, version := range crd.Spec.Versions {
		if !version.Served || version.Schema == nil || version.Schema.OpenAPIV3Schema == nil {
			continue
		}
		root := version.Schema.OpenAPIV3Schema
		spec, found := root.Properties["spec"]
		if !found {
			t.Fatalf("the served %s version carries no spec: %v", version.Name, sortedKeys(root.Properties))
		}
		if got, want := sortedKeys(spec.Properties), []string{"disable", "package"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the %s spec schema carries %v, want the frozen install fields %v", version.Name, got, want)
		}
		artifact, found := spec.Properties["package"]
		if !found {
			t.Fatalf("the %s spec schema carries no package", version.Name)
		}
		if got, want := sortedKeys(artifact.Properties), []string{"digest", "reference"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the %s package schema carries %v, want %v", version.Name, got, want)
		}
		if version.Subresources == nil || version.Subresources.Status == nil || version.Subresources.Scale != nil {
			t.Fatalf("the served %s subresources = %+v, want the status subresource alone", version.Name, version.Subresources)
		}
		for path, name := range schemaProperties(root, "") {
			if strings.Contains(strings.ToLower(name), "preinstall") {
				t.Fatalf("the served %s schema carries the preinstall property %q at %s", version.Name, name, path)
			}
		}
		if version.Storage {
			value := spec
			served = &value
		}
	}
	if served == nil {
		t.Fatalf("the served %s definition carries no storage version", systemComponentCRDName)
	}
	return *served
}

// installKinds are the two served kinds that legitimately carry an install
// request: an extension installs through its SystemComponent and an
// application through its definition (KOSD-C-17, KOSD-C-32).
var installKinds = []string{
	"applicationdefinitions.kos.tsic.top",
	systemComponentCRDName,
}

// assertInstallSurface enumerates the served object definitions and checks
// there is no preinstall-specific shape anywhere in them: no property of any
// served kind is named after preinstall, and the only kinds carrying an install
// request are the extension component and the application definition. A
// dedicated preinstall kind, or a preinstall field added to any kind, fails
// this assertion (KOSD-C-17).
func assertInstallSurface(t *testing.T, cluster *harness.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	list, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list the served object definitions: %v", err)
	}
	found := make([]string, 0, len(installKinds))
	for _, crd := range list.Items {
		for _, version := range crd.Spec.Versions {
			if !version.Served || version.Schema == nil || version.Schema.OpenAPIV3Schema == nil {
				continue
			}
			root := version.Schema.OpenAPIV3Schema
			for path, name := range schemaProperties(root, "") {
				if strings.Contains(strings.ToLower(name), "preinstall") {
					t.Fatalf("the served %s %s schema carries the preinstall property %q at %s",
						crd.Name, version.Name, name, path)
				}
			}
			if _, carries := root.Properties["spec"].Properties["package"]; carries {
				found = append(found, crd.Name)
				break
			}
		}
	}
	sort.Strings(found)
	want := append([]string(nil), installKinds...)
	sort.Strings(want)
	if !reflect.DeepEqual(found, want) {
		t.Fatalf("the served model carries install requests in %v, want %v", found, want)
	}
}

// assertInstallRequestShape checks one stored install request against the
// served spec schema: every field it carries is declared, and it names both
// parts of its package. The expected set comes from the API server, not from
// another object this case built.
func assertInstallRequestShape(t *testing.T, schema apiextensionsv1.JSONSchemaProps, object *unstructured.Unstructured) {
	t.Helper()
	allowed := schemaLeafPaths(schema, "spec")
	requested := valueLeafPaths(componentSpec(t, object), "spec")
	for path := range requested {
		if !allowed[path] {
			t.Fatalf("the stored %s request carries %s, which the served schema does not declare: %v",
				object.GetName(), path, sortedSet(allowed))
		}
	}
	for _, path := range []string{"spec.package.reference", "spec.package.digest"} {
		if !requested[path] {
			t.Fatalf("the stored %s request carries no %s", object.GetName(), path)
		}
	}
}

// assertNoPreinstallEntry checks the console API for an install entry of its
// own: installing is the SystemComponent resource's job, so every
// install-shaped console path answers the catch-all 404. The control plane's
// route table is not exported, so this covers the documented install shapes; a
// dedicated field is caught against the served schema above.
func assertNoPreinstallEntry(t *testing.T, shell *harness.Shell, token string) {
	t.Helper()
	for _, path := range []string{
		"/api/v1/preinstalled", "/api/v1/preinstall",
		"/api/v1/install", "/api/v1/install/preinstalled",
		"/api/v1/components", "/api/v1/components/install",
		"/api/v1/system-components", "/api/v1/system-components/preinstalled",
	} {
		if status, body := shell.Call(t, http.MethodGet, path, nil, token); status != http.StatusNotFound {
			t.Fatalf("GET %s = %d %v, want the catch-all 404: the install entry is the SystemComponent resource", path, status, body)
		}
		if status, body := shell.Call(t, http.MethodPost, path, map[string]any{"component": preinstalledComponent}, token); status != http.StatusNotFound {
			t.Fatalf("POST %s = %d %v, want the catch-all 404: the install entry is the SystemComponent resource", path, status, body)
		}
	}
}

// assertSameInstallShape compares the API identity and the resulting conditions
// of a preinstalled system application and a third-party extension. The
// request field set is judged against the served schema instead of between the
// two objects, so the comparison is not self-referential.
func assertSameInstallShape(t *testing.T, preinstalled, thirdParty *unstructured.Unstructured) {
	t.Helper()
	if preinstalled.GetKind() != thirdParty.GetKind() || preinstalled.GetAPIVersion() != thirdParty.GetAPIVersion() {
		t.Fatalf("the two components use different APIs: %s %s and %s %s",
			preinstalled.GetAPIVersion(), preinstalled.GetKind(), thirdParty.GetAPIVersion(), thirdParty.GetKind())
	}
	if !reflect.DeepEqual(conditionShape(t, preinstalled), conditionShape(t, thirdParty)) {
		t.Fatalf("the two components report different conditions: %v and %v",
			conditionShape(t, preinstalled), conditionShape(t, thirdParty))
	}
}

// schemaProperties walks one schema and returns every property name by its
// path, including properties of array items and additionalProperties.
func schemaProperties(schema *apiextensionsv1.JSONSchemaProps, prefix string) map[string]string {
	names := map[string]string{}
	for name, property := range schema.Properties {
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		names[path] = name
		child := property
		for nestedPath, nestedName := range schemaProperties(&child, path) {
			names[nestedPath] = nestedName
		}
	}
	if schema.Items != nil && schema.Items.Schema != nil {
		for nestedPath, nestedName := range schemaProperties(schema.Items.Schema, prefix+"[]") {
			names[nestedPath] = nestedName
		}
	}
	if schema.AdditionalProperties != nil && schema.AdditionalProperties.Schema != nil {
		for nestedPath, nestedName := range schemaProperties(schema.AdditionalProperties.Schema, prefix+"{}") {
			names[nestedPath] = nestedName
		}
	}
	return names
}

// schemaLeafPaths lists the leaf fields one spec schema declares.
func schemaLeafPaths(schema apiextensionsv1.JSONSchemaProps, prefix string) map[string]bool {
	paths := map[string]bool{}
	if len(schema.Properties) == 0 {
		paths[prefix] = true
		return paths
	}
	for name, property := range schema.Properties {
		child := property
		for path := range schemaLeafPaths(child, prefix+"."+name) {
			paths[path] = true
		}
	}
	if schema.Items != nil && schema.Items.Schema != nil {
		for path := range schemaLeafPaths(*schema.Items.Schema, prefix) {
			paths[path] = true
		}
	}
	return paths
}

// valueLeafPaths lists the leaf fields one stored value carries.
func valueLeafPaths(value map[string]any, prefix string) map[string]bool {
	paths := map[string]bool{}
	for name, raw := range value {
		path := prefix + "." + name
		if nested, ok := raw.(map[string]any); ok {
			for nestedPath := range valueLeafPaths(nested, path) {
				paths[nestedPath] = true
			}
			continue
		}
		paths[path] = true
	}
	return paths
}

// sortedKeys returns the sorted property names of one schema.
func sortedKeys(properties map[string]apiextensionsv1.JSONSchemaProps) []string {
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// sortedSet returns one path set as a sorted slice for messages.
func sortedSet(paths map[string]bool) []string {
	keys := make([]string, 0, len(paths))
	for key := range paths {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// assertSameProjectionShape compares the two window applications' projection
// shape and phase, so a preinstalled application reads like any installed one.
func assertSameProjectionShape(t *testing.T, preinstalled, thirdParty map[string]any) {
	t.Helper()
	if !reflect.DeepEqual(keysOf(preinstalled), keysOf(thirdParty)) {
		t.Fatalf("the two projections carry different fields: %v and %v", keysOf(preinstalled), keysOf(thirdParty))
	}
	for _, item := range []map[string]any{preinstalled, thirdParty} {
		if harness.String(item, "phase") != extension.PhaseReady {
			t.Fatalf("a projection reports %q, want ready", harness.String(item, "phase"))
		}
		if harness.String(item, "digest") == "" {
			t.Fatal("a projection carries no verified package digest")
		}
	}
}

// conditionShape renders the stored conditions as their type, status and
// reason, which is what both install paths must agree on.
func conditionShape(t *testing.T, object *unstructured.Unstructured) []string {
	t.Helper()
	raw, _, err := unstructured.NestedSlice(object.Object, "status", "conditions")
	if err != nil {
		t.Fatalf("read the conditions of %s: %v", object.GetName(), err)
	}
	shape := make([]string, 0, len(raw))
	for _, entry := range raw {
		condition, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		shape = append(shape, harness.String(condition, "type")+"/"+
			harness.String(condition, "status")+"/"+harness.String(condition, "reason"))
	}
	sort.Strings(shape)
	return shape
}

// keysOf returns the sorted keys of one map.
func keysOf(object map[string]any) []string {
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
