// Package kosdtc115 verifies KOSD-AC-56: a third-party extension implements the
// same requirement as a first-party product through the same contribution path
// and behaves the same, the kernel gains no object class, capability, page or
// name branch, and removing the first-party product leaves the requirement
// served by the third party (KOSD-C-01, KOSD-C-17, KOSD-C-18, KOSD-C-19,
// KOSD-C-20, KOSD-C-21).
package kosdtc115

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	firstPartyExtension  = "kos-appstore"
	firstPartyComponent  = "kos-appstore"
	firstPartyPage       = "app-center"
	firstPartyApp        = "app-center"
	thirdPartyExtension  = "thirdparty.appcenter"
	thirdPartyComponent  = "thirdparty-appcenter"
	thirdPartyPage       = "thirdparty-app-center"
	thirdPartyApp        = "thirdparty-app-center"
	pageItemID           = "entries"
	appIcon              = "assets/icon.svg"
	appEntryFirstParty   = "https://appstore.kos.example/index.html"
	appEntryThirdParty   = "https://appcenter.thirdparty.example/index.html"
	sharedAppVersion     = "1.0.0"
	sharedPageTitle      = "应用中心"
	sharedReadOnlyReason = "由目录来源提供"
)

// product returns one product's contribution set. Both products implement the
// same requirement with the same contribution classes; only the identity and
// the origin differ, which is exactly what KOSD-AC-56 says must not matter.
func product(identifier, pageID, appID, entry string) extension.Declaration {
	return extension.Declaration{
		Identifier:       identifier,
		Version:          sharedAppVersion,
		FrameworkVersion: ">=1.0 <2.0",
		Contributions: extension.Contributions{
			Pages: []extension.Page{{
				ID: pageID, Title: sharedPageTitle, Location: "panel",
				ReadOnly: true, ReadOnlyReason: sharedReadOnlyReason,
				Items: []extension.PageItem{{
					ID: pageItemID, Label: "目录条目",
					Source: extension.PageSourceObject, Reference: pageItemID,
					Reason: sharedReadOnlyReason,
				}},
			}},
			Apps: []extension.App{{
				ID: appID, Name: sharedPageTitle, Version: sharedAppVersion,
				Icon: appIcon, Entry: entry,
				Window: extension.AppWindow{
					Width: 1200, Height: 800, MinWidth: 960, MinHeight: 640,
					Resizable: true, Mode: extension.AppWindowSingle, DefaultState: extension.AppStateNormal,
				},
				Permissions: []string{},
			}},
			Capabilities: extension.CapabilityContributions{Items: []extension.Capability{{
				Name: identifier + "/catalogue", Version: "v1",
			}}},
		},
	}
}

// TestTC115RequirementDoesNotNeedAKernelBranch installs a first-party product
// and a third-party product that serve the same requirement, compares their
// observable projections, removes the first party, and checks the third party
// keeps serving it while the kernel's own model is unchanged.
func TestTC115RequirementDoesNotNeedAKernelBranch(t *testing.T) {
	cluster := harness.Start(t)
	shell := cluster.StartShell(t)
	owner := shell.SignInOwner(t, "owner", "owner-password")
	artifacts := extension.MemoryArtifacts{}
	assets := []extension.Asset{{Path: appIcon, Content: []byte("<svg><!-- product --></svg>")}}

	kindsBefore := append([]string(nil), api.Kinds()...)
	crdsBefore := kernelCRDs(t, cluster)

	firstParty := product(firstPartyExtension, firstPartyPage, firstPartyApp, appEntryFirstParty)
	thirdParty := product(thirdPartyExtension, thirdPartyPage, thirdPartyApp, appEntryThirdParty)
	cluster.InstallPackageAssetsWith(t, firstPartyComponent, firstParty, assets, artifacts, nil)
	both := cluster.InstallPackageAssetsWith(t, thirdPartyComponent, thirdParty, assets, artifacts, nil)
	shell.Use(both)

	apps := appsByExtension(t, shell, owner)
	first, firstFound := apps[firstPartyExtension]
	third, thirdFound := apps[thirdPartyExtension]
	if !firstFound || !thirdFound {
		t.Fatalf("applications = %v, want both products", apps)
	}
	assertSameBehaviour(t, first, third)
	if first.entry == third.entry {
		t.Fatal("both products declare one origin; the case cannot tell a shared origin from a shared path")
	}
	if !strings.HasSuffix(first.entry, "/index.html") || !strings.HasSuffix(third.entry, "/index.html") {
		t.Fatalf("entries = %q and %q, want the same document path", first.entry, third.entry)
	}

	pages := pageIDs(t, shell, owner)
	if !pages[firstPartyPage] || !pages[thirdPartyPage] {
		t.Fatalf("pages = %v, want both products' pages", pages)
	}
	if len(both.Registry().ExtensionCapabilities()) != 2 {
		t.Fatalf("extension capabilities = %+v, want one per product", both.Registry().ExtensionCapabilities())
	}

	// Neither product changed the kernel's own model.
	if !reflect.DeepEqual(api.Kinds(), kindsBefore) {
		t.Fatalf("the kernel kind set changed after installing two products: %v", api.Kinds())
	}
	if after := kernelCRDs(t, cluster); !reflect.DeepEqual(crdsBefore, after) {
		t.Fatalf("the kernel object model changed: before %v after %v", crdsBefore, after)
	}

	// Remove the first-party product. The same requirement stays served by the
	// third party, with the same observable projection as when both were
	// installed: no branch on the product's name produced either answer.
	cluster.DeleteComponent(t, firstPartyComponent)
	afterRemoval := cluster.ExtensionState(t, artifacts)
	shell.Use(afterRemoval)
	apps = appsByExtension(t, shell, owner)
	if _, still := apps[firstPartyExtension]; still {
		t.Fatalf("applications after removing the first party = %v", apps)
	}
	thirdAfter, found := apps[thirdPartyExtension]
	if !found {
		t.Fatalf("applications after removing the first party = %v, want the third party", apps)
	}
	assertSameBehaviour(t, third, thirdAfter)

	pages = pageIDs(t, shell, owner)
	if pages[firstPartyPage] {
		t.Fatalf("the removed product's page is still visible: %v", pages)
	}
	if !pages[thirdPartyPage] {
		t.Fatalf("the third-party page disappeared with the first-party product: %v", pages)
	}

	// The third party alone still declares and serves its capability, and the
	// kernel model is what it was before either product existed.
	if len(afterRemoval.Registry().ExtensionCapabilities()) != 1 {
		t.Fatalf("capabilities after removal = %+v, want the third party's", afterRemoval.Registry().ExtensionCapabilities())
	}
	if after := kernelCRDs(t, cluster); !reflect.DeepEqual(crdsBefore, after) {
		t.Fatalf("the kernel object model changed after removal: before %v after %v", crdsBefore, after)
	}
}

// installedApp is the part of one application projection the case compares.
type installedApp struct {
	version     string
	icon        string
	entry       string
	window      extension.AppWindow
	permissions []string
}

// appsByExtension reads the window applications the shell serves and keys them
// by the extension that declared them (KOSD-C-73).
func appsByExtension(t *testing.T, shell *harness.Shell, token string) map[string]installedApp {
	t.Helper()
	status, body := shell.Call(t, http.MethodGet, "/api/v1/apps", nil, token)
	if status != http.StatusOK {
		t.Fatalf("list applications = %d %v", status, body)
	}
	apps := map[string]installedApp{}
	for _, item := range harness.Items(t, body) {
		manifest, ok := item["manifest"].(map[string]any)
		if !ok {
			t.Fatalf("application entry has no manifest: %v", item)
		}
		window, _, _ := unstructured.NestedMap(manifest, "window")
		permissions := []string{}
		if raw, ok := manifest["permissions"].([]any); ok {
			for _, entry := range raw {
				permissions = append(permissions, entry.(string))
			}
		}
		apps[harness.String(item, "extension")] = installedApp{
			version:     harness.String(manifest, "version"),
			icon:        harness.String(manifest, "icon"),
			entry:       harness.String(manifest, "entry"),
			window:      windowOf(window),
			permissions: permissions,
		}
	}
	return apps
}

// windowOf decodes the window section of one manifest.
func windowOf(raw map[string]any) extension.AppWindow {
	return extension.AppWindow{
		Width:        number(raw["width"]),
		Height:       number(raw["height"]),
		MinWidth:     number(raw["minWidth"]),
		MinHeight:    number(raw["minHeight"]),
		Resizable:    raw["resizable"] == true,
		Mode:         text(raw["mode"]),
		DefaultState: text(raw["defaultState"]),
	}
}

func number(value any) float64 {
	if parsed, ok := value.(float64); ok {
		return parsed
	}
	return 0
}

func text(value any) string {
	if parsed, ok := value.(string); ok {
		return parsed
	}
	return ""
}

// assertSameBehaviour compares everything a third-party product must share with
// the first-party one: version, icon path, window behaviour and permissions.
// The entry origin is not part of the behaviour; its document path is checked
// by the caller.
func assertSameBehaviour(t *testing.T, first, third installedApp) {
	t.Helper()
	if first.version != third.version {
		t.Fatalf("versions differ: first %q third %q", first.version, third.version)
	}
	if first.icon != third.icon {
		t.Fatalf("icons differ: first %q third %q", first.icon, third.icon)
	}
	if first.window != third.window {
		t.Fatalf("window behaviour differs: first %+v third %+v", first.window, third.window)
	}
	if !reflect.DeepEqual(first.permissions, third.permissions) {
		t.Fatalf("permissions differ: first %v third %v", first.permissions, third.permissions)
	}
}

// pageIDs reads the page identifiers the shell serves to one session (KOSD-C-22).
func pageIDs(t *testing.T, shell *harness.Shell, token string) map[string]bool {
	t.Helper()
	status, body := shell.Call(t, http.MethodGet, "/api/v1/pages", nil, token)
	if status != http.StatusOK {
		t.Fatalf("list pages = %d %v", status, body)
	}
	ids := map[string]bool{}
	for _, item := range harness.Items(t, body) {
		ids[harness.String(item, "id")] = true
	}
	return ids
}

// kernelCRDs lists the kernel object model's definitions, so the case compares
// the installed model instead of the static kind list alone.
func kernelCRDs(t *testing.T, cluster *harness.Cluster) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	list, err := cluster.APIExtensions.ApiextensionsV1().CustomResourceDefinitions().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list object definitions: %v", err)
	}
	names := make([]string, 0, len(list.Items))
	for _, item := range list.Items {
		if item.Spec.Group == api.Group {
			names = append(names, item.Name)
		}
	}
	return names
}
