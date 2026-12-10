// Package surface_ownership judges KOSD-AC-51 on this repository's side: every surface
// the AC names carries exactly one owning project and that project's AC, the
// entry appears when the declaring component is installed, disappears when
// that component is uninstalled, and no served surface is left without an
// owner (KOSD-TC-101).
//
// The declarations are the products' own where this build carries them:
// kos-taskmanager, kos-settings, kos-network, kos-devicemanager, kos-updater
// and kos-diagnostics are imported directly, and the storage page comes from the
// shared acceptance fixture whose module cannot be imported here (see
// tests/integration/fixtures/storage). kos-appstore, kos-notification,
// kos-dashboard and kos-console are modeled minimally in this package: the page
// identities, locations and the desktop's notification-centre item are the ones
// those products declare, while their item readers and contents are the owning
// projects' own acceptance. KOSD-AC-51 judges attribution, completeness and
// start/stop consistency of the kernel's declaration and install loop, which is
// what this case drives; the detailed per-surface criteria stay with the
// project AC each surface points at.
package surface_ownership

import (
	"net/http"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"

	taskmanager "github.com/tsic404/kos-taskmanager/app"

	kosdevicemanager "github.com/tsic404/kos-devicemanager/pkg/devicemanager"
	kosdiagnostics "github.com/tsic404/kos-diagnostics"
	kosnetwork "github.com/tsic404/kos-network/pkg/network"
	kossettings "github.com/tsic404/kos-settings/pkg/kossettings"
	kosupdater "github.com/tsic404/kos-updater/pkg/updater"
	kosstorage "github.com/tsic404/kosd/tests/integration/fixtures/storage"
)

const (
	ownerName     = "owner"
	ownerPassword = "owner-password"

	notificationCenterItem = "notifications"
)

// surface is one surface KOSD-AC-51 names and the project AC that owns it.
// The page field is the page identity it appears as; item is the item
// identity within that page when the surface is an item of a page.
type surface struct {
	page  string
	item  string
	title string
	owner string
	ac    string
}

// id renders the surface identity the case reports.
func (s surface) id() string {
	if s.item == "" {
		return s.page
	}
	return s.page + "#" + s.item
}

// acPrefix maps an owning project to the prefix its project ACs carry, so the
// table's attribution can be checked against the project it names.
var acPrefix = map[string]string{
	"kos-taskmanager":   "TASK-AC-",
	"kos-storage":       "STORAGE-AC-",
	"kos-network":       "NET-AC-",
	"kos-devicemanager": "DEVICE-AC-",
	"kos-settings":      "SETTINGS-AC-",
	"kos-updater":       "UPDATER-AC-",
	"kos-diagnostics":   "DIAG-AC-",
	"kos-notification":  "NOTIFY-AC-",
	"kos-dashboard":     "DASH-AC-",
	"kos-appstore":      "APPSTORE-AC-",
	"kos-console":       "CONSOLE-AC-",
}

// surfaces is the surface set KOSD-AC-51 names in its order: the nine panel
// pages, the settings page, the notification page, the desktop, the app centre,
// the application detail page, the notification centre and the terminal.
var surfaces = []surface{
	{page: taskmanager.PageOverview, title: "概览", owner: "kos-taskmanager", ac: "TASK-AC-1"},
	{page: taskmanager.PageApplications, title: "应用", owner: "kos-taskmanager", ac: "TASK-AC-2"},
	{page: "storage", title: "存储", owner: "kos-storage", ac: "STORAGE-AC-1"},
	{page: "network", title: "网络", owner: "kos-network", ac: "NET-AC-1"},
	{page: "devices", title: "设备", owner: "kos-devicemanager", ac: "DEVICE-AC-1"},
	{page: "users", title: "用户", owner: "kos-settings", ac: "SETTINGS-AC-1"},
	{page: "components", title: "组件", owner: "kos-updater", ac: "UPDATER-AC-1"},
	{page: "updates", title: "更新", owner: "kos-updater", ac: "UPDATER-AC-1"},
	{page: "diagnostics", title: "诊断", owner: "kos-diagnostics", ac: "DIAG-AC-1"},
	{page: "settings", title: "系统设置", owner: "kos-settings", ac: "SETTINGS-AC-31"},
	{page: "notification", title: "通知页", owner: "kos-notification", ac: "NOTIFY-AC-3"},
	{page: "desktop", title: "桌面", owner: "kos-dashboard", ac: "DASH-AC-1"},
	{page: "desktop", item: notificationCenterItem, title: "通知中心", owner: "kos-dashboard", ac: "DASH-AC-1"},
	{page: "app-center", title: "应用中心", owner: "kos-appstore", ac: "APPSTORE-AC-28"},
	{page: taskmanager.PageDetail, title: "应用详情", owner: "kos-taskmanager", ac: "TASK-AC-4"},
	{page: "terminal", title: "终端", owner: "kos-console", ac: "CONSOLE-AC-7..16"},
}

// product is one installed system application and the declaration it packs.
type product struct {
	name        string
	declaration extension.Declaration
}

// TestSurfaces__have_one_owner checks the frozen attribution itself before any
// cluster is built: every named surface is present exactly once, and each one
// names one project whose ACs carry the project's own prefix.
func TestSurfaces__have_one_owner(t *testing.T) {
	seen := map[string]surface{}
	for _, surface := range surfaces {
		if surface.page == "" {
			t.Fatalf("surface %q names no page", surface.title)
		}
		if surface.owner == "" {
			t.Fatalf("surface %q has no owning project", surface.title)
		}
		if surface.ac == "" {
			t.Fatalf("surface %q has no project AC", surface.title)
		}
		prefix, known := acPrefix[surface.owner]
		if !known {
			t.Fatalf("surface %q names %q, which has no project AC prefix", surface.title, surface.owner)
		}
		if !strings.HasPrefix(surface.ac, prefix) {
			t.Fatalf("surface %q names %s under %q, not the owning project's %s",
				surface.title, surface.owner, surface.ac, prefix)
		}
		if _, duplicated := seen[surface.id()]; duplicated {
			t.Fatalf("surface %q is listed twice", surface.title)
		}
		seen[surface.id()] = surface
	}
	if len(surfaces) != 16 {
		t.Fatalf("the design names %d surfaces, want 16", len(surfaces))
	}
}

// TestEntries__follow_their_declarer installs every surface's declaring
// product, checks the served surface set against the attribution table after
// each install, then uninstalls three products and checks that only their own
// entries withdraw.
func TestEntries__follow_their_declarer(t *testing.T) {
	cluster := harness.Start(t)
	shell := cluster.StartShell(t)
	owner := shell.SignInOwner(t, ownerName, ownerPassword)

	products := products(t)
	all := pageOwners(t, products)
	assertPageOwners(t, surfacePages(), all)

	artifacts := extension.MemoryArtifacts{}
	declared := map[string]string{}
	var installation *extension.Installation
	for _, product := range products {
		// The system application packs its window document and icon; the channel
		// this case uses must carry them, or its application class fails to load
		// and the component degrades.
		if product.name == "kos-taskmanager" {
			installation = cluster.InstallPackageAssetsWith(t, product.name, product.declaration, taskmanagerAssets(),
				artifacts, shell.Retention())
		} else {
			installation = cluster.InstallPackageWith(t, product.name, product.declaration, artifacts, shell.Retention())
		}
		shell.Use(installation)
		// The served set is the union of the declarations installed so far: the
		// shell carries no page outside them (KOSD-AC-51, C-53).
		for id, owner := range all {
			if owner == product.name {
				declared[id] = owner
			}
		}
		assertServed(t, shell, owner, declared)
	}

	// Every named surface is served by the project that owns it, and the
	// notification centre is the desktop page's own item.
	for _, surface := range surfaces {
		if got := all[surface.page]; got != surface.owner {
			t.Fatalf("surface %q is served by %q, want its declarer %q", surface.id(), got, surface.owner)
		}
	}
	if !registryItems(t, installation, "desktop", notificationCenterItem) {
		t.Fatalf("the desktop page carries no %q item, so the notification centre is not a surface", notificationCenterItem)
	}

	// Uninstall the desktop, the terminal and the run-view products one by
	// one: each withdrawal removes that product's entries and keeps the rest.
	remaining := products
	for _, name := range []string{"kos-dashboard", "kos-console", "kos-taskmanager"} {
		cluster.DeleteComponent(t, name)
		installation = cluster.ExtensionState(t, artifacts)
		shell.Use(installation)
		remaining = retained(remaining, name)
		want := pageOwners(t, remaining)
		assertServed(t, shell, owner, want)
		for _, surface := range surfaces {
			if surface.owner != name {
				continue
			}
			if got := want[surface.page]; got == surface.owner {
				t.Fatalf("after uninstalling %s, surface %q is still attributed to it", name, surface.id())
			}
		}
		if name == "kos-dashboard" {
			if _, found := installation.Registry().PageFor("desktop", write.RoleOwner); found {
				t.Fatal("after uninstalling the desktop product the notification centre is still served")
			}
		}
	}
}

// products returns the declarations of the system applications whose surfaces
// KOSD-AC-51 names.
func products(t *testing.T) []product {
	t.Helper()
	return []product{
		{"kos-taskmanager", harness.TaskmanagerDeclaration(t)},
		{"kos-settings", kossettings.Declaration()},
		{"kos-storage", kosstorage.Declaration()},
		{"kos-network", kosnetwork.Declaration()},
		{"kos-devicemanager", kosdevicemanager.Declaration()},
		{"kos-updater", kosupdater.Declaration()},
		{"kos-diagnostics", kosdiagnostics.Declaration()},
		{"kos-notification", notificationDeclaration()},
		{"kos-dashboard", dashboardDeclaration()},
		{"kos-appstore", appstoreDeclaration()},
		{"kos-console", consoleDeclaration()},
	}
}

// taskmanagerAssets are the UI files the imported system application's window
// document and icon name, so its application class loads from the package.
func taskmanagerAssets() []extension.Asset {
	return []extension.Asset{
		{Path: taskmanager.IconAsset, Content: []byte("<svg><!-- taskmanager --></svg>")},
		{Path: taskmanager.DocumentAsset, Content: []byte("<!doctype html><title>运行视图</title>")},
	}
}

// notificationDeclaration is the minimal stand-in for kos-notification: the
// notification page the product declares, whose items and read path are the
// product's own acceptance.
func notificationDeclaration() extension.Declaration {
	return singlePage("kos-notification", "notification", "通知页", "panel")
}

// dashboardDeclaration is the minimal stand-in for kos-dashboard: the desktop
// page with the notification-centre item, whose entries, item values and
// preference domains are the product's own acceptance.
func dashboardDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "kos-dashboard",
		Version:    "1.0.0",
		Contributions: extension.Contributions{
			Pages: []extension.Page{{
				ID: "desktop", Title: "桌面", Location: "desktop", RequiredRole: string(write.RoleGuest),
				Items: []extension.PageItem{
					{ID: "entries", Label: "桌面条目", Source: extension.PageSourceObject, Reference: "DesktopEntry", Reason: "桌面只打开应用，不修改应用"},
					{ID: "applications", Label: "已安装应用", Source: extension.PageSourceObject, Reference: "Application", Reason: "桌面只打开应用，不修改应用"},
					{ID: "recent", Label: "最近使用", Source: extension.PageSourceLocal, Store: "desktop.recent", Reason: "最近使用只存在于浏览器"},
					{ID: notificationCenterItem, Label: "通知中心", Source: extension.PageSourceObject, Reference: "Event", Reason: "通知只由控制面事件流写入"},
				},
			}},
		},
	}
}

// appstoreDeclaration is the minimal stand-in for kos-appstore: the app-centre
// page the product declares, whose catalogue source and window application are
// the product's own acceptance.
func appstoreDeclaration() extension.Declaration {
	return singlePage("kos-appstore", "app-center", "应用中心", "panel")
}

// consoleDeclaration is the minimal stand-in for kos-console: the native
// terminal page the product declares, whose sessions and targets are the
// product's own acceptance.
func consoleDeclaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "kos-console",
		Version:    "1.0.0",
		Contributions: extension.Contributions{
			Pages: []extension.Page{{
				ID: "terminal", Title: "终端", Location: "desktop", RequiredRole: string(write.RoleMember),
				Items: []extension.PageItem{{
					ID: "targets", Label: "目标类型与执行身份", Source: extension.PageSourceLocal,
					Store: "terminal.targets", Reason: "目标清单按账号权限读取",
				}},
			}},
		},
	}
}

// singlePage builds the one-page stand-in declaration shared by the products
// whose pages carry no item the kernel renders in this build.
func singlePage(identifier, pageID, title, location string) extension.Declaration {
	return extension.Declaration{
		Identifier: identifier,
		Version:    "1.0.0",
		Contributions: extension.Contributions{
			Pages: []extension.Page{{
				ID: pageID, Title: title, Location: location,
				Items: []extension.PageItem{{
					ID: pageID + "-items", Label: title, Source: extension.PageSourceLocal,
					Store: pageID + ".items", Reason: "本页只读展示",
				}},
			}},
		},
	}
}

// pageOwners maps every page a product declares to the product declaring it.
func pageOwners(t *testing.T, products []product) map[string]string {
	t.Helper()
	owners := map[string]string{}
	for _, product := range products {
		if product.declaration.Identifier != product.name {
			t.Fatalf("the declaration of %s carries identifier %q", product.name, product.declaration.Identifier)
		}
		for _, page := range product.declaration.Contributions.Pages {
			if page.ID == "" {
				t.Fatalf("product %s declares a page without an identity", product.name)
			}
			if _, found := owners[page.ID]; found {
				t.Fatalf("page %q is declared by two products, so its attribution is not unique", page.ID)
			}
			owners[page.ID] = product.name
		}
	}
	return owners
}

// retained returns the products with the named one removed.
func retained(products []product, removed string) []product {
	retained := make([]product, 0, len(products)-1)
	for _, product := range products {
		if product.name == removed {
			continue
		}
		retained = append(retained, product)
	}
	return retained
}

// surfacePages lists the page identities the surface table names.
func surfacePages() map[string]bool {
	pages := map[string]bool{}
	for _, surface := range surfaces {
		pages[surface.page] = true
	}
	return pages
}

// assertPageOwners checks the declared set attributes every page KOSD-AC-51
// names to a known surface project.
func assertPageOwners(t *testing.T, names map[string]bool, declared map[string]string) {
	t.Helper()
	for page := range names {
		owner, found := declared[page]
		if !found {
			t.Fatalf("surface page %q is not declared by any installed product", page)
		}
		if _, known := acPrefix[owner]; !known {
			t.Fatalf("surface page %q is declared by %q, which is not a KOSD-AC-51 surface project", page, owner)
		}
	}
}

// assertServed checks the page projection against the declared set.
func assertServed(t *testing.T, shell *harness.Shell, token string, declared map[string]string) {
	t.Helper()
	status, body := shell.Call(t, http.MethodGet, "/api/v1/pages", nil, token)
	if status != http.StatusOK {
		t.Fatalf("list pages = %d %v", status, body)
	}
	served := map[string]bool{}
	for _, item := range harness.Items(t, body) {
		id := harness.String(item, "id")
		if id == "" {
			t.Fatalf("the page projection carries a row without an identity: %v", item)
		}
		served[id] = true
	}
	for id := range declared {
		if !served[id] {
			t.Fatalf("page %q of the installed products is not served: %v", id, served)
		}
	}
	for id := range served {
		if _, found := declared[id]; !found {
			t.Fatalf("page %q is served without a declarer: %v", id, declared)
		}
	}
}

// registryItems reports whether one declared page carries the named item.
func registryItems(t *testing.T, installation *extension.Installation, page, item string) bool {
	t.Helper()
	declared, found := installation.Registry().PageFor(page, write.RoleOwner)
	if !found {
		t.Fatalf("page %q is not in the projection after the installs", page)
	}
	for _, declaredItem := range declared.Items {
		if declaredItem.ID == item {
			return true
		}
	}
	return false
}
