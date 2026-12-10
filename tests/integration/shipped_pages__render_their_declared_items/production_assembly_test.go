package shipped_pages

import (
	"encoding/json"
	"strings"
	"testing"

	appstore "github.com/tsic404/kos-appstore/declaration"
	kosconsole "github.com/tsic404/kos-console/app"
	kosnetwork "github.com/tsic404/kos-network/pkg/network"
	notification "github.com/tsic404/kos-notification/pkg/notification"
	kossettings "github.com/tsic404/kos-settings/pkg/kossettings"
	kosstorage "github.com/tsic404/kos-storage/pkg/storage"
	kosupdater "github.com/tsic404/kos-updater/pkg/updater"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/integration/harness"
)

// TestProductionAssemblyServesEveryShippedPage installs the products this
// control plane ships and reads every page they declare through the panel
// assembly the kernel builds. The case supplies no product reader: the readers
// under test are the ones the production process registers (KOSD-AC-51,
// KOSD-TC-100).
func TestProductionAssemblyServesEveryShippedPage(t *testing.T) {
	cluster := harness.Start(t)
	artifacts := extension.MemoryArtifacts{}
	shell := cluster.StartShell(t)

	cluster.Create(t, harness.Volume(harness.Namespace, "data", map[string]any{
		"owner": ownerName, "mobility": string(v1beta1.VolumeMobilityNodeLocal), "capacity": "1Gi", "storageClass": "local",
	}))
	cluster.Create(t, harness.EndpointIn(harness.Namespace, "shop-web", harness.ManagedLabels(), map[string]any{
		"kind": string(v1beta1.EndpointKindHTTPHost), "targetApp": application, "host": host,
	}))

	// A product that publishes a manifest rather than the kernel's declaration
	// type is installed verbatim, so the page under test is the one the product
	// ships.
	installManifest(t, cluster, "console", consoleDeclaration(t), artifacts)
	installManifest(t, cluster, "notification", notification.Manifest(), artifacts)

	appstoreDeclaration, err := appstore.Declaration()
	if err != nil {
		t.Fatalf("read the app-center declaration: %v", err)
	}
	// The installation writes the definitions of the classes an installed
	// component declares; the acceptance harness does not, so the case serves
	// them here to keep the notification page on its real class.
	cluster.InstallCRDWithStatus(t, notification.APIGroup, notification.ObjectVersion,
		notification.KindChannel, notification.ResourceChannel, false)
	cluster.InstallCRDWithStatus(t, notification.APIGroup, notification.ObjectVersion,
		notification.KindSubscription, notification.ResourceSubscription, false)
	cluster.InstallCRDWithStatus(t, notification.APIGroup, notification.ObjectVersion,
		notification.KindDeliveryRecord, notification.ResourceDeliveryRecord, false)
	cluster.CreateClusterObject(t, notification.APIGroup, notification.ObjectVersion,
		notification.ResourceChannel, "", map[string]any{
			"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
			"kind":       notification.KindChannel,
			"metadata":   map[string]any{"name": "hooks"},
			"spec":       map[string]any{"kind": notification.ChannelKindWebhook, "endpoint": "https://hooks.example.test/kos"},
		})

	cluster.InstallPackageWith(t, "appstore", appstoreDeclaration, artifacts, nil)
	cluster.InstallPackageWith(t, "network", kosnetwork.Declaration(), artifacts, nil)
	cluster.InstallPackageWith(t, "updater", kosupdater.Declaration(), artifacts, nil)
	storagePackage, _, err := kosstorage.Package()
	if err != nil {
		t.Fatalf("build the storage package: %v", err)
	}
	storageDeclaration, err := kosstorage.InstallDeclaration(storagePackage)
	if err != nil {
		t.Fatalf("read the storage declaration: %v", err)
	}
	cluster.InstallPackageWith(t, "storage", storageDeclaration, artifacts, nil)
	// The last pass reads every component installed so far, so this projection
	// carries every product's pages.
	installation := cluster.InstallPackageWith(t, "settings", kossettings.Declaration(), artifacts, shell.Retention())
	shell.Use(installation)

	token := shell.SignInOwner(t, ownerName, ownerPassword)
	listed := readPages(t, shell, token)
	for _, id := range []string{
		"app-center", "terminal", kosupdater.PageComponents, kosupdater.PageUpdates,
		kossettings.PageSettings, kossettings.PageUsers, kosstorage.PageStorage,
		notification.PageNotification, kosnetwork.PageNetwork,
	} {
		if !listed[id] {
			t.Fatalf("page %q is not listed; the production assembly must serve it", id)
		}
		page := readPage(t, shell, token, id)
		items, ok := page["items"].([]any)
		if !ok || len(items) == 0 {
			t.Fatalf("page %q renders no items: %v", id, page)
		}
	}

	// The storage and network items come from the cluster objects the case
	// wrote, and the notification item from its declared class, so the values
	// are the declared sources rather than invented ones.
	assertItemContains(t, readPage(t, shell, token, kosstorage.PageStorage), kosstorage.ItemVolumes, "data")
	assertItemContains(t, readPage(t, shell, token, kosnetwork.PageNetwork), kosnetwork.ItemEndpoints, host)
	assertItemContains(t, readPage(t, shell, token, notification.PageNotification), notification.ItemChannels, "hooks")
}

// installManifest installs one component whose declaration travels as a
// manifest document.
func installManifest(t *testing.T, cluster *harness.Cluster, name string, manifest map[string]any, artifacts extension.MemoryArtifacts) {
	t.Helper()
	cluster.InstallPackageManifest(t, name, manifest, artifacts)
}

// consoleDeclaration renders the console product's declaration as the document
// its package carries.
func consoleDeclaration(t *testing.T) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(kosconsole.Declaration())
	if err != nil {
		t.Fatalf("encode the console declaration: %v", err)
	}
	document := map[string]any{}
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode the console declaration: %v", err)
	}
	return document
}

// itemValue returns one page item's value.
func itemValue(t *testing.T, page map[string]any, id string) any {
	t.Helper()
	item, known := itemsByID(t, page)[id]
	if !known {
		t.Fatalf("page %q is missing item %q", harness.String(page, "id"), id)
	}
	return item["value"]
}

// assertItemContains checks one item's value names a fact the case wrote.
func assertItemContains(t *testing.T, page map[string]any, id, want string) {
	t.Helper()
	encoded, err := json.Marshal(itemValue(t, page, id))
	if err != nil {
		t.Fatalf("encode item %q: %v", id, err)
	}
	if !strings.Contains(string(encoded), want) {
		t.Fatalf("item %q = %s, want it to contain %q", id, encoded, want)
	}
}
