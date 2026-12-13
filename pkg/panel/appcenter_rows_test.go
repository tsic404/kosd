package panel

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	appcenter "github.com/tsic404/kos-appstore/appcenter"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/write"
)

// panelCatalogue is the catalogue declaration seam the app-center read needs.
// It offers no entry, so the read projects only the installed applications.
type panelCatalogue struct{}

// CatalogueSources implements catalogue.Declarations.
func (panelCatalogue) CatalogueSources() []extension.CatalogueSource { return nil }

// Capabilities implements catalogue.Declarations.
func (panelCatalogue) Capabilities() []extension.Capability { return nil }

// appCenterDeclarations is the page shell's declaration seam over the page the
// appstore package ships.
type appCenterDeclarations struct{ page extension.Page }

// Pages returns the declared page.
func (d appCenterDeclarations) Pages() []extension.Page { return []extension.Page{d.page} }

// PageFor resolves the declared page for one role.
func (d appCenterDeclarations) PageFor(id string, role write.Role) (extension.Page, bool) {
	if id != d.page.ID || !d.page.Allows(role) {
		return extension.Page{}, false
	}
	return d.page, true
}

// appCenterCluster is the cluster the app-center read lists applications from.
func appCenterCluster(t *testing.T, objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatalf("register the kernel scheme: %v", err)
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}: "ApplicationList",
	}, objects...)
}

// installedApplicationObject renders one installed application the page lists.
func installedApplicationObject() *v1beta1.Application {
	application := &v1beta1.Application{}
	application.APIVersion = v1beta1.GroupVersion.String()
	application.Kind = "Application"
	application.Namespace = "apps"
	application.Name = "shared"
	application.Spec.Owner = "bob"
	application.Spec.DefinitionRef = "web"
	application.Spec.Visibility.AllowGuests = true
	application.Status.Phase = "Ready"
	return application
}

// pageItem returns one rendered item by identity.
func pageItem(t *testing.T, page pages.Page, id string) pages.Item {
	t.Helper()
	for _, item := range page.Items {
		if item.ID == id {
			return item
		}
	}
	t.Fatalf("page %s carries no item %q", page.ID, id)
	return pages.Item{}
}

// TestAppCenterPage__RendersTheInstalledItemRowByRow pins KOSD-C-53 and
// APPSTORE-C-84 through the assembly the control plane serves: the app-center
// reader the panel carries projects one row per visible instance, a row the
// session may not write stays read-only with its reason, a row it may write
// carries the modification entry, and the served item carries rowWise and rows.
// A dependency without the row projection leaves the item without rows.
func TestAppCenterPage__RendersTheInstalledItemRowByRow(t *testing.T) {
	client := appCenterCluster(t, installedApplicationObject())
	service := New(appCenterDeclarations{page: appcenter.Page()}, Config{
		Catalogue: catalogue.New(panelCatalogue{}, client),
		Dynamic:   client,
		Now:       func() time.Time { return time.Unix(0, 0) },
	})

	owner, failure := service.Read(context.Background(),
		identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
	if failure != nil {
		t.Fatalf("read the app-center page as the owner: %+v", failure)
	}
	ownerInstalled := pageItem(t, owner, appcenter.InstalledItem)
	if !ownerInstalled.RowWise || len(ownerInstalled.Rows) != 1 {
		t.Fatalf("owner installed item = %+v, want one row per installed instance", ownerInstalled)
	}
	if ownerInstalled.Entry != nil {
		t.Fatalf("owner installed entry = %+v, want the entry carried by the rows", ownerInstalled.Entry)
	}
	ownerRow := ownerInstalled.Rows[0]
	if !ownerRow.Writable || ownerRow.Reason != "" || ownerRow.Entry == nil {
		t.Fatalf("owner row = %+v, want a writable row carrying the entry", ownerRow)
	}

	guest, failure := service.Read(context.Background(),
		identity.Session{Username: "visitor", Role: write.RoleGuest}, appcenter.PageID)
	if failure != nil {
		t.Fatalf("read the app-center page as a guest: %+v", failure)
	}
	guestInstalled := pageItem(t, guest, appcenter.InstalledItem)
	if !guestInstalled.RowWise || len(guestInstalled.Rows) != 1 {
		t.Fatalf("guest installed item = %+v, want one row per installed instance", guestInstalled)
	}
	guestRow := guestInstalled.Rows[0]
	if guestRow.Writable || guestRow.Entry != nil || guestRow.Reason == "" {
		t.Fatalf("guest row = %+v, want a read-only row carrying its reason", guestRow)
	}

	// The served value carries the rows: the page read route encodes this item,
	// so a missing projection would drop rowWise and rows from the response.
	encoded, err := json.Marshal(owner)
	if err != nil {
		t.Fatalf("encode the page: %v", err)
	}
	var served struct {
		Items []struct {
			ID      string            `json:"id"`
			RowWise bool              `json:"rowWise"`
			Rows    []json.RawMessage `json:"rows"`
		} `json:"items"`
	}
	if err := json.Unmarshal(encoded, &served); err != nil {
		t.Fatalf("decode the page: %v", err)
	}
	for _, item := range served.Items {
		if item.ID != appcenter.InstalledItem {
			continue
		}
		if !item.RowWise || len(item.Rows) != 1 {
			t.Fatalf("served installed item = %+v, want rowWise with one row", item)
		}
		return
	}
	t.Fatalf("the served page carries no item %q", appcenter.InstalledItem)
}
