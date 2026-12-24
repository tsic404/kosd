package panel

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	appcenter "github.com/tsic404/kos-appstore/appcenter"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/write"
)

// appCenterV1Page declares the app-center page the pinned package ships with
// the APPSTORE-C-87 instance action declaration and the three C-84 actions.
func appCenterV1Page() extension.Page {
	page := appcenter.Page()
	page.Contributor = appcenter.Identifier
	page.InstanceActionProtocol = &extension.InstanceActionProtocol{
		Version: extension.InstanceActionProtocolVersion,
		Entries: map[string]extension.InstanceActionEntry{
			extension.InstanceActionUpgrade: {
				Preflight:    extension.InstanceActionStep{Method: "POST", Path: extension.InstanceActionPrototypePath(extension.InstanceActionUpgrade, "preflight")},
				Confirmation: extension.InstanceActionStep{Method: "POST", Path: extension.InstanceActionPrototypePath(extension.InstanceActionUpgrade, "confirmation")},
			},
			extension.InstanceActionRollback: {
				Preflight:    extension.InstanceActionStep{Method: "POST", Path: extension.InstanceActionPrototypePath(extension.InstanceActionRollback, "preflight")},
				Confirmation: extension.InstanceActionStep{Method: "POST", Path: extension.InstanceActionPrototypePath(extension.InstanceActionRollback, "confirmation")},
			},
			extension.InstanceActionUninstall: {
				Preflight:    extension.InstanceActionStep{Method: "POST", Path: extension.InstanceActionPrototypePath(extension.InstanceActionUninstall, "preflight")},
				Confirmation: extension.InstanceActionStep{Method: "POST", Path: extension.InstanceActionPrototypePath(extension.InstanceActionUninstall, "confirmation")},
			},
		},
	}
	page.Actions = []extension.Action{
		{ID: appcenter.InstallAction, Method: "POST", Path: appcenter.ApplicationPath,
			RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
		{ID: appcenter.UpgradeAction, Method: "POST", Path: "/api/v1/instances",
			RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
		{ID: appcenter.RollbackAction, Method: "POST", Path: "/api/v1/instances",
			RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
		{ID: appcenter.UninstallAction, Method: "POST", Path: "/api/v1/instances",
			RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember), HasRequiredRoles: true},
	}
	return page
}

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
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}:           "ApplicationList",
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applicationdefinitions"}: "ApplicationDefinitionList",
	}, objects...)
}

// installedApplicationObject renders one installed application the page lists.
func installedApplicationObject() *v1beta1.Application {
	return installedApplication("apps", "shared", "uid-1", "bob", "web", "demo", "web", "1.0.0", "sha256:current")
}

// installedApplication renders one installed application with a catalogue
// baseline.
func installedApplication(namespace, name, uid, owner, definitionRef, source, entry, version, digest string) *v1beta1.Application {
	application := &v1beta1.Application{}
	application.APIVersion = v1beta1.GroupVersion.String()
	application.Kind = "Application"
	application.Namespace = namespace
	application.Name = name
	application.UID = types.UID(uid)
	application.Spec.Owner = owner
	application.Spec.DefinitionRef = definitionRef
	application.Spec.Visibility.AllowGuests = true
	application.Status.Phase = "Ready"
	application.Status.Applied = &v1beta1.AppliedState{
		DefinitionDigest:  digest,
		DefinitionVersion: version,
		CatalogueSource:   source,
		CatalogueEntry:    entry,
	}
	return application
}

// catalogueDefinition renders one definition with catalogue attribution and a
// stable UID.
func catalogueDefinition(name, version, digest, source, entry, uid string) *v1beta1.ApplicationDefinition {
	definition := &v1beta1.ApplicationDefinition{}
	definition.APIVersion = v1beta1.GroupVersion.String()
	definition.Kind = "ApplicationDefinition"
	definition.Name = name
	definition.UID = types.UID(uid)
	definition.Labels = map[string]string{
		catalogue.SourceLabel: source,
		catalogue.EntryLabel:  entry,
	}
	definition.Spec.Package = v1beta1.PackageIdentity{Version: version, Digest: digest, DataFormat: "1"}
	return definition
}

// panelOffers is the in-memory offer store the row projector reads.
type panelOffers struct {
	items map[string]change.Offer
}

func newPanelOffers(offers ...change.Offer) *panelOffers {
	store := &panelOffers{items: map[string]change.Offer{}}
	for _, offer := range offers {
		store.items[offer.Source+"/"+offer.Entry] = offer
	}
	return store
}

func (m *panelOffers) Get(_ context.Context, source, entry string) (*change.Offer, error) {
	offer, ok := m.items[source+"/"+entry]
	if !ok {
		return nil, nil
	}
	copied := offer
	return &copied, nil
}

func (m *panelOffers) Put(_ context.Context, offer change.Offer, _ time.Time) error {
	m.items[offer.Source+"/"+offer.Entry] = offer
	return nil
}

func (m *panelOffers) Withdraw(_ context.Context, source, entry string, _ time.Time) error {
	key := source + "/" + entry
	offer, ok := m.items[key]
	if !ok || !offer.Published {
		return change.ErrOfferNotPublished
	}
	offer.Published = false
	m.items[key] = offer
	return nil
}

func (m *panelOffers) List(context.Context) ([]change.Offer, error) {
	list := make([]change.Offer, 0, len(m.items))
	for _, offer := range m.items {
		list = append(list, offer)
	}
	return list, nil
}

// panelAuthorizer judges requests with a test-supplied rule; nil allows.
type panelAuthorizer struct {
	decide func(controlplane.Request) error
}

// Decide implements controlplane.Authorizer.
func (a panelAuthorizer) Decide(_ context.Context, request controlplane.Request) (controlplane.Grant, error) {
	if a.decide != nil {
		return controlplane.Grant{}, a.decide(request)
	}
	return controlplane.Grant{}, nil
}

// panelFixture builds one application and its current definition, candidate
// snapshot and published offer.
func panelFixture(t *testing.T) (*dynamicfake.FakeDynamicClient, *panelOffers, *v1beta1.Application) {
	t.Helper()
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	application := installedApplicationObject()
	client := appCenterCluster(t,
		application,
		catalogueDefinition("web", "1.0.0", "sha256:current", "demo", "web", "def-current"),
		catalogueDefinition(candidateName, "2.0.0", "sha256:candidate", "demo", "web", "snap-uid-1"),
	)
	offers := newPanelOffers(change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:candidate",
		SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	})
	return client, offers, application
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

func allInstanceActions() []string {
	return []string{
		extension.InstanceActionUpgrade,
		extension.InstanceActionRollback,
		extension.InstanceActionUninstall,
		appcenter.InstallAction,
	}
}

// TestAppCenterPage__RendersTheInstalledItemRowByRow pins KOSD-C-53 and
// APPSTORE-C-87 through the assembly the control plane serves: with a ready
// v1 contribution the app-center reader projects one row per visible instance,
// a row the session may not write stays read-only with its reason, a row it may
// write carries the upgrade entry, and the served item carries rowWise and rows.
func TestAppCenterPage__RendersTheInstalledItemRowByRow(t *testing.T) {
	client, offers, _ := panelFixture(t)
	service := New(appCenterDeclarations{page: appCenterV1Page()}, Config{
		Catalogue:       catalogue.New(panelCatalogue{}, client),
		Dynamic:         client,
		Now:             func() time.Time { return time.Unix(0, 0) },
		InstanceActions: routesReady(),
		RowProjector: AppCenterRowProjector{
			Source:     controlplane.NewClusterSource(client),
			Authorizer: identity.Authorizer{},
			Offers:     offers,
		},
	})
	ctx := pages.WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})

	owner, failure := service.Read(ctx,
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
	if ownerRow.Entry.Action != extension.InstanceActionUpgrade ||
		ownerRow.Entry.Method != "POST" ||
		ownerRow.Entry.Path != "/api/v1/instances/apps/shared/upgrade" {
		t.Fatalf("owner entry = %+v, want the bound upgrade confirmation", ownerRow.Entry)
	}
	if ownerRow.Entry.Preflight == nil ||
		ownerRow.Entry.Preflight.Path != "/api/v1/instances/apps/shared/upgrade-preflight" {
		t.Fatalf("owner preflight = %+v, want the bound upgrade preflight", ownerRow.Entry.Preflight)
	}
	if body, _ := ownerRow.Entry.Preflight.Body.(map[string]any); body["targetDigest"] != "sha256:candidate" {
		t.Fatalf("owner preflight body = %#v, want the published candidate digest", ownerRow.Entry.Preflight.Body)
	}
	value, ok := ownerRow.Value.(map[string]any)
	if !ok {
		t.Fatalf("owner row value = %#v, want a decoded map", ownerRow.Value)
	}
	if value["uid"] != "uid-1" {
		t.Fatalf("owner row uid = %v, want the authoritative uid-1", value["uid"])
	}
	update, _ := value["update"].(map[string]any)
	if _, found := update["blockedReason"]; found {
		t.Fatalf("writable row kept blockedReason: %#v", value)
	}
	links, _ := value["links"].(map[string]any)
	if links["rollbackPreflight"] != "/api/v1/instances/apps/shared/rollback-preflight" ||
		links["uninstallPreflight"] != "/api/v1/instances/apps/shared/uninstall-preflight" ||
		links["changes"] != "/api/v1/instances/apps/shared/changes" {
		t.Fatalf("owner links = %#v, want the bound auxiliary group", links)
	}

	guest, failure := service.Read(ctx,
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

// appCenterLegacyPage is the pinned app-center page as the shell loads it:
// the loader attributes the page to the declaring app-center contribution.
// This declaration predates preview-confirm-v1 and carries no protocol.
func appCenterLegacyPage() extension.Page {
	page := appcenter.Page()
	page.Contributor = appcenter.Identifier
	return page
}

// TestAppCenterPage__closesTheInstanceRowsWithoutAReadyContribution pins the
// APPSTORE-C-87 fallback: a page that carries the legacy routes but no v1
// declaration, or an assembly without the v1 handlers, drops the three instance
// actions and renders every instance row read-only with the unsupported reason
// instead of degrading to the old write entries.
func TestAppCenterPage__closesTheInstanceRowsWithoutAReadyContribution(t *testing.T) {
	client, offers, _ := panelFixture(t)
	legacy := appCenterLegacyPage()
	if legacy.InstanceActionProtocol != nil {
		t.Fatalf("the pinned legacy app-center page declares a protocol: %+v", legacy.InstanceActionProtocol)
	}
	cases := []struct {
		name     string
		page     extension.Page
		instance pages.InstanceActions
	}{
		{"legacy page", legacy, routesReady()},
		{"unregistered routes", appCenterV1Page(), AppCenterInstanceActions{Routes: map[string]bool{}}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			service := New(appCenterDeclarations{page: testCase.page}, Config{
				Catalogue:       catalogue.New(panelCatalogue{}, client),
				Dynamic:         client,
				Now:             func() time.Time { return time.Unix(0, 0) },
				InstanceActions: testCase.instance,
				RowProjector: AppCenterRowProjector{
					Source:     controlplane.NewClusterSource(client),
					Authorizer: identity.Authorizer{},
					Offers:     offers,
				},
			})
			ctx := pages.WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})
			owner, failure := service.Read(ctx,
				identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
			if failure != nil {
				t.Fatalf("read the app-center page as the owner: %+v", failure)
			}
			var actions []string
			for _, action := range owner.Actions {
				actions = append(actions, action.ID)
			}
			if !slices.Equal(actions, []string{appcenter.InstallAction}) {
				t.Fatalf("page actions = %v, want only install", actions)
			}
			summaries := service.List(identity.Session{Username: "root", Role: write.RoleOwner})
			if len(summaries) != 1 {
				t.Fatalf("summaries = %+v", summaries)
			}
			var summaryActions []string
			for _, action := range summaries[0].Actions {
				summaryActions = append(summaryActions, action.ID)
			}
			if !slices.Equal(summaryActions, []string{appcenter.InstallAction}) {
				t.Fatalf("summary actions = %v, want only install", summaryActions)
			}
			item := pageItem(t, owner, appcenter.InstalledItem)
			if !item.RowWise || len(item.Rows) != 1 {
				t.Fatalf("installed item = %+v, want one row", item)
			}
			row := item.Rows[0]
			if row.Writable || row.Entry != nil || row.Reason != "当前部署不支持实例操作" {
				t.Fatalf("owner row = %+v, want the read-only unsupported fallback", row)
			}
			if owner.InstanceActionProtocol != "" {
				t.Fatalf("page = %+v, want the negotiation marker omitted", owner)
			}
		})
	}
}

// TestAppCenterRowProjection__BindsSameNameInstancesByNamespace covers
// APPSTORE-C-87 / APPSTORE-TC-176: two namespaces with the same instance name
// receive their own confirmation paths and candidate digests.
func TestAppCenterRowProjection__BindsSameNameInstancesByNamespace(t *testing.T) {
	firstSnapshot := catalogue.SnapshotName("demo", "web", "sha256:candidate-a")
	secondSnapshot := catalogue.SnapshotName("demo", "web2", "sha256:candidate-b")
	client := appCenterCluster(t,
		installedApplication("apps", "shared", "uid-1", "bob", "web-a", "demo", "web", "1.0.0", "sha256:current-a"),
		installedApplication("apps2", "shared", "uid-2", "bob", "web-b", "demo", "web2", "1.0.0", "sha256:current-b"),
		catalogueDefinition("web-a", "1.0.0", "sha256:current-a", "demo", "web", "def-a"),
		catalogueDefinition("web-b", "1.0.0", "sha256:current-b", "demo", "web2", "def-b"),
		catalogueDefinition(firstSnapshot, "2.0.0", "sha256:candidate-a", "demo", "web", "snap-a"),
		catalogueDefinition(secondSnapshot, "2.0.0", "sha256:candidate-b", "demo", "web2", "snap-b"),
	)
	offers := newPanelOffers(
		change.Offer{Source: "demo", Entry: "web", Digest: "sha256:candidate-a", SnapshotName: firstSnapshot, SnapshotUID: "snap-a", Version: "2.0.0", OfferRevision: 1, Published: true},
		change.Offer{Source: "demo", Entry: "web2", Digest: "sha256:candidate-b", SnapshotName: secondSnapshot, SnapshotUID: "snap-b", Version: "2.0.0", OfferRevision: 1, Published: true},
	)
	service := New(appCenterDeclarations{page: appCenterV1Page()}, Config{
		Catalogue:       catalogue.New(panelCatalogue{}, client),
		Dynamic:         client,
		Now:             func() time.Time { return time.Unix(0, 0) },
		InstanceActions: routesReady(),
		RowProjector: AppCenterRowProjector{
			Source:     controlplane.NewClusterSource(client),
			Authorizer: identity.Authorizer{},
			Offers:     offers,
		},
	})
	ctx := pages.WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})
	owner, failure := service.Read(ctx, identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
	if failure != nil {
		t.Fatalf("read the page: %+v", failure)
	}
	rows := pageItem(t, owner, appcenter.InstalledItem).Rows
	if len(rows) != 2 {
		t.Fatalf("rows = %+v, want two instances", rows)
	}
	byNamespace := map[string]pages.ItemRow{}
	for _, row := range rows {
		value, _ := row.Value.(map[string]any)
		namespace, _ := value["namespace"].(string)
		byNamespace[namespace] = row
	}
	expected := map[string]struct {
		uid      string
		digest   string
		confPath string
		prePath  string
	}{
		"apps":  {"uid-1", "sha256:candidate-a", "/api/v1/instances/apps/shared/upgrade", "/api/v1/instances/apps/shared/upgrade-preflight"},
		"apps2": {"uid-2", "sha256:candidate-b", "/api/v1/instances/apps2/shared/upgrade", "/api/v1/instances/apps2/shared/upgrade-preflight"},
	}
	for namespace, want := range expected {
		row, ok := byNamespace[namespace]
		if !ok {
			t.Fatalf("no row for namespace %s", namespace)
		}
		if !row.Writable || row.Entry == nil || row.Entry.Method != "POST" || row.Entry.Path != want.confPath {
			t.Fatalf("row %s = %+v, want POST %s", namespace, row, want.confPath)
		}
		if row.Entry.Preflight == nil || row.Entry.Preflight.Method != "POST" || row.Entry.Preflight.Path != want.prePath {
			t.Fatalf("row %s preflight = %+v, want POST %s", namespace, row.Entry.Preflight, want.prePath)
		}
		value, _ := row.Value.(map[string]any)
		if value["uid"] != want.uid {
			t.Fatalf("row %s uid = %v, want %s", namespace, value["uid"], want.uid)
		}
		body, _ := row.Entry.Preflight.Body.(map[string]any)
		if body["targetDigest"] != want.digest {
			t.Fatalf("row %s targetDigest = %v, want %s", namespace, body["targetDigest"], want.digest)
		}
		links, _ := value["links"].(map[string]any)
		if links["rollbackPreflight"] != "/api/v1/instances/"+namespace+"/shared/rollback-preflight" ||
			links["uninstallPreflight"] != "/api/v1/instances/"+namespace+"/shared/uninstall-preflight" ||
			links["changes"] != "/api/v1/instances/"+namespace+"/shared/changes" {
			t.Fatalf("row %s links = %#v, want the whole auxiliary group in the same namespace", namespace, links)
		}
	}
}

// TestAppCenterRowProjection__KeepsAuxiliaryLinksWhenMainEntryInvalid covers
// APPSTORE-C-87 / APPSTORE-TC-176: a missing candidate, a sensitive-parameter
// block or a candidate binding failure leaves the main upgrade entry out
// without withdrawing the independently valid auxiliary link group.
func TestAppCenterRowProjection__KeepsAuxiliaryLinksWhenMainEntryInvalid(t *testing.T) {
	client, offers, application := panelFixture(t)
	projector := AppCenterRowProjector{
		Source:     controlplane.NewClusterSource(client),
		Authorizer: identity.Authorizer{},
		Offers:     offers,
	}
	ctx := context.Background()
	owner := identity.Session{Username: "root", Role: write.RoleOwner}

	// No published candidate: the row states updateTargetUnavailable but the
	// auxiliary actions stay valid.
	noOffer := AppCenterRowProjector{Source: projector.Source, Authorizer: projector.Authorizer, Offers: newPanelOffers()}
	row := pages.Row{Value: map[string]any{
		"namespace": "apps", "name": "shared", "uid": "uid-1",
		"update": map[string]any{"available": true, "digest": "sha256:forged"},
	}}
	projected := noOffer.ProjectRow(ctx, owner, appCenterV1Page(), extension.PageItem{}, row, true, allInstanceActions())
	if projected.Writable || projected.Entry != nil {
		t.Fatalf("projection = %+v, want no upgrade entry without a published candidate", projected)
	}
	value, _ := projected.Value.(map[string]any)
	update, _ := value["update"].(map[string]any)
	blocked, _ := update["blockedReason"].(map[string]any)
	if blocked["code"] != "updateTargetUnavailable" || projected.Reason != blocked["message"] {
		t.Fatalf("blockedReason = %#v reason = %q, want updateTargetUnavailable with matching reason", blocked, projected.Reason)
	}
	if links, _ := value["links"].(map[string]any); len(links) == 0 {
		t.Fatalf("links = %#v, want the valid auxiliary group preserved", value["links"])
	}

	// A sensitive-parameter block wins even though a candidate is published.
	sensitiveRow := pages.Row{Value: map[string]any{
		"namespace": "apps", "name": "shared", "uid": "uid-1",
		"update": map[string]any{
			"available":     true,
			"digest":        "sha256:forged",
			"blockedReason": map[string]any{"code": "sensitiveParametersSet", "message": "实例已设置敏感参数（apiKey）"},
		},
	}}
	projected = projector.ProjectRow(ctx, owner, appCenterV1Page(), extension.PageItem{}, sensitiveRow, true, allInstanceActions())
	if projected.Writable || projected.Entry != nil {
		t.Fatalf("sensitive projection = %+v, want no upgrade entry", projected)
	}
	value, _ = projected.Value.(map[string]any)
	update, _ = value["update"].(map[string]any)
	blocked, _ = update["blockedReason"].(map[string]any)
	if blocked["code"] != "sensitiveParametersSet" || projected.Reason != "实例已设置敏感参数（apiKey）" {
		t.Fatalf("sensitive blockedReason = %#v reason = %q", blocked, projected.Reason)
	}
	if links, _ := value["links"].(map[string]any); len(links) == 0 {
		t.Fatalf("sensitive row links = %#v, want the valid auxiliary group preserved", value["links"])
	}

	// A candidate snapshot whose UID no longer matches the offer is a binding
	// failure: no entry and no blockedReason, but the auxiliary links remain.
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	mismatched := appCenterCluster(t,
		application,
		catalogueDefinition("web", "1.0.0", "sha256:current", "demo", "web", "def-current"),
		catalogueDefinition(candidateName, "2.0.0", "sha256:candidate", "demo", "web", "other-uid"),
	)
	mismatchedProjector := AppCenterRowProjector{
		Source:     controlplane.NewClusterSource(mismatched),
		Authorizer: identity.Authorizer{},
		Offers:     offers,
	}
	projected = mismatchedProjector.ProjectRow(ctx, owner, appCenterV1Page(), extension.PageItem{}, pages.Row{Value: map[string]any{
		"namespace": "apps", "name": "shared", "uid": "uid-1",
	}}, true, allInstanceActions())
	if projected.Writable || projected.Entry != nil {
		t.Fatalf("mismatched projection = %+v, want no upgrade entry", projected)
	}
	if !strings.Contains(projected.Reason, "绑定无效") {
		t.Fatalf("mismatched reason = %q, want a binding failure reason", projected.Reason)
	}
	value, _ = projected.Value.(map[string]any)
	update, _ = value["update"].(map[string]any)
	if _, found := update["blockedReason"]; found {
		t.Fatalf("mismatched row kept blockedReason: %#v", update)
	}
	if links, _ := value["links"].(map[string]any); len(links) == 0 {
		t.Fatalf("mismatched row links = %#v, want the valid auxiliary group preserved", value["links"])
	}
}

// TestAppCenterRowProjection__OmitsAuxiliaryLinksWhenAnyBindingFails covers
// APPSTORE-C-87 / APPSTORE-TC-176: either auxiliary action failing its own
// write right or admission omits the whole link group without withdrawing a
// valid main upgrade entry.
func TestAppCenterRowProjection__OmitsAuxiliaryLinksWhenAnyBindingFails(t *testing.T) {
	client, offers, _ := panelFixture(t)
	ctx := context.Background()
	owner := identity.Session{Username: "root", Role: write.RoleOwner}
	row := pages.Row{Value: map[string]any{"namespace": "apps", "name": "shared", "uid": "uid-1"}}

	cases := []struct {
		name       string
		authorizer controlplane.Authorizer
		admitted   []string
	}{
		{
			name: "uninstall write denied",
			authorizer: panelAuthorizer{decide: func(request controlplane.Request) error {
				if request.Verb == controlplane.VerbDelete {
					return errors.New("delete denied")
				}
				return nil
			}},
			admitted: allInstanceActions(),
		},
		{
			name: "uninstall write unknown",
			authorizer: panelAuthorizer{decide: func(request controlplane.Request) error {
				if request.Verb == controlplane.VerbDelete {
					return controlplane.ErrUnavailable
				}
				return nil
			}},
			admitted: allInstanceActions(),
		},
		{
			name:       "rollback not admitted",
			authorizer: identity.Authorizer{},
			admitted: []string{
				extension.InstanceActionUpgrade,
				extension.InstanceActionUninstall,
				appcenter.InstallAction,
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			projector := AppCenterRowProjector{
				Source:     controlplane.NewClusterSource(client),
				Authorizer: testCase.authorizer,
				Offers:     offers,
			}
			projected := projector.ProjectRow(ctx, owner, appCenterV1Page(), extension.PageItem{}, row, true, testCase.admitted)
			if !projected.Writable || projected.Entry == nil {
				t.Fatalf("projection = %+v, want the valid main upgrade entry", projected)
			}
			value, _ := projected.Value.(map[string]any)
			if _, found := value["links"]; found {
				t.Fatalf("row links = %#v, want the whole group omitted", value["links"])
			}
		})
	}
}

// TestAppCenterRowProjection__RejectsMissingOrMismatchedInstanceBinding covers
// APPSTORE-C-87 / APPSTORE-TC-176: a row without an authoritative instance UID
// or whose declared UID conflicts with the cluster object carries no entry and
// no links, and its binding failure reason is explicit.
func TestAppCenterRowProjection__RejectsMissingOrMismatchedInstanceBinding(t *testing.T) {
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	application := installedApplicationObject()
	application.UID = ""
	client := appCenterCluster(t,
		application,
		catalogueDefinition("web", "1.0.0", "sha256:current", "demo", "web", "def-current"),
		catalogueDefinition(candidateName, "2.0.0", "sha256:candidate", "demo", "web", "snap-uid-1"),
	)
	offers := newPanelOffers(change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:candidate",
		SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	})
	service := New(appCenterDeclarations{page: appCenterV1Page()}, Config{
		Catalogue:       catalogue.New(panelCatalogue{}, client),
		Dynamic:         client,
		Now:             func() time.Time { return time.Unix(0, 0) },
		InstanceActions: routesReady(),
		RowProjector: AppCenterRowProjector{
			Source:     controlplane.NewClusterSource(client),
			Authorizer: identity.Authorizer{},
			Offers:     offers,
		},
	})
	ctx := pages.WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})
	owner, failure := service.Read(ctx, identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
	if failure != nil {
		t.Fatalf("read the page: %+v", failure)
	}
	row := pageItem(t, owner, appcenter.InstalledItem).Rows[0]
	if row.Writable || row.Entry != nil || !strings.Contains(row.Reason, "绑定无效") {
		t.Fatalf("missing-uid row = %+v, want an explicit binding failure", row)
	}
	value, _ := row.Value.(map[string]any)
	if _, found := value["links"]; found {
		t.Fatalf("missing-uid row kept links: %#v", value)
	}

	// A row whose declared UID conflicts with the authoritative object is
	// rejected instead of trusting the display value.
	goodClient, goodOffers, _ := panelFixture(t)
	projector := AppCenterRowProjector{
		Source:     controlplane.NewClusterSource(goodClient),
		Authorizer: identity.Authorizer{},
		Offers:     goodOffers,
	}
	projected := projector.ProjectRow(context.Background(),
		identity.Session{Username: "root", Role: write.RoleOwner},
		appCenterV1Page(), extension.PageItem{},
		pages.Row{Value: map[string]any{"namespace": "apps", "name": "shared", "uid": "uid-other"}},
		true, allInstanceActions())
	if projected.Writable || projected.Entry != nil || !strings.Contains(projected.Reason, "不一致") {
		t.Fatalf("mismatched-uid projection = %+v, want an explicit binding failure", projected)
	}
	value, _ = projected.Value.(map[string]any)
	if _, found := value["links"]; found {
		t.Fatalf("mismatched-uid row kept links: %#v", value)
	}
}

// recreatingDynamic serves the original Applications list but returns a
// different UID on Get for one namespace/name, simulating an instance
// recreated between the reader's list and the row projection.
type recreatingDynamic struct {
	dynamic.Interface
	replace map[string]*unstructured.Unstructured
}

func (d recreatingDynamic) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &recreatingNamespaced{
		NamespaceableResourceInterface: d.Interface.Resource(resource),
		replace:                        d.replace,
		resource:                       resource,
	}
}

type recreatingNamespaced struct {
	dynamic.NamespaceableResourceInterface
	replace  map[string]*unstructured.Unstructured
	resource schema.GroupVersionResource
}

func (n *recreatingNamespaced) Namespace(namespace string) dynamic.ResourceInterface {
	return &recreatingResource{
		ResourceInterface: n.NamespaceableResourceInterface.Namespace(namespace),
		replace:           n.replace,
		resource:          n.resource,
		namespace:         namespace,
	}
}

type recreatingResource struct {
	dynamic.ResourceInterface
	replace   map[string]*unstructured.Unstructured
	resource  schema.GroupVersionResource
	namespace string
}

func (r *recreatingResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.resource == applicationObjectType.GVR() {
		if replacement, ok := r.replace[r.namespace+"/"+name]; ok {
			return replacement.DeepCopy(), nil
		}
	}
	return r.ResourceInterface.Get(ctx, name, options, subresources...)
}

// TestAppCenterRowProjection__RejectsRecreatedInstanceFromRealReader covers
// APPSTORE-C-87 / APPSTORE-TC-176 through the real app-center reader: the UID
// observed in the read that produced the row is the only UID the row is bound
// to. A same-name instance recreated before projection is rejected instead of
// splicing the old row's display value to the new instance's write entry; an
// unaffected row and its valid actions keep working.
func TestAppCenterRowProjection__RejectsRecreatedInstanceFromRealReader(t *testing.T) {
	candidateA := catalogue.SnapshotName("demo", "web", "sha256:candidate-a")
	candidateB := catalogue.SnapshotName("demo", "web2", "sha256:candidate-b")
	recreated := installedApplication("apps", "shared", "uid-recreated", "bob", "web-a", "demo", "web", "1.0.0", "sha256:current-a")
	recreatedObject, err := runtime.DefaultUnstructuredConverter.ToUnstructured(recreated)
	if err != nil {
		t.Fatalf("encode the recreated instance: %v", err)
	}
	client := appCenterCluster(t,
		installedApplication("apps", "shared", "uid-original", "bob", "web-a", "demo", "web", "1.0.0", "sha256:current-a"),
		installedApplication("apps2", "shared", "uid-stable", "bob", "web-b", "demo", "web2", "1.0.0", "sha256:current-b"),
		catalogueDefinition("web-a", "1.0.0", "sha256:current-a", "demo", "web", "def-a"),
		catalogueDefinition("web-b", "1.0.0", "sha256:current-b", "demo", "web2", "def-b"),
		catalogueDefinition(candidateA, "2.0.0", "sha256:candidate-a", "demo", "web", "snap-a"),
		catalogueDefinition(candidateB, "2.0.0", "sha256:candidate-b", "demo", "web2", "snap-b"),
	)
	offers := newPanelOffers(
		change.Offer{Source: "demo", Entry: "web", Digest: "sha256:candidate-a", SnapshotName: candidateA, SnapshotUID: "snap-a", Version: "2.0.0", OfferRevision: 1, Published: true},
		change.Offer{Source: "demo", Entry: "web2", Digest: "sha256:candidate-b", SnapshotName: candidateB, SnapshotUID: "snap-b", Version: "2.0.0", OfferRevision: 1, Published: true},
	)
	dynamicClient := recreatingDynamic{
		Interface: client,
		replace: map[string]*unstructured.Unstructured{
			"apps/shared": {Object: recreatedObject},
		},
	}
	service := New(appCenterDeclarations{page: appCenterV1Page()}, Config{
		Catalogue:       catalogue.New(panelCatalogue{}, dynamicClient),
		Dynamic:         dynamicClient,
		Now:             func() time.Time { return time.Unix(0, 0) },
		InstanceActions: routesReady(),
		RowProjector: AppCenterRowProjector{
			Source:     controlplane.NewClusterSource(dynamicClient),
			Authorizer: identity.Authorizer{},
			Offers:     offers,
		},
	})
	ctx := pages.WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})
	owner, failure := service.Read(ctx, identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
	if failure != nil {
		t.Fatalf("read the page: %+v", failure)
	}
	byNamespace := map[string]pages.ItemRow{}
	for _, row := range pageItem(t, owner, appcenter.InstalledItem).Rows {
		value, _ := row.Value.(map[string]any)
		namespace, _ := value["namespace"].(string)
		byNamespace[namespace] = row
	}
	stale, ok := byNamespace["apps"]
	if !ok {
		t.Fatal("missing the recreated instance's row")
	}
	if stale.Writable || stale.Entry != nil || !strings.Contains(stale.Reason, "不一致") {
		t.Fatalf("recreated row = %+v, want the stale binding rejected explicitly", stale)
	}
	staleValue, _ := stale.Value.(map[string]any)
	if staleValue["uid"] != "uid-original" {
		t.Fatalf("recreated row uid = %v, want the original read uid-original", staleValue["uid"])
	}
	if _, found := staleValue["links"]; found {
		t.Fatalf("recreated row kept links: %#v", staleValue)
	}

	stable, ok := byNamespace["apps2"]
	if !ok {
		t.Fatal("missing the unaffected instance's row")
	}
	if !stable.Writable || stable.Entry == nil || stable.Entry.Method != "POST" ||
		stable.Entry.Path != "/api/v1/instances/apps2/shared/upgrade" ||
		stable.Entry.Preflight == nil || stable.Entry.Preflight.Method != "POST" ||
		stable.Entry.Preflight.Path != "/api/v1/instances/apps2/shared/upgrade-preflight" {
		t.Fatalf("unaffected row = %+v, want its bound upgrade entry", stable)
	}
	body, _ := stable.Entry.Preflight.Body.(map[string]any)
	if body["targetDigest"] != "sha256:candidate-b" {
		t.Fatalf("unaffected preflight body = %#v, want candidate-b", stable.Entry.Preflight.Body)
	}
	stableValue, _ := stable.Value.(map[string]any)
	links, _ := stableValue["links"].(map[string]any)
	if links["rollbackPreflight"] != "/api/v1/instances/apps2/shared/rollback-preflight" ||
		links["uninstallPreflight"] != "/api/v1/instances/apps2/shared/uninstall-preflight" ||
		links["changes"] != "/api/v1/instances/apps2/shared/changes" {
		t.Fatalf("unaffected links = %#v, want the whole auxiliary group", links)
	}
}

// TestAppCenterRowProjection__RequiresEligibleCandidateVersion covers
// APPSTORE-C-87 / APPSTORE-TC-176: the row offers an upgrade entry only when
// the published candidate passes the same strict SemVer and digest eligibility
// the preflight uses. A same-version different-digest or lower-version
// candidate stays unexecutable while the independently valid auxiliary link
// group remains.
func TestAppCenterRowProjection__RequiresEligibleCandidateVersion(t *testing.T) {
	cases := []struct {
		name             string
		appliedVersion   string
		candidateVersion string
		clearApplied     bool
		wantEntry        bool
	}{
		{name: "higher version", appliedVersion: "1.0.0", candidateVersion: "2.0.0", wantEntry: true},
		{name: "higher version from current definition baseline", appliedVersion: "1.0.0", candidateVersion: "2.0.0", clearApplied: true, wantEntry: true},
		{name: "same version different digest", appliedVersion: "1.0.0", candidateVersion: "1.0.0"},
		{name: "lower version", appliedVersion: "1.0.0", candidateVersion: "0.9.0"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			candidateDigest := "sha256:candidate"
			candidateName := catalogue.SnapshotName("demo", "web", candidateDigest)
			application := installedApplication("apps", "shared", "uid-1", "bob", "web", "demo", "web", testCase.appliedVersion, "sha256:current")
			if testCase.clearApplied {
				application.Status.Applied.DefinitionVersion = ""
			}
			client := appCenterCluster(t,
				application,
				catalogueDefinition("web", testCase.appliedVersion, "sha256:current", "demo", "web", "def-current"),
				catalogueDefinition(candidateName, testCase.candidateVersion, candidateDigest, "demo", "web", "snap-uid-1"),
			)
			offers := newPanelOffers(change.Offer{
				Source: "demo", Entry: "web", Digest: candidateDigest,
				SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
				Version: testCase.candidateVersion, OfferRevision: 1, Published: true,
			})
			service := New(appCenterDeclarations{page: appCenterV1Page()}, Config{
				Catalogue:       catalogue.New(panelCatalogue{}, client),
				Dynamic:         client,
				Now:             func() time.Time { return time.Unix(0, 0) },
				InstanceActions: routesReady(),
				RowProjector: AppCenterRowProjector{
					Source:     controlplane.NewClusterSource(client),
					Authorizer: identity.Authorizer{},
					Offers:     offers,
				},
			})
			ctx := pages.WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})
			owner, failure := service.Read(ctx, identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
			if failure != nil {
				t.Fatalf("read the page: %+v", failure)
			}
			row := pageItem(t, owner, appcenter.InstalledItem).Rows[0]
			value, _ := row.Value.(map[string]any)
			links, _ := value["links"].(map[string]any)
			if links["rollbackPreflight"] != "/api/v1/instances/apps/shared/rollback-preflight" ||
				links["uninstallPreflight"] != "/api/v1/instances/apps/shared/uninstall-preflight" ||
				links["changes"] != "/api/v1/instances/apps/shared/changes" {
				t.Fatalf("links = %#v, want the whole independently valid auxiliary group", links)
			}
			if testCase.wantEntry {
				if !row.Writable || row.Entry == nil || row.Entry.Method != "POST" ||
					row.Entry.Path != "/api/v1/instances/apps/shared/upgrade" ||
					row.Entry.Preflight == nil || row.Entry.Preflight.Method != "POST" ||
					row.Entry.Preflight.Path != "/api/v1/instances/apps/shared/upgrade-preflight" {
					t.Fatalf("row = %+v, want the bound upgrade entry and preflight", row)
				}
				body, _ := row.Entry.Preflight.Body.(map[string]any)
				if body["targetDigest"] != candidateDigest {
					t.Fatalf("preflight body = %#v, want targetDigest %q", row.Entry.Preflight.Body, candidateDigest)
				}
				return
			}
			if row.Writable || row.Entry != nil {
				t.Fatalf("row = %+v, want no executable upgrade entry for an ineligible candidate", row)
			}
			update, _ := value["update"].(map[string]any)
			blocked, _ := update["blockedReason"].(map[string]any)
			if blocked["code"] != "updateTargetUnavailable" {
				t.Fatalf("blockedReason = %#v, want updateTargetUnavailable", blocked)
			}
		})
	}
}

// TestAppCenterRowProjection__UsesTheVerifiedAppliedBaseline covers
// APPSTORE-C-87 / KOSD-C-141: the row offers an upgrade entry only from the
// same verified applied baseline the v1 preflight resolves. Conflicting
// attribution or a missing retained snapshot suppresses the entry while the
// independently valid auxiliary link group stays; restoring the exact retained
// snapshot restores the entry.
func TestAppCenterRowProjection__UsesTheVerifiedAppliedBaseline(t *testing.T) {
	candidateDigest := "sha256:candidate"
	candidateName := catalogue.SnapshotName("demo", "web", candidateDigest)
	baselineName := catalogue.SnapshotName("demo", "web", "sha256:current")
	offer := change.Offer{
		Source: "demo", Entry: "web", Digest: candidateDigest,
		SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	}
	candidate := catalogueDefinition(candidateName, "2.0.0", candidateDigest, "demo", "web", "snap-uid-1")
	retained := catalogueDefinition(baselineName, "1.0.0", "sha256:current", "demo", "web", "snap-old")

	cases := []struct {
		name        string
		application *v1beta1.Application
		definitions []*v1beta1.ApplicationDefinition
		wantEntry   bool
	}{
		{
			name: "conflicting current attribution",
			application: installedApplication("apps", "shared", "uid-1", "bob",
				"web", "demo", "web", "1.0.0", "sha256:current"),
			definitions: []*v1beta1.ApplicationDefinition{
				catalogueDefinition("web", "1.0.0", "sha256:current", "other", "web", "def-current"),
				candidate,
			},
		},
		{
			name: "missing retained snapshot",
			application: installedApplication("apps", "shared", "uid-1", "bob",
				"web", "", "", "", "sha256:current"),
			definitions: []*v1beta1.ApplicationDefinition{
				catalogueDefinition("web", "2.0.0", candidateDigest, "demo", "web", "def-current"),
				candidate,
			},
		},
		{
			name: "retained snapshot with conflicting attribution",
			application: installedApplication("apps", "shared", "uid-1", "bob",
				"web", "", "", "", "sha256:current"),
			definitions: []*v1beta1.ApplicationDefinition{
				catalogueDefinition("web", "2.0.0", candidateDigest, "demo", "web", "def-current"),
				catalogueDefinition(baselineName, "1.0.0", "sha256:current", "other", "web", "snap-old"),
				candidate,
			},
		},
		{
			name: "valid retained snapshot",
			application: installedApplication("apps", "shared", "uid-1", "bob",
				"web", "", "", "", "sha256:current"),
			definitions: []*v1beta1.ApplicationDefinition{
				catalogueDefinition("web", "2.0.0", candidateDigest, "demo", "web", "def-current"),
				retained,
				candidate,
			},
			wantEntry: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			objects := []runtime.Object{testCase.application}
			for _, definition := range testCase.definitions {
				objects = append(objects, definition)
			}
			client := appCenterCluster(t, objects...)
			service := New(appCenterDeclarations{page: appCenterV1Page()}, Config{
				Catalogue:       catalogue.New(panelCatalogue{}, client),
				Dynamic:         client,
				Now:             func() time.Time { return time.Unix(0, 0) },
				InstanceActions: routesReady(),
				RowProjector: AppCenterRowProjector{
					Source:     controlplane.NewClusterSource(client),
					Authorizer: identity.Authorizer{},
					Offers:     newPanelOffers(offer),
				},
			})
			ctx := pages.WithInstanceActionProtocol(context.Background(),
				controlplane.InstanceActionProtocol{Present: true, Valid: true})
			owner, failure := service.Read(ctx,
				identity.Session{Username: "root", Role: write.RoleOwner}, appcenter.PageID)
			if failure != nil {
				t.Fatalf("read the page: %+v", failure)
			}
			row := pageItem(t, owner, appcenter.InstalledItem).Rows[0]
			value, _ := row.Value.(map[string]any)
			links, _ := value["links"].(map[string]any)
			if links["rollbackPreflight"] != "/api/v1/instances/apps/shared/rollback-preflight" ||
				links["uninstallPreflight"] != "/api/v1/instances/apps/shared/uninstall-preflight" ||
				links["changes"] != "/api/v1/instances/apps/shared/changes" {
				t.Fatalf("links = %#v, want the independently valid auxiliary group", links)
			}
			if testCase.wantEntry {
				if !row.Writable || row.Entry == nil || row.Entry.Method != "POST" ||
					row.Entry.Path != "/api/v1/instances/apps/shared/upgrade" ||
					row.Entry.Preflight == nil || row.Entry.Preflight.Method != "POST" ||
					row.Entry.Preflight.Path != "/api/v1/instances/apps/shared/upgrade-preflight" {
					t.Fatalf("row = %+v, want the upgrade entry restored from the retained snapshot", row)
				}
				body, _ := row.Entry.Preflight.Body.(map[string]any)
				if body["targetDigest"] != candidateDigest {
					t.Fatalf("preflight body = %#v, want targetDigest %q", row.Entry.Preflight.Body, candidateDigest)
				}
				return
			}
			if row.Writable || row.Entry != nil {
				t.Fatalf("row = %+v, want no upgrade entry without a verified baseline", row)
			}
			if !strings.Contains(row.Reason, "归属") && !strings.Contains(row.Reason, "基线") {
				t.Fatalf("reason = %q, want the baseline or attribution failure explained", row.Reason)
			}
		})
	}
}

// routesReady returns a readiness checker with every v1 route registered.
func routesReady() AppCenterInstanceActions {
	routes := map[string]bool{}
	for _, route := range extension.InstanceActionRoutePrototypes() {
		routes[route] = true
	}
	return AppCenterInstanceActions{Routes: routes}
}
