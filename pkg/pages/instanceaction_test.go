package pages

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

type stubInstanceActions struct {
	ready bool
	calls int
}

func (a *stubInstanceActions) Ready(extension.Page) bool {
	a.calls++
	return a.ready
}

type stubRowProjector struct {
	calls    int
	admitted []string
	result   RowProjection
}

func (p *stubRowProjector) ProjectRow(_ context.Context, _ identity.Session, _ extension.Page, _ extension.PageItem, _ Row, ready bool, admitted []string) RowProjection {
	p.calls++
	p.admitted = appended(admitted)
	if !ready {
		return RowProjection{Value: "projected-without-protocol", Reason: "projector should not run"}
	}
	return p.result
}

// validInstanceActionProtocolJSON is the exact APPSTORE-C-87 declaration the
// app center page carries.
const validInstanceActionProtocolJSON = `{
	"version": "preview-confirm-v1",
	"entries": {
		"upgrade": {
			"preflight": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/upgrade-preflight"},
			"confirmation": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/upgrade"}
		},
		"rollback": {
			"preflight": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/rollback-preflight"},
			"confirmation": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/rollback"}
		},
		"uninstall": {
			"preflight": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/uninstall-preflight"},
			"confirmation": {"method": "POST", "path": "/api/v1/instances/{ns}/{name}/uninstall"}
		}
	}
}`

// instanceActionProtocol returns the APPSTORE-C-87 declaration the app center
// page carries.
func instanceActionProtocol() *extension.InstanceActionProtocol {
	return extension.ParseInstanceActionProtocol(json.RawMessage(validInstanceActionProtocolJSON))
}

func instancePage(projection12 bool) declarations {
	return declarations{{
		ID: "app-center", Title: "App Center", Location: "panel", Projection12: projection12,
		Contributor:            extension.InstanceActionContributor,
		InstanceActionProtocol: instanceActionProtocol(),
		Items: []extension.PageItem{
			{ID: "installed", Label: "Installed", Source: extension.PageSourceComputed,
				Reference: "demo/installed", Action: extension.InstanceActionUpgrade},
		},
		Actions: []extension.Action{
			{ID: extension.InstanceActionUpgrade, Method: "POST", Path: "/api/v1/instances",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: extension.InstanceActionRollback, Method: "POST", Path: "/api/v1/instances",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: extension.InstanceActionUninstall, Method: "POST", Path: "/api/v1/instances",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: "install", Method: "POST", Path: "/api/v1/action-requests"},
		},
	}}
}

func instanceRowsReading(rows []Row, now time.Time) readingsFunc {
	return func(context.Context, identity.Session, extension.PageItem) (Reading, *controlplane.Error) {
		return Reading{ObservedAt: now, Rows: rows}, nil
	}
}

func v1Context() context.Context {
	return WithInstanceActionProtocol(context.Background(), controlplane.InstanceActionProtocol{Present: true, Valid: true})
}

// TestReadAndListOmitInstanceActionsWithoutTheNegotiatedProtocol covers
// APPSTORE-C-87: the protocol marker and the three instance actions appear only
// when the request negotiated exactly v1 and the contribution is ready; the
// legacy row links and block are cleared and the rows stay read-only.
func TestReadAndListOmitInstanceActionsWithoutTheNegotiatedProtocol(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	row := Row{Value: map[string]any{
		"namespace": "default", "name": "web",
		"links":  map[string]any{"rollbackPreflight": "/api/v1/instances/default/web/rollback-preflight", "changes": "/changes"},
		"update": map[string]any{"blockedReason": map[string]any{"code": "conflictingChange", "message": "busy"}},
	}, Writable: true}
	actions := &stubInstanceActions{ready: true}
	projector := &stubRowProjector{result: RowProjection{Value: "projected", Writable: true}}
	service := New(instancePage(true), Config{
		Readings:        instanceRowsReading([]Row{row}, now),
		Now:             func() time.Time { return now },
		InstanceActions: actions,
		RowProjector:    projector,
	})

	// No negotiation header: the marker and instance actions are omitted from
	// both the summary and the page, and the unused row is cleared.
	summaries := service.List(sessionWith(write.RoleOwner))
	if len(summaries) != 1 {
		t.Fatalf("summaries = %+v", summaries)
	}
	var summaryActions []string
	for _, action := range summaries[0].Actions {
		summaryActions = append(summaryActions, action.ID)
	}
	if !equalStrings(summaryActions, []string{"install"}) {
		t.Fatalf("summary actions = %v, want only install", summaryActions)
	}
	if projector.calls != 0 {
		t.Fatal("the row projector ran without a negotiated protocol")
	}

	page, failure := service.Read(context.Background(), sessionWith(write.RoleOwner), "app-center")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	if page.InstanceActionProtocol != "" {
		t.Fatalf("protocol marker = %q, want omitted", page.InstanceActionProtocol)
	}
	var pageActions []string
	for _, action := range page.Actions {
		pageActions = append(pageActions, action.ID)
	}
	if !equalStrings(pageActions, []string{"install"}) {
		t.Fatalf("page actions = %v, want only install", pageActions)
	}
	item := page.Items[0]
	if item.Reason != unsupportedInstanceActionReason {
		t.Fatalf("item reason = %q, want %q", item.Reason, unsupportedInstanceActionReason)
	}
	if len(item.Rows) != 1 {
		t.Fatalf("rows = %+v", item.Rows)
	}
	renderedRow := item.Rows[0]
	if renderedRow.Writable || renderedRow.Entry != nil || renderedRow.Reason != unsupportedInstanceActionReason {
		t.Fatalf("read-only row = %+v, want the unsupported reason and no entry", renderedRow)
	}
	value, ok := renderedRow.Value.(map[string]any)
	if !ok {
		t.Fatalf("row value = %#v", renderedRow.Value)
	}
	if _, present := value["links"]; present {
		t.Fatalf("row value kept legacy links: %#v", value)
	}
	if _, present := value["blockedReason"]; present {
		t.Fatalf("row value kept blockedReason: %#v", value)
	}
	if update, _ := value["update"].(map[string]any); update != nil {
		if _, present := update["blockedReason"]; present {
			t.Fatalf("row value kept nested blockedReason: %#v", value)
		}
	}
}

// TestReadAndListExposeInstanceActionsOnlyForTheExactProtocol covers the ready
// half of APPSTORE-C-87: the single-page marker is a string, both action sets
// carry the three generic routes, the list summary carries no marker, and the
// row projector sees the admitted actions.
func TestReadAndListExposeInstanceActionsOnlyForTheExactProtocol(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	actions := &stubInstanceActions{ready: true}
	projector := &stubRowProjector{result: RowProjection{
		Value: "projected", Writable: true,
		Entry: &Entry{Method: "POST", Path: "/api/v1/instances/default/web/upgrade", Action: extension.InstanceActionUpgrade},
	}}
	service := New(instancePage(true), Config{
		Readings:        instanceRowsReading([]Row{{Value: "raw", Writable: true}}, now),
		Now:             func() time.Time { return now },
		InstanceActions: actions,
		RowProjector:    projector,
	})

	ctx := v1Context()
	summaries := service.ListForRead(ctx, sessionWith(write.RoleOwner))
	var summaryActions []string
	for _, action := range summaries[0].Actions {
		summaryActions = append(summaryActions, action.ID)
	}
	if len(summaryActions) != 4 {
		t.Fatalf("summary actions = %v, want the three instance actions and install", summaryActions)
	}
	if summaries[0].Actions[0].Entry.Path != "/api/v1/instances" {
		t.Fatalf("summary instance action = %+v, want the generic route", summaries[0].Actions[0])
	}

	page, failure := service.Read(ctx, sessionWith(write.RoleOwner), "app-center")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	if page.InstanceActionProtocol != extension.InstanceActionProtocolVersion {
		t.Fatalf("protocol marker = %q, want %q", page.InstanceActionProtocol, extension.InstanceActionProtocolVersion)
	}
	if len(page.Actions) != 4 {
		t.Fatalf("page actions = %+v, want four", page.Actions)
	}
	if projector.calls != 1 {
		t.Fatalf("row projector calls = %d, want 1", projector.calls)
	}
	if !equalStrings(projector.admitted, []string{
		extension.InstanceActionUpgrade, extension.InstanceActionRollback,
		extension.InstanceActionUninstall, "install",
	}) {
		t.Fatalf("admitted actions = %v", projector.admitted)
	}
	row := page.Items[0].Rows[0]
	if row.Value != "projected" || !row.Writable || row.Entry == nil || row.Reason != "" {
		t.Fatalf("projected row = %+v", row)
	}
}

// TestInstanceActionReadinessRequiresADeclaredProtocolAndARowSource covers
// APPSTORE-C-87's assembly condition: registered routes without a row source,
// or a row source without a ready declaration, are not ready.
func TestInstanceActionReadinessRequiresADeclaredProtocolAndARowSource(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readings := instanceRowsReading([]Row{{Value: "raw", Writable: true}}, now)
	cases := []struct {
		name       string
		actions    InstanceActions
		projector  RowProjector
		wantMarker bool
	}{
		{"declared and bound", &stubInstanceActions{ready: true}, &stubRowProjector{}, true},
		{"no row source", &stubInstanceActions{ready: true}, nil, false},
		{"not declared", &stubInstanceActions{ready: false}, &stubRowProjector{}, false},
		{"no action registrar", nil, &stubRowProjector{}, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			service := New(instancePage(true), Config{
				Readings: readings, Now: func() time.Time { return now },
				InstanceActions: testCase.actions, RowProjector: testCase.projector,
			})
			page, failure := service.Read(v1Context(), sessionWith(write.RoleOwner), "app-center")
			if failure != nil {
				t.Fatalf("read page: %v", failure)
			}
			if got := page.InstanceActionProtocol != ""; got != testCase.wantMarker {
				t.Fatalf("marker present = %v, want %v", got, testCase.wantMarker)
			}
		})
	}
}

// TestInstanceRowsKeepARefusedRoleReadOnly covers KOSD-C-53 with APPSTORE-C-87:
// a guest has no admitted instance action, so the row keeps the role refusal
// reason and the row projector never runs.
func TestInstanceRowsKeepARefusedRoleReadOnly(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	actions := &stubInstanceActions{ready: true}
	projector := &stubRowProjector{}
	service := New(instancePage(true), Config{
		Readings:        instanceRowsReading([]Row{{Value: map[string]any{"namespace": "default", "name": "web"}, Writable: true}}, now),
		Now:             func() time.Time { return now },
		InstanceActions: actions,
		RowProjector:    projector,
	})
	page, failure := service.Read(v1Context(), sessionWith(write.RoleGuest), "app-center")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	if projector.calls != 0 {
		t.Fatal("the row projector ran for a refused role")
	}
	row := page.Items[0].Rows[0]
	if row.Writable || row.Entry != nil || row.Reason != missingRowEntryReason {
		t.Fatalf("guest row = %+v, want the role refusal", row)
	}
}

// updaterPage mirrors the updater's update page: it declares its own
// preflight and upgrade actions and carries no instance action protocol
// (UPDATER-C-6).
func updaterPage() declarations {
	return declarations{{
		ID: "updates", Title: "Updates", Location: "panel",
		Contributor: "kos-updater",
		Items: []extension.PageItem{
			{ID: "versions", Label: "KOS Version", Source: extension.PageSourceComputed,
				Reference: "updater/versions", Reason: "版本信息只读"},
		},
		Actions: []extension.Action{
			{ID: "preflight", Method: "POST", Path: "/api/v1/upgrade-preflights", RequiredRole: string(write.RoleOwner)},
			{ID: extension.InstanceActionUpgrade, Method: "POST", Path: "/api/v1/upgrade-requests", RequiredRole: string(write.RoleOwner)},
		},
	}}
}

// TestPageWithoutTheInstanceProtocol__keepsItsOwnUpgradeAction covers KOSD-C-18
// and UPDATER-C-6: only a page that declares instanceActionProtocol closes its
// instance actions. The updater page reuses the upgrade action id without the
// protocol and keeps both entries on an unnegotiated and a negotiated read,
// while the app center resource is untouched.
func TestPageWithoutTheInstanceProtocol__keepsItsOwnUpgradeAction(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readings := readingsFunc(func(context.Context, identity.Session, extension.PageItem) (Reading, *controlplane.Error) {
		return Reading{Value: "1.2.0", ObservedAt: now}, nil
	})
	projector := &stubRowProjector{result: RowProjection{Value: "projected", Writable: true}}
	service := New(updaterPage(), Config{
		Readings:        readings,
		Now:             func() time.Time { return now },
		InstanceActions: &stubInstanceActions{ready: true},
		RowProjector:    projector,
	})

	cases := []struct {
		name string
		ctx  context.Context
	}{
		{"without the negotiation header", context.Background()},
		{"with the v1 negotiation header", v1Context()},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			wantActions := []string{"preflight", extension.InstanceActionUpgrade}
			summaries := service.ListForRead(testCase.ctx, sessionWith(write.RoleOwner))
			if len(summaries) != 1 {
				t.Fatalf("summaries = %+v, want the single update page", summaries)
			}
			var summaryActions []string
			for _, action := range summaries[0].Actions {
				summaryActions = append(summaryActions, action.ID)
			}
			if !equalStrings(summaryActions, wantActions) {
				t.Fatalf("summary actions = %v, want %v", summaryActions, wantActions)
			}

			page, failure := service.Read(testCase.ctx, sessionWith(write.RoleOwner), "updates")
			if failure != nil {
				t.Fatalf("read page: %v", failure)
			}
			if page.InstanceActionProtocol != "" {
				t.Fatalf("protocol marker = %q, want omitted on a page without the protocol", page.InstanceActionProtocol)
			}
			var pageActions []string
			for _, action := range page.Actions {
				pageActions = append(pageActions, action.ID)
			}
			if !equalStrings(pageActions, wantActions) {
				t.Fatalf("page actions = %v, want %v", pageActions, wantActions)
			}
		})
	}
	if projector.calls != 0 {
		t.Fatalf("row projector calls = %d, want 0 on a page without the protocol", projector.calls)
	}
}

// ordinaryInstanceNamedPage declares three actions whose ids match the
// instance actions but belong to another contribution and to its own routes.
func ordinaryInstanceNamedPage() declarations {
	return declarations{{
		ID: "catalogue-admin", Title: "Catalogue Admin", Location: "panel", Projection12: true,
		Contributor: "demo-catalogue",
		Items: []extension.PageItem{
			{ID: extension.InstanceActionUpgrade, Label: "Upgrade", Source: extension.PageSourceLocal,
				Store: "upgrade", Action: extension.InstanceActionUpgrade},
			{ID: extension.InstanceActionRollback, Label: "Rollback", Source: extension.PageSourceLocal,
				Store: "rollback", Action: extension.InstanceActionRollback},
			{ID: extension.InstanceActionUninstall, Label: "Uninstall", Source: extension.PageSourceLocal,
				Store: "uninstall", Action: extension.InstanceActionUninstall},
		},
		Actions: []extension.Action{
			{ID: extension.InstanceActionUpgrade, Method: "POST", Path: "/api/v1/catalogue/upgrade",
				RequiredRole: string(write.RoleOwner)},
			{ID: extension.InstanceActionRollback, Method: "POST", Path: "/api/v1/catalogue/rollback",
				RequiredRole: string(write.RoleOwner)},
			{ID: extension.InstanceActionUninstall, Method: "DELETE", Path: "/api/v1/catalogue/entries",
				RequiredRole: string(write.RoleOwner)},
		},
	}}
}

// TestOrdinaryPageWithThreeInstanceNamedActions__keepsItsOwnEntries covers
// KOSD-C-18: only the app-center contribution's instance action surface closes
// while not ready. A page from another contribution that declares the three
// same-named actions on its own routes keeps every admitted action and item
// entry in the list and the page, with or without the negotiation header.
func TestOrdinaryPageWithThreeInstanceNamedActions__keepsItsOwnEntries(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	projector := &stubRowProjector{result: RowProjection{Value: "projected", Writable: true}}
	service := New(ordinaryInstanceNamedPage(), Config{
		Now:             func() time.Time { return now },
		InstanceActions: &stubInstanceActions{ready: true},
		RowProjector:    projector,
	})
	wantActions := []string{
		extension.InstanceActionUpgrade,
		extension.InstanceActionRollback,
		extension.InstanceActionUninstall,
	}
	wantPaths := map[string]string{
		extension.InstanceActionUpgrade:   "/api/v1/catalogue/upgrade",
		extension.InstanceActionRollback:  "/api/v1/catalogue/rollback",
		extension.InstanceActionUninstall: "/api/v1/catalogue/entries",
	}
	cases := []struct {
		name string
		ctx  context.Context
	}{
		{"without the negotiation header", context.Background()},
		{"with the v1 negotiation header", v1Context()},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			summaries := service.ListForRead(testCase.ctx, sessionWith(write.RoleOwner))
			if len(summaries) != 1 {
				t.Fatalf("summaries = %+v, want the single ordinary page", summaries)
			}
			var summaryActions []string
			for _, action := range summaries[0].Actions {
				summaryActions = append(summaryActions, action.ID)
			}
			if !equalStrings(summaryActions, wantActions) {
				t.Fatalf("summary actions = %v, want %v", summaryActions, wantActions)
			}

			page, failure := service.Read(testCase.ctx, sessionWith(write.RoleOwner), "catalogue-admin")
			if failure != nil {
				t.Fatalf("read page: %v", failure)
			}
			if page.InstanceActionProtocol != "" {
				t.Fatalf("protocol marker = %q, want omitted", page.InstanceActionProtocol)
			}
			var pageActions []string
			for _, action := range page.Actions {
				pageActions = append(pageActions, action.ID)
			}
			if !equalStrings(pageActions, wantActions) {
				t.Fatalf("page actions = %v, want %v", pageActions, wantActions)
			}
			for _, item := range page.Items {
				if item.Entry == nil || item.Entry.Path != wantPaths[item.ID] {
					t.Fatalf("item %q entry = %+v, want %q", item.ID, item.Entry, wantPaths[item.ID])
				}
			}
		})
	}
	if projector.calls != 0 {
		t.Fatalf("row projector calls = %d, want 0", projector.calls)
	}
}

// legacyAppCenterPage mirrors the pinned legacy app-center declaration: it has
// no instanceActionProtocol and declares the three instance actions on the old
// application routes beside install (KOSD-C-18, APPSTORE-C-87).
func legacyAppCenterPage() declarations {
	return declarations{{
		ID: "app-center", Title: "App Center", Location: "panel", Projection12: true,
		Contributor: extension.InstanceActionContributor,
		Items: []extension.PageItem{
			{ID: "installed", Label: "Installed", Source: extension.PageSourceComputed,
				Reference: "kos-appstore/installed", Action: extension.InstanceActionUpgrade},
		},
		Actions: []extension.Action{
			{ID: "install", Method: "POST", Path: "/api/v1/resources/Application",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: extension.InstanceActionUpgrade, Method: "PUT", Path: "/api/v1/resources/Application",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: extension.InstanceActionRollback, Method: "POST", Path: "/api/v1/action-requests",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: extension.InstanceActionUninstall, Method: "DELETE", Path: "/api/v1/resources/Application",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
		},
	}}
}

// TestLegacyAppCenterPageWithoutTheProtocol__omitsInstanceActionsAndKeepsInstall
// covers KOSD-C-18: the legacy app-center declaration attributed to its
// contribution still closes its three instance actions while not ready, keeps
// install, and renders its instance row read-only.
func TestLegacyAppCenterPageWithoutTheProtocol__omitsInstanceActionsAndKeepsInstall(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readings := instanceRowsReading([]Row{{Value: map[string]any{"namespace": "apps", "name": "site"}, Writable: true}}, now)
	projector := &stubRowProjector{result: RowProjection{Value: "projected", Writable: true}}
	service := New(legacyAppCenterPage(), Config{
		Readings:        readings,
		Now:             func() time.Time { return now },
		InstanceActions: &stubInstanceActions{ready: true},
		RowProjector:    projector,
	})

	summaries := service.List(sessionWith(write.RoleOwner))
	if len(summaries) != 1 {
		t.Fatalf("summaries = %+v", summaries)
	}
	var summaryActions []string
	for _, action := range summaries[0].Actions {
		summaryActions = append(summaryActions, action.ID)
	}
	if !equalStrings(summaryActions, []string{"install"}) {
		t.Fatalf("summary actions = %v, want only install", summaryActions)
	}

	page, failure := service.Read(context.Background(), sessionWith(write.RoleOwner), "app-center")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	if page.InstanceActionProtocol != "" {
		t.Fatalf("protocol marker = %q, want omitted", page.InstanceActionProtocol)
	}
	var pageActions []string
	for _, action := range page.Actions {
		pageActions = append(pageActions, action.ID)
	}
	if !equalStrings(pageActions, []string{"install"}) {
		t.Fatalf("page actions = %v, want only install", pageActions)
	}
	item := page.Items[0]
	if item.Action != "" || item.Reason != unsupportedInstanceActionReason {
		t.Fatalf("item = %+v, want the instance action omitted with %q", item, unsupportedInstanceActionReason)
	}
	if len(item.Rows) != 1 {
		t.Fatalf("rows = %+v, want one row", item.Rows)
	}
	row := item.Rows[0]
	if row.Writable || row.Entry != nil || row.Reason != unsupportedInstanceActionReason {
		t.Fatalf("row = %+v, want read-only with %q", row, unsupportedInstanceActionReason)
	}
	if projector.calls != 0 {
		t.Fatalf("row projector calls = %d, want 0", projector.calls)
	}
}

// TestAppCenterPageNotReady__omitsTheThreeInstanceActionsAndKeepsInstall covers
// APPSTORE-C-87: a page that declares the protocol still closes its three
// instance actions whenever the contribution is not ready, leaving install and
// the earlier rows read-only.
func TestAppCenterPageNotReady__omitsTheThreeInstanceActionsAndKeepsInstall(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readings := instanceRowsReading([]Row{{Value: map[string]any{"namespace": "default", "name": "web"}, Writable: true}}, now)
	cases := []struct {
		name       string
		ctx        context.Context
		actions    InstanceActions
		projector  RowProjector
		wantReason string
	}{
		{
			name:       "no negotiation header",
			ctx:        context.Background(),
			actions:    &stubInstanceActions{ready: true},
			projector:  &stubRowProjector{result: RowProjection{Value: "projected", Writable: true}},
			wantReason: unsupportedInstanceActionReason,
		},
		{
			name:       "contribution not ready",
			ctx:        v1Context(),
			actions:    &stubInstanceActions{ready: false},
			projector:  &stubRowProjector{result: RowProjection{Value: "projected", Writable: true}},
			wantReason: unsupportedInstanceActionReason,
		},
		{
			name:       "no row source",
			ctx:        v1Context(),
			actions:    &stubInstanceActions{ready: true},
			projector:  nil,
			wantReason: unsupportedInstanceActionReason,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			projector, _ := testCase.projector.(*stubRowProjector)
			service := New(instancePage(true), Config{
				Readings:        readings,
				Now:             func() time.Time { return now },
				InstanceActions: testCase.actions,
				RowProjector:    testCase.projector,
			})
			summaries := service.ListForRead(testCase.ctx, sessionWith(write.RoleOwner))
			if len(summaries) != 1 {
				t.Fatalf("summaries = %+v", summaries)
			}
			var summaryActions []string
			for _, action := range summaries[0].Actions {
				summaryActions = append(summaryActions, action.ID)
			}
			if !equalStrings(summaryActions, []string{"install"}) {
				t.Fatalf("summary actions = %v, want only install", summaryActions)
			}

			page, failure := service.Read(testCase.ctx, sessionWith(write.RoleOwner), "app-center")
			if failure != nil {
				t.Fatalf("read page: %v", failure)
			}
			if page.InstanceActionProtocol != "" {
				t.Fatalf("protocol marker = %q, want omitted", page.InstanceActionProtocol)
			}
			var pageActions []string
			for _, action := range page.Actions {
				pageActions = append(pageActions, action.ID)
			}
			if !equalStrings(pageActions, []string{"install"}) {
				t.Fatalf("page actions = %v, want only install", pageActions)
			}
			item := page.Items[0]
			if item.Action != "" || item.Reason != testCase.wantReason {
				t.Fatalf("item = %+v, want the instance action omitted with %q", item, testCase.wantReason)
			}
			row := item.Rows[0]
			if row.Writable || row.Entry != nil || row.Reason != testCase.wantReason {
				t.Fatalf("row = %+v, want read-only with %q", row, testCase.wantReason)
			}
			if projector != nil && projector.calls != 0 {
				t.Fatalf("row projector calls = %d, want 0", projector.calls)
			}
		})
	}
}

func TestStripInstanceHelpersNormalizeNestedValues(t *testing.T) {
	if got := stripInstanceBlock(nil); got != nil {
		t.Fatalf("stripInstanceBlock(nil) = %#v", got)
	}
	if got := stripLegacyInstanceRow(nil); got != nil {
		t.Fatalf("stripLegacyInstanceRow(nil) = %#v", got)
	}
	unencodable := make(chan int)
	if got := stripInstanceBlock(unencodable); got != unencodable {
		t.Fatalf("stripInstanceBlock(unencodable) = %#v, want the original value", got)
	}
	if got := stripLegacyInstanceRow(unencodable); got != unencodable {
		t.Fatalf("stripLegacyInstanceRow(unencodable) = %#v, want the original value", got)
	}

	value := map[string]any{
		"namespace": "default",
		"links":     map[string]any{"rollbackPreflight": "/rollback"},
		"update":    map[string]any{"blockedReason": map[string]any{"code": "c", "message": "m"}},
		"rows":      []any{map[string]any{"blockedReason": "nested", "name": "web"}},
	}
	cleaned, ok := stripLegacyInstanceRow(value).(map[string]any)
	if !ok {
		t.Fatalf("stripLegacyInstanceRow returned %#v", value)
	}
	if _, present := cleaned["links"]; present {
		t.Fatalf("legacy links stayed: %#v", cleaned)
	}
	if _, present := cleaned["namespace"]; !present {
		t.Fatalf("namespace was dropped: %#v", cleaned)
	}
	update, _ := cleaned["update"].(map[string]any)
	if _, present := update["blockedReason"]; present {
		t.Fatalf("nested blockedReason stayed: %#v", cleaned)
	}
	rowsValue, _ := cleaned["rows"].([]any)
	nested, _ := rowsValue[0].(map[string]any)
	if _, present := nested["blockedReason"]; present {
		t.Fatalf("list nested blockedReason stayed: %#v", cleaned)
	}
	if nested["name"] != "web" {
		t.Fatalf("nested value changed: %#v", nested)
	}

	blockOnly, _ := stripInstanceBlock(value).(map[string]any)
	if _, present := blockOnly["links"]; !present {
		t.Fatalf("stripInstanceBlock dropped links: %#v", blockOnly)
	}
	blockUpdate, _ := blockOnly["update"].(map[string]any)
	if _, present := blockUpdate["blockedReason"]; present {
		t.Fatalf("stripInstanceBlock kept blockedReason: %#v", blockOnly)
	}
}

func TestInstanceActionProtocolFromNilAndMissingContext(t *testing.T) {
	if got := instanceActionProtocolFrom(nil); got.Present || got.Valid {
		t.Fatalf("nil context = %+v, want absent", got)
	}
	if got := instanceActionProtocolFrom(context.Background()); got.Present || got.Valid {
		t.Fatalf("plain context = %+v, want absent", got)
	}
}
