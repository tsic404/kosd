package pages

import (
	"context"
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

func instancePage(projection12 bool) declarations {
	return declarations{{
		ID: "app-center", Title: "App Center", Location: "panel", Projection12: projection12,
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
