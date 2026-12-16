package pages

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// roleActionsPage is one API 1.2 page carrying an open action, a declared empty
// set and a two-role set, each referenced by one local item (KOSD-C-18).
func roleActionsPage() declarations {
	return declarations{{
		ID: "roles", Title: "Roles", Location: "panel", Projection12: true,
		Items: []extension.PageItem{
			{ID: "create", Label: "Create", Source: extension.PageSourceLocal, Store: "create", Action: "install"},
			{ID: "wipe", Label: "Wipe", Source: extension.PageSourceLocal, Store: "wipe", Action: "wipe"},
			{ID: "rollback", Label: "Rollback", Source: extension.PageSourceLocal, Store: "rollback", Action: "rollback"},
		},
		Actions: []extension.Action{
			{ID: "install", Method: "POST", Path: "/api/v1/action-requests"},
			{ID: "wipe", Method: "DELETE", Path: "/api/v1/resources/Volume", RequiredRoles: extension.ActionRoles()},
			{ID: "rollback", Method: "POST", Path: "/api/v1/action-requests",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
		},
	}}
}

// TestReadListsOnlyTheActionsTheRoleAdmits__omitsTheRest covers KOSD-C-53 and
// KOSD-C-18: the summary and the page list exactly the actions the role is in,
// an action that is not admitted is omitted whole, and the item that referenced
// it keeps its reading with the missing-entry reason instead of an entry.
func TestReadListsOnlyTheActionsTheRoleAdmits__omitsTheRest(t *testing.T) {
	cases := []struct {
		role        write.Role
		wantActions []string
		wantItems   map[string]bool
	}{
		{
			role:        write.RoleGuest,
			wantActions: []string{"install"},
			wantItems:   map[string]bool{"create": true},
		},
		{
			role:        write.RoleMember,
			wantActions: []string{"install", "rollback"},
			wantItems:   map[string]bool{"create": true, "rollback": true},
		},
		{
			role:        write.RoleOwner,
			wantActions: []string{"install", "rollback"},
			wantItems:   map[string]bool{"create": true, "rollback": true},
		},
	}
	service := New(roleActionsPage(), Config{})
	for _, testCase := range cases {
		t.Run(string(testCase.role), func(t *testing.T) {
			summaries := service.List(sessionWith(testCase.role))
			if len(summaries) != 1 {
				t.Fatalf("summaries = %+v", summaries)
			}
			var summaryActions []string
			for _, action := range summaries[0].Actions {
				summaryActions = append(summaryActions, action.ID)
			}
			if !equalStrings(summaryActions, testCase.wantActions) {
				t.Fatalf("summary actions = %v, want %v", summaryActions, testCase.wantActions)
			}

			page, failure := service.Read(context.Background(), sessionWith(testCase.role), "roles")
			if failure != nil {
				t.Fatalf("read page: %v", failure)
			}
			var pageActions []string
			for _, action := range page.Actions {
				pageActions = append(pageActions, action.ID)
				if action.Entry.Method == "" || action.Entry.Path == "" {
					t.Fatalf("action %q carries no entry", action.ID)
				}
			}
			if !equalStrings(pageActions, testCase.wantActions) {
				t.Fatalf("page actions = %v, want %v", pageActions, testCase.wantActions)
			}
			actionOf := map[string]string{"create": "install", "wipe": "wipe", "rollback": "rollback"}
			for _, item := range page.Items {
				if testCase.wantItems[item.ID] {
					if item.Action != actionOf[item.ID] || item.Entry == nil || item.Reason != "" {
						t.Fatalf("item %q = %+v, want the admitted action and its entry", item.ID, item)
					}
					continue
				}
				if item.Action != "" || item.Entry != nil || item.Reason != missingRowEntryReason {
					t.Fatalf("item %q = %+v, want the action and entry omitted with the role reason", item.ID, item)
				}
			}
		})
	}
}

// TestReadKeepsAZeroLengthRowItemRowWise__onTheAPIVersion12Projection covers
// KOSD-C-53: a source with no visible target still says the item is judged per
// row, so the item carries rowWise, omits rows, action and entry, and states the
// session has no writable row; the earlier projection kept one item-level entry.
func TestReadKeepsAZeroLengthRowItemRowWise__onTheAPIVersion12Projection(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	reading := func(projection12 bool) declarations {
		return declarations{{
			ID: "apps", Title: "Apps", Location: "panel", Projection12: projection12,
			Items: []extension.PageItem{{ID: "installed", Label: "Installed", Source: extension.PageSourceComputed,
				Reference: "demo/installed", Action: "upgrade"}},
			Actions: []extension.Action{{ID: "upgrade", Method: "POST", Path: "/api/v1/action-requests"}},
		}}
	}
	emptyRows := readingsFunc(func(context.Context, identity.Session, extension.PageItem) (Reading, *controlplane.Error) {
		return Reading{Value: []string{}, ObservedAt: now, Rows: []Row{}}, nil
	})

	service := New(reading(true), Config{Readings: emptyRows, Now: func() time.Time { return now }})
	page, failure := service.Read(context.Background(), sessionWith(write.RoleOwner), "apps")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	item := page.Items[0]
	if !item.RowWise || item.Action != "" || item.Entry != nil {
		t.Fatalf("item = %+v, want a row-wise item without an item-level entry", item)
	}
	if len(item.Rows) != 0 || item.Reason != readOnlyRowsReason {
		t.Fatalf("rows = %+v reason = %q, want no rows and %q", item.Rows, item.Reason, readOnlyRowsReason)
	}
	encoded, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("encode item: %v", err)
	}
	if strings.Contains(string(encoded), `"rows"`) || strings.Contains(string(encoded), `"action"`) ||
		strings.Contains(string(encoded), `"entry"`) || !strings.Contains(string(encoded), `"rowWise":true`) {
		t.Fatalf("item JSON = %s, want rowWise true and no rows, action or entry", encoded)
	}

	legacy := New(reading(false), Config{Readings: emptyRows, Now: func() time.Time { return now }})
	kept, failure := legacy.Read(context.Background(), sessionWith(write.RoleOwner), "apps")
	if failure != nil {
		t.Fatalf("read legacy page: %v", failure)
	}
	if kept.Items[0].RowWise || kept.Items[0].Entry == nil {
		t.Fatalf("legacy item = %+v, want the item-level entry the 1.1 projection keeps", kept.Items[0])
	}
}

// TestRowsCarryTheDomainWriteJudgement__andARefusedRoleWins covers KOSD-C-53's
// three write states: an allowed target is writable with the entry, a refused or
// undecidable target keeps the reason the domain gave, and a role the action does
// not admit wins over the target's own judgement while every row and reading
// stays.
func TestRowsCarryTheDomainWriteJudgement__andARefusedRoleWins(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const (
		denied  = "当前会话无权修改该目标"
		unknown = "暂无法确认目标写权限"
	)
	page := declarations{{
		ID: "instances", Title: "Instances", Location: "panel", Projection12: true,
		Items: []extension.PageItem{{ID: "instances", Label: "Instances", Source: extension.PageSourceComputed,
			Reference: "demo/instances", Action: "restart"}},
		Actions: []extension.Action{{ID: "restart", Method: "POST", Path: "/api/v1/action-requests",
			RequiredRoles: extension.ActionRoles(write.RoleOwner)}},
	}}
	rows := readingsFunc(func(context.Context, identity.Session, extension.PageItem) (Reading, *controlplane.Error) {
		return Reading{ObservedAt: now, Rows: []Row{
			{Value: "owned", Writable: true},
			{Value: "refused", Writable: false, Reason: denied},
			{Value: "unknown", Writable: false, Reason: unknown},
		}}, nil
	})
	service := New(page, Config{Readings: rows, Now: func() time.Time { return now }})

	owner, failure := service.Read(context.Background(), sessionWith(write.RoleOwner), "instances")
	if failure != nil {
		t.Fatalf("owner read: %v", failure)
	}
	allowed := owner.Items[0]
	if !allowed.RowWise || allowed.Entry != nil || allowed.Action != "" || allowed.Reason != "" {
		t.Fatalf("owner item = %+v, want a row-wise item with no item-level entry or reason", allowed)
	}
	rendered := allowed.Rows
	if len(rendered) != 3 {
		t.Fatalf("rows = %d, want the three targets", len(rendered))
	}
	if rendered[0].Value != "owned" || !rendered[0].Writable || rendered[0].Entry == nil ||
		rendered[0].Entry.Path != "/api/v1/action-requests" || rendered[0].Reason != "" {
		t.Fatalf("allowed row = %+v, want writable true and the entry without a reason", rendered[0])
	}
	if rendered[1].Value != "refused" || rendered[1].Writable || rendered[1].Entry != nil || rendered[1].Reason != denied {
		t.Fatalf("refused row = %+v", rendered[1])
	}
	if rendered[2].Value != "unknown" || rendered[2].Writable || rendered[2].Entry != nil || rendered[2].Reason != unknown {
		t.Fatalf("undecidable row = %+v", rendered[2])
	}

	member, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "instances")
	if failure != nil {
		t.Fatalf("member read: %v", failure)
	}
	refused := member.Items[0]
	if !refused.RowWise || failed(refused) {
		t.Fatalf("member item = %+v, want the refused rows kept", refused)
	}
	if refused.Reason != readOnlyRowsReason {
		t.Fatalf("member item reason = %q, want %q", refused.Reason, readOnlyRowsReason)
	}
	values := []string{"owned", "refused", "unknown"}
	if len(refused.Rows) != len(values) {
		t.Fatalf("member rows = %d, want the three retained rows", len(refused.Rows))
	}
	for index, row := range refused.Rows {
		if row.Value != values[index] {
			t.Fatalf("row %d = %+v, want the reading %q kept", index, row, values[index])
		}
		if row.Writable || row.Entry != nil || row.Reason != missingRowEntryReason {
			t.Fatalf("row %d = %+v, want the role refusal to win over the target judgement", index, row)
		}
	}
}

// failed reports an item that still offers a modification entry of its own.
func failed(item Item) bool {
	return item.Action != "" || item.Entry != nil
}

// TestZeroLengthRowItem__keepsTheNoWritableRowReason__whenTheRoleIsRefused covers
// KOSD-C-53: a role-refused item with no row still reports that the session has
// no writable row, not the per-row role reason, and a non-row-wise item keeps the
// role reason instead.
func TestZeroLengthRowItem__keepsTheNoWritableRowReason__whenTheRoleIsRefused(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	page := declarations{{
		ID: "instances", Title: "Instances", Location: "panel", Projection12: true,
		Items: []extension.PageItem{
			{ID: "rows", Label: "Rows", Source: extension.PageSourceComputed, Reference: "demo/rows", Action: "restart"},
			{ID: "single", Label: "Single", Source: extension.PageSourceComputed, Reference: "demo/single", Action: "restart"},
			{ID: "empty", Label: "Empty", Source: extension.PageSourceComputed, Reference: "demo/empty", Action: "restart"},
		},
		Actions: []extension.Action{{ID: "restart", Method: "POST", Path: "/api/v1/action-requests",
			RequiredRoles: extension.ActionRoles(write.RoleOwner)}},
	}}
	readings := readingsFunc(func(_ context.Context, _ identity.Session, item extension.PageItem) (Reading, *controlplane.Error) {
		switch item.ID {
		case "rows":
			return Reading{ObservedAt: now, Rows: []Row{{Value: "a", Writable: true}}}, nil
		case "empty":
			return Reading{ObservedAt: now, Rows: []Row{}}, nil
		default:
			return Reading{Value: "literal", ObservedAt: now}, nil
		}
	})
	service := New(page, Config{Readings: readings, Now: func() time.Time { return now }})

	rendered, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "instances")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	items := map[string]Item{}
	for _, item := range rendered.Items {
		items[item.ID] = item
	}
	rowItem := items["rows"]
	if len(rowItem.Rows) != 1 || rowItem.Rows[0].Reason != missingRowEntryReason {
		t.Fatalf("rows item = %+v, want the per-row role reason", rowItem)
	}
	if rowItem.Reason != readOnlyRowsReason {
		t.Fatalf("rows item reason = %q, want %q", rowItem.Reason, readOnlyRowsReason)
	}
	emptyItem := items["empty"]
	if !emptyItem.RowWise || len(emptyItem.Rows) != 0 || emptyItem.Reason != readOnlyRowsReason {
		t.Fatalf("empty item = %+v, want rowWise with no rows and the no-writable-row reason", emptyItem)
	}
	single := items["single"]
	if single.RowWise || single.Action != "" || single.Entry != nil || single.Reason != missingRowEntryReason {
		t.Fatalf("non-row-wise item = %+v, want the role reason on the item", single)
	}
}

// TestReadOnlyPageRows__keepTheirOwnReasonOnTheEarlierProjection covers
// KOSD-C-53 and KOSD-C-18: a read-only page on the API 1.2 projection puts its
// own reason on every row, while the same declaration on the 1.1 projection keeps
// the row reason the earlier contract served.
func TestReadOnlyPageRows__keepTheirOwnReasonOnTheEarlierProjection(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const (
		pageReason = "维护窗口内只读"
		rowReason  = "当前会话无权修改该目标"
	)
	page := func(projection12 bool) declarations {
		return declarations{{
			ID: "instances", Title: "Instances", Location: "panel", Projection12: projection12,
			ReadOnly: true, ReadOnlyReason: pageReason,
			Items: []extension.PageItem{{ID: "instances", Label: "Instances", Source: extension.PageSourceComputed,
				Reference: "demo/instances"}},
		}}
	}
	readings := readingsFunc(func(context.Context, identity.Session, extension.PageItem) (Reading, *controlplane.Error) {
		return Reading{ObservedAt: now, Rows: []Row{
			{Value: "refused", Writable: false, Reason: rowReason},
			{Value: "unstated", Writable: false},
		}}, nil
	})
	read := func(projection12 bool) Item {
		service := New(page(projection12), Config{Readings: readings, Now: func() time.Time { return now }})
		rendered, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "instances")
		if failure != nil {
			t.Fatalf("read page: %v", failure)
		}
		return rendered.Items[0]
	}

	earlier := read(false)
	if earlier.Rows[0].Reason != rowReason {
		t.Fatalf("1.1 row reason = %q, want the row's own reason %q", earlier.Rows[0].Reason, rowReason)
	}
	if earlier.Rows[1].Reason != readOnlyRowsReason {
		t.Fatalf("1.1 row reason = %q, want %q", earlier.Rows[1].Reason, readOnlyRowsReason)
	}

	current := read(true)
	for index, row := range current.Rows {
		if row.Reason != pageReason {
			t.Fatalf("1.2 row %d reason = %q, want the page reason %q", index, row.Reason, pageReason)
		}
	}
}

// linkState is the target write judgement one domain read reports.
type linkState int

const (
	linkWritable linkState = iota
	linkUndecidable
	linkRefused
	// linkUnreadable is a target the session may no longer read: the domain
	// source does not hand it to the projection at all (KOSD-C-53).
	linkUnreadable
)

// rowReason maps a state to the cause the domain data source supplies.
func (s linkState) rowReason() string {
	switch s {
	case linkUndecidable:
		return "暂无法确认目标写权限"
	case linkRefused:
		return "当前会话无权修改该目标"
	default:
		return ""
	}
}

// TestReadOffersTheAdmittedActions__toTheDomainProjection covers KOSD-C-53's
// domain seam: the control plane hands each read the actions it offers — an empty
// set is still present — and the domain projection filters its own links per
// action. A target write link needs that action admitted and the target write
// right; an independent read link survives every state.
func TestReadOffersTheAdmittedActions__toTheDomainProjection(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readLink := func(target string) string { return "/api/v1/logs/" + target + "/apps" }
	writeLink := func(target string) string { return "/api/v1/instances/" + target + "/apply" }
	page := declarations{{
		ID: "apps", Title: "Apps", Location: "panel", Projection12: true,
		Items: []extension.PageItem{
			{ID: "installed", Label: "Installed", Source: extension.PageSourceComputed,
				Reference: "demo/installed", Action: "upgrade"},
			// A non-row-wise entry beside the row-wise one: it carries its own
			// item-level modification entry, and its value and entry must not
			// follow the row-wise item's target judgement.
			{ID: "catalog", Label: "Catalog", Source: extension.PageSourceComputed,
				Reference: "demo/catalog", Action: "upgrade"},
		},
		Actions: []extension.Action{
			{ID: "upgrade", Method: "POST", Path: "/api/v1/action-requests",
				RequiredRoles: extension.ActionRoles(write.RoleOwner, write.RoleMember)},
			{ID: "rollback", Method: "POST", Path: "/api/v1/action-requests",
				RequiredRoles: extension.ActionRoles(write.RoleOwner)},
		},
	}}
	var offered []string
	var found bool
	// rowFor renders one target: the write links follow the actions this read
	// admits, only a target judged writable carries them at all, and every link
	// value is built from that target's own identity, so one target's entry
	// cannot pass for another's.
	rowFor := func(namespace, target string, state linkState, admitted []string) Row {
		links := map[string]string{"logs": readLink(target)}
		writable := state == linkWritable
		if writable {
			for _, action := range admitted {
				links[action] = writeLink(target)
			}
		}
		return Row{
			Value:    map[string]any{"namespace": namespace, "name": "apps", "links": links},
			Writable: writable,
			Reason:   state.rowReason(),
		}
	}
	reader := func(state linkState) readingsFunc {
		return func(ctx context.Context, _ identity.Session, item extension.PageItem) (Reading, *controlplane.Error) {
			admitted, ok := AdmittedActions(ctx)
			offered, found = appended(admitted), ok
			if item.ID == "catalog" {
				return Reading{Value: "catalog-value", ObservedAt: now}, nil
			}
			return Reading{ObservedAt: now, Rows: []Row{rowFor("alpha", "prod", state, admitted)}}, nil
		}
	}
	readItems := func(t *testing.T, role write.Role, state linkState) map[string]Item {
		t.Helper()
		offered, found = nil, false
		service := New(page, Config{Readings: reader(state), Now: func() time.Time { return now }})
		rendered, failure := service.Read(context.Background(), sessionWith(role), "apps")
		if failure != nil {
			t.Fatalf("read page: %v", failure)
		}
		items := map[string]Item{}
		for _, item := range rendered.Items {
			items[item.ID] = item
		}
		return items
	}
	rowOf := func(t *testing.T, item Item, namespace string) ItemRow {
		t.Helper()
		for _, row := range item.Rows {
			value, ok := row.Value.(map[string]any)
			if !ok {
				t.Fatalf("row value = %#v", row.Value)
			}
			if value["namespace"] == namespace {
				return row
			}
		}
		t.Fatalf("no row for namespace %q", namespace)
		return ItemRow{}
	}
	linkValuesOf := func(t *testing.T, row ItemRow) map[string]string {
		t.Helper()
		value, ok := row.Value.(map[string]any)
		if !ok {
			t.Fatalf("row value = %#v", row.Value)
		}
		links, ok := value["links"].(map[string]string)
		if !ok {
			t.Fatalf("row links = %#v", value["links"])
		}
		return links
	}
	linkKeysOf := func(t *testing.T, row ItemRow) []string {
		t.Helper()
		keys := make([]string, 0, len(linkValuesOf(t, row)))
		for key := range linkValuesOf(t, row) {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		return keys
	}
	// linksInJSON reads the links exactly as the response carries them, so a key
	// present with an empty or different value is not mistaken for an absent one.
	linksInJSON := func(t *testing.T, row ItemRow) map[string]any {
		t.Helper()
		wire, err := json.Marshal(row)
		if err != nil {
			t.Fatalf("marshal row: %v", err)
		}
		var decoded struct {
			Value map[string]any `json:"value"`
		}
		if err := json.Unmarshal(wire, &decoded); err != nil {
			t.Fatalf("decode row: %v", err)
		}
		links, ok := decoded.Value["links"].(map[string]any)
		if !ok {
			t.Fatalf("row wire = %s, want links", wire)
		}
		return links
	}

	cases := []struct {
		name           string
		role           write.Role
		state          linkState
		wantOffered    []string
		wantLinks      []string
		wantWritable   bool
		wantReason     string
		wantItemReason string
	}{
		{name: "owner writes", role: write.RoleOwner, state: linkWritable,
			wantOffered: []string{"upgrade", "rollback"}, wantLinks: []string{"logs", "rollback", "upgrade"}, wantWritable: true},
		{name: "member writes", role: write.RoleMember, state: linkWritable,
			wantOffered: []string{"upgrade"}, wantLinks: []string{"logs", "upgrade"}, wantWritable: true},
		{name: "guest keeps an empty admitted set", role: write.RoleGuest, state: linkWritable,
			wantLinks: []string{"logs"}, wantReason: missingRowEntryReason, wantItemReason: readOnlyRowsReason},
		{name: "member with the write right undecidable", role: write.RoleMember, state: linkUndecidable,
			wantOffered: []string{"upgrade"}, wantLinks: []string{"logs"},
			wantReason: "暂无法确认目标写权限", wantItemReason: readOnlyRowsReason},
		{name: "member with the write right refused", role: write.RoleMember, state: linkRefused,
			wantOffered: []string{"upgrade"}, wantLinks: []string{"logs"},
			wantReason: "当前会话无权修改该目标", wantItemReason: readOnlyRowsReason},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			item := readItems(t, testCase.role, testCase.state)["installed"]
			if !found {
				t.Fatal("the read carried no admitted-action marker")
			}
			if !equalStrings(offered, testCase.wantOffered) {
				t.Fatalf("offered = %v, want %v", offered, testCase.wantOffered)
			}
			if !item.RowWise || item.Action != "" || item.Entry != nil {
				t.Fatalf("item = %+v, want a row-wise item without an item-level entry", item)
			}
			if len(item.Rows) != 1 {
				t.Fatalf("rows = %d, want the one target", len(item.Rows))
			}
			row := item.Rows[0]
			if row.Writable != testCase.wantWritable {
				t.Fatalf("row writable = %v, want %v", row.Writable, testCase.wantWritable)
			}
			if testCase.wantWritable != (row.Entry != nil) {
				t.Fatalf("row entry = %+v, want it exactly on a writable row", row.Entry)
			}
			if row.Reason != testCase.wantReason {
				t.Fatalf("row reason = %q, want %q", row.Reason, testCase.wantReason)
			}
			if item.Reason != testCase.wantItemReason {
				t.Fatalf("item reason = %q, want %q", item.Reason, testCase.wantItemReason)
			}
			if keys := linkKeysOf(t, row); !equalStrings(keys, testCase.wantLinks) {
				t.Fatalf("links = %v, want %v", keys, testCase.wantLinks)
			}
			if values := linkValuesOf(t, row); values["logs"] != readLink("prod") {
				t.Fatalf("read link = %q, want it bound to this target", values["logs"])
			}
		})
	}

	// One role, one service and two targets through the write right being
	// undecidable, granted and refused, and the read right being revoked and
	// restored, each read after the previous one. A verdict, a link or a row
	// reused from the earlier read, or carried over to the control target beside
	// it, changes one of these assertions (KOSD-C-53).
	t.Run("one service through read revoke and restore", func(t *testing.T) {
		stages := []linkState{linkUndecidable, linkWritable, linkUnreadable, linkWritable, linkRefused}
		current := linkUndecidable
		reader := readingsFunc(func(ctx context.Context, _ identity.Session, item extension.PageItem) (Reading, *controlplane.Error) {
			admitted, ok := AdmittedActions(ctx)
			offered, found = appended(admitted), ok
			if item.ID == "catalog" {
				return Reading{Value: "catalog-value", ObservedAt: now}, nil
			}
			// alpha follows the stage and disappears while its read right is
			// revoked; beta is the control: same action, same target name,
			// another namespace, and rights that never change.
			rows := make([]Row, 0, 2)
			if current != linkUnreadable {
				rows = append(rows, rowFor("alpha", "prod", current, admitted))
			}
			rows = append(rows, rowFor("beta", "staging", linkWritable, admitted))
			return Reading{ObservedAt: now, Rows: rows}, nil
		})
		service := New(page, Config{Readings: reader, Now: func() time.Time { return now }})
		var controlValue string
		var catalogEntry Entry
		for index, stage := range stages {
			current = stage
			rendered, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "apps")
			if failure != nil {
				// A revoked target read still answers the page; only the target is
				// withheld (KOSD-C-53).
				t.Fatalf("read %d: %v", index, failure)
			}
			if !found || !equalStrings(offered, []string{"upgrade"}) {
				t.Fatalf("read %d marker = %v/%v, want the upgrade action", index, found, offered)
			}
			items := map[string]Item{}
			for _, item := range rendered.Items {
				items[item.ID] = item
			}
			rowWise := items["installed"]
			if !rowWise.RowWise || rowWise.Reason != "" {
				t.Fatalf("read %d item = %+v, want a row-wise item beside a writable control row", index, rowWise)
			}
			if stage == linkUnreadable {
				if len(rowWise.Rows) != 1 {
					t.Fatalf("read %d rows = %d, want only the control target", index, len(rowWise.Rows))
				}
				// The revoked target's identity, readings, links and read-only
				// placeholder are all absent, not just the write URL: no row of
				// its own survives (KOSD-C-53).
				wire, err := json.Marshal(rowWise)
				if err != nil {
					t.Fatalf("read %d marshal item: %v", index, err)
				}
				for _, withheld := range []string{"alpha", readLink("prod"), writeLink("prod")} {
					if strings.Contains(string(wire), withheld) {
						t.Fatalf("read %d wire = %s, want the revoked target absent", index, wire)
					}
				}
			} else {
				if len(rowWise.Rows) != 2 {
					t.Fatalf("read %d rows = %d, want both targets", index, len(rowWise.Rows))
				}
				target := rowOf(t, rowWise, "alpha")
				identity := target.Value.(map[string]any)
				if identity["namespace"] != "alpha" || identity["name"] != "apps" {
					t.Fatalf("read %d identity = %v, want the target's own keys", index, identity)
				}
				wantWritable := stage == linkWritable
				if target.Writable != wantWritable {
					t.Fatalf("read %d target writable = %v, want %v", index, target.Writable, wantWritable)
				}
				if (target.Entry != nil) != wantWritable {
					t.Fatalf("read %d target entry = %+v", index, target.Entry)
				}
				if target.Reason != stage.rowReason() {
					t.Fatalf("read %d target reason = %q, want %q", index, target.Reason, stage.rowReason())
				}
				// The write link is judged by its own key in the wire form: looking
				// for the expected URL also passes when the key is present with an
				// empty or different value, which is the gap this checks (KOSD-C-53).
				links := linksInJSON(t, target)
				if links["logs"] != readLink("prod") {
					t.Fatalf("read %d read link = %v, want it bound to the target", index, links["logs"])
				}
				if _, present := links["upgrade"]; present != wantWritable {
					t.Fatalf("read %d links = %v, want the write link key exactly when writable", index, links)
				}
				if wantWritable {
					if got := links["upgrade"]; got != writeLink("prod") || got == writeLink("staging") {
						t.Fatalf("read %d write link = %v, want it bound to this target only", index, got)
					}
				}
				wire, err := json.Marshal(target)
				if err != nil {
					t.Fatalf("read %d marshal target: %v", index, err)
				}
				if got := strings.Contains(string(wire), `"entry"`); got != wantWritable {
					t.Fatalf("read %d wire = %s, want the entry key exactly when writable", index, wire)
				}
			}
			control := rowOf(t, rowWise, "beta")
			if !control.Writable || control.Entry == nil || control.Reason != "" {
				t.Fatalf("read %d control row = %+v, want a writable row without a reason", index, control)
			}
			if values := linkValuesOf(t, control); values["logs"] != readLink("staging") ||
				values["upgrade"] != writeLink("staging") {
				t.Fatalf("read %d control links = %v, want them bound to the control target", index, values)
			}
			controlWire, err := json.Marshal(control.Value)
			if err != nil {
				t.Fatalf("read %d marshal control: %v", index, err)
			}
			if index == 0 {
				controlValue = string(controlWire)
			} else if string(controlWire) != controlValue {
				t.Fatalf("read %d control value changed: %s != %s", index, controlWire, controlValue)
			}
			catalog := items["catalog"]
			if catalog.RowWise || catalog.Action != "upgrade" || catalog.Entry == nil ||
				catalog.Reason != "" || catalog.Value != "catalog-value" {
				t.Fatalf("read %d catalog = %+v, want its own entry and a constant value", index, catalog)
			}
			if index == 0 {
				catalogEntry = *catalog.Entry
			} else if *catalog.Entry != catalogEntry {
				t.Fatalf("read %d catalog entry = %+v, want it unchanged", index, *catalog.Entry)
			}
		}
	})
}

// appended copies an admitted action list for the comparison.
func appended(actions []string) []string {
	return append([]string(nil), actions...)
}
