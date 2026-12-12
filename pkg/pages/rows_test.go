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

// rowsPage is one page whose instance item is judged row by row next to a plain
// writable item (C-53).
func rowsPage() declarations {
	return declarations{{
		ID: "instances", Title: "Instances", Location: "panel",
		Items: []extension.PageItem{
			{ID: "instances", Label: "Instances", Source: extension.PageSourceObject, Reference: "applications", Action: "rollback"},
			{ID: "note", Label: "Note", Source: extension.PageSourceLocal, Store: "note", Action: "rollback"},
		},
		Actions: []extension.Action{{ID: "rollback", Method: "POST", Path: "/api/v1/action-requests"}},
	}}
}

// rowReadings answers the instance item with the configured rows and the note
// item with a plain value.
func rowReadings(now time.Time, rows ...Row) readingsFunc {
	return func(_ context.Context, _ identity.Session, item extension.PageItem) (Reading, *controlplane.Error) {
		if item.ID == "instances" {
			return Reading{Value: len(rows), ObservedAt: now, Rows: rows}, nil
		}
		return Reading{Value: item.Store, ObservedAt: now}, nil
	}
}

// TestReadGivesTheEntryOnlyToTheRowsTheSessionMayWrite covers KOSD-C-53: within
// one item the modification entry appears only on the writable rows, the rows a
// session may not write carry a reason, and the rest of the page keeps its
// entries.
func TestReadGivesTheEntryOnlyToTheRowsTheSessionMayWrite(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	service := New(rowsPage(), Config{
		Readings: rowReadings(now,
			Row{Value: "web", Writable: true},
			Row{Value: "database", Writable: false},
		),
		Now: func() time.Time { return now },
	})

	page, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "instances")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	if page.ReadOnly {
		t.Fatal("a page with writable rows was rendered read-only")
	}
	items := map[string]Item{}
	for _, item := range page.Items {
		items[item.ID] = item
	}
	instances := items["instances"]
	if !instances.RowWise || len(instances.Rows) != 2 {
		t.Fatalf("instances = %+v, want a row-wise item with two rows", instances)
	}
	if instances.Entry != nil || instances.Action != "" {
		t.Fatalf("item entry = %+v action = %q, want the entry carried by the rows", instances.Entry, instances.Action)
	}
	if instances.Rows[0].Entry == nil || instances.Rows[0].Entry.Path != "/api/v1/action-requests" {
		t.Fatalf("writable row = %+v, want the modification entry", instances.Rows[0])
	}
	if instances.Rows[1].Entry != nil || instances.Rows[1].Writable || instances.Rows[1].Reason == "" {
		t.Fatalf("read-only row = %+v, want a row without an entry and with a reason", instances.Rows[1])
	}
	if instances.Rows[1].Reason != readOnlyRowsReason {
		t.Fatalf("reason = %q, want %q", instances.Rows[1].Reason, readOnlyRowsReason)
	}
	note := items["note"]
	if note.Entry == nil || note.Entry.Path != "/api/v1/action-requests" {
		t.Fatalf("note entry = %+v, want the page's own entry untouched", note.Entry)
	}
}

// TestReadPresentsAnItemReadOnlyWhenNoRowIsWritable covers KOSD-C-53: an item
// without a writable row states why it is read-only and carries no entry, while
// the other items of the same page keep theirs.
func TestReadPresentsAnItemReadOnlyWhenNoRowIsWritable(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	service := New(rowsPage(), Config{
		Readings: rowReadings(now,
			Row{Value: "web", Writable: false, Reason: "只拥有另一个实例"},
			Row{Value: "database", Writable: false},
		),
		Now: func() time.Time { return now },
	})

	page, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "instances")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	if page.ReadOnly {
		t.Fatal("one read-only item made the page read-only")
	}
	items := map[string]Item{}
	for _, item := range page.Items {
		items[item.ID] = item
	}
	instances := items["instances"]
	if !instances.RowWise || instances.Entry != nil {
		t.Fatalf("instances = %+v, want a row-wise item without an entry", instances)
	}
	if instances.Reason != readOnlyRowsReason {
		t.Fatalf("reason = %q, want the item's own read-only reason", instances.Reason)
	}
	if instances.Rows[0].Reason != "只拥有另一个实例" {
		t.Fatalf("row reason = %q, want the reason the source gave", instances.Rows[0].Reason)
	}
	if items["note"].Entry == nil {
		t.Fatal("the read-only item suppressed another item's entry")
	}
}

// TestReadKeepsARowReadOnlyWhenTheActionHasNoEntryForTheRole covers KOSD-C-53
// and C-59: an action narrowed to another role leaves its rows read-only
// instead of offering an entry the session cannot submit.
func TestReadKeepsARowReadOnlyWhenTheActionHasNoEntryForTheRole(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	page := rowsPage()
	page[0].Actions = []extension.Action{{
		ID: "rollback", Method: "POST", Path: "/api/v1/action-requests", RequiredRole: string(write.RoleOwner),
	}}
	service := New(page, Config{
		Readings: rowReadings(now,
			Row{Value: "web", Writable: true},
			Row{Value: "database", Writable: true},
		),
		Now: func() time.Time { return now },
	})

	rendered, failure := service.Read(context.Background(), sessionWith(write.RoleMember), "instances")
	if failure != nil {
		t.Fatalf("read page: %v", failure)
	}
	for _, item := range rendered.Items {
		if item.ID != "instances" {
			continue
		}
		for _, row := range item.Rows {
			if row.Entry != nil || row.Writable {
				t.Fatalf("row = %+v, want no entry for a role that cannot submit the action", row)
			}
			if row.Reason != missingRowEntryReason {
				t.Fatalf("row reason = %q, want %q", row.Reason, missingRowEntryReason)
			}
		}
		if item.Entry != nil {
			t.Fatalf("item entry = %+v, want none", item.Entry)
		}
	}
}
