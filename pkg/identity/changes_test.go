package identity

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/change"
)

// changeStore opens one fresh control-plane database for the change cases.
func changeStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(context.Background(), OpenOptions{Path: t.TempDir() + "/kos.db"})
	if err != nil {
		t.Fatalf("open the database: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

// changeRecord builds one record of the given kind and state.
func changeRecord(kind change.Kind, state change.State, request string, at time.Time) change.Record {
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: "uid-1"},
		Spec: v1beta1.ApplicationSpec{
			Owner:      "alice",
			Visibility: v1beta1.Visibility{Members: []string{"bob"}, AllowGuests: true},
		},
	}
	return change.New(application, kind, state, request, "sha256:old", "sha256:new", "", "kos-api", at)
}

// TestChangeLedgerKeepsOneRowPerLogicalChange covers C-123 and C-12: the ledger
// stores a record once, a repeated round changes nothing, and a read returns
// the rows oldest first with the visibility they were written with.
func TestChangeLedgerKeepsOneRowPerLogicalChange(t *testing.T) {
	ledger := ChangeLedger{Store: changeStore(t)}
	ctx := context.Background()

	first := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	accepted := changeRecord(change.KindUpgrade, change.StateAccepted, "", first)
	created, err := ledger.Append(ctx, accepted)
	if err != nil {
		t.Fatalf("append the accepted record: %v", err)
	}
	if !created {
		t.Fatal("the first append reported an existing row")
	}
	repeated, err := ledger.Append(ctx, accepted)
	if err != nil {
		t.Fatalf("append the repeated record: %v", err)
	}
	if repeated {
		t.Fatal("a repeated round created a second row")
	}
	ready := changeRecord(change.KindUpgrade, change.StateReady, "", first.Add(time.Minute))
	if _, err := ledger.Append(ctx, ready); err != nil {
		t.Fatalf("append the ready record: %v", err)
	}
	if _, err := ledger.Append(ctx, changeRecord(change.KindInstall, change.StateFailed, "", first.Add(2*time.Minute))); err != nil {
		t.Fatalf("append the failed install: %v", err)
	}

	records, err := ledger.Changes(ctx, "default", "web")
	if err != nil {
		t.Fatalf("read the records: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("records = %d, want the two upgrade rows and the install row", len(records))
	}
	if records[0].Kind != change.KindUpgrade || records[2].Kind != change.KindInstall {
		t.Fatalf("records = %+v, want them oldest first", records)
	}
	stored := records[0]
	if stored.InstanceUID != "uid-1" || stored.Owner != "alice" {
		t.Fatalf("stored = %+v, want the instance identity and owner", stored)
	}
	if len(stored.Members) != 1 || stored.Members[0] != "bob" || !stored.AllowGuests {
		t.Fatalf("stored visibility = %+v %t, want the instance's own", stored.Members, stored.AllowGuests)
	}
	if stored.FromVersion != "sha256:old" || stored.ToVersion != "sha256:new" {
		t.Fatalf("stored versions = %q -> %q", stored.FromVersion, stored.ToVersion)
	}
	if !stored.OccurredAt.Equal(first) {
		t.Fatalf("occurred at = %v, want the time it was written with", stored.OccurredAt)
	}
	if stored.Instance.Kind != "Application" || stored.Instance.Namespace != "default" || stored.Instance.Name != "web" {
		t.Fatalf("stored instance ref = %+v, want the application reference", stored.Instance)
	}
}

// TestRecordLogsInsteadOfFailingTheRound covers C-123: a record that cannot be
// stored never fails the reconciler round; the lifecycle does not depend on the
// history.
func TestRecordLogsInsteadOfFailingTheRound(t *testing.T) {
	ledger := ChangeLedger{}
	ledger.Record(context.Background(), changeRecord(change.KindUninstall, change.StateAccepted, "", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)))
}
