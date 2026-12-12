package change

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api/v1beta1"
)

// changeApplication is one instance the records belong to.
func changeApplication() *v1beta1.Application {
	return &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: "uid-1"},
		Spec: v1beta1.ApplicationSpec{
			Owner:      "alice",
			Visibility: v1beta1.Visibility{Members: []string{"bob"}, AllowGuests: true},
		},
	}
}

// TestNewCarriesTheInstanceAndItsVisibility covers KOSD-AC-100 / KOSD-TC-222:
// a record names the instance identity it belongs to and the visibility it had,
// so a same-name reinstall cannot lend its own visibility to the old history.
func TestNewCarriesTheInstanceAndItsVisibility(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	record := New(changeApplication(), KindUserRollback, StateAccepted, "request-1",
		"sha256:old", "sha256:new", "", "kos-api", at)

	if record.InstanceUID != "uid-1" || record.Instance.Name != "web" || record.Instance.Namespace != "default" {
		t.Fatalf("instance = %+v, want the application identity", record.Instance)
	}
	if record.Kind != KindUserRollback || record.State != StateAccepted {
		t.Fatalf("kind/state = %q/%q, want the user rollback accepted", record.Kind, record.State)
	}
	if record.Owner != "alice" || !record.AllowGuests || len(record.Members) != 1 || record.Members[0] != "bob" {
		t.Fatalf("visibility = %q %+v %t, want the instance's own visibility", record.Owner, record.Members, record.AllowGuests)
	}
	if record.FromVersion != "sha256:old" || record.ToVersion != "sha256:new" {
		t.Fatalf("versions = %q -> %q, want the source and target the record describes", record.FromVersion, record.ToVersion)
	}
	if !record.OccurredAt.Equal(at) {
		t.Fatalf("occurred at = %v, want %v", record.OccurredAt, at)
	}
	if record.ID == "" || record.DedupeKey == "" {
		t.Fatalf("record = %+v, want a stable identity", record)
	}
}

// TestNewIdentifiesOneLogicalChange covers C-123 and C-12: a repeated round of
// the same change keeps one key, while another request cycle, kind or state is
// another record.
func TestNewIdentifiesOneLogicalChange(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := changeApplication()
	first := New(application, KindUninstall, StateReady, "", "sha256:old", "", "", "kos-api", at)
	repeated := New(application, KindUninstall, StateReady, "", "sha256:old", "", "", "kos-api", at.Add(time.Minute))
	if first.DedupeKey != repeated.DedupeKey || first.ID != repeated.ID {
		t.Fatalf("a repeated round wrote a second record: %+v vs %+v", first, repeated)
	}
	otherKind := New(application, KindInstall, StateReady, "", "sha256:old", "", "", "kos-api", at)
	if otherKind.DedupeKey == first.DedupeKey {
		t.Fatal("two kinds share one dedupe key")
	}
	otherRequest := New(application, KindUninstall, StateReady, "request-2", "sha256:old", "", "", "kos-api", at)
	if otherRequest.DedupeKey == first.DedupeKey {
		t.Fatal("two request cycles share one dedupe key")
	}
	otherInstance := changeApplication()
	otherInstance.UID = "uid-2"
	if New(otherInstance, KindUninstall, StateReady, "", "sha256:old", "", "", "kos-api", at).DedupeKey == first.DedupeKey {
		t.Fatal("two instances share one dedupe key")
	}
}
