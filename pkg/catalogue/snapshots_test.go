package catalogue

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
)

// snapshotOffers is an in-memory OfferStore for the sync cases.
type snapshotOffers struct {
	items map[string]change.Offer
}

func newSnapshotOffers() *snapshotOffers {
	return &snapshotOffers{items: map[string]change.Offer{}}
}

func (m *snapshotOffers) Get(_ context.Context, source, entry string) (*change.Offer, error) {
	offer, ok := m.items[source+"/"+entry]
	if !ok {
		return nil, nil
	}
	copied := offer
	return &copied, nil
}

func (m *snapshotOffers) Put(_ context.Context, offer change.Offer, now time.Time) error {
	key := offer.Source + "/" + offer.Entry
	stored, ok := m.items[key]
	offer.OfferRevision = 1
	if ok {
		offer.OfferRevision = stored.OfferRevision + 1
		offer.PendingKey = stored.PendingKey
	}
	offer.UpdatedAt = now
	m.items[key] = offer
	return nil
}

func (m *snapshotOffers) Withdraw(_ context.Context, source, entry string, now time.Time) error {
	key := source + "/" + entry
	offer, ok := m.items[key]
	if !ok || !offer.Published {
		return change.ErrOfferNotPublished
	}
	if offer.PendingKey != "" {
		return change.ErrOfferPending
	}
	offer.Published = false
	offer.OfferRevision++
	offer.UpdatedAt = now
	m.items[key] = offer
	return nil
}

func (m *snapshotOffers) List(context.Context) ([]change.Offer, error) {
	list := make([]change.Offer, 0, len(m.items))
	for _, offer := range m.items {
		list = append(list, offer)
	}
	return list, nil
}

func TestSnapshotNameIsDeterministicBase32OfTheTriple(t *testing.T) {
	source, entry, digest := "demo", "web", "sha256:abc"
	encoded, err := json.Marshal([]string{source, entry, digest})
	if err != nil {
		t.Fatalf("encode triple: %v", err)
	}
	sum := sha256.Sum256(encoded)
	want := "upgrade-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:]))
	if got := SnapshotName(source, entry, digest); got != want {
		t.Fatalf("SnapshotName = %q, want %q", got, want)
	}
	if SnapshotName("demo", "web", "sha256:def") == want {
		t.Fatal("a different digest produced the same snapshot name")
	}
	if SnapshotName("other", "web", digest) == want {
		t.Fatal("a different source produced the same snapshot name")
	}
}

func TestSnapshotObjectCarriesSourceEntryLabelsAndRejectsMissingDigest(t *testing.T) {
	spec := definition(t, nil)
	object, err := SnapshotObject("demo", "web", offer("web", spec))
	if err != nil {
		t.Fatalf("SnapshotObject: %v", err)
	}
	if object.GetName() != SnapshotName("demo", "web", spec.Package.Digest) {
		t.Fatalf("snapshot name = %q", object.GetName())
	}
	if object.GetLabels()[SourceLabel] != "demo" || object.GetLabels()[EntryLabel] != "web" {
		t.Fatalf("snapshot labels = %v", object.GetLabels())
	}
	digest, _, _ := unstructured.NestedString(object.Object, "spec", "package", "digest")
	if digest != spec.Package.Digest {
		t.Fatalf("snapshot digest = %q, want %q", digest, spec.Package.Digest)
	}

	missing := spec
	missing.Package.Digest = ""
	if _, err := SnapshotObject("demo", "web", offer("web", missing)); err == nil {
		t.Fatal("a snapshot without a package digest should be refused")
	}
}

func TestSyncWritesSnapshotOfferAndPreservesPreviousSnapshotOnWithdrawal(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	offers := newSnapshotOffers()

	first := definition(t, nil)
	declarations := declaredSource(offer("web", first))
	service := New(declarations, client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	firstSnapshot := SnapshotName("demo", "web", first.Package.Digest)
	if _, err := client.Resource(applicationDefinitions()).Get(ctx, firstSnapshot, metav1.GetOptions{}); err != nil {
		t.Fatalf("first snapshot %q missing: %v", firstSnapshot, err)
	}
	storedOffer, err := offers.Get(ctx, "demo", "web")
	if err != nil || storedOffer == nil {
		t.Fatalf("offer record: %+v (err %v)", storedOffer, err)
	}
	if !storedOffer.Published || storedOffer.SnapshotName != firstSnapshot || storedOffer.Digest != first.Package.Digest {
		t.Fatalf("offer = %+v", storedOffer)
	}

	// A new version of the same entry: the old ordinary definition is preserved
	// as its snapshot before the update (KOSD-C-141).
	second := definition(t, nil)
	second.Package.Version = "2.0.0"
	recomputed, err := app.DefinitionDigest(second)
	if err != nil {
		t.Fatalf("recompute digest: %v", err)
	}
	second.Package.Digest = recomputed
	service = New(declaredSource(offer("web", second)), client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("second sync: %v", err)
	}
	secondSnapshot := SnapshotName("demo", "web", second.Package.Digest)
	for _, name := range []string{firstSnapshot, secondSnapshot} {
		if _, err := client.Resource(applicationDefinitions()).Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("snapshot %q missing after sync: %v", name, err)
		}
	}
	updatedOffer, _ := offers.Get(ctx, "demo", "web")
	if updatedOffer == nil || updatedOffer.SnapshotName != secondSnapshot || updatedOffer.Digest != second.Package.Digest {
		t.Fatalf("offer after update = %+v", updatedOffer)
	}

	// Withdrawing the entry unpublishes the offer but keeps every snapshot an
	// instance may still reference (KOSD-C-141).
	service = New(fixedDeclarations{[]extension.CatalogueSource{{ID: "demo"}}}, client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("withdraw sync: %v", err)
	}
	withdrawn, _ := offers.Get(ctx, "demo", "web")
	if withdrawn == nil || withdrawn.Published {
		t.Fatalf("offer after withdrawal = %+v, want unpublished", withdrawn)
	}
	for _, name := range []string{firstSnapshot, secondSnapshot} {
		if _, err := client.Resource(applicationDefinitions()).Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("withdrawal deleted snapshot %q: %v", name, err)
		}
	}
}

func TestSyncDefersWithdrawalWhileAConfirmationHoldsTheOffer(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	offers := newSnapshotOffers()
	first := definition(t, nil)
	service := New(declaredSource(offer("web", first)), client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	stored, _ := offers.Get(ctx, "demo", "web")
	stored.PendingKey = "confirmation-1"
	offers.items["demo/web"] = *stored

	service = New(fixedDeclarations{[]extension.CatalogueSource{{ID: "demo"}}}, client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("withdraw sync with pending confirmation: %v", err)
	}
	after, _ := offers.Get(ctx, "demo", "web")
	if !after.Published {
		t.Fatal("a held offer must stay published until the confirmation completes")
	}
}

// TestSyncDefersAPublishWhileAConfirmationHoldsTheOffer covers KOSD-C-141:
// while a confirmation has reserved the entry, the catalogue sync may not
// commit a new published state or ordinary definition; once the confirmation
// completes, the next sync advances the offer and keeps the previous snapshot.
func TestSyncDefersAPublishWhileAConfirmationHoldsTheOffer(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	store, err := identity.Open(ctx, identity.OpenOptions{Path: t.TempDir() + "/kos.db"})
	if err != nil {
		t.Fatalf("open the control-plane database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	offers := identity.OfferLedger{Store: store}
	receipts := identity.ReceiptLedger{Store: store}

	first := definition(t, nil)
	service := New(declaredSource(offer("web", first)), client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	stored, err := offers.Get(ctx, "demo", "web")
	if err != nil || stored == nil {
		t.Fatalf("read the offer: %+v (err %v)", stored, err)
	}
	reservation, err := receipts.ReserveClaim(ctx, change.ReceiptClaim{
		InstanceUID: "uid-1", Namespace: "default", Name: "web",
		ConfirmationID: "confirmation-1", Action: "upgrade",
		Account: "alice", SessionID: "session-1", ExpiresAt: time.Now().Add(5 * time.Minute),
		Offer: &change.OfferFacts{
			Source: stored.Source, Entry: stored.Entry, Digest: stored.Digest,
			SnapshotName: stored.SnapshotName, SnapshotUID: stored.SnapshotUID,
			OfferRevision: stored.OfferRevision,
		},
	})
	if err != nil {
		t.Fatalf("reserve the confirmation: %v", err)
	}
	storageKey := reservation.StorageKey

	second := definition(t, nil)
	second.Package.Version = "2.0.0"
	recomputed, err := app.DefinitionDigest(second)
	if err != nil {
		t.Fatalf("recompute digest: %v", err)
	}
	second.Package.Digest = recomputed
	service = New(declaredSource(offer("web", second)), client)
	service.Offers = offers
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("sync while held: %v", err)
	}
	held, _ := offers.Get(ctx, "demo", "web")
	if held.Digest != first.Package.Digest || held.Version != "1.0.0" || held.PendingKey != "confirmation-1" {
		t.Fatalf("offer while held = %+v, want the first version kept", held)
	}
	current, err := client.Resource(applicationDefinitions()).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the ordinary definition: %v", err)
	}
	if version, _, _ := unstructured.NestedString(current.Object, "spec", "package", "version"); version != "1.0.0" {
		t.Fatalf("ordinary definition version = %q, want 1.0.0 while the confirmation holds the entry", version)
	}

	if err := receipts.CompleteClaim(ctx, "uid-1", "confirmation-1", `{"accepted":true}`,
		storageKey, change.Visibility{Owner: "alice"}, time.Now()); err != nil {
		t.Fatalf("complete the confirmation: %v", err)
	}
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("sync after completion: %v", err)
	}
	advanced, _ := offers.Get(ctx, "demo", "web")
	if advanced.Digest != second.Package.Digest || advanced.Version != "2.0.0" || !advanced.Published || advanced.PendingKey != "" {
		t.Fatalf("offer after completion = %+v, want the second version published", advanced)
	}
	for _, name := range []string{
		SnapshotName("demo", "web", first.Package.Digest),
		SnapshotName("demo", "web", second.Package.Digest),
	} {
		if _, err := client.Resource(applicationDefinitions()).Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("snapshot %q missing after the deferred publish: %v", name, err)
		}
	}
}
