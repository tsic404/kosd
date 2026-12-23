package catalogue

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// catalogueCluster is the fake cluster the sync and upgrade path read.
func catalogueCluster(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationDefinitions(): "ApplicationDefinitionList",
		applications():           "ApplicationList",
	}, objects...)
}

// declaredSource returns a declaration set with one source.
func declaredSource(entries ...extension.CatalogueEntry) fixedDeclarations {
	for index := range entries {
		if entries[index].Display.Name == "" {
			entries[index].Display.Name = entries[index].ID
		}
	}
	return fixedDeclarations{[]extension.CatalogueSource{{ID: "demo", Entries: entries}}}
}

// TestSync__WritesOnlyInstallableDefinitionsAndLeavesARepeatedSyncAlone pins
// C-24's sync: an installable entry becomes a labelled definition, a broken one
// writes nothing, and a second pass over the same spec writes nothing.
// KOSD-TC-155.
func TestSync__WritesOnlyInstallableDefinitionsAndLeavesARepeatedSyncAlone(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	valid := definition(t, nil)
	declarations := declaredSource(offer("ok", valid), offer("tampered", tampered(t)))
	service := New(declarations, client)

	if err := service.Sync(ctx); err != nil {
		t.Fatalf("sync: %v", err)
	}
	stored, err := client.Resource(applicationDefinitions()).Get(ctx, "ok", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the synced definition: %v", err)
	}
	if stored.GetLabels()[SourceLabel] != "demo" || stored.GetLabels()[EntryLabel] != "ok" {
		t.Fatalf("labels = %v, want the source and entry the definition came from", stored.GetLabels())
	}
	spec, _, _ := unstructured.NestedString(stored.Object, "spec", "package", "digest")
	if spec != valid.Package.Digest {
		t.Fatalf("stored digest = %q, want %q", spec, valid.Package.Digest)
	}

	// The broken entry stays visible in the catalogue but writes no definition.
	if _, err := client.Resource(applicationDefinitions()).Get(ctx, "tampered", metav1.GetOptions{}); err == nil {
		t.Fatal("a package whose digest does not match was written as a definition")
	}

	// The second pass sees the same spec and must not write again.
	writes := 0
	client.PrependReactor("patch", "applicationdefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
		writes++
		return false, nil, nil
	})
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("repeat sync: %v", err)
	}
	if writes != 0 {
		t.Fatalf("repeat sync wrote %d definitions, want none", writes)
	}
}

// TestSync__ReconcilesAChangedDefinitionAndReportsAReadFailure pins the two
// edges of the sync: a changed spec is written, and a read failure stops the
// pass with the cluster's error rather than claiming success.
// KOSD-TC-155.
func TestSync__ReconcilesAChangedDefinitionAndReportsAReadFailure(t *testing.T) {
	ctx := context.Background()
	valid := definition(t, nil)
	client := catalogueCluster()
	createOnApply(client)
	// A definition written earlier carries an older version.
	previous := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "ApplicationDefinition",
		"metadata": map[string]any{"name": "ok", "labels": map[string]any{
			markers.ManagedBy: write.ManagedByValue,
		}},
		"spec": map[string]any{"package": map[string]any{"version": "0.9.0"}},
	}}
	if _, err := client.Resource(applicationDefinitions()).Create(ctx, previous, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the previous definition: %v", err)
	}
	service := New(declaredSource(offer("ok", valid)), client)
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("sync the changed definition: %v", err)
	}
	stored, err := client.Resource(applicationDefinitions()).Get(ctx, "ok", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the reconciled definition: %v", err)
	}
	version, _, _ := unstructured.NestedString(stored.Object, "spec", "package", "version")
	if version != "1.0.0" {
		t.Fatalf("version = %q, want the offered 1.0.0", version)
	}

	// An unreadable definition list is reported, not swallowed.
	broken := catalogueCluster()
	broken.PrependReactor("get", "applicationdefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if err := New(declaredSource(offer("ok", valid)), broken).Sync(ctx); err == nil {
		t.Fatal("a failed definition read was reported as a successful sync")
	}
}

// TestSync__WithoutAClientWritesNothing pins the domain's optional wiring: a
// host without a cluster client still answers the catalogue read model and its
// sync is a no-op.
// KOSD-TC-155.
func TestSync__WithoutAClientWritesNothing(t *testing.T) {
	if err := New(declaredSource(offer("ok", definition(t, nil))), nil).Sync(context.Background()); err != nil {
		t.Fatalf("a catalogue without a client = %v", err)
	}
}

// TestUpgrades__ReportAvailableAndMissingSourcePaths pins C-24's upgrade path:
// an application whose definition an active source still offers is Available,
// one whose source is gone is SourceMissing, and an application installed
// outside the catalogue reports no catalogue path at all.
// KOSD-TC-155.
func TestUpgrades__ReportAvailableAndMissingSourcePaths(t *testing.T) {
	ctx := context.Background()
	fromDemo := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "blog", "labels": map[string]any{SourceLabel: "demo"}},
	}}
	fromGone := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "notes", "labels": map[string]any{SourceLabel: "gone"}},
	}}
	outside := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "direct"},
	}}
	client := catalogueCluster(fromDemo, fromGone, outside,
		applicationObject("apps", "blog-app", "blog"),
		applicationObject("apps", "notes-app", "notes"),
		applicationObject("apps", "direct-app", "direct"),
		applicationObject("apps", "vanished", "vanished"),
	)
	service := New(declaredSource(offer("blog", definition(t, nil))), client)
	upgrades, failure := service.Upgrades(ctx)
	if failure != nil {
		t.Fatalf("read upgrades: %+v", failure)
	}
	states := map[string]string{}
	for _, upgrade := range upgrades {
		states[upgrade.Name] = upgrade.State
	}
	if states["blog-app"] != UpgradeAvailable {
		t.Fatalf("demo application state = %q, want Available", states["blog-app"])
	}
	if states["notes-app"] != UpgradeSourceMissing || states["vanished"] != UpgradeSourceMissing {
		t.Fatalf("states = %v, want a gone source and a missing definition to be SourceMissing", states)
	}
	if _, reported := states["direct-app"]; reported {
		t.Fatalf("a directly installed application reported a catalogue path: %v", states)
	}
}

// TestUpgrades__ReportAnUnreadableClusterAsUnavailable pins C-13: a failed
// definition or application read is a retryable cluster failure, never an empty
// upgrade list.
// KOSD-TC-155.
func TestUpgrades__ReportAnUnreadableClusterAsUnavailable(t *testing.T) {
	broken := catalogueCluster()
	broken.PrependReactor("list", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	upgrades, failure := New(declaredSource(), broken).Upgrades(context.Background())
	if failure == nil || failure.Code != controlplane.CodeInternal || !failure.Retryable {
		t.Fatalf("unreadable cluster = %+v %+v, want a retryable internal failure", upgrades, failure)
	}
}

// TestDefinitionObject__CarriesTheSourceEntryLabelsAndOfferedSpec pins what the
// sync writes: the definition identity is the entry id and its spec is the
// offered definition, unchanged.
// KOSD-TC-155.
func TestDefinitionObject__CarriesTheSourceEntryLabelsAndOfferedSpec(t *testing.T) {
	valid := definition(t, []v1beta1.CapabilityRequirement{{Name: "storage.volume", Version: "v1"}})
	object := definitionObject(Entry{Source: "demo", ID: "blog", Definition: "blog"}, offer("blog", valid))
	if object.GetName() != "blog" {
		t.Fatalf("name = %q, want the definition identity", object.GetName())
	}
	labels := object.GetLabels()
	if labels[SourceLabel] != "demo" || labels[EntryLabel] != "blog" {
		t.Fatalf("labels = %v, want source and entry", labels)
	}
	var stored v1beta1.ApplicationDefinitionSpec
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		object.Object["spec"].(map[string]any), &stored); err != nil {
		t.Fatalf("decode the spec: %v", err)
	}
	if stored.Package.Digest != valid.Package.Digest || len(stored.Requires) != 1 ||
		stored.Requires[0].Name != "storage.volume" {
		t.Fatalf("spec = %+v, want the offered definition", stored)
	}

	same := definitionObject(Entry{Source: "demo", ID: "blog", Definition: "blog"}, offer("blog", valid))
	if !sameSpec(same, object) {
		t.Fatal("an identical spec was reported as changed")
	}
	drifted := definitionObject(Entry{Source: "demo", ID: "blog", Definition: "blog"}, offer("blog", tampered(t)))
	if sameSpec(drifted, object) {
		t.Fatal("a different spec was reported as unchanged")
	}
}

// TestCatalogueAPI__RefusesARequestWithoutASession pins C-63 at the catalogue
// surface: both routes answer an unauthenticated request with the stable code
// rather than an empty list.
// KOSD-TC-155.
func TestCatalogueAPI__RefusesARequestWithoutASession(t *testing.T) {
	api := NewAPI(New(declaredSource(), nil))
	handler := api.Handler()
	for _, path := range []string{"/api/v1/catalogue/entries", "/api/v1/catalogue/upgrades"} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != http.StatusUnauthorized && recorder.Code != http.StatusForbidden {
			t.Fatalf("%s without a session = %d, want an authentication refusal", path, recorder.Code)
		}
	}
}

// applicationObject builds one installed application and its definitionRef.
func applicationObject(namespace, name, definition string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"definitionRef": definition},
	}}
}

// createOnApply makes the fake cluster store an applied definition, which a
// real API server does and the fake's patch action alone does not.
func createOnApply(client *dynamicfake.FakeDynamicClient) {
	client.PrependReactor("patch", applicationDefinitions().Resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		patch := action.(k8stesting.PatchAction)
		var object map[string]any
		if err := json.Unmarshal(patch.GetPatch(), &object); err != nil {
			return true, nil, err
		}
		name := patch.GetName()
		if name == "" {
			name, _, _ = unstructured.NestedString(object, "metadata", "name")
		}
		stored := &unstructured.Unstructured{Object: object}
		stored.SetName(name)
		namespace := patch.GetNamespace()
		if _, err := client.Tracker().Get(applicationDefinitions(), namespace, name); apierrors.IsNotFound(err) {
			if err := client.Tracker().Create(applicationDefinitions(), stored, namespace); err != nil {
				return true, nil, err
			}
		} else if err := client.Tracker().Update(applicationDefinitions(), stored, namespace); err != nil {
			return true, nil, err
		}
		return true, stored, nil
	})
}

// TestSync__PublishesTheVolumeNamesADefinitionDeclares covers KOSD-TC-223's
// import boundary: the volume names a catalogue entry declares survive the sync
// that writes the definition, so an install reads them back from the cluster
// (KOSD-C-32).
func TestSync__PublishesTheVolumeNamesADefinitionDeclares(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	spec := definition(t, nil)
	spec.Volumes = []string{"data", "logs"}
	digest, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest the definition: %v", err)
	}
	spec.Package.Digest = digest
	service := New(declaredSource(offer("volumed", spec)), client)
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("sync: %v", err)
	}
	stored, err := client.Resource(applicationDefinitions()).Get(ctx, "volumed", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the synced definition: %v", err)
	}
	got, _, err := unstructured.NestedStringSlice(stored.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the published volume names: %v", err)
	}
	if len(got) != 2 || got[0] != "data" || got[1] != "logs" {
		t.Fatalf("published volumes = %v, want [data logs]", got)
	}
}

// TestSync__BackfillsLabelsAndPreservesALegacyDefinitionBeforeUpdating covers
// KOSD-C-141 / KOSD-TC-241: a legacy definition without attribution labels
// gains them even when its spec is unchanged, so its instances resolve a
// catalogue baseline; a later version keeps the old digest as a snapshot.
func TestSync__BackfillsLabelsAndPreservesALegacyDefinitionBeforeUpdating(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	first := definition(t, nil)
	legacy := definitionObject(Entry{Source: "demo", ID: "web", Definition: "web"}, offer("web", first))
	legacy.SetLabels(map[string]string{markers.ManagedBy: write.ManagedByValue})
	if _, err := client.Resource(applicationDefinitions()).Create(ctx, legacy, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the legacy definition: %v", err)
	}

	service := New(declaredSource(offer("web", first)), client)
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("backfill sync: %v", err)
	}
	stored, err := client.Resource(applicationDefinitions()).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the backfilled definition: %v", err)
	}
	if stored.GetLabels()[SourceLabel] != "demo" || stored.GetLabels()[EntryLabel] != "web" {
		t.Fatalf("labels after backfill = %v, want demo/web", stored.GetLabels())
	}

	second := definition(t, nil)
	second.Package.Version = "2.0.0"
	digest, err := app.DefinitionDigest(second)
	if err != nil {
		t.Fatalf("digest the updated definition: %v", err)
	}
	second.Package.Digest = digest
	service = New(declaredSource(offer("web", second)), client)
	if err := service.Sync(ctx); err != nil {
		t.Fatalf("update sync: %v", err)
	}
	snapshotName := SnapshotName("demo", "web", first.Package.Digest)
	snapshot, err := client.Resource(applicationDefinitions()).Get(ctx, snapshotName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the previous digest snapshot %q is missing: %v", snapshotName, err)
	}
	version, _, _ := unstructured.NestedString(snapshot.Object, "spec", "package", "version")
	if version != "1.0.0" || snapshot.GetLabels()[SourceLabel] != "demo" ||
		snapshot.GetLabels()[EntryLabel] != "web" {
		t.Fatalf("snapshot = %q labels=%v, want the preserved 1.0.0 demo/web version",
			version, snapshot.GetLabels())
	}
	current, err := client.Resource(applicationDefinitions()).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the updated definition: %v", err)
	}
	if currentVersion, _, _ := unstructured.NestedString(current.Object, "spec", "package", "version"); currentVersion != "2.0.0" {
		t.Fatalf("ordinary definition version = %q, want 2.0.0", currentVersion)
	}
}

// TestSync__RefusesToReuseADefinitionNameOwnedByAnotherSource covers
// KOSD-C-141: the catalogue sync reports a definition conflict instead of
// overwriting a definition another source or entry already owns, and the
// candidate is not published as selectable (KOSD-TC-241).
func TestSync__RefusesToReuseADefinitionNameOwnedByAnotherSource(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)
	spec := definition(t, nil)
	occupied := definitionObject(Entry{Source: "other", ID: "web", Definition: "web"}, offer("web", spec))
	if _, err := client.Resource(applicationDefinitions()).Create(ctx, occupied, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the occupied definition: %v", err)
	}
	service := New(declaredSource(offer("web", spec)), client)
	offers := newSnapshotOffers()
	service.Offers = offers
	err := service.Sync(ctx)
	if err == nil || !strings.Contains(err.Error(), "occupied") {
		t.Fatalf("sync over an occupied definition = %v, want a conflict", err)
	}
	if published, _ := offers.Get(ctx, "demo", "web"); published != nil {
		t.Fatalf("offer after definition conflict = %+v, want nothing published", published)
	}
	stored, err := client.Resource(applicationDefinitions()).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the occupied definition: %v", err)
	}
	if stored.GetLabels()[SourceLabel] != "other" || stored.GetLabels()[EntryLabel] != "web" {
		t.Fatalf("labels after conflict = %v, want the original other/web", stored.GetLabels())
	}
}

// TestSync__DoesNotPublishWhenPreservingThePreviousSnapshotFails covers
// KOSD-C-141 / KOSD-TC-241: the previous applied digest is preserved as its
// snapshot before the candidate offer becomes selectable. When that snapshot
// cannot be written, the sync fails without publishing the candidate or
// rewriting the ordinary definition.
func TestSync__DoesNotPublishWhenPreservingThePreviousSnapshotFails(t *testing.T) {
	ctx := context.Background()
	client := catalogueCluster()
	createOnApply(client)

	first := definition(t, nil)
	stored := definitionObject(Entry{Source: "demo", ID: "web", Definition: "web"}, offer("web", first))
	if _, err := client.Resource(applicationDefinitions()).Create(ctx, stored, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the ordinary definition: %v", err)
	}
	// The snapshot name of the previous digest is already owned by another
	// source, so preserving the previous version must fail.
	occupied := definitionObject(Entry{Source: "other", ID: "web", Definition: "web"}, offer("web", first))
	occupied.SetName(SnapshotName("demo", "web", first.Package.Digest))
	if _, err := client.Resource(applicationDefinitions()).Create(ctx, occupied, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the occupied previous snapshot: %v", err)
	}

	second := definition(t, nil)
	second.Package.Version = "2.0.0"
	digest, err := app.DefinitionDigest(second)
	if err != nil {
		t.Fatalf("digest the updated definition: %v", err)
	}
	second.Package.Digest = digest
	offers := newSnapshotOffers()
	service := New(declaredSource(offer("web", second)), client)
	service.Offers = offers
	if err := service.Sync(ctx); err == nil || !strings.Contains(err.Error(), "occupied") {
		t.Fatalf("sync with an occupied previous snapshot = %v, want a snapshot conflict", err)
	}
	if published, _ := offers.Get(ctx, "demo", "web"); published != nil {
		t.Fatalf("offer after snapshot preservation failure = %+v, want nothing published", published)
	}
	current, err := client.Resource(applicationDefinitions()).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the ordinary definition: %v", err)
	}
	if version, _, _ := unstructured.NestedString(current.Object, "spec", "package", "version"); version != "1.0.0" {
		t.Fatalf("ordinary definition version = %q, want the previous 1.0.0 kept", version)
	}
}
