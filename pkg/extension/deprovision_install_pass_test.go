package extension

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// verifiedStatus records the status one installed component carries, so the
// gate reads the same facts a served package left behind.
func verifiedStatus() map[string]any {
	return map[string]any{
		"phase":  PhaseReady,
		"health": map[string]any{"state": "Healthy"},
		"conditions": []any{map[string]any{
			"type":               ConditionPackageVerified,
			"status":             "True",
			"reason":             ReasonVerified,
			"message":            "package verified",
			"lastTransitionTime": "2026-01-02T00:00:00Z",
			"observedGeneration": int64(1),
		}},
	}
}

// deletionBlocked reports whether one component still carries the gate
// finalizer, read from the fake cluster.
func deletionBlocked(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) bool {
	t.Helper()
	return hasFinalizer(gateStoredComponent(t, client, name), ComponentFinalizer)
}

// KOSD-TC-111 / KOSD-C-102: a component that never verified a package reaches
// the release's terminal state through the install pass, not by a direct call:
// the accepted action removes the finalizer and leaves the empty manifest.
func TestInstall__an_accepted_release_removes_the_finalizer_of_a_never_installed_component(t *testing.T) {
	t.Parallel()

	const uid = "uid-probe"
	artifacts := MemoryArtifacts{}
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("probe", uid, "test://missing", "", true, ComponentFinalizer),
		gateReleaseRecord(t, uid),
	)
	resources := gateResources()
	manifestAtRelease := manifestBeforeFinalizer(t, client, uid)
	publishedBeforeFinalizer := false
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: &gateReferenceGate{},
		Publish: func(*Registry) {
			publishedBeforeFinalizer = hasFinalizer(gateStoredComponent(t, client, "probe"), ComponentFinalizer)
		},
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if deletionBlocked(t, client, "probe") {
		t.Fatal("the accepted release did not remove the finalizer")
	}
	if !publishedBeforeFinalizer {
		t.Fatal("the projection was published only after the finalizer came off")
	}
	if !*manifestAtRelease {
		t.Fatal("the finalizer came off before the abandonment manifest existed")
	}
	manifest, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the abandonment manifest: %v", err)
	}
	encoded, _, _ := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	residuals, err := DecodeResiduals(encoded)
	if err != nil || len(residuals) != 0 {
		t.Fatalf("manifest entries = %+v (err %v), want an empty readable record", residuals, err)
	}
	if immutable, _, _ := unstructured.NestedBool(manifest.Object, "immutable"); !immutable {
		t.Fatal("the abandonment manifest is not immutable")
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the release record survived the pass (err %v)", err)
	}
}

// KOSD-TC-111 / KOSD-C-29: a package that comes back lets the next pass finish
// the uninstall on its own, without any release action.
func TestInstall__a_restored_package_releases_the_deleting_component(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	content, digest, err := Pack(Declaration{Identifier: "example.probe", Version: "1.0.0", APIGroup: "probe.example.test"}, nil)
	if err != nil {
		t.Fatalf("pack the probe package: %v", err)
	}
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("probe", "uid-probe", "test://probe", digest, true, ComponentFinalizer),
	)
	resources := gateResources()
	installer := &Installer{
		Dynamic:   client,
		Resources: resources,
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: resources},
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the first pass failed: %v", err)
	}
	if !deletionBlocked(t, client, "probe") {
		t.Fatal("the deletion was not held while the package was missing")
	}
	condition := gateCondition(gateConditions(t, client, "probe"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonDeclarationUnreadable {
		t.Fatalf("blocked condition = %+v, want the unreadable declaration named", condition)
	}

	artifacts["test://probe"] = content
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass after the package came back failed: %v", err)
	}
	if deletionBlocked(t, client, "probe") {
		t.Fatal("the restored package did not clear the finalizer")
	}
}

// KOSD-TC-111 / KOSD-C-28: a live dependent whose own package is unreadable
// still holds the target's deletion through the inventory it registered, and a
// component unrelated to both is still written in the same pass.
func TestInstall__an_unreadable_dependent_keeps_the_target_installed(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	baseDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	otherContent, otherDigest, err := Pack(Declaration{Identifier: "example.other", Version: "1.0.0", APIGroup: "other.example.test"}, nil)
	if err != nil {
		t.Fatalf("pack the unrelated package: %v", err)
	}
	artifacts["test://other"] = otherContent
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("dep", "uid-dep", "test://dep", "", false),
		gateComponent("other", "uid-other", "test://other", otherDigest, false),
		gateInventory(t, "uid-dep", Registered{
			Identifier:    "example.dep",
			Dependencies:  Dependencies{Components: []ComponentRequirement{{Identifier: "example.base", Versions: ">=1.0"}}},
			EdgesRecorded: true,
		}),
	)
	installProviderCreateReactor(client)
	resources := gateResources()
	installer := &Installer{
		Dynamic:   client,
		Resources: resources,
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: resources},
	}
	installation, err := installer.Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("the target was released although the live dependent still names it")
	}
	if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the target's declaration left the projection while its deletion was blocked")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonDeprovisionBlocked || !strings.Contains(condition.Message, "dep") {
		t.Fatalf("blocked condition = %+v, want the dependent named", condition)
	}
	if phase := componentPhase(t, client, "other"); phase != PhaseInstalled {
		t.Fatalf("the unrelated component's phase = %q, want %q; the unreadable dependent starved it", phase, PhaseInstalled)
	}
}

// KOSD-TC-111 / KOSD-C-102: a component whose status recorded a served package
// but that left no inventory keeps its deletion closed even after the pass
// rewrote the status, because its data cannot be attributed.
func TestInstall__a_missing_installation_record_keeps_the_release_blocked(t *testing.T) {
	t.Parallel()

	const uid = "uid-installed"
	artifacts := MemoryArtifacts{}
	installed := gateComponent("installed", uid, "test://missing", "", true, ComponentFinalizer)
	installed.Object["status"] = verifiedStatus()
	client, _ := newDeprovisionGate(t, artifacts,
		installed,
		gateReleaseRecord(t, uid),
	)
	resources := gateResources()
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: &gateReferenceGate{},
		Publish:    func(*Registry) {},
	}
	for pass := 1; pass <= 2; pass++ {
		if _, err := installer.Install(context.Background()); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if !deletionBlocked(t, client, "installed") {
			t.Fatalf("pass %d released an installation whose record is missing", pass)
		}
		condition := gateCondition(gateConditions(t, client, "installed"), ConditionDeprovisionBlocked)
		if condition == nil || condition.Reason != ReasonInstallationRecordMissing {
			t.Fatalf("pass %d blocked condition = %+v, want %s", pass, condition, ReasonInstallationRecordMissing)
		}
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a manifest was written for an unattributable release (err %v)", err)
	}
}

// classPackage packs one declaration contributing an object class and returns
// its digest.
func classPackage(t *testing.T, artifacts MemoryArtifacts, reference, identifier, group, kind string) string {
	t.Helper()
	content, digest, err := Pack(Declaration{
		Identifier: identifier, Version: "1.0.0", APIGroup: group,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: group, Kind: kind, Resource: strings.ToLower(kind) + "s",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack %s: %v", reference, err)
	}
	artifacts[reference] = content
	return digest
}

// capabilityPackage packs one declaration contributing a capability.
func capabilityPackage(t *testing.T, artifacts MemoryArtifacts, reference, identifier, capability string) string {
	t.Helper()
	content, digest, err := Pack(Declaration{
		Identifier: identifier, Version: "1.0.0", APIGroup: identifier + ".example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack %s: %v", reference, err)
	}
	artifacts[reference] = content
	return digest
}

// installOver builds the production entry point over a prepared fake cluster.
func installOver(client *dynamicfake.FakeDynamicClient, artifacts MemoryArtifacts) *Installer {
	installProviderCreateReactor(client)
	resources := gateResources()
	return &Installer{
		Dynamic:   client,
		Resources: resources,
		Artifacts: artifacts,
		Status:    &write.Writer{Dynamic: client, Resources: resources},
	}
}

// KOSD-TC-111 / KOSD-C-102: an installation the kernel cannot record never
// reaches service, so "no inventory" cannot coexist with a served component;
// the next pass records it and serves it.
func TestInstall__an_unrecorded_installation_stays_out_of_service(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	digest := classPackage(t, artifacts, "test://widgets", "example.widgets", gateBaseGroup, "Widget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("widgets", "uid-widgets", "test://widgets", digest, false),
	)
	failing := true
	client.PrependReactor("patch", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !failing {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &applied.Object); err != nil {
			return false, nil, nil
		}
		if applied.GetName() != ContributionName("uid-widgets") {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected inventory failure"))
	})
	installer := installOver(client, artifacts)
	installation, err := installer.Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if phase := componentPhase(t, client, "widgets"); phase != PhaseUnavailable {
		t.Fatalf("phase = %q, want %q while the installation cannot be recorded", phase, PhaseUnavailable)
	}
	condition := gateCondition(gateConditions(t, client, "widgets"), ConditionPackageVerified)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonInstallationUnrecorded {
		t.Fatalf("PackageVerified = %+v, want False/%s", condition, ReasonInstallationUnrecorded)
	}
	if installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the class was served although the installation was never recorded")
	}

	failing = false
	installation, err = installer.Install(context.Background())
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the class stayed unserved after the record was written")
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ContributionName("uid-widgets"), metav1.GetOptions{}); err != nil {
		t.Fatalf("the installation record is missing after a served pass: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-28: an inventory written before edges were recorded
// cannot answer them, so it holds the target's deletion instead of counting as
// "no edge"; restoring the dependent's package lets the round finish.
func TestInstall__an_old_inventory_without_edges_holds_the_target(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	baseDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("dep", "uid-dep", "test://dep", "", false),
		gateInventory(t, "uid-dep", Registered{Identifier: "example.dep"}),
	)
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("the target was released although the dependent's edges are unknown")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || !strings.Contains(condition.Message, "dep") {
		t.Fatalf("blocked condition = %+v, want the unresolved dependent named", condition)
	}

	// The package comes back without a dependency: the declaration is verified
	// again, the record is rewritten with its edges, and the deletion finishes.
	depDigest := classPackage(t, artifacts, "test://dep", "example.dep", gateReferrerGroup, "Gadget")
	object := gateStoredComponent(t, client, "dep")
	if err := unstructured.SetNestedField(object.Object, depDigest, "spec", "package", "digest"); err != nil {
		t.Fatalf("set the restored digest: %v", err)
	}
	if _, err := client.Resource(installComponentResource).Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update dep: %v", err)
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("pass after the package came back: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("the readable declaration did not release the target")
	}
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, "uid-dep")
	if err != nil || !found {
		t.Fatalf("read the rewritten record: found %v err %v", found, err)
	}
	if !registered.EdgesRecorded || !registered.Served {
		t.Fatalf("rewritten record = %+v, want the edges and the served fact", registered)
	}
}

// KOSD-TC-111 / KOSD-C-28: an inventory that recorded an empty edge set is a
// known answer, so it does not hold the target.
func TestInstall__a_recorded_empty_edge_set_releases_the_target(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	baseDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("dep", "uid-dep", "test://dep", "", false),
		gateInventory(t, "uid-dep", Registered{Identifier: "example.dep", EdgesRecorded: true}),
	)
	if _, err := installOver(client, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("a recorded empty edge set still held the target")
	}
}

// KOSD-TC-111 / KOSD-C-28: a capability in an unreadable component's inventory
// is not a substitute in service; the target that serves it stays installed
// until a serving component provides it.
func TestInstall__a_historical_capability_does_not_release_the_target(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	baseDigest := capabilityPackage(t, artifacts, "test://base", "example.base", capability)
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateComponent("other", "uid-other", "test://other", "", false),
		gateInventory(t, "uid-other", Registered{
			Identifier: "example.other",
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("a historical capability in an inventory released the only serving provider")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || !strings.Contains(condition.Message, "consumer") {
		t.Fatalf("blocked condition = %+v, want the capability dependent named", condition)
	}

	// A component that actually serves the baseline capability releases the edge.
	otherDigest := capabilityPackage(t, artifacts, "test://other", "example.other", capability)
	object := gateStoredComponent(t, client, "other")
	if err := unstructured.SetNestedField(object.Object, otherDigest, "spec", "package", "digest"); err != nil {
		t.Fatalf("repoint other: %v", err)
	}
	if _, err := client.Resource(installComponentResource).Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update other: %v", err)
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("pass with a serving substitute: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("a serving substitute did not release the capability edge")
	}
}

// KOSD-TC-111 / KOSD-C-102: an unknown peer holds the target's deletion while
// its own registered contributions stay in service and no manifest is written.
func TestInstall__an_unknown_peer_keeps_the_target_contributions_served(t *testing.T) {
	t.Parallel()

	const uid = "uid-held"
	artifacts := MemoryArtifacts{}
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("held", uid, "test://held", "", true, ComponentFinalizer),
		gateComponent("peer", "uid-peer", "test://peer", "", false),
		gateInventory(t, uid, Registered{
			Identifier: "example.held",
			Contributions: Contributions{ObjectClasses: []ObjectClass{{
				Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
				Versions: []string{"v1"}, Namespaced: true,
			}}},
			EdgesRecorded: true,
		}),
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "held") {
		t.Fatal("the target lost its finalizer although a peer's edges are unknown")
	}
	condition := gateCondition(gateConditions(t, client, "held"), ConditionDeprovisionBlocked)
	if condition == nil || !strings.Contains(condition.Message, "peer") {
		t.Fatalf("blocked condition = %+v, want the unknown peer named", condition)
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the target's registered contribution left the projection while it was held")
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a manifest was written for a held deletion (err %v)", err)
	}
}

// KOSD-TC-111 / KOSD-C-28: a compatible package keeps reporting
// FrameworkCompatible=True, and an incompatible one reports False.
func TestInstall__a_compatible_package_keeps_the_framework_condition(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	compatible, compatibleDigest, err := Pack(Declaration{
		Identifier: "example.compatible", Version: "1.0.0", APIGroup: "compatible.example.test",
		FrameworkVersion: ">=1.0 <2.0",
	}, nil)
	if err != nil {
		t.Fatalf("pack the compatible declaration: %v", err)
	}
	artifacts["test://compatible"] = compatible
	incompatible, incompatibleDigest, err := Pack(Declaration{
		Identifier: "example.incompatible", Version: "1.0.0", APIGroup: "incompatible.example.test",
		FrameworkVersion: ">=2.0",
	}, nil)
	if err != nil {
		t.Fatalf("pack the incompatible declaration: %v", err)
	}
	artifacts["test://incompatible"] = incompatible
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("compatible", "uid-compatible", "test://compatible", compatibleDigest, false),
		gateComponent("incompatible", "uid-incompatible", "test://incompatible", incompatibleDigest, false),
	)
	if _, err := installOver(client, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if condition := gateCondition(gateConditions(t, client, "compatible"), ConditionFrameworkCompatible); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("compatible FrameworkCompatible = %+v, want True", condition)
	}
	if condition := gateCondition(gateConditions(t, client, "incompatible"), ConditionFrameworkCompatible); condition == nil || condition.Status != metav1.ConditionFalse {
		t.Fatalf("incompatible FrameworkCompatible = %+v, want False", condition)
	}
}

// gatePreRegistration stores only what the pass recorded before serving, so a
// case can show that a pre-registration is not a served fact.
func gatePreRegistration(t *testing.T, uid string, registered Registered) *unstructured.Unstructured {
	t.Helper()
	registered.Served = false
	registered.ServedKnown = true
	encoded, err := json.Marshal(registered)
	if err != nil {
		t.Fatalf("encode the pre-registration: %v", err)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ContributionName(types.UID(uid)),
			"namespace": api.SystemNamespace,
			"labels":    map[string]any{ContributionLabel: uid, markers.ManagedBy: write.ManagedByValue},
		},
		"data": map[string]any{ContributionKey: string(encoded)},
	}}
}

// KOSD-TC-111 / KOSD-C-102: an installation that predates the recording epoch
// has no provable history, so a missing record keeps the release closed instead
// of writing a manifest that may omit its data.
func TestInstall__a_pre_epoch_installation_keeps_the_release_closed(t *testing.T) {
	t.Parallel()

	const uid = "uid-old"
	artifacts := MemoryArtifacts{}
	old := gateComponent("old", uid, "test://missing", "", true, ComponentFinalizer)
	old.Object["metadata"].(map[string]any)["creationTimestamp"] = "2025-12-01T00:00:00Z"
	client, _ := newDeprovisionGate(t, artifacts, old, gateReleaseRecord(t, uid))
	if _, err := installOver(client, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "old") {
		t.Fatal("a pre-epoch installation without a record was released")
	}
	condition := gateCondition(gateConditions(t, client, "old"), ConditionDeprovisionBlocked)
	// The component predates the boundary, so the reason is the boundary's, and
	// a later round re-reads it instead of keeping the first verdict.
	if condition == nil || condition.Reason != ReasonInstallationHistoryUnknown {
		t.Fatalf("blocked condition = %+v, want %s", condition, ReasonInstallationHistoryUnknown)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a manifest was written for an installation with unknown history (err %v)", err)
	}
}

// KOSD-TC-111 / KOSD-C-28: a readable substitute whose installation record
// cannot be written is not serving, so it does not release the only online
// provider; once it serves, the capability edge clears.
func TestInstall__a_failed_substitute_record_holds_the_provider(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	baseDigest := capabilityPackage(t, artifacts, "test://base", "example.base", capability)
	substituteDigest := capabilityPackage(t, artifacts, "test://substitute", "example.substitute", capability)
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true,
		}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("substitute", "uid-substitute", "test://substitute", substituteDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
	)
	failing := true
	client.PrependReactor("patch", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !failing {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &applied.Object); err != nil {
			return false, nil, nil
		}
		if applied.GetName() != ContributionName("uid-substitute") {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected substitute record failure"))
	})
	installer := installOver(client, artifacts)
	installation, err := installer.Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("a substitute that could not record its installation released the only provider")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || !strings.Contains(condition.Message, "consumer") {
		t.Fatalf("blocked condition = %+v, want the capability dependent named", condition)
	}
	if phase := componentPhase(t, client, "consumer"); phase != PhaseReady {
		t.Fatalf("consumer phase = %q, want %q while the provider is still in service", phase, PhaseReady)
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the consumer's contribution left the projection while its provider served")
	}

	failing = false
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("pass with a serving substitute: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("a serving substitute did not release the capability edge")
	}
}

// KOSD-TC-111 / KOSD-C-102: a pre-registration never restores contributions
// that were rejected before serving; only served facts may be kept in service.
func TestInstall__a_pre_registration_is_not_restored_in_service(t *testing.T) {
	t.Parallel()

	const uid = "uid-rejected"
	artifacts := MemoryArtifacts{}
	// The declaration targets a framework this kernel does not serve, so it was
	// never approved; it still declares a class and a capability.
	content, digest, err := Pack(Declaration{
		Identifier: "example.rejected", Version: "1.0.0", APIGroup: gateReferrerGroup,
		FrameworkVersion: ">=2.0",
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true,
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{
				Name: "example.rejected/api", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}},
		},
	}, nil)
	if err != nil {
		t.Fatalf("pack the rejected declaration: %v", err)
	}
	artifacts["test://rejected"] = content
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("rejected", uid, "test://rejected", digest, false),
	)
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if phase := componentPhase(t, client, "rejected"); phase != PhaseIncompatible {
		t.Fatalf("phase = %q, want %q before the package is lost", phase, PhaseIncompatible)
	}

	// The package is lost and the component is deleted with an accepted release.
	delete(artifacts, "test://rejected")
	client, _ = newDeprovisionGate(t, artifacts,
		gateComponent("rejected", uid, "test://rejected", digest, true, ComponentFinalizer),
		gatePreRegistration(t, uid, Registered{
			Identifier: "example.rejected",
			Contributions: Contributions{
				ObjectClasses: []ObjectClass{{
					Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true,
				}},
				Capabilities: CapabilityContributions{Items: []Capability{{
					Name: "example.rejected/api", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
				}}},
			},
			EdgesRecorded: true,
		}),
		gateReleaseRecord(t, uid),
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass after the package was lost: %v", err)
	}
	if installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("a pre-registration restored a contribution that never served")
	}
	if _, found := installation.Registry().Capability("example.rejected/api", "v1"); found {
		t.Fatal("a pre-registration restored a capability that never served")
	}
}

// KOSD-TC-111 / KOSD-C-28: an unknown peer holds a readable target's deletion
// without replacing its declaration, so a versioned dependent stays served.
func TestInstall__an_unknown_peer_keeps_a_readable_target_and_its_dependent(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	baseDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.base", Versions: ">=1.0"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true,
		}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateComponent("peer", "uid-peer", "test://peer", "", false),
		gateInventory(t, "uid-base", Registered{
			Identifier: "example.base",
			Contributions: Contributions{ObjectClasses: []ObjectClass{{
				Group: gateBaseGroup, Kind: "Widget", Resource: "widgets", Versions: []string{"v1"}, Namespaced: true,
			}}},
		}),
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("the readable target lost its finalizer although a peer's edges are unknown")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || !strings.Contains(condition.Message, "peer") {
		t.Fatalf("blocked condition = %+v, want the unknown peer named", condition)
	}
	if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the readable target's contribution left the projection")
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the dependent lost its contribution while the target stayed installed")
	}
	if phase := componentPhase(t, client, "consumer"); phase != PhaseReady {
		t.Fatalf("consumer phase = %q, want %q with the target's versioned declaration in service", phase, PhaseReady)
	}
}
