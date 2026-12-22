package extension

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// gateBaselineInventory stores an inventory in the shape written before any
// served fact existed: neither the served nor the edges field is present.
func gateBaselineInventory(t *testing.T, uid string, registered Registered) *unstructured.Unstructured {
	t.Helper()
	registered.Served = false
	registered.ServedKnown = false
	registered.EdgesRecorded = false
	encoded, err := json.Marshal(registered)
	if err != nil {
		t.Fatalf("encode the baseline inventory: %v", err)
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

// servedRecordFailingReactor fails only the inventory write that carries the
// served fact, so a case can model one failed write while the pre-registration
// of the same component still succeeds.
func servedRecordFailingReactor(client *dynamicfake.FakeDynamicClient, uid types.UID, failing *bool) {
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !*failing {
			return false, nil, nil
		}
		applied := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &applied.Object); err != nil {
			return false, nil, nil
		}
		// The inventory travels as a JSON document inside the ConfigMap data, so
		// the served fact is found in the decoded value.
		encoded, _, _ := unstructured.NestedString(applied.Object, "data", ContributionKey)
		if applied.GetName() != ContributionName(uid) || !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected served record failure"))
	})
}

// setInstallationEpoch rewrites the recorded boundary, so a case can model a
// cluster whose epoch record is unreadable.
func setInstallationEpoch(t *testing.T, client *dynamicfake.FakeDynamicClient, value string) {
	t.Helper()
	resource := client.Resource(configMapResource).Namespace(api.SystemNamespace)
	object, err := resource.Get(context.Background(), installationEpochName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the installation epoch: %v", err)
	}
	if err := unstructured.SetNestedField(object.Object, value, "data", installationEpochKey); err != nil {
		t.Fatalf("set the installation epoch: %v", err)
	}
	if _, err := resource.Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update the installation epoch: %v", err)
	}
}

// rewriteInventory rewrites one component's record through the production
// writer, so a case can show what a later pass reads back.
func rewriteInventory(t *testing.T, client *dynamicfake.FakeDynamicClient, uid types.UID, change func(*Registered)) {
	t.Helper()
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, uid)
	if err != nil || !found {
		t.Fatalf("read the inventory of %s: found %v err %v", uid, found, err)
	}
	change(&registered)
	resources := gateResources()
	if err := writeRegistered(context.Background(), &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, uid, registered); err != nil {
		t.Fatalf("rewrite the inventory of %s: %v", uid, err)
	}
}

// releaseInstaller builds the production entry point with the reference gate
// and projection an accepted release needs.
func releaseInstaller(client *dynamicfake.FakeDynamicClient, artifacts MemoryArtifacts) *Installer {
	installer := installOver(client, artifacts)
	installer.References = &gateReferenceGate{}
	installer.Publish = func(*Registry) {}
	return installer
}

// residualManifest reads the abandonment manifest one component left and
// reports whether the object exists at all: an absent manifest is not an empty
// one, and a release that wrote nothing did not reach its terminal state.
func residualManifest(t *testing.T, client *dynamicfake.FakeDynamicClient, uid types.UID) ([]Residual, bool) {
	t.Helper()
	manifest, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read the abandonment manifest of %s: %v", uid, err)
	}
	encoded, _, _ := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	residuals, err := DecodeResiduals(encoded)
	if err != nil {
		t.Fatalf("decode the abandonment manifest of %s: %v", uid, err)
	}
	return residuals, true
}

// manifestBeforeFinalizer watches the update that removes the component
// finalizer and reports whether the abandonment manifest existed at that
// moment, so a release proves it wrote the record before it let the object go.
func manifestBeforeFinalizer(t *testing.T, client *dynamicfake.FakeDynamicClient, uid types.UID) *bool {
	t.Helper()
	seen := false
	client.PrependReactor("update", installComponentResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		update, ok := action.(clienttesting.UpdateAction)
		if !ok {
			return false, nil, nil
		}
		object, ok := update.GetObject().(*unstructured.Unstructured)
		if !ok || hasFinalizer(object, ComponentFinalizer) {
			return false, nil, nil
		}
		// The tracker answers without re-entering the client from inside its own
		// reactor, which would deadlock the fake's request path.
		_, err := client.Tracker().Get(configMapResource, api.SystemNamespace, ResidualName(uid))
		seen = err == nil
		return false, nil, nil
	})
	return &seen
}

// KOSD-TC-111 / KOSD-C-102: a substitute whose served record cannot be written
// is not published, so the deletion it was meant to release stays closed; the
// next pass that records it releases the target.
func TestInstall__a_failed_served_record_does_not_release_the_target(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	baseDigest := capabilityPackage(t, artifacts, "test://base", "example.base", capability)
	altDigest := capabilityPackage(t, artifacts, "test://alt", "example.alt", capability)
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
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
	)
	failing := true
	servedRecordFailingReactor(client, "uid-alt", &failing)
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("the deletion was released by a substitute that was never published")
	}
	if phase := componentPhase(t, client, "alt"); phase != PhaseUnavailable {
		t.Fatalf("alt phase = %q, want %q while its served record cannot be written", phase, PhaseUnavailable)
	}
	// The pass wrote no served fact and nothing stood before it, so the record
	// this round tried to write is gone rather than left claiming service.
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, "uid-alt")
	if err != nil {
		t.Fatalf("read the alt inventory: %v", err)
	}
	if found && registered.ServedFacts() {
		t.Fatalf("alt inventory = %+v, want no served fact for a component that published nothing", registered)
	}

	failing = false
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass after the record was written failed: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("the recorded substitute did not release the target")
	}
}

// KOSD-TC-111 / KOSD-C-28: a candidate whose package does not match its digest
// never served, so it is no substitute for the target; the corrected digest
// releases the target in the next pass.
func TestInstall__a_digest_mismatch_does_not_release_the_target(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	baseDigest := capabilityPackage(t, artifacts, "test://base", "example.base", capability)
	altDigest := capabilityPackage(t, artifacts, "test://alt", "example.alt", capability)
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
		gateComponent("alt", "uid-alt", "test://alt", "sha256:"+strings.Repeat("0", 64), false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
	)
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("a candidate whose digest does not match its package released the target")
	}
	if phase := componentPhase(t, client, "alt"); phase != PhaseUnavailable {
		t.Fatalf("alt phase = %q, want %q for a package that does not match its digest", phase, PhaseUnavailable)
	}

	object := gateStoredComponent(t, client, "alt")
	if err := unstructured.SetNestedField(object.Object, altDigest, "spec", "package", "digest"); err != nil {
		t.Fatalf("set the matching digest: %v", err)
	}
	if _, err := client.Resource(installComponentResource).Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update alt: %v", err)
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass with the matching digest failed: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		blocked := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
		providers, _ := client.Resource(schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}).List(context.Background(), metav1.ListOptions{})
		t.Fatalf("the verified substitute did not release the target: %+v providers=%v", blocked, providers)
	}
}

// KOSD-TC-111 / KOSD-C-101: the control plane judges a release on the recorded
// facts, so a record written for another package is no substitute until it
// names the digest the component declares.
func TestGateJudgeRelease__a_record_of_another_package_is_not_a_substitute(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := capabilityPackage(t, artifacts, "test://alt", "example.alt", capability)
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://missing-base", "", true, ComponentFinalizer),
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateInventory(t, "uid-base", Registered{
			Identifier: "example.base",
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     "sha256:" + strings.Repeat("0", 64),
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	verdict, err := gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedDependents {
		t.Fatalf("verdict = %+v, want the consumer named as a dependent", verdict)
	}
	named := false
	for _, dependent := range verdict.Dependents {
		if dependent.Name == "consumer" {
			named = true
		}
	}
	if !named {
		t.Fatalf("dependents = %+v, want the consumer named", verdict.Dependents)
	}

	rewriteInventory(t, client, "uid-alt", func(registered *Registered) {
		registered.Digest = altDigest
	})
	verdict, err = gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release after the record was corrected: %v", err)
	}
	if !verdict.Accepted {
		t.Fatalf("verdict = %+v, want the corrected record accepted as the substitute", verdict)
	}
}

// KOSD-TC-111 / KOSD-C-102: an inventory written before the served fact
// existed records a served installation, so an upgrade neither withdraws its
// contributions nor writes the empty manifest while its deletion is held.
func TestInstall__a_baseline_inventory_keeps_serving_while_the_release_is_held(t *testing.T) {
	t.Parallel()

	const uid = "uid-legacy"
	artifacts := MemoryArtifacts{}
	otherDigest := classPackage(t, artifacts, "test://other", "example.other", gateBaseGroup, "Widget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("legacy", uid, "test://missing-legacy", "", true, ComponentFinalizer),
		gateComponent("other", "uid-other", "test://other", otherDigest, false),
		gateBaselineInventory(t, uid, Registered{
			Identifier: "example.legacy",
			Contributions: Contributions{ObjectClasses: []ObjectClass{{
				Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
				Versions: []string{"v1"}, Namespaced: true,
			}}},
		}),
	)
	installer := installOver(client, artifacts)
	for pass := 1; pass <= 2; pass++ {
		installation, err := installer.Install(context.Background())
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if !deletionBlocked(t, client, "legacy") {
			t.Fatalf("pass %d released an installation whose history the upgrade cannot prove", pass)
		}
		if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
			t.Fatalf("pass %d dropped the contribution of a served inventory", pass)
		}
		if residuals, found := residualManifest(t, client, uid); found {
			t.Fatalf("pass %d wrote a manifest for a held deletion: %+v", pass, residuals)
		}
	}
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, uid)
	if err != nil || !found {
		t.Fatalf("read the upgraded inventory: found %v err %v", found, err)
	}
	if !registered.ServedFacts() {
		t.Fatalf("inventory after the upgrade = %+v, want the baseline read as served", registered)
	}
}

// KOSD-TC-111 / KOSD-C-102: a pre-registration is not an attribution, so an
// accepted release writes no residual and leaves another component's objects
// alone.
func TestInstall__a_release_does_not_attribute_a_pre_registration(t *testing.T) {
	t.Parallel()

	const uid = "uid-victim"
	artifacts := MemoryArtifacts{}
	otherDigest := classPackage(t, artifacts, "test://other", "example.other", gateReferrerGroup, "Gadget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("victim", uid, "test://missing-victim", "", true, ComponentFinalizer),
		gateComponent("other", "uid-other", "test://other", otherDigest, false),
		gateObject(gateReferrerGroup, "v1", "Gadget", gateNamespace, "kept", nil, map[string]any{"size": "1"}),
		gateReleaseRecord(t, uid),
		gatePreRegistration(t, uid, Registered{
			Identifier: "example.victim",
			Contributions: Contributions{ObjectClasses: []ObjectClass{{
				Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
				Versions: []string{"v1"}, Namespaced: true,
			}}},
		}),
	)
	if _, err := releaseInstaller(client, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if deletionBlocked(t, client, "victim") {
		t.Fatal("the accepted release kept the finalizer of a component that never served")
	}
	residuals, found := residualManifest(t, client, uid)
	if !found {
		t.Fatal("the release wrote no abandonment manifest")
	}
	if len(residuals) != 0 {
		t.Fatalf("manifest entries = %+v, want none from a pre-registration", residuals)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: gateReferrerGroup, Version: "v1", Resource: "gadgets"}).
		Namespace(gateNamespace).Get(context.Background(), "kept", metav1.GetOptions{}); err != nil {
		t.Fatalf("the live component's object was taken by the release: %v", err)
	}
	if phase := componentPhase(t, client, "other"); phase != PhaseReady {
		t.Fatalf("other phase = %q, want %q after the release", phase, PhaseReady)
	}
}

// KOSD-TC-111 / KOSD-C-102: an unreadable boundary holds the release it cannot
// prove while every other component still advances.
func TestInstall__a_malformed_epoch_holds_only_the_unproven_release(t *testing.T) {
	t.Parallel()

	const uid = "uid-legacy"
	artifacts := MemoryArtifacts{}
	otherDigest := classPackage(t, artifacts, "test://other", "example.other", gateReferrerGroup, "Gadget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("legacy", uid, "test://missing-legacy", "", true, ComponentFinalizer),
		gateComponent("other", "uid-other", "test://other", otherDigest, false),
		gateReleaseRecord(t, uid),
	)
	setInstallationEpoch(t, client, "not-a-timestamp")
	installation, err := releaseInstaller(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("the unreadable epoch failed the pass: %v", err)
	}
	if !deletionBlocked(t, client, "legacy") {
		t.Fatal("an unreadable boundary released a component with no provable history")
	}
	condition := gateCondition(gateConditions(t, client, "legacy"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonInstallationHistoryUnknown {
		t.Fatalf("blocked condition = %+v, want %s", condition, ReasonInstallationHistoryUnknown)
	}
	if residuals, found := residualManifest(t, client, uid); found {
		t.Fatalf("a manifest was written while the boundary is unknown: %+v", residuals)
	}
	if phase := componentPhase(t, client, "other"); phase != PhaseReady {
		t.Fatalf("other phase = %q, want %q; the unreadable epoch starved the pass", phase, PhaseReady)
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the healthy component's class left the projection")
	}
}

// KOSD-TC-111 / KOSD-C-102: the boundary has second precision, so a component
// created at the epoch itself cannot prove it never served; one created later
// with no record does.
func TestInstall__an_installation_at_the_epoch_cannot_prove_it_never_served(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		created  string
		released bool
	}{
		{name: "at-the-epoch", created: "2026-01-01T00:00:00Z", released: false},
		{name: "after-the-epoch", created: "2026-01-02T00:00:00Z", released: true},
	}
	for _, testCase := range cases {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			uid := types.UID("uid-" + testCase.name)
			artifacts := MemoryArtifacts{}
			component := gateComponent(testCase.name, string(uid), "test://missing-"+testCase.name, "", true, ComponentFinalizer)
			component.Object["metadata"].(map[string]any)["creationTimestamp"] = testCase.created
			client, _ := newDeprovisionGate(t, artifacts, component, gateReleaseRecord(t, uid))
			if _, err := releaseInstaller(client, artifacts).Install(context.Background()); err != nil {
				t.Fatalf("install pass: %v", err)
			}
			if testCase.released {
				if deletionBlocked(t, client, testCase.name) {
					t.Fatal("a component created after the boundary kept its finalizer without a record")
				}
				residuals, found := residualManifest(t, client, uid)
				if !found {
					t.Fatal("the release wrote no abandonment manifest")
				}
				if len(residuals) != 0 {
					t.Fatalf("manifest entries = %+v, want an empty record", residuals)
				}
				return
			}
			if !deletionBlocked(t, client, testCase.name) {
				t.Fatal("a component created at the boundary was released as never served")
			}
			condition := gateCondition(gateConditions(t, client, testCase.name), ConditionDeprovisionBlocked)
			if condition == nil || condition.Reason != ReasonInstallationHistoryUnknown {
				t.Fatalf("blocked condition = %+v, want %s", condition, ReasonInstallationHistoryUnknown)
			}
			if residuals, found := residualManifest(t, client, uid); found {
				t.Fatalf("a manifest was written for an unproven release: %+v", residuals)
			}
		})
	}
}

// packDeclaration packs one declaration and stores it under its reference.
func packDeclaration(t *testing.T, artifacts MemoryArtifacts, reference string, declaration Declaration) string {
	t.Helper()
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack %s: %v", reference, err)
	}
	artifacts[reference] = content
	return digest
}

// servedRecord reads one component's inventory and fails when it is missing or
// does not describe a served installation.
func servedRecord(t *testing.T, client *dynamicfake.FakeDynamicClient, uid types.UID, digest string) Registered {
	t.Helper()
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, uid)
	if err != nil || !found {
		t.Fatalf("read the inventory of %s: found %v err %v", uid, found, err)
	}
	if !registered.ServedFacts() {
		t.Fatalf("inventory of %s = %+v, want a served record", uid, registered)
	}
	if digest != "" && registered.Digest != digest {
		t.Fatalf("inventory of %s names digest %q, want %q", uid, registered.Digest, digest)
	}
	return registered
}

// KOSD-TC-111 / KOSD-C-102: a readable target the gate keeps is only evaluated
// after the gate, and its dependent becomes ready in that same evaluation. Both
// therefore need their served fact in that pass: every instance the projection
// carries must be named by the record and digest that describe it.
func TestInstall__a_held_readable_target_publishes_with_its_served_fact(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	baseDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	consumerDigest := packDeclaration(t, artifacts, "test://consumer", Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.base", Versions: ">=1.0"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	})
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("the target was released although its dependent names it")
	}
	// The target is published from the evaluation that runs after the gate.
	if result, found := installation.Component("base"); !found || result.Phase != PhaseTerminating {
		t.Fatalf("base result = %+v found %v, want the held terminating target published", result, found)
	}
	servedRecord(t, client, "uid-base", baseDigest)
	if result, found := installation.Component("consumer"); !found || result.Phase != PhaseReady {
		t.Fatalf("consumer result = %+v found %v, want it ready on the held target", result, found)
	}
	servedRecord(t, client, "uid-consumer", consumerDigest)
}

// KOSD-TC-111 / KOSD-C-28: a component whose own served write fails removes its
// dependents from service in the same pass, so no downstream served fact may be
// committed, and the history it held before the round stays as it was.
func TestInstall__a_failed_upstream_record_leaves_the_dependent_unrecorded(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	upstreamDigest := classPackage(t, artifacts, "test://upstream", "example.upstream", gateBaseGroup, "Widget")
	dependentDigest := packDeclaration(t, artifacts, "test://dependent", Declaration{
		Identifier: "example.dependent", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.upstream", Versions: ">=1.0"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	})
	// The dependent already holds a served record from an earlier installation.
	const earlierDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("upstream", "uid-upstream", "test://upstream", upstreamDigest, false),
		gateComponent("dependent", "uid-dependent", "test://dependent", dependentDigest, false),
		gateInventory(t, "uid-dependent", Registered{
			Identifier: "example.dependent",
			Digest:     earlierDigest,
			Contributions: Contributions{ObjectClasses: []ObjectClass{{
				Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}}},
			EdgesRecorded: true,
		}),
	)
	failing := true
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !failing {
			return false, nil, nil
		}
		object := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
			return false, nil, nil
		}
		if object.GetName() != ContributionName("uid-upstream") {
			return false, nil, nil
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		if !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected upstream served record failure"))
	})
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if phase := componentPhase(t, client, "upstream"); phase != PhaseUnavailable {
		t.Fatalf("upstream phase = %q, want %q while its served fact cannot be written", phase, PhaseUnavailable)
	}
	if phase := componentPhase(t, client, "dependent"); phase != PhaseUnavailable {
		t.Fatalf("dependent phase = %q, want %q without its dependency", phase, PhaseUnavailable)
	}
	// The dependent keeps the record it had; this round wrote no new served fact.
	dependent := servedRecord(t, client, "uid-dependent", "")
	if dependent.Digest != earlierDigest {
		t.Fatalf("dependent record digest = %q, want the earlier %q preserved", dependent.Digest, earlierDigest)
	}

	failing = false
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass after the record was written failed: %v", err)
	}
	if phase := componentPhase(t, client, "dependent"); phase != PhaseReady {
		t.Fatalf("dependent phase = %q, want %q once its dependency serves", phase, PhaseReady)
	}
	servedRecord(t, client, "uid-dependent", dependentDigest)
	servedRecord(t, client, "uid-upstream", upstreamDigest)
}

// KOSD-TC-111 / KOSD-C-102: an archive that is not the package the spec names
// cannot substitute for the target, even when its record names the same digest.
func TestInstall__a_substitute_whose_archive_is_not_the_declared_package_does_not_release(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	baseDigest := capabilityPackage(t, artifacts, "test://base", "example.base", capability)
	// The declared digest names one build of the substitute; the reference holds
	// another build that declares the same capability.
	altDigest := capabilityPackage(t, artifacts, "test://alt-declared", "example.alt", capability)
	wrongContent, wrongDigest, err := Pack(Declaration{
		Identifier: "example.alt", Version: "2.0.0", APIGroup: "alt.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the substituted build: %v", err)
	}
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	artifacts["test://alt"] = wrongContent
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, true, ComponentFinalizer),
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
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
		t.Fatal("an archive that is not the declared package released the target")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || !strings.Contains(condition.Message, "consumer") {
		t.Fatalf("blocked condition = %+v, want the capability dependent named", condition)
	}

	// The declared build comes back: the substitute serves and releases the edge.
	_ = wrongDigest
	restored := capabilityPackage(t, artifacts, "test://alt", "example.alt", capability)
	if restored != altDigest {
		t.Fatalf("the restored build names digest %q, want the declared %q", restored, altDigest)
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass with the declared package failed: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("the verified substitute did not release the target")
	}
}

// KOSD-TC-111 / KOSD-C-102: a deleting component's own archive that is not the
// package it names is an unreadable declaration, so the release stays closed
// instead of letting the wrong package's retention decide the data.
func TestInstall__a_target_whose_archive_is_not_the_declared_package_stays_unreadable(t *testing.T) {
	t.Parallel()

	const uid = "uid-base"
	artifacts := MemoryArtifacts{}
	declaredDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	// The bytes at the reference declare another package that would delete the
	// class below; reading it would uninstall by the wrong retention.
	wrong := packDeclaration(t, artifacts, "test://base", Declaration{
		Identifier: "example.wrong", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Retention: []Retention{{Resource: "gadgets", Keep: false}},
	})
	_ = wrong
	kept := gateObject(gateReferrerGroup, "v1", "Gadget", gateNamespace, "kept", nil, map[string]any{"size": "1"})
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", uid, "test://base", declaredDigest, true, ComponentFinalizer),
		kept,
	)
	installer := releaseInstaller(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "base") {
		t.Fatal("an archive that is not the declared package finished the deletion instead of holding it")
	}
	condition := gateCondition(gateConditions(t, client, "base"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonDeclarationUnreadable {
		t.Fatalf("blocked condition = %+v, want %s", condition, ReasonDeclarationUnreadable)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: gateReferrerGroup, Version: "v1", Resource: "gadgets"}).
		Namespace(gateNamespace).Get(context.Background(), "kept", metav1.GetOptions{}); err != nil {
		t.Fatalf("the wrong package's retention was applied: %v", err)
	}
	// With the one-shot action the release still finishes, and it attributes no
	// data from the package it could not verify.
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Create(context.Background(), gateReleaseRecord(t, uid), metav1.CreateOptions{}); err != nil {
		t.Fatalf("record the release action: %v", err)
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the released pass failed: %v", err)
	}
	if deletionBlocked(t, client, "base") {
		t.Fatal("the accepted release did not remove the finalizer")
	}
	if residuals, found := residualManifest(t, client, uid); !found || len(residuals) != 0 {
		t.Fatalf("manifest = %+v found %v, want a written empty record", residuals, found)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Group: gateReferrerGroup, Version: "v1", Resource: "gadgets"}).
		Namespace(gateNamespace).Get(context.Background(), "kept", metav1.GetOptions{}); err != nil {
		t.Fatalf("the release took an object the wrong package claimed: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-102: a candidate whose disable already took effect is
// not online, so the control plane refuses the release; the same candidate
// serving again is the substitute that accepts it.
func TestGateJudgeRelease__a_disabled_substitute_is_not_online(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := capabilityPackage(t, artifacts, "test://alt", "example.alt", capability)
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	alt := gateComponent("alt", "uid-alt", "test://alt", altDigest, false)
	alt.Object["spec"].(map[string]any)["disable"] = true
	alt.Object["status"] = map[string]any{"phase": PhaseDisabled}
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://missing-base", "", true, ComponentFinalizer),
		alt,
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateInventory(t, "uid-base", Registered{
			Identifier: "example.base",
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	verdict, err := gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedDependents {
		t.Fatalf("verdict = %+v, want the consumer named as a dependent of the disabled substitute", verdict)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a refused judgement wrote the action record (err %v)", err)
	}

	// The same component serving again substitutes for the target.
	stored := gateStoredComponent(t, client, "alt")
	if err := unstructured.SetNestedField(stored.Object, false, "spec", "disable"); err != nil {
		t.Fatalf("clear the disable: %v", err)
	}
	stored.Object["status"] = map[string]any{"phase": PhaseReady}
	if _, err := client.Resource(installComponentResource).Update(context.Background(), stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update alt: %v", err)
	}
	verdict, err = gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release after the substitute serves: %v", err)
	}
	if !verdict.Accepted {
		t.Fatalf("verdict = %+v, want the serving substitute accepted", verdict)
	}
}

// KOSD-TC-111 / KOSD-C-102: a boundary that could not be read once must not
// decide a release after it is repaired, and a component that predates it stays
// closed.
func TestInstall__a_repaired_boundary_lets_a_proven_release_finish(t *testing.T) {
	t.Parallel()

	const proven = "uid-proven"
	artifacts := MemoryArtifacts{}
	provenComponent := gateComponent("proven", proven, "test://missing-proven", "", true, ComponentFinalizer)
	old := gateComponent("old", "uid-old", "test://missing-old", "", true, ComponentFinalizer)
	old.Object["metadata"].(map[string]any)["creationTimestamp"] = "2025-12-01T00:00:00Z"
	client, _ := newDeprovisionGate(t, artifacts,
		provenComponent,
		old,
		gateReleaseRecord(t, proven),
		gateReleaseRecord(t, "uid-old"),
	)
	setInstallationEpoch(t, client, "not-a-timestamp")
	installer := releaseInstaller(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass with the unreadable boundary failed: %v", err)
	}
	for _, name := range []string{"proven", "old"} {
		if !deletionBlocked(t, client, name) {
			t.Fatalf("%s was released while the boundary is unreadable", name)
		}
	}
	watched := manifestBeforeFinalizer(t, client, proven)
	setInstallationEpoch(t, client, "2026-01-01T00:00:00Z")
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass with the repaired boundary failed: %v", err)
	}
	if deletionBlocked(t, client, "proven") {
		t.Fatal("the repaired boundary did not release a component it proves never served")
	}
	if !*watched {
		t.Fatal("the release removed the finalizer before the manifest existed")
	}
	residuals, found := residualManifest(t, client, proven)
	if !found || len(residuals) != 0 {
		t.Fatalf("manifest = %+v found %v, want a written empty record", residuals, found)
	}
	if !deletionBlocked(t, client, "old") {
		t.Fatal("a component created before the boundary was released")
	}
	condition := gateCondition(gateConditions(t, client, "old"), ConditionDeprovisionBlocked)
	if condition == nil || condition.Reason != ReasonInstallationHistoryUnknown {
		t.Fatalf("blocked condition = %+v, want %s", condition, ReasonInstallationHistoryUnknown)
	}
}

// KOSD-TC-111 / KOSD-C-101: the control plane judges a substitute on the record
// it stored, so the archive behind that record must be verified too: a build
// that is not the declared package is not online.
func TestGateJudgeRelease__a_substitute_whose_archive_is_not_the_declared_package_is_not_online(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := capabilityPackage(t, artifacts, "test://alt-declared", "example.alt", capability)
	wrongContent, _, err := Pack(Declaration{
		Identifier: "example.alt", Version: "2.0.0", APIGroup: "alt.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the substituted build: %v", err)
	}
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	artifacts["test://alt"] = wrongContent
	_, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://missing-base", "", true, ComponentFinalizer),
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateInventory(t, "uid-base", Registered{
			Identifier: "example.base",
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	verdict, err := gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedDependents {
		t.Fatalf("verdict = %+v, want the consumer named although the record matches", verdict)
	}
}

// KOSD-TC-111 / KOSD-C-28: a component two hops below a failed one is not
// written either; a transitive failure is not a dependency cycle.
func TestInstall__a_transitive_dependency_failure_leaves_every_dependent_unrecorded(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	baseDigest := classPackage(t, artifacts, "test://base", "example.base", gateBaseGroup, "Widget")
	middleDigest := packDeclaration(t, artifacts, "test://middle", Declaration{
		Identifier: "example.middle", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.base", Versions: ">=1.0"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	})
	topDigest := packDeclaration(t, artifacts, "test://top", Declaration{
		Identifier: "example.top", Version: "1.0.0", APIGroup: "top.example.test",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.middle", Versions: ">=1.0"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: "top.example.test", Kind: "Top", Resource: "tops",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	})
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", baseDigest, false),
		gateComponent("middle", "uid-middle", "test://middle", middleDigest, false),
		gateComponent("top", "uid-top", "test://top", topDigest, false),
	)
	failing := true
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !failing {
			return false, nil, nil
		}
		object := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
			return false, nil, nil
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		if object.GetName() != ContributionName("uid-base") || !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected base served record failure"))
	})
	if _, err := installOver(client, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	for _, name := range []string{"base", "middle", "top"} {
		if phase := componentPhase(t, client, name); phase != PhaseUnavailable {
			t.Fatalf("%s phase = %q, want %q after the failed chain", name, phase, PhaseUnavailable)
		}
	}
	// No component in the chain may be recorded as served: the failure is two
	// hops away from the top one.
	for name, uid := range map[string]string{"base": "uid-base", "middle": "uid-middle", "top": "uid-top"} {
		registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, types.UID(uid))
		if err != nil {
			t.Fatalf("read the inventory of %s: %v", name, err)
		}
		if found && registered.ServedFacts() {
			t.Fatalf("%s inventory = %+v, want no served fact in a failed chain", name, registered)
		}
	}
}

// KOSD-TC-111 / KOSD-C-102: a held terminating component whose dependencies
// never met contributes nothing, so the round must not record it as served.
func TestInstall__a_held_terminating_component_without_activation_is_not_recorded(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	// The held target names a dependency nothing provides, so none of its
	// contributions were activated in this pass.
	targetDigest := packDeclaration(t, artifacts, "test://target", Declaration{
		Identifier: "example.target", Version: "1.0.0", APIGroup: "target.example.test",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.absent", Versions: ">=1.0"}}},
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: "target.example.test", Kind: "Target", Resource: "targets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	})
	consumerDigest := packDeclaration(t, artifacts, "test://consumer", Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.target", Versions: ">=1.0"}}},
	})
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("target", "uid-target", "test://target", targetDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
	)
	if _, err := installOver(client, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "target") {
		t.Fatal("the target was released although its dependent names it")
	}
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, "uid-target")
	if err != nil {
		t.Fatalf("read the target inventory: %v", err)
	}
	if found && registered.ServedFacts() {
		t.Fatalf("target inventory = %+v, want no served fact for a component that never activated", registered)
	}
}

// KOSD-TC-111 / KOSD-C-02: a record the kernel may not rewrite stands for the
// round only when it already carries the round's facts.
func TestInstall__an_unwritable_record_with_other_facts_stays_out_of_service(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	digest := classPackage(t, artifacts, "test://widgets", "example.widgets", gateBaseGroup, "Widget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("widgets", "uid-widgets", "test://widgets", digest, false),
		// The stored record names another class and carries no marker, so the
		// installer cannot rewrite it.
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      ContributionName("uid-widgets"),
				"namespace": api.SystemNamespace,
				"labels":    map[string]any{ContributionLabel: "uid-widgets"},
			},
			"data": map[string]any{ContributionKey: `{"identifier":"example.widgets","digest":"sha256:0000000000000000000000000000000000000000000000000000000000000000","contributions":{"objectClasses":[{"group":"other.example.test","kind":"Other","resource":"others","versions":["v1"]}]},"served":true}`},
		}},
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if phase := componentPhase(t, client, "widgets"); phase != PhaseUnavailable {
		t.Fatalf("phase = %q, want %q while the record cannot carry this round", phase, PhaseUnavailable)
	}
	if installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the class was served under a record naming another one")
	}
}

// KOSD-TC-111 / KOSD-C-02: the same unwritable record is not a failure when it
// already carries the round's facts.
func TestInstall__an_unwritable_record_with_the_same_facts_keeps_serving(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	digest := classPackage(t, artifacts, "test://widgets", "example.widgets", gateBaseGroup, "Widget")
	loaded, err := Read(artifacts["test://widgets"])
	if err != nil {
		t.Fatalf("read the package: %v", err)
	}
	declaration, err := loaded.Declaration.Load()
	if err != nil {
		t.Fatalf("load the declaration: %v", err)
	}
	encoded, err := json.Marshal(Registered{
		Identifier:    declaration.Identifier,
		Contributions: declaration.Contributions,
		Retention:     declaration.Retention,
	})
	if err != nil {
		t.Fatalf("encode the record: %v", err)
	}
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("widgets", "uid-widgets", "test://widgets", digest, false),
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      ContributionName("uid-widgets"),
				"namespace": api.SystemNamespace,
				"labels":    map[string]any{ContributionLabel: "uid-widgets"},
			},
			"data": map[string]any{ContributionKey: string(encoded)},
		}},
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if phase := componentPhase(t, client, "widgets"); phase != PhaseReady {
		t.Fatalf("phase = %q, want %q for a record that already matches", phase, PhaseReady)
	}
	if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the class was not served although the record carried it")
	}
}

// KOSD-TC-111 / KOSD-C-101: the control plane judges a substitute against the
// projection it published, not the record alone.
func TestGateJudgeRelease__a_substitute_missing_from_the_projection_is_not_online(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := capabilityPackage(t, artifacts, "test://alt", "example.alt", capability)
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v1"}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the consumer: %v", err)
	}
	artifacts["test://consumer"] = consumerContent
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://missing-base", "", true, ComponentFinalizer),
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateInventory(t, "uid-base", Registered{
			Identifier: "example.base",
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	projection := &Registry{}
	gate.Served = func() *Registry { return projection }
	verdict, err := gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release: %v", err)
	}
	if verdict.Accepted || verdict.Reason != controlplane.ReleaseRefusedDependents {
		t.Fatalf("verdict = %+v, want the consumer named while the projection serves nothing", verdict)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a refused judgement wrote the action record (err %v)", err)
	}

	// The same record becomes a substitute once the projection shows the
	// component active.
	published, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
	)
	installation, err := installOver(published, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the substitute: %v", err)
	}
	projection = installation.Registry()
	verdict, err = gate.JudgeRelease(context.Background(), "base")
	if err != nil {
		t.Fatalf("judge the release with the projection: %v", err)
	}
	if !verdict.Accepted {
		t.Fatalf("verdict = %+v, want the active substitute accepted", verdict)
	}
}

// KOSD-TC-111 / KOSD-C-102: a candidate the first evaluation serves may lose
// its identifier to a held instance the gate keeps; it must not keep the record
// of a service it never gave, and the projection keeps the instance it serves.
func TestInstall__a_held_instance_takes_the_identifier_back_from_a_live_candidate(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	// The held instance cannot be read, so the gate restores it from its record
	// only after the live candidate has already been evaluated.
	oldRecord := Registered{
		Identifier: "example.desktop",
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
		EdgesRecorded: true,
	}
	newDigest := packDeclaration(t, artifacts, "test://desktop-new", Declaration{
		Identifier: "example.desktop", Version: "2.0.0", APIGroup: gateReferrerGroup,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	})
	old := gateComponent("desktop", "uid-desktop-old", "test://missing-desktop", "", true, ComponentFinalizer)
	new := gateComponent("desktop-new", "uid-desktop-new", "test://desktop-new", newDigest, false)
	new.Object["metadata"].(map[string]any)["creationTimestamp"] = "2026-01-03T00:00:00Z"
	keeperDigest := packDeclaration(t, artifacts, "test://desktop-keeper", Declaration{
		Identifier: "example.desktop.keeper", Version: "1.0.0", APIGroup: "keeper.example.test",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.desktop", Versions: ">=1.0"}}},
	})
	client, _ := newDeprovisionGate(t, artifacts, old, new,
		gateComponent("desktop-keeper", "uid-desktop-keeper", "test://desktop-keeper", keeperDigest, false),
		gateInventory(t, "uid-desktop-old", oldRecord))
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !deletionBlocked(t, client, "desktop") {
		t.Fatal("the held instance was released although the live candidate names it")
	}
	// The held instance keeps the identifier and its contribution.
	servedRecord(t, client, "uid-desktop-old", "")
	if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the held instance's class left the projection")
	}
	// The live candidate lost the identifier, so this round gave it no service
	// to record and it publishes nothing.
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, "uid-desktop-new")
	if err != nil {
		t.Fatalf("read the candidate inventory: %v", err)
	}
	if found && registered.ServedFacts() {
		t.Fatalf("candidate inventory = %+v, want no served fact for a component that published nothing", registered)
	}
	if result, found := installation.Component("desktop-new"); found && result.Phase == PhaseReady {
		t.Fatalf("candidate result = %+v, want it out of service", result)
	}
	if installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the candidate's class was published although it never served")
	}
}

// KOSD-TC-111 / KOSD-C-28: a satisfying capability provider whose record fails
// holds its dependents even when another version of the same capability was
// recorded.
func TestInstall__a_failed_satisfying_capability_provider_holds_its_dependents(t *testing.T) {
	t.Parallel()

	// The capability name is a kernel baseline name, so both declarations load:
	// the old provider serves v1 and the new one v2, and the consumer requires
	// v2. Only the v2 provider satisfies it.
	artifacts := MemoryArtifacts{}
	oldDigest := packDeclaration(t, artifacts, "test://policy-old", Declaration{
		Identifier: "example.policy.old", Version: "1.0.0", APIGroup: "policy.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "network.policy", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	newDigest := packDeclaration(t, artifacts, "test://policy-new", Declaration{
		Identifier: "example.policy.new", Version: "2.0.0", APIGroup: "policy2.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "network.policy", Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	consumerDigest := packDeclaration(t, artifacts, "test://policy-consumer", Declaration{
		Identifier: "example.policy.consumer", Version: "1.0.0", APIGroup: "consumers.example.test",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: "network.policy", Versions: ">=v2"}}},
	})
	failing := false
	fixture := func(t *testing.T) (*dynamicfake.FakeDynamicClient, *int, *int) {
		t.Helper()
		client, _ := newDeprovisionGate(t, artifacts,
			gateComponent("policy-old", "uid-policy-old", "test://policy-old", oldDigest, false),
			gateComponent("zzz-policy-new", "uid-policy-new", "test://policy-new", newDigest, false),
			gateComponent("aaa-consumer", "uid-policy-consumer", "test://policy-consumer", consumerDigest, false),
		)
		newWrites, consumerWrites := new(int), new(int)
		client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
			patch, ok := action.(clienttesting.PatchAction)
			if !ok || patch.GetPatchType() != types.ApplyPatchType {
				return false, nil, nil
			}
			object := &unstructured.Unstructured{}
			if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
				return false, nil, nil
			}
			encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
			if !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
				return false, nil, nil
			}
			switch object.GetName() {
			case ContributionName("uid-policy-new"):
				*newWrites++
				if failing {
					return true, nil, apierrors.NewInternalError(errors.New("injected satisfying provider failure"))
				}
			case ContributionName("uid-policy-consumer"):
				*consumerWrites++
			}
			return false, nil, nil
		})
		return client, newWrites, consumerWrites
	}

	// Before the fault the consumer is served by the v2 provider.
	failing = false
	healthy, _, healthyConsumerWrites := fixture(t)
	if _, err := installOver(healthy, artifacts).Install(context.Background()); err != nil {
		t.Fatalf("healthy pass: %v", err)
	}
	if phase := componentPhase(t, healthy, "aaa-consumer"); phase != PhaseReady && phase != PhaseInstalled {
		t.Fatalf("consumer phase = %q, want it serving its dependency before the fault", phase)
	}
	// The healthy pass records the consumer as served: the v2 provider met its
	// requirement.
	healthyRecord, healthyFound, err := readRegistered(context.Background(), healthy, api.SystemNamespace, "uid-policy-consumer")
	if err != nil || !healthyFound || !healthyRecord.ServedFacts() {
		t.Fatalf("consumer inventory = %+v found %v err %v, want a served record before the fault", healthyRecord, healthyFound, err)
	}
	if *healthyConsumerWrites == 0 {
		t.Fatal("the consumer was never recorded before the fault")
	}

	// Only the v2 provider's served write fails: the recorded v1 provider does
	// not satisfy >=v2, so the consumer is not served and not written.
	failing = true
	client, newWrites, consumerWrites := fixture(t)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if *newWrites == 0 {
		t.Fatal("the satisfying provider's served write was never attempted")
	}
	if *consumerWrites != 0 {
		t.Fatalf("the consumer inventory was written %d time(s) without a satisfying provider", *consumerWrites)
	}
	// The satisfying provider could not record its service, and the consumer has
	// no served fact either.
	providerRecord, providerFound, err := readRegistered(context.Background(), client, api.SystemNamespace, "uid-policy-new")
	if err == nil && providerFound && providerRecord.ServedFacts() {
		t.Fatalf("provider inventory = %+v, want no served fact after its write failed", providerRecord)
	}
	if phase := componentPhase(t, client, "aaa-consumer"); phase == PhaseReady || phase == PhaseInstalled {
		t.Fatalf("consumer phase = %q, want it out of service on a capability version its requirement excludes", phase)
	}
	registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, "uid-policy-consumer")
	if err != nil {
		t.Fatalf("read the consumer inventory: %v", err)
	}
	if found && registered.ServedFacts() {
		t.Fatalf("consumer inventory = %+v, want no served fact without a satisfying provider", registered)
	}
	// The projection is the other half of the same decision: the recorded v1
	// provider stays in service and the consumer is not published against it.
	if owners := installation.Registry().CapabilityServedBy("network.policy", "v1"); len(owners) != 1 || owners[0].UID != "uid-policy-old" {
		t.Fatalf("v1 owners = %+v, want only the recorded v1 provider", owners)
	}
	if owners := installation.Registry().CapabilityServedBy("network.policy", "v2"); len(owners) != 0 {
		t.Fatalf("v2 owners = %+v, want none after the provider's write failed", owners)
	}
}

// KOSD-TC-111 / KOSD-C-02: an old record without a digest does not prove it
// describes the declaration just read; a contribution the record does not carry
// is not published before an attributable fact exists.
func TestInstall__a_legacy_record_without_a_digest_does_not_cover_a_new_class(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	digest := packDeclaration(t, artifacts, "test://widgets", Declaration{
		Identifier: "example.widgets", Version: "1.0.0", APIGroup: gateBaseGroup,
		Contributions: Contributions{ObjectClasses: []ObjectClass{
			{Group: gateBaseGroup, Kind: "Widget", Resource: "widgets", Versions: []string{"v1"}, Namespaced: true},
			{Group: gateBaseGroup, Kind: "Gadget", Resource: "gadgets", Versions: []string{"v1"}, Namespaced: true},
		}},
	})
	// The record carries the Widget class only; the package now also declares a
	// Gadget, and the record has no digest and no marker, so it cannot be
	// rewritten.
	encoded := `{"identifier":"example.widgets","contributions":{"objectClasses":[{"group":"base.example.test","kind":"Widget","resource":"widgets","versions":["v1"],"namespaced":true}]}}`
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("widgets", "uid-widgets", "test://widgets", digest, false),
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      ContributionName("uid-widgets"),
				"namespace": api.SystemNamespace,
				"labels":    map[string]any{ContributionLabel: "uid-widgets"},
			},
			"data": map[string]any{ContributionKey: encoded},
		}},
	)
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if result, found := installation.Component("widgets"); !found || result.Phase != PhaseUnavailable {
		t.Fatalf("result = %+v found %v, want %q while the record cannot carry the new contribution", result, found, PhaseUnavailable)
	}
	if installation.Registry().IsServing(gateBaseGroup, "Gadget") {
		t.Fatal("a class the record never carried was published")
	}
}

// KOSD-TC-111 / KOSD-C-102: the release path publishes through its own
// projection, so a component whose served fact failed must be absent from both
// the Publish callback and the returned registry, and present once the write
// succeeds.
func TestInstall__a_release_pass_publishes_nothing_unrecorded(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	const uid = "uid-victim"
	extraDigest := classPackage(t, artifacts, "test://extra", "example.extra", gateReferrerGroup, "Gadget")
	// A second released component keeps a release in play on the recovery pass,
	// so the projection is published there too.
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("victim", uid, "test://missing-victim", "", true, ComponentFinalizer),
		gateComponent("victim2", "uid-victim2", "test://missing-victim2", "", true, ComponentFinalizer),
		gateComponent("extra", "uid-extra", "test://extra", extraDigest, false),
		gateReleaseRecord(t, uid),
		gateReleaseRecord(t, "uid-victim2"),
	)
	installProviderCreateReactor(client)
	failing := true
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !failing {
			return false, nil, nil
		}
		object := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
			return false, nil, nil
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		if object.GetName() != ContributionName("uid-extra") || !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected provider failure"))
	})
	resources := gateResources()
	var published *Registry
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: &gateReferenceGate{},
		Publish:    func(registry *Registry) { published = registry },
	}
	installation, err := installer.Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if published == nil {
		t.Fatal("the release published no projection")
	}
	if published.IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the published projection serves the class of a component whose record failed")
	}
	if installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the returned registry serves the class of a component whose record failed")
	}

	failing = false
	published = nil
	installation, err = installer.Install(context.Background())
	if err != nil {
		t.Fatalf("the pass after the record was written failed: %v", err)
	}
	if published == nil || !published.IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the published projection omitted the component after its record was written")
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the returned registry omitted the component after its record was written")
	}
}

// KOSD-TC-111 / KOSD-C-102: a component whose standing record cannot be read
// once is not written at all, because the pass could not take that write back.
func TestInstall__an_unreadable_standing_record_keeps_the_component_out_of_service(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	digest := classPackage(t, artifacts, "test://widgets", "example.widgets", gateBaseGroup, "Widget")
	otherDigest := classPackage(t, artifacts, "test://other", "example.other", gateReferrerGroup, "Gadget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("widgets", "uid-widgets", "test://widgets", digest, false),
		gateComponent("other", "uid-other", "test://other", otherDigest, false),
	)
	// Only the first read of that component's record fails, so a retry inside the
	// same pass would succeed and hide the missing snapshot.
	reads, writes := 0, 0
	client.PrependReactor("get", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		get, ok := action.(clienttesting.GetAction)
		if !ok || get.GetName() != ContributionName("uid-widgets") || reads > 0 {
			return false, nil, nil
		}
		reads++
		return true, nil, apierrors.NewInternalError(errors.New("injected snapshot failure"))
	})
	client.PrependReactor("patch", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		object := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
			return false, nil, nil
		}
		if object.GetName() == ContributionName("uid-widgets") {
			writes++
		}
		return false, nil, nil
	})
	installation, err := installOver(client, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if reads == 0 {
		t.Fatal("the standing record of the component was never read")
	}
	if writes != 0 {
		t.Fatalf("the component's inventory was written %d time(s) although it could not be restored", writes)
	}
	if phase := componentPhase(t, client, "widgets"); phase != PhaseUnavailable {
		t.Fatalf("phase = %q, want %q while its standing record is unknown", phase, PhaseUnavailable)
	}
	if installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatal("the class was served although the component's record could not be read")
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the unrelated component lost its class because another record was unreadable")
	}
}

// KOSD-TC-111 / KOSD-C-28: when the only root provider of a capability fails,
// the components waiting on each other for it are not written by name.
func TestInstall__a_missing_root_provider_writes_no_waiting_component(t *testing.T) {
	t.Parallel()

	artifacts := MemoryArtifacts{}
	// Capability names follow the declaration rule: a kernel baseline name or the
	// extension identifier as a prefix, so these entries survive loading.
	rootDigest := packDeclaration(t, artifacts, "test://root", Declaration{
		Identifier: "example.root", Version: "1.0.0", APIGroup: "root.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "network.policy", Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	xDigest := packDeclaration(t, artifacts, "test://x", Declaration{
		Identifier: "example.x", Version: "1.0.0", APIGroup: "x.example.test",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: "network.policy", Versions: ">=v2"}}},
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "example.x/audit", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	yDigest := packDeclaration(t, artifacts, "test://y", Declaration{
		Identifier: "example.y", Version: "1.0.0", APIGroup: "y.example.test",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: "example.x/audit", Versions: ">=v1"}}},
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "network.policy", Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("root", "uid-root", "test://root", rootDigest, false),
		gateComponent("x", "uid-x", "test://x", xDigest, false),
		gateComponent("y", "uid-y", "test://y", yDigest, false),
	)
	writes := map[string]int{}
	failing := true
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		object := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
			return false, nil, nil
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		if !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
			return false, nil, nil
		}
		writes[object.GetName()]++
		if failing && object.GetName() == ContributionName("uid-root") {
			return true, nil, apierrors.NewInternalError(errors.New("injected root provider failure"))
		}
		return false, nil, nil
	})
	installer := installOver(client, artifacts)
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if writes[ContributionName("uid-root")] == 0 {
		t.Fatal("the root provider's served write was never attempted")
	}
	// The waiting components were never written, not written and rolled back.
	for _, uid := range []string{"uid-x", "uid-y"} {
		if count := writes[ContributionName(types.UID(uid))]; count != 0 {
			t.Fatalf("%s inventory was written %d time(s) although no root provider served", uid, count)
		}
	}
	for _, name := range []string{"x", "y"} {
		if phase := componentPhase(t, client, name); phase != PhaseUnavailable {
			t.Fatalf("%s phase = %q, want %q", name, phase, PhaseUnavailable)
		}
	}

	// The root serves on the next pass, and both waiters are then recorded.
	failing = false
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("the pass after the root recovered: %v", err)
	}
	for name, uid := range map[string]string{"root": "uid-root", "x": "uid-x", "y": "uid-y"} {
		registered, found, err := readRegistered(context.Background(), client, api.SystemNamespace, types.UID(uid))
		if err != nil || !found || !registered.ServedFacts() {
			t.Fatalf("%s inventory = %+v found %v err %v, want a served record", name, registered, found, err)
		}
		if phase := componentPhase(t, client, name); phase != PhaseReady {
			t.Fatalf("%s phase = %q, want %q once the root serves", name, phase, PhaseReady)
		}
	}
}

// releaseHandover builds the narrow release case: an instance whose package is
// gone still owns the classes its standing record names, and a live candidate
// with the same identifier serves a class of its own.
func releaseHandover(t *testing.T) (*dynamicfake.FakeDynamicClient, *Gate, map[schema.GroupKind]string, MemoryArtifacts, Registered) {
	t.Helper()
	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	oldContents, oldDigest, err := Pack(Declaration{
		Identifier: "example.base", Version: "1.0.0", APIGroup: gateBaseGroup,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}, nil)
	if err != nil {
		t.Fatalf("pack the released package: %v", err)
	}
	// The artifact of the old instance is gone: its declaration is unreadable,
	// and only its standing record still names the classes it served.
	_ = oldContents
	nextDigest := classPackage(t, artifacts, "test://base-next", "example.base", gateReferrerGroup, "Gadget")
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base-a", "uid-old", "test://base-old", "", true, ComponentFinalizer),
		gateComponent("base-b", "uid-new", "test://base-next", nextDigest, false),
		gateReleaseRecord(t, "uid-old"),
	)
	installProviderCreateReactor(client)
	resources := gateResources()
	previous := Registered{
		Identifier: "example.base",
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
		Served: true, Digest: oldDigest,
	}
	if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-old"), previous); err != nil {
		t.Fatalf("write the standing inventory: %v", err)
	}
	return client, gate, resources, artifacts, previous
}

// KOSD-TC-111 / KOSD-C-102: a refusal that arrives after the class handover
// publishes nothing, keeps the old instance's finalizer, and leaves every
// inventory agreeing with the projection the pass returns: the component it
// still serves carries its served fact, the held one keeps the record that
// stood before the pass.
func TestInstall__a_late_refusal_keeps_the_inventory_with_the_returned_projection(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client, gate, resources, artifacts, previous := releaseHandover(t)
	// The referrer arrives after the release was judged, so the withdrawal is
	// refused inside the gate's lock.
	gate.References = &gateReferenceGate{blocking: []v1beta1.ObjectRef{{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Name: "consumer",
	}}}
	var published *Registry
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: gate.References,
		Publish:    func(registry *Registry) { published = registry },
	}
	installation, err := installer.Install(ctx)
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if published != nil {
		t.Fatal("a refused release published a projection")
	}
	stored, err := client.Resource(systemComponentResource).Get(ctx, "base-a", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the held component: %v", err)
	}
	if !hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("a refused release dropped the finalizer")
	}
	if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
		t.Fatalf("the held instance lost the contested class: widget=%v gadget=%v",
			installation.Registry().IsServing(gateBaseGroup, "Widget"), installation.Registry().IsServing(gateReferrerGroup, "Gadget"))
	}
	if install, found := installation.Registry().InstallOf(gateBaseGroup, "Widget"); !found || install.UID != "uid-old" {
		t.Fatalf("widget owner = %+v found %v, want uid-old", install, found)
	}
	// The candidate lost the contested identifier, so this round gave it no
	// service to record (same rule as
	// TestInstall__a_held_instance_takes_the_identifier_back_from_a_live_candidate).
	if installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the candidate's class was published although it lost the identifier")
	}
	held, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-old"))
	if err != nil || !found {
		t.Fatalf("read the held inventory: found %v err %v", found, err)
	}
	if !sameRegisteredFacts(held, previous) {
		t.Fatalf("inventory = %+v, want the record that stood before the pass %+v", held, previous)
	}
	candidate, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-new"))
	if err != nil {
		t.Fatalf("read the candidate inventory: %v", err)
	}
	if found && candidate.ServedFacts() {
		t.Fatalf("candidate inventory = %+v, want no served fact for a component the projection leaves out", candidate)
	}
}

// KOSD-TC-111 / KOSD-C-102: when the release cannot be judged at all, no
// projection leaves the pass, so no inventory may claim service: the released
// instance keeps the record that stood before the pass and the candidate that
// only this round would have served keeps none.
func TestInstall__an_unjudged_release_leaves_no_released_fact(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client, gate, resources, artifacts, previous := releaseHandover(t)
	gate.References = &gateReferenceGate{releaseErr: errors.New("injected judgement failure")}
	var published *Registry
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: gate.References,
		Publish:    func(registry *Registry) { published = registry },
	}
	if _, err := installer.Install(ctx); err == nil {
		t.Fatal("an unjudged release did not fail the pass")
	}
	if published != nil {
		t.Fatal("an unjudged release published a projection")
	}
	stored, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-old"))
	if err != nil || !found {
		t.Fatalf("read the released inventory: found %v err %v", found, err)
	}
	if !sameRegisteredFacts(stored, previous) {
		t.Fatalf("inventory = %+v, want the record that stood before the pass %+v", stored, previous)
	}
	if candidate, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-new")); err != nil {
		t.Fatalf("read the candidate inventory: %v", err)
	} else if found && candidate.Served {
		t.Fatalf("inventory = %+v, want no served fact without a published projection", candidate)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, write.ComponentReleaseRecord("uid-old"), metav1.GetOptions{}); err != nil {
		t.Fatalf("the unjudged release consumed its action record: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-48: only a deleting instance the gate can actually hold
// claims the identifier. A record without the KOS finalizer and a pure
// pre-registration both leave the live candidate in service.
func TestGateDeclarations__an_unholdable_history_does_not_claim_the_identifier(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	cases := []struct {
		name        string
		finalizers  []string
		registered  Registered
		wantServing bool
	}{
		{
			name:        "a held instance keeps the identifier",
			finalizers:  []string{ComponentFinalizer},
			registered:  Registered{Identifier: "example.base", Served: true, ServedKnown: true},
			wantServing: false,
		},
		{
			name:        "an instance without the finalizer gives it back",
			registered:  Registered{Identifier: "example.base", Served: true, ServedKnown: true},
			wantServing: true,
		},
		{
			name:        "a pre-registration gives it back",
			finalizers:  []string{ComponentFinalizer},
			registered:  Registered{Identifier: "example.base"},
			wantServing: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			artifacts := MemoryArtifacts{}
			nextDigest := classPackage(t, artifacts, "test://base-next", "example.base", gateReferrerGroup, "Gadget")
			client, gate := newDeprovisionGate(t, artifacts,
				gateComponent("base-a", "uid-old", "test://missing-old", "", true, testCase.finalizers...),
				gateComponent("base-b", "uid-new", "test://base-next", nextDigest, false),
			)
			resources := gateResources()
			if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-old"), testCase.registered); err != nil {
				t.Fatalf("write the standing inventory: %v", err)
			}
			// The candidate's own record proves it serves this round; only the
			// old instance's claim can keep it out of service.
			if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-new"), Registered{
				Identifier: "example.base", Served: true, ServedKnown: true, Digest: nextDigest,
				Contributions: Contributions{ObjectClasses: []ObjectClass{{
					Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
					Versions: []string{"v1"}, Namespaced: true,
				}}},
			}); err != nil {
				t.Fatalf("write the candidate inventory: %v", err)
			}
			list, err := client.Resource(systemComponentResource).List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatalf("list components: %v", err)
			}
			components := make([]*unstructured.Unstructured, 0, len(list.Items))
			for index := range list.Items {
				components = append(components, &list.Items[index])
			}
			set, err := gate.declarations(ctx, components)
			if err != nil {
				t.Fatalf("read declarations: %v", err)
			}
			if set.serving["base-b"] != testCase.wantServing {
				t.Fatalf("candidate serving = %v, want %v", set.serving["base-b"], testCase.wantServing)
			}
			// The projection the pass returns follows the same claim: only a
			// claim the gate can hold keeps the candidate's class out.
			installation, err := installOver(client, artifacts).Install(ctx)
			if err != nil {
				t.Fatalf("install pass: %v", err)
			}
			if served := installation.Registry().IsServing(gateReferrerGroup, "Gadget"); served != testCase.wantServing {
				t.Fatalf("projection serving = %v, want %v", served, testCase.wantServing)
			}
		})
	}
}

// KOSD-TC-111 / KOSD-C-102: a refused release whose reclaim cannot finish
// fails the pass: the error is visible, no projection is handed out, and the
// held instance keeps its finalizer and its action record.
func TestInstall__a_refusal_whose_reclaim_fails_reports_the_error(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client, gate, resources, artifacts, _ := releaseHandover(t)
	// The candidate's edge set is recorded, so the gate judges the old instance
	// as a release instead of blocking it on an unresolved peer.
	if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-new"), Registered{
		Identifier: "example.base", Served: true, ServedKnown: true, EdgesRecorded: true,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}); err != nil {
		t.Fatalf("write the candidate inventory: %v", err)
	}
	refs := &gateReferenceGate{blocking: []v1beta1.ObjectRef{{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Name: "consumer",
	}}}
	gate.References = refs
	// The candidate is recorded before the gate judges the release; only the
	// reclaim that follows the refusal fails, so the injection waits until the
	// gate has actually been reached.
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !refs.entered || patch.GetName() != ContributionName("uid-new") {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected reclaim failure"))
	})
	var published *Registry
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: gate.References,
		Publish:    func(registry *Registry) { published = registry },
	}
	installation, err := installer.Install(ctx)
	if err == nil {
		t.Fatal("a refused release whose reclaim failed did not fail the pass")
	}
	if installation != nil {
		t.Fatal("a refused release whose reclaim failed returned an installation")
	}
	if !strings.Contains(err.Error(), "restore the contribution inventory") {
		t.Fatalf("error = %v, want the reclaim failure named", err)
	}
	if !refs.entered {
		t.Fatal("the gate never judged the release")
	}
	if published != nil {
		t.Fatal("a refused release with a failed reclaim published a projection")
	}
	stored, err := client.Resource(systemComponentResource).Get(ctx, "base-a", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the held component: %v", err)
	}
	if !hasFinalizer(stored, ComponentFinalizer) {
		t.Fatal("the failed reclaim dropped the finalizer")
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, write.ComponentReleaseRecord("uid-old"), metav1.GetOptions{}); err != nil {
		t.Fatalf("the failed reclaim consumed the action record: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-102: the released pass publishes through its own
// projection, so a fact the retained pass wrote for a component that projection
// leaves out is taken back before the release is handed out.
func TestRollbackUnpublished__drops_a_fact_the_released_projection_lacks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	nextDigest := classPackage(t, artifacts, "test://base-b", "example.base", gateReferrerGroup, "Gadget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base-b", "uid-new", "test://base-b", nextDigest, false),
	)
	resources := gateResources()
	writer := &write.Writer{Dynamic: client, Resources: resources}
	// The retained pass recorded the component; the released projection does
	// not serve it, so the record may not survive the release.
	if err := writeRegistered(ctx, writer, api.SystemNamespace, types.UID("uid-new"), Registered{
		Identifier: "example.base", Served: true, ServedKnown: true, Digest: nextDigest,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}); err != nil {
		t.Fatalf("write the retained inventory: %v", err)
	}
	installer := &Installer{Dynamic: client, Resources: resources, Status: writer}
	previous := map[string]inventoryBefore{"base-b": {uid: types.UID("uid-new")}}
	if err := installer.rollbackUnpublished(ctx, previous, Assessment{}); err != nil {
		t.Fatalf("roll back the unpublished fact: %v", err)
	}
	if record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-new")); err != nil {
		t.Fatalf("read the reclaimed inventory: %v", err)
	} else if found && record.ServedFacts() {
		t.Fatalf("inventory = %+v, want the fact taken back", record)
	}
}

// KOSD-TC-111 / KOSD-C-48: a readable deleting instance the gate cannot hold
// does not claim the identifier either, so the live candidate keeps serving its
// own class in the returned projection.
func TestInstall__a_readable_deleting_instance_without_the_finalizer_gives_the_identifier_back(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	oldDigest := classPackage(t, artifacts, "test://base-a", "example.base", gateBaseGroup, "Widget")
	nextDigest := classPackage(t, artifacts, "test://base-b", "example.base", gateReferrerGroup, "Gadget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base-a", "uid-old", "test://base-a", oldDigest, true),
		gateComponent("base-b", "uid-new", "test://base-b", nextDigest, false),
	)
	installProviderCreateReactor(client)
	resources := gateResources()
	if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-new"), Registered{
		Identifier: "example.base", Served: true, ServedKnown: true, Digest: nextDigest, EdgesRecorded: true,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}); err != nil {
		t.Fatalf("write the candidate inventory: %v", err)
	}
	installation, err := installOver(client, artifacts).Install(ctx)
	if err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if !installation.Registry().IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the candidate lost its class to a deleting instance the gate cannot hold")
	}
}

// KOSD-TC-111 / KOSD-C-102: a component the released projection drops because
// its record could not be read on that evaluation keeps no fact the retained
// pass stored, in either the published or the returned registry.
func TestInstall__a_release_drops_a_component_whose_record_it_cannot_read(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	build := func(t *testing.T) (*dynamicfake.FakeDynamicClient, *Gate, map[schema.GroupKind]string, MemoryArtifacts) {
		t.Helper()
		extra := MemoryArtifacts{}
		extraDigest := classPackage(t, extra, "test://base-c", "example.extra", "extra.example.test", "Extra")
		client, gate, resources, artifacts, _ := releaseHandover(t)
		artifacts["test://base-c"] = extra["test://base-c"]
		component := gateComponent("base-c", "uid-c", "test://base-c", extraDigest, false)
		if _, err := client.Resource(systemComponentResource).Create(ctx, component, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create the extra component: %v", err)
		}
		gate.References = &gateReferenceGate{}
		return client, gate, resources, artifacts
	}
	run := func(t *testing.T, failAt int) (*Registry, *Registry, int) {
		t.Helper()
		client, gate, resources, artifacts := build(t)
		reads := 0
		client.PrependReactor("get", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
			if action.(clienttesting.GetAction).GetName() != ContributionName("uid-c") {
				return false, nil, nil
			}
			reads++
			if failAt > 0 && reads == failAt {
				return true, nil, apierrors.NewInternalError(errors.New("injected released-snapshot failure"))
			}
			return false, nil, nil
		})
		var published *Registry
		installer := &Installer{
			Dynamic:    client,
			Resources:  resources,
			Artifacts:  artifacts,
			Status:     &write.Writer{Dynamic: client, Resources: resources},
			References: gate.References,
			Publish:    func(registry *Registry) { published = registry },
		}
		installation, err := installer.Install(ctx)
		if err != nil {
			t.Fatalf("install pass: %v", err)
		}
		record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-c"))
		if err != nil {
			t.Fatalf("read the extra inventory: %v", err)
		}
		if found && record.ServedFacts() && failAt > 0 {
			t.Fatalf("inventory = %+v, want no served fact the released projection does not carry", record)
		}
		if published != nil && published.IsServing("extra.example.test", "Extra") && failAt > 0 {
			t.Fatal("the published projection serves a component the released pass dropped")
		}
		return published, installation.Registry(), reads
	}
	// The healthy pass shows the fixture reads the component exactly once more
	// than the failing pass: the last read belongs to the reclaim that follows
	// the release.
	_, healthy, total := run(t, 0)
	if !healthy.IsServing("extra.example.test", "Extra") {
		t.Fatal("the healthy pass does not serve the extra component")
	}
	if total < 2 {
		t.Fatalf("the fixture read the extra component %d time(s), want at least 2", total)
	}
	// The tenth read of the component's record is the released pass's snapshot:
	// failing it drops the component from the released projection (verified by
	// the healthy run above, which reads it once more for the reclaim).
	published, returned, _ := run(t, 10)
	if published.IsServing("extra.example.test", "Extra") || returned.IsServing("extra.example.test", "Extra") {
		t.Fatal("a component whose released-set read failed is still served")
	}
}

// KOSD-TC-111 / KOSD-C-102: an error after the callback already published
// leaves the released projection online, so the components it serves keep the
// record the projection carries while the target stays retryable.
func TestInstall__a_release_that_fails_after_publishing_keeps_the_projection(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client, gate, resources, artifacts, _ := releaseHandover(t)
	refs := &gateReferenceGate{}
	gate.References = refs
	published := false
	failing := true
	// The final step of the release fails after the projection was handed out.
	client.PrependReactor("delete", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		if !failing || !published || action.(clienttesting.DeleteAction).GetName() != ContributionName("uid-old") {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected final-step failure"))
	})
	var served *Registry
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     &write.Writer{Dynamic: client, Resources: resources},
		References: refs,
		Publish: func(registry *Registry) {
			published = true
			served = registry
		},
	}
	installation, err := installer.Install(ctx)
	if err == nil {
		t.Fatal("a release whose final step failed did not fail the pass")
	}
	if installation != nil {
		t.Fatal("a release whose final step failed returned an installation")
	}
	if served == nil || !served.IsServing(gateReferrerGroup, "Gadget") {
		t.Fatal("the published projection does not serve the component the release made eligible")
	}
	record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-new"))
	if err != nil || !found {
		t.Fatalf("read the published inventory: found %v err %v", found, err)
	}
	if !record.ServedFacts() || record.Digest == "" {
		t.Fatalf("inventory = %+v, want the record the published projection serves", record)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(ctx, write.ComponentReleaseRecord("uid-old"), metav1.GetOptions{}); err != nil {
		t.Fatalf("a failed final step consumed the action record: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-102: a deleting instance the gate keeps is not in the
// first live read, so only the snapshot taken before the second evaluation can
// restore it. An unjudged release must put its inventory back to the state it
// had before the pass wrote anything.
func TestInstall__an_unjudged_release_restores_a_blocked_deleting_instance(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	nextDigest := classPackage(t, artifacts, "test://base-next", "example.base", gateReferrerGroup, "Gadget")
	holderDigest := classPackage(t, artifacts, "test://holder", "example.holder", gateBaseGroup, "Widget")
	consumerDigest := packDeclaration(t, artifacts, "test://consumer", Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: "consumers.example.test",
		Dependencies: Dependencies{Components: []ComponentRequirement{{Identifier: "example.holder", Versions: ">=1.0"}}},
	})
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base-a", "uid-old", "test://missing-base-a", "", true, ComponentFinalizer),
		gateComponent("base-next", "uid-new", "test://base-next", nextDigest, false),
		gateComponent("zzz-holder", "uid-holder", "test://holder", holderDigest, true, ComponentFinalizer),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
		gateReleaseRecord(t, "uid-old"),
	)
	installProviderCreateReactor(client)
	resources := gateResources()
	writer := &write.Writer{Dynamic: client, Resources: resources}
	// The holder stood with no inventory before the pass.
	written := false
	refs := &gateReferenceGate{releaseErr: errors.New("injected judgement failure")}
	refs.onEnter = func() {
		record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-holder"))
		if err != nil {
			t.Errorf("read the holder inventory at the gate: %v", err)
			return
		}
		if !found {
			t.Error("the pass did not record the blocked deleting instance before the gate")
			return
		}
		written = true
		_ = record
	}
	gate.References = refs
	var published *Registry
	installer := &Installer{
		Dynamic:    client,
		Resources:  resources,
		Artifacts:  artifacts,
		Status:     writer,
		References: refs,
		Publish:    func(registry *Registry) { published = registry },
	}
	installation, err := installer.Install(ctx)
	if err == nil {
		t.Fatal("an unjudged release did not fail the pass")
	}
	if installation != nil {
		t.Fatal("an unjudged release returned an installation")
	}
	if published != nil {
		t.Fatal("an unjudged release published a projection")
	}
	if !written {
		t.Fatal("the gate was reached before the blocked instance was recorded")
	}
	if record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-holder")); err != nil {
		t.Fatalf("read the restored holder inventory: %v", err)
	} else if found && record.ServedFacts() {
		t.Fatalf("holder inventory = %+v, want the state that stood before the pass", record)
	}
	if record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-new")); err != nil {
		t.Fatalf("read the candidate inventory: %v", err)
	} else if found && record.ServedFacts() {
		t.Fatalf("candidate inventory = %+v, want no fact the pass did not publish", record)
	}
}

// KOSD-TC-111 / KOSD-C-48: a readable deleting instance without the KOS
// finalizer cannot be held, so it does not claim the identifier from the live
// candidate, and the dependency list of a target it used to serve follows the
// serving set rather than the inventory.
func gateComponents(t *testing.T, client *dynamicfake.FakeDynamicClient) []*unstructured.Unstructured {
	t.Helper()
	list, err := client.Resource(systemComponentResource).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list components: %v", err)
	}
	components := make([]*unstructured.Unstructured, 0, len(list.Items))
	for index := range list.Items {
		components = append(components, &list.Items[index])
	}
	return components
}

func TestGateDeclarations__a_readable_unholdable_instance_does_not_keep_the_identifier(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	oldDigest := classPackage(t, artifacts, "test://base-a", "example.base", gateBaseGroup, "Widget")
	nextDigest := classPackage(t, artifacts, "test://base-b", "example.base", gateReferrerGroup, "Gadget")
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("base-a", "uid-old", "test://base-a", oldDigest, true),
		gateComponent("base-b", "uid-new", "test://base-b", nextDigest, false),
	)
	resources := gateResources()
	if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-new"), Registered{
		Identifier: "example.base", Served: true, ServedKnown: true, Digest: nextDigest, EdgesRecorded: true,
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}); err != nil {
		t.Fatalf("write the candidate inventory: %v", err)
	}
	set, err := gate.declarations(ctx, gateComponents(t, client))
	if err != nil {
		t.Fatalf("read declarations: %v", err)
	}
	if !set.serving["base-b"] {
		t.Fatal("the live candidate lost the identifier to an instance the gate cannot hold")
	}
}

// KOSD-TC-111 / KOSD-C-29: a consumer whose capability requirement another
// serving component meets is no longer a dependent of the target.
func TestGateDeclarations__a_serving_substitute_removes_the_consumer_edge(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	targetDigest := capabilityPackage(t, artifacts, "test://target", "example.target", "network.policy")
	substituteDigest := capabilityPackage(t, artifacts, "test://substitute", "example.substitute", "network.policy")
	consumerDigest := packDeclaration(t, artifacts, "test://consumer", Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: "consumers.example.test",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: "network.policy", Versions: ">=v1"}}},
	})
	client, gate := newDeprovisionGate(t, artifacts,
		gateComponent("target", "uid-target", "test://target", targetDigest, true, ComponentFinalizer),
		gateComponent("substitute", "uid-substitute", "test://substitute", substituteDigest, false),
		gateComponent("consumer", "uid-consumer", "test://consumer", consumerDigest, false),
	)
	resources := gateResources()
	if err := writeRegistered(ctx, &write.Writer{Dynamic: client, Resources: resources}, api.SystemNamespace, types.UID("uid-substitute"), Registered{
		Identifier: "example.substitute", Served: true, ServedKnown: true, EdgesRecorded: true, Digest: substituteDigest,
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: "network.policy", Version: "v1", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	}); err != nil {
		t.Fatalf("write the substitute inventory: %v", err)
	}
	set, err := gate.declarations(ctx, gateComponents(t, client))
	if err != nil {
		t.Fatalf("read declarations: %v", err)
	}
	if !set.serving["substitute"] {
		t.Fatal("the substitute is not served, so the edge cannot be covered")
	}
	if dependents := componentDependents("target", set.edges, set.serving); len(dependents) != 0 {
		t.Fatalf("dependents = %+v, want the consumer covered by the serving substitute", dependents)
	}
	if dependents := componentDependents("target", set.edges, map[string]bool{}); len(dependents) == 0 {
		t.Fatal("the consumer edge disappeared without a serving substitute")
	}
}

// verifiedCondition reports whether the stored status still carries the
// verified-package condition, which a round with an unreadable package drops.
func verifiedCondition(component *unstructured.Unstructured) bool {
	conditions, err := storedConditions(component)
	if err != nil {
		return false
	}
	for _, condition := range conditions {
		if condition.Type == ConditionPackageVerified && condition.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

// markDeleting sets the deletion timestamp the way the API server does when the
// gate's finalizer keeps the object.
func markDeleting(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) {
	t.Helper()
	gvr := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}
	object, err := client.Tracker().Get(gvr, "", name)
	if err != nil {
		t.Fatalf("read component %s: %v", name, err)
	}
	component, ok := object.(*unstructured.Unstructured)
	if !ok {
		t.Fatalf("component %s has type %T", name, object)
	}
	deleting := component.DeepCopy()
	now := metav1.NewTime(time.Now().UTC())
	deleting.SetDeletionTimestamp(&now)
	if err := client.Tracker().Update(gvr, deleting, ""); err != nil {
		t.Fatalf("mark component %s deleting: %v", name, err)
	}
}

// KOSD-TC-111 / KOSD-C-102: a component that served while its inventory write
// failed, and then survived a round with an unreadable package, is not a
// component that never served. The pass keeps that fact on the object, so a
// later release does not write an empty abandonment manifest over data the
// component actually served.
func TestInstall__a_served_installation_survives_a_failed_record_and_an_unreadable_package(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	artifacts := MemoryArtifacts{}
	digest := classPackage(t, artifacts, "test://victim", "example.victim", gateBaseGroup, "Widget")
	client, _ := newDeprovisionGate(t, artifacts,
		gateComponent("victim", "uid-victim", "test://victim", digest, false, ComponentFinalizer),
	)
	installProviderCreateReactor(client)
	resources := gateResources()
	failing := true
	client.PrependReactor("patch", configMapResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clienttesting.PatchAction)
		if !ok || patch.GetPatchType() != types.ApplyPatchType || !failing {
			return false, nil, nil
		}
		if patch.GetName() != ContributionName("uid-victim") {
			return false, nil, nil
		}
		object := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &object.Object); err != nil {
			return false, nil, nil
		}
		encoded, _, _ := unstructured.NestedString(object.Object, "data", ContributionKey)
		if !bytes.Contains([]byte(encoded), []byte(`"served":true`)) {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("injected inventory failure"))
	})
	installer := installOver(client, artifacts)
	installer.References = &gateReferenceGate{}
	installer.Publish = func(*Registry) {}
	_ = resources

	// One round in which the component served and its inventory write failed.
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if record, found, err := readRegistered(ctx, client, api.SystemNamespace, types.UID("uid-victim")); err != nil {
		t.Fatalf("read the inventory: %v", err)
	} else if found && record.ServedFacts() {
		t.Fatalf("inventory = %+v, want the failed write to leave no served fact", record)
	}
	round := gateStoredComponent(t, client, "victim")
	if annotation := round.GetAnnotations()[AnnotationInstallationRecorded]; annotation == "" {
		t.Fatalf("no recorded installation: verified=%v annotations=%v status=%v", verifiedCondition(round), round.GetAnnotations(), round.Object["status"])
	}

	// The package becomes unreadable while the component is still alive, so the
	// pass rewrites the status without the verified condition.
	failing = false
	delete(artifacts, "test://victim")
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("the pass with the unreadable package failed: %v", err)
	}
	stored := gateStoredComponent(t, client, "victim")
	if annotation := stored.GetAnnotations()[AnnotationInstallationRecorded]; annotation == "" {
		t.Fatal("the unreadable round dropped the recorded installation")
	}
	if verifiedCondition(stored) {
		t.Fatal("the fixture did not rewrite the verified condition")
	}
	if residual, found := residualManifest(t, client, "uid-victim"); found {
		t.Fatalf("residuals = %+v, want no release while the component is alive", residual)
	}

	// The user deletes the component. Its history is not provably empty, so the
	// release stays closed and no empty manifest replaces the data.
	markDeleting(t, client, "victim")
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Create(ctx, gateReleaseRecord(t, "uid-victim"), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("record the release action: %v", err)
	}
	if _, err := installer.Install(ctx); err != nil {
		t.Fatalf("the deleting pass failed: %v", err)
	}
	if !deletionBlocked(t, client, "victim") {
		t.Fatal("a served installation with no provable history was released")
	}
	if residual, found := residualManifest(t, client, "uid-victim"); found {
		t.Fatalf("residuals = %+v, want no abandonment manifest for a served installation", residual)
	}
}
