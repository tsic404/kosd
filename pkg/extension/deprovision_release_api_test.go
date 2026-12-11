package extension

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// releaseRequest sends one component release through the control plane's own
// action endpoint (KOSD-C-102), so a case checks the answer a client sees.
func releaseRequest(t *testing.T, server *controlplane.Server, name string) *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := json.Marshal(map[string]any{
		"kind":   "SystemComponent",
		"name":   name,
		"action": write.ComponentReleaseAction,
	})
	if err != nil {
		t.Fatalf("encode the release: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/action-requests", bytes.NewReader(encoded))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// KOSD-TC-111 / KOSD-C-102: the release endpoint refuses a substitute the
// projection does not serve, names the dependent, writes no action record, and
// accepts it once the projection carries the component.
func TestComponentRelease__refuses_a_substitute_the_projection_does_not_serve(t *testing.T) {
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
				Name: capability, Version: "v1", Scope: "cluster",
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: "cluster",
			}}}},
			EdgesRecorded: true,
		}),
	)
	projection := &Registry{}
	gate.Served = func() *Registry { return projection }
	server, err := controlplane.New(controlplane.Config{Dynamic: client, ComponentRelease: gate})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	t.Cleanup(server.Close)

	recorder := releaseRequest(t, server, "base")
	if recorder.Code == http.StatusAccepted {
		t.Fatalf("release = %d, want a refusal while the projection serves nothing", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "consumer") {
		t.Fatalf("refusal body = %s, want the dependent named", recorder.Body)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a refused release wrote the action record (err %v)", err)
	}

	published, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
	)
	installation, err := installOver(published, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the substitute: %v", err)
	}
	projection = installation.Registry()
	recorder = releaseRequest(t, server, "base")
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("release = %d %s, want 202 once the projection serves the substitute", recorder.Code, recorder.Body)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); err != nil {
		t.Fatalf("the accepted release wrote no action record: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-101: the projection belongs to one install instance, so
// a candidate carrying the same extension identifier but another UID is not
// online; the release is refused until the projected instance is this one.
func TestComponentRelease__refuses_a_projection_of_another_instance(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := packDeclaration(t, artifacts, "test://alt", Declaration{
		Identifier: "example.alt", Version: "1.0.0", APIGroup: gateReferrerGroup,
		Contributions: Contributions{
			ObjectClasses: []ObjectClass{{
				Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v1", Scope: "cluster",
			}}},
		},
	})
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: "consumers.example.test",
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
				Name: capability, Version: "v1", Scope: "cluster",
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{
				ObjectClasses: []ObjectClass{{
					Group: gateReferrerGroup, Kind: "Gadget", Resource: "gadgets",
					Versions: []string{"v1"}, Namespaced: true,
				}},
				Capabilities: CapabilityContributions{Items: []Capability{{
					Name: capability, Version: "v1", Scope: "cluster",
				}}},
			},
			EdgesRecorded: true,
		}),
	)
	// Another instance of the same extension publishes its class under its own UID.
	other, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt-other", "uid-alt-other", "test://alt", altDigest, false),
	)
	otherInstallation, err := installOver(other, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the other instance: %v", err)
	}
	projection := otherInstallation.Registry()
	gate.Served = func() *Registry { return projection }
	server, err := controlplane.New(controlplane.Config{Dynamic: client, ComponentRelease: gate})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	t.Cleanup(server.Close)

	recorder := releaseRequest(t, server, "base")
	if recorder.Code == http.StatusAccepted {
		t.Fatalf("release = %d, want a refusal while the projection belongs to another instance", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "consumer") {
		t.Fatalf("refusal body = %s, want the dependent named", recorder.Body)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a refused release wrote the action record (err %v)", err)
	}

	// The candidate's own instance is projected: the same record is accepted.
	own, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
	)
	ownInstallation, err := installOver(own, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the candidate: %v", err)
	}
	projection = ownInstallation.Registry()
	recorder = releaseRequest(t, server, "base")
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("release = %d %s, want 202 for the projected instance", recorder.Code, recorder.Body)
	}
}

// KOSD-TC-111 / KOSD-C-101: a capability-only candidate is a substitute only
// when the projection serves the capability from its own instance and the
// package it declares now.
func TestComponentRelease__refuses_a_capability_projection_of_another_instance(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := packDeclaration(t, artifacts, "test://alt", Declaration{
		Identifier: "example.alt", Version: "1.0.0", APIGroup: "alt.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	olderDigest := packDeclaration(t, artifacts, "test://alt-older", Declaration{
		Identifier: "example.alt", Version: "0.9.0", APIGroup: "alt.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: "consumers.example.test",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v2"}}},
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
				Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	projection := &Registry{}
	gate.Served = func() *Registry { return projection }
	server, err := controlplane.New(controlplane.Config{Dynamic: client, ComponentRelease: gate})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	t.Cleanup(server.Close)
	refuse := func(label string) {
		t.Helper()
		recorder := releaseRequest(t, server, "base")
		if recorder.Code == http.StatusAccepted {
			t.Fatalf("%s: release = %d, want a refusal", label, recorder.Code)
		}
		if !strings.Contains(recorder.Body.String(), "consumer") {
			t.Fatalf("%s: refusal body = %s, want the dependent named", label, recorder.Body)
		}
		if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
			Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("%s: a refused release wrote the action record (err %v)", label, err)
		}
	}

	// Another instance of the same identifier serves the capability.
	other, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt", "uid-alt-other", "test://alt", altDigest, false),
	)
	otherInstallation, err := installOver(other, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the other instance: %v", err)
	}
	projection = otherInstallation.Registry()
	refuse("another instance")

	// The same instance, but the projection serves an older build.
	older, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt", "uid-alt", "test://alt-older", olderDigest, false),
	)
	olderInstallation, err := installOver(older, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the older build: %v", err)
	}
	projection = olderInstallation.Registry()
	refuse("older build")

	// The declared package is the one served: the release is accepted.
	own, _ := newDeprovisionGate(t, artifacts,
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
	)
	ownInstallation, err := installOver(own, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install the candidate: %v", err)
	}
	projection = ownInstallation.Registry()
	recorder := releaseRequest(t, server, "base")
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("release = %d %s, want 202 for the served package", recorder.Code, recorder.Body)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); err != nil {
		t.Fatalf("the accepted release wrote no action record: %v", err)
	}
}

// KOSD-TC-111 / KOSD-C-28: a projection that does not name the candidate's
// package is not enough, and two instances serving the same capability version
// do not hide the candidate.
func TestComponentRelease__needs_the_candidate_package_in_the_projection(t *testing.T) {
	t.Parallel()

	const capability = "network.policy"
	artifacts := MemoryArtifacts{}
	altDigest := packDeclaration(t, artifacts, "test://alt", Declaration{
		Identifier: "example.alt", Version: "1.0.0", APIGroup: "alt.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	consumerContent, consumerDigest, err := Pack(Declaration{
		Identifier: "example.consumer", Version: "1.0.0", APIGroup: "consumers.example.test",
		Dependencies: Dependencies{Capabilities: []CapabilityRequirement{{Name: capability, Versions: ">=v2"}}},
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
				Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
		gateInventory(t, "uid-alt", Registered{
			Identifier: "example.alt",
			Digest:     altDigest,
			Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
				Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
			}}}},
			EdgesRecorded: true,
		}),
	)
	projection := &Registry{}
	gate.Served = func() *Registry { return projection }
	server, err := controlplane.New(controlplane.Config{Dynamic: client, ComponentRelease: gate})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	t.Cleanup(server.Close)
	refuse := func(label string) {
		t.Helper()
		recorder := releaseRequest(t, server, "base")
		if recorder.Code == http.StatusAccepted {
			t.Fatalf("%s: release = %d, want a refusal", label, recorder.Code)
		}
		if !strings.Contains(recorder.Body.String(), "consumer") {
			t.Fatalf("%s: refusal body = %s, want the dependent named", label, recorder.Body)
		}
		if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
			Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("%s: a refused release wrote the action record (err %v)", label, err)
		}
	}
	key := capabilityKey(capability, "v2")

	// The projection serves the capability from the candidate, but names no
	// package for it.
	projection = &Registry{
		identifiers:      map[string]bool{"example.alt": true},
		capabilityOwners: map[string][]ServedCapability{key: {{UID: "uid-alt"}}},
	}
	refuse("no package digest")

	// Two real instances serve the same capability version: the projection is
	// built by an install pass over both, so the release target's own entry must
	// not hide the candidate's.
	bothBaseDigest := packDeclaration(t, artifacts, "test://base", Declaration{
		Identifier: "example.base", Version: "1.0.0", APIGroup: "base.example.test",
		Contributions: Contributions{Capabilities: CapabilityContributions{Items: []Capability{{
			Name: capability, Version: "v2", Scope: v1beta1.CapabilityScopeCluster,
		}}}},
	})
	both, _ := newDeprovisionGate(t, artifacts,
		gateComponent("base", "uid-base", "test://base", bothBaseDigest, false),
		gateComponent("alt", "uid-alt", "test://alt", altDigest, false),
	)
	bothInstallation, err := installOver(both, artifacts).Install(context.Background())
	if err != nil {
		t.Fatalf("install both providers: %v", err)
	}
	if owners := bothInstallation.Registry().CapabilityServedBy(capability, "v2"); len(owners) != 2 {
		t.Fatalf("projection owners = %+v, want both instances serving the capability", owners)
	}
	projection = bothInstallation.Registry()
	recorder := releaseRequest(t, server, "base")
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("release = %d %s, want 202 when the candidate's package is served beside the target", recorder.Code, recorder.Body)
	}
	if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
		Get(context.Background(), write.ComponentReleaseRecord("uid-base"), metav1.GetOptions{}); err != nil {
		t.Fatalf("the accepted release wrote no action record: %v", err)
	}
}
