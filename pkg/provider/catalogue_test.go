package provider

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/conformance"
)

// TestCatalogue__reports_only_the_effective_set_with_its_verified_state covers
// KOSD-TC-38 / KOSD-AC-19 and KOSD-TC-42 / KOSD-AC-20: the comparison input is
// the status's effective set (a blocked withdrawal keeps the old set in
// service), each entry carries its KOS run's verification state, and the list is
// ordered by name and version.
func TestCatalogue__reports_only_the_effective_set_with_its_verified_state(t *testing.T) {
	durable := true
	volume := v1beta1.ProviderCapability{
		Name:       "storage.volume",
		Version:    "v1",
		Scope:      v1beta1.CapabilityScopeCluster,
		Guarantees: []v1beta1.CapabilityGuarantee{{Key: "durable", Bool: &durable}},
	}
	snapshot := v1beta1.ProviderCapability{
		Name:       "storage.snapshot",
		Version:    "v1",
		Scope:      v1beta1.CapabilityScopeNode,
		Guarantees: []v1beta1.CapabilityGuarantee{{Key: "isolation", Enum: "host"}},
	}
	endpoint := v1beta1.ProviderCapability{Name: "network.http-endpoint", Version: "v1", Scope: v1beta1.CapabilityScopeCluster}
	// The withdrawn declaration keeps the published volume in the effective set
	// but must not erase the status of what is still served.
	storage := providerObject("builtin-storage", v1beta1.ProviderSpec{
		ComponentRef: "builtin-storage", Version: "1.0.0",
		Capabilities: []v1beta1.ProviderCapability{volume, snapshot, endpoint},
	}, &v1beta1.ProviderStatus{
		Capabilities: []v1beta1.ProviderCapabilityResult{
			{Name: "storage.volume", Version: "v1", State: conformance.StateVerified, Source: conformance.SourceKOS},
			{Name: "storage.snapshot", Version: "v1", State: conformance.StateUnverified, Reason: conformance.ReasonNotRun},
		},
		EffectiveCapabilities: []v1beta1.ProviderCapability{volume, snapshot, endpoint},
	})
	_, writer := providerWriter(t, storage)

	capabilities, err := NewCatalogue(writer).Capabilities(context.Background())
	if err != nil {
		t.Fatalf("read the catalogue: %v", err)
	}
	if len(capabilities) != 3 {
		t.Fatalf("catalogue = %+v, want three capabilities", capabilities)
	}
	wantOrder := []string{"network.http-endpoint", "storage.snapshot", "storage.volume"}
	for index, want := range wantOrder {
		if capabilities[index].Name != want {
			t.Fatalf("catalogue[%d] = %s, want %s", index, capabilities[index].Name, want)
		}
	}
	byName := map[string]bool{}
	for _, capability := range capabilities {
		byName[capability.Name] = capability.Verified
	}
	if !byName["storage.volume"] || byName["storage.snapshot"] || byName["network.http-endpoint"] {
		t.Fatalf("verification = %v, want only the verified volume capability", byName)
	}
	if capabilities[0].Scope != v1beta1.CapabilityScopeCluster {
		t.Fatalf("endpoint scope = %q, want cluster", capabilities[0].Scope)
	}
	isolation := capabilities[1].Guarantees["isolation"]
	if isolation.Enum != "host" {
		t.Fatalf("snapshot isolation guarantee = %+v, want enum host", isolation)
	}
	volumeGuarantee := capabilities[2].Guarantees["durable"]
	if volumeGuarantee.Bool == nil || !*volumeGuarantee.Bool {
		t.Fatalf("volume durable guarantee = %+v, want true", volumeGuarantee)
	}
}

// TestCatalogue__reports_nothing_before_it_has_a_write_path covers KOSD-TC-38's
// empty assembly:
// assembly: a control plane built without a cluster read answers an empty
// comparison input instead of failing the application round.
func TestCatalogue__reports_nothing_before_it_has_a_write_path(t *testing.T) {
	capabilities, err := NewCatalogue(nil).Capabilities(context.Background())
	if err != nil {
		t.Fatalf("read the empty catalogue: %v", err)
	}
	if len(capabilities) != 0 {
		t.Fatalf("empty catalogue = %+v, want none", capabilities)
	}
}

// TestCatalogue__returns_a_list_failure_instead_of_a_partial_view covers
// KOSD-TC-38's failure half: a provider list the process cannot read is reported, so an
// application is not judged against a truncated capability set.
func TestCatalogue__returns_a_list_failure(t *testing.T) {
	client, writer := providerWriter(t)
	client.PrependReactor("list", "providers", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list providers: connection refused")
	})
	capabilities, err := NewCatalogue(writer).Capabilities(context.Background())
	if err == nil || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("catalogue = %+v (err %v), want the list failure", capabilities, err)
	}
}

// TestStatusCapabilities__keeps_the_effective_set_when_the_declaration_shrank
// covers KOSD-TC-42's projection rule directly: only EffectiveCapabilities contribute, and
// a capability with no result is unverified rather than absent (C-48).
func TestStatusCapabilities__keeps_the_effective_set_when_the_declaration_shrank(t *testing.T) {
	served := v1beta1.ProviderCapability{Name: "storage.volume", Version: "v1"}
	unverified := v1beta1.ProviderCapability{Name: "storage.snapshot", Version: "v1"}
	status := v1beta1.ProviderStatus{
		Capabilities: []v1beta1.ProviderCapabilityResult{
			{Name: "storage.volume", Version: "v1", State: conformance.StateVerified},
		},
		EffectiveCapabilities: []v1beta1.ProviderCapability{served, unverified},
	}
	capabilities := StatusCapabilities(status)
	if len(capabilities) != 2 {
		t.Fatalf("capabilities = %+v, want the two effective entries", capabilities)
	}
	if !capabilities[0].Verified {
		t.Fatalf("the verified effective capability is unverified: %+v", capabilities[0])
	}
	if capabilities[1].Verified {
		t.Fatalf("a capability with no result reported verified: %+v", capabilities[1])
	}
	declaredOnly := []v1beta1.Provider{{
		ObjectMeta: metav1.ObjectMeta{Name: "declaring"},
		Spec:       v1beta1.ProviderSpec{Capabilities: []v1beta1.ProviderCapability{unverified}},
	}}
	if projection := Capabilities(declaredOnly); len(projection) != 0 {
		t.Fatalf("a declaration nobody serves reached the comparison: %+v", projection)
	}
}

// TestStatusCapabilities__drops_a_status_entry_with_no_effective_capability
// covers KOSD-TC-42's other direction: a stale result of a withdrawn capability does not
// re-add it to the comparison input.
func TestStatusCapabilities__drops_a_status_entry_with_no_effective_capability(t *testing.T) {
	status := v1beta1.ProviderStatus{
		Capabilities: []v1beta1.ProviderCapabilityResult{{
			Name: "storage.volume", Version: "v1", State: conformance.StateVerified,
		}},
	}
	if capabilities := StatusCapabilities(status); len(capabilities) != 0 {
		t.Fatalf("a withdrawn capability's stale result reached the comparison: %+v", capabilities)
	}
}
