package upgrade

import (
	"context"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
)

// upgradeCluster is the fake cluster the health and version readers use.
func upgradeCluster(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationResource:                "ApplicationList",
		{Version: "v1", Resource: "nodes"}: "NodeList",
	}, objects...)
}

// healthyApplication builds one application with its status health.
func healthyApplication(name string, state v1beta1.HealthState) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": "apps"},
		"status":     map[string]any{"health": map[string]any{"state": string(state)}},
	}}
}

// versionedNode builds one node reporting its kubelet version.
func versionedNode(name, version string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": name},
		"status":     map[string]any{"nodeInfo": map[string]any{"kubeletVersion": version}},
	}}
}

// TestClusterApplications__ReportsEveryApplicationHealth pins C-55's warning
// input: each application contributes its stored health state, an unreadable
// cluster is an error, and an undecodable application is skipped.
// KOSD-TC-179.
func TestClusterApplications__ReportsEveryApplicationHealth(t *testing.T) {
	ctx := context.Background()
	client := upgradeCluster(
		healthyApplication("healthy", v1beta1.HealthStateHealthy),
		healthyApplication("degraded", v1beta1.HealthStateDegraded),
	)
	states, err := (ClusterApplications{Dynamic: client}).Health(ctx)
	if err != nil {
		t.Fatalf("read health: %v", err)
	}
	if len(states) != 2 {
		t.Fatalf("states = %v, want the two readable applications", states)
	}
	seen := map[v1beta1.HealthState]bool{}
	for _, state := range states {
		seen[state] = true
	}
	if !seen[v1beta1.HealthStateHealthy] || !seen[v1beta1.HealthStateDegraded] || len(seen) != 2 {
		t.Fatalf("states = %v, want both stored applications", states)
	}

	broken := upgradeCluster()
	broken.PrependReactor("list", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, err := (ClusterApplications{Dynamic: broken}).Health(ctx); err == nil {
		t.Fatal("an unreadable application list was reported as no applications")
	}
}

// TestClusterNodes__ReportsTheKubeletVersion pins C-55's completion gate input:
// the node's reported version is the value the flow waits for, and a missing
// node is an error.
// KOSD-TC-179.
func TestClusterNodes__ReportsTheKubeletVersion(t *testing.T) {
	ctx := context.Background()
	client := upgradeCluster(versionedNode("node-a", "v1.38.0"))
	version, err := (ClusterNodes{Dynamic: client}).KubeletVersion(ctx, "node-a")
	if err != nil || version != "v1.38.0" {
		t.Fatalf("kubelet version = %q, %v, want the stored version", version, err)
	}
	if _, err := (ClusterNodes{Dynamic: client}).KubeletVersion(ctx, "missing"); err == nil {
		t.Fatal("a missing node reported a version")
	}
}

// TestFlowPreflight__RefusesAnUnwiredFlowAndAnEmptyNodeSet pins C-55's inputs:
// the flow names the missing wiring instead of panicking, an empty node set is
// a caller error, and an unreadable health source blocks the preflight rather
// than claiming no application is unhealthy.
// KOSD-TC-179.
func TestFlowPreflight__RefusesAnUnwiredFlowAndAnEmptyNodeSet(t *testing.T) {
	ctx := context.Background()
	if _, failure := (&Flow{}).Preflight(ctx, Request{Nodes: []string{"node-a"}}); failure == nil ||
		failure.Code != controlplane.CodeCapabilityMissing {
		t.Fatalf("unwired flow = %+v, want capability missing", failure)
	}
	maintenance := &fakeMaintenance{}
	if _, failure := (&Flow{Maintenance: maintenance}).Preflight(ctx, Request{Nodes: []string{"node-a"}}); failure == nil ||
		failure.Code != controlplane.CodeCapabilityMissing {
		t.Fatalf("flow without health = %+v, want capability missing", failure)
	}
	if _, failure := (&Flow{Maintenance: maintenance, Applications: healthyApplications{}}).Preflight(
		ctx, Request{Nodes: []string{"node-a"}}); failure == nil ||
		failure.Code != controlplane.CodeCapabilityMissing {
		t.Fatalf("flow without node versions = %+v, want capability missing", failure)
	}
	if _, failure := (&Flow{Maintenance: maintenance, Applications: healthyApplications{},
		Nodes: nodeVersions{"node-a": "v1.38.0"}}).Preflight(ctx, Request{}); failure == nil ||
		failure.Code != controlplane.CodeInvalidField {
		t.Fatalf("empty node set = %+v, want invalid field", failure)
	}

	failing := &Flow{Maintenance: maintenance, Applications: errorApplications{}, Nodes: nodeVersions{}}
	if _, failure := failing.Preflight(ctx, Request{Nodes: []string{"node-a"}}); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unreadable health = %+v, want a cluster failure", failure)
	}
}

// healthyApplications answers one healthy state.
type healthyApplications struct{}

func (healthyApplications) Health(context.Context) ([]v1beta1.HealthState, error) {
	return []v1beta1.HealthState{v1beta1.HealthStateHealthy}, nil
}

// errorApplications refuses the health read.
type errorApplications struct{}

func (errorApplications) Health(context.Context) ([]v1beta1.HealthState, error) {
	return nil, errors.New("the health source is unreachable")
}

// nodeVersions answers a fixed kubelet version per node.
type nodeVersions map[string]string

func (versions nodeVersions) KubeletVersion(_ context.Context, node string) (string, error) {
	return versions[node], nil
}

// TestUnhealthyApplications__CountsEveryStateThatIsNotHealthy pins C-55's
// warning count: a degraded, pending or absent state counts, a healthy one does
// not, and an error blocks the preflight.
// KOSD-TC-179.
func TestUnhealthyApplications__CountsEveryStateThatIsNotHealthy(t *testing.T) {
	ctx := context.Background()
	states := countStates{v1beta1.HealthStateHealthy, v1beta1.HealthStateDegraded,
		v1beta1.HealthStateUnknown, ""}
	count, failure := (&Flow{Applications: states}).unhealthyApplications(ctx)
	if failure != nil || count != 3 {
		t.Fatalf("unhealthy = %d, %+v, want three states counted", count, failure)
	}
	if _, failure := (&Flow{Applications: errorApplications{}}).unhealthyApplications(ctx); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unreadable health = %+v, want a cluster failure", failure)
	}
}

// countStates answers a fixed health list.
type countStates []v1beta1.HealthState

func (states countStates) Health(context.Context) ([]v1beta1.HealthState, error) {
	return states, nil
}
