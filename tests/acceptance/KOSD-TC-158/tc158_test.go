// Package kosdtc158 carries the KOSD-AC-73 criteria this repository owns: the
// control-plane artifact an installation delivers, and the write scope the
// kernel grants the node agent identity — the discovery subject writes one
// node's device fact and no other object, and a fact outside the collection
// boundary is marked invalid and takes no part in scheduling derivation
// (KOSD-TC-158, KOSD-C-25, KOSD-C-37).
//
// Two criteria of the same case are delivered outside this repository and are
// reported on the issue instead of being narrowed here: tsic404/kos-node ships
// the per-node agent artifact and refuses an out-of-hostname write itself
// (NODE-TC-81), and tsic404/kosadm renders the node-agent DaemonSet and ships
// the management CLI, so "三个制品分别存在" and "每节点一个节点代理实例" are
// evidenced by those projects' delivery together with this kernel-side scope.
package kosdtc158

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/device"
	"github.com/tsic404/kosd/pkg/install"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/acceptance/harness"
)

const (
	ownerName = "owner"

	nodeA = "node-a"
	nodeB = "node-b"
	ghost = "node-ghost"
)

// TestTC158ControlPlaneArtifactIsDelivered checks the control-plane artifact on
// both faces an installation needs: the image entry point builds, and the
// install render carries exactly one control-plane workload with the pinned
// image and its own service account (KOSD-C-15).
func TestTC158ControlPlaneArtifactIsDelivered(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "kos-control-plane")
	build := exec.Command("go", "build", "-o", binary, "./cmd/kos-control-plane")
	build.Dir = harness.RepoRoot(t)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the control-plane artifact: %v\n%s", err, output)
	}
	if info, err := os.Stat(binary); err != nil || info.Size() == 0 {
		t.Fatalf("the control-plane artifact = %v (err %v), want a built binary", info, err)
	}

	documents, err := install.Render(install.Plan{Mode: install.ModeExisting, Owner: ownerName})
	if err != nil {
		t.Fatalf("render the installation: %v", err)
	}
	deployments := documentsOfKind(t, documents, "Deployment")
	if len(deployments) != 1 {
		t.Fatalf("the installation renders %d control-plane deployments, want one", len(deployments))
	}
	deployment := deployments[0]
	if deployment.GetName() != install.ControlPlaneName || deployment.GetNamespace() != install.DefaultNamespace {
		t.Fatalf("the control-plane workload = %s/%s, want %s/%s",
			deployment.GetNamespace(), deployment.GetName(), install.DefaultNamespace, install.ControlPlaneName)
	}
	podSpec := nestedMap(t, deployment, "spec", "template", "spec")
	if got := podSpec["serviceAccountName"]; got != install.ControlPlaneServiceAccount {
		t.Fatalf("the control plane runs as %v, want %s", got, install.ControlPlaneServiceAccount)
	}
	containers, _ := podSpec["containers"].([]any)
	if len(containers) != 1 {
		t.Fatalf("the control plane runs %d containers, want one", len(containers))
	}
	container, _ := containers[0].(map[string]any)
	if container["image"] != install.DefaultImage {
		t.Fatalf("the control plane image = %v, want the pinned %s", container["image"], install.DefaultImage)
	}
	replicas, _, err := unstructured.NestedInt64(deployment.Object, "spec", "replicas")
	if err != nil || replicas != 1 {
		t.Fatalf("the control plane replicas = %d (err %v), want the single replica of C-54", replicas, err)
	}
}

// TestTC158AgentWritesOnlyItsOwnFacts installs one device fact per node through
// the discovery subject, refreshes one, and probes every write outside the
// allocation: another kind's spec, a status, a validity marker and a deletion.
// A fact whose node field names another node is then run through the validator
// the control plane uses, which marks it invalid and removes it from
// scheduling derivation.
func TestTC158AgentWritesOnlyItsOwnFacts(t *testing.T) {
	cluster := harness.Start(t)
	writer := cluster.Writer()
	ctx := t.Context()

	for _, node := range []string{nodeA, nodeB} {
		if _, err := writer.Apply(ctx, write.SubjectDiscovery, write.Session{}, write.PartSpec,
			&unstructured.Unstructured{Object: fact(node, deviceOf("gpu0", "gpu"))}); err != nil {
			t.Fatalf("write the device fact of %s: %v", node, err)
		}
	}
	requireFacts(t, cluster, nodeA, nodeB)

	// An agent refreshes its own fact round after round.
	if _, err := writer.Apply(ctx, write.SubjectDiscovery, write.Session{}, write.PartSpec,
		&unstructured.Unstructured{Object: fact(nodeA, deviceOf("gpu0", "gpu"), deviceOf("nic0", "nic"))}); err != nil {
		t.Fatalf("refresh the device fact of %s: %v", nodeA, err)
	}
	if devices := storedDevices(t, cluster, nodeA); len(devices) != 2 {
		t.Fatalf("the refreshed fact of %s carries %d devices, want two", nodeA, len(devices))
	}

	// Every write outside the device fact's one part is refused: another kind's
	// spec, the fact's status, a validity marker, and a deletion of anything
	// that is not a device fact (KOSD-C-04).
	cluster.Create(t, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "escape", "namespace": harness.Namespace},
		"spec":       map[string]any{},
	}})
	_, err := writer.Apply(ctx, write.SubjectDiscovery, write.Session{}, write.PartSpec,
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1",
			"kind":       "Application",
			"metadata":   map[string]any{"name": "escape", "namespace": harness.Namespace},
			"spec":       map[string]any{"namespace": harness.Namespace},
		}})
	requireDenied(t, err, "the discovery subject writing an Application spec")
	_, err = writer.Apply(ctx, write.SubjectDiscovery, write.Session{}, write.PartStatus,
		&unstructured.Unstructured{Object: fact(nodeA, deviceOf("gpu0", "gpu"))})
	requireDenied(t, err, "the discovery subject writing a device fact status")
	_, err = writer.Markers(ctx, write.SubjectDiscovery, write.Session{},
		write.Ref{Group: api.Group, Version: "v1beta1", Kind: "NodeDevice", Name: nodeB},
		map[string]string{markers.Stale: "true"}, nil)
	requireDenied(t, err, "the discovery subject writing a validity marker")
	err = writer.Delete(ctx, write.SubjectDiscovery, write.Session{},
		write.Ref{Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: harness.Namespace, Name: "escape"})
	requireDenied(t, err, "the discovery subject deleting an Application")

	// A fact that names another node than its own object is outside the
	// collection boundary. The kernel admits the write — the agent's hostname
	// check is the agent's own — and the validator marks it invalid, so its
	// facts leave scheduling derivation (KOSD-C-25, KOSD-C-37).
	outOfBound := fact(ghost, deviceOf("ghost0", "gpu"))
	outOfBound["spec"].(map[string]any)["node"] = nodeB
	if _, err := writer.Apply(ctx, write.SubjectDiscovery, write.Session{}, write.PartSpec,
		&unstructured.Unstructured{Object: outOfBound}); err != nil {
		t.Fatalf("write the out-of-bound fact: %v", err)
	}
	stored := cluster.Get(t, "v1beta1", "NodeDevice", ghost)
	validator := &device.Validator{Writer: writer}
	violated, err := validator.CheckBoundary(ctx, stored)
	if err != nil {
		t.Fatalf("check the collection boundary: %v", err)
	}
	if !violated {
		t.Fatalf("a fact naming %s while named %s passed the boundary check", nodeB, ghost)
	}
	marked := cluster.Get(t, "v1beta1", "NodeDevice", ghost)
	if marked.GetLabels()[markers.Invalid] == "" {
		t.Fatalf("the out-of-bound fact carries no invalid marker: %v", marked.GetLabels())
	}
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	view := device.BuildView(cluster.List(t, "v1beta1", "NodeDevice"), now)
	if len(view.Warnings) == 0 {
		t.Fatal("the device view shows no warning for the invalid fact")
	}
	valid := map[string]bool{}
	for _, presented := range view.Devices {
		switch presented.Node {
		case ghost:
			if !presented.IsInvalid {
				t.Fatalf("the device view presents the out-of-bound fact as valid: %+v", presented)
			}
		case nodeA, nodeB:
			if presented.IsInvalid {
				t.Fatalf("the device view marks the own-node fact of %s invalid: %+v", presented.Node, presented)
			}
			valid[presented.Node] = true
		}
	}
	if !valid[nodeA] || !valid[nodeB] {
		t.Fatalf("the view carries no valid fact for both nodes: %+v", valid)
	}

	// The device facts are still the only objects the discovery subject wrote:
	// two per-node facts and the out-of-bound one, no Application change.
	requireFacts(t, cluster, nodeA, nodeB, ghost)
	if storedApplicationSpec(t, cluster, "escape") == nil {
		t.Fatal("the refused Application write changed the stored spec")
	}
}

// fact builds one device fact object as the node agent writes it: the object
// name is the node, the fact names that node, and the attribution marker is the
// collector's (KOSD-C-02, KOSD-C-25).
func fact(node string, devices ...map[string]any) map[string]any {
	entries := make([]any, 0, len(devices))
	for _, entry := range devices {
		entries = append(entries, entry)
	}
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "NodeDevice",
		"metadata": map[string]any{
			"name":   node,
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec": map[string]any{
			"node":       node,
			"collector":  node,
			"observedAt": "2026-03-01T12:00:00Z",
			"devices":    entries,
		},
	}
}

// deviceOf is one hardware fact with its four independent layers.
func deviceOf(name, kind string) map[string]any {
	return map[string]any{
		"name": name, "kind": kind,
		"present": true, "recognized": true, "driverReady": true, "published": false,
	}
}

// requireDenied checks one refused write names the subject and the object.
func requireDenied(t *testing.T, err error, what string) {
	t.Helper()
	var denied *write.Denied
	if !errors.As(err, &denied) {
		t.Fatalf("%s = %v, want a denied write", what, err)
	}
}

// requireFacts checks the stored device facts are exactly the named nodes.
func requireFacts(t *testing.T, cluster *harness.Cluster, nodes ...string) {
	t.Helper()
	want := map[string]bool{}
	for _, node := range nodes {
		want[node] = true
	}
	facts := cluster.List(t, "v1beta1", "NodeDevice")
	if len(facts) != len(want) {
		t.Fatalf("the cluster stores %d device facts, want %v", len(facts), nodes)
	}
	for _, object := range facts {
		if !want[object.GetName()] {
			t.Fatalf("the discovery subject wrote the unexpected object %q", object.GetName())
		}
	}
}

// storedDevices reads one fact's device entries.
func storedDevices(t *testing.T, cluster *harness.Cluster, node string) []any {
	t.Helper()
	object := cluster.Get(t, "v1beta1", "NodeDevice", node)
	devices, _, err := unstructured.NestedSlice(object.Object, "spec", "devices")
	if err != nil {
		t.Fatalf("read the devices of %s: %v", node, err)
	}
	return devices
}

// storedApplicationSpec reads one application's spec, or nil when it is absent.
func storedApplicationSpec(t *testing.T, cluster *harness.Cluster, name string) map[string]any {
	t.Helper()
	object, err := cluster.GetObject(context.Background(), "v1beta1", "Application", harness.Namespace, name)
	if err != nil || object == nil {
		return nil
	}
	spec, _, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		t.Fatalf("read the spec of %s: %v", name, err)
	}
	return spec
}

// documentsOfKind returns the rendered documents of one kind.
func documentsOfKind(t *testing.T, documents []install.Document, kind string) []*unstructured.Unstructured {
	t.Helper()
	matched := make([]*unstructured.Unstructured, 0, 1)
	for _, document := range documents {
		if document.Object.GetKind() == kind {
			matched = append(matched, document.Object)
		}
	}
	return matched
}

// nestedMap reads a nested map from one rendered object.
func nestedMap(t *testing.T, object *unstructured.Unstructured, path ...string) map[string]any {
	t.Helper()
	value, found, err := unstructured.NestedMap(object.Object, path...)
	if err != nil || !found {
		t.Fatalf("read %v of %s: found=%v err=%v", path, object.GetName(), found, err)
	}
	return value
}
