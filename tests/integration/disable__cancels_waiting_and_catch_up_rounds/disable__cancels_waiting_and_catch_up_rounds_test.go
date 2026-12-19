// Package disable verifies KOSD-AC-77: a round already running finishes, a
// change queued during it does not run after the component is disabled (the
// waiting and catch-up rounds are cancelled), the disabled period is not
// replayed on re-enable, and re-enable first reconciles each managed object
// exactly once (KOSD-C-79, KOSD-C-80).
package disable

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	gammaExtension = "thirdparty.gamma"
	gammaComponent = "thirdparty-gamma"
	gammaGroup     = "gamma.example.test"
	gammaKind      = "Gamma"
	gammaResource  = "gammas"
	observed       = "watched"
	wait           = 45 * time.Second
)

// declaration contributes one managed class and a controller that observes the
// kernel Endpoint class.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier:       gammaExtension,
		Version:          "1.0.0",
		FrameworkVersion: ">=1.0 <2.0",
		APIGroup:         gammaGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: gammaGroup, Kind: gammaKind, Resource: gammaResource,
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      gammaKind,
				Manages: []extension.GroupKind{{Group: gammaGroup, Kind: gammaKind}},
				Observes: []extension.GroupKind{{
					Group: api.Group, Kind: "Endpoint",
				}},
				Scope: extension.WriteScope{
					Groups: []string{gammaGroup},
					Kinds:  []extension.GroupKind{{Group: gammaGroup, Kind: gammaKind}},
				},
			}},
		},
	}
}

// TestDisable__cancels_waiting_and_catch_up_rounds holds a round open, changes
// the observed object, disables the component before the round ends, and checks
// the pending round is dropped; re-enable then reconciles the managed object
// once and does not replay the observed change.
func TestDisable__cancels_waiting_and_catch_up_rounds(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, gammaGroup, "v1", gammaKind, gammaResource, true)

	content, digest, err := extension.Pack(declaration(), nil)
	if err != nil {
		t.Fatalf("pack the gamma extension: %v", err)
	}
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(gammaComponent, "dist/gamma.tar.gz", digest)})
	if _, err := cluster.ExtensionResource(gammaGroup, "v1", gammaResource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": gammaGroup + "/v1",
			"kind":       gammaKind,
			"metadata":   map[string]any{"name": "managed-one", "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "small"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the managed object: %v", err)
	}

	recorder := harness.NewRecordedController()
	source := func(result extension.ComponentResult, contribution extension.Controller) (reconcile.Reconciler, bool) {
		if result.Identifier == gammaExtension {
			return recorder, true
		}
		return nil, false
	}
	process := cluster.StartKernel(t, source, func(packages string) {
		harness.WritePackage(t, packages, "gamma", content)
	})
	_ = process
	recorder.WaitForObject(t, "managed-one", wait)
	// A later managed round proves the sweep that seeded the observed class has
	// run; only changes after it are delivered (KOSD-C-79).
	createManaged(t, cluster, "managed-two")
	recorder.WaitForObject(t, "managed-two", wait)

	// Trigger one observed round and hold it open.
	release := recorder.Hold(t)
	endpoint := cluster.Create(t, harness.Endpoint(observed, nil, map[string]any{
		"kind": "http.host", "targetApp": "watched-app", "host": "v1",
	}))
	held := recorder.WaitForObject(t, observed, wait)
	if !held.Finished.IsZero() {
		t.Fatal("the held round finished before the component was disabled")
	}

	// Two changes arrive while the round is open; they would otherwise become
	// one catch-up round after it.
	updateHost(t, cluster, endpoint, "v2")
	stored := cluster.Get(t, "v1beta1", "Endpoint", observed)
	updateHost(t, cluster, stored, "v3")

	// Disable before the round ends. The component status is written before
	// the install pass unregisters the controller, so the round's cancelled
	// context — not the status — is the point that proves the loop is gone
	// (KOSD-C-80). Record the count before releasing: a catch-up round that
	// ran after the release would then be visible as a new round.
	cluster.SetComponentDisabled(t, gammaComponent, true)
	waitPhase(t, cluster, gammaComponent, extension.PhaseDisabled)
	recorder.WaitCanceled(t, wait)
	before := len(recorder.Rounds())
	release()
	recorder.WaitIdle(t, wait)
	time.Sleep(12 * time.Second)
	if got := len(recorder.Rounds()); got != before {
		t.Fatalf("rounds after disabling = %v, want no waiting or catch-up round", recorder.Rounds())
	}

	// The round that was already running finished normally.
	heldRounds := 0
	for _, round := range recorder.Rounds() {
		if round.Kind != "Endpoint" || round.Name != observed {
			continue
		}
		heldRounds++
		if round.Finished.IsZero() {
			t.Fatalf("the held round did not finish: %+v", round)
		}
	}
	if heldRounds != 1 {
		t.Fatalf("observed rounds after the round finished = %d, want the one held round", heldRounds)
	}

	// Re-enable: the managed object is reconciled once, the observed changes
	// made while disabled are not replayed.
	cluster.SetComponentDisabled(t, gammaComponent, false)
	waitPhase(t, cluster, gammaComponent, extension.PhaseReady)
	recorder.WaitForRounds(t, before+2, wait)
	time.Sleep(12 * time.Second)
	rounds := recorder.Rounds()
	if got := len(rounds); got != before+2 {
		t.Fatalf("rounds after re-enable = %v, want one round per managed object", rounds)
	}
	names := map[string]bool{}
	for _, round := range rounds[before:] {
		if round.Kind != gammaKind {
			t.Fatalf("re-enable round = %s/%s, want the managed class", round.Kind, round.Name)
		}
		names[round.Name] = true
	}
	if !names["managed-one"] || !names["managed-two"] {
		t.Fatalf("re-enable rounds = %v, want each managed object once", rounds[before:])
	}

	// A new change after re-enable is delivered again.
	updateHost(t, cluster, cluster.Get(t, "v1beta1", "Endpoint", observed), "v4")
	recorder.WaitForRounds(t, before+3, wait)
}

// createManaged creates one more object of the controller's managed class.
func createManaged(t *testing.T, cluster *harness.Cluster, name string) {
	t.Helper()
	if _, err := cluster.ExtensionResource(gammaGroup, "v1", gammaResource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": gammaGroup + "/v1",
			"kind":       gammaKind,
			"metadata":   map[string]any{"name": name, "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "marker"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the managed object %s: %v", name, err)
	}
}

// updateHost updates one endpoint's host with its current resource version.
func updateHost(t *testing.T, cluster *harness.Cluster, endpoint *unstructured.Unstructured, host string) {
	t.Helper()
	if err := unstructured.SetNestedField(endpoint.Object, host, "spec", "host"); err != nil {
		t.Fatalf("set the endpoint host: %v", err)
	}
	if _, err := cluster.Dynamic.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: "v1beta1", Resource: "endpoints",
	}).Namespace(harness.Namespace).Update(context.Background(), endpoint, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update the endpoint to %s: %v", host, err)
	}
}

// waitPhase waits until the kernel's install pass reports the component phase.
func waitPhase(t *testing.T, cluster *harness.Cluster, name, phase string) {
	t.Helper()
	harness.Eventually(t, wait, "the component to report "+phase, func() bool {
		return cluster.ComponentStatus(t, name)["phase"] == phase
	})
}
