// Package merged_serial_rounds verifies KOSD-AC-77's merge and serial rules: one
// controller never runs two rounds for the same object at once, changes that
// arrive during a round collapse into one pending round that reads the latest
// state, two controllers observing one object do not block each other, and
// disabling one leaves the other serving (KOSD-C-79, KOSD-C-80).
package merged_serial_rounds

import (
	"context"
	"sync"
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
	alphaExtension = "thirdparty.alpha"
	alphaComponent = "thirdparty-alpha"
	alphaGroup     = "alpha.example.test"
	alphaKind      = "Alpha"
	alphaResource  = "alphas"
	betaExtension  = "thirdparty.beta"
	betaComponent  = "thirdparty-beta"
	betaGroup      = "beta.example.test"
	betaKind       = "Beta"
	betaResource   = "betas"
	observed       = "shared"
	wait           = 45 * time.Second
)

// declaration returns one observing product with its own managed class.
func declaration(identifier, group, kind, resource string) extension.Declaration {
	return extension.Declaration{
		Identifier:       identifier,
		Version:          "1.0.0",
		FrameworkVersion: ">=1.0 <2.0",
		APIGroup:         group,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: group, Kind: kind, Resource: resource,
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      kind,
				Manages: []extension.GroupKind{{Group: group, Kind: kind}},
				Observes: []extension.GroupKind{{
					Group: api.Group, Kind: "Endpoint",
				}},
				Scope: extension.WriteScope{
					Groups: []string{group},
					Kinds:  []extension.GroupKind{{Group: group, Kind: kind}},
				},
			}},
		},
	}
}

// observedState records the endpoint host every round read.
type observedState struct {
	mu   sync.Mutex
	host map[string]int
}

func newObservedState() *observedState {
	return &observedState{host: map[string]int{}}
}

func (s *observedState) record(cluster *harness.Cluster, request reconcile.Request) {
	if request.Name != observed {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	endpoint, err := cluster.Dynamic.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: "v1beta1", Resource: "endpoints",
	}).Namespace(harness.Namespace).Get(ctx, observed, metav1.GetOptions{})
	if err != nil {
		return
	}
	host, _, _ := unstructured.NestedString(endpoint.Object, "spec", "host")
	s.mu.Lock()
	s.host[host]++
	s.mu.Unlock()
}

func (s *observedState) last() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make(map[string]int, len(s.host))
	for key, value := range s.host {
		copied[key] = value
	}
	return copied
}

// TestMergedSerialRounds__never_overlap_and_coalesce_two_changes runs two controllers against one
// observed endpoint and checks the round semantics.
func TestMergedSerialRounds__never_overlap_and_coalesce_two_changes(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, alphaGroup, "v1", alphaKind, alphaResource, true)
	cluster.InstallCRD(t, betaGroup, "v1", betaKind, betaResource, true)

	alphaContent, alphaDigest, err := extension.Pack(declaration(alphaExtension, alphaGroup, alphaKind, alphaResource), nil)
	if err != nil {
		t.Fatalf("pack the alpha extension: %v", err)
	}
	betaContent, betaDigest, err := extension.Pack(declaration(betaExtension, betaGroup, betaKind, betaResource), nil)
	if err != nil {
		t.Fatalf("pack the beta extension: %v", err)
	}
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(alphaComponent, "dist/alpha.tar.gz", alphaDigest)})
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(betaComponent, "dist/beta.tar.gz", betaDigest)})

	// Each controller manages one object so its activation is observable.
	createManaged(t, cluster, alphaGroup, alphaKind, alphaResource, "alpha-one")
	createManaged(t, cluster, betaGroup, betaKind, betaResource, "beta-one")

	alpha := harness.NewRecordedController()
	beta := harness.NewRecordedController()
	alphaSeen := newObservedState()
	betaSeen := newObservedState()
	alpha.OnRound(func(_ context.Context, request reconcile.Request) { alphaSeen.record(cluster, request) })
	beta.OnRound(func(_ context.Context, request reconcile.Request) { betaSeen.record(cluster, request) })
	source := func(result extension.ComponentResult, contribution extension.Controller) (reconcile.Reconciler, bool) {
		switch result.Identifier {
		case alphaExtension:
			return alpha, true
		case betaExtension:
			return beta, true
		}
		return nil, false
	}

	process := cluster.StartKernel(t, source, func(packages string) {
		harness.WritePackage(t, packages, "alpha", alphaContent)
		harness.WritePackage(t, packages, "beta", betaContent)
	})
	_ = process
	alpha.WaitForObject(t, "alpha-one", wait)
	beta.WaitForObject(t, "beta-one", wait)
	// A later managed round proves the sweep that seeded the observed class has
	// run; only changes after it are delivered (KOSD-C-79).
	createManaged(t, cluster, alphaGroup, alphaKind, alphaResource, "alpha-two")
	alpha.WaitForObject(t, "alpha-two", wait)

	endpoint := cluster.Create(t, harness.Endpoint(observed, nil, map[string]any{
		"kind": "http.host", "targetApp": "shared-app", "host": "v1",
	}))
	alpha.WaitForObject(t, observed, wait)
	beta.WaitForObject(t, observed, wait)
	if alpha.PeakConcurrency() != 1 || beta.PeakConcurrency() != 1 {
		t.Fatalf("rounds overlapped in one controller: alpha %d beta %d", alpha.PeakConcurrency(), beta.PeakConcurrency())
	}

	// Hold both controllers' next rounds, start both, then let only beta finish:
	// beta must complete its round for the same object while alpha is still
	// inside its round (KOSD-C-80). Holding both removes the race where beta
	// runs to completion before alpha's round starts.
	releaseAlpha := alpha.Hold(t)
	releaseBeta := beta.Hold(t)
	alphaBefore := len(alpha.Rounds())
	betaBefore := len(beta.Rounds())
	updateEndpoint(t, cluster, endpoint, "v2")
	alpha.WaitForRounds(t, alphaBefore+1, wait)
	beta.WaitForRounds(t, betaBefore+1, wait)
	alphaRounds := alpha.Rounds()
	betaRounds := beta.Rounds()
	blocked := alphaRounds[len(alphaRounds)-1]
	other := betaRounds[len(betaRounds)-1]
	if !blocked.Finished.IsZero() || !other.Finished.IsZero() {
		t.Fatal("a held round finished before its release")
	}
	releaseBeta()
	beta.WaitIdle(t, wait)
	other = beta.Rounds()[len(beta.Rounds())-1]
	if other.Finished.IsZero() {
		t.Fatalf("beta round = %+v did not finish", other)
	}
	if !other.Finished.After(blocked.Started) {
		t.Fatalf("beta round = %+v finished before alpha's round %+v began, want it to complete while that round is open", other, blocked)
	}

	// Two changes during alpha's open round collapse into one pending round.
	alphaDuring := len(alpha.Rounds())
	betaDuring := len(beta.Rounds())
	stored := cluster.Get(t, "v1beta1", "Endpoint", observed)
	updateHost(t, cluster, stored, "v3")
	stored = cluster.Get(t, "v1beta1", "Endpoint", observed)
	updateHost(t, cluster, stored, "v4")
	releaseAlpha()
	alpha.WaitForRounds(t, alphaDuring+1, wait)
	time.Sleep(12 * time.Second)
	if got := len(alpha.Rounds()); got != alphaDuring+1 {
		t.Fatalf("alpha rounds after the merge = %d, want exactly one pending round", got-alphaDuring)
	}
	if seen := alphaSeen.last(); seen["v4"] == 0 || seen["v3"] != 0 {
		t.Fatalf("alpha read hosts %v, want the round to read the latest state v4", seen)
	}
	_ = betaDuring

	// Disabling alpha leaves beta serving; the same class change reaches beta
	// and never alpha again.
	cluster.SetComponentDisabled(t, alphaComponent, true)
	waitDisabled(t, cluster, alphaComponent)
	alphaStopped := len(alpha.Rounds())
	betaStopped := len(beta.Rounds())
	stored = cluster.Get(t, "v1beta1", "Endpoint", observed)
	updateHost(t, cluster, stored, "v5")
	beta.WaitForRounds(t, betaStopped+1, wait)
	time.Sleep(12 * time.Second)
	if got := len(alpha.Rounds()); got != alphaStopped {
		t.Fatalf("alpha ran %d rounds after it was disabled", got-alphaStopped)
	}
	if alpha.PeakConcurrency() != 1 {
		t.Fatalf("alpha ran %d rounds at once", alpha.PeakConcurrency())
	}
}

// createManaged creates one managed object of an extension class.
func createManaged(t *testing.T, cluster *harness.Cluster, group, kind, resource, name string) {
	t.Helper()
	if _, err := cluster.ExtensionResource(group, "v1", resource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": group + "/v1",
			"kind":       kind,
			"metadata":   map[string]any{"name": name, "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "small"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
}

// updateEndpoint updates the observed endpoint from one fetched copy.
func updateEndpoint(t *testing.T, cluster *harness.Cluster, endpoint *unstructured.Unstructured, host string) {
	t.Helper()
	stored := cluster.Get(t, "v1beta1", "Endpoint", endpoint.GetName())
	updateHost(t, cluster, stored, host)
}

// updateHost writes one endpoint's host with its current resource version.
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

// waitDisabled waits until the kernel's install pass reports the component
// disabled, which is when its controllers stop (KOSD-C-28).
func waitDisabled(t *testing.T, cluster *harness.Cluster, name string) {
	t.Helper()
	harness.Eventually(t, wait, "the component to report disabled", func() bool {
		status := cluster.ComponentStatus(t, name)
		return status["phase"] == extension.PhaseDisabled
	})
}
