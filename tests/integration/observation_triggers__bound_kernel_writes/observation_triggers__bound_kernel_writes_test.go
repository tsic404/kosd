// Package observation_triggers verifies KOSD-AC-76: an extension controller is triggered
// by the kernel classes it declares as its observation set, is not triggered by
// a class it did not declare, and observing grants no write permission
// (KOSD-C-78, KOSD-C-79).
package observation_triggers

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	observerExtension = "thirdparty.observer"
	observerGroup     = "observer.example.test"
	observerKind      = "Widget"
	observerResource  = "widgets"
	observerComponent = "observer"
	controllerID      = "observer"
	// wait bounds one delivery: the kernel sweeps every ten seconds, so two
	// periods leave room for the install pass that precedes the first sweep.
	wait = 40 * time.Second
)

// declaration contributes one own object class and one controller that manages
// it while observing the kernel Endpoint class (KOSD-C-78).
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: observerExtension,
		Version:    "1.0.0",
		APIGroup:   observerGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: observerGroup, Kind: observerKind, Resource: observerResource,
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      controllerID,
				Manages: []extension.GroupKind{{Group: observerGroup, Kind: observerKind}},
				Observes: []extension.GroupKind{{
					Group: api.Group, Kind: "Endpoint",
				}},
				Scope: extension.WriteScope{
					Groups: []string{observerGroup},
					Kinds:  []extension.GroupKind{{Group: observerGroup, Kind: observerKind}},
				},
			}},
		},
	}
}

// writeOutcome is what the controller's write attempt observed.
type writeOutcome struct {
	kernelDenied error
	kernelBefore map[string]any
	ownCreated   bool
	ownFailure   error
}

// TestObservationTriggers__bound_kernel_writes runs the observation set through
// the control-plane process the deployment starts: the managed class is
// backfilled once, each change of the observed class is delivered, an
// undeclared class is silent, and the same controller's kernel write is
// refused while its own object is written (KOSD-AC-76).
func TestObservationTriggers__bound_kernel_writes(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, observerGroup, "v1", observerKind, observerResource, true)

	declaration := declaration()
	content, digest, err := extension.Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack the observing extension: %v", err)
	}
	reference := "dist/observer.tar.gz"
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(observerComponent, reference, digest)})

	// The managed object exists before activation, so the first ready pass
	// backfills it (KOSD-C-79).
	if _, err := cluster.ExtensionResource(observerGroup, "v1", observerResource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": observerGroup + "/v1",
			"kind":       observerKind,
			"metadata":   map[string]any{"name": "managed-one", "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "small"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the managed widget: %v", err)
	}
	victim := cluster.Create(t, harness.Application("victim", nil))
	before, _, err := unstructured.NestedMap(victim.Object, "spec")
	if err != nil {
		t.Fatalf("read the victim spec: %v", err)
	}

	recorder := harness.NewRecordedController()
	outcome := &writeOutcome{kernelBefore: before}
	var once sync.Once
	writer := cluster.Writer()
	writer.Scope = declaration.Contributions.Controllers[0].Scope.Admit()
	writer.Resources[schema.GroupKind{Group: observerGroup, Kind: observerKind}] = observerResource
	recorder.OnRound(func(ctx context.Context, _ reconcile.Request) {
		once.Do(func() {
			application := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1",
				"kind":       "Application",
				"metadata":   map[string]any{"name": "victim", "namespace": harness.Namespace},
				"spec":       map[string]any{"replicas": 5},
			}}
			_, outcome.kernelDenied = writer.Apply(ctx, write.SubjectExtensionReconciler, write.Session{}, write.PartSpec, application)
			own := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": observerGroup + "/v1",
				"kind":       observerKind,
				"metadata":   map[string]any{"name": "from-controller", "namespace": harness.Namespace},
				"spec":       map[string]any{"size": "controller"},
			}}
			_, outcome.ownFailure = writer.Create(ctx, write.SubjectExtensionReconciler, write.Session{}, own)
			outcome.ownCreated = outcome.ownFailure == nil
		})
	})

	source := func(result extension.ComponentResult, contribution extension.Controller) (reconcile.Reconciler, bool) {
		if result.Identifier == observerExtension && contribution.ID == controllerID {
			return recorder, true
		}
		return nil, false
	}
	process := cluster.StartKernel(t, source, func(packages string) {
		harness.WritePackage(t, packages, "observer", content)
	})
	_ = process

	// Activation backfills the managed class once.
	rounds := recorder.WaitForObject(t, "managed-one", wait)
	if rounds.Kind != observerKind {
		t.Fatalf("backfill round = %s/%s, want %s", rounds.Kind, rounds.Name, observerKind)
	}
	if rounds := recorder.Rounds(); len(rounds) != 1 {
		t.Fatalf("activation rounds = %v, want one round for the managed object", rounds)
	}

	// A second managed object proves a sweep ran after activation, which is the
	// sweep that seeded the observation baseline. Only changes after it are
	// delivered (KOSD-C-79).
	createWidget(t, cluster, "managed-two")
	recorder.WaitForObject(t, "managed-two", wait)

	// A change of the observed kernel class is delivered to this controller.
	endpoint := cluster.Create(t, harness.Endpoint("watched", nil, map[string]any{"kind": "http.host", "targetApp": "watched-app", "host": "before.example"}))
	recorder.WaitForObject(t, "watched", wait)
	changed := cluster.Get(t, "v1beta1", "Endpoint", "watched")
	if err := unstructured.SetNestedField(changed.Object, "after.example", "spec", "host"); err != nil {
		t.Fatalf("change the endpoint spec: %v", err)
	}
	if _, err := cluster.Dynamic.Resource(schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: "endpoints"}).
		Namespace(harness.Namespace).Update(context.Background(), changed, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update the observed endpoint: %v", err)
	}
	waitOther(t, recorder, 2)

	// A class outside the observation set does not trigger the controller. The
	// controller's own managed rounds are excluded: writing a managed object is
	// itself a managed change that C-79 delivers.
	before2 := countOther(recorder.Rounds())
	cluster.Create(t, harness.Volume(harness.Namespace, "bystander", map[string]any{}))
	time.Sleep(12 * time.Second)
	if got := countOther(recorder.Rounds()); got != before2 {
		t.Fatalf("controller ran %d rounds after an undeclared class changed: %v", got-before2, recorder.Rounds())
	}

	// Deleting the observed object reaches the controller for that identifier.
	if err := cluster.Dynamic.Resource(schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: "endpoints"}).
		Namespace(harness.Namespace).Delete(context.Background(), endpoint.GetName(), metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the observed endpoint: %v", err)
	}
	waitOther(t, recorder, 3)

	// The controller's write to the kernel object is refused and leaves it
	// untouched; its own declared object is written (KOSD-C-78).
	denied := &write.Denied{}
	if !errors.As(outcome.kernelDenied, &denied) {
		t.Fatalf("kernel write error = %v, want a denial", outcome.kernelDenied)
	}
	if denied.Subject != write.SubjectExtensionReconciler || denied.Object.Kind != "Application" {
		t.Fatalf("denial = %+v, want the extension subject and the Application", denied)
	}
	stored := cluster.Get(t, "v1beta1", "Application", "victim")
	after, _, err := unstructured.NestedMap(stored.Object, "spec")
	if err != nil {
		t.Fatalf("re-read the victim spec: %v", err)
	}
	if !sameMap(before, after) {
		t.Fatalf("the refused write changed the kernel object: before %v after %v", before, after)
	}
	if !outcome.ownCreated {
		t.Fatalf("the controller's own object write failed: %v", outcome.ownFailure)
	}
	if _, err := cluster.ExtensionResource(observerGroup, "v1", observerResource, harness.Namespace).
		Get(context.Background(), "from-controller", metav1.GetOptions{}); err != nil {
		t.Fatalf("the controller's own object is missing: %v", err)
	}
}

// createWidget creates one more object of the controller's managed class.
func createWidget(t *testing.T, cluster *harness.Cluster, name string) {
	t.Helper()
	if _, err := cluster.ExtensionResource(observerGroup, "v1", observerResource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": observerGroup + "/v1",
			"kind":       observerKind,
			"metadata":   map[string]any{"name": name, "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "marker"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the managed widget %s: %v", name, err)
	}
}

// waitOther waits until the controller completed at least count rounds that are
// not its own managed class.
func waitOther(t *testing.T, recorder *harness.RecordedController, count int) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		if countOther(recorder.Rounds()) >= count {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("controller completed %d observed rounds, want %d: %v", countOther(recorder.Rounds()), count, recorder.Rounds())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// countOther counts the rounds that are not the controller's own managed class.
func countOther(rounds []harness.ReconcileRound) int {
	count := 0
	for _, round := range rounds {
		if round.Kind != observerKind {
			count++
		}
	}
	return count
}

// sameMap compares two decoded object fields.
func sameMap(left, right map[string]any) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		other, found := right[key]
		if !found || !sameValue(value, other) {
			return false
		}
	}
	return true
}

// sameValue compares two decoded JSON values.
func sameValue(left, right any) bool {
	switch typed := left.(type) {
	case map[string]any:
		other, ok := right.(map[string]any)
		return ok && sameMap(typed, other)
	case []any:
		other, ok := right.([]any)
		if !ok || len(typed) != len(other) {
			return false
		}
		for index := range typed {
			if !sameValue(typed[index], other[index]) {
				return false
			}
		}
		return true
	default:
		return left == right
	}
}
