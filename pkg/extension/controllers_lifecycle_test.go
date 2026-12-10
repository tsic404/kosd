package extension

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/reconcile"
)

// lifecycleContribution declares one controller managing and observing one
// class.
func lifecycleContribution(id, group, kind string, observes ...GroupKind) Controller {
	return Controller{
		ID:       id,
		Manages:  []GroupKind{{Group: group, Kind: kind}},
		Observes: observes,
	}
}

// countingReconciler counts the rounds one controller ran.
type countingReconciler struct {
	rounds *atomic.Int64
}

// Reconcile records one round.
func (c countingReconciler) Reconcile(context.Context, reconcile.Request) (reconcile.Result, error) {
	c.rounds.Add(1)
	return reconcile.Result{}, nil
}

// KOSD-TC-110 / KOSD-C-110 / KOSD-C-28: withdrawing a controller stops its loop while the
// class stays served, so its objects project Unknown and a later registration
// resumes without a new component.
func TestControllerSetWithdraw__keeps_the_class_served_but_stops_the_loop(t *testing.T) {
	set := NewControllerSet(1)
	var rounds atomic.Int64
	contribution := lifecycleContribution("widget", "widgets.example.test", "Widget")
	if err := set.Register("demo", contribution, countingReconciler{rounds: &rounds}); err != nil {
		t.Fatalf("register: %v", err)
	}
	startControllerSet(t, set)
	request := reconcile.Request{Kind: "Widget", Namespace: "data", Name: "one"}
	if err := set.Enqueue("demo", "widget", request); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	waitFor(t, "the registered controller to run", func() bool { return rounds.Load() == 1 })

	set.Withdraw("demo", "widget")
	state, found := set.State("demo", "widget")
	if !found || state.IsAvailable || state.LastError == "" {
		t.Fatalf("withdrawn state = %+v (found %v), want unavailable with a reason", state, found)
	}
	if set.Implemented("widgets.example.test", "Widget") {
		t.Fatal("a withdrawn controller still reports an implementation")
	}
	if component, id, served := set.Serving("widgets.example.test", "Widget"); !served || component != "demo" || id != "widget" {
		t.Fatalf("serving = %s/%s/%v, want the declaration kept", component, id, served)
	}
	projected := set.ProjectedStatus("widgets.example.test", "Widget", v1beta1.ObjectStatus{
		Health: v1beta1.Health{State: v1beta1.HealthStateHealthy},
	})
	if projected.Health.State != v1beta1.HealthStateUnknown {
		t.Fatalf("projected health = %s, want Unknown while the backend is withdrawn", projected.Health.State)
	}

	before := rounds.Load()
	set.EnqueueClass("widgets.example.test", "Widget", request)
	time.Sleep(100 * time.Millisecond)
	if rounds.Load() != before {
		t.Fatal("a withdrawn controller ran a round")
	}

	if err := set.Register("demo", contribution, countingReconciler{rounds: &rounds}); err != nil {
		t.Fatalf("register the recovered backend: %v", err)
	}
	state, _ = set.State("demo", "widget")
	if !state.IsAvailable || !set.Implemented("widgets.example.test", "Widget") {
		t.Fatalf("recovered state = %+v, want it available", state)
	}
	if err := set.Enqueue("demo", "widget", request); err != nil {
		t.Fatalf("enqueue the recovered controller: %v", err)
	}
	waitFor(t, "the recovered controller to run", func() bool { return rounds.Load() == before+1 })
}

// KOSD-TC-110 / KOSD-C-28: a disabled component accepts no rounds, a managed snapshot is not
// delivered while disabled, and re-enabling backfills the managed objects.
func TestControllerSetSetEnabled__stops_rounds_and_backfills_on_reenable(t *testing.T) {
	set := NewControllerSet(1)
	var rounds atomic.Int64
	if err := set.Register("demo", lifecycleContribution("widget", "widgets.example.test", "Widget"),
		countingReconciler{rounds: &rounds}); err != nil {
		t.Fatalf("register: %v", err)
	}
	startControllerSet(t, set)
	set.SetEnabled("demo", false)
	if err := set.Enqueue("demo", "widget", reconcile.Request{Kind: "Widget", Name: "one"}); !errors.Is(err, ErrControllerDisabled) {
		t.Fatalf("enqueue on a disabled controller = %v, want %v", err, ErrControllerDisabled)
	}
	set.SyncManagedClass("widgets.example.test", "Widget", []ObjectSnapshot{{Name: "one", Fingerprint: "a"}})
	time.Sleep(100 * time.Millisecond)
	if rounds.Load() != 0 {
		t.Fatalf("a disabled controller ran %d rounds", rounds.Load())
	}

	set.SetEnabled("demo", true)
	set.SyncManagedClass("widgets.example.test", "Widget", []ObjectSnapshot{
		{Name: "one", Fingerprint: "a"},
		{Name: "two", Fingerprint: "b"},
	})
	waitFor(t, "the re-enabled controller to backfill every managed object", func() bool { return rounds.Load() == 2 })
}

// KOSD-TC-110 / KOSD-C-79: the first managed snapshot backfills every object; later snapshots
// deliver only appearances, changes and disappearances.
func TestControllerSetSyncManagedClass__delivers_only_changes_after_the_baseline(t *testing.T) {
	set := NewControllerSet(1)
	var rounds atomic.Int64
	if err := set.Register("demo", lifecycleContribution("widget", "widgets.example.test", "Widget"),
		countingReconciler{rounds: &rounds}); err != nil {
		t.Fatalf("register: %v", err)
	}
	startControllerSet(t, set)

	set.SyncManagedClass("widgets.example.test", "Widget", []ObjectSnapshot{
		{Namespace: "data", Name: "one", Fingerprint: "a"},
		{Namespace: "data", Name: "two", Fingerprint: "a"},
	})
	waitFor(t, "the first snapshot to backfill", func() bool { return rounds.Load() == 2 })
	set.SyncManagedClass("widgets.example.test", "Widget", []ObjectSnapshot{
		{Namespace: "data", Name: "one", Fingerprint: "b"},
		{Namespace: "data", Name: "three", Fingerprint: "a"},
	})
	waitFor(t, "the changed, added and removed objects to trigger", func() bool { return rounds.Load() == 5 })
	set.SyncManagedClass("widgets.example.test", "Widget", []ObjectSnapshot{
		{Namespace: "data", Name: "one", Fingerprint: "b"},
		{Namespace: "data", Name: "three", Fingerprint: "a"},
	})
	time.Sleep(100 * time.Millisecond)
	if rounds.Load() != 5 {
		t.Fatalf("an unchanged snapshot delivered %d extra rounds", rounds.Load()-5)
	}
}

// KOSD-TC-110 / KOSD-C-78 / KOSD-C-80: an observed snapshot seeds its baseline silently, and
// a disabled controller never replays the changes it missed.
func TestControllerSetSyncObservedClass__seeds_silently_and_skips_disabled(t *testing.T) {
	set := NewControllerSet(1)
	var rounds atomic.Int64
	contribution := lifecycleContribution("widget", "widgets.example.test", "Widget",
		GroupKind{Group: "other.example.test", Kind: "Thing"})
	if err := set.Register("demo", contribution, countingReconciler{rounds: &rounds}); err != nil {
		t.Fatalf("register: %v", err)
	}
	startControllerSet(t, set)

	set.SyncObservedClass("other.example.test", "Thing", []ObjectSnapshot{{Namespace: "data", Name: "one", Fingerprint: "a"}})
	time.Sleep(100 * time.Millisecond)
	if rounds.Load() != 0 {
		t.Fatalf("the observed baseline delivered %d rounds", rounds.Load())
	}
	set.SyncObservedClass("other.example.test", "Thing", []ObjectSnapshot{{Namespace: "data", Name: "one", Fingerprint: "b"}})
	waitFor(t, "the observed change to trigger", func() bool { return rounds.Load() == 1 })

	set.SetEnabled("demo", false)
	set.SyncObservedClass("other.example.test", "Thing", []ObjectSnapshot{{Namespace: "data", Name: "one", Fingerprint: "c"}})
	time.Sleep(100 * time.Millisecond)
	if rounds.Load() != 1 {
		t.Fatal("a disabled controller replayed an observed change")
	}

	set.SetEnabled("demo", true)
	set.SyncObservedClass("other.example.test", "Thing", []ObjectSnapshot{{Namespace: "data", Name: "one", Fingerprint: "c"}})
	time.Sleep(100 * time.Millisecond)
	if rounds.Load() != 1 {
		t.Fatal("re-enabling replayed the changes made while disabled")
	}
}

// KOSD-TC-111 / KOSD-C-28 / KOSD-C-102: retiring the controllers of components that left the
// install set stops them while keeping the entries for a reinstall.
func TestControllerSetRetire__disables_the_components_that_left(t *testing.T) {
	set := NewControllerSet(1)
	var rounds atomic.Int64
	for _, component := range []string{"kept", "left"} {
		contribution := lifecycleContribution("widget", component+".example.test", "Widget")
		if err := set.Register(component, contribution, countingReconciler{rounds: &rounds}); err != nil {
			t.Fatalf("register %s: %v", component, err)
		}
	}
	startControllerSet(t, set)
	set.Retire(map[string]bool{"kept": true})
	if err := set.Enqueue("left", "widget", reconcile.Request{Kind: "Widget", Name: "one"}); !errors.Is(err, ErrControllerDisabled) {
		t.Fatalf("enqueue on a retired controller = %v, want %v", err, ErrControllerDisabled)
	}
	if err := set.Enqueue("kept", "widget", reconcile.Request{Kind: "Widget", Name: "one"}); err != nil {
		t.Fatalf("enqueue on a present controller: %v", err)
	}
	waitFor(t, "the present controller to run", func() bool { return rounds.Load() == 1 })
	if _, _, served := set.Serving("left.example.test", "Widget"); !served {
		t.Fatal("the retired component's declaration left the served set, so a reinstall cannot resume it")
	}

	// A reinstall resumes the entry under the same name.
	set.SetEnabled("left", true)
	if err := set.Enqueue("left", "widget", reconcile.Request{Kind: "Widget", Name: "one"}); err != nil {
		t.Fatalf("enqueue after the reinstall: %v", err)
	}
	waitFor(t, "the reinstalled controller to run", func() bool { return rounds.Load() == 2 })
}

// KOSD-TC-110 / KOSD-C-111: a stopping component is judged by the rounds still in flight, and
// only its own controllers count.
func TestControllerSetInFlight__counts_only_the_rounds_of_one_component(t *testing.T) {
	set := NewControllerSet(1)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	blocking := functionReconciler(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		started <- struct{}{}
		<-release
		return reconcile.Result{}, nil
	})
	slow := lifecycleContribution("slow", "slow.example.test", "Slow")
	if err := set.Register("slow-component", slow, blocking); err != nil {
		t.Fatalf("register the blocking controller: %v", err)
	}
	var fastRounds atomic.Int64
	if err := set.Register("fast-component", lifecycleContribution("fast", "fast.example.test", "Fast"),
		countingReconciler{rounds: &fastRounds}); err != nil {
		t.Fatalf("register the fast controller: %v", err)
	}
	startControllerSet(t, set)
	if err := set.Enqueue("slow-component", "slow", reconcile.Request{Kind: "Slow", Name: "one"}); err != nil {
		t.Fatalf("enqueue the blocking controller: %v", err)
	}
	<-started
	if got := set.InFlight("slow-component"); got != 1 {
		t.Fatalf("in-flight slow rounds = %d, want 1", got)
	}
	if got := set.InFlight("fast-component"); got != 0 {
		t.Fatalf("in-flight fast rounds = %d, want 0", got)
	}
	close(release)
	waitFor(t, "the slow round to finish", func() bool { return set.InFlight("slow-component") == 0 })
}

// KOSD-TC-111 / KOSD-C-102 / KOSD-C-116: an unreadable declaration keeps only the backend
// entries that belong to this install and to the components it still holds.
func TestRetainedBackendEntries__keeps_only_the_held_entries_of_this_install(t *testing.T) {
	registrations := []controllerbackend.RetainedRegistration{
		{Component: "held", Controller: "widget", Install: "install-1"},
		{Component: "left", Controller: "other", Install: "install-1"},
		{Component: "foreign", Controller: "widget", Install: "install-2"},
	}
	bindings := []controllerbackend.RetainedBinding{
		{Controller: "widget", Install: "install-1", ServiceAccount: "held-controller"},
		{Controller: "other", Install: "install-1", ServiceAccount: "left-controller"},
		{Controller: "widget", Install: "install-2", ServiceAccount: "held-controller"},
	}
	held := map[string]bool{"held-controller": true}
	keptRegistrations, keptBindings := retainedBackendEntries(registrations, bindings, "install-1", held)
	if len(keptRegistrations) != 1 || keptRegistrations[0].Component != "held" {
		t.Fatalf("retained registrations = %+v, want only the held component's", keptRegistrations)
	}
	if len(keptBindings) != 1 || keptBindings[0].ServiceAccount != "held-controller" {
		t.Fatalf("retained bindings = %+v, want only the held identity of this install", keptBindings)
	}
	if registrations, bindings := retainedBackendEntries(registrations, nil, "install-1", nil); registrations != nil || bindings != nil {
		t.Fatalf("without a held component = %+v/%+v, want none", registrations, bindings)
	}
}

// KOSD-TC-110 / KOSD-C-28: a retired component keeps its declaration while its controllers
// are disabled, so its objects project through the served class.
func TestControllerSetProjectedStatus__reports_the_owner_of_the_class(t *testing.T) {
	set := NewControllerSet(1)
	if err := set.Register("demo", lifecycleContribution("widget", "widgets.example.test", "Widget"),
		countingReconciler{rounds: new(atomic.Int64)}); err != nil {
		t.Fatalf("register: %v", err)
	}
	stored := v1beta1.ObjectStatus{Health: v1beta1.Health{State: v1beta1.HealthStateHealthy}}
	if projected := set.ProjectedStatus("widgets.example.test", "Widget", stored); projected.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("available controller projection = %s, want the stored health", projected.Health.State)
	}
	if projected := set.ProjectedStatus(api.Group, "Application", stored); projected.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("kernel object projection = %s, want the stored health", projected.Health.State)
	}
}
