package extension

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/reconcile"
)

// eventRecorder captures the rounds an observing controller receives.
func eventRecorder() (reconcile.Reconciler, chan reconcile.Request) {
	requests := make(chan reconcile.Request, 16)
	return functionReconciler(func(_ context.Context, request reconcile.Request) (reconcile.Result, error) {
		requests <- request
		return reconcile.Result{}, nil
	}), requests
}

// gatedEventReconciler counts Event and managed rounds and can hold the first
// Event round open while a test queues later changes and resets observation.
type gatedEventReconciler struct {
	mu         sync.Mutex
	events     []reconcile.Request
	widgets    int
	started    chan reconcile.Request
	release    chan struct{}
	firstFails bool
}

func (g *gatedEventReconciler) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	if request.Group != "" || request.Kind != "Event" {
		g.mu.Lock()
		g.widgets++
		g.mu.Unlock()
		return reconcile.Result{}, nil
	}
	g.mu.Lock()
	g.events = append(g.events, request)
	call := len(g.events)
	g.mu.Unlock()
	if call == 1 && g.started != nil {
		g.started <- request
	}
	if call == 1 && g.release != nil {
		select {
		case <-g.release:
		case <-ctx.Done():
			return reconcile.Result{}, ctx.Err()
		}
	}
	if call == 1 && g.firstFails {
		return reconcile.Result{}, errors.New("first event round failed")
	}
	return reconcile.Result{}, nil
}

func (g *gatedEventReconciler) eventCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.events)
}

func (g *gatedEventReconciler) eventRequests() []reconcile.Request {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]reconcile.Request(nil), g.events...)
}

func (g *gatedEventReconciler) widgetCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.widgets
}

func registerEventController(t *testing.T, set *ControllerSet, reconciler reconcile.Reconciler) {
	t.Helper()
	if err := set.Register("demo", Controller{
		ID:       "watcher",
		Manages:  []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
		Observes: []GroupKind{{Kind: "Event"}},
	}, reconciler); err != nil {
		t.Fatalf("register: %v", err)
	}
}

// coreEvent builds one observed Event snapshot.
func coreEvent(namespace, name, uid, version string, created time.Time) EventSnapshot {
	return EventSnapshot{
		Namespace: namespace, Name: name, UID: uid, ResourceVersion: version, CreationTimestamp: created,
	}
}

// TestControllerSetObservedEvents__delivers_only_new_identity_or_version pins
// KOSD-C-79: activation seeds silently, only a new UID or changed
// resourceVersion inside the creation window triggers, and disappearance never
// triggers.
func TestControllerSetObservedEvents__delivers_only_new_identity_or_version(t *testing.T) {
	set := NewControllerSet(1)
	reconciler, requests := eventRecorder()
	if err := set.Register("demo", Controller{
		ID:       "watcher",
		Observes: []GroupKind{{Kind: "Event"}},
	}, reconciler); err != nil {
		t.Fatalf("register: %v", err)
	}
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}

	first := coreEvent("team-a", "one", "uid-1", "10", now.Add(-5*time.Minute))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	expectNoEventRound(t, requests)

	// Re-reading the same UID and version is not a change.
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	expectNoEventRound(t, requests)

	// A new event name under the same UID rules triggers once.
	second := coreEvent("team-a", "two", "uid-2", "11", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, second}, now)
	request := awaitEventRound(t, requests)
	if request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "two" {
		t.Fatalf("new event round = %+v, want Event team-a/two", request)
	}

	// A same-UID count update changes resourceVersion and triggers.
	counted := second
	counted.ResourceVersion = "12"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, counted}, now)
	request = awaitEventRound(t, requests)
	if request.Name != "two" {
		t.Fatalf("version-change round = %+v, want Event team-a/two", request)
	}

	// A same-name replacement has a new UID and triggers.
	replaced := counted
	replaced.UID = "uid-new"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, replaced}, now)
	request = awaitEventRound(t, requests)
	if request.Name != "two" {
		t.Fatalf("replacement round = %+v, want Event team-a/two", request)
	}

	// Disappearance never triggers.
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	expectNoEventRound(t, requests)

	// Events whose age is outside 0 <= age < 1h do not trigger.
	old := coreEvent("team-a", "old", "uid-old", "1", now.Add(-2*time.Hour))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, old}, now)
	expectNoEventRound(t, requests)
	future := coreEvent("team-a", "future", "uid-future", "2", now.Add(time.Minute))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, old, future}, now)
	expectNoEventRound(t, requests)
}

// TestControllerSetObservedEvents__resets_baseline_after_gaps_and_scope_change
// pins KOSD-C-79's continuity rule: disable, scope change, withdrawal and a
// reported list failure all reseed the baseline silently instead of replaying
// changes made while observation was interrupted.
func TestControllerSetObservedEvents__resets_baseline_after_gaps_and_scope_change(t *testing.T) {
	set := NewControllerSet(1)
	reconciler, requests := eventRecorder()
	if err := set.Register("demo", Controller{
		ID:       "watcher",
		Observes: []GroupKind{{Kind: "Event"}},
	}, reconciler); err != nil {
		t.Fatalf("register: %v", err)
	}
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}
	first := coreEvent("team-a", "one", "uid-1", "10", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	expectNoEventRound(t, requests)

	// Disabling clears the baseline; the missed change is not replayed on enable.
	set.SetEnabled("demo", false)
	missed := coreEvent("team-a", "two", "uid-2", "11", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, missed}, now)
	set.SetEnabled("demo", true)
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, missed}, now)
	expectNoEventRound(t, requests)
	later := coreEvent("team-a", "three", "uid-3", "12", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first, missed, later}, now)
	if request := awaitEventRound(t, requests); request.Name != "three" {
		t.Fatalf("post-enable round = %+v, want Event team-a/three", request)
	}

	// A namespace scope change reseeds silently.
	broader := []string{"team-a", "team-b"}
	seen := coreEvent("team-a", "three", "uid-3", "13", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", broader, []EventSnapshot{first, missed, seen}, now)
	expectNoEventRound(t, requests)
	next := coreEvent("team-b", "four", "uid-4", "14", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", broader, []EventSnapshot{first, missed, seen, next}, now)
	if request := awaitEventRound(t, requests); request.Namespace != "team-b" || request.Name != "four" {
		t.Fatalf("post-scope-change round = %+v, want Event team-b/four", request)
	}

	// A reported continuity loss reseeds silently.
	set.ResetObservedEvents("demo", "watcher")
	afterLoss := coreEvent("team-b", "five", "uid-5", "15", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", broader, []EventSnapshot{first, missed, seen, next, afterLoss}, now)
	expectNoEventRound(t, requests)

	// Withdrawing and re-registering also starts from a fresh silent baseline.
	set.Withdraw("demo", "watcher")
	if err := set.Register("demo", Controller{
		ID:       "watcher",
		Observes: []GroupKind{{Kind: "Event"}},
	}, reconciler); err != nil {
		t.Fatalf("re-register: %v", err)
	}
	newer := coreEvent("team-b", "six", "uid-6", "16", now.Add(-time.Minute))
	set.SyncObservedEvents("demo", "watcher", broader, []EventSnapshot{first, missed, seen, next, afterLoss, newer}, now)
	expectNoEventRound(t, requests)
}

// TestControllerSetEventObservers__lists_only_declaring_controllers_in_order
// pins KOSD-C-78's sweep eligibility: only controllers that observe core Event
// are swept, and the order is deterministic.
func TestControllerSetEventObservers__lists_only_declaring_controllers_in_order(t *testing.T) {
	set := NewControllerSet(1)
	reconciler, _ := eventRecorder()
	for _, entry := range []struct {
		component string
		id        string
		observes  []GroupKind
	}{
		{component: "zulu", id: "watcher", observes: []GroupKind{{Kind: "Event"}}},
		{component: "alpha", id: "other", observes: []GroupKind{{Group: "widgets.example.test", Kind: "Widget"}}},
		{component: "alpha", id: "watcher", observes: []GroupKind{{Kind: "Event"}}},
		{component: "beta", id: "watcher", observes: []GroupKind{{Kind: "Event"}}},
	} {
		if err := set.Register(entry.component, Controller{ID: entry.id, Observes: entry.observes}, reconciler); err != nil {
			t.Fatalf("register %s/%s: %v", entry.component, entry.id, err)
		}
	}
	startControllerSet(t, set)

	got := set.EventObservers()
	want := []EventObserver{
		{Component: "alpha", Controller: "watcher"},
		{Component: "beta", Controller: "watcher"},
		{Component: "zulu", Controller: "watcher"},
	}
	if len(got) != len(want) {
		t.Fatalf("observers = %+v, want %+v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("observer[%d] = %+v, want %+v", index, got[index], want[index])
		}
	}
}

// TestControllerSetObservedEvents__dropsPendingRoundsAfterObservationReset
// pins KOSD-C-79: a queued Event round from the old observation baseline is
// cancelled when observation resets, while a pending managed-object round is
// untouched and a new baseline resumes delivery.
func TestControllerSetObservedEvents__dropsPendingRoundsAfterObservationReset(t *testing.T) {
	set := NewControllerSet(1)
	reconciler := &gatedEventReconciler{started: make(chan reconcile.Request, 1), release: make(chan struct{})}
	registerEventController(t, set, reconciler)
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}
	first := coreEvent("team-a", "one", "uid-1", "1", now.Add(-time.Minute))

	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	time.Sleep(100 * time.Millisecond)
	if got := reconciler.eventCount(); got != 0 {
		t.Fatalf("baseline event rounds = %d, want the first snapshot silent", got)
	}
	changed := first
	changed.ResourceVersion = "2"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{changed}, now)
	<-reconciler.started

	pending := changed
	pending.ResourceVersion = "3"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{pending}, now)
	set.EnqueueClass("widgets.example.test", "Widget", reconcile.Request{Namespace: "team-a", Name: "widget-one"})
	set.ResetObservedEvents("demo", "watcher")
	close(reconciler.release)

	waitFor(t, "the managed object round to finish", func() bool { return reconciler.widgetCount() == 1 })
	time.Sleep(150 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds = %d, want only the in-flight round after reset", got)
	}

	reseeded := pending
	reseeded.ResourceVersion = "4"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{reseeded}, now)
	time.Sleep(100 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds after reseed = %d, want the new baseline silent", got)
	}
	newer := reseeded
	newer.ResourceVersion = "5"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{newer}, now)
	waitFor(t, "the post-reset change to run", func() bool { return reconciler.eventCount() == 2 })
	requests := reconciler.eventRequests()
	if requests[1].EventEpoch <= requests[0].EventEpoch {
		t.Fatalf("event epochs = %d then %d, want a newer baseline epoch", requests[0].EventEpoch, requests[1].EventEpoch)
	}
}

// TestControllerSetObservedEvents__dropsPendingRoundsAfterDisableAndReenable
// pins KOSD-C-79: a round queued before a disable is still stale after the
// controller is re-enabled, so it must not run against the new activation.
func TestControllerSetObservedEvents__dropsPendingRoundsAfterDisableAndReenable(t *testing.T) {
	set := NewControllerSet(1)
	reconciler := &gatedEventReconciler{started: make(chan reconcile.Request, 1), release: make(chan struct{})}
	registerEventController(t, set, reconciler)
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}
	first := coreEvent("team-a", "one", "uid-1", "1", now.Add(-time.Minute))

	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	changed := first
	changed.ResourceVersion = "2"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{changed}, now)
	<-reconciler.started

	pending := changed
	pending.ResourceVersion = "3"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{pending}, now)
	set.SetEnabled("demo", false)
	set.SetEnabled("demo", true)
	close(reconciler.release)

	time.Sleep(150 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds after re-enable = %d, want the pre-disable pending round dropped", got)
	}

	reseeded := pending
	reseeded.ResourceVersion = "4"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{reseeded}, now)
	time.Sleep(100 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds after reseed = %d, want the new baseline silent", got)
	}
	newer := reseeded
	newer.ResourceVersion = "5"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{newer}, now)
	waitFor(t, "the post-enable change to run", func() bool { return reconciler.eventCount() == 2 })

	set.EnqueueClass("widgets.example.test", "Widget", reconcile.Request{Namespace: "team-a", Name: "widget-one"})
	waitFor(t, "a managed object round after re-enable", func() bool { return reconciler.widgetCount() == 1 })
}

// TestControllerSetObservedEvents__dropsPendingRoundsAfterAvailabilityLoss
// pins KOSD-C-79: when a failing round makes the controller unavailable, a
// queued Event round is cancelled; a later successful managed round restores
// availability and a fresh Event baseline resumes delivery.
func TestControllerSetObservedEvents__dropsPendingRoundsAfterAvailabilityLoss(t *testing.T) {
	set := NewControllerSet(1)
	reconciler := &gatedEventReconciler{
		started: make(chan reconcile.Request, 1), release: make(chan struct{}), firstFails: true,
	}
	registerEventController(t, set, reconciler)
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}
	first := coreEvent("team-a", "one", "uid-1", "1", now.Add(-time.Minute))

	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	changed := first
	changed.ResourceVersion = "2"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{changed}, now)
	<-reconciler.started

	pending := changed
	pending.ResourceVersion = "3"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{pending}, now)
	close(reconciler.release)
	waitFor(t, "the failing round to mark the controller unavailable", func() bool {
		state, ok := set.State("demo", "watcher")
		return ok && !state.IsAvailable
	})
	time.Sleep(150 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds while unavailable = %d, want the pending round dropped", got)
	}

	// A managed round still runs and restores availability.
	set.EnqueueClass("widgets.example.test", "Widget", reconcile.Request{Namespace: "team-a", Name: "widget-one"})
	waitFor(t, "the managed round to restore availability", func() bool {
		state, ok := set.State("demo", "watcher")
		return ok && state.IsAvailable && reconciler.widgetCount() == 1
	})

	reseeded := pending
	reseeded.ResourceVersion = "4"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{reseeded}, now)
	time.Sleep(100 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds after recovery baseline = %d, want the baseline silent", got)
	}
	newer := reseeded
	newer.ResourceVersion = "5"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{newer}, now)
	waitFor(t, "the post-recovery Event change to run", func() bool { return reconciler.eventCount() == 2 })
}

// TestControllerSetObservedEvents__dropsPendingRoundsAfterWithdraw pins
// KOSD-C-79/KOSD-C-111: withdrawing the controller invalidates its queued
// Event rounds, and re-registering starts from a fresh silent baseline.
func TestControllerSetObservedEvents__dropsPendingRoundsAfterWithdraw(t *testing.T) {
	set := NewControllerSet(1)
	reconciler := &gatedEventReconciler{started: make(chan reconcile.Request, 1), release: make(chan struct{})}
	registerEventController(t, set, reconciler)
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}
	first := coreEvent("team-a", "one", "uid-1", "1", now.Add(-time.Minute))

	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	changed := first
	changed.ResourceVersion = "2"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{changed}, now)
	<-reconciler.started

	pending := changed
	pending.ResourceVersion = "3"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{pending}, now)
	set.Withdraw("demo", "watcher")
	close(reconciler.release)
	time.Sleep(150 * time.Millisecond)
	if got := reconciler.eventCount(); got != 1 {
		t.Fatalf("event rounds after withdraw = %d, want the pending round cancelled", got)
	}

	fresh := &gatedEventReconciler{}
	registerEventController(t, set, fresh)
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{pending}, now)
	time.Sleep(100 * time.Millisecond)
	if got := fresh.eventCount(); got != 0 {
		t.Fatalf("event rounds after re-register baseline = %d, want the baseline silent", got)
	}
	newer := pending
	newer.ResourceVersion = "5"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{newer}, now)
	waitFor(t, "the post-re-register change to run", func() bool { return fresh.eventCount() == 1 })
}

// TestControllerSetObservedEvents__coalescesChangesIntoOnePendingRound pins
// KOSD-C-79's coalescing: multiple changes to one Event while a round is in
// flight collapse into one pending round after it.
func TestControllerSetObservedEvents__coalescesChangesIntoOnePendingRound(t *testing.T) {
	set := NewControllerSet(1)
	reconciler := &gatedEventReconciler{started: make(chan reconcile.Request, 1), release: make(chan struct{})}
	registerEventController(t, set, reconciler)
	startControllerSet(t, set)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	namespaces := []string{"team-a"}
	first := coreEvent("team-a", "one", "uid-1", "1", now.Add(-time.Minute))

	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{first}, now)
	changed := first
	changed.ResourceVersion = "2"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{changed}, now)
	<-reconciler.started

	third := changed
	third.ResourceVersion = "3"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{third}, now)
	fourth := changed
	fourth.ResourceVersion = "4"
	set.SyncObservedEvents("demo", "watcher", namespaces, []EventSnapshot{fourth}, now)
	close(reconciler.release)

	waitFor(t, "the coalesced pending round to run", func() bool { return reconciler.eventCount() == 2 })
	time.Sleep(150 * time.Millisecond)
	if got := reconciler.eventCount(); got != 2 {
		t.Fatalf("event rounds = %d, want the in-flight and one coalesced pending round", got)
	}
	requests := reconciler.eventRequests()
	if requests[0].EventEpoch != requests[1].EventEpoch {
		t.Fatalf("event epochs = %d then %d, want the same baseline epoch", requests[0].EventEpoch, requests[1].EventEpoch)
	}
}

// awaitEventRound waits for one delivered round.
func awaitEventRound(t *testing.T, requests chan reconcile.Request) reconcile.Request {
	t.Helper()
	select {
	case request := <-requests:
		return request
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for an Event round")
		return reconcile.Request{}
	}
}

// expectNoEventRound asserts no round is delivered.
func expectNoEventRound(t *testing.T, requests chan reconcile.Request) {
	t.Helper()
	select {
	case request := <-requests:
		t.Fatalf("unexpected Event round: %+v", request)
	case <-time.After(100 * time.Millisecond):
	}
}
