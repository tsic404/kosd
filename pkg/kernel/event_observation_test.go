package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
)

// coreEventObject builds one core v1 Event the fake cluster stores.
func coreEventObject(namespace, name, uid, resourceVersion string, created time.Time) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata": map[string]any{
			"namespace":         namespace,
			"name":              name,
			"uid":               uid,
			"resourceVersion":   resourceVersion,
			"creationTimestamp": created.UTC().Format(time.RFC3339),
		},
	}}
}

// coreEventList renders one namespace's Event list baseline with a version.
func coreEventList(resourceVersion string, items ...*unstructured.Unstructured) *unstructured.UnstructuredList {
	list := &unstructured.UnstructuredList{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "EventList",
		"metadata":   map[string]any{"resourceVersion": resourceVersion},
	}}
	for _, item := range items {
		list.Items = append(list.Items, *item.DeepCopy())
	}
	return list
}

// TestSweepObservesCoreEventsInApprovedNamespacesOnly pins KOSD-C-79 and
// KOSD-C-118: the sweep lists only the approved namespaces, seeds silently,
// delivers new or changed events inside the one-hour window, ignores
// unapproved namespaces and never delivers disappearances.
func TestSweepObservesCoreEventsInApprovedNamespacesOnly(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	approved := coreEventObject("team-a", "approved", "uid-a", "1", now.Add(-5*time.Minute))
	unapproved := coreEventObject("team-b", "unapproved", "uid-b", "1", now.Add(-5*time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		},
		approved, unapproved)
	var listedNamespaces []string
	client.PrependReactor("list", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
		listedNamespaces = append(listedNamespaces, action.GetNamespace())
		return false, nil, nil
	})
	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(component, controller string) []string {
		if component != "observer" || controller != "watcher" {
			return nil
		}
		return []string{"team-a"}
	}
	ctx := context.Background()

	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)
	for _, namespace := range listedNamespaces {
		if namespace != "team-a" {
			t.Fatalf("listed core Events in namespace %q, want only team-a", namespace)
		}
	}

	// A resourceVersion change on an approved Event triggers once.
	stored, err := client.Resource(coreEventsResource).Namespace("team-a").Get(ctx, "approved", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read event: %v", err)
	}
	stored.SetResourceVersion("2")
	if _, err := client.Resource(coreEventsResource).Namespace("team-a").Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update event: %v", err)
	}
	loops.sweep(ctx)
	request := awaitRequest(t, recorder.requests)
	if request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "approved" {
		t.Fatalf("changed event round = %+v, want Event team-a/approved", request)
	}
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)

	// An unapproved namespace's change is invisible to the controller.
	other, err := client.Resource(coreEventsResource).Namespace("team-b").Get(ctx, "unapproved", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read unapproved event: %v", err)
	}
	other.SetResourceVersion("2")
	if _, err := client.Resource(coreEventsResource).Namespace("team-b").Update(ctx, other, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update unapproved event: %v", err)
	}
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)

	// A disappearance never triggers.
	if err := client.Resource(coreEventsResource).Namespace("team-a").Delete(ctx, "approved", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete event: %v", err)
	}
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)

	// An event older than one hour or future-dated does not trigger.
	old := coreEventObject("team-a", "old", "uid-old", "1", now.Add(-2*time.Hour))
	if _, err := client.Resource(coreEventsResource).Namespace("team-a").Create(ctx, old, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create old event: %v", err)
	}
	future := coreEventObject("team-a", "future", "uid-future", "1", now.Add(time.Minute))
	if _, err := client.Resource(coreEventsResource).Namespace("team-a").Create(ctx, future, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create future event: %v", err)
	}
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)

	// A fresh new event inside the window triggers.
	fresh := coreEventObject("team-a", "fresh", "uid-fresh", "1", now.Add(-time.Minute))
	if _, err := client.Resource(coreEventsResource).Namespace("team-a").Create(ctx, fresh, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create fresh event: %v", err)
	}
	loops.sweep(ctx)
	request = awaitRequest(t, recorder.requests)
	if request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "fresh" {
		t.Fatalf("new event round = %+v, want Event team-a/fresh", request)
	}
}

// TestSweepEventsResetsBaselineAfterListFailure pins KOSD-C-79's continuity
// rule on an established baseline: a failed list drops the baseline, so the
// next successful list seeds silently rather than replaying events that
// changed during the gap.
func TestSweepEventsResetsBaselineAfterListFailure(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	event := coreEventObject("team-a", "one", "uid-1", "1", now.Add(-5*time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, event)
	var mu sync.Mutex
	fail := false
	listCalls := 0
	client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		listCalls++
		if fail {
			return true, nil, errors.New("the API server is unreachable")
		}
		return false, nil, nil
	})
	watchers := []*watch.RaceFreeFakeWatcher{watch.NewRaceFreeFake(), watch.NewRaceFreeFake()}
	watchIndex := 0
	client.PrependWatchReactor("events", func(clienttesting.Action) (bool, watch.Interface, error) {
		mu.Lock()
		defer mu.Unlock()
		if watchIndex >= len(watchers) {
			return true, nil, errors.New("unexpected extra watch")
		}
		watcher := watchers[watchIndex]
		watchIndex++
		return true, watcher, nil
	})
	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(string, string) []string { return []string{"team-a"} }
	ctx := context.Background()

	// Establish a valid baseline first; the next list must be a rebuild.
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)
	mu.Lock()
	if listCalls != 1 {
		mu.Unlock()
		t.Fatalf("initial list calls = %d, want 1", listCalls)
	}
	mu.Unlock()

	// Break the baseline with a failed list and change the Event during the gap.
	watchers[0].Error(&metav1.Status{Status: metav1.StatusFailure, Message: "watch expired"})
	waitUntil(t, "core Event stream to mark itself lost", func() bool {
		loops.eventMu.Lock()
		stream := loops.eventStreams["observer\x00watcher"]
		loops.eventMu.Unlock()
		return stream != nil && stream.isLost()
	})
	mu.Lock()
	fail = true
	mu.Unlock()
	stored, err := client.Resource(coreEventsResource).Namespace("team-a").Get(ctx, "one", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read event: %v", err)
	}
	stored.SetResourceVersion("2")
	if _, err := client.Resource(coreEventsResource).Namespace("team-a").Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update event: %v", err)
	}
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)

	// The list recovers with the changed Event; because the previous sweep
	// failed after a valid baseline, that snapshot must seed silently.
	mu.Lock()
	fail = false
	mu.Unlock()
	loops.sweep(ctx)
	expectNoRequest(t, recorder.requests)

	// A later change after the reseed is delivered from the rebuilt watch.
	watchers[1].Modify(coreEventObject("team-a", "one", "uid-1", "3", now.Add(-5*time.Minute)))
	if request := awaitRequest(t, recorder.requests); request.Kind != "Event" || request.Name != "one" {
		t.Fatalf("post-reseed round = %+v, want Event/one", request)
	}
}

// TestCoreEventWatchContinuesFromBaselineAndReseedsAfterLoss pins KOSD-C-79's
// continuous observation rule: a watch opens at the baseline list's
// resourceVersion and delivers live changes without re-sweeping; when the
// watch breaks, changes made during the gap are not replayed and a fresh
// baseline resumes delivering subsequent changes.
func TestCoreEventWatchContinuesFromBaselineAndReseedsAfterLoss(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	baseline := coreEventObject("team-a", "one", "uid-1", "10", now.Add(-5*time.Minute))
	duringGap := coreEventObject("team-a", "during-gap", "uid-gap", "12", now.Add(-time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		})

	var (
		mu            sync.Mutex
		listCalls     int
		watchVersions []string
		watchNames    []string
		watchers      = []*watch.RaceFreeFakeWatcher{watch.NewRaceFreeFake(), watch.NewRaceFreeFake()}
		watchIndex    int
	)
	client.PrependReactor("list", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		listCalls++
		call := listCalls
		mu.Unlock()
		items := []unstructured.Unstructured{*baseline}
		version := "100"
		if call > 1 {
			items = append(items, *duringGap)
			version = "200"
		}
		return true, &unstructured.UnstructuredList{
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "EventList",
				"metadata":   map[string]any{"resourceVersion": version},
			},
			Items: items,
		}, nil
	})
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		watchAction := action.(clienttesting.WatchAction)
		mu.Lock()
		defer mu.Unlock()
		watchVersions = append(watchVersions, watchAction.GetWatchRestrictions().ResourceVersion)
		watchNames = append(watchNames, action.GetNamespace())
		if watchIndex >= len(watchers) {
			return true, nil, errors.New("unexpected extra watch")
		}
		watcher := watchers[watchIndex]
		watchIndex++
		return true, watcher, nil
	})

	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(string, string) []string { return []string{"team-a"} }
	ctx := context.Background()

	// Initial baseline seeds silently and opens watch from list resourceVersion.
	loops.sweepEvents(ctx)
	expectNoRequest(t, recorder.requests)
	mu.Lock()
	if len(watchVersions) != 1 || watchVersions[0] != "100" || watchNames[0] != "team-a" {
		mu.Unlock()
		t.Fatalf("watches = %v in %v, want resourceVersion [100] in [team-a]", watchVersions, watchNames)
	}
	firstWatch := watchers[0]
	mu.Unlock()

	// A live change arrives through the watch without calling sweepEvents again.
	live := coreEventObject("team-a", "live", "uid-live", "11", now.Add(-time.Minute))
	firstWatch.Add(live)
	request := awaitRequest(t, recorder.requests)
	if request.Group != "" || request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "live" {
		t.Fatalf("live watch round = %+v, want core Event team-a/live", request)
	}

	// Break continuity; the stream marks itself lost and drops the baseline.
	firstWatch.Error(&metav1.Status{Status: metav1.StatusFailure, Message: "watch expired"})
	waitUntil(t, "core Event stream to mark itself lost", func() bool {
		loops.eventMu.Lock()
		stream := loops.eventStreams["observer\x00watcher"]
		loops.eventMu.Unlock()
		return stream != nil && stream.isLost()
	})

	// An Event changed during the discontinuity must not be replayed on rebuild.
	loops.sweepEvents(ctx)
	expectNoRequest(t, recorder.requests)
	mu.Lock()
	if len(watchVersions) != 2 || watchVersions[1] != "200" {
		mu.Unlock()
		t.Fatalf("watch resourceVersions after rebuild = %v, want [100 200]", watchVersions)
	}
	secondWatch := watchers[1]
	mu.Unlock()

	// Changes after the rebuilt baseline deliver through the new watch.
	afterRebuild := coreEventObject("team-a", "after-rebuild", "uid-after", "13", now.Add(-time.Minute))
	secondWatch.Add(afterRebuild)
	request = awaitRequest(t, recorder.requests)
	if request.Group != "" || request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "after-rebuild" {
		t.Fatalf("post-rebuild watch round = %+v, want core Event team-a/after-rebuild", request)
	}
}

// blockingStopWatcher holds a stale stream's cleanup inside Stop so a test can
// rebuild and install a new baseline while the old cleanup is still in flight.
type blockingStopWatcher struct {
	*watch.RaceFreeFakeWatcher
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func newBlockingStopWatcher() *blockingStopWatcher {
	return &blockingStopWatcher{
		RaceFreeFakeWatcher: watch.NewRaceFreeFake(),
		entered:             make(chan struct{}),
		release:             make(chan struct{}),
	}
}

func (w *blockingStopWatcher) Stop() {
	w.enterOnce.Do(func() { close(w.entered) })
	<-w.release
	w.RaceFreeFakeWatcher.Stop()
}

func (w *blockingStopWatcher) unblock() {
	w.releaseOnce.Do(func() { close(w.release) })
}

// TestCoreEventStreamLossCleanupKeepsTheRebuiltBaseline pins KOSD-C-79's
// rebuild isolation: a stale stream's delayed cleanup must not clear the
// baseline a newer stream installed, so the first qualified change after the
// rebuild still delivers.
func TestCoreEventStreamLossCleanupKeepsTheRebuiltBaseline(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	baseline := coreEventObject("team-a", "one", "uid-1", "10", now.Add(-5*time.Minute))
	rebuilt := coreEventObject("team-a", "two", "uid-2", "20", now.Add(-time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		})
	var (
		mu            sync.Mutex
		listCalls     int
		watchVersions []string
		watchIndex    int
	)
	firstWatch := newBlockingStopWatcher()
	t.Cleanup(firstWatch.unblock)
	secondWatch := watch.NewRaceFreeFake()
	client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		listCalls++
		if listCalls == 1 {
			return true, coreEventList("100", baseline), nil
		}
		return true, coreEventList("200", rebuilt), nil
	})
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		mu.Lock()
		defer mu.Unlock()
		watchVersions = append(watchVersions, action.(clienttesting.WatchAction).GetWatchRestrictions().ResourceVersion)
		switch watchIndex {
		case 0:
			watchIndex++
			return true, firstWatch, nil
		case 1:
			watchIndex++
			return true, secondWatch, nil
		default:
			return true, nil, errors.New("unexpected extra watch")
		}
	})

	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(string, string) []string { return []string{"team-a"} }
	ctx := context.Background()

	loops.sweepEvents(ctx)
	expectNoRequest(t, recorder.requests)

	// Lose continuity; the old cleanup stops in watcher.Stop before resetting.
	firstWatch.Error(&metav1.Status{Status: metav1.StatusFailure, Message: "watch expired"})
	select {
	case <-firstWatch.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the stale stream to enter cleanup")
	}

	// Rebuild and install a new baseline while the stale cleanup is held.
	loops.sweepEvents(ctx)
	expectNoRequest(t, recorder.requests)
	mu.Lock()
	if len(watchVersions) != 2 || watchVersions[1] != "200" {
		mu.Unlock()
		t.Fatalf("watch resourceVersions = %v, want [100 200]", watchVersions)
	}
	mu.Unlock()

	// Release the stale cleanup and let it finish.
	firstWatch.unblock()
	time.Sleep(100 * time.Millisecond)

	// The rebuilt baseline must still be in place, so its first change delivers.
	secondWatch.Add(coreEventObject("team-a", "after", "uid-after", "21", now.Add(-30*time.Second)))
	select {
	case request := <-recorder.requests:
		if request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "after" {
			t.Fatalf("post-rebuild round = %+v, want Event team-a/after", request)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the first qualified change after rebuild was swallowed by the stale stream cleanup")
	}
}

// TestCoreEventObservationRebuildsStreamForNewEpoch pins KOSD-C-79's
// observation-period isolation: a stream started before a disable/re-enable
// cannot seed the new baseline or replay its backlog, the old watch is stopped
// when the sweep notices, and the fresh baseline delivers only later changes.
func TestCoreEventObservationRebuildsStreamForNewEpoch(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	baseline := coreEventObject("team-a", "one", "uid-1", "10", now.Add(-5*time.Minute))
	backlog := coreEventObject("team-a", "backlog", "uid-b", "20", now.Add(-time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		})
	var (
		mu            sync.Mutex
		listCalls     int
		watchVersions []string
		watchIndex    int
	)
	watchers := []*watch.RaceFreeFakeWatcher{watch.NewRaceFreeFake(), watch.NewRaceFreeFake()}
	client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		listCalls++
		if listCalls == 1 {
			return true, coreEventList("100", baseline), nil
		}
		return true, coreEventList("200", baseline, backlog), nil
	})
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		mu.Lock()
		defer mu.Unlock()
		watchVersions = append(watchVersions, action.(clienttesting.WatchAction).GetWatchRestrictions().ResourceVersion)
		if watchIndex >= len(watchers) {
			return true, nil, errors.New("unexpected extra watch")
		}
		watcher := watchers[watchIndex]
		watchIndex++
		return true, watcher, nil
	})

	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(string, string) []string { return []string{"team-a"} }
	ctx := context.Background()

	loops.sweepEvents(ctx)
	expectNoRequest(t, recorder.requests)

	// A disable/re-enable period advances the epoch while the old stream lives.
	set := loops.config.Controllers
	set.SetEnabled("observer", false)
	set.SetEnabled("observer", true)

	// The stale watch tries to submit its backlog; nothing may be delivered.
	watchers[0].Add(coreEventObject("team-a", "stale-one", "uid-s1", "21", now.Add(-30*time.Second)))
	expectNoRequest(t, recorder.requests)
	watchers[0].Add(coreEventObject("team-a", "stale-two", "uid-s2", "22", now.Add(-20*time.Second)))
	expectNoRequest(t, recorder.requests)

	// The next sweep notices the epoch changed, stops the old stream and seeds
	// a fresh silent baseline from a new list.
	loops.sweepEvents(ctx)
	expectNoRequest(t, recorder.requests)
	if !watchers[0].IsStopped() {
		t.Fatal("old watch was not stopped after the observation epoch changed")
	}
	mu.Lock()
	if listCalls != 2 {
		mu.Unlock()
		t.Fatalf("list calls = %d, want 2 after the epoch changed", listCalls)
	}
	if len(watchVersions) != 2 || watchVersions[1] != "200" {
		mu.Unlock()
		t.Fatalf("watch resourceVersions = %v, want [100 200]", watchVersions)
	}
	mu.Unlock()

	// A change after the new baseline delivers from the new watch.
	watchers[1].Add(coreEventObject("team-a", "fresh", "uid-f3", "23", now.Add(-10*time.Second)))
	request := awaitRequest(t, recorder.requests)
	if request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "fresh" {
		t.Fatalf("post-epoch round = %+v, want Event team-a/fresh", request)
	}
}

// TestCoreEventSweepRejectsAListFromAnEarlierObservationPeriod pins
// KOSD-C-79's cross-period baseline rule: when a disable/re-enable happens
// while a baseline List is in flight, the old List and its resourceVersion are
// discarded, the sweep relists the current snapshot, and only a later change
// after the new baseline delivers.
func TestCoreEventSweepRejectsAListFromAnEarlierObservationPeriod(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	baseline := coreEventObject("team-a", "one", "uid-1", "10", now.Add(-5*time.Minute))
	stale := coreEventObject("team-a", "stale", "uid-s", "11", now.Add(-4*time.Minute))
	fresh := coreEventObject("team-a", "fresh", "uid-f", "12", now.Add(-3*time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		})
	var (
		mu               sync.Mutex
		listCalls        int
		watchVersions    []string
		firstListEntered = make(chan struct{})
		releaseFirstList = make(chan struct{})
	)
	watcher := watch.NewRaceFreeFake()
	client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		listCalls++
		call := listCalls
		mu.Unlock()
		if call == 1 {
			close(firstListEntered)
			<-releaseFirstList
			return true, coreEventList("100", baseline, stale), nil
		}
		return true, coreEventList("200", baseline, fresh), nil
	})
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		watchAction := action.(clienttesting.WatchAction)
		mu.Lock()
		watchVersions = append(watchVersions, watchAction.GetWatchRestrictions().ResourceVersion)
		mu.Unlock()
		return true, watcher, nil
	})

	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(string, string) []string { return []string{"team-a"} }

	done := make(chan struct{})
	go func() {
		loops.sweepEvents(context.Background())
		close(done)
	}()
	select {
	case <-firstListEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the baseline List to start")
	}

	// Disable and re-enable while the first List is held in flight.
	set := loops.config.Controllers
	set.SetEnabled("observer", false)
	set.SetEnabled("observer", true)
	close(releaseFirstList)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the sweep to relist after the observation period changed")
	}

	expectNoRequest(t, recorder.requests)
	mu.Lock()
	calls := listCalls
	versions := append([]string(nil), watchVersions...)
	mu.Unlock()
	if calls < 2 {
		t.Fatalf("list calls = %d, want the stale List discarded and relisted", calls)
	}
	if len(versions) != 1 || versions[0] != "200" {
		t.Fatalf("watch resourceVersions = %v, want only the fresh baseline 200", versions)
	}

	watcher.Add(coreEventObject("team-a", "after", "uid-after", "13", now.Add(-time.Minute)))
	request := awaitRequest(t, recorder.requests)
	if request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "after" {
		t.Fatalf("post-relist round = %+v, want Event team-a/after", request)
	}
}

// TestSweepEventsStopsStreamsOfDepartedObservers pins KOSD-C-79's cleanup of
// one observer leaving while another stays: the departed observer's watch is
// stopped, the remaining observer's stream keeps delivering.
func TestSweepEventsStopsStreamsOfDepartedObservers(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		})
	watchers := map[string]*watch.RaceFreeFakeWatcher{
		"team-a": watch.NewRaceFreeFake(),
		"team-b": watch.NewRaceFreeFake(),
	}
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		watcher, ok := watchers[action.GetNamespace()]
		if !ok {
			return true, nil, errors.New("unexpected watched namespace")
		}
		return true, watcher, nil
	})
	loops, _, remaining := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time { return now }
	loops.config.EventReadNamespaces = func(component, _ string) []string {
		switch component {
		case "observer":
			return []string{"team-a"}
		case "second":
			return []string{"team-b"}
		}
		return nil
	}
	departed := &recordingReconciler{requests: make(chan reconcile.Request, 32)}
	if err := loops.config.Controllers.Register("second", extension.Controller{
		ID:       "watcher",
		Observes: []extension.GroupKind{{Kind: "Event"}},
	}, departed); err != nil {
		t.Fatalf("register the second observer: %v", err)
	}
	ctx := context.Background()

	loops.sweepEvents(ctx)
	expectNoRequest(t, remaining.requests)

	loops.config.Controllers.Unregister("second")
	loops.sweepEvents(ctx)
	loops.eventMu.Lock()
	_, departedTracked := loops.eventStreams["second\x00watcher"]
	_, remainingTracked := loops.eventStreams["observer\x00watcher"]
	loops.eventMu.Unlock()
	if departedTracked {
		t.Fatal("the departed observer's stream is still tracked")
	}
	if !remainingTracked {
		t.Fatal("the remaining observer's stream was removed")
	}
	if !watchers["team-b"].IsStopped() {
		t.Fatal("the departed observer's watch was not stopped")
	}
	if watchers["team-a"].IsStopped() {
		t.Fatal("the remaining observer's watch was stopped")
	}

	watchers["team-a"].Add(coreEventObject("team-a", "after", "uid-a", "2", now.Add(-time.Minute)))
	request := awaitRequest(t, remaining.requests)
	if request.Group != "" || request.Kind != "Event" || request.Namespace != "team-a" || request.Name != "after" {
		t.Fatalf("remaining observer round = %+v, want core Event team-a/after", request)
	}
}

// TestCoreEventEnqueueEvaluatesAgeAtEnqueueTime pins KOSD-C-79's enqueue-time
// clock check: advancing the clock while the event is observed judges age
// against enqueue time, accepting age 0, refusing age >= 1h, and refusing
// genuinely future events.
func TestCoreEventEnqueueEvaluatesAgeAtEnqueueTime(t *testing.T) {
	base := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	var (
		mu  sync.Mutex
		now = base
	)
	seed := coreEventObject("team-a", "seed", "uid-seed", "1", base.Add(-5*time.Minute))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			coreEventsResource:  "EventList",
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, seed)
	watcher := watch.NewRaceFreeFake()
	client.PrependWatchReactor("events", func(clienttesting.Action) (bool, watch.Interface, error) {
		return true, watcher, nil
	})
	loops, _, recorder := newObservingLoops(t, client, extension.GroupKind{Kind: "Event"})
	loops.config.Now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	loops.config.EventReadNamespaces = func(string, string) []string { return []string{"team-a"} }

	// Advance the clock during the baseline list so a post-list read would differ
	// from a pre-list read.
	client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		now = base.Add(10 * time.Second)
		mu.Unlock()
		return false, nil, nil
	})
	loops.sweepEvents(context.Background())
	expectNoRequest(t, recorder.requests)
	mu.Lock()
	now = base.Add(20 * time.Second)
	mu.Unlock()

	// At enqueue time (base+20s), an Event created at base+20s has age 0 and
	// must be accepted; a pre-list clock (base) would have rejected it as future.
	watcher.Add(coreEventObject("team-a", "at-zero", "uid-zero", "2", base.Add(20*time.Second)))
	request := awaitRequest(t, recorder.requests)
	if request.Name != "at-zero" {
		t.Fatalf("age-0 round = %+v, want team-a/at-zero", request)
	}

	// An Event created at base+21s is genuinely in the future at base+20s, and
	// one created exactly an hour before (base-59m40s) has age == 1h at enqueue.
	// Neither may enqueue; a sentinel accepted Event follows so both are known
	// processed.
	watcher.Add(coreEventObject("team-a", "future", "uid-future", "3", base.Add(21*time.Second)))
	watcher.Add(coreEventObject("team-a", "at-one-hour", "uid-hour", "4", base.Add(-59*time.Minute-40*time.Second)))
	watcher.Add(coreEventObject("team-a", "sentinel", "uid-sentinel", "5", base.Add(19*time.Second)))
	if request := awaitRequest(t, recorder.requests); request.Name != "sentinel" {
		t.Fatalf("next accepted round = %+v, want sentinel after rejecting future and boundary events", request)
	}
	expectNoRequest(t, recorder.requests)
}

// TestRuntimeManagerDistinguishesSameKindEventAcrossGroups pins KOSD-C-78 and
// KOSD-C-79: a controller managing its own group's Event and observing core
// Event routes each class to its exact group/resource and applies core Event
// pre-acceptance checks only to core Event.
func TestRuntimeManagerDistinguishesSameKindEventAcrossGroups(t *testing.T) {
	const customEventGroup = "widgets.example.test"
	now := time.Now().UTC()
	pki := newRuntimePKI(t)
	var (
		mu       sync.Mutex
		triggers []controllerTrigger
	)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, func(trigger controllerTrigger) {
		mu.Lock()
		triggers = append(triggers, trigger)
		mu.Unlock()
	})
	component := extension.ComponentResult{
		Name:       "demo",
		Generation: 3,
		Identifier: "demo.widgets",
		Phase:      extension.PhaseReady,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: customEventGroup, Kind: "Event", Resource: "widgetevents",
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:       "widget",
				Manages:  []extension.GroupKind{{Group: customEventGroup, Kind: "Event"}},
				Observes: []extension.GroupKind{{Group: "", Kind: "Event"}},
				Runtime:  &extension.ControllerRuntime{Image: runtimeImage},
			}},
		},
	}
	registration := runtimeRegistration(server.URL, pki)
	registration.Reads = []ControllerReadGrant{{
		Group: "", Resource: "events", Scope: "Namespaced", Namespaces: []string{"team-a"},
	}}
	kube := runtimeKube(t, pki, server.URL, []ControllerRegistration{registration})
	expiredCoreEvent := coreEventObject("team-a", "expired", "uid-exp", "1", now.Add(-2*time.Hour))
	freshCoreEvent := coreEventObject("team-a", "fresh", "uid-fresh", "2", now.Add(-time.Minute))
	dynamicClient := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{coreEventsResource: "EventList"},
		expiredCoreEvent, freshCoreEvent)

	manager := NewRuntimeManager(RuntimeManagerOptions{
		Kube:    kube,
		Dynamic: dynamicClient,
		Resources: map[schema.GroupKind]string{
			{Group: customEventGroup, Kind: "Event"}: "widgetevents",
		},
		Log: slog.New(slog.DiscardHandler),
	})
	manager.Refresh(context.Background())
	if condition := manager.ControllerReady(context.Background(), component); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %+v, want ready", condition)
	}
	reconciler, ok := manager.Dispatch(component, component.Contributions.Controllers[0])
	if !ok {
		t.Fatal("ready controller managing custom Event and observing core Event was not dispatched")
	}

	// The extension's own Event class routes to customEventGroup/widgetevents
	// without running core Event pre-acceptance checks (even in another namespace
	// or without a core Event object of that name).
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{
		Group: customEventGroup, Kind: "Event", Namespace: "team-b", Name: "custom-one",
	}); err != nil {
		t.Fatalf("custom Event round: %v", err)
	}
	mu.Lock()
	if len(triggers) != 1 || triggers[0].Group != customEventGroup || triggers[0].Resource != "widgetevents" ||
		triggers[0].Namespace != "team-b" || triggers[0].Name != "custom-one" {
		mu.Unlock()
		t.Fatalf("custom Event triggers = %+v, want %s/widgetevents team-b/custom-one", triggers, customEventGroup)
	}
	triggers = nil
	mu.Unlock()

	// Core Event routes to ""/events and enforces the core Event age/scope checks.
	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{
		Group: "", Kind: "Event", Namespace: "team-a", Name: "expired",
	}); err != nil {
		t.Fatalf("expired core Event round: %v", err)
	}
	expectNoTrigger(t, &mu, &triggers)

	if _, err := reconciler.Reconcile(context.Background(), reconcile.Request{
		Group: "", Kind: "Event", Namespace: "team-a", Name: "fresh",
	}); err != nil {
		t.Fatalf("fresh core Event round: %v", err)
	}
	mu.Lock()
	if len(triggers) != 1 || triggers[0].Group != "" || triggers[0].Resource != "events" ||
		triggers[0].Namespace != "team-a" || triggers[0].Name != "fresh" {
		mu.Unlock()
		t.Fatalf("core Event triggers = %+v, want core events team-a/fresh", triggers)
	}
	mu.Unlock()
}

// waitUntil polls a condition until it holds or the test deadline passes.
func waitUntil(t *testing.T, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

// TestRuntimeManagerRequiresCoreEventReadGrant pins KOSD-C-78/KOSD-C-118:
// observing core Event without an approved per-namespace read grant leaves
// the controller unavailable and undispatched; an approved grant makes it
// ready and maps the target to core events.
func TestRuntimeManagerRequiresCoreEventReadGrant(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	component := runtimeComponent()
	component.Contributions.Controllers[0].Observes = []extension.GroupKind{{Kind: "Event"}}
	contribution := component.Contributions.Controllers[0]

	withoutGrant := runtimeRegistration(server.URL, pki)
	kube := runtimeKube(t, pki, server.URL, []ControllerRegistration{withoutGrant})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	condition := manager.ControllerReady(context.Background(), component)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("condition = %+v, want unavailable without an Event read grant", condition)
	}
	if _, ok := manager.Dispatch(component, contribution); ok {
		t.Fatal("a controller observing core Event without a read grant was dispatched")
	}
	if namespaces := manager.EventReadNamespaces(component.Name, contribution.ID); len(namespaces) != 0 {
		t.Fatalf("event namespaces = %v, want none", namespaces)
	}

	emptyNamespaces := withoutGrant
	emptyNamespaces.Reads = []ControllerReadGrant{{Group: "", Resource: "events", Scope: "Namespaced"}}
	kube = runtimeKube(t, pki, server.URL, []ControllerRegistration{emptyNamespaces})
	manager = runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	condition = manager.ControllerReady(context.Background(), component)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != extension.ReasonControllerUnavailable {
		t.Fatalf("condition = %+v, want unavailable without an approved namespace", condition)
	}

	withGrant := withoutGrant
	withGrant.Reads = []ControllerReadGrant{{
		Group: "", Resource: "events", Scope: "Namespaced", Namespaces: []string{"team-a", "team-b"},
	}}
	kube = runtimeKube(t, pki, server.URL, []ControllerRegistration{withGrant})
	manager = runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	condition = manager.ControllerReady(context.Background(), component)
	if condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %+v, want ready with an Event read grant", condition)
	}
	if namespaces := manager.EventReadNamespaces(component.Name, contribution.ID); len(namespaces) != 2 ||
		namespaces[0] != "team-a" || namespaces[1] != "team-b" {
		t.Fatalf("event namespaces = %v, want [team-a team-b]", namespaces)
	}
	reconciler, ok := manager.Dispatch(component, contribution)
	if !ok {
		t.Fatal("a ready controller observing core Event was not dispatched")
	}
	remote, isRemote := reconciler.(remoteReconciler)
	eventTarget := schema.GroupKind{Kind: "Event"}
	if !isRemote || remote.targets[eventTarget].group != "" || remote.targets[eventTarget].resource != "events" {
		t.Fatalf("reconciler = %#v, want the core events target", reconciler)
	}
}

// TestRemoteReconciler__CoreEventPreAcceptanceChecksScopeAgeAndExistence pins
// KOSD-C-79's second age check: before the backend accepts a queued Event
// round, the namespace must still be approved, the live Event must exist, and
// its age must still be inside 0 <= age < 1h.
func TestRemoteReconciler__CoreEventPreAcceptanceChecksScopeAgeAndExistence(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	event := coreEventObject("team-a", "one", "uid-1", "1", now.Add(-59*time.Minute-50*time.Second))
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{coreEventsResource: "EventList"}, event)
	var (
		mu       sync.Mutex
		triggers []controllerTrigger
	)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var trigger controllerTrigger
		_ = json.Unmarshal(body, &trigger)
		mu.Lock()
		triggers = append(triggers, trigger)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	reconciler := remoteReconciler{
		client:          server.Client(),
		endpoint:        server.URL,
		targets:         map[schema.GroupKind]controllerTarget{{Kind: "Event"}: {group: "", resource: "events"}},
		dynamic:         client,
		clock:           func() time.Time { return now },
		eventNamespaces: func() []string { return []string{"team-a"} },
	}
	request := reconcile.Request{Kind: "Event", Namespace: "team-a", Name: "one"}

	// 59m50s old at enqueue, now 60m05s old at acceptance: no POST.
	reconciler.clock = func() time.Time { return now.Add(15 * time.Second) }
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("expired Event round: %v", err)
	}
	expectNoTrigger(t, &mu, &triggers)

	// Inside the window and approved: one POST with the event payload.
	reconciler.clock = func() time.Time { return now }
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("accepted Event round: %v", err)
	}
	mu.Lock()
	if len(triggers) != 1 {
		mu.Unlock()
		t.Fatalf("triggers = %v, want one POST", triggers)
	}
	trigger := triggers[0]
	mu.Unlock()
	if trigger.Group != "" || trigger.Resource != "events" || trigger.Namespace != "team-a" || trigger.Name != "one" {
		t.Fatalf("payload = %+v, want core events team-a/one", trigger)
	}
	mu.Lock()
	triggers = nil
	mu.Unlock()

	// A withdrawn namespace settles without a POST.
	reconciler.eventNamespaces = func() []string { return []string{"team-b"} }
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("withdrawn namespace round: %v", err)
	}
	expectNoTrigger(t, &mu, &triggers)
	reconciler.eventNamespaces = func() []string { return []string{"team-a"} }

	// A disappeared Event settles without a POST.
	if err := client.Resource(coreEventsResource).Namespace("team-a").Delete(context.Background(), "one", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete event: %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("disappeared event round: %v", err)
	}
	expectNoTrigger(t, &mu, &triggers)

	// A read failure asks the loop to retry and sends no POST.
	client.PrependReactor("get", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, err := reconciler.Reconcile(context.Background(), request); err == nil {
		t.Fatal("a failed pre-acceptance read returned no retry error")
	}
	expectNoTrigger(t, &mu, &triggers)
}

// expectNoTrigger asserts the backend received no reconcile POST.
func expectNoTrigger(t *testing.T, mu *sync.Mutex, triggers *[]controllerTrigger) {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if len(*triggers) != 0 {
		t.Fatalf("backend received %v, want no POST", *triggers)
	}
}
