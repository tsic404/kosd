package controlplane

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// coverStoredApplication is one stored application the source cases read.
func coverStoredApplication() map[string]any {
	return map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "default", "uid": "app-1"},
		"spec":       map[string]any{"owner": "alice"},
	}
}

// TestClusterSource__readsThroughTheClusterClient covers C-13's live source:
// every read carries the read time, and the namespace scope follows the class.
func TestClusterSource__readsThroughTheClusterClient(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(),
		&unstructured.Unstructured{Object: coverStoredApplication()},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1",
			"kind":       "SystemComponent",
			"metadata":   map[string]any{"name": "terminal", "uid": "comp-1"},
		}},
	)
	source := NewClusterSource(client)
	applicationType := kernelTypeOf(t, "Application")

	listed, err := source.List(context.Background(), applicationType, "default")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(listed) != 1 || listed[0].Object["kind"] != "Application" {
		t.Fatalf("listed = %+v, want the stored application", listed)
	}
	if listed[0].ObservedAt.IsZero() {
		t.Fatal("a live list carries no observation time")
	}

	observed, err := source.Get(context.Background(), applicationType, "default", "shop")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if textIn(observed.Object, "metadata", "name") != "shop" || observed.ObservedAt.IsZero() {
		t.Fatalf("observed = %+v, want the stored object and its read time", observed)
	}

	components, err := source.List(context.Background(), kernelTypeOf(t, "SystemComponent"), "default")
	if err != nil {
		t.Fatalf("cluster-scoped list: %v", err)
	}
	if len(components) != 1 {
		t.Fatalf("cluster-scoped list = %+v, want the stored component", components)
	}

	if _, err := source.Get(context.Background(), applicationType, "default", "absent"); err == nil {
		t.Fatal("a missing object answered with an observation")
	}
}

// TestCachedSource__servesTheLastSuccessfulReadOnAFailure covers C-56: a live
// read fills the cache, a failing live read answers from it with the original
// observation time, and a cache miss keeps the live error.
func TestCachedSource__servesTheLastSuccessfulReadOnAFailure(t *testing.T) {
	live := &fakeSource{objects: []ObservedObject{observe(coverStoredApplication())}}
	cached := NewCachedSource(live)
	applicationType := kernelTypeOf(t, "Application")

	listed, err := cached.List(context.Background(), applicationType, "default")
	if err != nil || len(listed) != 1 {
		t.Fatalf("first list = %+v %v", listed, err)
	}
	firstObservedAt := listed[0].ObservedAt

	live.listErr = errors.New("api down")
	failed, err := cached.List(context.Background(), applicationType, "default")
	if err != nil {
		t.Fatalf("cached list: %v", err)
	}
	if len(failed) != 1 || !failed[0].ObservedAt.Equal(firstObservedAt) {
		t.Fatalf("cached list = %+v, want the earlier observation", failed)
	}
	metadata := failed[0].Object["metadata"].(map[string]any)
	metadata["name"] = "mutated"
	again, err := cached.List(context.Background(), applicationType, "default")
	if err != nil {
		t.Fatalf("second cached list: %v", err)
	}
	if textIn(again[0].Object, "metadata", "name") != "shop" {
		t.Fatal("a caller changed the cache through the list it was handed")
	}

	if _, err := cached.List(context.Background(), kernelTypeOf(t, "Volume"), ""); err == nil {
		t.Fatal("a cache miss answered with a copy instead of the live error")
	}

	live.listErr = nil
	observed, err := cached.Get(context.Background(), applicationType, "default", "shop")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	getObservedAt := observed.ObservedAt
	live.getErr = errors.New("api down")
	failedGet, err := cached.Get(context.Background(), applicationType, "default", "shop")
	if err != nil {
		t.Fatalf("cached get: %v", err)
	}
	if !failedGet.ObservedAt.Equal(getObservedAt) {
		t.Fatalf("cached get observedAt = %v, want %v", failedGet.ObservedAt, getObservedAt)
	}
	failedGet.Object["metadata"].(map[string]any)["name"] = "mutated"
	againGet, err := cached.Get(context.Background(), applicationType, "default", "shop")
	if err != nil {
		t.Fatalf("second cached get: %v", err)
	}
	if textIn(againGet.Object, "metadata", "name") != "shop" {
		t.Fatal("a caller changed the cached object through the value it was handed")
	}
	if _, err := cached.Get(context.Background(), applicationType, "default", "absent"); err == nil {
		t.Fatal("a get cache miss answered with a copy instead of the live error")
	}
}

// TestWriteError__rendersTheStatusOfItsCode covers C-12's exported entry: a
// caller outside the package gets the envelope and the status the code owns.
func TestWriteError__rendersTheStatusOfItsCode(t *testing.T) {
	recorder := httptest.NewRecorder()
	WriteError(recorder, notFound("对象 不存在"))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeNotFound {
		t.Fatalf("code = %q, want %q", failure.Code, CodeNotFound)
	}
}

// TestFirstNonEmpty__returnsTheFirstValueThatIsSet covers the identity helper
// of the resolution failures: the first non-empty value wins, even when later
// values are longer.
func TestFirstNonEmpty__returnsTheFirstValueThatIsSet(t *testing.T) {
	if got := firstNonEmpty("", "", "third"); got != "third" {
		t.Fatalf("firstNonEmpty = %q, want third", got)
	}
	if got := firstNonEmpty("", ""); got != "" {
		t.Fatalf("firstNonEmpty of nothing = %q, want empty", got)
	}
}

// TestTerminalPublicHandler__mountsOnlyTheTokenRoutes covers KOSD-C-91: the
// token-only surface serves attach and input ahead of the console gate, and a
// deployment without a terminal service answers every path as unserved.
func TestTerminalPublicHandler__mountsOnlyTheTokenRoutes(t *testing.T) {
	bare := routingServer(t, nil)
	recorder := httptest.NewRecorder()
	bare.TerminalPublicHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/s-1/attach", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("a surface without terminal service answered %d, want 404", recorder.Code)
	}

	ts := newTerminalTestServer()
	recorder = httptest.NewRecorder()
	ts.server.TerminalPublicHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/nowhere", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("an unserved public path answered %d, want 404", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	ts.server.TerminalPublicHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/v1/terminal/sessions/s-1/attach", nil))
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("attach without a token answered %d, want 401", recorder.Code)
	}
}

// coverFlakySource fails its first reads before it answers from the fixed set.
type coverFlakySource struct {
	fakeSource
	failures int
	err      error
}

// Get implements ObjectSource.
func (s *coverFlakySource) Get(ctx context.Context, objectType ObjectType, namespace, name string) (ObservedObject, error) {
	if s.failures > 0 {
		s.failures--
		return ObservedObject{}, s.err
	}
	return s.fakeSource.Get(ctx, objectType, namespace, name)
}

// TestAwaitObject__retriesAWriteTheSourceCannotReadYet covers C-12: a create
// racing the source's fill is re-read, and a source that never catches up
// returns the last read error.
func TestAwaitObject__retriesAWriteTheSourceCannotReadYet(t *testing.T) {
	source := &coverFlakySource{
		fakeSource: fakeSource{objects: []ObservedObject{observe(coverStoredApplication())}},
		failures:   2,
		err:        errors.New("not visible yet"),
	}
	server := routingServer(t, func(config *Config) { config.Source = source })
	observed, err := server.awaitObject(context.Background(), kernelTypeOf(t, "Application"),
		ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop"})
	if err != nil {
		t.Fatalf("awaitObject after transient failures: %v", err)
	}
	if textIn(observed.Object, "metadata", "name") != "shop" {
		t.Fatalf("observed = %+v, want the stored object", observed)
	}

	source.failures = readRetryAttempts + 1
	if _, err := server.awaitObject(context.Background(), kernelTypeOf(t, "Application"),
		ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop"}); err == nil {
		t.Fatal("a source that never catches up answered with an object")
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	source.failures = readRetryAttempts
	if _, err := server.awaitObject(cancelled, kernelTypeOf(t, "Application"),
		ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled await = %v, want the context error", err)
	}
}
