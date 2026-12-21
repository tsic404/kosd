package kernel

import (
	"context"
	"log/slog"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
)

var widgetClassResource = schema.GroupVersionResource{Group: "widgets.example.test", Version: "v1", Resource: "widgets"}

// observedWidget builds a Widget in the extension's own API group.
func observedWidget(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.example.test/v1",
		"kind":       "Widget",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
	}}
}

func newObservingLoops(t *testing.T, client *fake.FakeDynamicClient, observed ...extension.GroupKind) (*kernelLoops, *recordingReconciler, *recordingReconciler) {
	t.Helper()
	recorder := &recordingReconciler{requests: make(chan reconcile.Request, 32)}
	extensionRecorder := &recordingReconciler{requests: make(chan reconcile.Request, 32)}
	controller, err := reconcile.NewController(recorder, reconcile.Options{Workers: 1})
	if err != nil {
		t.Fatalf("build the observing controller: %v", err)
	}
	set := extension.NewControllerSet(1)
	if err := set.Register("observer", extension.Controller{
		ID:       "watcher",
		Manages:  []extension.GroupKind{{Group: "widgets.example.test", Kind: "Widget"}},
		Observes: observed,
	}, extensionRecorder); err != nil {
		t.Fatalf("register the observing controller: %v", err)
	}
	loops := &kernelLoops{
		config: loopConfig{
			Dynamic:     client,
			Projection:  NewProjection(),
			Controllers: set,
			Logger:      slog.New(slog.DiscardHandler),
		},
		hosted: map[string]string{},
		seen:   map[string]map[string]struct{}{},
	}
	loops.observers = append(loops.observers, observer{kind: "Endpoint", controller: controller})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		controller.Run(ctx)
	}()
	setDone := make(chan struct{})
	go func() {
		defer close(setDone)
		set.Run(ctx)
	}()
	t.Cleanup(func() {
		loops.stopAllEventStreams()
		cancel()
		<-done
		<-setDone
	})
	return loops, recorder, extensionRecorder
}

func projectWidgetClass(t *testing.T, loops *kernelLoops) {
	t.Helper()
	declaration := extension.Declaration{
		Identifier: "demo.widgets", Version: "1.0.0", APIGroup: "widgets.example.test",
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: "widgets.example.test", Kind: "Widget", Resource: "widgets",
				Versions: []string{"v1"}, Namespaced: true,
			}},
		},
	}
	content, digest, err := extension.Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack the widget declaration: %v", err)
	}
	assessment := extension.Evaluate([]extension.Request{{
		Name: "builtin-controller", Created: time.Now(),
		Package: &extension.Package{Reference: "widget", Digest: digest, Content: content},
	}})
	loops.config.Projection.Publish(assessment.Registry)
}

// TestSweepDeliversObservedKernelClass pins KOSD-C-78/C-79: an observed class
// is seeded on activation without a round, and only a later change is delivered.
func TestSweepDeliversObservedKernelClass(t *testing.T) {
	route := endpointObject("observed-route")
	route.Object["spec"] = map[string]any{"host": "before.test"}
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, route)
	loops, _, extensionRecorder := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Endpoint"})
	projectWidgetClass(t, loops)
	ctx := context.Background()

	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)

	stored, err := client.Resource(endpointResource).Namespace("default").Get(ctx, "observed-route", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read endpoint: %v", err)
	}
	stored.Object["spec"] = map[string]any{"host": "after.test"}
	if _, err := client.Resource(endpointResource).Namespace("default").Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update endpoint: %v", err)
	}
	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Kind != "Endpoint" || request.Name != "observed-route" {
		t.Fatalf("changed sweep delivered %s/%s, want Endpoint/observed-route", request.Kind, request.Name)
	}

	// The changed object is now the baseline; a stable second sweep is silent.
	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)

	if err := client.Resource(endpointResource).Namespace("default").Delete(ctx, "observed-route", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete endpoint: %v", err)
	}
	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Name != "observed-route" {
		t.Fatalf("deleted sweep delivered %s, want observed-route", request.Name)
	}
}

// TestSweepBackfillsManagedObjectsOnce pins the activation half of KOSD-C-79:
// a controller receives one round for every managed object when activated, then
// only later changes and deletions, never a stable object every sweep.
func TestSweepBackfillsManagedObjectsOnce(t *testing.T) {
	widget := observedWidget("one")
	widget.Object["spec"] = map[string]any{"size": "small"}
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, widget)
	loops, _, extensionRecorder := newObservingLoops(t, client)
	projectWidgetClass(t, loops)
	ctx := context.Background()

	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Kind != "Widget" || request.Name != "one" {
		t.Fatalf("activation delivered %s/%s, want Widget/one", request.Kind, request.Name)
	}
	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)

	stored, err := client.Resource(widgetClassResource).Namespace("default").Get(ctx, "one", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read widget: %v", err)
	}
	stored.Object["spec"] = map[string]any{"size": "large"}
	if _, err := client.Resource(widgetClassResource).Namespace("default").Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update widget: %v", err)
	}
	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Kind != "Widget" || request.Name != "one" {
		t.Fatalf("changed sweep delivered %s/%s, want Widget/one", request.Kind, request.Name)
	}
}

// TestSweepDoesNotDeliverUnobservedKernelClass pins the other half of
// KOSD-C-78: a change to a class an extension controller did not declare as
// observed must not trigger its loop.
func TestSweepDoesNotDeliverUnobservedKernelClass(t *testing.T) {
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		},
		endpointObject("unobserved-route"))
	loops, _, extensionRecorder := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Provider"})
	projectWidgetClass(t, loops)

	loops.sweep(context.Background())
	stored, err := client.Resource(endpointResource).Namespace("default").Get(context.Background(), "unobserved-route", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read endpoint: %v", err)
	}
	stored.Object["spec"] = map[string]any{"host": "changed.test"}
	if _, err := client.Resource(endpointResource).Namespace("default").Update(context.Background(), stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update endpoint: %v", err)
	}
	loops.sweep(context.Background())
	expectNoRequest(t, extensionRecorder.requests)
}

// TestSweepStopsDeliveringAfterDisable pins KOSD-C-80: a disabled controller
// stops receiving rounds even for a class it declared in its observation set.
func TestSweepStopsDeliveringAfterDisable(t *testing.T) {
	route := endpointObject("observed-route")
	route.Object["spec"] = map[string]any{"host": "before.test"}
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, route)
	loops, _, extensionRecorder := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Endpoint"})
	projectWidgetClass(t, loops)
	ctx := context.Background()

	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)
	loops.config.Controllers.SetEnabled("observer", false)

	stored, err := client.Resource(endpointResource).Namespace("default").Get(ctx, "observed-route", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read endpoint: %v", err)
	}
	stored.Object["spec"] = map[string]any{"host": "changed-while-disabled.test"}
	if _, err := client.Resource(endpointResource).Namespace("default").Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update endpoint: %v", err)
	}
	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)

	// Re-enable is a new activation: seed the current failure baseline without
	// replaying the change made while disabled, then deliver the next one.
	loops.config.Controllers.SetEnabled("observer", true)
	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)
	stored, err = client.Resource(endpointResource).Namespace("default").Get(ctx, "observed-route", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read endpoint after enable: %v", err)
	}
	stored.Object["spec"] = map[string]any{"host": "after-enable.test"}
	if _, err := client.Resource(endpointResource).Namespace("default").Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update endpoint after enable: %v", err)
	}
	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Name != "observed-route" {
		t.Fatalf("re-enabled sweep delivered %s, want observed-route", request.Name)
	}
}

// TestSweepDeliversSameNameReplacement pins C-79's identity boundary: a
// same-name object recreated with a new UID is a different object and must wake
// the observer once even though spec and status are unchanged.
func TestSweepDeliversSameNameReplacement(t *testing.T) {
	route := endpointObject("recreated-route")
	route.SetUID("uid-old")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, route)
	loops, _, extensionRecorder := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Endpoint"})
	projectWidgetClass(t, loops)
	ctx := context.Background()

	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)

	replacement := route.DeepCopy()
	replacement.SetUID("uid-new")
	if _, err := client.Resource(endpointResource).Namespace("default").Update(ctx, replacement, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("recreate endpoint: %v", err)
	}
	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Name != "recreated-route" {
		t.Fatalf("replacement sweep delivered %s, want recreated-route", request.Name)
	}

	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)
}
