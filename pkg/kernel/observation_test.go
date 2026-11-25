package kernel

import (
	"context"
	"log/slog"
	"testing"
	"time"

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

// TestSweepDeliversObservedKernelClass pins KOSD-C-78/C-79: a controller with an
// implementation receives changes to the non-managed classes in its observation
// set, not only rounds for the classes it manages.
func TestSweepDeliversObservedKernelClass(t *testing.T) {
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		}, endpointObject("observed-route"))
	loops, _, extensionRecorder := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Endpoint"})
	projectWidgetClass(t, loops)
	ctx := context.Background()

	loops.sweep(ctx)
	if request := awaitRequest(t, extensionRecorder.requests); request.Kind != "Endpoint" || request.Name != "observed-route" {
		t.Fatalf("first sweep delivered %s/%s, want Endpoint/observed-route", request.Kind, request.Name)
	}
	expectNoRequest(t, extensionRecorder.requests)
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
	expectNoRequest(t, extensionRecorder.requests)
}

// TestSweepStopsDeliveringAfterDisable pins KOSD-C-80: a disabled controller
// stops receiving rounds even for a class it declared in its observation set.
func TestSweepStopsDeliveringAfterDisable(t *testing.T) {
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			endpointResource:    "EndpointList",
			widgetClassResource: "WidgetList",
		},
		endpointObject("observed-route"))
	loops, _, extensionRecorder := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Endpoint"})
	projectWidgetClass(t, loops)
	ctx := context.Background()

	loops.sweep(ctx)
	awaitRequest(t, extensionRecorder.requests)
	loops.config.Controllers.SetEnabled("observer", false)
	loops.sweep(ctx)
	expectNoRequest(t, extensionRecorder.requests)
}
