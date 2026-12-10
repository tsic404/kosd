package discovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/extension"
)

// discoveryConfigMaps is the one class the cases read.
var discoveryConfigMaps = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

// discoveryClient is the fake cluster the adapters read.
func discoveryClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{discoveryConfigMaps: "ConfigMapList"}, objects...)
}

// configMapObject builds one stored ConfigMap.
func configMapObject(namespace, name string, labels map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": name, "namespace": namespace, "labels": labels},
		"data":       map[string]any{"key": "value"},
	}}
}

// TestRun__ReadsOnlyTheDeclaredNamespaceAndSelectorAndReportsNothingElse pins
// C-25's read-only discovery: an inactive adapter reports nothing, the scope's
// namespace and label selector narrow the objects, and only declared fields
// that exist are reported.
// KOSD-TC-11.
func TestRun__ReadsOnlyTheDeclaredNamespaceAndSelectorAndReportsNothingElse(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	client := discoveryClient(
		configMapObject("apps", "selected", map[string]any{"app": "web"}),
		configMapObject("apps", "unselected", map[string]any{"app": "db"}),
		configMapObject("other", "elsewhere", map[string]any{"app": "web"}),
	)
	runner := &Runner{
		Dynamic:   client,
		Resources: Resources{{Kind: "ConfigMap"}: discoveryConfigMaps},
		Now:       func() time.Time { return now },
		Adapters: []Adapter{
			{ID: "inactive", Covers: []schema.GroupKind{{Kind: "ConfigMap"}}, IsActive: false},
			{
				ID: "active", Covers: []schema.GroupKind{{Kind: "ConfigMap"}},
				Collector: "node-a", IsActive: true,
				Fields: []string{"metadata.labels", "data.missing", ""},
				Scope:  Scope{Namespaces: []string{"apps"}, LabelSelector: "app=web"},
			},
		},
	}
	reports, err := runner.Run(ctx)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %+v, want only the scoped object", reports)
	}
	report := reports[0]
	if report.Adapter != "active" || report.Collector != "node-a" ||
		report.Ref.Namespace != "apps" || report.Ref.Name != "selected" ||
		!report.ObservedAt.Equal(now) {
		t.Fatalf("report = %+v", report)
	}
	if len(report.Fields) != 1 || report.Fields["metadata.labels"] == nil {
		t.Fatalf("fields = %+v, want only the declared path that exists", report.Fields)
	}

	// A record of the same object carries the same identity.
	if got := report.Ref.String(); got != "/ConfigMap/apps/selected" {
		t.Fatalf("ref = %q, want the group-less rendering", got)
	}
	clusterScoped := Ref{Group: "kos.tsic.top", Kind: "NodeDevice", Name: "node-a"}
	if got := clusterScoped.String(); got != "kos.tsic.top/NodeDevice/node-a" {
		t.Fatalf("cluster-scoped ref = %q", got)
	}
}

// TestRun__CollectsEveryFailureAndKeepsReading pins C-25's isolation: an
// invalid selector, a missing resource mapping and an unreadable class are all
// collected, and the remaining adapter still reports.
// KOSD-TC-11.
func TestRun__CollectsEveryFailureAndKeepsReading(t *testing.T) {
	ctx := context.Background()
	client := discoveryClient(configMapObject("apps", "one", nil))
	failing := discoveryClient(configMapObject("apps", "one", nil))
	failing.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	runner := &Runner{
		Dynamic:   failing,
		Resources: Resources{{Kind: "ConfigMap"}: discoveryConfigMaps},
		Adapters: []Adapter{
			{ID: "bad-selector", Covers: []schema.GroupKind{{Kind: "ConfigMap"}}, IsActive: true,
				Scope: Scope{LabelSelector: "app in ("}},
			{ID: "no-resource", Covers: []schema.GroupKind{{Kind: "Secret"}}, IsActive: true},
			{ID: "unreadable", Covers: []schema.GroupKind{{Kind: "ConfigMap"}}, IsActive: true},
		},
	}
	if _, err := runner.Run(ctx); err == nil {
		t.Fatal("the failed adapters were reported as a clean round")
	}

	// One adapter's report survives the others' failures.
	runner.Dynamic = client
	runner.Adapters = []Adapter{
		{ID: "broken", Covers: []schema.GroupKind{{Kind: "Secret"}}, IsActive: true},
		{ID: "working", Covers: []schema.GroupKind{{Kind: "ConfigMap"}}, IsActive: true},
	}
	reports, err := runner.Run(ctx)
	if err == nil || len(reports) != 1 || reports[0].Adapter != "working" {
		t.Fatalf("reports = %+v, err = %v, want the working adapter's report", reports, err)
	}

	if _, err := (&Runner{Adapters: []Adapter{{ID: "x"}}}).Run(ctx); err == nil {
		t.Fatal("a runner without a dynamic client ran")
	}
}

// TestIndex__KeepsEveryReportingAdapterAndDropsTheDepartedOnes pins C-25's
// multi-source index: one object keeps every adapter that reported it in sorted
// order, a replaced run removes an adapter that stopped reporting, and an
// object nobody reported has no sources.
// KOSD-TC-11.
func TestIndex__KeepsEveryReportingAdapterAndDropsTheDepartedOnes(t *testing.T) {
	index := NewIndex()
	object := Ref{Group: "kos.tsic.top", Kind: "Application", Namespace: "apps", Name: "shop"}
	index.Replace([]Report{
		{Adapter: "zeta", Ref: object},
		{Adapter: "alpha", Ref: object},
		{Adapter: "alpha", Ref: Ref{Group: "kos.tsic.top", Kind: "Application", Namespace: "apps", Name: "cache"}},
	})
	sources := index.Sources("kos.tsic.top", "Application", "apps", "shop")
	if len(sources) != 2 || sources[0] != "alpha" || sources[1] != "zeta" {
		t.Fatalf("sources = %v, want both adapters sorted", sources)
	}

	index.Replace([]Report{{Adapter: "alpha", Ref: object}})
	if sources := index.Sources("kos.tsic.top", "Application", "apps", "shop"); len(sources) != 1 || sources[0] != "alpha" {
		t.Fatalf("sources after replace = %v, want only the reporting adapter", sources)
	}
	if sources := index.Sources("kos.tsic.top", "Application", "apps", "cache"); len(sources) != 0 {
		t.Fatalf("sources of a departed object = %v, want none", sources)
	}

	// A nil index answers no sources instead of panicking.
	var missing *Index
	if sources := missing.Sources("kos.tsic.top", "Application", "apps", "shop"); len(sources) != 0 {
		t.Fatalf("nil index sources = %v, want none", sources)
	}
}

// TestFromDeclaration__CopiesTheDeclarationsScopeAndFields pins the adapter the
// loader builds: the declaration's identity, collector, covers, scope and field
// set are carried, and the adapter starts active.
// KOSD-TC-11.
func TestFromDeclaration__CopiesTheDeclarationsScopeAndFields(t *testing.T) {
	declaration := extension.DiscoveryAdapter{
		ID:        "nodes",
		Collector: "node-a",
		Covers:    []extension.GroupKind{{Group: "", Kind: "Node"}},
		Scope:     extension.DiscoveryScope{Namespaces: []string{"apps"}, LabelSelector: "app=web"},
		Fields:    []string{"status.nodeInfo"},
	}
	adapter := FromDeclaration(declaration)
	if adapter.ID != "nodes" || adapter.Collector != "node-a" || !adapter.IsActive {
		t.Fatalf("adapter = %+v, want the declaration identity and activation", adapter)
	}
	if len(adapter.Covers) != 1 || adapter.Covers[0].Kind != "Node" {
		t.Fatalf("covers = %+v, want the declared kind", adapter.Covers)
	}
	if len(adapter.Scope.Namespaces) != 1 || adapter.Scope.LabelSelector != "app=web" {
		t.Fatalf("scope = %+v, want the declared scope", adapter.Scope)
	}
	// The slice is a copy: a later edit of the declaration must not change the
	// running adapter.
	declaration.Fields[0] = "changed"
	if adapter.Fields[0] != "status.nodeInfo" {
		t.Fatal("the adapter shares the declaration's field slice")
	}
}
