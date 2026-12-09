package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// clusterClient is the fake cluster a page source reads.
func clusterClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: "v1beta1", Resource: "applications"}: "ApplicationList",
		{Version: "v1", Resource: "nodes"}:                               "NodeList",
		{Version: "v1", Resource: "events"}:                              "EventList",
	}, objects...)
}

// applicationObject builds one stored application.
func applicationObject(namespace, name, owner string, members ...string) *unstructured.Unstructured {
	entries := make([]any, 0, len(members))
	for _, member := range members {
		entries = append(entries, member)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"owner": owner, "visibility": map[string]any{"members": entries}},
	}}
}

// TestKernelType__ResolvesOnlyTheClosedKindSet pins C-01 at the page seam: a
// kernel kind resolves to its served class with its scope, and a kind outside
// the model is refused as an unknown declaration.
// KOSD-TC-30.
func TestKernelType__ResolvesOnlyTheClosedKindSet(t *testing.T) {
	application, failure := KernelType("Application")
	if failure != nil {
		t.Fatalf("Application = %+v, %v", application, failure)
	}
	if application.Group != api.Group || application.Version != "v1beta1" ||
		application.Resource != "applications" || !application.Namespaced {
		t.Fatalf("Application type = %+v, want the namespaced kernel class", application)
	}
	provider, failure := KernelType("Provider")
	if failure != nil || provider.Namespaced || provider.Resource != "providers" {
		t.Fatalf("Provider = %+v, %v, want the cluster-scoped class", provider, failure)
	}
	if _, failure := KernelType("Widget"); failure == nil || failure.Code != controlplane.CodeInternal {
		t.Fatalf("Widget = %+v, want an unknown-kind refusal", failure)
	}
}

// TestStatusKinds__DerivesTheEightStatusWriters pins C-07's derived set: the
// kinds with a status writer are the ones a scan judges, and the two without
// one are absent.
// KOSD-TC-30.
func TestStatusKinds__DerivesTheEightStatusWriters(t *testing.T) {
	kinds := StatusKinds()
	if len(kinds) != 8 {
		t.Fatalf("status kinds = %v, want the eight kinds with a status writer", kinds)
	}
	seen := map[string]bool{}
	for _, kind := range kinds {
		seen[kind] = true
	}
	for _, kind := range []string{"Application", "Volume", "Provider", "VolumeMigration"} {
		if !seen[kind] {
			t.Fatalf("status kinds = %v, want %s", kinds, kind)
		}
	}
	for _, kind := range []string{"ApplicationDefinition", "NodeDevice"} {
		if seen[kind] {
			t.Fatalf("status kinds = %v, want no status writer for %s", kinds, kind)
		}
	}
}

// TestListAndGet__ReadKernelClassesAndReportAFailure pins the page's object
// reads: a list returns the stored objects, a get returns one, and an unknown
// kind or a cluster error is a failure rather than an empty answer.
// KOSD-TC-32.
func TestListAndGet__ReadKernelClassesAndReportsAFailure(t *testing.T) {
	ctx := context.Background()
	client := clusterClient(applicationObject("apps", "shop", "alice", "bob"))
	reader := &Reader{Dynamic: client}
	objects, failure := reader.List(ctx, "Application", "apps")
	if failure != nil || len(objects) != 1 {
		t.Fatalf("list = %+v, %+v, want the stored application", objects, failure)
	}
	object, failure := reader.Get(ctx, "Application", "apps", "shop")
	if failure != nil || Text(object, "metadata", "name") != "shop" {
		t.Fatalf("get = %+v, %+v, want the stored application", object, failure)
	}
	if _, failure := reader.Get(ctx, "Application", "apps", "missing"); failure == nil ||
		failure.Code != controlplane.CodeNotFound {
		t.Fatalf("missing object = %+v, want not-found", failure)
	}
	if _, failure := reader.List(ctx, "Widget", "apps"); failure == nil ||
		failure.Code != controlplane.CodeInternal {
		t.Fatalf("unknown kind = %+v, want an internal refusal", failure)
	}

	broken := clusterClient(applicationObject("apps", "shop", "alice"))
	broken.PrependReactor("list", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, failure := (&Reader{Dynamic: broken}).List(ctx, "Application", "apps"); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable || !failure.Retryable {
		t.Fatalf("unreadable list = %+v, want a retryable cluster failure", failure)
	}
}

// TestNodes__DecodeTheClusterNodesAndTheirVersion pins C-13's node read: the
// stored node decodes into the native shape, a decode failure fails the read,
// and a failed list is unavailable.
// KOSD-TC-32.
func TestNodes__DecodeTheClusterNodesAndTheirVersion(t *testing.T) {
	ctx := context.Background()
	node := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": "node-a"},
		"status":     map[string]any{"nodeInfo": map[string]any{"kubeletVersion": "v1.38.0"}},
	}}
	client := clusterClient(node)
	nodes, failure := (&Reader{Dynamic: client}).Nodes(ctx)
	if failure != nil || len(nodes) != 1 || nodes[0].Name != "node-a" {
		t.Fatalf("nodes = %+v, %+v, want node-a", nodes, failure)
	}
	if version := nodes[0].Status.NodeInfo.KubeletVersion; version != "v1.38.0" {
		t.Fatalf("kubelet version = %q, want the stored version", version)
	}

	failing := clusterClient(node)
	failing.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "", errors.New("denied"))
	})
	if _, failure := (&Reader{Dynamic: failing}).Nodes(ctx); failure == nil {
		t.Fatal("a refused node list was reported as an empty cluster")
	}
}

// TestEvents__TrimToTheSessionsVisibleWindowAndTheLimit pins C-64 at the page:
// an owner reads the application's event, a guest does not, and the limit keeps
// the newest event.
// KOSD-TC-30.
func TestEvents__TrimToTheSessionsVisibleWindowAndTheLimit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	application := applicationObject("apps", "shop", "alice")
	older := eventObject("older", "apps", "shop", now.Add(-30*time.Minute))
	newer := eventObject("newer", "apps", "shop", now.Add(-10*time.Minute))
	client := clusterClient(application, older, newer)
	reader := &Reader{Dynamic: client, Now: func() time.Time { return now }}

	events, failure := reader.Events(ctx, identity.Session{Username: "alice", Role: write.RoleMember}, "apps", 0)
	if failure != nil {
		t.Fatalf("owner events: %+v", failure)
	}
	if len(events) != 2 || events[0].Name != "newer" || events[1].Name != "older" {
		t.Fatalf("events = %+v, want both events newest first", events)
	}
	limited, failure := reader.Events(ctx, identity.Session{Username: "alice", Role: write.RoleMember}, "apps", 1)
	if failure != nil || len(limited) != 1 || limited[0].Name != "newer" {
		t.Fatalf("limited events = %+v, %+v, want only the newest", limited, failure)
	}
	guest, failure := reader.Events(ctx, identity.Session{Username: "guest", Role: write.RoleGuest}, "apps", 0)
	if failure != nil {
		t.Fatalf("guest events: %+v", failure)
	}
	if len(guest) != 0 {
		t.Fatalf("guest events = %+v, want an application it cannot see hidden", guest)
	}

	broken := clusterClient(application)
	broken.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, failure := (&Reader{Dynamic: broken, Now: func() time.Time { return now }}).Events(
		ctx, identity.Session{Username: "owner", Role: write.RoleOwner}, "apps", 0); failure == nil {
		t.Fatal("an unreadable event window was reported as no events")
	}
}

// eventObject builds one core Event about an application.
func eventObject(name, namespace, application string, at time.Time) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"involvedObject": map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Application",
			"namespace": namespace, "name": application,
		},
		"reason":        "Reconciled",
		"message":       "application reconciled",
		"lastTimestamp": at.Format(time.RFC3339Nano),
		"count":         int64(1),
	}}
}

// TestVisible__AppliesTheApplicationPredicateOnly pins C-59 at the page: an
// application the session may not see is reported hidden, the owner sees it,
// and every other class is visible without a source read.
// KOSD-TC-30.
func TestVisible__AppliesTheApplicationPredicateOnly(t *testing.T) {
	ctx := context.Background()
	application := applicationObject("apps", "shop", "alice", "bob")
	reader := &Reader{Dynamic: clusterClient(application)}
	if visible, failure := reader.Visible(ctx, identity.Session{Username: "alice", Role: write.RoleMember},
		"Application", application.Object); failure != nil || !visible {
		t.Fatalf("owner visibility = %v, %+v", visible, failure)
	}
	if visible, failure := reader.Visible(ctx, identity.Session{Username: "carol", Role: write.RoleMember},
		"Application", application.Object); failure != nil || visible {
		t.Fatalf("unlisted member visibility = %v, %+v, want hidden", visible, failure)
	}
	volume := map[string]any{"metadata": map[string]any{"name": "data"}}
	if visible, failure := reader.Visible(ctx, identity.Session{Username: "guest", Role: write.RoleGuest},
		"Volume", volume); failure != nil || !visible {
		t.Fatalf("volume visibility = %v, %+v, want visible to a signed-in role", visible, failure)
	}
}

// TestDecodeRefOfAndText__ReadTheStoredIdentity pins the page's object identity
// helpers: kernel kinds take the kernel group, another object takes its own
// apiVersion group, and an unreadable object is an internal failure.
// KOSD-TC-32.
func TestDecodeRefOfAndText__ReadTheStoredIdentity(t *testing.T) {
	application := applicationObject("apps", "shop", "alice")
	ref := RefOf("Application", application.Object)
	if ref.Group != api.Group || ref.Kind != "Application" || ref.Namespace != "apps" || ref.Name != "shop" {
		t.Fatalf("application ref = %+v, want the kernel identity", ref)
	}
	foreign := map[string]any{
		"apiVersion": "other.example.test/v1",
		"metadata":   map[string]any{"name": "thing"},
	}
	ref = RefOf("Thing", foreign)
	if ref.Group != "other.example.test" || ref.Kind != "Thing" || ref.Name != "thing" || ref.Namespace != "" {
		t.Fatalf("foreign ref = %+v, want its apiVersion group", ref)
	}
	if Text(map[string]any{"apiVersion": "v1"}, "apiVersion") != "v1" {
		t.Fatal("Text did not read the stored field")
	}

	var node corev1.Node
	if failure := Decode(map[string]any{
		"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "node-a"},
	}, &node); failure != nil || node.Name != "node-a" {
		t.Fatalf("Decode = %q, %+v, want the stored node", node.Name, failure)
	}
	if failure := Decode(map[string]any{"metadata": "not-an-object"}, &node); failure == nil ||
		failure.Code != controlplane.CodeInternal {
		t.Fatalf("undecodable object = %+v, want an internal failure", failure)
	}
}
