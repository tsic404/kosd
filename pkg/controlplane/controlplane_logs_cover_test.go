package controlplane

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// coverLogTime is the read clock of the log source cases.
var coverLogTime = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

// coverRawLogs serves one raw log stream through the typed client's log
// subresource (C-64).
func coverRawLogs(raw string, failure error) *k8sfake.Clientset {
	client := k8sfake.NewSimpleClientset()
	client.PrependReactor("get", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		if failure != nil {
			return true, nil, failure
		}
		return true, &runtime.Unknown{Raw: []byte(raw)}, nil
	})
	return client
}

// TestClusterLogs__parsesTheKubeletTimestampsOfOneStream covers C-64's
// production log source: the window and line bound reach the cluster request,
// a stamped line keeps its time, and a line without one keeps its text.
func TestClusterLogs__parsesTheKubeletTimestampsOfOneStream(t *testing.T) {
	raw := "2026-12-01T09:59:00Z first line\n" +
		"2026-12-01T09:59:30.5Z second line\n" +
		"no-stamp line\n" +
		"not-a-timestamp bare words\n"
	source := NewClusterLogs(coverRawLogs(raw, nil))
	lines, err := source.Lines(context.Background(), "default", "shop-0", "web", coverLogTime.Add(-time.Hour), 10)
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	if len(lines) != 4 {
		t.Fatalf("lines = %+v, want every stream line", lines)
	}
	if !lines[0].Timestamp.Equal(coverLogTime.Add(-time.Minute)) || lines[0].Message != "first line" {
		t.Fatalf("first line = %+v, want the kubelet stamp and the message", lines[0])
	}
	if lines[0].Pod != "shop-0" || lines[0].Container != "web" {
		t.Fatalf("line identity = %+v, want the requested container", lines[0])
	}
	if lines[2].Message != "no-stamp line" || !lines[2].Timestamp.IsZero() {
		t.Fatalf("unstamped line = %+v, want its text and no time", lines[2])
	}
	if lines[3].Message != "not-a-timestamp bare words" || !lines[3].Timestamp.IsZero() {
		t.Fatalf("malformed line = %+v, want its text and no time", lines[3])
	}

	if _, err := source.Lines(context.Background(), "default", "shop-0", "web", time.Time{}, 1); err != nil {
		t.Fatalf("read without a window start: %v", err)
	}
}

// TestClusterLogs__reportsAStreamItCannotOpen covers C-64's failure answer: a
// log endpoint that refuses the read is an error, never an empty stream.
func TestClusterLogs__reportsAStreamItCannotOpen(t *testing.T) {
	source := NewClusterLogs(coverRawLogs("", errors.New("log endpoint down")))
	if _, err := source.Lines(context.Background(), "default", "shop-0", "web", time.Time{}, 10); err == nil {
		t.Fatal("an unreadable stream answered with no lines and no error")
	}
}

// coverLogStreams answers one fixed result per container, so a case can skip
// one container and read another in the same application.
type coverLogStreams struct {
	lines map[string][]LogLine
	errs  map[string]error
}

// Lines implements LogSource.
func (c coverLogStreams) Lines(_ context.Context, namespace, pod, container string, _ time.Time, limit int) ([]LogLine, error) {
	if err := c.errs[container]; err != nil {
		return nil, err
	}
	lines := c.lines[container]
	if limit > 0 && len(lines) > limit {
		lines = lines[len(lines)-limit:]
	}
	return lines, nil
}

// coverTwoContainerPod is one Pod with two containers the log read collects.
func coverTwoContainerPod() map[string]any {
	pod := logPod("shop-0", "shop")
	pod["spec"] = map[string]any{"containers": []any{
		map[string]any{"name": "web"},
		map[string]any{"name": "sidecar"},
	}}
	return pod
}

// TestApplicationLogs__skipsContainersWhoseLogIsNotReadable covers C-64: a
// container that has not started or rotated its log file is skipped, while the
// other containers of the same application are still read.
func TestApplicationLogs__skipsContainersWhoseLogIsNotReadable(t *testing.T) {
	objects := []map[string]any{
		logApplication("shop", renderedWorkload("Deployment", "shop")),
		labelledDeployment("shop", "shop"),
		ownedReplicaSet("shop-rs", "shop"),
		coverTwoContainerPod(),
	}
	streams := coverLogStreams{
		lines: map[string][]LogLine{
			"sidecar": {{Timestamp: coverLogTime.Add(-time.Minute), Message: "alive"}},
		},
		errs: map[string]error{
			"web": apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "shop-0"),
		},
	}
	server := logsServer(t, sourceWorld(objects), streams, nil)
	status, body := readLogs(t, server, "/api/v1/logs/default/shop")
	if status != http.StatusOK {
		t.Fatalf("read = %d %v, want 200", status, body)
	}
	raw, _ := body["lines"].([]any)
	if len(raw) != 1 {
		t.Fatalf("lines = %v, want the readable container's line", raw)
	}
	line, _ := raw[0].(map[string]any)
	if text(line["container"]) != "sidecar" || text(line["message"]) != "alive" {
		t.Fatalf("line = %v, want the sidecar's line", line)
	}

	streams.errs = map[string]error{
		"web":     apierrors.NewBadRequest("rotated"),
		"sidecar": apierrors.NewBadRequest("rotated"),
	}
	server = logsServer(t, sourceWorld(objects), streams, nil)
	status, body = readLogs(t, server, "/api/v1/logs/default/shop")
	if status != http.StatusOK {
		t.Fatalf("read = %d %v, want 200", status, body)
	}
	if raw, _ := body["lines"].([]any); len(raw) != 0 {
		t.Fatalf("lines = %v, want an empty read", raw)
	}
}

// coverWorkloadObserved wraps one workload object as a source observation.
func coverWorkloadObserved(object map[string]any) ObservedObject {
	return ObservedObject{Object: object, ObservedAt: coverLogTime}
}

// TestWorkloadPods__readsOnlyPodsTheWorkloadControls covers C-64's ownership
// walk: a Pod-kind workload is its own Pod, a workload without a selector owns
// nothing, and a Deployment's Pods are reached through their ReplicaSet.
func TestWorkloadPods__readsOnlyPodsTheWorkloadControls(t *testing.T) {
	server := actionServer(t, seededDynamic(t), func(config *Config) {
		config.Source = sourceWorld([]map[string]any{
			ownedReplicaSet("shop-rs", "shop"),
			logPod("shop-0", "shop"),
			logPod("blog-0", "blog"),
			map[string]any{
				"apiVersion": "batch/v1",
				"kind":       "CronJob",
				"metadata":   map[string]any{"name": "nightly", "namespace": "default", "uid": "nightly-uid"},
				"spec": map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{
					"template": map[string]any{"metadata": map[string]any{"labels": map[string]any{"job": "nightly"}}},
				}}},
			},
			map[string]any{
				"apiVersion": "batch/v1",
				"kind":       "Job",
				"metadata": map[string]any{
					"name": "nightly-1", "namespace": "default", "uid": "nightly-1-uid",
					"ownerReferences": []any{map[string]any{
						"apiVersion": "batch/v1", "kind": "CronJob",
						"name": "nightly", "uid": "nightly-uid", "controller": true,
					}},
				},
			},
			map[string]any{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata": map[string]any{
					"name": "nightly-1-abc", "namespace": "default", "uid": "nightly-pod-uid",
					"labels": map[string]any{"job": "nightly"},
					"ownerReferences": []any{map[string]any{
						"apiVersion": "batch/v1", "kind": "Job",
						"name": "nightly-1", "uid": "nightly-1-uid", "controller": true,
					}},
				},
				"spec": map[string]any{"containers": []any{map[string]any{"name": "run"}}},
			},
		})
	})
	ctx := context.Background()

	podWorkload := coverWorkloadObserved(map[string]any{"metadata": map[string]any{"name": "shop-0"}})
	selected, err := server.workloadPods(ctx, "Pod", podWorkload, "default", map[string][]ObservedObject{}, map[string]ObservedObject{})
	if err != nil || len(selected) != 1 || selected[0].Name != "shop-0" {
		t.Fatalf("pod-kind workload = %+v %v", selected, err)
	}
	if selected := mustWorkloadPods(t, server, "Pod", map[string]any{"metadata": map[string]any{}}, "default"); len(selected) != 0 {
		t.Fatalf("nameless pod workload = %+v, want none", selected)
	}
	if selected := mustWorkloadPods(t, server, "Deployment", map[string]any{
		"metadata": map[string]any{"name": "shop", "namespace": "default", "uid": "shop-uid"},
	}, "default"); len(selected) != 0 {
		t.Fatalf("selectorless workload = %+v, want none", selected)
	}
	if selected := mustWorkloadPods(t, server, "Deployment", map[string]any{
		"metadata": map[string]any{"name": "shop", "namespace": "default", "uid": "shop-uid"},
		"spec":     map[string]any{"selector": map[string]any{}},
	}, "default"); len(selected) != 0 {
		t.Fatalf("empty-selector workload = %+v, want none", selected)
	}

	deployment := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "shop", "namespace": "default", "uid": "shop-uid"},
		"spec":       map[string]any{"selector": map[string]any{"matchLabels": map[string]any{"app": "shop"}}},
	}
	selected = mustWorkloadPods(t, server, "Deployment", deployment, "default")
	if len(selected) != 1 || selected[0].Name != "shop-0" {
		t.Fatalf("deployment pods = %+v, want only its controlled Pod", selected)
	}

	cronJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "CronJob",
		"metadata":   map[string]any{"name": "nightly", "namespace": "default", "uid": "nightly-uid"},
		"spec": map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{
			"template": map[string]any{"metadata": map[string]any{"labels": map[string]any{"job": "nightly"}}},
		}}},
	}
	selected = mustWorkloadPods(t, server, "CronJob", cronJob, "default")
	if len(selected) != 1 || selected[0].Name != "nightly-1-abc" {
		t.Fatalf("cronjob pods = %+v, want the Job-controlled Pod", selected)
	}
}

// mustWorkloadPods runs the projection walk with fresh caches.
func mustWorkloadPods(t *testing.T, server *Server, kind string, workload map[string]any, namespace string) []selectedPod {
	t.Helper()
	selected, err := server.workloadPods(context.Background(), kind, coverWorkloadObserved(workload), namespace,
		map[string][]ObservedObject{}, map[string]ObservedObject{})
	if err != nil {
		t.Fatalf("workloadPods %s: %v", kind, err)
	}
	return selected
}

// TestWorkloadPods__namesAnUnreadableSourceAndAnInvalidSelector covers C-64's
// failure answers: a selector the workload declares badly and a Pod list the
// source cannot read both stop the read with their own reason.
func TestWorkloadPods__namesAnUnreadableSourceAndAnInvalidSelector(t *testing.T) {
	source := &fakeSource{}
	server := actionServer(t, seededDynamic(t), func(config *Config) { config.Source = source })
	invalid := map[string]any{
		"metadata": map[string]any{"name": "shop", "namespace": "default", "uid": "shop-uid"},
		"spec": map[string]any{"selector": map[string]any{"matchExpressions": []any{
			map[string]any{"key": "app", "operator": "NotAnOperator", "values": []any{"shop"}},
		}}},
	}
	if _, err := server.workloadPods(context.Background(), "Deployment", coverWorkloadObserved(invalid), "default",
		map[string][]ObservedObject{}, map[string]ObservedObject{}); err == nil {
		t.Fatal("an invalid selector answered with no Pods and no error")
	}

	source.listErr = errors.New("api down")
	valid := map[string]any{
		"metadata": map[string]any{"name": "shop", "namespace": "default", "uid": "shop-uid"},
		"spec":     map[string]any{"selector": map[string]any{"matchLabels": map[string]any{"app": "shop"}}},
	}
	if _, err := server.workloadPods(context.Background(), "Deployment", coverWorkloadObserved(valid), "default",
		map[string][]ObservedObject{}, map[string]ObservedObject{}); err == nil {
		t.Fatal("an unreadable Pod list answered with no error")
	}
}

// TestPodControlledBy__followsOnlyTheControllerChain covers C-64's ownership
// check: a direct controller match owns the Pod, an intermediate UID mismatch,
// a missing intermediate and a foreign reference do not, and a cached
// intermediate is read once.
func TestPodControlledBy__followsOnlyTheControllerChain(t *testing.T) {
	source := sourceWorld([]map[string]any{
		ownedReplicaSet("shop-rs", "shop"),
		logPod("shop-0", "shop"),
	})
	server := actionServer(t, seededDynamic(t), func(config *Config) { config.Source = source })
	ctx := context.Background()
	deployment := coverWorkloadObserved(map[string]any{
		"metadata": map[string]any{"name": "shop", "namespace": "default", "uid": "shop-uid"},
	})
	pod := logPod("shop-0", "shop")

	if controlled, err := server.podControlledBy(ctx, "Deployment", deployment, "default", pod, map[string]ObservedObject{}); err != nil || !controlled {
		t.Fatalf("controlled = %v %v, want true", controlled, err)
	}

	owners := map[string]ObservedObject{}
	controlled, err := server.podControlledBy(ctx, "Deployment", deployment, "default", pod, owners)
	if err != nil || !controlled {
		t.Fatalf("cached intermediate = %v %v, want true", controlled, err)
	}
	if len(owners) != 1 {
		t.Fatalf("owners = %+v, want the one intermediate", owners)
	}

	noUID := coverWorkloadObserved(map[string]any{"metadata": map[string]any{"name": "shop"}})
	if controlled, _ := server.podControlledBy(ctx, "Deployment", noUID, "default", pod, map[string]ObservedObject{}); controlled {
		t.Fatal("a workload without a UID owned a Pod")
	}

	plainPod := map[string]any{"metadata": map[string]any{"name": "lonely", "namespace": "default"}}
	if controlled, _ := server.podControlledBy(ctx, "Deployment", deployment, "default", plainPod, map[string]ObservedObject{}); controlled {
		t.Fatal("a Pod without a controller owned itself to a workload")
	}

	direct := map[string]any{"metadata": map[string]any{
		"name": "shop-0", "namespace": "default",
		"ownerReferences": []any{map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"name": "shop", "uid": "shop-uid", "controller": true,
		}},
	}}
	if controlled, _ := server.podControlledBy(ctx, "Deployment", deployment, "default", direct, map[string]ObservedObject{}); !controlled {
		t.Fatal("a directly controlled Pod is not reported as owned")
	}

	foreign := map[string]any{"metadata": map[string]any{
		"name": "shop-0", "namespace": "default",
		"ownerReferences": []any{map[string]any{
			"apiVersion": "v1", "kind": "Pod", "name": "other", "uid": "other-uid", "controller": true,
		}},
	}}
	if controlled, _ := server.podControlledBy(ctx, "Deployment", deployment, "default", foreign, map[string]ObservedObject{}); controlled {
		t.Fatal("a Pod controlled by another kind is reported as owned")
	}

	absent := map[string]any{"metadata": map[string]any{
		"name": "shop-0", "namespace": "default",
		"ownerReferences": []any{map[string]any{
			"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "gone-rs", "uid": "gone-rs-uid", "controller": true,
		}},
	}}
	if controlled, err := server.podControlledBy(ctx, "Deployment", deployment, "default", absent, map[string]ObservedObject{}); err != nil || controlled {
		t.Fatalf("a missing intermediate = %v %v, want not controlled", controlled, err)
	}

	replaced := map[string]any{"metadata": map[string]any{
		"name": "shop-0", "namespace": "default",
		"ownerReferences": []any{map[string]any{
			"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "shop-rs", "uid": "older-rs-uid", "controller": true,
		}},
	}}
	if controlled, _ := server.podControlledBy(ctx, "Deployment", deployment, "default", replaced, map[string]ObservedObject{}); controlled {
		t.Fatal("a Pod of a replaced ReplicaSet is reported as owned")
	}

	ownerless := runtime.DeepCopyJSON(ownedReplicaSet("shop-rs", "shop"))
	delete(ownerless["metadata"].(map[string]any), "ownerReferences")
	ownerlessServer := actionServer(t, seededDynamic(t), func(config *Config) {
		config.Source = sourceWorld([]map[string]any{ownerless})
	})
	if controlled, _ := ownerlessServer.podControlledBy(ctx, "Deployment", deployment, "default", pod, map[string]ObservedObject{}); controlled {
		t.Fatal("an intermediate without a controller owned the Pod")
	}

	unreadable := &fakeSource{getErr: errors.New("api down")}
	failing := actionServer(t, seededDynamic(t), func(config *Config) { config.Source = unreadable })
	if _, err := failing.podControlledBy(ctx, "Deployment", deployment, "default", pod, map[string]ObservedObject{}); err == nil {
		t.Fatal("an unreadable intermediate answered as not controlled")
	}
}

// TestControllerReference__readsOnlyTheControllerEntry covers C-64: a related
// but non-controlling reference and a malformed reference list name no owner.
func TestControllerReference__readsOnlyTheControllerEntry(t *testing.T) {
	if _, found := controllerReference(map[string]any{}); found {
		t.Fatal("an object without owner references named a controller")
	}
	related := map[string]any{"metadata": map[string]any{"ownerReferences": []any{
		map[string]any{"kind": "ReplicaSet", "name": "shop-rs", "uid": "shop-rs-uid"},
	}}}
	if _, found := controllerReference(related); found {
		t.Fatal("a non-controlling reference named a controller")
	}
	malformed := map[string]any{"metadata": map[string]any{"ownerReferences": []any{"not-a-reference"}}}
	if _, found := controllerReference(malformed); found {
		t.Fatal("a malformed reference list named a controller")
	}
	controlled := map[string]any{"metadata": map[string]any{"ownerReferences": []any{
		map[string]any{"kind": "ReplicaSet", "name": "shop-rs", "uid": "shop-rs-uid", "controller": true},
	}}}
	reference, found := controllerReference(controlled)
	if !found || reference.Kind != "ReplicaSet" || reference.Name != "shop-rs" {
		t.Fatalf("reference = %+v %v, want the controller", reference, found)
	}
}

// TestSortLogLines__ordersTiesByLineIdentity covers C-64's deterministic read
// order: equal timestamps are ordered by Pod, container and message.
func TestSortLogLines__ordersTiesByLineIdentity(t *testing.T) {
	stamp := coverLogTime
	lines := []LogLine{
		{Timestamp: stamp, Pod: "b", Container: "web", Message: "a"},
		{Timestamp: stamp, Pod: "a", Container: "web", Message: "b"},
		{Timestamp: stamp, Pod: "a", Container: "web", Message: "a"},
		{Timestamp: stamp, Pod: "a", Container: "sidecar", Message: "z"},
	}
	sortLogLines(lines)
	want := []string{"a/sidecar/z", "a/web/a", "a/web/b", "b/web/a"}
	for index, line := range lines {
		got := line.Pod + "/" + line.Container + "/" + line.Message
		if got != want[index] {
			t.Fatalf("line %d = %s, want %s", index, got, want[index])
		}
	}
}
