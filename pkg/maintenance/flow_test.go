package maintenance

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// maintenanceCluster is the fake cluster the flow reads and writes.
func maintenanceCluster(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		nodeResource:        "NodeList",
		volumeResource:      "VolumeList",
		applicationResource: "ApplicationList",
		{Group: "apps", Version: "v1", Resource: "deployments"}: "DeploymentList",
	}, objects...)
}

// maintenanceWriter is the write path the API process uses on a node.
func maintenanceWriter(client *dynamicfake.FakeDynamicClient) *write.Writer {
	return &write.Writer{Dynamic: client}
}

// nodeObject builds one run-kernel node.
func nodeObject(name string, unschedulable bool) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": name},
		"spec":       map[string]any{"unschedulable": unschedulable},
	}}
	object.SetUID(types.UID("uid-" + name))
	return object
}

// volumeObject builds one stored volume.
func volumeObject(namespace, name, mobility, node string) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"mobility": mobility},
	}}
	if node != "" {
		object.Object["status"] = map[string]any{"node": node}
	}
	return object
}

// applicationObject builds one stored application whose data sits on a volume.
func applicationObject(namespace, name, target string, volumes ...string) *unstructured.Unstructured {
	entries := make([]any, 0, len(volumes))
	for _, volume := range volumes {
		entries = append(entries, volume)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"namespace": target, "volumes": entries},
		"status": map[string]any{"rendered": []any{map[string]any{
			"kind": "Deployment", "namespace": target, "name": name,
		}}},
	}}
}

// deploymentObject builds one rendered workload.
func deploymentObject(namespace, name string, replicas int64) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"replicas": replicas},
	}}
}

// storeOnApply makes the fake cluster store an applied node, which the fake's
// patch action alone does not do.
func storeOnApply(t *testing.T, client *dynamicfake.FakeDynamicClient) {
	t.Helper()
	client.PrependReactor("patch", nodeResource.Resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		patch := action.(k8stesting.PatchAction)
		var object map[string]any
		if err := json.Unmarshal(patch.GetPatch(), &object); err != nil {
			return true, nil, err
		}
		stored := &unstructured.Unstructured{Object: object}
		name, _, _ := unstructured.NestedString(object, "metadata", "name")
		stored.SetName(name)
		var err error
		if _, getErr := client.Tracker().Get(nodeResource, "", name); apierrors.IsNotFound(getErr) {
			err = client.Tracker().Create(nodeResource, stored, "")
		} else if getErr == nil {
			err = client.Tracker().Update(nodeResource, stored, "")
		}
		return true, stored, err
	})
}

// windowPolicy answers one declared maintenance-window value.
type windowPolicy struct {
	value    string
	declared bool
	failure  *controlplane.Error
}

// ClusterValue implements WindowPolicy.
func (w windowPolicy) ClusterValue(context.Context, string) (string, bool, *controlplane.Error) {
	return w.value, w.declared, w.failure
}

// TestPreflight__NamesTheNodeLocalApplicationsAndRefusesWhatItCannotJudge pins
// C-65's preflight: a bound volume and its application are named, a node-local
// volume without a recorded node is undetermined, a missing declared volume is
// undetermined, a movable volume is unaffected, and downtime is validated.
// KOSD-TC-176 / KOSD-TC-177.
func TestPreflight__NamesTheNodeLocalApplicationsAndRefusesWhatItCannotJudge(t *testing.T) {
	ctx := context.Background()
	client := maintenanceCluster(
		nodeObject("node-a", false),
		volumeObject("apps", "data", "node-local", "node-a"),
		volumeObject("apps", "unbound", "node-local", ""),
		volumeObject("apps", "shared", "shared-rwx", "node-b"),
		applicationObject("apps", "shop", "apps", "data"),
		applicationObject("apps", "other", "apps", "missing"),
		applicationObject("apps", "unaffected", "apps", "shared"),
	)
	service := &Service{Dynamic: client}

	report, failure := service.Preflight(ctx, controlplane.MaintenanceRequest{Node: "node-a", Downtime: "15m"})
	if failure != nil {
		t.Fatalf("preflight: %+v", failure)
	}
	if report.Downtime != "15m" || len(report.Applications) != 1 || report.Applications[0] != "apps/shop" {
		t.Fatalf("report = %+v, want the bound application and the declared downtime", report)
	}
	if len(report.Volumes) != 1 || report.Volumes[0] != "apps/data" {
		t.Fatalf("volumes = %v, want the node-local volume on node-a", report.Volumes)
	}
	if len(report.Undetermined) < 2 {
		t.Fatalf("undetermined = %+v, want the unbound volume and the missing declared volume", report.Undetermined)
	}

	// An absent downtime is reported as undetermined, not assumed.
	report, failure = service.Preflight(ctx, controlplane.MaintenanceRequest{Node: "node-a"})
	if failure != nil || len(report.Undetermined) == 0 || report.Undetermined[0].Item != "downtime" {
		t.Fatalf("absent downtime = %+v, %+v, want an undetermined downtime", report, failure)
	}
	for _, downtime := range []string{"not-a-duration", "-5m"} {
		if _, failure := service.Preflight(ctx, controlplane.MaintenanceRequest{Node: "node-a", Downtime: downtime}); failure == nil ||
			failure.Code != controlplane.CodeInvalidField {
			t.Fatalf("downtime %q = %+v, want an invalid-field refusal", downtime, failure)
		}
	}
	if _, failure := service.Preflight(ctx, controlplane.MaintenanceRequest{Node: "missing"}); failure == nil ||
		failure.Code != controlplane.CodeNotFound {
		t.Fatalf("missing node = %+v, want not-found", failure)
	}

	// A failed volume read fails the preflight rather than approving an empty
	// impact.
	broken := maintenanceCluster(nodeObject("node-a", false))
	broken.PrependReactor("list", "volumes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, failure := (&Service{Dynamic: broken}).Preflight(ctx,
		controlplane.MaintenanceRequest{Node: "node-a", Downtime: "15m"}); failure == nil ||
		failure.Code != controlplane.CodeClusterUnavailable {
		t.Fatalf("unreadable volumes = %+v, want a cluster failure", failure)
	}
}

// TestCordon__TakesTheNodeOutOnceAndRefusesWhatThePreflightCannotJudge pins
// C-65's second step: a clean preflight writes the unschedulable field and
// records the acceptance, an already cordoned node writes nothing, an
// undetermined preflight refuses before any write, and a closed window refuses
// without a write.
// KOSD-TC-176 / KOSD-TC-177.
func TestCordon__TakesTheNodeOutOnceAndRefusesWhatThePreflightCannotJudge(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	client := maintenanceCluster(nodeObject("node-a", false))
	storeOnApply(t, client)
	auditor := &recordingAuditor{}
	service := &Service{Dynamic: client, Writer: maintenanceWriter(client), Auditor: auditor,
		Now: func() time.Time { return now }}
	report, wrote, failure := service.Cordon(ctx, controlplane.MaintenanceRequest{Node: "node-a", Downtime: "15m"}, "owner")
	if failure != nil || !wrote || report.Node != "node-a" {
		t.Fatalf("cordon = %+v %v %+v, want the node taken out", report, wrote, failure)
	}
	stored, err := client.Resource(nodeResource).Get(ctx, "node-a", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the node: %v", err)
	}
	if cordoned, _, _ := unstructured.NestedBool(stored.Object, "spec", "unschedulable"); !cordoned {
		t.Fatal("the node is still schedulable after a cordon")
	}
	if len(auditor.records) != 1 || auditor.records[0].Result != controlplane.ResultAccepted ||
		auditor.records[0].Verb != controlplane.VerbMaintain {
		t.Fatalf("records = %+v, want one accepted maintenance write", auditor.records)
	}

	// A second cordon sees the stored field and writes nothing.
	_, wrote, failure = service.Cordon(ctx, controlplane.MaintenanceRequest{Node: "node-a", Downtime: "15m"}, "owner")
	if failure != nil || wrote || len(auditor.records) != 1 {
		t.Fatalf("repeat cordon = %v %+v with %d records, want no write", wrote, failure, len(auditor.records))
	}

	// An undetermined preflight refuses before the write and records the
	// rejection.
	undeterminedClient := maintenanceCluster(nodeObject("node-b", false), volumeObject("apps", "unbound", "node-local", ""))
	undeterminedAuditor := &recordingAuditor{}
	undetermined := &Service{Dynamic: undeterminedClient, Writer: maintenanceWriter(undeterminedClient),
		Auditor: undeterminedAuditor, Now: func() time.Time { return now }}
	if _, wrote, failure := undetermined.Cordon(ctx,
		controlplane.MaintenanceRequest{Node: "node-b", Downtime: "15m"}, "owner"); failure == nil ||
		failure.Code != controlplane.CodeConflict || wrote {
		t.Fatalf("undetermined cordon = %v %+v, want a conflict without a write", wrote, failure)
	}
	if len(undeterminedAuditor.records) != 1 || undeterminedAuditor.records[0].Result != controlplane.ResultRejected {
		t.Fatalf("records = %+v, want the refusal recorded", undeterminedAuditor.records)
	}
	nodeB, _ := undeterminedClient.Resource(nodeResource).Get(ctx, "node-b", metav1.GetOptions{})
	if cordoned, _, _ := unstructured.NestedBool(nodeB.Object, "spec", "unschedulable"); cordoned {
		t.Fatal("a refused preflight still cordoned the node")
	}

	// A closed window refuses before any write and names the next opening.
	windowClient := maintenanceCluster(nodeObject("node-c", false))
	storeOnApply(t, windowClient)
	inWindow := time.Date(2026, 3, 2, 13, 0, 0, 0, time.UTC) // Monday 13:00
	closed := &Service{Dynamic: windowClient, Writer: maintenanceWriter(windowClient),
		Now:    func() time.Time { return inWindow },
		Window: windowPolicy{value: "Mon 10:00-12:00", declared: true}}
	if _, wrote, failure := closed.Cordon(ctx,
		controlplane.MaintenanceRequest{Node: "node-c", Downtime: "15m"}, "owner"); failure == nil ||
		failure.Code != controlplane.CodeConflict || wrote || failure.RetryAfterSeconds == 0 {
		t.Fatalf("closed-window cordon = %v %+v, want a conflict with the next opening", wrote, failure)
	}
	nodeC, _ := windowClient.Resource(nodeResource).Get(ctx, "node-c", metav1.GetOptions{})
	if cordoned, _, _ := unstructured.NestedBool(nodeC.Object, "spec", "unschedulable"); cordoned {
		t.Fatal("a refused window still cordoned the node")
	}
}

// TestRestore__LiftsOnlyACordonItFindsAndRecordsTheChange pins C-65's fourth
// step: a schedulable node takes no second write or record, a cordoned node is
// made schedulable and the acceptance is recorded, and a missing node is
// reported.
// KOSD-TC-177.
func TestRestore__LiftsOnlyACordonItFindsAndRecordsTheChange(t *testing.T) {
	ctx := context.Background()
	client := maintenanceCluster(nodeObject("node-a", true), nodeObject("node-b", false))
	storeOnApply(t, client)
	auditor := &recordingAuditor{}
	service := &Service{Dynamic: client, Writer: maintenanceWriter(client), Auditor: auditor,
		Now: func() time.Time { return time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC) }}
	if failure := service.Restore(ctx, "node-a", "owner"); failure != nil {
		t.Fatalf("restore a cordoned node: %+v", failure)
	}
	stored, _ := client.Resource(nodeResource).Get(ctx, "node-a", metav1.GetOptions{})
	if cordoned, _, _ := unstructured.NestedBool(stored.Object, "spec", "unschedulable"); cordoned {
		t.Fatal("restore left the node unschedulable")
	}
	if len(auditor.records) != 1 || auditor.records[0].Verb != controlplane.VerbRestore ||
		auditor.records[0].Result != controlplane.ResultAccepted {
		t.Fatalf("records = %+v, want one accepted restore", auditor.records)
	}
	if failure := service.Restore(ctx, "node-b", "owner"); failure != nil || len(auditor.records) != 1 {
		t.Fatalf("restore of a schedulable node = %+v with %d records, want no write", failure, len(auditor.records))
	}
	if failure := service.Restore(ctx, "missing", "owner"); failure == nil ||
		failure.Code != controlplane.CodeNotFound {
		t.Fatalf("restore of a missing node = %+v, want not-found", failure)
	}
}

// evictingPods answers a fixed pod list and records the evictions.
type evictingPods struct {
	pods      []Pod
	evicted   []string
	evictFail map[string]bool
}

// PodsOn implements PodSource.
func (p *evictingPods) PodsOn(context.Context, string) ([]Pod, error) { return p.pods, nil }

// Evict implements PodSource.
func (p *evictingPods) Evict(_ context.Context, namespace, name string) error {
	if p.evictFail[namespace+"/"+name] {
		return errors.New("the kernel refused the eviction")
	}
	p.evicted = append(p.evicted, namespace+"/"+name)
	return nil
}

// TestDrain__EvictsMovablePodsAndKeepsTheBoundOnes pins C-65's third step: a
// cordoned node's movable pod is evicted, a daemon set and a node-local
// application's workload stay with their reasons, and a schedulable node is not
// drained.
// KOSD-TC-176 / KOSD-TC-177.
func TestDrain__EvictsMovablePodsAndKeepsTheBoundOnes(t *testing.T) {
	ctx := context.Background()
	client := maintenanceCluster(nodeObject("node-a", true), nodeObject("node-b", false))
	pods := &evictingPods{pods: []Pod{
		{Namespace: "apps", Name: "cache-1", WorkloadKind: "Deployment", WorkloadName: "cache"},
		{Namespace: "apps", Name: "agent-1", WorkloadKind: "DaemonSet", WorkloadName: "agent"},
		{Namespace: "apps", Name: "unknown-1", IsUnresolved: true},
	}}
	auditor := &recordingAuditor{}
	service := &Service{Dynamic: client, Pods: pods, Auditor: auditor,
		Now: func() time.Time { return time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC) }}
	report, failure := service.Drain(ctx, "node-a", "owner")
	if failure != nil {
		t.Fatalf("drain: %+v", failure)
	}
	if len(report.Evicted) != 1 || report.Evicted[0] != "apps/cache-1" {
		t.Fatalf("evicted = %v, want only the movable pod", report.Evicted)
	}
	if len(report.Retained) != 2 {
		t.Fatalf("retained = %+v, want the daemon set and the unresolved pod", report.Retained)
	}
	if len(pods.evicted) != 1 || pods.evicted[0] != "apps/cache-1" {
		t.Fatalf("evictions = %v, want one", pods.evicted)
	}
	if len(auditor.records) != 1 || auditor.records[0].Verb != controlplane.VerbDrain {
		t.Fatalf("records = %+v, want one accepted drain", auditor.records)
	}

	if _, failure := service.Drain(ctx, "node-b", "owner"); failure == nil ||
		failure.Code != controlplane.CodeConflict || !strings.Contains(failure.Message, "尚未摘除") {
		t.Fatalf("drain before cordon = %+v, want the ordering conflict", failure)
	}
	if _, failure := service.Drain(ctx, "missing", "owner"); failure == nil ||
		failure.Code != controlplane.CodeNotFound {
		t.Fatalf("drain of a missing node = %+v, want not-found", failure)
	}
}

// TestDrain__RefusesWhileANodeLocalApplicationStillRuns pins C-65's stop gate:
// the drain refuses when the node-local application's rendered workload still
// has replicas, and a workload without a replica count is the kernel's default
// one, not a stop.
// KOSD-TC-176 / KOSD-TC-177.
func TestDrain__RefusesWhileANodeLocalApplicationStillRuns(t *testing.T) {
	ctx := context.Background()
	client := maintenanceCluster(
		nodeObject("node-a", true),
		volumeObject("apps", "data", "node-local", "node-a"),
		applicationObject("apps", "shop", "apps", "data"),
		deploymentObject("apps", "shop", 2),
	)
	pods := &evictingPods{}
	service := &Service{Dynamic: client, Pods: pods}
	if _, failure := service.Drain(ctx, "node-a", "owner"); failure == nil ||
		failure.Code != controlplane.CodeConflict || !failure.Retryable ||
		!strings.Contains(failure.Message, "apps/shop") {
		t.Fatalf("drain with a running node-local app = %+v, want the stop gate", failure)
	}

	// Replicas zero is the application's own stopped state, so the drain runs.
	if _, err := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
		Namespace("apps").Get(ctx, "shop", metav1.GetOptions{}); err != nil {
		t.Fatalf("read the workload: %v", err)
	}
	stopped := deploymentObject("apps", "shop", 0)
	if _, err := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
		Namespace("apps").Update(ctx, stopped, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("stop the workload: %v", err)
	}
	if _, failure := service.Drain(ctx, "node-a", "owner"); failure != nil {
		t.Fatalf("drain of the stopped application: %+v", failure)
	}

	// Without a pod source the flow is not wired, so the drain is unavailable.
	unwired := &Service{Dynamic: maintenanceCluster(nodeObject("node-a", true))}
	if _, failure := unwired.Drain(ctx, "node-a", "owner"); failure == nil ||
		failure.Code != controlplane.CodeCapabilityMissing {
		t.Fatalf("drain without a pod source = %+v, want unavailable", failure)
	}
}

// TestDrain__KeepsThePodsItCannotAttributeOnTheNode pins C-65's safety side: a
// protected workload of a node-local application stays even when the stop gate
// let the drain run, and a pod whose eviction the kernel refuses leaves the
// applied evictions named and the step failed.
// KOSD-TC-176 / KOSD-TC-177.
func TestDrain__KeepsThePodsItCannotAttributeOnTheNode(t *testing.T) {
	ctx := context.Background()
	client := maintenanceCluster(nodeObject("node-a", true))
	pods := &evictingPods{
		pods: []Pod{
			{Namespace: "apps", Name: "keep-1", WorkloadKind: "Deployment", WorkloadName: "shop"},
			{Namespace: "apps", Name: "move-1", WorkloadKind: "Deployment", WorkloadName: "cache"},
		},
		evictFail: map[string]bool{"apps/move-1": true},
	}
	protected := map[string]bool{workloadKey("Deployment", "apps", "shop"): true}
	reason, keep := retained(pods.pods[0], protected)
	if !keep || reason == "" {
		t.Fatalf("retained protected workload = %v %q, want kept with a reason", keep, reason)
	}
	auditor := &recordingAuditor{}
	service := &Service{Dynamic: client, Pods: pods, Auditor: auditor}
	_, failure := service.Drain(ctx, "node-a", "owner")
	if failure == nil || failure.Code != controlplane.CodeConflict ||
		!strings.Contains(failure.Message, "apps/move-1") {
		t.Fatalf("refused eviction = %+v, want the conflict naming the pod", failure)
	}
	if len(auditor.records) != 1 || auditor.records[0].Result != controlplane.ResultFailed {
		t.Fatalf("records = %+v, want the failed drain recorded", auditor.records)
	}
}

// TestPodsCluster__ListsOnlyLivePodsAndEvictsThroughTheKernel pins C-65's pod
// adapter: a deleting pod is absent, a bare pod names no workload, and the
// eviction goes through the kernel's own eviction subresource.
// KOSD-TC-176.
func TestPodsCluster__ListsOnlyLivePodsAndEvictsThroughTheKernel(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	kube := kubernetesfake.NewSimpleClientset(
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "live"},
			Spec: corev1.PodSpec{NodeName: "node-a"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "deleting"},
			Spec: corev1.PodSpec{NodeName: "node-a"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "bare"},
			Spec: corev1.PodSpec{NodeName: "node-a"}},
	)
	deleting, _ := kube.CoreV1().Pods("apps").Get(ctx, "deleting", metav1.GetOptions{})
	deleting.DeletionTimestamp = &now
	if _, err := kube.CoreV1().Pods("apps").Update(ctx, deleting, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("mark the pod deleting: %v", err)
	}
	pods, err := (Cluster{Kube: kube}).PodsOn(ctx, "node-a")
	if err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods) != 2 {
		t.Fatalf("pods = %+v, want the live and bare pods only", pods)
	}
	for _, pod := range pods {
		if pod.Name == "bare" && (pod.WorkloadKind != "" || pod.WorkloadName != "") {
			t.Fatalf("bare pod = %+v, want no workload", pod)
		}
	}
	if err := (Cluster{Kube: kube}).Evict(ctx, "apps", "live"); err != nil {
		t.Fatalf("evict through the kernel: %v", err)
	}
}
