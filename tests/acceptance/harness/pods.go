package harness

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// PodFixture is one Pod an application's workload owns, shaped with the status
// the runtime projection reads (C-76). The Pod always has a container named
// "app"; Containers adds sidecars.
type PodFixture struct {
	// Namespace is where the Pod lives; empty means Namespace.
	Namespace string
	// Name is the Pod's identity.
	Name string
	// Labels must carry the selector of the workload that owns the Pod.
	Labels map[string]string
	// Node is the node the Pod runs on; empty leaves it unscheduled.
	Node string
	// Phase is the runtime phase; empty means Running.
	Phase string
	// Ready sets the Ready condition.
	Ready bool
	// Restarts is the container's restart count.
	Restarts int64
	// Image is the container image; empty means nginx:1.27.
	Image string
	// ServiceAccount is spec.serviceAccountName; empty leaves the default.
	ServiceAccount string
	// Volumes are the Pod's volumes, so a case can shape what the container
	// can read.
	Volumes []any
	// Mounts are the "app" container's volume mounts.
	Mounts []any
	// Containers names additional containers the Pod carries.
	Containers []string
	// StartedAt is status.startTime; zero omits it.
	StartedAt time.Time
}

// CreatePod writes one Pod fixture to the cluster and its status, which the
// runtime view reads.
func (c *Cluster) CreatePod(t *testing.T, fixture PodFixture) *unstructured.Unstructured {
	t.Helper()
	namespace := fixture.Namespace
	if namespace == "" {
		namespace = Namespace
	}
	image := fixture.Image
	if image == "" {
		image = "nginx:1.27"
	}
	phase := fixture.Phase
	if phase == "" {
		phase = "Running"
	}
	labels := make(map[string]any, len(fixture.Labels))
	for key, value := range fixture.Labels {
		labels[key] = value
	}
	app := map[string]any{"name": "app", "image": image}
	if len(fixture.Mounts) > 0 {
		app["volumeMounts"] = fixture.Mounts
	}
	containers := []any{app}
	statuses := []any{map[string]any{
		"name": "app", "image": image, "restartCount": fixture.Restarts,
		"ready": fixture.Ready, "started": true,
	}}
	for _, name := range fixture.Containers {
		containers = append(containers, map[string]any{"name": name, "image": image})
		statuses = append(statuses, map[string]any{
			"name": name, "image": image, "restartCount": int64(0),
			"ready": fixture.Ready, "started": true,
		})
	}
	spec := map[string]any{"containers": containers}
	if len(fixture.Volumes) > 0 {
		spec["volumes"] = fixture.Volumes
	}
	if fixture.Node != "" {
		spec["nodeName"] = fixture.Node
	}
	if fixture.ServiceAccount != "" {
		spec["serviceAccountName"] = fixture.ServiceAccount
	}
	status := map[string]any{
		"phase": phase,
		"conditions": []any{map[string]any{
			"type": "Ready", "status": readyStatus(fixture.Ready),
		}},
		"containerStatuses": statuses,
	}
	if !fixture.StartedAt.IsZero() {
		status["startTime"] = fixture.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	metadata := map[string]any{"name": fixture.Name, "namespace": namespace, "labels": labels}
	// envtest assigns the workload's UID, so the Pod's control edge is read back
	// from the stored Deployment instead of composed. The fixture cluster runs
	// no workload controllers: a real cluster inserts a ReplicaSet between the
	// two, and the read follows either chain (C-64, C-76).
	if app, owned := fixture.Labels["app"]; owned && app != "" {
		if reference, found := c.ownerReference(t, ctx, app, namespace); found {
			metadata["ownerReferences"] = []any{reference}
		}
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata":   metadata,
		"spec":       spec,
	}}
	resource := c.Dynamic.Resource(schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}).Namespace(namespace)
	created, err := resource.Create(ctx, object, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create pod %s/%s: %v", namespace, fixture.Name, err)
	}
	created.Object["status"] = status
	updated, err := resource.UpdateStatus(ctx, created, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("write status of pod %s/%s: %v", namespace, fixture.Name, err)
	}
	return updated
}

// ownerReference reads the Deployment a Pod fixture belongs to and returns the
// control reference naming it. A Deployment the case did not write leaves the
// Pod without a control edge.
func (c *Cluster) ownerReference(t *testing.T, ctx context.Context, name, namespace string) (map[string]any, bool) {
	t.Helper()
	deployment, err := c.Dynamic.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
		Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read deployment %s/%s: %v", namespace, name, err)
	}
	return map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"name": deployment.GetName(), "uid": string(deployment.GetUID()), "controller": true,
	}, true
}

// OwnedPod stamps a Pod fixture written through CreateClusterObject with the
// control edge of the Deployment the cluster stored, so a case that shapes its
// own Pod map still models a workload's Pod (C-64, C-76).
func (c *Cluster) OwnedPod(t *testing.T, object map[string]any) map[string]any {
	t.Helper()
	metadata, _ := object["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	app, _ := labels["app"].(string)
	if app == "" {
		return object
	}
	namespace, _ := metadata["namespace"].(string)
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	if reference, found := c.ownerReference(t, ctx, app, namespace); found {
		metadata["ownerReferences"] = []any{reference}
	}
	return object
}

// readyStatus renders the Ready condition value for one expected readiness.
func readyStatus(ready bool) string {
	if ready {
		return "True"
	}
	return "False"
}

// Pods lists the Pods stored in one namespace.
func (c *Cluster) Pods(t *testing.T, namespace string) []unstructured.Unstructured {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	list, err := c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "pods"}).
		Namespace(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list pods in %s: %v", namespace, err)
	}
	return list.Items
}

// RuntimeApplication is a stored application whose status names the Deployments
// its last render wrote, so the runtime view resolves its Pods without an
// install (C-76). spec stays the caller's: ownership, visibility, volumes and
// replica count are what each case varies.
func RuntimeApplication(name string, spec map[string]any, deployments ...string) map[string]any {
	rendered := make([]any, 0, len(deployments))
	for _, deployment := range deployments {
		rendered = append(rendered, map[string]any{
			"group": "apps", "version": "v1", "kind": "Deployment",
			"namespace": Namespace, "name": deployment,
		})
	}
	if spec == nil {
		spec = map[string]any{}
	}
	if _, set := spec["namespace"]; !set {
		spec["namespace"] = Namespace
	}
	return map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Application",
		"metadata": map[string]any{
			"name": name, "namespace": Namespace,
			"labels": map[string]any{"managed-by": "acceptance"},
		},
		"spec":   spec,
		"status": map[string]any{"rendered": rendered},
	}
}

// RuntimeDeployment is one workload an application renders: it selects the Pods
// that carry app=<name>, so the runtime view finds exactly this application's
// Pods in a shared namespace.
func RuntimeDeployment(name string, replicas int64) map[string]any {
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": name, "namespace": Namespace, "uid": name + "-uid"},
		"spec": map[string]any{
			"replicas": replicas,
			"selector": map[string]any{"matchLabels": map[string]any{"app": name}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{"app": name}},
				"spec": map[string]any{"containers": []any{map[string]any{
					"name": "app", "image": "nginx:1.27",
				}}},
			},
		},
	}
}
