package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
)

// The application the started process reads logs of. A second application in
// the same namespace selects the same label, so both selectors match both
// applications' pods; only the control references tell them apart.
const (
	loggedApplication = "demo"
	loggedDeployment  = "demo"
	loggedPodA        = "demo-abc"
	loggedPodB        = "demo-def"
	loggedContainerA  = "main"
	loggedContainerB  = "worker"

	overlappingApplication = "decoy"
	overlappingDeployment  = "decoy"
	overlappingPod         = "decoy-xyz"
	overlappingContainer   = "main"

	replacedPod = "demo-stale"
)

// loggedLine is one line the fake cluster's log endpoint serves.
type loggedLine struct {
	pod       string
	container string
	message   string
	age       time.Duration
}

// TestStartServesApplicationLogs starts the deployable process over a kubeconfig
// and reads logs through the served HTTP surface. It covers the deployment
// assembly the log route depends on: a process that does not attach the cluster
// log source answers the read as a missing route instead of reading logs.
func TestStartServesApplicationLogs(t *testing.T) {
	cluster := newLoggedCluster(t)
	dir := t.TempDir()
	packages := filepath.Join(dir, "packages")
	if err := os.MkdirAll(packages, 0o755); err != nil {
		t.Fatalf("create the packages directory: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	process, err := start(ctx, Options{
		Kubeconfig:   writeKubeconfig(t, dir, cluster.URL),
		DatabasePath: filepath.Join(dir, "kos.db"),
		PackagesPath: packages,
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("start the process: %v", err)
	}
	t.Cleanup(process.Close)
	surface := httptest.NewServer(process.Server.Handler)
	t.Cleanup(surface.Close)

	token := ownerToken(t, ctx, process)

	read := applicationLogs(t, surface.URL, token, "/api/v1/logs/default/"+loggedApplication)
	if read.Application.Kind != "Application" || read.Application.Namespace != "default" || read.Application.Name != loggedApplication {
		t.Fatalf("read is locked to %+v, want the application default/%s", read.Application, loggedApplication)
	}
	want := []string{
		loggedPodA + "/" + loggedContainerA + ": container started",
		loggedPodB + "/" + loggedContainerB + ": work completed",
		loggedPodA + "/" + loggedContainerA + ": served a request",
	}
	if got := lineIdentities(read); !reflect.DeepEqual(got, want) {
		t.Fatalf("application log lines are %v, want %v", got, want)
	}

	narrowed := applicationLogs(t, surface.URL, token, "/api/v1/logs/default/"+loggedApplication+"?pod="+loggedPodA)
	wantNarrowed := []string{
		loggedPodA + "/" + loggedContainerA + ": container started",
		loggedPodA + "/" + loggedContainerA + ": served a request",
	}
	if got := lineIdentities(narrowed); !reflect.DeepEqual(got, wantNarrowed) {
		t.Fatalf("narrowed log lines are %v, want %v", got, wantNarrowed)
	}

	// The decoy Pod matches the same selector label but is controlled by another
	// application's ReplicaSet: neither the application read above nor a read
	// naming that Pod may return its lines (C-64, C-77).
	foreign := applicationLogs(t, surface.URL, token, "/api/v1/logs/default/"+loggedApplication+"?pod="+overlappingPod)
	if len(foreign.Lines) != 0 {
		t.Fatalf("read of another application's Pod returned %v, want none", lineIdentities(foreign))
	}

	// The other application still reads its own logs, so the exclusion above is
	// ownership and not a cluster that answers with nothing.
	ownDecoy := applicationLogs(t, surface.URL, token, "/api/v1/logs/default/"+overlappingApplication)
	wantDecoy := []string{overlappingPod + "/" + overlappingContainer + ": decoy work"}
	if got := lineIdentities(ownDecoy); !reflect.DeepEqual(got, wantDecoy) {
		t.Fatalf("decoy log lines are %v, want %v", got, wantDecoy)
	}

	// A Pod left over from a replaced ReplicaSet of the same name is stale: its
	// owner reference UID no longer names the object the Deployment renders, so
	// naming it reads nothing (C-64, C-77).
	replaced := applicationLogs(t, surface.URL, token, "/api/v1/logs/default/"+loggedApplication+"?pod="+replacedPod)
	if len(replaced.Lines) != 0 {
		t.Fatalf("read of a stale Pod returned %v, want none", lineIdentities(replaced))
	}
}

// ownerToken creates the first Owner the install path creates and returns a
// session that survives the one-time credential change, so the request travels
// the served account gate.
func ownerToken(t *testing.T, ctx context.Context, process *Process) string {
	t.Helper()
	accounts := identity.New(process.store, identity.Config{Log: slog.New(slog.DiscardHandler)})
	owner, err := accounts.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("create the first Owner: %v", err)
	}
	first, err := accounts.Login(ctx, owner.Username, owner.OneTimePassword)
	if err != nil {
		t.Fatalf("sign in with the one-time credential: %v", err)
	}
	if err := accounts.ChangePassword(ctx, first.Token, owner.OneTimePassword, "control-plane-owner"); err != nil {
		t.Fatalf("replace the one-time credential: %v", err)
	}
	session, err := accounts.Login(ctx, owner.Username, "control-plane-owner")
	if err != nil {
		t.Fatalf("sign in as the Owner: %v", err)
	}
	return session.Token
}

// applicationLogs reads one application's logs and fails unless the served
// route answers the read.
func applicationLogs(t *testing.T, surface, token, path string) controlplane.LogRead {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, surface+path, nil)
	if err != nil {
		t.Fatalf("build the log read: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("read %s answered %d: %s", path, response.StatusCode, body)
	}
	var read controlplane.LogRead
	if err := json.NewDecoder(response.Body).Decode(&read); err != nil {
		t.Fatalf("decode the log read: %v", err)
	}
	return read
}

// lineIdentities renders each line as the pod, container and message the read
// reports, so a case sees where a line came from.
func lineIdentities(read controlplane.LogRead) []string {
	lines := make([]string, 0, len(read.Lines))
	for _, line := range read.Lines {
		lines = append(lines, fmt.Sprintf("%s/%s: %s", line.Pod, line.Container, line.Message))
	}
	return lines
}

// writeKubeconfig writes a kubeconfig that points the process at the fake
// cluster.
func writeKubeconfig(t *testing.T, dir, server string) string {
	t.Helper()
	config := clientcmdapi.NewConfig()
	config.Clusters["fake"] = &clientcmdapi.Cluster{Server: server}
	config.AuthInfos["fake"] = &clientcmdapi.AuthInfo{}
	config.Contexts["fake"] = &clientcmdapi.Context{Cluster: "fake", AuthInfo: "fake"}
	config.CurrentContext = "fake"
	path := filepath.Join(dir, "kubeconfig")
	if err := clientcmd.WriteToFile(*config, path); err != nil {
		t.Fatalf("write the kubeconfig: %v", err)
	}
	return path
}

// newLoggedCluster serves the cluster reads a started process makes: discovery,
// the object definitions it requires, one application with its deployment and
// pods, and the pod log endpoint.
func newLoggedCluster(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1":
			writeJSON(t, w, apiResourceList("v1", resource("pods", "Pod", true)))
		case "/apis/apps/v1":
			writeJSON(t, w, apiResourceList("apps/v1",
				resource("deployments", "Deployment", true), resource("replicasets", "ReplicaSet", true)))
		case "/apis/batch/v1":
			writeJSON(t, w, apiResourceList("batch/v1",
				resource("jobs", "Job", true), resource("cronjobs", "CronJob", true)))
		case "/apis/apiextensions.k8s.io/v1/customresourcedefinitions":
			writeJSON(t, w, objectDefinitions())
		case "/apis/kos.tsic.top/v1beta1/namespaces/default/applications/" + loggedApplication:
			writeJSON(t, w, loggedApplicationObject())
		case "/apis/kos.tsic.top/v1beta1/namespaces/default/applications/" + overlappingApplication:
			writeJSON(t, w, overlappingApplicationObject())
		case "/apis/apps/v1/namespaces/default/deployments/" + loggedDeployment:
			writeJSON(t, w, loggedDeploymentObject())
		case "/apis/apps/v1/namespaces/default/deployments/" + overlappingDeployment:
			writeJSON(t, w, overlappingDeploymentObject())
		case "/apis/apps/v1/namespaces/default/replicasets/" + loggedDeployment + "-rs":
			writeJSON(t, w, controlledReplicaSet(loggedDeployment+"-rs", loggedDeployment))
		case "/apis/apps/v1/namespaces/default/replicasets/" + overlappingDeployment + "-rs":
			writeJSON(t, w, controlledReplicaSet(overlappingDeployment+"-rs", overlappingDeployment))
		case "/api/v1/namespaces/default/pods":
			writeJSON(t, w, loggedPods())
		case "/api/v1/namespaces/default/pods/" + loggedPodA + "/log":
			writeLogLines(t, w, loggedPodA)
		case "/api/v1/namespaces/default/pods/" + loggedPodB + "/log":
			writeLogLines(t, w, loggedPodB)
		case "/api/v1/namespaces/default/pods/" + overlappingPod + "/log":
			writeLogLines(t, w, overlappingPod)
		case "/api/v1/namespaces/default/pods/" + replacedPod + "/log":
			writeLogLines(t, w, replacedPod)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// resource is one entry of a discovery document.
func resource(name, kind string, namespaced bool) map[string]any {
	return map[string]any{"name": name, "kind": kind, "namespaced": namespaced, "verbs": []string{"get", "list"}}
}

// apiResourceList is one discovery document.
func apiResourceList(groupVersion string, resources ...map[string]any) map[string]any {
	return map[string]any{
		"apiVersion":   "v1",
		"kind":         "APIResourceList",
		"groupVersion": groupVersion,
		"resources":    resources,
	}
}

// objectDefinitions serves every kernel kind the process requires at its
// version, so the start check passes.
func objectDefinitions() map[string]any {
	items := make([]any, 0, len(api.Kinds()))
	for _, kind := range api.Kinds() {
		items = append(items, map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata":   map[string]any{"name": kind + "s." + api.Group},
			"spec": map[string]any{
				"group": api.Group,
				"names": map[string]any{"kind": kind},
				"scope": "Namespaced",
				"versions": []any{
					map[string]any{"name": "v1beta1", "served": true, "storage": true},
				},
			},
		})
	}
	return map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinitionList",
		"items":      items,
	}
}

// loggedApplicationObject is the stored application whose logs the case reads.
func loggedApplicationObject() map[string]any {
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": loggedApplication, "namespace": "default"},
		"spec":       map[string]any{"namespace": "default", "owner": "owner"},
		"status": map[string]any{"rendered": []any{
			map[string]any{"group": "apps", "version": "v1", "kind": "Deployment", "namespace": "default", "name": loggedDeployment},
		}},
	}
}

// loggedDeploymentObject is the rendered workload selecting both pods.
func loggedDeploymentObject() map[string]any {
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": loggedDeployment, "namespace": "default", "uid": loggedDeployment + "-uid"},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"app": loggedApplication}},
		},
	}
}

// overlappingApplicationObject is the second application of the namespace; its
// deployment declares the same selector label as the first one.
func overlappingApplicationObject() map[string]any {
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": overlappingApplication, "namespace": "default"},
		"spec":       map[string]any{"namespace": "default", "owner": "owner"},
		"status": map[string]any{"rendered": []any{
			map[string]any{"group": "apps", "version": "v1", "kind": "Deployment", "namespace": "default", "name": overlappingDeployment},
		}},
	}
}

// overlappingDeploymentObject selects the same label as the logged deployment,
// which is how two applications' selectors overlap in one namespace.
func overlappingDeploymentObject() map[string]any {
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": overlappingDeployment, "namespace": "default", "uid": overlappingDeployment + "-uid"},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"app": loggedApplication}},
		},
	}
}

// controlledReplicaSet is the object a Deployment's pods are owned by; its own
// controller reference names the Deployment by UID.
func controlledReplicaSet(name, deployment string) map[string]any {
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "ReplicaSet",
		"metadata": map[string]any{
			"name": name, "namespace": "default", "uid": name + "-uid",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "apps/v1", "kind": "Deployment",
				"name": deployment, "uid": deployment + "-uid", "controller": true,
			}},
		},
	}
}

// loggedPods is the namespace's pod list. Every pod carries the same selector
// label, so only the control reference says which application owns it.
func loggedPods() map[string]any {
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "PodList",
		"items": []any{
			controlledPod(loggedPodA, loggedContainerA, loggedApplication, loggedDeployment+"-rs"),
			controlledPod(loggedPodB, loggedContainerB, loggedApplication, loggedDeployment+"-rs"),
			controlledPod(overlappingPod, overlappingContainer, loggedApplication, overlappingDeployment+"-rs"),
			replacedControlledPod(replacedPod, loggedContainerA, loggedApplication, loggedDeployment+"-rs"),
		},
	}
}

// controlledPod is one pod matching the shared selector label, controlled by the
// named ReplicaSet.
func controlledPod(name, container, label, replicaSet string) map[string]any {
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name": name, "namespace": "default", "uid": name + "-uid",
			"labels": map[string]any{"app": label},
			"ownerReferences": []any{map[string]any{
				"apiVersion": "apps/v1", "kind": "ReplicaSet",
				"name": replicaSet, "uid": replicaSet + "-uid", "controller": true,
			}},
		},
		"spec": map[string]any{"containers": []any{map[string]any{"name": container}}},
	}
}

// replacedControlledPod is a Pod left over from a replaced ReplicaSet of the
// same name: the reference carries the earlier UID.
func replacedControlledPod(name, container, label, replicaSet string) map[string]any {
	object := controlledPod(name, container, label, replicaSet)
	metadata, _ := object["metadata"].(map[string]any)
	metadata["ownerReferences"] = []any{map[string]any{
		"apiVersion": "apps/v1", "kind": "ReplicaSet",
		"name": replicaSet, "uid": replicaSet + "-old", "controller": true,
	}}
	return object
}

// writeLogLines serves one pod's log endpoint in the kubelet's timestamped
// form, oldest first.
func writeLogLines(t *testing.T, w http.ResponseWriter, pod string) {
	t.Helper()
	w.Header().Set("Content-Type", "text/plain")
	now := time.Now().UTC()
	for _, line := range loggedLines(pod) {
		fmt.Fprintf(w, "%s %s\n", now.Add(-line.age).Format(time.RFC3339Nano), line.message)
	}
}

// loggedLines is the content of each pod's log.
func loggedLines(pod string) []loggedLine {
	switch pod {
	case loggedPodA:
		return []loggedLine{
			{pod: loggedPodA, container: loggedContainerA, message: "container started", age: 3 * time.Minute},
			{pod: loggedPodA, container: loggedContainerA, message: "served a request", age: time.Minute},
		}
	case overlappingPod:
		return []loggedLine{
			{pod: overlappingPod, container: overlappingContainer, message: "decoy work", age: 90 * time.Second},
		}
	case replacedPod:
		return []loggedLine{
			{pod: replacedPod, container: loggedContainerA, message: "stale work", age: 4 * time.Minute},
		}
	}
	return []loggedLine{
		{pod: loggedPodB, container: loggedContainerB, message: "work completed", age: 2 * time.Minute},
	}
}

// writeJSON answers one cluster read.
func writeJSON(t *testing.T, w http.ResponseWriter, body any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(body); err != nil {
		t.Errorf("encode a cluster response: %v", err)
	}
}
