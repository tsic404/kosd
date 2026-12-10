package controlplane

import (
	"errors"
	"net/http"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
)

// coverPodTerminalWorld is the object set a Pod terminal target resolves
// against: one application, its Deployment, the ReplicaSet and the Pod.
func coverPodTerminalWorld() []ObservedObject {
	return sourceWorld([]map[string]any{
		logApplication("shop", renderedWorkload("Deployment", "shop")),
		labelledDeployment("shop", "shop"),
		ownedReplicaSet("shop-rs", "shop"),
		logPod("shop-0", "shop"),
	}).objects
}

// coverPodTerminalRequest names the shop Pod's web container.
func coverPodTerminalRequest() terminalCreateRequest {
	return terminalCreateRequest{
		Extension:  terminalTestExtension,
		TargetType: TerminalTargetTypePod,
		TargetID:   "shop-0",
		TargetUID:  "shop-0-uid",
		Namespace:  "default",
		Container:  "web",
	}
}

// TestTerminalCreate__resolvesAPodThroughItsOwningApplication covers
// KOSD-C-76 and KOSD-C-95: a Pod target binds the Pod's immutable identity and
// the container's own shell, and the application that renders the Pod is what
// the write rule judges.
func TestTerminalCreate__resolvesAPodThroughItsOwningApplication(t *testing.T) {
	ts := newTerminalTestServer()
	ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)

	sessionID, _, created := ts.create(t, coverPodTerminalRequest(), nil)
	view := created.terminalView
	if view.SessionID != sessionID || view.TargetType != TerminalTargetTypePod {
		t.Fatalf("created view = %+v, want the Pod target", view)
	}
	if view.TargetID != "shop-0" || view.TargetUID != "shop-0-uid" || view.Namespace != "default" || view.Container != "web" {
		t.Fatalf("target = %+v, want the Pod's immutable identity", view)
	}
	if view.ExecutionIdentity != "container:default/shop-0/web" {
		t.Fatalf("execution identity = %q", view.ExecutionIdentity)
	}
	if view.State != TerminalStateConnecting {
		t.Fatalf("state = %q, want connecting", view.State)
	}
}

// TestTerminalCreate__refusesPodTargetsItCannotBind covers KOSD-C-93 and
// KOSD-C-95: a container the Pod does not declare, a Pod another application's
// guest may not reach, and a Pod that already ended are each answered by their
// own stable failure.
func TestTerminalCreate__refusesPodTargetsItCannotBind(t *testing.T) {
	t.Run("container not declared", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		request := coverPodTerminalRequest()
		request.Container = "missing"
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", request, nil)
		failure := decodeTerminalError(t, recorder)
		if recorder.Code != http.StatusForbidden || failure.Code != CodeTerminalTargetUnavailable {
			t.Fatalf("create = %d %+v, want the unified target refusal", recorder.Code, failure)
		}
	})
	t.Run("pod ended", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		for index, object := range ts.source.objects {
			if text(object.Object["kind"]) != "Pod" {
				continue
			}
			ended := runtime.DeepCopyJSON(object.Object)
			ended["status"] = map[string]any{"phase": "Failed"}
			ts.source.objects[index] = ObservedObject{Object: ended, ObservedAt: object.ObservedAt}
		}
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", coverPodTerminalRequest(), nil)
		failure := decodeTerminalError(t, recorder)
		if recorder.Code != http.StatusConflict || failure.Code != CodeTerminalTargetEnded {
			t.Fatalf("create = %d %+v, want the target-ended refusal", recorder.Code, failure)
		}
	})
	t.Run("pod of no application for a guest", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.console.setSession("guest", "Guest", "console-guest")
		orphan := logPod("orphan-0", "orphan")
		ts.source.objects = append(ts.source.objects, ObservedObject{Object: orphan})
		request := coverPodTerminalRequest()
		request.TargetID = "orphan-0"
		request.TargetUID = "orphan-0-uid"
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", request, nil)
		failure := decodeTerminalError(t, recorder)
		if recorder.Code != http.StatusForbidden || failure.Code != CodeTerminalTargetUnavailable {
			t.Fatalf("create = %d %+v, want the Owner-only refusal", recorder.Code, failure)
		}
	})
	t.Run("pod source unreadable", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		ts.source.getErr = errors.New("api down")
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", coverPodTerminalRequest(), nil)
		failure := decodeTerminalError(t, recorder)
		if recorder.Code != http.StatusServiceUnavailable || failure.Code != CodeTerminalTargetSourceUnavailable {
			t.Fatalf("create = %d %+v, want the source-unavailable refusal", recorder.Code, failure)
		}
	})
	t.Run("application inventory unreadable", func(t *testing.T) {
		ts := newTerminalTestServer()
		ts.source.objects = append(ts.source.objects, coverPodTerminalWorld()...)
		ts.source.listErr = errors.New("api down")
		recorder := ts.request(t, http.MethodPost, "/api/v1/terminal/sessions", coverPodTerminalRequest(), nil)
		failure := decodeTerminalError(t, recorder)
		if recorder.Code != http.StatusServiceUnavailable || failure.Code != CodeTerminalTargetSourceUnavailable {
			t.Fatalf("create = %d %+v, want the ownership-source refusal", recorder.Code, failure)
		}
	})
}

// TestTerminalTargetHelpers__readDeclaredShapes covers the target helpers of
// KOSD-C-93 and KOSD-C-95: the Pod class, an ended Pod, and the container list
// with malformed entries.
func TestTerminalTargetHelpers__readDeclaredShapes(t *testing.T) {
	if podType := terminalPodType(); podType.Kind != "Pod" || podType.Resource != "pods" || !podType.Namespaced {
		t.Fatalf("terminalPodType = %+v, want the namespaced Pod class", podType)
	}
	if podEnded(map[string]any{"metadata": map[string]any{"deletionTimestamp": "now"}}) != true {
		t.Fatal("a Pod being deleted is not reported as ended")
	}
	for _, phase := range []string{"Succeeded", "Failed"} {
		if !podEnded(map[string]any{"status": map[string]any{"phase": phase}}) {
			t.Fatalf("phase %q is not reported as ended", phase)
		}
	}
	if podEnded(map[string]any{"status": map[string]any{"phase": "Running"}}) {
		t.Fatal("a running Pod is reported as ended")
	}
	pod := map[string]any{"spec": map[string]any{"containers": []any{
		"not-a-container",
		map[string]any{"name": "app"},
		map[string]any{"name": int64(7)},
	}}}
	if !podHasContainer(pod, "app") {
		t.Fatal("a declared container is reported as absent")
	}
	if podHasContainer(pod, "missing") {
		t.Fatal("an undeclared container is reported as present")
	}
}
