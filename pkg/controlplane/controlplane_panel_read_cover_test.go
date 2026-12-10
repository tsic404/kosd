package controlplane

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// coverTerminalSession is one session a panel read case registers.
func coverTerminalSession(id, account string, target TerminalTarget) *terminalSession {
	return &terminalSession{
		id:           id,
		account:      account,
		role:         "Owner",
		extension:    terminalTestExtension,
		target:       target,
		identity:     target.Identity(),
		state:        TerminalStateConnected,
		idleMinutes:  5,
		tokenExpires: time.Date(2026, 1, 2, 3, 9, 5, 0, time.UTC),
	}
}

// TestTerminalSessions__listsOneAccountsSessionsOldestFirst covers KOSD-C-90:
// the panel page sees exactly the account's own sessions in registry order, and
// a surface without a terminal service answers with an empty list.
func TestTerminalSessions__listsOneAccountsSessionsOldestFirst(t *testing.T) {
	ts := newTerminalTestServer()
	first := coverTerminalSession("s-1", "owner", TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-a", UID: "node-a-uid"})
	second := coverTerminalSession("s-2", "owner", TerminalTarget{
		Type: TerminalTargetTypePod, ID: "shop-0", UID: "shop-0-uid", Namespace: "default", Container: "app",
	})
	other := coverTerminalSession("s-3", "guest", TerminalTarget{Type: TerminalTargetTypeNode, ID: "node-b", UID: "node-b-uid"})
	for _, session := range []*terminalSession{first, second, other} {
		if stored, failure := ts.server.terminal.registry.insert(session); failure != nil || stored != session {
			t.Fatalf("register %s: stored %v, failure %v", session.id, stored, failure)
		}
	}

	views := ts.server.TerminalSessions("owner")
	if len(views) != 2 || views[0].SessionID != "s-1" || views[1].SessionID != "s-2" {
		t.Fatalf("views = %+v, want the owner's two sessions oldest first", views)
	}
	pod := views[1]
	if pod.TargetType != TerminalTargetTypePod || pod.Namespace != "default" || pod.Container != "app" {
		t.Fatalf("pod view = %+v, want the pod target's fields", pod)
	}
	if pod.ExecutionIdentity != "container:default/shop-0/app" {
		t.Fatalf("execution identity = %q", pod.ExecutionIdentity)
	}
	if pod.State != TerminalStateConnected || pod.IdleTimeoutMinutes != 5 {
		t.Fatalf("pod view state = %+v", pod)
	}
	if pod.Limits.Account != TerminalAccountLimit || pod.Limits.Target != TerminalTargetLimit {
		t.Fatalf("limits = %+v", pod.Limits)
	}
	if pod.Usage.Account != 2 || pod.Usage.Target != 1 {
		t.Fatalf("usage = %+v, want the owner's occupancy", pod.Usage)
	}
	if !pod.ExpiresAt.Equal(first.tokenExpires) {
		t.Fatalf("expiresAt = %v, want %v", pod.ExpiresAt, first.tokenExpires)
	}

	if views := ts.server.TerminalSessions(""); len(views) != 0 {
		t.Fatalf("an empty account listed %d sessions", len(views))
	}
	bare := &Server{}
	if views := bare.TerminalSessions("owner"); views == nil || len(views) != 0 {
		t.Fatalf("a server without a terminal service listed %v, want an empty non-nil list", views)
	}
}

// TestTerminalAuditEvents__boundsAndFiltersOneSessionsTrail covers KOSD-C-96:
// the page reads one session's events, a missing limit takes the page default,
// and a surface without a trail answers with an empty list.
func TestTerminalAuditEvents__boundsAndFiltersOneSessionsTrail(t *testing.T) {
	ts := newTerminalTestServer()
	for _, event := range []TerminalEvent{
		{SessionID: "s-1", Event: TerminalEventEstablish},
		{SessionID: "s-2", Event: TerminalEventEstablish},
		{SessionID: "s-1", Event: TerminalEventEnd},
	} {
		if err := ts.audit.Append(context.Background(), event); err != nil {
			t.Fatalf("seed the trail: %v", err)
		}
	}

	events, failure := ts.server.TerminalAuditEvents(context.Background(), "s-1", 0)
	if failure != nil {
		t.Fatalf("read the trail: %v", failure)
	}
	if len(events) != 2 {
		t.Fatalf("events = %+v, want the session's two events", events)
	}
	reads := ts.audit.readCalls()
	if len(reads) != 1 || reads[0].limit != terminalAuditPageSize {
		t.Fatalf("reads = %+v, want one read at the page default", reads)
	}

	if events, failure := ts.server.TerminalAuditEvents(context.Background(), "s-1", 2); failure != nil || len(events) != 2 {
		t.Fatalf("explicit limit read = %+v %v", events, failure)
	}
	if reads := ts.audit.readCalls(); len(reads) != 2 || reads[1].limit != 2 {
		t.Fatalf("reads = %+v, want the explicit limit", reads)
	}

	ts.audit.readErr = errors.New("trail down")
	if _, failure := ts.server.TerminalAuditEvents(context.Background(), "s-1", 1); failure == nil {
		t.Fatal("a failing trail answered with an empty read")
	}
	ts.audit.readErr = nil

	if events, failure := ts.server.TerminalAuditEvents(context.Background(), "", 0); failure != nil || len(events) != 0 {
		t.Fatalf("empty session read = %+v %v, want an empty list", events, failure)
	}

	ts.server.terminal.config.Audit = nil
	if events, failure := ts.server.TerminalAuditEvents(context.Background(), "s-1", 0); failure != nil || len(events) != 0 {
		t.Fatalf("read without a trail = %+v %v, want an empty list", events, failure)
	}

	bare := &Server{}
	if events, failure := bare.TerminalAuditEvents(context.Background(), "s-1", 0); failure != nil || len(events) != 0 {
		t.Fatalf("read without a terminal service = %+v %v, want an empty list", events, failure)
	}
}

// coverCandidateServer builds one API over a fake source and an empty cluster
// client.
func coverCandidateServer(t *testing.T, source ObjectSource) *Server {
	t.Helper()
	server, err := New(Config{
		Dynamic: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		Source:  source,
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

// TestApplicationPodCandidates__listsTheApplicationsOwnPods covers KOSD-C-76
// and KOSD-C-95: the page's candidate list is the same projection the Pod view
// serves, carrying the identity and container names a session binds.
func TestApplicationPodCandidates__listsTheApplicationsOwnPods(t *testing.T) {
	source := sourceWorld([]map[string]any{
		logApplication("shop", renderedWorkload("Deployment", "shop")),
		labelledDeployment("shop", "shop"),
		ownedReplicaSet("shop-rs", "shop"),
		logPod("shop-0", "shop"),
		logApplication("blog", renderedWorkload("Deployment", "blog")),
		labelledDeployment("blog", "blog"),
		ownedReplicaSet("blog-rs", "blog"),
		logPod("blog-0", "blog"),
	})
	server := coverCandidateServer(t, source)
	candidates, failure := server.ApplicationPodCandidates(context.Background(), "default", "shop")
	if failure != nil {
		t.Fatalf("read the candidates: %v", failure)
	}
	if len(candidates) != 1 {
		t.Fatalf("candidates = %+v, want the application's one Pod", candidates)
	}
	candidate := candidates[0]
	if candidate.Namespace != "default" || candidate.Name != "shop-0" || candidate.UID != "shop-0-uid" {
		t.Fatalf("candidate = %+v, want the Pod's immutable identity", candidate)
	}
	if len(candidate.Containers) != 1 || candidate.Containers[0] != "web" {
		t.Fatalf("containers = %v, want the declared container names", candidate.Containers)
	}
	if candidate.ObservedAt.IsZero() {
		t.Fatal("candidate carries no observation time")
	}

	if _, failure := server.ApplicationPodCandidates(context.Background(), "default", "absent"); failure == nil || failure.Code != CodeNotFound {
		t.Fatalf("missing application = %v, want not found", failure)
	}

	source.getErr = errors.New("api down")
	if _, failure := server.ApplicationPodCandidates(context.Background(), "default", "shop"); failure == nil {
		t.Fatal("an unreadable source answered with candidates")
	}
}

// TestContainerNames__keepsOnlyWellFormedContainerRecords covers KOSD-C-95 and the candidate
// read's container list: a record without a name, a non-object entry and an
// empty name are all skipped instead of producing an empty container.
func TestContainerNames__keepsOnlyWellFormedContainerRecords(t *testing.T) {
	pod := map[string]any{
		"spec": map[string]any{"containers": []any{
			map[string]any{"name": "app"},
			"not-a-container",
			map[string]any{"image": "nginx"},
			map[string]any{"name": ""},
			map[string]any{"name": "sidecar"},
		}},
	}
	names := containerNames(pod)
	if len(names) != 2 || names[0] != "app" || names[1] != "sidecar" {
		t.Fatalf("names = %v, want only the named containers", names)
	}
	if names := containerNames(map[string]any{}); len(names) != 0 {
		t.Fatalf("a Pod without containers listed %v", names)
	}
}
