package nodehealth

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// nodeReady builds one node object whose Ready condition carries the given
// timestamps; nil leaves the field out.
func nodeReady(status string, heartbeat, transition any) *unstructured.Unstructured {
	condition := map[string]any{"type": "Ready", "status": status}
	if heartbeat != nil {
		condition["lastHeartbeatTime"] = heartbeat
	}
	if transition != nil {
		condition["lastTransitionTime"] = transition
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{"name": "node-a"},
		"status":   map[string]any{"conditions": []any{condition}},
	}}
}

// nodeConditions builds one node carrying the given condition entries.
func nodeConditions(conditions []any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{"name": "node-a"},
		"status":   map[string]any{"conditions": conditions},
	}}
}

// KOSD-TC-162 / KOSD-AC-74
func TestObserve__aReadyNodeIsObservable(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	for name, node := range map[string]*unstructured.Unstructured{
		"default grace": {Object: map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": "node-a"},
			"status": map[string]any{"conditions": []any{
				map[string]any{"type": "Pressure", "status": "False"},
				map[string]any{"type": "Ready", "status": "True"},
			}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			observation := Observe(node, now, 0)
			if !observation.IsReady || observation.IsUnobservable || observation.IsLost {
				t.Fatalf("observation = %+v, want the node observable", observation)
			}
		})
	}
	t.Run("nil node", func(t *testing.T) {
		observation := Observe(nil, now, 0)
		if !observation.IsUnobservable || observation.IsReady || observation.IsLost {
			t.Fatalf("observation = %+v, want an unobservable node", observation)
		}
	})
	t.Run("no conditions", func(t *testing.T) {
		observation := Observe(nodeConditions(nil), now, 0)
		if !observation.IsUnobservable || observation.IsReady || observation.IsLost {
			t.Fatalf("observation = %+v, want an unobservable node", observation)
		}
	})
}

// KOSD-TC-162 / KOSD-AC-74
func TestObserve__anUnreadyNodeIsUnobservableUntilTheWindowEnds(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	since := now.Add(-time.Minute)
	observation := Observe(nodeReady("False", since.Format(time.RFC3339), nil), now, 0)
	if !observation.IsUnobservable || observation.IsReady || observation.IsLost {
		t.Fatalf("observation = %+v, want the node unobservable inside the confirmation window", observation)
	}
	if !observation.Since.Equal(since) {
		t.Fatalf("Since = %s, want the last heartbeat %s", observation.Since, since)
	}
	boundary := now.Add(-(DefaultGrace + ConfirmationWindow))
	observation = Observe(nodeReady("False", boundary.Format(time.RFC3339), nil), now, 0)
	if observation.IsLost {
		t.Fatalf("observation = %+v, want a loss exactly at the window boundary left unconfirmed", observation)
	}
}

// KOSD-TC-162 / KOSD-AC-74
func TestObserve__anUnreadyNodeBeyondTheWindowIsLost(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	since := now.Add(-(DefaultGrace + ConfirmationWindow + time.Second))
	observation := Observe(nodeReady("False", since.Format(time.RFC3339), nil), now, 0)
	if !observation.IsLost || observation.IsReady || observation.IsUnobservable {
		t.Fatalf("observation = %+v, want the node confirmed lost", observation)
	}
	if !observation.Since.Equal(since) {
		t.Fatalf("Since = %s, want the last heartbeat %s", observation.Since, since)
	}
	// A configured grace moves the same node's loss: six minutes is beyond the
	// contract point but still inside a four-minute grace plus the window.
	since = now.Add(-6 * time.Minute)
	observation = Observe(nodeReady("False", since.Format(time.RFC3339), nil), now, 4*time.Minute)
	if !observation.IsUnobservable || !observation.Since.Equal(since) {
		t.Fatalf("observation = %+v, want the configured grace to keep the binding observable", observation)
	}
	if observation := Observe(nodeReady("False", since.Format(time.RFC3339), nil), now, 0); !observation.IsLost {
		t.Fatalf("observation = %+v, want the contract grace to confirm the loss", observation)
	}
	since = now.Add(-10 * time.Minute)
	observation = Observe(nodeReady("False", since.Format(time.RFC3339), nil), now, 4*time.Minute)
	if !observation.IsLost || !observation.Since.Equal(since) {
		t.Fatalf("observation = %+v, want the loss dated from the heartbeat", observation)
	}
	// A non-positive grace selects the contract value.
	observation = Observe(nodeReady("False", now.Add(-6*time.Minute).Format(time.RFC3339), nil), now, -time.Second)
	if !observation.IsLost {
		t.Fatalf("observation = %+v, want the default grace applied", observation)
	}
}

// KOSD-TC-162 / KOSD-AC-74
func TestObserve__anUndatableLossIsUnobservable(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name      string
		node      *unstructured.Unstructured
		wantSince time.Time
	}{
		{name: "heartbeat missing, transition dates the loss", node: nodeReady("Unknown", nil, now.Add(-time.Minute).Format(time.RFC3339)), wantSince: now.Add(-time.Minute)},
		{name: "malformed heartbeat falls back to the transition", node: nodeReady("False", "not-a-time", now.Add(-time.Minute).Format(time.RFC3339)), wantSince: now.Add(-time.Minute)},
		{name: "heartbeat is not a string", node: nodeReady("False", int64(3), now.Add(-time.Minute).Format(time.RFC3339)), wantSince: now.Add(-time.Minute)},
		{name: "both timestamps missing", node: nodeReady("False", nil, nil)},
		{name: "both timestamps malformed", node: nodeReady("False", "yesterday", "today")},
		{name: "empty timestamps", node: nodeReady("False", "", "")},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			observation := Observe(testCase.node, now, 0)
			if !observation.IsUnobservable || observation.IsReady || observation.IsLost {
				t.Fatalf("observation = %+v, want the loss unobservable", observation)
			}
			if !observation.Since.Equal(testCase.wantSince) {
				t.Fatalf("Since = %s, want %s", observation.Since, testCase.wantSince)
			}
		})
	}
}

// KOSD-TC-162 / KOSD-AC-74
func TestNodeHealthConstants__keepTheConfirmationWindowAtTheContractValue(t *testing.T) {
	if DefaultGrace != 40*time.Second {
		t.Fatalf("DefaultGrace = %s, want the kubelet heartbeat grace of 40s", DefaultGrace)
	}
	if ConfirmationWindow != 5*time.Minute {
		t.Fatalf("ConfirmationWindow = %s, want five minutes", ConfirmationWindow)
	}
}
