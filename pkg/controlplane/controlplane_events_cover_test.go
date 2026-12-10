package controlplane

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"
)

// coverEventJudge answers one fixed authorization error for every request.
type coverEventJudge struct{ err error }

// Decide implements Authorizer.
func (j coverEventJudge) Decide(context.Context, Request) (Grant, error) {
	return Grant{}, j.err
}

// coverRecentEvent is one readable event stamped just inside the window.
func coverRecentEvent(name string) map[string]any {
	return storedEvent(name, "Application", "default", "shop", time.Now().Add(-time.Minute))
}

// TestEventsRoute__refusesAFilterItCannotResolve covers C-64's request shape: an
// unknown filter kind and a namespaced filter without a namespace are refused
// before any event is read.
func TestEventsRoute__refusesAFilterItCannotResolve(t *testing.T) {
	server := eventsServer(t, sourceWorld(eventWorld(coverRecentEvent("shop-1"))), &eventAuthorizer{})
	if status, body := readEvents(t, server, "/api/v1/events?kind=Nowhere&name=shop"); status != http.StatusBadRequest {
		t.Fatalf("unknown filter kind = %d %v, want 400", status, body)
	}
	if status, body := readEvents(t, server, "/api/v1/events?kind=Application&name=shop"); status != http.StatusBadRequest {
		t.Fatalf("filter without a namespace = %d %v, want 400", status, body)
	}
}

// TestEventsRoute__answersAFilteredSubjectFailure covers C-64's subject read:
// an unreadable subject names the cluster, and a hidden one is answered as
// absent.
func TestEventsRoute__answersAFilteredSubjectFailure(t *testing.T) {
	source := sourceWorld(eventWorld(coverRecentEvent("shop-1")))
	server := eventsServer(t, source, &eventAuthorizer{})
	source.getErr = errors.New("api down")
	if status, body := readEvents(t, server, "/api/v1/events?kind=Application&namespace=default&name=shop"); status != http.StatusBadGateway {
		t.Fatalf("unreadable subject = %d %v, want 502", status, body)
	}

	hidden := &eventAuthorizer{hidden: map[ObjectRef]bool{
		{Group: "kos.tsic.top", Kind: "Application", Namespace: "default", Name: "shop"}: true,
	}}
	server = eventsServer(t, sourceWorld(eventWorld(coverRecentEvent("shop-1"))), hidden)
	if status, body := readEvents(t, server, "/api/v1/events?kind=Application&namespace=default&name=shop"); status != http.StatusNotFound {
		t.Fatalf("hidden subject = %d %v, want 404", status, body)
	}
}

// TestEventReader__appliesTheWindowWithItsDefaults covers C-64's reader: the
// default authorizer admits every subject, the default clock is the read time,
// and the event set is newest first.
func TestEventReader__appliesTheWindowWithItsDefaults(t *testing.T) {
	source := sourceWorld(eventWorld(
		storedEvent("shop-old", "Application", "default", "shop", time.Now().Add(-30*time.Minute)),
		coverRecentEvent("shop-new"),
	))
	reader := EventReader{Source: source}
	read, failure := reader.Read(context.Background(), "", nil)
	if failure != nil {
		t.Fatalf("unfiltered read: %v", failure)
	}
	if len(read.Events) != 2 {
		t.Fatalf("events = %+v, want the window's two events", read.Events)
	}
	if read.Events[0].Name != "shop-new" || read.Events[1].Name != "shop-old" {
		t.Fatalf("order = %+v, want newest first", read.Events)
	}
	if read.Window != EventWindow.String() || read.ObservedAt.IsZero() {
		t.Fatalf("read = %+v, want the fixed window and the read time", read)
	}
}

// TestEventReader__hidesOrReportsEachVisibleRefusal covers C-64 and KOSD-C-86:
// a hidden subject drops the event, an unjudgeable identity fails the read, and
// a refusal keeps its own stable code.
func TestEventReader__hidesOrReportsEachVisibleRefusal(t *testing.T) {
	source := sourceWorld(eventWorld(coverRecentEvent("shop-1")))
	cases := []struct {
		name     string
		judge    error
		wantCode string
		log      bool
	}{
		{name: "hidden", judge: ErrHidden},
		{name: "unavailable", judge: ErrUnavailable, wantCode: CodeServiceUnavailable},
		{name: "unadmitted", judge: ErrUnadmitted, wantCode: CodePermissionDenied},
		{name: "other refusal", judge: errors.New("denied"), log: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			reader := EventReader{
				Source:     source,
				Authorizer: coverEventJudge{err: testCase.judge},
				Now:        time.Now,
			}
			if testCase.log {
				reader.Log = slog.New(slog.DiscardHandler)
			}
			read, failure := reader.Read(context.Background(), "", nil)
			if testCase.wantCode == "" {
				if failure != nil {
					t.Fatalf("failure = %v, want the event hidden", failure)
				}
				if len(read.Events) != 0 {
					t.Fatalf("events = %+v, want none", read.Events)
				}
				return
			}
			if failure == nil || failure.Code != testCase.wantCode {
				t.Fatalf("failure = %v, want %s", failure, testCase.wantCode)
			}
		})
	}
}

// TestEventReader__failsTheReadWhenASubjectCannotBeRead covers C-64: an
// unreadable subject fails the whole read instead of dropping its events.
func TestEventReader__failsTheReadWhenASubjectCannotBeRead(t *testing.T) {
	source := sourceWorld(eventWorld(coverRecentEvent("shop-1")))
	source.getErr = errors.New("api down")
	reader := EventReader{Source: source, Now: time.Now}
	if _, failure := reader.Read(context.Background(), "", nil); failure == nil {
		t.Fatal("an unreadable subject answered as an empty window")
	}
}

// TestDecodeEvent__fallsBackThroughTheTimestamps covers C-64's decode: an event
// without a subject is unreadable, and the newest available timestamp is used.
func TestDecodeEvent__fallsBackThroughTheTimestamps(t *testing.T) {
	if _, ok := DecodeEvent(map[string]any{"involvedObject": map[string]any{"kind": "Application"}}); ok {
		t.Fatal("an event without a subject name was decoded")
	}

	stamped := time.Now().UTC().Truncate(time.Second)
	eventTime := map[string]any{
		"metadata":       map[string]any{"name": "shop-1", "namespace": "default"},
		"involvedObject": map[string]any{"kind": "Application", "name": "shop"},
		"lastTimestamp":  "not-a-timestamp",
		"eventTime":      stamped.Format(time.RFC3339Nano),
	}
	decoded, ok := DecodeEvent(eventTime)
	if !ok || !decoded.LastSeen.Equal(stamped) {
		t.Fatalf("event = %+v %v, want the event time fallback", decoded, ok)
	}

	firstOnly := map[string]any{
		"involvedObject": map[string]any{"kind": "Application", "name": "shop"},
		"firstTimestamp": stamped.Format(time.RFC3339Nano),
	}
	if decoded, ok := DecodeEvent(firstOnly); !ok || !decoded.LastSeen.Equal(stamped) {
		t.Fatalf("first-timestamp fallback = %+v %v", decoded, ok)
	}

	createdOnly := map[string]any{
		"involvedObject": map[string]any{"kind": "Application", "name": "shop"},
		"metadata":       map[string]any{"creationTimestamp": stamped.Format(time.RFC3339Nano)},
		"firstTimestamp": "bad",
		"lastTimestamp":  "bad",
		"eventTime":      "bad",
	}
	if decoded, ok := DecodeEvent(createdOnly); !ok || !decoded.LastSeen.Equal(stamped) {
		t.Fatalf("creation-timestamp fallback = %+v %v", decoded, ok)
	}

	if _, ok := DecodeEvent(map[string]any{
		"involvedObject": map[string]any{"kind": "Application", "name": "shop"},
	}); ok {
		t.Fatal("an event without any timestamp was decoded")
	}

	counted := map[string]any{
		"involvedObject": map[string]any{"kind": "Application", "name": "shop"},
		"lastTimestamp":  stamped.Format(time.RFC3339Nano),
		"count":          int(4),
	}
	if decoded, ok := DecodeEvent(counted); !ok || decoded.Count != 4 {
		t.Fatalf("integer count = %+v %v, want 4", decoded, ok)
	}
	counted["count"] = float64(2.6)
	if decoded, ok := DecodeEvent(counted); !ok || decoded.Count != 3 {
		t.Fatalf("float count = %+v %v, want the rounded 3", decoded, ok)
	}
}
