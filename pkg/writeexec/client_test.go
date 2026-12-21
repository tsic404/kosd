package writeexec

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// sessionContext carries the session facts the control plane resolved.
func sessionContext() context.Context { return context.Background() }

// clientFor builds a client against one answer.
func clientFor(t *testing.T, handler http.HandlerFunc) (*Client, func()) {
	t.Helper()
	server := httptest.NewServer(handler)
	return &Client{
		URL: server.URL, CallerToken: "caller",
		Session: func(context.Context) (string, string, string, bool) {
			return "owner", string(write.RoleOwner), "session-token", true
		},
	}, server.Close
}

// extensionWrite is one entry write the client carries.
func extensionWrite() controlplane.ExtensionWrite {
	return controlplane.ExtensionWrite{
		Verb: controlplane.VerbCreate,
		Type: controlplane.ObjectType{
			Group: testGroup, Version: testVersion, Kind: testKind,
			Resource: testResource, Namespaced: true,
		},
		Ref:       controlplane.ObjectRef{Group: testGroup, Kind: testKind, Namespace: "kos-system", Name: "entry-one"},
		Object:    map[string]any{"apiVersion": testGroup + "/v1", "kind": testKind, "metadata": map[string]any{"name": "entry-one"}},
		Extension: "kos-dashboard", InstallUID: "uid-1", Declaration: "sha256:abc",
	}
}

func TestClient__ReportsAFailedCallerCredentialAsUnavailable(t *testing.T) {
	client, closeServer := clientFor(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"code":"unauthenticated","message":"caller"}}`))
	})
	defer closeServer()
	_, failure := client.Submit(sessionContext(), extensionWrite())
	if failure == nil || failure.Code != controlplane.CodeExtensionWriteUnavailable || !failure.Retryable {
		t.Fatalf("failure = %+v, want the retryable unavailable code", failure)
	}
}

func TestClient__KeepsAUserRefusalAsPermissionDenied(t *testing.T) {
	client, closeServer := clientFor(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":{"code":"permission_denied","message":"role"}}`))
	})
	defer closeServer()
	_, failure := client.Submit(sessionContext(), extensionWrite())
	if failure == nil || failure.Code != controlplane.CodePermissionDenied {
		t.Fatalf("failure = %+v, want a permission refusal", failure)
	}
}

func TestClient__CarriesTheExecutorAnswer(t *testing.T) {
	client, closeServer := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer caller" {
			t.Errorf("caller authorization = %q", r.Header.Get("Authorization"))
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"uid":"entry-uid"}`))
	})
	defer closeServer()
	uid, failure := client.Submit(sessionContext(), extensionWrite())
	if failure != nil {
		t.Fatalf("submit failed: %v", failure.Message)
	}
	if uid != types.UID("entry-uid") {
		t.Fatalf("uid = %q, want the executor's answer", uid)
	}
}

func TestClient__RejectsARequestWithoutAVerifiedSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("the client called the executor without a verified session")
	}))
	defer server.Close()
	client := &Client{
		URL: server.URL, CallerToken: "caller",
		Session: func(context.Context) (string, string, string, bool) { return "", "", "", false },
	}
	_, failure := client.Submit(context.Background(), extensionWrite())
	if failure == nil || failure.Code != controlplane.CodeUnauthenticated {
		t.Fatalf("failure = %+v, want the unauthenticated class", failure)
	}
}

// TestClient__TreatsAnAnswerLostAfterSendingAsUnknownSideEffects pins the
// executor answer contract: once the request was fully written, a lost
// response, an interrupted body or an unparsable payload may follow a
// committed write, so the client reports unknown side effects instead of
// claiming none (KOSD-C-104, NOTIFY-C-10).
func TestClient__TreatsAnAnswerLostAfterSendingAsUnknownSideEffects(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"response lost after the request was read": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("hijack the executor connection: %v", err)
				return
			}
			_ = conn.Close()
		},
		"body interrupted": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("hijack the executor connection: %v", err)
				return
			}
			_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\n{"))
			_ = conn.Close()
		},
		"unparsable answer": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("not json"))
		},
	}
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			client, closeServer := clientFor(t, handler)
			defer closeServer()
			_, failure := client.Submit(sessionContext(), extensionWrite())
			if failure == nil || failure.Code != controlplane.CodeExtensionWriteUnavailable ||
				!failure.Retryable || failure.SideEffects != controlplane.SideEffectsUnknown {
				t.Fatalf("failure = %+v, want the retryable unavailable code with unknown side effects", failure)
			}
		})
	}
}
