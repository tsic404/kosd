package writeexec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/write"
)

// send posts one request body with the given Authorization header.
func send(t *testing.T, server *Server, body []byte, authorization string) (int, map[string]any) {
	t.Helper()
	httpRequest := httptest.NewRequest(http.MethodPost, Path, bytes.NewReader(body))
	if authorization != "" {
		httpRequest.Header.Set("Authorization", authorization)
	}
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httpRequest)
	var answer map[string]any
	_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
	return recorder.Code, answer
}

// encodeRequest marshals one sealed request.
func encodeRequest(t *testing.T, request Request) []byte {
	t.Helper()
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode the request: %v", err)
	}
	return body
}

// TestServer__RefusesEveryMalformedOrUnboundRequest pins KOSD-C-104's request
// contract: the executor answers the shape, session, account, declaration and
// class refusals before it writes anything.
func TestServer__RefusesEveryMalformedOrUnboundRequest(t *testing.T) {
	session := ownerSession()
	cases := []struct {
		name       string
		tuneServer func(*Server)
		tune       func(*Request)
		authorized bool
		body       []byte
		want       int
	}{
		{name: "missing caller credential", want: http.StatusUnauthorized},
		{name: "unverifiable caller", tuneServer: func(s *Server) { s.Caller = testVerifier{} }, want: http.StatusUnauthorized},
		{name: "malformed body", body: []byte("{"), want: http.StatusUnprocessableEntity},
		{
			name: "object namespace mismatch", want: http.StatusUnprocessableEntity,
			tune: func(r *Request) {
				r.Object["metadata"] = map[string]any{"name": "entry-one", "namespace": "elsewhere"}
			},
		},
		{
			name: "cluster object names a namespace", want: http.StatusUnprocessableEntity,
			tune: func(r *Request) {
				r.Namespaced = false
			},
		},
		{
			name: "create without an object", want: http.StatusUnprocessableEntity,
			tune: func(r *Request) { r.Object = nil },
		},
		{
			name: "delete without a version", want: http.StatusUnprocessableEntity,
			tune: func(r *Request) { r.Verb = VerbDelete; r.Object = nil },
		},
		{
			name: "failure without a reason", want: http.StatusUnprocessableEntity,
			tune: func(r *Request) { r.Verb = VerbFailure; r.Object = nil },
		},
		{
			name: "unknown verb", want: http.StatusUnprocessableEntity,
			tune: func(r *Request) { r.Verb = Verb("bogus") },
		},
		{
			name: "missing session", want: http.StatusUnauthorized,
			tune: func(r *Request) { r.SessionToken = "" },
		},
		{
			name: "disabled account", want: http.StatusForbidden,
			tuneServer: func(s *Server) {
				disabled := session
				disabled.Disabled = true
				s.Sessions = testSessions{stored: disabled}
			},
		},
		{
			name: "username mismatch", want: http.StatusForbidden,
			tune: func(r *Request) { r.Username = "someone-else" },
		},
		{
			name: "unreadable declarations", want: http.StatusServiceUnavailable,
			tuneServer: func(s *Server) {
				s.Components = func(context.Context) ([]extension.InstalledComponent, error) {
					return nil, errors.New("the API server is unreachable")
				}
			},
		},
		{
			name: "unknown install", want: http.StatusForbidden,
			tune: func(r *Request) { r.InstallUID = "component-uid-2" },
		},
		{
			name: "declaration mismatch", want: http.StatusForbidden,
			tune: func(r *Request) { r.Declaration = "sha256:def" },
		},
		{
			name: "undeclared class", want: http.StatusForbidden,
			tune: func(r *Request) { r.Kind = "OtherEntry" },
		},
		{
			name: "class mismatch", want: http.StatusForbidden,
			tune: func(r *Request) { r.Resource = "otherentries" },
		},
		{
			name: "unserved version", want: http.StatusForbidden,
			tune: func(r *Request) { r.Version = "v2" },
		},
		{
			name: "unapproved empty namespace", want: http.StatusForbidden,
			tune: func(r *Request) {
				r.Namespace = ""
				r.Object["metadata"] = map[string]any{"name": "entry-one"}
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			server, client := testServer(t, desktopComponent())
			if test.tuneServer != nil {
				test.tuneServer(server)
			}
			body := test.body
			if body == nil {
				request := entryRequest()
				if test.tune != nil {
					test.tune(&request)
				}
				body = encodeRequest(t, request)
			}
			authorization := ""
			if test.name != "missing caller credential" {
				authorization = "Bearer caller-token"
			}
			status, answer := send(t, server, body, authorization)
			if status != test.want {
				t.Fatalf("status = %d (%v), want %d", status, answer, test.want)
			}
			if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), "entry-one", metav1.GetOptions{}); err == nil {
				t.Fatal("a refused request wrote the object")
			}
		})
	}
}

// TestServer__RefusesAClusterScopedRequestThatNamesANamespace pins KOSD-C-104's
// scope rule and the executor's resource resolution: a cluster-scoped class
// accepts a request with no namespace and writes the cluster object, while one
// carrying a namespace is refused.
func TestServer__RefusesAClusterScopedRequestThatNamesANamespace(t *testing.T) {
	component := desktopComponent()
	component.Loaded.Contributions.ObjectClasses[0].Namespaced = false
	server, _ := testServer(t, component)

	named := entryRequest()
	named.Namespaced = false
	named.Namespace = "kos-system"
	named.Object["metadata"] = map[string]any{"name": "entry-one"}
	if status, answer := send(t, server, encodeRequest(t, named), "Bearer caller-token"); status != http.StatusForbidden {
		t.Fatalf("cluster-scoped request naming a namespace = %d (%v), want 403", status, answer)
	}

	request := entryRequest()
	request.Namespaced = false
	request.Namespace = ""
	request.Object["metadata"] = map[string]any{"name": "entry-one"}
	request.Seal()
	if status, answer := send(t, server, encodeRequest(t, request), "Bearer caller-token"); status != http.StatusOK {
		t.Fatalf("cluster-scoped write = %d (%v), want 200", status, answer)
	}
}

// TestServer__MapsClusterWriteFailuresToRefusals pins KOSD-C-104's failure
// answers: a conflicting create, a refused update, an unreadable delete and a
// refused placeholder patch each keep their own class for the caller.
func TestServer__MapsClusterWriteFailuresToRefusals(t *testing.T) {
	createServer, createClient := testServer(t, desktopComponent())
	createClient.PrependReactor("create", testResource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Group: testGroup, Resource: testResource}, "entry-one")
	})
	if status, answer := call(t, createServer, entryRequest()); status != http.StatusConflict {
		t.Fatalf("conflicting create = %d (%v), want 409", status, answer)
	}

	updateServer, updateClient := testServer(t, desktopComponent(), entryObject("entry-one"))
	updateClient.PrependReactor("update", testResource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: testGroup, Resource: testResource}, "entry-one", errors.New("no write"))
	})
	update := entryRequest()
	update.Verb = VerbUpdate
	update.ResourceVersion = "1"
	update.Seal()
	if status, answer := call(t, updateServer, update); status != http.StatusForbidden {
		t.Fatalf("refused update = %d (%v), want 403", status, answer)
	}

	deleteServer, deleteClient := testServer(t, desktopComponent())
	deleteClient.PrependReactor("delete", testResource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	remove := entryRequest()
	remove.Verb = VerbDelete
	remove.ResourceVersion = "1"
	remove.Object = nil
	remove.Seal()
	if status, answer := call(t, deleteServer, remove); status != http.StatusServiceUnavailable {
		t.Fatalf("unreadable delete = %d (%v), want 503", status, answer)
	}

	patchServer, patchClient := testServer(t, desktopComponent(), placeholderEntry())
	patchClient.PrependReactor("patch", testResource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: testGroup, Resource: testResource}, "accepted-entry", errors.New("no patch"))
	})
	failure := entryRequest()
	failure.Verb = VerbFailure
	failure.Name = "accepted-entry"
	failure.Placeholder = "accepted-entry"
	failure.Failure = controlplane.CodeReferenceRefused
	failure.Object = nil
	failure.Seal()
	if status, answer := call(t, patchServer, failure); status != http.StatusForbidden {
		t.Fatalf("refused placeholder patch = %d (%v), want 403", status, answer)
	}
}

// entryObject is one stored desktop entry.
func entryObject(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": testGroup + "/" + testVersion,
		"kind":       testKind,
		"metadata":   map[string]any{"name": name, "namespace": "kos-system"},
		"spec":       map[string]any{"title": "Files"},
	}}
}

// TestServerSubmit__RefusesAnUnknownVerb pins the executor's last boundary: a
// verb that reached submit without decoding is refused instead of silently
// completing.
func TestServerSubmit__RefusesAnUnknownVerb(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	_, failure := server.submit(context.Background(), Request{Verb: Verb("bogus")})
	if failure == nil || failure.status != http.StatusUnprocessableEntity {
		t.Fatalf("failure = %+v, want the invalid-request refusal", failure)
	}
}

// TestClient__RefusesAnUnconfiguredOrUnverifiableCaller pins KOSD-C-103: a
// client without a URL, without a session source or without a verified session
// never reaches the executor.
func TestClient__RefusesAnUnconfiguredOrUnverifiableCaller(t *testing.T) {
	var unset *Client
	if _, failure := unset.Submit(context.Background(), extensionWrite()); failure == nil || !failure.Retryable {
		t.Fatal("a nil client submitted")
	}
	if _, failure := (&Client{}).Submit(context.Background(), extensionWrite()); failure == nil || !failure.Retryable {
		t.Fatal("a client without a URL submitted")
	}
	if _, failure := (&Client{URL: "https://executor.test"}).Submit(context.Background(), extensionWrite()); failure == nil || !failure.Retryable {
		t.Fatal("a client without a session source submitted")
	}
}

// TestClient__ReportsAnUnreadableCallerCredentialFile pins the rotating caller
// token: a token file that cannot be read and one that is empty are retryable
// failures, not requests sent without a caller.
func TestClient__ReportsAnUnreadableCallerCredentialFile(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("the client called the executor without a caller credential")
	}))
	defer server.Close()
	base := func() *Client {
		return &Client{
			URL: server.URL,
			Session: func(context.Context) (string, string, string, bool) {
				return "owner", string(write.RoleOwner), "session-token", true
			},
		}
	}

	missing := base()
	missing.CallerTokenFile = filepath.Join(t.TempDir(), "absent-token")
	if _, failure := missing.Submit(context.Background(), extensionWrite()); failure == nil || !failure.Retryable {
		t.Fatalf("missing token file = %+v, want the retryable unavailable class", failure)
	}

	empty := base()
	empty.CallerTokenFile = filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(empty.CallerTokenFile, []byte("  \n"), 0o600); err != nil {
		t.Fatalf("write the token file: %v", err)
	}
	if _, failure := empty.Submit(context.Background(), extensionWrite()); failure == nil || !failure.Retryable {
		t.Fatalf("empty token file = %+v, want the retryable unavailable class", failure)
	}
}

// TestClient__ReportsAnUnencodableOrUnbuildableRequest pins the client's own
// failures: a write whose object cannot be encoded and a URL that cannot form a
// request are this side's internal failures.
func TestClient__ReportsAnUnencodableOrUnbuildableRequest(t *testing.T) {
	unencodable := extensionWrite()
	unencodable.Object = map[string]any{"bad": make(chan int)}
	client := &Client{
		URL: "https://executor.test",
		Session: func(context.Context) (string, string, string, bool) {
			return "owner", string(write.RoleOwner), "session-token", true
		},
	}
	if _, failure := client.Submit(context.Background(), unencodable); failure == nil ||
		failure.Code != controlplane.CodeInternal {
		t.Fatalf("unencodable write = %+v, want the internal failure", failure)
	}

	unbuildable := &Client{
		URL: "://invalid",
		Session: func(context.Context) (string, string, string, bool) {
			return "owner", string(write.RoleOwner), "session-token", true
		},
	}
	if _, failure := unbuildable.Submit(context.Background(), extensionWrite()); failure == nil ||
		failure.Code != controlplane.CodeInternal {
		t.Fatalf("unbuildable request = %+v, want the internal failure", failure)
	}
}

// TestClient__MapsEveryExecutorAnswer pins KOSD-C-104's answer mapping: a
// transport failure, an unparsable payload, a conflict and an unexpected status
// each keep their own class for the caller.
func TestClient__MapsEveryExecutorAnswer(t *testing.T) {
	cases := map[string]struct {
		status      int
		body        string
		want        string
		sideEffects controlplane.SideEffects
	}{
		"unparsable answer": {
			status: http.StatusOK, body: "not json",
			want: controlplane.CodeExtensionWriteUnavailable, sideEffects: controlplane.SideEffectsUnknown,
		},
		"conflict": {
			status: http.StatusConflict, body: `{"error":{"message":"changed"}}`,
			want: controlplane.CodeConflict, sideEffects: controlplane.SideEffectsNone,
		},
		"unavailable": {
			status: http.StatusServiceUnavailable, body: `{"error":{"code":"unavailable"}}`,
			want: controlplane.CodeExtensionWriteUnavailable, sideEffects: controlplane.SideEffectsNone,
		},
		"outcome unknown": {
			status: http.StatusServiceUnavailable, body: `{"error":{"code":"outcome_unknown","message":"timed out"}}`,
			want: controlplane.CodeExtensionWriteUnavailable, sideEffects: controlplane.SideEffectsUnknown,
		},
		"unclassified unavailable": {
			status: http.StatusServiceUnavailable, body: `{}`,
			want: controlplane.CodeExtensionWriteUnavailable, sideEffects: controlplane.SideEffectsUnknown,
		},
		"unexpected status": {
			status: http.StatusBadGateway, body: `{}`,
			want: controlplane.CodeWriteFailed, sideEffects: controlplane.SideEffectsNone,
		},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			client, closeServer := clientFor(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			})
			defer closeServer()
			if _, failure := client.Submit(context.Background(), extensionWrite()); failure == nil ||
				failure.Code != test.want || failure.SideEffects != test.sideEffects {
				t.Fatalf("failure = %+v, want code %s with side effects %q", failure, test.want, test.sideEffects)
			}
		})
	}

	unreachable, closeServer := clientFor(t, func(http.ResponseWriter, *http.Request) {})
	closeServer()
	if _, failure := unreachable.Submit(context.Background(), extensionWrite()); failure == nil ||
		!failure.Retryable || failure.SideEffects != controlplane.SideEffectsNone {
		t.Fatalf("unreachable executor = %+v, want the retryable unavailable class without side effects", failure)
	}
}

// TestDigest__IsEmptyWhenTheRequestCannotBeEncoded pins KOSD-C-104's seal: a
// request carrying an unencodable object has no binding, so the executor
// refuses it instead of accepting an unsealed write.
func TestDigest__IsEmptyWhenTheRequestCannotBeEncoded(t *testing.T) {
	request := Request{Verb: VerbCreate, Object: map[string]any{"bad": make(chan int)}}
	if digest := request.Digest(); digest != "" {
		t.Fatalf("digest = %q, want an empty seal", digest)
	}
	if text := firstNonEmpty("", ""); text != "" {
		t.Fatalf("firstNonEmpty = %q, want empty", text)
	}
}
