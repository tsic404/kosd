package writeexec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

const (
	testGroup      = "desktop.kos.tsic.top"
	testVersion    = "v1"
	testKind       = "DesktopEntry"
	testResource   = "desktopentries"
	testCallerName = "system:serviceaccount:kos-system:kos-control-plane"
	testToken      = "session-token"
)

var entryGVR = schema.GroupVersionResource{Group: testGroup, Version: testVersion, Resource: testResource}

// testSessions answers one stored session.
type testSessions struct {
	stored identity.StoredSession
	err    error
}

// Session implements Sessions.
func (s testSessions) Session(context.Context, string) (identity.StoredSession, error) {
	if s.err != nil {
		return identity.StoredSession{}, s.err
	}
	return s.stored, nil
}

// testVerifier admits one exact caller.
type testVerifier struct{ username string }

// VerifyCaller implements CallerVerifier.
func (c testVerifier) VerifyCaller(context.Context, string) (string, error) {
	if c.username == "" {
		return "", errors.New("not authenticated")
	}
	return c.username, nil
}

// testComponents answers one installed component.
type testComponents struct {
	component extension.InstalledComponent
	err       error
}

// Components implements the server's component source.
func (c testComponents) Components(context.Context) ([]extension.InstalledComponent, error) {
	if c.err != nil {
		return nil, c.err
	}
	return []extension.InstalledComponent{c.component}, nil
}

// desktopComponent is the dashboard-like component the cases write through.
func desktopComponent() extension.InstalledComponent {
	return extension.InstalledComponent{
		Name:   "kos-dashboard",
		UID:    "component-uid-1",
		Phase:  extension.PhaseReady,
		Digest: "sha256:abc",
		Loaded: extension.Loaded{
			Identifier: "kos-dashboard",
			Contributions: extension.Contributions{ObjectClasses: []extension.ObjectClass{{
				Group: testGroup, Kind: testKind, Resource: testResource,
				Versions: []string{testVersion}, Namespaced: true,
			}}},
			Permissions: []extension.Permission{{
				Contribution:  testKind,
				ObjectWriters: extension.RoleSet{write.RoleOwner},
			}},
		},
	}
}

// testServer builds the executor over a fake cluster and the one component.
func testServer(t *testing.T, component extension.InstalledComponent, objects ...runtime.Object) (*Server, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{entryGVR: "DesktopEntryList"}, objects...)
	server := &Server{
		Dynamic:       client,
		Sessions:      testSessions{stored: ownerSession()},
		Components:    testComponents{component: component}.Components,
		Caller:        testVerifier{username: testCallerName},
		CallerAccount: testCallerName,
		Namespaces:    []string{"kos-system"},
		Now:           func() time.Time { return time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC) },
	}
	return server, client
}

// ownerSession is a live Owner session.
func ownerSession() identity.StoredSession {
	return identity.StoredSession{
		Username:          "owner",
		Role:              write.RoleOwner,
		IdleExpiresAt:     time.Date(2026, 12, 6, 13, 0, 0, 0, time.UTC),
		AbsoluteExpiresAt: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
	}
}

// entryRequest is one sealed create of the desktop entry.
func entryRequest() Request {
	request := Request{
		Verb:         VerbCreate,
		SessionToken: testToken,
		Username:     "owner",
		Role:         string(write.RoleOwner),
		Extension:    "kos-dashboard",
		InstallUID:   "component-uid-1",
		Declaration:  "sha256:abc",
		Group:        testGroup,
		Version:      testVersion,
		Kind:         testKind,
		Resource:     testResource,
		Namespaced:   true,
		Namespace:    "kos-system",
		Name:         "entry-one",
		Object: map[string]any{
			"apiVersion": testGroup + "/" + testVersion,
			"kind":       testKind,
			"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system"},
			"spec":       map[string]any{"title": "Files"},
		},
	}
	request.Seal()
	return request
}

// call posts one request to the executor.
func call(t *testing.T, server *Server, request Request) (int, map[string]any) {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode the request: %v", err)
	}
	httpRequest := httptest.NewRequest(http.MethodPost, Path, bytes.NewReader(body))
	httpRequest.Header.Set("Authorization", "Bearer caller-token")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httpRequest)
	var answer map[string]any
	_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
	return recorder.Code, answer
}

// storedEntry reads one object back from the fake cluster.
func storedEntry(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	object, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return object
}

func TestServer__CreatesUpdatesAndDeletesTheObject(t *testing.T) {
	server, client := testServer(t, desktopComponent())
	if status, answer := call(t, server, entryRequest()); status != http.StatusOK {
		t.Fatalf("create status = %d (%v), want 200", status, answer)
	}
	created := storedEntry(t, client, "entry-one")
	version := created.GetResourceVersion()

	update := entryRequest()
	update.Verb = VerbUpdate
	update.ResourceVersion = version
	update.Object["spec"] = map[string]any{"title": "Files renamed"}
	update.Seal()
	if status, answer := call(t, server, update); status != http.StatusOK {
		t.Fatalf("update status = %d (%v), want 200", status, answer)
	}
	if title, _, _ := unstructured.NestedString(storedEntry(t, client, "entry-one").Object, "spec", "title"); title != "Files renamed" {
		t.Fatalf("stored title = %q, want the update", title)
	}

	remove := entryRequest()
	remove.Verb = VerbDelete
	remove.ResourceVersion = "1"
	remove.Object = nil
	remove.Seal()
	if status, answer := call(t, server, remove); status != http.StatusOK {
		t.Fatalf("delete status = %d (%v), want 200", status, answer)
	}
	if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), "entry-one", metav1.GetOptions{}); err == nil {
		t.Fatal("the deleted entry is still stored")
	}
}

func TestServer__RejectsARequestWhoseBindingDoesNotMatch(t *testing.T) {
	server, client := testServer(t, desktopComponent())
	request := entryRequest()
	request.Object["spec"] = map[string]any{"title": "tampered"}
	if status, _ := call(t, server, request); status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for a request whose binding was changed", status)
	}
	if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), "entry-one", metav1.GetOptions{}); err == nil {
		t.Fatal("a tampered request wrote the object")
	}
}

func TestServer__ReportsAForeignCallerAsUnavailable(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	server.Caller = testVerifier{username: "system:serviceaccount:kos-system:another-writer"}
	if status, _ := call(t, server, entryRequest()); status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 for a foreign caller identity", status)
	}
}

func TestServer__RejectsAMemberRelayingTheOwnerRole(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	session := ownerSession()
	session.Username = "member"
	session.Role = write.RoleMember
	server.Sessions = testSessions{stored: session}
	request := entryRequest()
	request.Username = "member"
	request.Role = string(write.RoleOwner)
	request.Seal()
	if status, _ := call(t, server, request); status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 when the control plane relays a role the session does not hold", status)
	}
}

func TestServer__RejectsANamespaceTheInstallationDidNotApprove(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	request := entryRequest()
	request.Namespace = "elsewhere"
	request.Object["metadata"] = map[string]any{"name": "entry-one", "namespace": "elsewhere"}
	request.Seal()
	if status, _ := call(t, server, request); status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for a namespace the installation did not approve", status)
	}
}

func TestServer__RejectsAnExpiredSession(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	session := ownerSession()
	session.IdleExpiresAt = time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
	server.Sessions = testSessions{stored: session}
	if status, _ := call(t, server, entryRequest()); status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for an expired session", status)
	}
}

func TestServer__RejectsADisabledComponent(t *testing.T) {
	component := desktopComponent()
	component.Phase = extension.PhaseDisabled
	server, _ := testServer(t, component)
	if status, _ := call(t, server, entryRequest()); status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for a disabled component", status)
	}
}

func TestServer__RejectsAnIncompatibleComponent(t *testing.T) {
	component := desktopComponent()
	component.Phase = extension.PhaseIncompatible
	server, _ := testServer(t, component)
	if status, _ := call(t, server, entryRequest()); status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for an incompatible component", status)
	}
}

func TestServer__RejectsAnExplicitlyEmptyWriterSet(t *testing.T) {
	component := desktopComponent()
	component.Loaded.Permissions = []extension.Permission{{
		Contribution:  testKind,
		ObjectWriters: extension.RoleSet{},
	}}
	server, _ := testServer(t, component)
	if status, _ := call(t, server, entryRequest()); status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for a class whose writer set is empty", status)
	}
}

// placeholderEntry is one accepted placeholder with a spec and a status.
func placeholderEntry() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": testGroup + "/" + testVersion,
		"kind":       testKind,
		"metadata": map[string]any{
			"name": "accepted-entry", "namespace": "kos-system",
			"labels":          map[string]any{controlplane.PlaceholderLabel: "true"},
			"resourceVersion": "4",
		},
		"spec":   map[string]any{"title": "accepted"},
		"status": map[string]any{"state": "pending"},
	}}
}

func TestServer__RecordsTheFailureOnThePlaceholderOnly(t *testing.T) {
	server, client := testServer(t, desktopComponent(), placeholderEntry())
	request := entryRequest()
	request.Verb = VerbFailure
	request.Name = "accepted-entry"
	request.Placeholder = "accepted-entry"
	request.Failure = controlplane.CodeReferenceRefused
	request.Object = nil
	request.Seal()
	if status, answer := call(t, server, request); status != http.StatusOK {
		t.Fatalf("failure status = %d (%v), want 200", status, answer)
	}
	recorded := storedEntry(t, client, "accepted-entry")
	if recorded.GetAnnotations()[controlplane.WriteFailureAnnotation] != controlplane.CodeReferenceRefused {
		t.Fatalf("annotations = %v, want the failure reason on the placeholder", recorded.GetAnnotations())
	}
	if title, _, _ := unstructured.NestedString(recorded.Object, "spec", "title"); title != "accepted" {
		t.Fatalf("spec changed to %q, want the accepted placeholder content untouched", title)
	}
	if state, _, _ := unstructured.NestedString(recorded.Object, "status", "state"); state != "pending" {
		t.Fatalf("status changed to %q, want the executor not to write status", state)
	}
}

func TestServer__RejectsAnObjectThatDoesNotMatchTheBoundTarget(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	request := entryRequest()
	request.Object["metadata"] = map[string]any{"name": "another-entry", "namespace": "kos-system"}
	request.Seal()
	if status, _ := call(t, server, request); status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422 when the object names another target", status)
	}
}

func TestServer__RejectsAWriteThatSetsTheFailureAnnotation(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	request := entryRequest()
	request.Object["metadata"] = map[string]any{
		"name": "entry-one", "namespace": "kos-system",
		"annotations": map[string]any{controlplane.WriteFailureAnnotation: controlplane.CodeReferenceRefused},
	}
	request.Seal()
	if status, _ := call(t, server, request); status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422 for a user-supplied failure annotation", status)
	}
}
