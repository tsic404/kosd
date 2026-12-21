package writeexec

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
)

// TestCallerVerifierFunc__ReturnsTheVerifiedCaller pins the adapter the
// production path uses: the function's answer is the caller identity, and its
// error is a verification failure.
// KOSD-TC-155.
func TestCallerVerifierFunc__ReturnsTheVerifiedCaller(t *testing.T) {
	verifier := CallerVerifierFunc(func(_ context.Context, token string) (string, error) {
		if token != "caller-token" {
			return "", errors.New("bad token")
		}
		return testCallerName, nil
	})
	username, err := verifier.VerifyCaller(context.Background(), "caller-token")
	if err != nil || username != testCallerName {
		t.Fatalf("verified caller = %q, %v, want %q", username, err, testCallerName)
	}
	if _, err := verifier.VerifyCaller(context.Background(), "other"); err == nil {
		t.Fatal("a wrong caller token was verified")
	}
}

// TestVerbOf__CarriesTheExecutorVocabulary pins KOSD-C-104's request verbs: the
// four writes keep their identity, and anything else is passed through rather
// than invented as a write.
// KOSD-TC-155.
func TestVerbOf__CarriesTheExecutorVocabulary(t *testing.T) {
	cases := map[controlplane.Verb]Verb{
		controlplane.VerbCreate:  VerbCreate,
		controlplane.VerbUpdate:  VerbUpdate,
		controlplane.VerbDelete:  VerbDelete,
		controlplane.VerbFailure: VerbFailure,
		controlplane.VerbApply:   Verb(controlplane.VerbApply),
	}
	for source, want := range cases {
		if got := verbOf(source); got != want {
			t.Fatalf("verbOf(%q) = %q, want %q", source, got, want)
		}
	}
}

// TestSubmitFailure__MapsTheClusterError pins the executor's answer classes:
// a stale version is a conflict, a denied grant is a permission failure, a
// rejected object is invalid, and an unknown failure is retryable.
// KOSD-TC-155.
func TestSubmitFailure__MapsTheClusterError(t *testing.T) {
	resource := schema.GroupResource{Group: testGroup, Resource: testResource}
	cases := []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{name: "conflict", err: apierrors.NewConflict(resource, "entry-one", errors.New("stale")),
			status: http.StatusConflict, code: "conflict"},
		{name: "forbidden", err: apierrors.NewForbidden(resource, "entry-one", errors.New("denied")),
			status: http.StatusForbidden, code: "permission_denied"},
		{name: "already exists", err: apierrors.NewAlreadyExists(resource, "entry-one"),
			status: http.StatusConflict, code: "conflict"},
		{name: "not found", err: apierrors.NewNotFound(resource, "entry-one"),
			status: http.StatusNotFound, code: "not_found"},
		{name: "invalid", err: apierrors.NewInvalid(schema.GroupKind{Group: testGroup, Kind: testKind}, "entry-one", nil),
			status: http.StatusUnprocessableEntity, code: "invalid_request"},
		{name: "unauthorized", err: apierrors.NewUnauthorized("expired service account token"),
			status: http.StatusServiceUnavailable, code: codeUnavailable},
		{name: "bad request", err: apierrors.NewBadRequest("malformed update"),
			status: http.StatusServiceUnavailable, code: codeUnavailable},
		{name: "api timeout", err: apierrors.NewTimeoutError("the API server timed out", 1),
			status: http.StatusServiceUnavailable, code: codeOutcomeUnknown},
		{name: "server timeout", err: apierrors.NewServerTimeout(resource, "update", 1),
			status: http.StatusServiceUnavailable, code: codeOutcomeUnknown},
		{name: "internal error", err: apierrors.NewInternalError(errors.New("storage failed")),
			status: http.StatusServiceUnavailable, code: codeOutcomeUnknown},
		{name: "context deadline", err: context.DeadlineExceeded,
			status: http.StatusServiceUnavailable, code: codeOutcomeUnknown},
		{name: "indeterminate transport", err: errors.New("connection reset after sending the request"),
			status: http.StatusServiceUnavailable, code: codeOutcomeUnknown},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			failure := submitFailure(testCase.err)
			if failure.status != testCase.status || failure.code != testCase.code {
				t.Fatalf("submitFailure = %d/%s, want %d/%s", failure.status, failure.code, testCase.status, testCase.code)
			}
			if failure.message == "" {
				t.Fatal("the refusal carries no message")
			}
		})
	}
}

// TestServerRefusesTheWrongCallerConfiguration__WithoutWriting pins KOSD-C-104's
// pre-acceptance refusals: no caller verifier is unavailable, and a request
// outside the write endpoint answers as absent or method-not-allowed, with no
// object written.
// KOSD-TC-155.
func TestServerRefusesTheWrongCallerConfiguration__WithoutWriting(t *testing.T) {
	server, client := testServer(t, desktopComponent())
	server.Caller = nil
	if status, _ := call(t, server, entryRequest()); status != http.StatusServiceUnavailable {
		t.Fatalf("missing caller verifier status = %d, want 503", status)
	}

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/other", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("wrong path status = %d, want 404", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, Path, nil))
	if recorder.Code != http.StatusMethodNotAllowed || recorder.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("wrong method = %d allow %q, want 405 POST", recorder.Code, recorder.Header().Get("Allow"))
	}
	if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), "entry-one", metav1.GetOptions{}); err == nil {
		t.Fatal("a refused request wrote the object")
	}
}

// TestSubmit__ReportsAnUnreadableSessionStoreAsUnavailable pins the store
// boundary: a session store error other than absence is a retryable
// unavailability, not a user refusal.
// KOSD-TC-155.
func TestSubmit__ReportsAnUnreadableSessionStoreAsUnavailable(t *testing.T) {
	server, _ := testServer(t, desktopComponent())
	server.Sessions = testSessions{err: errors.New("the session database is unreachable")}
	if status, _ := call(t, server, entryRequest()); status != http.StatusServiceUnavailable {
		t.Fatalf("unreadable session store status = %d, want 503", status)
	}
	server.Sessions = testSessions{err: identity.ErrNotFound}
	if status, _ := call(t, server, entryRequest()); status != http.StatusUnauthorized {
		t.Fatalf("missing session status = %d, want 401", status)
	}
}
