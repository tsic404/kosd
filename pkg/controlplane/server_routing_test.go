package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/pkg/degrade"
)

// routingDegradation serves one fixed process-wide degradation state.
type routingDegradation struct{ state degrade.State }

// State implements degrade.StateSource.
func (d routingDegradation) State() degrade.State { return d.state }

// routingServer builds the API surface, completable by the case.
func routingServer(t *testing.T, tune func(*Config)) *Server {
	t.Helper()
	config := Config{
		Dynamic: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		Source:  &fakeSource{},
		Now:     time.Now,
	}
	if tune != nil {
		tune(&config)
	}
	server, err := New(config)
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

// routingCall serves one request through the API handler.
func routingCall(t *testing.T, server *Server, method, target string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	var request *http.Request
	if body == nil {
		request = httptest.NewRequest(method, target, nil)
	} else {
		request = httptest.NewRequest(method, target, bytes.NewReader(body))
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// routingFailure decodes the failure envelope of one response.
func routingFailure(t *testing.T, recorder *httptest.ResponseRecorder) *Error {
	t.Helper()
	envelope := struct {
		Error *Error `json:"error"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode the failure envelope %q: %v", recorder.Body, err)
	}
	if envelope.Error == nil {
		t.Fatalf("the response carries no error envelope: %s", recorder.Body)
	}
	return envelope.Error
}

// TestUnknownRoute__answers_the_unified_error_envelope covers KOSD-TC-29 and
// C-12: a path the API does not serve still answers with the contract's failure
// fields instead of the mux's plain text.
func TestUnknownRoute__answers_the_unified_error_envelope(t *testing.T) {
	server := routingServer(t, nil)
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/nowhere", nil)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusNotFound, recorder.Body)
	}
	if contentType := recorder.Header().Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("content type = %q, want application/json", contentType)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeNotFound || failure.Stage != StageValidate {
		t.Fatalf("failure = %+v, want a validation not_found", failure)
	}
	if failure.Retryable || !failure.RequiresUserAction {
		t.Fatalf("failure flags = retryable %v, requires action %v", failure.Retryable, failure.RequiresUserAction)
	}
	if failure.SideEffects != SideEffectsNone {
		t.Fatalf("side effects = %q, want none", failure.SideEffects)
	}
}

// TestUnservedKind__answers_capability_missing_with_the_named_identity covers
// KOSD-TC-29 and C-12/C-19: a class no active extension declares is a missing
// capability, and the envelope still names the object the request asked about.
func TestUnservedKind__answers_capability_missing_with_the_named_identity(t *testing.T) {
	server := routingServer(t, nil)
	recorder := routingCall(t, server, http.MethodGet,
		"/api/v1/resources/Widget?apiVersion=example.test/v1&namespace=default", nil)
	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusUnprocessableEntity, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeCapabilityMissing || failure.Stage != StageCapability {
		t.Fatalf("failure = %+v, want a capability failure", failure)
	}
	if failure.Object == nil || failure.Object.Kind != "Widget" || failure.Object.Namespace != "default" {
		t.Fatalf("failure object = %+v, want the Widget identity", failure.Object)
	}
}

// TestReadWithoutNamespace__is_refused_as_an_invalid_field covers C-12: a
// single read names one object, so the namespace parameter is part of its
// identity and is never defaulted here.
func TestReadWithoutNamespace__is_refused_as_an_invalid_field(t *testing.T) {
	server := routingServer(t, nil)
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/resources/Application/one", nil)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInvalidField || failure.Stage != StageValidate {
		t.Fatalf("failure = %+v, want an invalid_field failure", failure)
	}
}

// TestListWithAnInvalidSelector__is_refused_as_an_invalid_field covers C-12's
// query validation, which runs before any read.
func TestListWithAnInvalidSelector__is_refused_as_an_invalid_field(t *testing.T) {
	server := routingServer(t, nil)
	recorder := routingCall(t, server, http.MethodGet,
		"/api/v1/resources/SystemComponent?labelSelector=bad%20selector!", nil)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestTargetAppFilterOffTheEndpointClass__is_refused covers C-45: the reverse
// lookup is an endpoint property, so a list of another class cannot carry it.
func TestTargetAppFilterOffTheEndpointClass__is_refused(t *testing.T) {
	server := routingServer(t, nil)
	recorder := routingCall(t, server, http.MethodGet,
		"/api/v1/resources/SystemComponent?targetApp=web", nil)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestReadOnlyCluster__refuses_writes_and_keeps_serving_reads covers C-56: a
// cluster that lost its write quorum answers every write with the read-only
// failure while the read surface still works.
func TestReadOnlyCluster__refuses_writes_and_keeps_serving_reads(t *testing.T) {
	server := routingServer(t, func(config *Config) {
		config.Degradation = routingDegradation{state: degrade.State{
			IsReadOnly: true,
			Notice:     &degrade.Notice{Reason: "etcd has no quorum"},
		}}
		config.Source = &fakeSource{objects: []ObservedObject{observe(
			object("SystemComponent", "", "alpha", nil, nil))}}
	})

	write := routingCall(t, server, http.MethodPost, "/api/v1/resources/SystemComponent", []byte(`{}`))
	if write.Code != http.StatusServiceUnavailable {
		t.Fatalf("write status = %d, want %d; body %s", write.Code, http.StatusServiceUnavailable, write.Body)
	}
	failure := routingFailure(t, write)
	if failure.Code != CodeReadOnly || failure.Stage != StageApply {
		t.Fatalf("failure = %+v, want a read_only failure", failure)
	}
	if failure.RetryAfterSeconds != 30 || !failure.Retryable {
		t.Fatalf("read-only retry = %d/%v, want 30 seconds and retryable", failure.RetryAfterSeconds, failure.Retryable)
	}
	if failure.Message != "集群处于只读状态，写操作被拒绝：etcd has no quorum" {
		t.Fatalf("message = %q, want the notice reason", failure.Message)
	}

	read := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent", nil)
	if read.Code != http.StatusOK {
		t.Fatalf("read status = %d, want %d; body %s", read.Code, http.StatusOK, read.Body)
	}
}

// TestListRoute__drops_placeholders_and_resumes_from_the_continue_token covers
// C-12/C-13: a page carries its observation time, a staging placeholder is not
// an object, and the cursor resumes behind the last item of the same query.
func TestListRoute__drops_placeholders_and_resumes_from_the_continue_token(t *testing.T) {
	server := routingServer(t, func(config *Config) {
		config.Source = &fakeSource{objects: []ObservedObject{
			observe(object("SystemComponent", "", "beta", nil, nil)),
			observe(object("SystemComponent", "", "alpha", nil, nil)),
			observe(object("SystemComponent", "", "ghost",
				map[string]any{PlaceholderLabel: "staged-1"}, nil)),
		}}
	})

	type page struct {
		Items []struct {
			Ref        ObjectRef      `json:"ref"`
			ObservedAt time.Time      `json:"observedAt"`
			Object     map[string]any `json:"object"`
		} `json:"items"`
		Continue string `json:"continue"`
	}
	decode := func(recorder *httptest.ResponseRecorder) page {
		t.Helper()
		decoded := page{}
		if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("decode the page %q: %v", recorder.Body, err)
		}
		return decoded
	}

	first := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent?limit=1", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("first page status = %d; body %s", first.Code, first.Body)
	}
	firstPage := decode(first)
	if len(firstPage.Items) != 1 || firstPage.Items[0].Ref.Name != "alpha" {
		t.Fatalf("first page = %+v, want alpha only", firstPage.Items)
	}
	if firstPage.Items[0].ObservedAt.IsZero() {
		t.Fatal("the projection carries no observation time")
	}
	if firstPage.Continue == "" {
		t.Fatal("a truncated page carries no continue token")
	}

	second := routingCall(t, server, http.MethodGet,
		"/api/v1/resources/SystemComponent?limit=1&continue="+firstPage.Continue, nil)
	if second.Code != http.StatusOK {
		t.Fatalf("second page status = %d; body %s", second.Code, second.Body)
	}
	secondPage := decode(second)
	if len(secondPage.Items) != 1 || secondPage.Items[0].Ref.Name != "beta" {
		t.Fatalf("second page = %+v, want beta only", secondPage.Items)
	}
	if secondPage.Continue != "" {
		t.Fatalf("the last page still carries a continue token: %q", secondPage.Continue)
	}

	replayed := routingCall(t, server, http.MethodGet,
		"/api/v1/resources/Application?namespace=default&limit=1&continue="+firstPage.Continue, nil)
	if replayed.Code != http.StatusBadRequest {
		t.Fatalf("replayed token status = %d, want %d; body %s", replayed.Code, http.StatusBadRequest, replayed.Body)
	}
	if failure := routingFailure(t, replayed); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestGetRoute__returns_the_observed_projection covers C-13: a single read
// answers with the object and the observation time, and a missing or staging
// object answers as absent.
func TestGetRoute__returns_the_observed_projection(t *testing.T) {
	server := routingServer(t, func(config *Config) {
		config.Source = &fakeSource{objects: []ObservedObject{
			observe(object("SystemComponent", "", "alpha", nil, nil)),
			observe(object("SystemComponent", "", "ghost",
				map[string]any{PlaceholderLabel: "staged-1"}, nil)),
		}}
	})

	found := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent/alpha", nil)
	if found.Code != http.StatusOK {
		t.Fatalf("status = %d; body %s", found.Code, found.Body)
	}
	projection := struct {
		Ref        ObjectRef      `json:"ref"`
		ObservedAt time.Time      `json:"observedAt"`
		Object     map[string]any `json:"object"`
	}{}
	if err := json.Unmarshal(found.Body.Bytes(), &projection); err != nil {
		t.Fatalf("decode the projection: %v", err)
	}
	if projection.Ref.Kind != "SystemComponent" || projection.Ref.Name != "alpha" {
		t.Fatalf("ref = %+v, want SystemComponent/alpha", projection.Ref)
	}
	if projection.ObservedAt.IsZero() {
		t.Fatal("the projection carries no observation time")
	}
	if name := nestedText(projection.Object, "metadata", "name"); name != "alpha" {
		t.Fatalf("projected object name = %q, want alpha", name)
	}

	placeholder := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent/ghost", nil)
	if placeholder.Code != http.StatusNotFound {
		t.Fatalf("placeholder status = %d, want %d; body %s", placeholder.Code, http.StatusNotFound, placeholder.Body)
	}
	if failure := routingFailure(t, placeholder); failure.Code != CodeNotFound {
		t.Fatalf("failure = %+v, want not_found", failure)
	}

	missing := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent/absent", nil)
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d, want %d; body %s", missing.Code, http.StatusNotFound, missing.Body)
	}
	failure := routingFailure(t, missing)
	if failure.Code != CodeNotFound || failure.Object == nil || failure.Object.Name != "absent" {
		t.Fatalf("failure = %+v, want a not_found naming the absent object", failure)
	}
}

// TestErrorStatus__maps_every_stable_code_to_its_contract_status covers C-12:
// the HTTP status follows the code, so a client branches on one stable value.
func TestErrorStatus__maps_every_stable_code_to_its_contract_status(t *testing.T) {
	cases := map[string]int{
		CodeInvalidRequest:                        http.StatusBadRequest,
		CodeInvalidField:                          http.StatusBadRequest,
		CodeMetadataAnnotationReserved:            http.StatusBadRequest,
		CodeUnauthenticated:                       http.StatusUnauthorized,
		CodeLoginFailed:                           http.StatusUnauthorized,
		CodeTerminalUnauthenticated:               http.StatusUnauthorized,
		CodeNotFound:                              http.StatusNotFound,
		CodePermissionDenied:                      http.StatusForbidden,
		CodePasswordChangeRequired:                http.StatusForbidden,
		CodeBootstrapClosed:                       http.StatusForbidden,
		CodeTerminalForbidden:                     http.StatusForbidden,
		CodeTerminalTargetUnavailable:             http.StatusForbidden,
		CodeAccountLocked:                         http.StatusLocked,
		CodeTerminalSessionLimit:                  http.StatusTooManyRequests,
		CodePageReadOnly:                          http.StatusMethodNotAllowed,
		CodeCapabilityMissing:                     http.StatusUnprocessableEntity,
		CodeObjectExists:                          http.StatusConflict,
		CodeConflict:                              http.StatusConflict,
		CodeReferenceRefused:                      http.StatusConflict,
		CodeAccountExists:                         http.StatusConflict,
		CodeLastOwner:                             http.StatusConflict,
		CodeAccountHasObjects:                     http.StatusConflict,
		CodeTerminalTargetEnded:                   http.StatusConflict,
		CodeWriteFailed:                           http.StatusBadGateway,
		CodeClusterUnavailable:                    http.StatusBadGateway,
		CodeClusterCredentialsInvalid:             http.StatusBadGateway,
		CodeDatabaseUnavailable:                   http.StatusServiceUnavailable,
		CodeServiceUnavailable:                    http.StatusServiceUnavailable,
		CodeReferenceGateUnavailable:              http.StatusServiceUnavailable,
		CodeOwnershipCheckFailed:                  http.StatusServiceUnavailable,
		CodeReadOnly:                              http.StatusServiceUnavailable,
		CodeStorageFull:                           http.StatusServiceUnavailable,
		CodeTerminalNodeUnreachable:               http.StatusServiceUnavailable,
		CodeTerminalExecutorUnavailable:           http.StatusServiceUnavailable,
		CodeTerminalCredentialBoundaryUnavailable: http.StatusServiceUnavailable,
		CodeTerminalAuditUnavailable:              http.StatusServiceUnavailable,
		CodeTerminalTargetSourceUnavailable:       http.StatusServiceUnavailable,
		CodeExtensionWriteUnavailable:             http.StatusServiceUnavailable,
		CodeCredentialRevisionProjectionFailed:    http.StatusServiceUnavailable,
		CodeInternal:                              http.StatusInternalServerError,
		"an_unknown_code":                         http.StatusInternalServerError,
	}
	for code, want := range cases {
		if got := (&Error{Code: code}).status(); got != want {
			t.Errorf("status of %q = %d, want %d", code, got, want)
		}
	}
}

// TestWithIdentity__fills_only_the_missing_reference_parts covers C-12: the
// failure envelope keeps the identity the request named without overwriting a
// part the failure already carried.
func TestWithIdentity__fills_only_the_missing_reference_parts(t *testing.T) {
	ref := ObjectRef{Group: "kos.tsic.top", Kind: "Application", Namespace: "stored", Name: "kept"}
	failure := invalidField("bad").about(ref)
	completed := withIdentity(failure, "requested", "ignored")
	if completed.Object.Namespace != "stored" || completed.Object.Name != "kept" {
		t.Fatalf("identity = %+v, want the stored parts kept", completed.Object)
	}

	partial := withIdentity(invalidField("bad").about(ObjectRef{Kind: "Application"}), "default", "web")
	if partial.Object.Namespace != "default" || partial.Object.Name != "web" {
		t.Fatalf("identity = %+v, want the request parts filled", partial.Object)
	}

	if withIdentity(nil, "default", "web") != nil {
		t.Fatal("a nil failure was rewritten")
	}
}

// seamAnswer is an authorizer with one fixed answer.
type seamAnswer struct{ err error }

// Decide implements Authorizer.
func (s seamAnswer) Decide(context.Context, Request) (Grant, error) {
	return Grant{Extension: "example.test"}, s.err
}

// routingProtection is one fixed degradation-protection measurement.
type routingProtection struct{ status degrade.ProtectionStatus }

// Status implements Protection.
func (p routingProtection) Status() degrade.ProtectionStatus { return p.status }

// TestJudge__maps_each_seam_answer_to_the_contract_code covers C-12/C-59: the
// seam's hidden, unavailable and refused answers leave through distinct stable
// codes instead of one generic failure.
func TestJudge__maps_each_seam_answer_to_the_contract_code(t *testing.T) {
	ref := kernelRef("Application", "default", "web")
	cases := []struct {
		name      string
		err       error
		code      string
		status    int
		retryable bool
		hide      bool
	}{
		{name: "allowed"},
		{name: "hidden", err: ErrHidden, code: CodeNotFound, status: http.StatusNotFound, hide: true},
		{name: "unavailable", err: ErrUnavailable, code: CodeServiceUnavailable,
			status: http.StatusServiceUnavailable, retryable: true},
		{name: "refused", err: errors.New("no"), code: CodePermissionDenied, status: http.StatusForbidden},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			server := &Server{authorizer: seamAnswer{err: testCase.err}, log: slog.New(slog.DiscardHandler)}
			_, failure := server.judge(context.Background(), Request{Verb: VerbRead, Ref: ref})
			if testCase.code == "" {
				if failure != nil {
					t.Fatalf("failure = %+v, want the request allowed", failure)
				}
				return
			}
			if failure == nil || failure.Code != testCase.code {
				t.Fatalf("failure = %+v, want %s", failure, testCase.code)
			}
			if got := failure.status(); got != testCase.status {
				t.Fatalf("status = %d, want %d", got, testCase.status)
			}
			if failure.Retryable != testCase.retryable {
				t.Fatalf("retryable = %v, want %v", failure.Retryable, testCase.retryable)
			}
			if testCase.hide && (failure.Object == nil || failure.Message != "对象 "+ref.String()+" 不存在") {
				t.Fatalf("failure = %+v, want the hidden object answered as absent", failure)
			}
		})
	}
}

// TestVisibleWithVerb__answers_each_seam_failure covers C-59/KOSD-C-86: only
// the hidden answer filters an object; a seam that cannot answer fails the read.
func TestVisibleWithVerb__answers_each_seam_failure(t *testing.T) {
	ref := kernelRef("Application", "default", "web")
	object := map[string]any{"metadata": map[string]any{"name": "web", "namespace": "default"}}

	hidden := &Server{authorizer: seamAnswer{err: ErrHidden}, log: slog.New(slog.DiscardHandler)}
	if visible, failure := hidden.visible(context.Background(), ref, object); failure != nil || visible {
		t.Fatalf("hidden = visible %v failure %+v, want the object filtered", visible, failure)
	}

	unavailable := &Server{authorizer: seamAnswer{err: ErrUnavailable}, log: slog.New(slog.DiscardHandler)}
	if visible, failure := unavailable.visible(context.Background(), ref, object); visible || failure == nil ||
		failure.Code != CodeServiceUnavailable || !failure.Retryable {
		t.Fatalf("unavailable = visible %v failure %+v, want a retryable service_unavailable", visible, failure)
	}

	refused := &Server{authorizer: seamAnswer{err: errors.New("no")}, log: slog.New(slog.DiscardHandler)}
	if visible, failure := refused.visible(context.Background(), ref, object); visible || failure == nil ||
		failure.Code != CodePermissionDenied {
		t.Fatalf("refused = visible %v failure %+v, want permission_denied", visible, failure)
	}

	allowed := &Server{authorizer: AllowAll{}, log: slog.New(slog.DiscardHandler)}
	if visible, failure := allowed.visible(context.Background(), ref, object); failure != nil || !visible {
		t.Fatalf("allowed = visible %v failure %+v, want the object shown", visible, failure)
	}
}

// TestAdmit__answers_an_unadmitted_identity_apart_from_an_unavailable_seam
// covers KOSD-C-86: a session that may not call the surface is a refusal that
// fails the read before any item is walked, while an unanswerable seam is
// retryable.
func TestAdmit__answers_an_unadmitted_identity_apart_from_an_unavailable_seam(t *testing.T) {
	ref := kernelRef("Application", "default", "")
	cases := []struct {
		name      string
		err       error
		code      string
		retryable bool
	}{
		{name: "unavailable", err: ErrUnavailable, code: CodeServiceUnavailable, retryable: true},
		{name: "unadmitted", err: ErrUnadmitted, code: CodePermissionDenied},
		{name: "refused", err: errors.New("no"), code: CodePermissionDenied},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			server := &Server{authorizer: seamAnswer{err: testCase.err}, log: slog.New(slog.DiscardHandler)}
			_, failure := server.admit(context.Background(), VerbRead, ref)
			if failure == nil || failure.Code != testCase.code || failure.Retryable != testCase.retryable {
				t.Fatalf("failure = %+v, want %s retryable %v", failure, testCase.code, testCase.retryable)
			}
		})
	}
}

// TestChangesRows__records_only_writes covers C-14: a refused read or plan
// records nothing, while every write verb leaves a row.
func TestChangesRows__records_only_writes(t *testing.T) {
	for _, verb := range []Verb{VerbRead, VerbEventRead, VerbPlan} {
		if changesRows(verb) {
			t.Errorf("changesRows(%q) = true, want no record", verb)
		}
	}
	for _, verb := range []Verb{VerbCreate, VerbUpdate, VerbDelete, VerbApply, VerbFailure, VerbDeletePod} {
		if !changesRows(verb) {
			t.Errorf("changesRows(%q) = false, want a record", verb)
		}
	}
}

// TestListRouteRefusedByTheSeam__answers_permission_denied covers C-59: a
// session that may not read the class is refused before any list is taken.
func TestListRouteRefusedByTheSeam__answers_permission_denied(t *testing.T) {
	server := routingServer(t, func(config *Config) {
		config.Authorizer = actionDenier{}
	})
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent", nil)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodePermissionDenied || failure.Object == nil || failure.Object.Kind != "SystemComponent" {
		t.Fatalf("failure = %+v, want a permission failure naming the class", failure)
	}
}

// TestListRouteWithAReadFailure__answers_internal covers C-12: a cluster read
// that failed is not served as an empty collection.
func TestListRouteWithAReadFailure__answers_internal(t *testing.T) {
	server := routingServer(t, func(config *Config) {
		config.Source = &fakeSource{listErr: errors.New("the cluster is unreachable")}
	})
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent", nil)
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusInternalServerError, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInternal || failure.Stage != StageRead || !failure.Retryable {
		t.Fatalf("failure = %+v, want a retryable internal read failure", failure)
	}
	if strings.Contains(failure.Message, "unreachable") {
		t.Fatalf("message = %q, want the cluster detail kept out", failure.Message)
	}
}

// TestListRouteWithAContinueBeforeThePage__answers_invalid covers C-12: a
// cursor that cannot have come from this listing is refused instead of replaying
// objects silently.
func TestListRouteWithAContinueBeforeThePage__answers_invalid(t *testing.T) {
	server := routingServer(t, func(config *Config) {
		config.Source = &fakeSource{objects: []ObservedObject{
			observe(object("SystemComponent", "", "alpha", nil, nil)),
		}}
	})
	token := encodePageToken(kernelTypeOf(t, "SystemComponent"), "", "", "", "0")
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/resources/SystemComponent?continue="+token, nil)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestHealthRoute__never_reports_an_unmeasured_process_healthy covers C-56/C-57:
// the probe answers unavailable without a protection and keeps the internal
// measurement values out of the answer.
func TestHealthRoute__never_reports_an_unmeasured_process_healthy(t *testing.T) {
	unwired := routingServer(t, nil)
	recorder := routingCall(t, unwired, http.MethodGet, "/api/v1/system/health", nil)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusServiceUnavailable, recorder.Body)
	}
	answer := struct {
		Status     string           `json:"status"`
		Reason     string           `json:"reason"`
		Protection protectionHealth `json:"protection"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the health answer: %v", err)
	}
	if answer.Status != "unavailable" || answer.Reason != ReasonProtectionUnwired || answer.Protection.IsMeasurable {
		t.Fatalf("answer = %+v, want the unwired protection reported", answer)
	}

	measured := routingServer(t, func(config *Config) {
		config.Protection = routingProtection{status: degrade.ProtectionStatus{
			IsMeasurable:   true,
			P95Bytes:       1 << 20,
			ThresholdBytes: 2 << 20,
		}}
	})
	recorder = routingCall(t, measured, http.MethodGet, "/api/v1/system/health", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	if strings.Contains(recorder.Body.String(), "p95Bytes") || strings.Contains(recorder.Body.String(), "thresholdBytes") {
		t.Fatalf("the probe leaks its measurement values: %s", recorder.Body)
	}
	if !strings.Contains(recorder.Body.String(), `"status":"ok"`) {
		t.Fatalf("body = %s, want an ok verdict", recorder.Body)
	}
}
