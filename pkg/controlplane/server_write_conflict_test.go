package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/tsic404/kosd/api"
)

// storedComponentObject is one stored SystemComponent with a resource version.
func storedComponentObject(name, version string, annotations map[string]any) *unstructured.Unstructured {
	metadata := map[string]any{"name": name, "resourceVersion": version}
	if annotations != nil {
		metadata["annotations"] = annotations
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "SystemComponent",
		"metadata":   metadata,
		"spec":       map[string]any{},
	}}
}

// componentWriteBody encodes one SystemComponent update body.
func componentWriteBody(t *testing.T, name, version string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":        name,
			"annotations": map[string]any{"example.test/version": version},
		},
	})
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	return body
}

// TestWriteFailure__maps_each_cluster_error_to_its_stable_code covers C-12/C-05:
// the failure envelope's code, stage, retryability and side effects follow the
// cluster error, and a conflict carries the object as it stands now.
func TestWriteFailure__maps_each_cluster_error_to_its_stable_code(t *testing.T) {
	objectType := kernelTypeOf(t, "SystemComponent")
	ref := kernelRef("SystemComponent", "", "alpha")
	stored := observe(storedComponentObject("alpha", "9", nil).Object)
	server := &Server{
		source: &fakeSource{objects: []ObservedObject{stored}},
		log:    slog.New(slog.DiscardHandler),
	}

	cases := []struct {
		name        string
		err         error
		code        string
		stage       Stage
		retryable   bool
		sideEffects SideEffects
		current     bool
	}{
		{
			name: "conflict",
			err: apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "systemcomponents"},
				"alpha", errors.New("the object has been modified")),
			code: CodeConflict, stage: StageApply, retryable: true, sideEffects: SideEffectsNone, current: true,
		},
		{
			name: "invalid",
			err: apierrors.NewInvalid(schema.GroupKind{Group: api.Group, Kind: "SystemComponent"}, "alpha",
				field.ErrorList{field.Invalid(field.NewPath("spec"), "x", "unsupported")}),
			code: CodeInvalidField, stage: StageValidate, sideEffects: SideEffectsNone,
		},
		{
			name: "forbidden",
			err: apierrors.NewForbidden(schema.GroupResource{Group: api.Group, Resource: "systemcomponents"},
				"alpha", errors.New("no")),
			code: CodeWriteFailed, stage: StageApply, sideEffects: SideEffectsNone,
		},
		{
			name: "unauthorized",
			err:  apierrors.NewUnauthorized("no"),
			code: CodeWriteFailed, stage: StageApply, sideEffects: SideEffectsNone,
		},
		{
			name: "reference admission refused",
			err: errors.New("Internal error occurred: failed calling admission webhook " +
				`"references.kosd.tsic.top": refused`),
			code: CodeReferenceGateUnavailable, stage: StageApply, retryable: true, sideEffects: SideEffectsNone,
		},
		{
			name: "deadline exceeded",
			err:  context.DeadlineExceeded,
			code: CodeWriteFailed, stage: StageApply, retryable: true, sideEffects: SideEffectsUnknown,
		},
		{
			name: "cluster server timeout",
			err: apierrors.NewServerTimeout(schema.GroupResource{Group: api.Group, Resource: "systemcomponents"},
				"alpha", 1),
			code: CodeWriteFailed, stage: StageApply, retryable: true, sideEffects: SideEffectsUnknown,
		},
		{
			name: "cluster unavailable",
			err:  apierrors.NewServiceUnavailable("etcd is down"),
			code: CodeWriteFailed, stage: StageApply, retryable: true, sideEffects: SideEffectsUnknown,
		},
		{
			name: "transport failure",
			err:  errors.New("dial tcp 10.0.0.7:6443: connect: connection refused"),
			code: CodeWriteFailed, stage: StageApply, retryable: true, sideEffects: SideEffectsUnknown,
		},
		{
			name: "status error the cluster did answer",
			err:  apierrors.NewTooManyRequests("slow down", 1),
			code: CodeWriteFailed, stage: StageApply, retryable: true, sideEffects: SideEffectsNone,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			failure := server.writeFailure(context.Background(), objectType, testCase.err, ref)
			if failure.Code != testCase.code || failure.Stage != testCase.stage {
				t.Fatalf("failure = %+v, want code %s at stage %s", failure, testCase.code, testCase.stage)
			}
			if failure.Retryable != testCase.retryable {
				t.Fatalf("retryable = %v, want %v", failure.Retryable, testCase.retryable)
			}
			if failure.SideEffects != testCase.sideEffects {
				t.Fatalf("side effects = %q, want %q", failure.SideEffects, testCase.sideEffects)
			}
			if (failure.Current != nil) != testCase.current {
				t.Fatalf("current object present = %v, want %v", failure.Current != nil, testCase.current)
			}
			if failure.Object == nil || failure.Object.Name != "alpha" {
				t.Fatalf("failure object = %+v, want the written object", failure.Object)
			}
			if testCase.current && nestedText(failure.Current, "metadata", "resourceVersion") != "9" {
				t.Fatalf("current = %v, want the stored version", failure.Current)
			}
		})
	}
}

// TestConflictWithoutAReadableCurrent__drops_the_current_object covers C-05:
// the conflict answer carries the current object only when it is readable.
func TestConflictWithoutAReadableCurrent__drops_the_current_object(t *testing.T) {
	server := &Server{
		source: &fakeSource{getErr: errors.New("the source is unavailable")},
		log:    slog.New(slog.DiscardHandler),
	}
	failure := server.writeFailure(context.Background(), kernelTypeOf(t, "SystemComponent"),
		apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "systemcomponents"},
			"alpha", errors.New("the object has been modified")),
		kernelRef("SystemComponent", "", "alpha"))
	if failure.Code != CodeConflict {
		t.Fatalf("failure = %+v, want a conflict", failure)
	}
	if failure.Current != nil {
		t.Fatalf("current = %v, want it dropped when unreadable", failure.Current)
	}
}

// TestConflictWith__drops_an_object_it_cannot_mask covers C-05/C-31: an object
// the API cannot mask must not leave through a conflict answer.
func TestConflictWith__drops_an_object_it_cannot_mask(t *testing.T) {
	brokenDefinition := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "db"},
		"spec":       map[string]any{"config": "not-a-list"},
	}}
	application := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "web", "namespace": "default"},
		"spec":       map[string]any{"definitionRef": "db", "config": map[string]any{"password": "hunter2"}},
	}
	server := &Server{
		dynamic: &writeRecorder{current: brokenDefinition},
		source:  &fakeSource{},
		log:     slog.New(slog.DiscardHandler),
	}
	failure := server.conflictWith(context.Background(), kernelTypeOf(t, "Application"),
		kernelRef("Application", "default", "web"), "已被其他写入修改", application)
	if failure.Code != CodeConflict {
		t.Fatalf("failure = %+v, want a conflict", failure)
	}
	if failure.Current != nil {
		t.Fatalf("current = %v, want it dropped rather than served unmasked", failure.Current)
	}
}

// TestIndeterminate__separates_an_unanswered_write_from_a_cluster_status covers
// C-12: only a failure that cannot prove the write did not land is unknown.
func TestIndeterminate__separates_an_unanswered_write_from_a_cluster_status(t *testing.T) {
	unknown := []error{
		context.Canceled,
		context.DeadlineExceeded,
		errors.New("connection reset by peer"),
		apierrors.NewServiceUnavailable("etcd is down"),
		apierrors.NewInternalError(errors.New("boom")),
	}
	for _, err := range unknown {
		if !indeterminate(err) {
			t.Errorf("indeterminate(%v) = false, want unknown", err)
		}
	}
	answered := []error{
		nil,
		apierrors.NewNotFound(schema.GroupResource{Group: api.Group, Resource: "applications"}, "web"),
		apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "applications"}, "web", errors.New("moved")),
		apierrors.NewTooManyRequests("slow down", 1),
	}
	for _, err := range answered {
		if indeterminate(err) {
			t.Errorf("indeterminate(%v) = true, want the cluster's own answer", err)
		}
	}
}

// TestVersionedUpdate__submits_the_checked_resource_version covers C-05: the
// update the API server judges carries the version the caller's precondition
// checked, and the answer is acceptance.
func TestVersionedUpdate__submits_the_checked_resource_version(t *testing.T) {
	stored := storedComponentObject("alpha", "7", map[string]any{"example.test/version": "v1"})
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1",
		bytes.NewReader(componentWriteBody(t, "alpha", "v2")))
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if recorder.submitted == nil {
		t.Fatal("the update was never submitted")
	}
	if version := recorder.submitted.GetResourceVersion(); version != "7" {
		t.Fatalf("submitted resourceVersion = %q, want the checked 7", version)
	}
	if version := nestedText(recorder.submitted.Object, "metadata", "annotations", "example.test/version"); version != "v2" {
		t.Fatalf("submitted annotation = %q, want v2", version)
	}
}

// TestVersionedUpdateWithoutAPrecondition__is_refused covers C-05: a write that
// changes the object must name the version it read.
func TestVersionedUpdateWithoutAPrecondition__is_refused(t *testing.T) {
	stored := storedComponentObject("alpha", "7", map[string]any{"example.test/version": "v1"})
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1",
		bytes.NewReader(componentWriteBody(t, "alpha", "v2")))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusBadRequest, response.Body)
	}
	failure := routingFailure(t, response)
	if failure.Code != CodeInvalidField || failure.Object == nil || failure.Object.Name != "alpha" {
		t.Fatalf("failure = %+v, want invalid_field naming alpha", failure)
	}
	if recorder.submitted != nil {
		t.Fatal("a write without a precondition reached the cluster")
	}
}

// TestVersionedUpdateWithAStalePrecondition__answers_conflict_with_the_current_object
// covers C-05/C-12: a version that moved makes the write lose, and the answer
// carries what the cluster holds now so the caller re-reads.
func TestVersionedUpdateWithAStalePrecondition__answers_conflict_with_the_current_object(t *testing.T) {
	stored := storedComponentObject("alpha", "9", map[string]any{"example.test/version": "v1"})
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1",
		bytes.NewReader(componentWriteBody(t, "alpha", "v2")))
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusConflict, response.Body)
	}
	failure := routingFailure(t, response)
	if failure.Code != CodeConflict || !failure.Retryable {
		t.Fatalf("failure = %+v, want a retryable conflict", failure)
	}
	if failure.Current == nil || nestedText(failure.Current, "metadata", "resourceVersion") != "9" {
		t.Fatalf("current = %v, want the stored version 9", failure.Current)
	}
	if recorder.submitted != nil {
		t.Fatal("the stale write reached the cluster")
	}
}

// TestVersionedDelete__submits_the_checked_resource_version covers C-05: a
// delete names the version it read, so an update that landed in between is not
// destroyed by it.
func TestVersionedDelete__submits_the_checked_resource_version(t *testing.T) {
	stored := storedComponentObject("alpha", "7", nil)
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	request := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1", nil)
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if recorder.deleted == nil || recorder.deleted.Preconditions == nil ||
		recorder.deleted.Preconditions.ResourceVersion == nil {
		t.Fatal("the delete carried no resource version precondition")
	}
	if version := *recorder.deleted.Preconditions.ResourceVersion; version != "7" {
		t.Fatalf("delete precondition = %q, want the checked 7", version)
	}
}

// TestVersionedDeleteWithAStalePrecondition__answers_conflict covers C-05: a
// stale delete is refused and destroys nothing.
func TestVersionedDeleteWithAStalePrecondition__answers_conflict(t *testing.T) {
	stored := storedComponentObject("alpha", "9", nil)
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	request := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1", nil)
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusConflict, response.Body)
	}
	failure := routingFailure(t, response)
	if failure.Code != CodeConflict || failure.Object == nil || failure.Object.Name != "alpha" {
		t.Fatalf("failure = %+v, want a conflict naming alpha", failure)
	}
	if recorder.deleted != nil {
		t.Fatal("the stale delete reached the cluster")
	}
}

// TestDeleteWithoutAPrecondition__is_refused covers C-05: a delete names the
// version it read instead of removing whatever is there now.
func TestDeleteWithoutAPrecondition__is_refused(t *testing.T) {
	stored := storedComponentObject("alpha", "7", nil)
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	response := routingCall(t, server, http.MethodDelete,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1", nil)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusBadRequest, response.Body)
	}
	if failure := routingFailure(t, response); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
	if recorder.deleted != nil {
		t.Fatal("a delete without a precondition reached the cluster")
	}
}

// TestDeleteOfAGoneObject__accepts_idempotently covers C-12: removing a name
// that is already gone converges to the requested state and writes nothing.
func TestDeleteOfAGoneObject__accepts_idempotently(t *testing.T) {
	recorder := &writeRecorder{}
	server := actionServer(t, recorder, nil)

	response := routingCall(t, server, http.MethodDelete,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1", nil)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	answer := struct {
		Accepted   bool `json:"accepted"`
		Idempotent bool `json:"idempotent"`
	}{}
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the delete answer: %v", err)
	}
	if !answer.Accepted || !answer.Idempotent {
		t.Fatalf("answer = %+v, want an idempotent acceptance", answer)
	}
	if recorder.deleted != nil {
		t.Fatal("a delete was issued for a gone object")
	}
}

// TestUpdateWithAMismatchedName__is_refused covers C-12: the path and the body
// must name the same object, so a write cannot retarget another name.
func TestUpdateWithAMismatchedName__is_refused(t *testing.T) {
	stored := storedComponentObject("alpha", "7", nil)
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, nil, stored)

	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1",
		bytes.NewReader(componentWriteBody(t, "beta", "v2")))
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusBadRequest, response.Body)
	}
	if failure := routingFailure(t, response); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
	if recorder.submitted != nil {
		t.Fatal("the mismatched write reached the cluster")
	}
}

// TestUpdateOfAMissingObject__answers_not_found covers C-12: an update reads the
// object it would rewrite, and a missing one keeps the read's own answer.
func TestUpdateOfAMissingObject__answers_not_found(t *testing.T) {
	server := actionServer(t, &writeRecorder{}, nil)

	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1",
		bytes.NewReader(componentWriteBody(t, "alpha", "v2")))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusNotFound, response.Body)
	}
	failure := routingFailure(t, response)
	if failure.Code != CodeNotFound || failure.Object == nil || failure.Object.Name != "alpha" {
		t.Fatalf("failure = %+v, want a not_found naming alpha", failure)
	}
}

// TestUpdateRefusedByTheSeam__answers_permission_denied covers C-59: ownership
// is a fact of the stored object, so the decision follows the read and a refusal
// writes nothing.
func TestUpdateRefusedByTheSeam__answers_permission_denied(t *testing.T) {
	stored := storedComponentObject("alpha", "7", nil)
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, func(config *Config) {
		config.Authorizer = actionDenier{}
	}, stored)

	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1",
		bytes.NewReader(componentWriteBody(t, "alpha", "v2")))
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusForbidden, response.Body)
	}
	if failure := routingFailure(t, response); failure.Code != CodePermissionDenied {
		t.Fatalf("failure = %+v, want permission_denied", failure)
	}
	if recorder.submitted != nil {
		t.Fatal("the refused update reached the cluster")
	}
}

// TestDeleteRefusedByTheSeam__answers_permission_denied covers C-59: a deletion
// is judged against the stored object and a refusal removes nothing.
func TestDeleteRefusedByTheSeam__answers_permission_denied(t *testing.T) {
	stored := storedComponentObject("alpha", "7", nil)
	recorder := &writeRecorder{current: stored}
	server := actionServer(t, recorder, func(config *Config) {
		config.Authorizer = actionDenier{}
	}, stored)

	request := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1", nil)
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusForbidden, response.Body)
	}
	if failure := routingFailure(t, response); failure.Code != CodePermissionDenied {
		t.Fatalf("failure = %+v, want permission_denied", failure)
	}
	if recorder.deleted != nil {
		t.Fatal("the refused delete reached the cluster")
	}
}

// TestDeleteWithAnUnreadableObject__answers_internal covers C-12: a read that
// failed is not answered as a missing object, so the caller does not retry a
// delete that may still be needed.
func TestDeleteWithAnUnreadableObject__answers_internal(t *testing.T) {
	server := actionServer(t, &writeRecorder{}, func(config *Config) {
		config.Source = &fakeSource{getErr: errors.New("the cluster is unreachable")}
	})

	response := routingCall(t, server, http.MethodDelete,
		"/api/v1/resources/SystemComponent/alpha?apiVersion="+api.Group+"/v1beta1", nil)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusInternalServerError, response.Body)
	}
	failure := routingFailure(t, response)
	if failure.Code != CodeInternal || failure.Stage != StageRead {
		t.Fatalf("failure = %+v, want a read failure", failure)
	}
}
