package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// actionTrail records the audit rows one action writes (C-14).
type actionTrail struct{ records []AuditRecord }

// Record implements Auditor.
func (t *actionTrail) Record(_ context.Context, record AuditRecord) error {
	t.records = append(t.records, record)
	return nil
}

// actionDenier refuses every request, so a case can observe the seam's answer.
type actionDenier struct{}

// Decide implements Authorizer.
func (actionDenier) Decide(context.Context, Request) (Grant, error) {
	return Grant{}, errors.New("not allowed")
}

// storedActionApplication builds one stored application for the action cases.
func storedActionApplication(uid, phase string, spec, status map[string]any) *unstructured.Unstructured {
	metadata := map[string]any{"name": "web", "namespace": "default"}
	if uid != "" {
		metadata["uid"] = uid
	}
	if status == nil {
		status = map[string]any{}
	}
	if phase != "" {
		status["phase"] = phase
	}
	object := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   metadata,
		"status":     status,
	}
	if spec != nil {
		object["spec"] = spec
	}
	return &unstructured.Unstructured{Object: object}
}

// actionServer builds the API over one stored application set and a client.
func actionServer(t *testing.T, client dynamic.Interface, tune func(*Config), stored ...*unstructured.Unstructured) *Server {
	t.Helper()
	source := &fakeSource{}
	for _, object := range stored {
		source.objects = append(source.objects, observe(object.Object))
	}
	config := Config{Dynamic: client, Source: source, Authorizer: AllowAll{}}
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

// seededDynamic returns a fake client holding the given objects.
func seededDynamic(t *testing.T, stored ...*unstructured.Unstructured) dynamic.Interface {
	t.Helper()
	objects := make([]runtime.Object, 0, len(stored))
	for _, object := range stored {
		objects = append(objects, object.DeepCopy())
	}
	lists := map[schema.GroupVersionResource]string{
		kernelTypeOf(t, "Application").GVR():     "ApplicationList",
		kernelTypeOf(t, "SystemComponent").GVR(): "SystemComponentList",
		kernelTypeOf(t, "BackupPolicy").GVR():    "BackupPolicyList",
		kernelTypeOf(t, "RestoreJob").GVR():      "RestoreJobList",
		configMapType.GVR():                      "ConfigMapList",
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), lists, objects...)
}

// sendAction posts one action body through the API exit.
func sendAction(t *testing.T, server *Server, body any) *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode the action: %v", err)
	}
	return routingCall(t, server, http.MethodPost, "/api/v1/action-requests", encoded)
}

// actionAnswer decodes one action response.
func actionAnswer(t *testing.T, recorder *httptest.ResponseRecorder) actionResponse {
	t.Helper()
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusAccepted, recorder.Body)
	}
	answer := actionResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the action answer %q: %v", recorder.Body, err)
	}
	return answer
}

// dynamicObject reads one object back from a cluster client.
func dynamicObject(t *testing.T, client dynamic.Interface, objectType ObjectType, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	var reader dynamic.ResourceInterface = client.Resource(objectType.GVR())
	if namespace != "" {
		reader = client.Resource(objectType.GVR()).Namespace(namespace)
	}
	object, err := reader.Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read back %s/%s: %v", namespace, name, err)
	}
	return object
}

// TestStopAction__writes_the_pause_marker_and_keeps_the_replica_count covers
// KOSD-TC-123 and C-66: stop writes only the pause marker, so the desired count,
// the volumes and the route survive the stop.
func TestStopAction__writes_the_pause_marker_and_keeps_the_replica_count(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2), "volumes": []any{"data"}}, nil)
	trail := &actionTrail{}
	server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
		config.Authorizer = AllowAll{}
		config.Auditor = trail
	}, stored)

	answer := actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionStop,
	}))
	if !answer.Accepted || answer.Idempotent {
		t.Fatalf("answer = %+v, want an accepted first stop", answer)
	}
	if answer.Ref == nil || answer.Ref.Kind != "Application" || answer.Ref.Name != "web" {
		t.Fatalf("ref = %+v, want the application", answer.Ref)
	}

	updated := dynamicObject(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "web")
	if paused, _, _ := unstructured.NestedBool(updated.Object, "spec", "paused"); !paused {
		t.Fatalf("spec = %v, want the pause marker", updated.Object["spec"])
	}
	if replicas, _, _ := unstructured.NestedInt64(updated.Object, "spec", "replicas"); replicas != 2 {
		t.Fatalf("replicas = %d, want the pre-stop 2", replicas)
	}
	if volumes, _, _ := unstructured.NestedStringSlice(updated.Object, "spec", "volumes"); len(volumes) != 1 || volumes[0] != "data" {
		t.Fatalf("volumes = %v, want the declared volume kept", volumes)
	}

	if len(trail.records) != 1 {
		t.Fatalf("audit rows = %+v, want one accepted stop", trail.records)
	}
	record := trail.records[0]
	if record.Verb != app.ActionStop || record.Result != ResultAccepted || record.Object.Name != "web" {
		t.Fatalf("audit row = %+v, want an accepted stop of web", record)
	}
}

// TestStartAction__clears_the_pause_marker covers KOSD-TC-123 and C-66: start
// removes the marker instead of rewriting the desired state.
func TestStartAction__clears_the_pause_marker(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2), "paused": true}, nil)
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	answer := actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionStart,
	}))
	if answer.Idempotent {
		t.Fatalf("answer = %+v, want a first start", answer)
	}
	updated := dynamicObject(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "web")
	if _, present, _ := unstructured.NestedFieldNoCopy(updated.Object, "spec", "paused"); present {
		t.Fatalf("spec = %v, want the pause marker gone", updated.Object["spec"])
	}
	if replicas, _, _ := unstructured.NestedInt64(updated.Object, "spec", "replicas"); replicas != 2 {
		t.Fatalf("replicas = %d, want the restored count 2", replicas)
	}
}

// TestStopAction__reports_idempotent_when_the_marker_is_already_in_place covers
// C-12: repeating a write that changed nothing answers idempotently.
func TestStopAction__reports_idempotent_when_the_marker_is_already_in_place(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2), "paused": true}, nil)
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	answer := actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionStop,
	}))
	if !answer.Accepted || !answer.Idempotent {
		t.Fatalf("answer = %+v, want an idempotent acceptance", answer)
	}
}

// TestScaleAction__writes_the_replica_count_and_keeps_the_pause covers
// KOSD-TC-124 and C-66: scale moves only the count, so a stopped application
// stays stopped while its desired size changes.
func TestScaleAction__writes_the_replica_count_and_keeps_the_pause(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2), "paused": true}, nil)
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	answer := actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web",
		"action": app.ActionScale, "replicas": 3,
	}))
	if answer.Idempotent {
		t.Fatalf("answer = %+v, want a first scale", answer)
	}
	updated := dynamicObject(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "web")
	if replicas, _, _ := unstructured.NestedInt64(updated.Object, "spec", "replicas"); replicas != 3 {
		t.Fatalf("replicas = %d, want 3", replicas)
	}
	if paused, _, _ := unstructured.NestedBool(updated.Object, "spec", "paused"); !paused {
		t.Fatal("the scale cleared the pause marker")
	}
}

// TestScaleActionWithoutAUsableCount__is_refused_as_an_invalid_field covers
// C-66: scale needs a non-negative target and writes nothing without one.
func TestScaleActionWithoutAUsableCount__is_refused_as_an_invalid_field(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, map[string]any{"replicas": int64(2)}, nil)
	for name, body := range map[string]map[string]any{
		"missing": {"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionScale},
		"negative": {"kind": "Application", "namespace": "default", "name": "web",
			"action": app.ActionScale, "replicas": -1},
	} {
		t.Run(name, func(t *testing.T) {
			server := actionServer(t, seededDynamic(t, stored), nil, stored)
			recorder := sendAction(t, server, body)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
			}
			failure := routingFailure(t, recorder)
			if failure.Code != CodeInvalidField {
				t.Fatalf("failure = %+v, want invalid_field", failure)
			}
			updated := dynamicObject(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "web")
			if replicas, _, _ := unstructured.NestedInt64(updated.Object, "spec", "replicas"); replicas != 2 {
				t.Fatalf("replicas = %d, want the stored 2", replicas)
			}
		})
	}
}

// TestRestartAction__writes_one_shot_record_in_the_kos_namespace covers
// KOSD-TC-124 and C-66: restart is not a spec write; it stages a record the
// reconciler consumes, and a repeated request finds that record idempotently.
func TestRestartAction__writes_one_shot_record_in_the_kos_namespace(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2)}, nil)
	client := seededDynamic(t, stored)
	server := actionServer(t, client, nil, stored)

	body := map[string]any{"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionRestart}
	first := actionAnswer(t, sendAction(t, server, body))
	wantName := app.ActionRecordName("uid-1", app.ActionRestart)
	if first.Idempotent {
		t.Fatalf("first answer = %+v, want the record created now", first)
	}
	if first.Ref == nil || first.Ref.Kind != "ConfigMap" || first.Ref.Namespace != api.SystemNamespace || first.Ref.Name != wantName {
		t.Fatalf("ref = %+v, want ConfigMap %s/%s", first.Ref, api.SystemNamespace, wantName)
	}

	record := dynamicObject(t, client, configMapType, api.SystemNamespace, wantName)
	if record.GetLabels()[markers.ManagedBy] != write.ManagedByValue {
		t.Fatalf("labels = %v, want the control-plane attribution", record.GetLabels())
	}
	if record.GetLabels()[app.ActionLabel] != app.ActionRestart {
		t.Fatalf("labels = %v, want the restart action label", record.GetLabels())
	}
	if record.GetLabels()[app.ActionOwnerLabel] != "uid-1" {
		t.Fatalf("labels = %v, want the application UID as owner", record.GetLabels())
	}
	if target := nestedText(record.Object, "data", app.ActionDataKey); target != "default/web" {
		t.Fatalf("data.%s = %q, want default/web", app.ActionDataKey, target)
	}

	application := dynamicObject(t, client, kernelTypeOf(t, "Application"), "default", "web")
	if _, present, _ := unstructured.NestedFieldNoCopy(application.Object, "spec", "restart"); present {
		t.Fatalf("spec = %v, want no restart trigger in the user spec", application.Object["spec"])
	}
	if phase := nestedText(application.Object, "status", "phase"); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want the stored %q", phase, app.PhaseReady)
	}

	second := actionAnswer(t, sendAction(t, server, body))
	if !second.Idempotent {
		t.Fatalf("second answer = %+v, want an idempotent repeat", second)
	}
	if second.Ref == nil || second.Ref.Name != wantName {
		t.Fatalf("second ref = %+v, want the stored record", second.Ref)
	}
	records, err := client.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list the action records: %v", err)
	}
	if len(records.Items) != 1 {
		t.Fatalf("records = %d, want exactly one", len(records.Items))
	}
}

// TestConfirmAction__records_the_target_digest_and_the_stored_spec_digest
// covers KOSD-TC-35 and C-35: a confirmation carries the accepted target and
// the digest of the spec it was submitted against.
func TestConfirmAction__records_the_target_digest_and_the_stored_spec_digest(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2)},
		map[string]any{"conditions": []any{map[string]any{
			"type":               api.ConditionReconciled,
			"status":             "False",
			"reason":             app.ReasonExternalChangePending,
			"message":            "external changes await confirmation",
			"lastTransitionTime": "2026-01-01T00:00:00Z",
			"observedGeneration": int64(1),
		}}})
	client := seededDynamic(t, stored)
	server := actionServer(t, client, nil, stored)

	const target = "sha256:two"
	answer := actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web",
		"action": app.ActionConfirm, "targetDigest": target,
	}))
	wantName := app.ConfirmRecordName("uid-1", target)
	if answer.Ref == nil || answer.Ref.Name != wantName {
		t.Fatalf("ref = %+v, want confirmation record %s", answer.Ref, wantName)
	}

	record := dynamicObject(t, client, configMapType, api.SystemNamespace, wantName)
	if digest := nestedText(record.Object, "data", app.ActionTargetDigestKey); digest != target {
		t.Fatalf("data.%s = %q, want %q", app.ActionTargetDigestKey, digest, target)
	}
	typed := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, typed); err != nil {
		t.Fatalf("decode the stored application: %v", err)
	}
	wantDigest, err := app.SpecDigest(typed.Spec)
	if err != nil {
		t.Fatalf("digest the stored spec: %v", err)
	}
	if digest := nestedText(record.Object, "data", app.ActionSpecDigestKey); digest != wantDigest {
		t.Fatalf("data.%s = %q, want the stored spec digest %q", app.ActionSpecDigestKey, digest, wantDigest)
	}
}

// TestConfirmActionWithoutATarget__is_refused_before_any_record covers C-35: a
// confirmation that names no target cannot be judged, so nothing is written.
func TestConfirmActionWithoutATarget__is_refused_before_any_record(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, map[string]any{"replicas": int64(2)}, nil)
	client := seededDynamic(t, stored)
	server := actionServer(t, client, nil, stored)

	recorder := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionConfirm,
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
	records, err := client.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list the action records: %v", err)
	}
	if len(records.Items) != 0 {
		t.Fatalf("records = %v, want none", records.Items)
	}
}

// TestUnknownAction__is_refused_before_the_application_is_read covers C-33: the
// action whitelist decides from the body alone, so an unknown action never
// reaches the cluster.
func TestUnknownAction__is_refused_before_the_application_is_read(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, map[string]any{"replicas": int64(2)}, nil)
	server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
		config.Source = &fakeSource{getErr: errors.New("the application was read")}
	})

	recorder := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": "explode",
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInvalidField || failure.Message != "未知动作 explode" {
		t.Fatalf("failure = %+v, want the unknown action named", failure)
	}
}

// TestActionOnADeletingApplication__refuses_everything_but_orphan covers C-33:
// an uninstall in progress owns the lifecycle, so a stop cannot race it.
func TestActionOnADeletingApplication__refuses_everything_but_orphan(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, map[string]any{"replicas": int64(2)}, nil)
	stored.Object["metadata"].(map[string]any)["deletionTimestamp"] = "2026-01-01T00:00:00Z"
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	recorder := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionRestart,
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInvalidField || failure.Object == nil || failure.Object.Name != "web" {
		t.Fatalf("failure = %+v, want the refused action on web", failure)
	}
}

// TestRestartActionOnAnUninstalledPhase__is_refused covers C-66: restart is an
// installed-application action, so a Pending application is refused.
func TestRestartActionOnAnUninstalledPhase__is_refused(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhasePending, map[string]any{"replicas": int64(2)}, nil)
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	recorder := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionRestart,
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestActionOnAnotherKind__refuses_the_lifecycle covers C-33: the action route
// serves applications and system components, not the other kernel classes.
func TestActionOnAnotherKind__refuses_the_lifecycle(t *testing.T) {
	server := actionServer(t, seededDynamic(t), nil)
	recorder := sendAction(t, server, map[string]any{
		"kind": "Volume", "namespace": "default", "name": "data", "action": app.ActionStop,
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestActionWithoutAnIdentity__is_refused covers C-12: the action body must name
// its target, and a body that does not is a field failure.
func TestActionWithoutAnIdentity__is_refused(t *testing.T) {
	server := actionServer(t, seededDynamic(t), nil)
	recorder := sendAction(t, server, map[string]any{"kind": "Application", "action": app.ActionStop})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestActionOnAMissingApplication__answers_not_found covers C-12: the read the
// action starts with keeps its own answer and names the object.
func TestActionOnAMissingApplication__answers_not_found(t *testing.T) {
	server := actionServer(t, seededDynamic(t), nil)
	recorder := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionStop,
	})
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusNotFound, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeNotFound || failure.Object == nil || failure.Object.Name != "web" {
		t.Fatalf("failure = %+v, want a not_found naming web", failure)
	}
}

// TestActionRefusedByTheSeam__answers_permission_denied_and_records_it covers
// C-14/C-59: a refused action is a refused write, so the audit row records the
// rejection and the response carries the stable code.
func TestActionRefusedByTheSeam__answers_permission_denied_and_records_it(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, map[string]any{"replicas": int64(2)}, nil)
	trail := &actionTrail{}
	server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
		config.Authorizer = actionDenier{}
		config.Auditor = trail
	}, stored)

	recorder := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionStop,
	})
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodePermissionDenied {
		t.Fatalf("failure = %+v, want permission_denied", failure)
	}
	if len(trail.records) != 1 || trail.records[0].Result != ResultRejected ||
		trail.records[0].Object.Name != "web" {
		t.Fatalf("audit rows = %+v, want one rejected write on web", trail.records)
	}
}

// TestStopActionLosingTheWriteRace__answers_conflict_with_the_current_object
// covers KOSD-TC-124 and C-05: a concurrent writer makes the action's update
// lose with the contract's conflict instead of overwriting it.
func TestStopActionLosingTheWriteRace__answers_conflict_with_the_current_object(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, map[string]any{"replicas": int64(2)}, nil)
	recorder := &writeRecorder{writeErr: apierrors.NewConflict(
		schema.GroupResource{Group: api.Group, Resource: "applications"}, "web",
		errors.New("the object has been modified"))}
	server := actionServer(t, recorder, nil, stored)

	response := sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionStop,
	})
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusConflict, response.Body)
	}
	failure := routingFailure(t, response)
	if failure.Code != CodeConflict || !failure.Retryable {
		t.Fatalf("failure = %+v, want a retryable conflict", failure)
	}
	if failure.Current == nil || nestedText(failure.Current, "metadata", "name") != "web" {
		t.Fatalf("current = %v, want the stored application", failure.Current)
	}
	if recorder.submitted == nil {
		t.Fatal("the conflicting update was never submitted")
	}
}

// TestAcceptActionOrphan__requires_a_stalled_uninstall covers KOSD-TC-56 and
// C-33: orphan is only available once the uninstall is blocked past the stall
// window, so a fresh block is refused with the repair advice.
func TestAcceptActionOrphan__requires_a_stalled_uninstall(t *testing.T) {
	request := actionRequest{Action: app.ActionOrphan}
	notUninstalling := &v1beta1.Application{
		Status: v1beta1.ApplicationStatus{ObjectStatus: v1beta1.ObjectStatus{Phase: app.PhaseReady}},
	}
	if failure := acceptAction(request, notUninstalling); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("ready application = %+v, want invalid_field", failure)
	}

	noBlocks := &v1beta1.Application{
		Status: v1beta1.ApplicationStatus{ObjectStatus: v1beta1.ObjectStatus{Phase: app.PhaseUninstalling}},
	}
	if failure := acceptAction(request, noBlocks); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("unblocked uninstall = %+v, want invalid_field", failure)
	}

	fresh := &v1beta1.Application{
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{Phase: app.PhaseUninstalling},
			Uninstall: &v1beta1.UninstallStatus{
				Blocked: []v1beta1.ObjectRef{{Kind: "Deployment", Namespace: "apps", Name: "web"}},
			},
		},
	}
	if failure := acceptAction(request, fresh); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("unstalled block = %+v, want invalid_field", failure)
	}

	stalled := &v1beta1.Application{
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{Phase: app.PhaseUninstalling},
			Uninstall: &v1beta1.UninstallStatus{
				Blocked: []v1beta1.ObjectRef{{Kind: "Deployment", Namespace: "apps", Name: "web"}},
				Stalled: true,
			},
		},
	}
	if failure := acceptAction(request, stalled); failure != nil {
		t.Fatalf("stalled block = %+v, want the orphan accepted", failure)
	}
}

// TestActionWhitelist__keeps_spec_writes_apart_from_one_shot_records covers
// C-33/C-66: the endpoint accepts exactly the eight actions, and only stop,
// start and scale are spec writes.
func TestActionWhitelist__keeps_spec_writes_apart_from_one_shot_records(t *testing.T) {
	accepted := []string{
		app.ActionRetry, app.ActionOrphan, app.ActionRestart, app.ActionReinstall,
		app.ActionStop, app.ActionStart, app.ActionScale, app.ActionConfirm,
	}
	for _, action := range accepted {
		if !AcceptsAction(action) {
			t.Errorf("AcceptsAction(%q) = false, want the whitelisted action accepted", action)
		}
	}
	for _, action := range []string{"", "explode", app.ActionRestart + "-now"} {
		if AcceptsAction(action) {
			t.Errorf("AcceptsAction(%q) = true, want it refused", action)
		}
	}

	for _, action := range []string{app.ActionStop, app.ActionStart, app.ActionScale} {
		if recordAction(action) {
			t.Errorf("recordAction(%q) = true, want a spec write", action)
		}
	}
	for _, action := range []string{app.ActionRetry, app.ActionOrphan, app.ActionRestart, app.ActionReinstall, app.ActionConfirm} {
		if !recordAction(action) {
			t.Errorf("recordAction(%q) = false, want a one-shot record", action)
		}
	}
}
