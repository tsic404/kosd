package controlplane

import (
	"net/http"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
)

// rollbackStatus is the stored status of an instance that replaced one
// successful baseline with another (C-120).
func rollbackStatus(baseline, previous string) map[string]any {
	return map[string]any{
		"phase": app.PhaseReady,
		"applied": map[string]any{
			"renderDigest":     baseline,
			"definitionDigest": "sha256:new-package",
			"specDigest":       "sha256:spec",
		},
		"previousApplied": map[string]any{
			"renderDigest":     previous,
			"definitionDigest": "sha256:old-package",
			"specDigest":       "sha256:spec",
		},
	}
}

// rollbackBody is one rollback confirmation naming one target pair.
func rollbackBody(target, baseline string) map[string]any {
	return map[string]any{
		"kind": "Application", "namespace": "default", "name": "web",
		"action": app.ActionRollback, "targetDigest": target, "baselineDigest": baseline,
	}
}

// TestRollbackAction__WritesTheTargetPairIntoTheActionRecord covers
// KOSD-TC-219: a confirmation writes one one-shot record naming both the target
// and the effective baseline, and leaves the application untouched.
func TestRollbackAction__WritesTheTargetPairIntoTheActionRecord(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, nil, rollbackStatus("sha256:effective", "sha256:previous"))
	trail := &actionTrail{}
	server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
		config.Auditor = trail
	}, stored)

	answer := actionAnswer(t, sendAction(t, server, rollbackBody("sha256:previous", "sha256:effective")))
	if !answer.Accepted {
		t.Fatalf("answer = %+v, want an accepted rollback", answer)
	}
	expected := app.RollbackRecordName("uid-1", "sha256:previous", "sha256:effective")
	if answer.Ref == nil || answer.Ref.Name != expected {
		t.Fatalf("ref = %+v, want the record %q", answer.Ref, expected)
	}
	record := dynamicObject(t, server.dynamic, configMapType, api.SystemNamespace, expected)
	target, _, _ := unstructured.NestedString(record.Object, "data", app.ActionTargetDigestKey)
	baseline, _, _ := unstructured.NestedString(record.Object, "data", app.ActionRollbackBaselineKey)
	if target != "sha256:previous" || baseline != "sha256:effective" {
		t.Fatalf("record data = %v, want the target pair the preflight judged", record.Object["data"])
	}
	if record.GetLabels()[app.ActionLabel] != app.ActionRollback {
		t.Fatalf("record labels = %v, want the rollback action", record.GetLabels())
	}
	if len(trail.records) != 1 || trail.records[0].Verb != app.ActionRollback || trail.records[0].Result != ResultAccepted {
		t.Fatalf("audit rows = %+v, want one accepted rollback", trail.records)
	}
	if updated := dynamicObject(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "web"); updated.Object["status"].(map[string]any)["phase"] != app.PhaseReady {
		t.Fatalf("status = %v, want the application untouched by the acceptance", updated.Object["status"])
	}
}

// TestRollbackAction__RefusesAConfirmationTheEffectiveVersionOutgrew covers
// KOSD-TC-220: a confirmation whose preflight no longer matches the stored
// version is refused with a conflict and writes no record.
func TestRollbackAction__RefusesAConfirmationTheEffectiveVersionOutgrew(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady, nil, rollbackStatus("sha256:effective", "sha256:previous"))
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	recorder := sendAction(t, server, rollbackBody("sha256:previous", "sha256:stale"))
	failure := routingFailure(t, recorder)
	if recorder.Code != http.StatusConflict || failure.Code != CodeConflict {
		t.Fatalf("response = %d %+v, want a %d %q", recorder.Code, failure, http.StatusConflict, CodeConflict)
	}
	if _, err := server.dynamic.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).
		Get(t.Context(), app.RollbackRecordName("uid-1", "sha256:previous", "sha256:stale"), metav1.GetOptions{}); err == nil {
		t.Fatal("the refused confirmation wrote a record")
	}
}

// TestRollbackAction__RefusesAnInstanceWithoutAPreviousVersion covers
// KOSD-TC-220: nothing to return to is an input refusal, not an accepted
// request.
func TestRollbackAction__RefusesAnInstanceWithoutAPreviousVersion(t *testing.T) {
	status := rollbackStatus("sha256:effective", "sha256:previous")
	delete(status, "previousApplied")
	stored := storedActionApplication("uid-1", app.PhaseReady, nil, status)
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	recorder := sendAction(t, server, rollbackBody("sha256:previous", "sha256:effective"))
	failure := routingFailure(t, recorder)
	if recorder.Code != http.StatusBadRequest || failure.Code != CodeInvalidField {
		t.Fatalf("response = %d %+v, want an %q refusal", recorder.Code, failure, CodeInvalidField)
	}
}

// TestRollbackAction__RefusesASecondRollbackInFlight covers C-120: one rollback
// runs at a time, so a second acceptance is refused instead of racing the first.
func TestRollbackAction__RefusesASecondRollbackInFlight(t *testing.T) {
	status := rollbackStatus("sha256:effective", "sha256:previous")
	status["rollback"] = map[string]any{
		"target": "sha256:previous", "renderDigest": "sha256:previous", "baseline": "sha256:effective",
		"acceptedAt": "2026-12-01T12:00:00Z",
	}
	stored := storedActionApplication("uid-1", app.PhaseReady, nil, status)
	server := actionServer(t, seededDynamic(t, stored), nil, stored)

	recorder := sendAction(t, server, rollbackBody("sha256:previous", "sha256:effective"))
	failure := routingFailure(t, recorder)
	if recorder.Code != http.StatusBadRequest || failure.Code != CodeInvalidField {
		t.Fatalf("response = %d %+v, want an %q refusal", recorder.Code, failure, CodeInvalidField)
	}
}

// TestRollbackMatch__RequiresBothStoredDigests covers C-120: the pair the
// request names must be the effective version and its predecessor exactly.
func TestRollbackMatch__RequiresBothStoredDigests(t *testing.T) {
	application := &v1beta1.Application{}
	application.Status.Applied = &v1beta1.AppliedState{RenderDigest: "sha256:effective"}
	application.Status.PreviousApplied = &v1beta1.AppliedState{RenderDigest: "sha256:previous"}
	cases := []struct {
		name     string
		target   string
		baseline string
		want     bool
	}{
		{name: "the stored pair", target: "sha256:previous", baseline: "sha256:effective", want: true},
		{name: "another target", target: "sha256:older", baseline: "sha256:effective"},
		{name: "another baseline", target: "sha256:previous", baseline: "sha256:moved"},
		{name: "no target", baseline: "sha256:effective"},
		{name: "no baseline", target: "sha256:previous"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := app.RollbackMatches(application, testCase.target, testCase.baseline); got != testCase.want {
				t.Fatalf("RollbackMatches(%q, %q) = %t, want %t", testCase.target, testCase.baseline, got, testCase.want)
			}
		})
	}
	application.Status.PreviousApplied = nil
	if app.RollbackMatches(application, "sha256:previous", "sha256:effective") {
		t.Fatal("an instance without a predecessor matches a rollback request")
	}
}

// TestRollbackAction__IsInTheWhitelist covers C-120 and C-22: the action a page
// entry offers is the one the endpoint accepts, and it travels as a record.
func TestRollbackAction__IsInTheWhitelist(t *testing.T) {
	if !AcceptsAction(app.ActionRollback) {
		t.Fatal("the rollback action is not accepted by the endpoint")
	}
	if !recordAction(app.ActionRollback) {
		t.Fatal("the rollback action does not travel as a one-shot record")
	}
}
