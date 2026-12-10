package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// planTrail records the audit rows one accepted set writes (C-14).
type planTrail struct{ records []AuditRecord }

// Record implements Auditor.
func (t *planTrail) Record(_ context.Context, record AuditRecord) error {
	t.records = append(t.records, record)
	return nil
}

// planStorage answers the full-disk question for a capacity plan (C-56).
type planStorage struct {
	full   bool
	reason string
	err    error
}

// IsFull implements StorageCapacity.
func (p planStorage) IsFull(context.Context) (bool, string, error) {
	return p.full, p.reason, p.err
}

// planFlowServer builds the API over one source and a cluster client.
func planFlowServer(t *testing.T, source ObjectSource, tune func(*Config)) *Server {
	t.Helper()
	config := Config{Dynamic: seededDynamic(t), Source: source, Authorizer: AllowAll{}}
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

// seededSetDynamic returns a client holding one object set.
func seededSetDynamic(t *testing.T, objects ...map[string]any) dynamic.Interface {
	t.Helper()
	stored := make([]*unstructured.Unstructured, 0, len(objects))
	for _, object := range objects {
		stored = append(stored, &unstructured.Unstructured{Object: object})
	}
	return seededDynamic(t, stored...)
}

// setBody encodes one plan or apply request.
func setBody(t *testing.T, request SetRequest) []byte {
	t.Helper()
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode the set request: %v", err)
	}
	return encoded
}

// decodePlan decodes the plan of one plan or apply answer.
func decodePlan(t *testing.T, recorder *httptest.ResponseRecorder) *Plan {
	t.Helper()
	answer := struct {
		Plan *Plan `json:"plan"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the plan %q: %v", recorder.Body, err)
	}
	if answer.Plan == nil {
		t.Fatalf("the answer carries no plan: %s", recorder.Body)
	}
	return answer.Plan
}

// plannedNames returns the names of one planned class.
func plannedNames(objects []PlannedObject) []string {
	names := make([]string, 0, len(objects))
	for _, object := range objects {
		names = append(names, object.Ref.Name)
	}
	return names
}

// setContains reports whether one name is in a class of the plan.
func setContains(names []string, want string) bool {
	for _, name := range names {
		if name == want {
			return true
		}
	}
	return false
}

// waitUntil polls a condition an accepted write reaches asynchronously.
func waitUntil(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// objectExists reports whether a client still serves one object.
func objectExists(t *testing.T, client dynamic.Interface, objectType ObjectType, namespace, name string) bool {
	t.Helper()
	var reader dynamic.ResourceInterface = client.Resource(objectType.GVR())
	if namespace != "" {
		reader = client.Resource(objectType.GVR()).Namespace(namespace)
	}
	if _, err := reader.Get(context.Background(), name, metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			return false
		}
		t.Fatalf("read %s/%s: %v", namespace, name, err)
	}
	return true
}

// ownedComponent is one SystemComponent manifest owned by the install scope.
func ownedComponent(name string, version string) map[string]any {
	annotations := map[string]any{}
	if version != "" {
		annotations["example.test/version"] = version
	}
	return object("SystemComponent", "", name,
		map[string]any{markers.ManagedBy: write.ManagedByValue, markers.OwnerUID: "install-1"},
		annotations)
}

// TestPlanRequest__announces_creates_updates_and_deletes_without_writing covers
// KOSD-TC-35 and C-62: the plan names the three deviation classes and leaves the
// cluster untouched.
func TestPlanRequest__announces_creates_updates_and_deletes_without_writing(t *testing.T) {
	kept := ownedComponent("kept", "v1")
	kept["status"] = map[string]any{"phase": "Ready"}
	dropped := ownedComponent("dropped", "")
	source := &fakeSource{objects: []ObservedObject{observe(kept), observe(dropped)}}
	server := planFlowServer(t, source, nil)
	server.dynamic = seededSetDynamic(t, kept, dropped)

	request := SetRequest{
		Scope:   &Scope{OwnerUID: "install-1"},
		Objects: []map[string]any{ownedComponent("fresh", "v1"), ownedComponent("kept", "v2")},
	}
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/plan-requests", setBody(t, request))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	plan := decodePlan(t, recorder)
	if creates := plannedNames(plan.Create); len(creates) != 1 || creates[0] != "fresh" {
		t.Fatalf("create = %v, want fresh", creates)
	}
	if len(plan.Update) != 1 || plan.Update[0].Ref.Name != "kept" {
		t.Fatalf("update = %+v, want kept", plan.Update)
	}
	if deletes := plannedNames(plan.Delete); len(deletes) != 1 || deletes[0] != "dropped" {
		t.Fatalf("delete = %v, want dropped", deletes)
	}
	if plan.Summary != "计划创建 1 个对象，更新 1 个对象，删除 1 个对象" {
		t.Fatalf("summary = %q, want the three-class render", plan.Summary)
	}

	componentType := kernelTypeOf(t, "SystemComponent")
	if objectExists(t, server.dynamic, componentType, "", "fresh") {
		t.Fatal("the plan wrote the create it announced")
	}
	stored := dynamicObject(t, server.dynamic, componentType, "", "kept")
	if version := nestedText(stored.Object, "metadata", "annotations", "example.test/version"); version != "v1" {
		t.Fatalf("planned update landed on the stored object: %v", stored.Object)
	}
}

// TestPlanRequestWithNoObjects__is_refused covers C-62: an empty set names no
// deviation, so it cannot be planned.
func TestPlanRequestWithNoObjects__is_refused(t *testing.T) {
	server := planFlowServer(t, &fakeSource{}, nil)
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/plan-requests", []byte(`{"objects":[]}`))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want invalid_field", failure)
	}
}

// TestPlanRequestWithAnUnservedKind__answers_capability_missing covers C-19: a
// set cannot plan a class no active extension declares.
func TestPlanRequestWithAnUnservedKind__answers_capability_missing(t *testing.T) {
	server := planFlowServer(t, &fakeSource{}, nil)
	body := `{"objects":[{"apiVersion":"example.test/v1","kind":"Widget",` +
		`"metadata":{"name":"gpu"},"spec":{}}]}`
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/plan-requests", []byte(body))
	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusUnprocessableEntity, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeCapabilityMissing {
		t.Fatalf("failure = %+v, want capability_missing", failure)
	}
	if failure.Object == nil || failure.Object.Kind != "Widget" || failure.Object.Name != "gpu" {
		t.Fatalf("failure object = %+v, want the Widget identity", failure.Object)
	}
}

// TestApplyRequest__executes_exactly_the_plan_it_announced covers KOSD-TC-35,
// C-12 and C-62: an accepted set reaches its terminal state asynchronously, and
// the writes it performs are the creates, updates and deletes the plan named.
func TestApplyRequest__executes_exactly_the_plan_it_announced(t *testing.T) {
	kept := ownedComponent("kept", "v1")
	kept["status"] = map[string]any{"phase": "Ready"}
	dropped := ownedComponent("dropped", "")
	source := &fakeSource{objects: []ObservedObject{observe(kept), observe(dropped)}}
	server := planFlowServer(t, source, nil)
	server.dynamic = seededSetDynamic(t, kept, dropped)

	request := SetRequest{
		Scope:   &Scope{OwnerUID: "install-1"},
		Objects: []map[string]any{ownedComponent("fresh", "v1"), ownedComponent("kept", "v2")},
	}
	body := setBody(t, request)

	planned := routingCall(t, server, http.MethodPost, "/api/v1/plan-requests", body)
	if planned.Code != http.StatusOK {
		t.Fatalf("plan status = %d; body %s", planned.Code, planned.Body)
	}
	wantPlan := decodePlan(t, planned)

	applied := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", body)
	if applied.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d, want %d; body %s", applied.Code, http.StatusAccepted, applied.Body)
	}
	answer := struct {
		Accepted bool            `json:"accepted"`
		Ref      json.RawMessage `json:"ref"`
		Plan     *Plan           `json:"plan"`
	}{}
	if err := json.Unmarshal(applied.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the apply answer %q: %v", applied.Body, err)
	}
	if !answer.Accepted {
		t.Fatalf("apply answer = %s, want acceptance", applied.Body)
	}
	if len(answer.Ref) != 0 {
		t.Fatalf("apply names objects through the plan, not a ref: %s", answer.Ref)
	}
	if answer.Plan == nil {
		t.Fatalf("apply answer carries no plan: %s", applied.Body)
	}
	if len(answer.Plan.Create) != len(wantPlan.Create) || !setContains(plannedNames(answer.Plan.Create), "fresh") {
		t.Fatalf("apply creates = %v, plan announced %v", plannedNames(answer.Plan.Create), plannedNames(wantPlan.Create))
	}
	if len(answer.Plan.Update) != 1 || answer.Plan.Update[0].Ref.Name != "kept" {
		t.Fatalf("apply updates = %+v, want kept", answer.Plan.Update)
	}
	if len(answer.Plan.Delete) != 1 || answer.Plan.Delete[0].Ref.Name != "dropped" {
		t.Fatalf("apply deletes = %+v, want dropped", answer.Plan.Delete)
	}

	componentType := kernelTypeOf(t, "SystemComponent")
	waitUntil(t, "the accepted set to finish", func() bool {
		return objectExists(t, server.dynamic, componentType, "", "fresh") &&
			!objectExists(t, server.dynamic, componentType, "", "dropped")
	})

	created := dynamicObject(t, server.dynamic, componentType, "", "fresh")
	if created.GetLabels()[markers.ManagedBy] != write.ManagedByValue {
		t.Fatalf("created labels = %v, want the creation marker", created.GetLabels())
	}

	updated := dynamicObject(t, server.dynamic, componentType, "", "kept")
	if version := nestedText(updated.Object, "metadata", "annotations", "example.test/version"); version != "v2" {
		t.Fatalf("updated annotation = %q, want v2", version)
	}
	if phase := nestedText(updated.Object, "status", "phase"); phase != "Ready" {
		t.Fatalf("status = %q, want the stored status kept", phase)
	}
	if label := updated.GetLabels()[markers.OwnerUID]; label != "install-1" {
		t.Fatalf("labels = %v, want the stored attribution kept", updated.GetLabels())
	}
}

// TestApplyRequestWithAFullDisk__is_refused_before_any_write covers C-56: a
// full backing disk blocks a set that would create a volume, and nothing of the
// accepted set is written.
func TestApplyRequestWithAFullDisk__is_refused_before_any_write(t *testing.T) {
	server := planFlowServer(t, &fakeSource{}, func(config *Config) {
		config.StorageCapacity = planStorage{full: true, reason: "the backing disk is full"}
	})
	request := SetRequest{Objects: []map[string]any{object("Volume", "default", "data", nil, nil)}}

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", setBody(t, request))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusServiceUnavailable, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeStorageFull || !failure.RequiresUserAction {
		t.Fatalf("failure = %+v, want a storage_full failure", failure)
	}
	if objectExists(t, server.dynamic, kernelTypeOf(t, "Volume"), "default", "data") {
		t.Fatal("the refused apply wrote the volume")
	}
}

// TestApplyRequestRefusedByTheSeam__records_the_refusal_and_writes_nothing
// covers C-14 and C-62: a plan records nothing, while an apply is a write
// request whose refusal is visible in the trail.
func TestApplyRequestRefusedByTheSeam__records_the_refusal_and_writes_nothing(t *testing.T) {
	trail := &planTrail{}
	server := planFlowServer(t, &fakeSource{}, func(config *Config) {
		config.Authorizer = actionDenier{}
		config.Auditor = trail
	})
	request := SetRequest{Objects: []map[string]any{ownedComponent("fresh", "v1")}}

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", setBody(t, request))
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodePermissionDenied {
		t.Fatalf("failure = %+v, want permission_denied", failure)
	}
	if objectExists(t, server.dynamic, kernelTypeOf(t, "SystemComponent"), "", "fresh") {
		t.Fatal("the refused apply wrote the object")
	}
	if len(trail.records) != 1 || trail.records[0].Result != ResultRejected ||
		trail.records[0].Verb != string(VerbApply) || trail.records[0].Object.Name != "fresh" {
		t.Fatalf("audit rows = %+v, want one rejected apply of fresh", trail.records)
	}
}
