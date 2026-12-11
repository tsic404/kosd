package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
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

// planVolumeMove builds one accepted application update and moves the stored
// object under the executor, so a case can judge what the write did with a
// change that arrived after the plan.
func planVolumeMove(t *testing.T, move func(*unstructured.Unstructured)) (*Server, *Plan, []desiredObject, map[string]Grant, ObjectType) {
	t.Helper()
	ctx := context.Background()
	stored := storedVolumeApplication([]string{"cache"})
	stored["metadata"].(map[string]any)["resourceVersion"] = "7"
	definition := volumeDefinition([]string{"data"})
	source := &fakeSource{objects: []ObservedObject{observe(stored)}}
	server := planFlowServer(t, source, nil)
	server.dynamic = seededSetDynamic(t, stored, definition.Object)

	desired := applicationVolumesObject("one", nil)
	desired["spec"].(map[string]any)["config"] = map[string]any{"user": "next"}
	plan, desiredObjects, grants, failure := server.buildPlan(ctx, ctx, VerbApply, SetRequest{
		Objects: []map[string]any{desired},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Update) != 1 || plan.Update[0].Ref.Name != "one" {
		t.Fatalf("update = %v, want the one application update", plan.Update)
	}
	appType := kernelTypeOf(t, "Application")
	current, err := server.dynamic.Resource(appType.GVR()).Namespace("default").Get(ctx, "one", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored application: %v", err)
	}
	move(current)
	if _, err := server.dynamic.Resource(appType.GVR()).Namespace("default").Update(ctx, current, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("store the concurrent change: %v", err)
	}
	return server, plan, desiredObjects, grants, appType
}

// storedApplicationConfig reads the config field of one written application.
func storedApplicationConfig(t *testing.T, server *Server, appType ObjectType) (map[string]any, []string) {
	t.Helper()
	after, err := server.dynamic.Resource(appType.GVR()).Namespace("default").Get(context.Background(), "one", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the written application: %v", err)
	}
	config, _, err := unstructured.NestedMap(after.Object, "spec", "config")
	if err != nil {
		t.Fatalf("read the written config: %v", err)
	}
	volumes, _, err := unstructured.NestedStringSlice(after.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the written volume set: %v", err)
	}
	return config, volumes
}

// TestApplyExecution__RefusesAPlanTheStoredVolumeSetOutgrew covers C-05/C-59/
// C-60 on the desired-set path: another writer adds a volume name after the
// plan, so the set the write would land is not the set the decision judged. The
// executor refuses instead of inheriting that authorization, and nothing is
// written: the requested change is not applied and the added name stays.
func TestApplyExecution__RefusesAPlanTheStoredVolumeSetOutgrew(t *testing.T) {
	ctx := context.Background()
	moved := false
	server, plan, desiredObjects, grants, appType := planVolumeMove(t, func(current *unstructured.Unstructured) {
		spec, _, _ := unstructured.NestedMap(current.Object, "spec")
		spec["volumes"] = []any{"cache", "late"}
		if err := unstructured.SetNestedMap(current.Object, spec, "spec"); err != nil {
			t.Fatalf("write the added volume: %v", err)
		}
		current.SetResourceVersion("8")
		moved = true
	})
	if !moved {
		t.Fatal("the concurrent change was not made")
	}

	server.execute(ctx, plan, desiredObjects, grants)

	config, volumes := storedApplicationConfig(t, server, appType)
	if text(config["user"]) != "app" {
		t.Fatalf("config user = %v, want the stored value: the refused write landed", config["user"])
	}
	if want := []string{"cache", "late"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want the added %v kept", volumes, want)
	}
}

// TestApplyExecution__RefusesAPlanTheSameFieldMoved covers C-05: another writer
// changed the same field the request writes after the plan read the object, so
// the write is refused whole and neither copy is landed.
func TestApplyExecution__RefusesAPlanTheSameFieldMoved(t *testing.T) {
	ctx := context.Background()
	server, plan, desiredObjects, grants, appType := planVolumeMove(t, func(current *unstructured.Unstructured) {
		spec, _, _ := unstructured.NestedMap(current.Object, "spec")
		spec["config"] = map[string]any{"user": "theirs"}
		if err := unstructured.SetNestedMap(current.Object, spec, "spec"); err != nil {
			t.Fatalf("write the concurrent config: %v", err)
		}
		current.SetResourceVersion("8")
	})

	server.execute(ctx, plan, desiredObjects, grants)

	config, volumes := storedApplicationConfig(t, server, appType)
	if text(config["user"]) != "theirs" {
		t.Fatalf("config user = %v, want the concurrent value kept: the stale plan overwrote it", config["user"])
	}
	if want := []string{"cache"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want the stored %v kept", volumes, want)
	}
}

// TestApplyExecution__LandsTheRequestWhenTheMoveTouchesAnotherField covers the
// other side of C-05: a concurrent change to a field the request does not write
// neither refuses the write nor is lost, so the requested configuration lands
// and the other writer's field survives.
func TestApplyExecution__LandsTheRequestWhenTheMoveTouchesAnotherField(t *testing.T) {
	ctx := context.Background()
	server, plan, desiredObjects, grants, appType := planVolumeMove(t, func(current *unstructured.Unstructured) {
		spec, _, _ := unstructured.NestedMap(current.Object, "spec")
		spec["resources"] = map[string]any{"requests": map[string]any{"cpu": "500m"}}
		if err := unstructured.SetNestedMap(current.Object, spec, "spec"); err != nil {
			t.Fatalf("write the concurrent resources: %v", err)
		}
		current.SetResourceVersion("8")
	})

	server.execute(ctx, plan, desiredObjects, grants)

	config, volumes := storedApplicationConfig(t, server, appType)
	if text(config["user"]) != "next" {
		t.Fatalf("config user = %v, want the requested value written", config["user"])
	}
	after, err := server.dynamic.Resource(appType.GVR()).Namespace("default").Get(ctx, "one", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the written application: %v", err)
	}
	if cpu, _, _ := unstructured.NestedString(after.Object, "spec", "resources", "requests", "cpu"); cpu != "500m" {
		t.Fatalf("concurrent cpu = %q, want the other writer's value kept", cpu)
	}
	if want := []string{"cache"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want the stored %v kept", volumes, want)
	}
}

// TestApplyExecution__RefusesAnInstallWhoseVolumeConflictAppeared covers C-122's
// commit-side re-judgement: the plan admitted a default volume name, a volume
// with that name appeared before the write, so the write refuses the install
// instead of landing it. The accepted plan does not reserve the name.
func TestApplyExecution__RefusesAnInstallWhoseVolumeConflictAppeared(t *testing.T) {
	ctx := context.Background()
	definition := volumeDefinition([]string{"data"})
	source := &fakeSource{}
	server := planFlowServer(t, source, nil)
	server.dynamic = seededSetDynamic(t, definition.Object)

	plan, desiredObjects, grants, failure := server.buildPlan(ctx, ctx, VerbApply, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", nil)},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "two" {
		t.Fatalf("create = %v, want the application", plan.Create)
	}

	// The name the plan left free now names an existing volume.
	source.objects = append(source.objects, observe(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"mobility": "cluster-movable"},
	}))

	server.execute(ctx, plan, desiredObjects, grants)
	if objectExists(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "two") {
		t.Fatal("the write landed an install whose default volume became a conflict")
	}
}

// installPlan builds one accepted set create that names the data volume
// explicitly against the given owner, and answers the source so a case can move
// the volume after the plan.
func installPlan(t *testing.T, owner string) (*Server, *fakeSource, *Plan, []desiredObject, map[string]Grant) {
	t.Helper()
	ctx := context.Background()
	volume := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"owner": owner, "mobility": "cluster-movable"},
	}
	source := &fakeSource{objects: []ObservedObject{observe(volume)}}
	server := planFlowServer(t, source, nil)
	server.dynamic = seededSetDynamic(t, volumeDefinition([]string{"data"}).Object)
	plan, desiredObjects, grants, failure := server.buildPlan(ctx, ctx, VerbApply, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", []string{"data"})},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "two" {
		t.Fatalf("create = %v, want the application", plan.Create)
	}
	return server, source, plan, desiredObjects, grants
}

// TestApplyExecution__RefusesACreateWhoseVolumeOwnerMoved covers C-59/C-60 on
// the accepted set write: the volume the plan's decision judged changes hands
// before the executor writes, so the stored grant no longer describes the
// objects and the install is refused instead of landing.
func TestApplyExecution__RefusesACreateWhoseVolumeOwnerMoved(t *testing.T) {
	ctx := context.Background()
	server, source, plan, desiredObjects, grants := installPlan(t, "alice")

	// Another session transfers the volume before the accepted write runs.
	source.objects[0] = observe(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"owner": "bob", "mobility": "cluster-movable"},
	})

	server.execute(ctx, plan, desiredObjects, grants)
	if objectExists(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "two") {
		t.Fatal("the write landed an install whose volume authority moved")
	}
}

// TestApplyExecution__LandsTheCreateWhenTheVolumeAuthorityHolds covers the other
// side: the volume still has the owner the decision judged, so the accepted write
// lands with the requested volume set.
func TestApplyExecution__LandsTheCreateWhenTheVolumeAuthorityHolds(t *testing.T) {
	ctx := context.Background()
	server, _, plan, desiredObjects, grants := installPlan(t, "alice")

	server.execute(ctx, plan, desiredObjects, grants)
	if !objectExists(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "two") {
		t.Fatal("the write skipped an install whose volume authority still holds")
	}
	appType := kernelTypeOf(t, "Application")
	stored, err := server.dynamic.Resource(appType.GVR()).Namespace("default").Get(ctx, "two", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the created application: %v", err)
	}
	volumes, _, err := unstructured.NestedStringSlice(stored.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want %v", volumes, want)
	}
}

// movingOwnerSource transfers one volume to another owner after a chosen number
// of reads, so a case can land the transfer inside the plan's own reads.
type movingOwnerSource struct {
	*fakeSource
	name  string
	after int
	to    string
	reads int
}

// Get implements ObjectSource.
func (s *movingOwnerSource) Get(ctx context.Context, objectType ObjectType, namespace, name string) (ObservedObject, error) {
	observed, err := s.fakeSource.Get(ctx, objectType, namespace, name)
	if err != nil || objectType.Kind != "Volume" || name != s.name {
		return observed, err
	}
	// The read that lands the transfer still answers with the state it read; the
	// stored object changes for the reads after it.
	answer := ObservedObject{Object: runtime.DeepCopyJSON(observed.Object), ObservedAt: observed.ObservedAt}
	s.reads++
	if s.reads == s.after {
		for index := range s.fakeSource.objects {
			stored := s.fakeSource.objects[index].Object
			if text(stored["kind"]) != "Volume" || nestedText(stored, "metadata", "name") != name {
				continue
			}
			spec, _ := stored["spec"].(map[string]any)
			spec["owner"] = s.to
		}
	}
	return answer, err
}

// volumeOwnerAuthorizer judges the volume references of a write the way the
// access policy does: the named volumes have to belong to the session.
type volumeOwnerAuthorizer struct {
	source  ObjectSource
	session string
}

// Decide implements Authorizer.
func (a volumeOwnerAuthorizer) Decide(ctx context.Context, request Request) (Grant, error) {
	object := &unstructured.Unstructured{Object: request.Object}
	names, failure := volumeNamesOfObject(object)
	if failure != nil {
		return Grant{}, errors.New("the volume set cannot be read")
	}
	volumeType, _ := kernelType("Volume")
	namespace := nestedText(request.Object, "spec", "namespace")
	for _, name := range names {
		observed, err := a.source.Get(ctx, volumeType, namespace, name)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return Grant{}, err
		}
		if nestedText(observed.Object, "spec", "owner") != a.session {
			return Grant{}, errors.New("the session may not reference the volume " + name)
		}
	}
	return Grant{}, nil
}

// TestPlan__RefusesAVolumeTransferInsideTheDecision covers the window between
// the authority snapshot and the decision that judges it: a transfer that lands
// between those reads is either seen by the decision (refused here) or kept by
// the snapshot (refused at the write), so no plan can carry the old grant past
// the transfer (C-59, C-60).
func TestPlan__RefusesAVolumeTransferInsideTheDecision(t *testing.T) {
	ctx := context.Background()
	volume := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"owner": "alice", "mobility": "cluster-movable"},
	}
	source := &movingOwnerSource{
		fakeSource: &fakeSource{objects: []ObservedObject{observe(volume)}},
		name:       "data",
		after:      2,
		to:         "bob",
	}
	server := planFlowServer(t, source, func(config *Config) {
		config.Authorizer = volumeOwnerAuthorizer{source: source, session: "alice"}
	})
	server.dynamic = seededSetDynamic(t, volumeDefinition([]string{"data"}).Object)

	plan, desiredObjects, grants, failure := server.buildPlan(ctx, ctx, VerbApply, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", []string{"data"})},
	})
	if failure == nil {
		t.Fatalf("the plan accepted a volume that changed hands inside the decision: %v", plan.Create)
	}
	if failure.Code != CodePermissionDenied {
		t.Fatalf("failure = %+v, want the transfer refused as a permission answer", failure)
	}
	_ = grants
	_ = desiredObjects
	if objectExists(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "two") {
		t.Fatal("a refused plan wrote the application")
	}
}

// TestPlan__AdmitsTheSameVolumeWhenNoTransferHappens is the control of the
// window case: the owner the snapshot read is the owner the decision judged, so
// the plan is accepted and its write lands.
func TestPlan__AdmitsTheSameVolumeWhenNoTransferHappens(t *testing.T) {
	ctx := context.Background()
	volume := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"owner": "alice", "mobility": "cluster-movable"},
	}
	source := &movingOwnerSource{
		fakeSource: &fakeSource{objects: []ObservedObject{observe(volume)}},
		name:       "data",
		after:      0,
		to:         "bob",
	}
	server := planFlowServer(t, source, func(config *Config) {
		config.Authorizer = volumeOwnerAuthorizer{source: source, session: "alice"}
	})
	server.dynamic = seededSetDynamic(t, volumeDefinition([]string{"data"}).Object)

	plan, desiredObjects, grants, failure := server.buildPlan(ctx, ctx, VerbApply, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", []string{"data"})},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 1 {
		t.Fatalf("create = %v, want the application", plan.Create)
	}
	server.execute(ctx, plan, desiredObjects, grants)
	if !objectExists(t, server.dynamic, kernelTypeOf(t, "Application"), "default", "two") {
		t.Fatal("the accepted plan did not write the application")
	}
}
