package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// TestMaskSensitiveReplacesMarkedValues covers C-31/C-32: a config value the
// definition marks sensitive is masked before a projection leaves the API, and
// the stored object keeps its value.
func TestMaskSensitiveReplacesMarkedValues(t *testing.T) {
	definition := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "ApplicationDefinition",
		"metadata":   map[string]any{"name": "db"},
		"spec": map[string]any{"config": []any{
			map[string]any{"name": "password", "type": "string", "sensitive": true},
			map[string]any{"name": "user", "type": "string"},
		}},
	}}
	server := &Server{dynamic: &writeRecorder{current: definition}}
	object := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "one", "namespace": "default"},
		"spec": map[string]any{
			"definitionRef": "db",
			"config":        map[string]any{"password": "hunter2", "user": "app"},
		},
	}

	masked, failure := server.maskSensitive(context.Background(), "Application", object)
	if failure != nil {
		t.Fatalf("mask: %v", failure)
	}
	config, _, _ := unstructured.NestedMap(masked, "spec", "config")
	if config["password"] != "***" {
		t.Fatalf("sensitive value = %v, want the mask", config["password"])
	}
	if config["user"] != "app" {
		t.Fatalf("ordinary value = %v, want it readable", config["user"])
	}
	original, _, _ := unstructured.NestedMap(object, "spec", "config")
	if original["password"] != "hunter2" {
		t.Fatalf("masking changed the observed object: %v", original["password"])
	}
}

// sensitiveDefinition is a valid application definition with one sensitive
// config field (C-31, C-32).
func sensitiveDefinition() *unstructured.Unstructured {
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "db"},
		Spec: v1beta1.ApplicationDefinitionSpec{
			Package: v1beta1.PackageIdentity{Version: "1.0.0"},
			Config: []v1beta1.ConfigField{
				{Name: "password", Type: "string", Sensitive: true},
				{Name: "user", Type: "string"},
			},
			Template: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
		},
	}
	digest, err := app.DefinitionDigest(definition.Spec)
	if err != nil {
		panic(err)
	}
	definition.Spec.Package.Digest = digest
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: document}
}

// storedApplication is one stored application carrying a sensitive value.
func storedApplication() map[string]any {
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "one", "namespace": "default", "resourceVersion": "7"},
		"spec": map[string]any{
			"definitionRef": "db",
			"namespace":     "apps",
			"config":        map[string]any{"password": "hunter2", "user": "app"},
		},
	}
}

// sensitiveServer serves one stored application and its definition.
func sensitiveServer() *Server {
	return &Server{
		source:     &fakeSource{objects: []ObservedObject{observe(storedApplication())}},
		dynamic:    &writeRecorder{current: sensitiveDefinition()},
		authorizer: AllowAll{},
		now:        time.Now,
		log:        slog.New(slog.DiscardHandler),
	}
}

// TestPlanMasksSensitiveConfigDiff covers C-31 on the plan/apply path: a stored
// sensitive value never comes back through Plan.Update[].Changes.
func TestPlanMasksSensitiveConfigDiff(t *testing.T) {
	server := sensitiveServer()
	plan, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{{
			"apiVersion": api.Group + "/v1beta1",
			"kind":       "Application",
			"metadata":   map[string]any{"name": "one", "namespace": "default"},
			"spec": map[string]any{
				"definitionRef": "db",
				"namespace":     "apps",
				"config":        map[string]any{"password": "newpass", "user": "app2"},
			},
		}},
	})
	if failure != nil {
		t.Fatalf("plan: %v", failure)
	}
	if len(plan.Update) != 1 {
		t.Fatalf("plan updates = %d, want 1", len(plan.Update))
	}
	changes := make(map[string]Change, len(plan.Update[0].Changes))
	for _, change := range plan.Update[0].Changes {
		changes[change.Path] = change
	}
	password, found := changes["spec.config.password"]
	if !found {
		t.Fatalf("the plan does not report the sensitive field change: %v", plan.Update[0].Changes)
	}
	if password.From != "***" || password.To != "***" {
		t.Fatalf("sensitive diff = %v -> %v, want the mask on both sides", password.From, password.To)
	}
	user, found := changes["spec.config.user"]
	if !found || user.From != "app" || user.To != "app2" {
		t.Fatalf("ordinary diff = %v, want the submitted values", user)
	}
}

// TestConflictErrorMasksSensitiveCurrent covers C-31 on the 409 path: the
// conflict answer carries the stored object, so its sensitive config is masked.
func TestConflictErrorMasksSensitiveCurrent(t *testing.T) {
	server := sensitiveServer()
	objectType, ok := kernelType("Application")
	if !ok {
		t.Fatal("Application is not a kernel kind")
	}
	ref := ObjectRef{Group: api.Group, Kind: "Application", Namespace: "default", Name: "one"}
	failure := server.writeFailure(context.Background(), objectType,
		apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "applications"}, "one", errors.New("stale")), ref)
	if failure == nil || failure.Code != CodeConflict {
		t.Fatalf("failure = %v, want a conflict", failure)
	}
	config, _, _ := unstructured.NestedMap(failure.Current, "spec", "config")
	if config["password"] != "***" {
		t.Fatalf("conflict current.password = %v, want the mask", config["password"])
	}
	if config["user"] != "app" {
		t.Fatalf("conflict current.user = %v, want it readable", config["user"])
	}
}

// requestServer builds the API surface over the stored application and the
// given definition, so a case exercises the exit a client actually hits.
func requestServer(t *testing.T, definition *unstructured.Unstructured) *Server {
	t.Helper()
	server, err := New(Config{
		Dynamic: &writeRecorder{current: definition},
		Source:  &fakeSource{objects: []ObservedObject{observe(storedApplication())}},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	return server
}

// updateBody is the application write of the mask cases: it changes both config
// values, so the update passes the no-change check.
func updateBody(t *testing.T) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "one", "namespace": "default"},
		"spec": map[string]any{
			"definitionRef": "db",
			"namespace":     "apps",
			"config":        map[string]any{"password": "newpass", "user": "app2"},
		},
	})
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	return body
}

// assertMaskedConflict checks that a 409 carries the stored object with the
// sensitive value replaced and never the stored value itself (C-31).
func assertMaskedConflict(t *testing.T, recorder *httptest.ResponseRecorder) {
	t.Helper()
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusConflict, recorder.Body)
	}
	envelope := struct {
		Error *Error `json:"error"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode the failure: %v", err)
	}
	failure := envelope.Error
	if failure == nil {
		t.Fatalf("the response carries no failure envelope: %s", recorder.Body)
	}
	if failure.Code != CodeConflict {
		t.Fatalf("code = %q, want %q", failure.Code, CodeConflict)
	}
	config, _, _ := unstructured.NestedMap(failure.Current, "spec", "config")
	if config["password"] != "***" {
		t.Fatalf("conflict current.password = %v, want the mask", config["password"])
	}
	if config["user"] != "app" {
		t.Fatalf("conflict current.user = %v, want it readable", config["user"])
	}
	if strings.Contains(recorder.Body.String(), "hunter2") {
		t.Fatalf("the 409 body carries the stored sensitive value: %s", recorder.Body)
	}
}

// TestUpdatePreconditionConflictMasksSensitiveCurrent covers C-31 on the update
// exit: a stale If-Match answers with the stored object, masked.
func TestUpdatePreconditionConflictMasksSensitiveCurrent(t *testing.T) {
	server := requestServer(t, sensitiveDefinition())
	request := httptest.NewRequest(http.MethodPut, "/api/v1/resources/Application/one?namespace=default",
		bytes.NewReader(updateBody(t)))
	request.Header.Set("If-Match", "1")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	assertMaskedConflict(t, recorder)
}

// TestDeletePreconditionConflictMasksSensitiveCurrent covers C-31 on the delete
// exit: a stale If-Match answers with the stored object, masked.
func TestDeletePreconditionConflictMasksSensitiveCurrent(t *testing.T) {
	server := requestServer(t, sensitiveDefinition())
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/resources/Application/one?namespace=default", nil)
	request.Header.Set("If-Match", "1")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	assertMaskedConflict(t, recorder)
}

// TestGetMasksTheWholeConfigWhenTheDefinitionIsGone covers C-31 when the
// definition cannot resolve: the marked keys are unknown, so every config value
// is masked rather than read back (over-masking is the safe side).
func TestGetMasksTheWholeConfigWhenTheDefinitionIsGone(t *testing.T) {
	server := requestServer(t, nil)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/resources/Application/one?namespace=default", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	read := map[string]any{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &read); err != nil {
		t.Fatalf("decode the projection: %v", err)
	}
	for _, key := range []string{"password", "user"} {
		if got := nestedText(read, "object", "spec", "config", key); got != "***" {
			t.Fatalf("config.%s = %q, want the mask while the definition is missing", key, got)
		}
	}
	if strings.Contains(recorder.Body.String(), "hunter2") || strings.Contains(recorder.Body.String(), `"user":"app"`) {
		t.Fatalf("the projection carries a stored config value: %s", recorder.Body)
	}
}

// appliedApplication is one stored application whose applied baseline, preflight
// report and render repeat the sensitive value the spec keeps.
func appliedApplication() map[string]any {
	object := storedApplication()
	object["status"] = map[string]any{
		"applied": map[string]any{
			"config": map[string]any{"password": "hunter2", "user": "app"},
			"render": []any{map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"data":       map[string]any{"password": "hunter2", "user": "app"},
			}},
		},
		"upgrade": map[string]any{
			"configChanges": []any{
				map[string]any{"field": "password", "from": `"hunter2"`, "to": `"newpass"`},
				map[string]any{"field": "user", "from": `"app"`, "to": `"app2"`},
			},
		},
	}
	return object
}

// appliedRequestServer serves one stored application that carries an applied
// baseline, so a case exercises the exit a client actually hits.
func appliedRequestServer(t *testing.T, definition *unstructured.Unstructured) *Server {
	t.Helper()
	server, err := New(Config{
		Dynamic: &writeRecorder{current: definition},
		Source:  &fakeSource{objects: []ObservedObject{observe(appliedApplication())}},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	return server
}

// getApplication reads the stored application through the API exit.
func getApplication(t *testing.T, server *Server) (map[string]any, string) {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/resources/Application/one?namespace=default", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	read := map[string]any{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &read); err != nil {
		t.Fatalf("decode the projection: %v", err)
	}
	return read, recorder.Body.String()
}

// TestGetMasksTheAppliedBaseline covers KOSD-C-14 on the read path: the applied
// baseline keeps the resolved config and the manifests rendered from it, and
// the preflight report keeps the compared values, so none of them may answer a
// browser with the stored value.
func TestGetMasksTheAppliedBaseline(t *testing.T) {
	read, body := getApplication(t, appliedRequestServer(t, sensitiveDefinition()))
	for _, path := range [][]string{{"object", "spec", "config"}, {"object", "status", "applied", "config"}} {
		if got := nestedText(read, append(path, "password")...); got != "***" {
			t.Fatalf("%v.password = %q, want the mask", path, got)
		}
		if got := nestedText(read, append(path, "user")...); got != "app" {
			t.Fatalf("%v.user = %q, want it readable", path, got)
		}
	}
	render, found, _ := unstructured.NestedSlice(read, "object", "status", "applied", "render")
	if !found || len(render) != 1 {
		t.Fatalf("render = %v, want the manifest the baseline kept", render)
	}
	manifest, _ := render[0].(map[string]any)
	if got := nestedText(manifest, "data", "password"); got != "***" {
		t.Fatalf("rendered data.password = %q, want the mask", got)
	}
	changes, found, _ := unstructured.NestedSlice(read, "object", "status", "upgrade", "configChanges")
	if !found || len(changes) != 2 {
		t.Fatalf("configChanges = %v, want the preflight diff", changes)
	}
	for _, entry := range changes {
		change, _ := entry.(map[string]any)
		switch change["field"] {
		case "password":
			if change["from"] != "***" || change["to"] != "***" {
				t.Fatalf("sensitive change = %v, want the mask on both sides", change)
			}
		case "user":
			if change["from"] != `"app"` || change["to"] != `"app2"` {
				t.Fatalf("ordinary change = %v, want the compared values", change)
			}
		}
	}
	if strings.Contains(body, "hunter2") {
		t.Fatalf("the read carries the stored sensitive value: %s", body)
	}
}

// TestGetMasksEveryAppliedValueWhenTheDefinitionIsGone covers the same exit
// when the definition no longer resolves: the marked keys are unknown, so the
// spec and the applied baseline are both masked whole.
func TestGetMasksEveryAppliedValueWhenTheDefinitionIsGone(t *testing.T) {
	read, body := getApplication(t, appliedRequestServer(t, nil))
	for _, path := range [][]string{{"object", "spec", "config"}, {"object", "status", "applied", "config"}} {
		for _, key := range []string{"password", "user"} {
			if got := nestedText(read, append(path, key)...); got != "***" {
				t.Fatalf("%v.%s = %q, want the mask while the definition is missing", path, key, got)
			}
		}
	}
	if strings.Contains(body, "hunter2") || strings.Contains(body, `"user":"app"`) {
		t.Fatalf("the read carries a stored config value: %s", body)
	}
}

// TestPlanMasksEveryConfigDiffWhenTheDefinitionIsGone covers the plan side of
// the same hole: without a definition every config value in the diff is masked.
func TestPlanMasksEveryConfigDiffWhenTheDefinitionIsGone(t *testing.T) {
	server := planServer(storedApplication())
	server.dynamic = &writeRecorder{}
	plan, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{{
			"apiVersion": api.Group + "/v1beta1",
			"kind":       "Application",
			"metadata":   map[string]any{"name": "one", "namespace": "default"},
			"spec": map[string]any{
				"definitionRef": "db",
				"namespace":     "apps",
				"config":        map[string]any{"password": "newpass", "user": "app2"},
			},
		}},
	})
	if failure != nil {
		t.Fatalf("plan: %v", failure)
	}
	if len(plan.Update) != 1 {
		t.Fatalf("plan updates = %d, want 1", len(plan.Update))
	}
	for _, change := range plan.Update[0].Changes {
		if !strings.HasPrefix(change.Path, "spec.config.") {
			continue
		}
		if change.From != "***" || change.To != "***" {
			t.Fatalf("config diff %q = %v -> %v, want the mask on both sides", change.Path, change.From, change.To)
		}
	}
}

// storedComponent is one stored cluster-scoped object for the attribution cases.
func storedComponent(labels, annotations map[string]any) *unstructured.Unstructured {
	metadata := map[string]any{"name": "alpha", "resourceVersion": "7"}
	if labels != nil {
		metadata["labels"] = labels
	}
	if annotations != nil {
		metadata["annotations"] = annotations
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "SystemComponent",
		"metadata":   metadata,
	}}
}

// putComponent sends a PUT carrying the given body metadata and returns the
// answer with the recorder that saw the write.
func putComponent(t *testing.T, stored *unstructured.Unstructured, labels, annotations map[string]any) (*httptest.ResponseRecorder, *writeRecorder) {
	t.Helper()
	recorder := &writeRecorder{current: stored}
	server, err := New(Config{
		Dynamic: recorder,
		Source:  &fakeSource{objects: []ObservedObject{observe(stored.DeepCopy().Object)}},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	metadata := map[string]any{"name": "alpha"}
	if labels != nil {
		metadata["labels"] = labels
	}
	if annotations != nil {
		metadata["annotations"] = annotations
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "SystemComponent",
		"metadata":   metadata,
	})
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	request := httptest.NewRequest(http.MethodPut, "/api/v1/resources/SystemComponent/alpha", bytes.NewReader(body))
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response, recorder
}

// updateComponent sends a PUT whose body names only a plain label, so every
// marker on the submitted object has to come from the stored one.
func updateComponent(t *testing.T, stored *unstructured.Unstructured) *unstructured.Unstructured {
	t.Helper()
	response, recorder := putComponent(t, stored, map[string]any{"example.test/tier": "web"}, nil)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if recorder.submitted == nil {
		t.Fatal("the update was never submitted")
	}
	if got := recorder.submitted.GetLabels()["example.test/tier"]; got != "web" {
		t.Fatalf("submitted tier = %q, want the body's label", got)
	}
	return recorder.submitted
}

// TestUpdateKeepsStoredAttribution covers C-02 on the update path: every
// attribution marker the stored object carries survives a body that omits it,
// and an unmanaged object is not adopted by a plain write.
func TestUpdateKeepsStoredAttribution(t *testing.T) {
	const adoptedAt = "2026-01-02T03:04:05Z"
	cases := []struct {
		name        string
		labels      map[string]any
		annotations map[string]any
		want        markers.Attribution
	}{
		{name: "a managed object stays managed", labels: map[string]any{markers.ManagedBy: write.ManagedByValue}, want: markers.AttributionManaged},
		{name: "an unmanaged object stays unmanaged", want: markers.AttributionUnmanaged},
		{
			name:        "an adopted object stays adopted",
			labels:      map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
			annotations: map[string]any{markers.AdoptedAt: adoptedAt},
			want:        markers.AttributionAdopted,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			submitted := updateComponent(t, storedComponent(test.labels, test.annotations))
			attribution, err := markers.AttributionOf(submitted.GetLabels())
			if err != nil {
				t.Fatalf("submitted attribution is unreadable: %v", err)
			}
			if attribution != test.want {
				t.Fatalf("submitted attribution = %q, want %q", attribution, test.want)
			}
			if test.want != markers.AttributionAdopted {
				return
			}
			if got := submitted.GetLabels()[markers.AdoptedBy]; got != "alice" {
				t.Fatalf("submitted adopted-by = %q, want the stored marker", got)
			}
			if got := submitted.GetLabels()[markers.AdoptionReason]; got != "confirmed" {
				t.Fatalf("submitted adoption-reason = %q, want the stored marker", got)
			}
			if got := submitted.GetAnnotations()[markers.AdoptedAt]; got != adoptedAt {
				t.Fatalf("submitted adopted-at = %q, want %q", got, adoptedAt)
			}
			if err := write.Admit(write.Request{
				Subject: write.SubjectBackupReconciler,
				Object:  write.RefOf(submitted),
				Verb:    write.VerbApply,
				Parts:   []write.Part{write.PartStatus},
				Current: submitted,
			}); err != nil {
				t.Fatalf("the reconciler was denied a status write on the adopted object: %v", err)
			}
		})
	}
}

// TestUpdateKeepsTheDeclinedMarker covers C-02 on the update path: declining is
// the user's decision, so a plain edit does not erase it.
func TestUpdateKeepsTheDeclinedMarker(t *testing.T) {
	submitted := updateComponent(t, storedComponent(map[string]any{markers.Declined: "true"}, nil))
	if got := submitted.GetLabels()[markers.Declined]; got != "true" {
		t.Fatalf("submitted declined = %q, want the stored marker", got)
	}
	if got := submitted.GetLabels()[markers.ManagedBy]; got != "" {
		t.Fatalf("submitted managed-by = %q, want none", got)
	}
}

// TestUpdateRefusesAMarkerItCannotKeep covers C-02's edge: a body that names an
// attribution key cannot rewrite the stored record or grant an attribution, and
// a refused write leaves the object alone.
func TestUpdateRefusesAMarkerItCannotKeep(t *testing.T) {
	const adoptedAt = "2026-01-02T03:04:05Z"
	adopted := func() *unstructured.Unstructured {
		return storedComponent(
			map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
			map[string]any{markers.AdoptedAt: adoptedAt},
		)
	}
	cases := []struct {
		name   string
		stored *unstructured.Unstructured
		labels map[string]any
		want   string
	}{
		{name: "a rewritten adoption record is refused", stored: adopted(), labels: map[string]any{markers.AdoptedBy: "bob"}, want: markers.AdoptedBy},
		{name: "a conflicting attribution is refused", stored: adopted(), labels: map[string]any{markers.ManagedBy: write.ManagedByValue}, want: markers.ManagedBy},
		{name: "an unattributed object cannot be granted an attribution", stored: storedComponent(nil, nil), labels: map[string]any{markers.ManagedBy: write.ManagedByValue}, want: "归属状态"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			response, recorder := putComponent(t, test.stored, test.labels, nil)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusBadRequest, response.Body)
			}
			if recorder.submitted != nil {
				t.Fatal("a refused update wrote the object")
			}
			if !strings.Contains(response.Body.String(), test.want) {
				t.Fatalf("body %s does not name %q", response.Body, test.want)
			}
		})
	}
}

// TestUpdateAcceptsACompleteRoundTrip covers C-02's other edge: a body carrying
// the stored markers unchanged is accepted and reports no change.
func TestUpdateAcceptsACompleteRoundTrip(t *testing.T) {
	const adoptedAt = "2026-01-02T03:04:05Z"
	stored := storedComponent(
		map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
		map[string]any{markers.AdoptedAt: adoptedAt},
	)
	response, recorder := putComponent(t, stored,
		map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
		map[string]any{markers.AdoptedAt: adoptedAt})
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	var answer struct {
		Accepted   bool `json:"accepted"`
		Idempotent bool `json:"idempotent"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if !answer.Accepted || !answer.Idempotent {
		t.Fatalf("answer = %+v, want an idempotent acceptance", answer)
	}
	if recorder.submitted != nil {
		t.Fatal("an unchanged round trip rewrote the object")
	}
}

// TestPlanStampsAttributionOnlyForCreatedObjects covers C-02 on the set path: a
// create gets the creator's marker, a managed object keeps its own, and an
// unmanaged object is not adopted.
func TestPlanStampsAttributionOnlyForCreatedObjects(t *testing.T) {
	server := planServer(
		object("SystemComponent", "", "managed", map[string]any{markers.ManagedBy: write.ManagedByValue}, nil),
		object("SystemComponent", "", "plain", nil, nil),
	)
	plan, desired, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{
			object("SystemComponent", "", "managed", nil, nil),
			object("SystemComponent", "", "plain", map[string]any{"example.test/tier": "web"}, nil),
			object("SystemComponent", "", "fresh", nil, nil),
		},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "fresh" {
		t.Fatalf("create = %v, want fresh", plan.Create)
	}
	if len(plan.Update) != 1 || plan.Update[0].Ref.Name != "plain" {
		t.Fatalf("update = %v, want plain only", plan.Update)
	}
	for _, change := range plan.Update[0].Changes {
		if change.Path == "metadata.labels."+markers.ManagedBy {
			t.Fatalf("the plan reports an attribution change on an unmanaged object: %v", plan.Update[0].Changes)
		}
	}
	if len(plan.Warnings) != 1 || plan.Warnings[0].Object == nil || plan.Warnings[0].Object.Name != "fresh" {
		t.Fatalf("warnings = %v, want the create warning for fresh only", plan.Warnings)
	}
	attribution := make(map[string]string, len(desired))
	for _, item := range desired {
		attribution[item.Ref.Name] = item.Object.GetLabels()[markers.ManagedBy]
	}
	if attribution["fresh"] != write.ManagedByValue {
		t.Fatalf("created object attribution = %q, want %q", attribution["fresh"], write.ManagedByValue)
	}
	if attribution["managed"] != write.ManagedByValue {
		t.Fatalf("managed object attribution = %q, want the stored marker", attribution["managed"])
	}
	if attribution["plain"] != "" {
		t.Fatalf("unmanaged object attribution = %q, want none", attribution["plain"])
	}
}

// TestPlanKeepsStoredAttribution covers C-02 on the set path: the preview keeps
// every attribution and decline marker the stored object carries, so the plan
// and the apply agree on the submitted object.
func TestPlanKeepsStoredAttribution(t *testing.T) {
	const adoptedAt = "2026-01-02T03:04:05Z"
	server := planServer(
		object("SystemComponent", "", "adopted",
			map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
			map[string]any{markers.AdoptedAt: adoptedAt}),
		object("SystemComponent", "", "declined", map[string]any{markers.Declined: "true"}, nil),
		object("SystemComponent", "", "roundtrip",
			map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
			map[string]any{markers.AdoptedAt: adoptedAt}),
	)
	plan, desired, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{
			object("SystemComponent", "", "adopted", map[string]any{"example.test/tier": "web"}, nil),
			object("SystemComponent", "", "declined", map[string]any{"example.test/tier": "web"}, nil),
			object("SystemComponent", "", "roundtrip",
				map[string]any{markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed"},
				map[string]any{markers.AdoptedAt: adoptedAt}),
		},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Update) != 2 {
		t.Fatalf("update = %v, want both objects", plan.Update)
	}
	for _, update := range plan.Update {
		if update.Ref.Name == "roundtrip" {
			t.Fatalf("the plan reports a change for an unchanged round trip: %v", update.Changes)
		}
		if len(update.Changes) != 1 || update.Changes[0].Path != "metadata.labels.example.test/tier" {
			t.Fatalf("changes for %s = %v, want only the body's label", update.Ref.Name, update.Changes)
		}
	}
	for _, item := range desired {
		switch item.Ref.Name {
		case "adopted":
			if got := item.Object.GetLabels()[markers.AdoptedBy]; got != "alice" {
				t.Fatalf("planned adopted-by = %q, want the stored marker", got)
			}
			if got := item.Object.GetLabels()[markers.AdoptionReason]; got != "confirmed" {
				t.Fatalf("planned adoption-reason = %q, want the stored marker", got)
			}
			if got := item.Object.GetAnnotations()[markers.AdoptedAt]; got != adoptedAt {
				t.Fatalf("planned adopted-at = %q, want %q", got, adoptedAt)
			}
		case "declined":
			if got := item.Object.GetLabels()[markers.Declined]; got != "true" {
				t.Fatalf("planned declined = %q, want the stored marker", got)
			}
		}
	}

	_, _, _, failure = server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{
			object("SystemComponent", "", "adopted", map[string]any{markers.AdoptedBy: "bob"}, nil),
		},
	})
	if failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want the plan to refuse a rewritten adoption record", failure)
	}
}

// TestCreateOfAnExistingAttributedObjectStaysIdempotent covers C-12/C-02: a
// repeated create compares against the attribution the stored object already
// carries, so it neither conflicts nor rewrites the marker.
func TestCreateOfAnExistingAttributedObjectStaysIdempotent(t *testing.T) {
	stored := storedComponent(map[string]any{markers.ManagedBy: write.ManagedByValue}, nil)
	recorder := &writeRecorder{current: stored}
	server, err := New(Config{
		Dynamic: recorder,
		Source:  &fakeSource{objects: []ObservedObject{observe(stored.DeepCopy().Object)}},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "SystemComponent",
		"metadata":   map[string]any{"name": "alpha"},
	})
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources/SystemComponent", bytes.NewReader(body))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	var answer struct {
		Accepted   bool `json:"accepted"`
		Idempotent bool `json:"idempotent"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if !answer.Accepted || !answer.Idempotent {
		t.Fatalf("answer = %+v, want an idempotent acceptance", answer)
	}
	if recorder.submitted != nil {
		t.Fatal("a repeated create wrote the object again")
	}
}

// refusingCatalogue judges one definition uninstallable, whatever the write.
type refusingCatalogue struct {
	definition string
	verdict    CatalogueVerdict
}

// JudgeInstall implements CatalogueInstall.
func (c refusingCatalogue) JudgeInstall(definition string) (CatalogueVerdict, bool) {
	if definition != c.definition {
		return CatalogueVerdict{}, false
	}
	return c.verdict, true
}

// installServer serves the stored application and its definition over a
// catalogue that judges the entry uninstallable.
func installServer(t *testing.T) *Server {
	t.Helper()
	server, err := New(Config{
		Dynamic: &writeRecorder{current: sensitiveDefinition()},
		Source:  &fakeSource{objects: []ObservedObject{observe(storedApplication())}},
		Catalogue: refusingCatalogue{
			definition: "db",
			verdict: CatalogueVerdict{
				Cause:   CatalogueRefusalCapability,
				Reason:  "缺少依赖：compute.gpu",
				Missing: []string{"compute.gpu"},
			},
		},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	return server
}

// applicationBody encodes one application write the stored definition accepts.
func applicationBody(t *testing.T, name, password, user string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec": map[string]any{
			"definitionRef": "db",
			"namespace":     "apps",
			"config":        map[string]any{"password": password, "user": user},
		},
	})
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	return body
}

// TestInstallJudgementAppliesOnlyToCreates checks that an entry judged
// uninstallable refuses a create and leaves an existing application writable: an
// installed object follows C-33's pending rule, and C-34's preflight refuses only
// irreversible upgrades (C-24, C-31).
func TestInstallJudgementAppliesOnlyToCreates(t *testing.T) {
	server := installServer(t)

	create := httptest.NewRequest(http.MethodPost, "/api/v1/resources/Application?namespace=default",
		bytes.NewReader(applicationBody(t, "two", "hunter2", "app")))
	refused := httptest.NewRecorder()
	server.Handler().ServeHTTP(refused, create)
	if refused.Code != http.StatusUnprocessableEntity {
		t.Fatalf("create = %d, want %d; body %s", refused.Code, http.StatusUnprocessableEntity, refused.Body)
	}
	envelope := struct {
		Error *Error `json:"error"`
	}{}
	if err := json.Unmarshal(refused.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode the refusal: %v", err)
	}
	if envelope.Error == nil || envelope.Error.Code != CodeCapabilityMissing || envelope.Error.Stage != StageCapability {
		t.Fatalf("refusal = %+v, want the missing capability", envelope.Error)
	}

	update := httptest.NewRequest(http.MethodPut, "/api/v1/resources/Application/one?namespace=default",
		bytes.NewReader(applicationBody(t, "one", "next", "app2")))
	update.Header.Set("If-Match", "7")
	accepted := httptest.NewRecorder()
	server.Handler().ServeHTTP(accepted, update)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("update = %d, want %d; body %s: an existing application is not an install",
			accepted.Code, http.StatusAccepted, accepted.Body)
	}
}

// TestPlanJudgesOnlyTheCreatesOfAnUninstallableEntry checks the same rule on the
// desired-set path: a plan that rewrites the stored application is not refused,
// and a plan that creates a new one is (C-24, C-62).
func TestPlanJudgesOnlyTheCreatesOfAnUninstallableEntry(t *testing.T) {
	server := installServer(t)

	existing := storedApplication()
	existing["spec"].(map[string]any)["config"] = map[string]any{"password": "next", "user": "app2"}
	if _, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{existing},
	}); failure != nil {
		t.Fatalf("plan of an existing application = %v, want it accepted: an update is not an install", failure)
	}

	created := storedApplication()
	delete(created["metadata"].(map[string]any), "resourceVersion")
	created["metadata"].(map[string]any)["name"] = "two"
	if _, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{created},
	}); failure == nil || failure.Code != CodeCapabilityMissing {
		t.Fatalf("plan of a new application = %v, want %s", failure, CodeCapabilityMissing)
	}
}

// TestCreate__AddsTheDeclaredVolumeNamesBesideTheSubmittedOnes covers KOSD-TC-223
// and KOSD-AC-103: an installation writes the names the definition declares into
// the application volume set, keeps the submitted names, and creates no volume
// object — the declared volume has no object of its own here (KOSD-TC-225).
func TestCreate__AddsTheDeclaredVolumeNamesBesideTheSubmittedOnes(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	response := createApplication(t, server, applicationVolumesBody(t, "two", []string{"cache"}))
	if response.Code != http.StatusAccepted {
		t.Fatalf("create = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the application and no volume object", len(recorder.created))
	}
	created := recorder.created[0]
	if created.GetKind() != "Application" {
		t.Fatalf("created a %s, want the application", created.GetKind())
	}
	got, _, err := unstructured.NestedStringSlice(created.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"cache", "data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want %v", got, want)
	}
}

// TestCreate__TakesTheDefinitionAsItStandsAtInstallation covers the second half
// of KOSD-TC-224: after the same-name definition changed its declared set, a new
// installation takes the new names while the earlier application keeps the set
// its installation froze.
func TestCreate__TakesTheDefinitionAsItStandsAtInstallation(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	source := &fakeSource{}
	server, err := New(Config{Dynamic: recorder, Source: source})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	first := createApplication(t, server, applicationVolumesBody(t, "three", nil))
	if first.Code != http.StatusAccepted {
		t.Fatalf("first create = %d, want %d; body %s", first.Code, http.StatusAccepted, first.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the first application", len(recorder.created))
	}
	source.objects = append(source.objects, observe(recorder.created[0].Object))

	// The same-name definition now declares logs and no longer declares data.
	recorder.current = volumeDefinition([]string{"logs"})
	second := createApplication(t, server, applicationVolumesBody(t, "four", nil))
	if second.Code != http.StatusAccepted {
		t.Fatalf("second create = %d, want %d; body %s", second.Code, http.StatusAccepted, second.Body)
	}
	if len(recorder.created) != 2 {
		t.Fatalf("created %d objects, want two applications", len(recorder.created))
	}
	got, _, err := unstructured.NestedStringSlice(recorder.created[1].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the second volume set: %v", err)
	}
	if want := []string{"logs"}; !slices.Equal(got, want) {
		t.Fatalf("second volume set = %v, want %v", got, want)
	}
	installed, _, err := unstructured.NestedStringSlice(source.objects[0].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the installed volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(installed, want) {
		t.Fatalf("installed volume set = %v, want the frozen %v", installed, want)
	}
}

// TestUpdate__KeepsTheVolumeSetAnInstallationFroze covers the first half of
// KOSD-TC-224: a definition that gained a name does not reach an application
// that is already installed, because materialization happened once.
func TestUpdate__KeepsTheVolumeSetAnInstallationFroze(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data", "logs"})}
	stored := storedApplication()
	stored["spec"].(map[string]any)["volumes"] = []any{"cache", "data"}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(stored)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	request := httptest.NewRequest(http.MethodPut, "/api/v1/resources/Application/one?namespace=default",
		bytes.NewReader(applicationVolumesBody(t, "one", []string{"cache", "data"})))
	request.Header.Set("If-Match", "7")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("update = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if recorder.submitted == nil {
		t.Fatal("the update wrote nothing")
	}
	got, _, err := unstructured.NestedStringSlice(recorder.submitted.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the written volume set: %v", err)
	}
	if want := []string{"cache", "data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want the frozen %v", got, want)
	}
}

// TestPlan__MaterializesTheDeclaredVolumeNamesForACreate covers the desired-set
// path: a create carries the definition's volume names in the desired spec, so
// an apply does not install an application without them (C-12, C-32).
func TestPlan__MaterializesTheDeclaredVolumeNamesForACreate(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	plan, desired, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", []string{"cache"})},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "two" {
		t.Fatalf("create = %v, want two", plan.Create)
	}
	got, _, err := unstructured.NestedStringSlice(desired[0].Object.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the planned volume set: %v", err)
	}
	if want := []string{"cache", "data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want %v", got, want)
	}
}

// volumeDefinition is a valid application definition that declares the given
// volume names as package defaults (C-32).
func volumeDefinition(volumes []string) *unstructured.Unstructured {
	return volumeDefinitionWith(volumes, nil)
}

// volumeDefinitionWith is a valid definition declaring the given volume names
// and, when set, the package resource defaults (C-32, C-67).
func volumeDefinitionWith(volumes []string, resources *v1beta1.ResourceRequirements) *unstructured.Unstructured {
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "db"},
		Spec: v1beta1.ApplicationDefinitionSpec{
			Package:   v1beta1.PackageIdentity{Version: "1.0.0"},
			Config:    []v1beta1.ConfigField{{Name: "user", Type: "string"}},
			Template:  "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
			Volumes:   append([]string(nil), volumes...),
			Resources: resources,
		},
	}
	digest, err := app.DefinitionDigest(definition.Spec)
	if err != nil {
		panic(err)
	}
	definition.Spec.Package.Digest = digest
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: document}
}

// nestedValueOf reads one value below a chain of map keys.
func nestedValueOf(object map[string]any, path ...string) any {
	var value any = object
	for _, key := range path {
		parent, ok := value.(map[string]any)
		if !ok {
			return nil
		}
		value = parent[key]
	}
	return value
}

// storedVolumeApplication is one stored application the volumeDefinition kind
// accepts, carrying the given volume set.
func storedVolumeApplication(volumes []string) map[string]any {
	object := applicationVolumesObject("one", nil)
	if len(volumes) > 0 {
		values := make([]any, len(volumes))
		for index, name := range volumes {
			values[index] = name
		}
		object["spec"].(map[string]any)["volumes"] = values
	}
	return object
}

// applicationVolumesObject is one application write the volumeDefinition kind
// accepts, carrying the given submitted volume names.
func applicationVolumesObject(name string, volumes []string) map[string]any {
	spec := map[string]any{
		"definitionRef": "db",
		"namespace":     "apps",
		"config":        map[string]any{"user": "app"},
	}
	if volumes != nil {
		spec["volumes"] = volumes
	}
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec":       spec,
	}
}

// applicationVolumesBody encodes one application write.
func applicationVolumesBody(t *testing.T, name string, volumes []string) []byte {
	t.Helper()
	body, err := json.Marshal(applicationVolumesObject(name, volumes))
	if err != nil {
		t.Fatalf("encode the body: %v", err)
	}
	return body
}

// createApplication runs one application create against the given server.
func createApplication(t *testing.T, server *Server, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources/Application?namespace=default",
		bytes.NewReader(body))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}

// decidingAuthorizer records the objects each decision judged.
type decidingAuthorizer struct {
	seen []map[string]any
}

// Decide implements Authorizer.
func (a *decidingAuthorizer) Decide(_ context.Context, request Request) (Grant, error) {
	a.seen = append(a.seen, runtime.DeepCopyJSON(request.Object))
	return Grant{}, nil
}

// TestCreate__JudgesTheMaterializedVolumeSet covers C-59/C-60: the decision
// that lets a create run reads the volume set the installation will persist,
// not only the submitted one.
func TestCreate__JudgesTheMaterializedVolumeSet(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	authorizer := &decidingAuthorizer{}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{}, Authorizer: authorizer})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	response := createApplication(t, server, applicationVolumesBody(t, "two", []string{"cache"}))
	if response.Code != http.StatusAccepted {
		t.Fatalf("create = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if len(authorizer.seen) == 0 {
		t.Fatal("the create was decided without an authorization request")
	}
	judged := authorizer.seen[len(authorizer.seen)-1]
	got, _, err := unstructured.NestedStringSlice(judged, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the judged volume set: %v", err)
	}
	if want := []string{"cache", "data"}; !slices.Equal(got, want) {
		t.Fatalf("judged volume set = %v, want %v", got, want)
	}
}

// TestCreate__KeepsADeclaredVolumeWhenTheSubmissionRepeatsAName covers the
// boundary KOSD-C-32's set semantics leave: a repeated submitted name must not
// hide the declared one from the write.
func TestCreate__KeepsADeclaredVolumeWhenTheSubmissionRepeatsAName(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	response := createApplication(t, server, applicationVolumesBody(t, "two", []string{"cache", "cache"}))
	if response.Code != http.StatusAccepted {
		t.Fatalf("create = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the application", len(recorder.created))
	}
	got, _, err := unstructured.NestedStringSlice(recorder.created[0].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"cache", "data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want %v", got, want)
	}
}

// TestCreate__ReplaysAfterTheDefinitionChangedItsDefaults covers C-12: the same
// POST body is the same request even when the definition has since declared a
// different default, so a retry is accepted without rewriting the frozen set or
// adding the new default. A body naming a volume the stored set lacks is a
// different request and still reports the object exists.
func TestCreate__ReplaysAfterTheDefinitionChangedItsDefaults(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"logs"})}
	stored := storedVolumeApplication([]string{"cache", "data"})
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(stored)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	replay := createApplication(t, server, applicationVolumesBody(t, "one", []string{"cache"}))
	if replay.Code != http.StatusAccepted {
		t.Fatalf("replay = %d, want %d; body %s", replay.Code, http.StatusAccepted, replay.Body)
	}
	var answer struct {
		Accepted   bool `json:"accepted"`
		Idempotent bool `json:"idempotent"`
	}
	if err := json.Unmarshal(replay.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if !answer.Accepted || !answer.Idempotent {
		t.Fatalf("answer = %+v, want an idempotent acceptance", answer)
	}
	if len(recorder.created) != 0 {
		t.Fatal("a replay wrote the object again")
	}
	changed := createApplication(t, server, applicationVolumesBody(t, "one", []string{"cache", "extra"}))
	if changed.Code != http.StatusConflict {
		t.Fatalf("changed request = %d, want %d; body %s", changed.Code, http.StatusConflict, changed.Body)
	}
	if !strings.Contains(changed.Body.String(), CodeObjectExists) {
		t.Fatalf("changed request body %s does not report %s", changed.Body, CodeObjectExists)
	}
}

// TestCreate__RefusesAnExistingVolumeAsADefinitionDefault covers C-122: a
// volume that already exists may be the data a previous instance retained
// (normal uninstall or orphan both leave it), so a definition default does not
// silently attach it; naming it in the submission is the user's explicit
// choice. A volume that does not exist yet stays a default (KOSD-TC-225), and
// the identity is resolved in the application's declared namespace.
func TestCreate__RefusesAnExistingVolumeAsADefinitionDefault(t *testing.T) {
	existing := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"mobility": "cluster-movable"},
	}
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(existing)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	refused := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if refused.Code != http.StatusBadRequest {
		t.Fatalf("default install = %d, want %d; body %s", refused.Code, http.StatusBadRequest, refused.Body)
	}
	if !strings.Contains(refused.Body.String(), "已存在") || !strings.Contains(refused.Body.String(), "data") {
		t.Fatalf("refusal body %s does not name the existing volume", refused.Body)
	}
	if len(recorder.created) != 0 {
		t.Fatal("a refused install wrote the object")
	}

	explicit := createApplication(t, server, applicationVolumesBody(t, "two", []string{"data"}))
	if explicit.Code != http.StatusAccepted {
		t.Fatalf("explicit install = %d, want %d; body %s", explicit.Code, http.StatusAccepted, explicit.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the application", len(recorder.created))
	}
	got, _, err := unstructured.NestedStringSlice(recorder.created[0].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want %v", got, want)
	}
}

// TestCreate__ReadsTheVolumeIdentityInTheDeclaredNamespace covers the
// resolution C-122 requires: a same-named volume in another namespace is not the
// object this application declares, so it neither blocks nor is attached.
func TestCreate__ReadsTheVolumeIdentityInTheDeclaredNamespace(t *testing.T) {
	elsewhere := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "default"},
		"spec":       map[string]any{"mobility": "cluster-movable"},
	}
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(elsewhere)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	response := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if response.Code != http.StatusAccepted {
		t.Fatalf("create = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	got, _, err := unstructured.NestedStringSlice(recorder.created[0].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(got, want) {
		t.Fatalf("volume set = %v, want %v", got, want)
	}
}

// TestCreate__ReplaysWithTheOwnerAndDefaultsTheFirstWriteStored covers C-12 with
// the parts the server writes on a create: the owner the seam returned, the
// package's resource defaults and the materialized volume names are not in the
// retried body, so the comparison keeps the stored values and the same request
// is accepted without a second write.
func TestCreate__ReplaysWithTheOwnerAndDefaultsTheFirstWriteStored(t *testing.T) {
	definition := volumeDefinitionWith([]string{"data"}, &v1beta1.ResourceRequirements{
		Requests: v1beta1.ResourceList{CPU: "100m"},
	})
	recorder := &writeRecorder{current: definition}
	source := &fakeSource{}
	server, err := New(Config{Dynamic: recorder, Source: source, Authorizer: ownerAuthorizer{owner: "alice"}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	first := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if first.Code != http.StatusAccepted {
		t.Fatalf("first create = %d, want %d; body %s", first.Code, http.StatusAccepted, first.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the first application", len(recorder.created))
	}
	stored := recorder.created[0].DeepCopy()
	if owner := text(nestedValueOf(stored.Object, "spec", "owner")); owner != "alice" {
		t.Fatalf("stored owner = %q, want the seam value", owner)
	}
	source.objects = append(source.objects, observe(stored.Object))

	replay := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if replay.Code != http.StatusAccepted {
		t.Fatalf("replay = %d, want %d; body %s", replay.Code, http.StatusAccepted, replay.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatal("a replay wrote the object again")
	}
}

// ownerAuthorizer returns one fixed owner on every create.
type ownerAuthorizer struct{ owner string }

// Decide implements Authorizer.
func (a ownerAuthorizer) Decide(context.Context, Request) (Grant, error) {
	return Grant{Owner: a.owner}, nil
}

// TestPlan__ReplayKeepsTheMaterializedVolumeSet covers C-12 on the desired-set
// path: replaying the manifest that installed an application neither plans a
// false update nor drops the volume the installation materialized, while an
// added name is still applied.
func TestPlan__ReplayKeepsTheMaterializedVolumeSet(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"logs"})}
	stored := storedVolumeApplication([]string{"cache", "data"})
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(stored)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	request := func(volumes []string) SetRequest {
		return SetRequest{Objects: []map[string]any{applicationVolumesObject("one", volumes)}}
	}
	plan, desired, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, request([]string{"cache"}))
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 0 || len(plan.Update) != 0 {
		t.Fatalf("replay planned creates %v and updates %v, want neither", plan.Create, plan.Update)
	}
	kept, _, err := unstructured.NestedStringSlice(desired[0].Object.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the planned volume set: %v", err)
	}
	if want := []string{"cache", "data"}; !slices.Equal(kept, want) {
		t.Fatalf("planned volume set = %v, want the frozen %v", kept, want)
	}

	added, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, request([]string{"cache", "extra"}))
	if failure != nil {
		t.Fatalf("build plan for the added name: %v", failure)
	}
	if len(added.Update) != 1 {
		t.Fatalf("update = %v, want the added volume applied", added.Update)
	}
	var reported bool
	for _, change := range added.Update[0].Changes {
		if strings.HasPrefix(change.Path, "spec.volumes") {
			reported = true
		}
	}
	if !reported {
		t.Fatalf("changes = %v, want the volume addition reported", added.Update[0].Changes)
	}
}

// TestPlan__LeavesResourceDefaultsToTheSingleObjectPath covers the compatibility
// boundary of C-67: the desired-set create materializes the declared volume
// names but keeps the base behavior for resource defaults, which only the
// single-object create fills.
func TestPlan__LeavesResourceDefaultsToTheSingleObjectPath(t *testing.T) {
	definition := volumeDefinitionWith([]string{"data"}, &v1beta1.ResourceRequirements{
		Requests: v1beta1.ResourceList{CPU: "100m"},
	})
	recorder := &writeRecorder{current: definition}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	_, desired, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", nil)},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if _, present, _ := unstructured.NestedMap(desired[0].Object.Object, "spec", "resources"); present {
		t.Fatal("the set path materialized resource defaults, which the single-object path owns (C-67)")
	}
	volumes, _, err := unstructured.NestedStringSlice(desired[0].Object.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the planned volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want %v", volumes, want)
	}
}

// switchingOwnerAuthorizer returns the owner its field holds, so one server can
// answer two sessions in sequence.
type switchingOwnerAuthorizer struct{ owner string }

// Decide implements Authorizer.
func (a *switchingOwnerAuthorizer) Decide(context.Context, Request) (Grant, error) {
	return Grant{Owner: a.owner}, nil
}

// TestCreate__NormalizesTheOwnerFromThisRequestOnAReplay covers C-12/C-60 on
// the existing-object branch: the owner compared is the one this request's
// authorization resolves, not the stored one. The session that installed the
// object repeats its body and is accepted without a write; a session that would
// create under another owner is not mistaken for it, and a changed expectation
// from the first session still reports the object exists.
func TestCreate__NormalizesTheOwnerFromThisRequestOnAReplay(t *testing.T) {
	definition := volumeDefinitionWith([]string{"data"}, &v1beta1.ResourceRequirements{
		Requests: v1beta1.ResourceList{CPU: "100m"},
	})
	recorder := &writeRecorder{current: definition}
	source := &fakeSource{}
	authorizer := &switchingOwnerAuthorizer{owner: "alice"}
	server, err := New(Config{Dynamic: recorder, Source: source, Authorizer: authorizer})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	first := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if first.Code != http.StatusAccepted {
		t.Fatalf("first create = %d, want %d; body %s", first.Code, http.StatusAccepted, first.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the first application", len(recorder.created))
	}
	stored := recorder.created[0].DeepCopy()
	if owner := nestedText(stored.Object, "spec", "owner"); owner != "alice" {
		t.Fatalf("stored owner = %q, want the granted value", owner)
	}
	if volumes, _, _ := unstructured.NestedStringSlice(stored.Object, "spec", "volumes"); !slices.Equal(volumes, []string{"data"}) {
		t.Fatalf("stored volume set = %v, want the materialized [data]", volumes)
	}
	if resources, _, _ := unstructured.NestedMap(stored.Object, "spec", "resources", "requests"); text(resources["cpu"]) != "100m" {
		t.Fatalf("stored resources = %v, want the package default", resources)
	}
	source.objects = append(source.objects, observe(stored.Object))

	replay := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if replay.Code != http.StatusAccepted {
		t.Fatalf("replay = %d, want %d; body %s", replay.Code, http.StatusAccepted, replay.Body)
	}
	var answer struct {
		Idempotent bool `json:"idempotent"`
	}
	if err := json.Unmarshal(replay.Body.Bytes(), &answer); err != nil || !answer.Idempotent {
		t.Fatalf("replay answer = %s, want an idempotent acceptance", replay.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatal("the same session's replay wrote the object again")
	}

	authorizer.owner = "bob"
	foreign := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if foreign.Code != http.StatusConflict {
		t.Fatalf("another session's replay = %d, want %d; body %s", foreign.Code, http.StatusConflict, foreign.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatal("a foreign session's replay wrote the object")
	}

	authorizer.owner = "alice"
	changed := createApplication(t, server, applicationVolumesBody(t, "two", []string{"data", "extra"}))
	if changed.Code != http.StatusConflict {
		t.Fatalf("changed request = %d, want %d; body %s", changed.Code, http.StatusConflict, changed.Body)
	}
}

// volumeObjectBody is one volume create the API accepts (C-38).
func volumeObjectBody(t *testing.T, name string) map[string]any {
	t.Helper()
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec":       map[string]any{"mobility": string(v1beta1.VolumeMobilityClusterMovable)},
	}
}

// createObject runs one kernel-object create against the given server.
func createObject(t *testing.T, server *Server, kind string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode the %s body: %v", kind, err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources/"+kind+"?namespace=default", bytes.NewReader(encoded))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// TestCreate__ReplaysAnotherOwnedKindWithTheGrantedOwner covers C-12/C-60 for a
// class other than Application: the server writes spec.owner on the first
// create, so the retry omits it, and the comparison must normalize it from this
// request's grant instead of answering a conflict. A changed expectation still
// reports the object exists.
func TestCreate__ReplaysAnotherOwnedKindWithTheGrantedOwner(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition(nil)}
	source := &fakeSource{}
	server, err := New(Config{Dynamic: recorder, Source: source, Authorizer: ownerAuthorizer{owner: "alice"}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	body := volumeObjectBody(t, "data")
	first := createObject(t, server, "Volume", body)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first create = %d, want %d; body %s", first.Code, http.StatusAccepted, first.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the volume", len(recorder.created))
	}
	stored := recorder.created[0].DeepCopy()
	if owner := nestedText(stored.Object, "spec", "owner"); owner != "alice" {
		t.Fatalf("stored owner = %q, want the granted value", owner)
	}
	source.objects = append(source.objects, observe(stored.Object))

	replay := createObject(t, server, "Volume", volumeObjectBody(t, "data"))
	if replay.Code != http.StatusAccepted {
		t.Fatalf("replay = %d, want %d; body %s", replay.Code, http.StatusAccepted, replay.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatal("the replay wrote the volume again")
	}

	changed := volumeObjectBody(t, "data")
	changed["spec"].(map[string]any)["capacity"] = "2Gi"
	conflict := createObject(t, server, "Volume", changed)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("changed request = %d, want %d; body %s", conflict.Code, http.StatusConflict, conflict.Body)
	}
}

// TestCreate__AdmitsVolumeNamesByTheConflictMatrix covers KOSD-C-122's
// admission matrix on the single-object create: a claim that no volume binds
// (no Volume, no binding statement, or the release marker) refuses the install
// whether the name is explicit or a default; without that conflict an existing
// Volume is admitted only when the request lists it explicitly; a name neither
// object carries stays a default. Every refusal leaves no object behind.
func TestCreate__AdmitsVolumeNamesByTheConflictMatrix(t *testing.T) {
	volume := func(name, namespace, bound string) map[string]any {
		object := map[string]any{
			"apiVersion": api.Group + "/v1beta1",
			"kind":       "Volume",
			"metadata":   map[string]any{"name": name, "namespace": namespace},
			"spec":       map[string]any{"mobility": "cluster-movable"},
		}
		if bound != "" {
			object["status"] = map[string]any{"boundClaim": bound}
		}
		return object
	}
	claim := func(name, namespace string, released bool) map[string]any {
		metadata := map[string]any{"name": name, "namespace": namespace}
		if released {
			metadata["labels"] = map[string]any{markers.Released: "true"}
		}
		return map[string]any{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": metadata}
	}
	boundClaim := func(name, namespace string) map[string]any {
		object := claim(name, namespace, false)
		object["status"] = map[string]any{"phase": "Bound"}
		return object
	}
	boundVolume := func(name, namespace string) map[string]any {
		object := volume(name, namespace, "")
		object["status"] = map[string]any{"phase": "Bound"}
		return object
	}
	cases := []struct {
		name     string
		objects  []map[string]any
		explicit bool
		code     int
		want     string
	}{
		{name: "a released claim without a volume refuses the default", objects: []map[string]any{claim("data", "apps", true)}, code: http.StatusBadRequest, want: "释放标记"},
		{name: "a released claim refuses an explicit name", objects: []map[string]any{claim("data", "apps", true)}, explicit: true, code: http.StatusBadRequest, want: "释放标记"},
		{name: "a released claim refuses even a bound volume", objects: []map[string]any{claim("data", "apps", true), volume("data", "apps", "data")}, explicit: true, code: http.StatusBadRequest, want: "释放标记"},
		{name: "an unmarked claim without a volume refuses the default", objects: []map[string]any{claim("data", "apps", false)}, code: http.StatusBadRequest, want: "没有对应卷对象"},
		{name: "an unmarked claim without a volume refuses an explicit name", objects: []map[string]any{claim("data", "apps", false)}, explicit: true, code: http.StatusBadRequest, want: "没有对应卷对象"},
		{name: "a claim with an unbound volume refuses an explicit name", objects: []map[string]any{claim("data", "apps", false), volume("data", "apps", "")}, explicit: true, code: http.StatusBadRequest, want: "尚未绑定"},
		{name: "a normally bound claim admits the explicit name", objects: []map[string]any{boundClaim("data", "apps"), boundVolume("data", "apps")}, explicit: true, code: http.StatusAccepted},
		{name: "a normally bound claim still refuses the default", objects: []map[string]any{boundClaim("data", "apps"), boundVolume("data", "apps")}, code: http.StatusBadRequest, want: "默认卷名不能引用既有卷"},
		{name: "a pending claim refuses the explicit name even beside a bound volume", objects: []map[string]any{claim("data", "apps", false), boundVolume("data", "apps")}, explicit: true, code: http.StatusBadRequest, want: "尚未绑定"},
		{name: "a migrated binding admits the explicit name", objects: []map[string]any{claim("data", "apps", false), volume("data", "apps", "data-migrated")}, explicit: true, code: http.StatusAccepted},
		{name: "a released claim superseded by a migrated binding admits the explicit name", objects: []map[string]any{claim("data", "apps", true), volume("data", "apps", "data-migrated")}, explicit: true, code: http.StatusAccepted},
		{name: "a released claim superseded by a migrated binding still refuses the default", objects: []map[string]any{claim("data", "apps", true), volume("data", "apps", "data-migrated")}, code: http.StatusBadRequest, want: "默认卷名不能引用既有卷"},
		{name: "a migrated binding still refuses the default", objects: []map[string]any{claim("data", "apps", false), volume("data", "apps", "data-migrated")}, code: http.StatusBadRequest, want: "默认卷名不能引用既有卷"},
		{name: "an existing volume refuses the default", objects: []map[string]any{volume("data", "apps", "")}, code: http.StatusBadRequest, want: "默认卷名不能引用既有卷"},
		{name: "an existing volume admits the explicit name", objects: []map[string]any{volume("data", "apps", "")}, explicit: true, code: http.StatusAccepted},
		{name: "a free name stays a default", code: http.StatusAccepted},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			objects := make([]ObservedObject, 0, len(test.objects))
			for _, object := range test.objects {
				objects = append(objects, observe(object))
			}
			recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
			server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: objects}})
			if err != nil {
				t.Fatalf("build control plane: %v", err)
			}
			var volumes []string
			if test.explicit {
				volumes = []string{"data"}
			}
			response := createApplication(t, server, applicationVolumesBody(t, "two", volumes))
			if response.Code != test.code {
				t.Fatalf("create = %d, want %d; body %s", response.Code, test.code, response.Body)
			}
			if test.code != http.StatusAccepted {
				if !strings.Contains(response.Body.String(), test.want) || !strings.Contains(response.Body.String(), "data") {
					t.Fatalf("refusal %s does not name the conflict %q", response.Body, test.want)
				}
				if len(recorder.created) != 0 {
					t.Fatal("a refused install wrote the object")
				}
				return
			}
			if len(recorder.created) != 1 {
				t.Fatalf("created %d objects, want the application", len(recorder.created))
			}
			got, _, err := unstructured.NestedStringSlice(recorder.created[0].Object, "spec", "volumes")
			if err != nil {
				t.Fatalf("read the created volume set: %v", err)
			}
			if want := []string{"data"}; !slices.Equal(got, want) {
				t.Fatalf("volume set = %v, want %v", got, want)
			}
		})
	}
}

// TestCreate__AnswersAnUnreadableVolumeSourceWithARetry covers C-122's read
// rule: a source that cannot answer is not an absence, so the install returns a
// retryable error and writes nothing.
func TestCreate__AnswersAnUnreadableVolumeSourceWithARetry(t *testing.T) {
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	source := &fakeSource{getErr: apierrors.NewServiceUnavailable("api is restarting"), getErrKind: "PersistentVolumeClaim"}
	server, err := New(Config{Dynamic: recorder, Source: source})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	response := createApplication(t, server, applicationVolumesBody(t, "two", nil))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("create = %d, want a retryable read failure; body %s", response.Code, response.Body)
	}
	if !strings.Contains(response.Body.String(), `"retryable":true`) {
		t.Fatalf("answer %s is not retryable", response.Body)
	}
	if len(recorder.created) != 0 {
		t.Fatal("an unreadable source wrote the object")
	}
}

// addedNameDenier refuses any decision whose object declares a volume, so a
// case can tell which set the deciding call judges.
type addedNameDenier struct{}

// Decide implements Authorizer.
func (addedNameDenier) Decide(_ context.Context, request Request) (Grant, error) {
	spec, _ := request.Object["spec"].(map[string]any)
	if values, ok := spec["volumes"].([]any); ok && len(values) > 0 {
		return Grant{}, errors.New("this session may not use the declared volume")
	}
	return Grant{}, nil
}

// TestPlan__JudgesTheMaterializedSetOfACreate covers C-59/C-60 on the
// desired-set create: the decision that stands reads the set the write lands,
// including the declared default and the namespace it is resolved in, and a
// session the added name is refused for is refused before anything is planned.
func TestPlan__JudgesTheMaterializedSetOfACreate(t *testing.T) {
	judge := &decidingAuthorizer{}
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{}, Authorizer: judge})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	plan, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbApply, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", nil)},
	})
	if failure != nil {
		t.Fatalf("build plan: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "two" {
		t.Fatalf("create = %v, want two", plan.Create)
	}
	if len(judge.seen) < 2 {
		t.Fatalf("decisions = %d, want the submitted object and the materialized one", len(judge.seen))
	}
	final := judge.seen[len(judge.seen)-1]
	volumes, _, err := unstructured.NestedStringSlice(final, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the judged volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(volumes, want) {
		t.Fatalf("judged volume set = %v, want the materialized %v", volumes, want)
	}
	if namespace := nestedText(final, "spec", "namespace"); namespace != "apps" {
		t.Fatalf("judged namespace = %q, want the declared one", namespace)
	}

	denied, err := New(Config{Dynamic: &writeRecorder{current: volumeDefinition([]string{"data"})},
		Source: &fakeSource{}, Authorizer: addedNameDenier{}})
	if err != nil {
		t.Fatalf("build the denying control plane: %v", err)
	}
	_, _, _, failure = denied.buildPlan(context.Background(), context.Background(), VerbApply, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", nil)},
	})
	if failure == nil || failure.Code != CodePermissionDenied {
		t.Fatalf("failure = %v, want the added name refused as permission_denied", failure)
	}
	if failure.Stage != StageAuthorize {
		t.Fatalf("stage = %q, want the authorization stage", failure.Stage)
	}
}

// TestInstall__AdmitsAMigratedBindingOnBothEntries covers the migration row of
// KOSD-C-122's verification: the member's volume is bound to another claim while
// the old same-named claim stays released, so the explicit name is admitted at
// preflight and at commit, the installed set keeps the declared name, and the
// binding the render reads is left as it is.
func TestInstall__AdmitsAMigratedBindingOnBothEntries(t *testing.T) {
	claim := map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name": "data", "namespace": "apps",
			"labels": map[string]any{markers.Released: "true"},
		},
	}
	volume := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"mobility": "cluster-movable"},
		"status":     map[string]any{"boundClaim": "data-migrated"},
	}
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(claim), observe(volume)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}

	plan, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", []string{"data"})},
	})
	if failure != nil {
		t.Fatalf("preflight: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "two" {
		t.Fatalf("preflight create = %v, want the application", plan.Create)
	}

	commit := createApplication(t, server, applicationVolumesBody(t, "two", []string{"data"}))
	if commit.Code != http.StatusAccepted {
		t.Fatalf("commit = %d, want %d; body %s", commit.Code, http.StatusAccepted, commit.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the application", len(recorder.created))
	}
	volumes, _, err := unstructured.NestedStringSlice(recorder.created[0].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want the declared %v", volumes, want)
	}
	if bound := nestedText(volume, "status", "boundClaim"); bound != "data-migrated" {
		t.Fatalf("bound claim = %q, want the migrated binding left as it was", bound)
	}
}

// TestInstall__AdmitsANormallyBoundOwnVolume covers KOSD-TC-225's explicit
// control as the runtime environment observes it: the member's volume was bound
// without a migration, so the controller kept its claim's phase and never wrote
// boundClaim. Preflight and commit both accept the explicit name, the installed
// set keeps it, and the volume and claim keep the state they had.
func TestInstall__AdmitsANormallyBoundOwnVolume(t *testing.T) {
	claim := map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"status":     map[string]any{"phase": "Bound"},
	}
	volume := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": "data", "namespace": "apps"},
		"spec":       map[string]any{"mobility": "cluster-movable"},
		"status":     map[string]any{"phase": "Bound"},
	}
	recorder := &writeRecorder{current: volumeDefinition([]string{"data"})}
	server, err := New(Config{Dynamic: recorder, Source: &fakeSource{objects: []ObservedObject{observe(claim), observe(volume)}}})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}

	plan, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbPlan, SetRequest{
		Objects: []map[string]any{applicationVolumesObject("two", []string{"data"})},
	})
	if failure != nil {
		t.Fatalf("preflight: %v", failure)
	}
	if len(plan.Create) != 1 || plan.Create[0].Ref.Name != "two" {
		t.Fatalf("preflight create = %v, want the application", plan.Create)
	}

	commit := createApplication(t, server, applicationVolumesBody(t, "two", []string{"data"}))
	if commit.Code != http.StatusAccepted {
		t.Fatalf("commit = %d, want %d; body %s", commit.Code, http.StatusAccepted, commit.Body)
	}
	if len(recorder.created) != 1 {
		t.Fatalf("created %d objects, want the application", len(recorder.created))
	}
	volumes, _, err := unstructured.NestedStringSlice(recorder.created[0].Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if want := []string{"data"}; !slices.Equal(volumes, want) {
		t.Fatalf("volume set = %v, want the declared %v", volumes, want)
	}
	if nestedText(volume, "status", "boundClaim") != "" {
		t.Fatal("the install wrote a binding the volume did not have")
	}
	if nestedText(claim, "status", "phase") != "Bound" {
		t.Fatal("the install changed the claim's binding state")
	}
}
