package instance

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// instanceSource serves the objects one case stored and keeps the reads the
// service made.
type instanceSource struct {
	objects  map[string]controlplane.ObservedObject
	listed   []controlplane.ObservedObject
	listErr  error
	observed time.Time
}

// Get implements controlplane.ObjectSource.
func (s *instanceSource) Get(_ context.Context, objectType controlplane.ObjectType, namespace, name string) (controlplane.ObservedObject, error) {
	key := objectType.Kind + "/" + namespace + "/" + name
	object, found := s.objects[key]
	if !found {
		return controlplane.ObservedObject{}, apierrors.NewNotFound(schema.GroupResource{Group: objectType.Group, Resource: objectType.Resource}, name)
	}
	return object, nil
}

// List implements controlplane.ObjectSource.
func (s *instanceSource) List(_ context.Context, objectType controlplane.ObjectType, namespace string) ([]controlplane.ObservedObject, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.listed, nil
}

// instanceAuthorizer answers with the configured decision and keeps the
// requests it judged.
type instanceAuthorizer struct {
	err      error
	requests []controlplane.Request
}

// Decide implements controlplane.Authorizer.
func (a *instanceAuthorizer) Decide(_ context.Context, request controlplane.Request) (controlplane.Grant, error) {
	a.requests = append(a.requests, request)
	return controlplane.Grant{Actor: "alice"}, a.err
}

// instanceChanges keeps the records one case stored.
type instanceChanges struct {
	records []change.Record
	err     error
}

// Append implements change.Store.
func (s *instanceChanges) Append(context.Context, change.Record) (bool, error) {
	return true, nil
}

// Changes implements change.Store.
func (s *instanceChanges) Changes(context.Context, string, string) ([]change.Record, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.records, nil
}

// observedNow is the read time every case uses.
var observedNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// storedInstance is one Ready instance whose effective version replaced a
// previous successful one (C-120), encoded the way the cluster stores it.
func storedInstance(t *testing.T, uid string) map[string]any {
	t.Helper()
	manifests := []runtime.RawExtension{{Raw: []byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"web","namespace":"apps"}}`)}}
	application := &v1beta1.Application{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Application"},
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: types.UID(uid), ResourceVersion: "42"},
		Spec: v1beta1.ApplicationSpec{
			Owner:         "alice",
			DefinitionRef: "web",
			Namespace:     "apps",
			Volumes:       []string{"data"},
		},
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{Phase: "Ready"},
			Applied: &v1beta1.AppliedState{
				RenderDigest:     "sha256:effective",
				DefinitionDigest: "sha256:new-package",
				SpecDigest:       "sha256:spec",
				Config:           runtime.RawExtension{Raw: []byte(`{"mode":"new"}`)},
				Render:           manifests,
			},
			PreviousApplied: &v1beta1.AppliedState{
				RenderDigest:     "sha256:previous",
				DefinitionDigest: "sha256:old-package",
				SpecDigest:       "sha256:spec",
				Config:           runtime.RawExtension{Raw: []byte(`{"mode":"old"}`)},
				Render:           manifests,
			},
		},
	}
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode the stored instance: %v", err)
	}
	return object
}

// instanceServer builds the HTTP surface over one source, authorizer and store.
func instanceServer(source *instanceSource, authorizer *instanceAuthorizer, changes change.Store) *API {
	return NewAPI(New(Config{
		Source:     source,
		Authorizer: authorizer,
		Changes:    changes,
		Now:        func() time.Time { return observedNow },
	}))
}

// instanceCall sends one request through the surface with a resolved session.
func instanceCall(t *testing.T, api *API, method, target string, role write.Role) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, target, nil)
	session := identity.Session{Username: "alice", Role: role}
	request = request.WithContext(identity.WithSession(request.Context(), session))
	recorder := httptest.NewRecorder()
	api.Handler().ServeHTTP(recorder, request)
	return recorder
}

// aRealFailure is a refusal the authorizer answers with.
var aRealFailure = errors.New("access: refused")

// TestRollbackPreflight__RequiresTheInstanceWriteRole covers KOSD-TC-220: a
// session that may not write the instance cannot preview its rollback, and no
// plan is returned.
func TestRollbackPreflight__RequiresTheInstanceWriteRole(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	authorizer := &instanceAuthorizer{err: aRealFailure}
	api := instanceServer(source, authorizer, &instanceChanges{})

	recorder := instanceCall(t, api, http.MethodPost, "/api/v1/instances/default/web/rollback-preflight", write.RoleGuest)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
	}
	if len(authorizer.requests) != 1 {
		t.Fatalf("requests = %d, want the preview judged once", len(authorizer.requests))
	}
	judged := authorizer.requests[0]
	if judged.Verb != controlplane.VerbUpdate || judged.Ref.Kind != "Application" || judged.Ref.Name != "web" {
		t.Fatalf("judged = %+v, want the instance write", judged)
	}
}

// TestRollbackPreflight__ReportsThePreviousSuccessfulVersion covers
// KOSD-AC-100: the preview binds the previous package and render digests and
// reports the version it judged, without returning a config value.
func TestRollbackPreflight__ReportsThePreviousSuccessfulVersion(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})

	recorder := instanceCall(t, api, http.MethodPost, "/api/v1/instances/default/web/rollback-preflight", write.RoleMember)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	preview := RollbackPreview{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &preview); err != nil {
		t.Fatalf("decode the preview %q: %v", recorder.Body, err)
	}
	if preview.Plan.Target.DefinitionDigest != "sha256:old-package" {
		t.Fatalf("target package = %q, want the previous one", preview.Plan.Target.DefinitionDigest)
	}
	if preview.Plan.Baseline != "sha256:effective" {
		t.Fatalf("baseline = %q, want the effective render", preview.Plan.Baseline)
	}
	if preview.Refusal != nil {
		t.Fatalf("refusal = %+v, want a confirmable plan", preview.Refusal)
	}
	if !preview.ObservedAt.Equal(observedNow) {
		t.Fatalf("observed at = %v, want %v", preview.ObservedAt, observedNow)
	}
}

// TestUninstallPreflight__ItemizesEndpointsAndVolumes covers KOSD-AC-102 /
// KOSD-TC-222: the preview separates adopted entries, entries KOS does not
// manage and the retained volumes, and it judges the delete role.
func TestUninstallPreflight__ItemizesEndpointsAndVolumes(t *testing.T) {
	source := &instanceSource{
		objects: map[string]controlplane.ObservedObject{
			"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
		},
		listed: []controlplane.ObservedObject{
			{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1", "kind": "Endpoint",
				"metadata": map[string]any{
					"name": "adopted-entry", "namespace": "default",
					"labels": map[string]any{"managed-by": "kos"},
				},
				"spec": map[string]any{"kind": "http.host", "targetApp": "web"},
			}, ObservedAt: observedNow},
			{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1", "kind": "Endpoint",
				"metadata": map[string]any{"name": "manual-entry", "namespace": "default"},
				"spec":     map[string]any{"kind": "http.host", "targetApp": "web"},
			}, ObservedAt: observedNow},
		},
	}
	authorizer := &instanceAuthorizer{}
	api := instanceServer(source, authorizer, &instanceChanges{})

	recorder := instanceCall(t, api, http.MethodPost, "/api/v1/instances/default/web/uninstall-preflight", write.RoleMember)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	preview := UninstallPreview{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &preview); err != nil {
		t.Fatalf("decode the preview %q: %v", recorder.Body, err)
	}
	if len(preview.Plan.Adopted) != 1 || preview.Plan.Adopted[0].Name != "adopted-entry" {
		t.Fatalf("adopted = %+v, want the entry KOS manages", preview.Plan.Adopted)
	}
	if len(preview.Plan.Untouched) != 1 || preview.Plan.Untouched[0].Object.Name != "manual-entry" {
		t.Fatalf("untouched = %+v, want the entry KOS leaves alone", preview.Plan.Untouched)
	}
	if len(preview.Plan.Volumes) != 1 || preview.Plan.Volumes[0].Name != "data" {
		t.Fatalf("volumes = %+v, want the retained volume", preview.Plan.Volumes)
	}
	if preview.Plan.ResourceVersion != "42" {
		t.Fatalf("resource version = %q, want the version the plan judged", preview.Plan.ResourceVersion)
	}
	if len(authorizer.requests) != 1 || authorizer.requests[0].Verb != controlplane.VerbDelete {
		t.Fatalf("judged = %+v, want the instance delete", authorizer.requests)
	}
}

// TestUninstallPreflight__StatesAnUnreadableCluster covers KOSD-TC-222: an
// unreadable cluster is a failure with a reason, never an empty preview that
// claims nothing would be removed.
func TestUninstallPreflight__StatesAnUnreadableCluster(t *testing.T) {
	source := &instanceSource{
		objects: map[string]controlplane.ObservedObject{
			"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
		},
		listErr: errors.New("endpoints unavailable"),
	}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})

	recorder := instanceCall(t, api, http.MethodPost, "/api/v1/instances/default/web/uninstall-preflight", write.RoleMember)
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadGateway, recorder.Body)
	}
}

// TestChanges__KeepTheHistoryOfTheInstanceAlone covers KOSD-AC-100 /
// KOSD-TC-222: while the instance exists its history follows its visibility,
// and the records of a same-name instance it replaced do not appear.
func TestChanges__KeepTheHistoryOfTheInstanceAlone(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	stored := &instanceChanges{records: []change.Record{
		{ID: "change-1", InstanceUID: "uid-1", Kind: change.KindInstall, State: change.StateReady, Owner: "alice"},
		{ID: "change-0", InstanceUID: "uid-old", Kind: change.KindUninstall, State: change.StateReady, Owner: "carol"},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, stored)

	recorder := instanceCall(t, api, http.MethodGet, "/api/v1/instances/default/web/changes", write.RoleMember)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	history := Changes{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &history); err != nil {
		t.Fatalf("decode the history %q: %v", recorder.Body, err)
	}
	if len(history.Items) != 1 || history.Items[0].ID != "change-1" {
		t.Fatalf("items = %+v, want only the current instance's record", history.Items)
	}
	if history.Application == nil || history.Application.Name != "web" {
		t.Fatalf("application = %+v, want the instance reference", history.Application)
	}
}

// TestChanges__AfterDeletionReachTheOwnerAndTheGlobalOwner covers KOSD-AC-102 /
// KOSD-TC-222: once the instance is deleted only the owner it had and the
// global Owner read its history; another Member reads nothing.
func TestChanges__AfterDeletionReachTheOwnerAndTheGlobalOwner(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{}}
	stored := &instanceChanges{records: []change.Record{
		{ID: "change-1", InstanceUID: "uid-1", Kind: change.KindUninstall, State: change.StateReady, Owner: "alice"},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, stored)

	owner := identity.Session{Username: "alice", Role: write.RoleMember}
	request := httptest.NewRequest(http.MethodGet, "/api/v1/instances/default/web/changes", nil)
	request = request.WithContext(identity.WithSession(request.Context(), owner))
	recorder := httptest.NewRecorder()
	api.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("owner status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}

	globalOwner := httptest.NewRequest(http.MethodGet, "/api/v1/instances/default/web/changes", nil)
	globalOwner = globalOwner.WithContext(identity.WithSession(globalOwner.Context(),
		identity.Session{Username: "root", Role: write.RoleOwner}))
	ownerRecorder := httptest.NewRecorder()
	api.Handler().ServeHTTP(ownerRecorder, globalOwner)
	if ownerRecorder.Code != http.StatusOK {
		t.Fatalf("global owner status = %d, want %d", ownerRecorder.Code, http.StatusOK)
	}

	stranger := httptest.NewRequest(http.MethodGet, "/api/v1/instances/default/web/changes", nil)
	stranger = stranger.WithContext(identity.WithSession(stranger.Context(),
		identity.Session{Username: "bob", Role: write.RoleMember}))
	strangerRecorder := httptest.NewRecorder()
	api.Handler().ServeHTTP(strangerRecorder, stranger)
	if strangerRecorder.Code != http.StatusNotFound {
		t.Fatalf("stranger status = %d, want %d", strangerRecorder.Code, http.StatusNotFound)
	}
}

// TestChanges__RefuseAWriteMethod covers KOSD-C-123: the history is read-only,
// and no route replays a record into an operation.
func TestChanges__RefuseAWriteMethod(t *testing.T) {
	api := instanceServer(&instanceSource{}, &instanceAuthorizer{}, &instanceChanges{})
	recorder := instanceCall(t, api, http.MethodPost, "/api/v1/instances/default/web/changes", write.RoleOwner)
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusMethodNotAllowed)
	}
}

// TestChanges__StateAnUnwiredOrUnreadableHistory covers KOSD-C-123: a history
// that cannot be read is a failure with a reason, never an empty list that
// claims the instance never changed.
func TestChanges__StateAnUnwiredOrUnreadableHistory(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	unwired := instanceServer(source, &instanceAuthorizer{}, nil)
	if recorder := instanceCall(t, unwired, http.MethodGet, "/api/v1/instances/default/web/changes", write.RoleMember); recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("unwired status = %d, want %d", recorder.Code, http.StatusServiceUnavailable)
	}
	broken := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{err: errors.New("database unavailable")})
	if recorder := instanceCall(t, broken, http.MethodGet, "/api/v1/instances/default/web/changes", write.RoleMember); recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("broken status = %d, want %d", recorder.Code, http.StatusServiceUnavailable)
	}
}
