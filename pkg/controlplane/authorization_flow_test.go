package controlplane_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// flowSource serves the objects the write path reads from the cluster.
type flowSource struct {
	objects map[string]controlplane.ObservedObject
}

func flowKey(objectType controlplane.ObjectType, namespace, name string) string {
	return objectType.Group + "|" + objectType.Kind + "|" + namespace + "|" + name
}

// Get implements controlplane.ObjectSource.
func (s *flowSource) Get(_ context.Context, objectType controlplane.ObjectType, namespace, name string) (controlplane.ObservedObject, error) {
	observed, found := s.objects[flowKey(objectType, namespace, name)]
	if !found {
		return controlplane.ObservedObject{}, apierrors.NewNotFound(
			schema.GroupResource{Group: objectType.Group, Resource: objectType.Resource}, name)
	}
	return observed, nil
}

// List implements controlplane.ObjectSource.
func (s *flowSource) List(context.Context, controlplane.ObjectType, string) ([]controlplane.ObservedObject, error) {
	return nil, nil
}

// policyAuthorizer decides every request as one fixed Member session.
type policyAuthorizer struct {
	policy  *access.Policy
	session access.Session
}

// Decide implements controlplane.Authorizer.
func (a policyAuthorizer) Decide(ctx context.Context, request controlplane.Request) (controlplane.Grant, error) {
	return a.policy.Decide(ctx, a.session, request)
}

var applicationType = controlplane.ObjectType{
	Group: api.Group, Version: "v1beta1", Kind: "Application", Resource: "applications", Namespaced: true,
}

var definitionType = controlplane.ObjectType{
	Group: api.Group, Version: "v1beta1", Kind: "ApplicationDefinition", Resource: "applicationdefinitions",
}

// servedDefinition is one valid definition declaring the given volume names.
func servedDefinition(t *testing.T, volumes []string) *unstructured.Unstructured {
	t.Helper()
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "db"},
		Spec: v1beta1.ApplicationDefinitionSpec{
			Package:  v1beta1.PackageIdentity{Version: "1.0.0"},
			Config:   []v1beta1.ConfigField{{Name: "user", Type: "string"}},
			Template: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
			Volumes:  append([]string(nil), volumes...),
		},
	}
	digest, err := app.DefinitionDigest(definition.Spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	definition.Spec.Package.Digest = digest
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		t.Fatalf("encode the definition: %v", err)
	}
	return &unstructured.Unstructured{Object: document}
}

// authServer builds the API over a fake cluster with one definition.
func authServer(t *testing.T, source *flowSource, volumes []string) (*controlplane.Server, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	definition := servedDefinition(t, volumes)
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationType.GVR(): "ApplicationList",
		definitionType.GVR():  "ApplicationDefinitionList",
	}, definition)
	policy := &access.Policy{Objects: source}
	server, err := controlplane.New(controlplane.Config{
		Dynamic:    client,
		Source:     source,
		Authorizer: policyAuthorizer{policy: policy, session: access.Session{Username: "alice", Role: write.RoleMember}},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server, client
}

// applicationBody is one application write the served definition accepts.
func applicationBody(t *testing.T, name string, volumes []string, owner string) []byte {
	t.Helper()
	spec := map[string]any{
		"definitionRef": "db",
		"namespace":     "apps",
		"config":        map[string]any{"user": "app"},
	}
	if owner != "" {
		spec["owner"] = owner
	}
	if volumes != nil {
		spec["volumes"] = volumes
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec":       spec,
	})
	if err != nil {
		t.Fatalf("encode the application: %v", err)
	}
	return body
}

// storedApplication is one application the store already holds.
func storedApplication(volumes []string, owner string) map[string]any {
	spec := map[string]any{
		"definitionRef": "db",
		"namespace":     "apps",
		"config":        map[string]any{"user": "app"},
		"owner":         owner,
	}
	if len(volumes) > 0 {
		values := make([]any, len(volumes))
		for index, name := range volumes {
			values[index] = name
		}
		spec["volumes"] = values
	}
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "one", "namespace": "default", "resourceVersion": "7"},
		"spec":       spec,
	}
}

// volumeObject is one stored volume owned by one account (C-38, C-60).
func volumeObject(namespace, name, owner string) map[string]any {
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Volume",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"owner": owner, "mobility": "cluster-movable"},
	}
}

// observed wraps one object as a source observation.
func observed(object map[string]any) (string, controlplane.ObservedObject) {
	objectType := controlplane.ObjectType{Group: api.Group, Kind: textOf(object, "kind")}
	if objectType.Kind == "Volume" {
		objectType = controlplane.ObjectType{Group: api.Group, Kind: "Volume", Resource: "volumes", Namespaced: true}
	}
	metadata, _ := object["metadata"].(map[string]any)
	namespace, _ := metadata["namespace"].(string)
	name, _ := metadata["name"].(string)
	return flowKey(objectType, namespace, name), controlplane.ObservedObject{Object: object, ObservedAt: time.Now()}
}

// textOf reads a top-level string.
func textOf(object map[string]any, key string) string {
	value, _ := object[key].(string)
	return value
}

// createCall posts one application create.
func createCall(t *testing.T, server *controlplane.Server, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources/Application?namespace=default", bytes.NewReader(body))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// applyCall posts one desired-set apply.
func applyCall(t *testing.T, server *controlplane.Server, objects ...map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := json.Marshal(controlplane.SetRequest{Objects: objects})
	if err != nil {
		t.Fatalf("encode the set: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/apply-requests", bytes.NewReader(encoded))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// TestApplicationCreate__RefusesAVolumeTheSessionDoesNotOwn covers C-59/C-60 on
// the single-object entry: the reference the write lands is judged, and a
// refused write lands nothing.
func TestApplicationCreate__RefusesAVolumeTheSessionDoesNotOwn(t *testing.T) {
	source := &flowSource{objects: map[string]controlplane.ObservedObject{}}
	key, object := observed(volumeObject("apps", "data", "bob"))
	source.objects[key] = object
	server, client := authServer(t, source, []string{"data"})

	writes := 0
	client.PrependReactor("create", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
		writes++
		return false, nil, nil
	})
	response := createCall(t, server, applicationBody(t, "two", []string{"data"}, ""))
	if response.Code != http.StatusForbidden {
		t.Fatalf("create = %d, want %d; body %s", response.Code, http.StatusForbidden, response.Body)
	}
	if writes != 0 {
		t.Fatalf("a refused create wrote %d objects", writes)
	}
}

// TestApplicationCreate__WritesTheDeclaredDefaultWhenNoVolumeExists covers
// KOSD-TC-223: the default volume name is materialized, and the same ownership
// rule sees it before the write.
func TestApplicationCreate__WritesTheDeclaredDefaultWhenNoVolumeExists(t *testing.T) {
	source := &flowSource{objects: map[string]controlplane.ObservedObject{}}
	server, client := authServer(t, source, []string{"data"})

	response := createCall(t, server, applicationBody(t, "two", nil, ""))
	if response.Code != http.StatusAccepted {
		t.Fatalf("create = %d, want %d; body %s", response.Code, http.StatusAccepted, response.Body)
	}
	stored, err := client.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "two", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the created application: %v", err)
	}
	got, _, err := unstructured.NestedStringSlice(stored.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if len(got) != 1 || got[0] != "data" {
		t.Fatalf("volume set = %v, want [data]", got)
	}
}

// TestApplicationApply__JudgesTheStoredVolumeSetOfAnUpdate covers C-59/C-60 on
// the desired-set entry: the update keeps the stored volume names, and the
// ownership rule judges the merged set, not only the submitted one.
func TestApplicationApply__JudgesTheStoredVolumeSetOfAnUpdate(t *testing.T) {
	stored := storedApplication([]string{"cache", "logs"}, "alice")
	source := &flowSource{objects: map[string]controlplane.ObservedObject{}}
	key, object := observed(stored)
	source.objects[key] = object
	for _, volume := range []struct{ name, owner string }{{"cache", "alice"}, {"logs", "bob"}} {
		key, object := observed(volumeObject("apps", volume.name, volume.owner))
		source.objects[key] = object
	}
	server, client := authServer(t, source, nil)

	writes := 0
	client.PrependReactor("update", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
		writes++
		return false, nil, nil
	})
	// The submission names no volumes, so the stored {cache, logs} is the set the
	// update keeps; logs belongs to another account, so the write is refused.
	desired := storedApplication(nil, "alice")
	delete(desired["metadata"].(map[string]any), "resourceVersion")
	response := applyCall(t, server, desired)
	if response.Code != http.StatusForbidden {
		t.Fatalf("apply = %d, want %d; body %s", response.Code, http.StatusForbidden, response.Body)
	}
	if writes != 0 {
		t.Fatalf("a refused apply wrote %d objects", writes)
	}
}

// authServerForSession builds the API over the given definition names with the
// authorization of one session.
func authServerForSession(t *testing.T, source *flowSource, volumes []string, session access.Session) (*controlplane.Server, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	definition := servedDefinition(t, volumes)
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationType.GVR(): "ApplicationList",
		definitionType.GVR():  "ApplicationDefinitionList",
	}, definition)
	policy := &access.Policy{Objects: source}
	server, err := controlplane.New(controlplane.Config{
		Dynamic:    client,
		Source:     source,
		Authorizer: policyAuthorizer{policy: policy, session: session},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server, client
}

// TestApplicationCreate__AnswersTheRoleBeforeTheVolumeChecks covers C-59 on
// both create entries: a session that may not write learns that from the role
// decision, not from a field of the package. The definition default would be
// refused as retained data on the materialization step, so a 400 here would
// report a field judgement to a caller that has no write.
func TestApplicationCreate__AnswersTheRoleBeforeTheVolumeChecks(t *testing.T) {
	guest := access.Session{Username: "guest", Role: write.RoleGuest}
	cases := []struct {
		name string
		call func(*testing.T, *controlplane.Server, *dynamicfake.FakeDynamicClient) *httptest.ResponseRecorder
	}{
		{name: "single object", call: func(t *testing.T, server *controlplane.Server, _ *dynamicfake.FakeDynamicClient) *httptest.ResponseRecorder {
			return createCall(t, server, applicationBody(t, "two", nil, ""))
		}},
		{name: "desired set", call: func(t *testing.T, server *controlplane.Server, _ *dynamicfake.FakeDynamicClient) *httptest.ResponseRecorder {
			desired := map[string]any{
				"apiVersion": api.Group + "/v1beta1",
				"kind":       "Application",
				"metadata":   map[string]any{"name": "two", "namespace": "default"},
				"spec":       map[string]any{"definitionRef": "db", "namespace": "apps", "config": map[string]any{"user": "app"}},
			}
			return applyCall(t, server, desired)
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			source := &flowSource{objects: map[string]controlplane.ObservedObject{}}
			key, object := observed(volumeObject("apps", "data", "bob"))
			source.objects[key] = object
			// The name also carries a claim no volume binds, so a conflict
			// exists behind the reference the session may not use.
			claimKey, claim := observed(map[string]any{
				"apiVersion": "v1",
				"kind":       "PersistentVolumeClaim",
				"metadata":   map[string]any{"name": "data", "namespace": "apps"},
			})
			source.objects[claimKey] = claim
			server, client := authServerForSession(t, source, []string{"data"}, guest)
			writes := 0
			client.PrependReactor("create", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
				writes++
				return false, nil, nil
			})
			response := test.call(t, server, client)
			if response.Code != http.StatusForbidden {
				t.Fatalf("%s = %d, want %d; body %s", test.name, response.Code, http.StatusForbidden, response.Body)
			}
			if writes != 0 {
				t.Fatalf("a refused %s wrote %d objects", test.name, writes)
			}
		})
	}
}

// planCall posts one desired-set preflight.
func planCall(t *testing.T, server *controlplane.Server, objects ...map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := json.Marshal(controlplane.SetRequest{Objects: objects})
	if err != nil {
		t.Fatalf("encode the set: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/plan-requests", bytes.NewReader(encoded))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// installObject is one application create the served definition accepts.
func installObject(name string, volumes []string) map[string]any {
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

// TestApplicationInstall__AnswersAMemberAgainstAnothersVolume covers C-59/C-60
// on both entries: a Member that may write applications still may not reference
// another account's volume, whether the name is a definition default or listed
// explicitly. Preflight and commit answer 403 without disclosing the volume or
// its conflicts, and neither writes.
func TestApplicationInstall__AnswersAMemberAgainstAnothersVolume(t *testing.T) {
	for _, test := range []struct {
		name    string
		volumes []string
	}{
		{name: "the default is another account's volume"},
		{name: "the explicit name is another account's volume", volumes: []string{"data"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &flowSource{objects: map[string]controlplane.ObservedObject{}}
			key, object := observed(volumeObject("apps", "data", "bob"))
			source.objects[key] = object
			server, client := authServer(t, source, []string{"data"})
			writes := 0
			for _, verb := range []string{"create", "update"} {
				client.PrependReactor(verb, "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
					writes++
					return false, nil, nil
				})
			}
			for _, call := range []struct {
				name   string
				invoke func() *httptest.ResponseRecorder
			}{
				{name: "preflight", invoke: func() *httptest.ResponseRecorder {
					return planCall(t, server, installObject("two", test.volumes))
				}},
				{name: "commit", invoke: func() *httptest.ResponseRecorder {
					return applyCall(t, server, installObject("two", test.volumes))
				}},
			} {
				response := call.invoke()
				if response.Code != http.StatusForbidden {
					t.Fatalf("%s = %d, want %d; body %s", call.name, response.Code, http.StatusForbidden, response.Body)
				}
				body := response.Body.String()
				if !strings.Contains(body, controlplane.CodePermissionDenied) {
					t.Fatalf("%s body %s does not report the permission refusal", call.name, body)
				}
				for _, leak := range []string{"已存在", "释放标记", "可用绑定", "绑定声明"} {
					if strings.Contains(body, leak) {
						t.Fatalf("%s body %s discloses the volume conflict %q", call.name, body, leak)
					}
				}
			}
			if writes != 0 {
				t.Fatalf("a refused install wrote %d objects", writes)
			}
		})
	}
}

// TestApplicationInstall__AdmitsAMembersOwnVolume covers the admitted side of
// C-122: a Member listing its own volume passes preflight and commit, the
// written application keeps the declared name, and the volume's actual binding
// is left as the render reads it (a migrated binding is not rewritten).
func TestApplicationInstall__AdmitsAMembersOwnVolume(t *testing.T) {
	source := &flowSource{objects: map[string]controlplane.ObservedObject{}}
	volume := volumeObject("apps", "data", "alice")
	volume["status"] = map[string]any{"boundClaim": "data-migrated"}
	key, object := observed(volume)
	source.objects[key] = object
	server, client := authServer(t, source, []string{"data"})

	preflight := planCall(t, server, installObject("two", []string{"data"}))
	if preflight.Code != http.StatusOK {
		t.Fatalf("preflight = %d, want %d; body %s", preflight.Code, http.StatusOK, preflight.Body)
	}
	var planned struct {
		Plan struct {
			Create []struct {
				Ref struct {
					Name string `json:"name"`
				} `json:"ref"`
			} `json:"create"`
		} `json:"plan"`
	}
	if err := json.Unmarshal(preflight.Body.Bytes(), &planned); err != nil {
		t.Fatalf("decode the plan: %v", err)
	}
	if len(planned.Plan.Create) != 1 || planned.Plan.Create[0].Ref.Name != "two" {
		t.Fatalf("plan create = %v, want the application", planned.Plan.Create)
	}

	commit := createCall(t, server, applicationBody(t, "two", []string{"data"}, ""))
	if commit.Code != http.StatusAccepted {
		t.Fatalf("commit = %d, want %d; body %s", commit.Code, http.StatusAccepted, commit.Body)
	}
	stored, err := client.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "two", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the created application: %v", err)
	}
	volumes, _, err := unstructured.NestedStringSlice(stored.Object, "spec", "volumes")
	if err != nil {
		t.Fatalf("read the created volume set: %v", err)
	}
	if len(volumes) != 1 || volumes[0] != "data" {
		t.Fatalf("volume set = %v, want [data]", volumes)
	}
	kept, found := source.objects[key]
	if !found {
		t.Fatal("the volume was removed from the source")
	}
	if bound := nestedFieldOfTest(kept.Object, "status", "boundClaim"); bound != "data-migrated" {
		t.Fatalf("bound claim = %v, want the migrated binding left as it was", bound)
	}
}

// nestedFieldOfTest reads a value below a chain of map keys.
func nestedFieldOfTest(object map[string]any, path ...string) any {
	value, _, _ := unstructured.NestedFieldNoCopy(object, path...)
	return value
}
