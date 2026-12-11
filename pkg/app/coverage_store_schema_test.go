package app

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// applyServerSideApply emulates the server-side apply patch on the fake client.
func applyServerSideApply(action clienttesting.Action) (bool, runtime.Object, error) {
	patch, ok := action.(clienttesting.PatchAction)
	if !ok {
		return false, nil, nil
	}
	applied := &unstructured.Unstructured{}
	if err := applied.UnmarshalJSON(patch.GetPatch()); err != nil {
		return true, nil, err
	}
	return true, applied, nil
}

// Traceability: C-04/C-32 (APP-TC-12) — the production store reads through the
// served class and writes only what the application allocation row grants.
func TestWriterStore__ReadsListsAndWritesAdmittedObjects(t *testing.T) {
	ctx := context.Background()
	configMap := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": "settings", "namespace": "apps",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
	}}
	application := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Application",
		"metadata": map[string]any{
			"name": "web", "namespace": "apps",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
	}}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Version: "v1", Resource: "configmaps"}:                          "ConfigMapList",
		{Group: api.Group, Version: "v1beta1", Resource: "applications"}: "ApplicationList",
	}, configMap, application)
	fake.PrependReactor("patch", "configmaps", applyServerSideApply)
	fake.PrependReactor("patch", "applications", applyServerSideApply)

	writer := &write.Writer{
		Dynamic: fake,
		Resources: map[schema.GroupKind]string{
			{Group: api.Group, Kind: "Application"}: "applications",
		},
		Scope: write.Scope{
			Namespaces: map[string]bool{"apps": true, api.SystemNamespace: true},
		},
	}
	store := NewWriterStore(writer)

	stored, err := store.Get(ctx, write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "settings"})
	if err != nil || stored.GetName() != "settings" {
		t.Fatalf("get = %+v/%v", stored, err)
	}
	if _, err := store.Get(ctx, write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "absent"}); err == nil {
		t.Fatal("a missing object reported no error")
	}

	listed, err := store.List(ctx, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "apps", "")
	if err != nil || len(listed) != 1 {
		t.Fatalf("namespaced list = %+v/%v", listed, err)
	}
	if listed, err := store.List(ctx, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "", ""); err != nil || len(listed) != 1 {
		t.Fatalf("cluster-wide list = %+v/%v", listed, err)
	}
	fake.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list failed")
	})
	if _, err := store.List(ctx, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "apps", ""); err == nil {
		t.Fatal("a list failure reported no error")
	}

	desired := configMap.DeepCopy()
	if _, err := store.Apply(ctx, "apps", desired); err != nil {
		t.Fatalf("apply the downstream object: %v", err)
	}

	statusDocument := application.DeepCopy()
	if _, err := store.ApplyStatus(ctx, statusDocument); err != nil {
		t.Fatalf("apply the status: %v", err)
	}

	record := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": "abandonment-uid-web", "namespace": api.SystemNamespace,
			"labels": map[string]any{write.AbandonmentLabel: "uid-web"},
		},
	}}
	if _, err := store.CreateRecord(ctx, record); err != nil {
		t.Fatalf("create the record: %v", err)
	}

	if err := store.Delete(ctx, "apps", write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "settings"}); err != nil {
		t.Fatalf("delete the object: %v", err)
	}
	if err := store.Delete(ctx, "apps", write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "absent"}); err == nil {
		t.Fatal("deleting a missing object reported no error")
	}

	if _, err := store.SetFinalizers(ctx, write.Ref{Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "apps", Name: "web"}, []string{Finalizer}); err != nil {
		t.Fatalf("set the finalizers: %v", err)
	}

	if err := store.RecordEvent(ctx, &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "apps", UID: "uid-web"},
	}, "Normal", "Applied", "applied", time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatalf("record the event: %v", err)
	}
	fake.PrependReactor("create", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("event stream unavailable")
	})
	if err := store.RecordEvent(ctx, &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "apps", UID: "uid-web"},
	}, "Warning", "Failed", "failed", time.Unix(1_700_000_000, 0)); err == nil {
		t.Fatal("a failed event write reported no error")
	}
}

// Traceability: C-04/C-32 — the scoped store narrows the writer's namespace and
// keeps the declared groups.
func TestWriterStore_Scoped__ReplacesOnlyTheNamespace(t *testing.T) {
	writer := &write.Writer{Scope: write.Scope{
		Namespaces: map[string]bool{"apps": true},
		Groups:     map[string]bool{api.Group: true},
	}}
	store := NewWriterStore(writer)
	scoped := store.scoped("other")
	if !scoped.Scope.Namespaces["other"] || len(scoped.Scope.Namespaces) != 1 {
		t.Fatalf("scoped namespaces = %v", scoped.Scope.Namespaces)
	}
	if !scoped.Scope.Groups[api.Group] {
		t.Fatalf("scoped groups = %v", scoped.Scope.Groups)
	}
}

// nestedStringReader serves fixed objects by kind and name.
type nestedStringReader struct {
	Store
	objects map[string]*unstructured.Unstructured
	errs    map[string]error
}

// Get implements Store.
func (s nestedStringReader) Get(_ context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	key := ref.Kind + "/" + ref.Namespace + "/" + ref.Name
	if err := s.errs[key]; err != nil {
		return nil, err
	}
	object, found := s.objects[ref.Kind+"/"+ref.Name]
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: ref.Kind}, ref.Name)
	}
	return object.DeepCopy(), nil
}

// Traceability: C-38/C-40/C-65 — the volume facts follow the bound claim and
// the persistent volume the claim names; a missing part yields what is known.
func TestStoreVolumes__VolumeFactsFollowTheBoundClaim(t *testing.T) {
	ctx := context.Background()
	objects := map[string]*unstructured.Unstructured{
		"Volume/data": {Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
			"metadata": map[string]any{"name": "data", "namespace": "apps"},
			"spec":     map[string]any{"mobility": "node-local"},
			"status":   map[string]any{"node": "node-a", "boundClaim": "data-moved"},
		}},
		"PersistentVolumeClaim/data-moved": {Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "data-moved", "namespace": "apps"},
			"spec": map[string]any{
				"storageClassName": "standard",
				"volumeName":       "pv-data",
				"resources":        map[string]any{"requests": map[string]any{"storage": "2Gi"}},
			},
			"status": map[string]any{"phase": "Bound", "capacity": map[string]any{"storage": "2Gi"}},
		}},
		"PersistentVolume/pv-data": {Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolume",
			"metadata": map[string]any{"name": "pv-data"},
			"spec":     map[string]any{"storageClassName": "fast"},
		}},
	}
	reader := nestedStringReader{objects: objects}

	facts, err := storeVolumes{store: reader}.VolumeFacts(ctx, "apps", "data")
	if err != nil {
		t.Fatalf("volume facts: %v", err)
	}
	if !facts.Found || !facts.Bound || facts.DesiredSize != "2Gi" || facts.ActualSize != "2Gi" || facts.ActualPolicy != "fast" {
		t.Fatalf("facts = %+v", facts)
	}
	if facts.Mobility != v1beta1.VolumeMobilityNodeLocal || facts.Node != "node-a" {
		t.Fatalf("placement facts = %+v", facts)
	}

	unbound := map[string]*unstructured.Unstructured{
		"Volume/logs": {Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
			"metadata": map[string]any{"name": "logs", "namespace": "apps"},
		}},
		"PersistentVolumeClaim/logs": {Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "logs", "namespace": "apps"},
			"spec":     map[string]any{"storageClassName": "standard"},
		}},
	}
	facts, err = storeVolumes{store: nestedStringReader{objects: unbound}}.VolumeFacts(ctx, "apps", "logs")
	if err != nil || !facts.Found || facts.Bound || facts.DesiredPolicy != "standard" {
		t.Fatalf("unbound facts = %+v/%v", facts, err)
	}

	noClaim := map[string]*unstructured.Unstructured{
		"Volume/pending": {Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
			"metadata": map[string]any{"name": "pending", "namespace": "apps"},
			"spec":     map[string]any{"mobility": "cluster-movable"},
			"status":   map[string]any{"node": "node-b"},
		}},
	}
	facts, err = storeVolumes{store: nestedStringReader{objects: noClaim}}.VolumeFacts(ctx, "apps", "pending")
	if err != nil || facts.Found || facts.Node != "node-b" {
		t.Fatalf("claimless facts = %+v/%v", facts, err)
	}

	boundWithoutVolume := map[string]*unstructured.Unstructured{
		"PersistentVolumeClaim/data": {Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "data", "namespace": "apps"},
			"status":   map[string]any{"phase": "Bound"},
		}},
	}
	facts, err = storeVolumes{store: nestedStringReader{objects: boundWithoutVolume}}.VolumeFacts(ctx, "apps", "data")
	if err != nil || !facts.Bound || facts.ActualPolicy != "" {
		t.Fatalf("volume without a PV = %+v/%v", facts, err)
	}

	boundWithMissingPV := map[string]*unstructured.Unstructured{
		"PersistentVolumeClaim/data": {Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "data", "namespace": "apps"},
			"spec":     map[string]any{"volumeName": "pv-absent"},
			"status":   map[string]any{"phase": "Bound"},
		}},
	}
	facts, err = storeVolumes{store: nestedStringReader{objects: boundWithMissingPV}}.VolumeFacts(ctx, "apps", "data")
	if err != nil || facts.ActualPolicy != "" {
		t.Fatalf("missing PV facts = %+v/%v", facts, err)
	}

	for _, test := range []struct {
		name string
		errs map[string]error
	}{
		{"volume read", map[string]error{"Volume/apps/data": errors.New("read failed")}},
		{"claim read", map[string]error{"PersistentVolumeClaim/apps/data": errors.New("read failed")}},
		{"pv read", map[string]error{"PersistentVolume//pv-data": errors.New("read failed")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			objects := map[string]*unstructured.Unstructured{
				"PersistentVolumeClaim/data": {Object: map[string]any{
					"apiVersion": "v1", "kind": "PersistentVolumeClaim",
					"metadata": map[string]any{"name": "data", "namespace": "apps"},
					"spec":     map[string]any{"volumeName": "pv-data"},
					"status":   map[string]any{"phase": "Bound"},
				}},
				"PersistentVolume/pv-data": {Object: map[string]any{
					"apiVersion": "v1", "kind": "PersistentVolume",
					"metadata": map[string]any{"name": "pv-data"},
				}},
			}
			_, err := storeVolumes{store: nestedStringReader{objects: objects, errs: test.errs}}.VolumeFacts(ctx, "apps", "data")
			if err == nil {
				t.Fatal("a read failure reported no error")
			}
		})
	}
}

// Traceability: C-32 (APP-TC-12) — every malformed definition is refused with
// the package rule it broke.
func TestValidateDefinition__ReportsEveryMalformedShape(t *testing.T) {
	valid := v1beta1.ApplicationDefinitionSpec{
		Template: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: web\n",
		Config:   []v1beta1.ConfigField{{Name: "mode", Type: TypeString}},
		Volumes:  []string{"data"},
	}
	digest, err := DefinitionDigest(valid)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	valid.Package.Digest = digest
	if err := ValidateDefinition(valid); err != nil {
		t.Fatalf("valid definition: %v", err)
	}

	cases := []struct {
		name string
		edit func(*v1beta1.ApplicationDefinitionSpec)
		want string
	}{
		{"missing digest", func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Package.Digest = "" }, "digest"},
		{"malformed digest", func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Package.Digest = "sha256:xyz" }, "64 hex"},
		{"content mismatch", func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Template = "changed" }, "does not match"},
		{"empty template", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Template = ""
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "translation template"},
		{"invalid schema", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Config = []v1beta1.ConfigField{{Name: "", Type: TypeString}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "config structure"},
		{"hook without a name", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Hooks = []v1beta1.Hook{{Command: []string{"true"}}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "no name"},
		{"duplicate hook", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Hooks = []v1beta1.Hook{{Name: "deploy", Command: []string{"true"}}, {Name: "deploy", Command: []string{"true"}}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "twice"},
		{"hook without a command", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Hooks = []v1beta1.Hook{{Name: "deploy"}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "no command"},
		{"negative hook timeout", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Hooks = []v1beta1.Hook{{Name: "deploy", Command: []string{"true"}, TimeoutSeconds: -1}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "negative timeout"},
		{"invalid requirement", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Requires = []v1beta1.CapabilityRequirement{{Name: ""}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "no name"},
		{"invalid resources", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Resources = &v1beta1.ResourceRequirements{Requests: v1beta1.ResourceList{CPU: "not-a-quantity"}}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "cpu"},
		{"volume without a name", func(spec *v1beta1.ApplicationDefinitionSpec) {
			spec.Volumes = []string{"data", " "}
			if digest, err := DefinitionDigest(*spec); err == nil {
				spec.Package.Digest = digest
			}
		}, "no name"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			spec := valid
			spec.Config = append([]v1beta1.ConfigField(nil), valid.Config...)
			test.edit(&spec)
			err := ValidateDefinition(spec)
			if err == nil {
				t.Fatal("a malformed definition was accepted")
			}
			var invalid *InvalidPackage
			if !errors.As(err, &invalid) {
				t.Fatalf("error %T is not *InvalidPackage: %v", err, err)
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %q does not mention %q", err, test.want)
			}
			if !strings.HasPrefix(err.Error(), "invalid application package: ") {
				t.Fatalf("error %q lacks the package prefix", err)
			}
		})
	}
}

// Traceability: C-32 — a digest is the prefix plus 64 hex digits, nothing else.
func TestValidDigest__AcceptsOnlyTheWellFormedForm(t *testing.T) {
	cases := []struct {
		text string
		want bool
	}{
		{"", false},
		{"md5:" + strings.Repeat("a", 32), false},
		{DigestPrefix + strings.Repeat("a", 63), false},
		{DigestPrefix + strings.Repeat("z", 64), false},
		{DigestPrefix + strings.Repeat("a", 64), true},
	}
	for _, test := range cases {
		if got := validDigest(test.text); got != test.want {
			t.Fatalf("validDigest(%q) = %t", test.text, got)
		}
	}
}

// Traceability: C-32 — a package render refuses malformed templates and
// documents as an invalid package, never as a retryable runtime failure.
func TestRender__ReportsEachInvalidPackage(t *testing.T) {
	input := RenderInput{Name: "web", Namespace: "apps", Config: map[string]any{}}
	cases := []struct {
		name string
		spec v1beta1.ApplicationDefinitionSpec
		want string
	}{
		{"empty template", v1beta1.ApplicationDefinitionSpec{}, "no translation template"},
		{"invalid schema", v1beta1.ApplicationDefinitionSpec{
			Template: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: web\n",
			Config:   []v1beta1.ConfigField{{Name: "mode", Type: "nope"}},
		}, "config structure"},
		{"unparseable template", v1beta1.ApplicationDefinitionSpec{Template: "{{"}, "does not parse"},
		{"failed template", v1beta1.ApplicationDefinitionSpec{
			Template: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Config.missing }}\n",
		}, "failed"},
		{"unparseable document", v1beta1.ApplicationDefinitionSpec{Template: "not: [valid"}, "not parseable"},
		{"document without a version", v1beta1.ApplicationDefinitionSpec{Template: "kind: ConfigMap\nmetadata:\n  name: web\n"}, "apiVersion or kind"},
		{"list document", v1beta1.ApplicationDefinitionSpec{Template: "apiVersion: v1\nkind: List\nitems: []\n"}, "separate documents"},
		{"document without a name", v1beta1.ApplicationDefinitionSpec{Template: "apiVersion: v1\nkind: ConfigMap\nmetadata: {}\n"}, "no name"},
		{"empty render", v1beta1.ApplicationDefinitionSpec{Template: "# nothing\n"}, "renders no object"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := Render(test.spec, input)
			if err == nil {
				t.Fatal("an invalid package rendered")
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %q does not mention %q", err, test.want)
			}
		})
	}
}

// Traceability: C-32 — confine refuses every shape a package may not render.
func TestConfine__RefusesEveryOutOfScopeShape(t *testing.T) {
	cases := []struct {
		name   string
		object map[string]any
		want   string
	}{
		{"no namespace", map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "web"}}, "declares no namespace"},
		{"cluster scoped", map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"}}, "cluster scoped"},
		{"foreign namespace", map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "web", "namespace": "other"}}, "outside the declared"},
		{"volume claim", map[string]any{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": map[string]any{"name": "data"}}, "volume template"},
		{"claim template", map[string]any{"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": map[string]any{"name": "db"},
			"spec": map[string]any{"volumeClaimTemplates": []any{map[string]any{"name": "data"}}}}, "volume claim template"},
		{"storage class", map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "web"},
			"data": map[string]any{"nested": map[string]any{"storageClassName": "fast"}}}, "storage class"},
		{"empty storage class", map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "web"}, "spec": map[string]any{"storageClassName": ""}}, ""},
		{"storage class on a label", map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "web", "labels": map[string]any{"storageClassName": "fast"}}}, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			object := &unstructured.Unstructured{Object: test.object}
			namespace := "apps"
			if test.name == "no namespace" {
				namespace = ""
			}
			err := confine(object, namespace)
			if test.want == "" {
				if err != nil {
					t.Fatalf("confine refused a legal object: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("confine error = %v, want %q", err, test.want)
			}
		})
	}
}

// Traceability: C-32 — findField reports the first offending path in sorted
// order and skips empty values and metadata carriers.
func TestFindField__ReportsTheSortedOffendingPath(t *testing.T) {
	node := map[string]any{
		"b": map[string]any{"storageClassName": "fast"},
		"a": map[string]any{"storageClassName": ""},
		"metadata": map[string]any{
			"labels":      map[string]any{"storageClassName": "fast"},
			"annotations": map[string]any{"storageClassName": "fast"},
		},
		"list": []any{map[string]any{"storageClassName": "fast"}},
	}
	path, found := findField(node, "storageClassName", nil)
	if !found || path != "b.storageClassName" {
		t.Fatalf("path = %q/%t", path, found)
	}
	path, found = findField(map[string]any{"spec": map[string]any{"storageClassName": ""}}, "storageClassName", nil)
	if found {
		t.Fatalf("an empty value reported %q", path)
	}
	path, found = findField(map[string]any{"list": []any{map[string]any{"storageClassName": "fast"}}}, "storageClassName", nil)
	if !found || path != "list.[0].storageClassName" {
		t.Fatalf("list path = %q/%t", path, found)
	}
}

// Traceability: C-32 — the config structure refuses every malformed declaration
// and checks bounds and defaults against the declared type.
func TestValidateSchema__ReportsEveryMalformedField(t *testing.T) {
	cases := []struct {
		name  string
		field v1beta1.ConfigField
		want  string
	}{
		{"no name", v1beta1.ConfigField{Type: TypeString}, "needs a name"},
		{"invalid key", v1beta1.ConfigField{Name: "1mode", Type: TypeString}, "letter followed"},
		{"duplicate", v1beta1.ConfigField{Name: "mode", Type: TypeString}, ""},
		{"reserved", v1beta1.ConfigField{Name: "size", Type: TypeString}, "owned by"},
		{"bad default", v1beta1.ConfigField{Name: "mode", Type: TypeBoolean, Default: new("maybe")}, "not a boolean"},
		{"string with enum", v1beta1.ConfigField{Name: "mode", Type: TypeString, Enum: []string{"a"}}, "neither an enum"},
		{"string with range", v1beta1.ConfigField{Name: "mode", Type: TypeString, Minimum: new("1")}, "neither an enum"},
		{"integer with enum", v1beta1.ConfigField{Name: "mode", Type: TypeInteger, Enum: []string{"a"}}, "no enum"},
		{"boolean with range", v1beta1.ConfigField{Name: "mode", Type: TypeBoolean, Maximum: new("1")}, "neither an enum"},
		{"enum without values", v1beta1.ConfigField{Name: "mode", Type: TypeEnum}, "accepted values"},
		{"enum with range", v1beta1.ConfigField{Name: "mode", Type: TypeEnum, Enum: []string{"a"}, Minimum: new("1")}, "no range"},
		{"unknown type", v1beta1.ConfigField{Name: "mode", Type: "nope"}, "unknown type"},
		{"bad minimum", v1beta1.ConfigField{Name: "mode", Type: TypeInteger, Minimum: new("x")}, "minimum is not a number"},
		{"bad maximum", v1beta1.ConfigField{Name: "mode", Type: TypeInteger, Maximum: new("x")}, "maximum is not a number"},
		{"minimum above maximum", v1beta1.ConfigField{Name: "mode", Type: TypeInteger, Minimum: new("5"), Maximum: new("1")}, "minimum is above"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateSchema([]v1beta1.ConfigField{test.field})
			if test.name == "invalid key" || test.want != "" {
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("error = %v, want %q", err, test.want)
				}
			}
		})
	}

	duplicate := ValidateSchema([]v1beta1.ConfigField{
		{Name: "mode", Type: TypeString},
		{Name: "mode", Type: TypeString},
	})
	if duplicate == nil || !strings.Contains(duplicate.Error(), "twice") {
		t.Fatalf("duplicate error = %v", duplicate)
	}
}

// Traceability: C-32 — a submitted value is normalized to the declared type and
// refused when it cannot be.
func TestResolve__ReportsEveryTypeAndRangeRefusal(t *testing.T) {
	fields := []v1beta1.ConfigField{
		{Name: "mode", Type: TypeString},
		{Name: "level", Type: TypeEnum, Enum: []string{"low", "high"}},
		{Name: "enabled", Type: TypeBoolean},
		{Name: "count", Type: TypeInteger, Minimum: new("1"), Maximum: new("4")},
		{Name: "ratio", Type: TypeNumber, Minimum: new("0.5")},
		{Name: "needed", Type: TypeString, Required: true},
		{Name: "flag", Type: TypeBoolean, Default: new("true")},
		{Name: "disabled", Type: TypeBoolean, Default: new("false")},
	}
	submitted := map[string]any{
		"mode":    "debug",
		"level":   "high",
		"enabled": true,
		"count":   int64(2),
		"ratio":   "0.75",
		"needed":  "yes",
	}
	resolved, err := Resolve(fields, submitted)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if resolved["flag"] != true || resolved["disabled"] != false || resolved["count"] != int64(2) || resolved["ratio"] != 0.75 {
		t.Fatalf("resolved = %+v", resolved)
	}

	cases := []struct {
		name      string
		fields    []v1beta1.ConfigField
		submitted map[string]any
		want      string
	}{
		{"unknown key", fields, map[string]any{"unknown": "x"}, "no such field"},
		{"reserved key", fields, map[string]any{"size": "1Gi"}, "owned by"},
		{"string type", fields, map[string]any{"mode": int64(1)}, "not a string"},
		{"enum type", fields, map[string]any{"level": int64(1)}, "not a string"},
		{"enum value", fields, map[string]any{"level": "medium"}, "one of"},
		{"boolean type", fields, map[string]any{"enabled": "true"}, "not a boolean"},
		{"integer type", fields, map[string]any{"count": "1.5"}, "not an integer"},
		{"integer range low", fields, map[string]any{"count": int64(0)}, "below the minimum"},
		{"integer range high", fields, map[string]any{"count": int64(5)}, "above the maximum"},
		{"number type", fields, map[string]any{"ratio": "fast"}, "not a number"},
		{"number range", fields, map[string]any{"ratio": "0.1"}, "below the minimum"},
		{"required missing", fields, map[string]any{}, "required"},
		{"bad default", []v1beta1.ConfigField{{Name: "mode", Type: TypeBoolean, Default: new("maybe")}}, map[string]any{}, "not a boolean"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := Resolve(test.fields, test.submitted)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}

	if resolved, err := Resolve(nil, nil); err != nil || len(resolved) != 0 {
		t.Fatalf("empty config = %+v/%v", resolved, err)
	}
	if _, err := Resolve([]v1beta1.ConfigField{{Name: "mode", Type: "nope"}}, map[string]any{}); err != nil {
		t.Fatalf("an unknown type only matters when defaulted: %v", err)
	}
	if _, err := Resolve([]v1beta1.ConfigField{{Name: "mode", Type: "nope", Default: new("x")}}, map[string]any{}); err == nil {
		t.Fatal("an unknown defaulted type resolved")
	}
	if _, err := Resolve([]v1beta1.ConfigField{{Name: "mode", Type: TypeInteger, Minimum: new("x")}}, map[string]any{"mode": int64(1)}); err == nil {
		t.Fatal("a malformed bound resolved a value")
	}
}

// Traceability: C-32 — a key is a letter followed by letters, digits or
// underscores, and never empty.
func TestValidKey__RefusesAnEmptyOrMalformedName(t *testing.T) {
	cases := []struct {
		name string
		want bool
	}{
		{"", false},
		{"_mode", false},
		{"1mode", false},
		{"mode", true},
		{"mode1", true},
		{"mode_name", true},
		{"mode-name", false},
	}
	for _, test := range cases {
		if got := validKey(test.name); got != test.want {
			t.Fatalf("validKey(%q) = %t, want %t", test.name, got, test.want)
		}
	}
}

// Traceability: C-10/C-11 — an unverified registration promises no guarantee,
// so every declared key is unsatisfied even at a matching version.
func TestCompare__ReportsAnUnverifiedCapabilityGuarantee(t *testing.T) {
	requirement := v1beta1.CapabilityRequirement{
		Name: "widgets", Version: ">=1", Guarantees: []v1beta1.GuaranteeRequirement{{Key: "fast", Bool: new(true)}},
	}
	result, err := Compare([]v1beta1.CapabilityRequirement{requirement}, []Capability{
		{Name: "widgets", Version: "2", Verified: false, Guarantees: map[string]Guarantee{"fast": {Bool: new(true)}}},
	})
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if len(result.Unsatisfied) != 1 || result.Unsatisfied[0] != "widgets.fast" {
		t.Fatalf("result = %+v", result)
	}
}

// Traceability: C-10 — at one version, a registration that promises the
// guarantees wins over one that does not, whatever the order.
func TestHighest__PrefersTheRegistrationThatPromisesTheGuarantees(t *testing.T) {
	requirement := v1beta1.CapabilityRequirement{
		Name: "widgets", Version: ">=1", Guarantees: []v1beta1.GuaranteeRequirement{{Key: "fast", Bool: new(true)}},
	}
	available := []Capability{
		{Name: "widgets", Version: "2", Verified: true, Guarantees: map[string]Guarantee{"fast": {Bool: new(false)}}},
		{Name: "widgets", Version: "2", Verified: true, Guarantees: map[string]Guarantee{"fast": {Bool: new(true)}}},
	}
	best, found := highest(requirement, available)
	if !found || best.Guarantees["fast"].Bool == nil || !*best.Guarantees["fast"].Bool {
		t.Fatalf("best = %+v/%t", best, found)
	}

	unverified := []Capability{
		{Name: "widgets", Version: "2", Verified: false},
		{Name: "widgets", Version: "2", Verified: false},
		{Name: "widgets", Version: "3", Verified: false},
	}
	best, found = highest(requirement, unverified)
	if !found || best.Version != "3" {
		t.Fatalf("unverified fallback = %+v/%t", best, found)
	}
	if best, found := highest(v1beta1.CapabilityRequirement{Name: "widgets", Version: ">=1"}, unverified); !found || best.Version != "3" {
		t.Fatalf("no-guarantee requirement = %+v/%t", best, found)
	}
	if _, found := highest(v1beta1.CapabilityRequirement{Name: "absent"}, available); found {
		t.Fatal("an absent capability was found")
	}
}

// Traceability: C-11 — a guarantee compares a boolean exactly or an enum
// against the declared value or one of its accepted set.
func TestGuaranteeMatches__ComparesEveryForm(t *testing.T) {
	on := Guarantee{Bool: new(true)}
	off := Guarantee{Bool: new(false)}
	cases := []struct {
		name     string
		required v1beta1.GuaranteeRequirement
		got      Guarantee
		want     bool
	}{
		{"matching boolean", v1beta1.GuaranteeRequirement{Bool: new(true)}, on, true},
		{"different boolean", v1beta1.GuaranteeRequirement{Bool: new(true)}, off, false},
		{"boolean against enum", v1beta1.GuaranteeRequirement{Bool: new(true)}, Guarantee{Enum: "on"}, false},
		{"matching enum", v1beta1.GuaranteeRequirement{Enum: "on"}, Guarantee{Enum: "on"}, true},
		{"different enum", v1beta1.GuaranteeRequirement{Enum: "on"}, Guarantee{Enum: "off"}, false},
		{"enum in set", v1beta1.GuaranteeRequirement{OneOf: []string{"on", "auto"}}, Guarantee{Enum: "auto"}, true},
		{"enum outside set", v1beta1.GuaranteeRequirement{OneOf: []string{"on"}}, Guarantee{Enum: "off"}, false},
		{"empty requirement", v1beta1.GuaranteeRequirement{}, Guarantee{Enum: "on"}, false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := guaranteeMatches(test.required, test.got); got != test.want {
				t.Fatalf("guaranteeMatches = %t, want %t", got, test.want)
			}
		})
	}
}

// Traceability: C-11 — an unverified registration cannot satisfy guarantees,
// and an empty requirement is always satisfied.
func TestSatisfiesGuarantees__RequiresVerification(t *testing.T) {
	if !satisfiesGuarantees(nil, Capability{}) {
		t.Fatal("an empty requirement was not satisfied")
	}
	if satisfiesGuarantees([]v1beta1.GuaranteeRequirement{{Key: "fast", Bool: new(true)}}, Capability{Verified: false}) {
		t.Fatal("an unverified registration satisfied a guarantee")
	}
	if satisfiesGuarantees([]v1beta1.GuaranteeRequirement{{Key: "fast", Bool: new(true)}},
		Capability{Verified: true, Guarantees: map[string]Guarantee{"fast": {Bool: new(true)}}}) != true {
		t.Fatal("a verified matching guarantee was not satisfied")
	}
	if satisfiesGuarantees([]v1beta1.GuaranteeRequirement{{Key: "fast", Bool: new(true)}},
		Capability{Verified: true, Guarantees: map[string]Guarantee{}}) {
		t.Fatal("a missing guarantee was satisfied")
	}
}

// Traceability: C-11 — a caret range on a zero major moves the first non-zero
// segment, as the version syntax defines.
func TestNextMajor__MovesTheFirstNonZeroSegment(t *testing.T) {
	cases := []struct{ target, want []int }{
		{[]int{2, 1, 3}, []int{3, 0, 0}},
		{[]int{0, 2, 3}, []int{0, 3, 0}},
		{[]int{0, 0, 4}, []int{0, 0, 5}},
		{[]int{0, 0}, []int{0, 0, 1}},
	}
	for _, test := range cases {
		if got := nextMajor(test.target); !reflectIntsEqual(got, test.want) {
			t.Fatalf("nextMajor(%v) = %v, want %v", test.target, got, test.want)
		}
	}
}

// reflectIntsEqual compares two integer slices.
func reflectIntsEqual(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// Traceability: C-32 — a hook without a command, with a timeout and with a
// stderr failure reports its own error.
func TestRunHook__ReportsMissingCommandsTimeoutsAndStderr(t *testing.T) {
	if err := RunHook(context.Background(), v1beta1.Hook{Name: "empty"}); err == nil {
		t.Fatal("a hook without a command ran")
	}
	if err := RunHook(context.Background(), v1beta1.Hook{Name: "timed", Command: []string{"true"}, TimeoutSeconds: 1}); err != nil {
		t.Fatalf("a hook with a timeout failed: %v", err)
	}
	err := RunHook(context.Background(), v1beta1.Hook{Name: "failing", Command: []string{"sh", "-c", "echo boom >&2; exit 1"}})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("a hook failure = %v, want the stderr detail", err)
	}
}

// Traceability: C-33 — the abandonment manifest encodes an empty set and
// refuses malformed JSON.
func TestAbandonmentManifest__EncodesAnEmptySetAndRejectsMalformedJSON(t *testing.T) {
	encoded, err := EncodeAbandonment(nil)
	if err != nil || encoded != "[]" {
		t.Fatalf("empty manifest = %q/%v", encoded, err)
	}
	if entries, err := DecodeAbandonment(""); err != nil || entries != nil {
		t.Fatalf("empty text = %v/%v", entries, err)
	}
	if _, err := DecodeAbandonment("{"); err == nil {
		t.Fatal("malformed JSON decoded")
	}
	entries := []Abandonment{{Object: v1beta1.ObjectRef{Kind: "ConfigMap", Name: "web"}, Disposition: "abandoned"}}
	encoded, err = EncodeAbandonment(entries)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := DecodeAbandonment(encoded)
	if err != nil || len(decoded) != 1 || decoded[0].Object.Name != "web" {
		t.Fatalf("round trip = %+v/%v", decoded, err)
	}
}

// Traceability: C-33 — a failure attempt count below one spends the first
// backoff step.
func TestBackoff__TreatsAZeroAttemptCountAsTheFirst(t *testing.T) {
	if got := Backoff(0); got != InitialBackoff {
		t.Fatalf("Backoff(0) = %s", got)
	}
	if got := Backoff(10); got != MaxBackoff {
		t.Fatalf("Backoff(10) = %s", got)
	}
}

// Traceability: C-67 — pod template reads handle every workload shape and
// refuse a template that is not a map.
func TestConvergeHelpers__ReadPodTemplatesAndRefuseMalformedContainers(t *testing.T) {
	cronJob := &unstructured.Unstructured{Object: map[string]any{"kind": "CronJob", "spec": map[string]any{
		"jobTemplate": map[string]any{"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{"name": "app"}},
		}}}},
	}}}
	if pod := podTemplate(cronJob); pod == nil {
		t.Fatal("a CronJob template read as nil")
	}
	if pod := podTemplate(&unstructured.Unstructured{Object: map[string]any{"kind": "ConfigMap"}}); pod != nil {
		t.Fatal("a non-workload read a pod template")
	}
	if pod := podTemplate(&unstructured.Unstructured{Object: map[string]any{"kind": "Deployment"}}); pod != nil {
		t.Fatal("a template-less Deployment read a pod template")
	}
	if pod := podTemplate(&unstructured.Unstructured{Object: map[string]any{
		"kind": "Deployment", "spec": map[string]any{"template": map[string]any{"spec": "not-a-map"}},
	}}); pod != nil {
		t.Fatal("a non-map template read as a pod")
	}

	pod := map[string]any{
		"containers":     "not-a-list",
		"initContainers": []any{"not-a-map", map[string]any{"name": "init"}},
	}
	convergeResources(pod, &v1beta1.ResourceRequirements{})
	convergeResources(pod, &v1beta1.ResourceRequirements{
		Requests: v1beta1.ResourceList{CPU: "10m"},
	})
	init, ok := pod["initContainers"].([]any)[1].(map[string]any)
	if !ok {
		t.Fatal("the init container changed shape")
	}
	if resources, ok := init["resources"].(map[string]any); !ok || resources["requests"] == nil {
		t.Fatalf("init container resources = %v", init["resources"])
	}
	if _, present := pod["containers"]; !present {
		t.Fatal("a malformed container list was deleted")
	}

	if !ResourcesEmpty(nil) || !ResourcesEmpty(&v1beta1.ResourceRequirements{}) {
		t.Fatal("an empty resource set read as declared")
	}
	if ResourcesEmpty(&v1beta1.ResourceRequirements{Requests: v1beta1.ResourceList{CPU: "10m"}}) {
		t.Fatal("a declared request read as empty")
	}
}

// listOnlyStore serves one fixed list for every class.
type listOnlyStore struct {
	Store
	list    []unstructured.Unstructured
	listErr error
}

// List implements Store.
func (s listOnlyStore) List(context.Context, schema.GroupVersionResource, string, string) ([]unstructured.Unstructured, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.list, nil
}

// Traceability: C-67 — the LimitRange projection names the first sorted
// namespace object that supplies container defaults, and an empty namespace
// names none.
func TestLimitRangeName__SelectsTheFirstContainerDefaultLimitRange(t *testing.T) {
	defaulted := func(name string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "LimitRange",
			"metadata": map[string]any{"name": name, "namespace": "apps"},
			"spec": map[string]any{"limits": []any{map[string]any{
				"type": "Container", "default": map[string]any{"cpu": "100m"},
			}}},
		}}
	}
	controller := NewController(listOnlyStore{list: []unstructured.Unstructured{
		defaulted("z-first"),
		defaulted("a-first"),
		{Object: map[string]any{"apiVersion": "v1", "kind": "LimitRange", "metadata": map[string]any{"name": "no-defaults"},
			"spec": map[string]any{"limits": []any{map[string]any{"type": "Container"}}}}},
		{Object: map[string]any{"apiVersion": "v1", "kind": "LimitRange", "metadata": map[string]any{"name": "pod-type"},
			"spec": map[string]any{"limits": []any{map[string]any{"type": "Pod", "default": map[string]any{"cpu": "100m"}}}}}},
		{Object: map[string]any{"apiVersion": "v1", "kind": "LimitRange", "metadata": map[string]any{"name": "malformed"},
			"spec": map[string]any{"limits": []any{"not-a-map"}}}},
		{Object: map[string]any{"apiVersion": "v1", "kind": "LimitRange", "metadata": map[string]any{"name": "no-limits"}}},
	}}, Options{})
	name, err := controller.limitRangeName(context.Background(), "apps")
	if err != nil || name != "a-first" {
		t.Fatalf("limit range = %q/%v", name, err)
	}
	if name, err := controller.limitRangeName(context.Background(), ""); err != nil || name != "" {
		t.Fatalf("empty namespace = %q/%v", name, err)
	}
	failing := NewController(listOnlyStore{listErr: errors.New("list failed")}, Options{})
	if _, err := failing.limitRangeName(context.Background(), "apps"); err == nil {
		t.Fatal("a list failure reported no error")
	}

	for _, test := range []struct {
		name   string
		object map[string]any
		want   bool
	}{
		{"default", map[string]any{"spec": map[string]any{"limits": []any{map[string]any{"type": "Container", "default": map[string]any{"cpu": "1"}}}}}, true},
		{"default request", map[string]any{"spec": map[string]any{"limits": []any{map[string]any{"type": "Container", "defaultRequest": map[string]any{"cpu": "1"}}}}}, true},
		{"other type", map[string]any{"spec": map[string]any{"limits": []any{map[string]any{"type": "Pod", "default": map[string]any{"cpu": "1"}}}}}, false},
		{"no limits", map[string]any{"spec": map[string]any{}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := suppliesContainerDefaults(&unstructured.Unstructured{Object: test.object}); got != test.want {
				t.Fatalf("suppliesContainerDefaults = %t", got)
			}
		})
	}
}

// Traceability: C-47 — only a crashed provider's capabilities are reported, and
// a malformed declaration contributes none.
func TestStoreProviders__ReportsOnlyCrashedProviderCapabilities(t *testing.T) {
	healthy := unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Provider",
		"metadata": map[string]any{"name": "healthy"},
		"status":   map[string]any{"health": map[string]any{"state": "Healthy"}},
		"spec":     map[string]any{"capabilities": []any{map[string]any{"name": "storage"}}},
	}}
	crashed := unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Provider",
		"metadata": map[string]any{"name": "crashed"},
		"status":   map[string]any{"health": map[string]any{"state": "Unavailable"}},
		"spec": map[string]any{"capabilities": []any{
			map[string]any{"name": "storage"},
			map[string]any{"name": ""},
			"not-a-map",
		}},
	}}
	providers := storeProviders{store: listOnlyStore{list: []unstructured.Unstructured{healthy, crashed}}}
	unavailable, err := providers.UnavailableCapabilities(context.Background())
	if err != nil || len(unavailable) != 1 || unavailable[0] != "storage" {
		t.Fatalf("unavailable = %v/%v", unavailable, err)
	}
	failing := storeProviders{store: listOnlyStore{listErr: errors.New("list failed")}}
	if _, err := failing.UnavailableCapabilities(context.Background()); err == nil {
		t.Fatal("a list failure reported no error")
	}
}

// Traceability: C-19 — the controller reports whether it holds the reference
// gate an uninstall needs.
func TestReferencesInstalled__ReportsTheGate(t *testing.T) {
	if (NewController(&statusStore{}, Options{})).ReferencesInstalled() {
		t.Fatal("a controller without a gate reported the gate installed")
	}
	if !(NewController(&statusStore{}, Options{References: fixedGate{}})).ReferencesInstalled() {
		t.Fatal("a controller with a gate reported it missing")
	}
}
