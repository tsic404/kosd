package controlplane

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/reference"
)

// referenceClassKinds is the extension class the cases judge: its objects carry
// one declared reference to an Application.
type referenceClassKinds struct{ references []reference.Reference }

// ObjectClass implements ExtensionKinds.
func (k referenceClassKinds) ObjectClass(group, kind string) (ExtensionObjectClass, bool) {
	if group != "desktop.example.test" || kind != "DesktopEntry" {
		return ExtensionObjectClass{}, false
	}
	return ExtensionObjectClass{Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true, References: k.references}, true
}

// referenceClass is the declaration every case starts from.
func referenceClass() referenceClassKinds {
	return referenceClassKinds{references: []reference.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}}}
}

// entryObject renders one extension object naming an application with the given
// basis.
func entryObject(name, application, uid, version string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.example.test/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": name, "namespace": "apps"},
		"spec": map[string]any{"applicationRef": map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Application", "namespace": "apps", "name": application,
			"uid": uid, "resourceVersion": version,
		}},
	}}
}

// applicationObject renders the referenced Application as the cluster holds it.
func applicationObject(uid, version string, deleting bool) *unstructured.Unstructured {
	metadata := map[string]any{"name": "shop", "namespace": "apps", "uid": uid, "resourceVersion": version}
	if deleting {
		metadata["deletionTimestamp"] = "2026-12-01T00:00:00Z"
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Application", "metadata": metadata,
	}}
}

// referenceGateEndpoint is where the cases' reference gate is served.
const referenceGateEndpoint = "https://gate.example.test"

// referenceGateObjects renders the one admission configuration the cases judge:
// present with every declared class unless the case removes or rewrites it.
func referenceGateObjects(class reference.Class) []runtime.Object {
	document, err := reference.WebhookConfiguration([]reference.Class{class}, reference.WebhookEndpoint{
		URL: referenceGateEndpoint, CABundle: []byte("test-ca"),
	})
	if err != nil {
		panic(err)
	}
	return []runtime.Object{document}
}

// referenceServer builds a control plane over the given objects.
func referenceServer(t *testing.T, extensions ExtensionKinds, objects ...runtime.Object) *Server {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: "v1beta1", Resource: "applications"}:                                              "ApplicationList",
		{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"}:                                    "DesktopEntryList",
		{Group: reference.WebhookGroup, Version: reference.WebhookVersion, Resource: reference.WebhookConfigResource}: "ValidatingWebhookConfigurationList",
	}, objects...)
	server, err := New(Config{
		Dynamic:    client,
		Extensions: extensions,
		References: &reference.Service{
			Dynamic:  client,
			Endpoint: reference.WebhookEndpoint{URL: referenceGateEndpoint, CABundle: []byte("test-ca")},
			Registry: &reference.MemoryRegistry{},
		},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

// classFor is the class identity the gate reads.
func classFor() reference.Class {
	return reference.Class{
		Group: "desktop.example.test", Kind: "DesktopEntry", Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true,
		References: []reference.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
	}
}

// TestJudgeReferencesRefusesABasisThatDoesNotHold covers C-97's four refusals
// through the control plane's own judgement: a missing basis, a replaced
// object, a version the object moved past, and a removal that started.
func TestJudgeReferencesRefusesABasisThatDoesNotHold(t *testing.T) {
	cases := []struct {
		name   string
		desire *unstructured.Unstructured
		live   *unstructured.Unstructured
	}{
		{"no basis", entryObject("entry", "shop", "", ""), applicationObject("u1", "7", false)},
		{"replaced", entryObject("entry", "shop", "u2", "7"), applicationObject("u1", "7", false)},
		{"stale", entryObject("entry", "shop", "u1", "8"), applicationObject("u1", "7", false)},
		{"removing", entryObject("entry", "shop", "u1", "7"), applicationObject("u1", "7", true)},
		{"gone", entryObject("entry", "shop", "u1", "7"), nil},
	}
	for _, test := range cases {
		objects := referenceGateObjects(classFor())
		if test.live != nil {
			objects = append(objects, test.live)
		}
		server := referenceServer(t, referenceClass(), objects...)
		failure := server.judgeReferences(context.Background(), test.desire, nil)
		if failure == nil {
			t.Fatalf("%s: the write was admitted", test.name)
		}
		if failure.Code != CodeReferenceRefused {
			t.Fatalf("%s: code = %q, want %q", test.name, failure.Code, CodeReferenceRefused)
		}
		if failure.SideEffects != SideEffectsNone || failure.Retryable {
			t.Fatalf("%s: a refusal must leave nothing behind and not be retryable: %+v", test.name, failure)
		}
	}
}

// TestJudgeReferencesAdmitsAHeldBasis covers the allowed write: the referenced
// object still carries the identity and version the request read.
func TestJudgeReferencesAdmitsAHeldBasis(t *testing.T) {
	server := referenceServer(t, referenceClass(),
		append(referenceGateObjects(classFor()), applicationObject("u1", "7", false))...)
	if failure := server.judgeReferences(context.Background(), entryObject("entry", "shop", "u1", "7"), nil); failure != nil {
		t.Fatalf("a held basis was refused: %+v", failure)
	}
}

// TestJudgeReferencesLeavesARetainedReferenceAlone covers C-19's retained rule:
// a reference the stored object already carries is not judged again, even while
// the target is being removed.
func TestJudgeReferencesLeavesARetainedReferenceAlone(t *testing.T) {
	server := referenceServer(t, referenceClass(),
		append(referenceGateObjects(classFor()), applicationObject("u1", "7", true))...)
	stored := entryObject("entry", "shop", "u1", "7")
	desired := entryObject("entry", "shop", "u1", "7")
	desired.SetLabels(map[string]string{"stage": "reviewed"})
	if failure := server.judgeReferences(context.Background(), desired, stored); failure != nil {
		t.Fatalf("a retained reference was refused: %+v", failure)
	}
}

// TestJudgeReferencesIgnoresAnUndeclaredPath covers C-98: a value at a path the
// class does not declare is not a reference and is not judged.
func TestJudgeReferencesIgnoresAnUndeclaredPath(t *testing.T) {
	server := referenceServer(t, referenceClass(), referenceGateObjects(classFor())...)
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
		"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec":     map[string]any{"sameShape": map[string]any{"kind": "Application", "name": "shop"}},
	}}
	if failure := server.judgeReferences(context.Background(), object, nil); failure != nil {
		t.Fatalf("an undeclared path was judged: %+v", failure)
	}
}

// TestJudgeReferencesRefusesAnUnavailableGate covers C-97's backstop: a policy
// that is absent, disabled or configured to allow a failed evaluation is not a
// gate, and the control plane refuses the reference instead of relying on it.
func TestJudgeReferencesRefusesAnUnavailableGate(t *testing.T) {
	documents := referenceGateObjects(classFor())
	configuration := documents[0].(*unstructured.Unstructured)
	open := configuration.DeepCopy()
	webhooks, _, _ := unstructured.NestedSlice(open.Object, "webhooks")
	entry, _ := webhooks[0].(map[string]any)
	entry["failurePolicy"] = "Ignore"
	_ = unstructured.SetNestedSlice(open.Object, []any{entry}, "webhooks")
	missingEntry := configuration.DeepCopy()
	_ = unstructured.SetNestedSlice(missingEntry.Object, []any{}, "webhooks")
	cases := []struct {
		name    string
		objects []runtime.Object
	}{
		{"missing configuration", []runtime.Object{applicationObject("u1", "7", false)}},
		{"missing entry", []runtime.Object{missingEntry, applicationObject("u1", "7", false)}},
		{"failure open", []runtime.Object{open, applicationObject("u1", "7", false)}},
	}
	for _, test := range cases {
		server := referenceServer(t, referenceClass(), test.objects...)
		failure := server.judgeReferences(context.Background(), entryObject("entry", "shop", "u1", "7"), nil)
		if failure == nil {
			t.Fatalf("%s: the write was admitted without a gate", test.name)
		}
		if failure.Code != CodeReferenceGateUnavailable {
			t.Fatalf("%s: code = %q, want %q", test.name, failure.Code, CodeReferenceGateUnavailable)
		}
		if !failure.Retryable {
			t.Fatalf("%s: an unavailable gate is retryable once restored: %+v", test.name, failure)
		}
	}
}

// TestReferenceGateUnavailableIsRetryableAndHasNoSideEffects covers C-12's retry
// rule for the 503: the request changed nothing and repeating it can work once
// the gate is restored.
func TestReferenceGateUnavailableIsRetryableAndHasNoSideEffects(t *testing.T) {
	failure := referenceGateUnavailable(reference.ReasonConfigMissing)
	if !failure.Retryable || failure.SideEffects != SideEffectsNone {
		t.Fatalf("gate unavailable = %+v, want retryable with no side effects", failure)
	}
	if status := statusOf(failure); status != 503 {
		t.Fatalf("status = %d, want 503", status)
	}
}

// statusOf is the transport status one failure answers with.
func statusOf(failure *Error) int {
	return failure.status()
}

var _ = metav1.Now

// TestJudgeReferencesRefusesAGateThatDoesNotCoverTheWrite covers C-97's backstop
// for a policy or binding that keeps its name but excludes this write: the
// control plane answers 503 instead of relying on a gate the cluster would not
// apply.
func TestJudgeReferencesRefusesAGateThatDoesNotCoverTheWrite(t *testing.T) {
	documents := referenceGateObjects(classFor())
	configuration := documents[0].(*unstructured.Unstructured).DeepCopy()
	webhooks, _, _ := unstructured.NestedSlice(configuration.Object, "webhooks")
	entry, _ := webhooks[0].(map[string]any)
	delete(entry, "matchConditions")
	_ = unstructured.SetNestedSlice(configuration.Object, []any{entry}, "webhooks")
	server := referenceServer(t, referenceClass(), configuration, applicationObject("u1", "7", false))
	failure := server.judgeReferences(context.Background(), entryObject("entry", "shop", "u1", "7"), nil)
	if failure == nil || failure.Code != CodeReferenceGateUnavailable {
		t.Fatalf("a binding that excludes the write: %+v, want %q", failure, CodeReferenceGateUnavailable)
	}
}

// TestExecuteDoesNotOverwriteAFormalObjectThatTookTheName covers C-05's and
// C-12's rule for the accepted set: a formal object that took the name before the
// placeholder is written is left exactly as it is.
func TestExecuteDoesNotOverwriteAFormalObjectThatTookTheName(t *testing.T) {
	server := referenceServer(t, referenceClass(), append(referenceGateObjects(classFor()), applicationObject("u1", "7", false))...)
	resource := server.dynamic.Resource(ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries"}.GVR()).Namespace("apps")
	formal := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
		"metadata": map[string]any{"name": "raced", "namespace": "apps",
			"labels": map[string]any{"managed-by": "someone-else"}, "resourceVersion": "5"},
		"spec": map[string]any{"note": "written by another request"},
	}}
	if _, err := resource.Create(context.Background(), formal, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the formal object: %v", err)
	}
	before, err := resource.Get(context.Background(), "raced", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the seeded object: %v", err)
	}
	plan := &Plan{Create: []PlannedObject{{Ref: ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "raced"},
		objectType: ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries", Namespaced: true}}}}
	desired := []desiredObject{{Ref: plan.Create[0].Ref, Type: plan.Create[0].objectType, Object: entryObject("raced", "shop", "u1", "7")}}
	server.execute(context.Background(), plan, desired, map[string]Grant{})
	after, err := resource.Get(context.Background(), "raced", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the object: %v", err)
	}
	if after.GetResourceVersion() != before.GetResourceVersion() {
		t.Fatalf("the formal object was rewritten: %s -> %s", before.GetResourceVersion(), after.GetResourceVersion())
	}
	if note, _, _ := unstructured.NestedString(after.Object, "spec", "note"); note != "written by another request" {
		t.Fatalf("the formal object lost its own spec: %v", after.Object["spec"])
	}
}

// TestExecuteRecordsAFailedUpdateOnTheObject covers C-13's terminal state for an
// update refused after acceptance: the answer's reference reads the reason from
// the object, and the reference the object already carries stays.
func TestExecuteRecordsAFailedUpdateOnTheObject(t *testing.T) {
	removing := applicationObject("u1", "7", true)
	server := referenceServer(t, referenceClass(), append(referenceGateObjects(classFor()), removing)...)
	resource := server.dynamic.Resource(ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries"}.GVR()).Namespace("apps")
	stored := entryObject("entry", "shop", "u1", "7")
	if _, err := resource.Create(context.Background(), stored, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the stored entry: %v", err)
	}
	storedCurrent, err := resource.Get(context.Background(), "entry", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the stored entry: %v", err)
	}
	ref := ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "entry"}
	objectType := ObjectType{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry", Resource: "desktopentries", Namespaced: true}
	moved := entryObject("entry", "billing", "u9", "3")
	plan := &Plan{Update: []PlannedUpdate{{Ref: ref}}}
	desired := []desiredObject{{Ref: ref, Type: objectType, Object: moved, stored: storedCurrent}}
	server.execute(context.Background(), plan, desired, map[string]Grant{})
	after, err := resource.Get(context.Background(), "entry", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the entry: %v", err)
	}
	conditions, _, _ := unstructured.NestedSlice(after.Object, "status", "conditions")
	if len(conditions) == 0 {
		t.Fatalf("the refused update left no terminal state: %v", after.Object)
	}
	condition, _ := conditions[0].(map[string]any)
	if condition["reason"] != CodeReferenceRefused {
		t.Fatalf("reason = %v, want %q", condition["reason"], CodeReferenceRefused)
	}
	if name, _, _ := unstructured.NestedString(after.Object, "spec", "applicationRef", "name"); name != "shop" {
		t.Fatalf("the refused update changed the stored reference to %q", name)
	}
}
