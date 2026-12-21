package reference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/cel-go/cel"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/write"
)

// object builds one referenced object as the cluster would hold it.
func object(uid, version string, deleting bool) *unstructured.Unstructured {
	metadata := map[string]any{"name": "shop", "namespace": "apps", "uid": uid, "resourceVersion": version}
	if deleting {
		metadata["deletionTimestamp"] = "2026-12-01T00:00:00Z"
	}
	return &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
}

// referrer builds one extension object carrying a value at a declared path.
func referrer(value any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec":     map[string]any{"applicationRef": value},
	}}
}

// declared is the reference declaration the cases judge against.
var declared = []Reference{{Path: "spec.applicationRef", Group: "kos.tsic.top", Kind: "Application"}}

// TestJudgeSeparatesTheFourFailures covers C-97's judgement: a missing basis, a
// gone or replaced object, a version the object moved past, and a removal that
// started are four distinct answers.
func TestJudgeSeparatesTheFourFailures(t *testing.T) {
	held := Target{Basis: Basis{UID: "u1", Version: "7"}}
	cases := []struct {
		name   string
		target Target
		live   *unstructured.Unstructured
		want   error
	}{
		{"no basis", Target{}, object("u1", "7", false), ErrNoBasis},
		{"partial basis", Target{Basis: Basis{UID: "u1"}}, object("u1", "7", false), ErrNoBasis},
		{"gone", held, nil, ErrReplaced},
		{"replaced", held, object("u2", "7", false), ErrReplaced},
		{"stale", held, object("u1", "8", false), ErrStale},
		{"removing", held, object("u1", "7", true), ErrRemoving},
		{"held", held, object("u1", "7", false), nil},
	}
	for _, test := range cases {
		if got := Judge(test.target, test.live); !errors.Is(got, test.want) {
			t.Errorf("%s: Judge = %v, want %v", test.name, got, test.want)
		}
	}
}

// TestIntroducedOnlyCountsNewEdges covers C-19's retained rule and C-98's
// declared-path rule: an edge the stored object already carries is not judged
// again, a value naming another class is not a reference, and an undeclared path
// contributes nothing.
func TestIntroducedOnlyCountsNewEdges(t *testing.T) {
	stored := referrer(map[string]any{
		"kind": "Application", "group": "kos.tsic.top", "namespace": "apps", "name": "shop",
		"uid": "u1", "resourceVersion": "7",
	})
	desired := referrer(map[string]any{
		"kind": "Application", "group": "kos.tsic.top", "namespace": "apps", "name": "shop",
		"uid": "u1", "resourceVersion": "9",
	})
	if introduced := Introduced(desired, stored, declared); len(introduced) != 0 {
		t.Fatalf("a retained edge was judged again: %+v", introduced)
	}
	moved := referrer(map[string]any{
		"kind": "Application", "group": "kos.tsic.top", "namespace": "apps", "name": "billing",
	})
	if introduced := Introduced(moved, stored, declared); len(introduced) != 1 || introduced[0].Name != "billing" {
		t.Fatalf("a moved edge was not introduced: %+v", introduced)
	}
	otherClass := referrer(map[string]any{"kind": "Volume", "group": "kos.tsic.top", "name": "data"})
	if introduced := Introduced(otherClass, nil, declared); len(introduced) != 0 {
		t.Fatalf("a value naming another class was read as a reference: %+v", introduced)
	}
	undeclared := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec":     map[string]any{"sameShape": map[string]any{"kind": "Application", "name": "shop"}},
	}}
	if introduced := Introduced(undeclared, nil, declared); len(introduced) != 0 {
		t.Fatalf("an undeclared path produced a reference: %+v", introduced)
	}
}

// TestAtReadsListsAndDefaultsTheNamespace covers the reference value shape: a
// list is judged item by item and a value that omits the namespace names the
// referring object's namespace.
func TestAtReadsListsAndDefaultsTheNamespace(t *testing.T) {
	object := referrer([]any{
		map[string]any{"kind": "Application", "group": "kos.tsic.top", "name": "shop"},
		map[string]any{"kind": "Application", "group": "kos.tsic.top", "namespace": "other", "name": "billing"},
	})
	targets := At(object, declared)
	if len(targets) != 2 {
		t.Fatalf("targets = %+v, want two", targets)
	}
	if targets[0].Namespace != "apps" || targets[1].Namespace != "other" {
		t.Fatalf("namespaces = %q, %q, want the referring object's and the named one", targets[0].Namespace, targets[1].Namespace)
	}
}

// TestIntroducesExpressionReadsOnlyTheRequest covers C-99's match condition: a
// write that changes a declared path matches, a retained value does not, and a
// list is read item by item. The expression only reads the request and the
// stored object, so it renders without a cluster.
func TestIntroducesExpressionReadsOnlyTheRequest(t *testing.T) {
	expression, err := IntroducesExpression(declared)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	for _, want := range []string{"object.spec.applicationRef", "oldObject.spec.applicationRef", "== list", ".exists(item", "kind =="} {
		if !contains(expression, want) {
			t.Errorf("expression %q does not mention %q", expression, want)
		}
	}
	if _, err := IntroducesExpression([]Reference{{Path: "spec.items[0]"}}); err == nil {
		t.Fatal("an indexed path was rendered as a readable field")
	}
}

// TestWebhookConfigurationMatchesOneClass covers C-99's deployment shape: one
// configuration carrying one entry per declared class, matching only creates and
// updates of a KOS-created instance that introduces a reference, failing closed,
// and pointing at this process.
func TestWebhookConfigurationMatchesOneClass(t *testing.T) {
	endpoint := WebhookEndpoint{URL: "https://gate.example.test" + WebhookPath + "/token", CABundle: []byte("ca")}
	document, err := WebhookConfiguration([]Class{
		{Group: "desktop.example.test", Kind: "DesktopEntry", Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true, References: declared},
		{Group: "unused.example.test", Kind: "Unused", Versions: []string{"v1"}, Resource: "unuseds", Namespaced: true},
	}, endpoint)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if document.GetKind() != "ValidatingWebhookConfiguration" || document.GetName() != WebhookConfigurationName {
		t.Fatalf("configuration = %s %s", document.GetKind(), document.GetName())
	}
	webhooks, _, _ := unstructured.NestedSlice(document.Object, "webhooks")
	if len(webhooks) != 1 {
		t.Fatalf("webhooks = %d, want one entry for the declared class", len(webhooks))
	}
	entry, _ := webhooks[0].(map[string]any)
	if entry["failurePolicy"] != "Fail" {
		t.Fatalf("failurePolicy = %v, want Fail", entry["failurePolicy"])
	}
	rules, _, _ := unstructured.NestedSlice(entry, "rules")
	operations, _, _ := unstructured.NestedStringSlice(rules[0].(map[string]any), "operations")
	if len(operations) != 2 || operations[0] != "CREATE" || operations[1] != "UPDATE" {
		t.Fatalf("operations = %v, want create and update only", operations)
	}
	selector, _, _ := unstructured.NestedStringMap(entry, "objectSelector", "matchLabels")
	if selector["managed-by"] != "kosd" {
		t.Fatalf("objectSelector = %v, want the KOS attribution", selector)
	}
	conditions, _, _ := unstructured.NestedSlice(entry, "matchConditions")
	if len(conditions) != 1 {
		t.Fatalf("matchConditions = %d, want the introducing-reference condition", len(conditions))
	}
	url, _, _ := unstructured.NestedString(entry, "clientConfig", "url")
	if url != endpoint.URL {
		t.Fatalf("url = %q", url)
	}
}

// TestGateStateSeparatesTheUnavailableCauses covers C-100's gate states: a
// missing configuration, an absent entry, an entry that ignores failures, an
// entry pointing elsewhere and an entry without the match condition are each
// unavailable; only the complete entry is available.
func TestGateStateSeparatesTheUnavailableCauses(t *testing.T) {
	write := Write{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries", Operation: "CREATE"}
	class := Class{Group: "desktop.example.test", Kind: "DesktopEntry", Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true, References: declared}
	served := WebhookEndpoint{URL: "https://gate.example.test" + WebhookPath + "/token", CABundle: []byte("ca")}
	configuration := func() *unstructured.Unstructured {
		document, err := WebhookConfiguration([]Class{class}, served)
		if err != nil {
			t.Fatalf("render: %v", err)
		}
		return document
	}
	rewrite := func(document *unstructured.Unstructured, change func(map[string]any)) *unstructured.Unstructured {
		rewritten := document.DeepCopy()
		webhooks, _, _ := unstructured.NestedSlice(rewritten.Object, "webhooks")
		entry, _ := webhooks[0].(map[string]any)
		change(entry)
		_ = unstructured.SetNestedSlice(rewritten.Object, []any{entry}, "webhooks")
		return rewritten
	}
	cases := []struct {
		name       string
		document   *unstructured.Unstructured
		endpoint   WebhookEndpoint
		wantReason string
		available  bool
	}{
		{"missing", nil, served, ReasonConfigMissing, false},
		{"missing entry", func() *unstructured.Unstructured {
			rewritten := configuration()
			_ = unstructured.SetNestedSlice(rewritten.Object, []any{}, "webhooks")
			return rewritten
		}(), served, ReasonConfigDisabled, false},
		{"failure open", rewrite(configuration(), func(entry map[string]any) { entry["failurePolicy"] = "Ignore" }), served, ReasonFailureOpen, false},
		{"endpoint elsewhere", configuration(), WebhookEndpoint{URL: "https://other.example.test" + WebhookPath + "/token", CABundle: []byte("ca")}, ReasonEndpointMismatch, false},
		{"no condition", rewrite(configuration(), func(entry map[string]any) { delete(entry, "matchConditions") }), served, ReasonNotMatching, false},
		{"opened condition", rewrite(configuration(), func(entry map[string]any) {
			_ = unstructured.SetNestedSlice(entry, []any{map[string]any{"name": "introduces-reference", "expression": "true"}}, "matchConditions")
		}), served, ReasonNotMatching, false},
		{"available", configuration(), served, "", true},
	}
	for _, test := range cases {
		got := GateState(test.document, class, write, test.endpoint)
		if got.Available != test.available || got.Reason != test.wantReason {
			t.Errorf("%s: GateState = %+v, want available=%v reason=%q", test.name, got, test.available, test.wantReason)
		}
	}
}

// TestGateStateJudgesTheWriteNotJustTheEntry covers C-100's backstop: an entry
// that keeps its name but no longer selects the write is unavailable.
func TestGateStateJudgesTheWriteNotJustTheEntry(t *testing.T) {
	class := Class{Group: "desktop.example.test", Kind: "DesktopEntry", Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true, References: declared}
	served := WebhookEndpoint{URL: "https://gate.example.test" + WebhookPath + "/token", CABundle: []byte("ca")}
	document, err := WebhookConfiguration([]Class{class}, served)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	webhooks, _, _ := unstructured.NestedSlice(document.Object, "webhooks")
	entry, _ := webhooks[0].(map[string]any)
	rules, _, _ := unstructured.NestedSlice(entry, "rules")
	rule, _ := rules[0].(map[string]any)
	_ = unstructured.SetNestedStringSlice(rule, []string{"CREATE"}, "operations")
	_ = unstructured.SetNestedSlice(entry, []any{rule}, "rules")
	_ = unstructured.SetNestedSlice(document.Object, []any{entry}, "webhooks")
	if gate := GateState(document, class, Write{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries", Operation: "UPDATE"}, served); gate.Available {
		t.Fatal("an entry that does not select the update was reported as available")
	}
}

// referenceResolver serves the classes and resources the handler cases use.
type referenceResolver struct{}

func (referenceResolver) Class(group, kind string) (Class, bool) {
	if group != "desktop.example.test" || kind != "DesktopEntry" {
		return Class{}, false
	}
	return Class{Group: group, Kind: kind, Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true, References: declared}, true
}

func (referenceResolver) Resource(group, kind string) (schema.GroupVersionResource, bool) {
	switch {
	case group == api.Group && kind == "Application":
		return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}, true
	case group == "desktop.example.test" && kind == "DesktopEntry":
		return schema.GroupVersionResource{Group: group, Version: "v1", Resource: "desktopentries"}, true
	}
	return schema.GroupVersionResource{}, false
}

// reviewBody builds one admission review for a create of a desktop entry.
func reviewBody(t *testing.T, uid, name, application, targetUID, targetVersion string) []byte {
	t.Helper()
	object := map[string]any{
		"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
		"metadata": map[string]any{"name": name, "namespace": "apps", "resourceVersion": "1",
			"labels": map[string]any{"managed-by": "kosd"}},
		"spec": map[string]any{"applicationRef": map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Application", "namespace": "apps", "name": application,
			"uid": targetUID, "resourceVersion": targetVersion,
		}},
	}
	raw, err := json.Marshal(object)
	if err != nil {
		t.Fatalf("encode the object: %v", err)
	}
	review := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		Request: &admissionv1.AdmissionRequest{
			UID: "request-1", Operation: admissionv1.Create,
			Kind:     metav1.GroupVersionKind{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry"},
			Resource: metav1.GroupVersionResource{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"},
			Name:     name, Namespace: "apps",
			Object: runtime.RawExtension{Raw: raw},
		},
	}
	encoded, err := json.Marshal(review)
	if err != nil {
		t.Fatalf("encode the review: %v", err)
	}
	return encoded
}

// application returns the referenced Application as the cluster holds it.
func application(uid, version string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Application",
		"metadata": map[string]any{"name": "shop", "namespace": "apps", "uid": uid, "resourceVersion": version},
	}}
}

// handlerService builds the gate over a fake cluster holding one application.
func handlerService(t *testing.T, application *unstructured.Unstructured, registry Registry) *Service {
	t.Helper()
	objects := []runtime.Object{}
	if application != nil {
		objects = append(objects, application)
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}: "ApplicationList",
		{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"}:          "DesktopEntryList",
	}, objects...)
	return NewService(&Service{
		Dynamic:  client,
		Resolver: referenceResolver{},
		Registry: registry,
		Endpoint: WebhookEndpoint{URL: "https://gate.example.test" + WebhookPath + "/token"},
	})
}

// serve runs one admission review through the handler.
func serve(t *testing.T, service *Service, body []byte) *admissionv1.AdmissionResponse {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, WebhookPath+"/token", bytes.NewReader(body))
	recorder := httptest.NewRecorder()
	service.AdmissionHandler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("admission handler status = %d, body %s", recorder.Code, recorder.Body.String())
	}
	answer := admissionv1.AdmissionReview{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	return answer.Response
}

// TestAdmissionHandlerAllowsAndRecordsAPendingWrite covers C-101's write side: a
// held basis is allowed, the response names the pending record in the audit
// annotations, and the record is persisted before the response.
func TestAdmissionHandlerAllowsAndRecordsAPendingWrite(t *testing.T) {
	registry := &MemoryRegistry{}
	service := handlerService(t, application("u1", "7"), registry)
	response := serve(t, service, reviewBody(t, "request-1", "first", "shop", "u1", "7"))
	if response == nil || !response.Allowed {
		t.Fatalf("a held basis was not allowed: %+v", response)
	}
	if response.AuditAnnotations[WebhookAnnotation] != "request-1" {
		t.Fatalf("audit annotations = %v, want the request identifier", response.AuditAnnotations)
	}
	pendings, err := registry.List(context.Background())
	if err != nil || len(pendings) != 1 || pendings[0].ID != "request-1" {
		t.Fatalf("pending = %+v, %v, want the request recorded before the allow", pendings, err)
	}
}

// TestAdmissionHandlerRefusesAStaleBasis covers C-97's direct path: a basis the
// referenced object moved past is refused, and the response carries no KOS code.
func TestAdmissionHandlerRefusesAStaleBasis(t *testing.T) {
	service := handlerService(t, application("u1", "8"), &MemoryRegistry{})
	response := serve(t, service, reviewBody(t, "request-1", "first", "shop", "u1", "7"))
	if response == nil || response.Allowed {
		t.Fatalf("a stale basis was allowed: %+v", response)
	}
	if response.Result == nil || response.Result.Code != 0 || response.Result.Message == "" {
		t.Fatalf("refusal = %+v, want a message and no status code", response.Result)
	}
}

// failingRegistry fails every write, standing for an unpersistable pending
// record.
type failingRegistry struct{}

func (failingRegistry) Put(context.Context, []Pending) error { return errors.New("registry down") }
func (failingRegistry) Delete(context.Context, string, string) error {
	return errors.New("registry down")
}
func (failingRegistry) List(context.Context) ([]Pending, error) {
	return nil, errors.New("registry down")
}

// TestAdmissionHandlerAnswers503WhenTheWriteCannotBeRecorded covers C-100: a
// judgment the gate cannot record answers 503, so the running kernel reports a
// failure rather than admitting an unrecorded write.
func TestAdmissionHandlerAnswers503WhenTheWriteCannotBeRecorded(t *testing.T) {
	service := handlerService(t, application("u1", "7"), failingRegistry{})
	response := serve(t, service, reviewBody(t, "request-1", "first", "shop", "u1", "7"))
	if response == nil || response.Allowed || response.Result == nil || response.Result.Code != http.StatusServiceUnavailable {
		t.Fatalf("response = %+v, want a 503 refusal", response)
	}
}

// TestRegistryDeleteSettlesOneTargetOnly covers the per-object record: a request
// that introduces references to two objects has one record per object, and
// settling one must leave the other blocking (C-101).
func TestRegistryDeleteSettlesOneTargetOnly(t *testing.T) {
	registry := &MemoryRegistry{}
	referrer := ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "first"}
	for _, target := range []string{"kos.tsic.top/Application/apps/shop", "kos.tsic.top/Application/apps/billing"} {
		if err := registry.Put(context.Background(), []Pending{{ID: "request-1", Target: target, Referrer: referrer, CreatedAt: time.Now()}}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if err := registry.Delete(context.Background(), "request-1", "kos.tsic.top/Application/apps/shop"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	pendings, err := registry.List(context.Background())
	if err != nil || len(pendings) != 1 || pendings[0].Target != "kos.tsic.top/Application/apps/billing" {
		t.Fatalf("pendings = %+v, %v, want the other target still pending", pendings, err)
	}
}

// TestReleaseKeepsBlockingAnUnknownCreate covers C-101's fail-closed rule: a
// create whose terminal record is absent keeps the uninstall blocked, however
// long it has been pending, and the release never runs.
func TestReleaseKeepsBlockingAnUnknownCreate(t *testing.T) {
	registry := &MemoryRegistry{}
	_ = registry.Put(context.Background(), []Pending{{
		ID: "request-1", Target: "kos.tsic.top/Application/apps/shop",
		Referrer:  ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "first"},
		Operation: "CREATE", CreatedAt: time.Now(),
	}})
	service := handlerService(t, application("u1", "7"), registry)
	released := false
	blocking, err := service.Release(context.Background(), write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Namespace: "apps", Name: "shop"},
		nil, func() error { released = true; return nil })
	if err != nil || released {
		t.Fatalf("an unknown create was released: err=%v released=%v", err, released)
	}
	if len(blocking) != 1 || blocking[0].Name != "first" {
		t.Fatalf("blocking = %+v, want the pending referrer", blocking)
	}
	if pendings, _ := registry.List(context.Background()); len(pendings) != 1 {
		t.Fatalf("the pending record was dropped before the outcome was known")
	}
}

// TestReleaseReleasesOnTheFinalRejection covers C-101's rejected write: the
// running kernel's record says the request failed, so the uninstall proceeds.
func TestReleaseReleasesOnTheFinalRejection(t *testing.T) {
	registry := &MemoryRegistry{}
	_ = registry.Put(context.Background(), []Pending{{
		ID: "request-1", Target: "kos.tsic.top/Application/apps/shop",
		Referrer:  ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "first"},
		Operation: "CREATE", CreatedAt: time.Now(),
	}})
	terminal := &MemoryTerminal{}
	terminal.Record("request-1", Outcome{Rejected: true})
	service := handlerService(t, application("u1", "7"), registry)
	service.Terminal = terminal
	released := false
	if _, err := service.Release(context.Background(), write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Namespace: "apps", Name: "shop"},
		nil, func() error { released = true; return nil }); err != nil {
		t.Fatalf("release: %v", err)
	}
	if !released {
		t.Fatal("a finally rejected write kept the uninstall blocked")
	}
	if pendings, _ := registry.List(context.Background()); len(pendings) != 0 {
		t.Fatalf("the settled record was not removed")
	}
}

// TestReleaseBlocksALandedReference covers the success path: the write landed,
// the stored reference blocks, and the record is settled.
func TestReleaseBlocksALandedReference(t *testing.T) {
	registry := &MemoryRegistry{}
	_ = registry.Put(context.Background(), []Pending{{
		ID: "request-1", Target: "kos.tsic.top/Application/apps/shop",
		Referrer:  ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "first"},
		Operation: "CREATE", CreatedAt: time.Now(),
	}})
	terminal := &MemoryTerminal{}
	terminal.Record("request-1", Outcome{Committed: true})
	service := handlerService(t, application("u1", "7"), registry)
	service.Terminal = terminal
	// Seed the landed referrer.
	resource := service.Dynamic.Resource(schema.GroupVersionResource{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"}).Namespace("apps")
	referrer := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
		"metadata": map[string]any{"name": "first", "namespace": "apps", "resourceVersion": "4"},
		"spec": map[string]any{"applicationRef": map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Application", "namespace": "apps", "name": "shop",
			"uid": "u1", "resourceVersion": "7",
		}},
	}}
	if _, err := resource.Create(context.Background(), referrer, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the referrer: %v", err)
	}
	released := false
	blocking, err := service.Release(context.Background(), write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Namespace: "apps", Name: "shop"},
		nil, func() error { released = true; return nil })
	if err != nil || released {
		t.Fatalf("a landed reference released the uninstall: err=%v released=%v", err, released)
	}
	if len(blocking) != 1 {
		t.Fatalf("blocking = %+v, want the landed referrer", blocking)
	}
}

// TestReleaseReleasesWhenTheUpdateVersionMoved covers the one irreversible
// proof: an update carries the referrer's version as a hard precondition, so a
// moved version means the request cannot commit.
func TestReleaseReleasesWhenTheUpdateVersionMoved(t *testing.T) {
	registry := &MemoryRegistry{}
	_ = registry.Put(context.Background(), []Pending{{
		ID: "request-1", Target: "kos.tsic.top/Application/apps/shop",
		Referrer:  ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "first"},
		Operation: "UPDATE", BaseVersion: "3", CreatedAt: time.Now(),
	}})
	service := handlerService(t, application("u1", "7"), registry)
	resource := service.Dynamic.Resource(schema.GroupVersionResource{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"}).Namespace("apps")
	moved := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
		"metadata": map[string]any{"name": "first", "namespace": "apps", "resourceVersion": "4"},
		"spec":     map[string]any{"note": "changed after the request"},
	}}
	if _, err := resource.Create(context.Background(), moved, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the moved referrer: %v", err)
	}
	released := false
	if _, err := service.Release(context.Background(), write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Namespace: "apps", Name: "shop"},
		nil, func() error { released = true; return nil }); err != nil {
		t.Fatalf("release: %v", err)
	}
	if !released {
		t.Fatal("a moved update version did not settle the pending write")
	}
}

// TestReleaseReleasesWhenTheUpdateReferrerIsGone covers the other side of the
// update's hard precondition: an object that no longer exists cannot satisfy the
// version the request was based on, so the request cannot commit.
func TestReleaseReleasesWhenTheUpdateReferrerIsGone(t *testing.T) {
	registry := &MemoryRegistry{}
	_ = registry.Put(context.Background(), []Pending{{
		ID: "request-1", Target: "kos.tsic.top/Application/apps/shop",
		Referrer:  ObjectRef{Group: "desktop.example.test", Kind: "DesktopEntry", Namespace: "apps", Name: "first"},
		Operation: "UPDATE", BaseVersion: "3", CreatedAt: time.Now(),
	}})
	service := handlerService(t, application("u1", "7"), registry)
	released := false
	if _, err := service.Release(context.Background(), write.Ref{Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "Application", Namespace: "apps", Name: "shop"},
		nil, func() error { released = true; return nil }); err != nil {
		t.Fatalf("release: %v", err)
	}
	if !released {
		t.Fatal("a gone referrer did not settle the pending update")
	}
}

// contains reports whether a string carries a substring.
func contains(haystack, needle string) bool {
	for index := 0; index+len(needle) <= len(haystack); index++ {
		if haystack[index:index+len(needle)] == needle {
			return true
		}
	}
	return false
}

// TestIntroducedTreatsAChangedUIDAsANewEdgeOnAUIDMatchedPath pins KOSD-C-98:
// a path that opted into UID matching judges a reference to another UID as a
// new edge, while a path without the option keeps the name key and treats the
// update as retained.
func TestIntroducedTreatsAChangedUIDAsANewEdgeOnAUIDMatchedPath(t *testing.T) {
	stored := referrer(map[string]any{
		"kind": "Application", "group": "kos.tsic.top", "namespace": "apps", "name": "shop",
		"uid": "u1", "resourceVersion": "7",
	})
	desired := referrer(map[string]any{
		"kind": "Application", "group": "kos.tsic.top", "namespace": "apps", "name": "shop",
		"uid": "u2", "resourceVersion": "8",
	})
	uidMatched := []Reference{{Path: "spec.applicationRef", Group: "kos.tsic.top", Kind: "Application", MatchTargetUID: true}}
	if introduced := Introduced(desired, stored, uidMatched); len(introduced) != 1 || introduced[0].Basis.UID != "u2" {
		t.Fatalf("introduced on the UID path = %+v, want the new UID to be judged", introduced)
	}
	if introduced := Introduced(desired, stored, declared); len(introduced) != 0 {
		t.Fatalf("introduced on the name-key path = %+v, want it retained", introduced)
	}
}

// evaluateIntroduces compiles the rendered match condition with the CEL
// runtime Kubernetes uses and answers whether it selects the write.
func evaluateIntroduces(t *testing.T, expression string, desired, stored *unstructured.Unstructured) bool {
	t.Helper()
	environment, err := cel.NewEnv(
		cel.Variable("object", cel.DynType),
		cel.Variable("oldObject", cel.DynType),
	)
	if err != nil {
		t.Fatalf("build CEL environment: %v", err)
	}
	ast, issues := environment.Compile(expression)
	if issues != nil && issues.Err() != nil {
		t.Fatalf("compile expression %s: %v", expression, issues.Err())
	}
	program, err := environment.Program(ast)
	if err != nil {
		t.Fatalf("program expression %s: %v", expression, err)
	}
	activation := map[string]any{"object": desired.Object}
	if stored == nil {
		activation["oldObject"] = nil
	} else {
		activation["oldObject"] = stored.Object
	}
	out, _, err := program.Eval(activation)
	if err != nil {
		t.Fatalf("evaluate expression %s: %v", expression, err)
	}
	matched, ok := out.Value().(bool)
	if !ok {
		t.Fatalf("expression %s answered %v, want a boolean", expression, out.Value())
	}
	return matched
}

// TestIntroducesExpressionMatchesUIDEdges pins KOSD-C-19/98 at the admission
// boundary: the CEL match condition must select exactly the writes where
// Introduced sees a new edge, including a same-name reference whose target UID
// changed on a matchTargetUID path, while the name-key path and a stored
// reference without a UID keep their original convention.
func TestIntroducesExpressionMatchesUIDEdges(t *testing.T) {
	uidMatched := []Reference{{
		Path: "spec.applicationRef", Group: "kos.tsic.top", Kind: "Application", MatchTargetUID: true,
	}}
	singleExpression, err := IntroducesExpression(uidMatched)
	if err != nil {
		t.Fatalf("render single expression: %v", err)
	}
	listExpression, err := IntroducesExpression([]Reference{{
		Path: "spec.applicationRef", Group: "kos.tsic.top", Kind: "Application", MatchTargetUID: true,
	}})
	if err != nil {
		t.Fatalf("render list expression: %v", err)
	}
	nameExpression, err := IntroducesExpression(declared)
	if err != nil {
		t.Fatalf("render name-key expression: %v", err)
	}

	referenceValue := func(uid string, version string) map[string]any {
		value := map[string]any{
			"kind": "Application", "group": "kos.tsic.top", "namespace": "apps", "name": "shop",
			"resourceVersion": version,
		}
		if uid != "" {
			value["uid"] = uid
		}
		return value
	}
	cases := []struct {
		name         string
		declarations []Reference
		expression   string
		stored       *unstructured.Unstructured
		desired      *unstructured.Unstructured
		want         bool
	}{
		{
			name:       "same UID retained single",
			expression: singleExpression, declarations: uidMatched,
			stored: referrer(referenceValue("u1", "7")), desired: referrer(referenceValue("u1", "9")),
			want: false,
		},
		{
			name:       "changed UID same name single",
			expression: singleExpression, declarations: uidMatched,
			stored: referrer(referenceValue("u1", "7")), desired: referrer(referenceValue("u2", "8")),
			want: true,
		},
		{
			name:       "stored legacy without UID stays on the name key",
			expression: singleExpression, declarations: uidMatched,
			stored: referrer(referenceValue("", "7")), desired: referrer(referenceValue("", "9")),
			want: false,
		},
		{
			name:       "adding a UID to the name-key edge is an introduction",
			expression: singleExpression, declarations: uidMatched,
			stored: referrer(referenceValue("", "7")), desired: referrer(referenceValue("u1", "8")),
			want: true,
		},
		{
			name:       "name-key path ignores the UID",
			expression: nameExpression, declarations: declared,
			stored: referrer(referenceValue("u1", "7")), desired: referrer(referenceValue("u2", "8")),
			want: false,
		},
		{
			name:       "changed UID same name in a list",
			expression: listExpression, declarations: uidMatched,
			stored:  referrer([]any{referenceValue("u1", "7")}),
			desired: referrer([]any{referenceValue("u2", "8")}),
			want:    true,
		},
		{
			name:       "same UID retained in a list",
			expression: listExpression, declarations: uidMatched,
			stored:  referrer([]any{referenceValue("u1", "7")}),
			desired: referrer([]any{referenceValue("u1", "9")}),
			want:    false,
		},
		{
			name:       "retained list item plus another UID is an introduction",
			expression: listExpression, declarations: uidMatched,
			stored:  referrer([]any{referenceValue("u1", "7")}),
			desired: referrer([]any{referenceValue("u1", "9"), referenceValue("u2", "8")}),
			want:    true,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got := evaluateIntroduces(t, test.expression, test.desired, test.stored)
			introduced := Introduced(test.desired, test.stored, test.declarations)
			if got != test.want {
				t.Fatalf("CEL match = %v, want %v (introduced = %+v)", got, test.want, introduced)
			}
			if (len(introduced) > 0) != test.want {
				t.Fatalf("Introduced = %+v, want new edge %v", introduced, test.want)
			}
		})
	}
}

// uidReferenceResolver serves the UID-matched declaration so the admission
// handler has to judge a write the match condition selects.
type uidReferenceResolver struct {
	referenceResolver
}

func (uidReferenceResolver) Class(group, kind string) (Class, bool) {
	if group != "desktop.example.test" || kind != "DesktopEntry" {
		return Class{}, false
	}
	return Class{
		Group: group, Kind: kind, Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true,
		References: []Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application", MatchTargetUID: true}},
	}, true
}

// updateReviewBody builds one admission review for an update of a desktop
// entry from stored to desired.
func updateReviewBody(t *testing.T, stored, desired *unstructured.Unstructured) []byte {
	t.Helper()
	oldRaw, err := json.Marshal(stored.Object)
	if err != nil {
		t.Fatalf("encode the stored object: %v", err)
	}
	newRaw, err := json.Marshal(desired.Object)
	if err != nil {
		t.Fatalf("encode the desired object: %v", err)
	}
	review := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		Request: &admissionv1.AdmissionRequest{
			UID: "request-1", Operation: admissionv1.Update,
			Kind:     metav1.GroupVersionKind{Group: "desktop.example.test", Version: "v1", Kind: "DesktopEntry"},
			Resource: metav1.GroupVersionResource{Group: "desktop.example.test", Version: "v1", Resource: "desktopentries"},
			Name:     desired.GetName(), Namespace: desired.GetNamespace(),
			Object:    runtime.RawExtension{Raw: newRaw},
			OldObject: runtime.RawExtension{Raw: oldRaw},
		},
	}
	encoded, err := json.Marshal(review)
	if err != nil {
		t.Fatalf("encode the review: %v", err)
	}
	return encoded
}

// TestAdmissionHandlerRefusesMatchedUIDReplacementAndDeletingTarget pins
// KOSD-C-19/98's admission outcome: when the CEL condition selects a same-name
// UID change, the handler still rejects a target that was replaced or already
// started deleting. This closes the bypass path the name-key-only condition
// opened.
func TestAdmissionHandlerRefusesMatchedUIDReplacementAndDeletingTarget(t *testing.T) {
	uidMatched := []Reference{{
		Path: "spec.applicationRef", Group: api.Group, Kind: "Application", MatchTargetUID: true,
	}}
	expression, err := IntroducesExpression(uidMatched)
	if err != nil {
		t.Fatalf("render expression: %v", err)
	}
	stored := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.example.test/v1", "kind": "DesktopEntry",
		"metadata": map[string]any{"name": "first", "namespace": "apps", "resourceVersion": "3",
			"labels": map[string]any{"managed-by": "kosd"}},
		"spec": map[string]any{"applicationRef": map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "Application", "namespace": "apps", "name": "shop",
			"uid": "u1", "resourceVersion": "7",
		}},
	}}
	desired := stored.DeepCopy()
	desired.Object["metadata"].(map[string]any)["resourceVersion"] = "4"
	desired.Object["spec"].(map[string]any)["applicationRef"].(map[string]any)["uid"] = "u2"
	desired.Object["spec"].(map[string]any)["applicationRef"].(map[string]any)["resourceVersion"] = "8"
	if !evaluateIntroduces(t, expression, desired, stored) {
		t.Fatal("the match condition did not select the same-name UID replacement")
	}

	replaced := application("u1", "7")
	service := handlerService(t, replaced, &MemoryRegistry{})
	service.Resolver = uidReferenceResolver{}
	response := serve(t, service, updateReviewBody(t, stored, desired))
	if response == nil || response.Allowed {
		t.Fatalf("a replaced target was admitted: %+v", response)
	}

	deleting := application("u2", "8")
	deleting.Object["metadata"].(map[string]any)["deletionTimestamp"] = "2026-12-18T00:00:00Z"
	service = handlerService(t, deleting, &MemoryRegistry{})
	service.Resolver = uidReferenceResolver{}
	response = serve(t, service, updateReviewBody(t, stored, desired))
	if response == nil || response.Allowed {
		t.Fatalf("a target already deleting was admitted: %+v", response)
	}
}
