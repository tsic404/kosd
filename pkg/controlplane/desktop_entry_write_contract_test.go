package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

var resultPathPattern = regexp.MustCompile(`^/api/v1/desktop-entry-write-results/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// namedDynamic serves several stored objects by name for the batch mixed
// create/update case; the shared writeRecorder holds a single current object.
type namedDynamic struct {
	dynamic.Interface
	mu      sync.Mutex
	objects map[string]map[string]any
}

func newNamedDynamic() *namedDynamic {
	return &namedDynamic{objects: map[string]map[string]any{}}
}

func (d *namedDynamic) set(object map[string]any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := nestedText(object, "metadata", "name")
	d.objects[name] = (&unstructured.Unstructured{Object: object}).DeepCopy().Object
}

func (d *namedDynamic) get(name string) (*unstructured.Unstructured, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	object, found := d.objects[name]
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: DesktopEntryEvidenceGroup, Resource: DesktopEntryEvidenceResource}, name)
	}
	return (&unstructured.Unstructured{Object: object}).DeepCopy(), nil
}

func (d *namedDynamic) Resource(schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &namedResource{recorder: d}
}

type namedResource struct {
	dynamic.NamespaceableResourceInterface
	recorder *namedDynamic
}

func (r *namedResource) Namespace(string) dynamic.ResourceInterface { return r }

func (r *namedResource) Get(_ context.Context, name string, _ metav1.GetOptions, _ ...string) (*unstructured.Unstructured, error) {
	return r.recorder.get(name)
}

func desktopEntryOwnerGrant() Grant {
	return Grant{
		Actor: "owner", AccountID: "acct-1", Role: "Owner",
		SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard",
	}
}

func desktopEntryObject(name, title, version string) ObservedObject {
	return ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": name, "namespace": "kos-system",
			"uid": "uid-" + name, "resourceVersion": version,
		},
		"spec": map[string]any{"title": title, "owner": "owner"},
	}}
}

func decodeResponse(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	body := map[string]any{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response %q: %v", recorder.Body.String(), err)
	}
	return body
}

func updateEntryRequest(name, title, version string) *http.Request {
	body := `{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"` + name +
		`","namespace":"kos-system","resourceVersion":"` + version + `"},"spec":{"title":"` + title + `","owner":"owner"}}`
	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/DesktopEntry/"+name+"?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(body))
	request.Header.Set("If-Match", version)
	return request
}

func serve(t *testing.T, server *Server, request *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

func resultFailure(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	body := decodeResponse(t, recorder)
	failure, ok := body["error"].(map[string]any)
	if !ok {
		t.Fatalf("response has no error envelope: %s", recorder.Body.String())
	}
	return failure
}

type mutableGrantAuthorizer struct {
	mu       sync.Mutex
	grant    Grant
	failure  error
	preauth  bool
	preGrant Grant
}

func (a *mutableGrantAuthorizer) Decide(_ context.Context, request Request) (Grant, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if request.Preauth && a.preauth {
		return a.preGrant, nil
	}
	if a.failure != nil {
		return Grant{}, a.failure
	}
	return a.grant, nil
}

func (a *mutableGrantAuthorizer) set(grant Grant, failure error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.grant, a.failure = grant, failure
}

// TestDesktopEntryWriteResult__UpdateProducesReadableSucceededResult covers
// KOSD-C-105: a placeholder-free update's accepted answer carries resultPath,
// and the original session reads the confirmed terminal state from it.
func TestDesktopEntryWriteResult__UpdateProducesReadableSucceededResult(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-entry-one"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	stored := desktopEntryObject("entry-one", "Files", "7")
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	recorder := serve(t, server, updateEntryRequest("entry-one", "Updated", "7"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("update status = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	body := decodeResponse(t, recorder)
	resultPath, _ := body["resultPath"].(string)
	if !resultPathPattern.MatchString(resultPath) {
		t.Fatalf("resultPath = %q, want a canonical opaque result path", resultPath)
	}
	if writes := writer.writesFor(VerbUpdate); len(writes) != 1 {
		t.Fatalf("update writes = %d, want one", len(writes))
	}

	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK {
		t.Fatalf("result GET status = %d (%s), want 200", read.Code, read.Body.String())
	}
	if read.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", read.Header().Get("Cache-Control"))
	}
	result := decodeResponse(t, read)
	if result["resultPath"] != resultPath || result["state"] != "succeeded" {
		t.Fatalf("result = %v, want the original resultPath and succeeded", result)
	}
	if _, present := result["error"]; present {
		t.Fatalf("succeeded result carries an error: %v", result)
	}
}

// TestDesktopEntryWriteResult__LostExecutorAnswerKeepsReadableResultPath
// covers KOSD-C-105: an update whose executor answer is lost still returns the
// admitted result reference, and the original session reads the accepted state
// instead of a nonexistent result path.
func TestDesktopEntryWriteResult__LostExecutorAnswerKeepsReadableResultPath(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbUpdate {
			return "", &Error{
				Code: CodeExtensionWriteUnavailable, Message: "lost answer",
				Stage: StageApply, Retryable: true, SideEffects: SideEffectsUnknown,
			}
		}
		return "", nil
	}}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	stored := desktopEntryObject("entry-one", "Files", "7")
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	recorder := serve(t, server, updateEntryRequest("entry-one", "Updated", "7"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("update status = %d (%s), want 202 accepted", recorder.Code, recorder.Body.String())
	}
	resultPath, _ := decodeResponse(t, recorder)["resultPath"].(string)
	if !resultPathPattern.MatchString(resultPath) {
		t.Fatalf("resultPath = %q, want a canonical opaque result path", resultPath)
	}
	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK {
		t.Fatalf("result GET = %d (%s), want 200 accepted", read.Code, read.Body.String())
	}
	result := decodeResponse(t, read)
	if result["resultPath"] != resultPath || result["state"] != "accepted" {
		t.Fatalf("result = %v, want the original resultPath in accepted state", result)
	}
}

// TestDesktopEntryWriteResult__ConfirmedRefusalIsFailedWithoutAnnotatingTarget
// covers KOSD-C-105: a confirmed refusal of a placeholder-free update keeps
// the accepted answer and reads back as failed, without annotating the target.
func TestDesktopEntryWriteResult__ConfirmedRefusalIsFailedWithoutAnnotatingTarget(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	conflict := &Error{
		Code: CodeConflict, Message: "执行方确认目标已变化", Stage: StageApply,
		RequiresUserAction: true, SideEffects: SideEffectsNone,
	}
	writer := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbUpdate {
			return "", conflict
		}
		return "", nil
	}}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	stored := desktopEntryObject("entry-one", "Files", "7")
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	recorder := serve(t, server, updateEntryRequest("entry-one", "Updated", "7"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("update status = %d (%s), want 202 accepted", recorder.Code, recorder.Body.String())
	}
	resultPath, _ := decodeResponse(t, recorder)["resultPath"].(string)
	if !resultPathPattern.MatchString(resultPath) {
		t.Fatalf("resultPath = %q, want an opaque result path", resultPath)
	}
	if failures := writer.writesFor(VerbFailure); len(failures) != 0 {
		t.Fatalf("placeholder-free refusal wrote failure results: %+v", failures)
	}
	current, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-one")
	if err != nil || current.Object["spec"].(map[string]any)["title"] != "Files" {
		t.Fatalf("formal target changed after confirmed refusal: %v, %v", current.Object, err)
	}

	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || read.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("result GET = %d (%q), want 200 with no-store", read.Code, read.Header().Get("Cache-Control"))
	}
	result := decodeResponse(t, read)
	if result["state"] != "failed" || result["resultPath"] != resultPath {
		t.Fatalf("result = %v, want failed with the original resultPath", result)
	}
	failure, ok := result["error"].(map[string]any)
	if !ok {
		t.Fatalf("failed result lacks error: %v", result)
	}
	if failure["code"] != CodeConflict || failure["stage"] != "execute" ||
		failure["sideEffects"] != string(SideEffectsNone) || failure["retryable"] != false ||
		failure["requires_user_action"] != true {
		t.Fatalf("failed result error = %v, want the fixed execute refusal envelope", failure)
	}
	if value, present := failure["objectRef"]; !present || value != nil {
		t.Fatalf("objectRef = %v (present=%v), want null", value, present)
	}
}

// TestDesktopEntryWriteResult__RejectsOtherBindingsAndUnreadableRecords covers
// KOSD-C-105: only the original session, account and installation read a
// result; a missing record is forbidden and an unreadable one is unavailable.
func TestDesktopEntryWriteResult__RejectsOtherBindingsAndUnreadableRecords(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	authorizer := &mutableGrantAuthorizer{grant: grant}

	lease, admitted, err := admission.BeginUserWrite(context.Background(), "uid-1", "kos-system", UserWriteDescriptor{
		Operation: "update", Type: extensionObjectType(),
		Ref:       ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: "entry-one"},
		Namespace: "kos-system", ResultID: "11111111-1111-4111-8111-111111111111",
		AccountID: "acct-1", SessionHash: "session-1",
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("admit placeholder-free write = (%v, %v, %v)", lease, admitted, err)
	}
	if ok, err := lease.Finish(context.Background(), UserWriteStageDispatchIntent); err != nil || !ok {
		t.Fatalf("settle idempotent result = (%v, %v)", ok, err)
	}
	server := desktopAdmissionServer(&fakeExtensionWriter{}, admission, nil, grant)
	server.authorizer = authorizer
	defer server.Close()
	resultPath := desktopEntryResultPath("11111111-1111-4111-8111-111111111111")

	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK {
		t.Fatalf("original session GET = %d (%s), want 200", read.Code, read.Body.String())
	}

	authorizer.set(Grant{
		Actor: "owner", AccountID: "acct-2", Role: "Owner",
		SessionHash: "session-2", Owner: "owner", Extension: "kos-dashboard",
	}, nil)
	read = serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusForbidden {
		t.Fatalf("other session GET = %d (%s), want 403", read.Code, read.Body.String())
	}
	if read.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("forbidden result GET Cache-Control = %q, want no-store", read.Header().Get("Cache-Control"))
	}
	failure := resultFailure(t, read)
	if failure["code"] != CodeDesktopEntryWriteResultForbidden || failure["stage"] != "result" ||
		failure["sideEffects"] != string(SideEffectsNone) || failure["retryable"] != false ||
		failure["requires_user_action"] != true {
		t.Fatalf("cross-session failure = %v", failure)
	}
	if value, present := failure["objectRef"]; !present || value != nil {
		t.Fatalf("cross-session objectRef = %v (present=%v), want null", value, present)
	}

	authorizer.set(grant, nil)
	server.extensionInstalls = fakeInstalls{install: ExtensionInstall{
		Identifier: "kos-dashboard", Component: "kos-dashboard", UID: "uid-2", Declaration: "sha256:abc",
	}}
	read = serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusForbidden {
		t.Fatalf("other installation GET = %d (%s), want 403", read.Code, read.Body.String())
	}
	server.extensionInstalls = fakeInstalls{install: ExtensionInstall{
		Identifier: "kos-dashboard", Component: "kos-dashboard", UID: "uid-1", Declaration: "sha256:abc",
	}}

	missing := serve(t, server, httptest.NewRequest(http.MethodGet,
		desktopEntryResultPath("22222222-2222-4222-8222-222222222222"), nil))
	if missing.Code != http.StatusForbidden {
		t.Fatalf("missing result GET = %d (%s), want 403", missing.Code, missing.Body.String())
	}

	admission.resultErr = errors.New("database unavailable")
	unreadable := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if unreadable.Code != http.StatusServiceUnavailable {
		t.Fatalf("unreadable result GET = %d (%s), want 503", unreadable.Code, unreadable.Body.String())
	}
	if unreadable.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unavailable result GET Cache-Control = %q, want no-store", unreadable.Header().Get("Cache-Control"))
	}
	failure = resultFailure(t, unreadable)
	if failure["code"] != CodeDesktopEntryWriteResultUnavailable || failure["stage"] != "result" ||
		failure["sideEffects"] != string(SideEffectsUnknown) || failure["retryable"] != true ||
		failure["requires_user_action"] != false {
		t.Fatalf("unreadable failure = %v", failure)
	}
}

// TestDesktopEntryRetry__ReturnsOriginalResultBeforeCurrentAuthorization covers
// KOSD-C-12: a retried ordinary write finds its original admitted record from
// the original session and request binding before current authorization or the
// current target shape is judged.
func TestDesktopEntryRetry__ReturnsOriginalResultBeforeCurrentAuthorization(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-entry-one"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	stored := desktopEntryObject("entry-one", "Files", "7")
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	first := serve(t, server, updateEntryRequest("entry-one", "Updated", "7"))
	if first.Code != http.StatusAccepted {
		t.Fatalf("first update = %d (%s), want 202", first.Code, first.Body.String())
	}
	firstPath, _ := decodeResponse(t, first)["resultPath"].(string)
	if !resultPathPattern.MatchString(firstPath) {
		t.Fatalf("first resultPath = %q", firstPath)
	}

	// Move the target after the admission, and revoke current write
	// authorization while the original session remains valid.
	source := server.source.(*admissionSource)
	source.replace(&unstructured.Unstructured{Object: desktopEntryObject("entry-one", "Changed elsewhere", "99").Object})
	server.authorizer = &mutableGrantAuthorizer{
		preauth: true, preGrant: grant,
		failure: errors.New("current write authorization revoked"),
	}

	retry := serve(t, server, updateEntryRequest("entry-one", "Updated", "7"))
	if retry.Code != http.StatusAccepted {
		t.Fatalf("retry = %d (%s), want the original 202", retry.Code, retry.Body.String())
	}
	body := decodeResponse(t, retry)
	if body["resultPath"] != firstPath {
		t.Fatalf("retry resultPath = %v, want original %q", body["resultPath"], firstPath)
	}
	if writes := writer.writesFor(VerbUpdate); len(writes) != 1 {
		t.Fatalf("retry dispatched %d updates, want only the original one", len(writes))
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.leases) != 1 {
		t.Fatalf("retry admitted %d leases, want only the original one", len(admission.leases))
	}
}

// TestDesktopEntryRetry__LookupFailureIsAcceptanceUnknown covers KOSD-C-104:
// an unreadable original admission record answers with the acceptance-unknown
// class, while a confirmed admission failure answers extension_write_unavailable.
func TestDesktopEntryRetry__LookupFailureIsAcceptanceUnknown(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	stored := desktopEntryObject("entry-one", "Files", "7")

	unreadable := &fakeAdmission{
		admitted:  map[string]bool{"uid-1/kos-system": true},
		lookupErr: errors.New("admission store unavailable"),
	}
	server := desktopAdmissionServer(&fakeExtensionWriter{}, unreadable, nil, grant, stored)
	defer server.Close()
	recorder := serve(t, server, updateEntryRequest("entry-one", "Updated", "7"))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("unreadable retry = %d (%s), want 503", recorder.Code, recorder.Body.String())
	}
	envelope := resultFailure(t, recorder)
	if envelope["code"] != CodeDesktopEntryWriteAcceptanceUnknown || envelope["stage"] != "apply" ||
		envelope["sideEffects"] != string(SideEffectsUnknown) || envelope["retryable"] != true ||
		envelope["requiresUserAction"] != false {
		t.Fatalf("unreadable retry envelope = %v", envelope)
	}
	unreadable.mu.Lock()
	if len(unreadable.leases) != 0 {
		t.Fatalf("unreadable retry created leases: %d", len(unreadable.leases))
	}
	unreadable.mu.Unlock()

	failedAdmission := &fakeAdmission{
		admitted: map[string]bool{"uid-1/kos-system": true},
		batchErr: errors.New("admission transaction failed before commit"),
	}
	server2 := desktopAdmissionServer(&fakeExtensionWriter{}, failedAdmission, nil, grant, stored)
	defer server2.Close()
	recorder = serve(t, server2, updateEntryRequest("entry-one", "Updated", "7"))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("failed admission = %d (%s), want 503", recorder.Code, recorder.Body.String())
	}
	envelope = resultFailure(t, recorder)
	if envelope["code"] != CodeExtensionWriteUnavailable || envelope["stage"] != "apply" ||
		envelope["sideEffects"] != string(SideEffectsNone) || envelope["retryable"] != true ||
		envelope["requiresUserAction"] != false {
		t.Fatalf("failed admission envelope = %v", envelope)
	}
}

// TestDesktopEntryCreateRetry__ReturnsOriginalAdmissionWithoutRecall covers
// KOSD-C-12: a retried ordinary create looks up the original admission from
// the original session and request binding before judging the current target,
// and returns the original reference without a second placeholder or
// formalization.
func TestDesktopEntryCreateRetry__ReturnsOriginalAdmissionWithoutRecall(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-entry-one"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, grant)
	defer server.Close()

	request := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system"},"spec":{"title":"Files"}}`))
	first := serve(t, server, request)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first create = %d (%s), want 202", first.Code, first.Body.String())
	}
	firstBody := decodeResponse(t, first)
	if _, hasPath := firstBody["resultPath"]; hasPath {
		t.Fatalf("placeholder create unexpectedly returned a resultPath: %v", firstBody)
	}
	firstRef, _ := firstBody["ref"].(map[string]any)
	if firstRef["name"] != "entry-one" {
		t.Fatalf("first create ref = %v, want entry-one", firstRef)
	}
	waitUntil(t, "the placeholder create to formalize", func() bool {
		return len(writer.writesFor(VerbCreate)) == 1 && len(writer.writesFor(VerbUpdate)) == 1
	})
	creates := writer.writesFor(VerbCreate)
	updates := writer.writesFor(VerbUpdate)
	if len(creates) != 1 || len(updates) != 1 {
		t.Fatalf("first create writes = %d create / %d update, want one placeholder and one formalization", len(creates), len(updates))
	}

	// Remove the formal target; a retry must still resolve the original
	// admission instead of planning a second create.
	server.source.(*admissionSource).remove("entry-one")
	server.authorizer = &mutableGrantAuthorizer{
		preauth: true, preGrant: grant,
		failure: errors.New("current write authorization revoked"),
	}
	retry := serve(t, server, httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system"},"spec":{"title":"Files"}}`)))
	if retry.Code != http.StatusAccepted {
		t.Fatalf("create retry = %d (%s), want original 202", retry.Code, retry.Body.String())
	}
	retryBody := decodeResponse(t, retry)
	retryRef, _ := retryBody["ref"].(map[string]any)
	if retryRef["name"] != "entry-one" {
		t.Fatalf("retry ref = %v, want original entry-one", retryRef)
	}
	if len(writer.writesFor(VerbCreate)) != 1 || len(writer.writesFor(VerbUpdate)) != 1 {
		t.Fatalf("create retry dispatched another write: creates=%d updates=%d",
			len(writer.writesFor(VerbCreate)), len(writer.writesFor(VerbUpdate)))
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.leases) != 1 {
		t.Fatalf("create retry admitted %d leases, want one", len(admission.leases))
	}
}

// TestDesktopEntryBatch__FenceRejectionRejectsTheWholeSet covers KOSD-C-105:
// one closed namespace fence rejects the whole admitted set without partial
// leases, result records or executor calls.
func TestDesktopEntryBatch__FenceRejectionRejectsTheWholeSet(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-new"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/ns-a": true, "uid-1/ns-b": false}}
	server := desktopAdmissionServer(writer, admission, nil, grant)
	defer server.Close()

	body := `{"objects":[` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-a","namespace":"ns-a"},"spec":{"title":"A"}},` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-b","namespace":"ns-b"},"spec":{"title":"B"}}]}`
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", []byte(body))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("apply with one closed fence = %d (%s), want 503", recorder.Code, recorder.Body.String())
	}
	envelope := resultFailure(t, recorder)
	if envelope["code"] != CodeDesktopEntryCutoverPending || envelope["stage"] != "apply" ||
		envelope["sideEffects"] != string(SideEffectsNone) || envelope["retryable"] != true ||
		envelope["requiresUserAction"] != false {
		t.Fatalf("closed fence envelope = %v", envelope)
	}
	if len(writer.snapshotWrites()) != 0 {
		t.Fatalf("closed batch dispatched writes: %+v", writer.snapshotWrites())
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.leases) != 0 || len(admission.order) != 0 || len(admission.pending) != 0 {
		t.Fatalf("closed batch left partial admission: leases=%d order=%v pending=%v",
			len(admission.leases), admission.order, admission.pending)
	}
}

// TestDesktopEntryBatch__AdmissionErrorDistinguishesUnknownAndUnavailable covers
// KOSD-C-104: a batch admission whose records can be proven absent is
// unavailable; an unreadable admission store is acceptance-unknown.
func TestDesktopEntryBatch__AdmissionErrorDistinguishesUnknownAndUnavailable(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	body := []byte(`{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-a","namespace":"kos-system"},"spec":{"title":"A"}}]}`)

	unavailable := &fakeAdmission{
		admitted: map[string]bool{"uid-1/kos-system": true},
		batchErr: errors.New("commit failed before admission"),
	}
	server := desktopAdmissionServer(&fakeExtensionWriter{}, unavailable, nil, grant)
	defer server.Close()
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", body)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("batch admission error = %d (%s), want 503", recorder.Code, recorder.Body.String())
	}
	envelope := resultFailure(t, recorder)
	if envelope["code"] != CodeExtensionWriteUnavailable || envelope["sideEffects"] != string(SideEffectsNone) {
		t.Fatalf("batch admission error envelope = %v", envelope)
	}

	unknown := &fakeAdmission{
		admitted:  map[string]bool{"uid-1/kos-system": true},
		batchErr:  errors.New("commit outcome unknown"),
		lookupErr: errors.New("admission store unreadable"),
	}
	server2 := desktopAdmissionServer(&fakeExtensionWriter{}, unknown, nil, grant)
	defer server2.Close()
	recorder = routingCall(t, server2, http.MethodPost, "/api/v1/apply-requests", body)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("unreadable batch admission = %d (%s), want 503", recorder.Code, recorder.Body.String())
	}
	envelope = resultFailure(t, recorder)
	if envelope["code"] != CodeDesktopEntryWriteAcceptanceUnknown || envelope["sideEffects"] != string(SideEffectsUnknown) {
		t.Fatalf("unreadable batch admission envelope = %v", envelope)
	}
}

// TestDesktopEntryBatchRetry__ReadsOriginalPlanWithoutReplanning covers
// KOSD-C-12/C-13: retrying an accepted set after the target changed returns
// the original item reference and result path without admitting or executing
// a second write.
func TestDesktopEntryBatchRetry__ReadsOriginalPlanWithoutReplanning(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-entry-one"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	stored := desktopEntryObject("entry-one", "Files", "7")
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	body := []byte(`{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system","resourceVersion":"7"},"spec":{"title":"Updated","owner":"owner"}}]}`)
	first := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", body)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first apply = %d (%s), want 202", first.Code, first.Body.String())
	}
	waitUntil(t, "the apply to settle its admitted write", func() bool {
		admission.mu.Lock()
		defer admission.mu.Unlock()
		return len(admission.done) == 1 && len(admission.pending) == 0
	})
	firstBody := decodeResponse(t, first)
	plan, _ := firstBody["plan"].(map[string]any)
	updates, _ := plan["update"].([]any)
	if len(updates) != 1 {
		t.Fatalf("first plan updates = %v, want one", updates)
	}
	firstPath, _ := updates[0].(map[string]any)["resultPath"].(string)
	if !resultPathPattern.MatchString(firstPath) {
		t.Fatalf("first plan resultPath = %q", firstPath)
	}

	source := server.source.(*admissionSource)
	source.replace(&unstructured.Unstructured{Object: desktopEntryObject("entry-one", "Changed elsewhere", "99").Object})

	retry := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", body)
	if retry.Code != http.StatusAccepted {
		t.Fatalf("retry apply = %d (%s), want original 202", retry.Code, retry.Body.String())
	}
	retryBody := decodeResponse(t, retry)
	retryPlan, _ := retryBody["plan"].(map[string]any)
	retryUpdates, _ := retryPlan["update"].([]any)
	if len(retryUpdates) != 1 {
		t.Fatalf("retry plan updates = %v, want the original item", retryUpdates)
	}
	item, _ := retryUpdates[0].(map[string]any)
	if item["resultPath"] != firstPath {
		t.Fatalf("retry plan resultPath = %v, want original %q", item["resultPath"], firstPath)
	}
	if writes := writer.writesFor(VerbUpdate); len(writes) != 1 {
		t.Fatalf("retry apply dispatched %d updates, want only the original one", len(writes))
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.leases) != 1 {
		t.Fatalf("retry apply admitted %d leases, want only the original one", len(admission.leases))
	}
}

// TestDesktopEntryIdempotentWrites__NoChangeUpdateAndMissingDeleteReadBack
// covers KOSD-C-105: a no-change update and a delete for a missing target are
// still admitted, carry resultPath, and read back as succeeded.
func TestDesktopEntryIdempotentWrites__NoChangeUpdateAndMissingDeleteReadBack(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-entry-one"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	stored := desktopEntryObject("entry-one", "Files", "7")
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	recorder := serve(t, server, updateEntryRequest("entry-one", "Files", "7"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("no-change update = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	body := decodeResponse(t, recorder)
	resultPath, _ := body["resultPath"].(string)
	if !resultPathPattern.MatchString(resultPath) || body["idempotent"] != true {
		t.Fatalf("no-change update body = %v, want idempotent with resultPath", body)
	}
	if writes := writer.snapshotWrites(); len(writes) != 0 {
		t.Fatalf("no-change update dispatched writes: %+v", writes)
	}
	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || decodeResponse(t, read)["state"] != "succeeded" {
		t.Fatalf("no-change result GET = %d (%s), want succeeded", read.Code, read.Body.String())
	}

	empty := desktopAdmissionServer(writer, admission, nil, grant)
	defer empty.Close()
	deleteRequest := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/DesktopEntry/missing?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system", nil)
	deleteRequest.Header.Set("If-Match", "7")
	recorder = serve(t, empty, deleteRequest)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("missing delete = %d (%s), want 202 idempotent", recorder.Code, recorder.Body.String())
	}
	body = decodeResponse(t, recorder)
	deletePath, _ := body["resultPath"].(string)
	if !resultPathPattern.MatchString(deletePath) || body["idempotent"] != true {
		t.Fatalf("missing delete body = %v, want idempotent with resultPath", body)
	}
	read = serve(t, empty, httptest.NewRequest(http.MethodGet, deletePath, nil))
	if read.Code != http.StatusOK || decodeResponse(t, read)["state"] != "succeeded" {
		t.Fatalf("missing delete result GET = %d (%s), want succeeded", read.Code, read.Body.String())
	}
}

// TestDesktopEntryIdempotentWrites__RestartSettlesPersistedNoSideEffectWrite
// covers KOSD-C-105/C-128: an admitted idempotent write with no dispatch plan
// is settled by recovery instead of blocking the drain forever.
func TestDesktopEntryIdempotentWrites__RestartSettlesPersistedNoSideEffectWrite(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(&fakeExtensionWriter{}, admission, nil, grant)
	defer server.Close()

	lease, admitted, err := admission.BeginUserWrite(context.Background(), "uid-1", "kos-system", UserWriteDescriptor{
		Operation: "update", Type: extensionObjectType(),
		Ref:       ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: "entry-one"},
		Namespace: "kos-system", ResultID: "33333333-3333-4333-8333-333333333333",
		AccountID: "acct-1", SessionHash: "session-1",
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("admit no-plan write = (%v, %v, %v)", lease, admitted, err)
	}
	record, found, err := lease.Current(context.Background())
	if err != nil || !found {
		t.Fatalf("read admitted write = (%v, %v)", found, err)
	}
	settled, err := server.RecoverAdmittedWrite(context.Background(), record)
	if err != nil || !settled {
		t.Fatalf("recover no-plan write = (%v, %v), want settled", settled, err)
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.done) != 1 || len(admission.pending) != 0 {
		t.Fatalf("recovered no-plan write done=%v pending=%v, want settled", admission.done, admission.pending)
	}
}

func desktopEntryCreateRequest(name, query string) *http.Request {
	path := "/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system"
	if query != "" {
		path += "&" + query
	}
	body := `{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"` + name +
		`","namespace":"kos-system"},"spec":{"title":"Files","owner":"owner"}}`
	return httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
}

func waitForEntered(t *testing.T, entered <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestDesktopEntryCreateRouting__DefaultSingleCreateIsPlaceholder covers
// KOSD-C-13: an ordinary single create without createMode stages a readable
// placeholder, returns no resultPath, and formalizes that same UID once the
// paused update is released.
func TestDesktopEntryCreateRouting__DefaultSingleCreateIsPlaceholder(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{
		uid: "placeholder-uid-1", blockVerb: VerbUpdate,
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	ownership := &recordedOwnership{}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, ownership, grant)
	defer server.Close()

	recorder := serve(t, server, desktopEntryCreateRequest("entry-placeholder", ""))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("default create = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	body := decodeResponse(t, recorder)
	if _, hasPath := body["resultPath"]; hasPath {
		t.Fatalf("placeholder create returned a resultPath: %v", body)
	}
	ref, _ := body["ref"].(map[string]any)
	if ref["name"] != "entry-placeholder" {
		t.Fatalf("placeholder create ref = %v, want entry-placeholder", ref)
	}

	waitForEntered(t, writer.entered, "the placeholder formalization")
	staged, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-placeholder")
	if err != nil {
		t.Fatalf("read staged placeholder: %v", err)
	}
	if textIn(staged.Object, "metadata", "uid") != "placeholder-uid-1" ||
		labelsOf(staged.Object)[PlaceholderLabel] != "true" {
		t.Fatalf("staged object = %v, want the original placeholder UID and label", staged.Object)
	}
	if creates := writer.writesFor(VerbCreate); len(creates) != 1 ||
		labelsOf(creates[0].Object)[PlaceholderLabel] != "true" {
		t.Fatalf("placeholder writes = %+v, want one labelled placeholder create", creates)
	}

	close(writer.release)
	waitUntil(t, "the placeholder to formalize under the same UID", func() bool {
		admission.mu.Lock()
		done := len(admission.done) == 1
		admission.mu.Unlock()
		ownership.mu.Lock()
		owned := len(ownership.records) == 1
		ownership.mu.Unlock()
		return done && owned
	})
	updates := writer.writesFor(VerbUpdate)
	if len(updates) != 1 || updates[0].UID != "placeholder-uid-1" ||
		labelsOf(updates[0].Object)[PlaceholderLabel] != "" {
		t.Fatalf("formalization updates = %+v, want one update pinned to the original placeholder UID without its label", updates)
	}
	final, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-placeholder")
	if err != nil || textIn(final.Object, "metadata", "uid") != "placeholder-uid-1" {
		t.Fatalf("final object = (%v, %v), want the same UID after formalization", final.Object, err)
	}
	if labelsOf(final.Object)[PlaceholderLabel] != "" {
		t.Fatalf("final object kept the placeholder label: %v", final.Object)
	}
	ownership.mu.Lock()
	defer ownership.mu.Unlock()
	if ownership.records[0].ObjectUID != "placeholder-uid-1" || ownership.records[0].ActorAccountID != "acct-1" {
		t.Fatalf("ownership evidence = %+v, want the formalized placeholder UID", ownership.records[0])
	}
}

// TestDesktopEntryCreateRouting__DirectCreateStaysAcceptedUntilStorageAndOwnershipConfirm
// covers KOSD-C-13/KOSD-C-105/KOSD-C-139: an explicit direct create returns the
// formal target and resultPath, accepts without a placeholder, keeps the result
// accepted while the storage call is paused, returns the original reference on
// retry, and only reads succeeded after the formal UID and ownership evidence.
func TestDesktopEntryCreateRouting__DirectCreateStaysAcceptedUntilStorageAndOwnershipConfirm(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{
		uid: "uid-direct-1", blockVerb: VerbCreate,
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	ownership := &recordedOwnership{}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, ownership, grant)
	defer server.Close()

	recorder := serve(t, server, desktopEntryCreateRequest("entry-direct", "createMode=direct"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("direct create = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	body := decodeResponse(t, recorder)
	resultPath, _ := body["resultPath"].(string)
	if !resultPathPattern.MatchString(resultPath) {
		t.Fatalf("direct create resultPath = %q, want a canonical opaque path", resultPath)
	}
	ref, _ := body["ref"].(map[string]any)
	if ref["name"] != "entry-direct" || ref["namespace"] != "kos-system" {
		t.Fatalf("direct create ref = %v, want the requested formal target", ref)
	}

	waitForEntered(t, writer.entered, "the direct create storage call")
	if _, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-direct"); err == nil {
		t.Fatal("direct create materialized the target before its storage answer was released")
	}
	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || read.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("paused direct result GET = %d (%q), want 200 with no-store", read.Code, read.Header().Get("Cache-Control"))
	}
	result := decodeResponse(t, read)
	if result["state"] != "accepted" || result["resultPath"] != resultPath {
		t.Fatalf("paused direct result = %v, want accepted with the original resultPath", result)
	}
	if _, hasError := result["error"]; hasError {
		t.Fatalf("accepted direct result carries an error: %v", result)
	}
	if _, hasRetryable := result["retryable"]; hasRetryable {
		t.Fatalf("accepted direct result carries retryable: %v", result)
	}

	retry := serve(t, server, desktopEntryCreateRequest("entry-direct", "createMode=direct"))
	if retry.Code != http.StatusAccepted {
		t.Fatalf("direct retry = %d (%s), want original 202", retry.Code, retry.Body.String())
	}
	retryBody := decodeResponse(t, retry)
	retryRef, _ := retryBody["ref"].(map[string]any)
	if retryBody["resultPath"] != resultPath || retryRef["name"] != "entry-direct" {
		t.Fatalf("direct retry = %v, want the original ref and resultPath %q", retryBody, resultPath)
	}
	admission.mu.Lock()
	leases := len(admission.leases)
	admission.mu.Unlock()
	if leases != 1 || len(writer.writesFor(VerbCreate)) != 1 || len(writer.writesFor(VerbUpdate)) != 0 {
		t.Fatalf("direct retry admitted or dispatched a second write: leases=%d writes=%+v", leases, writer.snapshotWrites())
	}

	close(writer.release)
	waitUntil(t, "the direct create to confirm and settle", func() bool {
		admission.mu.Lock()
		done := len(admission.done) == 1
		admission.mu.Unlock()
		ownership.mu.Lock()
		owned := len(ownership.records) == 1
		ownership.mu.Unlock()
		return done && owned
	})
	if failures := writer.writesFor(VerbFailure); len(failures) != 0 {
		t.Fatalf("direct success recorded failure annotations: %+v", failures)
	}
	create := writer.writesFor(VerbCreate)[0]
	if labelsOf(create.Object)[PlaceholderLabel] != "" {
		t.Fatalf("direct create carried a placeholder label: %v", create.Object)
	}
	target, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-direct")
	if err != nil || textIn(target.Object, "metadata", "uid") != "uid-direct-1" {
		t.Fatalf("direct target = (%v, %v), want uid-direct-1", target.Object, err)
	}
	ownership.mu.Lock()
	evidence := ownership.records[0]
	ownership.mu.Unlock()
	if evidence.Actor != "owner" || evidence.ActorAccountID != "acct-1" ||
		evidence.ObjectUID != "uid-direct-1" || evidence.ObjectNamespace != "kos-system" ||
		evidence.ObjectName != "entry-direct" || evidence.Verb != "desktop_entry_owner_recorded" {
		t.Fatalf("direct ownership evidence = %+v, want one record on the formal UID", evidence)
	}

	final := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if final.Code != http.StatusOK {
		t.Fatalf("settled direct result GET = %d (%s), want 200", final.Code, final.Body.String())
	}
	finalResult := decodeResponse(t, final)
	if finalResult["state"] != "succeeded" || finalResult["resultPath"] != resultPath {
		t.Fatalf("settled direct result = %v, want succeeded", finalResult)
	}
	if _, hasError := finalResult["error"]; hasError {
		t.Fatalf("succeeded direct result carries an error: %v", finalResult)
	}
}

type gatedOwnership struct {
	mu           sync.Mutex
	records      []AuditRecord
	recordErr    error
	hideReadback bool
}

func (g *gatedOwnership) RecordOwnership(_ context.Context, record AuditRecord) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.recordErr != nil {
		return g.recordErr
	}
	for _, existing := range g.records {
		if existing.ObjectUID == record.ObjectUID && record.ObjectUID != "" {
			return nil
		}
	}
	g.records = append(g.records, record)
	return nil
}

func (g *gatedOwnership) OwnershipEvidence(_ context.Context, uid string) ([]AuditRecord, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.hideReadback {
		return nil, nil
	}
	var matches []AuditRecord
	for _, record := range g.records {
		if record.ObjectUID == uid {
			matches = append(matches, record)
		}
	}
	return matches, nil
}

func (g *gatedOwnership) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.records)
}

// TestDesktopEntryCreateRouting__DirectCreateDoesNotSucceedBeforeOwnershipEvidence
// covers KOSD-C-139: a direct create's result stays accepted while the
// ownership audit write or its readback is unavailable, then settles once one
// record is readable for the formal UID, without dispatching the create again.
func TestDesktopEntryCreateRouting__DirectCreateDoesNotSucceedBeforeOwnershipEvidence(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-direct-2"}
	ownership := &gatedOwnership{recordErr: errors.New("audit store unavailable")}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, ownership, grant)
	defer server.Close()

	recorder := serve(t, server, desktopEntryCreateRequest("entry-owned", "createMode=direct"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("direct create = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	resultPath, _ := decodeResponse(t, recorder)["resultPath"].(string)
	if !resultPathPattern.MatchString(resultPath) {
		t.Fatalf("direct resultPath = %q", resultPath)
	}
	waitUntil(t, "the direct storage answer to confirm, ownership still missing", func() bool {
		admission.mu.Lock()
		defer admission.mu.Unlock()
		for _, lease := range admission.leases {
			if lease != nil && lease.record.Stage == UserWriteStageDispatchConfirmed && lease.record.FinishedAt == nil {
				return true
			}
		}
		return false
	})
	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || decodeResponse(t, read)["state"] != "accepted" {
		t.Fatalf("missing ownership result = %d (%s), want accepted", read.Code, read.Body.String())
	}

	ownership.mu.Lock()
	ownership.recordErr = nil
	ownership.hideReadback = true
	ownership.mu.Unlock()
	admission.mu.Lock()
	var record UserWriteRecord
	for _, lease := range admission.leases {
		if lease != nil {
			record = lease.record
			break
		}
	}
	admission.mu.Unlock()
	if settled, _ := server.RecoverAdmittedWrite(context.Background(), record); settled {
		t.Fatal("recovery without ownership readback settled the direct create")
	}
	if ownership.count() != 1 {
		t.Fatalf("ownership records after hidden readback = %d, want 1", ownership.count())
	}
	read = serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || decodeResponse(t, read)["state"] != "accepted" {
		t.Fatalf("unreadable ownership result = %d (%s), want accepted", read.Code, read.Body.String())
	}

	ownership.mu.Lock()
	ownership.hideReadback = false
	ownership.mu.Unlock()
	if settled, err := server.RecoverAdmittedWrite(context.Background(), record); err != nil || !settled {
		t.Fatalf("recovery with readable ownership = (%v, %v), want settled", settled, err)
	}
	if ownership.count() != 1 {
		t.Fatalf("ownership records after recovery = %d, want one", ownership.count())
	}
	if creates := writer.writesFor(VerbCreate); len(creates) != 1 {
		t.Fatalf("recovery redispatched create: %+v", creates)
	}
	admission.mu.Lock()
	finished := append([]string(nil), admission.finished...)
	admission.mu.Unlock()
	if len(finished) != 1 {
		t.Fatalf("finished leases = %v, want exactly one", finished)
	}
	read = serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || decodeResponse(t, read)["state"] != "succeeded" {
		t.Fatalf("settled direct result = %d (%s), want succeeded", read.Code, read.Body.String())
	}
}

// TestDesktopEntryCreateRouting__DirectConfirmedRefusalProjectsOnlyToResult
// covers KOSD-C-105: a confirmed direct-create refusal reads back as failed
// from the original resultPath, without a placeholder, failure annotation or
// ownership record. An unknown answer remains accepted.
func TestDesktopEntryCreateRouting__DirectConfirmedRefusalProjectsOnlyToResult(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	conflict := &Error{
		Code: CodeConflict, Message: "执行方确认同名对象已存在", Stage: StageApply,
		RequiresUserAction: true, SideEffects: SideEffectsNone,
	}
	writer := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbCreate {
			return "", conflict
		}
		return "", nil
	}}
	ownership := &recordedOwnership{}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, ownership, grant)
	defer server.Close()

	recorder := serve(t, server, desktopEntryCreateRequest("entry-refused", "createMode=direct"))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("direct create = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	resultPath, _ := decodeResponse(t, recorder)["resultPath"].(string)
	waitUntil(t, "the direct refusal to settle", func() bool {
		admission.mu.Lock()
		defer admission.mu.Unlock()
		return len(admission.done) == 1
	})
	if failures := writer.writesFor(VerbFailure); len(failures) != 0 {
		t.Fatalf("direct refusal wrote failure annotations: %+v", failures)
	}
	if len(ownership.records) != 0 {
		t.Fatalf("direct refusal recorded ownership: %+v", ownership.records)
	}
	read := serve(t, server, httptest.NewRequest(http.MethodGet, resultPath, nil))
	if read.Code != http.StatusOK || read.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("failed direct result GET = %d (%q), want 200 with no-store", read.Code, read.Header().Get("Cache-Control"))
	}
	result := decodeResponse(t, read)
	if result["state"] != "failed" || result["resultPath"] != resultPath {
		t.Fatalf("failed direct result = %v, want failed with the original resultPath", result)
	}
	failure, ok := result["error"].(map[string]any)
	if !ok || failure["code"] != CodeConflict || failure["stage"] != "execute" ||
		failure["sideEffects"] != string(SideEffectsNone) || failure["retryable"] != false ||
		failure["requires_user_action"] != true {
		t.Fatalf("failed direct error = %v, want the fixed execute refusal envelope", result["error"])
	}
	if value, present := failure["objectRef"]; !present || value != nil {
		t.Fatalf("failed direct objectRef = %v (present=%v), want null", value, present)
	}

	unknown := &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方写入结果未知", Stage: StageApply,
		Retryable: true, SideEffects: SideEffectsUnknown,
	}
	unknownWriter := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbCreate {
			return "", unknown
		}
		return "", nil
	}}
	unknownAdmission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	unknownServer := desktopAdmissionServer(unknownWriter, unknownAdmission, nil, grant)
	defer unknownServer.Close()
	unknownRecorder := serve(t, unknownServer, desktopEntryCreateRequest("entry-unknown", "createMode=direct"))
	if unknownRecorder.Code != http.StatusAccepted {
		t.Fatalf("unknown direct create = %d (%s), want 202", unknownRecorder.Code, unknownRecorder.Body.String())
	}
	unknownPath, _ := decodeResponse(t, unknownRecorder)["resultPath"].(string)
	waitUntil(t, "the unknown direct create to remain pending", func() bool {
		unknownAdmission.mu.Lock()
		defer unknownAdmission.mu.Unlock()
		return len(unknownAdmission.pending) == 1 && len(unknownAdmission.done) == 0
	})
	unknownRead := serve(t, unknownServer, httptest.NewRequest(http.MethodGet, unknownPath, nil))
	if unknownRead.Code != http.StatusOK {
		t.Fatalf("unknown direct result GET = %d (%s), want accepted", unknownRead.Code, unknownRead.Body.String())
	}
	unknownResult := decodeResponse(t, unknownRead)
	if unknownResult["state"] != "accepted" {
		t.Fatalf("unknown direct result = %v, want accepted", unknownResult)
	}
	if _, hasError := unknownResult["error"]; hasError {
		t.Fatalf("unknown direct result carries an error: %v", unknownResult)
	}
}

// TestDesktopEntryCreateRouting__DirectCreateNameRaceAndOccupiedName covers
// KOSD-C-13/KOSD-C-105: an occupied name is refused synchronously before
// admission, and a name taken after admission is projected as a confirmed
// refusal from the original resultPath without adopting the existing object.
func TestDesktopEntryCreateRouting__DirectCreateNameRaceAndOccupiedName(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	occupied := ObservedObject{Object: desktopEntryObject("entry-taken", "Files", "7").Object}
	occupied.Object["metadata"].(map[string]any)["uid"] = "other-uid"
	otherOwnership := &recordedOwnership{}
	writer := &fakeExtensionWriter{}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, otherOwnership, grant, occupied)
	defer server.Close()

	recorder := serve(t, server, desktopEntryCreateRequest("entry-taken", "createMode=direct"))
	if recorder.Code != http.StatusConflict {
		t.Fatalf("direct create on occupied name = %d (%s), want 409", recorder.Code, recorder.Body.String())
	}
	failure := resultFailure(t, recorder)
	if failure["code"] != CodeObjectExists {
		t.Fatalf("occupied name error = %v, want %s", failure, CodeObjectExists)
	}
	if _, hasRef := decodeResponse(t, recorder)["ref"]; hasRef {
		t.Fatalf("occupied name refusal returned a ref: %s", recorder.Body.String())
	}
	admission.mu.Lock()
	leases := len(admission.leases)
	calls := len(admission.calls)
	admission.mu.Unlock()
	if leases != 0 || calls != 0 || len(writer.snapshotWrites()) != 0 || len(otherOwnership.records) != 0 {
		t.Fatalf("occupied name refusal admitted or dispatched: leases=%d calls=%d writes=%+v ownership=%+v",
			leases, calls, writer.snapshotWrites(), otherOwnership.records)
	}

	raceConflict := &Error{
		Code: CodeConflict, Message: "执行方确认同名对象已存在", Stage: StageApply,
		RequiresUserAction: true, SideEffects: SideEffectsNone,
	}
	raceWriter := &fakeExtensionWriter{
		blockVerb: VerbCreate, entered: make(chan struct{}), release: make(chan struct{}),
		submit: func(write ExtensionWrite) (types.UID, *Error) {
			if write.Verb == VerbCreate {
				return "", raceConflict
			}
			return "", nil
		},
	}
	raceOwnership := &recordedOwnership{}
	raceAdmission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	raceServer := desktopAdmissionServer(raceWriter, raceAdmission, raceOwnership, grant)
	defer raceServer.Close()

	raceRecorder := serve(t, raceServer, desktopEntryCreateRequest("entry-race", "createMode=direct"))
	if raceRecorder.Code != http.StatusAccepted {
		t.Fatalf("direct create before race = %d (%s), want 202", raceRecorder.Code, raceRecorder.Body.String())
	}
	racePath, _ := decodeResponse(t, raceRecorder)["resultPath"].(string)
	waitForEntered(t, raceWriter.entered, "the direct create storage call")
	raceServer.source.(*admissionSource).replace(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-race", "namespace": "kos-system",
			"uid": "other-uid", "resourceVersion": "1",
		},
		"spec": map[string]any{"title": "Files", "owner": "owner"},
	}})
	close(raceWriter.release)
	waitUntil(t, "the post-admission name race to settle", func() bool {
		raceAdmission.mu.Lock()
		defer raceAdmission.mu.Unlock()
		return len(raceAdmission.done) == 1
	})
	raceRead := serve(t, raceServer, httptest.NewRequest(http.MethodGet, racePath, nil))
	if raceRead.Code != http.StatusOK {
		t.Fatalf("race result GET = %d (%s), want failed result", raceRead.Code, raceRead.Body.String())
	}
	raceResult := decodeResponse(t, raceRead)
	if raceResult["state"] != "failed" {
		t.Fatalf("race result = %v, want failed", raceResult)
	}
	existing, err := raceServer.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-race")
	if err != nil || textIn(existing.Object, "metadata", "uid") != "other-uid" {
		t.Fatalf("raced object = (%v, %v), want the other writer's UID", existing.Object, err)
	}
	if len(raceOwnership.records) != 0 {
		t.Fatalf("raced direct create recorded ownership: %+v", raceOwnership.records)
	}
}

// TestDesktopEntryCreateRouting__InvalidCreateModeRejectedBeforeAdmission
// covers KOSD-C-13: empty, wrongly cased and repeated createMode values return
// 400 invalid_field with no admission, placeholder, result or dispatch, while
// the corrected single direct parameter is accepted.
func TestDesktopEntryCreateRouting__InvalidCreateModeRejectedBeforeAdmission(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{uid: "uid-valid-direct"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, grant)
	defer server.Close()

	for _, query := range []string{"createMode=", "createMode=Direct", "createMode=direct&createMode=direct"} {
		recorder := serve(t, server, desktopEntryCreateRequest("entry-invalid", query))
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("createMode %q = %d (%s), want 400", query, recorder.Code, recorder.Body.String())
		}
		failure := resultFailure(t, recorder)
		if failure["code"] != CodeInvalidField || failure["stage"] != "validate" ||
			failure["sideEffects"] != string(SideEffectsNone) || failure["retryable"] != false ||
			failure["requiresUserAction"] != true {
			t.Fatalf("createMode %q error = %v, want 400 invalid_field envelope", query, failure)
		}
	}
	admission.mu.Lock()
	if len(admission.calls) != 0 || len(admission.leases) != 0 {
		t.Fatalf("invalid createMode created admission state: calls=%v leases=%d", admission.calls, len(admission.leases))
	}
	admission.mu.Unlock()
	if len(writer.snapshotWrites()) != 0 {
		t.Fatalf("invalid createMode dispatched writes: %+v", writer.snapshotWrites())
	}
	if _, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-invalid"); err == nil {
		t.Fatal("invalid createMode created an object")
	}

	valid := serve(t, server, desktopEntryCreateRequest("entry-invalid", "createMode=direct"))
	if valid.Code != http.StatusAccepted {
		t.Fatalf("corrected direct create = %d (%s), want 202", valid.Code, valid.Body.String())
	}
	if path, _ := decodeResponse(t, valid)["resultPath"].(string); !resultPathPattern.MatchString(path) {
		t.Fatalf("corrected direct create resultPath = %q", path)
	}
}

// TestDesktopEntryCreateRouting__ChangedModeRetryIsConflict covers KOSD-C-105:
// changing createMode for an identical single-object create never admits or
// dispatches another write; a readable original answers 409 conflict and an
// unreadable one answers acceptance-unknown.
func TestDesktopEntryCreateRouting__ChangedModeRetryIsConflict(t *testing.T) {
	grant := desktopEntryOwnerGrant()

	for _, tc := range []struct {
		name       string
		firstQuery string
		retryQuery string
	}{
		{"placeholder-then-direct", "", "createMode=direct"},
		{"direct-then-placeholder", "createMode=direct", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &fakeExtensionWriter{uid: types.UID("uid-" + tc.name)}
			admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
			server := desktopAdmissionServer(writer, admission, nil, grant)
			defer server.Close()

			first := serve(t, server, desktopEntryCreateRequest("entry-"+tc.name, tc.firstQuery))
			if first.Code != http.StatusAccepted {
				t.Fatalf("first create = %d (%s), want 202", first.Code, first.Body.String())
			}
			waitUntil(t, "the first create to settle", func() bool {
				admission.mu.Lock()
				defer admission.mu.Unlock()
				return len(admission.done) == 1
			})
			writesBefore := len(writer.snapshotWrites())
			if tc.firstQuery == "" && writesBefore != 2 {
				t.Fatalf("placeholder create writes = %d, want create and formalization", writesBefore)
			}
			if tc.firstQuery != "" && writesBefore != 1 {
				t.Fatalf("direct create writes = %d, want one create", writesBefore)
			}

			retry := serve(t, server, desktopEntryCreateRequest("entry-"+tc.name, tc.retryQuery))
			if retry.Code != http.StatusConflict {
				t.Fatalf("changed-mode retry = %d (%s), want 409", retry.Code, retry.Body.String())
			}
			body := decodeResponse(t, retry)
			if _, hasRef := body["ref"]; hasRef {
				t.Fatalf("changed-mode conflict returned a ref: %v", body)
			}
			if _, hasPath := body["resultPath"]; hasPath {
				t.Fatalf("changed-mode conflict returned a resultPath: %v", body)
			}
			failure, _ := body["error"].(map[string]any)
			if failure["code"] != CodeConflict || failure["stage"] != "apply" ||
				failure["sideEffects"] != string(SideEffectsNone) || failure["retryable"] != false ||
				failure["requiresUserAction"] != true {
				t.Fatalf("changed-mode conflict error = %v", failure)
			}
			admission.mu.Lock()
			leases := len(admission.leases)
			admission.mu.Unlock()
			if leases != 1 || len(writer.snapshotWrites()) != writesBefore {
				t.Fatalf("changed-mode retry admitted or dispatched again: leases=%d writes=%+v", leases, writer.snapshotWrites())
			}

			admission.mu.Lock()
			admission.lookupErr = errors.New("admission store unreadable")
			admission.mu.Unlock()
			unknown := serve(t, server, desktopEntryCreateRequest("entry-"+tc.name, tc.retryQuery))
			if unknown.Code != http.StatusServiceUnavailable {
				t.Fatalf("unreadable changed-mode retry = %d (%s), want 503", unknown.Code, unknown.Body.String())
			}
			unknownFailure := resultFailure(t, unknown)
			if unknownFailure["code"] != CodeDesktopEntryWriteAcceptanceUnknown ||
				unknownFailure["stage"] != "apply" ||
				unknownFailure["sideEffects"] != string(SideEffectsUnknown) ||
				unknownFailure["retryable"] != true ||
				unknownFailure["requiresUserAction"] != false {
				t.Fatalf("unreadable changed-mode error = %v, want acceptance_unknown", unknownFailure)
			}
		})
	}
}

// TestDesktopEntryCreateRouting__BatchIgnoresCreateMode covers KOSD-C-13: a
// batch apply with ?createMode=direct still creates a placeholder without a
// resultPath for the created item.
func TestDesktopEntryCreateRouting__BatchIgnoresCreateMode(t *testing.T) {
	grant := desktopEntryOwnerGrant()
	writer := &fakeExtensionWriter{
		uid: "placeholder-uid-batch", blockVerb: VerbUpdate,
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	writer.submit = func(write ExtensionWrite) (types.UID, *Error) {
		if write.Ref.Name == "entry-existing" {
			return types.UID("uid-entry-existing"), nil
		}
		return types.UID("placeholder-uid-batch"), nil
	}
	ownership := &recordedOwnership{}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	existing := desktopEntryObject("entry-existing", "Old", "7")
	server := desktopAdmissionServer(writer, admission, ownership, grant, existing)
	defer server.Close()
	objects := newNamedDynamic()
	objects.set(existing.Object)
	server.dynamic = objects
	source := server.source.(*admissionSource)
	writer.onSubmit = func(write ExtensionWrite, uid types.UID) {
		switch write.Verb {
		case VerbCreate:
			object := (&unstructured.Unstructured{Object: write.Object}).DeepCopy()
			object.SetName(write.Ref.Name)
			object.SetNamespace(write.Ref.Namespace)
			if string(uid) != "" {
				object.SetUID(uid)
			} else if object.GetUID() == "" {
				object.SetUID(types.UID("uid-" + write.Ref.Name))
			}
			if object.GetResourceVersion() == "" {
				object.SetResourceVersion("1")
			}
			objects.set(object.Object)
			source.replace(object)
		case VerbUpdate:
			object := (&unstructured.Unstructured{Object: write.Object}).DeepCopy()
			object.SetName(write.Ref.Name)
			object.SetNamespace(write.Ref.Namespace)
			if current, err := objects.get(write.Ref.Name); err == nil {
				object.SetUID(current.GetUID())
				previous := textIn(current.Object, "metadata", "resourceVersion")
				next, _ := strconv.Atoi(previous)
				object.SetResourceVersion(strconv.Itoa(next + 1))
			}
			objects.set(object.Object)
			source.replace(object)
		}
	}

	body := []byte(`{"objects":[` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-batch","namespace":"kos-system"},"spec":{"title":"Mail","owner":"owner"}},` +
		`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-existing","namespace":"kos-system"},"spec":{"title":"Updated","owner":"owner"}}]}`)
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests?createMode=direct", body)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("batch with createMode = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	response := decodeResponse(t, recorder)
	plan, _ := response["plan"].(map[string]any)
	creates, _ := plan["create"].([]any)
	if len(creates) != 1 {
		t.Fatalf("batch plan creates = %v, want one", creates)
	}
	createItem, _ := creates[0].(map[string]any)
	createRef, _ := createItem["ref"].(map[string]any)
	if createRef["name"] != "entry-batch" {
		t.Fatalf("batch create ref = %v, want entry-batch", createRef)
	}
	if _, hasPath := createItem["resultPath"]; hasPath {
		t.Fatalf("batch placeholder create returned a resultPath: %v", createItem)
	}
	updates, _ := plan["update"].([]any)
	if len(updates) != 1 {
		t.Fatalf("batch plan updates = %v, want one", updates)
	}
	updateItem, _ := updates[0].(map[string]any)
	updateRef, _ := updateItem["ref"].(map[string]any)
	updateResultPath, _ := updateItem["resultPath"].(string)
	if updateRef["name"] != "entry-existing" || !resultPathPattern.MatchString(updateResultPath) {
		t.Fatalf("batch update item = %v, want entry-existing with its own resultPath", updateItem)
	}

	waitForEntered(t, writer.entered, "the batch formalization")
	staged, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-batch")
	if err != nil {
		t.Fatalf("read batch placeholder: %v", err)
	}
	if textIn(staged.Object, "metadata", "uid") != "placeholder-uid-batch" ||
		labelsOf(staged.Object)[PlaceholderLabel] != "true" {
		t.Fatalf("batch created object = %v, want the original placeholder", staged.Object)
	}
	close(writer.release)
	deadline := time.Now().Add(2 * time.Second)
	for {
		admission.mu.Lock()
		done := len(admission.done) == 2
		doneIDs := append([]string(nil), admission.done...)
		pending := append([]UserWriteRecord(nil), admission.pending...)
		admission.mu.Unlock()
		ownership.mu.Lock()
		owned := len(ownership.records) == 1
		ownership.mu.Unlock()
		if done && owned && len(writer.writesFor(VerbUpdate)) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("batch create and update did not settle: done=%v pending=%+v writes=%+v",
				doneIDs, pending, writer.snapshotWrites())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(writer.writesFor(VerbCreate)) != 1 {
		t.Fatalf("batch create writes = %+v, want one placeholder create", writer.writesFor(VerbCreate))
	}
	updateWrites := writer.writesFor(VerbUpdate)
	if len(updateWrites) != 2 ||
		updateWrites[0].UID != "placeholder-uid-batch" ||
		updateWrites[1].UID != "uid-entry-existing" {
		t.Fatalf("batch updates = %+v, want the placeholder formalization and the existing update", updateWrites)
	}
	formalized, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-batch")
	if err != nil || labelsOf(formalized.Object)[PlaceholderLabel] != "" {
		t.Fatalf("batch created object after formalization = (%v, %v)", formalized.Object, err)
	}
	updated, err := server.source.Get(context.Background(), extensionObjectType(), "kos-system", "entry-existing")
	if err != nil || textIn(updated.Object, "spec", "title") != "Updated" ||
		textIn(updated.Object, "metadata", "uid") != "uid-entry-existing" {
		t.Fatalf("batch updated object = (%v, %v), want the existing UID with title Updated", updated.Object, err)
	}
	read := serve(t, server, httptest.NewRequest(http.MethodGet, updateResultPath, nil))
	if read.Code != http.StatusOK || decodeResponse(t, read)["state"] != "succeeded" {
		t.Fatalf("batch update result = %d (%s), want 200 succeeded", read.Code, read.Body.String())
	}
}
