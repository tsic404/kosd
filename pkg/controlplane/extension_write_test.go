package controlplane

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// fakeExtensionWriter records the writes the control plane routes to the
// executor identity (ADR-048).
type fakeExtensionWriter struct {
	writes  []ExtensionWrite
	uid     types.UID
	failure *Error
}

// Submit implements ExtensionWriter.
func (w *fakeExtensionWriter) Submit(_ context.Context, write ExtensionWrite) (types.UID, *Error) {
	w.writes = append(w.writes, write)
	return w.uid, w.failure
}

// fakeInstalls answers one class's install instance.
type fakeInstalls struct{ install ExtensionInstall }

// InstallOf implements ExtensionInstallSource.
func (i fakeInstalls) InstallOf(string, string) (ExtensionInstall, bool) {
	return i.install, true
}

// extensionObjectType resolves the desktop entry class.
func extensionObjectType() ObjectType {
	return ObjectType{
		Group: "desktop.kos.tsic.top", Version: "v1", Kind: "DesktopEntry",
		Resource: "desktopentries", Namespaced: true,
	}
}

// extensionDesired builds one entry write.
func extensionDesired(name string) desiredObject {
	return desiredObject{
		Ref:  ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: name},
		Type: extensionObjectType(),
		Object: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "desktop.kos.tsic.top/v1",
			"kind":       "DesktopEntry",
			"metadata":   map[string]any{"name": name, "namespace": "kos-system"},
			"spec":       map[string]any{"title": "Files"},
		}},
	}
}

// extensionServer assembles a control plane whose extension classes route to
// the fake executor.
func extensionServer(writer *fakeExtensionWriter) *Server {
	return &Server{
		dynamic:         &writeRecorder{},
		source:          &fakeSource{},
		extensionWriter: writer,
		extensionInstalls: fakeInstalls{install: ExtensionInstall{
			Identifier: "kos-dashboard", Component: "kos-dashboard",
			UID: "component-uid-1", Declaration: "sha256:abc",
		}},
		log: slog.New(slog.DiscardHandler),
	}
}

func TestExtensionWrite__RoutesToTheExecutorWithItsInstallBinding(t *testing.T) {
	writer := &fakeExtensionWriter{uid: "entry-uid"}
	server := extensionServer(writer)
	recorder := server.dynamic.(*writeRecorder)

	if failure := server.create(context.Background(), extensionDesired("entry-one")); failure != nil {
		t.Fatalf("create failed: %v", failure.Message)
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one", len(writer.writes))
	}
	write := writer.writes[0]
	if write.Verb != VerbCreate || write.Extension != "kos-dashboard" ||
		write.InstallUID != "component-uid-1" || write.Declaration != "sha256:abc" {
		t.Fatalf("write = %+v, want the class bound to its install instance", write)
	}
	if write.Ref.Name != "entry-one" || write.Type.Resource != "desktopentries" {
		t.Fatalf("write target = %+v, want the requested entry", write)
	}
	if recorder.submitted != nil {
		t.Fatal("the control plane submitted the extension write with its own identity")
	}
}

func TestExtensionWrite__ReportsUnavailableWithoutFallingBack(t *testing.T) {
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	server := extensionServer(writer)
	recorder := server.dynamic.(*writeRecorder)

	failure := server.create(context.Background(), extensionDesired("entry-one"))
	if failure == nil || failure.Code != CodeExtensionWriteUnavailable {
		t.Fatalf("failure = %+v, want the retryable unavailable code", failure)
	}
	if recorder.submitted != nil {
		t.Fatal("an unavailable executor let the control plane fall back to its own identity")
	}
}

func TestExtensionWrite__UpdatesWithTheCheckedVersion(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	current := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "resourceVersion": "7"},
		"spec":       map[string]any{"title": "Files"},
	}}

	if _, failure := server.updateAt(context.Background(), extensionDesired("entry-one"), current, "7"); failure != nil {
		t.Fatalf("update failed: %v", failure.Message)
	}
	if len(writer.writes) != 1 || writer.writes[0].Verb != VerbUpdate || writer.writes[0].ResourceVersion != "7" {
		t.Fatalf("writes = %+v, want one update carrying the checked version", writer.writes)
	}
}

func TestExtensionWrite__DeletesThroughTheExecutor(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)

	ref := ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: "entry-one"}
	if failure := server.delete(context.Background(), extensionObjectType(), ref, "7"); failure != nil {
		t.Fatalf("delete failed: %v", failure.Message)
	}
	if len(writer.writes) != 1 || writer.writes[0].Verb != VerbDelete || writer.writes[0].ResourceVersion != "7" {
		t.Fatalf("writes = %+v, want one delete carrying the checked version", writer.writes)
	}
}

func TestExtensionWrite__RecordsTheFailureThroughTheExecutor(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	server.source = &fakeSource{objects: []ObservedObject{{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "accepted-entry", "namespace": "kos-system", "uid": "entry-uid"},
	}}}}

	server.recordFailure(context.Background(), extensionDesired("accepted-entry"), "entry-uid",
		&Error{Code: CodeReferenceRefused, Message: "引用被拒绝"})
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want the failure result", len(writer.writes))
	}
	write := writer.writes[0]
	if write.Verb != VerbFailure || write.Placeholder != "accepted-entry" || write.Failure != CodeReferenceRefused {
		t.Fatalf("write = %+v, want the failure result on the accepted placeholder", write)
	}
}

func TestKernelWrite__StaysOnTheControlPlaneIdentity(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	recorder := server.dynamic.(*writeRecorder)

	objectType, _ := kernelType("SystemComponent")
	object := desiredObject{
		Ref:  kernelRef("SystemComponent", "", "alpha"),
		Type: objectType,
		Object: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1",
			"kind":       "SystemComponent",
			"metadata":   map[string]any{"name": "alpha"},
		}},
	}
	if failure := server.create(context.Background(), object); failure != nil {
		t.Fatalf("kernel create failed: %v", failure.Message)
	}
	if len(writer.writes) != 0 {
		t.Fatalf("executor writes = %d, want kernel writes left on the control plane", len(writer.writes))
	}
	_ = recorder
}

func TestExtensionWrite__RejectsTheResultAnnotationFromAUser(t *testing.T) {
	server := extensionServer(&fakeExtensionWriter{})
	object := extensionDesired("entry-one")
	object.Object.Object["metadata"] = map[string]any{
		"name": "entry-one", "namespace": "kos-system",
		"annotations": map[string]any{WriteFailureAnnotation: CodeReferenceRefused},
	}
	if failure := server.validateDesired(context.Background(), object); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("failure = %+v, want a refusal of the executor's result annotation", failure)
	}
}

func TestExtensionDelete__SuppliesTheVersionAReadHeld(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	server.source = &fakeSource{objects: []ObservedObject{{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "resourceVersion": "11"},
	}}}}

	ref := ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: "entry-one"}
	if failure := server.delete(context.Background(), extensionObjectType(), ref, ""); failure != nil {
		t.Fatalf("delete failed: %v", failure.Message)
	}
	if len(writer.writes) != 1 || writer.writes[0].ResourceVersion != "11" {
		t.Fatalf("writes = %+v, want the version the read held", writer.writes)
	}
}

// requestSessionKey marks the request context the executor binding must see.
type requestSessionKey struct{}

// sessionAwareWriter records whether the context still carried the request
// session when the control plane called the executor.
type sessionAwareWriter struct {
	calls   int
	saw     bool
	failure *Error
}

// Submit implements ExtensionWriter.
func (w *sessionAwareWriter) Submit(ctx context.Context, _ ExtensionWrite) (types.UID, *Error) {
	w.calls++
	w.saw = ctx.Value(requestSessionKey{}) != nil
	if w.failure != nil {
		return "", w.failure
	}
	return types.UID("entry-uid"), nil
}

// extensionWriteServer assembles a control plane that serves the desktop class.
func extensionWriteServer(writer ExtensionWriter) *Server {
	kinds := extensionKinds{
		{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry"}: {
			Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true,
		},
	}
	server, err := New(Config{
		Dynamic:           &writeRecorder{},
		Source:            &fakeSource{},
		Extensions:        kinds,
		ExtensionInstalls: fakeInstalls{install: ExtensionInstall{Identifier: "kos-dashboard", UID: "uid-1", Declaration: "sha256:abc"}},
		ExtensionWriter:   writer,
		Now:               func() time.Time { return time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		panic(err)
	}
	return server
}

// createEntryRequest posts one desktop entry through the API.
func createEntryRequest(ctx context.Context) *http.Request {
	body := `{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system"},"spec":{"title":"Files"}}`
	request := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(body))
	return request.WithContext(ctx)
}

func TestExtensionWrite__CarriesTheRequestSessionIntoTheExecutorCall(t *testing.T) {
	writer := &sessionAwareWriter{}
	server := extensionWriteServer(writer)
	ctx := context.WithValue(context.Background(), requestSessionKey{}, "verified-session")

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, createEntryRequest(ctx))

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted create", recorder.Code, recorder.Body.String())
	}
	if writer.calls != 1 || !writer.saw {
		t.Fatalf("executor calls = %d, session seen = %v; want one call carrying the request session", writer.calls, writer.saw)
	}
}

func TestExtensionWrite__KeepsTheUnauthenticatedClassWhenNoSessionIsBound(t *testing.T) {
	writer := &sessionAwareWriter{failure: &Error{
		Code: CodeUnauthenticated, Message: "扩展写入缺少已核实的会话",
		Stage: StageAuthorize, SideEffects: SideEffectsNone,
	}}
	server := extensionWriteServer(writer)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, createEntryRequest(context.Background()))

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for a write with no verified session", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), CodeUnauthenticated) {
		t.Fatalf("body = %s, want the unauthenticated code", recorder.Body.String())
	}
}

func TestOperationContext__KeepsRequestValuesAndShutdownCancellation(t *testing.T) {
	operations, stop := context.WithCancel(context.Background())
	server := &Server{operations: operations, stop: stop, timeout: time.Minute}
	request, cancelRequest := context.WithCancel(context.WithValue(context.Background(), requestSessionKey{}, "verified-session"))
	ctx, cancel := server.operationContext(request)
	defer cancel()

	if ctx.Value(requestSessionKey{}) != "verified-session" {
		t.Fatal("the operation context lost the request session")
	}
	cancelRequest()
	if ctx.Err() != nil {
		t.Fatal("a client disconnect canceled accepted work")
	}
	stop()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("process shutdown did not cancel accepted work")
	}
}

func TestExtensionDelete__CarriesTheRequestSessionIntoTheExecutorCall(t *testing.T) {
	writer := &sessionAwareWriter{}
	server := extensionWriteServer(writer)
	server.source = &fakeSource{objects: []ObservedObject{{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "resourceVersion": "7"},
	}}}}
	ctx := context.WithValue(context.Background(), requestSessionKey{}, "verified-session")
	request := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/DesktopEntry/entry-one?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system", nil)
	request.Header.Set("If-Match", "7")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request.WithContext(ctx))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted delete", recorder.Code, recorder.Body.String())
	}
	if writer.calls != 1 || !writer.saw {
		t.Fatalf("executor calls = %d, session seen = %v; want one call carrying the request session", writer.calls, writer.saw)
	}
}
