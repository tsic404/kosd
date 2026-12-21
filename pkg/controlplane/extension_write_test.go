package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
)

// fakeExtensionWriter records the writes the control plane routes to the
// executor identity (ADR-048).
type fakeExtensionWriter struct {
	mu             sync.Mutex
	writes         []ExtensionWrite
	uid            types.UID
	rv             string
	failure        *Error
	submit         func(ExtensionWrite) (types.UID, *Error)
	onSubmit       func(write ExtensionWrite, uid types.UID)
	blockVerb      Verb
	entered        chan struct{}
	release        chan struct{}
	enterOnce      sync.Once
	recovered      []ExtensionWrite
	recoverFound   bool
	recoverFailure *Error
	recoverRV      string
}

// SubmitResult implements ExtensionWriteResultWriter so the admission path
// receives the confirmed submission version it binds into the stage
// (KOSD-C-105).
func (w *fakeExtensionWriter) SubmitResult(ctx context.Context, write ExtensionWrite) (ExtensionWriteResult, *Error) {
	uid, failure := w.Submit(ctx, write)
	resourceVersion := w.rv
	if resourceVersion == "" && failure == nil {
		resourceVersion = "1"
	}
	return ExtensionWriteResult{UID: uid, ResourceVersion: resourceVersion}, failure
}

// Submit implements ExtensionWriter. When entered/release are set, the call
// signals that the executor started and blocks until the test releases it.
func (w *fakeExtensionWriter) Submit(_ context.Context, write ExtensionWrite) (types.UID, *Error) {
	w.mu.Lock()
	w.writes = append(w.writes, write)
	w.mu.Unlock()
	if w.blockVerb == "" || w.blockVerb == write.Verb {
		if w.entered != nil {
			w.enterOnce.Do(func() { close(w.entered) })
		}
		if w.release != nil {
			<-w.release
		}
	}
	uid, failure := w.uid, w.failure
	if w.submit != nil {
		uid, failure = w.submit(write)
	}
	if w.onSubmit != nil && (failure == nil || failure.SideEffects == SideEffectsUnknown) {
		w.onSubmit(write, uid)
	}
	return uid, failure
}

func (w *fakeExtensionWriter) writesFor(verb Verb) []ExtensionWrite {
	w.mu.Lock()
	defer w.mu.Unlock()
	var matches []ExtensionWrite
	for _, write := range w.writes {
		if write.Verb == verb {
			matches = append(matches, write)
		}
	}
	return matches
}

func (w *fakeExtensionWriter) snapshotWrites() []ExtensionWrite {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]ExtensionWrite(nil), w.writes...)
}

func (w *fakeExtensionWriter) RecoverWrite(_ context.Context, write ExtensionWrite) (types.UID, *Error, bool) {
	w.recovered = append(w.recovered, write)
	return w.uid, w.recoverFailure, w.recoverFound
}

// RecoverWriteState reports the executor's explicit claim state including the
// confirmed submission version (KOSD-C-105).
func (w *fakeExtensionWriter) RecoverWriteState(_ context.Context, write ExtensionWrite) (ExtensionWriteRecoveryState, error) {
	w.recovered = append(w.recovered, write)
	if !w.recoverFound {
		return ExtensionWriteRecoveryState{State: WriteRecoveryUnclaimed}, nil
	}
	if w.recoverFailure != nil {
		if w.recoverFailure.SideEffects == SideEffectsUnknown {
			return ExtensionWriteRecoveryState{State: WriteRecoveryClaimed, Failure: w.recoverFailure}, nil
		}
		return ExtensionWriteRecoveryState{State: WriteRecoveryConfirmed, Failure: w.recoverFailure}, nil
	}
	resourceVersion := w.recoverRV
	if resourceVersion == "" {
		resourceVersion = "1"
	}
	return ExtensionWriteRecoveryState{
		State: WriteRecoveryConfirmed, UID: w.uid, ResourceVersion: resourceVersion,
	}, nil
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
	placeholder := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "accepted-entry", "namespace": "kos-system", "uid": "entry-uid"},
	}}
	recorder := server.dynamic.(*writeRecorder)
	recorder.setCurrent(placeholder)
	server.source = &fakeSource{objects: []ObservedObject{{Object: placeholder.Object}}}
	writer.onSubmit = func(write ExtensionWrite, _ types.UID) {
		if write.Verb != VerbFailure {
			return
		}
		annotated := placeholder.DeepCopy()
		annotated.SetAnnotations(map[string]string{WriteFailureAnnotation: write.Failure})
		recorder.setCurrent(annotated)
	}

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

type fakeAdmission struct {
	mu        sync.Mutex
	admitted  map[string]bool
	err       error
	batchErr  error
	lookupErr error
	resultErr error
	calls     [][2]string
	leases    map[string]*fakeLease
	batches   map[string]UserWriteBatchRecord
	order     []string
	done      []string
	pending   []UserWriteRecord
	finished  []string
}

func (f *fakeAdmission) AdmitUserWrite(_ context.Context, installationUID, namespace string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, [2]string{installationUID, namespace})
	if f.err != nil {
		return false, f.err
	}
	return f.admitted[installationUID+"/"+namespace], nil
}

func (f *fakeAdmission) BeginUserWrite(_ context.Context, installationUID, namespace string, descriptor UserWriteDescriptor) (UserWriteLease, bool, error) {
	leases, admitted, err := f.BeginUserWrites(context.Background(), installationUID,
		[]UserWriteBatchItem{{Namespace: namespace, Descriptor: descriptor}})
	if err != nil || !admitted || len(leases) == 0 {
		return nil, admitted, err
	}
	return leases[0], true, nil
}

func (f *fakeAdmission) BeginUserWrites(_ context.Context, installationUID string, items []UserWriteBatchItem) ([]UserWriteLease, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.batchErr != nil {
		return nil, false, f.batchErr
	}
	if f.err != nil {
		return nil, false, f.err
	}
	for _, item := range items {
		f.calls = append(f.calls, [2]string{installationUID, item.Namespace})
		if !f.admitted[installationUID+"/"+item.Namespace] {
			return nil, false, nil
		}
	}
	if f.leases == nil {
		f.leases = map[string]*fakeLease{}
	}
	leases := make([]UserWriteLease, 0, len(items))
	for _, item := range items {
		descriptor := item.Descriptor
		index := len(f.order) + 1
		stage := UserWriteStageDispatchIntent
		if descriptor.Staged {
			stage = UserWriteStagePlaceholderIntent
		}
		lease := &fakeLease{
			admission: f, key: installationUID + "/" + item.Namespace,
			id: "lease-" + strconv.Itoa(index), writeID: "write-" + strconv.Itoa(index),
			record: UserWriteRecord{
				ID: leaseID(index), InstallationUID: installationUID, Namespace: item.Namespace,
				Operation: descriptor.Operation, Type: descriptor.Type, Ref: descriptor.Ref,
				RecoveryPlan: descriptor.RecoveryPlan, Stage: stage, StagePlan: descriptor.StagePlan,
				ResultID: descriptor.ResultID, AccountID: descriptor.AccountID,
				SessionHash: descriptor.SessionHash, RequestKey: descriptor.RequestKey,
				CreateMode: descriptor.CreateMode,
				BatchKey:   descriptor.BatchKey,
				WriteID:    "write-" + strconv.Itoa(index),
			},
		}
		f.leases[lease.id] = lease
		f.order = append(f.order, lease.id)
		leases = append(leases, lease)
	}
	f.refreshLocked()
	return leases, true, nil
}

// BeginUserWriteBatch persists the whole batch plan atomically, as the real
// admission store does, so a retry resolves only through the original batch
// record (KOSD-C-105, KOSD-C-128).
func (f *fakeAdmission) BeginUserWriteBatch(_ context.Context, batch UserWriteBatchDescriptor) ([]UserWriteLease, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.batchErr != nil {
		return nil, false, f.batchErr
	}
	if f.err != nil {
		return nil, false, f.err
	}
	for _, item := range batch.Items {
		f.calls = append(f.calls, [2]string{batch.InstallationUID, item.Namespace})
		if !f.admitted[batch.InstallationUID+"/"+item.Namespace] {
			return nil, false, nil
		}
	}
	if f.batches == nil {
		f.batches = map[string]UserWriteBatchRecord{}
	}
	if _, exists := f.batches[batch.Key]; exists {
		return nil, false, ErrUserWriteAlreadyAdmitted
	}
	f.batches[batch.Key] = UserWriteBatchRecord{
		Key: batch.Key, InstallationUID: batch.InstallationUID,
		AccountID: batch.AccountID, SessionHash: batch.SessionHash, Plan: batch.Plan,
		State: UserWriteBatchAccepted,
	}
	leases := f.beginLocked(batch.InstallationUID, batch.Items)
	return leases, true, nil
}

func (f *fakeAdmission) UserWriteBatch(_ context.Context, key string) (UserWriteBatchRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return UserWriteBatchRecord{}, false, f.lookupErr
	}
	batch, found := f.batches[key]
	return batch, found, nil
}

func (f *fakeAdmission) UserWriteBatchWrites(_ context.Context, key string) ([]UserWriteRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return nil, f.lookupErr
	}
	var records []UserWriteRecord
	for _, id := range f.order {
		lease := f.leases[id]
		if lease != nil && lease.record.BatchKey == key {
			records = append(records, lease.record)
		}
	}
	return records, nil
}

func (f *fakeAdmission) beginLocked(installationUID string, items []UserWriteBatchItem) []UserWriteLease {
	if f.leases == nil {
		f.leases = map[string]*fakeLease{}
	}
	leases := make([]UserWriteLease, 0, len(items))
	for _, item := range items {
		descriptor := item.Descriptor
		index := len(f.order) + 1
		stage := UserWriteStageDispatchIntent
		if descriptor.Staged {
			stage = UserWriteStagePlaceholderIntent
		}
		lease := &fakeLease{
			admission: f, key: installationUID + "/" + item.Namespace,
			id: "lease-" + strconv.Itoa(index), writeID: "write-" + strconv.Itoa(index),
			record: UserWriteRecord{
				ID: leaseID(index), InstallationUID: installationUID, Namespace: item.Namespace,
				Operation: descriptor.Operation, Type: descriptor.Type, Ref: descriptor.Ref,
				RecoveryPlan: descriptor.RecoveryPlan, Stage: stage, StagePlan: descriptor.StagePlan,
				ResultID: descriptor.ResultID, AccountID: descriptor.AccountID,
				SessionHash: descriptor.SessionHash, RequestKey: descriptor.RequestKey,
				CreateMode: descriptor.CreateMode, BatchKey: descriptor.BatchKey,
				WriteID: "write-" + strconv.Itoa(index),
			},
		}
		f.leases[lease.id] = lease
		f.order = append(f.order, lease.id)
		leases = append(leases, lease)
	}
	f.refreshLocked()
	return leases
}

func (f *fakeAdmission) UserWriteResult(_ context.Context, resultID string) (UserWriteRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resultErr != nil {
		return UserWriteRecord{}, false, f.resultErr
	}
	if resultID == "" {
		return UserWriteRecord{}, false, nil
	}
	for _, lease := range f.leases {
		if lease != nil && lease.record.ResultID == resultID {
			return lease.record, true, nil
		}
	}
	return UserWriteRecord{}, false, nil
}

func (f *fakeAdmission) UserWriteRequest(_ context.Context, requestKey string) (UserWriteRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return UserWriteRecord{}, false, f.lookupErr
	}
	if requestKey == "" {
		return UserWriteRecord{}, false, nil
	}
	for _, lease := range f.leases {
		if lease != nil && lease.record.RequestKey == requestKey {
			return lease.record, true, nil
		}
	}
	return UserWriteRecord{}, false, nil
}

func (f *fakeAdmission) PendingUserWrites(_ context.Context, installUID, namespace string) ([]UserWriteRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshLocked()
	var records []UserWriteRecord
	for _, record := range f.pending {
		if record.InstallationUID == installUID && record.Namespace == namespace {
			records = append(records, record)
		}
	}
	return records, nil
}

func (f *fakeAdmission) UserWrite(_ context.Context, id string) (UserWriteLease, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	lease, found := f.leases[id]
	if !found || lease == nil {
		return nil, false, nil
	}
	return lease, true, nil
}

func (f *fakeAdmission) refreshLocked() {
	f.pending = f.pending[:0]
	for _, id := range f.order {
		lease := f.leases[id]
		if lease == nil || lease.record.FinishedAt != nil {
			continue
		}
		f.pending = append(f.pending, lease.record)
	}
}

func leaseID(index int) string { return "lease-" + strconv.Itoa(index) }

type fakeLease struct {
	admission *fakeAdmission
	key       string
	id        string
	writeID   string
	record    UserWriteRecord
}

func (l *fakeLease) ID() string { return l.id }

func (l *fakeLease) WriteID() string {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	return l.record.WriteID
}

func (l *fakeLease) Current(context.Context) (UserWriteRecord, bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	return l.record, true, nil
}

func (l *fakeLease) PreparePlaceholder(_ context.Context, plan string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStagePlaceholderIntent || l.record.StagePlan != "" || l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.StagePlan = plan
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) ConfirmPlaceholder(_ context.Context, writeID, uid, resourceVersion string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStagePlaceholderIntent || l.record.WriteID != writeID ||
		l.record.StagePlan == "" || l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.Stage = UserWriteStagePlaceholderConfirmed
	l.record.PlaceholderUID = uid
	l.record.PlaceholderResourceVersion = resourceVersion
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) PrepareFormalization(_ context.Context, plan string) (string, bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStagePlaceholderConfirmed || l.record.FinishedAt != nil {
		return "", false, nil
	}
	next := l.record.WriteID + "-formal"
	l.record.Stage = UserWriteStageFormalizationIntent
	l.record.WriteID = next
	l.record.StagePlan = plan
	l.admission.refreshLocked()
	return next, true, nil
}

func (l *fakeLease) ConfirmFormalization(_ context.Context, writeID string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStageFormalizationIntent || l.record.WriteID != writeID ||
		l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.Stage = UserWriteStageFormalizationConfirmed
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) ConfirmOwnership(_ context.Context, fromStage string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != fromStage || l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.Stage = UserWriteStageOwnershipConfirmed
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) PrepareDispatch(_ context.Context, plan string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStageDispatchIntent || l.record.StagePlan != "" || l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.StagePlan = plan
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) ConfirmDispatch(_ context.Context, writeID, resultUID, resultRV string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStageDispatchIntent || l.record.WriteID != writeID ||
		l.record.StagePlan == "" || l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.Stage = UserWriteStageDispatchConfirmed
	l.record.ResultUID = resultUID
	l.record.ResultResourceVersion = resultRV
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) PrepareFailure(_ context.Context, stage, writeID, code, message, resultID, targetUID, targetRV string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != stage || l.record.WriteID != writeID || l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.Stage = UserWriteStageFailedIntent
	l.record.FailureCode = code
	l.record.FailureMessage = message
	l.record.FailureResultID = resultID
	l.record.PlaceholderUID = targetUID
	l.record.PlaceholderResourceVersion = targetRV
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) ConfirmFailure(_ context.Context, resultID string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != UserWriteStageFailedIntent || l.record.FailureResultID != resultID ||
		l.record.FinishedAt != nil {
		return false, nil
	}
	l.record.Stage = UserWriteStageFailedConfirmed
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) Finish(_ context.Context, stage string) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if l.record.Stage != stage || l.record.FinishedAt != nil {
		return false, nil
	}
	at := time.Now()
	l.record.Stage = UserWriteStageFinished
	l.record.FinishedAt = &at
	l.admission.finished = append(l.admission.finished, l.id)
	l.admission.done = append(l.admission.done, l.key)
	l.admission.refreshLocked()
	return true, nil
}

func (l *fakeLease) Abandon(context.Context) (bool, error) {
	l.admission.mu.Lock()
	defer l.admission.mu.Unlock()
	if (l.record.Stage != UserWriteStagePlaceholderIntent && l.record.Stage != UserWriteStageDispatchIntent) ||
		l.record.StagePlan != "" || l.record.FinishedAt != nil {
		return false, nil
	}
	at := time.Now()
	l.record.Stage = UserWriteStageFinished
	l.record.FinishedAt = &at
	l.admission.finished = append(l.admission.finished, l.id)
	l.admission.done = append(l.admission.done, l.key)
	l.admission.refreshLocked()
	return true, nil
}

type recordedOwnership struct {
	mu      sync.Mutex
	records []AuditRecord
}

func (r *recordedOwnership) RecordOwnership(_ context.Context, record AuditRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.records {
		if existing.ObjectUID == record.ObjectUID && record.ObjectUID != "" {
			return nil
		}
	}
	r.records = append(r.records, record)
	return nil
}

func (r *recordedOwnership) OwnershipEvidence(_ context.Context, uid string) ([]AuditRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var matches []AuditRecord
	for _, record := range r.records {
		if record.ObjectUID == uid {
			matches = append(matches, record)
		}
	}
	return matches, nil
}

type fixedGrantAuthorizer struct {
	grant Grant
}

func (a fixedGrantAuthorizer) Decide(context.Context, Request) (Grant, error) {
	return a.grant, nil
}

type admissionSource struct {
	mu      sync.Mutex
	objects []ObservedObject
}

func (s *admissionSource) List(_ context.Context, objectType ObjectType, namespace string) ([]ObservedObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	listed := make([]ObservedObject, 0, len(s.objects))
	for _, object := range s.objects {
		if text(object.Object["kind"]) != objectType.Kind {
			continue
		}
		if namespace != "" && nestedText(object.Object, "metadata", "namespace") != namespace {
			continue
		}
		listed = append(listed, object)
	}
	return listed, nil
}

func (s *admissionSource) Get(_ context.Context, objectType ObjectType, namespace, name string) (ObservedObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, object := range s.objects {
		if text(object.Object["kind"]) == objectType.Kind &&
			nestedText(object.Object, "metadata", "name") == name &&
			(namespace == "" || nestedText(object.Object, "metadata", "namespace") == namespace) {
			return object, nil
		}
	}
	return ObservedObject{}, apierrors.NewNotFound(schema.GroupResource{Group: objectType.Group, Resource: objectType.Resource}, name)
}

func (s *admissionSource) replace(object *unstructured.Unstructured) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for index := range s.objects {
		if nestedText(s.objects[index].Object, "metadata", "name") == object.GetName() {
			s.objects[index] = ObservedObject{Object: object.DeepCopy().Object, ObservedAt: time.Now()}
			return
		}
	}
	s.objects = append(s.objects, ObservedObject{Object: object.DeepCopy().Object, ObservedAt: time.Now()})
}

func (s *admissionSource) remove(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.objects[:0]
	for _, object := range s.objects {
		if nestedText(object.Object, "metadata", "name") != name {
			kept = append(kept, object)
		}
	}
	s.objects = kept
}

func desktopAdmissionServer(writer ExtensionWriter, admission UserWriteAdmission, ownership OwnershipRecorder, grant Grant, objects ...ObservedObject) *Server {
	kinds := extensionKinds{
		{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry"}: {
			Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true,
		},
	}
	recorder := &writeRecorder{}
	source := &admissionSource{objects: append([]ObservedObject(nil), objects...)}
	if len(objects) > 0 {
		recorder.current = &unstructured.Unstructured{Object: objects[0].Object}
	}
	server, err := New(Config{
		Dynamic:            recorder,
		Source:             source,
		Extensions:         kinds,
		ExtensionInstalls:  fakeInstalls{install: ExtensionInstall{Identifier: "kos-dashboard", UID: "uid-1", Declaration: "sha256:abc"}},
		ExtensionWriter:    writer,
		Authorizer:         fixedGrantAuthorizer{grant: grant},
		Ownership:          ownership,
		UserWriteAdmission: admission,
		Now:                func() time.Time { return time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		panic(err)
	}
	if fake, ok := writer.(*fakeExtensionWriter); ok {
		var effectMu sync.Mutex
		fake.onSubmit = func(write ExtensionWrite, uid types.UID) {
			effectMu.Lock()
			defer effectMu.Unlock()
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
				recorder.setCurrent(object)
				source.replace(object)
			case VerbUpdate:
				object := (&unstructured.Unstructured{Object: write.Object}).DeepCopy()
				object.SetName(write.Ref.Name)
				object.SetNamespace(write.Ref.Namespace)
				if current, err := server.dynamic.Resource(schema.GroupVersionResource{}).Namespace(write.Ref.Namespace).Get(context.Background(), write.Ref.Name, metav1.GetOptions{}); err == nil {
					object.SetUID(current.GetUID())
					previous, _, _ := unstructured.NestedString(current.Object, "metadata", "resourceVersion")
					next, _ := strconv.Atoi(previous)
					object.SetResourceVersion(strconv.Itoa(next + 1))
				}
				recorder.setCurrent(object)
				source.replace(object)
			case VerbDelete:
				recorder.setCurrent(nil)
				source.remove(write.Ref.Name)
			case VerbFailure:
				current, ok := source.Get(context.Background(), write.Type, write.Ref.Namespace, write.Ref.Name)
				if ok != nil {
					return
				}
				object := (&unstructured.Unstructured{Object: current.Object}).DeepCopy()
				annotations := object.GetAnnotations()
				if annotations == nil {
					annotations = map[string]string{}
				}
				annotations[WriteFailureAnnotation] = write.Failure
				if write.WriteID != "" {
					annotations[WriteFailureResultAnnotation] = write.WriteID
				}
				object.SetAnnotations(annotations)
				recorder.setCurrent(object)
				source.replace(object)
			}
		}
	}
	return server
}

// TestDesktopEntryAdmissionFence__BlocksNewUserWritesUntilNamespaceGateOpens
// covers KOSD-C-128: a closed or unknown fence pauses create, update, delete
// and apply with retryable 503 desktop_entry_cutover_pending without calling
// the executor; opening the namespace admits them.
func TestDesktopEntryAdmissionFence__BlocksNewUserWritesUntilNamespaceGateOpens(t *testing.T) {
	stored := ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "uid": "entry-uid", "resourceVersion": "7"},
		"spec":       map[string]any{"title": "Files", "owner": "owner"},
	}}
	grant := Grant{Actor: "owner", AccountID: "acct-1", Role: "Owner", SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard"}

	writer := &fakeExtensionWriter{uid: "created-uid"}
	admission := &fakeAdmission{admitted: map[string]bool{}}
	server := desktopAdmissionServer(writer, admission, nil, grant, stored)
	defer server.Close()

	assertPending := func(name string, request *http.Request) {
		t.Helper()
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status = %d (%s), want 503", name, recorder.Code, recorder.Body.String())
		}
		if !strings.Contains(recorder.Body.String(), CodeDesktopEntryCutoverPending) ||
			!strings.Contains(recorder.Body.String(), `"retryable":true`) ||
			!strings.Contains(recorder.Body.String(), `"sideEffects":"none"`) {
			t.Fatalf("%s body = %s, want retryable desktop_entry_cutover_pending with no side effects", name, recorder.Body.String())
		}
	}

	// Create on a new name.
	createReq := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-two","namespace":"kos-system"},"spec":{"title":"Notes"}}`))
	assertPending("create", createReq)

	// Update on an existing entry.
	updateReq := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/DesktopEntry/entry-one?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system","resourceVersion":"7"},"spec":{"title":"Files Updated"}}`))
	updateReq.Header.Set("If-Match", "7")
	assertPending("update", updateReq)

	// Delete on an existing entry.
	deleteReq := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/DesktopEntry/entry-one?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system", nil)
	deleteReq.Header.Set("If-Match", "7")
	assertPending("delete", deleteReq)

	// Apply set containing a DesktopEntry.
	applyBody := `{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-three","namespace":"kos-system"},"spec":{"title":"Mail"}}]}`
	applyReq := httptest.NewRequest(http.MethodPost, "/api/v1/apply-requests", bytes.NewBufferString(applyBody))
	assertPending("apply", applyReq)

	if len(writer.writes) != 0 {
		t.Fatalf("closed fence submitted %d writes, want zero", len(writer.writes))
	}

	// Opening another namespace does not open kos-system.
	admission.admitted["uid-1/other-ns"] = true
	assertPending("other namespace open", httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-two","namespace":"kos-system"},"spec":{"title":"Notes"}}`)))

	// Opening kos-system admits the create.
	admission.admitted["uid-1/kos-system"] = true
	openReq := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-two","namespace":"kos-system"},"spec":{"title":"Notes"}}`))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, openReq)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("open create = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	waitUntil(t, "the staged create to formalize", func() bool {
		writes := writer.snapshotWrites()
		return len(writes) == 2 && writes[0].Verb == VerbCreate && writes[1].Verb == VerbUpdate
	})
}

// TestDesktopEntryOwnershipEvidence__RecordedOnlyOnConfirmedMatchingFirstCreate
// covers KOSD-C-139: desktop_entry_owner_recorded is written with the immutable
// actorAccountId and storage-assigned UID only when a new formal DesktopEntry
// lands with spec.owner matching the actor—never on updates, failed creates or
// actor/owner mismatches.
func TestDesktopEntryOwnershipEvidence__RecordedOnlyOnConfirmedMatchingFirstCreate(t *testing.T) {
	grant := Grant{Actor: "alice", AccountID: "11111111-1111-4111-8111-111111111111", Role: "Owner", SessionHash: "session-alice", Owner: "alice", Extension: "kos-dashboard"}
	ownership := &recordedOwnership{}
	writer := &fakeExtensionWriter{uid: "entry-uid-1"}
	server := desktopAdmissionServer(writer, nil, ownership, grant)
	defer server.Close()

	// Confirmed create records structured ownership evidence.
	req := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system"},"spec":{"title":"Files"}}`))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("create status = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	if len(ownership.records) != 1 {
		t.Fatalf("ownership records = %d, want one", len(ownership.records))
	}
	record := ownership.records[0]
	if record.Verb != "desktop_entry_owner_recorded" || record.Result != ResultAccepted ||
		record.Actor != "alice" || record.ActorAccountID != grant.AccountID ||
		record.ObjectUID != "entry-uid-1" || record.ObjectGroup != DesktopEntryEvidenceGroup ||
		record.ObjectResource != DesktopEntryEvidenceResource ||
		record.ObjectNamespace != "kos-system" || record.ObjectName != "entry-one" ||
		record.Executor != ExtensionExecutorIdentity {
		t.Fatalf("ownership record = %+v, want complete KOSD-C-139 evidence", record)
	}

	// Update does not emit or overwrite ownership evidence.
	stored := ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "uid": "entry-uid-1", "resourceVersion": "7"},
		"spec":       map[string]any{"title": "Files", "owner": "alice"},
	}}
	server.source = &fakeSource{objects: []ObservedObject{stored}}
	server.dynamic.(*writeRecorder).current = &unstructured.Unstructured{Object: stored.Object}
	updateReq := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/DesktopEntry/entry-one?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system","resourceVersion":"7"},"spec":{"title":"Files 2","owner":"alice"}}`))
	updateReq.Header.Set("If-Match", "7")
	recorder = httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, updateReq)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("update status = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	if len(ownership.records) != 1 {
		t.Fatalf("update emitted ownership records = %d, want still 1", len(ownership.records))
	}

	// A create whose spec.owner does not match the actor emits no evidence.
	mismatchGrant := Grant{Actor: "alice", AccountID: grant.AccountID, Role: "Owner", SessionHash: grant.SessionHash, Owner: "bob", Extension: "kos-dashboard"}
	mismatchOwnership := &recordedOwnership{}
	mismatchServer := desktopAdmissionServer(&fakeExtensionWriter{uid: "entry-uid-2"}, nil, mismatchOwnership, mismatchGrant)
	defer mismatchServer.Close()
	recorder = httptest.NewRecorder()
	mismatchServer.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-two","namespace":"kos-system"},"spec":{"title":"Files"}}`)))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("mismatch create = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	if len(mismatchOwnership.records) != 0 {
		t.Fatalf("mismatched actor/owner emitted %+v, want none", mismatchOwnership.records)
	}

	// A failed create emits no evidence.
	failedOwnership := &recordedOwnership{}
	failedServer := desktopAdmissionServer(&fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "unavailable", Stage: StageApply,
		Retryable: true, SideEffects: SideEffectsNone,
	}}, nil, failedOwnership, grant)
	defer failedServer.Close()
	recorder = httptest.NewRecorder()
	failedServer.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-three","namespace":"kos-system"},"spec":{"title":"Files"}}`)))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("failed create = %d, want 503", recorder.Code)
	}
	if len(failedOwnership.records) != 0 {
		t.Fatalf("failed create emitted %+v, want none", failedOwnership.records)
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

// TestDesktopEntryAdmission__ApplyHoldsLeaseUntilExecutionFinishes covers
// KOSD-C-128: an accepted ordinary DesktopEntry write keeps its admission
// lease held while the executor is still working, and releases it once the
// write reaches its terminal state.
func TestDesktopEntryAdmission__ApplyHoldsLeaseUntilExecutionFinishes(t *testing.T) {
	grant := Grant{Actor: "owner", AccountID: "acct-1", Role: "Owner", SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard"}
	writer := &fakeExtensionWriter{
		uid: "entry-uid", blockVerb: VerbUpdate,
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, grant)
	defer server.Close()

	body := `{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-apply","namespace":"kos-system"},"spec":{"title":"Mail"}}]}`
	response := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", []byte(body))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	select {
	case <-writer.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("apply execution never reached the executor")
	}
	admission.mu.Lock()
	doneBefore := append([]string(nil), admission.done...)
	admission.mu.Unlock()
	if len(doneBefore) != 0 {
		t.Fatalf("lease finished before the write reached its terminal state: done=%v", doneBefore)
	}
	close(writer.release)
	waitUntil(t, "the apply lease to finish", func() bool {
		admission.mu.Lock()
		defer admission.mu.Unlock()
		return len(admission.done) == 1 && admission.done[0] == "uid-1/kos-system"
	})
}

// TestDesktopEntryAdmission__CreateReleasesLeaseWhenTheRequestEnds covers
// KOSD-C-128: an ordinary create returns its accepted placeholder reference
// before formalization and releases its admission lease only after the write
// reaches its terminal state.
func TestDesktopEntryAdmission__CreateReleasesLeaseWhenTheRequestEnds(t *testing.T) {
	grant := Grant{Actor: "owner", AccountID: "acct-1", Role: "Owner", SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard"}
	writer := &fakeExtensionWriter{uid: "created-uid"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, grant)
	defer server.Close()

	request := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system",
		strings.NewReader(`{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system"},"spec":{"title":"Notes"}}`))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("create status = %d (%s), want 202", recorder.Code, recorder.Body.String())
	}
	waitUntil(t, "the create lease to finish", func() bool {
		admission.mu.Lock()
		defer admission.mu.Unlock()
		return len(admission.done) == 1 && admission.done[0] == "uid-1/kos-system"
	})
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.done) != 1 || admission.done[0] != "uid-1/kos-system" {
		t.Fatalf("create leases done = %v, want one finished lease", admission.done)
	}
}

// TestDesktopEntryAdmission__ApplyUnknownStaysPendingUntilRecoveryConfirms
// covers KOSD-C-128: an apply update whose executor answer is unknown does not
// finish its drain lease; the persisted object/operation/dispatch binding lets
// recovery settle the original lease only after the executor's retained answer
// is confirmed.
func TestDesktopEntryAdmission__ApplyUnknownStaysPendingUntilRecoveryConfirms(t *testing.T) {
	grant := Grant{Actor: "owner", AccountID: "acct-1", Role: "Owner", SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard"}
	unknown := &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方写入结果未知", Stage: StageApply,
		Retryable: true, SideEffects: SideEffectsUnknown,
	}
	writer := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbUpdate {
			return "", unknown
		}
		return "entry-uid", nil
	}}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, grant, ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-unknown", "namespace": "kos-system", "uid": "entry-uid", "resourceVersion": "7"},
		"spec":       map[string]any{"title": "Files", "owner": "owner"},
	}})
	defer server.Close()

	body := `{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-unknown","namespace":"kos-system"},"spec":{"title":"Mail","owner":"owner"}}]}`
	response := routingCall(t, server, http.MethodPost, "/api/v1/apply-requests", []byte(body))
	if response.Code != http.StatusAccepted {
		t.Fatalf("apply status = %d (%s), want the accepted 202", response.Code, response.Body.String())
	}
	waitUntil(t, "the unknown admitted write to remain pending", func() bool {
		admission.mu.Lock()
		defer admission.mu.Unlock()
		return len(admission.pending) == 1 && admission.pending[0].StagePlan != "" &&
			len(admission.done) == 0 && len(writer.snapshotWrites()) == 1
	})
	admission.mu.Lock()
	record := admission.pending[0]
	admission.mu.Unlock()
	if record.Operation != "update" || record.Stage != UserWriteStageDispatchIntent ||
		record.StagePlan == "" ||
		record.Ref.Name != "entry-unknown" ||
		record.Type.Group != "desktop.kos.tsic.top" || record.WriteID == "" {
		t.Fatalf("pending admitted record = %+v (writes=%+v), want the update operation, object, dispatch plan and write ID", record, writer.snapshotWrites())
	}
	if writes := writer.snapshotWrites(); len(writes) != 1 || writes[0].WriteID != record.WriteID ||
		writes[0].Verb != VerbUpdate {
		t.Fatalf("executor writes = %+v, want one update with the admitted write ID %q", writes, record.WriteID)
	}

	// Recovery cannot settle the lease while the executor still reports the
	// same answer unknown.
	writer.recoverFound = true
	writer.recoverFailure = unknown
	confirmed, err := server.RecoverAdmittedWrite(context.Background(), record)
	if err != nil || confirmed {
		t.Fatalf("recover with unknown answer = (%v, %v), want unconfirmed", confirmed, err)
	}
	admission.mu.Lock()
	pendingAfterUnknown := len(admission.pending)
	finishedAfterUnknown := len(admission.finished)
	admission.mu.Unlock()
	if pendingAfterUnknown != 1 || finishedAfterUnknown != 0 {
		t.Fatalf("unknown recovery cleared the lease: pending=%d finished=%d", pendingAfterUnknown, finishedAfterUnknown)
	}
	if len(writer.recovered) != 1 || writer.recovered[0].WriteID != record.WriteID ||
		writer.recovered[0].Verb != VerbUpdate || writer.recovered[0].Ref.Name != record.Ref.Name {
		t.Fatalf("recovery queries = %+v, want the admitted write's full binding", writer.recovered)
	}

	// The confirmed terminal answer settles only the original lease.
	writer.recoverFailure = nil
	confirmed, err = server.RecoverAdmittedWrite(context.Background(), record)
	if err != nil || !confirmed {
		t.Fatalf("recover with confirmed answer = (%v, %v), want confirmed", confirmed, err)
	}
	admission.mu.Lock()
	pendingAfterConfirm := len(admission.pending)
	finished := append([]string(nil), admission.finished...)
	admission.mu.Unlock()
	if pendingAfterConfirm != 0 || len(finished) != 1 || finished[0] != record.ID {
		t.Fatalf("confirmed recovery pending=%d finished=%v, want only %q finished", pendingAfterConfirm, finished, record.ID)
	}
}

// TestDesktopEntryAdmission__PlaceholderSuccessDoesNotSettleWholeWrite covers
// KOSD-C-128: a placeholder dispatch that is not the whole request's final
// stage can never settle the drain lease even when the executor confirms it.
func TestDesktopEntryAdmission__PlaceholderSuccessDoesNotSettleWholeWrite(t *testing.T) {
	identity := "plan-placeholder-only"
	plan, err := json.Marshal(UserWriteRecoveryPlan{
		PlanIdentity: identity,
		Object: map[string]any{
			"apiVersion": "desktop.kos.tsic.top/v1",
			"kind":       "DesktopEntry",
			"metadata":   map[string]any{"name": "entry-placeholder", "namespace": "kos-system"},
			"spec":       map[string]any{"title": "Mail", "owner": "owner"},
		},
		Actor: "owner", AccountID: "acct-1", Extension: "kos-dashboard",
	})
	if err != nil {
		t.Fatalf("encode recovery plan: %v", err)
	}
	placeholder := ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-placeholder", "namespace": "kos-system",
			"uid": "entry-uid", "resourceVersion": "7",
			"labels": map[string]any{
				PlaceholderLabel:     "true",
				PlaceholderPlanLabel: identity,
			},
		},
		"spec": map[string]any{},
	}}
	unknown := &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方写入结果未知", Stage: StageApply,
		Retryable: true, SideEffects: SideEffectsUnknown,
	}
	writer := &fakeExtensionWriter{uid: "entry-uid", submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbUpdate {
			return "", unknown
		}
		return "entry-uid", nil
	}}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, Grant{}, placeholder)
	defer server.Close()

	lease, admitted, err := admission.BeginUserWrite(context.Background(), "uid-1", "kos-system", UserWriteDescriptor{
		Operation: "create", Type: extensionObjectType(),
		Ref:    ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: "entry-placeholder"},
		Staged: true, RecoveryPlan: string(plan),
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("admit staged create = (%v, %v, %v)", lease, admitted, err)
	}
	planPayload, encodeFailure := encodeStagePlan(userWriteStagePlan{
		Verb: VerbCreate, Object: placeholder.Object, PlanIdentity: identity,
	})
	if encodeFailure != nil {
		t.Fatalf("encode placeholder plan: %v", encodeFailure.Message)
	}
	if ok, err := lease.PreparePlaceholder(context.Background(), planPayload); err != nil || !ok {
		t.Fatalf("prepare placeholder = (%v, %v)", ok, err)
	}
	if ok, err := lease.ConfirmPlaceholder(context.Background(), lease.WriteID(), "entry-uid", "7"); err != nil || !ok {
		t.Fatalf("confirm placeholder = (%v, %v)", ok, err)
	}
	record, found, err := lease.Current(context.Background())
	if err != nil || !found {
		t.Fatalf("read admitted write = (%v, %v)", found, err)
	}

	confirmed, err := server.RecoverAdmittedWrite(context.Background(), record)
	if err != nil || confirmed {
		t.Fatalf("unknown formalization recovery = (%v, %v), want unconfirmed", confirmed, err)
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.finished) != 0 {
		t.Fatalf("unknown formalization finished leases: %v", admission.finished)
	}
	if len(admission.pending) != 1 || admission.pending[0].Stage != UserWriteStageFormalizationIntent ||
		admission.pending[0].StagePlan == "" {
		t.Fatalf("pending after unknown formalization = %+v, want the formalization intent stage", admission.pending)
	}
}

// TestDesktopEntryAdmission__PlaceholderRestartResumesFormalizationOnce
// covers KOSD-C-128: a persisted temporary placeholder success resumes the
// one final update with the saved plan and placeholder binding, settles the
// original lease, and records the original owner evidence.
func TestDesktopEntryAdmission__PlaceholderRestartResumesFormalizationOnce(t *testing.T) {
	identity := "plan-restart-1"
	desired := map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name":      "entry-one",
			"namespace": "kos-system",
			"labels":    map[string]any{"app.kubernetes.io/managed-by": "kos-control-plane"},
		},
		"spec": map[string]any{"title": "Mail", "owner": "owner"},
	}
	plan, err := json.Marshal(UserWriteRecoveryPlan{
		PlanIdentity: identity, Object: desired,
		Actor: "owner", AccountID: "acct-1", Extension: "kos-dashboard",
	})
	if err != nil {
		t.Fatalf("encode recovery plan: %v", err)
	}
	placeholder := map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata": map[string]any{
			"name": "entry-one", "namespace": "kos-system",
			"uid": "entry-uid", "resourceVersion": "7",
			"labels": map[string]any{
				PlaceholderLabel:     "true",
				PlaceholderPlanLabel: identity,
			},
		},
		"spec": map[string]any{},
	}
	writer := &fakeExtensionWriter{uid: "entry-uid", recoverFound: true}
	ownership := &recordedOwnership{}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, ownership, Grant{},
		ObservedObject{Object: placeholder})
	defer server.Close()

	lease, admitted, err := admission.BeginUserWrite(context.Background(), "uid-1", "kos-system", UserWriteDescriptor{
		Operation: "create", Type: extensionObjectType(),
		Ref:    ObjectRef{Group: "desktop.kos.tsic.top", Kind: "DesktopEntry", Namespace: "kos-system", Name: "entry-one"},
		Staged: true, RecoveryPlan: string(plan),
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("admit staged create = (%v, %v, %v)", lease, admitted, err)
	}
	fake := lease.(*fakeLease)
	fake.admission.mu.Lock()
	fake.record.Stage = UserWriteStagePlaceholderConfirmed
	fake.record.StagePlan = "placeholder-plan"
	fake.record.PlaceholderUID = "entry-uid"
	fake.record.PlaceholderResourceVersion = "7"
	fake.admission.refreshLocked()
	record := fake.record
	fake.admission.mu.Unlock()

	confirmed, err := server.RecoverAdmittedWrite(context.Background(), record)
	if err != nil || !confirmed {
		t.Fatalf("placeholder restart recovery = (%v, %v), want confirmed", confirmed, err)
	}
	updates := writer.writesFor(VerbUpdate)
	if len(updates) != 1 {
		t.Fatalf("resumed formalization updates = %d, want exactly one", len(updates))
	}
	update := updates[0]
	if update.WriteID != record.WriteID+"-formal" || update.ResourceVersion != "7" ||
		nestedText(update.Object, "spec", "title") != "Mail" {
		t.Fatalf("resumed update = %+v, want the saved plan against the placeholder version", update)
	}
	labels, _, _ := unstructured.NestedStringMap(update.Object, "metadata", "labels")
	if labels[PlaceholderLabel] != "" {
		t.Fatalf("resumed update labels = %v, want the placeholder label removed", labels)
	}
	admission.mu.Lock()
	finished := append([]string(nil), admission.finished...)
	pending := len(admission.pending)
	admission.mu.Unlock()
	if pending != 0 || len(finished) != 1 || finished[0] != record.ID {
		t.Fatalf("resumed recovery pending=%d finished=%v, want only %q finished", pending, finished, record.ID)
	}
	if len(ownership.records) != 1 || ownership.records[0].Actor != "owner" ||
		ownership.records[0].ActorAccountID != "acct-1" ||
		ownership.records[0].ObjectUID != "entry-uid" {
		t.Fatalf("ownership records = %+v, want the recovered create evidence", ownership.records)
	}
}

// TestDesktopEntryAdmission__PreAdmissionRefusalCreatesNoLease covers
// KOSD-C-104: a delete rejected for a missing version precondition never
// reaches acceptance, so no admitted record, lease or result reference exists
// for the drain to settle.
func TestDesktopEntryAdmission__PreAdmissionRefusalCreatesNoLease(t *testing.T) {
	grant := Grant{Actor: "owner", AccountID: "acct-1", Role: "Owner", SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard"}
	writer := &fakeExtensionWriter{uid: "entry-uid"}
	admission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	server := desktopAdmissionServer(writer, admission, nil, grant, ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "uid": "entry-uid", "resourceVersion": "7"},
		"spec":       map[string]any{"title": "Files", "owner": "owner"},
	}})
	defer server.Close()

	request := httptest.NewRequest(http.MethodDelete,
		"/api/v1/resources/DesktopEntry/entry-one?apiVersion=desktop.kos.tsic.top/v1&namespace=kos-system", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("delete without precondition = %d (%s), want 400", recorder.Code, recorder.Body.String())
	}
	if writes := writer.snapshotWrites(); len(writes) != 0 {
		t.Fatalf("pre-dispatch failure submitted writes: %+v", writes)
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if len(admission.calls) != 0 || len(admission.leases) != 0 || len(admission.done) != 0 {
		t.Fatalf("pre-admission refusal created admission state: calls=%v leases=%d done=%v",
			admission.calls, len(admission.leases), admission.done)
	}
	if len(admission.pending) != 0 {
		t.Fatalf("pre-dispatch failure left pending writes: %+v", admission.pending)
	}
}

// TestDesktopEntryAdmission__UnknownWriteDoesNotRecordFailureAnnotation covers
// KOSD-C-105: an unknown write result neither projects a failure annotation
// nor commits a failure terminal; only a confirmed refusal records the failure
// result through the executor.
func TestDesktopEntryAdmission__UnknownWriteDoesNotRecordFailureAnnotation(t *testing.T) {
	grant := Grant{Actor: "owner", AccountID: "acct-1", Role: "Owner", SessionHash: "session-1", Owner: "owner", Extension: "kos-dashboard"}
	unknown := &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方写入结果未知", Stage: StageApply,
		Retryable: true, SideEffects: SideEffectsUnknown,
	}
	stored := ObservedObject{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   map[string]any{"name": "entry-one", "namespace": "kos-system", "uid": "entry-uid", "resourceVersion": "7"},
		"spec":       map[string]any{"title": "Files", "owner": "owner"},
	}}
	applyBody := []byte(`{"objects":[{"apiVersion":"desktop.kos.tsic.top/v1","kind":"DesktopEntry","metadata":{"name":"entry-one","namespace":"kos-system"},"spec":{"title":"Updated","owner":"owner"}}]}`)

	unknownWriter := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbUpdate {
			return "", unknown
		}
		return "", nil
	}}
	unknownAdmission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	unknownServer := desktopAdmissionServer(unknownWriter, unknownAdmission, nil, grant, stored)
	defer unknownServer.Close()
	response := routingCall(t, unknownServer, http.MethodPost, "/api/v1/apply-requests", applyBody)
	if response.Code != http.StatusAccepted {
		t.Fatalf("unknown apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitUntil(t, "the unknown write to remain pending", func() bool {
		unknownAdmission.mu.Lock()
		defer unknownAdmission.mu.Unlock()
		return len(unknownAdmission.pending) == 1 && unknownAdmission.pending[0].StagePlan != "" &&
			len(unknownAdmission.done) == 0 && len(unknownWriter.writesFor(VerbUpdate)) == 1
	})
	if failures := unknownWriter.writesFor(VerbFailure); len(failures) != 0 {
		t.Fatalf("unknown write recorded failure results: %+v", failures)
	}

	confirmedWriter := &fakeExtensionWriter{submit: func(write ExtensionWrite) (types.UID, *Error) {
		if write.Verb == VerbUpdate {
			return "", &Error{
				Code: CodeConflict, Message: "执行方确认目标已变化", Stage: StageApply,
				RequiresUserAction: true, SideEffects: SideEffectsNone,
			}
		}
		return "", nil
	}}
	confirmedAdmission := &fakeAdmission{admitted: map[string]bool{"uid-1/kos-system": true}}
	confirmedServer := desktopAdmissionServer(confirmedWriter, confirmedAdmission, nil, grant, stored)
	defer confirmedServer.Close()
	response = routingCall(t, confirmedServer, http.MethodPost, "/api/v1/apply-requests", applyBody)
	if response.Code != http.StatusAccepted {
		t.Fatalf("confirmed apply status = %d (%s), want 202", response.Code, response.Body.String())
	}
	waitUntil(t, "the confirmed refusal to finish", func() bool {
		confirmedAdmission.mu.Lock()
		defer confirmedAdmission.mu.Unlock()
		return len(confirmedAdmission.done) == 1
	})
	if failures := confirmedWriter.writesFor(VerbFailure); len(failures) != 0 {
		t.Fatalf("placeholder-free refusal annotated the formal target: %+v", failures)
	}
	confirmedAdmission.mu.Lock()
	defer confirmedAdmission.mu.Unlock()
	lease := confirmedAdmission.leases[confirmedAdmission.order[0]]
	if lease.record.Stage != UserWriteStageFinished || lease.record.FinishedAt == nil ||
		lease.record.FailureCode != CodeConflict {
		t.Fatalf("confirmed refusal record = %+v, want settled failed terminal with %s", lease.record, CodeConflict)
	}
}
