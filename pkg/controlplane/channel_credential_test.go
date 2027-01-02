package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// channelBearerToken is the write-only token one channel manifest submits;
// channelCredential is the canonical object persisted for delivery.
const channelBearerToken = "s3cr3t"

const channelCredential = `{"bearerToken":"s3cr3t"}`

const channelEndpoint = "https://hooks.example.test/notify"

const credentialRevisionKey = "kosd.tsic.top/credential-revision"

// fakeCredentialStore holds the credential and revision one control plane
// wrote for each channel (NOTIFY-C-10).
type fakeCredentialStore struct {
	values     map[string]string
	revisions  map[string]int64
	puts       int
	restores   int
	putErr     error
	storedErr  error
	restoreErr error
}

func newFakeCredentialStore() *fakeCredentialStore {
	return &fakeCredentialStore{values: map[string]string{}, revisions: map[string]int64{}}
}

func credentialStoreWith(channel, credential string, revision int64) *fakeCredentialStore {
	store := newFakeCredentialStore()
	store.values[channel] = credential
	store.revisions[channel] = revision
	return store
}

// Put implements notification.CredentialStore.
func (f *fakeCredentialStore) Put(ctx context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	_, restore, err := f.PutRevision(ctx, channel, credential.Reveal())
	return restore, err
}

// Configured implements notification.CredentialStore.
func (f *fakeCredentialStore) Configured(_ context.Context, channel string) (bool, error) {
	if f.storedErr != nil {
		return false, f.storedErr
	}
	return f.values[channel] != "", nil
}

// PutRevision implements ChannelCredentialStore.
func (f *fakeCredentialStore) PutRevision(_ context.Context, channel, credential string) (int64, notification.Restore, error) {
	f.puts++
	if f.putErr != nil {
		return 0, nil, f.putErr
	}
	if f.values == nil {
		f.values = map[string]string{}
	}
	if f.revisions == nil {
		f.revisions = map[string]int64{}
	}
	previous, existed := f.values[channel]
	previousRevision := f.revisions[channel]
	if existed && credential == previous {
		return previousRevision, func(context.Context) error { return nil }, nil
	}
	revision := int64(0)
	if existed {
		revision = previousRevision + 1
	} else if credential != "" {
		revision = 1
	}
	if !existed && credential == "" {
		return 0, func(context.Context) error { return nil }, nil
	}
	f.values[channel] = credential
	f.revisions[channel] = revision
	return revision, func(ctx context.Context) error {
		f.restores++
		if err := ctx.Err(); err != nil {
			return err
		}
		if f.restoreErr != nil {
			return f.restoreErr
		}
		if existed {
			f.values[channel] = previous
			f.revisions[channel] = previousRevision
		} else {
			delete(f.values, channel)
			delete(f.revisions, channel)
		}
		return nil
	}, nil
}

// Stored implements ChannelCredentialStore.
func (f *fakeCredentialStore) Stored(_ context.Context, channel string) (string, int64, bool, error) {
	if f.storedErr != nil {
		return "", 0, false, f.storedErr
	}
	credential, existed := f.values[channel]
	return credential, f.revisions[channel], existed, nil
}

// channelServer serves the notification Channel class over a fake executor.
func channelServer(store notification.CredentialStore, writer ExtensionWriter, authorizer Authorizer, source *fakeSource, recorder *writeRecorder, log *slog.Logger) *Server {
	kinds := extensionKinds{
		{Group: notification.APIGroup, Kind: notification.KindChannel}: {
			Versions: []string{notification.ObjectVersion}, Resource: notification.ResourceChannel,
		},
	}
	if source == nil {
		source = &fakeSource{}
	}
	if writer == nil {
		writer = &fakeExtensionWriter{}
	}
	if recorder == nil {
		recorder = &writeRecorder{}
	}
	server, err := New(Config{
		Dynamic:            recorder,
		Source:             source,
		Extensions:         kinds,
		ExtensionInstalls:  fakeInstalls{install: ExtensionInstall{Identifier: "kos-notification", UID: "component-uid", Declaration: "sha256:abc"}},
		ExtensionWriter:    writer,
		Authorizer:         authorizer,
		ChannelCredentials: store,
		Log:                log,
	})
	if err != nil {
		panic(err)
	}
	return server
}

// renderChannelManifest renders one channel write body.
func renderChannelManifest(name, resourceVersion string, spec, annotations map[string]any) string {
	metadata := map[string]any{"name": name}
	if resourceVersion != "" {
		metadata["resourceVersion"] = resourceVersion
	}
	if annotations != nil {
		metadata["annotations"] = annotations
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata":   metadata,
		"spec":       spec,
	})
	if err != nil {
		panic(err)
	}
	return string(body)
}

// channelSpec renders the formal webhook spec with an optional write-only
// bearer token; a nil token omits the field.
func channelSpec(endpoint string, bearerToken *string) map[string]any {
	configuration := map[string]any{"endpoint": endpoint}
	if bearerToken != nil {
		configuration["bearerToken"] = *bearerToken
	}
	return map[string]any{"type": "webhook", "configuration": configuration}
}

// channelSpecNullToken renders the approved explicit clear: bearerToken is
// present with JSON null, distinct from omitting it (NOTIFY-C-1).
func channelSpecNullToken(endpoint string) map[string]any {
	return map[string]any{
		"type": "webhook",
		"configuration": map[string]any{
			"endpoint":    endpoint,
			"bearerToken": nil,
		},
	}
}

func stringPointer(value string) *string { return &value }

// channelManifest renders one channel write body; an empty credential leaves
// the field out, as an edit that keeps the stored registration does.
func channelManifest(name, endpoint, credential, resourceVersion string) string {
	spec := channelSpec(endpoint, nil)
	if credential != "" {
		spec = channelSpec(endpoint, stringPointer(credential))
	}
	return renderChannelManifest(name, resourceVersion, spec, nil)
}

// createChannel posts one channel configuration.
func createChannel(t *testing.T, server *Server, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost,
		"/api/v1/resources/Channel?apiVersion="+notification.APIGroup+"/"+notification.ObjectVersion,
		strings.NewReader(body))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}

// updateChannel rewrites one channel configuration.
func updateChannel(t *testing.T, server *Server, name, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPut,
		"/api/v1/resources/Channel/"+name+"?apiVersion="+notification.APIGroup+"/"+notification.ObjectVersion,
		strings.NewReader(body))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}

// channelRevision reads the revision annotation one write carries.
func channelRevision(t *testing.T, object map[string]any) string {
	t.Helper()
	revision, _, err := unstructured.NestedString(object, "metadata", "annotations", credentialRevisionKey)
	if err != nil || revision == "" {
		t.Fatalf("channel revision = %q (%v), want a projected revision", revision, err)
	}
	return revision
}

// errorCodeOf reads the stable error code out of one failure answer.
func errorCodeOf(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode the failure answer %s: %v", response.Body.String(), err)
	}
	return body.Error.Code
}

// storedChannel is one channel object as the cluster holds it.
func storedChannel(endpoint, resourceVersion, revision string) map[string]any {
	return map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name": "hooks", "resourceVersion": resourceVersion,
			"annotations": map[string]any{credentialRevisionKey: revision},
		},
		"spec": map[string]any{
			"type":          "webhook",
			"configuration": map[string]any{"endpoint": endpoint},
		},
	}
}

// channelType is the notification Channel class an extension serves.
func channelType() ObjectType {
	return ObjectType{
		Group:    notification.APIGroup,
		Version:  notification.ObjectVersion,
		Kind:     notification.KindChannel,
		Resource: notification.ResourceChannel,
	}
}

func TestChannelCredentialWrite__stores_the_credential_outside_the_channel_object(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{uid: "channel-uid"}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted create", response.Code, response.Body.String())
	}
	if store.values["hooks"] != channelCredential {
		t.Fatalf("stored credential = %q, want the submitted authentication object", store.values["hooks"])
	}
	if strings.Contains(response.Body.String(), "s3cr3t") {
		t.Fatalf("the answer carries the credential: %s", response.Body.String())
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one channel object", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if _, found, _ := unstructured.NestedString(submitted, "spec", "configuration", "bearerToken"); found {
		t.Fatalf("the object carries the credential: %v", submitted)
	}
	if got := nestedText(submitted, "spec", "configuration", "endpoint"); got != channelEndpoint {
		t.Fatalf("submitted endpoint = %q, want the submitted configuration", got)
	}
	if got := channelRevision(t, submitted); got != "1" {
		t.Fatalf("revision = %q, want 1 for a channel created with a credential", got)
	}
}

func TestChannelCredentialWrite__stores_revision_zero_when_a_channel_is_created_without_a_credential(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{uid: "channel-uid"}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", channelEndpoint, "", ""))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted create", response.Code, response.Body.String())
	}
	if _, existed := store.values["hooks"]; existed {
		t.Fatalf("stored record = %q, want no credential record for a channel created without one", store.values["hooks"])
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one channel object", len(writer.writes))
	}
	if got := channelRevision(t, writer.writes[0].Object); got != "0" {
		t.Fatalf("revision = %q, want 0 for a channel created without a credential", got)
	}
}

func TestChannelCredentialWrite__rejects_a_credential_without_a_store(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := channelServer(nil, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d (%s), want the refused write", response.Code, response.Body.String())
	}
	if len(writer.writes) != 0 {
		t.Fatalf("executor writes = %d, want none: the credential had nowhere to go", len(writer.writes))
	}
}

func TestChannelCredentialWrite__restores_the_previous_registration_when_the_object_write_fails(t *testing.T) {
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 3)
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d (%s), want the retryable projection failure", response.Code, response.Body.String())
	}
	if code := errorCodeOf(t, response); code != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("error code = %q, want %q", code, CodeCredentialRevisionProjectionFailed)
	}
	if store.restores != 1 {
		t.Fatalf("restores = %d, want the previous registration put back", store.restores)
	}
	if store.values["hooks"] != `{"bearerToken":"previous"}` || store.revisions["hooks"] != 3 {
		t.Fatalf("stored record = %q revision %d, want the previous registration and revision",
			store.values["hooks"], store.revisions["hooks"])
	}
}

func TestChannelCredentialWrite__rejects_a_non_string_bearer_token(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, renderChannelManifest("hooks", "", map[string]any{
		"type": "webhook",
		"configuration": map[string]any{
			"endpoint":    channelEndpoint,
			"bearerToken": int64(7),
		},
	}, nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want the refused credential", response.Code, response.Body.String())
	}
	if store.puts != 0 || len(writer.writes) != 0 {
		t.Fatalf("puts = %d, executor writes = %d; want a refused write to touch nothing", store.puts, len(writer.writes))
	}
}

func TestChannelCredentialWrite__does_not_touch_the_store_when_the_write_is_refused(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{}
	server := channelServer(store, writer, refusingAuthorizer{err: errors.New("the declaration does not let this role write Channel")}, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d (%s), want the refused write", response.Code, response.Body.String())
	}
	if store.puts != 0 || len(writer.writes) != 0 {
		t.Fatalf("puts = %d, executor writes = %d; want a refused write to touch nothing", store.puts, len(writer.writes))
	}
}

func TestChannelCredentialWrite__keeps_the_credential_out_of_the_failure_answer_and_log(t *testing.T) {
	store := newFakeCredentialStore()
	store.putErr = errors.New(`the Secret refused the patch for {"token":"s3cr3t"}`)
	var logged bytes.Buffer
	server := channelServer(store, nil, nil, nil, nil, slog.New(slog.NewTextHandler(&logged, nil)))

	response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
	if response.Code != http.StatusBadGateway {
		t.Fatalf("status = %d (%s), want the refused credential store", response.Code, response.Body.String())
	}
	if code := errorCodeOf(t, response); code != CodeWriteFailed {
		t.Fatalf("error code = %q, want %q", code, CodeWriteFailed)
	}
	if strings.Contains(response.Body.String(), "s3cr3t") || strings.Contains(logged.String(), "s3cr3t") {
		t.Fatalf("the credential reached a surface: answer %s, log %s", response.Body.String(), logged.String())
	}
}

func TestChannelCredentialWrite__bumps_the_revision_when_an_edit_changes_the_credential(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted update", response.Code, response.Body.String())
	}
	if store.values["hooks"] != channelCredential {
		t.Fatalf("stored credential = %q, want the submitted credential", store.values["hooks"])
	}
	if store.revisions["hooks"] != 2 {
		t.Fatalf("stored revision = %d, want 2", store.revisions["hooks"])
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one channel update", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if _, found, _ := unstructured.NestedString(submitted, "spec", "configuration", "bearerToken"); found {
		t.Fatalf("the updated object carries the credential: %v", submitted)
	}
	if got := channelRevision(t, submitted); got != "2" {
		t.Fatalf("revision = %q, want 2 for the changed credential", got)
	}
}

func TestChannelCredentialWrite__keeps_the_stored_revision_when_an_edit_omits_the_credential(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "3")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 3)
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	body := renderChannelManifest("hooks", "7", channelSpec(channelEndpoint, nil), map[string]any{"example.test/note": "edited"})
	response := updateChannel(t, server, "hooks", body)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted update", response.Code, response.Body.String())
	}
	if store.puts != 0 {
		t.Fatalf("puts = %d, want an edit without a credential to leave the store alone", store.puts)
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one channel update", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if got := nestedText(submitted, "spec", "configuration", "endpoint"); got != channelEndpoint {
		t.Fatalf("submitted endpoint = %q, want the edited endpoint", got)
	}
	if got := channelRevision(t, submitted); got != "3" {
		t.Fatalf("revision = %q, want the stored revision 3", got)
	}
}

// TestChannelCredentialWrite__clears_the_credential_when_an_edit_changes_the_endpoint_without_a_token
// pins NOTIFY-C-1's implicit clear: an edited endpoint with bearerToken
// omitted must not keep the previous registration.
func TestChannelCredentialWrite__clears_the_credential_when_an_edit_changes_the_endpoint_without_a_token(t *testing.T) {
	stored := storedChannel("https://hooks.example.test/old", "7", "3")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 3)
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, "", "7"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted update", response.Code, response.Body.String())
	}
	if store.revisions["hooks"] != 4 || store.values["hooks"] != "" {
		t.Fatalf("stored record = %q revision %d, want the cleared record at revision 4",
			store.values["hooks"], store.revisions["hooks"])
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one channel update", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if got := nestedText(submitted, "spec", "configuration", "endpoint"); got != channelEndpoint {
		t.Fatalf("submitted endpoint = %q, want the edited endpoint", got)
	}
	if got := channelRevision(t, submitted); got != "4" {
		t.Fatalf("revision = %q, want 4 after clearing the credential", got)
	}
}

func TestChannelCredentialWrite__restores_the_previous_registration_when_an_edit_is_refused(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d (%s), want the retryable projection failure", response.Code, response.Body.String())
	}
	if code := errorCodeOf(t, response); code != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("error code = %q, want %q", code, CodeCredentialRevisionProjectionFailed)
	}
	if store.restores != 1 || store.values["hooks"] != `{"bearerToken":"previous"}` || store.revisions["hooks"] != 1 {
		t.Fatalf("restores = %d, record = %q revision %d; want the previous registration put back",
			store.restores, store.values["hooks"], store.revisions["hooks"])
	}
	if got := channelRevision(t, stored); got != "1" {
		t.Fatalf("stored annotation = %q, want the old revision left unchanged", got)
	}
}

func TestChannelCredentialWrite__retries_after_the_projection_failure_is_removed(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)
	body := channelManifest("hooks", channelEndpoint, channelBearerToken, "7")

	failed := updateChannel(t, server, "hooks", body)
	if failed.Code != http.StatusServiceUnavailable || errorCodeOf(t, failed) != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("failed update = %d %s, want the retryable projection failure", failed.Code, failed.Body.String())
	}
	if recorder.submitted != nil {
		t.Fatalf("the failed update landed an object: %v", recorder.submitted)
	}
	writer.failure = nil
	retried := updateChannel(t, server, "hooks", body)
	if retried.Code != http.StatusAccepted {
		t.Fatalf("retried update = %d (%s), want the accepted write", retried.Code, retried.Body.String())
	}
	if store.values["hooks"] != channelCredential || store.revisions["hooks"] != 2 {
		t.Fatalf("stored record = %q revision %d, want the new credential at revision 2",
			store.values["hooks"], store.revisions["hooks"])
	}
	if got := channelRevision(t, writer.writes[len(writer.writes)-1].Object); got != "2" {
		t.Fatalf("retried submission revision = %q, want 2", got)
	}
}

func TestChannelCredentialWrite__retries_a_create_after_the_projection_failure_is_removed(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	recorder := &writeRecorder{}
	server := channelServer(store, writer, nil, nil, recorder, nil)
	body := channelManifest("hooks", channelEndpoint, channelBearerToken, "")

	failed := createChannel(t, server, body)
	if failed.Code != http.StatusServiceUnavailable || errorCodeOf(t, failed) != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("failed create = %d %s, want the retryable projection failure", failed.Code, failed.Body.String())
	}
	if _, existed := store.values["hooks"]; existed {
		t.Fatalf("stored record = %q, want the failed create rolled back", store.values["hooks"])
	}
	writer.failure = nil
	retried := createChannel(t, server, body)
	if retried.Code != http.StatusAccepted {
		t.Fatalf("retried create = %d (%s), want the accepted write", retried.Code, retried.Body.String())
	}
	if store.values["hooks"] != channelCredential || store.revisions["hooks"] != 1 {
		t.Fatalf("stored record = %q revision %d, want the credential at revision 1",
			store.values["hooks"], store.revisions["hooks"])
	}
	if got := channelRevision(t, writer.writes[len(writer.writes)-1].Object); got != "1" {
		t.Fatalf("retried submission revision = %q, want 1", got)
	}
}

func TestChannelCredentialWrite__keeps_store_failure_distinct_from_projection_failure(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	store.putErr = errors.New("store down")
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusBadGateway {
		t.Fatalf("status = %d (%s), want the store failure", response.Code, response.Body.String())
	}
	if code := errorCodeOf(t, response); code != CodeWriteFailed {
		t.Fatalf("error code = %q, want %q", code, CodeWriteFailed)
	}
	if store.restores != 0 || len(writer.writes) != 0 || recorder.submitted != nil {
		t.Fatalf("restores = %d, writes = %d, submitted = %v; want nothing after a failed store write",
			store.restores, len(writer.writes), recorder.submitted)
	}
}

func TestChannelCredentialWrite__same_token_and_repeat_clear_do_not_increment(t *testing.T) {
	t.Run("same token with an edit keeps the revision", func(t *testing.T) {
		stored := storedChannel("https://hooks.example.test/old", "7", "2")
		store := credentialStoreWith("hooks", channelCredential, 2)
		writer := &fakeExtensionWriter{}
		recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
		server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

		response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
		if response.Code != http.StatusAccepted {
			t.Fatalf("status = %d (%s), want the accepted edit", response.Code, response.Body.String())
		}
		if store.revisions["hooks"] != 2 {
			t.Fatalf("stored revision = %d, want 2 for the same credential", store.revisions["hooks"])
		}
		if got := channelRevision(t, writer.writes[0].Object); got != "2" {
			t.Fatalf("submitted revision = %q, want 2", got)
		}
	})

	t.Run("same token on an unchanged channel is idempotent", func(t *testing.T) {
		stored := storedChannel(channelEndpoint, "7", "2")
		store := credentialStoreWith("hooks", channelCredential, 2)
		writer := &fakeExtensionWriter{}
		recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
		server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

		response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
		if response.Code != http.StatusAccepted || !idempotentAnswer(t, response) {
			t.Fatalf("response = %d %s, want idempotent", response.Code, response.Body.String())
		}
		if store.puts != 0 || len(writer.writes) != 0 || store.revisions["hooks"] != 2 {
			t.Fatalf("puts = %d, writes = %d, revision = %d; want the unchanged credential left alone",
				store.puts, len(writer.writes), store.revisions["hooks"])
		}
	})

	t.Run("clearing increments once and keeps the record", func(t *testing.T) {
		stored := storedChannel(channelEndpoint, "7", "2")
		store := credentialStoreWith("hooks", channelCredential, 2)
		writer := &fakeExtensionWriter{}
		recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
		server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)
		body := renderChannelManifest("hooks", "7", channelSpecNullToken(channelEndpoint), nil)

		response := updateChannel(t, server, "hooks", body)
		if response.Code != http.StatusAccepted {
			t.Fatalf("status = %d (%s), want the accepted clear", response.Code, response.Body.String())
		}
		credential, existed := store.values["hooks"]
		if !existed || credential != "" || store.revisions["hooks"] != 3 {
			t.Fatalf("stored record = %q exists=%v revision=%d, want a cleared record at revision 3",
				credential, existed, store.revisions["hooks"])
		}
		if got := channelRevision(t, writer.writes[0].Object); got != "3" {
			t.Fatalf("submitted revision = %q, want 3", got)
		}
	})

	t.Run("repeating a clear is idempotent", func(t *testing.T) {
		stored := storedChannel(channelEndpoint, "7", "3")
		store := credentialStoreWith("hooks", "", 3)
		writer := &fakeExtensionWriter{}
		recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
		server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)
		body := renderChannelManifest("hooks", "7", channelSpecNullToken(channelEndpoint), nil)

		response := updateChannel(t, server, "hooks", body)
		if response.Code != http.StatusAccepted || !idempotentAnswer(t, response) {
			t.Fatalf("response = %d %s, want idempotent", response.Code, response.Body.String())
		}
		if store.puts != 0 || len(writer.writes) != 0 || store.revisions["hooks"] != 3 {
			t.Fatalf("puts = %d, writes = %d, revision = %d; want the repeated clear left alone",
				store.puts, len(writer.writes), store.revisions["hooks"])
		}
	})
}

func TestChannelCredentialWrite__normalizes_the_projection_to_the_stored_revision(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "3")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 3)
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	body := renderChannelManifest("hooks", "7", channelSpec(channelEndpoint, nil), map[string]any{"example.test/note": "normalized"})
	response := updateChannel(t, server, "hooks", body)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted update", response.Code, response.Body.String())
	}
	if got := channelRevision(t, writer.writes[0].Object); got != "3" {
		t.Fatalf("submitted revision = %q, want the stored revision 3", got)
	}
}

func idempotentAnswer(t *testing.T, response *httptest.ResponseRecorder) bool {
	t.Helper()
	answer := map[string]any{}
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	return answer["idempotent"] == true
}

func TestChannelReservedAnnotation__refuses_owner_writes_on_supported_channels(t *testing.T) {
	annotations := map[string]map[string]any{
		"new value":        map[string]any{credentialRevisionKey: "9"},
		"current value":    map[string]any{credentialRevisionKey: "1"},
		"empty value":      map[string]any{credentialRevisionKey: ""},
		"deletion request": map[string]any{credentialRevisionKey: nil},
	}
	for name, submitted := range annotations {
		t.Run(name, func(t *testing.T) {
			stored := storedChannel(channelEndpoint, "7", "1")
			store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
			writer := &fakeExtensionWriter{}
			recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
			server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)
			body := renderChannelManifest("hooks", "7", channelSpec(channelEndpoint, stringPointer(channelBearerToken)), submitted)

			response := updateChannel(t, server, "hooks", body)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d (%s), want the reserved-annotation refusal", response.Code, response.Body.String())
			}
			if code := errorCodeOf(t, response); code != CodeMetadataAnnotationReserved {
				t.Fatalf("error code = %q, want %q", code, CodeMetadataAnnotationReserved)
			}
			if store.puts != 0 || len(writer.writes) != 0 || recorder.submitted != nil {
				t.Fatalf("puts = %d, writes = %d, submitted = %v; want the refused write to touch nothing",
					store.puts, len(writer.writes), recorder.submitted)
			}
			if store.restores != 0 {
				t.Fatalf("restores = %d, want the refused write to leave the store untouched", store.restores)
			}
			if got := nestedText(recorder.current.Object, "metadata", "annotations", credentialRevisionKey); got != "1" {
				t.Fatalf("stored revision annotation = %q, want the current 1", got)
			}
		})
	}
}

func TestChannelReservedAnnotation__refuses_owner_create_on_supported_channels(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{}
	server := channelServer(store, writer, nil, nil, nil, nil)
	body := renderChannelManifest("hooks", "", channelSpec(channelEndpoint, stringPointer(channelBearerToken)),
		map[string]any{credentialRevisionKey: "9"})

	response := createChannel(t, server, body)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want the reserved-annotation refusal", response.Code, response.Body.String())
	}
	if code := errorCodeOf(t, response); code != CodeMetadataAnnotationReserved {
		t.Fatalf("error code = %q, want %q", code, CodeMetadataAnnotationReserved)
	}
	if store.puts != 0 || len(writer.writes) != 0 {
		t.Fatalf("puts = %d, writes = %d; want the refused create to touch nothing", store.puts, len(writer.writes))
	}
	if _, kept := store.values["hooks"]; kept || store.restores != 0 {
		t.Fatalf("stored record = %q restores = %d; want the refused create to touch nothing", store.values["hooks"], store.restores)
	}
}

// TestChannelCredentialWrite__reportsAnUnconfirmedRollback pins NOTIFY-C-10's
// failure distinction: when restoring the previous registration fails, the
// answer keeps the projection-failure code and reports unknown side effects
// instead of claiming the write was rolled back.
func TestChannelCredentialWrite__reportsAnUnconfirmedRollback(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	store.restoreErr = errors.New("the API server is unreachable")
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, channelBearerToken, "7"))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d (%s), want the retryable projection failure", response.Code, response.Body.String())
	}
	var body struct {
		Error struct {
			Code        string      `json:"code"`
			SideEffects SideEffects `json:"sideEffects"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode the failure answer %s: %v", response.Body.String(), err)
	}
	if body.Error.Code != CodeCredentialRevisionProjectionFailed {
		t.Fatalf("error code = %q, want %q", body.Error.Code, CodeCredentialRevisionProjectionFailed)
	}
	if body.Error.SideEffects != SideEffectsUnknown {
		t.Fatalf("sideEffects = %q, want %q when the restore cannot be confirmed", body.Error.SideEffects, SideEffectsUnknown)
	}
	if recorder.submitted != nil {
		t.Fatalf("the failed update landed an object: %v", recorder.submitted)
	}
	if got := channelRevision(t, stored); got != "1" {
		t.Fatalf("stored annotation = %q, want the old revision left unchanged", got)
	}
}

func TestChannelReservedAnnotation__only_applies_to_supported_channel_types(t *testing.T) {
	reserved := map[string]any{credentialRevisionKey: "9"}
	supported := []struct {
		name string
		spec map[string]any
	}{
		{name: "approved type", spec: map[string]any{"type": "webhook", "configuration": map[string]any{"endpoint": channelEndpoint}}},
		{name: "approved type wins over legacy kind", spec: map[string]any{"type": "webhook", "kind": "email", "configuration": map[string]any{"endpoint": channelEndpoint}}},
	}
	for _, testCase := range supported {
		t.Run(testCase.name, func(t *testing.T) {
			raw := map[string]any{
				"metadata": map[string]any{"name": "hooks", "annotations": reserved},
				"spec":     testCase.spec,
			}
			_, failure := decodeObject(channelType(), "", raw)
			if failure == nil || failure.Code != CodeMetadataAnnotationReserved {
				t.Fatalf("failure = %v, want %q for a supported channel type", failure, CodeMetadataAnnotationReserved)
			}
		})
	}

	unsupported := []struct {
		name string
		spec map[string]any
	}{
		{name: "legacy kind", spec: map[string]any{"kind": "webhook", "endpoint": channelEndpoint}},
		{name: "unsupported kind", spec: map[string]any{"kind": "email", "endpoint": channelEndpoint}},
		{name: "unsupported type", spec: map[string]any{"type": "email", "configuration": map[string]any{"endpoint": channelEndpoint}}},
		{name: "unsupported type wins over legacy kind", spec: map[string]any{"type": "email", "kind": "webhook", "configuration": map[string]any{"endpoint": channelEndpoint}}},
		{name: "no type", spec: map[string]any{"endpoint": channelEndpoint}},
	}
	for _, testCase := range unsupported {
		t.Run(testCase.name, func(t *testing.T) {
			raw := map[string]any{
				"metadata": map[string]any{"name": "hooks", "annotations": reserved},
				"spec":     testCase.spec,
			}
			if _, failure := decodeObject(channelType(), "", raw); failure != nil {
				t.Fatalf("failure = %v, want the reserved key treated as an unknown annotation", failure)
			}
		})
	}
}

func TestChannelReservedAnnotation__keeps_other_annotations(t *testing.T) {
	raw := map[string]any{
		"metadata": map[string]any{
			"name":        "hooks",
			"annotations": map[string]any{"example.test/note": "kept"},
		},
		"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"endpoint": channelEndpoint}},
	}
	decoded, failure := decodeObject(channelType(), "", raw)
	if failure != nil {
		t.Fatalf("decode the channel: %s", failure.Message)
	}
	if got := decoded.Object.GetAnnotations()["example.test/note"]; got != "kept" {
		t.Fatalf("annotation = %q, want the unrelated annotation kept", got)
	}
}

func TestChannelCredentialWrite__lands_with_the_materialized_channel(t *testing.T) {
	store := newFakeCredentialStore()
	writer := &fakeExtensionWriter{}
	placeholder := map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name": "hooks", "uid": "channel-uid", "resourceVersion": "7",
			"labels": map[string]any{PlaceholderLabel: "true", PlaceholderPlanLabel: "plan-1"},
		},
		"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"endpoint": channelEndpoint}},
	}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: placeholder}}
	server := channelServer(store, writer, nil, nil, recorder, nil)

	manifest := map[string]any{}
	if err := json.Unmarshal([]byte(channelManifest("hooks", channelEndpoint, channelBearerToken, "")), &manifest); err != nil {
		t.Fatalf("decode the manifest: %v", err)
	}
	object, failure := decodeObject(channelType(), "", manifest)
	if failure != nil {
		t.Fatalf("decode the channel: %s", failure.Message)
	}
	if failure := server.materializePlaceholder(context.Background(), object, "channel-uid"); failure != nil {
		t.Fatalf("materialize the channel: %s", failure.Message)
	}
	if store.values["hooks"] != channelCredential || store.revisions["hooks"] != 1 {
		t.Fatalf("stored record = %q revision %d, want the credential at revision 1",
			store.values["hooks"], store.revisions["hooks"])
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one materialized channel", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if _, found, _ := unstructured.NestedString(submitted, "spec", "configuration", "bearerToken"); found {
		t.Fatalf("the materialized object carries the credential: %v", submitted)
	}
	if got := channelRevision(t, submitted); got != "1" {
		t.Fatalf("revision = %q, want 1 for the materialized credential", got)
	}
}

func TestChannelCredentialWrite__plan_leaves_the_stored_revision_out_of_the_diff(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	server := channelServer(credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1), nil, nil,
		&fakeSource{objects: []ObservedObject{observe(stored)}}, nil, nil)

	manifest := map[string]any{}
	if err := json.Unmarshal([]byte(channelManifest("hooks", channelEndpoint, "", "")), &manifest); err != nil {
		t.Fatalf("decode the manifest: %v", err)
	}
	plan, _, _, failure := server.buildPlan(context.Background(), context.Background(), VerbApply,
		SetRequest{Objects: []map[string]any{manifest}})
	if failure != nil {
		t.Fatalf("build the plan: %s", failure.Message)
	}
	if len(plan.Update) != 0 {
		t.Fatalf("plan update = %+v, want no difference for a channel whose credential stays", plan.Update)
	}
}

func TestChannelCredentialPlan__refusesAnOverflowingRevisionLikeTheStore(t *testing.T) {
	cases := []struct {
		name     string
		manifest func() string
		refused  bool
	}{
		{
			name:     "replace",
			manifest: func() string { return channelManifest("hooks", channelEndpoint, "another-token", "") },
			refused:  true,
		},
		{
			name:     "clear",
			manifest: func() string { return renderChannelManifest("hooks", "", channelSpecNullToken(channelEndpoint), nil) },
			refused:  true,
		},
		{
			name:     "same",
			manifest: func() string { return channelManifest("hooks", channelEndpoint, channelBearerToken, "") },
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			stored := storedChannel(channelEndpoint, "7", strconv.FormatInt(math.MaxInt64, 10))
			store := credentialStoreWith("hooks", channelCredential, math.MaxInt64)
			writer := &fakeExtensionWriter{}
			server := channelServer(store, writer, AllowAll{}, &fakeSource{objects: []ObservedObject{observe(stored)}}, nil, nil)
			var manifest map[string]any
			if err := json.Unmarshal([]byte(testCase.manifest()), &manifest); err != nil {
				t.Fatalf("decode the manifest: %v", err)
			}
			recorder := routingCall(t, server, http.MethodPost, "/api/v1/plan-requests",
				setBody(t, SetRequest{Objects: []map[string]any{manifest}}))
			if testCase.refused {
				if recorder.Code != http.StatusServiceUnavailable {
					t.Fatalf("plan status = %d (%s), want %d", recorder.Code, recorder.Body.String(), http.StatusServiceUnavailable)
				}
				failure := routingFailure(t, recorder)
				if failure.Code != CodeCredentialStoreUnavailable || failure.Stage != StageApply ||
					!failure.Retryable || failure.RequiresUserAction || failure.SideEffects != SideEffectsNone {
					t.Fatalf("plan failure = %+v, want credential_store_unavailable apply with no side effects", failure)
				}
			} else {
				if recorder.Code != http.StatusOK {
					t.Fatalf("plan status = %d (%s), want %d", recorder.Code, recorder.Body.String(), http.StatusOK)
				}
				if plan := decodePlan(t, recorder); len(plan.Update) != 0 {
					t.Fatalf("plan update = %+v, want no change for the same credential", plan.Update)
				}
			}
			if store.puts != 0 || len(writer.writes) != 0 {
				t.Fatalf("puts = %d, executor writes = %d; want the plan to write nothing", store.puts, len(writer.writes))
			}
		})
	}
}

func TestChannelCredentialWrite__replies_idempotent_for_an_unchanged_channel(t *testing.T) {
	stored := storedChannel(channelEndpoint, "7", "1")
	store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 1)
	writer := &fakeExtensionWriter{}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, nil, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", channelEndpoint, "", ""))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted no-op", response.Code, response.Body.String())
	}
	if !idempotentAnswer(t, response) {
		t.Fatalf("answer = %s, want idempotent true for an unchanged channel", response.Body.String())
	}
	if store.puts != 0 || len(writer.writes) != 0 {
		t.Fatalf("puts = %d, writes = %d; want an unchanged channel to touch nothing", store.puts, len(writer.writes))
	}
}

// TestNextCredentialRevision__counts_only_a_real_change pins NOTIFY-C-10's
// revision arithmetic before a write: an absent record starts at 0 or 1, the
// same value keeps its revision, and a change or clear increments once.
func TestNextCredentialRevision__counts_only_a_real_change(t *testing.T) {
	cases := []struct {
		name       string
		stored     string
		revision   int64
		exists     bool
		credential string
		want       int64
		refused    bool
	}{
		{name: "absent without credential", credential: "", want: 0},
		{name: "absent with credential", credential: channelCredential, want: 1},
		{name: "existing same credential", stored: channelCredential, revision: 4, exists: true, credential: channelCredential, want: 4},
		{name: "existing changed credential", stored: `{"bearerToken":"old"}`, revision: 4, exists: true, credential: channelCredential, want: 5},
		{name: "existing cleared", stored: channelCredential, revision: 4, exists: true, credential: "", want: 5},
		{name: "existing repeat clear", stored: "", revision: 4, exists: true, credential: "", want: 4},
		{name: "existing same at maximum", stored: channelCredential, revision: math.MaxInt64, exists: true, credential: channelCredential, want: math.MaxInt64},
		{name: "existing changed at maximum", stored: channelCredential, revision: math.MaxInt64, exists: true, credential: `{"bearerToken":"next"}`, refused: true},
		{name: "existing cleared at maximum", stored: channelCredential, revision: math.MaxInt64, exists: true, credential: "", refused: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, ok := nextCredentialRevision(testCase.stored, testCase.revision, testCase.exists, testCase.credential)
			if testCase.refused {
				if ok {
					t.Fatalf("revision prediction = %d, %v; want an overflow refusal", got, ok)
				}
				return
			}
			if !ok {
				t.Fatal("revision prediction refused a representable increment")
			}
			if got != testCase.want {
				t.Fatalf("revision = %d, want %d", got, testCase.want)
			}
		})
	}
}

// plainCredentialStore implements only notification.CredentialStore, so the
// control plane must adapt it to keep revisions (NOTIFY-C-10).
type plainCredentialStore struct {
	values        map[string]string
	puts          int
	putErr        error
	configuredErr error
}

// Put implements notification.CredentialStore.
func (p *plainCredentialStore) Put(_ context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	p.puts++
	if p.putErr != nil {
		return nil, p.putErr
	}
	previous, existed := p.values[channel]
	value := credential.Reveal()
	if value == "" {
		delete(p.values, channel)
	} else {
		p.values[channel] = value
	}
	return func(context.Context) error {
		if existed {
			p.values[channel] = previous
		} else {
			delete(p.values, channel)
		}
		return nil
	}, nil
}

// Configured implements notification.CredentialStore.
func (p *plainCredentialStore) Configured(_ context.Context, channel string) (bool, error) {
	if p.configuredErr != nil {
		return false, p.configuredErr
	}
	return p.values[channel] != "", nil
}

// TestRevisionedCredentialStore__adapts_a_plain_store_with_revisions pins the
// compatibility adapter: plain stores keep the same increment, clear, restore
// and error behavior as the production Secret store (NOTIFY-C-10).
func TestRevisionedCredentialStore__adapts_a_plain_store_with_revisions(t *testing.T) {
	direct := newFakeCredentialStore()
	if got := adaptChannelCredentialStore(direct); got != direct {
		t.Fatal("a store that already tracks revisions was wrapped")
	}
	if adaptChannelCredentialStore(nil) != nil {
		t.Fatal("a nil store was adapted")
	}

	plain := &plainCredentialStore{values: map[string]string{"legacy": `{"bearerToken":"old"}`}}
	store := adaptChannelCredentialStore(plain)
	if _, ok := store.(*revisionedCredentialStore); !ok {
		t.Fatalf("adapted store = %T, want *revisionedCredentialStore", store)
	}
	ctx := context.Background()

	if credential, revision, exists, err := store.Stored(ctx, "hooks"); err != nil ||
		exists || credential != "" || revision != 0 {
		t.Fatalf("absent record = (%q, %d, %v, %v), want no record at revision 0",
			credential, revision, exists, err)
	}
	revision, restore, err := store.PutRevision(ctx, "hooks", channelCredential)
	if err != nil || revision != 1 || restore == nil {
		t.Fatalf("initial put = (%d, %v, %v), want revision 1", revision, restore, err)
	}
	if plain.puts != 1 || plain.values["hooks"] != channelCredential {
		t.Fatalf("underlying store = puts %d value %q, want the credential stored", plain.puts, plain.values["hooks"])
	}

	revision, _, err = store.PutRevision(ctx, "hooks", channelCredential)
	if err != nil || revision != 1 || plain.puts != 1 {
		t.Fatalf("same-value put = (%d, %v), puts %d; want revision 1 without a store write",
			revision, err, plain.puts)
	}

	next := `{"bearerToken":"next"}`
	revision, restore, err = store.PutRevision(ctx, "hooks", next)
	if err != nil || revision != 2 || plain.values["hooks"] != next {
		t.Fatalf("changed put = (%d, %v), value %q; want revision 2", revision, err, plain.values["hooks"])
	}
	if err := restore(ctx); err != nil {
		t.Fatalf("restore changed put: %v", err)
	}
	if plain.values["hooks"] != channelCredential {
		t.Fatalf("restored value = %q, want the previous credential", plain.values["hooks"])
	}
	if credential, revision, exists, err := store.Stored(ctx, "hooks"); err != nil ||
		!exists || credential != channelCredential || revision != 1 {
		t.Fatalf("restored record = (%q, %d, %v, %v), want the previous credential at revision 1",
			credential, revision, exists, err)
	}
	if configured, err := store.Configured(ctx, "hooks"); err != nil || !configured {
		t.Fatalf("configured = (%v, %v), want true", configured, err)
	}

	revision, _, err = store.PutRevision(ctx, "hooks", "")
	if err != nil || revision != 2 {
		t.Fatalf("clear = (%d, %v), want revision 2", revision, err)
	}
	if credential, storedRevision, exists, err := store.Stored(ctx, "hooks"); err != nil ||
		!exists || credential != "" || storedRevision != 2 {
		t.Fatalf("cleared record = (%q, %d, %v, %v), want an empty record at revision 2",
			credential, storedRevision, exists, err)
	}
	if configured, err := store.Configured(ctx, "hooks"); err != nil || configured {
		t.Fatalf("configured after clear = (%v, %v), want false", configured, err)
	}
	puts := plain.puts
	revision, _, err = store.PutRevision(ctx, "hooks", "")
	if err != nil || revision != 2 || plain.puts != puts {
		t.Fatalf("repeat clear = (%d, %v), puts %d; want revision 2 without a store write",
			revision, err, plain.puts)
	}

	restore, err = store.Put(ctx, "wrapped", notification.NewCredential(channelCredential))
	if err != nil || restore == nil || plain.values["wrapped"] != channelCredential {
		t.Fatalf("Put wrapper = (%v, %v), value %q; want the credential stored",
			restore, err, plain.values["wrapped"])
	}
	if err := restore(ctx); err != nil {
		t.Fatalf("restore wrapped put: %v", err)
	}

	credential, revision, exists, err := store.Stored(ctx, "legacy")
	if err != nil || !exists || credential == "" || revision != 0 {
		t.Fatalf("pre-existing plain store record = (%q, %d, %v, %v), want an untracked credential at revision 0",
			credential, revision, exists, err)
	}
	if predicted, ok := nextCredentialRevision(credential, revision, exists, ""); !ok || predicted != 1 {
		t.Fatalf("predicted clear revision = %d, want 1", predicted)
	}
	revision, _, err = store.PutRevision(ctx, "legacy", "")
	if err != nil || revision != 1 {
		t.Fatalf("legacy clear = (%d, %v), want revision 1", revision, err)
	}

	plain.configuredErr = errors.New("configured unavailable")
	if _, _, _, err := store.Stored(ctx, "unreadable"); err == nil {
		t.Fatal("an unreadable plain store was reported as empty")
	}
	if _, _, err := store.PutRevision(ctx, "unreadable", channelCredential); err == nil {
		t.Fatal("a put over an unreadable plain store succeeded")
	}
	plain.configuredErr = nil
	plain.putErr = errors.New("store refused the credential")
	if _, _, err := store.PutRevision(ctx, "fresh", channelCredential); err == nil {
		t.Fatal("a failed plain store put was accepted")
	}
}
