package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// channelCredential is one channel type's authentication object, as the write
// endpoint accepts it (NOTIFY-C-5).
const channelCredential = `{"token":"s3cr3t"}`

// fakeCredentialStore holds the registrations one control plane wrote.
type fakeCredentialStore struct {
	values   map[string]string
	puts     int
	restores int
	putErr   error
}

// Put implements notification.CredentialStore.
func (f *fakeCredentialStore) Put(_ context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	f.puts++
	if f.putErr != nil {
		return nil, f.putErr
	}
	previous, existed := f.values[channel]
	if value := credential.Reveal(); value == "" {
		delete(f.values, channel)
	} else {
		f.values[channel] = value
	}
	return func(context.Context) error {
		f.restores++
		if existed {
			f.values[channel] = previous
		} else {
			delete(f.values, channel)
		}
		return nil
	}, nil
}

// Configured implements notification.CredentialStore.
func (f *fakeCredentialStore) Configured(_ context.Context, channel string) (bool, error) {
	_, ok := f.values[channel]
	return ok, nil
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

// channelManifest renders one channel write body; an empty credential leaves
// the field out, as an edit that keeps the stored registration does.
func channelManifest(name, endpoint, credential string, resourceVersion string) string {
	spec := map[string]any{"kind": "webhook", "endpoint": endpoint}
	if credential != "" {
		spec["credential"] = credential
	}
	metadata := map[string]any{"name": name}
	if resourceVersion != "" {
		metadata["resourceVersion"] = resourceVersion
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

// channelRevision reads the revision one write stamped on the object.
func channelRevision(t *testing.T, object map[string]any) string {
	t.Helper()
	revision, _, err := unstructured.NestedString(object, "metadata", "annotations", notification.CredentialRevisionAnnotation)
	if err != nil || revision == "" {
		t.Fatalf("channel revision = %q (%v), want a stamped revision", revision, err)
	}
	return revision
}

// storedChannel is one channel object as the cluster holds it.
func storedChannel(endpoint, credential, resourceVersion string) map[string]any {
	return map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name": "hooks", "resourceVersion": resourceVersion,
			"annotations": map[string]any{notification.CredentialRevisionAnnotation: channelCredentialRevision(credential)},
		},
		"spec": map[string]any{"kind": "webhook", "endpoint": endpoint},
	}
}

func TestChannelCredentialWrite__stores_the_credential_outside_the_channel_object(t *testing.T) {
	store := &fakeCredentialStore{values: map[string]string{}}
	writer := &fakeExtensionWriter{uid: "channel-uid"}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, ""))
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
	if _, found, _ := unstructured.NestedString(submitted, "spec", "credential"); found {
		t.Fatalf("the object carries the credential: %v", submitted)
	}
	if got := nestedText(submitted, "spec", "endpoint"); got != "https://hooks.example.test/notify" {
		t.Fatalf("submitted endpoint = %q, want the submitted configuration", got)
	}
	if got := channelRevision(t, submitted); got != channelCredentialRevision(channelCredential) {
		t.Fatalf("revision = %q, want the digest of the stored credential", got)
	}
}

func TestChannelCredentialWrite__rejects_a_credential_without_a_store(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := channelServer(nil, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, ""))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d (%s), want the refused write", response.Code, response.Body.String())
	}
	if len(writer.writes) != 0 {
		t.Fatalf("executor writes = %d, want none: the credential had nowhere to go", len(writer.writes))
	}
}

func TestChannelCredentialWrite__restores_the_previous_registration_when_the_object_write_fails(t *testing.T) {
	store := &fakeCredentialStore{values: map[string]string{"hooks": `{"token":"previous"}`}}
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, ""))
	if response.Code == http.StatusAccepted {
		t.Fatalf("status = %d, want the failed object write", response.Code)
	}
	if store.restores != 1 {
		t.Fatalf("restores = %d, want the previous registration put back", store.restores)
	}
	if got := store.values["hooks"]; got != `{"token":"previous"}` {
		t.Fatalf("stored credential = %q, want the previous registration", got)
	}
}

func TestChannelCredentialWrite__rejects_a_credential_that_is_not_a_json_object(t *testing.T) {
	store := &fakeCredentialStore{values: map[string]string{}}
	writer := &fakeExtensionWriter{}
	server := channelServer(store, writer, nil, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", "https://hooks.example.test/notify", "token-not-an-object", ""))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want the refused credential", response.Code, response.Body.String())
	}
	if store.puts != 0 || len(writer.writes) != 0 {
		t.Fatalf("puts = %d, executor writes = %d; want a refused write to touch nothing", store.puts, len(writer.writes))
	}
}

func TestChannelCredentialWrite__does_not_touch_the_store_when_the_write_is_refused(t *testing.T) {
	store := &fakeCredentialStore{values: map[string]string{}}
	writer := &fakeExtensionWriter{}
	server := channelServer(store, writer, refusingAuthorizer{err: errors.New("the declaration does not let this role write Channel")}, nil, nil, nil)

	response := createChannel(t, server, channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, ""))
	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d (%s), want the refused write", response.Code, response.Body.String())
	}
	if store.puts != 0 || len(writer.writes) != 0 {
		t.Fatalf("puts = %d, executor writes = %d; want a refused write to touch nothing", store.puts, len(writer.writes))
	}
}

func TestChannelCredentialWrite__keeps_the_credential_out_of_the_failure_answer_and_log(t *testing.T) {
	store := &fakeCredentialStore{
		values: map[string]string{},
		putErr: errors.New(`the Secret refused the patch for {"token":"s3cr3t"}`),
	}
	var logged bytes.Buffer
	server := channelServer(store, nil, nil, nil, nil, slog.New(slog.NewTextHandler(&logged, nil)))

	response := createChannel(t, server, channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, ""))
	if response.Code == http.StatusAccepted {
		t.Fatalf("status = %d, want the refused credential store", response.Code)
	}
	if strings.Contains(response.Body.String(), "s3cr3t") || strings.Contains(logged.String(), "s3cr3t") {
		t.Fatalf("the credential reached a surface: answer %s, log %s", response.Body.String(), logged.String())
	}
}

func TestChannelCredentialWrite__bumps_the_revision_when_an_edit_changes_the_credential(t *testing.T) {
	stored := storedChannel("https://hooks.example.test/notify", `{"token":"previous"}`, "7")
	store := &fakeCredentialStore{values: map[string]string{"hooks": `{"token":"previous"}`}}
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, "7"))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted update", response.Code, response.Body.String())
	}
	if store.values["hooks"] != channelCredential {
		t.Fatalf("stored credential = %q, want the submitted credential", store.values["hooks"])
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one channel update", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if _, found, _ := unstructured.NestedString(submitted, "spec", "credential"); found {
		t.Fatalf("the updated object carries the credential: %v", submitted)
	}
	if got := channelRevision(t, submitted); got != channelCredentialRevision(channelCredential) {
		t.Fatalf("revision = %q, want the digest of the new credential", got)
	}
}

func TestChannelCredentialWrite__keeps_the_stored_revision_when_an_edit_omits_the_credential(t *testing.T) {
	revision := channelCredentialRevision(`{"token":"previous"}`)
	stored := storedChannel("https://hooks.example.test/old", `{"token":"previous"}`, "7")
	store := &fakeCredentialStore{values: map[string]string{"hooks": `{"token":"previous"}`}}
	writer := &fakeExtensionWriter{}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", "https://hooks.example.test/new", "", "7"))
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
	if got := nestedText(submitted, "spec", "endpoint"); got != "https://hooks.example.test/new" {
		t.Fatalf("submitted endpoint = %q, want the edited endpoint", got)
	}
	if got := channelRevision(t, submitted); got != revision {
		t.Fatalf("revision = %q, want the stored revision %q", got, revision)
	}
}

func TestChannelCredentialWrite__restores_the_previous_registration_when_an_edit_is_refused(t *testing.T) {
	stored := storedChannel("https://hooks.example.test/notify", `{"token":"previous"}`, "7")
	store := &fakeCredentialStore{values: map[string]string{"hooks": `{"token":"previous"}`}}
	writer := &fakeExtensionWriter{failure: &Error{
		Code: CodeExtensionWriteUnavailable, Message: "执行方不可用",
		Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
	}}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
	server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, "7"))
	if response.Code == http.StatusAccepted {
		t.Fatalf("status = %d, want the failed object write", response.Code)
	}
	if store.restores != 1 || store.values["hooks"] != `{"token":"previous"}` {
		t.Fatalf("restores = %d, stored = %q; want the previous registration put back", store.restores, store.values["hooks"])
	}
}

func TestChannelCredentialWrite__lands_with_the_materialized_channel(t *testing.T) {
	store := &fakeCredentialStore{values: map[string]string{}}
	writer := &fakeExtensionWriter{}
	placeholder := map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name": "hooks", "uid": "channel-uid", "resourceVersion": "7",
			"labels": map[string]any{PlaceholderLabel: "true", PlaceholderPlanLabel: "plan-1"},
		},
		"spec": map[string]any{"kind": "webhook", "endpoint": "https://hooks.example.test/notify"},
	}
	recorder := &writeRecorder{current: &unstructured.Unstructured{Object: placeholder}}
	server := channelServer(store, writer, nil, nil, recorder, nil)

	manifest := map[string]any{}
	if err := json.Unmarshal([]byte(channelManifest("hooks", "https://hooks.example.test/notify", channelCredential, "")), &manifest); err != nil {
		t.Fatalf("decode the manifest: %v", err)
	}
	object, failure := decodeObject(ObjectType{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Kind: notification.KindChannel, Resource: notification.ResourceChannel,
	}, "", manifest)
	if failure != nil {
		t.Fatalf("decode the channel: %s", failure.Message)
	}
	if failure := server.materializePlaceholder(context.Background(), object, "channel-uid"); failure != nil {
		t.Fatalf("materialize the channel: %s", failure.Message)
	}
	if store.values["hooks"] != channelCredential {
		t.Fatalf("stored credential = %q, want the submitted authentication object", store.values["hooks"])
	}
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one materialized channel", len(writer.writes))
	}
	submitted := writer.writes[0].Object
	if _, found, _ := unstructured.NestedString(submitted, "spec", "credential"); found {
		t.Fatalf("the materialized object carries the credential: %v", submitted)
	}
	if got := channelRevision(t, submitted); got != channelCredentialRevision(channelCredential) {
		t.Fatalf("revision = %q, want the digest of the stored credential", got)
	}
}

func TestChannelCredentialWrite__plan_leaves_the_stored_revision_out_of_the_diff(t *testing.T) {
	stored := storedChannel("https://hooks.example.test/notify", `{"token":"previous"}`, "7")
	server := channelServer(&fakeCredentialStore{values: map[string]string{"hooks": `{"token":"previous"}`}}, nil, nil,
		&fakeSource{objects: []ObservedObject{observe(stored)}}, nil, nil)

	manifest := map[string]any{}
	if err := json.Unmarshal([]byte(channelManifest("hooks", "https://hooks.example.test/notify", "", "")), &manifest); err != nil {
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

func TestChannelCredentialWrite__replies_idempotent_for_an_unchanged_channel(t *testing.T) {
	stored := storedChannel("https://hooks.example.test/notify", `{"token":"previous"}`, "7")
	store := &fakeCredentialStore{values: map[string]string{"hooks": `{"token":"previous"}`}}
	server := channelServer(store, nil, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, nil, nil)

	response := updateChannel(t, server, "hooks", channelManifest("hooks", "https://hooks.example.test/notify", "", ""))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want the accepted no-op", response.Code, response.Body.String())
	}
	answer := map[string]any{}
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if answer["idempotent"] != true {
		t.Fatalf("answer = %v, want idempotent true for an unchanged channel", answer)
	}
	if store.puts != 0 {
		t.Fatalf("puts = %d, want an unchanged channel to leave the store alone", store.puts)
	}
}
