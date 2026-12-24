package writeexec

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
)

func legacyPlaceholderRequest(verb Verb, name string) Request {
	request := Request{
		Verb:        verb,
		SessionHash: "session-hash-1",
		Username:    "owner",
		Role:        "Owner",
		AccountID:   "account-1",
		Extension:   "kos-dashboard",
		InstallUID:  "component-uid-1",
		Declaration: "sha256:abc",
		Group:       testGroup,
		Version:     testVersion,
		Kind:        testKind,
		Resource:    testResource,
		Namespaced:  true,
		Namespace:   "kos-system",
		Name:        name,
	}
	return request
}

func legacyName(suffix string) string {
	return legacyremoval.PlaceholderPrefix + "00000000-0000-4000-8000-" + suffix
}

func legacyServer(t *testing.T, stored identity.StoredSession) (*Server, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	server, client := testServer(t, desktopComponent())
	client.PrependReactor("create", testResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		object, ok := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		if object.GetUID() == "" {
			object.SetUID(types.UID("uid-" + object.GetName()))
		}
		if object.GetResourceVersion() == "" {
			object.SetResourceVersion("1")
		}
		return false, nil, nil
	})
	server.Sessions = testSessions{stored: stored}
	return server, client
}

func TestLegacyExecutorVerbs__PlaceholderTerminalAndReclaim(t *testing.T) {
	stored := ownerSession()
	stored.AccountID = "account-1"
	server, client := legacyServer(t, stored)

	// Placeholder creation is the only path allowed to set the reserved
	// placeholder markers (KOSD-C-138).
	create := legacyPlaceholderRequest(VerbPlaceholderCreate, legacyName("000000000001"))
	create.Seal()
	status, answer := call(t, server, create)
	if status != http.StatusOK {
		t.Fatalf("placeholder create = %d %v, want 200", status, answer)
	}
	uid, _ := answer["uid"].(string)
	if uid == "" {
		t.Fatalf("placeholder create returned no UID: %v", answer)
	}
	placeholder, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), create.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read placeholder: %v", err)
	}
	if placeholder.GetLabels()[legacyremoval.PlaceholderLabel] != "true" ||
		placeholder.GetAnnotations()[legacyremoval.WriteOperationLabel] != legacyremoval.WriteOperationRemoval {
		t.Fatalf("placeholder markers = labels %v annotations %v", placeholder.GetLabels(), placeholder.GetAnnotations())
	}
	if spec, _ := placeholder.Object["spec"].(map[string]any); len(spec) != 0 {
		t.Fatalf("placeholder spec = %v, want empty", placeholder.Object["spec"])
	}
	if _, present := placeholder.Object["status"]; present {
		t.Fatalf("placeholder wrote status: %v", placeholder.Object["status"])
	}

	// A duplicate name is a conflict; a non-placeholder name is a validate
	// error; a user create carrying any reserved marker is rejected.
	if status, _ := call(t, server, create); status != http.StatusConflict {
		t.Fatalf("duplicate placeholder create = %d, want 409", status)
	}
	badName := legacyPlaceholderRequest(VerbPlaceholderCreate, "formal-entry")
	badName.Seal()
	if status, _ := call(t, server, badName); status != http.StatusUnprocessableEntity {
		t.Fatalf("non-prefixed placeholder create = %d, want 422", status)
	}
	for _, marker := range []string{"label", "operation", "success", "failure"} {
		request := entryRequest()
		metadata := request.Object["metadata"].(map[string]any)
		switch marker {
		case "label":
			metadata["labels"] = map[string]any{legacyremoval.PlaceholderLabel: "true"}
		case "operation":
			metadata["annotations"] = map[string]any{legacyremoval.WriteOperationLabel: legacyremoval.WriteOperationRemoval}
		case "success":
			metadata["annotations"] = map[string]any{legacyremoval.WriteSuccessAnnotation: "true"}
		case "failure":
			metadata["annotations"] = map[string]any{legacyremoval.WriteFailureAnnotation: "legacy_removal_target_changed"}
		}
		request.Seal()
		if status, _ := call(t, server, request); status != http.StatusUnprocessableEntity {
			t.Fatalf("user create with %s marker = %d, want 422", marker, status)
		}
	}

	// A success annotation is written only on the exact placeholder UID and
	// version, is idempotent, and excludes a failure annotation.
	rv := placeholder.GetResourceVersion()
	success := legacyPlaceholderRequest(VerbSuccess, create.Name)
	success.Placeholder = create.Name
	success.PlaceholderUID = uid
	success.PlaceholderResourceVersion = rv
	success.Seal()
	if status, answer := call(t, server, success); status != http.StatusOK {
		t.Fatalf("success terminal = %d %v", status, answer)
	}
	annotated, _ := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), create.Name, metav1.GetOptions{})
	if annotated.GetAnnotations()[legacyremoval.WriteSuccessAnnotation] != "true" {
		t.Fatalf("success annotations = %v", annotated.GetAnnotations())
	}
	failureAfterSuccess := legacyPlaceholderRequest(VerbFailure, create.Name)
	failureAfterSuccess.Placeholder = create.Name
	failureAfterSuccess.PlaceholderUID = uid
	failureAfterSuccess.PlaceholderResourceVersion = annotated.GetResourceVersion()
	failureAfterSuccess.Failure = legacyremoval.CodeTargetChanged
	failureAfterSuccess.Seal()
	if status, _ := call(t, server, failureAfterSuccess); status != http.StatusConflict {
		t.Fatalf("failure after success = %d, want 409", status)
	}

	// A pending placeholder accepts one failure annotation, which excludes
	// success; a mismatched UID or version is refused.
	failCreate := legacyPlaceholderRequest(VerbPlaceholderCreate, legacyName("000000000002"))
	failCreate.Seal()
	if status, _ := call(t, server, failCreate); status != http.StatusOK {
		t.Fatalf("second placeholder create = %d, want 200", status)
	}
	failPlaceholder, _ := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), failCreate.Name, metav1.GetOptions{})
	failUID := string(failPlaceholder.GetUID())
	fail := legacyPlaceholderRequest(VerbFailure, failCreate.Name)
	fail.Placeholder = failCreate.Name
	fail.PlaceholderUID = failUID
	fail.PlaceholderResourceVersion = failPlaceholder.GetResourceVersion()
	fail.Failure = legacyremoval.CodeTargetChanged
	fail.Seal()
	if status, answer := call(t, server, fail); status != http.StatusOK {
		t.Fatalf("failure terminal = %d %v", status, answer)
	}
	failedPlaceholder, _ := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), failCreate.Name, metav1.GetOptions{})
	if failedPlaceholder.GetAnnotations()[legacyremoval.WriteFailureAnnotation] != legacyremoval.CodeTargetChanged {
		t.Fatalf("failure annotations = %v", failedPlaceholder.GetAnnotations())
	}
	successAfterFailure := legacyPlaceholderRequest(VerbSuccess, failCreate.Name)
	successAfterFailure.Placeholder = failCreate.Name
	successAfterFailure.PlaceholderUID = failUID
	successAfterFailure.PlaceholderResourceVersion = failedPlaceholder.GetResourceVersion()
	successAfterFailure.Seal()
	if status, _ := call(t, server, successAfterFailure); status != http.StatusConflict {
		t.Fatalf("success after failure = %d, want 409", status)
	}
	wrongUID := legacyPlaceholderRequest(VerbSuccess, create.Name)
	wrongUID.Placeholder = create.Name
	wrongUID.PlaceholderUID = "different-uid"
	wrongUID.PlaceholderResourceVersion = annotated.GetResourceVersion()
	wrongUID.Seal()
	if status, _ := call(t, server, wrongUID); status != http.StatusConflict {
		t.Fatalf("terminal with wrong UID = %d, want 409", status)
	}

	// Reclaim removes a success placeholder and a pending placeholder by its
	// own UID/version, never a failed placeholder or a formal object.
	reclaimSuccess := legacyPlaceholderRequest(VerbPlaceholderReclaim, create.Name)
	reclaimSuccess.Name = create.Name
	reclaimSuccess.UID = uid
	reclaimSuccess.ResourceVersion = annotated.GetResourceVersion()
	reclaimSuccess.Seal()
	if status, answer := call(t, server, reclaimSuccess); status != http.StatusOK {
		t.Fatalf("reclaim success = %d %v", status, answer)
	}
	if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), create.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("success placeholder was not reclaimed")
	}

	pendingCreate := legacyPlaceholderRequest(VerbPlaceholderCreate, legacyName("000000000003"))
	pendingCreate.Seal()
	if status, _ := call(t, server, pendingCreate); status != http.StatusOK {
		t.Fatalf("third placeholder create = %d, want 200", status)
	}
	pending, _ := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), pendingCreate.Name, metav1.GetOptions{})
	reclaimPending := legacyPlaceholderRequest(VerbPlaceholderReclaim, pendingCreate.Name)
	reclaimPending.Name = pendingCreate.Name
	reclaimPending.UID = string(pending.GetUID())
	reclaimPending.ResourceVersion = pending.GetResourceVersion()
	reclaimPending.Seal()
	if status, answer := call(t, server, reclaimPending); status != http.StatusOK {
		t.Fatalf("reclaim pending = %d %v", status, answer)
	}
	if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), pendingCreate.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("pending placeholder was not reclaimed")
	}

	reclaimFailed := legacyPlaceholderRequest(VerbPlaceholderReclaim, failCreate.Name)
	reclaimFailed.Name = failCreate.Name
	reclaimFailed.UID = failUID
	reclaimFailed.ResourceVersion = failedPlaceholder.GetResourceVersion()
	reclaimFailed.Seal()
	if status, _ := call(t, server, reclaimFailed); status != http.StatusConflict {
		t.Fatalf("reclaim failed placeholder = %d, want 409", status)
	}
	if _, err := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), failCreate.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("failed placeholder was removed: %v", err)
	}
}

func TestLegacyExecutorVerbs__TerminalRecordStaysPossibleWhenComponentStops(t *testing.T) {
	stored := ownerSession()
	stored.AccountID = "account-1"
	server, client := legacyServer(t, stored)
	create := legacyPlaceholderRequest(VerbPlaceholderCreate, legacyName("000000000004"))
	create.Seal()
	if status, _ := call(t, server, create); status != http.StatusOK {
		t.Fatalf("placeholder create = %d", status)
	}
	placeholder, _ := client.Resource(entryGVR).Namespace("kos-system").Get(context.Background(), create.Name, metav1.GetOptions{})

	// Disable the component: a terminal result write still records on the
	// exact accepted placeholder, while a new placeholder create is refused.
	disabled := desktopComponent()
	disabled.Phase = extension.PhaseDisabled
	server.Components = testComponents{component: disabled}.Components
	success := legacyPlaceholderRequest(VerbSuccess, create.Name)
	success.SessionHash = ""
	success.Placeholder = create.Name
	success.PlaceholderUID = string(placeholder.GetUID())
	success.PlaceholderResourceVersion = placeholder.GetResourceVersion()
	success.Seal()
	if status, answer := call(t, server, success); status != http.StatusOK {
		t.Fatalf("result write on a disabled component = %d %v", status, answer)
	}
	newCreate := legacyPlaceholderRequest(VerbPlaceholderCreate, legacyName("000000000005"))
	newCreate.Seal()
	if status, _ := call(t, server, newCreate); status != http.StatusForbidden {
		t.Fatalf("placeholder create on a disabled component = %d, want 403", status)
	}
}

// TestLegacyClient__SendsBoundVerbsAndMapsAnswers covers the control-plane
// client side of the helper verbs against a fixed HTTP answer.
func TestLegacyClient__SendsBoundVerbsAndMapsAnswers(t *testing.T) {
	var (
		lastBody map[string]any
		status   = http.StatusOK
		answer   = map[string]any{"uid": "placeholder-uid-1"}
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != Path || r.Method != http.MethodPost {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer caller-token" {
			t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
		}
		_ = json.NewDecoder(r.Body).Decode(&lastBody)
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(answer)
	}))
	defer server.Close()
	executor := &LegacyExecutor{URL: server.URL, CallerToken: "caller-token", HTTP: server.Client()}
	bind := legacyremoval.ExecutionBinding{
		Session: legacyremoval.SessionIdentity{
			Username: "owner", AccountID: "account-1", Role: "Owner", Hash: "session-hash-1",
		},
		InstallationUID: "component-uid-1", Extension: "kos-dashboard", Declaration: "sha256:abc",
	}
	uid, err := executor.CreatePlaceholder(context.Background(), bind, "kos-system", legacyName("000000000006"))
	if err != nil || uid != "placeholder-uid-1" {
		t.Fatalf("CreatePlaceholder = %q, %v", uid, err)
	}
	if lastBody["verb"] != string(VerbPlaceholderCreate) || lastBody["sessionToken"] != "" ||
		lastBody["sessionHash"] != "session-hash-1" || lastBody["accountID"] != "account-1" {
		t.Fatalf("placeholder create body = %v", lastBody)
	}

	outcome, err := executor.DeleteTarget(context.Background(), bind, "kos-system", "legacy-one", "uid-1", "7", "")
	if err != nil || outcome != legacyremoval.DeleteSucceeded {
		t.Fatalf("DeleteTarget = %q, %v", outcome, err)
	}
	if lastBody["verb"] != string(VerbDelete) || lastBody["uid"] != "uid-1" || lastBody["resourceVersion"] != "7" {
		t.Fatalf("delete body = %v", lastBody)
	}
	status = http.StatusConflict
	outcome, err = executor.DeleteTarget(context.Background(), bind, "kos-system", "legacy-one", "uid-1", "7", "")
	if err != nil || outcome != legacyremoval.DeleteTargetChanged {
		t.Fatalf("conflict DeleteTarget = %q, %v", outcome, err)
	}
	status = http.StatusOK

	if err := executor.WriteTerminal(context.Background(), bind, "kos-system", "legacy-one", "uid-1", "7",
		legacyremoval.WriteSuccessAnnotation, "true"); err != nil {
		t.Fatalf("WriteTerminal success: %v", err)
	}
	if lastBody["verb"] != string(VerbSuccess) || lastBody["placeholder"] != "legacy-one" ||
		lastBody["placeholderUID"] != "uid-1" || lastBody["placeholderResourceVersion"] != "7" {
		t.Fatalf("success body = %v", lastBody)
	}
	if err := executor.WriteTerminal(context.Background(), bind, "kos-system", "legacy-one", "uid-1", "7",
		legacyremoval.WriteFailureAnnotation, legacyremoval.CodeTargetChanged); err != nil {
		t.Fatalf("WriteTerminal failure: %v", err)
	}
	if lastBody["verb"] != string(VerbFailure) || lastBody["failure"] != legacyremoval.CodeTargetChanged {
		t.Fatalf("failure body = %v", lastBody)
	}
	status = http.StatusNotFound
	if err := executor.ReclaimPlaceholder(context.Background(), bind, "kos-system", "legacy-one", "uid-1", "7"); err != nil {
		t.Fatalf("ReclaimPlaceholder not-found: %v", err)
	}
	if lastBody["verb"] != string(VerbPlaceholderReclaim) {
		t.Fatalf("reclaim body = %v", lastBody)
	}
}
