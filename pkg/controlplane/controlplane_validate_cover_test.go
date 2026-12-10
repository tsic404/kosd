package controlplane

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// coverDesired wraps one submitted object as the desired state of a write.
func coverDesired(kind, namespace, name string, object map[string]any) desiredObject {
	object["apiVersion"] = "kos.tsic.top/v1beta1"
	object["kind"] = kind
	return desiredObject{
		Ref:    ObjectRef{Group: "kos.tsic.top", Kind: kind, Namespace: namespace, Name: name},
		Object: &unstructured.Unstructured{Object: object},
	}
}

// TestValidateDesired__refusesTheExecutorAnnotationAndBadBackupSelectors covers
// KOSD-C-105 and C-60: a user write may not claim an extension write's terminal
// result, and a backup selector must parse.
func TestValidateDesired__refusesTheExecutorAnnotationAndBadBackupSelectors(t *testing.T) {
	server := routingServer(t, nil)
	ctx := context.Background()

	annotated := coverDesired("Application", "default", "shop", map[string]any{
		"metadata": map[string]any{
			"name":        "shop",
			"namespace":   "default",
			"annotations": map[string]any{WriteFailureAnnotation: "true"},
		},
		"spec": map[string]any{},
	})
	if failure := server.validateDesired(ctx, annotated); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("annotated write = %v, want the executor-annotation refusal", failure)
	}

	malformed := coverDesired("Application", "default", "shop", map[string]any{
		"metadata": map[string]any{"name": "shop", "annotations": "not-a-map"},
		"spec":     map[string]any{},
	})
	if failure := server.validateDesired(ctx, malformed); failure != nil {
		t.Fatalf("a malformed annotation map = %v, want nil", failure)
	}

	emptySelector := coverDesired("BackupPolicy", "default", "nightly", map[string]any{"spec": map[string]any{}})
	if failure := server.validateDesired(ctx, emptySelector); failure != nil {
		t.Fatalf("a backup without a selector = %v, want nil", failure)
	}
	invalidSelector := coverDesired("BackupPolicy", "default", "nightly", map[string]any{
		"spec": map[string]any{"selector": "not a selector !!"},
	})
	if failure := server.validateDesired(ctx, invalidSelector); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("an invalid backup selector = %v, want the selector refusal", failure)
	}
	validSelector := coverDesired("BackupPolicy", "default", "nightly", map[string]any{
		"spec": map[string]any{"selector": "app=shop"},
	})
	if failure := server.validateDesired(ctx, validSelector); failure != nil {
		t.Fatalf("a valid backup selector = %v, want nil", failure)
	}

	volume := coverDesired("Volume", "default", "data", map[string]any{"spec": map[string]any{}})
	if failure := server.validateDesired(ctx, volume); failure != nil {
		t.Fatalf("a kind outside the matrix = %v, want nil", failure)
	}
}

// TestValidateDesired__appliesTheEndpointShapeMatrix covers C-43: an endpoint
// spec that can not be decoded, one that breaks the field matrix and one that
// follows it are told apart before any write.
func TestValidateDesired__appliesTheEndpointShapeMatrix(t *testing.T) {
	server := routingServer(t, nil)
	ctx := context.Background()

	undecodable := coverDesired("Endpoint", "default", "web", map[string]any{"spec": "not-a-spec"})
	if failure := server.validateDesired(ctx, undecodable); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("undecodable endpoint = %v, want the invalid-field refusal", failure)
	}

	missingTarget := coverDesired("Endpoint", "default", "web", map[string]any{
		"spec": map[string]any{"kind": "l4.tcp", "port": int64(8443)},
	})
	if failure := server.validateDesired(ctx, missingTarget); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("endpoint without a target = %v, want the matrix refusal", failure)
	}

	valid := coverDesired("Endpoint", "default", "web", map[string]any{
		"spec": map[string]any{"kind": "l4.tcp", "port": int64(8443), "targetApp": "shop"},
	})
	if failure := server.validateDesired(ctx, valid); failure != nil {
		t.Fatalf("a valid endpoint = %v, want nil", failure)
	}
}

// TestApplyOwner__writesTheValueTheSeamResolved covers C-60: the API writes the
// granted owner, an empty grant leaves the object alone, and an unreadable spec
// is a failure instead of a silent drop.
func TestApplyOwner__writesTheValueTheSeamResolved(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"owner": "mallory"}}}
	if failure := applyOwner(object, Grant{}); failure != nil {
		t.Fatalf("empty grant = %v, want nil", failure)
	}
	if owner := nestedText(object.Object, "spec", "owner"); owner != "mallory" {
		t.Fatalf("owner = %q, want the submitted value left alone", owner)
	}
	if failure := applyOwner(object, Grant{Owner: "alice"}); failure != nil {
		t.Fatalf("granted owner = %v, want nil", failure)
	}
	if owner := nestedText(object.Object, "spec", "owner"); owner != "alice" {
		t.Fatalf("owner = %q, want the granted value", owner)
	}

	broken := &unstructured.Unstructured{Object: map[string]any{"spec": "not-a-spec"}}
	if failure := applyOwner(broken, Grant{Owner: "alice"}); failure == nil {
		t.Fatal("an unreadable spec accepted an owner write")
	}
}

// TestDecodePageToken__refusesACursorOfAnotherQuery covers C-12's cursor
// binding: malformed cursors and one from another listing are refused instead
// of resuming silently.
func TestDecodePageToken__refusesACursorOfAnotherQuery(t *testing.T) {
	objectType := kernelTypeOf(t, "Application")
	namespace, selector := "default", ""
	if _, failure := decodePageToken("!!!", objectType, namespace, selector, ""); failure == nil {
		t.Fatal("an undecodable cursor was accepted")
	}
	notJSON := base64.RawURLEncoding.EncodeToString([]byte("not-json"))
	if _, failure := decodePageToken(notJSON, objectType, namespace, selector, ""); failure == nil {
		t.Fatal("a cursor that is not JSON was accepted")
	}
	other := encodePageToken(kernelTypeOf(t, "Volume"), namespace, selector, "", "kos.tsic.top/Volume//data")
	if _, failure := decodePageToken(other, objectType, namespace, selector, ""); failure == nil {
		t.Fatal("a cursor of another class was accepted")
	}
	matching := encodePageToken(objectType, namespace, selector, "", "kos.tsic.top/Application/default/shop")
	if last, failure := decodePageToken(matching, objectType, namespace, selector, ""); failure != nil || last == "" {
		t.Fatalf("matching cursor = %q %v, want the last reference", last, failure)
	}
}

// coverChannelType is the notification Channel class the credential cases use.
func coverChannelType() ObjectType {
	return ObjectType{
		Group:    notification.APIGroup,
		Version:  notification.ObjectVersion,
		Kind:     notification.KindChannel,
		Resource: notification.ResourceChannel,
	}
}

// TestTakeChannelCredential__refusesValuesThatAreNotAJSONObject covers
// NOTIFY-C-5 and KOSD-C-14: the credential leaves the object only when it is a
// JSON object, and every other shape is refused with its own message.
func TestTakeChannelCredential__refusesValuesThatAreNotAJSONObject(t *testing.T) {
	cases := map[string]map[string]any{
		"spec not an object":    {"spec": "not-a-spec"},
		"credential not text":   {"spec": map[string]any{"credential": int64(7)}},
		"credential not json":   {"spec": map[string]any{"credential": "not json"}},
		"credential not object": {"spec": map[string]any{"credential": "[1]"}},
		"annotations not map": {
			"metadata": map[string]any{"annotations": "not-a-map"},
			"spec":     map[string]any{"credential": channelCredential},
		},
	}
	for name, object := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, failure := takeChannelCredential(&unstructured.Unstructured{Object: object}); failure == nil || failure.Code != CodeInvalidField {
				t.Fatalf("failure = %v, want the invalid-field refusal", failure)
			}
		})
	}

	valid := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{},
		"spec":     map[string]any{"credential": channelCredential},
	}}
	credential, found, failure := takeChannelCredential(valid)
	if failure != nil || !found || credential != channelCredential {
		t.Fatalf("credential = %q %v %v, want the declared value", credential, found, failure)
	}
	if _, still := valid.Object["spec"].(map[string]any)["credential"]; still {
		t.Fatal("the credential stayed in the object")
	}
	if revision := nestedText(valid.Object, "metadata", "annotations", notification.CredentialRevisionAnnotation); revision != channelCredentialRevision(channelCredential) {
		t.Fatalf("revision = %q, want the credential digest", revision)
	}

	if credential, found, failure := takeChannelCredential(&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}); failure != nil || found || credential != "" {
		t.Fatalf("a channel without a credential = %q %v %v, want none", credential, found, failure)
	}
}

// TestRestoreChannelCredential__reportsAFailedRestore covers NOTIFY-C-5's undo:
// a registration whose object write failed is put back, and a restore that
// fails is reported without failing the write again.
func TestRestoreChannelCredential__reportsAFailedRestore(t *testing.T) {
	server := routingServer(t, nil)
	server.restoreChannelCredential(context.Background(), "alerts", nil)

	called := false
	server.restoreChannelCredential(context.Background(), "alerts", func(context.Context) error {
		called = true
		return errors.New("store down")
	})
	if !called {
		t.Fatal("the restore was not attempted")
	}
}

// TestNormalizeChannelCredentialRevision__carriesTheStoredDigest covers
// NOTIFY-C-10: a channel write that keeps the credential keeps its revision, so
// the diff is the stored state.
func TestNormalizeChannelCredentialRevision__carriesTheStoredDigest(t *testing.T) {
	channelType := coverChannelType()
	revision := channelCredentialRevision(channelCredential)
	current := map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{
			notification.CredentialRevisionAnnotation: revision,
		}},
	}
	desired := desiredObject{
		Type:   channelType,
		Ref:    ObjectRef{Group: notification.APIGroup, Kind: notification.KindChannel, Namespace: "default", Name: "alerts"},
		Object: &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{}}},
	}
	normalized := normalizeChannelCredentialRevision(desired, current)
	if got := nestedText(normalized.Object.Object, "metadata", "annotations", notification.CredentialRevisionAnnotation); got != revision {
		t.Fatalf("revision = %q, want the stored digest", got)
	}

	if got := normalizeChannelCredentialRevision(desired, nil); got.Object != desired.Object {
		t.Fatal("a missing stored object was normalized")
	}

	unannotatable := desiredObject{
		Type:   channelType,
		Ref:    desired.Ref,
		Object: &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"annotations": "not-a-map"}}},
	}
	if got := normalizeChannelCredentialRevision(unannotatable, current); got.Object != unannotatable.Object {
		t.Fatal("an object that cannot carry annotations was rewritten")
	}
}
