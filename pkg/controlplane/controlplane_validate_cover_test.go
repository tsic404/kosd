package controlplane

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	credentialpkg "github.com/tsic404/kosd/pkg/credential"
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

// TestTakeChannelCredential__extractsTheFormalBearerToken covers NOTIFY-C-1,
// NOTIFY-C-5 and KOSD-C-14: the write-only token leaves the object in its
// canonical stored shape, while legacy or malformed shapes are refused.
func TestTakeChannelCredential__extractsTheFormalBearerToken(t *testing.T) {
	cases := map[string]map[string]any{
		"spec not an object":       {"spec": "not-a-spec"},
		"configuration not object": {"spec": map[string]any{"type": "webhook", "configuration": "not-an-object"}},
		"token not text":           {"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"bearerToken": int64(7)}}},
		"empty token":              {"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"bearerToken": ""}}},
		"token invalid characters": {"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"bearerToken": "not a token"}}},
		"token only padding":       {"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"bearerToken": "=="}}},
		"legacy credential field":  {"spec": map[string]any{"credential": channelCredential}},
		"annotations not map": {
			"metadata": map[string]any{"annotations": "not-a-map"},
			"spec":     map[string]any{"type": "webhook", "configuration": map[string]any{"bearerToken": channelBearerToken}},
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
		"metadata": map[string]any{"annotations": map[string]any{
			credentialpkg.CredentialRevisionAnnotation: "9",
			"example.test/note":                        "kept",
		}},
		"spec": map[string]any{
			"type": "webhook",
			"configuration": map[string]any{
				"endpoint":    channelEndpoint,
				"bearerToken": channelBearerToken,
			},
		},
	}}
	credential, found, failure := takeChannelCredential(valid)
	if failure != nil || !found || credential != channelCredential {
		t.Fatalf("credential = %q %v %v, want the declared value", credential, found, failure)
	}
	configuration := valid.Object["spec"].(map[string]any)["configuration"].(map[string]any)
	if _, still := configuration["bearerToken"]; still {
		t.Fatal("the credential stayed in the object")
	}
	annotations := valid.GetAnnotations()
	if _, present := annotations[credentialpkg.CredentialRevisionAnnotation]; present {
		t.Fatal("the reserved revision annotation stayed in the object")
	}
	if annotations["example.test/note"] != "kept" {
		t.Fatal("an unrelated annotation was dropped with the reserved key")
	}

	if credential, found, failure := takeChannelCredential(&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"type": "webhook", "configuration": map[string]any{"endpoint": channelEndpoint}}}}); failure != nil || found || credential != "" {
		t.Fatalf("a channel without a credential = %q %v %v, want none", credential, found, failure)
	}

	explicitNull := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"type": "webhook",
			"configuration": map[string]any{
				"endpoint":    channelEndpoint,
				"bearerToken": nil,
			},
		},
	}}
	if credential, found, failure := takeChannelCredential(explicitNull); failure != nil || !found || credential != "" {
		t.Fatalf("explicit null bearer token = %q %v %v, want a clear", credential, found, failure)
	}
}

// TestRestoreChannelCredential__reportsAFailedRestore covers NOTIFY-C-5's undo:
// a registration whose object write failed is put back, and a restore that
// fails is reported without failing the write again.
func TestRestoreChannelCredential__reportsAFailedRestore(t *testing.T) {
	server := routingServer(t, nil)
	if err := server.restoreChannelCredential(context.Background(), "alerts", nil); err != nil {
		t.Fatalf("nil restore = %v, want nil", err)
	}

	called := false
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	err := server.restoreChannelCredential(canceled, "alerts", func(restoreCtx context.Context) error {
		called = true
		if restoreCtx.Err() != nil {
			t.Errorf("restore context inherited request cancellation: %v", restoreCtx.Err())
		}
		if _, bounded := restoreCtx.Deadline(); !bounded {
			t.Error("restore context has no deadline")
		}
		return errors.New("store down")
	})
	if !called || err == nil {
		t.Fatal("the restore was not attempted")
	}
}

// TestNormalizeChannelCredentialRevision__carriesTheStoredRevision covers
// NOTIFY-C-10 and KOSD-C-16: a plan or idempotency comparison projects the
// revision the store holds, or the revision a credential change would become,
// so the diff names only the fields the write changes.
func TestNormalizeChannelCredentialRevision__carriesTheStoredRevision(t *testing.T) {
	channelType := coverChannelType()
	current := map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{
			credentialpkg.CredentialRevisionAnnotation: "3",
		}},
	}
	desired := desiredObject{
		Type:   channelType,
		Ref:    ObjectRef{Group: notification.APIGroup, Kind: notification.KindChannel, Name: "alerts"},
		Object: &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{}}},
	}
	server := channelServer(credentialStoreWith("alerts", channelCredential, 3), nil, nil, nil, nil, nil)
	normalized, failure := server.normalizeChannelCredentialRevision(context.Background(), desired, current)
	if failure != nil {
		t.Fatalf("normalize a confirmed revision = %+v, want no failure", failure)
	}
	if got := nestedText(normalized.Object.Object, "metadata", "annotations", credentialpkg.CredentialRevisionAnnotation); got != "3" {
		t.Fatalf("revision = %q, want the stored revision 3", got)
	}

	changing := desired
	changing.HasCredential, changing.Credential = true, `{"bearerToken":"new"}`
	normalized, failure = server.normalizeChannelCredentialRevision(context.Background(), changing, current)
	if failure != nil {
		t.Fatalf("normalize a credential change = %+v, want no failure", failure)
	}
	if got := nestedText(normalized.Object.Object, "metadata", "annotations", credentialpkg.CredentialRevisionAnnotation); got != "4" {
		t.Fatalf("predicted revision = %q, want the next revision 4", got)
	}

	if got, failure := server.normalizeChannelCredentialRevision(context.Background(), desired, nil); failure != nil || got.Object != desired.Object {
		t.Fatal("a missing stored object was normalized")
	}

	unannotatable := desiredObject{
		Type:   channelType,
		Ref:    desired.Ref,
		Object: &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"annotations": "not-a-map"}}},
	}
	if got, failure := server.normalizeChannelCredentialRevision(context.Background(), unannotatable, current); failure != nil || got.Object != unannotatable.Object {
		t.Fatal("an object that cannot carry annotations was rewritten")
	}

	withoutStore := channelServer(nil, nil, nil, nil, nil, nil)
	fallback, failure := withoutStore.normalizeChannelCredentialRevision(context.Background(), desired, current)
	if failure != nil {
		t.Fatalf("normalize without a store = %+v, want no failure", failure)
	}
	if got := nestedText(fallback.Object.Object, "metadata", "annotations", credentialpkg.CredentialRevisionAnnotation); got != "3" {
		t.Fatalf("fallback revision = %q, want the current annotation kept", got)
	}

	unconfirmed := map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{
			credentialpkg.CredentialRevisionAnnotation: "1",
		}},
	}
	if got, failure := server.normalizeChannelCredentialRevision(context.Background(), desired, unconfirmed); failure == nil ||
		failure.Code != CodeCredentialRevisionProjectionFailed || failure.SideEffects != SideEffectsNone ||
		got.Object != desired.Object {
		t.Fatalf("unconfirmed projection = %+v / %+v, want the stored revision refused without a rewrite", got, failure)
	}
}
