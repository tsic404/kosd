package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// channelClass reports whether a class is the notification product's Channel
// class, the one class whose configuration carries a credential (NOTIFY-C-5).
func channelClass(objectType ObjectType) bool {
	return objectType.Group == notification.APIGroup && objectType.Kind == notification.KindChannel
}

// takeChannelCredential removes the write-only credential from one channel
// manifest and stamps the revision the delivery grant reads (NOTIFY-C-5,
// NOTIFY-C-10). The value never stays in the object, so no stored channel,
// record, projection, log or audit entry can carry it (KOSD-C-14).
func takeChannelCredential(object *unstructured.Unstructured) (string, bool, *Error) {
	// The revision is the control plane's record of the stored credential, so a
	// body that sets it is ignored rather than trusted (NOTIFY-C-10).
	unstructured.RemoveNestedField(object.Object, "metadata", "annotations", notification.CredentialRevisionAnnotation)
	value, found, err := unstructured.NestedFieldNoCopy(object.Object, "spec", "credential")
	if err != nil {
		return "", false, invalidField("渠道凭据必须是认证对象的 JSON 字符串")
	}
	if !found {
		return "", false, nil
	}
	unstructured.RemoveNestedField(object.Object, "spec", "credential")
	credential, isText := value.(string)
	if !isText {
		return "", false, invalidField("渠道凭据必须是认证对象的 JSON 字符串")
	}
	if credential != "" && (!json.Valid([]byte(credential)) || !strings.HasPrefix(strings.TrimSpace(credential), "{")) {
		return "", false, invalidField("渠道凭据必须是认证对象的 JSON 对象")
	}
	if err := unstructured.SetNestedField(object.Object, channelCredentialRevision(credential),
		"metadata", "annotations", notification.CredentialRevisionAnnotation); err != nil {
		return "", false, invalidField("metadata.annotations 必须是对象")
	}
	return credential, true, nil
}

// channelCredentialRevision is the non-sensitive revision a channel carries for
// its credential: a digest that changes exactly when the credential does, so a
// repeated write of the same configuration stays idempotent (C-12) while a
// credential change moves the config version the delivery grant matches
// (NOTIFY-C-10).
func channelCredentialRevision(credential string) string {
	digest := sha256.Sum256([]byte(credential))
	return hex.EncodeToString(digest[:])
}

// commitChannelCredential registers the credential one channel write carries
// and returns the restore that puts back the previous registration. A write
// that carries a credential without a wired store is refused, never stored in
// the object (KOSD-C-14).
func (s *Server) commitChannelCredential(ctx context.Context, object desiredObject) (notification.Restore, *Error) {
	if !object.HasCredential {
		return nil, nil
	}
	if s.channelCredentials == nil {
		return nil, internal(StageApply, "控制面没有配置渠道凭据存储")
	}
	restore, err := s.channelCredentials.Put(ctx, object.Ref.Name, notification.NewCredential(object.Credential))
	if err != nil {
		// The error is not logged: a store failure may echo the patch it refused,
		// and the credential must not reach a log (KOSD-C-14).
		if s.log != nil {
			s.log.Error("store the channel credential", "channel", object.Ref.Name)
		}
		return nil, &Error{
			Code:        CodeWriteFailed,
			Message:     "渠道 " + object.Ref.Name + " 的凭据未能存储",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}
	}
	return restore, nil
}

// restoreChannelCredential undoes a credential registration whose object write
// failed, so a refused write leaves no credential behind (NOTIFY-C-5).
func (s *Server) restoreChannelCredential(ctx context.Context, channel string, restore notification.Restore) {
	if restore == nil {
		return
	}
	if err := restore(ctx); err != nil && s.log != nil {
		s.log.Error("restore the channel credential after a refused object write", "channel", channel)
	}
}

// normalizeChannelCredentialRevision carries the stored credential revision
// onto a desired channel that writes no credential, so the diff a plan or an
// idempotency check reports is the stored state the write then converges to
// (KOSD-C-62, NOTIFY-C-10). Without it a credential-keeping edit reads as one
// that drops the revision.
func normalizeChannelCredentialRevision(object desiredObject, current map[string]any) desiredObject {
	if !channelClass(object.Type) || object.HasCredential || current == nil || object.Object == nil {
		return object
	}
	revision := nestedText(current, "metadata", "annotations", notification.CredentialRevisionAnnotation)
	if revision == "" || object.Object.GetAnnotations()[notification.CredentialRevisionAnnotation] == revision {
		return object
	}
	normalized := object.Object.DeepCopy()
	if err := unstructured.SetNestedField(normalized.Object, revision,
		"metadata", "annotations", notification.CredentialRevisionAnnotation); err != nil {
		return object
	}
	object.Object = normalized
	return object
}
