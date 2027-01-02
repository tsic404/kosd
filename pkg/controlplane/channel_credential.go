package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	credentialpkg "github.com/tsic404/kosd/pkg/credential"
)

// keyedMutex serializes channel credential operations by channel identity.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func (m *keyedMutex) lock(key string) func() {
	m.mu.Lock()
	if m.locks == nil {
		m.locks = map[string]*sync.Mutex{}
	}
	lock, ok := m.locks[key]
	if !ok {
		lock = &sync.Mutex{}
		m.locks[key] = lock
	}
	m.mu.Unlock()
	lock.Lock()
	return lock.Unlock
}

// lockChannelWrite serializes one channel's credential commit, object
// projection and compensation, so two same-channel writes cannot share a
// revision or restore over each other (NOTIFY-C-10).
func (s *Server) lockChannelWrite(objectType ObjectType, ref ObjectRef) func() {
	if !channelClass(objectType) {
		return func() {}
	}
	return s.channelWrites.lock(ref.Namespace + "\x00" + ref.Name)
}

// ChannelCredentialStore is the credential store the control plane writes
// channels through. The product's store only knows whether a credential is
// set; the control plane also persists and projects the revision NOTIFY-C-10
// defines and rolls one write back when the projection fails.
type ChannelCredentialStore interface {
	notification.CredentialStore
	// PutRevision persists one credential change and returns the resulting
	// revision and the restore that puts the previous record back.
	PutRevision(ctx context.Context, channel, credential string) (int64, notification.Restore, error)
	// Stored reads one channel's stored credential and revision; a cleared
	// record still exists with an empty credential and its revision.
	Stored(ctx context.Context, channel string) (string, int64, bool, error)
}

// channelClass reports whether a class is the notification product's Channel
// class, the one class whose configuration carries a credential (NOTIFY-C-5).
func channelClass(objectType ObjectType) bool {
	return objectType.Group == notification.APIGroup && objectType.Kind == notification.KindChannel
}

// channelKindOf reads the submitted channel type from the formal spec.type
// field (NOTIFY-C-1).
func channelKindOf(raw map[string]any) string {
	spec, ok := raw["spec"].(map[string]any)
	if !ok {
		return ""
	}
	return text(spec["type"])
}

// supportedChannelKind reports whether NOTIFY-C-1 lists kind as supported.
// The reserved-annotation rule applies only once the type is supported
// (KOSD-C-16).
func supportedChannelKind(kind string) bool {
	for _, supported := range notification.SupportedChannelKinds() {
		if kind == supported {
			return true
		}
	}
	return false
}

// checkChannelReservedAnnotation refuses an Owner write that sets, overwrites
// or explicitly deletes the control-plane-maintained revision annotation on a
// supported channel type (KOSD-C-16). An absent or unsupported type leaves the
// key an ordinary unknown annotation; omitting it requests no change.
func checkChannelReservedAnnotation(raw map[string]any, objectType ObjectType, ref ObjectRef) *Error {
	if !channelClass(objectType) || !supportedChannelKind(channelKindOf(raw)) {
		return nil
	}
	metadata, ok := raw["metadata"].(map[string]any)
	if !ok {
		return nil
	}
	reserved := false
	switch annotations := metadata["annotations"].(type) {
	case map[string]any:
		_, reserved = annotations[credentialpkg.CredentialRevisionAnnotation]
	case map[string]string:
		_, reserved = annotations[credentialpkg.CredentialRevisionAnnotation]
	}
	if !reserved {
		return nil
	}
	return reservedAnnotation("注解 " + credentialpkg.CredentialRevisionAnnotation + " 由控制面维护，请求不能设置或删除").about(ref)
}

// takeChannelCredential removes the write-only bearer token from one channel
// manifest and returns the canonical stored credential object (NOTIFY-C-1,
// NOTIFY-C-5). The revision annotation is the control plane's projection, so a
// submitted key is dropped rather than trusted (KOSD-C-16).
func takeChannelCredential(object *unstructured.Unstructured) (string, bool, *Error) {
	if metadata, ok := object.Object["metadata"].(map[string]any); ok {
		if annotations, present := metadata["annotations"]; present && annotations != nil {
			switch annotations.(type) {
			case map[string]any, map[string]string:
			default:
				return "", false, invalidField("metadata.annotations 必须是对象")
			}
		}
	}
	unstructured.RemoveNestedField(object.Object, "metadata", "annotations", credentialpkg.CredentialRevisionAnnotation)
	rawSpec, present := object.Object["spec"]
	if !present {
		return "", false, nil
	}
	spec, ok := rawSpec.(map[string]any)
	if !ok {
		return "", false, invalidField("spec 必须是对象")
	}
	if _, legacy := spec["credential"]; legacy {
		return "", false, invalidField("渠道凭据必须使用 spec.configuration.bearerToken")
	}
	rawConfiguration, present := spec["configuration"]
	if !present {
		return "", false, nil
	}
	configuration, ok := rawConfiguration.(map[string]any)
	if !ok {
		return "", false, invalidField("spec.configuration 必须是对象")
	}
	value, present := configuration["bearerToken"]
	if !present {
		return "", false, nil
	}
	unstructured.RemoveNestedField(object.Object, "spec", "configuration", "bearerToken")
	if value == nil {
		return "", true, nil
	}
	token, ok := value.(string)
	if !ok {
		return "", false, invalidField("spec.configuration.bearerToken 必须是字符串或 null")
	}
	if len(token) > 2048 || !validBearerToken(token) {
		return "", false, invalidField("spec.configuration.bearerToken 不是有效的 Bearer token")
	}
	encoded, err := json.Marshal(struct {
		BearerToken string `json:"bearerToken"`
	}{BearerToken: token})
	if err != nil {
		return "", false, invalidField("spec.configuration.bearerToken 不是有效的 Bearer token")
	}
	return string(encoded), true, nil
}

// validBearerToken reports whether a non-empty token uses only RFC 6750
// Bearer token characters plus trailing padding (NOTIFY-C-1).
func validBearerToken(token string) bool {
	if len(token) == 0 || len(token) > 2048 {
		return false
	}
	hasValue := false
	for index := 0; index < len(token); index++ {
		character := token[index]
		switch {
		case character >= 'a' && character <= 'z':
			hasValue = true
		case character >= 'A' && character <= 'Z':
			hasValue = true
		case character >= '0' && character <= '9':
			hasValue = true
		case strings.ContainsRune("-._~+/", rune(character)):
			hasValue = true
		case character == '=':
			if !hasValue {
				return false
			}
			for rest := index; rest < len(token); rest++ {
				if token[rest] != '=' {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	return hasValue
}

// nextCredentialRevision predicts the revision PutRevision assigns without
// touching the store, so a plan and an idempotency check report the projection
// the write lands (NOTIFY-C-10). ok is false when an increment would overflow
// the stored non-negative int64 revision, matching the store's write guard.
func nextCredentialRevision(storedCredential string, storedRevision int64, exists bool, credential string) (int64, bool) {
	if exists && credential == storedCredential {
		return storedRevision, true
	}
	if exists {
		if storedRevision == math.MaxInt64 {
			return 0, false
		}
		return storedRevision + 1, true
	}
	if credential != "" {
		return 1, true
	}
	return 0, true
}

// channelRevisionConfirmed reports whether the channel object already projects
// the stored revision. A mismatch means the stored record came from a write
// whose projection was never confirmed, so an update that omits the credential
// must not adopt it (NOTIFY-C-10).
func channelRevisionConfirmed(current map[string]any, revision int64) bool {
	projected := nestedText(current, "metadata", "annotations", credentialpkg.CredentialRevisionAnnotation)
	if projected == "" {
		projected = "0"
	}
	return projected == strconv.FormatInt(revision, 10)
}

// channelRevisionUnconfirmed refuses a credential-omitting update while the
// stored revision is not the one the channel object projects.
func channelRevisionUnconfirmed(ref ObjectRef) *Error {
	return (&Error{
		Code:        CodeCredentialRevisionProjectionFailed,
		Message:     "渠道 " + ref.Name + " 的凭据修订尚未确认，请重试凭据设置",
		Stage:       StageApply,
		Retryable:   true,
		SideEffects: SideEffectsNone,
	}).about(ref)
}

// commitChannelCredential persists the credential change a channel write
// carries and returns the revision to project. A create without a credential
// starts at revision 0; an update that omits the credential leaves the stored
// record alone (NOTIFY-C-10).
func (s *Server) commitChannelCredential(ctx context.Context, object desiredObject, create bool) (int64, notification.Restore, *Error) {
	if !channelClass(object.Type) || (!create && !object.HasCredential) {
		return -1, nil, nil
	}
	if s.channelCredentials == nil {
		if object.HasCredential {
			return 0, nil, internal(StageApply, "控制面没有配置渠道凭据存储")
		}
		return 0, nil, nil
	}
	revision, restore, err := s.channelCredentials.PutRevision(ctx, object.Ref.Name, object.Credential)
	if err != nil {
		if errors.Is(err, credentialpkg.ErrStoreUnavailable) {
			sideEffects := SideEffectsNone
			if errors.Is(err, credentialpkg.ErrWriteUnconfirmed) {
				sideEffects = SideEffectsUnknown
			}
			return 0, nil, (&Error{
				Code:               CodeCredentialStoreUnavailable,
				Message:            "渠道 " + object.Ref.Name + " 的凭据存储暂不可用",
				Stage:              StageApply,
				Retryable:          true,
				RequiresUserAction: false,
				SideEffects:        sideEffects,
			}).about(object.Ref)
		}
		// The error is not logged: a store failure may echo the patch it refused,
		// and the credential must not reach a log (KOSD-C-14).
		if s.log != nil {
			s.log.Error("store the channel credential", "channel", object.Ref.Name)
		}
		return 0, nil, &Error{
			Code:        CodeWriteFailed,
			Message:     "渠道 " + object.Ref.Name + " 的凭据未能存储",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}
	}
	return revision, restore, nil
}

// channelProjectionFailed reports a channel credential write whose revision
// annotation could not be confirmed and was rolled back (NOTIFY-C-10).
func channelProjectionFailed(ref ObjectRef) *Error {
	return projectionFailed(ref, "渠道 "+ref.Name+" 的凭据修订未能投影，本次写入已回滚，请重试")
}

// channelProjectionUnknown reports a credential projection whose outcome or
// rollback could not be confirmed (NOTIFY-C-10).
func channelProjectionUnknown(ref ObjectRef, message string) *Error {
	return (&Error{
		Code:        CodeCredentialRevisionProjectionFailed,
		Message:     message,
		Stage:       StageApply,
		Retryable:   true,
		SideEffects: SideEffectsUnknown,
	}).about(ref)
}

// projectChannelCredentialRevision stamps the control-plane-maintained
// revision onto a desired channel object (KOSD-C-16).
func projectChannelCredentialRevision(object desiredObject, revision int64) (desiredObject, *Error) {
	if object.Object == nil {
		return object, nil
	}
	metadata, ok := object.Object.Object["metadata"].(map[string]any)
	if !ok {
		return object, invalidField("metadata 必须是对象").about(object.Ref)
	}
	annotations := map[string]any{}
	switch existing := metadata["annotations"].(type) {
	case nil:
	case map[string]any:
		for key, value := range existing {
			annotations[key] = value
		}
	case map[string]string:
		for key, value := range existing {
			annotations[key] = value
		}
	default:
		return object, invalidField("metadata.annotations 必须是对象").about(object.Ref)
	}
	annotations[credentialpkg.CredentialRevisionAnnotation] = strconv.FormatInt(revision, 10)
	projected := object.Object.DeepCopy()
	if err := unstructured.SetNestedField(projected.Object, annotations, "metadata", "annotations"); err != nil {
		return object, internal(StageApply, "无法投影渠道凭据修订").about(object.Ref)
	}
	object.Object = projected
	return object, nil
}

// carryChannelCredentialRevision keeps the stored annotation on a desired
// object when the credential store cannot report the authoritative revision.
func carryChannelCredentialRevision(object desiredObject, current map[string]any) desiredObject {
	if object.Object == nil || current == nil {
		return object
	}
	revision := nestedText(current, "metadata", "annotations", credentialpkg.CredentialRevisionAnnotation)
	if revision == "" {
		return object
	}
	normalized := object.Object.DeepCopy()
	if err := unstructured.SetNestedField(normalized.Object, revision,
		"metadata", "annotations", credentialpkg.CredentialRevisionAnnotation); err != nil {
		return object
	}
	object.Object = normalized
	return object
}

// storedChannelCredential reads one channel's stored record; known is false
// when no store is wired or the read failed.
func (s *Server) storedChannelCredential(ctx context.Context, channel string) (string, int64, bool, bool, error) {
	if s.channelCredentials == nil {
		return "", 0, false, false, nil
	}
	credential, revision, exists, err := s.channelCredentials.Stored(ctx, channel)
	if err != nil {
		if errors.Is(err, credentialpkg.ErrStoreUnavailable) {
			return "", 0, false, false, err
		}
		if s.log != nil {
			s.log.Error("read the channel credential revision", "channel", channel)
		}
		return "", 0, false, false, nil
	}
	return credential, revision, exists, true, nil
}

func credentialStoreUnavailable(ref ObjectRef, stage Stage) *Error {
	return (&Error{
		Code:               CodeCredentialStoreUnavailable,
		Message:            "渠道 " + ref.Name + " 的凭据存储暂不可用",
		Stage:              stage,
		Retryable:          true,
		RequiresUserAction: false,
		SideEffects:        SideEffectsNone,
	}).about(ref)
}

// normalizeChannelCredentialRevision carries the revision the desired channel
// must project into a plan or an idempotency comparison (KOSD-C-62,
// NOTIFY-C-10). A write that carries a credential predicts the revision it
// would persist; a write that omits it keeps the stored revision only when the
// channel object already projects that revision. An unconfirmed stored record
// must converge before a credential-omitting update may proceed.
func (s *Server) normalizeChannelCredentialRevision(ctx context.Context, object desiredObject, current map[string]any) (desiredObject, *Error) {
	if !channelClass(object.Type) || object.Object == nil {
		return object, nil
	}
	if object.HasCredential {
		storedCredential, storedRevision, exists, known, err := s.storedChannelCredential(ctx, object.Ref.Name)
		if err != nil {
			return object, credentialStoreUnavailable(object.Ref, StageApply)
		}
		if !known {
			return object, nil
		}
		revision, ok := nextCredentialRevision(storedCredential, storedRevision, exists, object.Credential)
		if !ok {
			return object, credentialStoreUnavailable(object.Ref, StageApply)
		}
		projected, projectFailure := projectChannelCredentialRevision(object, revision)
		return projected, projectFailure
	}
	if current == nil {
		return object, nil
	}
	if _, revision, _, known, err := s.storedChannelCredential(ctx, object.Ref.Name); err != nil {
		return object, credentialStoreUnavailable(object.Ref, StageApply)
	} else if known {
		if !channelRevisionConfirmed(current, revision) {
			return object, channelRevisionUnconfirmed(object.Ref)
		}
		projected, _ := projectChannelCredentialRevision(object, revision)
		return projected, nil
	}
	return carryChannelCredentialRevision(object, current), nil
}

// restoreChannelCredential undoes a credential registration whose object write
// failed, so a refused write leaves no credential behind (NOTIFY-C-5).
func (s *Server) projectionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := s.timeout
	if timeout <= 0 {
		timeout = defaultOperationTimeout
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

func (s *Server) restoreChannelCredential(ctx context.Context, channel string, restore notification.Restore) error {
	if restore == nil {
		return nil
	}
	restoreCtx, cancel := s.projectionContext(ctx)
	defer cancel()
	if err := restore(restoreCtx); err != nil {
		if s.log != nil {
			s.log.Error("restore the channel credential after a refused object write", "channel", channel)
		}
		return err
	}
	return nil
}

// readChannelProjection reads the live channel object to decide whether a
// failed write actually landed; a missing object is a confirmed miss.
func (s *Server) readChannelProjection(ctx context.Context, objectType ObjectType, ref ObjectRef) (*unstructured.Unstructured, error) {
	readCtx, cancel := s.projectionContext(ctx)
	defer cancel()
	observed, err := resourceOf(s.dynamic, objectType, ref.Namespace).Get(readCtx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return observed, err
}

// channelProjectionLanded reports whether the stored record matches the
// revision and credential a channel object projects.
func (s *Server) channelProjectionLanded(ctx context.Context, object desiredObject, revision int64) bool {
	if !object.HasCredential {
		return true
	}
	readCtx, cancel := s.projectionContext(ctx)
	defer cancel()
	stored, storedRevision, exists, known, _ := s.storedChannelCredential(readCtx, object.Ref.Name)
	if !known {
		return false
	}
	if exists {
		return storedRevision == revision && stored == object.Credential
	}
	return revision == 0 && object.Credential == ""
}

// settleChannelProjectionFailure reconciles a failed channel object write: a
// write that landed but lost its answer keeps the stored revision, a confirmed
// rejection restores the previous credential even when the object readback is
// unavailable, and an outcome that may still commit reports unknown instead of
// claiming a rollback (NOTIFY-C-10, KOSD-TC-236).
func (s *Server) settleChannelProjectionFailure(ctx context.Context, object desiredObject, submitted *unstructured.Unstructured, revision int64, restore notification.Restore, failure *Error) *Error {
	if !channelClass(object.Type) {
		return failure
	}
	if !object.HasCredential {
		if err := s.restoreChannelCredential(ctx, object.Ref.Name, restore); err != nil {
			copied := *failure
			copied.SideEffects = SideEffectsUnknown
			copied.Message = "渠道 " + object.Ref.Name + " 的凭据修订未能投影，回滚结果未能确认，请重试"
			return &copied
		}
		return failure
	}
	if submitted == nil {
		return s.settleConfirmedChannelRejection(ctx, object, restore)
	}
	observed, readErr := s.readChannelProjection(ctx, object.Type, object.Ref)
	if readErr != nil {
		if s.log != nil {
			s.log.Error("read back the channel projection", "channel", object.Ref.Name, "error", readErr)
		}
		if failure == nil || failure.SideEffects != SideEffectsNone {
			return channelProjectionUnknown(object.Ref, "渠道 "+object.Ref.Name+" 的凭据修订写入结果未能确认，请重试")
		}
		return s.settleConfirmedChannelRejection(ctx, object, restore)
	}
	if observed != nil && len(changes(observed.Object, submitted.Object)) == 0 {
		if s.channelProjectionLanded(ctx, object, revision) {
			if s.log != nil {
				s.log.Warn("channel credential projection landed after a failed write answer", "channel", object.Ref.Name)
			}
			return nil
		}
		return channelProjectionUnknown(object.Ref, "渠道 "+object.Ref.Name+" 的凭据修订已写入对象，但存储修订未能确认，请重试")
	}
	// A single read showing the old object cannot prove an unfinished write
	// will not commit later. Only a failure that confirms the write was
	// rejected or terminated without committing allows restoring the previous
	// credential; anything else could still project the new annotation against
	// the old Secret (NOTIFY-C-10, KOSD-TC-236).
	if failure == nil || failure.SideEffects != SideEffectsNone {
		if s.log != nil {
			s.log.Warn("channel credential projection outcome remains unknown", "channel", object.Ref.Name)
		}
		return channelProjectionUnknown(object.Ref, "渠道 "+object.Ref.Name+" 的凭据修订写入结果尚未确认，请重试")
	}
	return s.settleConfirmedChannelRejection(ctx, object, restore)
}

// settleConfirmedChannelRejection restores the previous credential after a
// write that is known not to have committed, distinguishing a confirmed
// rollback from a restore whose outcome is unknown (NOTIFY-C-10).
func (s *Server) settleConfirmedChannelRejection(ctx context.Context, object desiredObject, restore notification.Restore) *Error {
	if err := s.restoreChannelCredential(ctx, object.Ref.Name, restore); err != nil {
		return channelProjectionUnknown(object.Ref, "渠道 "+object.Ref.Name+" 的凭据修订未能投影，回滚结果未能确认，请重试")
	}
	return channelProjectionFailed(object.Ref)
}

// revisionedCredentialStore adapts a plain notification.CredentialStore with
// in-process revisions. The production store persists them beside the Secret
// (credential.ClusterCredentials); this adapter serves memory and test stores.
type revisionedCredentialStore struct {
	store   notification.CredentialStore
	mutex   sync.Mutex
	records map[string]revisionedCredentialRecord
}

type revisionedCredentialRecord struct {
	credential string
	revision   int64
}

// untrackedCredential marks an underlying plain store that already holds a
// credential for the channel. It is never a valid stored credential (those are
// JSON objects), so a clear or change is predicted as the next revision.
const untrackedCredential = "\x00configured"

func adaptChannelCredentialStore(store notification.CredentialStore) ChannelCredentialStore {
	if store == nil {
		return nil
	}
	if revisioned, ok := store.(ChannelCredentialStore); ok {
		return revisioned
	}
	return &revisionedCredentialStore{store: store, records: map[string]revisionedCredentialRecord{}}
}

// Put implements notification.CredentialStore.
func (r *revisionedCredentialStore) Put(ctx context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	_, restore, err := r.PutRevision(ctx, channel, credential.Reveal())
	return restore, err
}

// Configured implements notification.CredentialStore.
func (r *revisionedCredentialStore) Configured(ctx context.Context, channel string) (bool, error) {
	r.mutex.Lock()
	record, tracked := r.records[channel]
	r.mutex.Unlock()
	if tracked {
		return record.credential != "", nil
	}
	return r.store.Configured(ctx, channel)
}

// PutRevision implements ChannelCredentialStore.
func (r *revisionedCredentialStore) PutRevision(ctx context.Context, channel, credential string) (int64, notification.Restore, error) {
	r.mutex.Lock()
	previous, tracked := r.records[channel]
	existed := tracked
	if !existed {
		configured, err := r.store.Configured(ctx, channel)
		if err != nil {
			r.mutex.Unlock()
			return 0, nil, err
		}
		existed = configured
	}
	if existed && tracked && credential == previous.credential {
		r.mutex.Unlock()
		return previous.revision, func(context.Context) error { return nil }, nil
	}
	revision := int64(0)
	if existed {
		revision = previous.revision + 1
	} else if credential != "" {
		revision = 1
	}
	if !existed && credential == "" {
		r.mutex.Unlock()
		return 0, func(context.Context) error { return nil }, nil
	}
	r.mutex.Unlock()
	restore, err := r.store.Put(ctx, channel, notification.NewCredential(credential))
	if err != nil {
		return 0, nil, err
	}
	r.mutex.Lock()
	r.records[channel] = revisionedCredentialRecord{credential: credential, revision: revision}
	r.mutex.Unlock()
	return revision, func(ctx context.Context) error {
		r.mutex.Lock()
		defer r.mutex.Unlock()
		current, present := r.records[channel]
		if !present || current.credential != credential || current.revision != revision {
			return nil
		}
		if err := restore(ctx); err != nil {
			return err
		}
		if tracked {
			r.records[channel] = previous
		} else {
			delete(r.records, channel)
		}
		return nil
	}, nil
}

// Stored implements ChannelCredentialStore.
func (r *revisionedCredentialStore) Stored(ctx context.Context, channel string) (string, int64, bool, error) {
	r.mutex.Lock()
	record, tracked := r.records[channel]
	r.mutex.Unlock()
	if tracked {
		return record.credential, record.revision, true, nil
	}
	configured, err := r.store.Configured(ctx, channel)
	if err != nil {
		return "", 0, false, err
	}
	if configured {
		return untrackedCredential, 0, true, nil
	}
	return "", 0, false, nil
}
