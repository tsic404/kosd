package credential

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// credentialRecordFormat marks the envelope that carries a credential's
// revision next to the secret value. Legacy raw authentication objects have no
// such marker and are read as revision 0 (KOSD-C-16, NOTIFY-C-10).
const credentialRecordFormat = "credential-revision/v1"

// credentialWriteAttempts bounds retries when a concurrent writer changed the
// Secret between this call's read and its version-conditioned patch.
const credentialWriteAttempts = 5

// channelLocks serializes same-channel read-modify-write and compensation
// within this process; the Secret patch's resourceVersion precondition extends
// the same exclusivity across control-plane replicas (NOTIFY-C-10).
var channelLocks = struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}{locks: map[string]*sync.Mutex{}}

func lockCredentialChannel(namespace, channel string) func() {
	key := namespace + "\x00" + channel
	channelLocks.mu.Lock()
	lock, ok := channelLocks.locks[key]
	if !ok {
		lock = &sync.Mutex{}
		channelLocks.locks[key] = lock
	}
	channelLocks.mu.Unlock()
	lock.Lock()
	return lock.Unlock
}

// credentialRecord is one channel's stored record. Clearing the credential
// keeps the record and its revision with an empty credential.
type credentialRecord struct {
	Format     string `json:"format,omitempty"`
	Revision   *int64 `json:"revision"`
	Credential string `json:"credential,omitempty"`
}

// ClusterCredentials is the control plane's own channel credential store
// (KOSD-C-14). It is the only writer of CredentialSecret; the delivery path
// reads it and no read surface returns a value (NOTIFY-C-5).
type ClusterCredentials struct {
	// Kube writes the credential Secret.
	Kube kubernetes.Interface
	// Namespace is the control plane's namespace.
	Namespace string
}

// Put implements notification.CredentialStore. The returned restore puts back
// the registration this call replaced, so a refused channel write leaves no
// credential behind.
func (c ClusterCredentials) Put(ctx context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	_, restore, err := c.PutRevision(ctx, channel, credential.Reveal())
	return restore, err
}

// PutRevision stores one credential change and returns the resulting revision.
// A create with a token starts at revision 1 and without one at 0; a change to
// the credential value increments the revision; setting the same value or
// clearing an already empty credential does not increment. Clearing keeps the
// record and its revision with no credential value (NOTIFY-C-10).
func (c ClusterCredentials) PutRevision(ctx context.Context, channel, credential string) (int64, notification.Restore, error) {
	if channel == "" {
		return 0, nil, errors.New("credential store: channel name is empty")
	}
	unlock := lockCredentialChannel(c.Namespace, channel)
	defer unlock()
	for attempt := 0; attempt < credentialWriteAttempts; attempt++ {
		previous, existed, secretVersion, err := c.entryWithVersion(ctx, channel)
		if err != nil {
			return 0, nil, err
		}
		previousCredential, previousRevision := "", int64(0)
		if existed {
			previousCredential, previousRevision, err = decodeCredentialRecord(previous)
			if err != nil {
				return 0, nil, err
			}
		}
		if existed && credential == previousCredential {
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
		encoded, err := encodeCredentialRecord(credential, revision)
		if err != nil {
			return 0, nil, err
		}
		if err := c.store(ctx, channel, string(encoded), secretVersion); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
				continue
			}
			return 0, nil, err
		}
		return revision, c.restoreFunc(channel, encoded, previous, existed), nil
	}
	return 0, nil, fmt.Errorf("store the channel credential: concurrent update conflict")
}

// restoreFunc returns the compensation for one stored record. It holds the
// channel lock and only writes the previous record while the current value is
// still exactly what this call stored, so it cannot undo a later write
// (NOTIFY-C-10).
func (c ClusterCredentials) restoreFunc(channel string, encoded, previous []byte, existed bool) notification.Restore {
	return func(ctx context.Context) error {
		unlock := lockCredentialChannel(c.Namespace, channel)
		defer unlock()
		for attempt := 0; attempt < credentialWriteAttempts; attempt++ {
			current, present, secretVersion, err := c.entryWithVersion(ctx, channel)
			if err != nil {
				return err
			}
			if !present || !bytes.Equal(current, encoded) {
				// A later write owns the registration now; restoring would undo it.
				return nil
			}
			value := ""
			if existed {
				value = string(previous)
			}
			if err := c.store(ctx, channel, value, secretVersion); err != nil {
				if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
					continue
				}
				return err
			}
			return nil
		}
		return fmt.Errorf("restore the channel credential: concurrent update conflict")
	}
}

// Stored reads one channel's stored credential and revision. Exists is false
// when no record is stored; a cleared record still exists with an empty
// credential and its retained revision.
func (c ClusterCredentials) Stored(ctx context.Context, channel string) (string, int64, bool, error) {
	raw, existed, err := c.entry(ctx, channel)
	if err != nil || !existed {
		return "", 0, existed, err
	}
	credential, revision, err := decodeCredentialRecord(raw)
	if err != nil {
		return "", 0, true, err
	}
	return credential, revision, true, nil
}

// Configured implements notification.CredentialStore.
func (c ClusterCredentials) Configured(ctx context.Context, channel string) (bool, error) {
	credential, _, exists, err := c.Stored(ctx, channel)
	return exists && credential != "", err
}

// entry reads one channel's stored registration.
func (c ClusterCredentials) entry(ctx context.Context, channel string) ([]byte, bool, error) {
	value, existed, _, err := c.entryWithVersion(ctx, channel)
	return value, existed, err
}

// entryWithVersion reads one channel's registration and the Secret's current
// resourceVersion, so a write can be conditioned on the version it read.
func (c ClusterCredentials) entryWithVersion(ctx context.Context, channel string) ([]byte, bool, string, error) {
	secret, err := c.Kube.CoreV1().Secrets(c.Namespace).Get(ctx, CredentialSecret, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false, "", nil
	}
	if err != nil {
		return nil, false, "", fmt.Errorf("read the channel credentials: %w", err)
	}
	version := secret.GetResourceVersion()
	value, ok := secret.Data[channel]
	if !ok || len(value) == 0 {
		return nil, false, version, nil
	}
	return append([]byte(nil), value...), true, version, nil
}

// encodeCredentialRecord renders one stored record.
func encodeCredentialRecord(credential string, revision int64) ([]byte, error) {
	value := revision
	return json.Marshal(credentialRecord{
		Format:     credentialRecordFormat,
		Revision:   &value,
		Credential: credential,
	})
}

// decodeCredentialRecord reads one record; a raw JSON credential written
// before revisions existed is read as revision 0 without losing its value.
func decodeCredentialRecord(raw []byte) (string, int64, error) {
	var record credentialRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return "", 0, fmt.Errorf("decode the channel credential record: %w", err)
	}
	if record.Format == credentialRecordFormat && record.Revision != nil {
		if *record.Revision < 0 {
			return "", 0, errors.New("channel credential revision is negative")
		}
		if record.Credential != "" && !json.Valid([]byte(record.Credential)) {
			return "", 0, errors.New("channel credential is not valid JSON")
		}
		return record.Credential, *record.Revision, nil
	}
	if !json.Valid(raw) {
		return "", 0, errors.New("channel credential is not valid JSON")
	}
	return string(raw), 0, nil
}

// store writes one registration. A merge patch touches only this channel's key,
// so two channel writes never overwrite each other, and an empty value revokes
// the registration.
func (c ClusterCredentials) store(ctx context.Context, channel, value, secretVersion string) error {
	secrets := c.Kube.CoreV1().Secrets(c.Namespace)
	patch, err := credentialPatch(channel, value, secretVersion)
	if err != nil {
		return err
	}
	_, err = secrets.Patch(ctx, CredentialSecret, types.MergePatchType, patch, metav1.PatchOptions{})
	if err == nil {
		return nil
	}
	if apierrors.IsConflict(err) {
		return err
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("store the channel credential: %w", err)
	}
	if value == "" {
		return nil
	}
	_, err = secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: c.Namespace},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{channel: []byte(value)},
	}, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		// Another write created the Secret first; the caller re-reads its
		// version and retries conditionally.
		return err
	}
	if err != nil {
		return fmt.Errorf("store the channel credential: %w", err)
	}
	return nil
}

// credentialPatch renders the one-key merge patch; a null value removes the
// key instead of leaving an empty entry.
func credentialPatch(channel, value, secretVersion string) ([]byte, error) {
	data := map[string]any{channel: nil}
	if value != "" {
		data[channel] = base64.StdEncoding.EncodeToString([]byte(value))
	}
	patch := map[string]any{"data": data}
	if secretVersion != "" {
		patch["metadata"] = map[string]any{"resourceVersion": secretVersion}
	}
	return json.Marshal(patch)
}
