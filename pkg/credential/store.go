package credential

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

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
	if channel == "" {
		return nil, errors.New("credential store: channel name is empty")
	}
	previous, existed, err := c.entry(ctx, channel)
	if err != nil {
		return nil, err
	}
	registered := credential.Reveal()
	if err := c.store(ctx, channel, registered); err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		current, present, err := c.entry(ctx, channel)
		if err != nil {
			return err
		}
		if present != (registered != "") || (present && string(current) != registered) {
			// A later write owns the registration now; restoring would undo it.
			return nil
		}
		if !existed {
			return c.store(ctx, channel, "")
		}
		return c.store(ctx, channel, string(previous))
	}, nil
}

// Configured implements notification.CredentialStore.
func (c ClusterCredentials) Configured(ctx context.Context, channel string) (bool, error) {
	_, existed, err := c.entry(ctx, channel)
	return existed, err
}

// entry reads one channel's stored registration.
func (c ClusterCredentials) entry(ctx context.Context, channel string) ([]byte, bool, error) {
	secret, err := c.Kube.CoreV1().Secrets(c.Namespace).Get(ctx, CredentialSecret, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read the channel credentials: %w", err)
	}
	value, ok := secret.Data[channel]
	if !ok || len(value) == 0 {
		return nil, false, nil
	}
	return value, true, nil
}

// store writes one registration. A merge patch touches only this channel's key,
// so two channel writes never overwrite each other, and an empty value revokes
// the registration.
func (c ClusterCredentials) store(ctx context.Context, channel, value string) error {
	secrets := c.Kube.CoreV1().Secrets(c.Namespace)
	patch, err := credentialPatch(channel, value)
	if err != nil {
		return err
	}
	_, err = secrets.Patch(ctx, CredentialSecret, types.MergePatchType, patch, metav1.PatchOptions{})
	if err == nil {
		return nil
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
		// Another channel's write created the Secret between the patch and the
		// create; the patch now applies to the object it created.
		_, err = secrets.Patch(ctx, CredentialSecret, types.MergePatchType, patch, metav1.PatchOptions{})
	}
	if err != nil {
		return fmt.Errorf("store the channel credential: %w", err)
	}
	return nil
}

// credentialPatch renders the one-key merge patch; a null value removes the
// key instead of leaving an empty entry.
func credentialPatch(channel, value string) ([]byte, error) {
	data := map[string]any{channel: nil}
	if value != "" {
		data[channel] = base64.StdEncoding.EncodeToString([]byte(value))
	}
	return json.Marshal(map[string]any{"data": data})
}
