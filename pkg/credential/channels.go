package credential

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// CredentialSecret holds the channel credentials the control plane persists
// (KOSD-C-14). Its keys are channel names; values are the channel type's
// authentication object as JSON. The Secret never leaves this namespace.
const CredentialSecret = "kos-notification-channel-credentials"

// Channel is one deliverable channel as the private entry reads it.
type Channel struct {
	// Name is the channel's object name.
	Name string
	// UID is its immutable identity.
	UID string
	// ConfigVersion is the non-sensitive version a request must match
	// (NOTIFY-C-10): the resource version plus the credential revision.
	ConfigVersion string
	// Destination is the channel's approved endpoint.
	Destination string
	// Install is the installation instance the channel belongs to.
	Install string
}

// The two refusals a channel lookup distinguishes; the others are read failures
// and answer 503 (KOSD-C-114).
var (
	// ErrChannelNotFound means the channel does not exist or is not deliverable
	// for this installation.
	ErrChannelNotFound = errors.New("channel is not deliverable")
	// ErrCredentialMissing means the channel has no stored credential.
	ErrCredentialMissing = errors.New("channel credential is missing")
)

// ChannelSource resolves one channel and its stored credential.
type ChannelSource interface {
	// Channel finds a channel by its immutable UID.
	Channel(ctx context.Context, uid string) (Channel, error)
	// Credential reads one channel's stored authentication object.
	Credential(ctx context.Context, name string) (json.RawMessage, error)
}

// ClusterChannels resolves channels from the declared object class and their
// credentials from the control plane's Secret (KOSD-C-14).
type ClusterChannels struct {
	// Dynamic reads the declared channel class.
	Dynamic dynamic.Interface
	// Kube reads the credential Secret.
	Kube kubernetes.Interface
	// Namespace is the control plane's namespace.
	Namespace string
}

var channelResource = schema.GroupVersionResource{
	Group:    notification.APIGroup,
	Version:  notification.ObjectVersion,
	Resource: notification.ResourceChannel,
}

// Channel implements ChannelSource. Channels are cluster-scoped, so the lookup
// lists them and matches the immutable UID.
func (c ClusterChannels) Channel(ctx context.Context, uid string) (Channel, error) {
	list, err := c.Dynamic.Resource(channelResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return Channel{}, fmt.Errorf("list channels: %w", err)
	}
	for index := range list.Items {
		object := &list.Items[index]
		if string(object.GetUID()) != uid {
			continue
		}
		return c.project(object)
	}
	return Channel{}, ErrChannelNotFound
}

// project reads the non-sensitive fields a credential request matches.
func (c ClusterChannels) project(object *unstructured.Unstructured) (Channel, error) {
	destination, _, err := unstructured.NestedString(object.Object, "spec", "endpoint")
	if err != nil {
		return Channel{}, fmt.Errorf("read channel %s endpoint: %w", object.GetName(), err)
	}
	annotations := object.GetAnnotations()
	version := object.GetResourceVersion()
	if revision := annotations[notification.CredentialRevisionAnnotation]; revision != "" {
		version += ":" + revision
	}
	return Channel{
		Name:          object.GetName(),
		UID:           string(object.GetUID()),
		ConfigVersion: version,
		Destination:   destination,
		Install:       annotations[InstallAnnotation],
	}, nil
}

// Credential implements ChannelSource over the control plane's Secret.
func (c ClusterChannels) Credential(ctx context.Context, name string) (json.RawMessage, error) {
	secret, err := c.Kube.CoreV1().Secrets(c.Namespace).Get(ctx, CredentialSecret, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, ErrCredentialMissing
	}
	if err != nil {
		return nil, fmt.Errorf("read channel credentials: %w", err)
	}
	value, ok := secret.Data[name]
	if !ok || len(value) == 0 {
		return nil, ErrCredentialMissing
	}
	if !json.Valid(value) {
		return nil, fmt.Errorf("channel %s credential is not a JSON object", name)
	}
	return json.RawMessage(value), nil
}

// SecretSource adapts ClusterChannels to the notification page's interface,
// which only reports whether a channel has a credential (NOTIFY-C-5).
type SecretSource struct {
	Channels ClusterChannels
}

// Secret implements notification.SecretSource.
func (s SecretSource) Secret(ctx context.Context, channel string) (string, bool, error) {
	secret, err := s.Channels.Credential(ctx, channel)
	if errors.Is(err, ErrCredentialMissing) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return string(secret), true, nil
}
