package credential

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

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
	// (NOTIFY-C-10): canonical <generation>.<credentialRevision>.
	ConfigVersion string
	// Revision is the projected credential revision parsed from the annotation;
	// negative means the annotation is missing or not canonical.
	Revision int64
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

// ChannelSource resolves one channel and one snapshot of its stored credential.
type ChannelSource interface {
	// Channel finds a channel by its immutable UID.
	Channel(ctx context.Context, uid string) (Channel, error)
	// Stored reads one channel's stored credential, revision and existence from
	// the same record, so a rotation cannot mix an old credential with a new
	// revision (NOTIFY-C-10).
	Stored(ctx context.Context, name string) (string, int64, bool, error)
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
	spec, ok := object.Object["spec"].(map[string]any)
	if !ok {
		return Channel{}, fmt.Errorf("channel %s has no spec object", object.GetName())
	}
	channelType, ok := spec["type"].(string)
	if !ok || channelType != notification.ChannelKindWebhook {
		return Channel{}, fmt.Errorf("channel %s is not a supported webhook channel", object.GetName())
	}
	configuration, ok := spec["configuration"].(map[string]any)
	if !ok {
		return Channel{}, fmt.Errorf("channel %s has no configuration object", object.GetName())
	}
	destination, ok := configuration["endpoint"].(string)
	if !ok || destination == "" {
		return Channel{}, fmt.Errorf("channel %s has no string endpoint", object.GetName())
	}
	annotations := object.GetAnnotations()
	revision, valid := ParseCanonicalRevision(annotations[CredentialRevisionAnnotation])
	version := ""
	projectedRevision := int64(-1)
	generation := object.GetGeneration()
	if valid && generation >= 0 {
		version = strconv.FormatInt(generation, 10) + "." + strconv.FormatInt(revision, 10)
		projectedRevision = revision
	}
	return Channel{
		Name:          object.GetName(),
		UID:           string(object.GetUID()),
		ConfigVersion: version,
		Revision:      projectedRevision,
		Destination:   destination,
		Install:       annotations[InstallAnnotation],
	}, nil
}

// ParseCanonicalRevision accepts an unsigned decimal integer without leading
// zeros except "0" (NOTIFY-C-10).
func ParseCanonicalRevision(value string) (int64, bool) {
	if value == "" || (len(value) > 1 && value[0] == '0') {
		return 0, false
	}
	for index := 0; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return 0, false
		}
	}
	revision, err := strconv.ParseInt(value, 10, 64)
	if err != nil || revision < 0 {
		return 0, false
	}
	return revision, true
}

// Stored implements ChannelSource over the control plane's Secret. One Secret
// read supplies the credential, revision and existence together (NOTIFY-C-10).
func (c ClusterChannels) Stored(ctx context.Context, name string) (string, int64, bool, error) {
	credential, revision, exists, err := ClusterCredentials{Kube: c.Kube, Namespace: c.Namespace}.Stored(ctx, name)
	if err != nil {
		return "", 0, exists, fmt.Errorf("read channel credential: %w", err)
	}
	if _, present, err := normalizeStoredCredential(credential); err != nil {
		return "", 0, exists, err
	} else if !present {
		return "", revision, exists, nil
	}
	return credential, revision, exists, nil
}

// normalizeStoredCredential rejects legacy or malformed stored authentication
// objects and returns the bearer token they carry (NOTIFY-C-1, NOTIFY-C-10).
func normalizeStoredCredential(raw string) (string, bool, error) {
	if raw == "" {
		return "", false, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return "", false, fmt.Errorf("channel credential is not a JSON object: %w", err)
	}
	if len(fields) != 1 {
		return "", false, errors.New("channel credential must carry only bearerToken")
	}
	value, ok := fields["bearerToken"]
	if !ok {
		return "", false, errors.New("channel credential must carry only bearerToken")
	}
	var token *string
	if err := json.Unmarshal(value, &token); err != nil || token == nil {
		return "", false, errors.New("channel credential bearerToken must be a string")
	}
	if *token == "" {
		return "", false, nil
	}
	return *token, true, nil
}

// SecretSource adapts ClusterChannels to the notification page's interface,
// which only reports whether a channel has a credential (NOTIFY-C-5).
type SecretSource struct {
	Channels ClusterChannels
}

// Secret implements notification.SecretSource.
func (s SecretSource) Secret(ctx context.Context, channel string) (string, bool, error) {
	credential, _, exists, err := s.Channels.Stored(ctx, channel)
	if err != nil {
		return "", false, err
	}
	return credential, exists && credential != "", nil
}
