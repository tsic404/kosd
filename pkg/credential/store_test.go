package credential

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// storedCredential reads one channel's registration from the fake cluster.
func storedCredential(t *testing.T, kube *fake.Clientset, channel string) (string, bool) {
	t.Helper()
	secret, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the credential Secret: %v", err)
	}
	value, ok := secret.Data[channel]
	return string(value), ok
}

func TestClusterCredentials__registers_a_channel_for_delivery(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"s3cr3t"}`)); err != nil {
		t.Fatalf("put: %v", err)
	}
	value, ok := storedCredential(t, kube, "hooks")
	if !ok || value != `{"token":"s3cr3t"}` {
		t.Fatalf("stored credential = %q (%v), want the registered authentication object", value, ok)
	}
	configured, err := store.Configured(context.Background(), "hooks")
	if err != nil || !configured {
		t.Fatalf("configured = %v (%v), want the registered channel", configured, err)
	}
}

func TestClusterCredentials__is_visible_to_the_channel_projection(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"s3cr3t"}`)); err != nil {
		t.Fatalf("put: %v", err)
	}

	channels := ClusterChannels{Kube: kube, Namespace: "kos-system"}
	value, err := channels.Credential(context.Background(), "hooks")
	if err != nil || string(value) != `{"token":"s3cr3t"}` {
		t.Fatalf("read credential = %q (%v), want the registered authentication object", value, err)
	}
	_, isSet, err := (SecretSource{Channels: channels}).Secret(context.Background(), "hooks")
	if err != nil || !isSet {
		t.Fatalf("credential set = %v (%v), want the registered channel reported", isSet, err)
	}
}

func TestClusterCredentials__leaves_other_channels_alone(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data: map[string][]byte{
			"hooks": []byte(`{"token":"old"}`),
			"mail":  []byte(`{"token":"mail"}`),
		},
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"new"}`)); err != nil {
		t.Fatalf("put: %v", err)
	}
	if value, _ := storedCredential(t, kube, "mail"); value != `{"token":"mail"}` {
		t.Fatalf("other channel = %q, want its registration untouched", value)
	}
}

func TestClusterCredentials__restores_the_registration_it_replaced(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte(`{"token":"old"}`)},
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	restore, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"new"}`))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if value, _ := storedCredential(t, kube, "hooks"); value != `{"token":"old"}` {
		t.Fatalf("restored credential = %q, want the replaced registration", value)
	}
}

func TestClusterCredentials__removes_a_registration_that_had_none_on_restore(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	restore, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"new"}`))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if _, ok := storedCredential(t, kube, "hooks"); ok {
		t.Fatal("the restore left the credential a refused write registered")
	}
	configured, err := store.Configured(context.Background(), "hooks")
	if err != nil || configured {
		t.Fatalf("configured = %v (%v), want no registration", configured, err)
	}
}

func TestClusterCredentials__revokes_an_empty_credential(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte(`{"token":"old"}`)},
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential("")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, ok := storedCredential(t, kube, "hooks"); ok {
		t.Fatal("an empty credential left a registration behind")
	}
}

func TestClusterCredentials__keeps_a_registration_a_later_write_replaced(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	restore, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"first"}`))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"token":"second"}`)); err != nil {
		t.Fatalf("second put: %v", err)
	}
	if err := restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if value, _ := storedCredential(t, kube, "hooks"); value != `{"token":"second"}` {
		t.Fatalf("stored credential = %q, want the later write kept", value)
	}
}
