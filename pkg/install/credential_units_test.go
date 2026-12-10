package install

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// credentialSecret builds the stored managed-cluster credential.
func credentialSecret(namespace string, kubeconfig []byte, expiresAt string) *corev1.Secret {
	data := map[string][]byte{}
	if kubeconfig != nil {
		data[ManagedCredentialKey] = kubeconfig
	}
	if expiresAt != "" {
		data[ManagedCredentialExpiryKey] = []byte(expiresAt)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ManagedCredentialSecret, Namespace: namespace},
		Data:       data,
	}
}

// credentialKubeconfig renders one kubeconfig that points at server with a token.
func credentialKubeconfig(t *testing.T, server, token string) []byte {
	t.Helper()
	const name = "kos-managed"
	encoded, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{name: {Server: server}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{name: {Token: token}},
		Contexts:       map[string]*clientcmdapi.Context{name: {Cluster: name, AuthInfo: name}},
		CurrentContext: name,
	})
	if err != nil {
		t.Fatalf("render kubeconfig: %v", err)
	}
	return encoded
}

// credentialTokenReactor answers a token request with one credential.
func credentialTokenReactor(kube *kubefake.Clientset, token string, expiresAt time.Time) {
	kube.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok || create.GetSubresource() != "token" {
			return false, nil, nil
		}
		request := create.GetObject().(*authv1.TokenRequest)
		request.Status = authv1.TokenRequestStatus{Token: token, ExpirationTimestamp: metav1.NewTime(expiresAt)}
		return true, request, nil
	})
}

// KOSD-TC-184 / KOSD-AC-84 (C-14 credential boundary)
func TestManagedClients__readsTheStoredCredentialAndReportsWhyItCannot(t *testing.T) {
	namespace := DefaultNamespace
	cases := []struct {
		name    string
		kube    *kubefake.Clientset
		want    string
		expired bool
	}{
		{
			name: "missing credential",
			kube: kubefake.NewSimpleClientset(),
			want: "read the managed-cluster credential",
		},
		{
			name: "credential without a kubeconfig",
			kube: kubefake.NewSimpleClientset(credentialSecret(namespace, nil, "")),
			want: "carries no kubeconfig",
		},
		{
			name: "credential that cannot be decoded",
			kube: kubefake.NewSimpleClientset(credentialSecret(namespace, []byte("not a kubeconfig"), "")),
			want: "decode the managed-cluster credential",
		},
		{
			name: "expired credential",
			kube: kubefake.NewSimpleClientset(credentialSecret(namespace,
				credentialKubeconfig(t, "https://managed.test", "old-token"), "2020-01-01T00:00:00Z")),
			expired: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := ManagedClients(context.Background(), testCase.kube, namespace)
			if testCase.expired {
				var expiry *ExpiryError
				if !errors.As(err, &expiry) || expiry.ExpiresAt.IsZero() {
					t.Fatalf("ManagedClients() error = %v, want the expired credential named", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("ManagedClients() error = %v, want one naming %q", err, testCase.want)
			}
		})
	}
}

// KOSD-TC-184 / KOSD-AC-84
func TestStoredExpiry__readsTheRecordedDeadlineOrZero(t *testing.T) {
	expiresAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := storedExpiry(credentialSecret("kos-system", []byte("kubeconfig"), expiresAt.Format(time.RFC3339))); !got.Equal(expiresAt) {
		t.Fatalf("storedExpiry() = %s, want %s", got, expiresAt)
	}
	if got := storedExpiry(credentialSecret("kos-system", []byte("kubeconfig"), "not-a-time")); !got.IsZero() {
		t.Fatalf("storedExpiry(malformed) = %s, want zero", got)
	}
	if got := storedExpiry(&corev1.Secret{}); !got.IsZero() {
		t.Fatalf("storedExpiry(absent) = %s, want zero", got)
	}
}

// KOSD-TC-184 / KOSD-AC-84
func TestRenewManagedCredential__replacesTheStoredTokenOnTheSameCluster(t *testing.T) {
	expiresAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	controlPlane := kubefake.NewSimpleClientset(credentialSecret("kos-system",
		credentialKubeconfig(t, "https://managed.test", "old-token"), ""))
	managedKube := kubefake.NewSimpleClientset()
	credentialTokenReactor(managedKube, "new-token", expiresAt)
	managed := &Cluster{Config: &rest.Config{Host: "https://managed.test"}, Kube: managedKube}
	gotExpiry, err := RenewManagedCredential(context.Background(), controlPlane, managed, "")
	if err != nil {
		t.Fatalf("RenewManagedCredential(): %v", err)
	}
	if !gotExpiry.Equal(expiresAt) {
		t.Fatalf("expiry = %s, want %s", gotExpiry, expiresAt)
	}
	secret, err := controlPlane.CoreV1().Secrets(DefaultNamespace).Get(context.Background(), ManagedCredentialSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the renewed credential: %v", err)
	}
	config, err := clientcmd.Load(secret.Data[ManagedCredentialKey])
	if err != nil {
		t.Fatalf("decode the renewed credential: %v", err)
	}
	for _, authInfo := range config.AuthInfos {
		if authInfo.Token != "new-token" {
			t.Fatalf("token = %q, want the renewed token", authInfo.Token)
		}
	}
	if string(secret.Data[ManagedCredentialExpiryKey]) != expiresAt.Format(time.RFC3339) {
		t.Fatalf("expiry record = %q, want %q", secret.Data[ManagedCredentialExpiryKey], expiresAt.Format(time.RFC3339))
	}
}

// KOSD-TC-184 / KOSD-AC-84
func TestRenewManagedCredential__refusesUnusableInputs(t *testing.T) {
	server := "https://managed.test"
	managed := &Cluster{Config: &rest.Config{Host: server}, Kube: kubefake.NewSimpleClientset()}
	if _, err := RenewManagedCredential(context.Background(), nil, nil, ""); err == nil || !strings.Contains(err.Error(), "needs both clusters") {
		t.Fatalf("RenewManagedCredential(nil) error = %v, want the wiring requirement", err)
	}
	cases := []struct {
		name     string
		kube     kubernetes.Interface
		managed  *Cluster
		want     string
		mismatch bool
	}{
		{name: "missing secret", kube: kubefake.NewSimpleClientset(), managed: managed, want: "read the managed-cluster credential"},
		{name: "missing kubeconfig", kube: kubefake.NewSimpleClientset(credentialSecret("kos-system", nil, "")), managed: managed, want: "carries no kubeconfig"},
		{name: "undecodable kubeconfig", kube: kubefake.NewSimpleClientset(credentialSecret("kos-system", []byte("not a kubeconfig"), "")), managed: managed, want: "decode the managed-cluster credential"},
		{name: "another cluster", kube: kubefake.NewSimpleClientset(credentialSecret("kos-system", credentialKubeconfig(t, "https://stored.test", "old"), "")), managed: managed, mismatch: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := RenewManagedCredential(context.Background(), testCase.kube, testCase.managed, "kos-system")
			if testCase.mismatch {
				var mismatch *CredentialClusterMismatchError
				if !errors.As(err, &mismatch) || mismatch.Stored != "https://stored.test" || mismatch.Offered != server {
					t.Fatalf("RenewManagedCredential() error = %v, want the cluster mismatch named", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("RenewManagedCredential() error = %v, want one naming %q", err, testCase.want)
			}
		})
	}
}

// KOSD-TC-184 / KOSD-AC-84
func TestNewCluster__refusesAMissingConfiguration(t *testing.T) {
	if _, err := NewCluster(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "rest configuration") {
		t.Fatalf("NewCluster(nil) error = %v, want the configuration requirement", err)
	}
}

// KOSD-TC-184 / KOSD-AC-84
func TestCredentialServer__readsAndNormalizesTheAddress(t *testing.T) {
	if got := credentialServer(&clientcmdapi.Config{}); got != "" {
		t.Fatalf("credentialServer(empty) = %q, want none", got)
	}
	if got := credentialServer(&clientcmdapi.Config{Clusters: map[string]*clientcmdapi.Cluster{"one": {Server: "https://managed.test"}}}); got != "https://managed.test" {
		t.Fatalf("credentialServer() = %q, want the stored address", got)
	}
	cases := map[string]string{
		"https://managed.test":      "https://managed.test",
		" https://managed.test/ ":   "https://managed.test",
		"https://managed.test/path": "https://managed.test",
		"managed.test":              "managed.test",
		"managed.test/":             "managed.test",
	}
	for input, want := range cases {
		if got := serverAddress(input); got != want {
			t.Fatalf("serverAddress(%q) = %q, want %q", input, got, want)
		}
	}
}
