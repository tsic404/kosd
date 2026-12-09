package credential

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// TestClientCAs__ReadsTheInstallationsAuthority pins KOSD-C-113: the client CA
// pool comes from the installation's Secret, an absent Secret approves no
// backend, and an unreadable bundle is an error rather than an empty pool.
// KOSD-TC-182.
func TestClientCAs__ReadsTheInstallationsAuthority(t *testing.T) {
	_, _, pemBytes := newAuthority(t)
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ClientCASecret, Namespace: "kos-system"},
		Data:       map[string][]byte{ClientCAKey: pemBytes},
	})
	pool, err := ClientCAs(context.Background(), kube, "kos-system")
	if err != nil {
		t.Fatalf("read the client CA: %v", err)
	}
	if pool == nil {
		t.Fatal("a stored CA produced no pool")
	}
	if len(pool.Subjects()) != 1 {
		t.Fatalf("pool carries %d subjects, want the installation's one authority", len(pool.Subjects()))
	}

	if pool, err := ClientCAs(context.Background(), fake.NewSimpleClientset(), "kos-system"); err != nil || pool != nil {
		t.Fatalf("absent CA = %v, %v, want no pool and no error", pool, err)
	}

	invalid := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ClientCASecret, Namespace: "kos-system"},
		Data:       map[string][]byte{ClientCAKey: []byte("not a certificate")},
	})
	if _, err := ClientCAs(context.Background(), invalid, "kos-system"); err == nil {
		t.Fatal("a bundle with no certificate was accepted")
	}

	broken := fake.NewSimpleClientset()
	broken.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	if _, err := ClientCAs(context.Background(), broken, "kos-system"); err == nil {
		t.Fatal("an unreadable Secret was reported as an absent CA")
	}
}

// TestConfigMapBindings__ReadsTheInstallationsApprovals pins KOSD-C-113's other
// document: an absent ConfigMap approves no controller, while a stored array is
// decoded with its enabled flag.
// KOSD-TC-182.
func TestConfigMapBindings__ReadsTheInstallationsApprovals(t *testing.T) {
	if bindings, err := (ConfigMapBindings{Kube: fake.NewSimpleClientset(), Namespace: "kos-system"}).
		Bindings(context.Background()); err != nil || len(bindings) != 0 {
		t.Fatalf("absent bindings = %+v, %v, want no approval and no error", bindings, err)
	}

	kube := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: BindingConfigMap, Namespace: "kos-system"},
		Data: map[string]string{BindingConfigKey: `[
			{"install":"install-1","controller":"delivery","certificateSHA256":"abc","enabled":true},
			{"install":"install-1","controller":"delivery","certificateSHA256":"def","enabled":false}
		]`},
	})
	bindings, err := (ConfigMapBindings{Kube: kube, Namespace: "kos-system"}).Bindings(context.Background())
	if err != nil {
		t.Fatalf("read the bindings: %v", err)
	}
	if len(bindings) != 2 || !bindings[0].Enabled || bindings[1].Enabled {
		t.Fatalf("bindings = %+v, want the enabled flag decoded", bindings)
	}
	if bindings[0].Install != "install-1" || bindings[0].CertificateSHA256 != "abc" {
		t.Fatalf("binding = %+v, want the installation's approval", bindings[0])
	}

	corrupt := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: BindingConfigMap, Namespace: "kos-system"},
		Data:       map[string]string{BindingConfigKey: "{"},
	})
	if _, err := (ConfigMapBindings{Kube: corrupt, Namespace: "kos-system"}).Bindings(context.Background()); err == nil {
		t.Fatal("a malformed binding document was read as no approval")
	}
}
