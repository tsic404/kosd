package credential

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// BindingSource reports the installation's current approvals. The control plane
// never writes this document; the installation does (KOSD-C-113).
type BindingSource interface {
	Bindings(ctx context.Context) ([]Binding, error)
}

// ConfigMapBindings reads the approvals the installation rendered.
type ConfigMapBindings struct {
	// Kube reads the ConfigMap.
	Kube kubernetes.Interface
	// Namespace is the control plane's namespace.
	Namespace string
}

// Bindings implements BindingSource. An absent ConfigMap means no controller
// was approved, not that the installation is broken.
func (b ConfigMapBindings) Bindings(ctx context.Context) ([]Binding, error) {
	configMap, err := b.Kube.CoreV1().ConfigMaps(b.Namespace).Get(ctx, BindingConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read credential bindings: %w", err)
	}
	encoded := configMap.Data[BindingConfigKey]
	if encoded == "" {
		return nil, nil
	}
	var bindings []Binding
	if err := json.Unmarshal([]byte(encoded), &bindings); err != nil {
		return nil, fmt.Errorf("decode credential bindings: %w", err)
	}
	return bindings, nil
}

// ClientCAs reads the certificate authority that signs approved backend client
// certificates (KOSD-C-113). The installation writes this Secret.
func ClientCAs(ctx context.Context, kube kubernetes.Interface, namespace string) (*x509.CertPool, error) {
	secret, err := kube.CoreV1().Secrets(namespace).Get(ctx, ClientCASecret, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the credential client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(secret.Data[ClientCAKey]) {
		return nil, fmt.Errorf("credential client CA %s/%s carries no usable certificate", namespace, ClientCASecret)
	}
	return pool, nil
}

// Ledger records issued attempts so one attempt is delivered once, including
// across a restart (KOSD-C-114).
type Ledger interface {
	// Claim records one issuance. ok is false when the attempt already issued
	// for this installation and may not be handed out again.
	Claim(ctx context.Context, install, attemptID string, expiresAt time.Time) (ok bool, err error)
}
