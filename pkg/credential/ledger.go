package credential

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

// AttemptLedger is the Secret the control plane writes its issued attempts to.
// It lives in the control plane's own namespace and holds no credential.
const AttemptLedger = "kos-credential-attempts"

// AttemptLedgerKey is the Secret key carrying the attempt map.
const AttemptLedgerKey = "attempts"

// AttemptRetention is how long an issued attempt blocks a replay. It is far
// longer than CredentialTTL so a reused attempt number is refused long after
// the input expired (KOSD-C-114).
const AttemptRetention = 24 * time.Hour

// SecretLedger persists issued attempts in the control plane's namespace, so a
// restart does not hand the same attempt out twice (KOSD-C-114).
type SecretLedger struct {
	// Kube reads and writes the ledger Secret.
	Kube kubernetes.Interface
	// Namespace is the control plane's namespace.
	Namespace string
	// Now overrides the clock; nil reads the clock at call time.
	Now func() time.Time
}

// AttemptOwner implements Ledger. A cluster installation records attempts under
// the installation identity its binding carries.
func (l SecretLedger) AttemptOwner(binding Binding) (string, bool) {
	return binding.Install, true
}

// Claim implements Ledger.
func (l SecretLedger) Claim(ctx context.Context, install, attemptID string, expiresAt time.Time) (bool, error) {
	now := time.Now
	if l.Now != nil {
		now = l.Now
	}
	key := install + "/" + attemptID
	issued := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		attempts, secret, err := l.read(ctx)
		if err != nil {
			return err
		}
		l.prune(attempts, now())
		if _, exists := attempts[key]; exists {
			issued = false
			return nil
		}
		issued = true
		attempts[key] = now().Add(AttemptRetention).UTC().Format(time.RFC3339)
		return l.write(ctx, secret, attempts)
	})
	if err != nil {
		return false, err
	}
	return issued, nil
}

// Consumed reports whether the attempt is still retained in the ledger without
// writing the ledger or consuming the attempt.
func (l SecretLedger) Consumed(ctx context.Context, install, attemptID string) (bool, error) {
	attempts, _, err := l.read(ctx)
	if err != nil {
		return false, err
	}
	now := time.Now
	if l.Now != nil {
		now = l.Now
	}
	l.prune(attempts, now())
	_, exists := attempts[install+"/"+attemptID]
	return exists, nil
}

// read returns the attempt map and the Secret that holds it; secret is nil when
// the ledger does not exist yet.
func (l SecretLedger) read(ctx context.Context) (map[string]string, *corev1.Secret, error) {
	secret, err := l.Kube.CoreV1().Secrets(l.Namespace).Get(ctx, AttemptLedger, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return map[string]string{}, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read the attempt ledger: %w", err)
	}
	attempts := map[string]string{}
	if encoded := secret.Data[AttemptLedgerKey]; len(encoded) > 0 {
		if err := json.Unmarshal(encoded, &attempts); err != nil {
			return nil, nil, fmt.Errorf("decode the attempt ledger: %w", err)
		}
	}
	return attempts, secret, nil
}

// write stores the attempt map, creating the ledger on first use.
func (l SecretLedger) write(ctx context.Context, secret *corev1.Secret, attempts map[string]string) error {
	encoded, err := json.Marshal(attempts)
	if err != nil {
		return err
	}
	if secret == nil {
		_, err := l.Kube.CoreV1().Secrets(l.Namespace).Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: AttemptLedger, Namespace: l.Namespace},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{AttemptLedgerKey: encoded},
		}, metav1.CreateOptions{})
		return err
	}
	secret.Data[AttemptLedgerKey] = encoded
	_, err = l.Kube.CoreV1().Secrets(l.Namespace).Update(ctx, secret, metav1.UpdateOptions{})
	return err
}

// prune drops entries past AttemptRetention so the ledger stays bounded.
func (l SecretLedger) prune(attempts map[string]string, at time.Time) {
	for key, encoded := range attempts {
		expires, err := time.Parse(time.RFC3339, encoded)
		if err != nil || !at.Before(expires) {
			delete(attempts, key)
		}
	}
}
