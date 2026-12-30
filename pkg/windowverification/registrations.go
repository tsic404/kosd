package windowverification

import (
	"context"
	"encoding/json"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// BindingSource reads the installation's current registrations. The control
// plane never writes them: the installation identity is their only writer
// (KOSD-C-131).
type BindingSource interface {
	Bindings(ctx context.Context) ([]Binding, error)
}

// ConfigMapBindings reads the registration document from one namespace. A
// missing document is an unreadable state, not an empty approval set: the
// control plane cannot confirm a deployment identity without it.
type ConfigMapBindings struct {
	Kube      kubernetes.Interface
	Namespace string
}

// Bindings implements BindingSource.
func (b ConfigMapBindings) Bindings(ctx context.Context) ([]Binding, error) {
	document, err := b.Kube.CoreV1().ConfigMaps(b.Namespace).Get(ctx, BindingsConfigMap, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("window-verification registration document is missing")
		}
		return nil, fmt.Errorf("read window-verification registrations: %w", err)
	}
	raw := document.Data[BindingsKey]
	if raw == "" {
		return []Binding{}, nil
	}
	var bindings []Binding
	if err := json.Unmarshal([]byte(raw), &bindings); err != nil {
		return nil, fmt.Errorf("decode window-verification registrations: %w", err)
	}
	return bindings, nil
}

// Claim is the origin claim of one active application whose entry and backend
// share an origin (KOSD-C-130). It ties the four approval values to the current
// activation.
type Claim struct {
	ComponentUID  string `json:"componentUID"`
	PackageDigest string `json:"packageDigest"`
	AppID         string `json:"appID"`
	State         string `json:"state"`
	Binding       *struct {
		ApplicationUID string `json:"applicationUID"`
	} `json:"binding,omitempty"`
}

// ClaimSource reads the current activation claims.
type ClaimSource interface {
	Claims(ctx context.Context) (map[string]Claim, error)
}

// ConfigMapClaims reads the origin claim registry the kernel publishes. A
// missing or malformed registry leaves the current activation unknown.
type ConfigMapClaims struct {
	Kube      kubernetes.Interface
	Namespace string
}

// Claims implements ClaimSource.
func (c ConfigMapClaims) Claims(ctx context.Context) (map[string]Claim, error) {
	document, err := c.Kube.CoreV1().ConfigMaps(c.Namespace).Get(ctx, "kosd-app-origins", metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read window origin claims: %w", err)
	}
	raw := document.Data["claims.json"]
	if raw == "" {
		return nil, fmt.Errorf("window origin claims are empty")
	}
	var claims map[string]Claim
	if err := json.Unmarshal([]byte(raw), &claims); err != nil {
		return nil, fmt.Errorf("decode window origin claims: %w", err)
	}
	return claims, nil
}
