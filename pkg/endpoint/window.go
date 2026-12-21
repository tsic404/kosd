package endpoint

import (
	"context"
	"errors"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/windowrouting"
)

// ClaimReader reads the authoritative origin claim registry (KOSD-C-130).
type ClaimReader interface {
	Read(ctx context.Context) (windowrouting.OriginClaims, error)
}

// RoutingReader reads ConfigMap/kosd-window-routing (KOSD-C-130).
type RoutingReader interface {
	Read(ctx context.Context) (windowrouting.Routing, error)
}

// IngressClassReader reads the controller of one live IngressClass.
type IngressClassReader interface {
	IngressClassController(ctx context.Context, name string) (string, error)
}

// WindowPolicy applies KOSD-C-130's path policy to the endpoints whose origin is
// claimed as a window application origin. An endpoint whose origin carries no
// claim is an ordinary route and keeps the C-43 behaviour.
type WindowPolicy struct {
	Claims   ClaimReader
	Routing  RoutingReader
	Classes  IngressClassReader
	Observed windowrouting.ObservedObjectSource
}

// Class implements IngressPolicy.
func (p WindowPolicy) Class(ctx context.Context, _ *unstructured.Unstructured, spec v1beta1.EndpointSpec) (string, error) {
	if spec.Kind != v1beta1.EndpointKindHTTPHost {
		return "", nil
	}
	origin, err := windowrouting.OriginForHost(spec.Host)
	if err != nil {
		return "", nil
	}
	if p.Claims == nil {
		return "", nil
	}
	claims, err := p.Claims.Read(ctx)
	if err != nil {
		if errors.Is(err, windowrouting.ErrClaimsMissing) {
			return "", nil
		}
		return "", err
	}
	if _, claimed := claims.Claims[origin]; !claimed {
		return "", nil
	}
	if p.Routing == nil || p.Classes == nil || p.Observed == nil {
		return "", errors.New("window routing is not configured")
	}
	routing, err := p.Routing.Read(ctx)
	if err != nil {
		return "", err
	}
	controller, err := p.Classes.IngressClassController(ctx, routing.IngressClassName)
	if err != nil {
		return "", err
	}
	profile, err := routing.SelectProfile(controller)
	if err != nil {
		return "", err
	}
	if err := windowrouting.VerifyProfile(ctx, p.Observed, profile); err != nil {
		return "", err
	}
	return routing.IngressClassName, nil
}

// WindowOriginBinder records the endpoint reconciler's binding field of the
// authoritative origin registry (KOSD-C-130). It only updates an existing
// claim's binding and never creates or changes loader-owned fields.
type WindowOriginBinder struct {
	Store windowrouting.ClaimStore
}

func (b WindowOriginBinder) originFor(spec v1beta1.EndpointSpec) (string, bool) {
	if spec.Kind != v1beta1.EndpointKindHTTPHost || strings.TrimSpace(spec.Host) == "" {
		return "", false
	}
	origin, err := windowrouting.OriginForHost(spec.Host)
	if err != nil {
		return "", false
	}
	return origin, true
}

// Bind implements OriginBinder.
func (b WindowOriginBinder) Bind(ctx context.Context, endpoint *unstructured.Unstructured, spec v1beta1.EndpointSpec, targetUID string) error {
	origin, ok := b.originFor(spec)
	if !ok || targetUID == "" {
		return nil
	}
	return windowrouting.ClaimBinder{Store: b.Store}.Bind(ctx, origin, string(endpoint.GetUID()), targetUID)
}

// Published implements OriginBinder.
func (b WindowOriginBinder) Published(ctx context.Context, endpoint *unstructured.Unstructured, ingressUID string) error {
	spec := specOfEndpoint(endpoint)
	origin, ok := b.originFor(spec)
	if !ok {
		return nil
	}
	return windowrouting.ClaimBinder{Store: b.Store}.Published(ctx, origin, string(endpoint.GetUID()), ingressUID)
}

// Unbind implements OriginBinder.
func (b WindowOriginBinder) Unbind(ctx context.Context, spec v1beta1.EndpointSpec, endpointUID string) error {
	origin, ok := b.originFor(spec)
	if !ok || endpointUID == "" {
		return nil
	}
	return windowrouting.ClaimBinder{Store: b.Store}.Unbind(ctx, origin, endpointUID)
}

// Detach implements OriginBinder.
func (b WindowOriginBinder) Detach(ctx context.Context, endpointUID, keepOrigin string) error {
	if endpointUID == "" || b.Store == nil {
		return nil
	}
	return windowrouting.ClaimBinder{Store: b.Store}.Detach(ctx, func(origin string, binding windowrouting.OriginBinding) bool {
		return binding.EndpointUID == endpointUID && origin != keepOrigin
	})
}

// DetachOrphans implements OriginBinder. It runs after the reconciler removed
// every route whose endpoint is gone, so no published host keeps its binding.
func (b WindowOriginBinder) DetachOrphans(ctx context.Context, live map[string]bool) error {
	if b.Store == nil {
		return nil
	}
	return windowrouting.ClaimBinder{Store: b.Store}.Detach(ctx, func(_ string, binding windowrouting.OriginBinding) bool {
		return !live[binding.EndpointUID]
	})
}

// specOfEndpoint decodes the endpoint spec the reconciler already admitted.
func specOfEndpoint(endpoint *unstructured.Unstructured) v1beta1.EndpointSpec {
	if endpoint == nil {
		return v1beta1.EndpointSpec{}
	}
	kind, _, _ := unstructured.NestedString(endpoint.Object, "spec", "kind")
	host, _, _ := unstructured.NestedString(endpoint.Object, "spec", "host")
	return v1beta1.EndpointSpec{Kind: v1beta1.EndpointKind(kind), Host: host}
}
