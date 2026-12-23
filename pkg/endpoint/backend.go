package endpoint

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/write"
)

// Backend state reasons of KOSD-C-129. They are written as the Reconciled
// condition reason, so a caller can distinguish a missing Service from one that
// exists without the named http port.
const (
	// ReasonBackendServiceMissing marks an HTTP endpoint whose target Service
	// does not exist in the endpoint's namespace (KOSD-C-129).
	ReasonBackendServiceMissing = "BackendServiceMissing"
	// ReasonBackendPortMissing marks an HTTP endpoint whose target Service has
	// no port named http (KOSD-C-129).
	ReasonBackendPortMissing = "BackendPortMissing"
	// ReasonAppOriginPathPolicyUnsupported marks an HTTP endpoint whose
	// deployment cannot publish its route under a matching IngressClass profile
	// (KOSD-C-130).
	ReasonAppOriginPathPolicyUnsupported = "AppOriginPathPolicyUnsupported"
)

// BackendState is what one round observed about the referenced HTTP Service.
type BackendState int

const (
	// BackendReady means the Service exists and publishes port http.
	BackendReady BackendState = iota
	// BackendServiceMissing means Service/<targetApp> is absent.
	BackendServiceMissing
	// BackendPortMissing means Service/<targetApp> exists but has no http port.
	BackendPortMissing
	// BackendUnobserved means the Service could not be read.
	BackendUnobserved
)

// BackendObservation is the backend reference judgement of one HTTP endpoint.
type BackendObservation struct {
	State   BackendState
	Message string
}

// BackendSource reads the HTTP Service an endpoint references. The default
// reads through the reconciler's cluster writer; a test or an alternate
// assembly may supply its own.
type BackendSource interface {
	Service(ctx context.Context, namespace, name string) (*unstructured.Unstructured, error)
}

// writerBackend reads Services through the reconciler's write path.
type writerBackend struct {
	writer *write.Writer
}

// Service implements BackendSource.
func (w writerBackend) Service(ctx context.Context, namespace, name string) (*unstructured.Unstructured, error) {
	if w.writer == nil {
		return nil, fmt.Errorf("no cluster client")
	}
	return w.writer.Get(ctx, write.Ref{Group: "", Version: "v1", Kind: "Service", Namespace: namespace, Name: name})
}

// observeBackend reads the HTTP Service the endpoint's Ingress points at. The
// endpoint reconciler never creates, mutates or adopts that Service
// (KOSD-C-129): it only reports whether the referenced port exists.
func (r *Reconciler) observeBackend(ctx context.Context, entry Entry) BackendObservation {
	if entry.Spec.Kind != v1beta1.EndpointKindHTTPHost && entry.Spec.Kind != v1beta1.EndpointKindHTTPPath {
		return BackendObservation{State: BackendReady}
	}
	namespace := entry.Ref.Namespace
	name := entry.Spec.TargetApp
	expectation := fmt.Sprintf("期望 %s/Service/%s 的命名端口 http", namespace, name)
	source := r.Backend
	if source == nil {
		source = writerBackend{writer: r.writer}
	}
	service, err := source.Service(ctx, namespace, name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return BackendObservation{State: BackendServiceMissing, Message: "后端 Service 不存在：" + expectation}
		}
		return BackendObservation{State: BackendUnobserved, Message: "无法观察后端 Service：" + expectation}
	}
	if !hasNamedPort(service, "http") {
		return BackendObservation{State: BackendPortMissing, Message: "后端 Service 缺少命名端口 http：" + expectation}
	}
	return BackendObservation{State: BackendReady}
}

// hasNamedPort reports whether a Service publishes a port with the given name.
func hasNamedPort(service *unstructured.Unstructured, name string) bool {
	ports, found, err := unstructured.NestedSlice(service.Object, "spec", "ports")
	if err != nil || !found {
		return false
	}
	for _, raw := range ports {
		port, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if text, _ := port["name"].(string); text == name {
			return true
		}
	}
	return false
}

// IngressPolicy judges whether this deployment can publish the HTTP route of
// one endpoint (KOSD-C-130). A nil policy keeps the pre-C-130 behaviour for
// assemblies that configure no window routing.
type IngressPolicy interface {
	// Class returns the IngressClass name to write on the route. A non-nil
	// error means the configured class/profile is unsupported or unreadable;
	// the route is withdrawn and the endpoint reports
	// ReasonAppOriginPathPolicyUnsupported.
	Class(ctx context.Context, endpoint *unstructured.Unstructured, spec v1beta1.EndpointSpec) (string, error)
}

// OriginBinder wires the endpoint reconciler's field of the authoritative
// origin registry (KOSD-C-130). Binding precedes publishing the route and the
// ingress UID is recorded after it; the reconciler never creates a claim or
// writes loader-owned fields.
type OriginBinder interface {
	// Bind records the endpoint and application UIDs under an existing active
	// claim before the route is published. publish is false when the write is
	// the in-flight placeholder.
	Bind(ctx context.Context, endpoint *unstructured.Unstructured, spec v1beta1.EndpointSpec, targetUID string) error
	// Published records the Ingress UID after the route was written.
	Published(ctx context.Context, endpoint *unstructured.Unstructured, ingressUID string) error
	// Unbind clears the binding once the reconciler confirms the old host route
	// is no longer published.
	Unbind(ctx context.Context, spec v1beta1.EndpointSpec, endpointUID string) error
	// Detach clears every other binding of one endpoint (an old host it no
	// longer publishes), keeping the current origin when keepOrigin is set.
	Detach(ctx context.Context, endpointUID, keepOrigin string) error
	// DetachOrphans clears bindings whose endpoint no longer exists after the
	// old routes were confirmed removed.
	DetachOrphans(ctx context.Context, live map[string]bool) error
}
