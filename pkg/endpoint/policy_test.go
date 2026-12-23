package endpoint

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
)

// stubPolicy answers a fixed IngressClass or error.
type stubPolicy struct {
	class string
	err   error
}

func (p stubPolicy) Class(context.Context, *unstructured.Unstructured, v1beta1.EndpointSpec) (string, error) {
	return p.class, p.err
}

// stubOrigins records the binding calls of one round.
type stubOrigins struct {
	events *[]string
}

func (b stubOrigins) Bind(context.Context, *unstructured.Unstructured, v1beta1.EndpointSpec, string) error {
	*b.events = append(*b.events, "bind")
	return nil
}

func (b stubOrigins) Published(context.Context, *unstructured.Unstructured, string) error {
	*b.events = append(*b.events, "published")
	return nil
}

func (b stubOrigins) Unbind(context.Context, v1beta1.EndpointSpec, string) error {
	*b.events = append(*b.events, "unbind")
	return nil
}

func (b stubOrigins) Detach(context.Context, string, string) error {
	*b.events = append(*b.events, "detach")
	return nil
}

func (b stubOrigins) DetachOrphans(context.Context, map[string]bool) error {
	*b.events = append(*b.events, "detach-orphans")
	return nil
}

// TestPathPolicyFillsIngressClassAndBindsOrigin states the C-130 route half: an
// HTTP route is published under the matched IngressClass and the origin
// binding is registered before the publish and completed with the Ingress UID
// after it.
func TestPathPolicyFillsIngressClassAndBindsOrigin(t *testing.T) {
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
	})
	writer, fake := endpointWriter(site, applicationFixture("web", "uid-web", false), serviceFixture("default", "web", "http"))
	reconciler := NewReconciler(writer, nil)
	var events []string
	reconciler.Policy = stubPolicy{class: "nginx-raw"}
	reconciler.Origins = stubOrigins{events: &events}

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")

	ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "site")
	if ingress == nil {
		t.Fatal("a supported path policy published no Ingress")
	}
	if got, _, _ := unstructured.NestedString(ingress.Object, "spec", "ingressClassName"); got != "nginx-raw" {
		t.Fatalf("ingressClassName = %q, want nginx-raw", got)
	}
	bindings := make([]string, 0, len(events))
	for _, event := range events {
		if event != "detach-orphans" {
			bindings = append(bindings, event)
		}
	}
	if len(bindings) < 3 || len(bindings)%3 != 0 {
		t.Fatalf("binding events = %v, want bind, published then detach groups", events)
	}
	for index := 0; index+2 < len(bindings); index += 3 {
		if bindings[index] != "bind" || bindings[index+1] != "published" || bindings[index+2] != "detach" {
			t.Fatalf("binding events = %v, want bind, published then detach groups", events)
		}
	}
	stored := storedEndpoint(t, fake, "site")
	requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionTrue)
}

// TestPathPolicyFailureWithdrawsTheRouteOnlyWhenBackendIsHealthy states both
// priorities of C-130: an unsupported policy withdraws the route and reports
// AppOriginPathPolicyUnsupported when the Service is fine, while a missing
// Service stays the earlier BackendServiceMissing failure.
func TestPathPolicyFailureWithdrawsTheRouteOnlyWhenBackendIsHealthy(t *testing.T) {
	site := endpointFixture("site", "uid-site", true, v1beta1.EndpointSpec{
		Kind: v1beta1.EndpointKindHTTPHost, TargetApp: "web", Host: "site.test",
	})
	writer, fake := endpointWriter(site, applicationFixture("web", "uid-web", false), serviceFixture("default", "web", "http"))
	reconciler := NewReconciler(writer, nil)
	var events []string
	reconciler.Policy = stubPolicy{err: errors.New("class profile mismatch")}
	reconciler.Origins = stubOrigins{events: &events}

	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored := storedEndpoint(t, fake, "site")
	condition := requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionFalse)
	if condition.Reason != ReasonAppOriginPathPolicyUnsupported {
		t.Fatalf("reason = %q, want %q", condition.Reason, ReasonAppOriginPathPolicyUnsupported)
	}
	if health, _, _ := unstructured.NestedString(stored.Object, "status", "health", "state"); health != string(v1beta1.HealthStateUnavailable) {
		t.Fatalf("health = %q, want Unavailable", health)
	}
	if ingress := storedAction(t, fake, schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "site"); ingress != nil {
		t.Fatal("an unsupported path policy kept the Ingress published")
	}
	if len(events) == 0 || events[len(events)-1] != "unbind" {
		t.Fatalf("binding events = %v, want the old binding cleared", events)
	}

	// The missing Service keeps priority over the policy.
	writer, fake = endpointWriter(site, applicationFixture("web", "uid-web", false))
	reconciler = NewReconciler(writer, nil)
	reconciler.Policy = stubPolicy{err: errors.New("class profile mismatch")}
	reconcileEndpointObject(t, reconciler, "Endpoint", "site")
	stored = storedEndpoint(t, fake, "site")
	condition = requireEndpointCondition(t, stored, api.ConditionReconciled, metav1.ConditionFalse)
	if condition.Reason != ReasonBackendServiceMissing {
		t.Fatalf("reason = %q, want %q", condition.Reason, ReasonBackendServiceMissing)
	}
}
