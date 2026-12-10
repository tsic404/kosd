package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// ReferenceGate is the running admission endpoint the reference cases use: the
// same service serves the webhook, settles the pending writes and releases the
// uninstalls (C-97, C-101).
type ReferenceGate struct {
	// Service is the gate the control plane and the application reconciler use.
	Service *reference.Service
	// Endpoint is what the admission configuration points at.
	Endpoint reference.WebhookEndpoint
	// Registry keeps the pending writes; it survives a restart of the endpoint.
	Registry *reference.MemoryRegistry
	// Terminal reports the running kernel's request records; a case records
	// them itself.
	Terminal *reference.MemoryTerminal

	cluster    *Cluster
	resolver   *mutableResolver
	server     *httptest.Server
	degenerate *toggleRegistry
}

// toggleRegistry makes the gate's pending store fail on demand, which is how a
// case constructs "the endpoint is reachable but cannot decide" (C-100).
type toggleRegistry struct {
	inner reference.Registry
	mu    sync.Mutex
	fail  bool
}

// Put records one request's pending writes unless the case opened the failure.
func (r *toggleRegistry) Put(ctx context.Context, pendings []reference.Pending) error {
	if r.opened() {
		return errGateCannotDecide
	}
	return r.inner.Put(ctx, pendings)
}

// Delete removes one pending write unless the case opened the failure.
func (r *toggleRegistry) Delete(ctx context.Context, requestID, target string) error {
	if r.opened() {
		return errGateCannotDecide
	}
	return r.inner.Delete(ctx, requestID, target)
}

// List reads the pending writes unless the case opened the failure.
func (r *toggleRegistry) List(ctx context.Context) ([]reference.Pending, error) {
	if r.opened() {
		return nil, errGateCannotDecide
	}
	return r.inner.List(ctx)
}

// Fail opens or closes the pending store's failure.
func (r *toggleRegistry) Fail(fail bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail = fail
}

// opened reports whether the store fails.
func (r *toggleRegistry) opened() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fail
}

// mutableResolver lets a case bind the served classes after the install pass
// produced the registry.
type mutableResolver struct {
	mu    sync.RWMutex
	inner reference.Resolver
}

// set binds the served classes.
func (m *mutableResolver) set(resolver reference.Resolver) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inner = resolver
}

// Class implements reference.Resolver.
func (m *mutableResolver) Class(group, kind string) (reference.Class, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.inner == nil {
		return reference.Class{}, false
	}
	return m.inner.Class(group, kind)
}

// Resource implements reference.Resolver.
func (m *mutableResolver) Resource(group, kind string) (schema.GroupVersionResource, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.inner == nil {
		return schema.GroupVersionResource{}, false
	}
	return m.inner.Resource(group, kind)
}

// registryResolver resolves classes through one installed registry and kernel
// kinds through the kernel table.
type registryResolver struct {
	registry *extension.Registry
}

// Class implements reference.Resolver.
func (r registryResolver) Class(group, kind string) (reference.Class, bool) {
	if r.registry == nil {
		return reference.Class{}, false
	}
	class, ok := r.registry.ObjectClass(group, kind)
	if !ok {
		return reference.Class{}, false
	}
	return reference.Class{
		Group:      group,
		Kind:       kind,
		Versions:   class.Versions,
		Resource:   class.Resource,
		Namespaced: class.Namespaced,
		References: class.References,
	}, true
}

// Resource implements reference.Resolver.
func (r registryResolver) Resource(group, kind string) (schema.GroupVersionResource, bool) {
	if group == api.Group {
		name, ok := api.ResourceName(kind)
		if !ok {
			return schema.GroupVersionResource{}, false
		}
		return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: name}, true
	}
	class, ok := r.Class(group, kind)
	if !ok || len(class.Versions) == 0 {
		return schema.GroupVersionResource{}, false
	}
	return schema.GroupVersionResource{Group: group, Version: class.Versions[0], Resource: class.Resource}, true
}

// StartReferenceGate serves the admission endpoint over TLS and makes the
// install pass write the configuration that points at it. A case binds the
// served classes with Use after the install pass produced the registry.
func (c *Cluster) StartReferenceGate(t *testing.T) *ReferenceGate {
	t.Helper()
	memory := &reference.MemoryRegistry{}
	gate := &ReferenceGate{cluster: c, Registry: memory, Terminal: &reference.MemoryTerminal{}, resolver: &mutableResolver{},
		degenerate: &toggleRegistry{inner: memory}}
	gate.start(t)
	t.Cleanup(gate.Stop)
	return gate
}

// start begins one TLS listener around the gate's handler.
func (g *ReferenceGate) start(t *testing.T) {
	t.Helper()
	if g.Service == nil {
		g.Service = reference.NewService(&reference.Service{
			Dynamic:  g.cluster.Dynamic,
			Resolver: g.resolver,
			Registry: g.degenerate,
			Terminal: g.Terminal,
			Endpoint: reference.WebhookEndpoint{URL: "https://pending" + reference.WebhookPath + "/pending-token"},
			Ready:    func() bool { return g.server != nil },
		})
	}
	g.server = httptest.NewTLSServer(g.Service.AdmissionHandler())
	address := g.server.Listener.Addr().String()
	certificate := g.server.Certificate()
	g.Endpoint = reference.WebhookEndpoint{
		URL:      "https://" + address + reference.WebhookPath + "/test-token",
		CABundle: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}),
	}
	g.Service.Endpoint = g.Endpoint
	g.cluster.webhook = &g.Endpoint
}

// Use binds the served classes to one installed registry, so the admission
// endpoint judges with the declarations the install pass produced.
func (g *ReferenceGate) Use(registry *extension.Registry) {
	g.resolver.set(registryResolver{registry: registry})
}

// Restart replaces the endpoint process with a fresh one over the same pending
// registry and terminal records, as a restart of the control plane does. The
// admission configuration must be written again by an install pass.
func (g *ReferenceGate) Restart(t *testing.T) {
	t.Helper()
	// The pending records are the durable state: the restarted process reads
	// them back, exactly as it would after a restart (C-101).
	entries, err := g.Registry.List(context.Background())
	if err != nil {
		t.Fatalf("read the pending registry before restart: %v", err)
	}
	g.Stop()
	memory := &reference.MemoryRegistry{}
	if err := memory.Put(context.Background(), entries); err != nil {
		t.Fatalf("restore the pending registry: %v", err)
	}
	g.Registry = memory
	g.degenerate = &toggleRegistry{inner: memory}
	// The process object is the one the control plane and the reconciler hold;
	// a restart replaces its state, not the handle (C-101).
	g.Service.Registry = g.degenerate
	g.start(t)
}

// RefreshReferenceConfiguration rewrites the admission configuration to this
// endpoint, as an install pass does after a restart changed the address.
func (g *ReferenceGate) RefreshReferenceConfiguration(t *testing.T) {
	t.Helper()
	configurations := g.cluster.Kube.AdmissionregistrationV1().ValidatingWebhookConfigurations()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	stored, err := configurations.Get(ctx, reference.WebhookConfigurationName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the admission configuration: %v", err)
	}
	for index := range stored.Webhooks {
		url := g.Endpoint.URL
		stored.Webhooks[index].ClientConfig.URL = &url
		stored.Webhooks[index].ClientConfig.CABundle = g.Endpoint.CABundle
	}
	if _, err := configurations.Update(ctx, stored, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("refresh the admission configuration: %v", err)
	}
}

// Fail opens or closes the endpoint's "cannot decide" failure: the endpoint stays
// reachable and answers 503 (C-100).
func (g *ReferenceGate) Fail(fail bool) {
	g.degenerate.Fail(fail)
}

// Stop ends the endpoint. A stopped endpoint is what the running kernel reports
// as an unreachable webhook.
func (g *ReferenceGate) Stop() {
	if g.server != nil {
		g.server.Close()
		g.server = nil
	}
}

// Admit runs one admission review through the endpoint the running kernel
// calls. A case uses it to construct the "allowed but not landed" window without
// pausing the API server.
func (g *ReferenceGate) Admit(t *testing.T, request *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	t.Helper()
	if g.server == nil {
		t.Fatal("the reference endpoint is not running")
	}
	review := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		Request:  request,
	}
	encoded, err := json.Marshal(review)
	if err != nil {
		t.Fatalf("encode the admission review: %v", err)
	}
	response, err := g.server.Client().Post(g.Endpoint.URL, "application/json", bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("call the reference endpoint: %v", err)
	}
	defer response.Body.Close()
	answer := admissionv1.AdmissionReview{}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		t.Fatalf("decode the admission response: %v", err)
	}
	return answer.Response
}

// ExpectTerminal records a terminal for every pending write the endpoint
// admitted, keyed by the identifier the running kernel gave each request. It is
// how a case supplies the running kernel's record after the request finished.
func (g *ReferenceGate) ExpectTerminal(t *testing.T, outcome reference.Outcome) {
	t.Helper()
	entries, err := g.Registry.List(context.Background())
	if err != nil {
		t.Fatalf("read the pending registry: %v", err)
	}
	for _, entry := range entries {
		g.Terminal.Record(entry.ID, outcome)
	}
}

// Gate returns the reconciler gate over the stored references and this
// endpoint's pending writes.
func (g *ReferenceGate) Gate(registry *extension.Registry) AppReferenceGate {
	return AppReferenceGate{
		stored: extension.ReferenceGate{Dynamic: g.cluster.Dynamic, Registry: registry},
		order:  g.Service,
	}
}

// errGateCannotDecide is what the opened pending store answers.
var errGateCannotDecide = errors.New("the reference gate cannot decide")

// AppReferenceGate combines the stored-reference scan with the pending writes
// and the release step (C-101).
type AppReferenceGate struct {
	stored extension.ReferenceGate
	order  *reference.Service
}

// Referrers implements the stored scan.
func (g AppReferenceGate) Referrers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	return g.stored.Referrers(ctx, target)
}

// PendingBlockers implements the pending scan.
func (g AppReferenceGate) PendingBlockers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	if g.order == nil {
		return nil, nil
	}
	return g.order.PendingBlockers(ctx, target)
}

// Release settles the pending writes and runs the uninstall's release under the
// same lock.
func (g AppReferenceGate) Release(ctx context.Context, target write.Ref, stored func(context.Context) ([]v1beta1.ObjectRef, error), release func() error) ([]v1beta1.ObjectRef, error) {
	if g.order == nil {
		referrers, err := stored(ctx)
		if err != nil {
			return nil, err
		}
		if len(referrers) > 0 {
			return referrers, nil
		}
		return nil, release()
	}
	return g.order.Release(ctx, target, stored, release)
}
