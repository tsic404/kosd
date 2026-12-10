// Package batch_install verifies KOSD-TC-194: a batch answers with the plan and its
// object references, the projections show only formal objects, and the raw
// collection carries the terminal state — a formal object for the accepted item,
// and a reference-free placeholder with the failure reason for the refused one
// (KOSD-AC-87, KOSD-C-13).
package batch_install

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	entryGroup       = "desktop.example.test"
	entryVersion     = "v1"
	entryKind        = "DesktopEntry"
	entryPlural      = "desktopentries"
	entryNamespace   = "desktop"
	refusedTarget    = "shop"
	keptTarget       = "kept-app"
	definitionRef    = "plain"
	applyPath        = "/api/v1/apply-requests"
	listPath         = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	placeholderLabel = "kos.tsic.top/placeholder"
	requestTimeout   = 30 * time.Second
)

// declaration serves one product class whose objects may reference an
// application.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "thirdparty.desktop", Version: "1.0.0", APIGroup: entryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: entryGroup, Kind: entryKind, Resource: entryPlural,
				Versions: []string{entryVersion}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
		},
	}
}

// entry renders one desktop entry naming the application with the given basis.
func entry(name string, reference map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion,
		"kind":       entryKind,
		"metadata": map[string]any{
			"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"},
		},
		"spec": map[string]any{"applicationRef": reference},
	}
}

// gatedClient pauses the second read of one application, so the case can move
// that target between the acceptance decision and the write that carries it out.
type gatedClient struct {
	dynamic.Interface
	name  string
	after int
	// createName pauses the create of one object, so a case can put a formal
	// object at that name before the accepted set stages its placeholder.
	createName string
	mu         sync.Mutex
	reads      int
	blocked    chan struct{}
	release    chan struct{}
	once       sync.Once
}

// Resource implements dynamic.Interface.
func (g *gatedClient) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	base := g.Interface.Resource(resource)
	if resource.Group == api.Group && resource.Resource == "applications" {
		return gatedResource{NamespaceableResourceInterface: base, client: g}
	}
	if g.createName != "" {
		// The staging create happens on the extension class, so that resource
		// carries the create gate too.
		return gatedResource{NamespaceableResourceInterface: base, client: g}
	}
	return base
}

// gatedResource carries the gate into a namespace-scoped resource.
type gatedResource struct {
	dynamic.NamespaceableResourceInterface
	client *gatedClient
}

// Namespace implements dynamic.NamespaceableResourceInterface.
func (r gatedResource) Namespace(namespace string) dynamic.ResourceInterface {
	return gatedNamespaced{ResourceInterface: r.NamespaceableResourceInterface.Namespace(namespace), client: r.client}
}

// gatedNamespaced pauses the second read of the watched object.
type gatedNamespaced struct {
	dynamic.ResourceInterface
	client *gatedClient
}

// Create implements dynamic.ResourceInterface.
func (r gatedNamespaced) Create(ctx context.Context, object *unstructured.Unstructured, options metav1.CreateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if r.client.createName != "" && object.GetName() == r.client.createName {
		r.client.once.Do(func() { close(r.client.blocked) })
		select {
		case <-r.client.release:
		case <-ctx.Done():
		}
	}
	return r.ResourceInterface.Create(ctx, object, options, subresources...)
}

// Get implements dynamic.ResourceInterface.
func (r gatedNamespaced) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if name == r.client.name {
		r.client.mu.Lock()
		r.client.reads++
		read := r.client.reads
		r.client.mu.Unlock()
		if read >= r.client.after {
			r.client.once.Do(func() { close(r.client.blocked) })
			select {
			case <-r.client.release:
			case <-ctx.Done():
			}
		}
	}
	return r.ResourceInterface.Get(ctx, name, options, subresources...)
}

// TestBatchInstall__reaches_terminal_state_and_hides_placeholders runs one accepted set whose
// target starts removing before the writes reach it: the refused create keeps a
// reference-free placeholder, the refused update keeps its stored reference and
// records the reason, and the projections show only formal objects.
func TestBatchInstall__reaches_terminal_state_and_hides_placeholders(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	// The class serves the status subresource, which is the shape a controller-
	// owned class uses; the failure condition has to land through it.
	cluster.InstallCRDWithStatus(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	for _, name := range []string{refusedTarget, keptTarget} {
		cluster.CreateApplication(t, name, definitionRef, harness.Namespace)
		if phase := cluster.SettleApplication(t, controller, name, 6); phase != app.PhaseReady {
			t.Fatalf("%s: phase = %q, want %q", name, phase, app.PhaseReady)
		}
	}
	cluster.WaitForReferenceGate(t, entryGroup, entryVersion, entryPlural, entryNamespace, "gate-canary", entry("gate-canary", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": refusedTarget,
	}))
	keptBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, keptTarget)
	refusedBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, refusedTarget)

	// One formal entry already references the target that stays; the batch moves
	// it onto the target that starts removing.
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	entries := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace)
	if _, err := entries.Create(ctx, &unstructured.Unstructured{Object: entry("moved", keptBasis)}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed the entry the batch moves: %v", err)
	}
	movedBefore, err := entries.Get(ctx, "moved", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the seeded entry: %v", err)
	}

	// Acceptance reads the target once per object; the execute pass reads it
	// again for the create, and that is where the case moves it.
	gated := &gatedClient{
		Interface: cluster.Dynamic, name: refusedTarget, after: 3,
		blocked: make(chan struct{}), release: make(chan struct{}),
	}
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
		config.Dynamic = gated
		config.Source = controlplane.NewClusterSource(gated)
	})

	status, body := gateway.Call(t, http.MethodPost, applyPath, map[string]any{
		"objects": []any{
			entry("kept", keptBasis),
			entry("refused", refusedBasis),
			entry("moved", refusedBasis),
		},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("apply: status %d, body %v", status, body)
	}
	plan, _ := body["plan"].(map[string]any)
	if creates, _ := plan["create"].([]any); len(creates) != 2 {
		t.Fatalf("the accepted plan lists %d created objects, want two", len(creates))
	}
	if updates, _ := plan["update"].([]any); len(updates) != 1 {
		t.Fatalf("the accepted plan lists %d updated objects, want one", len(updates))
	}
	acceptedRefs := plan["create"].([]any)

	select {
	case <-gated.blocked:
	case <-time.After(requestTimeout):
		t.Fatal("the accepted write never reached the target again")
	}
	// The delete and the uninstall rounds run against the unwrapped client: the
	// control plane's own client is paused on this object.
	if err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Delete(
		context.Background(), refusedTarget, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the target: %v", err)
	}
	harness.Eventually(t, 20*time.Second, "the target to be gone", func() bool {
		cluster.ApplicationRound(t, controller, refusedTarget)
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).Get(
			context.Background(), refusedTarget, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	close(gated.release)

	harness.Eventually(t, 20*time.Second, "the batch to reach its terminal states", func() bool {
		// Every accepted create names its exact object in the 202 answer: the case
		// reads each one back by that reference (C-12, C-13).
		for _, planned := range acceptedRefs {
			item, _ := planned.(map[string]any)
			ref, _ := item["ref"].(map[string]any)
			name, _ := ref["name"].(string)
			if name == "" {
				t.Fatalf("the accepted plan carries no object reference: %v", item)
			}
			if _, err := entries.Get(ctx, name, metav1.GetOptions{}); err != nil {
				t.Fatalf("the 202 answer names %q but it cannot be read: %v", name, err)
			}
		}
		kept, err := entries.Get(ctx, "kept", metav1.GetOptions{})
		if err != nil || kept.GetLabels()[placeholderLabel] != "" {
			return false
		}
		refused, err := entries.Get(ctx, "refused", metav1.GetOptions{})
		if err != nil || refused.GetLabels()[placeholderLabel] == "" {
			return false
		}
		if conditions, _, _ := unstructured.NestedSlice(refused.Object, "status", "conditions"); len(conditions) == 0 {
			return false
		}
		moved, err := entries.Get(ctx, "moved", metav1.GetOptions{})
		if err != nil {
			return false
		}
		conditions, _, _ := unstructured.NestedSlice(moved.Object, "status", "conditions")
		return len(conditions) > 0
	})
	// Every accepted create names its exact object in the 202 answer: the case
	// reads each one back by that reference (C-12, C-13).
	for _, planned := range acceptedRefs {
		item, _ := planned.(map[string]any)
		ref, _ := item["ref"].(map[string]any)
		name, _ := ref["name"].(string)
		if name == "" {
			t.Fatalf("the accepted plan carries no object reference: %v", item)
		}
		if _, err := entries.Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("the 202 answer names %q but it cannot be read: %v", name, err)
		}
	}
	kept, err := entries.Get(ctx, "kept", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the kept entry: %v", err)
	}
	reference, _, _ := unstructured.NestedMap(kept.Object, "spec", "applicationRef")
	if name, _ := reference["name"].(string); name != keptTarget {
		t.Fatalf("the kept entry references %q, want %q", name, keptTarget)
	}
	// The stored reference is exactly the basis the request stated (C-97).
	for field, want := range map[string]string{"uid": keptBasis["uid"].(string), "resourceVersion": keptBasis["resourceVersion"].(string)} {
		if got, _ := reference[field].(string); got != want {
			t.Fatalf("the kept reference %s = %q, want %q", field, got, want)
		}
	}
	refused, err := entries.Get(ctx, "refused", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the refused entry: %v", err)
	}
	if _, found, _ := unstructured.NestedMap(refused.Object, "spec", "applicationRef"); found {
		t.Fatalf("the refused placeholder carries a reference: %v", refused.Object["spec"])
	}
	if reason := failureReason(t, refused.Object); reason != "reference_refused" {
		t.Fatalf("the placeholder failure reason = %v, want reference_refused", reason)
	}
	moved, err := entries.Get(ctx, "moved", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the moved entry: %v", err)
	}
	if name, _, _ := unstructured.NestedString(moved.Object, "spec", "applicationRef", "name"); name != keptTarget {
		t.Fatalf("the refused update changed the stored reference to %q, want %q", name, keptTarget)
	}
	if moved.GetResourceVersion() == movedBefore.GetResourceVersion() {
		t.Fatalf("the refused update left no terminal state on the object")
	}
	if reason := failureReason(t, moved.Object); reason != "reference_refused" {
		t.Fatalf("the refused update reason = %v, want reference_refused", reason)
	}

	// The projections show the formal objects only, not the placeholder.
	status, body = gateway.Call(t, http.MethodGet, listPath, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("list: status %d, body %v", status, body)
	}
	items := harness.Items(t, body)
	if len(items) != 2 {
		t.Fatalf("the projection shows %d objects, want the two formal ones: %v", len(items), items)
	}
	names := map[string]bool{}
	for _, item := range items {
		names[harness.String(item, "ref", "name")] = true
	}
	if !names["kept"] || !names["moved"] || names["refused"] {
		t.Fatalf("the projection shows %v, want kept and moved only", names)
	}
}

// failureReason reads the terminal reason one object records.
func failureReason(t *testing.T, object map[string]any) string {
	t.Helper()
	conditions, _, _ := unstructured.NestedSlice(object, "status", "conditions")
	if len(conditions) == 0 {
		t.Fatalf("the object carries no failure condition: %v", object["status"])
	}
	condition, _ := conditions[0].(map[string]any)
	reason, _ := condition["reason"].(string)
	return reason
}

// TestBatchCreate__does_not_overwrite_a_formal_object covers C-05/C-12/C-60: a
// formal object that takes the name between acceptance and staging is left
// exactly as it is, and the accepted create reaches no state of its own.
func TestBatchCreate__does_not_overwrite_a_formal_object(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.InstallCRDWithStatus(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	cluster.CreateApplication(t, keptTarget, definitionRef, harness.Namespace)
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	if phase := cluster.SettleApplication(t, controller, keptTarget, 6); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseReady)
	}
	cluster.WaitForReferenceGate(t, entryGroup, entryVersion, entryPlural, entryNamespace, "gate-canary", entry("gate-canary", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": keptTarget,
	}))
	basis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, keptTarget)

	gated := &gatedClient{
		Interface: cluster.Dynamic, createName: "taken",
		blocked: make(chan struct{}), release: make(chan struct{}),
	}
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
		config.Dynamic = gated
		config.Source = controlplane.NewClusterSource(gated)
	})
	status, body := gateway.Call(t, http.MethodPost, applyPath, map[string]any{
		"objects": []any{entry("taken", basis)},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("apply: status %d, body %v", status, body)
	}
	select {
	case <-gated.blocked:
	case <-time.After(requestTimeout):
		t.Fatal("the accepted set never staged its placeholder")
	}
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	entries := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace)
	formal := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": "taken", "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "another-writer"}},
		"spec": map[string]any{"note": "written by another request"},
	}}
	if _, err := entries.Create(ctx, formal, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the formal object that takes the name: %v", err)
	}
	before, err := entries.Get(ctx, "taken", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the formal object: %v", err)
	}
	close(gated.release)

	harness.Eventually(t, 20*time.Second, "the accepted set to give up the name", func() bool {
		after, err := entries.Get(ctx, "taken", metav1.GetOptions{})
		if err != nil {
			return false
		}
		return after.GetResourceVersion() == before.GetResourceVersion()
	})
	after, err := entries.Get(ctx, "taken", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reread the formal object: %v", err)
	}
	if note, _, _ := unstructured.NestedString(after.Object, "spec", "note"); note != "written by another request" {
		t.Fatalf("the formal object lost its own spec: %v", after.Object["spec"])
	}
	if after.GetLabels()["managed-by"] != "another-writer" {
		t.Fatalf("the formal object lost its own attribution: %v", after.GetLabels())
	}
	if after.GetLabels()[placeholderLabel] != "" {
		t.Fatalf("the formal object was turned into a placeholder: %v", after.GetLabels())
	}
}
