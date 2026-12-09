package diagnostics

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/abi"
	"github.com/tsic404/kosd/pkg/degrade"
)

const (
	// diagnosticCredential is the submitted config value a bundle must never
	// carry (DIAG-TC-89).
	diagnosticCredential = "labjvh-ozk-dsnx-p8wf6o-pftir"
	// liveCredential is the value an out-of-band writer left on the live
	// ConfigMap; only its path may be reported (DIAG-TC-89).
	liveCredential = "rotated-outside-cluster-z7k2q"
	// widgetGroup is the extension group the fixture renders.
	widgetGroup = "widgets.example.test"
)

// staticProtection reports one fixed degradation-protection status.
type staticProtection struct {
	status degrade.ProtectionStatus
}

// Status implements Protection.
func (p staticProtection) Status() degrade.ProtectionStatus { return p.status }

// kernelKinds names the objects whose segment is a kernel link of C-26.
var kernelKinds = map[string]bool{
	"Application": true, "Endpoint": true, "Ingress": true,
	"Service": true, "Deployment": true, "Node": true,
}

// richDiagnosticSource serves one application whose chain walks an endpoint, an
// ingress, a service, a workload, a pod, a node and one extension object, plus
// the definition the bundle re-renders and the events of the read window.
func richDiagnosticSource(now time.Time) *fakeSource {
	application := &v1beta1.Application{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Application"},
		ObjectMeta: metav1.ObjectMeta{Name: "shop", Namespace: "default"},
		Spec: v1beta1.ApplicationSpec{
			Namespace:     "default",
			DefinitionRef: "web",
			Config:        runtime.RawExtension{Raw: []byte(`{"adminPassword":"` + diagnosticCredential + `"}`)},
		},
		Status: v1beta1.ApplicationStatus{
			Phase:  "Running",
			Health: v1beta1.Health{State: v1beta1.HealthStateHealthy},
			Conditions: []metav1.Condition{{
				Type: api.ConditionReconciled, Status: "True", Reason: "Applied", Message: "applied",
			}},
			Rendered: []v1beta1.ObjectRef{
				{Group: "apps", Version: "v1", Kind: "Deployment", Namespace: "default", Name: "shop"},
				{Group: widgetGroup, Version: "v1", Kind: "Widget", Namespace: "default", Name: "shop-widget"},
			},
		},
	}
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec: v1beta1.ApplicationDefinitionSpec{
			Config: []v1beta1.ConfigField{{Name: "adminPassword", Type: "string"}},
			Template: `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}-config
  namespace: {{ .Namespace }}
data:
  adminPassword: {{ .Config.adminPassword }}
---
apiVersion: v1
kind: Secret
metadata:
  name: {{ .Name }}-secret
  namespace: {{ .Namespace }}
stringData:
  adminPassword: {{ .Config.adminPassword }}
`,
		},
	}

	objects := map[Target]*unstructured.Unstructured{
		{Group: api.Group, Version: "v1beta1", Kind: "Application", Resource: "applications", Namespace: "default", Name: "shop"}: mustObject(application),
		{Group: api.Group, Version: "v1beta1", Kind: "ApplicationDefinition", Resource: "applicationdefinitions", Name: "web"}:    mustObject(definition),
		{Group: api.Group, Version: "v1beta1", Kind: "Endpoint", Resource: "endpoints", Namespace: "default", Name: "entry"}: {
			Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1",
				"kind":       "Endpoint",
				"metadata":   map[string]any{"name": "entry", "namespace": "default"},
				"spec":       map[string]any{"kind": string(v1beta1.EndpointKindHTTPHost), "targetApp": "shop"},
				"status": map[string]any{"conditions": []any{map[string]any{
					"type": api.ConditionReconciled, "status": "True", "reason": "Applied", "message": "applied",
				}}},
			},
		},
		{Group: "networking.k8s.io", Version: "v1", Kind: "Ingress", Resource: "ingresses", Namespace: "default", Name: "entry"}: {
			Object: map[string]any{
				"apiVersion": "networking.k8s.io/v1",
				"kind":       "Ingress",
				"metadata":   map[string]any{"name": "entry", "namespace": "default"},
				"spec": map[string]any{"defaultBackend": map[string]any{
					"service": map[string]any{"name": "shop-backend", "port": map[string]any{"number": int64(8080)}},
				}},
				"status": map[string]any{"conditions": []any{map[string]any{
					"type": api.ConditionReconciled, "status": "True", "reason": "Applied", "message": "applied",
				}}},
			},
		},
		{Group: "", Version: "v1", Kind: "Service", Resource: "services", Namespace: "default", Name: "shop-backend"}: {
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Service",
				"metadata":   map[string]any{"name": "shop-backend", "namespace": "default"},
				"spec":       map[string]any{"selector": map[string]any{"app": "shop"}},
			},
		},
		{Group: "apps", Version: "v1", Kind: "Deployment", Resource: "deployments", Namespace: "default", Name: "shop"}: {
			Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": "shop", "namespace": "default"},
				"spec": map[string]any{
					"replicas": int64(2),
					"selector": map[string]any{"matchLabels": map[string]any{"app": "shop"}},
				},
				"status": map[string]any{"readyReplicas": int64(0)},
			},
		},
		{Group: "", Version: "v1", Kind: "Pod", Resource: "pods", Namespace: "default", Name: "shop-0"}: {
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata":   map[string]any{"name": "shop-0", "namespace": "default", "labels": map[string]any{"app": "shop"}},
				"spec":       map[string]any{"nodeName": "node-a"},
				"status":     map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
			},
		},
		{Group: "", Version: "v1", Kind: "Node", Resource: "nodes", Name: "node-a"}: {
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Node",
				"metadata":   map[string]any{"name": "node-a"},
				"status": map[string]any{
					"conditions": []any{map[string]any{
						"type": "Ready", "status": "False",
						"reason": "NodeNotReady", "message": "kubelet stopped posting node status",
					}},
					"nodeInfo": map[string]any{"kubeletVersion": "v1.32.0", "osImage": "KOS Linux"},
				},
			},
		},
		{Group: widgetGroup, Version: "v1", Kind: "Widget", Resource: "widgets", Namespace: "default", Name: "shop-widget"}: {
			Object: map[string]any{
				"apiVersion": widgetGroup + "/v1",
				"kind":       "Widget",
				"metadata":   map[string]any{"name": "shop-widget", "namespace": "default"},
				"status": map[string]any{
					"phase": "Running", "health": map[string]any{"state": "Healthy"},
					"conditions": []any{map[string]any{"type": api.ConditionReconciled, "status": "True"}},
				},
			},
		},
		// The live ConfigMap drifted from the render by one value; only the
		// path may reach the bundle, never the value (DIAG-TC-89).
		{Group: "", Version: "v1", Kind: "ConfigMap", Resource: "configmaps", Namespace: "default", Name: "shop-config"}: {
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata":   map[string]any{"name": "shop-config", "namespace": "default"},
				"data":       map[string]any{"adminPassword": liveCredential},
			},
		},
		eventKey("shop-backend-unavailable"): eventObject("shop-backend-unavailable", "default", "Application", "default", "shop", now.Add(-5*time.Minute)),
		eventKey("shop-node-not-ready"):      eventObject("shop-node-not-ready", "default", "Node", "", "node-a", now.Add(-2*time.Minute)),
		eventKey("shop-old-warning"):         eventObject("shop-old-warning", "default", "Application", "default", "shop", now.Add(-2*time.Hour)),
	}
	return &fakeSource{objects: objects, getErrs: map[Target]error{}, listErrs: map[string]error{"Event": nil}}
}

// eventKey names one stored event.
func eventKey(name string) Target {
	return Target{Version: "v1", Kind: "Event", Resource: "events", Namespace: "default", Name: name}
}

// richDiagnosticEnvironment is the extension state the fixture reports: one
// adapter covering the Widget, its installed component, and an unsorted
// capability catalogue.
func richDiagnosticEnvironment(withAdapter bool) Environment {
	environment := Environment{
		Capabilities: []Capability{
			{Name: "widgets", Version: "2", Source: "widget-runtime"},
			{Name: "archive", Version: "1", Source: KernelSource},
		},
		Components: []Component{
			{Name: "shop-widget-runtime", Identifier: "widget-runtime", Version: "2.1.0", Phase: "Ready", Health: "Healthy"},
			{Name: "archive-runtime", Identifier: "aaa-first", Version: "1.0", Phase: "Ready", Health: "Healthy"},
		},
	}
	if withAdapter {
		environment.Adapters = []Adapter{{
			ID: "widget-diagnostics", Group: widgetGroup, Kind: "Widget",
			Version: "v1", Resource: "widgets", Segment: LinkWorkload,
			Source: widgetGroup + " diagnostics", Components: []string{"widget-runtime"},
		}}
	}
	return environment
}

// richDiagnosticService builds the service the cases exercise.
func richDiagnosticService(now time.Time, withAdapter bool) *Service {
	return &Service{
		Source:      richDiagnosticSource(now),
		Environment: richDiagnosticEnvironment(withAdapter),
		Now:         func() time.Time { return now },
		Protection: staticProtection{status: degrade.ProtectionStatus{
			IsMeasurable: true, IsDegraded: true, Reason: "内存 P95 超过阈值",
			P95Bytes: 4096, ThresholdBytes: 2048, MeasuredAt: now.Add(-30 * time.Second),
		}},
	}
}

// TestEvidenceChain__OrdersKernelLinksAndResolvesTheDeepestNodeFailure pins
// DIAG-TC-12: the chain keeps C-26's kernel order, the backend segment follows
// the service the Ingress names, an extension object sits at the link its
// adapter declares, the evidence carries both fact and inference, and the
// degradation reason points at the deepest observed object.
func TestEvidenceChain__OrdersKernelLinksAndResolvesTheDeepestNodeFailure(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	service := richDiagnosticService(now, true)
	chain, err := service.Chain(context.Background(), "default", "shop")
	if err != nil {
		t.Fatalf("assemble the evidence chain: %v", err)
	}

	kernel := make([]Link, 0, len(chain.Segments))
	for _, segment := range chain.Segments {
		if kernelKinds[segment.Object.Kind] {
			kernel = append(kernel, segment.Link)
		}
	}
	want := []Link{LinkApplication, LinkEndpoint, LinkRoute, LinkBackend, LinkWorkload, LinkNode}
	if len(kernel) != len(want) {
		t.Fatalf("kernel links = %v, want %v", kernel, want)
	}
	for index, link := range want {
		if kernel[index] != link {
			t.Fatalf("kernel links = %v, want %v", kernel, want)
		}
	}

	backend := segmentByKind(t, chain, "Service")
	if backend.Object.Name != "shop-backend" {
		t.Fatalf("backend segment object = %v, want the service the Ingress names", backend.Object)
	}

	bases := map[Basis]bool{}
	for _, segment := range chain.Segments {
		if !segment.Observable {
			t.Fatalf("segment %s is unobservable: %s", segment.Link, segment.Reason)
		}
		if len(segment.Evidence) == 0 {
			t.Fatalf("segment %s carries no evidence", segment.Link)
		}
		for _, entry := range segment.Evidence {
			if entry.Conclusion == "" || entry.Source == "" || entry.Object.Name == "" ||
				entry.ObservedAt.IsZero() || entry.RawState == "" || entry.Impact == "" || entry.NextAction == "" {
				t.Fatalf("segment %s carries an incomplete evidence entry: %+v", segment.Link, entry)
			}
			if entry.Basis != BasisFact && entry.Basis != BasisInference {
				t.Fatalf("segment %s evidence basis = %q", segment.Link, entry.Basis)
			}
			bases[entry.Basis] = true
		}
	}
	if !bases[BasisFact] || !bases[BasisInference] {
		t.Fatalf("evidence bases = %v, want both a fact and an inference", bases)
	}

	widget := segmentByKind(t, chain, "Widget")
	if widget.Object.Name != "shop-widget" || widget.Link != LinkWorkload {
		t.Fatalf("extension segment = %v at %q, want shop-widget at %q", widget.Object, widget.Link, LinkWorkload)
	}
	if widget.Evidence[0].Source != widgetGroup+" diagnostics" {
		t.Fatalf("extension evidence source = %q, want the declared source", widget.Evidence[0].Source)
	}

	component := segmentByKind(t, chain, "SystemComponent")
	if component.Object.Name != "shop-widget-runtime" || component.Link != LinkWorkload {
		t.Fatalf("component segment = %v at %q", component.Object, component.Link)
	}

	conclusion := chain.Conclusion
	if conclusion.Basis != BasisFact || conclusion.Segment != LinkNode ||
		conclusion.Object.Kind != "Node" || conclusion.Object.Name != "node-a" || conclusion.NextAction == "" {
		t.Fatalf("conclusion = %+v, want the NotReady node segment", conclusion)
	}
}

// TestAdapterUnavailable__MarksOnlyItsSegmentUnobservable pins DIAG-TC-13:
// without the adapter that covers the extension class, only that segment is
// unobservable; the kernel links stay in place with their evidence, and the
// bundle still carries its content classes.
func TestAdapterUnavailable__MarksOnlyItsSegmentUnobservable(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	before, err := richDiagnosticService(now, true).Chain(context.Background(), "default", "shop")
	if err != nil {
		t.Fatalf("assemble the chain with the adapter: %v", err)
	}
	if !segmentByKind(t, before, "Widget").Observable {
		t.Fatal("the extension segment is unobservable while the adapter is active")
	}

	service := richDiagnosticService(now, false)
	after, err := service.Chain(context.Background(), "default", "shop")
	if err != nil {
		t.Fatalf("assemble the chain without the adapter: %v", err)
	}
	beforeKernel := linksOf(before, kernelKinds)
	afterKernel := linksOf(after, kernelKinds)
	if len(beforeKernel) != len(afterKernel) {
		t.Fatalf("kernel links = %v without the adapter, want %v", afterKernel, beforeKernel)
	}
	for index := range beforeKernel {
		if beforeKernel[index] != afterKernel[index] {
			t.Fatalf("kernel links = %v without the adapter, want %v", afterKernel, beforeKernel)
		}
	}

	for _, segment := range after.Segments {
		switch segment.Object.Kind {
		case "Widget":
			if segment.Observable || segment.Reason == "" || len(segment.Evidence) != 0 {
				t.Fatalf("extension segment = %+v, want unobservable with a reason and no evidence", segment)
			}
		case "SystemComponent":
			t.Fatalf("a component segment remains without its adapter: %v", segment.Object)
		default:
			if !segment.Observable || len(segment.Evidence) == 0 {
				t.Fatalf("segment %s stopped being observable: %s", segment.Link, segment.Reason)
			}
		}
	}

	bundle, err := service.Bundle(context.Background(), "default", "shop")
	if err != nil {
		t.Fatalf("assemble the bundle without the adapter: %v", err)
	}
	if len(bundle.ConditionSnapshot) == 0 {
		t.Fatal("the bundle carries no condition snapshot")
	}
	if !bundle.RecentEvents.Available || len(bundle.RecentEvents.Events) == 0 {
		t.Fatalf("the bundle carries no recent events: %+v", bundle.RecentEvents)
	}
	if !bundle.RenderDiff.Available {
		t.Fatalf("the bundle carries no render diff: %s", bundle.RenderDiff.Reason)
	}
	if len(bundle.Capabilities) == 0 || len(bundle.VersionMatrix.KernelAPIVersions) == 0 || len(bundle.VersionMatrix.Nodes) == 0 {
		t.Fatalf("the bundle's capability or version class is empty: %+v", bundle)
	}
	if len(bundle.Evidence.Segments) != len(after.Segments) {
		t.Fatalf("bundle chain segments = %d, want %d", len(bundle.Evidence.Segments), len(after.Segments))
	}
}

// TestBundle__CarriesContentClassesWithoutCredentialsOrLogs pins DIAG-TC-89:
// the exported bundle carries the five content classes, the event window and
// order hold, a rendered Secret is omitted, drift is reported by path only,
// and neither a credential value nor a log line reaches the export.
func TestBundle__CarriesContentClassesWithoutCredentialsOrLogs(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	service := richDiagnosticService(now, true)
	bundle, err := service.Bundle(context.Background(), "default", "shop")
	if err != nil {
		t.Fatalf("assemble the diagnostic bundle: %v", err)
	}

	if len(bundle.ConditionSnapshot) == 0 {
		t.Fatal("the condition snapshot is empty")
	}
	if bundle.Evidence.Application.Kind != "Application" || bundle.Evidence.Application.Name != "shop" {
		t.Fatalf("bundle application = %v", bundle.Evidence.Application)
	}
	if !bundle.RecentEvents.Available {
		t.Fatalf("the recent events are unreadable: %s", bundle.RecentEvents.Reason)
	}
	if bundle.RecentEvents.Window != "1h0m0s" {
		t.Fatalf("event window = %q, want one hour", bundle.RecentEvents.Window)
	}
	names := make([]string, 0, len(bundle.RecentEvents.Events))
	for _, event := range bundle.RecentEvents.Events {
		names = append(names, event.Name)
	}
	wantEvents := []string{"shop-node-not-ready", "shop-backend-unavailable"}
	if len(names) != len(wantEvents) {
		t.Fatalf("events = %v, want %v", names, wantEvents)
	}
	for index, name := range wantEvents {
		if names[index] != name {
			t.Fatalf("events = %v, want %v newest first", names, wantEvents)
		}
	}
	for _, name := range names {
		if name == "shop-old-warning" {
			t.Fatalf("an event outside the window was exported: %v", names)
		}
	}

	if !bundle.RenderDiff.Available {
		t.Fatalf("the render diff is unavailable: %s", bundle.RenderDiff.Reason)
	}
	var configMap *RenderDifference
	var secret *RenderDifference
	for index := range bundle.RenderDiff.Entries {
		entry := &bundle.RenderDiff.Entries[index]
		switch entry.Object.Kind {
		case "ConfigMap":
			configMap = entry
		case "Secret":
			secret = entry
		}
	}
	if configMap == nil || configMap.Difference != DifferenceDrifted {
		t.Fatalf("the ConfigMap entry = %+v, want a drifted entry", configMap)
	}
	if len(configMap.Fields) != 1 || configMap.Fields[0] != "data.adminPassword" {
		t.Fatalf("ConfigMap drift fields = %v, want exactly the drifted path", configMap.Fields)
	}
	if secret == nil || secret.Difference != DifferenceOmitted || secret.Reason == "" || len(secret.Fields) != 0 {
		t.Fatalf("the Secret entry = %+v, want an omitted entry with a reason and no fields", secret)
	}

	wantCapabilities := []Capability{
		{Name: "archive", Version: "1", Source: KernelSource},
		{Name: "widgets", Version: "2", Source: "widget-runtime"},
	}
	if len(bundle.Capabilities) != len(wantCapabilities) {
		t.Fatalf("capabilities = %+v, want %+v", bundle.Capabilities, wantCapabilities)
	}
	for index, want := range wantCapabilities {
		if bundle.Capabilities[index] != want {
			t.Fatalf("capabilities = %+v, want %+v", bundle.Capabilities, wantCapabilities)
		}
	}
	matrix := bundle.VersionMatrix
	if len(matrix.KernelAPIVersions) != len(abi.Versions) || matrix.StorageVersion != abi.StorageVersion {
		t.Fatalf("version matrix = %+v", matrix)
	}
	if len(matrix.Nodes) != 1 || matrix.Nodes[0].Node != "node-a" || matrix.Nodes[0].KubeletVersion != "v1.32.0" {
		t.Fatalf("node versions = %+v", matrix.Nodes)
	}
	if len(matrix.Extensions) != 2 || matrix.Extensions[0].Identifier != "aaa-first" {
		t.Fatalf("extensions = %+v, want the installed components sorted", matrix.Extensions)
	}
	if bundle.Degradation == nil || !bundle.Degradation.IsDegraded || bundle.Degradation.P95Bytes != 4096 ||
		bundle.Degradation.ThresholdBytes != 2048 || bundle.Degradation.Reason == "" {
		t.Fatalf("degradation record = %+v", bundle.Degradation)
	}

	encoded, err := bundle.Encode()
	if err != nil {
		t.Fatalf("encode the bundle: %v", err)
	}
	document := map[string]any{}
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode the encoded bundle: %v", err)
	}
	for _, key := range []string{"application", "exportedAt", "evidence", "conditionSnapshot", "recentEvents", "renderDiff", "capabilities", "versionMatrix"} {
		if _, found := document[key]; !found {
			t.Fatalf("the bundle carries no %q", key)
		}
	}
	for _, forbidden := range []string{"logs", "log"} {
		if _, found := document[forbidden]; found {
			t.Fatalf("the bundle carries %q; logs never enter the bundle", forbidden)
		}
	}
	text := string(encoded)
	for _, secretValue := range []string{diagnosticCredential, liveCredential} {
		if strings.Contains(text, secretValue) {
			t.Fatalf("the bundle carries the credential value %q", secretValue)
		}
	}
}

// linksOf returns the links of the segments a kind filter selects, in order.
func linksOf(chain Chain, kinds map[string]bool) []Link {
	links := make([]Link, 0, len(chain.Segments))
	for _, segment := range chain.Segments {
		if kinds[segment.Object.Kind] {
			links = append(links, segment.Link)
		}
	}
	return links
}

// mustObject converts one typed kernel object into the stored form.
func mustObject(object any) *unstructured.Unstructured {
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(object)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: document}
}
