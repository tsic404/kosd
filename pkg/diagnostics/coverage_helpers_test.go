package diagnostics

import (
	"context"
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
)

// Traceability: C-13 (DIAG-TC-12) — the cluster source stamps every read with
// one observation time and reads both namespaced and cluster-scoped classes.
func TestClusterSource__ReadsNamespacedAndClusterScopedTargets(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0).UTC()
	configMap := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "settings", "namespace": "apps"},
	}}
	node := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{"name": "node-a"},
	}}
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
		{Version: "v1", Resource: "nodes"}:      "NodeList",
	}, configMap, node)
	source := ClusterSource{Dynamic: fake, Now: func() time.Time { return clock }}

	observed, err := source.Get(context.Background(), Target{
		Version: "v1", Kind: "ConfigMap", Resource: "configmaps", Namespace: "apps", Name: "settings",
	})
	if err != nil {
		t.Fatalf("get the ConfigMap: %v", err)
	}
	if observed.Ref.Name != "settings" || observed.Ref.Namespace != "apps" || observed.Ref.Kind != "ConfigMap" {
		t.Fatalf("observed ref = %+v", observed.Ref)
	}
	if !observed.ObservedAt.Equal(clock) {
		t.Fatalf("observed at %s, want the injected clock %s", observed.ObservedAt, clock)
	}

	clusterScoped, err := source.Get(context.Background(), Target{
		Version: "v1", Kind: "Node", Resource: "nodes", Name: "node-a",
	})
	if err != nil {
		t.Fatalf("get the Node: %v", err)
	}
	if clusterScoped.Ref.Namespace != "" || clusterScoped.Ref.Kind != "Node" {
		t.Fatalf("cluster-scoped ref = %+v", clusterScoped.Ref)
	}

	listed, err := source.List(context.Background(), Target{
		Version: "v1", Kind: "ConfigMap", Resource: "configmaps", Namespace: "apps",
	})
	if err != nil {
		t.Fatalf("list the ConfigMaps: %v", err)
	}
	if len(listed) != 1 || listed[0].Ref.Name != "settings" {
		t.Fatalf("listed = %+v", listed)
	}
	if !listed[0].ObservedAt.Equal(clock) {
		t.Fatalf("listed observed at %s", listed[0].ObservedAt)
	}

	missing, err := source.Get(context.Background(), Target{
		Version: "v1", Kind: "ConfigMap", Resource: "configmaps", Namespace: "apps", Name: "absent",
	})
	if err == nil || !apierrors.IsNotFound(err) {
		t.Fatalf("a missing object reported %+v / %v", missing, err)
	}

	fake.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list failed")
	})
	if _, err := source.List(context.Background(), Target{Version: "v1", Kind: "ConfigMap", Resource: "configmaps", Namespace: "apps"}); err == nil {
		t.Fatal("a list failure was reported as an empty set")
	}
}

// Traceability: C-13 — a source without a clock reads the wall clock.
func TestClusterSource__DefaultClockIsTheWallClock(t *testing.T) {
	source := ClusterSource{}
	before := time.Now()
	stamp := source.now()
	if stamp.Before(before) || stamp.After(time.Now()) {
		t.Fatalf("default clock read %s, outside the call window", stamp)
	}
}

// Traceability: C-43 — every endpoint shape maps to its route class, and an
// unknown shape owns no downstream object.
func TestRouteClass__MapsEveryEndpointShapeAndRefusesAnUnknownKind(t *testing.T) {
	cases := []struct {
		kind    v1beta1.EndpointKind
		want    string
		expects bool
	}{
		{v1beta1.EndpointKindHTTPHost, "Ingress", true},
		{v1beta1.EndpointKindHTTPPath, "Ingress", true},
		{v1beta1.EndpointKindTCP, "Service", true},
		{v1beta1.EndpointKindUDP, "Service", true},
		{v1beta1.EndpointKindMDNS, "", false},
		{v1beta1.EndpointKind("unknown"), "", false},
	}
	for _, test := range cases {
		route, expects := routeClass(test.kind)
		if expects != test.expects || route.kind != test.want {
			t.Fatalf("routeClass(%q) = %+v/%t, want kind %q expects %t", test.kind, route, expects, test.want, test.expects)
		}
	}
}

// Traceability: C-43 — a Service route names itself as the backend, an Ingress
// route names its declared backends, and any other object names none.
func TestBackendsOf__ReadsServiceIngressAndOtherRoutes(t *testing.T) {
	service := Observed{Ref: ObjectRef{Version: "v1", Kind: "Service", Namespace: "apps", Name: "api"}}
	refs := backendsOf(service)
	if len(refs) != 1 || refs[0] != (backendRef{Kind: "Service", Name: "api", Namespace: "apps"}) {
		t.Fatalf("service backends = %+v", refs)
	}

	ingress := Observed{
		Ref: ObjectRef{Group: "networking.k8s.io", Version: "v1", Kind: "Ingress", Namespace: "apps", Name: "entry"},
		Object: &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
			"defaultBackend": map[string]any{"service": map[string]any{"name": "api"}},
		}}},
	}
	if refs := backendsOf(ingress); len(refs) != 1 || refs[0].Name != "api" {
		t.Fatalf("ingress backends = %+v", refs)
	}

	other := Observed{Ref: ObjectRef{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "settings"}}
	if refs := backendsOf(other); len(refs) != 0 {
		t.Fatalf("a non-route object named backends: %+v", refs)
	}
}

// Traceability: C-43 — an Ingress backend is incomplete without a name, and a
// malformed rules shape is skipped instead of failing the whole read.
func TestIngressBackends__SkipIncompleteAndMalformedEntries(t *testing.T) {
	route := Observed{
		Ref: ObjectRef{Group: "networking.k8s.io", Version: "v1", Kind: "Ingress", Namespace: "apps", Name: "entry"},
		Object: &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
			"defaultBackend": map[string]any{"service": map[string]any{"port": map[string]any{"number": int64(80)}}},
			"rules":          "not-a-list",
		}}},
	}
	if refs := backendsOf(route); len(refs) != 0 {
		t.Fatalf("an incomplete default backend named %+v", refs)
	}

	if ref, ok := backendOf(map[string]any{"service": map[string]any{}}, "apps"); ok {
		t.Fatalf("an unnamed service backend was accepted: %+v", ref)
	}
	if ref, ok := backendOf(map[string]any{"resource": map[string]any{"kind": "ConfigMap"}}, "apps"); ok {
		t.Fatalf("a resource backend without a name was accepted: %+v", ref)
	}
	if ref, ok := backendOf(map[string]any{}, "apps"); ok {
		t.Fatalf("an empty backend document was accepted: %+v", ref)
	}
}

// Traceability: C-43 — a backend port reads the number form, the name form and
// rejects a non-map.
func TestBackendPort__ReadsTheNumberAndNameForms(t *testing.T) {
	cases := []struct {
		value any
		want  string
	}{
		{map[string]any{"number": int64(8080)}, "8080"},
		{map[string]any{"name": "http"}, "http"},
		{map[string]any{}, ""},
		{"8080", ""},
	}
	for _, test := range cases {
		if got := backendPort(test.value); got != test.want {
			t.Fatalf("backendPort(%v) = %q, want %q", test.value, got, test.want)
		}
	}
}

// Traceability: C-26 — the read target of a kernel class follows the served
// version, a native class follows the table, and an unknown class has no target.
func TestTargetOf__ResolvesKernelNativeAndUnknownClasses(t *testing.T) {
	kernel, ok := targetOf(v1beta1.ObjectRef{Group: api.Group, Kind: "Application", Namespace: "default", Name: "shop"})
	if !ok || kernel.Version != v1beta1.GroupVersion.Version || kernel.Resource == "" {
		t.Fatalf("kernel target = %+v/%t", kernel, ok)
	}
	native, ok := targetOf(v1beta1.ObjectRef{Group: "apps", Kind: "Deployment", Namespace: "default", Name: "shop"})
	if !ok || native.Resource != "deployments" || native.Version != "v1" {
		t.Fatalf("native target = %+v/%t", native, ok)
	}
	if _, ok := targetOf(v1beta1.ObjectRef{Group: api.Group, Kind: "NotAKind"}); ok {
		t.Fatal("an unserved kernel kind resolved a target")
	}
	if _, ok := targetOf(v1beta1.ObjectRef{Group: "apps", Kind: "NotAKind"}); ok {
		t.Fatal("an unknown native class resolved a target")
	}
}

// Traceability: C-26 — the evidence source names the class group and version,
// falling back to "core" and omitting an empty version.
func TestSourceName__NamesTheReadSource(t *testing.T) {
	cases := []struct {
		ref  ObjectRef
		want string
	}{
		{ObjectRef{Version: "v1", Kind: "Pod"}, "core/v1 Pod"},
		{ObjectRef{Kind: "Node"}, "core Node"},
		{ObjectRef{Group: "apps", Version: "v1", Kind: "Deployment"}, "apps/v1 Deployment"},
	}
	for _, test := range cases {
		if got := sourceName(test.ref); got != test.want {
			t.Fatalf("sourceName(%+v) = %q, want %q", test.ref, got, test.want)
		}
	}
}

// Traceability: C-26 — the reconciled condition is read by type; a malformed
// status or a missing condition reads as empty.
func TestReconciledStatus__ReadsTheNamedConditionOnly(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{
		"conditions": []any{
			"not-a-condition",
			map[string]any{"type": "Other", "status": "True"},
			map[string]any{"type": api.ConditionReconciled, "status": "False", "reason": "Blocked", "message": "waiting"},
		},
	}}}
	status, reason, message := reconciledStatus(object)
	if status != "False" || reason != "Blocked" || message != "waiting" {
		t.Fatalf("reconciled = %q/%q/%q", status, reason, message)
	}
	status, reason, message = reconciledStatus(&unstructured.Unstructured{Object: map[string]any{}})
	if status != "" || reason != "" || message != "" {
		t.Fatalf("an object without conditions reported %q/%q/%q", status, reason, message)
	}
}

// Traceability: C-26 — the raw state carries phase, health and every condition
// with its reason and message; a malformed condition is skipped.
func TestStateOf__RendersPhaseHealthAndConditions(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{
		"phase":  "Running",
		"health": map[string]any{"state": "Healthy"},
		"conditions": []any{
			"not-a-condition",
			map[string]any{"type": "Ready", "status": "True", "reason": "AllReady", "message": "all pods ready"},
		},
	}}}
	phase, health, raw := stateOf(object)
	if phase != "Running" || health != "Healthy" {
		t.Fatalf("state = %q/%q", phase, health)
	}
	if want := "phase=Running health=Healthy conditions[Ready=True(AllReady) all pods ready]"; raw != want {
		t.Fatalf("raw = %q, want %q", raw, want)
	}
	if _, _, raw := stateOf(&unstructured.Unstructured{Object: map[string]any{}}); raw != "phase=- health=-" {
		t.Fatalf("empty raw = %q", raw)
	}
}

// Traceability: C-26 — a workload without replicas reports its conditions, and
// one with replicas reports the counts.
func TestWorkloadState__RendersReplicaFactsWhenPresent(t *testing.T) {
	withReplicas := &unstructured.Unstructured{Object: map[string]any{
		"spec":   map[string]any{"replicas": int64(2)},
		"status": map[string]any{"readyReplicas": int64(1)},
	}}
	if got := workloadState(withReplicas); got != "replicas=2 readyReplicas=1" {
		t.Fatalf("replica state = %q", got)
	}
	withoutReplicas := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{"phase": "Pending"},
	}}
	if got := workloadState(withoutReplicas); got != "phase=Pending health=-" {
		t.Fatalf("condition state = %q", got)
	}
	if desired, ready, has := replicaFacts(&unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"replicas": "two"},
	}}); has || desired != 0 || ready != 0 {
		t.Fatalf("a non-integer replica count reported %d/%d/%t", desired, ready, has)
	}
}

// Traceability: C-26 — a Pod's Ready condition must be True, and a node without
// one names the missing condition.
func TestPodReadyAndNodeReady__ReadTheReadyCondition(t *testing.T) {
	readyPod := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{
		"conditions": []any{"malformed", map[string]any{"type": "Ready", "status": "True"}},
	}}}
	if !podReady(readyPod) {
		t.Fatal("a Ready=True pod read unready")
	}
	unreadyPod := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{
		"conditions": []any{map[string]any{"type": "Ready", "status": "False"}},
	}}}
	if podReady(unreadyPod) {
		t.Fatal("a Ready=False pod read ready")
	}
	if podReady(&unstructured.Unstructured{Object: map[string]any{}}) {
		t.Fatal("a pod without conditions read ready")
	}

	ready, reason, message := nodeReady(&unstructured.Unstructured{Object: map[string]any{"status": map[string]any{
		"conditions": []any{"malformed", map[string]any{"type": "Ready", "status": "False", "reason": "NodeNotReady", "message": "kubelet down"}},
	}}})
	if ready || reason != "NodeNotReady" || message != "kubelet down" {
		t.Fatalf("node ready = %t/%q/%q", ready, reason, message)
	}
	ready, reason, message = nodeReady(&unstructured.Unstructured{Object: map[string]any{}})
	if ready || reason != "ReadyConditionMissing" || message == "" {
		t.Fatalf("missing node condition = %t/%q/%q", ready, reason, message)
	}
}

// Traceability: C-32 — the deployment namespace prefers the application's
// declared namespace and falls back to the object's namespace.
func TestDeploymentNamespace__PrefersTheDeclaredNamespace(t *testing.T) {
	assembly := &assembly{
		ref:         ObjectRef{Namespace: "default"},
		application: &v1beta1.Application{Spec: v1beta1.ApplicationSpec{Namespace: "apps"}},
	}
	if got := assembly.deploymentNamespace(); got != "apps" {
		t.Fatalf("declared namespace = %q", got)
	}
	assembly.application.Spec.Namespace = "  "
	if got := assembly.deploymentNamespace(); got != "default" {
		t.Fatalf("fallback namespace = %q", got)
	}
}

// Traceability: C-26 — an adapter without a declared segment or source reports
// the extension segment and its own identifier.
func TestAdapterLinkAndSource__DefaultToTheExtensionSegment(t *testing.T) {
	adapter := Adapter{ID: "widget-diagnostics"}
	if got := adapter.link(); got != LinkExtension {
		t.Fatalf("default link = %q", got)
	}
	if got := adapter.source(); got != "diagnostic adapter widget-diagnostics" {
		t.Fatalf("default source = %q", got)
	}
}

// Traceability: C-26 — a component is found by identifier and an unknown one
// reports a zero value.
func TestEnvironmentComponent__FindsTheIdentifier(t *testing.T) {
	environment := Environment{Components: []Component{{Identifier: "widget-runtime", Name: "widget"}}}
	component, found := environment.component("widget-runtime")
	if !found || component.Name != "widget" {
		t.Fatalf("component = %+v/%t", component, found)
	}
	if _, found := environment.component("absent"); found {
		t.Fatal("an absent component was found")
	}
}

// Traceability: C-26 — a selector matches only when every pair is present.
func TestMatchesSelector__RequiresEveryPair(t *testing.T) {
	labels := map[string]string{"app": "shop", "tier": "web"}
	if !matchesSelector(labels, map[string]string{"app": "shop"}) {
		t.Fatal("a matching pair did not match")
	}
	if matchesSelector(labels, map[string]string{"app": "shop", "tier": "db"}) {
		t.Fatal("a mismatched pair matched")
	}
	if matchesSelector(labels, map[string]string{"missing": "x"}) {
		t.Fatal("an absent label matched")
	}
}

// Traceability: C-26 — one observed object is remembered once even when several
// segments read it.
func TestRemember__RecordsEachObjectOnce(t *testing.T) {
	assembly := &assembly{observedIndex: map[ObjectRef]bool{}}
	observed := Observed{Ref: ObjectRef{Kind: "Service", Namespace: "apps", Name: "api"}}
	assembly.remember(observed)
	assembly.remember(observed)
	if len(assembly.observed) != 1 {
		t.Fatalf("remembered %d observations", len(assembly.observed))
	}
}

// Traceability: C-14 — differingFields reports every rendered path that drifted
// and no path whose value agrees.
func TestDifferingFields__ReportsDriftAndNothingElse(t *testing.T) {
	desired := map[string]any{"spec": map[string]any{"replicas": int64(2)}}
	live := map[string]any{"spec": map[string]any{"replicas": int64(2)}}
	if fields := differingFields(desired, live); len(fields) != 0 {
		t.Fatalf("equal objects differ on %v", fields)
	}
	live["spec"].(map[string]any)["replicas"] = int64(3)
	if fields := differingFields(desired, live); len(fields) != 1 || fields[0] != "spec.replicas" {
		t.Fatalf("drift fields = %v", fields)
	}
}

// Traceability: C-14 — only paths an apply manager owns are residual drift;
// defaulted live fields and the kernel's own attribution are not.
func TestResidualFields__IgnoresUnmanagedDefaultsAndAttribution(t *testing.T) {
	live := map[string]string{
		"spec.defaulted":                   "true",
		"spec.template.metadata.labels.x":  "1",
		"metadata.ownerReferences[0].name": "owner",
	}
	desired := map[string]string{}

	if got := residualFields(live, desired, map[string]bool{}); len(got) != 0 {
		t.Fatalf("residuals = %v, want none without an owned path", got)
	}

	owned := map[string]bool{"spec.template": true, "spec.defaulted": true}
	residuals := residualFields(live, desired, owned)
	found := map[string]bool{}
	for _, path := range residuals {
		found[path] = true
	}
	if !found["spec.defaulted"] || !found["spec.template.metadata.labels.x"] {
		t.Fatalf("owned residuals = %v", residuals)
	}
	if found["metadata.ownerReferences[0].name"] {
		t.Fatalf("attribution was reported as drift: %v", residuals)
	}

	keys := markers.Keys()
	if len(keys) == 0 {
		t.Skip("the marker catalogue is empty")
	}
	attributed := map[string]string{"metadata.labels." + keys[0]: "x"}
	if got := residualFields(attributed, desired, map[string]bool{}); len(got) != 0 {
		t.Fatalf("an attribution label was residual drift: %v", got)
	}
}

// Traceability: C-14 — an owned path covers a child path through one of its
// separators.
func TestHasOwnedAncestor__MatchesAParentPath(t *testing.T) {
	owned := map[string]bool{"spec.template": true, "metadata": true}
	if !hasOwnedAncestor(owned, "spec.template.spec.containers[0]") {
		t.Fatal("an owned ancestor was not found")
	}
	if hasOwnedAncestor(owned, "spec.replicas") {
		t.Fatal("an unrelated path matched an owned ancestor")
	}
	if hasOwnedAncestor(owned, "metadata") {
		t.Fatal("the path itself matched as its own ancestor")
	}
}

// Traceability: C-14 — appliedPaths ignores managers that did not apply and
// malformed field trees.
func TestAppliedPaths__SkipsNonApplyManagersAndMalformedTrees(t *testing.T) {
	live := map[string]any{
		"metadata": map[string]any{
			"managedFields": []any{
				"malformed",
				map[string]any{"operation": "Update", "fieldsV1": map[string]any{"f:spec": map[string]any{}}},
				map[string]any{"operation": "Apply", "fieldsV1": "malformed"},
				map[string]any{"operation": "Apply"},
			},
		},
		"spec": map[string]any{"replicas": int64(2)},
	}
	if paths := appliedPaths(live); len(paths) != 0 {
		t.Fatalf("paths = %v, want none", paths)
	}
	if paths := appliedPaths(map[string]any{"metadata": "not-a-map"}); len(paths) != 0 {
		t.Fatalf("a malformed metadata reported %v", paths)
	}
}

// Traceability: C-14 — a fieldsV1 list index resolves against the live list and
// an unresolved key contributes no path.
func TestExpandManaged__ResolvesListIndicesAndSkipsUnknownKeys(t *testing.T) {
	live := map[string]any{"items": []any{map[string]any{"value": "x"}}}
	tree := map[string]any{
		"f:items": map[string]any{
			"i:0": map[string]any{"f:value": map[string]any{}},
			"i:9": map[string]any{"f:value": map[string]any{}},
			"x:1": map[string]any{"f:value": map[string]any{}},
		},
	}
	paths := map[string]bool{}
	expandManaged(tree, "", live, paths)
	if !paths["items[0].value"] {
		t.Fatalf("paths = %v, want items[0].value", paths)
	}
	if paths["items[9].value"] {
		t.Fatalf("an out-of-range index resolved: %v", paths)
	}
	if index, element := indexedElement("0", live["items"]); index != 0 || element == nil {
		t.Fatalf("a valid index resolved %d/%v", index, element)
	}
	if index, element := indexedElement("bad", live["items"]); index != 0 || element != nil {
		t.Fatalf("a malformed index resolved %d/%v", index, element)
	}
	if index, element := indexedElement("0", "not-a-list"); index != 0 || element != nil {
		t.Fatalf("a non-list resolved %d/%v", index, element)
	}
	if index, element := indexedElement("9", live["items"]); index != 0 || element != nil {
		t.Fatalf("an out-of-range index resolved %d/%v", index, element)
	}
}

// Traceability: C-14 — an associative key that names no live element resolves
// no index.
func TestAssociativeIndex__RejectsInvalidKeysAndUnmatchedElements(t *testing.T) {
	items := []any{"malformed", map[string]any{"name": "app", "value": "x"}}
	if index, _ := associativeIndex(`{"name":"app"}`, "not-a-list"); index != -1 {
		t.Fatalf("a non-list resolved index %d", index)
	}
	if index, _ := associativeIndex("not-json", items); index != -1 {
		t.Fatalf("invalid JSON resolved index %d", index)
	}
	if index, _ := associativeIndex(`{"name":"absent"}`, items); index != -1 {
		t.Fatalf("an unmatched key resolved index %d", index)
	}
	if index, element := associativeIndex(`{"name":"app"}`, items); index != 1 || element == nil {
		t.Fatalf("a matching key resolved %d/%v", index, element)
	}
}

// Traceability: C-14 — field comparison rejects a missing key, a different
// value and a value that cannot be encoded.
func TestFieldsMatch__ComparesEncodedValues(t *testing.T) {
	element := map[string]any{"name": "app", "value": "x"}
	if !fieldsMatch(element, map[string]any{"name": "app"}) {
		t.Fatal("a matching field did not match")
	}
	if fieldsMatch(element, map[string]any{"name": "other"}) {
		t.Fatal("a different value matched")
	}
	if fieldsMatch(element, map[string]any{"absent": "x"}) {
		t.Fatal("a missing key matched")
	}
	if fieldsMatch(map[string]any{"value": func() {}}, map[string]any{"value": func() {}}) {
		t.Fatal("an unencodable value matched")
	}
}

// Traceability: C-14 — collectLeaves stops at the status and managedFields
// subtrees, encodes empty containers, and never fails on an unencodable leaf.
func TestCollectLeaves__EncodesEmptyContainersAndStopsAtStatus(t *testing.T) {
	leaves := map[string]string{}
	collectLeaves(map[string]any{
		"status":   map[string]any{"phase": "Running"},
		"spec":     map[string]any{"empty": map[string]any{}, "list": []any{}},
		"bad":      func() {},
		"nested":   map[string]any{"value": int64(1)},
		"metadata": map[string]any{"managedFields": []any{map[string]any{"manager": "x"}}},
	}, "", leaves)
	if leaves["status"] != "" || leaves["metadata.managedFields"] != "" {
		t.Fatalf("a skipped subtree was collected: %v", leaves)
	}
	if leaves["spec.empty"] != "{}" || leaves["spec.list"] != "[]" {
		t.Fatalf("empty containers = %q/%q", leaves["spec.empty"], leaves["spec.list"])
	}
	if leaves["nested.value"] != "1" {
		t.Fatalf("nested leaf = %q", leaves["nested.value"])
	}
	if _, present := leaves["bad"]; !present {
		t.Fatalf("an unencodable leaf was dropped: %v", leaves)
	}
}

// Traceability: C-14 — the capability and component catalogues render as empty
// lists when nothing is registered.
func TestSortedCatalogues__ReturnEmptyForNilInput(t *testing.T) {
	if got := sortedCapabilities(nil); got == nil || len(got) != 0 {
		t.Fatalf("capabilities = %#v", got)
	}
	if got := sortedComponents(nil); got == nil || len(got) != 0 {
		t.Fatalf("components = %#v", got)
	}
}

// Traceability: C-64 — an omitted event window reads one hour.
func TestEventWindow__DefaultsToOneHour(t *testing.T) {
	if got := (&Service{}).eventWindow(); got != time.Hour {
		t.Fatalf("default window = %s", got)
	}
	if got := (&Service{EventWindow: 10 * time.Minute}).eventWindow(); got != 10*time.Minute {
		t.Fatalf("configured window = %s", got)
	}
}

// Traceability: C-64 — event timestamps accept the layouts Kubernetes writes,
// and an unreadable one is zero.
func TestParseTime__ReadsEveryLayout(t *testing.T) {
	second := time.Unix(1_700_000_000, 0).UTC()
	stamp := second.Add(123456789 * time.Nanosecond)
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.000000Z07:00"} {
		got := parseTime(stamp.Format(layout))
		if got.Before(second) || got.After(stamp) {
			t.Fatalf("layout %q parsed %s, outside the encoded second", layout, got)
		}
	}
	if got := parseTime("not-a-time"); !got.IsZero() {
		t.Fatalf("an invalid stamp parsed %s", got)
	}
}

// Traceability: C-64 — object keys keep a cluster-scoped object addressable
// without a namespace.
func TestEventSubject__KeepsClusterScopedIdentity(t *testing.T) {
	if got := eventSubject(ObjectRef{Kind: "Node", Name: "node-a"}); got != "Node//node-a" {
		t.Fatalf("cluster-scoped key = %q", got)
	}
	if got := eventSubject(ObjectRef{Kind: "Pod", Namespace: "apps", Name: "shop"}); got != "Pod/apps/shop" {
		t.Fatalf("namespaced key = %q", got)
	}
}

// Traceability: C-32 — the submitted config is an object; absent raw config
// reads as nil and malformed JSON is an error.
func TestApplicationConfig__ReadsAnObjectOrReportsMalformedJSON(t *testing.T) {
	application := &v1beta1.Application{}
	if config, err := applicationConfig(application); err != nil || config != nil {
		t.Fatalf("absent config = %v/%v", config, err)
	}
	application.Spec.Config.Raw = []byte("not-json")
	if _, err := applicationConfig(application); err == nil {
		t.Fatal("malformed config was accepted")
	}
	application.Spec.Config.Raw = []byte(`{"mode":"debug"}`)
	config, err := applicationConfig(application)
	if err != nil || config["mode"] != "debug" {
		t.Fatalf("valid config = %v/%v", config, err)
	}
}

// Traceability: C-26 — a condition list skips entries that are not objects and
// reads the generation and transition time when present.
func TestConditionsOf__SkipsMalformedEntries(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{
		"conditions": []any{
			"malformed",
			map[string]any{
				"type": "Ready", "status": "True", "reason": "AllReady", "message": "ok",
				"observedGeneration": int64(4), "lastTransitionTime": "2026-10-31T03:00:00Z",
			},
		},
	}}}
	conditions := conditionsOf(object)
	if len(conditions) != 1 || conditions[0].Type != "Ready" || conditions[0].ObservedGeneration != 4 {
		t.Fatalf("conditions = %+v", conditions)
	}
	if !conditions[0].LastTransitionTime.Equal(time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC)) {
		t.Fatalf("transition time = %s", conditions[0].LastTransitionTime)
	}
	if got := conditionsOf(&unstructured.Unstructured{Object: map[string]any{}}); got == nil || len(got) != 0 {
		t.Fatalf("absent conditions = %#v", got)
	}
}

// Traceability: C-64 — an event without an involved object or with an unnamed
// one is not decodable; a named one reads its count and fields.
func TestDecodeEvent__ReadsTheInvolvedObjectAndFields(t *testing.T) {
	if _, ok := decodeEvent(Observed{Object: &unstructured.Unstructured{Object: map[string]any{}}}); ok {
		t.Fatal("an event without an involved object decoded")
	}
	unnamed := &unstructured.Unstructured{Object: map[string]any{
		"involvedObject": map[string]any{"kind": "Pod"},
	}}
	if _, ok := decodeEvent(Observed{Object: unnamed}); ok {
		t.Fatal("an event without an object name decoded")
	}
	observed := Observed{Object: &unstructured.Unstructured{Object: map[string]any{
		"metadata":       map[string]any{"name": "evt", "namespace": "apps"},
		"involvedObject": map[string]any{"kind": "Pod", "namespace": "apps", "name": "shop-0"},
		"type":           "Warning",
		"reason":         "Unhealthy",
		"message":        "probe failed",
		"count":          int64(3),
		"firstTimestamp": "2026-10-31T02:00:00Z",
		"lastTimestamp":  "2026-10-31T03:00:00Z",
	}}}
	event, ok := decodeEvent(observed)
	if !ok || event.Name != "evt" || event.Involved.Name != "shop-0" || event.Count != 3 {
		t.Fatalf("event = %+v/%t", event, ok)
	}
	if event.Reason != "Unhealthy" || event.Message != "probe failed" || event.Type != "Warning" {
		t.Fatalf("event fields = %+v", event)
	}
}

// Traceability: C-64 — an event with only eventTime dates both ends from it; an
// event with no timestamp falls back to its creation time.
func TestDecodeEvent__FallsBackToEventTimeAndCreationTime(t *testing.T) {
	eventTimeOnly := Observed{Object: &unstructured.Unstructured{Object: map[string]any{
		"metadata":       map[string]any{"name": "evt", "namespace": "apps"},
		"involvedObject": map[string]any{"kind": "Pod", "namespace": "apps", "name": "shop-0"},
		"eventTime":      "2026-10-31T03:00:00Z",
	}}}
	event, ok := decodeEvent(eventTimeOnly)
	if !ok || event.FirstSeen.IsZero() || !event.LastSeen.Equal(event.FirstSeen) {
		t.Fatalf("eventTime fallback = %+v/%t", event, ok)
	}
	creationOnly := Observed{Object: &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name": "evt", "namespace": "apps", "creationTimestamp": "2026-10-31T01:00:00Z",
		},
		"involvedObject": map[string]any{"kind": "Pod", "namespace": "apps", "name": "shop-0"},
	}}}
	event, ok = decodeEvent(creationOnly)
	if !ok || event.FirstSeen.IsZero() || !event.LastSeen.Equal(event.FirstSeen) {
		t.Fatalf("creation fallback = %+v/%t", event, ok)
	}
	if got := eventTime(&unstructured.Unstructured{Object: map[string]any{"eventTime": int64(1)}}, "eventTime"); !got.IsZero() {
		t.Fatalf("a non-string timestamp read %s", got)
	}
}

// Traceability: C-26 — an unknown link ranks after every known one.
func TestLinkRank__OrdersKnownLinksBeforeUnknown(t *testing.T) {
	if linkRank(LinkApplication) >= linkRank(LinkNode) {
		t.Fatal("the application did not rank before the node")
	}
	if got, want := linkRank(LinkNode), linkRank(Link("unknown")); got >= want {
		t.Fatalf("node rank %d, unknown rank %d", got, want)
	}
}
