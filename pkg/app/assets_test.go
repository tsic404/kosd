package app

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/windowrouting"
	"github.com/tsic404/kosd/pkg/write"
)

type staticRoutingReader struct {
	routing windowrouting.Routing
	err     error
}

func (s staticRoutingReader) Read(context.Context) (windowrouting.Routing, error) {
	return s.routing, s.err
}

type staticClaimReader struct {
	claims windowrouting.OriginClaims
	err    error
}

func (s staticClaimReader) Read(context.Context) (windowrouting.OriginClaims, error) {
	return s.claims, s.err
}

type staticAssetObserver struct {
	observation windowrouting.AssetObservation
	present     bool
}

func (s staticAssetObserver) Latest(string, string) (windowrouting.AssetObservation, bool) {
	return s.observation, s.present
}

const splitterTemplate = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: {{ .Name }}
  template:
    metadata:
      annotations:
        kos.tsic.top/app-assets-splitter: splitter
    spec:
      containers:
        - name: app
          image: registry.example/app:1
          ports:
            - name: http
              containerPort: 8081
        - name: splitter
          image: registry.example/splitter:1
          ports:
            - name: http
              containerPort: 8080
            - name: asset-status
              containerPort: 9090
          env:
            - name: KOS_APP_ASSET_UPSTREAM
              value: package-default-should-be-replaced
`

func assetDefinition(t *testing.T, template string) *v1beta1.ApplicationDefinition {
	t.Helper()
	return definitionWithConfig(t, nil, template, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Package.Version = "1.0.0"
		spec.Package.DataFormat = "1"
	}, "web")
}

func assetApplication(t *testing.T, definition *v1beta1.ApplicationDefinition) (*v1beta1.Application, *v1beta1.AppliedState) {
	t.Helper()
	application := &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: "uid-1", Generation: 2,
			Finalizers: []string{Finalizer},
		},
		Spec: v1beta1.ApplicationSpec{
			DefinitionRef: "web",
			Namespace:     "apps",
		},
	}
	baseline := targetFor(t, application, definition, map[string]any{}).applied
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline,
	}
	return application, baseline
}

func assetStore(t *testing.T, application *v1beta1.Application, definition *v1beta1.ApplicationDefinition, baseline *v1beta1.AppliedState) *flowStore {
	t.Helper()
	store := &flowStore{}
	storeDefinition(t, store, definition)
	rawApp, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode application: %v", err)
	}
	store.objects[roundKey(write.Ref{Kind: "Application", Namespace: "default", Name: "web"})] = &unstructured.Unstructured{Object: rawApp}
	store.objects[roundKey(write.Ref{Version: "v1", Kind: "Namespace", Name: "apps"})] = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "apps"},
	}}
	rendered, err := decodeManifests(baseline.Render)
	if err != nil {
		t.Fatalf("decode baseline: %v", err)
	}
	for _, object := range rendered {
		store.objects[roundKey(referenceOf(objectRefOf(object)))] = object
	}
	return store
}

func assetRouting() windowrouting.Routing {
	return windowrouting.Routing{
		UID:             "cfg-uid-1",
		ResourceVersion: "rv-1",
		AssetUpstream:   "https://bff.internal:8443",
		AssetUpstreamCA: "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n",
	}
}

func splitterContainer(t *testing.T, object *unstructured.Unstructured) map[string]any {
	t.Helper()
	containers, found, _ := unstructured.NestedSlice(object.Object, "spec", "template", "spec", "containers")
	if !found {
		t.Fatalf("object %s carries no containers", object.GetName())
	}
	for _, raw := range containers {
		container, _ := raw.(map[string]any)
		if container["name"] == "splitter" {
			return container
		}
	}
	t.Fatalf("object %s carries no splitter container", object.GetName())
	return nil
}

func envValue(container map[string]any, name string) (string, bool) {
	env, _ := container["env"].([]any)
	for _, raw := range env {
		entry, _ := raw.(map[string]any)
		if entry["name"] == name {
			value, _ := entry["value"].(string)
			return value, true
		}
	}
	return "", false
}

func findAppliedWorkload(store *flowStore, kind string) *unstructured.Unstructured {
	for index := len(store.applies) - 1; index >= 0; index-- {
		if store.applies[index].GetKind() == kind {
			return store.applies[index]
		}
	}
	return nil
}

func TestReconcileInjectsSplitterBindingAndReportsReady(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	definition := assetDefinition(t, splitterTemplate)
	application, baseline := assetApplication(t, definition)
	store := assetStore(t, application, definition, baseline)
	observation := windowrouting.AssetObservation{
		StartedAt:     now.Add(-5 * time.Second),
		ConfigUID:     "cfg-uid-1",
		ConfigVersion: "rv-1",
		ReplicaUIDs:   []string{"pod-1"},
		Reports: map[string]windowrouting.AssetProbeResult{
			"pod-1": {Status: &windowrouting.AssetStatus{
				PodUID: "pod-1", ConfigUID: "cfg-uid-1", ConfigResourceVersion: "rv-1", Result: "ready",
			}},
		},
	}
	controller := NewController(store, Options{
		Clock:         func() time.Time { return now },
		WindowRouting: staticRoutingReader{routing: assetRouting()},
		WindowClaims:  staticClaimReader{},
		AssetObserver: staticAssetObserver{observation: observation, present: true},
	})
	result, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if result.RequeueAfter != 25*time.Second {
		t.Fatalf("requeueAfter = %v, want 25s (observation expires in 25s)", result.RequeueAfter)
	}

	deployment := findAppliedWorkload(store, "Deployment")
	if deployment == nil {
		t.Fatal("the round applied no Deployment")
	}
	splitter := splitterContainer(t, deployment)
	for name, want := range map[string]string{
		windowrouting.EnvAssetUpstream:      "https://bff.internal:8443",
		windowrouting.EnvAssetUpstreamCA:    assetRouting().AssetUpstreamCA,
		windowrouting.EnvAssetConfigUID:     "cfg-uid-1",
		windowrouting.EnvAssetConfigVersion: "rv-1",
	} {
		got, ok := envValue(splitter, name)
		if !ok || got != want {
			t.Errorf("%s = %q (ok=%v), want %q", name, got, ok, want)
		}
	}
	if _, ok := envValue(splitter, windowrouting.EnvAssetPodUID); !ok {
		t.Errorf("splitter lacks %s downward API entry", windowrouting.EnvAssetPodUID)
	}
	// The business container must not receive any splitter environment.
	containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	for _, raw := range containers {
		container, _ := raw.(map[string]any)
		if container["name"] == "app" {
			if _, ok := envValue(container, windowrouting.EnvAssetUpstream); ok {
				t.Fatal("business container received the splitter upstream environment")
			}
		}
	}
	condition, found := state.Find(store.status.Conditions, windowrouting.ConditionAppAssetsReady)
	if !found || condition.Status != metav1.ConditionTrue || condition.Reason != windowrouting.ReasonAssetUpstreamReady {
		t.Fatalf("AppAssetsReady = %+v (found=%v), want True/%s", condition, found, windowrouting.ReasonAssetUpstreamReady)
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", store.status.Phase, PhaseReady)
	}
}

func TestReconcileReportsSplitterInvalidWithoutInjectingOtherContainers(t *testing.T) {
	template := `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  replicas: 1
  template:
    metadata:
      annotations:
        kos.tsic.top/app-assets-splitter: missing-container
    spec:
      containers:
        - name: app
          image: registry.example/app:1
`
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	definition := assetDefinition(t, template)
	application, baseline := assetApplication(t, definition)
	store := assetStore(t, application, definition, baseline)
	controller := NewController(store, Options{
		Clock:         func() time.Time { return now },
		WindowRouting: staticRoutingReader{routing: assetRouting()},
		WindowClaims:  staticClaimReader{},
		AssetObserver: staticAssetObserver{},
	})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	condition, found := state.Find(store.status.Conditions, windowrouting.ConditionAppAssetsReady)
	if !found || condition.Status != metav1.ConditionFalse || condition.Reason != windowrouting.ReasonAssetSplitterInvalid {
		t.Fatalf("AppAssetsReady = %+v (found=%v), want False/%s", condition, found, windowrouting.ReasonAssetSplitterInvalid)
	}
	for _, applied := range store.applies {
		containers, _, _ := unstructured.NestedSlice(applied.Object, "spec", "template", "spec", "containers")
		for _, raw := range containers {
			container, _ := raw.(map[string]any)
			if _, ok := envValue(container, windowrouting.EnvAssetUpstream); ok {
				t.Fatalf("container %v received splitter env despite invalid assembly", container["name"])
			}
		}
	}
}

func TestReconcileReportsUpstreamInvalidAndRendersUnbound(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	definition := assetDefinition(t, splitterTemplate)
	application, baseline := assetApplication(t, definition)
	store := assetStore(t, application, definition, baseline)
	controller := NewController(store, Options{
		Clock:         func() time.Time { return now },
		WindowRouting: staticRoutingReader{err: windowrouting.ErrRoutingMissing},
		WindowClaims:  staticClaimReader{},
		AssetObserver: staticAssetObserver{},
	})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	condition, found := state.Find(store.status.Conditions, windowrouting.ConditionAppAssetsReady)
	if !found || condition.Status != metav1.ConditionFalse || condition.Reason != windowrouting.ReasonAssetUpstreamInvalid {
		t.Fatalf("AppAssetsReady = %+v (found=%v), want False/%s", condition, found, windowrouting.ReasonAssetUpstreamInvalid)
	}
	deployment := findAppliedWorkload(store, "Deployment")
	if deployment == nil {
		t.Fatal("the round applied no Deployment")
	}
	splitter := splitterContainer(t, deployment)
	if got, _ := envValue(splitter, windowrouting.EnvAssetUpstream); got != "" {
		t.Fatalf("unbound splitter upstream = %q, want empty", got)
	}
	if got, _ := envValue(splitter, windowrouting.EnvAssetConfigUID); got != "" {
		t.Fatalf("unbound splitter config UID = %q, want empty", got)
	}
}

func TestReconcilePreservesWorkloadsOnTransientRoutingReadFailure(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	definition := assetDefinition(t, splitterTemplate)
	application, baseline := assetApplication(t, definition)
	store := assetStore(t, application, definition, baseline)
	controller := NewController(store, Options{
		Clock:         func() time.Time { return now },
		WindowRouting: staticRoutingReader{err: errors.New("apiserver unavailable")},
		WindowClaims:  staticClaimReader{},
		AssetObserver: staticAssetObserver{},
	})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	condition, found := state.Find(store.status.Conditions, windowrouting.ConditionAppAssetsReady)
	if !found || condition.Status != metav1.ConditionUnknown || condition.Reason != windowrouting.ReasonAssetUpstreamUnobserved {
		t.Fatalf("AppAssetsReady = %+v (found=%v), want Unknown/%s", condition, found, windowrouting.ReasonAssetUpstreamUnobserved)
	}
	if findAppliedWorkload(store, "Deployment") != nil {
		t.Fatal("a transient routing read failure must preserve the existing workload")
	}
}

func TestReconcileReportsUnobservedWhenObservationExpires(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	definition := assetDefinition(t, splitterTemplate)
	application, baseline := assetApplication(t, definition)
	store := assetStore(t, application, definition, baseline)
	expired := windowrouting.AssetObservation{
		StartedAt:     now.Add(-windowrouting.AssetObservationTTL),
		ConfigUID:     "cfg-uid-1",
		ConfigVersion: "rv-1",
		ReplicaUIDs:   []string{"pod-1"},
		Reports: map[string]windowrouting.AssetProbeResult{
			"pod-1": {Status: &windowrouting.AssetStatus{
				PodUID: "pod-1", ConfigUID: "cfg-uid-1", ConfigResourceVersion: "rv-1", Result: "ready",
			}},
		},
	}
	controller := NewController(store, Options{
		Clock:         func() time.Time { return now },
		WindowRouting: staticRoutingReader{routing: assetRouting()},
		WindowClaims:  staticClaimReader{},
		AssetObserver: staticAssetObserver{observation: expired, present: true},
	})
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{Kind: "Application", Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	condition, found := state.Find(store.status.Conditions, windowrouting.ConditionAppAssetsReady)
	if !found || condition.Status != metav1.ConditionUnknown || condition.Reason != windowrouting.ReasonAssetUpstreamUnobserved {
		t.Fatalf("AppAssetsReady = %+v (found=%v), want Unknown/%s", condition, found, windowrouting.ReasonAssetUpstreamUnobserved)
	}
}

// TestApplicationBoundInClaimsMatchesOnlyBoundApplications covers KOSD-C-130:
// the same-origin window scope includes an application whose origin claim binds
// its UID, even when the rendered workload carries no splitter annotation.
func TestApplicationBoundInClaimsMatchesOnlyBoundApplications(t *testing.T) {
	claims := windowrouting.OriginClaims{Claims: map[string]windowrouting.OriginClaim{
		"https://site.test": {
			ComponentUID: "comp", PackageDigest: "sha256:site", AppID: "site",
			State: windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{
				EndpointUID: "endpoint-1", ApplicationUID: "uid-bound",
			},
		},
		"https://free.test": {
			ComponentUID: "comp", PackageDigest: "sha256:free", AppID: "free",
			State: windowrouting.OriginActive,
		},
	}}
	if applicationBoundInClaims(claims, "") {
		t.Fatal("an empty application UID matched")
	}
	if !applicationBoundInClaims(claims, "uid-bound") {
		t.Fatal("the bound application UID was not matched")
	}
	if applicationBoundInClaims(claims, "uid-other") {
		t.Fatal("an unbound application UID matched")
	}
}

// TestPrepareAssetWorkloadsTreatsABoundApplicationAsSameOrigin covers
// KOSD-C-130: an application the origin registry binds enters the splitter
// scope even without the annotation, so the missing annotation is reported as
// an invalid splitter assembly instead of being silently ignored.
func TestPrepareAssetWorkloadsTreatsABoundApplicationAsSameOrigin(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	definition := assetDefinition(t, `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  replicas: 1
  template:
    spec:
      containers:
        - name: app
          image: registry.example/app:1
`)
	application, baseline := assetApplication(t, definition)
	application.UID = "uid-bound"
	claims := windowrouting.OriginClaims{Claims: map[string]windowrouting.OriginClaim{
		"https://site.test": {
			ComponentUID: "comp", PackageDigest: "sha256:site", AppID: "site",
			State: windowrouting.OriginActive,
			Binding: &windowrouting.OriginBinding{
				EndpointUID: "endpoint-1", ApplicationUID: "uid-bound",
			},
		},
	}}
	controller := NewController(&flowStore{}, Options{
		Clock:         func() time.Time { return now },
		WindowRouting: staticRoutingReader{routing: assetRouting()},
		WindowClaims:  staticClaimReader{claims: claims},
		AssetObserver: staticAssetObserver{},
	})
	objects, err := convergeApplied(baseline)
	if err != nil {
		t.Fatalf("decode baseline: %v", err)
	}
	plan := controller.prepareAssetWorkloads(context.Background(), application, objects, now)
	if !plan.active {
		t.Fatal("a bound application was left outside the splitter scope")
	}
	if plan.condition.Status != metav1.ConditionFalse || plan.condition.Reason != windowrouting.ReasonAssetSplitterInvalid {
		t.Fatalf("condition = %+v, want False/%s", plan.condition, windowrouting.ReasonAssetSplitterInvalid)
	}
}
