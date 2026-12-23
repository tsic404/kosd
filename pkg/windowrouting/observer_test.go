package windowrouting

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/pkg/markers"
)

func TestClassifyPathSeparatesAssetsFromBackendAndRejectsRawViolations(t *testing.T) {
	assetPaths := []string{
		"/app-assets",
		"/app-assets/",
		"/app-assets/ext/app/1.0.0/sha256-abc/index.html",
		"/%61pp-assets/ext/app/1.0.0/sha256-abc/main.js",
	}
	for _, raw := range assetPaths {
		class, ok := ClassifyPath(raw)
		if !ok || class != PathAsset {
			t.Errorf("ClassifyPath(%q) = (%v, %v), want (PathAsset, true)", raw, class, ok)
		}
	}

	backendPaths := []string{
		"/",
		"/app-assets-example",
		"/files/window",
		"/healthz",
		"/files/window/",
	}
	for _, raw := range backendPaths {
		class, ok := ClassifyPath(raw)
		if !ok || class != PathBackend {
			t.Errorf("ClassifyPath(%q) = (%v, %v), want (PathBackend, true)", raw, class, ok)
		}
	}

	rejectedPaths := []string{
		"",
		"app-assets",
		"/app-assets/%2e%2e/files/window",
		"/files/../app-assets/x",
		"/files/./x",
		"//app-assets/x",
		"/app-assets//x",
		"/app-assets%2Fx",
		"/files/%5Cx",
		"/app-assets/%252e",
		"/files/%ZZ",
		"/files/%2",
		"/files/%00",
	}
	for _, raw := range rejectedPaths {
		if _, ok := ClassifyPath(raw); ok {
			t.Errorf("ClassifyPath(%q) accepted, want rejected", raw)
		}
	}
}

func TestBusinessOriginChecksEnforceSameOriginAndCrossOriginRules(t *testing.T) {
	entry := "https://app.example"
	apiOrigin := "https://api.example"

	if got := CheckBusinessOrigin(http.MethodGet, nil, entry, entry); got != OriginAllowed {
		t.Fatalf("same-origin GET without Origin = %v, want OriginAllowed", got)
	}
	if got := CheckBusinessOrigin(http.MethodHead, nil, entry, entry); got != OriginAllowed {
		t.Fatalf("same-origin HEAD without Origin = %v, want OriginAllowed", got)
	}
	if got := CheckBusinessOrigin(http.MethodPost, nil, entry, entry); got == OriginAllowed {
		t.Fatalf("same-origin POST without Origin should be rejected")
	}
	if got := CheckBusinessOrigin(http.MethodPost, []string{entry}, entry, entry); got != OriginAllowed {
		t.Fatalf("same-origin POST with matching Origin = %v, want OriginAllowed", got)
	}

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		for _, origins := range [][]string{nil, {"null"}, {"https://other.example"}} {
			if got := CheckBusinessOrigin(method, origins, apiOrigin, entry); got == OriginAllowed {
				t.Errorf("cross-origin %s with Origin=%v should be rejected", method, origins)
			}
		}
		if got := CheckBusinessOrigin(method, []string{entry}, apiOrigin, entry); got != OriginAllowed {
			t.Errorf("cross-origin %s with declared entry origin = %v, want OriginAllowed", method, got)
		}
	}

	req := httptest.NewRequest(http.MethodOptions, apiOrigin+"/files", nil)
	req.Header.Set("Origin", entry)
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "Authorization")
	headers, allowed := PreflightForRequest(req, apiOrigin, entry, []string{"GET", "POST"}, []string{"Authorization"})
	if !allowed || headers.Get("Access-Control-Allow-Origin") != entry {
		t.Fatalf("valid cross-origin preflight = (%v, %v), want allowed with %q", headers, allowed, entry)
	}

	reqBadMethod := httptest.NewRequest(http.MethodOptions, apiOrigin+"/files", nil)
	reqBadMethod.Header.Set("Origin", entry)
	reqBadMethod.Header.Set("Access-Control-Request-Method", "DELETE")
	if _, ok := PreflightForRequest(reqBadMethod, apiOrigin, entry, []string{"GET", "POST"}, []string{"Authorization"}); ok {
		t.Fatalf("preflight for unsupported method DELETE should be refused")
	}
}

func TestEvaluateAssetReadinessFollowsOrderedStatesAndThirtySecondTTL(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 30, 0, time.UTC)
	routing := Routing{UID: "cfg-uid-1", ResourceVersion: "rv-1"}
	readyObs := func(started time.Time, r1, r2 string) AssetObservation {
		return AssetObservation{
			StartedAt:     started,
			ConfigUID:     "cfg-uid-1",
			ConfigVersion: "rv-1",
			ReplicaUIDs:   []string{"pod-1", "pod-2"},
			Reports: map[string]AssetProbeResult{
				"pod-1": {Status: &AssetStatus{PodUID: "pod-1", ConfigUID: "cfg-uid-1", ConfigResourceVersion: "rv-1", Result: r1}},
				"pod-2": {Status: &AssetStatus{PodUID: "pod-2", ConfigUID: "cfg-uid-1", ConfigResourceVersion: "rv-1", Result: r2}},
			},
		}
	}

	// Config invalid wins over splitter error.
	outcome := EvaluateAssetReadiness(AssetReadinessInput{
		ConfigInvalid: true,
		ConfigReason:  "missing data.assetUpstream",
		SplitterErr:   errors.New("bad port"),
		Now:           now,
	})
	if outcome.Status != metav1.ConditionFalse || outcome.Reason != ReasonAssetUpstreamInvalid {
		t.Fatalf("config invalid = (%s, %s), want (False, %s)", outcome.Status, outcome.Reason, ReasonAssetUpstreamInvalid)
	}

	// Splitter invalid when config is valid.
	outcome = EvaluateAssetReadiness(AssetReadinessInput{
		ConfigValid: true,
		SplitterErr: errors.New("missing annotation"),
		Routing:     routing,
		Now:         now,
	})
	if outcome.Status != metav1.ConditionFalse || outcome.Reason != ReasonAssetSplitterInvalid {
		t.Fatalf("splitter invalid = (%s, %s), want (False, %s)", outcome.Status, outcome.Reason, ReasonAssetSplitterInvalid)
	}

	// Both replicas ready within 30s -> True with bounded expiry requeue.
	outcome = EvaluateAssetReadiness(AssetReadinessInput{
		ConfigValid:    true,
		Routing:        routing,
		Observation:    readyObs(now.Add(-10*time.Second), "ready", "ready"),
		HasObservation: true,
		Now:            now,
	})
	if outcome.Status != metav1.ConditionTrue || outcome.Reason != ReasonAssetUpstreamReady || outcome.RequeueAfter != 20*time.Second {
		t.Fatalf("all ready = %+v, want True/%s/20s", outcome, ReasonAssetUpstreamReady)
	}

	// Exactly 30s old -> Unknown/AssetUpstreamUnobserved.
	outcome = EvaluateAssetReadiness(AssetReadinessInput{
		ConfigValid:    true,
		Routing:        routing,
		Observation:    readyObs(now.Add(-AssetObservationTTL), "ready", "ready"),
		HasObservation: true,
		Now:            now,
	})
	if outcome.Status != metav1.ConditionUnknown || outcome.Reason != ReasonAssetUpstreamUnobserved {
		t.Fatalf("expired observation = (%s, %s), want (Unknown, %s)", outcome.Status, outcome.Reason, ReasonAssetUpstreamUnobserved)
	}

	// One replica unavailable -> False/AssetUpstreamUnavailable.
	outcome = EvaluateAssetReadiness(AssetReadinessInput{
		ConfigValid:    true,
		Routing:        routing,
		Observation:    readyObs(now.Add(-5*time.Second), "ready", "unavailable"),
		HasObservation: true,
		Now:            now,
	})
	if outcome.Status != metav1.ConditionFalse || outcome.Reason != ReasonAssetUpstreamUnavailable {
		t.Fatalf("one unavailable = (%s, %s), want (False, %s)", outcome.Status, outcome.Reason, ReasonAssetUpstreamUnavailable)
	}

	// Mismatched PodUID or ConfigVersion in one replica report -> Unknown.
	mismatched := readyObs(now.Add(-5*time.Second), "ready", "ready")
	mismatched.Reports["pod-2"].Status.ConfigResourceVersion = "rv-old"
	outcome = EvaluateAssetReadiness(AssetReadinessInput{
		ConfigValid:    true,
		Routing:        routing,
		Observation:    mismatched,
		HasObservation: true,
		Now:            now,
	})
	if outcome.Status != metav1.ConditionUnknown || outcome.Reason != ReasonAssetUpstreamUnobserved {
		t.Fatalf("mismatched report = (%s, %s), want (Unknown, %s)", outcome.Status, outcome.Reason, ReasonAssetUpstreamUnobserved)
	}
}

func TestClusterAssetObserverProbesVerifiedPodsDirectlyAndReplacesOlderRounds(t *testing.T) {
	var serveResult = "ready"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != AssetStatusPath {
			http.NotFound(w, r)
			return
		}
		body, _ := MarshalStatus("pod-uid-1", "cfg-1", "rv-1", serveResult)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
	defer server.Close()

	host, portText, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatalf("split server address: %v", err)
	}
	portNum, _ := strconv.Atoi(portText)
	httpPortName := AssetHTTPPortName
	statusPortName := AssetStatusPortName
	httpPort := int32(8080)
	statusPort := int32(portNum)
	ready := true

	kube := fake.NewSimpleClientset(
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "team",
				Name:      "files",
				UID:       types.UID("svc-uid-1"),
				Labels:    map[string]string{markers.OwnerUID: "app-uid-1"},
			},
			Spec: corev1.ServiceSpec{
				Ports: []corev1.ServicePort{{Name: AssetHTTPPortName, Port: 80}},
			},
		},
		&discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "team",
				Name:      "files-slice",
				Labels:    map[string]string{"kubernetes.io/service-name": "files"},
				OwnerReferences: []metav1.OwnerReference{
					{Kind: "Service", Name: "files", UID: types.UID("svc-uid-1")},
				},
			},
			Ports: []discoveryv1.EndpointPort{
				{Name: &httpPortName, Port: &httpPort},
				{Name: &statusPortName, Port: &statusPort},
			},
			Endpoints: []discoveryv1.Endpoint{
				{
					Addresses:  []string{host},
					Conditions: discoveryv1.EndpointConditions{Ready: &ready},
					TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: "files-0", UID: types.UID("pod-uid-1")},
				},
			},
		},
		&appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "team",
				Name:      "files-rs",
				UID:       types.UID("rs-uid-1"),
				Labels:    map[string]string{markers.OwnerUID: "app-uid-1"},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   "team",
				Name:        "files-0",
				UID:         types.UID("pod-uid-1"),
				Annotations: map[string]string{SplitterPodAnnotation: "splitter"},
				OwnerReferences: []metav1.OwnerReference{
					{Kind: "ReplicaSet", Name: "files-rs", UID: types.UID("rs-uid-1")},
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "splitter",
						Ports: []corev1.ContainerPort{
							{Name: AssetHTTPPortName, ContainerPort: 8080},
							{Name: AssetStatusPortName, ContainerPort: statusPort},
						},
					},
				},
			},
			Status: corev1.PodStatus{PodIP: host},
		},
	)

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	observer := NewClusterAssetObserver(kube, server.Client(), func() time.Time { return now })
	routing := Routing{UID: "cfg-1", ResourceVersion: "rv-1"}
	observer.ObserveApplication(context.Background(), "team", "files", "app-uid-1", routing)

	obs, ok := observer.Latest("team", "files")
	if !ok || obs.Err != nil || len(obs.ReplicaUIDs) != 1 {
		t.Fatalf("first observation = %+v (ok=%v), want 1 ready replica", obs, ok)
	}
	if obs.Reports["pod-uid-1"].Status == nil || obs.Reports["pod-uid-1"].Status.Result != "ready" {
		t.Fatalf("first report = %+v, want ready", obs.Reports["pod-uid-1"])
	}

	// A newer failing round replaces the earlier ready round rather than falling back.
	_ = kube.CoreV1().Services("team").Delete(context.Background(), "files", metav1.DeleteOptions{})
	now = now.Add(5 * time.Second)
	observer.ObserveApplication(context.Background(), "team", "files", "app-uid-1", routing)
	obs, ok = observer.Latest("team", "files")
	if !ok || obs.Err == nil {
		t.Fatalf("failed round should overwrite earlier success, got %+v", obs)
	}
}
