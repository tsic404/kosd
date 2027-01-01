package windowrouting

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/pkg/markers"
)

// Condition and reason names of KOSD-C-130 asset readiness.
const (
	// ConditionAppAssetsReady reports the same-origin window asset path readiness.
	ConditionAppAssetsReady = "AppAssetsReady"
	// ReasonAssetUpstreamInvalid marks confirmed missing or invalid deployment config.
	ReasonAssetUpstreamInvalid = "AssetUpstreamInvalid"
	// ReasonAssetSplitterInvalid marks a package whose splitter template or port is invalid.
	ReasonAssetSplitterInvalid = "AssetSplitterInvalid"
	// ReasonAssetUpstreamUnobserved marks unreadable, missing, stale or mismatched observations.
	ReasonAssetUpstreamUnobserved = "AssetUpstreamUnobserved"
	// ReasonAssetUpstreamUnavailable marks a replica whose fresh probe reported unavailable.
	ReasonAssetUpstreamUnavailable = "AssetUpstreamUnavailable"
	// ReasonAssetUpstreamReady marks a non-empty replica set that all reported ready.
	ReasonAssetUpstreamReady = "AssetUpstreamReady"

	// AssetObservationTTL is how long one observation round stays valid from its start.
	AssetObservationTTL = 30 * time.Second
	// defaultAssetProbeTimeout bounds one direct pod probe well inside the TTL.
	defaultAssetProbeTimeout = 3 * time.Second
)

// AssetProbeResult is one replica's direct probe of GET /internal/app-assets/status.
type AssetProbeResult struct {
	Status *AssetStatus
	Err    error
}

// SplitterInvalidError distinguishes a confirmed invalid splitter assembly on a
// verified pod from a transient observation failure (KOSD-C-130).
type SplitterInvalidError struct {
	Cause error
}

func (e *SplitterInvalidError) Error() string { return e.Cause.Error() }

func (e *SplitterInvalidError) Unwrap() error { return e.Cause }

// IsSplitterInvalidError reports whether err is a confirmed splitter assembly
// failure rather than an unreadable or mismatched observation.
func IsSplitterInvalidError(err error) bool {
	var target *SplitterInvalidError
	return errors.As(err, &target)
}

// AssetObservation is one observation round of the asset status endpoints for
// one application (KOSD-C-130). Each round replaces the previous record rather
// than merging with it.
type AssetObservation struct {
	StartedAt     time.Time
	ConfigUID     string
	ConfigVersion string
	ReplicaUIDs   []string
	Reports       map[string]AssetProbeResult
	Err           error
}

// AssetObserver reads the latest observation of an application without blocking
// the reconcile loop on direct pod probes (KOSD-C-130).
type AssetObserver interface {
	Latest(namespace, name string) (AssetObservation, bool)
}

// RoutingReader reads the authoritative ConfigMap/kosd-window-routing snapshot.
type RoutingReader interface {
	Read(ctx context.Context) (Routing, error)
}

// ClaimReader reads the authoritative origin claim registry.
type ClaimReader interface {
	Read(ctx context.Context) (OriginClaims, error)
}

// AssetReadinessInput is one round's C-130 AppAssetsReady evaluation input.
type AssetReadinessInput struct {
	ConfigValid    bool
	ConfigInvalid  bool
	ConfigReason   string
	SplitterErr    error
	Routing        Routing
	Observation    AssetObservation
	HasObservation bool
	Now            time.Time
}

// AssetReadinessOutcome is the AppAssetsReady condition value and the next
// bounded requeue that makes an expiring observation move to Unknown.
type AssetReadinessOutcome struct {
	Status       metav1.ConditionStatus
	Reason       string
	Message      string
	RequeueAfter time.Duration
}

// EvaluateAssetReadiness applies the ordered KOSD-C-130 AppAssetsReady rules.
// The order matters: confirmed config invalid, then splitter invalid, then
// unobserved, then replica unavailable, then all ready.
func EvaluateAssetReadiness(input AssetReadinessInput) AssetReadinessOutcome {
	now := input.Now
	if now.IsZero() {
		now = time.Now()
	}
	// ① Confirmed missing or invalid deployment config (including CA).
	if input.ConfigInvalid {
		message := "window routing config is missing or invalid"
		if input.ConfigReason != "" {
			message += ": " + input.ConfigReason
		}
		return AssetReadinessOutcome{
			Status:  metav1.ConditionFalse,
			Reason:  ReasonAssetUpstreamInvalid,
			Message: message,
		}
	}
	// ① Confirmed invalid splitter template annotation or ports.
	if input.SplitterErr != nil {
		return AssetReadinessOutcome{
			Status:  metav1.ConditionFalse,
			Reason:  ReasonAssetSplitterInvalid,
			Message: "the splitter workload assembly is invalid: " + input.SplitterErr.Error(),
		}
	}
	// ② Deployment config unreadable (transient read failure).
	if !input.ConfigValid {
		return AssetReadinessOutcome{
			Status:  metav1.ConditionUnknown,
			Reason:  ReasonAssetUpstreamUnobserved,
			Message: "the window routing config could not be read",
		}
	}
	// ② Observation missing, unreadable, stale or mismatched.
	if IsSplitterInvalidError(input.Observation.Err) {
		return AssetReadinessOutcome{
			Status:  metav1.ConditionFalse,
			Reason:  ReasonAssetSplitterInvalid,
			Message: "the splitter workload assembly is invalid: " + input.Observation.Err.Error(),
		}
	}
	if !input.HasObservation || input.Observation.Err != nil {
		message := "no asset readiness observation is available"
		if input.Observation.Err != nil {
			message = "the asset readiness observation failed: " + input.Observation.Err.Error()
		}
		return AssetReadinessOutcome{
			Status:  metav1.ConditionUnknown,
			Reason:  ReasonAssetUpstreamUnobserved,
			Message: message,
		}
	}
	observation := input.Observation
	for _, uid := range observation.ReplicaUIDs {
		report, ok := observation.Reports[uid]
		if ok && IsSplitterInvalidError(report.Err) {
			return AssetReadinessOutcome{
				Status:  metav1.ConditionFalse,
				Reason:  ReasonAssetSplitterInvalid,
				Message: "an application replica has an invalid splitter assembly: " + report.Err.Error(),
			}
		}
	}
	age := now.Sub(observation.StartedAt)
	if observation.StartedAt.IsZero() || age < 0 || age >= AssetObservationTTL {
		return AssetReadinessOutcome{
			Status:  metav1.ConditionUnknown,
			Reason:  ReasonAssetUpstreamUnobserved,
			Message: "the asset readiness observation is stale",
		}
	}
	// Expiry is the next recompute trigger: when the observation ages out,
	// the condition must turn Unknown without waiting for an app spec change.
	expiresIn := AssetObservationTTL - age
	if len(observation.ReplicaUIDs) == 0 {
		return AssetReadinessOutcome{
			Status:  metav1.ConditionUnknown,
			Reason:  ReasonAssetUpstreamUnobserved,
			Message: "no servable application replicas were observed",
		}
	}
	if observation.ConfigUID != input.Routing.UID || observation.ConfigVersion != input.Routing.ResourceVersion {
		return AssetReadinessOutcome{
			Status:  metav1.ConditionUnknown,
			Reason:  ReasonAssetUpstreamUnobserved,
			Message: "the observation does not match the current routing config version",
		}
	}
	unavailable := false
	for _, uid := range observation.ReplicaUIDs {
		report, ok := observation.Reports[uid]
		if !ok || report.Err != nil || report.Status == nil {
			return AssetReadinessOutcome{
				Status:  metav1.ConditionUnknown,
				Reason:  ReasonAssetUpstreamUnobserved,
				Message: "a replica readiness report is missing or unreadable",
			}
		}
		status := report.Status
		if status.PodUID != uid || status.ConfigUID != input.Routing.UID ||
			status.ConfigResourceVersion != input.Routing.ResourceVersion {
			return AssetReadinessOutcome{
				Status:  metav1.ConditionUnknown,
				Reason:  ReasonAssetUpstreamUnobserved,
				Message: "a replica report does not match the current pod or config snapshot",
			}
		}
		if status.Result == "unavailable" {
			unavailable = true
		}
	}
	if unavailable {
		return AssetReadinessOutcome{
			Status:       metav1.ConditionFalse,
			Reason:       ReasonAssetUpstreamUnavailable,
			Message:      "an application replica reported the asset upstream unavailable",
			RequeueAfter: expiresIn,
		}
	}
	return AssetReadinessOutcome{
		Status:       metav1.ConditionTrue,
		Reason:       ReasonAssetUpstreamReady,
		Message:      "all application replicas reported the asset upstream ready",
		RequeueAfter: expiresIn,
	}
}

// ClusterAssetObserver observes the EndpointSlices and Pods of one Service and
// probes each splitter pod's asset-status port directly over the cluster network
// (KOSD-C-130). It runs outside the application reconcile loop and stores one
// observation per application, replacing any older round on every attempt.
type ClusterAssetObserver struct {
	Kube       kubernetes.Interface
	HTTPClient *http.Client
	Clock      func() time.Time

	mu     sync.RWMutex
	latest map[string]AssetObservation
}

// NewClusterAssetObserver builds a cluster-backed asset readiness observer.
func NewClusterAssetObserver(kube kubernetes.Interface, client *http.Client, clock func() time.Time) *ClusterAssetObserver {
	if client == nil {
		client = &http.Client{Timeout: defaultAssetProbeTimeout}
	}
	if clock == nil {
		clock = time.Now
	}
	return &ClusterAssetObserver{
		Kube:       kube,
		HTTPClient: client,
		Clock:      clock,
		latest:     map[string]AssetObservation{},
	}
}

// Latest returns the newest observation of one application without blocking.
func (o *ClusterAssetObserver) Latest(namespace, name string) (AssetObservation, bool) {
	if o == nil {
		return AssetObservation{}, false
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	observation, ok := o.latest[namespace+"/"+name]
	return observation, ok
}

func (o *ClusterAssetObserver) store(namespace, name string, observation AssetObservation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.latest == nil {
		o.latest = map[string]AssetObservation{}
	}
	o.latest[namespace+"/"+name] = observation
}

// ObserveApplication runs one observation round for one application. Every call
// replaces the stored record, so a failed round never falls back to an older
// success (KOSD-C-130).
func (o *ClusterAssetObserver) ObserveApplication(ctx context.Context, namespace, name, appUID string, routing Routing) {
	started := o.Clock()
	observation := AssetObservation{
		StartedAt:     started,
		ConfigUID:     routing.UID,
		ConfigVersion: routing.ResourceVersion,
		Reports:       map[string]AssetProbeResult{},
	}
	if o.Kube == nil {
		observation.Err = errors.New("windowrouting: no cluster client configured")
		o.store(namespace, name, observation)
		return
	}
	service, err := o.Kube.CoreV1().Services(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			observation.Err = fmt.Errorf("Service %s/%s does not exist", namespace, name)
		} else {
			observation.Err = err
		}
		o.store(namespace, name, observation)
		return
	}
	if appUID != "" && service.Labels[markers.OwnerUID] != appUID {
		observation.Err = fmt.Errorf("Service %s/%s is not owned by the application", namespace, name)
		o.store(namespace, name, observation)
		return
	}
	if _, ok := servicePortNumber(service, AssetHTTPPortName); !ok {
		observation.Err = fmt.Errorf("Service %s/%s declares no %s port", namespace, name, AssetHTTPPortName)
		o.store(namespace, name, observation)
		return
	}

	slices, err := o.Kube.DiscoveryV1().EndpointSlices(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "kubernetes.io/service-name=" + name,
	})
	if err != nil {
		observation.Err = err
		o.store(namespace, name, observation)
		return
	}
	endpoints := readyServicePodEndpoints(slices.Items, name, string(service.UID), AssetHTTPPortName)
	observation.ReplicaUIDs = make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		observation.ReplicaUIDs = append(observation.ReplicaUIDs, endpoint.podUID)
	}
	sort.Strings(observation.ReplicaUIDs)

	for _, endpoint := range endpoints {
		result := o.probeEndpoint(ctx, namespace, name, appUID, endpoint)
		observation.Reports[endpoint.podUID] = result
	}
	o.store(namespace, name, observation)
}

type readyEndpoint struct {
	podName string
	podUID  string
	podIP   string
}

// readyServicePodEndpoints extracts ready, non-terminating, http-port Pod
// endpoints of slices controlled by the Service UID, deduplicated by Pod UID.
// EndpointSlice ports only confirm that the slice publishes the http port;
// the asset-status port comes from the Pod spec, never from the slice
// (KOSD-C-130).
func readyServicePodEndpoints(slices []discoveryv1.EndpointSlice, serviceName, wantUID, portName string) []readyEndpoint {
	seen := map[string]bool{}
	var result []readyEndpoint
	for index := range slices {
		slice := slices[index]
		if slice.Labels["kubernetes.io/service-name"] != serviceName || !controlledByUID(slice.OwnerReferences, wantUID) {
			continue
		}
		foundPort := false
		for _, port := range slice.Ports {
			if port.Name != nil && *port.Name == portName {
				foundPort = true
			}
		}
		if !foundPort {
			continue
		}
		for _, endpoint := range slice.Endpoints {
			if endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready {
				continue
			}
			if endpoint.Conditions.Terminating != nil && *endpoint.Conditions.Terminating {
				continue
			}
			if endpoint.TargetRef == nil || endpoint.TargetRef.Kind != "Pod" || endpoint.TargetRef.UID == "" {
				continue
			}
			podUID := string(endpoint.TargetRef.UID)
			if seen[podUID] {
				continue
			}
			address := ""
			if len(endpoint.Addresses) > 0 {
				address = endpoint.Addresses[0]
			}
			if address == "" {
				continue
			}
			seen[podUID] = true
			result = append(result, readyEndpoint{podName: endpoint.TargetRef.Name, podUID: podUID, podIP: address})
		}
	}
	sort.Slice(result, func(left, right int) bool { return result[left].podUID < result[right].podUID })
	return result
}

// controlledByUID accepts only a controller owner reference to the Service.
// A slice is never matched by its generated name (KOSD-C-130).
func controlledByUID(references []metav1.OwnerReference, wantUID string) bool {
	if wantUID == "" {
		return false
	}
	for _, reference := range references {
		if reference.Controller != nil && *reference.Controller && string(reference.UID) == wantUID {
			return true
		}
	}
	return false
}

func servicePortNumber(service *corev1.Service, name string) (int32, bool) {
	for _, port := range service.Spec.Ports {
		if port.Name == name {
			return port.Port, true
		}
	}
	return 0, false
}

func (o *ClusterAssetObserver) probeEndpoint(ctx context.Context, namespace, appName, appUID string, endpoint readyEndpoint) AssetProbeResult {
	// The observer reads only the Pod the filtered slice names in targetRef,
	// then verifies its UID. It never lists Pods and never guesses names.
	if endpoint.podName == "" {
		return AssetProbeResult{Err: fmt.Errorf("endpoint %s names no Pod targetRef", endpoint.podUID)}
	}
	pod, err := o.Kube.CoreV1().Pods(namespace).Get(ctx, endpoint.podName, metav1.GetOptions{})
	if err != nil {
		return AssetProbeResult{Err: err}
	}
	if string(pod.UID) != endpoint.podUID {
		return AssetProbeResult{Err: fmt.Errorf("Pod %s UID %s does not match endpoint UID %s", pod.Name, pod.UID, endpoint.podUID)}
	}
	if pod.DeletionTimestamp != nil {
		return AssetProbeResult{Err: fmt.Errorf("Pod %s is terminating", pod.Name)}
	}
	if pod.Status.PodIP != endpoint.podIP {
		return AssetProbeResult{Err: fmt.Errorf("Pod %s address %q does not match endpoint address %q", pod.Name, pod.Status.PodIP, endpoint.podIP)}
	}
	if ok, err := o.podBelongsToApplication(ctx, pod, appUID); err != nil {
		return AssetProbeResult{Err: err}
	} else if !ok {
		return AssetProbeResult{Err: fmt.Errorf("Pod %s does not belong to the application", pod.Name)}
	}
	podTemplate := podTemplateOfPod(pod)
	statusPort, err := splitterStatusPort(podTemplate)
	if err != nil {
		return AssetProbeResult{Err: &SplitterInvalidError{Cause: fmt.Errorf("Pod %s does not carry a valid splitter assembly: %w", pod.Name, err)}}
	}
	if statusPort <= 0 {
		return AssetProbeResult{Err: &SplitterInvalidError{Cause: fmt.Errorf("splitter container declares no %s port", AssetStatusPortName)}}
	}
	url := "http://" + net.JoinHostPort(endpoint.podIP, strconv.FormatInt(statusPort, 10)) + AssetStatusPath
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return AssetProbeResult{Err: err}
	}
	response, err := o.HTTPClient.Do(request)
	if err != nil {
		return AssetProbeResult{Err: err}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4096))
	if err != nil {
		return AssetProbeResult{Err: err}
	}
	if response.StatusCode != http.StatusOK {
		return AssetProbeResult{Err: fmt.Errorf("asset status endpoint returned %d", response.StatusCode)}
	}
	status, err := ParseAssetStatus(body)
	if err != nil {
		return AssetProbeResult{Err: err}
	}
	return AssetProbeResult{Status: &status}
}

func (o *ClusterAssetObserver) podBelongsToApplication(ctx context.Context, pod *corev1.Pod, appUID string) (bool, error) {
	if appUID == "" {
		return true, nil
	}
	for _, reference := range pod.OwnerReferences {
		if string(reference.UID) == appUID {
			return true, nil
		}
		owner, err := o.ownerObject(ctx, pod.Namespace, reference)
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return false, err
		}
		if owner.Labels[markers.OwnerUID] == appUID {
			return true, nil
		}
		for _, nested := range owner.OwnerReferences {
			if string(nested.UID) == appUID {
				return true, nil
			}
			grandOwner, err := o.ownerObject(ctx, pod.Namespace, nested)
			if err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return false, err
			}
			if grandOwner.Labels[markers.OwnerUID] == appUID {
				return true, nil
			}
		}
	}
	return false, nil
}

func (o *ClusterAssetObserver) ownerObject(ctx context.Context, namespace string, reference metav1.OwnerReference) (*metav1.PartialObjectMetadata, error) {
	switch reference.Kind {
	case "ReplicaSet":
		object, err := o.Kube.AppsV1().ReplicaSets(namespace).Get(ctx, reference.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return &metav1.PartialObjectMetadata{
			ObjectMeta: metav1.ObjectMeta{UID: object.UID, Labels: object.Labels, OwnerReferences: object.OwnerReferences},
		}, nil
	case "Deployment":
		object, err := o.Kube.AppsV1().Deployments(namespace).Get(ctx, reference.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return &metav1.PartialObjectMetadata{
			ObjectMeta: metav1.ObjectMeta{UID: object.UID, Labels: object.Labels, OwnerReferences: object.OwnerReferences},
		}, nil
	case "StatefulSet":
		object, err := o.Kube.AppsV1().StatefulSets(namespace).Get(ctx, reference.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return &metav1.PartialObjectMetadata{
			ObjectMeta: metav1.ObjectMeta{UID: object.UID, Labels: object.Labels, OwnerReferences: object.OwnerReferences},
		}, nil
	case "DaemonSet":
		object, err := o.Kube.AppsV1().DaemonSets(namespace).Get(ctx, reference.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return &metav1.PartialObjectMetadata{
			ObjectMeta: metav1.ObjectMeta{UID: object.UID, Labels: object.Labels, OwnerReferences: object.OwnerReferences},
		}, nil
	default:
		return nil, apierrors.NewNotFound(corev1.Resource("pods"), reference.Name)
	}
}

func podTemplateOfPod(pod *corev1.Pod) map[string]any {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		return nil
	}
	template, _ := raw["spec"].(map[string]any)
	metadata, _ := raw["metadata"].(map[string]any)
	return map[string]any{
		"metadata": metadata,
		"spec":     template,
	}
}
