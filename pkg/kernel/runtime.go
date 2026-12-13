package kernel

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
)

// The installation-owned registration seam of ADR-049. The installation
// (kosadm) renders a ConfigMap naming the controller backends it started and a
// Secret carrying the kernel's client certificate; this process only reads
// them. The kernel never writes either object.
const (
	// ControllerRuntimeConfigMap holds the registration document.
	ControllerRuntimeConfigMap = "kos-controller-runtimes"
	// ControllerRuntimeClientSecret holds tls.crt and tls.key, the kernel's
	// client certificate for backend mutual TLS.
	ControllerRuntimeClientSecret = "kos-controller-runtimes-client"
	// ControllerRuntimeConfigKey is the ConfigMap key carrying the JSON array.
	ControllerRuntimeConfigKey = "controllers"
	// DispatchSinceHeader carries the instant the kernel began dispatching the
	// current activation to one controller backend. The backend uses it as its
	// observation boundary (KOSD-C-110, KOSD-C-111).
	DispatchSinceHeader = "X-KOS-Dispatch-Since"

	// controllerEvidenceTTL is the longest a readiness observation may be
	// reused. Older evidence is reported unobserved instead of assumed current
	// (KOSD-C-110).
	controllerEvidenceTTL = 2 * time.Minute
	// controllerRuntimeRefreshInterval keeps the registration and probe
	// evidence well inside the evidence bound.
	controllerRuntimeRefreshInterval = 30 * time.Second
	// controllerRuntimeTimeout bounds one probe or reconcile request, so a
	// stalled backend cannot hold the install pass or a reconcile worker.
	controllerRuntimeTimeout = 5 * time.Second
)

// ControllerRegistration is one installation-managed controller backend. It is
// the handoff shape the installation renders in the registration ConfigMap.
type ControllerRegistration struct {
	// Component is the SystemComponent object that declares the controller.
	Component string `json:"component"`
	// Identifier is the extension identifier the declaration belongs to.
	Identifier string `json:"identifier"`
	// Controller is the declared controller ID.
	Controller string `json:"controller"`
	// Install names the install instance the backend was started for.
	Install string `json:"install"`
	// Endpoint is the backend's private HTTPS base URL.
	Endpoint string `json:"endpoint"`
	// CABundle is the PEM bundle that signs the backend certificate, as PEM or
	// base64-encoded PEM.
	CABundle string `json:"caBundle"`
	// PermissionsVerified reports that the installation checked the backend
	// account's effective permissions against the declared scope (KOSD-C-107,
	// KOSD-C-110). The kernel does not grant or infer permissions, so a
	// registration without this confirmation is unavailable rather than ready.
	PermissionsVerified bool `json:"permissionsVerified"`
	// Reads is the read range the installation resolved for this backend. The
	// kernel does not grant or enforce it; the installation's RBAC does. It is
	// carried so the handoff shape names what the declaration produced
	// (KOSD-C-118).
	Reads []ControllerReadGrant `json:"reads,omitempty"`
	// ObservedAt is this entry's own last valid observation, RFC3339 UTC. It is
	// refreshed only by a round that reconciled this backend, so a sibling's
	// refresh never extends it; an entry without it, or one older than the
	// evidence window, is unobserved rather than current evidence (KOSD-C-116).
	ObservedAt string `json:"observedAt,omitempty"`
}

// ControllerReadGrant is one resource the installation authorized a backend to
// read. The kernel reads it as data only (KOSD-C-118).
type ControllerReadGrant struct {
	// Group is the API group the resource belongs to.
	Group string `json:"group"`
	// Resource is the served resource name.
	Resource string `json:"resource"`
	// Scope is "Namespaced" or "Cluster".
	Scope string `json:"scope"`
}

// RuntimeManagerOptions assembles the kernel side of ADR-049.
type RuntimeManagerOptions struct {
	// Kube reads the registration ConfigMap and client Secret.
	Kube kubernetes.Interface
	// Definitions reports whether a controller's managed classes are served,
	// which a backend needs before it can accept rounds (KOSD-C-110). nil
	// leaves that gate off.
	Definitions extension.ObjectDefinitions
	// Resources maps a declared class to its served resource name, the
	// payload field the backend receives (KOSD-C-109).
	Resources map[schema.GroupKind]string
	// Unsupported reports that this control plane does not run controller
	// backends, which an external control plane is (KOSD-C-106). A declared
	// controller then reports ControllerUnsupported.
	Unsupported bool
	// Log records probe and reconcile outcomes; nil discards them.
	Log *slog.Logger
	// Now overrides the clock; nil uses time.Now.
	Now func() time.Time
	// HTTPClient overrides the mTLS client built from the registration; tests
	// use it to stand in for a certificate the cluster would issue.
	HTTPClient *http.Client
	// InFlight reports how many rounds of one component are running. A stopping
	// component may not report stopped while this is non-zero (KOSD-C-111).
	InFlight func(component string) int
	// StopConfirmed reports that the installation confirmed the backend can no
	// longer write and its enablement credential no longer takes effect. A nil
	// hook leaves a stopping controller unconfirmed (KOSD-C-111).
	StopConfirmed func(identifier, controller string) (bool, error)
}

// RuntimeManager reads the installation's controller registrations, probes each
// backend's /readyz over mutual TLS, and dispatches reconcile triggers to
// /reconcile (KOSD-C-109, KOSD-C-110). It performs no business write itself and
// never fails an install pass: an unreadable or absent registration is reported
// as a condition instead (KOSD-C-110).
type RuntimeManager struct {
	kube          kubernetes.Interface
	definitions   extension.ObjectDefinitions
	resources     map[schema.GroupKind]string
	unsupported   bool
	log           *slog.Logger
	clock         func() time.Time
	httpClient    *http.Client
	timeout       time.Duration
	inFlight      func(component string) int
	stopConfirmed func(identifier, controller string) (bool, error)

	mu              sync.Mutex
	registrations   []ControllerRegistration
	registrationsAt time.Time
	registrationErr error
	certificate     *tls.Certificate
	evidence        map[string]controllerEvidence
	dispatchSince   map[string]time.Time
	classes         map[schema.GroupKind]extension.ObjectClass
}

// controllerEvidence is one observation of a registered backend. It is reused
// only while it is younger than controllerEvidenceTTL.
type controllerEvidence struct {
	observed time.Time
	endpoint string
	status   metav1.ConditionStatus
	reason   string
	message  string
}

// runtimeVerdict is the readiness conclusion about one controller.
type runtimeVerdict struct {
	controller string
	status     metav1.ConditionStatus
	reason     string
	message    string
}

// controllerTarget is the payload identity of one declared class.
type controllerTarget struct {
	group    string
	resource string
}

// controllerTrigger is the KOSD-C-109 reconcile payload. Core group and cluster
// scope are empty strings.
type controllerTrigger struct {
	Group     string `json:"group"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// NewRuntimeManager builds the manager. The process owns the refresh loop.
func NewRuntimeManager(options RuntimeManagerOptions) *RuntimeManager {
	manager := &RuntimeManager{
		kube:          options.Kube,
		definitions:   options.Definitions,
		resources:     options.Resources,
		unsupported:   options.Unsupported,
		log:           options.Log,
		clock:         options.Now,
		httpClient:    options.HTTPClient,
		timeout:       controllerRuntimeTimeout,
		evidence:      map[string]controllerEvidence{},
		dispatchSince: map[string]time.Time{},
		classes:       map[schema.GroupKind]extension.ObjectClass{},
	}
	if manager.clock == nil {
		manager.clock = time.Now
	}
	return manager
}

// Run refreshes the registration and probes every backend, then repeats until
// ctx ends.
func (m *RuntimeManager) Run(ctx context.Context) {
	if m == nil {
		return
	}
	m.Refresh(ctx)
	ticker := time.NewTicker(controllerRuntimeRefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.Refresh(ctx)
		}
	}
}

// Refresh reads the registration seam and probes every registered backend. It
// has no error result because a transient read is not an install failure: the
// previous evidence stays until it ages out and the condition reports why
// (KOSD-C-110).
func (m *RuntimeManager) Refresh(ctx context.Context) {
	if m == nil || m.kube == nil {
		return
	}
	now := m.clock()
	configMap, err := m.kube.CoreV1().ConfigMaps(api.SystemNamespace).Get(ctx, ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		m.mu.Lock()
		if apierrors.IsNotFound(err) {
			// An installation that has not rendered the seam yet starts no
			// backend; a declared controller is starting, not unavailable.
			m.registrations = nil
			m.registrationsAt = now
			m.registrationErr = nil
			m.evidence = map[string]controllerEvidence{}
			m.dispatchSince = map[string]time.Time{}
		} else {
			m.registrationErr = fmt.Errorf("read %s/%s: %w", api.SystemNamespace, ControllerRuntimeConfigMap, err)
		}
		m.mu.Unlock()
		return
	}
	registrations := []ControllerRegistration{}
	if raw := strings.TrimSpace(configMap.Data[ControllerRuntimeConfigKey]); raw != "" {
		if err := json.Unmarshal([]byte(raw), &registrations); err != nil {
			m.mu.Lock()
			m.registrationErr = fmt.Errorf("read %s/%s[%s]: %w", api.SystemNamespace, ControllerRuntimeConfigMap, ControllerRuntimeConfigKey, err)
			m.mu.Unlock()
			return
		}
	}
	var certificate *tls.Certificate
	var certificateErr error
	if len(registrations) > 0 {
		certificate, certificateErr = m.clientCertificate(ctx)
	}
	evidence := make(map[string]controllerEvidence, len(registrations))
	for _, registration := range registrations {
		key := controllerEvidenceKey(registration.Identifier, registration.Controller)
		if certificateErr != nil {
			evidence[key] = controllerEvidence{
				observed: now,
				endpoint: registration.Endpoint,
				status:   metav1.ConditionFalse,
				reason:   extension.ReasonControllerUnavailable,
				message:  "控制器客户端证书不可用：" + certificateErr.Error(),
			}
			continue
		}
		verdict := m.probe(ctx, registration, *certificate)
		evidence[key] = controllerEvidence{
			observed: now,
			endpoint: registration.Endpoint,
			status:   verdict.status,
			reason:   verdict.reason,
			message:  verdict.message,
		}
	}
	registered := make(map[string]bool, len(registrations))
	for _, registration := range registrations {
		registered[controllerEvidenceKey(registration.Identifier, registration.Controller)] = true
	}
	m.mu.Lock()
	m.registrations = registrations
	m.registrationsAt = now
	m.registrationErr = nil
	m.certificate = certificate
	m.evidence = evidence
	for key := range m.dispatchSince {
		if !registered[key] {
			// A withdrawn backend gets a new dispatch boundary when it appears
			// again; the gap must not inherit the old observation set
			// (KOSD-C-110, KOSD-C-111).
			delete(m.dispatchSince, key)
		}
	}
	m.mu.Unlock()
}

// ControllerReady implements extension.ControllerReadiness. It reports True
// only for a backend that is registered, answers /readyz with 204 over the
// authenticated connection, and whose managed classes are served; every other
// outcome names why (KOSD-C-110).
func (m *RuntimeManager) ControllerReady(ctx context.Context, result extension.ComponentResult) *metav1.Condition {
	if m == nil {
		return nil
	}
	controllers := result.Contributions.Controllers
	if len(controllers) == 0 {
		return nil
	}
	if stopping, handled := m.stopVerdict(result); handled {
		return &metav1.Condition{Status: stopping.status, Reason: stopping.reason, Message: stopping.message}
	}
	m.rememberClasses(result.Contributions.ObjectClasses)
	unserved, unservedErr := m.unservedClasses(ctx, result.Contributions.ObjectClasses, controllers)
	var chosen runtimeVerdict
	for index, contribution := range controllers {
		verdict := m.controllerVerdict(result.Identifier, contribution, unserved, unservedErr)
		if index == 0 || verdictRank(verdict) > verdictRank(chosen) {
			chosen = verdict
		}
	}
	message := chosen.message
	if chosen.controller != "" && chosen.status != metav1.ConditionTrue {
		message = "控制器 " + chosen.controller + "：" + message
	}
	return &metav1.Condition{
		Status:  chosen.status,
		Reason:  chosen.reason,
		Message: message,
	}
}

// stopVerdict reports the state of a component that is stopping or already
// stopped. Dispatch has been withdrawn by then; only confirmed evidence may
// report stopped, and missing evidence stays Unknown (KOSD-C-111).
func (m *RuntimeManager) stopVerdict(result extension.ComponentResult) (runtimeVerdict, bool) {
	switch result.Phase {
	case extension.PhaseDisabled:
		return runtimeVerdict{
			status:  metav1.ConditionFalse,
			reason:  extension.ReasonControllerStopped,
			message: "控制器已停用，不再派发轮次",
		}, true
	case extension.PhaseTerminating:
		if m.inFlight != nil && m.inFlight(result.Name) > 0 {
			return runtimeVerdict{
				status:  metav1.ConditionFalse,
				reason:  extension.ReasonControllerStopping,
				message: "控制器仍在处理在途轮次",
			}, true
		}
		if m.stopConfirmed == nil {
			return runtimeVerdict{
				status:  metav1.ConditionUnknown,
				reason:  extension.ReasonControllerStopUnconfirmed,
				message: "缺少已停止与撤权的确认证据",
			}, true
		}
		for _, contribution := range result.Contributions.Controllers {
			confirmed, err := m.stopConfirmed(result.Identifier, contribution.ID)
			if err != nil || !confirmed {
				return runtimeVerdict{
					status:  metav1.ConditionUnknown,
					reason:  extension.ReasonControllerStopUnconfirmed,
					message: "缺少已停止与撤权的确认证据",
				}, true
			}
		}
		return runtimeVerdict{
			status:  metav1.ConditionFalse,
			reason:  extension.ReasonControllerStopped,
			message: "控制器已停止，授权已撤销",
		}, true
	}
	return runtimeVerdict{}, false
}

// controllerVerdict concludes one declared controller without performing a
// business write.
func (m *RuntimeManager) controllerVerdict(identifier string, contribution extension.Controller, unserved map[extension.GroupKind]string, unservedErr error) runtimeVerdict {
	if contribution.Runtime == nil || strings.TrimSpace(contribution.Runtime.Image) == "" {
		return runtimeVerdict{
			controller: contribution.ID,
			status:     metav1.ConditionFalse,
			reason:     extension.ReasonControllerRuntimeMissing,
			message:    "声明没有运行镜像，安装无法启动控制器后端",
		}
	}
	if m.unsupported {
		return runtimeVerdict{
			controller: contribution.ID,
			status:     metav1.ConditionFalse,
			reason:     extension.ReasonControllerUnsupported,
			message:    "当前控制面不运行扩展控制器后端",
		}
	}
	if unservedErr != nil {
		return runtimeVerdict{
			controller: contribution.ID,
			status:     metav1.ConditionUnknown,
			reason:     extension.ReasonControllerUnobserved,
			message:    "无法核实控制器所需对象类：" + unservedErr.Error(),
		}
	}
	for _, managed := range contribution.Manages {
		if message, problem := unserved[managed]; problem {
			return runtimeVerdict{
				controller: contribution.ID,
				status:     metav1.ConditionFalse,
				reason:     extension.ReasonControllerStarting,
				message:    message,
			}
		}
	}
	verdict, registration, found := m.probeVerdict(identifier, contribution.ID)
	verdict.controller = contribution.ID
	if found && verdict.status == metav1.ConditionTrue && !registration.PermissionsVerified {
		return runtimeVerdict{
			controller: contribution.ID,
			status:     metav1.ConditionFalse,
			reason:     extension.ReasonControllerUnavailable,
			message:    "安装未确认控制器权限覆盖声明（KOSD-C-107）",
		}
	}
	return verdict
}

// probeVerdict reads the cached registration and evidence of one controller.
// A backend whose registration or evidence cannot be verified is unobserved;
// one that answered a probe and is not ready is unavailable.
func (m *RuntimeManager) probeVerdict(identifier, controller string) (runtimeVerdict, ControllerRegistration, bool) {
	now := m.clock()
	key := controllerEvidenceKey(identifier, controller)
	m.mu.Lock()
	registrations := m.registrations
	registeredAt := m.registrationsAt
	registrationErr := m.registrationErr
	evidence, hasEvidence := m.evidence[key]
	m.mu.Unlock()

	if registrationErr != nil && (registeredAt.IsZero() || now.Sub(registeredAt) > controllerEvidenceTTL) {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "无法核实控制器运行登记：" + registrationErr.Error(),
		}, ControllerRegistration{}, false
	}
	var registration ControllerRegistration
	found := false
	for _, candidate := range registrations {
		if candidate.Identifier == identifier && candidate.Controller == controller {
			registration = candidate
			found = true
			break
		}
	}
	if !found {
		return runtimeVerdict{
			status:  metav1.ConditionFalse,
			reason:  extension.ReasonControllerStarting,
			message: "等待安装登记控制器运行实例",
		}, ControllerRegistration{}, false
	}
	// The entry's own observation decides whether the installation's evidence
	// about this backend is still current. A missing or aged timestamp is not
	// proof that the backend stopped; it is proof the kernel cannot verify it
	// (KOSD-C-110, KOSD-C-116).
	if observedAt, err := time.Parse(time.RFC3339, registration.ObservedAt); err != nil || now.Sub(observedAt) > controllerEvidenceTTL {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "控制器运行登记的观测已超过两分钟未刷新",
		}, registration, true
	}
	if !hasEvidence || evidence.endpoint != registration.Endpoint {
		return runtimeVerdict{
			status:  metav1.ConditionFalse,
			reason:  extension.ReasonControllerStarting,
			message: "等待控制器运行实例就绪",
		}, registration, true
	}
	if now.Sub(evidence.observed) > controllerEvidenceTTL {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "控制器就绪证据已超过两分钟未核实",
		}, registration, true
	}
	return runtimeVerdict{
		status:  evidence.status,
		reason:  evidence.reason,
		message: evidence.message,
	}, registration, true
}

// Dispatch implements ControllerSource for an installation-managed backend. It
// returns false when the backend cannot currently serve, so the controller set
// keeps the declaration unavailable and its objects project Unknown
// (KOSD-C-110).
func (m *RuntimeManager) Dispatch(identifier string, contribution extension.Controller) (reconcile.Reconciler, bool) {
	if m == nil {
		return nil, false
	}
	key := controllerEvidenceKey(identifier, contribution.ID)
	if m.unsupported || contribution.Runtime == nil || strings.TrimSpace(contribution.Runtime.Image) == "" {
		m.clearDispatch(key)
		return nil, false
	}
	verdict, registration, found := m.probeVerdict(identifier, contribution.ID)
	// Dispatch reuses the readiness judgement, including the installation's
	// permission confirmation: a backend that is reachable but not confirmed
	// to cover the declared scope is unavailable, so its objects keep
	// projecting Unknown and no trigger is delivered (KOSD-C-110).
	if !found || verdict.status != metav1.ConditionTrue || !registration.PermissionsVerified {
		m.clearDispatch(key)
		return nil, false
	}
	m.mu.Lock()
	certificate := m.certificate
	classes := make(map[schema.GroupKind]extension.ObjectClass, len(m.classes))
	for class, objectClass := range m.classes {
		classes[class] = objectClass
	}
	m.mu.Unlock()

	var client *http.Client
	if m.httpClient != nil {
		client = m.httpClient
	} else {
		if certificate == nil {
			m.clearDispatch(key)
			return nil, false
		}
		built, err := m.clientFor(registration, *certificate)
		if err != nil {
			m.clearDispatch(key)
			return nil, false
		}
		client = built
	}
	targets := make(map[string]controllerTarget, len(contribution.Manages)+len(contribution.Observes))
	addTarget := func(class extension.GroupKind) {
		target := controllerTarget{group: class.Group}
		key := schema.GroupKind{Group: class.Group, Kind: class.Kind}
		if objectClass, declared := classes[key]; declared && objectClass.Resource != "" {
			target.resource = objectClass.Resource
		} else {
			target.resource = m.resources[key]
		}
		targets[class.Kind] = target
	}
	for _, class := range contribution.Manages {
		addTarget(class)
	}
	for _, class := range contribution.Observes {
		if _, exists := targets[class.Kind]; !exists {
			addTarget(class)
		}
	}
	return remoteReconciler{
		client:        client,
		endpoint:      registration.Endpoint,
		dispatchSince: m.dispatchBoundary(key),
		targets:       targets,
		log:           m.logger(),
	}, true
}

// clearDispatch ends one controller's dispatch interval.
func (m *RuntimeManager) clearDispatch(key string) {
	m.mu.Lock()
	delete(m.dispatchSince, key)
	m.mu.Unlock()
}

// Forget ends one controller's dispatch interval after its implementation was
// withdrawn or its component was unregistered. The next dispatch starts a new
// interval, so a withdrawal that happens between registration refreshes cannot
// inherit the old interval and replay the gap's events (KOSD-C-110,
// KOSD-C-111).
func (m *RuntimeManager) Forget(component, controller string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	matched := false
	for _, registration := range m.registrations {
		if registration.Component != component || registration.Controller != controller {
			continue
		}
		matched = true
		delete(m.dispatchSince, controllerEvidenceKey(registration.Identifier, registration.Controller))
	}
	if matched {
		return
	}
	// The registration document may already have been refreshed away. The
	// controller identity is still enough to remove its interval; clearing a
	// same-named controller is conservative (it starts a new interval instead
	// of replaying one).
	suffix := "\x00" + controller
	for key := range m.dispatchSince {
		if strings.HasSuffix(key, suffix) {
			delete(m.dispatchSince, key)
		}
	}
}

// dispatchBoundary returns the instant the current dispatch interval began and
// starts one when the backend was not dispatching.
func (m *RuntimeManager) dispatchBoundary(key string) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if since, known := m.dispatchSince[key]; known {
		return since
	}
	since := m.clock()
	m.dispatchSince[key] = since
	return since
}

// remoteReconciler posts one trigger identity to the backend and maps its answer
// to the loop's outcome (KOSD-C-109).
type remoteReconciler struct {
	client        *http.Client
	endpoint      string
	dispatchSince time.Time
	targets       map[string]controllerTarget
	log           *slog.Logger
}

// Reconcile sends the object identity. 204 completes the round, 403 means the
// target class is out of scope and no round ran, and 503 or another answer asks
// the loop for its rate-limited retry.
func (r remoteReconciler) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	target, declared := r.targets[request.Kind]
	if !declared || target.resource == "" {
		return reconcile.Result{}, fmt.Errorf("controller runtime has no served resource for kind %s", request.Kind)
	}
	payload, err := json.Marshal(controllerTrigger{
		Group:     target.group,
		Resource:  target.resource,
		Namespace: request.Namespace,
		Name:      request.Name,
	})
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("encode controller reconcile: %w", err)
	}
	address, err := controllerURL(r.endpoint, "/reconcile")
	if err != nil {
		return reconcile.Result{}, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(payload))
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("build controller reconcile: %w", err)
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	if !r.dispatchSince.IsZero() {
		httpRequest.Header.Set(DispatchSinceHeader, r.dispatchSince.UTC().Format(time.RFC3339Nano))
	}
	response, err := r.client.Do(httpRequest)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("controller reconcile %s/%s: %w", request.Namespace, request.Name, err)
	}
	defer response.Body.Close()
	// Drain the small answer so the transport can reuse the connection.
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<10))
	switch response.StatusCode {
	case http.StatusNoContent:
		return reconcile.Result{}, nil
	case http.StatusForbidden:
		r.logger().Info("controller runtime refused an out-of-scope target",
			"group", target.group, "resource", target.resource,
			"namespace", request.Namespace, "name", request.Name)
		return reconcile.Result{}, nil
	case http.StatusServiceUnavailable:
		return reconcile.Result{}, errors.New("controller runtime is not accepting rounds (HTTP 503)")
	default:
		return reconcile.Result{}, fmt.Errorf("controller runtime reconcile returned HTTP %d", response.StatusCode)
	}
}

// logger resolves the reconciler's log.
func (r remoteReconciler) logger() *slog.Logger {
	if r.log != nil {
		return r.log
	}
	return slog.New(slog.DiscardHandler)
}

// probe asks one backend whether it accepts rounds. /readyz performs no
// business write (KOSD-C-109).
func (m *RuntimeManager) probe(ctx context.Context, registration ControllerRegistration, certificate tls.Certificate) runtimeVerdict {
	client, err := m.clientFor(registration, certificate)
	if err != nil {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "无法核实控制器就绪：" + err.Error(),
		}
	}
	address, err := controllerURL(registration.Endpoint, "/readyz")
	if err != nil {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "无法核实控制器就绪：" + err.Error(),
		}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "无法核实控制器就绪：" + err.Error(),
		}
	}
	response, err := client.Do(request)
	if err != nil {
		return runtimeVerdict{
			status:  metav1.ConditionFalse,
			reason:  extension.ReasonControllerUnavailable,
			message: "控制器调和入口不可达：" + err.Error(),
		}
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<10))
	if response.StatusCode == http.StatusNoContent {
		return runtimeVerdict{status: metav1.ConditionTrue, reason: extension.ReasonControllerReady}
	}
	return runtimeVerdict{
		status:  metav1.ConditionFalse,
		reason:  extension.ReasonControllerUnavailable,
		message: fmt.Sprintf("控制器调和入口未就绪：HTTP %d", response.StatusCode),
	}
}

// clientCertificate reads the kernel's client certificate for backend mutual
// TLS. A configured HTTP client already carries one.
func (m *RuntimeManager) clientCertificate(ctx context.Context) (*tls.Certificate, error) {
	if m.httpClient != nil {
		return nil, nil
	}
	secret, err := m.kube.CoreV1().Secrets(api.SystemNamespace).Get(ctx, ControllerRuntimeClientSecret, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read %s/%s: %w", api.SystemNamespace, ControllerRuntimeClientSecret, err)
	}
	certificatePEM, hasCertificate := secret.Data["tls.crt"]
	keyPEM, hasKey := secret.Data["tls.key"]
	if !hasCertificate || !hasKey {
		return nil, fmt.Errorf("%s/%s has no tls.crt/tls.key", api.SystemNamespace, ControllerRuntimeClientSecret)
	}
	pair, err := tls.X509KeyPair(certificatePEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("client certificate %s/%s: %w", api.SystemNamespace, ControllerRuntimeClientSecret, err)
	}
	return &pair, nil
}

// clientFor builds the mutual-TLS client of one registration.
func (m *RuntimeManager) clientFor(registration ControllerRegistration, certificate tls.Certificate) (*http.Client, error) {
	if m.httpClient != nil {
		return m.httpClient, nil
	}
	bundle, err := decodeCABundle(registration.CABundle)
	if err != nil {
		return nil, err
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
	}
	if len(bundle) > 0 {
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(bundle) {
			return nil, errors.New("controller runtime caBundle is not PEM")
		}
		config.RootCAs = roots
	}
	return &http.Client{
		Transport: &http.Transport{TLSClientConfig: config},
		Timeout:   m.timeout,
	}, nil
}

// rememberClasses keeps the declared classes so a dispatch can name their
// served resource.
func (m *RuntimeManager) rememberClasses(objectClasses []extension.ObjectClass) {
	if len(objectClasses) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.classes == nil {
		m.classes = map[schema.GroupKind]extension.ObjectClass{}
	}
	for _, objectClass := range objectClasses {
		m.classes[schema.GroupKind{Group: objectClass.Group, Kind: objectClass.Kind}] = objectClass
	}
}

// unservedClasses reports which classes a declared controller manages that the
// cluster does not serve yet. A class without a declaration cannot be resolved
// and keeps the backend starting.
func (m *RuntimeManager) unservedClasses(ctx context.Context, objectClasses []extension.ObjectClass, controllers []extension.Controller) (map[extension.GroupKind]string, error) {
	if m.definitions == nil {
		return nil, nil
	}
	declared := make(map[extension.GroupKind]extension.ObjectClass, len(objectClasses))
	for _, objectClass := range objectClasses {
		declared[objectClass.GroupKind()] = objectClass
	}
	problems := map[extension.GroupKind]string{}
	needed := map[extension.GroupKind]extension.ObjectClass{}
	for _, controller := range controllers {
		for _, managed := range controller.Manages {
			objectClass, found := declared[managed]
			if !found || objectClass.Resource == "" {
				problems[managed] = "控制器管理的对象类没有被本扩展声明"
				continue
			}
			needed[managed] = objectClass
		}
	}
	if len(needed) == 0 {
		return problems, nil
	}
	classes := make([]extension.ObjectClass, 0, len(needed))
	for _, objectClass := range needed {
		classes = append(classes, objectClass)
	}
	unserved, err := m.definitions.Unserved(ctx, classes)
	if err != nil {
		return nil, err
	}
	for class, message := range unserved {
		problems[class] = message
	}
	return problems, nil
}

// verdictRank orders verdicts so a component reports the most fundamental
// failure when it declares several controllers. True is weakest, Unknown is
// weaker than a known False, and a missing runtime is the strongest statement.
func verdictRank(verdict runtimeVerdict) int {
	switch verdict.status {
	case metav1.ConditionTrue:
		return 0
	case metav1.ConditionUnknown:
		return 1
	}
	switch verdict.reason {
	case extension.ReasonControllerRuntimeMissing:
		return 5
	case extension.ReasonControllerUnsupported:
		return 4
	case extension.ReasonControllerUnavailable:
		return 3
	default:
		return 2
	}
}

// controllerEvidenceKey identifies one controller's evidence.
func controllerEvidenceKey(identifier, controller string) string {
	return identifier + "\x00" + controller
}

// controllerURL joins a registration endpoint with one registered path. The
// backend is a private HTTPS service (KOSD-C-109).
func controllerURL(endpoint, path string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return "", fmt.Errorf("controller runtime endpoint %q is not an https URL", endpoint)
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + path
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String(), nil
}

// decodeCABundle accepts a PEM bundle as rendered JSON or the base64 encoding a
// ConfigMap usually carries.
func decodeCABundle(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.Contains(trimmed, "-----BEGIN") {
		return []byte(trimmed), nil
	}
	decoded, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		return nil, fmt.Errorf("controller runtime caBundle: %w", err)
	}
	return decoded, nil
}

// logger resolves the manager's log.
func (m *RuntimeManager) logger() *slog.Logger {
	if m.log != nil {
		return m.log
	}
	return slog.New(slog.DiscardHandler)
}
