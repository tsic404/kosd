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
	"sort"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/approval"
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
	// ComponentUID is the SystemComponent identity this registration describes;
	// a same-name rebuild is a different enablement (KOSD-C-127).
	ComponentUID string `json:"componentUID,omitempty"`
	// Identifier is the extension identifier the declaration belongs to.
	Identifier string `json:"identifier"`
	// Controller is the declared controller ID.
	Controller string `json:"controller"`
	// Install names the install instance the backend was started for.
	Install string `json:"install"`
	// PackageDigest is the verified package digest of the enablement this
	// entry describes; the kernel matches it to the current approval binding
	// so an older enablement's evidence cannot serve a replacement
	// (KOSD-C-110, KOSD-C-116).
	PackageDigest string `json:"packageDigest,omitempty"`
	// ServiceAccount is the dedicated account the enablement runs as.
	ServiceAccount string `json:"serviceAccount,omitempty"`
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
	// PermissionsProblem names the declaration or approval the installation
	// could not grant; it keeps the controller unavailable (KOSD-C-108).
	PermissionsProblem string `json:"permissionsProblem,omitempty"`
	// PermissionsUnverifiable reports that the permission check could not be
	// answered, so the condition is Unknown rather than unavailable
	// (KOSD-C-110, KOSD-C-116).
	PermissionsUnverifiable bool `json:"permissionsUnverifiable,omitempty"`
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
	// Namespaces lists the approved namespaces a namespaced read grant covers
	// (KOSD-C-118); cluster-scoped grants carry none.
	Namespaces []string `json:"namespaces,omitempty"`
}

// RuntimeManagerOptions assembles the kernel side of ADR-049.
type RuntimeManagerOptions struct {
	// Kube reads the registration ConfigMap and client Secret.
	Kube kubernetes.Interface
	// Namespace is the installation namespace the registration seam lives in
	// (KOSD-C-116). Empty selects api.SystemNamespace.
	Namespace string
	// Dynamic reads live core Events before a backend accepts a round
	// (KOSD-C-79).
	Dynamic dynamic.Interface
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
	namespace     string
	dynamic       dynamic.Interface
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
	ledger          *approval.Ledger
	ledgerErr       error
	certificate     *tls.Certificate
	evidence        map[string]controllerEvidence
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
		kube:        options.Kube,
		namespace:   options.Namespace,
		dynamic:     options.Dynamic,
		definitions: options.Definitions,
		resources:   options.Resources,
		unsupported: options.Unsupported,
		log:         options.Log,
		clock:       options.Now,
		httpClient:  options.HTTPClient,
		timeout:     controllerRuntimeTimeout,
		evidence:    map[string]controllerEvidence{},
		classes:     map[schema.GroupKind]extension.ObjectClass{},
	}
	if manager.clock == nil {
		manager.clock = time.Now
	}
	if manager.namespace == "" {
		manager.namespace = api.SystemNamespace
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
	configMap, err := m.kube.CoreV1().ConfigMaps(m.namespace).Get(ctx, ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		m.mu.Lock()
		if apierrors.IsNotFound(err) {
			// An installation that has not rendered the seam yet starts no
			// backend; a declared controller is starting, not unavailable.
			m.registrations = nil
			m.registrationsAt = now
			m.registrationErr = nil
			m.ledger = nil
			m.ledgerErr = nil
			m.evidence = map[string]controllerEvidence{}
		} else {
			m.registrationErr = fmt.Errorf("read %s/%s: %w", m.namespace, ControllerRuntimeConfigMap, err)
		}
		m.mu.Unlock()
		return
	}
	registrations := []ControllerRegistration{}
	if raw := strings.TrimSpace(configMap.Data[ControllerRuntimeConfigKey]); raw != "" {
		if err := json.Unmarshal([]byte(raw), &registrations); err != nil {
			m.mu.Lock()
			m.registrationErr = fmt.Errorf("read %s/%s[%s]: %w", m.namespace, ControllerRuntimeConfigMap, ControllerRuntimeConfigKey, err)
			m.mu.Unlock()
			return
		}
	}
	ledger, _, ledgerErr := approval.ParseLedger(configMap.Data)
	if ledgerErr != nil {
		ledger = nil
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
	m.mu.Lock()
	m.registrations = registrations
	m.registrationsAt = now
	m.registrationErr = nil
	m.ledger = ledger
	m.ledgerErr = ledgerErr
	m.certificate = certificate
	m.evidence = evidence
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
		verdict := m.controllerVerdict(result, contribution, unserved, unservedErr)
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
func (m *RuntimeManager) controllerVerdict(result extension.ComponentResult, contribution extension.Controller, unserved map[extension.GroupKind]string, unservedErr error) runtimeVerdict {
	identifier := result.Identifier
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
	if found {
		if gated, handled := m.enablementVerdict(result.Name, result.UID, result.Digest, registration, contribution.ID); handled {
			gated.controller = contribution.ID
			return gated
		}
	}
	if found && verdict.status == metav1.ConditionTrue && !registration.PermissionsVerified {
		message := "安装未确认控制器权限覆盖声明（KOSD-C-107）"
		if registration.PermissionsProblem != "" {
			message = registration.PermissionsProblem
		}
		if registration.PermissionsUnverifiable {
			return runtimeVerdict{
				controller: contribution.ID,
				status:     metav1.ConditionUnknown,
				reason:     extension.ReasonControllerUnobserved,
				message:    "无法核实控制器权限：" + message,
			}
		}
		return runtimeVerdict{
			controller: contribution.ID,
			status:     metav1.ConditionFalse,
			reason:     extension.ReasonControllerUnavailable,
			message:    message,
		}
	}
	// Observing core Event requires an approved read grant with at least one
	// namespace; the declaration check already requires the exact class in the
	// read scope, but an installation that approved no namespace for it leaves
	// the controller unavailable (KOSD-C-78, KOSD-C-118).
	if found && observesCoreEvent(contribution) && len(eventReadNamespacesOf(registration)) == 0 {
		return runtimeVerdict{
			controller: contribution.ID,
			status:     metav1.ConditionFalse,
			reason:     extension.ReasonControllerUnavailable,
			message:    "控制器观察核心 Event，但没有获准的读取范围",
		}
	}
	return verdict
}

// observesCoreEvent reports whether a controller declares the core v1 Event
// observation special case (KOSD-C-78).
func observesCoreEvent(contribution extension.Controller) bool {
	for _, observed := range contribution.Observes {
		if observed.Group == "" && observed.Kind == "Event" {
			return true
		}
	}
	return false
}

// eventReadNamespacesOf returns the approved namespaces a registration's core
// Event read grant covers. A grant with no namespaces grants nothing, so no
// cluster-wide or cross-namespace read is substituted (KOSD-C-118).
func eventReadNamespacesOf(registration ControllerRegistration) []string {
	seen := map[string]bool{}
	namespaces := make([]string, 0)
	for _, grant := range registration.Reads {
		if grant.Group != "" || grant.Resource != "events" || grant.Scope != "Namespaced" {
			continue
		}
		for _, namespace := range grant.Namespaces {
			if namespace == "" || seen[namespace] {
				continue
			}
			seen[namespace] = true
			namespaces = append(namespaces, namespace)
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// enablementVerdict refuses readiness evidence that cannot be matched to the
// current approval enablement in the run-registration ledger. In the window
// after a new revision is accepted but before the old enablement's revocation
// and stop are confirmed, the registration still names the old package and
// account; its fresh probe evidence must not make the replacement ready
// (KOSD-C-110, KOSD-C-116, KOSD-C-127).
func (m *RuntimeManager) enablementVerdict(component, componentUID, digest string, registration ControllerRegistration, controller string) (runtimeVerdict, bool) {
	m.mu.Lock()
	ledger := m.ledger
	ledgerErr := m.ledgerErr
	m.mu.Unlock()
	if ledgerErr != nil {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "无法核实控制器当前启用：" + ledgerErr.Error(),
		}, true
	}
	if component != "" && registration.Component != "" && registration.Component != component {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerUnobserved,
			message: "运行登记属于另一组件实例，无法核实当前启用",
		}, true
	}
	if componentUID != "" && registration.ComponentUID != "" && registration.ComponentUID != componentUID {
		return runtimeVerdict{
			status:  metav1.ConditionUnknown,
			reason:  extension.ReasonControllerStopUnconfirmed,
			message: "运行登记仍属于旧组件实例，旧启用的撤权与停止尚未确认",
		}, true
	}
	if ledger == nil {
		return runtimeVerdict{}, false
	}
	if component == "" {
		component = registration.Component
	}
	related := false
	for _, entry := range ledger.Entries {
		if entry.Component == component && entry.Controller == controller {
			related = true
			break
		}
	}
	if !related {
		for _, binding := range ledger.Bindings {
			if binding.Entry.Component == component && binding.Controller == controller {
				related = true
				break
			}
		}
	}
	if !related {
		return runtimeVerdict{}, false
	}
	if digest == "" {
		digest = registration.PackageDigest
	}
	if digest != "" && registration.ServiceAccount != "" {
		for _, entry := range ledger.Entries {
			if entry.Component != component || entry.Controller != controller {
				continue
			}
			if ledger.States[entry.CanonicalKey()] != approval.StateActive {
				continue
			}
			if entry.PackageDigest != digest {
				continue
			}
			if registration.PackageDigest != "" && registration.PackageDigest != entry.PackageDigest {
				continue
			}
			if registration.ComponentUID != "" && registration.ComponentUID != componentUID {
				continue
			}
			if bindingEnabledFor(ledger, entry, controller, registration.ServiceAccount, componentUID) {
				return runtimeVerdict{}, false
			}
		}
	}
	for _, binding := range ledger.Bindings {
		if binding.Entry.Component == component && binding.Controller == controller &&
			binding.Enabled && !binding.StopConfirmed {
			return runtimeVerdict{
				status:  metav1.ConditionUnknown,
				reason:  extension.ReasonControllerStopUnconfirmed,
				message: "旧启用的撤权与停止尚未确认，不能报告替换项就绪",
			}, true
		}
	}
	return runtimeVerdict{
		status:  metav1.ConditionUnknown,
		reason:  extension.ReasonControllerUnobserved,
		message: "无法核实控制器当前启用的共享类删除批准绑定",
	}, true
}

// bindingEnabledFor reports whether the ledger carries an enabled binding for
// one active entry, controller and dedicated account.
func bindingEnabledFor(ledger *approval.Ledger, entry approval.Entry, controller, serviceAccount, componentUID string) bool {
	for _, binding := range ledger.Bindings {
		if !binding.Enabled || binding.StopConfirmed {
			continue
		}
		if binding.Entry != entry || binding.Controller != controller {
			continue
		}
		if binding.ComponentUID == "" || binding.ComponentUID != componentUID {
			continue
		}
		if binding.PackageDigest != entry.PackageDigest {
			continue
		}
		if binding.ServiceAccount == "" || binding.ServiceAccount != serviceAccount {
			continue
		}
		return true
	}
	return false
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
func (m *RuntimeManager) Dispatch(result extension.ComponentResult, contribution extension.Controller) (reconcile.Reconciler, bool) {
	if m == nil || m.unsupported {
		return nil, false
	}
	if contribution.Runtime == nil || strings.TrimSpace(contribution.Runtime.Image) == "" {
		return nil, false
	}
	verdict, registration, found := m.probeVerdict(result.Identifier, contribution.ID)
	// Dispatch reuses the readiness judgement, including the installation's
	// permission confirmation: a backend that is reachable but not confirmed
	// to cover the declared scope is unavailable, so its objects keep
	// projecting Unknown and no trigger is delivered (KOSD-C-110).
	if !found || verdict.status != metav1.ConditionTrue || !registration.PermissionsVerified {
		return nil, false
	}
	if _, gated := m.enablementVerdict(result.Name, result.UID, result.Digest, registration, contribution.ID); gated {
		return nil, false
	}
	if observesCoreEvent(contribution) && len(eventReadNamespacesOf(registration)) == 0 {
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
			return nil, false
		}
		built, err := m.clientFor(registration, *certificate)
		if err != nil {
			return nil, false
		}
		client = built
	}
	targets := make(map[schema.GroupKind]controllerTarget, len(contribution.Manages)+len(contribution.Observes))
	addTarget := func(class extension.GroupKind) {
		key := schema.GroupKind{Group: class.Group, Kind: class.Kind}
		if class.Group == "" && class.Kind == "Event" {
			targets[key] = controllerTarget{group: "", resource: "events"}
			return
		}
		target := controllerTarget{group: class.Group}
		if objectClass, declared := classes[key]; declared && objectClass.Resource != "" {
			target.resource = objectClass.Resource
		} else {
			target.resource = m.resources[key]
		}
		targets[key] = target
	}
	for _, class := range contribution.Manages {
		addTarget(class)
	}
	for _, class := range contribution.Observes {
		if _, exists := targets[schema.GroupKind{Group: class.Group, Kind: class.Kind}]; !exists {
			addTarget(class)
		}
	}
	return remoteReconciler{
		client:          client,
		endpoint:        registration.Endpoint,
		targets:         targets,
		log:             m.logger(),
		dynamic:         m.dynamic,
		clock:           m.clock,
		eventNamespaces: func() []string { return m.EventReadNamespaces(result.Name, contribution.ID) },
	}, true
}

// EventReadNamespaces returns the approved namespaces the installation's
// registration grants a controller for core Event reads (KOSD-C-118). An
// absent registration or grant returns nothing, never a cluster-wide fallback.
func (m *RuntimeManager) EventReadNamespaces(component, controller string) []string {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	registrations := append([]ControllerRegistration(nil), m.registrations...)
	m.mu.Unlock()
	seen := map[string]bool{}
	namespaces := make([]string, 0)
	for _, registration := range registrations {
		if registration.Component != component || registration.Controller != controller {
			continue
		}
		for _, namespace := range eventReadNamespacesOf(registration) {
			if seen[namespace] {
				continue
			}
			seen[namespace] = true
			namespaces = append(namespaces, namespace)
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// remoteReconciler posts one trigger identity to the backend and maps its answer
// to the loop's outcome (KOSD-C-109).
type remoteReconciler struct {
	client          *http.Client
	endpoint        string
	targets         map[schema.GroupKind]controllerTarget
	log             *slog.Logger
	dynamic         dynamic.Interface
	clock           func() time.Time
	eventNamespaces func() []string
}

// Reconcile sends the object identity. 204 completes the round, 403 means the
// target class is out of scope and no round ran, and 503 or another answer asks
// the loop for its rate-limited retry.
func (r remoteReconciler) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	target, declared := r.targets[schema.GroupKind{Group: request.Group, Kind: request.Kind}]
	if !declared || target.resource == "" {
		return reconcile.Result{}, fmt.Errorf("controller runtime has no served resource for %s/%s", request.Group, request.Kind)
	}
	if request.Group == "" && request.Kind == "Event" && target.group == "" && target.resource == "events" {
		accepted, err := r.acceptsCoreEvent(ctx, request)
		if err != nil {
			return reconcile.Result{}, err
		}
		if !accepted {
			return reconcile.Result{}, nil
		}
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

// acceptsCoreEvent re-checks the read scope and the Event's live creation
// timestamp immediately before the backend is allowed to accept the round
// (KOSD-C-79): a namespace withdrawn after enqueue, a disappeared or replaced
// event, or one outside 0 <= age < 1h settles without a POST.
func (r remoteReconciler) acceptsCoreEvent(ctx context.Context, request reconcile.Request) (bool, error) {
	if r.eventNamespaces == nil || r.dynamic == nil {
		return false, nil
	}
	allowed := false
	for _, namespace := range r.eventNamespaces() {
		if namespace == request.Namespace {
			allowed = true
			break
		}
	}
	if !allowed {
		return false, nil
	}
	event, err := r.dynamic.Resource(coreEventsResource).Namespace(request.Namespace).Get(ctx, request.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read core Event %s/%s: %w", request.Namespace, request.Name, err)
	}
	created := event.GetCreationTimestamp().Time
	if created.IsZero() {
		return false, nil
	}
	clock := r.clock
	if clock == nil {
		clock = time.Now
	}
	age := clock().Sub(created)
	return age >= 0 && age < time.Hour, nil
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
	secret, err := m.kube.CoreV1().Secrets(m.namespace).Get(ctx, ControllerRuntimeClientSecret, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read %s/%s: %w", m.namespace, ControllerRuntimeClientSecret, err)
	}
	certificatePEM, hasCertificate := secret.Data["tls.crt"]
	keyPEM, hasKey := secret.Data["tls.key"]
	if !hasCertificate || !hasKey {
		return nil, fmt.Errorf("%s/%s has no tls.crt/tls.key", m.namespace, ControllerRuntimeClientSecret)
	}
	pair, err := tls.X509KeyPair(certificatePEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("client certificate %s/%s: %w", m.namespace, ControllerRuntimeClientSecret, err)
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
