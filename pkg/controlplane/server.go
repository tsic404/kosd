package controlplane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	notification "github.com/tsic404/kos-notification/pkg/notification"

	"github.com/tsic404/kosd/pkg/budget"
	"github.com/tsic404/kosd/pkg/degrade"
	"github.com/tsic404/kosd/pkg/endpoint"
	"github.com/tsic404/kosd/pkg/reference"
)

// Verb names what a request does, so one decision covers reads, writes and
// previews (C-12, C-22).
type Verb string

const (
	// VerbRead lists or reads objects.
	VerbRead Verb = "read"
	// VerbCreate creates an object.
	VerbCreate Verb = "create"
	// VerbUpdate rewrites an object.
	VerbUpdate Verb = "update"
	// VerbDelete removes an object.
	VerbDelete Verb = "delete"
	// VerbPlan previews a desired object set.
	VerbPlan Verb = "plan"
	// VerbApply installs a desired object set.
	VerbApply Verb = "apply"
	// VerbEventRead judges whether a session may read one object's events
	// (C-64): an application's events follow C-59, while every other object's
	// events reach only the global Owner and the member owning the object.
	VerbEventRead Verb = "event-read"
	// VerbFailure records the terminal result of one accepted extension write on
	// its placeholder; it is the executor's action, never a caller's (KOSD-C-105).
	VerbFailure Verb = "failure"
	// VerbDeletePod deletes one Pod of an application's runtime (C-77). The
	// Pod is not a KOS object, so the request is judged as a write to the
	// application that owns it, and the audit verb stays distinct from the
	// application lifecycle actions C-66 records.
	VerbDeletePod Verb = "delete-pod"
)

// Request is what the authorization seam judges.
type Request struct {
	// Verb is what the request does.
	Verb Verb
	// Ref identifies the object, or the class for a collection read.
	Ref ObjectRef
	// Object is the desired state a write or a plan submits; nil for a read and
	// for a delete.
	Object map[string]any
	// Current is the stored object when the caller holds it; nil when it does
	// not exist or was not read.
	Current map[string]any
	// Filter marks a per-object visibility check a collection read runs while it
	// walks its items: the caller drops the object instead of failing the whole
	// read. A single read leaves it false, so a refusal is answered as one.
	Filter bool
	// Admit asks a collection-level question instead of judging one object: may
	// this identity read the surface at all? It names no object, so an identity
	// the surface does not admit fails the read before any item is walked and
	// an empty collection can never stand in for a refusal (KOSD-C-86).
	Admit bool
	// Preauth asks only the part of a single read that the identity and the
	// reference settle, before the object is read: an application token's
	// issue-time range. A session has no identity-only refusal here, and what
	// the stored object decides is still judged after the read (KOSD-C-85,
	// KOSD-C-86).
	Preauth bool
}

// Grant is what a permitted request may do beyond running (C-59, C-60).
type Grant struct {
	// Actor is the local username behind the request; empty when the surface
	// carries no account identity.
	Actor string
	// AccountID is the immutable local account identity behind the actor
	// (KOSD-C-139).
	AccountID string
	// Role is the session role the executor re-verifies for an admitted write
	// (KOSD-C-104).
	Role string
	// SessionHash is the stored digest of the original session token, retained
	// with the admitted write so recovery after a process replacement can
	// replay the same stage through the executor (KOSD-C-104, KOSD-C-128).
	SessionHash string
	// Owner is the value spec.owner must carry after the write (C-60). Empty
	// leaves the submitted value alone.
	Owner string
	// Extension names the extension declaring the object's class; empty for a
	// kernel object (C-14).
	Extension string
}

// ErrHidden tells the read path that a session may not see an object (C-59):
// a list drops it and a single read answers as if it were absent.
var ErrHidden = errors.New("controlplane: object is hidden from this session")

// ErrUnavailable tells the read path that the authorization seam cannot answer
// for this identity right now. The request fails as service unavailable rather
// than being let through or judged as a refusal (KOSD-C-86).
var ErrUnavailable = errors.New("controlplane: the authorizer cannot judge this identity")

// ErrUnadmitted tells the read path that the identity itself is not admitted to
// the surface it called: a missing or mismatched origin, or an application its
// extension no longer declares. Every request from that identity fails the same
// way, so this is a refusal rather than a subject the caller may not see.
var ErrUnadmitted = errors.New("controlplane: the identity is not admitted to this surface")

// Authorizer decides whether a request may run. C-59 owns the rule and this API
// only carries its outcome, so a kernel write and an extension page action get
// the same answer. A refusal still carries the actor when the seam resolved one,
// so the audit stream records who was refused (C-14).
type Authorizer interface {
	Decide(ctx context.Context, request Request) (Grant, error)
}

// AllowAll authorizes every request and names no actor; it is the default for a
// surface without accounts.
type AllowAll struct{}

// Decide implements Authorizer.
func (AllowAll) Decide(context.Context, Request) (Grant, error) { return Grant{}, nil }

// maxBodyBytes bounds one request body so a large manifest cannot exhaust the
// control plane.
const maxBodyBytes = 1 << 20

// defaultOperationTimeout bounds one accepted write. It is not the client's
// timeout: work continues when the client goes away (C-12).
const defaultOperationTimeout = 2 * time.Minute

// readRetryAttempts and readRetryDelay bound the re-read after a write that lost
// a race: a cached source lags behind the write it just observed.
const (
	readRetryAttempts = 5
	readRetryDelay    = 50 * time.Millisecond
)

// DiscoverySources answers which discovery adapters reported one object
// (C-25). An object may have several sources; the projection lists all of
// them.
type DiscoverySources interface {
	Sources(group, kind, namespace, name string) []string
}

// Config wires the API to its environment.
type Config struct {
	// Dynamic writes kernel objects; required.
	Dynamic dynamic.Interface
	// Namespace is the installation namespace holding action and release
	// records (KOSD-C-102); empty selects api.SystemNamespace.
	Namespace string
	// Source reads projections; defaults to a live source over Dynamic.
	Source ObjectSource
	// Extensions resolves the object classes active extension components
	// declare (C-19); nil serves kernel kinds only.
	Extensions ExtensionKinds
	// ExtensionInstalls resolves the install instance of one extension class,
	// so a write binds to it (KOSD-C-103).
	ExtensionInstalls ExtensionInstallSource
	// ExtensionWriter submits extension-class user writes through the
	// installation's executor identity (ADR-048). A nil value keeps the
	// pre-ADR path, which only a read-only or test assembly may use: the
	// production assembly always wires the executor (KOSD-C-103).
	ExtensionWriter ExtensionWriter
	// Ownership records confirmed formal DesktopEntry ownership evidence
	// (KOSD-C-139); nil records nothing.
	Ownership OwnershipRecorder
	// UserWriteAdmission pauses new DesktopEntry user creates, updates and
	// deletes while the namespace's cutover fence is closed (KOSD-C-128); nil
	// admits every write.
	UserWriteAdmission UserWriteAdmission
	// Controllers projects the status of extension objects whose controller is
	// unavailable (C-20); nil shows every stored status as observed.
	Controllers ControllerAvailability
	// Discoveries lists the discovery adapters that reported an object (C-25);
	// nil leaves every projection without sources.
	Discoveries DiscoverySources
	// Authorizer judges requests; defaults to AllowAll.
	Authorizer Authorizer
	// EndpointFacts answers the two path-prefix declarations C-43 requires
	// before an http.path endpoint may be written. A nil value means neither is
	// readable, and that shape is refused (ADR-008: path prefixes are off by
	// default).
	EndpointFacts endpoint.Facts
	// VolumeExpansion answers C-38's expansion preflight a capacity plan
	// reports; nil leaves such plans without a preflight warning.
	VolumeExpansion VolumeExpansion
	// References is the process's reference gate (C-97, C-101). A nil value
	// leaves reference introductions unjudged and unserved, which the process
	// assembly refuses.
	References *reference.Service
	// Diagnostics answers the evidence chain and the diagnostic bundle (C-26);
	// nil leaves both routes unserved.
	Diagnostics Diagnostics
	// Catalogue judges the entry an application write installs (C-24, C-31);
	// nil admits every definition and leaves the C-33 pending rule to the
	// reconciler.
	Catalogue CatalogueInstall
	// ComponentRelease judges the one-shot release of a system component whose
	// declaration cannot be read (KOSD-C-102); nil refuses every release.
	ComponentRelease ComponentRelease
	// Logs reads the log lines of one pod container (C-64); nil leaves the log
	// route unserved.
	Logs LogSource
	// ChannelCredentials holds the credentials a notification channel
	// configuration carries (KOSD-C-14). A nil store refuses a channel write
	// that carries one instead of storing it in the object (NOTIFY-C-5). A
	// store that keeps credential revisions persists them; other stores are
	// adapted in process.
	ChannelCredentials notification.CredentialStore
	// Maintenance drives the node maintenance steps of C-65; nil leaves the
	// maintenance routes unserved.
	Maintenance NodeMaintenance
	// Now supplies the read clock; defaults to time.Now.
	Now func() time.Time
	// OperationTimeout bounds one accepted write; defaults to two minutes.
	OperationTimeout time.Duration
	// Auditor records accepted writes (C-14); nil records nothing.
	Auditor Auditor
	// Actor names the principal behind one request (C-14); nil or an empty
	// name records the process subject.
	Actor Actor
	// Degradation reports the process-wide degradation state (C-56); nil means
	// nothing is degraded.
	Degradation degrade.StateSource
	// Protection reports the degradation protection (C-57); nil makes the
	// health endpoint report unmeasurable.
	Protection Protection
	// Definitions reports the object-definition versions; nil skips the
	// startup version check.
	Definitions Definitions
	// StorageCapacity reports a full backing disk (C-56); nil accepts every
	// volume.
	StorageCapacity StorageCapacity
	// ProjectionLatency measures the read projection path (C-57); nil records
	// nothing.
	ProjectionLatency *budget.Latency
	// Terminal wires the terminal session surface (KOSD-C-90 to KOSD-C-96); a
	// nil Console leaves the terminal routes unserved.
	Terminal TerminalConfig
	// Log records the detail a user-facing message must not carry; defaults to
	// discarding it.
	Log *slog.Logger
}

// Server is the control plane API. It holds the cluster client and never hands
// one to a caller (C-13, F9).
type Server struct {
	dynamic            dynamic.Interface
	namespace          string
	source             ObjectSource
	readSource         ObjectSource
	extensions         ExtensionKinds
	extensionInstalls  ExtensionInstallSource
	extensionWriter    ExtensionWriter
	channelCredentials ChannelCredentialStore
	channelWrites      keyedMutex
	ownership          OwnershipRecorder
	userWriteAdmission UserWriteAdmission
	userWriteInFlight  sync.Map
	controllers        ControllerAvailability
	discoveries        DiscoverySources
	authorizer         Authorizer
	auditor            Auditor
	actor              Actor
	endpointFacts      endpoint.Facts
	volumeExpansion    VolumeExpansion
	references         *reference.Service
	diagnostics        Diagnostics
	catalogue          CatalogueInstall
	componentRelease   ComponentRelease
	logs               LogSource
	degradation        degrade.StateSource
	protection         Protection
	storageCapacity    StorageCapacity
	projectionLatency  *budget.Latency
	maintenance        NodeMaintenance
	terminal           *terminalService
	now                func() time.Time
	timeout            time.Duration
	log                *slog.Logger
	operations         context.Context
	stop               context.CancelFunc
	mux                *http.ServeMux
}

// New builds the API surface.
func New(config Config) (*Server, error) {
	if config.Dynamic == nil {
		return nil, errors.New("controlplane: a dynamic client is required")
	}
	server := &Server{
		dynamic:            config.Dynamic,
		namespace:          config.Namespace,
		source:             config.Source,
		extensions:         config.Extensions,
		extensionInstalls:  config.ExtensionInstalls,
		extensionWriter:    config.ExtensionWriter,
		ownership:          config.Ownership,
		userWriteAdmission: config.UserWriteAdmission,
		controllers:        config.Controllers,
		discoveries:        config.Discoveries,
		authorizer:         config.Authorizer,
		auditor:            config.Auditor,
		actor:              config.Actor,
		endpointFacts:      config.EndpointFacts,
		volumeExpansion:    config.VolumeExpansion,
		references:         config.References,
		diagnostics:        config.Diagnostics,
		catalogue:          config.Catalogue,
		componentRelease:   config.ComponentRelease,
		logs:               config.Logs,
		channelCredentials: adaptChannelCredentialStore(config.ChannelCredentials),
		degradation:        config.Degradation,
		protection:         config.Protection,
		storageCapacity:    config.StorageCapacity,
		projectionLatency:  config.ProjectionLatency,
		maintenance:        config.Maintenance,
		now:                config.Now,
		timeout:            config.OperationTimeout,
		log:                config.Log,
	}
	if server.authorizer == nil {
		server.authorizer = AllowAll{}
	}
	if server.now == nil {
		server.now = time.Now
	}
	if server.source == nil {
		server.source = NewClusterSource(config.Dynamic)
	}
	// The read projections keep the last successful read, so a cluster API
	// outage still answers with the observation time the data has (C-56): the
	// projection marks it stale instead of failing blindly. Writes keep reading
	// the live source: a precondition judged against a cached object would
	// accept a delete for an object that is already gone (C-05, C-12).
	server.readSource = NewCachedSource(server.source)
	if err := requireServedDefinitions(config.Definitions); err != nil {
		return nil, err
	}
	if server.timeout <= 0 {
		server.timeout = defaultOperationTimeout
	}
	if server.log == nil {
		server.log = slog.New(slog.DiscardHandler)
	}
	server.operations, server.stop = context.WithCancel(context.Background())
	if config.Terminal.Console != nil {
		server.terminal = newTerminalService(config.Terminal, server.now, server.log)
		go server.terminal.Run(server.operations)
	}
	server.mux = http.NewServeMux()
	server.routes()
	return server, nil
}

// routes registers the API: objects as resources, then the two request kinds
// that take a desired set (C-12, C-62).
func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/v1/resources/{kind}", s.handleList)
	s.mux.HandleFunc("POST /api/v1/resources/{kind}", s.handleCreate)
	s.mux.HandleFunc("GET /api/v1/resources/{kind}/{name}", s.handleGet)
	s.mux.HandleFunc("PUT /api/v1/resources/{kind}/{name}", s.handleUpdate)
	s.mux.HandleFunc("DELETE /api/v1/resources/{kind}/{name}", s.handleDelete)
	s.mux.HandleFunc("POST /api/v1/plan-requests", s.handlePlan)
	s.mux.HandleFunc("POST /api/v1/apply-requests", s.handleApply)
	s.mux.HandleFunc("GET /api/v1/desktop-entry-write-results/{resultId}", s.handleDesktopEntryWriteResult)
	s.mux.HandleFunc("POST /api/v1/action-requests", s.handleAction)
	s.mux.HandleFunc("GET /api/v1/diagnostics/{namespace}/{name}", s.handleDiagnosticsChain)
	s.mux.HandleFunc("GET /api/v1/diagnostics/{namespace}/{name}/bundle", s.handleDiagnosticsBundle)
	s.mux.HandleFunc("POST /api/v1/diagnostics/bundles", s.handleDiagnosticsExport)
	s.mux.HandleFunc("GET /api/v1/logs/{namespace}/{name}", s.handleApplicationLogs)
	// The Pod surface is one read projection and one delete of a named Pod
	// (C-76, C-77, F-20): no create, no spec write, no terminal and no port
	// forwarding have a route.
	s.mux.HandleFunc("GET /api/v1/pods/{namespace}/{name}", s.handleApplicationPods)
	s.mux.HandleFunc("DELETE /api/v1/pods/{namespace}/{name}/{pod}", s.handlePodDelete)
	// The launch projection lists the installed programs a session can open
	// (KOSD-C-119); it is a read over Application and Endpoint and has no
	// write path of its own.
	s.mux.HandleFunc("GET /api/v1/programs", s.handlePrograms)
	s.mux.HandleFunc("GET /api/v1/events", s.handleEvents)
	// The health endpoint is the probe surface: it answers before any session
	// exists and carries only the verdict and its reason, never the internal
	// measurement values (C-56, C-57).
	s.mux.HandleFunc("GET /api/v1/system/health", s.handleHealth)
	s.mux.HandleFunc("POST /api/v1/node-maintenance/preflight", s.handleMaintenancePreflight)
	s.mux.HandleFunc("POST /api/v1/node-maintenance", s.handleMaintenanceStart)
	s.mux.HandleFunc("POST /api/v1/node-maintenance/drain", s.handleMaintenanceDrain)
	if s.references != nil {
		// The admission review is called by the running kernel, not by a console
		// session: it sits on its own path and carries no session identity.
		s.mux.Handle("POST "+reference.WebhookPath, s.references.AdmissionHandler())
	}
	s.mux.HandleFunc("DELETE /api/v1/node-maintenance/{name}", s.handleMaintenanceRestore)
	if s.terminal != nil {
		s.mux.HandleFunc("POST /api/v1/terminal/sessions", s.handleTerminalCreate)
		s.mux.HandleFunc("GET /api/v1/terminal/sessions/{sessionId}", s.handleTerminalStatus)
		s.mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/renew", s.handleTerminalRenew)
		s.mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/attach", s.handleTerminalAttach)
		s.mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/input", s.handleTerminalInput)
		s.mux.HandleFunc("DELETE /api/v1/terminal/sessions/{sessionId}", s.handleTerminalEnd)
		s.mux.HandleFunc("GET /api/v1/terminal/sessions/{sessionId}/audit", s.handleTerminalAudit)
		s.mux.HandleFunc("GET /api/v1/terminal/nodes", s.handleTerminalNodes)
	}
	s.mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, notFound("没有这个接口"))
	})
}

// TerminalPublicHandler serves the two token-only terminal routes. They are
// mounted ahead of the console gate: a terminal token is the only credential
// these paths accept, and no cookie identity is consulted (KOSD-C-91).
func (s *Server) TerminalPublicHandler() http.Handler {
	mux := http.NewServeMux()
	if s.terminal == nil {
		mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, notFound("没有这个接口"))
		})
		return mux
	}
	mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/attach", s.handleTerminalAttach)
	mux.HandleFunc("POST /api/v1/terminal/sessions/{sessionId}/input", s.handleTerminalInput)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, notFound("没有这个接口"))
	})
	return mux
}

// Handler serves the API.
func (s *Server) Handler() http.Handler {
	return s.mux
}

// Close stops accepted writes that have not finished.
func (s *Server) Close() {
	s.stop()
}

// handleList returns one page of projections with their observation time (C-13).
func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	defer func() {
		if s.projectionLatency != nil {
			s.projectionLatency.Observe(time.Since(started))
		}
	}()
	query := r.URL.Query()
	kind := r.PathValue("kind")
	objectType, failure := resolveType(kind, query.Get("apiVersion"), s.extensions)
	if failure != nil {
		writeError(w, withIdentity(failure, query.Get("namespace"), ""))
		return
	}
	namespace := query.Get("namespace")
	if !objectType.Namespaced {
		if namespace != "" {
			writeError(w, invalidField("集群作用域对象不能带 namespace"))
			return
		}
	}
	ref := ObjectRef{Group: objectType.Group, Kind: objectType.Kind, Namespace: namespace}
	selector, failure := parseSelector(query.Get("labelSelector"))
	if failure != nil {
		writeError(w, failure)
		return
	}
	// targetApp is the reverse lookup of C-45: the endpoints that expose one
	// application. It is the same predicate the cascade deletes by, so the list
	// and the deletion touch one set.
	targetApp := query.Get("targetApp")
	if targetApp != "" && kind != "Endpoint" {
		writeError(w, invalidField("targetApp 过滤只适用于 Endpoint"))
		return
	}
	size, failure := pageSize(query.Get("limit"))
	if failure != nil {
		writeError(w, failure)
		return
	}
	last, failure := decodePageToken(query.Get("continue"), objectType, namespace, selector.String(), targetApp)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if _, failure := s.authorize(r.Context(), VerbRead, ref, nil, nil); failure != nil {
		writeError(w, failure)
		return
	}

	observed, err := s.readSource.List(r.Context(), objectType, namespace)
	if err != nil {
		s.log.Error("list failed", "kind", kind, "namespace", namespace, "error", err)
		writeError(w, internal(StageRead, "读取 "+kind+" 失败").about(ref))
		return
	}
	now := s.now()
	projections := make([]Projection, 0, len(observed))
	for _, item := range observed {
		metadata, _ := item.Object["metadata"].(map[string]any)
		if !selector.Matches(labels.Set(stringMap(metadata["labels"]))) {
			continue
		}
		if targetApp != "" && !endpoint.TargetsApp(&unstructured.Unstructured{Object: item.Object}, targetApp) {
			continue
		}
		if placeholderOf(item.Object) {
			// A placeholder is the accepted request's staging state, not a domain
			// object; the projections show only formal objects (C-13).
			continue
		}
		object := s.projectedObject(objectType, item.Object)
		masked, failure := s.maskSensitive(r.Context(), objectType.Kind, object)
		if failure != nil {
			writeError(w, failure)
			return
		}
		visible, failure := s.visible(r.Context(), refOf(masked, objectType), masked)
		if failure != nil {
			writeError(w, failure)
			return
		}
		if !visible {
			continue
		}
		if objectType.IsKernel() && objectType.Kind == "Application" {
			masked = s.ProjectUninstallObject(r.Context(), masked)
		}
		projection := newProjection(refOf(masked, objectType), masked, item.ObservedAt, now)
		projection.Sources = s.discoverySources(projection.Ref)
		projections = append(projections, projection)
	}
	sortProjections(projections)

	start, ok := pagePosition(projections, last)
	if !ok {
		writeError(w, invalidField("continue 不在本次查询的范围内，请从头读取"))
		return
	}
	end := min(start+size, len(projections))
	page := projections[start:end]
	if failure := s.attachVolumeBindings(r.Context(), page); failure != nil {
		writeError(w, failure)
		return
	}
	response := listResponse{Items: page}
	if end < len(projections) {
		response.Continue = encodePageToken(objectType, namespace, selector.String(), targetApp, page[len(page)-1].Ref.String())
	}
	writeJSON(w, http.StatusOK, response)
}

// handleGet returns one projection (C-13).
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	defer func() {
		if s.projectionLatency != nil {
			s.projectionLatency.Observe(time.Since(started))
		}
	}()
	kind := r.PathValue("kind")
	name := r.PathValue("name")
	objectType, failure := resolveType(kind, r.URL.Query().Get("apiVersion"), s.extensions)
	if failure != nil {
		writeError(w, withIdentity(failure, r.URL.Query().Get("namespace"), name))
		return
	}
	namespace, failure := readNamespace(r, objectType)
	if failure != nil {
		writeError(w, failure)
		return
	}
	ref := ObjectRef{Group: objectType.Group, Kind: objectType.Kind, Namespace: namespace, Name: name}
	if failure := s.refuseBeforeRead(r.Context(), VerbRead, ref); failure != nil {
		writeError(w, failure)
		return
	}
	observed, err := s.readSource.Get(r.Context(), objectType, namespace, name)
	if err != nil {
		writeError(w, s.readFailure(err, ref))
		return
	}
	if placeholderOf(observed.Object) {
		// A placeholder has no formal state to read; the caller sees the object
		// only through the raw collection until it materializes (C-13).
		writeError(w, notFound("对象 "+ref.String()+" 尚在受理后的执行中，没有可读的正式状态").about(ref))
		return
	}
	object := s.projectedObject(objectType, observed.Object)
	masked, failure := s.maskSensitive(r.Context(), objectType.Kind, object)
	if failure != nil {
		writeError(w, failure)
		return
	}
	// The stored object is what C-59's visibility predicate reads, so the
	// decision follows the read.
	if _, failure := s.authorize(r.Context(), VerbRead, ref, masked, nil); failure != nil {
		writeError(w, failure)
		return
	}
	if objectType.IsKernel() && objectType.Kind == "Application" {
		masked = s.ProjectUninstallObject(r.Context(), masked)
	}
	page := []Projection{newProjection(refOf(masked, objectType), masked, observed.ObservedAt, s.now())}
	if failure := s.attachVolumeBindings(r.Context(), page); failure != nil {
		writeError(w, failure)
		return
	}
	page[0].Sources = s.discoverySources(page[0].Ref)
	writeJSON(w, http.StatusOK, page[0])
}

// handleCreate writes one object idempotently: the same request submitted twice
// produces the same object and the same answer (C-12).
func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	if s.refuseWrite(w) {
		return
	}
	kind := r.PathValue("kind")
	raw, failure := decodeObjectBody(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	objectType, failure := resolveType(kind, text(raw["apiVersion"]), s.extensions)
	if failure != nil {
		writeError(w, withIdentity(failure, firstNonEmpty(nestedText(raw, "metadata", "namespace"), r.URL.Query().Get("namespace")),
			nestedText(raw, "metadata", "name")))
		return
	}
	object, failure := decodeObject(objectType, r.URL.Query().Get("namespace"), raw)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if failure := s.validateDesired(r.Context(), object); failure != nil {
		writeError(w, failure)
		return
	}
	// The executor re-verifies the original session, so this context must keep
	// the request's values; a background parent would drop the token and the
	// write would be refused as unauthenticated (KOSD-C-104).
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	isDesktop := object.Type.Group == DesktopEntryEvidenceGroup && object.Type.Kind == DesktopEntryEvidenceKind
	createMode := ""
	direct := false
	if isDesktop {
		var modeFailure *Error
		createMode, direct, modeFailure = desktopEntryCreateMode(r)
		if modeFailure != nil {
			writeError(w, modeFailure)
			return
		}
	}
	requestKey := ""
	bindingKey := ""
	if isDesktop && s.userWriteAdmission != nil {
		sessionGrant, sessionFailure := s.desktopEntrySessionGrant(ctx)
		if sessionFailure != nil {
			writeError(w, sessionFailure)
			return
		}
		sessionGrant.Extension = firstNonEmpty(sessionGrant.Extension, s.installFor(object.Type).Identifier)
		var keyFailure *Error
		requestKey, bindingKey, keyFailure = s.desktopEntryRequestKeys("create", object.Type, object.Ref, sessionGrant, "", raw, createMode)
		if keyFailure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", keyFailure))
			return
		}
		if record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, requestKey); failure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", failure))
			return
		} else if found {
			s.resumeAdmittedDesktopEntryWrite(ctx, record)
			record = s.reloadAdmittedRecord(ctx, record)
			if failure := s.ensureAdmittedCreatesReadable(ctx, []UserWriteRecord{record}); failure != nil {
				writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", failure))
				return
			}
			s.audit(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", ResultAccepted)
			writeJSON(w, http.StatusAccepted, admittedDesktopEntryResponse(record))
			return
		}
		otherMode := "direct"
		if direct {
			otherMode = ""
		}
		otherKey, otherFailure := s.desktopEntryRequestKey("create", object.Type, object.Ref, sessionGrant, "", raw, otherMode)
		if otherFailure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", otherFailure))
			return
		}
		if _, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, otherKey); failure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", failure))
			return
		} else if found {
			changed := &Error{
				Code:               CodeConflict,
				Message:            "同一创建请求的创建方式与已受理记录不同，请以原输入查回",
				Stage:              StageApply,
				Retryable:          false,
				RequiresUserAction: true,
				SideEffects:        SideEffectsNone,
			}
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "create", changed))
			return
		}
	}
	grant, failure := s.authorize(ctx, VerbCreate, object.Ref, object.Object.Object, nil)
	if failure != nil {
		writeError(w, failure)
		return
	}
	current, err := s.source.Get(ctx, object.Type, object.Ref.Namespace, object.Ref.Name)
	switch {
	case err == nil:
		if direct {
			// A direct create never adopts an occupied name: the same-path
			// retry was resolved above, so this is a new request that lost a
			// synchronous name race (KOSD-C-13, KOSD-C-105).
			actor := s.actorOfGrant(ctx, grant)
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", (&Error{
				Code:               CodeObjectExists,
				Message:            "对象 " + object.Ref.String() + " 已存在，直接创建不能复用或覆盖同名对象",
				Stage:              StageValidate,
				RequiresUserAction: true,
				SideEffects:        SideEffectsNone,
			}).about(object.Ref)))
			return
		}
		// A repeat of the same create is not a conflict, and this path never
		// rewrites the object, so the comparison keeps the markers and the
		// fields the first write materialized (C-02, C-12, C-32, C-67). The
		// owner is written from this request's grant, exactly as a first write
		// stores it: the stored value is not this session's identity, so a
		// repeat by the same session compares equal and one that would create
		// under another owner does not (C-60). It introduces no reference: the
		// references it names are the ones already stored, so C-19's rule does
		// not apply and the retry answers as the first request did.
		actor := s.actorOfGrant(ctx, grant)
		existing, failure := withStoredAttribution(object, current.Object)
		if failure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
			return
		}
		if failure := applyOwner(existing.Object, grant); failure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
			return
		}
		if failure := keepStoredMaterializedFields(existing.Object, current.Object, volumeNamesOfRaw(raw)); failure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
			return
		}
		normalized, normalizeFailure := s.normalizeChannelCredentialRevision(ctx, existing, current.Object)
		if normalizeFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", normalizeFailure))
			return
		}
		existing = normalized
		if len(changes(current.Object, existing.Object.Object)) > 0 {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", (&Error{
				Code:               CodeObjectExists,
				Message:            "对象 " + object.Ref.String() + " 已存在且期望状态不同",
				Stage:              StageValidate,
				RequiresUserAction: true,
				SideEffects:        SideEffectsNone,
			}).about(object.Ref)))
			return
		}
		s.audit(ctx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
		writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref), Idempotent: true})
		return
	case !apierrors.IsNotFound(err):
		writeError(w, s.readFailure(err, object.Ref))
		return
	}

	// The object does not exist, so this request is an install. The declared
	// volume names are materialized before the write is decided: what lands is
	// the set the ownership rule judges, in the namespace the application
	// declares (C-32, C-59, C-60). A name the decision leaves out of this
	// session's reach stops the write as a permission refusal, so the retained
	// data check below only judges names the session may use (C-122).
	added, failure := s.materializeApplicationVolumes(ctx, object.Object)
	if failure != nil {
		writeError(w, failure)
		return
	}
	grant, failure = s.authorize(ctx, VerbCreate, object.Ref, object.Object.Object, nil)
	if failure != nil {
		writeError(w, failure)
		return
	}
	actor := s.actorOfGrant(ctx, grant)
	// The decision above judged the effective set; only then are the objects
	// behind those names read for conflicts, so a refused session is never told
	// what exists (C-59, C-122). A conflict refuses the whole install.
	effective, failure := volumeNamesOfObject(object.Object)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}
	if failure := s.refuseVolumeConflicts(ctx, object.Object, explicitVolumeNames(effective, added), added); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}
	// The API is the writer of spec.owner: the seam returns the value the
	// session may create under (C-60), and a submitted value never stands.
	if failure := applyOwner(object.Object, grant); failure != nil {
		writeError(w, failure)
		return
	}
	if s.refuseFullStorage(w, ctx, object) {
		return
	}
	if failure := s.validateApplicationWrite(ctx, object.Object); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}
	if failure := s.materializeApplicationResources(ctx, object.Object); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}

	// The catalogue judges the entry before anything is written, so a withdrawn
	// capability does not freeze an object it never described (C-24, C-31).
	if failure := s.validateApplicationInstall(object.Object); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}

	// The control plane is the creator here, so this is the one place the
	// attribution marker is written; an existing object keeps its own (C-02).
	object = withCreationAttribution(object)
	// A create introduces every reference it names. The judgement reads the
	// referenced objects once, and a refused create leaves nothing behind
	// (C-97).
	if failure := s.judgeReferences(ctx, object.Object, nil); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}
	identity := planIdentity([]desiredObject{object})
	if direct {
		descriptor, resultID, prepareFailure := s.prepareDesktopEntryAdmission(ctx, object.Type, object.Ref, "create",
			grant, identity, object.Object.Object, "", "", "", false, createMode, nil)
		if prepareFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", prepareFailure))
			return
		}
		descriptor.RequestKey = requestKey
		descriptor.BindingKey = bindingKey
		lease, failure := s.admitDesktopEntryWriteDescriptor(ctx, object.Type, object.Ref, descriptor)
		if failure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
			return
		}
		if lease == nil {
			// A surface without the admission seam keeps the direct write
			// synchronous and has no result record.
			uid, created, createFailure := s.createTracked(ctx, object)
			if createFailure != nil {
				writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", createFailure))
				return
			}
			s.audit(ctx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
			if created {
				s.recordDesktopEntryOwnership(ctx, actor, grant, object, string(uid))
			}
			writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref)})
			return
		}
		if record, found, readErr := lease.Current(ctx); readErr == nil && found && record.ResultID != "" {
			resultID = record.ResultID
		}
		// The public acceptance is written after the admission and first plan
		// are durable; the formal storage call runs on the operation context so
		// the answer can return while that call is still pending (KOSD-C-105).
		opCtx, opCancel := s.operationContext(r.Context())
		stageCtx := withUserWriteLease(withUserWriteStageMeta(opCtx, stageMetaForGrant(identity, grant)), lease)
		s.audit(ctx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
		writeJSON(w, http.StatusAccepted, writeResponse{
			Accepted:   true,
			Ref:        new(object.Ref),
			ResultPath: desktopEntryResultPath(resultID),
		})
		go func() {
			defer opCancel()
			current, found, readErr := lease.Current(stageCtx)
			if readErr == nil && found && (current.FinishedAt != nil || current.Stage == UserWriteStageFailedConfirmed ||
				current.Stage == UserWriteStageFormalizationConfirmed || current.Stage == UserWriteStageOwnershipConfirmed) {
				return
			}
			if failure := s.judgeReferences(stageCtx, object.Object, nil); failure != nil {
				s.failDispatchStage(stageCtx, lease, object, "", "", failure)
				s.audit(stageCtx, actor, grant.Extension, object.Ref, "create", ResultFailed)
				return
			}
			uid, _, createFailure := s.createTracked(stageCtx, object)
			if createFailure != nil {
				s.failDispatchStage(stageCtx, lease, object, "", "", createFailure)
				s.audit(stageCtx, actor, grant.Extension, object.Ref, "create", ResultFailed)
				return
			}
			if _, err := s.settleSuccessfulUserWrite(stageCtx, lease, string(uid)); err != nil {
				s.log.Error("settle admitted direct create", "object", object.Ref.String(), "error", err)
			}
			s.audit(stageCtx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
		}()
		return
	}
	recovery := &UserWriteRecoveryPlan{
		PlanIdentity: identity,
		Object:       object.Object.Object,
		Actor:        actor,
		AccountID:    grant.AccountID,
		Role:         grant.Role,
		SessionHash:  grant.SessionHash,
		Extension:    grant.Extension,
	}
	placeholder := s.placeholderFor(object, identity)
	descriptor, _, prepareFailure := s.prepareDesktopEntryAdmission(ctx, object.Type, object.Ref, "create",
		grant, identity, placeholder.Object, "", "", "", true, "", recovery)
	if prepareFailure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", prepareFailure))
		return
	}
	descriptor.RequestKey = requestKey
	descriptor.BindingKey = bindingKey
	lease, failure := s.admitDesktopEntryWriteDescriptor(ctx, object.Type, object.Ref, descriptor)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}
	if lease != nil {
		ctx = withUserWriteLease(ctx, lease)
		ctx = withUserWriteStageMeta(ctx, stageMetaForGrant(identity, grant))
		record, found, readErr := lease.Current(ctx)
		if readErr == nil && found && (record.Stage != UserWriteStagePlaceholderIntent || record.FinishedAt != nil) {
			// A concurrent admission of the same request already owns this
			// write: do not stage or formalize the shared record a second time
			// (KOSD-C-12, KOSD-C-105).
			s.resumeAdmittedDesktopEntryWrite(ctx, record)
			record = s.reloadAdmittedRecord(ctx, record)
			if failure := s.ensureAdmittedCreatesReadable(ctx, []UserWriteRecord{record}); failure != nil {
				writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
				return
			}
			writeJSON(w, http.StatusAccepted, admittedDesktopEntryResponse(record))
			return
		}
		uid, failure := s.stagePlaceholder(ctx, object, identity)
		if failure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
			return
		}
		// The placeholder is verified readable, so the public acceptance can be
		// returned before the formalization call (KOSD-C-13, KOSD-C-105).
		opCtx, opCancel := s.operationContext(r.Context())
		stageCtx := withUserWriteLease(withUserWriteStageMeta(opCtx, stageMetaForGrant(identity, grant)), lease)
		s.audit(ctx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
		writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref)})
		go func(placeholderUID types.UID) {
			defer opCancel()
			current, found, readErr := lease.Current(stageCtx)
			if readErr == nil && found && (current.FinishedAt != nil || current.Stage == UserWriteStageFailedConfirmed) {
				return
			}
			if failure := s.judgeReferences(stageCtx, object.Object, nil); failure != nil {
				s.failCreateAtPlaceholder(stageCtx, lease, object, failure)
				s.audit(stageCtx, actor, grant.Extension, object.Ref, "create", ResultFailed)
				return
			}
			formalUID, _, formalizeFailure := s.materializePlaceholderTracked(stageCtx, object, placeholderUID)
			if formalizeFailure != nil {
				s.audit(stageCtx, actor, grant.Extension, object.Ref, "create", ResultFailed)
				return
			}
			if _, err := s.settleSuccessfulUserWrite(stageCtx, lease, string(formalUID)); err != nil {
				s.log.Error("settle admitted create ownership evidence", "object", object.Ref.String(), "error", err)
			}
			s.audit(stageCtx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
		}(uid)
		return
	}
	uid, created, failure := s.createTracked(ctx, object)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "create", failure))
		return
	}
	s.audit(ctx, actor, grant.Extension, object.Ref, "create", ResultAccepted)
	if created {
		s.recordDesktopEntryOwnership(ctx, actor, grant, object, string(uid))
	}
	writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref)})
}

// handleUpdate rewrites the client-owned fields of one object; the precondition
// keeps two writers from overwriting each other, and the API server is the one
// that judges it (C-05, C-12).
func (s *Server) handleUpdate(w http.ResponseWriter, r *http.Request) {
	if s.refuseWrite(w) {
		return
	}
	kind := r.PathValue("kind")
	name := r.PathValue("name")
	raw, failure := decodeObjectBody(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	objectType, failure := resolveType(kind, text(raw["apiVersion"]), s.extensions)
	if failure != nil {
		writeError(w, withIdentity(failure, firstNonEmpty(nestedText(raw, "metadata", "namespace"), r.URL.Query().Get("namespace")), name))
		return
	}
	namespace, failure := readNamespace(r, objectType)
	if failure != nil {
		writeError(w, failure)
		return
	}
	object, failure := decodeObject(objectType, namespace, raw)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if object.Ref.Name != name {
		writeError(w, invalidField("请求体的 metadata.name 与请求路径不一致").about(object.Ref))
		return
	}
	if failure := s.validateDesired(r.Context(), object); failure != nil {
		writeError(w, failure)
		return
	}
	// The executor re-verifies the original session, so this context must keep
	// the request's values (KOSD-C-104).
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	precondition := r.Header.Get("If-Match")
	if precondition == "" {
		precondition = nestedText(raw, "metadata", "resourceVersion")
	}
	requestKey := ""
	bindingKey := ""
	preLookedUp := false
	if object.Type.Group == DesktopEntryEvidenceGroup && object.Type.Kind == DesktopEntryEvidenceKind && s.userWriteAdmission != nil {
		sessionGrant, sessionFailure := s.desktopEntrySessionGrant(ctx)
		if sessionFailure != nil {
			writeError(w, sessionFailure)
			return
		}
		sessionGrant.Extension = firstNonEmpty(sessionGrant.Extension, s.installFor(object.Type).Identifier)
		key, bound, keyFailure := s.desktopEntryRequestKeys("update", object.Type, object.Ref, sessionGrant, precondition, raw, "")
		if keyFailure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "update", keyFailure))
			return
		}
		requestKey, bindingKey = key, bound
		preLookedUp = true
		if record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, requestKey); failure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "update", failure))
			return
		} else if found {
			s.resumeAdmittedDesktopEntryWrite(ctx, record)
			s.audit(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, object.Ref, "update", ResultAccepted)
			writeJSON(w, http.StatusAccepted, admittedDesktopEntryResponse(record))
			return
		}
	}

	current, err := s.source.Get(ctx, object.Type, namespace, name)
	if err != nil {
		writeError(w, s.readFailure(err, object.Ref))
		return
	}
	if failure := s.mergeStoredApplicationResources(ctx, object.Object.Object, current.Object); failure != nil {
		writeError(w, failure)
		return
	}
	if failure := mergeStoredApplicationVolumes(object.Object, current.Object); failure != nil {
		writeError(w, failure)
		return
	}
	// Ownership is a fact of the stored object, so the decision follows the
	// read (C-59, C-60).
	grant, failure := s.authorize(r.Context(), VerbUpdate, object.Ref, object.Object.Object, current.Object)
	if failure != nil {
		writeError(w, failure)
		return
	}
	actor := s.actorOfGrant(r.Context(), grant)
	if failure := applyOwner(object.Object, grant); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	if failure := s.validateApplicationWrite(ctx, object.Object); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	if failure := validateEndpointUpdate(current.Object, object); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	// An update never changes attribution: the markers the creator or the user
	// wrote stay, and an unmanaged object does not gain one (C-02).
	object, failure = withStoredAttribution(object, current.Object)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	normalized, normalizeFailure := s.normalizeChannelCredentialRevision(ctx, object, current.Object)
	if normalizeFailure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", normalizeFailure))
		return
	}
	object = normalized
	if object.Type.Group == DesktopEntryEvidenceGroup && object.Type.Kind == DesktopEntryEvidenceKind {
		key, bound, keyFailure := s.desktopEntryRequestKeys("update", object.Type, object.Ref, grant, precondition, raw, "")
		if keyFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", keyFailure))
			return
		}
		if !preLookedUp || key != requestKey {
			if record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, key); failure != nil {
				writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
				return
			} else if found {
				s.resumeAdmittedDesktopEntryWrite(ctx, record)
				record = s.reloadAdmittedRecord(ctx, record)
				s.audit(ctx, actor, grant.Extension, object.Ref, "update", ResultAccepted)
				writeJSON(w, http.StatusAccepted, admittedDesktopEntryResponse(record))
				return
			}
		}
		requestKey, bindingKey = key, bound
	}
	if len(changes(current.Object, object.Object.Object)) == 0 {
		resultID, idFailure := newResultID()
		if idFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", &Error{
				Code: CodeWriteFailed, Message: "分配写入结果引用失败", Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
			}))
			return
		}
		lease, admissionFailure := s.admitDesktopEntryWriteDescriptor(ctx, object.Type, object.Ref, UserWriteDescriptor{
			Operation: "update", Type: object.Type, Ref: object.Ref, Namespace: object.Ref.Namespace,
			ResultID: resultID, AccountID: grant.AccountID, SessionHash: grant.SessionHash,
			RequestKey: requestKey, BindingKey: bindingKey,
		})
		if admissionFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", admissionFailure))
			return
		}
		resultPath, finishFailure := s.finishIdempotentDesktopEntryWrite(ctx, lease, resultID)
		if finishFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", finishFailure))
			return
		}
		s.audit(ctx, actor, grant.Extension, object.Ref, "update", ResultAccepted)
		writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref), Idempotent: true, ResultPath: resultPath})
		return
	}
	if precondition == "" {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update",
			invalidField("更新必须带 metadata.resourceVersion 或 If-Match").about(object.Ref)))
		return
	}
	if precondition != nestedText(current.Object, "metadata", "resourceVersion") {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update",
			s.conflictWith(ctx, object.Type, object.Ref,
				"对象 "+object.Ref.String()+" 已被其他写入修改，请重新读取后再提交", current.Object)))
		return
	}

	// Only the references this update introduces are judged; a retained one keeps
	// blocking the removal as before (C-19). A refused update keeps the stored
	// object and its references untouched (C-97).
	if failure := s.judgeReferences(ctx, object.Object, &unstructured.Unstructured{Object: current.Object}); failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	identity := planIdentity([]desiredObject{object})
	updated := applyDesired(&unstructured.Unstructured{Object: current.Object}, object.Object)
	updated.SetResourceVersion(precondition)
	descriptor, resultID, prepareFailure := s.prepareDesktopEntryAdmission(ctx, object.Type, object.Ref, "update",
		grant, identity, updated.Object, precondition, string(current.GetUID()), current.GetResourceVersion(), false, "", nil)
	if prepareFailure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", prepareFailure))
		return
	}
	descriptor.RequestKey = requestKey
	descriptor.BindingKey = bindingKey
	lease, failure := s.admitDesktopEntryWriteDescriptor(ctx, object.Type, object.Ref, descriptor)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	resultPath := ""
	if lease != nil {
		record, found, readErr := lease.Current(ctx)
		if readErr == nil && found && record.ResultID != "" {
			resultID = record.ResultID
		}
		resultPath = desktopEntryResultPath(resultID)
		if readErr == nil && found && (record.FinishedAt != nil || record.Stage == UserWriteStageFailedConfirmed) {
			s.audit(ctx, actor, grant.Extension, object.Ref, "update", ResultAccepted)
			writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref), ResultPath: resultPath})
			return
		}
		ctx = withUserWriteLease(ctx, lease)
		meta := stageMetaForGrant(identity, grant)
		meta.AnchorUID = string(current.GetUID())
		meta.AnchorResourceVersion = current.GetResourceVersion()
		ctx = withUserWriteStageMeta(ctx, meta)
	}
	if failure := s.update(ctx, object, precondition); failure != nil {
		if lease != nil {
			if failure.SideEffects != SideEffectsUnknown {
				s.failDispatchStage(ctx, lease, object, current.GetUID(), current.GetResourceVersion(), failure)
				s.audit(ctx, actor, grant.Extension, object.Ref, "update", ResultFailed)
			} else {
				s.audit(ctx, actor, grant.Extension, object.Ref, "update", ResultAccepted)
			}
			writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref), ResultPath: resultPath})
			return
		}
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, object.Ref, "update", failure))
		return
	}
	if lease != nil {
		if _, err := s.settleSuccessfulUserWrite(ctx, lease, string(current.GetUID())); err != nil {
			s.log.Error("settle admitted update", "object", object.Ref.String(), "error", err)
		}
	}
	s.audit(ctx, actor, grant.Extension, object.Ref, "update", ResultAccepted)
	writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(object.Ref), ResultPath: resultPath})
}

// handleDelete removes one object behind a version precondition.
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if s.refuseWrite(w) {
		return
	}
	kind := r.PathValue("kind")
	name := r.PathValue("name")
	objectType, failure := resolveType(kind, r.URL.Query().Get("apiVersion"), s.extensions)
	if failure != nil {
		writeError(w, withIdentity(failure, r.URL.Query().Get("namespace"), name))
		return
	}
	namespace, failure := readNamespace(r, objectType)
	if failure != nil {
		writeError(w, failure)
		return
	}
	ref := ObjectRef{Group: objectType.Group, Kind: objectType.Kind, Namespace: namespace, Name: name}
	// The executor re-verifies the original session, so this context must keep
	// the request's values (KOSD-C-104).
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	precondition := r.Header.Get("If-Match")
	requestKey := ""
	bindingKey := ""
	preLookedUp := false
	if objectType.Group == DesktopEntryEvidenceGroup && objectType.Kind == DesktopEntryEvidenceKind && s.userWriteAdmission != nil {
		sessionGrant, sessionFailure := s.desktopEntrySessionGrant(ctx)
		if sessionFailure != nil {
			writeError(w, sessionFailure)
			return
		}
		sessionGrant.Extension = firstNonEmpty(sessionGrant.Extension, s.installFor(objectType).Identifier)
		key, bound, keyFailure := s.desktopEntryRequestKeys("delete", objectType, ref, sessionGrant, precondition, nil, "")
		if keyFailure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, ref, "delete", keyFailure))
			return
		}
		requestKey, bindingKey = key, bound
		preLookedUp = true
		if record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, requestKey); failure != nil {
			writeError(w, s.auditFailure(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, ref, "delete", failure))
			return
		} else if found {
			s.resumeAdmittedDesktopEntryWrite(ctx, record)
			s.audit(ctx, s.actorOfGrant(ctx, sessionGrant), sessionGrant.Extension, ref, "delete", ResultAccepted)
			writeJSON(w, http.StatusAccepted, admittedDesktopEntryResponse(record))
			return
		}
	}
	current, err := s.source.Get(ctx, objectType, namespace, name)
	var stored map[string]any
	if err == nil {
		stored = current.Object
	} else if !apierrors.IsNotFound(err) {
		writeError(w, s.readFailure(err, ref))
		return
	}
	// What may be deleted is a fact of the stored object; a name that is
	// already gone is still judged by role so a Guest is refused (C-59, C-60).
	grant, failure := s.authorize(r.Context(), VerbDelete, ref, nil, stored)
	if failure != nil {
		writeError(w, failure)
		return
	}
	actor := s.actorOfGrant(r.Context(), grant)
	if objectType.Group == DesktopEntryEvidenceGroup && objectType.Kind == DesktopEntryEvidenceKind {
		key, bound, keyFailure := s.desktopEntryRequestKeys("delete", objectType, ref, grant, precondition, nil, "")
		if keyFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", keyFailure))
			return
		}
		if !preLookedUp || key != requestKey {
			if record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, key); failure != nil {
				writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", failure))
				return
			} else if found {
				s.resumeAdmittedDesktopEntryWrite(ctx, record)
				record = s.reloadAdmittedRecord(ctx, record)
				s.audit(ctx, actor, grant.Extension, ref, "delete", ResultAccepted)
				writeJSON(w, http.StatusAccepted, admittedDesktopEntryResponse(record))
				return
			}
		}
		requestKey, bindingKey = key, bound
	}
	if err != nil {
		resultID, idFailure := newResultID()
		if idFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", &Error{
				Code: CodeWriteFailed, Message: "分配写入结果引用失败", Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
			}))
			return
		}
		lease, admissionFailure := s.admitDesktopEntryWriteDescriptor(ctx, objectType, ref, UserWriteDescriptor{
			Operation: "delete", Type: objectType, Ref: ref, Namespace: namespace,
			ResultID: resultID, AccountID: grant.AccountID, SessionHash: grant.SessionHash,
			RequestKey: requestKey, BindingKey: bindingKey,
		})
		if admissionFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", admissionFailure))
			return
		}
		resultPath, finishFailure := s.finishIdempotentDesktopEntryWrite(ctx, lease, resultID)
		if finishFailure != nil {
			writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", finishFailure))
			return
		}
		s.audit(ctx, actor, grant.Extension, ref, "delete", ResultAccepted)
		writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(ref), Idempotent: true, ResultPath: resultPath})
		return
	}
	if precondition == "" {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete",
			invalidField("删除必须带 If-Match 的 resourceVersion").about(ref)))
		return
	}
	if precondition != nestedText(current.Object, "metadata", "resourceVersion") {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete",
			s.conflictWith(ctx, objectType, ref,
				"对象 "+ref.String()+" 已被其他写入修改，请重新读取后再删除", current.Object)))
		return
	}
	identity := planIdentity([]desiredObject{})
	descriptor, resultID, prepareFailure := s.prepareDesktopEntryAdmission(ctx, objectType, ref, "delete",
		grant, identity, nil, precondition, string(current.GetUID()), current.GetResourceVersion(), false, "", nil)
	if prepareFailure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", prepareFailure))
		return
	}
	descriptor.RequestKey = requestKey
	descriptor.BindingKey = bindingKey
	lease, failure := s.admitDesktopEntryWriteDescriptor(ctx, objectType, ref, descriptor)
	if failure != nil {
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", failure))
		return
	}
	resultPath := ""
	if lease != nil {
		record, found, readErr := lease.Current(ctx)
		if readErr == nil && found && record.ResultID != "" {
			resultID = record.ResultID
		}
		resultPath = desktopEntryResultPath(resultID)
		if readErr == nil && found && (record.FinishedAt != nil || record.Stage == UserWriteStageFailedConfirmed) {
			s.audit(ctx, actor, grant.Extension, ref, "delete", ResultAccepted)
			writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(ref), ResultPath: resultPath})
			return
		}
		ctx = withUserWriteLease(ctx, lease)
		meta := stageMetaForGrant(identity, grant)
		meta.AnchorUID = string(current.GetUID())
		meta.AnchorResourceVersion = current.GetResourceVersion()
		ctx = withUserWriteStageMeta(ctx, meta)
	}
	if failure := s.delete(ctx, objectType, ref, precondition); failure != nil {
		if lease != nil {
			if failure.SideEffects != SideEffectsUnknown {
				s.failDispatchStage(ctx, lease, desiredObject{Ref: ref, Type: objectType}, current.GetUID(), current.GetResourceVersion(), failure)
				s.audit(ctx, actor, grant.Extension, ref, "delete", ResultFailed)
			} else {
				s.audit(ctx, actor, grant.Extension, ref, "delete", ResultAccepted)
			}
			writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(ref), ResultPath: resultPath})
			return
		}
		writeError(w, s.auditFailure(ctx, actor, grant.Extension, ref, "delete", failure))
		return
	}
	if lease != nil {
		if _, err := s.settleSuccessfulUserWrite(ctx, lease, string(current.GetUID())); err != nil {
			s.log.Error("settle admitted delete", "object", ref.String(), "error", err)
		}
	}
	s.audit(ctx, actor, grant.Extension, ref, "delete", ResultAccepted)
	writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Ref: new(ref), ResultPath: resultPath})
}

// handlePlan answers the three deviation classes without writing anything
// (C-62). The response is the same plan an apply of the same set produces.
func (s *Server) handlePlan(w http.ResponseWriter, r *http.Request) {
	request, failure := decodeSetRequest(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	plan, _, _, failure := s.buildPlan(r.Context(), r.Context(), VerbPlan, request)
	if failure != nil {
		writeError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, planResponse{Plan: plan})
}

// handleApply accepts a desired set and carries it out. The answer is acceptance
// with the plan's object references; progress is read from the objects
// themselves and a disconnected client cannot stop the work (C-12, C-13).
func (s *Server) handleApply(w http.ResponseWriter, r *http.Request) {
	if s.refuseWrite(w) {
		return
	}
	request, failure := decodeSetRequest(r)
	if failure != nil {
		writeError(w, failure)
		return
	}
	// The seam reads the session from the request's own context, while the plan's
	// reads run on the operation context so a client that disconnects before the
	// answer is accepted cannot stop the work (C-12, C-59).
	ctx, cancel := s.operationContext(r.Context())
	preResumed := make(map[string]UserWriteRecord)
	filtered := request
	var sessionGrant Grant
	batchKey := ""
	if s.userWriteAdmission != nil {
		desktopType, hasDesktop := desktopEntryRequestType(s.extensions, request.Objects)
		if !hasDesktop && request.Scope != nil {
			candidate := ObjectType{
				Group: DesktopEntryEvidenceGroup, Version: "v1",
				Kind: DesktopEntryEvidenceKind, Resource: DesktopEntryEvidenceResource,
				Namespaced: true,
			}
			if s.installFor(candidate).UID != "" {
				desktopType, hasDesktop = candidate, true
			}
		}
		if hasDesktop {
			var sessionFailure *Error
			sessionGrant, sessionFailure = s.desktopEntrySessionGrant(ctx)
			if sessionFailure != nil {
				cancel()
				writeError(w, sessionFailure)
				return
			}
			sessionGrant.Extension = firstNonEmpty(sessionGrant.Extension, s.installFor(desktopType).Identifier)
			var keyFailure *Error
			batchKey, keyFailure = s.desktopEntryBatchKey(s.installFor(desktopType).UID, sessionGrant, request)
			if keyFailure != nil {
				cancel()
				writeError(w, keyFailure)
				return
			}
			if lookup, ok := s.userWriteAdmission.(UserWriteBatchLookup); ok {
				response, handled, failure := s.respondPersistedBatch(ctx, lookup, batchKey, sessionGrant)
				if failure != nil {
					cancel()
					writeError(w, failure)
					return
				}
				if handled {
					cancel()
					writeJSON(w, http.StatusAccepted, response)
					return
				}
			}
		}
		kept := make([]map[string]any, 0, len(request.Objects))
		for _, raw := range request.Objects {
			kind := text(raw["kind"])
			if kind == "" {
				kept = append(kept, raw)
				continue
			}
			objectType, typeFailure := resolveType(kind, text(raw["apiVersion"]), s.extensions)
			if typeFailure != nil || objectType.Group != DesktopEntryEvidenceGroup ||
				objectType.Kind != DesktopEntryEvidenceKind {
				kept = append(kept, raw)
				continue
			}
			// A batch resolves retries only through its own persisted batch
			// record (KOSD-C-105, KOSD-C-109). An item that also matches a
			// single-object admission is not part of this batch and must not
			// be borrowed into it.
			kept = append(kept, raw)
		}
		if len(preResumed) > 0 {
			filtered.Objects = kept
		}
	}
	plan, desired, grants, failure := s.buildPlanWith(ctx, r.Context(), VerbApply, filtered, len(preResumed) > 0 && len(filtered.Objects) == 0)
	if failure != nil {
		cancel()
		writeError(w, failure)
		return
	}
	operations := make(map[string]string, len(plan.Create)+len(plan.Update)+len(plan.Delete))
	for _, planned := range plan.Create {
		operations[planned.Ref.String()] = "create"
	}
	for _, planned := range plan.Update {
		operations[planned.Ref.String()] = "update"
	}
	for _, planned := range plan.Delete {
		operations[planned.Ref.String()] = "delete"
	}
	identity := planIdentity(desired)
	rawByRef := make(map[string]map[string]any, len(desired))
	for index, object := range desired {
		if index < len(filtered.Objects) {
			rawByRef[object.Ref.String()] = filtered.Objects[index]
		}
	}
	leases := make([]UserWriteLease, 0, len(desired)+len(plan.Delete))
	leasesByRef := make(map[string]UserWriteLease, len(desired)+len(plan.Delete))
	resumed := make([]UserWriteRecord, 0)
	resumedRefs := make(map[string]bool, len(desired)+len(plan.Delete))
	resumedByRef := make(map[string]UserWriteRecord, len(desired)+len(plan.Delete))
	releaseLeases := func() {
		for _, lease := range leases {
			s.abandonUnplannedUserWrite(ctx, lease)
		}
	}
	if failure := s.refuseFullStorageSet(ctx, desired); failure != nil {
		releaseLeases()
		cancel()
		writeError(w, failure)
		return
	}
	type pendingAdmission struct {
		objectType ObjectType
		ref        ObjectRef
		installUID string
		item       UserWriteBatchItem
	}
	pending := make([]pendingAdmission, 0, len(desired)+len(plan.Delete))
	resultPaths := make(map[string]string, len(desired)+len(plan.Delete))
	resume := func(record UserWriteRecord) {
		resumed = append(resumed, record)
		resumedRefs[record.Ref.String()] = true
		resumedByRef[record.Ref.String()] = record
		if record.ResultID != "" {
			resultPaths[record.Ref.String()] = desktopEntryResultPath(record.ResultID)
		}
	}
	for _, record := range preResumed {
		s.resumeAdmittedDesktopEntryWrite(ctx, record)
		resume(record)
	}
	queue := func(objectType ObjectType, ref ObjectRef, operation string, grant Grant, descriptor UserWriteDescriptor, resultID string) *Error {
		installUID := s.installFor(objectType).UID
		if installUID == "" {
			return unavailableWriteError("桌面写入执行路径不可用，请稍后重试")
		}
		if batchKey != "" {
			descriptor.BatchKey = batchKey
		}
		if resultID != "" {
			resultPaths[ref.String()] = desktopEntryResultPath(resultID)
		}
		pending = append(pending, pendingAdmission{
			objectType: objectType,
			ref:        ref,
			installUID: installUID,
			item:       UserWriteBatchItem{Namespace: ref.Namespace, Descriptor: descriptor},
		})
		return nil
	}
	for _, object := range desired {
		if s.userWriteAdmission == nil || object.Type.Group != DesktopEntryEvidenceGroup ||
			object.Type.Kind != DesktopEntryEvidenceKind {
			continue
		}
		operation := operations[object.Ref.String()]
		grant := grants[object.Ref.String()]
		raw := rawByRef[object.Ref.String()]
		precondition := nestedText(raw, "metadata", "resourceVersion")
		likely := []string{"create", "update"}
		if operation == "update" {
			likely = []string{"update", "create"}
		}
		if batchKey == "" {
			if record, found, failure := s.desktopEntryLookupRetry(ctx, object.Type, object.Ref, grant, precondition, raw, "", likely...); failure != nil {
				releaseLeases()
				cancel()
				writeError(w, failure)
				return
			} else if found {
				s.resumeAdmittedDesktopEntryWrite(ctx, record)
				resume(record)
				continue
			}
		}
		if operation == "" {
			// The desired object is already in the requested state; it is not
			// part of this plan's writes and takes no admission or result
			// reference (KOSD-C-105).
			continue
		}
		switch operation {
		case "create":
			recovery := &UserWriteRecoveryPlan{
				PlanIdentity: identity,
				Object:       object.Object.Object,
				Actor:        s.actorOfGrant(ctx, grant),
				AccountID:    grant.AccountID,
				Role:         grant.Role,
				SessionHash:  grant.SessionHash,
				Extension:    grant.Extension,
			}
			placeholder := s.placeholderFor(object, identity)
			descriptor, resultID, prepareFailure := s.prepareDesktopEntryAdmission(ctx, object.Type, object.Ref, "create",
				grant, identity, placeholder.Object, "", "", "", true, "", recovery)
			if prepareFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, prepareFailure)
				return
			}
			requestKey, bindingKey, keyFailure := s.desktopEntryRequestKeys("create", object.Type, object.Ref, grant, precondition, raw, "")
			if keyFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, keyFailure)
				return
			}
			requestKey, bindingKey = desktopEntryBatchBinding(requestKey, bindingKey, batchKey)
			descriptor.RequestKey = requestKey
			descriptor.BindingKey = bindingKey
			if queueFailure := queue(object.Type, object.Ref, "create", grant, descriptor, resultID); queueFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, queueFailure)
				return
			}
		case "update":
			if object.stored == nil {
				continue
			}
			updated := applyDesired(object.stored, object.Object)
			updated.SetResourceVersion(object.stored.GetResourceVersion())
			descriptor, resultID, prepareFailure := s.prepareDesktopEntryAdmission(ctx, object.Type, object.Ref, "update",
				grant, identity, updated.Object, object.stored.GetResourceVersion(),
				string(object.stored.GetUID()), object.stored.GetResourceVersion(), false, "", nil)
			if prepareFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, prepareFailure)
				return
			}
			requestKey, bindingKey, keyFailure := s.desktopEntryRequestKeys("update", object.Type, object.Ref, grant, precondition, raw, "")
			if keyFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, keyFailure)
				return
			}
			requestKey, bindingKey = desktopEntryBatchBinding(requestKey, bindingKey, batchKey)
			descriptor.RequestKey = requestKey
			descriptor.BindingKey = bindingKey
			if queueFailure := queue(object.Type, object.Ref, "update", grant, descriptor, resultID); queueFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, queueFailure)
				return
			}
		}
	}
	for _, planned := range plan.Delete {
		if s.userWriteAdmission == nil || planned.objectType.Group != DesktopEntryEvidenceGroup ||
			planned.objectType.Kind != DesktopEntryEvidenceKind {
			continue
		}
		grant := grants[planned.Ref.String()]
		if batchKey == "" {
			if record, found, failure := s.desktopEntryLookupRetry(ctx, planned.objectType, planned.Ref, grant, "", nil, "", "delete"); failure != nil {
				releaseLeases()
				cancel()
				writeError(w, failure)
				return
			} else if found {
				s.resumeAdmittedDesktopEntryWrite(ctx, record)
				resume(record)
				continue
			}
		}
		current, err := s.authoritativeGet(ctx, planned.objectType, planned.Ref)
		if err != nil && !apierrors.IsNotFound(err) {
			releaseLeases()
			cancel()
			writeError(w, s.readFailure(err, planned.Ref))
			return
		}
		if err == nil {
			descriptor, resultID, prepareFailure := s.prepareDesktopEntryAdmission(ctx, planned.objectType, planned.Ref, "delete",
				grant, identity, nil, current.GetResourceVersion(),
				string(current.GetUID()), current.GetResourceVersion(), false, "", nil)
			if prepareFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, prepareFailure)
				return
			}
			requestKey, bindingKey, keyFailure := s.desktopEntryRequestKeys("delete", planned.objectType, planned.Ref, grant, "", nil, "")
			if keyFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, keyFailure)
				return
			}
			requestKey, bindingKey = desktopEntryBatchBinding(requestKey, bindingKey, batchKey)
			descriptor.RequestKey = requestKey
			descriptor.BindingKey = bindingKey
			if queueFailure := queue(planned.objectType, planned.Ref, "delete", grant, descriptor, resultID); queueFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, queueFailure)
				return
			}
		} else {
			resultID, idFailure := newResultID()
			if idFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, &Error{Code: CodeWriteFailed, Message: "分配写入结果引用失败", Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone})
				return
			}
			requestKey, bindingKey, keyFailure := s.desktopEntryRequestKeys("delete", planned.objectType, planned.Ref, grant, "", nil, "")
			if keyFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, keyFailure)
				return
			}
			requestKey, bindingKey = desktopEntryBatchBinding(requestKey, bindingKey, batchKey)
			if queueFailure := queue(planned.objectType, planned.Ref, "delete", grant, UserWriteDescriptor{
				Operation: "delete", Type: planned.objectType, Ref: planned.Ref,
				Namespace: planned.Ref.Namespace, ResultID: resultID,
				AccountID: grant.AccountID, SessionHash: grant.SessionHash,
				RequestKey: requestKey, BindingKey: bindingKey,
			}, resultID); queueFailure != nil {
				releaseLeases()
				cancel()
				writeError(w, queueFailure)
				return
			}
		}
	}
	reconcileResumedPlan(plan, resumedByRef)
	for index := range plan.Create {
		plan.Create[index].ResultPath = resultPaths[plan.Create[index].Ref.String()]
	}
	for index := range plan.Update {
		plan.Update[index].ResultPath = resultPaths[plan.Update[index].Ref.String()]
	}
	for index := range plan.Delete {
		plan.Delete[index].ResultPath = resultPaths[plan.Delete[index].Ref.String()]
	}
	encodedPlan, planFailure := encodeSetPlan(plan)
	if planFailure != nil {
		releaseLeases()
		cancel()
		writeError(w, planFailure)
		return
	}
	if len(pending) > 0 {
		byInstall := make(map[string][]pendingAdmission)
		installOrder := make([]string, 0)
		for _, item := range pending {
			if _, seen := byInstall[item.installUID]; !seen {
				installOrder = append(installOrder, item.installUID)
			}
			byInstall[item.installUID] = append(byInstall[item.installUID], item)
		}
		if batch, ok := s.userWriteAdmission.(UserWriteBatchPlanAdmission); ok && batchKey != "" && len(installOrder) == 1 {
			group := byInstall[installOrder[0]]
			items := make([]UserWriteBatchItem, 0, len(group))
			for _, item := range group {
				items = append(items, item.item)
			}
			admitted, ok, err := batch.BeginUserWriteBatch(ctx, UserWriteBatchDescriptor{
				Key: batchKey, InstallationUID: installOrder[0],
				AccountID: sessionGrant.AccountID, SessionHash: sessionGrant.SessionHash,
				Plan: encodedPlan, Items: items,
			})
			if err != nil {
				if errors.Is(err, ErrUserWriteModeConflict) {
					cancel()
					writeError(w, (&Error{
						Code:               CodeConflict,
						Message:            "同一创建请求已受理为另一种创建方式，请以原输入查回",
						Stage:              StageApply,
						Retryable:          false,
						RequiresUserAction: true,
						SideEffects:        SideEffectsNone,
					}).about(group[0].ref))
					return
				}
				if errors.Is(err, ErrUserWriteAlreadyAdmitted) {
					if lookup, supported := s.userWriteAdmission.(UserWriteBatchLookup); supported {
						if response, handled, failure := s.respondPersistedBatch(ctx, lookup, batchKey, sessionGrant); failure != nil {
							cancel()
							writeError(w, failure)
							return
						} else if handled {
							cancel()
							writeJSON(w, http.StatusAccepted, response)
							return
						}
					}
					cancel()
					writeError(w, pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回"))
					return
				}
				recovered := make([]UserWriteRecord, 0, len(group))
				missing := 0
				var lookupFailure *Error
				for _, item := range group {
					if item.item.Descriptor.RequestKey == "" {
						lookupFailure = pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回")
						break
					}
					record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, item.item.Descriptor.RequestKey)
					if failure != nil {
						lookupFailure = failure
						break
					}
					if !found {
						missing++
						continue
					}
					recovered = append(recovered, record)
				}
				if lookupFailure != nil {
					cancel()
					writeError(w, lookupFailure)
					return
				}
				if len(recovered) == len(group) {
					for _, record := range recovered {
						s.resumeAdmittedDesktopEntryWrite(ctx, record)
						resume(record)
					}
				} else if missing == len(group) {
					cancel()
					writeError(w, unavailableWriteError("桌面写入执行路径不可用，请稍后重试"))
					return
				} else {
					cancel()
					writeError(w, pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回"))
					return
				}
			} else if !ok {
				cancel()
				writeError(w, &Error{
					Code: CodeDesktopEntryCutoverPending, Message: "桌面条目切换门尚未通过，暂不受理新的写入",
					Stage: StageApply, Retryable: true, RequiresUserAction: false, SideEffects: SideEffectsNone,
				})
				return
			} else {
				for index, lease := range admitted {
					if index >= len(group) || lease == nil {
						continue
					}
					leases = append(leases, lease)
					leasesByRef[group[index].ref.String()] = lease
				}
			}
		} else if batch, ok := s.userWriteAdmission.(UserWriteBatchAdmission); ok {
			for _, installUID := range installOrder {
				group := byInstall[installUID]
				items := make([]UserWriteBatchItem, 0, len(group))
				for _, item := range group {
					items = append(items, item.item)
				}
				admitted, ok, err := batch.BeginUserWrites(ctx, installUID, items)
				if err != nil {
					recovered := make([]UserWriteRecord, 0, len(group))
					missing := 0
					var lookupFailure *Error
					for _, item := range group {
						if item.item.Descriptor.RequestKey == "" {
							lookupFailure = pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回")
							break
						}
						record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, item.item.Descriptor.RequestKey)
						if failure != nil {
							lookupFailure = failure
							break
						}
						if !found {
							missing++
							continue
						}
						recovered = append(recovered, record)
					}
					if lookupFailure != nil {
						releaseLeases()
						cancel()
						writeError(w, lookupFailure)
						return
					}
					if len(recovered) == len(group) {
						for _, record := range recovered {
							s.resumeAdmittedDesktopEntryWrite(ctx, record)
							resume(record)
						}
						continue
					}
					if missing == len(group) {
						releaseLeases()
						cancel()
						writeError(w, unavailableWriteError("桌面写入执行路径不可用，请稍后重试"))
						return
					}
					releaseLeases()
					cancel()
					writeError(w, pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回"))
					return
				}
				if !ok {
					releaseLeases()
					cancel()
					writeError(w, &Error{
						Code: CodeDesktopEntryCutoverPending, Message: "桌面条目切换门尚未通过，暂不受理新的写入",
						Stage: StageApply, Retryable: true, RequiresUserAction: false, SideEffects: SideEffectsNone,
					})
					return
				}
				for index, lease := range admitted {
					if index >= len(group) || lease == nil {
						continue
					}
					leases = append(leases, lease)
					leasesByRef[group[index].ref.String()] = lease
				}
			}
		} else {
			for _, item := range pending {
				lease, failure := s.admitDesktopEntryWriteDescriptor(ctx, item.objectType, item.ref, item.item.Descriptor)
				if failure != nil {
					releaseLeases()
					cancel()
					writeError(w, failure)
					return
				}
				if lease != nil {
					leases = append(leases, lease)
					leasesByRef[item.ref.String()] = lease
				}
			}
		}
	}
	// Every admitted create's original placeholder must be authoritatively
	// readable before the batch answer claims it was accepted (KOSD-C-105).
	// A batch publishes its whole admission only after its prepare phase
	// proves every required placeholder exists (KOSD-C-104).
	if batchKey != "" {
		if len(leases) > 0 {
			if failure := s.prepareReservedBatch(ctx, batchKey, plan, desired, grants, leasesByRef, identity); failure != nil {
				cancel()
				writeError(w, failure)
				return
			}
		}
	} else if failure := s.stageAdmittedBatchPlaceholders(ctx, plan, desired, grants, leasesByRef, identity); failure != nil {
		if failure.SideEffects == SideEffectsUnknown {
			cancel()
			writeError(w, failure)
			return
		}
		for _, lease := range leases {
			record, found, readErr := lease.Current(ctx)
			if readErr != nil || !found || record.FinishedAt != nil {
				continue
			}
			s.failUserWriteStage(ctx, lease, record.Stage, record.WriteID, failure,
				desiredObject{Ref: record.Ref, Type: record.Type}, types.UID(record.PlaceholderUID), record.PlaceholderResourceVersion)
		}
		cancel()
		writeError(w, failure)
		return
	}
	if failure := s.ensureAdmittedCreatesReadable(ctx, resumed); failure != nil {
		cancel()
		writeError(w, failure)
		return
	}
	execPlan := &Plan{}
	for _, item := range plan.Create {
		if !resumedRefs[item.Ref.String()] {
			execPlan.Create = append(execPlan.Create, item)
		}
	}
	for _, item := range plan.Update {
		if !resumedRefs[item.Ref.String()] {
			execPlan.Update = append(execPlan.Update, item)
		}
	}
	for _, item := range plan.Delete {
		if !resumedRefs[item.Ref.String()] {
			execPlan.Delete = append(execPlan.Delete, item)
		}
	}
	go func() {
		defer cancel()
		defer releaseLeases()
		s.execute(ctx, execPlan, desired, grants, leasesByRef)
	}()
	writeJSON(w, http.StatusAccepted, writeResponse{Accepted: true, Plan: plan})
}

// stageAdmittedBatchPlaceholders stages every admitted batch create and
// verifies its original placeholder is authoritatively readable before the
// public acceptance (KOSD-C-105). A create that is already confirmed is only
// verified, never dispatched again.
func (s *Server) stageAdmittedBatchPlaceholders(ctx context.Context, plan *Plan, desired []desiredObject, grants map[string]Grant, leasesByRef map[string]UserWriteLease, identity string) *Error {
	byRef := make(map[string]desiredObject, len(desired))
	for _, object := range desired {
		byRef[object.Ref.String()] = object
	}
	for _, planned := range plan.Create {
		key := planned.Ref.String()
		object, ok := byRef[key]
		if !ok || object.Type.IsKernel() {
			continue
		}
		lease := leasesByRef[key]
		if lease == nil {
			continue
		}
		record, found, err := lease.Current(ctx)
		if err != nil || !found {
			return pendingWriteError("读取原占位阶段失败")
		}
		if record.FinishedAt != nil || record.Stage != UserWriteStagePlaceholderIntent {
			if !s.admittedCreateReadable(ctx, record) {
				return pendingWriteError("原占位尚未权威可读，请以原请求查回")
			}
			continue
		}
		stageCtx := withUserWriteLease(ctx, lease)
		if grant, ok := grants[key]; ok {
			stageCtx = withUserWriteStageMeta(stageCtx, stageMetaForGrant(identity, grant))
		}
		if _, failure := s.stagePlaceholder(stageCtx, object, identity); failure != nil {
			return failure
		}
	}
	return nil
}

// desktopEntryRequestType reports whether a set request names the ordinary
// DesktopEntry class and returns its resolved type.
func desktopEntryRequestType(extensions ExtensionKinds, objects []map[string]any) (ObjectType, bool) {
	for _, raw := range objects {
		kind := text(raw["kind"])
		if kind == "" {
			continue
		}
		objectType, failure := resolveType(kind, text(raw["apiVersion"]), extensions)
		if failure != nil || objectType.Group != DesktopEntryEvidenceGroup || objectType.Kind != DesktopEntryEvidenceKind {
			continue
		}
		return objectType, true
	}
	return ObjectType{}, false
}

// desktopEntryBatchKey names one original apply request so a retry reads the
// persisted whole-batch plan instead of re-planning per object (KOSD-C-105).
func (s *Server) desktopEntryBatchKey(installUID string, grant Grant, request SetRequest) (string, *Error) {
	parts := make([]string, 0, len(request.Objects))
	for _, raw := range request.Objects {
		encoded, err := json.Marshal(raw)
		if err != nil {
			return "", &Error{
				Code: CodeWriteFailed, Message: "计算桌面批量绑定失败",
				Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
			}
		}
		parts = append(parts, string(encoded))
	}
	sort.Strings(parts)
	scope := ""
	if request.Scope != nil {
		scope = request.Scope.OwnerUID
	}
	binding := struct {
		InstallationUID string   `json:"installationUid"`
		AccountID       string   `json:"accountId"`
		Actor           string   `json:"actor"`
		SessionHash     string   `json:"sessionHash"`
		Scope           string   `json:"scope,omitempty"`
		Objects         []string `json:"objects"`
	}{installUID, grant.AccountID, grant.Actor, grant.SessionHash, scope, parts}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return "", &Error{
			Code: CodeWriteFailed, Message: "计算桌面批量绑定失败",
			Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
		}
	}
	sum := sha256.Sum256(encoded)
	return "desktop-entry-batch:" + hex.EncodeToString(sum[:]), nil
}

// encodeSetPlan serializes one accepted plan for the persisted batch record.
func encodeSetPlan(plan *Plan) (string, *Error) {
	encoded, err := json.Marshal(plan)
	if err != nil {
		return "", &Error{
			Code: CodeWriteFailed, Message: "记录原批次计划失败",
			Stage: StageApply, Retryable: true, SideEffects: SideEffectsNone,
		}
	}
	return string(encoded), nil
}

// respondPersistedBatch returns the original plan and references of one
// admitted apply batch, advancing only the original admitted writes
// (KOSD-C-12, KOSD-C-105).
func (s *Server) respondPersistedBatch(ctx context.Context, lookup UserWriteBatchLookup, batchKey string, grant Grant) (writeResponse, bool, *Error) {
	batch, found, err := lookup.UserWriteBatch(ctx, batchKey)
	if err != nil {
		return writeResponse{}, false, pendingWriteError("原批次受理记录暂不可读，请以原请求查回")
	}
	if !found {
		return writeResponse{}, false, nil
	}
	if batch.InstallationUID == "" || batch.AccountID != grant.AccountID || batch.SessionHash != grant.SessionHash {
		return writeResponse{}, false, nil
	}
	records, err := lookup.UserWriteBatchWrites(ctx, batchKey)
	if err != nil {
		return writeResponse{}, false, pendingWriteError("原批次写入记录暂不可读，请以原请求查回")
	}
	switch batch.State {
	case "", UserWriteBatchAccepted:
		response, acceptedFailure := s.acceptedBatchResponse(ctx, batch, records)
		if acceptedFailure != nil {
			return writeResponse{}, true, acceptedFailure
		}
		return response, true, nil
	case UserWriteBatchPrepareFailed:
		failure := s.failBatchAndCleanup(ctx, batchKey, nil)
		if failure != nil {
			return writeResponse{}, true, failure
		}
		// Another replica published the batch; answer from the committed record.
		refreshed, found, readErr := s.readUserWriteBatch(ctx, batchKey)
		if readErr != nil || !found {
			return writeResponse{}, true, pendingWriteError("原批次受理记录暂不可读，请以原请求查回")
		}
		writes, writeErr := lookup.UserWriteBatchWrites(ctx, batchKey)
		if writeErr != nil {
			return writeResponse{}, true, pendingWriteError("原批次写入记录暂不可读，请以原请求查回")
		}
		response, acceptedFailure := s.acceptedBatchResponse(ctx, refreshed, writes)
		if acceptedFailure != nil {
			return writeResponse{}, true, acceptedFailure
		}
		s.launchBatchResume(ctx, batchKey)
		return response, true, nil
	case UserWriteBatchPreparing:
		published, failure := s.drivePersistedBatchPrepare(ctx, batch, records)
		if failure != nil {
			return writeResponse{}, true, failure
		}
		if !published {
			return writeResponse{}, true, pendingWriteError("原批次受理尚未确认，请以原请求查回")
		}
		refreshed, found, readErr := s.readUserWriteBatch(ctx, batchKey)
		if readErr != nil || !found {
			return writeResponse{}, true, pendingWriteError("原批次受理记录暂不可读，请以原请求查回")
		}
		writes, writeErr := lookup.UserWriteBatchWrites(ctx, batchKey)
		if writeErr != nil {
			return writeResponse{}, true, pendingWriteError("原批次写入记录暂不可读，请以原请求查回")
		}
		response, acceptedFailure := s.acceptedBatchResponse(ctx, refreshed, writes)
		if acceptedFailure != nil {
			return writeResponse{}, true, acceptedFailure
		}
		s.launchBatchResume(ctx, batchKey)
		return response, true, nil
	default:
		return writeResponse{}, false, nil
	}
}

// acceptedBatchResponse renders the original accepted plan and its original
// per-item references after advancing only the original admitted writes
// (KOSD-C-105).
func (s *Server) acceptedBatchResponse(ctx context.Context, batch UserWriteBatchRecord, records []UserWriteRecord) (writeResponse, *Error) {
	var plan Plan
	if err := json.Unmarshal([]byte(batch.Plan), &plan); err != nil {
		return writeResponse{}, pendingWriteError("原批次计划不可读，请以原请求查回")
	}
	refreshed := make([]UserWriteRecord, 0, len(records))
	for _, record := range records {
		s.resumeAdmittedDesktopEntryWrite(ctx, record)
		refreshed = append(refreshed, s.reloadAdmittedRecord(ctx, record))
	}
	if failure := s.ensureAdmittedCreatesReadable(ctx, refreshed); failure != nil {
		return writeResponse{}, failure
	}
	paths := make(map[string]string, len(refreshed))
	for _, record := range refreshed {
		if record.ResultID != "" {
			paths[record.Ref.String()] = desktopEntryResultPath(record.ResultID)
		}
	}
	for index := range plan.Create {
		if path, ok := paths[plan.Create[index].Ref.String()]; ok {
			plan.Create[index].ResultPath = path
		}
	}
	for index := range plan.Update {
		if path, ok := paths[plan.Update[index].Ref.String()]; ok {
			plan.Update[index].ResultPath = path
		}
	}
	for index := range plan.Delete {
		if path, ok := paths[plan.Delete[index].Ref.String()]; ok {
			plan.Delete[index].ResultPath = path
		}
	}
	return writeResponse{Accepted: true, Plan: &plan}, nil
}

// launchBatchResume drives the original accepted batch writes in the
// background with a fresh operation context, so a retry that publishes does
// not wait for a background tick to finish the formal writes (KOSD-C-105).
func (s *Server) launchBatchResume(ctx context.Context, batchKey string) {
	lookup, ok := s.userWriteAdmission.(UserWriteBatchLookup)
	if !ok {
		return
	}
	go func() {
		runCtx, cancel := s.operationContext(ctx)
		defer cancel()
		writes, err := lookup.UserWriteBatchWrites(runCtx, batchKey)
		if err != nil {
			return
		}
		for _, record := range writes {
			if _, err := s.RecoverAdmittedWrite(runCtx, record); err != nil {
				continue
			}
		}
	}()
}

// reconcileResumedPlan restores the original plan entries for retried items
// that already carry an admission, so a retry reads the original references
// instead of re-planning against current objects (KOSD-C-12, KOSD-C-13).
func reconcileResumedPlan(plan *Plan, resumed map[string]UserWriteRecord) {
	if len(resumed) == 0 {
		return
	}
	create := make([]PlannedObject, 0, len(plan.Create)+len(resumed))
	for _, item := range plan.Create {
		if _, ok := resumed[item.Ref.String()]; !ok {
			create = append(create, item)
		}
	}
	update := make([]PlannedUpdate, 0, len(plan.Update)+len(resumed))
	for _, item := range plan.Update {
		if _, ok := resumed[item.Ref.String()]; !ok {
			update = append(update, item)
		}
	}
	deleteList := make([]PlannedObject, 0, len(plan.Delete)+len(resumed))
	for _, item := range plan.Delete {
		if _, ok := resumed[item.Ref.String()]; !ok {
			deleteList = append(deleteList, item)
		}
	}
	for _, record := range resumed {
		switch record.Operation {
		case "create":
			create = append(create, PlannedObject{Ref: record.Ref, objectType: record.Type})
		case "update":
			update = append(update, PlannedUpdate{Ref: record.Ref})
		case "delete":
			deleteList = append(deleteList, PlannedObject{Ref: record.Ref, objectType: record.Type})
		}
	}
	plan.Create, plan.Update, plan.Delete = create, update, deleteList
	plan.sort()
}

// operationContext derives the context one accepted write runs on. It keeps the
// request's values -- the verified session the executor re-checks -- while a
// client that disconnects cannot stop accepted work (C-12) and the process
// shutdown still can (KOSD-C-104).
func (s *Server) operationContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), s.timeout)
	stop := context.AfterFunc(s.operations, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// create writes one object. A create whose object already holds the same
// desired state is not an error: repeating a write must converge, not fork
// (C-12).
func (s *Server) create(ctx context.Context, object desiredObject) (failure *Error) {
	unlock := s.lockChannelWrite(object.Type, object.Ref)
	defer unlock()
	_, _, failure = s.createLocked(ctx, object)
	return failure
}

// createTracked writes one object under the channel-write lock and reports its
// UID and whether this call created it (as opposed to an idempotent repeat).
func (s *Server) createTracked(ctx context.Context, object desiredObject) (createdUID types.UID, isNew bool, failure *Error) {
	unlock := s.lockChannelWrite(object.Type, object.Ref)
	defer unlock()
	return s.createLocked(ctx, object)
}

// createLocked writes one object and reports its UID and whether this call
// created it (as opposed to an idempotent repeat).
func (s *Server) createLocked(ctx context.Context, object desiredObject) (createdUID types.UID, isNew bool, failure *Error) {
	revision, restore, failure := s.commitChannelCredential(ctx, object, true)
	if failure != nil {
		return "", false, failure
	}
	if channelClass(object.Type) {
		projected, projectFailure := projectChannelCredentialRevision(object, revision)
		if projectFailure != nil {
			return "", false, s.settleChannelProjectionFailure(ctx, object, nil, revision, restore, projectFailure)
		}
		object = projected
	}
	if uid, handled, failure := s.submitExtension(ctx, VerbCreate, object.Type, object.Ref, object.Object.Object, "", "", "", true); handled {
		if failure != nil {
			return "", false, s.settleChannelProjectionFailure(ctx, object, object.Object, revision, restore, failure)
		}
		return uid, true, nil
	}
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	createdObj, err := resource.Create(ctx, object.Object, metav1.CreateOptions{})
	if err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", false, s.settleChannelProjectionFailure(ctx, object, object.Object, revision, restore,
				s.writeFailure(ctx, object.Type, err, object.Ref))
		}
		current, readErr := s.awaitObject(ctx, object.Type, object.Ref)
		if readErr != nil {
			if channelClass(object.Type) && object.HasCredential {
				return "", false, channelProjectionUnknown(object.Ref, "对象 "+object.Ref.String()+" 已存在，但渠道凭据投影结果未能确认，请重试")
			}
			// The identity already exists, which is what the request asked for; a
			// cached source that has not caught up must not turn a repeat into a
			// failure (C-12).
			s.log.Warn("created object not yet readable; accepting", "object", object.Ref.String(), "error", readErr)
			return "", false, nil
		}
		if len(changes(current.Object, object.Object.Object)) == 0 {
			if channelClass(object.Type) && !s.channelProjectionLanded(ctx, object, revision) {
				return "", false, channelProjectionUnknown(object.Ref, "对象 "+object.Ref.String()+" 已存在且与期望一致，但渠道凭据修订未能确认，请重试")
			}
			return "", false, nil
		}
		existing := (&Error{
			Code:               CodeObjectExists,
			Message:            "对象 " + object.Ref.String() + " 已存在且期望状态不同",
			Stage:              StageValidate,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(object.Ref)
		if channelClass(object.Type) {
			if err := s.restoreChannelCredential(ctx, object.Ref.Name, restore); err != nil {
				copied := *existing
				copied.SideEffects = SideEffectsUnknown
				copied.Message = "对象 " + object.Ref.String() + " 已存在，渠道凭据回滚结果未能确认，请重试"
				return "", false, &copied
			}
		}
		return "", false, existing
	}
	if createdObj == nil {
		return "", true, nil
	}
	return createdObj.GetUID(), true, nil
}

// DesktopEntry ownership evidence constants (KOSD-C-139).
const (
	DesktopEntryEvidenceGroup    = "desktop.kos.tsic.top"
	DesktopEntryEvidenceKind     = "DesktopEntry"
	DesktopEntryEvidenceResource = "desktopentries"
	DesktopEntryOwnerRecorded    = "desktop_entry_owner_recorded"
)

// recordDesktopEntryOwnership appends the ownership evidence of one confirmed
// formal DesktopEntry create. Only a successful first create whose effective
// spec.owner equals the actor carries evidence.
func (s *Server) recordDesktopEntryOwnership(ctx context.Context, actor string, grant Grant, object desiredObject, uid string) {
	if err := s.ensureOwnershipEvidence(ctx, actor, grant.AccountID, grant.Extension, object.Type, object.Ref, object.Object.Object, uid); err != nil {
		s.log.Error("record desktop entry ownership evidence", "object", object.Ref.String(), "error", err)
	}
}

// update rewrites the client-owned fields of an object. When the caller named a
// precondition, the submitted object carries that version, so a write that
// slipped in between the read and this call is refused by the API server instead
// of being overwritten (C-05).
func (s *Server) update(ctx context.Context, object desiredObject, expected string) *Error {
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	current, err := resource.Get(ctx, object.Ref.Name, metav1.GetOptions{})
	if err != nil {
		return s.writeFailure(ctx, object.Type, err, object.Ref)
	}
	_, failure := s.updateAt(ctx, object, current, expected)
	return failure
}

// updateAt rewrites the client-owned fields of one stored object version. A
// conflict on that version asks the caller to re-read and re-judge instead of
// writing a stale reference decision to a newer object (C-05, C-97).
func (s *Server) updateAt(ctx context.Context, object desiredObject, current *unstructured.Unstructured, expected string) (retry bool, failure *Error) {
	unlock := s.lockChannelWrite(object.Type, object.Ref)
	defer unlock()
	if channelClass(object.Type) && !object.HasCredential && current != nil {
		if nestedText(current.Object, "spec", "configuration", "endpoint") !=
			nestedText(object.Object.Object, "spec", "configuration", "endpoint") {
			if s.channelCredentials != nil {
				stored, _, _, known, err := s.storedChannelCredential(ctx, object.Ref.Name)
				if err != nil {
					return false, credentialStoreUnavailable(object.Ref, StageApply)
				}
				if !known || stored != "" {
					object.HasCredential, object.Credential = true, ""
				}
			}
		}
	}
	revision, restore, failure := s.commitChannelCredential(ctx, object, false)
	if failure != nil {
		return false, failure
	}
	if object.HasCredential {
		projected, projectFailure := projectChannelCredentialRevision(object, revision)
		if projectFailure != nil {
			return false, s.settleChannelProjectionFailure(ctx, object, nil, revision, restore, projectFailure)
		}
		object = projected
	} else {
		normalized, normalizeFailure := s.normalizeChannelCredentialRevision(ctx, object, current.Object)
		if normalizeFailure != nil {
			return false, normalizeFailure
		}
		object = normalized
	}
	resource := resourceOf(s.dynamic, object.Type, object.Ref.Namespace)
	updated := applyDesired(current, object.Object)
	if expected != "" {
		updated.SetResourceVersion(expected)
	}
	if _, handled, failure := s.submitExtension(ctx, VerbUpdate, object.Type, object.Ref, updated.Object, expected, "", "", true); handled {
		if failure != nil {
			return false, s.settleChannelProjectionFailure(ctx, object, updated, revision, restore, failure)
		}
		return false, nil
	}
	if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		writeFailure := s.writeFailure(ctx, object.Type, err, object.Ref)
		settled := s.settleChannelProjectionFailure(ctx, object, updated, revision, restore, writeFailure)
		if channelClass(object.Type) && settled == nil {
			return false, nil
		}
		if apierrors.IsConflict(err) {
			return true, settled
		}
		return false, settled
	}
	return false, nil
}

// delete removes one object. The version precondition makes the API server the
// judge: an update that landed since the caller read the object stops the
// delete instead of being destroyed by it (C-05).
func (s *Server) delete(ctx context.Context, object ObjectType, ref ObjectRef, expected string) *Error {
	if s.extensionClass(object) {
		// A batch delete names no version; the executor needs one, so the read
		// the control plane already holds supplies it (KOSD-C-05, KOSD-C-104).
		if expected == "" {
			current, err := s.source.Get(ctx, object, ref.Namespace, ref.Name)
			if apierrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return s.readFailure(err, ref)
			}
			expected = textIn(current.Object, "metadata", "resourceVersion")
		}
	}
	if _, handled, failure := s.submitExtension(ctx, VerbDelete, object, ref, nil, expected, "", "", true); handled {
		return failure
	}
	resource := resourceOf(s.dynamic, object, ref.Namespace)
	current, err := resource.Get(ctx, ref.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return s.writeFailure(ctx, object, err, ref)
	}
	uid := current.GetUID()
	if expected == "" {
		expected = current.GetResourceVersion()
	}
	if err := resource.Delete(ctx, ref.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &expected},
	}); err != nil && !apierrors.IsNotFound(err) {
		return s.writeFailure(ctx, object, err, ref)
	}
	return nil
}

// awaitObject re-reads an object another writer just created: a cached source
// lags behind the write, so the read is retried briefly.
func (s *Server) awaitObject(ctx context.Context, object ObjectType, ref ObjectRef) (ObservedObject, error) {
	var last error
	for attempt := 0; attempt < readRetryAttempts; attempt++ {
		observed, err := s.source.Get(ctx, object, ref.Namespace, ref.Name)
		if err == nil {
			return observed, nil
		}
		last = err
		select {
		case <-ctx.Done():
			return ObservedObject{}, ctx.Err()
		case <-time.After(readRetryDelay):
		}
	}
	return ObservedObject{}, last
}

// decide asks the seam for one request and renders a refusal as the contract's
// stable code (C-12). It records nothing, so a plan can judge the deletions it
// proposes without writing a row (C-62); an object a session may not see is
// answered as absent (C-59).
func (s *Server) decide(ctx context.Context, verb Verb, ref ObjectRef, object, current map[string]any) (Grant, *Error) {
	return s.judge(ctx, Request{Verb: verb, Ref: ref, Object: object, Current: current})
}

// judge renders one seam answer as the contract's stable code (C-12).
func (s *Server) judge(ctx context.Context, request Request) (Grant, *Error) {
	verb, ref := request.Verb, request.Ref
	grant, err := s.authorizer.Decide(ctx, request)
	if err == nil {
		return grant, nil
	}
	if errors.Is(err, ErrHidden) {
		return grant, notFound("对象 " + ref.String() + " 不存在").about(ref)
	}
	if errors.Is(err, ErrUnavailable) {
		return grant, (&Error{
			Code:               CodeServiceUnavailable,
			Message:            "无法确定该身份的有效性或授权",
			Stage:              StageAuthorize,
			Retryable:          true,
			RequiresUserAction: false,
			SideEffects:        SideEffectsNone,
		}).about(ref)
	}
	s.log.Info("request refused", "verb", string(verb), "object", ref.String(), "reason", err)
	return grant, (&Error{
		Code:               CodePermissionDenied,
		Message:            "当前身份不能对 " + ref.String() + " 执行 " + string(verb),
		Stage:              StageAuthorize,
		RequiresUserAction: true,
		SideEffects:        SideEffectsNone,
	}).about(ref)
}

// authorize judges one request of a write surface: a refused write leaves a
// record so the attempt is visible (C-14). A read records nothing, and a plan
// records nothing because it changes no row (C-62).
func (s *Server) authorize(ctx context.Context, verb Verb, ref ObjectRef, object, current map[string]any) (Grant, *Error) {
	grant, failure := s.decide(ctx, verb, ref, object, current)
	if failure != nil && changesRows(verb) {
		s.audit(ctx, s.actorOfGrant(ctx, grant), grant.Extension, ref, string(verb), ResultRejected)
	}
	return grant, failure
}

// refuseBeforeRead answers the part of a single-object read that the identity
// and the reference alone settle, before the source is consulted. An
// application token's issue-time range is part of its identity, so an
// out-of-range reference is refused whether or not the object exists; reading
// first would answer a missing one as 404 and turn the read into an existence
// oracle (KOSD-C-85, KOSD-C-86). A session has no identity-only refusal, so its
// read-after visibility rule is unchanged.
func (s *Server) refuseBeforeRead(ctx context.Context, verb Verb, ref ObjectRef) *Error {
	_, failure := s.judge(ctx, Request{Verb: verb, Ref: ref, Preauth: true})
	return failure
}

// admit answers the collection-level question a read with no named object asks:
// may this identity call the surface at all (KOSD-C-86)? A refusal fails the
// read before any item is walked, so an empty collection cannot stand in for it.
func (s *Server) admit(ctx context.Context, verb Verb, ref ObjectRef) (Grant, *Error) {
	grant, err := s.authorizer.Decide(ctx, Request{Verb: verb, Ref: ref, Admit: true})
	switch {
	case err == nil:
		return grant, nil
	case errors.Is(err, ErrUnavailable):
		return grant, (&Error{
			Code:               CodeServiceUnavailable,
			Message:            "无法确定该身份的有效性或授权",
			Stage:              StageAuthorize,
			Retryable:          true,
			RequiresUserAction: false,
			SideEffects:        SideEffectsNone,
		}).about(ref)
	default:
		if !errors.Is(err, ErrUnadmitted) {
			s.log.Info("collection read refused", "verb", string(verb), "reason", err)
		}
		return grant, (&Error{
			Code:               CodePermissionDenied,
			Message:            "当前身份不能读取该集合",
			Stage:              StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(ref)
	}
}

// changesRows reports whether a refused verb leaves an audit record: only a
// verb that would rewrite a row is recorded (C-14). The reads, including the
// event read (C-64), and the plan (C-62) record nothing.
func changesRows(verb Verb) bool {
	switch verb {
	case VerbRead, VerbEventRead, VerbPlan:
		return false
	}
	return true
}

// visible reports whether a session may see one object of a read (C-59). Only
// the hidden answer filters an object out; every other refusal fails the
// request, because it names a session that may not read the class at all.
func (s *Server) visible(ctx context.Context, ref ObjectRef, object map[string]any) (bool, *Error) {
	return s.visibleWithVerb(ctx, VerbRead, ref, object)
}

// visibleWithVerb is visible for one named read verb, so a read that carries
// its own visibility rule (C-64's event rule) is judged by the same seam.
func (s *Server) visibleWithVerb(ctx context.Context, verb Verb, ref ObjectRef, object map[string]any) (bool, *Error) {
	_, err := s.authorizer.Decide(ctx, Request{Verb: verb, Ref: ref, Object: object, Filter: true})
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, ErrHidden):
		return false, nil
	case errors.Is(err, ErrUnavailable):
		return false, (&Error{
			Code:               CodeServiceUnavailable,
			Message:            "无法确定该身份的有效性或授权",
			Stage:              StageAuthorize,
			Retryable:          true,
			RequiresUserAction: false,
			SideEffects:        SideEffectsNone,
		}).about(ref)
	default:
		s.log.Info("read refused", "object", ref.String(), "reason", err)
		return false, (&Error{
			Code:               CodePermissionDenied,
			Message:            "当前身份不能读取 " + ref.String(),
			Stage:              StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(ref)
	}
}

// readFailure turns a source error into the failure envelope. The cluster's own
// error text stays in the log: it names endpoints and subjects a browser has no
// business seeing (C-12).
func (s *Server) readFailure(err error, ref ObjectRef) *Error {
	if apierrors.IsNotFound(err) {
		return notFound("对象 " + ref.String() + " 不存在").about(ref)
	}
	s.log.Error("read failed", "object", ref.String(), "error", err)
	return internal(StageRead, "读取对象 "+ref.String()+" 失败").about(ref)
}

// conflictWith renders a conflict answer from the object the cluster holds now.
// Every 409 leaves through here, so a stored sensitive config is masked wherever
// it is read back (C-05, C-31); an object that cannot be masked is dropped
// instead of served.
func (s *Server) conflictWith(ctx context.Context, object ObjectType, ref ObjectRef, message string, current map[string]any) *Error {
	if current != nil {
		masked, failure := s.maskSensitive(ctx, object.Kind, current)
		if failure != nil {
			s.log.Warn("conflict object cannot be masked; dropping it", "object", ref.String(), "error", failure.Message)
			current = nil
		} else {
			current = masked
		}
	}
	return conflict(ref, message, current)
}

// writeFailure turns a cluster write error into the failure envelope. A conflict
// carries the object as the cluster holds it now, so the caller reconciles
// instead of repeating a blind overwrite (C-05).
func (s *Server) writeFailure(ctx context.Context, object ObjectType, err error, ref ObjectRef) *Error {
	switch {
	case apierrors.IsConflict(err):
		s.log.Warn("write conflict", "object", ref.String(), "error", err)
		return s.conflictWith(ctx, object, ref, "对象 "+ref.String()+" 已被其他写入修改，请重新读取后再提交",
			s.currentObject(ctx, object, ref))
	case apierrors.IsInvalid(err):
		s.log.Warn("cluster rejected fields", "object", ref.String(), "error", err)
		return (&Error{
			Code:               CodeInvalidField,
			Message:            "集群拒绝了对象 " + ref.String() + " 的字段",
			Stage:              StageValidate,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}).about(ref)
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		s.log.Error("control plane may not write", "object", ref.String(), "error", err)
		return (&Error{
			Code:        CodeWriteFailed,
			Message:     "控制面没有写入对象 " + ref.String() + " 的权限，请检查控制面自身的授权",
			Stage:       StageApply,
			Retryable:   false,
			SideEffects: SideEffectsNone,
		}).about(ref)
	case referenceWebhookFailure(err):
		// The running kernel reached the admission gate and it refused the
		// call: the write did not land, and the apiserver's own status is the
		// answer. It is the gate's unavailable answer, not an unknown write
		// (C-100).
		s.log.Warn("reference admission refused the write", "object", ref.String(), "error", err)
		return (&Error{
			Code:        CodeReferenceGateUnavailable,
			Message:     "运行内核的引用准入拒绝了对象 " + ref.String() + " 的写入：" + err.Error(),
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}).about(ref)
	case indeterminate(err):
		s.log.Error("write outcome unknown", "object", ref.String(), "error", err)
		return (&Error{
			Code:        CodeWriteFailed,
			Message:     "写入对象 " + ref.String() + " 的结果未确定，请稍后重试",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsUnknown,
		}).about(ref)
	default:
		s.log.Error("write failed", "object", ref.String(), "error", err)
		return (&Error{
			Code:        CodeWriteFailed,
			Message:     "写入对象 " + ref.String() + " 失败，请稍后重试",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}).about(ref)
	}
}

// referenceWebhookFailure reports whether the running kernel's answer names the
// reference admission entry: the apiserver reached the webhook and it did not
// allow the call (C-99, C-100).
func referenceWebhookFailure(err error) bool {
	message := err.Error()
	return strings.Contains(message, "admission webhook") && strings.Contains(message, "kosd.tsic.top")
}

// indeterminate reports whether a write failure leaves the storage outcome
// unknown: the request may have reached the server even though the client saw
// an error, so no later reader can assume it did not land.
func indeterminate(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) ||
		apierrors.IsServiceUnavailable(err) || apierrors.IsInternalError(err) {
		return true
	}
	var status apierrors.APIStatus
	return !errors.As(err, &status)
}

// currentObject reads the object as the cluster holds it now; the conflict
// answer carries it (C-05).
func (s *Server) currentObject(ctx context.Context, object ObjectType, ref ObjectRef) map[string]any {
	observed, err := s.source.Get(ctx, object, ref.Namespace, ref.Name)
	if err != nil {
		s.log.Debug("conflict object unreadable", "object", ref.String(), "error", err)
		return nil
	}
	return observed.Object
}

// writeResponse answers a write with acceptance and the object reference; it
// never claims completion (C-13).
type writeResponse struct {
	// Accepted is always true: a write that failed is an error response.
	Accepted bool `json:"accepted"`
	// Ref identifies the object a single-object write targets; a set apply
	// names its objects through the plan instead.
	Ref *ObjectRef `json:"ref,omitempty"`
	// Idempotent tells that the desired state was already in place.
	Idempotent bool `json:"idempotent,omitempty"`
	// Plan is the diff an apply request accepted (C-62).
	Plan *Plan `json:"plan,omitempty"`
	// ResultPath is the opaque readback reference of a placeholder-free write
	// (KOSD-C-105).
	ResultPath string `json:"resultPath,omitempty"`
}

// planResponse is the answer to a plan request (C-62).
type planResponse struct {
	Plan *Plan `json:"plan"`
}

// listResponse is one page of projections.
type listResponse struct {
	Items    []Projection `json:"items"`
	Continue string       `json:"continue,omitempty"`
}

// writeJSON writes a JSON body.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// writeError writes the failure envelope (C-12).
func writeError(w http.ResponseWriter, failure *Error) {
	writeJSON(w, failure.status(), map[string]any{"error": failure})
}

// WriteError writes the failure envelope for a surface outside this package
// (C-12). The status follows the code, so callers never invent their own.
func WriteError(w http.ResponseWriter, failure *Error) {
	writeError(w, failure)
}

// withIdentity completes a resolution failure with the object the request names,
// so the failure envelope still identifies it (C-12).
func withIdentity(failure *Error, namespace, name string) *Error {
	if failure == nil || failure.Object == nil {
		return failure
	}
	if namespace == "" && name == "" {
		return failure
	}
	ref := *failure.Object
	if ref.Namespace == "" {
		ref.Namespace = namespace
	}
	if ref.Name == "" {
		ref.Name = name
	}
	failure.Object = &ref
	return failure
}

// firstNonEmpty returns the first value that is not empty.
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// decodeObjectBody reads one object manifest as generic JSON.
func decodeObjectBody(r *http.Request) (map[string]any, *Error) {
	object := map[string]any{}
	if failure := decodeBody(r, false, &object); failure != nil {
		return nil, failure
	}
	if object == nil {
		return nil, invalid("请求体必须是 JSON 对象")
	}
	return object, nil
}

// decodeSetRequest reads a plan or apply body.
func decodeSetRequest(r *http.Request) (SetRequest, *Error) {
	request := SetRequest{}
	if failure := decodeBody(r, true, &request); failure != nil {
		return SetRequest{}, failure
	}
	return request, nil
}

// decodeBody reads a bounded JSON body, rejecting unknown fields when the target
// is the request envelope rather than an object.
func decodeBody(r *http.Request, strict bool, target any) *Error {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return invalid("读取请求体失败")
	}
	if len(body) > maxBodyBytes {
		return invalid("请求体超过 1 MiB")
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return invalid("请求体不能为空")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if strict {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(target); err != nil {
		return invalid("请求体不是合法的 JSON 对象：" + err.Error())
	}
	return nil
}

// readNamespace reads the namespace parameter of the resolved class.
func readNamespace(r *http.Request, object ObjectType) (string, *Error) {
	namespace := r.URL.Query().Get("namespace")
	if !object.Namespaced {
		if namespace != "" {
			return "", invalidField("集群作用域对象不能带 namespace")
		}
		return "", nil
	}
	if namespace == "" {
		return "", invalidField("命名空间作用域对象必须给出 namespace 参数")
	}
	return namespace, nil
}

// stringMap converts a raw labels map for selector matching.
func stringMap(value any) map[string]string {
	source, _ := value.(map[string]any)
	converted := make(map[string]string, len(source))
	for key, item := range source {
		if parsed, ok := item.(string); ok {
			converted[key] = parsed
		}
	}
	return converted
}
