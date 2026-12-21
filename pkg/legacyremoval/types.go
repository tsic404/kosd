// Package legacyremoval implements the KOSD-C-104 trusted-entry seam for
// anonymous legacy DesktopEntry removal (KOSD-C-128, KOSD-C-132 to KOSD-C-139).
package legacyremoval

import (
	"context"
	"errors"
	"time"

	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// Frozen public routes (KOSD-C-132).
const (
	SelectionsPath = "/api/v1/desktop-entries/legacy-removal/selections:read"
	ExchangePath   = "/api/v1/desktop-entries/legacy-removal/handles:exchange"
	RequestsPath   = "/api/v1/desktop-entries/legacy-removal/requests"
	RequestPrefix  = "/api/v1/desktop-entries/legacy-removal/requests/"
)

// Frozen object class and evidence names (KOSD-C-138, KOSD-C-139).
const (
	DesktopEntryGroup    = "desktop.kos.tsic.top"
	DesktopEntryKind     = "DesktopEntry"
	DesktopEntryResource = "desktopentries"

	PlaceholderPrefix      = "legacy-removal-"
	PlaceholderLabel       = "kos.tsic.top/write-placeholder"
	WriteOperationLabel    = "kos.tsic.top/write-operation"
	WriteOperationRemoval  = "legacy-removal"
	WriteSuccessAnnotation = "kos.tsic.top/write-success"
	WriteFailureAnnotation = "kos.tsic.top/write-failure"

	CleanupStateLegacyUnverifiable = "legacy_unverifiable"

	OperationDelete = "delete"

	CredentialKindToken  = "token"
	CredentialKindHandle = "handle"

	// InventoryPath is the private mTLS HTTPS 8443 endpoint the independent
	// controller serves (KOSD-C-128).
	InventoryPath = "/internal/v1/desktop-entry/inventory:query"

	GatePending           = "pending"
	GatePassed            = "passed"
	GateSourceUnavailable = "source_unavailable"
)

// Credential lifetime and request bounds (KOSD-C-128, KOSD-C-133).
const (
	CredentialTTL     = 5 * time.Minute
	MaxRequestBytes   = 64 << 10
	MaxRequestIDBytes = 64
)

// Public action stages (KOSD-C-135).
const (
	StageSelect       = "select"
	StageExchange     = "exchange"
	StageSubmit       = "submit"
	StageResult       = "result"
	StageValidate     = "validate"
	StageAuthenticate = "authenticate"
	StageExecute      = "execute"
)

// Stable error codes (KOSD-C-135, KOSD-C-138).
const (
	CodeInvalidRequest        = "invalid_request"
	CodeMethodNotAllowed      = "method_not_allowed"
	CodeUnauthenticated       = "unauthenticated"
	CodeForbidden             = "legacy_removal_forbidden"
	CodeTargetChanged         = "legacy_removal_target_changed"
	CodeCredentialExpired     = "legacy_removal_credential_expired"
	CodeCredentialConsumed    = "legacy_removal_credential_consumed"
	CodeCredentialRevoked     = "legacy_removal_credential_revoked"
	CodeCutoverPending        = "desktop_entry_cutover_pending"
	CodeSourceUnavailable     = "desktop_entry_source_unavailable"
	CodeAuthorizationUnknown  = "legacy_removal_authorization_unavailable"
	CodeExtensionWriteUnavail = "extension_write_unavailable"
	CodeAcceptanceUnknown     = "legacy_removal_acceptance_unknown"
	CodeInternal              = "internal"
)

// Side-effect labels (KOSD-C-135).
const (
	SideEffectsNone    = "none"
	SideEffectsUnknown = "unknown"
)

// Terminal states (KOSD-C-134).
const (
	StateAccepted  = "accepted"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
)

// ErrorBody is the KOSD-C-135 error envelope member.
type ErrorBody struct {
	Code               string `json:"code"`
	Message            string `json:"message"`
	Stage              string `json:"stage"`
	ObjectRef          any    `json:"objectRef"`
	Retryable          bool   `json:"retryable"`
	RequiresUserAction bool   `json:"requires_user_action"`
	SideEffects        string `json:"sideEffects"`
}

// ErrorEnvelope wraps one public failure.
type ErrorEnvelope struct {
	Error ErrorBody `json:"error"`
}

// Result is the KOSD-C-134 result object. Error appears only on a failed
// terminal state.
type Result struct {
	RequestID  string     `json:"requestId"`
	ResultPath string     `json:"resultPath"`
	ObservedAt string     `json:"observedAt"`
	State      string     `json:"state"`
	Error      *ErrorBody `json:"error,omitempty"`
}

// ApplicationRef is the six-key DesktopEntry reference (KOSD-C-128).
type ApplicationRef struct {
	Group           *string `json:"group"`
	Kind            *string `json:"kind"`
	Namespace       *string `json:"namespace"`
	Name            *string `json:"name"`
	UID             *string `json:"uid"`
	ResourceVersion *string `json:"resourceVersion"`
}

// DesktopEntry is one authoritative stored DesktopEntry.
type DesktopEntry struct {
	Namespace       string
	Name            string
	UID             string
	ResourceVersion string
	Owner           string
	CleanupState    string
	ApplicationRef  *ApplicationRef
	Labels          map[string]string
	Annotations     map[string]string
	Spec            map[string]any
	Status          map[string]any
	SpecApplication map[string]any
	Exists          bool
}

// Application is one authoritative visible Application.
type Application struct {
	Namespace       string
	Name            string
	UID             string
	ResourceVersion string
	Visible         bool
}

// Installation identifies the current install instance and its approved
// DesktopEntry delete namespaces (KOSD-C-128, KOSD-C-139).
type Installation struct {
	UID                      string
	Declaration              string
	Extension                string
	ApprovedDeleteNamespaces []string
	ReadableNamespaces       []string
}

// Binding is the exact immutable binding of one token or handle (KOSD-C-104).
type Binding struct {
	InstallationUID       string
	Declaration           string
	SessionHash           string
	Username              string
	AccountID             string
	Operation             string
	Namespace             string
	Resource              string
	Name                  string
	TargetUID             string
	TargetResourceVersion string
	ApplicationGroup      string
	ApplicationKind       string
	ApplicationNamespace  string
	ApplicationName       string
	ApplicationUID        string
	ApplicationVersion    string
}

// OwnershipEvidence is one stored DesktopEntry ownership audit record.
type OwnershipEvidence struct {
	Actor          string
	ActorAccountID string
	ObjectUID      string
	Group          string
	Resource       string
	Namespace      string
	Name           string
	Verb           string
	Result         string
}

// SessionIdentity is the verified original console session.
type SessionIdentity struct {
	Username    string
	AccountID   string
	Role        string
	Hash        string
	CookieValue string `json:"-"`
}

// ExecutionBinding carries the verified session and the exact install
// instance the executor re-verifies before carrying out one bound write
// (KOSD-C-103, KOSD-C-104).
type ExecutionBinding struct {
	Session         SessionIdentity
	InstallationUID string
	Extension       string
	Declaration     string
}

// Sessions resolves the original console session cookie (KOSD-C-136).
type Sessions interface {
	AuthenticateCookie(ctx context.Context, value string) (identity.Session, error)
}

// Catalog reads the authoritative installation, entries, applications and
// ownership evidence (KOSD-C-128, KOSD-C-139).
type Catalog interface {
	Installation(ctx context.Context) (Installation, error)
	ListDesktopEntries(ctx context.Context, namespaces []string) ([]DesktopEntry, error)
	ReadDesktopEntry(ctx context.Context, namespace, name string) (DesktopEntry, bool, error)
	FindApplication(ctx context.Context, session SessionIdentity, uid string) (Application, bool, error)
	OwnershipEvidence(ctx context.Context, uid string) ([]OwnershipEvidence, error)
	EntryWrite(ctx context.Context, session SessionIdentity) (bool, error)
	Role(ctx context.Context, session SessionIdentity) (write.Role, error)
}

// Executor sentinels distinguish a confirmed pre-dispatch failure from an
// ambiguous transport error (KOSD-C-138).
var (
	ErrPlaceholderNameTaken = errors.New("legacyremoval: placeholder name is taken")
	ErrExecutorUnavailable  = errors.New("legacyremoval: executor refused the placeholder write")
	// ErrPlaceholderOutcomeUnknown marks a placeholder create whose request was
	// submitted and whose storage answer was lost; the reservation must be kept
	// for an original-ID readback instead of released (KOSD-C-138).
	ErrPlaceholderOutcomeUnknown = errors.New("legacyremoval: placeholder create outcome unknown")
)

// DesktopEntryOwnerRecorded is the KOSD-C-139 ownership audit verb.
const DesktopEntryOwnerRecorded = "desktop_entry_owner_recorded"

// AcceptedResult is the KOSD-C-139 evidence result value.
const AcceptedResult = "accepted"

// Failure codes an executor may record on a failed placeholder (KOSD-C-138).
const (
	FailureForbidden        = CodeForbidden
	FailureTargetChanged    = CodeTargetChanged
	FailureWriteUnavailable = CodeExtensionWriteUnavail
)

// RecoverDeleteOutcome is an optional Executor capability used to recover
// same-dispatch storage evidence after a lost response without re-sending
// the delete (KOSD-C-138).
type RecoverDeleteOutcome interface {
	RecoverDeleteOutcome(ctx context.Context, bind ExecutionBinding, namespace, name, uid, resourceVersion, dispatchEvidence string) (DeleteOutcome, bool, error)
}

// ExecutorObject is one object as the KOSD-C-103 user write executor reads
// or writes it (KOSD-C-138).
type ExecutorObject struct {
	Namespace       string
	Name            string
	UID             string
	ResourceVersion string
	Labels          map[string]string
	Annotations     map[string]string
	Spec            map[string]any
}

// DeleteOutcome classifies one executor delete answer.
type DeleteOutcome string

const (
	DeleteSucceeded     DeleteOutcome = "deleted"
	DeleteForbidden     DeleteOutcome = "forbidden"
	DeleteTargetChanged DeleteOutcome = "target_changed"
	DeleteUnavailable   DeleteOutcome = "unavailable"
	DeleteUnknown       DeleteOutcome = "unknown"
)

// Executor is the KOSD-C-103 user write executor seam for KOSD-C-138:
// placeholder create/read, exact UID/version delete and terminal annotation.
type Executor interface {
	CreatePlaceholder(ctx context.Context, bind ExecutionBinding, namespace, name string) (string, error)
	DeleteTarget(ctx context.Context, bind ExecutionBinding, namespace, name, uid, resourceVersion, dispatchEvidence string) (DeleteOutcome, error)
	WriteTerminal(ctx context.Context, bind ExecutionBinding, namespace, name, uid, resourceVersion, annotation, value string) error
	ReclaimPlaceholder(ctx context.Context, bind ExecutionBinding, namespace, name, uid, resourceVersion string) error
}

// GateVerdict is the switch gate judgement of one namespace.
type GateVerdict struct {
	State string
	Epoch int64
	// Open opens admission for the same closed epoch after verification ends.
	Open func(context.Context) error
	// Release ends the in-flight admission round without opening it; the
	// caller uses it when the request's verification did not complete
	// (KOSD-C-128).
	Release func()
}

// Authority source errors distinguish a refusal from an unavailable check
// (KOSD-C-104, KOSD-C-134).
var (
	ErrAuthorityUnavailable = errors.New("legacyremoval: authorization source unavailable")
	ErrAuthorityDenied      = errors.New("legacyremoval: authorization denied")
)

// Gate supplies the KOSD-C-128 cutover gate verdict for one namespace.
type Gate interface {
	Evaluate(ctx context.Context, namespace string) (GateVerdict, error)
}

// InventoryFence is the writeFence object of one internal query (KOSD-C-128).
type InventoryFence struct {
	Epoch               string  `json:"epoch"`
	State               string  `json:"state"`
	PreviousOpenedEpoch *string `json:"previousOpenedEpoch"`
}

// InventoryQuery is the internal inventory query body (KOSD-C-128).
type InventoryQuery struct {
	RequestID       string         `json:"requestId"`
	InstallationUID string         `json:"installationUID"`
	Namespace       string         `json:"namespace"`
	WriteFence      InventoryFence `json:"writeFence"`
}

// InventoryRef is the six-key applicationRef of one formal entry.
type InventoryRef struct {
	Group           *string `json:"group"`
	Kind            *string `json:"kind"`
	Namespace       *string `json:"namespace"`
	Name            *string `json:"name"`
	UID             *string `json:"uid"`
	ResourceVersion *string `json:"resourceVersion"`
}

// InventoryObject is one retained formal entry in the final snapshot.
type InventoryObject struct {
	UID             string        `json:"uid"`
	ResourceVersion string        `json:"resourceVersion"`
	Name            string        `json:"name"`
	Owner           *string       `json:"owner"`
	CleanupState    *string       `json:"cleanupState"`
	ApplicationRef  *InventoryRef `json:"applicationRef"`
}

// InventoryResponse is the validated internal inventory answer (KOSD-C-128).
type InventoryResponse struct {
	RequestID               string            `json:"requestId"`
	InstallationUID         string            `json:"installationUID"`
	Namespace               string            `json:"namespace"`
	FenceEpoch              string            `json:"fenceEpoch"`
	GateState               string            `json:"gateState"`
	InventoryRevision       string            `json:"inventoryRevision"`
	SnapshotResourceVersion *string           `json:"snapshotResourceVersion"`
	ReasonCode              *string           `json:"reasonCode"`
	Objects                 []InventoryObject `json:"objects"`
}

// InventoryClient drives the independent controller's private inventory
// query (KOSD-C-128).
type InventoryClient interface {
	Query(ctx context.Context, query InventoryQuery) (InventoryResponse, error)
}

// ConsoleOrigin is a validated KOSD_CONSOLE_ORIGIN deployment value.
type ConsoleOrigin struct {
	raw string
}

// ParseConsoleOrigin validates one KOSD_CONSOLE_ORIGIN value (KOSD-C-137).
// An empty value leaves the trusted-entry seam unconfigured; any other value
// must be the canonical browser serialization of one HTTPS origin.
func ParseConsoleOrigin(raw string) (ConsoleOrigin, error) {
	canonical, err := identity.ParseConsoleOrigin(raw)
	if err != nil {
		return ConsoleOrigin{}, err
	}
	if canonical == "" {
		return ConsoleOrigin{}, nil
	}
	return ConsoleOrigin{raw: canonical}, nil
}

// Configured reports whether KOSD_CONSOLE_ORIGIN was set.
func (o ConsoleOrigin) Configured() bool { return o.raw != "" }

// OriginHeader reports the exact header value a POST must carry.
func (o ConsoleOrigin) OriginHeader() string { return o.raw }

// identitySession adapts an identity session into the trusted-entry view.
func identitySession(session identity.Session) SessionIdentity {
	return SessionIdentity{
		Username:  session.Username,
		AccountID: session.AccountID,
		Role:      string(session.Role),
		Hash:      session.TokenHash(),
	}
}
