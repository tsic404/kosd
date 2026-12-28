package controlplane

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
)

// ExtensionExecutorIdentity is the service account the installation binds its
// dedicated extension write grants to (ADR-048). The audit trail names it as
// the executor of an extension-class user write.
const ExtensionExecutorIdentity = "kos-extension-writer"

// WriteFailureAnnotation is the one annotation the executor writes on an
// accepted placeholder whose write reached a terminal failure (KOSD-C-105). It
// is a result, not desired state: the business spec and status stay untouched.
const WriteFailureAnnotation = "kos.tsic.top/write-failure"

// WriteFailureResultAnnotation binds the public failure reason on a
// placeholder to the one result that caused it, so recovery can prove this
// exact admission projected the annotation instead of trusting an isolated
// same-code annotation written by someone else (KOSD-C-105, KOSD-C-128).
const WriteFailureResultAnnotation = "kos.tsic.top/write-failure-result"

// WriteSuccessAnnotation is the KOSD-C-138 success terminal marker. Failure
// projection never adds a failure next to an existing success terminal.
const WriteSuccessAnnotation = "kos.tsic.top/write-success"

// Persisted stages of one admitted ordinary DesktopEntry write (KOSD-C-128).
// Each transition is a compare-and-set expecting the stage that performs it.
// ErrUserWriteModeConflict reports a concurrent create that used the same
// original binding but a different creation mode (KOSD-C-13, KOSD-C-105).
var ErrUserWriteModeConflict = errors.New("controlplane: desktop entry create mode conflict")

// ErrUserWriteAlreadyAdmitted reports that another admission won the same
// original binding first; the caller reads that original admission instead of
// admitting a second write (KOSD-C-12, KOSD-C-105).
var ErrUserWriteAlreadyAdmitted = errors.New("controlplane: desktop entry write already admitted")

const (
	UserWriteStagePlaceholderIntent      = "placeholder_intent"
	UserWriteStagePlaceholderConfirmed   = "placeholder_confirmed"
	UserWriteStageFormalizationIntent    = "formalization_intent"
	UserWriteStageFormalizationConfirmed = "formalization_confirmed"
	UserWriteStageOwnershipConfirmed     = "ownership_confirmed"
	UserWriteStageDispatchIntent         = "dispatch_intent"
	UserWriteStageDispatchConfirmed      = "dispatch_confirmed"
	UserWriteStageFailedIntent           = "failed_intent"
	UserWriteStageFinished               = "finished"
	UserWriteStageFailedConfirmed        = "failed_confirmed"
)

// ExtensionInstall identifies the install instance and declaration version a
// class belongs to. A write is bound to both, so an old instance's request
// cannot be submitted after a reinstall (KOSD-C-103, KOSD-C-104).
type ExtensionInstall struct {
	// Identifier is the extension identity.
	Identifier string
	// Component is the system component object's name.
	Component string
	// UID is the component object's identity.
	UID string
	// Declaration is the verified package digest the class was read from.
	Declaration string
}

// ExtensionInstallSource resolves the install instance of one served class.
type ExtensionInstallSource interface {
	// InstallOf returns the install the class belongs to.
	InstallOf(group, kind string) (ExtensionInstall, bool)
}

// ExtensionWrite is one user write the executor submits. The control plane
// fills it from the authorized request; the executor re-verifies every field
// (KOSD-C-104).
type ExtensionWrite struct {
	// Verb is the operation.
	Verb Verb
	// Type and Ref name the exact class and target.
	Type ObjectType
	Ref  ObjectRef
	// Extension, InstallUID and Declaration bind the write to its install.
	Extension   string
	InstallUID  string
	Declaration string
	// Executor is the executor identity the original admission bound
	// (KOSD-C-105, KOSD-C-128).
	Executor string
	// Object is the desired object for a create or update.
	Object map[string]any
	// UID pins a delete or update to the exact object identity the accepted
	// plan named (KOSD-C-105).
	UID string
	// ResourceVersion is the version precondition of an update or delete.
	ResourceVersion string
	// Placeholder is the accepted placeholder whose failure result this write
	// records; it is empty for a normal write.
	Placeholder string
	// Failure is the stable reason code a failure result records.
	Failure string
	// WriteID is the control plane's persisted identity of this admitted
	// ordinary write stage, so its terminal answer survives a process
	// replacement and the drain lease can be settled without resubmitting
	// (KOSD-C-128).
	WriteID string
	// PlaceholderUID and PlaceholderResourceVersion pin a failure result to the
	// exact accepted placeholder the stage admitted (KOSD-C-105, KOSD-C-128).
	PlaceholderUID             string
	PlaceholderResourceVersion string
	// AccountID, Username, Role and SessionHash retain the admitted binding so
	// recovery after a process replacement can replay the same stage through
	// the executor's own session verification (KOSD-C-104, KOSD-C-128).
	AccountID   string
	Username    string
	Role        string
	SessionHash string
	// Generation is the executor ledger generation the control plane permitted
	// for this stage. The executor claims only a registered row with this
	// generation (KOSD-C-105, KOSD-C-128).
	Generation int64
}

// ExtensionWriter submits extension-class writes through the installation's
// executor identity (ADR-048). A failure before the request is sent or a
// confirmed refusal reports no side effects; a request whose answer is lost
// after it was sent may already have committed and reports unknown side
// effects. No other identity is used as a fallback (KOSD-C-104, NOTIFY-C-10).
type ExtensionWriter interface {
	Submit(ctx context.Context, write ExtensionWrite) (types.UID, *Error)
}

// ExtensionWriteResult is the executor's confirmed storage answer: the
// storage-assigned UID and the version it wrote. Recovery and settlement use
// both values, never a same-name object alone (KOSD-C-105, KOSD-C-128).
type ExtensionWriteResult struct {
	UID             types.UID
	ResourceVersion string
}

// ExtensionWriteResultWriter is the executor capability that returns the
// confirmed storage version alongside the UID.
type ExtensionWriteResultWriter interface {
	SubmitResult(ctx context.Context, write ExtensionWrite) (ExtensionWriteResult, *Error)
}

// ExtensionWriteRegistrar is the optional executor capability that registers
// one stage's immutable plan in its shared ledger and returns the generation
// the control plane persists as the dispatch permit (KOSD-C-105, KOSD-C-128).
type ExtensionWriteRegistrar interface {
	RegisterWrite(ctx context.Context, write ExtensionWrite, generation int64) (int64, error)
}

// ExtensionWriteSealer atomically seals one unclaimed dispatch as never sent
// (KOSD-C-105). A sealed stage can never be claimed or called afterwards.
type ExtensionWriteSealer interface {
	SealWrite(ctx context.Context, write ExtensionWrite) (bool, error)
}

// UserWriteDispatchPermit is the optional persisted permit seam of one admitted
// write. A stage is dispatchable only after its ledger registration is verified
// and the returned generation is committed here; once committed, a missing
// ledger row is an anomaly and is never re-registered (KOSD-C-105, KOSD-C-128).
type UserWriteDispatchPermit interface {
	DispatchGeneration(ctx context.Context, writeID string) (int64, error)
	PermitDispatch(ctx context.Context, writeID string, generation int64) (bool, error)
	FailureDispatchGeneration(ctx context.Context, writeID string) (int64, error)
	PermitFailureDispatch(ctx context.Context, writeID string, generation int64) (bool, error)
}

// ExtensionWriteRecovery is an optional executor capability that returns the
// authoritative terminal answer already recorded for one admitted write ID
// (KOSD-C-128). found is false when the executor has no retained answer.
type ExtensionWriteRecovery interface {
	RecoverWrite(ctx context.Context, write ExtensionWrite) (types.UID, *Error, bool)
}

// ExtensionWriteResultRecovery distinguishes a retained answer, a genuinely
// absent key and an unreadable outcome store. err is non-nil only when the
// answer could not be read, which never permits resubmission.
type ExtensionWriteResultRecovery interface {
	RecoverWriteResult(ctx context.Context, write ExtensionWrite) (ExtensionWriteResult, *Error, bool, error)
}

// Explicit executor claim states (KOSD-C-105, KOSD-C-128). A missing record
// means unclaimed and safe to submit with the same dispatch ID; sealed means
// the claim was cancelled before storage was called; claimed means storage may
// have run and must never be resubmitted; confirmed carries a final answer.
const (
	WriteRecoveryUnclaimed = "unclaimed"
	WriteRecoverySealed    = "sealed"
	WriteRecoveryClaimed   = "claimed"
	WriteRecoveryConfirmed = "confirmed"
)

// ExtensionWriteRecoveryState is one explicit executor outcome query answer.
// An error from the recovery call always means the evidence is unreadable and
// never authorizes a resubmission.
type ExtensionWriteRecoveryState struct {
	State           string
	UID             types.UID
	ResourceVersion string
	Failure         *Error
}

// ExtensionWriteStateRecovery exposes the four claim states separately.
type ExtensionWriteStateRecovery interface {
	RecoverWriteState(ctx context.Context, write ExtensionWrite) (ExtensionWriteRecoveryState, error)
}

// OwnershipRecorder appends and reads back the confirmed ownership evidence of
// a formal DesktopEntry first write (KOSD-C-139). A nil recorder records
// nothing.
type OwnershipRecorder interface {
	RecordOwnership(ctx context.Context, record AuditRecord) error
	OwnershipEvidence(ctx context.Context, uid string) ([]AuditRecord, error)
}

// UserWriteLease drives one admitted ordinary DesktopEntry write through its
// persisted stages. Every transition is a compare-and-set; a caller that
// loses one re-reads and exits without turning the race into a user refusal or
// a failure terminal (KOSD-C-128).
type UserWriteLease interface {
	// ID identifies the admitted write's drain lease.
	ID() string
	// WriteID is the stable dispatch ID of the current stage.
	WriteID() string
	// Current reads the persisted record.
	Current(ctx context.Context) (UserWriteRecord, bool, error)
	// PreparePlaceholder records the exact placeholder create payload before
	// it is dispatched.
	PreparePlaceholder(ctx context.Context, plan string) (bool, error)
	// ConfirmPlaceholder advances placeholder_intent to placeholder_confirmed.
	ConfirmPlaceholder(ctx context.Context, writeID, uid, resourceVersion string) (bool, error)
	// PrepareFormalization advances placeholder_confirmed to
	// formalization_intent with its own stable dispatch ID.
	PrepareFormalization(ctx context.Context, plan string) (string, bool, error)
	// ConfirmFormalization advances formalization_intent to
	// formalization_confirmed.
	ConfirmFormalization(ctx context.Context, writeID string) (bool, error)
	// ConfirmOwnership advances a confirmed create to ownership_confirmed.
	ConfirmOwnership(ctx context.Context, fromStage string) (bool, error)
	// PrepareDispatch records the exact update, delete or direct-create payload
	// before it is dispatched.
	PrepareDispatch(ctx context.Context, plan string) (bool, error)
	// ConfirmDispatch advances dispatch_intent to dispatch_confirmed.
	ConfirmDispatch(ctx context.Context, writeID, resultUID, resultResourceVersion string) (bool, error)
	// PrepareFailure records the failure intent with the exact original
	// placeholder identity and its own stable result ID before any annotation
	// is projected (KOSD-C-105, KOSD-C-128).
	PrepareFailure(ctx context.Context, stage, writeID, code, message, resultID, targetUID, targetRV string) (bool, error)
	// ConfirmFailure advances failed_intent to failed_confirmed only after the
	// failure projection is readable on the original object identity.
	ConfirmFailure(ctx context.Context, resultID string) (bool, error)
	// Finish settles the expected confirmed stage and releases the drain lease.
	Finish(ctx context.Context, stage string) (bool, error)
	// Abandon settles a write that never prepared a dispatch plan.
	Abandon(ctx context.Context) (bool, error)
}

// UserWriteDescriptor identifies the ordinary DesktopEntry operation one
// admitted write covers (KOSD-C-128).
type UserWriteDescriptor struct {
	Operation string
	Type      ObjectType
	Ref       ObjectRef
	// StagePlan is the complete first dispatch plan persisted with the
	// admission, before any public acceptance (KOSD-C-105).
	StagePlan string
	// ResultID is the opaque result reference of a placeholder-free write
	// (KOSD-C-105). Placeholder-staged creates leave it empty.
	ResultID string
	// Namespace binds a batch item to its target namespace.
	Namespace string
	// AccountID and SessionHash bind the result read to the original account
	// and session (KOSD-C-105).
	AccountID   string
	SessionHash string
	// RequestKey is the canonical digest of the original request binding so
	// a retry reads the original admission before any new fence judgment
	// (KOSD-C-12).
	RequestKey string
	// CreateMode is the frozen creation path of an ordinary create
	// (KOSD-C-13): empty for a placeholder create, "direct" for an explicit
	// single-object direct create.
	CreateMode string
	// Staged marks a create that first stages a placeholder and later
	// formalizes it.
	Staged bool
	// RecoveryPlan is the persisted immutable binding of an accepted create's
	// formalization stage.
	RecoveryPlan string
	// Declaration, Extension, Executor and BindingKey retain the original
	// declared install binding and the create-mode-independent operation
	// binding at admission (KOSD-C-13, KOSD-C-105, KOSD-C-128).
	Declaration string
	Extension   string
	Executor    string
	BindingKey  string
	// BatchKey identifies the original admitted batch of one apply request.
	BatchKey string
}

// UserWriteRecoveryPlan is the immutable plan and ownership/session binding one
// accepted create needs to finish its formalization after a process
// replacement (KOSD-C-128, KOSD-C-139).
type UserWriteRecoveryPlan struct {
	PlanIdentity string         `json:"planIdentity"`
	Object       map[string]any `json:"object"`
	Actor        string         `json:"actor,omitempty"`
	AccountID    string         `json:"accountId,omitempty"`
	Role         string         `json:"role,omitempty"`
	SessionHash  string         `json:"sessionHash,omitempty"`
	Extension    string         `json:"extension,omitempty"`
	Declaration  string         `json:"declaration,omitempty"`
	Executor     string         `json:"executor,omitempty"`
	CreateMode   string         `json:"createMode,omitempty"`
}

// UserWriteRecord is one persisted admitted ordinary write a restarted control
// plane can verify through the executor and resume through its stage machine
// (KOSD-C-128).
type UserWriteRecord struct {
	ID                         string
	InstallationUID            string
	Namespace                  string
	Operation                  string
	Type                       ObjectType
	Ref                        ObjectRef
	RecoveryPlan               string
	Stage                      string
	WriteID                    string
	StagePlan                  string
	PlaceholderUID             string
	PlaceholderResourceVersion string
	ResultUID                  string
	FailureCode                string
	FailureMessage             string
	ResultID                   string
	AccountID                  string
	SessionHash                string
	RequestKey                 string
	CreateMode                 string
	Declaration                string
	Extension                  string
	Executor                   string
	BindingKey                 string
	BatchKey                   string
	FailureResultID            string
	ResultResourceVersion      string
	DispatchGeneration         int64
	FailureDispatchGeneration  int64
	PrepareRefused             bool
	PrepareFailureCode         string
	PrepareFailureMessage      string
	CleanupState               string
	CleanupWriteID             string
	CleanupDispatchGeneration  int64
	FinishedAt                 *time.Time
}

// UserWriteAdmission checks and records new user writes of an installation's
// DesktopEntry class in one namespace (KOSD-C-128). The fence itself is held by
// the trusted entry in the control-plane database: BeginUserWrite admits the
// write atomically with the open fence and returns the lease that shares the
// admission order with the close-drain.
type UserWriteAdmission interface {
	AdmitUserWrite(ctx context.Context, installationUID, namespace string) (bool, error)
	BeginUserWrite(ctx context.Context, installationUID, namespace string, descriptor UserWriteDescriptor) (UserWriteLease, bool, error)
	PendingUserWrites(ctx context.Context, installationUID, namespace string) ([]UserWriteRecord, error)
	UserWrite(ctx context.Context, id string) (UserWriteLease, bool, error)
}

// UserWriteBatchItem is one item of an atomic DesktopEntry batch admission.
type UserWriteBatchItem struct {
	Namespace  string
	Descriptor UserWriteDescriptor
}

// UserWriteBatchAdmission is the optional atomic batch seam of the trusted
// entry. The whole batch is admitted with complete first plans or none is kept
// (KOSD-C-105).
type UserWriteBatchAdmission interface {
	BeginUserWrites(ctx context.Context, installationUID string, items []UserWriteBatchItem) ([]UserWriteLease, bool, error)
}

// UserWriteResultLookup reads one admitted placeholder-free write by its
// opaque result reference (KOSD-C-105).
type UserWriteResultLookup interface {
	UserWriteResult(ctx context.Context, resultID string) (UserWriteRecord, bool, error)
}

// UserWriteRequestLookup reads the original admitted write of one canonical
// request binding before a retry evaluates a new admission (KOSD-C-12).
type UserWriteRequestLookup interface {
	UserWriteRequest(ctx context.Context, requestKey string) (UserWriteRecord, bool, error)
}

// UserWriteBindingLookup reads one admitted write by its create-mode
// independent binding (KOSD-C-13).
type UserWriteBindingLookup interface {
	UserWriteBinding(ctx context.Context, bindingKey string) (UserWriteRecord, bool, error)
}

// UserWriteBatchDescriptor is one atomic batch admission carrying the original
// batch plan so a retry returns that plan instead of re-planning (KOSD-C-105,
// KOSD-C-128).
type UserWriteBatchDescriptor struct {
	Key             string
	InstallationUID string
	AccountID       string
	SessionHash     string
	Plan            string
	Items           []UserWriteBatchItem
}

// UserWriteBatchRecord is one persisted batch plan.
type UserWriteBatchRecord struct {
	Key                       string
	InstallationUID           string
	AccountID                 string
	SessionHash               string
	Plan                      string
	State                     string
	PublishBlocked            bool
	FailureStatus             int
	FailureCode               string
	FailureMessage            string
	FailureStage              string
	FailureSideEffects        string
	FailureRetryable          bool
	FailureRequiresUserAction bool
}

// Whole-batch prepare states (KOSD-C-104 batch prepare cleanup).
const (
	UserWriteBatchPreparing     = "preparing"
	UserWriteBatchAccepted      = "accepted"
	UserWriteBatchPrepareFailed = "prepare_failed"
)

// Per-member cleanup states of a failed batch prepare.
const (
	BatchCleanupIntent          = "intent"
	BatchCleanupDeleteConfirmed = "delete_confirmed"
	BatchCleanupDone            = "done"
)

// UserWriteBatchFailure is the confirmed refusal persisted on a batch whose
// prepare failed (KOSD-C-104).
type UserWriteBatchFailure struct {
	Status             int
	Code               string
	Message            string
	Stage              Stage
	SideEffects        SideEffects
	Retryable          bool
	RequiresUserAction bool
}

// UserWriteBatchArbiter commits the mutually exclusive whole-batch publish or
// prepare-failure outcome and releases a settled failed reservation
// (KOSD-C-104 batch prepare cleanup).
type UserWriteBatchArbiter interface {
	PublishUserWriteBatch(ctx context.Context, key string) (bool, error)
	FailUserWriteBatch(ctx context.Context, key string, failure UserWriteBatchFailure) (bool, error)
	ReleaseUserWriteBatch(ctx context.Context, key string) (bool, error)
}

// UserWriteBatchCleanup drives the per-member persistence of a failed batch
// prepare: refusal evidence, never-sent confirmation and the compensating
// placeholder delete stages (KOSD-C-104 batch prepare cleanup).
type UserWriteBatchCleanup interface {
	RecordPrepareRefusal(ctx context.Context, code, message string) (bool, error)
	MarkNotSent(ctx context.Context) (bool, error)
	BeginCleanup(ctx context.Context, cleanupWriteID string) (string, bool, error)
	CleanupDispatchGeneration(ctx context.Context, writeID string) (int64, error)
	PermitCleanup(ctx context.Context, writeID string, generation int64) (bool, error)
	ConfirmCleanup(ctx context.Context) (bool, error)
	CompleteCleanup(ctx context.Context) (bool, error)
}

// UserWriteBatchPlanAdmission is the optional atomic batch seam that persists
// the whole batch plan with the admitted writes.
type UserWriteBatchPlanAdmission interface {
	BeginUserWriteBatch(ctx context.Context, batch UserWriteBatchDescriptor) ([]UserWriteLease, bool, error)
}

// UserWriteBatchLookup reads the original batch plan and its admitted writes.
type UserWriteBatchLookup interface {
	UserWriteBatch(ctx context.Context, key string) (UserWriteBatchRecord, bool, error)
	UserWriteBatchWrites(ctx context.Context, key string) ([]UserWriteRecord, error)
}

// userWriteStagePlan is the exact payload of one persisted stage intent. It
// carries the binding needed to replay the same executor request after a
// process replacement without deriving a new payload or dispatch ID.
type userWriteStagePlan struct {
	Verb                  Verb           `json:"verb"`
	Object                map[string]any `json:"object,omitempty"`
	ResourceVersion       string         `json:"resourceVersion,omitempty"`
	AnchorUID             string         `json:"anchorUid,omitempty"`
	AnchorResourceVersion string         `json:"anchorResourceVersion,omitempty"`
	CreateMode            string         `json:"createMode,omitempty"`
	PlanIdentity          string         `json:"planIdentity,omitempty"`
	Actor                 string         `json:"actor,omitempty"`
	AccountID             string         `json:"accountId,omitempty"`
	Role                  string         `json:"role,omitempty"`
	SessionHash           string         `json:"sessionHash,omitempty"`
	Extension             string         `json:"extension,omitempty"`
	Declaration           string         `json:"declaration,omitempty"`
	Executor              string         `json:"executor,omitempty"`
}

type userWriteStageMeta struct {
	PlanIdentity          string
	Actor                 string
	AccountID             string
	Role                  string
	SessionHash           string
	Extension             string
	Declaration           string
	Executor              string
	CreateMode            string
	AnchorUID             string
	AnchorResourceVersion string
}

type userWriteStageMetaKey struct{}
type userWriteLeaseKey struct{}

func withUserWriteStageMeta(ctx context.Context, meta userWriteStageMeta) context.Context {
	return context.WithValue(ctx, userWriteStageMetaKey{}, meta)
}

func userWriteStageMetaFrom(ctx context.Context) userWriteStageMeta {
	meta, _ := ctx.Value(userWriteStageMetaKey{}).(userWriteStageMeta)
	return meta
}

func withUserWriteLease(ctx context.Context, lease UserWriteLease) context.Context {
	if lease == nil {
		return ctx
	}
	return context.WithValue(ctx, userWriteLeaseKey{}, lease)
}

func userWriteLeaseFrom(ctx context.Context) UserWriteLease {
	lease, _ := ctx.Value(userWriteLeaseKey{}).(UserWriteLease)
	return lease
}

func stageMetaForGrant(identity string, grant Grant) userWriteStageMeta {
	return userWriteStageMeta{
		PlanIdentity: identity,
		Actor:        grant.Actor,
		AccountID:    grant.AccountID,
		Role:         grant.Role,
		SessionHash:  grant.SessionHash,
		Extension:    grant.Extension,
		Executor:     ExtensionExecutorIdentity,
	}
}

func stageMetaFromPlan(plan userWriteStagePlan) userWriteStageMeta {
	return userWriteStageMeta{
		PlanIdentity:          plan.PlanIdentity,
		Actor:                 plan.Actor,
		AccountID:             plan.AccountID,
		Role:                  plan.Role,
		SessionHash:           plan.SessionHash,
		Extension:             plan.Extension,
		Declaration:           plan.Declaration,
		Executor:              plan.Executor,
		CreateMode:            plan.CreateMode,
		AnchorUID:             plan.AnchorUID,
		AnchorResourceVersion: plan.AnchorResourceVersion,
	}
}

func stageMetaFromRecoveryPlan(plan UserWriteRecoveryPlan) userWriteStageMeta {
	return userWriteStageMeta{
		PlanIdentity: plan.PlanIdentity,
		Actor:        plan.Actor,
		AccountID:    plan.AccountID,
		Role:         plan.Role,
		SessionHash:  plan.SessionHash,
		Extension:    plan.Extension,
		Declaration:  plan.Declaration,
		Executor:     plan.Executor,
		CreateMode:   plan.CreateMode,
	}
}

func stagePlanFor(ctx context.Context, verb Verb, object map[string]any, version, anchorUID, anchorRV string) userWriteStagePlan {
	meta := userWriteStageMetaFrom(ctx)
	if anchorUID == "" {
		anchorUID = meta.AnchorUID
	}
	if anchorRV == "" {
		anchorRV = meta.AnchorResourceVersion
	}
	return userWriteStagePlan{
		Verb:                  verb,
		Object:                object,
		ResourceVersion:       version,
		AnchorUID:             anchorUID,
		AnchorResourceVersion: anchorRV,
		PlanIdentity:          meta.PlanIdentity,
		Actor:                 meta.Actor,
		AccountID:             meta.AccountID,
		Role:                  meta.Role,
		SessionHash:           meta.SessionHash,
		Extension:             meta.Extension,
		Declaration:           meta.Declaration,
		Executor:              meta.Executor,
		CreateMode:            meta.CreateMode,
	}
}

func encodeStagePlan(plan userWriteStagePlan) (string, *Error) {
	encoded, err := json.Marshal(plan)
	if err != nil {
		return "", &Error{
			Code:        CodeWriteFailed,
			Message:     "记录写入阶段计划失败",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}
	}
	return string(encoded), nil
}

// applyStagePlanBinding copies the immutable original admission binding onto
// one executor request. The live session that called this dispatch only
// authorizes the call; it never rewrites the bound account, session,
// declaration or executor (KOSD-C-105, KOSD-C-128).
func applyStagePlanBinding(write *ExtensionWrite, record UserWriteRecord, plan userWriteStagePlan) {
	write.AccountID = firstNonEmpty(record.AccountID, plan.AccountID)
	write.Username = firstNonEmpty(plan.Actor, write.Username)
	write.Role = firstNonEmpty(plan.Role, write.Role)
	write.SessionHash = firstNonEmpty(record.SessionHash, plan.SessionHash)
	write.Extension = firstNonEmpty(record.Extension, plan.Extension, write.Extension)
	write.Declaration = firstNonEmpty(record.Declaration, plan.Declaration, write.Declaration)
	write.Executor = firstNonEmpty(record.Executor, plan.Executor, ExtensionExecutorIdentity)
}

// permitUserWriteDispatch registers the stage's immutable plan in the shared
// executor ledger, reads back its generation and persists that generation as
// the dispatch permit before any call may reach storage (KOSD-C-105,
// KOSD-C-128). A stage whose permit is already committed never re-registers;
// a lost ledger row then stays an unknown result instead of a fresh stage.
func (s *Server) permitUserWriteDispatch(ctx context.Context, lease UserWriteLease, write *ExtensionWrite) *Error {
	if lease == nil || write == nil || write.WriteID == "" {
		return nil
	}
	permitter, ok := lease.(UserWriteDispatchPermit)
	if !ok {
		return nil
	}
	generation, err := permitter.DispatchGeneration(ctx, write.WriteID)
	if err != nil {
		return pendingWriteError("读取原写入的派发许可失败")
	}
	if generation == 0 {
		registrar, supported := s.extensionWriter.(ExtensionWriteRegistrar)
		if !supported {
			return nil
		}
		registered, registerErr := registrar.RegisterWrite(ctx, *write, 0)
		if registerErr != nil {
			return pendingWriteError("执行方账本未能核实原计划登记，请以原请求查回")
		}
		if registered == 0 {
			return pendingWriteError("执行方账本未返回原计划世代")
		}
		generation = registered
		permitted, permitErr := permitter.PermitDispatch(ctx, write.WriteID, generation)
		if permitErr != nil {
			return pendingWriteError("记录原写入的派发许可失败")
		}
		if !permitted {
			reread, rereadErr := permitter.DispatchGeneration(ctx, write.WriteID)
			if rereadErr != nil || reread != generation {
				return pendingWriteError("记录原写入的派发许可失败")
			}
		}
	}
	write.Generation = generation
	return nil
}

// permitFailureProjection registers one failure projection stage in the
// shared ledger before its one Patch can be sent, and persists the returned
// generation on the original admitted write so recovery proves the same
// result projected the annotation (KOSD-C-105, KOSD-C-128).
func (s *Server) permitFailureProjection(ctx context.Context, lease UserWriteLease, write *ExtensionWrite) *Error {
	if lease == nil || write == nil || write.WriteID == "" {
		return nil
	}
	permitter, ok := lease.(UserWriteDispatchPermit)
	if !ok {
		return nil
	}
	generation, err := permitter.FailureDispatchGeneration(ctx, write.WriteID)
	if err != nil {
		return pendingWriteError("读取原拒绝投影的派发许可失败")
	}
	if generation == 0 {
		registrar, supported := s.extensionWriter.(ExtensionWriteRegistrar)
		if !supported {
			return nil
		}
		registered, registerErr := registrar.RegisterWrite(ctx, *write, 0)
		if registerErr != nil {
			return pendingWriteError("执行方账本未能核实原拒绝投影登记，请以原请求查回")
		}
		if registered == 0 {
			return pendingWriteError("执行方账本未返回原拒绝投影世代")
		}
		generation = registered
		permitted, permitErr := permitter.PermitFailureDispatch(ctx, write.WriteID, generation)
		if permitErr != nil {
			return pendingWriteError("记录原拒绝投影的派发许可失败")
		}
		if !permitted {
			reread, rereadErr := permitter.FailureDispatchGeneration(ctx, write.WriteID)
			if rereadErr != nil || reread != generation {
				return pendingWriteError("记录原拒绝投影的派发许可失败")
			}
		}
	}
	write.Generation = generation
	return nil
}

// prepareDesktopEntryAdmission builds the complete first plan and result
// reference of one ordinary DesktopEntry write before its public acceptance
// (KOSD-C-105). staged creates carry a placeholder plan and no result path;
// placeholder-free updates and deletes carry an opaque result reference.
func (s *Server) prepareDesktopEntryAdmission(ctx context.Context, objectType ObjectType, ref ObjectRef, operation string, grant Grant, identity string, object map[string]any, version, anchorUID, anchorRV string, staged bool, createMode string, recovery *UserWriteRecoveryPlan) (UserWriteDescriptor, string, *Error) {
	install := s.installFor(objectType)
	descriptor := UserWriteDescriptor{
		Operation:   operation,
		Type:        objectType,
		Ref:         ref,
		Namespace:   ref.Namespace,
		AccountID:   grant.AccountID,
		SessionHash: grant.SessionHash,
		CreateMode:  createMode,
		Staged:      staged,
		Declaration: install.Declaration,
		Extension:   firstNonEmpty(grant.Extension, install.Identifier),
		Executor:    ExtensionExecutorIdentity,
	}
	if recovery != nil {
		encoded, err := json.Marshal(recovery)
		if err != nil {
			return descriptor, "", &Error{
				Code:        CodeWriteFailed,
				Message:     "记录正式化恢复计划失败",
				Stage:       StageApply,
				Retryable:   true,
				SideEffects: SideEffectsNone,
			}
		}
		descriptor.RecoveryPlan = string(encoded)
	}
	if !staged {
		resultID, err := newResultID()
		if err != nil {
			return descriptor, "", &Error{
				Code:        CodeWriteFailed,
				Message:     "分配写入结果引用失败",
				Stage:       StageApply,
				Retryable:   true,
				SideEffects: SideEffectsNone,
			}
		}
		descriptor.ResultID = resultID
	}
	verb := VerbUpdate
	switch operation {
	case "create":
		verb = VerbCreate
	case "delete":
		verb = VerbDelete
	}
	meta := stageMetaForGrant(identity, grant)
	meta.Declaration = install.Declaration
	meta.CreateMode = createMode
	meta.AnchorUID = anchorUID
	meta.AnchorResourceVersion = anchorRV
	plan := stagePlanFor(withUserWriteStageMeta(ctx, meta), verb, object, version, anchorUID, anchorRV)
	encoded, failure := encodeStagePlan(plan)
	if failure != nil {
		return descriptor, descriptor.ResultID, failure
	}
	descriptor.StagePlan = encoded
	return descriptor, descriptor.ResultID, nil
}

// finishIdempotentDesktopEntryWrite records the accepted result of a
// placeholder-free write that has no side effect to dispatch (KOSD-C-105). A
// recovered lease that already carries a dispatch plan belongs to a real write
// and is never settled here.
func (s *Server) finishIdempotentDesktopEntryWrite(ctx context.Context, lease UserWriteLease, resultID string) (string, *Error) {
	if lease == nil {
		return "", nil
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return "", pendingWriteError("读取幂等写入结果记录失败")
	}
	if record.ResultID != "" {
		resultID = record.ResultID
	}
	if record.StagePlan == "" && record.FinishedAt == nil {
		if ok, err := lease.Finish(ctx, record.Stage); err != nil || !ok {
			return "", pendingWriteError("记录幂等写入终态失败")
		}
	}
	return desktopEntryResultPath(resultID), nil
}

// reloadAdmittedRecord re-reads one admitted write so a retry answers with the
// original persisted result reference and stage instead of local values.
func (s *Server) reloadAdmittedRecord(ctx context.Context, record UserWriteRecord) UserWriteRecord {
	if s.userWriteAdmission == nil {
		return record
	}
	lease, found, err := s.userWriteAdmission.UserWrite(ctx, record.ID)
	if err != nil || !found || lease == nil {
		return record
	}
	current, ok, readErr := lease.Current(ctx)
	if readErr != nil || !ok {
		return record
	}
	return current
}

// admittedCreateReadable reports whether the original placeholder (or the
// formal object that kept its UID) is authoritatively readable before a public
// acceptance claims that placeholder exists (KOSD-C-105).
func (s *Server) admittedCreateReadable(ctx context.Context, record UserWriteRecord) bool {
	if record.Operation != "create" || record.CreateMode == "direct" {
		return true
	}
	uid := firstNonEmpty(record.PlaceholderUID, record.ResultUID)
	if uid == "" {
		return false
	}
	current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
	if err != nil || string(current.GetUID()) != uid {
		return false
	}
	if labels := current.GetLabels(); labels[PlaceholderLabel] != "" && record.RecoveryPlan != "" {
		var plan UserWriteRecoveryPlan
		if err := json.Unmarshal([]byte(record.RecoveryPlan), &plan); err != nil ||
			plan.PlanIdentity == "" || labels[PlaceholderPlanLabel] != plan.PlanIdentity {
			return false
		}
	}
	return true
}

// ensureAdmittedCreatesReadable drives recovery for admitted staged creates and
// refuses a public 202 until every original placeholder is authoritative
// (KOSD-C-105). It returns the first unreadable item as acceptance-unknown.
func (s *Server) ensureAdmittedCreatesReadable(ctx context.Context, records []UserWriteRecord) *Error {
	for _, record := range records {
		if record.Operation != "create" || record.CreateMode == "direct" {
			continue
		}
		if s.admittedCreateReadable(ctx, record) {
			continue
		}
		s.resumeAdmittedDesktopEntryWrite(ctx, record)
		record = s.reloadAdmittedRecord(ctx, record)
		if !s.admittedCreateReadable(ctx, record) {
			return pendingWriteError("原占位尚未权威可读，请以原请求查回")
		}
	}
	return nil
}

func decodeStagePlan(encoded string) (userWriteStagePlan, bool) {
	if encoded == "" {
		return userWriteStagePlan{}, false
	}
	var plan userWriteStagePlan
	if err := json.Unmarshal([]byte(encoded), &plan); err != nil {
		return userWriteStagePlan{}, false
	}
	return plan, true
}

func pendingWriteError(message string) *Error {
	return &Error{
		Code:        CodeDesktopEntryWriteAcceptanceUnknown,
		Message:     message,
		Stage:       StageApply,
		Retryable:   true,
		SideEffects: SideEffectsUnknown,
	}
}

func unavailableWriteError(message string) *Error {
	return &Error{
		Code:               CodeExtensionWriteUnavailable,
		Message:            message,
		Stage:              StageApply,
		Retryable:          true,
		RequiresUserAction: false,
		SideEffects:        SideEffectsNone,
	}
}

// desktopEntryRequestDigest binds the canonical request input (KOSD-C-12).
// The version precondition travels separately, so a retry with the same
// original body and precondition matches even after the target has changed.
func desktopEntryRequestDigest(ref ObjectRef, precondition string, input map[string]any, createMode string) (string, *Error) {
	var clean map[string]any
	if input != nil {
		clean = (&unstructured.Unstructured{Object: input}).DeepCopy().Object
		unstructured.RemoveNestedField(clean, "metadata", "resourceVersion")
	}
	binding := struct {
		Group           string         `json:"group"`
		Kind            string         `json:"kind"`
		Namespace       string         `json:"namespace"`
		Name            string         `json:"name"`
		ResourceVersion string         `json:"resourceVersion,omitempty"`
		CreateMode      string         `json:"createMode,omitempty"`
		Object          map[string]any `json:"object,omitempty"`
	}{ref.Group, ref.Kind, ref.Namespace, ref.Name, precondition, createMode, clean}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return "", &Error{
			Code:        CodeWriteFailed,
			Message:     "计算桌面写入请求绑定失败",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// desktopEntryRequestKey combines the original session, installation, verb,
// exact target, request precondition and canonical input into the stable key
// of one admitted write (KOSD-C-12).
func (s *Server) desktopEntryRequestKey(operation string, objectType ObjectType, ref ObjectRef, grant Grant, precondition string, input map[string]any, createMode string) (string, *Error) {
	digest, failure := desktopEntryRequestDigest(ref, precondition, input, createMode)
	if failure != nil {
		return "", failure
	}
	binding := struct {
		InstallationUID string `json:"installationUid"`
		AccountID       string `json:"accountId"`
		Actor           string `json:"actor"`
		SessionHash     string `json:"sessionHash"`
		Operation       string `json:"operation"`
		CreateMode      string `json:"createMode,omitempty"`
		Group           string `json:"group"`
		Kind            string `json:"kind"`
		Namespace       string `json:"namespace"`
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion,omitempty"`
		Input           string `json:"input"`
	}{
		InstallationUID: s.installFor(objectType).UID,
		AccountID:       grant.AccountID,
		Actor:           grant.Actor,
		SessionHash:     grant.SessionHash,
		Operation:       operation,
		CreateMode:      createMode,
		Group:           ref.Group,
		Kind:            ref.Kind,
		Namespace:       ref.Namespace,
		Name:            ref.Name,
		ResourceVersion: precondition,
		Input:           digest,
	}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return "", &Error{
			Code:        CodeWriteFailed,
			Message:     "计算桌面写入请求绑定失败",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}
	}
	sum := sha256.Sum256(encoded)
	return "desktop-entry:" + hex.EncodeToString(sum[:]), nil
}

// desktopEntryBindingKey binds one original create/update/delete operation
// without the create mode, so a concurrent default and direct create of the
// same entry collide on one original binding (KOSD-C-13, KOSD-C-105).
func (s *Server) desktopEntryBindingKey(operation string, objectType ObjectType, ref ObjectRef, grant Grant, precondition string, input map[string]any) (string, *Error) {
	digest, failure := desktopEntryRequestDigest(ref, precondition, input, "")
	if failure != nil {
		return "", failure
	}
	binding := struct {
		InstallationUID string `json:"installationUid"`
		AccountID       string `json:"accountId"`
		Actor           string `json:"actor"`
		SessionHash     string `json:"sessionHash"`
		Operation       string `json:"operation"`
		Group           string `json:"group"`
		Kind            string `json:"kind"`
		Namespace       string `json:"namespace"`
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion,omitempty"`
		Input           string `json:"input"`
	}{
		InstallationUID: s.installFor(objectType).UID,
		AccountID:       grant.AccountID,
		Actor:           grant.Actor,
		SessionHash:     grant.SessionHash,
		Operation:       operation,
		Group:           ref.Group,
		Kind:            ref.Kind,
		Namespace:       ref.Namespace,
		Name:            ref.Name,
		ResourceVersion: precondition,
		Input:           digest,
	}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return "", &Error{
			Code:        CodeWriteFailed,
			Message:     "计算桌面写入绑定失败",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}
	}
	sum := sha256.Sum256(encoded)
	return "desktop-entry-binding:" + hex.EncodeToString(sum[:]), nil
}

// desktopEntryBatchBinding scopes a batch item's request and original binding
// to its original batch, so a batch item is never matched by a single-object
// retry and a batch never borrows a single-object admission (KOSD-C-105,
// KOSD-C-128).
func desktopEntryBatchBinding(requestKey, bindingKey, batchKey string) (string, string) {
	if batchKey == "" {
		return requestKey, bindingKey
	}
	sum := sha256.Sum256([]byte(batchKey))
	suffix := "|batch:" + hex.EncodeToString(sum[:])
	return requestKey + suffix, bindingKey + suffix
}

// desktopEntryRequestKeys computes both the create-mode-specific request key
// and the create-mode-free original binding in one call.
func (s *Server) desktopEntryRequestKeys(operation string, objectType ObjectType, ref ObjectRef, grant Grant, precondition string, input map[string]any, createMode string) (string, string, *Error) {
	requestKey, failure := s.desktopEntryRequestKey(operation, objectType, ref, grant, precondition, input, createMode)
	if failure != nil {
		return "", "", failure
	}
	bindingKey, failure := s.desktopEntryBindingKey(operation, objectType, ref, grant, precondition, input)
	if failure != nil {
		return "", "", failure
	}
	return requestKey, bindingKey, nil
}

// lookupAdmittedDesktopEntryWrite reads the original admission of one request
// binding before a retry evaluates the fence or the current target (KOSD-C-12).
func (s *Server) lookupAdmittedDesktopEntryWrite(ctx context.Context, requestKey string) (UserWriteRecord, bool, *Error) {
	if requestKey == "" || s.userWriteAdmission == nil {
		return UserWriteRecord{}, false, nil
	}
	lookup, ok := s.userWriteAdmission.(UserWriteRequestLookup)
	if !ok {
		return UserWriteRecord{}, false, nil
	}
	record, found, err := lookup.UserWriteRequest(ctx, requestKey)
	if err != nil {
		return UserWriteRecord{}, false, pendingWriteError("原桌面写入受理记录暂不可读，请以原请求查回")
	}
	return record, found, nil
}

// desktopEntryLookupRetry finds the original admission of a retried ordinary
// DesktopEntry request before a new admission or current-target judgement
// (KOSD-C-12). The caller names the likely original operation; the opposite
// create/update binding is checked too because the target may have changed
// shape since the first request, and the request itself carries no operation.
func (s *Server) desktopEntryLookupRetry(ctx context.Context, objectType ObjectType, ref ObjectRef, grant Grant, precondition string, input map[string]any, createMode string, likely ...string) (UserWriteRecord, bool, *Error) {
	lookup, supported := s.userWriteAdmission.(UserWriteRequestLookup)
	if !supported || lookup == nil {
		return UserWriteRecord{}, false, nil
	}
	operations := likely
	if len(operations) == 0 {
		if objectType.Group == DesktopEntryEvidenceGroup && objectType.Kind == DesktopEntryEvidenceKind {
			operations = []string{"create", "update"}
		}
	}
	for _, operation := range operations {
		key, failure := s.desktopEntryRequestKey(operation, objectType, ref, grant, precondition, input, createMode)
		if failure != nil {
			return UserWriteRecord{}, false, failure
		}
		record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, key)
		if failure != nil {
			return UserWriteRecord{}, false, failure
		}
		if found {
			return record, true, nil
		}
	}
	return UserWriteRecord{}, false, nil
}

// desktopEntrySessionGrant reads the verified session binding without reading
// or judging the current target, so a retry can find its original admission
// before new target state is evaluated (KOSD-C-12).
func (s *Server) desktopEntrySessionGrant(ctx context.Context) (Grant, *Error) {
	grant, failure := s.judge(ctx, Request{Verb: VerbRead, Preauth: true})
	if failure != nil {
		return Grant{}, failure
	}
	if grant.Actor == "" || grant.AccountID == "" || grant.SessionHash == "" {
		return Grant{}, &Error{
			Code:               CodeUnauthenticated,
			Message:            "缺少可核实的控制台会话",
			Stage:              StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        SideEffectsNone,
		}
	}
	return grant, nil
}

// resumeAdmittedDesktopEntryWrite advances the original admission when its
// evidence is available, without admitting or dispatching a second write.
func (s *Server) resumeAdmittedDesktopEntryWrite(ctx context.Context, record UserWriteRecord) {
	if _, err := s.RecoverAdmittedWrite(ctx, record); err != nil {
		s.log.Error("resume admitted desktop entry write", "id", record.ID, "error", err)
	}
}

func admittedDesktopEntryResponse(record UserWriteRecord) writeResponse {
	response := writeResponse{Accepted: true, Ref: new(record.Ref)}
	if record.ResultID != "" {
		response.ResultPath = desktopEntryResultPath(record.ResultID)
	}
	return response
}

// recoverAdmissionAfterError re-reads the original record after a failed
// admission call so a committed admission is not reported as never accepted
// (KOSD-C-104).
func (s *Server) recoverAdmissionAfterError(ctx context.Context, requestKey string) (UserWriteLease, bool, *Error) {
	if _, supported := s.userWriteAdmission.(UserWriteRequestLookup); !supported || requestKey == "" {
		return nil, false, nil
	}
	record, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, requestKey)
	if failure != nil {
		return nil, false, failure
	}
	if !found {
		return nil, false, nil
	}
	lease, foundLease, err := s.userWriteAdmission.UserWrite(ctx, record.ID)
	if err != nil || !foundLease || lease == nil {
		return nil, false, pendingWriteError("桌面写入受理记录暂不可读，请以原请求查回")
	}
	return lease, true, nil
}

// newResultID returns a canonical lowercase UUID version 4 for the opaque
// result reference of one placeholder-free write (KOSD-C-105).
func newResultID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16]), nil
}

func desktopEntryResultPath(resultID string) string {
	if resultID == "" {
		return ""
	}
	return "/api/v1/desktop-entry-write-results/" + resultID
}

// desktopEntryCreateMode reads the single-object creation selector of an
// ordinary DesktopEntry create (KOSD-C-13). The parameter selects a path only
// when it appears exactly once with the case-sensitive value "direct"; any
// other occurrence is refused before admission.
func desktopEntryCreateMode(r *http.Request) (mode string, direct bool, failure *Error) {
	values, present := r.URL.Query()["createMode"]
	if !present {
		return "", false, nil
	}
	if len(values) != 1 || values[0] != "direct" {
		return "", false, invalidField("createMode 只接受恰好一次且值为 direct")
	}
	return "direct", true, nil
}

// extensionClass reports whether a class belongs to an extension. The kernel
// group and core are written by the control plane's own reconciliation; every
// other group is served by an installed component (KOSD-C-19).
func (s *Server) extensionClass(object ObjectType) bool {
	return object.Group != "" && object.Group != api.Group
}

func (s *Server) installFor(object ObjectType) ExtensionInstall {
	if s.extensionInstalls != nil {
		if install, ok := s.extensionInstalls.InstallOf(object.Group, object.Kind); ok {
			return install
		}
	}
	return ExtensionInstall{}
}

// admitDesktopEntryWrite enforces the closed per-namespace admission fence
// held by the trusted entry (KOSD-C-128). New user creates, updates and deletes
// of a DesktopEntry wait until that namespace's gate is open; an admitted write
// hands back the lease that keeps the drain waiting until the write is
// terminal. A class that is not an extension DesktopEntry gets no lease.
func (s *Server) admitDesktopEntryWrite(ctx context.Context, objectType ObjectType, ref ObjectRef, operation string, staged bool, recovery *UserWriteRecoveryPlan) (UserWriteLease, *Error) {
	if s.userWriteAdmission == nil || objectType.Group != DesktopEntryEvidenceGroup ||
		objectType.Kind != DesktopEntryEvidenceKind {
		return nil, nil
	}
	descriptor := UserWriteDescriptor{
		Operation: operation, Type: objectType, Ref: ref, Staged: staged,
	}
	if recovery != nil {
		encoded, err := json.Marshal(recovery)
		if err != nil {
			return nil, (&Error{
				Code:        CodeWriteFailed,
				Message:     "记录正式化恢复计划失败",
				Stage:       StageApply,
				Retryable:   true,
				SideEffects: SideEffectsNone,
			}).about(ref)
		}
		descriptor.RecoveryPlan = string(encoded)
	}
	return s.admitDesktopEntryWriteDescriptor(ctx, objectType, ref, descriptor)
}

// admitDesktopEntryWriteDescriptor records one ordinary DesktopEntry write
// with its complete first plan before any public acceptance (KOSD-C-105). A
// database error cannot prove either acceptance or refusal, so it answers with
// the acceptance-unknown class instead of cutover-pending.
func (s *Server) admitDesktopEntryWriteDescriptor(ctx context.Context, objectType ObjectType, ref ObjectRef, descriptor UserWriteDescriptor) (UserWriteLease, *Error) {
	if s.userWriteAdmission == nil || objectType.Group != DesktopEntryEvidenceGroup ||
		objectType.Kind != DesktopEntryEvidenceKind {
		return nil, nil
	}
	installUID := ""
	if s.extensionInstalls != nil {
		if install, ok := s.extensionInstalls.InstallOf(objectType.Group, objectType.Kind); ok {
			installUID = install.UID
		}
	}
	if installUID != "" && ref.Namespace != "" {
		descriptor.Type = objectType
		descriptor.Ref = ref
		lease, ok, err := s.userWriteAdmission.BeginUserWrite(ctx, installUID, ref.Namespace, descriptor)
		if err != nil {
			if errors.Is(err, ErrUserWriteModeConflict) {
				return nil, (&Error{
					Code:               CodeConflict,
					Message:            "同一创建请求已受理为另一种创建方式，请以原输入查回",
					Stage:              StageApply,
					Retryable:          false,
					RequiresUserAction: true,
					SideEffects:        SideEffectsNone,
				}).about(ref)
			}
			if errors.Is(err, ErrUserWriteAlreadyAdmitted) {
				if existing, found, failure := s.lookupAdmittedDesktopEntryWrite(ctx, descriptor.RequestKey); failure != nil {
					return nil, failure
				} else if found {
					if lease, foundLease, lookupErr := s.userWriteAdmission.UserWrite(ctx, existing.ID); lookupErr != nil {
						return nil, pendingWriteError("桌面写入受理记录暂不可读，请以原请求查回")
					} else if foundLease && lease != nil {
						return lease, nil
					}
				}
				if lookup, supported := s.userWriteAdmission.(UserWriteBindingLookup); supported && descriptor.BindingKey != "" {
					if existing, found, lookupErr := lookup.UserWriteBinding(ctx, descriptor.BindingKey); lookupErr == nil && found {
						if lease, foundLease, readErr := s.userWriteAdmission.UserWrite(ctx, existing.ID); readErr == nil && foundLease && lease != nil {
							return lease, nil
						}
					}
				}
				return nil, pendingWriteError("桌面写入受理记录暂不可读，请以原请求查回")
			}
			if _, supported := s.userWriteAdmission.(UserWriteRequestLookup); supported && descriptor.RequestKey != "" {
				if recovered, found, failure := s.recoverAdmissionAfterError(ctx, descriptor.RequestKey); failure != nil {
					return nil, failure
				} else if found {
					return recovered, nil
				}
				return nil, unavailableWriteError("桌面写入执行路径不可用，请稍后重试")
			}
			return nil, pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回")
		}
		if ok {
			return lease, nil
		}
	}
	if installUID == "" || ref.Namespace == "" {
		return nil, unavailableWriteError("桌面写入执行路径不可用，请稍后重试")
	}
	return nil, &Error{
		Code:               CodeDesktopEntryCutoverPending,
		Message:            "桌面条目切换门尚未通过，暂不受理新的写入",
		Stage:              StageApply,
		Retryable:          true,
		RequiresUserAction: false,
		SideEffects:        SideEffectsNone,
	}
}

// abandonUnplannedUserWrite settles an admitted write that never prepared a
// stage plan, so it can never have produced a storage side effect. A write
// whose plan is already persisted is left for recovery (KOSD-C-128).
func (s *Server) abandonUnplannedUserWrite(ctx context.Context, lease UserWriteLease) {
	if lease == nil {
		return
	}
	_, _ = lease.Abandon(ctx)
}

func isOrdinaryWriteVerb(verb Verb) bool {
	return verb == VerbCreate || verb == VerbUpdate || verb == VerbDelete
}

// beginUserWriteDispatch marks one stable dispatch ID as in flight in this
// process. A drain that runs while the original request is still waiting for
// the executor must leave the stage pending instead of sending a concurrent
// duplicate; a replaced process has an empty map and replays the same ID.
func (s *Server) beginUserWriteDispatch(writeID string) (func(), bool) {
	if writeID == "" {
		return func() {}, true
	}
	if _, loaded := s.userWriteInFlight.LoadOrStore(writeID, struct{}{}); loaded {
		return func() {}, false
	}
	return func() { s.userWriteInFlight.Delete(writeID) }, true
}

func (s *Server) userWriteDispatchInFlight(writeID string) bool {
	if writeID == "" {
		return false
	}
	_, busy := s.userWriteInFlight.Load(writeID)
	return busy
}

// submitExtension routes one write of an extension class to the executor. It
// reports whether the class was an extension class: a kernel write keeps the
// control plane's own path. A surface without the executor seam keeps that path
// too, which is how read-only and test assemblies behave; the process assembly
// always wires the seam (KOSD-C-103).
func (s *Server) submitExtension(ctx context.Context, verb Verb, object ObjectType, ref ObjectRef, desired map[string]any, version, placeholder, failure string, final bool) (types.UID, bool, *Error) {
	result, handled, err := s.submitExtensionResult(ctx, verb, object, ref, desired, version, placeholder, failure, final)
	return result.UID, handled, err
}

// submitExtensionResult routes one extension write and returns the executor's
// confirmed storage UID and version. For an admitted stage it replays only the
// persisted plan and binding, and verifies the authoritative result before
// letting the caller advance the stage (KOSD-C-105, KOSD-C-128).
func (s *Server) submitExtensionResult(ctx context.Context, verb Verb, object ObjectType, ref ObjectRef, desired map[string]any, version, placeholder, failure string, final bool) (ExtensionWriteResult, bool, *Error) {
	if !s.extensionClass(object) || s.extensionWriter == nil {
		return ExtensionWriteResult{}, false, nil
	}
	install := s.installFor(object)
	meta := userWriteStageMetaFrom(ctx)
	write := ExtensionWrite{
		Verb:            verb,
		Type:            object,
		Ref:             ref,
		Extension:       firstNonEmpty(meta.Extension, install.Identifier),
		InstallUID:      install.UID,
		Declaration:     firstNonEmpty(meta.Declaration, install.Declaration),
		Executor:        firstNonEmpty(meta.Executor, ExtensionExecutorIdentity),
		Object:          desired,
		ResourceVersion: version,
		Placeholder:     placeholder,
		Failure:         failure,
		AccountID:       meta.AccountID,
		Username:        meta.Actor,
		Role:            meta.Role,
		SessionHash:     meta.SessionHash,
	}
	if lease := userWriteLeaseFrom(ctx); lease != nil && isOrdinaryWriteVerb(verb) {
		record, found, err := lease.Current(ctx)
		if err != nil || !found {
			return ExtensionWriteResult{}, true, pendingWriteError("读取已受理写入的阶段失败")
		}
		write.WriteID = record.WriteID
		write.InstallUID = firstNonEmpty(record.InstallationUID, write.InstallUID)
		write.Extension = firstNonEmpty(record.Extension, write.Extension)
		write.Declaration = firstNonEmpty(record.Declaration, write.Declaration)
		write.Executor = firstNonEmpty(record.Executor, write.Executor, ExtensionExecutorIdentity)
		if record.StagePlan == "" {
			var (
				plan    userWriteStagePlan
				encoded string
				encode  *Error
			)
			switch record.Stage {
			case UserWriteStagePlaceholderIntent:
				plan = stagePlanFor(ctx, verb, desired, version, "", "")
				encoded, encode = encodeStagePlan(plan)
				if encode != nil {
					return ExtensionWriteResult{}, true, encode
				}
				ok, err := lease.PreparePlaceholder(ctx, encoded)
				if err != nil || !ok {
					return ExtensionWriteResult{}, true, pendingWriteError("记录占位派发阶段失败")
				}
			case UserWriteStageDispatchIntent:
				plan = stagePlanFor(ctx, verb, desired, version, meta.AnchorUID, meta.AnchorResourceVersion)
				encoded, encode = encodeStagePlan(plan)
				if encode != nil {
					return ExtensionWriteResult{}, true, encode
				}
				ok, err := lease.PrepareDispatch(ctx, encoded)
				if err != nil || !ok {
					return ExtensionWriteResult{}, true, pendingWriteError("记录写入派发阶段失败")
				}
			default:
				return ExtensionWriteResult{}, true, pendingWriteError("当前阶段没有可派发的写入计划")
			}
			record, found, err = lease.Current(ctx)
			if err != nil || !found {
				return ExtensionWriteResult{}, true, pendingWriteError("读取写入派发阶段失败")
			}
			write.WriteID = record.WriteID
			write.Generation = record.DispatchGeneration
			persisted, ok := decodeStagePlan(record.StagePlan)
			if !ok || persisted.Verb != verb {
				return ExtensionWriteResult{}, true, pendingWriteError("持久化写入计划不可读")
			}
			write.Object = persisted.Object
			write.ResourceVersion = persisted.ResourceVersion
			write.UID = persisted.AnchorUID
			applyStagePlanBinding(&write, record, persisted)
		} else {
			plan, ok := decodeStagePlan(record.StagePlan)
			if !ok || plan.Verb != verb {
				return ExtensionWriteResult{}, true, pendingWriteError("持久化写入计划与当前派发不符")
			}
			write.WriteID = record.WriteID
			write.Generation = record.DispatchGeneration
			write.Object = plan.Object
			write.ResourceVersion = plan.ResourceVersion
			write.UID = plan.AnchorUID
			applyStagePlanBinding(&write, record, plan)
		}
		if permitFailure := s.permitUserWriteDispatch(ctx, lease, &write); permitFailure != nil {
			return ExtensionWriteResult{}, true, permitFailure
		}
	}
	release, acquired := s.beginUserWriteDispatch(write.WriteID)
	if !acquired {
		return ExtensionWriteResult{}, true, pendingWriteError("同一次写入的派发仍在进行")
	}
	var (
		result ExtensionWriteResult
		err    *Error
	)
	if writer, ok := s.extensionWriter.(ExtensionWriteResultWriter); ok {
		result, err = writer.SubmitResult(ctx, write)
	} else {
		result.UID, err = s.extensionWriter.Submit(ctx, write)
	}
	release()
	if err != nil {
		// An ordinary DesktopEntry write whose dispatch outcome cannot be
		// confirmed reports the acceptance-unknown code so the caller reads
		// the original result rather than treating it as never accepted
		// (KOSD-C-104, KOSD-C-105).
		if object.Group == DesktopEntryEvidenceGroup && object.Kind == DesktopEntryEvidenceKind &&
			err.SideEffects == SideEffectsUnknown {
			return ExtensionWriteResult{}, true, pendingWriteError("桌面写入受理结果尚未确认，请以原请求查回")
		}
		return ExtensionWriteResult{}, true, err
	}
	if lease := userWriteLeaseFrom(ctx); lease != nil && isOrdinaryWriteVerb(verb) {
		record, found, readErr := lease.Current(ctx)
		if readErr != nil || !found {
			return ExtensionWriteResult{}, true, pendingWriteError("读取写入派发阶段失败")
		}
		if record.StagePlan != "" {
			plan, ok := decodeStagePlan(record.StagePlan)
			if !ok {
				return ExtensionWriteResult{}, true, pendingWriteError("持久化写入计划不可读")
			}
			if confirmationErr := s.verifyAuthoritativeResult(ctx, record, plan, result); confirmationErr != nil {
				return ExtensionWriteResult{}, true, confirmationErr
			}
			if record.Stage == UserWriteStageDispatchIntent {
				// Confirm the stage with the version the storage returned in
				// this same dispatch so the persisted terminal evidence binds
				// the confirmed answer, not an empty placeholder (KOSD-C-105).
				resultUID := string(result.UID)
				if resultUID == "" {
					resultUID = plan.AnchorUID
				}
				confirmed, confirmErr := lease.ConfirmDispatch(ctx, record.WriteID, resultUID, result.ResourceVersion)
				if confirmErr != nil {
					return ExtensionWriteResult{}, true, pendingWriteError("记录写入结果版本失败")
				}
				if !confirmed {
					latest, found, readErr := lease.Current(ctx)
					if readErr != nil || !found {
						return ExtensionWriteResult{}, true, pendingWriteError("读取写入派发阶段失败")
					}
					switch latest.Stage {
					case UserWriteStageDispatchConfirmed, UserWriteStageOwnershipConfirmed,
						UserWriteStageFinished, UserWriteStageFailedConfirmed:
					default:
						return ExtensionWriteResult{}, true, pendingWriteError("写入结果已由另一恢复方推进，请以原请求查回")
					}
				}
			}
		}
	}
	return result, true, nil
}

// recordFailureResult submits the confirmed terminal failure result onto the
// accepted object through the executor identity (KOSD-C-105). It carries the
// pinned object identity/version and the retained session binding so a
// recovered write can project the same failure (KOSD-C-128).
func (s *Server) recordFailureResult(ctx context.Context, object desiredObject, staged types.UID, anchorRV, resultID, reason string, failure *Error, binding userWriteStageMeta) *Error {
	install := s.installFor(object.Type)
	write := ExtensionWrite{
		Verb:                       VerbFailure,
		Type:                       object.Type,
		Ref:                        object.Ref,
		Extension:                  firstNonEmpty(binding.Extension, install.Identifier),
		InstallUID:                 install.UID,
		Declaration:                firstNonEmpty(binding.Declaration, install.Declaration),
		Executor:                   firstNonEmpty(binding.Executor, ExtensionExecutorIdentity),
		Placeholder:                object.Ref.Name,
		Failure:                    reason,
		WriteID:                    resultID,
		PlaceholderUID:             string(staged),
		PlaceholderResourceVersion: anchorRV,
		AccountID:                  binding.AccountID,
		Username:                   binding.Actor,
		Role:                       binding.Role,
		SessionHash:                binding.SessionHash,
	}
	if resultID != "" && s.extensionWriter != nil {
		if lease := userWriteLeaseFrom(ctx); lease != nil {
			if permitErr := s.permitFailureProjection(ctx, lease, &write); permitErr != nil {
				return permitErr
			}
		}
	}
	_, err := s.extensionWriter.Submit(ctx, write)
	return err
}

// failUserWriteStage persists failure_intent, projects the failure onto the
// original object identity, confirms the annotation is readable and only then
// advances to failed_confirmed and settles the lease (KOSD-C-105,
// KOSD-C-128). It is only called for a confirmed refusal, never for an unknown
// answer or a lost compare-and-set.
func (s *Server) failUserWriteStage(ctx context.Context, lease UserWriteLease, stage, writeID string, failure *Error, object desiredObject, anchorUID types.UID, anchorRV string) bool {
	if lease == nil || failure == nil || failure.SideEffects == SideEffectsUnknown {
		return false
	}
	ctx = withUserWriteLease(ctx, lease)
	reason := failure.Code
	if reason == "" {
		reason = CodeWriteFailed
	}
	var (
		record   UserWriteRecord
		resultID string
	)
	for attempt := 0; attempt < 6; attempt++ {
		current, found, readErr := lease.Current(ctx)
		if readErr != nil || !found {
			return false
		}
		record = current
		switch current.Stage {
		case UserWriteStageFailedConfirmed:
			resultID = current.FailureResultID
		case UserWriteStageFailedIntent:
			resultID = current.FailureResultID
		default:
			if current.Stage != stage || current.WriteID != writeID {
				return false
			}
			if resultID == "" {
				allocated, allocErr := newResultID()
				if allocErr != nil {
					return false
				}
				resultID = allocated
			}
			prepared, prepareErr := lease.PrepareFailure(ctx, stage, writeID, reason, failure.Message,
				resultID, string(anchorUID), anchorRV)
			if prepareErr != nil {
				s.log.Error("record the admitted write failure intent", "object", object.Ref.String(), "error", prepareErr)
				return false
			}
			if !prepared {
				continue
			}
			continue
		}
		if resultID == "" {
			return false
		}
		if s.needsPlaceholderFailureProjection(current) {
			if !s.projectFailure(ctx, object, types.UID(current.PlaceholderUID),
				current.PlaceholderResourceVersion, resultID, failure) {
				return false
			}
		}
		if current.Stage != UserWriteStageFailedConfirmed {
			confirmed, confirmErr := lease.ConfirmFailure(ctx, resultID)
			if confirmErr != nil {
				return false
			}
			if !confirmed {
				current, found, readErr := lease.Current(ctx)
				if readErr != nil || !found || current.Stage != UserWriteStageFailedConfirmed {
					return false
				}
				record = current
			}
		}
		if _, err := lease.Finish(ctx, UserWriteStageFailedConfirmed); err != nil {
			s.log.Error("release the failed admitted write", "object", object.Ref.String(), "error", err)
			return false
		}
		_ = record
		return true
	}
	return false
}

// needsPlaceholderFailureProjection reports whether one admitted write carries
// an accepted placeholder whose terminal annotation must be readable before
// settlement (KOSD-C-105).
func (s *Server) needsPlaceholderFailureProjection(record UserWriteRecord) bool {
	return record.Operation == "create" && record.CreateMode != "direct" &&
		record.PlaceholderUID != ""
}

// settleFailedUserWrite re-verifies the projection of a persisted failed_intent
// or failed_confirmed and releases only that original lease (KOSD-C-105).
func (s *Server) settleFailedUserWrite(ctx context.Context, lease UserWriteLease, record UserWriteRecord) (bool, error) {
	ctx = withUserWriteLease(ctx, lease)
	failure := &Error{
		Code: record.FailureCode, Message: record.FailureMessage,
		Stage: StageApply, SideEffects: SideEffectsNone,
	}
	if failure.Code == "" {
		failure.Code = CodeWriteFailed
	}
	object := desiredObject{Ref: record.Ref, Type: record.Type}
	if plan, ok := decodeStagePlan(record.StagePlan); ok && len(plan.Object) > 0 {
		object.Object = &unstructured.Unstructured{Object: plan.Object}
	}
	meta := userWriteStageMeta{
		AccountID:   record.AccountID,
		SessionHash: record.SessionHash,
		Extension:   record.Extension,
		Declaration: record.Declaration,
		Executor:    record.Executor,
	}
	if record.RecoveryPlan != "" {
		var recovery UserWriteRecoveryPlan
		if err := json.Unmarshal([]byte(record.RecoveryPlan), &recovery); err == nil && len(recovery.Object) > 0 {
			object.Object = &unstructured.Unstructured{Object: recovery.Object}
			meta.Actor = firstNonEmpty(recovery.Actor, meta.Actor)
			meta.AccountID = firstNonEmpty(recovery.AccountID, meta.AccountID)
			meta.Role = firstNonEmpty(recovery.Role, meta.Role)
			meta.SessionHash = firstNonEmpty(recovery.SessionHash, meta.SessionHash)
			meta.Extension = firstNonEmpty(recovery.Extension, meta.Extension)
			meta.Declaration = firstNonEmpty(recovery.Declaration, meta.Declaration)
			meta.Executor = firstNonEmpty(recovery.Executor, meta.Executor)
			meta.PlanIdentity = firstNonEmpty(recovery.PlanIdentity, meta.PlanIdentity)
		}
	}
	if plan, ok := decodeStagePlan(record.StagePlan); ok {
		meta.Actor = firstNonEmpty(plan.Actor, meta.Actor)
		meta.AccountID = firstNonEmpty(plan.AccountID, meta.AccountID)
		meta.Role = firstNonEmpty(plan.Role, meta.Role)
		meta.SessionHash = firstNonEmpty(plan.SessionHash, meta.SessionHash)
		meta.Extension = firstNonEmpty(plan.Extension, meta.Extension)
		meta.Declaration = firstNonEmpty(plan.Declaration, meta.Declaration)
		meta.Executor = firstNonEmpty(plan.Executor, meta.Executor)
		meta.PlanIdentity = firstNonEmpty(plan.PlanIdentity, meta.PlanIdentity)
	}
	ctx = withUserWriteStageMeta(ctx, meta)
	if s.needsPlaceholderFailureProjection(record) {
		if record.FailureResultID == "" {
			return false, nil
		}
		if !s.projectFailure(ctx, object, types.UID(record.PlaceholderUID),
			record.PlaceholderResourceVersion, record.FailureResultID, failure) {
			return false, nil
		}
	}
	if record.Stage == UserWriteStageFailedIntent {
		confirmed, err := lease.ConfirmFailure(ctx, record.FailureResultID)
		if err != nil {
			return false, err
		}
		if !confirmed {
			return false, nil
		}
	}
	return lease.Finish(ctx, UserWriteStageFailedConfirmed)
}

// failCreateAtPlaceholder projects a confirmed create refusal onto the accepted
// placeholder and terminates the write at its current stage (KOSD-C-105).
func (s *Server) failCreateAtPlaceholder(ctx context.Context, lease UserWriteLease, object desiredObject, failure *Error) {
	if lease == nil || failure == nil || failure.SideEffects == SideEffectsUnknown {
		return
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return
	}
	switch record.Stage {
	case UserWriteStagePlaceholderConfirmed:
		s.failUserWriteStage(ctx, lease, UserWriteStagePlaceholderConfirmed, record.WriteID, failure, object,
			types.UID(record.PlaceholderUID), record.PlaceholderResourceVersion)
	case UserWriteStagePlaceholderIntent:
		s.failPlaceholderIntent(ctx, lease, failure)
	}
}

// failDispatchStage terminates one update, delete or direct create after a
// confirmed refusal, or abandons it when no dispatch plan was persisted.
func (s *Server) failDispatchStage(ctx context.Context, lease UserWriteLease, object desiredObject, anchorUID types.UID, anchorRV string, failure *Error) {
	if lease == nil || failure == nil || failure.SideEffects == SideEffectsUnknown {
		return
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return
	}
	if record.Stage != UserWriteStageDispatchIntent {
		return
	}
	if record.StagePlan == "" {
		s.failLocalAdmittedWrite(ctx, lease, object, anchorUID, anchorRV, failure)
		return
	}
	s.failUserWriteStage(ctx, lease, UserWriteStageDispatchIntent, record.WriteID, failure, object, anchorUID, anchorRV)
}

// failLocalAdmittedWrite records a refusal that happened before any dispatch
// intent was persisted. The lease is settled only because no side effect could
// have been sent; an unknown answer keeps it pending for recovery.
func (s *Server) failLocalAdmittedWrite(ctx context.Context, lease UserWriteLease, object desiredObject, anchorUID types.UID, anchorRV string, failure *Error) {
	if failure == nil || failure.SideEffects == SideEffectsUnknown {
		return
	}
	if lease != nil {
		record, found, err := lease.Current(ctx)
		if err != nil || !found {
			s.log.Error("read the locally refused admitted write", "object", object.Ref.String(), "error", err)
			return
		}
		s.failUserWriteStage(ctx, lease, record.Stage, record.WriteID, failure, object, anchorUID, anchorRV)
		return
	}
	s.recordFailure(ctx, object, anchorUID, failure)
}

// settleSuccessfulUserWrite advances a confirmed successful create through its
// ownership evidence step and settles the lease, or settles a confirmed
// update/delete. A caller that loses a compare-and-set re-reads and exits
// without projecting a failure (KOSD-C-128, KOSD-C-139).
func (s *Server) settleSuccessfulUserWrite(ctx context.Context, lease UserWriteLease, resultUID string) (bool, error) {
	if lease == nil {
		return true, nil
	}
	for attempt := 0; attempt < 8; attempt++ {
		record, found, err := lease.Current(ctx)
		if err != nil {
			return false, err
		}
		if !found {
			return false, nil
		}
		if record.FinishedAt != nil || record.Stage == UserWriteStageFinished || record.Stage == UserWriteStageFailedConfirmed {
			return true, nil
		}
		switch record.Stage {
		case UserWriteStageDispatchIntent:
			if record.StagePlan == "" {
				return false, nil
			}
			if resultUID == "" {
				if plan, ok := decodeStagePlan(record.StagePlan); ok {
					resultUID = plan.AnchorUID
				}
			}
			ok, err := lease.ConfirmDispatch(ctx, record.WriteID, resultUID, record.ResultResourceVersion)
			if err != nil {
				return false, err
			}
			if !ok {
				continue
			}
			continue
		case UserWriteStageFormalizationConfirmed, UserWriteStageDispatchConfirmed:
			if record.Operation != "create" {
				ok, err := lease.Finish(ctx, record.Stage)
				if err != nil {
					return false, err
				}
				if !ok {
					continue
				}
				continue
			}
			if err := s.ensureOwnershipEvidenceForRecord(ctx, record); err != nil {
				return false, err
			}
			ok, err := lease.ConfirmOwnership(ctx, record.Stage)
			if err != nil {
				return false, err
			}
			if !ok {
				continue
			}
			continue
		case UserWriteStageOwnershipConfirmed:
			ok, err := lease.Finish(ctx, UserWriteStageOwnershipConfirmed)
			if err != nil {
				return false, err
			}
			if !ok {
				continue
			}
			continue
		default:
			return false, nil
		}
	}
	return false, nil
}

func (s *Server) ensureOwnershipEvidenceForRecord(ctx context.Context, record UserWriteRecord) error {
	if record.Operation != "create" || s.ownership == nil {
		return nil
	}
	var plan UserWriteRecoveryPlan
	if record.RecoveryPlan != "" {
		if err := json.Unmarshal([]byte(record.RecoveryPlan), &plan); err != nil {
			return fmt.Errorf("decode recovery plan: %w", err)
		}
	}
	if len(plan.Object) == 0 {
		stagePlan, ok := decodeStagePlan(record.StagePlan)
		if !ok || len(stagePlan.Object) == 0 {
			return errors.New("ownership evidence requires the admitted object plan")
		}
		plan.Object = stagePlan.Object
		plan.Actor = firstNonEmpty(plan.Actor, stagePlan.Actor)
		plan.AccountID = firstNonEmpty(plan.AccountID, stagePlan.AccountID)
		plan.Extension = firstNonEmpty(plan.Extension, stagePlan.Extension)
	}
	uid := firstNonEmpty(record.ResultUID, record.PlaceholderUID)
	if current, err := s.authoritativeGet(ctx, record.Type, record.Ref); err != nil || string(current.GetUID()) != uid {
		return errors.New("ownership evidence requires the confirmed formal object UID")
	}
	return s.ensureOwnershipEvidence(ctx, plan.Actor, plan.AccountID, plan.Extension, record.Type, record.Ref, plan.Object, uid)
}

// ensureOwnershipEvidence records and reads back the one confirmed ownership
// evidence of a formal DesktopEntry create (KOSD-C-139). Evidence is only
// written when the effective spec.owner equals the actor, and the caller may
// settle the lease only after the record is readable back.
func (s *Server) ensureOwnershipEvidence(ctx context.Context, actor, accountID, extension string, objectType ObjectType, ref ObjectRef, desired map[string]any, uid string) error {
	if s.ownership == nil || objectType.Group != DesktopEntryEvidenceGroup ||
		objectType.Kind != DesktopEntryEvidenceKind {
		return nil
	}
	if actor == "" || accountID == "" || uid == "" {
		return errors.New("ownership evidence requires the confirmed actor, account and formal object UID")
	}
	if nestedText(desired, "spec", "owner") != actor {
		return nil
	}
	executor := ""
	if s.extensionWriter != nil {
		executor = ExtensionExecutorIdentity
	}
	record := AuditRecord{
		Actor:           actor,
		ActorAccountID:  accountID,
		Object:          ref,
		ObjectUID:       uid,
		ObjectGroup:     objectType.Group,
		ObjectResource:  objectType.Resource,
		ObjectNamespace: ref.Namespace,
		ObjectName:      ref.Name,
		Verb:            DesktopEntryOwnerRecorded,
		Result:          ResultAccepted,
		Source:          SourceAPI,
		Extension:       extension,
		Executor:        executor,
		OccurredAt:      s.now().UTC(),
	}
	if err := s.ownership.RecordOwnership(ctx, record); err != nil {
		return fmt.Errorf("record desktop entry ownership evidence: %w", err)
	}
	records, err := s.ownership.OwnershipEvidence(ctx, uid)
	if err != nil {
		return fmt.Errorf("read desktop entry ownership evidence: %w", err)
	}
	if len(records) != 1 {
		return fmt.Errorf("ownership evidence for %s has %d records, want 1", uid, len(records))
	}
	evidence := records[0]
	if evidence.Verb != DesktopEntryOwnerRecorded || evidence.Result != ResultAccepted ||
		evidence.Actor != actor || evidence.ActorAccountID != accountID ||
		evidence.ObjectUID != uid || evidence.ObjectGroup != objectType.Group ||
		evidence.ObjectResource != objectType.Resource || evidence.ObjectNamespace != ref.Namespace ||
		evidence.ObjectName != ref.Name {
		return fmt.Errorf("ownership evidence for %s does not match the admitted create", uid)
	}
	return nil
}

func (s *Server) extensionWriteForStage(record UserWriteRecord, plan userWriteStagePlan, install ExtensionInstall) ExtensionWrite {
	return ExtensionWrite{
		Verb:            plan.Verb,
		Type:            record.Type,
		Ref:             record.Ref,
		Extension:       firstNonEmpty(record.Extension, plan.Extension, install.Identifier),
		InstallUID:      firstNonEmpty(record.InstallationUID, install.UID),
		Declaration:     firstNonEmpty(record.Declaration, plan.Declaration, install.Declaration),
		Executor:        firstNonEmpty(record.Executor, plan.Executor, ExtensionExecutorIdentity),
		Object:          plan.Object,
		UID:             plan.AnchorUID,
		ResourceVersion: plan.ResourceVersion,
		WriteID:         record.WriteID,
		Generation:      record.DispatchGeneration,
		AccountID:       plan.AccountID,
		Username:        plan.Actor,
		Role:            plan.Role,
		SessionHash:     plan.SessionHash,
	}
}

func (s *Server) authoritativeGet(ctx context.Context, objectType ObjectType, ref ObjectRef) (*unstructured.Unstructured, error) {
	return resourceOf(s.dynamic, objectType, ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
}

// verifyAuthoritativeResult requires the executor-confirmed UID/version and
// the authoritative stored object to agree before a stage is advanced
// (KOSD-C-105, KOSD-C-128). A same-name object with a different UID never
// confirms, formalizes, records ownership or settles the lease.
func (s *Server) verifyAuthoritativeResult(ctx context.Context, record UserWriteRecord, plan userWriteStagePlan, result ExtensionWriteResult) *Error {
	switch record.Stage {
	case UserWriteStagePlaceholderIntent:
		return nil
	case UserWriteStageFormalizationIntent:
		if result.UID == "" || string(result.UID) != plan.AnchorUID {
			return pendingWriteError("正式化缺少执行器确证的占位 UID")
		}
		if result.ResourceVersion == "" {
			return pendingWriteError("正式化缺少执行器确证的提交版本")
		}
		current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
		if err != nil {
			return pendingWriteError("正式化结果尚未权威可读")
		}
		if string(current.GetUID()) != plan.AnchorUID || current.GetLabels()[PlaceholderLabel] != "" {
			return pendingWriteError("正式化后的对象身份或占位标记尚未确认")
		}
		return nil
	case UserWriteStageDispatchIntent:
		switch plan.Verb {
		case VerbDelete:
			current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
			if apierrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return pendingWriteError("删除结果尚未权威可读")
			}
			if plan.AnchorUID != "" && string(current.GetUID()) != plan.AnchorUID {
				return nil
			}
			return pendingWriteError("原对象 UID 尚未在权威读回中消失")
		case VerbCreate:
			if result.UID == "" {
				return pendingWriteError("直接创建缺少执行器确证的 UID")
			}
			if result.ResourceVersion == "" {
				return pendingWriteError("直接创建缺少执行器确证的提交版本")
			}
			current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
			if err != nil || string(current.GetUID()) != string(result.UID) {
				return pendingWriteError("直接创建的对象 UID 尚未权威确认")
			}
			return nil
		case VerbUpdate:
			expected := plan.AnchorUID
			if expected == "" {
				expected = string(result.UID)
			}
			if result.ResourceVersion == "" {
				return pendingWriteError("更新缺少执行器确证的提交版本")
			}
			if result.UID != "" && expected != "" && string(result.UID) != expected {
				return pendingWriteError("更新结果的对象 UID 与计划不符")
			}
			current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
			if err != nil || string(current.GetUID()) != expected {
				return pendingWriteError("更新的对象 UID 尚未权威确认")
			}
			return nil
		}
	}
	return nil
}

// recoverPreparedStage queries the executor's retained answer for one
// persisted stage intent and advances or terminates the stage. A replay uses
// the same stable dispatch ID and binding, so the executor's claim prevents a
// second storage effect (KOSD-C-128).
func (s *Server) recoverPreparedStage(ctx context.Context, lease UserWriteLease, record UserWriteRecord, plan userWriteStagePlan, install ExtensionInstall) (bool, error) {
	if s.extensionWriter == nil {
		return false, nil
	}
	if s.userWriteDispatchInFlight(record.WriteID) {
		return false, nil
	}
	write := s.extensionWriteForStage(record, plan, install)
	var (
		state   ExtensionWriteRecoveryState
		failure *Error
	)
	switch recoverer := s.extensionWriter.(type) {
	case ExtensionWriteStateRecovery:
		queried, err := recoverer.RecoverWriteState(ctx, write)
		if err != nil {
			// Unreadable evidence never authorizes a resubmission.
			return false, nil
		}
		state = queried
	case ExtensionWriteRecovery:
		uid, queryFailure, found := recoverer.RecoverWrite(ctx, write)
		if queryFailure != nil && queryFailure.SideEffects == SideEffectsUnknown {
			return false, nil
		}
		if !found {
			state.State = WriteRecoveryUnclaimed
		} else if queryFailure != nil {
			state = ExtensionWriteRecoveryState{State: WriteRecoveryConfirmed, Failure: queryFailure}
		} else {
			state = ExtensionWriteRecoveryState{State: WriteRecoveryConfirmed, UID: uid}
		}
	default:
		state.State = WriteRecoveryUnclaimed
	}
	if state.State == WriteRecoveryUnclaimed {
		if permitFailure := s.permitUserWriteDispatch(ctx, lease, &write); permitFailure != nil {
			return false, nil
		}
		release, acquired := s.beginUserWriteDispatch(record.WriteID)
		if !acquired {
			return false, nil
		}
		var result ExtensionWriteResult
		if writer, ok := s.extensionWriter.(ExtensionWriteResultWriter); ok {
			result, failure = writer.SubmitResult(ctx, write)
		} else {
			result.UID, failure = s.extensionWriter.Submit(ctx, write)
		}
		release()
		if failure != nil && failure.SideEffects == SideEffectsUnknown {
			return false, nil
		}
		if failure == nil {
			state = ExtensionWriteRecoveryState{
				State: WriteRecoveryConfirmed, UID: result.UID, ResourceVersion: result.ResourceVersion,
			}
		}
	}
	if state.State == WriteRecoverySealed && state.Failure == nil {
		state.Failure = unavailableWriteError("执行方已封存该写入，未发出存储调用")
	}
	if state.State == WriteRecoveryClaimed {
		return false, nil
	}
	if failure == nil && state.Failure != nil && state.Failure.SideEffects != SideEffectsUnknown {
		failure = state.Failure
	}
	if failure != nil && failure.SideEffects != SideEffectsUnknown {
		anchorUID := types.UID(plan.AnchorUID)
		if record.Stage == UserWriteStagePlaceholderIntent {
			anchorUID = ""
		}
		stageCtx := withUserWriteStageMeta(ctx, stageMetaFromPlan(plan))
		object := desiredObject{
			Ref:    record.Ref,
			Type:   record.Type,
			Object: &unstructured.Unstructured{Object: plan.Object},
		}
		s.failUserWriteStage(stageCtx, lease, record.Stage, record.WriteID, failure, object, anchorUID, plan.AnchorResourceVersion)
		return true, nil
	}
	if failure != nil {
		return false, nil
	}
	result := ExtensionWriteResult{UID: state.UID, ResourceVersion: state.ResourceVersion}
	switch record.Stage {
	case UserWriteStagePlaceholderIntent:
		if result.UID == "" || result.ResourceVersion == "" {
			return false, nil
		}
		current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
		if err != nil || string(current.GetUID()) != string(result.UID) {
			return false, nil
		}
		labels := current.GetLabels()
		if labels[PlaceholderLabel] == "" || labels[PlaceholderPlanLabel] != plan.PlanIdentity {
			return false, nil
		}
		ok, err := lease.ConfirmPlaceholder(ctx, record.WriteID, string(result.UID), result.ResourceVersion)
		return ok, err
	case UserWriteStageFormalizationIntent:
		if confirmationErr := s.verifyAuthoritativeResult(ctx, record, plan, result); confirmationErr != nil {
			return false, nil
		}
		ok, err := lease.ConfirmFormalization(ctx, record.WriteID)
		return ok, err
	case UserWriteStageDispatchIntent:
		if confirmationErr := s.verifyAuthoritativeResult(ctx, record, plan, result); confirmationErr != nil {
			return false, nil
		}
		resultUID := plan.AnchorUID
		if result.UID != "" {
			resultUID = string(result.UID)
		}
		ok, err := lease.ConfirmDispatch(ctx, record.WriteID, resultUID, result.ResourceVersion)
		return ok, err
	default:
		return false, nil
	}
}

// resumeFormalization turns one confirmed placeholder into the desired object
// after a process replacement: the saved plan is judged again, the exact
// update payload is persisted as formalization_intent, and only then is one
// update dispatched under its stable dispatch ID (KOSD-C-128).
func (s *Server) resumeFormalization(ctx context.Context, lease UserWriteLease, record UserWriteRecord, install ExtensionInstall) (bool, error) {
	var plan UserWriteRecoveryPlan
	if err := json.Unmarshal([]byte(record.RecoveryPlan), &plan); err != nil {
		return false, nil
	}
	if plan.PlanIdentity == "" || len(plan.Object) == 0 ||
		nestedText(plan.Object, "metadata", "name") != record.Ref.Name ||
		nestedText(plan.Object, "metadata", "namespace") != record.Ref.Namespace ||
		text(plan.Object["kind"]) != record.Type.Kind {
		return false, nil
	}
	object := desiredObject{
		Ref:    record.Ref,
		Type:   record.Type,
		Object: &unstructured.Unstructured{Object: plan.Object},
	}
	current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
	if err != nil {
		return false, nil
	}
	labels := current.GetLabels()
	if record.PlaceholderUID == "" || string(current.GetUID()) != record.PlaceholderUID ||
		labels[PlaceholderLabel] == "" || labels[PlaceholderPlanLabel] != plan.PlanIdentity {
		return false, nil
	}
	if failure := s.judgeReferences(ctx, object.Object, nil); failure != nil {
		if failure.SideEffects == SideEffectsUnknown {
			return false, nil
		}
		stageCtx := withUserWriteStageMeta(ctx, stageMetaFromRecoveryPlan(plan))
		s.failUserWriteStage(stageCtx, lease, UserWriteStagePlaceholderConfirmed, record.WriteID, failure, object,
			types.UID(record.PlaceholderUID), current.GetResourceVersion())
		return true, nil
	}
	updated := applyDesired(current, object.Object)
	if updatedLabels := updated.GetLabels(); updatedLabels != nil {
		delete(updatedLabels, PlaceholderLabel)
		if len(updatedLabels) == 0 {
			unstructured.RemoveNestedField(updated.Object, "metadata", "labels")
		} else {
			updated.SetLabels(updatedLabels)
		}
	}
	stagePlan := userWriteStagePlan{
		Verb:                  VerbUpdate,
		Object:                updated.Object,
		ResourceVersion:       current.GetResourceVersion(),
		AnchorUID:             string(current.GetUID()),
		AnchorResourceVersion: current.GetResourceVersion(),
		PlanIdentity:          plan.PlanIdentity,
		Actor:                 plan.Actor,
		AccountID:             plan.AccountID,
		Role:                  plan.Role,
		SessionHash:           plan.SessionHash,
		Extension:             plan.Extension,
		Declaration:           firstNonEmpty(record.Declaration, plan.Declaration),
		Executor:              firstNonEmpty(record.Executor, plan.Executor, ExtensionExecutorIdentity),
	}
	encoded, encodeFailure := encodeStagePlan(stagePlan)
	if encodeFailure != nil {
		return false, nil
	}
	writeID, prepared, err := lease.PrepareFormalization(ctx, encoded)
	if err != nil || !prepared {
		return false, err
	}
	if s.extensionWriter == nil {
		return false, nil
	}
	write := s.extensionWriteForStage(record, stagePlan, install)
	write.WriteID = writeID
	if permitFailure := s.permitUserWriteDispatch(ctx, lease, &write); permitFailure != nil {
		return false, nil
	}
	release, acquired := s.beginUserWriteDispatch(writeID)
	if !acquired {
		return false, nil
	}
	var (
		result  ExtensionWriteResult
		failure *Error
	)
	if writer, ok := s.extensionWriter.(ExtensionWriteResultWriter); ok {
		result, failure = writer.SubmitResult(ctx, write)
	} else {
		result.UID, failure = s.extensionWriter.Submit(ctx, write)
	}
	release()
	if failure != nil {
		if failure.SideEffects == SideEffectsUnknown {
			return false, nil
		}
		stageCtx := withUserWriteStageMeta(ctx, stageMetaFromRecoveryPlan(plan))
		s.failUserWriteStage(stageCtx, lease, UserWriteStageFormalizationIntent, writeID, failure, object,
			types.UID(record.PlaceholderUID), current.GetResourceVersion())
		return true, nil
	}
	verifyRecord := record
	verifyRecord.Stage = UserWriteStageFormalizationIntent
	if confirmationErr := s.verifyAuthoritativeResult(ctx, verifyRecord, stagePlan, result); confirmationErr != nil {
		return false, nil
	}
	ok, err := lease.ConfirmFormalization(ctx, writeID)
	return ok, err
}

// RecoverAdmittedWrite drives one pending admitted ordinary write through its
// persisted stage machine. It resumes only the exact persisted intent, never
// derives a new dispatch ID for an unresolved stage, and settles the original
// lease only after every stage and the ownership evidence are confirmed
// (KOSD-C-128, KOSD-C-139).
func (s *Server) RecoverAdmittedWrite(ctx context.Context, record UserWriteRecord) (bool, error) {
	if s.userWriteAdmission == nil {
		return false, nil
	}
	lease, found, err := s.userWriteAdmission.UserWrite(ctx, record.ID)
	if err != nil || !found || lease == nil {
		return false, err
	}
	for attempt := 0; attempt < 12; attempt++ {
		current, found, err := lease.Current(ctx)
		if err != nil {
			return false, err
		}
		if !found {
			return false, nil
		}
		if current.FinishedAt != nil || current.Stage == UserWriteStageFinished {
			return true, nil
		}
		if current.BatchKey != "" {
			batch, batchFound, batchErr := s.readUserWriteBatch(ctx, current.BatchKey)
			if batchErr != nil {
				return false, batchErr
			}
			if batchFound {
				switch batch.State {
				case "", UserWriteBatchAccepted:
					// The whole batch was published; advance its original writes.
				case UserWriteBatchPreparing:
					// Only required placeholder creates may run before publication;
					// updates, deletes and direct creates wait for acceptance.
					if current.Operation != "create" || current.CreateMode == "direct" {
						return false, nil
					}
					writes, writeErr := s.reloadBatchWrites(ctx, batch.Key)
					if writeErr != nil {
						return false, writeErr
					}
					published, failure := s.drivePersistedBatchPrepare(ctx, batch, writes)
					if failure != nil || !published {
						return false, nil
					}
					continue
				case UserWriteBatchPrepareFailed:
					cleaned, cleanupErr := s.cleanupPersistedBatch(ctx, batch.Key)
					if cleanupErr != nil || !cleaned {
						return false, cleanupErr
					}
					return true, nil
				default:
					return false, nil
				}
			}
		}
		install := s.installFor(current.Type)
		if install.UID == "" {
			install.UID = current.InstallationUID
		}
		switch current.Stage {
		case UserWriteStagePlaceholderIntent:
			if current.StagePlan == "" {
				// An admitted write without a persisted plan is retained as
				// pending rather than inferred to have no side effect
				// (KOSD-C-12, KOSD-C-105).
				return false, nil
			}
			plan, ok := decodeStagePlan(current.StagePlan)
			if !ok || plan.Verb != VerbCreate {
				return false, nil
			}
			progressed, err := s.recoverPreparedStage(ctx, lease, current, plan, install)
			if err != nil {
				return false, err
			}
			if !progressed {
				return false, nil
			}
		case UserWriteStagePlaceholderConfirmed:
			progressed, err := s.resumeFormalization(ctx, lease, current, install)
			if err != nil {
				return false, err
			}
			if !progressed {
				return false, nil
			}
		case UserWriteStageFormalizationIntent, UserWriteStageDispatchIntent:
			if current.Stage == UserWriteStageDispatchIntent && current.StagePlan == "" {
				// A placeholder-free idempotent write persists no dispatch
				// plan because it has no side effect to send; settle it once
				// the admission is readable (KOSD-C-105, KOSD-C-128).
				return lease.Finish(ctx, UserWriteStageDispatchIntent)
			}
			plan, ok := decodeStagePlan(current.StagePlan)
			if !ok {
				return false, nil
			}
			progressed, err := s.recoverPreparedStage(ctx, lease, current, plan, install)
			if err != nil {
				return false, err
			}
			if !progressed {
				return false, nil
			}
		case UserWriteStageFormalizationConfirmed, UserWriteStageDispatchConfirmed, UserWriteStageOwnershipConfirmed:
			settled, err := s.settleSuccessfulUserWrite(ctx, lease, "")
			if err != nil {
				return false, err
			}
			return settled, nil
		case UserWriteStageFailedIntent, UserWriteStageFailedConfirmed:
			return s.completeFailedUserWrite(ctx, lease, current)
		default:
			return false, nil
		}
	}
	return false, nil
}

// completeFailedUserWrite finishes a confirmed refusal whose lease was held
// back because the failure projection or finish did not land. It re-verifies
// the projection on the original object identity before releasing the lease
// (KOSD-C-105, KOSD-C-128).
func (s *Server) completeFailedUserWrite(ctx context.Context, lease UserWriteLease, current UserWriteRecord) (bool, error) {
	return s.settleFailedUserWrite(ctx, lease, current)
}
