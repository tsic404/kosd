package instance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// The preview-confirm-v1 instance action surface (APPSTORE-C-84, APPSTORE-C-88,
// KOSD-C-140, KOSD-C-141). The three preflights compute a plan without writing
// anything and, when the plan is executable, issue a one-time preview reference
// bound to the session, the target and the preview basis. The three
// confirmations verify that reference, check the C-123 receipt, and on a first
// submission perform the conditional write under the shared ordering transaction
// of KOSD-C-141.

// PreflightResponse is the C-84 preflight envelope: the instance, the action,
// the observation time, the plan and the classified refusal. A confirmation is
// present only when the plan is executable; a refusal never carries one.
type PreflightResponse struct {
	Application  v1beta1.ObjectRef `json:"application"`
	Action       string            `json:"action"`
	ObservedAt   time.Time         `json:"observedAt"`
	Plan         any               `json:"plan"`
	Refusal      *Refusal          `json:"refusal"`
	Confirmation *Confirmation     `json:"confirmation,omitempty"`
}

// Refusal is one classified reason an instance action may not be confirmed
// (APPSTORE-C-84).
type Refusal struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Confirmation is the single confirmation descriptor a preflight returns when
// the plan is executable (APPSTORE-C-84).
type Confirmation struct {
	Method string         `json:"method"`
	Path   string         `json:"path"`
	Body   map[string]any `json:"body"`
}

// ConfirmationResponse is the 202 body a confirmation returns once the write
// is attributed (APPSTORE-C-84, KOSD-C-141).
type ConfirmationResponse struct {
	Accepted    bool           `json:"accepted"`
	Application ApplicationRef `json:"application"`
}

// ApplicationRef identifies the instance a confirmation was accepted for.
type ApplicationRef struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

// v1UpgradePreflight computes the app-center upgrade preflight of one instance
// against a catalogue candidate (APPSTORE-C-84, KOSD-C-141). It resolves the
// offered snapshot from the instance's catalogue attribution and the offer
// record, computes the plan, and issues a preview reference when the plan is
// executable. A business refusal returns 200 with the refusal and no
// confirmation; a dependency that cannot answer returns 503.
func (s *Service) v1UpgradePreflight(ctx context.Context, session identity.Session, namespace, name, targetDigest string) (PreflightResponse, *controlplane.Error) {
	observed, application, failure := s.instance(ctx, namespace, name)
	if failure != nil {
		return PreflightResponse{}, failure
	}
	ref := objectRefOf(observed.Object)
	if failure := s.authorize(ctx, controlplane.VerbUpdate, ref, observed.Object); failure != nil {
		return PreflightResponse{}, failure
	}
	baseline, source, entry, baselineErr := s.catalogueBaseline(ctx, ref, application)
	if baselineErr != nil {
		return PreflightResponse{}, baselineErr
	}
	if source == "" || entry == "" {
		return refusalResponse(ref, extension.InstanceActionUpgrade, observed.ObservedAt, nil, &Refusal{
			Code:    app.UpgradeRefusedTargetUnavailable,
			Message: "该实例没有目录归属，不提供升级目标",
		}), nil
	}
	if s.offers == nil {
		return PreflightResponse{}, offerUnavailable(ref)
	}
	offer, err := s.offers.Get(ctx, source, entry)
	if err != nil {
		return PreflightResponse{}, offerUnavailable(ref)
	}
	if offer == nil || !offer.Published || offer.Digest != targetDigest {
		return refusalResponse(ref, extension.InstanceActionUpgrade, observed.ObservedAt, nil, &Refusal{
			Code:    app.UpgradeRefusedTargetUnavailable,
			Message: "所选更新目标不再提供，请重新读取所选实例并预检新候选",
		}), nil
	}
	candidateObject, candidate, found, err := s.readDefinition(ctx, offer.SnapshotName)
	if err != nil || !found || offer.SnapshotUID == "" || string(candidateObject.GetUID()) != offer.SnapshotUID ||
		candidate.Spec.Package.Digest != targetDigest ||
		candidate.Labels[catalogue.SourceLabel] != source || candidate.Labels[catalogue.EntryLabel] != entry {
		return PreflightResponse{}, candidateUnavailable(ref)
	}
	plan, refusal, err := app.PlanUpgrade(application, baseline, candidate)
	if err != nil {
		return PreflightResponse{}, internalFailure("升级预检无法计算", ref)
	}
	if refusal != nil {
		return refusalResponse(ref, extension.InstanceActionUpgrade, observed.ObservedAt, plan, &Refusal{
			Code:    refusal.Code,
			Message: refusal.Message,
		}), nil
	}
	return s.issuePreflight(ctx, session, ref, application, extension.InstanceActionUpgrade, plan, offer)
}

// v1RollbackPreflight computes the v1 rollback preflight envelope of one
// instance (APPSTORE-C-88). It reuses the C-120 plan, maps the old refusal codes
// to the C-84 envelope, and issues a preview reference when the rollback is
// executable.
func (s *Service) v1RollbackPreflight(ctx context.Context, session identity.Session, namespace, name string) (PreflightResponse, *controlplane.Error) {
	observed, application, failure := s.instance(ctx, namespace, name)
	if failure != nil {
		return PreflightResponse{}, failure
	}
	ref := objectRefOf(observed.Object)
	if failure := s.authorize(ctx, controlplane.VerbUpdate, ref, observed.Object); failure != nil {
		return PreflightResponse{}, failure
	}
	definition, err := s.definition(ctx, application.Spec.DefinitionRef)
	if err != nil {
		return PreflightResponse{}, clusterFailure(err, ref)
	}
	plan, refusal, err := app.PlanRollbackV1(application, definition)
	if err != nil {
		return PreflightResponse{}, internalFailure("回滚预检无法计算", ref)
	}
	if refusal != nil {
		code, message, known := mapRollbackRefusal(refusal)
		if !known {
			return PreflightResponse{}, preflightFailure(ref, "回滚预检拒绝原因无法权威归类")
		}
		var output any
		if refusal.Code == app.RollbackRefusedIrreversible {
			output = plan
		}
		return refusalResponse(ref, extension.InstanceActionRollback, observed.ObservedAt, output, &Refusal{Code: code, Message: message}), nil
	}
	claims, claimErr := s.buildClaims(ctx, session, ref, application, extension.InstanceActionRollback, "", nil)
	if claimErr != nil {
		return PreflightResponse{}, claimErr
	}
	return s.issueConfirmation(ctx, claims, ref, extension.InstanceActionRollback, plan)
}

// v1UninstallPreflight computes the v1 uninstall preflight envelope of one
// instance (APPSTORE-C-88). It reuses the C-122 plan, judges the current
// authoritative uninstall gate, and issues a preview reference when the
// uninstall is executable.
func (s *Service) v1UninstallPreflight(ctx context.Context, session identity.Session, namespace, name string) (PreflightResponse, *controlplane.Error) {
	observed, application, failure := s.instance(ctx, namespace, name)
	if failure != nil {
		return PreflightResponse{}, failure
	}
	ref := objectRefOf(observed.Object)
	if failure := s.authorize(ctx, controlplane.VerbDelete, ref, observed.Object); failure != nil {
		return PreflightResponse{}, failure
	}
	endpoints, err := s.endpoints(ctx, application.Spec.Namespace)
	if err != nil {
		return PreflightResponse{}, clusterFailure(err, ref)
	}
	blocked := make([]v1beta1.ObjectRef, 0)
	if application.Status.Uninstall != nil {
		blocked = append(blocked, application.Status.Uninstall.Blocked...)
	}
	projection := controlplane.ProjectUninstallBlockers(ctx, s.authorizer, blocked, s.blockerLookup(ctx))
	filtered := *application
	if application.Status.Uninstall != nil {
		status := *application.Status.Uninstall
		status.Blocked = append([]v1beta1.ObjectRef(nil), projection.Visible...)
		filtered.Status.Uninstall = &status
	}
	plan := app.PlanUninstall(&filtered, endpoints)
	if len(blocked) > 0 && projection.Message != "" {
		replaced := false
		for index := range plan.Warnings {
			if plan.Warnings[index].Code == app.UninstallWarningBlocked {
				plan.Warnings[index].Message = projection.Message
				replaced = true
				break
			}
		}
		if !replaced {
			plan.Warnings = append([]app.PlanWarning{{
				Code:    app.UninstallWarningBlocked,
				Message: projection.Message,
			}}, plan.Warnings...)
		}
	}
	refusal := uninstallRefusal(application, projection.Message)
	if refusal != nil {
		return refusalResponse(ref, extension.InstanceActionUninstall, observed.ObservedAt, plan, refusal), nil
	}
	claims, claimErr := s.buildClaims(ctx, session, ref, application, extension.InstanceActionUninstall, "", nil)
	if claimErr != nil {
		return PreflightResponse{}, claimErr
	}
	return s.issueConfirmation(ctx, claims, ref, extension.InstanceActionUninstall, plan)
}

// v1Confirm verifies one confirmation and, on a first submission, performs the
// conditional write under the shared ordering transaction (APPSTORE-C-84,
// KOSD-C-141). It first checks the session, the negotiation and the body shape,
// then the preview reference, then the C-123 receipt. A first submission
// reserves the claim, writes the target and completes the receipt in one
// attribution.
func (s *Service) v1Confirm(ctx context.Context, session identity.Session, namespace, name, action, previewRef string) (ConfirmationResponse, *controlplane.Error) {
	ref := instanceRef(namespace, name)
	if s.receipts == nil || s.dynamic == nil {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	if previewRef == "" {
		return ConfirmationResponse{}, invalidActionRequest(ref, "确认正文缺少 previewRef")
	}
	if s.previewRefs == nil {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	claims, err := s.previewRefs.Verify(ctx, previewRef, s.now().UTC())
	switch {
	case errors.Is(err, ErrPreviewKeyringUnavailable):
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	case err != nil:
		// An expired reference still answers 409, but an authenticated expired
		// reference names the pending receipt it was issued for; settle that
		// internal receipt from the authoritative terminal record without
		// writing or returning 202 (KOSD-C-123, KOSD-C-141).
		if expired, ok := s.previewRefs.VerifyExpired(ctx, previewRef, s.now().UTC()); ok {
			s.settlePendingClaim(ctx, expired.TargetUID, expired.ConfirmationID)
		}
		return ConfirmationResponse{}, previewStale(ref)
	}
	if claims.Action != action || claims.Namespace != namespace || claims.Name != name {
		return ConfirmationResponse{}, previewStale(ref)
	}
	if claims.Account != session.Username || claims.SessionID != session.TokenHash() {
		return ConfirmationResponse{}, actionForbidden(ref)
	}
	stored, err := s.receipts.Get(ctx, claims.TargetUID, claims.ConfirmationID)
	if err != nil {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	if stored != nil {
		return s.resumeStoredReceipt(ctx, session, stored, ref)
	}
	return s.firstConfirm(ctx, session, claims, action, ref)
}

// resumeStoredReceipt revalidates the original session's current
// authorization and then answers an already accepted confirmation from its
// receipt or recovers a pending one from the authoritative terminal record
// (APPSTORE-C-84, KOSD-C-141).
func (s *Service) resumeStoredReceipt(ctx context.Context, session identity.Session, stored *change.Receipt, ref v1beta1.ObjectRef) (ConfirmationResponse, *controlplane.Error) {
	if failure := s.authorizeStoredReceipt(ctx, session, stored); failure != nil {
		return ConfirmationResponse{}, failure
	}
	if stored.State == change.ReceiptAccepted && stored.Response != "" {
		return decodeStoredResponse(stored.Response, ref)
	}
	if stored.State == change.ReceiptPending {
		return s.recoverPending(ctx, stored, ref)
	}
	return ConfirmationResponse{}, confirmationUnavailable(ref)
}

// authorizeStoredReceipt revalidates the current write authorization before a
// stored receipt or a pending recovery can answer 202 (APPSTORE-C-84). A
// surviving original instance is judged against its current object; a deleted
// original instance is judged only from the C-123 deleted-instance facts and
// the session's current role, never from a same-name replacement object.
func (s *Service) authorizeStoredReceipt(ctx context.Context, session identity.Session, stored *change.Receipt) *controlplane.Error {
	ref := instanceRef(stored.Namespace, stored.Name)
	if stored.Account != session.Username || stored.SessionID != session.TokenHash() {
		return actionForbidden(ref)
	}
	if s.source == nil {
		return confirmationUnavailable(ref)
	}
	if stored.Namespace != "" && stored.Name != "" {
		observed, err := s.source.Get(ctx, applicationType, stored.Namespace, stored.Name)
		switch {
		case err == nil:
			uid, _, _ := unstructured.NestedString(observed.Object, "metadata", "uid")
			if uid == "" || uid != stored.InstanceUID {
				// A same-name replacement with another UID is not the instance
				// the receipt belongs to; its authorization must not be read.
				break
			}
			return s.authorizeConfirmation(ctx, stored.Action, ref, observed.Object)
		case isNotFound(err):
		default:
			return confirmationUnavailable(ref)
		}
	}
	if session.Role == write.RoleOwner {
		return nil
	}
	if session.Role == write.RoleMember && stored.Owner != "" && stored.Owner == session.Username {
		return nil
	}
	return actionForbidden(ref)
}

// authorizeConfirmation judges one confirmation against the current target
// (APPSTORE-C-84). A refusal is instanceActionForbidden; an unavailable rule
// set is a retryable confirmation failure.
func (s *Service) authorizeConfirmation(ctx context.Context, action string, ref v1beta1.ObjectRef, object map[string]any) *controlplane.Error {
	if s.authorizer == nil {
		return confirmationUnavailable(ref)
	}
	_, err := s.authorizer.Decide(ctx, controlplane.Request{
		Verb: confirmationVerb(action), Ref: kernelRef(ref), Object: object, Current: object,
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, controlplane.ErrUnavailable):
		return confirmationUnavailable(ref)
	default:
		return actionForbidden(ref)
	}
}

// recoverPending resumes a confirmation whose receipt is still pending after
// a restart or an interrupted response (KOSD-C-123, KOSD-C-141). It reads the
// running kernel's authoritative terminal record for the storage request: a
// committed write completes the original receipt, a rejected write releases
// the placeholder without generating a receipt, and an unknown result keeps
// blocking without a second write.
func (s *Service) recoverPending(ctx context.Context, stored *change.Receipt, ref v1beta1.ObjectRef) (ConfirmationResponse, *controlplane.Error) {
	response, settled, err := s.settleReceipt(ctx, stored)
	if err != nil || !settled {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	if response == nil {
		return ConfirmationResponse{}, previewStale(ref)
	}
	return *response, nil
}

// settleReceipt resolves one pending receipt from the running kernel's
// authoritative terminal record of its write (KOSD-C-123, KOSD-C-141). It
// returns a non-nil response when the write committed, nil when the write was
// rejected and released, and settled=false when the outcome is still unknown or
// the receipt is no longer pending. It never performs a second write.
func (s *Service) settleReceipt(ctx context.Context, stored *change.Receipt) (*ConfirmationResponse, bool, error) {
	if stored == nil || stored.State != change.ReceiptPending || s.terminal == nil || stored.StorageKey == "" {
		return nil, false, nil
	}
	outcome, known, err := s.terminal.Outcome(ctx, stored.StorageKey)
	if err != nil || !known || !outcome.Known() {
		return nil, false, err
	}
	if outcome.Rejected {
		if err := s.receipts.ReleaseClaim(ctx, stored.InstanceUID, stored.ConfirmationID, stored.StorageKey); err != nil {
			return nil, false, err
		}
		return nil, true, nil
	}
	if !outcome.Committed {
		return nil, false, nil
	}
	response := ConfirmationResponse{
		Accepted: true,
		Application: ApplicationRef{
			Namespace: stored.Namespace,
			Name:      stored.Name,
			UID:       stored.InstanceUID,
		},
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return nil, false, err
	}
	visibility := change.Visibility{
		Owner:       stored.Owner,
		Members:     append([]string(nil), stored.Members...),
		AllowGuests: stored.AllowGuests,
	}
	if err := s.receipts.CompleteClaim(ctx, stored.InstanceUID, stored.ConfirmationID,
		string(encoded), stored.StorageKey, visibility, s.now().UTC()); err != nil {
		return nil, false, err
	}
	return &response, true, nil
}

// RecoverPending settles every pending receipt the control-plane database
// holds from the authoritative terminal record of its write (KOSD-C-123,
// KOSD-C-141). A restart, an expired preview reference or an ended session
// leaves the internal receipt and its catalogue placeholder recoverable without
// a consumer resubmitting a valid reference; an unknown outcome stays pending.
func (s *Service) RecoverPending(ctx context.Context) error {
	if s.receipts == nil || s.terminal == nil {
		return nil
	}
	pending, err := s.receipts.Pending(ctx)
	if err != nil {
		return err
	}
	for index := range pending {
		if _, _, err := s.settleReceipt(ctx, &pending[index]); err != nil {
			return err
		}
	}
	return nil
}

// recoverInstancePending settles the pending receipts of one instance before a
// new confirmation claims that instance again (KOSD-C-141).
func (s *Service) recoverInstancePending(ctx context.Context, instanceUID string) error {
	if s.receipts == nil || s.terminal == nil {
		return nil
	}
	pending, err := s.receipts.Pending(ctx)
	if err != nil {
		return err
	}
	for index := range pending {
		if pending[index].InstanceUID != instanceUID {
			continue
		}
		if _, _, err := s.settleReceipt(ctx, &pending[index]); err != nil {
			return err
		}
	}
	return nil
}

// settlePendingClaim settles one named pending receipt when its preview
// reference is presented after expiry. The caller still answers the request
// with the stale-reference refusal (KOSD-C-141).
func (s *Service) settlePendingClaim(ctx context.Context, instanceUID, confirmationID string) {
	if s.receipts == nil || s.terminal == nil {
		return
	}
	stored, err := s.receipts.Get(ctx, instanceUID, confirmationID)
	if err != nil || stored == nil || stored.State != change.ReceiptPending {
		return
	}
	_, _, _ = s.settleReceipt(ctx, stored)
}

// firstConfirm performs the first submission of one confirmation: it re-reads
// the instance, re-verifies the authorization and the preview basis, reserves
// the shared ordering claim, writes the target and completes the receipt
// (KOSD-C-141).
func (s *Service) firstConfirm(ctx context.Context, session identity.Session, claims PreviewClaims, action string, ref v1beta1.ObjectRef) (ConfirmationResponse, *controlplane.Error) {
	observed, err := s.source.Get(ctx, applicationType, claims.Namespace, claims.Name)
	if err != nil {
		if isNotFound(err) {
			if response, failure, found := s.resumeKnownReceipt(ctx, session, claims, ref); found {
				return response, failure
			}
			return ConfirmationResponse{}, previewStale(ref)
		}
		return ConfirmationResponse{}, clusterFailure(err, ref)
	}
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(observed.Object, application); err != nil {
		return ConfirmationResponse{}, internalFailure("读取实例状态失败", ref)
	}
	uid, _, _ := unstructured.NestedString(observed.Object, "metadata", "uid")
	if uid != claims.TargetUID {
		if response, failure, found := s.resumeKnownReceipt(ctx, session, claims, ref); found {
			return response, failure
		}
		return ConfirmationResponse{}, previewStale(ref)
	}
	if failure := s.authorizeConfirmation(ctx, action, ref, observed.Object); failure != nil {
		return ConfirmationResponse{}, failure
	}
	basis, reviewedOffer, facts, basisErr := s.reviewPreviewBasis(ctx, application, claims)
	if basisErr != nil {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	if basis != claims.BasisDigest {
		if response, failure, found := s.resumeKnownReceipt(ctx, session, claims, ref); found {
			return response, failure
		}
		return ConfirmationResponse{}, previewStale(ref)
	}
	if action == extension.InstanceActionRollback &&
		(facts.previousRenderDigest == "" || facts.appliedRenderDigest == "" ||
			application.Status.Applied == nil || application.Status.PreviousApplied == nil ||
			application.Status.Applied.RenderDigest != facts.appliedRenderDigest ||
			application.Status.PreviousApplied.RenderDigest != facts.previousRenderDigest) {
		return ConfirmationResponse{}, previewStale(ref)
	}
	if action == extension.InstanceActionRollback &&
		(app.InFlightRollback(application) || application.Status.Phase != app.PhaseReady) {
		return ConfirmationResponse{}, previewStale(ref)
	}
	revalidated := &unstructured.Unstructured{Object: observed.Object}
	visibility := receiptVisibility(application)
	claim := change.ReceiptClaim{
		InstanceUID:    claims.TargetUID,
		Namespace:      claims.Namespace,
		Name:           claims.Name,
		ConfirmationID: claims.ConfirmationID,
		Action:         action,
		Account:        session.Username,
		SessionID:      session.TokenHash(),
		ExpiresAt:      claims.IssuedAt.Add(PreviewRefTTL),
		Visibility:     visibility,
	}
	if action == extension.InstanceActionUpgrade {
		if reviewedOffer == nil {
			if response, failure, found := s.resumeKnownReceipt(ctx, session, claims, ref); found {
				return response, failure
			}
			return ConfirmationResponse{}, previewStale(ref)
		}
		claim.Offer = reviewedOffer
		if application.Status.UpgradeHold != nil && application.Spec.DefinitionRef == reviewedOffer.SnapshotName {
			claim.RetryKey = application.Status.UpgradeHold.RollbackID
		}
	}
	reservation, err := s.receipts.ReserveClaim(ctx, claim)
	if errors.Is(err, change.ErrInstancePending) {
		// A previous confirmation of this instance is still pending; settle it
		// from the authoritative terminal record so a new session or reference
		// is not blocked forever by an outcome already known (KOSD-C-141).
		if recoverErr := s.recoverInstancePending(ctx, claims.TargetUID); recoverErr == nil {
			reservation, err = s.receipts.ReserveClaim(ctx, claim)
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, change.ErrOfferStale), errors.Is(err, change.ErrRetryAccepted),
			errors.Is(err, change.ErrOfferNotPublished):
			return ConfirmationResponse{}, previewStale(ref)
		default:
			// An offer or instance still held by a pending confirmation keeps its
			// result unknown, so the caller retries with 503 instead of a stale
			// 409 (KOSD-C-141).
			return ConfirmationResponse{}, confirmationUnavailable(ref)
		}
	}
	if reservation.Replay != nil {
		return s.resumeStoredReceipt(ctx, session, reservation.Replay, ref)
	}
	storageKey := reservation.StorageKey
	if storageKey == "" {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	response, noWrite, writeErr := s.confirmWrite(ctx, application, revalidated, claims, action, reviewedOffer, facts, storageKey)
	if writeErr != nil {
		if noWrite {
			// The storage call was never issued, so the pending claim can be
			// attributed as a no-write and released under its own storage key
			// (KOSD-C-141). An unknown write failure keeps the placeholder.
			if err := s.receipts.ReleaseClaim(ctx, claims.TargetUID, claims.ConfirmationID, storageKey); err != nil {
				return ConfirmationResponse{}, confirmationUnavailable(ref)
			}
			if writeErr.Code == controlplane.CodeConflict {
				return ConfirmationResponse{}, previewStale(ref)
			}
			return ConfirmationResponse{}, writeErr
		}
		// The write was issued but its outcome is unknown; keep the pending
		// claim and storage key so a resend or recovery settles from the
		// original request's terminal record without a second write
		// (KOSD-C-123, KOSD-C-141).
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	encoded, _ := json.Marshal(response)
	if err := s.receipts.CompleteClaim(ctx, claims.TargetUID, claims.ConfirmationID, string(encoded), storageKey, visibility, s.now().UTC()); err != nil {
		return ConfirmationResponse{}, confirmationUnavailable(ref)
	}
	return response, nil
}

// resumeKnownReceipt resumes an accepted or pending receipt that became
// visible after the initial receipt read, so a concurrent duplicate returns
// the same receipt instead of reporting a preview-basis conflict (KOSD-C-141).
func (s *Service) resumeKnownReceipt(ctx context.Context, session identity.Session, claims PreviewClaims, ref v1beta1.ObjectRef) (ConfirmationResponse, *controlplane.Error, bool) {
	stored, err := s.receipts.Get(ctx, claims.TargetUID, claims.ConfirmationID)
	if err != nil {
		return ConfirmationResponse{}, confirmationUnavailable(ref), true
	}
	if stored == nil {
		return ConfirmationResponse{}, nil, false
	}
	response, failure := s.resumeStoredReceipt(ctx, session, stored, ref)
	return response, failure, true
}

// confirmWrite performs the conditional write of one confirmation and returns
// the 202 response body (KOSD-C-141).
func (s *Service) confirmWrite(ctx context.Context, application *v1beta1.Application, revalidated *unstructured.Unstructured, claims PreviewClaims, action string, offer *change.OfferFacts, facts previewBasisFacts, storageKey string) (ConfirmationResponse, bool, *controlplane.Error) {
	response := ConfirmationResponse{
		Accepted: true,
		Application: ApplicationRef{
			Namespace: claims.Namespace,
			Name:      claims.Name,
			UID:       claims.TargetUID,
		},
	}
	switch action {
	case extension.InstanceActionUpgrade:
		return s.writeUpgrade(ctx, application, revalidated, claims, offer, response, storageKey)
	case extension.InstanceActionRollback:
		return s.writeRollback(ctx, application, claims, facts, response, storageKey)
	case extension.InstanceActionUninstall:
		return s.writeUninstall(ctx, revalidated, claims, response, storageKey)
	}
	return ConfirmationResponse{}, true, internalFailure("未知的实例动作", instanceRef(claims.Namespace, claims.Name))
}

// writeUpgrade conditionally updates Application.spec.definitionRef to the
// preflight-bound snapshot name, keeping every other spec field (KOSD-C-141).
// When the spec already names the candidate and a rollback hold is active, it
// creates the one-shot retryUpgrade action record instead.
func (s *Service) writeUpgrade(ctx context.Context, application *v1beta1.Application, revalidated *unstructured.Unstructured, claims PreviewClaims, offer *change.OfferFacts, response ConfirmationResponse, storageKey string) (ConfirmationResponse, bool, *controlplane.Error) {
	ref := instanceRef(claims.Namespace, claims.Name)
	if offer == nil || offer.SnapshotName == "" {
		return ConfirmationResponse{}, true, internalFailure("升级目标快照缺失", ref)
	}
	candidateName := offer.SnapshotName
	if application.Status.UpgradeHold != nil && application.Spec.DefinitionRef == candidateName {
		record, recordErr := retryUpgradeRecord(application, claims, offer, s.installation)
		if recordErr != nil {
			return ConfirmationResponse{}, true, internalFailure("构造重试升级记录失败", ref)
		}
		if err := s.createRecord(reference.WithRequestID(ctx, storageKey), record); err != nil {
			return ConfirmationResponse{}, false, confirmationUnavailable(ref)
		}
		return response, false, nil
	}
	if string(revalidated.GetUID()) != claims.TargetUID || revalidated.GetResourceVersion() == "" {
		return ConfirmationResponse{}, true, previewStale(ref)
	}
	updated := revalidated.DeepCopy()
	spec, found, err := unstructured.NestedMap(updated.Object, "spec")
	if err != nil || !found {
		return ConfirmationResponse{}, true, internalFailure("应用 spec 无法读取", ref)
	}
	spec["definitionRef"] = candidateName
	if err := unstructured.SetNestedMap(updated.Object, spec, "spec"); err != nil {
		return ConfirmationResponse{}, true, internalFailure("应用 spec 无法写入", ref)
	}
	if _, err := s.dynamic.Resource(applicationType.GVR()).Namespace(claims.Namespace).Update(reference.WithRequestID(ctx, storageKey), updated, metav1.UpdateOptions{FieldManager: "kos-api"}); err != nil {
		if apierrors.IsConflict(err) {
			return ConfirmationResponse{}, true, conflictFailure(ref)
		}
		return ConfirmationResponse{}, false, confirmationUnavailable(ref)
	}
	return response, false, nil
}

// writeRollback creates the one-shot rollback action record the application
// reconciler consumes (KOSD-C-120, KOSD-C-141).
func (s *Service) writeRollback(ctx context.Context, application *v1beta1.Application, claims PreviewClaims, facts previewBasisFacts, response ConfirmationResponse, storageKey string) (ConfirmationResponse, bool, *controlplane.Error) {
	ref := instanceRef(claims.Namespace, claims.Name)
	record, err := rollbackRecord(claims, facts, s.installation)
	if err != nil {
		return ConfirmationResponse{}, true, previewStale(ref)
	}
	if err := s.createRecord(reference.WithRequestID(ctx, storageKey), record); err != nil {
		return ConfirmationResponse{}, false, confirmationUnavailable(ref)
	}
	return response, false, nil
}

// writeUninstall deletes the application under its observed UID, which is the
// confirmation the C-122 plan judged (APPSTORE-C-84).
func (s *Service) writeUninstall(ctx context.Context, revalidated *unstructured.Unstructured, claims PreviewClaims, response ConfirmationResponse, storageKey string) (ConfirmationResponse, bool, *controlplane.Error) {
	ref := instanceRef(claims.Namespace, claims.Name)
	resource := s.dynamic.Resource(applicationType.GVR()).Namespace(claims.Namespace)
	uid := revalidated.GetUID()
	resourceVersion := revalidated.GetResourceVersion()
	if string(uid) != claims.TargetUID || resourceVersion == "" {
		return ConfirmationResponse{}, true, previewStale(ref)
	}
	if err := resource.Delete(reference.WithRequestID(ctx, storageKey), claims.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &resourceVersion},
	}); err != nil {
		if apierrors.IsConflict(err) {
			return ConfirmationResponse{}, true, conflictFailure(ref)
		}
		return ConfirmationResponse{}, false, confirmationUnavailable(ref)
	}
	return response, false, nil
}

// issuePreflight issues a preview reference for an executable upgrade plan and
// returns the C-84 preflight envelope (KOSD-C-140).
func (s *Service) issuePreflight(ctx context.Context, session identity.Session, ref v1beta1.ObjectRef, application *v1beta1.Application, action string, plan any, offer *change.Offer) (PreflightResponse, *controlplane.Error) {
	if offer == nil {
		return PreflightResponse{}, offerUnavailable(ref)
	}
	reviewed := &change.OfferFacts{
		Source:        offer.Source,
		Entry:         offer.Entry,
		Digest:        offer.Digest,
		SnapshotName:  offer.SnapshotName,
		SnapshotUID:   offer.SnapshotUID,
		OfferRevision: offer.OfferRevision,
	}
	claims, claimErr := s.buildClaims(ctx, session, ref, application, action, offer.Digest, reviewed)
	if claimErr != nil {
		return PreflightResponse{}, claimErr
	}
	if s.previewRefs == nil {
		return PreflightResponse{}, preflightUnavailable(ref)
	}
	reference, err := s.previewRefs.Issue(ctx, claims)
	if err != nil {
		return PreflightResponse{}, preflightUnavailable(ref)
	}
	return PreflightResponse{
		Application:  ref,
		Action:       action,
		ObservedAt:   s.now().UTC(),
		Plan:         plan,
		Refusal:      nil,
		Confirmation: confirmationDescriptor(ref, action, reference),
	}, nil
}

// issueConfirmation issues a preview reference for an executable rollback or
// uninstall plan and returns the C-84 preflight envelope (KOSD-C-140).
func (s *Service) issueConfirmation(ctx context.Context, claims PreviewClaims, ref v1beta1.ObjectRef, action string, plan any) (PreflightResponse, *controlplane.Error) {
	if s.previewRefs == nil {
		return PreflightResponse{}, preflightUnavailable(ref)
	}
	reference, err := s.previewRefs.Issue(ctx, claims)
	if err != nil {
		return PreflightResponse{}, preflightUnavailable(ref)
	}
	return PreflightResponse{
		Application:  ref,
		Action:       action,
		ObservedAt:   s.now().UTC(),
		Plan:         plan,
		Refusal:      nil,
		Confirmation: confirmationDescriptor(ref, action, reference),
	}, nil
}

// buildClaims constructs the signed payload of one preview reference from the
// session, the instance, the action and the target digest, binding the preview
// basis digest (KOSD-C-140, KOSD-C-141).
func (s *Service) buildClaims(ctx context.Context, session identity.Session, ref v1beta1.ObjectRef, application *v1beta1.Application, action, targetDigest string, reviewedOffer *change.OfferFacts) (PreviewClaims, *controlplane.Error) {
	claims := PreviewClaims{
		Protocol:     extension.InstanceActionProtocolVersion,
		Installation: s.installation,
		SessionID:    session.TokenHash(),
		Account:      session.Username,
		Action:       action,
		Namespace:    ref.Namespace,
		Name:         ref.Name,
		TargetUID:    string(application.UID),
		TargetDigest: targetDigest,
	}
	var basis string
	var err error
	if reviewedOffer != nil {
		basis, err = s.previewBasisWithOffer(application, claims, reviewedOffer)
	} else {
		basis, _, _, err = s.reviewPreviewBasis(ctx, application, claims)
	}
	if err != nil {
		return PreviewClaims{}, preflightFailure(ref, "无法计算预览依据，请稍后重试")
	}
	claims.BasisDigest = basis
	return claims, nil
}

// catalogueBaseline resolves the definition that represents one instance's
// applied baseline and its catalogue attribution (KOSD-C-141). A current
// instance carries the attribution on status.applied; a legacy instance
// without source or entry takes the pair of labels from its current definition,
// and only a definition with neither label is explicitly non-catalogue. A
// missing or conflicting trusted fact is a retryable preflight failure, never
// a guess.
func (s *Service) catalogueBaseline(ctx context.Context, ref v1beta1.ObjectRef, application *v1beta1.Application) (*v1beta1.ApplicationDefinition, string, string, *controlplane.Error) {
	baseline, err := s.resolvedCatalogueBaseline(ctx, application)
	if err != nil {
		return nil, "", "", baselineUnavailable(ref)
	}
	if baseline == nil {
		return nil, "", "", nil
	}
	return baseline.Definition, baseline.Source, baseline.Entry, nil
}

// resolvedCatalogueBaseline is the shared KOSD-C-141 baseline resolution used
// by both the upgrade preflight and the confirmation revalidation.
func (s *Service) resolvedCatalogueBaseline(ctx context.Context, application *v1beta1.Application) (*catalogue.Baseline, error) {
	return catalogue.ResolveBaseline(application, func(name string) (*v1beta1.ApplicationDefinition, bool, error) {
		_, definition, found, err := s.readDefinition(ctx, name)
		return definition, found, err
	})
}

// catalogueAttribution resolves the catalogue source and entry of one instance
// for the preview basis and offer facts (KOSD-C-141). It returns empty values
// for an explicitly non-catalogue instance or a legacy instance without a
// current definition, and an error only when the trusted attribution is
// incomplete or the source cannot be read.
func (s *Service) catalogueAttribution(ctx context.Context, ref v1beta1.ObjectRef, application *v1beta1.Application) (string, string, error) {
	applied := application.Status.Applied
	if applied == nil {
		return "", "", nil
	}
	if (applied.CatalogueSource == "") != (applied.CatalogueEntry == "") {
		return "", "", errors.New("catalogue attribution is incomplete")
	}
	if applied.CatalogueSource != "" && applied.CatalogueEntry != "" {
		return applied.CatalogueSource, applied.CatalogueEntry, nil
	}
	_, current, found, err := s.readDefinition(ctx, application.Spec.DefinitionRef)
	if err != nil {
		return "", "", err
	}
	if !found {
		return "", "", nil
	}
	source, entry := current.Labels[catalogue.SourceLabel], current.Labels[catalogue.EntryLabel]
	if source == "" && entry == "" {
		return "", "", nil
	}
	if source == "" || entry == "" {
		return "", "", errors.New("catalogue attribution is incomplete")
	}
	return source, entry, nil
}

// mapRollbackRefusal maps a C-120 rollback refusal to the C-84 envelope code
// (APPSTORE-C-88). An unknown refusal code is not passed through; the caller
// answers with an unavailable preflight.
func mapRollbackRefusal(refusal *app.RollbackRefusal) (string, string, bool) {
	message := refusal.Reason
	if message == "" {
		message = "该实例当前不能执行回滚"
	}
	switch refusal.Code {
	case app.RollbackRefusedConcurrent:
		return "conflictingChange", message, true
	case app.RollbackRefusedNoTarget:
		return "noPreviousVersion", message, true
	case app.RollbackRefusedConfig:
		return "rollbackConfigUnrecoverable", message, true
	case app.RollbackRefusedIrreversible:
		return "irreversibleChange", message, true
	default:
		return "", message, false
	}
}

// uninstallRefusal judges the current authoritative uninstall gate of one
// instance (APPSTORE-C-88).
func uninstallRefusal(application *v1beta1.Application, blockedMessage string) *Refusal {
	if application.Status.Uninstall != nil {
		return &Refusal{Code: "conflictingChange", Message: "实例已进入卸载或有相冲突的变更"}
	}
	if blockedMessage != "" {
		return &Refusal{Code: "uninstallBlocked", Message: blockedMessage}
	}
	return nil
}

// confirmationDescriptor renders the C-84 confirmation descriptor of one
// preview reference.
func confirmationDescriptor(ref v1beta1.ObjectRef, action, reference string) *Confirmation {
	return &Confirmation{
		Method: http.MethodPost,
		Path:   instanceActionPath(ref.Namespace, ref.Name, action),
		Body:   map[string]any{"previewRef": reference},
	}
}

// instanceActionPath renders one C-84 confirmation route of one instance
// action with the target's namespace and name encoded as single path segments.
func instanceActionPath(namespace, name, action string) string {
	return "/api/v1/instances/" + url.PathEscape(namespace) + "/" + url.PathEscape(name) + "/" + action
}

// refusalResponse builds a C-84 preflight envelope that carries a refusal and
// no confirmation (APPSTORE-C-84).
func refusalResponse(ref v1beta1.ObjectRef, action string, observedAt time.Time, plan any, refusal *Refusal) PreflightResponse {
	return PreflightResponse{
		Application: ref,
		Action:      action,
		ObservedAt:  observedAt.UTC(),
		Plan:        plan,
		Refusal:     refusal,
	}
}

// offerUnavailable reports an offer store that cannot answer the preflight
// (KOSD-C-141).
func offerUnavailable(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInstancePreflightUnavailable,
		Message:     "目录发布记录不可用，无法预检升级目标",
		Stage:       controlplane.StagePlan,
		Object:      new(kernelRef(ref)),
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// preflightUnavailable reports a preflight whose preview key ring cannot sign
// (KOSD-C-140).
func preflightUnavailable(ref v1beta1.ObjectRef) *controlplane.Error {
	return preflightFailure(ref, "预览密钥环不可用，无法签发预检引用")
}

// baselineUnavailable reports a preflight whose trusted catalogue baseline or
// attribution is missing or conflicting (KOSD-C-141).
func baselineUnavailable(ref v1beta1.ObjectRef) *controlplane.Error {
	return preflightFailure(ref, "目录归属或已应用版本的信任历史缺失或冲突，无法确定升级基线")
}

// candidateUnavailable reports a published catalogue offer whose candidate
// definition is missing or incomplete (KOSD-C-141).
func candidateUnavailable(ref v1beta1.ObjectRef) *controlplane.Error {
	return preflightFailure(ref, "目录候选定义不可读或不完整，无法预检升级目标")
}

// preflightFailure reports a retryable preflight dependency failure (C-12).
func preflightFailure(ref v1beta1.ObjectRef, message string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInstancePreflightUnavailable,
		Message:     message,
		Stage:       controlplane.StagePlan,
		Object:      new(kernelRef(ref)),
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// confirmationUnavailable reports a confirmation whose key ring, receipt or
// write surface cannot answer now (KOSD-C-140, KOSD-C-141).
func confirmationUnavailable(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInstanceConfirmationUnavailable,
		Message:     "确认的依赖当前不可用，结果未知，不另发写入",
		Stage:       controlplane.StageApply,
		Object:      new(kernelRef(ref)),
		Retryable:   true,
		SideEffects: controlplane.SideEffectsUnknown,
	}
}

// previewStale reports a preview reference that cannot be trusted (APPSTORE-C-84).
func previewStale(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeInstancePreviewStale,
		Message:            "预览引用已失效或与当前目标不匹配，请重新预检",
		Stage:              controlplane.StageValidate,
		Object:             new(kernelRef(ref)),
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// actionForbidden reports a confirmation whose session may not perform the
// action (APPSTORE-C-84).
func actionForbidden(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeInstanceActionForbidden,
		Message:            "当前会话不能确认该实例动作",
		Stage:              controlplane.StageAuthorize,
		Object:             new(kernelRef(ref)),
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// invalidActionRequest reports a confirmation body the protocol rejects
// (APPSTORE-C-84).
func invalidActionRequest(ref v1beta1.ObjectRef, message string) *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeInvalidInstanceActionRequest,
		Message:            message,
		Stage:              controlplane.StageValidate,
		Object:             new(kernelRef(ref)),
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// conflictFailure reports a conditional write that lost a concurrent race
// (C-05).
func conflictFailure(ref v1beta1.ObjectRef) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeConflict,
		Message:     "应用版本已变化，请重新预检后再确认",
		Stage:       controlplane.StageApply,
		Object:      new(kernelRef(ref)),
		Retryable:   true,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// decodeStoredResponse returns the original 202 a resubmission reads back
// (APPSTORE-C-84, KOSD-C-141).
func decodeStoredResponse(stored string, ref v1beta1.ObjectRef) (ConfirmationResponse, *controlplane.Error) {
	var response ConfirmationResponse
	if err := json.Unmarshal([]byte(stored), &response); err != nil {
		return ConfirmationResponse{}, internalFailure("确认回执无法读取", ref)
	}
	return response, nil
}

// confirmationVerb maps one instance action to the control-plane verb the
// confirmation is judged as.
func confirmationVerb(action string) controlplane.Verb {
	if action == extension.InstanceActionUninstall {
		return controlplane.VerbDelete
	}
	return controlplane.VerbUpdate
}

// receiptVisibility copies the instance visibility the receipt should carry
// (KOSD-C-123).
func receiptVisibility(application *v1beta1.Application) change.Visibility {
	return change.Visibility{
		Owner:       application.Spec.Owner,
		Members:     append([]string(nil), application.Spec.Visibility.Members...),
		AllowGuests: application.Spec.Visibility.AllowGuests,
	}
}

// reviewPreviewBasis computes the digest of the preview basis of one instance
// action from the current authoritative facts and returns the exact catalogue
// offer facts that participated in that computation (KOSD-C-141). It binds the
// instance UID, the full spec, the current applied and previous successful
// baselines, the rollback hold facts and the candidate offer; a change to any
// of them makes the basis stale.
func (s *Service) reviewPreviewBasis(ctx context.Context, application *v1beta1.Application, claims PreviewClaims) (string, *change.OfferFacts, previewBasisFacts, error) {
	facts, err := previewFacts(application)
	if err != nil {
		return "", nil, previewBasisFacts{}, err
	}
	if claims.Action == extension.InstanceActionUpgrade {
		baseline, err := s.resolvedCatalogueBaseline(ctx, application)
		if err != nil {
			return "", nil, previewBasisFacts{}, err
		}
		source, entry := "", ""
		if baseline != nil {
			source, entry = baseline.Source, baseline.Entry
		}
		offerRevision := int64(0)
		snapshotName := ""
		snapshotUID := ""
		var reviewed *change.OfferFacts
		if source != "" && entry != "" && s.offers != nil {
			offer, err := s.offers.Get(ctx, source, entry)
			if err != nil {
				return "", nil, previewBasisFacts{}, err
			}
			if offer != nil {
				offerRevision = offer.OfferRevision
				snapshotName = offer.SnapshotName
				snapshotUID = offer.SnapshotUID
				if offer.Published && offer.Digest == claims.TargetDigest &&
					snapshotName != "" && snapshotUID != "" {
					reviewed = &change.OfferFacts{
						Source:        source,
						Entry:         entry,
						Digest:        offer.Digest,
						SnapshotName:  snapshotName,
						SnapshotUID:   snapshotUID,
						OfferRevision: offerRevision,
					}
				}
			}
		}
		basis := previewBasisDigest(claims, facts,
			source, entry, offerRevision, snapshotName, snapshotUID)
		return basis, reviewed, facts, nil
	}
	ref := instanceRef(application.Namespace, application.Name)
	source, entry, err := s.catalogueAttribution(ctx, ref, application)
	if err != nil {
		return "", nil, previewBasisFacts{}, err
	}
	basis := previewBasisDigest(claims, facts,
		source, entry, 0, "", "")
	return basis, nil, facts, nil
}

// previewBasisWithOffer computes the preview basis of an upgrade preflight
// from the already reviewed offer facts, so the issued reference binds the
// exact revision and snapshot that produced the plan (KOSD-C-141).
func (s *Service) previewBasisWithOffer(application *v1beta1.Application, claims PreviewClaims, offer *change.OfferFacts) (string, error) {
	facts, err := previewFacts(application)
	if err != nil {
		return "", err
	}
	source, entry := "", ""
	offerRevision := int64(0)
	snapshotName := ""
	snapshotUID := ""
	if offer != nil {
		source, entry = offer.Source, offer.Entry
		offerRevision = offer.OfferRevision
		snapshotName = offer.SnapshotName
		snapshotUID = offer.SnapshotUID
	}
	return previewBasisDigest(claims, facts,
		source, entry, offerRevision, snapshotName, snapshotUID), nil
}

// previewBasisFacts are the instance facts every preview basis binds
// (KOSD-C-141).
type previewBasisFacts struct {
	specDigest           string
	appliedDigest        string
	appliedRenderDigest  string
	previousDigest       string
	previousRenderDigest string
	holdRollbackID       string
}

// previewFacts reads the spec digest, the current and previous successful
// baselines and the rollback hold facts every preview basis binds (KOSD-C-141).
func previewFacts(application *v1beta1.Application) (previewBasisFacts, error) {
	specDigest, err := app.SpecDigest(application.Spec)
	if err != nil {
		return previewBasisFacts{}, err
	}
	facts := previewBasisFacts{specDigest: specDigest}
	if application.Status.Applied != nil {
		facts.appliedDigest = application.Status.Applied.DefinitionDigest
		facts.appliedRenderDigest = application.Status.Applied.RenderDigest
	}
	if application.Status.PreviousApplied != nil {
		facts.previousDigest = application.Status.PreviousApplied.DefinitionDigest
		facts.previousRenderDigest = application.Status.PreviousApplied.RenderDigest
	}
	if application.Status.UpgradeHold != nil {
		facts.holdRollbackID = application.Status.UpgradeHold.RollbackID
	}
	return facts, nil
}

// previewBasisDigest hashes the complete preview basis (KOSD-C-141).
func previewBasisDigest(claims PreviewClaims, facts previewBasisFacts,
	source, entry string, offerRevision int64, snapshotName, snapshotUID string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		claims.TargetUID, facts.specDigest, facts.appliedDigest, facts.appliedRenderDigest,
		facts.previousDigest, facts.previousRenderDigest, facts.holdRollbackID,
		source, entry, fmt.Sprintf("%d", offerRevision), snapshotName, snapshotUID, claims.TargetDigest,
	}, "\x00")))
	return hex.EncodeToString(sum[:])
}

// retryUpgradeRecord renders the one-shot retryUpgrade action record of one
// confirmation (KOSD-C-141).
func retryUpgradeRecord(application *v1beta1.Application, claims PreviewClaims, offer *change.OfferFacts, namespace string) (*unstructured.Unstructured, error) {
	rollbackID := ""
	if application.Status.UpgradeHold != nil {
		rollbackID = application.Status.UpgradeHold.RollbackID
	}
	definitionRef := offer.SnapshotName
	basis, err := app.RetryUpgradeBasisDigest(application, definitionRef, offer.SnapshotUID, offer.Digest)
	if err != nil {
		return nil, err
	}
	name := app.RetryUpgradeRecordName(claims.TargetUID, rollbackID)
	return actionRecord(namespace, name, app.ActionRetryUpgrade, claims.TargetUID, map[string]any{
		app.ActionDataKey:                 claims.Namespace + "/" + claims.Name,
		app.ActionRetryConfirmationKey:    claims.ConfirmationID,
		app.ActionRetryRollbackKey:        rollbackID,
		app.ActionRetryDefinitionRefKey:   definitionRef,
		app.ActionRetryCandidateDigestKey: claims.TargetDigest,
		app.ActionRetryBasisKey:           basis,
	}), nil
}

// rollbackRecord renders the one-shot rollback action record of one
// confirmation (KOSD-C-120).
func rollbackRecord(claims PreviewClaims, facts previewBasisFacts, namespace string) (*unstructured.Unstructured, error) {
	targetDigest := facts.previousRenderDigest
	baselineDigest := facts.appliedRenderDigest
	if targetDigest == "" || baselineDigest == "" {
		return nil, errors.New("rollback record needs the bound previous and applied render digests")
	}
	name := app.RollbackRecordName(claims.TargetUID, targetDigest, baselineDigest)
	return actionRecord(namespace, name, app.ActionRollback, claims.TargetUID, map[string]any{
		app.ActionDataKey:             claims.Namespace + "/" + claims.Name,
		app.ActionTargetDigestKey:     targetDigest,
		app.ActionRollbackBaselineKey: baselineDigest,
	}), nil
}

// actionRecord renders one action record ConfigMap (C-04).
func actionRecord(namespace, name, action, ownerUID string, data map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
			"labels": map[string]any{
				markers.ManagedBy:    write.ManagedByValue,
				app.ActionLabel:      action,
				app.ActionOwnerLabel: ownerUID,
			},
		},
		"data": data,
	}}
}

// createRecord writes one action record, leaving an existing same-name record
// in place so a repeated confirmation is idempotent (C-04).
func (s *Service) createRecord(ctx context.Context, record *unstructured.Unstructured) error {
	resource := s.dynamic.Resource(schema.GroupVersionResource{Group: "", Version: "v1", Resource: "configmaps"}).Namespace(record.GetNamespace())
	if _, err := resource.Create(ctx, record, metav1.CreateOptions{FieldManager: "kos-api"}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	}
	return nil
}
