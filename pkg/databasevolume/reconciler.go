package databasevolume

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/adoption"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// controlPlaneDeployment is the workload whose existing hostPath a legacy
// bootstrap-hostpath request must match (KOSD-C-39, KOSD-C-146).
const controlPlaneDeployment = "kos-control-plane"

// controlPlaneContainer is the container whose state mount defines the
// database hostPath; the Deployment name alone is not evidence.
const controlPlaneContainer = "kos-control-plane"

// hostnameLabel is the node affinity key that resolves the node a node-local
// claim is bound to (KOSD-C-38).
const hostnameLabel = "kubernetes.io/hostname"

var (
	configMapResource  = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	volumeResource     = schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: "volumes"}
	pvcResource        = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
	pvResource         = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}
	deploymentResource = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
)

// Options configures a Reconciler.
type Options struct {
	// Namespace is the installation's KOS namespace; empty selects
	// api.SystemNamespace.
	Namespace string
	// Clock supplies adopted-at; defaults to time.Now.
	Clock func() time.Time
	// Logger receives transient failures the loop notices.
	Logger *slog.Logger
}

// Reconciler drives the database volume operation object: it is the single
// consumer of operation.json and the single writer of status.json and
// origin.json (KOSD-C-39, KOSD-C-146).
type Reconciler struct {
	store     Store
	namespace string
	clock     func() time.Time
	logger    *slog.Logger
}

// NewReconciler builds the reconciler over one store.
func NewReconciler(store Store, options Options) *Reconciler {
	namespace := options.Namespace
	if namespace == "" {
		namespace = api.SystemNamespace
	}
	clock := options.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Reconciler{store: store, namespace: namespace, clock: clock, logger: options.Logger}
}

// Reconcile runs one round over the operation object. A protocol outcome is
// recorded in status.json and returns nil; an API failure is returned so the
// periodic loop retries.
func (r *Reconciler) Reconcile(ctx context.Context) error {
	configMap, err := r.store.Get(ctx, r.operationRef())
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	data, _, err := unstructured.NestedStringMap(configMap.Object, "data")
	if err != nil {
		return err
	}
	rawOperation, present := data[api.DatabaseOperationKey]
	if !present || strings.TrimSpace(rawOperation) == "" {
		return nil
	}
	recordedStatus := parseStatus(data[api.DatabaseStatusKey])
	recordedOrigin := parseOrigin(data[api.DatabaseOriginKey])

	req, parseErr := parseRequest([]byte(rawOperation))
	if parseErr != nil {
		requestID, operation := lenientIdentity([]byte(rawOperation))
		if recordedStatus != nil && recordedStatus.RequestID == requestID &&
			recordedStatus.Operation == operation && terminalPhase(recordedStatus.Phase) {
			return nil
		}
		return r.record(ctx, data, malformedStatus(requestID, operation), nil)
	}
	if recordedStatus != nil {
		if recordedStatus.RequestID == req.RequestID {
			// A recorded terminal phase is the recorded answer; a replay does
			// not re-execute anything and a different request id never
			// replaces it (KOSD-C-39).
			if recordedStatus.Phase == "" || terminalPhase(recordedStatus.Phase) {
				return nil
			}
		} else if recordedStatus.Phase != "" && !terminalPhase(recordedStatus.Phase) {
			// kosadm refuses this write; never overwrite an unfinished
			// request's status or evidence (KOSD-C-39).
			if r.logger != nil {
				r.logger.Warn("database volume request arrived while another request is unfinished",
					"recorded", recordedStatus.RequestID, "incoming", req.RequestID)
			}
			return nil
		}
	}
	switch req.Operation {
	case OperationCreate:
		return r.reconcileCreate(ctx, data, req)
	case OperationAdopt:
		return r.reconcileAdopt(ctx, data, req)
	case OperationBootstrapHostPath:
		return r.reconcileBootstrap(ctx, data, req)
	case OperationRollback:
		return r.reconcileRollback(ctx, data, req, recordedStatus, recordedOrigin)
	case OperationPurge:
		return r.reconcilePurge(ctx, data, req, recordedOrigin)
	}
	return nil
}

// reconcileCreate handles operation=create (KOSD-C-39, KOSD-C-146): the claim
// must not exist, the Volume and claim are created by this request, and the
// binding is observed until it reaches Bound or fails.
func (r *Reconciler) reconcileCreate(ctx context.Context, data map[string]string, req *request) error {
	hash, err := observedSpecHash(req)
	if err != nil {
		return err
	}
	volume, err := r.getVolume(ctx)
	if err != nil {
		return err
	}
	claim, err := r.getClaim(ctx)
	if err != nil {
		return err
	}
	if volume != nil && volume.GetAnnotations()[api.DatabaseRequestAnnotation] != req.RequestID {
		return r.finishCreate(ctx, data, req, nil, nil, hash, PhaseFailed, ReasonVolumeCreateFailed, "the volume name is held by another request")
	}
	if claim != nil {
		ours := volume != nil &&
			claim.GetAnnotations()[api.DatabaseRequestAnnotation] == req.RequestID &&
			claim.GetLabels()[markers.OwnerUID] == string(volume.GetUID())
		if !ours {
			var claimedVolume *unstructured.Unstructured
			if volume != nil && volume.GetAnnotations()[api.DatabaseRequestAnnotation] == req.RequestID {
				claimedVolume = volume
			}
			return r.finishCreate(ctx, data, req, claimedVolume, nil, hash, PhaseFailed, ReasonVolumeCreateFailed, "a same-name claim exists and was not created by this request")
		}
	}
	if volume == nil {
		created, err := r.store.Create(ctx, r.volumeDocument(req))
		if err != nil {
			if apierrors.IsAlreadyExists(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
				return r.finishCreate(ctx, data, req, nil, nil, hash, PhaseFailed, ReasonVolumeCreateFailed, fmt.Sprintf("create the volume: %v", err))
			}
			return err
		}
		volume = created
	}
	if err := r.applyVolumeStatus(ctx, volume, PhasePending, "", hash, "", "the database claim is being created"); err != nil {
		return err
	}
	if claim == nil {
		created, err := r.store.CreateClaim(ctx, r.claimDocument(volume, req))
		if err != nil {
			if apierrors.IsAlreadyExists(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
				return r.finishCreate(ctx, data, req, volume, nil, hash, PhaseFailed, ReasonVolumeCreateFailed, fmt.Sprintf("create the claim: %v", err))
			}
			return err
		}
		claim = created
	}
	bound, node, failed, err := r.observeClaim(ctx, claim)
	if err != nil {
		return err
	}
	if failed || (bound && node != req.NodeConstraint.NodeName) {
		return r.finishCreate(ctx, data, req, volume, claim, hash, PhaseFailed, ReasonVolumeBindFailed, "the created claim cannot bind to the required node")
	}
	if !bound {
		return r.record(ctx, data, pendingStatus(req, volume, hash), originFor(req, volume, claim))
	}
	if err := r.applyVolumeStatus(ctx, volume, PhaseBound, node, hash, "", "the database claim is bound"); err != nil {
		return err
	}
	return r.record(ctx, data, boundStatus(req, volume, node, hash), originFor(req, volume, claim))
}

// finishCreate records a failed create: the evidence lists only the objects
// this request created (KOSD-C-39). volume is passed only when it carries this
// request's claim annotation, so a conflicting failure never rewrites a foreign
// Volume's status or the prior rollback evidence.
func (r *Reconciler) finishCreate(ctx context.Context, data map[string]string, req *request, volume, claim *unstructured.Unstructured, hash, phase, reason, message string) error {
	if volume != nil {
		if err := r.applyVolumeStatus(ctx, volume, phase, "", hash, reason, message); err != nil {
			return err
		}
	}
	var evidence *origin
	if volume != nil || claim != nil {
		evidence = originFor(req, volume, claim)
	}
	return r.record(ctx, data, failureStatus(req, reason, volume, hash), evidence)
}

// reconcileAdopt handles operation=adopt (KOSD-C-39, KOSD-C-146, ADM-C-76):
// an unmanaged, bound claim whose declaration matches is taken over after an
// immutable pre-adoption snapshot is written.
func (r *Reconciler) reconcileAdopt(ctx context.Context, data map[string]string, req *request) error {
	hash, err := observedSpecHash(req)
	if err != nil {
		return err
	}
	volume, err := r.getVolume(ctx)
	if err != nil {
		return err
	}
	claim, err := r.getClaim(ctx)
	if err != nil {
		return err
	}
	if claim == nil {
		return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonAdoptionMismatch, "the preexisting claim does not exist")
	}
	annotation := claim.GetAnnotations()[api.DatabaseRequestAnnotation]
	ours := annotation == req.RequestID
	if annotation != "" && !ours {
		return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonAdoptionMismatch, "the claim carries another request's annotation")
	}
	if !ours {
		if problem := adoptCandidateProblem(claim); problem != "" {
			return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonAdoptionMismatch, problem)
		}
		bound, node, failed, err := r.observeClaim(ctx, claim)
		if err != nil {
			return err
		}
		if failed || !bound {
			return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonAdoptionMismatch, "the claim is not bound")
		}
		if node != req.NodeConstraint.NodeName {
			return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonAdoptionMismatch, "the claim is bound to another node")
		}
		if problem := declarationProblem(claim, req, node); problem != "" {
			return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonAdoptionMismatch, problem)
		}
	}
	if volume != nil && volume.GetAnnotations()[api.DatabaseRequestAnnotation] != req.RequestID {
		return r.finishAdoptFailed(ctx, data, req, nil, nil, hash, ReasonVolumeOwnershipMismatch, "the volume name is held by another request")
	}
	if volume == nil {
		created, err := r.store.Create(ctx, r.volumeDocument(req))
		if err != nil {
			return err
		}
		volume = created
	}
	if owner := claim.GetLabels()[markers.OwnerUID]; owner != "" && owner != string(volume.GetUID()) {
		return r.finishAdoptFailed(ctx, data, req, volume, nil, hash, ReasonVolumeOwnershipMismatch, "the claim is owned by another volume")
	}
	snapshots, err := r.snapshots(ctx, string(claim.GetUID()))
	if err != nil {
		return err
	}
	if len(snapshots) == 0 {
		if _, err := r.store.Create(ctx, snapshotDocument(claim, r.clock())); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	if !ours {
		updated, err := r.store.MarkOn(ctx, claim, map[string]string{
			markers.AdoptedBy:             api.DatabaseVolumeName,
			markers.AdoptionReason:        api.DatabaseAdoptionReason,
			markers.OwnerUID:              string(volume.GetUID()),
			markers.AdoptedAt:             r.clock().UTC().Format(time.RFC3339),
			api.DatabaseRequestAnnotation: req.RequestID,
		}, []string{markers.ManagedBy})
		if err != nil {
			return err
		}
		claim = updated
	}
	bound, node, failed, err := r.observeClaim(ctx, claim)
	if err != nil {
		return err
	}
	if failed || !bound || node != req.NodeConstraint.NodeName {
		if ours {
			return r.finishAdoptFailed(ctx, data, req, volume, claim, hash, ReasonVolumeOwnershipMismatch, "the adopted claim is no longer bound to the required node")
		}
		return r.finishAdoptFailed(ctx, data, req, volume, nil, hash, ReasonAdoptionMismatch, "the claim is not bound to the required node")
	}
	if err := r.applyVolumeStatus(ctx, volume, PhaseBound, node, hash, "", "the database claim is adopted and bound"); err != nil {
		return err
	}
	return r.record(ctx, data, boundStatus(req, volume, node, hash), originFor(req, volume, claim))
}

// finishAdoptFailed records a failed adopt; claim is passed only when this
// request had already claimed it, so origin.json never lists an object this
// request did not take over. volume is likewise passed only when it carries
// this request's claim annotation, so a conflicting failure never rewrites a
// foreign Volume's status or the prior rollback evidence (KOSD-C-39).
func (r *Reconciler) finishAdoptFailed(ctx context.Context, data map[string]string, req *request, volume, claim *unstructured.Unstructured, hash, reason, message string) error {
	if volume != nil {
		if err := r.applyVolumeStatus(ctx, volume, PhaseFailed, "", hash, reason, message); err != nil {
			return err
		}
	}
	var evidence *origin
	if volume != nil || claim != nil {
		evidence = originFor(req, volume, claim)
	}
	return r.record(ctx, data, failureStatus(req, reason, volume, hash), evidence)
}

// reconcileBootstrap handles operation=bootstrap-hostpath (KOSD-C-39,
// KOSD-C-146): the request must name the existing hostPath of the control-plane
// Deployment; the reconciler only acknowledges it and never creates a Volume or
// claim.
func (r *Reconciler) reconcileBootstrap(ctx context.Context, data map[string]string, req *request) error {
	invalid := func() error {
		status := &status{
			SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseFailed, Operation: req.Operation,
			ReasonCode: stringPtr(ReasonOperationInvalid),
		}
		return r.record(ctx, data, status, nil)
	}
	deployment, err := r.store.Get(ctx, write.Ref{Group: "apps", Version: "v1", Kind: "Deployment", Namespace: r.namespace, Name: controlPlaneDeployment})
	if apierrors.IsNotFound(err) {
		return invalid()
	}
	if err != nil {
		return err
	}
	if databaseHostPath(deployment) != *req.HostPath {
		return invalid()
	}
	status := &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseAccepted, Operation: req.Operation,
	}
	return r.record(ctx, data, status, nil)
}

// reconcileRollback handles operation=rollback (KOSD-C-39): it compares the
// request and the current objects with the original evidence and removes only
// the objects this original request created or adopted.
func (r *Reconciler) reconcileRollback(ctx context.Context, data map[string]string, req *request, recordedStatus *status, recordedOrigin *origin) error {
	fail := func(reason string, volumeUID *string) error {
		status := &status{
			SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseFailed, Operation: req.Operation,
			VolumeUID: volumeUID, ClaimName: stringPtr(api.DatabaseVolumeName),
			ReasonCode: stringPtr(reason),
		}
		return r.record(ctx, data, status, nil)
	}
	if req.RollbackOf.Operation == OperationCreate && req.PreexistingClaim {
		return fail(ReasonRollbackExistingClaim, originVolumeUID(recordedOrigin))
	}
	if recordedOrigin == nil {
		return fail(ReasonVolumeOwnershipMismatch, nil)
	}
	original, err := parseRequest(recordedOrigin.Operation)
	if err != nil {
		return fail(ReasonVolumeOwnershipMismatch, nil)
	}
	origVolumeUID := deref(recordedOrigin.VolumeUID)
	origPVCUID := deref(recordedOrigin.PVCUID)
	if origVolumeUID == "" || original.Operation != req.RollbackOf.Operation ||
		original.RequestID != req.RollbackOf.RequestID || origVolumeUID != req.RollbackOf.VolumeUID {
		return fail(ReasonVolumeOwnershipMismatch, nil)
	}
	inProgress := recordedStatus != nil && recordedStatus.RequestID == req.RequestID &&
		recordedStatus.Operation == OperationRollback && recordedStatus.Phase == PhasePending &&
		recordedStatus.VolumeUID != nil && *recordedStatus.VolumeUID == origVolumeUID
	// A rollback may take over only a terminated original request: Bound, or
	// Failed with a verifiable residual Volume UID. Once any installation
	// Deployment exists the installation committed and rollback eligibility is
	// closed (KOSD-C-39).
	if !inProgress {
		if recordedStatus == nil || recordedStatus.RequestID != original.RequestID ||
			recordedStatus.Operation != original.Operation || recordedStatus.VolumeUID == nil ||
			*recordedStatus.VolumeUID == "" || *recordedStatus.VolumeUID != origVolumeUID {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		if recordedStatus.Phase != PhaseBound && recordedStatus.Phase != PhaseFailed {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
	}
	committed, err := r.installCommitted(ctx)
	if err != nil {
		return err
	}
	if committed {
		return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
	}
	if (original.Operation != OperationCreate && original.Operation != OperationAdopt) ||
		original.NodeConstraint == nil || original.NodeConstraint.NodeName != req.NodeConstraint.NodeName ||
		original.PreexistingClaim != req.PreexistingClaim || !sameDeclaration(original, req) {
		return fail(ReasonOperationInvalid, stringPtr(origVolumeUID))
	}
	volume, err := r.getVolume(ctx)
	if err != nil {
		return err
	}
	claim, err := r.getClaim(ctx)
	if err != nil {
		return err
	}
	if volume != nil {
		if string(volume.GetUID()) != origVolumeUID || volume.GetAnnotations()[api.DatabaseRequestAnnotation] != original.RequestID {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
	}
	var snapshots []unstructured.Unstructured
	switch req.RollbackOf.Operation {
	case OperationCreate:
		if claim != nil {
			if origPVCUID == "" || string(claim.GetUID()) != origPVCUID ||
				claim.GetAnnotations()[api.DatabaseRequestAnnotation] != original.RequestID ||
				claim.GetLabels()[markers.OwnerUID] != origVolumeUID {
				return fail(ReasonRollbackExistingClaim, stringPtr(origVolumeUID))
			}
		}
		// Recorded UIDs without any remaining object leave nothing to verify
		// or clean; KOSD-C-39 forbids reporting an empty rollback.
		if volume == nil && claim == nil && !inProgress {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
	case OperationAdopt:
		if claim == nil || origPVCUID == "" || string(claim.GetUID()) != origPVCUID {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		if claim.GetAnnotations()[api.DatabaseRequestAnnotation] != original.RequestID {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		if claim.GetLabels()[markers.OwnerUID] != origVolumeUID {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		if claim.GetLabels()[markers.AdoptedBy] != api.DatabaseVolumeName {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		if claim.GetLabels()[markers.AdoptionReason] != api.DatabaseAdoptionReason {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		// The adopted claim's snapshot is transaction evidence; it must be
		// verified before the first write so a missing or foreign snapshot
		// leaves every object untouched (KOSD-C-39).
		snapshots, err = r.snapshots(ctx, origPVCUID)
		if err != nil {
			return err
		}
		if len(snapshots) == 0 {
			return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
		}
		for index := range snapshots {
			snapshot := &snapshots[index]
			if snapshot.GetLabels()[api.AdoptionUIDLabel] != origPVCUID ||
				snapshot.GetLabels()[api.AdoptionRecordLabel] != api.AdoptionRecordValue {
				return fail(ReasonVolumeOwnershipMismatch, stringPtr(origVolumeUID))
			}
		}
	}
	if volume != nil {
		if !deletionPending(volume) {
			if err := r.store.Delete(ctx, r.volumeRef(), volume.GetUID(), volume.GetResourceVersion()); err != nil && !apierrors.IsNotFound(err) {
				return fail(ReasonVolumeDeleteUncertain, stringPtr(origVolumeUID))
			}
		}
		remaining, err := r.getVolume(ctx)
		if err != nil {
			return err
		}
		if remaining != nil {
			if deletionPending(remaining) {
				return r.record(ctx, data, pendingMutationStatus(req, stringPtr(origVolumeUID)), nil)
			}
			return fail(ReasonVolumeDeleteUncertain, stringPtr(origVolumeUID))
		}
	}
	if req.RollbackOf.Operation == OperationCreate {
		if claim != nil {
			if !deletionPending(claim) {
				if err := r.store.DeleteClaim(ctx, r.claimRef(), claim.GetUID(), claim.GetResourceVersion()); err != nil && !apierrors.IsNotFound(err) {
					return fail(ReasonVolumeDeleteUncertain, stringPtr(origVolumeUID))
				}
			}
			remaining, err := r.getClaim(ctx)
			if err != nil {
				return err
			}
			if remaining != nil {
				if deletionPending(remaining) {
					return r.record(ctx, data, pendingMutationStatus(req, stringPtr(origVolumeUID)), nil)
				}
				return fail(ReasonVolumeDeleteUncertain, stringPtr(origVolumeUID))
			}
		}
		return r.record(ctx, data, rolledBackStatus(req, origVolumeUID), nil)
	}
	return r.finishAdoptRollback(ctx, data, req, claim, snapshots, origPVCUID, origVolumeUID, fail)
}

// finishAdoptRollback removes the adoption markers, the request annotation and
// the snapshots of the adopted claim and verifies the unmanaged terminal state
// (KOSD-C-39, KOSD-C-146).
func (r *Reconciler) finishAdoptRollback(ctx context.Context, data map[string]string, req *request, claim *unstructured.Unstructured, snapshots []unstructured.Unstructured, origPVCUID, origVolumeUID string, fail func(reason string, volumeUID *string) error) error {
	if _, err := r.store.MarkOn(ctx, claim, nil, []string{
		markers.ManagedBy, markers.AdoptedBy, markers.AdoptionReason,
		markers.OwnerUID, markers.AdoptedAt, markers.Released,
		api.DatabaseRequestAnnotation,
	}); err != nil {
		return fail(ReasonAdoptionRollbackFailed, stringPtr(origVolumeUID))
	}
	cleaned, err := r.getClaim(ctx)
	if err != nil {
		return err
	}
	if cleaned == nil || string(cleaned.GetUID()) != origPVCUID || !unmanagedClean(cleaned) {
		return fail(ReasonAdoptionRollbackFailed, stringPtr(origVolumeUID))
	}
	for index := range snapshots {
		snapshot := &snapshots[index]
		ref := write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: r.namespace, Name: snapshot.GetName()}
		if err := r.store.Delete(ctx, ref, snapshot.GetUID(), snapshot.GetResourceVersion()); err != nil && !apierrors.IsNotFound(err) {
			return fail(ReasonAdoptionRollbackFailed, stringPtr(origVolumeUID))
		}
	}
	remaining, err := r.snapshots(ctx, origPVCUID)
	if err != nil || len(remaining) > 0 {
		return fail(ReasonAdoptionRollbackFailed, stringPtr(origVolumeUID))
	}
	if remainingVolume, err := r.getVolume(ctx); err != nil {
		return err
	} else if remainingVolume != nil {
		return fail(ReasonAdoptionRollbackFailed, stringPtr(origVolumeUID))
	}
	return r.record(ctx, data, rolledBackStatus(req, origVolumeUID), nil)
}

// reconcilePurge handles operation=purge (KOSD-C-39, KOSD-C-146): only the
// exact purge token lets the reconciler delete the Volume and its claim.
func (r *Reconciler) reconcilePurge(ctx context.Context, data map[string]string, req *request, recordedOrigin *origin) error {
	originUID := originVolumeUID(recordedOrigin)
	fail := func(reason string) error {
		status := &status{
			SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseFailed, Operation: req.Operation,
			VolumeUID: originUID, ClaimName: stringPtr(api.DatabaseVolumeName),
			ReasonCode: stringPtr(reason),
		}
		return r.record(ctx, data, status, nil)
	}
	if req.PurgeToken == nil || *req.PurgeToken != api.DatabaseVolumeName {
		return fail(ReasonPurgeTokenInvalid)
	}
	volume, err := r.getVolume(ctx)
	if err != nil {
		return err
	}
	claim, err := r.getClaim(ctx)
	if err != nil {
		return err
	}
	origVolume := deref(pointerOf(originUID))
	origPVCUID := ""
	origRequestID := ""
	if recordedOrigin != nil {
		origPVCUID = deref(recordedOrigin.PVCUID)
		if original, err := parseRequest(recordedOrigin.Operation); err == nil {
			origRequestID = original.RequestID
		}
	}
	if volume != nil {
		if origVolume != "" && string(volume.GetUID()) != origVolume {
			return fail(ReasonVolumeOwnershipMismatch)
		}
		annotation := volume.GetAnnotations()[api.DatabaseRequestAnnotation]
		if annotation == "" || (origRequestID != "" && annotation != origRequestID) {
			return fail(ReasonVolumeOwnershipMismatch)
		}
		if claim != nil {
			// A replacement claim may reuse the name and markers; the recorded
			// PVC UID is part of the ownership identity (KOSD-C-39).
			if origPVCUID == "" || string(claim.GetUID()) != origPVCUID ||
				claim.GetLabels()[markers.OwnerUID] != string(volume.GetUID()) ||
				claim.GetAnnotations()[api.DatabaseRequestAnnotation] != annotation {
				return fail(ReasonVolumeOwnershipMismatch)
			}
		} else if origPVCUID != "" {
			return fail(ReasonVolumeOwnershipMismatch)
		}
	} else if claim != nil {
		if origVolume == "" || origPVCUID == "" || origRequestID == "" ||
			string(claim.GetUID()) != origPVCUID ||
			claim.GetLabels()[markers.OwnerUID] != origVolume ||
			claim.GetAnnotations()[api.DatabaseRequestAnnotation] != origRequestID {
			return fail(ReasonVolumeOwnershipMismatch)
		}
	}
	purgeUID := originUID
	if purgeUID == nil && volume != nil {
		purgeUID = stringPtr(string(volume.GetUID()))
	}
	if volume != nil {
		if !deletionPending(volume) {
			if err := r.store.Delete(ctx, r.volumeRef(), volume.GetUID(), volume.GetResourceVersion()); err != nil && !apierrors.IsNotFound(err) {
				return fail(ReasonVolumeDeleteUncertain)
			}
		}
		remaining, err := r.getVolume(ctx)
		if err != nil {
			return err
		}
		if remaining != nil {
			if deletionPending(remaining) {
				return r.record(ctx, data, pendingMutationStatus(req, purgeUID), nil)
			}
			return fail(ReasonVolumeDeleteUncertain)
		}
	}
	if claim != nil {
		if !deletionPending(claim) {
			if err := r.store.DeleteClaim(ctx, r.claimRef(), claim.GetUID(), claim.GetResourceVersion()); err != nil && !apierrors.IsNotFound(err) {
				return fail(ReasonVolumeDeleteUncertain)
			}
		}
		remaining, err := r.getClaim(ctx)
		if err != nil {
			return err
		}
		if remaining != nil {
			if deletionPending(remaining) {
				return r.record(ctx, data, pendingMutationStatus(req, purgeUID), nil)
			}
			return fail(ReasonVolumeDeleteUncertain)
		}
	}
	if remaining, err := r.getVolume(ctx); err != nil {
		return err
	} else if remaining != nil {
		return fail(ReasonVolumeDeleteUncertain)
	}
	if remaining, err := r.getClaim(ctx); err != nil {
		return err
	} else if remaining != nil {
		return fail(ReasonVolumeDeleteUncertain)
	}
	status := &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhasePurged, Operation: req.Operation,
		VolumeUID: purgeUID, ClaimName: stringPtr(api.DatabaseVolumeName),
	}
	return r.record(ctx, data, status, nil)
}

// record writes status.json (and origin.json when evidence is supplied or
// already recorded) into the operation ConfigMap. The operation.json key is
// kosadm's and is never included, so the apply cannot touch it (KOSD-C-39).
func (r *Reconciler) record(ctx context.Context, data map[string]string, current *status, evidence *origin) error {
	encodedStatus, err := json.Marshal(current)
	if err != nil {
		return err
	}
	payload := map[string]any{api.DatabaseStatusKey: string(encodedStatus)}
	if evidence != nil {
		encodedOrigin, err := json.Marshal(evidence)
		if err != nil {
			return err
		}
		payload[api.DatabaseOriginKey] = string(encodedOrigin)
	} else if existing, present := data[api.DatabaseOriginKey]; present {
		payload[api.DatabaseOriginKey] = existing
	}
	if recorded, present := data[api.DatabaseStatusKey]; present && recorded == string(encodedStatus) {
		if newOrigin, hasOrigin := payload[api.DatabaseOriginKey]; hasOrigin {
			if existing, ok := data[api.DatabaseOriginKey]; ok && existing == newOrigin {
				return nil
			}
		} else if _, ok := data[api.DatabaseOriginKey]; !ok {
			return nil
		}
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": api.DatabaseOperationConfigMap, "namespace": r.namespace,
		},
		"data": payload,
	}}
	_, err = r.store.Apply(ctx, write.PartObject, document)
	return err
}

// observeClaim reads the claim's binding and resolves the node a bound claim
// is pinned to. failed reports a binding that cannot serve a node-local volume:
// a lost claim, a missing persistent volume, or a bound volume without a
// resolvable node.
func (r *Reconciler) observeClaim(ctx context.Context, claim *unstructured.Unstructured) (bound bool, node string, failed bool, err error) {
	phase, _, _ := unstructured.NestedString(claim.Object, "status", "phase")
	pvName, _, _ := unstructured.NestedString(claim.Object, "spec", "volumeName")
	if phase == "Lost" {
		return false, "", true, nil
	}
	if phase != "Bound" || pvName == "" {
		return false, "", false, nil
	}
	persistentVolume, err := r.store.Get(ctx, write.Ref{Version: "v1", Kind: "PersistentVolume", Name: pvName})
	if apierrors.IsNotFound(err) {
		return false, "", true, nil
	}
	if err != nil {
		return false, "", false, err
	}
	node = bindingNodeOf(persistentVolume)
	if node == "" {
		return true, "", true, nil
	}
	return true, node, false, nil
}

// bindingNodeOf resolves the node a node-local claim is pinned to from the
// persistent volume's node affinity (KOSD-C-38).
func bindingNodeOf(persistentVolume *unstructured.Unstructured) string {
	terms, _, _ := unstructured.NestedSlice(persistentVolume.Object, "spec", "nodeAffinity", "required", "nodeSelectorTerms")
	for _, raw := range terms {
		term, _ := raw.(map[string]any)
		expressions, _ := term["matchExpressions"].([]any)
		for _, item := range expressions {
			expression, _ := item.(map[string]any)
			if expression["key"] != hostnameLabel || expression["operator"] != "In" {
				continue
			}
			values, _ := expression["values"].([]any)
			if len(values) == 0 {
				continue
			}
			if name, ok := values[0].(string); ok && name != "" {
				return name
			}
		}
	}
	return ""
}

// databaseHostPath returns the existing hostPath mounted as the control-plane
// database directory (KOSD-C-39, KOSD-C-146).
func databaseHostPath(deployment *unstructured.Unstructured) string {
	containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	volumes, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
	names := map[string]bool{}
	for _, raw := range containers {
		container, _ := raw.(map[string]any)
		if container["name"] != controlPlaneContainer {
			continue
		}
		mounts, _ := container["volumeMounts"].([]any)
		for _, rawMount := range mounts {
			mount, _ := rawMount.(map[string]any)
			if mount["mountPath"] == controlPlaneStateDirectory {
				if name, ok := mount["name"].(string); ok && name != "" {
					names[name] = true
				}
			}
		}
	}
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		name, _ := volume["name"].(string)
		if !names[name] {
			continue
		}
		hostPath, _ := volume["hostPath"].(map[string]any)
		if path, ok := hostPath["path"].(string); ok && path != "" {
			return path
		}
	}
	return ""
}

// adoptCandidateProblem checks the KOSD-C-146 adopt preconditions that depend
// only on the claim's metadata.
func adoptCandidateProblem(claim *unstructured.Unstructured) string {
	labels := claim.GetLabels()
	attribution, err := markers.AttributionOf(labels)
	if err != nil {
		return "the claim's attribution is unreadable"
	}
	if attribution != markers.AttributionUnmanaged {
		return "the claim already carries attribution markers"
	}
	if _, present := labels[markers.Released]; present {
		return "the claim carries the release marker"
	}
	if _, present := labels[markers.Declined]; present {
		return "the claim carries the declined marker"
	}
	if _, present := claim.GetAnnotations()[markers.AdoptedAt]; present {
		return "the claim carries an adoption time"
	}
	if claim.GetAnnotations()[api.DatabaseRequestAnnotation] != "" {
		return "the claim carries a database request annotation"
	}
	return ""
}

// declarationProblem compares the bound claim's spec with the request
// declaration and the required node (KOSD-C-146, ADM-C-76).
func declarationProblem(claim *unstructured.Unstructured, req *request, node string) string {
	decl := req.Declaration
	storageClass, _, _ := unstructured.NestedString(claim.Object, "spec", "storageClassName")
	if storageClass != decl.StorageClassName {
		return "the claim storageClassName differs from the declaration"
	}
	modes, _, _ := unstructured.NestedStringSlice(claim.Object, "spec", "accessModes")
	if !sameModes(modes, decl.AccessModes) {
		return "the claim accessModes differ from the declaration"
	}
	requested, _, _ := unstructured.NestedString(claim.Object, "spec", "resources", "requests", "storage")
	want, wantErr := resource.ParseQuantity(decl.Storage)
	got, gotErr := resource.ParseQuantity(requested)
	if wantErr != nil || gotErr != nil || got.Cmp(want) != 0 {
		return "the claim storage request differs from the declaration"
	}
	mode, found, _ := unstructured.NestedString(claim.Object, "spec", "volumeMode")
	if !found || mode == "" {
		mode = "Filesystem"
	}
	if mode != decl.VolumeMode {
		return "the claim volumeMode differs from the declaration"
	}
	if node != req.NodeConstraint.NodeName {
		return "the bound node differs from the nodeConstraint"
	}
	return ""
}

// sameModes compares two access mode lists as sets.
func sameModes(left, right []string) bool {
	leftSorted, rightSorted := sortedModes(left), sortedModes(right)
	if len(leftSorted) != len(rightSorted) {
		return false
	}
	for index := range leftSorted {
		if leftSorted[index] != rightSorted[index] {
			return false
		}
	}
	return true
}

// unmanagedClean reports whether the adopted claim is back to the unmanaged
// terminal state with none of the markers this transaction wrote.
func unmanagedClean(claim *unstructured.Unstructured) bool {
	labels := claim.GetLabels()
	attribution, err := markers.AttributionOf(labels)
	if err != nil || attribution != markers.AttributionUnmanaged {
		return false
	}
	for _, key := range []string{markers.ManagedBy, markers.OwnerUID, markers.AdoptedBy, markers.AdoptionReason, markers.Released} {
		if _, present := labels[key]; present {
			return false
		}
	}
	annotations := claim.GetAnnotations()
	if _, present := annotations[markers.AdoptedAt]; present {
		return false
	}
	if _, present := annotations[api.DatabaseRequestAnnotation]; present {
		return false
	}
	return true
}

// volumeDocument builds the database Volume the authorized create or adopt
// request asks for (KOSD-C-38, KOSD-C-39).
func (r *Reconciler) volumeDocument(req *request) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
		"metadata": map[string]any{
			"name": api.DatabaseVolumeName, "namespace": r.namespace,
			"labels":      map[string]any{markers.ManagedBy: write.ManagedByValue},
			"annotations": map[string]any{api.DatabaseRequestAnnotation: req.RequestID},
		},
		"spec": map[string]any{
			"mobility":     "node-local",
			"capacity":     req.Declaration.Storage,
			"storageClass": req.Declaration.StorageClassName,
			"nodeConstraint": map[string]any{
				"nodeName": req.NodeConstraint.NodeName,
			},
		},
	}}
}

// claimDocument builds the database claim a create request owns (KOSD-C-146).
func (r *Reconciler) claimDocument(volume *unstructured.Unstructured, req *request) *unstructured.Unstructured {
	decl := req.Declaration
	modes := make([]any, 0, len(decl.AccessModes))
	for _, mode := range decl.AccessModes {
		modes = append(modes, mode)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name": api.DatabaseVolumeName, "namespace": r.namespace,
			"labels": map[string]any{
				markers.ManagedBy: write.ManagedByValue,
				markers.OwnerUID:  string(volume.GetUID()),
			},
			"annotations": map[string]any{api.DatabaseRequestAnnotation: req.RequestID},
		},
		"spec": map[string]any{
			"accessModes":      modes,
			"storageClassName": decl.StorageClassName,
			"volumeMode":       decl.VolumeMode,
			"resources": map[string]any{
				"requests": map[string]any{"storage": decl.Storage},
			},
		},
	}}
}

// snapshotDocument builds the immutable pre-adoption snapshot record of the
// claim (KOSD-C-02, KOSD-C-146).
func snapshotDocument(claim *unstructured.Unstructured, now time.Time) *unstructured.Unstructured {
	spec, _, _ := unstructured.NestedMap(claim.Object, "spec")
	snapshot := adoption.Snapshot{
		Object:    write.Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: claim.GetNamespace(), Name: claim.GetName()},
		Spec:      spec,
		Reason:    api.DatabaseAdoptionReason,
		AdoptedBy: api.DatabaseVolumeName,
		AdoptedAt: now.UTC(),
	}
	encoded, _ := json.Marshal(snapshot)
	name := api.AdoptionSnapshotPrefix + string(claim.GetUID()) + "-" + strconv.FormatInt(now.UnixNano(), 10)
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{
			"name": name, "namespace": claim.GetNamespace(),
			"labels": map[string]any{
				api.AdoptionRecordLabel: api.AdoptionRecordValue,
				api.AdoptionUIDLabel:    string(claim.GetUID()),
			},
		},
		"data":      map[string]any{api.AdoptionSnapshotKey: string(encoded)},
		"immutable": true,
	}}
}

// snapshots lists the adoption snapshot records of one claim UID.
func (r *Reconciler) snapshots(ctx context.Context, claimUID string) ([]unstructured.Unstructured, error) {
	selector := fmt.Sprintf("%s=%s,%s=%s", api.AdoptionRecordLabel, api.AdoptionRecordValue, api.AdoptionUIDLabel, claimUID)
	return r.store.List(ctx, configMapResource, r.namespace, selector)
}

// applyVolumeStatus writes the install database volume status (KOSD-C-38).
func (r *Reconciler) applyVolumeStatus(ctx context.Context, volume *unstructured.Unstructured, phase, node, hash, reason, message string) error {
	generation := volume.GetGeneration()
	var conditions []metav1.Condition
	switch phase {
	case PhaseBound:
		conditions = state.Set(conditions, state.Applied(generation, message))
		conditions = state.Set(conditions, state.Condition("Ready", metav1.ConditionTrue, generation, "Bound", message))
		conditions = state.Set(conditions, state.Condition("Bound", metav1.ConditionTrue, generation, "Bound", message))
	case PhaseFailed:
		conditions = state.Set(conditions, state.Blocked(generation, reason, message))
		conditions = state.Set(conditions, state.Failure("Failed", generation, reason, message))
		conditions = state.Set(conditions, state.Condition("Ready", metav1.ConditionFalse, generation, reason, message))
		conditions = state.Set(conditions, state.Condition("Bound", metav1.ConditionFalse, generation, reason, message))
	default:
		conditions = state.Set(conditions, state.Blocked(generation, "Pending", message))
		conditions = state.Set(conditions, state.Condition("Ready", metav1.ConditionFalse, generation, "Pending", message))
		conditions = state.Set(conditions, state.Condition("Bound", metav1.ConditionFalse, generation, "Pending", message))
	}
	health := v1beta1.HealthStateUnavailable
	if phase == PhaseBound {
		health = v1beta1.HealthStateHealthy
	}
	encodedStatus := v1beta1.VolumeStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase:      phase,
			Health:     v1beta1.Health{State: health},
			Conditions: conditions,
		},
		VolumeUID:        string(volume.GetUID()),
		BoundClaimName:   api.DatabaseVolumeName,
		BoundNodeName:    node,
		ObservedSpecHash: hash,
	}
	statusMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&encodedStatus)
	if err != nil {
		return err
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Volume",
		"metadata": map[string]any{"name": api.DatabaseVolumeName, "namespace": r.namespace},
		"status":   statusMap,
	}}
	_, err = r.store.ApplyStatus(ctx, document)
	return err
}

// getVolume reads the database Volume; a missing one is nil.
func (r *Reconciler) getVolume(ctx context.Context) (*unstructured.Unstructured, error) {
	return r.read(ctx, r.volumeRef())
}

// getClaim reads the database claim; a missing one is nil.
func (r *Reconciler) getClaim(ctx context.Context) (*unstructured.Unstructured, error) {
	return r.read(ctx, r.claimRef())
}

// installCommitted reports whether the installation already owns a Deployment
// in the KOS namespace. Any committed Deployment closes the rollback
// eligibility of the original volume request (KOSD-C-39).
func (r *Reconciler) installCommitted(ctx context.Context) (bool, error) {
	deployments, err := r.store.List(ctx, deploymentResource, r.namespace, "")
	if err != nil {
		return false, err
	}
	return len(deployments) > 0, nil
}

// read reads one object, turning NotFound into nil.
func (r *Reconciler) read(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	object, err := r.store.Get(ctx, ref)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return object, nil
}

// operationRef, volumeRef and claimRef name the fixed objects the reconciler
// works on.
func (r *Reconciler) operationRef() write.Ref {
	return write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: r.namespace, Name: api.DatabaseOperationConfigMap}
}

func (r *Reconciler) volumeRef() write.Ref {
	return write.Ref{Group: api.Group, Version: "v1beta1", Kind: "Volume", Namespace: r.namespace, Name: api.DatabaseVolumeName}
}

func (r *Reconciler) claimRef() write.Ref {
	return write.Ref{Version: "v1", Kind: "PersistentVolumeClaim", Namespace: r.namespace, Name: api.DatabaseVolumeName}
}

// Status builders keep the fixed JSON shape of status.json (KOSD-C-39).
func malformedStatus(requestID, operation string) *status {
	return &status{
		SchemaVersion: 1, RequestID: requestID, Phase: PhaseFailed, Operation: operation,
		ReasonCode: stringPtr(ReasonOperationInvalid),
	}
}

func failureStatus(req *request, reason string, volume *unstructured.Unstructured, hash string) *status {
	status := &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseFailed, Operation: req.Operation,
		ClaimName: stringPtr(api.DatabaseVolumeName), ReasonCode: stringPtr(reason),
		ObservedSpecHash: stringPtr(hash),
	}
	if volume != nil {
		status.VolumeUID = stringPtr(string(volume.GetUID()))
	}
	if req.Operation == OperationBootstrapHostPath {
		status.ClaimName = nil
		status.ObservedSpecHash = nil
	}
	return status
}

func pendingStatus(req *request, volume *unstructured.Unstructured, hash string) *status {
	return &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhasePending, Operation: req.Operation,
		VolumeUID: stringPtr(string(volume.GetUID())), ClaimName: stringPtr(api.DatabaseVolumeName),
		ObservedSpecHash: stringPtr(hash),
	}
}

func boundStatus(req *request, volume *unstructured.Unstructured, node, hash string) *status {
	return &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseBound, Operation: req.Operation,
		VolumeUID: stringPtr(string(volume.GetUID())), ClaimName: stringPtr(api.DatabaseVolumeName),
		BoundNodeName: stringPtr(node), ObservedSpecHash: stringPtr(hash),
	}
}

func rolledBackStatus(req *request, originalVolumeUID string) *status {
	return &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhaseRolledBack, Operation: req.Operation,
		VolumeUID: stringPtr(originalVolumeUID), ClaimName: stringPtr(api.DatabaseVolumeName),
	}
}

func pendingMutationStatus(req *request, volumeUID *string) *status {
	return &status{
		SchemaVersion: 1, RequestID: req.RequestID, Phase: PhasePending, Operation: req.Operation,
		VolumeUID: volumeUID, ClaimName: stringPtr(api.DatabaseVolumeName),
	}
}

// deletionPending reports a DELETE that the API accepted but has not finished:
// the object carries a deletionTimestamp because a finalizer (for example the
// PVC protection finalizer) still has to be removed.
func deletionPending(object *unstructured.Unstructured) bool {
	return object != nil && object.GetDeletionTimestamp() != nil
}

// originFor records the request and the objects this request claimed.
func originFor(req *request, volume, claim *unstructured.Unstructured) *origin {
	evidence := &origin{Operation: req.raw}
	if volume != nil {
		evidence.VolumeUID = stringPtr(string(volume.GetUID()))
	}
	if claim != nil {
		evidence.PVCUID = stringPtr(string(claim.GetUID()))
	}
	return evidence
}

// originVolumeUID reads the original Volume UID pointer from recorded evidence.
func originVolumeUID(recorded *origin) *string {
	if recorded == nil || recorded.VolumeUID == nil {
		return nil
	}
	return stringPtr(*recorded.VolumeUID)
}

// pointerOf returns its argument.
func pointerOf(value *string) *string {
	return value
}

// deref returns the pointed-to string or an empty string.
func deref(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
