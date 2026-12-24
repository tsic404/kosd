package controlplane

import (
	"context"
	"errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// prepareReservedBatch drives the prepare phase of one freshly reserved
// DesktopEntry batch: only the required placeholder creates are dispatched, and
// whole-batch publication commits only after every required placeholder is
// authoritatively readable (KOSD-C-104, KOSD-C-105).
func (s *Server) prepareReservedBatch(ctx context.Context, batchKey string, plan *Plan, desired []desiredObject, grants map[string]Grant, leasesByRef map[string]UserWriteLease, identity string) *Error {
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
		if record.Operation != "create" || record.CreateMode == "direct" {
			continue
		}
		stageCtx := withUserWriteLease(ctx, lease)
		if grant, ok := grants[key]; ok {
			stageCtx = withUserWriteStageMeta(stageCtx, stageMetaForGrant(identity, grant))
		}
		if _, failure := s.stagePlaceholder(stageCtx, object, identity); failure != nil {
			if failure.SideEffects == SideEffectsUnknown {
				return pendingWriteError("原占位创建结果尚未确认，请以原请求查回")
			}
			return s.failBatchAndCleanup(ctx, batchKey, failure)
		}
	}
	return s.publishReservedBatch(ctx, batchKey, leasesByRef)
}

// publishReservedBatch verifies every required placeholder is readable and
// commits whole-batch acceptance. A loser of the publish-failure race reads the
// persisted batch outcome instead of inventing one (KOSD-C-104).
func (s *Server) publishReservedBatch(ctx context.Context, batchKey string, leasesByRef map[string]UserWriteLease) *Error {
	for _, lease := range leasesByRef {
		record, found, err := lease.Current(ctx)
		if err != nil || !found {
			return pendingWriteError("读取原占位阶段失败")
		}
		if record.Operation != "create" || record.CreateMode == "direct" {
			continue
		}
		if record.PrepareRefused || record.Stage == UserWriteStageFailedConfirmed || record.FailureCode != "" {
			return s.failBatchFromMember(ctx, batchKey, record)
		}
		if !s.admittedCreateReadable(ctx, record) {
			return pendingWriteError("原占位尚未权威可读，请以原请求查回")
		}
	}
	arbiter, ok := s.userWriteAdmission.(UserWriteBatchArbiter)
	if !ok {
		return nil
	}
	published, err := arbiter.PublishUserWriteBatch(ctx, batchKey)
	if err != nil {
		if errors.Is(err, ErrUserWriteAlreadyAdmitted) {
			return s.failBatchAndCleanup(ctx, batchKey, nil)
		}
		return pendingWriteError("提交整批受理失败，请以原请求查回")
	}
	if published {
		return nil
	}
	batch, found, readErr := s.readUserWriteBatch(ctx, batchKey)
	if readErr != nil {
		return pendingWriteError("读取原批次受理记录失败，请以原请求查回")
	}
	if !found {
		return pendingWriteError("原批次受理记录暂不可读，请以原请求查回")
	}
	if batch.State == UserWriteBatchAccepted {
		return nil
	}
	if batch.State == UserWriteBatchPrepareFailed {
		return s.failBatchAndCleanup(ctx, batchKey, nil)
	}
	return pendingWriteError("原批次受理尚未确认，请以原请求查回")
}

// drivePersistedBatchPrepare advances a persisted preparing batch from its
// recorded members only. A retry or replacement process never re-plans or
// borrows another request's admission (KOSD-C-104, KOSD-C-105).
func (s *Server) drivePersistedBatchPrepare(ctx context.Context, batch UserWriteBatchRecord, writes []UserWriteRecord) (bool, *Error) {
	if batch.State == "" || batch.State == UserWriteBatchAccepted {
		return true, nil
	}
	if batch.State == UserWriteBatchPrepareFailed {
		return false, s.failBatchAndCleanup(ctx, batch.Key, nil)
	}
	for _, write := range writes {
		if write.Operation != "create" || write.CreateMode == "direct" {
			continue
		}
		if write.PrepareRefused || write.FailureCode != "" || write.PrepareFailureCode != "" {
			return false, s.failBatchForRecord(ctx, batch, write)
		}
		if write.FinishedAt != nil {
			return false, pendingWriteError("原批次成员终态不可推进，请以原请求查回")
		}
		if write.Stage == UserWriteStagePlaceholderConfirmed {
			continue
		}
		if write.Stage != UserWriteStagePlaceholderIntent {
			return false, pendingWriteError("原占位阶段不可推进，请以原请求查回")
		}
		lease, found, err := s.userWriteAdmission.UserWrite(ctx, write.ID)
		if err != nil || !found || lease == nil {
			return false, pendingWriteError("读取原批次写入阶段失败")
		}
		plan, ok := decodeStagePlan(write.StagePlan)
		if !ok || plan.Verb != VerbCreate {
			return false, pendingWriteError("原占位计划不可读，请以原请求查回")
		}
		object := desiredObject{
			Ref:    write.Ref,
			Type:   write.Type,
			Object: &unstructured.Unstructured{Object: plan.Object},
		}
		stageCtx := withUserWriteStageMeta(withUserWriteLease(ctx, lease), stageMetaFromPlan(plan))
		if write.DispatchGeneration != 0 {
			install := s.installFor(write.Type)
			if install.UID == "" {
				install.UID = write.InstallationUID
			}
			state, recovered := s.queryExtensionOutcome(ctx, s.extensionWriteForStage(write, plan, install))
			if !recovered {
				return false, pendingWriteError("原占位创建结果暂不可读，请以原请求查回")
			}
			switch state.State {
			case WriteRecoveryClaimed:
				return false, pendingWriteError("原占位创建结果尚未确认，请以原请求查回")
			case WriteRecoverySealed:
				failure := state.Failure
				if failure == nil {
					failure = unavailableWriteError("执行方已封存该占位创建，未发出存储调用")
				}
				if failure.SideEffects == SideEffectsUnknown {
					return false, pendingWriteError("原占位创建结果尚未确认，请以原请求查回")
				}
				s.failUserWriteStage(stageCtx, lease, write.Stage, write.WriteID, failure, object, "", "")
				return false, s.failBatchAndCleanup(ctx, batch.Key, failure)
			case WriteRecoveryConfirmed:
				if state.Failure != nil {
					if state.Failure.SideEffects == SideEffectsUnknown {
						return false, pendingWriteError("原占位创建结果尚未确认，请以原请求查回")
					}
					s.failUserWriteStage(stageCtx, lease, write.Stage, write.WriteID, state.Failure, object, "", "")
					return false, s.failBatchAndCleanup(ctx, batch.Key, state.Failure)
				}
				if state.UID == "" || state.ResourceVersion == "" {
					return false, pendingWriteError("原占位创建缺少确证，请以原请求查回")
				}
				if _, failure := s.confirmPlaceholderStage(stageCtx, lease, ExtensionWriteResult{
					UID: state.UID, ResourceVersion: state.ResourceVersion,
				}, object, plan.PlanIdentity); failure != nil {
					if failure.SideEffects == SideEffectsUnknown {
						return false, pendingWriteError("原占位创建结果尚未确认，请以原请求查回")
					}
					return false, pendingWriteError("原占位尚未权威可读，请以原请求查回")
				}
				continue
			}
		}
		if _, failure := s.stagePlaceholder(stageCtx, object, plan.PlanIdentity); failure != nil {
			if failure.SideEffects == SideEffectsUnknown {
				return false, pendingWriteError("原占位创建结果尚未确认，请以原请求查回")
			}
			return false, s.failBatchAndCleanup(ctx, batch.Key, failure)
		}
	}
	refreshed, err := s.reloadBatchWrites(ctx, batch.Key)
	if err != nil {
		return false, pendingWriteError("读取原批次写入记录失败，请以原请求查回")
	}
	for _, record := range refreshed {
		if record.Operation != "create" || record.CreateMode == "direct" {
			continue
		}
		if record.PrepareRefused || record.Stage == UserWriteStageFailedConfirmed || record.FailureCode != "" {
			return false, s.failBatchForRecord(ctx, batch, record)
		}
		if !s.admittedCreateReadable(ctx, record) {
			return false, pendingWriteError("原占位尚未权威可读，请以原请求查回")
		}
	}
	arbiter, ok := s.userWriteAdmission.(UserWriteBatchArbiter)
	if !ok {
		return true, nil
	}
	published, err := arbiter.PublishUserWriteBatch(ctx, batch.Key)
	if err != nil {
		return false, pendingWriteError("提交整批受理失败，请以原请求查回")
	}
	if published {
		return true, nil
	}
	fresh, found, readErr := s.readUserWriteBatch(ctx, batch.Key)
	if readErr != nil {
		return false, pendingWriteError("读取原批次受理记录失败，请以原请求查回")
	}
	if !found {
		return false, pendingWriteError("原批次受理记录暂不可读，请以原请求查回")
	}
	if fresh.State == UserWriteBatchAccepted {
		return true, nil
	}
	if fresh.State == UserWriteBatchPrepareFailed {
		return false, s.failBatchAndCleanup(ctx, batch.Key, nil)
	}
	return false, pendingWriteError("原批次受理尚未确认，请以原请求查回")
}

// failBatchAndCleanup persists a confirmed prepare failure mutually exclusive
// with publication, then drives compensating cleanup. It returns the original
// sync refusal only once cleanup is fully verified; otherwise it returns the
// cleanup-pending unknown envelope (KOSD-C-104 batch prepare cleanup).
func (s *Server) failBatchAndCleanup(ctx context.Context, batchKey string, failure *Error) *Error {
	arbiter, hasArbiter := s.userWriteAdmission.(UserWriteBatchArbiter)
	var syncErr *Error
	if failure != nil {
		batchFailure := batchFailureFromError(failure)
		persisted := false
		if hasArbiter {
			ok, err := arbiter.FailUserWriteBatch(ctx, batchKey, batchFailure)
			if err == nil && ok {
				syncErr = syncErrorFromBatchFailure(batchFailure)
			} else if err != nil && !errors.Is(err, ErrUserWriteAlreadyAdmitted) {
				return pendingWriteError("记录批次准备失败证据失败，请以原请求查回")
			} else {
				fresh, found, readErr := s.readUserWriteBatch(ctx, batchKey)
				if readErr != nil {
					return pendingWriteError("读取原批次受理记录失败，请以原请求查回")
				}
				if found && fresh.State == UserWriteBatchAccepted {
					return nil
				}
				if found && fresh.State == UserWriteBatchPrepareFailed {
					persisted = true
					syncErr = syncErrorFromBatch(fresh)
				} else {
					return pendingWriteError("记录批次准备失败证据失败，请以原请求查回")
				}
			}
		}
		if !persisted && syncErr == nil {
			// A fake admission without the arbiter seam keeps the synchronous
			// refusal semantics of the in-memory failure.
			syncErr = syncErrorFromBatchFailure(batchFailure)
		}
	} else {
		batch, found, err := s.readUserWriteBatch(ctx, batchKey)
		if err != nil {
			return pendingWriteError("读取原批次受理记录失败，请以原请求查回")
		}
		if !found {
			return batchPrepareCleanupPendingError()
		}
		if batch.State == UserWriteBatchAccepted {
			return nil
		}
		if batch.State != UserWriteBatchPrepareFailed {
			return batchPrepareCleanupPendingError()
		}
		syncErr = syncErrorFromBatch(batch)
	}
	cleaned, err := s.cleanupPersistedBatch(ctx, batchKey)
	if err != nil || !cleaned {
		return batchPrepareCleanupPendingError()
	}
	return syncErr
}

// cleanupPersistedBatch advances every created placeholder of one failed batch
// through the original executor identity and original UID/RV, releasing the
// reservation only after the authoritative readback confirms the original UIDs
// are gone (KOSD-C-104 batch prepare cleanup).
func (s *Server) cleanupPersistedBatch(ctx context.Context, batchKey string) (bool, error) {
	lookup, ok := s.userWriteAdmission.(UserWriteBatchLookup)
	if !ok {
		return false, nil
	}
	batch, found, err := lookup.UserWriteBatch(ctx, batchKey)
	if err != nil {
		return false, err
	}
	if !found {
		return true, nil
	}
	if batch.State != UserWriteBatchPrepareFailed || !batch.PublishBlocked {
		return false, nil
	}
	writes, err := lookup.UserWriteBatchWrites(ctx, batchKey)
	if err != nil {
		return false, err
	}
	for _, write := range writes {
		if write.Operation != "create" || write.CreateMode == "direct" {
			continue
		}
		if write.CleanupState == BatchCleanupDone {
			continue
		}
		lease, lfound, lerr := s.userWriteAdmission.UserWrite(ctx, write.ID)
		if lerr != nil || !lfound || lease == nil {
			return false, lerr
		}
		done, cerr := s.cleanupBatchMember(ctx, lease, write)
		if cerr != nil || !done {
			return false, cerr
		}
	}
	arbiter, ok := s.userWriteAdmission.(UserWriteBatchArbiter)
	if !ok {
		return true, nil
	}
	return arbiter.ReleaseUserWriteBatch(ctx, batchKey)
}

// cleanupBatchMember establishes one placeholder create's terminal state and,
// when a placeholder was written, dispatches one compensating delete under the
// original executor identity and original UID/RV (KOSD-C-104).
func (s *Server) cleanupBatchMember(ctx context.Context, lease UserWriteLease, write UserWriteRecord) (bool, error) {
	cleanup, ok := lease.(UserWriteBatchCleanup)
	if !ok {
		return false, nil
	}
	record, found, err := lease.Current(ctx)
	if err != nil || !found {
		return false, err
	}
	if record.CleanupState == BatchCleanupDone {
		return true, nil
	}
	if record.Operation != "create" || record.CreateMode == "direct" {
		return true, nil
	}
	if record.PlaceholderUID == "" {
		if record.PrepareRefused || record.Stage == UserWriteStageFailedConfirmed || record.FailureCode != "" {
			code := firstNonEmpty(record.PrepareFailureCode, record.FailureCode, CodeWriteFailed)
			message := firstNonEmpty(record.PrepareFailureMessage, record.FailureMessage)
			ok, err := cleanup.RecordPrepareRefusal(ctx, code, message)
			return ok, err
		}
		if record.DispatchGeneration == 0 {
			ok, err := cleanup.MarkNotSent(ctx)
			return ok, err
		}
		confirmed, err := s.recoverPlaceholderCreateForCleanup(ctx, lease, record, cleanup)
		if err != nil || !confirmed {
			return confirmed, err
		}
		record, found, err = lease.Current(ctx)
		if err != nil || !found {
			return false, err
		}
		if record.PlaceholderUID == "" {
			return record.CleanupState == BatchCleanupDone, nil
		}
	}
	if record.CleanupState == BatchCleanupDeleteConfirmed {
		return s.verifyCleanupPlaceholderGone(ctx, cleanup, record)
	}
	cleanupID := record.CleanupWriteID
	if cleanupID == "" {
		allocated, allocErr := newResultID()
		if allocErr != nil {
			return false, allocErr
		}
		cleanupID = allocated
	}
	actualID, ok, err := cleanup.BeginCleanup(ctx, cleanupID)
	if err != nil {
		return false, err
	}
	if !ok || actualID == "" {
		fresh, found, readErr := lease.Current(ctx)
		if readErr != nil || !found {
			return false, readErr
		}
		switch fresh.CleanupState {
		case BatchCleanupDone:
			return true, nil
		case BatchCleanupDeleteConfirmed:
			return s.verifyCleanupPlaceholderGone(ctx, cleanup, fresh)
		default:
			return false, nil
		}
	}
	record.CleanupWriteID = actualID
	record.CleanupState = BatchCleanupIntent
	return s.runCleanupPlaceholderDelete(ctx, lease, cleanup, record)
}

// recoverPlaceholderCreateForCleanup establishes whether one permitted create
// was never sent, was refused, or wrote a placeholder (KOSD-C-104).
func (s *Server) recoverPlaceholderCreateForCleanup(ctx context.Context, lease UserWriteLease, record UserWriteRecord, cleanup UserWriteBatchCleanup) (bool, error) {
	plan, ok := decodeStagePlan(record.StagePlan)
	if !ok || plan.Verb != VerbCreate {
		return false, nil
	}
	createWrite := s.extensionWriteForStage(record, plan, s.installFor(record.Type))
	state, ok := s.queryExtensionOutcome(ctx, createWrite)
	if !ok {
		return false, nil
	}
	if state.State == WriteRecoveryUnclaimed {
		sealed := false
		if sealer, ok := s.extensionWriter.(ExtensionWriteSealer); ok {
			sealed, _ = sealer.SealWrite(ctx, createWrite)
		}
		if !sealed {
			state, ok = s.queryExtensionOutcome(ctx, createWrite)
			if !ok || state.State == WriteRecoveryUnclaimed || state.State == WriteRecoveryClaimed {
				return false, nil
			}
		} else {
			state = ExtensionWriteRecoveryState{State: WriteRecoverySealed}
		}
	}
	switch state.State {
	case WriteRecoverySealed:
		return cleanup.MarkNotSent(ctx)
	case WriteRecoveryClaimed:
		return false, nil
	case WriteRecoveryConfirmed:
		if state.Failure != nil && state.Failure.SideEffects != SideEffectsUnknown {
			code := firstNonEmpty(state.Failure.Code, CodeWriteFailed)
			return cleanup.RecordPrepareRefusal(ctx, code, state.Failure.Message)
		}
		if state.UID == "" || state.ResourceVersion == "" {
			return false, nil
		}
		confirmed, err := lease.ConfirmPlaceholder(ctx, record.WriteID, string(state.UID), state.ResourceVersion)
		if err != nil {
			return false, err
		}
		if !confirmed {
			fresh, found, readErr := lease.Current(ctx)
			if readErr != nil || !found {
				return false, readErr
			}
			return fresh.PlaceholderUID == string(state.UID), nil
		}
		return true, nil
	default:
		return false, nil
	}
}

// runCleanupPlaceholderDelete sends or recovers the one compensating delete of
// an original placeholder under the original executor identity and original
// UID/RV (KOSD-C-104).
func (s *Server) runCleanupPlaceholderDelete(ctx context.Context, lease UserWriteLease, cleanup UserWriteBatchCleanup, record UserWriteRecord) (bool, error) {
	if record.CleanupState == BatchCleanupDeleteConfirmed {
		return s.verifyCleanupPlaceholderGone(ctx, cleanup, record)
	}
	deleteWrite := s.batchCleanupDeleteWrite(record)
	generation, err := cleanup.CleanupDispatchGeneration(ctx, record.CleanupWriteID)
	if err != nil {
		return false, err
	}
	if generation == 0 {
		registrar, ok := s.extensionWriter.(ExtensionWriteRegistrar)
		if !ok {
			return false, nil
		}
		registered, registerErr := registrar.RegisterWrite(ctx, deleteWrite, 0)
		if registerErr != nil || registered == 0 {
			return false, registerErr
		}
		permitted, permitErr := cleanup.PermitCleanup(ctx, record.CleanupWriteID, registered)
		if permitErr != nil {
			return false, permitErr
		}
		if !permitted {
			reread, rereadErr := cleanup.CleanupDispatchGeneration(ctx, record.CleanupWriteID)
			if rereadErr != nil || reread != registered {
				return false, rereadErr
			}
		}
		generation = registered
	}
	deleteWrite.Generation = generation
	state, recovered := s.queryExtensionOutcome(ctx, deleteWrite)
	if !recovered {
		// A committed permit makes unreadable or missing ledger evidence an
		// anomaly; it never authorizes a fresh dispatch (KOSD-C-105).
		return false, nil
	}
	switch state.State {
	case WriteRecoveryClaimed, WriteRecoverySealed:
		return false, nil
	case WriteRecoveryConfirmed:
		if state.Failure != nil {
			// A confirmed refusal of the compensating delete (permission or
			// original-UID/RV precondition) keeps cleanup blocked; it is
			// never retried with a new version, name or identity.
			return false, nil
		}
		return s.recordCleanupDeleteReceipt(ctx, lease, cleanup, record)
	}
	release, acquired := s.beginUserWriteDispatch("cleanup:" + record.CleanupWriteID)
	if !acquired {
		return false, nil
	}
	defer release()
	var failure *Error
	if writer, ok := s.extensionWriter.(ExtensionWriteResultWriter); ok {
		_, failure = writer.SubmitResult(ctx, deleteWrite)
	} else {
		_, failure = s.extensionWriter.Submit(ctx, deleteWrite)
	}
	if failure != nil {
		// Unknown answers are recovered later; confirmed refusals never retry.
		return false, nil
	}
	return s.recordCleanupDeleteReceipt(ctx, lease, cleanup, record)
}

func (s *Server) recordCleanupDeleteReceipt(ctx context.Context, lease UserWriteLease, cleanup UserWriteBatchCleanup, record UserWriteRecord) (bool, error) {
	confirmed, err := cleanup.ConfirmCleanup(ctx)
	if err != nil {
		return false, err
	}
	if !confirmed {
		fresh, found, readErr := lease.Current(ctx)
		if readErr != nil || !found {
			return false, readErr
		}
		if fresh.CleanupState != BatchCleanupDeleteConfirmed {
			return false, nil
		}
		record = fresh
	}
	return s.verifyCleanupPlaceholderGone(ctx, cleanup, record)
}

// verifyCleanupPlaceholderGone confirms the original UID is absent from the
// authoritative object. A same-name object with another UID and a missing name
// are only accepted after the same-dispatch delete receipt; a deletionTimestamp
// on the original UID is never enough (KOSD-C-104).
func (s *Server) verifyCleanupPlaceholderGone(ctx context.Context, cleanup UserWriteBatchCleanup, record UserWriteRecord) (bool, error) {
	current, err := s.authoritativeGet(ctx, record.Type, record.Ref)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return cleanup.CompleteCleanup(ctx)
		}
		return false, nil
	}
	if current.GetUID() == "" || string(current.GetUID()) == record.PlaceholderUID {
		return false, nil
	}
	return cleanup.CompleteCleanup(ctx)
}

func (s *Server) batchCleanupDeleteWrite(record UserWriteRecord) ExtensionWrite {
	plan, _ := decodeStagePlan(record.StagePlan)
	return ExtensionWrite{
		Verb:            VerbDelete,
		Type:            record.Type,
		Ref:             record.Ref,
		Extension:       firstNonEmpty(record.Extension, plan.Extension),
		InstallUID:      record.InstallationUID,
		Declaration:     firstNonEmpty(record.Declaration, plan.Declaration),
		Executor:        firstNonEmpty(record.Executor, plan.Executor, ExtensionExecutorIdentity),
		UID:             record.PlaceholderUID,
		ResourceVersion: record.PlaceholderResourceVersion,
		WriteID:         record.CleanupWriteID,
		AccountID:       firstNonEmpty(plan.AccountID, record.AccountID),
		Username:        plan.Actor,
		Role:            plan.Role,
		SessionHash:     firstNonEmpty(plan.SessionHash, record.SessionHash),
	}
}

// queryExtensionOutcome distinguishes a retained executor answer from
// unreadable evidence; only the former may advance a stage (KOSD-C-104).
func (s *Server) queryExtensionOutcome(ctx context.Context, write ExtensionWrite) (ExtensionWriteRecoveryState, bool) {
	if s.extensionWriter == nil {
		return ExtensionWriteRecoveryState{}, false
	}
	switch recoverer := s.extensionWriter.(type) {
	case ExtensionWriteStateRecovery:
		state, err := recoverer.RecoverWriteState(ctx, write)
		if err != nil {
			return ExtensionWriteRecoveryState{}, false
		}
		return state, true
	case ExtensionWriteRecovery:
		uid, failure, found := recoverer.RecoverWrite(ctx, write)
		if failure != nil && failure.SideEffects == SideEffectsUnknown {
			return ExtensionWriteRecoveryState{}, false
		}
		if !found {
			return ExtensionWriteRecoveryState{State: WriteRecoveryUnclaimed}, true
		}
		if failure != nil {
			return ExtensionWriteRecoveryState{State: WriteRecoveryConfirmed, Failure: failure}, true
		}
		return ExtensionWriteRecoveryState{State: WriteRecoveryConfirmed, UID: uid}, true
	default:
		return ExtensionWriteRecoveryState{}, false
	}
}

func (s *Server) readUserWriteBatch(ctx context.Context, key string) (UserWriteBatchRecord, bool, error) {
	lookup, ok := s.userWriteAdmission.(UserWriteBatchLookup)
	if !ok {
		return UserWriteBatchRecord{}, false, nil
	}
	return lookup.UserWriteBatch(ctx, key)
}

func (s *Server) reloadBatchWrites(ctx context.Context, key string) ([]UserWriteRecord, error) {
	lookup, ok := s.userWriteAdmission.(UserWriteBatchLookup)
	if !ok {
		return nil, nil
	}
	return lookup.UserWriteBatchWrites(ctx, key)
}

func batchFailureFromError(failure *Error) UserWriteBatchFailure {
	stage := failure.Stage
	if stage == "" {
		stage = StageApply
	}
	code := failure.Code
	if code == CodeObjectExists {
		code = CodeConflict
	}
	return UserWriteBatchFailure{
		Status:             failure.status(),
		Code:               code,
		Message:            failure.Message,
		Stage:              stage,
		SideEffects:        SideEffectsNone,
		Retryable:          failure.Retryable,
		RequiresUserAction: failure.RequiresUserAction,
	}
}

// batchFailureErrorFromRecord reconstructs the confirmed refusal recorded on
// one member when a background recovery discovers it before the batch failure
// was persisted (KOSD-C-104).
func batchFailureErrorFromRecord(record UserWriteRecord) *Error {
	code := firstNonEmpty(record.PrepareFailureCode, record.FailureCode, CodeWriteFailed)
	if code == CodeObjectExists {
		code = CodeConflict
	}
	requiresAction := code == CodeConflict
	return &Error{
		Code:               code,
		Message:            firstNonEmpty(record.PrepareFailureMessage, record.FailureMessage),
		Stage:              StageApply,
		RequiresUserAction: requiresAction,
		SideEffects:        SideEffectsNone,
	}
}

// failBatchForRecord marks a batch failed from one member's persisted refusal,
// or drives cleanup when the batch already records the failure (KOSD-C-104).
func (s *Server) failBatchForRecord(ctx context.Context, batch UserWriteBatchRecord, record UserWriteRecord) *Error {
	if batch.State == UserWriteBatchPrepareFailed {
		return s.failBatchAndCleanup(ctx, batch.Key, nil)
	}
	return s.failBatchAndCleanup(ctx, batch.Key, batchFailureErrorFromRecord(record))
}

// failBatchFromMember persists or reuses a batch failure discovered from one
// member record whose batch was not loaded yet (KOSD-C-104).
func (s *Server) failBatchFromMember(ctx context.Context, batchKey string, record UserWriteRecord) *Error {
	batch, found, err := s.readUserWriteBatch(ctx, batchKey)
	if err != nil {
		return pendingWriteError("读取原批次受理记录失败，请以原请求查回")
	}
	if !found {
		return s.failBatchAndCleanup(ctx, batchKey, batchFailureErrorFromRecord(record))
	}
	if batch.State == UserWriteBatchAccepted {
		return nil
	}
	return s.failBatchForRecord(ctx, batch, record)
}

func syncErrorFromBatchFailure(failure UserWriteBatchFailure) *Error {
	stage := failure.Stage
	if stage == "" {
		stage = StageApply
	}
	return &Error{
		Code:               failure.Code,
		Message:            failure.Message,
		Stage:              stage,
		Retryable:          failure.Retryable,
		RequiresUserAction: failure.RequiresUserAction,
		SideEffects:        SideEffectsNone,
	}
}

func syncErrorFromBatch(batch UserWriteBatchRecord) *Error {
	stage := Stage(batch.FailureStage)
	if stage == "" {
		stage = StageApply
	}
	return &Error{
		Code:               batch.FailureCode,
		Message:            batch.FailureMessage,
		Stage:              stage,
		Retryable:          batch.FailureRetryable,
		RequiresUserAction: batch.FailureRequiresUserAction,
		SideEffects:        SideEffectsNone,
	}
}

func batchPrepareCleanupPendingError() *Error {
	return &Error{
		Code:               CodeDesktopEntryBatchPrepareCleanupPending,
		Message:            "整批写入未被受理，服务端正在清理本次准备的占位，请以原输入查回",
		Stage:              StageApply,
		Retryable:          true,
		RequiresUserAction: false,
		SideEffects:        SideEffectsUnknown,
	}
}
