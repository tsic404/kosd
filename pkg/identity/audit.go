package identity

import (
	"context"
	"errors"
	"strconv"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
)

// Operator implements controlplane.Actor (C-14): the account behind the
// resolved session names the write. No session means no name, and the control
// plane records its process subject instead.
func Operator(ctx context.Context) string {
	session, ok := FromContext(ctx)
	if !ok {
		return ""
	}
	return session.Username
}

// AuditTrail adapts the account database to the control plane's audit seam
// (C-14): every write attempt is appended to the same store the accounts and
// sessions live in, so the trail is exported and restored with them.
type AuditTrail struct {
	// Store is the account database; required.
	Store *Store
}

// Record implements controlplane.Auditor. Kernel and extension writes share one
// stream; a record names the extension when one wrote the object.
func (t AuditTrail) Record(ctx context.Context, record controlplane.AuditRecord) error {
	if t.Store == nil {
		return errors.New("identity: an audit trail needs a store")
	}
	return t.Store.AppendAudit(ctx, AuditEntry{
		Actor:           record.Actor,
		ActorAccountID:  record.ActorAccountID,
		Executor:        record.Executor,
		Object:          record.Object.String(),
		ObjectUID:       record.ObjectUID,
		ObjectGroup:     record.ObjectGroup,
		ObjectResource:  record.ObjectResource,
		ObjectNamespace: record.ObjectNamespace,
		ObjectName:      record.ObjectName,
		Verb:            record.Verb,
		Result:          record.Result,
		Source:          record.Source,
		Extension:       record.Extension,
		OccurredAt:      record.OccurredAt,
	})
}

// RecordOwnership appends one confirmed formal DesktopEntry ownership record
// (KOSD-C-139). The record carries the actor, immutable account ID, executor
// and the storage-assigned object UID. Replaying the same confirmed write is
// idempotent: the unique object UID keeps one evidence record while audit
// stays append-only.
func (t AuditTrail) RecordOwnership(ctx context.Context, record controlplane.AuditRecord) error {
	if t.Store == nil {
		return errors.New("identity: an audit trail needs a store")
	}
	record.Verb = DesktopEntryOwnerRecorded
	record.Result = controlplane.ResultAccepted
	return t.Store.AppendOwnershipEvidence(ctx, AuditEntry{
		Actor:           record.Actor,
		ActorAccountID:  record.ActorAccountID,
		Executor:        record.Executor,
		Object:          record.Object.String(),
		ObjectUID:       record.ObjectUID,
		ObjectGroup:     record.ObjectGroup,
		ObjectResource:  record.ObjectResource,
		ObjectNamespace: record.ObjectNamespace,
		ObjectName:      record.ObjectName,
		Verb:            record.Verb,
		Result:          record.Result,
		Source:          record.Source,
		Extension:       record.Extension,
		OccurredAt:      record.OccurredAt,
	})
}

// OwnershipEvidence reads the confirmed formal DesktopEntry ownership records
// of one storage-assigned UID so the recovery path can verify evidence before
// settling the admitted write (KOSD-C-139).
func (t AuditTrail) OwnershipEvidence(ctx context.Context, uid string) ([]controlplane.AuditRecord, error) {
	if t.Store == nil {
		return nil, errors.New("identity: an audit trail needs a store")
	}
	entries, err := t.Store.OwnershipEvidence(ctx, uid)
	if err != nil {
		return nil, err
	}
	records := make([]controlplane.AuditRecord, 0, len(entries))
	for _, entry := range entries {
		records = append(records, controlplane.AuditRecord{
			Actor:           entry.Actor,
			ActorAccountID:  entry.ActorAccountID,
			Executor:        entry.Executor,
			ObjectUID:       entry.ObjectUID,
			ObjectGroup:     entry.ObjectGroup,
			ObjectResource:  entry.ObjectResource,
			ObjectNamespace: entry.ObjectNamespace,
			ObjectName:      entry.ObjectName,
			Verb:            entry.Verb,
			Result:          entry.Result,
			Source:          entry.Source,
			Extension:       entry.Extension,
			OccurredAt:      entry.OccurredAt,
		})
	}
	return records, nil
}

// Audit vocabulary of an account write (C-14).
const (
	// accountKind names an account in the audit trail.
	accountKind = "Account"
)

// Audit vocabulary of a preference write (C-14).
const (
	// preferenceKind names a preference in the audit trail.
	preferenceKind = "Preference"
	// preferenceVerb names the write that assigns a value.
	preferenceVerb = "set"
)

// validatePreferenceTarget refuses a domain or key the audit record cannot
// hold, so a malformed request cannot grow the trail. A declaration only fixes
// that a key is non-empty, so the bound covers length and format rather than
// imposing a name shape C-27 never required.
func validatePreferenceTarget(identifier, key string) error {
	if !controlplane.RecordableName(identifier) {
		return invalid("偏好域无效或超过 " + strconv.Itoa(controlplane.MaxRecordNameLength) + " 字节")
	}
	if !controlplane.RecordableName(key) {
		return invalid("偏好键无效或超过 " + strconv.Itoa(controlplane.MaxRecordNameLength) + " 字节")
	}
	return nil
}

// validateAccountTarget refuses a name the audit record cannot carry before the
// write is attempted, so a record's object always reads as exactly one account.
func validateAccountTarget(name string) error {
	if !controlplane.RecordableName(name) {
		return invalid("账号名无效或超过 " + strconv.Itoa(controlplane.MaxRecordNameLength) + " 字节")
	}
	return nil
}

// RecordAudit appends one account write to the audit trail (C-14). The record
// names the account the write touched; the write has already happened, so a
// record that cannot be stored is logged instead of failing the request.
func (s *Service) RecordAudit(ctx context.Context, actor, username, verb, result string) {
	controlplane.RecordAudit(ctx, s.auditor, s.log, controlplane.AuditRecord{
		Actor:      actor,
		Object:     controlplane.ObjectRef{Group: api.Group, Kind: accountKind, Name: username},
		Verb:       verb,
		Result:     result,
		Source:     controlplane.SourceAPI,
		OccurredAt: s.now().UTC(),
	})
}

// recordPreference appends the audit record of one preference write attempt
// (C-14). The account is the operator and the object's scope, the extension
// names the domain and the key names what was written; a refused attempt is
// recorded as well.
func (s *Service) recordPreference(ctx context.Context, session Session, identifier, key string, failure error) {
	controlplane.RecordAudit(ctx, s.auditor, s.log, controlplane.AuditRecord{
		Actor:      session.Username,
		Object:     controlplane.ObjectRef{Group: api.Group, Kind: preferenceKind, Namespace: identifier, Name: key},
		Verb:       preferenceVerb,
		Result:     preferenceResult(failure),
		Source:     controlplane.SourceAPI,
		OccurredAt: s.now().UTC(),
	})
}

// preferenceResult names the outcome of one attempt.
func preferenceResult(failure error) string {
	if failure != nil {
		return controlplane.ResultRejected
	}
	return controlplane.ResultAccepted
}
