package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/tsic404/kosd/pkg/change"
)

// ChangeLedger adapts the account database to change.Store (C-123): the
// instance history lives in the same control-plane database as the audit trail,
// so it is exported and restored with it (C-61). The control plane serves it
// read-only; the application reconciler is the only writer.
type ChangeLedger struct {
	// Store is the account database; required.
	Store *Store
	// Log receives the failures of a history write the caller must not learn
	// about; a record is a read fact, not part of the correctness path.
	Log *slog.Logger
}

// Append implements change.Store. The dedupe key is unique, so a reconciler
// round that repeats a change stores one row instead of growing the history
// (C-12).
func (l ChangeLedger) Append(ctx context.Context, record change.Record) (bool, error) {
	if l.Store == nil {
		return false, errors.New("identity: a change ledger needs a store")
	}
	if record.DedupeKey == "" || record.ID == "" {
		return false, errors.New("identity: a change record needs an identity")
	}
	members, err := json.Marshal(record.Members)
	if err != nil {
		return false, fmt.Errorf("identity: encode the change visibility: %w", err)
	}
	guests := 0
	if record.AllowGuests {
		guests = 1
	}
	result, err := l.Store.db.ExecContext(ctx, `INSERT INTO instance_changes
		(id, dedupe_key, instance_uid, namespace, name, kind, state, owner, members, allow_guests,
		 from_version, to_version, reason, actor, occurred_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(dedupe_key) DO NOTHING`,
		record.ID, record.DedupeKey, record.InstanceUID, record.Instance.Namespace, record.Instance.Name,
		string(record.Kind), string(record.State), record.Owner, string(members), guests,
		record.FromVersion, record.ToVersion, record.Reason, record.Actor, toMillis(record.OccurredAt))
	if err != nil {
		return false, fmt.Errorf("identity: store the change record: %w", err)
	}
	created, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("identity: store the change record: %w", err)
	}
	return created > 0, nil
}

// Record implements change.Recorder. A record that cannot be stored is logged
// instead of failing the reconciler round: the history is a read fact, and the
// lifecycle must not depend on the database being available (C-61, C-123).
func (l ChangeLedger) Record(ctx context.Context, record change.Record) {
	if _, err := l.Append(ctx, record); err != nil && l.Log != nil {
		l.Log.Error("instance change record failed", "instance", record.Instance.Namespace+"/"+record.Instance.Name, "kind", record.Kind, "error", err)
	}
}

// Changes implements change.Store: every record of every instance that has been
// called namespace/name, oldest first. The caller decides which instance the
// records belong to, because a deleted instance's rows outlive its name.
func (l ChangeLedger) Changes(ctx context.Context, namespace, name string) ([]change.Record, error) {
	if l.Store == nil {
		return nil, errors.New("identity: a change ledger needs a store")
	}
	rows, err := l.Store.db.QueryContext(ctx, `SELECT id, dedupe_key, instance_uid, namespace, name, kind, state,
		owner, members, allow_guests, from_version, to_version, reason, actor, occurred_at
		FROM instance_changes WHERE namespace = ? AND name = ? ORDER BY occurred_at, id`, namespace, name)
	if err != nil {
		return nil, fmt.Errorf("identity: read the change records: %w", err)
	}
	defer rows.Close()
	records := make([]change.Record, 0, 8)
	for rows.Next() {
		var (
			record     change.Record
			members    string
			guests     int
			occurredAt int64
		)
		if err := rows.Scan(&record.ID, &record.DedupeKey, &record.InstanceUID, &record.Instance.Namespace,
			&record.Instance.Name, &record.Kind, &record.State, &record.Owner, &members, &guests,
			&record.FromVersion, &record.ToVersion, &record.Reason, &record.Actor, &occurredAt); err != nil {
			return nil, fmt.Errorf("identity: read the change record: %w", err)
		}
		record.Instance.Group = "kos.tsic.top"
		record.Instance.Version = "v1beta1"
		record.Instance.Kind = "Application"
		if err := json.Unmarshal([]byte(members), &record.Members); err != nil {
			return nil, fmt.Errorf("identity: read the change visibility: %w", err)
		}
		record.AllowGuests = guests != 0
		record.OccurredAt = fromMillis(occurredAt)
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("identity: read the change records: %w", err)
	}
	return records, nil
}
