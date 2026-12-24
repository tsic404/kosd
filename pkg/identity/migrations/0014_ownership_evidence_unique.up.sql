-- KOSD-C-139: one object UID has at most one successful ownership evidence
-- record. Recovery may replay the audit insert; the unique partial index keeps
-- the association single while audit stays append-only.

CREATE UNIQUE INDEX audit_desktop_entry_owner_unique
    ON audit(object_uid)
    WHERE verb = 'desktop_entry_owner_recorded' AND result = 'accepted';
