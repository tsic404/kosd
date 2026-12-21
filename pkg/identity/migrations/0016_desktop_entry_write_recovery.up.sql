-- KOSD-C-128 / KOSD-C-105: retain the immutable original plan binding,
-- failure projection identity, and whole-batch identity so recovery uses the
-- original admission instead of re-deriving or adopting another request.

ALTER TABLE legacy_removal_admitted_writes ADD COLUMN declaration TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN extension TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN executor TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN binding_key TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN batch_key TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN failure_result_id TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN result_resource_version TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX legacy_removal_admitted_writes_binding_key
    ON legacy_removal_admitted_writes(binding_key)
    WHERE binding_key <> '';

CREATE INDEX legacy_removal_admitted_writes_batch
    ON legacy_removal_admitted_writes(batch_key)
    WHERE batch_key <> '';

CREATE TABLE legacy_removal_admitted_batches (
    key              TEXT PRIMARY KEY,
    installation_uid TEXT NOT NULL,
    account_id       TEXT NOT NULL DEFAULT '',
    session_hash     TEXT NOT NULL DEFAULT '',
    plan             TEXT NOT NULL,
    write_ids        TEXT NOT NULL DEFAULT '[]',
    created_at       INTEGER NOT NULL
);
