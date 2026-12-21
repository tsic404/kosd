-- KOSD-C-104 (kosd-c-104-batch-prepare-cleanup): persist whole-batch prepare
-- and publish state mutually exclusive with accepted publication, and the
-- per-write cleanup evidence of a failed prepare.

ALTER TABLE legacy_removal_admitted_batches ADD COLUMN state TEXT NOT NULL DEFAULT 'accepted';
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN publish_blocked INTEGER NOT NULL DEFAULT 0;
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_status INTEGER NOT NULL DEFAULT 0;
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_code TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_message TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_stage TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_side_effects TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_retryable INTEGER NOT NULL DEFAULT 0;
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN failure_requires_user_action INTEGER NOT NULL DEFAULT 0;
ALTER TABLE legacy_removal_admitted_batches ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0;

ALTER TABLE legacy_removal_admitted_writes ADD COLUMN prepare_refused INTEGER NOT NULL DEFAULT 0;
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN prepare_failure_code TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN prepare_failure_message TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN cleanup_state TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN cleanup_write_id TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN cleanup_dispatch_generation INTEGER NOT NULL DEFAULT 0;
