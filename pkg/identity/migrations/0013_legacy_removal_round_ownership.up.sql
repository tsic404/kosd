-- KOSD-C-128 / KOSD-C-138: serialize fence rounds across replicas through one
-- shared owner lease, and retain the immutable admission binding plus the one
-- monotonic stage of each admitted ordinary write so recovery can resume the
-- exact next side effect after a process replacement.

ALTER TABLE legacy_removal_fences ADD COLUMN round_owner TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_fences ADD COLUMN round_lease_until INTEGER NOT NULL DEFAULT 0;

ALTER TABLE legacy_removal_admitted_writes ADD COLUMN operation TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN object_group TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN object_version TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN object_kind TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN object_resource TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN object_name TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN recovery_plan TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN stage TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN write_id TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN stage_plan TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN placeholder_uid TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN placeholder_resource_version TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN result_uid TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN failure_code TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN failure_message TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0;
