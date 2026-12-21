DROP INDEX IF EXISTS legacy_removal_admitted_writes_pending;
DROP TABLE IF EXISTS legacy_removal_admitted_writes;
ALTER TABLE legacy_removal_requests DROP COLUMN dispatch_outcome;
