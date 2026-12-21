-- KOSD-C-105: retain the result reference of each admitted placeholder-free
-- DesktopEntry write so the original session can read its terminal state
-- without creating a second task store.

ALTER TABLE legacy_removal_admitted_writes ADD COLUMN result_id TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN account_id TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN session_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN request_key TEXT NOT NULL DEFAULT '';
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN create_mode TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX legacy_removal_admitted_writes_result_id
    ON legacy_removal_admitted_writes(result_id)
    WHERE result_id <> '';

CREATE UNIQUE INDEX legacy_removal_admitted_writes_request_key
    ON legacy_removal_admitted_writes(request_key)
    WHERE request_key <> '';
