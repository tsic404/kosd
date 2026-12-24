-- KOSD-C-105 / KOSD-C-128: persist the ledger generation the control plane
-- permitted for one admitted write stage. A stage is dispatchable only after
-- its shared ledger registration is verified and this permit commits, so a
-- crash before the permit never sends a dispatch and a committed permit makes
-- a missing ledger row an anomaly rather than a fresh registration.

ALTER TABLE legacy_removal_admitted_writes ADD COLUMN dispatch_generation INTEGER NOT NULL DEFAULT 0;
ALTER TABLE legacy_removal_admitted_writes ADD COLUMN failure_dispatch_generation INTEGER NOT NULL DEFAULT 0;

CREATE INDEX legacy_removal_admitted_writes_write_id
    ON legacy_removal_admitted_writes(write_id)
    WHERE write_id <> '';
