-- KOSD-C-128 / KOSD-C-138: retain the authoritative same-dispatch delete
-- answer so a delayed disappearance readback advances the terminal without a
-- second delete, and track accepted ordinary DesktopEntry writes until their
-- terminal state so a close-drain waits for them before reporting drained.

ALTER TABLE legacy_removal_requests ADD COLUMN dispatch_outcome TEXT NOT NULL DEFAULT '';

CREATE TABLE legacy_removal_admitted_writes (
    id               TEXT PRIMARY KEY,
    installation_uid TEXT NOT NULL,
    namespace        TEXT NOT NULL,
    accepted_at      INTEGER NOT NULL,
    finished_at      INTEGER
);

CREATE INDEX legacy_removal_admitted_writes_pending
    ON legacy_removal_admitted_writes(installation_uid, namespace, finished_at);
