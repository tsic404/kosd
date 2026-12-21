-- Instance action receipts and catalogue offer records (C-141, C-123).
--
-- instance_receipts holds one C-123 acceptance fact per confirmation, keyed by
-- the instance UID and the confirmation identifier, so a resubmission of the
-- same reference reads the stored receipt instead of being a second acceptance
-- (C-84). The receipt carries the accepted 202 response, the acting account and
-- session, and the expiry of the preview reference it was issued for; it never
-- stores the preview reference itself. The pending state holds a confirmation
-- whose storage result is still unknown: the row is released when the result
-- is attributed, so a retry continues the original request instead of starting
-- a second one. retry_key is the (instance UID, rollback ID) pair of a
-- retryUpgrade confirmation, which the shared ordering transaction checks for an
-- already accepted retry (C-141).
--
-- catalogue_offers holds the published catalogue fact per (source, entry): the
-- currently offered digest and its snapshot name, UID, version, a monotonic
-- offer revision, the optional pending confirmation key and the update time.
-- The catalogue sync is the sole writer of the published state and the
-- confirmation transaction is the sole writer of the pending key, so the offer
-- revision is the shared ordering point between a withdrawal and a confirmation
-- (C-141).

CREATE TABLE instance_receipts (
    instance_uid       TEXT NOT NULL,
    confirmation_id    TEXT NOT NULL,
    namespace          TEXT NOT NULL,
    name               TEXT NOT NULL,
    action             TEXT NOT NULL,
    account            TEXT NOT NULL DEFAULT '',
    session_id         TEXT NOT NULL DEFAULT '',
    state              TEXT NOT NULL CHECK (state IN ('pending', 'accepted')),
    response           TEXT NOT NULL DEFAULT '',
    storage_key        TEXT NOT NULL DEFAULT '',
    offer_source       TEXT NOT NULL DEFAULT '',
    offer_entry        TEXT NOT NULL DEFAULT '',
    owner              TEXT NOT NULL DEFAULT '',
    members            TEXT NOT NULL DEFAULT '[]',
    allow_guests       INTEGER NOT NULL DEFAULT 0 CHECK (allow_guests IN (0, 1)),
    retry_key          TEXT NOT NULL DEFAULT '',
    accepted_at        INTEGER,
    expires_at         INTEGER NOT NULL,
    PRIMARY KEY (instance_uid, confirmation_id)
);

CREATE INDEX instance_receipts_name ON instance_receipts(namespace, name);
CREATE INDEX instance_receipts_retry ON instance_receipts(retry_key);

CREATE TABLE catalogue_offers (
    source          TEXT NOT NULL,
    entry           TEXT NOT NULL,
    digest          TEXT NOT NULL DEFAULT '',
    snapshot_name   TEXT NOT NULL DEFAULT '',
    snapshot_uid    TEXT NOT NULL DEFAULT '',
    version         TEXT NOT NULL DEFAULT '',
    offer_revision  INTEGER NOT NULL DEFAULT 0,
    published       INTEGER NOT NULL DEFAULT 0 CHECK (published IN (0, 1)),
    pending_key     TEXT NOT NULL DEFAULT '',
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (source, entry)
);
