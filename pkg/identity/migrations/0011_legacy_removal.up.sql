-- KOSD-C-128 / KOSD-C-138: the persistent write fence, the short-lived
-- selection/handle credentials, the acceptance reservation and the accepted
-- legacy single-object removal records. Retention follows the control-plane
-- database, not the five-minute credential lifetime.

CREATE TABLE legacy_removal_fences (
    installation_uid     TEXT NOT NULL,
    namespace            TEXT NOT NULL,
    epoch                INTEGER NOT NULL DEFAULT 0,
    state                TEXT NOT NULL DEFAULT 'closed_draining'
                           CHECK (state IN ('open', 'closed_draining', 'closed_drained')),
    previous_opened_epoch INTEGER,
    updated_at           INTEGER NOT NULL,
    PRIMARY KEY (installation_uid, namespace)
);

CREATE TABLE legacy_removal_credentials (
    id                     TEXT PRIMARY KEY,
    secret_hash            TEXT NOT NULL UNIQUE,
    kind                   TEXT NOT NULL CHECK (kind IN ('token', 'handle')),
    session_hash           TEXT NOT NULL,
    username               TEXT NOT NULL,
    account_id             TEXT NOT NULL,
    installation_uid       TEXT NOT NULL,
    declaration            TEXT NOT NULL,
    operation              TEXT NOT NULL,
    namespace              TEXT NOT NULL,
    resource               TEXT NOT NULL,
    name                   TEXT NOT NULL,
    target_uid             TEXT NOT NULL,
    target_resource_version TEXT NOT NULL,
    application_group      TEXT NOT NULL DEFAULT '',
    application_kind       TEXT NOT NULL DEFAULT '',
    application_namespace  TEXT NOT NULL DEFAULT '',
    application_name       TEXT NOT NULL DEFAULT '',
    application_uid        TEXT NOT NULL DEFAULT '',
    application_version    TEXT NOT NULL DEFAULT '',
    issued_at              INTEGER NOT NULL,
    expires_at             INTEGER NOT NULL,
    consumed_at            INTEGER,
    consumed_by            TEXT NOT NULL DEFAULT '',
    revoked_at             INTEGER,
    revoked_epoch          INTEGER
);

CREATE INDEX legacy_removal_credentials_binding
    ON legacy_removal_credentials(installation_uid, namespace, kind);

CREATE TABLE legacy_removal_reservations (
    session_hash       TEXT NOT NULL,
    request_id         TEXT NOT NULL,
    handle_id          TEXT NOT NULL UNIQUE,
    handle_hash        TEXT NOT NULL,
    placeholder_name   TEXT NOT NULL DEFAULT '',
    placeholder_uid    TEXT NOT NULL DEFAULT '',
    placeholder_resource_version TEXT NOT NULL DEFAULT '',
    fence_epoch        INTEGER NOT NULL DEFAULT 0,
    state              TEXT NOT NULL DEFAULT 'reserved'
                        CHECK (state IN ('reserved', 'creating', 'created', 'accepting', 'accepted', 'released')),
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    PRIMARY KEY (session_hash, request_id)
);

CREATE INDEX legacy_removal_reservations_handle ON legacy_removal_reservations(handle_id);

CREATE TABLE legacy_removal_requests (
    session_hash             TEXT NOT NULL,
    username                 TEXT NOT NULL DEFAULT '',
    account_id               TEXT NOT NULL DEFAULT '',
    request_id               TEXT NOT NULL,
    handle_id                TEXT NOT NULL,
    request_binding          TEXT NOT NULL,
    installation_uid         TEXT NOT NULL,
    declaration              TEXT NOT NULL,
    operation                TEXT NOT NULL,
    namespace                TEXT NOT NULL,
    resource                 TEXT NOT NULL,
    name                     TEXT NOT NULL,
    target_uid               TEXT NOT NULL,
    target_resource_version  TEXT NOT NULL,
    application_group        TEXT NOT NULL DEFAULT '',
    application_kind         TEXT NOT NULL DEFAULT '',
    application_namespace    TEXT NOT NULL DEFAULT '',
    application_name         TEXT NOT NULL DEFAULT '',
    application_uid          TEXT NOT NULL DEFAULT '',
    application_version      TEXT NOT NULL DEFAULT '',
    placeholder_name         TEXT NOT NULL,
    placeholder_uid          TEXT NOT NULL,
    placeholder_resource_version TEXT NOT NULL DEFAULT '',
    placeholder_annotations  TEXT NOT NULL DEFAULT '{}',
    accepted_at              INTEGER NOT NULL,
    dispatch_evidence        TEXT NOT NULL DEFAULT '',
    terminal_state           TEXT NOT NULL DEFAULT '',
    terminal_code            TEXT NOT NULL DEFAULT '',
    terminal_evidence        TEXT NOT NULL DEFAULT '',
    terminal_observed_at     INTEGER,
    success_reclaimed_at     INTEGER,
    PRIMARY KEY (session_hash, request_id)
);

CREATE INDEX legacy_removal_requests_handle ON legacy_removal_requests(handle_id);
