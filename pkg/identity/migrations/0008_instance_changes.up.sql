-- Instance change records (C-123): one row per accepted lifecycle change and
-- one per confirmable result. The instance identity is a column of its own so a
-- same-name reinstall never inherits the history of the instance it replaced,
-- and the owner and visibility facts are copied in so the history stays
-- readable after the application object is gone. Timestamps are Unix
-- milliseconds, like every other table here.

CREATE TABLE instance_changes (
    id              TEXT PRIMARY KEY,
    dedupe_key      TEXT NOT NULL UNIQUE,
    instance_uid    TEXT NOT NULL,
    namespace       TEXT NOT NULL,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('install', 'upgrade', 'autoRollback', 'userRollback', 'uninstall')),
    state           TEXT NOT NULL CHECK (state IN ('accepted', 'ready', 'failed')),
    owner           TEXT NOT NULL DEFAULT '',
    members         TEXT NOT NULL DEFAULT '[]',
    allow_guests    INTEGER NOT NULL DEFAULT 0 CHECK (allow_guests IN (0, 1)),
    from_version    TEXT NOT NULL DEFAULT '',
    to_version      TEXT NOT NULL DEFAULT '',
    reason          TEXT NOT NULL DEFAULT '',
    actor           TEXT NOT NULL DEFAULT '',
    occurred_at     INTEGER NOT NULL
);

CREATE INDEX instance_changes_instance ON instance_changes(instance_uid);
CREATE INDEX instance_changes_name ON instance_changes(namespace, name);
