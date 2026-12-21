-- KOSD-C-136 / KOSD-C-139: immutable per-account identity, the original
-- console session cookie binding, and the structured ownership evidence the
-- audit stream records for a formal DesktopEntry.

ALTER TABLE users ADD COLUMN account_id TEXT NOT NULL DEFAULT '';

ALTER TABLE sessions ADD COLUMN cookie_hash TEXT;
CREATE UNIQUE INDEX sessions_cookie_hash ON sessions(cookie_hash);

ALTER TABLE audit ADD COLUMN executor TEXT NOT NULL DEFAULT '';
ALTER TABLE audit ADD COLUMN actor_account_id TEXT NOT NULL DEFAULT '';
ALTER TABLE audit ADD COLUMN object_uid TEXT NOT NULL DEFAULT '';
ALTER TABLE audit ADD COLUMN object_group TEXT NOT NULL DEFAULT '';
ALTER TABLE audit ADD COLUMN object_resource TEXT NOT NULL DEFAULT '';
ALTER TABLE audit ADD COLUMN object_namespace TEXT NOT NULL DEFAULT '';
ALTER TABLE audit ADD COLUMN object_name TEXT NOT NULL DEFAULT '';

CREATE INDEX audit_object_uid ON audit(object_uid, verb, result);
