-- Initial schema for meltingface.
--
-- Conventions:
--   * Timestamps are INTEGER unix seconds (UTC).
--   * Booleans are INTEGER 0/1.
--   * JSON payloads are stored as TEXT; the shape is owned by Rust.
--   * Repo ids are UUID strings so renames/moves are a single UPDATE.
--   * Legacy single-segment repo ids (`gpt2`) have `namespace IS NULL`.
--
-- Foreign keys are enabled per connection by `Db::connect` (`PRAGMA
-- foreign_keys = ON`); they cannot be toggled inside the migration transaction.

-- ---------------------------------------------------------------- users / orgs

CREATE TABLE users (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    username      TEXT    NOT NULL COLLATE NOCASE UNIQUE,
    email         TEXT    COLLATE NOCASE,
    password_hash TEXT,
    is_admin      INTEGER NOT NULL DEFAULT 0 CHECK (is_admin IN (0, 1)),
    disabled      INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0, 1)),
    created_at    INTEGER NOT NULL
);

CREATE UNIQUE INDEX users_email_unique ON users (email) WHERE email IS NOT NULL;

CREATE TABLE orgs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT    NOT NULL COLLATE NOCASE UNIQUE,
    created_at INTEGER NOT NULL
);

CREATE TABLE org_members (
    org_id  INTEGER NOT NULL REFERENCES orgs (id) ON DELETE CASCADE,
    user_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    role    TEXT    NOT NULL CHECK (role IN ('read', 'write', 'admin')),
    PRIMARY KEY (org_id, user_id)
);

CREATE INDEX org_members_user ON org_members (user_id);

-- One namespace table for users and orgs, so a username can never collide with
-- an organization name. Reserved names are enforced in code.
CREATE TABLE namespaces (
    name       TEXT    NOT NULL COLLATE NOCASE PRIMARY KEY,
    kind       TEXT    NOT NULL CHECK (kind IN ('user', 'org')),
    owner_id   INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE UNIQUE INDEX namespaces_owner ON namespaces (kind, owner_id);

-- -------------------------------------------------------------------- tokens

CREATE TABLE tokens (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id      INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    name         TEXT    NOT NULL,
    token_hash   TEXT    NOT NULL UNIQUE,
    scope        TEXT    NOT NULL DEFAULT 'read' CHECK (scope IN ('read', 'write')),
    created_at   INTEGER NOT NULL,
    last_used_at INTEGER,
    expires_at   INTEGER
);

CREATE INDEX tokens_user ON tokens (user_id);

-- --------------------------------------------------------------------- repos

CREATE TABLE repos (
    id             TEXT    PRIMARY KEY,
    "type"         TEXT    NOT NULL CHECK ("type" IN ('model', 'dataset')),
    -- NULL for legacy single-segment ids (e.g. `gpt2`).
    namespace      TEXT    COLLATE NOCASE,
    name           TEXT    NOT NULL COLLATE NOCASE,
    private        INTEGER NOT NULL DEFAULT 0 CHECK (private IN (0, 1)),
    gated          INTEGER NOT NULL DEFAULT 0 CHECK (gated IN (0, 1)),
    disabled       INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0, 1)),
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL,
    default_branch TEXT    NOT NULL DEFAULT 'main',
    mirror_id      INTEGER,
    -- Raw JSON object from the README frontmatter.
    card_data      TEXT,
    -- JSON array of tag strings.
    tags           TEXT    NOT NULL DEFAULT '[]',
    pipeline_tag   TEXT,
    library_name   TEXT,
    downloads      INTEGER NOT NULL DEFAULT 0,
    likes          INTEGER NOT NULL DEFAULT 0
);

-- Case-insensitive uniqueness over `(type, namespace, name)`, with the legacy
-- NULL namespace folded onto the empty string so `gpt2` can only exist once per
-- repo type. `lower()` is spelled out because expression indexes do not inherit
-- the column collation.
CREATE UNIQUE INDEX repos_name_unique
    ON repos ("type", IFNULL(lower(namespace), ''), lower(name));

CREATE INDEX repos_namespace ON repos (namespace);
CREATE INDEX repos_type_updated ON repos ("type", updated_at);
CREATE INDEX repos_mirror ON repos (mirror_id);

CREATE TABLE repo_collaborators (
    repo_id TEXT    NOT NULL REFERENCES repos (id) ON DELETE CASCADE,
    user_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    role    TEXT    NOT NULL CHECK (role IN ('read', 'write', 'admin')),
    PRIMARY KEY (repo_id, user_id)
);

CREATE INDEX repo_collaborators_user ON repo_collaborators (user_id);

-- ---------------------------------------------------------------- LFS objects

CREATE TABLE lfs_objects (
    oid         TEXT    PRIMARY KEY,
    size        INTEGER NOT NULL CHECK (size >= 0),
    created_at  INTEGER NOT NULL,
    verified_at INTEGER
);

CREATE TABLE repo_lfs_refs (
    repo_id    TEXT NOT NULL REFERENCES repos (id) ON DELETE CASCADE,
    oid        TEXT NOT NULL REFERENCES lfs_objects (oid) ON DELETE CASCADE,
    first_seen INTEGER NOT NULL,
    PRIMARY KEY (repo_id, oid)
);

CREATE INDEX repo_lfs_refs_oid ON repo_lfs_refs (oid);

-- ------------------------------------------------------------------- mirrors

CREATE TABLE mirrors (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_id           TEXT    NOT NULL UNIQUE REFERENCES repos (id) ON DELETE CASCADE,
    upstream_endpoint TEXT    NOT NULL,
    upstream_repo     TEXT    NOT NULL,
    upstream_type     TEXT    NOT NULL CHECK (upstream_type IN ('model', 'dataset')),
    include_globs     TEXT    NOT NULL DEFAULT '[]',
    exclude_globs     TEXT    NOT NULL DEFAULT '[]',
    revisions         TEXT    NOT NULL DEFAULT '[]',
    -- Name of the encrypted upstream credential; never the secret itself.
    token_ref         TEXT,
    schedule          TEXT,
    last_sync_at      INTEGER,
    last_upstream_sha TEXT,
    state             TEXT    NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'syncing', 'ready', 'error', 'paused')),
    created_at        INTEGER NOT NULL
);

-- ---------------------------------------------------------------------- jobs

CREATE TABLE jobs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    kind         TEXT    NOT NULL,
    payload      TEXT    NOT NULL DEFAULT '{}',
    state        TEXT    NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued', 'running', 'done', 'failed')),
    attempts     INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    progress     TEXT,
    error        TEXT,
    created_at   INTEGER NOT NULL,
    started_at   INTEGER,
    finished_at  INTEGER,
    -- Wall-clock seconds; an expired lease on a running job makes it claimable.
    lease_until  INTEGER,
    -- Earliest unix second at which the job may start (backoff).
    run_after    INTEGER NOT NULL DEFAULT 0,
    mirror_id    INTEGER
);

CREATE INDEX jobs_claimable ON jobs (state, run_after);
CREATE INDEX jobs_kind_state ON jobs (kind, state);
CREATE INDEX jobs_mirror ON jobs (mirror_id);

-- ---------------------------------------------------------------- audit trail

CREATE TABLE audit_log (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    actor   TEXT,
    action  TEXT NOT NULL,
    target  TEXT,
    at      INTEGER NOT NULL,
    details TEXT
);

CREATE INDEX audit_log_at ON audit_log (at);
CREATE INDEX audit_log_target ON audit_log (target);

-- -------------------------------------------------------------------- search

-- Full text index over the repo's full id (`ns/name`), tags and card text.
--
-- Plain (not external-content) FTS5 table, keyed by `repo_id` rather than
-- `repos.rowid`: `repos` has a TEXT primary key, so its implicit rowid may be
-- renumbered by VACUUM. Triggers keep the index in sync; because the table
-- stores its own copy of the text, deleting a row needs no 'delete' command
-- with the old values.
CREATE VIRTUAL TABLE repos_fts USING fts5 (
    repo_id UNINDEXED,
    full_id,
    tags,
    card,
    tokenize = 'unicode61 remove_diacritics 2'
);

INSERT INTO repos_fts (repo_id, full_id, tags, card)
SELECT r.id,
       IFNULL(r.namespace || '/', '') || r.name,
       replace(r.tags, '"', ' '),
       IFNULL(r.card_data, '')
FROM repos r;

CREATE TRIGGER repos_fts_after_insert AFTER INSERT ON repos
BEGIN
    INSERT INTO repos_fts (repo_id, full_id, tags, card)
    VALUES (
        new.id,
        IFNULL(new.namespace || '/', '') || new.name,
        replace(new.tags, '"', ' '),
        IFNULL(new.card_data, '')
    );
END;

CREATE TRIGGER repos_fts_after_delete AFTER DELETE ON repos
BEGIN
    DELETE FROM repos_fts WHERE repo_id = old.id;
END;

-- Only the indexed inputs: counters and `updated_at` change constantly.
CREATE TRIGGER repos_fts_after_update
AFTER UPDATE OF namespace, name, tags, card_data ON repos
BEGIN
    DELETE FROM repos_fts WHERE repo_id = old.id;
    INSERT INTO repos_fts (repo_id, full_id, tags, card)
    VALUES (
        new.id,
        IFNULL(new.namespace || '/', '') || new.name,
        replace(new.tags, '"', ' '),
        IFNULL(new.card_data, '')
    );
END;
