-- Keys match repository namespace comparison, including the legacy root (empty).
CREATE TABLE namespace_quotas (
    namespace TEXT PRIMARY KEY NOT NULL,
    limit_bytes INTEGER NOT NULL CHECK (limit_bytes >= 0)
);

-- Pending writes can overlap, even for the same repo/oid. Cleanup by one
-- writer must not release another writer's reservation.
CREATE TABLE lfs_quota_reservations (
    id TEXT NOT NULL,
    repo_id TEXT NOT NULL REFERENCES repos (id) ON DELETE CASCADE,
    oid TEXT NOT NULL,
    size INTEGER NOT NULL CHECK (size >= 0),
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (id, oid)
);

CREATE INDEX lfs_quota_reservations_repo ON lfs_quota_reservations (repo_id);
CREATE INDEX lfs_quota_reservations_expiry ON lfs_quota_reservations (expires_at);

-- Git may move refs and then die before SQLite commits their index. In that
-- window the hold must stay charged until Git's actual refs can
-- be reconciled against the saved snapshot, rather than expiring blindly.
CREATE TABLE git_quota_publications (
    id TEXT PRIMARY KEY NOT NULL,
    repo_id TEXT NOT NULL UNIQUE REFERENCES repos (id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('push', 'commit', 'mirror', 'import')),
    before_refs TEXT NOT NULL
);

-- The view contains no access grants. Existing refs/grants start counting
-- immediately after migration; no backend inventory scan is needed.
CREATE VIEW lfs_quota_entries AS
SELECT f.repo_id, f.oid, o.size, NULL AS expires_at, 1 AS used
FROM repo_lfs_refs f JOIN lfs_objects o ON o.oid = f.oid
UNION ALL
SELECT repo_id, oid, size, expires_at, 0 FROM lfs_upload_grants
UNION ALL
SELECT q.repo_id, q.oid, q.size, CASE WHEN g.id IS NULL THEN q.expires_at ELSE NULL END, 0
FROM lfs_quota_reservations q LEFT JOIN git_quota_publications g ON g.id = q.id;

CREATE INDEX repos_quota_namespace ON repos (COALESCE(lower(namespace), ''));
