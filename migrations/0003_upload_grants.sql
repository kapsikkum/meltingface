-- LFS upload grants: proof that *this* repository uploaded an object.
--
-- The blob store is shared by every repository, so a blob existing is not
-- evidence that the caller may reference it: without this table a write to repo
-- B could claim a private repo A's blob just by knowing its oid. A row here is
-- written only after a signed upload URL (whose MAC binds the repository) was
-- redeemed and the bytes were hash- and size-verified.
--
-- `repo_lfs_refs` remains the durable record once a commit references the blob;
-- grants are short lived and can be pruned by expiry.

CREATE TABLE lfs_upload_grants (
    repo_id    TEXT NOT NULL REFERENCES repos (id) ON DELETE CASCADE,
    oid        TEXT NOT NULL REFERENCES lfs_objects (oid) ON DELETE CASCADE,
    size       INTEGER NOT NULL CHECK (size >= 0),
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (repo_id, oid)
);

CREATE INDEX lfs_upload_grants_expires ON lfs_upload_grants (expires_at);
