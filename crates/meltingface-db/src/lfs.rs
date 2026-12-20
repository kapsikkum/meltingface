//! LFS objects and the repo/blobs reference table.
//!
//! `lfs_objects` is the deduplicated blob inventory (shared across repos and
//! mirrors); `repo_lfs_refs` records which repo references which blob, which
//! drives download authorization and garbage collection.

use sqlx::{QueryBuilder, Sqlite};

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every LFS object query.
pub(crate) const LFS_COLUMNS: &str = "oid, size, created_at, verified_at";

/// A content-addressed LFS object.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct LfsObject {
    /// Lowercase hex sha256.
    pub oid: String,
    /// Exact byte length.
    pub size: i64,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds; set once the bytes have been hash-checked.
    pub verified_at: Option<i64>,
}

/// Unique indexed large-file objects attributed to one repository.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct RepoLfsUsage {
    /// Number of distinct indexed LFS objects referenced by the repository.
    pub object_count: i64,
    /// Sum of indexed sizes for those distinct objects.
    pub total_bytes: i64,
}

const REPO_USAGE: &str = r#"SELECT COUNT(*) AS object_count, COALESCE(SUM(o.size), 0) AS total_bytes
    FROM repo_lfs_refs f JOIN lfs_objects o ON o.oid = f.oid WHERE f.repo_id = ?"#;

impl Db {
    /// Unique indexed LFS bytes and object count attributed to a repository.
    ///
    /// Counts distinct `repo_lfs_refs` rows joined to `lfs_objects`; shared
    /// storage is attributed to every repository that references an object.
    pub async fn repo_lfs_usage(&self, repo_id: &str) -> Result<RepoLfsUsage> {
        let usage = sqlx::query_as::<_, RepoLfsUsage>(REPO_USAGE)
            .bind(repo_id)
            .fetch_one(self.read_pool())
            .await?;
        Ok(usage)
    }

    /// One bounded page of a repository's indexed LFS objects, ordered by oid,
    /// and the repository's totals from the same snapshot.
    pub async fn repo_lfs_inventory(
        &self,
        repo_id: &str,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<LfsObject>, RepoLfsUsage)> {
        let mut tx = self.read_pool().begin().await?;
        let usage = sqlx::query_as::<_, RepoLfsUsage>(REPO_USAGE)
            .bind(repo_id)
            .fetch_one(&mut *tx)
            .await?;
        let objects = sqlx::query_as::<_, LfsObject>(
            r#"SELECT o.oid, o.size, o.created_at, o.verified_at
               FROM lfs_objects o
               JOIN repo_lfs_refs f ON f.oid = o.oid
               WHERE f.repo_id = ?
               ORDER BY o.oid
               LIMIT ? OFFSET ?"#,
        )
        .bind(repo_id)
        .bind(limit.clamp(1, 200))
        .bind(offset.max(0))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((objects, usage))
    }

    /// Record an object, refreshing its size if it already exists.
    ///
    /// An existing row keeps its original `created_at` (the GC grace period
    /// counts from first sight). Use [`Db::insert_lfs_object`] when the caller
    /// needs to know whether the object was new.
    pub async fn upsert_lfs_object(&self, oid: &str, size: i64) -> Result<()> {
        sqlx::query(
            r#"INSERT INTO lfs_objects (oid, size, created_at) VALUES (?, ?, ?)
               ON CONFLICT (oid) DO UPDATE SET size = excluded.size"#,
        )
        .bind(oid)
        .bind(size)
        .bind(now())
        .execute(self.write_pool())
        .await?;
        Ok(())
    }

    /// Insert only, reporting whether the object was new.
    pub async fn insert_lfs_object(&self, oid: &str, size: i64) -> Result<bool> {
        let rows = sqlx::query(
            "INSERT INTO lfs_objects (oid, size, created_at) VALUES (?, ?, ?)
             ON CONFLICT (oid) DO NOTHING",
        )
        .bind(oid)
        .bind(size)
        .bind(now())
        .execute(self.write_pool())
        .await?
        .rows_affected();
        Ok(rows > 0)
    }

    /// Look up an object by oid.
    pub async fn lfs_object(&self, oid: &str) -> Result<Option<LfsObject>> {
        let sql = format!("SELECT {LFS_COLUMNS} FROM lfs_objects WHERE oid = ?");
        let object = sqlx::query_as::<_, LfsObject>(&sql)
            .bind(oid)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(object)
    }

    /// `true` when the object is recorded with exactly this size.
    pub async fn lfs_object_exists(&self, oid: &str, size: Option<i64>) -> Result<bool> {
        let row: Option<(i64,)> = sqlx::query_as("SELECT size FROM lfs_objects WHERE oid = ?")
            .bind(oid)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(match (row, size) {
            (Some((stored,)), Some(expected)) => stored == expected,
            (Some(_), None) => true,
            (None, _) => false,
        })
    }

    /// Mark the bytes as hash-checked; `false` when the oid or size mismatches.
    pub async fn verify_lfs_object(&self, oid: &str, size: i64) -> Result<bool> {
        let rows = sqlx::query("UPDATE lfs_objects SET verified_at = ? WHERE oid = ? AND size = ?")
            .bind(now())
            .bind(oid)
            .bind(size)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows > 0)
    }

    /// Record that `repo_id` references `oid`. Idempotent.
    pub async fn mark_lfs_ref(&self, repo_id: &str, oid: &str) -> Result<()> {
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        let at = now();
        let namespace = crate::quotas::repo_namespace(&mut tx, repo_id).await?;
        let before = crate::quotas::baseline(&mut tx, &namespace, at).await?;
        sqlx::query(
            r#"INSERT INTO repo_lfs_refs (repo_id, oid, first_seen) VALUES (?, ?, ?)
               ON CONFLICT (repo_id, oid) DO NOTHING"#,
        )
        .bind(repo_id)
        .bind(oid)
        .bind(now())
        .execute(&mut *tx)
        .await
        .map_err(|err| DbError::unique_conflict(err, "lfs ref already recorded"))?;
        crate::quotas::check_growth(&mut tx, &namespace, at, before).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Record that `repo_id` uploaded `oid` itself, so a later commit or push
    /// for that repository may reference it.
    ///
    /// The grant is the *only* thing that makes a freshly uploaded blob
    /// claimable: blobs are shared between repositories, so existing bytes are
    /// not proof of ownership (`repo_lfs_refs` covers the durable case).
    pub async fn record_upload_grant(
        &self,
        repo_id: &str,
        oid: &str,
        size: i64,
        expires_at: i64,
    ) -> Result<()> {
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        let at = now();
        let namespace = crate::quotas::repo_namespace(&mut tx, repo_id).await?;
        let before = crate::quotas::baseline(&mut tx, &namespace, at).await?;
        sqlx::query(
            r#"INSERT INTO lfs_upload_grants (repo_id, oid, size, created_at, expires_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT (repo_id, oid)
               DO UPDATE SET size = excluded.size, expires_at = excluded.expires_at"#,
        )
        .bind(repo_id)
        .bind(oid)
        .bind(size)
        .bind(now())
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;
        crate::quotas::check_growth(&mut tx, &namespace, at, before).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Whether `repo_id` holds an unexpired upload grant for `oid`.
    pub async fn upload_granted(&self, repo_id: &str, oid: &str, at: i64) -> Result<bool> {
        let row: Option<(i64,)> = sqlx::query_as(
            "SELECT size FROM lfs_upload_grants
             WHERE repo_id = ? AND oid = ? AND expires_at >= ?",
        )
        .bind(repo_id)
        .bind(oid)
        .bind(at)
        .fetch_optional(self.read_pool())
        .await?;
        Ok(row.is_some())
    }

    /// A durable repository reference or a live upload grant for these exact bytes.
    pub async fn push_lfs_claim(
        &self,
        repo_id: &str,
        oid: &str,
        size: i64,
        at: i64,
    ) -> Result<bool> {
        let claim: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM repo_lfs_refs WHERE repo_id = ? AND oid = ?
             UNION ALL
             SELECT 1 FROM lfs_upload_grants
              WHERE repo_id = ? AND oid = ? AND size = ? AND expires_at >= ?
             LIMIT 1",
        )
        .bind(repo_id)
        .bind(oid)
        .bind(repo_id)
        .bind(oid)
        .bind(size)
        .bind(at)
        .fetch_optional(self.read_pool())
        .await?;
        Ok(claim.is_some())
    }

    /// Delete expired upload grants; returns how many rows were removed.
    pub async fn prune_upload_grants(&self, at: i64) -> Result<u64> {
        let rows = sqlx::query("DELETE FROM lfs_upload_grants WHERE expires_at < ?")
            .bind(at)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows)
    }

    /// Objects referenced by a repo (`list refs for repo`), ordered by oid.
    pub async fn list_repo_lfs_objects(&self, repo_id: &str) -> Result<Vec<LfsObject>> {
        let objects = sqlx::query_as::<_, LfsObject>(
            r#"SELECT o.oid, o.size, o.created_at, o.verified_at
               FROM lfs_objects o
               JOIN repo_lfs_refs f ON f.oid = o.oid
               WHERE f.repo_id = ?
               ORDER BY o.oid"#,
        )
        .bind(repo_id)
        .fetch_all(self.read_pool())
        .await?;
        Ok(objects)
    }

    /// Oids referenced by a repo.
    pub async fn list_repo_lfs_oids(&self, repo_id: &str) -> Result<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT oid FROM repo_lfs_refs WHERE repo_id = ? ORDER BY oid")
                .bind(repo_id)
                .fetch_all(self.read_pool())
                .await?;
        Ok(rows.into_iter().map(|(oid,)| oid).collect())
    }

    /// Does `repo_id` reference `oid`? One indexed lookup, for single-object downloads.
    pub async fn repo_references_lfs_oid(&self, repo_id: &str, oid: &str) -> Result<bool> {
        let row: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM repo_lfs_refs WHERE repo_id = ? AND oid = ?")
                .bind(repo_id)
                .bind(oid)
                .fetch_optional(self.read_pool())
                .await?;
        Ok(row.is_some())
    }

    /// Filter a bounded list of distinct OIDs to those with a durable reference
    /// or an unexpired upload grant in this repo. Like the single-object read
    /// claim check, this says nothing about the bytes in the blob store.
    pub async fn repo_lfs_claims(&self, repo_id: &str, oids: &[&str]) -> Result<Vec<String>> {
        if oids.is_empty() {
            return Ok(Vec::new());
        }

        let mut query = QueryBuilder::<Sqlite>::new("WITH requested(oid) AS (");
        query.push_values(oids, |mut row, oid| {
            row.push_bind(*oid);
        });
        query
            .push(
                ") SELECT oid FROM requested r WHERE EXISTS (
                    SELECT 1 FROM repo_lfs_refs f WHERE f.repo_id = ",
            )
            .push_bind(repo_id)
            .push(
                " AND f.oid = r.oid) OR EXISTS (
                    SELECT 1 FROM lfs_upload_grants g WHERE g.repo_id = ",
            )
            .push_bind(repo_id)
            .push(" AND g.oid = r.oid AND g.expires_at >= ")
            .push_bind(now())
            .push(")");
        Ok(query
            .build_query_scalar()
            .fetch_all(self.read_pool())
            .await?)
    }

    /// Repos that reference an oid (download authorization).
    pub async fn repo_ids_referencing_oid(&self, oid: &str) -> Result<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT repo_id FROM repo_lfs_refs WHERE oid = ? ORDER BY repo_id")
                .bind(oid)
                .fetch_all(self.read_pool())
                .await?;
        Ok(rows.into_iter().map(|(repo_id,)| repo_id).collect())
    }

    /// Every oid still referenced by at least one repo (GC mark phase).
    pub async fn all_referenced_oids(&self) -> Result<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT DISTINCT oid FROM repo_lfs_refs ORDER BY oid")
                .fetch_all(self.read_pool())
                .await?;
        Ok(rows.into_iter().map(|(oid,)| oid).collect())
    }

    /// Every LFS object row, ordered by oid. Read-only inventory for fsck/GC.
    pub async fn list_lfs_objects(&self) -> Result<Vec<LfsObject>> {
        let sql = format!("SELECT {LFS_COLUMNS} FROM lfs_objects ORDER BY oid");
        let objects = sqlx::query_as::<_, LfsObject>(&sql)
            .fetch_all(self.read_pool())
            .await?;
        Ok(objects)
    }

    /// Every `(repo_id, oid)` edge, ordered. Read-only inventory for fsck/GC.
    pub async fn all_lfs_refs(&self) -> Result<Vec<(String, String)>> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT repo_id, oid FROM repo_lfs_refs ORDER BY repo_id, oid")
                .fetch_all(self.read_pool())
                .await?;
        Ok(rows)
    }

    /// Oids with an upload grant that has not expired at `at`.
    ///
    /// GC must treat these as reachable even before a commit mentions them: the
    /// grant is what lets the uploading repository claim shared bytes.
    pub async fn unexpired_upload_grant_oids(&self, at: i64) -> Result<Vec<String>> {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT DISTINCT oid FROM lfs_upload_grants WHERE expires_at >= ? ORDER BY oid",
        )
        .bind(at)
        .fetch_all(self.read_pool())
        .await?;
        Ok(rows.into_iter().map(|(oid,)| oid).collect())
    }

    /// Active ingest and indeterminate publication holds, for GC protection.
    /// This is not an authorization or claim query.
    pub async fn quota_reserved_oids(&self, at: i64) -> Result<Vec<String>> {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT DISTINCT oid FROM lfs_quota_reservations WHERE expires_at >= ? ORDER BY oid",
        )
        .bind(at)
        .fetch_all(self.read_pool())
        .await?;
        Ok(rows.into_iter().map(|(oid,)| oid).collect())
    }

    /// Delete object rows that nothing references and that are older than
    /// `grace_secs`. Returns the removed oids so the caller can delete files.
    pub async fn prune_lfs_objects(&self, grace_secs: i64) -> Result<Vec<String>> {
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"DELETE FROM lfs_objects
               WHERE created_at < ?
                 AND oid NOT IN (SELECT oid FROM repo_lfs_refs)
                 AND oid NOT IN (SELECT oid FROM lfs_upload_grants WHERE expires_at >= ?)
                 AND oid NOT IN (SELECT oid FROM lfs_quota_reservations WHERE expires_at >= ?)
               RETURNING oid"#,
        )
        .bind(now() - grace_secs.max(0))
        .bind(now())
        .bind(now())
        .fetch_all(self.write_pool())
        .await?;
        Ok(rows.into_iter().map(|(oid,)| oid).collect())
    }
}
