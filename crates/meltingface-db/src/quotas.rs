//! Logical LFS accounting. SQLite is the serialization point even when the
//! admin CLI and the serving process have separate connection pools.

use std::collections::BTreeMap;

use sqlx::{Sqlite, SqliteConnection, Transaction};

use crate::{now, Db, DbError, Result};

/// One content object and its exact (or, until verified, expected) size.
pub type QuotaObject = (String, i64);

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct QuotaUsage {
    pub limit_bytes: Option<i64>,
    pub used_bytes: i64,
    pub reserved_bytes: i64,
}

#[derive(sqlx::FromRow)]
pub struct QuotaPublication {
    pub id: String,
    pub repo_id: String,
    pub kind: String,
    pub before_refs: String,
}

#[derive(Clone, Copy)]
pub enum ReservationFinish {
    /// The backend verified the content; make it claimable by this repo.
    UploadGrant { expires_at: i64 },
    /// The repository has published the object.
    Reference,
}

const USAGE: &str = "WITH per_oid AS (
    SELECT e.oid, MAX(e.size) AS total, MAX(CASE WHEN e.used = 1 THEN e.size ELSE 0 END) AS used
    FROM repos r JOIN lfs_quota_entries e ON e.repo_id = r.id
    WHERE COALESCE(lower(r.namespace), '') = ?1 AND (e.expires_at IS NULL OR e.expires_at >= ?2)
    GROUP BY e.oid
) SELECT (SELECT limit_bytes FROM namespace_quotas WHERE namespace = ?1) AS limit_bytes,
    COALESCE(SUM(used), 0) AS used_bytes, COALESCE(SUM(total - used), 0) AS reserved_bytes
  FROM per_oid";

pub(crate) async fn limit(conn: &mut SqliteConnection, namespace: &str) -> Result<Option<i64>> {
    Ok(
        sqlx::query_scalar("SELECT limit_bytes FROM namespace_quotas WHERE namespace = ?")
            .bind(namespace)
            .fetch_optional(conn)
            .await?,
    )
}

async fn total(conn: &mut SqliteConnection, namespace: &str, at: i64) -> Result<i128> {
    let usage: QuotaUsage = sqlx::query_as(USAGE)
        .bind(namespace)
        .bind(at)
        .fetch_one(conn)
        .await?;
    Ok(i128::from(usage.used_bytes) + i128::from(usage.reserved_bytes))
}

pub(crate) async fn check_growth(
    conn: &mut SqliteConnection,
    namespace: &str,
    at: i64,
    before: Option<(i64, i128)>,
) -> Result<()> {
    if let Some((limit, before)) = before {
        let after = total(conn, namespace, at).await?;
        if after > before && after > i128::from(limit) {
            return Err(DbError::QuotaExceeded);
        }
    }
    Ok(())
}

pub(crate) async fn baseline(
    conn: &mut SqliteConnection,
    namespace: &str,
    at: i64,
) -> Result<Option<(i64, i128)>> {
    match limit(conn, namespace).await? {
        Some(limit) => Ok(Some((limit, total(conn, namespace, at).await?))),
        None => Ok(None),
    }
}

pub(crate) async fn repo_namespace(conn: &mut SqliteConnection, repo: &str) -> Result<String> {
    sqlx::query_scalar("SELECT COALESCE(lower(namespace), '') FROM repos WHERE id = ?")
        .bind(repo)
        .fetch_optional(conn)
        .await?
        .ok_or(DbError::NotFound)
}

fn dedup(objects: &[QuotaObject]) -> Result<BTreeMap<&str, i64>> {
    let mut unique = BTreeMap::new();
    for (oid, size) in objects {
        if *size < 0
            || unique
                .insert(oid.as_str(), *size)
                .is_some_and(|old| old != *size)
        {
            return Err(DbError::Invalid("conflicting LFS object sizes".into()));
        }
    }
    Ok(unique)
}

impl Db {
    pub async fn quota_usage(&self, namespace: Option<&str>) -> Result<QuotaUsage> {
        Ok(sqlx::query_as(USAGE)
            .bind(namespace.unwrap_or_default().to_ascii_lowercase())
            .bind(now())
            .fetch_one(self.read_pool())
            .await?)
    }

    pub async fn set_quota_limit(&self, namespace: Option<&str>, bytes: Option<i64>) -> Result<()> {
        let key = namespace.unwrap_or_default().to_ascii_lowercase();
        match bytes {
            Some(bytes) => {
                sqlx::query(
                    "INSERT INTO namespace_quotas (namespace, limit_bytes) VALUES (?, ?)
                    ON CONFLICT (namespace) DO UPDATE SET limit_bytes = excluded.limit_bytes",
                )
                .bind(key)
                .bind(bytes)
                .execute(self.write_pool())
                .await?;
            }
            None => {
                sqlx::query("DELETE FROM namespace_quotas WHERE namespace = ?")
                    .bind(key)
                    .execute(self.write_pool())
                    .await?;
            }
        }
        Ok(())
    }

    /// Require repository-scoped claims when reserving for publication, not
    /// when reserving to ingest and verify new bytes.
    pub async fn reserve_lfs(
        &self,
        id: &str,
        repo: &str,
        objects: &[QuotaObject],
        expires_at: i64,
        require_claim: bool,
    ) -> Result<()> {
        self.reserve_lfs_inner(id, repo, objects, expires_at, require_claim, None)
            .await
    }

    pub async fn reserve_git_publication(
        &self,
        id: &str,
        repo: &str,
        objects: &[QuotaObject],
        before: &BTreeMap<String, String>,
    ) -> Result<()> {
        let before = serde_json::to_string(before)?;
        self.reserve_lfs_inner(id, repo, objects, i64::MAX, true, Some(before))
            .await
    }

    async fn reserve_lfs_inner(
        &self,
        id: &str,
        repo: &str,
        objects: &[QuotaObject],
        expires_at: i64,
        require_claim: bool,
        git_baseline: Option<String>,
    ) -> Result<()> {
        if objects.is_empty() {
            return Ok(());
        }
        let unique = dedup(objects)?;
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        let at = now();
        if expires_at < at {
            return Err(DbError::Invalid("LFS reservation expired".into()));
        }
        let namespace = repo_namespace(&mut tx, repo).await?;
        let before = baseline(&mut tx, &namespace, at).await?;
        sqlx::query("DELETE FROM lfs_quota_reservations WHERE expires_at < ?")
            .bind(at)
            .execute(&mut *tx)
            .await?;
        if let Some(before) = git_baseline {
            sqlx::query("INSERT INTO git_quota_publications (id, repo_id, kind, before_refs) VALUES (?, ?, 'push', ?)")
                .bind(id).bind(repo).bind(before).execute(&mut *tx).await?;
        }
        for (oid, size) in unique {
            if require_claim {
                let claim: Option<i64> = sqlx::query_scalar(
                    "SELECT 1 FROM repo_lfs_refs f JOIN lfs_objects o ON o.oid = f.oid
                        WHERE f.repo_id = ?1 AND f.oid = ?2 AND o.size = ?3
                     UNION ALL SELECT 1 FROM lfs_upload_grants
                        WHERE repo_id = ?1 AND oid = ?2 AND size = ?3 AND expires_at >= ?4 LIMIT 1",
                )
                .bind(repo)
                .bind(oid)
                .bind(size)
                .bind(at)
                .fetch_optional(&mut *tx)
                .await?;
                if claim.is_none() {
                    return Err(DbError::Invalid(format!(
                        "no live repository LFS claim for {oid}"
                    )));
                }
            }
            sqlx::query(
                "INSERT INTO lfs_quota_reservations (id, repo_id, oid, size, expires_at)
                         VALUES (?, ?, ?, ?, ?)",
            )
            .bind(id)
            .bind(repo)
            .bind(oid)
            .bind(size)
            .bind(expires_at)
            .execute(&mut *tx)
            .await?;
        }
        check_growth(&mut tx, &namespace, at, before).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn git_publications(&self, repo: Option<&str>) -> Result<Vec<QuotaPublication>> {
        Ok(sqlx::query_as(
            "SELECT id, repo_id, kind, before_refs FROM git_quota_publications
                           WHERE ?1 IS NULL OR repo_id = ?1",
        )
        .bind(repo)
        .fetch_all(self.read_pool())
        .await?)
    }

    pub async fn publication_objects(&self, id: &str) -> Result<Vec<QuotaObject>> {
        Ok(
            sqlx::query_as("SELECT oid, size FROM lfs_quota_reservations WHERE id = ?")
                .bind(id)
                .fetch_all(self.read_pool())
                .await?,
        )
    }

    /// Make a verified reservation durable immediately before touching refs.
    pub async fn begin_quota_publication(
        &self,
        id: &str,
        repo: &str,
        kind: &str,
        before: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        let rows = sqlx::query(
            "UPDATE lfs_quota_reservations SET expires_at = ?
            WHERE id = ? AND repo_id = ? AND expires_at >= ?",
        )
        .bind(i64::MAX)
        .bind(id)
        .bind(repo)
        .bind(now())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if rows == 0 {
            return Err(DbError::Invalid(
                "LFS reservation expired; retry the write".into(),
            ));
        }
        sqlx::query("INSERT INTO git_quota_publications (id, repo_id, kind, before_refs) VALUES (?, ?, ?, ?)")
            .bind(id).bind(repo).bind(kind).bind(serde_json::to_string(before)?).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Convert precisely the verified/published subset. The reservation need
    /// not contain an object row until then, and cannot grant access by itself.
    pub async fn finish_lfs_reservation(
        &self,
        id: &str,
        repo: &str,
        objects: &[QuotaObject],
        finish: ReservationFinish,
    ) -> Result<()> {
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        finish_reserved(&mut tx, id, repo, objects, finish).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn release_lfs_reservation(&self, id: &str) -> Result<()> {
        sqlx::query(
            "DELETE FROM lfs_quota_reservations WHERE id = ?
            AND NOT EXISTS (SELECT 1 FROM git_quota_publications WHERE id = ?1)",
        )
        .bind(id)
        .execute(self.write_pool())
        .await?;
        Ok(())
    }

    /// Fold grants into refs in the same transaction as the caller's short
    /// publication step. Keep a failed publication from leaving usable claims.
    pub async fn stage_lfs_publication(
        &self,
        id: &str,
        repo: &str,
        objects: &[QuotaObject],
    ) -> Result<Transaction<'static, Sqlite>> {
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        finish_reserved(&mut tx, id, repo, objects, ReservationFinish::Reference).await?;
        Ok(tx)
    }
}

async fn finish_reserved(
    tx: &mut Transaction<'_, Sqlite>,
    id: &str,
    repo: &str,
    objects: &[QuotaObject],
    finish: ReservationFinish,
) -> Result<()> {
    let at = now();
    for (oid, size) in dedup(objects)? {
        let reserved: Option<i64> = sqlx::query_scalar(
            "SELECT size FROM lfs_quota_reservations
            WHERE id = ? AND repo_id = ? AND oid = ? AND expires_at >= ?",
        )
        .bind(id)
        .bind(repo)
        .bind(oid)
        .bind(at)
        .fetch_optional(&mut **tx)
        .await?;
        if reserved != Some(size) {
            return Err(DbError::Invalid(
                "LFS reservation expired or does not match; retry the write".into(),
            ));
        }
        let stored: i64 = sqlx::query_scalar(
            "INSERT INTO lfs_objects (oid, size, created_at, verified_at)
            VALUES (?1, ?2, ?3, ?3) ON CONFLICT (oid) DO UPDATE SET verified_at = ?3
            RETURNING size",
        )
        .bind(oid)
        .bind(size)
        .bind(at)
        .fetch_one(&mut **tx)
        .await?;
        if stored != size {
            return Err(DbError::Invalid("verified LFS size mismatch".into()));
        }
        match finish {
            ReservationFinish::UploadGrant { expires_at } => {
                sqlx::query("INSERT INTO lfs_upload_grants (repo_id, oid, size, created_at, expires_at)
                    VALUES (?, ?, ?, ?, ?) ON CONFLICT (repo_id, oid)
                    DO UPDATE SET expires_at = MAX(expires_at, excluded.expires_at), size = excluded.size")
                    .bind(repo).bind(oid).bind(size).bind(at).bind(expires_at).execute(&mut **tx).await?;
            }
            ReservationFinish::Reference => {
                sqlx::query(
                    "INSERT INTO repo_lfs_refs (repo_id, oid, first_seen) VALUES (?, ?, ?)
                    ON CONFLICT (repo_id, oid) DO NOTHING",
                )
                .bind(repo)
                .bind(oid)
                .bind(at)
                .execute(&mut **tx)
                .await?;
                sqlx::query("DELETE FROM lfs_upload_grants WHERE repo_id = ? AND oid = ?")
                    .bind(repo)
                    .bind(oid)
                    .execute(&mut **tx)
                    .await?;
            }
        }
    }
    sqlx::query("DELETE FROM lfs_quota_reservations WHERE id = ? AND repo_id = ?")
        .bind(id)
        .bind(repo)
        .execute(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM git_quota_publications WHERE id = ? AND repo_id = ?")
        .bind(id)
        .bind(repo)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
