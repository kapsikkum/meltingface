//! Namespaces: the single table that maps `user`/`org` names onto owners.
//!
//! Reserved names (route collisions such as `api` or `settings`) are *not*
//! enforced here; that rule lives in `meltingface-auth::is_reserved` so the
//! database stays a dumb store.

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every namespace query.
pub(crate) const NAMESPACE_COLUMNS: &str = "name, kind, owner_id, created_at";

/// What kind of owner a namespace belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NamespaceKind {
    /// Personal namespace, owned by a user.
    User,
    /// Organization namespace.
    Org,
}

impl NamespaceKind {
    /// Database spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Org => "org",
        }
    }

    /// Parse the database spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "user" => Some(Self::User),
            "org" => Some(Self::Org),
            _ => None,
        }
    }
}

/// A resolved namespace.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Namespace {
    /// Unique name, case-insensitively.
    pub name: String,
    /// `user` or `org`.
    pub kind: String,
    /// `users.id` or `orgs.id`, depending on [`Namespace::kind`].
    pub owner_id: i64,
    /// Unix seconds.
    pub created_at: i64,
}

impl Namespace {
    /// Parsed kind; `None` only if the row was written by something else.
    pub fn kind(&self) -> Option<NamespaceKind> {
        NamespaceKind::parse(&self.kind)
    }

    /// `true` for a personal namespace.
    pub fn is_user(&self) -> bool {
        self.kind == NamespaceKind::User.as_str()
    }

    /// `true` for an organization namespace.
    pub fn is_org(&self) -> bool {
        self.kind == NamespaceKind::Org.as_str()
    }
}

impl Db {
    /// Resolve a namespace name (case-insensitive) to its owner.
    pub async fn resolve_namespace(&self, name: &str) -> Result<Option<Namespace>> {
        let sql = format!("SELECT {NAMESPACE_COLUMNS} FROM namespaces WHERE name = ?");
        let ns = sqlx::query_as::<_, Namespace>(&sql)
            .bind(name)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(ns)
    }

    /// `true` when the namespace name is already claimed.
    pub async fn namespace_taken(&self, name: &str) -> Result<bool> {
        let row: Option<(i64,)> = sqlx::query_as("SELECT 1 FROM namespaces WHERE name = ?")
            .bind(name)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(row.is_some())
    }

    /// The namespace owned by a user or an organization.
    pub async fn namespace_by_owner(
        &self,
        kind: NamespaceKind,
        owner_id: i64,
    ) -> Result<Option<Namespace>> {
        let sql =
            format!("SELECT {NAMESPACE_COLUMNS} FROM namespaces WHERE kind = ? AND owner_id = ?");
        let ns = sqlx::query_as::<_, Namespace>(&sql)
            .bind(kind.as_str())
            .bind(owner_id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(ns)
    }

    /// Create a namespace without an owner row (mirror imports, admin tooling).
    ///
    /// Prefer [`Db::create_user`] / [`Db::create_org`], which do this for you.
    pub async fn create_namespace(
        &self,
        name: &str,
        kind: NamespaceKind,
        owner_id: i64,
    ) -> Result<Namespace> {
        let sql = format!(
            r#"INSERT INTO namespaces (name, kind, owner_id, created_at)
               VALUES (?, ?, ?, ?)
               RETURNING {NAMESPACE_COLUMNS}"#
        );
        let ns = sqlx::query_as::<_, Namespace>(&sql)
            .bind(name)
            .bind(kind.as_str())
            .bind(owner_id)
            .bind(now())
            .fetch_one(self.write_pool())
            .await
            .map_err(|err| DbError::unique_conflict(err, "namespace already taken"))?;
        Ok(ns)
    }

    /// Rename a namespace (an admin/account operation; repo ids follow the
    /// namespace because they are resolved through this table).
    pub async fn rename_namespace(&self, old: &str, new: &str) -> Result<Namespace> {
        let sql = format!(
            r#"UPDATE namespaces SET name = ? WHERE name = ?
               RETURNING {NAMESPACE_COLUMNS}"#
        );
        let mut tx = self.write_pool().begin().await?;
        let ns = sqlx::query_as::<_, Namespace>(&sql)
            .bind(new)
            .bind(old)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| DbError::unique_conflict(err, "namespace already taken"))?
            .ok_or(DbError::NotFound)?;
        // Keep the owning account's own name in step with its namespace.
        let owner_sql = if ns.is_org() {
            "UPDATE orgs SET name = ? WHERE id = ?"
        } else {
            "UPDATE users SET username = ? WHERE id = ?"
        };
        sqlx::query(owner_sql)
            .bind(new)
            .bind(ns.owner_id)
            .execute(&mut *tx)
            .await
            .map_err(|err| DbError::unique_conflict(err, "name already taken"))?;
        sqlx::query("UPDATE repos SET namespace = ? WHERE namespace = ?")
            .bind(new)
            .bind(old)
            .execute(&mut *tx)
            .await
            .map_err(|err| DbError::unique_conflict(err, "repository already exists"))?;
        tx.commit().await?;
        Ok(ns)
    }

    /// How many repos live in a namespace (guards against orphaning on delete).
    pub async fn count_repos_in_namespace(&self, name: &str) -> Result<i64> {
        let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM repos WHERE namespace = ?")
            .bind(name)
            .fetch_one(self.read_pool())
            .await?;
        Ok(row.0)
    }
}
