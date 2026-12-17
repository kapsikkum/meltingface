//! Organizations and their membership roles.

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every [`Org`] query.
pub(crate) const ORG_COLUMNS: &str = "id, name, created_at";

/// An organization; its name doubles as its namespace.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Org {
    /// Surrogate key.
    pub id: i64,
    /// Unique name, case-insensitively.
    pub name: String,
    /// Unix seconds.
    pub created_at: i64,
}

/// A membership row.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct OrgMember {
    /// Organization id.
    pub org_id: i64,
    /// User id.
    pub user_id: i64,
    /// `read`, `write` or `admin`.
    pub role: String,
}

/// Organization roles, ordered by privilege.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OrgRole {
    /// Can read private org repos.
    Read,
    /// Can push and change settings that do not affect access.
    Write,
    /// Can manage members and delete repos.
    Admin,
}

impl OrgRole {
    /// Database spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }

    /// Parse the database spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "admin" => Some(Self::Admin),
            _ => None,
        }
    }

    /// Least privileged role that satisfies `self`.
    pub fn at_least(self, other: Self) -> bool {
        self >= other
    }
}

impl Db {
    /// Create an organization and its namespace in one transaction.
    pub async fn create_org(&self, name: &str) -> Result<Org> {
        let created_at = now();
        let mut tx = self.write_pool().begin().await?;
        let sql =
            format!(r#"INSERT INTO orgs (name, created_at) VALUES (?, ?) RETURNING {ORG_COLUMNS}"#);
        let org = sqlx::query_as::<_, Org>(&sql)
            .bind(name)
            .bind(created_at)
            .fetch_one(&mut *tx)
            .await
            .map_err(|err| DbError::unique_conflict(err, "organization already exists"))?;

        sqlx::query(
            "INSERT INTO namespaces (name, kind, owner_id, created_at) VALUES (?, 'org', ?, ?)",
        )
        .bind(org.name.as_str())
        .bind(org.id)
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| DbError::unique_conflict(err, "namespace already taken"))?;

        tx.commit().await?;
        Ok(org)
    }

    /// Look an organization up by exact name (case-insensitive).
    pub async fn org_by_name(&self, name: &str) -> Result<Option<Org>> {
        let sql = format!("SELECT {ORG_COLUMNS} FROM orgs WHERE name = ?");
        let org = sqlx::query_as::<_, Org>(&sql)
            .bind(name)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(org)
    }

    /// Look an organization up by id.
    pub async fn org_by_id(&self, id: i64) -> Result<Option<Org>> {
        let sql = format!("SELECT {ORG_COLUMNS} FROM orgs WHERE id = ?");
        let org = sqlx::query_as::<_, Org>(&sql)
            .bind(id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(org)
    }

    /// Add a member or change their role.
    pub async fn add_org_member(&self, org_id: i64, user_id: i64, role: OrgRole) -> Result<()> {
        sqlx::query(
            r#"INSERT INTO org_members (org_id, user_id, role) VALUES (?, ?, ?)
               ON CONFLICT (org_id, user_id) DO UPDATE SET role = excluded.role"#,
        )
        .bind(org_id)
        .bind(user_id)
        .bind(role.as_str())
        .execute(self.write_pool())
        .await?;
        Ok(())
    }

    /// Remove a member; returns `false` when they were not a member.
    pub async fn remove_org_member(&self, org_id: i64, user_id: i64) -> Result<bool> {
        let rows = sqlx::query("DELETE FROM org_members WHERE org_id = ? AND user_id = ?")
            .bind(org_id)
            .bind(user_id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows > 0)
    }

    /// The member's role string, if they belong to the organization.
    pub async fn org_member_role(&self, org_id: i64, user_id: i64) -> Result<Option<String>> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT role FROM org_members WHERE org_id = ? AND user_id = ?")
                .bind(org_id)
                .bind(user_id)
                .fetch_optional(self.read_pool())
                .await?;
        Ok(row.map(|(role,)| role))
    }

    /// Every organization the user belongs to, ordered by name.
    pub async fn list_user_orgs(&self, user_id: i64) -> Result<Vec<Org>> {
        let sql = format!(
            r#"SELECT o.id, o.name, o.created_at FROM orgs o
               JOIN org_members m ON m.org_id = o.id
               WHERE m.user_id = ?
               ORDER BY o.name"#
        );
        let orgs = sqlx::query_as::<_, Org>(&sql)
            .bind(user_id)
            .fetch_all(self.read_pool())
            .await?;
        Ok(orgs)
    }

    /// Members of an organization, most privileged first.
    pub async fn list_org_members(&self, org_id: i64) -> Result<Vec<OrgMember>> {
        let members = sqlx::query_as::<_, OrgMember>(
            r#"SELECT org_id, user_id, role FROM org_members
               WHERE org_id = ?
               ORDER BY CASE role WHEN 'admin' THEN 0 WHEN 'write' THEN 1 ELSE 2 END, user_id"#,
        )
        .bind(org_id)
        .fetch_all(self.read_pool())
        .await?;
        Ok(members)
    }

    /// Delete an organization (cascades memberships; namespaces and repos are
    /// left to the caller because they may reference git data on disk).
    pub async fn delete_org(&self, org_id: i64) -> Result<()> {
        let mut tx = self.write_pool().begin().await?;
        sqlx::query("DELETE FROM namespaces WHERE kind = 'org' AND owner_id = ?")
            .bind(org_id)
            .execute(&mut *tx)
            .await?;
        let rows = sqlx::query("DELETE FROM orgs WHERE id = ?")
            .bind(org_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        tx.commit().await?;
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }
}
