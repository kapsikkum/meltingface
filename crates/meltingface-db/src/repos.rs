//! Repositories.

use meltingface_core::{InvalidRepoId, RepoId, RepoType};
use sqlx::{QueryBuilder, Sqlite, SqliteConnection, Transaction};

use crate::error::DbError;
use crate::search::escape_fts_query;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every [`Repo`] query (unqualified, for single-table
/// statements).
pub(crate) const REPO_COLUMNS: &str = r#"id, "type", namespace, name, private, gated, disabled,
    created_at, updated_at, default_branch, mirror_id, card_data, tags, pipeline_tag,
    library_name, downloads, likes"#;

/// Same columns, qualified for joins. The selected names stay identical so
/// `FromRow` keeps working.
pub(crate) const REPO_COLUMNS_QUALIFIED: &str = r#"r.id, r."type", r.namespace, r.name, r.private, r.gated,
    r.disabled, r.created_at, r.updated_at, r.default_branch, r.mirror_id, r.card_data, r.tags,
    r.pipeline_tag, r.library_name, r.downloads, r.likes"#;

const REPO_COLUMNS_WITHOUT_CARD: &str = r#"r.id, r."type", r.namespace, r.name, r.private,
    r.gated, r.disabled, r.created_at, r.updated_at, r.default_branch, r.mirror_id,
    NULL AS card_data, '[]' AS tags, NULL AS pipeline_tag, NULL AS library_name, r.downloads, r.likes"#;

/// Default page size for listings.
pub const DEFAULT_LIMIT: i64 = 30;
/// Hard cap for listings (HF clients happily ask for 1000).
pub const MAX_LIMIT: i64 = 1000;

/// A repository.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Repo {
    /// UUID string; the on-disk repo directory is named after it.
    pub id: String,
    /// `model` or `dataset` (column `type`).
    #[sqlx(rename = "type")]
    pub repo_type: String,
    /// `None` for legacy single-segment ids.
    pub namespace: Option<String>,
    /// Repo name segment.
    pub name: String,
    /// Hidden from everyone but owners, members, collaborators and admins.
    pub private: bool,
    /// Readable, but only with an explicit access grant.
    pub gated: bool,
    /// Operator-disabled; only admins can still read it.
    pub disabled: bool,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds.
    pub updated_at: i64,
    /// Branch used when a request omits a revision.
    pub default_branch: String,
    /// Mirror id when this repo is mirrored from upstream.
    pub mirror_id: Option<i64>,
    /// Raw JSON object from the README frontmatter.
    pub card_data: Option<String>,
    /// JSON array of tag strings.
    pub tags: String,
    /// `pipeline_tag` from the model card.
    pub pipeline_tag: Option<String>,
    /// `library_name` from the model card.
    pub library_name: Option<String>,
    /// Download counter.
    pub downloads: i64,
    /// Like counter.
    pub likes: i64,
}

impl Repo {
    /// Parsed repo type; unknown values fall back to [`RepoType::Model`].
    pub fn kind(&self) -> RepoType {
        RepoType::parse(&self.repo_type).unwrap_or(RepoType::Model)
    }

    /// Full id (`ns/name`, or just `name` for legacy ids).
    pub fn full_id(&self) -> String {
        match self.namespace.as_deref() {
            Some(ns) if !ns.is_empty() => format!("{ns}/{}", self.name),
            _ => self.name.clone(),
        }
    }

    /// Validated [`RepoId`], if the stored segments still pass validation.
    pub fn repo_id(&self) -> std::result::Result<RepoId, InvalidRepoId> {
        let namespace = self
            .namespace
            .as_deref()
            .filter(|ns| !ns.is_empty())
            .map(str::to_owned);
        RepoId::new(namespace, self.name.clone())
    }

    /// Parsed tags; empty when the column does not hold a JSON array.
    pub fn tag_list(&self) -> Vec<String> {
        serde_json::from_str::<Vec<String>>(&self.tags).unwrap_or_default()
    }

    /// Parsed card data object.
    pub fn card_json(&self) -> Option<serde_json::Value> {
        self.card_data
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
    }
}

/// Fields required to insert a repo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRepo {
    /// UUID string; see [`NewRepo::new`].
    pub id: String,
    /// Model or dataset.
    pub repo_type: RepoType,
    /// `None` for legacy single-segment ids.
    pub namespace: Option<String>,
    /// Name segment.
    pub name: String,
    /// Visibility.
    pub private: bool,
    /// Gated flag.
    pub gated: bool,
    /// Default branch (`main`).
    pub default_branch: String,
    /// Set when the repo is created by a mirror.
    pub mirror_id: Option<i64>,
}

impl NewRepo {
    /// Fresh repo with a new UUID and `main` as default branch.
    pub fn new(repo_type: RepoType, id: &RepoId, private: bool) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            repo_type,
            namespace: id.namespace().map(str::to_owned),
            name: id.name().to_owned(),
            private,
            gated: false,
            default_branch: "main".to_owned(),
            mirror_id: None,
        }
    }
}

/// Card metadata extracted from `README.md`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CardMeta {
    /// Raw frontmatter object as JSON.
    pub card_data: Option<String>,
    /// Tags, stored as a JSON array.
    pub tags: Vec<String>,
    /// Pipeline tag.
    pub pipeline_tag: Option<String>,
    /// Library name.
    pub library_name: Option<String>,
}

/// Who is asking for a listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RepoViewer {
    /// `None` for anonymous callers.
    pub user_id: Option<i64>,
    /// Site administrators see everything, including disabled repos.
    pub is_admin: bool,
}

impl RepoViewer {
    /// Anonymous viewer.
    pub fn anonymous() -> Self {
        Self::default()
    }

    /// Viewer for a logged-in user.
    pub fn user(user_id: i64, is_admin: bool) -> Self {
        Self {
            user_id: Some(user_id),
            is_admin,
        }
    }
}

/// Listing order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RepoSort {
    /// Most downloads first.
    #[default]
    Downloads,
    /// Most likes first.
    Likes,
    /// Recently updated first.
    LastModified,
    /// Newest first.
    CreatedAt,
    /// Cheap "trending" approximation: downloads, then recency.
    Trending,
    /// FTS relevance (falls back to recency without a search term).
    Relevance,
}

impl RepoSort {
    /// Parse the HF query spelling (`downloads`, `lastModified`, ...).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "downloads" => Some(Self::Downloads),
            "likes" => Some(Self::Likes),
            "lastModified" => Some(Self::LastModified),
            "createdAt" => Some(Self::CreatedAt),
            "trending" => Some(Self::Trending),
            "relevance" => Some(Self::Relevance),
            _ => None,
        }
    }
}

/// Filters for [`Db::list_repos`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoFilter {
    /// Restrict to one repo type.
    pub repo_type: Option<RepoType>,
    /// Free text; escaped before it reaches FTS5.
    pub search: Option<String>,
    /// Namespace filter (case-insensitive).
    pub author: Option<String>,
    /// Tags that must all be present (case-insensitive).
    pub tags: Vec<String>,
    /// Ordering.
    pub sort: RepoSort,
    /// Reverse the ordering of `sort`.
    pub ascending: bool,
    /// Page size, clamped to [`MAX_LIMIT`].
    pub limit: i64,
    /// Offset into the result set (opaque `cursor` for HF clients).
    pub offset: i64,
}

impl Default for RepoFilter {
    fn default() -> Self {
        Self {
            repo_type: None,
            search: None,
            author: None,
            tags: Vec::new(),
            sort: RepoSort::default(),
            ascending: false,
            limit: DEFAULT_LIMIT,
            offset: 0,
        }
    }
}

impl RepoFilter {
    /// Clamped page size.
    fn effective_limit(&self) -> i64 {
        self.limit.clamp(0, MAX_LIMIT)
    }

    /// Non-negative offset.
    fn effective_offset(&self) -> i64 {
        self.offset.max(0)
    }
}

/// Append search, visibility, type, author and tag clauses shared by repo
/// listings and profile counts.
fn push_repo_filter_clauses(
    qb: &mut QueryBuilder<'_, Sqlite>,
    viewer: RepoViewer,
    filter: &RepoFilter,
    match_query: Option<&str>,
    readable_ids_only: bool,
) {
    if let Some(query) = match_query {
        let query = if readable_ids_only {
            format!("full_id : ({query})")
        } else {
            query.to_owned()
        };
        qb.push(" AND repos_fts MATCH ").push_bind(query);
    }

    push_repo_visibility(qb, viewer, readable_ids_only);

    if let Some(repo_type) = filter.repo_type {
        qb.push(" AND r.\"type\" = ")
            .push_bind(repo_type.as_str().to_owned());
    }
    if let Some(author) = &filter.author {
        // The namespace column and its index both use NOCASE collation.
        qb.push(" AND r.namespace = ").push_bind(author.clone());
    }
    for tag in &filter.tags {
        qb.push(
            " AND EXISTS (SELECT 1 FROM json_each(r.tags) WHERE lower(json_each.value) = lower(",
        )
        .push_bind(tag.clone())
        .push("))");
    }
}

/// Append the shared listing visibility predicate for the `repos r` alias.
pub(crate) fn push_repo_visibility(
    qb: &mut QueryBuilder<'_, Sqlite>,
    viewer: RepoViewer,
    readable_ids_only: bool,
) {
    // HF lists public gated metadata. Readable-ID search requires the
    // explicit grant used by the shared read authorization gate, before LIMIT.
    if !viewer.is_admin {
        qb.push(" AND r.disabled = 0 AND (r.private = 0");
        if readable_ids_only {
            qb.push(" AND r.gated = 0");
        }
        if let Some(user_id) = viewer.user_id {
            qb.push(
                r#" OR EXISTS (SELECT 1 FROM namespaces vns
                           WHERE vns.name = r.namespace AND vns.kind = 'user'
                             AND vns.owner_id = "#,
            )
            .push_bind(user_id)
            .push(")");
            qb.push(
                " OR EXISTS (SELECT 1 FROM repo_collaborators vc WHERE vc.repo_id = r.id AND vc.user_id = ",
            )
            .push_bind(user_id)
            .push(")");
            qb.push(
                r#" OR EXISTS (SELECT 1 FROM org_members vom
                           JOIN namespaces vons
                             ON vons.kind = 'org' AND vons.owner_id = vom.org_id
                           WHERE vons.name = r.namespace AND vom.user_id = "#,
            )
            .push_bind(user_id)
            .push(")");
        }
        qb.push(")");
    }
}

impl Db {
    /// Insert a repo; [`DbError::Conflict`] when the id already exists.
    pub async fn create_repo(&self, new: &NewRepo) -> Result<Repo> {
        let at = now();
        let sql = format!(
            r#"INSERT INTO repos
                 (id, "type", namespace, name, private, gated, disabled, created_at, updated_at,
                  default_branch, mirror_id, tags, downloads, likes)
               VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, '[]', 0, 0)
               RETURNING {REPO_COLUMNS}"#
        );
        let repo = sqlx::query_as::<_, Repo>(&sql)
            .bind(new.id.as_str())
            .bind(new.repo_type.as_str())
            .bind(new.namespace.as_deref())
            .bind(new.name.as_str())
            .bind(new.private)
            .bind(new.gated)
            .bind(at)
            .bind(at)
            .bind(new.default_branch.as_str())
            .bind(new.mirror_id)
            .fetch_one(self.write_pool())
            .await
            .map_err(|err| DbError::unique_conflict(err, "repository already exists"))?;
        Ok(repo)
    }

    /// Look a repo up by its UUID.
    pub async fn repo_by_id(&self, id: &str) -> Result<Option<Repo>> {
        let sql = format!("SELECT {REPO_COLUMNS} FROM repos WHERE id = ?");
        let repo = sqlx::query_as::<_, Repo>(&sql)
            .bind(id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(repo)
    }

    /// Every repository row, ordered by id. Read-only inventory for fsck/GC.
    ///
    /// Unfiltered: operators need to see private, gated and disabled repos too.
    pub async fn list_all_repos(&self) -> Result<Vec<Repo>> {
        let sql = format!("SELECT {REPO_COLUMNS} FROM repos ORDER BY id");
        let repos = sqlx::query_as::<_, Repo>(&sql)
            .fetch_all(self.read_pool())
            .await?;
        Ok(repos)
    }

    /// Like [`Db::repo_by_id`] but maps a missing row to [`DbError::NotFound`].
    pub async fn repo_required(&self, id: &str) -> Result<Repo> {
        self.repo_by_id(id).await?.ok_or(DbError::NotFound)
    }

    /// Look a repo up by `(type, full id)`.
    ///
    /// Matching is case-insensitive and treats a legacy id's missing namespace
    /// as the empty string, mirroring the uniqueness index.
    pub async fn repo_by_full_id(&self, repo_type: RepoType, id: &RepoId) -> Result<Option<Repo>> {
        self.repo_by_full_id_select(repo_type, id, REPO_COLUMNS_QUALIFIED)
            .await
    }

    /// Look up a repository for authorization or inspection without loading its card.
    pub async fn repo_by_full_id_without_card(
        &self,
        repo_type: RepoType,
        id: &RepoId,
    ) -> Result<Option<Repo>> {
        self.repo_by_full_id_select(repo_type, id, REPO_COLUMNS_WITHOUT_CARD)
            .await
    }

    async fn repo_by_full_id_select(
        &self,
        repo_type: RepoType,
        id: &RepoId,
        columns: &'static str,
    ) -> Result<Option<Repo>> {
        let namespace = id.namespace().unwrap_or("").to_owned();
        let sql = format!(
            r#"SELECT {columns} FROM repos r
               WHERE "type" = ?
                 AND IFNULL(lower(namespace), '') = lower(?)
                 AND lower(name) = lower(?)"#
        );
        let repo = sqlx::query_as::<_, Repo>(&sql)
            .bind(repo_type.as_str())
            .bind(namespace)
            .bind(id.name())
            .fetch_optional(self.read_pool())
            .await?;
        Ok(repo)
    }

    /// Visible repos for `viewer`, filtered and paginated.
    ///
    /// Public non-disabled repos are visible to everyone; private ones only to
    /// their owner, org members, collaborators, and admins. Admins also see
    /// disabled repos.
    pub async fn list_repos(&self, viewer: RepoViewer, filter: &RepoFilter) -> Result<Vec<Repo>> {
        self.list_repos_inner(viewer, filter, false).await
    }

    /// Search readable repo IDs only. Unlike the Hub listing, this neither
    /// includes inaccessible gated repos nor matches or loads card metadata.
    pub async fn search_readable_repo_ids(
        &self,
        viewer: RepoViewer,
        repo_type: Option<RepoType>,
        search: &str,
        limit: i64,
    ) -> Result<Vec<Repo>> {
        if escape_fts_query(search).is_none() {
            return Ok(Vec::new());
        }
        let filter = RepoFilter {
            repo_type,
            search: Some(search.to_owned()),
            sort: RepoSort::LastModified,
            limit,
            ..RepoFilter::default()
        };
        self.list_repos_inner(viewer, &filter, true).await
    }

    async fn list_repos_inner(
        &self,
        viewer: RepoViewer,
        filter: &RepoFilter,
        readable_ids_only: bool,
    ) -> Result<Vec<Repo>> {
        let mut qb = QueryBuilder::<Sqlite>::new("SELECT ");
        qb.push(if readable_ids_only {
            REPO_COLUMNS_WITHOUT_CARD
        } else {
            REPO_COLUMNS_QUALIFIED
        });
        qb.push(" FROM repos r");

        let match_query = filter.search.as_deref().and_then(escape_fts_query);
        let searching = match_query.is_some();
        if searching {
            qb.push(" JOIN repos_fts ON repos_fts.repo_id = r.id");
        }

        qb.push(" WHERE 1 = 1");
        push_repo_filter_clauses(
            &mut qb,
            viewer,
            filter,
            match_query.as_deref(),
            readable_ids_only,
        );

        // Each key is (expression, natural-descending?). `ascending` flips every key,
        // except that bm25 is lower-is-better so its natural direction is ASC.
        let keys: &[(&str, bool)] = match filter.sort {
            RepoSort::Relevance if searching => {
                &[("bm25(repos_fts)", false), ("r.updated_at", true)]
            }
            RepoSort::Relevance | RepoSort::LastModified | RepoSort::Trending => {
                &[("r.updated_at", true)]
            }
            RepoSort::Likes => &[("r.likes", true), ("r.updated_at", true)],
            RepoSort::CreatedAt => &[("r.created_at", true)],
            RepoSort::Downloads => &[("r.downloads", true), ("r.updated_at", true)],
        };
        qb.push(" ORDER BY ");
        for (expr, natural_desc) in keys {
            let desc = *natural_desc != filter.ascending;
            qb.push(*expr).push(if desc { " DESC, " } else { " ASC, " });
        }
        // Tiebreaker flips too, so `ascending` is the exact reverse of the default order.
        qb.push(if filter.ascending {
            "r.id DESC"
        } else {
            "r.id ASC"
        });

        qb.push(" LIMIT ")
            .push_bind(filter.effective_limit())
            .push(" OFFSET ")
            .push_bind(filter.effective_offset());

        let repos = qb
            .build_query_as::<Repo>()
            .fetch_all(self.read_pool())
            .await?;
        Ok(repos)
    }

    /// Count visible repos matching `filter` for `viewer`.
    ///
    /// Uses the same visibility and classification clauses as [`Db::list_repos`]
    /// so profile section counts cannot diverge from listed cards.
    pub async fn count_repos_visible(
        &self,
        viewer: RepoViewer,
        filter: &RepoFilter,
    ) -> Result<i64> {
        let mut qb = QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM repos r");
        let match_query = filter.search.as_deref().and_then(escape_fts_query);
        if match_query.is_some() {
            qb.push(" JOIN repos_fts ON repos_fts.repo_id = r.id");
        }
        qb.push(" WHERE 1 = 1");
        push_repo_filter_clauses(&mut qb, viewer, filter, match_query.as_deref(), false);
        let row = qb
            .build_query_as::<(i64,)>()
            .fetch_one(self.read_pool())
            .await?;
        Ok(row.0)
    }

    /// Change visibility flags; `None` leaves a flag untouched.
    pub async fn update_repo_settings(
        &self,
        id: &str,
        private: Option<bool>,
        gated: Option<bool>,
        disabled: Option<bool>,
    ) -> Result<Repo> {
        let mut conn = self.write_pool().acquire().await?;
        Self::update_repo_settings_on(&mut conn, id, private, gated, disabled).await
    }

    /// Change visibility flags using the caller's connection or transaction.
    pub async fn update_repo_settings_on(
        conn: &mut SqliteConnection,
        id: &str,
        private: Option<bool>,
        gated: Option<bool>,
        disabled: Option<bool>,
    ) -> Result<Repo> {
        let sql = format!(
            r#"UPDATE repos
               SET private = COALESCE(?, private),
                   gated = COALESCE(?, gated),
                   disabled = COALESCE(?, disabled),
                   updated_at = ?
               WHERE id = ?
               RETURNING {REPO_COLUMNS}"#
        );
        let repo = sqlx::query_as::<_, Repo>(&sql)
            .bind(private)
            .bind(gated)
            .bind(disabled)
            .bind(now())
            .bind(id)
            .fetch_optional(conn)
            .await?
            .ok_or(DbError::NotFound)?;
        Ok(repo)
    }

    /// Replace the card metadata derived from `README.md`.
    pub async fn update_repo_card(&self, id: &str, card: &CardMeta) -> Result<Repo> {
        let tags = serde_json::to_string(&card.tags)?;
        let sql = format!(
            r#"UPDATE repos
               SET card_data = ?, tags = ?, pipeline_tag = ?, library_name = ?, updated_at = ?
               WHERE id = ?
               RETURNING {REPO_COLUMNS}"#
        );
        let repo = sqlx::query_as::<_, Repo>(&sql)
            .bind(card.card_data.as_deref())
            .bind(tags)
            .bind(card.pipeline_tag.as_deref())
            .bind(card.library_name.as_deref())
            .bind(now())
            .bind(id)
            .fetch_optional(self.write_pool())
            .await?
            .ok_or(DbError::NotFound)?;
        Ok(repo)
    }

    /// Rename or move a repo. `updated_at` is deliberately left alone: the
    /// content did not change.
    pub async fn rename_repo(&self, id: &str, namespace: Option<&str>, name: &str) -> Result<Repo> {
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        let repo = Self::rename_repo_in(&mut tx, id, namespace, name).await?;
        tx.commit().await?;
        Ok(repo)
    }

    /// Move a repo and check quota within the caller's immediate transaction.
    pub async fn rename_repo_in(
        tx: &mut Transaction<'_, Sqlite>,
        id: &str,
        namespace: Option<&str>,
        name: &str,
    ) -> Result<Repo> {
        let at = now();
        let source = crate::quotas::repo_namespace(tx, id).await?;
        let destination = namespace.unwrap_or_default().to_ascii_lowercase();
        let before = if source != destination {
            crate::quotas::baseline(tx, &destination, at).await?
        } else {
            None
        };
        let sql = format!(
            r#"UPDATE repos SET namespace = ?, name = ? WHERE id = ? RETURNING {REPO_COLUMNS}"#
        );
        let repo = sqlx::query_as::<_, Repo>(&sql)
            .bind(namespace)
            .bind(name)
            .bind(id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|err| DbError::unique_conflict(err, "repository already exists"))?
            .ok_or(DbError::NotFound)?;
        crate::quotas::check_growth(tx, &destination, at, before).await?;
        Ok(repo)
    }

    /// Delete a repo row. Collaborators, LFS refs and mirrors cascade; git data
    /// on disk is the caller's responsibility.
    pub async fn delete_repo(&self, id: &str) -> Result<bool> {
        let mut conn = self.write_pool().acquire().await?;
        Self::delete_repo_on(&mut conn, id).await
    }

    /// Delete a repo row using the caller's connection or transaction.
    pub async fn delete_repo_on(conn: &mut SqliteConnection, id: &str) -> Result<bool> {
        let rows = sqlx::query("DELETE FROM repos WHERE id = ?")
            .bind(id)
            .execute(conn)
            .await?
            .rows_affected();
        Ok(rows > 0)
    }

    /// Set `updated_at` (defaults to now).
    pub async fn bump_repo_updated_at(&self, id: &str, at: Option<i64>) -> Result<()> {
        let rows = sqlx::query("UPDATE repos SET updated_at = ? WHERE id = ?")
            .bind(at.unwrap_or_else(now))
            .bind(id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// Increment the download counter and return the new value.
    pub async fn incr_repo_downloads(&self, id: &str) -> Result<i64> {
        let row: Option<(i64,)> = sqlx::query_as(
            "UPDATE repos SET downloads = downloads + 1 WHERE id = ? RETURNING downloads",
        )
        .bind(id)
        .fetch_optional(self.write_pool())
        .await?;
        row.map(|(downloads,)| downloads).ok_or(DbError::NotFound)
    }

    /// Increment the like counter.
    pub async fn incr_repo_likes(&self, id: &str, delta: i64) -> Result<i64> {
        let row: Option<(i64,)> = sqlx::query_as(
            "UPDATE repos SET likes = MAX(0, likes + ?) WHERE id = ? RETURNING likes",
        )
        .bind(delta)
        .bind(id)
        .fetch_optional(self.write_pool())
        .await?;
        row.map(|(likes,)| likes).ok_or(DbError::NotFound)
    }

    /// Total number of repos (admin dashboard).
    pub async fn count_repos(&self) -> Result<i64> {
        let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM repos")
            .fetch_one(self.read_pool())
            .await?;
        Ok(row.0)
    }

    /// Repos in a namespace, used to decide whether a namespace may be deleted.
    pub async fn list_repos_in_namespace(&self, name: &str) -> Result<Vec<Repo>> {
        let sql = format!(
            "SELECT {REPO_COLUMNS} FROM repos WHERE lower(namespace) = lower(?) ORDER BY name"
        );
        let repos = sqlx::query_as::<_, Repo>(&sql)
            .bind(name)
            .fetch_all(self.read_pool())
            .await?;
        Ok(repos)
    }
}
