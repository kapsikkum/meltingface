//! Local discovery queries for the Models and Datasets browse pages.
//!
//! Kept separate from the Hub API listing helpers so catalog totals, facet
//! counts and pages share one visibility scope without changing the client
//! query surface.

use meltingface_core::RepoType;
use sqlx::{QueryBuilder, Sqlite};

use crate::repos::{Repo, RepoViewer, MAX_LIMIT};
use crate::{Db, Result};

const CATALOG_COLUMNS: &str = r#"r.id, r."type", r.namespace, r.name, r.private, r.gated,
    r.disabled, r.created_at, r.updated_at, r.default_branch, r.mirror_id, r.card_data, r.tags,
    r.pipeline_tag, r.library_name, r.downloads, r.likes"#;

/// Ordering available on the local catalogs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatalogSort {
    /// Most recently updated first.
    #[default]
    Updated,
    /// Repository id in case-insensitive alphabetical order.
    Name,
}

/// Filters for the local browse catalogs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogFilter {
    /// Model or dataset catalog.
    pub repo_type: Option<RepoType>,
    /// Name search terms.
    pub search: Option<String>,
    /// Stored `pipeline_tag` values.
    pub tasks: Vec<String>,
    /// Stored `library_name` values.
    pub libraries: Vec<String>,
    /// Stored card `license` values.
    pub licenses: Vec<String>,
    /// Stored card tags.
    pub tags: Vec<String>,
    /// Exact namespace owners, matched case-insensitively.
    pub owners: Vec<String>,
}

impl Default for CatalogFilter {
    fn default() -> Self {
        Self {
            repo_type: None,
            search: None,
            tasks: Vec::new(),
            libraries: Vec::new(),
            licenses: Vec::new(),
            tags: Vec::new(),
            owners: Vec::new(),
        }
    }
}

/// One page of authorized catalog results plus the exact total for the scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogPage {
    /// Repositories on this page.
    pub repos: Vec<Repo>,
    /// Exact number of visible repositories matching the filters.
    pub total: i64,
}

/// A stored metadata value and its count inside the current scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FacetCount {
    /// Normalized metadata value.
    pub value: String,
    /// Number of authorized repositories carrying the value.
    pub count: i64,
}

/// Facet values computed over the same authorized scope as catalog pages.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogFacets {
    /// Task (`pipeline_tag`) values.
    pub tasks: Vec<FacetCount>,
    /// Library (`library_name`) values.
    pub libraries: Vec<FacetCount>,
    /// Card license values.
    pub licenses: Vec<FacetCount>,
    /// Card tag values.
    pub tags: Vec<FacetCount>,
    /// Namespace owner values.
    pub owners: Vec<FacetCount>,
}

/// Append the visibility, type, name search and metadata clauses shared by
/// totals, facet counts and pages.
fn push_catalog_scope(
    qb: &mut QueryBuilder<'_, Sqlite>,
    viewer: RepoViewer,
    filter: &CatalogFilter,
) {
    qb.push(" WHERE 1 = 1");

    if !viewer.is_admin {
        qb.push(" AND r.disabled = 0");
        qb.push(" AND (r.private = 0");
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

    if let Some(repo_type) = filter.repo_type {
        qb.push(" AND r.\"type\" = ")
            .push_bind(repo_type.as_str().to_owned());
    }

    if let Some(search) = filter.search.as_deref() {
        for term in crate::search::fts_terms(search) {
            qb.push(
                " AND instr(lower(IFNULL(r.namespace || '/', '') || r.name), lower(",
            )
            .push_bind(term)
            .push(")) > 0");
        }
    }

    if !filter.tasks.is_empty() {
        qb.push(" AND (");
        for (index, value) in filter.tasks.iter().enumerate() {
            if index > 0 {
                qb.push(" OR ");
            }
            qb.push("lower(trim(r.pipeline_tag)) = lower(")
                .push_bind(value.clone())
                .push(")");
        }
        qb.push(")");
    }
    if !filter.libraries.is_empty() {
        qb.push(" AND (");
        for (index, value) in filter.libraries.iter().enumerate() {
            if index > 0 {
                qb.push(" OR ");
            }
            qb.push("lower(trim(r.library_name)) = lower(")
                .push_bind(value.clone())
                .push(")");
        }
        qb.push(")");
    }
    if !filter.licenses.is_empty() {
        qb.push(" AND (");
        for (index, value) in filter.licenses.iter().enumerate() {
            if index > 0 {
                qb.push(" OR ");
            }
            qb.push(
                r#"EXISTS (SELECT 1 FROM json_each(CASE WHEN r.card_data IS NOT NULL AND json_valid(r.card_data) THEN r.card_data ELSE '{}' END, '$.license') jl WHERE jl.type = 'text' AND lower(trim(jl.value)) = lower("#,
            )
            .push_bind(value.clone())
            .push("))");
        }
        qb.push(")");
    }
    if !filter.tags.is_empty() {
        qb.push(" AND (");
        for (index, value) in filter.tags.iter().enumerate() {
            if index > 0 {
                qb.push(" OR ");
            }
            qb.push(
                r#"EXISTS (SELECT 1 FROM json_each(CASE WHEN json_valid(r.tags) THEN r.tags ELSE '[]' END) jt WHERE jt.type = 'text' AND lower(trim(jt.value)) = lower("#,
            )
            .push_bind(value.clone())
            .push("))");
        }
        qb.push(")");
    }
    if !filter.owners.is_empty() {
        qb.push(" AND (");
        for (index, value) in filter.owners.iter().enumerate() {
            if index > 0 {
                qb.push(" OR ");
            }
            // Namespace has NOCASE collation; keep owner matching exact, not prefix.
            qb.push("r.namespace = ").push_bind(value.clone());
        }
        qb.push(")");
    }
}

impl Db {
    /// List one authorized catalog page and its exact matching total.
    pub async fn catalog_repos(
        &self,
        viewer: RepoViewer,
        filter: &CatalogFilter,
        sort: CatalogSort,
        limit: i64,
        offset: i64,
    ) -> Result<CatalogPage> {
        let mut count_qb = QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM repos r");
        push_catalog_scope(&mut count_qb, viewer, filter);
        let (total,) = count_qb
            .build_query_as::<(i64,)>()
            .fetch_one(self.read_pool())
            .await?;

        let mut qb = QueryBuilder::<Sqlite>::new("SELECT ");
        qb.push(CATALOG_COLUMNS);
        qb.push(" FROM repos r");
        push_catalog_scope(&mut qb, viewer, filter);
        match sort {
            CatalogSort::Updated => qb.push(
                " ORDER BY r.updated_at DESC, lower(IFNULL(r.namespace || '/', '') || r.name) ASC, r.id ASC",
            ),
            CatalogSort::Name => qb.push(
                " ORDER BY lower(IFNULL(r.namespace || '/', '') || r.name) ASC, r.updated_at DESC, r.id ASC",
            ),
        };
        qb.push(" LIMIT ")
            .push_bind(limit.clamp(0, MAX_LIMIT))
            .push(" OFFSET ")
            .push_bind(offset.max(0));

        let repos = qb
            .build_query_as::<Repo>()
            .fetch_all(self.read_pool())
            .await?;
        Ok(CatalogPage { repos, total })
    }

    /// Count stored metadata facets over the same authorized filter scope.
    pub async fn catalog_facets(
        &self,
        viewer: RepoViewer,
        filter: &CatalogFilter,
    ) -> Result<CatalogFacets> {
        let tasks = self
            .catalog_facet_counts(
                viewer,
                filter,
                "repos r",
                "lower(trim(r.pipeline_tag))",
                "r.pipeline_tag IS NOT NULL AND trim(r.pipeline_tag) <> ''",
            )
            .await?;
        let libraries = self
            .catalog_facet_counts(
                viewer,
                filter,
                "repos r",
                "lower(trim(r.library_name))",
                "r.library_name IS NOT NULL AND trim(r.library_name) <> ''",
            )
            .await?;
        let licenses = self
            .catalog_facet_counts(
                viewer,
                filter,
                "repos r, json_each(CASE WHEN r.card_data IS NOT NULL AND json_valid(r.card_data) THEN r.card_data ELSE '{}' END, '$.license') jl",
                "lower(trim(jl.value))",
                "jl.type = 'text' AND trim(jl.value) <> ''",
            )
            .await?;
        let tags = self
            .catalog_facet_counts(
                viewer,
                filter,
                "repos r, json_each(CASE WHEN json_valid(r.tags) THEN r.tags ELSE '[]' END) jt",
                "lower(trim(jt.value))",
                "jt.type = 'text' AND trim(jt.value) <> ''",
            )
            .await?;
        let owners = self
            .catalog_facet_counts(
                viewer,
                filter,
                "repos r",
                "lower(trim(r.namespace))",
                "r.namespace IS NOT NULL AND trim(r.namespace) <> ''",
            )
            .await?;
        Ok(CatalogFacets {
            tasks,
            libraries,
            licenses,
            tags,
            owners,
        })
    }

    async fn catalog_facet_counts(
        &self,
        viewer: RepoViewer,
        filter: &CatalogFilter,
        from: &str,
        value_expr: &str,
        value_clause: &str,
    ) -> Result<Vec<FacetCount>> {
        let mut qb = QueryBuilder::<Sqlite>::new("SELECT ");
        qb.push(value_expr);
        qb.push(" AS value, COUNT(DISTINCT r.id) AS count FROM ");
        qb.push(from);
        push_catalog_scope(&mut qb, viewer, filter);
        qb.push(" AND ");
        qb.push(value_clause);
        qb.push(" GROUP BY value ORDER BY 2 DESC, 1 ASC");
        let rows = qb
            .build_query_as::<(String, i64)>()
            .fetch_all(self.read_pool())
            .await?;
        Ok(rows
            .into_iter()
            .map(|(value, count)| FacetCount { value, count })
            .collect())
    }
}
