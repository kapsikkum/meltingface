//! Local discovery queries for the Models and Datasets browse pages.
//!
//! Shares the Hub listing visibility policy without changing its query surface.

use meltingface_core::RepoType;
use sqlx::{QueryBuilder, Sqlite, SqliteConnection};

use crate::repos::{push_repo_visibility, Repo, RepoViewer, MAX_LIMIT, REPO_COLUMNS_QUALIFIED};
use crate::{Db, Result};

/// Maximum number of values that can be selected per facet.
pub const MAX_FACET_FILTERS: usize = 3;
/// Maximum size of a selectable facet value, in UTF-8 bytes.
pub const MAX_FACET_VALUE_BYTES: usize = 128;
const MAX_FACET_OPTIONS: i64 = 24;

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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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

/// One page of authorized catalog results and its counts from one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogPage {
    /// Repositories on this page.
    pub repos: Vec<Repo>,
    /// Exact number of visible repositories matching the filters.
    pub total: i64,
    /// Authorized facet counts, omitting each facet's own filter.
    pub facets: CatalogFacets,
}

/// A stored metadata value and its count inside the current scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FacetCount {
    /// Normalized metadata value.
    pub value: String,
    /// Number of authorized repositories carrying the value.
    pub count: i64,
}

/// Facet values computed over authorized repos that match the other filters.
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Facet {
    Task,
    Library,
    License,
    Tag,
    Owner,
}

impl Facet {
    const ALL: [Self; 5] = [
        Self::Task,
        Self::Library,
        Self::License,
        Self::Tag,
        Self::Owner,
    ];

    fn filters(self, filter: &CatalogFilter) -> &[String] {
        match self {
            Self::Task => &filter.tasks,
            Self::Library => &filter.libraries,
            Self::License => &filter.licenses,
            Self::Tag => &filter.tags,
            Self::Owner => &filter.owners,
        }
    }

    fn value(self) -> &'static str {
        match self {
            Self::Task => "r.pipeline_tag",
            Self::Library => "r.library_name",
            Self::License | Self::Tag => "j.value",
            Self::Owner => "r.namespace",
        }
    }

    // Ignore malformed JSON and only match a license string or text array
    // elements. JSON objects have string keys; arrays have integer keys.
    fn json_source(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::License => Some((
                "json_each(CASE WHEN json_valid(r.card_data) THEN r.card_data ELSE '{}' END, '$.license') j",
                "j.type = 'text' AND (j.key IS NULL OR typeof(j.key) = 'integer')",
            )),
            Self::Tag => Some((
                "json_each(CASE WHEN json_valid(r.tags) THEN r.tags ELSE '[]' END) j",
                "j.type = 'text' AND typeof(j.key) = 'integer'",
            )),
            _ => None,
        }
    }

    fn push_value(self, qb: &mut QueryBuilder<'_, Sqlite>) {
        qb.push("lower(trim(").push(self.value()).push("))");
    }
}

fn push_catalog_scope(
    qb: &mut QueryBuilder<'_, Sqlite>,
    viewer: RepoViewer,
    filter: &CatalogFilter,
    omit: Option<Facet>,
) {
    qb.push(" WHERE 1 = 1");
    push_repo_visibility(qb, viewer, false);

    if let Some(repo_type) = filter.repo_type {
        qb.push(" AND r.\"type\" = ")
            .push_bind(repo_type.as_str().to_owned());
    }

    if let Some(search) = filter.search.as_deref() {
        for term in crate::search::fts_terms(search) {
            qb.push(" AND instr(lower(IFNULL(r.namespace || '/', '') || r.name), lower(")
                .push_bind(term)
                .push(")) > 0");
        }
    }

    for facet in Facet::ALL {
        let values = facet.filters(filter);
        if omit == Some(facet) || values.is_empty() {
            continue;
        }
        qb.push(" AND ");
        if let Some((source, clause)) = facet.json_source() {
            qb.push("EXISTS (SELECT 1 FROM ")
                .push(source)
                .push(" WHERE ")
                .push(clause)
                .push(" AND ");
        }
        facet.push_value(qb);
        qb.push(" IN (");
        let mut list = qb.separated(", ");
        for value in values.iter().take(MAX_FACET_FILTERS) {
            list.push("lower(")
                .push_bind_unseparated(value.clone())
                .push_unseparated(")");
        }
        qb.push(")");
        if facet.json_source().is_some() {
            qb.push(")");
        }
    }
}

impl Db {
    /// List one authorized catalog page with its exact total and bounded facets.
    pub async fn catalog_repos(
        &self,
        viewer: RepoViewer,
        filter: &CatalogFilter,
        sort: CatalogSort,
        limit: i64,
        offset: i64,
    ) -> Result<CatalogPage> {
        let mut tx = self.read_pool().begin().await?;
        let mut count_qb = QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM repos r");
        push_catalog_scope(&mut count_qb, viewer, filter, None);
        let (total,) = count_qb
            .build_query_as::<(i64,)>()
            .fetch_one(&mut *tx)
            .await?;

        let mut qb = QueryBuilder::<Sqlite>::new("SELECT ");
        qb.push(REPO_COLUMNS_QUALIFIED);
        qb.push(" FROM repos r");
        push_catalog_scope(&mut qb, viewer, filter, None);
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

        let repos = qb.build_query_as::<Repo>().fetch_all(&mut *tx).await?;
        let facets = CatalogFacets {
            tasks: facet_counts(&mut tx, viewer, filter, Facet::Task).await?,
            libraries: facet_counts(&mut tx, viewer, filter, Facet::Library).await?,
            licenses: facet_counts(&mut tx, viewer, filter, Facet::License).await?,
            tags: facet_counts(&mut tx, viewer, filter, Facet::Tag).await?,
            owners: facet_counts(&mut tx, viewer, filter, Facet::Owner).await?,
        };
        tx.commit().await?;
        Ok(CatalogPage {
            repos,
            total,
            facets,
        })
    }
}

async fn facet_counts(
    conn: &mut SqliteConnection,
    viewer: RepoViewer,
    filter: &CatalogFilter,
    facet: Facet,
) -> Result<Vec<FacetCount>> {
    let mut qb = QueryBuilder::<Sqlite>::new("SELECT ");
    facet.push_value(&mut qb);
    qb.push(" AS facet_value, COUNT(DISTINCT r.id) FROM repos r");
    if let Some((source, _)) = facet.json_source() {
        qb.push(" CROSS JOIN ").push(source);
    }
    push_catalog_scope(&mut qb, viewer, filter, Some(facet));
    if let Some((_, clause)) = facet.json_source() {
        qb.push(" AND ").push(clause);
    }
    // Exclude values that can't be represented in the bounded filter URLs.
    qb.push(" AND length(CAST(facet_value AS BLOB)) BETWEEN 1 AND ")
        .push_bind(MAX_FACET_VALUE_BYTES as i64)
        .push(" AND instr(facet_value, char(0)) = 0 AND facet_value NOT GLOB ('*[' || char(1) || '-' || char(31) || char(127) || ']*')")
        .push(" GROUP BY facet_value ORDER BY 2 DESC, 1 ASC LIMIT ")
        .push_bind(MAX_FACET_OPTIONS);
    let rows = qb.build_query_as::<(String, i64)>().fetch_all(conn).await?;
    Ok(rows
        .into_iter()
        .map(|(value, count)| FacetCount { value, count })
        .collect())
}
