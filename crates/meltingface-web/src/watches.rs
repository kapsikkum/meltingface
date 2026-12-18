use askama::Template;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use meltingface_db::Mirror;
use meltingface_service::{db_error, watches};
use serde::Deserialize;

use crate::discovery::upstream_message;
use crate::views::{date, form, render, Context, WebError};
use crate::WebState;

#[derive(Deserialize)]
struct CheckForm {
    mirror_id: i64,
    csrf: String,
}

#[derive(Template)]
#[template(path = "admin-watches.html")]
struct WatchPage {
    ctx: Context,
    mirrors: Vec<WatchRow>,
    result: Option<CheckView>,
}

struct WatchRow {
    id: i64,
    name: String,
    kind: String,
    published_sha: Option<String>,
    synced_at: String,
}

impl From<Mirror> for WatchRow {
    fn from(mirror: Mirror) -> Self {
        Self {
            id: mirror.id,
            name: mirror.upstream_repo,
            kind: mirror.upstream_type,
            published_sha: mirror.last_upstream_sha,
            synced_at: mirror
                .last_sync_at
                .map(date)
                .unwrap_or_else(|| "Never".into()),
        }
    }
}

struct CheckView {
    mirror: WatchRow,
    upstream_sha: Option<String>,
    status: String,
    groups: Vec<Paths>,
}

struct Paths {
    label: &'static str,
    count: usize,
    paths: Vec<String>,
}

impl Paths {
    fn new(label: &'static str, mut paths: Vec<String>) -> Self {
        let count = paths.len();
        paths.truncate(200);
        Self {
            label,
            count,
            paths,
        }
    }
}

impl CheckView {
    fn new(mirror: Mirror, watch: watches::Watch) -> Self {
        use watches::Comparison;

        let mut groups = Vec::new();
        let status = match watch.comparison {
            Comparison::Unchanged => "Unchanged. Upstream matches the published commit.".into(),
            Comparison::NotPublished => "No commit has been published for this mirror yet.".into(),
            Comparison::PublishedTreeUnavailable => {
                "Could not read the published file tree.".into()
            }
            Comparison::Unavailable(err) => upstream_message(err),
            Comparison::Updated(changes) => {
                groups = vec![
                    Paths::new("Added", changes.added),
                    Paths::new("Removed", changes.removed),
                    Paths::new("Changed", changes.changed),
                ];
                "Upstream commit differs from the published commit.".into()
            }
        };
        Self {
            mirror: mirror.into(),
            upstream_sha: watch.upstream_sha,
            status,
            groups,
        }
    }
}

pub(crate) async fn page(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let hub = &state.app.hub;
    let result = if request.method() == Method::POST {
        let input = form::<CheckForm>(request).await?;
        ctx.check_csrf(&input.csrf)?;
        let mirror = hub
            .db
            .mirror_by_id(input.mirror_id)
            .await
            .map_err(db_error)?
            .ok_or_else(WebError::not_found)?;
        let _permit = state.metadata_checks.try_acquire().map_err(|_| {
            WebError(
                StatusCode::TOO_MANY_REQUESTS,
                "Upstream checks are busy. Try again in a moment.".into(),
            )
        })?;
        let watch = watches::compare(hub, &mirror).await?;
        Some(CheckView::new(mirror, watch))
    } else {
        None
    };
    let mirrors = hub.db.list_mirrors().await.map_err(db_error)?;
    render(WatchPage {
        ctx: ctx.titled("Admin: Watches"),
        mirrors: mirrors.into_iter().map(WatchRow::from).collect(),
        result,
    })
}
