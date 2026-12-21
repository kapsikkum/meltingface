//! Bounded, read-only Parquet dataset previews.
//!
//! The viewer only reads paths that exist in a resolved Git tree at a pinned
//! commit, and LFS content through the configured [`meltingface_store::BlobStore`] using bounded
//! range requests. It never consults upstream URLs or dataset scripts.

use std::future::Future;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::DataType;
use askama::Template;
use axum::http::StatusCode;
use bytes::Bytes;
use meltingface_core::HfError;
use meltingface_db::Repo;
use meltingface_git::{EntryKind, GitRepo};
use meltingface_store::{DynBlobStore, Oid, StoreError};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::{Compression, Type as PhysicalType};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinError;
use tokio::time::error::Elapsed;
use tokio::time::{timeout_at, Instant};

use crate::views::WebError;
use crate::WebState;

/// Hard preview support envelope. Documented in `docs/dataset-viewer.md`.
const MAX_FOOTER_BYTES: usize = 512 * 1024;
const MAX_COLUMNS: usize = 64;
const MAX_ROW_GROUPS: usize = 512;
const MAX_ROW_GROUP_ROWS: u64 = 100_000;
const MAX_FILE_ROWS: u64 = 1_000_000;
const MAX_COLUMN_CHUNK_COMPRESSED_BYTES: u64 = 16 * 1024 * 1024;
const MAX_COLUMN_CHUNK_UNCOMPRESSED_BYTES: u64 = 32 * 1024 * 1024;
const MAX_ROW_GROUP_COMPRESSED_BYTES: u64 = 32 * 1024 * 1024;
const MAX_ROW_GROUP_DECODE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_PAGE_COMPRESSED_BYTES: u64 = 4 * 1024 * 1024;
const MAX_PAGE_UNCOMPRESSED_BYTES: u64 = 8 * 1024 * 1024;
const MAX_PAGE_HEADER_BYTES: usize = 64 * 1024;
const MAX_DICTIONARY_BYTES: usize = 1024 * 1024;
const MAX_DICTIONARY_VALUES: usize = 8192;
const MAX_DICTIONARY_VALUE_BYTES: usize = 4096;
const MAX_PAGES_PER_CHUNK: usize = 4096;
const MAX_PAGES_PER_ROW_GROUP: usize = 8192;
const MAX_SINGLE_READ_BYTES: usize = 16 * 1024 * 1024;
const MAX_TOTAL_READ_BYTES: u64 = 64 * 1024 * 1024;
const MAX_RANGE_REQUESTS: usize = 256;
const MAX_PREVIEW_DECODE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_REGULAR_PARQUET_BYTES: u64 = 16 * 1024 * 1024;
const MAX_TREE_ENTRIES: usize = 5000;
const MAX_TREE_PATH_BYTES: usize = 256 * 1024;
const MAX_PARQUET_FILES: usize = 100;
const MAX_PATH_BYTES: usize = 512;
const MAX_SPLIT_METADATA_BYTES: usize = 64 * 1024;
const MAX_SPLIT_RULES: usize = 512;
const MAX_SPLIT_NAME_BYTES: usize = 256;
const MAX_PATTERN_BYTES: usize = 512;
const MAX_MATCH_STEPS: usize = 1_000_000;
const PAGE_ROWS: usize = 25;
const MAX_PAGE_NUMBER: u32 = 100_000;
const MAX_CELL_BYTES: usize = 256;
const MAX_COLUMN_NAME_BYTES: usize = 256;
const MAX_SCHEMA_TEXT_BYTES: usize = 64 * 1024;
const MAX_CELL_TEXT_BYTES: usize = 256 * 1024;
const MAX_PREVIEW_HTML_BYTES: usize = 512 * 1024;
const VIEWER_TIMEOUT_SECS: u64 = 8;
const MAX_THRIFT_ELEMENTS: u64 = 1024;

const MISSING_FILE_MESSAGE: &str =
    "This Parquet file is not available locally. Its mirrored LFS content has not been downloaded to this hub.";
const STORAGE_READ_MESSAGE: &str =
    "The Parquet file could not be read from storage. Try again later.";

/// Browser query parameters for the pinned dataset preview.
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct ViewerQuery {
    #[serde(default)]
    pub commit: Option<String>,
    #[serde(default)]
    pub file: Option<String>,
    #[serde(default)]
    pub page: Option<u32>,
    #[serde(default)]
    pub config: Option<String>,
    #[serde(default)]
    pub split: Option<String>,
}

pub(crate) struct FileLink {
    pub path: String,
    pub url: String,
    pub selected: bool,
}

pub(crate) struct SplitGroup {
    pub name: String,
    pub files: Vec<FileLink>,
}

pub(crate) struct ConfigGroup {
    pub name: String,
    pub splits: Vec<SplitGroup>,
}

pub(crate) struct ColumnView {
    pub name: String,
    pub type_name: String,
}

pub(crate) struct CellView {
    pub text: String,
    pub null: bool,
    pub truncated: bool,
}

pub(crate) struct RowView {
    pub cells: Vec<CellView>,
}

pub(crate) struct ViewerView {
    pub pinned: Option<String>,
    pub status: &'static str,
    pub status_label: &'static str,
    pub message: Option<String>,
    pub selected_file: Option<String>,
    pub flat_files: Vec<FileLink>,
    pub groups: Vec<ConfigGroup>,
    pub other_files: Vec<FileLink>,
    pub columns: Vec<ColumnView>,
    pub rows: Vec<RowView>,
    pub count_note: Option<String>,
    pub page: u32,
    pub prev_url: Option<String>,
    pub next_url: Option<String>,
}

impl ViewerView {
    fn empty(pinned: Option<String>) -> Self {
        Self {
            pinned,
            status: "no-data",
            status_label: "No data",
            message: None,
            selected_file: None,
            flat_files: Vec::new(),
            groups: Vec::new(),
            other_files: Vec::new(),
            columns: Vec::new(),
            rows: Vec::new(),
            count_note: None,
            page: 1,
            prev_url: None,
            next_url: None,
        }
    }

    fn fail(mut self, err: ViewerError) -> Self {
        self.columns.clear();
        self.rows.clear();
        self.count_note = None;
        self.prev_url = None;
        self.next_url = None;
        match err {
            ViewerError::Missing(message) => {
                self.status = "missing";
                self.status_label = "Missing file";
                self.message = Some(message);
            }
            ViewerError::Unsupported(message) => {
                self.status = "unsupported";
                self.status_label = "Unsupported file";
                self.message = Some(message);
            }
            ViewerError::Read(message) => {
                self.status = "read-error";
                self.status_label = "Read error";
                self.message = Some(message);
            }
        }
        self
    }
}

#[derive(Template)]
#[template(path = "repo-viewer.html")]
struct PreviewFragment<'a> {
    viewer: &'a ViewerView,
}

/// Limit the actual escaped fragment, not just its cell text or input bytes.
pub(crate) fn render_preview(viewer: &ViewerView) -> Result<String, WebError> {
    #[derive(Default)]
    struct LimitedHtml {
        text: String,
        exceeded: bool,
    }
    impl std::fmt::Write for LimitedHtml {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            if text.len() > MAX_PREVIEW_HTML_BYTES - self.text.len() {
                self.exceeded = true;
                return Err(std::fmt::Error);
            }
            self.text.push_str(text);
            Ok(())
        }
    }
    let mut html = LimitedHtml::default();
    let result = (PreviewFragment { viewer }).render_into(&mut html);
    if html.exceeded {
        let fallback = ViewerView::empty(viewer.pinned.clone()).fail(ViewerError::Unsupported(
            "The rendered preview exceeds the 512 KiB limit.".into(),
        ));
        html.text.clear();
        (PreviewFragment { viewer: &fallback })
            .render_into(&mut html)
            .map_err(WebError::internal)?;
    } else {
        result.map_err(WebError::internal)?;
    }
    Ok(html.text)
}

enum ViewerError {
    Missing(String),
    Unsupported(String),
    Read(String),
}

impl ViewerError {
    fn timed_out() -> Self {
        Self::Read("The dataset preview timed out.".into())
    }
}

fn check_deadline(deadline: Instant) -> Result<(), ViewerError> {
    if Instant::now() >= deadline {
        Err(ViewerError::timed_out())
    } else {
        Ok(())
    }
}

async fn on_worker<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, ViewerError> + Send + 'static,
) -> Result<T, ViewerError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| ViewerError::Read("The dataset preview worker failed.".into()))?
}

async fn permitted_job<F: Future + Send + 'static>(
    permit: OwnedSemaphorePermit,
    deadline: Instant,
    job: F,
) -> Result<Result<F::Output, JoinError>, Elapsed>
where
    F::Output: Send + 'static,
{
    // Dropping the waiter detaches the job. Keep capacity until the job has
    // actually finished any Git or Parquet work on the blocking pool.
    timeout_at(
        deadline,
        tokio::spawn(async move {
            let _permit = permit;
            job.await
        }),
    )
    .await
}

enum BuildError {
    Viewer(ViewerError),
    Http(WebError),
}

impl From<ViewerError> for BuildError {
    fn from(err: ViewerError) -> Self {
        Self::Viewer(err)
    }
}

/// Build the dataset preview shown above the card at `commit`.
pub(crate) async fn preview(
    state: &WebState,
    repo: &Repo,
    git: &GitRepo,
    base: &str,
    commit: Option<&str>,
    readme: Option<&str>,
    query: &ViewerQuery,
) -> Result<ViewerView, WebError> {
    if query
        .file
        .as_deref()
        .is_some_and(|s| s.len() > MAX_PATH_BYTES)
        || [&query.config, &query.split].iter().any(|s| {
            s.as_deref()
                .is_some_and(|s| s.is_empty() || s.len() > MAX_SPLIT_NAME_BYTES)
        })
    {
        return Err(WebError(
            StatusCode::BAD_REQUEST,
            "Invalid preview selection.".into(),
        ));
    }
    let Some(commit) = commit else {
        if query.file.is_some() || query.config.is_some() || query.split.is_some() {
            return Err(selection_not_found());
        }
        let mut view = ViewerView::empty(None);
        view.message = Some("No commits yet. There is no dataset revision to preview.".into());
        return Ok(view);
    };
    let pinned = Some(commit.to_owned());
    let Ok(permit) = state.parquet_previews.clone().try_acquire_owned() else {
        return Ok(ViewerView::empty(pinned).fail(ViewerError::Read(
            "The dataset preview is busy. Try again later.".into(),
        )));
    };

    let deadline = Instant::now() + Duration::from_secs(VIEWER_TIMEOUT_SECS);
    let (state, repo, git) = (state.clone(), repo.clone(), git.clone());
    let (base, commit, readme, query) = (
        base.to_owned(),
        commit.to_owned(),
        readme.map(str::to_owned),
        query.clone(),
    );
    let job = async move {
        build_pinned(
            &state,
            &repo,
            &git,
            &base,
            &commit,
            readme.as_deref(),
            &query,
            deadline,
        )
        .await
    };
    match permitted_job(permit, deadline, job).await {
        Ok(Ok(Ok(view))) if Instant::now() < deadline => Ok(view),
        Ok(Ok(Ok(_))) => Ok(ViewerView::empty(pinned).fail(ViewerError::timed_out())),
        Ok(Ok(Err(BuildError::Viewer(err)))) => Ok(ViewerView::empty(pinned).fail(err)),
        Ok(Ok(Err(BuildError::Http(err)))) => Err(err),
        Ok(Err(_)) => Ok(ViewerView::empty(pinned).fail(ViewerError::Read(
            "The dataset preview worker failed.".into(),
        ))),
        Err(_) => Ok(ViewerView::empty(pinned).fail(ViewerError::timed_out())),
    }
}

fn selection_not_found() -> WebError {
    WebError(
        StatusCode::NOT_FOUND,
        "That preview selection is not in this revision.".into(),
    )
}

#[allow(clippy::too_many_arguments)]
async fn build_pinned(
    state: &WebState,
    repo: &Repo,
    git: &GitRepo,
    base: &str,
    commit: &str,
    readme: Option<&str>,
    query: &ViewerQuery,
    deadline: Instant,
) -> Result<ViewerView, BuildError> {
    check_deadline(deadline)?;
    let inventory = git
        .file_oids_at_verified_commit(commit, MAX_TREE_ENTRIES, MAX_TREE_PATH_BYTES)
        .await
        .map_err(|err| match err {
            HfError::BadRequest(_) => ViewerError::Unsupported(
                "This repository tree exceeds the preview discovery limit.".into(),
            ),
            _ => ViewerError::Read("Could not list files in this revision.".into()),
        })?;
    check_deadline(deadline)?;
    let paths: Vec<String> = inventory
        .keys()
        .filter(|path| {
            path.len() > b".parquet".len() && path.to_ascii_lowercase().ends_with(".parquet")
        })
        .cloned()
        .collect();
    let pinned = Some(commit.to_owned());
    if paths.is_empty() {
        if query.file.is_some() || query.config.is_some() || query.split.is_some() {
            return Err(BuildError::Http(selection_not_found()));
        }
        let mut view = ViewerView::empty(pinned);
        view.message = Some("No Parquet files in this revision.".into());
        return Ok(view);
    }
    if paths.len() > MAX_PARQUET_FILES {
        return Ok(ViewerView::empty(pinned).fail(ViewerError::Unsupported(format!(
            "This revision has more than {MAX_PARQUET_FILES} Parquet files; preview is limited to smaller repositories."
        ))));
    }
    if paths.iter().any(|path| path.len() > MAX_PATH_BYTES) {
        return Err(ViewerError::Unsupported(
            "A Parquet path exceeds the preview length limit.".into(),
        )
        .into());
    }
    let readme = readme
        .and_then(frontmatter)
        .filter(|yaml| yaml.len() <= MAX_SPLIT_METADATA_BYTES)
        .map(str::to_owned);
    let (paths, rules, assignments) = on_worker(move || {
        check_deadline(deadline)?;
        let rules = readme.as_deref().map(parse_split_rules).unwrap_or_default();
        let assignments = assign_files(&paths, &rules);
        Ok((paths, rules, assignments))
    })
    .await?;
    check_deadline(deadline)?;
    let selected = paths
        .iter()
        .zip(&assignments)
        .find(|(path, assignment)| {
            if query.file.as_ref().is_some_and(|file| file != *path) {
                return false;
            }
            if query.config.is_none() && query.split.is_none() {
                return true;
            }
            assignment.is_some_and(|idx| {
                let rule = &rules[idx];
                query
                    .config
                    .as_deref()
                    .is_none_or(|config| config == rule.config)
                    && query
                        .split
                        .as_deref()
                        .is_none_or(|split| split == rule.split)
            })
        })
        .map(|(path, _)| path.clone())
        .ok_or_else(|| BuildError::Http(selection_not_found()))?;

    let mut view = ViewerView::empty(pinned);
    view.selected_file = Some(clean_text(&selected));
    build_groups(
        &paths,
        &rules,
        &assignments,
        &selected,
        base,
        commit,
        &mut view,
    );

    check_deadline(deadline)?;
    let entry = git
        .get_entry_at_commit(commit, &selected)
        .await
        .map_err(|_| {
            ViewerError::Read("The selected Parquet file is no longer in this revision.".into())
        })?;
    check_deadline(deadline)?;
    if entry.kind != EntryKind::File || inventory.get(&selected) != Some(&entry.blob_oid) {
        return Ok(view.fail(ViewerError::Read(
            "The selected preview path is not a regular file.".into(),
        )));
    }

    let source = match entry.lfs.as_ref() {
        Some(pointer) => {
            // A repository must claim an LFS oid before we ask the shared store
            // whether it has metadata or bytes for it.
            let claimed = state
                .app
                .hub
                .blob_claimable(&repo.id, pointer.oid())
                .await
                .map_err(|_| ViewerError::Read(STORAGE_READ_MESSAGE.into()))?;
            check_deadline(deadline)?;
            if !claimed {
                return Ok(view.fail(ViewerError::Missing(MISSING_FILE_MESSAGE.into())));
            }
            let actual = match state.app.hub.store.size(pointer.oid()).await {
                Ok(size) => size,
                Err(StoreError::NotFound(_)) => {
                    return Ok(view.fail(ViewerError::Missing(MISSING_FILE_MESSAGE.into())))
                }
                Err(err) => {
                    tracing::warn!(error = %err, "dataset preview storage metadata failed");
                    return Ok(view.fail(ViewerError::Read(STORAGE_READ_MESSAGE.into())));
                }
            };
            if actual != pointer.size() {
                return Ok(view.fail(ViewerError::Read(
                    "The stored LFS object size does not match its pointer.".into(),
                )));
            }
            Source::Blob {
                store: state.app.hub.store.clone(),
                oid: pointer.oid().clone(),
                size: actual,
            }
        }
        None => {
            if entry.size > MAX_REGULAR_PARQUET_BYTES {
                return Ok(view.fail(ViewerError::Unsupported(format!(
                    "This regular Git Parquet file exceeds the {} MiB preview limit.",
                    MAX_REGULAR_PARQUET_BYTES / (1024 * 1024)
                ))));
            }
            let bytes = git
                .read_blob(&entry.blob_oid, Some(MAX_REGULAR_PARQUET_BYTES as usize))
                .await
                .map_err(|_| {
                    ViewerError::Read("The Parquet file could not be read from Git.".into())
                })?;
            if bytes.len() as u64 != entry.size {
                return Ok(view.fail(ViewerError::Read(
                    "The Parquet file changed size while it was being read.".into(),
                )));
            }
            Source::Bytes(Bytes::from(bytes))
        }
    };

    let page = query.page.unwrap_or(1).clamp(1, MAX_PAGE_NUMBER);
    view.page = page;
    let preview = match read_parquet(source, page, deadline).await {
        Ok(preview) => preview,
        Err(err) => return Ok(view.fail(err)),
    };
    apply_preview(&mut view, preview, base, commit, &selected);
    Ok(view)
}

#[allow(clippy::too_many_arguments)]
fn build_groups(
    paths: &[String],
    rules: &[SplitRule],
    assignments: &[Option<usize>],
    selected: &str,
    base: &str,
    commit: &str,
    view: &mut ViewerView,
) {
    let flat = assignments.iter().all(Option::is_none);
    for (path, assignment) in paths.iter().zip(assignments) {
        let file = FileLink {
            path: clean_text(path),
            url: file_page_url(base, commit, path, 1),
            selected: path == selected,
        };
        if flat {
            view.flat_files.push(file);
            continue;
        }
        let Some(rule) = assignment.map(|index| &rules[index]) else {
            view.other_files.push(file);
            continue;
        };
        let config = view
            .groups
            .iter()
            .position(|group| group.name == rule.config)
            .unwrap_or_else(|| {
                view.groups.push(ConfigGroup {
                    name: rule.config.clone(),
                    splits: Vec::new(),
                });
                view.groups.len() - 1
            });
        let splits = &mut view.groups[config].splits;
        let split = splits
            .iter()
            .position(|split| split.name == rule.split)
            .unwrap_or_else(|| {
                splits.push(SplitGroup {
                    name: rule.split.clone(),
                    files: Vec::new(),
                });
                splits.len() - 1
            });
        splits[split].files.push(file);
    }
    for group in &mut view.groups {
        group.name = clean_text(&group.name);
        for split in &mut group.splits {
            split.name = clean_text(&split.name);
        }
    }
}

struct ParsedPreview {
    columns: Vec<ColumnView>,
    rows: Vec<RowView>,
    total_rows: u64,
    offset: u64,
}

fn apply_preview(
    view: &mut ViewerView,
    preview: ParsedPreview,
    base: &str,
    commit: &str,
    selected: &str,
) {
    let page = view.page;
    let rows_on_page = preview.rows.len() as u64;
    let total = preview.total_rows;
    let start = preview.offset;
    let end = start.saturating_add(rows_on_page);
    view.status = "ready";
    view.status_label = "Ready";
    view.columns = preview.columns;
    view.rows = preview.rows;
    view.count_note = Some(if total == 0 {
        "File metadata reports 0 rows".into()
    } else if rows_on_page == 0 {
        format!("File metadata reports {total} rows; no rows on this page")
    } else {
        format!(
            "File metadata reports {total} rows; showing rows {}-{}",
            start.saturating_add(1),
            end
        )
    });
    let last_page = u32::try_from(total.div_ceil(PAGE_ROWS as u64))
        .unwrap_or(1)
        .max(1);
    view.prev_url =
        (page > 1).then(|| file_page_url(base, commit, selected, (page - 1).min(last_page)));
    view.next_url = (total > 0 && end < total)
        .then(|| file_page_url(base, commit, selected, page.saturating_add(1)));
}

fn file_page_url(base: &str, commit: &str, file: &str, page: u32) -> String {
    let mut url = format!(
        "{base}?commit={}&file={}",
        query_encode(commit),
        query_encode(file)
    );
    if page > 1 {
        url.push_str(&format!("&page={page}"));
    }
    url
}

fn query_encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

// ---------------------------------------------------------------------------
// Config / split metadata

#[derive(Clone, Debug, PartialEq, Eq)]
struct SplitRule {
    config: String,
    split: String,
    pattern: String,
}

fn frontmatter(readme: &str) -> Option<&str> {
    let rest = readme.strip_prefix("---")?;
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))?;
    let mut offset = 0usize;
    for line in rest.split_inclusive('\n') {
        let bare = line.trim_end_matches(['\r', '\n']);
        if bare == "---" {
            return Some(&rest[..offset]);
        }
        offset += line.len();
    }
    None
}

fn parse_split_rules(yaml: &str) -> Vec<SplitRule> {
    // No anchors: aliases can expand a small frontmatter into much more data.
    if yaml.len() > MAX_SPLIT_METADATA_BYTES || yaml.contains('&') {
        return Vec::new();
    }
    let Ok(value) = serde_norway::from_str::<serde_json::Value>(yaml) else {
        return Vec::new();
    };
    let Some(configs) = value.get("configs").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut rules = Vec::new();
    for config in configs {
        let Some(config_name) = config.get("config_name").and_then(|v| v.as_str()) else {
            continue;
        };
        if config_name.is_empty() || config_name.len() > MAX_SPLIT_NAME_BYTES {
            continue;
        }
        let Some(entries) = config.get("data_files").and_then(|v| v.as_array()) else {
            continue;
        };
        for entry in entries {
            let Some(split) = entry.get("split").and_then(|v| v.as_str()) else {
                continue;
            };
            if split.is_empty() || split.len() > MAX_SPLIT_NAME_BYTES {
                continue;
            }
            let patterns: Vec<&str> = match entry.get("path") {
                Some(serde_json::Value::String(path)) => vec![path.as_str()],
                Some(serde_json::Value::Array(paths)) => {
                    paths.iter().filter_map(|path| path.as_str()).collect()
                }
                _ => continue,
            };
            for pattern in patterns {
                if rules.len() >= MAX_SPLIT_RULES {
                    return Vec::new();
                }
                let pattern = pattern.strip_prefix("./").unwrap_or(pattern);
                if pattern.is_empty()
                    || pattern.len() > MAX_PATTERN_BYTES
                    || pattern.contains("**")
                    || pattern.contains("://")
                    || pattern
                        .split('/')
                        .any(|part| matches!(part, "" | "." | ".."))
                {
                    continue;
                }
                rules.push(SplitRule {
                    config: config_name.to_owned(),
                    split: split.to_owned(),
                    pattern: pattern.to_owned(),
                });
            }
        }
    }
    rules
}

fn assign_files(paths: &[String], rules: &[SplitRule]) -> Vec<Option<usize>> {
    let mut budget = MAX_MATCH_STEPS;
    let mut assignments = Vec::with_capacity(paths.len());
    for path in paths {
        let mut matched: Option<usize> = None;
        for (idx, rule) in rules.iter().enumerate() {
            match glob_match(&rule.pattern, path, &mut budget) {
                None => return vec![None; paths.len()],
                Some(false) => (),
                Some(true) => {
                    if let Some(prior) = matched {
                        if rule.config != rules[prior].config || rule.split != rules[prior].split {
                            matched = None;
                            break;
                        }
                    } else {
                        matched = Some(idx);
                    }
                }
            }
        }
        assignments.push(matched);
    }
    assignments
}

fn glob_match(pattern: &str, text: &str, budget: &mut usize) -> Option<bool> {
    *budget = budget.checked_sub(pattern.len() + text.len())?;
    let mut parts = text.split('/');
    for pattern in pattern.split('/') {
        let Some(part) = parts.next() else {
            return Some(false);
        };
        if !glob_component(pattern, part, budget)? {
            return Some(false);
        }
    }
    Some(parts.next().is_none())
}

fn glob_component(pattern: &str, text: &str, budget: &mut usize) -> Option<bool> {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star, mut mark) = (None, 0usize);
    while t < text.len() {
        *budget = budget.checked_sub(1)?;
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some(p);
            mark = t;
            p += 1;
        } else if let Some(star_pos) = star {
            p = star_pos + 1;
            mark += 1;
            t = mark;
        } else {
            return Some(false);
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    Some(p == pattern.len())
}

// ---------------------------------------------------------------------------
// Bounded range source

enum Source {
    Blob {
        store: DynBlobStore,
        oid: Oid,
        size: u64,
    },
    Bytes(Bytes),
}

impl Source {
    fn size(&self) -> u64 {
        match self {
            Self::Blob { size, .. } => *size,
            Self::Bytes(bytes) => bytes.len() as u64,
        }
    }
}

struct RangeFetcher {
    source: Source,
    size: u64,
    fetched: u64,
    ranges: usize,
    deadline: Instant,
}

impl RangeFetcher {
    fn new(source: Source, deadline: Instant) -> Self {
        let size = source.size();
        Self {
            source,
            size,
            fetched: 0,
            ranges: 0,
            deadline,
        }
    }

    async fn read(&mut self, start: u64, len: usize) -> Result<Bytes, ViewerError> {
        check_deadline(self.deadline)?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        let end = start.checked_add(len as u64).ok_or_else(|| {
            ViewerError::Read("The Parquet file contains an invalid byte range.".into())
        })?;
        if end > self.size {
            return Err(ViewerError::Read(
                "The Parquet file is truncated or shorter than expected.".into(),
            ));
        }
        if len > MAX_SINGLE_READ_BYTES {
            return Err(ViewerError::Unsupported(format!(
                "A single Parquet range exceeds the {} MiB preview limit.",
                MAX_SINGLE_READ_BYTES / (1024 * 1024)
            )));
        }
        self.fetched += len as u64;
        self.ranges += 1;
        if self.fetched > MAX_TOTAL_READ_BYTES || self.ranges > MAX_RANGE_REQUESTS {
            return Err(ViewerError::Unsupported(
                "The Parquet preview read budget is exhausted.".into(),
            ));
        }
        let bytes = match &self.source {
            Source::Bytes(all) => {
                let start = usize::try_from(start).map_err(|_| {
                    ViewerError::Read("The Parquet file range is too large.".into())
                })?;
                let end = usize::try_from(end).map_err(|_| {
                    ViewerError::Read("The Parquet file range is too large.".into())
                })?;
                all.slice(start..end)
            }
            Source::Blob { store, oid, .. } => {
                let mut reader = store
                    .open_range(oid, start, Some(len as u64))
                    .await
                    .map_err(map_store_error)?;
                check_deadline(self.deadline)?;
                let mut buf = vec![0; len + 1];
                let mut filled = 0;
                // Do not drop an in-flight filesystem read when the browser
                // times out. Stop issuing reads at the next deadline check.
                while filled < buf.len() {
                    let end = buf.len().min(filled + 64 * 1024);
                    let count = reader.read(&mut buf[filled..end]).await.map_err(|err| {
                        tracing::warn!(error = %err, "dataset preview storage read failed");
                        ViewerError::Read(STORAGE_READ_MESSAGE.into())
                    })?;
                    check_deadline(self.deadline)?;
                    if count == 0 {
                        break;
                    }
                    filled += count;
                }
                if filled != len {
                    return Err(ViewerError::Read(
                        "The Parquet file is truncated or changed while reading.".into(),
                    ));
                }
                buf.truncate(filled);
                Bytes::from(buf)
            }
        };
        Ok(bytes)
    }
}

fn map_store_error(err: StoreError) -> ViewerError {
    match err {
        StoreError::NotFound(_) => ViewerError::Missing(MISSING_FILE_MESSAGE.into()),
        _ => {
            tracing::warn!(error = %err, "dataset preview storage read failed");
            ViewerError::Read(STORAGE_READ_MESSAGE.into())
        }
    }
}

// The decoder cannot ask the store for bytes. Its only input is one verified
// row group's immutable chunks; no page indexes and no unvalidated fallback.
struct PreviewChunks {
    file_size: u64,
    chunks: Vec<(u64, Bytes)>,
}

impl PreviewChunks {
    fn suffix(&self, start: u64) -> ParquetResult<Bytes> {
        self.chunks
            .iter()
            .find_map(|(base, bytes)| {
                let offset = usize::try_from(start.checked_sub(*base)?).ok()?;
                (offset < bytes.len()).then(|| bytes.slice(offset..))
            })
            .ok_or_else(|| ParquetError::General("decoder requested an unvalidated range".into()))
    }
}

impl Length for PreviewChunks {
    fn len(&self) -> u64 {
        self.file_size
    }
}

impl ChunkReader for PreviewChunks {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        self.suffix(start).map(Cursor::new)
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let bytes = self.suffix(start)?;
        if length > bytes.len() {
            return Err(ParquetError::General(
                "decoder range crosses a column chunk".into(),
            ));
        }
        Ok(bytes.slice(..length))
    }
}

// ---------------------------------------------------------------------------
// Parquet metadata, limits, and decode

async fn read_parquet(
    source: Source,
    page: u32,
    deadline: Instant,
) -> Result<ParsedPreview, ViewerError> {
    let mut fetcher = RangeFetcher::new(source, deadline);
    if fetcher.size < 12 {
        return Err(ViewerError::Read(
            "The file is too small to be a Parquet file.".into(),
        ));
    }
    let head = fetcher.read(0, 4).await?;
    if head.as_ref() != b"PAR1" {
        return Err(ViewerError::Read(
            "The file does not have a Parquet header.".into(),
        ));
    }
    let tail = fetcher.read(fetcher.size - 8, 8).await?;
    if tail.get(4..8) != Some(b"PAR1".as_slice()) {
        return Err(ViewerError::Read(
            "The file does not have a valid Parquet footer.".into(),
        ));
    }
    let meta_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as u64;
    if meta_len > MAX_FOOTER_BYTES as u64 {
        return Err(ViewerError::Unsupported(format!(
            "The Parquet footer exceeds the {} KiB preview limit.",
            MAX_FOOTER_BYTES / 1024
        )));
    }
    if meta_len == 0 || meta_len + 12 > fetcher.size {
        return Err(ViewerError::Read(
            "The Parquet footer length is invalid.".into(),
        ));
    }
    let footer_start = fetcher.size - 8 - meta_len;
    let footer = fetcher.read(footer_start, meta_len as usize).await?;
    let (arrow_meta, columns) = on_worker(move || {
        check_deadline(deadline)?;
        parse_footer(&footer, footer_start)
    })
    .await?;
    let metadata = arrow_meta.metadata();
    let total_rows = metadata.file_metadata().num_rows() as u64;
    let offset = (page.saturating_sub(1) as u64) * PAGE_ROWS as u64;
    let page_end = (offset + PAGE_ROWS as u64).min(total_rows);
    let mut rows = Vec::with_capacity(PAGE_ROWS);
    let mut payload_bytes = 0;
    let mut decoded_bytes = 0;
    let mut row_group_start = 0;
    for (row_group_index, row_group) in metadata.row_groups().iter().enumerate() {
        check_deadline(deadline)?;
        if row_group_start >= page_end || offset >= total_rows {
            break;
        }
        let row_group_end = row_group_start + row_group.num_rows() as u64;
        if row_group_end <= offset || row_group_end == row_group_start {
            row_group_start = row_group_end;
            continue;
        }
        let take = (page_end.min(row_group_end) - offset.max(row_group_start)) as usize;
        let local_offset = (offset.max(row_group_start) - row_group_start) as usize;
        let mut input = PreviewChunks {
            file_size: fetcher.size,
            chunks: Vec::with_capacity(columns.len()),
        };
        for column in row_group.columns() {
            let (start, len) = chunk_range(column, footer_start)?;
            let chunk = fetcher.read(start, len as usize).await?;
            input.chunks.push((start, chunk));
        }
        let reader_meta = arrow_meta.clone();
        let (mut group_rows, group_decoded, group_text) = on_worker(move || {
            decode_group(
                reader_meta,
                input,
                row_group_index,
                local_offset,
                take,
                decoded_bytes,
                payload_bytes,
                deadline,
            )
        })
        .await?;
        rows.append(&mut group_rows);
        decoded_bytes = group_decoded;
        payload_bytes = group_text;
        row_group_start = row_group_end;
    }
    check_deadline(deadline)?;
    Ok(ParsedPreview {
        columns,
        rows,
        total_rows,
        offset,
    })
}

fn parse_footer(
    footer: &[u8],
    footer_start: u64,
) -> Result<(ArrowReaderMetadata, Vec<ColumnView>), ViewerError> {
    bounded_thrift_footer(footer)?;
    let metadata = ParquetMetaDataReader::decode_metadata(footer)
        .map_err(|err| map_parquet_error(err, "The Parquet footer could not be decoded."))?;
    validate_metadata(&metadata, footer_start)?;
    let options = ArrowReaderOptions::default().with_skip_arrow_metadata(true);
    let arrow_meta = ArrowReaderMetadata::try_new(Arc::new(metadata), options).map_err(|_| {
        ViewerError::Unsupported("This Parquet schema is not supported for preview.".into())
    })?;
    let schema = arrow_meta.schema();
    if schema.fields().is_empty() || schema.fields().len() > MAX_COLUMNS {
        return Err(ViewerError::Unsupported(format!(
            "The Parquet schema has an unsupported number of columns (limit {MAX_COLUMNS})."
        )));
    }
    let mut schema_text_bytes = 0usize;
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields().iter() {
        let name = field.name();
        if name.len() > MAX_COLUMN_NAME_BYTES {
            return Err(ViewerError::Unsupported(
                "A Parquet column name exceeds the preview schema limit.".into(),
            ));
        }
        if !supported_type(field.data_type()) {
            return Err(ViewerError::Unsupported(
                "Column type is not supported for preview.".into(),
            ));
        }
        let type_name = bounded_type_label(field.data_type());
        schema_text_bytes = schema_text_bytes
            .saturating_add(name.len())
            .saturating_add(type_name.len());
        if schema_text_bytes > MAX_SCHEMA_TEXT_BYTES {
            return Err(ViewerError::Unsupported(
                "The Parquet schema exceeds the preview schema limit.".into(),
            ));
        }
        columns.push(ColumnView {
            name: clean_text(name),
            type_name,
        });
    }
    Ok((arrow_meta, columns))
}

#[allow(clippy::too_many_arguments)]
fn decode_group(
    metadata: ArrowReaderMetadata,
    input: PreviewChunks,
    row_group_index: usize,
    local_offset: usize,
    take: usize,
    decoded_bytes: u64,
    mut payload_bytes: usize,
    deadline: Instant,
) -> Result<(Vec<RowView>, u64, usize), ViewerError> {
    check_deadline(deadline)?;
    let row_group = metadata.metadata().row_group(row_group_index);
    let column_count = row_group.num_columns();
    let mut budget = PageBudget {
        request_decoded: decoded_bytes,
        ..PageBudget::default()
    };
    for ((start, chunk), column) in input.chunks.iter().zip(row_group.columns()) {
        scan_chunk_pages(chunk, *start, column, &mut budget, deadline)?;
    }
    check_deadline(deadline)?;
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(input, metadata)
        .with_row_groups(vec![row_group_index])
        .with_batch_size(PAGE_ROWS)
        .with_offset(local_offset)
        .with_limit(take)
        .build()
        .map_err(|err| map_parquet_error(err, "The Parquet row group could not be opened."))?;
    let mut rows = Vec::with_capacity(take);
    for batch in reader {
        check_deadline(deadline)?;
        let batch = batch
            .map_err(|_| ViewerError::Read("The Parquet row group could not be decoded.".into()))?;
        if batch.num_columns() != column_count || rows.len() + batch.num_rows() > take {
            return Err(ViewerError::Read(
                "The Parquet decoder returned an unexpected batch shape.".into(),
            ));
        }
        for row_index in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(column_count);
            for array in batch.columns() {
                let cell = format_cell(array.as_ref(), row_index)?;
                payload_bytes += cell.text.len();
                if payload_bytes > MAX_CELL_TEXT_BYTES {
                    return Err(ViewerError::Unsupported(
                        "Preview cell text exceeds the 256 KiB limit.".into(),
                    ));
                }
                cells.push(cell);
            }
            rows.push(RowView { cells });
        }
    }
    if rows.len() != take {
        return Err(ViewerError::Read(
            "The selected Parquet rows do not match the footer.".into(),
        ));
    }
    Ok((rows, budget.request_decoded, payload_bytes))
}

fn map_parquet_error(_err: ParquetError, message: &'static str) -> ViewerError {
    ViewerError::Read(message.into())
}

fn validate_metadata(metadata: &ParquetMetaData, footer_start: u64) -> Result<(), ViewerError> {
    let file = metadata.file_metadata();
    let leaf_columns = file.schema_descr().num_columns();
    if leaf_columns == 0 || leaf_columns > MAX_COLUMNS {
        return Err(ViewerError::Unsupported(format!(
            "The Parquet schema has an unsupported number of columns (limit {MAX_COLUMNS})."
        )));
    }
    let declared_rows = file.num_rows();
    if declared_rows < 0 {
        return Err(ViewerError::Read(
            "The Parquet footer has an invalid row count.".into(),
        ));
    }
    let declared_rows = declared_rows as u64;
    if declared_rows > MAX_FILE_ROWS {
        return Err(ViewerError::Unsupported(format!(
            "The Parquet file has more rows than the {MAX_FILE_ROWS} row preview limit."
        )));
    }
    if metadata.num_row_groups() > MAX_ROW_GROUPS {
        return Err(ViewerError::Unsupported(format!(
            "The Parquet file has more than {MAX_ROW_GROUPS} row groups."
        )));
    }
    let mut total_rows = 0u64;
    let mut ranges = Vec::new();
    for row_group in metadata.row_groups() {
        let rows = row_group.num_rows();
        if rows <= 0 {
            return Err(ViewerError::Read(
                "A Parquet row group has an invalid row count.".into(),
            ));
        }
        let rows = rows as u64;
        if rows > MAX_ROW_GROUP_ROWS {
            return Err(ViewerError::Unsupported(format!(
                "A Parquet row group has more rows than the {MAX_ROW_GROUP_ROWS} row preview limit."
            )));
        }
        total_rows = total_rows
            .checked_add(rows)
            .ok_or_else(|| ViewerError::Read("The Parquet row count overflows.".into()))?;
        if total_rows > MAX_FILE_ROWS {
            return Err(ViewerError::Unsupported(format!(
                "The Parquet file has more rows than the {MAX_FILE_ROWS} row preview limit."
            )));
        }
        if row_group.num_columns() != leaf_columns {
            return Err(ViewerError::Read(
                "A Parquet row group has an unexpected column count.".into(),
            ));
        }
        let mut compressed_total = 0u64;
        let mut uncompressed_total = 0u64;
        for column in row_group.columns() {
            let descriptor = column.column_descr();
            if descriptor.max_rep_level() != 0
                || descriptor.max_def_level() > 1
                || !matches!(
                    descriptor.physical_type(),
                    PhysicalType::BOOLEAN
                        | PhysicalType::INT32
                        | PhysicalType::INT64
                        | PhysicalType::FLOAT
                        | PhysicalType::DOUBLE
                        | PhysicalType::BYTE_ARRAY
                )
            {
                return Err(ViewerError::Unsupported(
                    "Column type is not supported for preview.".into(),
                ));
            }
            if column.num_values() != rows as i64 {
                return Err(ViewerError::Read(
                    "A flat Parquet column's value count disagrees with its row group.".into(),
                ));
            }
            let (start, len) = chunk_range(column, footer_start)?;
            ranges.push((start, start + len));
            let uncompressed = column.uncompressed_size();
            if uncompressed < 0 {
                return Err(ViewerError::Read(
                    "A Parquet column has an invalid size.".into(),
                ));
            }
            let uncompressed = uncompressed as u64;
            if uncompressed > MAX_COLUMN_CHUNK_UNCOMPRESSED_BYTES {
                return Err(ViewerError::Unsupported(format!(
                    "A Parquet column chunk exceeds the {} MiB decompressed preview limit.",
                    MAX_COLUMN_CHUNK_UNCOMPRESSED_BYTES / (1024 * 1024)
                )));
            }
            compressed_total = compressed_total
                .checked_add(len)
                .ok_or_else(|| ViewerError::Read("The Parquet row group size overflows.".into()))?;
            uncompressed_total = uncompressed_total
                .checked_add(uncompressed)
                .ok_or_else(|| ViewerError::Read("The Parquet row group size overflows.".into()))?;
            if compressed_total > MAX_ROW_GROUP_COMPRESSED_BYTES {
                return Err(ViewerError::Unsupported(format!(
                    "A Parquet row group exceeds the {} MiB compressed preview limit.",
                    MAX_ROW_GROUP_COMPRESSED_BYTES / (1024 * 1024)
                )));
            }
            if uncompressed_total > MAX_ROW_GROUP_DECODE_BYTES {
                return Err(ViewerError::Unsupported(format!(
                    "A Parquet row group exceeds the {} MiB decompressed preview limit.",
                    MAX_ROW_GROUP_DECODE_BYTES / (1024 * 1024)
                )));
            }
        }
    }
    if total_rows != declared_rows {
        return Err(ViewerError::Read(
            "The Parquet footer row count does not match its row groups.".into(),
        ));
    }
    ranges.sort_unstable();
    if ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
        return Err(ViewerError::Read("Parquet column chunks overlap.".into()));
    }
    Ok(())
}

fn chunk_range(column: &ColumnChunkMetaData, footer_start: u64) -> Result<(u64, u64), ViewerError> {
    if column.file_path().is_some() {
        return Err(ViewerError::Unsupported(
            "Parquet column chunks stored in external files are not supported.".into(),
        ));
    }
    if !matches!(
        column.compression(),
        Compression::UNCOMPRESSED | Compression::SNAPPY
    ) {
        return Err(ViewerError::Unsupported(format!(
            "Parquet codec {:?} is not supported for preview.",
            column.compression()
        )));
    }
    let data_offset = column.data_page_offset();
    let dictionary_offset = column.dictionary_page_offset();
    if data_offset < 0
        || dictionary_offset.is_some_and(|offset| offset < 4 || offset >= data_offset)
    {
        return Err(ViewerError::Read(
            "A Parquet column has an invalid page offset.".into(),
        ));
    }
    // Match ColumnChunkMetaData::byte_range exactly.
    let start = dictionary_offset.unwrap_or(data_offset) as u64;
    let compressed = column.compressed_size();
    if compressed <= 0 {
        return Err(ViewerError::Read(
            "A Parquet column has an invalid compressed size.".into(),
        ));
    }
    let len = compressed as u64;
    if len > MAX_COLUMN_CHUNK_COMPRESSED_BYTES {
        return Err(ViewerError::Unsupported(format!(
            "A Parquet column chunk exceeds the {} MiB compressed preview limit.",
            MAX_COLUMN_CHUNK_COMPRESSED_BYTES / (1024 * 1024)
        )));
    }
    let end = start
        .checked_add(len)
        .ok_or_else(|| ViewerError::Read("A Parquet column range overflows.".into()))?;
    if start < 4 || end > footer_start || data_offset as u64 >= end {
        return Err(ViewerError::Read(
            "A Parquet column chunk lies outside the data region.".into(),
        ));
    }
    Ok((start, len))
}

#[derive(Default)]
struct PageBudget {
    pages: usize,
    group_decoded: u64,
    request_decoded: u64,
}

fn bad_page() -> ViewerError {
    ViewerError::Read("The Parquet page metadata or values are inconsistent.".into())
}

fn scan_chunk_pages(
    chunk: &[u8],
    chunk_start: u64,
    column: &ColumnChunkMetaData,
    budget: &mut PageBudget,
    deadline: Instant,
) -> Result<(), ViewerError> {
    let physical_type = column.column_descr().physical_type();
    let optional = column.column_descr().max_def_level() == 1;
    let expected_rows = column.num_values() as usize;
    let mut position = 0;
    let mut pages_in_chunk = 0;
    let mut chunk_decoded = 0;
    let mut dictionary_values = None;
    let mut rows = 0;
    let mut snappy = snap::raw::Decoder::new();
    let mut scratch = Vec::new();
    while position < chunk.len() {
        check_deadline(deadline)?;
        let page_start = chunk_start + position as u64;
        pages_in_chunk += 1;
        budget.pages += 1;
        if pages_in_chunk > MAX_PAGES_PER_CHUNK || budget.pages > MAX_PAGES_PER_ROW_GROUP {
            return Err(ViewerError::Unsupported(
                "A Parquet column chunk or row group exceeds the page count limit.".into(),
            ));
        }
        let (header, consumed) = parse_page_header(&chunk[position..])?;
        let compressed = header.compressed_size as u64;
        let uncompressed = header.uncompressed_size as u64;
        if uncompressed > MAX_PAGE_UNCOMPRESSED_BYTES || compressed > MAX_PAGE_COMPRESSED_BYTES {
            return Err(ViewerError::Unsupported(
                "A Parquet page exceeds the encoded or decoded size limit.".into(),
            ));
        }
        let decoded_size = uncompressed + consumed as u64;
        chunk_decoded += decoded_size;
        budget.group_decoded += decoded_size;
        budget.request_decoded += decoded_size;
        if chunk_decoded > MAX_COLUMN_CHUNK_UNCOMPRESSED_BYTES
            || budget.group_decoded > MAX_ROW_GROUP_DECODE_BYTES
            || budget.request_decoded > MAX_PREVIEW_DECODE_BYTES
        {
            return Err(ViewerError::Unsupported(
                "The Parquet preview exceeds the decompressed size limit.".into(),
            ));
        }
        position += consumed;
        let data_end = position + compressed as usize;
        let encoded = chunk.get(position..data_end).ok_or_else(bad_page)?;
        position = data_end;

        match header.kind {
            PageKind::Dictionary
                if pages_in_chunk != 1
                    || column.dictionary_page_offset() != Some(page_start as i64) =>
            {
                return Err(bad_page())
            }
            PageKind::Dictionary
                if uncompressed as usize > MAX_DICTIONARY_BYTES
                    || header.values > MAX_DICTIONARY_VALUES =>
            {
                return Err(ViewerError::Unsupported(
                    "A Parquet dictionary page exceeds the preview limit.".into(),
                ));
            }
            PageKind::Data { .. }
                if rows == 0 && page_start as i64 != column.data_page_offset() =>
            {
                return Err(bad_page())
            }
            PageKind::Data { .. } if header.values == 0 || header.values > expected_rows - rows => {
                return Err(bad_page())
            }
            _ => (),
        }

        let data = if column.compression() == Compression::SNAPPY {
            let len = snap::raw::decompress_len(encoded).map_err(|_| bad_page())?;
            if len as u64 != uncompressed {
                return Err(bad_page());
            }
            scratch.resize(len, 0);
            if snappy
                .decompress(encoded, &mut scratch)
                .map_err(|_| bad_page())?
                != len
            {
                return Err(bad_page());
            }
            &scratch[..]
        } else {
            if compressed != uncompressed {
                return Err(bad_page());
            }
            encoded
        };
        match header.kind {
            PageKind::Dictionary => {
                if physical_type == PhysicalType::BOOLEAN {
                    return Err(bad_page());
                }
                validate_plain(data, physical_type, header.values, true)?;
                dictionary_values = Some(header.values);
            }
            PageKind::Data { dictionary } => {
                let (values, data) = if optional {
                    let mut prefixed = data;
                    let levels_len = read_u32(&mut prefixed).ok_or_else(bad_page)? as usize;
                    let (levels, values) =
                        prefixed.split_at_checked(levels_len).ok_or_else(bad_page)?;
                    (
                        count_rle(levels, 1, header.values, 2).ok_or_else(bad_page)?,
                        values,
                    )
                } else {
                    (header.values, data)
                };
                if dictionary {
                    let limit = dictionary_values.ok_or_else(bad_page)?;
                    let (&width, indices) = data.split_first().ok_or_else(bad_page)?;
                    if width > 16 || count_rle(indices, width, values, limit).is_none() {
                        return Err(bad_page());
                    }
                } else {
                    validate_plain(data, physical_type, values, false)?;
                }
                rows += header.values;
            }
        }
    }
    if rows != expected_rows || chunk_decoded != column.uncompressed_size() as u64 {
        return Err(bad_page());
    }
    Ok(())
}

fn read_u32(bytes: &mut &[u8]) -> Option<u32> {
    let (prefix, rest) = bytes.split_at_checked(4)?;
    *bytes = rest;
    Some(u32::from_le_bytes(prefix.try_into().ok()?))
}

fn validate_plain(
    mut data: &[u8],
    physical_type: PhysicalType,
    count: usize,
    dictionary: bool,
) -> Result<(), ViewerError> {
    let expected = match physical_type {
        PhysicalType::BOOLEAN => count.div_ceil(8),
        PhysicalType::INT32 | PhysicalType::FLOAT => count * 4,
        PhysicalType::INT64 | PhysicalType::DOUBLE => count * 8,
        PhysicalType::BYTE_ARRAY => {
            for _ in 0..count {
                let length = read_u32(&mut data).ok_or_else(bad_page)? as usize;
                // Arrow materializes dictionary values in the output array.
                // Bound one 25-row batch to 25 × 64 × 4 KiB of copied values.
                if dictionary && length > MAX_DICTIONARY_VALUE_BYTES {
                    return Err(ViewerError::Unsupported(
                        "A Parquet dictionary value exceeds the preview size limit.".into(),
                    ));
                }
                data = data.get(length..).ok_or_else(bad_page)?;
            }
            0
        }
        _ => return Err(bad_page()),
    };
    if data.len() != expected {
        return Err(bad_page());
    }
    Ok(())
}

// Validate the hybrid RLE runs consumed by Arrow, including dictionary bounds.
// Only the last packed run may have fewer than 8 padding values.
fn count_rle(data: &[u8], width: u8, mut values: usize, limit: usize) -> Option<usize> {
    let width = usize::from(width);
    let mut cursor = CompactCursor {
        buf: data,
        position: 0,
    };
    let mut ones = 0usize;
    while values != 0 {
        let header = u32::try_from(cursor.read_varint()?).ok()?;
        let count = (header >> 1) as usize;
        if count == 0 {
            return None;
        }
        if header & 1 == 0 {
            if count > values {
                return None;
            }
            let mut value = 0;
            for i in 0..width.div_ceil(8) {
                value |= usize::from(cursor.read_byte()?) << (i * 8);
            }
            if value >= limit || value >= 1 << width {
                return None;
            }
            if value == 1 {
                ones += count;
            }
            values -= count;
        } else {
            if count > values.div_ceil(8) {
                return None;
            }
            let packed = data.get(cursor.position..cursor.position + count * width)?;
            let actual = (count * 8).min(values);
            let mut bits = 0u32;
            let mut stored = 0;
            let mut bytes = packed.iter();
            for _ in 0..actual {
                while stored < width {
                    bits |= u32::from(*bytes.next()?) << stored;
                    stored += 8;
                }
                let value = (bits & ((1 << width) - 1)) as usize;
                bits >>= width;
                stored -= width;
                if value >= limit {
                    return None;
                }
                if value == 1 {
                    ones += 1;
                }
            }
            cursor.position += packed.len();
            values -= actual;
        }
    }
    (cursor.remaining() == 0).then_some(ones)
}

// ---- Minimal bounded compact-Thrift PageHeader parser ---------------------

struct CompactCursor<'a> {
    buf: &'a [u8],
    position: usize,
}

impl<'a> CompactCursor<'a> {
    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.position)
    }

    fn read_byte(&mut self) -> Option<u8> {
        let byte = *self.buf.get(self.position)?;
        self.position += 1;
        Some(byte)
    }

    fn read_varint(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for shift in (0..=63).step_by(7) {
            let byte = self.read_byte()?;
            if shift == 63 && byte > 1 {
                return None;
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }

    fn read_zigzag_i32(&mut self) -> Option<i32> {
        let raw = self.read_varint()?;
        let value = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
        i32::try_from(value).ok()
    }

    fn read_zigzag_i16(&mut self) -> Option<i16> {
        let raw = self.read_varint()?;
        let value = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
        i16::try_from(value).ok()
    }

    fn skip_bytes(&mut self, len: usize) -> bool {
        match self.position.checked_add(len) {
            Some(end) if end <= self.buf.len() => {
                self.position = end;
                true
            }
            _ => false,
        }
    }

    fn field(&mut self, last: &mut i16) -> Result<Option<(i16, u8)>, ViewerError> {
        let header = self.read_byte().ok_or_else(bad_thrift)?;
        if header == 0 {
            return Ok(None);
        }
        let id = match header >> 4 {
            0 => self.read_zigzag_i16(),
            delta => last.checked_add(i16::from(delta)),
        }
        .ok_or_else(bad_thrift)?;
        // One canonical interpretation for both our scan and the decoder:
        // no duplicate, out-of-order, or invalid field IDs.
        if id <= *last {
            return Err(bad_thrift());
        }
        *last = id;
        Ok(Some((id, header & 0xf)))
    }

    fn list_header(&mut self) -> Option<(u8, u64)> {
        let header = self.read_byte()?;
        let len = match header >> 4 {
            15 => self.read_varint()?,
            len => u64::from(len),
        };
        ((len <= MAX_THRIFT_ELEMENTS) && (len <= self.remaining() as u64))
            .then_some((header & 0xf, len))
    }
}

enum PageKind {
    Data { dictionary: bool },
    Dictionary,
}

struct PageHeaderInfo {
    kind: PageKind,
    uncompressed_size: i32,
    compressed_size: i32,
    values: usize,
}

fn skip_thrift_value(
    cursor: &mut CompactCursor<'_>,
    type_code: u8,
    depth: usize,
    in_container: bool,
) -> bool {
    if depth == 0 {
        return false;
    }
    match type_code {
        0 => false,
        1 | 2 => {
            if in_container {
                matches!(cursor.read_byte(), Some(1 | 2))
            } else {
                true
            }
        }
        3 => cursor.read_byte().is_some(),
        4 => cursor.read_zigzag_i16().is_some(),
        5 => cursor.read_zigzag_i32().is_some(),
        6 => cursor.read_varint().is_some(),
        7 => cursor.skip_bytes(8),
        8 => {
            let Some(len) = cursor.read_varint() else {
                return false;
            };
            let Ok(len) = usize::try_from(len) else {
                return false;
            };
            cursor.skip_bytes(len)
        }
        9 | 10 => {
            let Some((element_type, size)) = cursor.list_header() else {
                return false;
            };
            for _ in 0..size {
                if !skip_thrift_value(cursor, element_type, depth - 1, true) {
                    return false;
                }
            }
            true
        }
        11 => {
            let Some(size) = cursor.read_varint() else {
                return false;
            };
            if size == 0 {
                return true;
            }
            if size > MAX_THRIFT_ELEMENTS / 2 || size > cursor.remaining() as u64 {
                return false;
            }
            let Some(types) = cursor.read_byte() else {
                return false;
            };
            let key_type = types >> 4;
            let value_type = types & 0x0f;
            for _ in 0..size {
                if !skip_thrift_value(cursor, key_type, depth - 1, true)
                    || !skip_thrift_value(cursor, value_type, depth - 1, true)
                {
                    return false;
                }
            }
            true
        }
        12 => {
            let mut last_field_id = 0i16;
            loop {
                let field_type = match cursor.field(&mut last_field_id) {
                    Ok(Some((_, field_type))) => field_type,
                    Ok(None) => return true,
                    Err(_) => return false,
                };
                if !skip_thrift_value(cursor, field_type, depth - 1, false) {
                    return false;
                }
            }
        }
        _ => false,
    }
}

fn bad_thrift() -> ViewerError {
    ViewerError::Read("The Parquet Thrift metadata is malformed.".into())
}

fn expect_thrift(found: u8, expected: u8) -> Result<(), ViewerError> {
    if found != expected {
        return Err(bad_thrift());
    }
    Ok(())
}

fn skip_field(cursor: &mut CompactCursor<'_>, field_type: u8) -> Result<(), ViewerError> {
    if !skip_thrift_value(cursor, field_type, 16, false) {
        return Err(bad_thrift());
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum FooterStruct {
    Group,
    Chunk,
    Column,
    SizeStatistics,
}

fn check_list(
    cursor: &mut CompactCursor<'_>,
    field_type: u8,
    item: u8,
    limit: usize,
) -> Result<usize, ViewerError> {
    expect_thrift(field_type, 9)?;
    let (item_type, count) = cursor.list_header().ok_or_else(bad_thrift)?;
    if count != 0 {
        expect_thrift(item_type, item)?;
    }
    if count as usize > limit {
        return Err(ViewerError::Unsupported(
            "The Parquet footer exceeds its columns, row groups or metadata limit.".into(),
        ));
    }
    Ok(count as usize)
}

// Parquet's footer decoder reads some known fields by ID without checking the
// wire type. Check those layouts as well as generic Thrift bounds so a skip
// here cannot be interpreted as a large allocation or recursion there.
fn bounded_thrift_footer(footer: &[u8]) -> Result<(), ViewerError> {
    let mut cursor = CompactCursor {
        buf: footer,
        position: 0,
    };
    let mut last = 0;
    while let Some((id, kind)) = cursor.field(&mut last)? {
        match id {
            1 | 3 | 6 => {
                expect_thrift(
                    kind,
                    match id {
                        1 => 5,
                        3 => 6,
                        _ => 8,
                    },
                )?;
                skip_field(&mut cursor, kind)?;
            }
            2 => {
                let count = check_list(&mut cursor, kind, 12, MAX_COLUMNS + 1)?;
                if count <= 1 {
                    return Err(bad_thrift());
                }
                for index in 0..count {
                    scan_schema_element(&mut cursor, (index == 0).then_some(count - 1))?;
                }
            }
            4 => {
                let count = check_list(&mut cursor, kind, 12, MAX_ROW_GROUPS)?;
                for _ in 0..count {
                    scan_footer_struct(&mut cursor, FooterStruct::Group)?;
                }
            }
            5 | 7 => {
                let count = check_list(
                    &mut cursor,
                    kind,
                    12,
                    if id == 5 { 128 } else { MAX_COLUMNS },
                )?;
                for _ in 0..count {
                    skip_field(&mut cursor, 12)?;
                }
            }
            8 | 9 => {
                return Err(ViewerError::Unsupported(
                    "Encrypted Parquet is not supported for preview.".into(),
                ))
            }
            _ => skip_field(&mut cursor, kind)?,
        }
    }
    if cursor.remaining() != 0 {
        return Err(bad_thrift());
    }
    Ok(())
}

fn scan_schema_element(
    cursor: &mut CompactCursor<'_>,
    root_children: Option<usize>,
) -> Result<(), ViewerError> {
    let mut last = 0;
    let mut has_type = false;
    let mut children = 0;
    while let Some((id, kind)) = cursor.field(&mut last)? {
        match id {
            1..=3 | 6..=9 => {
                expect_thrift(kind, 5)?;
                has_type |= id == 1;
                skip_field(cursor, kind)?;
            }
            4 => {
                expect_thrift(kind, 8)?;
                let len = usize::try_from(cursor.read_varint().ok_or_else(bad_thrift)?)
                    .map_err(|_| bad_thrift())?;
                if len > MAX_COLUMN_NAME_BYTES {
                    return Err(ViewerError::Unsupported(
                        "A Parquet column name exceeds the preview schema limit.".into(),
                    ));
                }
                if !cursor.skip_bytes(len) {
                    return Err(bad_thrift());
                }
            }
            5 => {
                expect_thrift(kind, 5)?;
                children = cursor.read_zigzag_i32().ok_or_else(bad_thrift)?;
            }
            10 => {
                expect_thrift(kind, 12)?;
                skip_field(cursor, kind)?;
            }
            _ => skip_field(cursor, kind)?,
        }
    }
    if has_type != root_children.is_none() || children != root_children.unwrap_or(0) as i32 {
        return Err(ViewerError::Unsupported(
            "Only flat Parquet schemas are supported for preview.".into(),
        ));
    }
    Ok(())
}

fn scan_footer_struct(
    cursor: &mut CompactCursor<'_>,
    structure: FooterStruct,
) -> Result<(), ViewerError> {
    use FooterStruct::*;
    let mut last = 0;
    while let Some((id, kind)) = cursor.field(&mut last)? {
        match (structure, id) {
            (Group, 1) => {
                let count = check_list(cursor, kind, 12, MAX_COLUMNS)?;
                for _ in 0..count {
                    scan_footer_struct(cursor, Chunk)?;
                }
            }
            (Chunk, 3) | (Column, 16) => {
                expect_thrift(kind, 12)?;
                scan_footer_struct(
                    cursor,
                    if matches!(structure, Chunk) {
                        Column
                    } else {
                        SizeStatistics
                    },
                )?;
            }
            (Group, 4) | (Column, 13) => {
                let count = check_list(cursor, kind, 12, MAX_COLUMNS)?;
                for _ in 0..count {
                    skip_field(cursor, 12)?;
                }
            }
            (Column, 2) | (SizeStatistics, 2 | 3) => {
                let elem = if matches!(structure, Column) { 5 } else { 6 };
                let count = check_list(cursor, kind, elem, MAX_COLUMNS)?;
                for _ in 0..count {
                    skip_field(cursor, elem)?;
                }
            }
            (Chunk, 1 | 8 | 9) | (Column, 17) => {
                return Err(ViewerError::Unsupported(
                    "External, encrypted, or geospatial Parquet metadata is not supported.".into(),
                ))
            }
            _ => {
                let expected = match (structure, id) {
                    (Group, 2 | 3 | 5 | 6)
                    | (Chunk, 2 | 4 | 6)
                    | (Column, 5..=7 | 9..=11 | 14)
                    | (SizeStatistics, 1) => 6,
                    (Group, 7) => 4,
                    (Chunk, 5 | 7) | (Column, 1 | 4 | 15) => 5,
                    (Column, 12) => 12,
                    _ => kind,
                };
                expect_thrift(kind, expected)?;
                skip_field(cursor, kind)?;
            }
        }
    }
    Ok(())
}

fn parse_page_header(slice: &[u8]) -> Result<(PageHeaderInfo, usize), ViewerError> {
    let mut cursor = CompactCursor {
        buf: &slice[..slice.len().min(MAX_PAGE_HEADER_BYTES)],
        position: 0,
    };
    let mut last = 0;
    let mut sizes = [-1; 3];
    let mut body = None;
    while let Some((id, kind)) = cursor.field(&mut last)? {
        match id {
            1..=4 => {
                expect_thrift(kind, 5)?;
                let value = cursor.read_zigzag_i32().ok_or_else(bad_thrift)?;
                if id < 4 {
                    sizes[id as usize - 1] = value;
                }
            }
            5 | 7 => {
                if body.is_some() {
                    return Err(bad_page());
                }
                expect_thrift(kind, 12)?;
                body = Some(page_fields(&mut cursor, id == 7)?);
            }
            6 | 8 => {
                return Err(ViewerError::Unsupported(
                    "Only Parquet V1 data and dictionary pages are supported.".into(),
                ))
            }
            _ => skip_field(&mut cursor, kind)?,
        }
    }
    let [page_type, uncompressed_size, compressed_size] = sizes;
    let (kind, values) = body.ok_or_else(bad_page)?;
    if uncompressed_size < 0
        || compressed_size < 0
        || !matches!(
            (&kind, page_type),
            (PageKind::Data { .. }, 0) | (PageKind::Dictionary, 2)
        )
    {
        return Err(bad_page());
    }
    Ok((
        PageHeaderInfo {
            kind,
            uncompressed_size,
            compressed_size,
            values,
        },
        cursor.position,
    ))
}

fn page_fields(
    cursor: &mut CompactCursor<'_>,
    dictionary: bool,
) -> Result<(PageKind, usize), ViewerError> {
    let mut last = 0;
    let mut fields = [-1; 4];
    while let Some((id, kind)) = cursor.field(&mut last)? {
        if id <= if dictionary { 2 } else { 4 } {
            expect_thrift(kind, 5)?;
            fields[id as usize - 1] = cursor.read_zigzag_i32().ok_or_else(bad_thrift)?;
        } else {
            if dictionary && id == 3 && !matches!(kind, 1 | 2) {
                return Err(bad_thrift());
            }
            if !dictionary && id == 5 {
                expect_thrift(kind, 12)?;
            }
            skip_field(cursor, kind)?;
        }
    }
    let [values, encoding, definition, repetition] = fields;
    let values = usize::try_from(values).map_err(|_| bad_page())?;
    let kind = if dictionary && matches!(encoding, 0 | 2) {
        PageKind::Dictionary
    } else if !dictionary && matches!(encoding, 0 | 2 | 8) && definition == 3 && repetition == 3 {
        PageKind::Data {
            dictionary: encoding != 0,
        }
    } else {
        return Err(ViewerError::Unsupported(
            "This Parquet page encoding is not supported for preview.".into(),
        ));
    };
    Ok((kind, values))
}

// ---------------------------------------------------------------------------
// Typed Arrow cell formatting

fn supported_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(
                arrow_schema::TimeUnit::Second
                    | arrow_schema::TimeUnit::Millisecond
                    | arrow_schema::TimeUnit::Microsecond
                    | arrow_schema::TimeUnit::Nanosecond,
                _
            )
    )
}

fn bounded_type_label(data_type: &DataType) -> String {
    let label = format!("{data_type:?}");
    let (prefix, _) = truncate_utf8(&label, 128);
    clean_text(prefix)
}

fn downcast<T: Array + 'static>(array: &dyn Array) -> Result<&T, ViewerError> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        ViewerError::Read("The Parquet decoder returned an unexpected array type.".into())
    })
}

fn format_cell(array: &dyn Array, row: usize) -> Result<CellView, ViewerError> {
    if array.is_null(row) {
        return Ok(CellView {
            text: String::new(),
            null: true,
            truncated: false,
        });
    }
    let (text, truncated) = match array.data_type() {
        DataType::Boolean => (
            downcast::<BooleanArray>(array)?.value(row).to_string(),
            false,
        ),
        DataType::Int8 => (downcast::<Int8Array>(array)?.value(row).to_string(), false),
        DataType::Int16 => (downcast::<Int16Array>(array)?.value(row).to_string(), false),
        DataType::Int32 => (downcast::<Int32Array>(array)?.value(row).to_string(), false),
        DataType::Int64 => (downcast::<Int64Array>(array)?.value(row).to_string(), false),
        DataType::UInt8 => (downcast::<UInt8Array>(array)?.value(row).to_string(), false),
        DataType::UInt16 => (
            downcast::<UInt16Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::UInt32 => (
            downcast::<UInt32Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::UInt64 => (
            downcast::<UInt64Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::Float32 => (
            downcast::<Float32Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::Float64 => (
            downcast::<Float64Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::Utf8 => {
            let value = downcast::<StringArray>(array)?.value(row);
            bounded_cell(value)
        }
        DataType::LargeUtf8 => {
            let value = downcast::<LargeStringArray>(array)?.value(row);
            bounded_cell(value)
        }
        DataType::Binary => {
            let value = downcast::<BinaryArray>(array)?.value(row);
            format_binary(value)
        }
        DataType::LargeBinary => {
            let value = downcast::<LargeBinaryArray>(array)?.value(row);
            format_binary(value)
        }
        DataType::Date32 => (
            downcast::<Date32Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::Date64 => (
            downcast::<Date64Array>(array)?.value(row).to_string(),
            false,
        ),
        DataType::Timestamp(arrow_schema::TimeUnit::Second, _) => (
            downcast::<TimestampSecondArray>(array)?
                .value(row)
                .to_string(),
            false,
        ),
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => (
            downcast::<TimestampMillisecondArray>(array)?
                .value(row)
                .to_string(),
            false,
        ),
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => (
            downcast::<TimestampMicrosecondArray>(array)?
                .value(row)
                .to_string(),
            false,
        ),
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => (
            downcast::<TimestampNanosecondArray>(array)?
                .value(row)
                .to_string(),
            false,
        ),
        _ => {
            return Err(ViewerError::Read(
                "The Parquet decoder produced an unsupported value type.".into(),
            ))
        }
    };
    Ok(CellView {
        text,
        null: false,
        truncated,
    })
}

fn bounded_cell(value: &str) -> (String, bool) {
    let (prefix, truncated) = truncate_utf8(value, MAX_CELL_BYTES);
    (clean_text(prefix), truncated)
}

fn clean_text(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if (ch.is_control() && ch != '\n' && ch != '\t')
                || matches!(ch, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
            {
                ' '
            } else {
                ch
            }
        })
        .collect()
}

fn truncate_utf8(value: &str, max_bytes: usize) -> (&str, bool) {
    if value.len() <= max_bytes {
        return (value, false);
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    (&value[..end], true)
}

fn format_binary(bytes: &[u8]) -> (String, bool) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let max_bytes = MAX_CELL_BYTES / 2;
    let take = bytes.len().min(max_bytes);
    let mut out = String::with_capacity(take * 2);
    for &byte in &bytes[..take] {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    (out, bytes.len() > take)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_config_split_metadata_and_falls_back_on_invalid_yaml() {
        let readme = "---\nconfigs:\n- config_name: tiny\n  data_files:\n  - split: train\n    path: data/train-*.parquet\n  - split: test\n    path:\n    - data/test.parquet\n---\n# Hi\n";
        let rules = parse_split_rules(frontmatter(readme).unwrap());
        assert_eq!(
            rules,
            vec![
                SplitRule {
                    config: "tiny".into(),
                    split: "train".into(),
                    pattern: "data/train-*.parquet".into(),
                },
                SplitRule {
                    config: "tiny".into(),
                    split: "test".into(),
                    pattern: "data/test.parquet".into(),
                },
            ]
        );
        let paths = vec![
            "data/train-000.parquet".to_owned(),
            "data/test.parquet".to_owned(),
            "other.parquet".to_owned(),
        ];
        assert_eq!(assign_files(&paths, &rules), vec![Some(0), Some(1), None]);
        assert!(parse_split_rules("configs: [unterminated").is_empty());
        assert!(parse_split_rules("configs: &anchor []").is_empty());
        assert!(frontmatter("# no frontmatter").is_none());
        let mut conflicting = rules;
        conflicting.push(SplitRule {
            config: "tiny".into(),
            split: "other".into(),
            pattern: "data/*.parquet".into(),
        });
        assert_eq!(assign_files(&paths, &conflicting), vec![None, None, None]);
    }

    #[test]
    fn glob_matching_is_bounded_and_literal() {
        let mut budget = MAX_MATCH_STEPS;
        assert_eq!(
            glob_match("data/*.parquet", "data/a.parquet", &mut budget),
            Some(true)
        );
        assert_eq!(
            glob_match("data/??-*.parquet", "data/01-a.parquet", &mut budget),
            Some(true)
        );
        assert_eq!(
            glob_match("data/*.parquet", "other/a.parquet", &mut budget),
            Some(false)
        );
        assert_eq!(
            glob_match("data/*.parquet", "data/nested/a.parquet", &mut budget),
            Some(false)
        );
        assert_eq!(glob_match("*", "a", &mut 1), None);
    }

    #[test]
    fn page_header_parser_rejects_truncated_or_oversized_headers() {
        // V1 data page with two plain values and RLE levels.
        let bytes = [
            0x15, 0, 0x15, 14, 0x15, 10, 0x2c, 0x15, 4, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0,
        ];
        let (header, consumed) = parse_page_header(&bytes).ok().unwrap();
        assert_eq!(consumed, bytes.len());
        assert!(matches!(header.kind, PageKind::Data { dictionary: false }));
        assert_eq!(header.values, 2);
        assert_eq!(header.uncompressed_size, 7);
        assert_eq!(header.compressed_size, 5);
        assert!(parse_page_header(&bytes[..bytes.len() - 1]).is_err());
        assert!(parse_page_header(&vec![0x15; MAX_PAGE_HEADER_BYTES + 8]).is_err());
    }

    #[test]
    fn verifies_packed_and_repeated_definition_levels() {
        let levels = [0b0000_0011, 0b0001_0011];
        assert_eq!(count_rle(&levels, 1, 6, 2), Some(3));
        assert_eq!(count_rle(&[12, 1], 1, 6, 2), Some(6));
        assert_eq!(count_rle(&levels[..1], 1, 6, 2), None);
        assert_eq!(count_rle(&[], 1, 0, 2), Some(0));
    }

    #[tokio::test]
    async fn timed_out_waiter_keeps_worker_capacity() {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = semaphore.clone().try_acquire_owned().unwrap();
        let (finish, held) = tokio::sync::oneshot::channel::<()>();
        let result = permitted_job(
            permit,
            Instant::now() + Duration::from_millis(10),
            async move {
                let _ = held.await;
            },
        )
        .await;
        assert!(result.is_err());
        assert!(semaphore.clone().try_acquire_owned().is_err());
        finish.send(()).unwrap();
        let _permit = tokio::time::timeout(Duration::from_secs(1), semaphore.acquire())
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn cells_are_bounded_and_control_characters_are_neutralized() {
        let (text, truncated) = bounded_cell(&"x".repeat(MAX_CELL_BYTES + 10));
        assert!(truncated);
        assert_eq!(text.len(), MAX_CELL_BYTES);
        let (text, truncated) = bounded_cell("a\0b\u{202e}c");
        assert!(!truncated);
        assert_eq!(text, "a b c");
    }
}
