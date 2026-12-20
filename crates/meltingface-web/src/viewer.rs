//! Bounded, read-only Parquet dataset previews.
//!
//! The viewer only reads paths that exist in a resolved Git tree at a pinned
//! commit, and LFS content through the configured [`BlobStore`] using bounded
//! range requests. It never consults upstream URLs or dataset scripts.

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::DataType;
use axum::http::StatusCode;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use meltingface_core::HfError;
use meltingface_db::Repo;
use meltingface_git::{EntryKind, GitRepo};
use meltingface_store::{BlobStore, DynBlobStore, Oid, StoreError};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::basic::Compression;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::time::timeout;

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
const MAX_PAGES_PER_CHUNK: usize = 4096;
const MAX_PAGES_PER_ROW_GROUP: usize = 8192;
const MAX_SINGLE_READ_BYTES: usize = 16 * 1024 * 1024;
const MAX_TOTAL_READ_BYTES: u64 = 64 * 1024 * 1024;
const MAX_REGULAR_PARQUET_BYTES: u64 = 16 * 1024 * 1024;
const MAX_TREE_ENTRIES: usize = 5000;
const MAX_TREE_PATH_BYTES: usize = 256 * 1024;
const MAX_PARQUET_FILES: usize = 100;
const MAX_SPLIT_METADATA_BYTES: usize = 64 * 1024;
const MAX_SPLIT_RULES: usize = 512;
const MAX_SPLIT_NAME_BYTES: usize = 256;
const MAX_PATTERN_BYTES: usize = 512;
const PAGE_ROWS: usize = 25;
const MAX_PAGE_NUMBER: u32 = 100_000;
const MAX_CELL_BYTES: usize = 256;
const MAX_COLUMN_NAME_BYTES: usize = 256;
const MAX_SCHEMA_TEXT_BYTES: usize = 64 * 1024;
const MAX_PAYLOAD_BYTES: usize = 512 * 1024;
const VIEWER_TIMEOUT_SECS: u64 = 8;
const MAX_THRIFT_ELEMENTS: u64 = 65_536;

const MISSING_FILE_MESSAGE: &str =
    "This Parquet file is not available locally. Its mirrored LFS content has not been downloaded to this hub.";
const STORAGE_READ_MESSAGE: &str =
    "The Parquet file could not be read from storage. Try again later.";

/// Browser query parameters for the pinned dataset preview.
#[derive(Debug, Default, Deserialize)]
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

#[derive(Clone)]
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

enum ViewerError {
    Missing(String),
    Unsupported(String),
    Read(String),
}

impl ViewerError {
    fn message(self) -> String {
        match self {
            Self::Missing(message) | Self::Unsupported(message) | Self::Read(message) => message,
        }
    }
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
    let Some(commit) = commit else {
        let mut view = ViewerView::empty(None);
        view.status = "no-data";
        view.status_label = "No data";
        view.message = Some("No commits yet. There is no dataset revision to preview.".into());
        return Ok(view);
    };
    let pinned = Some(commit.to_owned());
    let deadline = Duration::from_secs(VIEWER_TIMEOUT_SECS);
    let permit = match timeout(deadline, state.parquet_previews.clone().acquire_owned()).await {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => {
            return Ok(ViewerView::empty(pinned).fail(ViewerError::Read(
                "The preview worker is unavailable.".into(),
            )))
        }
        Err(_) => {
            return Ok(ViewerView::empty(pinned).fail(ViewerError::Read(
                "The dataset preview timed out while waiting for a worker.".into(),
            )))
        }
    };
    let job = build_pinned(state, repo, git, base, commit, readme, query);
    let outcome = timeout(deadline, job).await;
    drop(permit);
    match outcome {
        Ok(Ok(view)) => Ok(view),
        Ok(Err(BuildError::Viewer(err))) => {
            Ok(ViewerView::empty(Some(commit.to_owned())).fail(err))
        }
        Ok(Err(BuildError::Http(err))) => Err(err),
        Err(_) => Ok(ViewerView::empty(Some(commit.to_owned()))
            .fail(ViewerError::Read("The dataset preview timed out.".into()))),
    }
}

async fn build_pinned(
    state: &WebState,
    repo: &Repo,
    git: &GitRepo,
    base: &str,
    commit: &str,
    readme: Option<&str>,
    query: &ViewerQuery,
) -> Result<ViewerView, BuildError> {
    let inventory = git
        .file_oids_at_commit(commit, MAX_TREE_ENTRIES, MAX_TREE_PATH_BYTES)
        .await
        .map_err(|err| match err {
            HfError::BadRequest(_) => ViewerError::Unsupported(
                "This repository tree exceeds the preview discovery limit.".into(),
            ),
            _ => ViewerError::Read("Could not list files in this revision.".into()),
        })?;
    let paths: Vec<String> = inventory
        .keys()
        .filter(|path| {
            path.len() > b".parquet".len() && path.to_ascii_lowercase().ends_with(".parquet")
        })
        .cloned()
        .collect();
    let pinned = Some(commit.to_owned());
    if paths.is_empty() {
        let mut view = ViewerView::empty(pinned);
        view.message = Some("No Parquet files in this revision.".into());
        return Ok(view);
    }
    if paths.len() > MAX_PARQUET_FILES {
        return Ok(ViewerView::empty(pinned).fail(ViewerError::Unsupported(format!(
            "This revision has more than {MAX_PARQUET_FILES} Parquet files; preview is limited to smaller repositories."
        ))));
    }

    let rules = parse_split_rules(readme);
    let assignments = assign_files(&paths, &rules);
    let selected = if let Some(file) = query.file.as_deref() {
        if paths.iter().any(|path| path == file) {
            file.to_owned()
        } else {
            return Err(BuildError::Http(WebError(
                StatusCode::NOT_FOUND,
                "That preview file is not in this revision.".into(),
            )));
        }
    } else if query.config.is_some() || query.split.is_some() {
        paths
            .iter()
            .zip(assignments.iter())
            .find_map(|(path, index)| {
                let rule = rules.get(index.unwrap_or(usize::MAX))?;
                (query
                    .config
                    .as_deref()
                    .is_none_or(|config| config == rule.config)
                    && query
                        .split
                        .as_deref()
                        .is_none_or(|split| split == rule.split))
                .then(|| path.clone())
            })
            .ok_or_else(|| {
                BuildError::Http(WebError(
                    StatusCode::NOT_FOUND,
                    "That preview file is not in this revision.".into(),
                ))
            })?
    } else {
        paths[0].clone()
    };

    let mut view = ViewerView::empty(pinned);
    view.selected_file = Some(selected.clone());
    let links = |paths: &[String], selected: &str| -> Vec<FileLink> {
        paths
            .iter()
            .map(|path| FileLink {
                path: path.clone(),
                url: file_page_url(base, commit, path, 1),
                selected: path == selected,
            })
            .collect()
    };
    let flat = links(&paths, &selected);
    build_groups(
        &paths,
        &rules,
        &assignments,
        &selected,
        base,
        commit,
        &mut view,
        &flat,
    );

    let entry = git.get_entry(commit, &selected).await.map_err(|_| {
        ViewerError::Read("The selected Parquet file is no longer in this revision.".into())
    })?;
    if entry.kind != EntryKind::File {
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
    let preview = match read_parquet(source, page).await {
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
    flat: &[FileLink],
) {
    let mut groups: Vec<ConfigGroup> = Vec::new();
    let mut matched_any = false;
    for (index, rule) in rules.iter().enumerate() {
        let files: Vec<FileLink> = paths
            .iter()
            .zip(assignments.iter())
            .filter(|(_, assigned)| **assigned == Some(index))
            .map(|(path, _)| FileLink {
                path: path.clone(),
                url: file_page_url(base, commit, path, 1),
                selected: path == selected,
            })
            .collect();
        if files.is_empty() {
            continue;
        }
        matched_any = true;
        let group = if let Some(group) = groups.iter_mut().find(|g| g.name == rule.config) {
            group
        } else {
            groups.push(ConfigGroup {
                name: rule.config.clone(),
                splits: Vec::new(),
            });
            groups.last_mut().expect("group was just pushed")
        };
        group.splits.push(SplitGroup {
            name: rule.split.clone(),
            files,
        });
    }
    if !matched_any {
        // Metadata did not explicitly map any real file: offer path selection.
        view.flat_files = flat.to_vec();
        return;
    }
    view.other_files = paths
        .iter()
        .zip(assignments.iter())
        .filter(|(_, assigned)| assigned.is_none())
        .map(|(path, _)| FileLink {
            path: path.clone(),
            url: file_page_url(base, commit, path, 1),
            selected: path == selected,
        })
        .collect();
    view.groups = groups;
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
        "0 total rows in this file".into()
    } else if rows_on_page == 0 {
        format!("{total} total rows in this file; no rows on this page")
    } else {
        format!(
            "{total} total rows in this file; showing rows {}-{}",
            start.saturating_add(1),
            end
        )
    });
    view.prev_url = (page > 1).then(|| file_page_url(base, commit, selected, page - 1));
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

fn parse_split_rules(readme: Option<&str>) -> Vec<SplitRule> {
    let Some(yaml) = readme.and_then(frontmatter) else {
        return Vec::new();
    };
    if yaml.len() > MAX_SPLIT_METADATA_BYTES {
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
                    return rules;
                }
                let pattern = pattern.strip_prefix("./").unwrap_or(pattern);
                if pattern.is_empty() || pattern.len() > MAX_PATTERN_BYTES {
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
    paths
        .iter()
        .map(|path| {
            rules
                .iter()
                .position(|rule| glob_match(&rule.pattern, path))
        })
        .collect()
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star, mut mark) = (None, 0usize);
    while t < text.len() {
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
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

// ---------------------------------------------------------------------------
// Bounded range source

#[derive(Clone)]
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
    cache: Arc<Mutex<Vec<(u64, Bytes)>>>,
    fetched: Arc<AtomicU64>,
}

impl RangeFetcher {
    fn new(source: Source, fetched: Arc<AtomicU64>, cache: Arc<Mutex<Vec<(u64, Bytes)>>>) -> Self {
        let size = source.size();
        Self {
            source,
            size,
            cache,
            fetched,
        }
    }

    fn cached(&self, start: u64, len: usize) -> Option<Bytes> {
        if len == 0 {
            return Some(Bytes::new());
        }
        let end = start.checked_add(len as u64)?;
        let cache = self.cache.lock().ok()?;
        for (base, bytes) in cache.iter() {
            let base_end = base.checked_add(bytes.len() as u64)?;
            if start >= *base && end <= base_end {
                let offset = (start - *base) as usize;
                return Some(bytes.slice(offset..offset + len));
            }
        }
        None
    }

    async fn read(&mut self, start: u64, len: usize) -> Result<Bytes, ViewerError> {
        if let Some(bytes) = self.cached(start, len) {
            return Ok(bytes);
        }
        self.fetch_source(start, len).await
    }

    async fn cache_chunk(&mut self, start: u64, len: usize) -> Result<Bytes, ViewerError> {
        let bytes = self.fetch_source(start, len).await?;
        if let Ok(mut cache) = self.cache.lock() {
            cache.push((start, bytes.clone()));
        }
        Ok(bytes)
    }

    async fn fetch_source(&mut self, start: u64, len: usize) -> Result<Bytes, ViewerError> {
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
        let mut current = self.fetched.load(Ordering::Relaxed);
        loop {
            let next_total = current.checked_add(len as u64).ok_or_else(|| {
                ViewerError::Unsupported("The Parquet preview read budget is exhausted.".into())
            })?;
            if next_total > MAX_TOTAL_READ_BYTES {
                return Err(ViewerError::Unsupported(format!(
                    "The Parquet preview exceeds the {} MiB read limit.",
                    MAX_TOTAL_READ_BYTES / (1024 * 1024)
                )));
            }
            match self.fetched.compare_exchange(
                current,
                next_total,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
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
                let mut buf = Vec::with_capacity(len);
                reader
                    .take(len as u64 + 1)
                    .read_to_end(&mut buf)
                    .await
                    .map_err(|err| {
                        tracing::warn!(error = %err, "dataset preview storage read failed");
                        ViewerError::Read(STORAGE_READ_MESSAGE.into())
                    })?;
                if buf.len() != len {
                    return Err(ViewerError::Read(
                        "The Parquet file is truncated or changed while reading.".into(),
                    ));
                }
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

struct PreviewReader {
    fetcher: RangeFetcher,
    metadata: Arc<ParquetMetaData>,
}

impl AsyncFileReader for PreviewReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            if range.end < range.start {
                return Err(ParquetError::General("invalid byte range".into()));
            }
            let len = usize::try_from(range.end - range.start)
                .map_err(|_| ParquetError::General("byte range too large".into()))?;
            self.fetcher
                .read(range.start, len)
                .await
                .map_err(|err| ParquetError::General(err.message()))
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let metadata = Arc::clone(&self.metadata);
        async move { Ok(metadata) }.boxed()
    }
}

// ---------------------------------------------------------------------------
// Parquet metadata, limits, and decode

async fn read_parquet(source: Source, page: u32) -> Result<ParsedPreview, ViewerError> {
    let total_fetched = Arc::new(AtomicU64::new(0));
    let chunk_cache = Arc::new(Mutex::new(Vec::new()));
    let mut fetcher =
        RangeFetcher::new(source, Arc::clone(&total_fetched), Arc::clone(&chunk_cache));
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
    if meta_len as usize > MAX_FOOTER_BYTES {
        return Err(ViewerError::Unsupported(format!(
            "The Parquet footer exceeds the {} KiB preview limit.",
            MAX_FOOTER_BYTES / 1024
        )));
    }
    if meta_len.saturating_add(8) > fetcher.size {
        return Err(ViewerError::Read(
            "The Parquet footer length is invalid.".into(),
        ));
    }
    let footer_start = fetcher.size - 8 - meta_len;
    let footer = fetcher.read(footer_start, meta_len as usize).await?;
    if !bounded_thrift_footer(footer.as_ref()) {
        return Err(ViewerError::Read(
            "The Parquet footer metadata is malformed.".into(),
        ));
    }
    let decoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ParquetMetaDataReader::decode_metadata(footer.as_ref())
    }))
    .map_err(|_| ViewerError::Read("The Parquet footer is malformed.".into()))?;
    let metadata = decoded.map_err(|err| {
        tracing::debug!(error = %err, "dataset preview footer decode failed");
        ViewerError::Read("The Parquet footer could not be decoded.".into())
    })?;
    let metadata = Arc::new(metadata);

    validate_metadata(&metadata, footer_start)?;

    let options = ArrowReaderOptions::default()
        .with_skip_arrow_metadata(true)
        .with_page_index(false);
    let arrow_meta = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ArrowReaderMetadata::try_new(Arc::clone(&metadata), options)
    })) {
        Ok(Ok(metadata)) => metadata,
        Ok(Err(err)) => {
            tracing::debug!(error = %err, "dataset preview schema conversion failed");
            return Err(ViewerError::Unsupported(
                "This Parquet schema is not supported for preview.".into(),
            ));
        }
        Err(_) => {
            return Err(ViewerError::Read(
                "The Parquet schema metadata is malformed.".into(),
            ));
        }
    };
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
            return Err(ViewerError::Unsupported(format!(
                "Column type {} is not supported for preview.",
                bounded_type_label(field.data_type())
            )));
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
            name: name.clone(),
            type_name,
        });
    }

    let total_rows = metadata.file_metadata().num_rows() as u64;
    let offset = (page.saturating_sub(1) as u64).saturating_mul(PAGE_ROWS as u64);
    if total_rows == 0 || offset >= total_rows {
        return Ok(ParsedPreview {
            columns,
            rows: Vec::new(),
            total_rows,
            offset,
        });
    }

    let page_end = offset.saturating_add(PAGE_ROWS as u64).min(total_rows);
    let mut rows = Vec::new();
    let mut payload_bytes = 0usize;
    let mut row_group_start = 0u64;
    for (row_group_index, row_group) in metadata.row_groups().iter().enumerate() {
        let row_group_rows = row_group.num_rows() as u64;
        let row_group_end = row_group_start.saturating_add(row_group_rows);
        if row_group_end <= offset || row_group_start >= page_end {
            row_group_start = row_group_end;
            continue;
        }
        let take = (page_end.min(row_group_end) - offset.max(row_group_start)) as usize;
        let local_offset = (offset.max(row_group_start) - row_group_start) as usize;
        let mut budget = PageBudget::default();
        for column in row_group.columns() {
            let (start, len) = chunk_range(column, footer_start)?;
            let chunk = fetcher.cache_chunk(start, len).await?;
            scan_chunk_pages(&chunk, &mut budget)?;
        }

        let source = fetcher.source.clone();
        let reader = PreviewReader {
            fetcher: RangeFetcher::new(
                source,
                Arc::clone(&total_fetched),
                Arc::clone(&chunk_cache),
            ),
            metadata: Arc::clone(&metadata),
        };
        let builder =
            ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta.clone())
                .with_row_groups(vec![row_group_index])
                .with_batch_size(PAGE_ROWS)
                .with_offset(local_offset)
                .with_limit(take);
        let mut stream = builder
            .build()
            .map_err(|err| map_parquet_error(err, "The Parquet row group could not be opened."))?;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|err| {
                map_parquet_error(err, "The Parquet row group could not be decoded.")
            })?;
            if batch.num_columns() != columns.len()
                || rows.len().saturating_add(batch.num_rows()) > PAGE_ROWS
            {
                return Err(ViewerError::Read(
                    "The Parquet decoder returned an unexpected batch shape.".into(),
                ));
            }
            for row_index in 0..batch.num_rows() {
                let mut cells = Vec::with_capacity(columns.len());
                for column_index in 0..columns.len() {
                    let cell = format_cell(batch.column(column_index).as_ref(), row_index)?;
                    payload_bytes = payload_bytes.saturating_add(cell.text.len());
                    if payload_bytes > MAX_PAYLOAD_BYTES {
                        return Err(ViewerError::Unsupported(format!(
                            "The preview response exceeds the {} KiB payload limit.",
                            MAX_PAYLOAD_BYTES / 1024
                        )));
                    }
                    cells.push(cell);
                }
                rows.push(RowView { cells });
            }
        }
        if rows.len() >= PAGE_ROWS {
            break;
        }
        row_group_start = row_group_end;
    }
    Ok(ParsedPreview {
        columns,
        rows,
        total_rows,
        offset,
    })
}

fn map_parquet_error(err: ParquetError, message: &'static str) -> ViewerError {
    tracing::debug!(error = %err, "dataset preview Parquet read failed");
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
    for row_group in metadata.row_groups() {
        let rows = row_group.num_rows();
        if rows < 0 {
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
            let (_, len) = chunk_range(column, footer_start)?;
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
    Ok(())
}

fn chunk_range(column: &ColumnChunkMetaData, footer_start: u64) -> Result<(u64, u64), ViewerError> {
    if column.file_path().is_some() {
        return Err(ViewerError::Unsupported(
            "Parquet column chunks stored in external files are not supported.".into(),
        ));
    }
    if !codec_supported(column.compression()) {
        return Err(ViewerError::Unsupported(format!(
            "Parquet codec {:?} is not supported for preview.",
            column.compression()
        )));
    }
    let data_offset = column.data_page_offset();
    let dictionary_offset = column.dictionary_page_offset();
    if data_offset < 0 || dictionary_offset.is_some_and(|offset| offset < 0) {
        return Err(ViewerError::Read(
            "A Parquet column has an invalid page offset.".into(),
        ));
    }
    let start = match dictionary_offset {
        Some(dictionary) if dictionary < data_offset => dictionary,
        _ => data_offset,
    } as u64;
    let compressed = column.compressed_size();
    if compressed < 0 {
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
    if start < 4 || end > footer_start {
        return Err(ViewerError::Read(
            "A Parquet column chunk lies outside the data region.".into(),
        ));
    }
    Ok((start, len))
}

fn codec_supported(compression: Compression) -> bool {
    matches!(
        compression,
        Compression::UNCOMPRESSED
            | Compression::SNAPPY
            | Compression::GZIP(_)
            | Compression::BROTLI(_)
            | Compression::LZ4
            | Compression::ZSTD(_)
            | Compression::LZ4_RAW
    )
}

#[derive(Default)]
struct PageBudget {
    pages: usize,
    compressed: u64,
    decoded: u64,
}

fn scan_chunk_pages(chunk: &[u8], budget: &mut PageBudget) -> Result<(), ViewerError> {
    let mut position = 0usize;
    let mut pages_in_chunk = 0usize;
    while position < chunk.len() {
        if pages_in_chunk >= MAX_PAGES_PER_CHUNK {
            return Err(ViewerError::Unsupported(format!(
                "A Parquet column chunk has more than {MAX_PAGES_PER_CHUNK} pages."
            )));
        }
        pages_in_chunk += 1;
        let remaining = &chunk[position..];
        let (header, consumed) = parse_page_header(remaining)?;
        if consumed == 0 || consumed > MAX_PAGE_HEADER_BYTES {
            return Err(ViewerError::Read(
                "The Parquet page header is malformed or too large.".into(),
            ));
        }
        if header.uncompressed_size < 0 || header.compressed_size < 0 {
            return Err(ViewerError::Read(
                "A Parquet page has an invalid size.".into(),
            ));
        }
        let uncompressed = header.uncompressed_size as u64;
        let compressed = header.compressed_size as u64;
        if uncompressed > MAX_PAGE_UNCOMPRESSED_BYTES {
            return Err(ViewerError::Unsupported(format!(
                "A Parquet page exceeds the {} MiB decompressed preview limit.",
                MAX_PAGE_UNCOMPRESSED_BYTES / (1024 * 1024)
            )));
        }
        if compressed > MAX_PAGE_COMPRESSED_BYTES {
            return Err(ViewerError::Unsupported(format!(
                "A Parquet page exceeds the {} MiB compressed preview limit.",
                MAX_PAGE_COMPRESSED_BYTES / (1024 * 1024)
            )));
        }
        position = position
            .checked_add(consumed)
            .ok_or_else(|| ViewerError::Read("The Parquet page offset overflows.".into()))?;
        let data_len = usize::try_from(compressed)
            .map_err(|_| ViewerError::Read("A Parquet page is too large.".into()))?;
        let data_end = position
            .checked_add(data_len)
            .ok_or_else(|| ViewerError::Read("The Parquet page offset overflows.".into()))?;
        if data_end > chunk.len() {
            return Err(ViewerError::Read(
                "A Parquet page extends past its column chunk.".into(),
            ));
        }
        if header.page_type != 1 {
            budget.pages = budget.pages.saturating_add(1);
            if budget.pages > MAX_PAGES_PER_ROW_GROUP {
                return Err(ViewerError::Unsupported(format!(
                    "A Parquet row group has more than {MAX_PAGES_PER_ROW_GROUP} pages."
                )));
            }
            budget.compressed = budget.compressed.saturating_add(compressed);
            budget.decoded = budget.decoded.saturating_add(uncompressed);
            if budget.compressed > MAX_ROW_GROUP_COMPRESSED_BYTES {
                return Err(ViewerError::Unsupported(format!(
                    "A Parquet row group exceeds the {} MiB compressed preview limit.",
                    MAX_ROW_GROUP_COMPRESSED_BYTES / (1024 * 1024)
                )));
            }
            if budget.decoded > MAX_ROW_GROUP_DECODE_BYTES {
                return Err(ViewerError::Unsupported(format!(
                    "A Parquet row group exceeds the {} MiB decompressed preview limit.",
                    MAX_ROW_GROUP_DECODE_BYTES / (1024 * 1024)
                )));
            }
        }
        position = data_end;
    }
    Ok(())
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
        let mut shift = 0u32;
        for _ in 0..10 {
            let byte = self.read_byte()?;
            if shift >= 64 {
                if byte & 0x7f != 0 {
                    return None;
                }
            } else {
                value |= u64::from(byte & 0x7f).checked_shl(shift)?;
            }
            if byte & 0x80 == 0 {
                return Some(value);
            }
            shift += 7;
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
}

struct PageHeaderInfo {
    page_type: i32,
    uncompressed_size: i32,
    compressed_size: i32,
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
        4 | 5 | 6 => cursor.read_varint().is_some(),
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
            let Some(header) = cursor.read_byte() else {
                return false;
            };
            let element_type = header & 0x0f;
            let mut size = u64::from(header >> 4);
            if size == 15 {
                let Some(value) = cursor.read_varint() else {
                    return false;
                };
                size = value;
            }
            if size > MAX_THRIFT_ELEMENTS || size > cursor.remaining() as u64 {
                return false;
            }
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
                let Some(header) = cursor.read_byte() else {
                    return false;
                };
                if header == 0 {
                    return true;
                }
                let field_type = header & 0x0f;
                let delta = i16::from(header >> 4);
                if delta == 0 {
                    let Some(field_id) = cursor.read_zigzag_i16() else {
                        return false;
                    };
                    last_field_id = field_id;
                } else {
                    let Some(field_id) = last_field_id.checked_add(delta) else {
                        return false;
                    };
                    last_field_id = field_id;
                }
                if !skip_thrift_value(cursor, field_type, depth - 1, false) {
                    return false;
                }
            }
        }
        _ => false,
    }
}

fn bounded_thrift_footer(footer: &[u8]) -> bool {
    if footer.is_empty() {
        return true;
    }
    let mut cursor = CompactCursor {
        buf: footer,
        position: 0,
    };
    skip_thrift_value(&mut cursor, 12, 32, false) && cursor.position == footer.len()
}

fn parse_page_header(slice: &[u8]) -> Result<(PageHeaderInfo, usize), ViewerError> {
    let limit = slice.len().min(MAX_PAGE_HEADER_BYTES);
    let mut cursor = CompactCursor {
        buf: &slice[..limit],
        position: 0,
    };
    let mut last_field_id = 0i16;
    let mut page_type = None;
    let mut uncompressed_size = None;
    let mut compressed_size = None;
    loop {
        let Some(header) = cursor.read_byte() else {
            return Err(ViewerError::Read(
                "The Parquet page header is truncated or too large.".into(),
            ));
        };
        if header == 0 {
            break;
        }
        let field_type = header & 0x0f;
        let delta = i16::from(header >> 4);
        let field_id = if delta == 0 {
            cursor.read_zigzag_i16().ok_or_else(|| {
                ViewerError::Read("The Parquet page header field id is malformed.".into())
            })?
        } else {
            last_field_id.checked_add(delta).ok_or_else(|| {
                ViewerError::Read("The Parquet page header field id overflows.".into())
            })?
        };
        if field_id <= 0 {
            return Err(ViewerError::Read(
                "The Parquet page header has an invalid field id.".into(),
            ));
        }
        last_field_id = field_id;
        match field_id {
            1 => {
                if field_type != 5 {
                    return Err(ViewerError::Read(
                        "The Parquet page type field is malformed.".into(),
                    ));
                }
                page_type = Some(cursor.read_zigzag_i32().ok_or_else(|| {
                    ViewerError::Read("The Parquet page type is malformed.".into())
                })?);
            }
            2 => {
                if field_type != 5 {
                    return Err(ViewerError::Read(
                        "The Parquet page size field is malformed.".into(),
                    ));
                }
                uncompressed_size = Some(cursor.read_zigzag_i32().ok_or_else(|| {
                    ViewerError::Read("The Parquet page size is malformed.".into())
                })?);
            }
            3 => {
                if field_type != 5 {
                    return Err(ViewerError::Read(
                        "The Parquet page size field is malformed.".into(),
                    ));
                }
                compressed_size = Some(cursor.read_zigzag_i32().ok_or_else(|| {
                    ViewerError::Read("The Parquet page size is malformed.".into())
                })?);
            }
            _ => {
                if !skip_thrift_value(&mut cursor, field_type, 16, false) {
                    return Err(ViewerError::Read(
                        "The Parquet page header metadata is malformed.".into(),
                    ));
                }
            }
        }
    }
    let consumed = cursor.position;
    if consumed > MAX_PAGE_HEADER_BYTES {
        return Err(ViewerError::Unsupported(format!(
            "A Parquet page header exceeds the {} KiB preview limit.",
            MAX_PAGE_HEADER_BYTES / 1024
        )));
    }
    let page_type = page_type
        .ok_or_else(|| ViewerError::Read("The Parquet page header is missing its type.".into()))?;
    if !(0..=3).contains(&page_type) {
        return Err(ViewerError::Read(
            "The Parquet page has an unknown type.".into(),
        ));
    }
    let uncompressed_size = uncompressed_size
        .ok_or_else(|| ViewerError::Read("The Parquet page header is missing its size.".into()))?;
    let compressed_size = compressed_size.ok_or_else(|| {
        ViewerError::Read("The Parquet page header is missing its compressed size.".into())
    })?;
    Ok((
        PageHeaderInfo {
            page_type,
            uncompressed_size,
            compressed_size,
        },
        consumed,
    ))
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

fn downcast<'a, T: Array + 'static>(array: &'a dyn Array) -> Result<&'a T, ViewerError> {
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
            if ch.is_control() && ch != '\n' && ch != '\t' {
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
        let rules = parse_split_rules(Some(readme));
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
        assert!(parse_split_rules(Some("---\nconfigs: [unterminated\n---")).is_empty());
        assert!(parse_split_rules(Some("# no frontmatter")).is_empty());
    }

    #[test]
    fn glob_matching_is_bounded_and_literal() {
        assert!(glob_match("data/*.parquet", "data/a.parquet"));
        assert!(glob_match("data/??-*.parquet", "data/01-a.parquet"));
        assert!(!glob_match("data/*.parquet", "other/a.parquet"));
        assert!(glob_match("**", "a/b/c.parquet"));
        assert!(glob_match("*", ""));
    }

    #[test]
    fn page_header_parser_rejects_truncated_or_oversized_headers() {
        // PageHeader { type: DATA_PAGE (0), uncompressed_size: 7, compressed_size: 5 }
        // field 1 (delta 1, i32): 0x15 0x00
        // field 2 (delta 1, i32): 0x15 0x0e
        // field 3 (delta 1, i32): 0x15 0x0a
        // stop: 0x00
        let mut bytes = vec![0x15, 0x00, 0x15, 14, 0x15, 10, 0x00];
        let (header, consumed) = parse_page_header(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(header.page_type, 0);
        assert_eq!(header.uncompressed_size, 7);
        assert_eq!(header.compressed_size, 5);
        assert!(parse_page_header(&bytes[..bytes.len() - 1]).is_err());
        bytes.extend(std::iter::repeat_n(0x08, MAX_PAGE_HEADER_BYTES + 8));
        assert!(parse_page_header(&bytes).is_err());
    }

    #[test]
    fn cells_are_bounded_and_control_characters_are_neutralized() {
        let (text, truncated) = bounded_cell(&"x".repeat(MAX_CELL_BYTES + 10));
        assert!(truncated);
        assert_eq!(text.len(), MAX_CELL_BYTES);
        let (text, truncated) = bounded_cell("a\0b\u{202e}c");
        assert!(!truncated);
        assert_eq!(text, "a b\u{202e}c");
    }
}
