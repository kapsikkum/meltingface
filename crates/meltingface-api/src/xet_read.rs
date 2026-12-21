//! Opt-in native Xet downloads. A read bearer names one file selected through
//! resolve; a fetch URL names one range issued by reconstruction. Neither
//! grants access to arbitrary xorb hashes in the repository.

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use http::header::{self, HeaderValue};
use http::{HeaderMap, Method, StatusCode};
use meltingface_auth::{hash_token, Action, Actor, Scope};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_db::{now, Repo};
use meltingface_git::EntryKind;
use meltingface_service::{db_error, XetService};
use meltingface_store::Oid;
use meltingface_xet::read::ReadManifest;
use meltingface_xet::token::{XetFetchGrant, XetReadGrant};
use meltingface_xet::{MerkleHash, XetError, XetTokenResponse, XetTokens, XorbStore};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio_util::io::ReaderStream;

use crate::error::{json_error, ApiError};
use crate::resolve::{plan_range, RangePlan};
use crate::state::AppState;
use crate::xet::{bearer_token, cas_url, token_response};

const READ_TTL_SECS: u64 = 15 * 60;
const FETCH_TTL_SECS: u64 = 5 * 60;
const FILEINFO: &str = "application/vnd.xet-fileinfo+json";
const MAX_ENCODED_PATH: usize = 4096;
const STREAM_BUFFER: usize = 64 * 1024;

pub(crate) struct ResolvedFile<'a> {
    pub commit: &'a str,
    pub path: &'a str,
    pub oid: &'a Oid,
    pub size: u64,
}

/// Only a normal authenticated resolve HEAD can advertise a read layout.
/// Accept negotiation leaves plain HEADs and older clients on HTTP.
pub(crate) async fn advertise(
    state: &AppState,
    repo: &Repo,
    actor: &Actor,
    method: &Method,
    request: &HeaderMap,
    file: ResolvedFile<'_>,
    headers: &mut HeaderMap,
) {
    if state
        .hub
        .xet
        .as_ref()
        .and_then(XetService::read_tokens)
        .is_none()
        || repo.mirror_id.is_some()
    {
        return;
    }
    // A cache can answer a HEAD from a stored GET. Both responses must vary
    // consistently, including when this request cannot advertise Xet.
    headers.append(
        header::VARY,
        HeaderValue::from_static("Accept, Authorization"),
    );
    let wants_xet = request.get_all(header::ACCEPT).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value
                .split(',')
                .any(|mime| mime.trim().eq_ignore_ascii_case(FILEINFO))
        })
    });
    if !wants_xet {
        return;
    }
    // A cached negotiated GET (or a HEAD made with a browser session) must
    // not suppress the Xet headers on a later negotiated HEAD.
    no_store(headers);
    // The refresh route accepts just anonymous and Hub bearer auth, not the
    // browser session (or Basic) that may have authorized the original resolve.
    if *method != Method::HEAD
        || request.contains_key(header::RANGE)
        || !usable_credential(actor, request)
    {
        return;
    }
    let encoded = URL_SAFE_NO_PAD.encode(file.path);
    if encoded.len() > MAX_ENCODED_PATH {
        return;
    }
    let Some(manifest) = verified_manifest(state, repo, file.oid, file.size).await else {
        return;
    };
    let refresh_url = format!(
        "{}/api/{}/{}/xet-read-token/{}?file={encoded}",
        state.public_url,
        repo.kind().api_segment(),
        repo.full_id(),
        file.commit,
    );
    if let (Ok(hash), Ok(refresh)) = (
        HeaderValue::from_str(&manifest.hash().hex()),
        HeaderValue::from_str(&refresh_url),
    ) {
        headers.insert("x-xet-hash", hash);
        headers.insert("x-xet-refresh-route", refresh);
    }
}

fn usable_credential(actor: &Actor, request: &HeaderMap) -> bool {
    if actor.is_anonymous() {
        !request.contains_key(header::AUTHORIZATION)
    } else {
        bearer_token(request).is_some()
    }
}

pub(crate) async fn read_token(
    state: &AppState,
    actor: &Actor,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    query: Option<&str>,
) -> Response {
    let mut response =
        match issue_read_token(state, actor, headers, repo_type, id, revision, query).await {
            Ok(body) => token_response(&body),
            Err(err) => err.into_response(),
        };
    no_store(response.headers_mut());
    response
}

async fn issue_read_token(
    state: &AppState,
    actor: &Actor,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    query: Option<&str>,
) -> Result<XetTokenResponse, ApiError> {
    let tokens = read_signer(state).ok_or(HfError::EntryNotFound)?;
    let path = query
        .and_then(|q| q.strip_prefix("file="))
        .filter(|path| !path.is_empty() && path.len() <= MAX_ENCODED_PATH)
        .and_then(|path| URL_SAFE_NO_PAD.decode(path).ok())
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .ok_or(HfError::EntryNotFound)?;
    let repo = state
        .hub
        .find_repo(repo_type, id)
        .await?
        .ok_or_else(|| HfError::repo_not_found(actor.is_anonymous()))?;
    state.hub.authorize(actor, &repo, Action::Read).await?;
    if repo.mirror_id.is_some() {
        return Err(HfError::EntryNotFound.into());
    }
    let token_id = if usable_credential(actor, headers) && actor.is_anonymous() {
        None
    } else {
        let token = bearer_token(headers).ok_or(HfError::Unauthorized)?;
        let found = state
            .hub
            .db
            .token_with_user_by_hash(&hash_token(token))
            .await
            .map_err(db_error)?
            .filter(|found| actor.id() == Some(found.user.id))
            .ok_or(HfError::Unauthorized)?;
        Some(found.token.id)
    };
    let git = state.hub.open_git(&repo)?;
    let commit = git.resolve_rev(revision.as_str()).await?.commit;
    let entry = git.get_entry_at_commit(&commit, &path).await?;
    if entry.kind != EntryKind::File {
        return Err(HfError::EntryNotFound.into());
    }
    let pointer = entry.lfs.ok_or(HfError::EntryNotFound)?;
    let oid = pointer.oid();
    if !locally_claimable(state, &repo, oid).await? {
        return Err(HfError::EntryNotFound.into());
    }
    let manifest = verified_manifest(state, &repo, oid, pointer.size())
        .await
        .ok_or(HfError::EntryNotFound)?;
    let exp = unix_now() + READ_TTL_SECS;
    let claims = XetReadGrant {
        repo_uuid: repo.id,
        token_id,
        oid: oid.as_str().into(),
        hash: manifest.hash().hex(),
        size: manifest.size(),
        exp,
        fetch: None,
    };
    let access_token = tokens.issue_read(&claims).map_err(internal)?;
    Ok(XetTokenResponse {
        access_token,
        exp,
        cas_url: cas_url(&state.public_url, &claims.repo_uuid),
    })
}

async fn verified_manifest(
    state: &AppState,
    repo: &Repo,
    oid: &Oid,
    size: u64,
) -> Option<ReadManifest> {
    let store = state.hub.xet.as_ref()?.read_store(&repo.id)?;
    let manifest = match store.read_manifest(oid).await {
        Ok(manifest) => manifest?,
        Err(err) => {
            tracing::warn!(repo = %repo.id, %oid, error = %err, "cannot load Xet read manifest");
            return None;
        }
    };
    if manifest.size() != size || !manifest.available(&store).await {
        return None;
    }
    Some(manifest)
}

async fn locally_claimable(state: &AppState, repo: &Repo, oid: &Oid) -> Result<bool, HfError> {
    if !state.hub.blob_claimable(&repo.id, oid).await? {
        return Ok(false);
    }
    state.hub.store.exists(oid).await.map_err(internal)
}

fn read_signer(state: &AppState) -> Option<&XetTokens> {
    state.hub.xet.as_ref()?.read_tokens()
}

/// Re-read the repository, user, credential, ACL and local blob grant on every
/// request. No authorization or private/public state is taken from the token.
async fn live_store(state: &AppState, grant: &XetReadGrant) -> Result<(XorbStore, Oid), HfError> {
    let repo = state
        .hub
        .db
        .repo_by_id(&grant.repo_uuid)
        .await
        .map_err(db_error)?
        .ok_or_else(|| HfError::repo_not_found(grant.token_id.is_none()))?;
    let actor = match grant.token_id {
        Some(id) => {
            let found = state
                .hub
                .db
                .token_with_user_by_id(id)
                .await
                .map_err(db_error)?
                .ok_or(HfError::Unauthorized)?;
            Actor::user(
                found.user.id,
                found.user.username,
                found.user.is_admin,
                Scope::from_token_scope(&found.token.scope),
            )
        }
        None => Actor::anonymous(),
    };
    state.hub.authorize(&actor, &repo, Action::Read).await?;
    let oid = Oid::from_hex(&grant.oid).map_err(|_| HfError::Unauthorized)?;
    if repo.mirror_id.is_some() || !locally_claimable(state, &repo, &oid).await? {
        return Err(HfError::EntryNotFound);
    }
    let store = state
        .hub
        .xet
        .as_ref()
        .and_then(|xet| xet.read_store(&repo.id))
        .ok_or(HfError::EntryNotFound)?;
    Ok((store, oid))
}

pub(crate) async fn reconstruction(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    hash: &str,
) -> Response {
    let result = reconstruct(state, headers, repo_uuid, hash).await;
    let mut response = result.unwrap_or_else(|response| response);
    no_store(response.headers_mut());
    response
}

async fn reconstruct(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    hash: &str,
) -> Result<Response, Response> {
    let tokens = read_signer(state).ok_or_else(not_found)?;
    let token = bearer_token(headers).ok_or_else(unauthorized)?;
    let mut grant = tokens
        .verify_read(token, unix_now())
        .map_err(|_| unauthorized())?;
    if grant.repo_uuid != repo_uuid
        || grant.fetch.is_some()
        || grant.hash != hash.to_ascii_lowercase()
    {
        return Err(unauthorized());
    }
    let (store, oid) = live_store(state, &grant).await.map_err(hf_response)?;
    let manifest = store
        .read_manifest(&oid)
        .await
        .map_err(data_unavailable)?
        .filter(|layout| layout.hash().hex() == grant.hash && layout.size() == grant.size)
        .ok_or_else(not_found)?;
    let plan = requested_range(headers, manifest.size())
        .map_err(|()| json_error(StatusCode::RANGE_NOT_SATISFIABLE, "Range not satisfiable"))?;
    let layout = manifest
        .reconstruct(&store, plan.start()..plan.start() + plan.length())
        .await
        .map_err(data_unavailable)?;
    let cas = cas_url(&state.public_url, repo_uuid);
    grant.exp = grant.exp.min(unix_now() + FETCH_TTL_SECS);
    let mut fetch_info = serde_json::Map::new();
    for (xorb, ranges) in layout.fetch {
        let hash = xorb.hex();
        let mut items = Vec::with_capacity(ranges.len());
        for range in ranges {
            grant.fetch = Some(XetFetchGrant {
                xorb: hash.clone(),
                start: range.bytes.start,
                end: range.bytes.end,
                stored_size: range.stored_size,
            });
            let signed = tokens
                .issue_read(&grant)
                .map_err(|err| hf_response(internal(err)))?;
            items.push(json!({
                "range": {"start": range.chunks.start, "end": range.chunks.end},
                "url": format!("{cas}/v1/fetch_term?grant={signed}"),
                "url_range": {"start": range.bytes.start, "end": range.bytes.end - 1},
            }));
        }
        fetch_info.insert(hash, items.into());
    }
    let terms = layout
        .terms
        .into_iter()
        .map(|term| {
            json!({
                "hash": term.xorb.hex(),
                "unpacked_length": term.unpacked_length,
                "range": {"start": term.chunks.start, "end": term.chunks.end},
            })
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({
        "offset_into_first_range": layout.offset_into_first_range,
        "terms": terms,
        "fetch_info": fetch_info,
    }))
    .into_response())
}

pub(crate) async fn fetch(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    query: Option<&str>,
) -> Response {
    let result = fetch_range(state, headers, repo_uuid, query).await;
    let mut response = result.unwrap_or_else(|response| response);
    no_store(response.headers_mut());
    response
}

async fn fetch_range(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    query: Option<&str>,
) -> Result<Response, Response> {
    let tokens = read_signer(state).ok_or_else(not_found)?;
    let signed = query
        .and_then(|q| q.strip_prefix("grant="))
        .ok_or_else(unauthorized)?;
    let grant = tokens.verify_read(signed, unix_now()).map_err(|err| {
        // hf_xet refreshes a fetch URL on 403 (e.g. after a transfer retry).
        if matches!(err, XetError::TokenExpired) {
            json_error(StatusCode::FORBIDDEN, "Xet fetch grant expired")
        } else {
            unauthorized()
        }
    })?;
    if grant.repo_uuid != repo_uuid {
        return Err(unauthorized());
    }
    let fetch = grant.fetch.as_ref().ok_or_else(unauthorized)?;
    let (store, _) = live_store(state, &grant).await.map_err(hf_response)?;
    let end = fetch
        .end
        .checked_sub(1)
        .filter(|end| *end >= fetch.start)
        .ok_or_else(unauthorized)?;
    let exact_range = format!("bytes={}-{}", fetch.start, end);
    if single_range_header(headers).ok().flatten() != Some(exact_range.as_str()) {
        return Err(json_error(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "Range must match the Xet fetch grant",
        ));
    }
    let hash = MerkleHash::from_hex(&fetch.xorb).map_err(|_| unauthorized())?;
    let mut file = tokio::fs::File::open(store.path(&hash))
        .await
        .map_err(data_unavailable)?;
    let meta = file.metadata().await.map_err(data_unavailable)?;
    if !meta.is_file() || meta.len() != fetch.stored_size || u64::from(fetch.end) >= meta.len() {
        return Err(not_found());
    }
    file.seek(SeekFrom::Start(u64::from(fetch.start)))
        .await
        .map_err(data_unavailable)?;
    let length = u64::from(fetch.end - fetch.start);
    Ok((
        StatusCode::PARTIAL_CONTENT,
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (header::CONTENT_LENGTH, length.to_string()),
            (
                header::CONTENT_RANGE,
                format!("bytes {}-{end}/{}", fetch.start, meta.len()),
            ),
            (header::ACCEPT_RANGES, "bytes".to_owned()),
        ],
        Body::from_stream(ReaderStream::with_capacity(
            file.take(length),
            STREAM_BUFFER,
        )),
    )
        .into_response())
}

fn single_range_header(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let values = headers.get_all(header::RANGE);
    let mut values = values.iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(());
    }
    first.to_str().map(Some).map_err(|_| ())
}

fn requested_range(headers: &HeaderMap, size: u64) -> Result<RangePlan, ()> {
    let range = single_range_header(headers)?;
    match plan_range(size, range) {
        // Unlike normal HTTP resolve, a malformed range must not become a
        // successful full reconstruction (the client treats 416 as EOF).
        Ok(RangePlan::Full { .. }) if range.is_some() => Err(()),
        Ok(plan) => Ok(plan),
        Err(_) => Err(()),
    }
}

fn unix_now() -> u64 {
    now().max(0) as u64
}

fn no_store(headers: &mut HeaderMap) {
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
}

fn not_found() -> Response {
    json_error(StatusCode::NOT_FOUND, "Xet data not available")
}

fn unauthorized() -> Response {
    json_error(StatusCode::UNAUTHORIZED, "Invalid Xet read grant")
}

fn data_unavailable(err: impl std::fmt::Display) -> Response {
    tracing::warn!(error = %err, "cannot serve verified Xet data");
    not_found()
}

fn internal(err: impl Into<anyhow::Error>) -> HfError {
    HfError::Internal(err.into())
}

fn hf_response(err: HfError) -> Response {
    ApiError::from(err).into_response()
}
