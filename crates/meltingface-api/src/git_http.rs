//! Git smart-HTTP: `GET /{repo}[.git]/info/refs` and
//! `POST /{repo}[.git]/git-{upload,receive}-pack`.
//!
//! Both endpoints are thin shells around `git upload-pack` / `git receive-pack`
//! spawned by [`meltingface_git::smart_http`]: the advertisement is buffered,
//! the RPC request body is streamed into the child and the child's stdout is
//! streamed back as `application/x-git-{service}-result`. Nothing is buffered
//! in memory, so a multi-gigabyte push flows at disk/network speed.
//!
//! Authorization: `upload-pack` needs `Read` and therefore works anonymously on
//! public repositories; `receive-pack` needs `Write` and answers `401` with
//! `WWW-Authenticate: Basic realm="meltingface"` for anonymous callers so the
//! git client prompts for credentials. Mirrored repositories reject pushes.
//!
//! Push indexing happens *after* `receive-pack` exits (there is no post-receive
//! hook): [`meltingface_service::Hub::index_pushed_refs`] diffs the ref
//! snapshot taken before the spawn and records LFS pointers, card changes and
//! `updated_at`.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::body::{Body, Bytes, HttpBody as _};
use axum::response::{IntoResponse, Response};
use http::header::{self, HeaderValue};
use http::{HeaderMap, StatusCode};
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::Repo;
use meltingface_git::{smart_http, GitRepo};
use meltingface_service::write_fence::WriteFence;
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::io::ReaderStream;

use crate::auth::AuthActor;
use crate::error::ApiError;
use crate::route::GitService;
use crate::state::AppState;
use crate::util::{query_pairs, query_value};

/// Read buffer for streamed pack data.
const STREAM_BUFFER: usize = 64 * 1024;

/// `GET|HEAD /{repo}[.git]/info/refs?service=git-upload-pack|git-receive-pack`.
pub async fn info_refs(
    state: &AppState,
    actor: &Actor,
    headers: &HeaderMap,
    query: Option<&str>,
    repo_type: RepoType,
    id: &RepoId,
) -> Response {
    let pairs = query_pairs(query);
    let Some(service) = query_value(&pairs, "service").and_then(smart_http::Service::from_query)
    else {
        return git_error(HfError::BadRequest(
            "info/refs requires ?service=git-upload-pack or ?service=git-receive-pack".into(),
        ));
    };

    let (_repo, git) = match load(state, actor, repo_type, id, service).await {
        Ok(loaded) => loaded,
        Err(response) => return response,
    };

    let git_protocol = headers
        .get("git-protocol")
        .and_then(|value| value.to_str().ok());

    match smart_http::advertise_refs_with(git.path(), service, git_protocol).await {
        Ok(body) => {
            let mut response = Response::new(Body::from(body));
            *response.headers_mut() = advertisement_headers(service);
            response
        }
        Err(err) => git_error(err),
    }
}

/// `POST /{repo}[.git]/git-{upload,receive}-pack`.
pub async fn rpc(
    state: &AppState,
    actor: &AuthActor,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    service: GitService,
    body: Body,
) -> Response {
    let service = match service {
        GitService::UploadPack => smart_http::Service::UploadPack,
        GitService::ReceivePack => smart_http::Service::ReceivePack,
    };
    let push = service == smart_http::Service::ReceivePack;

    let (repo, git) = match load(state, &actor.0, repo_type, id, service).await {
        Ok(loaded) => loaded,
        Err(response) => return response,
    };

    // Serialize pushes to one repository: the ref snapshot must not interleave
    // with another push's receive-pack run.
    let (repo, push_lock) = if push {
        let lock = state.hub.lock_push(&repo.id).await;
        let fence = match WriteFence::new(&state.hub.db, &repo, actor.1.as_ref()) {
            Ok(fence) => fence,
            Err(err) => return git_error(err),
        };
        let (current, _) = match fence.check().await {
            Ok(current) => current,
            Err(err) => return git_error(err),
        };
        if let Err(err) = state.hub.recover_quota_publications(Some(&repo.id)).await {
            return git_error(err);
        }
        (current, Some((lock, fence)))
    } else {
        (repo, None)
    };

    let before = if push {
        match git.snapshot_refs().await {
            Ok(refs) => refs,
            Err(err) => return git_error(err),
        }
    } else {
        BTreeMap::new()
    };

    let gzip = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("gzip"));
    let git_protocol = headers
        .get("git-protocol")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    // Every receive-pack runs behind the server-owned pre-receive hook: a push
    // whose history needs LFS objects this repository cannot serve is refused
    // while the objects are still in quarantine, so no reference moves.
    let push_hook = if push { state.push_hook.clone() } else { None };
    let publication_id = uuid::Uuid::new_v4();
    let publication = publication_id.to_string();
    let (guard, push_cleanup) = match (&push_hook, push_lock) {
        (Some(hook), Some((lock, fence))) => {
            let admission = match hook.admit(publication_id, fence) {
                Ok(admission) => admission,
                Err(err) => return git_error(err),
            };
            (
                Some(hook.spec(&state.hub, &repo, &publication)),
                Some((lock, admission)),
            )
        }
        _ if push => return git_error(HfError::Internal(anyhow::anyhow!("push hook unavailable"))),
        _ => (None, None),
    };

    let process = match smart_http::service_rpc(
        git.path(),
        service,
        BodyReader::new(body),
        gzip,
        git_protocol,
        guard.as_ref(),
    )
    .await
    {
        Ok(process) => process,
        Err(err) => return git_error(err),
    };

    let smart_http::RpcProcess { stdout, exit } = process;

    // Reap the child and run the post-push indexing in a task that owns the
    // push lock, so it completes even if the client disconnects. The response
    // body does not end until it is done (`AfterDone`): when `git push`
    // returns, the database already reflects the push.
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let hub = Arc::clone(&state.hub);
    tokio::spawn(async move {
        let _push_cleanup = push_cleanup;
        let _push_hook = push_hook;
        if let Err(err) = exit.wait().await {
            tracing::warn!(repo = %repo.id, service = service.header_name(), error = %err, "git service failed");
        }
        // Git can update refs before reporting a failure. Reconcile what it
        // actually changed, regardless of its exit status.
        if push {
            if let Err(err) = hub
                .index_pushed_refs(&repo, &git, &before, &publication)
                .await
            {
                tracing::warn!(repo = %repo.id, error = %err, "post-push indexing failed");
            }
        }
        let _ = done_tx.send(());
    });

    let stream = ReaderStream::with_capacity(AfterDone::new(stdout, done_rx), STREAM_BUFFER);
    let mut response = Response::new(Body::from_stream(stream));
    *response.headers_mut() = result_headers(service);
    response
}

/// Look up the repo and check the permission `service` needs.
async fn load(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    service: smart_http::Service,
) -> Result<(Repo, GitRepo), Response> {
    let repo = match state.hub.find_repo(repo_type, id).await {
        Ok(Some(repo)) => repo,
        Ok(None) => {
            return Err(git_error(HfError::repo_not_found(actor.is_anonymous())));
        }
        Err(err) => return Err(git_error(err)),
    };

    let action = match service {
        smart_http::Service::UploadPack => Action::Read,
        smart_http::Service::ReceivePack => Action::Write,
    };

    // Anonymous push attempts get a challenge instead of a bare 403, so `git
    // push` prompts for a username and token.
    if action == Action::Write && actor.is_anonymous() {
        return Err(git_error(HfError::Unauthorized));
    }
    if let Err(err) = state.hub.authorize(actor, &repo, action).await {
        return Err(git_error(err));
    }
    if action == Action::Write && repo.mirror_id.is_some() {
        return Err(git_error(HfError::Forbidden));
    }

    let git = match state.hub.open_git(&repo) {
        Ok(git) => git,
        Err(err) => return Err(git_error(err)),
    };
    Ok((repo, git))
}

/// Turn an [`HfError`] into a git-shaped response.
///
/// A `401` carries `WWW-Authenticate: Basic realm="meltingface"` so the client
/// asks for credentials instead of failing.
fn git_error(err: HfError) -> Response {
    let mut response = ApiError::new(err).into_response();
    if response.status() == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"meltingface\""),
        );
    }
    response
}

/// Headers of the reference advertisement.
pub fn advertisement_headers(service: smart_http::Service) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(match service {
            smart_http::Service::UploadPack => "application/x-git-upload-pack-advertisement",
            smart_http::Service::ReceivePack => "application/x-git-receive-pack-advertisement",
        }),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers
}

/// Headers of a pack RPC response.
pub fn result_headers(service: smart_http::Service) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(match service {
            smart_http::Service::UploadPack => "application/x-git-upload-pack-result",
            smart_http::Service::ReceivePack => "application/x-git-receive-pack-result",
        }),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers
}

/// Passes `inner` through and, at its EOF, waits for `done` before reporting EOF.
struct AfterDone<R> {
    inner: R,
    done: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl<R> AfterDone<R> {
    fn new(inner: R, done: tokio::sync::oneshot::Receiver<()>) -> Self {
        Self {
            inner,
            done: Some(done),
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for AfterDone<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) if buf.filled().len() == before => {}
            other => return other,
        }
        if let Some(done) = this.done.as_mut() {
            match Pin::new(done).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(_) => this.done = None,
            }
        }
        Poll::Ready(Ok(()))
    }
}

/// `AsyncRead` over an axum request body, so `service_rpc` can stream it into
/// git's stdin without buffering.
struct BodyReader {
    body: Body,
    pending: Option<Bytes>,
}

impl BodyReader {
    fn new(body: Body) -> Self {
        Self {
            body,
            pending: None,
        }
    }
}

impl AsyncRead for BodyReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if let Some(chunk) = this.pending.take() {
                if chunk.is_empty() {
                    continue;
                }
                let take = chunk.len().min(buf.remaining());
                if take == 0 {
                    // No room left: keep the chunk for the next call.
                    this.pending = Some(chunk);
                    return Poll::Ready(Ok(()));
                }
                buf.put_slice(&chunk[..take]);
                if take < chunk.len() {
                    this.pending = Some(chunk.slice(take..));
                }
                return Poll::Ready(Ok(()));
            }

            match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => this.pending = Some(data),
                    // Trailers carry no payload.
                    Err(_trailers) => continue,
                },
                Poll::Ready(Some(Err(err))) => {
                    return Poll::Ready(Err(io::Error::other(err.to_string())));
                }
            }
        }
    }
}

/// Header value helper used by the header-shape tests.
#[cfg(test)]
fn header_text(headers: &HeaderMap, name: &str) -> String {
    headers
        .get(name)
        .unwrap_or_else(|| panic!("missing header {name}"))
        .to_str()
        .expect("header text")
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertisement_headers_are_service_specific() {
        let upload = advertisement_headers(smart_http::Service::UploadPack);
        assert_eq!(
            header_text(&upload, "content-type"),
            "application/x-git-upload-pack-advertisement"
        );
        assert_eq!(header_text(&upload, "cache-control"), "no-cache");

        let receive = advertisement_headers(smart_http::Service::ReceivePack);
        assert_eq!(
            header_text(&receive, "content-type"),
            "application/x-git-receive-pack-advertisement"
        );
        assert_eq!(header_text(&receive, "cache-control"), "no-cache");
    }

    #[test]
    fn result_headers_are_service_specific() {
        assert_eq!(
            header_text(
                &result_headers(smart_http::Service::UploadPack),
                "content-type"
            ),
            "application/x-git-upload-pack-result"
        );
        assert_eq!(
            header_text(
                &result_headers(smart_http::Service::ReceivePack),
                "content-type"
            ),
            "application/x-git-receive-pack-result"
        );
    }

    #[test]
    fn unauthorized_carries_basic_challenge() {
        let response = git_error(HfError::Unauthorized);
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            header_text(response.headers(), "www-authenticate"),
            "Basic realm=\"meltingface\""
        );
        let forbidden = git_error(HfError::Forbidden);
        assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
        assert!(forbidden.headers().get("www-authenticate").is_none());
    }

    #[tokio::test]
    async fn body_reader_streams_frames() {
        let body = Body::from("hello world");
        let mut reader = BodyReader::new(body);
        let mut out = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut out)
            .await
            .expect("read body");
        assert_eq!(out, b"hello world");
    }

    #[tokio::test]
    async fn body_reader_survives_tiny_buffers() {
        let body = Body::from(vec![b'a'; 200_000]);
        let mut reader = BodyReader::new(body);
        let mut out = Vec::new();
        let mut chunk = [0u8; 7];
        loop {
            let read = tokio::io::AsyncReadExt::read(&mut reader, &mut chunk)
                .await
                .expect("read body");
            if read == 0 {
                break;
            }
            out.extend_from_slice(&chunk[..read]);
        }
        assert_eq!(out.len(), 200_000);
        assert!(out.iter().all(|byte| *byte == b'a'));
    }
}
