# Repository activity statistics

The repository card sidebar shows measured activity for one model or dataset
repository. It does not change the Hub API `downloads` field: `repo_info`,
listing and sorting still use the existing `repos.downloads` counter with its
original semantics.

## What is counted

One count is a **successful full-file HTTP GET response served** for a file
attributed to one repository. Concretely, the server counts a response when all
of these hold:

* The request is an authorized `GET` for a repository the caller may read.
* The route is either `GET /{repo}/resolve/{rev}/{path}` or the repo-scoped
  Git LFS object download `GET /{repo}[.git]/lfs/objects/{oid}` after the
  repository's LFS reference/claim check passed.
* The response is `200 OK` with a full body: no `Range` request header was
  present and the server planned a full (not `206`) response.
* The body reader/stream was successfully opened and the response is about to
  be returned. Counting does not wait for or observe transfer completion.

A file served through `resolve` counts once, including when that file is an
LFS pointer served by the resolve path. A Git LFS client that separately calls
the LFS object download URL counts that separate HTTP response once. Different
files, revisions, branches and revisions of the same repository all aggregate
into that repository's count; another repository's responses are isolated in
its own rows.

## What is excluded

* `HEAD` requests.
* Any request with a `Range` header and all `206 Partial Content` responses,
  including unsatisfiable `416` ranges.
* `304 Not Modified` and every failed, denied, forbidden, not-found,
  validation-error or internal-error response, including unauthorized private
  repository requests.
* LFS batch, upload, verify and lock endpoints.
* Git smart HTTP (`info/refs`, upload-pack, receive-pack and pack transfers).
* Native Xet CAS/fetch transfers and Xet read tokens.
* Web page/blob previews and metadata API requests.

These are response counts, **not** unique users, model downloads, completed
transfers, bytes served or upstream Hugging Face counts. No secret, token,
user id, IP address, file path, revision or upstream identifier is stored; only
the repository UUID, UTC day bucket and count are recorded.

## Storage, retention and bounds

Migration `0007_repo_activity.sql` adds:

* `repo_activity_totals(repo_id, file_responses, first_recorded_at)` — the
  all-time measured total and the timestamp of the first measured response
  (the measurement start). It cascades when the repository is deleted.
* `repo_activity_daily(repo_id, day, file_responses)` — UTC day buckets
  (`unix seconds / 86400`), pruned to the current day plus the previous 89 days
  (90-day retention). The all-time total is not reduced by daily pruning.

Writes are atomic SQLite `INSERT ... ON CONFLICT ... DO UPDATE` upserts of the
total and daily bucket in one `BEGIN IMMEDIATE` transaction. Reads fetch the
single totals row plus at most 30 daily rows ending today, never starting before
the measurement start day; the sidebar chart shows only measured days and
zero-fills gaps inside that window.

Instrumentation uses a bounded in-process channel (1024 queued measurements) and
the existing single SQLite writer. Enqueueing is non-blocking and failures are
logged without request data: under SQLite contention or when the queue is full,
measurements are dropped rather than delaying or failing an HTTP transfer. The
HTTP status, headers and body are identical whether recording succeeds or not.
Counters are therefore best-effort for real activity; they are not a billing or
security audit source. Measurement starts only when this feature is deployed;
earlier usage is unknown and is never backfilled or synthesized. A repository
with no measured responses shows an explicit no-data message instead of zero
history.
