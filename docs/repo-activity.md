# Repository activity statistics

The repository card sidebar shows measured activity for one model or dataset
repository. It does not change the Hub API `downloads` field: `repo_info`,
listing and sorting still use the existing `repos.downloads` counter with its
original semantics. The card shows response counts instead of that legacy
counter, which is not populated by file serving.

## What is counted

One count is a **successful full-file HTTP GET response served** for a file
attributed to one repository. Concretely, the server counts a response when all
of these hold:

* The request is an authorized `GET` for a repository the caller may read.
* The route is either `GET /{repo}/resolve/{rev}/{path}` or the repo-scoped
  Git LFS object download `GET /{repo}[.git]/lfs/objects/{oid}`. Resolve checks
  the repo's claim before opening any LFS payload; the LFS download route
  requires a repo reference and authorizes the caller independently.
* The response is `200 OK` with a full body: no `Range` request header was
  present and the server planned a full (not `206`) response.
* The body reader/stream was successfully opened and the response is about to
  be returned. Counting does not wait for or observe transfer completion.

A file served through `resolve` counts once, including when a Git LFS pointer
is resolved and the server streams the actual payload. A Git LFS client that
separately calls the LFS object download URL counts that separate HTTP response
once. Git LFS download URLs are not signed. Signed upload and verify actions are
bound to a repository but do not count. All files and revisions aggregate by
repository UUID, not by path or content hash.

## What is excluded

* `HEAD` requests.
* Any request with a `Range` header and all `206 Partial Content` responses,
  including unsatisfiable `416` ranges.
* Any response other than `200 OK`, including errors, denied reads and
  `304 Not Modified`. The instrumented routes do not currently evaluate
  `If-None-Match` or `If-Modified-Since`; if they return a full `200 OK`, that
  response still counts.
* LFS batch, upload, verify and lock endpoints.
* Git smart HTTP (`info/refs`, upload-pack, receive-pack and pack transfers).
* Native Xet CAS/fetch transfers and Xet read tokens.
* Web page/blob previews and metadata API requests.

These are response counts, **not** unique users, model downloads, completed
transfers, bytes served or upstream Hugging Face counts. No secret, token,
user id, IP address, file path, revision or upstream identifier is stored. The
activity tables hold the repository UUID, aggregate counts, UTC day buckets
and the earliest recorded response time. The card requires the same read
authorization as the repository and is not cacheable by shared caches.

## Storage, retention and bounds

Migration `0007_repo_activity.sql` adds:

* `repo_activity_totals(repo_id, file_responses, first_recorded_at)` — the
  all-time measured total and the timestamp of the first measured response
  (the measurement start). It cascades when the repository is deleted.
* `repo_activity_daily(repo_id, day, file_responses)` — UTC day buckets
  (`unix seconds / 86400`), pruned once older than the previous 89 days, on
  writes and hourly while the server is running. The all-time total is not
  reduced by daily pruning. A rename or move preserves both tables by UUID;
  deleting the repository removes both, and queued events cannot recreate them.

Writes are atomic SQLite `INSERT ... ON CONFLICT ... DO UPDATE` upserts of the
total and daily bucket in one `BEGIN IMMEDIATE` transaction. The day uses the
timestamp captured at enqueue, not at persistence. Late events inside retention
update their original day and can move the first timestamp earlier. Reads use
one snapshot for the total and at most 30 daily buckets ending today; future
buckets after a clock rollback are not shown. The sidebar does not show days
before the first recorded response. Gaps mean zero *recorded* responses, not
proof of zero traffic.

Instrumentation uses a bounded in-process channel (1024 queued measurements)
and one background writer on a separate SQLite connection with no SQLite lock
wait. Enqueueing is non-blocking. When the database is locked or the queue is
full, measurements can be dropped. Failure logs contain aggregate counters, not
request data. Graceful server shutdown allows up to two seconds for draining
queued records before closing the database; a crash can lose queued records.
Recording does not change the HTTP status, headers or body. These counters are
not a billing or security audit source. Earlier usage is unknown, never
backfilled. A repository with no records shows a no-data message, not a zero
history.
