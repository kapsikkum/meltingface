# Dataset viewer (local Parquet MVP)

The dataset card page shows a read-only Parquet preview above the README (or
above the empty-card message when there is no README). The preview is part of
the repository card page, uses the same read authorization as every other
repository page, and sends `Cache-Control: private, no-store` with `Vary:
Cookie` so private previews are never reused by shared caches.

## Pinned revision and file selection

- The card resolves the default branch once to a Git commit. Every preview,
  file-selection, and pagination link carries that full commit SHA in
  `?commit=<sha>`; later requests resolve that exact commit only.
- Parquet paths are discovered from the resolved Git tree, bounded to 5,000
  ordered tree entries, 256 KiB of path text, at most 100 Parquet files, and
  512 bytes per Parquet path.
  A browser `file` parameter is accepted only when it exactly matches one of
  those tree paths. No host filesystem path is derived from it.
- If README frontmatter explicitly declares `configs[].data_files[].path` and
  `split`, discovered paths are grouped by config and split using `*` and `?`
  within individual path components. Recursive `**`, URLs, and YAML anchors
  are not supported. Missing, ambiguous, or over-budget claims fall back to
  path selection. When supplied, `config` and `split` must match the selected
  file's claim; neither can cause a read outside the pinned tree.
- The row count is labelled as reported by the selected file's metadata. The
  server validates the selected row groups but does not verify rows in other
  groups or report split totals. A missing LFS object is reported as a missing
  file, separately from a revision with no Parquet files.

## Authorization and storage

- Preview requests use the repository read check already applied to the card
  page. Private repositories return the normal 404 page to anonymous callers
  and users without access.
- Before asking the shared blob store for metadata or bytes, an LFS pointer is
  checked with the repository-scoped claim check (`repo_lfs_refs` or an
  unexpired upload grant). Unclaimed objects in the shared store are reported
  as missing and are never probed.
- LFS Parquet files are read through the configured `BlobStore` with bounded
  `open_range` requests for file signatures, the footer, and the selected
  column chunks. Arrow only receives those verified chunks in memory. It
  cannot open a range itself or fall back to another source. The viewer never
  requests upstream URLs and never runs dataset scripts.
- Regular Git-stored Parquet files (for example small files committed without
  LFS) are read through the Git blob store up to 16 MiB and then served from a
  bounded in-memory range source. They do not use host filesystem paths.
- Preview range reads are covered by local filesystem tests and by a disposable
  loopback MinIO integration test. See [the S3 parity fixture](storage.md#local-s3-parity-fixture)
  for setup. The MinIO result does not verify every S3-compatible service.

## Support envelope

Anything outside these limits is reported as an explicit unsupported state
rather than decoded with placeholder rows.

| Limit | Value |
|---|---|
| Parquet footer metadata | 512 KiB |
| Columns per file (schema and Arrow fields) | 64 |
| Row groups per file | 512 |
| Rows per row group | 100,000 |
| Total rows per file | 1,000,000 |
| Column chunk compressed | 16 MiB |
| Column chunk decompressed | 32 MiB |
| Row group compressed (sum of chunks) | 32 MiB |
| Row group decoded pages (sum) | 64 MiB |
| Page compressed | 4 MiB |
| Page decompressed | 8 MiB |
| Page header | 64 KiB |
| Pages per column chunk / row group | 4,096 / 8,192 |
| Dictionary page / entries / bytes per variable-width entry | 1 MiB / 8,192 / 4 KiB |
| Preview range reads | 256 ranges, at most 16 MiB each and 64 MiB total |
| Sum of decoded page sizes per preview | 64 MiB |
| Regular Git Parquet file | 16 MiB |
| Preview rows per page | 25 |
| Maximum page number | 100,000 |
| Column name / schema text | 256 B / 64 KiB |
| Cell text | 256 bytes (truncated, UTF-8 boundary safe) |
| Total cell text before escaping | 256 KiB |
| Rendered preview fragment, including markup and navigation | 512 KiB |
| Concurrent preview jobs | 2 |
| Browser wait for a preview job | 8 seconds |

The worker does not queue requests when both slots are busy. If the browser
times out or disconnects, in-flight work still owns its slot. Blocking Git and
Parquet work stays off the async request threads. The worker checks the deadline
before new reads and throughout page validation. An in-flight operation can
finish after the response timeout; it is not an unbounded new worker.

The preview supports uncompressed and Snappy-compressed Parquet V1 data pages
using plain or bounded dictionary encoding and RLE definition levels. It
accepts flat scalar columns inferred from the Parquet schema: booleans, numbers,
UTF-8, binary, dates and INT64 timestamps. V2 pages, other codecs/encodings,
nested or repeated fields, INT96, fixed-length binary, decimals, time-of-day,
and encrypted/external chunks are not supported. Cell text is truncated before
the template escapes it; control and bidi override characters are neutralized.
The table displays at most three lines per cell so a multiline value cannot
take over the viewport.

The footer and every selected row group are validated against these limits
before decode. Column offsets must lie inside the file before the footer, and
selected column chunks are checked against footer and page sizes, actual codec
output, page and row counts, definition levels, and dictionary sizes and
indexes before the maintained `parquet`/`arrow` reader materializes up to 25
rows per page. The reader ignores embedded Arrow schema metadata and does not
load page indexes.

## Tests

`crates/meltingface-web/tests/viewer.rs` generates real Parquet fixtures with
the Arrow writer and covers multiple row groups, paging offsets, revision
pinning, private access, partial mirrors, escaped/truncated cells, schema
limits, malformed and oversized metadata, config/split grouping and fallback,
escaped output size, claim-before-probe, no upstream requests, and an ignored
disposable-S3 range test. The read-only MVP does not implement
CSV, JSONL, media, search, filters, aggregates, background conversion, or
dataset scripts.
