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
  ordered tree entries, 256 KiB of path text, and at most 100 Parquet files.
  A browser `file` parameter is accepted only when it exactly matches one of
  those tree paths. No host filesystem path is derived from it.
- If README frontmatter explicitly declares `configs[].data_files[].path` and
  `split`, discovered paths are grouped by config and split using a small
  literal `*`/`?` glob matcher. Missing or malformed metadata falls back to a
  flat path selector. Values are never guessed from path names.
- Every row count is labelled as belonging to the selected file only. Split
  totals are not shown, so a partial mirror can never look like a complete
  dataset. A missing LFS object is reported as a missing file, separately from
  a revision with no Parquet files.

## Authorization and storage

- Preview requests use the repository read check already applied to the card
  page. Private repositories return the normal 404 page to anonymous callers
  and users without access.
- Before asking the shared blob store for metadata or bytes, an LFS pointer is
  checked with the repository-scoped claim check (`repo_lfs_refs` or an
  unexpired upload grant). Unclaimed objects in the shared store are reported
  as missing and are never probed.
- LFS Parquet files are read through the configured `BlobStore` with bounded
  `open_range` requests for the footer, selected column chunks, and page data.
  The viewer never requests upstream URLs and never runs dataset scripts.
- Regular Git-stored Parquet files (for example small files committed without
  LFS) are read through the Git blob store up to 16 MiB and then served from a
  bounded in-memory range source. They do not use host filesystem paths.
- Local filesystem blob storage is the verified path for this change. The same
  range adapter is implemented over the existing store trait for S3-compatible
  storage, but S3 dataset previews have not been verified here and should not
  be treated as supported until the ignored S3 test is run against a disposable
  endpoint.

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
| Total bytes fetched per preview | 64 MiB |
| Regular Git Parquet file | 16 MiB |
| Preview rows per page | 25 |
| Maximum page number | 100,000 |
| Column name / schema text | 256 B / 64 KiB |
| Cell text | 256 bytes (truncated, UTF-8 boundary safe) |
| Preview payload text | 512 KiB |
| Concurrent preview jobs | 2 |
| Preview job lifetime | 8 seconds |

Codecs: `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `BROTLI`, `LZ4` (Hadoop framing),
`ZSTD`, and `LZ4_RAW`. `LZO`, encrypted/external column chunks, and unknown
codecs are unsupported.

Types: booleans; signed/unsigned 8/16/32/64-bit integers; 32/64-bit floats;
UTF-8 and large UTF-8 strings; binary and large binary; `Date32`/`Date64`; and
timestamps in second/millisecond/microsecond/nanosecond units. Nested types,
lists, maps, structs, decimals, `Float16`, time-of-day, and dictionary arrays
are unsupported. Cell text is HTML-escaped by the template and control
characters are neutralized.

The footer and every selected row group are validated against these limits
before decode. Column offsets must lie inside the file before the footer, and
selected column chunks are scanned with a bounded compact-Thrift page-header
parser to verify page counts, sizes, and cumulative decompressed budgets before
the maintained `parquet`/`arrow` reader decodes rows. The reader ignores
embedded Arrow schema metadata and does not load page indexes.

## Tests

`crates/meltingface-web/tests/viewer.rs` generates real Parquet fixtures with
the Arrow writer and covers multiple row groups, paging offsets, revision
pinning, private access, partial mirrors, escaped/truncated cells, schema
limits, malformed and oversized footers, config/split grouping and fallback,
and an ignored disposable-S3 range test. The read-only MVP does not implement
CSV, JSONL, media, search, filters, aggregates, background conversion, or
dataset scripts.
