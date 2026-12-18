# Xet ingest design — accepting `huggingface_hub` 2.x uploads

Status: design (M3 work item). Supersedes the "do not implement Xet" row in
[`api-compat.md`](api-compat.md) §10.2 (line 794-796) and in the checklist (line 863).

## 0. Why this document exists

`huggingface_hub` 2.8.0 hard-requires `hf_xet` (`huggingface_hub-2.8.0.dist-info/METADATA:30`,
`hf-xet<2.0.0,>=1.8.0` on x86_64/amd64/arm64/aarch64) and branches on package availability only:

```python
# hub:_commit_api.py:396-410
if is_xet_available():
    _upload_xet_files(...)
    return
# legacy LFS path only when hf_xet is absent/disabled
```

There is no server-side veto: `preupload`'s `uploadMode` must be `lfs` or `regular`
(`hub:_commit_api.py:700-703`) and `"xet"` was removed from the LFS `transfers` list, so the client
ignores whatever we answer. The only previously documented workaround was `HF_HUB_DISABLE_XET=1`
(`api-compat.md:789-793`).

Decision: **implement the Xet ingest side** so an unmodified `hf upload` works. Downloads default
to plain HTTP/LFS; native reads can be enabled independently as described in §5.

### Reference versions (all citations pinned to these)

| Thing | Version / commit |
|---|---|
| `huggingface_hub` | 2.8.0 (`/tmp/opencode/hfsrc-2`), citations `hub:<path>:<line>` |
| `hf_xet` wheel | 1.8.2 (`hf_xet-1.8.2.dist-info`) |
| `xet-core` source | `a67f1496cf56b2d2f6ccfc00ff42992f15ea40f9`, workspace version 1.8.2 (`xet-core:Cargo.toml:26`), citations `xet:<path>:<line>` |

`hf_xet`'s Python module is a compiled `.so`; everything below is read from the Rust source in
`xet-core`, which is the same code the wheel links (same version string).

---

## 1. The full upload sequence

### 1.1 Client call graph

```
hf_api.upload_file / upload_folder / create_commit
  → preupload (batches of 256)                    hub:_upload_pipeline.py:65-66,499-501
  → _upload_files(additions in LFS mode)          hub:hf_api.py:5757-5782
      → _upload_xet_files                         hub:_commit_api.py:548-690
          → hf_xet.XetSession.new_upload_commit(token_refresh_url=..., token_refresh_headers=...)
```

Notes that matter:

* Only additions whose `_upload_mode == "lfs"` reach `_upload_files` (`hub:hf_api.py:5757-5782`),
  and **0-byte files are forced to `"regular"`** (`hub:_commit_api.py:790-794`), so empty files
  never touch Xet. They arrive base64-inlined in the commit ndjson.
* `revision` is `None` when `create_pr` (`hub:hf_api.py:5780`), which makes the token URL end in
  `/None` — see §1.2.
* `sha256` is computed *inside* `hf_xet` while chunking and backfilled into the commit operation
  (`hub:_commit_api.py:643-645, 681-685`), so the commit payload's `lfsFile.oid` is the sha256 the
  server must already have as a blob (`hub:_commit_api.py:960-972`).
* `upload_folder` with Xet never does one commit: it streams batches and commits each finished
  batch (`hub:_upload_pipeline.py:669-690`, message suffix `(part N)`, `retry_on_error=True`).
  Consequences for the server are already listed in `api-compat.md:801-819`.

### 1.2 Xet write token: the only Hub-side new route

`xet_connection_info_refresh_url` builds it (`hub:utils/_xet.py:248-281`):

```
GET {endpoint}/api/{repo_type}s/{repo_id}/xet-write-token/{revision}[?create_pr=1]
```

* `repo_type` is `model|dataset|space` → path segment `models|datasets|spaces`.
* `revision` is the branch/commit, or the literal string `None` when `create_pr` was requested
  (`hub:utils/_xet.py:274-281`, `hub:_commit_api.py:625-635`, caller `hub:hf_api.py:5780`).
* Headers: the full Hub header set **including** `Authorization` — the hub passes
  `token_refresh_headers=headers` (`hub:_commit_api.py:662-668`), unlike the CAS request headers,
  which strip auth (`hub:utils/_xet.py:351-357`).
* Response: JSON, parsed by `CasJWTInfo`
  (`xet:xet_client/src/hub_client/types.rs:8-15`):

  ```json
  {"casUrl":"https://host/xet/11111111-2222-4333-8444-555555555555","exp":1766000000,"accessToken":"..."}
  ```

  camelCase, `exp` = unix seconds. A missing/ill-formed body is `ValueError`
  (`hub:utils/_xet.py:201-203`) — but that path is only the *download* flow; for uploads the Rust
  client fetches and parses it itself:

  ```rust
  // xet:xet_pkg/src/xet_session/common.rs:41-57
  let direct_route_refresher = DirectRefreshRouteTokenRefresher::new(...);
  if endpoint.is_none() {
      let jwt_info = direct_route_refresher.get_cas_jwt().await?;   // GET the refresh route
      token_info = Some((jwt_info.access_token, jwt_info.exp));
      endpoint   = Some(jwt_info.cas_url);                          // ← our CAS base URL
  }
  ```

* Refreshes are retried like any CAS request (`xet:xet_client/src/cas_client/auth.rs:100-126`,
  `RetryWrapper::run_and_extract_json`), and a refresh is attempted when the token is within
  30 s of expiry (`xet:xet_client/src/cas_client/auth.rs:29-30, 213-225`).
* **Implementation note:** mint a long-ish `exp` (1 h) and also emit the three `X-Xet-*` headers
  that `hub:utils/_xet.py:89-111` looks for (`X-Xet-Cas-Url`, `X-Xet-Access-Token`,
  `X-Xet-Token-Expiration`, `hub:constants.py:339-344`). Cheap, and keeps older hf_xet builds
  (which parse headers) working.

### 1.3 CAS request set used by `hf_xet` 1.8.2 uploads

`RemoteClient` is the only HTTP client for CAS. Uploads touch exactly five endpoints
(`openapi/cas.openapi.yaml` is the authoritative shapes file):

| # | Request | Purpose | Our answer |
|---|---|---|---|
| 1 | `GET {cas}/v1/chunks/{prefix}/{hash}` | global dedupe probe; 200 body = a whole shard | **404** (safe) |
| 2 | `POST {cas}/v1/xorb-grants/{prefix}/{hash}` | ask for a pre-signed xorb upload | **404** (forces direct path; **not 501**) |
| 3 | `POST {cas}/v1/xorbs/{prefix}/{hash}` | upload footerless xorb | implement |
| 4 | `POST {cas}/v2/shards` | shard with NDJSON progress | **404/501** (no route) |
| 5 | `POST {cas}/v1/shards` | shard upload, JSON result | implement |
| – | `POST {cas}/v1/telemetry` | fire-and-forget metrics | 200 no-op (404 also harmless) |

Details, each with the code that drives it:

**1. Dedupe probe —** a plain `GET {cas}/v1/chunks/{prefix}/{hash}`
(`xet:xet_client/src/cas_client/remote_client.rs:169-217`,
`openapi/cas.openapi.yaml:117-141`). 200 returns a *shard body* that the client imports into its
shard cache (`xet:xet_data/src/processing/shard_interface/native.rs:151-170`,
`remote_client.rs:1237-1255`). It is only consulted for chunks with
`hash % MDB_SHARD_GLOBAL_DEDUP_CHUNK_MODULUS == 0` (modulus 1024,
`xet:xet_core_structures/src/metadata_shard/constants.rs:9-11, 21-24`). Any non-2xx that carries a
status is folded into `Ok(None)` = "not present" (`remote_client.rs:196-206`), so 404 works and
avoids the retry loop. **Answering 404 disables global dedupe and is safe**; it only costs
re-uploaded bytes. Note the prefix: the openapi enum says `default-merkledb`
(`openapi/cas.openapi.yaml:292-299`) but the client passes its configured `data.default_prefix`,
i.e. `default` (`xet:xet_runtime/src/config/groups/data.rs:109`, `shard_interface/native.rs:156`).
Accept any single path segment.

**2. Xorb grants —** `POST {cas}/v1/xorb-grants/{prefix}/{hash}` with
`{"length":N,"checksum":{"algo":"crc64nvme","value":"<decimal>"}}`
(`api_changes/update_261006_xorb_upload_grants.md:11-14`,
`remote_client.rs:471-536`). 201 = grant, 200 = xorb already exists, **404 = "server does not
offer grants"** → `XorbUploadGrantResult::Unavailable` (`remote_client.rs:404-414, 521-524`), which
makes `upload_xorb` fall straight through to `POST /v1/xorbs` (`remote_client.rs:1349-1366`).
There is also a client knob `HF_XET_CLIENT_LEGACY_DIRECT_XORB_UPLOAD=1`
(`xet:xet_runtime/src/config/groups/client.rs:79-86`, consumed at `remote_client.rs:1327-1331`)
but we must not require users to set it — **404 on grants is the intended mechanism** and the
upstream docs bless it (`api_changes/...:24-27`: "A 404 from any grant request for a xorb …
makes the client upload that xorb through `/v1/xorbs`").

**The status must be 404, not 501:** only 404 is mapped to `Unavailable`
(`remote_client.rs:521-524`); every other non-2xx from the grant route is an upload error, and 501
would first be retried 5× as a transient server error (`retry_wrapper.rs:583-591`) and then fail.

**3. Xorb upload —** `POST {cas}/v1/xorbs/{prefix}/{hash}`, `application/octet-stream`,
`Content-Length` set explicitly because the body is streamed (`remote_client.rs:306-369`,
`openapi/cas.openapi.yaml:142-180`). Response 200 JSON `{"was_inserted":bool}`
(`xet:xet_client/src/cas_types/mod.rs:20-23`); parsed with `run_and_extract_json`, so a non-2xx, an
empty body, or non-JSON is a hard failure. **The body has no footer**:

```rust
// xet:xet_data/src/processing/file_upload_session.rs:486-499
// XORBs are sent without footer - the server/client reconstructs it from chunk data.
SerializedXorbObject::from_xorb(xorb, false, compression_policy, ...)
```

so the server must rebuild it (§2.1, §4.2).

**4/5. Shard upload —** the client tries **v2 first** (`detected_shard_api_version` starts at 0 ⇒
"use 2", `remote_client.rs:130-131, 945-951`) and falls back to v1 on **404 or 501**
(`remote_client.rs:953-975`), then caches v1 for the process. v2 is NDJSON with heartbeat frames
(`remote_client.rs:864-909`, `openapi/cas.openapi.yaml:63-116` is the *reconstruction* v2; shard v2
frames are in `xet:xet_client/src/cas_client/shard_upload_v2.rs`). **Leaving `/v2/shards`
unrouted (axum → 404) is the cheap, supported answer.**

v1 shard: `POST {cas}/v1/shards`, raw shard bytes, no content-type set
(`remote_client.rs:797-842`). Response JSON `{"result":0|1[,"shard_hash":"<hex>"]}`
(`xet:xet_client/src/cas_types/mod.rs:329-343`); `result` is `0 = exists`, `1 = sync performed`,
and any 200 counts as success. `shard_hash` is optional (`serde(default)`).

**Why synchronous reconstruction is safe here:** the v1 shard POST uses a dedicated HTTP client
built with `build_auth_http_client_no_read_timeout` (`remote_client.rs:117-127, 810-811`,
rationale in the comment at `remote_client.rs:864-867`: "server-side validation can be silent for
a long time"), while v2 relies on ~20 s heartbeats. Since we serve v1 only, an idle shard request
that takes minutes is expected by the client. The xorbs and shard POST share an upload permit pool
with adaptive concurrency starting at 2 (`client.rs:232-234`), so ≤ a couple of shard requests run
at once.

**Telemetry —** `POST {cas}/v1/telemetry`, never retried, response ignored
(`xet:xet_client/src/cas_client/telemetry/sink.rs:85-90, 205-214`,
`openapi/cas.openapi.yaml:217-267`).

**Retry / status policy** (applies to every CAS call):
`5xx | 408 | 429 → transient`, `2xx → ok`, other `4xx → fatal`
(`xet:xet_client/src/cas_client/retry_wrapper.rs:583-591`), up to
`client.retry_max_attempts = 5` (`client.rs:12`), base delay 3 s, per-sleep cap 6 min, with jitter
(`client.rs:17-29`, `retry_wrapper.rs:335`). After exhaustion the upload fails — **there is no
silent fallback to LFS**, so transient 5xx from us are retried but permanent 4xx are final. 401/403
on the token route abort the whole upload.

**Which path is minimal for us:** 1 + 3 + 5 (+ token) with 2 and 4 answered 404. That is: no grant
URL, no S3-ish pre-signed uploads, no NDJSON, no CRC-64, no reconstruction endpoints.

---

## 2. Wire formats

### 2.1 Xorb (`xet_core_structures/src/xorb_object/`)

Layout, physical (`xorb_object_format.rs:915-928`):

```
<CHUNK 0><CHUNK 1>...<CHUNK N><footer><footer length: u32 le>
```

* **Chunk** = 8-byte header + payload (`xorb_chunk_format.rs:11-21`):
  `version: u8 (=0)`, `compressed_length: u24 le`, `compression_scheme: u8`,
  `uncompressed_length: u24 le`; written in that order by `xorb_chunk_format.rs:91-96`.
  `MAX_CHUNK_SIZE = 2 * 64 KiB = 128 KiB`, target 64 KiB
  (`xorb_object/constants.rs:5-29`); a header is rejected above
  `MAX_CHUNK_SIZE` unpacked / `2*MAX_CHUNK_SIZE` compressed (`xorb_chunk_format.rs:64-88`).
* **Compression schemes** (`compression_scheme.rs:19-27`): `0 = None`, `1 = LZ4`,
  `2 = ByteGrouping4LZ4` (`bg4-lz4`), `99 = Auto` (never serialized). Compression is applied only
  if it shrinks the chunk, else stored as `None` (`xorb_chunk_format.rs:125-136`). LZ4 is the
  `lz4_flex` frame format (`compression_scheme.rs:6, 13-16`).
* **Footer** = `XorbObjectInfoV1`, serialization order (`xorb_object_format.rs:434-510`):
  `"XETBLOB"(7)`, `version u8 (=1)`, `xorb_hash(32)`; then `"XBLBHSH"(7)`, `hashes_version u8`,
  `num_chunks u32`, `chunk_hashes(32*n)`; then `"XBLBBND"(7)`, `boundaries_version u8`,
  `num_chunks u32`, `chunk_boundary_offsets(4*n, compressed)`, `unpacked_chunk_offsets(4*n)`;
  then `num_chunks u32`, `hashes_section_offset_from_end u32`,
  `boundary_section_offset_from_end u32`, `_nonce_buffer[16]`.
  Fixed part = `XORB_OBJECT_INFO_DEFAULT_LENGTH = 92` bytes (`xorb_object_format.rs:32`), so
  footer bytes = `92 + 40*n`, and the trailing `u32` length field is *not* included in it
  (`xorb_object_format.rs:1012-1024`). Ident constants at `xorb_object_format.rs:18-27`.
* **Hash:** `xorb_hash = merkle over (chunk_hash, len)` leaves
  (`xet:xet_core_structures/src/merklehash/aggregated_hashes.rs:173-179`), empty ⇒ all-zero.

Reusable helper: `reconstruct_xorb_with_footer(writer, raw_data)` takes footerless bytes, parses
the chunk headers, and emits a valid footered xorb plus the computed hash
(`xorb_object_format.rs:1730-1798`). This is exactly the "server/client reconstructs it" step the
client comment refers to.

### 2.2 Shard (`xet_core_structures/src/metadata_shard/`)

```
header (48) | file info section | xorb info section | 3 lookup tables | footer (200)
```

* Header (`shard_format.rs:52-97`): 32-byte magic tag `HFR epoMetaData\0UigEj{\x81W\x83\xa5\xbd\xd9\\\xcd\xd1J\xa9`
  (`shard_format.rs:43-49`), `version u64 (=2)`, `footer_size u64`. Read `footer_size` from the
  header; do not hardcode.
* **File info** per file (`file_structs.rs:359-394`, section writer `shard_format.rs:379-404`):
  `FileDataSequenceHeader { file_hash(32), file_flags u32, num_entries u32, _unused u64 }`,
  then `num_entries × FileDataSequenceEntry { xorb_hash(32), xorb_flags u32,
  unpacked_segment_bytes u32, chunk_index_start u32, chunk_index_end u32 }`, then optionally
  `num_entries × FileVerificationEntry { range_hash(32), _unused[2] }`, then optionally
  `FileMetadataExt { sha256(32), _unused[2] }`.
  Every one of these is 48 bytes (`shard_format.rs:24-32`), bookended by an all-ones
  `FileDataSequenceHeader` guard entry (`file_structs.rs:71-79`).
  Flags: `MDB_FILE_FLAG_WITH_VERIFICATION = 1<<31`, `MDB_FILE_FLAG_WITH_METADATA_EXT = 1<<30`
  (`file_structs.rs:15-19`).
* **`sha256` is present** in `FileMetadataExt.sha256` (`file_structs.rs:307-316`) exactly when the
  `1<<30` flag is set — `hf_xet` sets it because it always computes sha256
  (`hub:_commit_api.py:643-645, 681-685`). **We still must recompute it** from the reconstructed
  bytes: an adversarial client can claim any sha256, and the commit later references whatever
  sha256 it claimed. Treat the shard value as the *expected* value to compare, never as truth.
* **Xorb info** per xorb (`xorb_structs.rs:18-32, 92-100, 174-215`):
  `XorbChunkSequenceHeader { xorb_hash, xorb_flags u32, num_entries u32, num_bytes_in_xorb u32,
  num_bytes_on_disk u32 }`, then `num_entries × XorbChunkSequenceEntry { chunk_hash(32),
  chunk_byte_range_start u32, unpacked_segment_bytes u32, flags u32, _unused u32 }`.
  `chunk_byte_range_start` is the *uncompressed* offset inside the xorb
  (`xorb_structs.rs:212-216`), so the shard gives chunk hashes + unpacked offsets but **not**
  compressed offsets; you still need the xorb's own chunk headers (i.e. our rebuilt footer).
* **Footer** (`shard_format.rs:103-200`): `version, file_info_offset, xorb_info_offset,
  file_lookup_{offset,num_entry}, xorb_lookup_{...}, chunk_lookup_{...}, chunk_hash_hmac_key(32),
  shard_creation_timestamp, shard_key_expiry, _buffer[6], stored_bytes_on_disk,
  materialized_bytes, stored_bytes, footer_offset` = 200 bytes for this layout;
  `footer_offset` is always last and must equal `file_len - footer_size`.

Parsing shortcut: `MDBInMemoryShard::from_reader(&mut cursor)`
(`shard_in_memory.rs:283-302`) fills `file_content: BTreeMap<MerkleHash, MDBFileInfo>` and
`xorb_content: BTreeMap<MerkleHash, Arc<MDBXorbInfo>>` without touching the lookup tables. That is
all we need.

Shard identity = `compute_data_hash(whole shard bytes)` (`shard_file_handle.rs:480-505` compares the
file hash against the filename-derived hash; the same value is what production returns as
`shard_hash`, `cas_types/mod.rs:337-343`).

### 2.3 Hashing

* `MerkleHash` = `DataHash` = 32 bytes (`xet:xet_core_structures/src/merklehash/mod.rs:51`).
* Chunk hash: `blake3::keyed_hash(DATA_KEY, chunk_bytes)` — i.e. **keyed** blake3, not plain
  blake3 (`merklehash/data_hash.rs:294-297`).
* Internal node: `blake3::keyed_hash(INTERNAL_NODE_HASH, concat(child hashes))`, a different key so
  leaf/internal cannot collide (`data_hash.rs:318-322`).
* `file_hash(chunks) = aggregated_node_hash(chunks).hmac(&[0u8;32])`, where `aggregated_node_hash`
  builds the branching-factor-4 merkle tree (`aggregated_hashes.rs:5-60, 180-195`).
* Shard range verification: `range_hash_from_chunks` = `blake3::keyed_hash(&VERIFICATION_KEY,
  concat(chunk hashes))` with a **hard-coded public key** (`chunk_verification.rs:3-17`). It is a
  structural check (proof the uploader knows the chunks), not a secret.

### 2.4 What we must validate (threat model: client is untrusted)

For a footerless xorb:

1. `num_chunks ≤ MAX_XORB_CHUNKS = 8192`, total bytes `≤ MAX_XORB_BYTES = 64 MiB`
   (`xorb_object/constants.rs:16-25`); enforce a hard body cap server-side anyway.
2. Each chunk header parses, `version ≤ 0`, lengths within `MAX_CHUNK_SIZE`
   (`xorb_chunk_format.rs:64-88`), decompression succeeds (`compression_scheme.rs:112-140`), and
   the trailing bytes after the last chunk are consumed exactly.
3. `xorb_hash(computed chunk hashes) == hash in URL`. `XorbObject::validate_xorb_object`
   does 1-3 for a *footered* xorb, including boundary consistency and "no extra bytes"
   (`xorb_object_format.rs:1079-1164`). Since we rebuild the footer ourselves, run
   `reconstruct_xorb_with_footer` → compare the returned hash with the URL hash → then
   `validate_xorb_object` on the rebuilt bytes is redundant but cheap and worth keeping in debug.

For a shard:

4. `MDBInMemoryShard::from_reader` succeeds, header tag/version match, `footer_offset` consistent,
   every section index in range, entry counts bounded (`num_entries` × 48 bytes must fit).
5. For every file: `metadata.file_hash == file_hash(chunk hashes of all segments in order)`
   (`aggregated_hashes.rs:193-195`). This binds the claimed file hash to the claimed chunk list.
6. For every segment, the referenced chunk hashes must equal the hashes we computed from the xorb
   we stored (compare against the shard's own xorb-info entries *and* our xorb footer). This is
   what stops "reconstruct file X from unrelated xorbs".
7. For every segment with a verification entry, `range_hash_from_chunks(segment chunk hashes) ==
   entry.range_hash` (`chunk_verification.rs:11-17`).
8. `sum(segment.unpacked_segment_bytes) == file size claimed at commit` and
   `sha256(reconstructed bytes) == metadata_ext.sha256`.
9. Missing xorbs or missing `metadata_ext` ⇒ `400`, not a partial accept.

---

## 3. Crates: availability, license, weight, reuse

All five workspace packages are **published on crates.io** at the same version as HEAD (verified via
the crates.io API, 2026-12-18):

| Package (lib name) | crates.io name | version | notes |
|---|---|---|---|
| `xet_core_structures` | `xet-core-structures` | 1.8.2 | formats, hashes, shard/xorb code — **the one we want** |
| `xet_client` | `xet-client` | 1.8.2 | HTTP CAS client + test servers |
| `xet_data` | `xet-data` | 1.8.2 | chunking/dedup pipeline (client side) |
| `xet_runtime` | `xet-runtime` | 1.8.2 | config/runtime glue |
| `xet_pkg` | `hf-xet` | 1.8.2 | what the Python wheel wraps |

* **License:** Apache-2.0 (`xet:Cargo.toml:28`, `LICENSE`). Compatible with our
  `AGPL-3.0-or-later` (Apache-2.0 is GPLv3-compatible). Keep the NOTICE/attribution.
* **Edition / MSRV:** `edition = "2024"` (`xet:Cargo.toml:27`) ⇒ needs Rust ≥ 1.85, which we already
  declare.
* **Weight:** `xet-core-structures` depends on `xet-runtime`
  (`xet_core_structures/Cargo.toml:19-40`), and `xet-runtime` pulls `reqwest`, `sysinfo`,
  `tracing-appender`, `jiff`, `colored`, `konst`, `pastey`, `dirs`, `whoami`, `oneshot`, `libc`
  (`xet_runtime/Cargo.toml:2-34`). Expect roughly +100 transitive crates and a noticeable clean
  build time increase; none of them are exotic. Runtime cost is nil if we never call into
  `xet_runtime`'s logging/config init — the format code only uses the
  `test_configurable_constants!` macro for a handful of constants
  (e.g. `xorb_object/constants.rs:1-26`), which are lazy `LazyLock`s over env.
* **Can we reuse `LocalServer` handlers?** No:
  * They are behind the non-default `simulation` feature
    (`xet:xet_client/Cargo.toml:83-91`, `cas_client/simulation/mod.rs:44-48`), which additionally
    enables `axum`, `tower-http`, `clap`, `human-bandwidth`.
  * They are wrappers over a `DirectAccessClient`, not storage logic — e.g. `post_shard` forwards
    the body to `client.upload_shard(...)` (`local_server/handlers.rs:756-779`,
    `store_uploaded_xorb` at `handlers.rs:594-613`).
  * Their shapes/quirks are however an excellent **reference** for our own routes: route table at
    `local_server/server.rs:204-249` (`/v1/chunks`, `/v1/xorbs`, `/v1/xorb-grants`,
    `/v1/xorb-commits`, `/v1/shards`, `/v2/shards`, `/v1/telemetry`), and they answer grants with
    404 when disabled (`handlers.rs:630-632`), which is exactly our plan.

**Recommendation:** depend on **`xet-core-structures` only** (Apache-2.0, published) and write our
own axum routes. Do not depend on `xet-client`/`xet-data` — we are implementing the server side of a
protocol they implement the client side of, and `xet-client` would drag in the whole reqwest
stack + TLS for nothing.

---

## 4. Reconstruction design for meltingface

### 4.1 Storage layout

```
$DATA/
  xet/repos/{repo_uuid}/xorbs/{ab}/{cd}/{<64 hex merklehash>}.xorb   xorb + rebuilt footer
  xet/repos/{repo_uuid}/shards/{aa}/{bb}/{<64 hex data hash>}        raw shard (audit/replay)
  xet/repos/{repo_uuid}/tmp/                                        in-flight xorb bodies
```
`xet/` lives next to `blobs/` on the same filesystem so the final rename into the blob store is
atomic (`crates/meltingface-store/src/fs.rs:1-14`). Xorb writes follow the same
tmp → fsync → rename rule as blobs.

SQLite (new tables, `meltingface-db`):

```sql
xet_shard(
  shard_hash      BLOB PRIMARY KEY,   -- compute_data_hash(shard bytes)
  repo_uuid       TEXT NOT NULL,
  revision        TEXT NOT NULL,
  received_at     INTEGER NOT NULL,
  file_count      INTEGER NOT NULL,
  reconstructed_at INTEGER,           -- NULL while in flight
  error           TEXT
);
xet_xorb_ref(xorb_hash BLOB, shard_hash BLOB, PRIMARY KEY(xorb_hash, shard_hash));
```

`xet_xorb_ref` is what makes GC and idempotency safe; it also gives us a cheap "was this xorb
already here" answer.

### 4.2 Ingest: `POST /v1/xorbs/{prefix}/{hash}`

1. Stream the body into `xet/tmp/` with a hard cap (`xet.max_xorb_bytes`, default 96 MiB — client
   limit is 64 MiB, `xorb_object/constants.rs:16-19`), hashing nothing yet.
2. If `xet/xorbs/.../{hash}.xorb` exists → discard tmp, return
   `200 {"was_inserted": false}`. (No body decode at all in the common re-upload case.)
3. Rebuild the footer: `reconstruct_xorb_with_footer(&mut out, &staged_bytes)` while walking the
   chunk headers (`xorb_object_format.rs:1730-1798`). Compare the returned `MerkleHash` with the
   URL hash → mismatch ⇒ `400`.
4. fsync + rename into `xet/xorbs/.../{hash}.xorb`, insert a row, return
   `200 {"was_inserted": true}`.

Memory: `reconstruct_xorb_with_footer` takes `&[u8]`, so map the staged file
(`memmap2`) instead of reading it into a `Vec` — otherwise 4 concurrent 64 MiB uploads cost 256 MiB
of RSS for no reason. Step 1 must still validate chunk framing incrementally if we want to reject
garbage early; simplest acceptable version is "stage, then mmap and validate".

### 4.3 Ingest: `POST /v1/shards` (synchronous reconstruction)

```
1. read body (cap xet.max_shard_bytes, default 256 MiB) → shard_hash = compute_data_hash(bytes)
2. if xet_shard row exists with reconstructed_at NOT NULL → 200 {"result":0}
3. parse: MDBInMemoryShard::from_reader (shard_in_memory.rs:283-302)
4. structural validation (2.4 items 4-7); every referenced xorb must exist locally → 400 otherwise
5. for each file in file_content:
       reconstruct → BlobStore::put_stream(Some((sha256, size)), stream)   (fs.rs:62-98)
6. mark row reconstructed, return 200 {"result":1[,"shard_hash":"<hex>"]}
```

Why synchronously inside the shard POST:

* The client's very next action is the commit (`hub:hf_api.py:5595`), and the commit payload only
  carries `lfsFile.oid = sha256` (`hub:_commit_api.py:960-972`). If the blob is not in the store
  when the commit handler runs, the commit must fail or block. Doing the work before answering the
  shard POST makes "blob exists before commit" a hard invariant with **no** cross-handler
  coordination, no job table polling, no race.
* The v1 shard client has **no read timeout** (`remote_client.rs:117-127, 810-811`), so a
  multi-minute silent POST is explicitly supported. (This is the single strongest argument for v1
  only and synchronous work.)
* Retries make it safe: a 5xx after partial work is retried up to 5 times, and reconstruction is
  idempotent because `put_stream` is content-addressed and the shard row records
  `reconstructed_at` only after all files succeed.

Guard rails for a 50 GB file:

* Stream one **chunk** at a time: `XorbObject::get_bytes_by_chunk_range(&mut reader, i, i+1)`
  (`xorb_object_format.rs:1235-1258`) on a footered xorb, inside `spawn_blocking`, pushing
  `Bytes` into a bounded `tokio::sync::mpsc` (depth 64 ⇒ ≤ 8 MiB in flight) that feeds
  `put_stream`. Peak memory is O(chunk), not O(file).
* One reconstruction at a time per shard, `xet.reconstruct_concurrency` (default 2) globally;
  the work is CPU bound (LZ4 + sha256), roughly 300-800 MB/s per core on model weights.
* Before starting, check free space against `sum(unpacked_segment_bytes) + reserve` using the
  existing `storage_reserve_bytes` config (`crates/meltingface-core/src/config.rs:33-40`).
* Consider a soft cap (`xet.max_file_bytes`, default unlimited) purely to fail fast on absurd
  shards; a 50 GB file legitimately takes ~1-2 minutes of CPU.

Idempotency:

* Duplicate shard POST (retry) → `xet_shard.reconstructed_at` short-circuits, `put_stream` would
  also be a no-op (`fs.rs:100-118`: rename onto an existing identical blob discards the temp).
* Concurrent duplicate shard POSTs → per-`shard_hash` advisory lock (a `DashMap`/mutex keyed by
  hash) so we do not reconstruct twice.

### 4.4 Dedupe, GC, disk overhead

* **Xorb dedupe** happens for free on our side: `POST /v1/xorbs` with an existing hash inserts
  nothing. Re-uploading the same model a second time costs network but no disk.
* **Do not delete xorbs eagerly.** The streamed `upload_folder` pipeline commits batch N while the
  client keeps a resumed session shard manager that may reference xorbs from batch N-1
  (`shard_interface/native.rs:119-135, 170-190`). Deleting a xorb that a later batch still
  references turns a working upload into a hard `400`.
* GC: nightly job deleting `xet/xorbs/**` entries whose newest referencing shard is older than
  `xet.xorb_retention` (default 30 days), plus shard rows older than `xet.shard_retention`
  (default 90 days). Keep it configurable; retention of 0 means "keep forever".
* **Disk overhead:** xorbs are stored compressed (LZ4/BG4-LZ4, usually ≈1.0× for already-compressed
  weights since compression is skipped when it does not shrink, `xorb_chunk_format.rs:125-136`),
  and the reconstructed blob is the raw file. So the first upload of any content costs up to
  **~2× the file size** until GC runs, settling at ~1× after retention expires. This is the price
  of serving downloads from the plain blob store; document it (`xet.xorb_retention` is the lever).
* Cross-user/cross-repo dedupe is *not* lost by 404-ing `/v1/chunks`: our blob store is already
  content-addressed and shared (`plan.md` §3.2), so a re-upload of the same bytes lands on the same
  blob. We only pay the network + CPU.

---

## 5. Opt-in native downloads (P1)

Set `MELT_XET_READS_ENABLED=true` (TOML: `xet_reads_enabled = true`) and leave `MELT_XET_ENABLED`
on. Set `MELT_PUBLIC_URL` to the external Hub URL; clients must be able to reach the token and
CAS URLs it generates. Leave reads off for the default HTTP/LFS behavior.

1. Shard ingest writes a per-repo `read-v1/{ab}/{cd}/{sha256}` manifest only after its complete
   verification pass and the existing LFS object/grant bookkeeping. The manifest ties the verified
   SHA-256 and size to a Xet file hash and ordered xorb chunk ranges. The first verified layout
   for a SHA-256 stays stable. Xorb and manifest installs use same-filesystem, no-replace hard
   links from the staging directory so concurrent uploads cannot change a xorb's encoded offsets.
2. An authorized, non-ranged resolve `HEAD` with `Accept: application/vnd.xet-fileinfo+json`
   adds `X-Xet-Hash` and `X-Xet-Refresh-Route` only if it resolves a local LFS pointer with a
   matching manifest and the backing xorbs exist at their recorded sizes. The refresh URL includes
   the pinned commit and URL-safe encoded file path. ETag, size and direct `GET`/`Range` semantics
   are unchanged. No `xetHash` is published by tree or paths-info.
3. The refresh route repeats the normal Hub read checks and resolves that exact file. Its
   short-lived read token is scoped to a repository UUID and one verified file, and records the
   originating Hub credential's ID (or anonymous access). No Hub credential is sent to CAS.
4. `/xet/{uuid}/v1/reconstructions/{file_hash}` returns real ordered terms and short-lived, signed
   fetch URLs. File byte ranges are rounded only to the overlapping chunks; the client discards
   bytes before and after its range. V2 reconstruction returns 404 so native clients use v1.
5. `/xet/{uuid}/v1/fetch_term?grant=...` accepts only the exact signed HTTP byte range and streams
   the stored serialized chunks (not the footer) in 64 KiB buffers. Both CAS requests recheck the
   live repository, original token/account, normal read permission and repo-scoped LFS grant or
   reference. Bearer and fetch grants are not interchangeable. Treat fetch query strings as
   credentials and exclude them from reverse proxy access logs.

**Fallback and upgrades:** Git/LFS-only uploads, imports, mirrors, and all pre-upgrade Xet ingests
without a manifest stay on HTTP. Old raw shards are not proof of completed ingestion and are not
indexed on startup; re-upload via native Xet to create a verified manifest. Manifests written by
this version persist even if advertising is disabled, and travel with the Xet directory in an
offline backup. Missing or truncated backing xorbs suppress advertising. Files with more than
8192 segments, or which otherwise lack a usable manifest, stay on HTTP. `HF_HUB_DISABLE_XET=1`
also selects HTTP. If a client has already selected native Xet, a later fetch failure is not an
automatic HTTP retry in `huggingface_hub`; disable Xet on the client to retry over HTTP. The plain
HTTP client path still has its 50 GB limit. See [`tests/xet_read/README.md`](../tests/xet_read/README.md)
for separate native and large-file regressions.

---

## 6. Auth model

* `casUrl = "{public_url}/xet/{repo_uuid}"` — absolute, **no trailing slash**, because the client
  concatenates `format!("{}/v1/...", endpoint)` (`remote_client.rs:177, 313, 484, 808`).
  `hf_xet` keys its local shard cache and staging directories by the full endpoint
  (`xet:xet_data/src/processing/configurations.rs`, `compute_cache_path`). A stable URL per UUID
  lets one client upload identical content to separate repos without reusing the first repo's
  deduplication metadata in the second.
* `accessToken`: compact HMAC-signed bearer, format
  `mfx1.<base64url(payload)>.<base64url(HMAC-SHA256(key, "mfx1."+payload))>`; payload
  `{"r":"<repo_uuid>","t":"<revision>","s":"write","e":<unix exp>}`. `hmac` 0.13
  (RustCrypto, tiny, no_std-capable); verification is constant-time via
  `Mac::verify_slice`.
* Key: derived with `HMAC-SHA256(secret, "xet-v1")` from the single race-safe server secret at
  `$DATA/secret.key` (or `secret_key_file`, mode 0600, created on first boot). LFS upload URLs
  derive a different key (`lfs-upload-v1`), so a token from one family can never be replayed
  against the other. Rotating the secret invalidates in-flight tokens only (≤ 2 h).
* Lifetime: `exp = now + 3600`. The client refreshes at `exp - 30 s`
  (`auth.rs:29-30, 224`) and re-fetches the token route, which costs one cheap GET.
* Authorization of the token route itself: the normal meltingface bearer token, requiring write
  (or read when `?create_pr=1`) on `{repo}`. Unknown/unauthorized revision ⇒ 404 `RevisionNotFound`
  so the upload aborts with a clear client error instead of a mystery 500.
* How the token is presented to CAS: `Authorization: Bearer <accessToken>`
  (`xet:xet_client/src/common/http_client.rs:355-362`), plus `X-Xet-Session-Id`
  (`xet:xet_client/src/cas_types/mod.rs:17-20`) which we accept and ignore.
* Scope binding: a write token's signed UUID must match the UUID in the CAS URL before lookup
  or storage access. Unscoped CAS upload paths return `404`. **Xet data is isolated per
  repository**: xorbs, shards and staging live under `{data}/xet/repos/{repo_uuid}`, so a shard
  uploaded to repo B can only reconstruct chunks B itself uploaded. Reconstructed oids
  additionally get a repo-scoped upload grant (see
  `api-compat.md` §8.8) so the commit that follows can only claim them for that repository.
* Reject `exp` in the past, wrong signature, wrong scope, and `rev` mismatches; respond 401 with the
  Hub error body shape (`api-compat.md:107-120`) so the client surfaces something readable.

---

## 7. Test plan

Harness: pytest with the venv at `/tmp/opencode/hfsrc-2` (`huggingface_hub` 2.8.0 + `hf_xet`
1.8.2, verified installed), `HF_ENDPOINT=http://127.0.0.1:<port>`, real tokens. **No
`HF_HUB_DISABLE_XET`** — the point is to exercise the Xet path. Assert `hf_xet` is importable and
`is_xet_available()` is True at the start of every test.

Positive paths:

1. `upload_file` a 1 MiB random file → commit succeeds, `GET /resolve/main/<path>` returns identical
   bytes and `ETag == sha256`.
2. `upload_folder` of ~300 small files (crosses the preupload batch of 256 and the adaptive commit
   batching, `hub:_upload_pipeline.py:65, 669-690`) → all files present, several commits with
   `(part N)` messages.
3. `create_commit` with two `CommitOperationAdd`s → single commit, both blobs present.
4. `create_pr=True` → token route hit with `/None?create_pr=1`, PR ref created, commit lands on it.
5. Re-upload the identical file (second commit in the same process, and a second process) →
   succeeds; assert xorbs were re-sent but `xet/xorbs` count did not grow.
6. `upload_file(..., create_pr=False, revision="branch")` and a non-`main` branch.

Edge cases:

7. 0-byte file → must go through the `regular` path (`hub:_commit_api.py:790-794`): commit contains
   base64 content, no Xet traffic. Assert our commit handler stores a normal git blob.
8. File exactly 64 KiB and exactly 128 KiB, and 64 MiB (single xorb, `MAX_XORB_BYTES`) → chunk
   count and shard reconstruction stay consistent.
9. File of 1 GiB (sparse/random) → memory ceiling assertion (RSS < ~256 MiB during shard POST),
   wall-clock bound, blob sha256 correct.
10. 50 GB single file → `@pytest.mark.slow`, run once on a big disk; assert streaming (RSS flat),
    reconstruction completes, no OOM. Mark as manual if CI storage is insufficient.
11. Interrupted shard POST: proxy that drops the first `/v1/shards` connection after 200 ms → client
    retries (5 attempts) and the upload still succeeds; no orphan half-written blobs.
12. Shard referencing an unknown xorb (hand-crafted test shard) → 400, client surfaces an error, no
    blob written.
13. Shard with a lying `metadata_ext.sha256` → reconstruction error, 400, blob absent (assert the
    blob store still has no such oid).
14. Token expiry mid-upload: set `exp = now + 5` for a test run → client refreshes and the upload
    completes.
15. Grants disabled: assert the client sent `POST /v1/xorb-grants/...` and got 404, then used
    `POST /v1/xorbs` (assert via request log).
16. `/v2/shards` 404 → assert the client retried as v1 and cached v1 (`detected_shard_api_version`).
17. Download of the uploaded file with `HF_HUB_DISABLE_XET` unset and server read opt-in off →
    plain HTTP path, no `X-Xet-*` headers in our HEAD response. Test opt-in reads separately (§5).

Negative/robustness:

18. Oversized xorb body (100 MiB) → 413/400, no file created.
19. Fuzzed chunk headers (bad compression byte, 3-byte overflow) → 400, no panic.
20. Token for repo A used against repo B's shard → rejected.

---

## 8. Effort, risks, task breakdown

### Effort

| Work | Estimate |
|---|---|
| `meltingface-xet` format layer (xorb rebuild+validate, shard parse+validate, hashing, tests) | 4-5 d |
| CAS routes: token (mint/verify), `/v1/xorbs`, `/v1/shards`, 404 stubs, request logging | 3-4 d |
| Reconstruction pipeline (chunk-streamed → `put_stream`, concurrency, disk guards) | 4-5 d |
| DB tables, idempotency, per-shard locking, xorb refcounts | 1-2 d |
| GC / retention job, metrics | 1-2 d |
| End-to-end tests with the real client, edge cases, docs | 4-5 d |
| **Total** | **~3-4 weeks** (fits M3's 2-3 week envelope if the format layer is delegated in parallel and the 50 GB case is deferred) |

### Top risks

1. **Client version drift.** Everything here is pinned to `hf_xet` 1.8.x. A future 1.9/2.x may make
   v2 shards mandatory, or make grants mandatory (they already default to grants). Mitigation: keep
   the 404-based downgrades (they are documented fallbacks, not hacks), pin the test venv, and add a
   CI job that runs against `hf_xet` latest to detect drift early.
2. **Trusting the client.** The shard is a client-authored description of files; only the checks in
   §2.4 make it safe. Skipping "recompute sha256" or "chunk hashes must match our xorb" would let a
   user publish arbitrary content under another file's oid — a real integrity bug.
3. **Long-running shard POST.** Synchronous reconstruction is only safe because v1 shard uploads
   have no read timeout; a reverse proxy in front of meltingface (nginx `proxy_read_timeout`
   60 s default!) would kill the request. Must set `proxy_read_timeout` ≥ 600 s for `/xet/` or
   document it. This is the most likely production foot-gun.
4. **Disk amplification.** Up to 2× per newly uploaded byte until GC. A 50 GB upload needs 100 GB
   free. Needs the free-space precheck plus a clear error.
5. **Dependency weight / build time** from `xet-runtime` → `reqwest`/`sysinfo` for format code only.
6. **xet-core is a moving target** (edition 2024, frequent API churn, `pub` surface not semver
   stable across minor versions). Pin `=1.8.2`, wrap everything behind our own module, and keep the
   number of call sites small.
7. **Shard variants.** Production CAS re-serializes and may accept shards with extra sections or v1
   footer versions (`MDB_SHARD_HEADER_VERSION`/`FOOTER_VERSION` checks at `shard_format.rs:57-59,
   186-195`). Unknown-but-valid variants should be logged with the raw shard retained
   (`xet/shards/...`) so we can add support without asking the user to re-upload.

### Task breakdown for crate `meltingface-xet`

```
crates/meltingface-xet/
  src/lib.rs            re-exports; feature "tests"
  src/error.rs          XetError (400/413/500 mapping to Hub error bodies)
  src/format/xorb.rs    stage body, rebuild footer, validate hash, chunk iteration
  src/format/shard.rs   MDBInMemoryShard parse + the §2.4 validation pass
  src/format/hash.rs    file_hash / xorb_hash / range_hash / sha256 + MerkleHash helpers
  src/token.rs          mint/verify HMAC bearer tokens, scope + expiry checks
  src/cas.rs            axum Router: /v1/xorbs, /v1/shards, /v1/chunks, /v1/xorb-grants, /v1/telemetry
  src/cas/auth.rs       Bearer extraction → XetScope extractor (repo, rev, write)
  src/store/xorb.rs     xet/xorbs layout, tmp staging, put-if-absent, refcounts
  src/store/shard.rs    xet/shards layout + DB rows (uses meltingface-db)
  src/reconstruct.rs    shard → per-file chunk stream → BlobStore::put_stream
  src/gc.rs             retention sweep (tokio interval task, spawned by melt)
  tests/                format round-trip (from xet-core fixtures), token, route tests
```

Integration points:

* `crates/meltingface-api`: mount `xet::router()` under `/xet`; add
  `GET /api/{t}s/{repo}/xet-write-token/{rev}` to the existing API router (it belongs to the Hub
  surface, not to CAS).
* `crates/meltingface-core/src/config.rs`: add an `xet: XetConfig` section
  (`enabled`, `max_xorb_bytes`, `max_shard_bytes`, `reconstruct_concurrency`, `token_ttl_secs`,
  `xorb_retention_days`, `shard_retention_days`, `signing_key`).
* `crates/meltingface-store`: no change needed; `put_stream(Some((oid,size)), stream)` is exactly
  the primitive reconstruction wants (`crates/meltingface-store/src/store.rs:44-53`).
* `melt`: spawn the GC task when `config.xet.enabled`.
* `docs/api-compat.md`: replace §10.2's "do not implement" with a pointer to this document, and keep
  `HF_HUB_DISABLE_XET=1` as the documented escape hatch for older clients.

### Implementation order

1. Token route + a 404-only CAS router; verify with a real `upload_file` that the client gets as far
   as the first xorb POST (proves the auth/URL plumbing before any format work).
2. Xorb ingest + validation (single-file uploads then succeed up to the shard POST).
3. Shard parse + validate + synchronous reconstruction; first green end-to-end `upload_file`.
4. `upload_folder` (many commits, dedupe, concurrency), then edge cases, then GC/metrics.
