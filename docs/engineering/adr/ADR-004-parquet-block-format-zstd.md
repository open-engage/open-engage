> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-004: Parquet block format with Zstandard compression

- **Decision ID / Title:** ADR-004 — Parquet block format (Zstd, dictionary/encodings, row-group statistics, promoted property columns)
- **Status:** Owner-approved 2026-12-31 (implementation contract); EXP-002 format/codec evidence published (2026-12-31); FMT-002 implemented 2026-12-31 with two recorded deviations (parquet 60.3.0 writer cannot emit page CRCs; `zstd-sys` bundled C build replaces the "pure Rust" wording); codec/size defaults proposed from EXP-002; EXP-003 measured 2026-12-31 (quiet-host run `20261231T192823Z`, §4 satisfied) and recommends per-column chunks under the pre-registered rule (wide projection ~17–18% slower, storage +0.55%, owner decision/new format version pending); EXP-004 measured 2026-12-31 (reference 512 B fixture, 65,536-row blocks, 5 fresh PostgreSQL 18.7 runs: direct row-log COPY WAL 1853.3 B/event, DB 1055.5; block-direct EXTERNAL WAL 97.3, DB 94.6 (compressed 91.0); hybrid steady 94.6, job WAL 3198.5; 2× headroom sufficient / 1.3× insufficient; promoted columns +1.72 B/event (1.92%); explicit >20% row-log WAL variance waiver disclosed; owner OQ-05 default decision pending)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The repository has no Arrow, Parquet, DataFusion or DuckDB dependency in the workspace; analytics currently scan JSONB rows in PostgreSQL [V: `CURRENT_STATE.md` §6, `TECHNICAL_DEBT.md` TD-11]. ADR-003 introduces immutable columnar blocks stored in `events.event_blocks.data BYTEA` with a manifest. The block format now determines what can be pruned, decoded, compressed, evolved and verified over the life of retained events.

The format must serve two readers: the analytical engine (provisional DataFusion, ADR-008) and migration/export/erasure jobs. It must be versioned so defaults can change without corrupting old blocks, and it must not turn optional tooling into a mandatory service.

## Problem

Choose the physical columnar format for sealed event blocks, including compression, encodings, statistics, schema evolution and checksums, and decide whether blocks are stored as whole Parquet files in `BYTEA` or split into separate column chunks.

## Requirements / constraints

- **Mature, open columnar format** with Rust readers/writers and native integration with the analytical engine; no custom binary format unless Parquet fails.
- **Storage economics:** Zstandard compression, dictionary/appropriate encodings, row-group statistics and promoted property columns for registered event types/properties.
- **Selective reads:** projection and predicate pushdown at least at decode/row-group level; column-chunk storage is evaluated, not assumed.
- **PostgreSQL-only storage:** the encoded block bytes are stored in PostgreSQL `BYTEA`; no mandatory object store.
- **Versioning and integrity:** explicit block `format_version`, writer Arrow/Parquet schema, algorithm/codec metadata, checksums verified before commit and on read.
- **Deterministic logical preservation:** encoding is lossless for the canonical envelope and properties; unknown properties remain recoverable.
- **Calibration by experiment:** block size, row-group size, Zstd level and promoted-column defaults remain parameters until `EXP-002`/`EXP-003`/`EXP-004`; EXP-002 now supplies measured format/codec/size evidence and proposed defaults, EXP-003 is now measured (per-column-chunk recommendation pending owner decision) and EXP-004 is measured (reference-fixture WAL/TOAST/promoted/compaction evidence; OQ-05 owner default decision pending).

## Alternatives

1. **Apache Parquet files with Zstd (selected).** Mature columnar format with row-group/column statistics, dictionary and multiple encodings, projection pushdown, broad independent readers and DataFusion support; Zstd gives a tunable compression/CPU trade-off.
2. **Arrow IPC file format.** Excellent in-memory/interprocess representation with zero-copy potential, but less mature as a long-term compressed archival format with rich row-group statistics and ecosystem durability; retained as the in-memory representation only.
3. **Custom binary block format.** Could minimize overhead for the exact event schema and Zstd framing, but requires owning format evolution, corruption handling, encodings, pruning, readers and tooling forever — rejected.
4. **ORC.** Mature columnar format with good compression and statistics, but weaker fit for the Rust/Arrow/DataFusion stack and existing ecosystem.
5. **Compressed JSON blobs / JSONB rows.** Trivial to write and read as whole objects, but no column projection, typed encodings or row-group statistics; analytical cost stays row-like.

## Research evidence

- Apache Parquet format specification (row groups, column chunks, pages, encodings, statistics, footer metadata): https://parquet.apache.org/docs/file-format/ and https://parquet.apache.org/docs/.
- Apache Arrow columnar format and IPC as in-memory/stream representation: https://arrow.apache.org/docs/format/Columnar.html.
- Zstandard RFC 8878: https://www.rfc-editor.org/rfc/rfc8878; Zstandard compression format and frame format documentation referenced there.
- Repository evidence: `CURRENT_STATE.md` §5–§6; `TECHNICAL_DEBT.md` TD-01, TD-11; `specifications/storage-format.md` (target).
- Workstream notes: `docs/engineering/research/storage-formats.md`, `docs/engineering/research/compression.md`, `docs/engineering/research/analytics-engines.md`.

## Experimental evidence

### EXP-002 — run 2026-12-31 (**Measured (this goal)**)

- **Artifacts:** run directory (historical artifact or harness removed; not current evidence) and [evidence](../evidence/EXP-002.md) (`20261231T152428Z`, base commit `1bb213e` with untracked harness/result files).
- **Method:** deterministic canonical-JSON fixture (seed `20261231`): sparse 256 B, reference 512 B, typical 1,024 B, verbose 4,096 B; promoted columns plus canonical properties JSON. Parquet+Zstd levels 1/3/6/9, fixed 65,536-row row groups plus calibrated fixed-row-group block configs (hand-picked 16,384/4,096 rows), dictionary on/off, page checksums on; Arrow IPC uncompressed and Zstd 3; row-log/JSONB baseline on disposable PostgreSQL 18.7 (direct COPY into fresh schema, not the Rust engine). Single Apple M1 host/process, PyArrow 24.0.0, single-threaded codecs; timing N=100,000 ×5 runs, full streaming N=1,000,000 single run, row baseline N=50,000 ×5.
- **Headline (default Parquet+Zstd level 3 / 65,536-row groups):** 1M compressed bytes/event sparse **48.0**, reference **91.0**, typical **150.0**, verbose **494.9**; row-log total at 50k **717.9 / 1053.7 / 1874.3 / 2290.0 B/event**; row/Parquet ratios **14.96× / 11.58× / 12.50× / 4.63×**. Reference acceptance met (11.58× ≥2×; default encode **1.73 µs/event** ≤100 µs). 100k median decode incl external SHA-256: 0.38 / 0.57 / 0.81 / 2.65 µs/event.
- **Codec trade-off:** reference 100k medians across Zstd levels 1/3/6/9: 92.8/91.4/84.8/78.2 B/event and 1.34/1.73/4.04/6.83 µs/event encode; verbose: 502.6/495.4/466.6/421.6 B/event and 5.76/5.84/20.37/32.34 µs/event. Compressed Arrow IPC Zstd 3 was close in size (reference 91.5 vs 91.4 B/event at 100k; verbose 487.7 vs 495.4) and faster in this harness, but lacks Parquet row-group statistics/pruning and internal page checksums; corruption detection relied on external SHA-256.
- **Block results:** fixed 65,536-row groups meet 64 MiB for sparse/reference (max 47.38/49.96 MiB) and 256 MiB for sparse/reference/typical (max 236.86/238.12/233.62 MiB), but miss 64 MiB for typical (max 71.69 MiB) and verbose (max 263.69 MiB) and 256 MiB for verbose (max 263.69 MiB). Those 3 checks are non-required info failures (`required=false`); all calibrated fixed-row-group required target checks passed: typical rg16,384/64 MiB max 53.77 MiB (21 blocks, +1.08% overhead), verbose rg4,096/64 MiB max 49.44 MiB (82 blocks, +1.28%), verbose rg16,384/256 MiB max 197.77 MiB (21 blocks, +0.39%). Correctness: **241/244 checks passed** (236 required, 8 info) after excluding the retracted invalid variant, **0 required failures**.
- **Erratum / provenance:** the run-time harness's `parquet_zstd3_rg131072` rows are retracted and excluded from all claims: a Parquet writer re-chunking bug wrote them as 65,536-row duplicates of `parquet_zstd3_rg65536` (identical encoded bytes/SHA-256; 24 raw rows and 24 raw checks excluded). The `adaptive_to_fit_target` label was corrected to `calibrated_fixed_rows`; counting-sink `ipc_uncompressed` encode timing is invalid/null; `cleanup.no_datasets_committed` was dropped as unverified. Raw files, `config.json` and `environment.txt` remain immutable (legacy labels/host metadata); no benchmark rerun was performed. Runtime harness hash `7ca61be1…` differs from committed hash `e608e0bc…`; see [EXP-002 evidence](../evidence/EXP-002.md) for errata, post-run changes and raw checks schema.
- **Limitations:** synthetic fixture compressibility (R-19); Apple M1/PyArrow build, not Rust or server-class CPU; single run at 1M for size/hash-only variants; row baseline is direct SQL/COPY, excludes Rust engine/WAL/TOAST tuning/partitioning; page-checksum overhead not isolated; co-tenant containers on the same Docker VM; no whole-block `BYTEA`/TOAST storage or DataFusion integration yet.

### EXP-003 — run 2026-12-31 (**Measured (this goal)**; §4 satisfied)

- **Artifact/evidence:** run `20261231T192823Z` (historical artifact or harness removed; not current evidence); [EXP-003 evidence](../evidence/EXP-003.md). Prior `20261231T183205Z` (pre-fix) and `20261231T185750Z` (noisy host) runs are kept unchanged and marked superseded.
- **Method:** deterministic FMT-002-v1-shaped PyArrow fixture (reference 512 B / typical 1024 B payloads, 2 blocks × 100,000 rows, seed `20261231`; 65,536-row groups; Zstd 3; dictionary; stats + page checksums), fresh PostgreSQL 18.7 schema/reload per run, 5 independent runs × 11 timed samples per variant after one warmup, alternated layout order; whole-block `BYTEA` (`STORAGE EXTERNAL`) vs 64 valid single-column Parquet chunk rows + shared manifest; query classes narrow projection, narrow filtered aggregate (client filter/sum), wide projection; no outliers excluded; all 12 `total_ms` run spreads 2.23–14.03% (<20%, no waiver); 147/147 checks (130 correctness, 15 failure-injection, 2 psql cross-checks), 26/26 tests.
- **Headline:** narrow transfer ratios **15.76×** (reference) / **25.90×** (typical); narrow p50 whole/chunked **3.49×** / **2.35×** / **5.65×** / **3.55×** (reference/typical projection/aggregate); p95 3.57/2.22/5.67/3.92; all three pre-registered predicate flags true in all datasets/classes → recommendation **`adopt per-column chunks`**. Wide p50 chunked is **~17–18% slower** (97.35 vs 82.29 ms; 147.53 vs 125.63 ms; 32 files vs 2), encoded bytes **+0.36%**, PostgreSQL total bytes **+0.55%**, TOAST **+0.43%**, 64 vs 4 block rows; narrow peak RSS lower for chunks, wide higher.
- **Limits:** synthetic PyArrow 24.0.0 (not Rust `parquet` 60.3.0), no FMT-003 manifest/store layer, warm cache, single host with co-tenant, whole-response in-memory/full-table decode, no WAL/compaction/rewrite/erasure/concurrency. Host-load lines appended to environment.txt post-run and SHA recomputed. Adoption requires owner OQ-06 decision and a new format/layout version; EXP-004 measured WAL/compaction/headroom for whole-block layouts (2× sufficient, 1.3× insufficient; no chunk-layout-specific WAL measurement), and STO-002/003/004 currently assume whole-block rows.

### Proposed defaults from EXP-002 (for FMT-002 / EXP-004 calibration)

- **Compression:** Parquet + **Zstd level 3 default** (size/CPU knee); level 1 as latency fallback at ~1–2% size cost; levels 6/9 opt-in for storage-sensitive workloads (levels 6/9 cut size further but cost roughly 2–5.5× default encode in this harness). Level 9 was measured at 100k only.
- **Row-group / block sizing:** **target 64 MiB uncompressed with payload-calibrated row groups**: 65,536 rows for sparse/reference (≤512 B), ~16,384 for ~1 KB typical, ~4,096 for ~4 KB verbose. With a **256 MiB** target, fixed 65,536 rows works for sparse/reference/typical and needs calibrated fixed-row-group sizing for verbose (16,384 rows → 197.77 MiB max); fixed 65,536 must not be assumed to meet a hard 64 MiB target across payload classes. These calibrated configs are hand-picked fixed row-group sizes, not runtime-selected row-group sizing. EXP-004 measured WAL, PostgreSQL `BYTEA`/TOAST storage (`EXTERNAL` primary; `EXTENDED` matched medians) and promoted-column duplication at fixed 65,536-row blocks; it did not re-sweep row-group/block target sizes, and EXP-003 measured whole-block vs column-chunk retrieval (recommendation pending owner decision). Final row-group/block/layout policy remains pending OQ-05/OQ-06 owner decisions.
- **Integrity/in-memory boundary:** keep Parquet page checksums enabled and external SHA-256 mandatory on read. Arrow IPC has no internal page/frame checksum and no row-group pruning/statistics; it remains the in-memory/streaming representation, not the durable block format.
- These are measured proposals for ADR-004/FMT-002, not final production capacity guarantees.

### Remaining required experiments

- **EXP-003 (completed 2026-12-31):** whole-block vs column-chunk retrieval measured on quiet host (§4 satisfied; recommendation per-column chunks under pre-registered rule; wide projection ~17–18% slower and storage +0.55%; owner decision and new format/layout version pending; EXP-004 measured whole-block WAL/compaction headroom (2× sufficient, 1.3× insufficient; row-log WAL variance waiver disclosed); chunk-layout WAL and erasure remain unmeasured/input to STO-003).
- **EXP-004 (completed 2026-12-31; Measured (this goal)):** reference 512 B fixture, 1M events, 5 fresh PostgreSQL 18.7 runs: direct row-log COPY WAL 1853.3 B/event, DB 1055.5; block-direct EXTERNAL WAL 97.3 B/event, DB 94.6 B/event (compressed 91.0 + ~3.5 PostgreSQL overhead); hybrid steady DB 94.6, job WAL 3198.5 (3403.1 incl maintenance), peak 1.09× pre-job / 11.26× steady; one-level merge peak 1.60× pre-job, read/write amp. 0.144/0.301, job WAL 99.8; late re-seal (45 late/45k) peak 1.34× pre-job, read/write amp. 0.146/0.304, job WAL 100.9; **2× headroom sufficient, 1.3× insufficient**; promoted columns +1.72 B/event (1.92%, size-only); 435/435 checks, 19/19 tests, 5/5 fault scenarios. Row-log WAL median spread is 23.24% (>20% methodology §4 rule; run 3 checkpoint/autovacuum noise documented); all runs retained as an owner-visible accepted waiver. Block sizing was fixed at 65,536 rows (16 blocks/1M); row-group/block target, per-column codec strategy and full-schema defaults remain OQ-05 owner decisions. Failed attempt `20261231T172626Z` is disclosed, not cited (see [EXP-004 evidence](../evidence/EXP-004.md), artifact README (historical artifact or harness removed; not current evidence)).

## Selected approach

Adopt **Parquet as the immutable block file format**, with Zstandard compression as the default codec and parameters calibrated by experiments.

- **Logical layout:** fixed envelope columns (event ID, occurrence/receipt timestamps, type, subject/customer key, source, schema/format versions, message ID, internal lineage) plus `properties` as canonical JSON bytes or a typed binary representation faithful to the canonical event model. Registered **promoted property columns** are extracted at seal time for explicitly configured event types/properties; arbitrary properties remain in the canonical JSON column and are preserved.
- **Row groups and encodings:** row groups sized to the block target — EXP-002 proposes 65,536 rows for ≤512 B sparse/reference payloads and payload-calibrated ~16,384 (typical ~1 KB) / ~4,096 (verbose ~4 KB) rows for a 64 MiB target, EXP-004 measured at fixed 65,536-row blocks without re-sweeping, so the final policy awaits OQ-05 owner decision — dictionary encoding for low-cardinality columns where Parquet supports it, appropriate numeric/byte-stream-split/delta encodings, and plain encoding as fallback. Row-group min/max and null statistics are written; page indexes are used where reader/library support is verified.
- **Compression:** Zstd default; EXP-002 proposes **Zstd level 3** as the default, with levels 6/9 opt-in and level 1 as a latency fallback. EXP-004 measured at Zstd 3/reference with fixed blocks (`EXTERNAL` vs `EXTENDED` storage matched medians); final per-column compression/dictionary strategy remains an OQ-05 owner decision, and codec and level are recorded in block metadata. A block is never decoded without checking codec/layout compatibility. The Rust `parquet`/Zstd implementation pulls `zstd-sys`, which builds bundled C zstd code via `cc`; this native dependency (C toolchain required) is accepted for FMT-002 and supersedes the earlier "pure Rust, no C FFI" phrasing.
- **Block sizing:** target uncompressed block size 64–256 MiB; EXP-002 measured fixed 65,536-row groups overshooting 64 MiB for typical/verbose and 256 MiB for verbose, while payload-calibrated row groups meet the targets with measured per-block overhead. EXP-004 measured rewrite/compaction WAL and headroom at 65,536-row blocks (level merge peak 1.60× pre-job; 2× headroom sufficient, 1.3× insufficient; hybrid co-residency 11.26× steady); final target awaits OQ-05 owner decision against pruning efficiency, rewrite cost (compaction/erasure) and WAL budget.
- **Schema evolution:** every block records writer schema (Arrow schema/Parquet metadata) and `format_version`; readers support all prior format versions and read unknown columns where present; promoted-property definitions are versioned and additive. Removing/reinterpreting a field requires a new schema version and lifecycle re-encode.
- **Integrity:** the block store computes a cryptographic checksum (for example SHA-256) over the encoded block bytes and stores it in block metadata; the checksum is verified before manifest visibility and on every read (or covered by a verified cache with explicit invalidation). EXP-002 kept Parquet page checksums enabled in PyArrow and verified external SHA-256 on read; FMT-002's `parquet` 60.3.0 writer has no API to emit per-page CRCs (reader `crc` feature verifies CRCs when present), so emitted blocks rely on the mandatory external whole-block SHA-256. `BlockCodec::verify(bytes, expected)` is the mandatory pre-decode check; the manifest/storage layer enforces it (FMT-003/STO-002). Page checksums remain defence-in-depth when a future writer supports them, never the sole integrity record (Arrow IPC has no internal checksum).
- **Storage form:** store one Parquet file per block in `BYTEA`. Readers fetch the whole block row from PostgreSQL and decode only needed columns, pruning row groups via metadata. EXP-003 (quiet-host run `20261231T192823Z`, §4 satisfied) measured that narrow queries benefit strongly from per-column chunks (transfer 15.76–25.90× lower, narrow p50 2.35–5.65× lower across both datasets/both narrow classes) while wide projection is ~17–18% slower with +0.55% bytes and 64 vs 4 rows; the pre-registered rule recommends `adopt per-column chunks`, but the production default remains whole-block `BYTEA` until owner OQ-06 approval and a new layout/format version. EXP-004 measured block-direct/hybrid storage and compaction headroom for whole blocks (reference 94.6 DB B/event; 2× headroom sufficient, 1.3× insufficient; hybrid co-residency 11.26× steady) but did not measure a chunk layout's WAL/compaction cost. Split storage is therefore an owner-evaluated extension, not silently enabled. Arrow IPC is used in memory and for streaming between operators, never as the durable block format.

## Rejected approaches and why

- **Arrow IPC as durable format:** optimized for in-memory/streaming interchange, not archival compression, row-group statistics and broad archival readability; keeping it in-memory avoids duplicating format ownership.
- **Custom binary format:** maintenance, schema evolution, reader ecosystem and corruption-handling risk are disproportionate; Parquet already provides the needed primitives.
- **ORC / compressed JSON / JSONB blocks:** weaker integration with DataFusion/Arrow or no columnar pruning and statistics; would shift cost into every query.
- **Compressing an entire JSONB row as a single blob:** simple but defeats projection, statistics and promoted-column scans.
- **Making column-chunk splitting the initial design:** adds manifest/fetch complexity before the trade-off (EXP-003 measured narrow wins but ~17–18% slower wide scans) is accepted as a new versioned layout.

## Correctness implications

Parquet encodings and Zstd are lossless; tests compare the full logical event multiset before and after encode/decode, including Unicode, numbers, nulls, nested properties and unknown fields. Checksums detect corruption; unsupported format/codec versions fail loudly rather than yielding partial results. Timestamp units, decimal/precision and UTF-8 rules are pinned by the writer schema. Promoted columns must be derived deterministically from canonical properties and must not silently diverge; reconciliation compares promoted values against decoded JSON during validation and rebuild. Schema evolution tests read blocks written by every supported format version.

## Performance implications

Column projection and row-group predicate pruning avoid decoding irrelevant data; promoted columns accelerate common filters and aggregations but increase writer complexity and block size. Zstd shifts CPU cost to encode/decode for smaller storage and I/O; level is chosen per hardware/latency gate, not assumed. Whole-block retrieval adds network/PostgreSQL TOAST copy cost and checksum time for narrow queries (EXP-003 measured 15.76–25.90× more transfer and 2.35–5.65× higher narrow p50 than per-column chunks); chunking shifts cost to wide scans (32 single-column files vs 2; ~17–18% slower p50) and adds row/checksum bookkeeping (64 rows vs 4). Cache and decode parallelism mitigate; final layout awaits owner OQ-06 decision; EXP-004 measured whole-block compaction headroom (2× sufficient, 1.3× insufficient) and hybrid co-residency (11.26× steady) on the reference fixture. Parquet readers can stream batches into Arrow operators, supporting DataFusion memory bounds and cancellation (ADR-008). Encoding at seal time moves CPU away from ingest.

## Storage implications

EXP-002 measured 4.63–14.96× lower total bytes/event than a direct-SQL row/JSONB baseline on its synthetic payloads (`EXP-002`); EXP-004 measured reference-fixture block-direct 94.6 DB B/event vs direct row-log COPY 1055.5 (excludes dedupe/signals/consumers/Rust engine), and `EXTERNAL` vs `EXTENDED` storage matched medians; production savings over heap/JSONB rows remain a hypothesis until full-schema/Rust-engine measurement. Promoted columns duplicate values already present in canonical properties unless the layout omits them, which risks losslessness; the duplication cost was measured size-only by EXP-004 at +1.72 B/event (1.92%). Row-group/page metadata, block statistics, checksums, manifests and compaction generations add overhead. Superseded blocks remain until readers drain and retention/deletion completes (ADR-018).

## Operational implications

The block store exposes format/version metrics and validates blocks on read. A checksum or decode failure is an explicit error (INV-R4), with quarantine/alerting and rebuild from log or backups where available. Writers and readers are upgraded with rolling compatibility: new writers may emit a new format version only after all readers support it or an adapter exists. Operators need disk-headroom alerts because Parquet rewrite/merge temporarily doubles affected bytes.

## Migration implications

Legacy JSONB rows are encoded into initial Parquet blocks by backfill or window sealing; the writer maps fields through the canonical event model adapter and preserves unknown properties. Existing blocks are never rewritten in place for a format change: a lifecycle job writes a new generation and supersedes the old one. EXP-002/EXP-003/EXP-004 results inform defaults before mass backfill; OQ-05/OQ-06 owner decisions remain pending, so defaults are provisional and can change because `format_version` is explicit. Downstream readers (analytics, export, erasure) share one format crate, avoiding per-consumer decoders.

## Risks

- **R-01:** compression savings or decode speed may disappoint; gate defaults on `EXP-002`/`EXP-003`.
- **R-02:** engine integration assumptions (DataFusion reading Parquet from PostgreSQL) depend on `EXP-001`; keep format accessible to multiple readers.
- **R-06:** erasure must decode, filter and re-encode blocks; promoted columns and canonical JSON must both exclude the subject.
- **R-24:** EXP-008 measured a synthetic single-host backup/PITR baseline (provisional, 2026-12-31); backup/restore of production block bytes must still be drilled after M02/M03.
- **R-19:** synthetic payload distributions may not represent customer data; publish fixtures and limitations.

## Reversal strategy

`format_version` and reader/writer traits isolate the encoding. Blocks are immutable, so a defective default is replaced by writing new generations with a corrected version; old blocks remain readable until retired. If whole-block storage proves too slow, a versioned column-chunk layout can be added behind the same manifest/reader interface. Because canonical events and the hot log remain the source of truth until compaction cleanup, blocks can be dropped and regenerated during the compatibility window. Arrow IPC remains an in-memory implementation detail with no durable migration burden.

## Remaining uncertainty / open questions

- **OQ-05:** final block size, row-group size, Zstd level and promoted-property defaults — **measurement complete (EXP-002/EXP-003/EXP-004)**; reference 91.0 compressed/94.6 DB B/event at 65,536-row blocks, promoted +1.72 B/event (1.92%), compaction headroom 2× sufficient/1.3× insufficient; owner default decision pending (multi-size calibration and full-schema storage remain open).
- **OQ-06:** whether separate column chunks justify their complexity — **measured 2026-12-31**: EXP-003 quiet-host run `20261231T192823Z` satisfies §4 and recommends `adopt per-column chunks` under the pre-registered rule (narrow transfer 15.76–25.90× lower; narrow p50 2.35–5.65× lower; wide projection ~17–18% slower; PostgreSQL bytes +0.55%, 64 vs 4 rows); EXP-004 measured compaction WAL/headroom (2× sufficient, 1.3× insufficient; row-log WAL variance waiver disclosed); owner/ADR-004 decision remains pending.
- PostgreSQL TOAST interaction with already-compressed Parquet `BYTEA`: EXP-004 measured `EXTERNAL` primary vs `EXTENDED` sensitivity matching medians on the 512 B reference fixture; other payload shapes and full-schema workloads remain unmeasured.
- Exact checksum algorithm/coverage and cache verification policy.
- Which Parquet features (page index, bloom filters, encryption) are supported consistently across chosen Rust libraries.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §5, §9, §14
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-D2, INV-D3, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-004
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-01, R-02, R-06, R-19, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-05, OQ-06
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/storage-format.md`, `specifications/storage-engine.md`, `specifications/compaction.md`
- Experiment records: `docs/engineering/benchmarks/experimental-results.md` (EXP-002, EXP-003 and EXP-004 measured); `docs/engineering/evidence/EXP-002.md`, `docs/engineering/evidence/EXP-003.md`, `docs/engineering/evidence/EXP-004.md`
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`
