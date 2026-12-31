# Analytical execution engines

Research date: 2026-12-31. Scope: embedded analytical engines over PostgreSQL-stored Parquet
blocks and PostgreSQL relational tables; engine selection is experiment-gated (ADR-008,
`EXP-001`). **No benchmarks were run in this goal**; capability claims come from primary
project documentation and must be confirmed against pinned crate versions in the experiment.

Primary sources: [Apache DataFusion user guide](https://datafusion.apache.org/user-guide/),
[DataFusion library user guide](https://datafusion.apache.org/library-user-guide/),
[Apache Arrow columnar format](https://arrow.apache.org/docs/format/Columnar.html),
[Apache Parquet format](https://parquet.apache.org/docs/file-format/),
[DuckDB documentation](https://duckdb.org/docs/stable/),
[DuckDB — why DuckDB](https://duckdb.org/why_duckdb),
[Polars documentation](https://docs.pola.rs/),
[PostgreSQL parallel query](https://www.postgresql.org/docs/18/parallel-query.html),
[PostgreSQL resource settings](https://www.postgresql.org/docs/18/runtime-config-resource.html).

Aligns with ADR-003/004 (hybrid log + Parquet blocks), ADR-008 (DataFusion provisional,
`EXP-001` vs DuckDB), ADR-009 (projections/rollups), ADR-010/011 (search/segmentation
planner), `specifications/analytics-engine.md`.

## 1. Constraints from the architecture

- PostgreSQL 18 vanilla is the only mandatory dependency; analytics must run inside the
  Rust binary with embedded libraries (ADR-001/016). No external analytics service is
  required; ClickHouse/DuckDB-as-server etc. are rejected as mandatory (ADR-023).
- Durable history is immutable Parquet blocks in `events.event_blocks.data BYTEA` plus the
  hot partitioned row log and `analytics.*` projections (ADR-003/004/009).
- Queries must respect resource limits: bounded memory, spill with explicit limits,
  cancellation, timeouts, fairness against ingest (ADR-014).
- The engine is reachable through a trait/module boundary so it can be swapped if the
  experiment favours another embedded engine; no engine-specific types leak into domain
  crates.

## 2. Substrate first: Arrow and Parquet are not execution engines

- **Apache Arrow** defines the in-memory columnar format (typed arrays, validity bitmaps,
  dictionary arrays, nested types) and IPC serialization
  ([Arrow format](https://arrow.apache.org/docs/format/Columnar.html)). It is the exchange
  and batch representation used by DataFusion, DuckDB (via Arrow C Data Interface) and
  Polars; it does not plan or execute queries.
- **Parquet** is the on-disk columnar file format: row groups, column chunks, pages,
  encodings, compression and footer statistics ([Parquet format](https://parquet.apache.org/docs/file-format/)).
  Projection and predicate pushdown into Parquet (column pruning, row-group min/max
  skipping, page indexes) is provided by the reader/engine, not by the file alone.
- DataFusion reads Parquet natively through its `ParquetExec`/data source and can read
  PostgreSQL tables only through a custom `TableProvider` wrapping SQL (`sqlx`), because no
  native PostgreSQL table provider is mandatory. PostgreSQL-stored Parquet blocks likewise
  require a custom provider that fetches block bytes from PostgreSQL and exposes them as
  Parquet partitions to the engine.

## 3. Engine comparison

Legend: "yes" = documented capability; "partial/verify" = needs confirmation on the pinned
version and fixture in `EXP-001`; "no" = not built-in. Arrow/Parquet are the shared substrate
above, not separate rows.

| Criterion | Apache DataFusion | DuckDB | PostgreSQL 18 native | Polars |
| --- | --- | --- | --- | --- |
| Language / embedding | Rust, in-process, single binary, Apache-2.0 | C++ in-process; Rust via FFI/C API (`duckdb` crate), MIT; compiles C++ | In PostgreSQL server; SQL only | Rust DataFrame library, in-process |
| Planning | SQL + DataFrame API; logical/physical optimizer; extensible rules | Mature SQL planner/optimizer; extensions | Mature cost-based SQL planner/optimizer | Lazy DataFrame optimizer; SQL via SQLContext less complete |
| Vectorized execution | Yes, Arrow columnar batches | Yes, columnar vectorized | No (tuple-at-a-time executor; optional JIT expressions) | Yes, columnar |
| Projection/predicate pushdown | Yes into Parquet and custom providers (`TableProvider::scan` receives projection/filters/limit) | Yes into Parquet/Arrow scans; filter pushdown, zonemaps | Within SQL (index/partition pruning, predicate eval); no column pruning from heap/JSONB | Yes into Parquet scans |
| Partition/block/row-group pruning | Manifest/block pruning in provider; Parquet row-group stats and optional page index; configurable | Parquet row-group/zone-map pruning; `read_parquet` over files/globs | Partition pruning only on `occurred_at`; no Parquet blocks natively | Parquet row-group stats pruning; partition pruning |
| Parallel scans | Yes, partitioned execution across threads | Yes, multi-threaded | Yes, parallel seq scan/joins/aggregates (`max_parallel_workers`) | Yes, multi-threaded |
| Late materialization | Verify in `EXP-001` against pinned version; do not assume | Verify in `EXP-001` | No (reads whole tuples/TOAST) | Verify in `EXP-001` |
| Streaming/hash aggregation | Yes, streaming batches; hash aggregation | Yes | Yes (hash aggregate, `work_mem` spill) | Yes; streaming engine |
| Joins | Hash join, sort-merge, nested-loop; broadcast for small build sides | Hash join, IE/ASOF/positional etc.; spilling join | Nested loop/hash/merge; parallel; spill | Join support in lazy/streaming engine |
| Windows | Window functions (partition/order/frames) | Full window functions | Full window functions | Window expressions (API coverage differs) |
| Sorting | External sort with spill (DiskManager) | External sort with spill | External sort, `work_mem` spill | Sort; out-of-core via streaming |
| Memory management | `MemoryPool` (configurable pool), per-query tracking, batch size | `memory_limit`, `threads`; buffer manager | `work_mem` per operator, `shared_buffers`; not a global query pool | Memory allocator/streaming; limited per-query pool control |
| Spill | DiskManager; sort/aggregation spill; verify join spill | `temp_directory`; hash aggregate/join/sort spill | Temp files per operator | Streaming out-of-core; verify spill control |
| Cancellation | Async execution; abort/drop output stream and query handle; memory accounted per query | `duckdb_interrupt`; interrupt running query | `statement_timeout`, `pg_cancel_backend`, `idle_in_transaction_timeout` | Drop query/stream; verify interrupt |
| Distribution | Single process; Ballista is a separate project (not bundled) | Single process (no built-in cluster) | Single primary + optional extension (Citus etc., not mandatory) | Single process |
| Custom operators | `ExecutionPlan`, `PhysicalExpr`, UDF/UDAF/UDTF, optimizer rules | C++ TableFunction/scalar functions; C API; extensions | C extensions/SQL functions | Expressions/UDFs; less planner extensibility |
| Integration with PG-stored Parquet blocks | Custom `TableProvider` can list manifest blocks, fetch `BYTEA` via SQL, expose Parquet partitions; pushdown projection/filters | No native PG `BYTEA` scanner: pass bytes via Arrow C Data Interface, temp file, or custom TableFunction; projection/pruning inside DuckDB | None (no Parquet reader in core) | Parquet reader over files/buffers; custom connector needed for PG |
| Column retrieval cost | Whole block fetched from PG (unless column chunks), then projected columns decoded; row-group stats prune decode | Same whole-block copy/transfer, then decode with pruning | No columnar projection; heap/JSONB read | Same whole-block fetch then decode |

Notes:

- DataFusion's `TableProvider` trait is the key integration point: `scan` receives
  projection, filters and limit, so the provider can prune blocks from manifest statistics
  and only hand eligible Parquet bytes/row groups to the engine
  ([DataFusion library guide](https://datafusion.apache.org/library-user-guide/)). The
  experiment must verify how the provider exposes in-memory Parquet bytes to the pinned
  version's Parquet reader without copying more than necessary.
- DuckDB is a mature embedded SQL engine with strong Parquet support and simple operations
  ([DuckDB docs](https://duckdb.org/docs/stable/)). Its costs here are FFI/C++ build
  complexity, a second query/type system across the boundary, and no first-class
  Rust `TableProvider` for PostgreSQL-resident blocks; Arrow C Data Interface requires
  materializing batches (copying block bytes out of `BYTEA`), which weakens pushdown.
- PostgreSQL native execution is not a competitor for large historical scans: it reads full
  rows/JSONB, has no column pruning and no Parquet reader. It is the **right** engine for
  relational/transactional, consent/identity/segment small-candidate and freshness-critical
  queries, and it has mature parallel query, spill and cancellation
  ([parallel query](https://www.postgresql.org/docs/18/parallel-query.html),
  [resource settings](https://www.postgresql.org/docs/18/runtime-config-resource.html)).
- Polars is excellent for DataFrame transforms but has a narrower SQL surface, less
  planner extensibility and no `TableProvider`-equivalent for block pushdown; it is not the
  primary serving engine.
- Other embedded options (SQLite row store, chDB bundled ClickHouse, custom engine) either
  lack columnar analytics or add heavy non-Rust binaries/extensions; none is a mandatory
  dependency.

## 4. Column retrieval cost for PostgreSQL-stored blocks

The read path is the main engine-specific risk:

1. The provider resolves a consistent manifest snapshot and selects blocks by time window
   and manifest-level min/max statistics, avoiding irrelevant SQL fetches.
2. It fetches block bytes with parameterized SQL (`SELECT block_id, data FROM
   events.event_blocks WHERE block_id = ANY($1)`), streaming or in bounded batches so a
   query cannot load all history into memory. A `BYTEA` block is detoasted as a whole value;
   PostgreSQL transfer cost is proportional to compressed block size, not to the requested
   columns.
3. The engine parses the Parquet footer and uses row-group statistics to skip row groups
   and projects only referenced columns inside the decoder. Pruning saves decode CPU and
   memory, not PostgreSQL I/O (whole block is already fetched). Separate column chunks
   (`EXP-003`) are the only way to reduce transfer for narrow queries.
4. Decoded batches are accounted against a memory pool; operators spill sort/aggregation
   state to a bounded temp directory; cancellation aborts both the SQL fetch and the
   execution stream; `statement_timeout`/`idle_in_transaction_timeout` bound SQL waits.

Practical limits: cap blocks scanned per query, decoded bytes, concurrent analytical
queries and temp disk; prefer manifest statistics + projection pushdown over reading every
block. For dashboard-style narrow reads on recent data, PostgreSQL log/rollups are cheaper
than fetching a 64–256 MB block.

## 5. Workload mapping

| Workload | Query shape | Initial implementation | Engine/operator notes | Risks / gates |
| --- | --- | --- | --- | --- |
| **Funnels** | Ordered event steps per customer within conversion window | SQL over blocks + log: window functions/self-joins on `(customer_id, occurred_at, event_type)` | DataFusion window/hash join; candidate prefilter by event types/time via Parquet stats; roll up completed steps | Skew when one user has many events; memory for per-user state; test both engines |
| **Cohorts** | First-seen attribute/time defines cohort; metric per cohort/period | Projection for first-seen/cohort attributes + DataFusion aggregate over blocks | Join cohort table (PG/projection) with block scan; broadcast small build side | Cohort redefinition/late events; identity merges; freshness metadata |
| **Retention** | Cohort × period activity matrix | Rollup/projection by cohort×period where available; else SQL group-by via `date_bin` | `date_bin`/time bucketing; Postgres-compatible semantics (half-open bounds, origin) | Calendar/timezone boundaries; late events upsert buckets; never use stale rollup for correctness-critical totals |
| **Sessionization** | Assign events to sessions by inactivity gap per customer | Window `lag`/`lead` over ordered events; gaps/islands; custom operator only if measured need | Needs sorting per customer; external sort spill; per-customer skew | Memory for hot users; session definitions must match product semantics; out-of-order/late events |
| **Behavioral analytics** | Filter event type/properties + group by dimensions/measures | DataFusion scan with predicate/projection pushdown → hash aggregate | Promoted columns + min/max pruning; JSON fallback for unpromoted properties | Unpromoted property predicates scan/decode JSON; missing stats; row-group skew |
| **Sequence matching** | Ordered multi-event pattern within window (A then B then C) | Window/join or custom UDAF/operator over per-user sequences | Could be expensive; candidate filters first; start SQL, add operator only if profiling proves need | Combinatorial blowup, long windows, high-cardinality users; spill and time limits |
| **Attribution** | Join conversion events to prior touchpoints by time window | DataFusion join of filtered scans; touchpoints projection if repeated | Interval/inequality joins can be memory heavy; bound windows and pre-aggregate | Multiple touches, duplicates, late conversion events; memory limits |
| **CLV / customer aggregates** | Sum/count/value aggregates per customer, possibly time-decayed | Projections (customer features) for common measures; raw scan for ad hoc | Hash aggregate keyed by customer, spill; incremental projection for dashboards | Late events and refunds must update projections; rebuildability |
| **Time-series** | Counts/sums by time bucket and dimension | Rollups for dashboards; DataFusion aggregate on blocks for ad hoc | Bucket with `date_bin`; partition/time pruning; streaming aggregate | Timezone/boundaries, late events, gaps in empty bins |
| **Historical exploration** | Filter + sort + limit over a window with selected columns | DataFusion scan with projection/predicate + `LIMIT`; block pruning from manifest | Whole-block transfer still occurs; limit early pushdown; use projections/search for common paths | Narrow queries pay full block fetch; consider column chunks (`EXP-003`) |

Initial implementations are SQL (DataFusion SQL or PostgreSQL SQL depending on the
planner choice); specialised operators are added only after profiling shows a measured
bottleneck (ARCHITECTURE §9).

## 6. Hybrid planning: rollups, projections, bitmaps, search and PG SQL

The analytical layer is a **planner** across representations, not only an engine:

1. **Parse** the dashboard/API query into a logical plan over the canonical event model and
   relational tables.
2. **Rewrite to rollups/projections** when the requested dimensions, measures, filters and
   time range are covered and the projection's freshness/watermark is within SLO
   (ADR-009). Projections are asynchronously maintained, rebuildable from blocks, and carry
   explicit freshness; late events upsert affected buckets. Never use a projection for
   consent/send eligibility or correctness-critical totals.
3. **Candidate reduction via bitmaps** for segment membership and repeated predicates
   (ADR-011, `EXP-006`), or via configured **search segments** for text predicates
   (ADR-010) — only when the index is fresh and semantics match.
4. **PostgreSQL SQL** for relational lookups/joins (identity, consent, suppression,
   segments, small candidate sets, recent hot-log windows) and for transactional freshness.
5. **Columnar scan (DataFusion)** for raw historical/behavioral queries with projection and
   predicate pushdown, manifest block pruning, row-group skipping and bounded parallelism.
6. **Cost/limits:** estimate candidate blocks/rows from manifest stats, projection coverage
   and candidate cardinality; choose the lowest-cost valid strategy; expose the chosen
   strategy/freshness in `EXPLAIN`/response; enforce memory, time, block and row limits with
   cancellation. Full-scan cost is bounded by retention and block counts.

## 7. Engine selection: experiment-gated, not language-driven

DataFusion is **provisionally recommended** by ADR-008 because of properties that matter
to this architecture, not because it is Rust:

- shared Arrow/Parquet representation with the storage layer (no second file/type format);
- `TableProvider`/`ExecutionPlan` integration for PostgreSQL-resident Parquet blocks with
  provider-level pruning and pushdown;
- vectorized execution, optimizer, joins/windows, streaming aggregation;
- memory pools, spill and async cancellation suitable for a shared single process;
- single Rust binary, no C++ toolchain/FFI boundary in the mandatory build path.

The alternative that must be tested is **DuckDB** (`EXP-001`): mature SQL/operators, strong
Parquet performance and simpler engine code, at the cost of C++/FFI integration and copying
bytes into Arrow/temp files for PG-stored blocks. The experiment must use the same Parquet
fixture and representative queries (funnels, sessionization, attribution, behavioral
aggregation, historical filter/sort/limit), comparing: p50/p95 latency, peak memory under
configured limits, spill correctness/performance, cancellation latency, concurrency with
ingest, build complexity/binary size, integration code, result correctness (nulls, decimal,
timestamps, ordering), and maintenance/licence. If DuckDB wins materially on the required
workloads and integration can be made safe, the trait boundary allows switching; otherwise
DataFusion becomes the selected engine after the experiment.

## Recommendation / unresolved questions

1. Keep the engine behind a small trait/interface and treat **DataFusion as provisional**
   (ADR-008). Run `EXP-001` against DuckDB on one shared Parquet fixture and workload set
   before locking the dependency; record results in `benchmarks/experimental-results.md`.
2. Use **PostgreSQL native execution** for relational, consent/identity, small-candidate
   and freshness-critical queries; use **DataFusion over Parquet blocks** for large
   historical/behavioral scans; use **rollups/projections, bitmaps and search** only through
   the hybrid planner with explicit freshness and rebuildability.
3. Implement a bounded block `TableProvider`: manifest snapshot → block pruning → batched
   SQL fetch → Parquet column/row-group pruning → memory pool → spill → cancellation.
   Measure whole-block transfer cost and decide on column chunks via `EXP-003`.
4. **Unresolved:** DataFusion vs DuckDB (`OQ-04`); late-materialization support on the
   pinned version; join spill and window memory behaviour; attained compression/block sizes
   and their effect on scan latency (`EXP-002`/`EXP-004`); how much query load the single
   process can absorb with ingest (`capacity-model.md`); which projections are required for
   first-release dashboard workloads.
