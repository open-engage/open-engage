# Resource management specification

Status: **Recommended** (ADR-014). Enforces INV-R1. Aligns with
[`ARCHITECTURE.md`](../ARCHITECTURE.md) §13 and
[`implementation/TASK_GRAPH.yaml`](../implementation/TASK_GRAPH.yaml) (`EXP-006` memory
planning, `EXP-008` scaling envelope).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Purpose and scope

Bound every resource a process, request, tenant or background job can consume, and apply
backpressure before saturation. It owns role connection pools, in-memory queue bounds,
admission for heavy work, per-tenant fairness, database timeouts, query cancellation,
request/body/decompression limits, worker claim batches and in-process memory budgets
(DataFusion, Tantivy, buffers).

Out of scope: physical capacity planning (`benchmarks/capacity-model.md` (historical artifact or harness removed; not current evidence)),
shard placement ([`distributed-execution.md`](distributed-execution.md)), retention policy
([`retention.md`](retention.md)).

## 2. Verified baseline and honest limits

- One default pool, `OPENENGAGE_DB_MAX_CONNECTIONS` default **20** [V
  `crates/storage/src/lib.rs`]. Analytics sets a per-transaction `statement_timeout` [V
  `crates/storage/src/analytics.rs`]. No role-separated pools, no `idle_in_transaction_timeout`,
  no admission control, no tenant fairness.
- Ingest body caps: batch **512 KB**, single **32 KB**, **2500** records/batch, chunk **250**
  [V `crates/engine/src/ingestion/types.rs`, `apps/openengage/src/http/handlers/ingest.rs`];
  auth-failure throttles (20/5min per key prefix, 100/5min per IP) [V].
- Worker loops run on a 1 s tick inside the app process [V]; queue bounds are unbounded
  channel/loop order today.
- **Honest limit:** pools split *waiters and budgets*, not CPU, disk I/O or PostgreSQL
  shared resources. On one database all roles share `shared_buffers`, WAL, checkpoints and
  IOPS. Role-process separation (mode 3) is the real isolation tier; pools alone are not
  physical isolation (ADR-014). Numbers below marked [A]/[U] are starting values to be
  calibrated by `EXP-006`/`EXP-008`.

## 3. Role model and pool budgets

```rust
#[derive(Copy, Clone)] pub enum Role { Api, Worker, Analytics, Compaction }
pub struct PoolBudget { pub max_conns: u32, pub acquire_timeout: Duration }
```

| Role | Binary/mode | Default budget (all-in-one) | Separate process |
| --- | --- | --- | --- |
| `api` | `serve` | 8 / 20 conns [A] | operator sets, ≥ 4 |
| `worker` (incl. delivery/erasure/import) | `serve` worker loop or `worker` | 6 / 20 [A] | operator sets |
| `analytics` (DataFusion/refresh/query) | `analytics` or shared | 4 / 20 [A] | operator sets |
| `compaction` (seal/merge/reseal/search build) | `compact` or shared | 2 / 20 [A] | operator sets |

Rules:
- Sum of role budgets ≤ `OPENENGAGE_DB_MAX_CONNECTIONS` in all-in-one; startup validation
  rejects a larger sum (or auto-scales proportionally with a warning). Separate role
  binaries each own their pool and must be sized against PostgreSQL `max_connections`
  minus reserved superuser connections; startup checks remaining slots and fails clearly.
- Each pool has `acquire_timeout` (e.g., 5 s [A]); timeout returns `503 service_unavailable`
  (`problem` code) for API, or deferred retry for background roles. Never block indefinitely.
- Per-tenant sub-budgets: in shared mode a tenant may not hold more than `tenant_max_conns`
  per role; over-limit requests wait in a bounded fair queue or return 429/503 with
  `Retry-After`.
- Every checkout sets session role-scoped defaults: `statement_timeout`,
  `idle_in_transaction_timeout`, `lock_timeout`, `work_mem` (§6). Config is validated at
  startup; invalid values fail fast.

## 4. Bounded queues and byte budgets

- All in-process queues (ingest retry buffer, worker claims, export writer, block encoder
  staging, metrics/log buffer) are bounded by **both item count and bytes** via a
  `ByteBudget` semaphore. Producers `acquire(n)` before allocation and release after
  consumption; exhaustion waits with timeout or sheds load (503/429 or retry-later).
- No `unbounded_channel`; review rule enforced by lint/test. Queued work is either
  re-derivable from PostgreSQL (preferred) or persisted before enqueue.
- HTTP request bodies are streamed up to a hard cap then rejected `413 payload_too_large`
  with byte counts (existing contract [V]). Respond with `Connection: close` on early abort.
- **Compression:** request decoding (gzip/zstd/br) is off unless explicitly enabled per
  endpoint; when enabled, cap both compressed and **decompressed** bytes, stop streaming as
  soon as the cap is exceeded (compression bomb, failure-model F-14), reject nested encodings,
  and enforce a decode ratio/absolute limit. Default deployment keeps decoding off.
- SSE/streaming responses use bounded per-connection buffers and drop slow receivers.

## 5. Admission control and fairness

### 5.1 Heavy-work admission

Heavy classes: imports/backfill, full block compaction/merge, re-seal, search rebuild,
analytics refresh/rebuild, erasure block rewrites, migration/restore verification. Model:

```sql
CREATE TABLE ops.admission_limits (
  work_class      text PRIMARY KEY,          -- 'compaction','import','analytics_query',...
  max_concurrent  integer NOT NULL CHECK (max_concurrent >= 0),
  max_bytes_per_sec bigint,                  -- nullable = unlimited
  max_rows_per_sec  bigint,
  max_tenant_concurrent integer NOT NULL DEFAULT 1,
  priority        smallint NOT NULL DEFAULT 0,
  enabled         boolean NOT NULL DEFAULT true
);
CREATE TABLE ops.admission_leases (
  lease_id      uuid PRIMARY KEY DEFAULT uuidv7(),
  work_class    text NOT NULL,
  tenant_id     uuid,
  holder        text NOT NULL,               -- worker/process id
  fencing_token bigint NOT NULL,
  acquired_at   timestamptz NOT NULL DEFAULT now(),
  expires_at    timestamptz NOT NULL,
  UNIQUE (work_class, tenant_id, holder)
);
```

Acquisition runs in one transaction with an advisory lock on the work class, counting live
unexpired leases; if full, defer with backoff (`due_at`), never spin. Disk headroom from
[`retention.md`](retention.md)/[`compaction.md`](compaction.md) feeds admission: below
reserve, compaction/import/re-seal/analytics rebuild are refused or paused; key destruction
and send blocking (`destroy_dek`, `block_sends`) are exempt and always admitted.

### 5.2 Per-tenant fairness

Deployment-scoped default has one tenant so fairness is trivial. In ADR-019 shared mode:
deficit-weighted round-robin over tenants (weight configurable per tenant [A]), per-tenant
concurrency caps (§3, `ops.admission_limits.max_tenant_concurrent`), reserved global slots so
no single tenant consumes all capacity, and per-tenant byte/row token buckets for compaction,
imports and analytics. Fairness is applied at claim/scheduling boundaries (worker claim,
admission, query slot), not by reordering committed work. Starvation metric
(`openengage_fairness_wait_seconds{role}`) and tests (§11).

## 6. Database timeouts, work_mem and cancellation

Default per-role session settings (set with `SET LOCAL`/pool `after_connect`; values [A]
pending `EXP-006`):

| Setting | api | worker | analytics | compaction |
| --- | --- | --- | --- | --- |
| `statement_timeout` | 5 s | 30 s (per batch) | query timeout configurable (e.g., 60 s) | 5 min |
| `idle_in_transaction_timeout` | 10 s | 30 s | 60 s | 2 min |
| `lock_timeout` | 2 s | 5 s | 2 s | 10 s |
| `work_mem` | 4 MB | 8 MB | 64 MB–256 MB (per-query budget, `EXP-006`) | 64 MB |

- Long batch jobs (retention, compaction, imports, erasure) process bounded units per
  transaction; never hold a transaction across network/provider calls.
- `work_mem` is per sort/hash node in PostgreSQL; the **effective** bound comes from query
  shape + DataFusion/Tantivy budgets below. Analytics plans are validated against a memory
  estimate before running when statistics exist; `EXP-006` calibrates the planner limits.
- **Cancellation:** API requests have a cancellation token (client disconnect / request
  timeout). Cooperative token is checked in Rust loops (batch reads/writes, segment build);
  when set, the worker rolls back and releases. For in-flight SQL, a control path executes
  `pg_cancel_backend($pid)` (never `pg_terminate_backend` by default) from a separate small
  control connection or another worker; target PID comes from the reporting connection's
  `pg_backend_pid()` and a `ops.query_cancellations(query_id, backend_pid, requested_at,
  reason, applied_at)` row written by the caller. Distinct roles can request cancellation of
  their own jobs; an operator CLI may cancel any job by id. Cancellation of compaction/erasure
  targets marks the target deferred (retryable), never half-commits; manifest fenced commits
  cannot be cancelled mid-commit.

## 7. Worker claim batches and in-process memory pools

- Worker loops claim at most `claim_batch` rows (default 50 [A], bounded by both rows and
  estimated bytes) with `FOR UPDATE SKIP LOCKED` + lease window; one batch per transaction,
  short ticks. No full-table scans in claim queries; partial indexes required.
- **DataFusion** (`analytics`): configured `memory_limit` and `target_partitions` (bounded
  to role CPU budget), spill-to-temp allowed only up to `temp_dir_bytes` quota; exceeding
  memory limit returns explicit "query memory limit exceeded" (INV-R4), never OOM or wrong
  partial results. Block scan concurrency capped per query and globally by role semaphore.
- **Tantivy** (`search` builder/reader): `index_writer` heap budget per build (e.g., 32–64 MB
  [A], `EXP-005`), one builder per role slot, bounded segment cache via `search.*` config;
  query timeout and result cap enforced before serialization.
- **Block encode/decode (storage-blocks/compaction):** row-group sized streaming buffers,
  bounded staging file size; temp files in a dedicated directory with quota, cleaned on
  crash recovery. Decompression of untrusted blocks verifies checksum and caps output size.
- Process RSS target: each role binary has a soft/hard memory budget derived from
  configured buffers; exceeding soft budget sheds background work, exceeding hard budget
  aborts the process with a clear log (supervisor restarts; durable work resumes).

## 8. Backpressure signals

- Ingest: when queue bytes, pool acquire wait or ingestion p95 crosses thresholds, reject
  with `429`/`503` and `Retry-After` before accepting work that cannot be committed; never
  acknowledge then drop. Batch limits already reject oversized payloads.
- Analytics/graph queries: bounded queue with queue-depth timeout → `503` + problem detail
  (`INV-R4`), UI shows explicit unavailable state instead of empty data.
- Background work: admission deferral and low-priority pause when ingest latency/WAL/lag
  thresholds are exceeded; retention emergency expiry is the only background exception.
- Readiness: stays ready under transient backpressure; liveness unaffected. Saturation
  metrics drive alerts (`observability.md`).

## 9. Configuration surface

Environment/config (validated at startup; defaults [A] until experiments):

| Key | Default | Notes |
| --- | --- | --- |
| `OPENENGAGE_DB_MAX_CONNECTIONS` | `20` [V] | total in all-in-one |
| `OPENENGAGE_DB_POOL_API` / `_WORKER` / `_ANALYTICS` / `_COMPACTION` | see §3 | role budgets |
| `OPENENGAGE_DB_ACQUIRE_TIMEOUT_MS` | 5000 | |
| `OPENENGAGE_DB_STATEMENT_TIMEOUT_MS` / `_IDLE_TX_MS` / `_LOCK_TIMEOUT_MS` / `_WORK_MEM` | per role §6 | role overrides |
| `OPENENGAGE_QUEUE_MAX_BYTES` / `OPENENGAGE_QUEUE_MAX_ITEMS` | [A] | all bounded queues |
| `OPENENGAGE_CLAIM_BATCH_SIZE` | 50 | worker claims |
| `OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB` / `OPENENGAGE_ANALYTICS_TEMP_MB` | [A] | DataFusion |
| `OPENENGAGE_SEARCH_BUILDER_MEMORY_MB` | [A] | Tantivy |
| `OPENENGAGE_DECOMPRESSION_MAX_BYTES` / `OPENENGAGE_DECOMPRESSION_ENABLED` | off / cap | bomb guard |
| `OPENENGAGE_ROLE` | `all` | `all`/`api`/`worker`/`analytics`/`compaction` |

Config errors are startup errors naming the key; no silent clamp except documented auto-scale
in all-in-one pools with a warning log and metric.

## 10. Observability

Metrics: `openengage_db_pool_connections{role,state}` (idle/in_use/max),
`openengage_db_pool_acquire_seconds{role}`, `openengage_db_pool_acquire_timeouts_total{role}`,
`openengage_queue_bytes{queue}`, `openengage_queue_depth{queue}`,
`openengage_queue_rejected_total{queue,reason}`, `openengage_admission_in_flight{work_class}`,
`openengage_admission_deferred_total{work_class,reason}`,
`openengage_query_cancellations_total{role,reason}`,
`openengage_query_duration_seconds{role,kind}`, `openengage_work_mem_estimated_bytes{role}`,
`openengage_process_rss_bytes{role}`, `openengage_datafusion_memory_bytes{query_kind}`,
`openengage_disk_headroom_bytes`, `openengage_fairness_wait_seconds{role}`.
Logs/traces: pool/queue/tenant (shared mode), request id, cancellation reason, no payloads.
Alerts: pool saturation, acquire timeouts, queue rejection rate, RSS vs budget, disk headroom,
admission starvation.

## 11. Testing and acceptance

Required tests (PostgreSQL 18 testkit [V]):

1. **Bounds:** every queue rejects/waits at count and byte limits; oversized ingest bodies
   → `413` with exact limit; decompression bomb (nested/large gzip) aborts before memory
   growth; DataFusion query over memory limit fails explicitly, not OOM (INV-R1).
2. **Pool budgets:** startup rejects sum > max; acquire timeout returns 503/defers; per-role
   session settings verified via `SHOW`; all-in-one auto-scale warning.
3. **Cancellation:** cooperative token stops a batch at boundary with rollback; `pg_cancel_backend`
   cancels a long query and surfaces cancellation, not empty results; stale PID never
   terminates an unrelated session (re-verify before cancel).
4. **Fairness:** shared-mode multi-tenant load with weighted scheduling and per-tenant cap;
   small tenant progresses under large-tenant load; no starvation within bounded wait.
5. **Admission:** heavy-work limits enforced across workers using leases; disk below reserve
   defers compaction/import but never `destroy_dek`/`block_sends`; expired admission leases
   reclaimed.
6. **Claim batches:** worker never claims more than configured rows/bytes; partial index plan
   checked; one batch per transaction.
7. **Backpressure:** sustained overload yields 429/503/Retry-After and keeps acknowledged
   data lossless; readiness remains correct.

**Acceptance criteria:** all limits are server-enforced and tested; no unbounded queue or
pool; timeouts/cancellation verified against PostgreSQL; fairness and admission have tests
and metrics; pool != physical isolation is documented in operator guidance and architecture;
configuration is validated at startup.
