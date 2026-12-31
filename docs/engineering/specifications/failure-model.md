# Failure model specification

Status: **Recommended** (ADR-012, ADR-013, ADR-018). Each failure below is detected,
bounded and recovered without violating [`SYSTEM_INVARIANTS.md`](../SYSTEM_INVARIANTS.md).
Fault-injection tests are first-class deliverables, not optional hardening.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Failure assumptions

The system is designed against these stated assumptions; anything outside them is an
explicit limitation (§6):

- **Failure model:** processes are crash-stop (fail-stop): they stop, they do not corrupt
  their own outputs or forge messages (no Byzantine behaviour assumed from own code).
- **Durability:** PostgreSQL honours `fsync` and WAL durability; with
  `synchronous_commit = on` [V default] a committed transaction survives process and
  database crash (power loss of a single node assumed covered by PostgreSQL; storage
  hardware can still lie, which is why backup restore drills and block checksums exist).
  Operators may lower `synchronous_commit` only with a documented durability boundary
  (INV-D1).
- **Network:** messages may be delayed, dropped, duplicated or reordered; partitions are
  temporary; TCP checksums plus our block/audit checksums detect corruption. Client
  disconnects are ambiguous — the server does not know whether the client saw the response.
- **Clocks:** wall clocks may drift; **clock skew bound** is an operator assumption
  (default tolerance [A], e.g., ±60 s for token/webhook windows; skew beyond bound is
  detected by timestamp checks/alerts). Ordering, leases and timers use database time or
  monotonic elapsed time, never cross-node wall-clock comparisons.
- **Storage:** any byte of a block, file or backup may be corrupted; checksums detect it.
  Disk capacity is finite and can be exhausted by ingestion, WAL, temp files or operator
  action.
- **External providers:** may fail, time out after accepting a side effect, or return
  ambiguous results; they are not assumed idempotent (INV-C3).
- **Humans/operators:** misconfiguration (credentials, retention, limits) is possible;
  validation fails fast where it can and alerts otherwise.

## 2. RPO/RTO framework

| Tier | RPO | RTO | Basis |
| --- | --- | --- | --- |
| Acknowledged commit, primary alive | **0** | immediate (after reconnect) | `synchronous_commit=on`, receipt after commit (INV-D1) |
| App/role process crash | 0 | seconds (supervisor restart; worker resumes from DB leases/cursors) | stateless processes, durable jobs |
| PostgreSQL crash/restart | 0 | minutes [U, drill-measured] | WAL recovery, synchronous commit. EXP-008 disposable baseline: latest WAL replay to queryable median 1.51 s (1.32–3.58 s), synthetic 156.7 MB; production topology unmeasured |
| Primary loss / disaster | operator backup/PITR interval (`backup_rpo`) [U, OQ] | backup restore + WAL replay + verify (`restore_rto`) [U, drill-measured] | pgBackRest-style backup + WAL archive; restore drill (INV-R3). EXP-008 baseline: synthetic 156.7 MB single-host container, PITR RTO median 2.35 s (1.73–2.59 s), RPO 0 acknowledged commits lost to target LSN (archived WAL only); production/cross-region RPO/RTO still operator-defined [U, OQ] |
| Erased subject key destruction | n/a | **≤ 60 s** [V historical target] | KDL + vault wipe |
| Erased subject full saga | n/a | **≤ 24 h** [V schema target], hot tables ≤ 5 min | durable saga |
| External side effect after crash | at-least-once; no duplicate when provider idempotency key honored; ambiguous → `unknown` | manual/automated disposition | side-effect ledger (INV-C3) |

RPO/RTO numbers remain *framework placeholders* for production tiers/topologies; EXP-008
measured a disposable single-host baseline (see [EXP-008 evidence](../evidence/EXP-008.md)):
synthetic 156.7 MB, local archive, synthetic `drill.*` tables, 3 runs with >20% spread, no
offsite/encryption/erasure replay, so no production SLA is claimed. Backups do **not** carry the KDL or master key;
pre-erasure backups retain old block rows until backup expiry (see
[`customer-erasure.md`](customer-erasure.md) §8) — an accepted, documented RPO caveat for
erasure, not for committed primary data.

## 3. Failure catalogue

For each: detection, state impact, recovery, invariant, required test.

### F-01 Application process crash
- **Detection:** process exit / supervisor liveness; readiness gap; client connection reset.
- **Impact:** in-flight HTTP requests lost (client retries with idempotency key); background
  tasks stop; committed DB state intact.
- **Recovery:** restart; workers reclaim tasks after lease expiry; HTTP retries idempotent
  (`Idempotency-Key`, `event_id` dedupe); no state held only in memory.
- **Invariant:** INV-D1, INV-R4. **Test:** kill -9 at every request phase and worker step;
  restart; no lost acknowledged event, no committed state corruption.

### F-02 PostgreSQL crash / failover
- **Detection:** connection loss, PostgreSQL logs, readiness `postgres` error, replication
  lag monitor.
- **Impact:** all roles blocked; transactions in flight roll back; committed WAL survives
  per assumptions; clients see 503.
- **Recovery:** PostgreSQL restarts/failover; apps reconnect with backoff; jobs resume from
  durable state; restore/PITR if primary lost (INV-R3); block checksums verified if storage
  suspect.
- **Invariant:** INV-D1, INV-D2, INV-R3. **Test:** kill -9 postgres mid-write; restart;
  recover; committed count matches; consumers resume without skipping (INV-C2).

### F-03 Network partition (app ↔ DB, app ↔ provider, app ↔ app)
- **Detection:** connection/acquire timeouts, spurious lease expiry, `LISTEN/NOTIFY` gaps,
  provider timeouts.
- **Impact:** split-brain risk for workers; stale caches; ambiguous client outcomes.
- **Recovery:** DB alignment/lease + fencing tokens make stale workers harmless (INV-R2);
  NOTIFY wake-ups are only hints, polling/lease expiry converges; routing fails closed when
  catalog unreachable; provider calls classified via side-effect ledger.
- **Invariant:** INV-R2, INV-C3, INV-I2. **Test:** toxiproxy-style partition between two app
  nodes and DB; both try same job; only one commits; heal; no duplicates/loss.

### F-04 Ambiguous commit (client or server doesn't know outcome)
- **Detection:** connection reset/timeout during COMMIT; PG `idle_in_transaction_timeout`;
  client retry with same key returning duplicate receipt.
- **Impact:** client may retry a committed request.
- **Recovery:** idempotency key/dedupe returns the original receipt; server never assumes
  rollback on ambiguous commit; operators can check via request/event id.
- **Invariant:** INV-D1, INV-C1. **Test:** kill network after server sends COMMIT and before
  response; client retries; exactly one event row and same receipt.

### F-05 Duplicate delivery / duplicate ingestion
- **Detection:** duplicate `event_id`/`message_id` receipt counts; provider duplicate reports;
  dedupe hit metrics.
- **Impact:** extra work or duplicate provider send if outside dedupe window or provider
  lacks idempotency.
- **Recovery:** within window return duplicate, no side effect (INV-C1); external providers
  use idempotency keys and ledger; ambiguous outcomes `unknown` (never blind retry);
  duplicate deliveries alerted and dispositioned.
- **Invariant:** INV-C1, INV-C3, INV-C4. **Test:** replay batches in/after window, crash
  between provider accept and DB write; assert no automatic second send.

### F-06 Partial writes / torn block or file
- **Detection:** checksum mismatch, row-count mismatch, shorter file, `.tmp` leftovers,
  JSON parse failure on recovery, WAL/DB inconsistency alerts.
- **Impact:** an artifact is incomplete; must never become visible/acknowledged.
- **Recovery:** write-to-temp + fsync + rename for files; block visible only after checksum
  verified and manifest committed (INV-D2); incomplete blocks/rows swept; rejected request
  acknowledged nothing; restore/re-import from canonical or retry.
- **Invariant:** INV-D1, INV-D2, INV-R4. **Test:** truncate/zero a block after write before
  verify; inject crash mid-write; verify invisible, swept, readers fail loudly on corruption.

### F-07 Worker crash
- **Detection:** lease heartbeat stops; task lease expires; `worker_freshness` stale;
  readiness worker beat (> 60 s) [V].
- **Impact:** claimed task stalls but no other worker can double-commit.
- **Recovery:** lease expiry → reclaim with incremented fencing token; idempotent step
  resumes from cursor; dead tasks after max attempts alert for operator action.
- **Invariant:** INV-R2, INV-C2. **Test:** kill worker mid-step for every durable task type;
  reclaim; exactly-once effect, bounded retry.

### F-08 Expired lease / stale worker (zombie)
- **Detection:** lease expiry while old worker is paused (GC pause, partition, clock/
  timeout); commit affected-zero-rows metrics; fencing token mismatch errors.
- **Impact:** old worker attempts to commit/emit side effect after new owner started.
- **Recovery:** every state/side-effect write is conditional on `lease_id` and
  `fencing_token` in the same statement/transaction (INV-R2); stale commit updates zero
  rows; side-effect ledger refuses attempt for superseded lease; worker drops claim and
  re-reads state. Side effects already dispatched by a stale worker are governed by provider
  idempotency key (INV-C3).
- **Invariant:** INV-R2, INV-C3. **Test:** freeze stale worker, let lease expire, second
  worker completes, resume first; first's commit fails, no duplicate provider call.

### F-09 Disk exhaustion (data, WAL, temp, exports)
- **Detection:** headroom metrics/polls (70%/85% proposed thresholds [H]), PG `disk_full`
  errors, failed writes, admission denials, alerts.
- **Impact:** writes/compaction/ingest fail; WAL can fill; temp spill fails explicitly.
- **Recovery:** headroom reserve prevents compaction from filling disk
  ([`compaction.md`](compaction.md) §7); emergency retention expires already-expired
  classes and pauses heavy admission ([`retention.md`](retention.md) §10); WAL archiving
  alert; free space or expand; ingest returns explicit 503, never loses acked data; temp
  files cleaned on recovery.
- **Invariant:** INV-R1, INV-D1, INV-R4. **Test:** fill disk below reserve during ingest and
  compaction; jobs defer; emergency expiry frees space; no acknowledged event lost; temp
  spill returns explicit error.

### F-10 Memory exhaustion
- **Detection:** RSS vs budget metrics, OOM kill/supervisor restart, DataFusion memory limit
  errors, queue byte limits.
- **Impact:** process abort or explicit rejection; in-flight work lost/retried.
- **Recovery:** bounded queues, body/decompression limits, DataFusion/Tantivy budgets and
  RSS supervisor ([`resource-management.md`](resource-management.md) §7); OOM restarts role;
  durable tasks resume; failing endpoint returns 503/429 not crash loop (liveness prevents
  thrash).
- **Invariant:** INV-R1. **Test:** oversized query/batch/bomb drives explicit limit error;
  supervisor soft/hard budget behaviour; no OOM under bounded load.

### F-11 Corrupted block / segment / file
- **Detection:** checksum verify fails on read or restore; row count mismatch; `analytics`
  and search return explicit corruption error; restore checksum scan.
- **Impact:** affected block unreadable; queries over it fail explicitly (never zero rows,
  INV-R4); if source log still present, data may still be reconstructible.
- **Recovery:** quarantine block, fail queries referencing it, alert; rebuild from remaining
  copies (old generation during swap window, backup, retained log) or erase/retire block with
  recorded incident; superseded blocks untouched until cleanup. Corrupted backup/wal →
  restore from previous verified backup; never serve unverified restored data.
- **Invariant:** INV-R4, INV-D2, INV-R3. **Test:** flip bytes in block/segment/audit; read
  fails explicitly; rebuild path restores service; checksum-verified restore drill.

### F-12 Interrupted compaction
- **Detection:** job stuck/failed, orphan `building` block, lease expiry, crash logs.
- **Impact:** none visible if before manifest commit; block visible with unmarked log rows if
  after (dedupe handles).
- **Recovery:** reclaim lease; resume/sweep idempotently; manifest commit atomic (INV-D2);
  cleanup re-run; amplification counters partial.
- **Invariant:** INV-D2, INV-D3. **Test:** crash injection at every compaction transition
  ([`compaction.md`](compaction.md) §10).

### F-13 Interrupted migration / rebalance
- **Detection:** migration state/cursor not advancing, verification mismatch, barrier
  timeout, epoch mismatch errors.
- **Impact:** tenant shard partially copied; writes fenced or blocked during barrier;
  migration never leaves two owners.
- **Recovery:** resume from cursor; re-verify counts/checksums before cutover; rollback
  pre-cutover; post-cutover old owner fenced by epoch; writes during barrier get explicit
  503/retry (`distributed-execution.md` §8).
- **Invariant:** INV-I2, INV-D3, INV-R2. **Test:** kill at copy/catch-up/verify/cutover/flip
  ([`distributed-execution.md`](distributed-execution.md) §12).

### F-14 Compression bomb / oversized body
- **Detection:** compressed vs decompressed bytes cross cap while streaming; decode ratio
  limit; `413` metric; CPU/memory spike.
- **Impact:** otherwise memory/CPU exhaustion from tiny payload.
- **Recovery:** abort decode before allocation completes; reject `413`/`415`; close
  connection; no partial write; decompression disabled by default
  (`resource-management.md` §4).
- **Invariant:** INV-R1. **Test:** gzip/zstd bomb and nested encodings under memory
  measurement; rejected without growth; legitimate compressed payload within caps accepted
  when enabled.

### F-15 Tenant isolation violation
- **Detection:** cross-tenant access tests/canary probes failing, RLS/mandatory-predicate
  violations, audit log anomalies, shard-epoch/directory mismatch.
- **Impact:** potential data exposure — highest severity.
- **Recovery:** fail closed; revoke keys/sessions; incident audit bundle with access log
  scope; fix predicate/RLS and add regression test; in deployment-scoped mode invariant is
  structural (one org per DB) [V] and shared mode enforces `tenant_id` in SQL + app guards
  (INV-I2).
- **Invariant:** INV-I2. **Test:** cross-tenant access matrix per endpoint/repository, crafted
  IDs, export/task scoping, RLS on/off tests.

### F-16 Query resource exhaustion
- **Detection:** `statement_timeout`, DataFusion memory limit, cancellation, admission
  deferral, p99 spikes, pool saturation.
- **Impact:** slow/failed analytics, contention for ingest.
- **Recovery:** timeouts and cancellation (`pg_cancel_backend` + cooperative token), memory
  pools, per-role limits and admission; explicit error to user; admin cancel by job id;
  slow query plan review (`EXP-006`).
- **Invariant:** INV-R1, INV-R4. **Test:** runaway query cancelled; memory limit error;
  ingest latency protected under analytics load.

### F-17 Credential leakage (master key, PII hash key, API key, provider token, DB creds)
- **Detection:** secret scanning, audit anomalies, unusual auth patterns, operator report.
- **Impact:** potential PII decryption or unauthorized access.
- **Recovery:** rotate affected credentials (master key wrap id versioning, API keys hashed
  revocable, provider tokens encrypted/revocable); revoke sessions (HKDF session key derived
  from master key — rotation invalidates sessions); incident review; KDL unaffected
  (contains no secrets); logs never contain secrets (redaction).
- **Invariant:** INV-I3, INV-I4. **Test:** log redaction fixtures; rotation drill; revoked
  key/session rejected; leaked old key cannot decrypt after vault re-wrap/destruction.

### F-18 Provider outage / ambiguous provider outcome
- **Detection:** connector circuit breaker/timeouts, error rates, side-effect ledger
  `unknown` count, provider status.
- **Impact:** deliveries delayed/failed; ambiguous sends possible.
- **Recovery:** retryable outcomes back off with jitter/rate limits; ambiguous → `unknown`
  needs review, never blind retry (INV-C3); circuit breaker sheds load; provider outage does
  not block ingest or other connectors; consent/suppression rechecked at dispatch (INV-C4).
- **Invariant:** INV-C3, INV-C4. **Test:** provider timeout after accept; assert no auto
  resend and disposition flows; outage isolation between providers.

### F-19 Clock skew
- **Detection:** time source offset checks, timestamp validation failures, OAuth state/webhook
  window rejections, timer anomalies, DB vs node time delta metrics.
- **Impact:** prematurely expired/valid leases, OAuth/webhook rejections, wrong grace/expiry
  decisions.
- **Recovery:** leases/timers use database `now()`/monotonic elapsed time, not node wall
  clock; OAuth/webhook windows ±300 s tolerance and skew alert; clock sync (NTP) operation
  requirement; grace/reseal decisions based on DB time; skewed node fails health check or is
  drained.
- **Invariant:** INV-C1, INV-R2, INV-R4. **Test:** skew node clock backwards/forwards; leases
  and timers unaffected where DB-timed; webhook window explicitly rejects outside tolerance;
  detection alert fires.

### F-20 Restore/backup failure (supporting INV-R3)
- **Detection:** scheduled restore drill fails, checksum mismatch, KDL replay mismatch,
  migration version mismatch.
- **Impact:** unverified backups = no disaster recovery.
- **Recovery:** restore previous verified backup; replay KDL + tombstones before serving
  (`customer-erasure.md` §8); verify checksums/invariants; record drill result.
- **Invariant:** INV-R3, INV-I3. **Test:** scheduled restore drill with synthetic traffic
  and erasure fixture; fail drill blocks release/deployment gate. Baseline harness
  `experiments/EXP-008/` (Measured (this goal), run `20261231T182911Z`) covers
  backup/PITR/latest/logical restore, checksum/digest/audit/consumer checks and
  target-validation/missing-WAL failure injection; erasure fixture/KDL-tombstone replay,
  `/readyz`, storage corruption/disk-full, timestamp-target restore and scheduling in CI
  remain to be added.

## 4. Fault-injection and chaos requirements

- **Testkit** [V `testkit` planned] provides: crash injection hooks at named transitions
  (compaction, erasure, imports, retention, migration, manifest commits), process kill
  helpers, PostgreSQL stop/start, network partition proxy, disk-space limiter, clock skew
  control, checksum corruptor, provider mock (timeout/accept-then-drop/ambiguous), memory
  cap harness.
- **CI (required):** deterministic fault tests for F-01..F-13, F-19 on PostgreSQL 18 for
  every invariant: D2/D3 property tests, C2 commit-order test, R2 stale-worker test, R1
  limits/bombs, R4 storage failure injection, I3 erasure crash resume, I4 audit tamper
  fixture, F-14 bomb, F-15 cross-tenant matrix.
- **Nightly/staging:** longer chaos runs (random kill loops under synthetic ingest),
  PostgreSQL failover/failback, restore drill (F-20), disk fill, provider outage, multi-node
  partition in mode 2/3.
- **Acceptance gate:** any new durable task type or state machine ships with its crash
  points listed and at least one injected-crash test; a failure without a catalog entry,
  detection signal and test is not considered handled (fail loudly, INV-R4).

## 5. Limitations

- No Byzantine fault tolerance; a compromised process with DB credentials can violate
  isolation (mitigated by least privilege, audit; `security-model.md`).
- Cross-shard operations have no atomic recovery; partial child tasks are tracked and
  reported, never rolled back globally.
- RPO/RTO for production disaster remain placeholder until production drills/ops are measured. EXP-008 measured a disposable single-host baseline (synthetic 156.7 MB, PITR RTO median 2.35 s, local archive, synthetic `drill.*` tables, 3 runs with >20% spread); production/cross-region RTO, offsite/encryption, production block/manifest schema and erasure/key-destruction replay remain unmeasured; operator tier targets still required.
- Backup erasure caveat: pre-erasure backups retain old block rows until expiry; KDL/key
  destruction only protects vault PII.
- Provider idempotency limits duplicate prevention; ambiguous outcomes require manual
  disposition.

## 6. Observability of failure

Every failure path emits a structured error/log with `failure_id`, `component`,
`request_id`/`job_id`, redacted context, and increments
`openengage_failures_total{failure_id,component}`; alerts route by severity (F-15/F-17
highest). Readiness reports degraded dependencies; dashboard shows explicit error states
(INV-R4), never empty substitutes.
