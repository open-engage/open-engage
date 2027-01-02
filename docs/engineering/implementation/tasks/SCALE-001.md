> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# SCALE-001 — Virtual-shard routing/ownership prototype and sharding threshold

- **Milestone:** M13
- **Priority:** medium
- **Owner role:** distributed-systems-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** PERF-001
- **Referenced ADRs:** ADR-015 (`docs/engineering/adr/ADR-015-scaling-virtual-shards.md`), ADR-014, ADR-019, ADR-001
- **Referenced specifications:** `docs/engineering/specifications/distributed-execution.md`, `docs/engineering/benchmarks/capacity-model.md`
- **Estimated complexity:** L

## Objective
Validate the scaling path before it is needed: prototype virtual-shard routing/assignment, shard catalog, ownership fencing and migration procedure with tests; derive sharding threshold from measured single-instance envelope; document non-goals (no cross-shard transactions); no production sharding yet.

## Existing components affected
- `crates/domain/src/lib.rs` (IDs/tenancy model; optional shard/tenant key design)
- `crates/storage/src/lib.rs` / repositories (routing abstraction seam, ownership fencing)
- `crates/engine` and `apps/openengage` process roles/config (RES-001 roles)
- DUR-001 leases/fencing primitives (ownership fencing reuse)
- PERF-001 capacity measurements + `benchmarks/capacity-model.md`
- Migration runner (MIG-002) and testkit disposable PG clusters

## Expected new components
- Prototype (isolated module/crate or experiment harness) for virtual shard mapping (e.g., 256/1024 logical shards), rendezvous hashing placement, shard catalog schema, ownership leases/fencing.
- Shard migration/rebalancing procedure prototype (copy/verify/cutover/cleanup) with resumability and fencing tests.
- Threshold analysis doc deriving required scale trigger from measured PERF-001 envelope; updated capacity-model/distributed-execution docs.
- Test harness with multiple disposable PostgreSQL databases for placement/migration/fencing scenarios.

## Scope (what must be built)
- Define virtual shard model: logical shard count, assignment of tenant/customer partitions to physical databases (default deployment-scoped per ADR-019; optional shared multi-tenant mode design considered), rendezvous hashing placement API.
- Shard catalog storage/API: shard id, physical DB reference, ownership epoch/fencing token, state (active/draining/migrating), version.
- Ownership fencing: single owner per shard/partition enforced via DUR-001 lease/fencing; stale owner writes rejected in same transaction/check.
- Migration procedure prototype: plan move -> snapshot/backfill -> verify checksums/counts -> fence old owner -> cut over catalog pointer -> cleanup; resumable/idempotent; no cross-shard transactions.
- Routing layer prototype: route tenant/customer key to shard; document scatter-gather/partial aggregation boundary for cross-shard queries and non-goals.
- Threshold: derive conditions/metrics from measured PERF-001 single-instance envelope (connection/WAL/IO/CPU/latency points) at which sharding/role separation is required; document uncertainty and trigger metrics.
- Tests for assignment stability/minimal movement, fencing, migration crash/resume, routing; all in disposable environment.

## Explicit non-goals
- No production sharding implementation, no mandatory distributed infrastructure, no shard deployment automation.
- No cross-shard transactions; no global consistency across shards; no cross-shard writes promised.
- No change to default single-instance architecture; no new mandatory dependency.
- No implementation of optional cold tier/replicas.

## Required interfaces
```rust
pub trait ShardRouter { fn shard_for(&self, key: &PartitionKey) -> ShardId; }
pub trait ShardCatalog { async fn assign(&self, shard: ShardId, target: PhysicalShard, fence: FencingToken) -> Result<(), ShardError>; }
```
Prototype APIs: assignment table/mapping, ownership lease/epoch check, migration job state machine, verification report (counts/checksums), routing function deterministic under catalog version. Keep prototype isolated from production paths (experiment/feature-gated module).

## Data model requirements
- Prototype schema (isolated/migration-gated or experiment DB): shard catalog/assignment/ownership epoch tables; mapping keys; migration progress/verification records.
- No production schema change required; if catalog tables added they are additive/feature-gated and not used in default mode.
- Partition key definition aligned with ADR-019 tenant model decision (default deployment vs optional tenant_id).

## Correctness invariants
- INV-R2 fencing: stale shard owner cannot commit writes after ownership epoch changes.
- INV-I2 tenant/customer partition isolation across shards (single-shard ownership per tenant; no cross-tenant placement violation).
- INV-R3 recoverability of migration state; idempotent resume; no data loss/duplication in prototype move.
- YAML acceptance: routing hash/assignment, shard catalog, fencing and migration procedure prototype tested; threshold derived from measured single-instance envelope; non-goals (cross-shard tx) documented; no production sharding yet.

## Implementation requirements
- Assignment algorithm deterministic and documented (rendezvous hashing properties: minimal movement on membership change).
- Ownership fencing integrated with DUR-001 lease primitives or equivalent prototype check in same statement/transaction; tests prove stale commit rejection.
- Migration prototype: copy/verify/cutover/cleanup with explicit states; verification compares counts/checksums; failure/crash resumable; rollback before cutover safe.
- Threshold analysis uses measured PERF-001 data points (not fabricated); clearly separate measured vs modelled; state assumptions and when re-evaluation needed (OQ-12).
- Prototype excluded from production default build paths or behind explicit opt-in flag; docs mark experimental.

## Error handling requirements
- Fencing/stale owner rejected loudly; catalog conflicts/version mismatch surfaced.
- Migration verification mismatch aborts cutover and preserves old owner; resumable.
- Unknown shard/route failure returns explicit error, never misroutes to wrong shard.
- Prototype unsupported operations (cross-shard tx) rejected explicitly.

## Concurrency requirements
- Concurrent ownership changes/migration/catalog updates serialized via fencing/epochs; no split-brain owner.
- Concurrent routing reads consistent with catalog version/snapshot; ownership transfer atomic cutoff.
- Tests simulate racing old/new owners and concurrent migration resumption.

## Resource constraints
- Prototype/test environments disposable and bounded; no production workload changes.
- Migration prototype batches/copies bounded with resumability and headroom consideration (reference LIFE-001 patterns).
- Routing lookup O(1)/bounded per request.

## Security requirements
- Shard credentials/physical DB references not logged; least privilege per shard connection documented.
- Tenant isolation across shards; routing key/crafted IDs cannot access another tenant's shard data.
- Prototype authz/audit for catalog mutations; no production secrets in fixtures.

## Migration requirements
- Prototype migration procedure documented with states, verification and rollback; no production data migration performed.
- If any additive catalog schema is later promoted, must go through MIG-002 single chain; currently prototype-scoped.
- Update `specifications/distributed-execution.md`/capacity model with threshold and open questions; coordinate with OQ-12.

## Observability requirements
- Prototype metrics/report: assignment distribution, movement count, ownership epoch changes, migration progress/verification, routing latency.
- Threshold trigger metrics defined from PERF-001 measurements for operators (when to plan sharding).
- Document what production observability would be needed if promoted (not implemented now).

## Test requirements
- Unit tests: rendezvous hash assignment stability/minimal movement; routing determinism; catalog state validation; fencing check.
- Integration tests: multi-disposable-PG shard prototype migration (copy/verify/cutover/cleanup); routing across shards; resume after interruption.
- Failure/fault tests: stale owner commit rejected; crash mid-migration resumes without loss/duplication; verification mismatch aborts; split-brain prevention under concurrent ownership changes.
- Benchmark requirements: prototype routing/migration overhead measured on disposable env; threshold derived from PERF-001 measured envelope (label modelled/assumed parts; no fabricated numbers).

## Acceptance criteria
- Routing hash/assignment, shard catalog, fencing and migration procedure prototype tested.
- Threshold derived from measured single-instance envelope.
- Non-goals (cross-shard tx) documented; no production sharding yet.

## Rollback strategy
- Prototype isolated/opt-in; removing/disabling has no production impact. No production data/schema rollback needed (additive feature-gated tables if any dropped only before promotion).

## Legacy removal requirements (if any)
- None.

## Review requirements
- architecture: prototype boundaries, routing/placement model, alignment with ADR-015/ADR-019, threshold honesty.
- reliability: fencing/split-brain prevention, migration resumability/verification, explicit non-goals.

## Known risks
- R-07 (single PG bottleneck before modelled numbers), R-13 (multi-tenant OQ-01 unresolved invalidating tenant partitioning assumptions), R-19 (threshold extrapolation).

## Blocking questions

- Resolved/deferred 2026-12-31: OQ-01 — deployment-scoped default approved (shared mode optional/unbuilt). See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/specifications/distributed-execution.md`, `docs/engineering/benchmarks/capacity-model.md`, ADR-015, ADR-014, ADR-019, ADR-001, PERF-001 results, TASK_GRAPH.yaml SCALE-001.
