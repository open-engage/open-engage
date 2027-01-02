> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# LIFE-003 — Erasure across blocks, search, projections, exports with verification

- **Milestone:** M10
- **Priority:** high
- **Owner role:** security-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** STO-008, SRCH-003, ANA-002
- **Referenced ADRs:** ADR-018 (`docs/engineering/adr/ADR-018-storage-lifecycle-compaction-erasure.md`), ADR-020 (`docs/engineering/adr/ADR-020-security-model.md`), ADR-010, ADR-009
- **Referenced specifications:** `docs/engineering/specifications/customer-erasure.md`, `docs/engineering/specifications/security-model.md`, `docs/engineering/specifications/search-engine.md`
- **Estimated complexity:** L

## Objective
Guarantee privacy erasure across every new representation (blocks, search segments, projections, exports, remote actions) with verification, audit evidence, idempotent resumable saga execution and documented completion boundary/SLA.

## Existing components affected
- `crates/engine/src/security/erasure.rs`, `erasure_connectors.rs`, `dsar.rs`, `runtime.rs`, `vault.rs`
- `crates/storage/src/security/erasure.rs`, `dsar.rs`, `kdl.rs`, `vault.rs`, `retention.rs`
- `identity.deletion_requests` / `deletion_request_steps` / `key_destruction_ledger`, `identity.pii_vault`
- Block store/manifest (STO-008), search segment lifecycle (SRCH-003), projections (ANA-002), exports (`analytics.export_jobs`)
- `apps/openengage/src/http/handlers/privacy.rs`, `apps/openengage/src/routes/api.rs`, dashboard erasure dialog
- `crates/engine/src/connectors/removal.rs`, `privacy.rs`

## Expected new components
- Unified erasure saga coordinator covering log rows, blocks (rewrite generations), search segments, projections/rollups, exports and remote connector/channel requests.
- Completeness verification scanner across all representations + audit evidence builder.
- Completion boundary/SLA policy document and enforcement state machine.
- Remote action reporting with provider capability matrix (INT-004/OQ-15).

## Scope (what must be built)
- Extend existing deletion request saga steps to include: event log/rows, affected Parquet blocks rewrite/exclude/mask, search segments rebuild/remove, projections/rollups invalidation, exports/files purge, vault key destruction, remote provider deletion/removal requests with honest unknown reporting.
- Verification scan proving no readable subject data remains in rows/blocks/search segments/projections/exports after completion.
- Audit evidence records for each step and final verification; completion boundary/SLA documented per OQ-18 (parametric until resolved).
- Idempotent, resumable crash-safe saga using DUR-001 tasks/leases/fencing; double-complete idempotent.
- Handle subject identity merges/aliases consistently (all linked identifiers/customers per identity merge log).

## Explicit non-goals
- No new erasure business SLA promise before OQ-18 decision; document parametric boundary.
- No backup deletion/rewrite implementation (policy wording per OQ-18; restore drill LIFE-004).
- No search/projection subsystem implementation (dependencies own them).
- No dashboard redesign; preserve erasure API/UX contracts.

## Required interfaces
```rust
pub trait ErasureTarget {
    async fn plan(&self, subject: &ErasureSubject) -> Result<Vec<ErasureUnit>, ErasureError>;
    async fn erase(&self, unit: ErasureUnit, fence: FencingToken) -> Result<ErasureReport, ErasureError>;
    async fn verify(&self, subject: &ErasureSubject) -> Result<VerifyReport, ErasureError>;
}
```
Saga step table retains existing `deletion_request_steps` contract extended with target types; all mutations fenced; verification scanner enumerates representations via traits.

## Data model requirements
- Preserve `identity.deletion_requests`/`deletion_request_steps`/`key_destruction_ledger` external semantics; add target-type/evidence metadata via additive migrations.
- Erasure tombstones/subject markers stored durably to prevent re-materialization by replay/backfill/search/projections.
- Block rewrite generations/manifest states recorded per STO-008; search segment generations per SRCH-003; projection invalidation markers per ANA-002.
- Audit evidence append-only linked to audit chain where required; exports file lifecycle state recorded.
- Single versioned migration chain.

## Correctness invariants
- INV-I3: PII stripped/kept only encrypted vault; erasure destroys key/values, removes/masks derived data including blocks/search segments within completion boundary, records audit evidence; idempotent and resumable.
- INV-I1 identity stability/merge mapping ensures all aliases covered.
- INV-R2 fencing; stale worker cannot mark step complete.
- INV-D3 erasure removes only subject data, never other subjects'.
- YAML acceptance: end-to-end erasure saga covers all derived representations and remote actions; verification scan + audit evidence; idempotent resume and double-complete tested; completion boundary/SLA documented per OQ-18.

## Implementation requirements
- Saga enumerates all subject identifiers/profiles from identity/merge log and vault keys before starting; new identifiers discovered during saga are reconciled.
- Each target step: plan -> execute (fenced) -> verify; failure keeps step retryable with observable error.
- Blocks/search rewrites create new generations excluding subject; old generations retired only after visibility commit; readers never see erased data post-completion.
- Projections/rollups: remove subject rows or mark buckets dirty/rebuild; ensure aggregates cannot re-include erased subject via event reprocessing (tombstone).
- Exports: purge files/data for subject; DSAR exports respect erasure.
- Remote actions: request provider deletion where capability supported; unknown/unsupported reported as such, not silently omitted.
- Completion only after verification scan passes; double-complete returns idempotent success with evidence.

## Error handling requirements
- Any target failure leaves request incomplete with explicit step error/retry state; no partial "completed" status.
- Verification failure blocks completion and raises alert/audit event.
- Provider remote deletion failure/unknown recorded honestly; configurable policy for blocking vs reporting per spec/OQ-18.
- Missing vault key/already destroyed is idempotent success, not error.

## Concurrency requirements
- Multiple saga workers safe via DUR-001 leases/fencing per request/step.
- Erasure racing with compaction/checkpoint/backfill must not reintroduce erased rows; tombstones and manifest coordination prevent resurrection.
- Concurrent double-delete requests for same subject coalesce or both complete idempotently without inconsistent evidence.
- Compaction/retention skip/coordinate with erasure in progress per ordering spec.

## Resource constraints
- Block/segment rewrites bounded in batch size/headroom; obey role budgets/headroom (RES-001/LIFE-001).
- Verification scans paginated/bounded; no full-table memory load.
- Export purge streaming/bounded.

## Security requirements
- Only authorized actors/requests can initiate erasure; audit every transition (INV-I4).
- Vault key destruction permanent; key material never logged.
- Evidence records must not themselves contain erased PII beyond allowed tombstone identifiers/hashes per policy.
- Remote request credentials scoped; no secret leakage.

## Migration requirements
- Extend existing saga additively; existing in-flight deletion requests remain resumable with new target types (steps default/plan created).
- Backfill/mapping for historical completed requests? Document verification scope (new representations added after cutover; historical blocks covered when backfilled/retention).
- Rollback: feature flag can pause new target steps, but privacy-guaranteed erasure must not be falsely marked complete; partial steps remain durable.

## Observability requirements
- Metrics: requests/step durations, backlog, failures, verification failures, blocks/segments rewritten, remote unknown counts, completion boundary timings.
- Alert on overdue erasure (SLA), failed verification, stuck saga.
- Audit evidence queryable for compliance; trace correlation per request.

## Test requirements
- Unit tests: subject enumeration incl. merges/aliases; step state machine transition matrix; verification report logic.
- Integration tests: end-to-end erasure across log rows/blocks/search/projections/exports/vault; audit evidence; API/UI contract.
- Failure/fault tests: crash mid-saga resumes; double-complete idempotent; stale worker fencing; compaction/backfill racing erasure cannot resurrect; verification failure blocks completion; erased data absent from query/export.
- Benchmark requirements: erasure throughput/rewrite cost measured by block count; no fabricated SLA numbers.

## Acceptance criteria
- End-to-end erasure saga covers all derived representations and remote actions.
- Verification scan + audit evidence; idempotent resume and double-complete tested.
- Completion boundary/SLA documented per OQ-18.

## Rollback strategy
- Saga steps are durable and idempotent; rollback/pause via feature flag leaves requests in explicit state, never marks complete early. Schema additive; no destructive rollback. Old data erased cannot be restored (except backup caveat per policy).

## Legacy removal requirements (if any)
- Legacy erasure/retention worker replacement sequenced by LEG-002 after parity; existing `deletion_request_steps` contract retained until then.

## Review requirements
- security: completeness across all representations, vault/key destruction, remote action honesty, audit integrity, no PII leakage in evidence.
- reliability: resumable idempotent saga, fencing, race safety with compaction/backfill, verification gating.

## Known risks
- R-06 (erasure misses derived representations or expensive), R-22 (remote provider removal capability unknown), R-24 (backups/RPO).

## Blocking questions
- OQ-18 (erasure completion SLA and backup key-destruction policy) blocks final SLA/backup wording; saga remains parametric.
- OQ-15 (provider deletion capability matrix) affects remote action guarantees.
- OQ-13 (legacy partition retention/backfill) affects historical data erasure scope.

## Evidence / references
- `docs/engineering/specifications/customer-erasure.md`, `docs/engineering/specifications/security-model.md`, `docs/engineering/specifications/search-engine.md`, ADR-018, ADR-020, SYSTEM_INVARIANTS (INV-I3, INV-I4, INV-R2), FEATURE_PARITY_MATRIX F11, TASK_GRAPH.yaml LIFE-003.
