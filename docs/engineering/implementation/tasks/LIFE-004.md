> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# LIFE-004 — Backup/restore/PITR drill harness and RPO/RTO documentation

- **Milestone:** M10
- **Priority:** high
- **Owner role:** sre
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** STO-004, EXP-008
- **Referenced ADRs:** ADR-018 (`docs/engineering/adr/ADR-018-storage-lifecycle-compaction-erasure.md`), ADR-021 (`docs/engineering/adr/ADR-021-observability-and-gates.md`), ADR-001
- **Referenced specifications:** `docs/engineering/benchmarks/experimental-results.md`, `docs/engineering/specifications/failure-model.md`, `docs/engineering/specifications/observability.md`
- **Estimated complexity:** M

## Objective
Prove recoverability of the new storage state (row log + Parquet blocks + manifests + outbox/ledger): build a repeatable restore/PITR drill harness, verify invariants after restore, and publish measured restore time/RPO/RTO with limitations.

## Existing components affected
- `crates/testkit` (disposable PostgreSQL environments)
- New block store/manifest schema (FMT-003/STO-002/STO-004) and event log
- `app.*`/`delivery.*`/`projections`/outbox state affected by restore
- `.github/workflows/quality.yml` (CI/scheduled job integration)
- Existing operator postgres guide under `docs/` (update per OPS-001)
- `bench/scale`, `bench/v0.1` harness patterns; EXP-008 baseline results

## Expected new components
- Restore drill harness/scripts (disposable PostgreSQL, backup base + WAL/PITR or logical dump + verification) under testkit/bench or scripts.
- Verification suite: schema/migration version check, block manifest/checksum reconciliation, event count/checksum reconciliation, invariant checks (INV-D/C/R), consumer resume check without duplicate external side effects beyond documented bounds.
- CI/scheduled job running drill on synthetic data; results artifact storage path.
- RPO/RTO documentation and restore runbook (basis for OPS-001).

## Scope (what must be built)
- Repeatable drill procedure: seed synthetic populated DB with log+blocks+manifests+outbox, run backup, simulate failure/cut point, restore to target point (PITR where WAL archiving available; document logical backup fallback).
- Post-restore verification: schema version matches, block bytes/checksum valid, manifest visible set consistent, counts/checksums match expected snapshot, invariants hold, consumers resume safely.
- Measure restore time/data size and RPO/RTO per deployment form; clearly separate measured vs modelled values; publish limitations.
- Runbook with exact commands and rollback/verification steps; exercised in CI or scheduled job (CI-able subset; full drill scheduled).
- Verify restored blocks/manifests readable through STO-004 reader and compaction can resume.

## Explicit non-goals
- No managed backup service or external storage dependency added; default PostgreSQL backup/WAL mechanisms only.
- No backup encryption/key management redesign beyond documenting policy (OQ-18 interaction).
- No full production DR automation; harness/runbook only.
- No claim of RPO=0 for disaster beyond operator-configured replica/backup (primary commit durability unchanged).

## Required interfaces
- Drill config (PostgreSQL URL, data fixture size/profile, backup mode, restore target) + CLI/script entry point.
- Verification report type: schema version, manifest/block checks, event reconciliation, invariant results, consumer resume status, timings, data sizes.
- CI job target (e.g., `just`/make/cargo alias or shell script documented) and artifact output location under benchmarks/results.

## Data model requirements
- No production schema changes in this task; rely on FMT-003/STO-002/STO-004 schema and migrations.
- Drill fixtures create realistic distribution of log rows, sealed blocks, manifests (including retiring/deleted states), dedupe, outbox/tasks, projections.
- Results artifacts JSON/Markdown include environment (PG version, hardware, config, commit) and measured/derived labels.

## Correctness invariants
- INV-R3 recoverability: backup + WAL PITR restores to any point after last completed commit; restore verifies invariants and consumers resume without losing/duplicating external side effects beyond documented bounds.
- INV-D2/D3 after restore: visible blocks complete, checksums verify, no accepted event lost; manifest state machine consistent.
- INV-R4: verification failures fail loudly, no silent success.
- YAML acceptance: repeatable restore drill restores DB incl. blocks/manifests and verifies invariants; measured restore time/RPO/RTO published with limitations; runbook exists and is exercised in CI or scheduled job.

## Implementation requirements
- Harness must be deterministic/repeatable: pinned PostgreSQL major/version, documented config, fixture seed manifest, raw output stored.
- Cover both logical backup/restore and WAL PITR path where supported; document gaps if WAL archiving not available in environment.
- Verification must compare expected counts/hashes captured before backup; block checksum verification via STO-002 reader.
- Drill runs on disposable DB only; never touches production data.
- Timing measurements recorded alongside hardware/config per methodology.

## Error handling requirements
- Any verification mismatch fails drill with explicit report/diagnostics; exit nonzero.
- Restore failure surfaces full error/logs; no false pass.
- Missing blocks/corrupt checksum detected explicitly; manifest inconsistencies reported.

## Concurrency requirements
- Drill may simulate concurrent writers/consumers during backup; verification ensures consistent snapshot semantics and no partial block visibility.
- Consumer resume after restore verified for duplicate prevention per ledger/outbox semantics (documented bounds).

## Resource constraints
- CI-able subset bounded in time/size; full drill scheduled separately.
- Disposable PostgreSQL storage/cleanup controlled; no unbounded disk usage in CI.
- Harness memory bounded streaming verification.

## Security requirements
- Fixtures use synthetic data without real secrets/PII; backup artifacts handled as sensitive if any realistic fields.
- Restore verification checks PII/erasure-related state consistency (vault/key ledger) where fixtures include it; document backup erasure caveat (OQ-18).
- No credentials committed; drill config uses env vars.

## Migration requirements
- Harness expects MIG-002 single migration chain; verifies restored schema equals expected migration version (supports fresh vs upgraded installs).
- Update operator docs with restore procedure and new block/manifest state; coordinate with OPS-001 docs review.
- Rollback: harness additive; no production change.

## Observability requirements
- Drill emits timing/verification metrics and artifacts; integrate with CI reporting and dashboards/alerts definitions (backup age, last successful restore drill) for OPS-001.
- Alert definition for failed scheduled drill included.

## Test requirements
- Unit tests: verification report checks (checksum/count/manifest/schema), config parsing.
- Integration tests: drill on disposable PostgreSQL with synthetic populated DB including blocks/manifests; both logical backup and PITR path (where available).
- Failure/fault tests: deliberately corrupt block/missing WAL/mismatched count -> drill fails loudly; restore of mid-compaction manifest state consistent.
- Benchmark requirements: measured restore time/throughput and RPO/RTO recorded on defined hardware/config; label historical numbers as historical and never fabricate results.

## Acceptance criteria
- Repeatable restore drill restores DB incl. blocks/manifests and verifies invariants.
- Measured restore time/RPO/RTO published with limitations.
- Runbook exists and is exercised in CI or scheduled job.

## Rollback strategy
- Harness/docs CI-only additive; removing scheduled job has no production impact. Restore procedure itself is the rollback mechanism for production incidents.

## Legacy removal requirements (if any)
- None directly; old operator postgres guide/docs updated via OPS-001 after cleanup.

## Review requirements
- reliability: completeness and honesty of restore verification, PITR coverage, RPO/RTO definitions, failure detection.

## Known risks
- R-24 (restore/PITR never exercised or too slow), R-06/R-19 (backup erasure caveat, measured vs extrapolated honesty).

## Blocking questions

- OQ-18 (backup key-destruction/erasure policy) affects restore/erasure caveat wording.
- Resolved/deferred 2026-12-31: OQ-03 — deferred to BASE-001/PERF-001 measurement; provisional targets, OQ-11 — synchronous_commit=on default accepted; no relaxed durability by default. See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/benchmarks/experimental-results.md` (EXP-008), ADR-018, ADR-021, ADR-001, `docs/engineering/specifications/failure-model.md`, SYSTEM_INVARIANTS (INV-R3, INV-D2, INV-D3), TASK_GRAPH.yaml LIFE-004.
