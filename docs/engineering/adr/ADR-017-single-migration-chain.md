> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-017: Single ordered checksummed migration chain

- **Decision ID / Title:** ADR-017 — One ordered, checksummed migration chain replacing embedded DDL and the duplicate upgrade path
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The repository has two schema migration paths. `docs/specs/02-database-schema.sql` is 2,769 lines and is embedded at compile time by `crates/migrators/src/lib.rs` through `include_str!`; `crates/migrators` also holds incremental upgrade SQL constants for later features [V: `crates/migrators/src/lib.rs`; `CURRENT_STATE.md` §1, §6]. Separately, `apps/openengage/database/migrations/*.rs` contains 12 framework migrations (about 230 lines total) whose initial migration executes the embedded DDL only when `app.api_keys` is absent, followed by migrations for upgrades [V: `CURRENT_STATE.md` §1, §6]. Readiness in `crates/storage/src/lib.rs` probes a long list of `to_regclass`/column checks to infer whether the latest schema changes exist [V: `storage/src/lib.rs`; `CURRENT_STATE.md` §6]. Existing installations are baselined then upgraded through this bridge-like path.

This dual path creates schema drift risk between fresh installs and upgraded databases, makes checksums/order unenforceable, couples schema artifacts to compilation, and keeps readiness fragile as every new migration requires another probe entry [V: `TECHNICAL_DEBT.md` TD-04; `RISK_REGISTER.md` R-15]. The research goal cannot modify production code/schema, so this ADR specifies the target and implementation gate (`MIG-002`).

## Problem

How can the platform converge fresh installations and existing upgraded installations onto one ordered, checksummed, auditable migration chain while preserving historical upgrade behavior, removing the compile-time embedded DDL and duplicate upgrade path safely, and avoiding a risky big-bang schema change?

## Requirements / constraints

- **One chain, one runner:** ordered, versioned, checksummed migrations executed by a single migrator; fresh install and upgrade paths converge to identical schema.
- **Preserve existing upgrade history:** do not discard or rewrite what existing installations already applied; baseline/bridge them into the chain after verifying legacy schema state.
- **Remove embedded DDL and duplicate path after bridge:** eliminate `include_str!` of the 2,769-line schema from `crates/migrators/src/lib.rs`, framework-level duplicate migration orchestration and the long readiness probe list once the bridge/compatibility window completes. `docs/specs/02-database-schema.sql` remains a legacy artifact until removal/archive is safe (tests also include it; see `docs/archive/README.md`).
- **Transactional and concurrency-safe:** run migrations under an advisory lock; schema changes that PostgreSQL supports transactionally run in a transaction; checksum mismatch or out-of-order state fails loudly.
- **No production schema changes in this research goal:** implementation is a later task (`MIG-002`) with tests/rehearsals.
- **Safety:** backups/PITR before destructive steps; rehearsal on disposable PostgreSQL with fixtures of both fresh and pre-existing installs; zero-downtime constraints for large data backfills handled separately from DDL.
- **Code/readiness coupling:** new migrations must not require editing a hand-maintained readiness list; readiness reflects migration version compatibility.

## Alternatives

1. **Status quo: embedded DDL include + upgrade constants + framework migrations + readiness probes.** Zero migration work, but drift/fragility and compile-time coupling persist; every schema change edits multiple places.
2. **Single ordered checksummed macro/migration chain (selected).** Immutable ordered migrations, a `schema_migrations` ledger with checksums, an advisory lock and a baseline bridge for existing installs; fresh and upgraded databases both end at the same chain head.
3. **Fresh-install-only dump + ignore existing installs.** Simplest for new deployments, but existing customers would be stranded or require manual dump/restore; violates preservation and upgrade history.
4. **Keep framework migrations only and delete embedded DDL immediately.** Existing installations baselined against the old DDL/upgrade constants would skip or rerun steps incorrectly; needs a bridge first.
5. **External migration tool/service (Flyway/Liquibase/etc).** Adds a tool/runtime dependency and operational step; useful ecosystems exist but not necessary for one Rust/PG deployment and would add hidden ops.
6. **Squash to a new baseline without transition.** Clean history but upgrades from prior versions need an undocumented manual path; not acceptable for existing deployments.

## Research evidence

- PostgreSQL transactional DDL and `CREATE INDEX CONCURRENTLY` exceptions (transactions and locking caveats): https://www.postgresql.org/docs/18/sql-createtable.html, https://www.postgresql.org/docs/18/sql-createindex.html, https://www.postgresql.org/docs/18/explicit-locking.html.
- PostgreSQL advisory locks for migration serialization: https://www.postgresql.org/docs/18/explicit-locking.html#ADVISORY-LOCKS.
- Blueprint migration/spec notes: `docs/engineering/migration/database-migration.md`, `docs/engineering/specifications/failure-model.md`, `docs/engineering/ARCHITECTURE.md` §18.
- Repository evidence: `crates/migrators/src/lib.rs`; `apps/openengage/database/migrations/*.rs`; `crates/storage/src/lib.rs` (`schema_ready` probes); `CURRENT_STATE.md` §1, §6; `TECHNICAL_DEBT.md` TD-04; `RISK_REGISTER.md` R-15.
- Archived context: `docs/archive/engineering-research/cards/CARD-002-database-migrations.md`, `docs/archive/engineering-research/specs/02-schema-notes.md`, `docs/archive/engineering-research/specs/08-laravel-rust-migration.md`.

## Experimental evidence

None executed in this research goal. Migration correctness must be proven by rehearsal tests on disposable PostgreSQL 18 databases representing fresh installs and fixture legacy databases at multiple old versions, comparing resulting schemas/constraints/indexes and running the full test suite. Backup/PITR before migration depends on `EXP-008`; no timing or downtime measurements are claimed.

## Selected approach

Adopt a **single ordered, checksummed migration chain**:

- **Migration units:** immutable files/definitions carrying `version` (strictly ordered), `description`, `checksum` (hash of canonical SQL content) and `up` SQL; optionally a documented forward-fix policy rather than relying on down migrations in production. Migrations are owned/registered in one place (for example `crates/migrators` or versioned SQL embedded as data, not a giant live schema include).
- **Ledger:** a `schema_migrations`-style table records version, description, checksum, applied_at and execution metadata. On startup/migrate command the runner acquires a PostgreSQL advisory lock, verifies applied checksums/order, rejects unknown newer/older incompatible states and applies pending migrations in order. Checksum mismatch fails loudly (drift detected), never re-runs silently.
- **Execution context:** each migration runs with a bounded administrative connection/statement/lock timeout; transactional migrations run in a transaction where supported. Large data backfills or concurrent index builds that cannot run in one transaction are explicit, idempotent, resumable steps separate from short DDL entries (or coordinated with a documented non-transactional marker), so schema version never claims completion prematurely.
- **Bridge for existing installs:** before deleting legacy paths, add a one-time baseline/bridge that detects a legacy database (existing `app.api_keys`/schema shape and prior upgrade constants), verifies the expected legacy schema/constraint/index fingerprint, records the corresponding chain versions as applied without re-executing destructive/non-idempotent DDL, then applies only pending ordered migrations. Fresh databases start from the chain's initial baseline and apply all versions. Tests assert fresh-chain schema equals bridged-legacy schema at the same head.
- **Preserving history:** import each historical upgrade (embedded initial DDL baseline, `SWEEP_CURSOR_UPGRADE`, `WAITING_SWEEP_CURSOR_UPGRADE`, `SCHEDULED_FANOUT_UPGRADE`, `AUDIENCE_LIFECYCLE_UPGRADE` and subsequent framework migrations through `2026_12_30_000002_channel_integrations`) into the ordered chain/baseline with faithful semantics. No existing installation re-runs DDL it already has; no historical behavior is silently dropped.
- **Removal after bridge:** once the bridge is released and verified across supported upgrade origins, remove the compile-time `include_str!` embedded DDL and duplicate framework migration execution path; remove/relocate the old schema artifact only after test references (`channels_tests`) are updated and archive policy permits. Replace the long readiness `to_regclass`/column list with a schema-version compatibility check/query plus optional targeted health checks, failing loudly when the database is behind or has unexpected newer versions.
- **Operational commands:** `migrate` (apply pending), `migrate --check`/status (verify checksums/version, non-mutating) for deployment preflight/readiness; application startup either runs migrations under operator policy or refuses to start when behind; never implicitly edits schema on read-only replicas.
- **Forward compatibility:** rolling deployments require expand/contract patterns (additive schema first, old/new app versions coexist, destructive cleanup after old versions drain); migration chain remains linear and single-head per database.

## Rejected approaches and why

- **Keeping two migration paths:** guarantees fresh/upgrade drift and readiness probe bloat; only a temporary bridge is acceptable.
- **Squashing/removing embedded DDL without baselining:** existing databases would be misclassified as fresh or miss upgrades; unsafe.
- **Checksums omitted/edited-in-place migrations:** cannot detect tampering or differing history across environments; immutable checksummed entries are mandatory.
- **External migration service as mandatory:** extra runtime dependency without need; the app binary can host the runner.
- **All migrations forced into one transaction including concurrent index/backfill:** PostgreSQL restricts some operations/transaction size; long locks/backfills in one transaction risk downtime. Keep them explicit and separate.
- **Relying on `IF NOT EXISTS` ad hoc SQL:** hides order/checksum/partial failures and still requires probes; not a migration contract.

## Correctness implications

Fresh installs and upgraded installs converge on the same verified schema; the bridge proves legacy fingerprint before marking history applied, preventing skipped/duplicate DDL. Checksums detect edited/applied divergence; advisory locks prevent concurrent migration races; failures roll back transactional steps and leave the version ledger truthful. Out-of-order or unsupported schema versions fail loudly at startup/readiness instead of partially working. Expand/contract keeps old/new application versions compatible during rolling deploys. Immutable migration entries make environment forensics possible.

## Performance implications

Migration startup latency grows with pending migration count; `migrate --check` is cheap and can run in readiness periodically. Short DDL should use lock timeouts to avoid queueing behind long queries; concurrent index creation and data backfills are paced/backgrounded so they do not block ingest or exhaust WAL/disk. Advisory lock wait is bounded. Removing startup `to_regclass`/column probing simplifies readiness queries. Rehearsals measure lock/backfill duration before destructive production steps; no numbers are assumed.

## Storage implications

The migration ledger is tiny. Migrations can require temporary double storage (new indexes/tables, backfills) and WAL; operators need headroom and backup/PITR before large steps. Non-transactional index builds can leave invalid indexes that must be detected/rebuilt idempotently. Removing the embedded DDL file from compile-time artifacts changes build/package size marginally; schema history remains in git/archives. Migration chain evolution is append-only; no history rewrite.

## Operational implications

Deployment runbooks specify backup, migration status check, lock timeout, rollout order (migrate expand → deploy app → backfill → contract cleanup) and rollback/forward-fix for each release. Operators can inspect pending/applied/checksum state and failed non-transactional steps. Readiness/version gating prevents serving traffic on an incompatible schema. Migration locks and long-running steps are monitored. Existing installations use the bridge once; support matrix of upgrade origins is documented and tested.

## Migration implications

This ADR is itself the migration plan for schema management and is executed in stages: (1) introduce ordered chain/ledger/runner and freeze current schema; (2) add bridge/baseline for existing installs while keeping legacy paths; (3) test fresh and upgraded fixtures, rolling deploy new/old binary compatibility and rollback; (4) remove embedded `include_str!` DDL, duplicate framework migration execution and readiness probe list after the compatibility window; (5) clean test references and archive the old schema artifact according to `docs/archive/README.md`. Preserve all existing upgrade history in the chain. This research goal changes no production code or schema.

## Risks

- **R-15:** dual paths/drift continues if embedded DDL removal is delayed; `MIG-002` early.
- **R-10:** migration/bridge misclassification of existing installs; fixture tests across upgrade origins and schema diff verification.
- **R-24:** synthetic single-host restore/PITR baseline measured (EXP-008, 2026-12-31, provisional); restore before destructive migration and production drill remain required.
- **R-18:** large migration task scope; stage into small independently verifiable steps.
- **Operational risk:** long locks/backfills or partial non-transactional steps; lock timeouts, resumable explicit steps and monitoring.
- **Rolling deploy risk:** new code expects schema not yet applied; version gating and expand/contract discipline.

## Reversal strategy

During the compatibility window both legacy migration paths and the new chain remain available; the bridge is additive, and the application can roll back to the previous binary/schema if migrations are expand-only. Immutable applied migrations are not edited/rolled back in place: defects are fixed forward with a new migration unless an emergency backup/PITR restore is justified. Removing embedded DDL/old paths occurs only after verified bridge/rollback rehearsal, so before that removal the legacy path is the fallback. Once removed, git history/archived DDL preserves reference, and restore drills bound destructive-step risk.

## Remaining uncertainty / open questions

- Exact chain mechanism (Rust migration constants/files vs SQL directory) and canonical checksum format.
- Which legacy origins (oldest supported upgrade version) must be bridged/tested.
- Whether down migrations are required for local development only or forward-only everywhere.
- Zero-downtime expectations for large backfills/indexes and migration pause/resume controls.
- Ownership/timing for deleting `docs/specs/02-database-schema.sql` and updating remaining test includes.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §17, §18
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-017
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-10, R-15, R-18, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-13, OQ-14
- Related ADRs: [ADR-016](ADR-016-repository-architecture.md), [ADR-022](ADR-022-migration-strategy.md)
- Specifications/migration docs: `docs/engineering/migration/database-migration.md`, `migration/migration-strategy.md`, `migration/rollback-strategy.md`, `specifications/failure-model.md`
- Repository evidence: `crates/migrators/src/lib.rs`, `apps/openengage/database/migrations/*.rs`, `crates/storage/src/lib.rs`; `docs/specs/02-database-schema.sql`
- Archived context: `docs/archive/engineering-research/cards/CARD-002-database-migrations.md`, `docs/archive/engineering-research/specs/02-schema-notes.md`
