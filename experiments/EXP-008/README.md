# EXP-008 — Backup, PITR and restore drill baseline

Python stdlib harness (no production Rust/workspace, schema or migration changes) that runs a
reproducible backup, point-in-time recovery (PITR) and restore drill on disposable PostgreSQL
18 and publishes raw artifacts for `EXP-008` (`docs/engineering/benchmarks/experimental-results.md`
§9, ADR-018, INV-R3, risk R-24).

Each independent drill provisions a fresh `postgres:18` container, applies the real
repository migrations `0001..0017`, seeds a deterministic synthetic dataset, then executes:

1. **Physical base backup** — `pg_basebackup` (X stream, fast checkpoint, SHA-256 manifest)
   into a separate backup directory and `pg_verifybackup` manifest verification.
2. **WAL increments** — a post-backup boundary marker plus explicit `pg_switch_wal()`
   (local `archive_command` copy with `archive_mode=on`, `wal_level=replica`,
   `archive_timeout=0`), good acknowledged WAL increments, then a logical `pg_dump -Fc`
   snapshot at the good point.
3. **Deliberate bad post-target transaction** — deletes the canary event and its dedupe row
   and records a `bad_post_target` marker after the recovery target.
4. **PITR restore** — restore base backup and archive, configure recovery to the recorded
   good-point LSN (`recovery_target_inclusive=off`, `recovery_target_action=promote`) inside
   the same container on internal port `5440`, measure RTO (copy + configuration + WAL replay
   + promotion until queryable), and verify.
5. **Latest WAL restore** — replay the archive to its end (`5441`) and verify the bad
   transaction is included, proving PITR excludes it.
6. **Logical restore** — `pg_restore` the good snapshot into a fresh database and verify it
   matches the good snapshot (snapshot only, no PITR).
7. **Failure injection** — restore-target validation rejects malformed/out-of-range targets;
   archive-gap preflight detects a removed WAL segment; a real restore against an archive copy
   with the required segment removed must fail loudly instead of serving unverified data.

## Dataset and synthetic tables

`exp008/dataset.py` generates deterministic SQL for seed `20261231` (synthetic event-like
rows only; no PII, production data or secrets). It seeds real migrated tables
`events.events`, `events.ingest_dedupe`, `identity.profiles`, `delivery.send_ledger` and
`app.audit_log` (hash-chained), plus explicitly **SYNTHETIC `drill.*` tables** modelling planned
block/manifest/consumer state:

- `drill.event_blocks`, `drill.manifests`, `drill.manifest_blocks` (block payload checksums,
  manifest hashes/states and committed-manifest visibility);
- `drill.stream_events`, `drill.consumer_checkpoints`, `drill.consumer_applied` (consumer
  checkpoint/resume consistency);
- `drill.drill_markers` (phase/canary markers).

`drill.*` is not production manifest schema; `FMT-003`/`STO-002` are not implemented yet.
The fixture counts are recorded in `fixture-manifest.json`.

## Verification

Restored databases are compared against the expected snapshot with ordered logical digests
(SHA-256 over `md5(row::text)` in primary-key order) for every seeded table, audit-chain
recomputation, block payload checksums, manifest hash/state invariants and committed-block
visibility, consumer checkpoint/applied consistency, a resume simulation on the PITR restore,
and marker/canary presence proving the bad transaction is excluded by PITR and included by
latest replay.

## Layout

- `exp008/util.py` — LSN/WAL segment math, `backup_label` parser, archive gap detection,
  restore-target validation, failure classification, SQL literal escaping.
- `exp008/dataset.py` — deterministic synthetic base/good/bad/verification SQL and fixture
  manifest.
- `exp008/pg.py` — disposable container lifecycle (`open-engage.benchmark=disposable-pg18`
  label guard), `docker exec`/`psql`/file helpers, settings/version capture.
- `exp008/drill.py` — end-to-end drill orchestration, restore helpers, verification,
  consumer resume, failure injection and measurements.
- `exp008/report.py` — summary aggregation (median/min/max), verdict and Markdown rendering.
- `tests/test_exp008.py` — 14 pure unit tests (run without PostgreSQL).
- `run.py` — CLI; provisions/removes a fresh container per run, records raw artifacts,
  environment, config, summary, README and `SHA256SUMS`.

## Run

```bash
cd "$(git rev-parse --show-toplevel)"

# pure unit tests
python3 -m unittest discover -s experiments/EXP-008/tests -v

# full drill (default 3 runs, seed 20261231, container oe-pg18-exp008, host port 55470)
python3 experiments/EXP-008/run.py \
  --out-dir benchmarks/results/EXP-008/<run-id> --runs 3 --seed 20261231 \
  --pg-container oe-pg18-exp008 --pg-port 55470
```

`run.py` refuses to touch an existing container that lacks the
`open-engage.benchmark=disposable-pg18` label, starts a new container per run with that label
and removes it in a `finally` block. Verify the host port is free before running
(`lsof -nP -iTCP:55470 -sTCP:LISTEN`); co-tenant containers may occupy ports. Published
artifacts live under `benchmarks/results/EXP-008/<run-id>/`:

`README.md`, `config.json`, `environment.txt`, `fixture-manifest.json`, `raw/commands.log`,
`raw/checks.jsonl`, `raw/measurements.json`, `raw/unit-tests.log`, `summary.json`,
`summary.md`, `SHA256SUMS`.

## Deviations and limitations

- Default host port is `55470` because `55450` and `55460` were occupied by co-tenant
  containers during execution; verify a free port and do not touch co-tenant containers.
- `drill.*` tables are synthetic drill tables, not the production block/manifest schema;
  production schema and block bytes are not exercised until `FMT-003`/`STO-002`.
- Single disposable PostgreSQL container on one developer host: local archive/backup/restore
  directories, no offsite/object-store backup, encryption, retention expiry, storage bit-rot,
  disk-full or primary-failover drill.
- `archive_command` copies completed WAL segments after explicit switch; a real primary loss
  can lose unswitched WAL unless operators configure `archive_timeout` or streaming
  replication. RPO=0 applies to acknowledged commits whose WAL was archived to the target.
- Small sample (3 independent drills; methodology generic ≥5 runs not fully met; no p99/tail
  claims). Co-tenant containers may share host resources. Timings are not production
  hardware/network RTO.
- No vault key destruction / OQ-18 backup erasure wording is tested; restored databases must
  replay key-destruction ledger and tombstones before serving (specification requirement).
- `raw/commands.log` contains the public disposable test credentials (`openengage` /
  `oe_test_pass`, also in `bench/postgres18/disposable.sh`), not production secrets or PII.
