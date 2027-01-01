# Open-Engage backup, restore and PITR runbook

- **Task:** LIFE-004 (basis for OPS-001); **Owner:** sre
- **Gates/invariants:** ADR-018, INV-R3, INV-D2/D3, INV-R4, risk R-24
- **Harness:** `experiments/LIFE-004/run.py` + `crates/testkit` (`life004-drill` CLI)
- **Measured evidence:** `benchmarks/results/LIFE-004/20270101T102152Z/README.md` (summary/raw artifacts alongside)
- **Alert rules:** `docs/operations/restore-drill-alerts.yml` (unit test: `docs/operations/restore-drill-alert-tests.yml`)
- **CI/scheduled job:** `.github/workflows/restore-drill.yml`

This runbook covers PostgreSQL 18 (the repository migration head is **24**, `0024_compaction.sql`). The restore
target includes the full durable storage state: row log (`events.*`), Parquet event blocks
(`events.event_blocks`), block manifests (`events.block_manifest`), outbox (`ops.outbox`), send ledger
(`delivery.send_ledger`), stream events/checkpoints (`ops.stream_events`, `ops.checkpoints`), compaction
state, projections and PII/erasure bookkeeping (`identity.profiles`, `identity.pii_vault`,
`identity.key_destruction_ledger`). LIFE-004 adds no production schema change.

## Backup policy and deployment forms

The drill measures one deployment form (a single disposable `postgres:18` container with local backup and
WAL archive). Production forms are **modelled**, not measured; values are separated below.

Recommended policy baseline (operator-configurable; not a benchmark promise):

1. **Primary path — physical base backup + continuous WAL archiving (PITR):**
   - `wal_level=replica`, `archive_mode=on`, `fsync=on`, `synchronous_commit=on`.
   - Periodic base backup with checksum manifest: `pg_basebackup -X stream -c fast --manifest-checksums=SHA256`,
     then `pg_verifybackup <backup-dir>` before relying on it.
   - Continuous WAL archive to durable off-host storage; configure `archive_timeout` (for example 60 s)
     or streaming replication so an unswitched segment cannot stretch RPO indefinitely. Monitor
     `pg_stat_archiver` failures/age and backup age via the operator's backup tooling/exporter.
   - Keep base backups and WAL needed for the retention window; prune only after a newer verified backup.
2. **Fallback — logical dump:** `pg_dump -Fc --no-owner` on a schedule when PITR/WAL archiving is unavailable.
   Logical backups are snapshots, not PITR: RPO equals the dump interval plus dump duration.
3. **Keys are separate from the database backup:** retain `APP_KEY`, `OPENENGAGE_MASTER_KEY` and
   `PII_HASH_KEY` in a secret manager and back them up independently. A restored database cannot decrypt data
   without the original keys. Never store keys in the backup directory or commit them.
4. **Verify by restoring:** run the full drill (or an equivalent restore into an isolated instance) at least
   nightly; never rely on a backup that has not been restored and verified.

### Deployment forms: measured vs modelled

| Deployment form | Backup path | RPO | RTO | Evidence status |
| --- | --- | --- | --- | --- |
| Single disposable PostgreSQL 18 container (local backup dir + local WAL archive; harness fixture) | Physical base backup + WAL PITR; logical `pg_dump` fallback | **Measured property:** 0 acknowledged commits lost for recovered target points exercised (PITR to T_good excludes the post-target bad txn; latest-WAL includes it); missing WAL fails loudly. Logical snapshot RPO is the dump interval (fixture dump at T_good) | **Measured (fixture):** PITR to queryable promotion **1.381 s**; latest-WAL **1.263 s**; logical restore **2.102 s** (see table below) | **Measured (this goal), single run, tiny fixture** |
| Operator-managed single-node PostgreSQL 18 (`compose.external.yml` / existing DB) | Physical base backup + WAL archive (primary) or logical dump (fallback) | Physical: **modelled** 0 acknowledged commits lost back to any archived LSN; loss window bounded by WAL archive shipping latency/`archive_timeout`. Logical: **modelled** commits after last successful dump lost (dump interval + duration) | **Modelled:** detection + host/instance provisioning + base restore/copy + WAL replay or `pg_restore` + verification + network/TLS cutover; data-volume scaling not extrapolated from fixture | **Modelled (not measured)** |
| Operator-managed HA PostgreSQL (streaming replica/failover + offsite archive) | Failover for availability plus the same physical backup/WAL restore path for recovery drills | **Modelled:** availability failover depends on replication configuration; disaster recovery RPO remains bounded by WAL archive/replication durability. No RPO=0 disaster claim beyond operator-configured replica/backup | **Modelled:** failover RTO differs from restore RTO; PITR restore still requires restore + verification + cutover | **Modelled (not measured); no HA/failover drill in LIFE-004** |
| Managed PostgreSQL service (if used by an operator) | Provider automated backup/PITR or logical dump | **Modelled:** provider recovery point/SLA must be verified by an operator restore drill; logical fallback RPO = dump interval | **Modelled:** provider restore time + Open-Engage verification + cutover; no provider benchmark in LIFE-004 | **Modelled (not measured)** |

### Measured fixture values (this run)

Evidence: `benchmarks/results/LIFE-004/20270101T102152Z/` — PostgreSQL 18.7 (`postgres:18` container) on an
Apple-silicon developer host, single run, 32/32 checks passed. Fixture: deterministic synthetic state with
15 seed events, post-backup accepted writes (12 events, 2 outbox rows, 1 ledger row, 1 stream event,
checkpoint generation 3→4), 10 blocks (6 ready, 2 retiring, 1 deleted, 1 building), 3 manifests (latest
epoch 3, 6 visible blocks), 20 profiles/vault rows, 1 KDL row. Visible block bytes: 42,372; total block bytes:
70,717; database size at T_good: 14,825,151 bytes (~14.8 MB).

| Path | Data size | Backup time | Backup size | Restore time (to queryable) | Post-restore verify / resume | RPO property |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Physical base backup + WAL archive PITR to T_good (`0/40098A0`) | 14.825 MB | 1.934 s | 47.892 MB (includes WAL segments copied by `-X stream`) | **1.381 s** (copy 0.040 s + config 0.044 s + recovery/promotion 1.297 s; see raw measurements) | verify 0.181 s; resume 0.529 s | 0 acknowledged commits lost to target; canary + good writes present, post-target bad txn excluded |
| Physical latest archived WAL restore | 14.825 MB | 1.934 s | 47.892 MB | **1.263 s** | verify 0.155 s; resume checked in PITR run | 0 acknowledged commits lost up to last archived WAL; bad txn present, canary deleted |
| Logical `pg_dump -Fc` / `pg_restore` fallback | 14.825 MB | 0.109 s | 0.358 MB | **2.102 s** | verify 0.176 s; resume 0.583 s | snapshot at T_good; post-dump commits lost (not PITR) |

WAL archive recorded 5 segments / 83,886,080 bytes; archive-complete checks to target and latest both
passed. Failure/fault checks: removing a required WAL segment failed the restore loudly (exit 1, not
queryable); three logical fault injections (manifest visible-set removal, `delivery.send_ledger` row deletion,
block payload byte flip) each produced a non-zero `verify` with explicit diffs/integrity failures.
A post_backup WAL-boundary guard task was inserted because the WAL insert point after `pg_basebackup` was
exactly on a segment boundary; it is included in the expected snapshot and all checks.

Limitations of these measurements: tiny fixture, single container/host, local on-disk archive, single run
(no p99/tail claims), `archive_timeout=0` with explicit `pg_switch_wal()` at phase boundaries, no real crash,
offsite object storage, encryption/KMS, retention expiry, bit-rot, disk-full, concurrent writer or failover
drill. RTO excludes detection, verification and cutover. Do not extrapolate these seconds to production volume.

## Running the restore drill

Build the helper CLI (the harness runs SQL/dumps via `docker exec` in full mode, or via a `postgres:18`
client container in logical mode; the Rust CLI runs on the host):

```sh
cargo build --locked -p open-engage-testkit --bin life004-drill
```

### Full drill (scheduled; physical PITR + logical + faults)

Uses a labeled disposable `postgres:18` container (`--label open-engage.benchmark=disposable-pg18`); the
harness refuses to touch an unlabeled container and removes its own container in `finally`:

```sh
python3 experiments/LIFE-004/run.py \
  --mode full \
  --binary target/debug/life004-drill \
  --pg-container oe-pg18-life004 \
  --pg-port 55520 \
  --out-dir benchmarks/results/LIFE-004/$(date -u +%Y%m%dT%H%M%SZ)
```

Steps executed: seed → base snapshot (migration head 24, schema ready) → `pg_basebackup`
(`-X stream -c fast --manifest-checksums=SHA256`) → `pg_verifybackup` → good accepted writes →
T_good snapshot → logical dump → deliberate post-target bad transaction (canary deleted, bad markers added)
→ physical PITR restore to target LSN (verify + invariants + reader + probes + resume) → latest-WAL restore
(must include bad txn) → missing-WAL archive-gap failure injection → logical restore into fresh DBs
(verify + resume + three fault injections) → artifacts and metrics.

### CI-able logical subset (PR/push)

Needs an existing PostgreSQL 18 admin URL where scratch databases may be created (the workflow service
provides one). It validates seed → snapshot → `pg_dump` → logical restore → verify → STO-004 reader →
consumer/compaction resume → fault detection, and **does not exercise physical base backup/WAL/PITR**:

```sh
OPENENGAGE_TEST_DATABASE_URL='postgres://openengage:oe_test_pass@localhost:5433/postgres' \
python3 experiments/LIFE-004/run.py \
  --mode logical \
  --binary target/debug/life004-drill \
  --logical-client docker \
  --out-dir benchmarks/results/LIFE-004/ci-logical-$(date -u +%Y%m%dT%H%M%SZ)
```

Harness unit tests: `python3 -m unittest discover -s experiments/LIFE-004/tests -v`.

Artifacts per run: `summary.json`, `summary.md`/`README.md`, `config.json`, `environment.txt`,
`drill_metrics.prom`, `SHA256SUMS`, and `raw/` (seed report, base/good/bad snapshots, verify/resume/fault
reports, `checks.jsonl`, `commands.log`, `measurements.json`, `unit-tests.log`). All verification failures
exit non-zero and are recorded as failed checks; the drill never reports a pass on a mismatch.

`.github/workflows/restore-drill.yml` runs the logical subset on pull requests/pushes and the full drill on
the nightly schedule and `workflow_dispatch`, uploading the artifact directory. (The workflow definition is
provided as the CI/scheduled job target; it was not executed on GitHub Actions locally.)

## Restore procedure (production operation)

Always restore into an isolated new instance/directory and verify there before directing traffic to it.
Never overwrite the only copy of the primary data directory or WAL archive. Use placeholders below:

```sh
export PGHOST=... PGPORT=5432 PGUSER=... PGPASSWORD=...   # or a .pgpass / sslmode=require URL
export TARGET_DB=... SOURCE_DB=...
export BACKUP=/path/to/verified/base-backup
export WAL_ARCHIVE=/path/to/wal-archive
export NEW_PGDATA=/new/restore/pgdata
export RESTORED_URL='postgres://...@new-host:5432/postgres?sslmode=require'
export EXPECTED_SNAPSHOT=/secure/expected-snapshot.json
```

### 0. Capture expected state before the failure/backup

Before a planned cutover or after seeding a restore test, capture the expected snapshot (counts, ordered
table digests, block bytes/checksums, manifests, reader and consumer invariants):

```sh
life004-drill snapshot --url "$DATABASE_URL" --out "$EXPECTED_SNAPSHOT"
```

`snapshot` exits non-zero if integrity is not clear. Keep this snapshot with the backup metadata; for
production-scale recovery, compare against the last verified snapshot at or before the recovery target
(and account for legitimate post-backup accepted writes when targeting a later LSN/time).

### 1. Preflight: verify the backup and WAL completeness

```sh
pg_verifybackup "$BACKUP"          # must print "backup successfully verified"
# Read START WAL LOCATION from "$BACKUP/backup_label"; validate the target LSN/timestamp is
# >= backup start and <= last available archived WAL, and that every required segment exists and is non-empty:
# required segments = expected_wal_segments(start_lsn, target_lsn, 16MiB, timeline)
```

The harness rejects malformed/out-of-range LSN/timestamp targets and missing/empty archive segments before
restore. In production, check `pg_stat_archiver` failures and list `$WAL_ARCHIVE` for every required segment.

### 2. Physical PITR restore (primary path)

1. Stop writers/workers and pause external delivery during cutover so duplicate effects cannot escape.
2. Copy the verified backup into `$NEW_PGDATA` (PostgreSQL OS user, mode `0700`):
   ```sh
   install -d -o postgres -g postgres -m 0700 "$NEW_PGDATA"
   cp -a "$BACKUP"/. "$NEW_PGDATA"/
   ```
3. Configure recovery and promote on target completion:
   ```sh
   touch "$NEW_PGDATA/recovery.signal"
   cat >> "$NEW_PGDATA/postgresql.auto.conf" <<EOF
   restore_command = 'cp $WAL_ARCHIVE/%f %p'
   recovery_target_action = 'promote'
   recovery_target_timeline = 'latest'
   recovery_target_lsn = '0/40098A0'
   recovery_target_inclusive = 'off'
   EOF
   # Or recovery_target_time = 'YYYY-MM-DD HH:MM:SS+00' with inclusive on/off as appropriate.
   # For a target LSN strictly after the last wanted commit, inclusive='off' excludes later commits.
   ```
   Remove any stale `standby.signal`; keep `restore_command` pointed at the real archive (or object-store
   fetch command). If WAL archiving will run from the promoted node, configure `archive_mode`/`archive_command`
   to the durable archive and avoid overwriting existing segments (`restore_command`/archive_command must be
   idempotent).
4. Start and wait for promotion:
   ```sh
   pg_ctl -D "$NEW_PGDATA" -l /var/log/open-engage-recovery.log -w -t 300 start
   psql -h NEWHOST -p 5432 -U ... -d postgres -c 'SELECT NOT pg_is_in_recovery();'  # expect t
   ```
   If startup fails or the log says `recovery ended before configured recovery target was reached` / missing
   WAL, **stop** — do not serve unverified data. Fix archive/target and retry (the harness confirms missing
   WAL fails loudly with non-zero exit and is not queryable).
5. Verify the restored state (next section) before cutover.

### 3. Logical fallback restore

Only when PITR/WAL archiving is unavailable or the logical dump is the chosen recovery point:

```sh
createdb -h NEWHOST -p 5432 -U ... "$TARGET_DB"
pg_restore --no-owner --exit-on-error -h NEWHOST -p 5432 -U ... -d "$TARGET_DB" /path/to/dump.file
```

`pg_restore` must exit 0; restore into a fresh database, never over an existing schema. Then run migrations
check and the verification/resume steps. The logical dump is a snapshot at dump time: commits after the
dump are lost (documented fallback RPO = dump interval + duration).

### 4. Post-restore verification (mandatory; fail closed)

Schema/migration version must match the expected migration head (24 for this repository; restored schema
must not be newer than the binary, and must be `Ready`):

```sh
# Application/migration runner check (same image/env against the restored DB):
# e.g. docker compose exec app migrate --check (prints Ready/Behind; exits non-zero on mismatch)
migrate --check
psql "$RESTORED_URL" -Atc \
  "SELECT version, name FROM app.schema_migrations ORDER BY version DESC LIMIT 1;"  # expect version 24
```

Then compare the restored database with the expected snapshot (schema, 16 table row counts + ordered
SHA-256 digests, block bytes/SHA-256/checksums/row counts, manifest visible set/epochs/dangling/cutoff
invariants, STO-004 `HybridEventReader` rows and trace, outbox/ledger/checkpoint/identity/audit invariants):

```sh
life004-drill verify --url "$RESTORED_URL" --expected "$EXPECTED_SNAPSHOT" \
  --out /secure/reports/restore-verify.json
```

`verify` must exit 0 with `passed: true`, `diff_count: 0`, `integrity_all_clear: true`. Any non-zero exit,
diff, or integrity failure aborts cutover (INV-R4). For production snapshots at a target later than the
expected snapshot, account for the accepted post-snapshot commits or capture the expected snapshot at the
recovery point; do not ignore diffs.

Check the STO-004 reader and block/manifest readability on the restored DB (also covered by `verify`/`resume`):

```sh
life004-drill snapshot --url "$RESTORED_URL" --out /secure/reports/restored-snapshot.json
# Reader trace must be ok, log_only=false for visible sealed blocks, unique_matches=true, no dups,
# manifest visible blocks consistent and block checksums valid.
```

Consumer and compaction resume check (run on the restored/staging instance before directing traffic;
`resume` performs outbox/ledger/checkpoint/compaction writes on that restored instance):

```sh
life004-drill resume --url "$RESTORED_URL" --expected "$EXPECTED_SNAPSHOT" \
  --out /secure/reports/restore-resume.json
```

Pass criteria: all `checks` true — outbox dedupe replay/drain, send ledger idempotency (no duplicate
external side effects beyond documented bounds), checkpoint duplicate append/commit, `Compactor`/`Sealer`
seals a new block and advances the manifest epoch (epoch 3→4 in the fixture), STO-004 reader results remain
unchanged before/after resume, and post-resume snapshot integrity remains clear. In production, keep ingress
and delivery workers stopped until these checks pass; if a provider lacks idempotency for a retried send,
reconcile `delivery.send_ledger` before releasing that sender. Compaction jobs may be resumed after
verification (they are idempotent by manifest epoch/job state); observe manifest epochs and block checksums.

### 5. Cutover and rollback

- Direct application traffic to the verified restored instance only after schema/migration check,
  `verify`, reader check and `resume` pass; point workers at it with the same keys (`APP_KEY`,
  `OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`).
- **Rollback:** if verification or cutover fails, keep traffic on the original instance (or restore the
  pre-change base backup/PITR target into a fresh instance). Migrations are forward-only; do not run
  destructive down-migrations. Restore the pre-upgrade backup while keeping the original keys.
- Preserve logs (`recovery.log`, `verify`/`resume` reports) and the failed artifact; never suppress a failed
  restore check.

## Erasure and key-destruction caveat (OQ-18)

Database backups are point-in-time copies of the database, including `identity.pii_vault`,
`identity.profiles` and `identity.key_destruction_ledger` (KDL). Encryption keys / KEK are **not** stored in
the database backup and are backed up separately (or re-provisioned under the operator's key policy). After
restoring to a point in time:

- Key destructions recorded after the recovery point are not in the restored KDL: replay/apply the KDL
  tombstones or erasure events up to the present **before serving traffic**, and never restore a destroyed
  key just because a backup contains older vault ciphertext.
- Keys destroyed before the recovery point must remain destroyed; a restored database containing rows
  encrypted with those keys must be treated as erased/unavailable for those subjects.
- Backups have no per-subject selective erase; retention expiry/purge of backups and the full OQ-18
  key-destruction policy are **open** and owned by operator policy (documented caveat, not implemented by
  the synthetic LIFE-004 fixture). Do not claim erased data is physically purged from backups until the
  backup-retention/KMS policy says so.
- Fixtures use synthetic data only; no real secrets/PII are in drill artifacts.

## Alerts and observability

`experiments/LIFE-004/run.py` writes `drill_metrics.prom` in Prometheus text format with labels
`drill="life004"`, `mode` (`full`/`logical`), `deployment` (`single-node-disposable-pg18-local-archive` or
`existing-pg18-logical-only`):

- `openengage_restore_drill_duration_seconds` (gauge) — wall-clock drill duration.
- `openengage_restore_drill_success` (gauge) — 1 if all required checks passed, else 0.
- `openengage_restore_drill_last_success_timestamp_seconds` (gauge) — Unix time of last success (0 if none).

Wire the drill artifact's `drill_metrics.prom` into the metrics pipeline (push/Prometheus textfile/exporter),
and load `docs/operations/restore-drill-alerts.yml`:

| Alert | Threshold | Severity / owner | Meaning |
| --- | --- | --- | --- |
| `OpenEngageRestoreDrillMissing` | `absent_over_time(openengage_restore_drill_duration_seconds{drill="life004"}[26h])` for 5m | critical / sre | Scheduled drill did not run or metrics are missing |
| `OpenEngageRestoreDrillFailed` | `openengage_restore_drill_success{drill="life004"} == 0` for 1m | critical / sre | Latest drill failed; inspect failed checks/raw logs |
| `OpenEngageRestoreDrillStaleSuccess` | `time() - openengage_restore_drill_last_success_timestamp_seconds{drill="life004"} > 172800` (2 days) for 15m | critical / sre | Recovery not proven recently (INV-R3, R-24) |

Each rule links to this runbook; `restore-drill-alert-tests.yml` is a `promtool test rules` fixture with
synthetic series for failed and missing cases (run with `promtool` in the observability pipeline; not run
locally in LIFE-004). **Backup age** is a deployment-specific metric from the operator's backup tooling
(e.g., `pg_stat_archiver.last_archived_time`/backup exporter series); OPS-001 should add a critical
backup-age alert on that tool's metric (threshold: expected backup interval plus grace) and a dashboard
panel alongside the restore-drill metrics. This harness does not emit a backup-age series.

## Limits and open items

- Measures only a small synthetic fixture on one disposable container/single host; production RTO/RPO remain
  modelled until an operator scale restore drill is run with the chosen deployment's backup tooling.
- Full drill does not simulate a real crash/failover, concurrent writers during backup, offsite storage,
  encryption/KMS, retention expiry, storage bit-rot or disk-full during restore.
- Logical mode is the CI-able subset only; physical PITR requires the scheduled full drill.
- OQ-18 backup key-destruction/erasure policy remains open; keep the caveat above with OPS-001 docs.
