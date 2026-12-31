# EXP-008 — Backup, PITR and restore drill baseline

- **Run ID / artifact:** `benchmarks/results/EXP-008/20261231T182911Z` (all numbers below are **Measured (this goal)** unless stated)
- **Task:** EXP-008; **Gate:** ADR-018, INV-R3, risk R-24; feeds LIFE-004/OPS-001
- **Seed / runs:** base seed `20261231`, independent drills `3`
- **Disposable PostgreSQL:** container `oe-pg18-exp008`, host port `55470`

## Verdict

**PASS: backup, PITR restore, latest WAL replay, logical restore and failure-injection checks passed on disposable PostgreSQL 18**

- All required checks passed: **True** (73/73 checks passed, 0 failed)
- Achieved RPO for acknowledged commits up to the recovery target LSN: **0 acknowledged commits lost** (max across runs)
- The deliberate post-target transaction is absent from the PITR restore and present in the latest restore; consumer checkpoint/resume consistency verified.

## Measured results

Median of independent drills (min–max in parentheses). Backup/restore timings are wall-clock measurements on the disposable container filesystem; restore time (RTO) is copy + recovery configuration + WAL replay + promotion until queryable, excluding post-restore verification. Throughput is physical backup bytes divided by total restore RTO (GB/s, decimal 1e9 bytes).

| Method | Dataset size (MB) | Backup time (s) | Backup size (MB) | Restore time RTO (s) | Recovery point RPO | Verification | Gaps |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| Physical base backup + WAL archive PITR (LSN target) | 156.7 | 4.094 | 185.3 | 2.355 | 0 acknowledged commits lost to target LSN; bad txn excluded | table logical digests, audit chain, block/manifest checksums, consumer resume | single-host local archive, synthetic drill tables, no offsite/encryption |
| Physical base backup + WAL archive latest replay | 156.7 | 4.094 | 185.3 | 1.512 | archive end (bad txn included) | same verification + bad marker present/canary deleted | same gaps |
| Logical pg_dump -Fc / pg_restore (variant a) | 156.7 | 1.372 | 15.6 | 3.269 | snapshot at T_good (no PITR) | same logical digests as PITR target | not PITR; no WAL replay |

Per-run values and raw metrics: `raw/measurements.json` and `summary.json`. Physical PITR restore throughput median: **0.0787 GB/s** (range 0.0717–0.1070).

## Per-run results

| Run | Seed | Backup s | Backup MB | PITR RTO s | PITR GB/s | Latest RTO s | Logical restore s | RPO lost (acked) | WAL segments / MB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 20261231 | 4.094 | 185.3 | 1.732 | 0.1070 | 1.322 | 3.804 | 0 | 17 / 285.2 |
| 2 | 20261231 | 3.802 | 185.3 | 2.355 | 0.0787 | 3.580 | 3.109 | 0 | 17 / 285.2 |
| 3 | 20261231 | 4.338 | 185.3 | 2.585 | 0.0717 | 1.512 | 3.269 | 0 | 17 / 285.2 |

Raw metric summary (median / min / max; keys in `raw/measurements.json`):

| Metric | Median | Min | Max |
| --- | ---: | ---: | ---: |
| `dataset_size_bytes_base` | 152278719 | 152278719 | 152278719 |
| `dataset_size_bytes_good` | 156686015 | 156686015 | 156686015 |
| `physical_backup_time_s` | 4.0936 | 3.8021 | 4.3379 |
| `physical_backup_size_bytes` | 185334785 | 185334785 | 185334785 |
| `pg_verifybackup_time_s` | 0.1543 | 0.1329 | 0.1551 |
| `pitr_copy_time_s` | 0.0529 | 0.0489 | 0.0737 |
| `pitr_recovery_time_s` | 2.2536 | 1.6286 | 2.4052 |
| `pitr_restore_rto_s` | 2.3546 | 1.7317 | 2.5853 |
| `pitr_restore_throughput_gb_s` | 0.0787 | 0.0717 | 0.1070 |
| `pitr_verify_time_s` | 1.8666 | 1.3843 | 2.5047 |
| `latest_copy_time_s` | 0.0502 | 0.0484 | 0.0592 |
| `latest_recovery_time_s` | 1.4080 | 1.2248 | 3.4594 |
| `latest_restore_rto_s` | 1.5118 | 1.3219 | 3.5797 |
| `latest_verify_time_s` | 1.3479 | 1.3385 | 1.3673 |
| `logical_backup_time_s` | 1.3716 | 1.2246 | 1.4648 |
| `logical_backup_size_bytes` | 15566163 | 15566112 | 15566221 |
| `logical_restore_time_s` | 3.2687 | 3.1094 | 3.8043 |
| `logical_verify_time_s` | 1.1293 | 1.0504 | 1.1579 |
| `wal_archive_segment_count` | 17 | 17 | 17 |
| `wal_archive_bytes` | 285212672 | 285212672 | 285212672 |
| `achieved_rpo_acked_commits_lost` | 0 | 0 | 0 |

## Verification

Method: (1) `pg_verifybackup` verifies the base backup manifest checksums before restore; (2) after each restore, ordered logical digests (`SHA-256` of `md5(row::text)` concatenated in primary-key order) compare every seeded table against the expected primary snapshot; (3) `app.audit_log` hash chain recomputed and link/genesis checked; (4) `drill.event_blocks` payload SHA-256 checksums, `drill.manifests` manifest hash/state invariants, and committed-manifest block visibility checked; (5) `drill.consumer_checkpoints` equals applied count/max sequence with no skips/ahead rows, followed by a resume simulation on the PITR restore; (6) canary/bad marker presence proves PITR excludes the post-target transaction while latest restore includes it.

Required checks (all runs):

| Run | Check | Passed | Detail |
| ---: | --- | --- | --- |
| 1 | migrations_applied_0001_0017 | True | applied 17 migrations (0001_initial_schema.sql..0017_durable_runtime_primitives.sql) |
| 1 | primary_settings_configured | True | wal_level=replica archive_mode=on fsync=on synchronous_commit=on wal_segment_size=16777216 archive_command=test ! -f /var/lib/postgresql/exp008/archive/%f && mkdir -p /var/lib/postgresql/exp008/archive && cp %p /var/lib/postgresql/exp008/archive/%f |
| 1 | dataset_base_verification | True | base snapshot invariants verified (100001 events, 500 audit entries, 28 blocks, 13 manifests, checkpoint 5000, canary present) |
| 1 | physical_backup_completed | True | pg_basebackup X stream fast SHA256 manifest; size=185334785 bytes; backup start LSN=0/D000028 file=00000001000000000000000D timeline=1 |
| 1 | pg_verifybackup_manifest_sha256 | True | exit=0 output=backup successfully verified |
| 1 | good_increments_primary_verification | True | post-WAL snapshot invariants verified (102801 events, 520 audit entries, 30 blocks, 15 manifests, checkpoint 6000, good marker present, canary present) |
| 1 | logical_dump_created | True | pg_dump -Fc --no-owner size=15566112 bytes at good snapshot |
| 1 | bad_transaction_primary_verification | True | bad transaction committed after target: bad_post_target marker present, canary deleted, other invariants verified |
| 1 | wal_switches_archived | True | archived segments: 00000001000000000000000E, 000000010000000000000010, 000000010000000000000011 |
| 1 | restore_target_validated_before_restore | True | validated LSN 0/102E4BF8 within backup start 0/D000028 and available WAL 0/11082C40 |
| 1 | wal_archive_complete_to_target | True | no gaps |
| 1 | wal_archive_complete_to_latest | True | no gaps |
| 1 | pitr_restore_promoted_queryable | True | pg_ctl exit=0 queryable_promoted=True rto_s=1.732 |
| 1 | pitr_restore_matches_good_target | True | all digests, audit chain, block/manifest checks, consumer state and markers match good snapshot |
| 1 | pitr_target_excludes_bad_txn | True | markers='good_ack_commit,post_backup_wal_boundary' canary=1 (bad_post_target absent, good_ack_commit present, canary event present) |
| 1 | pitr_consumer_checkpoint_resume | True | restored checkpoint=6020 applied=6020 max=6020 distinct=6020 ahead=0 missing=0 new_rows=20; primary checkpoint unchanged=6000 |
| 1 | latest_restore_promoted_queryable | True | pg_ctl exit=0 queryable_promoted=True rto_s=1.322 |
| 1 | latest_restore_matches_bad_state | True | all digests, audit chain, block/manifest checks, consumer state and markers match post-bad-transaction snapshot |
| 1 | latest_restore_includes_bad_txn | True | markers='bad_post_target,good_ack_commit,post_backup_wal_boundary' canary=0 (bad_post_target present, good_ack_commit present, canary deleted) |
| 1 | logical_restore_completed | True | pg_restore exit=0 into fresh database exp008_logical_restore restore_time_s=3.8043 |
| 1 | logical_restore_matches_good_target | True | all digests, audit chain, block/manifest checks, consumer state and markers match good snapshot |
| 1 | failure_injection_restore_target_validation_rejected | True | rejected 8/8 invalid restore targets (malformed/before-backup/beyond-WAL LSN, malformed/before-backup/beyond-WAL/naive timestamp, unsupported kind) |
| 1 | failure_injection_archive_gap_preflight_detected | True | removed segment 000000010000000000000010 from archive copy; preflight missing/empty segments=000000010000000000000010 |
| 1 | failure_injection_missing_wal_restore_failed | True | pg_ctl start exit=0 effective_failure_code=1 queryable_promoted=False log=cp: cannot stat '/var/lib/postgresql/exp008/archive-gap/000000010000000000000010': No such file or directory / cp: cannot stat '/var/lib/postgresql/exp008/archive-gap/000000010000000000000010': No such file or directory / 2026-12-31 18:29:44.462 UTC [402] FATAL: recovery ended before configured r... |
| 1 | unit_tests_passed | True | python3 unittest discover exit=0; see raw/unit-tests.log |
| 2 | migrations_applied_0001_0017 | True | applied 17 migrations (0001_initial_schema.sql..0017_durable_runtime_primitives.sql) |
| 2 | primary_settings_configured | True | wal_level=replica archive_mode=on fsync=on synchronous_commit=on wal_segment_size=16777216 archive_command=test ! -f /var/lib/postgresql/exp008/archive/%f && mkdir -p /var/lib/postgresql/exp008/archive && cp %p /var/lib/postgresql/exp008/archive/%f |
| 2 | dataset_base_verification | True | base snapshot invariants verified (100001 events, 500 audit entries, 28 blocks, 13 manifests, checkpoint 5000, canary present) |
| 2 | physical_backup_completed | True | pg_basebackup X stream fast SHA256 manifest; size=185334785 bytes; backup start LSN=0/D000028 file=00000001000000000000000D timeline=1 |
| 2 | pg_verifybackup_manifest_sha256 | True | exit=0 output=backup successfully verified |
| 2 | good_increments_primary_verification | True | post-WAL snapshot invariants verified (102801 events, 520 audit entries, 30 blocks, 15 manifests, checkpoint 6000, good marker present, canary present) |
| 2 | logical_dump_created | True | pg_dump -Fc --no-owner size=15566163 bytes at good snapshot |
| 2 | bad_transaction_primary_verification | True | bad transaction committed after target: bad_post_target marker present, canary deleted, other invariants verified |
| 2 | wal_switches_archived | True | archived segments: 00000001000000000000000E, 000000010000000000000010, 000000010000000000000011 |
| 2 | restore_target_validated_before_restore | True | validated LSN 0/102E4BF8 within backup start 0/D000028 and available WAL 0/11082C08 |
| 2 | wal_archive_complete_to_target | True | no gaps |
| 2 | wal_archive_complete_to_latest | True | no gaps |
| 2 | pitr_restore_promoted_queryable | True | pg_ctl exit=0 queryable_promoted=True rto_s=2.355 |
| 2 | pitr_restore_matches_good_target | True | all digests, audit chain, block/manifest checks, consumer state and markers match good snapshot |
| 2 | pitr_target_excludes_bad_txn | True | markers='good_ack_commit,post_backup_wal_boundary' canary=1 (bad_post_target absent, good_ack_commit present, canary event present) |
| 2 | pitr_consumer_checkpoint_resume | True | restored checkpoint=6020 applied=6020 max=6020 distinct=6020 ahead=0 missing=0 new_rows=20; primary checkpoint unchanged=6000 |
| 2 | latest_restore_promoted_queryable | True | pg_ctl exit=0 queryable_promoted=True rto_s=3.580 |
| 2 | latest_restore_matches_bad_state | True | all digests, audit chain, block/manifest checks, consumer state and markers match post-bad-transaction snapshot |
| 2 | latest_restore_includes_bad_txn | True | markers='bad_post_target,good_ack_commit,post_backup_wal_boundary' canary=0 (bad_post_target present, good_ack_commit present, canary deleted) |
| 2 | logical_restore_completed | True | pg_restore exit=0 into fresh database exp008_logical_restore restore_time_s=3.1094 |
| 2 | logical_restore_matches_good_target | True | all digests, audit chain, block/manifest checks, consumer state and markers match good snapshot |
| 2 | failure_injection_restore_target_validation_rejected | True | rejected 8/8 invalid restore targets (malformed/before-backup/beyond-WAL LSN, malformed/before-backup/beyond-WAL/naive timestamp, unsupported kind) |
| 2 | failure_injection_archive_gap_preflight_detected | True | removed segment 000000010000000000000010 from archive copy; preflight missing/empty segments=000000010000000000000010 |
| 2 | failure_injection_missing_wal_restore_failed | True | pg_ctl start exit=1 effective_failure_code=1 queryable_promoted=False log=cp: cannot stat '/var/lib/postgresql/exp008/archive-gap/000000010000000000000010': No such file or directory / cp: cannot stat '/var/lib/postgresql/exp008/archive-gap/000000010000000000000010': No such file or directory / 2026-12-31 18:30:21.851 UTC [406] FATAL: recovery ended before configured r... |
| 3 | migrations_applied_0001_0017 | True | applied 17 migrations (0001_initial_schema.sql..0017_durable_runtime_primitives.sql) |
| 3 | primary_settings_configured | True | wal_level=replica archive_mode=on fsync=on synchronous_commit=on wal_segment_size=16777216 archive_command=test ! -f /var/lib/postgresql/exp008/archive/%f && mkdir -p /var/lib/postgresql/exp008/archive && cp %p /var/lib/postgresql/exp008/archive/%f |
| 3 | dataset_base_verification | True | base snapshot invariants verified (100001 events, 500 audit entries, 28 blocks, 13 manifests, checkpoint 5000, canary present) |
| 3 | physical_backup_completed | True | pg_basebackup X stream fast SHA256 manifest; size=185334785 bytes; backup start LSN=0/D000028 file=00000001000000000000000D timeline=1 |
| 3 | pg_verifybackup_manifest_sha256 | True | exit=0 output=backup successfully verified |
| 3 | good_increments_primary_verification | True | post-WAL snapshot invariants verified (102801 events, 520 audit entries, 30 blocks, 15 manifests, checkpoint 6000, good marker present, canary present) |
| 3 | logical_dump_created | True | pg_dump -Fc --no-owner size=15566221 bytes at good snapshot |
| 3 | bad_transaction_primary_verification | True | bad transaction committed after target: bad_post_target marker present, canary deleted, other invariants verified |
| 3 | wal_switches_archived | True | archived segments: 00000001000000000000000E, 000000010000000000000010, 000000010000000000000011 |
| 3 | restore_target_validated_before_restore | True | validated LSN 0/102E4BF8 within backup start 0/D000028 and available WAL 0/11082C08 |
| 3 | wal_archive_complete_to_target | True | no gaps |
| 3 | wal_archive_complete_to_latest | True | no gaps |
| 3 | pitr_restore_promoted_queryable | True | pg_ctl exit=0 queryable_promoted=True rto_s=2.585 |
| 3 | pitr_restore_matches_good_target | True | all digests, audit chain, block/manifest checks, consumer state and markers match good snapshot |
| 3 | pitr_target_excludes_bad_txn | True | markers='good_ack_commit,post_backup_wal_boundary' canary=1 (bad_post_target absent, good_ack_commit present, canary event present) |
| 3 | pitr_consumer_checkpoint_resume | True | restored checkpoint=6020 applied=6020 max=6020 distinct=6020 ahead=0 missing=0 new_rows=20; primary checkpoint unchanged=6000 |
| 3 | latest_restore_promoted_queryable | True | pg_ctl exit=0 queryable_promoted=True rto_s=1.512 |
| 3 | latest_restore_matches_bad_state | True | all digests, audit chain, block/manifest checks, consumer state and markers match post-bad-transaction snapshot |
| 3 | latest_restore_includes_bad_txn | True | markers='bad_post_target,good_ack_commit,post_backup_wal_boundary' canary=0 (bad_post_target present, good_ack_commit present, canary deleted) |
| 3 | logical_restore_completed | True | pg_restore exit=0 into fresh database exp008_logical_restore restore_time_s=3.2687 |
| 3 | logical_restore_matches_good_target | True | all digests, audit chain, block/manifest checks, consumer state and markers match good snapshot |
| 3 | failure_injection_restore_target_validation_rejected | True | rejected 8/8 invalid restore targets (malformed/before-backup/beyond-WAL LSN, malformed/before-backup/beyond-WAL/naive timestamp, unsupported kind) |
| 3 | failure_injection_archive_gap_preflight_detected | True | removed segment 000000010000000000000010 from archive copy; preflight missing/empty segments=000000010000000000000010 |
| 3 | failure_injection_missing_wal_restore_failed | True | pg_ctl start exit=1 effective_failure_code=1 queryable_promoted=False log=cp: cannot stat '/var/lib/postgresql/exp008/archive-gap/000000010000000000000010': No such file or directory / cp: cannot stat '/var/lib/postgresql/exp008/archive-gap/000000010000000000000010': No such file or directory / 2026-12-31 18:30:57.063 UTC [400] FATAL: recovery ended before configured r... |

## Failure injection

Injected failures executed by the drill: archive gap preflight catches a removed/empty WAL segment loudly; a real restore against an archive copy with the required segment removed fails loudly instead of serving unverified data; restore-target validation rejects malformed/out-of-range LSN and timestamp targets (also unit-tested).

| Run | Failure-injection check | Passed |
| ---: | --- | --- |
| 1 | failure_injection_restore_target_validation_rejected | True |
| 1 | failure_injection_archive_gap_preflight_detected | True |
| 1 | failure_injection_missing_wal_restore_failed | True |
| 2 | failure_injection_restore_target_validation_rejected | True |
| 2 | failure_injection_archive_gap_preflight_detected | True |
| 2 | failure_injection_missing_wal_restore_failed | True |
| 3 | failure_injection_restore_target_validation_rejected | True |
| 3 | failure_injection_archive_gap_preflight_detected | True |
| 3 | failure_injection_missing_wal_restore_failed | True |

## Limitations

- Single-host local WAL archive and local backup/restore directories inside the disposable PostgreSQL 18 container; no offsite/object-store backup, encryption/key management, retention expiry or cross-region/primary-failover drill.
- Synthetic event-like data and SYNTHETIC `drill.*` tables modelling blocks/manifests/consumer state because FMT-003/STO-002 are not implemented; these are not the production manifest schema. No production PII/secrets or vault key destruction was tested (OQ-18 remains open; backup encryption/key destruction is not covered).
- `archive_command` copies WAL segments to a local directory after segment switch/completion; with `archive_timeout=0` the drill explicitly calls `pg_switch_wal()` after phases. A real primary loss can lose WAL not yet switched/archived unless operators configure `archive_timeout` or streaming replication; the measured RPO=0 applies to acknowledged commits whose WAL was archived to the target, not an unmonitored failure instant.
- RPO is demonstrated by recovering acknowledged pre-target commits unchanged and excluding the deliberate post-target transaction; the logical `pg_dump` variant is a snapshot at T_good and provides no PITR.
- Timings are from a single developer host running co-tenant containers; small sample (3 independent drills; methodology generic ≥5 runs not fully met, no p99/tail claims) and local container storage; no claim about production hardware or network RTO.
- WAL archive `cp` atomicity caveat: restoring relies on complete segment files; a partial copy is detected only by PostgreSQL or `pg_verifybackup`/checksums, not by atomic rename in this baseline.
- Unit tests cover pure helpers; the end-to-end drill includes failure injection for missing WAL and restore-target validation, but did not inject storage bit-rot, disk-full during restore, or concurrent writes during restore.

## Reproduce

```bash
cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-008/run.py --out-dir benchmarks/results/EXP-008/20261231T182911Z --runs 3 --seed 20261231 --pg-container oe-pg18-exp008 --pg-port 55470
python3 -m unittest discover -s experiments/EXP-008/tests -v
```

Environment, exact PostgreSQL settings and raw command log are in `environment.txt`, `config.json`, `raw/commands.log`, `raw/measurements.json`, `raw/checks.jsonl`.
