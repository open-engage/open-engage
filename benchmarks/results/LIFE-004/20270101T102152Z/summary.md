# LIFE-004 — Backup/restore/PITR drill

- **Run ID / artifact:** `benchmarks/results/LIFE-004/20270101T102152Z`
- **Task:** LIFE-004; **Gate:** ADR-018, INV-R3, R-24; feeds OPS-001
- **Mode:** `full` — deployment form: `single disposable postgres:18 container (single node, local backup directory + local WAL archive; rust CLI on host via published ports)`
- **Evidence label:** Measured (this run): small deterministic LIFE-004 fixture on disposable PostgreSQL 18; production RPO/RTO values are modelled separately, not extrapolated from fixture timings
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit on disposable container `oe-pg18-life004` (host port `55520`)
- **Migration head expected:** 24 (0024_compaction.sql); no production schema changes were made by this task

## Verdict

**PASS: full restore drill (physical PITR, latest-WAL, logical fallback, fault injection, STO-004 reader and consumer/compaction resume) passed on disposable PostgreSQL 18**

- All required checks passed: **True** (32/32 checks passed, 0 failed)
- Failed checks: none

## Measured results (this run)

All numbers in this section are **Measured (this run)** on the disposable/small fixture unless explicitly labelled. RTO here is wall-clock time from restore start until the restored PostgreSQL is queryable/promoted (copy + recovery config + WAL replay + promotion); it excludes detection, post-restore verification and cutover. RPO is verified by recovering acknowledged pre-target commits unchanged, excluding the deliberate post-target transaction (PITR), and by checking marker rows after latest-WAL and logical restores.

| Path | Data size (MB) | Backup time (s) | Backup size (MB) | Restore RTO (s) | RPO / recovery point | Verification | Gaps |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| Physical base backup + WAL archive PITR to T_good (LSN `0/40098A0`) | 14.825 | 1.934 | 47.892 | 1.381 | 0 acknowledged commits lost to target LSN; bad txn excluded (measured probe + snapshot equality) | schema head 24, table digests, block/manifest/reader/consumer invariants, resume, fault injection | single host, tiny fixture, local archive, explicit `pg_switch_wal` |
| Physical base backup + WAL archive latest-WAL restore | 14.825 | 1.934 | 47.892 | 1.263 | 0 acknowledged commits lost up to last archived WAL; post-target bad txn present (measured) | same verification + bad markers present/canary absent | same gaps |
| Logical `pg_dump -Fc` / `pg_restore` fallback | 14.825 | 0.109 | 0.358 | 2.102 | snapshot at T_good; commits after dump are lost (not PITR) | same digests/invariants + resume + 3 fault injections detected | not PITR; no WAL replay |

- STO-004 `HybridEventReader` on T_good: `27` unique rows, manifest epoch `3`, visible blocks `6`, duplicates deduped `5`
- Physical PITR restore throughput: `0.0347` GB/s (base backup bytes / total restore RTO)
- WAL archive: `5` segments, `83.886` MB; archive complete to target = `True`, to latest = `True`
- Failure injections: missing WAL archive segment fails restore loudly (`True`); logical fault injections (manifest visible-set removal, send_ledger row deletion, block byte flip) are each detected by `verify` (see checks)
- WAL boundary guard tasks added during run: post_backup=`True`, good=`False`, bad=`False` (deterministic guard only if insert point lands on a segment boundary)

### Raw measured metric values

| Metric | Value |
| --- | ---: |
| `base_snapshot_time_s` | 0.1459 |
| `block_count` | 10 |
| `block_store_bytes_ready` | 42372 |
| `block_store_bytes_total` | 70717 |
| `block_store_bytes_visible` | 42372 |
| `dataset_size_bytes_at_good` | 14825151 |
| `drill_duration_s` | 25.1665 |
| `good_snapshot_time_s` | 0.1495 |
| `latest_restore_config_time_s` | 0.0449 |
| `latest_restore_copy_time_s` | 0.0419 |
| `latest_restore_recovery_time_s` | 1.1765 |
| `latest_restore_rto_s` | 1.2633 |
| `latest_verify_time_s` | 0.1545 |
| `logical_backup_size_bytes` | 358008 |
| `logical_backup_time_s` | 0.1092 |
| `logical_restore_time_s` | 2.1020 |
| `logical_resume_time_s` | 0.5834 |
| `logical_verify_time_s` | 0.1758 |
| `manifest_count` | 3 |
| `pg_verifybackup_time_s` | 0.0528 |
| `physical_base_backup_size_bytes` | 47892456 |
| `physical_base_backup_time_s` | 1.9342 |
| `pitr_config_time_s` | 0.0441 |
| `pitr_copy_time_s` | 0.0400 |
| `pitr_recovery_time_s` | 1.2972 |
| `pitr_restore_rto_s` | 1.3813 |
| `pitr_restore_throughput_gb_s` | 0.0347 |
| `pitr_resume_time_s` | 0.5288 |
| `pitr_verify_time_s` | 0.1811 |
| `rpo_acked_commits_lost_latest_wal` | 0 |
| `rpo_acked_commits_lost_pitr_good` | 0 |
| `wal_archive_bytes` | 83886080 |
| `wal_archive_segment_count` | 5 |

## Modelled values (not measured in this run)

The following are **Modelled (not measured)** assumptions/definitions for production planning; they are deliberately separated from the measured fixture values above and no production-scale number is fabricated.

- **`physical_pitr_rpo`:** 0 acknowledged commits lost for recovery to any archived LSN; loss window is bounded by archive shipping latency/interval (archive_timeout should be configured in production; this drill used explicit pg_switch_wal with archive_timeout=0)
- **`physical_latest_rpo`:** 0 acknowledged commits lost between backup start and last archived WAL segment (bounded by archive shipping latency for the newest segment)
- **`logical_rpo`:** commits after the last successful pg_dump are lost; production logical fallback RPO equals the dump schedule interval plus dump duration (not measured for production scale)
- **`rto`:** measured fixture restore times cover copy/config/recovery to queryable promotion on one disposable container; production RTO adds detection, host provisioning, network/TLS cutover, verification and data-volume scaling (not extrapolated here)
- **`backup_policy_notes`:** physical base backups + continuous WAL archiving are the PITR primary path; logical pg_dump -Fc is a documented fallback when WAL archiving/PITR is unavailable, with RPO equal to dump interval

## Verification method

- **Schema version:** snapshot checks `schema_ok`, `ready`, `current_version == head_version == expected_head == 24` against the repository migration chain (no production schema change in LIFE-004).
- **Blocks/checksums:** each of the 10 fixture blocks (6 ready, 2 retiring, 1 deleted, 1 building) is decoded via STO-002 reader; payload bytes, SHA-256 checksum, decoded row count and superseded-target rules are checked. Corrupting a visible block byte is detected as a block integrity failure.
- **Manifests:** 3 manifests (latest epoch 3, 6 visible blocks) checked for contiguous epochs, no dangling/non-ready/uncutoff refs, and unvisible-ready accounting. Removing a visible block from the latest manifest is detected as a manifest integrity failure.
- **Counts/checksums:** 16 table row counts and ordered logical SHA-256 digests captured before backup are compared on restore (`verify` `diff_count == 0`); deleting a `delivery.send_ledger` row is detected as a digest/count diff. `verify` exits non-zero on any mismatch (INV-R4).
- **STO-004 reader:** `open_engage_storage::hybrid::HybridEventReader` (scope `dataset`) returns the expected 27 unique rows from 6 visible Parquet blocks + row log with no duplicates, exact count estimate, trace epoch 3 and `duplicates_deduped == 5`.
- **Invariants:** INV-D2/D3 (visible blocks complete/decodable, checksum valid, manifest state machine consistent, no accepted event lost), INV-R3 (PITR recovers acknowledged commits and excludes post-target bad txn; restore verification passes; consumers/compaction resume), INV-R4 (faults/missing WAL fail loudly, non-zero exit).
- **Consumers/compaction resume:** `life004-drill resume` runs on the restored DB: outbox dedupe replay/drain, ledger idempotency, checkpoint duplicate append/commit generation, `Compactor`/`Sealer` compacts and seals a new block, manifest epoch advances, reader results unchanged before/after, and post-resume snapshot integrity stays clear.
- **PII/erasure state:** fixture vault/profiles/key-destruction-ledger invariants are verified (20 profiles, 20 vault rows, 1 KDL row, zero violations). See OQ-18 backup erasure caveat in the runbook.

## Checks

| Check | Passed | Detail |
| --- | --- | --- |
| `seed_fixture_created` | True | seed exit=0 counts={'audit_entries': 10, 'blocks': 10, 'events': 15, 'kdl': 1, 'manifests': 3, 'outbox': 5, 'pii_vault': 20, 'profiles': 20, 'send_ledger': 20, 'stream_events': 5, 'tasks': 3, 'visible_blocks': 6} stderr= |
| `base_snapshot_matches_expected_fixture_and_migration_head` | True | snapshot exit=0 time=0.146s schema={'current_version': 24, 'expected_head': 24, 'head_version': 24, 'ready': True, 'schema_ok': True, 'state': 'ready'} reader_count=15 integrity=True stderr= |
| `primary_wal_archiving_and_durability_settings` | True | wal_level=replica archive_mode=on fsync=on synchronous_commit=on wal_segment_size=16777216 archive_timeout=0 |
| `physical_base_backup_completed` | True | pg_basebackup -X stream -c fast --manifest-checksums=SHA256; size=47892456 bytes; time=1.934s; backup_start_lsn=0/2000028 file=000000010000000000000002 timeline=1 |
| `pg_verifybackup_manifest_sha256` | True | exit=0 time=0.053s output=backup successfully verified |
| `target_lsn_not_on_wal_segment_boundary` | True | target_lsn=0/40098A0 good_guard_added=False |
| `good_increment_snapshot_integrity_and_invariants` | True | snapshot exit=0 time=0.149s integrity=True schema head 24, 10 blocks valid (6 ready/2 retiring/1 deleted/1 building), 3 manifests consistent (latest epoch 3 visible 6), tables digests match, STO-004 reader 27 unique rows in 6 blocks + log, consumer/identity/compaction/audit invariants clear stderr= |
| `logical_dump_created_at_good` | True | pg_dump -Fc --no-owner size=358008 bytes time=0.109s |
| `bad_transaction_snapshot_integrity_and_markers` | True | snapshot exit=0 time=0.150s integrity=True probe=[0, 12, 1, 1, 2, 1, 1] (expected [0, 12, 1, 1, 2, 1, 1]) |
| `restore_target_lsn_validated` | True | target 0/40098A0 within backup_start 0/2000028 and available WAL 0/5134B90 |
| `wal_archive_complete_to_good_target` | True | no gaps |
| `wal_archive_complete_to_latest` | True | no gaps |
| `pitr_restore_promoted_queryable` | True | pg_ctl exit=0 queryable_promoted=True effective_exit=0 rto_s=1.381 log=2027-01-01 10:22:04.482 UTC [205] DETAIL: Hot standby mode is disabled. / 2027-01-01 10:22:04.502 UTC [185] LOG: checkpoint complete: wrote 38 buffers (0.2%), wrote 3 SLRU buffers; 0 WAL file(s) added, 0 removed, 2 recycled; write=0.005 s, sync=0.031 s, total=0.043 s; sync files=41, longest=0.004... |
| `pitr_restore_matches_good_snapshot` | True | verify exit=0 diff_count=0 integrity_all_clear=True diffs=[] |
| `pitr_restore_sto004_reader_blocks_manifests_invariants` | True | schema head 24, 10 blocks valid (6 ready/2 retiring/1 deleted/1 building), 3 manifests consistent (latest epoch 3 visible 6), tables digests match, STO-004 reader 27 unique rows in 6 blocks + log, consumer/identity/compaction/audit invariants clear |
| `pitr_target_excludes_bad_txn_and_keeps_acked_commits` | True | canary/good_events/bad_events/bad_outbox/good_outbox/good_ledger/good_stream=[1, 12, 0, 0, 2, 1, 1] (expected [1, 12, 0, 0, 2, 1, 1]); rpo_acked_commits_lost=0 |
| `pitr_resume_consumers_and_compaction` | True | resume exit=0 stage=completed compaction={'claimed': 1, 'enqueued': 1, 'manifest_epoch_after': 4, 'manifest_epoch_before': 3, 'outcomes': [{'job_id': '01a2d0c5-5d2a-7f47-accf-ebc2ab683f8c', 'kind': 'sealed', 'logical_checksum': 'cf477cbf404a911e0fe888f654d9a2d58cf358d1274c9119d97e11b62c76ace2', 'manifest_epoch': 4, 'output_block_count': 3, 'output_block_ids': ['01a2d0c5-5d41-72de-82b5-26d528d6892f', '01a2d0c5-5d4f-76f1-9b53-65fd0112fb00', '01a2d0c5-5d5a-70fe-aec2-92a01a84d4d3'], 'row_count': 5, 'rows_marked': 5, 'window_end': '2027-01-01T09:00:00.000000Z', 'window_start': '2027-01-01T08:00:... |
| `latest_restore_promoted_queryable` | True | pg_ctl exit=0 queryable_promoted=True effective_exit=0 rto_s=1.263 log=2027-01-01 10:22:06.724 UTC [235] LOG: checkpoint starting: end-of-recovery immediate wait / 2027-01-01 10:22:06.788 UTC [235] LOG: checkpoint complete: wrote 206 buffers (1.3%), wrote 3 SLRU buffers; 0 WAL file(s) added, 0 removed, 4 recycled; write=0.008 s, sync=0.049 s, total=0.065 s; sync fil... |
| `latest_restore_matches_bad_snapshot` | True | verify exit=0 diff_count=0 integrity_all_clear=True diffs=[] |
| `latest_restore_contains_bad_txn_markers` | True | canary/good_events/bad_events/bad_outbox/good_outbox/good_ledger/good_stream=[0, 12, 1, 1, 2, 1, 1] (expected [0, 12, 1, 1, 2, 1, 1]) |
| `gap_failure_preflight_detected_missing_wal` | True | removed segment 000000010000000000000004; preflight missing/empty=000000010000000000000004 |
| `missing_wal_restore_failed_loudly` | True | pg_ctl start exit=1 effective_failure_code=1 queryable_promoted=False log=2027-01-01 10:22:08.598 UTC [291] FATAL: recovery ended before configured recovery target was reached |
| `logical_restore_completed` | True | pg_restore exit=0 time=2.102s stderr= |
| `logical_restore_matches_good_snapshot` | True | verify exit=0 diff_count=0 integrity_all_clear=True diffs=[] stderr= |
| `logical_sto004_reader_blocks_manifests_invariants` | True | schema head 24, 10 blocks valid (6 ready/2 retiring/1 deleted/1 building), 3 manifests consistent (latest epoch 3 visible 6), tables digests match, STO-004 reader 27 unique rows in 6 blocks + log, consumer/identity/compaction/audit invariants clear |
| `logical_restore_keeps_good_excludes_bad` | True | canary/good_events/bad_events/bad_outbox/good_outbox/good_ledger/good_stream=[1, 12, 0, 0, 2, 1, 1] (expected [1, 12, 0, 0, 2, 1, 1]) |
| `logical_resume_passed` | True | resume exit=0 stage=completed compaction={'claimed': 1, 'enqueued': 1, 'manifest_epoch_after': 4, 'manifest_epoch_before': 3, 'outcomes': [{'job_id': '01a2d0c5-760f-7268-92a8-17aad083763a', 'kind': 'sealed', 'logical_checksum': 'cf477cbf404a911e0fe888f654d9a2d58cf358d1274c9119d97e11b62c76ace2', 'manifest_epoch': 4, 'output_block_count': 3, 'output_block_ids': ['01a2d0c5-7629-7171-9e11-1651079118b1', '01a2d0c5-763a-72b7-b81b-7c4bde74771c', '01a2d0c5-7648-7466-ae54-09118908d290'], 'row_count': 5, 'rows_marked': 5, 'window_end': '2027-01-01T09:00:00.000000Z', 'window_start': '2027-01-01T08:00:... |
| `logical_fault_manifest_detected` | True | fault=manifest_visible_set_removed verify_exit=1 passed=False diff_count=27 integrity_failures=['manifests: contiguous=true missing=false dangling=0 non_ready=0 ready_superseded=0 unvisible_ready=1 cutoff_violations=0', 'visible: rows=25 expected=27 overlap=0 decode_failures=0 checksum_present=true'] diffs=['$.blocks.summary.bytes_visible: expected 42372 != actual 35248', '$.integrity.all_clear: expected true != actual false', '$.integrity.checks.manifests: expected true != actual false', '$.integrity.checks.visible: expected true != actual false', '$.integrity.failures.length: expected 0 !... |
| `logical_fault_ledger_detected` | True | fault=send_ledger_row_deleted verify_exit=1 passed=False diff_count=4 integrity_failures=[] diffs=['$.consumers.ledger.by_status.accepted: expected 4 != actual 3', '$.consumers.ledger.total: expected 21 != actual 20', '$.tables.delivery.send_ledger.digest: expected "35f93d17bbb622ccb6b50bcb25cc9c1ca6d5065a31528325d7a4e874c3369e1a" != actual "68a721170de81f7e8f351354874b6331230343f4628e596b832901acb19cdb66"', '$.tables.delivery.send_ledger.rows: expected 21 != actual 20'] |
| `logical_fault_block_detected` | True | fault=block_payload_byte_flipped verify_exit=1 passed=False diff_count=39 integrity_failures=['blocks: checksum=1 bytes=0 decode=1 row_count=0 missing_supersede=0 ready_superseded=0 visible_decode=1', 'visible: rows=0 expected=27 overlap=0 decode_failures=1 checksum_present=false', 'reader: ok=false limit_applied=true unique=0 count=0 estimate_ok=false estimate_matches=false'] diffs=['$.blocks.items[9].checksum_match: expected true != actual false', '$.blocks.items[9].data_sha256: expected "57fb5bb98c119853ea992b178a9c16286892d67a50ebc7600524895395d4db5c" != actual "9b772969e41b3268264adae9... |
| `disposable_container_cleanup` | True | container oe-pg18-life004 removed |
| `unit_tests_passed` | True | python3 unittest discover exit=0; see raw/unit-tests.log |

## Limitations

- Single disposable `postgres:18` container on one developer host with local backup/WAL archive directories; tiny synthetic fixture (15 events / 10 blocks / 3 manifests) — not production data volume or hardware. No p99/distribution claims (single run).
- `archive_timeout=0`; the drill explicitly calls `pg_switch_wal()` after phases, and `archive_command` copies completed segments to a local directory. Real primary loss can lose WAL not yet switched/archived; measured RPO=0 applies to acknowledged commits whose WAL was archived to the recovery target, not an unmonitored failure instant.
- The full drill simulates a cut point and post-target transaction (not a real crash/failover); no offsite/object-store backup, encryption/key management, retention expiry, storage bit-rot, disk-full or primary-failover drill.
- Logical fallback (`pg_dump -Fc`) is a snapshot at T_good with no PITR; its production RPO is the dump interval plus dump duration. In CI (mode=logical) only the logical subset and fault injections run; physical base backup/WAL/PITR/missing-WAL failure injection require the scheduled full drill.
- OQ-18 backup erasure caveat: database backups restore PII vault rows and the key-destruction ledger as of the recovery point, but encryption keys/KEK are backed up separately. After restore, KDL replay/tombstones must be applied before serving, and keys destroyed before the backup remain destroyed (see `docs/operations/backup-restore-runbook.md`).
- No production schema changes and no new external dependency; the drill uses PostgreSQL 18 built-in tools only.

## Reproduce

```bash
cd "$(git rev-parse --show-toplevel)" && cargo build --locked -p open-engage-testkit --bin life004-drill && python3 experiments/LIFE-004/run.py --mode full --out-dir benchmarks/results/LIFE-004/20270101T102152Z --pg-container oe-pg18-life004 --pg-port 55520
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@localhost:5433/postgres python3 experiments/LIFE-004/run.py --mode logical --out-dir benchmarks/results/LIFE-004/20270101T102152Z --logical-client docker
python3 -m unittest discover -s experiments/LIFE-004/tests -v
```

Environment, PostgreSQL settings, raw snapshots/verify/resume/fault reports and command log are in `environment.txt`, `config.json`, `raw/commands.log`, `raw/checks.jsonl`, `raw/measurements.json`, and the `raw/*.json` reports. Metrics for dashboards/alerts: `drill_metrics.prom`.
