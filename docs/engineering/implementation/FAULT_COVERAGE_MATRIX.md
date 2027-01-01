# Fault-injection coverage matrix (REL-001)

Harness: `crates/testkit/src/fault.rs` (`FaultPoint`, `FaultInjector`,
`FaultScenarioReport`, `InvariantCheck`). CI-able subset:
`crates/testkit/tests/fault_injection.rs`; scheduled/full workflow:
`.github/workflows/fault-injection.yml`.

| Failure-model row | Scenario / test | Fault point | Invariants | CI subset |
| --- | --- | --- | --- | --- |
| F-01 App crash | `f01_after_commit_before_ack_replay` | AfterCommitBeforeAck | INV-D1, INV-C3 | yes |
| F-02 PG crash/failover | `f03_f02_connection_termination_rolls_back_uncommitted_tx` | DbConnectionTerminated | INV-D1 | yes |
| F-03 Network partition | same rollback scenario; `terminate_test_backends` helper | DbConnectionTerminated | INV-D1 | yes |
| F-04 Ambiguous commit | dedupe replay in `f01...` | AfterCommitBeforeAck | INV-C3 | yes |
| F-05 Duplicate delivery/ingestion | dedupe replay in `f01...` + existing ingestion idempotency tests | AfterCommitBeforeAck | INV-C3 | partial |
| F-06 Partial writes/torn block | `FaultPoint::StreamTruncated` / `BlockBytesCorrupted` defined; storage abort/rollback tests in existing suites | StreamTruncated | INV-D2 | gap (DB scenario pending) |
| F-07 Worker crash | `f07_f08_expired_lease_reclaim_fences_stale_worker` | LeaseExpiredMidWork | INV-R2 | yes |
| F-08 Expired lease/stale worker | `f07_f08...` | LeaseExpiredMidWork | INV-R2, INV-R4 | yes |
| F-09 Disk exhaustion | bounded headroom logic tested via compaction tests; injector point defined | DiskHeadroomExhausted | INV-R1 | gap (root disk not exhausted) |
| F-10 Memory exhaustion | resource query/work_mem limits unit tests; injector absent | n/a | INV-R1 | gap |
| F-11 Corrupted block/segment | block checksum corruption tests in storage/engine suites; injector point defined | BlockBytesCorrupted | INV-D2, INV-R4 | gap (dedicated fault scenario pending) |
| F-12 Interrupted compaction | compaction/reconcile suites; injector point defined | CompactionSealMidway | INV-D3 | gap (dedicated fault scenario pending) |
| F-13 Interrupted migration | `TestDb` fresh/upgrade cycle tests + migrator transaction tests | MigrationMidway | INV-D2 | partial |
| F-14 Compression bomb | ingestion decompression limit tests (ING-003) | StreamTruncated | INV-R1 | existing suite |
| F-15 Tenant isolation | authz/erasure/regression suites | n/a | INV-I2/I3 | existing suite |
| F-16 Query resource exhaustion | query guard/timeout tests (RES-002/ANA-005) | n/a | INV-R1 | existing suite |
| F-17 Credential leakage | observability redaction + secret handling tests | n/a | INV-I3/I4 | existing suite |
| F-18 Provider outage/ambiguous | INT-001/INT-004 ledger ambiguity tests + capability matrix | ProviderAcceptBeforeDbWrite | INV-C3 | existing suite |
| F-19 Clock skew | DB-time lease/timer tests (fencing, expiry) | LeaseExpiredMidWork | INV-R2 | partial |
| F-20 Restore/backup failure | LIFE-004 restore drill harness/artifacts | n/a | INV-R3 | scheduled drill |

Gaps are tracked explicitly here (not silently skipped); dedicated scenarios
will be added in the fault-suite expansion pass. No production fault hooks are
compiled unless tests arm an injector instance.
