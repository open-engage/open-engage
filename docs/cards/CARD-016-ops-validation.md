# CARD-016 — Ops: compose, backup/restore drill, metrics/limits, validation spike

## Header

| Field | Value |
|---|---|
| ID | CARD-016 |
| Title | Ops: compose, backup/restore drill, metrics/limits, validation spike publication |
| Priority | P0 |
| Target packages | `apps/api`, `apps/worker`, `crates/testkit` (+ repo-root `compose.yaml`, `bench/v0.1/`, `scripts/`) |
| Depends on | CARD-006, CARD-007, CARD-011 |
| Status | READY |

## Outcome

Two-service `docker compose` (`postgres` stock 18 + `app` single binary,
dashboard embedded); migrations via explicit entrypoint step; Prometheus
`/metrics` + JSON logs; pgBackRest/`pg_dump` backup recipe + restore drill
incl. erasure canary; published validation spike proving (or honestly
lowering) the v0.1 envelope. Out of scope: Kubernetes/Helm requirement, MinIO/
S3 in compose (local disk default), OTel collector.

## Contracts

- Compose: exactly services `postgres, app`; entrypoint runs
  `openengage migrate` then `exec openengage serve` (serve itself never
  migrates, INT-003); healthy <3min (E2E-004/PERF-010); app env per 06 §1.
- `GET /metrics` scope `read` (or `OPENENGAGE_METRICS_PUBLIC=true`):
  `text/plain; version=0.0.4; charset=utf-8`, HELP/TYPE before samples; families
  per 01 §12.3 (no tenant label): build_info, ingest requests/events/ack-duration,
  profile_read, segment membership/dirty backlog+pending/rule_eval/sweep,
  journey timer/event_wait, delivery handoff, policy_gate, counter_lock_wait,
  provider_webhook_to_state, outbox_lag, jobs_pending/dead{kind},
  events_partition_bytes, disk_growth/day, restore_drill_duration,
  postgres_dead_tuples, provider_errors, webhook_deliveries, send_ledger_total,
  erasure_duration{phase}.
- Backup: `pg_dump -Fc` (Profile S) / pgBackRest full+WAL (Profile M recipe,
  operator-run, MIT) to a target **excluding** KDL artefacts; restore replays
  KDL before serving (INT-105). RPO ≤5min claim only where WAL archiving on.
- Spike `bench/v0.1/`: PERF-001…014 harness+`check.py` (06 §9), raw JSONL+
  `summary.json`+`SUMMARY.md` committed, measured-vs-target table in
  `bench/v0.1/README.md`, hardware record (CPU/RAM/disk/`SELECT version()`/
  digests/SHA). Release evidence `bench/v0.1/release-evidence.md`.
- Limits/usage surface: `GET /v1/limits` + `GET /v1/usage` scope `read`
  (CARD-001/010 contracts; this card wires compose/CI publication only).

## Edge Cases & Failure Modes

- Restore at 2.6TB envelope: publish measured RTO (s, GB/s); >1h is reported,
  never hidden behind the ≤1TB estimate (PERF-009).
- Spike miss → kill criteria (06 §12): publish lowered envelope in README
  before release; dirty>60s@100 rules or first-segment>30min blocks claim.
- Compose on fresh machine with no secrets pre-set: fails fast naming missing
  env vars (exit 2), never boots with empty keys.

## Security & Privacy Controls

- KDL + master/hash keys excluded from backups/dumps/CI artifacts (grep gates).
- Image/SBOM/license scans in CI (OPS-004): AGPL/GPL/SSPL/BUSL/RCL/TSL in
  required deps → fail; CycloneDX+SPDX artifacts attached.
- Metrics/logs PII-free (SEC-009/012); `/metrics` scope-gated by default.

## Mandatory Real Tests

API-021, INT-003, E2E-001, E2E-002, E2E-003, E2E-004, E2E-005, OPS-001,
OPS-002, OPS-003, OPS-004, OPS-005, PERF-001, PERF-002, PERF-003, PERF-004,
PERF-005, PERF-006, PERF-007, PERF-008, PERF-009, PERF-010, PERF-011,
PERF-012, PERF-013, PERF-014, REL-07.

## Definition of Done (DoD)

- [ ] E2E-004: compose == exactly `postgres,app`, healthy <180s, ×3 measured.
- [ ] PERF-009 restore drill published with RTO/RPO + canary/audit smoke.
- [ ] PERF-001…014 raw results committed; `check.py` green or envelope lowered in writing.
- [ ] OPS-005: served OpenAPI == committed; card↔test traceability (§12 of 06) green.
- [ ] All Mandatory Real Tests pass (perf-full on reference runner), linked.
