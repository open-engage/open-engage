# CARD-009 — Import/migration engine + provider presets + dry_run/DLQ/parity

## Header

| Field | Value |
|---|---|
| ID | CARD-009 |
| Title | Import/migration engine + provider presets (Braze/Insider/dEngage/Customer.io/Salesforce) + dry_run/DLQ/parity |
| Priority | P0 |
| Target packages | `crates/migrators`, `crates/engine`, `crates/connectors`, `apps/api`, `apps/worker` |
| Depends on | CARD-002, CARD-003, CARD-004, CARD-010 |
| Status | READY |

## Outcome

CSV/NDJSON import behind `POST /v1/imports` + worker job `import.batch`:
mandatory `dry_run` before any real run, declarative mapping DSL v1, five
provider presets, resumable per-file checkpoints, DLQ error report, parity
report, idempotent re-runs. Default backfill suppresses journey triggers/sends.
Out of scope: automated row-rollback (restore-from-backup only, MIG-007),
warehouse-native/zero-copy sources.

## Contracts

- `POST /v1/imports` multipart only (else 415) parts `mapping`(YAML/JSON),
  `options`(JSON), `file`×n (order=file_index); scope `import:manage` → 202
  `{import_id,state:pending,…}` persisted in `app.import_jobs`
  (`state pending|running|paused|completed|failed|cancelled`,
  `parity_status pending|pass|fail`) + `app.import_files`
  (`byte_offset,row_number` checkpoint, `sha256` per file).
- Real run requires `options.dry_run_id` of completed dry-run, same
  `input_fingerprint`, ≤24h: else 422 `IMPORT_DRY_RUN_REQUIRED|NOT_FOUND|
  MISMATCH|EXPIRED|HAS_ERRORS`. `dry_run:true` writes **nothing** to
  profiles/identifiers/vault/events/dedupe/dirty/runs/ledger (MIG-001).
- **All** import endpoints (create/pause/resume/cancel **and** GET
  list/detail/errors/report) scope `import:manage` (= current 01 §1.3):
  `GET /v1/imports[/{id}]`, `GET …/errors` (fields 06 §6 header: error_id,
  import_id, file_index/name, row_number 1-based, byte_offset, error_code,
  message, field, raw_row `[REDACTED]`≤512B, raw_row_truncated, dry_run,
  created_at), `GET …/errors/export?format=jsonl|csv`,
  `GET …/report` parity (`report_version:1,import_id,generated_at,dry_run,
  dry_run_id,status pass|fail,checks[{name,status,source_value,
  open_engage_value,threshold}],accounting,…`; check names 06 MIG-005).
  Unknown import → 404 (code per 01 import catalogue `import_not_found` `[UNVERIFIED pin at freeze]`).
- Presets (mapping+fingerprint+expected counters in `testdata/migration/`):
  Braze NDJSON, Insider One CSV, dEngage CSV, Customer.io CSV+NDJSON,
  Salesforce Marketing Cloud CSV — primary-key sources per 06 §10.4/MIG-008.
- Accounting identities (06 §6): every read row lands in ok/skipped/errored;
  DLQ unique `(import_id,file_index,row_number,error_code)`; error codes
  `IMPORT_ROW_* / IMPORT_MAP_*` per 06 §6 + shared `identifier_blocked` etc.
- CLI (thin wrapper over same API): `import preset|validate|run|status|list|
  pause|resume|cancel|errors|report`; exits 0 ok/parity-pass, 1 failed/parity-
  fail, 2 usage/config, 3 transport.

## Edge Cases & Failure Modes

- Crash mid-chunk: checkpoint commits per chunk; kill-9 → resume from
  `byte_offset` (not row 1); tampered file → `IMPORT_FILE_CHECKSUM_MISMATCH`.
- Encoding: BOM stripped, CRLF/quoted-newline ok, invalid UTF-8→
  `IMPORT_ROW_MALFORMED`, >256KiB row→`IMPORT_ROW_TOO_LARGE`; no silent skips.
- Re-run idempotent: 0 re-ingested, duplicates counted (MIG-006). DLQ recovery:
  corrected file re-run ingests fixed rows once, bad rows re-DLQ same codes (MIG-014).
- 1M rows streaming <512MB RSS (MIG-012); parity fail leaves job `completed`
  w/ `parity_status=fail` + audit `import.parity_failed` (MIG-005).

## Security & Privacy Controls

- Create/pause/resume/cancel `import:manage` only; `read` key → 403.
- PII vault-only on ingest (dump canary 0×); DLQ `raw_row` redacted+truncated;
  audit payloads counters only, never raw rows.
- Backfill default `suppress_triggers:true`: 0 runs/signals/sends (MIG-010);
  non-backfill sends still pass `SendPolicyGate` (CARD-007).

## Mandatory Real Tests

MIG-001, MIG-002, MIG-003, MIG-004, MIG-005, MIG-006, MIG-007, MIG-008,
MIG-009, MIG-010, MIG-011, MIG-012, MIG-013, MIG-014, SEC-008 (import-cell
injection subcase), INT-110 import-id rows.

## Definition of Done (DoD)

- [ ] MIG-001 dry-run zero-write proven by table counts.
- [ ] MIG-004 kill/resume: DLQ identical to uninterrupted run; checksum guard.
- [ ] MIG-008 all 5 presets match `expected.json` exactly (06 §10.4).
- [ ] MIG-014 DLQ recovery: fixed rows once, counters move exactly by fixed count.
- [ ] All Mandatory Real Tests pass in CI `migration`, linked.
