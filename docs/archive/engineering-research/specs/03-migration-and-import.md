---
title: "Open-Engage v0.1 — Migration & Import"
owner: "Spec Agent 3"
status: "v0.1 specification (IN_SCOPE_V1 unless tagged OUT_OF_SCOPE_V1)"
date: 2026-12-28
conforms_to: docs/specs/00-SPEC-INDEX.md
depends_on:
  - docs/specs/01-api-contracts.md
  - docs/specs/02-database-schema.sql
  - docs/specs/02-schema-notes.md
  - docs/specs/04-security-and-reliability.md
  - docs/specs/06-test-strategy.md
inputs:
  - docs/research/audit/FINAL-ACTION-PLAN.md
  - docs/research/audit/03-stack-simplification.md
  - docs/research/audit/04-product-verdict.md
  - docs/research/05-MVP-AND-ROADMAP-V2.md
  - docs/research/competitors/braze.md
  - docs/research/competitors/insider-one.md
  - docs/research/competitors/dengage.md
  - docs/research/competitors/customer-io.md
  - docs/research/competitors/salesforce-marketing-cloud.md
---

# 03 — Migration & Import (v0.1)

This document specifies the Open-Engage v0.1 migration subsystem: supported import sources, provider presets, the declarative mapping DSL, the internal ingest path, job/checkpoint model, dry-run, DLQ error reports, parity reconciliation, cutover/rollback, security, and the API additions.

---

## 1. Scope and precedence

### 1.1 Precedence

1. `docs/specs/00-SPEC-INDEX.md` and `docs/research/audit/FINAL-ACTION-PLAN.md` win on any conflict.
2. `docs/specs/02-database-schema.sql` is the authoritative DDL for tables and indexes. Where this document proposes new tables (§7.1), the proposed DDL is the contract this subsystem needs; if `02-database-schema.sql` names or places them differently, the spec names below are the ones the implementation must expose logically and the conflict is recorded in §16.
3. `docs/specs/01-api-contracts.md` is authoritative for auth headers, RFC 9457 Problem Details `type` URIs, pagination cursor format, and ingest validation. Where this document restates a convention it must match; mismatches are recorded in §16.
4. Every external fact is cited as `file §section [S#]` (research docs) or with a URL / Context7 library ID. Unverifiable claims are tagged `[UNVERIFIED]`.

### 1.2 IN_SCOPE_V1

- File-based import of **CSV** and **NDJSON** (event and profile rows).
- Provider presets for **Braze**, **Insider One**, **dEngage**, **Customer.io**, **Salesforce Marketing Cloud**, and **Salesforce Data Cloud** (§4).
- Mapping DSL v1 (`dsl_version: 1`) with validation and error codes (§5).
- Mandatory dry-run, resumable checkpoints, DLQ error reports, parity report.
- API endpoints under `/v1/imports` and CLI commands (`openengage import ...`).
- Cutover and rollback playbook.

### 1.3 OUT_OF_SCOPE_V1 (explicit; do not build as v0.1)

| Deferred item | Tag | Why | Where it is mentioned |
|---|---|---|---|
| Live provider pull connectors (calling Braze/Insider/dEngage/Customer.io/Salesforce export APIs directly) | `OUT_OF_SCOPE_V1` | Operator uploads exported files; no provider SDK/credential handling in v0.1. Provider export limits are documented for planning only. | §4 |
| S3/object-store staging for import files | `OUT_OF_SCOPE_V1` | Local disk default (00-SPEC-INDEX §1); `ObjectStore` port allows an S3 adapter later. | §12 |
| Automated rollback / "undo import" endpoint | `OUT_OF_SCOPE_V1` | Deterministic deletions would race with live data and identity merges. Rollback = stop ingestion, restore pre-import backup, keep both systems, or operator purge by import tag (§12.3). | §12 |
| Automated consent / subscription-state migration | `OUT_OF_SCOPE_V1` | Consent requires channel × purpose mapping decisions; record via `POST /v1/profiles/{user_id}/consents` after import. | §4.12, §12 |
| Mobile push tokens, in-app, on-site, WhatsApp, web push, Content Cards, inbox | `OUT_OF_SCOPE_V1` | Channels are not in v0.1 (00-SPEC-INDEX §3). | §4.12 |
| Template, journey, and segment definitions from source systems | `OUT_OF_SCOPE_V1` | Vendor-specific engines; re-author via Open-Engage APIs. | §4.12 |
| B2B objects/relationships (dEngage Data Space, Customer.io Objects, Data Cloud data graphs) | `OUT_OF_SCOPE_V1` | B2B objects are v0.2; `group` is stored as a plain event only. | §4.12 |
| JSONPath filters, wildcards, slices, recursive descent in value paths | `OUT_OF_SCOPE_V1` | Value paths are a strict child/index subset (§5.2). | §5.2 |
| Custom DSLs / user-supplied transform plugins | `OUT_OF_SCOPE_V1` | 00-SPEC-INDEX §3 ("custom DSLs"). | §5.3 |
| Import of ad-audience memberships | `OUT_OF_SCOPE_V1` | Ad sync is v0.2. | §4.12 |
| Import from S3 export destination of source vendor via credentials | `OUT_OF_SCOPE_V1` | Operator downloads and uploads the file. | §4, §12 |
| Importing data older than event retention | `OUT_OF_SCOPE_V1` | Events older than retention cannot be kept; raise retention (7–90 days) before import. | §5.6, §12 |

### 1.4 Hard-constraint coverage (mandated by 00-SPEC-INDEX / FINAL-ACTION-PLAN)

| Constraint | How this spec enforces it | Section |
|---|---|---|
| No silent failure | Every row is accounted for (`rows_read = rows_ok + rows_skipped + rows_errored`); per-row DLQ; error thresholds fail the job; no 200 with hidden failure; parity checks. | §5, §9, §10, §11 |
| No duplicate logical send | Imports default to `backfill: true` + `suppress_triggers: true` so historical events never enter journeys or enqueue webhook sends; if triggers are explicitly enabled, `SendPolicyGate` (journeys/messages) and `ActivationPolicyGate` (webhooks/destinations) still guard delivery. | §6.4 |
| Micro-batch ≥ 50 events/tx | `chunking.rows_per_batch` is 50–500 when events are enabled (default 500), one transaction per batch. | §5.8, §6.2 |
| Send policy gate vs activation policy gate | Import never calls providers; if `suppress_triggers: false`, journey signals flow through the normal gate path unchanged. | §6.4 |
| Unmerge scope | Import never creates non-deterministic merges; any deterministic anonymous→known association follows identity rules and is unmergeable only as the last deterministic merge ≤ 30 days (does not reverse sends). | §6.6 |
| PII vault + key-destruction ledger outside backups | `pii: true` attributes go through `PiiVault`; DLQ/logs/reports store redacted or hashed values only; erasure blocks re-import. | §13.3 |
| 30-day default retention | Events older than current retention are rejected per row (`event_out_of_retention`); staging/error/job retention defaults are explicit. | §5.6, §12.4 |
| Ingest idempotency | Deterministic `event_id` derivation + `ingest_dedupe` PK + `events` PK `(occurred_at, event_id)`. | §5.7, §6.2 |
| Single-org authorization | No tenant identifier exists. API-key scope (`import:manage` for writes, `read` for GETs) plus role authorize every call; unknown `import_id` → 404. | §13.2 |

---

## 2. Goals and principles

| # | Principle | Enforcement | Evidence |
|---|---|---|---|
| G1 | **Migration is a first-class v0.1 capability, not a script.** | Documented DSL, API, CLI, preset files embedded in the binary, tested parity. | 00-SPEC-INDEX §2.9 ("CSV/NDJSON import plus mapping presets for Braze, Insider One, dEngage, Customer.io, Salesforce; mandatory `dry_run`, declarative mapping, resumable checkpoints, DLQ error report, parity check, rollback"); FINAL-ACTION-PLAN D23 adds "minimal CSV/JSONL import-export". |
| G2 | **Zero data loss.** | Every row ends in exactly one of `ok`, `skipped`, `errored`; errors are recorded before the checkpoint advances, in the same transaction; an error threshold aborts the job rather than dropping rows; the job never reports `completed` with unaccounted rows. | Invariants I1 (no silent data loss) and I2 (idempotent ingest), FINAL-ACTION-PLAN §3.7. |
| G3 | **`dry_run` is mandatory before any write.** | `options.dry_run` defaults to `true`; a real run requires `options.dry_run_id` of a completed dry-run over the identical input fingerprint, within 24 h; otherwise 422 `import_dry_run_required` / `import_dry_run_mismatch` / `import_dry_run_expired`. | §9 |
| G4 | **Declarative, versioned mapping.** | `dsl_version: 1` YAML/JSON; strict schema (unknown keys rejected); no provider-specific code paths; presets are plain DSL files. | §5 |
| G5 | **Deterministic idempotency.** | `event_id` derived via SHA-256 → UUIDv7 from source ID or hash; `ingest_dedupe` PK `(event_id)`; `events` PK `(occurred_at, event_id)`. Re-running the same import produces `events_duplicate`, not duplicates. | `00-SPEC-INDEX.md` §4 (Event: `event_id`), §6 (`ingest_dedupe`); §5.7 |
| G6 | **Resumable checkpoints.** | Per-file `byte_offset` + `row_number` updated in the same transaction as the data batch; lease fencing on every completion. Crash → resume at last committed batch. | §7.3 |
| G7 | **DLQ with structured error reports.** | `app.import_errors` per-row records (row number, file, byte offset, truncated & redacted raw row, code, message, timestamp); CSV/JSONL export; summary counts; no PII. | §10 |
| G8 | **Parity checks.** | At job completion, row accounting, error-rate threshold, sample re-verification against `identity`/`events`, identifier hash comparison, optional expected counts. Pass/fail report persisted and returned by API/CLI. | §11 |
| G9 | **Backfill-safe.** | Default `backfill: true`, `suppress_triggers: true`: historical events do not trigger journeys, do not enqueue outbound webhooks, do not produce sends. Segment dirty-user marks are still recorded so membership converges asynchronously. | §6.4 |
| G10 | **Secure by default.** | Scope `import:manage` required for writes (`read` for GETs); SHA-256 checksum verified; staging files mode 0600 under a 0700 directory; no raw PII in logs, DLQ, reports, or metrics. Single-org: no tenant identifier exists to scope by. | §13 |
| G11 | **Operable and reversible.** | Cutover runbook, pre-import backup, PITR restore, dual-run, explicit file/job retention, audit entries. | §12 |
| G12 | **Minimal stack.** | One binary, local filesystem (`ObjectStore` port), `delivery.jobs` as the only queue, stock PostgreSQL 18; no new daemon or library. | 00-SPEC-INDEX §1; §7.1 |

---

## 3. Terms, counters and shared conventions

### 3.1 Identifiers and positions

| Term | Definition |
|---|---|
| `import_id` | UUIDv7 generated by the server for each import job; used in all paths and tables. |
| `dry_run_id` | `import_id` of a completed dry-run job. |
| `file_index` | 0-based index of a file in the order of `file` parts in the `POST /v1/imports` multipart request. |
| `row_number` | 1-based data-row number in a file; the CSV header (when present) is not counted; blank NDJSON lines are not counted. |
| `byte_offset` | 0-based byte offset in the source file of the first byte of the record (the start of the next unread record after a commit). |
| `bytes_processed` | Sum of committed `byte_offset` across files (dry-run: bytes consumed by the sample). |
| `input_fingerprint` | `sha256:` + hex SHA-256 over a canonical string defined in §9.2. |

### 3.2 Job counters (exact semantics)

| Field | Meaning | Where incremented |
|---|---|---|
| `rows_read` | Data rows read from source (including malformed and errored rows). Dry-run: sampled rows only. | per batch |
| `rows_ok` | Rows that mapped and validated and were applied (profile and/or event written, or profile written and event filtered). | per batch |
| `rows_skipped` | Rows that produced **no write** because every enabled output was filtered out (e.g., events filtered and profile disabled). A row with a profile write and a filtered event is `rows_ok`. | per batch |
| `rows_errored` | Rows that failed parsing, mapping, validation, identifier validation, or identity conflict quarantine. A row errors atomically: no partial writes for that row. If `on_error: skip`, the row is counted here but no DLQ row is written; if `on_error: quarantine`, a DLQ row is written; if `on_error: fail`, the batch is rolled back and the job fails. | per batch |
| `events_filtered` | Rows whose event was dropped by `events.filter` or `events.name.on_unmapped: skip`. The profile part (if any) is still applied. | per batch |
| `events_ingested` | Events committed to `events` (dedupe key newly inserted). | per batch |
| `events_duplicate` | Events whose `event_id` already existed in `ingest_dedupe`/`events`; no new event row. | per batch |
| `profiles_created` | Rows that created a new canonical profile (`identity.profiles`). | per batch |
| `profiles_matched` | Rows that resolved an existing profile (including one created by an earlier row of the same import) and applied attribute updates. | per batch |
| `profiles_merged` | Rows that triggered a deterministic anonymous→known association/merge under identity rules. | per batch |
| `profiles_quarantined` | Rows quarantined because their identifiers matched different existing profiles (conflict quarantine; never auto-merge). Also counted in `rows_errored` with code `import_profile_identity_conflict`. | per batch |
| `bytes_processed` | Sum of committed file offsets (see §3.1). | per batch |
| `percent_complete` | `round(100 * bytes_processed / total_bytes, 2)`; `100` when `total_bytes = 0`. | computed on read |
| `rows_per_second` | EMA (`0.2 * instant + 0.8 * prev`) of rows per second, updated per committed batch; initial value = first batch rate. | per batch |
| `eta_seconds` | `round((total_bytes - bytes_processed) / bytes_per_second)` when `bytes_processed < total_bytes` and `bytes_per_second > 0`, else `null`. `bytes_per_second` uses the same EMA over bytes. | computed on read |

### 3.3 Row accounting identity

For every job (dry-run or run):

```
rows_read = rows_ok + rows_skipped + rows_errored
```

For `events.mode: row` jobs (at most one event per row; every non-error row yields either an ingested, duplicate, or filtered event):

```
rows_ok + rows_skipped = events_ingested + events_duplicate + events_filtered
```

For `events.mode: json_array` the second identity does not apply (one row can emit many events); `events_ingested + events_duplicate` is checked against the number of array items encountered, recorded in `events_total` (internal counter, not exposed as a separate column; parity uses `events_ingested + events_duplicate + events_filtered` vs sum of array lengths). §11 defines the parity checks precisely.

### 3.4 Error format (from 00-SPEC-INDEX §4)

All API errors use RFC 9457 Problem Details with `Content-Type: application/problem+json`:

```json
{
  "type": "https://docs.openengage.dev/problems/import_dry_run_required",
  "title": "Dry-run required",
  "status": 422,
  "detail": "A completed dry-run with the same input is required before starting a real import.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "import_dry_run_required",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "options.dry_run_id",
      "code": "import_dry_run_required",
      "message": "Provide dry_run_id of a completed dry_run=true import over the same files and mapping."
    }
  ]
}
```

This matches `01-api-contracts.md` §2.1: `type` = `https://docs.openengage.dev/problems/<code>`, `instance` = `urn:openengage:request:<request_id>`, and the base members are RFC 9457 Problem Details (`application/problem+json`). Import-specific codes are lowercase snake_case extensions to the `01-api-contracts.md` §2.3 catalogue.

### 3.5 Auth, pagination, timestamps

- Auth: `Authorization: Bearer <api_key>` (00-SPEC-INDEX §4). Single-org: the key's role/scopes authorize the call; no tenant identifier is accepted from body, query, or header (§13.2).
- Pagination: `limit` (default 50, max 200) and `cursor`; response `{ "data": [...], "next_cursor": "..." }` (00-SPEC-INDEX §4).
- Timestamps in JSON: RFC 3339 with `Z` (`2026-12-28T10:00:00Z`); Postgres `timestamptz`; source timestamps normalized to UTC.
- JSON fields are `snake_case` (00-SPEC-INDEX §4), except inside a Segment-compatible NDJSON envelope supplied as source data (`userId`, `anonymousId`, `messageId`, `timestamp`, `properties`, `traits`, `context`).

### 3.6 Edge-case rules

| Case | Rule |
|---|---|
| Crash/kill mid-batch | The open transaction rolls back (data + checkpoint + counters + DLQ rows together). Resume re-reads from the last committed `byte_offset`/`row_number`; deterministic `event_id` makes reprocessing idempotent. |
| Lease lost while processing | The `delivery.jobs` guard `WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'` returns 0 rows → rollback, no commit. |
| Duplicate row inside the same file | First occurrence inserts the event; later occurrences increment `events_duplicate` (same deterministic `event_id`), profile counted `profiles_matched`. |
| Same identifier repeated in one row | Deduplicated within the row; emitted once. |
| Identifiers in one row match two existing profiles | Conflict quarantine: row not written, `import_profile_identity_conflict`, `profiles_quarantined++`, `rows_errored++`. |
| Row error with `on_error: fail` | The whole current batch rolls back (including earlier `ok` rows of that batch); job `failed` with `import_row_error_fail`; checkpoint stays at the previous committed batch. |
| `max_errors` / `max_error_rate` exceeded | Checked after a committed batch; rows committed so far stay; job `failed` with `import_error_threshold_exceeded`. |
| `cancel` while `pending` | Immediately `cancelled`; worker never claims it. |
| `cancel`/`pause` while `running` | In-flight batch finishes and commits; next batch observes state ≠ `running` and stops. |
| Upload aborted / exceeds limit | Partial staged files for that request are deleted; no job row is committed; 413/error returned. |
| Empty CSV/NDJSON file | Job completes with `rows_read: 0`, `percent_complete: 100`, warning `file is empty`; `dry_run_passed: true` unless other errors. |
| CSV with UTF-8 BOM | BOM stripped from the first header cell; first column name unaffected. |
| Blank NDJSON lines | Skipped and not counted in `row_number`. |
| Quoted CSV newline / comma | Parsed per RFC 4180; `byte_offset` of the next record is tracked by the streaming parser. |
| Record > `max_row_bytes` | Row error `import_row_too_large`; parser discards to the next record boundary and continues. |
| `occurred_at` exactly `now + 300 s` | Accepted (`> 300 s` is rejected with `invalid_timestamp`). |
| `occurred_at` exactly at retention cutoff | Accepted (`< now − retention` is rejected with `event_out_of_retention`). |
| `dry_run` with `sample_rows` greater than file size | Samples all rows; `rows_read` = actual rows. |
| Re-run of the same files after a completed run | All previously ingested events count as `events_duplicate`; profiles count as `profiles_matched`; parity re-evaluates and passes if accounting identities hold. |
| Multiple files | Processed strictly in `file_index` order; `rows_read` and counters are cumulative; DLQ rows carry `file_index` and `file_name`. |
| Timezone | All timestamps are normalized to UTC (`Z`) before storage; timestamps without a zone in `strptime` are UTC; no DST/local-time logic in v0.1 import. |
| `suppress_triggers: true` | No journey signals, no outbound webhook events, no `send_ledger` rows for imported events; `segment_dirty_users` still updated so segment membership converges asynchronously. |

---

## 4. Supported sources (v0.1)

### 4.1 Source matrix

| `source_type` | `provider` | Preset files (embedded in binary) | Format | Typical artifacts |
|---|---|---|---|---|
| `csv` | `generic` | `presets/imports/generic/csv_profiles_events.yaml` | CSV or NDJSON | Any flat table: one row = profile and/or one event |
| `ndjson` | `generic` | `presets/imports/generic/ndjson_identify.yaml`, `presets/imports/generic/ndjson_track.yaml` | NDJSON | Segment-compatible `identify`/`track` envelopes |
| `ndjson` / `csv` | `braze` | `presets/imports/braze/profiles.yaml`, `presets/imports/braze/events.yaml` | NDJSON (flattened from JSON export) | User export JSON flattened with `jq` |
| `csv` | `insider_one` | `presets/imports/insider_one/profiles.yaml`, `presets/imports/insider_one/events.yaml` | CSV | Raw export V2 attributes file + event file (joined by `insider_id`) |
| `csv` | `dengage` | `presets/imports/dengage/contacts.yaml`, `presets/imports/dengage/events.yaml` | CSV | Contact export CSV + Big Data table CSV |
| `csv` / `ndjson` | `customer_io` | `presets/imports/customer_io/people.yaml`, `presets/imports/customer_io/events.yaml` | CSV (people), NDJSON (events) | People export CSV + event export/warehouse NDJSON |
| `csv` | `salesforce_marketing_cloud` | `presets/imports/salesforce_marketing_cloud/contacts.yaml`, `presets/imports/salesforce_marketing_cloud/events.yaml` | CSV | All Contacts / Data Extension extract CSV |
| `csv` | `salesforce_data_cloud` | `presets/imports/salesforce_data_cloud/unified_profiles.yaml`, `presets/imports/salesforce_data_cloud/engagement.yaml` | CSV | Unified Individual activation file/CSV export |

A provider preset is **only** a YAML file with `provider: <name>` plus documented field mapping. The importer has no provider-specific code paths; the `provider` value is metadata used in reporting/audit/preset discovery (`openengage import preset <name>`).

### 4.2 CSV contract (RFC 4180)

| Rule | Value |
|---|---|
| Encoding | UTF-8 only. A UTF-8 BOM (`EF BB BF`) at the start of the file is stripped from the first header cell. Invalid UTF-8 in a record → row error `import_row_malformed`. |
| Dialect | RFC 4180 (https://www.rfc-editor.org/rfc/rfc4180): configurable delimiter (1 char, default `,`), quote (1 char, default `"`), escape (1 char, default = quote → doubled quote), CRLF/LF/CR line endings accepted, quoted fields may contain delimiter, quotes, and newlines. |
| Header | `source.csv.header` default `true`. The header row is row 0 and is not counted in `row_number`. Duplicate or empty headers (after `trim_headers`) are DSL errors (`import_dsl_invalid_value`). With `header: false`, `source.csv.columns` (non-empty string[]) is required and defines header names. |
| `skip_rows` | Number of physical lines skipped before the header (default 0). |
| Null values | Field text equal to any `source.csv.null_values` entry (default `["", "NULL", "null"]`) becomes JSON `null`. Quoted empty string `""` is also `null` unless `""` is removed from `null_values`. |
| Column count | `strict_columns: false` (default): missing trailing columns → `null`, extra columns ignored. `strict_columns: true`: mismatch → row error `import_row_malformed`. |
| `max_row_bytes` | Default 262,144 (256 KiB), max 1,048,576 (1 MiB). A record exceeding the limit → row error `import_row_too_large`; the parser discards to the next record boundary and continues. |
| `trim_headers` | Default `true`: leading/trailing whitespace stripped from header names (needed for SFMC-style headers such as `" Contact Key "`). |

Example:

```csv
external_id,email,first_name,event_name,event_at
cust_1001,Jane.Doe@Example.com,Jane,order_completed,2026-12-27T10:05:00Z
```

### 4.3 NDJSON contract

| Rule | Value |
|---|---|
| Encoding | UTF-8. One JSON object (RFC 8259) per line. Blank lines skipped when `source.ndjson.skip_blank_lines: true` (default). |
| Line size | `source.ndjson.max_line_bytes` default 1,048,576 (1 MiB), max 5,242,880 (5 MiB). Exceeding → row error `import_row_too_large`. |
| Invalid line | Invalid JSON or non-object JSON → row error `import_row_malformed` (the job continues per `on_error`). |
| Root | Each line is the row root `$`. Nested keys are reached with `$.a.b` or `$['a b']` (§5.2). |

### 4.4 Shared target model

| Target | Meaning | Normalization / rules |
|---|---|---|
| canonical `user_id` | Opaque profile ID assigned by Open-Engage, stable across merges | text, 1–128 chars, no whitespace; prefix `usr_` by convention; never taken from the source (source IDs are identifiers) |
| identifier type `external_id` | Customer-owned stable key from the source system | trim; ≤255 bytes (`identity.identifiers.value` max 255); blocked placeholder values rejected (`identifier_blocked`); stored as opaque value in `identity.identifiers` (`identifier_type='external_id'`) |
| identifier type `email` | Email | trim, lowercase, collapse surrounding whitespace; max 320 chars; must contain `@`; checked against `identity.blocked_values` before hashing; stored as 64-hex `HMAC-SHA-256(PII_HASH_KEY, 'email' + '\|' + normalized_email)` in `identity.identifiers.value` and `identity.profiles.email_hash`; raw value only in `identity.pii_vault` (`02-schema-notes.md` §5.1; exact SQL in §11.2) |
| identifier type `phone` | Phone | strip spaces/`-`/`()`/`.`; must match E.164 `^\+[1-9][0-9]{7,14}$`; blocked placeholder check; stored as 64-hex `HMAC-SHA-256(PII_HASH_KEY, 'phone' + '\|' + normalized_e164)` (`02-schema-notes.md` §5.1) |
| identifier type `anonymous_id` | SDK anonymous ID | trim; ≤255 bytes; stored as opaque value with `expires_at = now() + 30 days` (default; refreshed on use) |
| profile attribute `<name>` | Non-PII profile attribute (`identity.profiles.attributes` JSONB) unless `pii: true` | target name `^[a-z][a-z0-9_]{0,63}$`; reserved names rejected: `user_id`, `anonymous_id`, `created_at`, `updated_at`, `merged_into`, `deleted_at`; `pii: true` → written through `PiiVault` (never in `identity.profiles.attributes`) |
| event `type` | Event name (`event` on the ingest wire) | snake_case, ≤100 chars (`00-SPEC-INDEX.md` §4); matches `02` CHECK `^[a-z][a-z0-9_]*$`; DSL validation `^[a-z][a-z0-9_]{0,99}$` |
| event `occurred_at` | Event time | UTC; max future skew 300 s (`invalid_timestamp`); must be within retention (`event_out_of_retention`) |
| event `received_at` | Server time the import batch committed | set by server (`now()` in the batch transaction); never taken from source |
| event `properties` | Event properties JSONB (non-PII only; must be an object in `02`) | ≤ `events.properties.max_bytes` (default 32,768 B; max byte size of serialized JSON); identifier/PII keys must be excluded (§5.6) |
| event `event_id` | UUIDv7 | deterministic derivation (§5.7) or server `uuidv7()` when `mode: none` |
| event `message_id` | Source message ID (≤100 chars) when `dedupe.mode: source_id` | optional; written to `events.events.message_id` and `events.ingest_dedupe.message_id` |
| event `source` | Ingest path marker | always `'import'` for this path (`events.events.source CHECK IN ('http','batch','sdk','import')`) |
| event `anonymous_id` | Resolved `anonymous_id` identifier (≤255 chars) | optional; written to `events.events.anonymous_id` |

### 4.5 Provider preset catalog

Company/provider names in §4.6–§4.11 are internal-spec references only. Every mapping row cites its teardown (`docs/research/competitors/*.md §n [S#]`) in its subsection; any preset field name, header spelling, or export shape **not** present in the cited teardown is marked `[UNVERIFIED]` inline and must be confirmed against a real export by dry-run (§9) before a real run. No export format is asserted beyond the teardowns.

| Provider | Preset YAML names | Primary source key → identifier | Key quirks to plan for |
|---|---|---|---|
| Braze | `braze/profiles.yaml`, `braze/events.yaml` | `external_id` → `external_id` | JSON export; 90-day event field cap; no ingest idempotency; `braze_id`/`user_alias` stored as attributes |
| Insider One | `insider_one/profiles.yaml`, `insider_one/events.yaml` | `insider_id` → `external_id` (join key across export files) | attribute/event files joined by `insider_id`; `skip_hook` default false in Insider → imports can trigger live journeys (Open-Engage defaults safe); TTL based on original timestamp |
| dEngage | `dengage/contacts.yaml`, `dengage/events.yaml` | `contact_key` → `external_id` | contact/device split; Big Data tables only for events; export 7 GB cap, 24 h links |
| Customer.io | `customer_io/people.yaml`, `customer_io/events.yaml` | `id` (fallback `cio_id`) → `external_id` | `created_at` is unix seconds only; `cio_id` immutable; `id` ≤150 bytes; event timestamps in segmentation are unix seconds |
| Salesforce Marketing Cloud | `salesforce_marketing_cloud/contacts.yaml`, `salesforce_marketing_cloud/events.yaml` | `Contact Key` → `external_id` | Contact Key = Subscriber Key; DE exports are CSV; 1,000 rows/contact evaluation cap; 100M-row extraction cap |
| Salesforce Data Cloud (Data 360) | `salesforce_data_cloud/unified_profiles.yaml`, `salesforce_data_cloud/engagement.yaml` | `Unified Individual Id` → `external_id` | Org-specific DMO field names; export via activation target file or Query API; 150 MB CSV bulk limit |

---

### 4.6 Braze

**Evidence file:** `docs/research/competitors/braze.md` (cited as `braze.md §n`).

#### 4.6.1 Expected export artifacts

| Artifact | Format | Expected fields | How obtained / constraints | Evidence |
|---|---|---|---|---|
| User export (`POST /users/export/segment` or `/users/export/ids`) | JSON `{"users": [...], ...}` (flatten to NDJSON for import) | `external_id`, `braze_id`, `user_alias.alias_label`, `user_alias.alias_name`, `email`, `phone`, `first_name`, `last_name`, `country`, `language`, `gender`, `date_of_birth`, `email_subscribe`, `created_at`, `custom_attributes.*`, `custom_events[]`, `purchases[]` | `fields_to_export` is required; `custom_events`, `purchases`, `campaigns_received`, `canvases_received` contain **only the last 90 days**; default `250,000 req/hour`; one export per segment at a time; large exports via S3; `/users/export/ids` accepts ≤50 `external_ids` or `user_aliases` per request (250 req/min for accounts onboarded on/after 2024-08-22; 2,500 req/min before). | `braze.md` §3 [S8][S9] |
| CSV exports (attributes / custom events) | CSV | Flat columns; custom attributes as columns | CSV import into Braze is ≤500 MB for attributes / ≤50 MB for custom events; files downloadable for 14 days — these are Braze's inbound limits and indicate the export volume shape. | `braze.md` §3 [S40] |
| Currents (optional event stream) | JSONL/Parquet | Currents event payloads include `id` for dedupe | At-least-once, every 5 min or 15,000 events; dedupe on `id`. | `braze.md` §5 [S33] |

**Flatten recipe (example; verify field names against your tenant export).** `/users/export/segment` returns per-user objects; flatten to the NDJSON shapes the presets expect:

```bash
# profiles: one JSON object per user; custom_attributes become top-level keys
# (mapped fields are added last so they win over any same-named custom attribute)
jq -c '.users[]
  | (.custom_attributes // {})
    + {external_id, braze_id, alias_label: .user_alias.alias_label,
       alias_name: .user_alias.alias_name, email, phone, first_name, last_name,
       country, language, gender, date_of_birth, email_subscribe, created_at}' braze_export.json > braze_profiles.ndjson

# events: one JSON object per custom event
jq -c '.users[] as $u | ($u.custom_events // [])[]
  | {external_id: $u.external_id, email: $u.email,
     event_name: .name, occurred_at: .time,
     properties: (del(.name, .time))}' braze_export.json > braze_events.ndjson

# purchases: Braze purchases become event type "purchase"
jq -c '.users[] as $u | ($u.purchases // [])[]
  | {external_id: $u.external_id, email: $u.email,
     event_name: "purchase", occurred_at: .time,
     properties: (del(.time))}' braze_export.json > braze_purchases.ndjson
```

#### 4.6.2 Canonical mapping table

| Braze field | Open-Engage target | Transform | Notes |
|---|---|---|---|
| `external_id` | profile identifier `external_id` | `trim` | Customer-owned ID; primary key (`braze.md` §1 [S7]) |
| `email` | profile identifier `email`; PII path | `trim`, `lowercase` | PII vault |
| `phone` | profile identifier `phone`; PII path | `trim` | E.164 validated by identity layer |
| `braze_id` | attribute `legacy_braze_id` | `trim` | Braze-assigned, device-specific, immutable (`braze.md` §1 [S7]); never used as an Open-Engage identifier |
| `user_alias.alias_label` | attribute `legacy_alias_label` | `trim` | `alias_name` unique per `alias_label`, both ≤236 bytes (`braze.md` §1 [S6]) |
| `user_alias.alias_name` | attribute `legacy_alias_name` | `trim` | |
| `first_name` | attribute `first_name` (PII) | `trim` | |
| `last_name` | attribute `last_name` (PII) | `trim` | |
| `country` | attribute `country` | `trim`, `uppercase` | |
| `language` | attribute `language` | `trim` | |
| `gender` | attribute `gender` | `trim`, `lowercase` | |
| `date_of_birth` | attribute `date_of_birth` (PII) | `parse_date("auto")` | |
| `email_subscribe` | attribute `email_opt_in` (bool) | `parse_bool` | Stored as an attribute only; **not** a consent record (§4.12) |
| `created_at` | attribute `source_created_at` | `parse_date("auto")` | |
| `custom_attributes.<k>` | attribute `<k>` | `key_transform: snake_case` | Nested objects ≤100 KB, keys/string values ≤255 chars, no spaces in keys, `.`/`$` unsupported in Braze nested payloads (`braze.md` §1 [S10]); arrays default/max 500 [S10]; values >4,096 chars in import default `max_length` error `import_map_value_too_long` (raise `max_length` in the preset if needed) |
| `custom_events[].name` | event `type` | — | Up to 256 distinct event properties in Braze (`braze.md` §1 [S11]) |
| `custom_events[].time` | event `occurred_at` | `auto` | |
| `custom_events[].<other>` | event `properties.<key>` | — | |
| `purchases[]` | event `type: "purchase"` | — | Flattened as shown above; `product_id`, `price`, `currency`, etc. become properties |

#### 4.6.3 Identity / event / profile quirks

- **No idempotency on Braze ingest/export.** Braze `/users/track` has no idempotency key and every event object gets its own event ID (`braze.md` §2 [S2]); Currents is at-least-once (dedupe on `id`, `braze.md` §5 [S33]). Deduplication must be done by this import's deterministic `event_id` (§5.7). The preset hashes `(external_id, event_name, occurred_at)`; two genuinely distinct Braze events with identical identity, name and timestamp collapse into one — change `dedupe.fields` to `["$__file_sha256", "$__row_number"]` if preserving such duplicates matters more than cross-export dedupe.
- **90-day event history.** `custom_events`, `purchases`, `campaigns_received`, `canvases_received` in `/users/export/segment` contain only the last 90 days (`braze.md` §3 [S9]). Older events cannot be migrated.
- **Exported profile fields only.** `custom_events` etc. are returned only when included in `fields_to_export`; a missing field is indistinguishable from a null (`braze.md` §3 [S9]).
- **Alias semantics.** `user_alias` is a label+name pair; `alias_name` is unique per `alias_label` across the user base, both ≤236 bytes (`braze.md` §1 [S6]). Open-Engage stores them as attributes; aliases are not identifiers.
- **Known Braze split-profile root cause.** Braze SDK flushes (~10 s) can race with server-side alias/identify and split profiles (`braze.md` §6 #2 [S43]). Importing by `external_id` first and `email` second follows Open-Engage's deterministic identity rules (no auto-merge on shared identifiers; conflict quarantine).
- **Backdated timestamps.** Braze action-based delays use the supplied timestamp (`braze.md` §4 [S21]); Open-Engage import never triggers journeys by default (`suppress_triggers: true`), so backdated `occurred_at` cannot fire sends.

#### 4.6.4 What cannot be migrated

| Item | Reason | Alternative |
|---|---|---|
| Canvas/journey definitions and steps | Braze-specific graph | Re-author with `POST /v1/journeys` |
| Templates, Liquid, Connected Content | Different template engine | Re-create templates (minimal Liquid subset in `01-api-contracts.md`) |
| In-App Messages, Content Cards, Banners, Web Push, Mobile Push, WhatsApp, LINE, KakaoTalk | `OUT_OF_SCOPE_V1` channels (`00-SPEC-INDEX.md` §3) | none in v0.1 |
| Push tokens / device tokens | `OUT_OF_SCOPE_V1` | none |
| Catalogs, feature flags, segment definitions, campaign/canvas analytics, send analytics (14 days [S38]) | Vendor-specific; not part of import | Keep Braze read-only during dual-run |
| Event/campaign history older than 90 days | Braze export limit (`braze.md` §3 [S9]) | none |
| Currents streaming pipeline | External integration | Re-create a signed webhook destination if needed |

#### 4.6.5 Complete preset YAMLs

**`presets/imports/braze/profiles.yaml`** (source: flattened NDJSON of `/users/export/segment` users):

```yaml
dsl_version: 1
name: braze-profiles
provider: braze

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.external_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    country:
      from: "$.country"
      type: string
      transforms: [trim, uppercase]
    language:
      from: "$.language"
      type: string
      transforms: [trim]
    gender:
      from: "$.gender"
      type: string
      transforms: [trim, lowercase]
    date_of_birth:
      from: "$.date_of_birth"
      type: datetime
      transforms: ['parse_date("auto")']
      pii: true
    email_opt_in:
      from: "$.email_subscribe"
      type: bool
      transforms: [parse_bool]
    legacy_braze_id:
      from: "$.braze_id"
      type: string
      transforms: [trim]
    legacy_alias_label:
      from: "$.alias_label"
      type: string
      transforms: [trim]
    legacy_alias_name:
      from: "$.alias_name"
      type: string
      transforms: [trim]
    source_created_at:
      from: "$.created_at"
      type: datetime
      transforms: ['parse_date("auto")']
  attributes_from:
    - from: "$"
      exclude:
        - external_id
        - braze_id
        - alias_label
        - alias_name
        - email
        - phone
        - first_name
        - last_name
        - country
        - language
        - gender
        - date_of_birth
        - email_subscribe
        - created_at
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name", "$.date_of_birth"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

**`presets/imports/braze/events.yaml`** (source: flattened `custom_events`/`purchases` NDJSON):

```yaml
dsl_version: 1
name: braze-events
provider: braze

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.external_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
  attributes: {}
  pii_paths: ["$.email"]
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
  occurred_at:
    from: "$.occurred_at"
    formats: ["auto"]
  properties:
    from: "$.properties"
    include: ["*"]
    exclude: []
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.external_id", "$.event_name", "$.occurred_at"]
  namespace: "braze.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

Braze export example (flattened NDJSON, two lines):

```jsonl
{"external_id":"cust_1001","braze_id":"braze-9f1e","alias_label":"email","alias_name":"jane.doe@example.com","email":"Jane.Doe@Example.com","phone":"+905551112233","first_name":"Jane","last_name":"Doe","country":"TR","language":"en","gender":"female","date_of_birth":"1990-04-12","email_subscribe":"true","created_at":"2025-11-02T08:00:00Z","loyalty_tier":"gold"}
{"external_id":"cust_1002","braze_id":"braze-7a2c","alias_label":null,"alias_name":null,"email":"ali@example.com","phone":null,"first_name":"Ali","last_name":"Veli","country":"tr","language":"tr","gender":"male","date_of_birth":"1992-02-03","email_subscribe":"false","created_at":"2025-11-03T09:30:00Z","loyalty_tier":"silver"}
```

Braze events NDJSON example:

```jsonl
{"external_id":"cust_1001","email":"Jane.Doe@Example.com","event_name":"order_completed","occurred_at":"2026-12-27T10:05:00Z","properties":{"sku":"sku_1","price":49.9}}
{"external_id":"cust_1002","email":"ali@example.com","event_name":"product_viewed","occurred_at":"2026-12-27T10:06:00Z","properties":{"sku":"sku_2","price":19.5}}
```

---

### 4.7 Insider One

**Evidence file:** `docs/research/competitors/insider-one.md` (cited as `insider-one.md §n`).

#### 4.7.1 Expected export artifacts

| Artifact | Format | Expected fields | How obtained / constraints | Evidence |
|---|---|---|---|---|
| Raw export V2 — attributes file | CSV or Parquet | Identifier columns (`insider_id`, `email`, `phone`, `uuid`, custom identifiers) + profile attributes; joined with the event file by `insider_id` | Raw V1: 1 request/UTC day, 24 h link; Raw V2: 10 requests/account/UTC day, CSV/Parquet, separate attribute/event files joined by `insider_id`, links/status via endpoint or webhook; metadata export 3/day per tab. | `insider-one.md` §2 [S2][S25] |
| Raw export V2 — events file | CSV or Parquet | `insider_id`, event name, event timestamp, event parameters | Same export quotas. Event TTL is computed from the event's original timestamp; expired events are not written (or may still return 200 OK). | `insider-one.md` §2 [S14][S25]; §6 #4 |
| Merge history | not exported | — | Merges are irreversible; merge moves at most 10,000 events per merge (priority events first, then most recent); expired events are not restored. | `insider-one.md` §1 [S7] |

#### 4.7.2 Canonical mapping table

| Insider field | Open-Engage target | Transform | Notes |
|---|---|---|---|
| `insider_id` | profile identifier `external_id` | `trim` | Stable join key across attributes and events files; Insider's `insider_id` stays tied to the profile through merges (`insider-one.md` §1 [S7]). The preset uses it as `external_id` so that the events file (which may only carry `insider_id`) resolves deterministically to the profile. |
| `email` | profile identifier `email`; PII path | `trim`, `lowercase` | Insider itself trims/lowercases emails (`insider-one.md` §1 [S5][S6]) |
| `phone` | profile identifier `phone`; PII path | `trim` | E.164 required by Insider (`insider-one.md` §1 [S5]) |
| `uuid` | attribute `legacy_uuid` | `trim` | Insider default identifier type; kept as attribute because `insider_id` is the join key |
| `first_name`, `last_name` | attributes (PII) | `trim` | |
| `country` | attribute `country` | `trim`, `uppercase` | |
| `upta` | attribute `last_seen_at` | `parse_date("auto")` | `upta` = last update timestamp in Insider (`insider-one.md` §1 [S14]) |
| other attribute columns | attributes | `key_transform: snake_case` | |
| events `event_name` | event `type` | — | |
| events `event_time` | event `occurred_at` | `auto` | |

#### 4.7.3 Identity / event / profile quirks

- **Attribute/event files are separate and joined by `insider_id`.** Import the attributes file first, then the events file; the events preset identifies only by `insider_id` → `external_id` (`insider-one.md` §2 [S25]).
- **`skip_hook` default is false in Insider's Upsert API**, so historical imports can trigger live Architect journeys unless explicitly disabled (`insider-one.md` §2 [S13]). Open-Engage mirrors the safe behavior: imports default to `suppress_triggers: true` and `backfill: true` (§6.4).
- **Event TTL is computed from the event's original timestamp** (`insider-one.md` §2 [S14]); events older than retention are rejected per row (`event_out_of_retention`). Insider's own default event retention is ambiguous across docs (non-purchase events up to 12 months, custom events 3 months, top limit 24 months) (`insider-one.md` Gaps).
- **Priority/value-limit/blocked values** are Insider IRM controls (`insider-one.md` §1 [S5][S6][S8]); Open-Engage's own identity rules (value_limit = 1 default, blocked placeholders, conflict quarantine) apply at import, not Insider's.
- **Array-of-Objects are not included in Insider panel exports** (`insider-one.md` §1 [S16]) — they cannot be migrated.
- **Email/phone format differences created separate profiles in Insider** (`insider-one.md` §1 [S5][S6]); the preset normalizes before resolving, which may merge rows that were separate people in Insider if they share a normalized email/phone. Open-Engage never auto-merges existing profiles on shared identifiers: a row whose identifiers match two different existing profiles is quarantined (`import_profile_identity_conflict`).

#### 4.7.4 What cannot be migrated

| Item | Reason | Alternative |
|---|---|---|
| Architect journeys, templates, Web Suite/InApp/App Templates, push/web push/WhatsApp | Vendor-specific; channels `OUT_OF_SCOPE_V1` | Re-author journeys via API |
| RFM and Predictive segments/scores | Insider-computed daily; v0.2 ML/RFM | none in v0.1 |
| Lookup Tables, product catalog, Smart Recommender | Vendor-specific; v0.2+ | none |
| Array-of-Objects attributes | Excluded from Insider panel exports (`insider-one.md` §1 [S16]) | none |
| Merge history / merged-away profiles | Merges irreversible; 10k-event cap (`insider-one.md` §1 [S7]) | none |
| Event history outside TTL or export quota | Retention/TTL (`insider-one.md` §2 [S14]) | Export sooner; raise Open-Engage retention before import |
| Ad audience sync (remarketing) | `OUT_OF_SCOPE_V1` | none |

#### 4.7.5 Complete preset YAMLs

**`presets/imports/insider_one/profiles.yaml`**:

```yaml
dsl_version: 1
name: insider-one-profiles
provider: insider_one

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.insider_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    legacy_uuid:
      from: "$.uuid"
      type: string
      transforms: [trim]
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    country:
      from: "$.country"
      type: string
      transforms: [trim, uppercase]
    last_seen_at:
      from: "$.upta"
      type: datetime
      transforms: ['parse_date("auto")']
  attributes_from:
    - from: "$"
      exclude:
        - insider_id
        - uuid
        - email
        - phone
        - first_name
        - last_name
        - country
        - upta
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

**`presets/imports/insider_one/events.yaml`**:

```yaml
dsl_version: 1
name: insider-one-events
provider: insider_one

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.insider_id"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
    on_unmapped: error
  occurred_at:
    from: "$.event_time"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["insider_id", "event_name", "event_time"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.insider_id", "$.event_name", "$.event_time"]
  namespace: "insider_one.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

Insider export examples (CSV):

```csv
insider_id,email,phone,uuid,first_name,last_name,country,upta,loyalty_tier
ins_01J882,ayse@example.com,+905551112233,8b6b6e1c-2f31-4a2e-9b0b-3f0b8b4b8e10,Ayse,Yilmaz,TR,2026-12-20T08:15:00Z,gold
ins_01J883,mehmet@example.com,,2f6f5d3a-6c4a-4d29-a5a1-9a0e3b3b9a21,Mehmet,Kaya,TR,2026-12-21T09:40:00Z,silver
```

```csv
insider_id,event_name,event_time,product_id,price
ins_01J882,order_completed,2026-12-27T10:05:00Z,sku_1,49.90
ins_01J883,product_viewed,2026-12-27T10:06:00Z,sku_2,19.50
```

---

### 4.8 dEngage

**Evidence file:** `docs/research/competitors/dengage.md` (cited as `dengage.md §n`).

#### 4.8.1 Expected export artifacts

| Artifact | Format | Expected fields | How obtained / constraints | Evidence |
|---|---|---|---|---|
| Contacts export (`master_contact`) | CSV (export order) | `contact_key` (mandatory), email, phone (`gsm`/`phone`), name and custom extension columns | Export max **7,168 MB** (~7 GB) per order; download links expire **24 h**; destinations FTP, S3, BigQuery, Redshift, Kafka, own web API, ad platforms. | `dengage.md` §2 [S3][S35] |
| Big Data table event export | CSV | `key` (= contact_key), `event_date`, plus event-specific columns; `key` and `event_date` are auto-populated by the SDK | `SendEvent` (`POST /api/web/event`) writes **only to Big Data tables**, not regular/sendable tables; body `accountId`, `eventTable`, `key`, `eventDetails`. Standard e-commerce tables: `page_view_events`, `shopping_cart_events`, `search_events`, `wishlist_events`. | `dengage.md` §2 [S20][S21][S22] |
| dEngage admin import (reference) | CSV/ZIP | — | Admin import **100 MB** max `.csv`/`.zip`; FTP **1 GB** (7 GB raw zipped); max **3 concurrent imports**; BulkUpsert **1,000 rows/request**; **30 rps/IP**; REST is IP-allowlisted by default (blocked until IPs added). | `dengage.md` §2 [S3][S4][S9][S36] |

**Column names.** Only `contact_key` is a documented mandatory key (`dengage.md` §1 [S10]); email/phone and extension column names are tenant-defined. The preset uses `email`, `gsm` (fallback `phone`), `first_name`, `last_name`; if your export uses different headers, rename the headers or edit the `from` paths — dry-run reports every unmapped header as a warning and every missing path as a row error.

#### 4.8.2 Canonical mapping table

| dEngage field | Open-Engage target | Transform | Notes |
|---|---|---|---|
| `contact_key` | profile identifier `external_id` | `trim` | Mandatory key of `master_contact` (`dengage.md` §1 [S10]) |
| `email` | profile identifier `email`; PII path | `trim`, `lowercase` | |
| `gsm` or `phone` | profile identifier `phone`; PII path | `trim` (coalesce `["$.gsm", "$.phone"]`) | E.164 validated by identity layer |
| `first_name`, `last_name` | attributes (PII) | `trim` | |
| other contact columns | attributes | `key_transform: snake_case` | `master_contact` extensions (`dengage.md` §1 [S2]) |
| events `key` | profile identifier `external_id` | `trim` | `key` column auto-populated by SDK (`dengage.md` §2 [S21]) |
| events `event_date` | event `occurred_at` | `auto` | `event_date` auto-populated by SDK |
| events table name | event `type` via `events.name.default` | — | One import job per Big Data table, e.g. `page_view` for `page_view_events` |
| other event columns | event `properties` | — | |

#### 4.8.3 Identity / event / profile quirks

- **Contacts and Devices are separate stores.** Only contacts (`master_contact`, keyed by `contact_key`) are migrated; anonymous devices are not (`dengage.md` §1 [S10]).
- **Event-triggered journey entry is not documented in dEngage** (`dengage.md` §1); importing events with `suppress_triggers: true` avoids any side effects regardless.
- **`event_date`** is a dEngage-managed column; if a table lacks it, set `events.occurred_at.from` to your timestamp column. Without a valid timestamp the row errors (`import_map_missing_field` / `import_map_date_parse_failed`).
- **Tags with TTL** (`changeTime`/`changeValue`/`removeTime`, `dengage.md` §1 [S12]) become plain attributes or static segments; TTL mutation semantics are not migrated.
- **Data Space N:N tables** (orders, products) are not migrated (`OUT_OF_SCOPE_V1` B2B objects; `dengage.md` §1 [S2][S5]).

#### 4.8.4 What cannot be migrated

| Item | Reason | Alternative |
|---|---|---|
| Flow Campaigns, templates, send settings | Vendor-specific | Re-author via API |
| Push tokens, in-app, on-site, WhatsApp, inbox, Web Push | `OUT_OF_SCOPE_V1` channels | none |
| Devices / anonymous device records | Device graph not migrated | none |
| Data Space relational tables (orders/products/custom sendable tables) | B2B objects v0.2 (`OUT_OF_SCOPE_V1`) | Keep in source DB; future v0.2 |
| Tag TTL behavior | No equivalent | Use attributes/static segments |
| Ad audience sync, conversion/revenue mapping, Live Activities | Vendor-specific / `OUT_OF_SCOPE_V1` | none |
| Export orders > 7 GB or links expired after 24 h | dEngage export limit (`dengage.md` §2 [S3][S35]) | Split the export into multiple orders |

#### 4.8.5 Complete preset YAMLs

**`presets/imports/dengage/contacts.yaml`**:

```yaml
dsl_version: 1
name: dengage-contacts
provider: dengage

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.contact_key"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: ["$.gsm", "$.phone"]
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
  attributes_from:
    - from: "$"
      exclude: [contact_key, email, gsm, phone, first_name, last_name]
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.gsm", "$.phone", "$.first_name", "$.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

**`presets/imports/dengage/events.yaml`** (one job per Big Data table; example for `page_view_events`):

```yaml
dsl_version: 1
name: dengage-events-page-view
provider: dengage

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.key"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    default: "page_view"
  occurred_at:
    from: "$.event_date"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["key", "event_date"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.key", "$.event_date"]
  namespace: "dengage.events.page_view"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

dEngage export examples (CSV):

```csv
contact_key,email,gsm,first_name,last_name,loyalty_tier
ck_501,can@example.com,+905551112233,Can,Sever,gold
ck_502,deniz@example.com,,Deniz,Aydin,silver
```

```csv
key,event_date,page_url,referrer
ck_501,2026-12-27T10:05:00Z,/pricing,direct
ck_502,2026-12-27T10:06:00Z,/blog,google
```

---

### 4.9 Customer.io

**Evidence file:** `docs/research/competitors/customer-io.md` (cited as `customer-io.md §n`).

#### 4.9.1 Expected export artifacts

| Artifact | Format | Expected fields | How obtained / constraints | Evidence |
|---|---|---|---|---|
| People export | CSV | `id`, `cio_id`, `email`, `phone`, `created_at`, attributes (`first_name`, `last_name`, ...) | App API (`api.customer.io/v1`, **10 req/s**, 429 + `Retry-After`) or workspace CSV export; Track/Pipelines are 32 KB/request, 500 KB/batch, and never 429. | `customer-io.md` §2.1 [S1] |
| Event export | NDJSON (converted from export / warehouse / reporting) | person identifier (`id`/`cio_id`/`email`), event `name`, event timestamp, event `data` object | Event dedupe in Customer.io is 30 days; ingress `messageId` dedupe 12–24 h; Pipelines `messageId` ≤191 chars; Track API `id` must be an uppercase ULID. | `customer-io.md` §2.1 [S8][S11] |

#### 4.9.2 Canonical mapping table

| Customer.io field | Open-Engage target | Transform | Notes |
|---|---|---|---|
| `id` (fallback `cio_id`) | profile identifier `external_id` | `trim` | Customer-supplied `id` ≤150 bytes; `cio_id` is immutable and formatted `cio_<value>` (`customer-io.md` §1 [S3][S6]) |
| `cio_id` | attribute `legacy_cio_id` | `trim` | Not used as Open-Engage ID when `id` exists |
| `email` | profile identifier `email`; PII path | `trim`, `lowercase` | Email is case-insensitive in Customer.io (`customer-io.md` §1 [S3]) |
| `phone` | profile identifier `phone`; PII path | `trim` | |
| `created_at` | attribute `source_created_at` | `parse_date("epoch_s")` | Customer.io `created_at` is **unix seconds only**; ms/ISO/RFC 2822 and values 0–100,000,000 or negative are rejected (`customer-io.md` §1 [S20]) |
| `first_name`, `last_name` | attributes (PII) | `trim` | max attribute value 1,000 bytes in Customer.io (`customer-io.md` §1 [S1]); Open-Engage default max_length 4,096 |
| other attributes | attributes | `key_transform: snake_case` | |
| events `person_id` | profile identifier `external_id` | `trim` | |
| events `event_name` | event `type` | — | ≤100 bytes in Customer.io (`customer-io.md` §1 [S1]); Open-Engage ≤100 chars |
| events `timestamp` | event `occurred_at` | `formats: ["epoch_s", "iso8601"]` | Customer.io native is unix seconds; Pipelines uses ISO-8601 (`customer-io.md` §1 [S20]; §2.3) |
| events `data.*` | event `properties.*` | — | Customer.io event data limit 100,000 bytes (`customer-io.md` §1 [S1]); Open-Engage default 32,768 bytes |

#### 4.9.3 Identity / event / profile quirks

- **`cio_id` is immutable and system-generated** (`cio_<value>`); `id` is customer-supplied and capped at 150 bytes (`customer-io.md` §1 [S3][S6][S1]). The preset prefers `id` and falls back to `cio_id`.
- **`created_at` is reserved and unix-seconds only** (`customer-io.md` §1 [S20]). `parse_date("epoch_s")` makes a millisecond value fail loudly (`import_map_date_parse_failed`) instead of silently assigning a far-future date (the failure mode documented for Customer.io's own segmentation) (`customer-io.md` §3 [S20]).
- **Merge is permanent** in Customer.io and merged events cannot trigger automations (`customer-io.md` §1 [S5][S6]); Open-Engage never merges non-deterministically.
- **Anonymous association** in Customer.io is 30 days for events, 72 h for automation triggering (`customer-io.md` §1 [S4][S7]); Open-Engage uses its own 30-day `anonymous_id` association (`00-SPEC-INDEX.md` §2).
- **Rate limits**: App API 10 req/s with 429 + `Retry-After`; Track/Pipelines never 429 (queues silently) (`customer-io.md` §2.1 [S1]). Not relevant to file upload (no provider calls in v0.1).

#### 4.9.4 What cannot be migrated

| Item | Reason | Alternative |
|---|---|---|
| Automations, broadcasts, triggers, experiments, journey attributes | Vendor-specific | Re-author via API |
| Templates, snippets, Liquid content | Different template engine | Re-create |
| Objects/relationships (B2B) | v0.2 (`OUT_OF_SCOPE_V1`) | none |
| Push/web push/in-app/inbox/WhatsApp/LINE/Slack channels, push tokens | `OUT_OF_SCOPE_V1` | none |
| Ad audience sync (Google/Meta), reporting webhook history | Vendor-specific / v0.2 | none |
| Delivery history, segments, workspace settings | Vendor-specific | Keep old workspace read-only during dual-run |
| Event history outside Customer.io retention/export availability | Flex default retention limits lookback (30 days for segment/workflow conditions, 30 days delivery/journey history) (`customer-io.md` §3 [S47]); exports via App API are rate-limited (10 req/s) | Export before decommission; raise Open-Engage retention before import |

#### 4.9.5 Complete preset YAMLs

**`presets/imports/customer_io/people.yaml`**:

```yaml
dsl_version: 1
name: customer-io-people
provider: customer_io

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: ["$.id", "$.cio_id"]
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    legacy_cio_id:
      from: "$.cio_id"
      type: string
      transforms: [trim]
    source_created_at:
      from: "$.created_at"
      type: datetime
      transforms: ['parse_date("epoch_s")']
  attributes_from:
    - from: "$"
      exclude: [id, cio_id, email, phone, first_name, last_name, created_at]
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

**`presets/imports/customer_io/events.yaml`**:

```yaml
dsl_version: 1
name: customer-io-events
provider: customer_io

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.person_id"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
  occurred_at:
    from: "$.timestamp"
    formats: ["epoch_s", "iso8601"]
  properties:
    from: "$.data"
    include: ["*"]
    exclude: []
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.person_id", "$.event_name", "$.timestamp"]
  namespace: "customer_io.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

Customer.io export examples:

```csv
id,cio_id,email,phone,created_at,first_name,last_name,plan
u_7001,cio_66a1b2c3,elif@example.com,+905551112233,1735689600,Elif,Kaya,pro
u_7002,cio_66a1b2c4,emre@example.com,,1735776000,Emre,Demir,free
```

```jsonl
{"person_id":"u_7001","event_name":"order_completed","timestamp":1798365900,"data":{"sku":"sku_1","price":49.9}}
{"person_id":"u_7002","event_name":"product_viewed","timestamp":"2026-12-27T10:06:00Z","data":{"sku":"sku_2","price":19.5}}
```

---

### 4.10 Salesforce Marketing Cloud

**Evidence file:** `docs/research/competitors/salesforce-marketing-cloud.md` (cited as `salesforce-marketing-cloud.md §n`). Marketing Cloud Engagement (classic) uses **Contact Key** (= Subscriber Key) as the identity key; Data Extensions are linked via Contact Builder (`salesforce-marketing-cloud.md` §1.1–§1.2 [32][47]).

#### 4.10.1 Expected export artifacts

| Artifact | Format | Expected fields | How obtained / constraints | Evidence |
|---|---|---|---|---|
| All Contacts / All Subscribers export | CSV | `Contact Key`, `Email Address`, `First Name`, `Last Name`, `Phone`, status columns | Contact Key maps to Subscriber Key; contacts must exist in All Contacts before Journey Builder admission. | `salesforce-marketing-cloud.md` §1.1–§1.2 [33][47] |
| Data Extension extract | CSV | `Contact Key` (or `Subscriber Key` column alias) + DE columns | Data Extensions linked in Contact Builder; root relationships deprecated — only Contact Key is the primary key; >1,000 rows per contact in linked DEs are not used for evaluation; 100M rows per DE full extract into Data 360. | `salesforce-marketing-cloud.md` §1.2 [32][1] |
| Event history | CSV | `Contact Key`, `Event Name` (or DE name), `Event Date`, properties | Export via Automation Studio Data Extract / Data Extension export, or the DE export file. | `salesforce-marketing-cloud.md` §1.2 |

**Column headers.** Standard Marketing Cloud exports use spaced headers such as `Contact Key`, `Email Address`, `First Name`, `Last Name`, `Subscriber Key`. The preset uses bracket paths (`$['Contact Key']`). `trim_headers: true` handles stray spaces. If your DE uses `Subscriber Key` instead of `Contact Key`, replace the path in the preset; dry-run reports missing paths as row errors.

#### 4.10.2 Canonical mapping table

| SFMC field | Open-Engage target | Transform | Notes |
|---|---|---|---|
| `Contact Key` | profile identifier `external_id` | `trim` | Maps to Subscriber Key; 18-digit Salesforce Contact ID is common (`salesforce-marketing-cloud.md` §5 CRM row [45]) |
| `Email Address` | profile identifier `email`; PII path | `trim`, `lowercase` | |
| `Phone` | profile identifier `phone`; PII path | `trim` | |
| `First Name`, `Last Name` | attributes (PII) | `trim` | |
| other DE columns | attributes | `key_transform: snake_case` | DE columns linked to Contact Key (`salesforce-marketing-cloud.md` §1.2 [32]) |
| events `Event Name` | event `type` | — | If your event DE has no event-name column, use `events.name.default` (e.g., a single DE per event type) |
| events `Event Date` | event `occurred_at` | `auto` | |
| events other columns | event `properties` | — | |

#### 4.10.3 Identity / event / profile quirks

- **No single customer object in the classic stack**: Contact Key, Subscriber Key, All Contacts, All Subscribers behave differently (`salesforce-marketing-cloud.md` §1.1 [60]). Use Contact Key as the only primary key (`salesforce-marketing-cloud.md` §1.2 [32]).
- **Data Extension relationship traps**: 1,000-row/contact evaluation cap; many-to-many linked DEs are not recommended for journeys (`salesforce-marketing-cloud.md` §1.2 [32]). Export the DE you actually use, joined by Contact Key.
- **Contacts must be in All Contacts** to be admitted to Journey Builder (`salesforce-marketing-cloud.md` §1.2 [33]); import contacts before events.
- **Extract size limits**: a DE full extract into Data 360 is capped at 100M rows (`salesforce-marketing-cloud.md` §1.2 [1]); split extracts if larger.
- **Marketing Cloud Engagement export CSVs can be very large**; remember the 2 GiB/default file limit and 10 GiB total job limit (§7.5) — split files with the same preset and import them as separate jobs (idempotent via `event_id`).

#### 4.10.4 What cannot be migrated

| Item | Reason | Alternative |
|---|---|---|
| Journey Builder journeys, entry modes, re-entry rules | Vendor-specific | Re-author via API |
| Email Studio templates, content blocks, AMPScript | Different template language | Re-create (minimal Liquid subset) |
| Automation Studio activities/schedules, Query Activities | Vendor-specific | Re-create with Open-Engage schedules |
| MobilePush, push tokens, in-app, Personalization/Interaction Studio | `OUT_OF_SCOPE_V1` channels | none |
| Einstein segments, Predictive Scoring, send-time optimization | v0.2+ | none |
| Data Extension cardinality/relationships (objects) | B2B v0.2 | Keep old system read-only |
| Delivery history, sends, tracking, ad audiences | Vendor-specific / v0.2 | none |
| Engagement/event history beyond the Data Extension extract cap or export window | 100M rows per DE full extract into Data 360 (`salesforce-marketing-cloud.md` §1.2 [1]) | Split extracts; raise Open-Engage retention before import |

#### 4.10.5 Complete preset YAMLs

**`presets/imports/salesforce_marketing_cloud/contacts.yaml`**:

```yaml
dsl_version: 1
name: salesforce-marketing-cloud-contacts
provider: salesforce_marketing_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Contact Key']"
      required: true
      transforms: [trim]
    - type: email
      from: "$['Email Address']"
      transforms: [trim, lowercase]
    - type: phone
      from: "$['Phone']"
      transforms: [trim]
  attributes:
    first_name:
      from: "$['First Name']"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$['Last Name']"
      type: string
      transforms: [trim]
      pii: true
  attributes_from:
    - from: "$"
      exclude:
        - Contact Key
        - Email Address
        - Phone
        - First Name
        - Last Name
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$['Email Address']", "$['Phone']", "$['First Name']", "$['Last Name']"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

**`presets/imports/salesforce_marketing_cloud/events.yaml`**:

```yaml
dsl_version: 1
name: salesforce-marketing-cloud-events
provider: salesforce_marketing_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Contact Key']"
      required: true
      transforms: [trim]
    - type: email
      from: "$['Email Address']"
      transforms: [trim, lowercase]
  attributes: {}
  pii_paths: ["$['Email Address']"]
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$['Event Name']"
  occurred_at:
    from: "$['Event Date']"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["Contact Key", "Email Address", "Event Name", "Event Date"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$['Contact Key']", "$['Event Name']", "$['Event Date']"]
  namespace: "salesforce_marketing_cloud.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

SFMC export examples (CSV):

```csv
Contact Key,Email Address,First Name,Last Name,Phone,Loyalty Tier
0035g00000AbC1234,selin@example.com,Selin,Arslan,+905551112233,gold
0035g00000AbC2345,kerem@example.com,Kerem,Yildiz,,silver
```

```csv
Contact Key,Event Name,Event Date,Email Address,Order Total
0035g00000AbC1234,order_completed,2026-12-27T10:05:00Z,selin@example.com,49.90
0035g00000AbC2345,product_viewed,2026-12-27T10:06:00Z,kerem@example.com,
```

---

### 4.11 Salesforce Data Cloud (Data 360)

**Evidence file:** `docs/research/competitors/salesforce-marketing-cloud.md` §1.3, §1.4, §2.1, §3.1. There is no separate `salesforce-data-cloud.md`; Data Cloud was renamed Data 360 on 14 Oct 2025 (`salesforce-marketing-cloud.md` Scope [6]).

#### 4.11.1 Expected export artifacts

| Artifact | Format | Expected fields | How obtained / constraints | Evidence |
|---|---|---|---|---|
| Unified profile export | CSV via an activation target to a file destination (S3, Azure Blob, SFTP, GCS) or exported from a Data Extension landing zone | `Unified Individual Id` + DMO fields (`Email`, `Phone`, `First Name`, `Last Name`, custom DMO fields) | Activation targets: MCE Data Extension, data warehouse/file (S3, Azure, SFTP, GCS), ad audience, Audience DMO, streaming/HSF. | `salesforce-marketing-cloud.md` §3.1 [14][15][53] |
| Unified profile via Query API | JSON rows from `POST /api/v3/query` (SQL, ADAPTIVE mode, returns `queryId`); profile endpoints `GET /api/v1/profile/{dataModelName}/{Id}` | DMO field API names | Convert to CSV/NDJSON before upload (v0.1 has no live pull connector, §1.3). | `salesforce-marketing-cloud.md` §2.1 [5] |
| Engagement events | CSV via activation/query | Unified Individual ID, event name, event timestamp, properties | Data 360 Bulk API (`/jobs/ingest`) accepts CSV ≤150 MB/file, ≤100 files/job, 20 jobs/hour, 5 concurrent; Streaming Ingestion API JSON ≤200 KB/request at 250 req/s. These are Salesforce-side limits that shape the export files. | `salesforce-marketing-cloud.md` §2.1 [1][4][5] |

**Field names are org-specific.** DMO field API names are defined by your Data Cloud data model. The preset uses human-readable headers (`Unified Individual Id`, `Email`, `Phone`, `First Name`, `Last Name`) `[UNVERIFIED]` as literal export headers (the teardown documents the DMO model, not these spellings) — rename your export headers or edit the `from` paths. Dry-run validates paths on the sample.

#### 4.11.2 Canonical mapping table

| Data Cloud export field | Open-Engage target | Transform | Notes |
|---|---|---|---|
| `Unified Individual Id` | profile identifier `external_id` | `trim` | Unified Individual is the identity-resolution output DMO (`salesforce-marketing-cloud.md` §1.3 [1]) |
| `Email` | profile identifier `email`; PII path | `trim`, `lowercase` | Contact Point Email in DMO |
| `Phone` | profile identifier `phone`; PII path | `trim` | Contact Point Phone in DMO |
| `First Name`, `Last Name` | attributes (PII) | `trim` | |
| other DMO fields | attributes | `key_transform: snake_case` | Up to 1,050 fields/800 per type in a DMO; source records >15 KB are skipped by Salesforce; max 50,000 source profiles unified per profile (`salesforce-marketing-cloud.md` §1.3 [1]) |
| engagement `Event Name` | event `type` | — | |
| engagement `Event Date` | event `occurred_at` | `auto` | |
| engagement other columns | event `properties` | — | |

#### 4.11.3 Identity / event / profile quirks

- **Data Cloud performs its own identity resolution** (exact/normalized/fuzzy match plus reconciliation; not an MDM; no golden records) (`salesforce-marketing-cloud.md` §1.1 [6], §1.4 [1][7]). The import takes the resulting `Unified Individual Id` as `external_id`; it does not re-derive Salesforce's ruleset.
- **Data 360 ruleset jobs run at most once/day in scheduled mode; streaming connectors process 1 h or 500 changes** (`salesforce-marketing-cloud.md` §1.4 [1][10]). Exported counts are a point-in-time snapshot.
- **Source record >15 KB is skipped** by Salesforce identity resolution; those people may be missing from the export (`salesforce-marketing-cloud.md` §1.3 [1]).
- **Separate id spaces:** Marketing Cloud Engagement's Contact Key and Data Cloud's Unified Individual ID are not interchangeable (`salesforce-marketing-cloud.md` §1.1). If a customer exists in both, import as separate jobs; if you want them to resolve to one profile, include a common email/phone identifier in both presets (they already do).
- **Event history lookback in Data Cloud exports** depends on the DMO/activation; older history may be missing.

#### 4.11.4 What cannot be migrated

| Item | Reason | Alternative |
|---|---|---|
| Identity resolution rulesets and reconciliation logic | Salesforce-specific; not MDM | Simplify to Open-Engage deterministic rules |
| Calculated insights, data graphs, streaming insights | Salesforce-specific | none |
| DMO/DLO object graph, relationships, data spaces | B2B/objects v0.2 | none |
| Activation targets / ad audiences / streaming DMO activation | `OUT_OF_SCOPE_V1` | none |
| Marketing Cloud Next flows, segments, templates, push/in-app | Vendor-specific / channels `OUT_OF_SCOPE_V1` | Re-author via API |
| Real-time layer (non-persisted) data | Not persisted at source | none |

#### 4.11.5 Complete preset YAMLs

**`presets/imports/salesforce_data_cloud/unified_profiles.yaml`**:

```yaml
dsl_version: 1
name: salesforce-data-cloud-unified-profiles
provider: salesforce_data_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Unified Individual Id']"
      required: true
      transforms: [trim]
    - type: email
      from: "$['Email']"
      transforms: [trim, lowercase]
    - type: phone
      from: "$['Phone']"
      transforms: [trim]
  attributes:
    first_name:
      from: "$['First Name']"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$['Last Name']"
      type: string
      transforms: [trim]
      pii: true
  attributes_from:
    - from: "$"
      exclude:
        - Unified Individual Id
        - Email
        - Phone
        - First Name
        - Last Name
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$['Email']", "$['Phone']", "$['First Name']", "$['Last Name']"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

**`presets/imports/salesforce_data_cloud/engagement.yaml`**:

```yaml
dsl_version: 1
name: salesforce-data-cloud-engagement
provider: salesforce_data_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Unified Individual Id']"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$['Event Name']"
  occurred_at:
    from: "$['Event Date']"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["Unified Individual Id", "Event Name", "Event Date"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$['Unified Individual Id']", "$['Event Name']", "$['Event Date']"]
  namespace: "salesforce_data_cloud.engagement"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

Data Cloud export examples (CSV):

```csv
Unified Individual Id,Email,Phone,First Name,Last Name,Lifetime Value
UI_9f8a7b6c,mert@example.com,+905551112233,Mert,Sahin,1200.50
UI_9f8a7b6d,deniz@example.com,,Deniz,Aydin,340.00
```

```csv
Unified Individual Id,Event Name,Event Date,Order Total
UI_9f8a7b6c,order_completed,2026-12-27T10:05:00Z,49.90
UI_9f8a7b6d,product_viewed,2026-12-27T10:06:00Z,
```

---

### 4.12 What cannot be migrated (global)

Regardless of provider:

| Item | Status | Reason | Alternative |
|---|---|---|---|
| Email/SMS templates, Liquid/AMPScript content | Not migrated | Vendor template engines differ; Open-Engage renders a documented minimal Liquid subset (`01-api-contracts.md`). | Re-create via `POST /v1/templates` |
| Journeys / automations / flows / canvases | Not migrated | Engine-specific graphs and triggers. | Re-author via `POST /v1/journeys` + `POST /v1/journeys/{journey_id}/validate` |
| Segment definitions | Not migrated | Vendor rule engines. | Re-author as Open-Engage rules; static lists via `POST /v1/segments/{segment_id}/members` |
| Push tokens, mobile push, web push, in-app, on-site, WhatsApp, inbox | `OUT_OF_SCOPE_V1` | Not v0.1 channels (`00-SPEC-INDEX.md` §3). | none |
| Consent/subscription state | Not migrated automatically | Requires channel × purpose mapping and legal sign-off; v0.1 consent is recorded via `POST /v1/profiles/{user_id}/consents`. Subscription flags can be stored as plain attributes. | Record consent via API after import |
| Send/delivery history, delivery events, campaign analytics, revenue attribution | Not migrated | Different send ledger; history stays in the source system. | Keep the old system read-only during dual-run |
| Ad-audience memberships | `OUT_OF_SCOPE_V1` | Ad sync is v0.2. | none |
| Historical events older than retention (default 30 days, 7–90 configurable) or beyond provider export limits | Not migrated | `events` retention + provider limits (Braze 90-day event fields, Insider TTL, SFMC 100M-row extract, dEngage 7 GB export / 24 h link). | Raise retention (max 90 d) before import; archive older exports outside Open-Engage |
| Vendor IDs (`braze_id`, `cio_id`, `insider_id`, `uuid`, `contact_key`, etc.) | Stored as attributes or used as the source `external_id` | Open-Engage assigns its own opaque `user_id`. | Keep legacy IDs as `legacy_*` attributes for traceability |
| Erased/deleted users | Blocked | Identity erasure tombstones block re-creation of erased identifiers. | none |
| B2B objects/relationships (Data Space, Customer.io Objects, Data Cloud graph) | `OUT_OF_SCOPE_V1` | v0.2 B2B; `group` stored as a plain event only. | none |
| Catalogs, lookup tables, feature flags, predictive/RFM scores, recommendations | Not migrated | v0.2+ / vendor-specific. | none |
| Assets/files/images | Not migrated | No asset store in v0.1. | none |

---

## 5. Mapping DSL v1

### 5.1 Document shape

- **Format:** YAML 1.2 (https://yaml.org/spec/1.2.2/) or JSON (a JSON document is valid YAML 1.2). The `mapping` multipart part is parsed as YAML 1.2; if the part has `Content-Type: application/json` it is parsed as JSON first. Max mapping size: 1 MiB. Example JSON form (abbreviated): `{"dsl_version": 1, "source": {"format": "csv"}, "profile": {"enabled": true, "identifiers": [{"type": "email", "from": "$.email"}]}, "events": {"enabled": false}}`.
- **Strictness:** unknown keys anywhere in the DSL are rejected (`import_dsl_unknown_field`). This is an admin endpoint rule consistent with `00-SPEC-INDEX.md` §5 ("unknown body fields on admin endpoints are rejected (422)").
- **Version field:** `dsl_version` is required and must be `1` (`import_dsl_unsupported_version` otherwise).
- **Preset = DSL file:** presets are plain DSL documents with `provider: <name>`. The importer itself is provider-agnostic.

Top-level keys:

| Key | Required | Type | Default | Notes |
|---|---|---|---|---|
| `dsl_version` | yes | integer | — | must be `1` |
| `name` | no | string 1–100 chars | `""` | used in reports/namespace |
| `provider` | no | enum: `generic`, `braze`, `insider_one`, `dengage`, `customer_io`, `salesforce_marketing_cloud`, `salesforce_data_cloud` | `generic` | metadata only; reported in job/audit; used as dedupe namespace default |
| `source` | yes | object | — | §5.1.1 |
| `profile` | no | object | `{enabled: false}` | §5.5 |
| `events` | no | object | `{enabled: false}` | §5.6 |
| `dedupe` | required if `events.enabled: true` | object | `{mode: hash, fields: ["$__file_sha256", "$__row_number"]}` | §5.7 |
| `chunking` | no | object | `{rows_per_batch: 500, rows_per_chunk: 5000, max_rows: 50000000}` | §5.8 |
| `error_handling` | no | object | `{on_error: quarantine, max_errors: 10000, max_error_rate: 0.05, quarantine_raw_truncate_bytes: 512}` | §5.9 |
| `parity` | no | object | `{sample_size: 100}` | §5.10 |

At least one of `profile.enabled` and `events.enabled` must be `true`, otherwise `import_dsl_missing_field` with `field: "profile.enabled|events.enabled"`.

#### 5.1.1 `source`

```yaml
source:
  format: csv            # required: csv | ndjson
  encoding: utf-8       # optional: only utf-8 accepted
  max_row_bytes: 262144 # optional: 1024..1048576, default 262144
  csv:                    # required when format: csv (object may be empty → defaults)
    delimiter: ","
    quote: "\""
    escape: null         # default = quote
    header: true
    columns: []          # required when header: false
    skip_rows: 0
    null_values: ["", "NULL", "null"]
    trim_headers: true
    strict_columns: false
  ndjson:                 # required when format: ndjson (object may be empty → defaults)
    max_line_bytes: 1048576  # max 5242880
    skip_blank_lines: true
```

### 5.2 Path syntax

A **value path** addresses a value inside a row (or event item) using a strict child-segment subset of JSONPath (RFC 9535, https://www.rfc-editor.org/rfc/rfc9535):

| Form | Example | Meaning |
|---|---|---|
| Root | `$` | The row object (CSV: header→string map; NDJSON: parsed object). In `events.mode: json_array` the event section's `$` is the array item; `profile` and `dedupe` `$` stay the outer row. |
| Dot child | `$.email`, `$.traits.first_name` | Object member; name must match `[A-Za-z_][A-Za-z0-9_]*`. Missing member → `null`. |
| Bracket child | `$['Contact Key']`, `$["Email Address"]` | Any object member; `\'` and `\\` escapes inside single quotes. Required for keys with spaces/punctuation. |
| Array index | `$.events[0].name` | 0-based array index; out of range → `null`. |
| Row variables | `$__file_index`, `$__file_name`, `$__file_sha256`, `$__row_number`, `$__byte_offset`, `$__item_index` | Built-in values (§5.2.1). |

**Not supported** (DSL error `import_dsl_invalid_path`): wildcards `*`, recursive descent `..`, filters `[?(...)]`, slices `[0:2]`, unions `[0,1]`, quoted names with double quotes in dot notation, relative paths without `$`. Property `include`/`exclude` globs use only `*` (matches any sequence of characters).

#### 5.2.1 Built-in row variables

| Variable | Type | Value |
|---|---|---|
| `$__file_index` | integer | 0-based file index |
| `$__file_name` | string | Original uploaded filename (sanitized) |
| `$__file_sha256` | string | Lowercase hex SHA-256 of the file bytes |
| `$__row_number` | integer | 1-based data row number (header and blank lines excluded) |
| `$__byte_offset` | integer | 0-based byte offset of the record start |
| `$__item_index` | integer | 0-based index of the item in `events.mode: json_array`; only valid in event-section paths and dedupe fields |

### 5.3 Transforms

`transforms` is an ordered list; each entry is a string `name` or `name(arg1, arg2)` with JSON-literal arguments (e.g., `parse_date("auto")`, `default(false)`, `concat(" ")`), or an object `{name: <name>, args: [...]}`. Transforms are applied left to right after path resolution and before type coercion (§5.4).

**Multi-path input:** `from` may be a string path or an array of 1–8 paths.
- Default multi-path behavior is **coalesce**: the first non-null, non-empty-string value (in array order) is used.
- If `concat` is in `transforms`, all non-null values from the `from` array are joined with the separator (nulls skipped, empty strings kept, separator between kept values). Example: `from: ["$.first_name", "$.last_name"]`, `transforms: ['trim', 'concat(" ")']` → `"Jane Doe"`.
- `default(<literal>)` replaces `null` or `""` with `<literal>`. A `default` key on the attribute/event property spec (outside `transforms`) is applied after transforms with the same semantics.

| Transform | Args | Semantics | Failure code |
|---|---|---|---|
| `trim` | none | Strip leading/trailing Unicode whitespace; requires a string. | `import_map_transform_failed` |
| `lowercase` | none | Unicode lowercase; requires a string. | `import_map_transform_failed` |
| `uppercase` | none | Unicode uppercase; requires a string. | `import_map_transform_failed` |
| `parse_date` | `format`: `iso8601` \| `rfc2822` \| `epoch_s` \| `epoch_ms` \| `epoch_us` \| `strptime` \| `auto`; optional `pattern` (required for `strptime`) | Returns an RFC 3339 UTC timestamp string; numeric epoch formats accept both JSON numbers and numeric strings. `iso8601` accepts RFC 3339 (https://www.rfc-editor.org/rfc/rfc3339) with `Z` or numeric offset and normalizes to UTC `Z`; a bare `YYYY-MM-DD` date is accepted as midnight UTC. `auto` tries `iso8601`, then numeric magnitude in this order: ≥ `100000000000000` (1e14) → `epoch_us`; else ≥ `100000000000` (1e11) → `epoch_ms`; else `epoch_s` (so `1766841600` is epoch seconds and `1766841600000` is epoch milliseconds). `strptime` pattern tokens: `%Y %m %d %H %M %S %f %z %Z %s`; timestamps without a zone are interpreted as UTC (v0.1 has no tenant timezone setting in the import DSL). Rejects dates that do not exist (e.g., Feb 30) and fractional seconds beyond microseconds. | `import_map_date_parse_failed` |
| `parse_number` | none | Strict decimal: optional `+`/`-`, digits, optional `.` fraction, optional `e[+-]digits`; surrounding whitespace trimmed; rejects thousands separators, `NaN`, `Infinity`, hex. Result is a JSON number (float64). | `import_map_number_parse_failed` |
| `parse_int` | none | Strict integer: `^[+-]?[0-9]+$` after trim; rejects decimals. Result is a JSON integer (int64, range −2^63..2^63−1). | `import_map_number_parse_failed` |
| `parse_bool` | none | Case-insensitive set: `true`, `false`, `1`, `0`, `yes`, `no`, `y`, `n`, `on`, `off`; trims whitespace. Anything else fails. | `import_map_bool_parse_failed` |
| `concat` | `separator` (string, default `""`) | Joins all non-null values from the multi-path `from` array (see above). | `import_map_transform_failed` |
| `default` | `literal` (JSON scalar/object/array) | Replaces `null` or `""` with `literal`. Never fails. | — |
| `prefix` | `text` (string) | Prepends `text` to a non-null string. | `import_map_transform_failed` |
| `suffix` | `text` (string) | Appends `text` to a non-null string. | `import_map_transform_failed` |
| `parse_json` | none | Parses a JSON string into a JSON value (object/array/scalar); input string ≤ 262,144 bytes. Used for CSV cells that contain JSON (e.g., `properties` or `attributes` columns). | `import_map_transform_failed` |
| `hash_sha256` | none | Lowercase hex SHA-256 of the UTF-8 string form of the value. | `import_map_transform_failed` |
| `regex_replace` | `pattern` (RE2 syntax), `replacement` (string) | Replaces all matches. Pattern ≤256 chars, replacement ≤256 chars; invalid pattern is rejected at DSL validation (`import_dsl_invalid_value`). | `import_map_transform_failed` |

A null input value short-circuits all transforms except `default` (i.e., `trim` on `null` returns `null`, not an error). This lets optional fields stay absent.

### 5.4 Type coercion

After transforms, the value is coerced to the spec's `type` (default `string`).

| Type | Accepted input | Output | Failure code |
|---|---|---|---|
| `string` | string; number/bool converted to canonical string (`true`/`false` lowercase); null stays null (unless `default`). Arrays/objects fail. | string ≤ `max_length` (default 4,096 chars, max 65,536) | `import_map_type_coercion_failed`; value longer than `max_length` → `import_map_value_too_long` |
| `number` | JSON number or numeric string accepted by `parse_number` | float64 | `import_map_number_parse_failed` |
| `int` | JSON integer or integer string accepted by `parse_int` | int64 | `import_map_number_parse_failed` |
| `bool` | JSON boolean or string in the `parse_bool` set | boolean | `import_map_bool_parse_failed` |
| `datetime` | RFC 3339 timestamp string (typically the output of `parse_date`); numeric is rejected | RFC 3339 UTC string | `import_map_date_parse_failed` |
| `json` | any JSON value (object/array/scalar); a JSON string is parsed when `parse_json` is in `transforms` | JSON value; serialized size ≤ `max_length` (default 4,096 bytes) | `import_map_value_too_long` |

### 5.5 Profile mapping

```yaml
profile:
  enabled: true                      # default true when the profile block exists
  identifiers:                       # required when enabled: 1..8 entries
    - type: email                    # email | phone | external_id | anonymous_id
      from: "$.email"                # required: path
      required: false                 # default false (see below)
      transforms: [trim, lowercase]  # optional
      default: null                  # optional literal
  attributes:                        # optional map target_name -> spec (max 200 including attributes_from keys)
    first_name:
      from: "$.first_name"          # required: path or 1..8 paths
      type: string                   # string | number | int | bool | datetime | json (default string)
      transforms: [trim]
      default: null
      max_length: 4096
      pii: false                      # true → PiiVault
      write_null: false               # default false: null/absent result does not overwrite existing attribute
  attributes_from:                  # optional: spread object keys into attributes (0..10 entries)
    - from: "$.custom_attributes"   # required path; "$" allowed for wide CSV rows
      exclude: []
      rename: {}
      key_transform: snake_case      # snake_case | none (default none)
      pii: []                         # source keys whose values are PII
      max_length: 4096
  pii_paths: ["$.email"]           # optional extra redaction paths
  on_error: quarantine              # optional override of error_handling.on_error
```

Identifier semantics:

- An identifier entry with a `null` result is not emitted.
- `required: true` and null → row error `import_map_missing_field` (`field: profile.identifiers[i]`).
- At least one identifier must resolve per row, otherwise row error `import_row_missing_identifier`.
- An identifier with a non-null value that fails normalization/validation → row error `import_row_invalid_identifier` (the row is not written; no partial profile).
- If identifiers resolve to **two different existing profiles**, the identity layer quarantines the conflict (never auto-merges on shared identifiers): row error `import_profile_identity_conflict`, counted in `profiles_quarantined` and `rows_errored`.
- If an identifier belongs to an erased/deleted profile (erasure tombstone), the row errors with `import_row_identifier_erased`.
- Updates are merge-style: `null`/absent attribute results do not overwrite existing values unless `write_null: true`; `write_null: true` writes an explicit null.

`attributes_from` key handling:

- The `from` value must be a JSON object; non-object → row error `import_map_type_coercion_failed`.
- Each key is renamed via `rename[source_key]` if present; then `key_transform` is applied (`none` = unchanged; `snake_case` = Unicode lowercase, every maximal run of characters outside `[a-z0-9]` replaced by `_`, leading/trailing `_` stripped, leading digit prefixed with `_`).
- Resulting key must match `^[a-z][a-z0-9_]{0,63}$` and must not be a reserved name (`user_id`, `anonymous_id`, `created_at`, `updated_at`, `merged_into`, `deleted_at`); otherwise row error `import_map_reserved_attribute` (or `import_map_transform_failed` for invalid key chars after `none`).
- Keys in `exclude` are dropped. Keys in `pii` are written via `PiiVault`.

### 5.6 Event mapping

```yaml
events:
  enabled: true                       # default true when the block exists
  mode: row                           # row | json_array
  array_path: "$.custom_events"     # required when mode: json_array (outer row path)
  name:
    from: "$.event_name"             # optional if default is set
    map:                               # optional exact map from source name -> target event type
      Purchase: order_completed
    default: null                     # optional target event type when `from` is null / no match
    on_unmapped: error               # error | skip (default error)
  filter:
    include: ["*"]                   # globs on the (pre-map) source event name; default ["*"]
    exclude: ["internal_*"]          # default []
  occurred_at:
    from: "$.event_at"               # required
    formats: ["auto"]                # auto | iso8601 | rfc2822 | epoch_s | epoch_ms | epoch_us | strptime
    pattern: null                     # required if formats includes strptime
  properties:
    from: "$"                        # path to the object whose keys become properties (default $: row root in row mode, item root in json_array mode)
    include: ["*"]                   # source keys/globs to keep; default ["*"]
    exclude: []                       # source keys to drop
    rename: {}                        # source key -> target property name
    map:                               # explicit per-property mapping (wins over include/rename on key collision)
      price:
        from: "$.price"
        type: number
        transforms: [parse_number]
        default: null
    max_bytes: 32768                 # max serialized JSON size of properties; default 32768, max 262144
  on_error: quarantine               # optional override
```

Event name resolution order for each row/item:

1. Resolve `name.from` (pre-map source name; `null` if absent).
2. Apply `filter.include` / `filter.exclude` globs to the **pre-map source name** (if the name is null, filters do not apply and step 3 decides).
3. If pre-map name is non-null: if `name.map` has an exact key → target name = mapped value; else if `name.map` is non-empty and no match → if `name.on_unmapped: skip` then `events_filtered++`, else row error `import_row_event_name_not_allowed`. If `name.map` is empty/absent, the source name itself is the target.
4. If pre-map name is null: if `name.default` is non-null → target = default; else row error `import_row_missing_event_name`.
5. Target must match `^[a-z][a-z0-9_]{0,99}$` → else row error `import_row_event_name_invalid`.

Filter `include`/`exclude` evaluation: exclude wins over include. A name matches a glob if the whole string matches with `*` matching any sequence (including empty).

`occurred_at`:

- Required per event; null → `import_map_missing_field` (`field: events.occurred_at`).
- Parsed by `formats` in order (see `parse_date` semantics).
- Future skew > 300 s ("now" = batch transaction `now()`) → `invalid_timestamp`.
- Earlier than the current retention cutoff (`now() - OPENENGAGE_RAW_RETENTION_DAYS`) → `event_out_of_retention`. Default retention is **30 days** (7–90 configurable, `00-SPEC-INDEX.md` §1; `02-schema-notes.md` §3.2). Retention is deployment-level (single-org); there is no per-job/per-tenant override.

Properties:

- Source object at `properties.from` (row mode: row root by default; `json_array` mode: item root by default).
- Start from the source object; keep keys matching `include` and not matching `exclude`; rename per `rename`; add/replace keys from `map` (each resolved/transformed/coerced). Result must serialize to ≤ `max_bytes` bytes of compact JSON, else row error `import_row_properties_too_large`.
- **PII safety rule (DSL validation):** in `events.mode: row` when `properties.from` is `$` and `include` contains `"*"`, every top-level identifier path and every `pii: true` attribute path of the form `$.<key>` or `$['<key>']` must appear in `properties.exclude`; otherwise `import_dsl_pii_in_properties` (422). This prevents raw email/phone from being copied into event properties by default.
- `events.mode: json_array`: for each item of the array at `events.array_path` (a JSON array; not an array → row error `import_map_type_coercion_failed`), the event section (`name`, `occurred_at`, `properties`) resolves with `$` = item. Items are processed in array order; `$__item_index` is available. If the array is empty → `events_filtered++` (row still writes the profile).

### 5.7 Dedupe / event_id derivation

```yaml
dedupe:
  mode: hash                           # hash | source_id | none (default hash)
  from: "$.messageId"                 # required for source_id
  fields: ["$__file_sha256", "$__row_number"]  # required for hash: 1..8 paths (may include $__item_index for json_array)
  namespace: "braze.events"          # default: provider if provider != generic else "import"
  allow_non_idempotent: false        # must be true for mode: none
```

Derivation:

1. **`mode: source_id`**: resolve `from` to a string value `v` (null → row error `import_map_missing_field`; length > 100 chars → row error `import_map_value_too_long`, matching `events.events.message_id` CHECK ≤100). The string `v` is also written to `events.events.message_id` / `events.ingest_dedupe.message_id`. If `v` is a canonical UUID (`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`), `event_id = lowercase(v)`. Otherwise fall through to the hash derivation with `material = "oe-import-event-v1\n" + namespace + "\n" + v`.
2. **`mode: hash`**: resolve all `fields`. Each value is serialized canonically (`canonical(v)`: strings as UTF-8, numbers in shortest decimal form, booleans `true`/`false`, null `null`, objects/arrays as compact JSON with sorted keys). `material = "oe-import-event-v1\n" + namespace + "\n" + join("\n", canonical values)`.
3. Compute `h = SHA-256(UTF-8(material))` (FIPS 180-4, https://csrc.nist.gov/pubs/fips/180-4/upd1/final).
4. Build a UUIDv7 (RFC 9562, https://www.rfc-editor.org/rfc/rfc9562) from `occurred_at` and `h`:
   - bytes 0–5 = 48-bit big-endian Unix epoch milliseconds of `occurred_at` (floor);
   - byte 6 = `0x70 | (h[6] & 0x0f)`;
   - byte 7 = `h[7]`;
   - byte 8 = `0x80 | (h[8] & 0x3f)`;
   - bytes 9–15 = `h[9..15]`; format as lowercase `8-4-4-4-12`.
   This is the same UUIDv7 layout produced by PostgreSQL 18's `uuidv7()` (timestamp + version 7 + variant 10; https://www.postgresql.org/docs/18/functions-uuid.html), but deterministic.
5. **`mode: none`** (requires `allow_non_idempotent: true`): `event_id = uuidv7()` generated at runtime; reruns will duplicate events. Default is idempotent.

Idempotency is enforced in two places during the batch transaction: `events.ingest_dedupe` PK `(event_id)` with `ON CONFLICT DO NOTHING` (default 24 h dedupe window; `01-api-contracts.md` §1.6, `02-database-schema.sql` `ingest_dedupe.expires_at`) and the `events` PK `(occurred_at, event_id)` (retained for the event retention period). If `ingest_dedupe` insert conflicts OR the event row already exists, the row counts `events_duplicate` and no new event is written.

Worked example (for the sample CSV in §14.1): `namespace = "csv-profiles-and-events"`, `fields = [$__file_sha256, $__row_number]`, file sha256 `20dd760e...` → row 1 event_id = `01a2b6f5-ece0-722a-875c-3a55f0049aba`, row 2 = `01a2b6f6-d740-7f39-9237-ff8c3ae5d366`, row 4 = `01a2b6f8-ac00-7da6-be58-9b7c7edb86ef`, row 8 = `01a2b6fb-6b20-7685-beee-11e99f9a8d0b`.

### 5.8 Chunking

```yaml
chunking:
  rows_per_batch: 500     # rows per DB transaction; 50..500 when events.enabled, else 1..500
  rows_per_chunk: 5000    # rows per worker claim unit (lease renewal + cancel check); max 50000; >= rows_per_batch
  max_rows: 50000000      # hard cap per job; exceeding fails the job (import_error_threshold_exceeded)
```

- **Micro-batching is mandatory** (`00-SPEC-INDEX.md` §7): when events are enabled, `rows_per_batch` < 50 is a DSL error `import_dsl_invalid_chunk_size`. Default 500.
- `rows_per_chunk` controls how many rows a worker reads before renewing its `delivery.jobs` lease and checking pause/cancel; checkpointing happens per batch, not per chunk (§7.3).
- `max_rows` is overridden by `options.max_rows` only downward (`min(dsl, options)`).

### 5.9 Error handling

```yaml
error_handling:
  on_error: quarantine            # skip | quarantine | fail (default quarantine)
  max_errors: 10000               # 0 = unlimited
  max_error_rate: 0.05            # 0 = disabled; trigger when rows_read > 0 and rows_errored / rows_read > max_error_rate
  quarantine_raw_truncate_bytes: 512  # 64..4096, default 512
```

| `on_error` | Row with error | Job behaviour |
|---|---|---|
| `skip` | Row not written; `rows_errored++`; no DLQ row | Continue |
| `quarantine` | Row not written; `rows_errored++`; DLQ row inserted in the same batch transaction | Continue |
| `fail` | Current batch transaction is rolled back (no partial batch); job state → `failed`; `last_error = {code, message, file_index, row_number, byte_offset, at}` (no raw values); checkpoint stays at last committed batch | Stop |

Thresholds (checked after each committed batch): if `max_errors > 0 and rows_errored > max_errors`, or if `max_error_rate > 0 and rows_read > 0 and rows_errored / rows_read > max_error_rate` → job state `failed`, `last_error.code = "import_error_threshold_exceeded"`. Rows committed before the failing batch stay committed and the checkpoint reflects them; `resume` continues from the checkpoint (operator can raise thresholds by submitting a new job; a failed job's DSL is immutable).

Dry-run applies the same rules to the sample: `dry_run_passed` is `false` if the sample triggers either threshold or if any sample row's `on_error: fail` fires.

### 5.10 Parity section

```yaml
parity:
  sample_size: 100                # 1..1000, default 100
  max_error_rate: 0.5             # optional; default = error_handling.max_error_rate
  expected:                       # optional source-side counts (e.g., from source UI)
    rows: 8
    profiles: null
    events: 4
  max_sample_missing: 0           # default 0
```

### 5.11 Validation rules and DSL error codes

All DSL errors are returned at `POST /v1/imports` with HTTP **422** and the RFC 9457 body; `errors[]` entries use `field` as the dotted DSL path (e.g., `events.properties.include`, `profile.identifiers[0].type`).

| Code | HTTP | Trigger |
|---|---|---|
| `import_mapping_required` | 422 | No `mapping` multipart part |
| `import_dsl_invalid` | 422 | YAML/JSON parse failure; non-object root; duplicate YAML keys |
| `import_dsl_unsupported_version` | 422 | `dsl_version` missing or ≠ 1 |
| `import_dsl_missing_field` | 422 | Required field missing (e.g., `source.format`, `events.mode`, `events.array_path`, `events.name.from` without `default`, `dedupe.from`, `profile.identifiers` when enabled, neither profile nor events enabled) |
| `import_dsl_unknown_field` | 422 | Unknown key at any level |
| `import_dsl_invalid_value` | 422 | Wrong type/enum/range; duplicate CSV headers; empty header; invalid provider; invalid glob; invalid regex; invalid `strptime` pattern; `default` event name not matching snake_case; invalid `parity.sample_size` |
| `import_dsl_unknown_transform` | 422 | Transform name not in §5.3 |
| `import_dsl_invalid_path` | 422 | Path syntax violates §5.2 |
| `import_dsl_reserved_attribute` | 422 | Static attribute target name is reserved or violates `^[a-z][a-z0-9_]{0,63}$` |
| `import_dsl_invalid_identifier_type` | 422 | Identifier `type` not in `email`, `phone`, `external_id`, `anonymous_id` |
| `import_dsl_pii_in_properties` | 422 | `events.mode: row`, `properties.from: $`, `properties.include` contains `"*"` and an identifier/PII top-level key is not in `properties.exclude` |
| `import_dsl_invalid_chunk_size` | 422 | `rows_per_batch` out of range or < 50 while events enabled; `rows_per_chunk < rows_per_batch`; `max_rows < 1` |
| `import_dsl_unknown_provider` | 422 | `provider` not in the enum |
| `import_options_unknown_field` | 422 | Unknown key in the `options` JSON part |
| `import_options_conflict` | 422 | `options.backfill: true` together with `options.suppress_triggers: false` |

### 5.12 Complete generic CSV DSL (reference)

This is the exact mapping used by the worked example in §14 (byte-for-byte; `mapping_sha256 = 2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b`):

```yaml
dsl_version: 1
name: csv-profiles-and-events
provider: generic

source:
  format: csv
  encoding: utf-8
  max_row_bytes: 262144
  csv:
    delimiter: ","
    quote: "\""
    header: true
    skip_rows: 0
    null_values: ["", "NULL", "null"]
    trim_headers: true
    strict_columns: false

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.external_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    country:
      from: "$.country"
      type: string
      transforms: [trim, uppercase]
    source_created_at:
      from: "$.signup_at"
      type: datetime
      transforms: ['parse_date("iso8601")']
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name"]

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
    map:
      order_completed: order_completed
      product_viewed: product_viewed
    on_unmapped: error
  filter:
    include: ["*"]
    exclude: ["internal_*"]
  occurred_at:
    from: "$.event_at"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["sku"]
    exclude: []
    rename: {}
    map:
      price:
        from: "$.price"
        type: number
        transforms: [parse_number]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$__file_sha256", "$__row_number"]
  namespace: "csv-profiles-and-events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.5
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
  expected:
    rows: 8
    events: 4
```

> Note: the example sets `error_handling.max_error_rate: 0.5` because the 8-row sample contains 3 deliberate bad rows; the production default in the DSL is `0.05` (§5.9).

### 5.13 Complete NDJSON Segment-compatible track preset

`presets/imports/generic/ndjson_track.yaml`:

```yaml
dsl_version: 1
name: ndjson-segment-track
provider: generic

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.userId"
      transforms: [trim]
    - type: anonymous_id
      from: "$.anonymousId"
      transforms: [trim]
    - type: email
      from: "$.traits.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.traits.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.traits.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.traits.last_name"
      type: string
      transforms: [trim]
      pii: true
  pii_paths: ["$.traits.email", "$.traits.phone", "$.traits.first_name", "$.traits.last_name"]
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event"
  occurred_at:
    from: "$.timestamp"
    formats: ["auto"]
  properties:
    from: "$.properties"
    include: ["*"]
    exclude: []
  on_error: quarantine

dedupe:
  mode: source_id
  from: "$.messageId"
  namespace: "segment.ndjson"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
```

Example NDJSON input:

```jsonl
{"type":"track","event":"product_viewed","userId":"cust_1001","anonymousId":"anon_abc","messageId":"msg_01JQ9Z8K7M3T2V1W0X9Y8Z7A6B","timestamp":"2026-12-27T10:05:00Z","properties":{"sku":"sku_1","price":49.9}}
{"type":"track","event":"order_completed","userId":"cust_1001","messageId":"msg_01JQ9Z8K7M3T2V1W0X9Y8Z7A6C","timestamp":"2026-12-27T10:06:00Z","properties":{"order_id":"o_1","total":49.9}}
```

For identify envelopes (`{"type":"identify","userId":"cust_1001","traits":{...},"timestamp":"..."}`), use `presets/imports/generic/ndjson_identify.yaml` (profile mapping from `$.userId`, `$.traits.*`, `events.enabled: false`).

---

## 6. Ingest path during import

### 6.1 Decision: dedicated internal import path (not HTTP `/v1/batch`)

**Decision:** The import worker calls the same in-process domain use cases as the ingest API (`IngestService`/`IdentityService`/`EventStore`/`PiiVault`) in a single process. It **does not** call `POST /v1/batch` over HTTP.

**Justification:**

1. **Backfill safety needs a flag the public wire should not have.** Historical imports must suppress journey triggers (`suppress_triggers: true` default). The public Segment-compatible ingest payload is permissive about extra fields but has no supported "backfill" flag, and exposing one would let any SDK client silently bypass journeys. The flag belongs to the administrative import job (`options.suppress_triggers`, `options.backfill`), not the ingest wire.
2. **Atomic checkpoint + data requires control of the transaction.** The import unit of work is: map rows → insert `ingest_dedupe`/`events`/profile writes → insert DLQ rows → increment counters → update `app.import_files.byte_offset`/`row_number` → commit. That must be one transaction per batch.
3. **Micro-batching is mandatory.** The import groups `rows_per_batch` rows (default 500, min 50) per transaction (`00-SPEC-INDEX.md` §7: "mandatory micro-batching ≥50 events/tx"), independent of HTTP `/v1/batch`'s 32 KB/request and 500 KB/batch, max 2,500 events/batch limits (Segment HTTP API limits cited in `03-stack-simplification.md` §3.4 / §7.2).
4. **Import must not be throttled or silently queued by live-ingest quotas.** `/v1/batch` is subject to ingest quota counters and returns 429 + `Retry-After` (`00-SPEC-INDEX.md` §2.1). An operator-run import is paced by its own `imports.max_rows_per_second` limit and is not part of the live event quota; it records `events_imported` in usage.
5. **No divergence:** both paths share the exact validation functions and the deterministic identity resolution, so an event imported and an event sent through `/v1/batch` with the same `event_id` collide on the same dedupe key.

### 6.2 Transaction and batching semantics

For each batch of up to `rows_per_batch` rows (minimum 50 when events are enabled; default 500):

1. **Parse & map** (outside SQL):
   - Parse the record (CSV / NDJSON). Row-level parse errors → error row.
   - Resolve profile identifiers/attributes; resolve event name/filter/timestamp/properties; compute `event_id` (§5.7).
   - Validate identifiers and event fields with the same validators as `POST /v1/batch` (§6.3).
   - Classify row outcome: `ok` (profile and/or event; may be `events_filtered`), `skipped` (no writes because filtered), or `errored`.
2. **Open one transaction** (`BEGIN`):
   - Ensure `events` partitions exist for all `occurred_at` days in the batch (`ensure_partitions()` from the worker maintenance routine; daily partitions by default, `PARTITION BY RANGE (occurred_at)`).
   - For each `ok` row, in file order:
     - Profile upsert through the identity service (same transaction): resolve identifiers, enforce value-limit/blocked placeholders/erasure tombstones, write `profiles` + `identifiers`, encrypt `pii: true` attributes via `PiiVault`, record `merge_log` only for deterministic anonymous→known merges. Increment `profiles_created` / `profiles_matched` / `profiles_merged` accordingly.
     - Event (if not filtered). The event insert sets `events.events.source = 'import'` (`02-database-schema.sql`: `events.events.source CHECK IN ('http','batch','sdk','import')`); `user_id` is the opaque text ID assigned by the identity service (conventionally `usr_<uuidv7>`); `message_id` is the resolved source message ID (≤100 chars, from `dedupe.mode: source_id` when present) and `anonymous_id` is the row's resolved `anonymous_id` identifier (if any):
       ```sql
       -- one statement per batch; ON CONFLICT covers both PK and the partial unique message_id index
       INSERT INTO events.ingest_dedupe (event_id, message_id, received_at)
       VALUES ($1, $2, now()), ...
       ON CONFLICT DO NOTHING
       RETURNING event_id;
       ```
       For the returned (new) event IDs:
       ```sql
       INSERT INTO events.events
         (occurred_at, event_id, user_id, type, received_at,
          properties, message_id, anonymous_id, source)
       VALUES (..., 'import'), ...
       ON CONFLICT (occurred_at, event_id) DO NOTHING;
       ```
       Then `events_ingested++` for rows whose event row was inserted; `events_duplicate++` for rows whose `event_id` already existed (dedupe PK, dedupe `message_id` unique index, or event PK).
     - If `suppress_triggers = false`: call `JourneyRuntime.OnEvent` (same as live ingest) and emit any outbound webhook/journey signals in the same transaction. If `suppress_triggers = true`: **skip** `JourneyRuntime.OnEvent`, skip journey signals, skip outbound webhook events. In both cases upsert `segment_dirty_users` for the resolved `user_id` (segments converge asynchronously).
   - Insert DLQ rows for `errored` rows when `on_error = quarantine` into `app.import_errors` (`ON CONFLICT (import_id, file_index, row_number, error_code) DO NOTHING`).
   - Upsert `usage_counters` for `events_imported` / `profiles_imported`.
   - Update `app.import_files` checkpoint (`byte_offset`, `row_number`, `rows_read`, `state`) and `app.import_jobs` counters, `errors_by_code`, `sample_rows` (first `parity.sample_size` ok rows with `{file_index, byte_offset, row_number, user_id, event_id}`), `updated_at = clock_timestamp()`, guarded by `AND state = 'running'`. If **0 rows** updated → `ROLLBACK` and stop (job was paused/cancelled).
   - Renew the `delivery.jobs` lease: `UPDATE delivery.jobs SET lease_until = clock_timestamp() + make_interval(secs => $lease_seconds) WHERE job_id = $job_id AND lease_id = $lease_id AND status = 'processing'`. If **0 rows** updated → `ROLLBACK` and stop (fenced by another worker or the lease is gone).
3. **COMMIT.** An acknowledged row is one that was committed with its checkpoint. A crash before commit rolls back both the data and the checkpoint and the row is reprocessed on resume (idempotent via `event_id`).

**Why not `COPY ... ON_ERROR`:** PostgreSQL 18's `COPY FROM` supports `ON_ERROR ignore` with `REJECT_LIMIT` and `LOG_VERBOSITY verbose`, but it only emits `NOTICE` messages per rejected row, not durable per-row errors with row numbers and redacted raw rows (https://www.postgresql.org/docs/18/sql-copy.html; Context7 `/websites/postgresql` `sql-copy.html`). The importer therefore validates and records errors in application code; it may use `COPY` into a temp staging table inside the batch transaction for throughput, but the observable contract (per-row error records, atomic checkpoint, one transaction per batch) is fixed here. Job progress is derived from committed checkpoints (`bytes_processed`), not from `pg_stat_progress_copy` (which only reports the in-flight `COPY` backend, https://www.postgresql.org/docs/18/progress-reporting.html).

### 6.3 Event validation (same as `/v1/batch`)

| Rule | Value | Error code |
|---|---|---|
| Event type | required, snake_case, `^[a-z][a-z0-9_]{0,99}$`, ≤100 chars (`00-SPEC-INDEX.md` §4) | `import_row_missing_event_name`, `import_row_event_name_invalid` |
| `occurred_at` | required, parseable; not > 300 s in the future; not before retention cutoff | `import_map_missing_field`, `import_map_date_parse_failed`, `invalid_timestamp`, `event_out_of_retention` |
| `properties` | JSON object; ≤ 32,768 bytes default (max 262,144) | `import_row_properties_too_large` |
| `event_id` | UUID (v7 generated/derived) | `import_dsl_invalid_value` |
| Identity | at least one identifier resolves; no invalid identifier; no erased identifier; no cross-profile conflict | `import_row_missing_identifier`, `import_row_invalid_identifier`, `import_row_identifier_erased`, `import_profile_identity_conflict` |
| Properties permissive by default | Properties are stored without a deployment JSON Schema unless strict schema is enabled for the event type (`events.event_schemas.mode = 'strict'`; deployment schema is opt-in per `05-MVP-AND-ROADMAP-V2.md` §1.1). If strict schema is enabled and fails, the row errors with `schema_violation` (`01-api-contracts.md` §2.3; details in `01-api-contracts.md`) and is recorded in DLQ. | `schema_violation` |

### 6.4 Side-effect suppression (`backfill` and `suppress_triggers`)

Options on the job (`options` part, §8.1):

| Option | Default | Effect |
|---|---|---|
| `backfill` | `true` | Marks the job as historical data. Requires `suppress_triggers: true` (otherwise 422 `import_options_conflict`). |
| `suppress_triggers` | `true` | When `true`: never call `JourneyRuntime.OnEvent`; never insert `journey_signals`; never enqueue outbound webhook events or delivery jobs for journey entry/segment triggers. `segment_dirty_users` is still upserted so segments re-evaluate asynchronously. Journey entry for imported events is impossible. |

With `suppress_triggers: false` (allowed only with `backfill: false`): imported events flow through the same journey event matching as live ingest. Any resulting sends remain governed by `SendPolicyGate` (suppression → consent → global cross-journey cap → per-channel cap → quiet hours hold/reschedule with jitter + re-check → provider 429 handling) and webhook destinations by `ActivationPolicyGate` (consent + suppression + erasure only); the import does not bypass either gate. The audit log records the explicit choice.

The import path **never writes** `journeys.journey_runs`, `journey_waiters`, `journey_signals`, `delivery.send_ledger`, or message delivery jobs (`delivery.jobs.kind IN ('delivery.send','delivery.webhook')`) itself: with `suppress_triggers: true` none are created; with `suppress_triggers: false` they are created only by the normal journey runtime, which keeps the deterministic `message_id = hash(run_id, node_id, journey_version)` and the one-logical-send guarantee (`00-SPEC-INDEX.md` §4; `FINAL-ACTION-PLAN.md` §3.7 I3). The only `delivery.jobs` row the import creates is its own `kind = 'import.batch'` worker job.


### 6.5 Quotas, rate limits, pacing

- The `/v1/imports` **control-plane** endpoints use the standard admin API rate limits (`429` + `Retry-After` + `X-RateLimit-*`, `00-SPEC-INDEX.md` §4).
- The **import worker** does not consume the live ingest rate-limit buckets (`rate_limited` / `quota_exceeded`, `01-api-contracts.md` §1.7) and never fails mid-run due to them. It is paced to at most `imports.max_rows_per_second` (default **2,000 rows/s**, configurable 100–10,000) by sleeping between batches when the average exceeds it, protecting the live envelope (1K eps, `00-SPEC-INDEX.md` §7).
- Usage: each committed batch increments `app.usage_counters` for `imports.events_imported` and `imports.profiles_imported` (`GET /v1/usage` extension fields `events_imported` and `profiles_imported`; see §16 for the 01 `UsageResponse` addition). Imports do not count against live ingest request-rate limits. Monthly event quota reporting remains truthful (the ingested-events counter is updated), but an operator-initiated import is not aborted by `quota_exceeded`; if a deployment wants a hard cap, it uses `chunking.max_rows` / `options.max_rows`.

### 6.6 Identity/profile semantics during import

- **No probabilistic matching.** Deterministic identifiers only (`00-SPEC-INDEX.md` §2.2).
- **Value limit = 1 default**, blocked placeholder values, 30-day `anonymous_id` association (`00-SPEC-INDEX.md` §2.2).
- **Conflicts quarantine, never auto-merge.** A row whose identifiers point to different existing profiles is not written; it becomes `import_profile_identity_conflict` and increments `profiles_quarantined`.
- **Unmerge scope.** If the import causes a deterministic anonymous→known association, `merge_log` records it; unmerge follows the global rule (most recent deterministic merge only, ≤30 days, refuses if either profile erased, does not reverse sends; `FINAL-ACTION-PLAN.md` D24/I4).
- **Erasure:** erased identifiers are blocked by the identity layer (`import_row_identifier_erased`); imports cannot resurrect an erased profile.
- **PII:** attributes with `pii: true` are stored via `PiiVault` (per-user DEK wrapped by the external/env master key; key-destruction ledger outside the backup set; `FINAL-ACTION-PLAN.md` I6/C10). Raw identifier values are never written into DLQ/logs/reports (§13.3).

### 6.7 Streaming importer hardening (bounded memory, deterministic order)

The importer is a bounded-memory streaming path; peak RSS must not grow with file size (only with one batch, §7.5 limits). Numbers marked `[ESTIMATE]` are starting values to be confirmed by the load test.

| Control | Rule |
|---|---|
| Chunked reader | Files are read through a streaming reader in fixed-size chunks (`imports.read_chunk_bytes`, default 65,536 B `[ESTIMATE]`); a record is assembled incrementally and discarded if it exceeds the row cap. The whole file, whole batch beyond `rows_per_batch`, and whole parsed JSON document for a file are never held in memory. Uploads stream to disk (§13.4); processing streams from disk. |
| Max row / line size | CSV `max_row_bytes` default 262,144 B, max 1,048,576 B; NDJSON `max_line_bytes` default 1,048,576 B, max 5,242,880 B (§4.2–§4.3). Over-cap record → `import_row_too_large`; parser discards to the next record boundary at the byte level and continues (never re-reads the file). |
| Max file / job size | Per file `imports.max_file_bytes` (2 GiB default), per job `imports.max_total_bytes_per_job` (10 GiB), `imports.max_files_per_job` (20), `imports.max_rows_per_job` (50,000,000) (§7.5). Exceeding at upload → `413 payload_too_large`; exceeding while processing → job `failed` (`import_error_threshold_exceeded`). |
| Decompression | v0.1 accepts **plain CSV/NDJSON only**; archive/compressed uploads (zip/gzip) are rejected `415 unsupported_media_type` — the decompression-bomb surface is closed by not decompressing. (`dengage.md` §2 documents ZIP/admin-import sizes at the source vendor; that is not an Open-Engage intake format.) If compression is ever added, decompressed bytes must be capped at `imports.max_total_bytes_per_job` and counted against it before any row is parsed `[ESTIMATE]`. |
| Deterministic mapping order | Per row, evaluation order is fixed: (1) identifiers in DSL declaration order, (2) named `profile.attributes` in DSL declaration order, (3) `attributes_from` expansions with source keys sorted ascending (byte-wise), (4) event name, `occurred_at`, filter, then properties (`include`/`exclude` applied in declaration order; resulting object serialized with sorted keys for the size check). Column/header order never affects output order. `dedupe` fields are hashed in declaration order (§5.7). |
| Batch / transaction shape | Internal import path only (not HTTP `/v1/batch`, §6.1): `rows_per_batch` **50..500** rows per transaction (default 500), one transaction per batch containing data + DLQ rows + counters + checkpoint + lease renewal (§6.2). `rows_per_chunk` (worker claim unit, ≤50,000) renews the lease/checks cancel between batches; it is **not** a transaction boundary. |
| Checkpoints | `app.import_files.byte_offset` (first byte of next unread record) and `row_number` (last committed data row) are written in the **same transaction** as the batch (§7.3). No checkpoint advances past uncommitted data; no committed batch lacks its checkpoint. |
| Resume | After crash/kill/lease loss, resume re-reads from the committed `byte_offset`/`row_number`, re-verifies each file SHA-256 first (`import_file_checksum_mismatch` on drift), and reprocesses only uncommitted rows. Deterministic `event_id` (SHA-256 over source identity, §5.7) makes any re-read idempotent (`events_duplicate`). |
| Poison-row quarantine | A row that fails parsing/mapping/validation/conflict is quarantined atomically (no partial profile/event write for that row) per `on_error` (§5.9, §10): `quarantine` → DLQ row + `rows_errored++`; `skip` → counted, no DLQ row; `fail` → whole batch rolls back, job `failed`. Quarantined rows are never retried by `resume` (§10.5). |
| DLQ format | `app.import_errors` rows (§10.1): `import_id, file_index, file_name, row_number, byte_offset, error_code, message, field, raw_row, raw_row_truncated, dry_run, created_at`. `raw_row` has every identifier/PII path value replaced with `[REDACTED]` and is truncated to `quarantine_raw_truncate_bytes` (default 512 B, UTF-8 boundary). Messages never contain PII-path values. |
| Parity | On completion: row accounting, per-file accounting, error-rate threshold, event accounting, `expected.*` when set, sampled-row re-verification, and identifier-hash comparison (§11). Parity failure does not roll back committed data; it sets `parity_status='fail'`, audits `import.parity_failed`, and the CLI exits 1. |

**Failure table (concrete behaviour):**

| Failure | Behaviour | Code / state |
|---|---|---|
| Malformed row (bad CSV quoting, invalid UTF-8, invalid/non-object NDJSON, `strict_columns` mismatch) | Row quarantined per `on_error`; parser resyncs at next record boundary (byte offset tracked by the streaming parser); job continues unless `fail`/threshold | `import_row_malformed` (DLQ) |
| Over-size row/line | Record bytes discarded to next boundary; row quarantined | `import_row_too_large` (DLQ) |
| Mid-batch crash / kill (`SIGKILL`, OOM, host loss) | Open transaction rolls back (data + DLQ + counters + checkpoint together); lease expires; sweeper requeues; resume at last committed `byte_offset` | `import_batch_failed` → automatic retry (≤5 attempts) |
| Duplicate file in one job (same SHA-256 twice in `file` parts) | Rejected at upload creation: second part is not staged | `422 invalid_payload` (`errors[].code=import_duplicate_file`) |
| Duplicate file in a later job | Allowed; deterministic `event_id` dedupes (`events_duplicate`, profiles matched) | completes; parity re-evaluates (§11.6) |
| Wrong delimiter / encoding (e.g. `;`-delimited uploaded as `,`, Latin-1 bytes) | Header/column validation in dry-run reports unmapped columns (warnings) and missing paths; data rows error per row (`import_row_malformed` for invalid UTF-8, `import_map_missing_field` / type failures otherwise); error-rate threshold fails the job rather than silently importing garbage | `import_row_malformed`, `import_map_missing_field`; job `failed` on threshold |
| Huge file (exceeds per-file/total caps at upload) | Upload aborted, partial staged files deleted, no job row committed | `413 payload_too_large` (`import_file_too_large` / `import_total_size_exceeded`) |
| Disk full while staging or committing | Upload: partial files deleted, `507`-class storage failure surfaced as `500 internal_error` with `detail` naming `disk_full` (no job created). Processing: batch transaction fails, checkpoint does not advance, job `failed` after retries; operator frees space and `resume` continues from checkpoint. Files are `fsync`ed before the job row commits, so a committed job never references a half-written file. | `import_batch_failed`; resume after freeing space |
| Concurrent imports | Single-instance caps (§7.4): >2 active imports or >4 running workers → creation/resume rejected. The `'imports:single'` advisory lock serializes the count check. | `409 import_concurrent_limit_reached` |
| Cancel during a batch | Cancel sets `state='cancelled'`; the in-flight batch either commits atomically (then worker stops) or the guarded checkpoint UPDATE returns 0 rows → batch rolls back. Committed batches remain (cancel is not a purge; §12.3 purge is the deletion path). | `200` ImportJob (`state=cancelled`) |

---

## 7. Job model, state machine and checkpoints

### 7.1 Tables and queueing

Two mechanisms, one queue:

- **`delivery.jobs`** (existing, `00-SPEC-INDEX.md` §6; DDL in `02-database-schema.sql` §7) is the only execution queue. One row per active import job with `kind = 'import.batch'` (the vocabulary in `02-database-schema.sql` `delivery.jobs.kind`), `payload = {"import_id": "<uuid>"}`, `dedupe_key = NULL`, `max_attempts = 5`, `due_at = clock_timestamp()`, `status = 'pending'`. Claiming uses `FOR UPDATE SKIP LOCKED` and sets `status = 'processing'` with `lease_id` + `lease_until` fencing; retries use exponential backoff `least(1 hour, 4^attempt seconds) ± 10% jitter`; completed rows are deleted after 7 days and `dead` (DLQ) after 14 days (`02-schema-notes.md` §3.2).
- **`app.import_jobs`**, **`app.import_files`**, **`app.import_errors`** hold durable state, checkpoints, counters and the DLQ.

> **v0.1 addition to `00-SPEC-INDEX.md` §6:** these three tables are not in the §6 list. They are proposed under schema `app` because they are administrative resources. If `docs/specs/02-database-schema.sql` places them in another schema or renames columns, that DDL is authoritative; the logical fields below are the contract. See §16 (Open questions).

```sql
-- Proposed v0.1 additions (merge into docs/specs/02-database-schema.sql)
CREATE TABLE app.import_jobs (
    import_id             uuid PRIMARY KEY DEFAULT uuidv7(),
    idempotency_key       text,
    state                   text NOT NULL DEFAULT 'pending'
                            CHECK (state IN ('pending','running','paused','completed','failed','cancelled')),
    dry_run                 boolean NOT NULL DEFAULT true,
    dry_run_id             uuid REFERENCES app.import_jobs(import_id) ON DELETE SET NULL,
    dry_run_passed         boolean,
    source_type           text NOT NULL CHECK (source_type IN ('csv','ndjson')),
    provider                text NOT NULL DEFAULT 'generic',
    dsl_version            integer NOT NULL CHECK (dsl_version = 1),
    mapping                 jsonb NOT NULL,
    mapping_sha256        text NOT NULL,
    input_fingerprint     text NOT NULL,
    options                 jsonb NOT NULL DEFAULT '{}'::jsonb,
    backfill                boolean NOT NULL DEFAULT true,
    suppress_triggers     boolean NOT NULL DEFAULT true,
    file_count              integer NOT NULL,
    total_bytes             bigint NOT NULL,
    rows_read               bigint NOT NULL DEFAULT 0,
    rows_ok                 bigint NOT NULL DEFAULT 0,
    rows_skipped            bigint NOT NULL DEFAULT 0,
    rows_errored            bigint NOT NULL DEFAULT 0,
    events_filtered        bigint NOT NULL DEFAULT 0,
    profiles_created       bigint NOT NULL DEFAULT 0,
    profiles_matched       bigint NOT NULL DEFAULT 0,
    profiles_merged        bigint NOT NULL DEFAULT 0,
    profiles_quarantined   bigint NOT NULL DEFAULT 0,
    events_ingested        bigint NOT NULL DEFAULT 0,
    events_duplicate       bigint NOT NULL DEFAULT 0,
    bytes_processed        bigint NOT NULL DEFAULT 0,
    errors_by_code         jsonb NOT NULL DEFAULT '{}'::jsonb,
    parity_status          text DEFAULT 'pending' CHECK (parity_status IN ('pending','pass','fail')),
    sample_rows            jsonb NOT NULL DEFAULT '[]'::jsonb,
    report                  jsonb,
    warnings                 jsonb NOT NULL DEFAULT '[]'::jsonb,
    last_error              jsonb,
    queue_job_id           uuid,
    attempt                  integer NOT NULL DEFAULT 0,
    created_by              text,
    created_at              timestamptz NOT NULL DEFAULT now(),
    started_at              timestamptz,
    updated_at              timestamptz NOT NULL DEFAULT now(),
    completed_at            timestamptz
);

CREATE UNIQUE INDEX import_jobs_idempotency_uidx
    ON app.import_jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE INDEX import_jobs_created_idx
    ON app.import_jobs (created_at DESC, import_id);
CREATE INDEX import_jobs_active_idx
    ON app.import_jobs (created_at) WHERE state IN ('pending','running');

CREATE TABLE app.import_files (
    import_id    uuid NOT NULL REFERENCES app.import_jobs(import_id) ON DELETE CASCADE,
    file_index   integer NOT NULL CHECK (file_index >= 0),
    file_name    text NOT NULL,
    storage_path text NOT NULL,
    size_bytes   bigint NOT NULL,
    sha256       text NOT NULL,
    byte_offset  bigint NOT NULL DEFAULT 0,
    row_number   bigint NOT NULL DEFAULT 0,
    rows_read    bigint NOT NULL DEFAULT 0,
    state        text NOT NULL DEFAULT 'pending'
                 CHECK (state IN ('pending','running','completed','failed')),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (import_id, file_index)
);

CREATE TABLE app.import_errors (
    error_id            uuid PRIMARY KEY DEFAULT uuidv7(),
    import_id          uuid NOT NULL REFERENCES app.import_jobs(import_id) ON DELETE CASCADE,
    file_index         integer NOT NULL,
    file_name          text NOT NULL,
    row_number         bigint NOT NULL,
    byte_offset        bigint NOT NULL,
    error_code         text NOT NULL,
    message            text NOT NULL,
    field              text,
    raw_row            text,
    raw_row_truncated boolean NOT NULL DEFAULT false,
    dry_run            boolean NOT NULL DEFAULT false,
    created_at         timestamptz NOT NULL DEFAULT now(),
    UNIQUE (import_id, file_index, row_number, error_code)
);

CREATE INDEX import_errors_import_idx
    ON app.import_errors (import_id, created_at, error_id);
```

Queue row inserted in the same transaction as the `app.import_jobs` insert:

```json
{
  "kind": "import.batch",
  "payload": {"import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12"},
  "max_attempts": 5,
  "due_at": "2026-12-28T11:00:00Z"
}
```

### 7.2 State machine

States (`app.import_jobs.state`): `pending`, `running`, `paused`, `completed`, `failed`, `cancelled`. The queue row in `delivery.jobs` uses its own `status` vocabulary (`pending`, `processing`, `completed`, `failed`, `dead`; `02-database-schema.sql` §7).

| From | To | Trigger | Actor | Guard / effect |
|---|---|---|---|---|
| (new) | `pending` | `POST /v1/imports` | API | Insert `app.import_jobs` + `delivery.jobs` row `kind='import.batch'` (`status='pending'`) in one transaction |
| `pending` | `running` | worker claims the `delivery.jobs` row (`status` → `processing`) | worker | `UPDATE app.import_jobs SET state='running', started_at = COALESCE(started_at, now()), attempt = attempt + 1, updated_at = clock_timestamp() WHERE import_id=$1 AND state='pending'` |
| `running` | `running` | crash / lease expiry → sweeper requeues the delivery job → worker re-claims | worker | Attempt increments; resumes from checkpoint; max 5 attempts |
| `running` | `paused` | `POST /v1/imports/{import_id}/pause` | API | API sets `state='paused'`; the worker observes it at the next batch boundary via the guarded UPDATE returning 0 rows → rollback and stop |
| `running` | `completed` | last file checkpoint = EOF and parity report written | worker | `state='completed'`, `completed_at`, `parity_status`; delivery job completed |
| `running` | `failed` | `on_error: fail`, error threshold exceeded, checksum mismatch, attempts exhausted | worker | `state='failed'`, `last_error`, `completed_at`; delivery job `failed`/`dead` |
| `running` | `cancelled` | `POST /v1/imports/{import_id}/cancel` | API | API sets `state='cancelled'`, `completed_at`; worker stops at next batch boundary |
| `pending` | `paused` | `POST .../pause` | API | |
| `pending` | `cancelled` | `POST .../cancel` | API | |
| `paused` | `pending` | `POST .../resume` | API | Insert a new `delivery.jobs` row (`kind='import.batch'`, `status='pending'`, fresh attempts); checkpoint unchanged |
| `failed` | `pending` | `POST .../resume` | API | Same; file checksums are re-verified by the worker before processing |
| `cancelled` | — | terminal | — | `resume` returns 409 `import_invalid_state` |
| `completed` | — | terminal | — | |

The worker checks the `app.import_jobs.state` and the `delivery.jobs` lease on every batch inside the data transaction, so pause/cancel take effect after at most one in-flight batch (which commits atomically), and a fenced worker can never commit after losing its lease. When a worker stops because the job became `paused` or `cancelled`, it marks the current `delivery.jobs` row `completed` with `result = {"outcome":"paused"}` or `{"outcome":"cancelled"}`; `resume` inserts a new `delivery.jobs` row. The guarded completion SQL for `delivery.jobs` is `UPDATE delivery.jobs SET ... WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'`; 0 rows means the result is discarded (`03-stack-simplification.md` §3.6).

### 7.3 Checkpoint and crash recovery

- Checkpoint is per file: `app.import_files.byte_offset` (start byte of the next unread record) and `row_number` (last committed data row).
- Files are processed in `file_index` order. Within a file the worker reads from `byte_offset`. When a file reaches EOF, its `state` becomes `completed` and processing continues with the next file.
- Checkpoint updates happen in the same transaction as the data batch; no data is committed without its checkpoint, and no checkpoint advances past uncommitted data.
- On resume/failover, the new worker re-verifies the SHA-256 of each file against `app.import_files.sha256` before reading; a mismatch fails the job with `import_file_checksum_mismatch`.
- Row numbers continue across resume: `row_number` is absolute in the file (not per-run), so DLQ row numbers are stable across resumes.
- Rows already committed are not re-read after resume. If an operator reruns the same files in a **new** job, idempotency (§5.7) turns them into `events_duplicate` and profile matches.

### 7.4 Concurrency, attempts and retries

- **Concurrent import limit (single instance):** `imports.max_concurrent_imports = 2` active jobs (`state IN ('pending','running')`), `imports.max_concurrent_workers = 4` simultaneously running import workers — the same numbers formerly split per tenant/global, now instance-wide because there is one org. Creation/resume acquires `pg_advisory_xact_lock(hashtextextended('imports:single', 0))` (the literal constant `'imports:single'`; no tenant key is derived) (PostgreSQL advisory locks, https://www.postgresql.org/docs/18/functions-admin.html) before counting; over limit → `409 import_concurrent_limit_reached`.
- Paused jobs do not count toward concurrency; resuming checks the limit again.
- **Retries:** `delivery.jobs.max_attempts = 5` for `import.batch`. On transient failure (DB unavailable, worker killed) the lease expires and the sweeper requeues with exponential backoff `least(1 hour, 4^attempt seconds)` ± 10% jitter (`02-database-schema.sql` `delivery.jobs` comment; `03-stack-simplification.md` §3.6). After `max_attempts` the job becomes `failed` with `last_error.code = "import_worker_attempts_exhausted"` and the queue row goes to DLQ (`dead`).
- Retried attempts never double-apply rows because the checkpoint only advances on commit and `event_id` is deterministic.

### 7.5 Limits registry (`GET /v1/limits` → key `imports`)

| Limit key | Default | Range |
|---|---|---|
| `imports.max_file_bytes` | 2147483648 (2 GiB) | configurable |
| `imports.max_files_per_job` | 20 | configurable |
| `imports.max_total_bytes_per_job` | 10737418240 (10 GiB) | configurable |
| `imports.max_rows_per_job` | 50000000 | configurable |
| `imports.max_concurrent_imports` | 2 | 1–10 |
| `imports.max_concurrent_workers` | 4 | 1–32 |
| `imports.max_rows_per_second` | 2000 | 100–10000 |
| `imports.dry_run_sample_rows_default` | 1000 | — |
| `imports.dry_run_sample_rows_max` | 10000 | — |
| `imports.dry_run_validity_hours` | 24 | 1–168 |
| `imports.file_retention_days` | 7 | >= 1 |
| `imports.dry_run_file_retention_hours` | 24 | >= 1 |
| `imports.job_retention_days` | 90 | >= 1 |
| `imports.error_retention_days` | 30 | >= 1 |
| `imports.mapping_max_bytes` | 1048576 | — |
| `imports.max_error_export_rows` | 5000000 | — |
| `imports.rows_per_batch_default` | 500 | 50–500 |
| `imports.rows_per_chunk_default` | 5000 | 50–50000 |

All active values are returned by `GET /v1/limits` (`00-SPEC-INDEX.md` §2.10) and are referenced as `limits.imports.*` in code and tests (`02-PROBLEMS-AND-SOLUTIONS.md` P12 limits registry).

Environment configuration (deployment-level; follows the `04-security-and-reliability.md` env table style):

| Env var | Default | Meaning |
|---|---|---|
| `OPENENGAGE_IMPORT_DIR` | `/var/lib/openengage/imports` | Local-disk root for uploaded source files, checksums and report files (created `0700`) |
| `OPENENGAGE_IMPORT_UPLOAD_TIMEOUT_SECONDS` | `3600` | Streaming multipart upload timeout (exempt from the 30 s admin-write handler timeout; §13.4) |
| `OPENENGAGE_IMPORT_DRY_RUN_FILE_RETENTION_HOURS` | `24` | Dry-run staging/report file retention |
| `OPENENGAGE_IMPORT_FILE_RETENTION_DAYS` | `7` | Run staging/report file retention |
| `OPENENGAGE_IMPORT_ERROR_RETENTION_DAYS` | `30` | DLQ row retention |
| `OPENENGAGE_IMPORT_JOB_RETENTION_DAYS` | `90` | Import job row retention |
| `OPENENGAGE_IMPORT_MAX_FILE_BYTES` | `2147483648` | Per-file size cap (2 GiB) |
| `OPENENGAGE_IMPORT_MAX_TOTAL_BYTES_PER_JOB` | `10737418240` | Per-job total cap (10 GiB) |
| `OPENENGAGE_IMPORT_MAX_CONCURRENT_IMPORTS` | `2` | Active import jobs (single instance) |
| `OPENENGAGE_IMPORT_MAX_CONCURRENT_WORKERS` | `4` | Running import workers |
| `OPENENGAGE_IMPORT_MAX_ROWS_PER_SECOND` | `2000` | Import worker pacing |
| `OPENENGAGE_IMPORT_VALIDITY_HOURS` | `24` | Dry-run validity window before a run |

### 7.6 Progress, ETA, metrics and logs

- Progress fields are computed on read (§3.2): `percent_complete`, `rows_per_second`, `eta_seconds`, plus raw counters.
- **Metrics** (Prometheus text at `/metrics`, `00-SPEC-INDEX.md` §1):
  - `openengage_import_jobs_total{source_type,provider,dry_run,result}` (result = `completed|failed|cancelled`)
  - `openengage_import_rows_total{outcome}` (outcome = `ok|skipped|errored`)
  - `openengage_import_events_total{outcome}` (outcome = `ingested|duplicate|filtered`)
  - `openengage_import_profiles_total{outcome}` (outcome = `created|matched|merged|quarantined`)
  - `openengage_import_bytes_total`
  - `openengage_import_errors_total{code}`
  - `openengage_import_active_jobs`
  - `openengage_import_duration_seconds` (histogram)
  - `openengage_import_parity_checks_total{status}`
- **Structured JSON logs** contain `import_id`, `file_index`, `row_number`, `error_code`, `dry_run`, `state`, counters; never raw row content, email, phone or attribute values (§13.3).

---

## 8. API surface (v0.1 additions to `00-SPEC-INDEX.md` §5)

These endpoints are **v0.1 additions** to `00-SPEC-INDEX.md` §5 (new "Import" area). They follow `01-api-contracts.md` conventions: `Authorization: Bearer <api_key>`, RFC 9457 errors (`https://docs.openengage.dev/problems/<code>`, `instance: urn:openengage:request:<request_id>`), cursor pagination `{data, next_cursor}`, snake_case JSON, `Idempotency-Key` on mutating endpoints (§1.6), `429` + `X-RateLimit-*`/`Retry-After` (§1.7).

**Scopes (exactly five API-key scopes exist):** `import:manage` for `POST /v1/imports` and pause/resume/cancel; `read` for all `GET` endpoints (list, detail, errors, errors/export, report). Missing scope → `403 insufficient_scope`; console-role denial → `403 forbidden`. No `read`/`import:manage` scope exists (see §16 for the 01/02 alignment fix).

| Method & path | Purpose | Required scope |
|---|---|---|
| `POST /v1/imports` | Create a dry-run or run import job (multipart upload) | `import:manage` |
| `GET /v1/imports` | List import jobs | `read` |
| `GET /v1/imports/{import_id}` | Get job detail, progress, counters | `read` |
| `POST /v1/imports/{import_id}/pause` | Pause a pending/running job | `import:manage` |
| `POST /v1/imports/{import_id}/resume` | Resume a paused/failed job from checkpoint | `import:manage` |
| `POST /v1/imports/{import_id}/cancel` | Cancel a pending/running/paused job | `import:manage` |
| `GET /v1/imports/{import_id}/errors` | Paginated DLQ rows | `read` |
| `GET /v1/imports/{import_id}/errors/export` | Download error report (`format=csv` or `format=jsonl`) | `read` |
| `GET /v1/imports/{import_id}/report` | Dry-run report or parity report (JSON) | `read` |

### 8.1 `POST /v1/imports`

**Content-Type:** `multipart/form-data` only. Any other content type → `415` with code `unsupported_media_type`.

Multipart parts:

| Part | Required | Content | Notes |
|---|---|---|---|
| `mapping` | yes | text (YAML 1.2 or JSON) | DSL v1 (§5); max `imports.mapping_max_bytes` (1 MiB) |
| `options` | no | JSON object | default `{}` — see below; unknown keys → 422 `import_options_unknown_field` |
| `file` | yes (1..N) | binary | repeatable; order defines `file_index`; optional part header `X-Content-SHA256: <64 hex>` verified on upload |

`options` object:

| Field | Type | Default | Notes |
|---|---|---|---|
| `dry_run` | boolean | `true` | `true` = dry-run job; `false` = real run (requires `dry_run_id`) |
| `dry_run_id` | uuid | — | Required when `dry_run` is `false`; must be a completed dry-run over the same `input_fingerprint`, completed within `imports.dry_run_validity_hours` (24 h), with `dry_run_passed: true` unless `allow_errors: true` |
| `allow_errors` | boolean | `false` | Allows a real run when the dry-run did not pass |
| `backfill` | boolean | `true` | Historical-data flag. Must be `true` unless `suppress_triggers` is `false`; `backfill: true` + `suppress_triggers: false` → 422 `import_options_conflict` |
| `suppress_triggers` | boolean | `true` | See §6.4 |
| `sample_rows` | integer 1–10000 | `imports.dry_run_sample_rows_default` (1000) | Dry-run only; ignored when `dry_run: false` |
| `max_rows` | integer ≥1 | DSL `chunking.max_rows` | Can only lower the DSL value |

`Idempotency-Key` header (optional) follows `01-api-contracts.md` §1.6: the key is scoped to `(Idempotency-Key)` (single-org; no tenant component) and bound to `method + path + SHA-256(raw request body)`; the first request returns `201`; an identical replay within 24 hours returns the original status and body byte-for-byte with `Idempotent-Replayed: true`; a different request with the same key returns `409 idempotency_key_conflict`; an in-flight duplicate returns `409 idempotency_in_progress` with `Retry-After: 1`. Only `2xx`/`4xx` responses are stored. Because the body hash includes the multipart boundary, clients retrying with a key must resend the byte-identical request; the `dry_run_id` + `input_fingerprint` check is the authoritative guard against accidental duplicate runs.

**Response:** `201 Created`, `Location: /v1/imports/{import_id}`, body = ImportJob (below).

ImportJob object (detail):

```json
{
  "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
  "state": "pending",
  "dry_run": true,
  "dry_run_id": null,
  "dry_run_passed": null,
  "source_type": "csv",
  "provider": "generic",
  "dsl_version": 1,
  "mapping_sha256": "2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b",
  "input_fingerprint": "sha256:c49783ca760109ab9beb905cca73f8bea1da8c8c1c7af4dc0a93898a7da06903",
  "backfill": true,
  "suppress_triggers": true,
  "file_count": 1,
  "total_bytes": 1027,
  "rows_read": 0,
  "rows_ok": 0,
  "rows_skipped": 0,
  "rows_errored": 0,
  "events_filtered": 0,
  "profiles_created": 0,
  "profiles_matched": 0,
  "profiles_merged": 0,
  "profiles_quarantined": 0,
  "events_ingested": 0,
  "events_duplicate": 0,
  "bytes_processed": 0,
  "percent_complete": 0,
  "rows_per_second": 0,
  "eta_seconds": null,
  "error_summary": {"total": 0, "by_code": {}},
  "parity_status": "pending",
  "warnings": [],
  "report_path": null,
  "files": [
    {
      "file_index": 0,
      "file_name": "sample.csv",
      "size_bytes": 1027,
      "sha256": "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f",
      "byte_offset": 0,
      "row_number": 0,
      "rows_read": 0,
      "state": "pending"
    }
  ],
  "last_error": null,
  "created_by": "019a3f2c-0000-7000-8000-0000000000aa",
  "created_at": "2026-12-28T11:00:00Z",
  "started_at": null,
  "updated_at": "2026-12-28T11:00:00Z",
  "completed_at": null
}
```

`dry_run_passed` is the dry-run outcome for `dry_run: true` jobs and is copied from the referenced dry-run for `dry_run: false` jobs; `dry_run_id` is null for dry-runs and set for runs. `files[]` is included only on `GET /v1/imports/{import_id}`; `sample_rows`, `report` and `mapping` are never returned inline (`report` is available via `GET .../report`).

`GET /v1/imports` list items contain the same fields as the detail object **except** `files` and `warnings` (and never include `sample_rows` or `report`; those are internal/available via `/report`). Query parameters: `limit` (default 50, max 200), `cursor`, `state`, `dry_run` (boolean), `source_type`, `provider`. Unknown query parameters are ignored per `00-SPEC-INDEX.md` §5.

Example:

```http
GET /v1/imports?limit=2&state=completed HTTP/1.1
Authorization: Bearer oe_live_xxx
```

```json
{
  "data": [
    {"import_id": "019a3f2c-...", "state": "completed", "dry_run": false, "...": "..."},
    {"import_id": "019a3f2c-...", "state": "completed", "dry_run": true, "...": "..."}
  ],
  "next_cursor": "eyJjcmVhdGVkX2F0IjoiMjAyNi0xMi0yOFQxMTowMDowMFoiLCJpZCI6IjAxOWEzZjJjIn0"
}
```

### 8.2 Other endpoints

| Endpoint | Request | Success | Errors |
|---|---|---|---|
| `GET /v1/imports/{import_id}` | — | `200` ImportJob | 401, 403, 404 (`import_not_found`) |
| `POST /v1/imports/{import_id}/pause` | empty body | `200` ImportJob (`state: paused`; the worker stops at the next batch boundary) | 409 `import_invalid_state` unless state is `pending`/`running` |
| `POST /v1/imports/{import_id}/resume` | empty body | `200` ImportJob (`state: pending`) | 409 `import_invalid_state` unless `paused`/`failed`; 409 `import_concurrent_limit_reached` |
| `POST /v1/imports/{import_id}/cancel` | empty body | `200` ImportJob (`state: cancelled`) | 409 `import_invalid_state` if `completed`/`failed` (cancelling an already `cancelled` job returns `200` idempotently) |
| `GET /v1/imports/{import_id}/errors` | `limit`, `cursor`, `error_code`, `file_index`, `row_min`, `row_max` | `200` `{data: [ImportError], next_cursor}` | 404 |
| `GET /v1/imports/{import_id}/errors/export` | `format=csv` (default) or `format=jsonl` | `200` `text/csv; charset=utf-8` or `application/x-ndjson` with `Content-Disposition: attachment; filename="import-<import_id>-errors.<ext>"` | 404; 422 unknown format |
| `GET /v1/imports/{import_id}/report` | — | `200` report JSON (dry-run report or parity report) | 409 `import_report_not_ready` if job not completed |

`ImportError` item:

```json
{
  "error_id": "019a3f55-0000-7000-8000-000000000001",
  "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
  "file_index": 0,
  "file_name": "sample.csv",
  "row_number": 5,
  "byte_offset": 576,
  "error_code": "import_map_date_parse_failed",
  "message": "could not parse 'not-a-date' as datetime at field events.occurred_at",
  "field": "events.occurred_at",
  "raw_row": "cust_1005,[REDACTED],[REDACTED],[REDACTED],[REDACTED],TR,2026-05-05T12:00:00Z,order_completed,not-a-date,sku_4,10.00",
  "raw_row_truncated": false,
  "dry_run": false,
  "created_at": "2026-12-28T11:05:01Z"
}
```

Errors on import endpoints (`POST /v1/imports` and state transitions; generic auth/transport codes reuse `01-api-contracts.md` §2.3; import-specific codes are lowercase snake_case extensions):

| HTTP | `code` | When |
|---|---|---|
| 401 | `missing_credentials` / `invalid_api_key` | Missing/invalid API key (`01-api-contracts.md` §2.3) |
| 404 | `import_not_found` | Unknown `import_id` (no existence leak) |
| 403 | `insufficient_scope` / `forbidden` | Key lacks `import:manage` for writes (`read` covers GETs only) or role policy denies |
| 409 | `import_concurrent_limit_reached` | Active imports ≥ `imports.max_concurrent_imports` (single instance) |
| 409 | `import_invalid_state` | `resume` on a job not `paused`/`failed`; `pause` on a job not `pending`/`running`; `cancel` on `completed`/`failed` (cancel of `cancelled` is idempotent 200) |
| 409 | `import_report_not_ready` | `GET /v1/imports/{import_id}/report` before the job is `completed` |
| 409 | `idempotency_key_conflict` / `idempotency_in_progress` | `Idempotency-Key` reuse per `01-api-contracts.md` §1.6 |
| 413 | `payload_too_large` with `errors[].code = import_file_too_large` | A file exceeds `imports.max_file_bytes` |
| 413 | `payload_too_large` with `errors[].code = import_total_size_exceeded` | Sum of files exceeds `imports.max_total_bytes_per_job` |
| 415 | `unsupported_media_type` | Body is not `multipart/form-data` |
| 422 | `invalid_payload` with `errors[].code = import_mapping_required` | Missing `mapping` part |
| 422 | `invalid_payload` with `errors[].code = import_files_required` | No `file` part in the multipart request |
| 422 | `invalid_payload` with `errors[].code = import_dsl_*` | DSL validation (§5.11) |
| 422 | `invalid_payload` with `errors[].code = import_options_unknown_field` / `import_options_conflict` | Unknown/conflicting key in `options` |
| 422 | `invalid_payload` with `errors[].code = import_too_many_files` | More than `imports.max_files_per_job` |
| 422 | `invalid_payload` with `errors[].code = import_duplicate_file` | Same SHA-256 uploaded twice in one job (§6.7) |
| 422 | `invalid_payload` with `errors[].code = import_checksum_mismatch` | `X-Content-SHA256` part header does not match computed SHA-256 |
| 422 | `import_dry_run_required` | `dry_run: false` without `dry_run_id` |
| 422 | `import_dry_run_not_found` | `dry_run_id` not found |
| 422 | `import_dry_run_mismatch` | `dry_run_id` belongs to a different `input_fingerprint` |
| 422 | `import_dry_run_expired` | Dry-run older than `imports.dry_run_validity_hours` |
| 422 | `import_dry_run_has_errors` | Dry-run did not pass and `allow_errors` is not `true` |
| 429 | `rate_limited` | Standard admin API rate limit (`Retry-After`, `X-RateLimit-*`) |
| 500 | `internal_error` | Unexpected error |

`GET` list endpoints additionally return `422 invalid_payload` for `limit` outside 1..200 and `422 invalid_cursor` for malformed cursors (`01-api-contracts.md` §1.8).

Example error (dry-run required):

```http
POST /v1/imports HTTP/1.1
Authorization: Bearer oe_live_xxx
Content-Type: multipart/form-data; boundary=----X
```

```json
{
  "type": "https://docs.openengage.dev/problems/import_dry_run_required",
  "title": "Dry-run required",
  "status": 422,
  "detail": "A completed dry-run with the same input is required before starting a real import.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "import_dry_run_required",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {"field": "options.dry_run_id", "code": "import_dry_run_required", "message": "Provide dry_run_id of a completed dry_run=true import over the same files and mapping."}
  ]
}
```

### 8.3 CLI

Global flags: `--api-url` (env `OPENENGAGE_API_URL`, default `http://localhost:8080`), `--api-key` (env `OPENENGAGE_API_KEY`), `--json` (machine-readable output), `--output <file>`.

| Command | Description |
|---|---|
| `openengage import preset <name>` | Print a built-in preset YAML. Preset names: `generic.csv_profiles_events`, `generic.ndjson_identify`, `generic.ndjson_track`, `braze.profiles`, `braze.events`, `insider_one.profiles`, `insider_one.events`, `dengage.contacts`, `dengage.events`, `customer_io.people`, `customer_io.events`, `salesforce_marketing_cloud.contacts`, `salesforce_marketing_cloud.events`, `salesforce_data_cloud.unified_profiles`, `salesforce_data_cloud.engagement` |
| `openengage import validate --mapping <path>` | Validate DSL locally (no server call); exit 0 valid, 1 invalid, prints JSON errors |
| `openengage import run --mapping <path> --file <path> [--file ...] [--dry-run] [--dry-run-id <id>] [--wait] [--allow-errors] [--no-suppress-triggers] [--sample-rows N]` | Upload files as multipart to `POST /v1/imports`. Default `--dry-run` (when neither `--dry-run` nor `--dry-run-id` is given, it performs a dry-run). With `--wait`, polls `GET /v1/imports/{id}` until terminal state and prints progress; exits 1 if failed/cancelled or parity fails. |
| `openengage import status <import_id>` | Get job detail |
| `openengage import list [--state <state>] [--limit N] [--cursor C]` | List jobs |
| `openengage import pause <import_id>` | Pause a job |
| `openengage import resume <import_id>` | Resume a paused/failed job |
| `openengage import cancel <import_id>` | Cancel a job |
| `openengage import errors <import_id> [--format jsonl\|csv] [--out <file>] [--error-code <code>]` | Fetch/export DLQ rows |
| `openengage import report <import_id> [--out <file>]` | Fetch dry-run/parity report |

Exit codes: `0` success (job completed; for runs also parity pass), `1` job failed/cancelled or parity fail, `2` usage/config error, `3` transport/API error.

Example:

```bash
openengage import run --mapping presets/imports/generic/csv_profiles_events.yaml \
  --file ./profiles_events.csv --dry-run --wait
# ...
openengage import run --mapping presets/imports/generic/csv_profiles_events.yaml \
  --file ./profiles_events.csv --dry-run-id 019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12 --wait --json
```

---

## 9. Dry-run

### 9.1 Mandatory rule

- `options.dry_run` defaults to `true`. A job with `dry_run: false` requires `options.dry_run_id` referencing a completed dry-run job with:
  - `dry_run = true`, `state = 'completed'`,
  - identical `input_fingerprint` (§9.2),
  - `completed_at >= now() - imports.dry_run_validity_hours` (default 24 h),
  - `dry_run_passed = true` unless `options.allow_errors = true`.
- Violations return 422 with `import_dry_run_required`, `import_dry_run_not_found`, `import_dry_run_mismatch`, `import_dry_run_expired`, or `import_dry_run_has_errors` (§8.2).

### 9.2 `input_fingerprint` (exact)

```
line_0 = "v1"
line_1 = "mapping_sha256=" + hex(SHA-256(raw mapping part bytes))
line_2 = "suppress_triggers=" + ("true" | "false")
line_3 = "backfill=" + ("true" | "false")
line_4..n = "file[<file_index>]:name=<file_name>;size=<size_bytes>;sha256=<sha256>"   (one per file, in order)
input_fingerprint = "sha256:" + hex(SHA-256(UTF-8(join("\n", lines) + "\n")))
```

`allow_errors` and `sample_rows` are not part of the fingerprint. The mapping hash is over the exact bytes of the `mapping` part (so reformatting YAML changes the fingerprint).

For the worked example (§14.1): `mapping_sha256 = 2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b`, file sha256 `20dd760e...`, size 1027 → `input_fingerprint = sha256:c49783ca760109ab9beb905cca73f8bea1da8c8c1c7af4dc0a93898a7da06903`.

### 9.3 Dry-run behaviour

1. Reads the first `options.sample_rows` rows (default 1,000; max 10,000) across files in `file_index`/row order.
2. Parses, maps, validates, resolves identity and dedupe **read-only** exactly as a real run would. Schema validation reports: header/column names that map to no target as warnings (`column '<name>' is not mapped`), mapped paths that resolve to `null` for every sampled row as warnings (`path '<path>' resolved to null for all sampled rows`), and row-level failures per §10.3 as counted errors.
3. Performs **zero writes** to `identity`, `events`, `segments`, `journeys`, `delivery`, `analytics`, or `usage_counters`. It does not create event partitions and does not enqueue journey signals.
4. Writes only: its `app.import_jobs` row (`dry_run = true`), `app.import_files` rows, `app.import_errors` rows (`dry_run = true`) for the sampled rows, and the report file `<OPENENGAGE_IMPORT_DIR>/<import_id>/dry-run-report.json`.
5. Sets `dry_run_passed = true` iff the sample triggered no fatal `on_error: fail`, no error threshold (§5.9), and no DSL/runtime errors. `dry_run_passed` is reported in the job.

### 9.4 Dry-run report contents

The job fields after completion include:

- counters from §3.2 (the same names; for a dry-run they are "would" counts): `rows_read`, `rows_ok`, `rows_skipped`, `rows_errored`, `events_filtered`, `profiles_created` (would create), `profiles_matched` (would match), `profiles_merged` (would merge), `profiles_quarantined`, `events_ingested` (would ingest), `events_duplicate` (would dedupe);
- `error_summary.by_code`;
- `estimate`:
  ```json
  {
    "total_rows": 8,
    "total_rows_source": "expected",
    "total_bytes": 1027,
    "rows_per_second_sampled": 2480,
    "estimated_seconds": 0.004
  }
  ```
  `total_rows_source` is `"expected"` when `parity.expected.rows` is set, otherwise `"estimated"` where `estimated_total_rows = floor(total_bytes / (bytes_sampled / rows_read))` (if `rows_read > 0` and `bytes_sampled > 0`). `rows_per_second_sampled` is the observed sample processing rate; `estimated_seconds = total_rows / rows_per_second_sampled`.
- `warnings[]`: e.g., `"column 'legacy_flag' is not mapped"`, `"3 rows have timestamps in the future"`, `"provider preset 'braze' requires external_id"`.

The report file is the full ImportJob JSON plus `sample_errors` (first 50 DLQ rows) and `warnings`.

### 9.5 Idempotency

A dry-run performs no product-data writes, so repeating it is always safe. With an `Idempotency-Key` header (`01-api-contracts.md` §1.6), an identical repeated POST within 24 hours returns the original status and body byte-for-byte with `Idempotent-Replayed: true`; without it, a new dry-run job is created. Dry-run files and errors are cleaned up after `imports.dry_run_file_retention_hours` (24 h) / `imports.error_retention_days` by the cleanup loop.

---

## 10. Error handling and DLQ

### 10.1 Error record (DLQ)

Stored in `app.import_errors` (§7.1) and returned by `GET /v1/imports/{import_id}/errors`:

| Field | Type | Description |
|---|---|---|
| `error_id` | uuid | UUIDv7 |
| `import_id` | uuid | Job |
| `file_index` | int | 0-based |
| `file_name` | string | Sanitized uploaded filename |
| `row_number` | int | 1-based data row |
| `byte_offset` | int | 0-based byte offset of the record start |
| `error_code` | string | From §10.3 |
| `message` | string | Human-readable; **must not contain raw PII values** (says which field failed, never the value of a PII-classified field) |
| `field` | string or null | Dotted DSL path, e.g. `events.occurred_at`, `profile.attributes.email` |
| `raw_row` | string or null | Source row with all identifier and PII values replaced by `[REDACTED]`, truncated to `quarantine_raw_truncate_bytes` (default 512 UTF-8 bytes, cut at a valid UTF-8 boundary) |
| `raw_row_truncated` | boolean | True if the redacted row exceeded the byte cap |
| `dry_run` | boolean | True for dry-run samples |
| `created_at` | timestamptz | Commit time of the batch |

**PII redaction rules:** every path in `profile.identifiers[].from`, every attribute path with `pii: true`, every `attributes_from` key listed in `pii`, and every `profile.pii_paths` entry is replaced with `[REDACTED]` in `raw_row`. In JSON rows the value is replaced in place; if a path cannot be located (already null/missing) nothing is replaced. The message may include non-PII source values (e.g., `'not-a-date'` at a non-PII timestamp path) but never PII-path values. `last_error`, logs, metrics, and parity reports never contain raw row content.

### 10.2 DLQ mechanics

- DLQ rows are inserted in the same transaction as the batch, with `UNIQUE (import_id, file_index, row_number, error_code)` + `ON CONFLICT DO NOTHING`, so retries after a crash cannot duplicate them and a committed batch never loses them.
- Rows with `on_error: skip` are counted in `rows_errored` but not written to DLQ.
- Export: `GET /v1/imports/{import_id}/errors/export?format=jsonl|csv` streams the full DLQ (max `imports.max_error_export_rows` = 5,000,000 rows; if exceeded, export is truncated and `X-OpenEngage-Export-Truncated: true` is returned — error export is for diagnosis, not the full audit). CSV columns: `error_id,file_index,file_name,row_number,byte_offset,error_code,field,message,raw_row,raw_row_truncated,dry_run,created_at`. JSONL = one ImportError JSON per line.
- The CSV export is a CSV writer covered by `04-security-and-reliability.md` §6.8: every field is RFC 4180-quoted, a field starting with `=`, `+`, `-`, `@`, tab, CR, LF, or full-width variants is prefixed with `'`, lines end with CRLF, `Content-Type: text/csv; charset=utf-8`, `Content-Disposition: attachment; filename="import-<import_id>-errors.csv"`, `X-Content-Type-Options: nosniff`, `Cache-Control: no-store`. JSONL export returns `application/x-ndjson` with the same `Content-Disposition`/nosniff/no-store headers.
- A copy of the export is written to `<OPENENGAGE_IMPORT_DIR>/<import_id>/errors.<ext>`.
- Summary counts: `error_summary.total` = `rows_errored`; `error_summary.by_code` = map of code → count (maintained in `app.import_jobs.errors_by_code`, includes skipped rows that are not in DLQ).
- Retention: DLQ rows are deleted `imports.error_retention_days` (default 30) after the job's terminal `completed_at`; staging files after `imports.file_retention_days` (7) (dry-run 24 h).

### 10.3 Row-level error codes

Codes reuse `01-api-contracts.md` §2.3 where the condition already exists (`invalid_timestamp`, `event_out_of_retention`, `schema_violation`, `identifier_blocked`) and use `import_*` for import-specific mapping/DLQ conditions.

| Code | Cause |
|---|---|
| `import_row_malformed` | CSV record cannot be parsed / invalid UTF-8 / `strict_columns` mismatch; NDJSON invalid JSON or non-object |
| `import_row_too_large` | Record exceeds `source.max_row_bytes` / `source.ndjson.max_line_bytes` |
| `import_row_missing_identifier` | No identifier resolved for the row |
| `import_row_invalid_identifier` | Identifier fails normalization/validation (email/phone/external_id/anonymous_id format or length) |
| `identifier_blocked` | Identifier value matches the deployment blocked-placeholder list (`app.settings.identity.blocked_values`; `02-schema-notes.md` §5.3, `01-api-contracts.md` §2.3; default list includes `""`, `"unknown"`, `"null"`, `"n/a"`, `"anonymous"`, `"test@test.com"`, `"test@example.com"`, `"example@example.com"`) |
| `import_row_identifier_erased` | Identifier belongs to an erased/deleted profile (erasure tombstone) |
| `import_profile_identity_conflict` | Identifiers in the row resolve to different existing profiles → conflict quarantine |
| `import_map_missing_field` | A required mapping field resolved to null (`required: true` identifier, required `occurred_at`, `dedupe.from` in `source_id` mode, `events.name.from` without default) |
| `import_map_type_coercion_failed` | Value cannot be coerced to the declared type; `attributes_from.from` is not an object; `events.array_path` is not an array |
| `import_map_value_too_long` | String/value exceeds `max_length` (attribute, json value) |
| `import_map_date_parse_failed` | Date parsing failed for the specified formats |
| `import_map_number_parse_failed` | `parse_number`/`parse_int` or `number`/`int` coercion failed |
| `import_map_bool_parse_failed` | `parse_bool` or `bool` coercion failed |
| `import_map_transform_failed` | Transform failed (wrong input type, invalid transform state) or `attributes_from` key invalid after `key_transform: none` |
| `import_map_reserved_attribute` | Dynamic attribute key is reserved or does not match `^[a-z][a-z0-9_]{0,63}$` |
| `import_row_missing_event_name` | No event name from `from` and no `default` |
| `import_row_event_name_not_allowed` | `name.map` non-empty, no exact match, and `on_unmapped: error` |
| `import_row_event_name_invalid` | Target event type does not match `^[a-z][a-z0-9_]{0,99}$` |
| `invalid_timestamp` | `occurred_at` > now + 300 s |
| `event_out_of_retention` | `occurred_at` < now − retention cutoff (default 30 days) |
| `import_row_properties_too_large` | Serialized properties > `events.properties.max_bytes` |

### 10.4 Job-level error codes (`last_error.code`)

| Code | Cause | Resume? |
|---|---|---|
| `import_file_checksum_mismatch` | File bytes changed after upload (on-disk corruption) | Fix file/storage; `resume` re-verifies |
| `import_error_threshold_exceeded` | `max_errors` or `max_error_rate` exceeded (or `max_rows` reached) | New job recommended (thresholds are immutable in this job); `resume` continues from checkpoint but re-applies the same thresholds |
| `import_batch_failed` | DB transaction failed (e.g., connection lost) — transient | Automatic retry via `delivery.jobs` up to `max_attempts`; manual `resume` after exhausted |
| `import_worker_attempts_exhausted` | `delivery.jobs.max_attempts` reached | Manual `resume` creates a new queue attempt |
| `import_row_error_fail` | Row error with `on_error: fail` | Fix mapping/input; new job |
| `internal_error` | Unexpected error | Investigate; `resume` from checkpoint |

### 10.5 Retry / resume semantics

- Automatic retries are handled by `delivery.jobs` lease expiry + backoff (max 5 attempts). Each attempt resumes from the committed checkpoint.
- `POST /v1/imports/{import_id}/resume` is permitted from `paused` and `failed`. It sets `state='pending'`, inserts a new `delivery.jobs` row (attempts reset for the queue row), and the worker continues from the checkpoint.
- Quarantined rows are **not** retried by `resume`. To reprocess them, fix the input or mapping and start a new import over the same files: already-ingested events dedupe (`events_duplicate`) and profile writes match existing profiles.
- Cancelled jobs are terminal; a new job is required.

---

## 11. Parity and reconciliation

### 11.1 What is compared

| Check | Source value | Open-Engage value | Pass condition |
|---|---|---|---|
| `rows_accounted` | `rows_read` (plus per-file counts) | `rows_ok + rows_skipped + rows_errored` | equal |
| `per_file_rows_accounted` | per file `rows_read` | per file `rows_ok + rows_skipped + rows_errored` | equal for every file |
| `error_rate` | `rows_errored / rows_read` | — | ≤ `parity.max_error_rate` (default = `error_handling.max_error_rate`, 0.05) |
| `events_accounted` (events mode `row` only) | `rows_ok + rows_skipped` | `events_ingested + events_duplicate + events_filtered` | equal |
| `expected_rows` (if `parity.expected.rows` set) | `parity.expected.rows` | `rows_read` | equal |
| `expected_profiles` (if set) | `parity.expected.profiles` (count of profile-bearing rows, e.g., a profile-only export) | `profiles_created + profiles_matched + profiles_merged` | equal |
| `expected_events` (if set) | `parity.expected.events` | `events_ingested + events_duplicate` | equal |
| `sample_verified` | number of sampled ok rows | rows found in `identity`/`events` | missing ≤ `parity.max_sample_missing` (default 0) |
| `sample_identifier_hash` | hash of normalized identifiers of the sample rows | hash of the same identifiers found in the DB | equal |

### 11.2 Sample verification and identifier hash (exact)

- **Sampling:** the first `parity.sample_size` (default 100, max 1,000) `ok` rows of the job, in processing order, are recorded in `app.import_jobs.sample_rows` as `{file_index, byte_offset, row_number, user_id, event_id}` (no PII). Sampling is persisted in the same batch transaction as the rows.
- **Re-read:** after the last chunk commits, the parity phase (still `state='running'`) re-reads each recorded row from the file at `byte_offset`, re-applies profile identifier mapping in memory, and resolves the identifiers through the read side of `ProfileStore`. It also checks the event via the `events` primary key:
  ```sql
  SELECT 1 FROM events.events
   WHERE occurred_at = $1 AND event_id = $2 AND source = 'import'
   LIMIT 1;
  ```
  and the profile identifiers through the identity lookup (conceptually):
  ```sql
  SELECT user_id FROM identity.identifiers
   WHERE identifier_type = $1 AND value = $2
   LIMIT 1;
  ```
  Per `02-schema-notes.md` §5.1 and `02-database-schema.sql` (`identity.identifiers`): `identifier_type` is one of `email`, `phone`, `anonymous_id`, `external_id`; `external_id`/`anonymous_id` values are the opaque strings; `email`/`phone` values are the 64-char hex `HMAC-SHA-256(PII_HASH_KEY, 'email' || '|' || normalized_email)` (or `'phone'` with normalized E.164). The parity step MUST compute the identifier through the `ProfileStore`/identity normalization function because `PII_HASH_KEY` is an environment secret; raw email/phone are never compared or logged. The result is the logical list of `(type, normalized_value)` used only in memory for the hash below.
- **Identifier hash:**
  1. From the sample rows (source side), collect each resolved identifier as the string `"<type>:<normalized_value>"` (e.g., `email:jane.doe@example.com`, `phone:+905551112233`, `external_id:cust_1001`).
  2. Deduplicate and sort ascending (byte-wise UTF-8).
  3. For each string compute `d_i = lowercase_hex(SHA-256(UTF-8(s)))`.
  4. `identifier_hash_source = "sha256:" + lowercase_hex(SHA-256(UTF-8(join("\n", d_i))))`.
  5. `identifier_hash_db` is computed the same way over the subset of the source strings that were found in the DB for the resolved users (extra DB identifiers are counted separately in `db_extra_identifiers` and do not change the hash).
  6. No raw identifier value is stored in the report; only the hash and counts.
- **For the worked example (§14):** 14 distinct identifiers over 5 sampled ok rows → `identifier_hash_source = identifier_hash_db = sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b`.

### 11.3 Parity report format (`GET /v1/imports/{import_id}/report`)

Also written to `<OPENENGAGE_IMPORT_DIR>/<import_id>/parity-report.json`. `report_version: 1`.

```json
{
  "report_version": 1,
  "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13",
  "generated_at": "2026-12-28T11:04:04Z",
  "dry_run": false,
  "dry_run_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
  "status": "pass",
  "checks": [
    {"name": "rows_accounted", "status": "pass", "source_value": 8, "open_engage_value": 8, "threshold": "equal"},
    {"name": "per_file_rows_accounted", "status": "pass", "source_value": 8, "open_engage_value": 8, "threshold": "equal"},
    {"name": "error_rate", "status": "pass", "source_value": 0.375, "open_engage_value": 0.375, "threshold": "<= 0.5"},
    {"name": "events_accounted", "status": "pass", "source_value": 5, "open_engage_value": 5, "threshold": "equal"},
    {"name": "expected_rows", "status": "pass", "source_value": 8, "open_engage_value": 8, "threshold": "equal"},
    {"name": "expected_events", "status": "pass", "source_value": 4, "open_engage_value": 4, "threshold": "equal"},
    {"name": "sample_verified", "status": "pass", "source_value": 5, "open_engage_value": 5, "threshold": "missing <= 0"},
    {"name": "sample_identifier_hash", "status": "pass", "source_value": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b", "open_engage_value": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b", "threshold": "equal"}
  ],
  "source": {
    "files": [
      {"file_index": 0, "file_name": "sample.csv", "size_bytes": 1027, "sha256": "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f", "bytes_read": 1027, "rows_read": 8}
    ],
    "rows_read": 8,
    "bytes_read": 1027
  },
  "open_engage": {
    "rows_ok": 5,
    "rows_skipped": 0,
    "rows_errored": 3,
    "events_filtered": 1,
    "profiles_created": 5,
    "profiles_matched": 0,
    "profiles_merged": 0,
    "profiles_quarantined": 0,
    "events_ingested": 4,
    "events_duplicate": 0
  },
  "accounting": {
    "rows_balanced": true,
    "events_balanced": true,
    "per_file": [
      {"file_index": 0, "rows_read": 8, "rows_ok": 5, "rows_skipped": 0, "rows_errored": 3}
    ]
  },
  "expected": {"rows": 8, "profiles": null, "events": 4},
  "sample": {
    "size_requested": 100,
    "rows_checked": 5,
    "rows_found": 5,
    "missing": 0,
    "identifier_hash_source": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b",
    "identifier_hash_db": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b",
    "db_extra_identifiers": 0,
    "diffs": []
  },
  "sql_queries": [
    "SELECT import_id, state, rows_read, rows_ok, rows_skipped, rows_errored, events_ingested, events_duplicate, parity_status FROM app.import_jobs WHERE import_id = '019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13';"
  ]
}
```

A sample diff (when something is missing) looks like:

```json
{
  "diffs": [
    {
      "file_index": 0,
      "byte_offset": 93,
      "row_number": 1,
      "event_id": "01a2b6f5-ece0-722a-875c-3a55f0049aba",
      "user_id": "usr_019a3f2c-0000-7000-8000-00000000abcd",
      "issue": "identifier_not_found",
      "identifier_hash": "sha256:6b1f0e9d..."
    }
  ]
}
```

### 11.4 Pass/fail and thresholds

- `parity_status` (job column) is `pass` iff every check in `checks` has `status: "pass"`; otherwise `fail`. The job state remains `completed`; a parity failure does **not** change the job state (data is committed), but it emits audit event `import.parity_failed`, metric `openengage_import_parity_checks_total{status="fail"}`, and the CLI exits 1.
- Defaults: `parity.max_error_rate` = `error_handling.max_error_rate` (0.05 if default), `parity.max_sample_missing` = 0, `parity.sample_size` = 100.
- `expected.*` checks only run when set.

### 11.5 How to query

- API: `GET /v1/imports/{import_id}/report`, `GET /v1/imports/{import_id}`, `GET /v1/imports/{import_id}/errors`.
- CLI: `openengage import report <import_id>`, `openengage import status <import_id>`, `openengage import errors <import_id>`.
- SQL:

```sql
-- job summary
SELECT import_id, state, dry_run, rows_read, rows_ok, rows_skipped, rows_errored,
       events_filtered, profiles_created, profiles_matched, profiles_merged,
       profiles_quarantined, events_ingested, events_duplicate, parity_status,
       errors_by_code, created_at, completed_at
  FROM app.import_jobs
 WHERE import_id = :import_id;

-- per-file checkpoint
SELECT file_index, file_name, size_bytes, sha256, byte_offset, row_number, rows_read, state
  FROM app.import_files
 WHERE import_id = :import_id
 ORDER BY file_index;

-- error breakdown
SELECT error_code, count(*) AS errors
  FROM app.import_errors
 WHERE import_id = :import_id
 GROUP BY error_code
 ORDER BY errors DESC;

-- parity report (JSONB)
SELECT report FROM app.import_jobs WHERE import_id = :import_id;
```

### 11.6 Reconcile after reruns (idempotency)

- Rerunning the same files (new job) yields `rows_read = source rows`, `events_duplicate = previously ingested events` (because `event_id` is deterministic) and `profiles_matched` for existing profiles; `events_ingested` = only new events. Parity passes because `events_ingested + events_duplicate` equals expected events and row accounting still holds.
- If the operator re-exported the source (different file hash), `mode: hash` with `fields: [$__file_sha256, $__row_number]` will not dedupe against the previous export; use `mode: source_id` (when the source provides event IDs) or natural-key hash fields (e.g., `[external_id, event_name, occurred_at]`) as in the provider presets. The preset files document this tradeoff.

---

## 12. Cutover and rollback playbook

### 12.1 Pre-cutover checklist

| # | Step | Command / check | Done when |
|---|---|---|---|
| 1 | Confirm single-org deployment and an `import:manage` key | `curl -s -H "Authorization: Bearer $KEY" $API/v1/limits \| jq .imports` | key carries scope `import:manage`; limits match expectations |
| 2 | Choose `cutover_at`; export source data as of `cutover_at` | provider export UI/API; record counts (profiles, events in window) and export timestamp | files + source baseline counts recorded |
| 3 | Check retention covers the event window | deployment env `OPENENGAGE_RAW_RETENTION_DAYS` (default 30, allowed 7–90; `02-schema-notes.md` §3.2) | if importing events older than retention, raise retention (max 90) **before** the run; otherwise those rows fail `event_out_of_retention` |
| 4 | Check disk space | `df -h <OPENENGAGE_IMPORT_DIR>` (default `/var/lib/openengage/imports`) | free ≥ staging bytes + estimated event bytes; reference: 30 days at 1K eps = 1.3–2.6 TB raw, + backups/WAL 3.8–4.4 TB (`FINAL-ACTION-PLAN.md` §3.8) |
| 5 | Take a backup and record the restore command | Profile S: `pg_dump -Fc -h $PGHOST -U $PGUSER -d openengage -f pre-import-$(date +%F).dump`; Profile M: `pgbackrest --stanza=main --type=full backup` | backup completed; restore verified if production (restore to a scratch instance works) |
| 6 | Verify file checksums | `sha256sum <file>` for each upload file | recorded `sha256` values |
| 7 | Validate mapping | `openengage import validate --mapping <preset-or-mapping.yaml>` | exit 0 |
| 8 | Dry-run profiles, review report | `openengage import run --mapping ... --file ... --dry-run --wait --json` | `dry_run_passed: true`; error rate and unmapped-column warnings reviewed |
| 9 | Confirm no sends during import | `options.suppress_triggers` left at default `true`; no journeys active that depend on imported events | confirmed |
| 10 | Communications | notify stakeholders of read-only/dual-run window | notice sent |

### 12.2 Runbook

1. **Import profiles** (one job per profile artifact):
   ```bash
   openengage import run --mapping presets/imports/braze/profiles.yaml \
     --file braze_profiles.ndjson --dry-run --wait --json > braze-profiles-dryrun.json
   DRY_RUN_ID=$(jq -r .import_id braze-profiles-dryrun.json)
   openengage import run --mapping presets/imports/braze/profiles.yaml \
     --file braze_profiles.ndjson --dry-run-id "$DRY_RUN_ID" --wait --json > braze-profiles-run.json
   ```
2. **Verify profiles:** `GET /v1/imports/{import_id}` → `state: completed`, `parity_status: pass`; `GET /v1/imports/{import_id}/report`; spot-check a profile via `GET /v1/profiles/{user_id}` and event lookup.
3. **Import events** (all event artifacts, one job each) with defaults `backfill: true`, `suppress_triggers: true`. Verify `events_ingested`, `events_duplicate`, `events_filtered`, `events_errored` and parity.
4. **Reconcile deltas:** between export and switch-over, live events may continue in the old system. Export an incremental delta (e.g., events after the export timestamp), import it with the same mapping; deterministic `event_id` prevents duplicates.
5. **Create segments/journeys** in Open-Engage (re-authored, not migrated) and validate via `POST /v1/journeys/{journey_id}/validate`.
6. **Switch SDK / write key:** update client configuration to the Open-Engage ingest key; events after `cutover_at` arrive live through `/v1/*`. Monitor `/metrics` ingest latency and `/readyz`.
7. **Dual-run:** keep the old system read-only (do not send from both systems) for 7–14 days; compare daily counts and parity reports. Do not leave the old SDK running after switch (otherwise it keeps billing/mutating old profiles).
8. **Decommission:** disable old SDK/API keys, cancel old subscriptions, wait for staging retention (7 days default), archive reports. Audit entries from §12.5 remain.

### 12.3 Rollback paths

| Situation | Rollback action | Notes |
|---|---|---|
| Dry-run only (no real import) | None needed | Dry-run performs no product-data writes |
| Real import running or completed, before live traffic | `POST /v1/imports/{import_id}/cancel` (stops at next batch; committed batches remain), then either keep the imported data (idempotent rerun later) or restore the pre-import backup | A cancel does not delete committed data |
| Real import + live traffic started, must revert | (a) Stop new traffic: revert client SDK/write key to old system; (b) pause Open-Engage journeys (`POST /v1/journeys/{journey_id}/pause`); (c) restore the pre-import backup to Open-Engage or simply stop using it; old system remains intact (it was read-only) | No automated undo-import endpoint (`OUT_OF_SCOPE_V1`) |
| Keep both systems | Leave old system read-only/active and Open-Engage with imported data; do not send from both | Useful for extended verification before decommission |
| Purge one completed import's events (no backup restore) | Operator-run purge by import tag (below); profiles/identifiers are **not** deleted by an import purge | Use when only the imported events must go and live data since the import must stay |

**Import-purge mechanism (the one mechanism).** Every imported event carries both tags, set by the importer in the batch transaction: `events.events.source = 'import'` (the `01`/`02` ingest-path enum) **and** the reserved property `properties."__import_id" = "<import_id>"` (injector-owned key: a source row supplying `__import_id` is a row error `import_map_reserved_attribute`; the key counts toward `events.properties.max_bytes`). No other tag is used. Because imports default to `suppress_triggers: true`/`backfill: true` (§6.4), a purged import produced no sends to reverse; if `suppress_triggers` was `false`, purge deletes events only and never reverses sends already made (same non-reversal rule as unmerge). Purge sketch (operator SQL / future maintenance job; batched, one transaction per chunk):

```sql
-- 1. Capture the import's event ids (both tags must match)
SELECT event_id FROM events.events
 WHERE source = 'import' AND properties ->> '__import_id' = $1;   -- $1 = import_id

-- 2. Delete dedupe rows for exactly those ids, then the events, per occurred_at day partition
DELETE FROM events.ingest_dedupe WHERE event_id = ANY($ids);
DELETE FROM events.events
 WHERE source = 'import' AND properties ->> '__import_id' = $1;

-- 3. Re-evaluate segments for affected users (segment_dirty_users upsert per user_id),
--    keep profiles/identifiers/consents, audit `import.purged` with deleted counts.
```

There is intentionally **no** `POST /v1/imports/{import_id}/purge` endpoint in v0.1 (`OUT_OF_SCOPE_V1`); purge is an operator action against the tags above, or the backup-restore paths in the table.

Restore commands:

```bash
# Profile S (small/dev) — restore dump from before import
pg_restore --clean --if-exists -h "$PGHOST" -U "$PGUSER" -d openengage pre-import-2026-12-28.dump

# Profile M (production) — point-in-time restore to the moment before the import
pgbackrest --stanza=main --type=time --target="2026-12-28 10:59:00+00" --target-action=promote restore
```

**Important:** a restored backup does **not** resurrect erased PII — the per-user DEK wrapping master key is external (env/KMS, never in the DB or backups) and the key-destruction ledger is kept outside the backup set (`FINAL-ACTION-PLAN.md` §3.7 I6, D19/C10). Restoring the database before an import also removes any audit entries written after that point; keep exported reports if they are needed as evidence.

### 12.4 Staging files, job rows and cleanup

| Artifact | Location | Retention default | Cleanup |
|---|---|---|---|
| Staging files | `<OPENENGAGE_IMPORT_DIR>/<import_id>/<file_index>-<sanitized_file_name>` | 7 days after terminal state (`imports.file_retention_days`); dry-run files 24 h (`imports.dry_run_file_retention_hours`) | Worker maintenance loop deletes directory + emits audit `import.files_deleted` |
| Reports | `<OPENENGAGE_IMPORT_DIR>/<import_id>/dry-run-report.json`, `parity-report.json` | Same as staging files | Same |
| DLQ rows | `app.import_errors` | 30 days after `completed_at` (`imports.error_retention_days`) | Cleanup loop |
| Job rows | `app.import_jobs`, `app.import_files` | 90 days after `completed_at` (`imports.job_retention_days`) | Cleanup loop |
| Audit entries | `app.audit_log` | ≥ 1 year (`00-SPEC-INDEX.md`, `FINAL-ACTION-PLAN.md` §3.6) | Per audit retention |

The cleanup loop runs as a periodic maintenance task in the worker (no separate scheduler).

### 12.5 Audit entries

Every state change writes `app.audit_log` using the `02-database-schema.sql` columns (`event_type`, `actor_type`, `actor_id`, `subject_type`, `subject_id`, `payload`, plus the hash chain fields `seq`, `prev_hash`, `entry_hash`) with `subject_type = 'import'`, `subject_id = import_id`:

| `event_type` | `payload` |
|---|---|
| `import.created` | `import_id`, `dry_run`, `source_type`, `provider`, `file_count`, `total_bytes`, `input_fingerprint`, `suppress_triggers`, `backfill`, `sample_rows` |
| `import.dry_run_completed` | `import_id`, `dry_run_passed`, counters, `estimate` |
| `import.started` | `import_id`, `attempt` |
| `import.paused` / `import.resumed` / `import.cancelled` | `import_id`, `state` before/after |
| `import.completed` | `import_id`, final counters, `parity_status` |
| `import.failed` | `import_id`, `last_error.code`, counters |
| `import.parity_failed` | `import_id`, `checks` summary (names + status only) |
| `import.errors_exported` | `import_id`, `format`, `row_count` |
| `import.files_deleted` | `import_id`, `path`, `bytes_freed` |

Audit payloads never include raw row content or PII. `request_id` is carried in the standard audit logging middleware context (`01-api-contracts.md` §1.5); `actor_type` is `user` or `api_key` with `actor_id` = the user or API key ID.

---

## 13. Security

### 13.1 Source-export secrets

- v0.1 performs **no provider API calls** (no live pull connectors, §1.3). Source credentials stay with the operator; Open-Engage only receives the exported files.
- CLI API key comes from `--api-key` or `OPENENGAGE_API_KEY`; it is never logged. Do not embed keys in URLs.

### 13.2 Access control (single-org authorization)

- `/v1/imports` write endpoints (`POST`, pause, resume, cancel) require scope `import:manage`; all `GET` endpoints require scope `read`. Missing scope → `403 insufficient_scope`; console-role denial → `403 forbidden`. Exactly five API-key scopes exist system-wide: `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read` (see §8).
- There is no tenant identifier to derive or scope by. The principal is `{actor_type, actor_id, role?, scopes}`; every query is unscoped by tenant and scoped only by object ownership within the single org (an `import_id` either exists or returns `404 import_not_found`, with no existence leak). Any tenant identifier sent in body/query/header is an unknown field and is never used.
- State-changing actions are audit-logged (§12.5).

### 13.3 PII handling

- **At rest:** staged source files contain raw PII on local disk for the retention window; they live under `<OPENENGAGE_IMPORT_DIR>/` (0700 dirs, 0600 files) owned by the app user. With `pii: true`, profile attributes are written through `PiiVault` (ciphertext + per-user DEK wrapped by the external/env master key; never in the DB or backups; key-destruction ledger outside backup set).
- **No PII in logs:** structured logs include IDs, counters, error codes and row numbers only. Raw row content, emails, phones and attribute values are never logged.
- **No PII in DLQ:** `raw_row` is redacted at every identifier path, every `pii: true` attribute path, every `attributes_from.pii` key, and every `profile.pii_paths` path (replaced with `[REDACTED]`), then truncated to `quarantine_raw_truncate_bytes`. Error `message` never includes a PII-path value.
- **No PII in reports/metrics:** parity sample rows store only `file_index`, `byte_offset`, `row_number`, `user_id`, `event_id`; identifier comparison uses SHA-256 hashes; no raw identifier is stored.
- **Erasure respected:** the identity layer blocks identifiers belonging to erased users (`import_row_identifier_erased`); imports cannot resurrect erased profiles. In addition, `delivery.suppressions` rows are hash-only and kept indefinitely after erasure (`02-schema-notes.md` §3.2; `02-database-schema.sql` `delivery.suppressions`), so even if a source export re-created a profile for an erased recipient, `SendPolicyGate` would still suppress sends to that address; `ActivationPolicyGate` likewise checks the erasure blocklist.

### 13.4 File handling and checksum verification

| Control | Behavior |
|---|---|
| Streaming upload | Multipart files are streamed to disk; never fully buffered in memory. The upload route is exempt from the 30 s admin-write handler timeout in `04-security-and-reliability.md` §6.10; it uses its own streaming upload timeout (`OPENENGAGE_IMPORT_UPLOAD_TIMEOUT_SECONDS`, default 3600 s) while the per-file/per-job size limits bound the request. | 
| Path safety | `file_name` is sanitized to `[A-Za-z0-9._-]` (other characters replaced with `_`, max 128 chars, `..` and leading dots removed, empty → `file`). Storage path is `<OPENENGAGE_IMPORT_DIR>/<import_id>/<file_index>-<sanitized>` with the path resolved under the configured root and verified (same pattern as `04-security-and-reliability.md` §6.7); no user-controlled path traversal. |
| Permissions | Directory `0700`, file `0600`, owned by the app process user. `fsync` before the job row commits. |
| Size limits | Per file `imports.max_file_bytes` (2 GiB), per job `imports.max_total_bytes_per_job` (10 GiB), file count `imports.max_files_per_job` (20), mapping 1 MiB; exceeding → 413 and partial files deleted. |
| CSV parsing | a streaming CSV parser with per-record field-count checks (per `04-security-and-reliability.md` §6.4) and bound parameters only; streaming rows, never loading the file in memory (peak RSS must stay bounded, see `06-test-strategy.md` MIG-012). |
| Checksum | SHA-256 computed while streaming; optional `X-Content-SHA256` part header must match (`import_checksum_mismatch`, 422, files deleted). Stored in `app.import_files.sha256`; re-verified by the worker at job start and resume (`import_file_checksum_mismatch` fails the job). |
| Durable storage | Local filesystem via the `ObjectStore` port (`ObjectStore` default = local disk; external S3 adapter is `OUT_OF_SCOPE_V1` for imports). Files persist across app restarts; job resume requires them. |
| Cleanup | Retention per §12.4; files are deleted only after the retention window, and audit-logged. |

### 13.5 Resource protection

- Admin API endpoints are rate-limited (429 with `Retry-After`).
- Import worker pacing (`imports.max_rows_per_second`) protects the live ingest envelope; concurrency caps (§7.4) bound DB load.
- Max row size, max properties size, max attribute length and max files protect memory and storage.
- Regex transforms use RE2-compatible syntax with length caps to avoid catastrophic backtracking.

### 13.6 Security tests expected (see `06-test-strategy.md`)

- A key with only `read` cannot create/resume/cancel (403 `insufficient_scope`); an unknown `import_id` returns 404 `import_not_found`.
- DLQ/log/report contain no raw email/phone/PII values (assert on fixture values absent).
- Path traversal filename (`../../etc/passwd`) is sanitized and stored under the import directory.
- Checksum mismatch rejects upload and job start.
- Erased identifier cannot be re-imported.
- File permissions 0600/0700.
- Oversize file → 413 with no partial files left behind.

---

## 14. Worked examples

### 14.1 CSV end-to-end (generic preset)

**Sample file `sample.csv`** (1,027 bytes, SHA-256 `20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f`; rows 5, 6 and 7 are deliberately bad; row 3 has a filtered event):

```csv
external_id,email,phone,first_name,last_name,country,signup_at,event_name,event_at,sku,price
cust_1001,Jane.Doe@Example.com,+905551112233,Jane,Doe,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_1,49.90
cust_1002,ali@example.com,+905551112244,Ali,Veli,tr,2026-02-01T09:00:00Z,product_viewed,2026-12-27T10:06:00Z,sku_2,19.50
cust_1003,ayse@example.com,,Ayse,Yilmaz,TR,2026-03-03T10:00:00Z,internal_test_event,2026-12-27T10:07:00Z,,
cust_1004,mehmet@example.com,+905551112266,Mehmet,Kaya,TR,2026-04-04T11:00:00Z,order_completed,2026-12-27T10:08:00Z,sku_3,99.00
cust_1005,zeynep@example.com,+905551112277,Zeynep,Demir,TR,2026-05-05T12:00:00Z,order_completed,not-a-date,sku_4,10.00
,,,Ghost,User,TR,2026-06-06T13:00:00Z,product_viewed,2026-12-27T10:09:00Z,sku_5,5.00
cust_1007,invalid-email,+905551112299,Can,Sever,TR,2026-07-07T14:00:00Z,product_viewed,2026-12-27T10:10:00Z,sku_6,7.50
cust_1008,canan@example.com,+905551112300,Canan,Ozturk,TR,2026-08-08T15:00:00Z,order_completed,2026-12-27T10:11:00Z,sku_7,25.00
```

**Mapping:** `presets/imports/generic/csv_profiles_events.yaml` = the YAML in §5.12 (`mapping_sha256 = 2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b`).

Row outcomes:

| row_number | byte_offset | Outcome | Reason |
|---|---|---|---|
| 1 | 93 | ok | profile matched/created; event `order_completed`; event_id `01a2b6f5-ece0-722a-875c-3a55f0049aba` |
| 2 | 220 | ok | profile; event `product_viewed`; event_id `01a2b6f6-d740-7f39-9237-ff8c3ae5d366` |
| 3 | 341 | ok (`events_filtered` +1) | profile; event `internal_test_event` excluded by `internal_*` |
| 4 | 448 | ok | profile; event `order_completed`; event_id `01a2b6f8-ac00-7da6-be58-9b7c7edb86ef` |
| 5 | 576 | errored `import_map_date_parse_failed` | `not-a-date` at `events.occurred_at`; row not written |
| 6 | 695 | errored `import_row_missing_identifier` | no identifier resolved |
| 7 | 780 | errored `import_row_invalid_identifier` | `invalid-email` at `profile.identifiers[1]` |
| 8 | 899 | ok | profile; event `order_completed`; event_id `01a2b6fb-6b20-7685-beee-11e99f9a8d0b` |

**Submit dry-run:**

```bash
curl -sS -X POST "$API/v1/imports" \
  -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: csv-sample-dryrun-1" \
  -F "mapping=<presets/imports/generic/csv_profiles_events.yaml;type=application/yaml" \
  -F 'options={"dry_run":true,"sample_rows":1000,"suppress_triggers":true,"backfill":true}' \
  -F "file=@sample.csv;type=text/csv"
```

**Dry-run output** (`GET /v1/imports/019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12` after completion; `dry_run_passed: true` because 3/8 = 0.375 ≤ max_error_rate 0.5):

```json
{
  "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
  "state": "completed",
  "dry_run": true,
  "dry_run_id": null,
  "dry_run_passed": true,
  "source_type": "csv",
  "provider": "generic",
  "dsl_version": 1,
  "mapping_sha256": "2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b",
  "input_fingerprint": "sha256:c49783ca760109ab9beb905cca73f8bea1da8c8c1c7af4dc0a93898a7da06903",
  "backfill": true,
  "suppress_triggers": true,
  "file_count": 1,
  "total_bytes": 1027,
  "rows_read": 8,
  "rows_ok": 5,
  "rows_skipped": 0,
  "rows_errored": 3,
  "events_filtered": 1,
  "profiles_created": 5,
  "profiles_matched": 0,
  "profiles_merged": 0,
  "profiles_quarantined": 0,
  "events_ingested": 4,
  "events_duplicate": 0,
  "bytes_processed": 1027,
  "percent_complete": 100,
  "rows_per_second": 2480,
  "eta_seconds": 0,
  "error_summary": {
    "total": 3,
    "by_code": {
      "import_map_date_parse_failed": 1,
      "import_row_invalid_identifier": 1,
      "import_row_missing_identifier": 1
    }
  },
  "parity_status": "pending",
  "warnings": [
    "events.filter excluded 1 row (profile still written)"
  ],
  "report_path": "imports/019a3f2c-0000-7000-8000-000000000001/019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12/dry-run-report.json",
  "files": [
    {
      "file_index": 0,
      "file_name": "sample.csv",
      "size_bytes": 1027,
      "sha256": "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f",
      "byte_offset": 1027,
      "row_number": 8,
      "rows_read": 8,
      "state": "completed"
    }
  ],
  "last_error": null,
  "created_by": "019a3f2c-0000-7000-8000-0000000000aa",
  "created_at": "2026-12-28T11:00:00Z",
  "started_at": "2026-12-28T11:00:01Z",
  "updated_at": "2026-12-28T11:00:02Z",
  "completed_at": "2026-12-28T11:00:02Z",
  "estimate": {
    "total_rows": 8,
    "total_rows_source": "expected",
    "total_bytes": 1027,
    "rows_per_second_sampled": 2480,
    "estimated_seconds": 0.003
  }
}
```

**Dry-run DLQ sample** (`GET /v1/imports/019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12/errors`):

```json
{
  "data": [
    {
      "error_id": "019a3f55-0000-7000-8000-000000000001",
      "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
      "file_index": 0,
      "file_name": "sample.csv",
      "row_number": 5,
      "byte_offset": 576,
      "error_code": "import_map_date_parse_failed",
      "message": "could not parse 'not-a-date' as datetime at field events.occurred_at",
      "field": "events.occurred_at",
      "raw_row": "cust_1005,[REDACTED],[REDACTED],[REDACTED],[REDACTED],TR,2026-05-05T12:00:00Z,order_completed,not-a-date,sku_4,10.00",
      "raw_row_truncated": false,
      "dry_run": true,
      "created_at": "2026-12-28T11:00:02Z"
    },
    {
      "error_id": "019a3f55-0000-7000-8000-000000000002",
      "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
      "file_index": 0,
      "file_name": "sample.csv",
      "row_number": 6,
      "byte_offset": 695,
      "error_code": "import_row_missing_identifier",
      "message": "no identifier resolved for row",
      "field": "profile.identifiers",
      "raw_row": ",,,[REDACTED],[REDACTED],TR,2026-06-06T13:00:00Z,product_viewed,2026-12-27T10:09:00Z,sku_5,5.00",
      "raw_row_truncated": false,
      "dry_run": true,
      "created_at": "2026-12-28T11:00:02Z"
    },
    {
      "error_id": "019a3f55-0000-7000-8000-000000000003",
      "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
      "file_index": 0,
      "file_name": "sample.csv",
      "row_number": 7,
      "byte_offset": 780,
      "error_code": "import_row_invalid_identifier",
      "message": "invalid email identifier at profile.identifiers[1]",
      "field": "profile.identifiers[1]",
      "raw_row": "cust_1007,[REDACTED],[REDACTED],[REDACTED],[REDACTED],TR,2026-07-07T14:00:00Z,product_viewed,2026-12-27T10:10:00Z,sku_6,7.50",
      "raw_row_truncated": false,
      "dry_run": true,
      "created_at": "2026-12-28T11:00:02Z"
    }
  ],
  "next_cursor": null
}
```

**Real run** (`options = {"dry_run":false,"dry_run_id":"019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12"}`; response after completion, `import_id = 019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13`):

```json
{
  "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13",
  "state": "completed",
  "dry_run": false,
  "dry_run_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
  "dry_run_passed": true,
  "source_type": "csv",
  "provider": "generic",
  "dsl_version": 1,
  "mapping_sha256": "2177aa254fef0eddfbfdec3fa043aad5ae9edd7ad7746b5dc28a00e757feb30b",
  "input_fingerprint": "sha256:c49783ca760109ab9beb905cca73f8bea1da8c8c1c7af4dc0a93898a7da06903",
  "backfill": true,
  "suppress_triggers": true,
  "file_count": 1,
  "total_bytes": 1027,
  "rows_read": 8,
  "rows_ok": 5,
  "rows_skipped": 0,
  "rows_errored": 3,
  "events_filtered": 1,
  "profiles_created": 5,
  "profiles_matched": 0,
  "profiles_merged": 0,
  "profiles_quarantined": 0,
  "events_ingested": 4,
  "events_duplicate": 0,
  "bytes_processed": 1027,
  "percent_complete": 100,
  "rows_per_second": 2310,
  "eta_seconds": 0,
  "error_summary": {
    "total": 3,
    "by_code": {
      "import_map_date_parse_failed": 1,
      "import_row_invalid_identifier": 1,
      "import_row_missing_identifier": 1
    }
  },
  "parity_status": "pass",
  "warnings": [],
  "report_path": "imports/019a3f2c-0000-7000-8000-000000000001/019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13/parity-report.json",
  "files": [
    {
      "file_index": 0,
      "file_name": "sample.csv",
      "size_bytes": 1027,
      "sha256": "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f",
      "byte_offset": 1027,
      "row_number": 8,
      "rows_read": 8,
      "state": "completed"
    }
  ],
  "last_error": null,
  "created_by": "019a3f2c-0000-7000-8000-0000000000aa",
  "created_at": "2026-12-28T11:04:00Z",
  "started_at": "2026-12-28T11:04:01Z",
  "updated_at": "2026-12-28T11:04:03Z",
  "completed_at": "2026-12-28T11:04:03Z"
}
```

**Parity report** (`GET /v1/imports/019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13/report`; `report_version: 1`):

```json
{
  "report_version": 1,
  "import_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13",
  "generated_at": "2026-12-28T11:04:04Z",
  "dry_run": false,
  "dry_run_id": "019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e12",
  "status": "pass",
  "checks": [
    {"name": "rows_accounted", "status": "pass", "source_value": 8, "open_engage_value": 8, "threshold": "equal"},
    {"name": "per_file_rows_accounted", "status": "pass", "source_value": 8, "open_engage_value": 8, "threshold": "equal"},
    {"name": "error_rate", "status": "pass", "source_value": 0.375, "open_engage_value": 0.375, "threshold": "<= 0.5"},
    {"name": "events_accounted", "status": "pass", "source_value": 5, "open_engage_value": 5, "threshold": "equal"},
    {"name": "expected_rows", "status": "pass", "source_value": 8, "open_engage_value": 8, "threshold": "equal"},
    {"name": "expected_events", "status": "pass", "source_value": 4, "open_engage_value": 4, "threshold": "equal"},
    {"name": "sample_verified", "status": "pass", "source_value": 5, "open_engage_value": 5, "threshold": "missing <= 0"},
    {"name": "sample_identifier_hash", "status": "pass", "source_value": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b", "open_engage_value": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b", "threshold": "equal"}
  ],
  "source": {
    "files": [
      {"file_index": 0, "file_name": "sample.csv", "size_bytes": 1027, "sha256": "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f", "bytes_read": 1027, "rows_read": 8}
    ],
    "rows_read": 8,
    "bytes_read": 1027
  },
  "open_engage": {
    "rows_ok": 5,
    "rows_skipped": 0,
    "rows_errored": 3,
    "events_filtered": 1,
    "profiles_created": 5,
    "profiles_matched": 0,
    "profiles_merged": 0,
    "profiles_quarantined": 0,
    "events_ingested": 4,
    "events_duplicate": 0
  },
  "accounting": {
    "rows_balanced": true,
    "events_balanced": true,
    "per_file": [
      {"file_index": 0, "rows_read": 8, "rows_ok": 5, "rows_skipped": 0, "rows_errored": 3}
    ]
  },
  "expected": {"rows": 8, "profiles": null, "events": 4},
  "sample": {
    "size_requested": 100,
    "rows_checked": 5,
    "rows_found": 5,
    "missing": 0,
    "identifier_hash_source": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b",
    "identifier_hash_db": "sha256:4f75eddaa0ea174647c9a2f80714f923a264da9851ad4f3f81028b22184fbd9b",
    "db_extra_identifiers": 0,
    "diffs": []
  },
  "sql_queries": [
    "SELECT import_id, state, rows_read, rows_ok, rows_skipped, rows_errored, events_ingested, events_duplicate, parity_status FROM app.import_jobs WHERE import_id = '019a3f2c-7b1e-7c3a-9f10-2a4b6c8d0e13';"
  ]
}
```

**Idempotent rerun**: submitting the same file and mapping again (without the previous job's data removed) gives `events_ingested: 0`, `events_duplicate: 4`, `profiles_matched: 5`, `profiles_created: 0`, `rows_errored: 3`, and parity still passes because `events_ingested + events_duplicate = 4` and rows are balanced.

### 14.2 Provider preset example outputs (per provider)

#### Braze example

Input: the two-line `braze_profiles.ndjson` and two-line `braze_events.ndjson` shown in §4.6.5.

Dry-run result (profiles):

```json
{
  "state": "completed",
  "dry_run": true,
  "dry_run_passed": true,
  "source_type": "ndjson",
  "provider": "braze",
  "rows_read": 2,
  "rows_ok": 2,
  "rows_skipped": 0,
  "rows_errored": 0,
  "events_filtered": 0,
  "profiles_created": 2,
  "profiles_matched": 0,
  "profiles_merged": 0,
  "profiles_quarantined": 0,
  "events_ingested": 0,
  "events_duplicate": 0,
  "error_summary": {"total": 0, "by_code": {}},
  "estimate": {"total_rows": 2, "total_rows_source": "estimated", "total_bytes": 640, "rows_per_second_sampled": 2600, "estimated_seconds": 0.001}
}
```

Events job (`braze/events.yaml`) with the two event lines: `rows_read: 2`, `rows_ok: 2`, `events_ingested: 2`, `profiles_matched: 2`, `profiles_created: 0`, dedupe hash fields `[external_id, event_name, occurred_at]`.

#### Insider One example

Input: the two-line `insider_profiles.csv` and `insider_events.csv` shown in §4.7.5.
- Profiles job: `rows_read: 2`, `profiles_created: 2`, `events_ingested: 0`.
- Events job: `rows_read: 2`, `events_ingested: 2`, `profiles_matched: 2` (identified via `insider_id` → `external_id`).
- Events older than retention → `event_out_of_retention` (quarantine); with default 30-day retention, an event dated 45 days ago is rejected.

#### dEngage example

Input: the two-line `dengage_contacts.csv` and `dengage_events_page_view.csv` shown in §4.8.5.
- Contacts job: `rows_read: 2`, `profiles_created: 2`.
- Events job (table `page_view_events`, `events.name.default: "page_view"`): `rows_read: 2`, `events_ingested: 2`, `profiles_matched: 2`.

#### Customer.io example

Input: the two-line `customer_io_people.csv` and `customer_io_events.ndjson` shown in §4.9.5.
- People job: `rows_read: 2`, `profiles_created: 2`; `source_created_at = 2025-01-01T00:00:00Z` / `2025-01-02T00:00:00Z` parsed from unix seconds (`1735689600`, `1735776000`).
- Events job: `rows_read: 2`, `events_ingested: 2`; the first row has `timestamp: 1798365900` (epoch seconds) and the second has an ISO-8601 string (`formats: ["epoch_s", "iso8601"]`).

#### Salesforce Marketing Cloud example

Input: the two-line `sfmc_contacts.csv` and `sfmc_events.csv` shown in §4.10.5.
- Contacts job: `rows_read: 2`, `profiles_created: 2`, paths use `$['Contact Key']`, `$['Email Address']`, `$['First Name']`, `$['Last Name']`.
- Events job: `rows_read: 2`, `events_ingested: 2`; `Event Date` parsed with `auto`; `properties` exclude the three mapped columns.

#### Salesforce Data Cloud example

Input: the two-line `data_cloud_unified_profiles.csv` and `data_cloud_engagement.csv` shown in §4.11.5.
- Unified profiles job: `rows_read: 2`, `profiles_created: 2` (external_id `UI_9f8a7b6c` / `UI_9f8a7b6d`).
- Engagement job: `rows_read: 2`, `events_ingested: 2`.

---

## 15. Cross-document references

| Document | What this spec relies on |
|---|---|
| `docs/specs/00-SPEC-INDEX.md` | Locked stack (§1), in-scope capabilities (§2.9), OUT_OF_SCOPE_V1 (§3), canonical identifiers/naming (§4), API surface (§5), data model (§6), latency/reliability targets (§7) |
| `docs/specs/01-api-contracts.md` | Auth header, RFC 9457 Problem Details `type` registry and `request_id`, pagination cursor format, ingest validation rules (`/v1/batch`), `Idempotency-Key` semantics, minimal Liquid subset for templates, `/v1/limits` response shape, consent API |
| `docs/specs/02-database-schema.sql` | Authoritative DDL for `events.events` (PK `(occurred_at, event_id)`), `events.ingest_dedupe`, `identity.profiles`, `identity.identifiers`, `identity.pii_vault`, `identity.merge_log`, `delivery.jobs`, `app.audit_log`, `app.usage_counters`; `app.import_jobs`, `app.import_files`, `app.import_errors` (single-org: no tenant column; see §7.1/§16.1) |
| `docs/specs/02-schema-notes.md` | Identity merge/unmerge rules, retention and partition drop, erasure semantics, index rationale |
| `docs/specs/04-security-and-reliability.md` | Authz (single-org), PII vault and master key hierarchy, key-destruction ledger outside backups, audit log format, DLQ conventions, file/storage security, rate limits |
| `docs/specs/06-test-strategy.md` | Migration/parity test matrix, contract tests against `/v1/batch`, DLQ/redaction tests, crash-resume tests |
| `docs/research/audit/FINAL-ACTION-PLAN.md` | Locked architecture, invariants I1–I8, profiles S/M/L, correctness/security constraints |
| `docs/research/audit/04-product-verdict.md` | Product scope: import added (C5/cut-keep-add list), PII vault key hierarchy (C10), no-silent-failure (C12) |
| `docs/research/05-MVP-AND-ROADMAP-V2.md` | v0.1 scope, golden path, acceptance gates |
| Competitor teardowns | `braze.md`, `insider-one.md`, `dengage.md`, `customer-io.md`, `salesforce-marketing-cloud.md` (§4.6–§4.11) |

---

## 16. Open questions and conflicts

1. **Schema placement of import tables (RESOLVED).** Import tables stay in the `app` schema: `app.import_jobs`, `app.import_files`, `app.import_errors` (§7.1), matching `02-database-schema.sql` exactly: no tenant column on any of the three tables; `import_jobs` unique index is `import_jobs_idempotency_uidx` on `(idempotency_key) WHERE idempotency_key IS NOT NULL`, `import_jobs_created_idx` on `(created_at DESC, import_id)`, and `import_jobs_active_idx` on `(created_at) WHERE state IN ('pending','running')`; `import_errors` unique is `(import_id, file_index, row_number, error_code)`. The advisory-lock key is the literal `'imports:single'`. The merged 02 DDL is authoritative for these names.
2. **`01-api-contracts.md` alignment (RESOLVED).** This spec follows 01's `type` base (`https://docs.openengage.dev/problems/<code>`), `instance` (`urn:openengage:request:<request_id>`), RFC 9457 shape, error codes (lowercase snake_case; import-specific extensions), `Idempotency-Key` semantics (§1.6: original status replayed byte-for-byte + `Idempotent-Replayed: true`; `idempotency_key_conflict`; `idempotency_in_progress`) and cursor pagination. 01 now lists the Import endpoints in §1.1 and `00-SPEC-INDEX.md` §5 lists them too. **Exactly five scopes exist system-wide** — `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read` — and 01's scope table, 04 §2.1.1 and 02's `app.api_keys.scopes` CHECK all use those five (imports: writes=`import:manage`, GETs=`read`).
3. **`POST /v1/imports/{import_id}/pause`** was added because the required state machine includes `paused` and `resume`; it is now in `00-SPEC-INDEX.md` §5 and `01-api-contracts.md` §1.1.
4. **`01-api-contracts.md` codes reused (RESOLVED):** `invalid_timestamp`, `event_out_of_retention`, `schema_violation`, `identifier_blocked`, `unsupported_media_type`, `payload_too_large`, `rate_limited`, `insufficient_scope`, `idempotency_key_conflict`. Import-specific codes are `import_*`; 01 §2.3 now references `03-migration-and-import.md` §8.2/§10.3 as the extension of the catalogue.
5. **Test-file size and dry-run sample.** The worked example's 8-row CSV uses `error_handling.max_error_rate: 0.5` and `parity.expected.rows: 8`; production default is `0.05`. Confirm tests don't mistake the example values for defaults.
6. **`salesforce-data-cloud.md` does not exist**; Data Cloud/Data 360 facts are taken from `docs/research/competitors/salesforce-marketing-cloud.md` (§1.3, §1.4, §2.1, §3.1).
7. **Identifier storage format.** `02-database-schema.sql` stores `identity.identifiers.value` as `identifier_type` + opaque value, where email/phone are 64-hex `HMAC-SHA-256(PII_HASH_KEY, type|normalized)` (no tenant component). Parity sample verification must go through the `ProfileStore`/identity normalization function (it needs `PII_HASH_KEY`), never raw SQL with raw email/phone (§11.2).
8. **Event retention for historical imports.** Events older than current retention are rejected (`event_out_of_retention`). Operators importing older history must raise `OPENENGAGE_RAW_RETENTION_DAYS` (default 30, allowed 7–90, deployment-level per `02-schema-notes.md` §3.2) before running. `events.ingest_dedupe` expires after 24 h (02 default `expires_at = now() + interval '24 hours'`); the event PK `(occurred_at, event_id)` provides idempotency for the full event retention.
9. **`06-test-strategy.md` §6 differences (RESOLVED; 06-test-strategy.md is authoritative for test IDs):**
   - Fixtures: an earlier 05 draft used single-file mixed CSV/NDJSON with columns `event_time` (Braze), `customer_id` (dEngage), `type: person/event` (Customer.io), `ActivityType` (Salesforce), and JSON-string cells (`properties`, `attributes`). This spec's presets use the file shapes documented in §4 (e.g., Braze NDJSON with `event_name`/`occurred_at`; SFMC `Contact Key`/`Event Name`/`Event Date`). The DSL can express those fixtures (use `parse_json` for JSON cells and `events.name.map` for `ActivityType`); the presets in §4 are canonical.
   - Parity report: this spec's canonical fields are `status: "pass"|"fail"` and `checks[].status` (§11.3), matching `06-test-strategy.md` §6.4.
   - DLQ report: this spec defines `GET /v1/imports/{import_id}/errors` items (`row_number`, `byte_offset`, `raw_row`, ...) and an export endpoint, matching `06-test-strategy.md` §6.
   - `MIG-007` is `Rollback via backup restore (automated row rollback is OUT_OF_SCOPE_V1)` and matches §12.3.
   - `MIG-004` resumes the same job via `openengage import resume <import_id>` (or `POST /v1/imports/{import_id}/resume`); uploaded files are immutable per import job: changing a stored file makes resume fail with `import_file_checksum_mismatch`, not 409.
   - Row error code names: this spec's canonical codes are `import_map_missing_field`, `import_row_malformed`, `import_map_value_too_long`, `import_map_transform_failed`, etc. (§10.3), plus `invalid_timestamp`, `identifier_blocked`, `schema_violation`, and `event_out_of_retention` from 01. Tests assert this spec's codes.
   - Audit event names: this spec uses 01's `<resource>.<past-tense>` pattern (`import.created`, `import.started`, `import.completed`, ...; §12.5), matching `06-test-strategy.md` MIG-013.
   - `import_id` format: this spec uses a bare UUIDv7 (`019a3f2c-...`), consistent with `uuidv7()` primary keys in 02; treat `import_id` as an opaque string.
10. **`04-security-and-reliability.md` §6.10 timeout (RESOLVED).** Admin write handler timeout is 30 s and HTTP `WriteTimeout` 30 s; the multipart import upload route is explicitly exempt with a streaming timeout of 3600 s (`OPENENGAGE_IMPORT_UPLOAD_TIMEOUT_SECONDS`, default 3600 s) and body caps 2 GiB per file / 10 GiB per job / 20 files (§7.5; 04 §6.10).
11. **`analytics.export_jobs`.** `02-schema-notes.md` lists `analytics.export_jobs` among tables used by import, but `analytics.export_jobs.kind` only has `segment_members`, `events`, `profile`, `dsar_access`, `audit_log` (no import error/report kind). This spec writes error exports and reports directly under `<OPENENGAGE_IMPORT_DIR>/...` and streams them on demand; no `analytics.export_jobs` row is created. If an import report export kind is desired, add it to 02's CHECK constraint.
12. **Source export field names.** Provider exports are tenant-configurable (Braze custom attributes, Customer.io custom attributes, SFMC DE columns, Data Cloud DMO fields, dEngage column naming). The presets target the documented identity fields and common column names; dry-run warnings/errors are the intended way to confirm exact headers. Field-name details beyond the cited sources are not verifiable from public docs and are marked in-text.
13. **Audit log actor fields.** §12.5 follows `02-database-schema.sql`'s `app.audit_log` (`event_type`, `actor_type`, `actor_id`, `subject_type`, `subject_id`, `payload`) and the hash-chain write path from `02-schema-notes.md` §2.1.
14. **`GET /v1/usage` extension.** This spec proposes adding `events_imported` and `profiles_imported` to the `UsageResponse` in `01-api-contracts.md` §3.13 (and `app.usage_counters` keys `imports.events_imported`, `imports.profiles_imported`). If 01 does not add them, usage for imports is visible only via `GET /v1/imports` counters. Also note 01's `GET /v1/limits` auth must be aligned to scope `read` (single-org five-scope model); the `imports` section described in §7.5 is added to that registry.

---

## 17. Sources and evidence

### 17.1 Primary sources (external facts)

- PostgreSQL 18 `COPY` (`ON_ERROR`, `REJECT_LIMIT`, `LOG_VERBOSITY`, `HEADER`, CSV): https://www.postgresql.org/docs/18/sql-copy.html — via Context7 `/websites/postgresql` (`sql-copy.html`, `release-18.html`).
- `pg_stat_progress_copy` columns (`bytes_processed`, `bytes_total`, `tuples_processed`, `tuples_excluded`, `tuples_skipped`): https://www.postgresql.org/docs/18/progress-reporting.html — Context7 `/websites/postgresql`.
- `uuidv7()` (UUID version 7, PostgreSQL 18): https://www.postgresql.org/docs/18/functions-uuid.html and release notes https://www.postgresql.org/docs/18/release-18.html — Context7 `/websites/postgresql`.
- Advisory locks (`pg_try_advisory_lock`, `pg_advisory_xact_lock`): https://www.postgresql.org/docs/18/functions-admin.html; https://www.postgresql.org/docs/18/explicit-locking.html — Context7 `/websites/postgresql`.
- RFC 4180 (CSV): https://www.rfc-editor.org/rfc/rfc4180
- RFC 9535 (JSONPath): https://www.rfc-editor.org/rfc/rfc9535
- RFC 9562 (UUIDs incl. UUIDv7): https://www.rfc-editor.org/rfc/rfc9562
- RFC 3339 (timestamps): https://www.rfc-editor.org/rfc/rfc3339
- YAML 1.2: https://yaml.org/spec/1.2.2/
- FIPS 180-4 (SHA-256): https://csrc.nist.gov/pubs/fips/180-4/upd1/final
- JSON Schema 2020-12 (deployment schemas; referenced): https://json-schema.org/draft/2020-12

### 17.2 Repo evidence (provider facts)

- `docs/research/competitors/braze.md` §1 (identifiers, limits), §2 (track, no idempotency), §3 (export limits, CSV import), §4 (backdated timestamps), §5 (Currents), §6 (pain points), Sources [S1][S2][S4][S6][S7][S8][S9][S10][S11][S14][S21][S33][S38][S40][S43].
- `docs/research/competitors/insider-one.md` §1 (identifiers/merges/array-of-objects), §2 (upsert, skip_hook, TTL, raw export), §6 #4 (silent partial ingestion), Gaps (retention ambiguity), Sources [S2][S5][S6][S7][S8][S12][S13][S14][S16][S25][S44].
- `docs/research/competitors/dengage.md` §1 (contacts/devices/contact_key/tags TTL), §2 (REST limits, IP allowlist, import/export limits, SendEvent, SDK), §3–§5, Sources [S2][S3][S4][S9][S10][S11][S12][S20][S21][S22][S35][S36].
- `docs/research/competitors/customer-io.md` §1 (identifiers, reserved attributes, limits, created_at), §2.1 (APIs, dedupe, rate limits), §2.3 (Pipelines vs Track), Sources [S1][S3][S4][S5][S6][S7][S8][S9][S11][S20].
- `docs/research/competitors/salesforce-marketing-cloud.md` §1.1–§1.4 (MCE contacts/DEs, Data 360 DLO/DMO/Unified Individual, identity resolution limits), §2.1 (ingestion/query APIs), §3.1 (activation targets), Sources [1][4][5][6][7][10][14][15][32][33][45][47][53].

### 17.3 Architecture/scope evidence

- `docs/specs/00-SPEC-INDEX.md` §1, §2.9, §3, §4, §5, §6, §7.
- `docs/research/audit/FINAL-ACTION-PLAN.md` §1.4 (D19, D23, D24), §3.3, §3.6, §3.7 (I1–I8), §3.8 (profiles).
- `docs/research/audit/03-stack-simplification.md` §3.3 (ports), §3.4 (flow boundaries), §3.6 (lease fencing, failure guarantees).
- `docs/research/audit/04-product-verdict.md` §1 (C10, C12, C14), §5 (cut/keep/add list: migration/import, consent, DSAR).
- `docs/research/05-MVP-AND-ROADMAP-V2.md` §1.1 (ingest/permissions/dedupe), §1.3 (golden path), §3.2 (performance gates).
- `docs/research/02-PROBLEMS-AND-SOLUTIONS.md` P8 (no 200 hiding failures), P9 (idempotency), P13 (backfill flag), P18 (retention), P39 (erasure).

### 17.4 Unverified items

- Provider export column names and JSON field names that are tenant-configurable (Braze export JSON keys, Customer.io export CSV columns, dEngage contact/event column names, Data Cloud DMO field API names) are not fixed by public documentation; presets use documented identity keys and common names, and dry-run validates headers/paths. Marked inline.
- Exact provider export date-format defaults are not documented in the teardowns; presets use `auto` (ISO-8601 → epoch_s → epoch_ms) and `parse_date("epoch_s")` where Customer.io documents unix seconds.
- `[UNVERIFIED]` performance of the batch-commit import path at 1M profiles has not been benchmarked; the v0.1 envelope targets in `00-SPEC-INDEX.md` §7 apply and are validated by the benchmark plan in `05-MVP-AND-ROADMAP-V2.md` §4.5.




