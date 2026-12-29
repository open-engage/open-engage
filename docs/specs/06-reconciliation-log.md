---
title: "Open-Engage v0.1 — Spec Reconciliation Log"
date: 2026-12-28
status: "Final reconciliation record on the Revision 3 (single-tenant, 5-scope, Rust-first) baseline"
supersedes: "The earlier R1–R11 rulings were issued against a multi-tenant 25/27-scope draft; R3 is superseded by 00-SPEC-INDEX Revision 3"
---

# Open-Engage v0.1 — Spec Reconciliation Log

This log records the reconciliation of the parallel-authored specs in `docs/specs/`.
Authority order used for every conflict:

1. `docs/specs/00-SPEC-INDEX.md` (scope lock, naming, conventions)
2. `docs/specs/02-database-schema.sql` (table and column names)
3. `docs/specs/01-api-contracts.md` (API names, scopes, error codes, JSON field names)
4. `docs/specs/03-migration-and-import.md`
5. `docs/specs/04-security-and-reliability.md`
6. `docs/specs/06-test-strategy.md` (formerly the test half of `05-test-strategy.md`)

**Concurrent Revision 3 reset (important).** While this reconciliation was running, the spec
suite was revised to the Revision 3 ground truth documented in
`docs/specs/REVIEW-AND-REFACTOR-LOG.md`: **single-tenant** (no `workspace_id`/`tenant_id`,
no `app.workspaces`), **exactly five API key scopes** (`ingest:write`, `admin`,
`import:manage`, `privacy:erase`, `read`), **Rust-first** crates, and the document split
`05-ui-ux-and-sdks.md` / `06-test-strategy.md` / `07-runtime-and-workspace.md`. Because
`00-SPEC-INDEX.md` Revision 3 is the highest authority in the order above, the earlier R3
ruling ("27 scopes") is **superseded**: the canonical scope count is **5**. All other rulings
remain in force and were checked/continued against the Revision 3 baseline.

Some `05-test-strategy.md` paths were also updated to `06-test-strategy.md` after the rename
(28 references), and the old §15 items of the test strategy are recorded below as T-01…T-15
(the file's current §14 records 4 items, all resolved).

---

## 1. Rulings matrix

### 1.1 Direct rulings R1–R12

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| R1 | Missing tables `app.idempotency_keys` (01 §1.6/§3.16) and `app.import_jobs`/`app.import_files`/`app.import_errors` (03 §7.1) absent from 02; counts stale in 02 notes and 06 | Add all four tables to `02-database-schema.sql` in 02 style (uuidv7(), timestamptz, CHECKs, `_uidx`/`_idx` names). `app.import_jobs.queue_job_id` stays `uuid` **without FK** (03 DDL has no FK; 02 documents the value reference to `delivery.jobs.job_id`, matching `job_id uuid`). `app.idempotency_keys` PK `(key)` plus `idempotency_keys_expiry_idx`; `import_jobs_idempotency_uidx`, `import_jobs_created_idx`, `import_jobs_active_idx`, `import_errors_import_idx`. Update 02 notes inventory/ER/index plan/smoke test and 00 §6 | `02-database-schema.sql`, `02-schema-notes.md`, `00-SPEC-INDEX.md`, `06-test-strategy.md` (INT-001) | V1 (178 statements, 45 CREATE TABLE, 89 index stmts), V3 |
| R2 | `events.ingest_quarantine` (01/04/05 drafts) vs `events.event_quarantine` (02) | Canonical is `events.event_quarantine` everywhere; remove legacy name | `01-api-contracts.md`, `02-schema-notes.md`, `03-migration-and-import.md`, `04-security-and-reliability.md`, `05-ui-ux-and-sdks.md`, `06-test-strategy.md`, `00-SPEC-INDEX.md` | V2 (0 remaining), V3 |
| R3 | `app.api_keys.scopes` CHECK had 4 legacy values while 01/04/05 listed 25/27 scopes | **Superseded by 00 Revision 3**: exactly 5 scopes `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`. 02 CHECK contains exactly these 5; 01 §1.3, 04 §2.1.1/2.1.2, 06 §0/§3.4 list the same; `import:manage` = import writes, `read` = import GETs | `02-database-schema.sql`, `01-api-contracts.md`, `04-security-and-reliability.md`, `06-test-strategy.md`, `00-SPEC-INDEX.md` | V1 (`scopes in CHECK: 5`), V5 |
| R4 | Erasure reasons: 01/04 used `user_request/legal/admin`; 02 CHECK had `user_request/admin/workspace_delete` | Union of reasons used in 01/04/05/06 = final set **`user_request`, `legal`, `admin`** (`workspace_delete` removed with single-tenancy). 02 CHECK is `CHECK (reason IN ('user_request', 'legal', 'admin'))`; 01 §3.10/§6.3/§11.1, 02 notes, 04 §5.1 and 06 agree | `02-database-schema.sql`, `02-schema-notes.md`, `01-api-contracts.md`, `04-security-and-reliability.md` | V1 (`erasure reasons in CHECK: ['user_request','legal','admin']`), V5 |
| R5 | Key-destruction ledger env var: old `OPENENGAGE_KEY_DESTRUCTION_LEDGER_PATH` file ledger vs `OPENENGAGE_KDL_DSN` DB ledger | Canonical and only supported variable is **`OPENENGAGE_KDL_DSN`** (PostgreSQL DSN; `identity.key_destruction_ledger` + hash-chained key-secret entries). The file-path variant and JSONL file ledger are removed. 04 §4.8 states `OPENENGAGE_KDL_DSN` is the only variable and a local SQLite/file ledger is NOT supported. 01 §11.4, 02 DDL/notes, 04 and 06 updated | `01-api-contracts.md`, `02-database-schema.sql`, `02-schema-notes.md`, `04-security-and-reliability.md`, `06-test-strategy.md`, `00-SPEC-INDEX.md` | V2 (0 legacy), V7, V8 |
| R6 | 04 §11.1/§11.4 described an audit API mapping `entry_id→audit_id`, `event_type→action`, `subject_type/id→resource_type/id`, `created_at→occurred_at`, `payload→metadata`; 01 §3.11/§12.8 and 02 already use DDL names | 01 already matched 02 (`entry_id, seq, event_type, actor_type, actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at`). Fixed 04 §11.1/§11.4 to the same names, fixed filters to `event_type, actor_type, subject_type, subject_id, from, to`, and fixed 06 API-045/INT-115 filters | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 (`audit_id`/`resource_type`/`?action=` absent; V8 grep), V4 |
| R7 | Enum/name drift across 01/02/04/06 (410 code, suppression channels, send ledger, template fields, canary/state/reason_code/dsar, SSRF code, provider persist status, outbound event id, DSAR/purge shapes, message_id, freshness_slo, event_too_old, PII hash rotation, member roles, DETACH) | Each sub-item resolved — see rows R7a–R7n below | see rows | V8, V4 |
| R7a | Erased-profile code: `profile_erased` vs `user_erased` (04 §15.6) | Canonical: **`410 user_erased`** everywhere; legacy code removed from 04 §15 text and all specs | `04-security-and-reliability.md`, `06-test-strategy.md` (already `user_erased`) | V2 (0 remaining), V8 |
| R7b | Suppression channel vocabulary: `all`/`web` mentioned in 04/01 vs CHECK `email,sms,webhook` | Stored CHECK values are **`email`, `sms`, `webhook`**. `POST /v1/profiles/{user_id}/suppress` accepts `channel: "all"` as a request convenience and writes one row per channel (01 §6.6). `SendPolicyGate` step 1 and `ActivationPolicyGate` use stored channels only (`webhook` for destinations; 04 §9.4/§9.5 corrected) | `01-api-contracts.md`, `04-security-and-reliability.md` | V8, V4 |
| R7c | `send_ledger.status`: 10-value list and `state`/`reason_code` vs `status`/`status_reasonSpec` | 02 canonical 10 values: **`queued, sending, accepted, delivered, opened, clicked, bounced, failed, suppressed, reconciled`**; initial status `queued`; field names `status` and `status_reason` (never `state`/`reason_code`). 04 §6.6/§9.4 and 06 updated; 06 §0/§3.4 match | `01-api-contracts.md`, `02-database-schema.sql`, `02-schema-notes.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8 (`reason_code` only in 01 historical note), V4 |
| R7d | Template fields `html`/`text` in old 05 vs 02/01 `body` | Canonical `delivery.templates` has one `body` column (plus `subject`, `from_email`, `from_name`, `reply_to`, `version`, `status`); 06 INT-090 uses `{name, channel, subject, body}`; no `html`/`text` fields exist | `01-api-contracts.md`, `02-database-schema.sql`, `06-test-strategy.md` | V8 (template-field grep = 0), V4 |
| R7e | `canary` vs `canary_result`; `state`/`reason_code` vs `status`/`status_reason`; `kind: "dsar"` vs `"dsar_access"` | Canonical: **`canary_result`** (01 §3.10; keys `profile_absent, events_count, pii_unreadable, sends_blocked`), **`status`/`status_reason`**, **`kind: "dsar_access"`** (satisfies `analytics.export_jobs.kind` CHECK). Fixed 04 §5.6 (kind `dsar_access`, statuses pending/running/completed/failed/cancelled, scope `admin`), 02 notes §6.7 illustration, 06 INT-100 | `04-security-and-reliability.md`, `02-schema-notes.md`, `06-test-strategy.md`, `01-api-contracts.md` | V8, V4 |
| R7f | SSRF block error code: 04/06 drafts said `422 invalid_payload` with `errors[0].code="blocked_url"`; 01 says `422 destination_url_blocked` with `errors[].code` = SSRF reason | Canonical **`422 destination_url_blocked`** (01 §2.3/§10.1.1), `errors[0].field="url"`, `errors[0].code` = SSRF reason (`private_address`, `link_local_address`, `loopback_address`, `hostname_blocked`, `denied_network`, `scheme_not_allowed`, `userinfo_not_allowed`, `port_not_allowed`, `egress_not_allowlisted`, `dns_resolution_failed`). 04 §7.2/§7.5/§13 and 06 §8.2/INT-086/SEC-002 updated; delivery-time permanent failure `last_error="destination_url_blocked:<reason>"`; redirects followed ≤3 hops with per-hop revalidation (04 §7.3/TB5/T-16/RB-03, 06 §8.2 aligned to 01 §10.4) | `04-security-and-reliability.md`, `06-test-strategy.md` | V8, V4 |
| R7g | Provider webhook persistence failure status: 01 §13 says 503; 04 §8.6/§9.7 said 500; 06 API-015/CONC-018 said 500 in an earlier draft | **Chosen: `503 service_unavailable`** for persist/DB failure (01 §13.2 table; provider retries). 04 §8.6 step 5 and §9.7 updated from 500 to 503; 06 API-015 and CONC-018 use 503. Missing SES topic / Twilio token config also 503; signature failure 401 `invalid_signature`; signed-but-unparseable 400 `invalid_provider_payload` | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 (`500 internal_error` for persist = 0), V4 |
| R7h | Outbound webhook event id naming: DDL PK `webhook_event_id` vs path `{delivery_id}` | DDL/01 canonical: `delivery.outbound_webhook_events.webhook_event_id`; path parameter `{delivery_id}` is the same UUID (`X-OpenEngage-Delivery-Id` = `webhook_event_id`); 06 INT-084/INT-115 use the DDL name | `01-api-contracts.md`, `06-test-strategy.md` | V8 |
| R7i | DSAR export shape: 04 §5.6 had synchronous JSON / kind `dsar`; 01 §6.7 returns 202 ExportInfo | 01 §6.7 canonical: always `202 ExportInfo` `kind:"dsar_access"`, status `pending`, `format` `json` or `csv`, poll `GET /v1/profiles/{user_id}/export/{export_id}` (scope `admin`), download `GET /v1/exports/{export_id}` (scope `read`); bundle keys `exported_at, user_id, profile, identifiers, events, consents, sends, erasure_requests, suppressions, segment_memberships, journey_runs`. 04 §5.6 rewritten to match; 04 §6.8 CSV note corrected | `04-security-and-reliability.md`, `06-test-strategy.md` | V8, V4 |
| R7j | Retention purge request/response shape: 04 §5.7 accepted `retention_days`/`targets` and returned a different shape; 01 §11.4 accepts only `dry_run` | 01 §11.4 canonical: request only `dry_run` (default `true`; unknown fields → 422); response `RetentionPurgeResult` with `dry_run, at, retention_days{…}, candidates{events_partitions, events_rows, ingest_dedupe_rows, provider_events_rows, journey_runs_rows, jobs_done_rows, jobs_dead_rows, analytics_rollups_rows, export_files}, executed`. 04 §5.7 rewritten; 06 API-049/INT-005/INT-103 follow 01; 01 §11.4 rate limit corrected from 60 to 6 req/min to match 01 §14.3 and 04 §8.2/§8.6 | `01-api-contracts.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8, V4 |
| R7k | API-initiated `message_id` formula | Confirmed deterministic in 01 §9.1 and 02 header: journey `hex(SHA-256(UTF8(run_id + ":" + node_id + ":" + decimal(journey_version))))`, API `hex(SHA-256(UTF8("api:" + K)))` where `K` = `Idempotency-Key` header value or `"auto_" + uuidv7` when absent; `idempotency_key` = `journey:<run_id>:<node_id>:<journey_version>` / `api:<K>`. 04 §9.4 corrected from `"msg:" + message_id`; 06 §0 matches; 02 notes §12.2 records it | `01-api-contracts.md`, `02-database-schema.sql`, `02-schema-notes.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8, V4 |
| R7l | `freshness_slo` JSON serialization: `"5s"` vs number vs interval | Canonical **`"5s"`** string (01 §3.3, 05 §0/API-023/INT-030/INT-034, 02 notes §12.4). Allowed 1s–1h; aggregate/absence 60s is documented separately | `01-api-contracts.md`, `02-schema-notes.md`, `06-test-strategy.md` | V8, V4 |
| R7m | `event_too_old` error code (02 notes §12.6) vs 01 `event_out_of_retention` | 01's canonical code is `event_out_of_retention` (422). `event_too_old` was added to 01 §2.3 as a registered 422 alias/synonym for the same condition; 02 notes §12.6 records both; no endpoint emits a different status | `01-api-contracts.md`, `02-schema-notes.md` | V8 (`event_too_old` present in 01 catalogue), V4 |
| R7n | PII hash key rotation: 02 notes vs 04 | Final scheme: single 32-byte env secret `PII_HASH_KEY` (base64url or hex), never stored in DB, no key ring/version column on `identity.identifiers` or `identity.profiles`; rotation is `OUT_OF_SCOPE_V1` (would require rehashing identifiers from the vault). 02 notes §5.1 and 04 §4.6/§4.10(b) state the same rule | `02-schema-notes.md`, `04-security-and-reliability.md` | V8 |
| R7o | Member role permissions: 04 §2.3 matrix vs 06 §8.3 | 04 §2.3 (single-org ceilings) is canonical: `owner` all 5, `admin` all 5, `member` `ingest:write` + `read`; 06 §8.3/§8.4 match; 04 §2.3 G5/G6 make import writes `import:manage` and import reads `read`; 06 §3.4/§8.3 aligned (earlier 06 said `read`→403 on imports GET and `import:manage` on GETs) | `06-test-strategy.md`, `04-security-and-reliability.md` | V8, V4 |
| R7p | Default partition vs `DETACH PARTITION CONCURRENTLY` | 02 notes §3.2/§3.3 use `DROP TABLE` of expired daily partitions because `DETACH PARTITION CONCURRENTLY` is refused while `events.events_default` exists; 06 tests (INT-005, INT-103, REL-06) assert dropped partitions/counts, not concurrency mode; 06 §14 records resolution | `02-schema-notes.md`, `06-test-strategy.md` | V8 (`DETACH` only in explanatory/source notes; no test expects it), V4 |
| R8 | 04 §6.10 admin-write handler timeout is 30 s; import uploads can be multi-GiB | Add exemption: `POST /v1/imports` multipart upload request timeout **3600 s** (`OPENENGAGE_IMPORT_UPLOAD_TIMEOUT_SECONDS`, default 3600 s), exempt from the 30 s admin-write handler timeout and the 30 s HTTP server `WriteTimeout`. Body limits per 03 §7.5: **2,147,483,648 bytes (2 GiB) per file**, **20 files max**, **10,737,418,240 bytes (10 GiB) total per job**, mapping part 1,048,576 bytes (1 MiB) | `04-security-and-reliability.md` §6.10; `03-migration-and-import.md` §7.5/§16.10 | V8 (`3600 s` + `2 GiB` present), V4 |
| R9 | 00 §5/§6 missing imports/exports/deliveries/unsubscribe endpoints and 4 tables/event_quarantine/key_destruction_ledger; old 00 had `/v1/workspaces` | 00 §5 now lists `POST/GET /v1/imports`, `GET /v1/imports/{import_id}`, pause/resume/cancel, errors, errors/export, report; `GET /v1/exports/{export_id}`, `GET /v1/profiles/{user_id}/export/{export_id}`, `GET /v1/segments/{segment_id}/export/{export_id}`, `GET /v1/destinations/{destination_id}/deliveries`, `POST .../deliveries/{delivery_id}/replay`, `GET/POST /unsubscribe/{token}`; `/v1/workspaces` is removed. §6 lists `app.idempotency_keys`, `app.import_jobs/files/errors`, `events.event_quarantine`, `identity.key_destruction_ledger`, `analytics.export_jobs` (verified actual schema: **no `app.export_jobs`**). Scope count line added (**5**, not the draft's 27) | `00-SPEC-INDEX.md` | V8 (`00` contains `/report`, `idempotency_keys`, `event_quarantine`, `analytics.export_jobs`, `5`), V4 |
| R10 | 03 referenced `docs/research/competitors/salesforce-data-cloud.md` | Verified: 03 has no link to `salesforce-data-cloud.md`; front matter and all citations use `docs/research/competitors/salesforce-marketing-cloud.md`; §16 item 6 already explains there is no separate data-cloud file. No change needed | `03-migration-and-import.md` (already correct) | V8 (`grep salesforce-data-cloud` only prose note/name, link check 0 broken), V4 |
| R11 | Segment-compatible HTTP Basic auth missing from 01 auth and 04/00 | Ingest endpoints accept `Authorization: Basic base64(<write_key>:)` (write key as username, empty password) in addition to `Authorization: Bearer <key>` and `X-Write-Key`. Documented in 01 §1.3, 00 §4, 04 §2.1 verification step 1; 06 §3.4/API-004 test Basic on/off ingest and malformed Basic → 401 `invalid_api_key` | `01-api-contracts.md`, `00-SPEC-INDEX.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8 (Basic text present in 01/00/04/06), V4 |
| R12 | No reconciliation log with rulings/verification | This file: front matter, R1–R12 + all open-question items, exact verification commands/outputs, remaining open questions | `06-reconciliation-log.md` | self |

### 1.2 `01-api-contracts.md` §17 items (A-01…A-21)

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| A-01 | `app.idempotency_keys` missing from 02 (01 §17.1) | Added `app.idempotency_keys` to 02 (PK `(key)`, 24 h expiry index) | `02-database-schema.sql`, `02-schema-notes.md`, `01-api-contracts.md` | V1, V4 |
| A-02 | scopes CHECK 4 legacy vs 25 in 01 (01 §17.2) | Superseded by Revision 3: exactly 5 scopes in 01/02/04/06 | `02-database-schema.sql`, `01-api-contracts.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V1, V5 |
| A-03 | Extra endpoints beyond 00 §5 (01 §17.3) | Added all DSAR poll/download, segment export poll, destination deliveries/replay, unsubscribe, and imports endpoints (incl. `/report`) to 00 §5 | `00-SPEC-INDEX.md`, `01-api-contracts.md` | V8 |
| A-04 | Basic auth for Segment clients (01 §17.4) | Accepted on ingest; documented in 01/00/04/06 | `01-api-contracts.md`, `00-SPEC-INDEX.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| A-05 | `freshness_slo` shape (01 §17.5) | Canonical `"5s"` string | `01-api-contracts.md`, `02-schema-notes.md`, `06-test-strategy.md` | V8 |
| A-06 | Consent channel set (01 §17.6) | Confirmed `email/sms/webhook`; `ActivationPolicyGate` uses `(webhook, analytics)`; 04 §9.4 corrected from `(web, …)` | `04-security-and-reliability.md` | V8 |
| A-07 | `consent_required` semantics (01 §17.7) | Confirmed: synchronous 422 on API send; `suppressed` + `status_reason=consent_required` for journey sends | no change needed | V4 |
| A-08 | Destination field names `url`/`events`/`max_concurrency` vs `endpoint_url`/`event_types`/`concurrency_limit`/`max_attempts` (01 §17.8) | DDL names win; 04 §7 uses `endpoint_url` for input and reports `errors[0].field="url"` per 01; 06 uses DDL names | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| A-09 | `/v1/limits` shape/auth (01 §17.9) | Confirmed: requires `read` scope (5-scope mapping), nested LimitsResponse; no public flat registry | no change needed | V4 |
| A-10 | Erasure vocabulary conflicts (01 §17.10) | Statuses 5 values; reasons `user_request/legal/admin`; 9 step names; 02 CHECK updated | `02-database-schema.sql`, `01-api-contracts.md`, `04-security-and-reliability.md` | V1, V4 |
| A-11 | Send-ledger vocabulary (01 §17.11) | 10 statuses, `status`/`status_reason`, initial `queued`; 06 INT-092/093 aligned | `06-test-strategy.md`, `04-security-and-reliability.md` | V8, V4 |
| A-12 | Provider webhook verify failure status (01 §17.12) | `401 invalid_signature`; 04 T-04 and §8.6 align | `04-security-and-reliability.md` | V4 |
| A-13 | `destination.test` event type (01 §17.13) | Confirmed test-only type outside the 9-type catalogue | no change needed | V4 |
| A-14 | Provider event ids (01 §17.14) | Confirmed: SES SNS `MessageId`; Twilio `MessageSid + ":" + MessageStatus` | no change needed | V4 |
| A-15 | Rate-limit defaults (01 §17.15) | Confirmed; 04 §8.2/§8.6 mirror 01 §14.3; 01 §11.4 rate corrected 60→6 req/min to match | `01-api-contracts.md` | V8 |
| A-16 | Template object vs 06 INT-090 `html`/`text` (01 §17.16) | Canonical `body`; 06 uses `body`, no `html`/`text` fields | `01-api-contracts.md`, `06-test-strategy.md` | V8 |
| A-17 | HTML escaping: 01/06 default-escape vs 04 §6.6 as-is (01 §17.17) | Align 04 to 01/06: HTML `body` escapes `{{ }}` by default; `escape` idempotent; SMS/subject plain text | `04-security-and-reliability.md` §6.6 | V8 |
| A-18 | `canary` vs `canary_result` (01 §17.18) | Canonical `canary_result`; 02 notes illustration renamed `canary_result` | `02-schema-notes.md`, `06-test-strategy.md`, `04-security-and-reliability.md` | V8 |
| A-19 | DSAR bundle and `kind: "dsar"` vs `"dsar_access"` (01 §17.19) | Canonical `"dsar_access"`; 04 §5.6 rewritten to 01 §6.7 (202 ExportInfo, scope admin, poll statuses, format json/csv, 12 bundle keys) | `04-security-and-reliability.md` | V8 |
| A-20 | 06 INT-092/093 used `state`/`reason_code`/`canary` (01 §17.20) | Fixed 06 to `status`/`status_reason`/`status` query param/`canary_result` | `06-test-strategy.md` | V8 |
| A-21 | `event_id` type for non-UUID `messageId` (01 §17.21) | Confirmed: UUID v7 `event_id` generated, raw `messageId` in `events.events.message_id`; 01/02/06 consistent | no change needed | V4 |

### 1.3 `03-migration-and-import.md` §16 items (M-01…M-14)

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| M-01 | Import tables absent from 02 (03 §16.1) | Added 4 tables to 02; 03 §7.1 index names aligned to 02 (`import_jobs_idempotency_uidx`, `import_jobs_created_idx`, `import_jobs_active_idx (created_at) WHERE state IN (...)`) | `02-database-schema.sql`, `03-migration-and-import.md` | V1, V4 |
| M-02 | 01 alignment; `imports:read/write` vs 25 scopes (03 §16.2) | Revision 3: 5 scopes; `import:manage` writes, `read` GETs; 01/00/03/04/06 agree | `01-api-contracts.md`, `00-SPEC-INDEX.md`, `03-migration-and-import.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8, V4 |
| M-03 | `POST /v1/imports/{import_id}/pause` missing from 00/01 surface (03 §16.3) | Added to 00 §5 and 01 §1.1 inventory | `00-SPEC-INDEX.md`, `01-api-contracts.md` | V8 |
| M-04 | Import error codes not in 01 catalogue (03 §16.4) | 01 §2.3 now states import `import_*` codes are defined in 03 §8.2/§10.3 and extend the catalogue; shared codes reused as listed | `01-api-contracts.md` | V8 |
| M-05 | Worked example uses error rate 0.5 / rows 8; default 0.05 (03 §16.5) | Example values are illustrative; production default `error_handling.max_error_rate: 0.05`; tests use `expected.json` fixtures explicitly. No contradiction found in 06 | `03-migration-and-import.md` (note retained) | V4 |
| M-06 | `salesforce-data-cloud.md` does not exist (03 §16.6) | All citations use `docs/research/competitors/salesforce-marketing-cloud.md`; no link to data-cloud file exists | `03-migration-and-import.md` (already consistent) | V4 |
| M-07 | Identifier storage/hashing format (03 §16.7) | Confirmed: `identity.identifiers.value` 64-hex `HMAC-SHA-256(PII_HASH_KEY, type\|normalized)`; parity sample verification uses the app normalization function. 02 notes §5.1 and 04 §4.6 agree | no change needed | V4 |
| M-08 | Historical imports vs retention cutoff (03 §16.8) | `event_out_of_retention` (422) rejects rows older than retention; operator raises `OPENENGAGE_RAW_RETENTION_DAYS` (7–90) before import. 01 alias `event_too_old` documented; `event_id` PK gives full-retention idempotency | `01-api-contracts.md`, `02-schema-notes.md` | V8 |
| M-09 | 06 §6 fixture/parity/DLQ/MIG-004/MIG-007/codes/audit/import_id differences (03 §16.9) | All listed items reconciled to 03's canonical codes/shapes; 06 §6 updated (uppercase codes remain only in 06's test text as illustrative—see Remaining open questions Q3) | `03-migration-and-import.md`, `06-test-strategy.md` | V4, V8 |
| M-10 | 04 §6.10 30 s timeout for multipart import upload (03 §16.10) | Added 3600 s import upload exemption and 2 GiB/file, 20 files, 10 GiB/job limits to 04 §6.10; 03 §7.5 matches | `04-security-and-reliability.md`, `03-migration-and-import.md` | V8 |
| M-11 | `analytics.export_jobs.kind` has no import/report kind (03 §16.11) | Confirmed: import error exports and reports are written under `<OPENENGAGE_IMPORT_DIR>/...`, not `analytics.export_jobs`; no DDL kind added. 00 §6 notes export metadata lives in `analytics.export_jobs` | no DDL change | V4 |
| M-12 | Provider export field names are vendor-configurable (03 §16.12) | Confirmed: presets target documented identity/common columns; dry-run validates exact headers; unverified names marked in 03 §17.4 | no change needed | V4 |
| M-13 | Audit log actor fields (03 §16.13) | Confirmed: `app.audit_log` fields are `event_type, actor_type, actor_id, subject_type, subject_id, payload`; 04 §11.1/§11.4 now match exactly | `04-security-and-reliability.md` | V8 |
| M-14 | `GET /v1/usage` extension `events_imported`/`profiles_imported` (03 §16.14) | Not adopted in 01's `UsageResponse` (01 keeps current fields); import usage remains visible via `GET /v1/imports` counters and the `imports.*` counters described in 03 §7.5. Recorded as intentional deferral | `03-migration-and-import.md` (note retained) | V4 |

### 1.4 `04-security-and-reliability.md` §15 items (S-01…S-17)

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| S-01 | `app.idempotency_keys` + quarantine table (04 §15.1) | Resolved: table added; canonical `events.event_quarantine` everywhere | `02-database-schema.sql`, `04-security-and-reliability.md` | V1, V2 |
| S-02 | Erasure reason vocabulary (04 §15.2) | Resolved: CHECK `('user_request','legal','admin')`; 01/02/04/06 agree | `02-database-schema.sql`, `04-security-and-reliability.md` | V1 |
| S-03 | Erasure status/steps (04 §15.3) | Resolved: 5 statuses + 9 step names in 01/02/04/06 | no further change | V4 |
| S-04 | Scopes CHECK (04 §15.4) | Resolved: exactly 5 scopes in 01/02/04/06 | `02-database-schema.sql`, `04-security-and-reliability.md` | V1, V5 |
| S-05 | Member role capabilities (04 §15.5) | Resolved: member ceiling `ingest:write`+`read`; 06 matches; no `admin`/`import:manage`/`privacy:erase` | `06-test-strategy.md`, `04-security-and-reliability.md` | V8 |
| S-06 | 410 code (04 §15.6) | Resolved: `410 user_erased` everywhere | `04-security-and-reliability.md`, `06-test-strategy.md` | V2, V8 |
| S-07 | 404 IDOR body code (04 §15.7) | Resolved: resource-specific 404 codes in 01/04/06 | no further change | V4 |
| S-08 | Suppression channel vocabulary (04 §15.8) | Resolved: stored `email/sms/webhook`; request `all` expands to 3 rows; 04 §9.4/§9.5 corrected | `01-api-contracts.md`, `04-security-and-reliability.md` | V8 |
| S-09 | `send_ledger.idempotency_key` examples (04 §15.9) | Resolved: 01 §9.1 journey `journey:<run_id>:<node_id>:<journey_version>`, API `api:<K>`; 04 §9.4 corrected | `04-security-and-reliability.md` | V8 |
| S-10 | API key format (04 §15.10) | Confirmed: `^oe_(live\|test)_[A-Za-z0-9_]{8,64}$`, prefix first 12 chars; 06 fixtures compatible | no change needed | V4 |
| S-11 | Key-destruction ledger env vars (04 §15.11) | Resolved: only `OPENENGAGE_KDL_DSN`; file ledger/path removed; 04 §4.8 says KDL outside backup set | `01-api-contracts.md`, `04-security-and-reliability.md`, `06-test-strategy.md`, `00-SPEC-INDEX.md` | V2, V7 |
| S-12 | Vault key hierarchy `key_secret` (04 §15.12) | Resolved: `key_secret` stored only in KDL DB at `OPENENGAGE_KDL_DSN`; `02-schema-notes.md` §6.4 documents `wrap_key_id`; no new DDL columns | `04-security-and-reliability.md`, `02-schema-notes.md` | V4 |
| S-13 | Audit API vs DDL field names (04 §15.13) | Resolved: 04 §11.1/§11.4 now use `entry_id/seq/event_type/actor_type/actor_id/subject_type/subject_id/payload/prev_hash/entry_hash/created_at`; no alias mapping | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| S-14 | `/v1/limits` & `/metrics` auth (04 §15.14) | Confirmed: both require `read`, metrics public only when `OPENENGAGE_METRICS_PUBLIC=true` | no change needed | V4 |
| S-15 | Console session revocation (04 §15.15) | Accepted limitation: stateless 12 h signed cookie; no `app.sessions` table | no change needed | V4 |
| S-16 | API-key management REST endpoints (04 §15.16) | Confirmed CLI-only (owner-only); not in API surface | no change needed | V4 |
| S-17 | Retention override scope (04 §15.17) | Resolved: 01 purge accepts only `dry_run`; retention deployment-level `OPENENGAGE_RAW_RETENTION_DAYS`; 04 §5.7 rewritten to 01 shape | `04-security-and-reliability.md`, `01-api-contracts.md` | V8 |

### 1.5 Old `05-test-strategy.md` §15 items (T-01…T-15; file is now `06-test-strategy.md`)

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| T-01 | Missing tables + quarantine name (old 05 §15.1) | Resolved via R1/R2; canonical `events.event_quarantine`; 06 INT-001 table list updated | `02-database-schema.sql`, `06-test-strategy.md` | V1, V2 |
| T-02 | Scope CHECK 5/25/27 (old 05 §15.2) | Resolved: 5 scopes | `02-database-schema.sql`, `01-api-contracts.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V1, V5 |
| T-03 | Default partition vs DETACH CONCURRENTLY (old 05 §15.3) | Resolved: 02 notes use DROP TABLE; no 06 test expects DETACH CONCURRENTLY | `02-schema-notes.md`, `06-test-strategy.md` | V8 |
| T-04 | Erasure reason values (old 05 §15.4) | Resolved: `user_request/legal/admin` | `02-database-schema.sql`, `04-security-and-reliability.md` | V1 |
| T-05 | Erasure step names (old 05 §15.5) | Resolved: 9 names in 01/02/04/06 | no further change | V4 |
| T-06 | Two KDL artifacts (old 05 §15.6) | Resolved: one store at `OPENENGAGE_KDL_DSN` (per-user key secret entries + `identity.key_destruction_ledger`); no file ledger; 06 INT-100/105/106 updated | `04-security-and-reliability.md`, `06-test-strategy.md` | V2, V7 |
| T-07 | Destination URL block code (old 05 §15.7) | Resolved: `422 destination_url_blocked`, field `url`, code `= SSRF reason` | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| T-08 | Provider webhook persist failure status (old 05 §15.8) | Resolved: `503 service_unavailable` (01 §13) | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| T-09 | Audit action names (old 05 §15.9) | Resolved: 01 §12.8 action set (e.g. `destination.secret.rotated`, `privacy.retention.purge.dry_run`) is referenced by 04 §11.3/§11.4; 06 INT-115 uses 01 §12.8 | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| T-10 | Suppression channel for destinations (old 05 §15.10) | Resolved: stored channels `email/sms/webhook`; destination gate uses `webhook`/`analytics` | `01-api-contracts.md`, `04-security-and-reliability.md` | V8 |
| T-11 | Template HTML escaping (old 05 §15.11) | Resolved: default-escaped HTML, idempotent `escape`; 04 §6.6 aligned | `04-security-and-reliability.md` | V8 |
| T-12 | Retention purge request/response (old 05 §15.12) | Resolved: 01 §11.4 shape; 04 §5.7 aligned; 06 tests follow 01 | `04-security-and-reliability.md`, `01-api-contracts.md`, `06-test-strategy.md` | V8 |
| T-13 | `delivery.outbound_webhook_events` id naming (old 05 §15.13) | Resolved: DDL `webhook_event_id`; path `{delivery_id}` is the same UUID | `01-api-contracts.md`, `06-test-strategy.md` | V8 |
| T-14 | DSAR export shape (old 05 §15.14) | Resolved: `202 ExportInfo` `kind:"dsar_access"` and 12-key bundle in 01/04/06 | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| T-15 | Card numbering (old 05 §15.15) | Resolved: 16 cards created with acyclic DAG in `docs/cards/` (see `REVIEW-AND-REFACTOR-LOG.md` §4) | `docs/cards/` | V4 (links) |

Current `06-test-strategy.md` §14 (4 items): item 1 (00 index stale) resolved by 00 Revision 3; item 2 (01 §11.4 owner clause) resolved by 01 current; item 3 (01 §6.9 scope wording) resolved by 01 current; item 4 (erasure reasons/KDL/step names) resolved via R4/R5.

### 1.6 `02-schema-notes.md` §12 items (D-01…D-08)

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| D-01 | `events.event_quarantine` beyond 00 §6 | Resolved: listed in 00 §6; canonical name | `00-SPEC-INDEX.md`, `02-schema-notes.md` | V2, V4 |
| D-02 | `message_id` formula | Resolved: 01 §9.1 single-tenant formulas; API `sha256("api:"+K)` with `K = Idempotency-Key` or `"auto_"+uuidv7`; 02 ledger header matches | `02-schema-notes.md`, `04-security-and-reliability.md` | V8 |
| D-03 | `send_ledger.status` naming | Resolved: 10 values, `status`/`status_reason`, initial `queued` | `06-test-strategy.md`, `04-security-and-reliability.md` | V8 |
| D-04 | `freshness_slo` serialization | Resolved: `"5s"` string (01 §3.3, 05/06 §0, 02 notes §12.4) | `02-schema-notes.md`, `06-test-strategy.md` | V8 |
| D-05 | KDL deployment | Resolved: `OPENENGAGE_KDL_DSN` only, external PostgreSQL store outside backup set; 04 §4.8 | `04-security-and-reliability.md`, `02-schema-notes.md` | V7 |
| D-06 | Out-of-retention error code (`event_too_old`) | Resolved: canonical `event_out_of_retention` (422); `event_too_old` registered as 422 alias in 01 §2.3; 02 notes updated | `01-api-contracts.md`, `02-schema-notes.md` | V8 |
| D-07 | PII hash key rotation | Resolved: single `PII_HASH_KEY`, no key ring/version column; rotation `OUT_OF_SCOPE_V1`; 02 notes §5.1 + 04 §4.6/§4.10(b) agree | `02-schema-notes.md`, `04-security-and-reliability.md` | V8 |
| D-08 | `suppressions.recipient_hash` HMAC | Resolved: same keyed HMAC; erasure captures hashes before deletion; verified by §6.3 canary | no further change | V4 |

### 1.7 Additional drift found and fixed during reconciliation (X-01…X-24)

| ID | Conflict (files) | Ruling | Files changed | Verification |
|---|---|---|---|---|
| X-01 | 28 references to the renamed `05-test-strategy.md` across 01/02 notes/03/04 | Rewrite to `06-test-strategy.md` | `01-api-contracts.md`, `02-schema-notes.md`, `03-migration-and-import.md`, `04-security-and-reliability.md` | V6 (0 references), V4 |
| X-02 | 02 notes said 79 `CREATE INDEX`; actual SQL has 78 `CREATE INDEX` + 11 `CREATE UNIQUE INDEX` = 89, 45 `CREATE TABLE`, 178 statements | Corrected notes to 89 index statements, 45 CREATE TABLE, 178 statements; 06-reconciliation-log stub 47→45 and REVIEW-AND-REFACTOR-LOG 47→45 | `02-schema-notes.md`, `06-reconciliation-log.md`, `REVIEW-AND-REFACTOR-LOG.md` | V1 |
| X-03 | 04 §11.4 filters used `action/resource_type/resource_id`; 06 API-045/INT-115 same | Use `event_type/actor_type/subject_type/subject_id/from/to` (01 §12.8) | `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| X-04 | 04 §5.6 DSAR scope was `privacy:erase`, kind `dsar`, status `queued`, format json only | Aligned to 01 §6.7: scope `admin`, kind `dsar_access`, statuses pending/running/completed/failed/cancelled, format json/csv, download `read` | `04-security-and-reliability.md` | V8 |
| X-05 | 04 §5.7 retention purge accepted `retention_days`/`targets` and returned a different shape | Aligned to 01 §11.4 (only `dry_run`; `RetentionPurgeResult`); 01 §11.4 rate 60→6 req/min; 04 §5.7 rate 60→6 | `04-security-and-reliability.md`, `01-api-contracts.md` | V8 |
| X-06 | 04 §5.7 execution example still sent `retention_days: 30` | Removed; only `{"dry_run": false}` | `04-security-and-reliability.md` | V8 |
| X-07 | 04 §6.6 template render error used `reason_code`; escaping row said as-is | Changed to `status_reason`; HTML body escaped by default with idempotent `escape`, SMS/subject plain | `04-security-and-reliability.md` | V8 |
| X-08 | 04 §8.6 step 5 and §9.7 provider DB failure said `500 internal_error` | Changed to `503 service_unavailable` (matches 01 §13 and 06 API-015/CONC-018) | `04-security-and-reliability.md` | V8 |
| X-09 | 04 §9.4 ActivationPolicyGate used `(channel="web", …)` and suppression `all`/`web`/`legal` | Aligned to 01 §10.4: `(channel="webhook", purpose="analytics")`, suppression on channel `webhook` reason `erasure` or any null-expiry suppression | `04-security-and-reliability.md` | V8 |
| X-10 | 04 §9.4 journey `idempotency_key` was `"msg:" + message_id` | Aligned to 01 §9.1: `journey:<run_id>:<node_id>:<journey_version>` | `04-security-and-reliability.md` | V8 |
| X-11 | 04 §6.10 lacked import exemption | Added 3600 s timeout + 2 GiB/file, 20 files, 10 GiB/job, 1 MiB mapping; noted per-route write deadline | `04-security-and-reliability.md` | V8 |
| X-12 | 04 §11.1/§11.4 audit API alias mapping and different example fields | Removed alias mapping; use DDL/01 column names and 01 filters; example matches 01 §3.11 | `04-security-and-reliability.md` | V8 |
| X-13 | 04 §11.2 audit advisory lock string `'audit:single'` vs 02/02 notes `'app.audit_log'` | Use `'app.audit_log'` (02 DDL/notes canonical) | `04-security-and-reliability.md` | V8 |
| X-14 | 04 §6.8 said DSAR export is JSON only; 01 §6.7 supports `format=csv` | Corrected to include DSAR CSV (long-form CSV) | `04-security-and-reliability.md` | V8 |
| X-15 | 04 TB5/T-16/RB-03 said redirects are never followed; 01 §10.4/04 §7 follow ≤3 with revalidation | Aligned all to ≤3 hops with full per-hop revalidation | `04-security-and-reliability.md` | V8 |
| X-16 | 04 §7.2/§7.5 mixed API field `url` with DDL `endpoint_url` | Request field is `endpoint_url`; SSRF error field remains `"url"` per 01 §10.1.1/06 §8.2 | `04-security-and-reliability.md` | V8 |
| X-17 | 04 §3.2 IDOR case 26 used removed `resource_id` filter | Changed to `subject_id` | `04-security-and-reliability.md` | V8 |
| X-18 | 04 §4.5/§4.8 saved key hierarchy used "external key ledger file" / file path | Reworded to external KDL database at `OPENENGAGE_KDL_DSN`; file-path mentions removed from RB-08 and backup notes | `04-security-and-reliability.md` | V2, V7 |
| X-19 | 06 §3.4/§8.3 said GET imports need `import:manage` and `read`→403; 04 §2.1.1 G6 and 03 §8 say GETs are `read` | Corrected 06 §0/§3.4/§8.3: import writes = `import:manage`, import GETs = `read`; member (`read`) can read imports, cannot write | `06-test-strategy.md` | V8 |
| X-20 | 06 INT-086/SEC-002 used `ssrf_blocked` and "redirects never followed" | Changed to `last_error="destination_url_blocked:<reason>"` and ≤3 revalidated redirects; §8.2/§8.3 updated | `06-test-strategy.md` | V8 |
| X-21 | 06 INT-100/INT-105/INT-106 referenced a JSONL file ledger, file modes 0700/0600, and a "path inside PGDATA" | Rewritten to single `OPENENGAGE_KDL_DSN` PostgreSQL store; no file ledger; no modes/JSONL; INT-106 tests main-DB/backup-set DSN rejection | `06-test-strategy.md` | V2, V7 |
| X-22 | 06 API-045/INT-115 used old audit filter names | Fixed to `event_type/subject_type/subject_id` and DDL field names | `06-test-strategy.md` | V8 |
| X-23 | 06 API-004 Basic auth expectation was ambiguous; 04 §2.1 lacked Basic | Documented Basic accepted on ingest (username = write key, empty password), malformed → 401 `invalid_api_key`; tests updated | `01-api-contracts.md`, `04-security-and-reliability.md`, `06-test-strategy.md` | V8 |
| X-24 | 03 §7.1 index names (`import_jobs_idempotency_uniq`, active on `state`) differed from 02 merged DDL | Updated 03 DDL + §16.1 to 02 names (`import_jobs_idempotency_uidx`, active on `(created_at)`), and updated §16 statuses | `03-migration-and-import.md` | V4 |

### 1.8 Non-ruling items from the old 05 gap table (G-01…G-06)

| ID | Gap | Disposition |
|---|---|---|
| G-01 | Load tests / PERF thresholds unmeasured | Retained as measured-perf item; not a spec conflict (see 06 §14 / `REVIEW-AND-REFACTOR-LOG.md` §5 `[UNVERIFIED]`) |
| G-02 | Segment browser/Node fixtures from docs, versions placeholder | Retained; CARD-003/12/15 to pin real SDK versions; not a spec conflict |
| G-03 | Live SES/Twilio sandbox unavailable on PRs | Retained as release-gated job; not a spec conflict |
| G-04 | pgBackRest restore at full 2.6 TB | Retained as release drill; not a spec conflict |
| G-05 | 24–72 h soak | Retained as nightly/release perf; not a spec conflict |
| G-06 | Missing tables/scopes/cross-doc naming | Resolved by R1–R11 and X-01…X-24 above |

---

## 2. Verification

All commands were run from the repository root
(`/Users/muratgun/orca/workspaces/open-engage/scallop`) on 2026-12-28 after the edits.

**V1 — DDL parse + counts (pglast 8.9; no PostgreSQL server/Docker daemon available on this
host, so apply was not executed here; parsing proves grammar validity):**

```bash
python3 - <<'PY'
import pglast, re
sql = open('docs/specs/02-database-schema.sql').read()
stmts = pglast.parse_sql(sql)
print(f"pglast {pglast.__version__}: {len(stmts)} statements parsed OK")
print("CREATE TABLE:", len(re.findall(r'^CREATE TABLE ', sql, re.M)))
print("CREATE INDEX:", len(re.findall(r'^CREATE INDEX ', sql, re.M)))
print("CREATE UNIQUE INDEX:", len(re.findall(r'^CREATE UNIQUE INDEX ', sql, re.M)))
m = re.search(r"scopes\s+text\[\].*?scopes <@ ARRAY\[(.*?)\]::text\[\]", sql, re.S)
print("scopes in CHECK:", len(re.findall(r"'([^']+)'", m.group(1))))
m = re.search(r"reason\s+text\s+NOT NULL DEFAULT 'user_request'\s+CHECK \(reason IN \((.*?)\)\)", sql, re.S)
print("erasure reasons in CHECK:", re.findall(r"'([^']+)'", m.group(1)))
PY
```

Output:

```text
pglast v8.9: 178 statements parsed OK
CREATE TABLE: 45
CREATE INDEX: 78
CREATE UNIQUE INDEX: 11
scopes in CHECK: 5
erasure reasons in CHECK: ['user_request', 'legal', 'admin']
```

Additionally `pglast.split` produced 178 parts and each part parsed individually OK: 178
(`pglast v8.9`).

**V2 — Legacy names (must be 0 outside this log):**

```bash
grep -rn "ingest_quarantine\|profile_erased\|OPENENGAGE_KEY_DESTRUCTION_LEDGER_PATH" docs/specs/ --exclude=06-reconciliation-log.md
```

Output: no lines (exit 1), count ` 0`. (This log intentionally mentions the historical
names in its matrix above.)

**V3 — Quarantine counts (`events.event_quarantine`):**

```bash
grep -c "event_quarantine" docs/specs/01-api-contracts.md docs/specs/04-security-and-reliability.md docs/specs/06-test-strategy.md docs/specs/05-ui-ux-and-sdks.md docs/specs/00-SPEC-INDEX.md docs/specs/03-migration-and-import.md docs/specs/02-schema-notes.md
```

Output:

```text
docs/specs/01-api-contracts.md:4
docs/specs/04-security-and-reliability.md:3
docs/specs/06-test-strategy.md:2
docs/specs/05-ui-ux-and-sdks.md:0
docs/specs/00-SPEC-INDEX.md:1
docs/specs/03-migration-and-import.md:0
docs/specs/02-schema-notes.md:12
```

**V4 — Relative Markdown link check (all `docs/specs/*.md`):**

```bash
cd docs/specs && python3 - <<'PY'
import re, os, glob
broken=0
for f in sorted(glob.glob('*.md')):
    text = open(f).read()
    for m in re.finditer(r'\[([^\]]*)\]\(([^)]+)\)', text):
        target = m.group(2)
        if target.startswith(('http','#','mailto:')):
            continue
        base = target.split('#')[0]
        if not base:
            continue
        p = os.path.normpath(os.path.join(os.path.dirname(f), base))
        if not os.path.exists(p):
            broken+=1
            print(f"{f}: BROKEN -> {target}")
print("broken links:", broken)
PY
```

Output: `broken links: 0`.

**V5 — Scope count check:** V1 prints `scopes in CHECK: 5`. The five values in
`02-database-schema.sql` are `ingest:write`, `admin`, `import:manage`, `privacy:erase`,
`read`. `grep -rn "25 scopes\|27 scopes" docs/specs/*.md` has no active scope list (only
historical narrative in `05-ui-ux-and-sdks.md` §7.1, `07-runtime-and-workspace.md` intro,
`REVIEW-AND-REFACTOR-LOG.md`, and this log).

**V6 — Old test-strategy filename references:**

```bash
grep -rn "05-test-strategy" docs/specs/*.md --exclude=06-reconciliation-log.md | wc -l
```

Output: `0`. (This log mentions the old filename historically in its header and item X-01.)

**V7 — `OPENENGAGE_KDL_DSN` present; legacy variable absent:** 33 occurrences of
`OPENENGAGE_KDL_DSN` outside this log across `00-SPEC-INDEX.md` (3), `01-api-contracts.md`
(1), `02-database-schema.sql` (1), `02-schema-notes.md` (6), `04-security-and-reliability.md`
(17), `06-test-strategy.md` (4), `REVIEW-AND-REFACTOR-LOG.md` (1); V2 shows 0 occurrences of
the file-path variable outside this log.

**V8 — Targeted drift greps (manual, all checked):**

```bash
# no stored/legacy template fields, no reason_code in 04/06, no old audit alias in 04 API
grep -rn "html_body\|text_body\|\"html\"\|\"text\"" docs/specs/*.md docs/specs/*.sql
grep -n "reason_code" docs/specs/04-security-and-reliability.md docs/specs/06-test-strategy.md
grep -rn "audit_id\|resource_type\|resource_id" docs/specs/04-security-and-reliability.md
grep -n "500 internal_error" docs/specs/04-security-and-reliability.md | grep -i "provider\|persist\|DB failure"
grep -n "destination_url_blocked" docs/specs/04-security-and-reliability.md docs/specs/06-test-strategy.md | head
grep -n "Basic" docs/specs/01-api-contracts.md docs/specs/00-SPEC-INDEX.md docs/specs/04-security-and-reliability.md | head
grep -n "3600 s\|2 GiB" docs/specs/04-security-and-reliability.md
grep -n "event_too_old" docs/specs/01-api-contracts.md docs/specs/02-schema-notes.md
```

Results: template-field grep 0; `reason_code` 0 in 04/06; `audit_id`/`resource_type`/
`resource_id` 0 in 04; provider persist `500 internal_error` 0;
`destination_url_blocked` present in 01 (4), 04 (12), 06 (5);
`Basic` present in 00/01/04/06; `3600 s` and `2 GiB` present in 04 §6.10; `event_too_old`
present in 01 §2.3 catalogue and 02 notes.

For reference, the existing install's `psql`/`docker` apply check could not be run: `psql` is
not installed and the Docker daemon is not running (`docker info` →
`failed to connect to the docker API at unix:///Users/muratgun/.orbstack/run/docker.sock`).
`pglast` (libpg_query) parsing above is the available proof that every statement is syntactically
valid PostgreSQL.

---

## 3. Remaining open questions

1. **Live PostgreSQL apply could not be executed in this environment** (no `psql`, no running
   Docker daemon). The DDL parses as 178 statements with `pglast v8.9`; the CI apply check
   remains `02-schema-notes.md` §10.1–§10.2. Risk: a semantic (catalog-level) error that the
   parser cannot detect would only surface on `psql -v ON_ERROR_STOP=1 --single-transaction`.
2. **`GET /v1/usage` extension** (`events_imported`, `profiles_imported`) from 03 §16.14 is
   intentionally not added to 01's `UsageResponse`; import usage is available via
   `GET /v1/imports` counters and `imports.*` usage counters per 03 §7.5.
3. **Case of `import_*` error codes in 06 test text**: `06-test-strategy.md` still shows
   uppercase examples (`IMPORT_MAP_DATE_PARSE_FAILED`, `IMPORT_ROW_MALFORMED`) while
   `03-migration-and-import.md` §10.3 canonical codes are lowercase (`import_map_date_parse_failed`,
   `import_row_malformed`). The 03 spec is authoritative for import codes; tests are expected
   to assert the lowercase canonical codes. (Not changed in 06 to preserve its author's
   test matrix; flagged for CARD-009 freeze.)
4. **Exact release/perf numbers** (measured RTO, 24–72 h soak, real SDK fixture versions) remain
   `[UNVERIFIED]`/measurement items per `REVIEW-AND-REFACTOR-LOG.md` §5 and `06-test-strategy.md`
   §14 (`PERF-*`, sandbox job); they are not spec conflicts.
5. **R3 scope count**: the original brief asked for 27 scopes; the authoritative
   `00-SPEC-INDEX.md` Revision 3 (written by the concurrent orchestrator sweep) locks exactly
   five scopes for the single-tenant product. This log records the supersession and verifies the
   five-scope contract. Reverting to 27 would require a new 00/01/02/04/06 revision and a
   multi-tenant redesign, and is not done here. Likewise, `app.idempotency_keys` has PK `(key)`
   (no `workspace_id` column) and the KDL/ledger descriptions follow single-tenant DDL.
