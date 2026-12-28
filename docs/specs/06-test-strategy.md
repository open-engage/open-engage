---
title: "Open-Engage v0.1 — Test Strategy"
status: "Authoritative for test IDs, fixtures, CI gates and release evidence"
date: 2026-12-28
owner: "Reviewer 5 — Task Cards & Test Gatekeeper"
inputs:
  - docs/specs/01-api-contracts.md (current at re-read 2026-12-28)
  - docs/specs/02-database-schema.sql (current at re-read 2026-12-28)
  - docs/research/audit/FINAL-ACTION-PLAN.md
  - docs/research/audit/04-product-verdict.md §§5–6
---

# Open-Engage v0.1 — Test Strategy

How v0.1 is proven. Single source of test IDs. Every card in `docs/cards/` cites IDs
from this file in `## Mandatory Real Tests`; a card is not done while any cited test
is red, skipped, or absent. **No test may assert only "returns 200"** — every case
below names Fixture/Setup → Action → Negative condition → Exact assertions
(HTTP status + Problem Details `code`, DB row states/counts, log redaction).

**Ground-truth overrides (2026-12-28, win over 00/01/02 where they still differ —
see §14):** single-org (no tenant column, no tenant table, no tenant UI, no
`GET /v1/workspaces`); scopes exactly `ingest:write`, `admin`, `import:manage`,
`privacy:erase`, `read`; Rust-first crates (`crates/domain`, `crates/contracts`,
`crates/storage`, `crates/engine`, `crates/migrators`, `crates/connectors`,
`crates/testkit`, `apps/api`, `apps/worker`, dashboard embedded in the binary);
SDKs `sdks/web-js`, `sdks/android` (Kotlin), `sdks/ios` (Swift), `sdks/server-rust`.
Stock PostgreSQL 18 only; own `delivery.jobs` queue; own journey state machine;
SES required, Twilio required, SendGrid later; signed webhooks; Meta = v0.2
(Destination port + webhook + mock now); console read-only v0.1.

Envelope (release gates, §9): 1M profiles; 1K eps sustained 24–72h; 5K burst 60s;
ack p95 ≤150ms / p99 ≤300ms; segment membership p95 ≤5s, absence ≤60s; timer
wake ≤30s; event-wait ≤5s; handoff ≤30s; webhook→caps ≤60s; policy gate
p95 ≤100ms; erasure key ≤60s / hot ≤5min / full ≤24h; restore canary required.

---

## 0. Terminology locks used by every test below

| Thing | Locked value |
|---|---|
| Scopes (5 only, = current 01 §1.3) | `ingest:write` (ingest POSTs), `read` (**all** GETs incl. erasure list/detail, audit-log, import list/detail/errors/errors-export/report, export poll/download, `/metrics`, limits/usage; segment/template previews; `include_pii` needs `admin`), `admin` (mutating admin except erasure/imports, **incl. DSAR export create**), `import:manage` (import writes: `POST /v1/imports` and pause/resume/cancel only), `privacy:erase` (`DELETE /v1/profiles/{id}`, erasure create, retention purge dry+execute). Creator-role ceilings: owner=all 5, admin=`read,admin,import:manage,privacy:erase`, member=`ingest:write,read` (`app.roles` by `user_id`) |
| `delivery.send_ledger.status` | `queued, sending, accepted, delivered, opened, clicked, bounced, failed, suppressed, reconciled` |
| `delivery.jobs.status` | `pending, processing, completed, failed, dead` |
| `delivery.outbound_webhook_events.status` | `pending, delivering, delivered, failed, dead, cancelled` |
| `identity.deletion_requests.status` | `pending, in_progress, completed, failed, cancelled`; steps (§4.8): `block_sends, destroy_dek, delete_identity_rows, delete_events, delete_delivery_rows, delete_analytics_rows, destination_delete, canary_reads, audit_bundle`, each `pending, in_progress, completed, failed, skipped` |
| `identity.consents.channel/status` | channel `email, sms, webhook`; status `granted, denied, revoked`; source `api, import, webhook, system` |
| `identity.profiles.status` | `active, merged, erased`; identifiers `email, phone, anonymous_id, external_id, device_id` |
| `identity.merge_log` | action `merge, unmerge, quarantine`; status `applied, reverted, open, resolved, dismissed` |
| `app.audit_log` fields | `seq, entry_id, event_type, actor_type (user, api_key, system), actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at` — no tenant column; `entry_hash = hex(sha256(prev_hash\|seq\|event_type\|subject_type\|subject_id\|payload::text\|created_at_utc))`, genesis `prev_hash` = 64×`0` (§4.8, SEC-011) |
| Journey `message_id` | `hex64(sha256(UTF8(run_id + ":" + node_id + ":" + decimal(journey_version))))`; `idempotency_key = "journey:{run_id}:{node_id}:{journey_version}"` |
| API-send `message_id` | `hex64(sha256(UTF8("api:" + K)))`, `K` = `Idempotency-Key` header or `"auto_"+uuidv7`; `idempotency_key = "api:{K}"` |
| Provider-webhook persist failure | **503** `service_unavailable` (current 01 §13: missing config **and** persist failure → 503 so provider retries; never 2xx before durable persist). Signature failures → 401 `invalid_signature`; signed-but-unparseable → 400 `invalid_provider_payload` |
| Segment freshness | every segment object: `mode` (`incremental`\|`static`), `rule_version` ≥1, `evaluated_at`, `reconciled_at` (null ok), `freshness_slo` default `"5s"`, `member_count_exact`, `member_count_computed_at` |
| Segment preview | sample (indexed `LIMIT`, ≤`limit`) + count from `segments.segment_membership`/rollup; exact event-window count is **async**: `estimate:true` → `count_exact:false`, `job_id` non-null (§4.5 INT-034) |
| Micro-batch | ingest commits ≥50 events/tx, ≤500/tx or 5ms wait; ack only after commit |
| DSAR | `POST /v1/profiles/{user_id}/export {format: json\|csv}` → 202 ExportInfo `kind:"dsar_access"`; bundle keys exactly: `exported_at, user_id, profile, identifiers, events, consents, sends, erasure_requests, suppressions, segment_memberships, journey_runs` |
| Retention purge | `POST /v1/privacy/retention/purge {dry_run?: bool=true}` → 200 `{dry_run, at, retention_days{events:30,…}, candidates{…}, executed}`; unknown field → 422 |

## 1. Test ID scheme, philosophy, harness

| Prefix | Area | Location | CI stage |
|---|---|---|---|
| `API-###` | Contract: OpenAPI, schemas, errors, headers, pagination, idempotency, signatures | `crates/testkit/tests/contract/` `[UNVERIFIED: exact path chosen by CARD-001]` | `contract` |
| `INT-###` | Real PostgreSQL 18 integration | `crates/testkit/tests/integration/` `[UNVERIFIED]` | `integration` |
| `CONC-###` | Races/chaos: kill, lease, restart, poison, shutdown | `crates/testkit/tests/chaos/` `[UNVERIFIED]` | `chaos` |
| `MIG-###` | Import parity | `crates/testkit/tests/migration/` `[UNVERIFIED]` | `migration` |
| `SDK-###` | SDKs (§7) | per-SDK dirs | `sdk` |
| `SEC-###`/`REL-###` | Security/reliability (§8) | `crates/testkit/tests/security/` `[UNVERIFIED]` | `security` |
| `PERF-###` | Load gates (§9) | `bench/v0.1/` | `perf-smoke`/`perf-full` |
| `E2E-###`/`OPS-###` | Golden path, compose, ops | `tests/e2e/`, `tests/ops/` `[UNVERIFIED]` | `e2e`/`ops` |

Rules (normative):
1. **Executable form.** Each test: named fixture → action → at least one negative
   case → assertions on status/`code`, DB rows/counts, and (where PII/secrets are
   touched) absence in body+logs. A test that cannot fail is deleted in review.
2. **Real dependencies** for INT/CONC/MIG/SEC/E2E: stock `postgres:18` (18.7 pin),
   real `delivery.jobs` claim SQL (`FOR UPDATE SKIP LOCKED`, `lease_id`/`lease_until`
   fencing, `clock_timestamp()`), real HTTP via spawned binary or real router,
   real local disk (`OPENENGAGE_EXPORT_DIR`), fake SES/Twilio/sink HTTP servers
   with call logs. No in-memory DB, no mocked queue, no handler-direct calls.
3. **IDs permanent.** Rust test fn = `test_<id>_<behavior>` e.g.
   `test_int_011_duplicate_message_id_three_times_one_event` (`API-013` → `cargo test api_013`).
   JS/Kotlin/Swift test names carry the ID string. Tombstones (§7.4) keep the ID row.
4. **No skips in gates** (`#[ignore]`, `test.skip`, `@Ignore` on a gate ID = CI fail, grep-checked).
   No CI retries for gate tests; flake = fail, quarantine ≤24h with issue + §14 note, blocks release.
5. **Determinism:** `TZ=UTC`, fixture clock anchor `2026-12-28T12:00:00Z`, seeded PRNG
   (`--seed 42`), fixed fixture IDs (§10). Sync via `testkit.wait_for(deadline, pred, dump)`
   (25ms poll), never fixed sleeps. Test clock/pause hooks only in test builds.
6. **Isolation:** one fresh database (or snapshot restore) per INT/CONC test;
   factories in `crates/testkit` register cleanup; parallel tests never share rows.
7. **Bug-fix rule:** regression test fails on parent commit, passes with fix, named
   with bug ref; CI `regression-proof` job checks it out and asserts red→green.
8. **Coverage floors** (release): `crates/domain|engine|storage|connectors` ≥90% lines
   on changed packages, workspace ≥80% excl. generated/migrations; web-js ≥90%
   stmts/≥85% branches; android/ios/server-rust ≥85% lines `[UNVERIFIED: tooling per SDK card]`.
   Coverage never substitutes for a missing mandatory ID.

Harness env (exact, test-only secrets):
```bash
OPENENGAGE_DATABASE_URL=postgres://openengage:openengage@127.0.0.1:5432/openengage_test
OPENENGAGE_MASTER_KEY=<32-byte unpadded base64url, test-only>
PII_HASH_KEY=<32-byte unpadded base64url, test-only>
OPENENGAGE_KDL_DSN=postgres://openengage:openengage@127.0.0.1:5432/openengage_kdl_test
OPENENGAGE_EXPORT_DIR=$TMP/exports
OPENENGAGE_WORKER_POLL=50ms OPENENGAGE_LEASE_TTL=2s OPENENGAGE_RAW_RETENTION_DAYS=30
```
Missing/malformed master or hash key → exit 2, message names the var, never echoes value.
Postgres harness: CI service `postgres:18` pinned digest preferred; testcontainers-rs
alternative is `[UNVERIFIED]` (API not verified — CARD-001 must verify or pick service container).

## 2. Tooling choices per surface

| Surface | Runner | Real-dependency notes |
|---|---|---|
| Rust (`crates/*`, `apps/*`) | `cargo test` (+ nextest `[UNVERIFIED]`) | service `postgres:18`; fake SES/Twilio/sink in `crates/testkit` |
| web-js | Node 22 + vitest/jsdom; Playwright Chromium for reload tests | real server records requests |
| android (Kotlin) | **Robolectric** for PR-gate unit/queue tests; **instrumented emulator** for process-death/persistence (nightly+release) `[UNVERIFIED: Robolectric/emulator API — CARD-013 verifies]` | Recommendation: Robolectric gate (fast, no device farm) + emulator process-death test; do not gate PRs on emulator flakiness |
| ios (Swift) | XCTest unit + simulator integration (`xcodebuild test`) `[UNVERIFIED: runner image]` | process-death = kill app/sim restart in simulator test |
| server-rust | `cargo test` vs real server + fault proxy | retries the server itself returns |

## 3. Contract tests (`API-###`)

### 3.1 Surface
Ingest `POST /v1/{identify,track,page,screen,group,alias,batch}`; profiles
`GET /v1/profiles/{user_id}`, `GET …/events`, `DELETE …`, `POST /v1/profiles/merge`,
`POST /v1/profiles/merges/{merge_id}/unmerge`, `POST …/suppress`, `POST …/export`,
`GET …/export/{export_id}`, `GET /v1/exports/{export_id}`; consents
`POST/GET /v1/profiles/{user_id}/consents`; segments CRUD + `preview`, `members`
(GET/POST), `snapshot`, `reconcile`, `export` (+poll); journeys CRUD/validate/
activate/pause/trigger, runs list/get/cancel; templates CRUD+preview;
`POST /v1/messages/send`, `GET /v1/messages`; destinations CRUD/test/deliveries/
replay; imports (`03` §8 shape) create/list/get/pause/resume/cancel/errors/
errors/export/report; privacy erasure create/list/get, retention purge;
`GET /healthz|/readyz|/metrics|/openapi.json`, `GET /v1/limits`, `GET /v1/usage`,
`GET /v1/audit-log`; `POST /webhooks/providers/{ses,twilio}`;
`GET/POST /unsubscribe/{token}`. `GET /v1/workspaces` → 404 `not_found` (§14).

### 3.2–3.3 Errors (normative for tests)
RFC 9457 `application/problem+json`: `type=https://docs.openengage.dev/problems/<code>`,
`title`, `status`==HTTP, `detail` (no PII), `instance=urn:openengage:request:<request_id>`,
`code`, `request_id` (== `X-Request-Id`), `errors[]` `{field,code,message}`.
Codes asserted by API-005 (HTTP=`code`): 400 `invalid_json, missing_identity,
invalid_payload, invalid_unsubscribe_token, invalid_provider_payload`; 401
`missing_credentials, invalid_api_key` (unknown/**revoked/expired**),
`invalid_signature`; 403 `insufficient_scope, forbidden`; 404 `not_found,
profile_not_found, segment_not_found, journey_not_found, journey_run_not_found,
template_not_found, destination_not_found, erasure_request_not_found,
merge_not_found, export_not_found, delivery_not_found` (no tenant-not-found code);
405 `method_not_allowed`; 409 `duplicate_event, idempotency_key_conflict,
idempotency_in_progress, merge_conflict, unmerge_not_latest,
unmerge_window_expired, journey_not_active, journey_reentry_blocked,
journey_trigger_mismatch, run_not_cancellable, segment_in_use,
erasure_in_progress, erasure_not_pending, export_not_ready, export_failed,
delivery_not_replayable`; 410 `user_erased, export_expired`; 413 `payload_too_large`;
415 `unsupported_media_type`; 422 `invalid_payload, invalid_timestamp,
event_out_of_retention, schema_violation, invalid_cursor, invalid_rule,
invalid_journey, invalid_template, consent_required, recipient_suppressed,
identifier_blocked, destination_url_blocked, segment_not_static, segment_not_dynamic`;
429 `rate_limited, quota_exceeded` (+`Retry-After`, `X-RateLimit-*`); 500
`internal_error`; 503 `service_unavailable` (readiness/backpressure/provider-config/
**provider persist failure**). Batch per-record codes: §0 + `identity_quarantined`.

### 3.4 Auth/scope matrix (single-org; replaces all role bundles)
Keys: `Authorization: Bearer <key>` everywhere under `/v1/*`; ingest also
`X-Write-Key` or Basic `base64(<key>:)` (Bearer wins; X-Write-Key/Basic ignored
off-ingest). Missing → 401 `missing_credentials`; unknown/revoked/expired →
401 `invalid_api_key` + `WWW-Authenticate: Bearer realm="openengage"`.
Public: `/healthz`, `/readyz`, `/openapi.json`, unsubscribe, provider webhooks
(signature-verified).

| Scope | Endpoints (exhaustive, = current 01 §1.3) |
|---|---|
| `ingest:write` | POST identify/track/page/screen/group/alias/batch |
| `read` | **All GETs**: profiles/events/consents, segments list/detail/members, journeys list/detail/runs + journey-run, templates list/detail, messages, destinations list/detail/deliveries, exports poll/download (both kinds), privacy erasure list/detail, audit-log, imports list/detail/errors/errors-export/report, `/v1/limits`, `/v1/usage`, `/metrics` (unless public); POST segment preview; POST template preview |
| `admin` | Merge/unmerge/suppress; POST consents; segment create/update/delete/members-POST/snapshot/reconcile/export-create; journey create/update/activate/pause/trigger/cancel; template create; message send; destination create/update/delete/test/replay; **DSAR export create**; `include_pii=true` |
| `import:manage` | Import writes only: `POST /v1/imports`, `POST /v1/imports/{import_id}/pause`, `/resume`, `/cancel`. Import GETs require `read` (matches 00 §4, 01 §1.3, 03 §8, 04 §2.1.1/G6). |
| `privacy:erase` | DELETE profiles/{id}; POST privacy/erasure; POST privacy/retention/purge (dry-run **and** execute) |

Creator-role ceilings (`app.roles` by `user_id`): owner=all 5; admin
=`read,admin,import:manage,privacy:erase`; member=`ingest:write,read`. A key's
scopes must ⊆ creator role's scopes (issuance check, SEC-003); endpoints check
the *key's* scope only. Retention purge dry-run and execute both require
`privacy:erase` only (no extra owner-role clause; 01 §11.4 current).

Scope check runs **before** existence checks: wrong-scope key → 403
`insufficient_scope` (detail names required scope) for existing *and* non-existing
ids alike (no oracle). Unknown-scope at key creation → 422. Roles (`owner`/`admin`/`member`) exist only as creator ceilings for key issuance and for console sessions; API endpoints check the key's scope, not a per-endpoint role.

### 3.5 Cases (Fixture → Action → Negative → Exact assertions)

| ID | Case | Exact assertions (incl. negatives) |
|---|---|---|
| API-001 | `GET /openapi.json` | 200 JSON, `openapi=3.1.0`, `info.title=Open-Engage API`, `version=0.1.0`, `ETag=sha256(body)`; every §3.1 (method,path) present; no undocumented `/v1/*` route in router dump; every error refs ProblemDetails |
| API-002 | One valid call per §3.1 endpoint | each 2xx validates vs its schema (0 errors); each error vs ProblemDetails schema |
| API-003 | `POST /v1/nope`, `DELETE /v1/track`, `GET /v1/workspaces` | 404 `not_found` Problem (never HTML); wrong method 405 `method_not_allowed`+`Allow`; workspaces path 404 |
| API-004 | Auth matrix: none, blank Bearer, unknown, **revoked**, **expired**, X-Write-Key on/off ingest, Basic on/off ingest, malformed Basic, both headers one invalid | missing→401 `missing_credentials`; unknown/revoked/expired/malformed Basic→401 `invalid_api_key` (identical body); X-Write-Key and Basic 200 on ingest, 401 off-ingest; Authorization wins over X-Write-Key |
| API-005 | One trigger per §3.3 code | status+media-type+all 8 fields; `status`==HTTP; no PII/stack/SQL in `detail` |
| API-006 | `POST /v1/segments` invalid rule (2 errors) | 422 `invalid_rule`; exact `errors[]` fields/codes from fixture (e.g. `invalid_window`, `rule_depth_exceeded`) |
| API-007 | Single ingest ×6 types | 200 `{accepted:true,duplicate:false,quarantined:false,event_id,message_id,user_id,received_at}`; `event_id` v7 (`uuid_extract_version=7` via DB check in INT); `user_id ~ ^usr_[0-9a-f]{32}$`; identify/alias write 0 event rows (INT-010) |
| API-008 | Boundaries: 32768/32769B single; 512000/512001B batch; 2500/2501 items; 100/101-char messageId; 256/257 userId | at-limit accepted; +1 → 413 `payload_too_large` / 422 `invalid_payload`; oversized batch item→202 per-record `payload_too_large`; 0 partial rows on envelope rejects |
| API-009 | `properties.unknown` default vs strict schema | default 200 stored; strict violation 202 `accepted:false,quarantined:true`, `errors[0].code=schema_violation`; INT-015 row counts |
| API-010 | Timestamps: Z, +03:00 offset, garbage, now+6min, older than retention | normalized `…Z`; garbage/future→422 `invalid_timestamp`; old→422 `event_out_of_retention`; 0 rows on rejects |
| API-011 | Same `messageId` 3× single `/v1/track`; 3rd with **different payload** | 1st 200; 2nd/3rd 409 `duplicate_event`, `errors[0].field=messageId`; still 1 event row (INT-011) — payload mismatch does **not** create a second event |
| API-012 | Ingest limit 100/s (override), 200 req/1s | all 200/429; 429 `rate_limited`, `Retry-After≥1`, `X-RateLimit-Remaining=0`; accepted ≤100; next second 200 |
| API-013 | Pagination: 60 segments; limit 50/200/0/201/abc; cursor page2; bad cursor; `?foo=bar` | page1 50+cursor; page2 10+null; 0/201/abc→422 `invalid_payload`; bad/tampered cursor→422 `invalid_cursor`; unknown query ignored 200 |
| API-014 | Unknown body field on admin POST | 422 `invalid_payload`, `errors[0]={field:"foo",code:"invalid_payload",message:"unknown field"}`; 0 rows |
| API-015 | Provider webhooks: valid SNS (json+text), tampered, bad cert URL, wrong TopicArn, missing topic/token env, valid/tampered/asserted Twilio, **DB-down persist failure** | valid→200 `{"received":true}` **after** row; bad sig/cert/topic→401 `invalid_signature`, 0 cert fetches for bad host; signed-unparseable→400; missing config→**503 `service_unavailable`**; persist failure→**503 `service_unavailable`**, 0 rows, retry after recovery→200+1 row (CONC-018) |
| API-016 | Outbound delivery of all 9 event types to sink | headers `X-OpenEngage-{Event-Id,Event-Type,Delivery-Id,Attempt,Timestamp(±5s),Signature:v1=<64hex>}`; `HMAC_SHA256(secret, ts+"."+raw)` matches; body exactly `event_id,type,occurred_at,data` (**no tenant field**) |
| API-017 | RFC4231 case2 + fixed worked vector (recomputed) | exact hexes; 1-byte body change fails verify |
| API-018/019 | Segment browser `identify` / Node `track` fixtures (real SDK captures, §10) | 200; unknown top-level (`_metadata`, `sentAt`, `context`) tolerated, not echoed/stored in properties; raw `messageId` preserved |
| API-020 | Batch identify+track+missing-identity | 202 `{received:3,accepted:2,duplicates:0,rejected:1,errors[0].index=2,code=missing_identity,messageId:null}` |
| API-021 | Ops: healthz/readyz/metrics/limits/usage | healthz 200 no-auth; readyz 200/503 shapes; metrics `text/plain; version=0.0.4` with `read` (or public flag → no-auth 200; `ingest:write`-only→403); limits/usage 200 with `read`, 403 with `ingest:write`-only |
| API-022 | Errors with key/PII canaries + fault-hook 500 | body+logs contain **none** of: raw key, master/hash keys, provider secrets, email/phone canary, stack, SQL |
| API-023 | Freshness on segment list/detail/preview/members/snapshot/static | every object has §0 freshness fields; `freshness_slo="5s"` default; static `mode=static` |
| API-024 | Content-Type: text/plain, missing, `json; charset=utf-8`; JSON on Twilio | 415 `unsupported_media_type` ×3 rejects; charset variant 200; Twilio form 200 |
| API-025 | Batch `{"batch":{}}`, `[]`, unknown item type | all 400 `invalid_payload`; 0 rows |
| API-026 | `Idempotency-Key` admin writes (segments/journeys/templates/destinations/merge/erasure/messages-send): replay same; **same key different body**; 10 concurrent same; invalid `"bad key"` | same→byte-identical status/body/`Location` + `Idempotent-Replayed:true`, 1 DB row (INT-116); different→409 `idempotency_key_conflict`; in-flight→409 `idempotency_in_progress`+`Retry-After:1`; invalid→422 field `Idempotency-Key`. Scope is global-per-key (single-org), no second-org reuse case |
| API-027 | Tampered/foreign cursor (decode, flip byte, replay after cursor secret rotation) | 422 `invalid_cursor`; never returns rows |
| API-028 | Creates/preview/reconcile/export/erasure/DELETE | 201+`Location`; snapshot 201; preview 200; reconcile/export/erasure 202+ids; DELETE 204 zero-body |
| API-029 | Post-erasure: GET profile/events/consents, direct send | GETs 410 `user_erased`; send 410/blocked reason, 0 provider calls; no PII in body |
| API-030 | Naming sweep all admin responses | keys `^[a-z][a-z0-9_]*$`; timestamps end `Z`; ids opaque strings; **no tenant key anywhere** |
| API-031 | Unknown top-level ingest fields (`_metadata`, body `writeKey`) | 200; ignored, not stored, not echoed |
| API-032 | `GET /v1/limits` shape/defaults (`read` vs `ingest:write`-only) | 200 `LimitsResponse` keys match 01 §3.12 minus tenant field (e.g. `ingest.max_request_bytes:32768`, `dedupe_window_seconds:86400`, `retention.raw_events_days:30`, `webhooks.max_attempts:8`, backoff `[5,30,120,600,3600,21600,86400]`); no-scope→403 `insufficient_scope` |
| API-033 | `X-Request-Id` valid / invalid chars / absent | valid echoed in header+body+log; invalid replaced by server v7; absent→v7 |
| API-034 | 201/202/204 bodies | full resource / id+status / 0 bytes respectively |
| API-035 | Provider content-types (SNS json+text; Twilio form; JSON-on-Twilio) | SNS both 200; Twilio form 200; JSON→415 |
| API-036 | Batch 2 valid+1 dup+1 missing-id+1 bad-ts | 202 `received:5,accepted:2,duplicates:1,rejected:2`, indices ascending, codes exact; `received==accepted+duplicates+rejected` |
| API-037 | Key creation/list/errors | raw key only in create response; metadata `api_key_id,key_prefix,scopes,created_at,expires_at,revoked_at`; raw key 0× in logs/DB dump |
| API-038 | 9 outbound payloads to sink | each `data` matches 01 §10.2 catalogue (ids/types only, no tenant field) |
| API-039 | All `*_id` fields | strings (UUID or `usr_/evt_/oe_` prefixes); no integer ids |
| API-040 | OpenAPI components | `bearerAuth`+`writeKey`; ProblemDetails/Profile/Event/Segment/JourneyRun/SendLedgerRecord/Template/Destination/Import present; no unresolved `$ref`; no tenant schema |
| API-041 | Fuzz all endpoints wrong body/method/query | every 4xx/5xx `application/problem+json`, never HTML/text |
| API-042 | Success headers `/v1/*` | `application/json`, `X-Request-Id`, `X-RateLimit-*` (except healthz/readyz which omit) |
| API-043 | Boundary map (=API-008 at-limit vs +1) | 200vs413, 202vs413, 202vs422, 200vs422 as §API-008 |
| API-044 | Unsubscribe GET/POST/bad/expired/erased/repeat | GET 200 html no state change; POST 200 text `unsubscribed`, consent `(email,marketing)=denied` src `system`, suppression `email/unsubscribe/system`, open runs exited `unsubscribed`; repeat POST 200 idempotent; bad/expired→400 `invalid_unsubscribe_token`; erased→410 |
| API-045 | `GET /v1/audit-log?event_type=segment.updated` (`read` vs `ingest:write`-only vs none) | read 200 newest-first paginated fields §0 with DDL/01 field names (`entry_id, seq, event_type, actor_type, actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at`); filters `event_type, actor_type, subject_type, subject_id, from, to`; ingest-only→403 `insufficient_scope`; none→401; unknown filter→422 |
| API-046 | Export lifecycle pending/done/expired/failed/missing | done→200 stream+disposition; pending→409 `export_not_ready`; failed→409 `export_failed`; expired→410 `export_expired`; missing→404 |
| API-047 | Idempotency replay byte-identical; 500 then retry same key | replay bytes identical+header; 5xx **not** cached (retry executes) |
| API-048 | Monthly quota (tiny override) | exceeding event→429 `quota_exceeded`+Retry-After to month start; usage shows 0 remaining |
| API-049 | Retention purge: no body / `dry_run:true` / `false` / `{retention_days:7}` / wrong-scope dry+execute | first two 200 executed:false, counts, 0 deletions (INT-005); dry+execute require `privacy:erase`→executed:true; `read`/`admin`→403 `insufficient_scope`; unknown field→422 |
| API-050 | DSAR async: create (json+csv+bad format), poll, download, expired, erased | 202 `kind=dsar_access`; bundle keys §0, only that user's rows; csv text/csv long-form; bad format 422; expired 410; erased 410 (create scope `admin`, poll/download `read`, SEC-004) |

## 4. Integration (`INT-###`, real PG18)

Harness: migrations only via `openengage migrate --up`; workers paused/stepped;
clock anchor `2026-12-28T12:00:00Z`; profiles `usr_…0001`…; SQL uses current
02 table/column names **minus the tenant column** (§14 re-check required pre-freeze).

### 4.1 Migrations/partitions
| ID | Fixture → Action → Negative → Assertions |
|---|---|
| INT-001 | Empty DB → `migrate --up` → run twice. Exit 0; schemas `app,identity,events,segments,journeys,delivery,analytics`; all 44 tables defined by 02 exist (45 `CREATE TABLE` incl. `events_default`; includes `app.idempotency_keys`, `app.import_jobs`, `app.import_files`, `app.import_errors`, `events.event_quarantine`, `identity.key_destruction_ledger`); `events.events` `relkind='p'`, PK `(occurred_at,event_id)`, exactly PK+2 B-tree indexes; `events_default` + bootstrap partitions yesterday..+3; `delivery.jobs` cols incl. `status∈(pending,processing,completed,failed,dead)`; `send_ledger` PK `message_id`, UNIQUE `idempotency_key`, status CHECK = §0 10 values; `pg_extension` has none of pg_cron/pg_partman/pg_duckdb/pgmq; second run 0 changes (fingerprint equal) |
| INT-002 | Down-to-0 → up; `--status` behind/ahead; 2 concurrent `--up` | down removes all app tables; up fingerprint == baseline; status exit≠0 when behind; concurrent serialize (advisory lock), both exit 0, no deadlock |
| INT-003 | `serve` on empty DB → migrate while running | healthz 200; readyz **503** `service_unavailable` errors[0].field=`migrations`; `/v1/*` 503; 0 app tables pre-migrate; post-migrate readyz 200 ≤5s |
| INT-004 | Boundary events 00:00:00 / 23:59:59.999 / next-day 00:00; maintenance ×2 concurrent | each event `tableoid` = its UTC-day partition `[today,today+3]` ensured; default partition 0 rows; idempotent; advisory-lock serialized |
| INT-005 | Old partition (2026-11-20) + recent (12-27); purge dry-run → execute (`privacy:erase`) → execute wrong scope | dry: 200 `dry_run:true,executed:false,retention_days.events=30`, candidates include old partition+rows, **nothing removed**; `privacy:erase` execute: partition gone from `pg_partition_tree`, old count 0, recent intact, audit `privacy.retention.purge.executed`; `read`/`admin` purge→403, nothing removed |
| INT-006 | env retention unset/7/30/90/6/91; purge `{retention_days:7}` | default 30; 7/30/90 ok; 6/91 exit 2 clear msg; body field→422; limits shows 30/7/90 |
| INT-007 | Backdated event, no messageId, nested/unicode props, type len 100/101 | occurred<received preserved; v7 event_id ~received_at±1s; `message_id IS NULL`; props round-trip; 101→422, 0 rows |

### 4.2 Ingest
| INT-010 | 6 fixtures one profile | identify/alias → **0** `events.events` rows (profile/identifier/dirty only); track/page/screen/group → 1 each, `type` correct, page/screen `name→properties.name`, group `group_id+traits` in properties |
| INT-011 | Same track 3× (3rd different payload) + event-trigger journey | 200 / 409 / 409 `duplicate_event`; counts: events=1, dedupe=1, dirty=1, signals=1, runs=1 |
| INT-012 | Replay t0+23h59m; cleanup; replay UUID + non-UUID messageId | 23h59m→409 still 1; after cleanup UUID replay still 409 via PK (1 event); non-UUID replay new event (2 rows) |
| INT-013 | Batch 2500 / 2501 / oversized item / mixed invalid / empty | 202 accepted:2500 (+2500 rows); 2501→422 0 rows; oversized→202 per-record `payload_too_large` +2 rows; mixed→exact per-index codes; empty→400 |
| INT-014 | Malformed JSON; missing event; missing identity; props=`"x"`; 32769B; bad UTF-8; unknown batch type | 400/422/400/422/413/400/400 per 01; **0** rows in events/dedupe/dirty/signals for every reject |
| INT-015 | Strict schema `order_completed.order_id:string`; valid + invalid | valid 200+1 row; invalid 202 quarantined, 0 event rows, 1 `events.event_quarantine` row (redacted payload, sha256 32B), 0 dirty/signals |
| INT-016 | DST offsets, `2026-02-30`, numeric ts, `"yesterday"` | stored UTC conversions exact; invalid→422 `invalid_timestamp`; numeric→422 `invalid_payload` |
| INT-017 | Fault after-events-insert / before-commit; retry; `relpersistence` scan; session timeouts | fault→500 never 200, 0 rows all tables; retry→exactly 1; no UNLOGGED acked tables; session `statement_timeout=5s, lock_timeout=2s, idle=30s` |
| INT-018 | 1000 singles (conc 64); 100-batch; 2500-batch; commit counter | all acked exist; events/commit ≥50, commits ≤25 for singles; 100-batch=1 commit; 2500-batch 5–50 commits, none >500 events |
| INT-019 | Limit override 100/s; 200 req/1s; counter dump; +1s retry | 200/429 only; 429s 0 events; shard sums ≤100; post-window 200 |

### 4.3 Identity
| INT-020 | identify u_1042 TR+email; GET (read; +include_pii as read→403; as admin→200) | `usr_…` id; masked email default; DB: `pii_ref` set, no plaintext email anywhere; identifiers: external row + email 64-hex hash row; admin include_pii→decrypted + audit `profile.pii.read_unmasked`; read include_pii→403 `insufficient_scope` |
| INT-021 | (a) anon→identify ≤30d (b) anon expired 31d+sweep→identify (c) anon P3 + userId on P4 | (a) same canonical id, history visible (b) expired identifier deleted, new profile, old events invisible (c) deterministic merge, `merge_log(action=merge)`, target survives |
| INT-022 | A(target)+B(source) merge dry-run → real | dry: 200 `dry_run:true,merge_id:null`, **0 changes** merge_log/profiles/events; real: `merge_id` set, moved counts exact, before/after no raw PII, A sees 5 events + merged attrs, B event rows keep original `user_id` (merge-group read), audit `profile.merged` |
| INT-023 | Blocked ids `"" unknown UNKNOWN anonymous null n/a test@… example@…` then valid | each→422 `identifier_blocked`, 0 profile/identifier/vault rows; valid 200 |
| INT-024 | Shared email: A owns, B claims (×2) | 2 profiles; email identifier count=1 (A); B response `quarantined:true`; `merge_log(quarantine,open)` 1 row hashed value; 0 merges; events stay separate |
| INT-025 | Merge M1→unmerge; chain M1,M2 order; aged 31d; erased party; unknown; double | happy: both restored exactly, M1 `reverted`+unmerge row, audit; non-latest→409 `unmerge_not_latest`; aged→409 `unmerge_window_expired`; erased→410; unknown→404 `merge_not_found`; double→409 `merge_conflict` |
| INT-026 | identify email+phone; `pg_dump` grep; GET admin include_pii | vault row: nonce 12B, tag 16B, wrapped_dek+ciphertext non-null; dump contains plaintext email/phone **0×**; distinct ciphertexts per user |
| INT-027 | Erase B → GET B, merge A+B, ingest B's old identifier | GET 410; merge 410; ingest creates **new** profile+DEK (erasure tombstone ≠ resurrection) while erasure suppression blocks sends |
| INT-028 | Same identifier twice same profile; then second profile same email | 1 identifier row, both 200; second claim→quarantine path (INT-024), still 1 row |
| INT-029 | Expired anon identifier + sweep | row deleted; dirty row `reason=absence_sweep`; same anonId later→new profile |

### 4.4 Segments (fixture §10.3; window = `(now-window, now]`)
Rule `cart_abandoners_tr`: `country=TR AND count(cart_item_added,P7D)≥2 AND NOT count(order_completed,P30D)≥1`.
Expected members pre-late-event: `…0001,0006,0007,0008,0009` (0007 boundary-exact 30d excluded by `>`; 0013 inside→not member). Rule-class matrix in §10.3.
| INT-030 | Create/PATCH same+invalid rules (every 01 §7.3 code) | 201 `rule_version:1,mode:incremental,freshness_slo:"5s"`; change→v2; identical→unchanged; invalid→422 `invalid_rule` exact detail codes; DELETE 204 memberships gone |
| INT-031 | Seed 13 profiles; 7 matrix rules; late order for 0009 | membership sets **exactly** matrix incl. boundaries; 0009 exits after late event |
| INT-032 | 100 rules vs 10 rules, 1 dirty user, statement counter + `EXPLAIN ANALYZE` | statements ≤4 and equal for 100 vs 10 rules (never O(rules)); one `count(*) FILTER` indexed pass `(user_id,occurred_at)`; no Seq Scan on events |
| INT-033 | Expiry: member via P7D count; clock +7d1s sweep; absence-rule user | removed, dirty `absence_sweep`, outbound `segment.membership.changed(action=exited)`, `evaluated_at` advanced; absence user **/enters** via sweep with no new events |
| INT-034 | Preview `{limit:10,estimate:false}` + `{estimate:true}` per fixture rule | sample ≤10 all members; `count`==membership count; freshness fields present; estimate→`count_exact:false,job_id≠null`, no full scan; exact completes async→GET `member_count_exact:true`; limit 0/51→422 |
| INT-035 | Static CSV: dup/unknown/blank/bad-header/dynamic-target/100001 rows/>5MiB/wrong CT | 202 `{received:4,accepted:2,duplicates:1,rejected:1,errors[{index:3,code:profile_not_found}]}`; membership=2; each negative exact code (422 `segment_not_static`, 413, 415) |
| INT-036 | Snapshot dynamic(2)→static; add 3rd to source; snapshot static | 201 static `snapshot_of,rule:null,member_count:2`; snapshot row completed; stays 2 after source change; static→422 `segment_not_dynamic` |
| INT-037 | Tamper membership ±1 row via SQL; reconcile | 202 queued; run row `reconcile/completed,added=1,removed=1,evaluated=200`; truth restored; `reconciled_at` set; rule_version unchanged |
| INT-038 | Export 3-member segment; poll; download; file check | 202 queued→`download_url`, expires+7d; csv header `user_id,matched_at,source,rule_version` 3 rows = membership; file under export dir; 0 plaintext PII |
| INT-039 | Boundary events exactly-at-window-start vs +1s; late backdated event | start-excluded user not member; +1s user member; late event re-evaluates to member |
| INT-040 | Depth-4 nested AND/OR/NOT | exact matrix set; validates (max depth 8); ≤4 statements/user |

### 4.5 Journeys
Fixture `cart_abandoner_welcome` (segment_enter → wait P1D → cond TR → A/B 75/25 email → wait_until order_completed P7D → goal → end; exit on order_completed P30D; `reentry_policy=after_completion`).
| INT-050 | Validate valid + each of 14 codes (`journey_empty_nodes…journey_invalid_reentry`), warnings | valid 200 `{valid:true}`; invalid 200 `{valid:false,errors:[…]}` exact paths/codes; `journey_no_goal/no_exit_condition` warnings don't block; POST/PUT/activate with errors→422 `invalid_journey` |
| INT-051 | Draft trigger→activate→PUT→trigger→activate→trigger→pause→trigger | draft trigger 409 `journey_not_active`; v1 active; PUT→draft v2, triggers still v1; activate v2 new triggers v2, old run keeps v1; pause→trigger 409, in-flight continues |
| INT-052 | 4 triggers + duplicates | event/segment/api(202)/scheduled each exactly 1 run; dup event still 1; non-api trigger→409 `journey_trigger_mismatch`; blocked auto-trigger→signal `failed/reentry_blocked`, 0 runs |
| INT-053 | Wait P1D: inspect → clock+1d1s step ×2 | waiting+waiter duration due=+1d, 0 ledger/provider; fired `timer`; advances; second tick 0 new jobs |
| INT-054 | Wait-until-event: pre-waiter event; post event; timeout run | pre-event no advance; post→`matched`; no event→`timeout` edge at due |
| INT-055 | Exit-while-waiting: exit event / unsubscribe / suppress(cancel_open_runs) | run `exited` reason `exit_condition|unsubscribed|suppressed` ≤5s (PERF-005); waiter cancelled; **0 ledger, 0 jobs, 0 provider**; `journey.exited` emitted |
| INT-056 | Re-entry `after_completion|never|always` ×2 triggers (open + after end) | exact 409/signal/entry_epoch semantics; ≤1 active run (partial unique index) |
| INT-057 | A/B 50/50, 10k runs, replay same runs | variant == SHA256(`run_id:node_id`) bucket formula in 01 §8.7 minus tenant (test recomputes); stable on replay; distribution ±3pp; stored in run context |
| INT-058 | Goal event ×2 (dup) | 1 `journey_goals` row unique(run,goal); `goal_name=purchase`; later nodes skipped |
| INT-059 | Condition true/false/missing-attr | correct branch ×4; missing=false, no error |
| INT-060 | `update_attribute plan=trial` | profile updated; dirty row created; PII decrypts unchanged; audit row |
| INT-061 | Send node ×2 reprocess; v2 run separate | `message_id`==§0 journey formula (recomputed, 64hex); idempotency_key §0; 1 ledger row/job; queued→sending→accepted; different version→different message_id |
| INT-062 | Runs list/get/cancel/terminal-cancel/unknown-run | paginated/filtered exact fields (§3.1 journey-run shape minus tenant); cancel 200 cancelled+waiters cancelled; terminal→409 `run_not_cancellable`; unknown→404 `journey_run_not_found` |
| INT-065 | Cancel∥event race ×100 | terminal every time; cancelled⇒0 sends after response; completed⇒≤1 send; ≤1 ledger/run; 0 5xx |

Fixtures pinned: `cart_abandoner_welcome` nodes `wait_1(P1D) → cond_tr → split_email(control:75/variant_a:25) → send_control/send_variant → wait_purchase(order_completed,P7D) → goal_purchase → end_completed`, `cond_tr-false→end_exited`, timeout→`end_completed`; exit `order_completed≥1/P30D`, goal `purchase=order_completed/P7D`, reentry `after_completion`.

### 4.6 Delivery/policy/providers
Policy fixture: TZ UTC, quiet 22:00–08:00 jitter≤1800s, caps global 5/24h, email 5/24h, sms 2/24h; consent granted unless stated.
| INT-070 | Gate order: suppressed+noconsent+overcap; each single block; quiet@22:00; allowed; fault-after-gate | reasons exact order `suppressed→consent_required→frequency_cap_global→frequency_cap_channel`; multi-block→`suppressed`; quiet→status `queued`, `scheduled_at∈[08:00,08:30]UTC`, 0 provider; counter increment same-tx (fault→no increment, no `sending`, 0 provider) |
| INT-071 | Transition table allowed/invalid; dup message_id/idempotency inserts; concurrent claim | allowed update 1 row guarded by lease+status; invalid 0 rows typed error; dups map to existing row (no 500); exactly 1 concurrent winner |
| INT-072 | 2× `delivery.send` jobs same message_id | provider once; 1 ledger; 2nd completes no-op |
| INT-073 | Lease expiry: A stops, expire, sweep, B completes, A completes stale | A→failed due now; B `attempt+1`; A stale 0 rows unchanged; provider once; ledger `accepted` |
| INT-074 | SES fake 200 / MessageRejected 400 / 429+Retry-After:2 | request fields incl. List-Unsubscribe headers; 200→`accepted`+provider id; rejected→`failed/provider_rejected` no retry; 429→retry ≥+2s stays `sending`→`accepted`, 1 row |
| INT-075 | Twilio 201 / 429(20429) / 400s 21211,21610,30001,30007 | form+Basic+StatusCallback asserted; 201→accepted; 20429 retry; 21211 permanent failed; 21610 failed `recipient_suppressed`+suppression `sms/twilio_opt_out`; 30001 retry; 30007 permanent; attempt counts exact |
| INT-076 | SNS Delivery/Permanent/Transient/Complaint/Reject/Rendering/Delay/Open/Click/unknown; dup ×10; SigV1+V2 | 1 provider_event per `(ses,MessageId)`; mappings exact per 01 §13.1 (delivered/bounced+`hard_bounce`+suppression/failed `soft_bounce` no suppression/complaint→bounced+suppression+signal/`provider_rejected`/`template_render_error`/unchanged/opened-clicked only from delivered); unknown stored 200 no side-effects; dup→1 row |
| INT-077 | Twilio queued/sent/delivered×5, both terminal orders, undelivered, failed, canceled, partially_delivered; STOP/START | first-terminal-wins, never regresses; reasons exact (`provider_undelivered`, `provider_failed`+code 30007 recorded…); STOP→suppr `sms/twilio_opt_out`+runs exited; START removes it |
| INT-078 | Unsubscribe during wait; consent-deny API during wait-before-send | headers asserted; POST unsubscribe→consent denied/system + suppression + runs exited + `journey.exited` + pending send blocked 0 provider; consent-deny→`consent_required` 0 provider |
| INT-079 | SES 429 Retry-After:3; 503×n to max_attempts | no attempt <+3s; backoff `min(1h,4^attempt s)±10%`; exhausted→job `dead`, ledger `failed/provider_unavailable`, ≤1 acceptance |
| INT-080 | Quiet boundaries 21:59/22:00/08:00; revoke-during-hold; NY/DST | 21:59 send; 22:00 held `queued` scheduled∈[08:00,08:30]; 08:00 immediate; revoke→`suppressed/consent_required` at wake; DST computed in profile TZ asserted UTC; no slot ≤24h→`suppressed/quiet_hours_hold` |
| INT-081 | ActivationGate: caps exhausted+quiet hours; webhook for ok/suppressed/(webhook,analytics)-denied/erased | ok delivered despite caps/quiet; others cancelled `last_error=suppressed|consent_required|user_erased`; **0 cap counter increments** |

### 4.7 Destinations/templates/messages
| INT-083 | CRUD+secret rotate+test+DELETE (sink) | create 201 secret only in create/rotate responses, GET never returns it; rotate→new sig+audit `destination.secret.rotated`; test→signed `destination.test` 200 shape; DELETE 204→GET 404 |
| INT-084 | Sink 500 always (8 attempts, backoff `[5,30,120,600,3600,21600,86400]±20%`) → sink 200 + replay | sigs verify every attempt; dead row `attempts=8,dead_lettered_at`; replay→202 pending attempts0 `replay_of`=orig; delivered same `event_id`; audit; replay pending/delivered→409 `delivery_not_replayable` |
| INT-085 | Dest A conc=2 slow 500ms ×10; Dest B fast ×3 | A max-concurrent ≤2, all 10 delivered; B completes <1s (no cross-dest blocking) |
| INT-086 | SSRF URL corpus (§8.2) at create + rebind-at-delivery | 422 `destination_url_blocked` field `url` exact reason; delivery rebind→`dead` with `last_error="destination_url_blocked:<reason>"`, private listener accept=0 |
| INT-087 | All 9 event types | delivered payloads match API-038 exactly |
| INT-088 | Erasure with mock+webhook destinations | pending outbound→cancelled; mock `Delete(user_id)` recorded; audit; 0 outbound PII |
| INT-090 | Liquid subset golden renders (tags/filters §01 9.2); preview | exact expected strings; email body `{{}}` HTML-escaped default, `escape` idempotent; sms/subject plain; preview 200 `{template_id,channel,subject,body,missing_variables}`; missing→empty+listed |
| INT-091 | Unknown tag/filter, unclosed if, >512KB, depth11; render >10k iter/>500ms/>1MiB; CRLF subject | 422 `invalid_template` exact codes; valid 201; render-limit→ledger `failed/template_render_error`; CRLF stripped/rejected pre-provider |
| INT-092 | `POST /v1/messages/send`: ok; replay same key; **same key different body**; suppressed; no-consent; channel mismatch | 202 queued→fake-sent; replay same `message_id`+header, provider once; diff-body same key→409 `idempotency_key_conflict` (INT-116) 0 new rows; suppressed→422 `recipient_suppressed` 0 rows/provider; no-consent→422 `consent_required`; mismatch→422 `invalid_payload` |
| INT-093 | `GET /v1/messages` filters | paginated newest-first exact fields; filters exact; unknown ids→empty list (no error leak) |

### 4.8 Privacy/audit/restore
| INT-100 | Full profile (PII,3 events,consent,2 memberships,open run,1 send,destination) → erasure → poll | 202 pending; ≤60s key destroyed (KDL row in the external `OPENENGAGE_KDL_DSN` database, outside backups; no file ledger), ≤5min hot tables, ≤24h saga (assert elapsed bounds); all 9 steps `completed`; `canary_result` object `{profile_absent:true,events_count:0,pii_unreadable:true,sends_blocked:true}`; counts 0 in profiles/identifiers/vault/events/membership/dirty/send_ledger/provider_events/outbound/jobs-payloads/analytics; suppressions `reason=erasure` ≥1 (hash-only); GETs 410 `user_erased`; sends 0 provider; **canary email/phone 0× in DB dump, job payloads, outbound payloads, server logs**; 2nd erasure→410 `user_erased` |
| INT-101 | Unknown user; concurrent duplicate erasure | 404 `profile_not_found`; dup while open→409 `erasure_in_progress`; ≤1 open (partial unique) |
| INT-102 | DSAR json+csv (§API-050) | bundle keys exact, counts 5 events/2 consents/1 send, decrypted identifiers, **no other user's rows** (canary user absent); expired→410; erased→410. Scope: create `admin`, poll/download `read` (SEC-004) |
| INT-103 | Retention dry vs real across classes (partitions, dedupe, provider_events, closed runs, jobs, rollups, exports) | dry reports all candidates 0 deletions; real deletes exactly candidates, current untouched, audit executed+counts; repeat→zeros (==REL-06, INT-005) |
| INT-104 | ≥10 audited actions; SQL chain verify; `audit verify`; UPDATE payload; DELETE row | chain §0 formula holds (genesis zeros); verify `{ok:true,checked:N}` exit0; update→exit1 `hash_mismatch|prev_hash_mismatch`; delete→exit1 `chain_break|prev_hash_mismatch` (==SEC-011) |
| INT-105 | Pre-erasure dump → erase → restore dump + current KDL/master → canary; post-erasure dump | restored: ciphertext only, decrypt **fails** `readable=false reason=KEY_DESTROYED`; reconcile→GET 410; plaintext canary 0× in **both dumps, restored logs, jobs/outbound payloads**; master/hash keys 0× in dumps; ledger not in dumps |
| INT-106 | `OPENENGAGE_KDL_DSN` pointing at the main DB/backup set (rejected in production) / valid external PostgreSQL DSN; erase; verify/compact/reconcile | production KDL DSN inside the main backup set → startup fails with clear message; valid: hash-chained issue/destroy entries in the KDL database, `openengage key-ledger verify` exit 0, `compact` removes destroyed secrets while keeping destruction records; `pg_dump` of the main DB never contains KDL contents; unreachable/unwritable KDL → PII write/erase fail closed 503 `service_unavailable`, never silent 200 |
| INT-110 | **Single-org IDOR suite** (replaces tenant matrix): every §3.1 endpoint with random/unknown ids (v7-shaped nonexistent, malformed, `../`, 10KB) using each of 5 keys | unknown→404 resource code, body byte-identical to known-missing baseline shape; malformed→404/422 never 500; scope-denied→403 regardless of existence (no oracle); **0 rows changed**; lists stay empty. (No second-org variant exists — anything claiming cross-org isolation is deleted, §14) |
| INT-111 | Schema single-org invariants | **no tenant column on any table** (`information_schema` = 0 hits); no tenant/root table; PKs/indexes per current 02 minus tenant (re-verify at freeze, §14); §0 status CHECKs exact |
| INT-112 | Scope matrix: 5 keys (each single scope + all-5) × every endpoint group §3.4 | allowed→2xx per §3.4; denied→403 `insufficient_scope` naming required scope; `ingest:write`-only can ingest, nothing else; `read`-only writes all 403; expired/revoked variants 401 (SEC-005) |
| INT-113 | Key lifecycle: create(ingest-only), unknown scope, revoke, rotate grace 24h, expire, dump grep | ingest-only: track 200, profile GET 403; unknown scope 422; revoke→immediate 401 others unaffected; both valid in grace, old 401 after; dump raw key 0× |
| INT-114 | Limits drift: `GET /v1/limits` vs `crates/contracts/limits.json` vs enforced boundaries | semantic equality all keys; every key has a covering test (map in §12); mismatch→fail |
| INT-115 | Audit coverage: perform every 01 §12.8 action | exactly 1 audit row each with §0 fields; list newest-first paginated with filters `event_type,actor_type,subject_type,subject_id,from,to`; API fields match DDL columns (`entry_id, seq, event_type, actor_type, actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at`); **0 PII in payloads** |
| INT-116 | Idempotency payload-mismatch (admin): same `Idempotency-Key`, different body (segment create; messages/send; erasure) + same-key-same-body concurrent ×10 | same→1 row, byte-identical replay; different→409 `idempotency_key_conflict`, 0 new rows, **message_id/ledger for send not created for mismatched body**; concurrent→1 created, rest replay/409-in-progress, provider once |

## 5. Concurrency & chaos (`CONC-###`, real processes)
| CONC-001 | 50 clients same `messageId`+payload simultaneously | 1×200, 49×409 `duplicate_event`; events/dedupe/dirty/signals=1 each; 0 5xx |
| CONC-002 | Batch dup-in-batch +1 distinct | 202 received3 accepted2 duplicates1; error idx1 exact; 2 event rows |
| CONC-003 | 100×: 10 clients identify+track anon↔user interleave; shared-email pair | 1 profile/user; all A_n events on it, 0 cross-visible; shared-email: 2 profiles, 1 email identifier, 1 quarantine(open), 0 cross events; 0 5xx |
| CONC-004 | 2 workers claim 10 due jobs | each job 1 lease, 10 claimed total, distinct lease_ids, `processing/attempt=1` |
| CONC-005 | Lease fencing (==INT-073): A stale Complete/Fail after B reclaim | stale 0 rows; B wins; final completed |
| CONC-006 | kill-9 mid-send after provider received, before response; restart+expiry | 1 ledger row `sending`; provider accept ≤1; reconciled via webhook/query, **never blind-resent**; killed pre-call→retry succeeds once |
| CONC-007 | kill-9 mid-ingest ×20, 500 singles, retry non-200 same ids | every acked id exists exactly once; 0 acked missing; no 200-without-row |
| CONC-008 | PG restart during ingest; retry same ids | down→5xx/conn-err never 200; readyz 503→200; acked set == persisted once |
| CONC-009 | Dup provider webhooks ×10 concurrent (SNS+Twilio) | all 200; 1 provider_event each; side-effects once |
| CONC-010 | Out-of-order provider events (5 orderings) | first-terminal-wins; no regression; suppression still applied |
| CONC-011 | Hot counter: 64 goroutines, cap100/100 shards, 136 attempts | exactly 100 allowed, 36 `frequency_cap_global`; shard sum=100; 0 deadlock (p99→PERF-004) |
| CONC-012 | Dirty backlog: 10k dirty/1k profiles/100 rules/4 workers | drains 0; membership==truth; 0 dup/lost (timing PERF-014) |
| CONC-013 | Trigger race: segment+event+API concurrent, `after_completion` | 1 run; API loser 409 `journey_reentry_blocked`; auto losers signal `failed/reentry_blocked` |
| CONC-014 | Concurrent ledger claim same `message_id` | 1 winner→`sending`, loser 0 rows; provider once |
| CONC-015 | Erasure ∥ in-flight delayed send | 0 provider calls after erasure completes; ≤1 if started before; runs/waiters cancelled; ledger/provider rows 0 post-saga; canary 0 |
| CONC-016 | Concurrent merge∥merge; merge∥unmerge | 1 commits, loser 409 `merge_conflict`; no orphan identifiers; merge_log consistent; events exact |
| CONC-017 | Partition maintenance ×2 ∥ ingest at day boundary | advisory-serialized; identical partition set; no 200-without-row |
| CONC-018 | Provider persist failure (§API-015): DB down/fault → restore → resend | during: **503**, 0 rows; after: 200, exactly 1 row |
| CONC-019 | Worker killed mid segment-eval; expiry; reclaim | dirty not lost; 2nd worker correct membership; stale fence 0 rows |
| CONC-020 | `clock_timestamp` lease: 3s tx, 1s lease expires, 2nd worker claims | 2nd claims via clock_timestamp; stale fenced; grep: claim SQL uses `clock_timestamp()` not `now()` |
| CONC-021 | **Identity merge race**: 20 concurrent: identify(anon A, user U1), identify(anon A, user U2), track(A), merge(U1→U2) API, track(U2) | exactly 1 canonical survivor; **all** A/U1/U2 events visible on survivor, 0 on any other; ≤1 applied merge (others 409/quarantine); identifiers unique; 0 dup profiles for U1/U2 post-merge; 0 5xx |
| CONC-022 | **Graceful shutdown under load**: 1000 ingests in flight + 100 sends/job claims; SIGTERM app; wait exit; restart | readyz 503 immediately; every pre-SIGTERM acked event persisted once (acked==rows by id set); in-flight unacked→client error (retry succeeds once each); jobs in `processing` recovered by lease expiry, 0 lost, ≤1 provider acceptance; exit 0 ≤30s (`OPENENGAGE_SHUTDOWN_TIMEOUT`) |
| CONC-023 | **Poison quarantine**: job whose handler always errors (fault-injected + malformed provider payload) enqueued ahead of 50 good jobs; webhook poison ×20 | poison→`dead` after `max_attempts`, `dead_lettered_at`, `last_error` class recorded; 50 good jobs all complete (no head-of-line block); poison ledger (if send) `failed` reason exact, ≤1 provider acceptance; queue `jobs_dead{kind}` metric=1; DLQ rows canaried PII-free |
| CONC-024 | **Zombie worker**: A claims lease (TTL2s), pauses >TTL (provider call guard hook), B reclaims+completes+sends, A wakes and calls provider+Complete | provider called **once** (by B); A provider call suppressed by lease fence re-check (0 calls); A Complete 0 rows; ledger/job single terminal state |
| CONC-025 | **Dirty-user storm**: burst 5K eps×60s with 100 rules; sample oldest-dirty every 5s; stop load | oldest-dirty ≤60s during load; drains to 0 ≤60s after stop; membership==reconcile truth sampled 100 users; 0 lost dirty rows (==PERF-014) |

Chaos harness: serial, fresh migrated DB per test, `chaos-report.json` with
per-test acked/persisted/duplicate counts; PERF-008 consumes it (duplicates==0).

## 6. Import/migration (`MIG-###`)
Authority shape: `POST /v1/imports` multipart (`mapping` YAML/JSON, `options`
JSON, `dry_run` default true, `file` parts in order) else 415; real run needs
completed dry-run same fingerprint ≤24h (`dry_run_id`) else 422
`import_dry_run_required` / `import_dry_run_not_found` / `import_dry_run_mismatch` / `import_dry_run_expired` / `import_dry_run_has_errors`; execution =
`delivery.jobs kind=import.batch`; state in `app.import_jobs/files/errors`
(tenant column removed, §14). Accounting: `rows_read=rows_ok+rows_skipped+rows_errored`;
row-mode `rows_ok+rows_skipped=events_ingested+events_duplicate+events_filtered`.
DLQ item fields: `error_id,import_id,file_index,file_name,row_number,byte_offset,
error_code,message,field,raw_row,raw_row_truncated,dry_run,created_at`
(`raw_row` PII→`[REDACTED]`, ≤512B truncate). Parity report keys per 03 §11.3
minus tenant field. Presets (fixtures §10.4): **Braze, Insider One, dEngage,
Customer.io, Salesforce Marketing Cloud**.

| MIG-001 | dry-run valid+malformed file | exit/job 0 `dry_run:true,dry_run_passed:true`, counters would-create/ingest/error; counts **unchanged** in profiles/identifiers/vault/events/dedupe/dirty/runs/ledger; only import tables+report written |
| MIG-002 | Real run: no dry_run_id (422) → with id | completes; counters==`expected.json`; accounting identities hold; PII vault-only (dump grep 0×) |
| MIG-003 | DLQ report + export jsonl/csv | exact fields §6 header; 1-based rows; redaction exact; each bad row exactly once; codes per fixture (`import_map_date_parse_failed` etc.); csv columns exact |
| MIG-004 | **Crash mid-chunk**: 10k NDJSON, pause-after-5000 hook, kill-9, resume; tamper file→resume | checkpoint `byte_offset/row_number` == 5000 committed rows; resume continues (not row1); final 10k unique, 0 dup, DLQ == uninterrupted run; tampered→`import_file_checksum_mismatch`, 0 new rows |
| MIG-005 | Parity pass → delete 1 imported event SQL → parity | pass first; then `status=fail`, `events_accounted=fail` with diff, `parity_status=fail`, audit `import.parity_failed`, CLI exit1; job stays `completed` |
| MIG-006 | Re-run same files (new dry+run) | events_ingested 0, duplicates==run1 ingested, profiles_created 0, matched==run1, errored same; parity pass; DB counts unchanged |
| MIG-007 | Rollback = restore pre-import dump/PITR (automated row-rollback `OUT_OF_SCOPE_V1`) | baseline counts restored; app starts; audit verify ok; KDL canary still passes |
| MIG-008 | 5 preset pairs | per provider: profiles, id resolution, event types/timestamps(UTC)/props, DLQ == expected.json; vault-only PII; no double-encoded JSON; 0 journey runs (default) |
| MIG-009 | Mapping validate valid/invalid (unknown target/type/date_format/transform) | valid exit0; invalid exit1 JSON `{field,import_dsl_*}`; POST invalid→422 same, 0 rows |
| MIG-010 | Backfill default vs `backfill:false,suppress_triggers:false` with active journeys | default: runs/signals/ledger/provider =0, events+dirty written; explicit off: normal matching, sends still gated |
| MIG-011 | CRLF/BOM/quoted commas+newlines/dup header/blank/invalid-UTF8/>256KiB row | valid imported, BOM stripped; invalid UTF-8→`import_row_malformed`; long→`import_row_too_large`; every row imported or DLQ (no silent skip) |
| MIG-012 | 1M-row NDJSON under 512MB RSS cap | completes streaming, peak RSS <512MB, counters balance |
| MIG-013 | Audit after MIG-002 | `import.created/started/completed` subject import id, counters only, 0 raw PII; job `delivery.jobs kind=import.batch` exists |
| MIG-014 | **DLQ recovery**: fix malformed source rows in-place (same fingerprint warning aside — new dry+run with corrected file + `allow-errors` off→on), replay DLQ-only export | fixed rows ingest exactly once; still-bad rows DLQ again with same codes (idempotent `(import,file_index,row_number,error_code)`); `rows_errored` drops exactly by fixed count; parity passes; no dup events for previously-good rows |

## 7. SDK tests (`SDK-###`)

Common contract (all SDKs): Segment-compatible envelopes
(`type, messageId, timestamp Z, anonymousId, context.library`, `track.event+properties`,
`identify.userId+traits`, `page.name?`); batch `{"batch":[…]}` ≤2500 items/≤512000B
chunked client-side; `messageId` UUID generated once per envelope, **reused on every
retry**; `X-Write-Key`/Bearer per §3.4 (`ingest:write`); 429→honor `Retry-After`;
409 `duplicate_event`==accepted; other 4xx→drop+`onError` (never infinite retry);
5xx→backoff. Negative for every SDK test: server down/500/400 variants as named.

### 7.1 web-js (`sdks/web-js`, SDK-001–015 — IDs unchanged)
Keys `openengage:{queue,identity,anonymous_id,consent}:v1`.
| SDK-001 | 10k tracks + 1 event retried 5× offline | all messageIds present/unique, retry reuses id; anon `anon_<hex>` persisted |
| SDK-002 | Payload shapes identify/track/page vs §7 common | exact fields incl. library `openengage-web-js/0.1.0`, page/ua/locale/tz; batch shape |
| SDK-003 | **Offline persistence+ordered retry**: server down, 3 tracks, `page.reload()`, server up | queue survives reload (localStorage inspected); exactly 3 events, same ids, FIFO, once each; queue empty after ack |
| SDK-004 | Batching: 25 tracks, fake-time 9.999s→10s; flushAt20; 251+ events; 500KB props | nothing <10s; one POST ≤250 ev/≤400000B at 10s; flushAt at 20; splits at caps |
| SDK-005 | `flush()` online; `flush()` vs 500 | resolves only after response; `{sent:3,…}`; 500→`sent:0`, still queued same ids, no throw |
| SDK-006 | Identity-ack ordering (identify delayed 500ms; identify 400 once) | no track sent pre-ack; track carries userId after; failed identify→track withheld, both queued/same ids |
| SDK-007 | `reset()` offline between tracks | identity cleared, anon rotated; queue **not** cleared; both sent once, correct anon each |
| SDK-008 | Offline identify+track → reload → online | order identify→track post-ack; ids persisted; 0 dup |
| SDK-009 | Storage keys; `persist:false`+reload | exactly 4 keys default; persist:false→0 keys, queue lost on reload (documented) |
| SDK-010 | 429 Retry-After:2; 500×2; 400 | pause ≥2s same ids; backoff `min(60000,1000·2^n)`+jitter; 400→drop+onError per envelope, flush rejected counts; 409 treated accepted |
| SDK-011 | Load page, pushState/click/scroll, no calls | 0 ingest requests in 10s; no listeners |
| SDK-012 | 202: 1 accepted +1 `schema_violation` | accepted removed; rejected removed+onError once; flush `{sent:1,rejected:1}`; no retry loop |
| SDK-013 | `visibilitychange=hidden` offline-then-online; reload | flush attempted+persisted on hide; resume same ids once each |
| SDK-014 | `maxQueueEvents:5` queue7 offline; bytes cap variant | oldest dropped, `onQueueDrop`×2, `droppedCount=2`, newest5 sent; never silent |
| SDK-015 | Consent all-false → track/page/identify; then grant w/ userId | false→`{queued:false,reason:consent_denied}` 0 sent; granted→queued + consent POST |

### 7.2 android Kotlin (`sdks/android`, SDK-020–029)
Queue = durable on-disk store (files/SQLite via chosen lib `[UNVERIFIED]`), FIFO.
Gate: Robolectric; persistence/process-death instrumented emulator (nightly/release).
| SDK-020 | 1k tracks ids; retry one 5× (Robolectric) | ids unique/stable on retry; UUID format; anon persisted across store reopen |
| SDK-021 | Envelopes identify/track/page vs §7 (+`screen/group/alias` thin wrappers if exposed) | exact fields, library `openengage-android/0.1.0` `[UNVERIFIED version string — CARD-013 pins]`; batch chunk ≤2500/512000B |
| SDK-022 | **Offline persistence+ordered retry**: offline 3 tracks → kill process → relaunch → online (emulator) | 3 survive process death, same ids, FIFO, once each; store empty after ack |
| SDK-023 | Flush interval/flushNow; flushAt; 429 Retry-After:2; 500×2; 400 | mirrors SDK-004/005/010 assertions on Android clock (no request early; pause≥2s; 400 drop+callback) |
| SDK-024 | Identity-ack ordering identify→track; failed identify | mirrors SDK-006 |
| SDK-025 | `reset()` offline between tracks | identity cleared, anon rotated, queue retained, both once correct anon |
| SDK-026 | Connectivity regain listener + app foreground | auto-flush on regain/foreground; no dup sends (server ids unique count==queued) |
| SDK-027 | Queue caps (count+bytes) drop policy | oldest dropped w/ callback+count, newest retained (mirror SDK-014) |
| SDK-028 | Consent denied all | 0 queued/sent `{queued:false,…}`; granted→queued (mirror SDK-015) |
| SDK-029 | 202 per-record; 409-as-accepted | mirror SDK-012 |

### 7.3 ios Swift (`sdks/ios`, SDK-040–049)
Queue = durable on-device store `[UNVERIFIED lib]`; XCTest sim gate.
| SDK-040 | 1k tracks ids; retry 5× | mirror SDK-020 |
| SDK-041 | Envelopes vs §7 | mirror SDK-021, library `openengage-ios/0.1.0` `[UNVERIFIED pin]` |
| SDK-042 | **Offline persistence+ordered retry**: offline 3 → terminate app → relaunch → online (simulator) | mirror SDK-022 |
| SDK-043 | Flush/timer/flush() + 429/500/400 matrix | mirror SDK-023 |
| SDK-044 | Identity-ack ordering + failed identify | mirror SDK-024 |
| SDK-045 | `reset()` offline | mirror SDK-025 |
| SDK-046 | Foreground/background transitions offline→online | flush on foreground; once each |
| SDK-047 | Queue caps drop | mirror SDK-027 |
| SDK-048 | Consent denied/granted | mirror SDK-028 |
| SDK-049 | 202 per-record; 409-as-accepted | mirror SDK-029 |

### 7.4 server-rust (`sdks/server-rust`, SDK-060–069) + tombstones
API: `identify/track/page/screen/group/alias/batch/flush` async; `X-Write-Key` default.
| SDK-060 | All methods vs real server; 429 RA:2; 500; 400; cancel mid-retry | payloads exact; wait ≥2s; backoff to maxRetries(default3); 400 no retry; typed Problem `{type,title,status,detail,instance,code,request_id,errors}`; cancel stops; 32 conc tasks race-clean |
| SDK-061 | Batch 2600 ev / >512000B | splits ≤2500/≤512000B; all stored; per-record errors surfaced; ids stable on retry |
| SDK-062 | Accept-then-502 fault → client retry | server exactly 1 event (same messageId) |
| SDK-063 | Envelope parity vs contract fixtures | captured payloads validate vs OpenAPI ingest schema |
| SDK-064 | No `messageId` supplied | SDK generates UUIDv7 per call; distinct per call |
| SDK-065 | Consent-denied local gate if SDK exposes it `[UNVERIFIED: server SDKs may be consent-passthrough — CARD-015 pins]` | if exposed mirror SDK-028 else test asserts pass-through documented; no silent drop either way |
| SDK-066 | Shutdown/flush-on-drop: queue 100, drop runtime | `flush().await` drains or returns queued count+ids; 0 events lost silently (explicit error/count) |
| SDK-067 | 202 mixed batch | accepted/rejected surfaced per index; rejected not retried |
| SDK-068 | Key scopes: `read`-only key → ingest 403 surfaced typed, no retry | 403 `insufficient_scope` typed error once |
| SDK-069 | Large props 32KB/event boundary | >32768B event rejected client-side or per-record server error; batch mates succeed |

**Tombstones (kept, never reused as live tests of the banned thing):**
| SDK-030 | **SDK-030 REMOVED (Flutter banned — see audit)** | No banned-SDK directory exists and no banned toolchain runs in CI (grep gate in `lint` job: zero hits outside this tombstone + §14). This row is documentation only |
| (former Go server SDK, SDK-020–023) | **REMOVED** — replaced by server-rust §7.4 (SDK-060+) and android §7.2 (SDK-020+ reassigned, this note is the mapping) | No legacy Go SDK directory or tests remain |

## 8. Security & reliability (`SEC-###`, `REL-###`)
Single-org framing: there is no second org to leak to. Suites prove (a) scope
denial, (b) unknown-id 404 indistinguishability, (c) revoked/expired keys,
(d) SSRF, (e) PII/erasure, (f) audit tamper. Every case release-blocking.

### 8.1 Single-org IDOR matrix (SEC-001 subtests)
For every §3.1 resource: request **nonexistent v7-shaped id**, **malformed id**,
and **id of a just-deleted resource**, with `read` and with wrong-scope keys.
Assertions per row: unknown/deleted → 404 resource code, byte-identical shape;
malformed → 404/422 never 500; wrong-scope → 403 before existence (same for
existing id — verify with a real id too); 0 rows changed/created; lists never
include deleted rows. Rows: profile(+events/consents/export), merge, segment
(+members/preview/snapshot/reconcile/export), journey(+runs/cancel), template,
destination(+deliveries/replay), erasure request, import, export.

### 8.2 SSRF corpus (SEC-002 subtests; §4.7 INT-086)
30 vectors: metadata `169.254.169.254` (http+https), `10/172.16/192.168` private,
`::1` loopback, `fc00::/fe80::`, `127.0.0.1:5432`, `localhost` (+`LOCALHOST.`),
`0.0.0.0`, `[::ffff:169.254.169.254]`, NAT64 `[64:ff9b::a9fe:a9fe]`, 6to4
`[2002:a9fe:a9fe::]`, `file/gopher/dict/ftp` schemes, userinfo, non-443/80 port
`example.com:8080`, decimal/hex/octal IPs, DNS mixed public+`::1` answer, DNS
rebind create-public→deliver-private, 302→metadata, allowlisted-IP mismatch,
`http` with dev-mode off. Each: create/update/test → 422 `destination_url_blocked`
`errors[0].field=url` exact reason (`link_local_address, private_address,
loopback_address, hostname_blocked, denied_network, scheme_not_allowed,
userinfo_not_allowed, port_not_allowed, egress_not_allowlisted,
dns_resolution_failed`); delivery-time→`dead` with
`last_error="destination_url_blocked:<reason>"`; private listener accepts ==0
every time; redirects followed at most 3 hops with full per-hop re-validation
(https-only, port, host, DNS pin, deny/allowlist), >3 hops or any blocked hop
= permanent failure; pinned-IP TLS, no proxy env, keep-alives off, 64KiB resp
cap. Public https 200 control delivers signed.

### 8.3 Scope matrix (SEC-003/004 subtests) — §3.4 is normative
5 single-scope keys × every endpoint: table exactly §3.4 (allowed 2xx /
403 `insufficient_scope` detail names scope). Plus: `include_pii=true` read→403,
admin→200+audit; DSAR create `read|privacy:erase`→403, `admin`→202, download
`read`→200; retention dry+execute `read|admin|import:manage`→403,
`privacy:erase`→200; audit-log `read`→200, `ingest:write`-only→403; imports
GET `import:manage`→403, `read`→200; imports POST `read`→403, `import:manage`→201.
Creator-role ceiling (§3.4): issuance of
key scopes ⊄ creator role bundle rejected, endpoints check key scope only.

| ID | Case → assertions |
|---|---|
| SEC-001 | §8.1 matrix: 404-indistinguishable, 0 mutations, no deleted-row leaks |
| SEC-002 | §8.2 30 vectors: exact codes, 0 private connects, rebind dead with `destination_url_blocked:<reason>`, ≤3 re-validated redirects |
| SEC-003 | §8.3 scope matrix all 5 keys × all groups; creation with scope∉5→422; creator-role ceiling (§3.4): member creator + `admin` scope rejected at issuance, admin creator + `ingest:write` rejected, owner creator + any subset issued; last owner in `app.roles` cannot be removed/demoted (409, unchanged) |
| SEC-004 | Per-endpoint required scope == §3.4 == OpenAPI `x-required-scope` (5-scope values); ingest-only key: ingest 200, profile GET 403; **no other scope strings exist** (grep OpenAPI+DDL CHECK == subset of 5) |
| SEC-005 | Create→use→rotate grace24h→both ok→post-grace old 401→revoke immediate 401→expire (expires_at past) 401; raw key 0× DB/dump/logs; audit key lifecycle |
| SEC-006 | Forgery/replay: outbound wrong secret/body/ts/missing-v1/uppercase/truncated; SNS tampered/cert-host/SigVersion/Twilio forged; replay SNS MessageId×10 + Twilio×10 | forgeries rejected (401 provider / verify false outbound), 0 cert fetches bad host, replays 1 provider_event row no dup side-effects, ts ±5s |
| SEC-007 | 10MB body; depth 100/10000; 100k-array; 32KB boundary; chunked oversize; NaN/Infinity; dup JSON keys | 413 pre-parse; depth>32→422 `max_depth_exceeded`; never 500/panic; healthz 200 after |
| SEC-008 | Injection payloads (`' OR 1=1`, DROP TABLE, `\u0000`, `__proto__`, `${jndi:…}`, `../../etc/passwd`, `{{7*7}}`, 8KB unicode) in every string field incl. CSV cells/cursor/limit | 200/202/400/422 never 500; schema fingerprint unchanged; accepted round-trip literal; logs no interpolated SQL |
| SEC-009 | PII canary email/phone through golden path; capture logs/metrics/errors/DLQ/dump | canaries+secrets 0× everywhere; log lines JSON w/ `request_id,event,level,timestamp` (+`[REDACTED]` where applicable) |
| SEC-010 | Erasure+restore canary (==INT-100/105): pre-dump→erase→restore+current KDL | ==INT-105 assertions incl. 0× canary in dumps/logs/jobs/outbound |
| SEC-011 | Audit tamper: UPDATE/DELETE/INSERT direct SQL; API mutation attempts; verify each time | exit1 first-invalid ∈ `hash_mismatch,chain_break,prev_hash_mismatch`; no API write path (404/405); ==INT-104 |
| SEC-012 | Secrets: start w/ all secrets; scrape metrics/openapi/errors/startup logs | values absent; config shows set/unset only; Authorization redacted; no stacks |
| SEC-013 | Path traversal ids (`../`, `%2e%2e%2f`, NUL, 10KB) | 404/422 never 500; never reads files; openapi/metrics unaffected |
| SEC-014 | Dashboard auth: no session→401/redirect-login; session→200 read-only pages; write verbs→404/405; session cookie flags | dashboard (embedded) serves only GET pages §CARD-011; no authoring endpoints exist |
| SEC-015 | Master/hash keys: dump grep; start without each | absent from dump; startup exit2 clear, no echo; PII reads fail closed |
| SEC-016 | Two users identical PII; erase A | B decrypts; A vault gone+undecryptable; ciphertexts differed pre-erase |
| SEC-017 | Provider replay/out-of-order (==INT-076/077, CONC-009/010): old SNS ts beyond window | 401 no side-effect; Twilio dup 1 row; ledger never regresses |
| SEC-018 | Rate-limit fairness: spoof XFF/Real-IP; burst key-1 | limit keys on API key/counters not spoofable headers; other key unaffected; no per-IP ingest limit |
| SEC-019 | Header/template/CSV injection: CRLF subject; `<script>` var ±escape; CSV formula cells `=cmd,+cmd,-2,@SUM,＝` | CRLF stripped/422 no injected headers; email-body escaped default; CSV cells `'`-prefixed+quoted |
| SEC-020 | Consent at last mile: journey+API send w/ denied email/marketing; transactional | journey→`suppressed/consent_required`; API→422 `consent_required`; 0 provider; audit/consent rows present |
| SEC-021 | Brute force: 21 bad keys same id; 101 bad/IP/5min; then valid | 429 `rate_limited`+Retry-After after thresholds (20/5m per key-id, 100/5m per IP) `[UNVERIFIED thresholds in 01/04 — pin at freeze]`; valid still works |
| SEC-022 | Auth oracle: unknown vs wrong-secret vs revoked vs expired; unknown-id vs deleted-id | identical 401 bodies; identical 404 bodies; timing Δ ≤20ms over 100 samples |
| REL-01 | Lease fencing ==CONC-005/INT-073/024 | stale 0 rows, 1 provider call |
| REL-02 | Duplicate-send chaos ==CONC-006/014/024, PERF-008 | 1 ledger/message_id, ≤1 acceptance |
| REL-03 | DLQ+replay ==INT-084 | dead→replay→delivered once, audit |
| REL-04 | Circuit breaker: fake 429/5xx×10→success | opens (0 calls while open), half-open probe, recovers; metrics reflect; 0 silent loss |
| REL-05 | Graceful shutdown ==CONC-022 | readyz 503 instant; acked preserved; exit0 ≤30s |
| REL-06 | Retention dry/real ==INT-005/103 | counts exact, zeros on repeat |
| REL-07 | Backup/restore drill ==OPS-003/PERF-009 | restore+smoke+audit-verify+canary pass |

## 9. Performance gates (`PERF-###`) — thresholds are gates, not estimates
Reference: 8 vCPU/32GB/≥4TB NVMe (separate backup target ok), `postgres:18` tuned,
`synchronous_commit=on`. Percentile = nearest-rank (no interpolation); report
p50/p90/p95/p99/max/N+hardware+`SELECT version()`. Loss:=acked−persisted ids.

| ID | Scenario | PASS iff |
|---|---|---|
| PERF-001 | 1M profiles, **1000 eps 24h** (72h release), 512B–1KB, 3 B-tree+JSONB, seed42 | ack p95 ≤150ms **and** p99 ≤300ms, loss==0, 5xx==0; storage growth reported |
| PERF-002 | 5000 eps ×60s burst, 1M profiles | ack p95 ≤150ms, p99 ≤300ms, loss==0, 5xx==0 |
| PERF-003 | 1M profiles, 100 rules, 1K eps; 1000 transitions, 100 absence, 1000 previews | event→membership p95 ≤5s; absence/window worst ≤60s; preview sample+membership-count p95 ≤5s (exact counts async-excluded, `estimate:true` path timed separately reported) |
| PERF-004 | 100k gate decisions, 64 conc, hot cap/100 shards | gate p95 ≤100ms (report p99+lock-wait p99) |
| PERF-005 | 100k waiters; 1000 timers; 1000 event/exit waits | timer wake p95 ≤30s; event-wait/exit p95 ≤5s |
| PERF-006 | 1000 sends, fake provider 0-latency | decision→1st provider attempt p95 ≤30s |
| PERF-007 | 1000 signed provider webhooks | receipt→ledger/suppression/caps commit p95 ≤60s |
| PERF-008 | Chaos ×50 (CONC suite) | duplicate logical sends ==0 (≤1 acceptance per message_id, 1 ledger row) |
| PERF-009 | Restore drill full-envelope dataset; smoke incl. canary+audit verify | RPO ≤5min; RTO measured+published (s and GB/s, median of 3); smoke pass; >1h@2.6TB published honestly, not hidden |
| PERF-010 | Fresh compose ×3 | healthy <3min; golden path ≤30min; first-segment ≤15min (median+max) |
| PERF-011 | Soak ==PERF-001 duration | err <1%; hot-table dead-tuple ratio <20% post-autovacuum samples; RSS end ≤1.25× @1h |
| PERF-012 | 1M profiles, 1000 random profile GETs | read p95 ≤50ms |
| PERF-013 | 1000 eps ×5min commit metering | events/commit ≥50; no tx >500 events |
| PERF-014 | 1K eps +100 rules ×1h, oldest-dirty sampled 5s | oldest ≤60s during load; drains 0 ≤60s after stop (==CONC-025) |

Harness `bench/v0.1/` (`loadgen/segbench/policybench/journeybench/deliverybench/
webhookbench/restore_drill.sh/check.py`); `check.py` exit≠0 on any miss — no
override. Results JSONL+`summary.json`+`SUMMARY.md` committed; README quotes only
latest committed numbers. `/metrics` families asserted OPS-001 (names per 01 §12.3,
no tenant label).

## 10. Fixtures
### 10.1 Harness fixtures
Clock anchor `2026-12-28T12:00:00Z` TZ UTC. Single-org keys minted per test:
`k-ingest`(`ingest:write`), `k-read`(`read`), `k-admin`(`admin`), `k-import`
(`import:manage`), `k-erase`(`privacy:erase`), `k-full`(all 5), `k-expired`,
`k-revoked` — format per 01 (hash at rest; §14 pin format at freeze). Env §1.
No second-org fixture exists (deleted).

### 10.2 Entities
Profiles `usr_00000000000000000000000000000001`…`…0013` (§4.4); externals
`u_0001`…; segments `High-intent TR cart abandoners`, `vip-list`, snapshot;
journey §4.5 fixture; templates welcome-email/sms-otp; destination sink
`whsec_test_secret` (test). Factories in `crates/testkit`:
`new_profile/new_event/new_segment/new_journey/new_template/new_destination`
(prefer public API; SQL only for tamper/time-travel/seed), `seed_segmentation_fixture`,
`fake_ses/fake_twilio/sink/fake_cert`, `wait_for`, test clock.

### 10.3 Segmentation fixture (13 profiles, clock 2026-12-28T12:00Z)
0001 TR cart×2(12-27,12-26)→member · 0002 TR cart×2+order(12-20)→no ·
0003 US cart×2→no · 0004 TR cart×1→no · 0005 TR cart(12-20,12-27)→no(1 in7d) ·
0006 TR cart×2+order(11-20)→member · 0007 TR cart×2+order(11-28T12:00:00Z exact)→member ·
0008 TR cart×2+order(11-28T11:59:59Z)→member · 0009 TR cart×2→member then late order→no ·
0010 TR none→no · 0011 TR login→no · 0012 TR cart×2+order(12-28T11:59Z)→no ·
0013 TR cart×2+order(11-28T12:00:01Z)→no.
Matrix: `country=TR`→all but 0003 · `country∈[TR,US]`→all13 ·
`lifetime_orders>0`(0002,6,7,8,9,13) · `cart≥2/P7D`→0001,2,3,6,7,8,9,12,13 ·
`login≥1/P30D`→0011 · `NOT login`→all but 0011 ·
`(TR OR (US∧orders≥2))∧NOT login`→all but 0003,0011.

### 10.4 Migration fixtures (`testdata/migration/<provider>/`)
Per provider: `profiles.*`, `events.*`, `mixed.*`, `expected.json` (counters, attrs,
types/timestamps, DLQ rows). Braze NDJSON (dup external+bad date+bad event name),
Insider CSV (bad date, malformed JSON props), dEngage CSV (non-ISO date, missing
event), Customer.io CSV+NDJSON (epoch+ISO ts, non-numeric created_at, orphan),
Salesforce CSV (`Contact Key` paths, US date, missing key). Exact rows/counters
live in `expected.json` and are asserted by MIG-008 — fixture author must keep
`expected.json` arithmetically consistent (rows_read==ok+skipped+errored).

### 10.5 Segment SDK captures
Real `analytics.js` identify + `@segment/analytics-node` track captures pinned
in CI (`testdata/contract/segment/`); versions `[UNVERIFIED]` until capture runs
(CARD-001/012 owns capture; shapes per Segment docs).

## 11. CI
| Job | Command | Gate |
|---|---|---|
| lint | fmt/clippy/tsc/eslint, md links, **banned grep**: gate-test skips, tenant-column token in `crates/apps/sdks`+specs-owned files (§14 list), banned-SDK paths (§7.4 tombstones) | PR |
| license+sbom | allowlist (Apache-2.0/MIT/BSD/ISC/PG; MPL only if allowlisted); AGPL/GPL/SSPL/BUSL/RCL/TSL→fail; CycloneDX+SPDX artifacts | PR |
| unit | `cargo test --workspace` (+web-js jsdom) `-race`-equivalent; android Robolectric, ios XCTest-unit | PR |
| contract | `API-*` vs real server+PG18 | PR |
| integration | `INT-*` `-p4` shards PG18.7 digest pinned | PR |
| chaos | `CONC-*` serial + report | PR |
| migration | `MIG-*` 5 providers | PR |
| sdk | web Playwright; android Robolectric (PR) + emulator (nightly/release); ios sim; server-rust cargo | PR (+nightly emu) |
| security | `SEC-/REL-`, vuln+secret+image scans | PR |
| e2e | compose 2 svc (`postgres`,`app`) healthy<180s + golden path | PR |
| e2e-sandbox | live SES+Twilio 1+1 (release/dispatch, secrets) | release |
| perf-smoke | PERF-004/013/003 small, same thresholds | PR |
| perf-full | PERF-001…014 reference runner | nightly/release |
| docs | OPS-005: served==committed OpenAPI, every card-cited ID exists here & vice-versa (§12), links | PR |
Budgets: PR wall ≤30min parallel (unit≤5, contract≤8, integration≤20/4-shards,
chaos≤15, migration≤10, sdk≤8, security≤10, e2e≤10). `TZ=UTC LC_ALL=C.UTF-8`;
test-only keys; PG version recorded per job.

## 12. Traceability — card → mandatory tests (and reverse)

| Card | Mandatory IDs |
|---|---|
| CARD-001 bootstrap+contracts | API-001,002,003,005,006,022,024,030,032,033,039,040,041,042, INT-114, OPS-005 |
| CARD-002 schema+migrations | INT-001,002,003,004,006,007, INT-111 |
| CARD-003 ingestion+idempotency+quotas | API-004,007,008,009,010,011,012,018,019,020,025,026,031,036,043,047,048, INT-010–019, INT-116, CONC-001,002,007,008,022, PERF-001,002,013 |
| CARD-004 identity+PII vault | API-029, INT-020–029, CONC-003,016,021, SEC-009,016 |
| CARD-005 segment evaluator | API-023, INT-030–034,037,039,040, CONC-012,019,025, PERF-003,014 |
| CARD-006 journey runtime | INT-050–062,065, CONC-013, PERF-005 |
| CARD-007 delivery+gate+providers | API-015,035, INT-061,070–081,092,093, CONC-004,005,006,009,010,011,014,018,023,024, SEC-006,017,020, REL-01,02,04, PERF-004,006,007,008 |
| CARD-008 destinations+webhook+mock | API-016,017,038, INT-081,083–088, SEC-002,006, REL-03 |
| CARD-009 import engine | MIG-001…014, INT-110 (import rows), SEC-008 |
| CARD-010 security+audit+erasure | API-044,045,049,050, INT-005,100–106,110–113,115, CONC-015, SEC-001…005,010–015,018,019,021,022, REL-05,06,07 |
| CARD-011 dashboard read-only | API-021, SEC-014, E2E-001 (dashboard steps) |
| CARD-012 web-js | SDK-001…015, API-018,019 |
| CARD-013 android | SDK-020…029 |
| CARD-014 ios | SDK-040…049 |
| CARD-015 server-rust | SDK-060…069, API-019 |
| CARD-016 ops+validation spike | API-021, INT-003, E2E-001…005, OPS-001,002,003,004,005, PERF-001…014, REL-07 |
| (shared) | API-013,014,027,028,034,037,046 → CARD-001+owning card; SEC-007,008,013 → CARD-003/010; INT-038,035,036 → CARD-005 (export/static/snapshot are segment-card scope) |

Reverse check (OPS-005/`docs` job): every ID defined in §§3–9 appears in ≥1 card
above or in this shared row; every card-cited ID is defined here. Sole exemption:
`SDK-030`, a tombstone (§7.4) — no card runs it; lint greps its absence instead. ID ranges:
API-001–050 · INT-001–007,010–040,050–062,065,070–081,083–093,100–106,110–116 ·
CONC-001–025 · MIG-001–014 · SDK-001–015,020–029,030(tombstone),040–049,060–069 ·
SEC-001–022 · REL-01–07 · PERF-001–014 · E2E-001–005 · OPS-001–005.
*Note:* INT-035/036/038 (static/snapshot/export) are CARD-005 deliverables;
INT-090/091 templates → CARD-007. Sparse gaps (INT-041–049 etc.) are retired
numbers, never reused.

E2E/OPS definitions: E2E-001 golden path ≤30min (compose→web-js anon→identify
merge→dup 409→segment freshness→journey exit-on-purchase blocks email→cap blocks
2nd journey→SES bounce SNS→suppression→signed webhook DLQ/replay→DSAR→purge
dry-run→erasure canary→kill-mid-send 0 dup); E2E-002 first-segment ≤15min;
E2E-003 live sandbox 1 email+1 SMS; E2E-004 compose exactly `postgres,app`
healthy <3min, entrypoint migrate-then-serve; E2E-005 `api`+`worker` two-process
(api serves, worker executes, worker no HTTP). OPS-001 metrics format/names;
OPS-002 JSON logs (no tenant field, no PII); OPS-003 small restore drill;
OPS-004 license/SBOM; OPS-005 drift+card-ID traceability (§12) + banned-grep.

Release checklist: E1 first-segment≤15m · E2 golden≤30m · E3 envelope PERF-001/
002/011/013+CONC-007 · E4 freshness PERF-003/014 · E5 zero-dup PERF-008 ·
E6 erasure INT-100/102/105 · E7 single-org IDOR/scope SEC-001/003 + INT-110/112
(0 leaks, 0 oracle) · E8 ops E2E-004/OPS-001/PERF-009/API-001. Kill checks:
envelope miss→publish lowered envelope; dirty>60s@100rules→cut rule classes;
first-segment>30m→freeze features; restored-erased-readable→block release.

## 13. Gaps (close in named card)
1. No PERF run yet — all thresholds targets until CARD-016 spike publishes raw results.
2. Segment captures `[UNVERIFIED]` versions — CARD-012/001 capture pinned SDKs.
3. Android/iOS test-runner specifics, testcontainers-rs API, server-rust consent
   surface — `[UNVERIFIED]`, owning SDK/bootstrap card verifies before READY.
4. SEC-021 thresholds + key format pin — CARD-010 freezes against final 01.
5. Small-scale restore in CI vs full-envelope release drill (PERF-009 both).

## 14. Conflicts in sibling specs (reconciled 2026-12-28)
01/02/03/04/05/06/07 were aligned to the single-tenant, five-scope, Rust-first
ground truth; the detailed ruling and verification record is
`docs/specs/06-reconciliation-log.md`. All earlier conflicts are resolved:
1. **00-SPEC-INDEX**: rewritten to Revision 3 (single-tenant, five scopes
   `ingest:write|admin|import:manage|privacy:erase|read`, Rust-first crates,
   SDKs `web-js|android|ios|server-rust`, doc map with `05`/`06`/`07`). RESOLVED.
2. **01 §11.4**: owner-role execute clause removed; dry-run and execute require
   `privacy:erase` only. RESOLVED.
3. **01 §6.9**: DSAR create/poll = `admin`, download = `read`. RESOLVED.
4. Erasure `reason` vocabulary is `user_request|legal|admin` in 01/02/04/06;
   `OPENENGAGE_KDL_DSN` is the only key-ledger variable (no file ledger);
   step names are the nine in §0 (02 DDL). RESOLVED.

## Sources (selected)
PostgreSQL 18 docs (uuidv7, partitioning, SKIP LOCKED, count FILTER); RFC 9457;
RFC 9110 Retry-After; RFC 3339; RFC 8058 one-click unsubscribe; RFC 4231 HMAC
vector; OpenAPI 3.1; SES quotas/SNS contents; Twilio signature/errors;
Prometheus exposition; OWASP SSRF cheat sheet; Segment HTTP API limits/payloads.
Rust/Android/iOS test-tooling APIs: `[UNVERIFIED]` (§2, §13) — no Context7 claim.
