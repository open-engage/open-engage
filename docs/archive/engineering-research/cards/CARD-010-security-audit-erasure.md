# CARD-010 — Security middleware, audit chain & erasure pipeline (+DSAR, retention purge)

## Header

| Field | Value |
|---|---|
| ID | CARD-010 |
| Title | Security middleware, audit chain & erasure pipeline (+DSAR, retention purge) |
| Priority | P0 |
| Target packages | `apps/api`, `crates/engine`, `crates/storage`, `crates/connectors` |
| Depends on | CARD-001, CARD-002 |
| Status | READY |

## Outcome

Single-org security plane for every card: API-key auth with exactly 5 scopes,
audit hash chain, erasure saga with crypto-shredding + restore-proof canary,
DSAR access export, retention purge (dry-run default). No tenant model, no
roles, no billing — a key that lacks a scope gets 403 before any existence
check. Out of scope: SSO/OIDC/SCIM, fine-grained RBAC.

## Contracts

- Auth: `Authorization: Bearer` on `/v1/*`; ingest also `X-Write-Key`/Basic
  (ignored off-ingest; Bearer wins). Missing→401 `missing_credentials`;
  unknown/**revoked/expired** (`app.api_keys.status=revoked` or
  `expires_at<=clock_timestamp()`)→401 `invalid_api_key`, identical body +
  `WWW-Authenticated: Bearer realm="openengage"`. Key = hash at rest; scopes
  CHECK ⊆ {`ingest:write,admin,import:manage,privacy:erase,read`}.
- Scope map = 06 §3.4 (normative table). Denied→403 `insufficient_scope`
  detail naming required scope, **before** 404 checks (no oracle, SEC-022).
  `include_pii=true` requires `admin`. Key mgmt via CLI only
  (`openengage api-key create|rotate --grace|revoke|list`): rotate grace
  default 24h, raw key shown once at create/rotate (SEC-005).
- Audit: `app.audit_log(seq PK,entry_id,event_type,actor_type user|api_key|
  system,actor_id,subject_type,subject_id,payload,prev_hash,entry_hash,
  created_at)`; `entry_hash=hex(sha256(prev|seq|event_type|subject_type|
  subject_id|payload|created_at_utc))`, genesis prev=64×`0`; advisory lock per
  append in same tx as action. `GET /v1/audit-log` scope `read`, filters
  `action,actor_type,resource_type,resource_id,from,to`, newest-first.
  `openengage audit verify` → `{ok,checked}` exit0 / exit1 first-invalid reason.
  Creator-role ceilings (`app.roles` by `user_id`): owner=all 5 scopes,
  admin=`read,admin,import:manage,privacy:erase`, member=`ingest:write,read`;
  key issuance rejects scopes ⊄ creator bundle; last owner cannot be
  removed/demoted (409). Endpoints check key scope only.
- Erasure: `POST /v1/privacy/erasure {user_id,reason?}` scope `privacy:erase`
  → 202 `ErasureRequest{status:pending,steps[9]}`; `DELETE /v1/profiles/{id}`
  identical. Steps order/names: `block_sends, destroy_dek, delete_identity_rows,
  delete_events, delete_delivery_rows, delete_analytics_rows,
  destination_delete, canary_reads, audit_bundle` (`identity.deletion_requests`
  status `pending|in_progress|completed|failed|cancelled`, steps same minus
  cancelled). Unknown→404 `profile_not_found`; open dup→409 `erasure_in_progress`;
  done→410 `user_erased`. Budgets: key ≤60s, hot ≤5min, full ≤24h.
- KDL: `destroy_dek` nulls vault DEK/ciphertext + writes
  `identity.key_destruction_ledger` row in `OPENENGAGE_KDL_DSN` DB **and**
  appends hash-chained JSONL at `OPENENGAGE_KEY_DESTRUCTION_LEDGER_PATH`
  (outside PGDATA/backup set; dir 0700/file 0600, fsync per append). Decrypt
  refuses any `key_id` in KDL; startup replays KDL (INT-105/106).
- DSAR: `POST /v1/profiles/{user_id}/export {format json|csv}` scope
  `admin` → 202 ExportInfo `kind=dsar_access`; bundle keys per 06 §0;
  poll/download scope `read`; files expire +7d → 410 `export_expired`.
- Retention: `POST /v1/privacy/retention/purge {dry_run?=true}` scope
  `privacy:erase` (dry-run **and** execute; 01 §11.4 owner-role clause is
  stale — 06 §14 item 2) → 200 RetentionPurgeResult (§06 §0); unknown field→422;
  daily worker job `retention.purge` 03:15 UTC; raw events default 30d (7–90).
- Consents API (feeds CARD-007 gate): `POST /v1/profiles/{user_id}/consents`
  scope `admin` `{channel email|sms|webhook,purpose,status granted|denied|
  revoked,occurred_at?}`; `GET` scope `read`.

## Edge Cases & Failure Modes

- Restore pre-erasure backup + current KDL → PII unreadable, GET 410 (INT-105);
  canary must be 0× in dumps, job/outbound payloads, logs, aliases/identifiers.
- Unwritable/missing KDL → PII writes+erase fail closed 503, never silent 200.
- Audit tamper (UPDATE/DELETE/INSERT via SQL) detected with exact reason (SEC-011).
- Auth brute-force throttles (SEC-021 thresholds pinned at freeze `[UNVERIFIED]`).

## Security & Privacy Controls

- This card *is* the control plane: SSRF policy consumed by CARD-008, PII
  redaction in all errors/logs (SEC-009/012), master/hash keys env-only and
  never in DB/dumps/logs (SEC-015).
- Erasure suppressions hash-only retained (`reason=erasure`) so re-import
  cannot resurrect sends; tombstone `deletion_requests` retained 365d → 410.

## Mandatory Real Tests

API-044, API-045, API-049, API-050, INT-005, INT-100, INT-101, INT-102,
INT-103, INT-104, INT-105, INT-106, INT-110, INT-111, INT-112, INT-113,
INT-115, CONC-015, SEC-001, SEC-003, SEC-004, SEC-005, SEC-009, SEC-010,
SEC-011, SEC-012, SEC-013, SEC-014, SEC-015, SEC-018, SEC-021, SEC-022,
REL-05, REL-06, REL-07.

## Definition of Done (DoD)

- [ ] SEC-003/004 scope matrix == 06 §3.4 for all 5 keys × all endpoints.
- [ ] INT-105 restore canary: decrypt fails, canary 0× in dump+logs+queues.
- [ ] INT-104/SEC-011 tamper detected (update+delete) with correct reason.
- [ ] INT-100 saga: 9 steps completed within 60s/5min/24h bounds.
- [ ] All Mandatory Real Tests pass in CI `integration`+`security`+`chaos`, linked.
