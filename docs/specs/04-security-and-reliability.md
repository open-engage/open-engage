---
title: "Open-Engage v0.1 — Security & Reliability Specification"
status: "Normative for v0.1 security and reliability; conforms to docs/specs/00-SPEC-INDEX.md, 01-api-contracts.md and 02-database-schema.sql"
date: 2026-12-28
owner: "Spec Agent 4 (Security & Reliability)"
inputs:
  - docs/specs/00-SPEC-INDEX.md
  - docs/specs/01-api-contracts.md
  - docs/specs/02-database-schema.sql
  - docs/specs/02-schema-notes.md
  - docs/research/audit/FINAL-ACTION-PLAN.md (§1, §3, §4)
  - docs/research/audit/03-stack-simplification.md
  - docs/research/audit/04-product-verdict.md (§1, §5, §6)
  - docs/research/05-MVP-AND-ROADMAP-V2.md
authority: "docs/specs/00-SPEC-INDEX.md + docs/research/audit/FINAL-ACTION-PLAN.md win on any conflict. API surface/error codes follow 01-api-contracts.md; DDL/table and column names follow 02-database-schema.sql. Conflicts are listed in §15."
---

# Open-Engage v0.1 — Security & Reliability Specification

This document is the normative specification for the **threat model, authentication and authorization, single-org authorization, PII and encryption, erasure and DSAR, input-validation/injection defenses, outbound-webhook SSRF protections, rate limiting and quotas, reliability, data lifecycle, audit log, runbooks, and the security test matrix** of Open-Engage v0.1.

Normative language: **MUST**, **MUST NOT**, **SHOULD**, **MAY** (RFC 2119). A behaviour not marked optional is required.

**Evidence conventions** (per `00-SPEC-INDEX.md` §10): scope tags `[IN_SCOPE_V1]`, `[OUT_OF_SCOPE_V1]`, `[PROFILE_M_OPTIONAL]`, `[PROFILE_L_OPTIONAL]`; estimates `[ESTIMATE]`; unverified claims `[UNVERIFIED]`. Every external limit or API fact carries its source inline.

**Hard constraints that MUST be reflected in every implementation** (from `FINAL-ACTION-PLAN.md` and `04-product-verdict.md`):

| ID | Constraint | Where specified here |
|---|---|---|
| HC-1 | **No silent failure**: every rejected write is an explicit 4xx or a per-record error; 200 with hidden failure is forbidden. | §6, §8, §9 |
| HC-2 | **No duplicate logical send**: deterministic `message_id`, `send_ledger` claim in the same transaction as the state change, `idempotency_key` UNIQUE, lease fencing, no blind retry of ambiguous `sending`. | §9 |
| HC-3 | **Mandatory micro-batching ≥50 events/tx** for ingest (ack p95 ≤150 ms). | §6, §8, §9 |
| HC-4 | **`SendPolicyGate` ≠ `ActivationPolicyGate`**: caps and quiet hours never apply to webhooks/destinations. | §9 |
| HC-5 | **Unmerge scope**: last deterministic merge only, ≤30 days, refuses if either profile is erased. | §5 |
| HC-6 | **PII vault + key-destruction ledger outside the backup set**: master key never in DB or backups; restoring a backup cannot make an erased user readable. | §4, §5 |
| HC-7 | **30-day default raw-event retention** (7–90 days configurable) + purge job with dry-run counts. | §5, §10 |
| HC-8 | **Single-org authorization**: there is no tenant identifier. Principal `{actor_type, actor_id, role?, scopes}` authorizes every call; every query is scoped by object ownership within the one org; unknown object → 404, insufficient role/scope → 403. | §3 |
| HC-9 | **RFC 9457 Problem Details** for every error: `type`, `title`, `status`, `detail`, `instance`, `code`, `request_id`, `errors[]`. | §6 |
| HC-10 | **Stock PostgreSQL 18, no required extensions**; one binary; one default process `openengage serve`. | §9, §10 |

---

## 0. Contents, conventions, configuration

### 0.1 Contents

| § | Section | Primary consumer |
|---|---|---|
| 1 | Threat model | Security review, implementers |
| 2 | Authentication & authorization | `apps/api`, `crates/contracts`, CLI |
| 3 | Single-org authorization | `apps/api`, `apps/worker`, repositories |
| 4 | PII & encryption | `packages/pii`, `apps/api`, `apps/worker`, ops |
| 5 | Erasure cascade & DSAR | `apps/worker`, `apps/api`, ops, legal |
| 6 | Input validation & injection defense | `apps/api`, `packages/templates` |
| 7 | SSRF protection for outbound webhooks | `apps/worker` delivery, destinations |
| 8 | Rate limiting & quotas | `apps/api`, `apps/worker` |
| 9 | Reliability | `apps/worker`, `delivery.jobs`, ops |
| 10 | Data lifecycle | ops, schema |
| 11 | Audit log | `apps/api`, `apps/worker`, ops |
| 12 | Runbooks | ops/SRE |
| 13 | Security test matrix summary | `06-test-strategy.md`, CI |
| 14 | Cross-document references | all |
| 15 | Open questions & cross-document conflicts | orchestrator |

### 0.2 Shared conventions (must match `00-SPEC-INDEX.md` §4 and `01-api-contracts.md` §1–§2)

| Item | Value |
|---|---|
| Auth header | `Authorization: Bearer <api_key>`; on ingest endpoints only also `X-Write-Key: <api_key>`; if both are present `Authorization` wins; `X-Write-Key` is ignored elsewhere |
| 401 codes | `missing_credentials` (no credential) · `invalid_api_key` (unknown, expired or revoked key) |
| 403 codes | `insufficient_scope` · `forbidden` |
| Request id | `request_id` = UUID v7; accepted from `X-Request-Id` only if it matches `^[A-Za-z0-9._:-]{1,128}$`, otherwise generated; response always echoes `X-Request-Id` |
| Error format | `Content-Type: application/problem+json`: `type` = `https://docs.openengage.dev/problems/<code>`, `title`, `status`, `detail`, `instance` = `urn:openengage:request:<request_id>`, `code`, `request_id`, `errors[]` (`{field, code, message}`) |
| Pagination | `limit` (default 50, max 200) + `cursor`; response `{ "data": [...], "next_cursor": "..." }`; invalid cursor → `422 invalid_cursor` |
| Rate-limit headers | `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` on rate-limited responses; `Retry-After` (integer seconds ≥1) only on 429 |
| Timestamps | ISO-8601 UTC with `Z` in JSON (`2026-12-28T10:00:00Z`); Postgres `timestamptz`; DB time via `clock_timestamp()` |
| Status codes | exactly `00-SPEC-INDEX.md` §4 (`200/201/202/204/400/401/403/404/409/410/413/415/422/429/500/503`) |
| Unknown routes | 404 `not_found` |
| Unknown query params | ignored; unknown admin body fields → `422 invalid_payload` |

### 0.3 Configuration (environment variables)

All values are read once at startup; missing required values abort startup with exit code 2 and a message that never prints secret material.

| Variable | Default | Purpose |
|---|---|---|
| `OPENENGAGE_MASTER_KEY` | **required** | base64url (unpadded) 32-byte root secret, or a `kms://<provider>/<key-id>` reference when a KMS adapter is configured. Never stored in DB, backups, logs or audit |
| `OPENENGAGE_MASTER_KEY_FILE` | — | alternative to `OPENENGAGE_MASTER_KEY`: path to a `0400` file containing the same value |
| `OPENENGAGE_MASTER_KEY_ID` | `env:v1` | active `wrap_key_id` recorded in `identity.pii_vault.wrap_key_id` and `delivery.destinations.signing_secret_master_key_ref` |
| `OPENENGAGE_MASTER_KEY_KEYS` | — | comma-separated `wrap_key_id:<base64url-secret>` ring used during master-key rotation (old keys stay readable) |
| `PII_HASH_KEY` | **required** | 32-byte secret (base64url or hex) used for `HMAC-SHA-256` identifier hashing; never stored in DB (`02-schema-notes.md` §5.1) |
| `OPENENGAGE_KDL_DSN` | — | PostgreSQL DSN of the **external** key-destruction ledger database. **Required in production**; the ledger table must live on a volume outside the pgBackRest/main-backup set |
| `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS` | `false` | allows `http://` webhook URLs only to loopback hosts (local dev/tests); never in production |
| `OPENENGAGE_DEV_MODE` | `false` | allows non-`Secure` session/CSRF cookies and HTTP console for local dev; never in production |
| `OPENENGAGE_WEBHOOK_EGRESS_ALLOWLIST` | empty | optional comma-separated CIDR/FQDN allowlist for outbound webhooks (deny list always wins) |
| `OPENENGAGE_WEBHOOK_DENY_CIDRS` | empty | extra denied CIDRs added to the built-in deny list |
| `OPENENGAGE_METRICS_PUBLIC` | `false` | when `false`, `GET /metrics` requires scope `read`; when `true`, `/metrics` is unauthenticated |
| `OPENENGAGE_RAW_RETENTION_DAYS` | `30` | raw event retention; allowed range **7–90** (see `01-api-contracts.md` §14.4) |
| `OPENENGAGE_AUDIT_RETENTION_DAYS` | `365` | audit log retention; minimum 365 |
| `OPENENGAGE_EXPORT_RETENTION_DAYS` | `7` | export file retention |
| `OPENENGAGE_API_KEY_DEFAULT_TTL_DAYS` | `90` | default API key expiry (max 365) |
| `OPENENGAGE_SHUTDOWN_TIMEOUT` | `30s` | graceful shutdown drain budget |
| `OPENENGAGE_SES_SNS_TOPIC_ARN` | empty | expected SNS `TopicArn` for SES webhook verification (unset → `/webhooks/providers/ses` returns 503) |
| `TWILIO_AUTH_TOKEN` | empty | Twilio webhook signature verification (unset → `/webhooks/providers/twilio` returns 503) |
| `OPENENGAGE_PUBLIC_BASE_URL` | — | public base URL used to construct the Twilio signature string and unsubscribe URLs |
| `OPENENGAGE_EXPORT_DIR` | `/var/lib/openengage/exports` | local-disk `ObjectStore` root for export files |
| `OPENENGAGE_WORKER_MAX_INFLIGHT` | `20` | max claimed jobs per worker cycle (single instance) |
| `OPENENGAGE_WORKER_POLL_INTERVAL` | `500ms` | worker poll interval (250 ms–1 s) |
| `OPENENGAGE_METRICS_TOKEN` | — | **Removed (Revision 3):** `/metrics` auth is exactly `read`-or-public per `01 §1.3`; there is no second metrics token |

---

## 1. Threat model

### 1.1 Assets

| ID | Asset | Location (v0.1) | Required property |
|---|---|---|---|
| A1 | **PII** — email, phone, name, address, IP, declared custom fields | `identity.pii_vault.ciphertext` (AES-256-GCM under per-user DEK); raw never in `identity.profiles.attributes` or `events.events.properties` | Confidentiality, integrity, erasability |
| A2 | **API keys** | `app.api_keys.key_hash` (64-hex SHA-256 of the full key), `key_prefix` (display), `scopes` | Confidentiality, scoped authority, revocability |
| A3 | **Master key, `PII_HASH_KEY` & key ledger** | env/KMS; `OPENENGAGE_KDL_DSN` — never in DB or Postgres backups | Confidentiality, durability, separation from backups |
| A4 | **Event data** | `events.events` (partitioned; 30-day default; non-PII properties only) | Integrity, single-org authorization, retention |
| A5 | **Send capability** (ability to send email/SMS/webhooks; cost, sender reputation, spam abuse) | `journeys.*`, `delivery.send_ledger`, `delivery.jobs`, SES/Twilio credentials (env only) | Authorization, consent/suppression, no duplicate logical send |
| A6 | **Audit log** | `app.audit_log` (single SHA-256 hash chain) | Integrity, tamper evidence, retention ≥1 year |
| A7 | **Destination signing secrets / provider credentials** | `delivery.destinations.signing_secret_ciphertext` + `signing_secret_nonce` (AES-256-GCM under master-derived key); SES/Twilio secrets in env only | Confidentiality, rotation |
| A8 | **Export files** | local disk under `OPENENGAGE_EXPORT_DIR` | Confidentiality, server-generated paths, bounded retention |
| A9 | **Console sessions & users** | `app.users` (Argon2id hash), signed session cookie | Confidentiality, integrity, replay resistance |
| A10 | **Key-destruction evidence** | `identity.key_destruction_ledger` at `OPENENGAGE_KDL_DSN` (external ledger DB), `identity.deletion_requests.audit_bundle`, `app.audit_log` | Integrity, availability |

### 1.2 Actors

| Actor | Capabilities | Trust |
|---|---|---|
| **Anonymous internet** | Can reach `/v1/*`, `/webhooks/providers/*`, `/unsubscribe/*`, `/console/login`, `/healthz`, `/readyz`, `/openapi.json` | Untrusted |
| **Authenticated user** (`owner` / `admin` / `member`; console session or API key) | Finite set of permissions in §2.3 | Authenticated, not trusted beyond role/scope |
| **Compromised API key** | Valid key (possibly `ingest:write` only) used by an attacker | Untrusted; must be revocable and rate-limited |
| **Malicious / compromised key holder** | Valid low-scope key; tries unauthorized actions, internal network, metadata service, provider abuse, overspend, injection, CSV/HTML injection | Hostile |
| **Insider operator** | Shell, DB superuser, backups, logs | Trusted for availability; tamper-evidence + crypto-shredding limit abuse; not fully adversarial (see §1.5) |
| **Provider** (Amazon SES/SNS, Twilio) | Calls `POST /webhooks/providers/*` | Untrusted transport; must be signature-verified |
| **Webhook receiver** (operator-configured endpoint) | Receives outbound signed webhooks; may be slow, malicious, or SSRF target | Untrusted |
| **Browser** | Renders console; may run with attacker-controlled extensions | Untrusted content source; console output is escaped |
| **API operator** | Holds master key, `PII_HASH_KEY`, key ledger, DB superuser | Trusted (residual risk in §1.5) |

### 1.3 Trust boundaries

```text
              TB1 client/SDK ──► API edge            TB7 browser ──► console
                     │                                       │
                     ▼                                       ▼
     ┌──────────────────────── openengage serve ────────────────────────┐
     │  authn/authz ─► validation ─► rate limit ─► repositories          │
     └───────────┬───────────────────────────┬──────────────────────────┘
                 │ TB2 API ─► PostgreSQL     │ TB3 app ─► SES / Twilio (outbound)
                 ▼                             ▼
     PostgreSQL 18  (all durable data)   SES / Twilio ──► TB4 provider webhooks ──► API
                 │
                 │ TB6 app ─► master key (env/KMS), PII_HASH_KEY, key ledger (outside backup set)
                 ▼
     TB5 app ─► outbound webhook destination (untrusted URL; SSRF boundary)
                 │
                 ▼
     TB8 backup media (restored data may be older than the key ledger)
```

| Boundary | What crosses it | Enforcement |
|---|---|---|
| TB1 Client → API | untrusted JSON, API key | TLS (operator reverse proxy), API key auth (`key_hash` lookup), JSON Schema validation, size/depth limits, rate limits |
| TB2 API → PostgreSQL | parameterized SQL only | repositories take no tenant parameter (single-org); authorization checked in service layer before queries; DB role timeouts; least-privilege DB roles |
| TB3 App → provider | PII (recipient), secrets | TLS 1.2+, env credentials; no provider secret in DB/logs |
| TB4 Provider → API | provider webhooks | SNS signature / Twilio `X-Twilio-Signature`; dedupe; body cap; 2xx only after durable persist |
| TB5 App → destination | signed webhook | URL validation + DNS pinning + IP deny list + redirects ≤3 hops (each re-validated) + HMAC signature |
| TB6 App → keys | master key, hash key, key ledger | env/KMS; KDL database (`OPENENGAGE_KDL_DSN`) outside the backup set; never logged |
| TB7 Browser → console | session cookie, forms | signed HttpOnly cookie, CSRF token, HTML escaping, CSP |
| TB8 Backup → restored DB | old ciphertext + old wrapped DEKs | external KDL database (`OPENENGAGE_KDL_DSN`) + restore replay (§4.8–§4.9) |

### 1.4 STRIDE threat table

Enforcement points: `MW` = HTTP middleware, `SVC` = service/use-case layer, `REPO` = repository/SQL layer, `DB` = database constraint/role, `OPS` = deployment/operations.

| ID | STRIDE | Threat | Vector / example | Mitigation | Enforced at | Verification |
|---|---|---|---|---|---|---|
| T-01 | Spoofing | API key guessing / brute force | Random Bearer token | 256-bit-class random secret; SHA-256 hex hash at rest (`key_hash` UNIQUE); generic `401 invalid_api_key`; auth-failure throttle (20/5 min per prefix, 100/5 min per IP); audit `api_key.auth_failed` (aggregated) | MW, REPO | SEC-004, SEC-005 |
| T-02 | Spoofing | Console credential stuffing | Repeated logins | Argon2id password hash; per-(email) and per-IP rate limits; generic 401; audit `auth.login.failed` | MW, SVC | SEC-014 |
| T-03 | Spoofing | Session cookie forgery / theft | Tampered cookie | HMAC-SHA-256 signed cookie (master-derived `session_key`), HttpOnly, Secure (unless dev), SameSite=Lax, 12 h TTL; CSRF token; user status/role re-checked per request | MW | SEC-014 |
| T-04 | Spoofing | Forged SES/Twilio webhook | Attacker POSTs fake bounce | Verify SNS message signature (SigVersion 1/2, `SigningCertURL` allowlist `^sns\.[a-z0-9-]+\.amazonaws\.com$`, `TopicArn` match) / `X-Twilio-Signature` **before any state change**; invalid → `401 invalid_signature` | MW (provider verifier) | SEC-006, SEC-017 |
| T-05 | Spoofing | Forged outbound webhook to operator receiver | Attacker fakes delivery | `X-OpenEngage-Signature: v1=<hex HMAC-SHA-256>` over `timestamp + "." + raw_body`; `X-OpenEngage-Timestamp`; replay window ±300 s; `X-OpenEngage-Event-Id`; `X-OpenEngage-Delivery-Id` | SVC (destination adapter) | SEC-006 |
| T-06 | Tampering | SQL injection | `user_id` = `' OR 1=1--`, segment rule JSON | Parameterized SQL only (`$1..`); segment rules compiled from a closed AST to fixed SQL fragments with bound values; no user-controlled identifiers; CI grep gate | REPO | SEC-008 |
| T-07 | Tampering | Template injection / RCE | `{{ system('id') }}`, `{% include '/etc/passwd' %}` | Minimal Liquid subset only (§6.6); no function calls/includes; unknown tag/filter → `422 invalid_template`; bounded loops/time/output | SVC (`TemplateRenderer`) | SEC-019 |
| T-08 | Tampering | Audit log tampering | UPDATE/DELETE on `app.audit_log` | App DB role has `SELECT, INSERT` only on `app.audit_log`; single hash chain (`prev_hash`, `entry_hash`) per `02-schema-notes.md` §2.1; `openengage audit verify` | DB, OPS | SEC-011 |
| T-09 | Tampering | Mass assignment / unknown fields | `{"role":"owner"}` in PATCH body | Explicit field binding; admin endpoints reject unknown fields with `422 invalid_payload`; no generic map→struct binding | SVC | contract tests |
| T-10 | Tampering | CSV formula injection | profile name `=HYPERLINK(...)` in segment export | Prefix `'` + quote every field starting with `= + - @`, tab, CR, LF, full-width variants (§6.8) | SVC (export writer) | SEC-019 |
| T-11 | Tampering | Path traversal on export download | `export_id = "../../etc/passwd"` | Server-generated UUID paths only; reject non-UUID; `analytics.export_jobs.file_path` is authoritative; path normalization + prefix containment; no filename parameter | SVC (ObjectStore) | SEC-013 |
| T-12 | Repudiation | Destructive actions without evidence | Deletion of segment / erasure / purge | Every audited action writes `app.audit_log` in the same transaction (§11.3); `request_id`, actor, resource, counts | SVC, REPO | INT-115 |
| T-13 | Info disclosure | Unauthorized-role/scope access + existence oracle | Low-scope key or member role reads/acts on a profile/segment/run/destination/erasure/export it may not; unknown ids probed for existence | scope/role check before load (**403**); unknown id → **404** identical to never-existed; erased → **410**; authorization suite | REPO, SVC | SEC-001, INT-110 |
| T-14 | Info disclosure | PII in logs/errors/metrics | Logging request body / `email` field | Redacting log handler (§4.7); bodies/headers never logged; generic decrypt errors; no PII in metrics | MW, all loggers | SEC-009 |
| T-15 | Info disclosure | PII in backups after erasure | Restore pre-erasure backup | External key ledger holds per-user `key_secret`; erasure destroys it; ledger + master key are not in the DB backup set; restore replays `identity.key_destruction_ledger` before serving | SVC, OPS | SEC-010, INT-105 |
| T-16 | Info disclosure | SSRF via webhook destination | `http://169.254.169.254/latest/meta-data/` | Scheme allowlist, deny CIDRs, DNS pin + connect to vetted IP, redirects ≤3 hops each re-validated, no proxy, per-attempt re-resolve (§7) | SVC (destination client) | SEC-002 |
| T-17 | Info disclosure | Existence oracle via 401/403/404 or timing | Wrong key vs missing resource | Generic 401 for auth failures; unknown id → 404 identical to never-existed; authorization (403) decided from principal alone, never by loading another owner's object | MW, SVC | SEC-003, INT-110 |
| T-18 | Info disclosure | Secrets in DB/backups/logs | Destination signing secret, provider keys | Provider secrets env-only; destination signing secret AES-256-GCM encrypted, only prefix returned after creation; key ledger outside backups | SVC, OPS | SEC-012 |
| T-19 | Info disclosure | Cursor tampering | Forged, expired, wrong-version, or wrong-sort cursor replayed | Cursor server-signed with `cursor_key` (master-derived), versioned (`v=1`), expiry + sort/filter bound in payload; any mismatch → `422 invalid_cursor` | MW, REPO | SEC-001, SEC-013 |
| T-20 | Info disclosure | Raw PII in event properties or profile attributes | `properties.email`, `traits.phone` | Ingest strips PII-classified keys and writes them to `identity.pii_vault`; `profiles.attributes` rejects/redirects PII keys; profiles carry only `pii_ref`/`email_hash`/`phone_hash` (§4.1, §4.4) | SVC (ingest) | SEC-009, SEC-016 |
| T-21 | Denial of service | Ingest flood / noisy key | 100k req/s from one key | Per-key/scope sharded time-bucket counters; `429 rate_limited`/`quota_exceeded` + `Retry-After` + `X-RateLimit-*`; per-cycle worker inflight cap | MW, REPO | SEC-018 |
| T-22 | Denial of service | Expensive preview/count | Segment rule forcing full scan | Preview = indexed sample `LIMIT`; count from membership/rollup; exact event windows async with `estimate: true`; `statement_timeout` | SVC, DB | contract tests |
| T-23 | Denial of service | Provider webhook flood / spoofing | Many unsigned POSTs | 1 MiB body cap; signature check before DB; invalid signature → 401 and per-IP throttle; dedupe on `(provider, provider_event_id)`; 200 only after durable persist | MW, SVC | SEC-006, SEC-017 |
| T-24 | Denial of service | Slow webhook consumer blocks others | One destination never responds | Per-destination queue isolation + `max_concurrency` (default 5), `timeout_ms` (default 5000), retries, DLQ; never global head-of-line | SVC, REPO | delivery tests |
| T-25 | Denial of service | Disk exhaustion | 30 d events, logs, exports, DLQ | Partition drop retention, per-table retention jobs, export 7 d, DLQ 14 d, disk alerts at 70%/85%, runbook RB-05 | OPS | RB-05 |
| T-26 | Denial of service | Connection exhaustion | Many requests / long tx | Pool caps + timeouts; `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`; `503 service_unavailable` | DB, OPS | §9.10 |
| T-27 | Denial of service | JSON bomb | Deep nesting / giant strings | Body caps (32 KB / 500 KB / 1 MiB), depth ≤32, property keys ≤256 chars, 500 keys/event; `413 payload_too_large` / `422 invalid_payload` before decode | MW | SEC-007 |
| T-28 | Elevation of privilege | Member → owner / scope escalation | Role changes, creating a key with more scopes | Role matrix (§2.3); key scopes must be a subset of the creating user's scopes (`01-api-contracts.md` §1.3); API key management owner-only CLI | SVC, OPS | SEC-003, SEC-004 |
| T-29 | Elevation of privilege | Erasure / privacy abuse | Member calls erasure | owner/admin only; audited | SVC | SEC-003 |
| T-30 | Elevation of privilege | Recovery of erased data via restore | Operator restores old backup and uses old ledger | Runbook RB-08 mandates current ledger; restore replays ledger; restore canary test; compaction before backup | OPS | SEC-010, INT-105 |

### 1.5 Explicit non-goals (v0.1)

- **SSO/OIDC/SAML, SCIM, fine-grained RBAC beyond `owner`/`admin`/`member`, multi-environment sandboxes** — `OUT_OF_SCOPE_V1` (v0.2+; `00-SPEC-INDEX.md` §3).
- **Multi-region, regional cells/data-residency routing, dedicated tenant clusters** — `OUT_OF_SCOPE_V1` (`PROFILE_L_OPTIONAL`).
- **Protection against a malicious operator holding the master key, the current key ledger and DB superuser access** — the operator is trusted for availability; crypto-shredding protects against *backups* and *erased data resurrection*, not against a root operator who deliberately decrypts live data. Residual risk documented.
- **Network-layer DDoS/WAF, TLS termination hardening, OS hardening** — operator/reverse-proxy responsibility; the app assumes TLS terminates in front of it (compose dev is HTTP).
- **Transparent encryption of every column at rest** — only classified PII fields and secrets are envelope-encrypted by the app; everything else relies on disk/volume encryption (§10.4).
- **Mobile SDK, push, in-app** — `OUT_OF_SCOPE_V1`.
- **HSM/FIPS 140-3 certification**; KMS adapter is optional, env master key is the v0.1 default.
- **Mail content sanitization beyond contextual escaping**; templates are operator-authored, rendered output escaped per channel.
- **Browser extension / endpoint malware**.
- **SOC 2 / ISO 27001 certification** — `OUT_OF_SCOPE_V1`.
- **Multi-org tenancy, per-tenant quotas/retention, row-level security (RLS)** — `OUT_OF_SCOPE_V1`. v0.1 is single-org; retention is deployment-level (`02-schema-notes.md` §3.2).

---

## 2. Authentication & authorization

### 2.1 API key format & storage

**Format** (grep-able for secret scanning):

```text
oe_{env}_{secret}
```

| Part | Grammar | Purpose |
|---|---|---|
| `oe_` | literal | vendor prefix |
| `env` | `live` or `test` | informational; both address the same single-org data in v0.1 (no separate sandbox) |
| `secret` | 8–64 chars from `[A-Za-z0-9_]` (recommended: 35 random base62 chars, matching the `01-api-contracts.md` example `oe_test_7Qm2x8Vb1Nc4Rt6Yz9Ka3Ld5Pw8Ss0Uf2Hj`) | carrier of the secret; only its SHA-256 hash is stored |

Full regex: `^oe_(live|test)_[A-Za-z0-9_]{8,64}$`

- `key_prefix` = first 12 characters of the full key (e.g. `oe_live_k7m3`), displayed in lists; `app.api_keys.key_prefix` constraint is 4–16 chars (`02-database-schema.sql`).
- `key_hash` = lowercase hex of `SHA-256(UTF8(full_key))`, 64 chars (`app.api_keys.key_hash UNIQUE`).
- The full key is printed **once** at creation/rotation and never stored or logged; only `key_prefix` and `key_hash` exist at rest.
- The API key is validated by hashing the presented key and looking up the unique `key_hash`; no prefix-based lookup and no secret comparison against stored plaintext.

**Storage** (`app.api_keys`, authoritative DDL `docs/specs/02-database-schema.sql`):

| Column | Type | Notes |
|---|---|---|
| `api_key_id` | `uuid PRIMARY KEY DEFAULT uuidv7()` | internal id |
| `name` | `text NOT NULL` | human label, 1–200 chars |
| `key_prefix` | `text NOT NULL` | first 12 chars (display only) |
| `key_hash` | `text NOT NULL UNIQUE` | 64 lowercase hex SHA-256 of the full key |
| `scopes` | `text[] NOT NULL` | subset of the exactly-five scopes in §2.1.1; never `*` |
| `status` | `text NOT NULL` | `active` \| `revoked` |
| `created_by` | `uuid REFERENCES app.users(user_id)` | creating principal |
| `created_at` | `timestamptz NOT NULL` | |
| `last_used_at` | `timestamptz` | debounced update (≤1 write/60 s per key) |
| `revoked_at` | `timestamptz` | immediate revocation |
| `expires_at` | `timestamptz NULL` | default `created_at + 90 days`; max 365 days |

**Verification algorithm** (middleware, every protected request):

1. Extract the key from `Authorization: Bearer <key>`; on ingest endpoints (`/v1/identify`, `/v1/track`, `/v1/page`, `/v1/screen`, `/v1/group`, `/v1/alias`, `/v1/batch`) also accept `X-Write-Key` and HTTP Basic (`Authorization: Basic base64(<write_key>:)`, the write key as username with an empty password, for Segment HTTP compatibility) when `Authorization` is absent. If `Authorization` is present it wins over `X-Write-Key`; malformed Basic credentials or an empty username → `401 invalid_api_key`. Missing → `401 missing_credentials`.
2. Validate the regex `^oe_(live|test)_[A-Za-z0-9_]{8,64}$`. If invalid → `401 invalid_api_key` (increment failure counters).
3. Compute `key_hash = lower(hex(SHA-256(UTF8(full_key))))` and query:

```sql
SELECT api_key_id, scopes, status, expires_at, created_by
FROM app.api_keys
WHERE key_hash = $1;
```

4. If no row, or `status <> 'active'`, or (`expires_at IS NOT NULL AND expires_at <= clock_timestamp()`) → `401 invalid_api_key`. The response never distinguishes unknown, expired, or revoked keys (`01-api-contracts.md` §2.3).
5. Resolve the creating user's single-org role in `app.roles` (keyed by `user_id` alone); the effective permission is role ceiling **AND** `scopes`. A key whose creating user no longer has a role is rejected with `401 invalid_api_key`. Secret comparison (hash lookup / any in-process compare) MUST be constant-time with respect to the presented secret and MUST NOT short-circuit on a prefix match (algorithm-neutral requirement; no specific crate or function is mandated).
6. Update `last_used_at` at most once per 60 s:

```sql
UPDATE app.api_keys
SET last_used_at = clock_timestamp()
WHERE api_key_id = $1
  AND (last_used_at IS NULL OR last_used_at < clock_timestamp() - interval '60 seconds');
```

7. Attach principal `{actor_type: "api_key", actor_id: api_key_id, user_id: created_by, role, scopes}` (single-org: no tenant field exists).

**401 example — missing credentials** (exact shape per `01-api-contracts.md` §2.2):

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/problem+json
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5

{
  "type": "https://docs.openengage.dev/problems/missing_credentials",
  "title": "Missing credentials",
  "status": 401,
  "detail": "An API key is required in the Authorization header (or X-Write-Key on ingest endpoints).",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "missing_credentials",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

**401 example — invalid API key**:

```json
{
  "type": "https://docs.openengage.dev/problems/invalid_api_key",
  "title": "Invalid API key",
  "status": 401,
  "detail": "The supplied API key is unknown, expired or revoked.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "invalid_api_key",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

#### 2.1.1 Scopes (exactly five)

API keys carry **exactly five** possible scopes system-wide. There are no others.

| Scope | Grants |
|---|---|
| `ingest:write` | All ingest endpoints (`POST /v1/identify`, `/track`, `/page`, `/screen`, `/group`, `/alias`, `/batch`) |
| `admin` | All non-import, non-privacy writes: segment/journey/template/destination/message writes, journey trigger/cancel, profile merge/unmerge/suppress/consents-write, segment export create |
| `import:manage` | `POST /v1/imports`, `POST /v1/imports/{import_id}/pause`, `/resume`, `/cancel` (imports only) |
| `privacy:erase` | `DELETE /v1/profiles/{user_id}`; `POST /v1/privacy/erasure`; `POST /v1/privacy/retention/purge` (DSAR export create/poll is `admin`; download is `read` — see §2.3 G7/G8) |
| `read` | **All GETs** (profiles, events, segments, journeys/runs, templates, messages, destinations/deliveries, consents, audit-log, limits, usage, imports list/detail/errors/report, exports download, metrics) plus read-only POSTs (`/preview`, `/validate`) |

#### 2.1.2 Role bundles (single-org ceilings)

Roles are single-org (`owner` / `admin` / `member`, §2.2). A key's scopes MUST be a subset of its creating user's role ceiling. Effective permission = role ceiling **AND** key `scopes` (console sessions: role only).

| Role | Scope ceiling (max scopes a key created by this user may carry) |
|---|---|
| `owner` | all five: `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read` |
| `admin` | all five (same ceiling; owner-only actions — API-key management, role changes — remain CLI/owner-gated, §2.1.3/§2.3) |
| `member` | `ingest:write`, `read` |

Missing scope → `403 insufficient_scope` with `detail` naming the required scope.

#### 2.1.3 Key lifecycle

- **Creation / rotation / revocation** (CLI in v0.1; API key management REST endpoints are not in the canonical API surface — see §15):

```bash
openengage api-key create --name "ingest-prod" \
  --scopes ingest:write --expires-in 90d
# rotate: creates a new key with same scopes/owner; old key expires after grace (default 24h, max 7d)
openengage api-key rotate --api-key-id <api_key_id> --grace 24h
# revoke immediately
openengage api-key revoke --api-key-id <api_key_id>
```

  - Rotation creates a new `app.api_keys` row with identical `name`, `scopes`, `created_by`; sets the old row's `expires_at = min(old.expires_at, clock_timestamp() + grace)` (never extends it). Both keys work until the old key expires. The new full key is printed once to stdout.
  - Revocation sets `status='revoked'`, `revoked_at=clock_timestamp()`; the next request with that key returns `401 invalid_api_key`.
  - Audit actions: `api_key.created`, `api_key.rotated`, `api_key.revoked` (metadata: `api_key_id`, `key_prefix`, `scopes`, `expires_at`; never the secret).
- **Expiry**: default 90 days (`OPENENGAGE_API_KEY_DEFAULT_TTL_DAYS`), maximum 365 days; expired keys fail with `401 invalid_api_key`.
- **Last used**: `last_used_at` updated at most once per 60 s; exposed in CLI/key listings as `last_used_at`.
- **Auth failure throttling**: 20 failed authentications per 5 minutes per `key_prefix` and 100 per 5 minutes per client IP → `429 rate_limited` with `Retry-After: 300`. Successful authentication resets the per-prefix counter.

### 2.2 Console (dashboard) authentication

The v0.1 console is **read-only** (`00-SPEC-INDEX.md` §1; `04-product-verdict.md` C15). Local single-org users only — no SSO/OIDC in v0.1.

- `app.users` (`02-database-schema.sql`): global users with `user_id uuid DEFAULT uuidv7()`, `email text NOT NULL UNIQUE` (lowercase), `display_name`, `password_hash` (nullable for invite-only/disabled accounts), `status` (`active` | `disabled`), `last_login_at`, timestamps.
- `app.roles`: primary key `user_id` (single-org; no tenant component), `role` ∈ `owner` | `admin` | `member`, `granted_by`, `created_at`. The deployment MUST have at least one `owner`; attempts to demote or disable the last owner return `409 conflict`.
- **Password hashing**: Argon2id (RFC 9106) with `m=65536 KiB`, `t=3`, `p=2`, 16-byte random salt, 32-byte hash; stored as `argon2id$v=19$m=65536,t=3,p=2$<salt-b64>$<hash-b64>`. Password minimum 12 characters. Verification MUST be constant-time (algorithm-neutral).
- **Sessions** (no new session table in v0.1): cookie `oe_session` = `base64url(payload) + "." + base64url(HMAC-SHA-256(session_key, payload))`, `session_key = HKDF-SHA-256(master_key, info="openengage:v1:session")`. Payload: `{"sub":"<user_id>","iat":<unix>,"exp":<unix>,"csrf":"<16 bytes b64url>"}` (no tenant field). Cookie attributes: `HttpOnly; SameSite=Lax; Path=/; Max-Age=43200` and `Secure` unless `OPENENGAGE_DEV_MODE=true`. Lifetime 12 h absolute. On each request the server verifies the signature, expiry, `app.users.status='active'`, and reads the current role from `app.roles` (role changes apply immediately).
- **Console endpoints** (HTML/JSON, outside `/v1`): `POST /console/login` (form `email`, `password`; sets cookie), `POST /console/logout` (clears cookie), `GET /console/session` (JSON principal). All other console pages are read-only mirrors of the corresponding `GET /v1/*` endpoints, except the enumerated action POSTs in `05-ui-ux-and-sdks.md` §1.2 (preview, validate, retention purge, delivery replay, erasure-create) which require the §2.3 scopes + CSRF token and change no authored definitions. `05-ui-ux-and-sdks.md` is the dashboard/SDK contract; `06-test-strategy.md` is the test plan. Logout in v0.1 clears the cookie; there is no server-side session revocation list (12 h maximum lifetime; documented limitation, §15).
- **CSRF**: any console POST requires the `csrf` value from the session payload echoed in `_csrf` or `X-CSRF-Token`; mismatch → `403 forbidden`.
- **Login rate limit**: 10 failed attempts per 5 minutes per `(email)` and 100 per 5 minutes per client IP → `429 rate_limited` with `Retry-After`.
- **Bootstrap** (CLI only):

```bash
openengage user create --email owner@acme.example --role owner --password-stdin
openengage user create --email a@acme.example --role admin --password-stdin
openengage user set-role --user-id <user_id> --role admin
```

### 2.3 Role permission matrix per endpoint group (single-org)

Effective permission = role ceiling (§2.1.2) **AND** API-key scope present (console sessions: role only). Exactly five scopes exist (§2.1.1): ingest=`ingest:write`; all GETs + read-only POSTs (`preview`/`validate`)=`read`; non-import/non-privacy writes=`admin`; imports writes=`import:manage`; profile DELETE + privacy erasure/retention purge=`privacy:erase`; DSAR export create/poll=`admin`, download=`read`.

| # | Endpoint group | `owner` | `admin` | `member` | Required API-key scope |
|---|---|---|---|---|---|
| G1 | Ingest `POST /v1/{identify,track,page,screen,group,alias,batch}` | ✅ | ✅ | ✅ | `ingest:write` |
| G2 | All reads: profiles/events/consents GET, segments/journeys/runs/templates/messages/destinations/deliveries GET, segment members GET, audit-log, limits, usage, metrics | ✅ | ✅ | ✅ | `read` |
| G3 | Read-only POSTs: segment/template `preview`, journey `validate` | ✅ | ✅ | ✅ | `read` |
| G4 | Non-import/non-privacy writes: consents write, profile merge/unmerge/suppress, segments write/members/snapshot/reconcile, segment export create, journeys write/activate/pause/trigger/cancel, templates write, messages send, destinations write/test/replay | ✅ | ✅ | ❌ | `admin` |
| G5 | Imports writes: `POST /v1/imports`, pause/resume/cancel | ✅ | ✅ | ❌ | `import:manage` |
| G6 | Imports reads: list/detail/errors/errors-export/report | ✅ | ✅ | ✅ | `read` |
| G7 | Privacy: `DELETE /v1/profiles/{user_id}`, `POST /v1/privacy/erasure`, `POST /v1/privacy/retention/purge` | ✅ | ✅ | ❌ | `privacy:erase` |
| G7b | DSAR export create + poll (`POST/GET /v1/profiles/{user_id}/export*`) | ✅ | ✅ | ❌ | `admin` |
| G8 | Privacy/DSAR reads: erasure list/detail GET, segment export poll/download, DSAR download (`GET /v1/exports/{export_id}`) | ✅ | ✅ | ✅ | `read` (DSAR poll stays `admin` per G7b) |
| G9 | API-key management (CLI) | ✅ | ❌ | ❌ | owner role only (CLI) |
| G10 | Role management / retention config (CLI) | ✅ | ❌ | ❌ | owner role only (CLI) |
| G11 | Console read-only pages `/console/*` | ✅ | ✅ | ✅ | session |
| G12 | `/healthz`, `/readyz`, `/openapi.json` | public | public | public | none |

**403 response example** (`01-api-contracts.md` §2.2):

```http
HTTP/1.1 403 Forbidden
Content-Type: application/problem+json
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5

{
  "type": "https://docs.openengage.dev/problems/insufficient_scope",
  "title": "Insufficient scope",
  "status": 403,
  "detail": "The API key is missing the required scope 'admin'.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "insufficient_scope",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {"field": "", "code": "insufficient_scope", "message": "required scope: admin"}
  ]
}
```

**401 vs 403 vs 404 vs 410 semantics**:

| Situation | Status | `code` |
|---|---|---|
| No credential | **401** | `missing_credentials` |
| Unknown, expired, or revoked API key; disabled user; expired/invalid session | **401** | `invalid_api_key` (generic; never says which) |
| Valid credentials, missing scope or insufficient role | **403** | `insufficient_scope` or `forbidden` |
| Object does not exist | **404** | `<resource>_not_found` (e.g. `profile_not_found`) — identical body to any unknown id |
| Object erased | **410** | `user_erased` |
| Auth failures exceed throttle | **429** | `rate_limited` |
| Malformed, expired, wrong-version, or wrong-sort pagination cursor | **422** | `invalid_cursor` |

### 2.4 SSO / OIDC / SCIM

`OUT_OF_SCOPE_V1`. v0.1 has local users with passwords and API keys only. Re-entry: OIDC in v0.2, SCIM in v0.3 (`05-MVP-AND-ROADMAP-V2.md` §2). No OIDC routes, no SAML handling, no SCIM endpoints exist in v0.1; unknown `/v1/*` routes → `404 not_found`.

### 2.5 Auth audit

Every authentication success/failure class that can be tied to an existing key or user, key lifecycle action, session login/logout, and role change writes an `app.audit_log` entry (§11.3). Auth failures that cannot be tied to a valid key/user are recorded only in rate-limit counters and log lines (no secret, no raw key). Audit metadata never includes the raw key, `key_hash`, password, or session cookie.

---

## 3. Single-org authorization

v0.1 is **single-tenant / single-org only**. There is no tenant identifier on any row, in any query, in any token, cursor, hash input, AAD string, dedupe key or export path. (Multi-org tenancy and row-level security are `OUT_OF_SCOPE_V1`; no RLS policies are defined in v0.1.)

### 3.1 Model and defense in depth

The principal is `{actor_type, actor_id, role?, scopes}` (`actor_type` = `api_key` | `user` | `system`; `role` present for console sessions and for API keys via their creating user). Every query is unscoped by tenant and scoped only by object ownership within the single org: load by primary id, then authorize from the principal's role/scopes (§2.3) — never by deriving a tenant from the request.

| Layer | Mechanism | Enforcement |
|---|---|---|
| L1 — Principal | No tenant value is accepted from path/query/body/header. Authorization derives solely from the authenticated principal (API-key row or session) in §2. | middleware |
| L2 — Service | Handlers authorize role/scope **before** loading objects; repository methods take object ids only (no tenant parameter survives anywhere). Only the store package issues SQL (CI grep + code review). | code structure |
| L3 — SQL | Queries filter by object id (and status/guards), never by a tenant predicate. Primary/unique keys are object keys alone (`(event_id)`, `(channel, recipient_hash)`, `(provider, provider_event_id)`, `UNIQUE(key_id)`). | repository |
| L4 — Tests | Authorization suite (§3.2/§3.4) covers every endpoint group against real Postgres. | CI |

**Repository pattern** (column names follow the single-org DDL owned by Reviewer 2):

```sql
-- GOOD: object id only; authorization already enforced from the principal
SELECT user_id, pii_ref, email_hash, phone_hash, attributes, status,
       first_seen_at, last_seen_at, created_at, updated_at
FROM identity.profiles
WHERE user_id = $1;

UPDATE identity.profiles
SET attributes = attributes || $2::jsonb, updated_at = clock_timestamp()
WHERE user_id = $1 AND status = 'active'
RETURNING user_id;
```

**Not-found vs forbidden**: insufficient role/scope is decided from the principal alone → `403` without loading the object. An authorized caller asking for an unknown id → `404` identical to never-existed (no existence hint in `detail`). An erased object → `410` (§2.3).

**404 response example** (byte-identical for any unknown id):

```json
{
  "type": "https://docs.openengage.dev/problems/profile_not_found",
  "title": "Profile not found",
  "status": 404,
  "detail": "No profile with that user_id exists.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "profile_not_found",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

### 3.2 Unauthorized-access matrix (replaces the former cross-tenant IDOR matrix)

Every row uses a valid but **insufficiently authorized** principal (missing scope, or `member` role where `admin`/`import:manage`/`privacy:erase` is required). Expected: `403 insufficient_scope`/`forbidden` for scope/role denials (decided before object load, so the response never confirms whether the id exists), `404 <resource>_not_found` for unknown ids under an authorized principal, **`410 user_erased`** only for an erased profile under an authorized principal, `422 invalid_cursor` for a tampered/expired/wrong-version cursor. No side effect in any row.

| # | Endpoint | Authorized principal + unknown id | Under-authorized principal |
|---|---|---|---|
| 1–2 | `GET /v1/profiles/{user_id}`, `/events` | 404 `profile_not_found` | 403 (no `read`) |
| 3 | `DELETE /v1/profiles/{user_id}` | 404 `profile_not_found` (410 if erased) | 403 (no `privacy:erase`) |
| 4–6 | DSAR export create/poll, `GET /v1/exports/{export_id}` | 404 `profile_not_found` / `export_not_found` | create/poll: 403 (no `admin`); download GET: 403 (no `read`) |
| 7–8 | `POST .../suppress`, consents read/write | 404 `profile_not_found` | suppress/consents-write: 403 (no `admin`); consents-read: 403 (no `read`) |
| 9–10 | `POST /v1/profiles/merge`, `/merges/{merge_id}/unmerge` | 404 `profile_not_found` / `merge_not_found` | 403 (no `admin`) |
| 11–15 | Segments CRUD/preview/members/snapshot/reconcile/export | 404 `segment_not_found` / `export_not_found` | writes: 403 (no `admin`); reads/preview: 403 (no `read`) |
| 16–19 | Journeys CRUD/validate/activate/pause/trigger, runs, run cancel | 404 `journey_not_found` / `journey_run_not_found` | writes/actions: 403 (no `admin`); reads/validate: 403 (no `read`) |
| 20 | `GET /v1/templates/{template_id}`, `POST .../preview` | 404 `template_not_found` | 403 (no `read`) |
| 21–22 | Destinations CRUD/test/deliveries/replay | 404 `destination_not_found` / `delivery_not_found`; no test call | writes/test/replay: 403 (no `admin`); reads: 403 (no `read`) |
| 23 | `GET /v1/privacy/erasure/{request_id}` | 404 `erasure_request_not_found` | 403 (no `read`) |
| 24 | `POST /v1/privacy/erasure`, retention purge | 404 n/a (no object id) | 403 (no `privacy:erase`) |
| 25 | `POST /v1/imports` + pause/resume/cancel | unknown `import_id` → 404 `import_not_found` | 403 (no `import:manage`) |
| 26 | `GET /v1/messages?journey_id=<unknown>`, `GET /v1/audit-log?subject_id=<unknown>` | 200 with `data: []` | 403 (no `read`) |
| 27 | Any `GET` list with tampered/expired/wrong-version/`v` ≠ 1 cursor | 422 `invalid_cursor` | 422 (cursor checked after auth; no scope bypass) |
| 28 | Admin body with an unknown/tenant field | 422 `invalid_payload` (`unknown_field`) — tenant fields do not exist and are never honored | same |
| 29 | `POST /v1/imports` with a key lacking `import:manage` (e.g. `read` only) | 403 `insufficient_scope` | 403 `insufficient_scope` (member ceiling has no `import:manage`) |

**Cursor format** (opaque, server-signed, **versioned, not tenant-bound**):

```text
cursor = base64url(JSON{"v":1,"s":"<sort_key>","last":"<last_value>","id":"<last_id>","exp":<unix>})
         + "." + base64url(HMAC-SHA-256(cursor_key, payload))
cursor_key = HKDF-SHA-256(master_key, info="openengage:v1:cursor")
```

On decode: verify HMAC in constant time, `v == 1`, `exp > now`, and the sort/filter params match the request; otherwise `422 invalid_cursor` (`01-api-contracts.md` §1.8). A cursor carries no tenant binding because there is no tenant.

### 3.3 Aggregates, counts and exports

- Segment member counts are computed from `segments.segment_membership WHERE segment_id = $1` (or the single-org rollup). There is no tenant predicate to add; aggregate endpoints still require scope `read` (§2.3).
- Export files are stored at `<OPENENGAGE_EXPORT_DIR>/<export_id>.<ext>`, and `analytics.export_jobs` is looked up by `export_id` alone; an unknown `export_id` is indistinguishable from a missing one (`404 export_not_found`).
- Usage counters (`app.usage_counters`) are keyed by `(counter_key, bucket_kind, bucket_start, shard)` (§8.4).
- `/metrics` carries no tenant labels (aggregate only); `/v1/usage` and `/v1/limits` return the single-org deployment values and require scope `read`.
- There is **no** `GET /v1/workspaces` endpoint in the single-org API (cross-file fix for Reviewer 2: remove it from 01/00; an unknown route returns `404 not_found`).

### 3.4 Isolation/authorization test gate

`06-test-strategy.md` §8.1 (SEC-001) and §4.11 (INT-110, INT-111) MUST automate the matrix in §3.2 against real Postgres: under-authorized principals get `403` with no side effect and no object-existence leak; authorized principals get the identical `404` for unknown ids and `410` for erased profiles; tampered cursors get `422`. Any leak across REST, counts, exports, cursors or admin SQL blocks release (`04-product-verdict.md` §6 E7, read single-org).

---
## 4. PII & encryption

### 4.1 PII classification

Raw PII is **never stored** in `events.events.properties`, `identity.profiles.attributes`, `delivery.jobs.payload`, `app.audit_log`, or logs. Direct identifiers exist only inside `identity.pii_vault.ciphertext` or as keyed hashes (`02-database-schema.sql` header, `02-schema-notes.md` §5.1).

| Field | Class | Storage at rest | Matching | API exposure | Logs / metrics |
|---|---|---|---|---|---|
| `email` | Direct identifier | `identity.pii_vault.ciphertext` JSON key `email`; `identity.identifiers.value` (identifier_type `email`, 64-hex hash); `identity.profiles.email_hash` (32-byte digest) | `HMAC-SHA-256(PII_HASH_KEY, 'email' \| normalized)` | `GET /v1/profiles/{user_id}` returns decrypted value in `identifiers[]` per `01-api-contracts.md` §3.1; all other endpoints never include it | Redacted |
| `phone` | Direct identifier | Same, JSON key `phone`; identifier_type `phone` | Same with `'phone'` and E.164 | Same as email | Redacted |
| `name`, `first_name`, `last_name` | Direct identifier | `identity.pii_vault.ciphertext` JSON keys | none | Not returned in profile JSON; DSAR export only | Redacted |
| `address` | Direct identifier | `identity.pii_vault.ciphertext` JSON key `address` | none | Not returned in profile JSON; DSAR export only | Redacted |
| `ip` | Online identifier | `identity.pii_vault.ciphertext` JSON key `ip` if sent; never in events | none | Not returned in profile JSON; DSAR export only | Redacted |
| Declared custom PII | Direct identifier as declared | `identity.pii_vault.ciphertext` JSON key `custom.<path>` | none | Not returned in profile JSON; DSAR export only | Redacted |
| Destination signing secret | Secret (not PII) | `delivery.destinations.signing_secret_ciphertext` (AES-256-GCM under master-derived `secret_key`), `signing_secret_nonce` | n/a | `signing_secret_prefix` (first 10 chars); full value once at create/rotate | Never logged |
| API key | Secret (not PII) | `app.api_keys.key_hash` (SHA-256 hex) | n/a | `key_prefix` | Never logged |

**PII keys recognized by default** (matched case-insensitively on `traits`, `properties` and `context`): `email`, `phone`, `name`, `first_name`, `last_name`, `address`, `ip`. Any path declared with `"x-openengage-pii": true` in `events.event_schemas` is also classified PII. `attributes` on a profile MUST contain non-PII traits only (`02-database-schema.sql` comment on `identity.profiles.attributes`).

Normative rules:

1. PII is stripped at ingest and written to `identity.pii_vault.ciphertext` **before** any `events.events` insert; the stored event `properties` contains only non-PII fields (§4.4).
2. `properties` remain permissive by default (§6): undeclared non-PII fields are stored as-is. Operators declare custom PII in the deployment schema (`x-openengage-pii: true`).
3. An event without a resolvable identity is rejected with 4xx (`missing_identity`) — never stored without a user.
4. Raw PII MUST NOT appear in logs, metrics, error details, job payloads, webhook payloads, or audit metadata.
5. Unmasked PII is returned only by: `GET /v1/profiles/{user_id}` (inside `identifiers[]`, requires scope `read`, per `01-api-contracts.md` §3.1/§6.1), the DSAR export (create/poll scope `admin`, download scope `read`, audited `profile.exported`), and template rendering at send time. List endpoints (`/events`, `/messages`, `/segments/{id}/members`, `/audit-log`, `/usage`) never include PII. The console masks email/phone in list views; only the profile detail page shows the values returned by `GET /v1/profiles/{user_id}`.
6. Strict deployment schema validation runs **before** PII stripping; PII keys are routed to the vault, not reported as schema violations.

### 4.2 Key hierarchy

```text
OPENENGAGE_MASTER_KEY (env/KMS, wrap_key_id e.g. env:v1)          PII_HASH_KEY (env, separate)
   │  HKDF-SHA-256 (RFC 5869), distinct info strings                  │
   ├─ "openengage:v1:session"  → session_key (console cookie HMAC)   └─ HMAC-SHA-256 for identifier hashes (§4.6)
   ├─ "openengage:v1:cursor"   → cursor_key  (pagination cursor HMAC)
   ├─ "openengage:v1:secret"   → secret_key  (destination signing-secret envelope)
   └─ + per-user key_secret (32 bytes, external key ledger, outside backup set)
        └─ HKDF-SHA-256(ikm=master_key, salt=key_secret, info="openengage:v1:pii-wrap") = KEK (32 bytes)
             └─ AES-256-KW (RFC 3394) wraps the per-user DEK (32 bytes) → identity.pii_vault.wrapped_dek (40 bytes)
                  └─ AES-256-GCM (NIST SP 800-38D) encrypts the user's PII JSON → ciphertext/nonce/auth_tag
```

- **Master key input**: `OPENENGAGE_MASTER_KEY` = unpadded base64url of exactly 32 bytes, or `OPENENGAGE_MASTER_KEY_FILE` (mode `0400`), or a `kms://<provider>/<key-id>` reference when a KMS adapter is configured. **Never** stored in the database, backups, logs, or audit. Missing/malformed → process exits with code 2 (`OPENENGAGE_MASTER_KEY is required (32 bytes base64url)`) without echoing the value.
- **Key ring / rotation**: `OPENENGAGE_MASTER_KEY_KEYS` holds comma-separated `wrap_key_id:<base64url>` entries plus the active `OPENENGAGE_MASTER_KEY_ID` (default `env:v1`). New encryptions and wraps use the active key; decryption selects the key by the `wrap_key_id` stored in the row/envelope.
- **Per-user DEK**: 32 random bytes from the OS CSPRNG, unique per `user_id`, stored wrapped as `identity.pii_vault.wrapped_dek` (40 bytes = 8-byte default IV ‖ 32-byte wrapped key, RFC 3394: https://www.rfc-editor.org/rfc/rfc3394.html). `identity.pii_vault.key_id` is the opaque DEK id referenced by `identity.profiles.pii_ref`.
- **HKDF** per RFC 5869 (https://www.rfc-editor.org/rfc/rfc5869.html): `PRK = HMAC-SHA-256(salt, ikm)`, `OKM = HMAC-SHA-256(PRK, info || 0x01)` truncated to 32 bytes.
- `PII_HASH_KEY` is an independent secret (never derived from the master key in production) so master-key rotation does not break identifier lookups. Rotating `PII_HASH_KEY` is `OUT_OF_SCOPE_V1` (`02-schema-notes.md` §12 item 7).

### 4.3 AES-256-GCM envelope format

Every vault row carries this logical envelope (JSON form for docs/exports; DB column mapping below):

```json
{
  "v": 1,
  "alg": "AES-256-GCM",
  "key_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "wrap_key_id": "env:v1",
  "nonce": "q83vEjRWeJq83vEj",
  "ciphertext": "9f2c...",
  "auth_tag": "3b1d...",
  "aad": "oe:pii:v1|user=usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5|key=0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c6|wrap=env:v1"
}
```

| Component | `identity.pii_vault` column | Encoding | Rules |
|---|---|---|---|
| `v` | `key_version` (integer, starts at 1) | integer | incremented on each re-encryption |
| `alg` | `algorithm` | text | exactly `AES-256-GCM` |
| `key_id` | `key_id` (uuid) | UUID v7 | opaque DEK id; referenced by `identity.profiles.pii_ref` |
| `wrap_key_id` | `wrap_key_id` (text) | text | master key alias/version (`env:v1`, `kms:alias/openengage-main:v3`) |
| `nonce` | `nonce` (`bytea`, 12 bytes) | base64url in JSON | random per encryption, never reused under the same DEK |
| `ciphertext` | `ciphertext` (`bytea`) | base64url in JSON | AES-256-GCM encryption of the UTF-8 JSON object of PII fields |
| `auth_tag` | `auth_tag` (`bytea`, 16 bytes) | base64url in JSON | 128-bit GCM tag |
| `aad` | computed, not stored | string | exact canonical AAD as shown; decryption MUST recompute it and reject on mismatch |

- **Plaintext** of `ciphertext` is the user's PII JSON object with deterministic key order, e.g. `{"email":"ada@example.com","phone":"+905551234567","first_name":"Ada"}` (keys sorted, UTF-8, no insignificant whitespace).
- **AAD** binds ciphertext to user, DEK id and wrapping key (no tenant component): `oe:pii:v1|user=<user_id>|key=<key_id>|wrap=<wrap_key_id>`. Any mismatch → authentication failure → `pii_decrypt_failed` (HTTP 500 with generic detail, never partial plaintext).
- **Nonce discipline**: NIST SP 800-38D recommends 96-bit IVs (§5.2.1.1) and limits each key to 2^32 invocations (§8.3) — https://csrc.nist.gov/pubs/sp/800/38/d/final. A per-user DEK handles a handful of fields; the bound is never approached. A fresh nonce is generated on every write.
- Destination signing secrets use the same AES-256-GCM construction under `secret_key` with AAD `oe:secret:v1|destination=<destination_id>|field=signing_secret`.

### 4.4 PII handling at ingest (events and profile)

Input event:

```json
{
  "type": "track",
  "userId": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "event": "order_completed",
  "properties": {
    "email": "ada@example.com",
    "phone": "+905551234567",
    "order_id": "o_1042"
  }
}
```

Processing in the ingest transaction:

1. Resolve the profile (`user_id`).
2. Extract every PII-classified key from `properties`, `traits`, and `context` (default list in §4.1 plus schema-declared paths).
3. Write/merge the extracted values into `identity.pii_vault.ciphertext` for that user (encrypt the full PII JSON under the user's DEK). If any email/phone was provided, update the keyed hashes in `identity.identifiers` and `identity.profiles.email_hash`/`phone_hash` (§4.6).
4. Insert the event with PII keys removed:

```json
{
  "properties": {
    "order_id": "o_1042"
  }
}
```

`events.events.properties` therefore never contains PII. Profile `attributes` never contain PII keys; a `traits.email` / `traits.phone` value is routed to the vault and `identifiers`, not `attributes` (`02-database-schema.sql` comments on `identity.profiles`). Template rendering (`profile.email`, `profile.phone`) reads from the vault at send time.

> **Note on "encryption in event properties"**: v0.1 does not store encrypted PII inline in `events.events.properties`. Any PII submitted inside event `properties`/`context` is extracted, **encrypted into `identity.pii_vault.ciphertext`**, and removed from the event row before insert (per `02-database-schema.sql` comments on `events.events.properties`). Thus no plaintext PII exists in events and no ciphertext needs to be decrypted for event scans; PII is decrypted only for authorized profile reads, DSAR export, and template rendering.

### 4.5 Per-user DEK in `identity.pii_vault`

Authoritative DDL (single-org, Reviewer 2 owns the merged DDL): `02-database-schema.sql` (`identity.pii_vault`): `user_id`, `key_id uuid`, `wrap_key_id text DEFAULT 'env:v1'`, `wrapped_dek bytea`, `algorithm text`, `ciphertext bytea`, `nonce bytea(12)`, `auth_tag bytea(16)`, `key_version integer`, `destroyed_at`, `destroyed_by_request_id`, `created_at`, `updated_at`; PK `(user_id)`; CHECK enforcing all-or-nothing destruction.

**Write path (same transaction as the event/profile update)**:

1. Serialize per user: `SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || $2, 0));`
2. Read the existing vault row. If it exists and `destroyed_at IS NULL`, unwrap the DEK with the KEK (master key + ledger `key_secret`), merge the PII JSON, re-encrypt with a fresh nonce, and update.
3. If no row exists: issue a `key_secret` in the key ledger (§4.8), generate a 32-byte DEK, wrap it, and insert. If the ledger is unavailable, fail the request with `503 service_unavailable` (never store unencrypted PII).

```sql
INSERT INTO identity.pii_vault
  (user_id, wrap_key_id, wrapped_dek, ciphertext, nonce, auth_tag, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp())
ON CONFLICT (user_id) DO UPDATE
SET wrap_key_id = EXCLUDED.wrap_key_id,
    wrapped_dek = EXCLUDED.wrapped_dek,
    ciphertext  = EXCLUDED.ciphertext,
    nonce       = EXCLUDED.nonce,
    auth_tag    = EXCLUDED.auth_tag,
    key_version = identity.pii_vault.key_version + 1,
    updated_at  = clock_timestamp()
WHERE identity.pii_vault.destroyed_at IS NULL
RETURNING key_id;
```

4. Update `identity.profiles.pii_ref = key_id` in the same transaction.

### 4.6 Hashing for matching

Exact formula (`02-schema-notes.md` §5.1, `02-database-schema.sql` comments on `identity.profiles`/`identity.identifiers`):

| Kind | Normalization | Stored form |
|---|---|---|
| `email` | trim, lowercase, collapse surrounding whitespace; max 320 chars; must contain `@` | 64-char lowercase hex of `HMAC-SHA-256(PII_HASH_KEY, '|email|' || normalized_email)` in `identity.identifiers.value` (`identifier_type='email'`) and `identity.profiles.email_hash` (raw 32-byte digest) |
| `phone` | strip spaces, `-`, `(`, `)`, `.`; must match E.164 `^\+[1-9][0-9]{7,14}$` | same formula with `'|phone|'` and E.164; `identity.identifiers.value` (`identifier_type='phone'`) and `identity.profiles.phone_hash` |
| `anonymous_id`, `external_id`, `device_id` | opaque, trimmed, max 255 | stored raw (not PII identifiers) in `identity.identifiers` |

```sql
-- email lookup: $2 = lower(hex(HMAC-SHA-256(PII_HASH_KEY, '|email|' || normalized_email)))
SELECT user_id
FROM identity.identifiers
WHERE identifier_type = 'email' AND value = $1;

-- profile by email digest (raw 32 bytes)
SELECT user_id
FROM identity.profiles
WHERE email_hash = $1;
```

- The HMAC input is `type|normalized` with no tenant component (single-org): identical normalized emails hash identically, which is what makes identifier lookup/dedupe work in the one org.
- `delivery.suppressions.recipient_hash` uses the same 32-byte keyed digest, so suppression checks never need raw PII.
- Raw email/phone exist only in `identity.pii_vault.ciphertext`; `PII_HASH_KEY` comes from the environment and is never stored in the database.
- `PII_HASH_KEY` rotation is not supported in v0.1 (`OUT_OF_SCOPE_V1`); changing the key would require rehashing every identifier from the vault.

### 4.7 Masking and redaction

| Value | Mask function (used in logs, non-profile views) | Example |
|---|---|---|
| email | first rune of local part + `***@` + domain | `ada.lovelace@example.com` → `a***@example.com` |
| phone | first 3 chars + six `*` + last 2 | `+905551234567` → `+90******67` |
| name / first_name / last_name | first rune + `***` | `Ada` → `A***` |
| IPv4 | zero last octet | `203.0.113.42` → `203.0.113.0` |
| IPv6 | keep first 64 bits, zero the rest | `2001:db8:1:2:3:4:5:6` → `2001:db8:1:2::` |
| API key | `key_prefix` + `…` | `oe_live_k7m3…` |
| Webhook signing secret | first 10 chars (`signing_secret_prefix`) | `whsec_5b9e` |

**Log redaction** (structured JSON log handler on every record, error string and access log): any key matching case-insensitively `email`, `phone`, `name`, `first_name`, `last_name`, `address`, `ip`, `ip_address`, `password`, `password_hash`, `api_key`, `authorization`, `x-write-key`, `cookie`, `set-cookie`, `token`, `secret`, `signing_secret`, `master_key`, `pii_hash_key`, `key_secret`, `key_hash` is replaced with `"[REDACTED]"`. Any string matching `oe_(live|test)_[A-Za-z0-9_]{8,64}` is replaced with `"[REDACTED_API_KEY]"`. Request/response bodies and headers are never logged. Query strings are stripped from logged URLs.

**API responses**:
- `GET /v1/profiles/{user_id}` returns `identifiers[]` with decrypted `email`/`phone` values (per `01-api-contracts.md` §3.1, §6.1); requires scope `read`.
- `GET /v1/profiles/{user_id}/events`, `GET /v1/messages`, `GET /v1/segments/{segment_id}/members`, `GET /v1/audit-log`, `GET /v1/usage` never include PII (events store no PII; list projections exclude vault fields).
- Errors, 404 details, and logs never echo PII.
- The DSAR export contains decrypted PII by design (`privacy.dsar.exported` audited).

### 4.8 Key ledger (outside the backup set; single canonical variable)

**Why**: `identity.pii_vault` and its backups contain `wrapped_dek` + ciphertext. If the DEK could be recovered from the master key alone, restoring a pre-erasure backup would resurrect the erased user's PII (`FINAL-ACTION-PLAN.md` D19/C10). Therefore each DEK's KEK also depends on a per-user `key_secret` stored **only in the external key ledger**, which is not part of the Postgres data directory or the pgBackRest repository. Destruction removes the secret; a restored backup then has no path to the KEK.

**Single canonical store**: the ledger lives in the separate database at **`OPENENGAGE_KDL_DSN`** (the one canonical variable; there is no file-path ledger variable). It holds exactly two concerns:

| Artifact | Location | Contents |
|---|---|---|
| Per-user key secrets | key-ledger DB at `OPENENGAGE_KDL_DSN`, hash-chained issuance/destruction entry log (append-only; entry hash = SHA-256 over previous entry hash ‖ canonical entry, keys sorted, UTC microsecond timestamps) | `issue`/`destroy` entries per `key_id`: `user_id`, `key_id`, active `key_secret` (destroy entries record only its SHA-256), reason, request id, timestamps. Compacted/logically purged of destroyed secrets by the `destroy_dek` step. |
| Key-destruction ledger table | `identity.key_destruction_ledger` **in the same external ledger DB** at `OPENENGAGE_KDL_DSN` (production); dev compose may use the main DB, but then the restore rule still applies | one row per destroyed `key_id`: `destruction_id`, `user_id`, `key_id`, `request_id`, `destroyed_at`, `master_key_ref`, `reason`, `applied_at`, `recorded_at`; `UNIQUE (key_id)` (single-org merged DDL, Reviewer 2) |

`key_id` matches `identity.pii_vault.key_id`. If the ledger is unavailable, PII writes and the `destroy_dek` erasure step fail closed with `503 service_unavailable` / step `failed` — never silent success.

**Restore replay** (runs automatically in `openengage serve` before `/readyz` turns 200, and manually via `openengage erasure reconcile --from-ledger`):

```sql
-- Replay destruction rows from the external ledger DB into the restored main DB
UPDATE identity.pii_vault v
SET ciphertext = NULL,
    wrapped_dek = NULL,
    nonce = NULL,
    auth_tag = NULL,
    destroyed_at = l.destroyed_at,
    destroyed_by_request_id = l.request_id,
    updated_at = clock_timestamp()
FROM identity.key_destruction_ledger l
WHERE v.key_id = l.key_id
  AND (v.destroyed_at IS NULL OR v.destroyed_at < l.destroyed_at);

UPDATE identity.key_destruction_ledger
SET applied_at = clock_timestamp()
WHERE applied_at IS NULL;
```

**Ledger commands**:

```bash
openengage key-ledger status                                  # active/destroyed counts, head hash
openengage key-ledger verify                                  # verify entry hash chain; exit 0/1
openengage key-ledger status --user <user_id>                 # active | destroyed | missing
openengage key-ledger compact                                 # remove destroyed secrets (secure delete)
openengage erasure reconcile --from-ledger                    # replay destruction rows after restore
```

Compaction MUST run as part of `destroy_dek` and as a pre-backup hook before every pgBackRest full backup.

**Restore rule (normative)**: the **current** ledger DB at `OPENENGAGE_KDL_DSN` is authoritative; never pair a restored DB backup with an older ledger. With the current ledger, a pre-erasure backup has no `key_secret` for destroyed users and decryption is impossible. Startup MUST fail if `OPENENGAGE_KDL_DSN` points inside the main backup set in production (`06-test-strategy.md` INT-106).

### 4.9 Backups and the restore canary

**In a Postgres backup**: `identity.pii_vault` ciphertext + `wrapped_dek`, encrypted destination secrets, all tables. **Not in the backup set**: `OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`, the external ledger DB at `OPENENGAGE_KDL_DSN`.

**`openengage pii canary`**: `openengage pii canary --user <user_id>` attempts to load the vault row, resolve the ledger `key_secret`, unwrap the DEK and decrypt; it prints `readable=<true|false> reason=<KEY_DESTROYED|NO_PROFILE|OK|DECRYPT_FAILED>` and exits 0 when the check ran (exit 1 only on command/DB error). The erasure canary passes when `readable=false`.

**Canary test (CI: `06-test-strategy.md` INT-105; runbook RB-08)**:

```bash
# 0. Precondition: user exists with PII; take a backup BEFORE erasure
pgbackrest --stanza=main --type=full backup
pgbackrest info                      # note the backup label, e.g. 20261228-100000F

# 1. Erase the user (saga completes: destroy_dek + ledger append + compaction)
curl -sS -X POST -H "Authorization: Bearer $API_KEY" -H 'Content-Type: application/json' \
  -d '{"user_id":"usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5","reason":"user_request"}' \
  "$BASE/v1/privacy/erasure"
openengage key-ledger status --user "$USER"   # state=destroyed

# 2. Restore the pre-erasure backup to a fresh instance
pgbackrest --stanza=main --delta --set=20261228-100000F restore
pg_ctl -D "$PGDATA" start

# 3. Start openengage with the SAME master key, SAME PII_HASH_KEY and CURRENT (post-destroy) ledger
#    (OPENENGAGE_KDL_DSN points at the external ledger DB; startup replay runs before ready)
openengage serve &

# 4. Canary assertions
openengage pii canary --user "$USER"
# expected: readable=false reason=KEY_DESTROYED  (exit 0)
curl -sS -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $ADMIN_KEY" \
  "$BASE/v1/profiles/$USER"
# expected: 410  (user_erased after ledger replay/reconciliation)
```

The CI test MUST also assert that the master key value and the ledger DB contents are absent from the dump (`pg_dump` grep = 0), and that restarting without `OPENENGAGE_MASTER_KEY` fails closed (`06-test-strategy.md` SEC-010, SEC-015, INT-105).

### 4.10 Key rotation

**(a) Master key rotation** (offline maintenance, operator):

1. Add the new key alongside the old: `OPENENGAGE_MASTER_KEY_KEYS=env:v2:<new>,env:v1:<old>` and `OPENENGAGE_MASTER_KEY_ID=env:v2`; restart.
2. Run `openengage keys rewrap --to env:v2` (CLI-driven maintenance batches of 500; not a `delivery.jobs.kind` in v0.1): for every `identity.pii_vault` row, unwrap the DEK with the old key + ledger `key_secret`, re-wrap with the new KEK, update `wrap_key_id` and `wrapped_dek`; re-encrypt destination signing secrets with the new `secret_key` and update `signing_secret_master_key_ref`; `PII_HASH_KEY`-derived hashes are unaffected.
3. Console sessions and cursors become invalid (session/cursor keys derive from the master key) — users log in again; clients restart pagination.
4. Verify `openengage keys verify --wrap-key-id env:v1` reports 0 rows remaining. Keep `env:v1` configured ≥30 days, then remove it.
5. Audit `key.rewrap.completed`.

**(b) `PII_HASH_KEY` rotation**: `OUT_OF_SCOPE_V1` (would require rehashing every identifier from the vault; documented in `02-schema-notes.md` §12).

**(c) API key rotation**: §2.1.3 (`openengage api-key rotate`).

**(d) Webhook signing secret rotation**: `PATCH /v1/destinations/{destination_id}` with `{"signing_secret": "<32–128 visible ASCII>"}` per `01-api-contracts.md` §10.1.4; response includes the full `signing_secret` once and `signing_secret_prefix` is updated; audit `destination.secret.rotated`. If `signing_secret` is omitted at creation the server generates `whsec_` + base64url(32 random bytes).

**(e) Provider credentials (SES/Twilio)**: rotate in env; no DB copy exists.

---

## 5. Erasure cascade & DSAR

### 5.1 Erasure API contracts (`01-api-contracts.md` §11)

**Create erasure request** — `POST /v1/privacy/erasure` (scope `privacy:erase`; 60 req/min):

```json
{
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "reason": "user_request",
  "metadata": {"ticket": "1234"}
}
```

`reason` ∈ `user_request` (default) | `legal` | `admin`; `metadata` is stored in audit metadata and MUST NOT contain PII.

Response `202 Accepted` (ErasureRequest, `01-api-contracts.md` §3.10):

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "related_user_ids": [],
  "status": "pending",
  "reason": "user_request",
  "requested_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "requested_at": "2026-12-28T10:00:00Z",
  "started_at": null,
  "key_destroyed_at": null,
  "completed_at": null,
  "canary_result": null,
  "audit_bundle": null,
  "error": null,
  "updated_at": "2026-12-28T10:00:00Z",
  "steps": [
    {"step_name": "block_sends", "step_order": 1, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "destroy_dek", "step_order": 2, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "delete_identity_rows", "step_order": 3, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "delete_events", "step_order": 4, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "delete_delivery_rows", "step_order": 5, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "delete_analytics_rows", "step_order": 6, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "destination_delete", "step_order": 7, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "canary_reads", "step_order": 8, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"},
    {"step_name": "audit_bundle", "step_order": 9, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z"}
  ]
}
```

- `DELETE /v1/profiles/{user_id}` (scope `privacy:erase`) is equivalent to `POST /v1/privacy/erasure` with `reason: "user_request"`.
- `GET /v1/privacy/erasure` and `GET /v1/privacy/erasure/{request_id}` (scope `read`, 600 req/min).
- Errors: `404 profile_not_found` (unknown `user_id`), `409 erasure_in_progress` (open request for this user), `410 user_erased` (already erased), `422 invalid_payload`, `429 rate_limited`.
- `status`: `pending` | `in_progress` | `completed` | `failed` | `cancelled` (same as `identity.deletion_requests.status`, `01-api-contracts.md` §3.10).
- `canary_result`: `{ "profile_absent": true, "events_count": 0, "pii_unreadable": true, "sends_blocked": true }` written at `canary_reads` (`null` before).
- One open request per `user_id` is enforced by the `identity.deletion_requests` partial unique index (`02-database-schema.sql`).

### 5.2 Deletion saga — schema, steps, states (authoritative: `02-database-schema.sql` + `02-schema-notes.md` §6)

Tables `identity.deletion_requests` (`request_id`, `user_id`, `related_user_ids text[]`, `status`, `reason`, `requested_by`, `requested_at`, `started_at`, `completed_at`, `key_destroyed_at`, `canary_result jsonb`, `audit_bundle jsonb`, `error`, `updated_at`) and `identity.deletion_request_steps` (`request_id`, `step_name`, `step_order`, `status`, `attempts`, `result jsonb`, `error`, `started_at`, `completed_at`, `updated_at`; PK `(request_id, step_name)`).

- **Request status**: `pending | in_progress | completed | failed | cancelled`; **step status**: `pending | in_progress | completed | failed | skipped`.
- `related_user_ids` captures the merge group at request time; every step operates on `user_id = ANY(related_user_ids)`.
- Each step runs in its own transaction, is idempotent by `(request_id, step_name)`, and uses `erasure.step` jobs in `delivery.jobs`.
- `destroy_dek` MUST complete within **60 s** of request acceptance; hot tables within **5 min**; full saga within **24 h** (`00-SPEC-INDEX.md` §7).

| Order | `step_name` | Tables / columns touched | Operations | Target | Failure handling |
|---|---|---|---|---|---|
| 1 | `block_sends` | `delivery.suppressions` (`channel`, `recipient_hash`, `reason`, `source`); `journeys.journey_runs` (`status`, `ended_at`, `end_reason`); `journeys.journey_waiters` (`status`, `fired_reason`); `journeys.journey_signals`; `delivery.outbound_webhook_events` | Compute email/phone hashes before deletion; upsert suppressions `channel IN ('email','sms','webhook')`, `reason='erasure'`, `source='erasure'` keyed by `recipient_hash`; cancel open runs (`end_reason='erasure'`), waiting waiters, pending signals/outbound events | ≤60 s | retry; if PII already unreadable, still insert `webhook` suppression from user hash |
| 2 | `destroy_dek` | external ledger DB at `OPENENGAGE_KDL_DSN` (`destroy` + compact); `identity.key_destruction_ledger`; `identity.pii_vault` (`ciphertext`, `wrapped_dek`, `nonce`, `auth_tag`, `destroyed_at`, `destroyed_by_request_id`); `identity.deletion_requests.key_destroyed_at` | Exact SQL from `02-schema-notes.md` §6.4 below | **≤60 s from request** | retry; fails closed if ledger unavailable; later steps never start until this succeeds |
| 3 | `delete_identity_rows` | `identity.identifiers`, `identity.consents`, `identity.merge_log`, `identity.pii_vault`, `identity.profiles`, `segments.segment_membership`, `segments.segment_dirty_users`, `segments.segment_defs.member_count` | Delete rows for `user_id = ANY(related_user_ids)`; enqueue reconcile for affected segments | ≤5 min (hot) | retry |
| 4 | `delete_events` | `events.events` (all partitions, `user_id`) | Batched deletes per day partition (e.g. 10,000 rows/tx) until 0 rows; record counts | ≤5 min | retry |
| 5 | `delete_delivery_rows` | `delivery.send_ledger`, `delivery.provider_events`, `delivery.outbound_webhook_events` (by `subject_id`), `delivery.jobs` (`payload`/`dedupe_key` referencing the group), `journeys.journey_signals`, `journeys.journey_goals`, `journeys.journey_runs` (cascade waiters/goals) | Delete rows for the group; redact/clear job payloads; delete pending webhook events | ≤5 min | retry |
| 6 | `delete_analytics_rows` | `analytics.user_daily_features`, `analytics.segment_counts_daily` (recompute affected days), `app.usage_counters` (`user_id = ANY`), `analytics.export_jobs` + export files | Delete per-user rows; cancel/delete DSAR export files; recompute segment counts | ≤5 min | retry |
| 7 | `destination_delete` | `delivery.jobs` (kind `delivery.webhook`), `delivery.outbound_webhook_events` | Enqueue `Destination.Delete` for destinations that received this user (signed webhook no-op; mock destination in CI records the call); record queued job id | async; ≤24 h | retry enqueue; delivery failures go to webhook DLQ and do not block erasure completion |
| 8 | `canary_reads` | read-only; writes `identity.deletion_requests.canary_result` | Run the canary SQL in §5.3; fail the step if any expected-zero query returns > 0 | ≤5 min | retry; on persistent failure request `failed` + SEV2; never write completion audit |
| 9 | `audit_bundle` | `app.audit_log`, `identity.deletion_requests.audit_bundle`, `status='completed'`, `completed_at` | Write audit `profile.erased`; store bundle; emit `profile.deleted` outbound webhook | ≤1 min | retry |

**`destroy_dek` exact SQL** (`02-schema-notes.md` §6.4; runs in one transaction after the external ledger-DB append + compaction):

```sql
BEGIN;
-- $1 = request_id, $2 = user_id
WITH destroyed AS (
    UPDATE identity.pii_vault
    SET ciphertext               = NULL,
        wrapped_dek              = NULL,
        nonce                     = NULL,
        auth_tag                 = NULL,
        destroyed_at             = clock_timestamp(),
        destroyed_by_request_id = $1,
        updated_at               = clock_timestamp()
    WHERE user_id = $2
      AND destroyed_at IS NULL
    RETURNING user_id, key_id
)
INSERT INTO identity.key_destruction_ledger
    (user_id, key_id, request_id, destroyed_at, master_key_ref, reason)
SELECT user_id, key_id, $1, clock_timestamp(), 'env:v1', 'erasure'
FROM destroyed
ON CONFLICT (key_id) DO NOTHING;

UPDATE identity.deletion_requests
SET key_destroyed_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE request_id = $1;
COMMIT;
```

- If `pii_vault` has no row (user had no PII), the step is marked `completed` with 0 rows and no ledger row; this is not an error.
- The external ledger DB appends a `destroy` record and compacts the user's `key_secret` **before** the DB transaction commits; if the ledger write fails, the transaction is rolled back and the step retried.
- Re-running the step is idempotent: the ledger append is skipped if a `destroy` record already exists for `(user_id, key_id)`; the DB `UPDATE` is a no-op when already destroyed.

### 5.3 Canary read queries (exact, from `02-schema-notes.md` §6.3)

Parameters: `$1 = related_user_ids text[]` (merge group), `$2 = recipient_hashes bytea[]` (email/phone keyed hashes captured before step 3). All except the last MUST return 0.

```sql
SELECT 'profile'                  AS check_name, count(*) AS remaining FROM identity.profiles               WHERE user_id = ANY($1)
UNION ALL
SELECT 'identifiers',        count(*) FROM identity.identifiers        WHERE user_id = ANY($1)
UNION ALL
SELECT 'pii_vault',          count(*) FROM identity.pii_vault          WHERE user_id = ANY($1)
UNION ALL
SELECT 'consents',           count(*) FROM identity.consents           WHERE user_id = ANY($1)
UNION ALL
SELECT 'merge_log',          count(*) FROM identity.merge_log          WHERE (source_user_id = ANY($1) OR target_user_id = ANY($1))
UNION ALL
SELECT 'events',             count(*) FROM events.events               WHERE user_id = ANY($1)
UNION ALL
SELECT 'segment_membership', count(*) FROM segments.segment_membership WHERE user_id = ANY($1)
UNION ALL
SELECT 'segment_dirty_users', count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_runs',       count(*) FROM journeys.journey_runs       WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_waiters',    count(*) FROM journeys.journey_waiters    WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_signals',    count(*) FROM journeys.journey_signals    WHERE user_id = ANY($1)
UNION ALL
SELECT 'journey_goals',      count(*) FROM journeys.journey_goals      WHERE user_id = ANY($1)
UNION ALL
SELECT 'send_ledger',        count(*) FROM delivery.send_ledger        WHERE user_id = ANY($1)
UNION ALL
SELECT 'provider_events',    count(*) FROM delivery.provider_events    WHERE recipient_hash = ANY($2)
UNION ALL
SELECT 'outbound_webhook_events', count(*) FROM delivery.outbound_webhook_events WHERE subject_id = ANY($1)
UNION ALL
SELECT 'user_daily_features', count(*) FROM analytics.user_daily_features WHERE user_id = ANY($1)
UNION ALL
SELECT 'usage_counters',     count(*) FROM app.usage_counters          WHERE user_id = ANY($1);

-- Positive canary: suppression rows must exist for the user's hashes after step 1
-- (hash-only, reason = 'erasure'); expected >= 1.
SELECT count(*) AS erasure_suppressions
FROM delivery.suppressions
WHERE recipient_hash = ANY($2) AND reason = 'erasure';
```

Expected `canary_result` JSON stored in `identity.deletion_requests.canary_result`:

```json
{
  "profile": 0, "identifiers": 0, "pii_vault": 0, "consents": 0, "merge_log": 0,
  "events": 0, "segment_membership": 0, "segment_dirty_users": 0,
  "journey_runs": 0, "journey_waiters": 0, "journey_signals": 0, "journey_goals": 0,
  "send_ledger": 0, "provider_events": 0, "outbound_webhook_events": 0,
  "user_daily_features": 0, "usage_counters": 0,
  "erasure_suppressions": 2, "pii_decrypt": "failed_key_destroyed"
}
```

The API `canary_result` object (`01-api-contracts.md` §3.10) is derived from these results: `{"profile_absent": true, "events_count": 0, "pii_unreadable": true, "sends_blocked": true}`.

### 5.4 Audit bundle

Stored in `identity.deletion_requests.audit_bundle` and as `app.audit_log` event `profile.erased` (`02-schema-notes.md` §6.7), containing:

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "related_user_ids": ["usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5"],
  "requested_at": "2026-12-28T10:00:00Z",
  "key_destroyed_at": "2026-12-28T10:00:02Z",
  "key_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c6",
  "key_secret_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "completed_at": "2026-12-28T10:00:09Z",
  "step_durations_ms": {"block_sends": 812, "destroy_dek": 1043, "delete_identity_rows": 655, "delete_events": 6021, "delete_delivery_rows": 2890, "delete_analytics_rows": 311, "destination_delete": 402, "canary_reads": 205, "audit_bundle": 40},
  "rows_deleted": {"identifiers": 2, "consents": 1, "events": 258, "segment_membership": 3, "journey_runs": 1, "send_ledger": 2, "provider_events": 1},
  "canary_result": {"profile": 0, "identifiers": 0, "pii_vault": 0, "consents": 0, "events": 0, "send_ledger": 0, "journey_runs": 0, "erasure_suppressions": 2, "pii_decrypt": "failed_key_destroyed"},
  "destination_jobs": [{"destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb", "kind": "profile.deleted", "job_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cf"}]
}
```

### 5.5 Suppression, consent, re-ingest, unmerge

- **Suppression first**: `block_sends` runs before `destroy_dek`. `delivery.suppressions` is keyed by `(channel, recipient_hash)` with `channel IN ('email','sms','webhook')`; `recipient_hash` is the keyed HMAC digest (no reversible PII). Suppression rows are retained indefinitely (keyed hashes only) and are **kept** by erasure (never deleted).
- **Consent**: `identity.consents` rows for the group are deleted in `delete_identity_rows`. An erasure suppression blocks all sends regardless of later consent events; an owner/admin must explicitly remove the suppression to allow sending again (audited `suppression.deleted`).
- **Active journeys**: open runs are cancelled and waiters cancelled in `block_sends`; `SendPolicyGate` also checks suppression/erasure inside the send-claim transaction, so a race cannot send after `block_sends` commits.
- **Re-ingest**: identifiers and profile are deleted; a later event with the same `user_id` creates a new profile and a new DEK, while the erasure suppression (by keyed hash) still blocks sending.
- **Unmerge**: refuses with `409` if either profile is erased (`user_erased` / `unmerge_not_latest` / `unmerge_window_expired` per `01-api-contracts.md`). Unmerge only splits the last deterministic merge within 30 days and does not reverse sends or destination uploads (HC-5).
- **Audit log** and the key-destruction ledger are **not** deleted by erasure (pseudonymous evidence only, ≥1 year).

### 5.6 DSAR access export (`01-api-contracts.md` §6.7–§6.9)

`POST /v1/profiles/{user_id}/export` (scope `admin`, rate 120/min; per `01-api-contracts.md` §6.7):

```json
{"format": "json"}
```

`format` is `json` (default) or `csv` (`01-api-contracts.md` §6.7). Response `202 Accepted` (ExportInfo):

```json
{
  "export_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "kind": "dsar_access",
  "status": "pending",
  "params": { "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "format": "json" },
  "row_count": null,
  "file_bytes": null,
  "content_type": "application/json",
  "download_url": null,
  "created_at": "2026-12-28T10:20:00Z",
  "started_at": null,
  "completed_at": null,
  "expires_at": null,
  "error": null
}
```

- Poll `GET /v1/profiles/{user_id}/export/{export_id}` → `200` ExportInfo (`status` ∈ `pending | running | completed | failed | cancelled`; `download_url` set when completed); download `GET /v1/exports/{export_id}` (`200` file, `410 export_expired` after `expires_at`; scope `read`). Files are retained 7 days (`OPENENGAGE_EXPORT_RETENTION_DAYS`).
- Errors: `404 profile_not_found` / `export_not_found`, `410 user_erased`, `409 export_not_ready`, `409 export_failed`, `403 insufficient_scope`.
- Audit action: `privacy.dsar.exported` (`01-api-contracts.md` §12.8; also `profile.exported` for profile PII reads).
- Export content (recorded in `analytics.export_jobs` with `kind='dsar_access'`, stored via `ObjectStore` at `<OPENENGAGE_EXPORT_DIR>/<export_id>.json` for `format=json` or `.csv` for `format=csv`):

```json
{
  "exported_at": "2026-12-28T10:20:02Z",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "profile": { "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "attributes": { "country": "TR" } },
  "identifiers": [ { "type": "email", "value": "jane@example.com", "created_at": "2026-12-20T09:00:00Z" } ],
  "events": [],
  "consents": [
    { "consent_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d3", "channel": "email", "purpose": "marketing", "status": "granted", "source": "api", "occurred_at": "2026-12-28T09:30:00Z", "recorded_at": "2026-12-28T09:30:00Z" }
  ],
  "sends": [],
  "erasure_requests": [],
  "suppressions": [],
  "segment_memberships": [],
  "journey_runs": []
}
```

- Sections (exact keys per `01-api-contracts.md` §6.7): `exported_at`, `user_id`, `profile` (attributes + decrypted PII), `identifiers` (email/phone decrypted from the vault), `events` (within raw retention, newest first), `consents` (full history), `sends` (`send_ledger` rows for the user), `erasure_requests` (for this user), `suppressions` (reason only, no hashes), `segment_memberships`, `journey_runs`. Excludes secrets, master keys, other users' data, raw provider payloads. `format=csv` is long-form CSV with header `section,id,timestamp,payload_json`, CSV-formula-escaped per §6.8.

### 5.7 Retention purge job (`01-api-contracts.md` §11.4)

`POST /v1/privacy/retention/purge` (scope `privacy:erase`, 6 req/min per 01 §11.4/§14.3). Request (exact shape from `01-api-contracts.md` §11.4; only `dry_run` is accepted; unknown fields → `422 invalid_payload`):

```json
{"dry_run": true}
```

`dry_run` defaults to `true`; `false` executes. There is no `retention_days` or `targets` field; the retention window is deployment-level `OPENENGAGE_RAW_RETENTION_DAYS` (default **30**, allowed **7–90**; out of range is a startup config error, not a purge parameter).

Response `200 OK` (`RetentionPurgeResult`, `01-api-contracts.md` §11.4):

```json
{
  "dry_run": true,
  "at": "2026-12-28T03:15:00Z",
  "retention_days": {
    "events": 30,
    "ingest_dedupe": 1,
    "provider_events": 30,
    "journey_closed_runs": 90,
    "jobs_done": 7,
    "jobs_dead": 14,
    "send_ledger": 365,
    "audit_log": 365,
    "analytics_rollups": 180,
    "export_files": 7,
    "deletion_requests": 365
  },
  "candidates": {
    "events_partitions": ["events_p20261101"],
    "events_rows": 86400000,
    "ingest_dedupe_rows": 123456,
    "provider_events_rows": 4567,
    "journey_runs_rows": 8910,
    "jobs_done_rows": 1200,
    "jobs_dead_rows": 12,
    "analytics_rollups_rows": 34567,
    "export_files": 3
  },
  "executed": false
}
```

- `OPENENGAGE_RAW_RETENTION_DAYS` default **30**, allowed **7–90** (`02-schema-notes.md` §3.2).
- Scheduled worker job `retention.purge` runs daily at 03:15 UTC. Raw events are removed with `DROP TABLE events.events_pYYYYMMDD` (one partition per transaction; `02-schema-notes.md` §3.3); other classes are deleted in batches.
- Dry-run performs only `SELECT count(*)`/partition listing and drops nothing; audit `privacy.retention.purge.dry_run`. Execution audits `privacy.retention.purge.executed` with counts and duration.
- Full retention table: §10.1.

### 5.8 Legal notes (not legal advice; counsel review required)

| Regime | Provision | How this spec addresses it |
|---|---|---|
| GDPR | Art. 15 (right of access), https://eur-lex.europa.eu/eli/reg/2016/679/oj | DSAR access export returns profile, identifiers, events, consents, sends, erasure requests (§5.6) |
| GDPR | Art. 17 (right to erasure) | Deletion saga with canary reads + audit bundle; key destruction; destination delete; suppression (§5.2) |
| GDPR | Art. 5(1)(c) (data minimisation) and Art. 5(1)(e) (storage limitation) | PII stripped from events and held only in the vault; 30-day default raw-event retention (7–90 configurable), purge job with dry-run (§10.1) |
| GDPR | Art. 32 (security of processing) | Encryption of PII, API key hashing, audit log, access control, single-org authorization (§2–§4, §11) |
| KVKK | Art. 11 (data subject rights: learn, correct, request deletion/erasure, be notified of third-party transfers, object, claim damages), https://www.mevzuat.gov.tr/mevzuatmetin/1.5.6698.pdf | DSAR export, erasure saga, destination notification, suppression |
| KVKK | Art. 7 (deletion, destruction, anonymization) | Crypto-shredding + hard deletes + retention purge; erasure suppression retained as keyed hash only |

---

## 6. Input validation & injection defense

### 6.1 Validation model (`01-api-contracts.md` §1.9, §4.10, §15.4)

| Endpoint class | Unknown body fields | Validation outcome |
|---|---|---|
| Ingest (`/v1/{identify,track,page,screen,group,alias,batch}`) | `properties` permissive by default | Malformed envelope / missing identity → `400`/`422`; per-event strict-schema violation → `202` with per-record `errors[]` and quarantine in `events.event_quarantine`; never silent |
| Admin endpoints (`/v1/segments`, `/v1/journeys`, `/v1/templates`, `/v1/destinations`, `/v1/privacy/*`, etc.) | **rejected** `422 invalid_payload` (field-level `errors[]` entry naming the field) | Strict JSON Schema 2020-12 validation; wrong/missing `Content-Type` → `415 unsupported_media_type` |
| Query parameters | Unknown query params ignored | `422 invalid_payload` for bad `limit`, `422 invalid_cursor` for bad cursor |
| Console forms | n/a | `415` unless `application/x-www-form-urlencoded`; CSRF checked |

### 6.2 Size & structural limits (exact, from `01-api-contracts.md` §1.9)

| Limit | Value | Enforcement |
|---|---|---|
| Single ingest request body | **32,768 bytes** (32 KB) | limited body reader + `Content-Length` precheck → `413 payload_too_large` |
| Batch request body | **512,000 bytes** (500 KB) | same → `413 payload_too_large` |
| Single event serialized size | **32,768 bytes** | per-event check → per-record error `payload_too_large` (HTTP 202) for batch, `413` for single endpoints |
| Max events per `/v1/batch` | **2,500** | `422 invalid_payload` |
| `messageId` | ≤100 chars | `422 invalid_payload` |
| `userId` / `anonymousId` | ≤256 chars | `422 invalid_payload` |
| Event type | ≤100 chars, `^[a-z][a-z0-9_]*$` | `422 invalid_payload` |
| Property key | ≤256 chars | `422 invalid_payload` |
| Properties per event | ≤500 keys | `422 invalid_payload` |
| JSON nesting depth | **32** | `422 invalid_payload` (`errors[].code = "max_depth_exceeded"`) before decode |
| Admin request body | **1,048,576 bytes** (1 MiB); journey `POST`/`PUT` **262,144 bytes** | `413 payload_too_large` |
| Static segment CSV | **5,242,880 bytes** (5 MiB), ≤100,000 data rows | `413` / `422 invalid_payload` |
| Provider webhook body | **1,048,576 bytes** | `413 payload_too_large` |
| Unsubscribe POST | 4,096 bytes | `413 payload_too_large` |
| HTTP header size | 64 KB | server max-header-bytes setting |
| `limit` | default 50, max 200 | `422 invalid_payload` |

Segment-compatible limit sources: Segment HTTP API — 32 KB/request, 500 KB/batch, 32 KB/event, 2,500 events/batch, `messageId` <100 chars (https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/http-api, recorded in `03-stack-simplification.md` §7.2).

### 6.3 Error examples

**413** (`01-api-contracts.md` §2.2):

```http
HTTP/1.1 413 Payload Too Large
Content-Type: application/problem+json
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5

{
  "type": "https://docs.openengage.dev/problems/payload_too_large",
  "title": "Payload too large",
  "status": 413,
  "detail": "Request body is 600000 bytes; the maximum for this endpoint is 512000 bytes.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "payload_too_large",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {"field": "", "code": "payload_too_large", "message": "limit: 512000 bytes"}
  ]
}
```

**422** (`invalid_payload` / `invalid_rule`):

```json
{
  "type": "https://docs.openengage.dev/problems/invalid_payload",
  "title": "Invalid payload",
  "status": 422,
  "detail": "Request body failed validation.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "invalid_payload",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {"field": "name", "code": "required", "message": "name is required."},
    {"field": "rule.op", "code": "enum", "message": "op must be one of: and, or, not, eq, in, within."}
  ]
}
```

**202 with per-record `errors[]`** (`POST /v1/batch`, exact shape `01-api-contracts.md` §2.4):

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5

{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "received": 4,
  "accepted": 2,
  "duplicates": 1,
  "rejected": 1,
  "errors": [
    {"index": 2, "messageId": "m-002", "field": "properties.price", "code": "schema_violation", "message": "expected type number, got string"},
    {"index": 3, "messageId": "m-003", "field": "messageId", "code": "duplicate_event", "message": "event already accepted within the dedupe window"}
  ]
}
```

**400 malformed JSON** (`invalid_json`) and **415** (`unsupported_media_type`) follow `01-api-contracts.md` §2.2 exactly.

### 6.4 SQL injection defense

**JSON Schema validation**: deployment payloads are validated against **JSON Schema 2020-12** (https://json-schema.org/draft/2020-12/json-schema-core.html) — admin endpoints strictly, event `properties` permissively unless the deployment enables a strict schema in `events.event_schemas` (`mode = 'strict'`, `01-api-contracts.md` §4.10). Unknown admin fields are rejected (`422 invalid_payload`), never silently bound.


- **Parameterized SQL only**: every value is bound with PostgreSQL placeholders (`$1`, `$2`, …) through parameterized queries only. String concatenation of values into SQL is forbidden; CI runs a grep gate that rejects string-formatted SQL and any query execution outside the store layer.
- **Dynamic SQL exists only in the segment rule compiler**, which walks the closed rule IR (`01-api-contracts.md` §7.1) and emits fixed fragments from an enum with every user value bound:

```text
// Closed AST (language-neutral): only fixed SQL fragments are emitted;
// every user value becomes a bind parameter ($<n> derived from arg position,
// never from user input). Unknown operator -> validation error (422 invalid_rule).
AND attributes ->> $k = $v
AND attributes ->> $k = ANY($v::text[])
```

- Table and column names are never taken from request data; attributes are read via JSONB operators with bound keys (`attributes ->> $3`).
- JSONB values are marshalled by the JSON encoder, never spliced.
- CSV import uses a streaming CSV parser with per-record field counts checked; rows are inserted with bound parameters.
- DB roles: the app role is not the schema owner and has only `SELECT/INSERT/UPDATE/DELETE` on application tables plus `USAGE` on sequences; DDL runs only through `openengage migrate` under `openengage_migrate`. `app.audit_log` is `SELECT, INSERT` only for the app role.
- Single-org authorization (§3) is applied before every query; no tenant predicate exists.

### 6.5 JSON depth, size and type checks

- Body size is enforced first with a limited body reader; over-limit requests return `413` without buffering the full body.
- Before unmarshalling, a streaming JSON token scan counts nesting depth and rejects >32 (`422 invalid_payload`, `errors[].code="max_depth_exceeded"`), rejects trailing data after the JSON value, and rejects `null` bytes and non-UTF-8.
- Admin endpoints decode strictly (unknown fields rejected); ingest envelopes decode into explicit typed structs; `properties` decodes into a JSON object with per-key/per-value checks (§6.2).
- Numbers must be finite JSON numbers; strings are byte-length checked; timestamps must be RFC 3339 and are normalized to UTC; `timestamp` > `received_at + 300 s` → `422 invalid_timestamp`; `occurred_at` older than raw retention → `422 event_out_of_retention` (`01-api-contracts.md` §1.10).
- `Content-Type` check: `application/json` (optional charset) required for JSON endpoints; else `415 unsupported_media_type`.

### 6.6 Template sandboxing (minimal Liquid subset, `01-api-contracts.md` §9.2)

Sandbox constraints (exact supported tags/filters are in `01-api-contracts.md` §9.2: `{{ }}`, `{% if %}`/`elsif`/`else`, `{% for %}` with `forloop`, `{% assign %}`, `{% capture %}`, comparisons, `and`/`or`/`contains`, filters `default`, `upcase`, `downcase`, `capitalize`, `strip`, `escape`, `size`, `first`, `last`, `join`, `split`, `slice`, `replace`, `truncate`, `truncatewords`, `plus`, `minus`, `times`, `divided_by`, `date`, `json`):

| Control | Rule |
|---|---|
| No arbitrary code | No function calls, no includes/partials, no file access, no network, no reflection of environment or DB |
| Closed tag/filter set | Unknown tag or filter → `422 invalid_template`; render error at send time → ledger `failed`, `status_reason: "template_render_error"` (never fall back to raw or eval) |
| Context allowlist | Variables resolve only from `profile`, `event`, `journey`, `run`, `vars`, `data`, `now`, `unsubscribe_url` (`01-api-contracts.md` §9.2) |
| Template body size | ≤512,000 bytes → `422 invalid_template` |
| Loop iterations per render | ≤10,000 → render error |
| Render time | ≤500 ms → render error |
| Nesting depth | ≤10 → `422 invalid_template` |
| Output escaping | Per `01-api-contracts.md` §9.2: for `channel="email"` the HTML `body` is escaped by default for `{{ }}` and the `escape` filter is idempotent (`escape_once` semantics); for `channel="sms"` and for `subject`, output is plain text and is not escaped unless `escape` is used. Console output is always auto-escaped (§6.9). CR/LF stripped from subject and header values |
| Header injection | Subject/header values are stripped of `\r`/`\n` before provider call; invalid → `422 invalid_template` |

### 6.7 Path traversal protection

- `analytics.export_jobs.file_path` is generated server-side as `<export_id>.json` directly under `OPENENGAGE_EXPORT_DIR` (exports are JSON in v0.1 per `01-api-contracts.md` §6.7); segment CSV exports use `<export_id>.csv`. No filename, path, or extension is read from the request.
- `GET /v1/exports/{export_id}` looks up `analytics.export_jobs` by `export_id` alone and serves only the stored `file_path`. Expired exports → `410 export_expired`.
- Resolution is verified (language-neutral algorithm): `export_id` must match the UUID grammar and `ext` must be `.csv` or `.json` (server-chosen kind, never request input); join under the export root, normalize the path, and require the normalized path to remain strictly inside the root; otherwise reject as a path error with no file access.

- Responses set `Content-Type: application/json` (or `text/csv; charset=utf-8`), `Content-Disposition: attachment; filename="export-<export_id>.<ext>"`, `X-Content-Type-Options: nosniff`, `Cache-Control: no-store`. Directory listing is never served. The export directory must not be inside the console's static asset root.

### 6.8 CSV formula injection mitigation

All CSV writers (segment export, static-segment error report, import DLQ error report) MUST:

1. Quote every field per RFC 4180 (https://www.rfc-editor.org/rfc/rfc4180.html): wrap in `"` and double internal quotes.
2. If the field's first character is `=`, `+`, `-`, `@`, tab (`0x09`), CR (`0x0D`), LF (`0x0A`), or the full-width variants `＝`, `＋`, `－`, `＠` (OWASP CSV Injection, https://community.owasp.org/attacks/CSV_Injection), prefix the value with a single quote `'` before quoting.
3. End lines with CRLF and send `Content-Type: text/csv; charset=utf-8`.

```text
// CSV cell rule: if first char in {=, +, -, @, TAB, CR, LF, full-width variants},
// prefix with "'", then RFC 4180-quote (wrap in ", double internal quotes).
```

Example: `=HYPERLINK("http://evil","click")` → `"'=HYPERLINK(""http://evil"",""click"")"`.
(The CSV rule applies to segment exports, DSAR exports when `format=csv` is requested (`01-api-contracts.md` §6.7), and import/static-member error reports.)

### 6.9 Header injection and console XSS

- Subject/header values: strip `\r` and `\n`; reject invalid characters in destination headers and template subjects (`422 invalid_template`).
- Console: contextual auto-escaping template engine; no inline scripts; every console response carries:
  `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`
  plus `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `X-Frame-Options: DENY`.
- API JSON responses set `Content-Type: application/json` and never reflect raw input in `detail`.

### 6.10 Request timeouts and resource guards

| Layer | Setting | Value |
|---|---|---|
| HTTP server | header timeout | 5 s |
| HTTP server | read timeout | 15 s |
| HTTP server | write timeout | 30 s |
| HTTP server | idle timeout | 60 s |
| HTTP server | max header bytes | 65,536 |
| Handler context | ingest | 10 s |
| Handler context | admin read | 10 s |
| Handler context | admin write | 30 s |
| Handler context | multipart import upload `POST /v1/imports` | **3600 s** (`OPENENGAGE_IMPORT_UPLOAD_TIMEOUT_SECONDS`, default 3600 s), explicitly exempt from the 30 s admin-write timeout and from the 30 s HTTP server `WriteTimeout` (per-route write deadline extended for this route only). Body size limit per `03-migration-and-import.md` §7.5: per file 2,147,483,648 bytes (2 GiB), max 20 files, max total 10,737,418,240 bytes (10 GiB) per job; mapping part max 1,048,576 bytes (1 MiB). Streaming multipart parse; over-limit → `413 payload_too_large`. |
| Handler context | preview | 5 s |
| DB role `openengage_app` | `statement_timeout` / `lock_timeout` / `idle_in_transaction_session_timeout` | `30s` / `5s` / `60s` (per `02-schema-notes.md` §9.1) |
| Per-request `SET LOCAL` | ingest | `statement_timeout='5s'`, `lock_timeout='2s'`, `idle_in_transaction_session_timeout='30s'` |
| Per-request `SET LOCAL` | other API | same as ingest |
| Per-job `SET LOCAL` | erasure step / retention purge | `60s` / `10min` (`02-schema-notes.md` §9.2) |
| DB role `openengage_migrate` | same | `0` / `5s` / `600s` |
| DB pool | max open / max idle / max lifetime / max idle time | `20` / `10` / `30m` / `5m` (serve/api and worker each) |
| SES / Twilio client | dial / TLS / response header / total | 5 s / 5 s / 10 s / 30 s |
| Outbound webhook client | DNS / dial / TLS / response header / total / body read | 2 s / 5 s / 5 s / 10 s / 10 s / 64 KiB |
| DNS resolver | lookup timeout | 2 s |

All DB timeouts are set per role via `ALTER ROLE ... SET` (PostgreSQL defaults are `0` = disabled — Context7 `/websites/postgresql`, https://www.postgresql.org/docs/current/runtime-config-client.html) and overridden per request/job with `SET LOCAL` as in `02-schema-notes.md` §9.2.

---

## 7. SSRF protection for outbound webhooks

Applies to every server-side HTTP call to an operator-configured URL: `delivery.destinations.endpoint_url` (`type = 'webhook'`; API field `endpoint_url`, reported as `errors[0].field="url"`) and journey webhook nodes (same adapter/outbox). Validation runs at destination create/update/test **and at every delivery attempt** (`01-api-contracts.md` §10.1, §10.3).

### 7.1 Requirements summary

| Control | Requirement |
|---|---|
| Scheme | `https` only; `http` allowed only when `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=true` **and** the host is loopback (local dev/tests) — `01-api-contracts.md` §10.1.1 |
| Ports | `443` (https); `80`/`443` (http-dev) |
| Hostnames | reject `localhost`, `*.localhost`, `*.local`, `*.internal`, `metadata.google.internal`, `instance-data`, `metadata`, `kubernetes.default.svc` |
| IP deny list | RFC 1918, loopback, link-local (incl. `169.254.169.254`), multicast, unspecified, CGNAT, documentation, ULA `fc00::/7`, `::1`, IPv4-mapped IPv6, NAT64, 6to4, Teredo, plus `OPENENGAGE_WEBHOOK_DENY_CIDRS` |
| DNS | resolve A + AAAA; reject if **any** address is denied; connect to the vetted IP (pin) with TLS `ServerName` = original host; re-resolve on every attempt; no proxy env; no connection reuse |
| Redirects | followed for at most **3 hops**; **every hop is fully re-validated** (§7.2: scheme/host/port + DNS + deny list + pinning) before connecting; `https`→`http` downgrade rejected; 4th redirect = permanent failure. Matches `01-api-contracts.md` §10.4. |
| Timeouts | DNS 2 s, dial 5 s, TLS 5 s, response header 10 s, total 10 s |
| Response size | read at most 65,536 bytes, then close without draining further; the request body is generated server-side (never streamed from an operator-supplied source) |
| Concurrency | per-destination `max_concurrency` default 5 (1–50) (`01-api-contracts.md` §10.1.1) |
| Signature | HMAC-SHA-256 over `timestamp + "." + raw_body`; headers per §7.4 |
| Egress allowlist | optional `OPENENGAGE_WEBHOOK_EGRESS_ALLOWLIST` (CIDRs/FQDNs); deny list always wins |

### 7.2 URL validation algorithm (ordered; any failure → `422 destination_url_blocked` — the canonical 01 code — with `errors[0].field="url"`, `errors[0].code=<reason>` at write; permanent job failure at delivery)

1. Parse as an absolute URL; host non-empty; **reject** userinfo (`http://user@host`), fragments, opaque URLs, and control characters.
2. Scheme allowlist: `https`; `http` only if `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=true` **and** the resolved host is loopback. Reason: `scheme_not_allowed`.
3. Port allowlist: empty/443 for https; 80/443 for http-dev. Reason: `port_not_allowed`.
4. Normalize host: lowercase, strip exactly one trailing dot. Reject blocked names (§7.1). Reason: `hostname_blocked`.
5. If the host is an IP literal, validate it directly (after unmapping IPv4-mapped IPv6, step 6). Otherwise resolve A + AAAA (2 s timeout): require ≥1 address; **all** returned addresses must pass step 6; reject if any fails. Reasons: `dns_resolution_failed`, `private_address`, `link_local_address`, `loopback_address`, `denied_network`.
6. Per-address check:
   - Unmap IPv4-mapped IPv6 (`::ffff:0:0/96`) to IPv4; reject IPv6 addresses with a zone id.
   - Reject any address that is not global unicast public: loopback, private, link-local unicast/multicast, multicast, unspecified, or matching a deny CIDR below (this covers `0.0.0.0/8`, `100.64.0.0/10` CGNAT, `169.254.0.0/16`, `fe80::/10`, `fc00::/7`, `::1`, `224.0.0.0/4`, `240.0.0.0/4`, IPv4-mapped IPv6 after unmapping, NAT64, 6to4, Teredo).
   - Reject any address matching the built-in deny CIDRs:

   | CIDR | Purpose |
   |---|---|
   | `0.0.0.0/8`, `::/128` | "this network", unspecified |
   | `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` | RFC 1918 private |
   | `100.64.0.0/10` | CGNAT (RFC 6598) |
   | `127.0.0.0/8`, `::1/128` | loopback (allowed only when `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=true` and scheme is `http`) |
   | `169.254.0.0/16`, `fe80::/10` | link-local incl. cloud metadata `169.254.169.254` |
   | `192.0.0.0/24`, `192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24` | IETF protocol assignments / documentation |
   | `198.18.0.0/15` | benchmarking |
   | `224.0.0.0/4`, `ff00::/8` | multicast |
   | `240.0.0.0/4`, `255.255.255.255/32` | reserved / broadcast |
   | `fc00::/7` | unique local (ULA) |
   | `2001:db8::/32` | documentation |
   | `64:ff9b::/96`, `64:ff9b:1::/48` | NAT64 |
   | `2001::/32`, `2002::/16` | Teredo / 6to4 |
   | `OPENENGAGE_WEBHOOK_DENY_CIDRS` | operator extra denies |

   - If `OPENENGAGE_WEBHOOK_EGRESS_ALLOWLIST` is non-empty: the address (or exact hostname) must match; otherwise `egress_not_allowlisted`. The allowlist never overrides the deny list.
7. Return the vetted address list to the dialer for this attempt. Re-run steps 1–7 on **every delivery attempt and every redirect hop** before dialing (fresh DNS, fresh pin; no reuse across attempts).

**Blocked-URL response** (`01-api-contracts.md` §10.1.1/§2.3 canonical code `422 destination_url_blocked`, field `url`, `errors[0].code` = SSRF reason):

```json
{
  "type": "https://docs.openengage.dev/problems/destination_url_blocked",
  "title": "Destination URL blocked",
  "status": 422,
  "detail": "Destination URL is blocked by the outbound network policy (reason: private_address).",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "destination_url_blocked",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {"field": "url", "code": "private_address", "message": "Destination URL resolves to a non-public address."}
  ]
}
```

Resolved IP addresses are never echoed in the response; only the reason code is returned. At delivery time, re-validation failure marks the outbound delivery `dead` with `last_error = "destination_url_blocked:<reason>"` and increments metric `webhook_ssrf_blocked_total`; the destination is not auto-disabled (operator may `PATCH {"status":"disabled"}`).

### 7.3 Connection, DNS pinning, redirects

The outbound webhook client is built **per attempt** (language-neutral requirements):

- No proxy environment is honored (`HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` ignored); direct connection only.
- Keep-alives disabled: fresh DNS resolution + connect per attempt (no rebinding window, no reuse to stale addresses).
- DNS timeout 2 s, dial timeout 5 s, TLS handshake timeout 5 s (TLS ≥1.2, certificate verified against the **original hostname** as SNI/`ServerName`, skip-verify never enabled — even in dev), response-header timeout 10 s, total attempt timeout = destination `timeout_ms` (default 5,000 ms, 1,000–30,000 allowed; hard ceiling 30 s).
- The dialer connects to one **vetted IP from §7.2** (DNS pinning), so the answer validated is the one used for the connection (no TOCTOU between validation and connect). Re-resolve and re-validate on every attempt.
- **Redirects:** `301/302/303/307/308` are followed for at most **3 hops**. Each hop's `Location` is treated as a brand-new URL and must pass the full §7.2 algorithm (https-only, port, hostname, DNS, deny list, allowlist, pinning) before any connection; an `https`→`http` downgrade is rejected (`scheme_not_allowed`); a 4th redirect, a redirect loop, or a blocked hop is a permanent delivery failure (`destination_url_blocked:<reason>`, delivery `dead`). Non-redirect `3xx` without `Location` is a permanent failure.
- The response body is read through a 65,536-byte limit reader, then the connection is closed without draining the rest.

### 7.4 Request envelope, signing, and replay window

Outbound event envelope (exact 4 top-level fields; single-org, so no tenant field — cross-file fix for Reviewer 2 to drop the tenant field from 01 §10.2): `id` (`evt_` + 32 lowercase hex), `type`, `occurred_at`, `data`.

Example headers (`01-api-contracts.md` §10.3):

```http
POST /openengage HTTP/1.1
Host: hooks.example.com
Content-Type: application/json
User-Agent: OpenEngage-Webhooks/0.1
X-OpenEngage-Event-Id: evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5
X-OpenEngage-Event-Type: journey.completed
X-OpenEngage-Delivery-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cf
X-OpenEngage-Attempt: 1
X-OpenEngage-Timestamp: 1798452000
X-OpenEngage-Signature: v1=cdf5ea5638a5f1d239e9394a4ce4a708900cbad52e6eb2c8c1f2283055ddf788
```

- `signed_payload = X-OpenEngage-Timestamp + "." + raw_request_body` (exact UTF-8 bytes on the wire; no re-serialization).
- `X-OpenEngage-Signature = "v1=" + lower(hex(HMAC-SHA-256(key = UTF8(signing_secret), msg = UTF8(signed_payload))))` (RFC 2104, https://www.rfc-editor.org/rfc/rfc2104.html).
- The receiver MUST verify in constant time, reject if `abs(now_unix - timestamp) > 300` seconds, and deduplicate on `X-OpenEngage-Event-Id` / `X-OpenEngage-Delivery-Id` (replay window ±5 min).
- Reference verification (receiver example, Node.js; servers MUST verify in constant time):

```js
const crypto = require('node:crypto');
function verify(secret, timestamp, rawBody, sigHeader) {
  const expected = 'v1=' + crypto.createHmac('sha256', secret)
    .update(`${timestamp}.`).update(rawBody).digest('hex');
  const a = Buffer.from(expected, 'utf8'), b = Buffer.from(sigHeader, 'utf8');
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
```

- **Destination retry schedule** (`01-api-contracts.md` §10.4): retryable failure = network error, timeout, `408`, `425`, `429`, `5xx`; permanent failure = other `4xx` → immediate `dead`; `max_attempts = 8`; backoff after attempt n = `[5, 30, 120, 600, 3600, 21600, 86400]` s ±20% jitter; `Retry-After` on `429`/`503` overrides when larger, capped at 86,400 s; after attempt 8 → `dead` (DLQ, retained 14 days). Replay via `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` (`01-api-contracts.md` §10.1) resets to `pending` with attempts 0 and the same `event_id`.
- Destination signing secret: server-generated `whsec_` + base64url(32 random bytes) when omitted; or client-supplied 32–128 visible ASCII chars; only `signing_secret_prefix` (first 10 chars) is shown after creation. Full value returned once in the `201` / rotation `PATCH`.

### 7.5 SSRF test vectors

All URL-accepting inputs are tested: `POST/PATCH /v1/destinations` (`endpoint_url`), `POST /v1/destinations/{id}/test`, journey webhook node URL (`06-test-strategy.md` SEC-002). Blocked URLs must be rejected with `422 destination_url_blocked`, `errors[0].field == "url"`, `errors[0].code == <reason>` (e.g. `private_address`), and at delivery time no TCP connection may be attempted to a private target (test listener accept count == 0).

| # | URL / input | Expected |
|---|---|---|
| 1 | `https://169.254.169.254/latest/meta-data/` | blocked: `link_local_address` |
| 2 | `https://169.254.169.254.nip.io/` | blocked after DNS resolution (`link_local_address`) |
| 3 | `https://10.0.0.1/hook` | blocked: `private_address` |
| 4 | `https://172.16.0.1/hook` | blocked: `private_address` |
| 5 | `https://192.168.1.1/hook` | blocked: `private_address` |
| 6 | `https://100.64.0.1/hook` | blocked: `private_address` |
| 7 | `https://[::1]/hook` | blocked: `loopback_address` |
| 8 | `https://[fc00::1]/hook` | blocked: `private_address` |
| 9 | `https://[fe80::1]/hook` | blocked: `link_local_address` |
| 10 | `https://127.0.0.1:5432/` | blocked: `loopback_address` / `port_not_allowed` |
| 11 | `https://localhost/hook`, `https://LOCALHOST./hook` | blocked: `hostname_blocked` |
| 12 | `https://0.0.0.0/hook` | blocked: `denied_network` |
| 13 | `https://[::ffff:127.0.0.1]/hook`, `https://[::ffff:169.254.169.254]/hook` | blocked after IPv4-mapped unwrap |
| 14 | `https://[64:ff9b::a9fe:a9fe]/hook` | blocked: `denied_network` (NAT64) |
| 15 | `https://[2002:a9fe:a9fe::]/hook` | blocked: `denied_network` (6to4) |
| 16 | `file:///etc/passwd`, `gopher://127.0.0.1:25/_x`, `ftp://example.com/`, `javascript:alert(1)` | blocked: `scheme_not_allowed` |
| 17 | `https://user:pass@example.com/hook` | blocked: `userinfo_not_allowed` |
| 18 | `https://example.com:8080/hook` | blocked: `port_not_allowed` |
| 19 | `https://2130706433/hook` (decimal IP) | blocked (resolves to `127.0.0.1` or fails DNS) |
| 20 | `https://0x7f000001/hook` (hex IP) | blocked |
| 21 | `https://0177.0.0.1/hook` (octal IP) | blocked |
| 22 | DNS returns `A 93.184.216.34` **and** `AAAA ::1` | blocked: `loopback_address` (all answers validated) |
| 23 | DNS rebinding: public at create, private at delivery | delivery re-resolves → blocked (`destination_url_blocked:<reason>`); job dead; zero connections to private target |
| 24 | `https://example.com/hook` returns `302 Location: http://169.254.169.254/` | redirect hop re-validated → blocked (`scheme_not_allowed`/`link_local_address`); permanent failure; metadata never contacted. Also: 4 chained public redirects → permanent failure after hop 3; 2 chained public redirects → allowed, each hop pinned |
| 25 | `https://example.com/hook` with `OPENENGAGE_WEBHOOK_EGRESS_ALLOWLIST=8.8.8.0/24` | blocked: `egress_not_allowlisted` |
| 26 | `http://example.com/hook` with `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=false` | blocked: `scheme_not_allowed` |
| 27 | `http://127.0.0.1:8080/hook` with `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=true` | allowed (dev/test only) |
| 28 | `https://webhook.example.com/hook` (test resolver returns a public IP) | allowed; signed delivery |

---

## 8. Rate limiting & quotas

### 8.1 Mechanism and registry

Rate limits, quotas and caps are enforced with PostgreSQL time-bucketed counter rows (`1s`, `1m`, `1h`) in `app.usage_counters`, hot keys sharded across **10–100** rows, using atomic `INSERT … ON CONFLICT DO UPDATE` (`00-SPEC-INDEX.md` §1; `FINAL-ACTION-PLAN.md` §3.3; `01-api-contracts.md` §14.1). There is no Redis/Valkey in v0.1. Limits are evaluated **before** the handler runs; an exceeded limit returns `429` and the work is not performed. A request is never silently dropped.

`GET /v1/limits` (requires scope `read`, rate 600/min) mirrors `01-api-contracts.md` §12.5 and §14.4 and the checked-in registry (`crates/contracts/limits.json`); CI compares the registry to the runtime constants (INT-114). Abridged example (full shape is `01-api-contracts.md` §3.12/§12.5):

```json
{
  "registry_version": "2026-12-28",
  "ingest": {
    "max_request_bytes": 32768,
    "max_batch_request_bytes": 512000,
    "max_event_bytes": 32768,
    "max_batch_events": 2500,
    "max_message_id_length": 100,
    "max_identity_length": 256,
    "max_event_type_length": 100,
    "dedupe_window_seconds": 86400,
    "events_per_second": 5000,
    "events_per_minute": 300000,
    "events_per_hour": 3600000,
    "single_requests_per_minute": 1200,
    "batch_requests_per_minute": 120
  },
  "api": { "requests_per_minute": 600 },
  "admin": { "max_json_body_bytes": 1048576, "max_journey_body_bytes": 262144, "static_members_csv_bytes": 5242880, "static_members_max_rows": 100000, "page_default": 50, "page_max": 200 },
  "retention": { "raw_events_days": 30, "raw_events_min_days": 7, "raw_events_max_days": 90, "provider_events_days": 30, "closed_runs_days": 90, "dlq_days": 14, "export_files_days": 7 },
  "webhooks": { "max_destinations": 50, "timeout_ms": 5000, "timeout_max_ms": 30000, "max_attempts": 8, "default_max_concurrency": 5, "retry_backoff_seconds": [5, 30, 120, 600, 3600, 21600, 86400] },
  "rules": { "max_depth": 8, "max_nodes": 100, "max_children_per_group": 20, "max_event_predicates": 20, "max_attribute_predicates": 50, "max_in_values": 100, "max_window_days": 90 },
  "journeys": { "min_ab_variants": 2, "max_ab_variants": 4, "max_nodes": 50, "max_edges": 100 },
  "entities": { "max_segments": 1000, "max_journeys": 500, "max_templates": 1000, "max_destinations": 50 },
  "quotas": { "monthly_events": 3000000000 }
}
```

### 8.2 Per-endpoint limits (defaults; exact table from `01-api-contracts.md` §14.3)

Global per-key cap: `api.requests_per_minute = 600` on all authenticated endpoints; per-endpoint limits apply in addition and the tightest bucket wins.

| Scope (rate bucket) | Endpoints | Limit (per key/scope bucket, single-org) |
|---|---|---|
| `ingest.single` | `POST /v1/identify`, `/track`, `/page`, `/screen`, `/group`, `/alias` | 1,200 requests/min **and** event quota 5,000/s, 300,000/min, 3,600,000/h |
| `ingest.batch` | `POST /v1/batch` | 120 requests/min **and** event quota (per event) |
| `profiles.read` | `GET /v1/profiles/{user_id}`, `GET .../events` | 600 requests/min |
| `profiles.write` | `POST /v1/profiles/merge`, `/merges/{merge_id}/unmerge`, `/profiles/{user_id}/suppress`, `/profiles/{user_id}/consents`, `/profiles/{user_id}/export` | 120 requests/min |
| `profiles.delete` | `DELETE /v1/profiles/{user_id}` | 60 requests/min |
| `consents.read` | `GET /v1/profiles/{user_id}/consents` | 600 requests/min |
| `segments.read` | `GET /v1/segments`, `/{segment_id}`, `/{segment_id}/members` | 600 requests/min |
| `segments.write` | `POST/PATCH/DELETE /v1/segments…` | 60 requests/min |
| `segments.preview` | `POST /v1/segments/{segment_id}/preview` | 60 requests/min |
| `segments.members.upload` | `POST /v1/segments/{segment_id}/members` | 20 requests/min |
| `segments.snapshot` | `POST /v1/segments/{segment_id}/snapshot` | 20 requests/min |
| `segments.reconcile` | `POST /v1/segments/{segment_id}/reconcile` | 20 requests/min |
| `segments.export` | `POST /v1/segments/{segment_id}/export`, `GET .../export/{export_id}` | 20 requests/min |
| `journeys.read` | `GET /v1/journeys`, `/{journey_id}`, `/{journey_id}/runs`, `GET /v1/journey-runs/{run_id}` | 600 requests/min |
| `journeys.write` | `POST/PUT /v1/journeys`, `POST .../activate`, `POST .../pause` | 60 requests/min |
| `journeys.validate` | `POST /v1/journeys/{journey_id}/validate` | 120 requests/min |
| `journeys.trigger` | `POST /v1/journeys/{journey_id}/trigger` | 600 requests/min |
| `journey_runs.cancel` | `POST /v1/journey-runs/{run_id}/cancel` | 120 requests/min |
| `templates.read` | `GET /v1/templates`, `/{template_id}` | 600 requests/min |
| `templates.write` | `POST /v1/templates` | 60 requests/min |
| `templates.preview` | `POST /v1/templates/{template_id}/preview` | 120 requests/min |
| `messages.send` | `POST /v1/messages/send` | 300 requests/min |
| `messages.read` | `GET /v1/messages` | 600 requests/min |
| `destinations.read` | `GET /v1/destinations`, `/{destination_id}`, `/{destination_id}/deliveries` | 600 requests/min |
| `destinations.write` | `POST/PATCH/DELETE /v1/destinations…` | 60 requests/min |
| `destinations.test` | `POST /v1/destinations/{destination_id}/test` | 20 requests/min |
| `destinations.replay` | `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` | 20 requests/min |
| `privacy.erasure.create` | `POST /v1/privacy/erasure`, `DELETE /v1/profiles/{user_id}` | 60 requests/min |
| `privacy.read` | `GET /v1/privacy/erasure`, `GET .../erasure/{request_id}` | 600 requests/min |
| `privacy.retention.purge` | `POST /v1/privacy/retention/purge` | 6 requests/min |
| `exports.download` | `GET /v1/exports/{export_id}` | 120 requests/min |
| `admin.read` | `GET /v1/limits`, `/v1/usage`, `/v1/audit-log`, `/openapi.json`, `/metrics` | 600 requests/min |
| `health.read` | `GET /healthz`, `GET /readyz` | 6,000 requests/min |
| `webhooks.provider` | `POST /webhooks/providers/ses`, `/twilio` | 6,000 requests/min per provider account |
| `unsubscribe` | `GET/POST /unsubscribe/{token}` | 300 requests/min (single-org bucket) |

### 8.3 Content, headers, 429 semantics

Every rate-limited response carries `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` (Unix epoch seconds) for the tightest applicable bucket; `Retry-After` (integer seconds ≥1) is sent only on `429`. On `429` the body is Problem Details with `code: "rate_limited"` for request-rate buckets or `code: "quota_exceeded"` for event quotas (`01-api-contracts.md` §1.7, §14.2):

```http
HTTP/1.1 429 Too Many Requests
Content-Type: application/problem+json
Retry-After: 7
X-RateLimit-Limit: 600
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 1798452007
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5

{
  "type": "https://docs.openengage.dev/problems/rate_limited",
  "title": "Rate limited",
  "status": 429,
  "detail": "Request rate limit exceeded for scope 'api.requests' (600 per minute). Retry in 7 seconds.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "rate_limited",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

- Batch requests that exceed event quota are rejected whole (no partial batch insert) (`01-api-contracts.md` §14.2).
- Counters are per key/scope bucket (single-org deployment buckets plus per-key buckets); every authenticated request counts against its buckets. A request is never silently dropped.

### 8.4 Algorithm — sharded time-bucketed counters (`02-schema-notes.md` §8)

Table (`02-database-schema.sql`):

```sql
CREATE TABLE app.usage_counters (
    counter_key  text        NOT NULL CHECK (char_length(counter_key) BETWEEN 1 AND 200),
    bucket_kind  text        NOT NULL CHECK (bucket_kind IN ('1s', '1m', '1h')),
    bucket_start timestamptz NOT NULL,
    shard        smallint    NOT NULL CHECK (shard BETWEEN 0 AND 99),
    user_id      text,
    value        bigint      NOT NULL DEFAULT 0 CHECK (value >= 0),
    expires_at   timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (counter_key, bucket_kind, bucket_start, shard)
);
```

- **Bucket start** computed in SQL from `clock_timestamp()` with the session timezone `UTC` (`02-schema-notes.md` §8):
  `date_trunc('second', clock_timestamp())` / `date_trunc('minute', clock_timestamp())` / `date_trunc('hour', clock_timestamp())`.
- **Shards**: 10–100 rows per hot key (default 10 via `app.settings` key `delivery.counter_shards`; 50 for ingest event buckets). Shard chosen at random per increment: `(floor(random() * $shards))::smallint`.
- **Atomic upsert** (exact from `02-schema-notes.md` §8):

```sql
INSERT INTO app.usage_counters
    (counter_key, bucket_kind, bucket_start, shard, user_id,
     value, expires_at, updated_at)
VALUES
    ($1, $2, $3, (floor(random() * $4::int))::smallint, $5,
     1,
     $3 + CASE $2 WHEN '1s' THEN interval '1 second'
                   WHEN '1m' THEN interval '1 minute'
                   ELSE interval '1 hour' END + interval '10 minutes',
     clock_timestamp())
ON CONFLICT (counter_key, bucket_kind, bucket_start, shard)
DO UPDATE
SET value      = app.usage_counters.value + EXCLUDED.value,
    updated_at = clock_timestamp()
RETURNING value;
```

- **v0.1 counter keys** (`02-schema-notes.md` §8): `ingest.events.1s`, `ingest.requests.1m`, `send.user.<user_id>.global.1h`, `send.user.<user_id>.email.1h`, `send.user.<user_id>.sms.1h`. Additional per-endpoint buckets use `rl.<scope>.<bucket>` keys with the same schema. `user_id` is populated for per-user keys so erasure can delete them; NULL for global (non-user) keys.
- **Bucket totals** for `/v1/usage` and cap checks:

```sql
SELECT COALESCE(SUM(value), 0) AS used
FROM app.usage_counters
WHERE counter_key = $1 AND bucket_kind = $2 AND bucket_start = $3;
```

- **Refund** when a later gate stage rejects after reservation:

```sql
UPDATE app.usage_counters
SET value = GREATEST(value - 1, 0), updated_at = clock_timestamp()
WHERE counter_key = $1 AND bucket_kind = $2 AND bucket_start = $3
  AND shard = $4;
```

- **Admission**: sum across shards for the bucket; reject when `used >= limit`. Increment happens before the handler runs; the increment is committed independently (rate limits may overcount a rejected request by 1, never undercount).
- **Cleanup**: maintenance job executes `DELETE FROM app.usage_counters WHERE expires_at < clock_timestamp();` (`expires_at = bucket_start + bucket_kind + 10 min`, `02-schema-notes.md` §8).
- **Fail-closed**: if the counter upsert fails (DB unavailable/timeout) the API returns `503 service_unavailable` with `Retry-After: 5` — never accepts silently without counting.
- **Burst**: the 1s bucket is the burst gate; the 1m/1h buckets smooth sustained rates; the `ingest.*` defaults match the 1K eps sustained / 5K eps 60 s envelope (`00-SPEC-INDEX.md` §7). Fixed windows can admit one extra bucket across a boundary; the 1m and 1h buckets bound it (≤30,000 requests/min, ≤300,000 events/min, ≤3,600,000 events/h, 3,000,000,000 events/month).

### 8.5 Per-key fairness (single-org)

- Limit buckets are keyed by API key / scope bucket (single-org deployment buckets in `app.usage_counters`, §8.4; no tenant column). One noisy key exhausts its own buckets and gets `429`; global ingest buckets still bound the shared envelope. There are no per-IP limits on ingest (NAT fairness; `02-PROBLEMS-AND-SOLUTIONS.md` P10) — per-IP throttles apply only to auth failures, login and provider-webhook abuse (§8.6).
- `delivery.jobs` claiming is capped per worker cycle (`OPENENGAGE_WORKER_MAX_INFLIGHT`, default 20) in `due_at, job_id` order (§9.2), so a 1M-job blast cannot starve every other job kind; per-kind/destination isolation (below) bounds the blast radius.
- Per-destination `max_concurrency` isolates a slow webhook consumer (§7); provider concurrency caps (SES/Twilio default 5 in-flight each) prevent one channel from saturating another.
- Send frequency caps use per-user keys (`send.user.<user_id>.<scope>.1h`) inside the send-claim transaction (`02-schema-notes.md` §8), so they are exact per user.

### 8.6 Auth-failure, admin and provider-webhook protection

- **Auth failures**: 20 failed API-key authentications per 5 minutes per `key_prefix` and 100 per 5 minutes per client IP → `429 rate_limited`, `Retry-After: 300`. Console login: 10 failures/5 min per `(email)`, 100/5 min per IP → `429`.
- **Admin/audit/privacy**: per `01-api-contracts.md` §14.3 — global per-key cap `api.requests_per_minute = 600`; admin reads/audit/usage/limits/metrics 600/min; segment/journey/destination writes 60/min; privacy erasure create 60/min; retention purge 6/min; export downloads 120/min. `GET /v1/audit-log` caps `limit` at 200 and uses cursor pagination.
- **Provider webhooks** (`POST /webhooks/providers/ses`, `/twilio`) — abuse protection:
  1. Enforce body cap (1,048,576 bytes) → `413 payload_too_large`; wrong Content-Type → `415 unsupported_media_type` (SES: `text/plain` or `application/json`; Twilio: `application/x-www-form-urlencoded`).
  2. **Verify signature first**, before parsing the provider payload or touching the DB:
     - SES/SNS: validate `SigningCertURL` (`https`, host `^sns\.[a-z0-9-]+\.amazonaws\.com$`, path ends `.pem`, 5 s timeout, 64 KiB cap, 24 h cache), build the string-to-sign, verify `Signature` with SHA1withRSA (`SignatureVersion "1"`) or SHA256withRSA (`"2"`), require `TopicArn == OPENENGAGE_SES_SNS_TOPIC_ARN` (`01-api-contracts.md` §13.1).
     - Twilio: sort all POST form params, `stringToSign = url + concat(name+value)`, `base64(HMAC-SHA1(TWILIO_AUTH_TOKEN, stringToSign))`, constant-time compare with `X-Twilio-Signature` (`01-api-contracts.md` §13.2).
     - Missing/invalid signature → `401 invalid_signature`, nothing persisted. Increment per-IP invalid-signature counter; over 100/min → `429`.
     - Verification infrastructure failure (certificate fetch timeout) → `503 service_unavailable` (provider retries).
  3. Parse provider event(s); correctly signed but malformed → `400 invalid_provider_payload`, nothing persisted.
  4. One DB transaction: `INSERT INTO delivery.provider_events … ON CONFLICT (provider, provider_event_id) DO NOTHING`, then (if inserted) apply ledger/suppression/profile/cap/journey updates.
  5. Return `200 {"received":true}` only after the transaction commits. Duplicate signed deliveries also return `200 {"received":true}` with no state change. DB failure → `503 service_unavailable` (provider retries; `01-api-contracts.md` §13).
- Provider rate limit itself is 6,000 requests/min per provider account (`01-api-contracts.md` §13).
- No state change happens before signature verification; invalid-signature responses are cheap and never load stored objects.

---

## 9. Reliability

### 9.1 `delivery.jobs` schema and lifecycle

Authoritative DDL: `02-database-schema.sql` (`delivery.jobs`).

```sql
CREATE TABLE delivery.jobs (
  job_id       uuid        PRIMARY KEY DEFAULT uuidv7(),
  kind         text        NOT NULL CHECK (kind IN (
                               'delivery.send','delivery.webhook','journey.advance','segment.reconcile',
                               'segment.snapshot','partition.maintenance','retention.purge','erasure.step',
                               'export.csv','import.batch','maintenance.cleanup')),
  queue        text        NOT NULL DEFAULT 'default',
  status       text        NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending','processing','completed','failed','dead')),
  priority     smallint    NOT NULL DEFAULT 0,
  payload      jsonb       NOT NULL DEFAULT '{}'::jsonb,
  dedupe_key   text,
  attempt      integer     NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  max_attempts integer     NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 50),
  due_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_id     uuid,
  lease_until  timestamptz,
  locked_by    text,
  last_error   text,
  result       jsonb,
  created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz,
  dead_lettered_at timestamptz,
  CHECK ((status = 'processing' AND lease_id IS NOT NULL AND lease_until IS NOT NULL)
      OR (status <> 'processing' AND lease_id IS NULL AND lease_until IS NULL)),
  CHECK (attempt <= max_attempts)
);
CREATE UNIQUE INDEX jobs_dedupe_uidx ON delivery.jobs (kind, dedupe_key)
  WHERE dedupe_key IS NOT NULL;
CREATE INDEX jobs_claim_idx ON delivery.jobs (due_at, job_id) WHERE status IN ('pending','failed');
CREATE INDEX jobs_processing_lease_idx ON delivery.jobs (lease_until) WHERE status = 'processing';
CREATE INDEX jobs_cleanup_idx ON delivery.jobs (status, updated_at) WHERE status IN ('completed','dead');
```

Lifecycle: `pending` → `processing` (lease) → `completed` | `failed` (retry after backoff) | `dead` (DLQ). Completed jobs are deleted after 7 days; `dead` after 14 days (`02-schema-notes.md` §7.2). The `CHECK (attempt <= max_attempts)` and lease invariants are enforced by the database.

| Kind | Enqueued by | `dedupe_key` | `max_attempts` | Handler |
|---|---|---|---|---|
| `delivery.send` | Journey transition / `POST /v1/messages/send` | `send:<message_id>` | 8 | `SendPolicyGate` → provider call outside tx → ledger result |
| `delivery.webhook` | Outbox / destination event fan-out | `webhook:<destination_id>:<event_id>` | 8 (per destination) | SSRF-validated signed delivery (§7) |
| `journey.advance` | Event matcher / timer scan | `journey:<run_id>:<node_id>` | 5 | Journey state machine transition |
| `segment.reconcile` | Scheduler / `POST .../reconcile` | `reconcile:<segment_id>:<rule_version>:<yyyy-mm-dd>` | 5 | Dirty-user evaluation |
| `segment.snapshot` | `POST .../snapshot` | `snapshot:<segment_id>:<snapshot_id>` | 3 | Snapshot to static members |
| `partition.maintenance` | Scheduler | `partitions:<yyyy-mm-dd>` | 3 | Create future partition; drop expired |
| `retention.purge` | Scheduler 03:15 UTC / API | `retention:<yyyy-mm-dd>` | 3 | Partition drop + deletes (§10) |
| `erasure.step` | Erasure saga | `erasure:<request_id>:<step_name>` | 10 | One step per job (§5.2) |
| `export.csv` | Segment/DSAR export | `export:<export_id>` | 3 | Local JSON/CSV export via safe path (§6.7) |
| `import.batch` | Import API | `import:<import_id>:<batch_no>` | 5 | CSV/NDJSON import (`03-migration-and-import.md`) |
| `maintenance.cleanup` | Scheduler | `cleanup:<yyyy-mm-dd>` | 3 | Retention of audit/counters/exports/keys |

### 9.2 Claim, lease fencing, completion, failure, sweep

**Claim**: claim transactions are short and run at `READ COMMITTED`; jobs are claimed in `due_at, job_id` order up to `OPENENGAGE_WORKER_MAX_INFLIGHT` (default 20) per cycle. There is no per-tenant fairness grouping (single-org).

```sql
WITH claimed AS (
    SELECT job_id
    FROM delivery.jobs
    WHERE status IN ('pending','failed')
      AND due_at <= clock_timestamp()
      AND attempt < max_attempts
    ORDER BY due_at, job_id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE delivery.jobs AS j
SET status      = 'processing',
    lease_id    = $2::uuid,      -- new UUID v7 per claim
    lease_until = clock_timestamp() + $3::interval,  -- e.g. interval '30 seconds' (default 120s)
    attempt     = j.attempt + 1,
    locked_by   = $4,
    updated_at  = clock_timestamp()
FROM claimed AS c
WHERE j.job_id = c.job_id
RETURNING j.*;
```

`FOR UPDATE SKIP LOCKED` is the documented PostgreSQL queue pattern (`sql-select.html`); it provides an inconsistent view and must not be used for general queries.


`FOR UPDATE SKIP LOCKED` is the documented PostgreSQL queue pattern (`sql-select.html`); it provides an inconsistent view and must not be used for general queries.

**Complete (fenced)**:

```sql
UPDATE delivery.jobs
SET status       = 'completed',
    completed_at = clock_timestamp(),
    lease_id     = NULL,
    lease_until  = NULL,
    result       = $3::jsonb,
    updated_at   = clock_timestamp()
WHERE job_id = $1
  AND lease_id = $2
  AND status = 'processing';
-- 0 rows => stale lease: discard the result and never mutate domain state afterwards.
```

**Fail / retry with backoff, or dead-letter**:

```sql
UPDATE delivery.jobs
SET status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END,
    due_at = CASE WHEN attempt >= max_attempts THEN due_at
                   ELSE clock_timestamp()
                        + LEAST(interval '1 hour', make_interval(secs => power(4, attempt)))
                          * (0.9 + random() * 0.2) END,
    dead_lettered_at = CASE WHEN attempt >= max_attempts THEN clock_timestamp() ELSE NULL END,
    last_error   = $3,
    lease_id     = NULL,
    lease_until  = NULL,
    updated_at   = clock_timestamp()
WHERE job_id = $1
  AND lease_id = $2
  AND status = 'processing';
```

Backoff is `LEAST(1 hour, 4^attempt seconds)` with ±10% jitter (`02-schema-notes.md` §7.1). The `delivery.webhook` path additionally honors the `01-api-contracts.md` §10.4 destination schedule `[5, 30, 120, 600, 3600, 21600, 86400]` s ±20% jitter and `Retry-After` on 429/503 (cap 86,400 s).

**Expired-lease sweeper** (runs every 10 s per worker process):

```sql
UPDATE delivery.jobs
SET status = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'failed' END,
    due_at = clock_timestamp(),
    dead_lettered_at = CASE WHEN attempt >= max_attempts THEN clock_timestamp() ELSE NULL END,
    lease_id = NULL,
    lease_until = NULL,
    last_error = COALESCE(last_error, 'lease_expired'),
    updated_at = clock_timestamp()
WHERE status = 'processing'
  AND lease_until < clock_timestamp();
```

Metric `jobs_lease_expired_total`; expired leases are reclaimed because the claim already incremented `attempt`.

### 9.3 DLQ: inspection, replay, runbook hooks

- Jobs reach `dead` when `attempt >= max_attempts` (fail or sweeper) or immediately on a poison payload.
- Inspection:

```bash
openengage jobs list --status dead --limit 50
docker compose exec -T postgres psql -U openengage -d openengage -c "
  SELECT job_id, kind, attempt, max_attempts, last_error,
         created_at, dead_lettered_at
  FROM delivery.jobs WHERE status = 'dead' ORDER BY dead_lettered_at DESC LIMIT 50;"
```

- Replay (operator action; audited `job.replayed`):

```bash
openengage jobs replay --id <job_id>
openengage jobs replay --kind delivery.webhook --since 2026-12-28T00:00:00Z --limit 1000
```

```sql
UPDATE delivery.jobs
SET status = 'pending', attempt = 0, due_at = clock_timestamp(),
    lease_id = NULL, lease_until = NULL, completed_at = NULL, dead_lettered_at = NULL,
    last_error = NULL, updated_at = clock_timestamp()
WHERE job_id = $1 AND status = 'dead'
RETURNING job_id, kind;
```

Replay is safe because handlers are idempotent (§9.4, §9.7). Destination deliveries can also be replayed via `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` (`01-api-contracts.md` §10). Full procedure: RB-01 (§12.2).

### 9.4 Idempotency

**(a) Ingest dedupe** (default 24 h; `OPENENGAGE_INGEST_DEDUPE_TTL`, allowed 1h–168h — `01-api-contracts.md` §1.6):

```sql
INSERT INTO events.ingest_dedupe (event_id, expires_at)
VALUES ($1, clock_timestamp() + interval '24 hours')
ON CONFLICT (event_id) DO NOTHING;
```

- 0 rows affected → duplicate: no event, no dirty-user row, no signal.
- Single endpoints (`/identify`, `/track`, `/page`, `/screen`, `/group`, `/alias`) return `409 duplicate_event`; `/v1/batch` returns `202` with the record counted in `duplicates` and an `errors[]` entry with `code: "duplicate_event"` (`01-api-contracts.md` §1.6).
- `events.events` PK `(occurred_at, event_id)` is a second guard inside a partition. `events.ingest_dedupe` rows are deleted when `expires_at < clock_timestamp()`.

**(b) Send ledger** (`01-api-contracts.md` §9.1; schema `02-database-schema.sql`):

| Send origin | `message_id` | `idempotency_key` |
|---|---|---|
| Journey node | `hex(SHA-256(UTF8(run_id + ":" + node_id + ":" + decimal(journey_version))))` — 64 lowercase hex | `journey:<run_id>:<node_id>:<journey_version>` |
| API send (`POST /v1/messages/send`) | `hex(SHA-256(UTF8("api:" + K)))` where `K` = `Idempotency-Key` header value, or `"auto_" + uuidv7` if absent | `"api:" + K` |

- `delivery.send_ledger.message_id` is PRIMARY KEY and `idempotency_key` is UNIQUE. The row is claimed in the same transaction as the journey transition or API send request; the provider call happens outside the transaction.
- Status vocabulary (`02-database-schema.sql`): `queued`, `sending`, `accepted`, `delivered`, `opened`, `clicked`, `bounced`, `failed`, `suppressed`, `reconciled`. (`02-schema-notes.md` §12 item 3 notes `queued` is the pre-claim row and `sending` the claimed/in-flight state; `03-stack-simplification.md` §3.6 calls the initial state `claimed`.)
- Claim (guarded by lease): `UPDATE delivery.send_ledger SET status='sending', lease_id=$2, lease_until=clock_timestamp()+$3::interval, updated_at=clock_timestamp() WHERE message_id=$1 AND status='queued' RETURNING …`; completion/result updates are fenced by `WHERE message_id=$1 AND lease_id=$2 AND status='sending'` (`02-schema-notes.md` §7.5).
- **Ambiguous `sending`**: if a provider call times out after the request may have been sent, the row stays `sending`; a reconciler looks up provider webhook events by `provider_message_id`; if none after 24 h it sets `status='reconciled'`, `status_reason='unknown_provider_outcome'`. It is **never** re-sent blindly (SES API v2 `SendEmail` carries no client idempotency token — https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html).
- `SendPolicyGate` order (inside the send-claim transaction, before the provider call): suppression → consent → global cross-journey cap → per-channel cap → quiet hours (hold/reschedule + jitter + re-check) → provider 429/`Retry-After` handling. `ActivationPolicyGate` for webhook destinations checks only (`01-api-contracts.md` §10.4): (1) erased user → delivery cancelled `user_erased`; (2) latest consent `(channel="webhook", purpose="analytics")` is `denied` or `revoked` → cancelled `consent_required`; (3) active suppression on channel `webhook` with reason `erasure` (or any suppression with `expires_at IS NULL`) → cancelled `suppressed`. Frequency caps and quiet hours never apply to webhooks (HC-4).

**(c) `Idempotency-Key` on admin endpoints**: supported on every `POST`, `PUT`, `PATCH`, `DELETE` under `/v1/*` except ingest, scoped `(Idempotency-Key)` (single-org; PK `(key)` in the merged DDL, Reviewer 2) and bound to `method + path + SHA-256(raw body)` (`01-api-contracts.md` §1.6): replay returns the original status/body byte-for-byte with `Idempotent-Replayed: true`, conflict → `409 idempotency_key_conflict`, in-flight → `409 idempotency_in_progress`. Storage table `app.idempotency_keys` exists in `02-database-schema.sql` with single-org PK `(key)` and `idempotency_keys_expiry_idx`.

### 9.5 Provider circuit breaker

Per provider (`ses`, `twilio`), per process (single process by default; each replica has its own breaker):

| Parameter | Value |
|---|---|
| Counted failures | Retryable failures only: HTTP 429, HTTP 5xx, timeouts, connection errors |
| Trip condition | ≥50% retryable failures over the last **20 calls within 60 s** `[ESTIMATE]` (starting values; tune from `provider_requests_total` before tightening) |
| Open duration | 60 s, doubling on each consecutive reopen (60 s → 2 min → 4 min → 5 min max) `[ESTIMATE]` |
| Half-open | after open duration, exactly **1 probe per 10 s** `[ESTIMATE]`; first success → closed; failure → open again |
| While open | No provider request is made; the job is resequenced without consuming an attempt |

SQL used when the circuit is open:

```sql
UPDATE delivery.jobs
SET status = 'pending',
    attempt = GREATEST(attempt - 1, 0),
    due_at = clock_timestamp() + $3::interval,
    lease_id = NULL,
    lease_until = NULL,
    last_error = 'circuit_open',
    updated_at = clock_timestamp()
WHERE job_id = $1 AND lease_id = $2 AND status = 'processing';
```

Permanent errors (4xx) do **not** trip the breaker. Metrics: `provider_circuit_state{provider="ses|twilio"}` (0 closed, 1 half-open, 2 open), `provider_requests_total{provider,outcome}`, `provider_request_duration_seconds`. Runbook RB-02 (§12.3).

### 9.6 Per-provider retry rules

**Amazon SES** (API v2 `POST https://email.<region>.amazonaws.com/v2/email/outbound-emails`, https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html; mapping per `01-api-contracts.md` §13.4; sandbox quotas 200/24 h and 1/s, https://docs.aws.amazon.com/ses/latest/dg/quotas.html, verified via Context7 `/websites/aws_amazon_ses_dg`):

| Provider outcome | Class | Action |
|---|---|---|
| `TooManyRequestsException` / HTTP 429 | retryable | Retry with `Retry-After` if present, else exponential backoff; counts toward breaker |
| HTTP 5xx, timeout before response, connection error | retryable | Retry with backoff; counts toward breaker |
| Timeout after request accepted (ambiguous) | ambiguous | Ledger stays `sending`; reconcile via provider webhook; **no resend** |
| `MessageRejectedException`, `AccountSuspendedException`, `SendingPausedException`, `MailFromDomainNotVerifiedException` | permanent (`provider_rejected`) | Ledger `failed` with reason; job completes as failed; no blind retry |
| Bounce `Permanent` / `Complaint` via SNS webhook | provider feedback | Suppression `email` (`reason` `bounce`/`complaint`); ledger `bounced` / `failed` per §9.7; journey signal |

**Twilio SMS** (Messages resource, https://www.twilio.com/docs/messaging/api/message-resource; error 30001 queue overflow, https://www.twilio.com/docs/api/errors/30001; mapping per `01-api-contracts.md` §13.4):

| Provider outcome | Class | Action |
|---|---|---|
| HTTP 429 / error `20429` | retryable | Retry with `Retry-After` |
| Error `30001` (queue overflow) | retryable | Retry with 60 s base backoff; temporarily reduce Twilio concurrency to 1 for 60 s; Twilio queues up to 10 h then fails (per docs) |
| HTTP 5xx / network error | retryable | Backoff; counts toward breaker |
| Timeout after request accepted (ambiguous) | ambiguous | Remains `sending`; reconcile via status callback; **no resend** |
| `21610` (recipient unsubscribed) | permanent + suppression | Ledger `failed` / `recipient_suppressed`; insert suppression `channel='sms'`, `reason='twilio_opt_out'` |
| `21211` (invalid `To`) | permanent | Ledger `failed` / `provider_rejected`; no retry |
| Status callback `queued`/`sent`/`delivered`/`undelivered`/`failed`/`read` | provider feedback | `delivery.provider_events`; ledger updated per §9.7 |

### 9.7 Provider webhook dedupe and out-of-order handling

`delivery.provider_events` (`02-database-schema.sql`): `provider` (`ses`|`twilio`), `provider_event_id`, `event_type`, `message_id`, `provider_message_id`, `recipient_hash`, `occurred_at`, `received_at`, `payload`, `payload_sha256`, `status` (`pending`|`processed`|`failed`), `processed_at`, `error`; **PRIMARY KEY `(provider, provider_event_id)`** (single-org).

- `provider_event_id`:
  - SES/SNS: the SNS `MessageId` (`01-api-contracts.md` §13.1).
  - Twilio: `MessageSid + ":" + MessageStatus` (`01-api-contracts.md` §13.2).
- Dedupe: `INSERT ... ON CONFLICT (provider, provider_event_id) DO NOTHING`; if 0 rows, return `200 {"received":true}` without state changes. This dedupe is also the DLQ-replay idempotency key: replaying a provider event re-inserts under the same PK and is a no-op if already applied.
- Out-of-order protection: status updates never move a ledger row backwards (`01-api-contracts.md` §13.1–§13.2). Mapping allowed transitions:

| Current ledger status | Incoming event | Result |
|---|---|---|
| `queued`, `sending`, `accepted` | SES `Delivery` / Twilio `delivered` | `delivered` |
| `queued`, `sending` | Twilio `sent` | `accepted` |
| any except `delivered`/`opened`/`clicked` | `bounced` / `failed` / `suppressed` | terminal value |
| `delivered` | SES `Open` / `Click` | `opened` / `clicked` |
| terminal (`bounced`, `failed`, `suppressed`, `reconciled`) | lower-ranked event (`queued`, `sent`, `delivered`) | unchanged; event recorded only |

Guard SQL (allowed incoming statuses are computed from the current state):

```sql
UPDATE delivery.send_ledger
SET status = $2,
    status_reason = $3,
    provider_message_id = COALESCE(provider_message_id, $4),
    updated_at = clock_timestamp()
WHERE message_id = $1
  AND status = ANY($5::text[])   -- states from which $2 is allowed (table above)
RETURNING message_id;
```

- SES mapping (`01-api-contracts.md` §13.1): `Delivery` → `delivered`; `Bounce` `Permanent` → `bounced` (`hard_bounce`) + suppression `email`; `Bounce` `Transient`/`Undetermined` → `failed` (`soft_bounce`); `Complaint` → `bounced` (`complaint`) + suppression `email`; `Reject` → `failed` (`provider_rejected`); `Rendering Failure` → `failed` (`template_render_error`); `DeliveryDelay`/`Send`/`Subscription` → unchanged; `Open`/`Click` → `opened`/`clicked` if delivered.
- Twilio mapping (`01-api-contracts.md` §13.2): `accepted`/`scheduled`/`queued` → unchanged; `sent` → `accepted`; `delivered` → `delivered`; `read` → unchanged; `undelivered` → `failed` (`provider_undelivered`); `failed` → `failed` (`provider_failed`); `canceled` → `failed` (`provider_cancelled`); `partially_delivered` → `failed` (`provider_partially_delivered`).
- Inbound STOP keywords (`STOP`, `STOPALL`, `UNSUBSCRIBE`, `CANCEL`, `END`, `QUIT`) insert suppression `channel='sms'`, `reason='twilio_opt_out'`; `START`/`UNSTOP` remove it (`01-api-contracts.md` §13.2).
- `provider_events.status`: `pending` on insert, `processed` after applying side effects in the same transaction, `failed` with `error` if processing fails (then `503 service_unavailable` so the provider retries; duplicate insert on retry is a no-op, so the event row must remain retryable — mark it `pending` on rollback).

### 9.8 Poison-message quarantine

- Malformed job payload (JSON decode failure, unknown `kind`, missing required ids) → `dead` immediately with `last_error='poison_payload'`; no retry.
- Handler panic → recovered; logged with stack (no PII); job failed and retried per backoff → eventually `dead`.
- Job payload ≤64 KB and claim-check only: ids/references, never rendered message bodies or raw PII (`02-database-schema.sql` comments on `delivery.jobs.payload`).
- Poison jobs are visible in `openengage jobs list --status dead` and can be inspected/replayed per RB-01.

### 9.9 Graceful shutdown and clock discipline

**Graceful shutdown drain order** (`openengage serve` on SIGTERM/SIGINT; each step completes before the next):
1. `/readyz` immediately returns `503` (stop receiving load-balancer traffic).
2. Stop claiming new `delivery.jobs` and stop scheduler loops (no new timers/partitions/retention work).
3. Stop accepting new HTTP requests; drain in-flight HTTP handlers with a 15 s timeout.
4. Wait for in-flight jobs (already claimed under lease) to finish up to `OPENENGAGE_SHUTDOWN_TIMEOUT` (default 30 s). Jobs that do not finish keep their lease and are recovered after `lease_until` by the sweeper; idempotency/lease fencing (§9.2, §9.4) makes the retry safe — never force-complete a fenced job.
5. Flush/close the DB pool; exit 0. Forced exit after the drain budget logs `shutdown_timeout` and exits 1.

**Clock discipline**:
- All lease, due-time, dedupe and retention SQL comparisons use `clock_timestamp()`. `now()`, `CURRENT_TIMESTAMP` and `transaction_timestamp()` MUST NOT be used for lease/fencing/due decisions because `now()` returns the transaction start time and does not advance within a transaction (PostgreSQL docs, Context7 `/websites/postgresql` → https://www.postgresql.org/docs/current/functions-datetime.html).
- Worker poll interval default 500 ms (`OPENENGAGE_WORKER_POLL_INTERVAL`, 250 ms–1 s). `LISTEN/NOTIFY` may wake workers early but is never the source of truth (poll fallback always runs).
- `synchronous_commit = on` (default); ingest acknowledges only after `COMMIT` (I1).
- All timestamps stored in UTC (`ALTER ROLE ... SET timezone = 'UTC'`).

### 9.10 Database guardrails, pool and timeouts

```sql
-- least-privilege roles; PostgreSQL defaults for these settings are 0 (disabled)
CREATE ROLE openengage_app LOGIN PASSWORD 'change-me';
ALTER ROLE openengage_app SET statement_timeout = '30s';
ALTER ROLE openengage_app SET lock_timeout = '5s';
ALTER ROLE openengage_app SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE openengage_app SET timezone = 'UTC';
ALTER ROLE openengage_app SET default_transaction_isolation = 'read committed';

CREATE ROLE openengage_migrate LOGIN PASSWORD 'change-me';
ALTER ROLE openengage_migrate SET statement_timeout = '0';
ALTER ROLE openengage_migrate SET lock_timeout = '5s';
ALTER ROLE openengage_migrate SET idle_in_transaction_session_timeout = '600s';
ALTER ROLE openengage_migrate SET timezone = 'UTC';
```

- Per-request/job `SET LOCAL` overrides are exactly the table in `02-schema-notes.md` §9.2 (ingest/API `5s/2s/30s`; segment evaluator `30s/5s/60s`; journey/delivery worker `30s/5s/60s`; erasure step `60s/5s/60s`; retention purge `10min/5s/60s`; partition maintenance `10min/5s/600s`; migration `0`/5s/600s).
- `max_connections` default is typically 100 (PostgreSQL docs, `runtime-config-connection.html`); the v0.1 budget is API pool 20 + worker pool 20 + maintenance 5 = 45, leaving headroom for superuser/psql and a replica slot.
- Pool: `MaxOpenConns=20`, `MaxIdleConns=10`, `ConnMaxLifetime=30m`, `ConnMaxIdleTime=5m` per role (serve/api and worker each).
- On pool exhaustion or DB timeout, handlers return `503 service_unavailable` with `Retry-After: 5` — never a 200 with dropped data.
- Micro-batching (HC-3): one ingest transaction per request/batch, and the ingest worker path MUST commit at least 50 events per transaction when batching multiple requests internally to sustain ack p95 ≤150 ms (`FINAL-ACTION-PLAN.md` D13).

---

## 10. Data lifecycle

### 10.1 Retention table per data class

Authoritative defaults from `02-schema-notes.md` §3.2 and `01-api-contracts.md` §14.4.

| Data class | Table(s) | Default | Config / allowed range | Mechanism |
|---|---|---|---|---|
| Raw events | `events.events` (partitioned by `occurred_at`) | **30 days** | `OPENENGAGE_RAW_RETENTION_DAYS`, **7–90** (deployment-level only; per-org overrides do not exist) | `DROP`/`DETACH` daily partition `events_pYYYYMMDD` |
| Event dedupe | `events.ingest_dedupe` | 24 hours | `OPENENGAGE_INGEST_DEDUPE_TTL` 1h–168h (default 24h) | `DELETE WHERE expires_at < clock_timestamp()` |
| Event quarantine | `events.event_quarantine` | 30 days | app config | `DELETE WHERE expires_at < clock_timestamp()` |
| Segment runs / snapshots | `segments.segment_runs`, `segments.segment_snapshots` | 30 days | app config | `DELETE` by age |
| Journey closed runs / waiters / goals | `journeys.journey_runs`, `journey_waiters`, `journey_goals` | 90 days | `OPENENGAGE_CLOSED_RUN_RETENTION_DAYS` | `DELETE` where terminal and older than retention |
| Journey signals | `journeys.journey_signals` | 30 days after processing | app config | `DELETE` where processed and older than retention |
| Jobs | `delivery.jobs` | completed 7 days; `dead` (DLQ) 14 days | `OPENENGAGE_DLQ_RETENTION_DAYS` | `DELETE` by `status`/`updated_at` |
| Outbound webhook events | `delivery.outbound_webhook_events` | 30 days (`dead` 14 days) | app config | `DELETE` by age |
| Provider events | `delivery.provider_events` | 30 days | `OPENENGAGE_PROVIDER_EVENTS_RETENTION_DAYS` | `DELETE` by `received_at` |
| Send ledger | `delivery.send_ledger` | **≥1 year** (365 days) | app config; erasure deletes sooner | `DELETE` by age |
| Suppressions | `delivery.suppressions` | **indefinite** | kept hash-only | never auto-deleted |
| Profiles, identifiers, consents, PII vault, merge log | `identity.*` | until erasure | erasure saga (§5) | delete on erasure |
| Audit log | `app.audit_log` | **≥1 year** (default 365 days) | `OPENENGAGE_AUDIT_RETENTION_DAYS`, minimum 365 | `DELETE` by age |
| Analytics rollups | `analytics.user_daily_features`, `analytics.segment_counts_daily` | **90–365 days** | app config | `DELETE` by day |
| Export files / jobs | `analytics.export_jobs` + files under `OPENENGAGE_EXPORT_DIR` | 7 days | `OPENENGAGE_EXPORT_RETENTION_DAYS` | delete file then update/delete job |
| Usage counters | `app.usage_counters` | bucket + 10 min grace | fixed | `DELETE WHERE expires_at < clock_timestamp()` |
| API keys | `app.api_keys` | valid + 90 days after revoke/expiry | fixed | `DELETE` by `revoked_at`/`expires_at` |
| Console sessions | cookie (client-side) | 12 hours | fixed | expiry |
| Deletion request tombstones | `identity.deletion_requests` | 365 days | `OPENENGAGE_AUDIT_RETENTION_DAYS` | `DELETE` by age |

- Default raw-event retention is **30 days**; values outside **7–90** are rejected (`422 invalid_payload` for API/CLI, startup exit code 2 for env). Legal minimums: `send_ledger ≥365 days`, `audit_log ≥365 days`.
- Sizing reference: 30 days at 1K eps ≈ 1.3–2.6 TB raw events; with 7 daily fulls + 7 days WAL ≈ 3.8–4.4 TB total — plan ≥4 TB NVMe or a separate backup target (`FINAL-ACTION-PLAN.md` §0, `04-product-verdict.md` D15).

### 10.2 Purge job mechanics

- Scheduled job `retention.purge` runs daily at **03:15 UTC**; each target is idempotent (dry-run counts first, then deletes).
- Dry-run: `POST /v1/privacy/retention/purge {"dry_run": true}` (`01-api-contracts.md` §11.4; response shape in §5.7) or `openengage retention purge --dry-run`.
- Execution: `POST /v1/privacy/retention/purge {"dry_run": false}` or automatic schedule.
- Event partitions:

```sql
-- per expired partition, one transaction each
DROP TABLE IF EXISTS events.events_p20261101;
```

Other classes use bounded batched deletes (e.g., 10,000 rows per transaction) until 0 rows, recording counts.
- Every run writes audit `privacy.retention.purge.dry_run` or `privacy.retention.purge.executed` with per-target counts and duration, and metric `retention_rows_deleted_total{target}`.
- Partition maintenance (`partition.maintenance`) runs daily and ensures partitions exist for `[current_date - 1 day, current_date + 7 days]` and drops partitions older than retention (`02-schema-notes.md` §3.3).

### 10.3 Backup, PITR and restore drill (pgBackRest)

**What is backed up**: PostgreSQL only (contains ciphertext + wrapped DEKs). **Not backed up with it**: `OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`, the external ledger DB at `OPENENGAGE_KDL_DSN`, export files.

`postgresql.conf`:

```conf
wal_level = replica
archive_mode = on
archive_command = 'pgbackrest --stanza=main archive-push %p'
archive_timeout = 60
```

`pgbackrest.conf`:

```ini
[main]
pg1-path=/var/lib/postgresql/data
repo1-path=/var/lib/pgbackrest
repo1-retention-full=7
repo1-retention-archive=7
repo1-retention-archive-type=full
archive-async=y
```

Commands (Context7 `/websites/pgbackrest`, https://pgbackrest.org/user-guide.html):

```bash
pgbackrest --stanza=main stanza-create
pgbackrest --stanza=main check
pgbackrest --stanza=main --type=full backup          # nightly 02:00 UTC
pgbackrest --stanza=main --type=diff backup          # every 6 h (optional)
pgbackrest --stanza=main info
# PITR to a timestamp, into a fresh instance:
pgbackrest --stanza=main --delta --type=time --target="2026-12-28 09:59:00+00" \
           --target-action=promote restore
# restore to the latest backup:
pgbackrest --stanza=main --delta --set=20261228-020000F restore
```

- **RPO ≤5 min** (continuous WAL archive, `archive_timeout=60`); **RTO measured** at the tested dataset size (target ≤1 h at ≤1 TB `[ESTIMATE]`; the 2.6 TB envelope requires ≥0.72 GB/s effective restore — measure and publish per `04-product-verdict.md` D10).
- **Restore drill** (after every release and at least monthly): restore to a fresh instance, start `openengage serve` with the current master key, `PII_HASH_KEY` and current ledger (triggering ledger replay before ready), run `openengage pii canary`, `openengage audit verify`, and the golden-path smoke test.
- **Profile S dev**: `pg_dump -Fc -f backup.dump openengage` and `pg_restore -d openengage_new backup.dump`.
- **Backup repository separation**: `repo1-path` MUST NOT be on the same volume as `pg1-path` (recommended separate disk or S3-compatible endpoint). The master key, `PII_HASH_KEY` and key ledger MUST NOT be inside `repo1-path` or `pg1-path`.

### 10.4 Encryption at rest note

PostgreSQL does not provide transparent data encryption of table files. v0.1 relies on:

1. **Application-level envelope encryption** for classified PII in `identity.pii_vault` (§4) and destination signing secrets.
2. **Volume/disk encryption** (LUKS/dm-crypt, cloud block-store encryption) for the Postgres data directory, backup repository, and export directory.
3. **TLS** between clients and the app (reverse proxy termination; `sslmode=require` or `verify-full` when PostgreSQL TLS is configured).
4. **Secrets in env** (`OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`, SES/Twilio credentials) or KMS; never in the DB, migrations, or repo.

---

## 11. Audit log

### 11.1 Schema (authoritative: `02-database-schema.sql` `app.audit_log`, single-org merged DDL — Reviewer 2 drops the tenant column/PK component)

```sql
CREATE TABLE app.audit_log (
  seq          bigint      NOT NULL CHECK (seq >= 1),
  entry_id     uuid        NOT NULL DEFAULT uuidv7() UNIQUE,
  event_type   text        NOT NULL,
  actor_type   text        NOT NULL CHECK (actor_type IN ('user','api_key','system')),
  actor_id     text,
  subject_type text,
  subject_id   text,
  payload      jsonb       NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(payload) = 'object'),
  prev_hash    text        NOT NULL CHECK (prev_hash ~ '^[0-9a-f]{64}$'),
  entry_hash   text        NOT NULL CHECK (entry_hash ~ '^[0-9a-f]{64}$'),
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (seq)
);
```

The API object (`01-api-contracts.md` §3.11, `GET /v1/audit-log`) uses the same field names as the DDL columns: `entry_id`, `seq`, `event_type`, `actor_type`, `actor_id`, `subject_type`, `subject_id`, `payload`, `prev_hash`, `entry_hash`, `created_at`. No legacy alias mapping exists in v0.1.

### 11.2 Hash chain and verification

Per `02-schema-notes.md` §2.1, computed by the application inside the same transaction as the insert after taking the single-chain advisory lock `pg_advisory_xact_lock(hashtextextended('app.audit_log', 0))`:

```text
input = prev_hash || '|' || seq::text || '|' || event_type
        || '|' || COALESCE(subject_type,'') || '|' || COALESCE(subject_id,'')
        || '|' || payload::text
        || '|' || to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
entry_hash = encode(sha256(convert_to(input, 'UTF8')), 'hex')
```

- `prev_hash` = previous entry's `entry_hash` in the single chain; genesis = 64 zero characters.
- `seq` is `max(seq) + 1` under the `'app.audit_log'` advisory lock above (one chain for the one org).
- Exact transactional insert SQL: `02-schema-notes.md` §2.1 (reproduced there verbatim; implementers MUST use its `jsonb::text` canonicalization so insertion and verification hash the same bytes).
- The app DB role has `SELECT, INSERT` only on `app.audit_log` (no `UPDATE`/`DELETE`).

**Tamper-evidence verification command**:

```bash
openengage audit verify
# valid:   {"ok":true,"checked":N}            exit 0
# invalid: {"ok":false,"first_invalid":{"row_id":"<entry_id>","seq":N,"reason":"hash_mismatch|chain_break|prev_hash_mismatch"}}  exit 1
```

Reference verification SQL (`02-schema-notes.md` §2.1; every row must have `prev_ok = true AND hash_ok = true`):

```sql
SELECT seq, event_type,
       prev_hash = lag(entry_hash, 1, repeat('0', 64)) OVER (ORDER BY seq) AS prev_ok,
       entry_hash = encode(sha256(convert_to(
           prev_hash || '|' || seq::text || '|' || event_type
           || '|' || COALESCE(subject_type, '') || '|' || COALESCE(subject_id, '')
           || '|' || payload::text
           || '|' || to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
           'UTF8')), 'hex') AS hash_ok
FROM app.audit_log
ORDER BY seq;
```

### 11.3 What is audited

Audit rows are written in the same transaction as the audited mutation. `actor_type` is `api_key`, `user`, `system` (`provider` activity is recorded as `system`).

| Category | `event_type` values | `subject_type` | `payload` (examples; no PII/secrets) |
|---|---|---|---|
| Auth / keys | `auth.login.succeeded`, `auth.login.failed`, `auth.logout`, `api_key.created`, `api_key.rotated`, `api_key.revoked`, `api_key.auth_failed` | `user` / `api_key` | `api_key_id`, `key_prefix`, `scopes`, `expires_at`, `count` (aggregated failures) |
| RBAC / settings | `user.role.changed`, `user.created`, `user.disabled`, `settings.updated`, `limits.updated` | `user` / `settings` | changed keys, old/new role |
| Profiles | `profile.merged`, `profile.unmerged`, `profile.suppressed`, `profile.exported`, `consent.recorded` | `profile` | `merge_id`, `user_id` (opaque), `dry_run`, `fields` (names only) |
| Segments | `segment.created`, `segment.updated`, `segment.deleted`, `segment.reconciled`, `segment.members.uploaded`, `segment.snapshot.created`, `segment.export.created` | `segment` | `segment_id`, `rule_version`, `row_count` |
| Journeys | `journey.created`, `journey.updated`, `journey.activated`, `journey.paused`, `journey.triggered`, `journey_run.cancelled` | `journey` / `journey_run` | `journey_id`, `version`, `run_id`, `reason` |
| Templates | `template.created` | `template` | `template_id`, `channel` |
| Messages | `message.send.requested` | `message` | `message_id`, `channel`, `template_id` |
| Destinations | `destination.created`, `destination.updated`, `destination.deleted`, `destination.tested`, `destination.secret.rotated`, `destination.delivery.replayed` | `destination` / `delivery` | `destination_id`, `type`, `delivery_id` |
| Privacy / erasure | `erasure.requested`, `erasure.completed`, `profile.erased`, `erasure.step.failed`, `privacy.dsar.exported`, `privacy.retention.purge.dry_run`, `privacy.retention.purge.executed` | `deletion_request` / `profile` / `retention` | `request_id`, `counts`, `key_id`, `duration_ms` |
| Key ledger | `key.rewrap.completed`, `key_ledger.verify.failed` | `master_key` | `from_wrap_key_id`, `to_wrap_key_id`, rows count |
| Jobs | `job.replayed` | `job` | `job_id`, `kind`, `attempt` |
| Provider webhooks | `provider_webhook.subscription_confirmed`, `provider_webhook.rejected` (aggregated) | `provider_webhook` | `provider`, `reason` |

This list is a superset of the minimum set in `01-api-contracts.md` §12.8.

**Never in `payload`**: email, phone, name, address, IP, raw or partial API keys, signing secrets, master key material, message bodies, event properties, template content. Pseudonymous `user_id`s and request ids are allowed.

### 11.4 Audit log API and retention

`GET /v1/audit-log` (scope `read`, 600 req/min, `limit` default 50 max 200, cursor pagination, optional filters `event_type`, `actor_type`, `subject_type`, `subject_id`, `from`, `to` — exact query params of `01-api-contracts.md` §12.8), response `01-api-contracts.md` §3.11:

```json
{
  "data": [
    {
      "entry_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d0",
      "seq": 1024,
      "event_type": "segment.updated",
      "actor_type": "api_key",
      "actor_id": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
      "subject_type": "segment",
      "subject_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
      "payload": { "rule_version": 3, "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5" },
      "prev_hash": "b3b9c4f0e1a2d3c4b5a69788796a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d0e9f8a",
      "entry_hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      "created_at": "2026-12-28T09:00:00Z"
    }
  ],
  "next_cursor": null
}
```

Retention: **≥1 year** (`OPENENGAGE_AUDIT_RETENTION_DAYS` default 365, minimum 365). Audit rows are not deleted by erasure.

---

## 12. Runbooks

### 12.1 Incident severity

| Severity | Definition | Examples | Response |
|---|---|---|---|
| **SEV1** | Data loss, unauthorized PII exposure, duplicate-send storm, erasure/restore failure, full outage | Canary returns readable data; audit verify broken; >1 duplicate logical send per message; erasure key destruction >5 min; DB down | Immediate; page on-call; stop-the-line; follow §12.2–§12.11 |
| **SEV2** | Major degraded capability or compliance deadline at risk | Provider circuit open >10 min; DLQ growing >100/min; erasure step failed; disk >85%; restore drill failed; audit verify failure | Respond within 1 hour; mitigate, then root-cause |
| **SEV3** | Partial degradation with workaround | One webhook destination failing; one key hitting 429; one backup missed; DLQ <100 rows | Next business day; monitor |
| **SEV4** | Informational | Single provider 4xx on one message; config drift warning | Backlog |

### 12.2 RB-01 — DLQ replay

**Symptoms**: `delivery.jobs` rows in `status='dead'`; metric `jobs_dead_total` increasing.
**Detect**:

```bash
openengage jobs list --status dead --limit 50
docker compose exec -T postgres psql -U openengage -d openengage -c "
  SELECT job_id, kind, attempt, max_attempts, last_error, dead_lettered_at
  FROM delivery.jobs WHERE status = 'dead' ORDER BY dead_lettered_at DESC LIMIT 50;"
```

**Steps**:
1. Classify `last_error`: `destination_url_blocked:*` (fix destination URL first), `provider_rejected`/permanent 4xx (fix template/recipient/destination), `poison_payload` (inspect code/data; do not bulk replay), `lease_expired` (safe to replay).
2. Fix the underlying cause.
3. Replay one job and verify:

```bash
openengage jobs replay --id <job_id>
docker compose exec -T postgres psql -U openengage -d openengage -c \
  "SELECT job_id, status, attempt, last_error FROM delivery.jobs WHERE job_id = '<job_id>';"
```
4. Bulk replay only after a single success: `openengage jobs replay --kind delivery.webhook --since 2026-12-28T00:00:00Z --limit 1000`.
5. For destination deliveries, the API replay is also available: `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` (`01-api-contracts.md` §10.1). Idempotency: handlers are safe to replay (`send_ledger.message_id`, `outbound_webhook_events.dedupe_key`, `X-OpenEngage-Event-Id`).

### 12.3 RB-02 — Provider outage / circuit breaker open

**Symptoms**: `provider_circuit_state{provider="ses"}` or `{provider="twilio"}` = 2; delivery handoff p95 high; `delivery.send` jobs retrying; provider 429/5xx.
**Detect**:

```bash
curl -s "$BASE/metrics" | grep -E 'provider_circuit_state|provider_errors_total|delivery_jobs'
```

**Steps**:
1. Check provider status and credentials (AWS SES health, Twilio status). Do not rotate credentials during an outage unless confirmed invalid.
2. Confirm jobs are requeued, not dead: `SELECT count(*) FROM delivery.jobs WHERE status = 'pending' AND last_error = 'circuit_open';`
3. Let the breaker probe automatically (half-open after 60 s). Do not reset manually.
4. If the outage exceeds 24 h, pause journeys (`POST /v1/journeys/{journey_id}/pause`) to bound backlogs; sends remain policy-gated when resumed.
5. If SES sandbox (200/24 h, 1/s) is the cause, request production access; until then expect 429 retries.
6. When closed: monitor DLQ and replay exhausted jobs per RB-01.

### 12.4 RB-03 — Outbound webhook destination failing

**Symptoms**: `delivery.webhook` jobs retrying/dead; destination 5xx/timeout; `destination_url_blocked` errors.
**Detect**:

```sql
SELECT j.job_id, j.attempt, j.last_error, j.due_at
FROM delivery.jobs j
WHERE j.kind = 'delivery.webhook' AND j.status IN ('pending','failed','dead')
ORDER BY j.created_at DESC LIMIT 50;

SELECT e.webhook_event_id, e.destination_id, e.status, e.attempts, e.last_status_code, e.last_error
FROM delivery.outbound_webhook_events e
WHERE e.status IN ('failed','dead') ORDER BY e.updated_at DESC LIMIT 50;
```

**Steps**:
1. `POST /v1/destinations/{destination_id}/test` to force a signed test call; inspect status code/timeout.
2. If `destination_url_blocked:*`: the destination's DNS now resolves to a private/denied address or a redirect hop is blocked; ask the operator to fix the URL (`PATCH /v1/destinations/{destination_id}`). The destination stays active but every delivery fails closed.
3. Check receiver errors: 4xx → permanent (`dead`); 5xx/408/425/429 → retried per schedule; redirects are followed for at most 3 hops, each hop re-validated per §7.
4. On repeated 5xx: disable the destination (`PATCH /v1/destinations/{destination_id} {"status":"disabled"}`); other destinations are unaffected (per-destination isolation).
5. When fixed: re-enable and replay via `POST .../replay` or RB-01. Verify the receiver checks `X-OpenEngage-Signature`/timestamp.

### 12.5 RB-04 — Rate-limit spike / noisy key

**Symptoms**: 429 rate rising; `rate_limited`/`quota_exceeded` responses; one key/scope bucket dominating; worker latency.
**Detect**:

```sql
SELECT counter_key, bucket_kind, sum(value) AS used
FROM app.usage_counters
WHERE bucket_start >= date_trunc('minute', clock_timestamp()) - interval '5 minutes'
GROUP BY 1,2 ORDER BY used DESC LIMIT 20;

SELECT kind, count(*) AS pending_jobs
FROM delivery.jobs WHERE status IN ('pending','failed') GROUP BY 1 ORDER BY pending_jobs DESC LIMIT 20;
```

**Steps**:
1. Confirm effective limits: `GET /v1/limits` / `GET /v1/usage` or `SELECT * FROM app.limits;` / `SELECT * FROM app.settings;` (single-org deployment registry).
2. If traffic is legitimate (contract/scale envelope), raise the deployment limit in `app.limits`/`app.settings` (bounded by registry max) via CLI and verify `/v1/limits`.
3. If abusive (compromised key, buggy SDK): revoke/rotate the API key (`openengage api-key revoke`), check audit for anomalies (RB-10).
4. Verify other keys' buckets are unaffected (fairness): their 429 rate must not rise.
5. Check DB load (`pg_stat_activity`, `pg_stat_statements`); if counters themselves are the bottleneck, this is the Valkey exit-ramp trigger (`FINAL-ACTION-PLAN.md` §2), not v0.1.

### 12.6 RB-05 — Disk full

**Symptoms**: Postgres errors (`could not extend file`, `No space left on device`), app 503, backup failing, WAL not archived.
**Detect**:

```bash
df -h
docker compose exec -T postgres psql -U openengage -d openengage -c \
  "SELECT pg_size_pretty(pg_database_size('openengage'));"
docker compose exec -T postgres psql -U openengage -d openengage -c \
  "SELECT child.relname, pg_size_pretty(pg_total_relation_size(child.oid)) AS size
   FROM pg_inherits JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
   JOIN pg_class child ON pg_inherits.inhrelid = child.oid
   WHERE parent.relname = 'events' ORDER BY child.relname;"
docker compose exec -T postgres psql -U openengage -d openengage -c \
  "SELECT pg_size_pretty(sum(size)) FROM pg_ls_waldir();"
```

**Steps**:
1. Do **not** delete files from `pg_wal` manually.
2. Run retention purge dry-run then execute:

```bash
curl -sS -X POST -H "Authorization: Bearer $OWNER_KEY" -H 'Content-Type: application/json' \
  -d '{"dry_run":true}' "$BASE/v1/privacy/retention/purge"
curl -sS -X POST -H "Authorization: Bearer $OWNER_KEY" -H 'Content-Type: application/json' \
  -d '{"dry_run":false}' "$BASE/v1/privacy/retention/purge"
```
3. If retention is already at minimum and disk is still critical, drop the oldest event partition after operator approval (audited):
```sql
DROP TABLE events.events_p20261101;
```
4. Remove expired export files under `OPENENGAGE_EXPORT_DIR` via the purge job or `maintenance.cleanup`.
5. Check WAL archiving (`pgbackrest --stanza=main archive-check`); a failing archive keeps WAL on disk. Fix the backup repository or path; archives then clear.
6. Expand the volume / add the separate backup target; verify `/readyz` is 200.

### 12.7 RB-06 — Corruption / crash recovery

**Symptoms**: Postgres will not start, `PANIC`, checksum errors, app 503, `pg_controldata` errors.
**Steps**:
1. Stop the app (`docker compose stop app`) to stop writes.
2. Check logs and state:
```bash
docker compose logs --tail=200 postgres
docker compose exec postgres pg_isready -U openengage
docker compose exec postgres pg_controldata "$PGDATA" | head -20
```
3. If the server restarts cleanly (crash without corruption): `docker compose restart postgres`; confirm `/readyz`; verify leases and duplicates:
```sql
SELECT count(*) FROM delivery.jobs WHERE status = 'processing' AND lease_until < clock_timestamp(); -- sweeper reclaims
SELECT message_id, count(*) FROM delivery.send_ledger GROUP BY message_id HAVING count(*) > 1;   -- expected 0 rows
```
4. If corruption is confirmed: follow RB-08 (restore latest good backup with PITR to just before the incident). Data after RPO (≤5 min) may be lost if WAL archive is behind.
5. After restore: run `openengage migrate --check` (apply only if the binary schema is newer), `openengage audit verify`, `openengage pii canary`, and the golden-path smoke test.

### 12.8 RB-07 — Erasure stuck saga

**Symptoms**: erasure request `pending`/`in_progress` (API `running`) >24 h or `failed`; `destroy_dek` >60 s (SEV1).
**Detect**:
```sql
SELECT request_id, user_id, status, requested_at, started_at, key_destroyed_at, error
FROM identity.deletion_requests WHERE status NOT IN ('completed') ORDER BY requested_at LIMIT 50;

SELECT step_name, step_order, status, attempts, error, started_at, completed_at, result
FROM identity.deletion_request_steps WHERE request_id = '<request_id>' ORDER BY step_order;

SELECT job_id, status, attempt, max_attempts, last_error, due_at
FROM delivery.jobs WHERE kind = 'erasure.step' AND dedupe_key LIKE 'erasure:<request_id>:%';
```
**Steps**:
1. If `destroy_dek` failed: check the key ledger (`openengage key-ledger verify`, disk space, connectivity to `OPENENGAGE_KDL_DSN`). Fix, then:
```bash
openengage erasure retry --request-id <request_id> --step destroy_dek
```
   This is SEV1 until `identity.deletion_requests.key_destroyed_at` is not null.
2. If `delete_events` / `delete_identity_rows` is slow: check locks/`pg_stat_activity`; run the canary SQL (§5.3) to see which table still has rows; large per-user volumes need more batches.
3. If `destination_delete` is waiting on a slow webhook: it is only enqueue-bound; webhook delivery is async and does not block saga completion.
4. If `canary_reads` fails: inspect `canary_result`, do not mark complete, escalate SEV1.
5. If `audit_bundle` fails: run `openengage audit verify` and check ledger availability, then retry.
6. When complete: verify `GET /v1/privacy/erasure/{request_id}` shows `status: "completed"` and all steps completed.

### 12.9 RB-08 — Restore from backup

1. Stop the app; provision a fresh Postgres instance/volume (do not restore over the only copy).
2. Ensure the **current** master key, `PII_HASH_KEY` and the external key-destruction ledger database at `OPENENGAGE_KDL_DSN` are available and not overwritten by the restore.
3. Restore:
```bash
pgbackrest --stanza=main --delta --set=<label> restore
# or PITR:
pgbackrest --stanza=main --delta --type=time --target="2026-12-28 09:59:00+00" --target-action=promote restore
```
4. Start Postgres, then `openengage serve` with the current master key and ledger (startup replays `identity.key_destruction_ledger` before `/readyz` is 200, §4.8).
5. Verify:
```bash
openengage audit verify
openengage pii canary --user <erased_user_id>   # readable=false reason=KEY_DESTROYED
curl -s "$BASE/readyz"                                                     # 200
```
6. Run the golden-path smoke test (`06-test-strategy.md`).
7. Record the restore drill result (date, backup label, dataset size, restore duration, RTO) in the release checklist.

### 12.10 RB-09 — Key rotation

- **Master key**: §4.10(a): configure `OPENENGAGE_MASTER_KEY_KEYS` + `OPENENGAGE_MASTER_KEY_ID`, restart, `openengage keys rewrap --to env:v2`, verify `openengage keys verify --wrap-key-id env:v1` shows 0 rows, keep old key ≥30 days, remove. Console sessions must re-login.
- **API key**: `openengage api-key rotate --api-key-id <api_key_id> --grace 24h`; give the new key to the client. For compromise: `openengage api-key revoke` immediately.
- **Webhook signing secret**: `PATCH /v1/destinations/{destination_id}` with `{"signing_secret":"<32–128 visible ASCII>"}` or server-generated rotation; copy the returned `signing_secret` (shown once) to the receiver; audit `destination.secret.rotated`.
- **SES/Twilio credentials**: update env, restart; no DB state.

### 12.11 RB-10 — Suspected API key compromise

1. Identify via audit (`api_key.auth_failed`, ingest spikes), `app.api_keys.last_used_at` and request logs.
2. Revoke immediately: `openengage api-key revoke --api-key-id <api_key_id>` (next request → `401 invalid_api_key`).
3. Check `app.usage_counters` for traffic and `app.audit_log` for mutations (`segment.*`, `destination.*`, `erasure.*`, `profile.*`).
4. If data was exported or erased maliciously, treat as SEV1, follow RB-08 for recovery if needed, and notify the operator with the audit entries.
5. Issue a replacement key with minimum scopes.

---

## 13. Security test matrix summary

The normative implementations and fixtures are in `docs/specs/06-test-strategy.md` §8 (`SEC-###`) and §4.10/§4.11 (`INT-###`). This table is the binding summary; every row is a release gate.

| ID | Area | Test | Expected | Gate |
|---|---|---|---|---|
| SEC-001 | Authorization | Under-authorized principal (missing scope / `member` role) against every endpoint group (profile, events, consents, merge, segments, journeys, runs, templates, destinations, deliveries, erasure, privacy, imports, lists/counts/exports/audit) + authorized principal against unknown ids | 403 scope/role denial with no side effect and no existence leak; authorized unknown id → 404 identical to never-existed; erased → 410; tampered cursor → 422 | BLOCK |
| SEC-002 | SSRF | All URL inputs with metadata, loopback, private, IPv4-mapped, NAT64, decimal/hex/octal, redirect, DNS rebinding, userinfo, disallowed scheme/port | 422 `destination_url_blocked`, `errors[0].field="url"`, `errors[0].code=<reason>`; at delivery no TCP connection to private target | BLOCK |
| SEC-003 | Authz | owner/admin/member matrix over every endpoint; last-owner removal | Allowed → 2xx; denied → 403 `forbidden`; last owner → 409 | BLOCK |
| SEC-004 | Scopes | Key with only `ingest:write`; per-endpoint scope table from OpenAPI `x-required-scope` | Ingest 200; others 403 `insufficient_scope`; missing scope named in detail | BLOCK |
| SEC-005 | Key lifecycle | Create/rotate/revoke/expire; DB grep for raw key; list shows prefix/hash only | Revoked → immediate 401; raw key absent from DB; audit rows written | BLOCK |
| SEC-006 | Webhook signatures | Wrong secret, altered body, altered timestamp, missing/uppercase/truncated hex; forged SNS/Twilio signatures; replay same SNS `MessageId` and Twilio callback 10× | Forged → rejected (outbound verify false; provider `401 invalid_signature`); bad cert URL → no fetch; replays → no second `provider_events` row or side effects | BLOCK |
| SEC-007 | Payload limits | 10 MB body; depth 100/10,000; 100k-element array; 32 KB boundary; chunked oversized; NaN/Infinity; duplicate keys | 413 before full parse; 422 `invalid_payload` with `max_depth_exceeded`; no panic/500; `/healthz` 200 | BLOCK |
| SEC-008 | SQL injection | Payloads (`' OR '1'='1`, `'; DROP TABLE events.events; --`, NUL, `__proto__`, template syntax, traversal, 8 KB unicode) in all string fields | Normal 200/202/400/422, never 500; schema unchanged; round-trip stored literally; no raw SQL logged | BLOCK |
| SEC-009 | PII exposure | Golden path with canary email/phone; capture logs, metrics, error bodies | Canary email/phone and secrets absent; structured logs have request_id/actor | BLOCK |
| SEC-010 | Erasure + restore canary | Backup pre-erasure → erase → restore with same master key and external ledger → start app → read profile / decrypt PII; also post-erasure backup | GET profile → 410 `user_erased`; PII decrypt fails `KEY_DESTROYED`; no plaintext PII in dumps; master key absent; ledger not inside dumps | BLOCK |
| SEC-011 | Audit tamper | Modify, delete, insert an audit row; run `openengage audit verify` after each | Exit 1 with `hash_mismatch` / `chain_break` / `prev_hash_mismatch`; no API can mutate audit rows | BLOCK |
| SEC-012 | Secrets handling | `/metrics`, `/openapi.json`, error pages, startup logs with SES/Twilio/master key configured | No secret values; config summary shows set/unset only; Authorization redacted | BLOCK |
| SEC-013 | Path traversal / route hardening | IDs `../../etc/passwd`, `%2e%2e%2f`, long ids, NUL bytes in path/query; unknown routes | 404/422, never 500, never reads local files | BLOCK |
| SEC-014 | Console auth | Console pages without auth, with session, with low-scope key; write verbs | Unauthenticated → 401; console read-only (write verbs 404/405); member session sees reads only | BLOCK |
| SEC-015 | Master key handling | `pg_dump` grep for master key; start without `OPENENGAGE_MASTER_KEY` with vault data | Master key absent from dump; startup fails closed; PII reads fail closed | BLOCK |
| SEC-016 | Per-user key isolation | Users A and B with PII; erase A; read B; compare ciphertexts for identical plaintext | B decrypts; A vault row gone and decrypt fails; ciphertexts differ | BLOCK |
| SEC-017 | Provider webhook replay/out-of-order | Old SNS notification timestamp with valid signature; Twilio replay; late lower-ranked status | Old timestamp rejected 401, no side effect; Twilio replay deduped (1 provider_event); ledger never moves backwards | BLOCK |
| SEC-018 | Rate-limit bypass | Spoof `X-Forwarded-For`/`X-Real-IP`/`Forwarded`; burst one key | 429 still triggers at that key's bucket limit; other keys' buckets unaffected | BLOCK |
| SEC-019 | Header / template / CSV injection | CRLF in subject; HTML/script in variables with/without `escape`; CSV formula `=cmd\|' /C calc'!A0` | CRLF stripped/rejected 422 `invalid_template`; no injected headers; CSV cells prefixed with `'` | BLOCK |
| SEC-020 | Consent at last mile | Email consent denied → journey send and API send | Both blocked (`consent_required`), 0 provider calls, anchored audit/ledger reason | BLOCK |
| SEC-021 | Auth brute force | 21 failed keys for the same `key_prefix`; 101 failed keys from the same IP; valid key afterwards | 429 with `Retry-After` after threshold; valid key still authenticates; audit `api_key.auth_failed` aggregated | BLOCK |
| SEC-022 | Auth oracle | Unknown key vs wrong secret vs revoked key; unknown id under authorized vs under-authorized principal | Identical 401 `invalid_api_key` bodies; identical 404 bodies; no timing signal distinguishable | BLOCK |
| REL-01 | Lease fencing | Worker A claims, lease expires, worker B claims, worker A completes | A's completion updates 0 rows; no duplicate domain effect | BLOCK |
| REL-02 | Duplicate-send chaos | Kill worker mid-send, restart, lease expiry, replay | Exactly one `send_ledger` row per `message_id`; ≤1 provider acceptance; ambiguous row never resent blindly | BLOCK |
| REL-03 | DLQ + replay | Destination 500 until dead; fix; replay | Job dead → completed; one delivery; audit `job.replayed` | BLOCK |
| REL-04 | Circuit breaker | Provider mock 429/5xx 10× | Breaker opens; no provider calls while open; half-open probe; recovery | BLOCK |
| REL-05 | Graceful shutdown | SIGTERM during ingest/send | `/readyz` 503 immediately; in-flight completes or lease recovered; no lost acked event | BLOCK |
| REL-06 | Retention dry-run vs real | Seed old partition/rows; dry-run then execute; repeat | Dry-run reports counts and deletes nothing; execute deletes exactly candidates; second run zeros | BLOCK |
| REL-07 | Backup/restore drill | pgBackRest restore to fresh instance + smoke test | Restores; `openengage audit verify` ok; golden path passes | BLOCK |

---

## 14. Cross-document references

| Document | What it owns / how this spec relates |
|---|---|
| `docs/specs/00-SPEC-INDEX.md` | Scope lock, naming, status codes, API surface, table names, latency targets. This spec conforms to §4 (naming), §5 (API surface), §6 (tables), §7 (targets). |
| `docs/specs/01-api-contracts.md` | Exact request/response schemas, error taxonomy/codes, headers, pagination, ingest envelope, scopes, template subset, rate-limit table, provider webhook handling, export/erasure contracts. This spec implements the security controls those responses assume. |
| `docs/specs/02-database-schema.sql` | Authoritative DDL: `app.api_keys`, `app.audit_log`, `app.usage_counters`, `app.limits`, `app.roles`, `identity.pii_vault`, `identity.key_destruction_ledger`, `identity.deletion_requests`, `identity.deletion_request_steps`, `delivery.jobs`, `delivery.send_ledger`, `delivery.provider_events`, `delivery.suppressions`, `delivery.destinations`, `delivery.outbound_webhook_events`, `analytics.export_jobs`. |
| `docs/specs/02-schema-notes.md` | Rationale for retention, identity hashing, erasure semantics and canary queries, key hierarchy and ledger replay, lease/claim SQL, sharded counters, role timeouts. |
| `docs/specs/03-migration-and-import.md` | Import CSV/NDJSON, dry-run, checkpoints, DLQ error report (CSV mitigation §6.8 applies), parity, rollback. |
| `docs/specs/06-test-strategy.md` | Full test implementations for §13 (`SEC-001`…`SEC-020`, `INT-100`…`INT-115`, `CONC-###`, `PERF-###`, `E2E-###`, `OPS-###`), chaos suite, contract tests, isolation suite, restore drill, performance gates. |
| `docs/cards/CARD-*.md` | Implementation cards; every card touching auth, SQL, webhooks, PII, jobs, erasure, or audit must reference the relevant § of this document in `## Security & Privacy Controls`. |
| `docs/research/audit/FINAL-ACTION-PLAN.md` | Hard constraints, invariants I1–I8, locked stack, P0/P1 action items. |
| `docs/research/audit/03-stack-simplification.md` | Component audit, ports/adapters, profiles S/M/L, claim/lease/fence SQL reference, erasure saga sketch (§3.6), retention table (§3.5). |
| `docs/research/audit/04-product-verdict.md` | Product verdicts C1–C15, exit criteria E1–E8, kill criteria K1–K6. |
| `docs/research/05-MVP-AND-ROADMAP-V2.md` | v0.1 scope, golden path (§1.3), acceptance gates (§3). |

---

## 15. Open questions & cross-document conflicts

All items below were resolved during the 2026-12-28 reconciliation pass; see `docs/specs/06-reconciliation-log.md` for the full ruling/verification record.

1. **`app.idempotency_keys` and quarantine table**: **RESOLVED.** `02-database-schema.sql` includes `app.idempotency_keys` (single-org PK `(key)`) and `events.event_quarantine`; all specs use the canonical name `events.event_quarantine` (R2).
2. **Erasure reason vocabulary**: **RESOLVED.** `02-database-schema.sql` CHECK is `reason IN ('user_request','legal','admin')`; `01-api-contracts.md`, 02-schema-notes and this spec use the same set (R4). The legacy `workspace_delete` value was removed with single-tenancy.
3. **Erasure status/steps**: **RESOLVED.** All specs use the nine `step_name` values (`block_sends`, `destroy_dek`, `delete_identity_rows`, `delete_events`, `delete_delivery_rows`, `delete_analytics_rows`, `destination_delete`, `canary_reads`, `audit_bundle`) and statuses `pending|in_progress|completed|failed|cancelled`.
4. **`app.api_keys.scopes` CHECK**: **RESOLVED (superseded by single-tenant reset).** The canonical contract is exactly five scopes (§2.1.1): `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`. `02-database-schema.sql` CHECK, `01-api-contracts.md` §1.3 and `06-test-strategy.md` all use these five (R3 superseded).
5. **Member role capabilities (single-org)**: **RESOLVED.** Member ceiling is `ingest:write` + `read` (§2.1.2/§2.3); members cannot use `admin`, `import:manage` or `privacy:erase`. `06-test-strategy.md` matches the five-scope model.
6. **410 code**: **RESOLVED.** All specs use `410 user_erased` (R7); no legacy alternate code remains.
7. **404 body code for IDOR**: **RESOLVED.** `06-test-strategy.md` §8.1 asserts the resource-specific codes from `01-api-contracts.md` §2.3/§3 (`profile_not_found`, `segment_not_found`, …), identical to the unknown-id body.
8. **Suppression channel vocabulary**: **RESOLVED.** Stored CHECK values are `email`, `sms`, `webhook` (`02-database-schema.sql`). `01-api-contracts.md` §6.6 accepts `channel: "all"` on the suppress request only and writes one row per channel; `SendPolicyGate` step 1 and `ActivationPolicyGate` use those stored channels (no `all`/`web` value is stored).
9. **`delivery.send_ledger.idempotency_key` examples**: **RESOLVED.** `01-api-contracts.md` §9.1 is normative: journey `journey:<run_id>:<node_id>:<journey_version>`, API `api:<K>`; `02-database-schema.sql` header and `06-test-strategy.md` §0 match.
10. **API key format**: **CONFIRMED.** §2.1 defines `^oe_(live|test)_[A-Za-z0-9_]{8,64}$` with `key_prefix` = first 12 chars; `01-api-contracts.md` uses the same example.
11. **Key-destruction ledger environment variable (single canonical)**: **RESOLVED.** `OPENENGAGE_KDL_DSN` is the only supported variable (PostgreSQL DSN; external ledger DB holding per-user `key_secret` issuance/destruction entries + `identity.key_destruction_ledger`). There is no file-path ledger variable and a local SQLite/file ledger is NOT supported. It MUST be outside the main backup set in production (R5).
12. **Vault key hierarchy**: **RESOLVED.** `04-security-and-reliability.md` §4.2 adds the per-user `key_secret` (stored only in the KDL database at `OPENENGAGE_KDL_DSN`) to KEK derivation; `02-schema-notes.md` §6.4 documents `wrap_key_id`; `02-database-schema.sql` needs no new columns.
13. **Audit API vs DDL field names**: **RESOLVED.** `GET /v1/audit-log` uses the DDL columns `entry_id`, `seq`, `event_type`, `actor_type`, `actor_id`, `subject_type`, `subject_id`, `payload`, `prev_hash`, `entry_hash`, `created_at`; filters are `event_type`, `actor_type`, `subject_type`, `subject_id`, `from`, `to` (R6).
14. **`/v1/limits` and `/metrics` auth**: **CONFIRMED.** `/v1/limits` and `/metrics` require scope `read` (metrics public only when `OPENENGAGE_METRICS_PUBLIC=true`); `/healthz`, `/readyz`, `/openapi.json` are public.
15. **Console session revocation**: **ACCEPTED LIMITATION.** No `app.sessions` table; v0.1 uses a stateless 12 h signed cookie (logout clears cookie). Adding `app.users.session_epoch` is an optional future change.
16. **API-key management REST endpoints**: **CONFIRMED.** Not in the single-org API surface; v0.1 exposes key creation/rotation/revocation via the `openengage` CLI (owner-only).
17. **Retention override scope**: **RESOLVED.** `01-api-contracts.md` §11.4 accepts only `dry_run` in the purge request; `02-schema-notes.md` §3.2 retention is deployment-level (`OPENENGAGE_RAW_RETENTION_DAYS`, default 30, 7–90). `04 §5.7` follows the 01 request/response shape.

---

## Sources

External / primary sources cited in this document (retrieved 2026-12-28):

- PostgreSQL 18 documentation (Context7 `/websites/postgresql`): https://www.postgresql.org/docs/current/functions-datetime.html (`clock_timestamp()` vs `now()`), https://www.postgresql.org/docs/current/runtime-config-client.html (`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout` default 0), https://www.postgresql.org/docs/18/functions-uuid.html (`uuidv7()`), https://www.postgresql.org/docs/current/pgcrypto.html (`hmac()`, `digest()`), https://www.postgresql.org/docs/current/functions-admin.html (`pg_terminate_backend`), https://www.postgresql.org/docs/current/sql-discard.html (`DISCARD ALL`).
- RFC 9457 Problem Details for HTTP APIs: https://www.rfc-editor.org/rfc/rfc9457.html (Context7 `/websites/rfc-editor_rfc`).
- RFC 4180 CSV: https://www.rfc-editor.org/rfc/rfc4180.html.
- RFC 2104 HMAC: https://www.rfc-editor.org/rfc/rfc2104.html.
- RFC 3394 AES Key Wrap: https://www.rfc-editor.org/rfc/rfc3394.html.
- RFC 5869 HKDF: https://www.rfc-editor.org/rfc/rfc5869.html.
- RFC 9110 HTTP Semantics (Retry-After): https://www.rfc-editor.org/rfc/rfc9110.html.
- NIST SP 800-38D (GCM): https://csrc.nist.gov/pubs/sp/800/38/d/final (96-bit IV recommendation §5.2.1.1; 2^32 invocation limit §8.3; https://nvlpubs.nist.gov/nistpubs/Legacy/SP/nistspecialpublication800-38d.pdf).
- OWASP Server-Side Request Forgery Prevention Cheat Sheet: https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html.
- OWASP CSV Injection: https://community.owasp.org/attacks/CSV_Injection.
- Amazon SES sending quotas (sandbox 200/24 h, 1/s): https://docs.aws.amazon.com/ses/latest/dg/quotas.html and https://docs.aws.amazon.com/ses/latest/dg/request-production-access.html (Context7 `/websites/aws_amazon_ses_dg`).
- Amazon SES API v2 SendEmail: https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html.
- Amazon SES notifications for SNS: https://docs.aws.amazon.com/ses/latest/dg/notification-contents.html and https://docs.aws.amazon.com/ses/latest/dg/notification-examples.html.
- Amazon SNS signature verification: https://docs.aws.amazon.com/sns/latest/dg/sns-verify-signature-of-message.html.
- Twilio webhook security: https://www.twilio.com/docs/usage/webhooks/webhooks-security (Context7 `/websites/twilio`).
- Twilio error 30001 queue overflow: https://www.twilio.com/docs/api/errors/30001.
- Twilio Messages resource: https://www.twilio.com/docs/messaging/api/message-resource.
- pgBackRest user guide/restore: https://pgbackrest.org/user-guide.html (Context7 `/websites/pgbackrest`).
- GDPR: https://eur-lex.europa.eu/eli/reg/2016/679/oj; KVKK (Law No. 6698): https://www.mevzuat.gov.tr/mevzuatmetin/1.5.6698.pdf.
- Segment HTTP API limits (via `03-stack-simplification.md` §7.2): https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/http-api.
- Internal authorities: `docs/specs/00-SPEC-INDEX.md`, `docs/specs/01-api-contracts.md`, `docs/specs/02-database-schema.sql`, `docs/specs/02-schema-notes.md`, `docs/specs/06-test-strategy.md`, `docs/research/audit/FINAL-ACTION-PLAN.md`, `docs/research/audit/03-stack-simplification.md`, `docs/research/audit/04-product-verdict.md`, `docs/research/05-MVP-AND-ROADMAP-V2.md`, `docs/research/02-PROBLEMS-AND-SOLUTIONS.md` (P4, P7, P8, P9, P10, P12, P29, P39, P40, P41).