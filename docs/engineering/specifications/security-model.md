# Security model specification

Status: **Recommended** (ADR-020; ADR-019 tenant scope awaiting owner approval). Preserves
and extends verified controls; it does not weaken any existing control. Privacy/erasure
mechanics are detailed in [`customer-erasure.md`](customer-erasure.md); secret handling
builds on [`CURRENT_STATE.md`](../CURRENT_STATE.md) and
[`RISK_REGISTER.md`](../RISK_REGISTER.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Threat model

### Assets

| Asset | Why it matters | Primary protection |
| --- | --- | --- |
| PII (emails, phones, names, addresses, free text) | Legal exposure, erasure obligations | Classification + stripping before persistence; vault AES-256-GCM; key destruction |
| API keys and session tokens | API access under a role/scope | SHA-256 hashed keys, HMAC session cookie, rotation/revocation, throttles |
| Provider credentials (OAuth tokens, SES/Twilio/APNs/FCM/webhook secrets) | Third-party account control, sends/spend | Vault/encrypted storage, no logs, least privilege, rotation |
| Tenant/customer data (events, segments, journeys, analytics, exports) | Confidentiality and integrity; cross-tenant breach | Deployment-scoped isolation by default; mandatory `tenant_id` + RLS in shared mode (INV-I2); least-privilege DB roles |
| Audit and erasure evidence | Non-repudiation, compliance proof | Hash chain, advisory-lock serialized appends, KDL outside backups, bundle digests |
| Master/PII hash keys and DB credentials | Root of all above | Environment/KMS only, never in DB/backups/logs; separate DB roles |

### Adversaries and trust boundaries

- **External unauthenticated attacker:** internet-facing HTTP, console login, webhooks,
  OAuth callbacks, `/metrics` if exposed. Boundary: TLS termination + auth middleware,
  body limits, throttles.
- **Authenticated low-privilege user / stolen API key:** restricted by role ceiling ∩ key
  scopes ∩ overrides; throttles; audit.
- **Malicious or curious tenant** (shared mode only): MUST NOT read/write another tenant;
  RLS + mandatory predicates + app guards + tests. In default deployment-scoped mode the
  database is the tenant boundary [V].
- **Malicious outbound destination / user-supplied URL:** SSRF, DNS rebinding, redirects,
  internal metadata endpoints. Boundary: scheme allowlist, CIDR deny list, pinned DNS,
  revalidation on every attempt.
- **Malicious content:** oversized/compressed bodies, malformed JSON, corrupt Parquet
  blocks, hostile HTML in exports/console. Boundary: size/decompression caps, checksums,
  schema validation, output encoding/CSP.
- **Insider/operator:** has infrastructure access; mitigated by audit chain, least
  privilege, redaction, KDL split, backup separation.
- **Supply chain:** compromised dependency; boundary: license/advisory policy, locked
  versions, SBOM, minimal dependency surface (ADR-023).
- **Compromised process:** has runtime DB credentials; mitigated by least-privilege DB
  roles (cannot DDL/read other DBs), restricted secret exposure, audit.

## 2. Authentication (verified baseline and required extensions)

| Mechanism | Verified behavior [V] | Requirement / extension |
| --- | --- | --- |
| Console session | `oe_session` = HMAC-SHA256 payload keyed via HKDF(master key, `"openengage:v1:session"`), **12 h expiry**, CSRF header `X-CSRF-Token` required on mutations | Keep; verify `HttpOnly`, `Secure` (except documented local dev), `SameSite=Lax/Strict` and rotation on privilege change in tests [U: flags not all re-inspected] |
| Passwords | Argon2id (64 MiB, t=3, p=2), minimum 12 chars | Keep; rate limit login; invalidate sessions on password reset |
| WebAuthn | Registration/assertion handlers with `attestation=none`, challenge bound to purpose and client data [V handlers `webauthn_oidc.rs`] | Keep; challenge single-use with expiry; sign-counter update |
| OIDC | Handlers exist [V] | State + PKCE, validated issuer/audience/nonce, configured redirect URI |
| API keys | Format `oe_live_…`/`oe_test_…`, only SHA-256 hex stored, prefix lookup, creator role ceiling ∩ key scopes ∩ overrides, test/live separation [V `auth.rs`] | One-time display on creation; revoke immediately; last-used tracking; never log key |
| One-time secrets (API keys, webhook secrets, tokens) | Shown once, stored hash/encrypted | No re-display; creation audited without secret value |

Failed-auth throttles verified: 20 failures/5 min per key prefix, 100 failures/5 min per IP
[V]. Keep and extend to login/OIDC/WebAuthn endpoints where not already covered.

## 3. Authorization matrix

Scopes are five: `ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read` [V
`crates/domain/src/lib.rs`]. Role ceilings:

| Role | ingest:write | admin | import:manage | privacy:erase | read | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| owner | ✅ | ✅ | ✅ | ✅ | ✅ | uneditable; no overrides can widen |
| admin | ✅ | ✅ | ✅ | ✅ | ✅ | editable within ceiling |
| growth | ✅ | ✅ | ✅ | ❌ | ✅ | editable; cannot grant admin via refinements |
| analyst | ❌ | ❌ | ❌ | ❌ | ✅ | read-only |
| member | ✅ | ❌ | ❌ | ❌ | ✅ | ingest + read |

Rules [V `auth.rs`]: effective API-key scopes = creator role ceiling ∩ key scopes, then role
overrides only **restrict** within the ceiling; `can_admin`/`can_dlq_retry` never grant
`admin` by themselves; owner ignores overrides. Mutation endpoints require the matching
scope (`admin` for admin/dashboard settings, `privacy:erase` for erasure, `import:manage`
for imports, `ingest:write` for ingest, `read` for reads/metrics unless
`OPENENGAGE_METRICS_PUBLIC`). **Drift to fix:** schema role CHECK allows only
`owner/admin/member` while code supports `growth`/`analyst` [V schema line 121 vs domain];
migration must widen the constraint (ADR-017) and tests must cover all five roles.
Authz decisions and denials are audited (without secrets).

## 4. Tenant isolation

- **Default (ADR-019):** deployment-scoped single organization; database boundary is the
  tenant boundary [V]. No `tenant_id` required in this mode.
- **Shared mode (if approved):** every domain row carries `tenant_id`; PostgreSQL RLS
  policies (`current_setting('openengage.tenant_id')`) **and** mandatory repository
  predicates; session/API key resolves tenant; background tasks/jobs/exports/migrations
  carry tenant and are scoped; cache keys include tenant; cross-tenant reads impossible even
  with crafted IDs. Tests: matrix per endpoint/repository with two tenants, RLS enabled and
  app-guard-only layers, background task scoping, shard routing (`distributed-execution.md`).
- Shard router fails closed on unknown tenant/catalog unavailable; no default-shard
  fallback.

## 5. Secrets and configuration

| Secret / key | Handling |
| --- | --- |
| `OPENENGAGE_MASTER_KEY` | Base64url (unpadded) 32 bytes validated at startup [V]; required; root for session HMAC, vault wrapping, OAuth state signing (subkeys via HKDF). Never in DB, backups, logs, audit, error messages. Optional KMS reference (`kms://…`) in target; versioned via `OPENENGAGE_MASTER_KEY_ID` (wrap id) for rotation |
| `PII_HASH_KEY` | Keyed hash for PII identifiers (HMAC/peppered SHA-256); never in DB/logs |
| `OPENENGAGE_APP_KEY` | Framework (Laravel) app key, base64 32 bytes; cookie/CSRF/MAC; never logged |
| `OPENENGAGE_KDL_DSN` | External key-destruction ledger database; in production must be outside backup set; separate DB role limited to ledger table |
| `OPENENGAGE_DATABASE_URL` | Secret reference; role-specific DSNs in target (§9) |
| Provider OAuth tokens / webhook secrets | Encrypted at rest, decrypt only at call time, never rendered in UI/logs; rotation supported |
| `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS` | Dev-only flag (loopback http only); must be false in production and startup warns/refuses in non-dev |

Rules: secrets supplied via environment or secret manager, never committed; config errors
name the variable but never echo the value [V config tests]; logs/audit/error payloads
redacted (§11); rotation drill required (master key rotation re-wraps vault DEKs under new
wrap id and invalidates sessions by construction).

## 6. PII classification, vault and consent

- Classified PII is stripped from event properties before persistence; only encrypted vault
  values remain [V: `PII_KEYS`, vault]. Classification registry lists which property keys
  are PII per schema/contract; new properties are non-PII only when explicitly classified;
  tests assert seeded PII keys never appear in raw log/blocks. Ingest property size limits
  (≤ 32 KB, bounded arrays/depth) reject abusive payloads before persistence.
- Vault: per-user DEK, AES-256-GCM ciphertext, DEK wrapped AES-KW by master key, AAD
  `oe:pii:v1|user=<user_id>|key=<key_id>|wrap=<wrap_key_id>` [V]. Key destruction deletes
  ciphertext+DEK and writes KDL; restore replays KDL before serving.
- Consent/suppression: checked at dispatch time (INV-C4), never only at enqueue; suppression
  hashes are non-PII and survive erasure so re-import cannot resurrect marketing
  (`customer-erasure.md` §5.5); consent revocations audited.
- Erasure preserves INV-I3 as specified in [`customer-erasure.md`](customer-erasure.md)
  (tombstones, block/search/projection rewrites, verification, backup caveat).

## 7. Protocol and input hardening

- **OAuth state:** currently HMAC-signed with 600 s TTL, **not single-use** [V
  `crates/connectors/src/channels/oauth.rs`]. Required: store `(nonce, provider, actor,
  expires_at)` in `identity.oauth_states` (or equivalent DB table); callback verifies HMAC
  + TTL and **atomically consumes** the nonce (`UPDATE ... SET consumed_at = now() WHERE
  nonce=$1 AND consumed_at IS NULL RETURNING ...`), rejecting replay. Signing key derived
  via HKDF from master key; state bound to actor/provider and PKCE.
- **Configured public callback URL:** callbacks currently derive from the request host
  with `OPENENGAGE_PUBLIC_URL` override [V env]. Required: OAuth redirect/callback URLs
  come only from configured `OPENENGAGE_PUBLIC_URL` (plus per-provider allowlist); reject
  request-Host-derived redirects; validate against provider registered URI. Never reflect
  arbitrary `next`/redirect parameters; same-origin allowlist for console redirects.
- **Webhooks:** outbound payloads signed `v1=HMAC-SHA256(secret, timestamp.body)` with
  ±300 s replay window and constant-time compare [V `crates/connectors/src/webhooks.rs`];
  inbound provider callbacks verify signature/timestamp (per provider) or use
  unguessable tokens; replay-window rejections are 4xx and rate limited; signing secret
  rotation supports overlap.
- **SSRF / outbound restrictions:** HTTPS only by default; IPv4/IPv6 loopback, private,
  link-local, multicast, metadata (`169.254.169.254`), unique-local and configurable deny
  CIDRs blocked; hostname deny list; DNS resolved and **pinned** to validated IP for the
  request (no rebinding); redirects revalidated or disabled; policy rechecked on every
  attempt [V `webhooks.rs`]. `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS` permits http only to
  loopback in development.
- URL credentials (`user:pass@host`) are rejected; port allowlist (443/80 by scheme);
  only http/https schemes allowed (no `file://`, `gopher://`, `dict://`, etc.).
- **Request limits:** batch 512 KB / single 32 KB / 2500 records, chunk 250 [V]; streaming
  caps, `413` exact limit; compression decoding off by default and decompressed-size/ratio
  capped when enabled (F-14); JSON depth/size limits; reject invalid content types before
  reading body.
- **Query limits:** `statement_timeout`, `idle_in_transaction_timeout`, `lock_timeout`,
  `work_mem`, DataFusion/Tantivy memory bounds, admission and cancellation
  ([`resource-management.md`](resource-management.md)); query errors explicit (INV-R4).
- **SQL injection:** all SQL through `sqlx` parameter binding in `crates/storage`; no SQL
  in app/engine layers [V architecture rule]; dynamic identifiers only from hardcoded
  maps/validated patterns (e.g., partition name `^events_p[0-9]{8}$` [V]); no user input in
  `format!` SQL; lint/review rule and negative tests for partition/retention paths.
- **Output/console:** templates escape by default; CSP/frame-ancestors/`X-Content-Type-Options:
  nosniff` [partially V] required on console/export download responses; export files served
  with `Content-Disposition: attachment` and no-sniff; no cache of sensitive responses.

## 8. Audit and evidence

- `app.audit_log` is a SHA-256 hash chain serialized by
  `pg_advisory_xact_lock(hashtextextended('app.audit_log',0))` [V]; verification detects
  tampering (INV-I4); retention leading-gap allowed [V]; security-relevant mutations
  (auth changes, role/permission changes, API key create/revoke, erasure, retention policy,
  connector secrets, exports) append in the same transaction as the mutation where
  possible.
- KDL outside backup set, no direct PII (pseudonymous user id, key id) [V]; restore replays
  it before serving; erasure evidence bundle digest recorded (`customer-erasure.md` §7).
- Audit reads restricted to appropriate `read`/`admin` scope; audit exports are audited.

## 9. Least-privilege database roles (target)

| Role | Privileges |
| --- | --- |
| `oe_app` (runtime) | DML on application schemas; no DDL, no superuser, no `CREATEDB/CREATEROLE`; executes only approved functions |
| `oe_migrator` | DDL for the single migration chain; used only by migration job at deploy/upgrade |
| `oe_analytics` | `SELECT` on canonical/derived tables + temp usage; no writes except its own scratch schema |
| `oe_kdl` | Dedicated role/DSN on KDL DB; INSERT/SELECT on KDL table only |
| `oe_backup` | backup privileges via separate credentials; cannot read secrets (none in DB; vault ciphertext useless without master key) |
| `oe_ops` | Read-only catalog/health views, `pg_cancel_backend` for own sessions/operator cancel |

All roles: `statement_timeout`, `idle_in_transaction_timeout`, `lock_timeout` defaults,
search_path pinned, `REVOKE CREATE ON SCHEMA public FROM PUBLIC`. Current single-DSN
deployment is a documented gap; migration plan in ADR-016/017 keeps compatibility while
introducing per-role DSNs.

## 10. Dependency, license and supply chain

- Dependency license policy: **Apache-2.0-compatible** only (MIT, Apache-2.0, BSD-2/3,
  ISC, Unicode, Zlib, MPL-2.0 with care) unless explicitly approved; prohibited
  GPL/AGPL/SSPL/commercial-only in mandatory dependencies. `cargo-deny` (or equivalent)
  enforces allowlist, advisories, source allowlist and duplicate checks in CI; lockfile
  committed; SBOM generated on release.
- RustSec advisories gate PRs/CI; high/critical unpatched advisory blocks release.
- New storage/search/analytics engines only via experiments and ADR (ADR-023); minimize
  dependency surface; connectors remain pure adapters.
- Build pipeline: pinned toolchain, no network at test time beyond test infra, reproducible
  builds where possible.

## 11. Logging, errors and redaction

- Structured logs never include event payloads, PII, secrets, full API keys, session
  cookies, `Authorization` headers, provider tokens, database URLs, or response bodies of
  sensitive endpoints.
- Redaction layer filters key names (`password`, `token`, `secret`, `authorization`,
  `cookie`, `api_key`, `master_key`, `pii`, `email`, `phone`, `card`, etc.) and free-form
  patterns; tests feed a fixture containing every secret/PII class and assert absence in
  logs, metrics, traces, audit and error bodies.
- Error responses use the documented problem-detail shape with stable codes; internal
  errors never leak stack traces/SQL/DSNs; storage errors map explicitly (INV-R4).
- Request IDs correlate logs/traces; subject identifiers in logs are hashed/pseudonymous.

## 12. Remaining gaps and acceptance criteria

Gaps to close (tracked in the task graph):
1. OAuth state not single-use and callback URL host-derived (must be configured public URL).
2. No shared-mode tenant model/RLS (blocked by OQ-01/ADR-019).
3. Role CHECK drift (`growth`/`analyst` missing in schema CHECK).
4. Single DB role/DSN; no least-privilege separation.
5. Missing/partial security headers on console and export download.
6. Compression decoding policy and bomb limits not implemented (fail-closed default).
7. `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS` production guard/warning.
8. Erasure gaps covered in `customer-erasure.md` (blocks/search/projections/exports/tombstones).
9. Dependency/license/advisory CI policy not verified in repo [U].
10. Session cookie flag verification and master-key rotation drill.

Required security regression tests:
- Auth matrix: all 5 roles × 5 scopes × overrides × API-key intersection; owner immutable;
  refinement cannot grant admin; revocation immediate/bounded TTL.
- Session tamper/expiry/CSRF failure; throttle lockout and recovery; WebAuthn challenge
  replay; OAuth state replay rejected and callback URL locked to configured value.
- SSRF matrix (IPv4/IPv6 private/loopback/metadata, rebinding, redirects, schemes);
  webhook signature/replay window/constant-time.
- PII stripping: seeded PII keys absent from log/blocks; vault AAD swap/tamper fails; KDL
  replay blocks decrypt after restore.
- Cross-tenant matrix (shared mode), crafted IDs, RLS + app guards, background/export scoping.
- Compression bomb/oversized body/query limits; SQL identifier injection negative tests;
  log redaction fixture; audit tamper fixture; dependency/license CI check.
- Erasure crash/resume/completeness and backup caveat drill (shared with erasure suite).

**Acceptance criteria:** all verified controls preserved; gaps 1–10 resolved or explicitly
documented and owner-tracked; security regression suite runs in CI on PostgreSQL 18; no
secret/PII in logs; least-privilege roles and shared-mode isolation have tested enforcement;
threat model reviewed whenever a new data class, auth mechanism, outbound integration or
shard mode is added.
