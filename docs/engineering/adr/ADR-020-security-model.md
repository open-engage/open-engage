# ADR-020: Security model — preserve and strengthen authn/authz, privacy, audit and limits

- **Decision ID / Title:** ADR-020 — Retain/strengthen authentication, authorization, PII vault + key destruction, consent/suppression and audit chain; add OAuth state, configured URLs, limits, least-privilege DB roles and license policy
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The current product already implements session login, roles/permissions, hashed API keys with five scopes (`ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`), invitations, OIDC, WebAuthn, audit hash chain verification, append-only consent history, suppressions, an encrypted per-subject PII vault with `key_destruction_ledger`, deletion request saga and provider OAuth/callbacks [V: `CURRENT_STATE.md` §4; `PRODUCT_CAPABILITIES.md` F6, F11, F12; `crates/domain/src/lib.rs`]. PII-classified fields are stripped from event properties before persistence and stored only in the vault [V: `docs/specs/02-database-schema.sql` comments; `SYSTEM_INVARIANTS.md` INV-I3].

Known weaknesses from archived reviews include OAuth callback state not being single-use, potential host-header-derived URL construction, incomplete limits on body/decompression/query resources, and no least-privilege database role split [V/H: `PRODUCT_CAPABILITIES.md` §4; `RISK_REGISTER.md` R-14, R-22; `TECHNICAL_DEBT.md` TD-08, TD-17]. The target architecture adds blocks, search segments, durable runtime and possibly shared multi-tenant mode (ADR-019), which expand the attack surface for erasure completeness, tenant isolation, resource exhaustion and dependency licenses [V: `RISK_REGISTER.md` R-06, R-13, R-21].

## Problem

What security model must the reconstructed infrastructure preserve and extend so authentication/authorization, PII confidentiality, consent/suppression enforcement, audit integrity, OAuth/webhook safety, resource limits, database privilege separation and dependency compliance remain strong across the new storage/runtime/search/analytics subsystems without breaking product flows?

## Requirements / constraints

- **Retain and strengthen authn/authz:** sessions, OIDC, WebAuthn, hashed scoped API keys with one-time display, roles/permissions, invitations, CSRF/reauth for sensitive operations; authorization enforced server-side and tested per endpoint.
- **PII vault + key destruction:** per-subject encryption/keys, key-destruction ledger, non-PII event properties, erasure across log/blocks/search/projections/exports (ADR-018), remote-action reporting.
- **Consent/suppression as source of truth:** append-only history; latest-state lookup; enforced at dispatch (ADR-013), never replaced by projections/search/stale caches (INV-C4).
- **Audit chain:** append-only hash-chained security-relevant mutations, including manual side-effect dispositions and erasure/key destruction; verification detects tampering; concurrent writes preserve chain integrity (INV-I4).
- **OAuth/webhook hardening:** single-use OAuth state bound to session/user/redirect with expiry and PKCE where supported; configured public base URLs (never trust Host header for redirects/callbacks/links); signed outbound webhooks/replay windows; verified inbound callbacks.
- **Configured public URLs:** explicit operator configuration for public base URL/callback/console links, validated at startup; missing/invalid config fails loudly.
- **Limits:** body size, decompression ratio/size, property/row/schema limits, query term/memory/time limits, connection/rate limits, timeouts/cancellation; fail loudly (INV-R1, INV-R4).
- **Least-privilege database roles:** runtime app roles not owners/superusers; migration/DDL role separate; per-role grants (api/worker/analytics/compaction) scoped to needed tables/functions; RLS in shared multi-tenant mode (ADR-019); secrets never in logs/source.
- **License/compliance:** only Apache-2.0/MIT-compatible dependencies/ideas; SBOM/license checks; no copied incompatible code; record sources (R-21).
- **No mandatory external auth/secrets service:** env/in-process keys by default; external KMS/IdP integrations optional (OIDC providers are configured integrations, not hardcoded dependencies).
- **Preserve product contracts:** dashboard login/SSO/roles/API-key UI and provider connections continue working behind adapters.

## Alternatives

1. **Defense-in-depth hardening of the existing security model (selected).** Keep the proven product auth/privacy primitives, add single-use OAuth state/configured URLs/limits/DB role separation/license gates and extend lifecycle controls to new storage.
2. **Status quo plus spot fixes.** Lowest effort, but known gaps (OAuth state, URL construction, resource limits, DB privileges) remain and new blocks/search/tenant surfaces widen risk.
3. **Replace product auth with a mandatory external IdP/identity service.** Could centralize SSO/secrets, but adds a mandatory service, migration burden and product lock-in; optional OIDC/KMS integrations are supported instead.
4. **Application-only isolation and superuser DB connection.** Simplest development, but a bug/compromise yields full database access and cross-tenant risk; rejected for shared mode/production.
5. **Trust host headers/proxy URLs for OAuth and callbacks.** Convenient behind proxies, but enables open redirect/host poisoning/CSRF; explicit configured public URLs are required.
6. **Store PII in event properties for convenience and filter at read time.** Erodes the vault/key-destruction guarantee and spreads sensitive data across blocks/search/exports; rejected.

## Research evidence

- PostgreSQL row-level security, roles/privileges and security-definer guidance: https://www.postgresql.org/docs/18/ddl-rowsecurity.html, https://www.postgresql.org/docs/18/user-manage.html, https://www.postgresql.org/docs/18/sql-createfunction.html.
- PostgreSQL resource limits and cancellation configuration: https://www.postgresql.org/docs/18/runtime-config-resource.html, https://www.postgresql.org/docs/18/runtime-config-client.html.
- OAuth 2.0 Security Best Current Practice (authorization-code flow, state/CSRF protection, PKCE, redirect URI validation) — OAuth security guidance; verify exact RFC text/version when implementing: https://www.rfc-editor.org/rfc/rfc9700 (if unavailable, use current IETF OAuth BCP publication).
- HTTP semantics/security headers/redirects: RFC 9110 https://www.rfc-editor.org/rfc/rfc9110.
- Blueprint security/failure specs: `docs/engineering/specifications/security-model.md`, `specifications/failure-model.md`, `specifications/customer-erasure.md`, `docs/backend-consent.md`; archived `docs/archive/engineering-research/cards/CARD-010-security-audit-erasure.md`, `docs/archive/engineering-research/audit/PRODUCT-ARCHITECTURE-REVIEW.md`.
- Repository evidence: `CURRENT_STATE.md` §4–§6; `PRODUCT_CAPABILITIES.md` §4; `TECHNICAL_DEBT.md` TD-08, TD-17, TD-19; `SYSTEM_INVARIANTS.md` INV-C4, INV-I2, INV-I3, INV-I4, INV-R1, INV-R4; `RISK_REGISTER.md` R-06, R-14, R-21, R-22.

## Experimental evidence

None executed in this research goal. No penetration test, fuzzing or RLS/role performance measurement was performed. Security acceptance relies on threat modelling, authz matrix tests, OAuth/CSRF tests, decompression/query limit fuzzing, erasure completeness property tests, audit tamper tests and a pre-release security review; these must be executed in implementation milestones. No security performance/coverage claims are made.

## Selected approach

Adopt a **layered security model** across all new subsystems:

- **Authentication and sessions:** preserve password/session login with secure cookie settings (HttpOnly/Secure/SameSite, rotation on privilege change), OIDC with verified issuer/audience/nonce/state, WebAuthn challenge/credential verification, invitation tokens single-use/hashed, and API keys stored hashed with scopes/status and one-time secret display. Sensitive operations (key creation, role/permission changes, erasure, data export, OAuth connection changes) require appropriate scope/role and reauthentication/confirmation per product policy.
- **Authorization:** server-side authorization matrix per endpoint/action derived from roles and scopes; repository/service boundaries enforce tenant/deployment scope; dashboard hiding is never authorization. Deny by default, return problem-details without leaking existence across scopes. Shared multi-tenant mode adds `tenant_id` + RLS plus application guards (ADR-019).
- **OAuth and external URLs:** OAuth authorization-code flow uses cryptographically random single-use `state` bound to session/user/redirect/expiry, consumed atomically once, with PKCE where supported and strict redirect URI allowlisting. All public links, callback URLs, webhook targets and console URLs derive from an explicit configured public base URL (validated at startup), never from untrusted `Host`/forwarded headers. Provider OAuth tokens/secrets are encrypted at rest/vaulted, access-controlled and redacted from logs; channel connections respect existing security/verification behavior.
- **Webhooks/callbacks:** outbound webhooks are signed with per-destination secrets and timestamp/replay window; inbound provider callbacks verify signatures/timestamps and are idempotent by provider event ID; failed verification is logged/alarmed without trusting payload. Outbound connector egress uses configured provider endpoints and SSRF-safe URL handling.
- **PII and privacy:** no raw PII in event properties, logs, metrics or traces; classification/stripping at ingest is mandatory. PII lives encrypted in the vault with per-subject keys; key destruction and vault deletion are recorded in the ledger. Erasure extends through blocks, search segments, projections, caches, exports and backups policy (ADR-018, ADR-010), reporting remote provider actions/unknowns honestly (ADR-013). Audit/evidence retains only what compliance requires.
- **Consent and suppression:** authoritative append-only tables with current-state indexed lookup; checked at dispatch in a fresh read (ADR-013), never from stale projections/search/analytics. Consent changes are audited and effective immediately.
- **Audit integrity:** security-relevant mutations (auth changes, role/API key/invitation changes, OAuth connections, erasure/key destruction, manual side-effect dispositions, policy/settings changes) append to a hash-chained audit log; append serialization/ordering preserves chain verifiability under concurrency; verification detects tampering/missing entries; verification API and alerting exist.
- **Resource limits and input validation:** enforce request body limits, streaming decompression size/ratio limits, row/property/schema limits, query term/memory/time limits, worker/connection budgets, timeouts and cancellation (ADR-005/014/021). Limits apply before unbounded allocation/execution; rejections are explicit problem details/429. Compression bombs, huge JSON, expensive queries and oversized imports are bounded and fuzzed/tested.
- **Secrets and database privileges:** master/PII/vault keys come from environment/secret configuration (optional external KMS integration), never logged/source-controlled; key rotation and old-key decrypt policy documented. Database migrations use a separate owner/DDL role with bounded admin use; runtime processes use least-privilege roles for api/worker/analytics/compaction (necessary table/function grants), not superuser/table owner, so SQL bugs/compromise have reduced blast radius. Read-only replicas/analytics roles are read-only. RLS forced where shared mode uses it. No dynamic SQL outside controlled query builders.
- **Supply chain and compliance:** maintain a dependency/license inventory (SBOM), allow Apache-2.0/MIT-compatible licenses by policy, document exceptions/owner approval, record research sources, avoid copying incompatible code; record external services/providers and data handling in compliance docs. CI checks licenses/advisories where tooling permits.
- **Failure and auditability:** security failures (bad signature, invalid state, revoked key, scope denial, rate limit) fail closed and are observable without exposing secrets. Incident runbooks cover key compromise/rotation, OAuth connection revocation, erasure delay and audit tamper alarms.

## Rejected approaches and why

- **External identity/secrets service as mandatory:** adds dependency/ops and excludes simple self-hosted installs; optional OIDC/KMS integrations cover enterprise needs.
- **Host-header-derived callbacks/links or non-single-use OAuth state:** known security bugs (open redirect/host poisoning/CSRF/replay); prohibited.
- **Application-only authorization/tenant filtering with superuser DB access:** no defense in depth and excessive blast radius; RLS/least-privilege roles required where applicable.
- **Storing PII in events and filtering later:** breaks vault/key-destruction guarantee and spreads sensitive data across derived stores; prohibited.
- **Unbounded decompression/query/import limits:** allows trivial DoS/compression bombs; limits are mandatory.
- **Ignoring license/provenance:** risk of incompatible code/dependencies and compliance failure; policy and inventory required.

## Correctness implications

Authentication/authorization decisions are enforced server-side and covered by the authz matrix; cross-scope/tenant access is denied even with known IDs (INV-I2). PII stays confined and erasure is verifiable/idempotent across all representations plus vault key destruction (INV-I3). Consent/suppression at dispatch enforces INV-C4. Hash-chained audit detects tampering and records critical actions (INV-I4). OAuth state/configured URLs prevent CSRF/redirect/host-poisoning vulnerabilities. Limits fail loudly before exhausting memory/disk/connections (INV-R1/R4). Least-privilege roles/RLS limit blast radius if an application path is compromised.

## Performance implications

Password/API-key hashing, token encryption, audit chain appends and signature verification add bounded CPU/DB work; auth caches must respect revocation/short TTLs without weakening checks. RLS/tenant predicates and least-privilege checks add query overhead in shared mode (measure if approved). Audit hash-chain serialization must avoid becoming an ingest bottleneck by auditing only security-relevant mutations and using efficient ordering; concurrency tests ensure correctness. Strict limits/cancellation prevent resource exhaustion but may reject/throttle abusive or oversized workloads. Key rotation/re-encryption is a background cost. No security overhead numbers are assumed.

## Storage implications

Vault ciphertext/keys, key-destruction ledger, audit chain, OAuth connection secrets, invitations/API-key hashes and consent history consume storage and need retention/backup policies (OQ-02/OQ-18/OQ-19). Audit/erasure evidence must survive subject deletion as required but avoid retaining unnecessary PII. Erasure rewrites/deletes blocks/search/projection/export data; backups follow key-destruction policy. Secrets are not stored in plaintext in PostgreSQL; optional KMS stores wrapped keys externally only when enabled. Logs/metrics/traces require redaction and retention limits.

## Operational implications

Operators configure public base URL, TLS/cookies, OIDC/WebAuthn, key material/rotation, encryption/KMS (optional), database roles/grants, RLS mode, limits and license policy; startup validates security-critical configuration and fails closed if absent. Monitoring/alerts cover auth failures/rate limits, audit verification, OAuth state/callback failures, webhook signature failures, erasure/key-destruction status, compression/query limit hits and dependency advisories. Runbooks cover incident response, secret/key rotation, OAuth connection revocation, audit tampering and emergency erasure. Backup/restore preserves vault keys/audit or accounts for key destruction policy. Role separation in deployment must be documented for managed PostgreSQL where role creation/permissions differ.

## Migration implications

Preserve existing auth/session/API-key/role/OIDC/WebAuthn/invitation behavior and dashboard flows; changes are hardening behind compatible validation. Existing hashed keys/secrets stay valid; configured public URL may require operator input on upgrade, with explicit failure rather than silent host-header fallback in production. OAuth connections created under the old state behavior may need reconnection depending on callback/state rollout; document and support transition. Apply single-use state and configured URL checks to new flows, test callback/provider parity (ADR-013/022). Split DB roles/grants in a staged migration while keeping a temporary admin role for migration, then remove; shared-mode `tenant_id`/RLS only if ADR-019 approved. Extend erasure to blocks/search/projections as those subsystems roll out, with dual-run/completeness tests before legacy erasure removal. Dependency/license audit accompanies new crates.

## Risks

- **R-06:** erasure missing new derived representations/remote actions; lifecycle registry, completeness tests, policy.
- **R-14:** compression bombs/query/connection exhaustion; strict limits, cancellation, fuzzing.
- **R-21:** incompatible license/copied code from research; source/license policy and review.
- **R-22:** provider/OAuth/security regressions during integration consolidation; adapter contract tests and security review.
- **R-13:** shared multi-tenant isolation requires RLS/tenant model; owner decision ADR-019.
- **R-20:** compliance/key-retention/erasure SLA decisions unresolved (OQ-18/OQ-19).
- **Operational risk:** misconfigured public URL, DB roles/grants, missing secret rotation or audit chain contention.

## Reversal strategy

Security hardening is largely additive behind explicit config and tests; compatibility modes can keep old auth/provider flows only with documented risk acceptance during rollout, never as silent production fallback for URL/state checks. Database role separation can be staged/reverted by restoring a previous role configuration while retaining schema/backups; least-privilege roles should not be abandoned. Public URL configuration requires correct operator input; rollback to host-header derivation is not an acceptable security rollback. Erasure/key destruction is irreversible by design; reversal relies on backup/key policy (OQ-18). If a new limit causes false rejections, tune it within bounded limits rather than disabling bounds. Audit logs are append-only; rollback does not delete evidence.

## Remaining uncertainty / open questions

- **OQ-18:** erasure completion SLA and backup key-destruction policy.
- **OQ-19:** audit/delivery ledger retention and compliance requirements.
- **OQ-01 / ADR-019:** shared multi-tenant RLS/role model.
- Exact compliance framework(s), data residency, retention, export/DSAR and breach-notification obligations.
- Whether HSM/external KMS or enterprise SSO features are required for specific tiers; optional integrations only.
- Database role/privilege strategy under managed PostgreSQL providers and connection poolers.
- Security review/pen-test scope before production cutover.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §16, §18
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C4, INV-I2, INV-I3, INV-I4, INV-R1, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-020
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-06, R-13, R-14, R-20, R-21, R-22
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-01, OQ-18, OQ-19
- Related ADRs: [ADR-001](ADR-001-postgresql-sole-durable-substrate.md), [ADR-013](ADR-013-unified-side-effect-ledger.md), [ADR-017](ADR-017-single-migration-chain.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md), [ADR-019](ADR-019-tenant-model.md)
- Specifications: `docs/engineering/specifications/security-model.md`, `specifications/failure-model.md`, `specifications/customer-erasure.md`, `specifications/retention.md`
- Operator/product docs: `docs/backend-consent.md`, `docs/run-existing-postgres.md`
- Archived evidence: `docs/archive/engineering-research/cards/CARD-010-security-audit-erasure.md`, `docs/archive/engineering-research/audit/PRODUCT-ARCHITECTURE-REVIEW.md`
