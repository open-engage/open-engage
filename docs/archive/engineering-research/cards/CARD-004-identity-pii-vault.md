# CARD-004 — Identity resolution, merge/unmerge & PII vault

## Header

| Field | Value |
|---|---|
| ID | CARD-004 |
| Title | Identity resolution, merge/unmerge & PII vault |
| Priority | P0 |
| Target packages | `crates/domain`, `crates/storage`, `crates/engine` |
| Depends on | CARD-002, CARD-010 |
| Status | READY |

## Outcome

Deterministic identity only: one `user_id` (`usr_<32hex>`) per profile,
identifiers unique per `(identifier_type,value)`, 30-day `anonymous_id`
association, merge dry-run+audit, scoped unmerge, conflict quarantine (never
auto-merge on shared identifiers), PII only in `identity.pii_vault` under a
per-user DEK wrapped by env/external master key. Out of scope: probabilistic/
fuzzy matching, resurrecting erased profiles.

## Contracts

- Tables: `identity.profiles(user_id,pii_ref,email_hash,phone_hash,attributes,
  status active|merged|erased,merged_into,erased_at,…)` (no raw PII, no tenant
  column), `identity.identifiers(identifier_type email|phone|anonymous_id|
  external_id|device_id, value, user_id, expires_at[anon-only])` PK
  `(identifier_type,value)`; email/phone values = 64-hex HMAC-SHA256
  (`PII_HASH_KEY`, `type|normalized` — tenant segment removed vs current 02, §14
  06); `identity.merge_log(action merge|unmerge|quarantine, status
  applied|reverted|open|resolved|dismissed, trigger_type
  identify|alias|merge_api|system, before/after WITHOUT raw PII)`;
  `identity.pii_vault` AES-256-GCM (nonce 12B, tag 16B), destroy nulls
  `wrapped_dek/ciphertext/nonce/auth_tag` + sets `destroyed_at`.
- `POST /v1/profiles/merge {target_user_id,source_user_id,dry_run?,reason?}`
  scope `admin` → 200 MergeResult (`dry_run:true` → `merge_id:null`, moved
  counts, **zero writes**). Errors: 404 `profile_not_found`, 409 `merge_conflict`,
  410 `user_erased`.
- `POST /v1/profiles/merges/{merge_id}/unmerge` scope `admin` → 200
  `{merge_id,unmerged:true,surviving_user_id,restored_user_id,unmerged_at}`;
  only **latest** deterministic merge, ≤30d, refuses erased (410); else 409
  `unmerge_not_latest` / `unmerge_window_expired`; unknown 404 `merge_not_found`;
  double 409 `merge_conflict`. Does not reverse sends/uploads.
- `POST /v1/profiles/{user_id}/suppress {channel?,reason}` scope `admin`:
  reason ∈ `bounce|complaint|unsubscribe|manual|erasure|twilio_opt_out|invalid`.
- `GET /v1/profiles/{user_id}` scope `read` (masked PII) / `admin` +
  `?include_pii=true` (decrypted, audit `profile.pii.read_unmasked`, response
  `pii_unmasked:true`); erased→410 `user_erased`; unknown→404.
- Blocked identifiers (empty, `unknown, anonymous, null, n/a, test@example…`)
  → 422 `identifier_blocked`, zero rows. `identify`/`alias` write 0 event rows,
  upsert profile + dirty-user (ownership of ingest tx: CARD-003).

## Edge Cases & Failure Modes

- Shared email/phone claim → quarantine row `action=quarantine,status=open`,
  claimant response `quarantined:true`, no merge, events stay separate.
- Anonymous association expiry: sweep deletes expired anon identifier, marks
  dirty `absence_sweep`; later same anonId → new profile.
- Erased identifier re-ingested → new profile + new DEK; erasure suppression
  (CARD-010) still blocks sends. Merge/unmerge touching erased → 410.
- Concurrent identify+track races: exactly one canonical profile (CONC-021).

## Security & Privacy Controls

- Plaintext email/phone **never** in profiles/identifiers/events/merge_log/
  audit/logs (INT-026 dump grep == 0).
- DEK wrapped by env/external master key never in DB/backups; per-user keys
  independent (SEC-016); KDL enforced on every decrypt (CARD-010).

## Mandatory Real Tests

API-029, INT-020, INT-021, INT-022, INT-023, INT-024, INT-025, INT-026,
INT-027, INT-028, INT-029, CONC-003, CONC-016, CONC-021, SEC-009, SEC-016.

## Definition of Done (DoD)

- [ ] INT-022 dry-run writes nothing; real merge moved-counts exact.
- [ ] INT-025 unmerge chain/age/erased refusals all exact codes.
- [ ] INT-026 `pg_dump` canary grep == 0; include_pii gating+audit proven.
- [ ] CONC-021 race: one survivor, zero cross-visible events, zero 5xx.
- [ ] All Mandatory Real Tests pass in CI `integration`+`chaos`, linked.
