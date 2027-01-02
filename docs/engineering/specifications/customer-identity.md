# Customer identity specification

Status: **Recommended**; preserves current identity semantics verified in repo and
extends them with a stable UUIDv7 `CustomerId`, incremental projections, and explicit
cross-subsystem contracts.
Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §10, [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md)
INV-I1..I4, [customer-erasure.md](customer-erasure.md), [segmentation-engine.md](segmentation-engine.md),
[workflow-engine.md](workflow-engine.md), [analytics-engine.md](analytics-engine.md),
[integration-engine.md](integration-engine.md), ADR-019, ADR-020.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and source of truth

- Own canonical customer profiles, identifier graph, merge/unmerge provenance, consent
  and suppression history, and the PII vault.
- Own deterministic identity resolution used by ingestion (`crates/engine/src/identity/`
  [V]); emit identity change outbox events for downstream projections and journey execution.
- **Not** the source of truth for events, segment membership, journey runs or delivery
  rows; those reference customer IDs and follow the effects in §6.

| Data | Owner | Source of truth | Rebuildable? |
| --- | --- | --- | --- |
| Customer profile + attributes | identity | `identity.profiles` | no |
| Identifier → customer mapping | identity | `identity.identifiers` | no |
| Merge/unmerge/quarantine ledger | identity | `identity.merge_log` | no |
| Consent history | identity | `identity.consents` (append-only) | no |
| Suppression history | identity/delivery | `delivery.suppressions` (hash-keyed) | no |
| Encrypted PII | identity/security | `identity.pii_vault` | no |
| Customer projections/features | analytics/identity consumer | `identity.customer_features` | yes (rebuild from log/blocks) |

## 2. Customer ID and identifier model

### 2.1 Stable internal ID

- Target canonical id is `CustomerId(Uuid)` generated as **UUIDv7** (time-ordered) for new
  profiles and all new internal APIs. `Profiles.user_id` in legacy schema is `text`
  (1..=128, no whitespace) [V]; existing ids are carried forward unchanged as valid
  `CustomerId`s (mapped to a UUID namespace/alias table where a true UUID is needed) so
  event rows and API contracts do not break during migration. New profiles generate UUIDv7.
- The internal id is opaque and stable across attribute updates, merges (source becomes
  `merged`, target remains canonical) and unmerge (source becomes active again). External
  ids, email/phone hashes, anonymous ids and device ids are identifiers, never canonical ids.

```rust
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct CustomerId(Uuid);           // UUIDv7 for new profiles; Display as canonical string
pub enum IdentKind { Email, Phone, AnonymousId, ExternalId, DeviceId }
pub struct Identifier { pub kind: IdentKind, pub value: String, pub expires_at: Option<DateTime<Utc>> }
```

### 2.2 Identifiers table (existing, preserved)

`schema`: `identity.identifiers` with PK `(identifier_type, value)` [V].

- `email`: value = 64-hex `HMAC-SHA-256(PII_HASH_KEY, "email|" || normalized_email)` [V].
- `phone`: value = 64-hex `HMAC-SHA-256(PII_HASH_KEY, "phone|" || normalized_e164_phone)` [V].
- `anonymous_id` / `external_id` / `device_id`: opaque strings. `anonymous_id` has
  `expires_at = now() + 30 days`, refreshed on every use; expiry sweep deletes expired rows
  and marks the profile dirty [V]. `expires_at` is only valid for anonymous ids [V].
- A value maps to exactly one profile; conflicts are never auto-merged (§4.3).
- Raw email/phone never stored in `identifiers` or `profiles`; only keyed hashes [V].
- Blocked/placeholder values (e.g. `test@example.com`) are rejected on input [V].

## 3. Resolution order and algorithm

Inputs: `IdentityKeys` (PII hash key, master key, KDL pool), identifier inputs (one or
more), optional attribute updates, vault fields, trigger (`identify|alias|merge_api|system`)
[V]. Runs **inside the ingestion/API transaction** with no side-effect commit before
commit (acknowledged = committed, INV-D1).

Deterministic algorithm (preserves `resolution.rs` [V]):

1. **Normalize/prepare** every input (lowercase/trim email, E.164 phone, keyed hashes,
   reject blocked/invalid).
2. **Lookup owners** for each identifier. Expired anonymous ids are deleted and treated as
   unowned; identifiers whose owner profile is `erased` are deleted and treated as
   unowned. Follow `merged_into` chains (cycle guard, max 100 hops [V]) to canonical owners.
3. **Distinct owner set:**
   - `0` → create new profile (UUIDv7). Remember `created_here` to resolve insert races.
   - `1` → canonical = owner.
   - `>1` → choose **target** by deterministic priority:
     `external_id (0) > email (1) > phone (2) > anonymous_id (3) > device_id (4)`,
     tie-break oldest `created_at`, then lexicographically smallest id [V].
     Every non-target owner must be **anonymous-only** (its identifiers are all
     `anonymous_id`/`device_id`, non-empty) to allow automatic merge. If any non-target has
     a durable identifier, **do not merge**: choose the highest-priority owner as own,
     write `merge_log(action='quarantine', status='open', source=own, target=conflict,
     provenance={"reason":"identifier_conflict"})` and return `quarantined=true` [V].
4. **Attach identifiers** not owned yet to canonical; refresh anonymous expiry on every
   use. Owned-elsewhere rows: if this transaction created a fresh shell profile and lost a
   concurrent race, merge the shell into the real owner (race fix [V]); pre-existing
   profiles quarantine instead of merging [V].
5. **Set hashes/vault** only for identifiers actually attached to canonical; apply
   attribute updates (merge keys) and vault fields; `touch_profile` (last_seen) [V].
6. **Emit** identity outbox events (`customer.resolved`, `identity.identifier_attached`,
   `identity.quarantine_recorded`) in the same transaction, and mark dirty users for
   affected segments (`segmentation-engine.md`).

Concurrency/locking: profile rows locked `FOR UPDATE` in deterministic `ORDER BY user_id`
[V]; `segments::lock_privacy_exclusive` privacy gate acquired before profile locks for
merge/unmerge/static capture [V]; identifier uniqueness enforced by PK so concurrent
attaches serialize via unique violation/re-check.

## 4. Merge, merge_log and audit

### 4.1 Deterministic merge (`execute_merge`, existing [V] + extensions)

Inside one transaction:

1. Acquire privacy-exclusive gate; lock source and target profiles `FOR UPDATE` in
   sorted order.
2. Validate both profiles exist, are not `erased`, and are not already `merged`; source ≠
   target.
3. Snapshot `source_before`/`target_before` (no raw PII — only ids, hashes hex, pii_ref,
   attributes, status, timestamps) [V].
4. Move all identifiers source→target; target attributes win, source-only keys copied,
   conflicting keys recorded in provenance (`attribute_conflicts`) [V].
5. Set target email/phone hash from source where present; mark source `status='merged',
   merged_into=target`; touch target.
6. Append `identity.merge_log(action='merge', status='applied', trigger_type,
   identifier_type/value, before/after snapshots, provenance{moved_identifiers,
   copied_attributes, attribute_conflicts, reason})` [V].
7. When actor present, append `app.audit_log('profile.merged', …)` in the same
   transaction (INV-I4) [V].
8. Apply identity-move effects (§6) and enqueue downstream outbox events/dirty users in
   the same transaction [V currently enqueues source+target dirty rows].

Merge is **idempotent at the API boundary** via `app.idempotency_keys`; repeated calls
against an already-merged source return a conflict, not a second move. Determinism: same
state + same request → same target/snapshots/provenance.

### 4.2 Quarantine

Conflicts are recorded as `identity.merge_log(action='quarantine', status='open')` and
never auto-merged [V]. Operators resolve via an explicit disposition endpoint:
`dismiss` (keep current ownership; record resolution provenance) or `resolve_merge`
(explicit merge API with actor/reason). Quarantine rows are audited and queryable by
`(created_at DESC)` partial index [V].

### 4.3 Unmerge semantics

Preserve existing contract [V]:

- Only an `applied` merge row can be unmerged; **latest applied merge only** for that
  pair; **within 30 days** of merge creation (`UnmergeWindowExpired`,
  `UnmergeNotLatest`) [V].
- Acquire privacy gate + lock profiles sorted; reject if either profile `erased` [V].
- Move back **exactly** identifiers recorded in the merge provenance (`moved_identifiers`)
  to source; restore source profile from `source_before` snapshot (attributes/hashes/
  pii_ref) [V].
- Restore target attributes by removing keys equal to `target_after` and re-applying
  `target_before`, preserving later target edits [V].
- Mark original merge `reverted` with actor; append `merge_log(action='unmerge', status=
  'applied', reverts_merge_id=original)` with before/after snapshots + restored
  identifiers; append audit `profile.unmerged` [V].
- Static segment memberships restore via provenance (§6). Events are **not** rewritten:
  history attributed to the merged target during the merge window stays on the target
  (documented limitation, matches current behavior of immutable event rows [V]).
  Downstream projections are corrected by outbox events and/or rebuild.

## 5. Effects on other subsystems

| Data | Effect of merge / unmerge | Mechanism |
| --- | --- | --- |
| Events | Historical rows keep their original `user_id`; reads resolve the merge group via `merge_log` so merged history appears under the canonical profile [V]. New events attach canonical. | read-side merge-group resolution; no rewrite except erasure |
| Consents | Append-only rows stay on their original `user_id`; effective consent for a customer = latest row per `(channel,purpose)` across the merge group ordered by `(occurred_at DESC, recorded_at DESC, consent_id DESC)` [V ordering]. Unmerge naturally restores separate consent histories. No mutation of history. | effective-consent view/query joins merge group |
| Suppressions | Recipient-hash keyed (`(channel, recipient_hash)`) [V]; merge/unmerge changes contact hashes on the canonical profile, so dispatch-time suppression lookup uses the resolved recipient hash; suppression rows never keyed by `user_id`. | unchanged table; identity projection updates contact hashes |
| Segment membership (dynamic) | Mark source and target dirty (`reason='profile'`); re-evaluate both canonical/active ids; source merged profile leaves dynamic membership [V]. | `segment_dirty_users` upsert in merge/unmerge tx [V] |
| Static memberships / snapshots / CSV provenance | Move membership source→canonical, record `segment_identity_moves(segment_id, original_user_id, canonical_user_id, target_preexisting, provenance fields)`; if target already a member keep it; on unmerge restore original membership and remove target membership only when not pre-existing and no other moved source remains [V semantics]. Provenance survives source definition deletion (no FK) [V]. | transactional service implementing existing trigger semantics (trigger retained until parity) |
| Journeys | Open active runs/waiters/signals: if target has no active run of the same journey, re-point source's open run to target and record move in history/provenance; if target already has one, cancel source's run with `end_reason='identity_merged'`. Waiters/signals follow the run. Unmerge does not recreate cancelled runs (documented). | identity outbox + `JourneyRuntimeAdapter` over `journeys.*` |
| Customer projections/features | Recomputed for affected ids from canonical log/blocks; never a second source of truth; subject-keyed rows follow canonical customer and obsolete moved rows are removed/rebuilt. | outbox consumer, idempotent upsert keyed `(customer_id, feature, bucket)` |
| Analytics | Queries resolve merge group so aggregates count merged history once; projections with subject keys keyed by canonical id, rebuilt on identity event. | merge-group view + projection rebuild |
| Search | Profile segment doc for source retires; canonical doc refreshed (and history search resolves group). | search builder consumer |
| Delivery | New sends use canonical customer; existing ledger rows retain historical `user_id`; eligibility/consent resolves merge group at dispatch. | dispatch gate (`integration-engine.md`) |
| Erasure | Deletion request records `related_user_ids` merge group at request time [V]; saga covers all ids. | `customer-erasure.md` |

## 6. Customer projections (derived, rebuildable)

```sql
CREATE TABLE identity.customer_features (
    customer_id   text NOT NULL,
    feature_key   text NOT NULL CHECK (char_length(feature_key) BETWEEN 1 AND 128),
    value         jsonb NOT NULL,
    computed_at   timestamptz NOT NULL DEFAULT now(),
    source_watermark timestamptz,        -- canonical coverage that produced this value
    PRIMARY KEY (customer_id, feature_key)
);
CREATE INDEX customer_features_updated_idx ON identity.customer_features (computed_at);
```

- Examples: last-seen, first-seen, order stats, event-type counters, computed at ingest
  (from event) or from blocks; every value carries coverage metadata and is rebuildable.
- Maintained asynchronously from outbox `identity.*` and event dirty keys; idempotent
  upsert; consumers never read half-rebuilt state (version/watermark check or rebuild
  flip). Projections are never consulted for consent/suppression or billing correctness.
- Erasure deletes/rebuilds rows for the erased ids; retention respects `retention_days`.

## 7. Consent and suppression (authoritative history)

- `identity.consents` is append-only: no updates/deletes except erasure [V]. Effective
  consent per `(user_id, channel, purpose)` is the latest row by
  `(occurred_at DESC, recorded_at DESC, consent_id DESC)`; indexed by
  `consents_latest_idx` [V]. Channels constrained (`email|sms|webhook` in schema [V];
  target vocabulary extends to `push|in_app` used by rules/policy — migration note).
- Dispatch-time check always reads current effective consent (merge-group aware) and
  suppression by contact hash (INV-C4, `integration-engine.md`); never from projections.
- Suppression rows are retained indefinitely including `reason='erasure'` so re-import
  cannot resurrect sends; hash-only no PII [V].
- Consent/suppression writes append audit entries where actor-driven; erasure removes
  subject consent rows in the saga [V].

## 8. PII vault and security contract

- Per-subject AES-256-GCM vault row: one DEK per user wrapped by external/env master key
  (`wrap_key_id`, `key_version`), 12-byte nonce, 16-byte tag; `profiles.pii_ref` references
  `pii_vault.key_id`; master key never in DB/backups [V].
- **Crypto-shredding destruction:** null `wrapped_dek`, `ciphertext`, `nonce`, `auth_tag`,
  set `destroyed_at` + `destroyed_by_request_id`, and append `identity.key_destruction_ledger`
  (`UNIQUE(key_id)`) in the ledger database which **must live outside the backup set**
  (`OPENENGAGE_KDL_DSN`) and be replayed on restore before serving traffic [V].
- Reads fail closed once destroyed; decryption errors never log plaintext or key material;
  secrets zeroized after use; vault access authorized and audited. Key rotation supports
  rewrap under new master key via `wrap_key_id`/`key_version`.
- Erasure invokes key destruction and block/search rewriting, records evidence, is
  idempotent/resumable (`customer-erasure.md`). Backups become unreadable for destroyed
  keys even before backup expiry.
- PII never enters event properties, merge_log snapshots, delivery payloads, logs or
  search segments (INV-I3) [V policy and code paths].

## 9. Tenant isolation

Default deployment is one organization per database; identity tables are deployment-scoped
[V]. Optional shared multi-tenant mode (ADR-019) adds `tenant_id` on every identity table,
composite keys include it, and repository/application guards + RLS ensure cross-tenant
identifier lookups cannot occur (INV-I2). `identity.identifier` lookups are tenant-scoped
before value equality; hash key derivation includes tenant domain separation in shared
mode. Implementation is optional/pending owner approval (OQ-01).

## 10. Interfaces, transactions, failure behaviour

```rust
pub trait IdentityService: Send + Sync {
    async fn resolve(&self, conn: &mut PgConnection, keys: &IdentityKeys, input: ResolveInput)
        -> Result<Resolution, IdentityError>;
    async fn merge(&self, conn: &mut PgConnection, req: MergeRequest, actor: Option<&str>)
        -> Result<MergeOutcome, IdentityError>;
    async fn unmerge(&self, conn: &mut PgConnection, merge_id: Uuid, actor: Option<&str>, reason: Option<&str>)
        -> Result<UnmergeOutcome, IdentityError>;
    async fn effective_consent(&self, conn: &mut PgConnection, customer: &CustomerId, channel: &str, purpose: &str)
        -> Result<Option<ConsentStatus>, IdentityError>;
    async fn merge_group(&self, conn: &mut PgConnection, customer: &CustomerId)
        -> Result<Vec<CustomerId>, IdentityError>;
}
```

- **Transaction boundaries:** resolution/merge/unmerge are single PostgreSQL transactions
  including identifier moves, profile updates, merge_log, audit, dirty-user marks and
  outbox writes. External calls never occur inside these transactions.
- **Ordering/locking:** privacy gate → profiles locked in sorted id order → identifier PK
  constraints handle races. Deadlocks avoided by consistent order; retries on serialization
  failure use the caller's idempotency key.
- **Failure/retry:** any statement failure rolls back the entire identity change (no
  partial merge). Outbox consumers are at-least-once + idempotent; projection rebuild is
  idempotent. Quarantine prevents silent auto-merge on conflict. Unmerge errors are
  explicit (`MergeNotFound`, `UnmergeNotLatest`, `UnmergeWindowExpired`, `UserErased` [V]).

## 11. Observability and testing

Metrics: `identity_resolutions_total{outcome}`, `identity_merges_total{trigger}`,
`identity_quarantines_open`, `identity_unmerges_total`, `identity_projection_lag_seconds`,
`identity_merge_group_depth`, `pii_vault_destructions_total`,
`key_destruction_ledger_pending_replay`. Audit chain verification covers merge/unmerge and
key destruction (INV-I4).

Tests:

- **Property tests:** resolution is deterministic for any identifier permutation;
  merge/unmerge returns to equivalent identifier ownership; no identifier is lost or
  duplicated; anonymous-only auto-merge never merges two durable owners; merge target
  selection order holds (priority, created_at, id).
- **Scenario corpus:** existing identity tests [V] extended for merge group consent,
  static membership move/restore, target pre-existing membership, unmerge after later
  target edits, quarantine dismissal/resolution, concurrent merge race (one wins, other
  conflicts without partial state), expired anonymous id reattach.
- **Erasure:** canary scans confirm no readable PII in profiles/identifiers/vault/blocks/
  search/exports after completion; crash mid-saga resumes; double complete idempotent;
  key destruction ledger replay on restore blocks old ciphertext.
- **Isolation:** shared-mode cross-tenant resolution/lookup matrix (when enabled).
- **Projection parity:** incremental customer features == rebuild from blocks.

## 12. Dependencies, limitations, acceptance criteria

Depends on: event ingestion transaction (`ingestion-engine.md`), event blocks
(`storage-engine.md`), outbox (`streaming-engine.md`), segmentation dirty queue,
journey runtime, erasure saga, analytics projections.

Limitations: unmerge window 30 days and latest-only [V]; event history is not repartitioned
on merge/unmerge (reads resolve groups); auto-merge limited to anonymous-only conflicting
owners; shared multi-tenant mode optional (ADR-019); suppression keyed by contact hash so
contact-less channels rely on consent/user-level rules.

Acceptance criteria:

1. Stable UUIDv7 `CustomerId` for new customers with legacy `user_id` compatibility;
   external identifiers map uniquely via `identity.identifiers`.
2. Resolution, merge, unmerge, quarantine match existing invariants [V] and pass property
   and scenario tests; merges are deterministic, single-transaction, audited, and never
   auto-merge durable identifier conflicts.
3. Merge log snapshots contain no raw PII; unmerge restores identifiers, snapshots and
   static membership provenance per §4.3/§5.
4. Effects on events, consents, suppressions, segments, journeys, projections and
   delivery are implemented via the contracts in §5 with tests for merge/unmerge.
5. Consent/suppression remain append-only authoritative history; effective lookup is
   merge-group aware and indexed; projections never used for eligibility.
6. PII vault AES-256-GCM per-subject key, key destruction ledger outside backup set,
   erasure idempotent/resumable with canary evidence and remote-action reporting hooks.
7. Cross-subsystem projection/outbox consumers are idempotent and rebuildable; lag and
   quarantine depth observable.
