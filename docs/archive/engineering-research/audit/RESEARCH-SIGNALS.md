# Signals research: events, identities, attributes, governance

Scope read-only comparison of Open-Engage against Segment, Customer.io and Amplitude
first-party documentation, plus local inspection of ingestion, identity, privacy,
catalog and indexing. **PostgreSQL stays the only infrastructure** (single Rust process +
PostgreSQL 18; `README.md:7`). Labels: **[Doc]** = vendor-documented behaviour,
**[Local]** = observed in this repo (path/symbol), **Inference** = my reading of
consequences, **Recommendation** = proposed change (not implemented).

## 1. Comparison

| Area | Segment | Customer.io | Amplitude | Open-Engage [Local] |
|---|---|---|---|---|
| Tracking plan / catalog | Plan is the spec for events, properties, traits; per-event + common JSON Schema; violations on mismatch; unplanned/invalid events can be blocked or properties omitted per source config; event versioning via `context.protocols.event_version` (missing/invalid → oldest version) [Segment Tracking Plan](https://www.twilio.com/docs/segment/protocols/tracking-plan/create), [Schema Configuration](https://www.twilio.com/docs/segment/protocols/enforce/schema-configuration) | No plan enforcement documented; a Data index lists attributes and recent events for discovery [Capture events and set up segments](https://docs.customer.io/get-started/segments-and-people-data) | Plan defines events/properties/sources before instrumentation; required-property miss → warning; unplanned events appear as "Unexpected" and can be added to plan or deleted/stopped [Create a tracking plan](https://amplitude.com/docs/data/create-tracking-plan) | `events.event_schemas` (one active/version, `mode permissive\|strict`) exists in DDL (`docs/specs/02-database-schema.sql:981`) and is read at ingest (`crates/storage/src/ingestion.rs:active_strict_schema`), but **no write/admin API for schemas was found in `apps/`** — registry is currently DB-manual. No observed-type catalog (distinct types/properties, first/last seen) found; dashboard `event_types` is destination subscription types, not a catalog (`crates/storage/src/delivery/model.rs:68`). |
| Ingest limits & dedupe | 32 KB/request, 500 KB/batch, 32 KB/event, 2,500 events/batch; dedupe on `messageId` (<100 chars), sliding window ≥24h [HTTP API](https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/http-api), [Duplicate data](https://www.twilio.com/docs/segment/guides/duplicate-data) | — | — | Same caps: `SINGLE_MAX_BYTES=32768`, `BATCH_MAX_BYTES=512000`, `BATCH_MAX_EVENTS=2500`, `MESSAGE_ID_MAX_CHARS=100` (`crates/engine/src/ingestion/types.rs:3-6`); dedupe-first in one tx (`process_record`, `crates/engine/src/ingestion/records.rs:128`), 24h `ingest_dedupe` PK + partial unique on `message_id` (DDL:960). Batch chunks of 250/tx with per-record savepoints (`crates/engine/src/ingestion.rs:5`). |
| Identity & merge | ExternalIDs promoted from `userId`, `traits.email`, device IDs, custom `context.externalIds`; per-type **limit, priority, blocked values**; identifiers case-insensitive; merge protection demotes lower-priority IDs instead of wrong-merging [Identity Resolution Settings](https://www.twilio.com/docs/segment/unify/identity-resolution/identity-resolution-settings) | Identifiers are workspace-configured (`id`/`email`/`phone`); immutable system `cio_id`; `anonymous_id` links pre-identify activity [Add or update people](https://docs.customer.io/identifying-people), [Reserved attributes](https://docs.customer.io/messaging/people/reserved-attributes) | Device ID + optional stable User ID + Amplitude ID merged at login; merge can overwrite first-touch user properties [Amplitude ID assignment](https://amplitude.com/docs/data/sources/amplitude-id-assignment) | Deterministic only. Priority external>email>phone>anonymous>device (`IdentKind::priority`, `crates/engine/src/identity/model.rs:94`); hardcoded blocked values (`BLOCKED_VALUES:51`). `resolve()` auto-merges **only when every non-target owner holds anonymous/device IDs only**; otherwise quarantine row, never auto-merge (`crates/engine/src/identity/resolution.rs:110-166`). No per-type value-limit config; no case-folding for external/anonymous IDs (email lowercased in `normalize_email:213`). |
| Attributes / traits | Identify traits update profile; trait `null` overwrites to NULL [Profiles Sync](https://www.twilio.com/docs/segment/unify/profiles-sync/tables) | Attributes = known facts (current state); events = point-in-time actions [Events](https://docs.customer.io/messaging/people/events) | User properties apply to subsequent events until changed; event properties are per-event [User/event properties](https://amplitude.com/docs/data/user-properties-and-events) | Identify traits → `profiles.attributes` JSONB insert-overwrite incl. explicit `null` (`resolution.rs:321-332`); track/page/screen properties stay on the event row. **Group traits do not update the profile** — they are folded into event `properties.traits` (`records.rs:61-70`). `context` is not persisted; only its PII-classified keys are routed to the vault (`records.rs:182`). Profile attributes untyped JSONB (≤32 KB, DDL:460); segment eval compares raw JSON values (`eval_attribute`, `crates/engine/src/segments/evaluation.rs:81`). |
| Consent, suppression, erasure | — | Three distinct ops: delete (identifiers reusable), **GDPR suppression** (identifiers blocked workspace-wide, co-sent identifiers also suppressed; events for suppressed person dropped), email suppression (send-only). Consent records retained in exports after delete/suppress [Deleting users](https://docs.customer.io/messaging/people/manage/deleting-users) | Deletion removes data but **does not block future tracking**; same IDs in warehouse/source re-ingest on next sync unless also deleted [Implement privacy controls](https://amplitude.com/docs/data/privacy-and-consent-implementation/implement-privacy-controls) | Consent append-only, effective = latest by `(occurred_at, recorded_at, consent_id)` (DDL:648). Erasure is a 9-step saga ending in canary reads (`crates/engine/src/security/erasure.rs:execute_step`) with per-user DEK destruction + KDL (`crates/storage/src/security/kdl.rs`). **Deliberate divergence, test-pinned:** erased identifiers re-ingest as a *new* profile; only hash-only channel suppressions survive (`erased_identifier_reingests_as_new_profile_suppression_kept`, `crates/engine/src/ingestion/tests.rs:364`). Erasure-inserted suppressions block sends, not re-ingestion. |
| Retention | — | — | — | Raw events 30d default (7–90) via daily partition `DROP` (`crates/engine/src/security/retention.rs:94`, `crates/storage/src/security/retention.rs:rollup`); dedupe 1d; send_ledger/audit 365d. **Not wired:** `event_quarantine` has `expires_at` (DDL:1020) but no purge in `retention_delete_all`; anonymous identifiers expire lazily on next `resolve()` (`resolution.rs:42-47`) — no periodic sweep found despite `identifiers_anonymous_expiry_idx` (DDL:543). |

## 2. Gaps found locally (ranked)

- **P0 — Merged history invisible to segments.** `execute_merge` moves identifiers and
  copies source-only attributes but leaves events under the source `user_id`
  (`crates/engine/src/identity/merge.rs:114-142`; DDL:448). Segment window counts filter
  `user_id = canonical` only (`crates/storage/src/segments/evaluation.rs:106`), and merged
  profiles are excluded from candidates (`status='active'`). Inference: pre-merge anonymous
  events never count toward the canonical profile's rolling windows, preview, or journey
  event predicates — while profile reads *do* resolve the group
  (`merge_group`, `crates/storage/src/identity.rs:591`; `count_events_for_group:823`).
  Segment avoids this by mapping `segment_id → canonical_segment_id` recursively
  [Profiles Sync](https://www.twilio.com/docs/segment/unify/profiles-sync/tables).
- **P0 — DSAR export is single-user, not merge-group.** `build_dsar_bundle` queries one
  `user_id` throughout (`crates/engine/src/security/dsar.rs:189-243`;
  `dsar_events … WHERE user_id=$1`, `crates/storage/src/security/dsar.rs:170`). Inference:
  a DSAR for the canonical profile omits source-profile events/consents/sends. Erasure
  correctly expands `related_user_ids` (`erasure.rs:51-59`) — DSAR should too.
- **P1 — No catalog read model.** `event_schemas` is write-only-by-hand; there is no
  Segment-Source-Schema/Amplitude-"Unexpected" equivalent listing observed event types,
  property keys/types, volumes or last-seen. Strict-mode validation is also a **subset**
  JSON Schema (`validate_schema`, `crates/engine/src/ingestion/parsing.rs:299`: type/enum/
  const/min/max/length/items/required/additionalProperties; no `pattern`, `format`,
  combinators). Quarantine path still resolves/creates identity and consumes the dedupe
  slot before rejecting (`records.rs:110-243`) — Inference: retries of a fixed payload
  with the same `messageId` return `duplicate_event`, not a fresh validation.
- **P1 — PII stripping is top-level only.** `PII_KEYS` (10 keys) matched by lowercase exact
  key at the top level of traits/properties/context (`extract_pii`, `records.rs:16`).
  Inference: nested/array PII (`properties.user.email`, addresses in objects) persists in
  `events.properties` JSONB. Also, PII keys on *track* properties are routed into the
  profile vault (`records.rs:173-174`), which can overwrite canonical vault fields.
- **P1 — Retention completeness.** `event_quarantine` never purged (above); expired
  anonymous identifiers linger until re-encountered, so storage and the identifier count
  drift from the documented 30-day association (DDL:522). Events in `events_default`
  rely on `ensure_event_partitions` drain (`crates/engine/src/maintenance.rs:17`).
- **P2 — Identity limits/priority not configurable.** Segment exposes per-type limit +
  priority + blocked values per workspace [Identity Resolution Settings](https://www.twilio.com/docs/segment/unify/identity-resolution/identity-resolution-settings);
  Open-Engage hardcodes priority and blocks only 8 values. Shared-device `anonymous_id`
  accumulation is bounded only by 30-day expiry.
- **P2 — Group/context semantics thinner than Segment.** Group traits don't reach the
  profile; `context.traits`/device IDs aren't promoted to identifiers (Segment promotes
  `context.traits.email`, device IDs). Inference: Segment-shaped clients sending identity
  via context will fragment profiles here.

Observed strengths to keep: dedupe-first single-tx writes with per-record receipts
(`received == accepted+duplicates+rejected`, `docs/specs/01-api-contracts.md:602`);
quarantine-not-auto-merge; unmerge limited to latest merge ≤30d with snapshot restore
(`crates/engine/src/identity/unmerge.rs:32-46`); lease-fenced dirty queue
(`crates/storage/src/segments/dirty.rs:46`); bounded preview that reports
`count_exact=false` instead of extrapolating (`evaluation.rs:180`).

## 3. PostgreSQL-only evolution

### Invariants (testable in SQL, in priority order)

1. **I1 Receipt integrity:** batch `received = accepted + duplicates + rejected`; ack only post-commit.
2. **I2 Dedupe-first:** a duplicate `messageId` (24h) produces zero downstream rows (no event, signal, dirty, vault writes).
3. **I3 Identifier uniqueness:** PK `(identifier_type, value)`; canonical resolution follows `merged_into` chains (≤100 hops, `follow_merged_into`).
4. **I4 No silent merge:** any deterministic merge has a `merge_log` row with before/after snapshots; conflicts produce `quarantine/open`, never a merge.
5. **I5 Merge-group completeness:** for any canonical profile, segment counts, journey predicates, DSAR and profile reads cover `merge_group(canonical)` — *currently violated by segment counts and DSAR (P0 above)*.
6. **I6 PII confinement:** raw email/phone only in `identity.pii_vault`; `profiles`/`identifiers` hold 32-byte HMACs / 64-hex; `events.properties` holds no PII-classified keys at any depth.
7. **I7 Append-only events:** `events.events` rows change only via erasure delete or retention partition drop; `occurred_at` ∈ `[now−retention, now+300s]` at ingest (`parsing.rs:103-118`).
8. **I8 Consent effective state:** latest by `(occurred_at DESC, recorded_at DESC, consent_id DESC)` per `(user, channel, purpose)`; no consent row for erased profiles.
9. **I9 Segment membership currency:** membership row exists iff last evaluation matched current `rule_version`; removals delete the row (`apply_evaluations`, `crates/storage/src/segments/evaluation.rs:186`).
10. **I10 Erasure terminal state:** after saga completion, canary counts = 0 except erasure suppressions ≥1, vault unreadable, KDL row per destroyed `key_id` (`erasure.rs:318-362`).

### Changes (smallest first, all in-PostgreSQL)

1. **Close I5 for counting:** in `evaluation_inputs`, count events for `user_id = ANY(merge_group)` (recursive CTE per candidate batch, or a denormalized `canonical_user_id` maintained on the dirty path). No event rewrite needed; unmerge stays a pointer flip. Same group expansion in `build_dsar_bundle`.
2. **Wire the two missing purges:** batched delete of expired `event_quarantine` rows in `retention_delete_all`; periodic anonymous-identifier expiry sweep using `identifiers_anonymous_expiry_idx`, enqueueing affected users dirty (pattern: `enqueue_absence_sweep`).
3. **Catalog as tables + worker rollup:** `events.event_type_stats(event_type, day, events, profiles, first_seen_at, last_seen_at)` and `events.property_stats(event_type, property_path, json_type, day, count)` filled by the existing worker tick from the last day's partitions; expose read-only `GET /v1/events/catalog`. Add schema-registry write API on the existing table (`draft→active`, one-active index already enforces uniqueness). Keep default `permissive`; offer per-type `block|quarantine|omit-property` disposition mirroring Segment schema controls — as data, not new infra.
4. **Recursive PII scan at ingest:** walk `properties`/`traits`/`context` to bounded depth (≤32 already enforced) applying `PII_KEYS` (+classification column later); route to vault or drop, never persist. Add a CI assertion over seeded nested payloads.
5. **Decide erased-identifier semantics explicitly.** Either keep current test-pinned behaviour (document it as Amplitude-like) or add a hash-only ingest blocklist checked in `resolve()` before `insert_profile` (Customer.io GDPR-suppression-like), kept outside backups alongside KDL. Do not overload channel `suppressions` for this — it is recipient/channel-scoped.
6. **Configurable identity guardrails (later):** `app.limits` keys for per-type identifier value limits + extra blocked values, enforced in `resolve()` (demote-to-quarantine on breach), mirroring Segment's limit/priority model without externalizing priority ordering.

### Sizing (repo-documented estimates, not measured here)

- Profiles: 1M ≈ 1–4 GB (`docs/specs/02-schema-notes.md:316`).
- Events at 1,000 eps: 43–86 GB/day → **1.3–2.6 TB / 30 days**, plan 3.8–4.4 TB with backups/WAL (`02-schema-notes.md:449`). Exactly 3 B-tree indexes/partition is a hard budget (DDL:846) — **Inference:** a GIN index on `properties`/`attributes` would multiply this; measure before adding.
- Segment membership worst case scales as profiles × active segments (`02-schema-notes.md:344`).
- Rolling-window expiry latency is sweep-bound: absence sweep advances 50 profiles/tick (`crates/storage/src/segments/reconcile.rs:175`) → ~20,000 ticks for a full 1M pass (`docs/audit/RUNTIME-AND-DATA-FLOWS.md:27`). Freshness SLO 5s applies to event-driven updates, not expiry.

### Operational tests to add/run

1. Merge-then-count: anon profile with 3 `cart_item_added` (7d) merges into known profile → segment `gte 2` matches canonical (**fails today, P0**).
2. DSAR completeness: same fixture → export contains source-profile events/consents.
3. Shared-email conflict: two known profiles, same email on identify → second profile kept, `quarantine/open` row exists, no merge.
4. Unmerge: identifiers + attributes restored; events stay attributed per original `user_id` and counts follow I5 in both directions.
5. Dedupe: same non-UUID `messageId` retried in a later batch → `duplicates=1`, zero new events/signals; after dedupe expiry → accepted as new (documented window behaviour).
6. Nested PII: `properties.user.email` / `traits.address` → absent from `events.properties` and profile reads; vault contains routed value only if policy says so (**fails today, P1**).
7. Strict schema: invalid payload → quarantine row redacted, no event row; retry same `messageId` → explicit documented outcome (currently duplicate).
8. Erasure: canary all-zero + suppressions ≥1; re-ingest same identifiers → behaviour matches the P5 decision, asserted either way.
9. Retention: dry-run counts match `count(*)` per expiring partition; after purge, `events_default` empty and no partition older than cutoff; quarantine rows past `expires_at` = 0 (**fails today**); expired anonymous identifiers = 0 after sweep (**fails today**).
10. Index proof: `EXPLAIN` window count uses `events_type_user_occurred_idx`; preview on >500 profiles returns `count_exact=false`; segment of 501 profiles reconciles dirty→membership with lease fencing under concurrent claim.

## 4. Top priorities

1. **P0** Merge-group correctness for segment counts + DSAR (I5) — silent under-counting of merged users.
2. **P1** Catalog read model + schema-registry write path; decide strict-mode retry semantics.
3. **P1** Recursive PII confinement (I6) and the two missing retention purges.
4. **Decide** erased-identifier re-ingest policy (keep Amplitude-like or add GDPR-suppression blocklist) — currently implicit in a test.
5. **P2** Configurable identifier limits/blocked values; measured-before-GIN indexing.

## Caveats

- Research only: no code changed, no database executed; capacity/retention figures are
  repo-documented estimates (`docs/specs/02-schema-notes.md`, `README.md:93`), targets
  explicitly "still under validation".
- Vendor behaviour cited from official docs fetched 2026-12-29; plans/tiers differ
  (e.g. Segment Unify is Business+; Amplitude plan features vary) — verify before relying operationally.
- Local schema truth is `docs/specs/02-database-schema.sql` as embedded by
  `crates/migrators/src/lib.rs:8`, plus upgrade blocks there (e.g. consent channels
  extended to `push`/`in_app` at `lib.rs:92` beyond the base DDL check).
- "Not found" claims (catalog API, purges) are from grep over `crates/` + `apps/` at
  this revision, not from a running instance.
