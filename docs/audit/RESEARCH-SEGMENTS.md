# RESEARCH-SEGMENTS — Audience semantics vs Customer.io, Braze, Klaviyo

Date: 2026-12-29. Audience: Open-Engage segment engine + builder. Scope: event-property
filters, counts, windows, nesting, exclusions, freshness, usability. Infrastructure
constraint: PostgreSQL only — every recommendation below fits the existing stack.

Tags: **[Documented]** = vendor's own docs say it (linked inline). **[Inference]** = my
reading of documented behaviour. **[Local]** = verified in this repo (path/symbol).
**[Recommendation]** = proposal, not implemented. Vendor docs change; re-check before cloning semantics.

## 1. Comparison (documented behaviour)

| Dimension | Customer.io | Braze | Klaviyo | Open-Engage today [Local] |
|---|---|---|---|---|
| Event-property filters | Refine an event condition with event-data filters; nested JSON via dot/bracket notation, arrays match any item (`items[].type equals monitor`) [Documented](https://docs.customer.io/messaging/people/events/) | Opt-in per property ("Manage properties → Enable segmentation", default 20/workspace); logging starts only after enable; standard lookback ≤30 days [Documented](https://www.braze.com/docs/user_guide/data/activation/events/custom_events/custom_event_properties/) | Up to 10 filters per event condition, top-level properties only (nested `Extra`/`Items` detail not segmentable); text/number/boolean/list only — date operators on event properties unsupported [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847) | **None.** Event node is `{type,event,window,op,count}` only (`crates/engine/src/segments/rules.rs:214-257`); `events.events.properties` is stored at ingest but never read by the evaluator (`crates/storage/src/segments/evaluation.rs:94-108` filters on `type` only) |
| Count operators | Has/has-not performed, refined by "at least N times within last X days" pattern [Documented](https://docs.customer.io/messaging/people/events/) | More/less/exactly N times, lifetime and X-in-Y (0–50) [Documented](https://www.braze.com/docs/user_guide/data/activation/events/custom_events/) | At least once, zero times, equals, doesn't equal, at least, greater-than, less-than, at most [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847) | `gte`/`lte` only on the wire (`rules.rs:241-248`). Builder emulates `eq` as an AND pair (`model.ts:407-450,799-806`), costing 2 event predicates + 1 group node. No zero-times shortcut in the builder (`model.ts:631-637` rejects count 0 for gte/lte; expressible only as NOT gte 1) |
| Windows | Trailing "in last/within past X days", "ever"; older events still logged for segmentation even when hidden from profile activity [Documented](https://docs.customer.io/messaging/people/events/) | X-in-Y uses **calendar** UTC days (window = Y·24h to (Y+1)·24h depending on evaluation time); relative-date filters up to 100 years; property filters ≤30d standard, ≤2y via Segment Extensions [Documented](https://www.braze.com/docs/user_guide/audience/segments/creating_a_segment/) | Over all time, in-last, between relative dates ("30–90 days ago"), before/after/between absolute dates; UTC; boundary inclusivity differs per operator and differs segments-vs-flows [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847) | Single trailing rolling window `(now−window, now]` on `statement_timestamp()` (`storage/.../evaluation.rs:100-107`), `PT1S`–`P90D`, no offset/absolute/all-time forms (`rules.rs:232-240`) |
| Nesting / logic | Top-level All/At-least-one plus nestable Groups, each group with its own join; drag to rearrange [Documented](https://docs.customer.io/messaging/segmentation/data-driven-segments) | Filter groups: uniform operator inside a group, uniform operator between groups → `(A AND B) OR (D AND E)` shapes, not arbitrary trees [Documented](https://www.braze.com/docs/user_guide/audience/segments/creating_a_segment/) | Flat conditions; OR-joined conditions form a group (parenthesised), groups joined by AND [Documented](https://help.klaviyo.com/hc/en-us/articles/360036534631) | Arbitrary `and`/`or`/`not` tree, depth ≤8, nodes ≤100, ≤20/group (`rules.rs:96-350`) — **more expressive than all three**, at the cost of harder UI |
| Exclusions & segment references | Segment condition IN/NOT IN another segment (snapshot segments allowed); a segment already referenced elsewhere cannot itself gain segment conditions (depth/cycle guard) [Documented](https://docs.customer.io/messaging/segmentation/data-driven-segments) | First-class exclusion groups (`AND NOT`, override inclusions); Segment Membership filter exists but a segment using it cannot be nested into another (cycle guard) [Documented](https://www.braze.com/docs/user_guide/audience/segments/creating_a_segment/) | In/not-in-list membership condition; exclusions written as negative conditions (`zero times`, doesn't-equal) joined by AND [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847) | **No segment-reference node** (`unknown_node_type`, `rules.rs:330-336`; deferred in `docs/cards/CARD-005-segment-evaluator.md:22-23`). Exclusion only via `not`/count-`lte`. Journeys reference segments by id (`store::segment_in_use`, `crates/storage/src/segments/definitions.rs:181-193`) |
| Missing-value semantics | Not documented in pages reviewed | Negative string ops (`is none of`, `does not equal`) **include** blank/missing; `is blank` targets missing explicitly [Documented](https://www.braze.com/docs/user_guide/audience/segments/segmentation_filter_semantics/) | Doesn't-equal/doesn't-contain **exclude** unset values [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847) | Matches Klaviyo: `neq`/`in` require present (`crates/engine/src/segments/evaluation.rs:91-95`); `eq null` matches missing (`:87-90`). Document this — it differs from Braze |
| Freshness | Members enter/leave automatically as conditions change; initial build is async (Tasks list) [Documented](https://docs.customer.io/messaging/segmentation/data-driven-segments) | "Segments update in real-time as data changes"; event-property filters updated real-time [Documented](https://www.braze.com/docs/user_guide/audience/segments/creating_a_segment/) | Action-triggered: near-real-time. Time-only changes (window expiry): once/24h. Manual update ≤15 min, monitoring ≤1h [Documented](https://help.klaviyo.com/hc/en-us/articles/115005233488) | Tick every 1s (`apps/openengage/src/app.rs:38-56`), dirty batch 100 users/tick, absence sweep 50 profiles/tick (`crates/engine/src/segments/reconcile.rs:168-188`). Nominal `freshness_slo` 5s (`segments.views::segment_to_json`, `crates/engine/src/segments/views.rs:16`) is metadata, not enforced — see P0-3 |
| Preview / usability | Value suggestions from the 50 most recent records per condition (a common value can crowd out others) [Documented](https://docs.customer.io/messaging/segmentation/data-driven-segments) | Per-group funnel statistics, estimated reachable users, single-user lookup explaining exactly which criteria failed, "calculate exact statistics" (default stats are sampled 95% CI ±1%) [Documented](https://www.braze.com/docs/user_guide/audience/segments/creating_a_segment/) | Value dropdowns up to 1,000 unique values, case-sensitive matching, type must be chosen correctly or counts silently return 0 [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847) | Draft preview evaluates ≤500 profiles **ordered by `user_id`** (`storage/.../evaluation.rs:48-50`, cap in `engine/.../evaluation.rs:169`), honestly reports `partial_coverage`/`count_exact:false` and never extrapolates (good). No per-condition funnel, no why-not-match lookup. Builder datalists are hardcoded (`model.ts:138-166`), not data-driven |

## 2. Semantic traps worth copying into our docs/tests

1. **Negative window + new users.** Customer.io: "has not purchased in last 7 days" only
   matches people who have existed ≥7 days (or performed any event before then); otherwise
   the window cannot be evaluated, and users must opt in via an explicit OR [Documented](https://docs.customer.io/messaging/segmentation/past-x-days-help).
   **[Local]** Ours evaluates count=0 immediately — a brand-new profile matches
   `NOT(purchase>=1 in 30d)` on first sweep. Neither is "wrong", but migration from
   Customer.io will surprise. **[Inference]** Klaviyo/Braze zero-times likely include new
   profiles; not verified for brand-new profiles in reviewed pages.
2. **Negative OR trap.** `country != US OR country != CA` includes every country (one
   clause always true) — Klaviyo documents using AND for exclusions [Documented](https://help.klaviyo.com/hc/en-us/articles/360036534631).
   Ours behaves the same for present values, and matches *neither* clause when missing.
   Braze differs again (missing matches negatives). One behaviour, three expectations.
3. **Calendar vs rolling windows.** Braze X-in-Y "1 day" is 24–48h of history [Documented](https://www.braze.com/docs/user_guide/audience/segments/segmentation_filters/).
   Ours is exact rolling seconds. Support will field "your 7-day count ≠ Braze's" tickets
   unless the builder labels windows "rolling".
4. **Boundary inclusivity.** Klaviyo: Before/After exclude the selected date in segments
   but flows include it; Between-dates includes both ends [Documented](https://help.klaviyo.com/hc/en-us/articles/115005062847).
   Ours: lower bound exclusive, upper inclusive (`CARD-005:57`), but no test pins the exact
   boundary (existing tests use 8d vs 7d). Pin it (test T6).

## 3. Local trace

- **Compiler/validator:** there is no SQL compiler. `validate_rule` (`rules.rs:341-350`)
  walks Rule IR v1 (`attribute|event|consent|and|or|not`), enforcing depth/nodes/children/
  predicate caps and exact error codes. `parse_duration_secs` (`rules.rs:12-43`) accepts
  `P<n>D`, `PT<n>H|M|S` combos only — no weeks/months/fractions.
- **Pure evaluator:** `eval_rule` (`engine/src/segments/evaluation.rs:27-119`) over profile
  `attributes` JSON, a `(event,window_secs)→count` map, and latest-consent map. Attribute
  ops: `eq,neq,in,gt,gte,lt,lte,exists,contains` (contains = substring or array membership).
  No case-folding, regex, starts/ends-with.
- **Storage/evaluation SQL:** `evaluation_inputs` (`storage/src/segments/evaluation.rs:35-145`)
  builds one statement: candidate set (single user / preview / reconcile keyset page),
  one `count(*) FILTER (WHERE type=… AND occurred_at>…)` per distinct `(event,window)`
  (`collect_event_preds`, `rules.rs:352-391`), correlated latest-consent subqueries,
  `statement_timestamp()` as evaluation clock. Served by
  `events_user_occurred_idx` / `events_type_user_occurred_idx`
  (`docs/specs/02-database-schema.sql:937-944`) over daily partitions. Cost per user per
  pass = scan of that user's events inside the max window — no rollups.
- **Dirty path:** ingest/identify/consent/merge/import all call
  `upsert_dirty(user,&[],…)` = "all dynamic segments" (`crates/engine/src/ingestion/records.rs:274-283`,
  `crates/engine/src/identity/consents.rs:75`). `process_dirty_user`
  (`reconcile.rs:15-57`) unions distinct predicates across affected segments, loads input
  once, applies all segments. `apply_evaluations`
  (`storage/.../evaluation.rs:186-265`) is atomic: lease-fenced dirty delete, version-guarded
  membership diff, counter fix-up (`greatest(0,…)`), journey signals and outbound
  `segment.membership.changed` events in one transaction. Strength — keep.
- **Freshness paths:** (a) dirty claim ≤100/tick, 30s leases, 5s retry
  (`storage/src/segments/dirty.rs:46-111`); (b) absence sweep 50 profiles/tick advancing
  `segments.sweep_cursor`, only when some dynamic rule has event predicates
  (`dirty.rs:113-152`, `reconcile.rs:170-176`); (c) reconcile keyset pages of 500 over
  profiles ∪ members (`reconcile.rs:61-127`). Full-population expiry latency ≈
  profiles/50 ticks (1M profiles ≈ 5.5h) — the 5s SLO cannot hold for time-only exits at scale.
- **API:** `apps/openengage/src/http/handlers/segments.rs` — create/patch validate via
  engine; draft preview (`preview_rule`) vs saved preview (membership counts,
  `estimate:true` → maintained counter + reconcile job, `:335-448`). Two different
  "preview" semantics under one endpoint family; `member_count_exact` goes false only
  during pending/running reconcile (`definitions.rs:132-140`), dirty backlog does not
  affect it.
- **Builder:** `model.ts` draft→IR (`buildRule`, `serializeCore:786-827`), visual editor
  `RuleBuilder.tsx` (sections Profile/Consent + Event Stream, nested groups, NOT toggles),
  debounced draft preview with sampling disclosure + channel reachability
  (`SegmentBuilder.tsx:201-232,518-646`). Unsupported-but-valid server rules (e.g. numeric
  `contains`, mixed-type `in`) parse to null and are preserved JSON-only
  (`useRuleComposer.ts:44-55`) — no silent data loss, but cannot be edited visually.
  `draftStats` (`model.ts:882-900`) counts an `eq` event as 1 node while serialisation
  emits a group + 2 events (3 nodes) — footer stats undercount; `validateDraft` counts correctly.

## 4. Gap register

| # | Gap | Evidence | Sev |
|---|---|---|---|
| P0-1 | No event-property predicates: "ordered ≥$100", "viewed shoes", "clicked campaign X" impossible except by pre-digesting into profile attributes | `rules.rs:223` allowed keys; evaluator never reads `properties` | P0 |
| P0-2 | Window ≤90d silently exceeds retention: default raw retention 30d (`crates/contracts/limits.json:6`, clamp 7–90 in `ingestion/parsing.rs:77-83`); ingest rejects older events (`event_out_of_retention`, `parsing.rs:111-118`) and retention purges partitions. A `P90D` rule on a default deployment counts ≤30d with no warning | `rules.rs:234` vs retention config; validator is pure and never sees retention | P0 |
| P0-3 | 5s freshness SLO unachievable at scale: 100 dirty claims/tick + 50 sweep/tick, sequential per-user queries in `tick` loop | `reconcile.rs:175-184`; `app.rs:44` 1s cadence | P0 (claim) |
| P1-1 | No native `eq/gt/lt/neq` count ops or builder zero-times; `eq` costs 2 predicates + depth | `rules.rs:242-248`; `model.ts:631-637` | P1 |
| P1-2 | No segment references / first-class exclusion segment | `rules.rs:330-336`; CARD-005 defers | P1 |
| P1-3 | Preview sample is lexicographic (`ORDER BY user_id`), not random — biased when ids are sequential; no funnel/why-not | `storage/.../evaluation.rs:49` | P1 |
| P1-4 | Builder suggestions hardcoded; typo'd event/attribute silently previews 0 (indistinguishable from "no data") | `model.ts:138-166`; `RuleBuilder.tsx:1118-1127` | P1 |
| P1-5 | `draftStats` undercounts `eq` events vs serialised IR | `model.ts:882-900` vs `846-860` area (`walkNode` extra) | P1 |
| P2-1 | No offset windows ("30–60d ago"), absolute dates, or all-time (workaround for offset exists, §5 T7) | `rules.rs:232-240` | P2 |
| P2-2 | No aggregates over properties (sum spent), distinct-count, first/last-occurrence filters | eval map is counts only | P2 |
| P2-3 | No case-insensitive/regex/starts-with attribute ops (vendors all offer some) | `ATTR_OPS`, `rules.rs:92-94` | P2 |
| P2-4 | Staleness not surfaced per segment (dirty depth, sweep position); `member_count_exact` ignores dirty backlog | `definitions.rs:134-140`; views expose no lag | P2 |
| P2-5 | Spec drift: `02-database-schema.sql` consent channels lack push/in_app; migrator already expands them (`crates/migrators/src/lib.rs:92`) | doc-only | P2 |

## 5. Recommendation: event-property filters (PostgreSQL only)

**[Recommendation]** Extend the event node with an optional flat, same-occurrence filter list:

```json
{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":2,
 "where":[{"attribute":"total","op":"gte","value":100},{"attribute":"currency","op":"eq","value":"USD"}]}
```

Semantics to document: count = occurrences in `(now−window, now]` satisfying **all**
`where` predicates **on the same occurrence** (Braze's "with property A with value B, X times
in Y days" reading [Documented](https://www.braze.com/docs/user_guide/data/activation/events/custom_events/custom_event_properties/);
Klaviyo's multi-filter conditions are ambiguous across occurrences **[Inference]** — same-occurrence is the safer, non-surprising choice).

Implementation sketch, no new infrastructure:
1. `rules.rs`: admit `where` key on event nodes; validate each entry with the existing
   attribute-op rules (reuse the attribute branch logic); cap ≤5 per event and count them
   in `RuleStats` so the 100-node invariant stays honest. Keep predicate caps.
2. `collect_event_preds`: dedup key becomes `(event, window_secs, canonical_where_json)`.
3. `storage/.../evaluation.rs`: extend each `count(*) FILTER` clause with property
   predicates over `events.events.properties` (jsonb): equality via
   `properties #> $path = $jsonb`, `exists` via `properties #> $path IS NOT NULL`,
   numeric comparisons guarded by `jsonb_typeof(...)='number'` then
   `(properties #> $path)::text::numeric` inside `CASE` — never bare-cast user JSON
   (a string `"abc"` in `total` must not error the whole evaluation). Array-contains via
   `properties #> $path @> jsonb_build_array($v)`. All values bound, paths from the
   validated grammar only. Dirty propagation is unchanged (coarse all-segments dirty is
   already correct for any property change).
4. Builder: property sub-rows under `EventRow` (`RuleBuilder.tsx:477-586`) reusing
   `AttributeRow` controls; `parseEventNode`/`serializeCore` round-trip `where`;
   `summarizeEvent` appends "where total ≥ 100". Count `where` entries in both
   `validateDraft` and `draftStats`.
5. Cheap companions in the same change: native `eq` count op (validator + `eval_rule`
   one-liner, builder keeps emitting the pair or switches — pick native, keep pair-parse
   for old rules); builder zero-times (`lte 0`); retention guard — handlers reject or
   warn when `window > retention_days` (P0-2) using `event_retention_days()`.

Deferred deliberately: sum/distinct aggregates, Segment-Extensions-style 2y history
(retention makes it impossible today), segment referencing (needs dirty propagation
through membership changes + cycle detection — separate design).

## 6. Concrete test cases

Existing coverage to keep: `rule_validation_codes`, `dirty_user_membership_attribute_count_absence`
(incl. backdated exit), `absence_sweep_enters_and_exits`,
`consent_predicates_use_consents_not_profile_attributes_and_reevaluate`,
`preview_reports_zero_bounded_500_and_501_with_reachability`,
`membership_apply_is_atomic_under_concurrency` (`crates/engine/src/segments/tests.rs`).

New cases:
- **T1 Same-occurrence:** rule §5; user has `total=150/USD`, `total=10/USD`,
  `total=200/EUR` → count 1, no match; add `total=120/USD` → match. Cross-occurrence
  joins must fail this test.
- **T2 Missing property:** event without `currency` never counts toward
  `currency neq USD` (present-required, matching attribute `neq`).
- **T3 Hostile types:** `total:"abc"`, `total:"100"`, `total:null` in data; `total>=100`
  filter evaluates without SQL error; only numeric 100+ counts.
- **T4 Native counts:** `eq/gt/lt/neq` and `lte 0` validate+eval on server; builder
  round-trips zero-times and `eq` without inflating node counts (footer == serialised).
- **T5 Retention/window (P0-2):** with retention 30d, `P90D` rule is rejected or warned
  at create/preview per chosen behaviour; events 45d old are `event_out_of_retention`
  at ingest; after partition purge, reconcile converges membership without negative counters.
- **T6 Exact boundary:** event at exactly `now−window` excluded, at `now` included
  (short `PT10S` window pattern from `absence_sweep_enters_and_exits`).
- **T7 Offset workaround:** "last purchase 30–60d ago" =
  `count60>=1 AND NOT(count30>=1)`; purchase at 45d matches, at 10d and 70d do not.
- **T8 New-user negative:** profile created now, zero events, `NOT(purchase>=1/P30D)` —
  assert the *chosen* semantics (today: matches) and builder copy mentioning it.
- **T9 Negative-OR trap:** `country neq US OR country neq CA` with country US/CA/missing
  → present values always match, missing never; documented in builder help text.
- **T10 Sweep latency (P0-3):** seed N=5,000 profiles with one expiring member at cursor
  end; assert expiry within a stated tick bound and publish the profiles/tick→latency
  curve; decide SLO wording from the measurement.
- **T11 Preview bias:** 501 profiles, only lexicographically-last matches → draft preview
  count 0 with `partial_coverage:true` (documents current behaviour; flip assertion if
  sampling becomes hash-ordered).
- **T12 Builder fidelity:** numeric `contains` and mixed-type `in` rules open JSON-only
  and save byte-identical; `P1DT2H` window round-trips; save blocked until `where`
  property rows validate.
- **T13 Backdate at window edge:** backdated purchase 29d ago exits NOT-purchase/P30D;
  31d ago does not (extends existing 1d-backdate test).
- **T14 Consent channels:** push/in_app consent predicates end-to-end
  (`record_consent push granted` → member; revoked → exit), mirroring the email test.
- **T15 (if segment refs adopted):** A→B→A cycle rejected 422; changing B's rule dirties
  A's members; snapshot segment usable as reference without triggering journeys.

## 7. Priorities

1. **P0-1 event-property predicates** (§5) — the single biggest parity hole; everything
   else is refinements. Ship with T1–T3.
2. **P0-2 retention/window guard** — silent wrong counts are worse than missing features;
   one validation check + builder warning. Ship with T5.
3. **P0-3 freshness honesty** — either enforce/measure the SLO (PERF-014 gate exists in
   CARD-005) or restate `freshness_slo` as typical dirty-path latency with sweep latency
   disclosed per segment. Ship with T10.
4. Then P1-1 (native count ops), P1-3/P1-4 (preview sampling + data-driven suggestions),
   P1-5 (stats fix, drive-by). Segment referencing (P1-2) only as a designed follow-up.

Caveats: vendor claims rest on docs pages accessed 2026-12-29; Braze/Klaviyo/Customer.io
UI behaviour not exercised in live accounts. Local latency figures are code-derived
constants, not load measurements. No product code changed by this research.
