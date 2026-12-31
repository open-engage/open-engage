# Segmentation engine research

Research date: 2026-12-31. Scope: identity-safe incremental audience evaluation, bitset and
summary indexes, planner strategies and rule-language preservation. Repository rule-language
facts and schema are **Verified**; no new evaluator benchmarks were run in this goal.
Historical read-fixture numbers from the archived 2026-12-30 plan are **Measured
(historical), requiring reproduction**.

Primary sources: [PostgreSQL 18 partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html),
[PostgreSQL index types](https://www.postgresql.org/docs/18/indexes-types.html),
[PostgreSQL SELECT/locking](https://www.postgresql.org/docs/18/sql-select.html),
[Roaring bitmaps paper](https://arxiv.org/abs/1402.6407),
[RoaringBitmap repository](https://github.com/RoaringBitmap/RoaringBitmap),
[Apache DataFusion user guide](https://datafusion.apache.org/user-guide/),
[Apache Parquet format](https://parquet.apache.org/docs/file-format/).

Aligns with ADR-008 (analytics engine), ADR-009 (projections), ADR-011 (segmentation
planner, `EXP-006`), ADR-007 (durable consumption), ADR-019 (tenancy),
`specifications/segmentation-engine.md`, `specifications/customer-identity.md`.

## 1. Current repository rule language and storage (Verified)

- `segments.segment_defs` stores `rule jsonb` (≤1 MB), `rule_version`, `kind`
  (`dynamic|static`), `mode` (`incremental|reconcile|static`), `freshness_slo` (1 s–1 h),
  `status`, `membership_origin` (`dynamic|list|snapshot`), `membership_status`, member
  count and `evaluated_at`/`reconciled_at`.
- `segments.segment_membership` is the current-member read model: PK
  `(segment_id, user_id)` with `rule_version`, source, `matched_at`, `evaluated_at`, plus
  user and matched-at indexes. `segment_dirty_users` is a lease-based dirty queue;
  `segment_runs`, `segment_snapshots`, `segment_user_epochs`, `segment_identity_moves`,
  `sweep_cursor` and legacy/static membership tables exist.
- **Rule AST v1** (wire JSON + dashboard `RuleBuilder` draft model) is losslessly preserved:
  node types `attribute`, `event`, `consent`, `and`/`or`, `not`; group children ≤20; max
  depth 8; max 100 nodes; max 20 event predicates; max 50 attribute predicates; 1–5
  occurrence filters per event predicate (all must match the same event occurrence);
  attribute ops `eq|neq|in|gt|gte|lt|lte|exists|contains`; event ops `gte|lte|eq` with
  integer count 0–1,000,000 and ISO-8601 window up to 90 days and ≤ configured raw
  retention (`P<n>D`/`PT<n>H|M|S`); filter ops `eq|neq|gt|gte|lt|lte|exists`; consent node
  with channel (`email|sms|webhook|push|in_app`), purpose and status
  (`granted|denied|revoked`). String literals ≤1024 chars; `in` list ≤100 scalars.
  Validation is enforced server-side in `crates/engine/src/segments/rules.rs` and mirrored
  in the UI.
- The evaluator currently loads candidates from PostgreSQL and evaluates rules in SQL /
  application code; there is no bitmap index, no columnar engine and no segment-reference
  node in AST v1 (**Verified**, `CURRENT_STATE.md`).
- **Historical [H]:** read-fixture timings: segment evaluation inputs for 500 profiles and
  a 7-day order predicate p50 79.13 ms / p95 92.40 ms; segment field suggestions p50
  1.14 ms / p95 3.08 ms; profile directory 50 rows p50 22.02 ms / p95 26.95 ms (100k-order,
  1M-event fixture, 24 h spread, no full audience rebuild). These measure bounded inputs,
  not complete rule evaluation at scale — reproduce before capacity claims.

## 2. Identity resolution and stable customer IDs

- The stable internal key is `CustomerId` (UUIDv7). External identifiers (external id,
  email/phone hashes, anonymous ids, device ids) map through `identity.identifiers`;
  anonymous id expiry policy is preserved. Segmentation membership, dirty queues, epochs
  and bitsets key on the canonical `CustomerId` (or its dense ordinal projection), never on
  an email/phone or external id.
- **Merge:** deterministic canonical selection; `identity.merge_log` records the decision;
  identifiers, consents, segment memberships (with provenance in
  `segment_identity_moves`), journey/workflow state and projections move to the canonical
  id; unmerge restores prior identity where supported. A merge can change predicate outcomes
  (events previously split across two profiles now belong to one; attribute values change),
  so both merged-away and canonical customers are re-evaluated (dirty rows), membership is
  de-duplicated and the epoch bumped to fence in-flight evaluations. Erasure removes
  memberships and identity mappings; bitsets/projections drop the ordinal and are rebuilt
  or cleaned; no PII is stored in segment definitions or bitmap keys.
- **Identity moves and provenance:** memberships moved by merge are recorded so exports and
  undo/unmerge can preserve provenance; static/snapshot memberships follow identity moves
  (`segment_identity_moves` verified). Historical membership must be interpretable under
  the identity state at snapshot time.

## 3. Rule semantics to preserve (differential parity)

Any planner rewrite must be semantically identical to the legacy evaluator for the AST v1
contract. Key points to freeze with golden tests and randomized differential testing:

- **Attribute predicates** on the current customer projection (dotted path ≤4 segments;
  typed comparisons, `exists`, `contains` for text; `neq` must define missing-attribute
  behaviour exactly as today, not SQL three-valued logic accidentally).
- **Event predicates:** count of matching event occurrences in the rolling window, with
  `gte|lte|eq` count semantics; filters are conjunctive on the **same** event occurrence;
  windows are bounded by `occurred_at` relative to evaluation time; boundary timestamp
  inclusion (half-open vs inclusive) and late events must match legacy results.
- **Consent predicates:** evaluated against the authoritative current consent state
  (latest append-only consent per channel/purpose; revocation/denial semantics), not a
  stale projection. Consent/eligibility must never be answered from a lossy or delayed
  projection.
- **Boolean composition:** `and`/`or`/`not` over nodes; negation relative to the universe of
  eligible customer profiles (define whether deleted/merged/anonymous-expired profiles are
  in the universe); empty groups and nested negation follow the validator's rules.
- **Preview** remains bounded and side-effect-free; preview results do not write membership
  or advance cursors.
- **Identity/consent changes** trigger re-evaluation of affected users; differential tests
  must include merge/unmerge, anonymous expiry, consent revocation, deletion/erasure, late
  events, exactly-at-boundary timestamps, count 0, and rules at the 90-day/1M-count limits.

## 4. Index structures for segmentation

### Incremental customer projections

Derived, rebuildable per-customer state: attributes (latest profile values), last-seen,
event counters, first/last occurrence per event type, order totals, consent snapshot flag
(consent itself stays authoritative in `identity.consents`). Updated asynchronously from
the outbox/dirty-user path with freshness/watermark metadata; recomputable from blocks/log
by full rebuild. Attribute predicates and simple event-count predicates can be answered
from projections without scanning events. Late events update affected counters and mark
dirty; erasure deletes projection rows/ordinals.

### Roaring/compressed bitsets

- **Model:** map active `CustomerId` to a dense 32-bit ordinal via a rebuildable
  `customer_ordinals` projection; store per-predicate/time-bucket membership as Roaring
  bitmaps (`array`/`bitmap`/`run` containers, compressed and fast to intersect/union;
  [Roaring paper](https://arxiv.org/abs/1402.6407)). A full dense bitset for N customers is
  N/8 bytes uncompressed; Roaring compresses sparse/spatially clustered sets further.
  Example **Calculated**: 10 M customers → 1.25 MB per full bitset; 1 M → 125 KB; sparse
  sets far smaller. Memory/update cost for many predicate buckets is the risk (`EXP-006`).
- **Buckets:** per event type + time bucket (e.g., hour/day) + property-filter outcome;
  attribute value buckets (e.g., country=DE); consent buckets; segment membership buckets.
  Rolling windows evaluate as union/popcount over buckets covering the window, plus exact
  handling of the boundary bucket (scan boundary events or keep finer buckets) — do not
  round windows implicitly. `eq`/`lte` counts need exact counting, so bucket popcounts are
  exact only if events are not deduplicated across buckets; dedupe happens at ingest.
- **Set operations:** intersection/union/difference and cardinality are native and fast;
  `not` is `universe XOR set` (with universe defined as active customer ordinals);
  candidate small sets from SQL can be converted to a bitset for intersection. Identity
  merge remaps ordinals (union bitsets for merged customer or lazy reindex), and erasure
  clears bits; ordinal churn requires periodic rebuild/compaction of the mapping.
- **Write path:** incremental updates set/clear bits for dirty customers on event/identity
  changes; batches amortize updates. Persist bitmaps as versioned blobs (PostgreSQL `BYTEA`
  or derived projection table) with checksum + generation; rebuild from events on
  corruption or schema change. Bitmap indexes are experiment-gated (`EXP-006`) for which
  predicates/tenants justify memory/update cost; the planner starts SQL/columnar-only.

### Inverted and temporal indexes

- **Inverted:** event type → customers; property value → customers; consent status →
  customers. These are the logical content of bitset buckets and can be stored as
  per-bucket bitmaps or as sorted posting lists/projections. High-cardinality attributes
  (email hash, external id) are not inverted as bitmaps; exact lookup uses PostgreSQL
  B-tree/identity tables.
- **Temporal:** occurrences per `(customer, event_type, occurred_at)` support rolling
  windows and sequence predicates. Store per-time-bucket summaries/counters for exact
  counts, and event rows/blocks for exact boundary evaluation and sequence order. A
  time-bucketed summary can answer "events in last 7 days" by summing buckets + scanning the
  partial boundary; a sequence predicate ("A then B within 24 h") needs ordered per-customer
  occurrences (columnar scan or sorted posting lists), not just counts.

### Time-bucketed summaries

Pre-aggregate `(customer_id, event_type, bucket)` counts and first/last timestamps as a
projection (incremental updates, late-event upsert, retention/erasure propagation). These
support frequent rolling-window/count predicates and dashboards cheaply. They are not a
substitute for exact window boundaries or sequence order; the planner must declare when a
summary is exact vs requires boundary scan. Never use them for consent/send eligibility.

## 5. Segment dependency graphs

AST v1 has **no segment-reference node** (verified: only attribute/event/consent/and/or/not).
Derived audiences ("in segment A and performed event B") are a product capability that can
be added without changing stored rule semantics for existing rules:

- Represent dependencies at the definition/planner layer (a derived segment references
  parent segment ids/versions and applies set/event predicates), or add a new AST node only
  with a rule contract version bump and full validation + UI support. Preserve existing
  AST JSON losslessly; do not silently reinterpret unknown node types.
- Evaluate the dependency graph as a DAG: reject cycles, topologically order, pin parent
  versions/snapshots, and record dependency freshness. Parent membership changes mark
  dependent segments dirty; full rebuilds propagate in topological order. Versioning of
  parent rules must be visible in dependent results (which parent version produced the
  snapshot) for reproducibility and historical membership.
- Cost: dependency chains multiply re-evaluation work and staleness; default to
  materialized parent membership with bounded dependency depth (define limit) and use
  bitset intersections for parent membership in the bitmap strategy when available.

## 6. Planner strategy selection

The planner compiles the AST to a logical plan (predicates over customer universe,
attribute/event/consent leaves, boolean combination) and chooses a physical strategy **per
predicate** (ADR-011), combining results with set operations:

| Strategy | Use when | Inputs / operators | Constraints and risks |
| --- | --- | --- | --- |
| **PostgreSQL SQL** | Small/hot candidate sets; attribute predicates on promoted/projection columns; recent-log rolling counts; consent joins; transactional freshness; previews | B-tree indexes, `events.events` partitions (bounded time), JSONB predicates for rare fields, consent tables | Bounded time range and candidate limit; no unbounded JSONB scan; partition pruning must apply; careful `NULL`/`neq` semantics |
| **Roaring bitmap index** (`EXP-006`) | Repeated predicates/intersections over large/dense customer sets; segment membership/dependencies; time-bucketed counts | Dense ordinal mapping, per-bucket bitmaps, popcount/AND/OR/ANDNOT | Memory/update/rebuild cost; exact boundary windows; merges/erasure/ordinal churn; only when measured win |
| **Projection / rollup** | Repeated pre-aggregated counters, features, time-bucketed summaries, cohort attributes | `analytics.*` / customer feature projections with freshness/watermark | Late events and identity merges must update/upsert; not for consent/eligibility; must be rebuildable; freshness check before use |
| **Columnar scan (DataFusion)** | Large historical behavioral predicates, property filters, rolling windows/sequences without a covering projection or bitmap | Parquet blocks, promoted columns, row-group stats, predicate/projection pushdown, hash aggregation/joins | Whole-block transfer cost; memory/spill limits; deterministic exact semantics; output customer id set (and/or bitset) to combine |
| **Search index** | **Not a segmentation strategy** in the default design (ADR-010/011) | — | Tantivy is lexical/relevance search; segmentation predicates need exact sets/counts/windows/consent. Exact lookups on indexed fields use SQL/B-tree, not ranking |
| **Scan fallback** | Rare predicates not covered by any index/projection, small enough under limits | Bounded PostgreSQL or DataFusion scan with filters | Must enforce query/row/time limits; otherwise reject or queue as reconcile job |

Planning rules: estimate candidate cardinality and cost from projections/manifest stats;
prefer the strategy with lowest estimated work subject to exactness; combine per-node
results with set operations; SQL/bitmap/projection paths can return membership deltas
(incremental) while columnar scans are typically used for reconcile/backfill or targeted
dirty-user batches; previews use bounded scans only. Cancellation/timeouts and per-tenant
fairness apply to all strategies.

## 7. Incremental membership, reconciliation and late events

- **Incremental path (verified pattern):** ingest upserts distinct users of a chunk into
  `segment_dirty_users`; segment workers claim leases, evaluate affected rules for those
  users (or batches), and publish membership rows in transactions. Time-only changes
  (window expiry with no new event) are handled by a rotating `sweep_cursor` over profiles
  (including nonmembers) or an indexed due-time scheduler if an experiment shows the sweep
  is a bottleneck.
- **Fencing and concurrency:** evaluations carry rule version and user epoch
  (`segment_user_epochs`); publishing membership validates the epoch/version so a slower
  stale evaluation cannot overwrite a newer result. A superseding dirty update for a user
  keeps work queued/epoch advanced; batches publish per user/lease without discarding other
  valid results. Reconcile runs are full evaluations (or chunked snapshots) fenced the same
  way; segment runs record progress/errors.
- **Late events:** an event with older `occurred_at` marks its customer dirty for rules whose
  relevant window/occurrence filters could change; no whole-segment rebuild is required.
  Sequence/rolling-window predicates re-evaluate affected customers; time-bucket bitsets and
  projections update the affected bucket; if the event falls outside the current window for
  a rule, it may only affect historical snapshots (not current membership).
- **Snapshots and historical membership:** `segment_snapshots`/static lists capture
  point-in-time membership with provenance and identity moves. Current membership rows are
  not a full temporal history: answering "was customer X in segment S on date D" requires
  retained snapshots/versioned membership or event-time replay. Define retention and
  snapshot cadence (OQ-02); exports use keyset pages with fixed bounds.
- **Erasure:** remove membership rows/static-list entries/snapshots for the subject, clear
  bitmap ordinals, delete projection features, destroy vault keys and record completion
  evidence; segment definitions themselves contain no PII.
- **Tenant isolation:** default one organization per database; optional shared mode
  (ADR-019) scopes every bitmap/projection/epoch/dirty queue by `tenant_id` with RLS,
  per-tenant memory/query quotas and cache partitioning. Never allow cross-tenant candidate
  sets or ordinal maps.

## 8. Measurement plan (`EXP-006`)

- Bitmap bytes/customer and update throughput for representative predicate buckets; query
  latency of AND/OR/popcount vs PostgreSQL SQL and columnar scan at 100k/1M/10M customers;
  memory for many tenants/rules; rebuild time; merge/erasure churn; boundary-bucket
  accuracy. Differential correctness harness against the legacy evaluator (golden +
  randomized rules/events/identity changes) is a prerequisite to enabling any new strategy.

## Recommendation / unresolved questions

1. Preserve the **rule AST v1 JSON contract** and validation limits; build the planner
   behind it with differential parity tests. Do not change stored rule semantics for
   existing segments; add segment dependencies only through a versioned definition/planner
   extension (or a new AST version with UI/validation support).
2. Start with **PostgreSQL SQL + incremental projections** for hot/small predicates and
   **DataFusion columnar scans** for large historical predicates; add **Roaring bitmaps**
   only where `EXP-006` shows a measured latency/memory win; never use Tantivy/ranking for
   segmentation. Consent and eligibility always read authoritative PostgreSQL state.
3. Keep the verified incremental machinery: dirty-user queue, per-user epochs/rule versions
   for fencing, rotating sweep for time expiry, snapshots for historical/export membership,
   and identity-move provenance. Make late events and identity merges dirty-user operations.
4. **Unresolved:** bitmap memory/update cost and which predicates justify it (`EXP-006`,
   OQ-08); exact rolling-window boundary semantics and summary granularity; segment
   dependency contract and depth limit; historical membership retention/cadence (OQ-02);
   shared-tenant schema/RLS design (OQ-01/ADR-019); sweep vs due-time scheduler threshold;
   full-rebuild time/cost at reference scale (`capacity-model.md`).
