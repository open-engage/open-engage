# Segmentation engine specification

Status: **Recommended** (ADR-011). Preserves the existing Rule IR v1 JSON contract [V];
Roaring bitmap strategy is gated on `EXP-006`. Related:
[ARCHITECTURE.md](../ARCHITECTURE.md) §11, [ADR-011](../adr/ADR-011-segmentation-planner.md),
[analytics-engine.md](analytics-engine.md), [customer-identity.md](customer-identity.md),
[workflow-engine.md](workflow-engine.md), [search-engine.md](search-engine.md),
[streaming-engine.md](streaming-engine.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities, ownership, source of truth

- Own segment definitions, membership materialisation, incremental dirty evaluation,
  reconcile, snapshots/static lists, and preview.
- Preserve the rule language and dashboard builder contract exactly; backend evaluator
  is replaced behind `RuleEvaluator` (legacy vs planned) for differential parity
  (FEATURE_PARITY F3/F4).
- Segment data sources: `identity.profiles` (attributes), `identity.consents` (effective),
  events (log + blocks). Analytics projections/rollups may be used as acceleration with
  explicit freshness, never as authority.

| Data | Owner | Source of truth | Rebuildable? |
| --- | --- | --- | --- |
| Rule definition/version | segments API | `segments.segment_defs` | no |
| Dynamic membership | evaluator | derived from rule + inputs | yes |
| Static membership / snapshots | segments | `segments.segment_membership` + snapshot rows + provenance | yes (captured copy is authoritative once frozen) |
| Dirty queue | ingestion/evaluator | `segments.segment_dirty_users` | no (durable work) |
| Membership move provenance | identity/segments | `segments.segment_identity_moves` | no |
| Bitmap index (optional) | segments | derived | yes |

## 2. Rule AST / JSON contract (preserved, v1)

Validated constraints verified in `crates/engine/src/segments/rules.rs` [V]: max 100 nodes,
depth 8, max 20 children per group, max 50 attribute predicates, max 20 event predicates,
`in` list ≤100 scalars, ≤5 event property filters, event window ISO-8601 `PT1S..P90D`
and ≤ configured raw retention, count 0..=1,000,000, string literals ≤1024 chars,
attribute path ≤4 dotted segments.

```rust
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Rule {
    Attribute { attribute: String, op: AttrOp, value: Value },      // eq neq in gt gte lt lte exists contains
    Event { event: String, window: String, op: CountOp, count: u64, // op: gte lte eq
            #[serde(default)] filters: Vec<PropertyFilter> },       // eq neq gt gte lt lte exists
    Consent { channel: String, purpose: String, status: String },   // granted denied revoked
    And { children: Vec<Rule> },
    Or  { children: Vec<Rule> },
    Not { child: Box<Rule> },
}
pub struct PropertyFilter { pub property: String, pub op: String, pub value: Value }
```

Semantics (must match legacy evaluator `eval_rule` [V]): attribute missing vs null rules
(`eq null` matches absent, `neq` requires present, comparisons require numeric, `contains`
substring for string/array element); event count over rolling window `(now - window, now]`
on `occurred_at` with all filters ANDed; missing consent maps to not-matched; `and`
requires non-empty and all, `or` any, `not` negation. Rule version increments on any rule
change; definitions are immutable per version (old versions retained for runs/provenance).

## 3. Logical plan and planner

AST → logical plan → physical strategy per predicate, with deterministic cost-based
selection and the chosen plan recorded for observability/explain:

```rust
pub enum LogicalPlan {
    ScanProfiles,
    AttributeFilter { path: String, op: AttrOp, value: Value },
    ConsentFilter { channel: String, purpose: String, status: String },
    EventCount { predicate: EventPredicate, window_secs: i64, op: CountOp, count: u64 },
    And(Vec<LogicalPlan>), Or(Vec<LogicalPlan>), Not(Box<LogicalPlan>),
}

pub enum PhysicalStrategy {
    PgSql,                   // hot/small candidates, attributes, consent, bounded recent-log counts
    ColumnarScan,            // historical behavioral/sequence predicates over blocks (+ log union)
    Bitmap,                  // optional Roaring bitmap intersection (EXP-006 gate)
    Projection,              // pre-aggregated counters/rollups with freshness metadata
}
pub trait SegmentPlanner: Send + Sync {
    fn plan(&self, rule: &Rule, ctx: &PlanContext) -> Result<SegmentPlan, PlanError>;
}
pub struct SegmentPlan { pub logical: LogicalPlan, pub steps: Vec<PlannedStep>, pub estimated_rows: Option<u64> }
```

Planner inputs (`PlanContext`): rule version, candidate cardinality estimates, hot log
window boundaries vs event window, block manifest/stats, promoted properties, consent
availability, projection availability/freshness, bitmap availability, per-query memory/
time budget. Rules:

1. Current-state predicates (attributes, consent) and small candidate sets → **PgSql**
   using existing B-tree/expression indexes and indexed consent lookup.
2. Event counts whose window lies entirely in the hot log and whose candidates are
   bounded → **PgSql** bounded query; otherwise **ColumnarScan** over visible blocks +
   log tail with predicate pushdown on promoted properties and row-group pruning
   (`analytics-engine.md`).
3. Repeated predicates / intersections with matching fresh rollup → **Projection**
   (e.g. precomputed event counters); result carries freshness and falls back to raw scan
   if unacceptable.
4. **Bitmap** only when `EXP-006` justified it for the workload/tenant: per-predicate
   bitmap buckets over stable customer ids, materialised incrementally with dirty
   updates, intersection via Roaring. Not enabled by default; planner feature flag.
5. `Not`/`Or` combine evaluated candidate sets; `Not` is evaluated against the active
   customer universe (never unbounded complement without a bounded universe).

Selection must be explainable (`SegmentPlan` + explain endpoint/test helper) and stable
for identical inputs. Segmentation never uses Tantivy (ADR-010).

## 4. Incremental path: dirty users

- Ingestion transaction upserts distinct users of the batch into
  `segments.segment_dirty_users(user_id, segment_ids uuid[] /*empty = all dynamic*/, reason
  event|profile|segment_rule_changed|reconcile|absence_sweep|static_import, due_at,
  attempts, lease_id, lease_until, last_error)` [V]. Merge/unmerge mark both ids with
  `reason='profile'` [V]; rule change marks relevant segments / all users as reconcile.
- Worker claims due rows with `FOR UPDATE SKIP LOCKED`, sets `lease_id`/`lease_until`;
  evaluates in bounded chunks (existing `DIRTY_EVAL_CHUNK = 100` [V]); applies membership
  changes in one transaction per chunk/user fenced by lease and user epoch; deletes dirty
  row on success or releases with incrementing attempts and backoff on error.
- Per-user epoch: `segments.segment_user_epochs(user_key bytea PK, generation bigint)` where
  `user_key = digest(user_id)` (keyed hash so erased ids are not retained) [V]; every input
  change bumps generation; applying an evaluation checks `expected_epoch` in the same
  statement (stale evaluation commits zero rows). Rule change fences by `rule_version`.
- Membership writes: upsert `segment_membership(segment_id, user_id, rule_version, source
  'evaluator', matched_at, evaluated_at)` or delete on non-match, conditional on expected
  epoch + current rule_version; update `segment_defs.member_count/evaluated_at` and emit
  membership-change outbox (`segment_enter`/`segment_exit` signals for journeys,
  `segment.membership.changed` webhook) in the same transaction. Signals dedupe by
  `segment_enter:<segment_id>:<user_id>:<rule_version>` [V pattern].
- Batching merges all affected dynamic segments' predicates for a user into one input load
  (`predicate_plan`/`consent_preds` [V]), so one event updates every relevant segment.

## 5. Rolling-window expiry

Time-only membership changes happen when events age out of a rolling window, without any
new event touching the user.

- **Current/fallback:** rotating `segments.sweep_cursor(after_user_id)` keyset sweep over
  active profiles, enqueue `absence_sweep` dirty rows in bounded pages (existing
  `enqueue_absence_sweep(50)` per pass [V]); `absence_sweep` skips epoch fencing because
  it only observes time [V]. Freshness depends on sweep cadence (known limitation;
  PRODUCT_CAPABILITIES §4).
- **Improved indexed due-time scheduler (evaluated, not assumed):** for rules with rolling
  window event predicates, derive the next expiry `due_at = event.occurred_at + window` per
  user/predicate and maintain `segments.segment_window_due(user_id, segment_id,
  predicate_key, due_at)` with index `(due_at) WHERE due_at IS NOT NULL`; a due-time worker
  enqueues dirty users whose due_at passed and advances next due from the next qualifying
  event. Late events insert/advance due rows in the ingest transaction or via outbox.
  Adopt only after measurement shows sweep lag violates `freshness_slo`; expose both
  workers behind a flag during migration. `freshness_slo` (default 5s [V]) is a target,
  not a guarantee — the system reports actual freshness and oldest dirty age.

## 6. Fenced reconcile

- Full evaluation of a segment (mode `reconcile`, rule version change, or scheduled drift
  check) reads candidates and inputs under a consistent snapshot (REPEATABLE READ);
  computes matches in pages; writes diffs in bounded transactions.
- Every write is fenced: `rule_version = current` and per-user epoch compare; reconcile
  run row in `segments.segment_runs(run_type='reconcile', status, users_evaluated,
  members_added, members_removed, member_count, error)` [V]. A worker that lost the rule
  version or whose lease expired commits no membership changes and marks the run
  failed/stale (INV-R2).
- Reconcile updates `segment_defs.reconciled_at`, `member_count`, emits membership diffs.
  Reconcile is idempotent; concurrent dirty evaluation and reconcile converge because both
  apply conditional on current version/epoch, with reconcile taking membership row locks
  per page.

## 7. Late events

Late events are accepted within dedupe/retention rules and block re-seal
(`compaction.md`). If `occurred_at` falls inside a rule's rolling window, the ingestion
transaction marks the user dirty (already the case for event dirty rows [V]); evaluator
recomputes that user for affected segments against the union of visible blocks + log.
No whole-segment rebuild. Events already outside the window change nothing. Reconcile
provides eventual drift correction if a late-event path missed a dirty marker.

## 8. Snapshots, static lists and identity moves

- `segment_defs(kind static, membership_origin snapshot|list, captured_at,
  membership_status)` with nullable rule [V]; `segment_snapshots(snapshot_id, segment_id
  nullable, target_segment_id, rule_version, capture_kind membership|rule, source_rule,
  status, member_count)` — source id is historical provenance with **no FK** so source
  deletion cannot erase target provenance [V].
- Capture: one REPEATABLE READ transaction + shared lock on source segment definition
  (`lock_privacy_exclusive`/shared gate consistent with identity), copy membership or
  evaluate rule into target static membership with source marker; bounded/streaming
  copy; idempotent retry by snapshot status; crash resumes from status/member rows.
- Static membership is exempt from dynamic evaluation; CSV/list import validates rows,
  dedupes user ids, records `source='static_import'`, row limits, and errors.
- Identity moves preserve existing semantics [V] (currently a profile-update trigger
  `segments.sync_static_identity_move`; target implementation is a transactional service
  invoked by identity merge/unmerge): on merge move static membership source→canonical,
  record `segment_identity_moves(segment_id, original_user_id, canonical_user_id,
  target_preexisting, rule_version, source, matched_at, evaluated_at)`; on unmerge restore
  original row and remove canonical row only when not `target_preexisting` and no other
  moved source remains; update `member_count`. Provenance survives erased/deleted sources.
- Exports stream current membership via cursor with row limits; erasure removes erased ids
  from membership and provenance where policy requires.

## 9. Preview

Bounded, deterministic, side-effect-free:

- Reads at most `MAX_PROFILES + 1` (500 [V]) candidate profiles into memory, evaluates
  with the same rule semantics/planner-visible inputs, returns `count`,
  `count_exact`, `profiles_evaluated`, `profile_total`, `partial_coverage`, `denominator`,
  `duration_ms`, `reachable_counts`, `channel_reachability`, `estimate=false`,
  `job_id=null`, and a bounded `sample` of matched profiles [V].
- Never extrapolates a population estimate, never persists membership/dirty rows, never
  mutates segment defs; unsaved-rule preview does not create a segment. Reachability uses
  current consent/suppression (email/phone hashes, identity-hash for webhook/push/in_app)
  [V].
- Preview of a saved rule may use the same bounded path; operators see partial-coverage
  labels and must not compare sample count with materialised membership as if exact
  (documented in PRODUCT_CAPABILITIES).

## 10. Runtime, interfaces, limits

```rust
#[async_trait]
pub trait RuleEvaluator: Send + Sync {                 // LegacyEvaluator / PlannedEvaluator
    async fn evaluate(&self, rule: &Rule, scope: EvalScope, ctx: &EvalContext)
        -> Result<MemberSet, EvalError>;
    fn explain(&self, rule: &Rule, ctx: &PlanContext) -> Result<SegmentPlan, PlanError>;
}

pub struct EvalScope { pub users: CandidateScope, pub as_of: DateTime<Utc>, pub rule_version: i32 }
pub enum CandidateScope { Users(Vec<CustomerId>), Preview(usize), AllActive }
pub struct EvalContext { pub memory_limit_bytes: usize, pub timeout: Duration, pub cancel: CancellationToken }

pub trait MembershipStore: Send + Sync {
    async fn apply_evaluations(&self, tx: &mut PgConnection, evals: &[Evaluation], fence: Fence) -> Result<ApplyStats, StorageError>;
    async fn mark_dirty(&self, tx: &mut PgConnection, users: &[CustomerId], segments: &[Uuid], reason: DirtyReason) -> Result<(), StorageError>;
}
```

Limits: rule size ≤1 MB JSONB in schema [V]; validation limits §2; evaluation chunk/batch
sizes bounded; query memory/time/cancel per planner; one evaluator concurrency cap per
role; no unbounded candidate loads (streaming/paged scans; reject plans exceeding memory
budget with explicit error). Optional bitmap index memory budget is per-tenant and
experiment-gated.

Observability: `segment_dirty_queue_depth`, `segment_oldest_dirty_age_seconds`,
`segment_evaluation_duration_seconds{strategy}`, `segment_membership_changes_total`,
`segment_sweep_lag_seconds`, `segment_reconcile_drift_users`, `segment_stale_versions`,
`segment_preview_duration_seconds`, `segment_plan_strategy_total`, `segment_worker_ready`.
Per-segment freshness = `now() - evaluated_at` vs `freshness_slo` exposed via
`segments.segment_effective_status` semantics [V] and API.

## 11. Failure behaviour, transactions, concurrency

| Failure | Behaviour |
| --- | --- |
| Evaluation error | Dirty row released with backoff, `last_error` recorded; after max attempts move to dead-letter/manual surface; never silently drops |
| Erased/missing profile input | Remove membership for that id (erasure consistency); no new row |
| Rule version changed mid-eval | Fenced write commits zero rows; stale result discarded |
| Stale worker/expired lease | Fencing check in same statement; zero rows; dirty row reclaimable |
| Snapshot capture crash | `status` + member rows make resume idempotent; target remains failed/pending, never partially "completed" |
| Storage/data error | Explicit error and failed run row; preview/API returns error not empty count (INV-R4) |
| Sweep cursor behind | Observable lag metric; due-time scheduler path if enabled |

Transactions: dirty claim/lease update in one tx; evaluation reads outside; membership
apply + dirty completion + run counters + outbox signals in one short tx conditional on
fence; merge/unmerge static moves inside identity transaction. Idempotency: membership
upsert/delete conditional; signal dedupe key; snapshot/list import retry safe.

## 12. Testing

- **Differential oracle (required):** legacy `eval_rule` vs planned evaluator on a fixture
  corpus covering every node type/operator, nested and/or/not, rolling windows (inside/at
  boundary/outside), max constraints, consent statuses, late events, merges/unmerges,
  signed/static provenance. Membership must be identical (FEATURE_PARITY F3).
- **Property tests:** De Morgan/associativity equivalence against a reference evaluator;
  merge invariance (evaluating canonical customer equals union of pre-merge memberships
  under identity resolution rules where applicable); unmerge restores; expiry sweep matches
  event-window oracle.
- **Planner equivalence:** every physical strategy (PgSql, ColumnarScan, Projection with
  fresh data, Bitmap when enabled) yields the same member set for the same snapshot;
  strategy selection explainable and deterministic.
- **Concurrency/fencing:** stale evaluation with old epoch/version commits nothing; lease
  expiry race; concurrent reconcile + dirty evaluation converges; snapshot capture vs
  merge privacy gate serialization.
- **Preview:** never writes rows, bounded to 500, flags `count_exact=false` when truncated,
  reachability correctness.
- **Late event and rolling expiry:** late event dirties only affected users; time-only
  expiry changes membership via sweep/due scheduler within configured freshness.
- **`EXP-006`:** bitmap index build/update memory, intersection latency and bytes per
  customer vs SQL/columnar oracle; planner enables bitmap only if measured win; record
  results in `benchmarks/`.
- **Performance objectives:** set after `EXP-006` and capacity model; spec enforces bounded
  work, dirty latency metrics, and no unbounded list loads.

## 13. Dependencies, limitations, acceptance criteria

Depends on: event log/blocks + manifest (`storage-engine.md`), analytics engine/planner
for columnar scans (`analytics-engine.md`), identity resolution/merge (`customer-identity.md`),
outbox/tasks (`streaming-engine.md`), journey signals (`workflow-engine.md`), resource
roles (`resource-management.md`), erasure/retention.

Limitations: `freshness_slo` cannot be promised at arbitrary profile counts (SYSTEM_INVARIANTS
non-invariant); rolling-window freshness bounded by sweep/scheduler design; preview is a
bounded sample; bitmap index optional and experiment-gated; legacy evaluator/trigger remain
until parity + shadow + drain gates pass.

Acceptance criteria:

1. Rule IR v1 JSON contract, validation limits and evaluation semantics unchanged;
   existing dashboard rule builder works without contract changes.
2. Planner compiles AST to logical plan and picks physical strategy per §3; explain
   available; segmentation never invokes search index.
3. Incremental dirty evaluation, user-epoch/rule-version fencing, fenced reconcile,
   late-event re-evaluation and rolling-window expiry implemented with bounded work.
4. Snapshots/static lists preserve provenance across source deletion, identity merge and
   unmerge; erasure consistency passes.
5. Preview is bounded, side-effect-free and reports partial coverage honestly.
6. Differential oracle passes for fixture corpus (all node types/windows/late
   events/merges); stale worker/lease tests pass; observability metrics exposed.
7. `EXP-006` evidence recorded before enabling bitmap strategy by default.
