# CARD-005 — Segment evaluator (dirty-user) + preview/count

## Header

| Field | Value |
|---|---|
| ID | CARD-005 |
| Title | Segment evaluator (dirty-user) + preview/count |
| Priority | P0 |
| Target packages | `crates/engine`, `crates/storage`, `apps/api`, `apps/worker` |
| Depends on | CARD-003, CARD-004, CARD-010 |
| Status | READY |

## Outcome

Dynamic segments evaluated incrementally: ingest/identity writes upsert
`segments.segment_dirty_users`; workers claim dirty rows and evaluate **one
indexed pass per user per batch** (`count(*) FILTER`, never per-rule queries)
→ diff `segments.segment_membership` → enqueue journey triggers/outbound
events. Static CSV segments, snapshot-to-static, reconcile, preview
(sample+count; exact async `estimate:true`), local-disk CSV export. Out of
scope (`OUT_OF_SCOPE_V1`): nested segment references, scheduled batch segments,
S3 export, simulation — snapshot replaces scheduled batches.

## Contracts

- `POST /v1/segments {name,description?,kind:dynamic|static,rule?}` scope
  `admin` → 201 Segment `rule_version:1,mode:incremental,freshness_slo:"5s"`.
  Rule IR: `and/or/not` over attribute predicates + event predicates
  (`event,window ISO8601,wop eq|gte|…,count`), window `(now-window,now]`;
  limits depth≤8, nodes≤100, event predicates≤20 → 422 `invalid_rule` exact
  detail codes (INT-030). `PATCH` rule change → `rule_version+1`; identical → unchanged.
- Segment object always: `mode(incremental|static),rule_version,evaluated_at,
  reconciled_at,freshness_slo("5s" default),member_count,member_count_exact,
  member_count_computed_at,last_run{…}` (API-023).
- `POST /v1/segments/{id}/preview {limit?:≤50,estimate?:bool}` scope `read` →
  200 `{segment_id,rule_version,mode,evaluated_at,reconciled_at,freshness_slo,
  count,count_exact,estimate,job_id,sample[{user_id,attributes,matched_at}]}`;
  count from membership/rollup; `estimate:true` → `count_exact:false,job_id≠null`
  (exact runs async as `segment.reconcile` job).
- `POST /v1/segments/{id}/members` (text/csv `user_id` col, ≤5MiB, ≤100k rows)
  scope `admin`, static only → 202 `{received,accepted,duplicates,rejected,
  errors[{index,field=user_id,code}]}`; dynamic→422 `segment_not_static`.
- `POST /v1/segments/{id}/snapshot {name}` scope `admin`, dynamic only → 201
  static segment (`snapshot_of, snapshot_rule_version, rule:null`); static→422
  `segment_not_dynamic`. `POST …/reconcile` → 202 `{run_id,segment_id,status:queued}`.
- `POST …/export {format:csv}` scope `admin` → 202 ExportInfo
  `kind=segment_members`; poll `GET …/export/{export_id}` scope `read`;
  download `GET /v1/exports/{export_id}` csv header
  `user_id,matched_at,source,rule_version`, expires +7d. Membership `source` ∈
  `evaluator|static_import|snapshot`; removal = row DELETE.
- Absence/window sweep: dirty reason `absence_sweep`; outbound
  `segment.membership.changed {segment_id,user_id,action,rule_version,changed_at}`.

## Edge Cases & Failure Modes

- Boundary: event exactly at `now-window` excluded (`>` start); exactly at now included.
- Late/backdated events re-dirty and correct membership (INT-031/039).
- Dirty backlog: lease-claimed evaluation; killed worker → row recovered (CONC-019);
  storm drains ≤60s (CONC-025/PERF-014). One pass/user regardless of rule count (INT-032).
- Reconcile fixes manual membership tamper exactly (added/removed counts INT-037).

## Security & Privacy Controls

- All segment endpoints scope-gated per 06 §3.4 (preview/members-GET `read`;
  writes/members-POST/snapshot/reconcile/export-create `admin`).
- Export files: no plaintext email/phone; download requires existing export
  (404 `export_not_found` otherwise); expired→410 `export_expired`.
- Erased users deleted from membership+dirty by CARD-010 saga step 3.

## Mandatory Real Tests

API-023, INT-030, INT-031, INT-032, INT-033, INT-034, INT-035, INT-036,
INT-037, INT-038, INT-039, INT-040, CONC-012, CONC-019, CONC-025,
PERF-003, PERF-014.

## Definition of Done (DoD)

- [ ] INT-031/040 membership sets == 06 §10.3 matrix incl. boundary users.
- [ ] INT-032 statement count identical at 10 vs 100 rules; EXPLAIN no Seq Scan.
- [ ] INT-034 estimate:true has job_id+count_exact:false; exact completes async.
- [ ] PERF-003/014 gates pass on reference hardware (or CARD-016 publishes miss).
- [ ] All Mandatory Real Tests pass in CI `integration`+`chaos`, linked.
