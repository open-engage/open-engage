use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

/// One same-occurrence property predicate on an event aggregate. `value` keeps
/// its JSON type; comparisons never coerce strings to numbers.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PropertyFilter {
    pub property: String,
    pub op: String,
    pub value: Value,
}

/// One qualified occurrence aggregate: events of `event` inside the trailing
/// window whose properties satisfy every filter, counted per candidate root
/// plus its merged descendants. Distinct filters never share a count row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EventPredicate {
    pub event: String,
    pub window_secs: i64,
    pub filters: Vec<PropertyFilter>,
}

impl EventPredicate {
    /// Stable opaque key for due-time rows; rule edits change the key and
    /// stale rows are removed in the same evaluation.
    pub fn key(&self) -> String {
        use sha2::{Digest, Sha256};
        let canonical = serde_json::json!({
            "event": self.event,
            "window_secs": self.window_secs,
            "filters": self.filters.iter().map(|f| serde_json::json!({
                "property": f.property,
                "op": f.op,
                "value": f.value,
            })).collect::<Vec<_>>(),
        });
        let digest = Sha256::digest(canonical.to_string().as_bytes());
        hex::encode(digest)
    }
}

/// Aggregate every requested window against a single statement timestamp.
/// The same query drives an individual user, a preview, and a reconcile page.
pub struct EvaluationInput {
    pub user_id: String,
    pub attributes: Option<Value>,
    pub counts: Vec<i64>,
    pub consents: Vec<Option<String>>,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub marketing_consents: [Option<String>; 5],
    pub has_active_device: bool,
    /// Durable per-user input epoch read with these inputs; writers fence on it.
    pub epoch: i64,
}

#[derive(Debug, Clone, Copy)]
pub enum Candidates<'a> {
    User(&'a str),
    /// Bounded dirty users read with one shared predicate set.
    Users(&'a [String]),
    Preview(i64),
    Reconcile {
        segment: Uuid,
        after: Option<&'a str>,
        limit: i64,
    },
    /// Frozen static rule capture: all active profiles in keyset pages,
    /// evaluated at one fixed transaction timestamp/snapshot.
    Capture {
        after: Option<&'a str>,
        limit: i64,
    },
}

/// Append one validated property predicate against `properties` (the events
/// row in scope for the aggregate). Paths and values are bound parameters;
/// the operator is selected from a fixed whitelist, never interpolated.
pub(crate) fn push_property_filter(
    q: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    filter: &PropertyFilter,
) {
    let path: Vec<String> = filter.property.split('.').map(str::to_string).collect();
    if path.iter().any(|s| s.is_empty()) {
        q.push("false");
        return;
    }
    let present = |q: &mut sqlx::QueryBuilder<sqlx::Postgres>| {
        q.push("((e.properties #> ")
            .push_bind(path.clone())
            .push(") IS NOT NULL AND (e.properties #> ")
            .push_bind(path.clone())
            .push(") <> 'null'::jsonb)");
    };
    match filter.op.as_str() {
        "exists" => {
            if filter.value.as_bool().unwrap_or(false) {
                present(q);
            } else {
                q.push("((e.properties #> ")
                    .push_bind(path.clone())
                    .push(") IS NULL OR (e.properties #> ")
                    .push_bind(path)
                    .push(") = 'null'::jsonb)");
            }
        }
        "eq" | "neq" => {
            present(q);
            q.push(" AND (e.properties #> ")
                .push_bind(path)
                .push(if filter.op == "eq" { ") = " } else { ") <> " })
                .push_bind(sqlx::types::Json(filter.value.clone()));
        }
        "gt" | "gte" | "lt" | "lte" => {
            if !filter.value.is_number() {
                q.push("false");
                return;
            }
            // JSONB numbers compare directly and never error on other types;
            // the typeof guard keeps strings/arrays/null out even if the
            // planner reorders AND terms.
            let sql_op = match filter.op.as_str() {
                "gt" => ">",
                "gte" => ">=",
                "lt" => "<",
                _ => "<=",
            };
            q.push("(jsonb_typeof(e.properties #> ")
                .push_bind(path.clone())
                .push(") = 'number' AND (e.properties #> ")
                .push_bind(path)
                .push(") ")
                .push(sql_op)
                .push(" ")
                .push_bind(sqlx::types::Json(filter.value.clone()))
                .push(")");
        }
        _ => {
            q.push("false");
        }
    }
}

pub(crate) fn push_candidates_cte<'a>(
    q: &mut sqlx::QueryBuilder<'a, sqlx::Postgres>,
    candidates: Candidates<'a>,
) {
    q.push("WITH RECURSIVE candidates AS (");
    match candidates {
        Candidates::User(user) => {
            q.push("SELECT ").push_bind(user).push("::text AS user_id");
        }
        Candidates::Users(users) => {
            q.push("SELECT DISTINCT u AS user_id FROM unnest(")
                .push_bind(users)
                .push("::text[]) AS u ORDER BY u");
        }
        Candidates::Preview(limit) => {
            q.push("SELECT user_id FROM identity.profiles WHERE status='active' AND erased_at IS NULL ORDER BY user_id LIMIT ").push_bind(limit);
        }
        Candidates::Reconcile {
            segment,
            after,
            limit,
        } => {
            // Bound both sides before deduplication, including inactive former members.
            q.push("(SELECT user_id FROM identity.profiles WHERE status='active'");
            if let Some(cursor) = after {
                q.push(" AND user_id > ").push_bind(cursor);
            }
            q.push(" ORDER BY user_id LIMIT ")
                .push_bind(limit)
                .push(") UNION (SELECT user_id FROM segments.segment_membership WHERE segment_id=")
                .push_bind(segment);
            if let Some(cursor) = after {
                q.push(" AND user_id > ").push_bind(cursor);
            }
            q.push(" ORDER BY user_id LIMIT ")
                .push_bind(limit)
                .push(") ORDER BY user_id LIMIT ")
                .push_bind(limit);
        }
        Candidates::Capture { after, limit } => {
            q.push(
                "SELECT user_id FROM identity.profiles WHERE status='active' AND erased_at IS NULL",
            );
            if let Some(cursor) = after {
                q.push(" AND user_id > ").push_bind(cursor);
            }
            q.push(" ORDER BY user_id LIMIT ").push_bind(limit);
        }
    }
    // Root plus every profile transitively merged into it (deduplicated by
    // UNION). Descendants contribute events only; the active-profile join
    // below keeps merged profiles from becoming members themselves.
    q.push("), grp AS (SELECT c.user_id AS root_id, c.user_id AS member_id FROM candidates c UNION SELECT g.root_id, p.user_id FROM grp g JOIN identity.profiles p ON p.merged_into = g.member_id WHERE p.status = 'merged')");
}

/// Correlated latest-consent status expression from the sole source of truth,
/// `identity.consents`, ordered deterministically by occurrence/recording/id.
pub(super) fn push_consent_status_expr(
    q: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    user_expr: &str,
    channel: &str,
    purpose: &str,
) {
    q.push("(SELECT ic.status FROM identity.consents ic WHERE ic.user_id=")
        .push(user_expr)
        .push(" AND ic.channel=")
        .push_bind(channel.to_string())
        .push(" AND ic.purpose=")
        .push_bind(purpose.to_string())
        .push(" ORDER BY ic.occurred_at DESC, ic.recorded_at DESC, ic.consent_id DESC LIMIT 1)");
}

/// Shared completed-window aggregate over the candidate's merged tree at one
/// fixed statement timestamp.
pub(super) fn push_counts_lateral(
    q: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    predicates: &[EventPredicate],
    max_window: i64,
) {
    q.push(" CROSS JOIN LATERAL (SELECT ARRAY[");
    for (i, pred) in predicates.iter().enumerate() {
        if i > 0 {
            q.push(",");
        }
        q.push("count(*) FILTER (WHERE e.type=")
            .push_bind(pred.event.clone())
            .push(" AND e.occurred_at > transaction_timestamp() - ")
            .push_bind(pred.window_secs)
            .push("::bigint * interval '1 second'");
        for filter in &pred.filters {
            q.push(" AND ");
            push_property_filter(q, filter);
        }
        q.push(")");
    }
    q.push("] AS values FROM grp g JOIN events.events e ON e.user_id = g.member_id WHERE g.root_id = c.user_id AND e.occurred_at <= transaction_timestamp() AND e.occurred_at > transaction_timestamp() - ")
        .push_bind(max_window).push("::bigint * interval '1 second') counts");
}

pub async fn evaluation_inputs<'e, E>(
    exec: E,
    candidates: Candidates<'_>,
    predicates: &[EventPredicate],
    consent_preds: &[(String, String, String)],
) -> Result<Vec<EvaluationInput>>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    use sqlx::QueryBuilder;
    let preview = matches!(candidates, Candidates::Preview(_));
    let mut q = QueryBuilder::new("");
    push_candidates_cte(&mut q, candidates);
    q.push(" SELECT c.user_id, p.attributes, p.email_hash, p.phone_hash");
    if !predicates.is_empty() {
        q.push(", counts.values");
    }
    for (channel, purpose, _) in consent_preds {
        q.push(", ");
        push_consent_status_expr(&mut q, "c.user_id", channel, purpose);
    }
    if preview {
        for channel in ["email", "sms", "webhook", "push", "in_app"] {
            q.push(", ");
            push_consent_status_expr(&mut q, "c.user_id", channel, "marketing");
        }
        q.push(", EXISTS (SELECT 1 FROM identity.devices d WHERE d.user_id=c.user_id AND d.status='active')");
    }
    q.push(", COALESCE(ue.generation, 0)");
    q.push(" FROM candidates c LEFT JOIN identity.profiles p ON p.user_id=c.user_id AND p.status='active' AND p.erased_at IS NULL");
    q.push(" LEFT JOIN segments.segment_user_epochs ue ON ue.user_key=sha256(convert_to(c.user_id,'UTF8'))");
    if let Some(max_window) = predicates.iter().map(|p| p.window_secs).max() {
        push_counts_lateral(&mut q, predicates, max_window);
    }
    q.push(" ORDER BY c.user_id");
    let rows = q.build().fetch_all(exec).await?;
    rows.into_iter()
        .map(|r| {
            let counts_col = 4usize;
            let mut idx = counts_col + usize::from(!predicates.is_empty());
            let mut consents = Vec::with_capacity(consent_preds.len());
            for _ in consent_preds {
                consents.push(r.try_get::<Option<String>, _>(idx)?);
                idx += 1;
            }
            let marketing_consents = if preview {
                let email = r.try_get::<Option<String>, _>(idx)?;
                let sms = r.try_get::<Option<String>, _>(idx + 1)?;
                let webhook = r.try_get::<Option<String>, _>(idx + 2)?;
                let push = r.try_get::<Option<String>, _>(idx + 3)?;
                let in_app = r.try_get::<Option<String>, _>(idx + 4)?;
                [email, sms, webhook, push, in_app]
            } else {
                [None, None, None, None, None]
            };
            let epoch_idx = if preview { idx + 6 } else { idx };
            Ok(EvaluationInput {
                user_id: r.try_get(0)?,
                attributes: r.try_get(1)?,
                counts: if predicates.is_empty() {
                    Vec::new()
                } else {
                    r.try_get(counts_col)?
                },
                consents,
                email_hash: r.try_get(2)?,
                phone_hash: r.try_get(3)?,
                marketing_consents,
                has_active_device: if preview { r.try_get(idx + 5)? } else { false },
                epoch: r.try_get(epoch_idx)?,
            })
        })
        .collect()
}

pub async fn active_profile_count(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM identity.profiles WHERE status='active' AND erased_at IS NULL",
    )
    .fetch_one(pool)
    .await?;
    Ok(n)
}

/// Active suppressions matching the supplied hashes, keyed by channel + hash.
pub async fn active_suppressions_for_hashes(
    pool: &PgPool,
    hashes: &[Vec<u8>],
) -> Result<HashSet<(String, Vec<u8>)>> {
    if hashes.is_empty() {
        return Ok(HashSet::new());
    }
    let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT channel, recipient_hash FROM delivery.suppressions \
         WHERE recipient_hash = ANY($1::bytea[]) \
           AND (expires_at IS NULL OR expires_at > clock_timestamp())",
    )
    .bind(hashes)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

#[derive(serde::Serialize)]
pub struct Evaluation<'a> {
    pub segment_id: Uuid,
    pub user_id: &'a str,
    pub rule_version: i32,
    pub matched: bool,
    /// Input epoch captured with the evaluation; None is only for direct
    /// test/legacy helpers, never the production dirty/reconcile workers.
    pub expected_epoch: Option<i64>,
}

async fn apply_evaluations_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &[Evaluation<'_>],
    claim: Option<(&str, Uuid)>,
) -> Result<Option<(i32, i32)>> {
    let mut users: Vec<String> = rows.iter().map(|r| r.user_id.to_string()).collect();
    if let Some((user, _)) = claim {
        users.push(user.to_string());
    }
    users.sort();
    users.dedup();
    lock_user_epochs(tx, &users).await?;
    if let Some((user, lease)) = claim {
        let Some(reason) = complete_dirty_reason(&mut **tx, user, lease).await? else {
            return Ok(None);
        };
        if reason == "absence_sweep" {
            // Time-window outcomes must invalidate reconcile pages read before
            // the sweep evaluated. Advance the durable epoch in the same write
            // transaction that consumes the sweep.
            advance_user_epoch(&mut **tx, user).await?;
        }
    }
    Ok(Some(apply_evaluation_rows(&mut **tx, rows).await?))
}

/// Apply membership changes/outbox signals for already epoch-locked rows.
pub(super) async fn apply_evaluation_rows(
    tx: &mut sqlx::PgConnection,
    rows: &[Evaluation<'_>],
) -> Result<(i32, i32)> {
    if rows.is_empty() {
        return Ok((0, 0));
    }
    // Lock definitions in a consistent order. Changes to an old rule cannot
    // overwrite the new version, whose backfill is already durable.
    let transitions:Vec<(Uuid,String,i32,bool,DateTime<Utc>)>=sqlx::query_as(
        "WITH input AS (
           SELECT * FROM jsonb_to_recordset($1) AS i(
             segment_id uuid,user_id text,rule_version int,matched bool,expected_epoch bigint)
         ), defs AS MATERIALIZED (
           SELECT segment_id,rule_version,kind,membership_origin FROM segments.segment_defs
           WHERE segment_id IN (SELECT segment_id FROM input) AND status='active'
           ORDER BY segment_id FOR UPDATE
         ), current_rows AS (
           SELECT r.segment_id,r.user_id,r.rule_version,r.expected_epoch,
                  (r.matched AND (r.expected_epoch IS NULL OR p.user_id IS NOT NULL)) AS matched
           FROM (
             SELECT i.*,d.kind,d.membership_origin
             FROM input i JOIN defs d USING(segment_id,rule_version)
             LEFT JOIN segments.segment_user_epochs ue
               ON ue.user_key=sha256(convert_to(i.user_id,'UTF8'))
             WHERE (i.expected_epoch IS NULL OR COALESCE(ue.generation,0)=i.expected_epoch)
               AND ((d.kind='dynamic' AND d.membership_origin='dynamic')
                    OR (i.expected_epoch IS NULL AND d.kind='static'
                        AND d.membership_origin <> 'snapshot'))
           ) r
           LEFT JOIN identity.profiles p
             ON p.user_id=r.user_id AND p.status='active' AND p.erased_at IS NULL
         ), upserts AS (
           INSERT INTO segments.segment_membership (segment_id,user_id,rule_version,source)
           SELECT segment_id,user_id,rule_version,'evaluator' FROM current_rows WHERE matched
           ON CONFLICT (segment_id,user_id) DO UPDATE SET
             rule_version=excluded.rule_version,evaluated_at=statement_timestamp()
           RETURNING segment_id,user_id,rule_version,old.user_id IS NULL AS entered
         ), exits AS (
           DELETE FROM segments.segment_membership m USING current_rows i
           WHERE NOT i.matched AND m.segment_id=i.segment_id AND m.user_id=i.user_id
           RETURNING i.segment_id,i.user_id,i.rule_version
         ), changes AS (
           SELECT * FROM upserts WHERE entered UNION ALL SELECT *,false FROM exits
         ), counters AS (
           UPDATE segments.segment_defs d SET member_count=greatest(0,d.member_count+t.delta),
             evaluated_at=statement_timestamp(),updated_at=CASE WHEN t.delta<>0 THEN statement_timestamp() ELSE d.updated_at END
           FROM (SELECT r.segment_id,sum(CASE WHEN c.entered THEN 1 WHEN NOT c.entered THEN -1 ELSE 0 END) AS delta
                 FROM current_rows r LEFT JOIN changes c USING(segment_id,user_id) GROUP BY r.segment_id) t
           WHERE d.segment_id=t.segment_id
         ), signals AS (
           INSERT INTO journeys.journey_signals(signal_type,dedupe_key,user_id,occurred_at,payload)
           SELECT CASE WHEN entered THEN 'segment_enter' ELSE 'segment_exit' END,
             'membership:'||uuidv7()::text,user_id,statement_timestamp(),
             jsonb_build_object('segment_id',segment_id,'rule_version',rule_version) FROM changes
         )
         SELECT *,statement_timestamp() FROM changes"
    ).bind(sqlx::types::Json(rows)).fetch_all(&mut *tx).await?;
    let (mut added, mut removed) = (0, 0);
    let mut events = Vec::with_capacity(transitions.len());
    for (segment_id, user_id, rule_version, entered, at) in transitions {
        let action = if entered {
            added += 1;
            "entered"
        } else {
            removed += 1;
            "exited"
        };
        let kind = "segment.membership.changed";
        let payload = crate::delivery::outbound_envelope(
            kind,
            at,
            serde_json::json!({
                "segment_id":segment_id,"user_id":user_id,"action":action,"rule_version":rule_version,"changed_at":at
            }),
        );
        events.push(serde_json::json!({"subject_id":user_id,"dedupe_key":format!("{kind}:{}",payload["event_id"].as_str().unwrap_or_default()),"payload":payload}));
    }
    if !events.is_empty() {
        crate::delivery::enqueue_events(tx, "segment.membership.changed", &events, None).await?;
    }
    Ok((added, removed))
}

pub(super) async fn advance_user_epoch(tx: &mut sqlx::PgConnection, user: &str) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_user_epochs \
         SET generation = generation + 1 \
         WHERE user_key = sha256(convert_to($1, 'UTF8'))",
    )
    .bind(user)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

pub(super) async fn current_user_epoch_conn(
    conn: &mut sqlx::PgConnection,
    user: &str,
) -> Result<i64> {
    let epoch: Option<i64> = sqlx::query_scalar(
        "SELECT generation FROM segments.segment_user_epochs \
         WHERE user_key = sha256(convert_to($1, 'UTF8'))",
    )
    .bind(user)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(epoch.unwrap_or(0))
}

/// Current durable input epoch for one user (0 before any write).
pub async fn current_user_epoch(pool: &PgPool, user: &str) -> Result<i64> {
    let mut conn = pool.acquire().await?;
    current_user_epoch_conn(&mut conn, user).await
}

/// Publish one user's evaluations or one reconciliation page atomically.
/// Locks durable per-user epochs first (consistent lock order with ingest and
/// erasure), consumes the dirty claim, then applies only current rule-version
/// and epoch-matched rows for active profiles. On error everything rolls back.
pub async fn apply_evaluations(
    pool: &PgPool,
    rows: &[Evaluation<'_>],
    claim: Option<(&str, Uuid)>,
) -> Result<(i32, i32)> {
    let mut tx = pool.begin().await?;
    match apply_evaluations_in_tx(&mut tx, rows, claim).await? {
        Some(result) => {
            tx.commit().await?;
            Ok(result)
        }
        None => {
            tx.rollback().await?;
            Ok((0, 0))
        }
    }
}

/// Apply evaluations for a still-live dirty claim and schedule a retry with the
/// error instead of consuming the row. Rolls back all writes if the lease is
/// no longer owned or has expired.
pub async fn apply_evaluations_and_release_dirty(
    pool: &PgPool,
    rows: &[Evaluation<'_>],
    user_id: &str,
    lease_id: Uuid,
    error: &str,
) -> Result<Option<(i32, i32)>> {
    let mut tx = pool.begin().await?;
    let mut users: Vec<String> = rows.iter().map(|r| r.user_id.to_string()).collect();
    users.push(user_id.to_string());
    users.sort();
    users.dedup();
    lock_user_epochs(&mut tx, &users).await?;
    let released = sqlx::query(
        "UPDATE segments.segment_dirty_users \
         SET lease_id = NULL, lease_until = NULL, last_error = $3, \
             due_at = clock_timestamp() + interval '5 seconds' \
         WHERE user_id = $1 AND lease_id = $2 AND lease_until > clock_timestamp()",
    )
    .bind(user_id)
    .bind(lease_id)
    .bind(error)
    .execute(&mut *tx)
    .await?;
    if released.rows_affected() == 0 {
        tx.rollback().await?;
        return Ok(None);
    }
    let Some(result) = apply_evaluations_in_tx(&mut tx, rows, None).await? else {
        tx.rollback().await?;
        return Ok(None);
    };
    tx.commit().await?;
    Ok(Some(result))
}

/// Reconciliation page write guarded by the owning job claim. Returns None
/// without writes if the job was reclaimed or its lease expired.
pub async fn apply_evaluations_for_job(
    pool: &PgPool,
    rows: &[Evaluation<'_>],
    claim: JobClaim,
) -> Result<Option<(i32, i32)>> {
    let mut tx = pool.begin().await?;
    let owned: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM delivery.jobs \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing' \
           AND lease_until > clock_timestamp() FOR SHARE",
    )
    .bind(claim.job_id)
    .bind(claim.lease_id)
    .fetch_optional(&mut *tx)
    .await?;
    if owned.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    match apply_evaluations_in_tx(&mut tx, rows, None).await? {
        Some(result) => {
            tx.commit().await?;
            Ok(Some(result))
        }
        None => {
            tx.rollback().await?;
            Ok(None)
        }
    }
}
