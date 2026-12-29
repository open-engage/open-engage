use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

use super::*;

/// Aggregate every requested window against a single statement timestamp.
/// The same query drives an individual user, a preview, and a reconcile page.
pub struct EvaluationInput {
    pub user_id: String,
    pub attributes: Option<Value>,
    pub counts: Vec<i64>,
    pub consents: Vec<Option<String>>,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub marketing_consents: [Option<String>; 4],
    pub has_active_device: bool,
}

pub enum Candidates<'a> {
    User(&'a str),
    Preview(i64),
    Reconcile {
        segment: Uuid,
        after: Option<&'a str>,
        limit: i64,
    },
}

pub async fn evaluation_inputs(
    pool: &PgPool,
    candidates: Candidates<'_>,
    predicates: &[(String, i64)],
    consent_preds: &[(String, String, String)],
) -> Result<Vec<EvaluationInput>> {
    use sqlx::QueryBuilder;
    let preview = matches!(candidates, Candidates::Preview(_));
    let mut q = QueryBuilder::new("WITH candidates AS (");
    match candidates {
        Candidates::User(user) => {
            q.push("SELECT ").push_bind(user).push("::text AS user_id");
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
    }
    q.push(") SELECT c.user_id, p.attributes, p.email_hash, p.phone_hash");
    if !predicates.is_empty() {
        q.push(", counts.values");
    }
    for (channel, purpose, _) in consent_preds {
        q.push(", (SELECT ic.status FROM identity.consents ic WHERE ic.user_id=c.user_id AND ic.channel=")
            .push_bind(channel.clone())
            .push(" AND ic.purpose=")
            .push_bind(purpose.clone())
            .push(" ORDER BY ic.occurred_at DESC, ic.recorded_at DESC, ic.consent_id DESC LIMIT 1)");
    }
    if preview {
        for channel in ["email", "sms", "webhook", "push"] {
            q.push(", (SELECT ic.status FROM identity.consents ic WHERE ic.user_id=c.user_id AND ic.channel=")
                .push_bind(channel.to_string())
                .push(" AND ic.purpose='marketing' ORDER BY ic.occurred_at DESC, ic.recorded_at DESC, ic.consent_id DESC LIMIT 1)");
        }
        q.push(", EXISTS (SELECT 1 FROM identity.devices d WHERE d.user_id=c.user_id AND d.status='active')");
    }
    q.push(" FROM candidates c LEFT JOIN identity.profiles p ON p.user_id=c.user_id AND p.status='active' AND p.erased_at IS NULL");
    if let Some(max_window) = predicates.iter().map(|(_, w)| *w).max() {
        q.push(" CROSS JOIN LATERAL (SELECT ARRAY[");
        for (i, (event, window)) in predicates.iter().enumerate() {
            if i > 0 {
                q.push(",");
            }
            q.push("count(*) FILTER (WHERE type=")
                .push_bind(event)
                .push(" AND occurred_at > statement_timestamp() - ")
                .push_bind(*window)
                .push("::bigint * interval '1 second')");
        }
        q.push("] AS values FROM events.events WHERE user_id=c.user_id AND occurred_at <= statement_timestamp() AND occurred_at > statement_timestamp() - ")
            .push_bind(max_window).push("::bigint * interval '1 second') counts");
    }
    q.push(" ORDER BY c.user_id");
    let rows = q.build().fetch_all(pool).await?;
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
                [email, sms, webhook, push]
            } else {
                [None, None, None, None]
            };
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
                has_active_device: if preview { r.try_get(idx + 4)? } else { false },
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
}

/// Publish one user's evaluations or one reconciliation page atomically.
/// Consuming the claim first fences superseded workers. On error the deletion
/// rolls back along with counters, journey signals and delivery jobs.
pub async fn apply_evaluations(
    pool: &PgPool,
    rows: &[Evaluation<'_>],
    claim: Option<(&str, Uuid)>,
) -> Result<(i32, i32)> {
    let mut tx = pool.begin().await?;
    if let Some((user, lease)) = claim {
        if !complete_dirty(&mut *tx, user, lease).await? {
            tx.rollback().await?;
            return Ok((0, 0));
        }
    }
    if rows.is_empty() {
        tx.commit().await?;
        return Ok((0, 0));
    }
    // Lock definitions in a consistent order. Changes to an old rule cannot
    // overwrite the new version, whose backfill is already durable.
    let transitions:Vec<(Uuid,String,i32,bool,DateTime<Utc>)>=sqlx::query_as(
        "WITH input AS (
           SELECT * FROM jsonb_to_recordset($1) AS i(segment_id uuid,user_id text,rule_version int,matched bool)
         ), defs AS MATERIALIZED (
           SELECT segment_id,rule_version FROM segments.segment_defs
           WHERE segment_id IN (SELECT segment_id FROM input) AND status='active'
           ORDER BY segment_id FOR UPDATE
         ), current_rows AS (
           SELECT i.* FROM input i JOIN defs USING(segment_id,rule_version)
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
        crate::delivery::enqueue_events(&mut tx, "segment.membership.changed", &events, None)
            .await?;
    }
    tx.commit().await?;
    Ok((added, removed))
}
