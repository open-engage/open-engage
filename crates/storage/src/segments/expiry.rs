//! SEG-004 indexed rolling-window expiry due times.
//!
//! Each evaluation refreshes `segments.segment_window_due` for the users it
//! touched. The scheduler claims due rows with `FOR UPDATE SKIP LOCKED`,
//! advances them to the next qualifying event expiry and enqueues bounded,
//! targeted absence-sweep work without bumping input epochs.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::Result;

use super::evaluation::{Candidates, EventPredicate, push_candidates_cte, push_property_filter};
use super::*;

#[derive(Debug, Clone)]
pub struct DueSegment {
    pub segment_id: Uuid,
    pub rule_version: i32,
    pub predicates: Vec<EventPredicate>,
}

async fn current_rule_version(conn: &mut PgConnection, segment_id: Uuid) -> Result<Option<i32>> {
    // Plain read (no defs lock): rule updates lock defs before clearing due
    // rows, so locking here would invert lock order with the scheduler.
    let version: Option<i32> = sqlx::query_scalar(
        "SELECT rule_version FROM segments.segment_defs \
         WHERE segment_id=$1 AND status='active'",
    )
    .bind(segment_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(version)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WindowDueOutcome {
    pub claimed: u64,
    pub enqueued: u64,
    pub advanced: u64,
}

fn dedup_predicates(predicates: &[EventPredicate]) -> Vec<EventPredicate> {
    let mut seen = BTreeSet::new();
    predicates
        .iter()
        .filter(|predicate| seen.insert(predicate.key()))
        .cloned()
        .collect()
}

/// Refresh due rows for one segment's users from currently qualifying events.
async fn refresh_window_due_conn(
    conn: &mut PgConnection,
    segment_id: Uuid,
    users: &[String],
    predicates: &[EventPredicate],
) -> Result<u64> {
    if users.is_empty() {
        return Ok(0);
    }
    let predicates = dedup_predicates(predicates);
    // Replace rather than upsert: an event that aged out (or a predicate that
    // no longer matches) must drop its due row instead of waking the user
    // forever on a stale due time.
    sqlx::query(
        "DELETE FROM segments.segment_window_due \
         WHERE segment_id = $1 AND user_id = ANY($2::text[])",
    )
    .bind(segment_id)
    .bind(users)
    .execute(&mut *conn)
    .await?;
    if predicates.is_empty() {
        return Ok(users.len() as u64);
    }
    let keys: Vec<String> = predicates.iter().map(EventPredicate::key).collect();
    let max_window = predicates
        .iter()
        .map(|predicate| predicate.window_secs)
        .max()
        .unwrap_or(0);
    let mut q = sqlx::QueryBuilder::new("");
    push_candidates_cte(&mut q, Candidates::Users(users));
    q.push(
        " INSERT INTO segments.segment_window_due \
           (user_id, segment_id, predicate_key, due_at, updated_at) \
         SELECT c.user_id, ",
    )
    .push_bind(segment_id)
    .push(
        ", k.key, k.due_at, clock_timestamp() \
         FROM candidates c \
         JOIN identity.profiles p ON p.user_id = c.user_id \
           AND p.status = 'active' AND p.erased_at IS NULL \
         CROSS JOIN LATERAL (SELECT ARRAY[",
    );
    for (index, predicate) in predicates.iter().enumerate() {
        if index > 0 {
            q.push(",");
        }
        q.push("min(CASE WHEN e.type=")
            .push_bind(predicate.event.clone())
            .push(" AND e.occurred_at > transaction_timestamp() - ")
            .push_bind(predicate.window_secs)
            .push("::bigint * interval '1 second'");
        for filter in &predicate.filters {
            q.push(" AND ");
            push_property_filter(&mut q, filter);
        }
        q.push(" THEN e.occurred_at + ")
            .push_bind(predicate.window_secs)
            .push("::bigint * interval '1 second' END)");
    }
    q.push(
        "] AS due FROM grp g JOIN events.events e ON e.user_id = g.member_id \
         WHERE g.root_id = c.user_id \
           AND e.occurred_at <= transaction_timestamp() \
           AND e.occurred_at > transaction_timestamp() - ",
    )
    .push_bind(max_window)
    .push("::bigint * interval '1 second') d \
         CROSS JOIN LATERAL unnest(")
    .push_bind(keys.clone())
    .push(
        "::text[], d.due) AS k(key, due_at) \
         WHERE k.due_at IS NOT NULL",
    );
    q.build().execute(&mut *conn).await?;
    Ok(users.len() as u64)
}

/// Refresh documented due times for the users evaluated in this batch.
pub async fn refresh_window_due_for_users(
    pool: &PgPool,
    segments: &[DueSegment],
    users: &[String],
) -> Result<u64> {
    if users.is_empty() || segments.is_empty() {
        return Ok(0);
    }
    let mut tx = pool.begin().await?;
    let mut refreshed = 0_u64;
    for segment in segments {
        // Fence due rows by the rule version whose predicates produced them;
        // a concurrent rule edit already cleared the old rows.
        if current_rule_version(&mut tx, segment.segment_id).await? != Some(segment.rule_version) {
            continue;
        }
        refreshed += refresh_window_due_conn(
            &mut tx,
            segment.segment_id,
            users,
            &segment.predicates,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(refreshed)
}

/// Remove due rows for segments that no longer use the due scheduler (for
/// example after a per-segment rollback to the legacy sweep).
pub async fn clear_window_due_for_segments(pool: &PgPool, segments: &[Uuid]) -> Result<u64> {
    if segments.is_empty() {
        return Ok(0);
    }
    let res = sqlx::query(
        "DELETE FROM segments.segment_window_due WHERE segment_id = ANY($1::uuid[])",
    )
    .bind(segments)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Bounded due-time scheduler tick: claim due rows, advance next due time and
/// enqueue targeted `absence_sweep` work through the configured runtime.
pub async fn sweep_window_due(
    pool: &PgPool,
    segments: &[DueSegment],
    runtime: SegmentRuntime,
    limit: i64,
) -> Result<WindowDueOutcome> {
    let limit = limit.max(1);
    let mut tx = pool.begin().await?;
    let rows: Vec<(String, Uuid, String)> = sqlx::query_as(
        "SELECT user_id, segment_id, predicate_key \
         FROM segments.segment_window_due \
         WHERE due_at IS NOT NULL AND due_at <= clock_timestamp() \
         ORDER BY due_at, user_id, segment_id, predicate_key \
         LIMIT $1 FOR UPDATE SKIP LOCKED",
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    if rows.is_empty() {
        tx.commit().await?;
        return Ok(WindowDueOutcome::default());
    }
    let claimed = rows.len() as u64;
    let mut grouped: BTreeMap<Uuid, BTreeSet<String>> = BTreeMap::new();
    for (user_id, segment_id, _) in rows {
        grouped.entry(segment_id).or_default().insert(user_id);
    }
    let mut enqueued = 0_u64;
    let mut advanced = 0_u64;
    let adapter = match runtime {
        SegmentRuntime::Legacy => None,
        SegmentRuntime::Durable => Some(DirtyUsers::new(DirtyUsersConfig::default())?),
    };
    for (segment_id, user_set) in grouped {
        let users: Vec<String> = user_set.into_iter().collect();
        let spec = segments
            .iter()
            .find(|segment| segment.segment_id == segment_id);
        let current = current_rule_version(&mut tx, segment_id).await?;
        match spec {
            Some(spec)
                if !spec.predicates.is_empty()
                    && current == Some(spec.rule_version) =>
            {
                advanced += refresh_window_due_conn(
                    &mut tx,
                    segment_id,
                    &users,
                    &spec.predicates,
                )
                .await?;
            }
            _ => {
                sqlx::query(
                    "DELETE FROM segments.segment_window_due \
                     WHERE segment_id = $1 AND user_id = ANY($2::text[])",
                )
                .bind(segment_id)
                .bind(&users)
                .execute(&mut *tx)
                .await?;
            }
        }
        match &adapter {
            None => {
                sqlx::query(
                    "INSERT INTO segments.segment_dirty_users \
                       (user_id, segment_ids, reason, due_at) \
                     SELECT DISTINCT u, ARRAY[$2::uuid], 'absence_sweep', clock_timestamp() \
                     FROM unnest($1::text[]) AS u \
                     ON CONFLICT (user_id) DO UPDATE SET \
                       segment_ids = CASE \
                         WHEN cardinality(segments.segment_dirty_users.segment_ids) = 0 \
                           THEN '{}'::uuid[] \
                         WHEN $2::uuid = ANY(segments.segment_dirty_users.segment_ids) \
                           THEN segments.segment_dirty_users.segment_ids \
                         ELSE array_append(segments.segment_dirty_users.segment_ids, $2::uuid) \
                       END, \
                       due_at = LEAST(segments.segment_dirty_users.due_at, clock_timestamp())",
                )
                .bind(&users)
                .bind(segment_id)
                .execute(&mut *tx)
                .await?;
                enqueued += users.len() as u64;
            }
            Some(adapter) => {
                enqueued += adapter
                    .enqueue_without_epoch(&mut tx, &users, &[segment_id], "absence_sweep")
                    .await?;
            }
        }
    }
    tx.commit().await?;
    Ok(WindowDueOutcome {
        claimed,
        enqueued,
        advanced,
    })
}
