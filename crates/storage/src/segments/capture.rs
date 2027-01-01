//! Rule-snapshot capture transaction statements (CORE-004 SQL drain).

use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::Result;

pub async fn lock_capture_target(
    conn: &mut PgConnection,
    target_id: Uuid,
) -> Result<Option<(String, String, String, String)>> {
    let row: Option<(String, String, String, String)> = sqlx::query_as(
        "SELECT kind, membership_origin, membership_status, planner_mode \
         FROM segments.segment_defs WHERE segment_id = $1 FOR UPDATE",
    )
    .bind(target_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

pub async fn latest_capture_snapshot(
    conn: &mut PgConnection,
    target_id: Uuid,
) -> Result<Option<(Uuid, Option<Value>, String)>> {
    let row: Option<(Uuid, Option<Value>, String)> = sqlx::query_as(
        "SELECT snapshot_id, source_rule, status FROM segments.segment_snapshots \
         WHERE target_segment_id = $1 AND capture_kind = 'rule' \
         ORDER BY started_at DESC, snapshot_id DESC LIMIT 1",
    )
    .bind(target_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

/// Mark provenance running, target pending (clear error) and drop old membership.
pub async fn begin_capture(
    conn: &mut PgConnection,
    snapshot_id: Uuid,
    target_id: Uuid,
) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_snapshots SET status='running', \
           started_at=COALESCE(started_at, clock_timestamp()), error=NULL \
         WHERE snapshot_id=$1",
    )
    .bind(snapshot_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_defs SET membership_status='pending', capture_error=NULL, \
           updated_at=clock_timestamp() WHERE segment_id=$1",
    )
    .bind(target_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM segments.segment_membership WHERE segment_id=$1")
        .bind(target_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub async fn insert_captured_membership(
    conn: &mut PgConnection,
    target_id: Uuid,
    matched: &[String],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO segments.segment_membership \
           (segment_id, user_id, rule_version, source) \
         SELECT $1, m.user_id, 1, 'snapshot' \
         FROM unnest($2::text[]) AS m(user_id) \
         JOIN identity.profiles p ON p.user_id = m.user_id \
           AND p.status='active' AND p.erased_at IS NULL \
         ON CONFLICT (segment_id, user_id) DO NOTHING",
    )
    .bind(target_id)
    .bind(matched)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn complete_capture(
    conn: &mut PgConnection,
    target_id: Uuid,
    snapshot_id: Uuid,
    count: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_defs SET member_count=$2, \
           evaluated_at=transaction_timestamp(), captured_at=transaction_timestamp(), \
           membership_status='ready', capture_error=NULL, updated_at=transaction_timestamp() \
         WHERE segment_id=$1",
    )
    .bind(target_id)
    .bind(count)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE segments.segment_snapshots SET status='completed', member_count=$2, \
           completed_at=transaction_timestamp(), error=NULL WHERE snapshot_id=$1",
    )
    .bind(snapshot_id)
    .bind(count)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
