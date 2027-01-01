//! Transactional static-membership identity moves invoked by merge/unmerge.
//! Mirrors `segments.sync_static_identity_move` (kept as a trigger fallback
//! for direct profile updates) inside the caller's identity transaction.

use sqlx::PgConnection;
use uuid::Uuid;

use crate::Result;

/// Move active static membership rows from the merged-away profile to the
/// canonical target and record provenance. Runs before the profile status
/// update so the database trigger is a no-op for service-driven merges.
pub async fn move_static_membership(
    conn: &mut PgConnection,
    original_user_id: &str,
    canonical_user_id: &str,
) -> Result<u64> {
    let affected: Vec<(Uuid,)> = sqlx::query_as(
        "INSERT INTO segments.segment_identity_moves \
           (segment_id, original_user_id, canonical_user_id, target_preexisting, \
            membership_rule_version, membership_source, matched_at, evaluated_at) \
         SELECT m.segment_id, $1, $2, \
                EXISTS (SELECT 1 FROM segments.segment_membership t \
                        WHERE t.segment_id = m.segment_id AND t.user_id = $2), \
                m.rule_version, m.source, m.matched_at, m.evaluated_at \
         FROM segments.segment_membership m \
         JOIN segments.segment_defs d ON d.segment_id = m.segment_id \
         WHERE m.user_id = $1 AND d.kind = 'static' AND d.status = 'active' \
         ON CONFLICT (segment_id, original_user_id, canonical_user_id) DO UPDATE \
           SET target_preexisting = segments.segment_identity_moves.target_preexisting \
                                    OR EXCLUDED.target_preexisting, \
               membership_rule_version = EXCLUDED.membership_rule_version, \
               membership_source = EXCLUDED.membership_source, \
               matched_at = EXCLUDED.matched_at, \
               evaluated_at = EXCLUDED.evaluated_at, \
               moved_at = clock_timestamp() \
         RETURNING segment_id",
    )
    .bind(original_user_id)
    .bind(canonical_user_id)
    .fetch_all(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_membership \
           (segment_id, user_id, rule_version, source, matched_at, evaluated_at) \
         SELECT m.segment_id, $2, m.rule_version, m.source, m.matched_at, m.evaluated_at \
         FROM segments.segment_membership m \
         JOIN segments.segment_defs d ON d.segment_id = m.segment_id \
         WHERE m.user_id = $1 AND d.kind = 'static' AND d.status = 'active' \
         ON CONFLICT (segment_id, user_id) DO NOTHING",
    )
    .bind(original_user_id)
    .bind(canonical_user_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM segments.segment_membership m \
         USING segments.segment_defs d \
         WHERE m.segment_id = d.segment_id AND m.user_id = $1 \
           AND d.kind = 'static' AND d.status = 'active'",
    )
    .bind(original_user_id)
    .execute(&mut *conn)
    .await?;
    let segments: Vec<Uuid> = affected.into_iter().map(|(id,)| id).collect();
    recount_segments(conn, &segments).await?;
    Ok(segments.len() as u64)
}

/// Restore the original static rows for an unmerge, removing the canonical
/// row only when it was not pre-existing and no other moved source remains.
/// Runs before the profile status update so the trigger fallback is a no-op.
pub async fn restore_static_membership(
    conn: &mut PgConnection,
    original_user_id: &str,
    canonical_user_id: &str,
) -> Result<u64> {
    sqlx::query(
        "DELETE FROM segments.segment_membership m \
         USING segments.segment_identity_moves im \
         WHERE im.original_user_id = $1 AND im.canonical_user_id = $2 \
           AND m.segment_id = im.segment_id AND m.user_id = im.canonical_user_id \
           AND NOT im.target_preexisting \
           AND NOT EXISTS ( \
             SELECT 1 FROM segments.segment_identity_moves other \
             WHERE other.segment_id = im.segment_id \
               AND other.canonical_user_id = im.canonical_user_id \
               AND NOT (other.original_user_id = im.original_user_id \
                        AND other.canonical_user_id = im.canonical_user_id))",
    )
    .bind(original_user_id)
    .bind(canonical_user_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_membership \
           (segment_id, user_id, rule_version, source, matched_at, evaluated_at) \
         SELECT im.segment_id, im.original_user_id, im.membership_rule_version, \
                im.membership_source, im.matched_at, im.evaluated_at \
         FROM segments.segment_identity_moves im \
         WHERE im.original_user_id = $1 AND im.canonical_user_id = $2 \
         ON CONFLICT (segment_id, user_id) DO NOTHING",
    )
    .bind(original_user_id)
    .bind(canonical_user_id)
    .execute(&mut *conn)
    .await?;
    let affected: Vec<(Uuid,)> = sqlx::query_as(
        "DELETE FROM segments.segment_identity_moves \
         WHERE original_user_id = $1 AND canonical_user_id = $2 \
         RETURNING segment_id",
    )
    .bind(original_user_id)
    .bind(canonical_user_id)
    .fetch_all(&mut *conn)
    .await?;
    let segments: Vec<Uuid> = affected.into_iter().map(|(id,)| id).collect();
    recount_segments(conn, &segments).await?;
    Ok(segments.len() as u64)
}

async fn recount_segments(conn: &mut PgConnection, segments: &[Uuid]) -> Result<()> {
    if segments.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "UPDATE segments.segment_defs d SET \
           member_count = (SELECT count(*) FROM segments.segment_membership m \
                           WHERE m.segment_id = d.segment_id), \
           updated_at = clock_timestamp() \
         WHERE d.segment_id = ANY($1)",
    )
    .bind(segments)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
