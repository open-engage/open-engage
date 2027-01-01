//! Bounded snapshot reads for the columnar segmentation evaluator. All SQL
//! stays in the storage crate; results are typed rows with no user SQL.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;
use sqlx::{Postgres, QueryBuilder, Row};
use uuid::Uuid;

use crate::analytics_read::{map_sqlx, AnalyticsReadError};

use super::evaluation::{push_candidates_cte, push_consent_status_expr, Candidates};

/// Candidate identity, current-state profile inputs, consent statuses, input
/// epoch and optional preview reachability inputs for one candidate.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnarCandidateRow {
    pub user_id: String,
    pub attributes: Option<Value>,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub epoch: i64,
    pub consents: Vec<Option<String>>,
    pub marketing_consents: [Option<String>; 5],
    pub has_active_device: bool,
}

/// One root-to-member edge of the merged-profile groups for a candidate set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnarGroupMember {
    pub root_id: String,
    pub member_id: String,
}

/// Bounded keyset-paginated read of uncompacted event-log rows.
pub struct ColumnarLogQuery<'a> {
    pub user_ids: &'a [String],
    pub event_types: &'a [String],
    pub after: DateTime<Utc>,
    pub until: DateTime<Utc>,
    pub cursor: Option<(DateTime<Utc>, Uuid)>,
    pub include_properties: bool,
    pub limit: usize,
}

/// One event row from the uncompacted log or a decoded block row.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnarEventRow {
    pub occurred_at: DateTime<Utc>,
    pub event_id: Uuid,
    pub user_id: String,
    pub event_type: String,
    pub properties: Option<Value>,
}

fn invalid_limit() -> AnalyticsReadError {
    AnalyticsReadError::validation("analytics.invalid_limit", "limit must not be negative")
}

fn scan_limit_exceeded() -> AnalyticsReadError {
    AnalyticsReadError::validation(
        "analytics.pg_scan_limit_exceeded",
        "columnar snapshot read exceeded the configured row bound",
    )
}

fn capped_limit(limit: i64, cap: i64) -> Result<i64, AnalyticsReadError> {
    if limit < 0 {
        return Err(invalid_limit());
    }
    Ok(limit.min(cap))
}

fn capped_candidates<'a>(
    candidates: Candidates<'a>,
    cap: i64,
) -> Result<Candidates<'a>, AnalyticsReadError> {
    Ok(match candidates {
        Candidates::User(user) => Candidates::User(user),
        Candidates::Users(users) => Candidates::Users(users),
        Candidates::Preview(limit) => Candidates::Preview(capped_limit(limit, cap)?),
        Candidates::Reconcile {
            segment,
            after,
            limit,
        } => Candidates::Reconcile {
            segment,
            after,
            limit: capped_limit(limit, cap)?,
        },
        Candidates::Capture { after, limit } => Candidates::Capture {
            after,
            limit: capped_limit(limit, cap)?,
        },
    })
}

fn row_cap(max_rows: usize) -> i64 {
    let cap = max_rows.saturating_add(1);
    i64::try_from(cap).unwrap_or(i64::MAX)
}

async fn set_statement_timeout(
    conn: &mut PgConnection,
    statement_timeout_ms: u64,
) -> Result<(), AnalyticsReadError> {
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(format!("{}ms", statement_timeout_ms.max(1)))
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    Ok(())
}

pub(crate) async fn fetch_transaction_timestamp(
    conn: &mut PgConnection,
) -> Result<DateTime<Utc>, AnalyticsReadError> {
    let stamp: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    Ok(stamp)
}

pub(crate) async fn fetch_columnar_candidates(
    conn: &mut PgConnection,
    candidates: Candidates<'_>,
    consent_keys: &[(String, String)],
    max_rows: usize,
    statement_timeout_ms: u64,
) -> Result<Vec<ColumnarCandidateRow>, AnalyticsReadError> {
    let preview = matches!(candidates, Candidates::Preview(_));
    let cap = row_cap(max_rows);
    let capped = capped_candidates(candidates, cap)?;
    set_statement_timeout(conn, statement_timeout_ms).await?;

    let mut q = QueryBuilder::<Postgres>::new("");
    push_candidates_cte(&mut q, capped);
    q.push(" SELECT c.user_id, p.attributes, p.email_hash, p.phone_hash");
    for (channel, purpose) in consent_keys {
        q.push(", ");
        push_consent_status_expr(&mut q, "c.user_id", channel, purpose);
    }
    if preview {
        for channel in ["email", "sms", "webhook", "push", "in_app"] {
            q.push(", ");
            push_consent_status_expr(&mut q, "c.user_id", channel, "marketing");
        }
        q.push(
            ", EXISTS (SELECT 1 FROM identity.devices d \
               WHERE d.user_id=c.user_id AND d.status='active')",
        );
    }
    q.push(", COALESCE(ue.generation, 0)");
    q.push(
        " FROM candidates c \
          LEFT JOIN identity.profiles p \
            ON p.user_id=c.user_id AND p.status='active' AND p.erased_at IS NULL",
    );
    q.push(
        " LEFT JOIN segments.segment_user_epochs ue \
          ON ue.user_key=sha256(convert_to(c.user_id,'UTF8'))",
    );
    q.push(" ORDER BY c.user_id LIMIT ");
    q.push_bind(cap);

    let rows = q.build().fetch_all(&mut *conn).await.map_err(map_sqlx)?;
    if rows.len() > max_rows {
        return Err(scan_limit_exceeded());
    }
    let mut decoded = Vec::with_capacity(rows.len());
    for row in &rows {
        let user_id: String = row.try_get(0).map_err(map_sqlx)?;
        let attributes: Option<Value> = row.try_get(1).map_err(map_sqlx)?;
        let email_hash: Option<Vec<u8>> = row.try_get(2).map_err(map_sqlx)?;
        let phone_hash: Option<Vec<u8>> = row.try_get(3).map_err(map_sqlx)?;
        let mut index = 4usize;
        let mut consents = Vec::with_capacity(consent_keys.len());
        for _ in consent_keys {
            consents.push(
                row.try_get::<Option<String>, _>(index)
                    .map_err(map_sqlx)?,
            );
            index += 1;
        }
        let marketing_consents = if preview {
            let mut values: [Option<String>; 5] = [None, None, None, None, None];
            for slot in &mut values {
                *slot = row.try_get::<Option<String>, _>(index).map_err(map_sqlx)?;
                index += 1;
            }
            values
        } else {
            [None, None, None, None, None]
        };
        let has_active_device = if preview {
            let value: bool = row.try_get(index).map_err(map_sqlx)?;
            index += 1;
            value
        } else {
            false
        };
        let epoch: i64 = row.try_get(index).map_err(map_sqlx)?;
        decoded.push(ColumnarCandidateRow {
            user_id,
            attributes,
            email_hash,
            phone_hash,
            epoch,
            consents,
            marketing_consents,
            has_active_device,
        });
    }
    Ok(decoded)
}

pub(crate) async fn fetch_columnar_group_members(
    conn: &mut PgConnection,
    candidates: Candidates<'_>,
    max_rows: usize,
    statement_timeout_ms: u64,
) -> Result<Vec<ColumnarGroupMember>, AnalyticsReadError> {
    let cap = row_cap(max_rows);
    let capped = capped_candidates(candidates, cap)?;
    set_statement_timeout(conn, statement_timeout_ms).await?;

    let mut q = QueryBuilder::<Postgres>::new("");
    push_candidates_cte(&mut q, capped);
    q.push(" SELECT root_id, member_id FROM grp ORDER BY root_id, member_id LIMIT ");
    q.push_bind(cap);

    let rows = q.build().fetch_all(&mut *conn).await.map_err(map_sqlx)?;
    if rows.len() > max_rows {
        return Err(scan_limit_exceeded());
    }
    let mut decoded = Vec::with_capacity(rows.len());
    for row in &rows {
        decoded.push(ColumnarGroupMember {
            root_id: row.try_get(0).map_err(map_sqlx)?,
            member_id: row.try_get(1).map_err(map_sqlx)?,
        });
    }
    Ok(decoded)
}

pub(crate) async fn fetch_columnar_log_page(
    conn: &mut PgConnection,
    query: &ColumnarLogQuery<'_>,
    statement_timeout_ms: u64,
) -> Result<Vec<ColumnarEventRow>, AnalyticsReadError> {
    if query.user_ids.is_empty() || query.event_types.is_empty() || query.limit == 0 {
        return Ok(Vec::new());
    }
    let limit = i64::try_from(query.limit).map_err(|_| {
        AnalyticsReadError::validation("analytics.invalid_limit", "log page limit is out of range")
    })?;
    set_statement_timeout(conn, statement_timeout_ms).await?;

    let mut q = QueryBuilder::<Postgres>::new("");
    q.push("SELECT occurred_at, event_id, user_id, type");
    if query.include_properties {
        q.push(", properties");
    } else {
        q.push(", NULL::jsonb AS properties");
    }
    q.push(" FROM events.events WHERE user_id = ANY(")
        .push_bind(query.user_ids.to_vec())
        .push("::text[]) AND type = ANY(")
        .push_bind(query.event_types.to_vec())
        .push("::text[]) AND occurred_at > ")
        .push_bind(query.after)
        .push(" AND occurred_at <= ")
        .push_bind(query.until)
        .push(" AND compacted_seq IS NULL");
    if let Some((occurred_at, event_id)) = query.cursor {
        q.push(" AND (occurred_at, event_id) > (")
            .push_bind(occurred_at)
            .push(", ")
            .push_bind(event_id)
            .push(")");
    }
    q.push(" ORDER BY occurred_at ASC, event_id ASC LIMIT ")
        .push_bind(limit);

    let rows = q.build().fetch_all(&mut *conn).await.map_err(map_sqlx)?;
    let mut decoded = Vec::with_capacity(rows.len());
    for row in &rows {
        decoded.push(ColumnarEventRow {
            occurred_at: row.try_get(0).map_err(map_sqlx)?,
            event_id: row.try_get(1).map_err(map_sqlx)?,
            user_id: row.try_get(2).map_err(map_sqlx)?,
            event_type: row.try_get(3).map_err(map_sqlx)?,
            properties: row.try_get(4).map_err(map_sqlx)?,
        });
    }
    Ok(decoded)
}
