//! Admin-write idempotency claim and replay storage (`app.idempotency_keys`).

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use crate::Result;

pub type StoredKey = (String, String, String, i32, Option<Vec<u8>>);

/// Fencing token returned to the request that owns an in-flight reservation.
/// It keeps all replay identity fields together so completion and release can
/// only act on the exact request that acquired the row.
pub struct IdempotencyClaim<'a> {
    key: &'a str,
    method: &'a str,
    path: &'a str,
    request_hash: &'a str,
    created_at: DateTime<Utc>,
}

/// Atomically claims an absent or expired replay key. In-flight claims use the
/// otherwise-unreachable HTTP status 100 and expire after five minutes; the
/// returned creation timestamp fences completion by the process that claimed it.
pub async fn claim<'a>(
    pool: &PgPool,
    key: &'a str,
    method: &'a str,
    path: &'a str,
    request_hash: &'a str,
) -> Result<Option<IdempotencyClaim<'a>>> {
    let claimed_at: Option<DateTime<Utc>> = sqlx::query_scalar(
        "INSERT INTO app.idempotency_keys \
         (key,method,path,request_hash,status_code,response_body,created_at,expires_at) \
         VALUES ($1,$2,$3,$4,100,NULL,clock_timestamp(),clock_timestamp()+interval '5 minutes') \
         ON CONFLICT(key) DO UPDATE SET \
         method=excluded.method,path=excluded.path,request_hash=excluded.request_hash, \
         status_code=100,response_body=NULL,created_at=clock_timestamp(), \
         expires_at=clock_timestamp()+interval '5 minutes' \
         WHERE app.idempotency_keys.expires_at <= statement_timestamp() \
         RETURNING created_at",
    )
    .bind(key)
    .bind(method)
    .bind(path)
    .bind(request_hash)
    .fetch_optional(pool)
    .await?;
    Ok(claimed_at.map(|created_at| IdempotencyClaim {
        key,
        method,
        path,
        request_hash,
        created_at,
    }))
}

pub async fn get_live(pool: &PgPool, key: &str) -> Result<Option<StoredKey>> {
    let row: Option<StoredKey> = sqlx::query_as(
        "SELECT method,path,request_hash,status_code,response_body FROM app.idempotency_keys \
         WHERE key=$1 AND expires_at>statement_timestamp()",
    )
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// Completes only the reservation owned by `claimed_at`, then retains the
/// replay for 24 hours. A stale request cannot overwrite a later reservation.
pub async fn complete(
    pool: &PgPool,
    claim: &IdempotencyClaim<'_>,
    status_code: i32,
    response_body: &[u8],
) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE app.idempotency_keys \
         SET status_code=$6,response_body=$7,expires_at=statement_timestamp()+interval '24 hours' \
         WHERE key=$1 AND method=$2 AND path=$3 AND request_hash=$4 AND created_at=$5 \
           AND status_code=100 AND response_body IS NULL",
    )
    .bind(claim.key)
    .bind(claim.method)
    .bind(claim.path)
    .bind(claim.request_hash)
    .bind(claim.created_at)
    .bind(status_code)
    .bind(response_body)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Releases a reservation for a response that must not be replayed (5xx or a
/// non-JSON response). The claim timestamp fences a late cleanup from a newer
/// request using the same key.
pub async fn release(pool: &PgPool, claim: &IdempotencyClaim<'_>) -> Result<bool> {
    let result = sqlx::query(
        "DELETE FROM app.idempotency_keys \
         WHERE key=$1 AND created_at=$2 AND status_code=100 AND response_body IS NULL",
    )
    .bind(claim.key)
    .bind(claim.created_at)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}
