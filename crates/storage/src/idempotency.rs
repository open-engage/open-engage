//! Admin-write idempotency replay storage (`app.idempotency_keys`).

use sqlx::PgPool;

use crate::Result;

pub type StoredKey = (String, String, String, i32, Option<Vec<u8>>);

pub async fn get_live(pool: &PgPool, key: &str) -> Result<Option<StoredKey>> {
    let row: Option<StoredKey> = sqlx::query_as(
        "SELECT method,path,request_hash,status_code,response_body FROM app.idempotency_keys
         WHERE key=$1 AND expires_at>statement_timestamp()",
    )
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn store(
    pool: &PgPool,
    key: &str,
    method: &str,
    path: &str,
    request_hash: &str,
    status_code: i32,
    response_body: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO app.idempotency_keys (key,method,path,request_hash,status_code,response_body)
         VALUES ($1,$2,$3,$4,$5,$6)
         ON CONFLICT(key) DO UPDATE SET method=excluded.method,path=excluded.path,
         request_hash=excluded.request_hash,status_code=excluded.status_code,response_body=excluded.response_body,
         created_at=excluded.created_at,expires_at=excluded.expires_at
         WHERE app.idempotency_keys.expires_at <= statement_timestamp()",
    )
    .bind(key)
    .bind(method)
    .bind(path)
    .bind(request_hash)
    .bind(status_code)
    .bind(response_body)
    .execute(pool)
    .await?;
    Ok(())
}
