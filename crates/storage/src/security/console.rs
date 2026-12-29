use sqlx::postgres::PgPool;

use crate::Result;

// ---------------------------------------------------------------------------
// Users (console login)
// ---------------------------------------------------------------------------

pub async fn find_user_by_email(
    pool: &PgPool,
    email: &str,
) -> Result<Option<(uuid::Uuid, String, Option<String>, String)>> {
    let row: Option<(uuid::Uuid, String, Option<String>, String)> = sqlx::query_as(
        "SELECT user_id, email, password_hash, status FROM app.users WHERE email=$1",
    )
    .bind(email)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn find_user_by_id(
    pool: &PgPool,
    user_id: uuid::Uuid,
) -> Result<Option<(String, String)>> {
    let row: Option<(String, String)> =
        sqlx::query_as("SELECT email, status FROM app.users WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(pool)
            .await?;
    Ok(row)
}

/// Console identity row: user profile fields plus the current single-org
/// role (None when the user has no role assignment).
#[derive(Debug, Clone)]
pub struct ConsoleUser {
    pub email: String,
    pub display_name: Option<String>,
    pub status: String,
    pub role: Option<String>,
}

pub async fn find_console_user(pool: &PgPool, user_id: uuid::Uuid) -> Result<Option<ConsoleUser>> {
    let row: Option<(String, Option<String>, String, Option<String>)> = sqlx::query_as(
        "SELECT u.email, u.display_name, u.status, r.role \
           FROM app.users u LEFT JOIN app.roles r ON r.user_id = u.user_id \
          WHERE u.user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(email, display_name, status, role)| ConsoleUser {
        email,
        display_name,
        status,
        role,
    }))
}

pub async fn user_role(pool: &PgPool, user_id: uuid::Uuid) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as("SELECT role FROM app.roles WHERE user_id=$1")
        .bind(user_id)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| r.0))
}

pub async fn touch_last_login(pool: &PgPool, user_id: uuid::Uuid) -> Result<()> {
    sqlx::query("UPDATE app.users SET last_login_at=clock_timestamp() WHERE user_id=$1")
        .bind(user_id)
        .execute(pool)
        .await?;
    Ok(())
}
