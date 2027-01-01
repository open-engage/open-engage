//! Identity storage queries (CARD-004). All SQL for profiles, identifiers,
//! merge_log, consents, pii_vault, suppressions and the audit chain lives
//! here; the engine orchestrates transactions over `&mut PgConnection`.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::{PgConnection, PgPool, Postgres};
use sqlx::Executor;
use sqlx::Row;
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone)]
pub struct ProfileRow {
    pub user_id: String,
    pub pii_ref: Option<Uuid>,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub attributes: Value,
    pub status: String,
    pub merged_into: Option<String>,
    pub erased_at: Option<DateTime<Utc>>,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct IdentifierRow {
    pub identifier_type: String,
    pub value: String,
    pub user_id: String,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct VaultRow {
    pub key_id: Uuid,
    pub wrap_key_id: String,
    pub wrapped_dek: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub auth_tag: Vec<u8>,
    pub destroyed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct MergeLogRow {
    pub merge_id: Uuid,
    pub action: String,
    pub status: String,
    pub source_user_id: String,
    pub target_user_id: String,
    pub reverts_merge_id: Option<Uuid>,
    pub trigger_type: String,
    pub identifier_type: Option<String>,
    pub identifier_value: Option<String>,
    pub source_before: Option<Value>,
    pub target_before: Option<Value>,
    pub source_after: Option<Value>,
    pub target_after: Option<Value>,
    pub provenance: Value,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ConsentRow {
    pub consent_id: Uuid,
    pub user_id: String,
    pub channel: String,
    pub purpose: String,
    pub status: String,
    pub source: String,
    pub occurred_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
}

pub(crate) const PROFILE_COLS: &str = "user_id, pii_ref, email_hash, phone_hash, attributes, \
    status, merged_into, erased_at, first_seen_at, last_seen_at, created_at, updated_at";

pub(crate) fn map_profile(
    row: &sqlx::postgres::PgRow,
) -> std::result::Result<ProfileRow, sqlx::Error> {
    Ok(ProfileRow {
        user_id: row.try_get(0)?,
        pii_ref: row.try_get(1)?,
        email_hash: row.try_get(2)?,
        phone_hash: row.try_get(3)?,
        attributes: row.try_get(4)?,
        status: row.try_get(5)?,
        merged_into: row.try_get(6)?,
        erased_at: row.try_get(7)?,
        first_seen_at: row.try_get(8)?,
        last_seen_at: row.try_get(9)?,
        created_at: row.try_get(10)?,
        updated_at: row.try_get(11)?,
    })
}

pub async fn get_profile(conn: &mut PgConnection, user_id: &str) -> Result<Option<ProfileRow>> {
    let sql = format!("SELECT {PROFILE_COLS} FROM identity.profiles WHERE user_id = $1");
    let row = sqlx::query(&sql).bind(user_id).fetch_optional(conn).await?;
    match row {
        Some(r) => Ok(Some(map_profile(&r)?)),
        None => Ok(None),
    }
}

/// Lock profiles in deterministic `user_id` order (deadlock avoidance).
pub async fn lock_profiles(
    conn: &mut PgConnection,
    user_ids: &[String],
) -> Result<Vec<ProfileRow>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT {PROFILE_COLS} FROM identity.profiles \
         WHERE user_id = ANY($1::text[]) ORDER BY user_id FOR UPDATE"
    );
    let rows = sqlx::query(&sql).bind(user_ids).fetch_all(conn).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        out.push(map_profile(r)?);
    }
    Ok(out)
}

pub async fn insert_profile(
    conn: &mut PgConnection,
    user_id: &str,
    attributes: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO NOTHING",
    )
    .bind(user_id)
    .bind(attributes)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn update_attributes(
    conn: &mut PgConnection,
    user_id: &str,
    attributes: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.profiles SET attributes = $2, updated_at = clock_timestamp() \
         WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(attributes)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn set_hashes(
    conn: &mut PgConnection,
    user_id: &str,
    email_hash: Option<&[u8]>,
    phone_hash: Option<&[u8]>,
) -> Result<()> {
    if let Some(h) = email_hash {
        sqlx::query(
            "UPDATE identity.profiles SET email_hash = $2, updated_at = clock_timestamp() \
             WHERE user_id = $1 AND (email_hash IS DISTINCT FROM $2)",
        )
        .bind(user_id)
        .bind(h)
        .execute(&mut *conn)
        .await?;
    }
    if let Some(h) = phone_hash {
        sqlx::query(
            "UPDATE identity.profiles SET phone_hash = $2, updated_at = clock_timestamp() \
             WHERE user_id = $1 AND (phone_hash IS DISTINCT FROM $2)",
        )
        .bind(user_id)
        .bind(h)
        .execute(conn)
        .await?;
    }
    Ok(())
}

pub async fn set_pii_ref(conn: &mut PgConnection, user_id: &str, key_id: Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE identity.profiles SET pii_ref = $2, updated_at = clock_timestamp() \
         WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(key_id)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn touch_profile(conn: &mut PgConnection, user_id: &str) -> Result<()> {
    sqlx::query(
        "UPDATE identity.profiles SET last_seen_at = clock_timestamp(), \
         updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn mark_merged(conn: &mut PgConnection, user_id: &str, target: &str) -> Result<()> {
    // STO-008: never merge into or from an erased subject.
    let erased: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM identity.erased_subjects \
         WHERE subject_id = ANY($1::text[]))",
    )
    .bind(vec![user_id.to_string(), target.to_string()])
    .fetch_one(&mut *conn)
    .await?;
    if erased {
        return Err(crate::StorageError::Conflict("subject_erased".to_string()));
    }
    sqlx::query(
        "UPDATE identity.profiles SET status = 'merged', merged_into = $2, \
         updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(target)
    .execute(conn)
    .await?;
    Ok(())
}

/// Restore a profile row from a merge snapshot (unmerge). Hashes are raw
/// 32-byte digests decoded by the caller from hex.
pub async fn restore_profile(
    conn: &mut PgConnection,
    user_id: &str,
    attributes: &Value,
    email_hash: Option<&[u8]>,
    phone_hash: Option<&[u8]>,
    pii_ref: Option<Uuid>,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.profiles SET status = 'active', merged_into = NULL, \
         attributes = $2, email_hash = $3, phone_hash = $4, pii_ref = $5, \
         updated_at = clock_timestamp() WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(attributes)
    .bind(email_hash)
    .bind(phone_hash)
    .bind(pii_ref)
    .execute(conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------- identifiers

pub async fn find_identifier(
    conn: &mut PgConnection,
    identifier_type: &str,
    value: &str,
) -> Result<Option<IdentifierRow>> {
    let row = sqlx::query(
        "SELECT identifier_type, value, user_id, expires_at, created_at \
         FROM identity.identifiers WHERE identifier_type = $1 AND value = $2",
    )
    .bind(identifier_type)
    .bind(value)
    .fetch_optional(conn)
    .await?;
    match row {
        Some(r) => Ok(Some(IdentifierRow {
            identifier_type: r.try_get(0)?,
            value: r.try_get(1)?,
            user_id: r.try_get(2)?,
            expires_at: r.try_get(3)?,
            created_at: r.try_get(4)?,
        })),
        None => Ok(None),
    }
}

/// Returns true when a new row was inserted.
pub async fn insert_identifier(
    conn: &mut PgConnection,
    identifier_type: &str,
    value: &str,
    user_id: &str,
    expires_at: Option<DateTime<Utc>>,
) -> Result<bool> {
    let row = sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id, expires_at) \
         VALUES ($1, $2, $3, $4) ON CONFLICT (identifier_type, value) DO NOTHING \
         RETURNING identifier_type",
    )
    .bind(identifier_type)
    .bind(value)
    .bind(user_id)
    .bind(expires_at)
    .fetch_optional(conn)
    .await?;
    Ok(row.is_some())
}

pub async fn refresh_identifier(
    conn: &mut PgConnection,
    identifier_type: &str,
    value: &str,
    user_id: &str,
    expires_at: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.identifiers SET last_seen_at = clock_timestamp(), \
         expires_at = $4, updated_at = clock_timestamp() \
         WHERE identifier_type = $1 AND value = $2 AND user_id = $3",
    )
    .bind(identifier_type)
    .bind(value)
    .bind(user_id)
    .bind(expires_at)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn delete_identifier(
    conn: &mut PgConnection,
    identifier_type: &str,
    value: &str,
) -> Result<()> {
    sqlx::query("DELETE FROM identity.identifiers WHERE identifier_type = $1 AND value = $2")
        .bind(identifier_type)
        .bind(value)
        .execute(conn)
        .await?;
    Ok(())
}

pub async fn list_identifiers(
    conn: &mut PgConnection,
    user_id: &str,
) -> Result<Vec<IdentifierRow>> {
    let rows = sqlx::query(
        "SELECT identifier_type, value, user_id, expires_at, created_at \
         FROM identity.identifiers WHERE user_id = $1 \
         ORDER BY created_at, identifier_type, value",
    )
    .bind(user_id)
    .fetch_all(conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        out.push(IdentifierRow {
            identifier_type: r.try_get(0)?,
            value: r.try_get(1)?,
            user_id: r.try_get(2)?,
            expires_at: r.try_get(3)?,
            created_at: r.try_get(4)?,
        });
    }
    Ok(out)
}

pub async fn move_identifiers(
    conn: &mut PgConnection,
    from_user: &str,
    to_user: &str,
) -> Result<i64> {
    let res = sqlx::query(
        "UPDATE identity.identifiers SET user_id = $2, updated_at = clock_timestamp() \
         WHERE user_id = $1",
    )
    .bind(from_user)
    .bind(to_user)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() as i64)
}

pub async fn move_identifier_back(
    conn: &mut PgConnection,
    identifier_type: &str,
    value: &str,
    to_user: &str,
    from_user: &str,
) -> Result<i64> {
    let res = sqlx::query(
        "UPDATE identity.identifiers SET user_id = $3, updated_at = clock_timestamp() \
         WHERE identifier_type = $1 AND value = $2 AND user_id = $4",
    )
    .bind(identifier_type)
    .bind(value)
    .bind(to_user)
    .bind(from_user)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() as i64)
}

// ---------------------------------------------------------------- vault

pub async fn get_vault(conn: &mut PgConnection, user_id: &str) -> Result<Option<VaultRow>> {
    let row = sqlx::query(
        "SELECT key_id, wrap_key_id, wrapped_dek, ciphertext, nonce, auth_tag, destroyed_at \
         FROM identity.pii_vault WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(conn)
    .await?;
    match row {
        Some(r) => {
            let wrapped_dek: Option<Vec<u8>> = r.try_get(2)?;
            let ciphertext: Option<Vec<u8>> = r.try_get(3)?;
            let nonce: Option<Vec<u8>> = r.try_get(4)?;
            let auth_tag: Option<Vec<u8>> = r.try_get(5)?;
            Ok(Some(VaultRow {
                key_id: r.try_get(0)?,
                wrap_key_id: r.try_get(1)?,
                wrapped_dek: wrapped_dek.unwrap_or_default(),
                ciphertext: ciphertext.unwrap_or_default(),
                nonce: nonce.unwrap_or_default(),
                auth_tag: auth_tag.unwrap_or_default(),
                destroyed_at: r.try_get(6)?,
            }))
        }
        None => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_vault(
    conn: &mut PgConnection,
    user_id: &str,
    key_id: Uuid,
    wrap_key_id: &str,
    wrapped_dek: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    auth_tag: &[u8],
) -> Result<Option<Uuid>> {
    let row = sqlx::query(
        "INSERT INTO identity.pii_vault \
         (user_id, key_id, wrap_key_id, wrapped_dek, ciphertext, nonce, auth_tag, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp()) \
         ON CONFLICT (user_id) DO UPDATE SET \
           wrap_key_id = EXCLUDED.wrap_key_id, \
           wrapped_dek = EXCLUDED.wrapped_dek, \
           ciphertext = EXCLUDED.ciphertext, \
           nonce = EXCLUDED.nonce, \
           auth_tag = EXCLUDED.auth_tag, \
           key_version = identity.pii_vault.key_version + 1, \
           updated_at = clock_timestamp() \
         WHERE identity.pii_vault.destroyed_at IS NULL \
         RETURNING key_id",
    )
    .bind(user_id)
    .bind(key_id)
    .bind(wrap_key_id)
    .bind(wrapped_dek)
    .bind(ciphertext)
    .bind(nonce)
    .bind(auth_tag)
    .fetch_optional(conn)
    .await?;
    match row {
        Some(r) => Ok(Some(r.try_get(0)?)),
        None => Ok(None),
    }
}

// ---------------------------------------------------------------- merge_log

#[allow(clippy::too_many_arguments)]
pub async fn insert_merge_log(
    conn: &mut PgConnection,
    action: &str,
    status: &str,
    source_user_id: &str,
    target_user_id: &str,
    reverts_merge_id: Option<Uuid>,
    trigger_type: &str,
    identifier_type: Option<&str>,
    identifier_value: Option<&str>,
    source_before: Option<&Value>,
    target_before: Option<&Value>,
    source_after: Option<&Value>,
    target_after: Option<&Value>,
    provenance: &Value,
    created_by: Option<&str>,
) -> Result<Uuid> {
    let row: (Uuid,) = sqlx::query_as(
        "INSERT INTO identity.merge_log \
         (action, status, source_user_id, target_user_id, reverts_merge_id, \
          trigger_type, identifier_type, identifier_value, source_before, \
          target_before, source_after, target_after, provenance, created_by) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) \
         RETURNING merge_id",
    )
    .bind(action)
    .bind(status)
    .bind(source_user_id)
    .bind(target_user_id)
    .bind(reverts_merge_id)
    .bind(trigger_type)
    .bind(identifier_type)
    .bind(identifier_value)
    .bind(source_before)
    .bind(target_before)
    .bind(source_after)
    .bind(target_after)
    .bind(provenance)
    .bind(created_by)
    .fetch_one(conn)
    .await?;
    Ok(row.0)
}

const MERGE_COLS: &str = "merge_id, action, status, source_user_id, target_user_id, \
    reverts_merge_id, trigger_type, identifier_type, identifier_value, \
    source_before, target_before, source_after, target_after, provenance, \
    created_by, created_at";

fn map_merge(row: &sqlx::postgres::PgRow) -> std::result::Result<MergeLogRow, sqlx::Error> {
    Ok(MergeLogRow {
        merge_id: row.try_get(0)?,
        action: row.try_get(1)?,
        status: row.try_get(2)?,
        source_user_id: row.try_get(3)?,
        target_user_id: row.try_get(4)?,
        reverts_merge_id: row.try_get(5)?,
        trigger_type: row.try_get(6)?,
        identifier_type: row.try_get(7)?,
        identifier_value: row.try_get(8)?,
        source_before: row.try_get(9)?,
        target_before: row.try_get(10)?,
        source_after: row.try_get(11)?,
        target_after: row.try_get(12)?,
        provenance: row.try_get(13)?,
        created_by: row.try_get(14)?,
        created_at: row.try_get(15)?,
    })
}

pub async fn get_merge_log(conn: &mut PgConnection, merge_id: Uuid) -> Result<Option<MergeLogRow>> {
    let sql = format!("SELECT {MERGE_COLS} FROM identity.merge_log WHERE merge_id = $1");
    let row = sqlx::query(&sql)
        .bind(merge_id)
        .fetch_optional(conn)
        .await?;
    match row {
        Some(r) => Ok(Some(map_merge(&r)?)),
        None => Ok(None),
    }
}

pub async fn later_applied_merge_exists(
    conn: &mut PgConnection,
    after: DateTime<Utc>,
    exclude_id: Uuid,
    user_a: &str,
    user_b: &str,
) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.merge_log \
         WHERE action = 'merge' AND status = 'applied' AND merge_id <> $3 \
           AND created_at >= $4 \
           AND (source_user_id IN ($1, $2) OR target_user_id IN ($1, $2)))",
    )
    .bind(user_a)
    .bind(user_b)
    .bind(exclude_id)
    .bind(after)
    .fetch_one(conn)
    .await?;
    Ok(row.0)
}

pub async fn mark_merge_reverted(
    conn: &mut PgConnection,
    merge_id: Uuid,
    actor: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.merge_log SET status = 'reverted', \
         reverted_at = clock_timestamp(), reverted_by = $2 WHERE merge_id = $1",
    )
    .bind(merge_id)
    .bind(actor)
    .execute(conn)
    .await?;
    Ok(())
}

/// Merge group: the user plus every profile that (transitively) merged into
/// it, per schema-notes §5.6 recursive CTE.
pub async fn merge_group(conn: &mut PgConnection, user_id: &str) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "WITH RECURSIVE grp AS ( \
           SELECT user_id FROM identity.profiles WHERE user_id = $1 \
           UNION \
           SELECT p.user_id FROM identity.profiles p \
           JOIN grp ON p.merged_into = grp.user_id WHERE p.status = 'merged' \
         ) SELECT user_id FROM grp",
    )
    .bind(user_id)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

/// Additive deduplicated tag update; atomic per profile and audit-logged in
/// the same transaction. Erasure deletes the profile row (and tags with it).
pub async fn add_profile_tags(
    pool: &PgPool,
    user_id: &str,
    tags: &[String],
    actor: &str,
) -> Result<Vec<String>> {
    let mut tx = pool.begin().await?;
    let row: Option<(String, Vec<String>)> = sqlx::query_as(
        "UPDATE identity.profiles SET \
           tags = ARRAY(SELECT DISTINCT unnest(tags || $2::text[]) ORDER BY 1), \
           updated_at = clock_timestamp() \
         WHERE user_id = $1 AND status = 'active' \
         RETURNING status, tags",
    )
    .bind(user_id)
    .bind(tags)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((_, merged)) = row else {
        let current: Option<(String,)> =
            sqlx::query_as("SELECT status FROM identity.profiles WHERE user_id = $1")
                .bind(user_id)
                .fetch_optional(&mut *tx)
                .await?;
        tx.rollback().await?;
        return match current {
            Some((status,)) if status == "erased" => {
                Err(crate::StorageError::Conflict("user_erased".into()))
            }
            Some(_) => Err(crate::StorageError::Conflict("profile_not_active".into())),
            None => Err(crate::StorageError::NotFound("profile_not_found".into())),
        };
    };
    crate::security::append_audit(
        &mut tx,
        &crate::security::NewAudit {
            event_type: "profile.tagged".to_string(),
            actor_type: if actor.starts_with("user:") {
                "user".to_string()
            } else if actor.starts_with("api_key:") {
                "api_key".to_string()
            } else {
                "system".to_string()
            },
            actor_id: Some(actor.to_string()),
            subject_type: Some("profile".to_string()),
            subject_id: Some(user_id.to_string()),
            payload: serde_json::json!({"added": tags, "tags": merged}),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(merged)
}

// ---------------------------------------------------------------- consents

fn map_consent(row: &sqlx::postgres::PgRow) -> std::result::Result<ConsentRow, sqlx::Error> {
    Ok(ConsentRow {
        consent_id: row.try_get(0)?,
        user_id: row.try_get(1)?,
        channel: row.try_get(2)?,
        purpose: row.try_get(3)?,
        status: row.try_get(4)?,
        source: row.try_get(5)?,
        occurred_at: row.try_get(6)?,
        recorded_at: row.try_get(7)?,
    })
}

pub async fn insert_unsubscribe_consent(conn: &mut PgConnection, user_id: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.consents (user_id,channel,purpose,status,source,occurred_at) \
         VALUES ($1,'email','marketing','denied','system',clock_timestamp())",
    )
    .bind(user_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_consent(
    conn: &mut PgConnection,
    user_id: &str,
    channel: &str,
    purpose: &str,
    status: &str,
    source: &str,
    occurred_at: DateTime<Utc>,
    actor: Option<&str>,
    evidence: &Value,
) -> Result<ConsentRow> {
    let row = sqlx::query(
        "INSERT INTO identity.consents \
         (user_id, channel, purpose, status, source, occurred_at, actor, evidence) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) \
         RETURNING consent_id, user_id, channel, purpose, status, source, occurred_at, recorded_at",
    )
    .bind(user_id)
    .bind(channel)
    .bind(purpose)
    .bind(status)
    .bind(source)
    .bind(occurred_at)
    .bind(actor)
    .bind(evidence)
    .fetch_one(conn)
    .await?;
    Ok(map_consent(&row)?)
}

pub async fn list_consents(
    conn: &mut PgConnection,
    user_id: &str,
    history: bool,
    limit: i64,
    offset: i64,
) -> Result<Vec<ConsentRow>> {
    let sql = if history {
        "SELECT consent_id, user_id, channel, purpose, status, source, occurred_at, recorded_at \
         FROM identity.consents WHERE user_id = $1 \
         ORDER BY occurred_at DESC, recorded_at DESC, consent_id DESC LIMIT $2 OFFSET $3"
    } else {
        "SELECT DISTINCT ON (channel, purpose) \
           consent_id, user_id, channel, purpose, status, source, occurred_at, recorded_at \
         FROM identity.consents WHERE user_id = $1 \
         ORDER BY channel, purpose, occurred_at DESC, recorded_at DESC, consent_id DESC"
    };
    let rows = if history {
        sqlx::query(sql)
            .bind(user_id)
            .bind(limit)
            .bind(offset)
            .fetch_all(conn)
            .await?
    } else {
        sqlx::query(sql).bind(user_id).fetch_all(conn).await?
    };
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        out.push(map_consent(r)?);
    }
    if !history {
        out.truncate(limit.max(0) as usize);
        // offset in latest-mode re-slices deterministically ordered output
        if offset > 0 {
            out = out.into_iter().skip(offset as usize).collect();
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------- suppressions

pub async fn insert_suppression(
    conn: &mut PgConnection,
    channel: &str,
    recipient_hash: &[u8],
    reason: &str,
    source: &str,
    expires_at: Option<DateTime<Utc>>,
    metadata: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO delivery.suppressions \
         (channel, recipient_hash, reason, source, expires_at, metadata) \
         VALUES ($1,$2,$3,$4,$5,$6) \
         ON CONFLICT (channel, recipient_hash) DO UPDATE SET \
           reason = EXCLUDED.reason, source = EXCLUDED.source, \
           expires_at = EXCLUDED.expires_at",
    )
    .bind(channel)
    .bind(recipient_hash)
    .bind(reason)
    .bind(source)
    .bind(expires_at)
    .bind(metadata)
    .execute(conn)
    .await?;
    Ok(())
}

/// (channel, reason) rows for any of the candidate recipient hashes.
pub async fn list_suppressions(
    conn: &mut PgConnection,
    recipient_hashes: &[Vec<u8>],
) -> Result<Vec<(String, String)>> {
    if recipient_hashes.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT channel, reason FROM delivery.suppressions \
         WHERE recipient_hash = ANY($1::bytea[]) \
           AND (expires_at IS NULL OR expires_at > clock_timestamp()) \
         ORDER BY channel, reason",
    )
    .bind(recipient_hashes)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

pub async fn cancel_open_runs(conn: &mut PgConnection, user_id: &str) -> Result<i64> {
    let res = sqlx::query(
        "UPDATE journeys.journey_runs SET status = 'exited', \
         ended_at = clock_timestamp(), end_reason = 'suppressed', \
         updated_at = clock_timestamp() \
         WHERE user_id = $1 AND status IN ('running', 'waiting')",
    )
    .bind(user_id)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() as i64)
}

// ---------------------------------------------------------------- counts

pub async fn count_events(conn: &mut PgConnection, user_id: &str) -> Result<i64> {
    let row: (i64,) = sqlx::query_as("SELECT count(*) FROM events.events WHERE user_id = $1")
        .bind(user_id)
        .fetch_one(conn)
        .await?;
    Ok(row.0)
}

pub async fn profile_is_erased<'e, E>(exec: E, user_id: &str) -> Result<bool>
where
    E: Executor<'e, Database = Postgres>,
{
    let erased: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM identity.profiles \
          WHERE user_id = $1 AND (status = 'erased' OR erased_at IS NOT NULL))",
    )
    .bind(user_id)
    .fetch_one(exec)
    .await?;
    Ok(erased)
}

pub async fn profile_timezone<'e, E>(exec: E, user_id: &str) -> Result<Option<String>>
where
    E: Executor<'e, Database = Postgres>,
{
    let tz: Option<String> = sqlx::query_scalar(
        "SELECT attributes->>'timezone' FROM identity.profiles WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(exec)
    .await?
    .flatten();
    Ok(tz)
}

pub async fn count_events_for_group(conn: &mut PgConnection, user_ids: &[String]) -> Result<i64> {
    if user_ids.is_empty() {
        return Ok(0);
    }
    let row: (i64,) =
        sqlx::query_as("SELECT count(*) FROM events.events WHERE user_id = ANY($1::text[])")
            .bind(user_ids)
            .fetch_one(conn)
            .await?;
    Ok(row.0)
}

pub async fn count_consents(conn: &mut PgConnection, user_id: &str) -> Result<i64> {
    let row: (i64,) = sqlx::query_as("SELECT count(*) FROM identity.consents WHERE user_id = $1")
        .bind(user_id)
        .fetch_one(conn)
        .await?;
    Ok(row.0)
}

pub async fn count_memberships(conn: &mut PgConnection, user_id: &str) -> Result<i64> {
    let row: (i64,) =
        sqlx::query_as("SELECT count(*) FROM segments.segment_membership WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(conn)
            .await?;
    Ok(row.0)
}

pub async fn count_open_runs(conn: &mut PgConnection, user_id: &str) -> Result<i64> {
    let row: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM journeys.journey_runs \
         WHERE user_id = $1 AND status IN ('running', 'waiting')",
    )
    .bind(user_id)
    .fetch_one(conn)
    .await?;
    Ok(row.0)
}

// ---------------------------------------------------------------- ID-001 customer ids

pub const IDENTITY_OUTBOX_ENV: &str = "OPENENGAGE_IDENTITY_OUTBOX";

pub fn identity_outbox_enabled() -> bool {
    std::env::var(IDENTITY_OUTBOX_ENV)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

/// Stable UUID for a profile id: `usr_<uuid>` carries its UUID forward;
/// arbitrary legacy ids get a generated UUIDv7 persisted in customer_ids.
pub fn customer_uuid_for_user_id(user_id: &str) -> Uuid {
    if let Some(hex) = user_id.strip_prefix("usr_") {
        if hex.len() == 32 {
            if let Ok(parsed) = Uuid::parse_str(hex) {
                return parsed;
            }
        }
    }
    Uuid::now_v7()
}

pub async fn customer_id_uuid(conn: &mut PgConnection, user_id: &str) -> Result<Option<Uuid>> {
    let row: Option<(Uuid,)> =
        sqlx::query_as("SELECT customer_id FROM identity.customer_ids WHERE user_id = $1")
            .bind(user_id)
            .fetch_optional(conn)
            .await?;
    Ok(row.map(|r| r.0))
}

pub async fn ensure_customer_id(conn: &mut PgConnection, user_id: &str) -> Result<Uuid> {
    if let Some(uuid) = customer_id_uuid(&mut *conn, user_id).await? {
        return Ok(uuid);
    }
    let candidate = customer_uuid_for_user_id(user_id);
    let row: (Uuid,) = sqlx::query_as(
        "INSERT INTO identity.customer_ids (user_id, customer_id, source) \
         VALUES ($1, $2, 'resolved') \
         ON CONFLICT (user_id) DO UPDATE SET user_id = EXCLUDED.user_id \
         RETURNING customer_id",
    )
    .bind(user_id)
    .bind(candidate)
    .fetch_one(&mut *conn)
    .await?;
    Ok(row.0)
}

pub async fn user_id_for_customer_id(
    conn: &mut PgConnection,
    customer_id: Uuid,
) -> Result<Option<String>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT user_id FROM identity.customer_ids WHERE customer_id = $1")
            .bind(customer_id)
            .fetch_optional(conn)
            .await?;
    Ok(row.map(|r| r.0))
}

/// Canonical merge root for a profile id (follows `merged_into` upstream).
pub async fn canonical_user_id(conn: &mut PgConnection, user_id: &str) -> Result<String> {
    let row: Option<(String,)> = sqlx::query_as(
        "WITH RECURSIVE up AS ( \
           SELECT $1::text AS uid, 0 AS depth \
           UNION ALL \
           SELECT p.merged_into, up.depth + 1 \
           FROM up JOIN identity.profiles p ON p.user_id = up.uid \
           WHERE p.status = 'merged' AND p.merged_into IS NOT NULL \
             AND p.merged_into <> up.uid AND up.depth < 100 \
         ) SELECT uid FROM up ORDER BY depth DESC LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| r.0).unwrap_or_else(|| user_id.to_string()))
}

/// Canonical root plus every merged descendant (merge-group aware reads).
pub async fn merge_group_canonical(conn: &mut PgConnection, user_id: &str) -> Result<Vec<String>> {
    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT user_id FROM identity.resolve_merge_group($1) ORDER BY user_id")
            .bind(user_id)
            .fetch_all(conn)
            .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

/// Latest consent across the canonical merge group, ordered per spec.
pub async fn effective_consent_row(
    conn: &mut PgConnection,
    user_id: &str,
    channel: &str,
    purpose: &str,
) -> Result<Option<ConsentRow>> {
    let sql = format!(
        "SELECT consent_id, user_id, channel, purpose, status, source, occurred_at, recorded_at \
         FROM identity.consents \
         WHERE user_id IN (SELECT user_id FROM identity.resolve_merge_group($1)) \
           AND channel = $2 AND purpose = $3 \
         ORDER BY occurred_at DESC, recorded_at DESC, consent_id DESC LIMIT 1"
    );
    let row = sqlx::query(&sql)
        .bind(user_id)
        .bind(channel)
        .bind(purpose)
        .fetch_optional(conn)
        .await?;
    match row {
        Some(r) => Ok(Some(map_consent(&r)?)),
        None => Ok(None),
    }
}

pub async fn enqueue_identity_outbox(
    conn: &mut PgConnection,
    topic: &str,
    payload: &Value,
) -> Result<bool> {
    if !identity_outbox_enabled() {
        return Ok(false);
    }
    sqlx::query("INSERT INTO ops.outbox (topic, payload) VALUES ($1, $2)")
        .bind(topic)
        .bind(payload)
        .execute(conn)
        .await?;
    Ok(true)
}

/// Lock a merge_log row for explicit quarantine disposition.
pub async fn lock_merge_log(
    conn: &mut PgConnection,
    merge_id: Uuid,
) -> Result<Option<MergeLogRow>> {
    let sql = format!("SELECT {MERGE_COLS} FROM identity.merge_log WHERE merge_id = $1 FOR UPDATE");
    let row = sqlx::query(&sql)
        .bind(merge_id)
        .fetch_optional(conn)
        .await?;
    match row {
        Some(r) => Ok(Some(map_merge(&r)?)),
        None => Ok(None),
    }
}

pub async fn set_quarantine_status(
    conn: &mut PgConnection,
    merge_id: Uuid,
    status: &str,
    provenance: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE identity.merge_log SET status = $2, provenance = $3 \
         WHERE merge_id = $1 AND action = 'quarantine'",
    )
    .bind(merge_id)
    .bind(status)
    .bind(provenance)
    .execute(conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------- audit chain

/// Append a hash-chained audit entry (schema-notes §2.1 pattern).
pub async fn insert_audit(
    conn: &mut PgConnection,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
    subject_type: Option<&str>,
    subject_id: Option<&str>,
    payload: &Value,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('app.audit_log', 0))")
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "WITH params AS ( \
           SELECT $1::text AS event_type, $2::text AS actor_type, \
                  $3::text AS actor_id, $4::text AS subject_type, \
                  $5::text AS subject_id, $6::jsonb AS payload, \
                  clock_timestamp() AS created_at \
         ), next AS ( \
           SELECT p.*, \
                  COALESCE((SELECT max(a.seq) FROM app.audit_log a), 0) + 1 AS seq, \
                  COALESCE((SELECT a.entry_hash FROM app.audit_log a \
                            ORDER BY a.seq DESC LIMIT 1), repeat('0', 64)) AS prev_hash \
           FROM params p \
         ), hashed AS ( \
           SELECT n.*, \
                  encode(sha256(convert_to( \
                      n.prev_hash || '|' || n.seq::text || '|' || n.event_type \
                      || '|' || COALESCE(n.subject_type, '') || '|' || COALESCE(n.subject_id, '') \
                      || '|' || n.payload::text \
                      || '|' || to_char(n.created_at AT TIME ZONE 'UTC', \
                           'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), 'UTF8')), 'hex') AS entry_hash \
           FROM next n \
         ) \
         INSERT INTO app.audit_log \
           (seq, event_type, actor_type, actor_id, subject_type, subject_id, \
            payload, prev_hash, entry_hash, created_at) \
         SELECT seq, event_type, actor_type, actor_id, subject_type, subject_id, \
                payload, prev_hash, entry_hash, created_at FROM hashed",
    )
    .bind(event_type)
    .bind(actor_type)
    .bind(actor_id)
    .bind(subject_type)
    .bind(subject_id)
    .bind(payload)
    .execute(conn)
    .await?;
    Ok(())
}
