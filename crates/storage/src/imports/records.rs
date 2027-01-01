use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{Result, StorageError};

// ---------------------------------------------------------------------------
// Identity writes (import-side; see seam note at top)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ProfileOutcome {
    Created(String),
    Matched(String),
    Merged {
        survivor: String,
        merged_away: String,
    },
    Conflict,
    Erased,
}

/// Read-only resolution used by dry-run: returns (outcome-kind, user_id).
pub async fn resolve_readonly(
    conn: &mut PgConnection,
    identifiers: &[(String, String)],
) -> Result<(String, Option<String>)> {
    let mut owners: Vec<String> = Vec::new();
    for (ty, stored) in identifiers {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT i.user_id, p.status FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = $1 AND i.value = $2",
        )
        .bind(ty)
        .bind(stored)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((uid, status)) = row {
            if status == "erased" {
                return Ok(("erased".into(), Some(uid)));
            }
            let effective = follow_merged(conn, &uid).await?;
            if !owners.contains(&effective) {
                owners.push(effective);
            }
        }
    }
    Ok(match owners.len() {
        0 => ("created".into(), None),
        1 => ("matched".into(), owners.into_iter().next()),
        _ => ("conflict".into(), None),
    })
}

/// Diff-aware variant of [`resolve_readonly`] used by import counters:
/// additionally reports `merged` for the auto-mergeable anonymous→known
/// association and `unchanged` when every incoming identifier already
/// belongs to the matched profile and all incoming attributes already hold
/// the stored values.
pub async fn resolve_readonly_diff(
    conn: &mut PgConnection,
    identifiers: &[(String, String)],
    attributes: &serde_json::Map<String, Value>,
) -> Result<(String, Option<String>)> {
    let mut owners: Vec<String> = Vec::new();
    let mut identifier_owners: Vec<Option<String>> = Vec::with_capacity(identifiers.len());
    for (ty, stored) in identifiers {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT i.user_id, p.status FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = $1 AND i.value = $2",
        )
        .bind(ty)
        .bind(stored)
        .fetch_optional(&mut *conn)
        .await?;
        match row {
            Some((uid, status)) => {
                if status == "erased" {
                    return Ok(("erased".into(), Some(uid)));
                }
                let effective = follow_merged(conn, &uid).await?;
                identifier_owners.push(Some(effective.clone()));
                if !owners.contains(&effective) {
                    owners.push(effective);
                }
            }
            None => identifier_owners.push(None),
        }
    }
    match owners.len() {
        0 => Ok(("created".into(), None)),
        1 => {
            let Some(owner) = owners.into_iter().next() else {
                return Ok(("created".into(), None));
            };
            let all_present = identifier_owners
                .iter()
                .all(|o| o.as_deref() == Some(owner.as_str()));
            if all_present {
                let stored_attrs: Option<Value> = sqlx::query_scalar(
                    "SELECT attributes FROM identity.profiles WHERE user_id = $1",
                )
                .bind(&owner)
                .fetch_optional(&mut *conn)
                .await?;
                let unchanged = stored_attrs
                    .as_ref()
                    .and_then(Value::as_object)
                    .is_some_and(|stored| attributes.iter().all(|(k, v)| stored.get(k) == Some(v)));
                if unchanged {
                    return Ok(("unchanged".into(), Some(owner)));
                }
            }
            Ok(("matched".into(), Some(owner)))
        }
        _ => {
            // Mirror upsert_profile: anonymous→known is the only auto-merge.
            let mut anon_owner: Option<String> = None;
            for (ty, stored) in identifiers {
                if ty == "anonymous_id" {
                    if let Some(uid) = lookup_owner(conn, ty, stored).await? {
                        anon_owner = Some(follow_merged(conn, &uid).await?);
                    }
                }
            }
            let known: Vec<String> = owners
                .iter()
                .filter(|o| Some(*o) != anon_owner.as_ref())
                .cloned()
                .collect();
            if let (Some(anon), 1) = (&anon_owner, known.len()) {
                if *anon != known[0] {
                    return Ok(("merged".into(), Some(known[0].clone())));
                }
                return Ok(("matched".into(), Some(known[0].clone())));
            }
            Ok(("conflict".into(), None))
        }
    }
}

async fn follow_merged(conn: &mut PgConnection, user_id: &str) -> Result<String> {
    let mut cur = user_id.to_string();
    for _ in 0..16 {
        let row: Option<(Option<String>, String)> =
            sqlx::query_as("SELECT merged_into, status FROM identity.profiles WHERE user_id = $1")
                .bind(&cur)
                .fetch_optional(&mut *conn)
                .await?;
        match row {
            Some((Some(into), _)) if into != cur => cur = into,
            _ => break,
        }
    }
    Ok(cur)
}

/// Create-or-update the canonical profile for a row's identifiers.
/// `identifiers` are (type, stored_value, expires_at_opt_hours_days) with
/// `anonymous_days` applied for anonymous_id by the caller via expires param.
/// Attributes are merge-style UNLESS `write_null_keys` contains the key (then
/// explicit JSON null is written). Email/phone hashes update the profile row.
pub async fn upsert_profile(
    conn: &mut PgConnection,
    identifiers: &[(String, String)],
    anonymous_expires_at: Option<DateTime<Utc>>,
    attributes: &Value,
    write_null_keys: &[String],
    email_hash_hex: Option<&str>,
    phone_hash_hex: Option<&str>,
) -> Result<ProfileOutcome> {
    // Resolve owners.
    let mut owners: Vec<String> = Vec::new();
    let mut erased = false;
    for (ty, stored) in identifiers {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT i.user_id, p.status FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = $1 AND i.value = $2",
        )
        .bind(ty)
        .bind(stored)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((uid, status)) = row {
            if status == "erased" {
                erased = true;
            }
            let effective = follow_merged(conn, &uid).await?;
            if !owners.contains(&effective) {
                owners.push(effective);
            }
        }
    }
    if erased {
        return Ok(ProfileOutcome::Erased);
    }
    if owners.len() > 1 {
        // Deterministic anonymous->known association is the only auto-merge:
        // detect an anonymous owner distinct from a known-identifier owner.
        let anon_owner: Option<String> = {
            let mut found = None;
            for (ty, stored) in identifiers {
                if ty == "anonymous_id" {
                    if let Some(uid) = lookup_owner(conn, ty, stored).await? {
                        found = Some(follow_merged(conn, &uid).await?);
                    }
                }
            }
            found
        };
        let known_owners: Vec<String> = owners
            .iter()
            .filter(|o| Some(*o) != anon_owner.as_ref())
            .cloned()
            .collect();
        if let (Some(anon), 1) = (anon_owner, known_owners.len()) {
            let survivor = known_owners[0].clone();
            if anon != survivor {
                merge_anonymous_into(conn, &anon, &survivor, identifiers).await?;
                let uid = survivor.clone();
                attach_identifiers(conn, &uid, identifiers, anonymous_expires_at).await?;
                merge_attributes(
                    conn,
                    &uid,
                    attributes,
                    write_null_keys,
                    email_hash_hex,
                    phone_hash_hex,
                )
                .await?;
                return Ok(ProfileOutcome::Merged {
                    survivor: uid,
                    merged_away: anon,
                });
            }
        }
        return Ok(ProfileOutcome::Conflict);
    }

    let user_id = if let Some(uid) = owners.into_iter().next() {
        uid
    } else {
        let uid = format!("usr_{}", Uuid::now_v7());
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes, email_hash, phone_hash) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(&uid)
        .bind(attributes)
        .bind(email_hash_hex.and_then(|h| hex::decode(h).ok()))
        .bind(phone_hash_hex.and_then(|h| hex::decode(h).ok()))
        .execute(&mut *conn)
        .await?;
        attach_identifiers(conn, &uid, identifiers, anonymous_expires_at).await?;
        return Ok(ProfileOutcome::Created(uid));
    };

    attach_identifiers(conn, &user_id, identifiers, anonymous_expires_at).await?;
    merge_attributes(
        conn,
        &user_id,
        attributes,
        write_null_keys,
        email_hash_hex,
        phone_hash_hex,
    )
    .await?;
    Ok(ProfileOutcome::Matched(user_id))
}

async fn lookup_owner(conn: &mut PgConnection, ty: &str, stored: &str) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT user_id FROM identity.identifiers WHERE identifier_type = $1 AND value = $2",
    )
    .bind(ty)
    .bind(stored)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| r.0))
}

async fn attach_identifiers(
    conn: &mut PgConnection,
    user_id: &str,
    identifiers: &[(String, String)],
    anonymous_expires_at: Option<DateTime<Utc>>,
) -> Result<()> {
    for (ty, stored) in identifiers {
        let expires = if ty == "anonymous_id" {
            anonymous_expires_at
        } else {
            None
        };
        sqlx::query(
            "INSERT INTO identity.identifiers (identifier_type, value, user_id, expires_at) \
             VALUES ($1,$2,$3,$4) \
             ON CONFLICT (identifier_type, value) DO UPDATE \
               SET last_seen_at = clock_timestamp(), \
                   expires_at = EXCLUDED.expires_at, updated_at = clock_timestamp() \
             WHERE identity.identifiers.user_id = $3",
        )
        .bind(ty)
        .bind(stored)
        .bind(user_id)
        .bind(expires)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

async fn merge_anonymous_into(
    conn: &mut PgConnection,
    anon: &str,
    survivor: &str,
    identifiers: &[(String, String)],
) -> Result<()> {
    // Move identifiers still owned by the anonymous profile to the survivor.
    sqlx::query(
        "UPDATE identity.identifiers SET user_id = $1, updated_at = clock_timestamp() \
         WHERE user_id = $2",
    )
    .bind(survivor)
    .bind(anon)
    .execute(&mut *conn)
    .await?;
    // Merge non-conflicting attributes from the anonymous profile.
    sqlx::query(
        "UPDATE identity.profiles t SET attributes = t.attributes || \
           (SELECT attributes FROM identity.profiles s WHERE s.user_id = $2), \
           updated_at = clock_timestamp() \
         WHERE t.user_id = $1",
    )
    .bind(survivor)
    .bind(anon)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE identity.profiles SET status='merged', merged_into = $1, updated_at = clock_timestamp() \
         WHERE user_id = $2",
    )
    .bind(survivor)
    .bind(anon)
    .execute(&mut *conn)
    .await?;
    let (ity, ival) = identifiers
        .iter()
        .find(|(t, _)| t == "anonymous_id")
        .map(|(t, v)| (t.clone(), v.clone()))
        .unwrap_or_default();
    sqlx::query(
        "INSERT INTO identity.merge_log \
         (action, status, source_user_id, target_user_id, trigger_type, identifier_type, identifier_value, provenance) \
         VALUES ('merge','applied',$1,$2,'identify',$3,$4, \
                 jsonb_build_object('reason','deterministic_anonymous_association','via','import'))",
    )
    .bind(anon)
    .bind(survivor)
    .bind(if ity.is_empty() { None } else { Some(ity) })
    .bind(if ival.is_empty() { None } else { Some(ival) })
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn merge_attributes(
    conn: &mut PgConnection,
    user_id: &str,
    attributes: &Value,
    write_null_keys: &[String],
    email_hash_hex: Option<&str>,
    phone_hash_hex: Option<&str>,
) -> Result<()> {
    // Nulls are dropped by the engine unless write_null; keep them here too.
    let mut filtered = serde_json::Map::new();
    if let Value::Object(map) = attributes {
        for (k, v) in map {
            if v.is_null() && !write_null_keys.iter().any(|w| w == k) {
                continue;
            }
            filtered.insert(k.clone(), v.clone());
        }
    }
    let attrs = Value::Object(filtered);
    sqlx::query(
        "UPDATE identity.profiles SET attributes = attributes || $2, \
         email_hash = COALESCE($3, email_hash), phone_hash = COALESCE($4, phone_hash), \
         last_seen_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(&attrs)
    .bind(email_hash_hex.and_then(|h| hex::decode(h).ok()))
    .bind(phone_hash_hex.and_then(|h| hex::decode(h).ok()))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// PII vault (engine encrypts; storage persists)
// ---------------------------------------------------------------------------

pub struct VaultRow {
    pub key_id: Uuid,
    pub wrapped_dek: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub auth_tag: Vec<u8>,
    pub destroyed_at: Option<DateTime<Utc>>,
}

pub async fn get_vault(conn: &mut PgConnection, user_id: &str) -> Result<Option<VaultRow>> {
    let row = sqlx::query(
        "SELECT key_id, wrapped_dek, ciphertext, nonce, auth_tag, destroyed_at \
         FROM identity.pii_vault WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(&mut *conn)
    .await?;
    match row {
        Some(r) => {
            use sqlx::Row;
            Ok(Some(VaultRow {
                key_id: r.try_get("key_id")?,
                wrapped_dek: r
                    .try_get::<Option<Vec<u8>>, _>("wrapped_dek")?
                    .unwrap_or_default(),
                ciphertext: r
                    .try_get::<Option<Vec<u8>>, _>("ciphertext")?
                    .unwrap_or_default(),
                nonce: r
                    .try_get::<Option<Vec<u8>>, _>("nonce")?
                    .unwrap_or_default(),
                auth_tag: r
                    .try_get::<Option<Vec<u8>>, _>("auth_tag")?
                    .unwrap_or_default(),
                destroyed_at: r.try_get("destroyed_at")?,
            }))
        }
        None => Ok(None),
    }
}

pub async fn insert_vault(
    conn: &mut PgConnection,
    user_id: &str,
    key_id: Uuid,
    wrapped_dek: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    auth_tag: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.pii_vault (user_id, key_id, wrapped_dek, ciphertext, nonce, auth_tag) \
         VALUES ($1,$2,$3,$4,$5,$6) \
         ON CONFLICT (user_id) DO UPDATE SET wrapped_dek = EXCLUDED.wrapped_dek, \
           ciphertext = EXCLUDED.ciphertext, nonce = EXCLUDED.nonce, auth_tag = EXCLUDED.auth_tag \
           WHERE identity.pii_vault.destroyed_at IS NULL",
    )
    .bind(user_id)
    .bind(key_id)
    .bind(wrapped_dek)
    .bind(ciphertext)
    .bind(nonce)
    .bind(auth_tag)
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE identity.profiles SET pii_ref = $2 WHERE user_id = $1 AND pii_ref IS NULL")
        .bind(user_id)
        .bind(key_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Events (import source, dedupe-first per 03 §6.2)
// ---------------------------------------------------------------------------

/// Ensure the daily partition for `day` (YYYYMMDD validated by caller format).
pub async fn ensure_event_partition(conn: &mut PgConnection, day: &str) -> Result<()> {
    let date = chrono::NaiveDate::parse_from_str(day, "%Y%m%d")
        .map_err(|_| StorageError::Invalid("bad partition day".into()))?;
    crate::maintenance::ensure_event_partition(conn, date).await?;
    Ok(())
}

/// Insert dedupe + event. Returns true when a new event row was inserted.
#[allow(clippy::too_many_arguments)]
pub async fn insert_import_event(
    conn: &mut PgConnection,
    event_id: Uuid,
    occurred_at: DateTime<Utc>,
    user_id: &str,
    event_type: &str,
    properties: &Value,
    message_id: Option<&str>,
    anonymous_id: Option<&str>,
    import_id: Uuid,
) -> Result<bool> {
    let dedupe: Option<(Uuid,)> = sqlx::query_as(
        "INSERT INTO events.ingest_dedupe (event_id, message_id, received_at) \
         VALUES ($1, $2, clock_timestamp()) ON CONFLICT DO NOTHING RETURNING event_id",
    )
    .bind(event_id)
    .bind(message_id)
    .fetch_optional(&mut *conn)
    .await?;
    if dedupe.is_none() {
        return Ok(false);
    }
    let mut props = properties.clone();
    if let Value::Object(map) = &mut props {
        map.insert(
            "__import_id".to_string(),
            Value::String(import_id.to_string()),
        );
    }
    let stored: Option<(DateTime<Utc>,)> = sqlx::query_as(
        "INSERT INTO events.events \
         (occurred_at, event_id, user_id, type, received_at, properties, message_id, anonymous_id, source) \
         VALUES ($1,$2,$3,$4,clock_timestamp(),$5,$6,$7,'import') \
         ON CONFLICT (occurred_at, event_id) DO NOTHING \
         RETURNING occurred_at",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user_id)
    .bind(event_type)
    .bind(&props)
    .bind(message_id)
    .bind(anonymous_id)
    .fetch_optional(&mut *conn)
    .await?;
    match stored {
        Some((occurred_at,)) => {
            crate::identity_projection::record_customer_event(
                &mut *conn,
                user_id,
                event_type,
                occurred_at,
            )
            .await?;
            Ok(true)
        }
        None => Ok(false),
    }
}

pub async fn event_exists(
    conn: &mut PgConnection,
    occurred_at: DateTime<Utc>,
    event_id: Uuid,
) -> Result<bool> {
    let row: Option<(i32,)> = sqlx::query_as(
        "SELECT 1 FROM events.events WHERE occurred_at = $1 AND event_id = $2 AND source = 'import' LIMIT 1",
    )
    .bind(occurred_at)
    .bind(event_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.is_some())
}

pub async fn dedupe_or_event_exists(
    conn: &mut PgConnection,
    event_id: Uuid,
    occurred_at: DateTime<Utc>,
) -> Result<bool> {
    let d: Option<(i32,)> =
        sqlx::query_as("SELECT 1 FROM events.ingest_dedupe WHERE event_id = $1 LIMIT 1")
            .bind(event_id)
            .fetch_optional(&mut *conn)
            .await?;
    if d.is_some() {
        return Ok(true);
    }
    event_exists(conn, occurred_at, event_id).await
}
