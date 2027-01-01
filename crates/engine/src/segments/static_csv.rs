use std::collections::HashSet;

use sqlx::PgPool;

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

// ---- static CSV members ----

#[derive(Debug, Clone)]
pub struct CsvRowError {
    pub index: usize,
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Default)]
pub struct StaticImportOutcome {
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub errors: Vec<CsvRowError>,
}

/// Mirrors the `segment_membership.user_id` check: 1-128 characters and no
/// whitespace. Rejected at row level before any insert can fail the upload.
fn invalid_static_user_id(uid: &str) -> Option<&'static str> {
    if uid.chars().any(char::is_whitespace) {
        Some("user_id must not contain whitespace")
    } else if uid.chars().count() > 128 {
        Some("user_id must be at most 128 characters")
    } else {
        None
    }
}

/// Parses a `text/csv` body with a `user_id` header column (extra columns
/// ignored). Returns rows in file order on a well-formed header.
pub fn parse_static_csv(body: &str) -> std::result::Result<Vec<String>, String> {
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .flexible(true)
        .from_reader(body.as_bytes());
    let mut columns = reader
        .headers()
        .map_err(|_| "invalid csv header")?
        .iter()
        .enumerate()
        .filter(|(_, name)| *name == "user_id");
    let index = columns.next().ok_or("missing user_id header")?.0;
    if columns.next().is_some() {
        return Err("duplicate user_id header".into());
    }
    let mut rows = Vec::new();
    let mut record = csv::StringRecord::new();
    while reader
        .read_record(&mut record)
        .map_err(|_| "invalid csv record")?
    {
        if rows.len() >= 100_000 {
            return Err("csv exceeds 100000 rows".into());
        }
        rows.push(record.get(index).unwrap_or_default().to_owned());
    }
    Ok(rows)
}

/// Validates and imports static members. Caller pre-checks the segment is
/// static (422 mapping lives at the HTTP edge via `kind`). Profile and
/// existing-membership lookups are batched (no per-row queries).
pub async fn import_static_members(
    pool: &PgPool,
    segment: &store::Segment,
    csv_body: &str,
) -> Result<StaticImportOutcome> {
    let rows = parse_static_csv(csv_body).map_err(EngineError::InvalidInput)?;
    let mut outcome = StaticImportOutcome {
        received: rows.len(),
        ..Default::default()
    };
    // Pass 1: blank rows and in-file duplicates (first occurrence wins).
    let mut seen: HashSet<String> = HashSet::new();
    let mut candidates: Vec<(usize, String)> = Vec::new();
    for (i, uid) in rows.into_iter().enumerate() {
        if uid.is_empty() {
            outcome.rejected += 1;
            outcome.errors.push(CsvRowError {
                index: i,
                field: "user_id".into(),
                code: "invalid_payload".into(),
                message: "blank user_id".into(),
            });
            continue;
        }
        if let Some(message) = invalid_static_user_id(&uid) {
            outcome.rejected += 1;
            outcome.errors.push(CsvRowError {
                index: i,
                field: "user_id".into(),
                code: "invalid_payload".into(),
                message: message.into(),
            });
            continue;
        }
        if !seen.insert(uid.clone()) {
            outcome.duplicates += 1;
            continue;
        }
        candidates.push((i, uid));
    }
    // Pass 2: classify and insert in one locked transaction so count and
    // report agree even under concurrent erasure/merge/upload.
    let ids: Vec<String> = candidates.iter().map(|(_, u)| u.clone()).collect();
    let imported = store::import_static_candidates(pool, segment.segment_id, &ids).await?;
    outcome.accepted = imported.inserted as usize;
    for (i, uid) in candidates {
        if imported.existing.contains(&uid) {
            outcome.duplicates += 1;
            continue;
        }
        match imported.profiles.get(&uid) {
            None => {
                outcome.rejected += 1;
                outcome.errors.push(CsvRowError {
                    index: i,
                    field: "user_id".into(),
                    code: "profile_not_found".into(),
                    message: format!("no profile exists for user_id '{uid}'"),
                });
            }
            Some((_, true)) => {
                outcome.rejected += 1;
                outcome.errors.push(CsvRowError {
                    index: i,
                    field: "user_id".into(),
                    code: "user_erased".into(),
                    message: format!("profile '{uid}' is erased"),
                });
            }
            Some((status, _)) if status != "active" => {
                outcome.rejected += 1;
                outcome.errors.push(CsvRowError {
                    index: i,
                    field: "user_id".into(),
                    code: if status == "merged" {
                        "profile_merged".into()
                    } else {
                        "profile_not_active".into()
                    },
                    message: format!("profile '{uid}' is not active (status {status})"),
                });
            }
            Some(_) => {}
        }
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::invalid_static_user_id;

    #[test]
    fn rejects_ids_outside_membership_check_constraints() {
        assert_eq!(invalid_static_user_id("usr_1"), None);
        assert_eq!(invalid_static_user_id(&"x".repeat(128)), None);
        assert!(invalid_static_user_id(&"x".repeat(129)).is_some());
        assert!(invalid_static_user_id("has space").is_some());
        assert!(invalid_static_user_id("tab\tid").is_some());
    }
}
