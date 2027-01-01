//! LIFE-004 backup/restore/PITR drill fixtures, snapshots and verification.
//!
//! Seeds a representative production storage state (row log, Parquet blocks,
//! manifests with retiring/deleted/orphan states, outbox/ledger/checkpoints,
//! identity/erasure state, audit chain), snapshots it deterministically, diffs
//! a restored database against that snapshot and exercises consumer/compaction
//! resume using the real storage APIs.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::Row;
use uuid::Uuid;

use open_engage_migrators::{MigrationRunner, MigrationState};
use open_engage_storage::blocks::{
    BlockRepo, ManifestTransition, PgBlockRepo, ReadSnapshot, SupersedeBlock,
};
use open_engage_storage::checkpoint::{CheckpointAdvance, CheckpointedStream, NewStreamEvent};
use open_engage_storage::compaction::{
    decode_block_events, logical_checksum, CompactionBudget, CompactionConfig, CompactionWindow,
    Compactor, SealOutcome, Sealer,
};
use open_engage_storage::durable::{EnqueueOutcome, NewOutbox, Outbox, RuntimeConfig};
use open_engage_storage::hybrid::{EventQuery, HybridEventReader, ScanTrace};
use open_engage_storage::security::{
    append_audit, audit_entry_hash, NewAudit, AUDIT_GENESIS_PREV_HASH,
};

/// Migration head this drill expects (no schema changes are introduced by LIFE-004).
pub const EXPECTED_HEAD_VERSION: i64 = 24;
/// Manifest scope used by the storage engine and the drill fixture.
pub const SCOPE: &str = "dataset";
/// Canary event message id that the post-backup "bad" transaction deletes.
pub const CANARY_MESSAGE_ID: &str = "life004-msg-unsealed-4";
/// Projection checkpoint stream used by the fixture.
pub const CHECKPOINT_STREAM: &str = "life004.projection";
/// Outbox topic used by the fixture.
pub const OUTBOX_TOPIC: &str = "life004.event";

const MAX_DIFF_ENTRIES: usize = 50;

/// Order-stable list of tables included in the snapshot digest section.
pub const SNAPSHOT_TABLES: [&str; 16] = [
    "analytics.user_daily_features",
    "app.audit_log",
    "delivery.send_ledger",
    "events.block_manifest",
    "events.compaction_windows",
    "events.event_blocks",
    "events.events",
    "events.ingest_dedupe",
    "identity.key_destruction_ledger",
    "identity.pii_vault",
    "identity.profiles",
    "ops.checkpoints",
    "ops.compaction_jobs",
    "ops.outbox",
    "ops.stream_events",
    "ops.tasks",
];

#[derive(Debug, thiserror::Error)]
pub enum Life004Error {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] open_engage_migrators::MigrateError),
    #[error("storage error: {0}")]
    Storage(#[from] open_engage_storage::StorageError),
    #[error("block error: {0}")]
    Block(#[from] open_engage_storage::blocks::BlockError),
    #[error("compaction error: {0}")]
    Compaction(#[from] open_engage_storage::compaction::CompactionError),
    #[error("runtime error: {0}")]
    Runtime(#[from] open_engage_storage::durable::RuntimeError),
    #[error("hybrid reader error: {0}")]
    Hybrid(#[from] open_engage_storage::hybrid::HybridError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unexpected drill state: {0}")]
    State(String),
}

pub type Result<T> = std::result::Result<T, Life004Error>;

// ---------------------------------------------------------------------------
// CLI parsing (manual, no extra dependency)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliCommand {
    Seed {
        url: String,
    },
    Snapshot {
        url: String,
        out: Option<String>,
    },
    Verify {
        url: String,
        expected: String,
        out: Option<String>,
    },
    Resume {
        url: String,
        expected: String,
        out: Option<String>,
    },
}

/// Parse arguments after the program name. Options are `--url`, `--expected`, `--out`.
pub fn parse_cli_args(args: &[String]) -> std::result::Result<CliCommand, String> {
    let Some(subcommand) = args.first() else {
        return Err(usage());
    };
    let mut url: Option<String> = None;
    let mut expected: Option<String> = None;
    let mut out: Option<String> = None;
    let mut index = 1;
    while index < args.len() {
        let flag = args[index].as_str();
        let Some(value) = args.get(index + 1).cloned() else {
            return Err(format!("missing value for {flag}\n{}", usage()));
        };
        match flag {
            "--url" => url = Some(value),
            "--expected" => expected = Some(value),
            "--out" => out = Some(value),
            other => return Err(format!("unknown option {other}\n{}", usage())),
        }
        index += 2;
    }
    let Some(url) = url else {
        return Err(format!("--url is required\n{}", usage()));
    };
    match subcommand.as_str() {
        "seed" => Ok(CliCommand::Seed { url }),
        "snapshot" => Ok(CliCommand::Snapshot { url, out }),
        "verify" => {
            let expected = expected.ok_or_else(|| "--expected is required".to_string())?;
            Ok(CliCommand::Verify {
                url,
                expected,
                out,
            })
        }
        "resume" => {
            let expected = expected.ok_or_else(|| "--expected is required".to_string())?;
            Ok(CliCommand::Resume {
                url,
                expected,
                out,
            })
        }
        other => Err(format!("unknown subcommand {other}\n{}", usage())),
    }
}

fn usage() -> String {
    "usage: life004-drill <seed|snapshot|verify|resume> --url URL [--expected FILE] [--out FILE]"
        .to_string()
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub fn deterministic_uuid(label: &str) -> Uuid {
    let digest = Sha256::digest(format!("life004:{label}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Current UTC hour truncated to the hour; timeline anchor for fixture windows.
pub fn anchor_hour(now: DateTime<Utc>) -> DateTime<Utc> {
    let seconds = now.timestamp().div_euclid(3600) * 3600;
    DateTime::<Utc>::from_timestamp(seconds, 0).unwrap_or(now)
}

pub fn fmt_ts(ts: DateTime<Utc>) -> String {
    ts.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

fn fmt_ts_opt(ts: Option<DateTime<Utc>>) -> Option<String> {
    ts.map(fmt_ts)
}

/// Recursive JSON diff with deterministic object key ordering and bounded output.
pub fn diff_json(expected: &Value, actual: &Value) -> Vec<String> {
    let mut diffs = Vec::new();
    diff_value("$", expected, actual, &mut diffs);
    if diffs.len() > MAX_DIFF_ENTRIES {
        diffs.truncate(MAX_DIFF_ENTRIES);
        diffs.push(format!("... diff truncated at {MAX_DIFF_ENTRIES} entries"));
    }
    diffs
}

fn diff_value(path: &str, expected: &Value, actual: &Value, out: &mut Vec<String>) {
    if out.len() > MAX_DIFF_ENTRIES {
        return;
    }
    match (expected, actual) {
        (Value::Object(expected_map), Value::Object(actual_map)) => {
            let keys: BTreeSet<&String> = expected_map.keys().chain(actual_map.keys()).collect();
            for key in keys {
                let child = format!("{path}.{key}");
                match (expected_map.get(key), actual_map.get(key)) {
                    (Some(expected_value), Some(actual_value)) => {
                        diff_value(&child, expected_value, actual_value, out);
                    }
                    (Some(expected_value), None) => out.push(format!(
                        "{child}: missing in actual (expected {})",
                        summarize_value(expected_value)
                    )),
                    (None, Some(actual_value)) => out.push(format!(
                        "{child}: unexpected in actual (actual {})",
                        summarize_value(actual_value)
                    )),
                    (None, None) => {}
                }
                if out.len() > MAX_DIFF_ENTRIES {
                    return;
                }
            }
        }
        (Value::Array(expected_items), Value::Array(actual_items)) => {
            if expected_items.len() != actual_items.len() {
                out.push(format!(
                    "{path}.length: expected {} != actual {}",
                    expected_items.len(),
                    actual_items.len()
                ));
            }
            let common = expected_items.len().min(actual_items.len());
            for index in 0..common {
                if let (Some(expected_item), Some(actual_item)) =
                    (expected_items.get(index), actual_items.get(index))
                {
                    diff_value(
                        &format!("{path}[{index}]"),
                        expected_item,
                        actual_item,
                        out,
                    );
                }
                if out.len() > MAX_DIFF_ENTRIES {
                    return;
                }
            }
        }
        _ => {
            if expected != actual {
                out.push(format!(
                    "{path}: expected {} != actual {}",
                    summarize_value(expected),
                    summarize_value(actual)
                ));
            }
        }
    }
}

fn summarize_value(value: &Value) -> String {
    let text = value.to_string();
    if text.chars().count() > 120 {
        let mut short: String = text.chars().take(120).collect();
        short.push_str("...");
        short
    } else {
        text
    }
}

fn is_all_clear(snapshot: &Value) -> bool {
    snapshot
        .pointer("/integrity/all_clear")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Seed
// ---------------------------------------------------------------------------

/// Apply migrations to a fresh database and seed the LIFE-004 fixture state.
pub async fn seed(pool: &PgPool) -> Result<Value> {
    open_engage_migrators::up(pool).await?;
    let status = MigrationRunner::status(pool).await?;
    if !matches!(status.state, MigrationState::Ready { .. })
        || status.head_version != EXPECTED_HEAD_VERSION
    {
        return Err(Life004Error::State(format!(
            "migrations not ready at head {EXPECTED_HEAD_VERSION}: {}",
            status.state
        )));
    }

    let existing_events: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM events.events")
            .fetch_one(pool)
            .await?;
    let existing_profiles: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM identity.profiles")
            .fetch_one(pool)
            .await?;
    let existing_blocks: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM events.event_blocks")
            .fetch_one(pool)
            .await?;
    let existing_manifests: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM events.block_manifest")
            .fetch_one(pool)
            .await?;
    if existing_events > 0
        || existing_profiles > 0
        || existing_blocks > 0
        || existing_manifests > 0
    {
        return Err(Life004Error::State(
            "seed requires an empty migrated database".to_string(),
        ));
    }

    let anchor = anchor_hour(Utc::now());
    let superseded_window =
        CompactionWindow::new(anchor - Duration::hours(4), anchor - Duration::hours(3))?;
    let sealed_window =
        CompactionWindow::new(anchor - Duration::hours(3), anchor - Duration::hours(2))?;
    let unsealed_window =
        CompactionWindow::new(anchor - Duration::hours(2), anchor - Duration::hours(1))?;

    // Row log for the two windows that will be sealed.
    {
        let mut tx = pool.begin().await?;
        insert_fixture_events(&mut tx, "superseded", superseded_window.window_start, 0).await?;
        insert_fixture_events(&mut tx, "sealed", sealed_window.window_start, 5).await?;
        tx.commit().await?;
    }

    let superseded_report = seal_fixture_window(pool, superseded_window).await?;
    let sealed_report = seal_fixture_window(pool, sealed_window).await?;

    // Events for the still-unsealed window are inserted after sealing so they
    // stay in the row log only.
    {
        let mut tx = pool.begin().await?;
        insert_fixture_events(&mut tx, "unsealed", unsealed_window.window_start, 10).await?;
        tx.commit().await?;
    }

    let old_ids = superseded_report.output_block_ids.clone();
    if old_ids.len() != 3 {
        return Err(Life004Error::State(format!(
            "expected 3 superseded blocks, got {}",
            old_ids.len()
        )));
    }
    let new_ids: Vec<Uuid> = (0..old_ids.len())
        .map(|index| deterministic_uuid(&format!("gen2-{index}")))
        .collect();

    let repo = PgBlockRepo::new(pool.clone());
    // Manifest epoch 3: supersede the old window blocks with generation-2 copies,
    // then mark one of the retiring blocks deleted.
    {
        let mut tx = pool.begin().await?;
        let epoch2 = repo
            .manifest_epoch_in(&mut *tx, SCOPE, None)
            .await?
            .ok_or_else(|| {
                Life004Error::State("manifest epoch missing before supersede fixture".to_string())
            })?;
        if !old_ids
            .iter()
            .all(|old_id| epoch2.visible_blocks.contains(old_id))
        {
            return Err(Life004Error::State(
                "sealed fixture blocks missing from latest manifest".to_string(),
            ));
        }
        let mut replacements: HashMap<Uuid, Uuid> = HashMap::new();
        for (index, old_id) in old_ids.iter().enumerate() {
            let Some(new_id) = new_ids.get(index).copied() else {
                return Err(Life004Error::State(
                    "replacement block id index mismatch".to_string(),
                ));
            };
            let record = repo.load_block_in(&mut *tx, *old_id).await?;
            let mut meta = record.meta.clone();
            meta.block_id = new_id;
            meta.generation = 2;
            repo.stage_block(&mut *tx, &meta, &record.data).await?;
            replacements.insert(*old_id, new_id);
        }
        let visible_blocks: Vec<Uuid> = epoch2
            .visible_blocks
            .iter()
            .map(|id| replacements.get(id).copied().unwrap_or(*id))
            .collect();
        let supersede: Vec<SupersedeBlock> = old_ids
            .iter()
            .zip(new_ids.iter())
            .map(|(old_id, new_id)| SupersedeBlock {
                block_id: *old_id,
                superseded_by: Some(*new_id),
            })
            .collect();
        let mut transition = ManifestTransition::new(
            SCOPE,
            superseded_window.window_start,
            superseded_window.window_end,
            visible_blocks,
            superseded_window.window_end,
        );
        transition.supersede = supersede;
        transition.notes = json!({"life004": "supersede_fixture"});
        repo.commit_generation(&mut *tx, transition).await?;
        let Some(first_old) = old_ids.first().copied() else {
            return Err(Life004Error::State("no old block id".to_string()));
        };
        repo.mark_deleted(&mut *tx, &[first_old]).await?;
        tx.commit().await?;
    }

    // One orphan building block (fresh, so not sweep-eligible within the grace period).
    let orphan_source = sealed_report
        .output_block_ids
        .first()
        .copied()
        .ok_or_else(|| Life004Error::State("sealed fixture produced no blocks".to_string()))?;
    let orphan_record = repo.load_block(orphan_source).await?;
    let orphan_id = deterministic_uuid("orphan-building");
    {
        let mut tx = pool.begin().await?;
        let mut meta = orphan_record.meta.clone();
        meta.block_id = orphan_id;
        meta.window_start = unsealed_window.window_start;
        meta.window_end = unsealed_window.window_end;
        meta.generation = 1;
        repo.stage_block(&mut *tx, &meta, &orphan_record.data)
            .await?;
        tx.commit().await?;
    }

    insert_fixture_extras(pool, anchor).await?;

    Ok(json!({
        "anchor": fmt_ts(anchor),
        "expected_head_version": EXPECTED_HEAD_VERSION,
        "canary_message_id": CANARY_MESSAGE_ID,
        "windows": {
            "superseded": {"start": fmt_ts(superseded_window.window_start), "end": fmt_ts(superseded_window.window_end)},
            "sealed": {"start": fmt_ts(sealed_window.window_start), "end": fmt_ts(sealed_window.window_end)},
            "unsealed": {"start": fmt_ts(unsealed_window.window_start), "end": fmt_ts(unsealed_window.window_end)},
        },
        "block_ids": {
            "superseded_old": old_ids.iter().map(Uuid::to_string).collect::<Vec<_>>(),
            "superseded_gen2": new_ids.iter().map(Uuid::to_string).collect::<Vec<_>>(),
            "sealed": sealed_report.output_block_ids.iter().map(Uuid::to_string).collect::<Vec<_>>(),
            "orphan": orphan_id.to_string(),
        },
        "counts": {
            "events": 15,
            "blocks": 10,
            "visible_blocks": 6,
            "manifests": 3,
            "profiles": 20,
            "pii_vault": 20,
            "kdl": 1,
            "send_ledger": 20,
            "outbox": 5,
            "tasks": 3,
            "stream_events": 5,
            "audit_entries": 10,
        },
    }))
}

fn fixture_compaction_config() -> CompactionConfig {
    CompactionConfig {
        window_width: Duration::hours(1),
        seal_delay: Duration::zero(),
        max_rows_per_block: 2,
        headroom_reserve_fraction: 0.0,
        headroom_path: "/tmp".to_string(),
        max_jobs_per_run: 10,
        ..CompactionConfig::default()
    }
}

async fn insert_fixture_events(
    conn: &mut PgConnection,
    short: &str,
    window_start: DateTime<Utc>,
    base_index: i64,
) -> Result<()> {
    for g in 0..5i64 {
        let occurred_at = window_start + Duration::minutes(5 * g);
        let event_id = deterministic_uuid(&format!("event:{short}:{g}"));
        let message_id = format!("life004-msg-{short}-{g}");
        let user_id = format!("user-{:06}", ((base_index + g) % 20) + 1);
        let properties = json!({"source": "life004", "g": g, "window": short});
        sqlx::query(
            "INSERT INTO events.events \
                (occurred_at, event_id, user_id, type, received_at, properties, \
                 message_id, source, ingest_seq) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        )
        .bind(occurred_at)
        .bind(event_id)
        .bind(&user_id)
        .bind("page_view")
        .bind(occurred_at)
        .bind(&properties)
        .bind(&message_id)
        .bind("http")
        .bind(base_index + g + 1)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "INSERT INTO events.ingest_dedupe (event_id, message_id, received_at, expires_at) \
             VALUES ($1,$2,$3,$4)",
        )
        .bind(event_id)
        .bind(&message_id)
        .bind(occurred_at)
        .bind(occurred_at + Duration::hours(24))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

async fn seal_fixture_window(pool: &PgPool, window: CompactionWindow) -> Result<SealReportAlias> {
    let config = fixture_compaction_config();
    let compactor = Compactor::new(pool.clone(), config.clone())?;
    let sealer = Sealer::new(pool.clone(), config)?;
    let _ = compactor.enqueue_window(window).await?;
    let lease = compactor
        .claim_next()
        .await?
        .ok_or_else(|| Life004Error::State("fixture compaction job was not claimable".to_string()))?;
    if lease.window != window {
        return Err(Life004Error::State(
            "claimed unexpected fixture window".to_string(),
        ));
    }
    match sealer.seal_window(window, &lease).await? {
        SealOutcome::Sealed(report) => Ok(report),
        other => Err(Life004Error::State(format!(
            "fixture seal did not complete: {other:?}"
        ))),
    }
}

type SealReportAlias = open_engage_storage::compaction::SealReport;

async fn insert_fixture_extras(pool: &PgPool, anchor: DateTime<Utc>) -> Result<()> {
    let mut tx = pool.begin().await?;
    let base_created = anchor - Duration::hours(5);
    let base_seen = anchor - Duration::hours(2);
    let erased_at = anchor - Duration::hours(1);

    for index in 1..=20i64 {
        let user_id = format!("user-{index:06}");
        let key_id = deterministic_uuid(&format!("vault-{user_id}"));
        let erased = index == 20;
        let request_id = deterministic_uuid(&format!("erase-request-{index}"));
        let status = if erased { "erased" } else { "active" };
        let updated_at = if erased { erased_at } else { base_seen };
        sqlx::query(
            "INSERT INTO identity.profiles \
                (user_id, pii_ref, email_hash, phone_hash, attributes, status, \
                 merged_into, erased_at, first_seen_at, last_seen_at, created_at, updated_at) \
             VALUES ($1,$2,NULL,NULL,$3,$4,NULL,$5,$6,$7,$8,$9)",
        )
        .bind(&user_id)
        .bind(Some(key_id))
        .bind(json!({"life004": true}))
        .bind(status)
        .bind(if erased { Some(erased_at) } else { None })
        .bind(base_created)
        .bind(updated_at)
        .bind(base_created)
        .bind(updated_at)
        .execute(&mut *tx)
        .await?;

        if erased {
            sqlx::query(
                "INSERT INTO identity.pii_vault \
                    (user_id, key_id, wrap_key_id, wrapped_dek, algorithm, ciphertext, \
                     nonce, auth_tag, key_version, destroyed_at, destroyed_by_request_id, \
                     created_at, updated_at) \
                 VALUES ($1,$2,'env:v1',NULL,'AES-256-GCM',NULL,NULL,NULL,1,$3,$4,$5,$6)",
            )
            .bind(&user_id)
            .bind(key_id)
            .bind(erased_at)
            .bind(request_id)
            .bind(base_created)
            .bind(updated_at)
            .execute(&mut *tx)
            .await?;
        } else {
            let wrapped_dek = vec![0xABu8; 32];
            let ciphertext = format!("life004-pii-{index}").into_bytes();
            let nonce = vec![index as u8; 12];
            let auth_tag = vec![index as u8; 16];
            sqlx::query(
                "INSERT INTO identity.pii_vault \
                    (user_id, key_id, wrap_key_id, wrapped_dek, algorithm, ciphertext, \
                     nonce, auth_tag, key_version, destroyed_at, destroyed_by_request_id, \
                     created_at, updated_at) \
                 VALUES ($1,$2,'env:v1',$3,'AES-256-GCM',$4,$5,$6,1,NULL,NULL,$7,$8)",
            )
            .bind(&user_id)
            .bind(key_id)
            .bind(&wrapped_dek)
            .bind(&ciphertext)
            .bind(&nonce)
            .bind(&auth_tag)
            .bind(base_created)
            .bind(updated_at)
            .execute(&mut *tx)
            .await?;
        }
    }

    // Applied KDL row for the erased user's destroyed vault key.
    let erased_user = "user-000020";
    let erased_key = deterministic_uuid(&format!("vault-{erased_user}"));
    let erase_request = deterministic_uuid("erase-request-20");
    sqlx::query(
        "INSERT INTO identity.key_destruction_ledger \
            (destruction_id, user_id, key_id, request_id, destroyed_at, \
             master_key_ref, reason, applied_at, recorded_at) \
         VALUES ($1,$2,$3,$4,$5,'env:v1','erasure',$6,$7)",
    )
    .bind(deterministic_uuid("kdl-20"))
    .bind(erased_user)
    .bind(erased_key)
    .bind(erase_request)
    .bind(erased_at)
    .bind(erased_at + Duration::seconds(1))
    .bind(erased_at + Duration::seconds(2))
    .execute(&mut *tx)
    .await?;

    // Analytics projection rows.
    let day = anchor.date_naive();
    for index in 1..=10i64 {
        let user_id = format!("user-{index:06}");
        sqlx::query(
            "INSERT INTO analytics.user_daily_features \
                (user_id, day, event_count, event_counts, first_event_at, last_event_at, updated_at) \
             VALUES ($1,$2,5,$3,$4,$5,$6)",
        )
        .bind(&user_id)
        .bind(day)
        .bind(json!({"page_view": 5}))
        .bind(anchor - Duration::hours(3))
        .bind(base_seen)
        .bind(base_seen)
        .execute(&mut *tx)
        .await?;
    }

    // Delivery ledger rows.
    let ledger_statuses = ["accepted", "delivered", "suppressed", "failed", "queued"];
    for index in 1..=20i64 {
        let user_id = format!("user-{index:06}");
        let message_id = sha256_hex(format!("life004-ledger-{index}").as_bytes());
        let idempotency_key = format!("life004-idem-seed-{index}");
        let status = ledger_statuses
            .get(((index - 1) % ledger_statuses.len() as i64) as usize)
            .copied()
            .unwrap_or("queued");
        let created_at = base_seen + Duration::seconds(index);
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
                (message_id, user_id, channel, origin, idempotency_key, provider, \
                 status, attempts, metadata, created_at, updated_at) \
             VALUES ($1,$2,'email','api',$3,'ses',$4,0,$5,$6,$7)",
        )
        .bind(&message_id)
        .bind(&user_id)
        .bind(&idempotency_key)
        .bind(status)
        .bind(json!({"life004": true}))
        .bind(created_at)
        .bind(created_at)
        .execute(&mut *tx)
        .await?;
    }

    // Outbox: 4 pending + 1 processed.
    let outbox_base = anchor - Duration::hours(1);
    for index in 1..=5i64 {
        let dedupe_key = format!("life004-outbox-{index}");
        let processed = index == 5;
        let status = if processed { "processed" } else { "pending" };
        sqlx::query(
            "INSERT INTO ops.outbox \
                (topic, payload, dedupe_key, created_at, available_at, status, attempts, processed_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(OUTBOX_TOPIC)
        .bind(json!({"seq": index}))
        .bind(&dedupe_key)
        .bind(outbox_base)
        .bind(outbox_base)
        .bind(status)
        .bind(if processed { 1 } else { 0 })
        .bind(if processed {
            Some(outbox_base + Duration::seconds(10))
        } else {
            None
        })
        .execute(&mut *tx)
        .await?;
    }

    // Tasks: 2 pending + 1 done.
    for index in 1..=3i64 {
        let dedupe_key = format!("life004-task-{index}");
        let done = index == 3;
        let status = if done { "done" } else { "pending" };
        sqlx::query(
            "INSERT INTO ops.tasks \
                (kind, payload, dedupe_key, due_at, status, attempts, max_attempts, \
                 created_at, updated_at) \
             VALUES ('life004.task',$1,$2,$3,$4,$5,8,$6,$7)",
        )
        .bind(json!({"seq": index}))
        .bind(&dedupe_key)
        .bind(outbox_base)
        .bind(status)
        .bind(if done { 1 } else { 0 })
        .bind(outbox_base)
        .bind(outbox_base)
        .execute(&mut *tx)
        .await?;
    }

    // Checkpoint at generation 3, horizon 0 (commit-order watermark set by resume).
    sqlx::query(
        "INSERT INTO ops.checkpoints (stream, horizon_xmin, generation, metadata, updated_at) \
         VALUES ($1,0,3,$2,$3)",
    )
    .bind(CHECKPOINT_STREAM)
    .bind(json!({"life004": "seed"}))
    .bind(outbox_base)
    .execute(&mut *tx)
    .await?;

    for index in 1..=5i64 {
        sqlx::query(
            "INSERT INTO ops.stream_events \
                (stream, event_key, payload, producer_xid, created_at) \
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(CHECKPOINT_STREAM)
        .bind(format!("evt-{index}"))
        .bind(json!({"n": index}))
        .bind(1000 + index)
        .bind(base_seen + Duration::seconds(index))
        .execute(&mut *tx)
        .await?;
    }

    // Audit hash chain (10 entries).
    for index in 0..10i64 {
        let entry = NewAudit {
            event_type: "life004.seed".to_string(),
            actor_type: "system".to_string(),
            actor_id: None,
            subject_type: Some("user".to_string()),
            subject_id: Some(format!("user-{:06}", (index % 20) + 1)),
            payload: json!({"entry": index}),
        };
        append_audit(&mut *tx, &entry).await?;
    }

    tx.commit().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Snapshot
// ---------------------------------------------------------------------------

struct ManifestRaw {
    manifest_id: i64,
    scope: String,
    epoch: i64,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    visible_blocks: Vec<Uuid>,
    cutoff: DateTime<Utc>,
    notes: Value,
    created_at: DateTime<Utc>,
}

pub async fn snapshot(pool: &PgPool) -> Result<Value> {
    let migration_status = MigrationRunner::status(pool).await?;
    let state_name = match &migration_status.state {
        MigrationState::Ready { .. } => "ready",
        MigrationState::Behind { .. } => "behind",
        MigrationState::Newer { .. } => "newer",
        MigrationState::ChecksumMismatch { .. } => "checksum_mismatch",
        MigrationState::HistoryMismatch { .. } => "history_mismatch",
    };
    let schema_ready_flag = matches!(&migration_status.state, MigrationState::Ready { .. });
    let schema_ok = schema_ready_flag
        && migration_status.current_version == EXPECTED_HEAD_VERSION
        && migration_status.head_version == EXPECTED_HEAD_VERSION;
    let schema_json = json!({
        "ready": schema_ready_flag,
        "state": state_name,
        "current_version": migration_status.current_version,
        "head_version": migration_status.head_version,
        "expected_head": EXPECTED_HEAD_VERSION,
        "schema_ok": schema_ok,
    });

    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL TIME ZONE 'UTC'")
        .execute(&mut *tx)
        .await?;

    // Manifests first.
    let manifest_rows = sqlx::query(
        "SELECT manifest_id, scope, epoch, window_start, window_end, visible_blocks, \
                cutoff, notes, created_at \
           FROM events.block_manifest ORDER BY scope, epoch",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut manifests_raw = Vec::with_capacity(manifest_rows.len());
    for row in &manifest_rows {
        manifests_raw.push(ManifestRaw {
            manifest_id: row.try_get("manifest_id")?,
            scope: row.try_get("scope")?,
            epoch: row.try_get("epoch")?,
            window_start: row.try_get("window_start")?,
            window_end: row.try_get("window_end")?,
            visible_blocks: row.try_get("visible_blocks")?,
            cutoff: row.try_get("cutoff")?,
            notes: row.try_get("notes")?,
            created_at: row.try_get("created_at")?,
        });
    }
    let latest_manifest = manifests_raw
        .iter()
        .filter(|manifest| manifest.scope == SCOPE)
        .max_by_key(|manifest| manifest.epoch);
    let latest_epoch = latest_manifest.map(|manifest| manifest.epoch);
    let latest_cutoff = latest_manifest.map(|manifest| manifest.cutoff);
    let latest_visible: Vec<Uuid> = latest_manifest
        .map(|manifest| manifest.visible_blocks.clone())
        .unwrap_or_default();
    let latest_visible_set: BTreeSet<Uuid> = latest_visible.iter().copied().collect();

    // Blocks, keyset-paged one row at a time inside the same snapshot.
    let mut block_items: Vec<Value> = Vec::new();
    let mut block_ids: BTreeSet<Uuid> = BTreeSet::new();
    let mut block_states: BTreeMap<Uuid, String> = BTreeMap::new();
    let mut block_bytes: BTreeMap<Uuid, i64> = BTreeMap::new();
    let mut block_decode_ok: BTreeMap<Uuid, bool> = BTreeMap::new();
    let mut block_superseded: BTreeMap<Uuid, Option<Uuid>> = BTreeMap::new();
    let mut state_counts: BTreeMap<String, i64> = BTreeMap::new();
    for state in ["building", "ready", "retiring", "deleted"] {
        state_counts.insert(state.to_string(), 0);
    }
    let mut bytes_total: i64 = 0;
    let mut bytes_ready: i64 = 0;
    let mut checksum_mismatches: i64 = 0;
    let mut bytes_mismatches: i64 = 0;
    let mut decode_failures: i64 = 0;
    let mut row_count_mismatches: i64 = 0;
    let mut ready_with_superseded: i64 = 0;

    let mut cursor = Uuid::nil();
    loop {
        let row = sqlx::query(
            "SELECT block_id, format_version, writer_version, schema_fingerprint, \
                    promoted_version, level, window_start, window_end, row_count, \
                    uncompressed_bytes, compressed_bytes, codec, checksum_sha256, \
                    stats, generation, state, superseded_by, data, created_at, ready_at \
               FROM events.event_blocks \
              WHERE block_id > $1 ORDER BY block_id LIMIT 1",
        )
        .bind(cursor)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            break;
        };
        let block_id: Uuid = row.try_get("block_id")?;
        cursor = block_id;
        let format_version: i16 = row.try_get("format_version")?;
        let writer_version: String = row.try_get("writer_version")?;
        let schema_fingerprint: Vec<u8> = row.try_get("schema_fingerprint")?;
        let promoted_version: i32 = row.try_get("promoted_version")?;
        let level: i16 = row.try_get("level")?;
        let window_start: DateTime<Utc> = row.try_get("window_start")?;
        let window_end: DateTime<Utc> = row.try_get("window_end")?;
        let row_count: i64 = row.try_get("row_count")?;
        let uncompressed_bytes: i64 = row.try_get("uncompressed_bytes")?;
        let compressed_bytes: i64 = row.try_get("compressed_bytes")?;
        let codec: String = row.try_get("codec")?;
        let checksum_sha256: Vec<u8> = row.try_get("checksum_sha256")?;
        let stats: Value = row.try_get("stats")?;
        let generation: i32 = row.try_get("generation")?;
        let state: String = row.try_get("state")?;
        let superseded_by: Option<Uuid> = row.try_get("superseded_by")?;
        let data: Vec<u8> = row.try_get("data")?;
        let created_at: DateTime<Utc> = row.try_get("created_at")?;
        let ready_at: Option<DateTime<Utc>> = row.try_get("ready_at")?;

        let computed_checksum = sha256_hex(&data);
        let stored_checksum = hex::encode(&checksum_sha256);
        let checksum_match = computed_checksum == stored_checksum;
        let bytes_match = i64::try_from(data.len()).unwrap_or(i64::MAX) == compressed_bytes;
        let (decode_ok, row_count_match, logical) = match decode_block_events(&data) {
            Ok(events) => {
                let count_match =
                    i64::try_from(events.len()).unwrap_or(i64::MAX) == row_count;
                let checksum = logical_checksum(&events).ok();
                (true, count_match, checksum)
            }
            Err(_) => (false, false, None),
        };
        if !checksum_match {
            checksum_mismatches += 1;
        }
        if !bytes_match {
            bytes_mismatches += 1;
        }
        if !decode_ok {
            decode_failures += 1;
        }
        if decode_ok && !row_count_match {
            row_count_mismatches += 1;
        }
        if state == "ready" && superseded_by.is_some() {
            ready_with_superseded += 1;
        }
        *state_counts.entry(state.clone()).or_insert(0) += 1;
        bytes_total = bytes_total.saturating_add(compressed_bytes);
        if state == "ready" {
            bytes_ready = bytes_ready.saturating_add(compressed_bytes);
        }
        block_ids.insert(block_id);
        block_states.insert(block_id, state.clone());
        block_bytes.insert(block_id, compressed_bytes);
        block_decode_ok.insert(block_id, decode_ok);
        block_superseded.insert(block_id, superseded_by);

        block_items.push(json!({
            "block_id": block_id.to_string(),
            "state": state,
            "generation": generation,
            "format_version": format_version,
            "writer_version": writer_version,
            "schema_fingerprint": hex::encode(&schema_fingerprint),
            "promoted_version": promoted_version,
            "level": level,
            "window_start": fmt_ts(window_start),
            "window_end": fmt_ts(window_end),
            "row_count": row_count,
            "uncompressed_bytes": uncompressed_bytes,
            "compressed_bytes": compressed_bytes,
            "codec": codec,
            "checksum_sha256": stored_checksum,
            "data_sha256": computed_checksum,
            "stats": stats,
            "superseded_by": superseded_by.map(|id| id.to_string()),
            "created_at": fmt_ts(created_at),
            "ready_at": fmt_ts_opt(ready_at),
            "decode_ok": decode_ok,
            "row_count_match": row_count_match,
            "checksum_match": checksum_match,
            "bytes_match": bytes_match,
            "logical_checksum": logical,
        }));
    }

    let mut superseded_target_missing: i64 = 0;
    for target in block_superseded.values().flatten() {
        if !block_ids.contains(target) {
            superseded_target_missing += 1;
        }
    }
    let mut bytes_visible: i64 = 0;
    let mut visible_decode_failures: i64 = 0;
    for id in &latest_visible {
        if block_states.get(id).map(String::as_str) == Some("ready") {
            bytes_visible = bytes_visible.saturating_add(block_bytes.get(id).copied().unwrap_or(0));
        }
        if !matches!(block_decode_ok.get(id), Some(true)) {
            visible_decode_failures += 1;
        }
    }

    // Manifest consistency.
    let mut by_scope: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for manifest in &manifests_raw {
        by_scope
            .entry(manifest.scope.clone())
            .or_default()
            .push(manifest.epoch);
    }
    let mut epochs_contiguous = true;
    for epochs in by_scope.values_mut() {
        epochs.sort_unstable();
        let contiguous = epochs
            .iter()
            .enumerate()
            .all(|(index, epoch)| *epoch == index as i64 + 1);
        if !contiguous {
            epochs_contiguous = false;
        }
    }
    let mut dangling_refs: i64 = 0;
    let mut cutoff_violations: i64 = 0;
    for manifest in &manifests_raw {
        for id in &manifest.visible_blocks {
            if !block_ids.contains(id) {
                dangling_refs += 1;
            }
        }
        if manifest.cutoff > manifest.window_end {
            cutoff_violations += 1;
        }
    }
    let latest_non_ready_refs: i64 = latest_visible
        .iter()
        .filter(|id| block_states.get(id).map(String::as_str) != Some("ready"))
        .count() as i64;
    let unvisible_ready_blocks: i64 = block_states
        .iter()
        .filter(|(id, state)| state.as_str() == "ready" && !latest_visible_set.contains(id))
        .count() as i64;
    let latest_missing = latest_manifest.is_none();
    let manifests_consistent = epochs_contiguous
        && !latest_missing
        && dangling_refs == 0
        && latest_non_ready_refs == 0
        && ready_with_superseded == 0
        && unvisible_ready_blocks == 0
        && cutoff_violations == 0;

    let mut manifest_items: Vec<Value> = Vec::with_capacity(manifests_raw.len());
    for manifest in &manifests_raw {
        let mut sorted_visible: Vec<String> = manifest
            .visible_blocks
            .iter()
            .map(Uuid::to_string)
            .collect();
        sorted_visible.sort();
        manifest_items.push(json!({
            "manifest_id": manifest.manifest_id,
            "scope": manifest.scope,
            "epoch": manifest.epoch,
            "window_start": fmt_ts(manifest.window_start),
            "window_end": fmt_ts(manifest.window_end),
            "visible_blocks": sorted_visible,
            "visible_block_count": sorted_visible.len(),
            "visible_blocks_digest": sha256_hex(sorted_visible.join("\n").as_bytes()),
            "cutoff": fmt_ts(manifest.cutoff),
            "notes": manifest.notes,
            "created_at": fmt_ts(manifest.created_at),
        }));
    }

    // Table rows/checksums.
    let mut tables = Map::new();
    for table in SNAPSHOT_TABLES {
        tables.insert(table.to_string(), table_snapshot(&mut tx, table).await?);
    }

    let events_row_count: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM events.events")
        .fetch_one(&mut *tx)
        .await?;

    // Consumers.
    let outbox_by_status = status_counts(
        &mut tx,
        "SELECT status, count(*)::bigint AS count FROM ops.outbox GROUP BY status",
    )
    .await?;
    let outbox_total: i64 = outbox_by_status.values().sum();
    let outbox_lease_violations: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.outbox WHERE \
            (status = 'claimed' AND (lease_id IS NULL OR lease_until IS NULL)) \
            OR (status <> 'claimed' AND (lease_id IS NOT NULL OR lease_until IS NOT NULL))",
    )
    .fetch_one(&mut *tx)
    .await?;
    let tasks_by_status = status_counts(
        &mut tx,
        "SELECT status, count(*)::bigint AS count FROM ops.tasks GROUP BY status",
    )
    .await?;
    let tasks_total: i64 = tasks_by_status.values().sum();
    let tasks_lease_violations: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.tasks WHERE \
            (status = 'claimed' AND (lease_id IS NULL OR lease_until IS NULL)) \
            OR (status <> 'claimed' AND (lease_id IS NOT NULL OR lease_until IS NOT NULL))",
    )
    .fetch_one(&mut *tx)
    .await?;
    let ledger_by_status = status_counts(
        &mut tx,
        "SELECT status, count(*)::bigint AS count FROM delivery.send_ledger GROUP BY status",
    )
    .await?;
    let ledger_total: i64 = ledger_by_status.values().sum();
    let sending_without_lease: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM delivery.send_ledger \
          WHERE status = 'sending' AND (lease_id IS NULL OR lease_until IS NULL)",
    )
    .fetch_one(&mut *tx)
    .await?;
    let duplicate_idempotency_keys: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ( \
            SELECT idempotency_key FROM delivery.send_ledger \
             GROUP BY idempotency_key HAVING count(*) > 1) dup",
    )
    .fetch_one(&mut *tx)
    .await?;
    let checkpoint_rows = sqlx::query(
        "SELECT stream, horizon_xmin, generation, metadata, updated_at \
           FROM ops.checkpoints ORDER BY stream",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut checkpoint_items = Vec::with_capacity(checkpoint_rows.len());
    for row in &checkpoint_rows {
        let stream: String = row.try_get("stream")?;
        let horizon_xmin: i64 = row.try_get("horizon_xmin")?;
        let generation: i64 = row.try_get("generation")?;
        let metadata: Value = row.try_get("metadata")?;
        let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
        checkpoint_items.push(json!({
            "stream": stream,
            "horizon_xmin": horizon_xmin,
            "generation": generation,
            "metadata": metadata,
            "updated_at": fmt_ts(updated_at),
        }));
    }

    // Identity / erasure state.
    let identity_row = sqlx::query(
        "SELECT \
            (SELECT count(*)::bigint FROM identity.profiles) AS profiles, \
            (SELECT count(*)::bigint FROM identity.pii_vault) AS vault_rows, \
            (SELECT count(*)::bigint FROM identity.key_destruction_ledger) AS kdl_rows, \
            (SELECT count(*)::bigint FROM identity.pii_vault v WHERE \
                (v.destroyed_at IS NULL AND (v.wrapped_dek IS NULL OR v.ciphertext IS NULL \
                    OR v.nonce IS NULL OR v.auth_tag IS NULL OR octet_length(v.nonce) <> 12 \
                    OR octet_length(v.auth_tag) <> 16)) \
                OR (v.destroyed_at IS NOT NULL AND (v.wrapped_dek IS NOT NULL \
                    OR v.ciphertext IS NOT NULL OR v.nonce IS NOT NULL OR v.auth_tag IS NOT NULL)) \
            ) AS vault_state_violations, \
            (SELECT count(*)::bigint FROM identity.profiles p WHERE p.pii_ref IS NOT NULL \
                AND NOT EXISTS (SELECT 1 FROM identity.pii_vault v WHERE v.key_id = p.pii_ref) \
            ) AS pii_ref_dangling, \
            (SELECT count(*)::bigint FROM identity.profiles p WHERE p.status <> 'erased' \
                AND EXISTS (SELECT 1 FROM identity.pii_vault v WHERE v.key_id = p.pii_ref \
                    AND v.destroyed_at IS NOT NULL) \
            ) AS non_erased_pointing_destroyed_vault, \
            (SELECT count(*)::bigint FROM identity.profiles p WHERE p.status = 'erased' \
                AND EXISTS (SELECT 1 FROM identity.pii_vault v WHERE v.key_id = p.pii_ref \
                    AND v.destroyed_at IS NULL) \
            ) AS erased_pointing_live_vault, \
            (SELECT count(*)::bigint FROM identity.profiles p WHERE p.status = 'erased' \
                AND NOT EXISTS (SELECT 1 FROM identity.pii_vault v WHERE v.key_id = p.pii_ref \
                    AND v.destroyed_at IS NOT NULL) \
            ) AS erased_without_destroyed_vault, \
            (SELECT count(*)::bigint FROM identity.pii_vault v WHERE v.destroyed_at IS NOT NULL \
                AND NOT EXISTS (SELECT 1 FROM identity.key_destruction_ledger k \
                    WHERE k.key_id = v.key_id AND k.applied_at IS NOT NULL) \
            ) AS destroyed_vault_missing_applied_kdl, \
            (SELECT count(*)::bigint FROM identity.key_destruction_ledger k \
                WHERE k.applied_at IS NULL) AS unapplied_kdl_rows",
    )
    .fetch_one(&mut *tx)
    .await?;
    let profiles_count: i64 = identity_row.try_get("profiles")?;
    let vault_rows_count: i64 = identity_row.try_get("vault_rows")?;
    let kdl_rows_count: i64 = identity_row.try_get("kdl_rows")?;
    let vault_state_violations: i64 = identity_row.try_get("vault_state_violations")?;
    let pii_ref_dangling: i64 = identity_row.try_get("pii_ref_dangling")?;
    let non_erased_pointing_destroyed_vault: i64 =
        identity_row.try_get("non_erased_pointing_destroyed_vault")?;
    let erased_pointing_live_vault: i64 = identity_row.try_get("erased_pointing_live_vault")?;
    let erased_without_destroyed_vault: i64 =
        identity_row.try_get("erased_without_destroyed_vault")?;
    let destroyed_vault_missing_applied_kdl: i64 =
        identity_row.try_get("destroyed_vault_missing_applied_kdl")?;
    let unapplied_kdl_rows: i64 = identity_row.try_get("unapplied_kdl_rows")?;

    // Compaction state.
    let window_rows = sqlx::query(
        "SELECT window_start, window_end, generation, state, visible_manifest_rev, \
                sealed_rows, sealed_bytes, updated_at \
           FROM events.compaction_windows ORDER BY window_start",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut compaction_window_items = Vec::with_capacity(window_rows.len());
    for row in &window_rows {
        let window_start: DateTime<Utc> = row.try_get("window_start")?;
        let window_end: DateTime<Utc> = row.try_get("window_end")?;
        let generation: i32 = row.try_get("generation")?;
        let state: String = row.try_get("state")?;
        let visible_manifest_rev: i64 = row.try_get("visible_manifest_rev")?;
        let sealed_rows: i64 = row.try_get("sealed_rows")?;
        let sealed_bytes: i64 = row.try_get("sealed_bytes")?;
        let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
        compaction_window_items.push(json!({
            "window_start": fmt_ts(window_start),
            "window_end": fmt_ts(window_end),
            "generation": generation,
            "state": state,
            "visible_manifest_rev": visible_manifest_rev,
            "sealed_rows": sealed_rows,
            "sealed_bytes": sealed_bytes,
            "updated_at": fmt_ts(updated_at),
        }));
    }
    let job_by_status = status_counts(
        &mut tx,
        "SELECT status, count(*)::bigint AS count FROM ops.compaction_jobs GROUP BY status",
    )
    .await?;
    let job_total: i64 = job_by_status.values().sum();
    let job_active_lease_violations: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.compaction_jobs WHERE \
            ((status IN ('claimed','building','verified','manifest_committed','cleanup_pending')) \
                <> (lease_id IS NOT NULL AND lease_until IS NOT NULL)) \
            OR ((lease_id IS NOT NULL) <> (lease_until IS NOT NULL))",
    )
    .fetch_one(&mut *tx)
    .await?;
    let unretired_log_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM events.events WHERE compacted_seq IS NULL",
    )
    .fetch_one(&mut *tx)
    .await?;
    let unretired_below_latest_cutoff: i64 = match latest_cutoff {
        Some(cutoff) => sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE compacted_seq IS NULL AND occurred_at < $1",
        )
        .bind(cutoff)
        .fetch_one(&mut *tx)
        .await?,
        None => 0,
    };
    let building_blocks: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM events.event_blocks WHERE state = 'building'",
    )
    .fetch_one(&mut *tx)
    .await?;
    let orphan_building_stale: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM events.event_blocks b \
          WHERE b.state = 'building' \
            AND b.created_at < now() - interval '1 hour' \
            AND NOT EXISTS (SELECT 1 FROM events.block_manifest m \
                WHERE b.block_id = ANY(m.visible_blocks)) \
            AND NOT EXISTS (SELECT 1 FROM ops.compaction_jobs j \
                WHERE j.output_block_id = b.block_id \
                  AND j.status IN ('claimed','building','verified','manifest_committed','cleanup_pending'))",
    )
    .fetch_one(&mut *tx)
    .await?;

    // Audit chain.
    let audit_rows = sqlx::query(
        "SELECT seq, event_type, subject_type, subject_id, payload::text AS payload_text, \
                prev_hash, entry_hash, created_at \
           FROM app.audit_log ORDER BY seq ASC",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut audit_entries: i64 = 0;
    let mut audit_max_seq: i64 = 0;
    let mut audit_genesis_ok = true;
    let mut audit_hash_mismatches: i64 = 0;
    let mut audit_link_mismatches: i64 = 0;
    let mut audit_previous_hash = AUDIT_GENESIS_PREV_HASH.to_string();
    let mut audit_head_hash = String::new();
    for row in &audit_rows {
        let seq: i64 = row.try_get("seq")?;
        let event_type: String = row.try_get("event_type")?;
        let subject_type: Option<String> = row.try_get("subject_type")?;
        let subject_id: Option<String> = row.try_get("subject_id")?;
        let payload_text: String = row.try_get("payload_text")?;
        let prev_hash: String = row.try_get("prev_hash")?;
        let entry_hash: String = row.try_get("entry_hash")?;
        let created_at: DateTime<Utc> = row.try_get("created_at")?;
        if audit_entries == 0 && prev_hash != AUDIT_GENESIS_PREV_HASH {
            audit_genesis_ok = false;
        }
        if prev_hash != audit_previous_hash {
            audit_link_mismatches += 1;
        }
        let recomputed = audit_entry_hash(
            &prev_hash,
            seq,
            &event_type,
            subject_type.as_deref(),
            subject_id.as_deref(),
            &payload_text,
            created_at,
        );
        if recomputed != entry_hash {
            audit_hash_mismatches += 1;
        }
        audit_previous_hash = entry_hash.clone();
        audit_head_hash = entry_hash;
        audit_entries += 1;
        audit_max_seq = seq;
    }
    let audit_chain_contiguous = audit_link_mismatches == 0;
    let audit_valid = audit_genesis_ok && audit_chain_contiguous && audit_hash_mismatches == 0;
    let audit_head_hash_value = if audit_entries == 0 {
        Value::Null
    } else {
        Value::String(audit_head_hash)
    };

    tx.rollback().await?;

    // Reader verification runs after the SQL snapshot transaction.
    let reader = collect_reader(pool).await?;
    let visible_rows = reader.count;
    let visible_distinct = reader.unique_count;
    let visible_overlap = visible_rows.saturating_sub(visible_distinct);
    let visible_expected_rows = u64::try_from(events_row_count).unwrap_or(0);
    let visible_rows_match = visible_rows == visible_expected_rows;

    // Integrity checks.
    let blocks_ok = checksum_mismatches == 0
        && bytes_mismatches == 0
        && decode_failures == 0
        && row_count_mismatches == 0
        && superseded_target_missing == 0
        && ready_with_superseded == 0
        && visible_decode_failures == 0;
    let visible_ok = visible_rows > 0
        && visible_rows_match
        && visible_overlap == 0
        && visible_decode_failures == 0
        && reader.digest.is_some();
    let reader_ok = reader.ok
        && reader.no_limit_applied
        && reader.unique_count == reader.count
        && reader.count_estimate_ok
        && reader.count_estimate_matches
        && reader.unique_matches
        && reader.count > 0;
    let consumers_ok = outbox_lease_violations == 0
        && tasks_lease_violations == 0
        && sending_without_lease == 0
        && duplicate_idempotency_keys == 0;
    let identity_ok = vault_state_violations == 0
        && pii_ref_dangling == 0
        && non_erased_pointing_destroyed_vault == 0
        && erased_pointing_live_vault == 0
        && erased_without_destroyed_vault == 0
        && destroyed_vault_missing_applied_kdl == 0
        && unapplied_kdl_rows == 0;
    let compaction_ok = job_active_lease_violations == 0
        && orphan_building_stale == 0
        && unretired_below_latest_cutoff == 0;
    let audit_ok = audit_valid && audit_entries > 0;

    let mut checks = Map::new();
    let mut failures: Vec<String> = Vec::new();
    record_check(
        &mut checks,
        &mut failures,
        "schema",
        schema_ok,
        format!(
            "state={state_name} current={} head={} expected={EXPECTED_HEAD_VERSION}",
            migration_status.current_version, migration_status.head_version
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "blocks",
        blocks_ok,
        format!(
            "checksum={checksum_mismatches} bytes={bytes_mismatches} decode={decode_failures} \
             row_count={row_count_mismatches} missing_supersede={superseded_target_missing} \
             ready_superseded={ready_with_superseded} visible_decode={visible_decode_failures}"
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "manifests",
        manifests_consistent,
        format!(
            "contiguous={epochs_contiguous} missing={latest_missing} dangling={dangling_refs} \
             non_ready={latest_non_ready_refs} ready_superseded={ready_with_superseded} \
             unvisible_ready={unvisible_ready_blocks} cutoff_violations={cutoff_violations}"
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "visible",
        visible_ok,
        format!(
            "rows={visible_rows} expected={visible_expected_rows} overlap={visible_overlap} \
             decode_failures={visible_decode_failures} checksum_present={}",
            reader.digest.is_some()
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "reader",
        reader_ok,
        format!(
            "ok={} limit_applied={} unique={} count={} estimate_ok={} estimate_matches={}",
            reader.ok,
            !reader.no_limit_applied,
            reader.unique_count,
            reader.count,
            reader.count_estimate_ok,
            reader.count_estimate_matches
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "consumers",
        consumers_ok,
        format!(
            "outbox_lease={outbox_lease_violations} task_lease={tasks_lease_violations} \
             sending_without_lease={sending_without_lease} dup_idempotency={duplicate_idempotency_keys}"
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "identity",
        identity_ok,
        format!(
            "vault_state={vault_state_violations} dangling_pii_ref={pii_ref_dangling} \
             non_erased_destroyed={non_erased_pointing_destroyed_vault} \
             erased_live={erased_pointing_live_vault} \
             erased_without_destroyed={erased_without_destroyed_vault} \
             destroyed_missing_kdl={destroyed_vault_missing_applied_kdl} \
             unapplied_kdl={unapplied_kdl_rows}"
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "compaction",
        compaction_ok,
        format!(
            "job_lease_violations={job_active_lease_violations} \
             orphan_building_stale={orphan_building_stale} \
             unretired_below_cutoff={unretired_below_latest_cutoff}"
        ),
    );
    record_check(
        &mut checks,
        &mut failures,
        "audit",
        audit_ok,
        format!(
            "entries={audit_entries} valid={audit_valid} genesis_ok={audit_genesis_ok} \
             link_mismatches={audit_link_mismatches} hash_mismatches={audit_hash_mismatches}"
        ),
    );
    let all_clear = failures.is_empty();

    Ok(json!({
        "schema": schema_json,
        "blocks": {
            "items": block_items,
            "summary": {
                "count": block_ids.len(),
                "by_state": state_counts,
                "bytes_total": bytes_total,
                "bytes_ready": bytes_ready,
                "bytes_visible": bytes_visible,
                "checksum_mismatches": checksum_mismatches,
                "bytes_mismatches": bytes_mismatches,
                "decode_failures": decode_failures,
                "row_count_mismatches": row_count_mismatches,
                "superseded_target_missing": superseded_target_missing,
                "ready_with_superseded": ready_with_superseded,
                "visible_decode_failures": visible_decode_failures,
            }
        },
        "manifests": {
            "items": manifest_items,
            "epochs_contiguous": epochs_contiguous,
            "latest_missing": latest_missing,
            "dangling_refs": dangling_refs,
            "latest_non_ready_refs": latest_non_ready_refs,
            "ready_with_superseded": ready_with_superseded,
            "unvisible_ready_blocks": unvisible_ready_blocks,
            "cutoff_violations": cutoff_violations,
            "consistent": manifests_consistent,
            "latest_visible_blocks": latest_visible.len(),
            "latest_epoch": latest_epoch,
        },
        "visible": {
            "rows": visible_rows,
            "distinct": visible_distinct,
            "overlap": visible_overlap,
            "expected_rows": visible_expected_rows,
            "rows_match_expected_blocks": visible_rows_match,
            "decode_failures": visible_decode_failures,
            "event_ids_digest": reader.event_ids_digest,
            "logical_checksum": reader.digest,
        },
        "tables": tables,
        "consumers": {
            "outbox": {
                "total": outbox_total,
                "by_status": outbox_by_status,
                "lease_violations": outbox_lease_violations,
            },
            "tasks": {
                "total": tasks_total,
                "by_status": tasks_by_status,
                "lease_violations": tasks_lease_violations,
            },
            "ledger": {
                "total": ledger_total,
                "by_status": ledger_by_status,
                "sending_without_lease": sending_without_lease,
                "duplicate_idempotency_keys": duplicate_idempotency_keys,
            },
            "checkpoints": {
                "count": checkpoint_items.len(),
                "items": checkpoint_items,
            },
        },
        "identity": {
            "profiles": profiles_count,
            "vault_rows": vault_rows_count,
            "kdl_rows": kdl_rows_count,
            "violations": {
                "vault_state_violations": vault_state_violations,
                "pii_ref_dangling": pii_ref_dangling,
                "non_erased_pointing_destroyed_vault": non_erased_pointing_destroyed_vault,
                "erased_pointing_live_vault": erased_pointing_live_vault,
                "erased_without_destroyed_vault": erased_without_destroyed_vault,
                "destroyed_vault_missing_applied_kdl": destroyed_vault_missing_applied_kdl,
                "unapplied_kdl_rows": unapplied_kdl_rows,
            }
        },
        "compaction": {
            "windows": {"count": compaction_window_items.len(), "items": compaction_window_items},
            "jobs": {
                "total": job_total,
                "by_status": job_by_status,
                "active_lease_violations": job_active_lease_violations,
            },
            "unretired_log_rows": unretired_log_rows,
            "unretired_below_latest_cutoff": unretired_below_latest_cutoff,
            "building_blocks": building_blocks,
            "orphan_building_stale": orphan_building_stale,
        },
        "audit": {
            "entries": audit_entries,
            "max_seq": audit_max_seq,
            "genesis_ok": audit_genesis_ok,
            "chain_contiguous": audit_chain_contiguous,
            "hash_mismatches": audit_hash_mismatches,
            "link_mismatches": audit_link_mismatches,
            "head_hash": audit_head_hash_value,
            "valid": audit_valid,
        },
        "reader": reader.to_json(),
        "integrity": {
            "all_clear": all_clear,
            "checks": Value::Object(checks),
            "failures": failures,
        },
    }))
}

fn record_check(
    checks: &mut Map<String, Value>,
    failures: &mut Vec<String>,
    name: &str,
    ok: bool,
    detail: String,
) {
    checks.insert(name.to_string(), Value::Bool(ok));
    if !ok {
        failures.push(format!("{name}: {detail}"));
    }
}

async fn table_snapshot(conn: &mut PgConnection, table: &str) -> Result<Value> {
    let sql = format!("SELECT md5(t::text) AS row_hash FROM {table} t ORDER BY row_hash");
    let rows = sqlx::query(&sql).fetch_all(&mut *conn).await?;
    let mut hasher = Sha256::new();
    let mut count: i64 = 0;
    for row in &rows {
        let row_hash: String = row.try_get("row_hash")?;
        hasher.update(row_hash.as_bytes());
        count += 1;
    }
    Ok(json!({
        "rows": count,
        "digest": hex::encode(hasher.finalize()),
    }))
}

async fn status_counts(conn: &mut PgConnection, sql: &str) -> Result<BTreeMap<String, i64>> {
    let rows = sqlx::query(sql).fetch_all(&mut *conn).await?;
    let mut map = BTreeMap::new();
    for row in &rows {
        let status: String = row.try_get("status")?;
        let count: i64 = row.try_get("count")?;
        map.insert(status, count);
    }
    Ok(map)
}

// ---------------------------------------------------------------------------
// Reader probe
// ---------------------------------------------------------------------------

struct ReaderSummary {
    ok: bool,
    error: Option<String>,
    count: u64,
    unique_count: u64,
    no_limit_applied: bool,
    digest: Option<String>,
    event_ids_digest: Option<String>,
    trace: Value,
    estimate: Value,
    count_estimate_ok: bool,
    count_estimate_matches: bool,
    unique_matches: bool,
    duplicates_deduped: u64,
    manifest_epoch: Option<i64>,
}

impl ReaderSummary {
    fn to_json(&self) -> Value {
        json!({
            "ok": self.ok,
            "error": self.error,
            "count": self.count,
            "unique_count": self.unique_count,
            "no_limit_applied": self.no_limit_applied,
            "digest": self.digest,
            "event_ids_digest": self.event_ids_digest,
            "trace": self.trace,
            "count_estimate": self.estimate,
            "count_estimate_ok": self.count_estimate_ok,
            "count_estimate_matches": self.count_estimate_matches,
            "unique_matches": self.unique_matches,
        })
    }

    fn probe(&self) -> Value {
        json!({
            "ok": self.ok,
            "count": self.count,
            "unique_count": self.unique_count,
            "digest": self.digest,
            "duplicates_deduped": self.duplicates_deduped,
            "manifest_epoch": self.manifest_epoch,
        })
    }
}

fn trace_to_json(trace: &ScanTrace) -> Value {
    json!({
        "manifest_epoch": trace.manifest_epoch,
        "visible_blocks": trace.visible_blocks,
        "scanned_blocks": trace.scanned_blocks,
        "pruned_blocks": trace.pruned_blocks,
        "block_rows_scanned": trace.block_rows_scanned,
        "log_rows_scanned": trace.log_rows_scanned,
        "duplicates_deduped": trace.duplicates_deduped,
        "tombstones_filtered": trace.tombstones_filtered,
        "results_returned": trace.results_returned,
        "limit_applied": trace.limit_applied,
        "log_only": trace.log_only,
    })
}

async fn collect_reader(pool: &PgPool) -> Result<ReaderSummary> {
    let reader = HybridEventReader::new(pool.clone());
    let query = EventQuery {
        limit: Some(10_000),
        snapshot: Some(ReadSnapshot::latest(SCOPE)),
        ..EventQuery::default()
    };
    let mut ok = false;
    let mut error: Option<String> = None;
    let mut count: u64 = 0;
    let mut unique_count: u64 = 0;
    let mut no_limit_applied = false;
    let mut digest: Option<String> = None;
    let mut event_ids_digest: Option<String> = None;
    let mut trace_json = Value::Null;
    let mut duplicates_deduped: u64 = 0;
    let mut manifest_epoch: Option<i64> = None;
    match reader.scan(query.clone()).await {
        Ok(stream) => {
            let trace = stream.trace();
            duplicates_deduped = trace.duplicates_deduped;
            manifest_epoch = trace.manifest_epoch;
            no_limit_applied = !trace.limit_applied;
            trace_json = trace_to_json(trace);
            let events = stream.events();
            count = events.len() as u64;
            let mut ids = BTreeSet::new();
            let mut lines = Vec::with_capacity(events.len());
            for event in events {
                ids.insert(event.event_id.to_string());
                let line = serde_json::to_string(&json!({
                    "event_id": event.event_id.to_string(),
                    "occurred_at": fmt_ts(event.occurred_at),
                    "event_type": &event.event_type,
                    "customer_id": &event.customer_id,
                    "message_id": &event.message_id,
                    "source": &event.source,
                    "properties": &event.properties,
                }))
                .unwrap_or_default();
                lines.push(line);
            }
            lines.sort();
            unique_count = ids.len() as u64;
            digest = Some(sha256_hex(lines.join("\n").as_bytes()));
            let id_list: Vec<String> = ids.into_iter().collect();
            event_ids_digest = Some(sha256_hex(id_list.join("\n").as_bytes()));
            ok = true;
        }
        Err(err) => {
            error = Some(err.to_string());
        }
    }
    let (estimate, count_estimate_ok, count_estimate_matches) =
        match reader.count_estimate(&query).await {
            Ok(estimate) => {
                let matches = estimate.exact && !estimate.capped && estimate.estimated_rows == count;
                (
                    json!({
                        "ok": true,
                        "estimated_rows": estimate.estimated_rows,
                        "capped": estimate.capped,
                        "exact": estimate.exact,
                        "log_rows_counted": estimate.log_rows_counted,
                        "block_rows_counted": estimate.block_rows_counted,
                        "overlap_rows_counted": estimate.overlap_rows_counted,
                    }),
                    true,
                    matches,
                )
            }
            Err(err) => (json!({"ok": false, "error": err.to_string()}), false, false),
        };
    let unique_matches = ok && unique_count == count;
    Ok(ReaderSummary {
        ok,
        error,
        count,
        unique_count,
        no_limit_applied,
        digest,
        event_ids_digest,
        trace: trace_json,
        estimate,
        count_estimate_ok,
        count_estimate_matches,
        unique_matches,
        duplicates_deduped,
        manifest_epoch,
    })
}

async fn reader_probe(pool: &PgPool) -> Result<Value> {
    Ok(collect_reader(pool).await?.probe())
}

fn reader_signature(probe: &Value) -> (bool, u64, u64, Option<String>) {
    (
        probe.get("ok").and_then(Value::as_bool).unwrap_or(false),
        probe.get("count").and_then(Value::as_u64).unwrap_or(0),
        probe
            .get("unique_count")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        probe
            .get("digest")
            .and_then(Value::as_str)
            .map(str::to_string),
    )
}

// ---------------------------------------------------------------------------
// Verify
// ---------------------------------------------------------------------------

pub async fn verify(pool: &PgPool, expected: &Value) -> Result<Value> {
    let actual = snapshot(pool).await?;
    let diffs = diff_json(expected, &actual);
    let integrity_all_clear = is_all_clear(&actual);
    let integrity_failures = actual
        .pointer("/integrity/failures")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let diff_count = diffs.len();
    let passed = diffs.is_empty() && integrity_all_clear;
    Ok(json!({
        "passed": passed,
        "diffs": diffs,
        "diff_count": diff_count,
        "integrity_all_clear": integrity_all_clear,
        "integrity_failures": integrity_failures,
        "snapshot": actual,
    }))
}

// ---------------------------------------------------------------------------
// Resume
// ---------------------------------------------------------------------------

fn push_check(checks: &mut Vec<Value>, name: &str, passed: bool, detail: impl Into<String>) -> bool {
    checks.push(json!({"name": name, "passed": passed, "detail": detail.into()}));
    passed
}

fn checks_all_passed(checks: &[Value]) -> bool {
    checks
        .iter()
        .all(|check| check.get("passed").and_then(Value::as_bool).unwrap_or(false))
}

pub async fn resume(pool: &PgPool, expected: &Value) -> Result<Value> {
    let verify_report = verify(pool, expected).await?;
    let verify_passed = verify_report
        .get("passed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let snapshot_before = verify_report
        .get("snapshot")
        .cloned()
        .unwrap_or(Value::Null);
    if !verify_passed {
        let checks = vec![json!({
            "name": "pre_resume_verify",
            "passed": false,
            "detail": "pre-resume snapshot did not match expected or failed integrity",
        })];
        return Ok(json!({
            "passed": false,
            "stage": "verify_failed",
            "verify": verify_report,
            "checks": checks,
            "reader": {
                "before": Value::Null,
                "after_consumers": Value::Null,
                "after_compaction": Value::Null,
                "unchanged": false,
            },
            "consumer": {},
            "compaction": {},
            "snapshot_before": snapshot_before,
            "snapshot_after": Value::Null,
        }));
    }

    let mut checks: Vec<Value> = Vec::new();
    push_check(
        &mut checks,
        "pre_resume_verify",
        true,
        "restored snapshot matched expected and passed integrity",
    );

    let reader_before = reader_probe(pool).await?;

    // --- Outbox: dedupe replay, then claim + complete all pending fixture rows.
    let outbox = Outbox::new(RuntimeConfig::default())?;
    let existing_outbox_id: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM ops.outbox WHERE topic = $1 AND dedupe_key = $2",
    )
    .bind(OUTBOX_TOPIC)
    .bind("life004-outbox-1")
    .fetch_optional(pool)
    .await?;
    let pending_before: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.outbox WHERE topic = $1 AND status = 'pending'",
    )
    .bind(OUTBOX_TOPIC)
    .fetch_one(pool)
    .await?;
    let mut tx = pool.begin().await?;
    let enqueue_outcome = outbox
        .enqueue(
            &mut *tx,
            NewOutbox::new(OUTBOX_TOPIC, json!({"seq": 1})).dedupe_key("life004-outbox-1"),
        )
        .await?;
    tx.commit().await?;
    let dedupe_ok = matches!(
        enqueue_outcome,
        EnqueueOutcome::Deduplicated(id) if Some(id) == existing_outbox_id && existing_outbox_id.is_some()
    );
    push_check(
        &mut checks,
        "outbox_dedupe_replay",
        dedupe_ok,
        format!(
            "outcome={enqueue_outcome:?} existing_id={existing_outbox_id:?}"
        ),
    );

    let mut claimed_total: i64 = 0;
    let mut conn = pool.acquire().await?;
    loop {
        let claimed = outbox
            .claim(&mut *conn, OUTBOX_TOPIC, std::time::Duration::from_secs(60), 100)
            .await?;
        if claimed.is_empty() {
            break;
        }
        for item in &claimed {
            outbox.complete(&mut *conn, &item.lease).await?;
            claimed_total += 1;
        }
        if claimed_total > 10_000 {
            return Err(Life004Error::State(
                "outbox claim loop exceeded bound".to_string(),
            ));
        }
    }
    drop(conn);
    let pending_after: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.outbox WHERE topic = $1 AND status = 'pending'",
    )
    .bind(OUTBOX_TOPIC)
    .fetch_one(pool)
    .await?;
    let outbox_drained_ok = pending_before > 0 && claimed_total == pending_before && pending_after == 0;
    push_check(
        &mut checks,
        "outbox_drain",
        outbox_drained_ok,
        format!(
            "pending_before={pending_before} claimed={claimed_total} pending_after={pending_after}"
        ),
    );

    // --- Delivery ledger: duplicate idempotency key is a no-op, distinct send inserts.
    let duplicate_message_id = sha256_hex(b"life004-ledger-duplicate-seed-1");
    let duplicate_inserted = sqlx::query(
        "INSERT INTO delivery.send_ledger \
            (message_id, user_id, channel, origin, idempotency_key, provider, \
             status, attempts, metadata, created_at, updated_at) \
         VALUES ($1,'user-000001','email','api','life004-idem-seed-1','ses','queued',0,$2,now(),now()) \
         ON CONFLICT (idempotency_key) DO NOTHING",
    )
    .bind(&duplicate_message_id)
    .bind(json!({"life004": "resume_duplicate"}))
    .execute(pool)
    .await?
    .rows_affected();
    let new_message_id = sha256_hex(b"life004-ledger-resume-1");
    let new_inserted = sqlx::query(
        "INSERT INTO delivery.send_ledger \
            (message_id, user_id, channel, origin, idempotency_key, provider, \
             status, attempts, metadata, created_at, updated_at) \
         VALUES ($1,'user-000001','email','api','life004-idem-resume-1','ses','queued',0,$2,now(),now())",
    )
    .bind(&new_message_id)
    .bind(json!({"life004": "resume_new"}))
    .execute(pool)
    .await?
    .rows_affected();
    let ledger_ok = duplicate_inserted == 0 && new_inserted == 1;
    push_check(
        &mut checks,
        "ledger_idempotency",
        ledger_ok,
        format!(
            "duplicate_inserted={duplicate_inserted} new_inserted={new_inserted}"
        ),
    );

    // --- Checkpointed stream: duplicate append is idempotent and checkpoint advances.
    let checkpoint_stream = CheckpointedStream::default();
    let stream_events_before: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.stream_events WHERE stream = $1",
    )
    .bind(CHECKPOINT_STREAM)
    .fetch_one(pool)
    .await?;
    let mut conn = pool.acquire().await?;
    let appended = checkpoint_stream
        .append_event(
            &mut *conn,
            NewStreamEvent::new(CHECKPOINT_STREAM, "evt-3", json!({"n": 3})),
        )
        .await?;
    drop(conn);
    let stream_events_after: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM ops.stream_events WHERE stream = $1",
    )
    .bind(CHECKPOINT_STREAM)
    .fetch_one(pool)
    .await?;
    let duplicate_event_ok = appended.seq == 3
        && appended.event_key == "evt-3"
        && stream_events_before == stream_events_after;
    push_check(
        &mut checks,
        "checkpoint_duplicate_append",
        duplicate_event_ok,
        format!(
            "seq={} key={} events_before={stream_events_before} events_after={stream_events_after}",
            appended.seq, appended.event_key
        ),
    );

    let mut tx = pool.begin().await?;
    let checkpoint_before = checkpoint_stream
        .checkpoint(&mut *tx, CHECKPOINT_STREAM)
        .await?;
    let snapshot_horizon_xmin: i64 = sqlx::query_scalar(
        "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint",
    )
    .fetch_one(&mut *tx)
    .await?;
    let advance = CheckpointAdvance {
        stream: CHECKPOINT_STREAM.to_string(),
        expected_generation: checkpoint_before.generation,
        expected_horizon_xmin: checkpoint_before.horizon_xmin,
        snapshot_horizon_xmin,
        next_horizon_xmin: checkpoint_before.horizon_xmin,
        metadata: Some(json!({"life004": "resumed"})),
    };
    let checkpoint_after = checkpoint_stream
        .commit_checkpoint(&mut *tx, advance)
        .await?;
    tx.commit().await?;
    let checkpoint_ok = checkpoint_after.generation == checkpoint_before.generation + 1
        && checkpoint_after.horizon_xmin == checkpoint_before.horizon_xmin
        && checkpoint_after.metadata == json!({"life004": "resumed"});
    push_check(
        &mut checks,
        "checkpoint_commit",
        checkpoint_ok,
        format!(
            "generation {} -> {} horizon {} -> {} metadata={}",
            checkpoint_before.generation,
            checkpoint_after.generation,
            checkpoint_before.horizon_xmin,
            checkpoint_after.horizon_xmin,
            checkpoint_after.metadata
        ),
    );

    let reader_after_consumers = reader_probe(pool).await?;

    // --- Compaction resume: seal the still-unsealed fixture window.
    let latest_epoch_before = snapshot_before
        .pointer("/manifests/latest_epoch")
        .and_then(Value::as_i64);
    let config = fixture_compaction_config();
    let compactor = Compactor::new(pool.clone(), config)?;
    let budget = CompactionBudget::new(1)?;
    let report = compactor.run_once(budget).await?;
    let mut outcome_items: Vec<Value> = Vec::new();
    let mut sealed_row_count: Option<i64> = None;
    let mut sealed_output_blocks: Option<usize> = None;
    let mut sealed_manifest_epoch: Option<i64> = None;
    let mut unexpected_outcome = false;
    for outcome in &report.outcomes {
        match outcome {
            SealOutcome::Sealed(seal) => {
                sealed_row_count = Some(seal.row_count);
                sealed_output_blocks = Some(seal.output_block_ids.len());
                sealed_manifest_epoch = Some(seal.manifest_epoch);
                outcome_items.push(json!({
                    "kind": "sealed",
                    "job_id": seal.job_id.to_string(),
                    "window_start": fmt_ts(seal.window.window_start),
                    "window_end": fmt_ts(seal.window.window_end),
                    "manifest_epoch": seal.manifest_epoch,
                    "row_count": seal.row_count,
                    "output_block_count": seal.output_block_ids.len(),
                    "output_block_ids": seal.output_block_ids.iter().map(Uuid::to_string).collect::<Vec<_>>(),
                    "rows_marked": seal.rows_marked,
                    "logical_checksum": seal.logical_checksum,
                }));
            }
            other => {
                unexpected_outcome = true;
                outcome_items.push(json!({
                    "kind": "unexpected",
                    "detail": format!("{other:?}"),
                }));
            }
        }
    }
    let compaction_ran_ok = report.sealed == 1 && !unexpected_outcome;
    push_check(
        &mut checks,
        "compaction_sealed",
        compaction_ran_ok,
        format!(
            "swept_orphans={} enqueued={} claimed={} sealed={} outcomes={}",
            report.swept_orphans,
            report.enqueued,
            report.claimed,
            report.sealed,
            report.outcomes.len()
        ),
    );
    let expected_epoch = latest_epoch_before.map(|epoch| epoch + 1);
    let sealed_ok = sealed_row_count == Some(5)
        && sealed_output_blocks == Some(3)
        && expected_epoch.is_some()
        && sealed_manifest_epoch == expected_epoch;
    push_check(
        &mut checks,
        "compaction_result",
        sealed_ok,
        format!(
            "row_count={sealed_row_count:?} output_blocks={sealed_output_blocks:?} \
             manifest_epoch={sealed_manifest_epoch:?} expected_epoch={expected_epoch:?}"
        ),
    );

    let reader_after_compaction = reader_probe(pool).await?;
    let reader_unchanged = reader_signature(&reader_before)
        == reader_signature(&reader_after_consumers)
        && reader_signature(&reader_before) == reader_signature(&reader_after_compaction);
    push_check(
        &mut checks,
        "reader_unchanged",
        reader_unchanged,
        format!(
            "before={} after_consumers={} after_compaction={}",
            reader_before.get("count").cloned().unwrap_or(Value::Null),
            reader_after_consumers.get("count").cloned().unwrap_or(Value::Null),
            reader_after_compaction.get("count").cloned().unwrap_or(Value::Null)
        ),
    );

    let snapshot_after = snapshot(pool).await?;
    let snapshot_after_ok = is_all_clear(&snapshot_after);
    push_check(
        &mut checks,
        "snapshot_after_integrity",
        snapshot_after_ok,
        "post-resume snapshot integrity all_clear",
    );

    let passed = checks_all_passed(&checks);
    let stage = if passed { "completed" } else { "checks_failed" };
    Ok(json!({
        "passed": passed,
        "stage": stage,
        "verify": verify_report,
        "checks": checks,
        "reader": {
            "before": reader_before,
            "after_consumers": reader_after_consumers,
            "after_compaction": reader_after_compaction,
            "unchanged": reader_unchanged,
        },
        "consumer": {
            "outbox": {
                "existing_id": existing_outbox_id,
                "pending_before": pending_before,
                "claimed": claimed_total,
                "pending_after": pending_after,
                "dedupe_ok": dedupe_ok,
            },
            "ledger": {
                "duplicate_idempotency_key": "life004-idem-seed-1",
                "duplicate_inserted_rows": duplicate_inserted,
                "new_idempotency_key": "life004-idem-resume-1",
                "new_inserted_rows": new_inserted,
            },
            "checkpoint": {
                "stream": CHECKPOINT_STREAM,
                "generation_before": checkpoint_before.generation,
                "generation_after": checkpoint_after.generation,
                "horizon_before": checkpoint_before.horizon_xmin,
                "horizon_after": checkpoint_after.horizon_xmin,
                "snapshot_horizon_xmin": snapshot_horizon_xmin,
                "metadata_before": checkpoint_before.metadata,
                "metadata_after": checkpoint_after.metadata,
                "stream_events_before": stream_events_before,
                "stream_events_after": stream_events_after,
                "duplicate_event_ok": duplicate_event_ok,
            },
        },
        "compaction": {
            "swept_orphans": report.swept_orphans,
            "enqueued": report.enqueued,
            "claimed": report.claimed,
            "sealed": report.sealed,
            "outcomes": outcome_items,
            "manifest_epoch_before": latest_epoch_before,
            "manifest_epoch_after": sealed_manifest_epoch,
            "row_count": sealed_row_count,
            "output_block_count": sealed_output_blocks,
        },
        "snapshot_before": snapshot_before,
        "snapshot_after": snapshot_after,
    }))
}

// ---------------------------------------------------------------------------
// Unit tests (pure helpers; DB paths are covered by the drill harness)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_uuid_is_stable_and_v4_shaped() {
        let first = deterministic_uuid("event:sealed:0");
        let second = deterministic_uuid("event:sealed:0");
        let other = deterministic_uuid("event:sealed:1");
        assert_eq!(first, second);
        assert_ne!(first, other);
        let bytes = first.as_bytes();
        assert_eq!(bytes[6] & 0xf0, 0x40);
        assert_eq!(bytes[8] & 0xc0, 0x80);
    }

    #[test]
    fn anchor_hour_truncates_to_utc_hour() {
        let now = DateTime::<Utc>::from_timestamp(1_800_000_123, 456_789_000)
            .unwrap_or_else(Utc::now);
        let anchor = anchor_hour(now);
        assert_eq!(anchor.timestamp() % 3600, 0);
        assert_eq!(anchor.timestamp_subsec_nanos(), 0);
        assert!(anchor <= now);
    }

    #[test]
    fn timestamp_format_has_microseconds_and_z() {
        let ts = DateTime::<Utc>::from_timestamp(1_700_000_000, 123_456_000).unwrap_or_else(Utc::now);
        assert_eq!(fmt_ts(ts), "2023-11-14T22:13:20.123456Z");
    }

    #[test]
    fn sha256_hex_matches_known_digest() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(sha256_hex(b"").len(), 64);
    }

    #[test]
    fn diff_json_reports_paths_and_handles_equal_values() {
        let value = json!({"a": 1, "b": [1, 2], "c": "x"});
        assert!(diff_json(&value, &value).is_empty());
        let changed = json!({"a": 2, "b": [1, 3], "d": true});
        let diffs = diff_json(&value, &changed);
        assert!(diffs.iter().any(|line| line.starts_with("$.a:")), "{diffs:?}");
        assert!(diffs.iter().any(|line| line.starts_with("$.b[1]:")), "{diffs:?}");
        assert!(diffs.iter().any(|line| line.starts_with("$.c:")), "{diffs:?}");
        assert!(diffs.iter().any(|line| line.contains("$.d:")), "{diffs:?}");
    }

    #[test]
    fn diff_json_truncates_large_diffs() {
        let expected = json!({"items": (0..100).collect::<Vec<i64>>()});
        let actual = json!({"items": (0..100).map(|n| n + 1).collect::<Vec<i64>>()});
        let diffs = diff_json(&expected, &actual);
        assert_eq!(diffs.len(), MAX_DIFF_ENTRIES + 1);
        assert!(diffs.last().is_some_and(|line| line.contains("truncated")));
    }

    #[test]
    fn parse_cli_args_accepts_supported_commands() {
        let args = vec![
            "snapshot".to_string(),
            "--url".to_string(),
            "postgres://x".to_string(),
            "--out".to_string(),
            "out.json".to_string(),
        ];
        assert_eq!(
            parse_cli_args(&args),
            Ok(CliCommand::Snapshot {
                url: "postgres://x".to_string(),
                out: Some("out.json".to_string()),
            })
        );
        let args = vec![
            "verify".to_string(),
            "--url".to_string(),
            "postgres://x".to_string(),
            "--expected".to_string(),
            "expected.json".to_string(),
        ];
        assert_eq!(
            parse_cli_args(&args),
            Ok(CliCommand::Verify {
                url: "postgres://x".to_string(),
                expected: "expected.json".to_string(),
                out: None,
            })
        );
        assert!(parse_cli_args(&[]).is_err());
        assert!(parse_cli_args(&["verify".to_string(), "--url".to_string()]).is_err());
        assert!(
            parse_cli_args(&["verify".to_string(), "--url".to_string(), "u".to_string()]).is_err()
        );
        assert!(parse_cli_args(&[
            "seed".to_string(),
            "--url".to_string(),
            "u".to_string(),
            "--bogus".to_string(),
            "v".to_string()
        ])
        .is_err());
    }
}
