#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! FMT-003 block manifest and crash-safe visibility tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test block_manifest -- --test-threads=1

use std::error::Error;

use chrono::{DateTime, Duration, TimeZone, Utc};
use open_engage_storage::blocks::{
    BlockError, BlockMeta, BlockRepo, BlockState, ManifestTransition, PgBlockRepo, ReadSnapshot,
    SupersedeBlock, MAX_BLOCK_BYTES, MAX_VISIBLE_BLOCKS,
};
use open_engage_testkit::TestDb;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error>>;

fn window() -> (DateTime<Utc>, DateTime<Utc>) {
    let start = Utc
        .timestamp_opt(1_800_000_000, 0)
        .single()
        .expect("valid timestamp");
    (start, start + Duration::hours(1))
}

fn block_meta(
    block_id: Uuid,
    generation: i32,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    bytes: &[u8],
) -> BlockMeta {
    BlockMeta {
        block_id,
        format_version: 1,
        writer_version: "0.1.0".to_string(),
        schema_fingerprint: [7u8; 32],
        promoted_version: 0,
        level: 0,
        window_start,
        window_end,
        row_count: 1,
        uncompressed_bytes: 16,
        compressed_bytes: bytes.len() as i64,
        codec: "parquet".to_string(),
        checksum_sha256: Sha256::digest(bytes).into(),
        stats: json!({"row_count": 1}),
        generation,
    }
}

fn transition(
    scope: &str,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    visible_blocks: Vec<Uuid>,
) -> ManifestTransition {
    ManifestTransition::new(scope, window_start, window_end, visible_blocks, window_end)
}

async fn stage(
    repo: &PgBlockRepo,
    pool: &PgPool,
    meta: &BlockMeta,
    bytes: &[u8],
) -> Result<(), BlockError> {
    let mut tx = pool.begin().await?;
    repo.stage_block(&mut tx, meta, bytes).await?;
    tx.commit().await?;
    Ok(())
}

async fn commit(
    repo: &PgBlockRepo,
    pool: &PgPool,
    manifest: ManifestTransition,
) -> Result<open_engage_storage::blocks::ManifestEpoch, BlockError> {
    let mut tx = pool.begin().await?;
    let epoch = repo.commit_generation(&mut tx, manifest).await?;
    tx.commit().await?;
    Ok(epoch)
}

async fn finish(db: TestDb, result: TestResult) -> TestResult {
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn building_block_is_invisible_and_commit_generation_is_atomic() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset";
        let bytes = b"block-payload-a".to_vec();
        let block_id = Uuid::now_v7();
        let meta = block_meta(block_id, 1, start, end, &bytes);

        // Uncommitted staging is invisible to other connections and vanishes on rollback.
        let mut tx = db.pool.begin().await?;
        repo.stage_block(&mut tx, &meta, &bytes).await?;
        assert!(repo
            .visible_blocks(&ReadSnapshot::latest(scope))
            .await?
            .is_empty());
        tx.rollback().await?;
        let missing = repo
            .load_block(block_id)
            .await
            .expect_err("rolled-back block must not exist");
        assert_eq!(missing.code(), "block.not_found");
        assert!(!missing.is_retryable());

        // A committed `building` row is durable but visible only when a manifest references it.
        stage(&repo, &db.pool, &meta, &bytes).await?;
        assert!(repo
            .visible_blocks(&ReadSnapshot::latest(scope))
            .await?
            .is_empty());
        stage(&repo, &db.pool, &meta, &bytes).await?;
        let building = repo.load_block(block_id).await?;
        assert_eq!(building.state, BlockState::Building);
        assert!(building.ready_at.is_none());
        assert_eq!(building.data, bytes);

        // Publishing inside a transaction is invisible until commit and rolls back cleanly.
        let mut tx = db.pool.begin().await?;
        let uncommitted = repo
            .commit_generation(&mut tx, transition(scope, start, end, vec![block_id]))
            .await?;
        assert_eq!(uncommitted.epoch, 1);
        assert!(repo
            .visible_blocks(&ReadSnapshot::latest(scope))
            .await?
            .is_empty());
        let inside = repo
            .visible_blocks_in(&mut tx, &ReadSnapshot::latest(scope))
            .await?;
        assert_eq!(inside.len(), 1);
        tx.rollback().await?;
        assert!(repo
            .visible_blocks(&ReadSnapshot::latest(scope))
            .await?
            .is_empty());
        assert!(repo.manifest_epoch(scope, None).await?.is_none());
        let rolled_back = repo.load_block(block_id).await?;
        assert_eq!(rolled_back.state, BlockState::Building);
        assert!(rolled_back.ready_at.is_none());

        // Commit publishes the verified block and manifest epoch atomically.
        let epoch = commit(
            &repo,
            &db.pool,
            transition(scope, start, end, vec![block_id]),
        )
        .await?;
        assert_eq!(epoch.scope, scope);
        assert_eq!(epoch.epoch, 1);
        assert_eq!(epoch.window_start, start);
        assert_eq!(epoch.window_end, end);
        assert_eq!(epoch.cutoff, end);
        assert_eq!(epoch.visible_blocks, vec![block_id]);
        let visible = repo.visible_blocks(&ReadSnapshot::latest(scope)).await?;
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].block_id, block_id);
        assert_eq!(visible[0].checksum_sha256, meta.checksum_sha256);
        let ready = repo.load_block(block_id).await?;
        assert_eq!(ready.state, BlockState::Ready);
        assert!(ready.ready_at.is_some());
        assert_eq!(ready.data, bytes);
        // Staging the same identity after publish is idempotent.
        stage(&repo, &db.pool, &meta, &bytes).await?;
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn generation_transitions_supersede_retire_delete_and_rollback_atomically() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset";
        let bytes_a = b"generation-one".to_vec();
        let bytes_b = b"generation-two".to_vec();
        let id_a = Uuid::now_v7();
        let id_b = Uuid::now_v7();
        let meta_a = block_meta(id_a, 1, start, end, &bytes_a);
        let meta_b = block_meta(id_b, 2, start, end, &bytes_b);

        stage(&repo, &db.pool, &meta_a, &bytes_a).await?;
        let first = commit(&repo, &db.pool, transition(scope, start, end, vec![id_a])).await?;
        assert_eq!(first.epoch, 1);

        stage(&repo, &db.pool, &meta_b, &bytes_b).await?;
        let mut second = transition(scope, start, end, vec![id_b]);
        second.supersede = vec![SupersedeBlock {
            block_id: id_a,
            superseded_by: Some(id_b),
        }];
        let mut tx = db.pool.begin().await?;
        let epoch = repo.commit_generation(&mut tx, second).await?;
        assert_eq!(epoch.epoch, 2);
        tx.commit().await?;

        let visible = repo.visible_blocks(&ReadSnapshot::latest(scope)).await?;
        assert_eq!(
            visible.iter().map(|meta| meta.block_id).collect::<Vec<_>>(),
            vec![id_b]
        );
        let old = repo.load_block(id_a).await?;
        assert_eq!(old.state, BlockState::Retiring);
        assert_eq!(old.superseded_by, Some(id_b));
        let new = repo.load_block(id_b).await?;
        assert_eq!(new.state, BlockState::Ready);
        assert_eq!(new.superseded_by, None);

        // Serving a retiring generation through the manifest is rejected.
        let mut tx = db.pool.begin().await?;
        let rejected = repo
            .commit_generation(&mut tx, transition(scope, start, end, vec![id_a]))
            .await
            .expect_err("retiring blocks are not publishable");
        assert_eq!(rejected.code(), "block.state_invalid_transition");
        assert!(!rejected.is_retryable());
        tx.rollback().await?;

        // Ready blocks cannot be deleted; retiring blocks transition to deleted exactly once.
        let mut tx = db.pool.begin().await?;
        let ready_delete = repo
            .mark_deleted(&mut tx, &[id_b])
            .await
            .expect_err("ready block cannot be deleted directly");
        assert_eq!(ready_delete.code(), "block.state_invalid_transition");
        tx.rollback().await?;

        let mut tx = db.pool.begin().await?;
        assert_eq!(repo.mark_deleted(&mut tx, &[id_a]).await?, 1);
        tx.commit().await?;
        let deleted = repo.load_block(id_a).await?;
        assert_eq!(deleted.state, BlockState::Deleted);
        assert_eq!(deleted.superseded_by, Some(id_b));
        let mut tx = db.pool.begin().await?;
        let again = repo
            .mark_deleted(&mut tx, &[id_a])
            .await
            .expect_err("deleted block is not retiring");
        assert_eq!(again.code(), "block.state_invalid_transition");
        tx.rollback().await?;

        // A failed publish rollback leaves the old generation visible and unchanged.
        let bytes_c = b"generation-three".to_vec();
        let id_c = Uuid::now_v7();
        let meta_c = block_meta(id_c, 3, start, end, &bytes_c);
        stage(&repo, &db.pool, &meta_c, &bytes_c).await?;
        let mut third = transition(scope, start, end, vec![id_c]);
        third.supersede = vec![SupersedeBlock {
            block_id: id_b,
            superseded_by: Some(id_c),
        }];
        let mut tx = db.pool.begin().await?;
        let rolled_back = repo.commit_generation(&mut tx, third).await?;
        assert_eq!(rolled_back.epoch, 3);
        tx.rollback().await?;
        let visible = repo.visible_blocks(&ReadSnapshot::latest(scope)).await?;
        assert_eq!(
            visible.iter().map(|meta| meta.block_id).collect::<Vec<_>>(),
            vec![id_b]
        );
        let still_ready = repo.load_block(id_b).await?;
        assert_eq!(still_ready.state, BlockState::Ready);
        assert_eq!(still_ready.superseded_by, None);
        let still_building = repo.load_block(id_c).await?;
        assert_eq!(still_building.state, BlockState::Building);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn manifest_epochs_cutoffs_history_and_empty_generations_are_persisted() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset";
        let bytes_a = b"block-a".to_vec();
        let bytes_b = b"block-b".to_vec();
        let bytes_c = b"block-c".to_vec();
        let id_a = Uuid::now_v7();
        let id_b = Uuid::now_v7();
        let id_c = Uuid::now_v7();
        let meta_a = block_meta(id_a, 1, start, end, &bytes_a);
        let meta_b = block_meta(id_b, 1, start, end, &bytes_b);
        let meta_c = block_meta(id_c, 2, start, end, &bytes_c);
        stage(&repo, &db.pool, &meta_a, &bytes_a).await?;
        stage(&repo, &db.pool, &meta_b, &bytes_b).await?;

        let cutoff_one = start + Duration::minutes(30);
        let mut first = transition(scope, start, end, vec![id_a, id_b]);
        first.cutoff = cutoff_one;
        first.notes = json!({"reason": "seal"});
        let epoch_one = commit(&repo, &db.pool, first).await?;
        assert_eq!(epoch_one.epoch, 1);
        assert_eq!(epoch_one.cutoff, cutoff_one);
        assert_eq!(epoch_one.visible_blocks, vec![id_a, id_b]);
        assert_eq!(epoch_one.notes, json!({"reason": "seal"}));
        let fetched = repo
            .manifest_epoch(scope, None)
            .await?
            .expect("manifest epoch 1 exists");
        assert_eq!(fetched, epoch_one);
        assert_eq!(
            repo.manifest_epoch(scope, Some(1)).await?,
            Some(epoch_one.clone())
        );

        stage(&repo, &db.pool, &meta_c, &bytes_c).await?;
        let mut second = transition(scope, start, end, vec![id_c]);
        second.supersede = vec![
            SupersedeBlock {
                block_id: id_a,
                superseded_by: Some(id_c),
            },
            SupersedeBlock {
                block_id: id_b,
                superseded_by: Some(id_c),
            },
        ];
        let epoch_two = commit(&repo, &db.pool, second).await?;
        assert_eq!(epoch_two.epoch, 2);
        assert_eq!(epoch_two.cutoff, end);
        assert_eq!(repo.load_block(id_a).await?.superseded_by, Some(id_c));
        assert_eq!(repo.load_block(id_b).await?.superseded_by, Some(id_c));
        assert_eq!(repo.load_block(id_c).await?.state, BlockState::Ready);
        assert_eq!(repo.manifest_epoch(scope, Some(1)).await?, Some(epoch_one));

        // Retention-style generation with an empty visible set retires without replacement.
        let mut third = transition(scope, start, end, vec![]);
        third.supersede = vec![SupersedeBlock {
            block_id: id_c,
            superseded_by: None,
        }];
        let epoch_three = commit(&repo, &db.pool, third).await?;
        assert_eq!(epoch_three.epoch, 3);
        assert!(epoch_three.visible_blocks.is_empty());
        assert!(repo
            .visible_blocks(&ReadSnapshot::latest(scope))
            .await?
            .is_empty());
        let retired = repo.load_block(id_c).await?;
        assert_eq!(retired.state, BlockState::Retiring);
        assert_eq!(retired.superseded_by, None);
        assert_eq!(repo.manifest_epoch(scope, None).await?, Some(epoch_three));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn guards_reject_bad_checksum_size_state_and_bounds() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset";
        let bytes = b"guard-payload".to_vec();
        let block_id = Uuid::now_v7();
        let valid = block_meta(block_id, 1, start, end, &bytes);

        let mut bad_checksum = valid.clone();
        bad_checksum.checksum_sha256[0] ^= 0xff;
        let mut tx = db.pool.begin().await?;
        let error = repo
            .stage_block(&mut tx, &bad_checksum, &bytes)
            .await
            .expect_err("checksum mismatch must fail loudly");
        assert_eq!(error.code(), "block.checksum_mismatch");
        assert!(!error.is_retryable());
        tx.rollback().await?;

        let mut size_mismatch = valid.clone();
        size_mismatch.compressed_bytes += 1;
        let mut tx = db.pool.begin().await?;
        let error = repo
            .stage_block(&mut tx, &size_mismatch, &bytes)
            .await
            .expect_err("compressed_bytes must match data length");
        assert_eq!(error.code(), "block.size_mismatch");
        assert!(!error.is_retryable());
        tx.rollback().await?;

        for (meta, expected) in [
            (
                {
                    let mut meta = valid.clone();
                    meta.block_id = Uuid::nil();
                    meta
                },
                "block.invalid_block_id",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.format_version = 0;
                    meta
                },
                "block.invalid_format_version",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.writer_version = String::new();
                    meta
                },
                "block.invalid_writer_version",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.codec = String::new();
                    meta
                },
                "block.invalid_codec",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.window_end = start;
                    meta
                },
                "block.invalid_window",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.row_count = 0;
                    meta
                },
                "block.invalid_counts",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.uncompressed_bytes = -1;
                    meta
                },
                "block.invalid_counts",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.generation = 0;
                    meta
                },
                "block.invalid_counts",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.promoted_version =
                        i32::try_from(open_engage_formats::MAX_PROMOTED_VERSION + 1)
                            .unwrap_or(i32::MAX);
                    meta
                },
                "block.invalid_counts",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.stats = json!([1]);
                    meta
                },
                "block.invalid_stats",
            ),
            (
                {
                    let mut meta = valid.clone();
                    meta.compressed_bytes = MAX_BLOCK_BYTES as i64 + 1;
                    meta
                },
                "block.bytes_too_large",
            ),
        ] {
            let mut tx = db.pool.begin().await?;
            let error = repo
                .stage_block(&mut tx, &meta, &bytes)
                .await
                .expect_err("invalid block metadata must be rejected");
            assert_eq!(error.code(), expected);
            assert!(!error.is_retryable());
            tx.rollback().await?;
        }

        stage(&repo, &db.pool, &valid, &bytes).await?;
        let other_id = Uuid::now_v7();
        let other_bytes = b"other-guard".to_vec();
        let other = block_meta(other_id, 1, start, end, &other_bytes);
        stage(&repo, &db.pool, &other, &other_bytes).await?;

        let mut different = valid.clone();
        different.window_start = start + Duration::minutes(1);
        different.window_end = end;
        different.window_end = different.window_start + Duration::minutes(30);
        let mut tx = db.pool.begin().await?;
        let conflict = repo
            .stage_block(&mut tx, &different, &bytes)
            .await
            .expect_err("reusing a block id with different metadata must conflict");
        assert_eq!(conflict.code(), "block.already_exists_different");
        assert!(!conflict.is_retryable());
        tx.rollback().await?;

        // Manifest transition guards: validation and state conflicts leave no writes.
        let missing_id = Uuid::now_v7();
        let guard_cases = vec![
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.scope = String::new();
                    t
                },
                "manifest.invalid_scope",
            ),
            (
                transition(scope, end, start, vec![block_id]),
                "manifest.invalid_window",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.cutoff = start - Duration::seconds(1);
                    t
                },
                "manifest.invalid_cutoff",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.cutoff = end + Duration::seconds(1);
                    t
                },
                "manifest.invalid_cutoff",
            ),
            (
                transition(scope, start, end, vec![block_id, block_id]),
                "manifest.invalid_visible_blocks",
            ),
            (
                transition(scope, start, end, vec![missing_id]),
                "block.not_found",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.notes = json!([]);
                    t
                },
                "manifest.invalid_notes",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.supersede = vec![SupersedeBlock {
                        block_id,
                        superseded_by: Some(other_id),
                    }];
                    t
                },
                "manifest.invalid_supersede",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.supersede = vec![SupersedeBlock {
                        block_id: other_id,
                        superseded_by: Some(block_id),
                    }];
                    t
                },
                "block.state_invalid_transition",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.supersede = vec![SupersedeBlock {
                        block_id: missing_id,
                        superseded_by: Some(other_id),
                    }];
                    t
                },
                "block.not_found",
            ),
            (
                {
                    let mut t = transition(scope, start, end, vec![block_id]);
                    t.supersede = vec![SupersedeBlock {
                        block_id: other_id,
                        superseded_by: Some(Uuid::nil()),
                    }];
                    t
                },
                "manifest.invalid_supersede",
            ),
        ];
        for (manifest, expected) in guard_cases {
            let mut tx = db.pool.begin().await?;
            let error = repo
                .commit_generation(&mut tx, manifest)
                .await
                .expect_err("invalid manifest transition must be rejected");
            assert_eq!(error.code(), expected);
            assert!(!error.is_retryable());
            tx.rollback().await?;
        }
        assert!(repo.manifest_epoch(scope, None).await?.is_none());

        // Snapshot bounds.
        let oversized = ReadSnapshot::latest(scope).with_max_blocks(MAX_VISIBLE_BLOCKS + 1);
        let error = repo
            .visible_blocks(&oversized)
            .await
            .expect_err("max_blocks over cap rejected");
        assert_eq!(error.code(), "manifest.invalid_snapshot");
        assert!(!error.is_retryable());
        let zero = ReadSnapshot::latest(scope).with_max_blocks(0);
        assert_eq!(
            repo.visible_blocks(&zero).await.unwrap_err().code(),
            "manifest.invalid_snapshot"
        );
        let pinned_zero = ReadSnapshot::pinned(scope, 0);
        assert_eq!(
            repo.visible_blocks(&pinned_zero).await.unwrap_err().code(),
            "manifest.invalid_snapshot"
        );
        let empty_scope = ReadSnapshot::latest("");
        assert_eq!(
            repo.visible_blocks(&empty_scope).await.unwrap_err().code(),
            "manifest.invalid_scope"
        );

        // Publish both blocks, then enforce the visible-block query limit.
        commit(
            &repo,
            &db.pool,
            transition(scope, start, end, vec![block_id, other_id]),
        )
        .await?;
        let limited = ReadSnapshot::latest(scope).with_max_blocks(1);
        let error = repo
            .visible_blocks(&limited)
            .await
            .expect_err("query must not silently truncate visible blocks");
        assert_eq!(error.code(), "manifest.visible_blocks_limit_exceeded");
        assert!(!error.is_retryable());

        // Corrupt stored bytes fail loudly on load and return no partial data.
        let corrupt_id = Uuid::now_v7();
        let corrupt_bytes = b"corrupt-me".to_vec();
        let corrupt_meta = block_meta(corrupt_id, 1, start, end, &corrupt_bytes);
        stage(&repo, &db.pool, &corrupt_meta, &corrupt_bytes).await?;
        sqlx::query("UPDATE events.event_blocks SET data = $2 WHERE block_id = $1")
            .bind(corrupt_id)
            .bind(b"corrupt-xx".to_vec())
            .execute(&db.pool)
            .await?;
        let corrupt = repo
            .load_block(corrupt_id)
            .await
            .expect_err("corrupt stored bytes must fail loudly");
        assert_eq!(corrupt.code(), "block.checksum_mismatch");
        assert!(!corrupt.is_retryable());
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn visible_blocks_are_snapshot_consistent_during_concurrent_generation_commit() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset";
        let bytes_a = b"snapshot-a".to_vec();
        let bytes_b = b"snapshot-b".to_vec();
        let id_a = Uuid::now_v7();
        let id_b = Uuid::now_v7();
        let meta_a = block_meta(id_a, 1, start, end, &bytes_a);
        let meta_b = block_meta(id_b, 2, start, end, &bytes_b);
        stage(&repo, &db.pool, &meta_a, &bytes_a).await?;
        commit(&repo, &db.pool, transition(scope, start, end, vec![id_a])).await?;
        stage(&repo, &db.pool, &meta_b, &bytes_b).await?;

        // Reader pins a REPEATABLE READ snapshot before the new generation commits.
        let mut reader = db.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *reader)
            .await?;
        let before = repo
            .visible_blocks_in(&mut reader, &ReadSnapshot::latest(scope))
            .await?;
        assert_eq!(
            before.iter().map(|meta| meta.block_id).collect::<Vec<_>>(),
            vec![id_a]
        );

        let mut writer = db.pool.begin().await?;
        let mut next = transition(scope, start, end, vec![id_b]);
        next.supersede = vec![SupersedeBlock {
            block_id: id_a,
            superseded_by: Some(id_b),
        }];
        let epoch = repo.commit_generation(&mut writer, next).await?;
        assert_eq!(epoch.epoch, 2);
        writer.commit().await?;

        // The in-progress reader keeps its snapshot: old manifest + old ready block version.
        let during = repo
            .visible_blocks_in(&mut reader, &ReadSnapshot::latest(scope))
            .await?;
        assert_eq!(
            during.iter().map(|meta| meta.block_id).collect::<Vec<_>>(),
            vec![id_a]
        );
        let still_ready = repo.load_block(id_a).await?;
        assert_eq!(still_ready.state, BlockState::Retiring);
        assert_eq!(still_ready.superseded_by, Some(id_b));
        reader.commit().await?;

        // A new reader snapshot resolves the new generation atomically.
        let after = repo.visible_blocks(&ReadSnapshot::latest(scope)).await?;
        assert_eq!(
            after.iter().map(|meta| meta.block_id).collect::<Vec<_>>(),
            vec![id_b]
        );
        assert_eq!(repo.load_block(id_b).await?.state, BlockState::Ready);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn corrupted_bytea_on_read_fails_loudly_without_partial_data() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset-size-mismatch";
        let payload: Vec<u8> = (0..4096).map(|index| (index % 251) as u8).collect();
        let block_id = Uuid::now_v7();
        let meta = block_meta(block_id, 1, start, end, &payload);
        stage(&repo, &db.pool, &meta, &payload).await?;
        commit(
            &repo,
            &db.pool,
            transition(scope, start, end, vec![block_id]),
        )
        .await?;

        // A healthy control block remains loadable while the target is corrupted.
        let control_bytes = b"control-block-payload".to_vec();
        let control_id = Uuid::now_v7();
        let control_meta = block_meta(control_id, 1, start, end, &control_bytes);
        stage(&repo, &db.pool, &control_meta, &control_bytes).await?;

        // Truncated stored bytes with matching compressed_bytes fail checksum verification.
        let truncated = payload[..payload.len() - 17].to_vec();
        sqlx::query(
            "UPDATE events.event_blocks SET data = $2, compressed_bytes = $3 WHERE block_id = $1",
        )
        .bind(block_id)
        .bind(&truncated)
        .bind(truncated.len() as i64)
        .execute(&db.pool)
        .await?;
        let truncated_error = repo
            .load_block(block_id)
            .await
            .expect_err("truncated block must fail loudly");
        assert_eq!(truncated_error.code(), "block.checksum_mismatch");
        assert!(!truncated_error.is_retryable());
        assert!(!truncated_error.to_string().contains("control-block"));

        // An empty bytea is rejected rather than treated as an empty block.
        sqlx::query(
            "UPDATE events.event_blocks SET data = $2, compressed_bytes = $3 WHERE block_id = $1",
        )
        .bind(block_id)
        .bind(Vec::<u8>::new())
        .bind(0i64)
        .execute(&db.pool)
        .await?;
        let empty_error = repo
            .load_block(block_id)
            .await
            .expect_err("empty block must fail loudly");
        assert_eq!(empty_error.code(), "block.checksum_mismatch");
        assert!(!empty_error.is_retryable());

        // Tampered checksum metadata over otherwise intact bytes is rejected.
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = $2, compressed_bytes = $3, checksum_sha256 = $4 \
              WHERE block_id = $1",
        )
        .bind(block_id)
        .bind(&payload)
        .bind(payload.len() as i64)
        .bind([9u8; 32].as_slice())
        .execute(&db.pool)
        .await?;
        let checksum_error = repo
            .load_block(block_id)
            .await
            .expect_err("tampered checksum metadata must fail loudly");
        assert_eq!(checksum_error.code(), "block.checksum_mismatch");
        assert!(!checksum_error.is_retryable());

        // Defense-in-depth size check: relax only the table equality constraint in
        // this disposable test database, then store fewer bytes than compressed_bytes.
        let constraint: String = sqlx::query_scalar(
            "SELECT conname FROM pg_constraint \
              WHERE conrelid = 'events.event_blocks'::regclass AND contype = 'c' \
                AND pg_get_constraintdef(oid) LIKE '%compressed_bytes = octet_length(data)%'",
        )
        .fetch_one(&db.pool)
        .await?;
        let drop_constraint = format!(
            "ALTER TABLE events.event_blocks DROP CONSTRAINT \"{}\"",
            constraint.replace('"', "\"\"")
        );
        sqlx::query(&drop_constraint).execute(&db.pool).await?;
        let short = payload[..payload.len() - 1].to_vec();
        sqlx::query(
            "UPDATE events.event_blocks SET data = $2, checksum_sha256 = $3 WHERE block_id = $1",
        )
        .bind(block_id)
        .bind(&short)
        .bind(meta.checksum_sha256.as_slice())
        .execute(&db.pool)
        .await?;
        let size_error = repo
            .load_block(block_id)
            .await
            .expect_err("size-mismatched block must fail loudly");
        assert_eq!(size_error.code(), "block.size_mismatch");
        assert!(!size_error.is_retryable());

        // The manifest still lists the ready block; reading it fails loudly with no
        // partial data while unaffected blocks still load intact.
        let visible = repo.visible_blocks(&ReadSnapshot::latest(scope)).await?;
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].block_id, block_id);
        let still_corrupt = repo
            .load_block(block_id)
            .await
            .expect_err("corrupt visible block must keep failing");
        assert_eq!(still_corrupt.code(), "block.size_mismatch");
        assert!(!still_corrupt.is_retryable());
        assert_eq!(repo.load_block(control_id).await?.data, control_bytes);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn concurrent_generation_commits_allocate_unique_epochs_and_never_expose_partial_blocks(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgBlockRepo::new(db.pool.clone());
        let (start, end) = window();
        let scope = "dataset";
        let writers = 8usize;
        let mut metas = Vec::new();
        for index in 0..writers {
            let bytes = format!("concurrent-block-{index}").into_bytes();
            let block_id = Uuid::now_v7();
            let meta = block_meta(block_id, 1, start, end, &bytes);
            stage(&repo, &db.pool, &meta, &bytes).await?;
            metas.push((meta, bytes));
        }
        let staged_ids: Vec<Uuid> = metas.iter().map(|(meta, _)| meta.block_id).collect();
        let barrier = std::sync::Arc::new(Barrier::new(writers + 4));
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        let mut reader_tasks = Vec::new();
        for _ in 0..4 {
            let pool = db.pool.clone();
            let barrier = barrier.clone();
            let done = done.clone();
            let staged_ids = staged_ids.clone();
            let scope = scope.to_string();
            reader_tasks.push(tokio::spawn(async move {
                let repo = PgBlockRepo::new(pool.clone());
                barrier.wait().await;
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    let visible = repo
                        .visible_blocks(&ReadSnapshot::latest(&scope))
                        .await
                        .map_err(|error| error.to_string())?;
                    if visible.len() > 1 {
                        return Err(format!("partial visible set: {}", visible.len()));
                    }
                    for meta in visible {
                        if !staged_ids.contains(&meta.block_id) {
                            return Err("unknown visible block".to_string());
                        }
                        let record = repo
                            .load_block(meta.block_id)
                            .await
                            .map_err(|error| error.to_string())?;
                        if record.state != BlockState::Ready {
                            return Err("non-ready block became visible".to_string());
                        }
                    }
                    let _ = pool;
                    tokio::task::yield_now().await;
                }
                Ok::<(), String>(())
            }));
        }

        let mut writer_tasks = Vec::new();
        for (meta, _) in metas {
            let pool = db.pool.clone();
            let barrier = barrier.clone();
            let scope = scope.to_string();
            writer_tasks.push(tokio::spawn(async move {
                let repo = PgBlockRepo::new(pool.clone());
                barrier.wait().await;
                let mut tx = pool.begin().await.map_err(|error| error.to_string())?;
                let epoch = repo
                    .commit_generation(&mut tx, transition(&scope, start, end, vec![meta.block_id]))
                    .await
                    .map_err(|error| error.to_string())?;
                tx.commit().await.map_err(|error| error.to_string())?;
                Ok::<i64, String>(epoch.epoch)
            }));
        }

        let mut epochs = Vec::new();
        for task in writer_tasks {
            epochs.push(task.await.map_err(|error| error.to_string())??);
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        for task in reader_tasks {
            task.await.map_err(|error| error.to_string())??;
        }
        epochs.sort_unstable();
        assert_eq!(epochs, (1..=writers as i64).collect::<Vec<_>>());

        let latest = repo
            .manifest_epoch(scope, None)
            .await?
            .expect("manifest exists after concurrent commits");
        assert_eq!(latest.epoch, writers as i64);
        assert_eq!(latest.visible_blocks.len(), 1);
        let visible = repo.visible_blocks(&ReadSnapshot::latest(scope)).await?;
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].block_id, latest.visible_blocks[0]);
        assert_eq!(
            repo.load_block(visible[0].block_id).await?.state,
            BlockState::Ready
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}
