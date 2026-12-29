//! Segment snapshot expansion.
//!
//! The audience is captured from one PostgreSQL transaction view (REPEATABLE
//! READ + a shared lock on the segment definition) and linked child batches
//! are created in the same transaction. The parent stays `processing` until
//! storage aggregates every child's terminal outcome; a restart resumes from
//! the durable child rows rather than claiming early success.

use open_engage_connectors::providers::common as pcommon;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::delivery as store;
use store::{
    ConnectionRecord, ConnectorDeliveryRecord, DeliveryFinish, FlowRecord, JobRecord, NewDelivery,
};

async fn finish_dead(
    pool: &PgPool,
    job: &JobRecord,
    job_lease: Uuid,
    flow: &FlowRecord,
    d: &ConnectorDeliveryRecord,
    delivery_lease: Uuid,
    reason: &str,
) -> crate::Result<()> {
    let n = d.item_count;
    let finish = DeliveryFinish {
        status: "dead".to_string(),
        last_status_code: None,
        last_error: Some(reason.to_string()),
        provider_ref: None,
        item_count: n,
        success_count: 0,
        failed_count: n,
        failure_summary: json!([{
            "reason": reason,
            "count": n.max(1),
            "retriable": false
        }]),
        request_preview: json!({
            "kind": "snapshot",
            "flow_id": flow.flow_id.to_string(),
            "item_count": n
        }),
        response_preview: json!({"action_required": reason}),
    };
    let mut tx = pool.begin().await?;
    let updated =
        store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, &finish).await?;
    if updated {
        store::set_flow_last_run(&mut tx, flow.flow_id, Some(reason)).await?;
        let result =
            json!({"status": "dead", "delivery_id": d.delivery_id.to_string(), "error": reason});
        let _ = store::complete_job(&mut tx, job.job_id, job_lease, &result).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn finish_cancelled(
    pool: &PgPool,
    job: &JobRecord,
    job_lease: Uuid,
    flow: &FlowRecord,
    d: &ConnectorDeliveryRecord,
    delivery_lease: Uuid,
    reason: &str,
) -> crate::Result<()> {
    let finish = DeliveryFinish {
        status: "cancelled".to_string(),
        last_status_code: None,
        last_error: Some(reason.to_string()),
        provider_ref: None,
        item_count: 0,
        success_count: 0,
        failed_count: 0,
        failure_summary: json!([{
            "reason": reason,
            "count": 0,
            "retriable": false
        }]),
        request_preview: json!({
            "kind": "snapshot",
            "flow_id": flow.flow_id.to_string(),
            "members": 0
        }),
        response_preview: json!({"note": "snapshot cancelled before provider dispatch"}),
    };
    let mut tx = pool.begin().await?;
    let updated =
        store::finish_delivery_fenced(&mut tx, d.delivery_id, delivery_lease, &finish).await?;
    if updated {
        store::set_flow_last_run(&mut tx, flow.flow_id, Some(reason)).await?;
        let result = json!({"status": "cancelled", "delivery_id": d.delivery_id.to_string(), "reason": reason});
        let _ = store::complete_job(&mut tx, job.job_id, job_lease, &result).await?;
    }
    tx.commit().await?;
    Ok(())
}

fn chunked(items: &[String], size: usize) -> Vec<Vec<String>> {
    if items.is_empty() {
        return Vec::new();
    }
    items
        .chunks(size.max(1))
        .map(|chunk| chunk.to_vec())
        .collect()
}

/// Expand an `audience_snapshot` delivery into linked, ordered child batches.
pub(crate) async fn expand_snapshot(
    pool: &PgPool,
    d: &ConnectorDeliveryRecord,
    job: &JobRecord,
    job_lease: Uuid,
    delivery_lease: Uuid,
    flow: &FlowRecord,
    conn: &ConnectionRecord,
) -> crate::Result<()> {
    if flow.kind != "audience_sync" && flow.kind != "record_sync" {
        return finish_dead(
            pool,
            job,
            job_lease,
            flow,
            d,
            delivery_lease,
            "unsupported_snapshot_kind",
        )
        .await;
    }
    let Some(segment_id) = flow.segment_id else {
        return finish_dead(
            pool,
            job,
            job_lease,
            flow,
            d,
            delivery_lease,
            "segment_required_for_snapshot",
        )
        .await;
    };
    if flow.target.get("sync_mode").and_then(Value::as_str) == Some("replace") {
        return finish_dead(
            pool,
            job,
            job_lease,
            flow,
            d,
            delivery_lease,
            "replace_sync_unsupported",
        )
        .await;
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let other_snapshot =
        store::has_other_active_snapshot(&mut tx, flow.flow_id, d.delivery_id).await?;
    if other_snapshot {
        tx.rollback().await?;
        return finish_dead(
            pool,
            job,
            job_lease,
            flow,
            d,
            delivery_lease,
            "snapshot_already_running",
        )
        .await;
    }
    let capture = store::capture_segment_members(&mut tx, segment_id).await?;
    let captured = match capture {
        store::SegmentCapture::Captured(captured) => captured,
        store::SegmentCapture::NotReady {
            membership_status,
            reason,
        } => {
            tx.rollback().await?;
            return finish_dead(
                pool,
                job,
                job_lease,
                flow,
                d,
                delivery_lease,
                &format!("segment_not_ready:{reason}:{membership_status}"),
            )
            .await;
        }
        store::SegmentCapture::NotFound => {
            tx.rollback().await?;
            return finish_dead(
                pool,
                job,
                job_lease,
                flow,
                d,
                delivery_lease,
                "segment_not_found",
            )
            .await;
        }
    };

    let captured_set: std::collections::HashSet<&str> =
        captured.user_ids.iter().map(String::as_str).collect();
    let removals: Vec<String> = if flow.kind == "audience_sync" {
        store::locally_exported_audience_users(&mut tx, flow.flow_id)
            .await?
            .into_iter()
            .filter(|user_id| !captured_set.contains(user_id.as_str()))
            .collect()
    } else {
        Vec::new()
    };
    let additions = captured.user_ids.clone();
    if additions.is_empty() && removals.is_empty() {
        tx.rollback().await?;
        return finish_cancelled(
            pool,
            job,
            job_lease,
            flow,
            d,
            delivery_lease,
            "snapshot_empty",
        )
        .await;
    }

    let cap_word = if flow.kind == "record_sync" {
        "record"
    } else {
        "audience"
    };
    let chunk_size = pcommon::batch_size(&conn.provider, cap_word).max(1);
    let add_chunks = chunked(&additions, chunk_size);
    let removal_chunks = chunked(&removals, chunk_size);
    let total_users = additions.len() + removals.len();
    let total_users_i32 = i32::try_from(total_users).unwrap_or(i32::MAX);
    let response_meta = json!({
        "snapshot": true,
        "captured_members": additions.len(),
        "additions": additions.len(),
        "removals_from_local_history": removals.len(),
        "reconcile_scope": "adds_current_members_plus_removals_from_local_delivery_history",
        "rule_version": captured.rule_version,
        "note": "Parent completes only after child batches reach terminal state"
    });
    let begun = store::begin_snapshot_parent_tx(
        &mut tx,
        d.delivery_id,
        delivery_lease,
        total_users_i32,
        &response_meta,
    )
    .await?;
    if !begun {
        tx.rollback().await?;
        return Ok(());
    }

    let seed = (d.delivery_id.as_u128() % 9_000_000_000_000) as u64 + 1;
    let session_id = i64::try_from(seed).unwrap_or(1);
    let mut seq: i64 = 0;
    let estimated_total = i64::try_from(additions.len()).unwrap_or(i64::MAX);
    let add_chunks_len = add_chunks.len();
    for (idx, chunk) in add_chunks.iter().enumerate() {
        seq += 1;
        let (child_kind, child_op) = if flow.kind == "record_sync" {
            ("record", "upsert")
        } else {
            ("audience_batch", "add")
        };
        let payload = json!({
            "user_ids": chunk,
            "snapshot_parent": d.delivery_id.to_string(),
            "snapshot_role": "add",
            "session_id": session_id,
            "batch_seq": seq,
            "last_batch_flag": idx + 1 == add_chunks_len,
            "is_first_batch": idx == 0,
            "estimated_total": estimated_total,
        });
        let input = NewDelivery {
            flow_id: flow.flow_id,
            kind: child_kind.to_string(),
            op: child_op.to_string(),
            subject_id: None,
            dedupe_key: format!("snap:{}:{}", d.delivery_id.simple(), seq),
            payload,
            max_attempts: None,
            due_at: None,
            item_count: i32::try_from(chunk.len()).unwrap_or(i32::MAX),
        };
        if store::insert_delivery_and_job(&mut tx, &input)
            .await?
            .is_none()
        {
            tx.rollback().await?;
            return Err(crate::EngineError::Conflict(
                "snapshot child dedupe conflict".to_string(),
            ));
        }
    }
    for chunk in &removal_chunks {
        seq += 1;
        let payload = json!({
            "user_ids": chunk,
            "snapshot_parent": d.delivery_id.to_string(),
            "snapshot_role": "remove",
            "session_id": session_id,
            "batch_seq": seq,
            "last_batch_flag": true,
            "is_first_batch": false,
            "estimated_total": estimated_total,
        });
        let input = NewDelivery {
            flow_id: flow.flow_id,
            kind: "audience_batch".to_string(),
            op: "remove".to_string(),
            subject_id: None,
            dedupe_key: format!("snap:{}:{}", d.delivery_id.simple(), seq),
            payload,
            max_attempts: None,
            due_at: None,
            item_count: i32::try_from(chunk.len()).unwrap_or(i32::MAX),
        };
        if store::insert_delivery_and_job(&mut tx, &input)
            .await?
            .is_none()
        {
            tx.rollback().await?;
            return Err(crate::EngineError::Conflict(
                "snapshot child dedupe conflict".to_string(),
            ));
        }
    }
    store::refresh_snapshot_parent_tx(&mut tx, d.delivery_id).await?;
    let result = json!({
        "status": "processing",
        "delivery_id": d.delivery_id.to_string(),
        "children": seq
    });
    let completed = store::complete_job(&mut tx, job.job_id, job_lease, &result).await?;
    if !completed {
        tx.rollback().await?;
        return Ok(());
    }
    tx.commit().await?;
    Ok(())
}
