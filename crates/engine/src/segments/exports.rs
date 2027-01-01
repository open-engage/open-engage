use open_engage_contracts::Config;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

use super::*;

pub(super) async fn write_export(
    pool: &PgPool,
    segment_id: Uuid,
    path: &std::path::Path,
) -> Result<(i64, i64)> {
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;

    let mut file = tokio::fs::File::create_new(path).await?;
    file.write_all(b"user_id,matched_at,source,rule_version\n")
        .await?;
    let mut chunks = store::export_rows(pool, segment_id).chunks(512);
    let mut rows = 0;
    while let Some(chunk) = chunks.next().await {
        let mut csv = csv::Writer::from_writer(Vec::new());
        for row in chunk {
            let (user, matched, source, version) = row?;
            // Formula-injection guard (04 §6.8), matching import/DSAR exports.
            let user = crate::security::escape_csv_cell(&user);
            let source = crate::security::escape_csv_cell(&source);
            csv.serialize((user, rfc3339(matched), source, version))
                .map_err(|e| EngineError::Internal(e.to_string()))?;
            rows += 1;
        }
        let bytes = csv
            .into_inner()
            .map_err(|e| EngineError::Internal(e.to_string()))?;
        file.write_all(&bytes).await?;
    }
    file.flush().await?;
    Ok((rows, file.metadata().await?.len() as i64))
}

pub(super) async fn process_export_jobs(
    pool: &PgPool,
    cfg: &Config,
    batch: usize,
) -> Result<()> {
    let lease = Uuid::now_v7();
    let limit = batch.clamp(1, 5) as i64;
    let jobs = store::claim_jobs(pool, "export.csv", lease, limit).await?;
    for job in jobs {
        let export_id = job
            .payload
            .get("export_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let done = async {
            let export_id =
                export_id.ok_or_else(|| EngineError::InvalidInput("export_id missing".into()))?;
            let export = store::get_export(pool, export_id)
                .await?
                .ok_or_else(|| EngineError::NotFound("export not found".into()))?;
            if export.kind != "segment_members" {
                return Err(EngineError::InvalidInput("unsupported export kind".into()));
            }
            let segment_id = export
                .params
                .get("segment_id")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<Uuid>().ok())
                .ok_or_else(|| EngineError::InvalidInput("segment_id missing".into()))?;
            let dir = std::path::Path::new(&cfg.export_dir);
            tokio::fs::create_dir_all(dir).await?;
            let file_name = format!("{export_id}.csv");
            let pending = dir.join(format!("{export_id}.{lease}.tmp"));
            let result = async {
                let (rows, bytes) = write_export(pool, segment_id, &pending).await?;
                tokio::fs::rename(&pending, dir.join(&file_name)).await?;
                store::complete_export(pool, export_id, &file_name, bytes, rows).await?;
                Ok::<(), EngineError>(())
            }
            .await;
            if result.is_err() {
                let _ = tokio::fs::remove_file(&pending).await;
            }
            result?;
            Ok::<(), EngineError>(())
        }
        .await;
        match done {
            Ok(()) => {
                if !store::complete_job(pool, job.job_id, lease, None).await? {
                    tracing::warn!(job_id=%job.job_id,"segment job lost its lease");
                }
            }
            Err(e) => {
                if let Some(eid) = export_id {
                    store::fail_export(pool, eid, &e.to_string()).await?;
                }
                store::fail_job(pool, job.job_id, lease, &e.to_string()).await?;
            }
        }
    }
    Ok(())
}
