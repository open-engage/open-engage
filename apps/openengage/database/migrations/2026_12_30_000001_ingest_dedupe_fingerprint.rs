use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.query(open_engage_migrators::INGEST_DEDUPE_FINGERPRINT_UPGRADE)
        .unprepared()
        .await?;
    Ok(())
}
