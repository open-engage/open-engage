use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.query(open_engage_migrators::JOURNEY_WEBHOOK_UPGRADE).statement().await?;
    tx.query(open_engage_migrators::SWEEP_CURSOR_UPGRADE).statement().await?;
    Ok(())
}
