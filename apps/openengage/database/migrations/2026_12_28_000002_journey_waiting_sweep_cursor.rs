use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.query(open_engage_migrators::WAITING_SWEEP_CURSOR_UPGRADE).statement().await?;
    Ok(())
}
