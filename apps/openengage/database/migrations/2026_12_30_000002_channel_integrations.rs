use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.query(open_engage_migrators::CHANNEL_INTEGRATIONS_UPGRADE)
        .unprepared()
        .await?;
    Ok(())
}
