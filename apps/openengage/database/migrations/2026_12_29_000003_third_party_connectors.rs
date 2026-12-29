use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.query(open_engage_migrators::CONNECTOR_MARKETPLACE_UPGRADE)
        .unprepared()
        .await?;
    Ok(())
}
