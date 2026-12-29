use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.query(open_engage_migrators::DASHBOARD_PARITY_UPGRADE)
        .unprepared()
        .await?;
    Ok(())
}
