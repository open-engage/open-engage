use open_engage_testkit::TestDb;
use tokio::process::Command;

#[tokio::test]
async fn cli_migrate_requires_only_the_database_url() -> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        let status = Command::new(env!("CARGO_BIN_EXE_openengage"))
            .env_clear()
            .env("APP_ENV", "local")
            .env("DATABASE_URL", db.url())
            .env("OPENENGAGE_DATABASE_URL", db.url())
            .args(["migrate", "--force"])
            .status()
            .await?;
        anyhow::ensure!(status.success(), "migrate failed without runtime secrets");
        anyhow::ensure!(open_engage_storage::schema_ready(&db.pool).await?);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
