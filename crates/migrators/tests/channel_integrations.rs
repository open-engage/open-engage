use open_engage_migrators::{migrations, status, up, UpOutcome};
use sqlx::{Connection, PgConnection, PgPool};
use std::error::Error;
use uuid::Uuid;

type TestResult = std::result::Result<(), Box<dyn Error>>;

struct TestDatabase {
    pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDatabase {
    async fn empty() -> std::result::Result<TestDatabase, Box<dyn Error>> {
        let admin_url = std::env::var("OPENENGAGE_TEST_DATABASE_URL")?;
        let name = format!("oe_test_migrators_{}", Uuid::now_v7().simple());
        let mut conn = PgConnection::connect(&admin_url).await?;
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        let url = with_dbname(&admin_url, &name);
        let pool = PgPool::connect(&url).await?;
        Ok(TestDatabase {
            pool,
            admin_url,
            name,
        })
    }

    async fn teardown(self) -> std::result::Result<(), Box<dyn Error>> {
        let name = self.name;
        self.pool.close().await;
        let mut conn = PgConnection::connect(&self.admin_url).await?;
        sqlx::query(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        Ok(())
    }
}

fn with_dbname(url: &str, dbname: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let authority = base.find("://").map_or(0, |i| i + 3);
    let host_end = base[authority..]
        .find('/')
        .map_or(base.len(), |i| authority + i);
    let result = format!("{}/{dbname}", &base[..host_end]);
    match query {
        Some(q) => format!("{result}?{q}"),
        None => result,
    }
}

async fn assert_channel_constraints(pool: &PgPool) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id) VALUES ('u1'), ('u2'), ('u3') \
         ON CONFLICT (user_id) DO NOTHING",
    )
    .execute(pool)
    .await?;
    // Two env connections for different channels; route FK rejects cross-channel.
    let email_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.channel_connections \
         (channel, provider_key, name, credential_source, auth_type, public_config, created_by) \
         VALUES ('email','ses','SES env','environment','api_key','{}'::jsonb,'environment') \
         RETURNING connection_id",
    )
    .fetch_one(pool)
    .await?;
    let sms_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.channel_connections \
         (channel, provider_key, name, credential_source, auth_type, public_config, created_by) \
         VALUES ('sms','twilio','Twilio env','environment','basic','{}'::jsonb,'environment') \
         RETURNING connection_id",
    )
    .fetch_one(pool)
    .await?;
    let cross = sqlx::query(
        "INSERT INTO delivery.channel_routes (channel, connection_id, priority, is_default) \
         VALUES ('email', $1, 0, false)",
    )
    .bind(sms_id)
    .execute(pool)
    .await;
    assert!(cross.is_err(), "cross-channel route must be rejected");

    sqlx::query(
        "INSERT INTO delivery.channel_routes (channel, connection_id, priority, is_default) \
         VALUES ('email', $1, 0, true)",
    )
    .bind(email_id)
    .execute(pool)
    .await?;
    let second_email: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.channel_connections \
         (channel, provider_key, name, credential_source, auth_type, public_config, created_by) \
         VALUES ('email','custom_ses','SES custom env','environment','api_key','{}'::jsonb,'environment') \
         RETURNING connection_id",
    )
    .fetch_one(pool)
    .await?;
    let second_default = sqlx::query(
        "INSERT INTO delivery.channel_routes (channel, connection_id, priority, is_default) \
         VALUES ('email', $1, 10, true)",
    )
    .bind(second_email)
    .execute(pool)
    .await;
    assert!(
        second_default.is_err(),
        "only one enabled default route per channel"
    );

    // Legacy provider strings stay readable; provider CHECK is dropped.
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, provider, connection_id, metadata) \
         VALUES (repeat('d', 64), 'u1', 'email', 'api', 'channel-test-idem', 'legacy_custom_provider', $1, '{}'::jsonb)",
    )
    .bind(email_id)
    .execute(pool)
    .await?;
    let legacy_provider: Option<String> = sqlx::query_scalar(
        "SELECT provider FROM delivery.send_ledger WHERE idempotency_key='legacy-idem-1'",
    )
    .fetch_optional(pool)
    .await?;
    if let Some(provider) = legacy_provider {
        assert_eq!(provider, "ses");
    }

    // provider_events: legacy null-scope dedupe + scoped dedupe + no provider check.
    let first = sqlx::query(
        "INSERT INTO delivery.provider_events (provider, provider_event_id, event_type, payload) \
         VALUES ('ses','dedupe-legacy','delivered','{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(pool)
    .await?
    .rows_affected();
    let second = sqlx::query(
        "INSERT INTO delivery.provider_events (provider, provider_event_id, event_type, payload) \
         VALUES ('ses','dedupe-legacy','delivered','{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(pool)
    .await?
    .rows_affected();
    assert_eq!((first, second), (1, 0));
    let scoped_first = sqlx::query(
        "INSERT INTO delivery.provider_events (provider, provider_event_id, connection_id, event_type, payload) \
         VALUES ('ses','dedupe-legacy',$1,'delivered','{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .bind(email_id)
    .execute(pool)
    .await?
    .rows_affected();
    let scoped_second = sqlx::query(
        "INSERT INTO delivery.provider_events (provider, provider_event_id, connection_id, event_type, payload) \
         VALUES ('ses','dedupe-legacy',$1,'delivered','{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .bind(sms_id)
    .execute(pool)
    .await?
    .rows_affected();
    assert_eq!((scoped_first, scoped_second), (1, 1));
    let custom_event = sqlx::query(
        "INSERT INTO delivery.provider_events (provider, provider_event_id, event_type, payload) \
         VALUES ('custom_provider','custom-event','delivered','{}'::jsonb)",
    )
    .execute(pool)
    .await;
    assert!(custom_event.is_ok(), "provider CHECK should be dropped");

    // provider_responses accepts source='test' and preserves scope columns.
    sqlx::query(
        "INSERT INTO delivery.provider_responses \
         (source, record_id, connection_id, provider_key, status_code, response_headers) \
         VALUES ('test', $1, $2, 'ses', 200, '{}'::jsonb)",
    )
    .bind(email_id.to_string())
    .bind(email_id)
    .execute(pool)
    .await?;
    let old_responses: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.provider_responses WHERE record_id='legacy-record-1'",
    )
    .fetch_one(pool)
    .await?;
    assert!(old_responses <= 1);

    // suppressions: provider_opt_out + legacy twilio_opt_out coexist, all channels.
    let insert_opt_out = sqlx::query(
        "INSERT INTO delivery.suppressions (channel, recipient_hash, reason) \
         VALUES ('webhook', decode(repeat('dd', 32), 'hex'), 'provider_opt_out')",
    )
    .execute(pool)
    .await;
    assert!(insert_opt_out.is_ok());

    // devices: wider push providers + connection preference FK.
    sqlx::query(
        "INSERT INTO identity.devices (user_id, token_hash, token_prefix, platform, provider, connection_id) \
         VALUES ('u2', decode(repeat('ee', 32), 'hex'), 'tok', 'android', 'expo', $1)",
    )
    .bind(email_id)
    .execute(pool)
    .await?;
    let custom_device = sqlx::query(
        "INSERT INTO identity.devices (user_id, token_hash, token_prefix, platform, provider) \
         VALUES ('u3', decode(repeat('ff', 32), 'hex'), 'tok', 'ios', 'custom_acme')",
    )
    .execute(pool)
    .await;
    assert!(custom_device.is_ok());

    // jobs: token refresh kind accepted.
    let refresh_job = sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload) VALUES ('channel.refresh_token', '{}'::jsonb)",
    )
    .execute(pool)
    .await;
    assert!(refresh_job.is_ok());

    // templates keep legacy row and accept connection_id.
    sqlx::query(
        "INSERT INTO delivery.templates (name, channel, body) VALUES ('legacy-template', 'email', 'hello') \
         ON CONFLICT (name, version) DO NOTHING",
    )
    .execute(pool)
    .await?;
    let template_conn: Option<Uuid> = sqlx::query_scalar(
        "SELECT connection_id FROM delivery.templates WHERE name='legacy-template'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(template_conn, None);
    sqlx::query("UPDATE delivery.templates SET connection_id=$1 WHERE name='legacy-template'")
        .bind(email_id)
        .execute(pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn fresh_install_and_upgrade_apply_channel_integrations() -> TestResult {
    let db = TestDatabase::empty().await?;
    let result: TestResult = async {
        assert_eq!(up(&db.pool).await?, UpOutcome::Applied);
        assert!(status(&db.pool).await?);
        assert_eq!(up(&db.pool).await?, UpOutcome::AlreadyApplied);
        assert_channel_constraints(&db.pool).await?;
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    result?;
    teardown?;
    Ok(())
}

#[tokio::test]
async fn upgrade_from_previous_schema_preserves_rows_and_is_idempotent() -> TestResult {
    let db = TestDatabase::empty().await?;
    let result: TestResult = async {
        sqlx::raw_sql(include_str!("fixtures/previous_channel_schema.sql"))
            .execute(&db.pool)
            .await?;
        let channel_sql = migrations()
            .iter()
            .find(|migration| migration.version == 13)
            .map(|migration| migration.sql)
            .ok_or("missing channel_integrations migration")?;
        sqlx::raw_sql(channel_sql).execute(&db.pool).await?;
        // Re-running the upgrade SQL must be safe/idempotent.
        sqlx::raw_sql(channel_sql).execute(&db.pool).await?;

        // Existing rows preserved.
        let ledger_count: i64 = sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(ledger_count, 1);
        let ledger_allow_fallback: bool = sqlx::query_scalar(
            "SELECT allow_fallback FROM delivery.send_ledger WHERE idempotency_key='legacy-idem-1'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert!(ledger_allow_fallback);
        let legacy_event_id: Option<Uuid> = sqlx::query_scalar(
            "SELECT event_id FROM delivery.provider_events WHERE provider_event_id='legacy-event-1'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert!(legacy_event_id.is_some());
        let devices_count: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.devices")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(devices_count, 1);
        let jobs_count: i64 = sqlx::query_scalar("SELECT count(*) FROM delivery.jobs")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(jobs_count, 1);
        let legacy_response: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.provider_responses WHERE record_id='legacy-record-1'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(legacy_response, 1);
        let twilio_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.suppressions WHERE reason='twilio_opt_out'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(twilio_rows, 1);
        let bounce_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.suppressions WHERE reason='bounce'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(bounce_rows, 1);
        let legacy_device: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.devices WHERE user_id='legacy-user' AND provider='fcm'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(legacy_device, 1);

        assert_channel_constraints(&db.pool).await?;
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    result?;
    teardown?;
    Ok(())
}
