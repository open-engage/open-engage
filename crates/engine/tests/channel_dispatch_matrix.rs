//! Cross-cutting W9 dispatch matrix: retryable/rate-limited fallback and
//! duplicate replay, accepted-first short-circuit, callback transitions and
//! failure reasons, provider-switch suppression/opt-in, and push device
//! routing (preferred connection, partial success, zero/no-compatible devices).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use open_engage_connectors::channels::{
    CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation, NonDestructiveTest,
    NormalizedEvent, ProviderCapabilities, ProviderContext, ProviderError, ProviderLogo,
    ProviderManifest, ProviderRegistry, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use open_engage_contracts::Config;
use open_engage_domain::ChannelKind;
use open_engage_engine::channels::callbacks::{apply_callback, CallbackOutcome};
use open_engage_engine::delivery::tick_with_registry;
use open_engage_engine::security::email_digest;
use open_engage_storage::channels::{
    add_channel_route, create_channel_connection, list_send_attempts, NewChannelConnection,
};
use open_engage_storage::delivery as store;
use open_engage_storage::workflows as wstore;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn config() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7; 32],
        pii_hash_key: vec![9; 32],
        kdl_dsn: None,
        export_dir: std::env::temp_dir().to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

fn manifest(key: &str, channel: ChannelKind) -> ProviderManifest {
    ProviderManifest {
        provider_key: key.into(),
        channel,
        name: key.into(),
        provider_label: "Fake".into(),
        description: "fake test provider".into(),
        source: ProviderSource::Builtin,
        logo: ProviderLogo {
            key: key.into(),
            src: "/provider-logos/fake.svg".into(),
            alt: "Fake".into(),
            background: None,
            dark: None,
        },
        accent: "#000000".into(),
        short: "Fk".into(),
        auth_types: vec!["api_key".into()],
        oauth: None,
        setup_fields: Vec::new(),
        config_schema: Vec::new(),
        capabilities: ProviderCapabilities {
            direct_send: true,
            event_webhook: true,
            inbound_callbacks: true,
            token_refresh: false,
            non_destructive_test: NonDestructiveTest::ConfigOnly,
            device_providers: if channel == ChannelKind::Push {
                vec!["fcm".into()]
            } else {
                Vec::new()
            },
            ..Default::default()
        },
        docs_url: None,
        legacy: false,
        deprecated: false,
        status: None,
    }
}

type SendFn = Box<dyn Fn(&ChannelMessage) -> Result<SendOutcome, ProviderError> + Send + Sync>;
type ParseFn =
    Box<dyn Fn(&RawCallback) -> Result<Vec<NormalizedEvent>, ProviderError> + Send + Sync>;

struct FakeAdapter {
    manifest: ProviderManifest,
    send: SendFn,
    parse: Option<ParseFn>,
}

impl FakeAdapter {
    fn new(
        key: &str,
        channel: ChannelKind,
        send: impl Fn(&ChannelMessage) -> Result<SendOutcome, ProviderError> + Send + Sync + 'static,
    ) -> Self {
        FakeAdapter {
            manifest: manifest(key, channel),
            send: Box::new(send),
            parse: None,
        }
    }

    fn device_providers(mut self, providers: &[&str]) -> Self {
        self.manifest.capabilities.device_providers =
            providers.iter().map(|p| (*p).to_string()).collect();
        self
    }

    /// Parse callback bodies as JSON-encoded `NormalizedEvent`s; verification
    /// is the default verified test auth.
    fn json_callbacks(mut self) -> Self {
        self.parse = Some(Box::new(|req| {
            serde_json::from_slice::<NormalizedEvent>(&req.body)
                .map(|ev| vec![ev])
                .map_err(|e| ProviderError::permanent("invalid_callback_payload", e.to_string()))
        }));
        self
    }
}

impl ChannelProviderAdapter for FakeAdapter {
    fn manifest(&self) -> ProviderManifest {
        self.manifest.clone()
    }

    fn validate_config(&self, _public: &Value, _credentials: &Value) -> Result<(), ProviderError> {
        Ok(())
    }

    fn test_connection<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<TestOutcome, ProviderError>> + Send + 'a>> {
        Box::pin(async { Ok(TestOutcome::ok(NonDestructiveTest::ConfigOnly, "ok", 1)) })
    }

    fn send<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        msg: &'a ChannelMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, ProviderError>> + Send + 'a>> {
        let result = (self.send)(msg);
        Box::pin(async move { result })
    }

    fn refresh_credentials<'a>(
        &'a self,
        _ctx: &'a mut ProviderContext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<CredentialRotation>, ProviderError>> + Send + 'a>>
    {
        Box::pin(async { Ok(None) })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        _req: &'a RawCallback,
    ) -> Pin<Box<dyn Future<Output = Result<CallbackAuth, ProviderError>> + Send + 'a>> {
        Box::pin(async { Ok(CallbackAuth::verified("test")) })
    }

    fn parse_callback(
        &self,
        _ctx: &ProviderContext<'_>,
        req: &RawCallback,
    ) -> Result<Vec<NormalizedEvent>, ProviderError> {
        match &self.parse {
            Some(f) => f(req),
            None => Ok(Vec::new()),
        }
    }
}

async fn no_quiet_hours(pool: &PgPool) -> TestResult {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
         '{\"start\":\"00:00\",\"end\":\"00:00\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_user(
    pool: &PgPool,
    email: &str,
    phone: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let user = format!("usr_{}", Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(&user)
    .bind(json!({"email": email, "phone": phone}))
    .execute(pool)
    .await?;
    Ok(user)
}

async fn seed_template(pool: &PgPool, channel: &str) -> Result<Uuid, Box<dyn std::error::Error>> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, $2, CASE WHEN $2 = 'email' THEN 'Hello' ELSE NULL END, \
                 'Body {{ profile.user_id }}') RETURNING template_id",
    )
    .bind(format!("tpl_{channel}_{}", Uuid::now_v7()))
    .bind(channel)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

fn new_ledger(channel: &str, user: &str, provider: &str, template_id: Uuid) -> store::NewLedger {
    let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
    store::NewLedger {
        message_id: message_id.clone(),
        user_id: user.to_string(),
        channel: channel.to_string(),
        origin: "api".into(),
        idempotency_key: format!("idem-{message_id}"),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: None,
        provider: provider.to_string(),
        metadata: json!({"purpose": "transactional"}),
    }
}

async fn seed_dispatch_ledger(
    pool: &PgPool,
    channel: &str,
    user: &str,
    provider: &str,
    connection_id: Option<Uuid>,
    allow_fallback: bool,
) -> Result<(String, Uuid), Box<dyn std::error::Error>> {
    let template_id = seed_template(pool, channel).await?;
    let cols = new_ledger(channel, user, provider, template_id);
    let message_id = cols.message_id.clone();
    let mut tx = pool.begin().await?;
    store::insert_ledger_with_routing(&mut tx, &cols, connection_id, allow_fallback).await?;
    let job_id = store::insert_job(
        &mut tx,
        "delivery.send",
        &json!({"message_id": message_id}),
        Some(&message_id),
        1,
        None,
    )
    .await?
    .ok_or("job insert returned none")?;
    tx.commit().await?;
    Ok((message_id, job_id))
}

#[allow(clippy::too_many_arguments)]
async fn seed_callback_ledger(
    pool: &PgPool,
    channel: &str,
    user: &str,
    provider: &str,
    connection_id: Uuid,
    provider_message_id: &str,
    status: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let template_id = seed_template(pool, channel).await?;
    let cols = new_ledger(channel, user, provider, template_id);
    let message_id = cols.message_id.clone();
    let mut tx = pool.begin().await?;
    store::insert_ledger_with_routing(&mut tx, &cols, None, true).await?;
    tx.commit().await?;
    sqlx::query(
        "UPDATE delivery.send_ledger SET status=$2, provider=$3, connection_id=$4, \
           provider_message_id=$5, updated_at=clock_timestamp() WHERE message_id=$1",
    )
    .bind(&message_id)
    .bind(status)
    .bind(provider)
    .bind(connection_id)
    .bind(provider_message_id)
    .execute(pool)
    .await?;
    Ok(message_id)
}

async fn create_db_connection(
    pool: &PgPool,
    cfg: &Config,
    channel: ChannelKind,
    provider_key: &str,
) -> Result<Uuid, Box<dyn std::error::Error>> {
    let conn = create_channel_connection(
        pool,
        &cfg.master_key,
        &NewChannelConnection {
            channel,
            provider_key: provider_key.into(),
            name: format!("conn {provider_key}"),
            status: Some("connected".into()),
            auth_type: "api_key".into(),
            credentials: json!({"api_key": "super-secret-value"}),
            public_config: json!({}),
            created_by: None,
        },
    )
    .await?;
    Ok(conn.connection_id)
}

fn event_json(
    event_id: &str,
    event_type: &str,
    provider_message_id: Option<&str>,
    recipient: Option<&str>,
    raw_type: Option<&str>,
    metadata: Value,
) -> Value {
    json!({
        "provider_event_id": event_id,
        "event_type": event_type,
        "provider_message_id": provider_message_id,
        "recipient": recipient,
        "recipients": recipient.into_iter().collect::<Vec<_>>(),
        "body": null,
        "occurred_at": null,
        "error_code": null,
        "raw_type": raw_type,
        "metadata": metadata
    })
}

fn raw_event(body: &Value) -> RawCallback {
    RawCallback {
        headers: BTreeMap::new(),
        query: BTreeMap::new(),
        body: serde_json::to_vec(body).unwrap_or_default(),
        method: "POST".into(),
        path: "/webhooks".into(),
        url: "http://localhost/webhooks".into(),
    }
}

async fn ledger_state(
    pool: &PgPool,
    message_id: &str,
) -> Result<(String, Option<String>, Option<String>, Option<Uuid>, Value), Box<dyn std::error::Error>>
{
    Ok(sqlx::query_as(
        "SELECT status, status_reason, provider, connection_id, metadata \
         FROM delivery.send_ledger WHERE message_id=$1",
    )
    .bind(message_id)
    .fetch_one(pool)
    .await?)
}

async fn job_state(
    pool: &PgPool,
    job_id: Uuid,
) -> Result<(String, Value), Box<dyn std::error::Error>> {
    Ok(sqlx::query_as(
        "SELECT status, COALESCE(result,'{}'::jsonb) FROM delivery.jobs WHERE job_id=$1",
    )
    .bind(job_id)
    .fetch_one(pool)
    .await?)
}

async fn suppression_count(
    pool: &PgPool,
    channel: &str,
    hash: &[u8],
    reason: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM delivery.suppressions \
         WHERE channel=$1 AND recipient_hash=$2 AND reason=$3",
    )
    .bind(channel)
    .bind(hash)
    .bind(reason)
    .fetch_one(pool)
    .await?)
}

#[tokio::test]
async fn retryable_rate_limited_fallback_and_replay_duplicate_skips() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let third_calls = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(FakeAdapter::new("fake_first", ChannelKind::Email, {
            let calls = first_calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(ProviderError::rate_limited("429 slow down", Some(2)))
            }
        }));
        let second = Arc::new(FakeAdapter::new("fake_second", ChannelKind::Email, {
            let calls = second_calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(ProviderError::retryable("503 provider down", None))
            }
        }));
        let third = Arc::new(FakeAdapter::new("fake_third", ChannelKind::Email, {
            let calls = third_calls.clone();
            move |msg| {
                calls.fetch_add(1, Ordering::SeqCst);
                let mut outcome = SendOutcome::accepted(format!("third-{}", msg.message_id));
                outcome.metadata = json!({"vendor": "third"});
                Ok(outcome)
            }
        }));
        let mut registry = ProviderRegistry::new();
        registry.register(first)?;
        registry.register(second)?;
        registry.register(third)?;

        let c1 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_first").await?;
        let c2 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_second").await?;
        let c3 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_third").await?;
        add_channel_route(&db.pool, ChannelKind::Email, c1, 1, true).await?;
        add_channel_route(&db.pool, ChannelKind::Email, c2, 2, false).await?;
        add_channel_route(&db.pool, ChannelKind::Email, c3, 3, false).await?;

        let user = seed_user(&db.pool, "fallback@example.com", "+15550001111").await?;
        let (message_id, job_id) =
            seed_dispatch_ledger(&db.pool, "email", &user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;

        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
        assert_eq!(third_calls.load(Ordering::SeqCst), 1);
        let (status, reason, provider, connection_id, metadata) =
            ledger_state(&db.pool, &message_id).await?;
        assert_eq!(status, "accepted");
        assert_eq!(reason, None);
        assert_eq!(provider.as_deref(), Some("fake_third"));
        assert_eq!(connection_id, Some(c3));
        assert_eq!(metadata["vendor"], "third");
        assert_eq!(metadata["ambiguous"], false);

        let attempts = list_send_attempts(&db.pool, &message_id).await?;
        assert_eq!(attempts.len(), 3);
        assert_eq!(attempts[0].provider_key, "fake_first");
        assert_eq!(attempts[0].status, "failed");
        assert_eq!(
            attempts[0].error_code.as_deref(),
            Some("provider_rate_limited")
        );
        assert_eq!(attempts[0].retryable, Some(true));
        assert_eq!(attempts[1].provider_key, "fake_second");
        assert_eq!(attempts[1].status, "failed");
        assert_eq!(
            attempts[1].error_code.as_deref(),
            Some("provider_unavailable")
        );
        assert_eq!(attempts[1].retryable, Some(true));
        assert_eq!(attempts[2].provider_key, "fake_third");
        assert_eq!(attempts[2].status, "accepted");

        for (id, expected) in [(c1, "degraded"), (c2, "degraded"), (c3, "healthy")] {
            let health: String = sqlx::query_scalar(
                "SELECT health_status FROM delivery.channel_connections WHERE connection_id=$1",
            )
            .bind(id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(health, expected);
        }
        let (job_status, job_result) = job_state(&db.pool, job_id).await?;
        assert_eq!(job_status, "completed");
        assert_eq!(job_result["accepted"], true);

        // A replayed job for an already-terminal ledger completes without
        // touching a provider or adding attempts.
        let replay_job: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.jobs (kind, payload, dedupe_key, max_attempts) \
             VALUES ('delivery.send', $1, $2, 1) RETURNING job_id",
        )
        .bind(json!({"message_id": message_id}))
        .bind(format!("replay-{message_id}"))
        .fetch_one(&db.pool)
        .await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
        assert_eq!(third_calls.load(Ordering::SeqCst), 1);
        let (replay_status, replay_result) = job_state(&db.pool, replay_job).await?;
        assert_eq!(replay_status, "completed");
        assert_eq!(replay_result["skipped"], true);
        assert_eq!(list_send_attempts(&db.pool, &message_id).await?.len(), 3);
        let (status_after, _, provider_after, _, _) = ledger_state(&db.pool, &message_id).await?;
        assert_eq!(status_after, "accepted");
        assert_eq!(provider_after.as_deref(), Some("fake_third"));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn accepted_first_short_circuits_fallback_candidates() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(FakeAdapter::new("fake_first", ChannelKind::Email, {
            let calls = first_calls.clone();
            move |msg| {
                calls.fetch_add(1, Ordering::SeqCst);
                let mut outcome = SendOutcome::accepted(format!("first-{}", msg.message_id));
                outcome.metadata = json!({"vendor": "first"});
                Ok(outcome)
            }
        }));
        let second = Arc::new(FakeAdapter::new("fake_second", ChannelKind::Email, {
            let calls = second_calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(SendOutcome::accepted("should-not-run"))
            }
        }));
        let mut registry = ProviderRegistry::new();
        registry.register(first)?;
        registry.register(second)?;
        let c1 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_first").await?;
        let c2 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_second").await?;
        add_channel_route(&db.pool, ChannelKind::Email, c1, 1, true).await?;
        add_channel_route(&db.pool, ChannelKind::Email, c2, 2, false).await?;

        let user = seed_user(&db.pool, "first@example.com", "+15550001111").await?;
        let (message_id, job_id) =
            seed_dispatch_ledger(&db.pool, "email", &user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;

        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 0);
        let attempts = list_send_attempts(&db.pool, &message_id).await?;
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].connection_id, Some(c1));
        assert_eq!(attempts[0].status, "accepted");
        let (status, _, provider, connection_id, metadata) =
            ledger_state(&db.pool, &message_id).await?;
        assert_eq!(status, "accepted");
        assert_eq!(provider.as_deref(), Some("fake_first"));
        assert_eq!(connection_id, Some(c1));
        assert_eq!(metadata["vendor"], "first");
        let (job_status, job_result) = job_state(&db.pool, job_id).await?;
        assert_eq!(job_status, "completed");
        assert_eq!(job_result["accepted"], true);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn callback_transitions_bounce_complaint_and_failed_reasons() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let adapter = Arc::new(
            FakeAdapter::new("fake_email_cb", ChannelKind::Email, |_| {
                Ok(SendOutcome::accepted("unused"))
            })
            .json_callbacks(),
        );
        let mut registry = ProviderRegistry::new();
        registry.register(adapter)?;
        let conn =
            create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_email_cb").await?;

        // Lifecycle transitions: queued -sent-> accepted -delivered-> delivered
        // -> opened -> clicked.
        let chain_user = seed_user(&db.pool, "chain@example.com", "+15550001111").await?;
        let chain = seed_callback_ledger(
            &db.pool,
            "email",
            &chain_user,
            "fake_email_cb",
            conn,
            "pm-chain",
            "queued",
        )
        .await?;
        for (event_id, event_type, expected_status) in [
            ("evt-chain-sent", "sent", "accepted"),
            ("evt-chain-delivered", "delivered", "delivered"),
            ("evt-chain-opened", "opened", "opened"),
            ("evt-chain-clicked", "clicked", "clicked"),
        ] {
            let outcome = apply_callback(
                &db.pool,
                &cfg,
                &registry,
                conn,
                &raw_event(&event_json(
                    event_id,
                    event_type,
                    Some("pm-chain"),
                    Some("chain@example.com"),
                    Some(event_type),
                    json!({}),
                )),
            )
            .await?;
            assert_eq!(outcome, CallbackOutcome::Applied { events: 1 });
            let (status, _, _, _, _) = ledger_state(&db.pool, &chain).await?;
            assert_eq!(status, expected_status, "after {event_type}");
        }

        // Permanent bounce -> bounced + suppression.
        let bounce_user = seed_user(&db.pool, "bounce@example.com", "+15550001111").await?;
        let bounce = seed_callback_ledger(
            &db.pool,
            "email",
            &bounce_user,
            "fake_email_cb",
            conn,
            "pm-bounce",
            "delivered",
        )
        .await?;
        apply_callback(
            &db.pool,
            &cfg,
            &registry,
            conn,
            &raw_event(&event_json(
                "evt-bounce-perm",
                "bounced",
                Some("pm-bounce"),
                Some("bounce@example.com"),
                Some("bounce"),
                json!({"bounce_type": "Permanent", "bounce_sub_type": "General"}),
            )),
        )
        .await?;
        let (bounce_status, bounce_reason, _, _, _) = ledger_state(&db.pool, &bounce).await?;
        assert_eq!(bounce_status, "bounced");
        assert_eq!(bounce_reason.as_deref(), Some("bounce"));
        let bounce_hash = email_digest(&cfg, "bounce@example.com");
        assert_eq!(
            suppression_count(&db.pool, "email", &bounce_hash, "bounce").await?,
            1
        );

        // Soft/transient bounce -> failed soft_bounce, no suppression.
        let soft_user = seed_user(&db.pool, "soft@example.com", "+15550001111").await?;
        let soft = seed_callback_ledger(
            &db.pool,
            "email",
            &soft_user,
            "fake_email_cb",
            conn,
            "pm-soft",
            "accepted",
        )
        .await?;
        apply_callback(
            &db.pool,
            &cfg,
            &registry,
            conn,
            &raw_event(&event_json(
                "evt-bounce-soft",
                "bounced",
                Some("pm-soft"),
                Some("soft@example.com"),
                Some("bounce"),
                json!({"bounce_type": "Transient"}),
            )),
        )
        .await?;
        let (soft_status, soft_reason, _, _, _) = ledger_state(&db.pool, &soft).await?;
        assert_eq!(soft_status, "failed");
        assert_eq!(soft_reason.as_deref(), Some("soft_bounce"));
        let soft_hash = email_digest(&cfg, "soft@example.com");
        assert_eq!(
            suppression_count(&db.pool, "email", &soft_hash, "bounce").await?,
            0
        );

        // Complaint -> bounced complaint + suppression.
        let complaint_user = seed_user(&db.pool, "complaint@example.com", "+15550001111").await?;
        let complaint = seed_callback_ledger(
            &db.pool,
            "email",
            &complaint_user,
            "fake_email_cb",
            conn,
            "pm-complaint",
            "accepted",
        )
        .await?;
        apply_callback(
            &db.pool,
            &cfg,
            &registry,
            conn,
            &raw_event(&event_json(
                "evt-complaint",
                "complained",
                Some("pm-complaint"),
                Some("complaint@example.com"),
                Some("complaint"),
                json!({}),
            )),
        )
        .await?;
        let (complaint_status, complaint_reason, _, _, _) =
            ledger_state(&db.pool, &complaint).await?;
        assert_eq!(complaint_status, "bounced");
        assert_eq!(complaint_reason.as_deref(), Some("complaint"));
        let complaint_hash = email_digest(&cfg, "complaint@example.com");
        assert_eq!(
            suppression_count(&db.pool, "email", &complaint_hash, "complaint").await?,
            1
        );

        // Failed raw_type mapping and undelivered -> provider_undelivered.
        for (event_id, pm, raw_type, expected_reason) in [
            (
                "evt-fail-reject",
                "pm-reject",
                "reject",
                "provider_rejected",
            ),
            (
                "evt-fail-render",
                "pm-render",
                "rendering failure",
                "template_render_error",
            ),
            ("evt-fail-other", "pm-fail", "other", "provider_failed"),
            (
                "evt-undelivered",
                "pm-undeliv",
                "undelivered",
                "provider_undelivered",
            ),
        ] {
            let recipient = format!("{event_id}@example.com");
            let user = seed_user(&db.pool, &recipient, "+15550001111").await?;
            let message_id = seed_callback_ledger(
                &db.pool,
                "email",
                &user,
                "fake_email_cb",
                conn,
                pm,
                "accepted",
            )
            .await?;
            let event_type = if event_id == "evt-undelivered" {
                "undelivered"
            } else {
                "failed"
            };
            apply_callback(
                &db.pool,
                &cfg,
                &registry,
                conn,
                &raw_event(&event_json(
                    event_id,
                    event_type,
                    Some(pm),
                    Some(&recipient),
                    Some(raw_type),
                    json!({}),
                )),
            )
            .await?;
            let (status, reason, _, _, _) = ledger_state(&db.pool, &message_id).await?;
            assert_eq!(status, "failed", "for {event_id}");
            assert_eq!(reason.as_deref(), Some(expected_reason), "for {event_id}");
        }
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn opt_out_suppresses_across_provider_switch_sms_unaffected_and_opt_in_restores() -> TestResult
{
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let email_a_calls = Arc::new(AtomicUsize::new(0));
        let email_b_calls = Arc::new(AtomicUsize::new(0));
        let sms_calls = Arc::new(AtomicUsize::new(0));
        let adapter_a = Arc::new(
            FakeAdapter::new("fake_email_a", ChannelKind::Email, {
                let calls = email_a_calls.clone();
                move |msg| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(SendOutcome::accepted(format!("a-{}", msg.message_id)))
                }
            })
            .json_callbacks(),
        );
        let adapter_b = Arc::new(FakeAdapter::new("fake_email_b", ChannelKind::Email, {
            let calls = email_b_calls.clone();
            move |msg| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(SendOutcome::accepted(format!("b-{}", msg.message_id)))
            }
        }));
        let sms_adapter = Arc::new(FakeAdapter::new("fake_sms", ChannelKind::Sms, {
            let calls = sms_calls.clone();
            move |msg| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(SendOutcome::accepted(format!("sms-{}", msg.message_id)))
            }
        }));
        let mut registry = ProviderRegistry::new();
        registry.register(adapter_a)?;
        registry.register(adapter_b)?;
        registry.register(sms_adapter)?;

        let email_a =
            create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_email_a").await?;
        let email_b =
            create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_email_b").await?;
        add_channel_route(&db.pool, ChannelKind::Email, email_a, 1, true).await?;
        add_channel_route(&db.pool, ChannelKind::Email, email_b, 2, false).await?;
        let sms_conn = create_db_connection(&db.pool, &cfg, ChannelKind::Sms, "fake_sms").await?;
        add_channel_route(&db.pool, ChannelKind::Sms, sms_conn, 1, true).await?;

        let user = seed_user(&db.pool, "optout@example.com", "+15550001111").await?;

        // Provider A callback opts the email address out.
        let out = apply_callback(
            &db.pool,
            &cfg,
            &registry,
            email_a,
            &raw_event(&event_json(
                "evt-optout",
                "opt_out",
                None,
                Some("optout@example.com"),
                Some("opt_out"),
                json!({}),
            )),
        )
        .await?;
        assert_eq!(out, CallbackOutcome::Applied { events: 1 });
        let email_hash = email_digest(&cfg, "optout@example.com");
        assert_eq!(
            suppression_count(&db.pool, "email", &email_hash, "provider_opt_out").await?,
            1
        );

        // Route fallback would pick A then B, but suppression blocks before
        // either provider is called.
        let (suppressed_msg, suppressed_job) =
            seed_dispatch_ledger(&db.pool, "email", &user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(email_a_calls.load(Ordering::SeqCst), 0);
        assert_eq!(email_b_calls.load(Ordering::SeqCst), 0);
        let (status, reason, _, _, _) = ledger_state(&db.pool, &suppressed_msg).await?;
        assert_eq!(status, "suppressed");
        assert_eq!(reason.as_deref(), Some("suppressed"));
        let (job_status, job_result) = job_state(&db.pool, suppressed_job).await?;
        assert_eq!(job_status, "completed");
        assert_eq!(job_result["suppressed"], true);

        // Email suppression does not affect SMS delivery for the same user.
        let (sms_msg, _) =
            seed_dispatch_ledger(&db.pool, "sms", &user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(sms_calls.load(Ordering::SeqCst), 1);
        let (sms_status, _, sms_provider, sms_connection, _) =
            ledger_state(&db.pool, &sms_msg).await?;
        assert_eq!(sms_status, "accepted");
        assert_eq!(sms_provider.as_deref(), Some("fake_sms"));
        assert_eq!(sms_connection, Some(sms_conn));

        // Opt-in callback removes the provider opt-out and audits deletion.
        let out = apply_callback(
            &db.pool,
            &cfg,
            &registry,
            email_a,
            &raw_event(&event_json(
                "evt-optin",
                "opt_in",
                None,
                Some("optout@example.com"),
                Some("opt_in"),
                json!({}),
            )),
        )
        .await?;
        assert_eq!(out, CallbackOutcome::Applied { events: 1 });
        assert_eq!(
            suppression_count(&db.pool, "email", &email_hash, "provider_opt_out").await?,
            0
        );
        let audit: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM app.audit_log WHERE event_type='suppression.deleted'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(audit, 1);

        let (restored_msg, _) =
            seed_dispatch_ledger(&db.pool, "email", &user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let (restored_status, _, restored_provider, restored_conn, _) =
            ledger_state(&db.pool, &restored_msg).await?;
        assert_eq!(restored_status, "accepted");
        assert_eq!(restored_provider.as_deref(), Some("fake_email_a"));
        assert_eq!(restored_conn, Some(email_a));
        assert_eq!(email_a_calls.load(Ordering::SeqCst), 1);
        assert_eq!(email_b_calls.load(Ordering::SeqCst), 0);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

async fn register_device(
    pool: &PgPool,
    cfg: &Config,
    user: &str,
    token: &str,
    token_hash: &[u8],
    provider: Option<&str>,
    connection_id: Option<Uuid>,
) -> Result<Uuid, Box<dyn std::error::Error>> {
    let (ct, nonce) =
        open_engage_engine::delivery::encrypt_secret(&cfg.master_key, token).ok_or("encrypt")?;
    Ok(wstore::register_device_with_connection(
        pool,
        user,
        token_hash,
        "pfx",
        "android",
        provider,
        connection_id,
        Some("en"),
        Some(&ct),
        Some(&nonce),
    )
    .await?)
}

#[tokio::test]
async fn push_device_routing_prefers_connection_and_accepts_partial_success() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = Arc::new(
            FakeAdapter::new("fake_push", ChannelKind::Push, {
                let calls = calls.clone();
                move |msg| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if msg.to == "bad-token" {
                        Err(ProviderError::permanent(
                            "provider_rejected",
                            "device token rejected",
                        ))
                    } else {
                        let mut outcome = SendOutcome::accepted(format!("push-{}", msg.message_id));
                        outcome.metadata = json!({"push_outcome": "accepted"});
                        Ok(outcome)
                    }
                }
            })
            .device_providers(&["fcm"]),
        );
        let mut registry = ProviderRegistry::new();
        registry.register(adapter)?;

        let c_default =
            create_db_connection(&db.pool, &cfg, ChannelKind::Push, "fake_push").await?;
        let c_preferred =
            create_db_connection(&db.pool, &cfg, ChannelKind::Push, "fake_push").await?;
        add_channel_route(&db.pool, ChannelKind::Push, c_default, 1, true).await?;
        add_channel_route(&db.pool, ChannelKind::Push, c_preferred, 2, false).await?;

        // Preferred device connection wins over route priority.
        let pref_user = seed_user(&db.pool, "push-pref@example.com", "+15550001111").await?;
        register_device(
            &db.pool,
            &cfg,
            &pref_user,
            "good-token",
            &[2u8; 32],
            Some("fcm"),
            Some(c_preferred),
        )
        .await?;
        let (pref_msg, _) =
            seed_dispatch_ledger(&db.pool, "push", &pref_user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let pref_attempts = list_send_attempts(&db.pool, &pref_msg).await?;
        assert_eq!(pref_attempts.len(), 1);
        assert_eq!(pref_attempts[0].connection_id, Some(c_preferred));
        assert_eq!(pref_attempts[0].status, "accepted");
        let (pref_status, _, pref_provider, pref_conn, pref_meta) =
            ledger_state(&db.pool, &pref_msg).await?;
        assert_eq!(pref_status, "accepted");
        assert_eq!(pref_provider.as_deref(), Some("fake_push"));
        assert_eq!(pref_conn, Some(c_preferred));
        assert_eq!(pref_meta["push"], true);
        assert_eq!(pref_meta["partial"], false);
        assert_eq!(pref_meta["push_outcome"], "accepted");

        // A pinned ledger connection wins over the device preference.
        let pinned_user = seed_user(&db.pool, "push-pinned@example.com", "+15550001111").await?;
        register_device(
            &db.pool,
            &cfg,
            &pinned_user,
            "good-token",
            &[3u8; 32],
            Some("fcm"),
            Some(c_preferred),
        )
        .await?;
        let (pinned_msg, _) = seed_dispatch_ledger(
            &db.pool,
            "push",
            &pinned_user,
            "route",
            Some(c_default),
            false,
        )
        .await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let pinned_attempts = list_send_attempts(&db.pool, &pinned_msg).await?;
        assert_eq!(pinned_attempts.len(), 1);
        assert_eq!(pinned_attempts[0].connection_id, Some(c_default));
        let (pinned_status, _, _, pinned_conn, _) = ledger_state(&db.pool, &pinned_msg).await?;
        assert_eq!(pinned_status, "accepted");
        assert_eq!(pinned_conn, Some(c_default));

        // Two active devices, only one accepted: ledger accepted with partial
        // true and accepted outcome metadata retained.
        let partial_user = seed_user(&db.pool, "push-partial@example.com", "+15550001111").await?;
        register_device(
            &db.pool,
            &cfg,
            &partial_user,
            "bad-token",
            &[4u8; 32],
            Some("fcm"),
            None,
        )
        .await?;
        register_device(
            &db.pool,
            &cfg,
            &partial_user,
            "good-token",
            &[5u8; 32],
            Some("fcm"),
            None,
        )
        .await?;
        let (partial_msg, _) =
            seed_dispatch_ledger(&db.pool, "push", &partial_user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let partial_attempts = list_send_attempts(&db.pool, &partial_msg).await?;
        assert_eq!(partial_attempts.len(), 2);
        assert_eq!(
            partial_attempts
                .iter()
                .filter(|a| a.status == "accepted")
                .count(),
            1
        );
        assert_eq!(
            partial_attempts
                .iter()
                .filter(|a| a.status == "failed")
                .count(),
            1
        );
        let (partial_status, _, _, _, partial_meta) = ledger_state(&db.pool, &partial_msg).await?;
        assert_eq!(partial_status, "accepted");
        assert_eq!(partial_meta["push"], true);
        assert_eq!(partial_meta["partial"], true);
        assert_eq!(partial_meta["push_outcome"], "accepted");
        assert!(calls.load(Ordering::SeqCst) >= 3);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn push_zero_devices_and_no_compatible_candidates_fail_cleanly() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = Arc::new(
            FakeAdapter::new("fake_push_fcm", ChannelKind::Push, {
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(SendOutcome::accepted("unexpected"))
                }
            })
            .device_providers(&["fcm"]),
        );
        let mut registry = ProviderRegistry::new();
        registry.register(adapter)?;
        let conn = create_db_connection(&db.pool, &cfg, ChannelKind::Push, "fake_push_fcm").await?;
        add_channel_route(&db.pool, ChannelKind::Push, conn, 1, true).await?;

        // Zero active devices.
        let none_user = seed_user(&db.pool, "push-none@example.com", "+15550001111").await?;
        let (none_msg, none_job) =
            seed_dispatch_ledger(&db.pool, "push", &none_user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let (none_status, none_reason, _, _, _) = ledger_state(&db.pool, &none_msg).await?;
        assert_eq!(none_status, "failed");
        assert_eq!(none_reason.as_deref(), Some("no_device_token"));
        assert_eq!(list_send_attempts(&db.pool, &none_msg).await?.len(), 0);
        let (none_job_status, none_job_result) = job_state(&db.pool, none_job).await?;
        assert_eq!(none_job_status, "completed");
        assert_eq!(none_job_result["failed"], "no_device_token");

        // Active device provider has no compatible connection.
        let apns_user = seed_user(&db.pool, "push-apns@example.com", "+15550001111").await?;
        register_device(
            &db.pool,
            &cfg,
            &apns_user,
            "apns-token",
            &[6u8; 32],
            Some("apns"),
            None,
        )
        .await?;
        let (apns_msg, apns_job) =
            seed_dispatch_ledger(&db.pool, "push", &apns_user, "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let (apns_status, apns_reason, _, _, _) = ledger_state(&db.pool, &apns_msg).await?;
        assert_eq!(apns_status, "failed");
        assert_eq!(apns_reason.as_deref(), Some("no_healthy_provider"));
        assert_eq!(list_send_attempts(&db.pool, &apns_msg).await?.len(), 0);
        let (apns_job_status, apns_job_result) = job_state(&db.pool, apns_job).await?;
        assert_eq!(apns_job_status, "completed");
        assert_eq!(apns_job_result["failed"], "no_healthy_provider");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let device_status: String =
            sqlx::query_scalar("SELECT status FROM identity.devices WHERE user_id=$1")
                .bind(&apns_user)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(device_status, "active");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}
