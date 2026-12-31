use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use chrono::{Duration, Utc};
use open_engage_connectors::channels::{
    CallbackAuth, ChannelMessage, ChannelProviderAdapter, CredentialRotation, NonDestructiveTest,
    NormalizedEvent, ProviderCapabilities, ProviderContext, ProviderError, ProviderLogo,
    ProviderManifest, ProviderRegistry, ProviderSource, RawCallback, SendOutcome, TestOutcome,
};
use open_engage_contracts::Config;
use open_engage_domain::ChannelKind;
use open_engage_engine::channels::callbacks::{apply_callback, CallbackError, CallbackOutcome};
use open_engage_engine::channels::{build_registry, refresh};
use open_engage_engine::delivery::{apply_twilio_event, tick_with_registry, TwilioEventInput};
use open_engage_engine::journeys::{tick as journey_tick, try_create_run, validate_journey};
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
type RefreshFn =
    Box<dyn Fn(&Value) -> Result<Option<CredentialRotation>, ProviderError> + Send + Sync>;
type VerifyFn = Box<dyn Fn(&RawCallback) -> Result<CallbackAuth, ProviderError> + Send + Sync>;
type ParseFn =
    Box<dyn Fn(&RawCallback) -> Result<Vec<NormalizedEvent>, ProviderError> + Send + Sync>;

struct FakeAdapter {
    manifest: ProviderManifest,
    send: SendFn,
    refresh: Option<RefreshFn>,
    verify: Option<VerifyFn>,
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
            refresh: None,
            verify: None,
            parse: None,
        }
    }

    fn token_refresh(
        mut self,
        f: impl Fn(&Value) -> Result<Option<CredentialRotation>, ProviderError> + Send + Sync + 'static,
    ) -> Self {
        self.manifest.capabilities.token_refresh = true;
        self.refresh = Some(Box::new(f));
        self
    }

    fn callbacks(
        mut self,
        verify: impl Fn(&RawCallback) -> Result<CallbackAuth, ProviderError> + Send + Sync + 'static,
        parse: impl Fn(&RawCallback) -> Result<Vec<NormalizedEvent>, ProviderError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.verify = Some(Box::new(verify));
        self.parse = Some(Box::new(parse));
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
        ctx: &'a mut ProviderContext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<CredentialRotation>, ProviderError>> + Send + 'a>>
    {
        let result = match &self.refresh {
            Some(f) => f(ctx.credentials),
            None => Ok(None),
        };
        Box::pin(async move { result })
    }

    fn verify_callback<'a>(
        &'a self,
        _ctx: &'a ProviderContext<'a>,
        req: &'a RawCallback,
    ) -> Pin<Box<dyn Future<Output = Result<CallbackAuth, ProviderError>> + Send + 'a>> {
        let result = match &self.verify {
            Some(f) => f(req),
            None => Ok(CallbackAuth::verified("test")),
        };
        Box::pin(async move { result })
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

async fn seed_profile_one_off(pool: &PgPool, user: &str, channel: &str) -> TestResult {
    let attrs = json!({"email": format!("{user}@example.com"), "phone": "+15550001111"});
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(attrs)
    .execute(pool)
    .await?;
    if channel == "email" || channel == "sms" {
        let purpose = "transactional";
        let _ = purpose;
    }
    Ok(())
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

async fn seed_send_ledger(
    pool: &PgPool,
    channel: &str,
    provider: &str,
    connection_id: Option<Uuid>,
    allow_fallback: bool,
) -> Result<(String, Uuid), Box<dyn std::error::Error>> {
    let user = format!("usr_{}", Uuid::now_v7().simple());
    seed_profile_one_off(pool, &user, channel).await?;
    let template_id = seed_template(pool, channel).await?;
    let cols = open_engage_storage::delivery::NewLedger {
        message_id: format!("{:064x}", Uuid::now_v7().as_u128()),
        user_id: user,
        channel: channel.to_string(),
        origin: "api".into(),
        idempotency_key: format!("idem-{}", Uuid::now_v7()),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: None,
        provider: provider.to_string(),
        metadata: json!({"purpose": "transactional"}),
    };
    let message_id = cols.message_id.clone();
    let mut tx = pool.begin().await?;
    store::insert_ledger_with_routing(&mut tx, &cols, connection_id, allow_fallback).await?;
    store::insert_job(
        &mut tx,
        "delivery.send",
        &json!({"message_id": message_id}),
        Some(&message_id),
        1,
        None,
    )
    .await?;
    tx.commit().await?;
    let job_id: Uuid =
        sqlx::query_scalar("SELECT job_id FROM delivery.jobs WHERE payload->>'message_id' = $1")
            .bind(&message_id)
            .fetch_one(pool)
            .await?;
    Ok((message_id, job_id))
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

#[tokio::test]
async fn two_provider_fallback_same_ledger_attempts_and_caps_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(FakeAdapter::new("fake_first", ChannelKind::Email, {
            let first_calls = first_calls.clone();
            move |_msg| {
                first_calls.fetch_add(1, Ordering::SeqCst);
                Err(ProviderError::config("first down"))
            }
        }));
        let second = Arc::new(FakeAdapter::new("fake_second", ChannelKind::Email, {
            let second_calls = second_calls.clone();
            move |msg| {
                second_calls.fetch_add(1, Ordering::SeqCst);
                Ok(SendOutcome::accepted(format!("second-{}", msg.message_id)))
            }
        }));
        let mut registry = ProviderRegistry::new();
        registry.register(first)?;
        registry.register(second)?;

        let c1 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_first").await?;
        let c2 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_second").await?;
        add_channel_route(&db.pool, ChannelKind::Email, c1, 1, true).await?;
        add_channel_route(&db.pool, ChannelKind::Email, c2, 2, false).await?;

        let (message_id, job_id) =
            seed_send_ledger(&db.pool, "email", "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;

        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
        let row: (String, Option<String>, Option<Uuid>, Option<String>) = sqlx::query_as(
            "SELECT status, provider, connection_id, provider_message_id \
             FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(row.0, "accepted");
        assert_eq!(row.1.as_deref(), Some("fake_second"));
        assert_eq!(row.2, Some(c2));
        assert_eq!(
            row.3.as_deref(),
            Some(format!("second-{message_id}").as_str())
        );
        let attempts = list_send_attempts(&db.pool, &message_id).await?;
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0].provider_key, "fake_first");
        assert_eq!(attempts[0].status, "failed");
        assert_eq!(attempts[0].retryable, Some(false));
        assert_eq!(attempts[1].provider_key, "fake_second");
        assert_eq!(attempts[1].status, "accepted");
        let dedupe_jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE payload->>'message_id' = $1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(dedupe_jobs, 1);
        let job_status: String =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
                .bind(job_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(job_status, "completed");
        let global: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(value),0)::bigint FROM app.usage_counters WHERE counter_key LIKE 'send.user.%global%'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(global, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn ambiguous_and_pinned_never_fallback() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let second_calls = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(FakeAdapter::new("fake_first", ChannelKind::Email, |_| {
            Err(ProviderError::ambiguous("timeout after write"))
        }));
        let second = Arc::new(FakeAdapter::new("fake_second", ChannelKind::Email, {
            let second_calls = second_calls.clone();
            move |_| {
                second_calls.fetch_add(1, Ordering::SeqCst);
                Ok(SendOutcome::accepted("should-not"))
            }
        }));
        let mut registry = ProviderRegistry::new();
        registry.register(first)?;
        registry.register(second)?;
        let c1 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_first").await?;
        let c2 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_second").await?;
        add_channel_route(&db.pool, ChannelKind::Email, c1, 1, true).await?;
        add_channel_route(&db.pool, ChannelKind::Email, c2, 2, false).await?;

        let (message_id, _) = seed_send_ledger(&db.pool, "email", "route", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(second_calls.load(Ordering::SeqCst), 0);
        let (status, metadata): (String, Value) =
            sqlx::query_as("SELECT status, metadata FROM delivery.send_ledger WHERE message_id=$1")
                .bind(&message_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(status, "sending");
        assert_eq!(metadata["ambiguous"], true);
        assert_eq!(list_send_attempts(&db.pool, &message_id).await?.len(), 1);

        // Pinned connection never falls back to the second candidate.
        let second_calls2 = Arc::new(AtomicUsize::new(0));
        let pinned_second = Arc::new(FakeAdapter::new("fake_second", ChannelKind::Email, {
            let second_calls2 = second_calls2.clone();
            move |_| {
                second_calls2.fetch_add(1, Ordering::SeqCst);
                Ok(SendOutcome::accepted("no"))
            }
        }));
        let mut registry2 = ProviderRegistry::new();
        registry2.register(Arc::new(FakeAdapter::new(
            "fake_first",
            ChannelKind::Email,
            |_| Err(ProviderError::config("pinned down")),
        )))?;
        registry2.register(pinned_second)?;
        let (pinned_id, _) = seed_send_ledger(&db.pool, "email", "route", Some(c1), false).await?;
        tick_with_registry(&db.pool, &cfg, &registry2).await?;
        assert_eq!(second_calls2.load(Ordering::SeqCst), 0);
        let attempts = list_send_attempts(&db.pool, &pinned_id).await?;
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].connection_id, Some(c1));

        // The pinned config failure marked c1 unhealthy; restore it so the
        // next scenario exercises the override path on the same fixture.
        sqlx::query(
            "UPDATE delivery.channel_connections SET status='connected', health_status='healthy' \
             WHERE connection_id=$1",
        )
        .bind(c1)
        .execute(&db.pool)
        .await?;

        // Provider override restricts fallback to matching provider only.
        let second_calls3 = Arc::new(AtomicUsize::new(0));
        let mut registry3 = ProviderRegistry::new();
        registry3.register(Arc::new(FakeAdapter::new(
            "fake_first",
            ChannelKind::Email,
            |_| Err(ProviderError::config("override down")),
        )))?;
        registry3.register(Arc::new(FakeAdapter::new(
            "fake_second",
            ChannelKind::Email,
            {
                let second_calls3 = second_calls3.clone();
                move |_| {
                    second_calls3.fetch_add(1, Ordering::SeqCst);
                    Ok(SendOutcome::accepted("no"))
                }
            },
        )))?;
        let (override_id, _) =
            seed_send_ledger(&db.pool, "email", "fake_first", None, true).await?;
        tick_with_registry(&db.pool, &cfg, &registry3).await?;
        assert_eq!(second_calls3.load(Ordering::SeqCst), 0);
        let override_attempts = list_send_attempts(&db.pool, &override_id).await?;
        assert_eq!(override_attempts.len(), 1);
        assert_eq!(override_attempts[0].provider_key, "fake_first");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn push_multi_device_partial_and_invalid_token_invalidated() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        no_quiet_hours(&db.pool).await?;
        let adapter = Arc::new(FakeAdapter::new("fake_push", ChannelKind::Push, |msg| {
            if msg.to == "bad-token" {
                Err(ProviderError::permanent(
                    "invalid_device_token",
                    "token no longer registered",
                ))
            } else {
                Ok(SendOutcome::accepted(format!("push-{}", msg.message_id)))
            }
        }));
        let mut registry = ProviderRegistry::new();
        registry.register(adapter)?;
        let conn = create_db_connection(&db.pool, &cfg, ChannelKind::Push, "fake_push").await?;
        add_channel_route(&db.pool, ChannelKind::Push, conn, 1, true).await?;

        let user = format!("usr_{}", Uuid::now_v7().simple());
        seed_profile_one_off(&db.pool, &user, "push").await?;
        let (bad_ct, bad_nonce) =
            open_engage_engine::delivery::encrypt_secret(&cfg.master_key, "bad-token")
                .ok_or("encrypt")?;
        let (good_ct, good_nonce) =
            open_engage_engine::delivery::encrypt_secret(&cfg.master_key, "good-token")
                .ok_or("encrypt")?;
        let bad_dev = wstore::register_device_with_connection(
            &db.pool,
            &user,
            &[1u8; 32],
            "bad",
            "android",
            Some("fcm"),
            Some(conn),
            Some("en"),
            Some(&bad_ct),
            Some(&bad_nonce),
        )
        .await?;
        let good_dev = wstore::register_device_with_connection(
            &db.pool,
            &user,
            &[2u8; 32],
            "good",
            "android",
            Some("fcm"),
            Some(conn),
            Some("en"),
            Some(&good_ct),
            Some(&good_nonce),
        )
        .await?;
        let template = seed_template(&db.pool, "push").await?;
        let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
        let mut tx = db.pool.begin().await?;
        store::insert_ledger_with_routing(
            &mut tx,
            &open_engage_storage::delivery::NewLedger {
                message_id: message_id.clone(),
                user_id: user.clone(),
                channel: "push".into(),
                origin: "api".into(),
                idempotency_key: format!("idem-{message_id}"),
                journey_id: None,
                run_id: None,
                node_id: None,
                journey_version: None,
                template_id: Some(template),
                recipient_hash: None,
                provider: "route".into(),
                metadata: json!({"purpose": "transactional"}),
            },
            None,
            true,
        )
        .await?;
        store::insert_job(
            &mut tx,
            "delivery.send",
            &json!({"message_id": message_id}),
            Some(&message_id),
            1,
            None,
        )
        .await?;
        tx.commit().await?;

        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let (status, metadata): (String, Value) =
            sqlx::query_as("SELECT status, metadata FROM delivery.send_ledger WHERE message_id=$1")
                .bind(&message_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(status, "accepted");
        assert_eq!(metadata["push"], true);
        assert_eq!(metadata["partial"], true);
        let attempts = list_send_attempts(&db.pool, &message_id).await?;
        assert_eq!(attempts.len(), 2);
        assert_eq!(
            attempts.iter().filter(|a| a.status == "accepted").count(),
            1
        );
        let bad_status: String =
            sqlx::query_scalar("SELECT status FROM identity.devices WHERE device_id=$1")
                .bind(bad_dev)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(bad_status, "invalidated");
        let good_status: String =
            sqlx::query_scalar("SELECT status FROM identity.devices WHERE device_id=$1")
                .bind(good_dev)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(good_status, "active");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn generic_callbacks_verify_first_dedupe_per_connection_and_channel_scoped_optout(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let adapter = Arc::new(
            FakeAdapter::new("fake_email_cb", ChannelKind::Email, |_| {
                Ok(SendOutcome::accepted("unused"))
            })
            .callbacks(
                |req| {
                    if req.header("x-ok") == Some("1") {
                        Ok(CallbackAuth::verified("test"))
                    } else {
                        Err(ProviderError::permanent(
                            "invalid_signature",
                            "bad signature",
                        ))
                    }
                },
                |req| {
                    let kind = req.body_str().to_string();
                    Ok(vec![NormalizedEvent {
                        provider_event_id: format!("evt-{kind}"),
                        event_type: kind,
                        provider_message_id: None,
                        recipient: req.query.get("email").cloned(),
                        recipients: req.query.get("email").cloned().into_iter().collect(),
                        body: None,
                        occurred_at: None,
                        error_code: None,
                        raw_type: None,
                        metadata: json!({}),
                    }])
                },
            ),
        );
        let mut registry = ProviderRegistry::new();
        registry.register(adapter)?;
        let c1 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_email_cb").await?;
        let c2 = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_email_cb").await?;

        let email = "optout@example.com";
        let raw = RawCallback {
            headers: BTreeMap::from([("x-ok".to_string(), "0".to_string())]),
            query: BTreeMap::from([("email".to_string(), email.to_string())]),
            body: b"opt_out".to_vec(),
            method: "POST".into(),
            path: "/webhooks".into(),
            url: "http://localhost/webhooks".into(),
        };
        let err = match apply_callback(&db.pool, &cfg, &registry, c1, &raw).await {
            Ok(_) => return Err("invalid signature must fail".into()),
            Err(error) => error,
        };
        assert!(matches!(err, CallbackError::Verification { .. }));
        assert_eq!(
            err.code(),
            "callback_signature_invalid",
            "verification error code"
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM delivery.provider_events")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(count, 0, "no DB write before verification");

        let mut good = raw.clone();
        good.headers.insert("x-ok".into(), "1".into());
        let outcome = apply_callback(&db.pool, &cfg, &registry, c1, &good).await?;
        assert_eq!(outcome, CallbackOutcome::Applied { events: 1 });
        let dup = apply_callback(&db.pool, &cfg, &registry, c1, &good).await?;
        assert_eq!(dup, CallbackOutcome::Duplicate);
        // Same provider event id on another connection is distinct.
        let other = apply_callback(&db.pool, &cfg, &registry, c2, &good).await?;
        assert_eq!(other, CallbackOutcome::Applied { events: 1 });
        let scoped: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT connection_id, event_type FROM delivery.provider_events ORDER BY received_at",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(scoped.len(), 2);
        assert_eq!(scoped[0], (c1, "unsubscribed".to_string()));
        assert_eq!(scoped[1], (c2, "unsubscribed".to_string()));

        let mut sent = good.clone();
        sent.body = b"sent".to_vec();
        let outcome = apply_callback(&db.pool, &cfg, &registry, c1, &sent).await?;
        assert_eq!(outcome, CallbackOutcome::Applied { events: 1 });
        let sent_type: String = sqlx::query_scalar(
            "SELECT event_type FROM delivery.provider_events \
             WHERE connection_id=$1 AND provider_event_id='evt-sent'",
        )
        .bind(c1)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(sent_type, "delivered");

        let hash = email_digest(&cfg, &open_engage_engine::security::normalize_email(email));
        let reasons: Vec<String> = sqlx::query_scalar(
            "SELECT reason FROM delivery.suppressions WHERE channel='email' AND recipient_hash=$1",
        )
        .bind(&hash)
        .fetch_all(&db.pool)
        .await?;
        assert!(reasons.contains(&"provider_opt_out".to_string()));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn twilio_sent_is_persisted_and_maps_accepted() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let (message_id, _) = seed_send_ledger(&db.pool, "sms", "twilio", None, true).await?;
        let sid = format!("SM{}", Uuid::now_v7().simple());
        sqlx::query(
            "UPDATE delivery.send_ledger SET provider_message_id=$2, status='sending', \
             lease_id=uuidv7(), lease_until=clock_timestamp()+interval '10 minutes' WHERE message_id=$1",
        )
        .bind(&message_id)
        .bind(&sid)
        .execute(&db.pool)
        .await?;
        let outcome = apply_twilio_event(
            &db.pool,
            &cfg,
            &TwilioEventInput {
                message_sid: sid.clone(),
                status_raw: "sent".into(),
                error_code: None,
                body: None,
                to: None,
                occurred_at: None,
                raw_sha256: [3u8; 32],
                payload: json!({"MessageSid": sid, "MessageStatus": "sent"}),
            },
        )
        .await?;
        assert_eq!(
            outcome,
            open_engage_engine::delivery::ProviderApplyOutcome::Applied
        );
        let (status, event_type): (String, String) = sqlx::query_as(
            "SELECT l.status, e.event_type FROM delivery.send_ledger l \
             JOIN delivery.provider_events e ON e.message_id = l.message_id \
             WHERE l.message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(event_type, "delivered");
        assert!(matches!(status.as_str(), "accepted" | "delivered"));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn refresh_worker_rotates_credentials_and_redacts_failure_detail() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let expires = Utc::now() + Duration::minutes(2);
        let new_expiry = Utc::now() + Duration::hours(1);
        let calls = Arc::new(AtomicUsize::new(0));
        let ok_adapter = Arc::new(
            FakeAdapter::new("fake_oauth", ChannelKind::Email, |_| {
                Ok(SendOutcome::accepted("ok"))
            })
            .token_refresh({
                let calls = calls.clone();
                move |_creds| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Some(CredentialRotation {
                        credentials: json!({
                            "access_token": "rotated-secret-token",
                            "expires_at": new_expiry.to_rfc3339(),
                        }),
                        expires_at: Some(new_expiry),
                        scopes: Some(vec!["email.send".into()]),
                        reason: Some("oauth".into()),
                    }))
                }
            }),
        );
        let mut registry = ProviderRegistry::new();
        registry.register(ok_adapter)?;
        let conn = create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_oauth").await?;
        open_engage_storage::channels::update_channel_connection_oauth(
            &db.pool,
            &cfg.master_key,
            conn,
            &json!({"access_token": "old-secret-token", "expires_at": expires.to_rfc3339()}),
            expires,
            None,
        )
        .await?;
        refresh::enqueue_due_refreshes(&db.pool, Utc::now()).await?;
        refresh::enqueue_due_refreshes(&db.pool, Utc::now()).await?;
        let job_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind='channel.refresh_token'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_count, 1, "refresh jobs dedupe per connection/version/expiry");
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let row: (String, String, Option<chrono::DateTime<Utc>>) = sqlx::query_as(
            "SELECT status, health_status, oauth_expires_at FROM delivery.channel_connections WHERE connection_id=$1",
        )
        .bind(conn)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(row.0, "connected");
        assert_eq!(row.1, "healthy");
        assert!(row.2.is_some_and(|e| e > Utc::now() + Duration::minutes(30)));

        // A queued refresh job is skipped when another worker/lazy send already
        // rotated the token past the refresh window.
        let stale_calls = Arc::new(AtomicUsize::new(0));
        let stale_adapter = Arc::new(
            FakeAdapter::new("fake_oauth_stale", ChannelKind::Email, |_| {
                Ok(SendOutcome::accepted("ok"))
            })
            .token_refresh({
                let stale_calls = stale_calls.clone();
                move |_| {
                    stale_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Some(CredentialRotation {
                        credentials: json!({
                            "access_token": "stale-rotated",
                            "expires_at": new_expiry.to_rfc3339(),
                        }),
                        expires_at: Some(new_expiry),
                        scopes: None,
                        reason: None,
                    }))
                }
            }),
        );
        let _ = registry.register(stale_adapter);
        let stale_conn =
            create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_oauth_stale").await?;
        open_engage_storage::channels::update_channel_connection_oauth(
            &db.pool,
            &cfg.master_key,
            stale_conn,
            &json!({"access_token": "old-stale", "expires_at": expires.to_rfc3339()}),
            expires,
            None,
        )
        .await?;
        refresh::enqueue_due_refreshes(&db.pool, Utc::now()).await?;
        open_engage_storage::channels::update_channel_connection_oauth(
            &db.pool,
            &cfg.master_key,
            stale_conn,
            &json!({"access_token": "fresh", "expires_at": new_expiry.to_rfc3339()}),
            new_expiry,
            None,
        )
        .await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        assert_eq!(stale_calls.load(Ordering::SeqCst), 0);
        let skipped: Option<bool> = sqlx::query_scalar(
            "SELECT (result->>'skipped')::bool FROM delivery.jobs \
             WHERE kind='channel.refresh_token' AND payload->>'connection_id'=$1",
        )
        .bind(stale_conn.to_string())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(skipped, Some(true));

        // Failure path marks needs_attention and stores no secret in detail/errors.
        let failing = Arc::new(
            FakeAdapter::new("fake_oauth_fail", ChannelKind::Email, |_| {
                Ok(SendOutcome::accepted("ok"))
            })
            .token_refresh(|_| {
                Err(ProviderError::retryable(
                    "refresh failed for secret-value-123",
                    None,
                ))
            }),
        );
        let _ = registry.register(failing);
        let bad_conn =
            create_db_connection(&db.pool, &cfg, ChannelKind::Email, "fake_oauth_fail").await?;
        open_engage_storage::channels::update_channel_connection_oauth(
            &db.pool,
            &cfg.master_key,
            bad_conn,
            &json!({
                "access_token": "secret-value-123",
                "refresh_token": "refresh-secret-value",
                "expires_at": expires.to_rfc3339(),
            }),
            expires,
            None,
        )
        .await?;
        refresh::enqueue_due_refreshes(&db.pool, Utc::now()).await?;
        tick_with_registry(&db.pool, &cfg, &registry).await?;
        let row: (String, String, Option<String>, String) = sqlx::query_as(
            "SELECT status, health_status, last_test_status, health_detail FROM delivery.channel_connections WHERE connection_id=$1",
        )
        .bind(bad_conn)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(row.0, "needs_attention");
        assert_eq!(row.1, "unhealthy");
        assert!(!row.3.contains("secret-value-123"), "detail leaked secret: {}", row.3);
        assert!(!row.3.contains("refresh-secret-value"), "detail leaked refresh secret");
        // Credentials were preserved on failure.
        let runtime = open_engage_storage::channels::load_channel_connection_runtime_config(
            &db.pool,
            &cfg.master_key,
            bad_conn,
        )
        .await?;
        assert_eq!(
            runtime.credentials.as_ref().and_then(|c| c.get("refresh_token")).and_then(Value::as_str),
            Some("refresh-secret-value")
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn journey_validation_and_routed_ledger_for_push_in_app() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let push_template = seed_template(&db.pool, "push").await?;
        let in_app_template = seed_template(&db.pool, "in_app").await?;
        let wrong_override = json!({
            "name": "bad",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "send_push_1",
            "nodes": [
                {"id": "send_push_1", "type": "send_push", "template_id": push_template,
                 "provider_key": "fcm", "connection_id": Uuid::now_v7().to_string()},
                {"id": "end_1", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "send_push_1", "to": "end_1", "label": "next"}]
        });
        let (errors, _) = validate_journey(&db.pool, &wrong_override, "always").await;
        assert!(
            errors.iter().any(|e| e.code == "journey_invalid_node"),
            "both provider_key and connection_id must be rejected: {errors:?}"
        );
        let bad_key = json!({
            "name": "bad",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "send_push_1",
            "nodes": [
                {"id": "send_push_1", "type": "send_push", "template_id": push_template,
                 "provider_key": "Bad Key!"},
                {"id": "end_1", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "send_push_1", "to": "end_1", "label": "next"}]
        });
        let (errors, _) = validate_journey(&db.pool, &bad_key, "always").await;
        assert!(
            errors.iter().any(|e| e.field.ends_with("provider_key")),
            "invalid provider key must be rejected: {errors:?}"
        );

        // Routed transition: push override provider_key + in_app pinned connection.
        let pin = create_db_connection(
            &db.pool,
            &config(),
            ChannelKind::InApp,
            "openengage_in_app",
        )
        .await?;
        let def = json!({
            "name": "routed",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "send_push_1",
            "nodes": [
                {"id": "send_push_1", "type": "send_push", "template_id": push_template,
                 "provider_key": "fake_push"},
                {"id": "send_in_app_1", "type": "send_in_app", "template_id": in_app_template,
                 "connection_id": pin.to_string()},
                {"id": "end_1", "type": "end", "outcome": "completed"}
            ],
            "edges": [
                {"from": "send_push_1", "to": "send_in_app_1", "label": "next"},
                {"from": "send_in_app_1", "to": "end_1", "label": "next"}
            ]
        });
        let (errors, _) = validate_journey(&db.pool, &def, "always").await;
        assert!(errors.is_empty(), "valid overrides rejected: {errors:?}");
        let user = format!("usr_{}", Uuid::now_v7().simple());
        seed_profile_one_off(&db.pool, &user, "in_app").await?;
        let journey = open_engage_storage::journeys::create_journey(
            &db.pool,
            "routed",
            "always",
            def,
            None,
        )
        .await?;
        assert!(
            open_engage_storage::journeys::activate_journey(&db.pool, journey.journey_id, 1).await?
        );
        let active = open_engage_storage::journeys::get_active_journey(&db.pool, journey.journey_id)
            .await?
            .ok_or("active journey")?;
        let run = try_create_run(&db.pool, &active, &user, "api", json!({}))
            .await?
            .ok_or("run")?;
        journey_tick(&db.pool, &config()).await?;
        let rows: Vec<(String, String, Option<Uuid>, bool)> = sqlx::query_as(
            "SELECT channel, provider, connection_id, allow_fallback \
             FROM delivery.send_ledger WHERE run_id=$1 ORDER BY channel",
        )
        .bind(run.run_id)
        .fetch_all(&db.pool)
        .await?;
        let in_app = rows
            .iter()
            .find(|r| r.0 == "in_app")
            .ok_or("in_app ledger missing")?;
        assert_eq!(in_app.1, "route");
        assert_eq!(in_app.2, Some(pin));
        assert!(!in_app.3, "pinned connection disables fallback");
        let push = rows
            .iter()
            .find(|r| r.0 == "push")
            .ok_or("push ledger missing")?;
        assert_eq!(push.1, "fake_push");
        assert_eq!(push.2, None);
        assert!(push.3);
        let send_jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind='delivery.send' \
             AND payload->>'message_id' IN (SELECT message_id FROM delivery.send_ledger WHERE run_id=$1)",
        )
        .bind(run.run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(send_jobs, 2);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn segment_preview_reachability_includes_in_app_five_channels() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let user = format!("usr_{}", Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2)",
        )
        .bind(&user)
        .bind(json!({"email": "seg@example.com", "phone": "+15550002222"}))
        .execute(&db.pool)
        .await?;
        for channel in ["email", "sms", "webhook", "push", "in_app"] {
            sqlx::query(
                "INSERT INTO identity.consents (user_id, channel, purpose, status, source, occurred_at) \
                 VALUES ($1, $2, 'marketing', 'granted', 'api', now())",
            )
            .bind(&user)
            .bind(channel)
            .execute(&db.pool)
            .await?;
        }
        let rule = json!({"type": "consent", "channel": "in_app", "purpose": "marketing", "status": "granted"});
        let keys = open_engage_engine::identity::IdentityKeys {
            pii_hash_key: vec![9; 32],
            master_key: vec![7; 32],
            kdl: db.pool.clone(),
        };
        let preview = open_engage_engine::segments::preview_rule(&db.pool, &keys, &rule, 10).await?;
        let reachable = &preview["reachable_counts"];
        for channel in ["email", "sms", "webhook", "push", "in_app"] {
            assert!(
                reachable.get(channel).is_some(),
                "missing reachability for {channel}: {reachable}"
            );
        }
        assert_eq!(preview["channel_reachability"]["in_app"]["matched"], 1);
        assert_eq!(preview["channel_reachability"]["in_app"]["reachable"], 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn build_registry_includes_builtins_and_custom_providers() -> TestResult {
    let db = TestDb::fresh().await?;
    let registry = build_registry(&db.pool).await?;
    assert!(registry.contains("ses"));
    assert!(registry.contains("twilio"));
    assert!(registry.contains("openengage_in_app"));
    Ok(())
}
