use super::*;
use crate::delivery::{
    NewLedger, get_ledger, insert_ledger_with_routing, insert_provider_response,
    insert_scoped_provider_event, insert_scoped_provider_response, latest_scoped_provider_response,
    mark_scoped_provider_event_processed,
};
use crate::workflows::{
    active_devices, register_device, register_device_with_connection,
    set_device_connection_preference,
};
use sqlx::{Connection, PgConnection};
use std::error::Error;

type TestResult = std::result::Result<(), Box<dyn Error>>;

struct TestDatabase {
    pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDatabase {
    async fn fresh() -> std::result::Result<TestDatabase, Box<dyn Error>> {
        let admin_url = std::env::var("OPENENGAGE_TEST_DATABASE_URL")?;
        let name = format!("oe_test_channels_{}", Uuid::now_v7().simple());
        let mut conn = PgConnection::connect(&admin_url).await?;
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        let url = with_dbname(&admin_url, &name);
        let pool = crate::connect(&url).await?;
        sqlx::raw_sql(include_str!("../../../docs/specs/02-database-schema.sql"))
            .execute(&pool)
            .await?;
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

fn env_map(include_twilio: bool) -> HashMap<String, String> {
    let mut env = HashMap::new();
    let set = |env: &mut HashMap<String, String>, key: &str, value: &str| {
        env.insert(key.to_string(), value.to_string());
    };
    set(
        &mut env,
        "OPENENGAGE_SES_ACCESS_KEY_ID",
        "ses-access-key-secret",
    );
    set(
        &mut env,
        "OPENENGAGE_SES_SECRET_ACCESS_KEY",
        "ses-secret-access-key-secret",
    );
    set(&mut env, "OPENENGAGE_SES_REGION", "eu-west-1");
    set(
        &mut env,
        "OPENENGAGE_SES_FROM_EMAIL",
        "noreply@example.test",
    );
    if include_twilio {
        set(&mut env, "TWILIO_ACCOUNT_SID", "twilio-account-sid-secret");
        set(&mut env, "TWILIO_AUTH_TOKEN", "twilio-auth-token-secret");
        set(&mut env, "TWILIO_FROM_NUMBER", "+15550001111");
    }
    set(
        &mut env,
        "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON",
        r#"{"client_email":"svc@example.test","project_id":"oe-test","private_key":"fcm-private-key-secret","token_uri":"https://oauth2.googleapis.com/token"}"#,
    );
    set(&mut env, "OPENENGAGE_APNS_KEY_ID", "APNSKEYID");
    set(&mut env, "OPENENGAGE_APNS_TEAM_ID", "TEAMID1234");
    set(
        &mut env,
        "OPENENGAGE_APNS_PRIVATE_KEY",
        "-----BEGIN PRIVATE KEY-----\napns-private-key-secret\n-----END PRIVATE KEY-----",
    );
    set(&mut env, "OPENENGAGE_APNS_BUNDLE_ID", "test.openengage.app");
    set(&mut env, "OPENENGAGE_APNS_ENVIRONMENT", "sandbox");
    env
}

#[test]
fn credential_encryption_round_trip_and_wrong_key() -> TestResult {
    let master = b"master-key-for-tests";
    let credentials = json!({"api_key": "secret-value", "nested": {"token": "abc"}});
    let (ciphertext, nonce) = encrypt_connection_credentials(master, &credentials)?;
    assert_eq!(nonce.len(), 12);
    assert_ne!(ciphertext, serde_json::to_vec(&credentials)?);
    let decrypted = decrypt_connection_credentials(master, &ciphertext, &nonce)?;
    assert_eq!(decrypted, credentials);
    let is_undecryptable = |result: crate::Result<Value>| matches!(result, Err(StorageError::Invalid(message)) if message == "secret undecryptable");
    assert!(is_undecryptable(decrypt_connection_credentials(
        b"other-master-key",
        &ciphertext,
        &nonce
    )));
    assert!(is_undecryptable(decrypt_connection_credentials(
        master,
        &ciphertext,
        &nonce[..3]
    )));
    Ok(())
}

#[test]
fn environment_parser_modern_providers_never_expose_secrets() -> TestResult {
    let specs = parse_environment_channels(&env_map(true));
    let keys: Vec<(&str, &str)> = specs
        .iter()
        .map(|s| (s.channel.as_str(), s.provider_key.as_str()))
        .collect();
    assert_eq!(
        keys,
        vec![
            ("email", "ses"),
            ("sms", "twilio"),
            ("push", "fcm"),
            ("push", "apns"),
        ]
    );
    let serialized = serde_json::to_string(&specs)?;
    for secret in [
        "ses-access-key-secret",
        "ses-secret-access-key-secret",
        "twilio-account-sid-secret",
        "twilio-auth-token-secret",
        "fcm-private-key-secret",
        "apns-private-key-secret",
    ] {
        assert!(!serialized.contains(secret), "secret leaked: {secret}");
    }
    let fcm = specs
        .iter()
        .find(|s| s.provider_key == "fcm")
        .ok_or("missing fcm spec")?;
    assert_eq!(fcm.public_config["provider_mode"], "fcm_v1");
    assert_eq!(fcm.public_config["project_id"], "oe-test");
    let apns = specs
        .iter()
        .find(|s| s.provider_key == "apns")
        .ok_or("missing apns spec")?;
    assert_eq!(apns.public_config["provider_mode"], "token_auth");
    assert_eq!(apns.public_config["environment"], "sandbox");
    for spec in &specs {
        validate_public_config(&spec.public_config)?;
    }

    let mut legacy = HashMap::new();
    legacy.insert(
        "OPENENGAGE_FCM_SERVER_KEY".to_string(),
        "legacy-fcm-secret".to_string(),
    );
    legacy.insert(
        "OPENENGAGE_APNS_BEARER_TOKEN".to_string(),
        "legacy-apns-secret".to_string(),
    );
    legacy.insert(
        "OPENENGAGE_APNS_ENDPOINT".to_string(),
        "https://api.push.apple.test".to_string(),
    );
    let legacy_specs = parse_environment_channels(&legacy);
    assert_eq!(legacy_specs.len(), 2);
    assert!(legacy_specs.iter().all(|s| s.legacy));
    assert!(
        legacy_specs
            .iter()
            .all(|s| s.public_config["deprecated"] == true)
    );
    let serialized = serde_json::to_string(&legacy_specs)?;
    assert!(!serialized.contains("legacy-fcm-secret"));
    assert!(!serialized.contains("legacy-apns-secret"));
    Ok(())
}

#[test]
fn secret_field_filter_removes_nested_secret_like_keys() -> TestResult {
    let input = json!({
        "region": "us-east-1",
        "api_key": "x",
        "nested": {"access_token": "y", "key_id": "safe", "items": [{"password": "z", "ok": 1}]}
    });
    let stripped = strip_secret_fields(&input);
    assert_eq!(
        stripped,
        json!({"region": "us-east-1", "nested": {"key_id": "safe", "items": [{"ok": 1}]}})
    );
    let rejected = validate_public_config(&input);
    assert!(matches!(rejected, Err(StorageError::Invalid(_))));
    Ok(())
}

#[tokio::test]
async fn bootstrap_crud_routes_providers_attempts_summary_and_secret_safety() -> TestResult {
    let db = TestDatabase::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let master = b"test-master-key";

        // --- Bootstrap first run creates env connections + default routes.
        let env = env_map(true);
        let first = bootstrap_environment_channels_from_env(pool, &env).await?;
        assert_eq!(first.upserted, 4);
        assert_eq!(first.disabled, 0);
        assert_eq!(first.default_routes_created, 3);
        assert_eq!(first.fallback_routes_created, 1);

        let connections = list_channel_connections(pool, None).await?;
        assert_eq!(connections.len(), 4);
        assert!(connections.iter().all(|c| c.is_environment()));
        assert!(connections.iter().all(|c| !c.has_credentials));
        let serialized = serde_json::to_string(&connections)?;
        for secret in [
            "ses-access-key-secret",
            "ses-secret-access-key-secret",
            "twilio-account-sid-secret",
            "twilio-auth-token-secret",
            "fcm-private-key-secret",
            "apns-private-key-secret",
        ] {
            assert!(!serialized.contains(secret), "secret leaked: {secret}");
        }
        let env_ciphertexts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.channel_connections \
             WHERE credential_source='environment' AND credentials_ciphertext IS NOT NULL",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(env_ciphertexts, 0);
        let routes = list_channel_routes(pool, None).await?;
        assert_eq!(routes.len(), 4);
        let push_default = routes
            .iter()
            .find(|r| r.channel == ChannelKind::Push && r.is_default)
            .ok_or("missing push default route")?;
        assert_eq!(push_default.provider_key, "fcm");
        let push_fallback = routes
            .iter()
            .find(|r| r.channel == ChannelKind::Push && !r.is_default)
            .ok_or("missing push fallback route")?;
        assert_eq!(push_fallback.provider_key, "apns");

        // --- Second run is idempotent.
        let second = bootstrap_environment_channels_from_env(pool, &env).await?;
        assert_eq!(second.upserted, 4);
        assert_eq!(second.disabled, 0);
        assert_eq!(second.default_routes_created, 0);
        assert_eq!(second.fallback_routes_created, 0);
        assert_eq!(list_channel_connections(pool, None).await?.len(), 4);
        assert_eq!(list_channel_routes(pool, None).await?.len(), 4);

        // --- Existing valid route is never overridden by bootstrap.
        let db_email = create_channel_connection(
            pool,
            master,
            &NewChannelConnection {
                channel: ChannelKind::Email,
                provider_key: "ses".to_string(),
                name: "SES database".to_string(),
                status: Some("connected".to_string()),
                auth_type: "api_key".to_string(),
                credentials: json!({"api_key": "db-email-secret"}),
                public_config: json!({"region": "us-west-2"}),
                created_by: Some("tester".to_string()),
            },
        )
        .await?;
        assert!(db_email.has_credentials);
        assert_eq!(db_email.secret_version, 1);
        replace_channel_routes(pool, ChannelKind::Email, Some(db_email.connection_id), &[]).await?;
        let third = bootstrap_environment_channels_from_env(pool, &env).await?;
        assert_eq!(third.default_routes_created, 0);
        let email_default = list_channel_routes(pool, Some(ChannelKind::Email))
            .await?
            .into_iter()
            .find(|r| r.is_default)
            .ok_or("missing email default")?;
        assert_eq!(email_default.connection_id, db_email.connection_id);

        // --- Credential rotation clears test state and increments version.
        let rotated = update_channel_connection(
            pool,
            master,
            db_email.connection_id,
            &ChannelConnectionPatch {
                credentials: Some(json!({"api_key": "db-email-secret-v2"})),
                name: Some("SES database v2".to_string()),
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(rotated.secret_version, 2);
        assert_eq!(rotated.name, "SES database v2");
        assert_eq!(rotated.last_test_status, None);
        let runtime = load_channel_connection_runtime_config(pool, master, db_email.connection_id).await?;
        assert_eq!(
            runtime.credentials,
            Some(json!({"api_key": "db-email-secret-v2"}))
        );
        assert!(matches!(
            load_channel_connection_runtime_config(pool, b"wrong-key", db_email.connection_id).await,
            Err(StorageError::Invalid(message)) if message == "secret undecryptable"
        ));

        // --- Second DB connection + atomic default switch.
        let db_email_2 = create_channel_connection(
            pool,
            master,
            &NewChannelConnection {
                channel: ChannelKind::Email,
                provider_key: "ses".to_string(),
                name: "SES database 2".to_string(),
                status: Some("connected".to_string()),
                auth_type: "api_key".to_string(),
                credentials: json!({"api_key": "db-email-secret-2"}),
                public_config: json!({}),
                created_by: Some("tester".to_string()),
            },
        )
        .await?;
        add_channel_route(pool, ChannelKind::Email, db_email_2.connection_id, 20, false).await?;
        let switched = set_default_channel_route(pool, ChannelKind::Email, db_email_2.connection_id).await?;
        assert!(switched.is_default);
        let email_routes = list_channel_routes(pool, Some(ChannelKind::Email)).await?;
        assert_eq!(
            email_routes.iter().filter(|r| r.is_default).count(),
            1,
            "exactly one default route"
        );
        assert_eq!(
            email_routes
                .iter()
                .find(|r| r.is_default)
                .map(|r| r.connection_id),
            Some(db_email_2.connection_id)
        );
        // Cross-channel connection is rejected.
        let wrong = add_channel_route(pool, ChannelKind::Sms, db_email_2.connection_id, 0, false).await;
        assert!(matches!(wrong, Err(StorageError::Invalid(_))));

        let tested = record_channel_connection_test(pool, db_email_2.connection_id, true, None, Some(42)).await?;
        assert_eq!(tested.last_test_status.as_deref(), Some("passed"));
        assert_eq!(tested.health_status, "healthy");
        assert_eq!(tested.status, "connected");

        // --- Environment removal disables stale env rows + routes.
        let without_twilio = env_map(false);
        let fourth = bootstrap_environment_channels_from_env(pool, &without_twilio).await?;
        assert_eq!(fourth.disabled, 1);
        let sms_env = list_channel_connections(pool, Some(ChannelKind::Sms))
            .await?
            .into_iter()
            .find(|c| c.credential_source == "environment")
            .ok_or("missing sms env connection")?;
        assert_eq!(sms_env.status, "disabled");
        let sms_routes = list_channel_routes(pool, Some(ChannelKind::Sms)).await?;
        assert!(sms_routes.iter().all(|r| !r.enabled && !r.is_default));

        // --- Scoped provider events dedupe per connection + legacy null scope.
        let fcm_env = connections
            .iter()
            .find(|c| c.provider_key == "fcm")
            .ok_or("missing fcm env connection")?;
        let apns_env = connections
            .iter()
            .find(|c| c.provider_key == "apns")
            .ok_or("missing apns env connection")?;
        let mut tx = pool.begin().await?;
        let hash = [7u8; 32];
        let payload = json!({"event": "delivered"});
        let inserted = insert_scoped_provider_event(
            &mut tx,
            Some(fcm_env.connection_id),
            "fcm",
            "event-1",
            "delivered",
            None,
            None,
            None,
            None,
            &payload,
            &hash,
        )
        .await?;
        assert!(inserted);
        let duplicate = insert_scoped_provider_event(
            &mut tx,
            Some(fcm_env.connection_id),
            "fcm",
            "event-1",
            "delivered",
            None,
            None,
            None,
            None,
            &payload,
            &hash,
        )
        .await?;
        assert!(!duplicate);
        let other_connection = insert_scoped_provider_event(
            &mut tx,
            Some(apns_env.connection_id),
            "apns",
            "event-1",
            "delivered",
            None,
            None,
            None,
            None,
            &payload,
            &hash,
        )
        .await?;
        assert!(other_connection);
        let legacy = insert_scoped_provider_event(
            &mut tx,
            None,
            "ses",
            "legacy-event-1",
            "delivered",
            None,
            None,
            None,
            None,
            &payload,
            &hash,
        )
        .await?;
        assert!(legacy);
        let legacy_dup = insert_scoped_provider_event(
            &mut tx,
            None,
            "ses",
            "legacy-event-1",
            "delivered",
            None,
            None,
            None,
            None,
            &payload,
            &hash,
        )
        .await?;
        assert!(!legacy_dup);
        mark_scoped_provider_event_processed(&mut tx, Some(fcm_env.connection_id), "fcm", "event-1", None).await?;
        tx.commit().await?;
        let status: String = sqlx::query_scalar(
            "SELECT status FROM delivery.provider_events WHERE connection_id=$1 AND provider_event_id='event-1'",
        )
        .bind(fcm_env.connection_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(status, "processed");

        // --- Provider responses are bounded and scoped (test source supported).
        insert_scoped_provider_response(
            pool,
            "test",
            &db_email.connection_id.to_string(),
            Some(db_email.connection_id),
            Some("ses"),
            Some(200),
            &json!({"content-type": "application/json"}),
            Some("ok"),
        )
        .await?;
        let response = latest_scoped_provider_response(
            pool,
            "test",
            &db_email.connection_id.to_string(),
            Some(db_email.connection_id),
        )
        .await?
        .ok_or("missing scoped provider response")?;
        assert_eq!(response.status_code, Some(200));
        assert_eq!(response.body.as_deref(), Some("ok"));
        insert_provider_response(pool, "send", &"m".repeat(64), Some(202), &json!({}), Some("accepted")).await?;

        // --- Ledger routing + send attempts.
        let message_id = "a".repeat(64);
        let ledger_row = NewLedger {
            message_id: message_id.clone(),
            user_id: "u1".to_string(),
            channel: "email".to_string(),
            origin: "api".to_string(),
            idempotency_key: "idem-channel-test".to_string(),
            provider: "ses".to_string(),
            metadata: json!({}),
            ..Default::default()
        };
        let mut tx = pool.begin().await?;
        let (ledger, inserted_ledger) =
            insert_ledger_with_routing(&mut tx, &ledger_row, Some(db_email_2.connection_id), false).await?;
        assert!(inserted_ledger);
        assert_eq!(ledger.connection_id, Some(db_email_2.connection_id));
        assert!(!ledger.allow_fallback);
        tx.commit().await?;
        let attempt = begin_send_attempt(pool, &message_id, Some(db_email_2.connection_id), "ses", None).await?;
        assert_eq!(attempt.attempt_no, 1);
        let finished = finish_send_attempt(
            pool,
            &message_id,
            1,
            &SendAttemptFinish {
                status: "accepted",
                provider_message_id: Some("provider-msg-1"),
                error_code: None,
                retryable: Some(false),
            },
        )
        .await?;
        assert_eq!(finished.status, "accepted");
        assert_eq!(list_send_attempts(pool, &message_id).await?.len(), 1);
        let fetched = get_ledger(pool, &message_id).await?.ok_or("missing ledger")?;
        assert_eq!(fetched.connection_id, Some(db_email_2.connection_id));

        // --- Custom provider CRUD + reference guard.
        let custom = create_custom_provider(
            pool,
            &NewCustomProvider {
                provider_key: "custom_acme".to_string(),
                channel: ChannelKind::Email,
                name: "Acme".to_string(),
                description: None,
                accent: None,
                initials: Some("AC".to_string()),
                auth_type: "bearer".to_string(),
                config_schema: json!([]),
                request_template: json!({"method": "POST"}),
                response_mapping: json!({}),
                callback_enabled: false,
                capabilities: json!({"delivery_receipts": true}),
                created_by: Some("tester".to_string()),
            },
        )
        .await?;
        assert_eq!(custom.provider_key, "custom_acme");
        let custom_connection = create_channel_connection(
            pool,
            master,
            &NewChannelConnection {
                channel: ChannelKind::Email,
                provider_key: "custom_acme".to_string(),
                name: "Acme connection".to_string(),
                status: Some("pending".to_string()),
                auth_type: "token".to_string(),
                credentials: json!({"token": "custom-token"}),
                public_config: json!({}),
                created_by: Some("tester".to_string()),
            },
        )
        .await?;
        let blocked = delete_custom_provider(pool, "custom_acme").await;
        assert!(matches!(blocked, Err(StorageError::Conflict(_))));
        delete_channel_connection(pool, custom_connection.connection_id).await?;
        assert!(delete_custom_provider(pool, "custom_acme").await?);
        assert!(get_custom_provider(pool, "custom_acme").await?.is_none());

        // --- Devices with push connection preference.
        sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('u1')")
            .execute(pool)
            .await?;
        let device_id = register_device_with_connection(
            pool,
            "u1",
            &[9u8; 32],
            "tok",
            "ios",
            Some("apns"),
            Some(apns_env.connection_id),
            Some("en-US"),
            None,
            None,
        )
        .await?;
        let devices = active_devices(pool, "u1").await?;
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].connection_id, Some(apns_env.connection_id));
        assert_eq!(devices[0].provider, "apns");
        assert!(set_device_connection_preference(pool, Some("u1"), device_id, Some(fcm_env.connection_id)).await?);
        let devices = active_devices(pool, "u1").await?;
        assert_eq!(devices[0].connection_id, Some(fcm_env.connection_id));
        let wrong_pref =
            set_device_connection_preference(pool, Some("u1"), device_id, Some(db_email_2.connection_id)).await;
        assert!(matches!(wrong_pref, Err(StorageError::Invalid(_))));
        // Legacy register_device API remains compatible.
        let legacy_device = register_device(
            pool,
            "u1",
            &[8u8; 32],
            "tok2",
            "android",
            Some("expo"),
            None,
            None,
            None,
        )
        .await?;
        assert_ne!(legacy_device, device_id);

        // --- Backfill resolves legacy rows to unique environment connections.
        let mut tx = pool.begin().await?;
        let inserted = insert_scoped_provider_event(
            &mut tx,
            None,
            "ses",
            "backfill-event",
            "delivered",
            None,
            None,
            None,
            None,
            &json!({}),
            &[3u8; 32],
        )
        .await?;
        assert!(inserted);
        tx.commit().await?;
        let legacy_ledger = NewLedger {
            message_id: "b".repeat(64),
            user_id: "u1".to_string(),
            channel: "email".to_string(),
            origin: "api".to_string(),
            idempotency_key: "idem-backfill".to_string(),
            provider: "ses".to_string(),
            metadata: json!({}),
            ..Default::default()
        };
        let mut tx = pool.begin().await?;
        let (legacy_row, inserted_legacy) =
            insert_ledger_with_routing(&mut tx, &legacy_ledger, None, true).await?;
        assert!(inserted_legacy);
        assert_eq!(legacy_row.connection_id, None);
        tx.commit().await?;
        let backfill = backfill_legacy_provider_references(pool).await?;
        assert!(backfill.provider_events >= 2);
        assert!(backfill.send_ledger >= 1);
        let second_backfill = backfill_legacy_provider_references(pool).await?;
        assert_eq!(second_backfill.provider_events, 0);
        assert_eq!(second_backfill.send_ledger, 0);

        // --- Webhook bridge from active destinations + full five-channel summary.
        sqlx::query(
            "INSERT INTO delivery.destinations \
             (name, status, endpoint_url, signing_secret_ciphertext, signing_secret_nonce, \
              last_tested_at, last_test_status) \
             VALUES ('Primary webhook', 'active', 'https://hooks.example.test', $1, $2, \
                     clock_timestamp(), 'passed')",
        )
        .bind(vec![1u8; 16])
        .bind(vec![2u8; 12])
        .execute(pool)
        .await?;
        let summary = channel_summary(pool).await?;
        assert_eq!(summary.channels.len(), 5);
        assert_eq!(summary.provider_channels_total, 4);
        assert_eq!(summary.provider_channels_configured, 3);
        assert_eq!(summary.provider_channels_verified, 2);
        let in_app = summary
            .channels
            .iter()
            .find(|c| c.channel == ChannelKind::InApp)
            .ok_or("missing in_app summary")?;
        assert!(in_app.builtin);
        assert!(in_app.configured);
        assert!(in_app.verified);
        assert_eq!(in_app.builtin_status.as_deref(), Some("available"));
        let email = summary
            .channels
            .iter()
            .find(|c| c.channel == ChannelKind::Email)
            .ok_or("missing email summary")?;
        assert!(email.configured);
        assert!(email.verified);
        assert_eq!(email.test_passed, email.verified);
        assert_eq!(email.default_connection_id, Some(db_email_2.connection_id));
        assert_eq!(email.default_last_test_status.as_deref(), Some("passed"));
        assert_eq!(email.default_health_status.as_deref(), Some("healthy"));
        assert_eq!(email.connected, 1);
        let push = summary
            .channels
            .iter()
            .find(|c| c.channel == ChannelKind::Push)
            .ok_or("missing push summary")?;
        assert!(push.configured);
        assert!(!push.verified);
        assert_eq!(push.default_provider_key.as_deref(), Some("fcm"));
        assert_eq!(push.fallback_count, 1);
        let sms = summary
            .channels
            .iter()
            .find(|c| c.channel == ChannelKind::Sms)
            .ok_or("missing sms summary")?;
        assert!(!sms.configured);
        assert_eq!(sms.total_connections, 0);
        let webhook = summary
            .channels
            .iter()
            .find(|c| c.channel == ChannelKind::Webhook)
            .ok_or("missing webhook summary")?;
        assert!(webhook.configured);
        assert!(webhook.verified);
        assert_eq!(
            webhook.default_provider_key.as_deref(),
            Some(WEBHOOK_BRIDGE_PROVIDER_KEY)
        );
        let bridge = webhook.webhook_bridge.as_ref().ok_or("missing bridge")?;
        assert_eq!(bridge.active_destinations, 1);
        assert_eq!(bridge.passed_destinations, 1);
        assert_eq!(bridge.last_test_status.as_deref(), Some("passed"));
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    result?;
    teardown?;
    Ok(())
}
