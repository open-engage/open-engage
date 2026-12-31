use super::batch::try_fast_ingest_chunk;
use super::*;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

async fn fresh_db() -> std::result::Result<open_engage_testkit::TestDb, Box<dyn std::error::Error>>
{
    Ok(open_engage_testkit::TestDb::fresh().await?)
}

fn test_keys(pool: &PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3u8; 32],
        master_key: vec![7u8; 32],
        kdl: pool.clone(),
    }
}

async fn count(pool: &PgPool, sql: &str) -> std::result::Result<i64, Box<dyn std::error::Error>> {
    Ok(sqlx::query_scalar(sql).fetch_one(pool).await?)
}

async fn seed_profile(pool: &PgPool, user_id: &str, external_id: &str) -> BoxErr {
    sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2)")
        .bind(user_id)
        .bind(json!({"plan": "pro"}))
        .execute(pool)
        .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         VALUES ('external_id', $1, $2)",
    )
    .bind(external_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(())
}

fn raw_track(external_id: &str, mid: &str, event: &str, properties: Value) -> Value {
    json!({
        "type": "track",
        "userId": external_id,
        "event": event,
        "messageId": mid,
        "properties": properties,
    })
}

fn parse_raw(raw: &Value) -> std::result::Result<ParsedCall, Box<dyn std::error::Error>> {
    parse_call_with_retention(raw, None, Utc::now(), RETENTION_DAYS)
        .map_err(|e| format!("parse failed: {}", e.message).into())
}

fn parse_track(
    external_id: &str,
    mid: &str,
    properties: Value,
) -> std::result::Result<ParsedCall, Box<dyn std::error::Error>> {
    parse_raw(&raw_track(external_id, mid, "cart_item_added", properties))
}

async fn add_strict_order_schema(pool: &PgPool) -> BoxErr {
    sqlx::query(
        "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
         VALUES ('order_completed', 1, $1, 'strict', 'active')",
    )
    .bind(json!({
        "type": "object",
        "required": ["order_id"],
        "properties": {"order_id": {"type": "string"}}
    }))
    .execute(pool)
    .await?;
    Ok(())
}

async fn add_active_flow(
    pool: &PgPool,
    target: Value,
) -> std::result::Result<Uuid, Box<dyn std::error::Error>> {
    let connection_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_connections \
           (provider, name, status, credentials_ciphertext, credentials_nonce) \
         VALUES ('slack', 'ingest-fast-test', 'connected', \
                 decode('00', 'hex'), decode('000000000000000000000000', 'hex')) \
         RETURNING connection_id",
    )
    .fetch_one(pool)
    .await?;
    let flow_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_flows (connection_id, name, kind, status, target) \
         VALUES ($1, 'ingest-fast-test', 'notification', 'active', $2) RETURNING flow_id",
    )
    .bind(connection_id)
    .bind(target)
    .fetch_one(pool)
    .await?;
    Ok(flow_id)
}

#[tokio::test]
async fn fast_track_chunk_accepts_existing_profiles_with_matching_side_effects() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_fast_a", "ext_fast_a").await?;
    seed_profile(&db.pool, "usr_fast_b", "ext_fast_b").await?;

    let old = "2000-01-01T00:00:00Z";
    sqlx::query(
        "UPDATE identity.profiles SET last_seen_at = $1::timestamptz, \
         updated_at = $1::timestamptz WHERE user_id = ANY($2::text[])",
    )
    .bind(old)
    .bind(vec!["usr_fast_a", "usr_fast_b"])
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "UPDATE identity.identifiers SET last_seen_at = $1::timestamptz, \
         updated_at = $1::timestamptz WHERE identifier_type = 'external_id' \
         AND value = ANY($2::text[])",
    )
    .bind(old)
    .bind(vec!["ext_fast_a", "ext_fast_b"])
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_dirty_users \
           (user_id, reason, lease_id, lease_until, attempts) \
         VALUES ('usr_fast_a', 'profile', $1, clock_timestamp() + interval '1 hour', 3)",
    )
    .bind(Uuid::now_v7())
    .execute(&db.pool)
    .await?;

    let ts = (Utc::now() - Duration::seconds(10)).to_rfc3339_opts(SecondsFormat::Micros, true);
    let ts = DateTime::parse_from_rfc3339(&ts)?.with_timezone(&Utc);
    let props_a = json!({"sku": "A", "nested": {"count": 2}});
    let props_b = json!({"sku": "B"});
    let mut first = parse_track("ext_fast_a", "fast-1", props_a.clone())?;
    first.timestamp = Some(ts);
    let second = parse_track("ext_fast_a", "fast-2", json!({"sku": "A2"}))?;
    let third = parse_track("ext_fast_b", "fast-3", props_b.clone())?;

    let chunk: [&ParsedCall; 3] = [&first, &second, &third];
    let accepted = try_fast_ingest_chunk(&db.pool, &keys, &chunk).await?;
    assert_eq!(accepted, Some(3));

    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        3
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        3
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
        3
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM segments.segment_dirty_users \
             WHERE reason = 'event' AND lease_id IS NULL AND lease_until IS NULL",
        )
        .await?,
        2
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT COALESCE(SUM(generation), 0)::bigint FROM segments.segment_user_epochs",
        )
        .await?,
        2
    );
    let refreshed_profiles: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM identity.profiles \
         WHERE user_id = ANY($1::text[]) AND last_seen_at > $2::timestamptz \
           AND updated_at > $2::timestamptz",
    )
    .bind(vec!["usr_fast_a", "usr_fast_b"])
    .bind(old)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(refreshed_profiles, 2);
    let refreshed_ids: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM identity.identifiers \
         WHERE identifier_type = 'external_id' AND value = ANY($1::text[]) \
           AND user_id IN ('usr_fast_a', 'usr_fast_b') \
           AND last_seen_at > $2::timestamptz AND updated_at > $2::timestamptz \
           AND expires_at IS NULL",
    )
    .bind(vec!["ext_fast_a", "ext_fast_b"])
    .bind(old)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(refreshed_ids, 2);
    let attrs: Value =
        sqlx::query_scalar("SELECT attributes FROM identity.profiles WHERE user_id = 'usr_fast_a'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(attrs, json!({"plan": "pro"}));

    let (occurred, signal_occurred, payload, user_id, properties, source, anonymous): (
        DateTime<Utc>,
        DateTime<Utc>,
        Value,
        String,
        Value,
        String,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT e.occurred_at, s.occurred_at, s.payload, e.user_id, e.properties, \
                e.source, e.anonymous_id \
         FROM events.events e JOIN journeys.journey_signals s ON s.event_id = e.event_id \
         WHERE e.message_id = $1",
    )
    .bind("fast-1")
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(occurred, ts);
    assert_eq!(signal_occurred, ts);
    assert_eq!(user_id, "usr_fast_a");
    assert_eq!(properties, props_a);
    assert_eq!(source, "batch");
    assert_eq!(anonymous, None);
    assert_eq!(
        payload,
        json!({"event_type": "cart_item_added", "properties": props_a})
    );
    let first_event_id: Uuid =
        sqlx::query_scalar("SELECT event_id FROM events.events WHERE message_id = 'fast-1'")
            .fetch_one(&db.pool)
            .await?;
    let signal_key: String =
        sqlx::query_scalar("SELECT dedupe_key FROM journeys.journey_signals WHERE event_id = $1")
            .bind(first_event_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(signal_key, format!("event:{first_event_id}"));

    let (e2, s2): (DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "SELECT e.occurred_at, s.occurred_at FROM events.events e \
         JOIN journeys.journey_signals s ON s.event_id = e.event_id \
         WHERE e.message_id = 'fast-2'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(e2, s2);

    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_preserves_input_signal_order_despite_dedupe_sorting() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_order_fast", "ext_order_fast").await?;
    let ids = [
        "01900000-0000-7000-8000-0000000000c3",
        "01900000-0000-7000-8000-0000000000a1",
        "01900000-0000-7000-8000-0000000000b2",
    ];
    let mut tracks = Vec::new();
    for (n, id) in ids.iter().enumerate() {
        tracks.push(parse_track(
            "ext_order_fast",
            id,
            json!({"n": n, "order": "input"}),
        )?);
    }
    let refs: Vec<&ParsedCall> = tracks.iter().collect();
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &refs).await?,
        Some(3)
    );
    let ordered_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT event_id FROM journeys.journey_signals \
         WHERE user_id = 'usr_order_fast' ORDER BY signal_id",
    )
    .fetch_all(&db.pool)
    .await?;
    let expected: Vec<Uuid> = ids
        .iter()
        .map(|id| Uuid::parse_str(id))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(ordered_ids, expected);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_replay_and_intra_chunk_duplicates_roll_back_for_original_path() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_dup_fast", "ext_dup_fast").await?;

    let first = parse_track("ext_dup_fast", "dup-fast-1", json!({"sku": "A"}))?;
    let first_ref: [&ParsedCall; 1] = [&first];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &first_ref).await?,
        Some(1)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    let last_seen_before: DateTime<Utc> = sqlx::query_scalar(
        "SELECT last_seen_at FROM identity.profiles WHERE user_id = 'usr_dup_fast'",
    )
    .fetch_one(&db.pool)
    .await?;

    let replay_new = parse_track("ext_dup_fast", "dup-fast-2", json!({"sku": "B"}))?;
    let mixed: [&ParsedCall; 2] = [&first, &replay_new];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &mixed).await?,
        None,
        "DB duplicate must fall back and roll back the new dedupe row"
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM segments.segment_dirty_users",
        )
        .await?,
        1
    );
    let last_seen_after: DateTime<Utc> = sqlx::query_scalar(
        "SELECT last_seen_at FROM identity.profiles WHERE user_id = 'usr_dup_fast'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(last_seen_after, last_seen_before);

    let intra_a = parse_track("ext_dup_fast", "dup-fast-3", json!({"sku": "C"}))?;
    let intra_b = parse_track("ext_dup_fast", "dup-fast-3", json!({"sku": "C2"}))?;
    let intra: [&ParsedCall; 2] = [&intra_a, &intra_b];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &intra).await?,
        None,
        "intra-chunk duplicate must fall back cleanly"
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        1
    );

    let raw = vec![
        raw_track(
            "ext_dup_fast",
            "dup-fast-1",
            "cart_item_added",
            json!({"sku": "A"}),
        ),
        raw_track(
            "ext_dup_fast",
            "dup-fast-2",
            "cart_item_added",
            json!({"sku": "B"}),
        ),
        raw_track(
            "ext_dup_fast",
            "dup-fast-3",
            "cart_item_added",
            json!({"sku": "C"}),
        ),
        raw_track(
            "ext_dup_fast",
            "dup-fast-3",
            "cart_item_added",
            json!({"sku": "C2"}),
        ),
    ];
    let out = ingest_batch(&db.pool, &keys, &raw).await?;
    assert_eq!(
        (out.received, out.accepted, out.duplicates, out.rejected),
        (4, 2, 2, 0)
    );
    assert_eq!(out.errors.len(), 2);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        3
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
        3
    );

    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_signal_conflict_rolls_back_speculative_writes() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_sig_fast", "ext_sig_fast").await?;
    let old = "2000-01-01T00:00:00Z";
    sqlx::query(
        "UPDATE identity.profiles SET last_seen_at = $1::timestamptz, \
         updated_at = $1::timestamptz WHERE user_id = 'usr_sig_fast'",
    )
    .bind(old)
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "UPDATE identity.identifiers SET last_seen_at = $1::timestamptz, \
         updated_at = $1::timestamptz WHERE identifier_type = 'external_id' \
         AND value = 'ext_sig_fast'",
    )
    .bind(old)
    .execute(&db.pool)
    .await?;

    let event_id = Uuid::parse_str("01900000-0000-7000-8000-000000000001")?;
    let mid = event_id.to_string();
    sqlx::query(
        "INSERT INTO journeys.journey_signals \
           (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at, payload) \
         VALUES ('event', $1, $2, 'cart_item_added', 'usr_sig_fast', clock_timestamp(), '{}'::jsonb)",
    )
    .bind(format!("event:{event_id}"))
    .bind(event_id)
    .execute(&db.pool)
    .await?;

    let track = parse_track("ext_sig_fast", &mid, json!({"sku": "S"}))?;
    let refs: [&ParsedCall; 1] = [&track];
    assert_eq!(try_fast_ingest_chunk(&db.pool, &keys, &refs).await?, None);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        0
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        0
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
        1
    );
    let untouched: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM identity.profiles \
         WHERE user_id = 'usr_sig_fast' AND last_seen_at = $1::timestamptz",
    )
    .bind(old)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(untouched, 1);

    let raw = vec![raw_track(
        "ext_sig_fast",
        &mid,
        "cart_item_added",
        json!({"sku": "S"}),
    )];
    let out = ingest_batch(&db.pool, &keys, &raw).await?;
    assert_eq!(
        (out.received, out.accepted, out.duplicates, out.rejected),
        (1, 1, 0, 0)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
        1
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_falls_back_for_mixed_unknown_nested_pii_and_inactive_profiles() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_mix_a", "ext_mix_a").await?;

    let track = parse_track("ext_mix_a", "mix-track-1", json!({"sku": "M"}))?;
    let identify_raw = json!({
        "type": "identify",
        "userId": "ext_mix_a",
        "messageId": "mix-identify-1",
        "traits": {"country": "TR"}
    });
    let identify = parse_raw(&identify_raw)?;
    let mixed: [&ParsedCall; 2] = [&track, &identify];
    assert_eq!(try_fast_ingest_chunk(&db.pool, &keys, &mixed).await?, None);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        0
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        0
    );

    let mixed_items = vec![
        raw_track(
            "ext_mix_a",
            "mix-track-1",
            "cart_item_added",
            json!({"sku": "M"}),
        ),
        identify_raw,
    ];
    let mixed_out = ingest_batch(&db.pool, &keys, &mixed_items).await?;
    assert_eq!(
        (mixed_out.accepted, mixed_out.duplicates, mixed_out.rejected),
        (2, 0, 0)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    let country: String = sqlx::query_scalar(
        "SELECT attributes->>'country' FROM identity.profiles WHERE user_id = 'usr_mix_a'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(country, "TR");

    let unknown = parse_track("ext_unknown_fast", "unknown-1", json!({"sku": "U"}))?;
    let unknown_ref: [&ParsedCall; 1] = [&unknown];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &unknown_ref).await?,
        None
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM identity.profiles").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        2,
        "unknown-owner fallback must roll back its speculative dedupe row"
    );
    let unknown_raw = vec![raw_track(
        "ext_unknown_fast",
        "unknown-1",
        "cart_item_added",
        json!({"sku": "U"}),
    )];
    let unknown_out = ingest_batch(&db.pool, &keys, &unknown_raw).await?;
    assert_eq!(unknown_out.accepted, 1);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM identity.profiles").await?,
        2
    );
    let created: i64 =
        sqlx::query_scalar("SELECT count(*) FROM identity.profiles WHERE user_id <> 'usr_mix_a'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(created, 1);

    let nested_props = json!({
        "sku": "P",
        "buyer": {"email": "nested-fast-secret@example.org", "tier": "gold"},
        "labels": [{"phone": "+15550100", "kind": "mobile"}]
    });
    let nested = parse_track("ext_mix_a", "nested-1", nested_props)?;
    let nested_ref: [&ParsedCall; 1] = [&nested];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &nested_ref).await?,
        None
    );
    let nested_raw = vec![raw_track(
        "ext_mix_a",
        "nested-1",
        "cart_item_added",
        json!({
            "sku": "P",
            "buyer": {"email": "nested-fast-secret@example.org", "tier": "gold"},
            "labels": [{"phone": "+15550100", "kind": "mobile"}]
        }),
    )];
    let nested_out = ingest_batch(&db.pool, &keys, &nested_raw).await?;
    assert_eq!(nested_out.accepted, 1);
    let leaked = count(
        &db.pool,
        "SELECT count(*) FROM events.events WHERE properties::text LIKE '%nested-fast-secret%' \
         OR properties::text LIKE '%15550100%'",
    )
    .await?;
    assert_eq!(leaked, 0);
    let leaked_signal = count(
        &db.pool,
        "SELECT count(*) FROM journeys.journey_signals WHERE payload::text LIKE '%nested-fast-secret%' \
         OR payload::text LIKE '%15550100%'",
    )
    .await?;
    assert_eq!(leaked_signal, 0);
    let cleaned: Value =
        sqlx::query_scalar("SELECT properties FROM events.events WHERE message_id = 'nested-1'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(
        cleaned,
        json!({"sku": "P", "buyer": {"tier": "gold"}, "labels": [{"kind": "mobile"}]})
    );

    seed_profile(&db.pool, "usr_erased_fast", "ext_erased_fast").await?;
    sqlx::query(
        "UPDATE identity.profiles SET status = 'erased', erased_at = clock_timestamp() \
         WHERE user_id = 'usr_erased_fast'",
    )
    .execute(&db.pool)
    .await?;
    let erased = parse_track("ext_erased_fast", "erased-1", json!({"sku": "E"}))?;
    let erased_ref: [&ParsedCall; 1] = [&erased];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &erased_ref).await?,
        None,
        "inactive/erased owner must fall back"
    );
    let erased_raw = vec![raw_track(
        "ext_erased_fast",
        "erased-1",
        "cart_item_added",
        json!({"sku": "E"}),
    )];
    let erased_out = ingest_batch(&db.pool, &keys, &erased_raw).await?;
    assert_eq!(erased_out.accepted, 1);
    let event_user: String =
        sqlx::query_scalar("SELECT user_id FROM events.events WHERE message_id = 'erased-1'")
            .fetch_one(&db.pool)
            .await?;
    assert_ne!(event_user, "usr_erased_fast");

    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_falls_back_for_strict_schema_quarantine_and_corrected_resubmission() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_strict_fast", "ext_strict_fast").await?;
    add_strict_order_schema(&db.pool).await?;

    let valid_raw = raw_track(
        "ext_strict_fast",
        "strict-valid-1",
        "order_completed",
        json!({"order_id": "o_1"}),
    );
    let valid = parse_raw(&valid_raw)?;
    let valid_ref: [&ParsedCall; 1] = [&valid];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &valid_ref).await?,
        None,
        "active strict schema must disable the fast path"
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        0
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        0
    );

    let invalid_raw = raw_track(
        "ext_strict_fast",
        "strict-bad-1",
        "order_completed",
        json!({
            "order_id": 42,
            "buyer": {"email": "strict-fast-secret@example.org", "tier": "gold"}
        }),
    );
    let batch_items = vec![invalid_raw, valid_raw];
    let out = ingest_batch(&db.pool, &keys, &batch_items).await?;
    assert_eq!(
        (out.received, out.accepted, out.duplicates, out.rejected),
        (2, 1, 0, 1)
    );
    assert_eq!(out.errors.len(), 1);
    assert_eq!(out.errors[0].code, "schema_violation");
    assert_eq!(out.errors[0].index, 0);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await?,
        1
    );
    let leaked = count(
        &db.pool,
        "SELECT count(*) FROM events.event_quarantine \
         WHERE payload_redacted::text LIKE '%strict-fast-secret%'",
    )
    .await?;
    assert_eq!(leaked, 0);
    let redacted = count(
        &db.pool,
        "SELECT count(*) FROM events.event_quarantine \
         WHERE payload_redacted::text LIKE '%[redacted]%' \
           AND payload_redacted::text LIKE '%gold%' \
           AND payload_redacted::text LIKE '%42%'",
    )
    .await?;
    assert_eq!(redacted, 1);

    let corrected = vec![raw_track(
        "ext_strict_fast",
        "strict-bad-1",
        "order_completed",
        json!({"order_id": "o_fixed"}),
    )];
    let corrected_out = ingest_batch(&db.pool, &keys, &corrected).await?;
    assert_eq!(
        (
            corrected_out.accepted,
            corrected_out.duplicates,
            corrected_out.rejected
        ),
        (1, 0, 0)
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        2
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await?,
        1
    );

    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_falls_back_for_active_connector_flow_and_preserves_fanout() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_flow_fast", "ext_flow_fast").await?;
    let flow_id = add_active_flow(&db.pool, json!({"event_types": ["cart_item_added"]})).await?;

    let track = parse_track("ext_flow_fast", "flow-1", json!({"sku": "F"}))?;
    let refs: [&ParsedCall; 1] = [&track];
    assert_eq!(try_fast_ingest_chunk(&db.pool, &keys, &refs).await?, None);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        0
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM delivery.connector_deliveries"
        )
        .await?,
        0
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        0,
        "flow fallback must roll back its speculative dedupe row"
    );

    let raw = vec![raw_track(
        "ext_flow_fast",
        "flow-1",
        "cart_item_added",
        json!({"sku": "F"}),
    )];
    let out = ingest_batch(&db.pool, &keys, &raw).await?;
    assert_eq!((out.accepted, out.duplicates, out.rejected), (1, 0, 0));
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        1
    );
    let deliveries: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.connector_deliveries \
         WHERE flow_id = $1 AND subject_id = 'usr_flow_fast'",
    )
    .bind(flow_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(deliveries, 1);
    let jobs = count(
        &db.pool,
        "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver'",
    )
    .await?;
    assert_eq!(jobs, 1);

    sqlx::query("UPDATE delivery.connector_flows SET status = 'paused' WHERE flow_id = $1")
        .bind(flow_id)
        .execute(&db.pool)
        .await?;
    let second = parse_track("ext_flow_fast", "flow-2", json!({"sku": "F2"}))?;
    let second_refs: [&ParsedCall; 1] = [&second];
    assert_eq!(
        try_fast_ingest_chunk(&db.pool, &keys, &second_refs).await?,
        Some(1),
        "paused flow must not block the fast path"
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT count(*) FROM delivery.connector_deliveries"
        )
        .await?,
        1
    );

    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_chunk_boundary_and_invalid_items_keep_original_chunking() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_chunk_a", "ext_chunk_a").await?;
    seed_profile(&db.pool, "usr_chunk_b", "ext_chunk_b").await?;

    let mut items = Vec::new();
    for i in 0..250 {
        let ext = if i % 2 == 0 {
            "ext_chunk_a"
        } else {
            "ext_chunk_b"
        };
        items.push(raw_track(
            ext,
            &format!("chunk-{i}"),
            "cart_item_added",
            json!({"n": i}),
        ));
    }
    items.push(json!({"type": "track", "event": "cart_item_added", "messageId": "chunk-invalid"}));
    for i in 250..252 {
        let ext = if i % 2 == 0 {
            "ext_chunk_a"
        } else {
            "ext_chunk_b"
        };
        items.push(raw_track(
            ext,
            &format!("chunk-{i}"),
            "cart_item_added",
            json!({"n": i}),
        ));
    }
    let out = ingest_batch(&db.pool, &keys, &items).await?;
    assert_eq!(
        (out.received, out.accepted, out.duplicates, out.rejected),
        (253, 252, 0, 1)
    );
    assert_eq!(out.errors.len(), 1);
    assert_eq!(out.errors[0].index, 250);
    assert_eq!(out.errors[0].code, "missing_identity");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        252
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
        252
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        252
    );

    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn fast_track_concurrent_batches_and_replays_are_safe() -> BoxErr {
    let db = fresh_db().await?;
    let keys = test_keys(&db.pool);
    seed_profile(&db.pool, "usr_race_a", "ext_race_a").await?;
    seed_profile(&db.pool, "usr_race_b", "ext_race_b").await?;

    let a1 = parse_track("ext_race_a", "race-a1", json!({"sku": "A1"}))?;
    let b1 = parse_track("ext_race_b", "race-b1", json!({"sku": "B1"}))?;
    let b2 = parse_track("ext_race_b", "race-b2", json!({"sku": "B2"}))?;
    let a2 = parse_track("ext_race_a", "race-a2", json!({"sku": "A2"}))?;
    let first_batch: [&ParsedCall; 2] = [&a1, &b1];
    let second_batch: [&ParsedCall; 2] = [&b2, &a2];
    let (first_res, second_res) = tokio::join!(
        try_fast_ingest_chunk(&db.pool, &keys, &first_batch),
        try_fast_ingest_chunk(&db.pool, &keys, &second_batch),
    );
    assert_eq!(first_res?, Some(2));
    assert_eq!(second_res?, Some(2));
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        4
    );

    let single_raw = raw_track(
        "ext_race_a",
        "race-single",
        "cart_item_added",
        json!({"sku": "single"}),
    );
    let fast_single = parse_track("ext_race_a", "race-fast-3", json!({"sku": "fast3"}))?;
    let fast_ref: [&ParsedCall; 1] = [&fast_single];
    let (fast_res, single_res) = tokio::join!(
        try_fast_ingest_chunk(&db.pool, &keys, &fast_ref),
        ingest_single(&db.pool, &keys, CallType::Track, &single_raw),
    );
    assert_eq!(fast_res?, Some(1));
    let ack = single_res?;
    assert!(ack.accepted);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        6
    );

    let replay_items: Vec<Value> = (0..8)
        .map(|i| {
            raw_track(
                if i % 2 == 0 {
                    "ext_race_a"
                } else {
                    "ext_race_b"
                },
                &format!("race-replay-{i}"),
                "cart_item_added",
                json!({"n": i}),
            )
        })
        .collect();
    let pool1 = db.pool.clone();
    let pool2 = db.pool.clone();
    let keys1 = keys.clone();
    let keys2 = keys.clone();
    let items1 = replay_items.clone();
    let items2 = replay_items;
    let (r1, r2) = tokio::join!(
        ingest_batch(&pool1, &keys1, &items1),
        ingest_batch(&pool2, &keys2, &items2),
    );
    let r1 = r1?;
    let r2 = r2?;
    assert_eq!(r1.received, 8);
    assert_eq!(r2.received, 8);
    assert_eq!(r1.accepted + r2.accepted, 8);
    assert_eq!(r1.duplicates + r2.duplicates, 8);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        14
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        14
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
        14
    );

    let uuid_a = "01900000-0000-7000-8000-0000000000aa";
    let uuid_b = "01900000-0000-7000-8000-0000000000bb";
    let first_spelling = vec![
        raw_track(
            "ext_race_a",
            &uuid_a.to_uppercase(),
            "cart_item_added",
            json!({"n": "a"}),
        ),
        raw_track("ext_race_a", uuid_b, "cart_item_added", json!({"n": "b"})),
    ];
    let second_spelling = vec![
        raw_track("ext_race_a", uuid_b, "cart_item_added", json!({"n": "b2"})),
        raw_track(
            "ext_race_a",
            &uuid_a.to_lowercase(),
            "cart_item_added",
            json!({"n": "a2"}),
        ),
    ];
    let pool3 = db.pool.clone();
    let pool4 = db.pool.clone();
    let keys3 = keys.clone();
    let keys4 = keys.clone();
    let (s1, s2) = tokio::join!(
        ingest_batch(&pool3, &keys3, &first_spelling),
        ingest_batch(&pool4, &keys4, &second_spelling),
    );
    let s1 = s1?;
    let s2 = s2?;
    assert_eq!(s1.received, 2);
    assert_eq!(s2.received, 2);
    assert_eq!(s1.accepted + s2.accepted, 2);
    assert_eq!(s1.duplicates + s2.duplicates, 2);
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.events").await?,
        16
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
        16
    );

    db.teardown().await?;
    Ok(())
}
