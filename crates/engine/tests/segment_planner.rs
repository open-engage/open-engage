#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! SEG-001 planned evaluation contract: flag gating, predicate semantics
//! parity with legacy `eval_rule`, differential oracle over the frozen rule
//! corpus, propositional/merge/expiry properties, bounded preview parity,
//! planned dirty ticks/reconcile/capture, and epoch fencing.

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Duration, Utc};
use open_engage_contracts::Config;
use open_engage_domain::{LogicalPlan, RuleAst, RuleCompiler};
use open_engage_engine::identity::IdentityKeys;
use open_engage_engine::segments::{
    self, collect_event_preds, eval_rule, evaluator_mode_from, EvaluatorMode,
};
use open_engage_engine::EngineError;
use open_engage_storage::segments as store;
use open_engage_testkit::parity::{frozen_corpus, DifferentialOracle, ParityCase};
use open_engage_testkit::TestDb;
use serde_json::{json, Map, Value};
use sqlx::PgPool;
use uuid::Uuid;

fn cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7; 32],
        pii_hash_key: vec![9; 32],
        kdl_dsn: None,
        export_dir: std::env::temp_dir()
            .join(format!("oe-seg-plan-test-{}", Uuid::now_v7()))
            .to_string_lossy()
            .to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

fn keys(pool: &PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3; 32],
        master_key: vec![7; 32],
        kdl: pool.clone(),
    }
}

async fn seed_profile<'e, E>(exec: E, user: &str, attrs: Value)
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(attrs)
    .execute(exec)
    .await
    .unwrap();
}

async fn seed_raw_profile(pool: &PgPool, user: &str, raw: &str) {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2::jsonb) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(raw)
    .execute(pool)
    .await
    .unwrap();
}

async fn seed_profile_contacts(
    pool: &PgPool,
    user: &str,
    attrs: Value,
    email_hash: Option<Vec<u8>>,
    phone_hash: Option<Vec<u8>>,
) {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes, email_hash, phone_hash) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes, \
           email_hash = EXCLUDED.email_hash, phone_hash = EXCLUDED.phone_hash",
    )
    .bind(user)
    .bind(attrs)
    .bind(email_hash)
    .bind(phone_hash)
    .execute(pool)
    .await
    .unwrap();
}

async fn seed_event<'e, E>(exec: E, user: &str, ty: &str, occurred_at: DateTime<Utc>) -> Uuid
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    seed_event_with_properties(exec, user, ty, occurred_at, json!({})).await
}

async fn seed_event_with_properties<'e, E>(
    exec: E,
    user: &str,
    ty: &str,
    occurred_at: DateTime<Utc>,
    properties: Value,
) -> Uuid
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let event_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user)
    .bind(ty)
    .bind(properties)
    .execute(exec)
    .await
    .unwrap();
    event_id
}

async fn seed_event_with_raw_properties(
    pool: &PgPool,
    user: &str,
    ty: &str,
    occurred_at: DateTime<Utc>,
    raw: &str,
) -> Uuid {
    let event_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
         VALUES ($1, $2, $3, $4, $5::jsonb)",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user)
    .bind(ty)
    .bind(raw)
    .execute(pool)
    .await
    .unwrap();
    event_id
}

async fn seed_consent(
    pool: &PgPool,
    user: &str,
    channel: &str,
    purpose: &str,
    status: &str,
    occurred_at: DateTime<Utc>,
) {
    sqlx::query(
        "INSERT INTO identity.consents (user_id, channel, purpose, status, source, occurred_at) \
         VALUES ($1, $2, $3, $4, 'api', $5)",
    )
    .bind(user)
    .bind(channel)
    .bind(purpose)
    .bind(status)
    .bind(occurred_at)
    .execute(pool)
    .await
    .unwrap();
}

async fn members(pool: &PgPool, seg: Uuid) -> Vec<String> {
    store::member_ids(pool, seg).await.unwrap()
}

async fn eval_mode(pool: &PgPool, user: &str, rule: &Value, mode: EvaluatorMode) -> bool {
    segments::evaluate_profile_with_mode(pool, user, rule, mode)
        .await
        .unwrap()
}

fn strip_duration(mut value: Value) -> Value {
    if let Some(obj) = value.as_object_mut() {
        obj.remove("duration_ms");
    }
    value
}

#[test]
fn planner_flag_parses_strict_truthy_values_and_defaults_to_legacy() {
    let mode = |value: Option<&str>| {
        evaluator_mode_from(|key| {
            if key == "OPENENGAGE_SEGMENT_PLANNER" {
                value.map(str::to_string)
            } else {
                None
            }
        })
    };
    assert_eq!(mode(None), EvaluatorMode::Legacy);
    for truthy in ["1", "true", "TRUE", " yes ", "On", "YES"] {
        assert_eq!(mode(Some(truthy)), EvaluatorMode::Planned, "{truthy:?}");
    }
    for falsy in ["", " ", "0", "false", "no", "off", "enabled", "2", "truee"] {
        assert_eq!(mode(Some(falsy)), EvaluatorMode::Legacy, "{falsy:?}");
    }
}

#[tokio::test]
async fn planned_attribute_and_consent_semantics_match_legacy() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let base = "usr_sem";
    let users = [
        format!("{base}_1"),
        format!("{base}_2"),
        format!("{base}_3"),
        format!("{base}_4"),
    ];
    seed_profile(
        pool,
        &users[0],
        json!({
            "plan":"gold","score":10,"level":1,"phone":"+1555",
            "email":"a@example.com","tags":["new","vip"],"nums":[1,2],
            "nested":{"tier":"gold"},"flag":true,"none":null
        }),
    )
    .await;
    seed_profile(
        pool,
        &users[1],
        json!({
            "plan":"free","score":"11","level":1.0,"phone":null,
            "email":"b@example.com","tags":["new"],"nums":[],
            "nested":{},"flag":false
        }),
    )
    .await;
    seed_profile(pool, &users[2], json!({})).await;
    seed_profile(
        pool,
        &users[3],
        json!({
            "plan":"silver","score":9.5,"level":2,"email":"",
            "tags":[],"nums":[2,3],"nested":{"tier":"silver"},"flag":true
        }),
    )
    .await;

    let now = Utc::now();
    // Latest occurrence wins for consents.
    seed_consent(
        pool,
        &users[0],
        "email",
        "marketing",
        "denied",
        now - Duration::hours(2),
    )
    .await;
    seed_consent(
        pool,
        &users[0],
        "email",
        "marketing",
        "granted",
        now - Duration::hours(1),
    )
    .await;
    seed_consent(pool, &users[1], "email", "marketing", "denied", now).await;
    seed_consent(pool, &users[3], "sms", "marketing", "granted", now).await;
    seed_consent(pool, &users[3], "email", "marketing", "revoked", now).await;

    let attr = |a: &str, op: &str, value: Value| json!({"type":"attribute","attribute":a,"op":op,"value":value});
    let consent = |channel: &str, status: &str| json!({"type":"consent","channel":channel,"purpose":"marketing","status":status});
    let cases: Vec<(Value, Vec<usize>)> = vec![
        (attr("plan", "eq", json!("gold")), vec![0]),
        (attr("plan", "eq", json!("silver")), vec![3]),
        (attr("plan", "eq", json!("platinum")), vec![]),
        (attr("none", "eq", Value::Null), vec![0, 1, 2, 3]),
        (attr("phone", "eq", Value::Null), vec![1, 2, 3]),
        (attr("nested.tier", "eq", json!("gold")), vec![0]),
        (attr("nested.tier", "eq", json!("silver")), vec![3]),
        (attr("score", "eq", json!(10)), vec![0]),
        (attr("level", "eq", json!(1)), vec![0]),
        (attr("flag", "eq", json!(true)), vec![0, 3]),
        (attr("plan", "neq", json!("free")), vec![0, 3]),
        (attr("plan", "neq", Value::Null), vec![0, 1, 3]),
        (attr("none", "neq", Value::Null), vec![]),
        (attr("plan", "in", json!(["gold", "silver"])), vec![0, 3]),
        (attr("level", "in", json!([1, 2])), vec![0, 3]),
        (attr("score", "gt", json!(10)), vec![]),
        (attr("score", "gte", json!(10)), vec![0]),
        (attr("score", "lt", json!(10)), vec![3]),
        (attr("score", "lte", json!(9.5)), vec![3]),
        (attr("score", "gt", json!(9)), vec![0, 3]),
        (attr("level", "gte", json!(1.0)), vec![0, 1, 3]),
        (attr("phone", "exists", json!(true)), vec![0]),
        (attr("phone", "exists", json!(false)), vec![1, 2, 3]),
        (attr("none", "exists", json!(true)), vec![]),
        (attr("none", "exists", json!(false)), vec![0, 1, 2, 3]),
        (attr("nested.tier", "exists", json!(true)), vec![0, 3]),
        (attr("email", "contains", json!("@example.com")), vec![0, 1]),
        (attr("tags", "contains", json!("vip")), vec![0]),
        (attr("tags", "contains", json!("new")), vec![0, 1]),
        (attr("nums", "contains", json!(2)), vec![0, 3]),
        (attr("email", "contains", json!("")), vec![0, 1, 3]),
        (consent("email", "granted"), vec![0]),
        (consent("email", "denied"), vec![1]),
        (consent("email", "revoked"), vec![3]),
        (consent("sms", "granted"), vec![3]),
        (consent("webhook", "granted"), vec![]),
        (
            json!({"type":"not","child":attr("plan","eq",json!("gold"))}),
            vec![1, 2, 3],
        ),
        (
            json!({"type":"not","child":attr("phone","exists",json!(true))}),
            vec![1, 2, 3],
        ),
        (
            json!({"type":"not","child":consent("email","granted")}),
            vec![1, 2, 3],
        ),
        (
            json!({"type":"and","children":[
                attr("plan","eq",json!("gold")),
                json!({"type":"or","children":[
                    consent("email","granted"),
                    attr("nested.tier","eq",json!("gold"))
                ]})
            ]}),
            vec![0],
        ),
    ];
    for (idx, (rule, expected_users)) in cases.iter().enumerate() {
        let expected: Vec<usize> = expected_users.clone();
        for (user_idx, user) in users.iter().enumerate() {
            let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
            let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
            assert_eq!(legacy, planned, "rule {idx} user {user} diverged: {rule}");
            assert_eq!(
                planned,
                expected.contains(&user_idx),
                "rule {idx} user {user} wrong match: {rule}"
            );
        }
    }
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_event_counts_filters_windows_merges_and_duplicates_match_legacy() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let now = Utc::now();
    let u1 = "usr_evt_01";
    let u2 = "usr_evt_02";
    let u2_child = "usr_evt_03";
    let u2_grandchild = "usr_evt_04";
    let u3 = "usr_evt_05";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"US"})).await;
    seed_profile(pool, u2_child, json!({})).await;
    seed_profile(pool, u2_grandchild, json!({})).await;
    seed_profile(pool, u3, json!({})).await;

    // u1: two matching events with distinct event ids and duplicate event id rows.
    let shared_event_id = Uuid::now_v7();
    for idx in 0..2 {
        let occurred = now - Duration::hours(2) - Duration::seconds(idx);
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
             VALUES ($1, $2, $3, 'order_paid', $4)",
        )
        .bind(occurred)
        .bind(shared_event_id)
        .bind(u1)
        .bind(json!({"country":"TR","amount":10,"tier":"gold"}))
        .execute(pool)
        .await
        .unwrap();
    }
    seed_event_with_properties(
        pool,
        u1,
        "order_paid",
        now - Duration::hours(3),
        json!({"country":"US","amount":3}),
    )
    .await;
    // Out-of-window and future events must not count.
    seed_event_with_properties(
        pool,
        u1,
        "order_paid",
        now - Duration::days(31),
        json!({"country":"TR","amount":10}),
    )
    .await;
    seed_event_with_properties(
        pool,
        u1,
        "order_paid",
        now + Duration::hours(1),
        json!({"country":"TR","amount":10}),
    )
    .await;

    // u2 merged tree: grandchild -> child -> u2. Only u2 is active.
    seed_event_with_properties(
        pool,
        u2,
        "order_paid",
        now - Duration::hours(2),
        json!({"country":"TR","amount":10}),
    )
    .await;
    seed_event_with_properties(
        pool,
        u2_child,
        "order_paid",
        now - Duration::hours(3),
        json!({"country":"TR","amount":12}),
    )
    .await;
    seed_event_with_properties(
        pool,
        u2_grandchild,
        "order_paid",
        now - Duration::hours(4),
        json!({"country":"TR","amount":100}),
    )
    .await;
    sqlx::query("UPDATE identity.profiles SET status='merged', merged_into=$2 WHERE user_id=$1")
        .bind(u2_child)
        .bind(u2)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE identity.profiles SET status='merged', merged_into=$2 WHERE user_id=$1")
        .bind(u2_grandchild)
        .bind(u2_child)
        .execute(pool)
        .await
        .unwrap();

    let event_rule = |mut pred: Value| {
        pred.as_object_mut()
            .unwrap()
            .insert("type".to_string(), json!("event"));
        pred
    };
    let with_filters = |filters: Value| {
        json!({
            "type":"event","event":"order_paid","window":"P30D","op":"gte","count":2,
            "filters":filters
        })
    };
    let rules: Vec<Value> = vec![
        with_filters(json!([{"property":"country","op":"eq","value":"TR"}])),
        with_filters(json!([{"property":"amount","op":"gte","value":10}])),
        with_filters(json!([
            {"property":"country","op":"eq","value":"TR"},
            {"property":"amount","op":"lt","value":20}
        ])),
        json!({"type":"event","event":"order_paid","window":"P30D","op":"gte","count":2,
               "filters":[{"property":"country","op":"neq","value":"US"}]}),
        json!({"type":"event","event":"order_paid","window":"P30D","op":"gte","count":2,
               "filters":[{"property":"tier","op":"exists","value":true}]}),
        json!({"type":"event","event":"order_paid","window":"P30D","op":"gte","count":1,
               "filters":[{"property":"tier","op":"exists","value":false}]}),
        json!({"type":"event","event":"order_paid","window":"P30D","op":"lte","count":0}),
        json!({"type":"event","event":"order_paid","window":"P30D","op":"eq","count":3}),
        json!({"type":"event","event":"order_paid","window":"P30D","op":"gte","count":3}),
        event_rule(json!({"event":"order_paid","window":"P30D","op":"gte","count":2})),
        json!({"type":"and","children":[
            {"type":"event","event":"order_paid","window":"P30D","op":"gte","count":2,
             "filters":[{"property":"country","op":"eq","value":"TR"}]},
            {"type":"not","child":{
                "type":"event","event":"order_paid","window":"P30D","op":"gte","count":3,
                "filters":[{"property":"country","op":"eq","value":"TR"}]}}
        ]}),
    ];
    for (idx, rule) in rules.iter().enumerate() {
        for user in [u1, u2, u2_child, u2_grandchild, u3] {
            let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
            let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
            assert_eq!(legacy, planned, "rule {idx} user {user} diverged: {rule}");
        }
    }
    // Explicit expectations for merge/duplicate/window semantics.
    let tr_rule = &rules[0];
    assert!(eval_mode(pool, u1, tr_rule, EvaluatorMode::Planned).await);
    assert!(eval_mode(pool, u2, tr_rule, EvaluatorMode::Planned).await);
    assert!(!eval_mode(pool, u2_child, tr_rule, EvaluatorMode::Planned).await);
    assert!(!eval_mode(pool, u2_grandchild, tr_rule, EvaluatorMode::Planned).await);
    assert!(!eval_mode(pool, u3, tr_rule, EvaluatorMode::Planned).await);
    // The duplicate event_id rows still count as two occurrences; future/old excluded.
    assert!(eval_mode(pool, u1, &rules[8], EvaluatorMode::Planned).await);
    assert!(eval_mode(pool, u1, &rules[9], EvaluatorMode::Planned).await);
    assert!(eval_mode(pool, u2, &rules[8], EvaluatorMode::Planned).await);
    assert!(eval_mode(pool, u3, &rules[6], EvaluatorMode::Planned).await);
    db.teardown().await.unwrap();
}

fn insert_nested_path(map: &mut Map<String, Value>, parts: &[&str], value: Value) {
    if let Some((last, rest)) = parts.split_last() {
        if rest.is_empty() {
            map.insert((*last).to_string(), value);
            return;
        }
        let entry = map
            .entry((*last).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(child) = entry {
            insert_nested_path(child, rest, value);
        }
    }
}

fn properties_from_filters(filters: &[Value]) -> Value {
    let mut map = Map::new();
    for filter in filters {
        if filter.get("op").and_then(Value::as_str) != Some("eq") {
            continue;
        }
        let Some(property) = filter.get("property").and_then(Value::as_str) else {
            continue;
        };
        let value = filter.get("value").cloned().unwrap_or(Value::Null);
        let parts: Vec<&str> = property.split('.').collect();
        insert_nested_path(&mut map, &parts, value);
    }
    Value::Object(map)
}

async fn seed_eval_case_profile(pool: &PgPool, user: &str, input: &Value) {
    let attrs = match input.get("attrs") {
        Some(Value::Object(_)) => input.get("attrs").cloned().unwrap_or_else(|| json!({})),
        _ => json!({}),
    };
    seed_profile(pool, user, attrs).await;
    let now = Utc::now();
    if let Some(entries) = input.get("counts").and_then(Value::as_array) {
        for entry in entries {
            let event = entry
                .get("event")
                .and_then(Value::as_str)
                .unwrap_or("order_paid");
            let count = entry.get("count").and_then(Value::as_i64).unwrap_or(0);
            let filters = entry
                .get("filters")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let properties = properties_from_filters(&filters);
            for i in 0..count.max(0) {
                seed_event_with_properties(
                    pool,
                    user,
                    event,
                    now - Duration::hours(1) - Duration::seconds(i),
                    properties.clone(),
                )
                .await;
            }
        }
    }
    if let Some(entries) = input.get("consents").and_then(Value::as_array) {
        for entry in entries {
            if let Some(status) = entry.get("status").and_then(Value::as_str) {
                seed_consent(
                    pool,
                    user,
                    entry
                        .get("channel")
                        .and_then(Value::as_str)
                        .unwrap_or("email"),
                    entry
                        .get("purpose")
                        .and_then(Value::as_str)
                        .unwrap_or("marketing"),
                    status,
                    now,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn differential_oracle_matches_legacy_and_golden_on_rule_corpus() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let eval_cases: Vec<ParityCase> = frozen_corpus()
        .cases
        .into_iter()
        .filter(|case| case.id.starts_with("rule.events.eval."))
        .collect();
    let mut users: HashMap<String, String> = HashMap::new();
    for (idx, case) in eval_cases.iter().enumerate() {
        let user = format!("usr_oracle_{idx:03}");
        seed_eval_case_profile(pool, &user, &case.input).await;
        users.insert(case.id.clone(), user);
    }
    let mut valid = Vec::new();
    let mut invalid = Vec::new();
    for case in eval_cases {
        let rule = case.input.get("rule").cloned().unwrap_or(Value::Null);
        // Compat normalization accepts legacy `filters: null`, so classify by
        // the planned compile path rather than the strict RuleAst surface.
        if segments::explain_rule(&rule).is_ok() {
            valid.push(case);
        } else {
            invalid.push(case);
        }
    }
    assert_eq!(valid.len(), 34, "compat-valid eval corpus cases");
    let invalid_ids: BTreeSet<String> = invalid.iter().map(|c| c.id.clone()).collect();
    assert_eq!(
        invalid_ids,
        BTreeSet::from([
            "rule.events.eval.and_empty_false".to_string(),
            "rule.events.eval.non_object_false".to_string(),
            "rule.events.eval.not_missing_child".to_string(),
            "rule.events.eval.or_empty_false".to_string(),
            "rule.events.eval.unknown_type_false".to_string(),
        ])
    );
    let mut legacy_map: HashMap<String, Result<Value, String>> = HashMap::new();
    let mut planned_map: HashMap<String, Result<Value, String>> = HashMap::new();
    for case in &valid {
        let user = users.get(&case.id).unwrap();
        let rule = case.input.get("rule").cloned().unwrap_or(Value::Null);
        let legacy = segments::evaluate_profile_with_mode(pool, user, &rule, EvaluatorMode::Legacy)
            .await
            .map(|matched| json!({ "matched": matched }))
            .map_err(|error| error.to_string());
        let planned =
            segments::evaluate_profile_with_mode(pool, user, &rule, EvaluatorMode::Planned)
                .await
                .map(|matched| json!({ "matched": matched }))
                .map_err(|error| error.to_string());
        legacy_map.insert(case.id.clone(), legacy);
        planned_map.insert(case.id.clone(), planned);
    }
    let report = DifferentialOracle::new(&valid).compare(
        |case: &ParityCase| {
            legacy_map
                .get(&case.id)
                .cloned()
                .unwrap_or_else(|| Err(format!("missing legacy result for {}", case.id)))
        },
        |case: &ParityCase| {
            planned_map
                .get(&case.id)
                .cloned()
                .unwrap_or_else(|| Err(format!("missing planned result for {}", case.id)))
        },
    );
    report.assert_ok();
    assert_eq!(report.compared, valid.len());
    assert_eq!(report.passed, valid.len());

    for case in &invalid {
        let user = users.get(&case.id).unwrap();
        let rule = case.input.get("rule").cloned().unwrap_or(Value::Null);
        let golden = case
            .expected
            .get("matched")
            .and_then(Value::as_bool)
            .expect("golden matched bool");
        let legacy = segments::evaluate_profile_with_mode(pool, user, &rule, EvaluatorMode::Legacy)
            .await
            .unwrap();
        assert_eq!(
            legacy, golden,
            "legacy matches golden on invalid AST: {}",
            case.id
        );
        let error = segments::evaluate_profile_with_mode(pool, user, &rule, EvaluatorMode::Planned)
            .await
            .expect_err("planned malformed rule must return typed error");
        match error {
            EngineError::InvalidInput(message) => {
                assert!(
                    message.contains("segment_plan.invalid_rule"),
                    "missing typed code for {}: {message}",
                    case.id
                );
            }
            other => panic!("unexpected error kind for {}: {other}", case.id),
        }
    }

    // Validation/bounds failures from the frozen AST limits surface as typed errors.
    seed_profile(pool, "usr_oracle_bounds", json!({})).await;
    for bad in [
        json!({"type":"event","event":"x_y","window":"P91D","op":"gte","count":1}),
        json!({"type":"event","event":"x_y","window":"P7D","op":"gte","count":1000001}),
        json!({"type":"and","children":[]}),
        json!({"type":"not"}),
        json!({"type":"xor"}),
        json!({"type":"attribute","attribute":"plan","op":"bogus","value":"gold"}),
    ] {
        let error = segments::evaluate_profile_with_mode(
            pool,
            "usr_oracle_bounds",
            &bad,
            EvaluatorMode::Planned,
        )
        .await
        .expect_err("invalid rule must fail planned path");
        match error {
            EngineError::InvalidInput(message) => {
                assert!(message.contains("segment_plan.invalid_rule"), "{message}");
            }
            other => panic!("unexpected error kind: {other}"),
        }
    }
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn expanded_differential_oracle_covers_operators_edges_events_and_limits() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let users = [
        "usr_x_a", "usr_x_b", "usr_x_c", "usr_x_d", "usr_x_e", "usr_x_f", "usr_x_g", "usr_x_h",
    ];
    let [ua, ub, uc, ud, ue, uf, ug, uh] = users;
    let profiles = [
        (
            ua,
            r#"{"n":1,"f":1.0,"s":"1","b":true,"tags":["a","b",1],"nums":[1,2,3],"nested":{"tier":"gold","depth":{"x":2}},"none":null,"obj":{"k":"1"}}"#,
        ),
        (
            ub,
            r#"{"n":1.00,"f":1.00,"s":"1.0","b":false,"tags":["b",2],"nums":[1.00,2.0],"nested":{"tier":"silver"},"none":null,"obj":{"k":1}}"#,
        ),
        (
            uc,
            r#"{"n":1.0,"f":1.5,"s":"alpha","b":"true","tags":"ab","nums":[1.0],"nested":{"tier":null},"arr":[]}"#,
        ),
        (
            ud,
            r#"{"n":2,"f":2,"s":"alphabet","b":false,"tags":[null,"a"],"nums":[],"nested":{"tier":"gold"},"arr":[1,2]}"#,
        ),
        (
            ue,
            r#"{"n":"2","f":null,"s":null,"tags":null,"nums":[2,2],"nested":[],"obj":{"a":1}}"#,
        ),
        (uf, r#"{}"#),
        (
            ug,
            r#"{"n":-1.5,"f":0,"tags":["a","b"],"nums":[1,2,3],"nested":{"tier":"gold"},"obj":{"a":"1"}}"#,
        ),
        (
            uh,
            r#"{"n":10,"f":10.0,"s":"x","tags":["b"],"nums":[3],"nested":{"tier":"gold"},"arr":{"not":"array"}}"#,
        ),
    ];
    for (user, raw) in profiles {
        seed_raw_profile(pool, user, raw).await;
    }

    let now = Utc::now();
    // Duplicate event id rows both count; future and out-of-window rows do not.
    let shared_event_id = Uuid::now_v7();
    for offset in [2, 3] {
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type, properties) \
             VALUES ($1, $2, $3, 'order_paid', $4)",
        )
        .bind(now - Duration::hours(offset))
        .bind(shared_event_id)
        .bind(ua)
        .bind(json!({"amount":10,"country":"TR","tier":"gold"}))
        .execute(pool)
        .await
        .unwrap();
    }
    seed_event_with_properties(
        pool,
        ua,
        "order_paid",
        now - Duration::days(8),
        json!({"amount":5,"country":"US","tier":"gold"}),
    )
    .await;
    seed_event_with_properties(
        pool,
        ua,
        "order_paid",
        now - Duration::days(31),
        json!({"amount":10,"country":"TR","tier":"gold"}),
    )
    .await;
    seed_event_with_properties(
        pool,
        ua,
        "order_paid",
        now + Duration::hours(1),
        json!({"amount":10,"country":"TR","tier":"gold"}),
    )
    .await;
    seed_event_with_properties(
        pool,
        ua,
        "backdated",
        now - Duration::days(1),
        json!({"country":"TR"}),
    )
    .await;
    for minutes in [55, 65] {
        seed_event_with_properties(
            pool,
            ua,
            "window_probe",
            now - Duration::minutes(minutes),
            json!({"kind":"edge"}),
        )
        .await;
    }
    // Raw JSONB numeric scale on event properties shares SQL filter semantics.
    seed_event_with_raw_properties(
        pool,
        ub,
        "order_paid",
        now - Duration::hours(2),
        r#"{"amount":10.00,"country":"TR","tier":"silver"}"#,
    )
    .await;
    seed_event_with_properties(
        pool,
        ud,
        "order_paid",
        now - Duration::hours(1),
        json!({"amount":3,"country":"TR","tier":"gold"}),
    )
    .await;
    seed_event_with_properties(
        pool,
        ud,
        "filter_probe",
        now - Duration::minutes(30),
        json!({"p":"alpha","num":2,"flag":true,"none":null,"nested":{"v":5}}),
    )
    .await;
    seed_event_with_properties(
        pool,
        ug,
        "filter_probe",
        now - Duration::minutes(30),
        json!({"p":"beta","num":2.0,"flag":false}),
    )
    .await;
    seed_event_with_properties(
        pool,
        uh,
        "filter_probe",
        now - Duration::minutes(30),
        json!({"p":"","num":"2","flag":true}),
    )
    .await;
    // Merged subtree contributes events to the active root only.
    seed_profile(pool, "usr_x_m1", json!({})).await;
    seed_profile(pool, "usr_x_m2", json!({})).await;
    sqlx::query("UPDATE identity.profiles SET status='merged', merged_into=$2 WHERE user_id=$1")
        .bind("usr_x_m1")
        .bind(ua)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE identity.profiles SET status='merged', merged_into=$2 WHERE user_id=$1")
        .bind("usr_x_m2")
        .bind("usr_x_m1")
        .execute(pool)
        .await
        .unwrap();
    for (user, offset) in [("usr_x_m1", 4), ("usr_x_m2", 5)] {
        seed_event_with_properties(
            pool,
            user,
            "order_paid",
            now - Duration::hours(offset),
            json!({"amount":10,"country":"TR","tier":"gold"}),
        )
        .await;
    }

    // Latest occurrence wins per (channel, purpose).
    for (user, status, offset) in [(ua, "denied", 2), (ua, "granted", 1)] {
        seed_consent(
            pool,
            user,
            "email",
            "marketing",
            status,
            now - Duration::hours(offset),
        )
        .await;
    }
    for (user, channel, status, offset) in [
        (ub, "email", "revoked", 3),
        (ub, "email", "denied", 1),
        (ub, "sms", "granted", 1),
        (uc, "email", "revoked", 1),
        (uc, "sms", "granted", 2),
        (ud, "email", "granted", 1),
        (ud, "sms", "revoked", 1),
        (uf, "email", "granted", 2),
        (uf, "email", "denied", 1),
        (ug, "email", "granted", 1),
        (uh, "sms", "granted", 1),
    ] {
        seed_consent(
            pool,
            user,
            channel,
            "marketing",
            status,
            now - Duration::hours(offset),
        )
        .await;
    }

    let attr = |attribute: &str, op: &str, value: Value| -> Value {
        json!({"type":"attribute","attribute":attribute,"op":op,"value":value})
    };
    let event = |ty: &str, window: &str, op: &str, count: i64| -> Value {
        json!({"type":"event","event":ty,"window":window,"op":op,"count":count})
    };
    let event_filters = |ty: &str, window: &str, op: &str, count: i64, filters: Value| -> Value {
        json!({"type":"event","event":ty,"window":window,"op":op,"count":count,"filters":filters})
    };
    let consent = |channel: &str, status: &str| -> Value {
        json!({"type":"consent","channel":channel,"purpose":"marketing","status":status})
    };
    let in_100: Vec<Value> = (0..100).map(|n| json!(n)).collect();
    let mut and_children = vec![
        attr("n", "eq", json!(1)),
        attr("n", "in", json!([1, 2, 3])),
        attr("n", "gte", json!(1)),
        attr("n", "lte", json!(1)),
        attr("n", "gt", json!(0)),
        attr("n", "lt", json!(2)),
        attr("n", "neq", json!(2)),
        attr("n", "exists", json!(true)),
        attr("f", "eq", json!(1.0)),
        attr("f", "gte", json!(1.0)),
        attr("f", "lt", json!(1.5)),
        attr("s", "eq", json!("1")),
        attr("s", "contains", json!("1")),
        attr("b", "eq", json!(true)),
        attr("tags", "contains", json!("a")),
        attr("tags", "contains", json!("b")),
        attr("nums", "contains", json!(1)),
        attr("nested.tier", "eq", json!("gold")),
        attr("nested.depth.x", "eq", json!(2)),
        attr("none", "eq", Value::Null),
    ];
    assert_eq!(and_children.len(), 20);
    let and_20 = json!({"type":"and","children": std::mem::take(&mut and_children)});
    let mut or_children: Vec<Value> = (100..110).map(|n| attr("n", "eq", json!(n))).collect();
    or_children.extend([
        attr("n", "eq", json!(1)),
        attr("n", "eq", json!(1.0)),
        attr("n", "eq", json!(2)),
        attr("tags", "contains", json!("a")),
        attr("s", "contains", json!("ph")),
        attr("nested.tier", "eq", json!("gold")),
        consent("sms", "granted"),
        event("order_paid", "P7D", "gte", 4),
        attr("n", "eq", json!("2")),
        attr("n", "lt", json!(1)),
    ]);
    assert_eq!(or_children.len(), 20);
    let or_20 = json!({"type":"or","children": or_children});

    let specs: Vec<(&str, Value, Vec<&str>)> = vec![
        ("attr_eq_int1", attr("n", "eq", json!(1)), vec![ua]),
        ("attr_eq_float1", attr("n", "eq", json!(1.0)), vec![ub, uc]),
        (
            "attr_eq_string_alpha",
            attr("s", "eq", json!("alpha")),
            vec![uc],
        ),
        (
            "attr_eq_null_none",
            attr("none", "eq", Value::Null),
            users.to_vec(),
        ),
        (
            "attr_eq_missing_nonnull",
            attr("n", "eq", json!(2)),
            vec![ud],
        ),
        (
            "attr_eq_array_tags",
            attr("tags", "eq", json!(["a", "b", 1])),
            vec![ua],
        ),
        (
            "attr_eq_object_obj",
            attr("obj", "eq", json!({"a": 1})),
            vec![ue],
        ),
        (
            "attr_eq_object_nested_numeric_type",
            attr("obj", "eq", json!({"k": 1.0})),
            vec![],
        ),
        (
            "attr_eq_object_nested_string",
            attr("obj", "eq", json!({"k": "1"})),
            vec![ua],
        ),
        (
            "attr_eq_object_nested_other_key",
            attr("obj", "eq", json!({"a": "1"})),
            vec![ug],
        ),
        (
            "attr_neq_object_nested_numeric_type",
            attr("obj", "neq", json!({"k": 1})),
            vec![ua, ue, ug],
        ),
        (
            "attr_eq_array_nested_numeric_type",
            attr("nums", "eq", json!([1.0, 2.0, 3.0])),
            vec![],
        ),
        (
            "attr_eq_array_nested_float_scale",
            attr("nums", "eq", json!([1.0, 2.0])),
            vec![ub],
        ),
        (
            "attr_eq_array_nested_int_type",
            attr("nums", "eq", json!([2, 2])),
            vec![ue],
        ),
        (
            "attr_eq_array_nested_int_vs_float",
            attr("nums", "eq", json!([2.0, 2.0])),
            vec![],
        ),
        (
            "attr_eq_string_number_mismatch",
            attr("n", "eq", json!("2")),
            vec![ue],
        ),
        (
            "attr_neq_int1",
            attr("n", "neq", json!(1)),
            vec![ub, uc, ud, ue, ug, uh],
        ),
        (
            "attr_neq_float1",
            attr("n", "neq", json!(1.0)),
            vec![ua, ud, ue, ug, uh],
        ),
        (
            "attr_in_int_and_string",
            attr("n", "in", json!([1, "2"])),
            vec![ua, ue],
        ),
        (
            "attr_in_float_scale",
            attr("n", "in", json!([1.0, "x"])),
            vec![ub, uc],
        ),
        (
            "attr_in_max_100",
            attr("n", "in", Value::Array(in_100)),
            vec![ua, ud, uh],
        ),
        ("attr_gt_2", attr("n", "gt", json!(2)), vec![uh]),
        ("attr_gte_2", attr("n", "gte", json!(2)), vec![ud, uh]),
        ("attr_lt_1", attr("n", "lt", json!(1)), vec![ug]),
        (
            "attr_lte_1",
            attr("n", "lte", json!(1)),
            vec![ua, ub, uc, ug],
        ),
        (
            "attr_exists_true_f",
            attr("f", "exists", json!(true)),
            vec![ua, ub, uc, ud, ug, uh],
        ),
        (
            "attr_exists_false_f",
            attr("f", "exists", json!(false)),
            vec![ue, uf],
        ),
        (
            "attr_contains_string_alpha",
            attr("s", "contains", json!("alpha")),
            vec![uc, ud],
        ),
        (
            "attr_contains_string_empty",
            attr("s", "contains", json!("")),
            vec![ua, ub, uc, ud, uh],
        ),
        (
            "attr_contains_array_string_a",
            attr("tags", "contains", json!("a")),
            vec![ua, uc, ud, ug],
        ),
        (
            "attr_contains_array_int1",
            attr("nums", "contains", json!(1)),
            vec![ua, ug],
        ),
        (
            "attr_contains_array_float1",
            attr("nums", "contains", json!(1.0)),
            vec![ub, uc],
        ),
        (
            "attr_contains_nested_tier_gold",
            attr("nested.tier", "contains", json!("gold")),
            vec![ua, ud, ug, uh],
        ),
        (
            "attr_eq_nested_depth",
            attr("nested.depth.x", "eq", json!(2)),
            vec![ua],
        ),
        (
            "attr_exists_true_nested_tier",
            attr("nested.tier", "exists", json!(true)),
            vec![ua, ub, ud, ug, uh],
        ),
        (
            "attr_contains_bool_string_coercion",
            attr("b", "contains", json!("true")),
            vec![uc],
        ),
        (
            "attr_contains_bool_array_mismatch",
            attr("tags", "contains", json!(true)),
            vec![],
        ),
        ("attr_eq_bool_true", attr("b", "eq", json!(true)), vec![ua]),
        (
            "attr_missing_value_defaults_null",
            json!({"type":"attribute","attribute":"none","op":"eq"}),
            users.to_vec(),
        ),
        (
            "event_order_paid_p7d_eq4",
            event("order_paid", "P7D", "eq", 4),
            vec![ua],
        ),
        (
            "event_order_paid_p7d_gte4",
            event("order_paid", "P7D", "gte", 4),
            vec![ua],
        ),
        (
            "event_order_paid_p7d_lte0",
            event("order_paid", "P7D", "lte", 0),
            vec![uc, ue, uf, ug, uh],
        ),
        (
            "event_order_paid_p7d_eq0",
            event("order_paid", "P7D", "eq", 0),
            vec![uc, ue, uf, ug, uh],
        ),
        (
            "event_order_paid_p7d_lte1",
            event("order_paid", "P7D", "lte", 1),
            vec![ub, uc, ud, ue, uf, ug, uh],
        ),
        (
            "event_order_paid_p30d_eq5",
            event("order_paid", "P30D", "eq", 5),
            vec![ua],
        ),
        (
            "event_order_paid_p90d_gte6",
            event("order_paid", "P90D", "gte", 6),
            vec![ua],
        ),
        (
            "event_order_paid_p30d_eq1",
            event("order_paid", "P30D", "eq", 1),
            vec![ub, ud],
        ),
        (
            "event_order_paid_p90d_gte1",
            event("order_paid", "P90D", "gte", 1),
            vec![ua, ub, ud],
        ),
        (
            "event_order_paid_p7d_filter_country_tr_gte4",
            event_filters(
                "order_paid",
                "P7D",
                "gte",
                4,
                json!([{"property":"country","op":"eq","value":"TR"}]),
            ),
            vec![ua],
        ),
        (
            "event_order_paid_p30d_filter_tier_gold_eq5",
            event_filters(
                "order_paid",
                "P30D",
                "eq",
                5,
                json!([{"property":"tier","op":"eq","value":"gold"}]),
            ),
            vec![ua],
        ),
        (
            "event_order_paid_p30d_filter_country_us_eq1",
            event_filters(
                "order_paid",
                "P30D",
                "eq",
                1,
                json!([{"property":"country","op":"eq","value":"US"}]),
            ),
            vec![ua],
        ),
        (
            "event_order_paid_p7d_filter_country_us_gte1",
            event_filters(
                "order_paid",
                "P7D",
                "gte",
                1,
                json!([{"property":"country","op":"eq","value":"US"}]),
            ),
            vec![],
        ),
        (
            "event_order_paid_p90d_filter_country_tr_gte5",
            event_filters(
                "order_paid",
                "P90D",
                "gte",
                5,
                json!([{"property":"country","op":"eq","value":"TR"}]),
            ),
            vec![ua],
        ),
        (
            "event_order_paid_p7d_filter_amount_eq10_gte1",
            event_filters(
                "order_paid",
                "P7D",
                "gte",
                1,
                json!([{"property":"amount","op":"eq","value":10}]),
            ),
            vec![ua, ub],
        ),
        (
            "event_order_paid_p7d_filter_amount_gte10_gte1",
            event_filters(
                "order_paid",
                "P7D",
                "gte",
                1,
                json!([{"property":"amount","op":"gte","value":10}]),
            ),
            vec![ua, ub],
        ),
        (
            "event_order_paid_p7d_filters_null_compat",
            event_filters("order_paid", "P7D", "gte", 4, Value::Null),
            vec![ua],
        ),
        (
            "event_backdated_p7d_gte1",
            event("backdated", "P7D", "gte", 1),
            vec![ua],
        ),
        (
            "event_window_probe_pt1h_eq1",
            event("window_probe", "PT1H", "eq", 1),
            vec![ua],
        ),
        (
            "event_window_probe_pt1h_gte2",
            event("window_probe", "PT1H", "gte", 2),
            vec![],
        ),
        (
            "event_window_probe_pt2h_eq2",
            event("window_probe", "PT2H", "eq", 2),
            vec![ua],
        ),
        (
            "event_filter_probe_p_eq_alpha",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"p","op":"eq","value":"alpha"}]),
            ),
            vec![ud],
        ),
        (
            "event_filter_probe_p_neq_alpha",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"p","op":"neq","value":"alpha"}]),
            ),
            vec![ug, uh],
        ),
        (
            "event_filter_probe_num_gt_2",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"num","op":"gt","value":2}]),
            ),
            vec![],
        ),
        (
            "event_filter_probe_num_gte_2",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"num","op":"gte","value":2}]),
            ),
            vec![ud, ug],
        ),
        (
            "event_filter_probe_num_lt_3",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"num","op":"lt","value":3}]),
            ),
            vec![ud, ug],
        ),
        (
            "event_filter_probe_num_lte_2",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"num","op":"lte","value":2}]),
            ),
            vec![ud, ug],
        ),
        (
            "event_filter_probe_nested_v_exists_true",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"nested.v","op":"exists","value":true}]),
            ),
            vec![ud],
        ),
        (
            "event_filter_probe_none_exists_false",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"none","op":"exists","value":false}]),
            ),
            vec![ud, ug, uh],
        ),
        (
            "event_filter_probe_flag_eq_true",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"flag","op":"eq","value":true}]),
            ),
            vec![ud, uh],
        ),
        (
            "event_filter_probe_flag_neq_false",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([{"property":"flag","op":"neq","value":false}]),
            ),
            vec![ud, uh],
        ),
        (
            "event_filter_probe_max_5_filters",
            event_filters(
                "filter_probe",
                "P30D",
                "gte",
                1,
                json!([
                    {"property":"p","op":"eq","value":"alpha"},
                    {"property":"num","op":"gte","value":2},
                    {"property":"flag","op":"eq","value":true},
                    {"property":"none","op":"exists","value":false},
                    {"property":"nested.v","op":"eq","value":5}
                ]),
            ),
            vec![ud],
        ),
        (
            "consent_email_granted",
            consent("email", "granted"),
            vec![ua, ud, ug],
        ),
        (
            "consent_email_denied",
            consent("email", "denied"),
            vec![ub, uf],
        ),
        (
            "consent_email_revoked",
            consent("email", "revoked"),
            vec![uc],
        ),
        (
            "consent_sms_granted",
            consent("sms", "granted"),
            vec![ub, uc, uh],
        ),
        ("consent_sms_revoked", consent("sms", "revoked"), vec![ud]),
        (
            "consent_webhook_granted",
            consent("webhook", "granted"),
            vec![],
        ),
        (
            "not_consent_email_granted",
            json!({"type":"not","child":consent("email","granted")}),
            vec![ub, uc, ue, uf, uh],
        ),
        (
            "and_nested_gold_email_granted",
            json!({"type":"and","children":[
                attr("nested.tier","eq",json!("gold")),
                consent("email","granted")
            ]}),
            vec![ua, ud, ug],
        ),
        (
            "or_float1_sms_granted_order_paid4",
            json!({"type":"or","children":[
                attr("n","eq",json!(1.0)),
                consent("sms","granted"),
                event("order_paid","P7D","gte",4)
            ]}),
            vec![ua, ub, uc, uh],
        ),
        (
            "not_attr_b_true",
            json!({"type":"not","child":attr("b","eq",json!(true))}),
            vec![ub, uc, ud, ue, uf, ug, uh],
        ),
        ("and_max_20_children", and_20, vec![ua]),
        (
            "or_max_20_children",
            or_20,
            vec![ua, ub, uc, ud, ue, ug, uh],
        ),
    ];

    let cases: Vec<ParityCase> = specs
        .iter()
        .map(|(id, rule, expected)| ParityCase {
            id: (*id).to_string(),
            input: json!({"rule": rule}),
            expected: json!({"matches": expected}),
        })
        .collect();
    let mut legacy_map: HashMap<String, Value> = HashMap::new();
    let mut planned_map: HashMap<String, Value> = HashMap::new();
    for (id, rule, _) in &specs {
        let mut legacy_matches = Vec::new();
        let mut planned_matches = Vec::new();
        for user in users {
            if eval_mode(pool, user, rule, EvaluatorMode::Legacy).await {
                legacy_matches.push(user.to_string());
            }
            if eval_mode(pool, user, rule, EvaluatorMode::Planned).await {
                planned_matches.push(user.to_string());
            }
        }
        legacy_map.insert((*id).to_string(), json!({"matches": legacy_matches}));
        planned_map.insert((*id).to_string(), json!({"matches": planned_matches}));
    }
    let report = DifferentialOracle::new(&cases).compare(
        |case: &ParityCase| {
            legacy_map
                .get(&case.id)
                .cloned()
                .ok_or_else(|| format!("missing legacy result for {}", case.id))
        },
        |case: &ParityCase| {
            planned_map
                .get(&case.id)
                .cloned()
                .ok_or_else(|| format!("missing planned result for {}", case.id))
        },
    );
    report.assert_ok();
    assert_eq!(report.compared, specs.len());
    assert_eq!(report.passed, specs.len());
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_numeric_scale_and_type_attribute_parity() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let users = [
        ("usr_num_int", r#"{"n":1,"m":100,"nums":[1,2]}"#),
        ("usr_num_scale", r#"{"n":1.00,"m":100.00,"nums":[1.00,2]}"#),
        ("usr_num_float", r#"{"n":1.0,"nums":[1.50]}"#),
        ("usr_num_missing", r#"{}"#),
        ("usr_num_null", r#"{"n":null,"nums":[null]}"#),
    ];
    for (user, raw) in users {
        seed_raw_profile(pool, user, raw).await;
    }
    let attr = |a: &str, op: &str, value: Value| json!({"type":"attribute","attribute":a,"op":op,"value":value});
    let set = |users: &[&str]| users.iter().map(|u| u.to_string()).collect::<BTreeSet<_>>();
    let all = set(&[
        "usr_num_int",
        "usr_num_scale",
        "usr_num_float",
        "usr_num_missing",
        "usr_num_null",
    ]);
    let cases: Vec<(Value, BTreeSet<String>)> = vec![
        (
            attr("n", "eq", json!(1.0)),
            set(&["usr_num_scale", "usr_num_float"]),
        ),
        (attr("n", "eq", json!(1)), set(&["usr_num_int"])),
        (attr("n", "neq", json!(1.0)), set(&["usr_num_int"])),
        (
            attr("n", "neq", json!(1)),
            set(&["usr_num_scale", "usr_num_float"]),
        ),
        (
            attr("n", "in", json!([1.0, "x"])),
            set(&["usr_num_scale", "usr_num_float"]),
        ),
        (attr("n", "in", json!([1, "x"])), set(&["usr_num_int"])),
        (
            attr("nums", "contains", json!(1.0)),
            set(&["usr_num_scale"]),
        ),
        (attr("nums", "contains", json!(1)), set(&["usr_num_int"])),
        (
            attr("nums", "contains", json!(1.5)),
            set(&["usr_num_float"]),
        ),
        (
            json!({"type":"not","child":attr("n","eq",json!(1.0))}),
            set(&["usr_num_int", "usr_num_missing", "usr_num_null"]),
        ),
        (
            attr("n", "eq", Value::Null),
            set(&["usr_num_missing", "usr_num_null"]),
        ),
        (
            attr("n", "neq", Value::Null),
            set(&["usr_num_int", "usr_num_scale", "usr_num_float"]),
        ),
        (attr("m", "eq", json!(100)), set(&["usr_num_int"])),
        (attr("m", "eq", json!(100.0)), set(&["usr_num_scale"])),
        (attr("m", "neq", json!(100)), set(&["usr_num_scale"])),
        (attr("n", "eq", json!("1")), set(&[])),
        (
            attr("n", "neq", json!("1")),
            set(&["usr_num_int", "usr_num_scale", "usr_num_float"]),
        ),
        (attr("n", "eq", json!(true)), set(&[])),
        (
            json!({"type":"not","child":attr("n","eq",json!("1"))}),
            all.clone(),
        ),
    ];
    for (idx, (rule, expected)) in cases.iter().enumerate() {
        for (user, _) in users {
            let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
            let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
            assert_eq!(legacy, planned, "rule {idx} user {user} diverged: {rule}");
            assert_eq!(
                planned,
                expected.contains(user),
                "rule {idx} user {user} wrong match: {rule}"
            );
        }
    }
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_large_numeric_text_classification_matches_legacy() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let users = [
        (
            "usr_big_u64",
            r#"{"u":9223372036854775808,"neg":-9223372036854775808}"#,
        ),
        (
            "usr_big_f64",
            r#"{"u":18446744073709551616,"neg":-9223372036854775809}"#,
        ),
        (
            "usr_max",
            r#"{"u":18446744073709551615,"neg":9223372036854775807}"#,
        ),
    ];
    for (user, raw) in users {
        seed_raw_profile(pool, user, raw).await;
    }
    let literal = |raw: &str| serde_json::from_str::<Value>(raw).unwrap();
    let attr = |attribute: &str, op: &str, value: Value| json!({"type":"attribute","attribute":attribute,"op":op,"value":value});
    let eq_cases = [
        (
            attr("u", "eq", literal("9223372036854775808")),
            "usr_big_u64",
        ),
        (attr("u", "eq", literal("18446744073709551615")), "usr_max"),
        (
            attr("u", "eq", literal("18446744073709551616")),
            "usr_big_f64",
        ),
        (
            attr("neg", "eq", literal("-9223372036854775808")),
            "usr_big_u64",
        ),
        (attr("neg", "eq", literal("9223372036854775807")), "usr_max"),
        (
            attr("neg", "eq", literal("-9223372036854775809")),
            "usr_big_f64",
        ),
    ];
    for (rule, expected) in &eq_cases {
        for (user, _) in users {
            let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
            let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
            assert_eq!(legacy, planned, "user {user} diverged: {rule}");
            assert_eq!(
                planned,
                user == *expected,
                "user {user} wrong match: {rule}"
            );
        }
    }
    let neq_cases = [
        (
            attr("u", "neq", literal("18446744073709551616")),
            vec!["usr_big_u64", "usr_max"],
        ),
        (
            attr("u", "neq", literal("18446744073709551615")),
            vec!["usr_big_u64", "usr_big_f64"],
        ),
        (
            attr("u", "neq", literal("9223372036854775808")),
            vec!["usr_big_f64", "usr_max"],
        ),
        (
            attr("neg", "neq", literal("9223372036854775807")),
            vec!["usr_big_u64", "usr_big_f64"],
        ),
        (
            attr("neg", "neq", literal("-9223372036854775808")),
            vec!["usr_big_f64", "usr_max"],
        ),
    ];
    for (rule, expected) in &neq_cases {
        for (user, _) in users {
            let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
            let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
            assert_eq!(legacy, planned, "neq diverged for {user}: {rule}");
            assert_eq!(
                planned,
                expected.contains(&user),
                "neq wrong match for {user}: {rule}"
            );
        }
    }
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_filters_null_and_missing_attribute_value_match_legacy() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let user = "usr_compat_01";
    seed_profile(pool, user, json!({"country":"TR"})).await;
    let now = Utc::now();
    for offset in [2, 1] {
        seed_event(pool, user, "order_paid", now - Duration::hours(offset)).await;
    }
    let filters_null = json!({
        "type":"event","event":"order_paid","window":"P30D","op":"eq","count":2,
        "filters":null
    });
    assert!(
        !segments::validate_rule(&filters_null).is_empty(),
        "HTTP validation stays strict for explicit null filters"
    );
    assert!(eval_mode(pool, user, &filters_null, EvaluatorMode::Legacy).await);
    assert!(
        eval_mode(pool, user, &filters_null, EvaluatorMode::Planned).await,
        "planned engine compatibility normalizes filters:null"
    );
    let missing_value = json!({"type":"attribute","attribute":"missing","op":"eq"});
    assert!(eval_mode(pool, user, &missing_value, EvaluatorMode::Legacy).await);
    assert!(eval_mode(pool, user, &missing_value, EvaluatorMode::Planned).await);
    let nested = json!({"type":"and","children":[
        filters_null.clone(),
        {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
        missing_value
    ]});
    assert!(eval_mode(pool, user, &nested, EvaluatorMode::Legacy).await);
    assert!(eval_mode(pool, user, &nested, EvaluatorMode::Planned).await);
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_attribute_literals_containing_filters_null_match_legacy() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let profiles = [
        ("usr_lit_obj", json!({"meta":{"filters":null,"a":1}})),
        ("usr_lit_without", json!({"meta":{"a":1}})),
        ("usr_lit_arr", json!({"meta":[{"filters":null}]})),
        (
            "usr_lit_nested",
            json!({"meta":{"inner":{"filters":null,"b":2}}}),
        ),
        (
            "usr_lit_objarr",
            json!({"meta":{"deep":[{"filters":null}]}}),
        ),
        ("usr_lit_other", json!({"meta":{"filters":"x"}})),
    ];
    for (user, attrs) in profiles {
        seed_profile(pool, user, attrs).await;
    }
    let attr = |op: &str, value: Value| json!({"type":"attribute","attribute":"meta","op":op,"value":value});
    let all = [
        "usr_lit_obj",
        "usr_lit_without",
        "usr_lit_arr",
        "usr_lit_nested",
        "usr_lit_objarr",
        "usr_lit_other",
    ];
    let cases: Vec<(&str, Value, Vec<&str>)> = vec![
        (
            "obj_eq",
            attr("eq", json!({"filters":null,"a":1})),
            vec!["usr_lit_obj"],
        ),
        (
            "obj_neq",
            attr("neq", json!({"filters":null,"a":1})),
            vec![
                "usr_lit_without",
                "usr_lit_arr",
                "usr_lit_nested",
                "usr_lit_objarr",
                "usr_lit_other",
            ],
        ),
        (
            "arr_eq",
            attr("eq", json!([{"filters":null}])),
            vec!["usr_lit_arr"],
        ),
        (
            "arr_neq",
            attr("neq", json!([{"filters":null}])),
            vec![
                "usr_lit_obj",
                "usr_lit_without",
                "usr_lit_nested",
                "usr_lit_objarr",
                "usr_lit_other",
            ],
        ),
        (
            "nested_eq",
            attr("eq", json!({"inner":{"filters":null,"b":2}})),
            vec!["usr_lit_nested"],
        ),
        (
            "nested_neq",
            attr("neq", json!({"inner":{"filters":null,"b":2}})),
            vec![
                "usr_lit_obj",
                "usr_lit_without",
                "usr_lit_arr",
                "usr_lit_objarr",
                "usr_lit_other",
            ],
        ),
        (
            "objarr_eq",
            attr("eq", json!({"deep":[{"filters":null}]})),
            vec!["usr_lit_objarr"],
        ),
        (
            "obj_without_null_eq",
            attr("eq", json!({"a":1})),
            vec!["usr_lit_without"],
        ),
        (
            "obj_without_null_neq",
            attr("neq", json!({"a":1})),
            vec![
                "usr_lit_obj",
                "usr_lit_arr",
                "usr_lit_nested",
                "usr_lit_objarr",
                "usr_lit_other",
            ],
        ),
    ];
    for (id, rule, expected) in &cases {
        assert!(
            segments::validate_rule(rule).is_empty(),
            "validate_rule must accept literal {id}: {rule}"
        );
        for user in all {
            let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
            let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
            assert_eq!(legacy, planned, "case {id} user {user} diverged: {rule}");
            assert_eq!(
                planned,
                expected.contains(&user),
                "case {id} user {user} wrong match: {rule}"
            );
        }
    }
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_compile_rejects_filters_null_outside_event_nodes() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let user = "usr_strict_filters";
    seed_profile(pool, user, json!({"country":"TR"})).await;
    let good_event = json!({
        "type":"event","event":"order_paid","window":"P30D","op":"gte","count":1
    });
    let bad_rules = [
        json!({"type":"attribute","attribute":"country","op":"eq","value":"TR","filters":null}),
        json!({
            "type":"consent","channel":"email","purpose":"marketing","status":"granted",
            "filters":null
        }),
        json!({"type":"and","children":[good_event.clone()],"filters":null}),
        json!({"type":"or","children":[good_event.clone()],"filters":null}),
        json!({"type":"not","child":good_event.clone(),"filters":null}),
        json!({"type":"unknown","filters":null}),
    ];
    for rule in &bad_rules {
        assert!(
            !segments::validate_rule(rule).is_empty(),
            "HTTP validation must reject non-event filters:null: {rule}"
        );
        let explain_error = segments::explain_rule(rule)
            .expect_err("filters:null outside an event node must reject");
        assert!(
            matches!(
                &explain_error,
                EngineError::InvalidInput(message)
                    if message.contains("segment_plan.invalid_rule")
            ),
            "unexpected explain error: {explain_error}"
        );
        let eval_error =
            segments::evaluate_profile_with_mode(pool, user, rule, EvaluatorMode::Planned)
                .await
                .expect_err("planned evaluation must reject non-event filters:null");
        assert!(
            matches!(
                &eval_error,
                EngineError::InvalidInput(message)
                    if message.contains("segment_plan.invalid_rule")
            ),
            "unexpected eval error: {eval_error}"
        );
    }
    let event_filters_null = json!({
        "type":"event","event":"order_paid","window":"P30D","op":"gte","count":0,
        "filters":null
    });
    segments::explain_rule(&event_filters_null).expect("event-node filters:null still normalizes");
    let nested_event = json!({
        "type":"or",
        "children":[
            {"type":"and","children":[event_filters_null]},
            {"type":"not","child":{"type":"event","event":"order_paid","window":"P7D","op":"gte","count":1,"filters":null}}
        ]
    });
    segments::explain_rule(&nested_event).expect("nested event-node filters:null still normalizes");
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_dirty_isolates_invalid_dynamic_segment_and_applies_valid_ones() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let u1 = "usr_iso_01";
    let u2 = "usr_iso_02";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"TR"})).await;
    let good_rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let bad_rule = json!({"type":"or","children":[]});
    let good = store::create_segment(
        pool,
        "iso_good",
        None,
        "dynamic",
        Some(good_rule.clone()),
        None,
    )
    .await
    .unwrap();
    let bad = store::create_segment(pool, "iso_bad", None, "dynamic", Some(bad_rule), None)
        .await
        .unwrap();
    store::upsert_dirty(pool, u1, &[], "event").await.unwrap();
    store::upsert_dirty(pool, u2, &[good.segment_id, bad.segment_id], "event")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();

    assert_eq!(
        members(pool, good.segment_id).await,
        vec![u1.to_string(), u2.to_string()],
        "valid dynamic segment must still apply while another segment fails to compile"
    );
    assert!(members(pool, bad.segment_id).await.is_empty());
    for user in [u1, u2] {
        let (last_error, attempts): (Option<String>, i32) = sqlx::query_as(
            "SELECT last_error, attempts FROM segments.segment_dirty_users WHERE user_id=$1",
        )
        .bind(user)
        .fetch_one(pool)
        .await
        .unwrap();
        let error = last_error.expect("bad segment error recorded");
        assert!(
            error.contains(&bad.segment_id.to_string()),
            "segment id missing: {error}"
        );
        assert!(
            error.contains("segment_plan.invalid_rule"),
            "code missing: {error}"
        );
        assert_eq!(attempts, 1);
    }
    let signals: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journeys.journey_signals \
         WHERE signal_type='segment_enter' AND payload->>'segment_id'=$1",
    )
    .bind(good.segment_id.to_string())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        signals, 2,
        "good segment membership transition emits signals"
    );

    // Fixing the invalid segment lets the released dirty rows retry and succeed.
    store::update_segment(pool, bad.segment_id, None, None, Some(good_rule), None)
        .await
        .unwrap();
    for user in [u1, u2] {
        store::upsert_dirty(pool, user, &[], "segment_rule_changed")
            .await
            .unwrap();
    }
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(
        members(pool, bad.segment_id).await,
        vec![u1.to_string(), u2.to_string()]
    );
    let dirty_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1)",
    )
    .bind(vec![u1, u2])
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(dirty_count, 0);
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn partial_compile_error_apply_requires_live_dirty_lease() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let user = "usr_partial_lease";
    seed_profile(pool, user, json!({"country":"TR"})).await;
    let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let seg = store::create_segment(pool, "partial_lease", None, "dynamic", Some(rule), None)
        .await
        .unwrap();
    store::upsert_dirty(pool, user, &[], "event").await.unwrap();
    let live_lease = Uuid::now_v7();
    let claimed = store::claim_dirty_batch(pool, live_lease, 1).await.unwrap();
    assert_eq!(claimed.len(), 1);
    let evaluation = store::Evaluation {
        segment_id: seg.segment_id,
        user_id: user,
        rule_version: seg.rule_version,
        matched: true,
        expected_epoch: Some(1),
    };

    let lost = store::apply_evaluations_and_release_dirty(
        pool,
        &[evaluation],
        user,
        Uuid::now_v7(),
        "segment_plan.invalid_rule: boom",
    )
    .await
    .unwrap();
    assert!(
        lost.is_none(),
        "lost lease must not apply partial evaluations"
    );
    assert!(members(pool, seg.segment_id).await.is_empty());
    let (lease_id, last_error): (Option<Uuid>, Option<String>) = sqlx::query_as(
        "SELECT lease_id, last_error FROM segments.segment_dirty_users WHERE user_id=$1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(lease_id, Some(live_lease), "live claim must remain intact");
    assert!(last_error.is_none());

    let applied = store::apply_evaluations_and_release_dirty(
        pool,
        &[store::Evaluation {
            segment_id: seg.segment_id,
            user_id: user,
            rule_version: seg.rule_version,
            matched: true,
            expected_epoch: Some(1),
        }],
        user,
        live_lease,
        "segment_plan.invalid_rule: boom",
    )
    .await
    .unwrap();
    assert_eq!(applied, Some((1, 0)));
    assert_eq!(members(pool, seg.segment_id).await, vec![user.to_string()]);
    let (lease_id, last_error): (Option<Uuid>, Option<String>) = sqlx::query_as(
        "SELECT lease_id, last_error FROM segments.segment_dirty_users WHERE user_id=$1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(lease_id.is_none());
    assert_eq!(
        last_error.as_deref(),
        Some("segment_plan.invalid_rule: boom")
    );
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn propositional_laws_hold_across_truth_combinations() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let mut users = Vec::new();
    for bits in 0u8..8 {
        let user = format!("usr_prop_{bits}");
        let mut attrs = Map::new();
        if bits & 1 != 0 {
            attrs.insert("country".to_string(), json!("TR"));
        }
        if bits & 2 != 0 {
            attrs.insert("score".to_string(), json!(15));
        }
        if bits & 4 != 0 {
            attrs.insert("tier".to_string(), json!("gold"));
        }
        seed_profile(pool, &user, Value::Object(attrs)).await;
        users.push(user);
    }
    let attr = |a: &str, op: &str, value: Value| json!({"type":"attribute","attribute":a,"op":op,"value":value});
    let p = attr("country", "eq", json!("TR"));
    let q = attr("score", "gte", json!(10));
    let r = attr("tier", "eq", json!("gold"));
    let not = |child: Value| json!({"type":"not","child":child});
    let and = |children: Vec<Value>| json!({"type":"and","children":children});
    let or = |children: Vec<Value>| json!({"type":"or","children":children});
    type TruthFn = fn(bool, bool, bool) -> bool;
    let pairs: Vec<(Value, Value, TruthFn)> = vec![
        (
            not(and(vec![p.clone(), q.clone()])),
            or(vec![not(p.clone()), not(q.clone())]),
            |p, q, _| !(p && q),
        ),
        (
            not(or(vec![p.clone(), q.clone()])),
            and(vec![not(p.clone()), not(q.clone())]),
            |p, q, _| !(p || q),
        ),
        (
            and(vec![p.clone(), and(vec![q.clone(), r.clone()])]),
            and(vec![and(vec![p.clone(), q.clone()]), r.clone()]),
            |p, q, r| p && q && r,
        ),
        (
            or(vec![p.clone(), or(vec![q.clone(), r.clone()])]),
            or(vec![or(vec![p.clone(), q.clone()]), r.clone()]),
            |p, q, r| p || q || r,
        ),
        (not(not(p.clone())), p.clone(), |p, _, _| p),
        (
            or(vec![and(vec![p.clone(), q.clone()]), r.clone()]),
            and(vec![
                or(vec![p.clone(), r.clone()]),
                or(vec![q.clone(), r.clone()]),
            ]),
            |p, q, r| (p && q) || r,
        ),
    ];
    for (pair_idx, (lhs, rhs, expected)) in pairs.iter().enumerate() {
        for (bits, user) in users.iter().enumerate() {
            let bits = bits as u8;
            let (p, q, r) = (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0);
            let want = expected(p, q, r);
            for rule in [lhs, rhs] {
                let legacy = eval_mode(pool, user, rule, EvaluatorMode::Legacy).await;
                let planned = eval_mode(pool, user, rule, EvaluatorMode::Planned).await;
                assert_eq!(
                    legacy, planned,
                    "pair {pair_idx} bits {bits} diverged: {rule}"
                );
                assert_eq!(
                    planned, want,
                    "pair {pair_idx} bits {bits} wrong truth: {rule}"
                );
            }
        }
    }
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn merge_contribution_union_and_unmerge_restore_match_legacy() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let now = Utc::now();
    let root = "usr_merge_root";
    let child = "usr_merge_child";
    seed_profile(pool, root, json!({"country":"TR"})).await;
    seed_profile(pool, child, json!({"country":"TR"})).await;
    seed_event(pool, root, "cart_item_added", now - Duration::minutes(5)).await;
    seed_event(pool, child, "cart_item_added", now - Duration::minutes(4)).await;
    let rule = json!({"type":"and","children":[
        {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
        {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2}
    ]});
    for user in [root, child] {
        assert!(!eval_mode(pool, user, &rule, EvaluatorMode::Legacy).await);
        assert!(!eval_mode(pool, user, &rule, EvaluatorMode::Planned).await);
    }
    let seg = store::create_segment(
        pool,
        "merged_cart",
        None,
        "dynamic",
        Some(rule.clone()),
        None,
    )
    .await
    .unwrap();
    store::upsert_dirty(pool, root, &[], "event").await.unwrap();
    store::upsert_dirty(pool, child, &[], "event")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert!(members(pool, seg.segment_id).await.is_empty());

    // Merge child into root: events union; only root evaluates as an active profile.
    sqlx::query("UPDATE identity.profiles SET status='merged', merged_into=$2 WHERE user_id=$1")
        .bind(child)
        .bind(root)
        .execute(pool)
        .await
        .unwrap();
    for user in [root, child] {
        let legacy = eval_mode(pool, user, &rule, EvaluatorMode::Legacy).await;
        let planned = eval_mode(pool, user, &rule, EvaluatorMode::Planned).await;
        assert_eq!(legacy, planned, "merged user {user} diverged");
    }
    assert!(eval_mode(pool, root, &rule, EvaluatorMode::Planned).await);
    assert!(!eval_mode(pool, child, &rule, EvaluatorMode::Planned).await);
    store::upsert_dirty(pool, root, &[], "event").await.unwrap();
    store::upsert_dirty(pool, child, &[], "event")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(members(pool, seg.segment_id).await, vec![root.to_string()]);

    // Unmerge restores per-profile contributions; both fall below the threshold.
    sqlx::query("UPDATE identity.profiles SET status='active', merged_into=NULL WHERE user_id=$1")
        .bind(child)
        .execute(pool)
        .await
        .unwrap();
    for user in [root, child] {
        let legacy = eval_mode(pool, user, &rule, EvaluatorMode::Legacy).await;
        let planned = eval_mode(pool, user, &rule, EvaluatorMode::Planned).await;
        assert_eq!(legacy, planned, "unmerged user {user} diverged");
        assert!(!planned);
    }
    store::upsert_dirty(pool, root, &[], "event").await.unwrap();
    store::upsert_dirty(pool, child, &[], "event")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert!(members(pool, seg.segment_id).await.is_empty());
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn expiry_window_boundary_oracle_uses_transaction_timestamp() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let user = "usr_boundary_01";
    let mut tx = pool.begin().await.unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    seed_profile(&mut *tx, user, json!({})).await;
    let boundary = now - Duration::days(7);
    // Outside the strict `>` window boundary.
    seed_event(
        &mut *tx,
        user,
        "boundary_event",
        boundary - Duration::milliseconds(1),
    )
    .await;
    seed_event(&mut *tx, user, "boundary_event", boundary).await;
    // Inside: 1ms after the boundary and exactly at transaction_timestamp (<= now).
    seed_event(
        &mut *tx,
        user,
        "boundary_event",
        boundary + Duration::milliseconds(1),
    )
    .await;
    seed_event(&mut *tx, user, "boundary_event", now).await;
    // Future events are excluded by `occurred_at <= transaction_timestamp()`.
    seed_event(
        &mut *tx,
        user,
        "boundary_event",
        now + Duration::milliseconds(1),
    )
    .await;

    let rule_eq2 =
        json!({"type":"event","event":"boundary_event","window":"P7D","op":"eq","count":2});
    let rule_eq1 =
        json!({"type":"event","event":"boundary_event","window":"P7D","op":"eq","count":1});
    for (rule, expected) in [(&rule_eq2, true), (&rule_eq1, false)] {
        let preds = collect_event_preds(rule);
        let legacy_row =
            store::evaluation_inputs(&mut *tx, store::Candidates::User(user), &preds, &[])
                .await
                .unwrap()
                .into_iter()
                .next()
                .unwrap();
        let counts: HashMap<store::EventPredicate, i64> = preds
            .iter()
            .cloned()
            .zip(legacy_row.counts.iter().copied())
            .collect();
        let consents: HashMap<(String, String), Option<String>> = HashMap::new();
        let legacy_matched = legacy_row
            .attributes
            .as_ref()
            .is_some_and(|attrs| eval_rule(rule, attrs, &counts, &consents));
        let ast: RuleAst = serde_json::from_value(rule.clone()).unwrap();
        let plan: LogicalPlan = RuleCompiler::compile(&ast);
        let planned_rows = store::evaluate_plans(&mut *tx, store::Candidates::User(user), &[&plan])
            .await
            .unwrap();
        let planned_matched = planned_rows
            .first()
            .and_then(|row| row.matched.first().copied())
            .unwrap_or(false);
        assert_eq!(legacy_matched, expected, "legacy boundary oracle {rule}");
        assert_eq!(
            planned_matched, legacy_matched,
            "planned boundary oracle {rule}"
        );
    }
    tx.rollback().await.unwrap();
    db.teardown().await.unwrap();
}

async fn side_effect_table_counts(pool: &PgPool) -> Vec<i64> {
    let mut counts = Vec::new();
    for table in [
        "segments.segment_defs",
        "segments.segment_membership",
        "segments.segment_dirty_users",
        "segments.segment_user_epochs",
        "segments.segment_runs",
        "segments.segment_snapshots",
        "journeys.journey_signals",
        "delivery.jobs",
    ] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(pool)
            .await
            .unwrap();
        counts.push(count);
    }
    counts
}

#[tokio::test]
async fn planned_preview_is_bounded_reachable_side_effect_free_and_parity() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) \
         SELECT 'usr_pv_' || lpad(g::text, 4, '0'), \
                jsonb_build_object('country', CASE WHEN g % 2 = 0 THEN 'TR' ELSE 'US' END) \
         FROM generate_series(1, 501) AS g",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE identity.profiles SET attributes = attributes || '{\"blocked\":true}'::jsonb \
         WHERE user_id='usr_pv_0004'",
    )
    .execute(pool)
    .await
    .unwrap();
    let email_hash = vec![7u8; 32];
    let phone_hash = vec![8u8; 32];
    seed_profile_contacts(
        pool,
        "usr_pv_0002",
        json!({"country":"TR"}),
        Some(email_hash.clone()),
        Some(phone_hash.clone()),
    )
    .await;
    seed_profile_contacts(
        pool,
        "usr_pv_0006",
        json!({"country":"TR"}),
        Some(vec![9u8; 32]),
        None,
    )
    .await;
    seed_profile_contacts(
        pool,
        "usr_pv_0008",
        json!({"country":"TR"}),
        Some(vec![10u8; 32]),
        Some(vec![11u8; 32]),
    )
    .await;
    seed_profile_contacts(
        pool,
        "usr_pv_0010",
        json!({"country":"TR"}),
        Some(vec![12u8; 32]),
        None,
    )
    .await;
    let now = Utc::now();
    for channel in ["email", "sms", "webhook", "push", "in_app"] {
        seed_consent(pool, "usr_pv_0002", channel, "marketing", "granted", now).await;
    }
    seed_consent(pool, "usr_pv_0006", "email", "marketing", "granted", now).await;
    seed_consent(pool, "usr_pv_0008", "email", "marketing", "denied", now).await;
    seed_consent(pool, "usr_pv_0008", "sms", "marketing", "granted", now).await;
    sqlx::query(
        "INSERT INTO identity.devices (user_id, token_hash, token_prefix, platform) \
         VALUES ($1, $2, 'tok', 'web')",
    )
    .bind("usr_pv_0002")
    .bind(vec![13u8; 32])
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source) \
         VALUES ('email', $1, 'bounce', 'api')",
    )
    .bind(&email_hash)
    .execute(pool)
    .await
    .unwrap();

    let rule = json!({"type":"and","children":[
        {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
        {"type":"not","child":{"type":"attribute","attribute":"blocked","op":"eq","value":true}}
    ]});
    let before = side_effect_table_counts(pool).await;
    let legacy = strip_duration(
        segments::preview_rule_with_mode(pool, &keys(pool), &rule, 5, EvaluatorMode::Legacy)
            .await
            .unwrap(),
    );
    let planned = strip_duration(
        segments::preview_rule_with_mode(pool, &keys(pool), &rule, 5, EvaluatorMode::Planned)
            .await
            .unwrap(),
    );
    assert_eq!(legacy, planned, "bounded preview parity");
    assert_eq!(planned["count"], json!(249));
    assert_eq!(planned["count_exact"], json!(false));
    assert_eq!(planned["profiles_evaluated"], json!(500));
    assert_eq!(planned["profile_total"], json!(501));
    assert_eq!(planned["partial_coverage"], json!(true));
    assert_eq!(planned["denominator"], json!("evaluated_active_profiles"));
    assert_eq!(planned["estimate"], json!(false));
    assert_eq!(planned["job_id"], Value::Null);
    assert_eq!(
        planned["reachable_counts"],
        json!({"email":1,"sms":2,"webhook":1,"push":1,"in_app":1})
    );
    let sample = planned["sample"].as_array().unwrap();
    assert_eq!(sample.len(), 5);
    assert_eq!(sample[0]["user_id"], json!("usr_pv_0002"));
    assert_eq!(sample[1]["user_id"], json!("usr_pv_0006"));
    assert_eq!(sample[2]["user_id"], json!("usr_pv_0008"));
    assert_eq!(sample[3]["user_id"], json!("usr_pv_0010"));
    assert_eq!(sample[4]["user_id"], json!("usr_pv_0012"));
    assert_eq!(before, side_effect_table_counts(pool).await);

    // Invalid preview rule is a typed planned error; legacy preview still answers.
    let bad = json!({"type":"and","children":[]});
    let legacy_bad =
        segments::preview_rule_with_mode(pool, &keys(pool), &bad, 5, EvaluatorMode::Legacy)
            .await
            .unwrap();
    assert_eq!(legacy_bad["count"], json!(0));
    let error =
        segments::preview_rule_with_mode(pool, &keys(pool), &bad, 5, EvaluatorMode::Planned)
            .await
            .expect_err("planned preview must reject invalid rule");
    match error {
        EngineError::InvalidInput(message) => {
            assert!(message.contains("segment_plan.invalid_rule"), "{message}");
        }
        other => panic!("unexpected preview error: {other}"),
    }

    // Reduce below the actives cap: exact preview parity with the same reachability.
    sqlx::query("DELETE FROM identity.profiles WHERE user_id > 'usr_pv_0010'")
        .execute(pool)
        .await
        .unwrap();
    let small_legacy = strip_duration(
        segments::preview_rule_with_mode(pool, &keys(pool), &rule, 5, EvaluatorMode::Legacy)
            .await
            .unwrap(),
    );
    let small_planned = strip_duration(
        segments::preview_rule_with_mode(pool, &keys(pool), &rule, 5, EvaluatorMode::Planned)
            .await
            .unwrap(),
    );
    assert_eq!(small_legacy, small_planned, "exact preview parity");
    assert_eq!(small_planned["count"], json!(4));
    assert_eq!(small_planned["count_exact"], json!(true));
    assert_eq!(small_planned["profiles_evaluated"], json!(10));
    assert_eq!(small_planned["profile_total"], json!(10));
    assert_eq!(small_planned["partial_coverage"], json!(false));
    assert_eq!(
        small_planned["reachable_counts"],
        json!({"email":1,"sms":2,"webhook":1,"push":1,"in_app":1})
    );
    assert_eq!(small_planned["sample"].as_array().unwrap().len(), 4);
    assert_eq!(before, side_effect_table_counts(pool).await);
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_dirty_tick_handles_late_events_sweep_expiry_and_epoch_fencing() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let now = Utc::now();
    let u1 = "usr_dir_01";
    let u2 = "usr_dir_02";
    let u3 = "usr_dir_03";
    let u5 = "usr_dir_05";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"TR"})).await;
    seed_profile(pool, u3, json!({"country":"US"})).await;
    seed_profile(pool, u5, json!({"country":"TR"})).await;
    for user in [u1, u2, u3, u5] {
        seed_event(pool, user, "cart_item_added", now - Duration::hours(1)).await;
        seed_event(pool, user, "cart_item_added", now - Duration::minutes(30)).await;
    }
    seed_event(pool, u2, "order_completed", now - Duration::minutes(10)).await;

    let rule_a = json!({"type":"and","children":[
        {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
        {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2},
        {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}
    ]});
    let rule_b = json!({"type":"and","children":[
        {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
        {"type":"not","child":{"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2}}
    ]});
    let seg_a = store::create_segment(pool, "dirty_a", None, "dynamic", Some(rule_a.clone()), None)
        .await
        .unwrap();
    let seg_b = store::create_segment(pool, "dirty_b", None, "dynamic", Some(rule_b.clone()), None)
        .await
        .unwrap();
    for user in [u1, u2, u3, u5] {
        store::upsert_dirty(pool, user, &[], "event").await.unwrap();
    }
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(
        members(pool, seg_a.segment_id).await,
        vec![u1.to_string(), u5.to_string()]
    );
    assert!(members(pool, seg_b.segment_id).await.is_empty());

    // Late backdated purchase -> u1 exits on the planned dirty path.
    seed_event(pool, u1, "order_completed", now - Duration::days(1)).await;
    store::upsert_dirty(pool, u1, &[], "event").await.unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(members(pool, seg_a.segment_id).await, vec![u5.to_string()]);
    assert!(members(pool, seg_b.segment_id).await.is_empty());

    // Expire u5's events without enqueueing dirty: absence sweep exits seg_a and enters seg_b.
    sqlx::query("UPDATE events.events SET occurred_at = $2 WHERE user_id = $1")
        .bind(u5)
        .bind(now - Duration::days(8))
        .execute(pool)
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert!(members(pool, seg_a.segment_id).await.is_empty());
    assert_eq!(members(pool, seg_b.segment_id).await, vec![u5.to_string()]);

    // Stale epoch fencing uses the durable epoch returned with planned rows.
    let u7 = "usr_dir_07";
    seed_profile(pool, u7, json!({"country":"TR"})).await;
    let ast: RuleAst = serde_json::from_value(rule_b.clone()).unwrap();
    let plan = RuleCompiler::compile(&ast);
    let seg_b_row = store::get_segment(pool, seg_b.segment_id)
        .await
        .unwrap()
        .unwrap();
    let first_rows = store::evaluate_plans(pool, store::Candidates::User(u7), &[&plan])
        .await
        .unwrap();
    let first = first_rows.first().expect("planned row");
    assert!(first.matched[0]);
    let stale = store::Evaluation {
        segment_id: seg_b.segment_id,
        user_id: u7,
        rule_version: seg_b_row.rule_version,
        matched: true,
        expected_epoch: Some(first.epoch),
    };
    store::upsert_dirty(pool, u7, &[], "event").await.unwrap();
    let stale_applied = store::apply_evaluations(pool, &[stale], None)
        .await
        .unwrap();
    assert_eq!(stale_applied, (0, 0));
    assert!(!members(pool, seg_b.segment_id)
        .await
        .contains(&u7.to_string()));
    let fresh_rows = store::evaluate_plans(pool, store::Candidates::User(u7), &[&plan])
        .await
        .unwrap();
    let fresh = fresh_rows.first().expect("planned row");
    assert!(fresh.epoch > first.epoch);
    let fresh_eval = store::Evaluation {
        segment_id: seg_b.segment_id,
        user_id: u7,
        rule_version: seg_b_row.rule_version,
        matched: fresh.matched[0],
        expected_epoch: Some(fresh.epoch),
    };
    let applied = store::apply_evaluations(pool, &[fresh_eval], None)
        .await
        .unwrap();
    assert_eq!(applied, (1, 0));
    assert!(members(pool, seg_b.segment_id)
        .await
        .contains(&u7.to_string()));
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_dirty_invalid_rule_releases_row_with_error_and_recovers() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let user = "usr_dir_bad";
    seed_profile(pool, user, json!({"country":"TR"})).await;
    let bad = json!({"type":"or","children":[]});
    let seg = store::create_segment(pool, "dirty_bad", None, "dynamic", Some(bad), None)
        .await
        .unwrap();
    store::upsert_dirty(pool, user, &[seg.segment_id], "segment_rule_changed")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    let (last_error, attempts): (Option<String>, i32) = sqlx::query_as(
        "SELECT last_error, attempts FROM segments.segment_dirty_users WHERE user_id=$1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        last_error
            .as_deref()
            .is_some_and(|e| e.contains("segment_plan.invalid_rule")),
        "dirty error must be recorded, got {last_error:?}"
    );
    assert_eq!(attempts, 1);
    assert!(members(pool, seg.segment_id).await.is_empty());

    let good = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    store::update_segment(pool, seg.segment_id, None, None, Some(good), None)
        .await
        .unwrap();
    store::upsert_dirty(pool, user, &[], "segment_rule_changed")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(members(pool, seg.segment_id).await, vec![user.to_string()]);
    let dirty_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_dirty_users WHERE user_id=$1")
            .bind(user)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(dirty_count, 0);
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_reconcile_rule_change_inactive_cleanup_and_legacy_parity() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let u1 = "usr_rec_01";
    let u2 = "usr_rec_02";
    let u3 = "usr_rec_03";
    let u4 = "usr_rec_04";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"US"})).await;
    seed_profile(pool, u3, json!({"country":"TR"})).await;
    seed_profile(pool, u4, json!({"country":"TR"})).await;
    let rule_tr = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let rule_us = json!({"type":"attribute","attribute":"country","op":"eq","value":"US"});
    let seg_planned = store::create_segment(
        pool,
        "rec_planned",
        None,
        "dynamic",
        Some(rule_tr.clone()),
        None,
    )
    .await
    .unwrap();
    let seg_legacy = store::create_segment(
        pool,
        "rec_legacy",
        None,
        "dynamic",
        Some(rule_tr.clone()),
        None,
    )
    .await
    .unwrap();
    let planned_initial = segments::reconcile_segment_with_mode(
        pool,
        seg_planned.segment_id,
        None,
        EvaluatorMode::Planned,
    )
    .await
    .unwrap();
    let legacy_initial = segments::reconcile_segment_with_mode(
        pool,
        seg_legacy.segment_id,
        None,
        EvaluatorMode::Legacy,
    )
    .await
    .unwrap();
    assert_eq!(planned_initial, legacy_initial);
    assert_eq!(planned_initial, (4, 3, 0, 3));
    let expected_tr = vec![u1.to_string(), u3.to_string(), u4.to_string()];
    assert_eq!(members(pool, seg_planned.segment_id).await, expected_tr);
    assert_eq!(members(pool, seg_legacy.segment_id).await, expected_tr);

    // Former member becomes merged/inactive; rule change to US must clean it up.
    sqlx::query("UPDATE identity.profiles SET status='merged', merged_into=$2 WHERE user_id=$1")
        .bind(u3)
        .bind(u1)
        .execute(pool)
        .await
        .unwrap();
    store::update_segment(
        pool,
        seg_planned.segment_id,
        None,
        None,
        Some(rule_us.clone()),
        None,
    )
    .await
    .unwrap();
    store::update_segment(pool, seg_legacy.segment_id, None, None, Some(rule_us), None)
        .await
        .unwrap();
    // Legacy baseline computed before the planned worker claims queued jobs.
    let legacy_changed = segments::reconcile_segment_with_mode(
        pool,
        seg_legacy.segment_id,
        None,
        EvaluatorMode::Legacy,
    )
    .await
    .unwrap();
    assert_eq!(legacy_changed, (4, 1, 3, 1));
    // Planned path through the claimed reconcile job worker (tick).
    store::request_reconcile(pool, seg_planned.segment_id)
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(
        members(pool, seg_planned.segment_id).await,
        vec![u2.to_string()]
    );
    assert_eq!(
        members(pool, seg_legacy.segment_id).await,
        vec![u2.to_string()]
    );
    let planned_row = store::get_segment(pool, seg_planned.segment_id)
        .await
        .unwrap()
        .unwrap();
    let legacy_row = store::get_segment(pool, seg_legacy.segment_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(planned_row.rule_version, legacy_row.rule_version);
    assert_eq!(planned_row.member_count, 1);
    assert_eq!(legacy_row.member_count, 1);
    assert!(planned_row.reconciled_at.is_some());
    assert!(legacy_row.reconciled_at.is_some());
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planned_capture_snapshot_parity_freeze_and_invalid_rule() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let u1 = "usr_cap_01";
    let u2 = "usr_cap_02";
    let u3 = "usr_cap_03";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"US"})).await;
    seed_profile(pool, u3, json!({"country":"TR"})).await;
    let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let seg_planned = store::create_segment(
        pool,
        "cap_planned",
        None,
        "static",
        Some(rule.clone()),
        None,
    )
    .await
    .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    let planned_row = store::get_segment(pool, seg_planned.segment_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(planned_row.membership_status, "ready");
    let planned_members = members(pool, seg_planned.segment_id).await;
    assert_eq!(planned_members, vec![u1.to_string(), u3.to_string()]);

    // Legacy capture over the same snapshot state produces identical results.
    let seg_legacy =
        store::create_segment(pool, "cap_legacy", None, "static", Some(rule.clone()), None)
            .await
            .unwrap();
    let legacy_capture = segments::capture_rule_snapshot_with_mode(
        pool,
        seg_legacy.segment_id,
        EvaluatorMode::Legacy,
    )
    .await
    .unwrap();
    assert_eq!(legacy_capture, (3, 2));
    assert_eq!(members(pool, seg_legacy.segment_id).await, planned_members);
    let legacy_row = store::get_segment(pool, seg_legacy.segment_id)
        .await
        .unwrap()
        .unwrap();
    // Direct capture leaves the snapshot delivery job queued, so effective
    // status stays pending until the worker runs it.
    assert_eq!(legacy_row.membership_status, "pending");
    assert_eq!(legacy_row.member_count, planned_row.member_count);

    // Frozen snapshots ignore later profile changes; pending legacy capture job is idempotent.
    seed_profile(pool, u1, json!({"country":"US"})).await;
    seed_profile(pool, "usr_cap_04", json!({"country":"TR"})).await;
    store::upsert_dirty(pool, u1, &[], "profile").await.unwrap();
    store::upsert_dirty(pool, "usr_cap_04", &[], "profile")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert_eq!(members(pool, seg_planned.segment_id).await, planned_members);
    assert_eq!(members(pool, seg_legacy.segment_id).await, planned_members);
    let legacy_after = store::get_segment(pool, seg_legacy.segment_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(legacy_after.membership_status, "ready");
    assert_eq!(legacy_after.member_count, 2);

    // Invalid capture rule: planned returns typed error, legacy evaluates false.
    let bad_target = store::create_segment(
        pool,
        "cap_bad",
        None,
        "static",
        Some(json!({"type":"xor"})),
        None,
    )
    .await
    .unwrap();
    let error = segments::capture_rule_snapshot_with_mode(
        pool,
        bad_target.segment_id,
        EvaluatorMode::Planned,
    )
    .await
    .expect_err("planned capture must reject invalid rule");
    match error {
        EngineError::InvalidInput(message) => {
            assert!(message.contains("segment_plan.invalid_rule"), "{message}");
        }
        other => panic!("unexpected capture error: {other}"),
    }
    let legacy_bad = segments::capture_rule_snapshot_with_mode(
        pool,
        bad_target.segment_id,
        EvaluatorMode::Legacy,
    )
    .await
    .unwrap();
    assert_eq!(legacy_bad, (4, 0));
    assert!(members(pool, bad_target.segment_id).await.is_empty());
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planner_mode_is_stored_validated_and_preserves_rule_version_on_change() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let default = store::create_segment(
        pool,
        "mode_default",
        None,
        "dynamic",
        Some(rule.clone()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(default.planner_mode, "inherit");
    let raw: String =
        sqlx::query_scalar("SELECT planner_mode FROM segments.segment_defs WHERE segment_id=$1")
            .bind(default.segment_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(raw, "inherit");

    let planned = store::create_segment_with_planner_mode(
        pool,
        "mode_planned",
        None,
        "dynamic",
        Some(rule.clone()),
        Some("planned"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(planned.planner_mode, "planned");
    let legacy = store::create_segment_with_planner_mode(
        pool,
        "mode_legacy",
        None,
        "dynamic",
        Some(rule.clone()),
        Some("legacy"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(legacy.planner_mode, "legacy");

    let invalid = store::create_segment_with_planner_mode(
        pool,
        "mode_bad",
        None,
        "dynamic",
        Some(rule.clone()),
        Some("bogus"),
        None,
    )
    .await;
    let error = invalid.expect_err("invalid planner_mode must be rejected");
    assert!(
        matches!(
            &error,
            open_engage_storage::StorageError::Invalid(message)
                if message.contains("segment_planner_mode.invalid")
        ),
        "unexpected error: {error}"
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_defs WHERE name='mode_bad'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(count, 0, "invalid create must not insert a segment");

    let runs_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_runs WHERE segment_id=$1")
            .bind(planned.segment_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let jobs_before: i64 = sqlx::query_scalar("SELECT count(*) FROM delivery.jobs")
        .fetch_one(pool)
        .await
        .unwrap();
    let updated = store::update_segment_with_planner_mode(
        pool,
        planned.segment_id,
        None,
        None,
        None,
        Some("legacy"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(updated.planner_mode, "legacy");
    assert_eq!(
        updated.rule_version, planned.rule_version,
        "planner_mode change must not bump rule_version"
    );
    let runs_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_runs WHERE segment_id=$1")
            .bind(planned.segment_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let jobs_after: i64 = sqlx::query_scalar("SELECT count(*) FROM delivery.jobs")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(
        (runs_before, jobs_before),
        (runs_after, jobs_after),
        "planner_mode change must not enqueue backfill"
    );

    let invalid_update = store::update_segment_with_planner_mode(
        pool,
        planned.segment_id,
        None,
        None,
        None,
        Some("bogus"),
        None,
    )
    .await;
    let error = invalid_update.expect_err("invalid planner_mode update must be rejected");
    assert!(
        matches!(
            &error,
            open_engage_storage::StorageError::Invalid(message)
                if message.contains("segment_planner_mode.invalid")
        ),
        "unexpected error: {error}"
    );
    let unchanged = store::get_segment(pool, planned.segment_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.planner_mode, "legacy");

    let updated_rule = store::update_segment(
        pool,
        planned.segment_id,
        None,
        None,
        Some(json!({"type":"attribute","attribute":"country","op":"eq","value":"US"})),
        None,
    )
    .await
    .unwrap();
    assert_eq!(updated_rule.rule_version, planned.rule_version + 1);
    assert_eq!(
        updated_rule.planner_mode, "legacy",
        "rule update must preserve planner_mode"
    );
    let untouched = store::update_segment(
        pool,
        planned.segment_id,
        Some("renamed mode segment"),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(untouched.planner_mode, "legacy");

    assert_eq!(
        segments::resolve_evaluator_mode("inherit", EvaluatorMode::Planned).unwrap(),
        EvaluatorMode::Planned
    );
    assert_eq!(
        segments::resolve_evaluator_mode("inherit", EvaluatorMode::Legacy).unwrap(),
        EvaluatorMode::Legacy
    );
    assert_eq!(
        segments::resolve_evaluator_mode("legacy", EvaluatorMode::Planned).unwrap(),
        EvaluatorMode::Legacy
    );
    assert_eq!(
        segments::resolve_evaluator_mode("planned", EvaluatorMode::Legacy).unwrap(),
        EvaluatorMode::Planned
    );
    let err = segments::resolve_evaluator_mode("bogus", EvaluatorMode::Legacy)
        .expect_err("invalid planner_mode must fail resolution");
    assert!(
        matches!(
            &err,
            EngineError::InvalidInput(message)
                if message.contains("segment_planner_mode.invalid")
        ),
        "unexpected error: {err}"
    );
    assert_eq!(
        segments::evaluator_mode_for_segment(&default, EvaluatorMode::Planned).unwrap(),
        EvaluatorMode::Planned
    );
    assert_eq!(
        segments::evaluator_mode_for_segment(&legacy, EvaluatorMode::Planned).unwrap(),
        EvaluatorMode::Legacy
    );
    assert_eq!(
        segments::evaluator_mode_for_segment(&planned, EvaluatorMode::Legacy).unwrap(),
        EvaluatorMode::Planned
    );
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn planner_mode_overrides_global_default_in_dirty_reconcile_and_capture() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let u1 = "usr_mode_01";
    let u2 = "usr_mode_02";
    let u3 = "usr_mode_03";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"TR"})).await;

    let good_rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let bad_rule = json!({"type":"or","children":[]});
    let legacy_good = store::create_segment_with_planner_mode(
        pool,
        "mode_dirty_legacy",
        None,
        "dynamic",
        Some(good_rule.clone()),
        Some("legacy"),
        None,
    )
    .await
    .unwrap();
    let planned_good = store::create_segment_with_planner_mode(
        pool,
        "mode_dirty_planned",
        None,
        "dynamic",
        Some(good_rule.clone()),
        Some("planned"),
        None,
    )
    .await
    .unwrap();
    // Default global mode is Legacy: explicit planned segments still use the
    // planned evaluator while explicit legacy segments use legacy evaluation,
    // combined atomically per user in the ordinary dirty chunk path.
    for user in [u1, u2] {
        store::upsert_dirty(pool, user, &[], "event").await.unwrap();
    }
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Legacy)
        .await
        .unwrap();
    let expected = vec![u1.to_string(), u2.to_string()];
    assert_eq!(members(pool, legacy_good.segment_id).await, expected);
    assert_eq!(members(pool, planned_good.segment_id).await, expected);
    let consumed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1)",
    )
    .bind(vec![u1, u2])
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        consumed, 0,
        "successful mixed legacy+planned dirty rows consume"
    );

    let planned_bad = store::create_segment_with_planner_mode(
        pool,
        "mode_dirty_planned_bad",
        None,
        "dynamic",
        Some(bad_rule.clone()),
        Some("planned"),
        None,
    )
    .await
    .unwrap();
    let legacy_bad = store::create_segment_with_planner_mode(
        pool,
        "mode_dirty_legacy_bad",
        None,
        "dynamic",
        Some(bad_rule.clone()),
        Some("legacy"),
        None,
    )
    .await
    .unwrap();

    // A targeted dirty row sees per-segment errors (invalid planned rule and
    // invalid planner_mode) while still applying the good legacy+planned segments.
    seed_profile(pool, u3, json!({"country":"TR"})).await;
    sqlx::query(
        "ALTER TABLE segments.segment_defs DROP CONSTRAINT segment_defs_planner_mode_check",
    )
    .execute(pool)
    .await
    .unwrap();
    let bad_mode = store::create_segment_with_planner_mode(
        pool,
        "mode_dirty_bogus",
        None,
        "dynamic",
        Some(good_rule.clone()),
        Some("inherit"),
        None,
    )
    .await
    .unwrap();
    sqlx::query("UPDATE segments.segment_defs SET planner_mode='bogus' WHERE segment_id=$1")
        .bind(bad_mode.segment_id)
        .execute(pool)
        .await
        .unwrap();
    store::upsert_dirty(
        pool,
        u3,
        &[
            legacy_good.segment_id,
            planned_good.segment_id,
            planned_bad.segment_id,
            legacy_bad.segment_id,
            bad_mode.segment_id,
        ],
        "event",
    )
    .await
    .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Legacy)
        .await
        .unwrap();
    assert_eq!(
        members(pool, legacy_good.segment_id).await,
        vec![u1.to_string(), u2.to_string(), u3.to_string()]
    );
    assert_eq!(
        members(pool, planned_good.segment_id).await,
        vec![u1.to_string(), u2.to_string(), u3.to_string()]
    );
    assert!(members(pool, planned_bad.segment_id).await.is_empty());
    assert!(members(pool, bad_mode.segment_id).await.is_empty());
    assert!(members(pool, legacy_bad.segment_id).await.is_empty());
    let (last_error, attempts): (Option<String>, i32) = sqlx::query_as(
        "SELECT last_error, attempts FROM segments.segment_dirty_users WHERE user_id=$1",
    )
    .bind(u3)
    .fetch_one(pool)
    .await
    .unwrap();
    let error = last_error.expect("mixed dirty errors recorded");
    assert!(
        error.contains(&planned_bad.segment_id.to_string())
            && error.contains("segment_plan.invalid_rule"),
        "planned compile error missing: {error}"
    );
    assert!(
        error.contains(&bad_mode.segment_id.to_string())
            && error.contains("segment_planner_mode.invalid"),
        "mode resolution error missing: {error}"
    );
    assert!(
        !error.contains(&legacy_bad.segment_id.to_string()),
        "{error}"
    );
    assert_eq!(attempts, 1);

    // Default global Planned still honors explicit legacy override: the same
    // malformed rule that errors under planned is evaluated as false under legacy.
    let u4 = "usr_mode_04";
    seed_profile(pool, u4, json!({"country":"TR"})).await;
    store::upsert_dirty(pool, u4, &[legacy_bad.segment_id], "event")
        .await
        .unwrap();
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    let u4_dirty: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_dirty_users WHERE user_id=$1")
            .bind(u4)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(u4_dirty, 0, "legacy override must not fail planned compile");

    // Reconcile resolves the segment mode after loading the definition.
    let rec_planned_bad = store::create_segment_with_planner_mode(
        pool,
        "mode_rec_planned_bad",
        None,
        "dynamic",
        Some(bad_rule.clone()),
        Some("planned"),
        None,
    )
    .await
    .unwrap();
    let rec_legacy_bad = store::create_segment_with_planner_mode(
        pool,
        "mode_rec_legacy_bad",
        None,
        "dynamic",
        Some(bad_rule.clone()),
        Some("legacy"),
        None,
    )
    .await
    .unwrap();
    let rec_error = segments::reconcile_segment_with_mode(
        pool,
        rec_planned_bad.segment_id,
        None,
        EvaluatorMode::Legacy,
    )
    .await
    .expect_err("planned override must reject malformed rule during reconcile");
    assert!(
        matches!(
            &rec_error,
            EngineError::InvalidInput(message) if message.contains("segment_plan.invalid_rule")
        ),
        "unexpected reconcile error: {rec_error}"
    );
    let rec_legacy = segments::reconcile_segment_with_mode(
        pool,
        rec_legacy_bad.segment_id,
        None,
        EvaluatorMode::Planned,
    )
    .await
    .unwrap();
    assert_eq!(rec_legacy, (4, 0, 0, 0));
    assert!(members(pool, rec_legacy_bad.segment_id).await.is_empty());

    // Capture resolves the target mode after locking the definition.
    let cap_planned_bad = store::create_segment_with_planner_mode(
        pool,
        "mode_cap_planned_bad",
        None,
        "static",
        Some(bad_rule.clone()),
        Some("planned"),
        None,
    )
    .await
    .unwrap();
    let cap_error = segments::capture_rule_snapshot_with_mode(
        pool,
        cap_planned_bad.segment_id,
        EvaluatorMode::Legacy,
    )
    .await
    .expect_err("planned override must reject malformed snapshot rule");
    assert!(
        matches!(
            &cap_error,
            EngineError::InvalidInput(message) if message.contains("segment_plan.invalid_rule")
        ),
        "unexpected capture error: {cap_error}"
    );
    let cap_legacy_bad = store::create_segment_with_planner_mode(
        pool,
        "mode_cap_legacy_bad",
        None,
        "static",
        Some(bad_rule),
        Some("legacy"),
        None,
    )
    .await
    .unwrap();
    let cap_legacy = segments::capture_rule_snapshot_with_mode(
        pool,
        cap_legacy_bad.segment_id,
        EvaluatorMode::Planned,
    )
    .await
    .unwrap();
    assert_eq!(cap_legacy, (4, 0));
    assert!(members(pool, cap_legacy_bad.segment_id).await.is_empty());
    let cap_planned_good = store::create_segment_with_planner_mode(
        pool,
        "mode_cap_planned_good",
        None,
        "static",
        Some(good_rule),
        Some("planned"),
        None,
    )
    .await
    .unwrap();
    let cap_good = segments::capture_rule_snapshot_with_mode(
        pool,
        cap_planned_good.segment_id,
        EvaluatorMode::Legacy,
    )
    .await
    .unwrap();
    assert_eq!(cap_good, (4, 4));
    assert_eq!(
        members(pool, cap_planned_good.segment_id).await,
        vec![
            u1.to_string(),
            u2.to_string(),
            u3.to_string(),
            u4.to_string()
        ]
    );
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn due_expiry_scheduler_handles_more_than_sweep_page_without_legacy_cursor() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let users: Vec<String> = (1..=60).map(|n| format!("usr_due_{n:03}")).collect();
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) \
         SELECT u, '{}'::jsonb FROM unnest($1::text[]) AS u",
    )
    .bind(&users)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
         SELECT clock_timestamp() - interval '500 milliseconds', uuidv7(), u, 'trial' \
         FROM unnest($1::text[]) AS u",
    )
    .bind(&users)
    .execute(pool)
    .await
    .unwrap();
    let user_refs: Vec<&str> = users.iter().map(String::as_str).collect();
    store::upsert_dirty_batch(pool, &user_refs, &[], "event")
        .await
        .unwrap();
    let rule = json!({"type":"event","event":"trial","window":"PT2S","op":"gte","count":1});
    let seg = store::create_segment_with_expiry_mode(
        pool,
        "due60",
        None,
        "dynamic",
        Some(rule),
        Some("due"),
        None,
    )
    .await
    .unwrap();
    let claimed = segments::dirty_evaluator_task(
        pool,
        EvaluatorMode::Planned,
        store::SegmentRuntime::Legacy,
        100,
    )
    .await
    .unwrap();
    assert_eq!(claimed, 60);
    assert_eq!(members(pool, seg.segment_id).await.len(), 60);
    let due_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_window_due \
         WHERE segment_id=$1 AND due_at IS NOT NULL",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(due_rows, 60);
    let backlog = open_engage_storage::metrics::window_due_backlog(pool)
        .await
        .unwrap();
    assert_eq!(backlog.pending + backlog.scheduled, 60);
    assert_eq!(backlog.scheduled, 60);
    let wait_ms: f64 = sqlx::query_scalar(
        "SELECT GREATEST(EXTRACT(EPOCH FROM (max(due_at) - clock_timestamp())) \
           * 1000 + 150, 0)::float8 FROM segments.segment_window_due WHERE segment_id=$1",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(wait_ms.ceil() as u64)).await;
    // One tick claims all 60 due rows (the legacy sweep only handled 50/tick).
    segments::tick_with_mode(pool, &cfg(), EvaluatorMode::Planned)
        .await
        .unwrap();
    assert!(members(pool, seg.segment_id).await.is_empty());
    let due_left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_window_due WHERE segment_id=$1",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(due_left, 0);
    let sweep_cursor: Option<String> =
        sqlx::query_scalar("SELECT after_user_id FROM segments.sweep_cursor")
            .fetch_optional(pool)
            .await
            .unwrap()
            .flatten();
    assert!(
        sweep_cursor.is_none(),
        "due mode must not advance the legacy sweep cursor"
    );
    let dirty_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM segments.segment_dirty_users")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(dirty_rows, 0);
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn due_expiry_scheduler_advances_to_next_qualifying_event() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let user = "usr_due_advance";
    seed_profile(pool, user, json!({})).await;
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES \
         (clock_timestamp() - interval '1500 milliseconds', uuidv7(), $1, 'trial'), \
         (clock_timestamp() - interval '500 milliseconds', uuidv7(), $1, 'trial')",
    )
    .bind(user)
    .execute(pool)
    .await
    .unwrap();
    store::upsert_dirty(pool, user, &[], "event").await.unwrap();
    let rule = json!({"type":"event","event":"trial","window":"PT2S","op":"gte","count":1});
    let seg = store::create_segment_with_expiry_mode(
        pool,
        "due-advance",
        None,
        "dynamic",
        Some(rule),
        Some("due"),
        None,
    )
    .await
    .unwrap();
    let claimed = segments::dirty_evaluator_task(
        pool,
        EvaluatorMode::Legacy,
        store::SegmentRuntime::Legacy,
        10,
    )
    .await
    .unwrap();
    assert_eq!(claimed, 1);
    assert_eq!(members(pool, seg.segment_id).await, vec![user.to_string()]);
    let first_due: DateTime<Utc> = sqlx::query_scalar(
        "SELECT due_at FROM segments.segment_window_due WHERE segment_id=$1 AND user_id=$2",
    )
    .bind(seg.segment_id)
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    let wait_ms: f64 = sqlx::query_scalar(
        "SELECT GREATEST(EXTRACT(EPOCH FROM (max(due_at) - clock_timestamp())) \
           * 1000 + 150, 0)::float8 FROM segments.segment_window_due WHERE segment_id=$1",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(wait_ms.ceil() as u64)).await;

    let first = segments::run_expiry_scheduler(
        pool,
        segments::ExpiryMode::Legacy,
        store::SegmentRuntime::Legacy,
        10,
    )
    .await
    .unwrap();
    assert_eq!(first.claimed, 1);
    assert_eq!(members(pool, seg.segment_id).await, vec![user.to_string()]);
    let next_due: DateTime<Utc> = sqlx::query_scalar(
        "SELECT due_at FROM segments.segment_window_due WHERE segment_id=$1 AND user_id=$2",
    )
    .bind(seg.segment_id)
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        next_due > first_due,
        "due time must advance to the next qualifying event"
    );
    let (reason, target_ids): (String, Vec<Uuid>) = sqlx::query_as(
        "SELECT reason, segment_ids FROM segments.segment_dirty_users WHERE user_id=$1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(reason, "absence_sweep");
    assert_eq!(target_ids, vec![seg.segment_id]);

    let wait_ms: f64 = sqlx::query_scalar(
        "SELECT GREATEST(EXTRACT(EPOCH FROM (max(due_at) - clock_timestamp())) \
           * 1000 + 150, 0)::float8 FROM segments.segment_window_due WHERE segment_id=$1",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(wait_ms.ceil() as u64)).await;
    let second = segments::run_expiry_scheduler(
        pool,
        segments::ExpiryMode::Legacy,
        store::SegmentRuntime::Legacy,
        10,
    )
    .await
    .unwrap();
    assert_eq!(second.claimed, 1);
    let due_left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_window_due WHERE segment_id=$1",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(due_left, 0);
    let consumed = segments::dirty_evaluator_task(
        pool,
        EvaluatorMode::Legacy,
        store::SegmentRuntime::Legacy,
        10,
    )
    .await
    .unwrap();
    assert_eq!(consumed, 1);
    assert!(members(pool, seg.segment_id).await.is_empty());
    db.teardown().await.unwrap();
}

#[tokio::test]
async fn fenced_reconcile_detects_drift_and_rejects_stale_completion() {
    let db = TestDb::fresh().await.unwrap();
    let pool = &db.pool;
    let u1 = "usr_fr_01";
    let u2 = "usr_fr_02";
    let u3 = "usr_fr_03";
    seed_profile(pool, u1, json!({"country":"TR"})).await;
    seed_profile(pool, u2, json!({"country":"US"})).await;
    seed_profile(pool, u3, json!({"country":"TR"})).await;
    let rule_tr = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
    let seg = store::create_segment(pool, "fenced_rec", None, "dynamic", Some(rule_tr), None)
        .await
        .unwrap();
    let epoch = seg.rule_version;
    let rec = segments::Reconcile::with_mode(pool, seg.segment_id, EvaluatorMode::Planned);
    let first = rec.run_fenced(epoch).await.unwrap();
    assert_eq!(first.evaluated, 3);
    assert_eq!(first.added, 2);
    assert_eq!(first.removed, 0);
    assert_eq!(first.member_count, 2);
    assert_eq!(first.drift_users, 2);
    assert_eq!(
        members(pool, seg.segment_id).await,
        vec![u1.to_string(), u3.to_string()]
    );
    let idempotent = rec.run_fenced(epoch).await.unwrap();
    assert_eq!(
        (
            idempotent.added,
            idempotent.removed,
            idempotent.drift_users,
            idempotent.member_count
        ),
        (0, 0, 0, 2)
    );
    // Introduce drift by removing a member row behind the evaluator's back.
    sqlx::query("DELETE FROM segments.segment_membership WHERE segment_id=$1 AND user_id=$2")
        .bind(seg.segment_id)
        .bind(u3)
        .execute(pool)
        .await
        .unwrap();
    let drift = rec.run_fenced(epoch).await.unwrap();
    assert_eq!(drift.added, 1);
    assert_eq!(drift.removed, 0);
    assert_eq!(drift.drift_users, 1);
    assert_eq!(
        members(pool, seg.segment_id).await,
        vec![u1.to_string(), u3.to_string()]
    );
    let freshness = open_engage_storage::metrics::segment_freshness(pool)
        .await
        .unwrap();
    assert_eq!(freshness.drift_users, 1);

    // Block the page write on the user epoch lock, then bump the rule version.
    // The in-flight run must fail as stale and commit no membership changes.
    let mut epoch_lock = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO segments.segment_user_epochs (user_key, generation) \
         VALUES (sha256(convert_to($1,'UTF8')), 0) ON CONFLICT DO NOTHING",
    )
    .bind(u1)
    .execute(&mut *epoch_lock)
    .await
    .unwrap();
    let _: i64 = sqlx::query_scalar(
        "SELECT generation FROM segments.segment_user_epochs \
         WHERE user_key=sha256(convert_to($1,'UTF8')) FOR UPDATE",
    )
    .bind(u1)
    .fetch_one(&mut *epoch_lock)
    .await
    .unwrap();
    let pool_clone = pool.clone();
    let segment_id = seg.segment_id;
    let inflight = tokio::spawn(async move {
        segments::Reconcile::with_mode(&pool_clone, segment_id, EvaluatorMode::Planned)
            .run_fenced(epoch)
            .await
    });
    let mut started = false;
    for _ in 0..200 {
        let running: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_runs \
             WHERE segment_id=$1 AND rule_version=$2 AND status='running'",
        )
        .bind(seg.segment_id)
        .bind(epoch)
        .fetch_one(pool)
        .await
        .unwrap();
        if running > 0 {
            started = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(started, "fenced reconcile did not start its run");
    store::update_segment(
        pool,
        seg.segment_id,
        None,
        None,
        Some(json!({"type":"attribute","attribute":"country","op":"eq","value":"US"})),
        None,
    )
    .await
    .unwrap();
    epoch_lock.commit().await.unwrap();
    let stale_error = inflight
        .await
        .unwrap()
        .expect_err("stale completion must be rejected");
    assert!(
        matches!(
            &stale_error,
            EngineError::Conflict(message) if message.contains("segment_reconcile.stale_epoch")
        ),
        "unexpected stale error: {stale_error}"
    );
    let superseded_runs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM segments.segment_runs \
         WHERE segment_id=$1 AND status='failed' AND error='superseded_by_newer_rule_version'",
    )
    .bind(seg.segment_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(superseded_runs, 1);
    let freshness = open_engage_storage::metrics::segment_freshness(pool)
        .await
        .unwrap();
    assert_eq!(freshness.stale_versions, 1);

    let stale_epoch = rec.run_fenced(epoch).await.expect_err("old epoch");
    assert!(
        matches!(&stale_epoch, EngineError::Conflict(message)
            if message.contains("segment_reconcile.stale_epoch")),
        "unexpected stale epoch error: {stale_epoch}"
    );
    let fresh_epoch = store::get_segment(pool, seg.segment_id)
        .await
        .unwrap()
        .unwrap()
        .rule_version;
    assert_eq!(fresh_epoch, epoch + 1);
    let fresh = rec.run_fenced(fresh_epoch).await.unwrap();
    assert_eq!(fresh.member_count, 1);
    assert_eq!(members(pool, seg.segment_id).await, vec![u2.to_string()]);
    db.teardown().await.unwrap();
}
