#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};

use open_engage_domain::{PhysicalStrategy, PlanStats};
use open_engage_engine::segments::{self, EvaluatorMode};
use open_engage_engine::EngineError;
use open_engage_testkit::TestDb;
use serde_json::json;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

#[derive(Default)]
struct FieldCollector {
    values: Vec<String>,
}

impl Visit for FieldCollector {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.values.push(format!("{}={value}", field.name()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.values.push(format!("{}={value:?}", field.name()));
    }
}

#[derive(Clone, Default)]
struct CaptureSubscriber {
    events: Arc<Mutex<Vec<String>>>,
}

impl Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = FieldCollector::default();
        event.record(&mut fields);
        let line = format!(
            "{} {} {}",
            event.metadata().level(),
            event.metadata().target(),
            fields.values.join(" ")
        );
        self.events.lock().expect("capture lock").push(line);
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[tokio::test]
async fn explain_and_plan_strategy_counters_are_side_effect_free_and_exact() {
    let subscriber = CaptureSubscriber::default();
    let captured = subscriber.events.clone();
    tracing::subscriber::set_global_default(subscriber).expect("install capture subscriber");

    let initial = segments::plan_strategy_counts();
    assert_eq!(
        initial.keys().copied().collect::<Vec<_>>(),
        vec!["bitmap", "columnar_scan", "pg_sql", "projection"],
        "all four plan strategies are registered"
    );
    for strategy in ["pg_sql", "columnar_scan", "bitmap", "projection"] {
        assert_eq!(initial[strategy], 0, "fresh process counter starts at zero");
    }

    let rule = json!({
        "type":"and",
        "children":[
            {"type":"attribute","attribute":"sensitive_email","op":"eq","value":"person@example.com"},
            {"type":"event","event":"order_paid","window":"P30D","op":"gte","count":0}
        ]
    });
    let plan = segments::explain_rule(&rule).expect("explain prod plan");
    assert_eq!(plan.strategy, PhysicalStrategy::PgSql);
    assert_eq!(plan.steps.len(), 3);
    assert!(plan
        .steps
        .iter()
        .all(|step| step.strategy == PhysicalStrategy::PgSql));
    assert!(plan.steps.iter().all(|step| !step.reason.is_empty()));
    assert_eq!(
        segments::plan_strategy_counts(),
        initial,
        "explain must not increment production strategy counters"
    );

    let normalized = json!({
        "type":"event","event":"order_paid","window":"P30D","op":"eq","count":2,"filters":null
    });
    let normalized_plan = segments::explain_rule(&normalized).expect("compat normalization");
    assert_eq!(normalized_plan.strategy, PhysicalStrategy::PgSql);

    let event_rule = json!({
        "type":"event","event":"order_paid","window":"P30D","op":"gte","count":1
    });
    let mut projection_stats = PlanStats::pg_sql(0);
    projection_stats.projection_available = true;
    projection_stats.projection_fresh = true;
    let projected = segments::explain_rule_with_stats(&event_rule, &projection_stats)
        .expect("projection hook explanation");
    assert_eq!(projected.strategy, PhysicalStrategy::Projection);
    assert_eq!(projected.steps[0].strategy, PhysicalStrategy::Projection);

    let mut columnar_stats = PlanStats::pg_sql(50_001);
    columnar_stats.columnar_available = true;
    let columnar = segments::explain_rule_with_stats(&event_rule, &columnar_stats)
        .expect("columnar hook explanation");
    assert_eq!(columnar.strategy, PhysicalStrategy::ColumnarScan);

    let mut bitmap_stats = PlanStats::pg_sql(10_000);
    bitmap_stats.bitmap_available = true;
    let bitmap =
        segments::explain_rule_with_stats(&rule, &bitmap_stats).expect("bitmap hook explanation");
    assert_eq!(bitmap.strategy, PhysicalStrategy::Bitmap);
    assert_eq!(bitmap.steps[0].strategy, PhysicalStrategy::Bitmap);
    assert!(bitmap
        .steps
        .iter()
        .skip(1)
        .all(|step| step.strategy == PhysicalStrategy::PgSql));
    assert_eq!(
        segments::plan_strategy_counts(),
        initial,
        "custom-stat explanations must not increment production strategy counters"
    );

    let invalid = segments::explain_rule(&json!({"type":"or","children":[]}))
        .expect_err("malformed rule must not explain");
    assert!(
        matches!(
            &invalid,
            EngineError::InvalidInput(message) if message.contains("segment_plan.invalid_rule")
        ),
        "unexpected explain error: {invalid}"
    );
    assert_eq!(segments::plan_strategy_counts(), initial);

    let db = TestDb::fresh().await.unwrap();
    let user = "usr_obs_plan";
    sqlx::query("INSERT INTO identity.profiles(user_id, attributes) VALUES ($1, $2)")
        .bind(user)
        .bind(json!({"sensitive_email":"person@example.com"}))
        .execute(&db.pool)
        .await
        .unwrap();
    let before = segments::plan_strategy_counts();
    let matched =
        segments::evaluate_profile_with_mode(&db.pool, user, &rule, EvaluatorMode::Planned)
            .await
            .unwrap();
    assert!(matched, "attribute current state matches the compiled plan");
    let after = segments::plan_strategy_counts();
    let expected_steps = plan.steps.len() as u64;
    for strategy in ["pg_sql", "columnar_scan", "bitmap", "projection"] {
        let delta = after[strategy] - before[strategy];
        if strategy == "pg_sql" {
            assert_eq!(
                delta, expected_steps,
                "one increment per compiled plan step"
            );
        } else {
            assert_eq!(delta, 0, "unused strategies stay zero");
        }
    }

    let events = captured.lock().expect("capture lock").clone();
    let plan_events: Vec<&String> = events
        .iter()
        .filter(|event| event.contains("segment rule plan"))
        .collect();
    assert_eq!(
        plan_events.len(),
        1,
        "one structured plan debug event: {events:?}"
    );
    let line = plan_events[0];
    assert!(line.contains("pg_sql"), "strategy missing: {line}");
    assert!(
        line.contains("attribute_current_state_pg_sql"),
        "step reason missing: {line}"
    );
    assert!(
        line.contains("event_hot_log_bounded_pg_sql"),
        "event step reason missing: {line}"
    );
    assert!(
        !line.contains("sensitive_email") && !line.contains("person@example.com"),
        "plan log must not contain rule paths or values: {line}"
    );
    db.teardown().await.unwrap();
}
