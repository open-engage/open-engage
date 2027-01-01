#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_domain::{
    AttributeOp, ConsentChannel, ConsentPurpose, ConsentStatus, EventCountOp, EventFilter,
    EventPredicate, FilterOp, LogicalPlan, PhysicalStrategy, PlanError, PlanStats, Planner,
    RollingWindow, RuleAst, RuleCompiler, BITMAP_MIN_CANDIDATES, BOUNDED_CANDIDATE_LIMIT,
    HOT_LOG_WINDOW_SECS,
};
use serde_json::{json, Value};

fn parse(rule: Value) -> RuleAst {
    serde_json::from_value(rule).expect("valid Rule AST v1")
}

#[test]
fn rule_ast_round_trips_complex_rule_with_all_node_types() {
    let rule = json!({
        "type": "and",
        "children": [
            {"type": "attribute", "attribute": "profile.tier", "op": "in", "value": ["gold", "silver"]},
            {"type": "event", "event": "order_paid", "window": "P7D", "op": "gte", "count": 2,
             "filters": [
                {"property": "currency", "op": "eq", "value": "USD"},
                {"property": "total", "op": "gte", "value": 100.5},
                {"property": "coupon", "op": "exists", "value": false}
             ]},
            {"type": "or", "children": [
                {"type": "consent", "channel": "in_app", "purpose": "marketing", "status": "granted"},
                {"type": "not", "child": {"type": "attribute", "attribute": "score", "op": "lte", "value": 10}}
            ]}
        ]
    });
    let ast = parse(rule.clone());
    let encoded = serde_json::to_value(&ast).expect("serialize AST");
    assert_eq!(encoded, rule);
    assert_eq!(parse(encoded), ast);
}

#[test]
fn rule_ast_omits_absent_event_filters_and_preserves_empty_filter_list_rejection() {
    let ast =
        parse(json!({"type":"event","event":"order_paid","window":"PT1H","op":"eq","count":0}));
    let encoded = serde_json::to_value(&ast).expect("serialize AST");
    assert!(encoded.get("filters").is_none(), "{encoded}");
    assert!(serde_json::from_value::<RuleAst>(json!({
        "type":"event","event":"order_paid","window":"PT1H","op":"eq","count":0,"filters":null
    }))
    .is_err());
}

#[test]
fn attribute_missing_value_defaults_to_null_and_keeps_ast_validation() {
    let ast = parse(json!({"type":"attribute","attribute":"plan","op":"eq"}));
    assert_eq!(
        ast,
        RuleAst::Attribute {
            attribute: "plan".parse().unwrap(),
            op: AttributeOp::Eq,
            value: Value::Null,
        }
    );
    assert_eq!(
        serde_json::to_value(&ast).unwrap(),
        json!({"type":"attribute","attribute":"plan","op":"eq","value":null})
    );
    assert!(
        parse(json!({"type":"attribute","attribute":"plan","op":"neq"})).eq(&RuleAst::Attribute {
            attribute: "plan".parse().unwrap(),
            op: AttributeOp::Neq,
            value: Value::Null,
        })
    );
    assert!(serde_json::from_value::<RuleAst>(
        json!({"type":"attribute","attribute":"plan","op":"in"})
    )
    .is_err());
}

#[test]
fn compiler_lowers_each_into_logical_plan_shape_in_order() {
    let ast = parse(json!({
        "type": "and",
        "children": [
            {"type": "attribute", "attribute": "profile.tier", "op": "eq", "value": "gold"},
            {"type": "event", "event": "order_paid", "window": "P7D", "op": "gte", "count": 2,
             "filters": [
                {"property": "currency", "op": "eq", "value": "USD"},
                {"property": "total", "op": "gte", "value": 100}
             ]},
            {"type": "not", "child": {
                "type": "consent", "channel": "email", "purpose": "marketing", "status": "revoked"
            }}
        ]
    }));
    let plan = RuleCompiler::compile(&ast);
    assert_eq!(
        plan,
        LogicalPlan::And(vec![
            LogicalPlan::AttributeFilter {
                path: "profile.tier".to_string(),
                op: AttributeOp::Eq,
                value: json!("gold"),
            },
            LogicalPlan::EventCount {
                predicate: EventPredicate {
                    event: "order_paid".to_string(),
                    window_secs: 7 * 86_400,
                    filters: vec![
                        EventFilter {
                            property: "currency".to_string(),
                            op: FilterOp::Eq,
                            value: json!("USD"),
                        },
                        EventFilter {
                            property: "total".to_string(),
                            op: FilterOp::Gte,
                            value: json!(100),
                        },
                    ],
                },
                window_secs: 7 * 86_400,
                op: EventCountOp::Gte,
                count: 2,
            },
            LogicalPlan::Not(Box::new(LogicalPlan::ConsentFilter {
                channel: "email".to_string(),
                purpose: "marketing".to_string(),
                status: "revoked".to_string(),
            })),
        ])
    );
}

#[test]
fn compiler_lowers_single_leaves_and_groups() {
    let attr = parse(json!({"type":"attribute","attribute":"a","op":"exists","value":true}));
    assert_eq!(
        RuleCompiler::compile(&attr),
        LogicalPlan::AttributeFilter {
            path: "a".to_string(),
            op: AttributeOp::Exists,
            value: json!(true),
        }
    );
    let event =
        parse(json!({"type":"event","event":"opened","window":"P30D","op":"lte","count":4}));
    assert_eq!(
        RuleCompiler::compile(&event),
        LogicalPlan::EventCount {
            predicate: EventPredicate {
                event: "opened".to_string(),
                window_secs: 30 * 86_400,
                filters: Vec::new(),
            },
            window_secs: 30 * 86_400,
            op: EventCountOp::Lte,
            count: 4,
        }
    );
    let consent = RuleAst::Consent {
        channel: ConsentChannel::Sms,
        purpose: ConsentPurpose::try_new("marketing").unwrap(),
        status: ConsentStatus::Denied,
    };
    assert_eq!(
        RuleCompiler::compile(&consent),
        LogicalPlan::ConsentFilter {
            channel: "sms".to_string(),
            purpose: "marketing".to_string(),
            status: "denied".to_string(),
        }
    );
    let window = RollingWindow::try_new("PT1H").unwrap();
    assert_eq!(window.as_secs(), 3_600);
    let or = parse(json!({"type":"or","children":[
        {"type":"attribute","attribute":"a","op":"eq","value":1},
        {"type":"attribute","attribute":"b","op":"neq","value":2}
    ]}));
    assert!(matches!(RuleCompiler::compile(&or), LogicalPlan::Or(children) if children.len() == 2));
}

fn attribute_plan() -> LogicalPlan {
    LogicalPlan::AttributeFilter {
        path: "plan".to_string(),
        op: AttributeOp::Eq,
        value: json!("gold"),
    }
}

fn event_plan(window_secs: i64) -> LogicalPlan {
    LogicalPlan::EventCount {
        predicate: EventPredicate {
            event: "order_paid".to_string(),
            window_secs,
            filters: Vec::new(),
        },
        window_secs,
        op: EventCountOp::Gte,
        count: 1,
    }
}

#[test]
fn planner_selects_pg_sql_for_current_state_and_bounded_hot_log() {
    let stats = PlanStats::pg_sql(100);
    for plan in [
        LogicalPlan::ScanProfiles,
        attribute_plan(),
        LogicalPlan::ConsentFilter {
            channel: "email".to_string(),
            purpose: "marketing".to_string(),
            status: "granted".to_string(),
        },
        event_plan(7 * 86_400),
    ] {
        let physical = Planner::physical_plan(&plan, &stats);
        assert_eq!(physical.strategy, PhysicalStrategy::PgSql, "{plan:?}");
        assert_eq!(physical.logical, plan);
        assert_eq!(physical.steps.len(), 1);
        assert_eq!(physical.steps[0].strategy, PhysicalStrategy::PgSql);
        assert_eq!(physical.steps[0].fallback_from, None);
        assert_eq!(physical.estimated_rows, Some(100));
        assert!(physical.ensure_executable().is_ok());
    }
    let boundary = PlanStats::pg_sql(BOUNDED_CANDIDATE_LIMIT);
    assert_eq!(
        Planner::physical_plan(&event_plan(HOT_LOG_WINDOW_SECS), &boundary).strategy,
        PhysicalStrategy::PgSql
    );
    let empty = Planner::physical_plan(&attribute_plan(), &PlanStats::pg_sql(0));
    assert_eq!(empty.estimated_rows, None);
}

#[test]
fn planner_selects_columnar_projection_and_sql_fallback_for_event_windows() {
    let historical = event_plan(HOT_LOG_WINDOW_SECS + 1);
    let large_bounded = PlanStats {
        candidate_estimate: BOUNDED_CANDIDATE_LIMIT + 1,
        columnar_available: true,
        ..PlanStats::pg_sql(BOUNDED_CANDIDATE_LIMIT + 1)
    };
    let columnar = Planner::physical_plan(&historical, &large_bounded);
    assert_eq!(columnar.strategy, PhysicalStrategy::ColumnarScan);
    assert_eq!(columnar.steps[0].fallback_from, None);
    assert_eq!(
        columnar.ensure_executable(),
        Err(PlanError::UnsupportedStrategy(
            PhysicalStrategy::ColumnarScan
        ))
    );

    let stats = PlanStats {
        candidate_estimate: 50,
        columnar_available: true,
        projection_available: true,
        projection_fresh: true,
        bitmap_available: false,
        ..PlanStats::pg_sql(50)
    };
    let projection = Planner::physical_plan(&event_plan(7 * 86_400), &stats);
    assert_eq!(projection.strategy, PhysicalStrategy::Projection);
    assert_eq!(
        projection.ensure_executable(),
        Err(PlanError::UnsupportedStrategy(PhysicalStrategy::Projection))
    );

    let stale = PlanStats {
        projection_fresh: false,
        ..stats
    };
    let stale_plan = Planner::physical_plan(&event_plan(7 * 86_400), &stale);
    assert_eq!(stale_plan.strategy, PhysicalStrategy::PgSql);
    assert!(stale_plan.ensure_executable().is_ok());

    let fallback_stats = PlanStats {
        candidate_estimate: BOUNDED_CANDIDATE_LIMIT + 1,
        columnar_available: false,
        ..PlanStats::pg_sql(BOUNDED_CANDIDATE_LIMIT + 1)
    };
    let fallback = Planner::physical_plan(&historical, &fallback_stats);
    assert_eq!(fallback.strategy, PhysicalStrategy::PgSql);
    assert_eq!(
        fallback.steps[0].fallback_from,
        Some(PhysicalStrategy::ColumnarScan)
    );
    assert_eq!(fallback.steps[0].reason, "event_pg_sql_fallback");
    assert!(fallback.ensure_executable().is_ok());
}

#[test]
fn planner_selects_bitmap_only_when_enabled_and_candidate_set_meets_minimum() {
    let logical = LogicalPlan::And(vec![attribute_plan(), event_plan(86_400)]);
    let disabled = PlanStats::pg_sql(BITMAP_MIN_CANDIDATES);
    let pg = Planner::physical_plan(&logical, &disabled);
    assert_eq!(pg.strategy, PhysicalStrategy::PgSql);
    assert_eq!(
        pg.steps.iter().map(|s| s.strategy).collect::<Vec<_>>(),
        vec![
            PhysicalStrategy::PgSql,
            PhysicalStrategy::PgSql,
            PhysicalStrategy::PgSql
        ]
    );

    let enabled = PlanStats {
        bitmap_available: true,
        ..disabled
    };
    let below = Planner::physical_plan(
        &logical,
        &PlanStats {
            candidate_estimate: BITMAP_MIN_CANDIDATES - 1,
            ..enabled
        },
    );
    assert_eq!(below.strategy, PhysicalStrategy::PgSql);

    let bitmap = Planner::physical_plan(&logical, &enabled);
    assert_eq!(bitmap.strategy, PhysicalStrategy::Bitmap);
    assert_eq!(
        bitmap.steps.iter().map(|s| s.strategy).collect::<Vec<_>>(),
        vec![
            PhysicalStrategy::Bitmap,
            PhysicalStrategy::PgSql,
            PhysicalStrategy::PgSql
        ]
    );
    assert_eq!(
        bitmap.ensure_executable(),
        Err(PlanError::UnsupportedStrategy(PhysicalStrategy::Bitmap))
    );
    for logical in [
        LogicalPlan::Or(vec![attribute_plan(), attribute_plan()]),
        LogicalPlan::Not(Box::new(attribute_plan())),
    ] {
        let plan = Planner::physical_plan(&logical, &enabled);
        assert_eq!(plan.strategy, PhysicalStrategy::Bitmap);
        assert_eq!(
            plan.steps.len(),
            if matches!(logical, LogicalPlan::Or(_)) {
                3
            } else {
                2
            }
        );
    }
}

#[test]
fn planner_is_deterministic_and_explain_plan_serializes() {
    let logical = LogicalPlan::And(vec![
        attribute_plan(),
        LogicalPlan::Not(Box::new(event_plan(7 * 86_400))),
    ]);
    let stats = PlanStats {
        candidate_estimate: BITMAP_MIN_CANDIDATES,
        bitmap_available: true,
        columnar_available: true,
        projection_available: true,
        projection_fresh: true,
        ..PlanStats::pg_sql(BITMAP_MIN_CANDIDATES)
    };
    let first = Planner::physical_plan(&logical, &stats);
    let second = Planner::physical_plan(&logical, &stats);
    assert_eq!(first, second);
    assert_eq!(
        first
            .steps
            .iter()
            .map(|step| step.node.as_str())
            .collect::<Vec<_>>(),
        vec!["and", "attribute_filter", "not", "event_count"]
    );
    assert_eq!(
        first
            .steps
            .iter()
            .map(|step| step.strategy)
            .collect::<Vec<_>>(),
        vec![
            PhysicalStrategy::Bitmap,
            PhysicalStrategy::PgSql,
            PhysicalStrategy::Bitmap,
            PhysicalStrategy::Projection
        ]
    );
    let encoded = serde_json::to_value(&first).expect("serialize explain plan");
    assert_eq!(encoded["strategy"], json!("bitmap"));
    assert_eq!(encoded["estimated_rows"], json!(BITMAP_MIN_CANDIDATES));
    assert_eq!(encoded["steps"][3]["strategy"], json!("projection"));
    let decoded: open_engage_domain::PhysicalPlan =
        serde_json::from_value(encoded).expect("deserialize explain plan");
    assert_eq!(decoded, first);
}

#[test]
fn plan_error_codes_are_stable() {
    assert_eq!(
        PlanError::InvalidRule("x".to_string()).code(),
        "segment_plan.invalid_rule"
    );
    assert_eq!(
        PlanError::UnsupportedStrategy(PhysicalStrategy::Bitmap).code(),
        "segment_plan.unsupported_strategy"
    );
    assert!(PlanError::UnsupportedStrategy(PhysicalStrategy::Bitmap)
        .to_string()
        .contains("bitmap"));
}

#[test]
fn rule_ast_deserialization_enforces_frozen_bounds() {
    let too_many_children = json!({
        "type":"and",
        "children": (0..21).map(|i| json!({"type":"attribute","attribute":"a","op":"eq","value":i})).collect::<Vec<_>>()
    });
    assert!(serde_json::from_value::<RuleAst>(too_many_children).is_err());

    let mut deep = json!({"type":"attribute","attribute":"a","op":"exists","value":true});
    for _ in 0..8 {
        deep = json!({"type":"not","child":deep});
    }
    assert!(serde_json::from_value::<RuleAst>(deep).is_err());

    let too_many_nodes = json!({
        "type":"or",
        "children": (0..20).map(|i| json!({
            "type":"and",
            "children": (0..5).map(|j| json!({"type":"attribute","attribute":format!("a{i}_{j}"),"op":"eq","value":j})).collect::<Vec<_>>()
        })).collect::<Vec<_>>()
    });
    assert!(serde_json::from_value::<RuleAst>(too_many_nodes).is_err());

    // 60 attribute leaves exceed the 50-predicate cap (group nodes stay under limits).
    let too_many_attrs = json!({
        "type":"or",
        "children": [
            {"type":"and","children": (0..20).map(|j| json!({"type":"attribute","attribute":format!("a_{j}"),"op":"exists","value":true})).collect::<Vec<_>>()},
            {"type":"and","children": (0..20).map(|j| json!({"type":"attribute","attribute":format!("b_{j}"),"op":"exists","value":true})).collect::<Vec<_>>()},
            {"type":"and","children": (0..20).map(|j| json!({"type":"attribute","attribute":format!("c_{j}"),"op":"exists","value":true})).collect::<Vec<_>>()}
        ]
    });
    assert!(serde_json::from_value::<RuleAst>(too_many_attrs).is_err());

    for bad in [
        json!({"type":"event","event":"e","window":"P91D","op":"gte","count":1}),
        json!({"type":"event","event":"e","window":"P1D","op":"gte","count":1_000_001}),
        json!({"type":"event","event":"e","window":"P1D","op":"gte","count":1,"filters":[]}),
        json!({"type":"event","event":"e","window":"P1D","op":"gte","count":1,"filters":[
            {"property":"a","op":"eq","value":1},{"property":"a","op":"eq","value":1},
            {"property":"a","op":"eq","value":1},{"property":"a","op":"eq","value":1},
            {"property":"a","op":"eq","value":1},{"property":"a","op":"eq","value":1}
        ]}),
        json!({"type":"attribute","attribute":"a","op":"in","value":[]}),
        json!({"type":"attribute","attribute":"a","op":"in","value": (0..101).collect::<Vec<_>>()}),
        json!({"type":"attribute","attribute":"a","op":"eq","value":"x".repeat(1025)}),
        json!({"type":"attribute","attribute":"a.b.c.d.e","op":"eq","value":1}),
        json!({"type":"and","children":[]}),
        json!({"type":"not"}),
        json!({"type":"consent","channel":"email","purpose":"marketing","status":"maybe"}),
        json!({"type":"attribute","attribute":"a","op":"eq","value":1,"extra":true}),
    ] {
        assert!(
            serde_json::from_value::<RuleAst>(bad.clone()).is_err(),
            "{bad}"
        );
    }
}
