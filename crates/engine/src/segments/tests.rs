use super::*;
use serde_json::Value;

#[test]
fn rule_validation_codes() {
    let bad_window = serde_json::json!({
        "type": "event",
        "event": "x_y",
        "window": "P999D",
        "op": "gte",
        "count": 1
    });
    let errors = validate_rule(&bad_window);
    assert!(errors.iter().any(|error| error.code == "invalid_window"));

    let bad_operator = serde_json::json!({
        "type": "attribute",
        "attribute": "country",
        "op": "bogus",
        "value": "TR"
    });
    assert!(validate_rule(&bad_operator)
        .iter()
        .any(|error| error.code == "unknown_attribute_operator"));

    let mut nested = serde_json::json!({
        "type": "attribute",
        "attribute": "plan",
        "op": "exists",
        "value": true
    });
    for _ in 0..8 {
        nested = serde_json::json!({"type": "not", "child": nested});
    }
    assert!(validate_rule(&nested)
        .iter()
        .any(|error| error.code == "rule_depth_exceeded"));

    let valid = serde_json::json!({
        "type": "and",
        "children": [
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}
        ]
    });
    assert!(validate_rule(&valid).is_empty());
    assert_eq!(parse_duration_secs("P7D"), Some(7 * 86_400));
    assert_eq!(parse_duration_secs("PT1H"), Some(3_600));
    assert_eq!(parse_duration_secs("bogus"), None);
}

#[test]
fn event_filter_validation_and_native_eq() {
    let event_rule = |extra: Value| {
        let mut rule = serde_json::json!({
            "type": "event",
            "event": "order_completed",
            "window": "P14D",
            "op": "gte",
            "count": 2
        });
        if let (Some(rule), Some(extra)) = (rule.as_object_mut(), extra.as_object()) {
            rule.extend(extra.clone());
        }
        rule
    };
    let valid = event_rule(serde_json::json!({
        "filters": [
            {"property":"currency","op":"eq","value":"USD"},
            {"property":"total","op":"gte","value":100},
            {"property":"details.sku","op":"neq","value":"X"},
            {"property":"coupon","op":"exists","value":false},
            {"property":"qty","op":"lt","value":3}
        ]
    }));
    assert!(validate_rule_with_retention(&valid, 90).is_empty());

    let has_error = |rule: &Value, needle: &str| {
        validate_rule_with_retention(rule, 90)
            .iter()
            .any(|error| error.field.contains(needle) || error.code.contains(needle))
    };
    assert!(has_error(&event_rule(serde_json::json!({"filters":[]})), "filters"));
    assert!(has_error(
        &event_rule(serde_json::json!({"filters":[{"property":"a","op":"eq","value":1,"bogus":1}]})),
        "filters[0].bogus"
    ));
    assert!(has_error(
        &event_rule(serde_json::json!({"filters":[{"property":"a.b.c.d.e","op":"eq","value":1}]})),
        "filters[0].property"
    ));
    assert!(has_error(
        &event_rule(serde_json::json!({"filters":[{"property":"a","op":"eq","value":null}]})),
        "filters[0].value"
    ));

    for (count, valid) in [
        (serde_json::json!(0), true),
        (serde_json::json!(2), true),
        (serde_json::json!(1_000_000), true),
        (serde_json::json!(1_000_001), false),
        (serde_json::json!(-1), false),
        (serde_json::json!(1.5), false),
        (serde_json::json!("2"), false),
        (serde_json::json!(u64::MAX), false),
    ] {
        let rule = serde_json::json!({
            "type": "event",
            "event": "order_completed",
            "window": "P14D",
            "op": "eq",
            "count": count
        });
        assert_eq!(
            validate_rule_with_retention(&rule, 90).is_empty(),
            valid,
            "count={count}"
        );
    }
}

#[test]
fn retention_window_validation_explicit_days() {
    let rule = serde_json::json!({
        "type": "event",
        "event": "order_completed",
        "window": "P30D",
        "op": "gte",
        "count": 1
    });
    let errors = validate_rule_with_retention(&rule, 14);
    assert!(errors
        .iter()
        .any(|error| error.code == "invalid_window" && error.message.contains("P14D")));
    assert!(validate_rule_with_retention(&rule, 30).is_empty());

    let shorter = serde_json::json!({
        "type": "event",
        "event": "order_completed",
        "window": "P7D",
        "op": "eq",
        "count": 0
    });
    assert!(validate_rule_with_retention(&shorter, 7).is_empty());
    assert!(!validate_rule_with_retention(&shorter, 6).is_empty());
}
