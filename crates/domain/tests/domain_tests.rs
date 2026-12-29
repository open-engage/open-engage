//! RED tests for domain primitives (written before implementation).

use std::collections::HashMap;

use open_engage_domain::{backoff_ms, AttrValue, Predicate, Role, Scope};

#[test]
fn scope_parses_exactly_five_values() {
    assert_eq!(Scope::parse("ingest:write"), Some(Scope::IngestWrite));
    assert_eq!(Scope::parse("admin"), Some(Scope::Admin));
    assert_eq!(Scope::parse("import:manage"), Some(Scope::ImportManage));
    assert_eq!(Scope::parse("privacy:erase"), Some(Scope::PrivacyErase));
    assert_eq!(Scope::parse("read"), Some(Scope::Read));
    assert_eq!(Scope::parse("workspaces:read"), None);
    assert_eq!(Scope::parse("profiles:read"), None);
    assert_eq!(Scope::parse(""), None);
}

#[test]
fn scope_round_trips() {
    for s in [
        Scope::IngestWrite,
        Scope::Admin,
        Scope::ImportManage,
        Scope::PrivacyErase,
        Scope::Read,
    ] {
        assert_eq!(Scope::parse(s.as_str()), Some(s));
    }
}

#[test]
fn role_ceilings_match_spec() {
    assert_eq!(Role::Owner.scopes().len(), 5);
    assert_eq!(Role::Admin.scopes().len(), 5);
    assert!(Role::Admin.allows(Scope::PrivacyErase));
    assert!(Role::Admin.allows(Scope::ImportManage));
    assert!(Role::Admin.allows(Scope::IngestWrite));
    assert!(Role::Admin.allows(Scope::Read));
    assert!(Role::Admin.allows(Scope::Admin));
    assert_eq!(Role::Member.scopes(), vec![Scope::IngestWrite, Scope::Read]);
    assert!(Role::Member.allows(Scope::IngestWrite));
    assert!(!Role::Member.allows(Scope::Admin));
}

#[test]
fn backoff_grows_and_caps() {
    assert_eq!(backoff_ms(0, 0), 1000);
    assert_eq!(backoff_ms(1, 0), 2000);
    assert_eq!(backoff_ms(10, 0), 1_024_000);
    assert_eq!(backoff_ms(20, 0), 3_600_000);
    assert_eq!(backoff_ms(10, 500), 1_024_500);
}

#[test]
fn predicate_evaluates_attrs_and_counts() {
    let mut attrs = HashMap::new();
    attrs.insert("country".to_string(), AttrValue::Str("TR".to_string()));
    let mut counts = HashMap::new();
    counts.insert("cart_item_added".to_string(), 3u64);
    let rule = Predicate::And(vec![
        Predicate::Eq {
            attr: "country".into(),
            value: AttrValue::Str("TR".into()),
        },
        Predicate::EventCount {
            event: "cart_item_added".into(),
            op: Cmp::Gte,
            n: 2,
        },
        Predicate::Not(Box::new(Predicate::EventCount {
            event: "order_completed".into(),
            op: Cmp::Gte,
            n: 1,
        })),
    ]);
    assert!(rule.eval(&attrs, &counts));
    let rule2 = Predicate::EventCount {
        event: "cart_item_added".into(),
        op: Cmp::Lt,
        n: 2,
    };
    assert!(!rule2.eval(&attrs, &counts));
}

use open_engage_domain::Cmp;

#[test]
fn scopes_use_wire_names_in_json() -> Result<(), serde_json::Error> {
    for scope in Scope::all() {
        assert_eq!(serde_json::to_value(scope)?, scope.as_str());
        assert_eq!(
            serde_json::from_value::<Scope>(serde_json::json!(scope.as_str()))?,
            scope
        );
    }
    Ok(())
}
