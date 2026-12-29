#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_engine::delivery::{render_template, validate_template};
use serde_json::json;

#[test]
fn template_validation_rejects_invalid_syntax_and_depth() {
    for bad in [
        "{{ x | nosuchfilter }}",
        "{% include '/etc/passwd' %}",
        "{% if x %}never closed",
        "{{ x",
    ] {
        assert!(validate_template(bad).is_err(), "{bad}");
    }
    let deep = "{% if a %}".repeat(11) + "x" + &"{% endif %}".repeat(11);
    assert!(validate_template(&deep).is_err());
    assert!(validate_template("{{ x }}").is_ok());
}

#[test]
fn template_rendering_preserves_escaping_modes_and_missing_variables() {
    let ctx = json!({"data": {"html": "<b>&\"x\"</b>"}});
    let escaped = render_template("{{ data.html }}", &ctx, true).unwrap();
    assert_eq!(escaped.text, "&lt;b&gt;&amp;&quot;x&quot;&lt;/b&gt;");
    let plain = render_template("{{ data.html }}", &ctx, false).unwrap();
    assert_eq!(plain.text, "<b>&\"x\"</b>");
    let missing =
        render_template("{{ profile.attributes.first_name }}!", &json!({}), false).unwrap();
    assert_eq!(missing.text, "!");
    assert!(missing
        .missing_variables
        .iter()
        .any(|name| name.contains("first_name")));
}

#[test]
fn template_rendering_enforces_loop_and_output_limits() {
    let ctx = json!({"data": {"big": (0..10_001).collect::<Vec<i32>>()}});
    assert!(render_template("{% for i in data.big %}{{ i }}{% endfor %}", &ctx, false).is_err());
    let huge = "x".repeat(1_048_577);
    assert!(render_template(&huge, &json!({}), false).is_err());
}

#[test]
fn template_filters_and_control_flow_match_the_contract() {
    let out = render_template(
        "{% for i in data.items %}{{ forloop.index }}:{{ i | upcase }}{% if forloop.last %}!{% endif %};{% else %}empty{% endfor %}",
        &json!({"data": {"items": ["a", "b"]}}),
        false,
    )
    .unwrap();
    assert_eq!(out.text, "1:A;2:B!;");
    let misc = render_template(
        "{% assign x = data.code | default: 'NONE' %}{{ x }} {{ 'a,b' | split: ',' | join: '-' }}",
        &json!({"data": {}}),
        false,
    )
    .unwrap();
    assert_eq!(misc.text, "NONE a-b");
}
