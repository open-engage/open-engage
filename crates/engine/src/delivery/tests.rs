use super::policy::window_hours;
use super::*;
use chrono::Utc;
use serde_json::json;
use sha2::{Digest, Sha256};

#[test]
fn message_id_formulas() {
    let (mid, key) = journey_message_id(
        "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
        "send_email_control",
        2,
    );
    assert_eq!(mid.len(), 64);
    assert_eq!(
        mid,
        hex::encode(Sha256::digest(
            "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9:send_email_control:2".as_bytes()
        ))
    );
    assert_eq!(
        key,
        "journey:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9:send_email_control:2"
    );
    let (amid, akey) = api_message_id("api-send-0001");
    assert_eq!(
        amid,
        hex::encode(Sha256::digest("api:api-send-0001".as_bytes()))
    );
    assert_eq!(akey, "api:api-send-0001");
}

#[test]
fn template_golden_renders() {
    let ctx = json!({
        "profile": {"attributes": {"country": "TR"}, "email": "j@x.io"},
        "data": {"items": ["a", "b"], "code": "SAVE10"},
        "vars": {"premium": true},
    });
    let out = render_template(
        "Hi {{ profile.attributes.country | default: 'there' }} {{ data.code | downcase }}",
        &ctx,
        false,
    )
    .unwrap();
    assert_eq!(out.text, "Hi TR save10");
    assert!(out.missing_variables.is_empty());

    let missing = render_template("{{ profile.attributes.first_name }}!", &ctx, false).unwrap();
    assert_eq!(missing.text, "!");
    assert_eq!(
        missing.missing_variables,
        vec!["profile.attributes.first_name"]
    );

    let if_out = render_template(
        "{% if vars.premium %}P{% elsif data.code %}C{% else %}N{% endif %}",
        &ctx,
        false,
    )
    .unwrap();
    assert_eq!(if_out.text, "P");

    let for_out = render_template(
            "{% for i in data.items %}{{ forloop.index }}:{{ i | upcase }}{% if forloop.last %}!{% endif %};{% else %}empty{% endfor %}",
            &ctx,
            false,
        )
        .unwrap();
    assert_eq!(for_out.text, "1:A;2:B!;");

    let misc = render_template(
            "{% assign x = data.code | default: 'NONE' %}{{ x }} {{ 'a,b' | split: ',' | join: '-' }} {{ 3 | plus: 4 }} {{ missing | size }}",
            &ctx,
            false,
        )
        .unwrap();
    assert_eq!(misc.text, "SAVE10 a-b 7 0");
}

#[test]
fn template_escape_email_body_default_and_idempotent() {
    let ctx = json!({"data": {"html": "<b>&\"x\"</b>"}});
    let out = render_template("{{ data.html }}", &ctx, true).unwrap();
    assert_eq!(out.text, "&lt;b&gt;&amp;&quot;x&quot;&lt;/b&gt;");
    let out2 = render_template("{{ data.html | escape }}", &ctx, true).unwrap();
    assert_eq!(out2.text, out.text);
    let plain = render_template("{{ data.html }}", &ctx, false).unwrap();
    assert_eq!(plain.text, "<b>&\"x\"</b>");
}

#[test]
fn template_validation_errors() {
    assert!(validate_template("{{ x | nosuchfilter }}").is_err());
    assert!(validate_template("{% include '/etc/passwd' %}").is_err());
    assert!(validate_template("{% if x %}never closed").is_err());
    assert!(validate_template("{{ x }}").is_ok());
    assert!(validate_template("{% for i in x %}{{ i }}{% endfor %}").is_ok());
    let deep = "{% if a %}".repeat(11) + "x" + &"{% endif %}".repeat(11);
    assert!(validate_template(&deep).is_err());
}

#[test]
fn template_loop_limit_and_capture() {
    let ctx = json!({"data": {"big": (0..10001).collect::<Vec<i32>>()}});
    assert!(render_template("{% for i in data.big %}{{ i }}{% endfor %}", &ctx, false).is_err());
    let cap = render_template(
        "{% capture greeting %}Hello {{ data.name }}{% endcapture %}{{ greeting }}!",
        &json!({"data": {"name": "Sam"}}),
        false,
    )
    .unwrap();
    assert_eq!(cap.text, "Hello Sam!");
}

#[test]
fn template_filters_more() {
    let ctx = json!({"data": {"s": "  hello world ", "n": 10}});
    let out = render_template(
            "{{ data.s | strip | size }} {{ data.s | strip | truncate: 8 }} {{ data.n | divided_by: 4 }} {{ data.s | replace: 'world', 'there' | strip }}",
            &ctx,
            false,
        )
        .unwrap();
    assert_eq!(out.text, "11 hello... 2.5 hello there");
}

#[test]
fn secret_encrypt_roundtrip_and_prefix() {
    let master = [7u8; 32];
    let (ct, nonce) = encrypt_secret(&master, "whsec_abcdefghij").unwrap();
    assert!(!ct.windows(4).any(|w| w == b"whse"));
    assert_eq!(
        decrypt_secret(&master, &ct, &nonce).as_deref(),
        Some("whsec_abcdefghij")
    );
    assert_eq!(decrypt_secret(&[9u8; 32], &ct, &nonce), None);
    assert_eq!(signing_secret_prefix("whsec_5b9e2f7a"), "whsec_5b9e");
    let gen = generate_signing_secret();
    assert!(gen.starts_with("whsec_") && gen.len() > 20);
}

#[test]
fn unsubscribe_token_roundtrip_and_tamper() {
    let secret = b"test-secret";
    let token = mint_unsubscribe_token(secret, "usr_abc");
    assert_eq!(
        verify_unsubscribe_token(secret, &token, Utc::now().timestamp()).unwrap(),
        "usr_abc"
    );
    assert!(verify_unsubscribe_token(b"wrong", &token, Utc::now().timestamp()).is_err());
    let expired = {
        let payload = json!({"user_id":"usr_abc","channel":"email","purpose":"marketing","exp":1});
        let p = crate::crypto::b64url_nopad(&serde_json::to_vec(&payload).unwrap());
        format!(
            "{p}.{}",
            crate::crypto::b64url_nopad(&crate::crypto::hmac_sha256(secret, p.as_bytes()))
        )
    };
    assert!(verify_unsubscribe_token(secret, &expired, Utc::now().timestamp()).is_err());
}

#[test]
fn cursor_roundtrip_and_tamper() {
    let key = [3u8; 32];
    let ts = Utc::now();
    let cursor = encode_cursor(&key, ts, "abc-123");
    let (decoded_ts, id) = decode_cursor(&key, &cursor).unwrap();
    assert_eq!(id, "abc-123");
    assert_eq!(decoded_ts.timestamp_micros(), ts.timestamp_micros());
    assert!(decode_cursor(&[4u8; 32], &cursor).is_none());
    assert!(decode_cursor(&key, "garbage.cursor").is_none());
}

#[test]
fn window_hours_parsing() {
    assert_eq!(window_hours(&json!("P1D")), 24);
    assert_eq!(window_hours(&json!("PT1H")), 1);
    assert_eq!(window_hours(&json!("P7D")), 168);
}
