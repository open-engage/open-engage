//! Delivery engine (CARD-007/008): `SendPolicyGate` + `ActivationPolicyGate`,
//! ledger claiming, provider dispatch outside the claim transaction, the
//! job tick/reconciler, outbound webhook delivery, provider-event
//! application, and the minimal Liquid-subset template renderer.
//! SQL lives in `crates/storage/src/delivery.rs`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use open_engage_connectors::ses::SesError;
use open_engage_connectors::twilio::TwilioError;
use open_engage_connectors::webhooks::{
    classify_status, deliver, signed_headers, webhook_backoff_secs, WEBHOOK_BACKOFF_SECS,
};
use open_engage_contracts::Config;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use open_engage_storage::delivery as store;

pub use open_engage_connectors::ses::{
    fetch_sns_certificate, valid_sns_cert_url, verify_sns_envelope,
};
pub use open_engage_connectors::ses::{SesAdapter, SesConfig, SesOutcome, SesSendRequest};
pub use open_engage_connectors::twilio::{
    parse_form, twilio_expected_signature, verify_twilio_signature,
};
pub use open_engage_connectors::twilio::{
    TwilioAdapter, TwilioConfig, TwilioOutcome, TwilioSendRequest,
};
pub use open_engage_connectors::webhooks::verify as webhook_verify;
pub use open_engage_connectors::webhooks::MockDestination;
pub use open_engage_connectors::webhooks::{
    deliver as webhook_deliver, signed_headers as webhook_signed_headers,
    validate_url as validate_webhook_url, DeliverError, DnsResolver, SsrfPolicy, SystemResolver,
    WebhookRequest,
};

use crate::{EngineError, Result};

fn se(e: open_engage_storage::StorageError) -> EngineError {
    EngineError::Storage(e.to_string())
}

// ---------------------------------------------------------------------------
// Deterministic message identity (01 §9.1)
// ---------------------------------------------------------------------------

pub fn journey_message_id(run_id: &str, node_id: &str, journey_version: i64) -> (String, String) {
    let input = format!("{run_id}:{node_id}:{journey_version}");
    let message_id = hex::encode(Sha256::digest(input.as_bytes()));
    let key = format!("journey:{run_id}:{node_id}:{journey_version}");
    (message_id, key)
}

pub fn api_message_id(k: &str) -> (String, String) {
    let message_id = hex::encode(Sha256::digest(format!("api:{k}").as_bytes()));
    (message_id, format!("api:{k}"))
}

// ---------------------------------------------------------------------------
// Signed list cursors (keyset on (created_at, id))
// ---------------------------------------------------------------------------

pub fn encode_cursor(key: &[u8], created_at: DateTime<Utc>, id: &str) -> String {
    use base64::Engine;
    let payload = json!({
        "v": 1,
        "created_at": created_at.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
        "id": id,
        "exp": Utc::now().timestamp() + 3600,
    });
    let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&payload).unwrap_or_default());
    let sig = crate::crypto::hmac_sha256(key, payload_b64.as_bytes());
    let sig_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig);
    format!("{payload_b64}.{sig_b64}")
}

pub fn decode_cursor(key: &[u8], token: &str) -> Option<(DateTime<Utc>, String)> {
    use base64::Engine;
    let (payload_b64, sig_b64) = token.split_once('.')?;
    let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(sig_b64)
        .ok()?;
    let expected = crate::crypto::hmac_sha256(key, payload_b64.as_bytes());
    if !crate::crypto::ct_eq(&sig, &expected) {
        return None;
    }
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .ok()?;
    let v: Value = serde_json::from_slice(&raw).ok()?;
    if v.get("v").and_then(|x| x.as_i64()) != Some(1) {
        return None;
    }
    let exp = v.get("exp").and_then(|x| x.as_i64())?;
    if exp <= Utc::now().timestamp() {
        return None;
    }
    let created = v.get("created_at").and_then(|x| x.as_str())?;
    let dt = DateTime::parse_from_rfc3339(created).ok()?;
    let id = v.get("id").and_then(|x| x.as_str())?.to_string();
    Some((dt.with_timezone(&Utc), id))
}

// ---------------------------------------------------------------------------
// Secret encryption (AES-256-GCM under a key derived from the master key)
// ---------------------------------------------------------------------------

fn derived_key(master_key: &[u8], info: &str) -> [u8; 32] {
    let out = crate::crypto::hmac_sha256(master_key, info.as_bytes());
    let mut key = [0u8; 32];
    key.copy_from_slice(&out[..32]);
    key
}

pub fn encrypt_secret(master_key: &[u8], plaintext: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    let mut nonce_bytes = [0u8; 12];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut nonce_bytes);
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(
        master_key,
        "openengage:v1:destination-secret",
    )) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let ct = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext.as_bytes())
        .ok()?;
    Some((ct, nonce_bytes.to_vec()))
}

pub fn decrypt_secret(master_key: &[u8], ciphertext: &[u8], nonce: &[u8]) -> Option<String> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    if nonce.len() != 12 {
        return None;
    }
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(
        master_key,
        "openengage:v1:destination-secret",
    )) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let pt = cipher.decrypt(Nonce::from_slice(nonce), ciphertext).ok()?;
    String::from_utf8(pt).ok()
}

/// Encrypt a PII-vault JSON payload: returns (ciphertext w/o tag, nonce,
/// tag). Decryption tries this direct scheme; vaults written by a future
/// identity worker with wrapped DEKs need that worker's unwrapping (see
/// summary conflict note).
pub fn encrypt_pii_vault(
    master_key: &[u8],
    plaintext_json: &str,
) -> Option<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    let mut nonce_bytes = [0u8; 12];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut nonce_bytes);
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(master_key, "openengage:v1:pii")) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let ct = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext_json.as_bytes())
        .ok()?;
    if ct.len() < 16 {
        return None;
    }
    let (body, tag) = ct.split_at(ct.len() - 16);
    Some((body.to_vec(), nonce_bytes.to_vec(), tag.to_vec()))
}

pub fn decrypt_pii_vault(
    master_key: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    tag: &[u8],
) -> Option<Value> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce};
    if nonce.len() != 12 || tag.len() != 16 {
        return None;
    }
    let cipher = match Aes256Gcm::new_from_slice(&derived_key(master_key, "openengage:v1:pii")) {
        Ok(c) => c,
        Err(_) => return None,
    };
    let mut combined = ciphertext.to_vec();
    combined.extend_from_slice(tag);
    let pt = cipher
        .decrypt(Nonce::from_slice(nonce), combined.as_slice())
        .ok()?;
    serde_json::from_slice(&pt).ok()
}

pub fn generate_signing_secret() -> String {
    use base64::Engine;
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut bytes);
    format!(
        "whsec_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    )
}

pub fn signing_secret_prefix(secret: &str) -> String {
    secret.chars().take(10).collect()
}

// ---------------------------------------------------------------------------
// Unsubscribe tokens (01 §13.3) + recipient hashing
// ---------------------------------------------------------------------------

pub fn unsubscribe_secret(cfg: &Config) -> Vec<u8> {
    match std::env::var("OPENENGAGE_UNSUBSCRIBE_SECRET") {
        Ok(v) if !v.is_empty() => v.into_bytes(),
        _ => cfg.master_key.clone(),
    }
}

/// Public origin used in unsubscribe links and provider status callbacks:
/// `OPENENGAGE_PUBLIC_BASE_URL`, then the framework's `APP_URL`, then the
/// local development default.
pub fn public_base_url() -> String {
    std::env::var("OPENENGAGE_PUBLIC_BASE_URL")
        .or_else(|_| std::env::var("APP_URL"))
        .unwrap_or_else(|_| "http://localhost:8080".into())
        .trim_end_matches('/')
        .to_string()
}

pub fn mint_unsubscribe_token(secret: &[u8], user_id: &str) -> String {
    let exp = Utc::now().timestamp() + 30 * 86400;
    let payload = json!({
        "user_id": user_id,
        "channel": "email",
        "purpose": "marketing",
        "exp": exp,
    });
    let payload_b64 =
        crate::crypto::b64url_nopad(&serde_json::to_vec(&payload).unwrap_or_default());
    let sig = crate::crypto::hmac_sha256(secret, payload_b64.as_bytes());
    format!("{payload_b64}.{}", crate::crypto::b64url_nopad(&sig))
}

pub fn verify_unsubscribe_token(
    secret: &[u8],
    token: &str,
    now_unix: i64,
) -> std::result::Result<String, String> {
    let (payload_b64, sig_b64) = token
        .split_once('.')
        .ok_or_else(|| "malformed token".to_string())?;
    use base64::Engine;
    let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|_| "malformed token".to_string())?;
    if !crate::crypto::ct_eq(
        &sig,
        &crate::crypto::hmac_sha256(secret, payload_b64.as_bytes()),
    ) {
        return Err("bad signature".into());
    }
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| "malformed token".to_string())?;
    let v: Value = serde_json::from_slice(&raw).map_err(|_| "malformed payload".to_string())?;
    let exp = v
        .get("exp")
        .and_then(|x| x.as_i64())
        .ok_or_else(|| "missing expiry".to_string())?;
    if exp <= now_unix {
        return Err("token expired".into());
    }
    if v.get("channel").and_then(|x| x.as_str()) != Some("email") {
        return Err("wrong channel".into());
    }
    v.get("user_id")
        .and_then(|x| x.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| "missing user_id".to_string())
}

pub fn hmac_hash(key: &[u8], channel: &str, value: &str) -> Vec<u8> {
    crate::crypto::hmac_sha256(key, format!("{channel}|{value}").as_bytes())
}

pub fn normalize_address(channel: &str, address: &str) -> String {
    let trimmed = address.trim();
    if channel == "email" {
        trimmed.to_lowercase()
    } else {
        trimmed.to_string()
    }
}

/// Recipient hash for ledger/suppressions: the profile's keyed hash when
/// present, otherwise HMAC over the address, otherwise over the user id.
pub fn recipient_hash_for(
    cfg: &Config,
    channel: &str,
    user_id: &str,
    profile_hash: Option<&[u8]>,
    address: Option<&str>,
) -> Vec<u8> {
    if let Some(h) = profile_hash {
        if h.len() == 32 {
            return h.to_vec();
        }
    }
    if let Some(addr) = address {
        if !addr.trim().is_empty() {
            return hmac_hash(
                &cfg.pii_hash_key,
                channel,
                &normalize_address(channel, addr),
            );
        }
    }
    hmac_hash(&cfg.pii_hash_key, channel, user_id)
}

// ---------------------------------------------------------------------------
// Minimal Liquid subset renderer (01 §9.2)
// ---------------------------------------------------------------------------

pub const KNOWN_FILTERS: &[&str] = &[
    "default",
    "upcase",
    "downcase",
    "capitalize",
    "strip",
    "escape",
    "size",
    "first",
    "last",
    "join",
    "split",
    "slice",
    "replace",
    "truncate",
    "truncatewords",
    "plus",
    "minus",
    "times",
    "divided_by",
    "date",
    "json",
];

#[derive(Debug, Clone)]
enum Base {
    Literal(Value),
    Path(String),
}

#[derive(Debug, Clone)]
struct Expr {
    base: Base,
    filters: Vec<(String, Vec<Base>)>,
}

#[derive(Debug, Clone)]
enum Node {
    Text(String),
    Output(Expr),
    If {
        branches: Vec<(Cond, Vec<Node>)>,
        else_body: Vec<Node>,
    },
    For {
        var: String,
        iter: Expr,
        body: Vec<Node>,
        else_body: Vec<Node>,
    },
    Assign {
        name: String,
        expr: Expr,
    },
    Capture {
        name: String,
        body: Vec<Node>,
    },
}

#[derive(Debug, Clone)]
enum Cond {
    Truthy(Expr),
    Compare { left: Expr, op: String, right: Expr },
    And(Box<Cond>, Box<Cond>),
    Or(Box<Cond>, Box<Cond>),
}

pub struct RenderOutput {
    pub text: String,
    pub missing_variables: Vec<String>,
}

struct Token {
    kind: TokenKind,
}

#[derive(Debug, Clone, PartialEq)]
enum TokenKind {
    Text(String),
    Output(String),
    Tag(String),
}

fn tokenize(template: &str) -> std::result::Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let mut rest = template;
    loop {
        let next_out = rest.find("{{");
        let next_tag = rest.find("{%");
        let (idx, is_output) = match (next_out, next_tag) {
            (Some(a), Some(b)) => {
                if a < b {
                    (a, true)
                } else {
                    (b, false)
                }
            }
            (Some(a), None) => (a, true),
            (None, Some(b)) => (b, false),
            (None, None) => break,
        };
        if idx > 0 {
            tokens.push(Token {
                kind: TokenKind::Text(rest[..idx].to_string()),
            });
        }
        let after = &rest[idx + 2..];
        let (end_marker, content_kind) = if is_output {
            ("}}", TokenKind::Output(String::new()))
        } else {
            ("%}", TokenKind::Tag(String::new()))
        };
        let end = after
            .find(end_marker)
            .ok_or_else(|| "unclosed tag".to_string())?;
        let inner = after[..end].trim().to_string();
        let kind = match content_kind {
            TokenKind::Output(_) => TokenKind::Output(inner),
            _ => TokenKind::Tag(inner),
        };
        tokens.push(Token { kind });
        rest = &after[end + 2..];
    }
    if !rest.is_empty() {
        tokens.push(Token {
            kind: TokenKind::Text(rest.to_string()),
        });
    }
    Ok(tokens)
}

fn split_top_level(s: &str, sep: char) -> Vec<String> {
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for c in s.chars() {
        match quote {
            Some(q) => {
                cur.push(c);
                if c == q {
                    quote = None;
                }
            }
            None => {
                if (c == '\'' || c == '"') && cur.trim().is_empty() || c == '\'' || c == '"' {
                    if c == '\'' || c == '"' {
                        quote = Some(c);
                    }
                    cur.push(c);
                } else if c == sep {
                    parts.push(cur.trim().to_string());
                    cur = String::new();
                } else {
                    cur.push(c);
                }
            }
        }
    }
    parts.push(cur.trim().to_string());
    parts
}

fn parse_base(s: &str) -> std::result::Result<Base, String> {
    let t = s.trim();
    if t.is_empty() {
        return Err("empty expression".into());
    }
    if (t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2)
        || (t.starts_with('"') && t.ends_with('"') && t.len() >= 2)
    {
        return Ok(Base::Literal(Value::String(t[1..t.len() - 1].to_string())));
    }
    match t {
        "true" => return Ok(Base::Literal(Value::Bool(true))),
        "false" => return Ok(Base::Literal(Value::Bool(false))),
        "nil" | "null" => return Ok(Base::Literal(Value::Null)),
        _ => {}
    }
    if let Ok(n) = t.parse::<i64>() {
        if t.chars()
            .all(|c| c.is_ascii_digit() || c == '-' || c == '+')
        {
            return Ok(Base::Literal(json!(n)));
        }
    }
    if let Ok(n) = t.parse::<f64>() {
        if t.chars().next().is_some_and(|c| c.is_ascii_digit())
            || t.starts_with('.')
            || t.starts_with('-')
        {
            return Ok(Base::Literal(json!(n)));
        }
    }
    // path: identifier (.segment)*
    if t.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Ok(Base::Path(t.to_string()));
    }
    Err(format!("invalid expression: {t}"))
}

fn parse_expr(s: &str) -> std::result::Result<Expr, String> {
    let parts = split_top_level(s, '|');
    let (head, filter_parts) = parts
        .split_first()
        .ok_or_else(|| "empty expression".to_string())?;
    let base = parse_base(head)?;
    let mut filters = Vec::new();
    for fp in filter_parts.iter() {
        let (name, arg_str): (String, Option<String>) = match fp.split_once(':') {
            Some((n, a)) => (n.trim().to_string(), Some(a.trim().to_string())),
            None => (fp.trim().to_string(), None),
        };
        if !KNOWN_FILTERS.contains(&name.as_str()) {
            return Err(format!("unknown filter: {name}"));
        }
        let mut args = Vec::new();
        if let Some(a) = arg_str {
            for piece in split_top_level(&a, ',') {
                args.push(parse_base(&piece)?);
            }
        }
        filters.push((name, args));
    }
    Ok(Expr { base, filters })
}

fn find_operator(s: &str, ops: &[&str]) -> Option<(usize, String)> {
    // Search outside quotes for the earliest operator occurrence.
    let mut quote: Option<char> = None;
    let bytes: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => {
                if c == '\'' || c == '"' {
                    quote = Some(c);
                } else {
                    for op in ops {
                        let oplen = op.chars().count();
                        let window: String = bytes.iter().skip(i).take(oplen).collect();
                        if window == *op {
                            // char index -> byte index
                            let byte_idx: usize = bytes[..i].iter().map(|ch| ch.len_utf8()).sum();
                            return Some((byte_idx, op.to_string()));
                        }
                    }
                }
            }
        }
        i += 1;
    }
    None
}

fn split_word(s: &str, word: &str) -> Vec<String> {
    // Split on ` word ` outside quotes.
    let needle = format!(" {word} ");
    let mut parts = Vec::new();
    let mut rest = s;
    let mut quote: Option<char> = None;
    loop {
        let mut found: Option<usize> = None;
        let mut idx = 0;
        let chars: Vec<(usize, char)> = rest.char_indices().collect();
        while idx < chars.len() {
            let (byte_idx, c) = chars[idx];
            match quote {
                Some(q) => {
                    if c == q {
                        quote = None;
                    }
                }
                None => {
                    if c == '\'' || c == '"' {
                        quote = Some(c);
                    } else if rest[byte_idx..].starts_with(&needle) {
                        found = Some(byte_idx);
                        break;
                    }
                }
            }
            idx += 1;
        }
        match found {
            Some(pos) => {
                parts.push(rest[..pos].trim().to_string());
                rest = rest[pos + needle.len()..].trim_start();
                // loop continues on the remainder (quote state reset)
                quote = None;
            }
            None => {
                parts.push(rest.trim().to_string());
                break;
            }
        }
    }
    parts
}

fn parse_cond(s: &str) -> std::result::Result<Cond, String> {
    let or_parts = split_word(s, "or");
    if or_parts.len() > 1 {
        let mut acc = parse_cond(&or_parts[0])?;
        for p in &or_parts[1..] {
            acc = Cond::Or(Box::new(acc), Box::new(parse_cond(p)?));
        }
        return Ok(acc);
    }
    let and_parts = split_word(s, "and");
    if and_parts.len() > 1 {
        let mut acc = parse_cond(&and_parts[0])?;
        for p in &and_parts[1..] {
            acc = Cond::And(Box::new(acc), Box::new(parse_cond(p)?));
        }
        return Ok(acc);
    }
    let contains_parts = split_word(s, "contains");
    if contains_parts.len() == 2 {
        return Ok(Cond::Compare {
            left: parse_expr(&contains_parts[0])?,
            op: "contains".into(),
            right: parse_expr(&contains_parts[1])?,
        });
    }
    if let Some((pos, op)) = find_operator(s, &["==", "!=", ">=", "<=", ">", "<"]) {
        let left = parse_expr(&s[..pos])?;
        let right = parse_expr(&s[pos + op.len()..])?;
        return Ok(Cond::Compare { left, op, right });
    }
    Ok(Cond::Truthy(parse_expr(s)?))
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn parse_nodes(
        &mut self,
        stop_tags: &[&str],
        depth: usize,
    ) -> std::result::Result<Vec<Node>, String> {
        if depth > 10 {
            return Err("template nesting depth exceeds 10".into());
        }
        let mut nodes = Vec::new();
        while self.pos < self.tokens.len() {
            let token = &self.tokens[self.pos];
            match &token.kind {
                TokenKind::Text(t) => {
                    nodes.push(Node::Text(t.clone()));
                    self.pos += 1;
                }
                TokenKind::Output(inner) => {
                    nodes.push(Node::Output(parse_expr(inner)?));
                    self.pos += 1;
                }
                TokenKind::Tag(inner) => {
                    let tag_word = inner.split_whitespace().next().unwrap_or("");
                    if stop_tags.contains(&tag_word) {
                        break;
                    }
                    match tag_word {
                        "if" => {
                            nodes.push(self.parse_if(depth + 1)?);
                        }
                        "for" => {
                            nodes.push(self.parse_for(depth + 1)?);
                        }
                        "assign" => {
                            let rest = inner["assign".len()..].trim();
                            let (name, expr) = rest
                                .split_once('=')
                                .ok_or_else(|| "assign needs name = expr".to_string())?;
                            let name = name.trim().to_string();
                            if name.is_empty() {
                                return Err("assign needs a name".into());
                            }
                            nodes.push(Node::Assign {
                                name,
                                expr: parse_expr(expr.trim())?,
                            });
                            self.pos += 1;
                        }
                        "capture" => {
                            let name = inner["capture".len()..].trim().to_string();
                            if name.is_empty() {
                                return Err("capture needs a name".into());
                            }
                            self.pos += 1;
                            let body = self.parse_nodes(&["endcapture"], depth + 1)?;
                            self.expect_tag("endcapture")?;
                            nodes.push(Node::Capture { name, body });
                        }
                        "elsif" | "else" | "endif" | "endfor" | "endcapture" => {
                            return Err(format!("unexpected tag: {tag_word}"));
                        }
                        other => {
                            return Err(format!("unknown tag: {other}"));
                        }
                    }
                }
            }
        }
        Ok(nodes)
    }

    fn current_tag(&self) -> String {
        match self.tokens.get(self.pos) {
            Some(Token {
                kind: TokenKind::Tag(t),
            }) => t.clone(),
            _ => String::new(),
        }
    }

    fn expect_tag(&mut self, expected: &str) -> std::result::Result<(), String> {
        let cur = self.current_tag();
        let word = cur.split_whitespace().next().unwrap_or("");
        if word != expected {
            return Err(format!("expected {expected}, found {word}"));
        }
        self.pos += 1;
        Ok(())
    }

    fn parse_if(&mut self, depth: usize) -> std::result::Result<Node, String> {
        let first = self.current_tag();
        let cond_str = first["if".len()..].trim().to_string();
        if cond_str.is_empty() {
            return Err("if needs a condition".into());
        }
        let mut branches = Vec::new();
        let mut else_body = Vec::new();
        self.pos += 1;
        let mut current_cond = parse_cond(&cond_str)?;
        loop {
            let body = self.parse_nodes(&["elsif", "else", "endif"], depth)?;
            branches.push((current_cond, body));
            let tag = self.current_tag();
            let word = tag.split_whitespace().next().unwrap_or("").to_string();
            match word.as_str() {
                "elsif" => {
                    let cs = tag["elsif".len()..].trim().to_string();
                    if cs.is_empty() {
                        return Err("elsif needs a condition".into());
                    }
                    current_cond = parse_cond(&cs)?;
                    self.pos += 1;
                }
                "else" => {
                    self.pos += 1;
                    else_body = self.parse_nodes(&["endif"], depth)?;
                    self.expect_tag("endif")?;
                    break;
                }
                "endif" => {
                    self.pos += 1;
                    break;
                }
                other => return Err(format!("unclosed if (found {other})")),
            }
        }
        Ok(Node::If {
            branches,
            else_body,
        })
    }

    fn parse_for(&mut self, depth: usize) -> std::result::Result<Node, String> {
        let tag = self.current_tag();
        let rest = tag["for".len()..].trim().to_string();
        let (var, iter_str) = rest
            .split_once(" in ")
            .ok_or_else(|| "for needs `item in list`".to_string())?;
        let var = var.trim().to_string();
        if var.is_empty() {
            return Err("for needs a variable".into());
        }
        let iter = parse_expr(iter_str.trim())?;
        self.pos += 1;
        let body = self.parse_nodes(&["else", "endfor"], depth)?;
        let mut else_body = Vec::new();
        let cur_word = self
            .current_tag()
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_string();
        if cur_word == "else" {
            self.pos += 1;
            else_body = self.parse_nodes(&["endfor"], depth)?;
        }
        self.expect_tag("endfor")?;
        Ok(Node::For {
            var,
            iter,
            body,
            else_body,
        })
    }
}

fn parse_template(template: &str) -> std::result::Result<Vec<Node>, String> {
    let tokens = tokenize(template)?;
    let mut parser = Parser { tokens, pos: 0 };
    let nodes = parser.parse_nodes(&[], 0)?;
    if parser.pos != parser.tokens.len() {
        return Err("unexpected trailing tag".into());
    }
    Ok(nodes)
}

/// Validate template syntax (unknown tag/filter, unclosed blocks, depth)
/// without rendering. `body` > 512_000 bytes is rejected by the caller.
pub fn validate_template(template: &str) -> std::result::Result<(), String> {
    if template.len() > 512_000 {
        return Err("template body exceeds 512000 bytes".into());
    }
    parse_template(template).map(|_| ())
}

struct Renderer {
    root: Value,
    scopes: Vec<Value>,
    missing: Vec<String>,
    iterations: usize,
    started: std::time::Instant,
    escape_output: bool,
    output_len: usize,
}

impl Renderer {
    fn check_limits(&self) -> std::result::Result<(), String> {
        if self.iterations > 10_000 {
            return Err("loop iteration limit exceeded".into());
        }
        if self.started.elapsed() > std::time::Duration::from_millis(500) {
            return Err("render time limit exceeded".into());
        }
        if self.output_len > 1_048_576 {
            return Err("render output limit exceeded".into());
        }
        Ok(())
    }

    fn lookup(&mut self, path: &str) -> Value {
        let segments: Vec<&str> = path.split('.').collect();
        let first = match segments.first() {
            Some(f) => *f,
            None => return Value::Null,
        };
        let mut current: Option<Value> = None;
        for scope in self.scopes.iter().rev() {
            if let Some(v) = scope.get(first) {
                current = Some(v.clone());
                break;
            }
        }
        if current.is_none() {
            current = self.root.get(first).cloned();
        }
        let Some(mut value) = current else {
            self.record_missing(path);
            return Value::Null;
        };
        for seg in &segments[1..] {
            let next = match &value {
                Value::Object(_) => value.get(*seg).cloned(),
                Value::Array(arr) => seg.parse::<usize>().ok().and_then(|i| arr.get(i)).cloned(),
                _ => None,
            };
            match next {
                Some(v) => value = v,
                None => {
                    self.record_missing(path);
                    return Value::Null;
                }
            }
        }
        value
    }

    fn record_missing(&mut self, path: &str) {
        if !self.missing.iter().any(|m| m == path) {
            self.missing.push(path.to_string());
        }
    }

    fn eval_base(&mut self, base: &Base) -> Value {
        match base {
            Base::Literal(v) => v.clone(),
            Base::Path(p) => self.lookup(p),
        }
    }

    fn eval_expr(&mut self, expr: &Expr) -> Value {
        let mut value = self.eval_base(&expr.base);
        for (name, args) in &expr.filters {
            let mut arg_vals: Vec<Value> = Vec::new();
            for a in args {
                arg_vals.push(self.eval_base(a));
            }
            value = apply_filter(name, value, &arg_vals);
        }
        value
    }

    fn eval_cond(&mut self, cond: &Cond) -> bool {
        match cond {
            Cond::Truthy(e) => {
                let v = self.eval_expr(e);
                !(v.is_null() || v == Value::Bool(false))
            }
            Cond::And(a, b) => {
                let av = self.eval_cond(a);
                let bv = self.eval_cond(b);
                av && bv
            }
            Cond::Or(a, b) => {
                let av = self.eval_cond(a);
                let bv = self.eval_cond(b);
                av || bv
            }
            Cond::Compare { left, op, right } => {
                let l = self.eval_expr(left);
                let r = self.eval_expr(right);
                compare_values(&l, op, &r)
            }
        }
    }

    fn render_nodes(
        &mut self,
        nodes: &[Node],
        out: &mut String,
    ) -> std::result::Result<(), String> {
        for node in nodes {
            self.render_node(node, out)?;
        }
        Ok(())
    }

    fn render_node(&mut self, node: &Node, out: &mut String) -> std::result::Result<(), String> {
        match node {
            Node::Text(t) => {
                out.push_str(t);
                self.output_len += t.len();
                self.check_limits()
            }
            Node::Output(expr) => {
                let value = self.eval_expr(expr);
                let has_escape = expr.filters.iter().any(|(n, _)| n == "escape");
                let mut text = value_to_string(&value);
                if self.escape_output && !has_escape {
                    text = html_escape(&text);
                }
                out.push_str(&text);
                self.output_len += text.len();
                self.check_limits()
            }
            Node::If {
                branches,
                else_body,
            } => {
                for (cond, body) in branches {
                    if self.eval_cond(cond) {
                        return self.render_nodes(body, out);
                    }
                }
                self.render_nodes(else_body, out)
            }
            Node::For {
                var,
                iter,
                body,
                else_body,
            } => {
                let items = self.eval_expr(iter);
                let arr: Vec<Value> = match items {
                    Value::Array(a) => a,
                    Value::Null => Vec::new(),
                    other => vec![other],
                };
                if arr.is_empty() {
                    return self.render_nodes(else_body, out);
                }
                let len = arr.len();
                for (i, item) in arr.into_iter().enumerate() {
                    self.iterations += 1;
                    self.check_limits()?;
                    let mut scope = serde_json::Map::new();
                    scope.insert(var.clone(), item);
                    scope.insert(
                        "forloop".into(),
                        json!({
                            "first": i == 0,
                            "last": i + 1 == len,
                            "index": i + 1,
                            "index0": i,
                            "length": len,
                        }),
                    );
                    self.scopes.push(Value::Object(scope));
                    let r = self.render_nodes(body, out);
                    self.scopes.pop();
                    r?;
                }
                Ok(())
            }
            Node::Assign { name, expr } => {
                let v = self.eval_expr(expr);
                if let Some(first) = self.scopes.first_mut() {
                    if let Some(obj) = first.as_object_mut() {
                        obj.insert(name.clone(), v);
                    }
                }
                Ok(())
            }
            Node::Capture { name, body } => {
                let mut inner = String::new();
                self.render_nodes(body, &mut inner)?;
                if let Some(first) = self.scopes.first_mut() {
                    if let Some(obj) = first.as_object_mut() {
                        obj.insert(name.clone(), Value::String(inner));
                    }
                }
                Ok(())
            }
        }
    }
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => format_number(n),
        Value::String(s) => s.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn format_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    if let Some(f) = n.as_f64() {
        if f.fract() == 0.0 && f.abs() < 9.0e15 {
            return format!("{}", f as i64);
        }
        return format!("{f}");
    }
    n.to_string()
}

fn num_value(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::String(s) => s.trim().parse::<f64>().unwrap_or(0.0),
        Value::Bool(true) => 1.0,
        Value::Bool(false) => 0.0,
        _ => 0.0,
    }
}

fn num_result(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < 9.0e15 {
        json!(f as i64)
    } else {
        json!(f)
    }
}

pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

fn html_escape_once(s: &str) -> String {
    // Escape &, <, >, ", ' but leave existing entities intact.
    let entities = ["&amp;", "&lt;", "&gt;", "&quot;", "&apos;", "&#39;"];
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while !rest.is_empty() {
        if let Some(first) = rest.chars().next() {
            if first == '&' {
                if let Some(ent) = entities.iter().find(|e| rest.starts_with(**e)) {
                    out.push_str(ent);
                    rest = &rest[ent.len()..];
                    continue;
                }
                out.push_str("&amp;");
                rest = &rest[1..];
                continue;
            }
            if first == '<' {
                out.push_str("&lt;");
            } else if first == '>' {
                out.push_str("&gt;");
            } else if first == '"' {
                out.push_str("&quot;");
            } else if first == '\'' {
                out.push_str("&#39;");
            } else {
                out.push(first);
            }
            rest = &rest[first.len_utf8()..];
        } else {
            break;
        }
    }
    out
}

fn apply_filter(name: &str, value: Value, args: &[Value]) -> Value {
    let arg = |i: usize| args.get(i).cloned().unwrap_or(Value::Null);
    match name {
        "default" => {
            let empty = value.is_null()
                || value == Value::Bool(false)
                || (value.as_str().is_some_and(|s| s.is_empty()))
                || (value.as_array().is_some_and(|a| a.is_empty()));
            if empty {
                arg(0)
            } else {
                value
            }
        }
        "upcase" => Value::String(value_to_string(&value).to_uppercase()),
        "downcase" => Value::String(value_to_string(&value).to_lowercase()),
        "capitalize" => {
            let s = value_to_string(&value);
            let mut chars = s.chars();
            match chars.next() {
                Some(first) => {
                    let mut out: String = first.to_uppercase().collect();
                    out.extend(chars);
                    Value::String(out)
                }
                None => Value::String(String::new()),
            }
        }
        "strip" => Value::String(value_to_string(&value).trim().to_string()),
        "escape" => Value::String(html_escape_once(&value_to_string(&value))),
        "size" => {
            let n = match &value {
                Value::String(s) => s.chars().count(),
                Value::Array(a) => a.len(),
                Value::Object(o) => o.len(),
                _ => 0,
            };
            json!(n)
        }
        "first" => match &value {
            Value::Array(a) => a.first().cloned().unwrap_or(Value::Null),
            Value::String(s) => s
                .chars()
                .next()
                .map(|c| Value::String(c.to_string()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        "last" => match &value {
            Value::Array(a) => a.last().cloned().unwrap_or(Value::Null),
            Value::String(s) => s
                .chars()
                .last()
                .map(|c| Value::String(c.to_string()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        "join" => {
            let sep = value_to_string(&arg(0));
            match &value {
                Value::Array(a) => {
                    Value::String(a.iter().map(value_to_string).collect::<Vec<_>>().join(&sep))
                }
                other => other.clone(),
            }
        }
        "split" => {
            let sep = value_to_string(&arg(0));
            let s = value_to_string(&value);
            let parts: Vec<Value> = if sep.is_empty() {
                s.chars().map(|c| Value::String(c.to_string())).collect()
            } else {
                s.split(&sep)
                    .map(|p| Value::String(p.to_string()))
                    .collect()
            };
            Value::Array(parts)
        }
        "slice" => {
            let start = num_value(&arg(0)) as i64;
            let len_arg = if args.len() > 1 {
                Some(num_value(&arg(1)) as usize)
            } else {
                None
            };
            match &value {
                Value::String(s) => {
                    let chars: Vec<char> = s.chars().collect();
                    let begin = if start < 0 {
                        (chars.len() as i64 + start).max(0) as usize
                    } else {
                        (start as usize).min(chars.len())
                    };
                    let end = len_arg.map_or(chars.len(), |l| (begin + l).min(chars.len()));
                    Value::String(chars[begin..end].iter().collect())
                }
                Value::Array(a) => {
                    let begin = if start < 0 {
                        (a.len() as i64 + start).max(0) as usize
                    } else {
                        (start as usize).min(a.len())
                    };
                    let end = len_arg.map_or(a.len(), |l| (begin + l).min(a.len()));
                    Value::Array(a[begin..end].to_vec())
                }
                _ => value,
            }
        }
        "replace" => {
            let from = value_to_string(&arg(0));
            let to = value_to_string(&arg(1));
            if from.is_empty() {
                Value::String(value_to_string(&value))
            } else {
                Value::String(value_to_string(&value).replace(&from, &to))
            }
        }
        "truncate" => {
            let s = value_to_string(&value);
            let n = if args.is_empty() {
                50
            } else {
                (num_value(&arg(0)) as i64).max(0) as usize
            };
            let ellipsis = if args.len() > 1 {
                value_to_string(&arg(1))
            } else {
                "...".to_string()
            };
            let chars: Vec<char> = s.chars().collect();
            if chars.len() <= n {
                Value::String(s)
            } else {
                let keep = n.saturating_sub(ellipsis.chars().count());
                let mut out: String = chars[..keep].iter().collect();
                out.push_str(&ellipsis);
                Value::String(out)
            }
        }
        "truncatewords" => {
            let s = value_to_string(&value);
            let n = if args.is_empty() {
                15
            } else {
                (num_value(&arg(0)) as i64).max(0) as usize
            };
            let ellipsis = if args.len() > 1 {
                value_to_string(&arg(1))
            } else {
                "...".to_string()
            };
            let words: Vec<&str> = s.split_whitespace().collect();
            if words.len() <= n || n == 0 {
                Value::String(s)
            } else {
                let mut out = words[..n].join(" ");
                out.push_str(&ellipsis);
                Value::String(out)
            }
        }
        "plus" => num_result(num_value(&value) + num_value(&arg(0))),
        "minus" => num_result(num_value(&value) - num_value(&arg(0))),
        "times" => num_result(num_value(&value) * num_value(&arg(0))),
        "divided_by" => {
            let d = num_value(&arg(0));
            if d == 0.0 {
                Value::Null
            } else {
                num_result(num_value(&value) / d)
            }
        }
        "date" => {
            let format = value_to_string(&arg(0));
            let raw = value_to_string(&value);
            let dt: Option<DateTime<Utc>> = if raw == "now" || raw == "today" {
                Some(Utc::now())
            } else if let Ok(d) = DateTime::parse_from_rfc3339(&raw) {
                Some(d.with_timezone(&Utc))
            } else if let Ok(d) = chrono::NaiveDateTime::parse_from_str(&raw, "%Y-%m-%d %H:%M:%S") {
                Some(Utc.from_utc_datetime(&d))
            } else if let Ok(d) = chrono::NaiveDate::parse_from_str(&raw, "%Y-%m-%d") {
                d.and_hms_opt(0, 0, 0).map(|nd| Utc.from_utc_datetime(&nd))
            } else {
                None
            };
            match dt {
                Some(dt) => Value::String(dt.format(&format).to_string()),
                None => Value::String(raw),
            }
        }
        "json" => Value::String(serde_json::to_string(&value).unwrap_or_default()),
        _ => value,
    }
}

fn compare_values(l: &Value, op: &str, r: &Value) -> bool {
    match op {
        "==" => l == r,
        "!=" => l != r,
        "contains" => match (l, r) {
            (Value::String(s), Value::String(needle)) => s.contains(needle.as_str()),
            (Value::Array(a), needle) => a.iter().any(|x| x == needle),
            _ => false,
        },
        ">" | "<" | ">=" | "<=" => {
            let (a, b) = if l.is_number() && r.is_number() {
                (num_value(l), num_value(r))
            } else {
                (0.0, 0.0)
            };
            if l.is_number() && r.is_number() {
                match op {
                    ">" => a > b,
                    "<" => a < b,
                    ">=" => a >= b,
                    _ => a <= b,
                }
            } else {
                let (ls, rs) = (value_to_string(l), value_to_string(r));
                match op {
                    ">" => ls > rs,
                    "<" => ls < rs,
                    ">=" => ls >= rs,
                    _ => ls <= rs,
                }
            }
        }
        _ => false,
    }
}

/// Render a template. `escape_html` is true for email bodies (01 §9.2).
pub fn render_template(
    template: &str,
    context: &Value,
    escape_html: bool,
) -> std::result::Result<RenderOutput, String> {
    let nodes = parse_template(template)?;
    let mut renderer = Renderer {
        root: context.clone(),
        scopes: vec![json!({})],
        missing: Vec::new(),
        iterations: 0,
        started: std::time::Instant::now(),
        escape_output: escape_html,
        output_len: 0,
    };
    let mut out = String::new();
    renderer.render_nodes(&nodes, &mut out)?;
    if out.len() > 1_048_576 {
        return Err("render output limit exceeded".into());
    }
    Ok(RenderOutput {
        text: out,
        missing_variables: renderer.missing,
    })
}

// ---------------------------------------------------------------------------
// ChannelAdapter port (implemented for the SES/Twilio connector structs;
// mock adapters in tests implement it directly)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct OutboundMessage {
    pub channel: String,
    pub to: String,
    pub from: Option<String>,
    pub subject: Option<String>,
    pub html: Option<String>,
    pub text: Option<String>,
    pub message_id: String,
    pub unsubscribe_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendOutcome {
    pub provider_message_id: String,
}

#[derive(Debug, Clone)]
pub enum AdapterError {
    Config(String),
    Retryable {
        retry_after_secs: Option<u64>,
        reason: String,
    },
    Permanent {
        reason: String,
        opt_out: bool,
    },
    Ambiguous(String),
}

pub trait ChannelAdapter: Send + Sync {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>;
}

pub struct SesChannelAdapter {
    inner: Option<SesAdapter>,
}

impl SesChannelAdapter {
    pub fn new(inner: Option<SesAdapter>) -> Self {
        SesChannelAdapter { inner }
    }
    pub fn from_env() -> Self {
        SesChannelAdapter {
            inner: SesAdapter::from_env().ok(),
        }
    }
}

impl ChannelAdapter for SesChannelAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let Some(adapter) = &self.inner else {
                return Err(AdapterError::Config(
                    "ses credentials not configured".into(),
                ));
            };
            let from = msg
                .from
                .clone()
                .or_else(|| adapter.from_email().map(|s| s.to_string()))
                .ok_or_else(|| AdapterError::Config("ses from address not configured".into()))?;
            let req = SesSendRequest {
                from,
                to: msg.to.clone(),
                subject: msg.subject.clone().unwrap_or_default(),
                html: msg.html.clone(),
                text: msg.text.clone(),
                tags: vec![("message_id".into(), msg.message_id.clone())],
                unsubscribe_url: msg.unsubscribe_url.clone(),
            };
            match adapter.send_email(&req).await {
                Ok(out) => Ok(SendOutcome {
                    provider_message_id: out.provider_message_id,
                }),
                Err(SesError::Config(m)) => Err(AdapterError::Config(m)),
                Err(SesError::Retryable {
                    retry_after_secs,
                    message,
                }) => Err(AdapterError::Retryable {
                    retry_after_secs,
                    reason: message,
                }),
                Err(SesError::Permanent { reason, .. }) => Err(AdapterError::Permanent {
                    reason,
                    opt_out: false,
                }),
                Err(SesError::Ambiguous(m)) => Err(AdapterError::Ambiguous(m)),
            }
        })
    }
}

impl ChannelAdapter for SesAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        let wrapper = SesChannelAdapter {
            inner: Some(self.clone()),
        };
        Box::pin(async move {
            let req = SesSendRequest {
                from: msg
                    .from
                    .clone()
                    .or_else(|| {
                        wrapper
                            .inner
                            .as_ref()
                            .and_then(|a| a.from_email().map(|s| s.to_string()))
                    })
                    .ok_or_else(|| AdapterError::Config("ses from not configured".into()))?,
                to: msg.to.clone(),
                subject: msg.subject.clone().unwrap_or_default(),
                html: msg.html.clone(),
                text: msg.text.clone(),
                tags: vec![("message_id".into(), msg.message_id.clone())],
                unsubscribe_url: msg.unsubscribe_url.clone(),
            };
            let Some(adapter) = &wrapper.inner else {
                return Err(AdapterError::Config("ses not configured".into()));
            };
            match adapter.send_email(&req).await {
                Ok(out) => Ok(SendOutcome {
                    provider_message_id: out.provider_message_id,
                }),
                Err(SesError::Config(m)) => Err(AdapterError::Config(m)),
                Err(SesError::Retryable {
                    retry_after_secs,
                    message,
                }) => Err(AdapterError::Retryable {
                    retry_after_secs,
                    reason: message,
                }),
                Err(SesError::Permanent { reason, .. }) => Err(AdapterError::Permanent {
                    reason,
                    opt_out: false,
                }),
                Err(SesError::Ambiguous(m)) => Err(AdapterError::Ambiguous(m)),
            }
        })
    }
}

pub struct TwilioChannelAdapter {
    inner: Option<TwilioAdapter>,
    status_callback: Option<String>,
}

impl TwilioChannelAdapter {
    pub fn new(inner: Option<TwilioAdapter>, status_callback: Option<String>) -> Self {
        TwilioChannelAdapter {
            inner,
            status_callback,
        }
    }
    pub fn from_env() -> Self {
        let callback = format!("{}/webhooks/providers/twilio", public_base_url());
        TwilioChannelAdapter {
            inner: TwilioAdapter::from_env().ok(),
            status_callback: Some(callback),
        }
    }
}

fn map_twilio_error(e: TwilioError) -> AdapterError {
    match e {
        TwilioError::Config(m) => AdapterError::Config(m),
        TwilioError::Retryable {
            retry_after_secs,
            message,
            ..
        } => AdapterError::Retryable {
            retry_after_secs,
            reason: message,
        },
        TwilioError::Permanent {
            reason, opt_out, ..
        } => AdapterError::Permanent { reason, opt_out },
        TwilioError::Ambiguous(m) => AdapterError::Ambiguous(m),
    }
}

impl ChannelAdapter for TwilioChannelAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let Some(adapter) = &self.inner else {
                return Err(AdapterError::Config(
                    "twilio credentials not configured".into(),
                ));
            };
            let req = TwilioSendRequest {
                to: msg.to.clone(),
                body: msg.text.clone().unwrap_or_default(),
                status_callback: self.status_callback.clone(),
            };
            match adapter.send_sms(&req).await {
                Ok(out) => Ok(SendOutcome {
                    provider_message_id: out.provider_message_id,
                }),
                Err(e) => Err(map_twilio_error(e)),
            }
        })
    }
}

impl ChannelAdapter for TwilioAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        Box::pin(async move {
            let req = TwilioSendRequest {
                to: msg.to.clone(),
                body: msg.text.clone().unwrap_or_default(),
                status_callback: Some(format!("{}/webhooks/providers/twilio", public_base_url())),
            };
            match self.send_sms(&req).await {
                Ok(out) => Ok(SendOutcome {
                    provider_message_id: out.provider_message_id,
                }),
                Err(e) => Err(map_twilio_error(e)),
            }
        })
    }
}

/// Adapter used when provider credentials are absent: gated sends then
/// retry with backoff and eventually dead-letter instead of panicking.
pub struct MissingAdapter(pub String);

impl ChannelAdapter for MissingAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<SendOutcome, AdapterError>> + Send + 'a>>
    {
        let message = self.0.clone();
        Box::pin(async move { Err(AdapterError::Config(message)) })
    }
}

// ---------------------------------------------------------------------------
// Policy configuration
// ---------------------------------------------------------------------------

struct Caps {
    global_max: i64,
    global_hours: i64,
}

fn window_hours(v: &Value) -> i64 {
    let s = v.as_str().unwrap_or("");
    // Minimal ISO-8601 subset: PT1H, P1D, P7D, PT15M.
    if let Some(h) = s.strip_prefix("PT").and_then(|x| x.strip_suffix('H')) {
        return h.parse::<i64>().unwrap_or(24).max(1);
    }
    if let Some(d) = s.strip_prefix('P').and_then(|x| x.strip_suffix('D')) {
        return d.parse::<i64>().unwrap_or(1).max(1) * 24;
    }
    24
}

async fn load_caps(conn: &mut sqlx::PgConnection) -> Caps {
    let global = store::get_setting(&mut *conn, "delivery.caps.global")
        .await
        .ok()
        .flatten();
    Caps {
        global_max: global
            .as_ref()
            .and_then(|v| v.get("max"))
            .and_then(|x| x.as_i64())
            .unwrap_or(5),
        global_hours: global
            .as_ref()
            .and_then(|v| v.get("window"))
            .map(window_hours)
            .unwrap_or(24),
    }
}

struct QuietHours {
    tz: String,
    start: String,
    end: String,
    jitter_seconds: i64,
}

async fn load_quiet(conn: &mut sqlx::PgConnection) -> QuietHours {
    let v = store::get_setting(&mut *conn, "delivery.quiet_hours")
        .await
        .ok()
        .flatten();
    let get = |k: &str, d: &str| -> String {
        v.as_ref()
            .and_then(|x| x.get(k))
            .and_then(|x| x.as_str())
            .unwrap_or(d)
            .to_string()
    };
    QuietHours {
        tz: get("timezone", "UTC"),
        start: get("start", "22:00"),
        end: get("end", "08:00"),
        jitter_seconds: v
            .as_ref()
            .and_then(|x| x.get("jitter_seconds"))
            .and_then(|x| x.as_i64())
            .unwrap_or(1800)
            .max(0),
    }
}

async fn counter_shards(conn: &mut sqlx::PgConnection) -> i64 {
    let v = store::get_setting(&mut *conn, "delivery.counter_shards")
        .await
        .ok()
        .flatten();
    v.and_then(|x| x.as_i64()).unwrap_or(10).clamp(1, 100)
}

fn jitter_secs(max: i64) -> i64 {
    if max <= 0 {
        return 0;
    }
    rand::Rng::gen_range(&mut rand::thread_rng(), 0..=max)
}

fn jitter_frac(range: f64) -> f64 {
    // Uniform in [-range, range].
    let span = range * 2.0;
    let r: f64 = rand::Rng::gen(&mut rand::thread_rng());
    -range + r * span
}

// ---------------------------------------------------------------------------
// Recipient resolution
// ---------------------------------------------------------------------------

async fn profile_vault_value(pool: &PgPool, cur: &Config, user_id: &str) -> Option<Value> {
    // Canonical 04 §4.2 envelope via crate::security (KDL-held key_secret).
    if let Ok(kdl) = crate::security::kdl_pool(pool, cur).await {
        if let Ok(v) = crate::security::decrypt_pii(pool, &kdl, cur, user_id).await {
            return Some(v);
        }
    }
    // Legacy fallback: rows written by the pre-migration direct format
    // (greenfield installs have none; kept so older fixtures still read).
    let (ct, nonce, tag) = store::pii_vault(pool, user_id).await.ok().flatten()?;
    decrypt_pii_vault(&cur.master_key, &ct, &nonce, &tag)
}

/// Resolve (address, profile email/phone hash) for a user+channel.
async fn resolve_recipient(
    pool: &PgPool,
    cur: &Config,
    user_id: &str,
    channel: &str,
    ledger: &store::LedgerRecord,
) -> (Option<String>, Option<Vec<u8>>) {
    let info = store::profile_info(pool, user_id).await.ok();
    let profile_hash = match (channel, &info) {
        ("email", Some(i)) => i.email_hash.clone(),
        ("sms", Some(i)) => i.phone_hash.clone(),
        _ => None,
    };
    let hash = profile_hash
        .clone()
        .or_else(|| ledger.recipient_hash.clone());
    // Vault first, then attributes fallbacks (see encrypt_pii_vault note).
    let vault = profile_vault_value(pool, cur, user_id).await;
    let key = if channel == "email" { "email" } else { "phone" };
    let address = vault
        .as_ref()
        .and_then(|v| v.get(key))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            info.as_ref().and_then(|i| {
                i.attributes
                    .get(key)
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            })
        });
    let resolved_hash = match (hash, &address) {
        (Some(h), _) => Some(h),
        (None, Some(addr)) => Some(recipient_hash_for(cur, channel, user_id, None, Some(addr))),
        (None, None) => None,
    };
    (address, resolved_hash)
}

async fn run_context(pool: &PgPool, run_id: Option<Uuid>) -> Value {
    let Some(run_id) = run_id else {
        return json!({});
    };
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT context FROM journeys.journey_runs WHERE run_id=$1")
            .bind(run_id)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    row.map(|r| r.0).unwrap_or_else(|| json!({}))
}

fn evt_id() -> String {
    format!("evt_{}", Uuid::now_v7().simple())
}

fn outbound_envelope(event_type: &str, data: Value) -> Value {
    json!({
        "event_id": evt_id(),
        "type": event_type,
        "occurred_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        "data": data,
    })
}

async fn enqueue_message_event(
    conn: &mut sqlx::PgConnection,
    event_type: &str,
    ledger: &store::LedgerRecord,
    extra: Value,
) -> Result<()> {
    let mut data = json!({
        "message_id": ledger.message_id,
        "user_id": ledger.user_id,
        "channel": ledger.channel,
        "provider": ledger.provider,
        "provider_message_id": ledger.provider_message_id,
    });
    if let Some(obj) = data.as_object_mut() {
        if let Some(extra_obj) = extra.as_object() {
            for (k, v) in extra_obj {
                obj.insert(k.clone(), v.clone());
            }
        }
        if event_type == "message.sent" {
            obj.insert(
                "sent_at".into(),
                json!(Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()),
            );
        }
        if event_type == "message.failed" {
            obj.insert(
                "failed_at".into(),
                json!(Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()),
            );
            obj.insert("status_reason".into(), json!(ledger.status_reason.clone()));
        }
    }
    let payload = outbound_envelope(event_type, data);
    store::enqueue_outbound_for_event(
        conn,
        event_type,
        Some(&ledger.user_id),
        &format!("{event_type}:{}", ledger.message_id),
        &payload,
    )
    .await
    .map_err(se)?;
    Ok(())
}

/// Exit all open runs for a user (unsubscribe / suppression paths).
pub async fn exit_user_runs(pool: &PgPool, user_id: &str, reason: &str) -> Result<usize> {
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let runs = exit_runs_and_enqueue(&mut tx, user_id, reason).await?;
    let count = runs.len();
    tx.commit().await.map_err(EngineError::from)?;
    Ok(count)
}

async fn exit_runs_and_enqueue(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    reason: &str,
) -> Result<Vec<(Uuid, Uuid, i32)>> {
    let runs = store::exit_open_runs(conn, user_id, reason)
        .await
        .map_err(se)?;
    for (run_id, journey_id, version) in &runs {
        let payload = outbound_envelope(
            "journey.exited",
            json!({
                "journey_id": journey_id.to_string(),
                "version": version,
                "run_id": run_id.to_string(),
                "user_id": user_id,
                "reason": reason,
                "exited_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            }),
        );
        store::enqueue_outbound_for_event(
            conn,
            "journey.exited",
            Some(user_id),
            &format!("journey.exited:{run_id}:v{version}"),
            &payload,
        )
        .await
        .map_err(se)?;
    }
    Ok(runs)
}

// ---------------------------------------------------------------------------
// SendPolicyGate (01 §9.4) — runs inside the claim transaction.
// ---------------------------------------------------------------------------

enum GateOutcome {
    Claimed { retry_refence: bool },
    Suppressed,
    Hold(DateTime<Utc>),
    Terminal,
    AlreadySending,
    NotFound,
}

async fn gate_and_claim(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<GateOutcome> {
    let ledger = store::get_ledger(&mut *conn, message_id)
        .await
        .map_err(se)?;
    let Some(ledger) = ledger else {
        return Ok(GateOutcome::NotFound);
    };
    match ledger.status.as_str() {
        "accepted" | "delivered" | "opened" | "clicked" | "bounced" | "failed" | "suppressed"
        | "reconciled" => return Ok(GateOutcome::Terminal),
        "sending" => {
            // Provider-retry refence: gate already passed and counters were
            // already incremented on the first claim.
            let refenced = store::refence_ledger(conn, message_id, lease_id, lease_until)
                .await
                .map_err(se)?;
            return Ok(if refenced {
                GateOutcome::Claimed {
                    retry_refence: true,
                }
            } else {
                GateOutcome::AlreadySending
            });
        }
        _ => {}
    }
    if let Some(scheduled) = ledger.scheduled_at {
        if scheduled > Utc::now() {
            return Ok(GateOutcome::Hold(scheduled));
        }
    }
    // 0. Erased users never send.
    if store::is_erased(&mut *conn, &ledger.user_id)
        .await
        .map_err(se)?
    {
        store::suppress_ledger(conn, message_id, "user_erased")
            .await
            .map_err(se)?;
        return Ok(GateOutcome::Suppressed);
    }
    // Recipient hash (ledger first, then profile-derived).
    let recipient_hash = match &ledger.recipient_hash {
        Some(h) => h.clone(),
        None => recipient_hash_for(cur, &ledger.channel, &ledger.user_id, None, None),
    };
    // 1. Suppression.
    if store::is_suppressed(&mut *conn, &ledger.channel, &recipient_hash)
        .await
        .map_err(se)?
    {
        store::suppress_ledger(conn, message_id, "suppressed")
            .await
            .map_err(se)?;
        return Ok(GateOutcome::Suppressed);
    }
    // 2. Consent (latest per channel x purpose; default marketing).
    let purpose = ledger
        .metadata
        .get("purpose")
        .and_then(|v| v.as_str())
        .unwrap_or("marketing")
        .to_string();
    let consent = store::latest_consent(&mut *conn, &ledger.user_id, &ledger.channel, &purpose)
        .await
        .map_err(se)?;
    let consent_ok = if purpose == "marketing" {
        consent.as_deref() == Some("granted")
    } else {
        !matches!(consent.as_deref(), Some("denied") | Some("revoked"))
    };
    if !consent_ok {
        store::suppress_ledger(conn, message_id, "consent_required")
            .await
            .map_err(se)?;
        return Ok(GateOutcome::Suppressed);
    }
    // 3/4. Frequency caps (sharded counters, summed over the window).
    let caps = load_caps(conn).await;
    let global_key = format!("send.user.{}.global.1h", ledger.user_id);
    let global_used = store::counter_sum(&mut *conn, &global_key, caps.global_hours)
        .await
        .map_err(se)?;
    if global_used >= caps.global_max {
        store::suppress_ledger(conn, message_id, "frequency_cap_global")
            .await
            .map_err(se)?;
        return Ok(GateOutcome::Suppressed);
    }
    let channel_key = format!("send.user.{}.{}", ledger.user_id, ledger.channel);
    let (channel_max, channel_hours) = channel_caps(conn, &ledger.channel).await;
    let channel_used = store::counter_sum(&mut *conn, &channel_key, channel_hours)
        .await
        .map_err(se)?;
    if channel_used >= channel_max {
        store::suppress_ledger(conn, message_id, "frequency_cap_channel")
            .await
            .map_err(se)?;
        return Ok(GateOutcome::Suppressed);
    }
    // 5. Quiet hours: hold + jitter; re-checked here on every claim.
    let quiet = load_quiet(conn).await;
    let (in_quiet, next_allowed) =
        store::quiet_hours_next(conn, &quiet.tz, &quiet.start, &quiet.end)
            .await
            .map_err(se)?;
    let hold_until = if in_quiet { next_allowed } else { None };
    if let Some(next) = hold_until {
        let jittered = next + chrono::Duration::seconds(jitter_secs(quiet.jitter_seconds));
        if jittered - Utc::now() <= chrono::Duration::hours(24) {
            store::hold_ledger(conn, message_id, jittered, "quiet_hours")
                .await
                .map_err(se)?;
            return Ok(GateOutcome::Hold(jittered));
        }
        store::suppress_ledger(conn, message_id, "quiet_hours_hold")
            .await
            .map_err(se)?;
        return Ok(GateOutcome::Suppressed);
    }
    // Pass: increment counters and claim in the same transaction.
    let shards = counter_shards(conn).await;
    store::counter_increment(conn, &global_key, Some(&ledger.user_id), shards)
        .await
        .map_err(se)?;
    store::counter_increment(conn, &channel_key, Some(&ledger.user_id), shards)
        .await
        .map_err(se)?;
    let claimed = store::claim_ledger(conn, message_id, lease_id, lease_until)
        .await
        .map_err(se)?;
    Ok(if claimed {
        GateOutcome::Claimed {
            retry_refence: false,
        }
    } else {
        GateOutcome::AlreadySending
    })
}

async fn channel_caps(conn: &mut sqlx::PgConnection, channel: &str) -> (i64, i64) {
    let key = format!("delivery.caps.channel.{channel}");
    let v = store::get_setting(&mut *conn, &key).await.ok().flatten();
    let default_max = if channel == "sms" { 2 } else { 5 };
    let max = v
        .as_ref()
        .and_then(|x| x.get("max"))
        .and_then(|x| x.as_i64())
        .unwrap_or(default_max);
    let hours = v
        .as_ref()
        .and_then(|x| x.get("window"))
        .map(window_hours)
        .unwrap_or(24);
    (max, hours)
}

// ---------------------------------------------------------------------------
// Send job processing
// ---------------------------------------------------------------------------

async fn extend_sending_lease(
    conn: &mut sqlx::PgConnection,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
    reason: &str,
    metadata_merge: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.send_ledger \
         SET lease_until=$3, status_reason=$4, metadata=metadata || $5::jsonb, updated_at=clock_timestamp() \
         WHERE message_id=$1 AND lease_id=$2 AND status='sending'",
    )
    .bind(message_id)
    .bind(lease_id)
    .bind(lease_until)
    .bind(reason)
    .bind(metadata_merge)
    .execute(&mut *conn)
    .await
    .map_err(EngineError::from)?;
    Ok(res.rows_affected() == 1)
}

#[allow(clippy::too_many_arguments)]
async fn process_send_job(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let message_id = job
        .payload
        .get("message_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if message_id.is_empty() {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::complete_job(
            &mut tx,
            job.job_id,
            job_lease,
            &json!({"error": "missing_message_id"}),
        )
        .await;
        let _ = tx.commit().await;
        return Ok(());
    }
    let ledger_lease = Uuid::now_v7();
    let ledger_lease_until = Utc::now() + chrono::Duration::seconds(180);
    // Claim transaction (gate + counters + sending lease).
    let outcome = {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let out = gate_and_claim(&mut tx, cur, &message_id, ledger_lease, ledger_lease_until).await;
        match out {
            Ok(outcome) => {
                tx.commit().await.map_err(EngineError::from)?;
                outcome
            }
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        }
    };
    match outcome {
        GateOutcome::NotFound | GateOutcome::Terminal => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"skipped": true}))
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::Suppressed => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ =
                store::complete_job(&mut tx, job.job_id, job_lease, &json!({"suppressed": true}))
                    .await
                    .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::Hold(when) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, when, "quiet_hours_hold")
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::AlreadySending => {
            let due = Utc::now() + chrono::Duration::seconds(5);
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, due, "already_sending")
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        GateOutcome::Claimed { retry_refence, .. } => {
            process_claimed_send(
                pool,
                cur,
                job,
                job_lease,
                &message_id,
                ledger_lease,
                retry_refence,
                email_adapter,
                sms_adapter,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_claimed_send(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    retry_refence: bool,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    let ledger = store::get_ledger(pool, message_id)
        .await
        .map_err(se)?
        .ok_or_else(|| EngineError::NotFound(message_id.to_string()))?;
    // Ambiguous previous attempt (metadata.ambiguous): never blind-resend
    // when we already hold a provider id; reconcile it instead.
    if retry_refence
        && ledger.metadata.get("ambiguous").and_then(|v| v.as_bool()) == Some(true)
        && ledger.provider_message_id.is_some()
    {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::finish_ledger(
            &mut tx,
            message_id,
            ledger_lease,
            "reconciled",
            Some("ambiguous_timeout"),
            None,
            &json!({}),
        )
        .await
        .map_err(se)?;
        let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"reconciled": true}))
            .await
            .map_err(se)?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    }
    // Template + recipient (PII resolved at send time only).
    let template = match ledger.template_id {
        Some(tid) => store::get_template(pool, tid).await.map_err(se)?,
        None => None,
    };
    let Some(template) = template else {
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "template_render_error",
        )
        .await;
    };
    if template.status == "archived" {
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "template_render_error",
        )
        .await;
    }
    let (address, _hash) =
        resolve_recipient(pool, cur, &ledger.user_id, &ledger.channel, &ledger).await;
    let Some(address) = address else {
        return finish_send_failed(
            pool,
            job,
            job_lease,
            message_id,
            ledger_lease,
            "invalid_recipient",
        )
        .await;
    };
    let info = store::profile_info(pool, &ledger.user_id)
        .await
        .map_err(se)
        .ok();
    let vault = profile_vault_value(pool, cur, &ledger.user_id).await;
    let profile_obj = json!({
        "user_id": ledger.user_id,
        "email": vault.as_ref().and_then(|v| v.get("email")).and_then(|v| v.as_str()),
        "phone": vault.as_ref().and_then(|v| v.get("phone")).and_then(|v| v.as_str()),
        "attributes": info.as_ref().map(|i| i.attributes.clone()).unwrap_or_else(|| json!({})),
    });
    let run_ctx = run_context(pool, ledger.run_id).await;
    let data = ledger
        .metadata
        .get("data")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let mut context = json!({
        "profile": profile_obj,
        "data": data,
        "vars": run_ctx,
        "event": Value::Null,
        "journey": {
            "journey_id": ledger.journey_id.map(|u| u.to_string()),
            "version": ledger.journey_version,
            "name": Value::Null,
        },
        "run": {
            "run_id": ledger.run_id.map(|u| u.to_string()),
            "entry_epoch": Value::Null,
        },
        "now": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    if ledger.channel == "email" {
        if let Some(obj) = context.as_object_mut() {
            let token = mint_unsubscribe_token(&unsubscribe_secret(cur), &ledger.user_id);
            obj.insert(
                "unsubscribe_url".into(),
                json!(format!("{}/unsubscribe/{token}", public_base_url())),
            );
        }
    }
    let is_email = ledger.channel == "email";
    let rendered_body = match render_template(&template.body, &context, is_email) {
        Ok(r) => r.text,
        Err(_) => {
            return finish_send_failed(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                "template_render_error",
            )
            .await
        }
    };
    let rendered_subject = match (&template.subject, is_email) {
        (Some(s), true) => match render_template(s, &context, false) {
            Ok(r) => Some(r.text),
            Err(_) => {
                return finish_send_failed(
                    pool,
                    job,
                    job_lease,
                    message_id,
                    ledger_lease,
                    "template_render_error",
                )
                .await
            }
        },
        _ => None,
    };
    let unsubscribe_url = if is_email {
        let token = mint_unsubscribe_token(&unsubscribe_secret(cur), &ledger.user_id);
        Some(format!("{}/unsubscribe/{token}", public_base_url()))
    } else {
        None
    };
    let outbound = OutboundMessage {
        channel: ledger.channel.clone(),
        to: address,
        from: template.from_email.clone(),
        subject: rendered_subject,
        html: if is_email {
            Some(rendered_body.clone())
        } else {
            None
        },
        text: Some(if is_email {
            // SES requires at least a text body in our adapter when Html
            // present is fine either way; send rendered body as Html only.
            rendered_body.clone()
        } else {
            rendered_body.clone()
        }),
        message_id: message_id.to_string(),
        unsubscribe_url,
    };
    // For email we pass Html=rendered and Text=None to the adapter: adjust.
    let outbound = if is_email {
        OutboundMessage {
            html: Some(rendered_body),
            text: None,
            ..outbound
        }
    } else {
        outbound
    };
    let adapter: &dyn ChannelAdapter = if is_email { email_adapter } else { sms_adapter };
    let result = adapter.send(&outbound).await;
    match result {
        Ok(outcome) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let finished = store::finish_ledger(
                &mut tx,
                message_id,
                ledger_lease,
                "accepted",
                None,
                Some(&outcome.provider_message_id),
                &json!({ "ambiguous": false }),
            )
            .await
            .map_err(se)?;
            if finished {
                let mut fresh = ledger.clone();
                fresh.provider_message_id = Some(outcome.provider_message_id.clone());
                fresh.status_reason = None;
                let _ = enqueue_message_event(&mut tx, "message.sent", &fresh, json!({})).await;
            }
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"accepted": true}))
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Permanent { reason, opt_out }) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            if opt_out {
                let hash = ledger.recipient_hash.clone().unwrap_or_else(|| {
                    recipient_hash_for(cur, &ledger.channel, &ledger.user_id, None, None)
                });
                let _ = store::upsert_suppression(
                    &mut tx,
                    "sms",
                    &hash,
                    "twilio_opt_out",
                    "provider",
                    &json!({}),
                    Some(&ledger.user_id),
                )
                .await;
            }
            let _ = store::finish_ledger(
                &mut tx,
                message_id,
                ledger_lease,
                "failed",
                Some(&reason),
                None,
                &json!({}),
            )
            .await
            .map_err(se)?;
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"failed": reason}))
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Ambiguous(msg)) => {
            // Stay in `sending`; the reconciler owns ambiguous rows. Extend
            // the lease a little and fail the job with backoff (the retry
            // path refences and reconciles instead of blind-resending
            // when a provider id is known).
            let delay = open_engage_connectors::webhooks::provider_backoff_secs(
                job.attempt.max(1) as u32,
                jitter_frac(0.1),
            );
            let due = Utc::now() + chrono::Duration::seconds(delay.max(5) as i64);
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = extend_sending_lease(
                &mut tx,
                message_id,
                ledger_lease,
                Utc::now() + chrono::Duration::seconds(180),
                "provider_unavailable",
                &json!({ "ambiguous": true }),
            )
            .await;
            let dead = job.attempt >= job.max_attempts;
            let _ = store::fail_job(&mut tx, job.job_id, job_lease, &msg, due, dead)
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Err(AdapterError::Retryable {
            retry_after_secs,
            reason,
        }) => {
            retryable_outcome(
                pool,
                job,
                job_lease,
                message_id,
                ledger_lease,
                retry_after_secs.unwrap_or(0),
                &reason,
            )
            .await
        }
        Err(AdapterError::Config(reason)) => {
            retryable_outcome(pool, job, job_lease, message_id, ledger_lease, 0, &reason).await
        }
    }
}

async fn retryable_outcome(
    pool: &PgPool,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    retry_after_secs: u64,
    reason: &str,
) -> Result<()> {
    let backoff = open_engage_connectors::webhooks::provider_backoff_secs(
        job.attempt.max(1) as u32,
        jitter_frac(0.1),
    );
    let delay = backoff.max(retry_after_secs).min(3600);
    let due = Utc::now() + chrono::Duration::seconds(delay as i64);
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    if job.attempt >= job.max_attempts {
        let _ = store::finish_ledger(
            &mut tx,
            message_id,
            ledger_lease,
            "failed",
            Some("provider_unavailable"),
            None,
            &json!({}),
        )
        .await
        .map_err(se)?;
        let _ = store::fail_job(&mut tx, job.job_id, job_lease, reason, due, true)
            .await
            .map_err(se)?;
    } else {
        // Stay `sending` with lease extended to the retry time; the job
        // retry refences the lease without re-running the gate.
        let _ = extend_sending_lease(
            &mut tx,
            message_id,
            ledger_lease,
            due,
            "provider_rate_limited",
            &json!({}),
        )
        .await;
        let _ = store::fail_job(&mut tx, job.job_id, job_lease, reason, due, false)
            .await
            .map_err(se)?;
    }
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

async fn finish_send_failed(
    pool: &PgPool,
    job: &store::JobRecord,
    job_lease: Uuid,
    message_id: &str,
    ledger_lease: Uuid,
    reason: &str,
) -> Result<()> {
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let _ = store::finish_ledger(
        &mut tx,
        message_id,
        ledger_lease,
        "failed",
        Some(reason),
        None,
        &json!({}),
    )
    .await
    .map_err(se)?;
    let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"failed": reason}))
        .await
        .map_err(se)?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Webhook job processing (ActivationPolicyGate; caps/quiet never apply)
// ---------------------------------------------------------------------------

async fn activation_gate(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    outbound: &store::OutboundRecord,
) -> Option<String> {
    let Some(user_id) = &outbound.subject_id else {
        return None;
    };
    if store::is_erased(&mut *conn, user_id)
        .await
        .map_err(se)
        .ok()
        .unwrap_or(false)
    {
        return Some("user_erased".into());
    }
    let consent = store::latest_consent(&mut *conn, user_id, "webhook", "analytics")
        .await
        .map_err(se)
        .ok()
        .flatten();
    if matches!(consent.as_deref(), Some("denied") | Some("revoked")) {
        return Some("consent_required".into());
    }
    // Suppression candidates: webhook hashes + profile email/phone hashes.
    let mut candidates: Vec<Vec<u8>> = vec![
        hmac_hash(&cur.pii_hash_key, "webhook", user_id),
        hmac_hash(&cur.pii_hash_key, "", user_id),
    ];
    // Profile email/phone hashes are also suppression candidates:
    if let Ok(Some(row)) =
        sqlx::query("SELECT email_hash, phone_hash FROM identity.profiles WHERE user_id=$1")
            .bind(user_id)
            .fetch_optional(&mut *conn)
            .await
    {
        if let Ok(Some(h)) = row.try_get::<Option<Vec<u8>>, _>("email_hash") {
            candidates.push(h);
        }
        if let Ok(Some(h)) = row.try_get::<Option<Vec<u8>>, _>("phone_hash") {
            candidates.push(h);
        }
    }
    for hash in &candidates {
        if store::is_suppressed(&mut *conn, "webhook", hash)
            .await
            .map_err(se)
            .unwrap_or(false)
        {
            return Some("suppressed".into());
        }
    }
    None
}

async fn process_webhook_job(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
) -> Result<()> {
    let event_id_str = job
        .payload
        .get("webhook_event_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let Ok(event_id) = event_id_str.parse::<Uuid>() else {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::complete_job(
            &mut tx,
            job.job_id,
            job_lease,
            &json!({"error": "bad_webhook_event_id"}),
        )
        .await;
        let _ = tx.commit().await;
        return Ok(());
    };
    claim_and_deliver(pool, cur, job, job_lease, event_id).await
}

async fn claim_and_deliver(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    event_id: Uuid,
) -> Result<()> {
    #[allow(clippy::large_enum_variant)]
    enum Claim2 {
        Deliver {
            outbound: store::OutboundRecord,
            destination: store::DestinationRecord,
            lease: Uuid,
        },
        Done,
        Reschedule(DateTime<Utc>, String),
    }
    let claim = {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let outbound = store::get_outbound(&mut *tx, event_id).await.map_err(se)?;
        let result = match outbound {
            None => Claim2::Done,
            Some(ob) if ob.status != "pending" && ob.status != "failed" => Claim2::Done,
            Some(ob) => {
                let dest = store::get_destination(&mut *tx, ob.destination_id)
                    .await
                    .map_err(se)?;
                match dest {
                    None => Claim2::Done,
                    Some(dest) if dest.status != "active" => {
                        let _ = store::cancel_outbound(&mut tx, event_id, "destination_disabled")
                            .await
                            .map_err(se)?;
                        Claim2::Done
                    }
                    Some(dest) => {
                        if store::count_delivering(&mut *tx, dest.destination_id)
                            .await
                            .map_err(se)?
                            >= dest.concurrency_limit as i64
                        {
                            Claim2::Reschedule(
                                Utc::now() + chrono::Duration::seconds(2),
                                "destination_concurrency".into(),
                            )
                        } else if let Some(reason) = activation_gate(&mut tx, cur, &ob).await {
                            let _ = store::cancel_outbound(&mut tx, event_id, &reason)
                                .await
                                .map_err(se)?;
                            Claim2::Done
                        } else {
                            let lease = Uuid::now_v7();
                            let until = Utc::now()
                                + chrono::Duration::milliseconds(
                                    dest.timeout_ms.max(1000) as i64 + 30_000,
                                );
                            let ok = store::claim_outbound(&mut tx, event_id, lease, until)
                                .await
                                .map_err(se)?;
                            if ok {
                                Claim2::Deliver {
                                    outbound: ob,
                                    destination: dest,
                                    lease,
                                }
                            } else {
                                Claim2::Reschedule(
                                    Utc::now() + chrono::Duration::seconds(5),
                                    "claim_race".into(),
                                )
                            }
                        }
                    }
                }
            }
        };
        tx.commit().await.map_err(EngineError::from)?;
        result
    };
    match claim {
        Claim2::Done => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::complete_job(&mut tx, job.job_id, job_lease, &json!({"done": true}))
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Claim2::Reschedule(due, why) => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let _ = store::reschedule_job(&mut tx, job.job_id, job_lease, due, &why)
                .await
                .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            Ok(())
        }
        Claim2::Deliver {
            outbound,
            destination,
            lease,
        } => deliver_outbound(pool, cur, job, job_lease, &outbound, &destination, lease).await,
    }
}

async fn deliver_outbound(
    pool: &PgPool,
    cur: &Config,
    job: &store::JobRecord,
    job_lease: Uuid,
    outbound: &store::OutboundRecord,
    destination: &store::DestinationRecord,
    lease: Uuid,
) -> Result<()> {
    let secret = decrypt_secret(
        &cur.master_key,
        &destination.signing_secret_ciphertext,
        &destination.signing_secret_nonce,
    );
    let Some(secret) = secret else {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let _ = store::finish_outbound(
            &mut tx,
            outbound.webhook_event_id,
            lease,
            "dead",
            None,
            Some("secret_undecryptable"),
            None,
        )
        .await
        .map_err(se)?;
        let _ = store::fail_job(
            &mut tx,
            job.job_id,
            job_lease,
            "secret_undecryptable",
            Utc::now(),
            true,
        )
        .await
        .map_err(se)?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(());
    };
    let raw_body = serde_json::to_vec(&outbound.payload).unwrap_or_default();
    let event_id = outbound
        .payload
        .get("event_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let timestamp = Utc::now().timestamp().to_string();
    let attempt_no = (outbound.attempts + 1) as u32;
    let headers = signed_headers(
        &secret,
        &event_id,
        &outbound.event_type,
        &outbound.webhook_event_id.to_string(),
        attempt_no,
        &timestamp,
        &raw_body,
    );
    let mut policy = SsrfPolicy::from_env();
    policy.allow_insecure_loopback = policy.allow_insecure_loopback || cur.allow_insecure_webhooks;
    let resolver: Arc<dyn DnsResolver> = Arc::new(SystemResolver);
    let req = open_engage_connectors::webhooks::WebhookRequest {
        url: destination.endpoint_url.clone(),
        body: raw_body,
        headers,
        timeout_ms: destination.timeout_ms.max(100) as u64,
    };
    let result = deliver(&policy, resolver.as_ref(), &req).await;
    let attempts_total = outbound.attempts + 1;
    let max_attempts = destination.max_attempts.max(1);
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    match result {
        Ok(outcome) if classify_status(outcome.status) == "success" => {
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "delivered",
                Some(outcome.status as i32),
                None,
                None,
            )
            .await
            .map_err(se)?;
            let _ =
                store::complete_job(&mut tx, job.job_id, job_lease, &json!({"delivered": true}))
                    .await
                    .map_err(se)?;
        }
        Ok(outcome) if classify_status(outcome.status) == "retryable" => {
            let error = format!("http status {}", outcome.status);
            retry_or_dead(
                &mut tx,
                job,
                job_lease,
                outbound,
                lease,
                attempts_total,
                max_attempts,
                Some(outcome.status as i32),
                &error,
                outcome.retry_after_secs,
            )
            .await?;
        }
        Ok(outcome) => {
            let error = format!("http status {}", outcome.status);
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "dead",
                Some(outcome.status as i32),
                Some(&error),
                None,
            )
            .await
            .map_err(se)?;
            let _ = store::fail_job(&mut tx, job.job_id, job_lease, &error, Utc::now(), true)
                .await
                .map_err(se)?;
        }
        Err(DeliverError::Blocked(reason)) => {
            let error = format!("destination_url_blocked:{reason}");
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "dead",
                None,
                Some(&error),
                None,
            )
            .await
            .map_err(se)?;
            let _ = store::fail_job(&mut tx, job.job_id, job_lease, &error, Utc::now(), true)
                .await
                .map_err(se)?;
        }
        Err(DeliverError::Permanent(msg)) => {
            let _ = store::finish_outbound(
                &mut tx,
                outbound.webhook_event_id,
                lease,
                "dead",
                None,
                Some(&msg),
                None,
            )
            .await
            .map_err(se)?;
            let _ = store::fail_job(&mut tx, job.job_id, job_lease, &msg, Utc::now(), true)
                .await
                .map_err(se)?;
        }
        Err(DeliverError::Retryable(msg)) => {
            let error = msg.chars().take(500).collect::<String>();
            retry_or_dead(
                &mut tx,
                job,
                job_lease,
                outbound,
                lease,
                attempts_total,
                max_attempts,
                None,
                &error,
                None,
            )
            .await?;
        }
    }
    tx.commit().await.map_err(EngineError::from)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn retry_or_dead(
    tx: &mut sqlx::PgConnection,
    job: &store::JobRecord,
    job_lease: Uuid,
    outbound: &store::OutboundRecord,
    lease: Uuid,
    attempts_total: i32,
    max_attempts: i32,
    http_status: Option<i32>,
    error: &str,
    retry_after_secs: Option<u64>,
) -> Result<()> {
    if attempts_total >= max_attempts {
        store::finish_outbound(
            tx,
            outbound.webhook_event_id,
            lease,
            "dead",
            http_status,
            Some(error),
            None,
        )
        .await
        .map_err(se)?;
        store::fail_job(tx, job.job_id, job_lease, error, Utc::now(), true)
            .await
            .map_err(se)?;
        return Ok(());
    }
    let mut delay = webhook_backoff_secs(attempts_total as u32, jitter_frac(0.2));
    if let Some(ra) = retry_after_secs {
        delay = delay.max(ra.min(WEBHOOK_BACKOFF_SECS[6]));
    }
    let due = Utc::now() + chrono::Duration::seconds(delay as i64);
    store::finish_outbound(
        tx,
        outbound.webhook_event_id,
        lease,
        "failed",
        http_status,
        Some(error),
        Some(due),
    )
    .await
    .map_err(se)?;
    store::fail_job(tx, job.job_id, job_lease, error, due, false)
        .await
        .map_err(se)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Tick + reconciler
// ---------------------------------------------------------------------------

/// Process-wide provider adapters. Built once so the HTTP clients (and
/// their connection pools) are reused across ticks and sends instead of
/// being reconstructed every second.
fn default_adapters() -> (&'static SesChannelAdapter, &'static TwilioChannelAdapter) {
    static EMAIL: std::sync::OnceLock<SesChannelAdapter> = std::sync::OnceLock::new();
    static SMS: std::sync::OnceLock<TwilioChannelAdapter> = std::sync::OnceLock::new();
    (
        EMAIL.get_or_init(SesChannelAdapter::from_env),
        SMS.get_or_init(TwilioChannelAdapter::from_env),
    )
}

/// Max jobs claimed per tick (one short claim transaction each).
const TICK_MAX_JOBS: usize = 20;
/// Lease for a claimed delivery job before the reconciler may reclaim it.
const JOB_LEASE_SECONDS: i64 = 300;

pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    let (email, sms) = default_adapters();
    tick_with_adapters(pool, cfg, email, sms).await
}

pub async fn tick_with_adapters(
    pool: &PgPool,
    cfg: &Config,
    email_adapter: &dyn ChannelAdapter,
    sms_adapter: &dyn ChannelAdapter,
) -> Result<()> {
    // Reconciler: stale `sending` rows with no scheduled job retry.
    let _ = store::reconcile_stale_sending(pool).await;
    for _ in 0..TICK_MAX_JOBS {
        // Claim one job per short transaction (provider calls happen
        // outside any transaction).
        let job_lease = Uuid::now_v7();
        let claimed = {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            let until = Utc::now() + chrono::Duration::seconds(JOB_LEASE_SECONDS);
            let jobs = store::claim_jobs(
                &mut tx,
                &["delivery.send", "delivery.webhook"],
                job_lease,
                until,
                "delivery-worker",
                1,
            )
            .await
            .map_err(se)?;
            tx.commit().await.map_err(EngineError::from)?;
            jobs.into_iter().next()
        };
        let Some(job) = claimed else {
            break;
        };
        if job.kind == "delivery.send" {
            let _ = process_send_job(pool, cfg, &job, job_lease, email_adapter, sms_adapter).await;
        } else if job.kind == "delivery.webhook" {
            let _ = process_webhook_job(pool, cfg, &job, job_lease).await;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Provider-event application (persist-first, applied in the same tx)
// ---------------------------------------------------------------------------

pub struct SesEventInput {
    pub provider_event_id: String,
    pub provider_message_id: Option<String>,
    pub event_type_raw: String,
    pub bounce_type: Option<String>,
    pub bounce_sub_type: Option<String>,
    pub recipients: Vec<String>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub raw_sha256: [u8; 32],
    pub payload: Value,
}

pub struct TwilioEventInput {
    pub message_sid: String,
    pub status_raw: String,
    pub error_code: Option<String>,
    pub body: Option<String>,
    pub to: Option<String>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub raw_sha256: [u8; 32],
    pub payload: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderApplyOutcome {
    Applied,
    Duplicate,
    NotPersisted,
}

const SES_OPT_OUT_KEYWORDS: &[&str] = &["STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT"];

fn user_for_ses_recipient(cur: &Config, email: &str) -> Vec<u8> {
    hmac_hash(
        &cur.pii_hash_key,
        "email",
        &normalize_address("email", email),
    )
}

async fn apply_suppression_for_recipients(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    channel: &str,
    reason: &str,
    source: &str,
    recipients: &[String],
    ledger: Option<&store::LedgerRecord>,
) -> Result<()> {
    if let Some(l) = ledger {
        if let Some(hash) = &l.recipient_hash {
            store::upsert_suppression(
                conn,
                channel,
                hash,
                reason,
                source,
                &json!({}),
                Some(&l.user_id),
            )
            .await
            .map_err(se)?;
            exit_runs_and_enqueue(conn, &l.user_id, "suppressed").await?;
            return Ok(());
        }
    }
    for recipient in recipients {
        let hash = if channel == "sms" {
            hmac_hash(&cur.pii_hash_key, "sms", recipient.trim())
        } else {
            user_for_ses_recipient(cur, recipient)
        };
        let user_id = store::find_user_by_hash(&mut *conn, channel, &hash)
            .await
            .map_err(se)?;
        // The profile hash column equals this HMAC for email/phone, so a
        // lookup by computed hash finds the user; fall back to the hash.
        store::upsert_suppression(
            &mut *conn,
            channel,
            &hash,
            reason,
            source,
            &json!({}),
            user_id.as_deref(),
        )
        .await
        .map_err(se)?;
        if let Some(uid) = user_id {
            exit_runs_and_enqueue(conn, &uid, "suppressed").await?;
        }
    }
    Ok(())
}

async fn ses_transition(
    tx: &mut sqlx::PgConnection,
    ledger: Option<&store::LedgerRecord>,
    from: &[&str],
    to: &str,
    reason: Option<&str>,
) -> Result<bool> {
    match ledger {
        Some(l) => {
            store::transition_ledger(tx, &l.message_id.clone(), from, to, reason, &json!({}))
                .await
                .map_err(se)
        }
        None => Ok(false),
    }
}

pub async fn apply_ses_event(
    pool: &PgPool,
    cur: &Config,
    ev: &SesEventInput,
) -> Result<ProviderApplyOutcome> {
    let raw_type = ev.event_type_raw.trim().to_lowercase();
    if raw_type == "send" || raw_type == "subscription" {
        return Ok(ProviderApplyOutcome::NotPersisted);
    }
    let (event_type, _ledger_status): (&str, ()) = match raw_type.as_str() {
        "delivery" => ("delivered", ()),
        "bounce" => ("bounced", ()),
        "complaint" => ("complained", ()),
        "reject" => ("failed", ()),
        "rendering failure" => ("failed", ()),
        "deliverydelay" => ("undelivered", ()),
        "delivery_delay" => ("undelivered", ()),
        "open" => ("opened", ()),
        "click" => ("clicked", ()),
        _ => ("failed", ()),
    };
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let ledger = match &ev.provider_message_id {
        Some(pid) => store::get_ledger_by_provider(&mut *tx, "ses", pid)
            .await
            .map_err(se)?,
        None => None,
    };
    let recipient_hash = ledger
        .as_ref()
        .and_then(|l| l.recipient_hash.clone())
        .or_else(|| {
            ev.recipients
                .first()
                .map(|r| user_for_ses_recipient(cur, r))
        });
    let inserted = store::insert_provider_event(
        &mut tx,
        "ses",
        &ev.provider_event_id,
        event_type,
        ledger.as_ref().map(|l| l.message_id.as_str()),
        ev.provider_message_id.as_deref(),
        recipient_hash.as_deref(),
        ev.occurred_at,
        &ev.payload,
        &ev.raw_sha256,
    )
    .await
    .map_err(se)?;
    if !inserted {
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(ProviderApplyOutcome::Duplicate);
    }
    // Apply mappings (first terminal wins via guarded transitions).
    let known = matches!(
        raw_type.as_str(),
        "delivery"
            | "bounce"
            | "complaint"
            | "reject"
            | "rendering failure"
            | "deliverydelay"
            | "delivery_delay"
            | "open"
            | "click"
    );
    if known {
        match raw_type.as_str() {
            "delivery" => {
                if ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "reconciled"],
                    "delivered",
                    None,
                )
                .await?
                {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = None;
                        let _ = enqueue_message_event(
                            &mut tx,
                            "message.delivered",
                            &l2,
                            json!({
                                "delivered_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
                            }),
                        )
                        .await;
                    }
                }
            }
            "bounce" => {
                let bounce_type = ev.bounce_type.clone().unwrap_or_default();
                if bounce_type.eq_ignore_ascii_case("Permanent") {
                    let done = ses_transition(
                        &mut tx,
                        ledger.as_ref(),
                        &["queued", "sending", "accepted", "delivered", "reconciled"],
                        "bounced",
                        Some("bounce"),
                    )
                    .await?;
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("bounce".into());
                        if done {
                            let _ = enqueue_message_event(&mut tx, "message.bounced", &l2, json!({
                                "bounce_type": bounce_type,
                                "bounce_subtype": ev.bounce_sub_type,
                                "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                            })).await;
                        }
                    }
                    apply_suppression_for_recipients(
                        &mut tx,
                        cur,
                        "email",
                        "bounce",
                        "provider",
                        &ev.recipients,
                        ledger.as_ref(),
                    )
                    .await?;
                } else {
                    // Transient / Undetermined: soft bounce -> failed.
                    let done = ses_transition(
                        &mut tx,
                        ledger.as_ref(),
                        &["queued", "sending", "accepted", "reconciled"],
                        "failed",
                        Some("soft_bounce"),
                    )
                    .await?;
                    if done {
                        if let Some(l) = &ledger {
                            let mut l2 = l.clone();
                            l2.status_reason = Some("soft_bounce".into());
                            let _ =
                                enqueue_message_event(&mut tx, "message.failed", &l2, json!({}))
                                    .await;
                        }
                    }
                }
            }
            "complaint" => {
                let done = ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "delivered", "reconciled"],
                    "bounced",
                    Some("complaint"),
                )
                .await?;
                if done {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("complaint".into());
                        let _ = enqueue_message_event(
                            &mut tx,
                            "message.bounced",
                            &l2,
                            json!({
                                "bounce_type": "Complaint",
                                "bounced_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                            }),
                        )
                        .await;
                    }
                }
                apply_suppression_for_recipients(
                    &mut tx,
                    cur,
                    "email",
                    "complaint",
                    "provider",
                    &ev.recipients,
                    ledger.as_ref(),
                )
                .await?;
            }
            "reject" => {
                if ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "reconciled"],
                    "failed",
                    Some("provider_rejected"),
                )
                .await?
                {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("provider_rejected".into());
                        let _ =
                            enqueue_message_event(&mut tx, "message.failed", &l2, json!({})).await;
                    }
                }
            }
            "rendering failure" => {
                if ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["queued", "sending", "accepted", "reconciled"],
                    "failed",
                    Some("template_render_error"),
                )
                .await?
                {
                    if let Some(l) = &ledger {
                        let mut l2 = l.clone();
                        l2.status_reason = Some("template_render_error".into());
                        let _ =
                            enqueue_message_event(&mut tx, "message.failed", &l2, json!({})).await;
                    }
                }
            }
            "open" => {
                let _ = ses_transition(&mut tx, ledger.as_ref(), &["delivered"], "opened", None)
                    .await?;
            }
            "click" => {
                let _ = ses_transition(
                    &mut tx,
                    ledger.as_ref(),
                    &["delivered", "opened"],
                    "clicked",
                    None,
                )
                .await?;
            }
            _ => {}
        }
    }
    store::mark_provider_event_processed(&mut tx, "ses", &ev.provider_event_id, None)
        .await
        .map_err(se)?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(ProviderApplyOutcome::Applied)
}

pub async fn apply_twilio_event(
    pool: &PgPool,
    cur: &Config,
    ev: &TwilioEventInput,
) -> Result<ProviderApplyOutcome> {
    let status = ev.status_raw.trim().to_lowercase();
    let body_upper = ev
        .body
        .as_deref()
        .map(|b| b.trim().to_uppercase())
        .unwrap_or_default();
    // Inbound opt-out / opt-in keywords.
    if SES_OPT_OUT_KEYWORDS.contains(&body_upper.as_str()) && !body_upper.is_empty() {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let ledger = store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid)
            .await
            .map_err(se)?;
        let event_id = format!("{}:unsubscribed:{body_upper}", ev.message_sid);
        let hash = ledger
            .as_ref()
            .and_then(|l| l.recipient_hash.clone())
            .or_else(|| {
                ev.to
                    .as_ref()
                    .map(|to| hmac_hash(&cur.pii_hash_key, "sms", to.trim()))
            });
        let inserted = store::insert_provider_event(
            &mut tx,
            "twilio",
            &event_id,
            "unsubscribed",
            ledger.as_ref().map(|l| l.message_id.as_str()),
            Some(&ev.message_sid),
            hash.as_deref(),
            ev.occurred_at,
            &ev.payload,
            &ev.raw_sha256,
        )
        .await
        .map_err(se)?;
        if inserted {
            apply_suppression_for_recipients(
                &mut tx,
                cur,
                "sms",
                "twilio_opt_out",
                "provider",
                ev.to
                    .as_ref()
                    .map(|t| vec![t.clone()])
                    .unwrap_or_default()
                    .as_slice(),
                ledger.as_ref(),
            )
            .await?;
            store::mark_provider_event_processed(&mut tx, "twilio", &event_id, None)
                .await
                .map_err(se)?;
        }
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(if inserted {
            ProviderApplyOutcome::Applied
        } else {
            ProviderApplyOutcome::Duplicate
        });
    }
    if body_upper == "START" || body_upper == "UNSTOP" {
        let mut tx = pool.begin().await.map_err(EngineError::from)?;
        let ledger = store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid)
            .await
            .map_err(se)?;
        let mut candidates: Vec<Vec<u8>> = Vec::new();
        if let Some(l) = &ledger {
            if let Some(h) = &l.recipient_hash {
                candidates.push(h.clone());
            }
        }
        if let Some(to) = &ev.to {
            candidates.push(hmac_hash(&cur.pii_hash_key, "sms", to.trim()));
        }
        for hash in &candidates {
            let _ = store::delete_suppression_reason(&mut tx, "sms", hash, "twilio_opt_out")
                .await
                .map_err(se)?;
        }
        store::insert_audit(
            &mut tx,
            "suppression.deleted",
            "system",
            None,
            Some("user"),
            ledger.as_ref().map(|l| l.user_id.as_str()),
            &json!({ "channel": "sms", "reason": "twilio_opt_out" }),
        )
        .await
        .map_err(se)?;
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(ProviderApplyOutcome::NotPersisted);
    }
    match status.as_str() {
        "accepted" | "scheduled" | "queued" | "read" => {
            return Ok(ProviderApplyOutcome::NotPersisted)
        }
        "sent" => {
            let mut tx = pool.begin().await.map_err(EngineError::from)?;
            if let Some(l) = store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid)
                .await
                .map_err(se)?
            {
                let done = store::transition_ledger(
                    &mut tx,
                    &l.message_id.clone(),
                    &["queued", "sending", "reconciled"],
                    "accepted",
                    None,
                    &json!({}),
                )
                .await
                .map_err(se)?;
                if done {
                    let mut l2 = l.clone();
                    l2.status_reason = None;
                    let _ = enqueue_message_event(&mut tx, "message.sent", &l2, json!({})).await;
                }
            }
            tx.commit().await.map_err(EngineError::from)?;
            return Ok(ProviderApplyOutcome::NotPersisted);
        }
        _ => {}
    }
    let (event_type, to_status, reason): (&str, &str, Option<&str>) = match status.as_str() {
        "delivered" => ("delivered", "delivered", None),
        "undelivered" => ("undelivered", "failed", Some("provider_undelivered")),
        "failed" => ("failed", "failed", Some("provider_failed")),
        "canceled" => ("failed", "failed", Some("provider_cancelled")),
        "partially_delivered" => ("failed", "failed", Some("provider_partially_delivered")),
        _ => ("failed", "failed", None),
    };
    let known = matches!(
        status.as_str(),
        "delivered" | "undelivered" | "failed" | "canceled" | "partially_delivered"
    );
    let provider_event_id = format!("{}:{}", ev.message_sid, ev.status_raw);
    let mut tx = pool.begin().await.map_err(EngineError::from)?;
    let ledger = store::get_ledger_by_provider(&mut *tx, "twilio", &ev.message_sid)
        .await
        .map_err(se)?;
    let mut meta = json!({});
    if let Some(code) = &ev.error_code {
        meta = json!({ "twilio_error_code": code });
    }
    let inserted = store::insert_provider_event(
        &mut tx,
        "twilio",
        &provider_event_id,
        event_type,
        ledger.as_ref().map(|l| l.message_id.as_str()),
        Some(&ev.message_sid),
        ledger
            .as_ref()
            .and_then(|l| l.recipient_hash.clone())
            .as_deref(),
        ev.occurred_at,
        &ev.payload,
        &ev.raw_sha256,
    )
    .await
    .map_err(se)?;
    if !inserted {
        tx.commit().await.map_err(EngineError::from)?;
        return Ok(ProviderApplyOutcome::Duplicate);
    }
    if known {
        if let Some(l) = &ledger {
            let from: &[&str] = if to_status == "delivered" {
                &["queued", "sending", "accepted", "reconciled"]
            } else {
                &["queued", "sending", "accepted", "delivered", "reconciled"]
            };
            let done = store::transition_ledger(
                &mut tx,
                &l.message_id.clone(),
                from,
                to_status,
                reason,
                &meta,
            )
            .await
            .map_err(se)?;
            if done {
                let mut l2 = l.clone();
                l2.status_reason = reason.map(|s| s.to_string());
                let outbound_type = if to_status == "delivered" {
                    "message.delivered"
                } else {
                    "message.failed"
                };
                let extra = if to_status == "delivered" {
                    json!({ "delivered_at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string() })
                } else {
                    json!({})
                };
                let _ = enqueue_message_event(&mut tx, outbound_type, &l2, extra).await;
            }
        }
    }
    store::mark_provider_event_processed(&mut tx, "twilio", &provider_event_id, None)
        .await
        .map_err(se)?;
    tx.commit().await.map_err(EngineError::from)?;
    Ok(ProviderApplyOutcome::Applied)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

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
        assert!(
            render_template("{% for i in data.big %}{{ i }}{% endfor %}", &ctx, false).is_err()
        );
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
            let payload =
                json!({"user_id":"usr_abc","channel":"email","purpose":"marketing","exp":1});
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
}
