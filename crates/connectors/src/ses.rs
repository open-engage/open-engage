//! Amazon SES v2 adapter (`POST /v2/email/outbound-emails`, 01 §13.4) with
//! hand-rolled AWS SigV4 signing (hmac+sha2 canonical request), plus SNS
//! signature verification helpers for the SES provider webhook (01 §13.1).
//! Credentials come from env; missing config yields a typed `Config`
//! error, never a panic. RSA verification is implemented directly
//! (DER parse + PKCS#1 v1.5 modpow) because no RSA/x509 crate is available.

use sha2::{Digest, Sha256};

use crate::webhooks::{constant_time_eq_pub, sha1};

// ---------------------------------------------------------------------------
// SES send
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct SesConfig {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub region: String,
    pub from_email: Option<String>,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum SesError {
    #[error("ses config: {0}")]
    Config(String),
    #[error("ses retryable: {message}")]
    Retryable {
        retry_after_secs: Option<u64>,
        message: String,
    },
    #[error("ses permanent: {message}")]
    Permanent { reason: String, message: String },
    #[error("ses ambiguous timeout: {0}")]
    Ambiguous(String),
}

#[derive(Debug, Clone)]
pub struct SesSendRequest {
    pub from: String,
    pub to: String,
    pub subject: String,
    pub html: Option<String>,
    pub text: Option<String>,
    pub tags: Vec<(String, String)>,
    pub unsubscribe_url: Option<String>,
    pub trace_headers: reqwest::header::HeaderMap,
}

#[derive(Debug, Clone)]
pub struct SesOutcome {
    pub provider_message_id: String,
    pub response: crate::ProviderResponseCapture,
}

#[derive(Debug, Clone)]
pub struct SesAdapter {
    config: SesConfig,
    endpoint: String,
    client: reqwest::Client,
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

impl SesAdapter {
    pub fn new(config: SesConfig, endpoint: String) -> Result<Self, SesError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| SesError::Config(e.to_string()))?;
        Ok(Self::with_client(config, endpoint, client))
    }

    /// Construct with a shared provider HTTP client (per-connection channel
    /// adapters pass the shared no-redirect/no-proxy client).
    pub fn with_client(config: SesConfig, endpoint: String, client: reqwest::Client) -> Self {
        SesAdapter {
            config,
            endpoint,
            client,
        }
    }

    pub fn from_env() -> Result<Self, SesError> {
        let access_key_id = env_nonempty("OPENENGAGE_SES_ACCESS_KEY_ID")
            .or_else(|| env_nonempty("AWS_ACCESS_KEY_ID"))
            .ok_or_else(|| SesError::Config("OPENENGAGE_SES_ACCESS_KEY_ID is not set".into()))?;
        let secret_access_key = env_nonempty("OPENENGAGE_SES_SECRET_ACCESS_KEY")
            .or_else(|| env_nonempty("AWS_SECRET_ACCESS_KEY"))
            .ok_or_else(|| {
                SesError::Config("OPENENGAGE_SES_SECRET_ACCESS_KEY is not set".into())
            })?;
        let region = env_nonempty("OPENENGAGE_SES_REGION")
            .or_else(|| env_nonempty("AWS_REGION"))
            .unwrap_or_else(|| "us-east-1".into());
        let from_email = env_nonempty("OPENENGAGE_SES_FROM_EMAIL");
        let endpoint = env_nonempty("OPENENGAGE_SES_ENDPOINT_URL")
            .unwrap_or_else(|| format!("https://email.{region}.amazonaws.com"));
        SesAdapter::new(
            SesConfig {
                access_key_id,
                secret_access_key,
                region,
                from_email,
            },
            endpoint,
        )
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn from_email(&self) -> Option<&str> {
        self.config.from_email.as_deref()
    }

    /// Send one email. Subject/from/to have CR/LF stripped (SEC-019).
    pub async fn send_email(&self, req: &SesSendRequest) -> Result<SesOutcome, SesError> {
        let subject = strip_crlf(&req.subject);
        let from = strip_crlf(&req.from);
        let to = strip_crlf(&req.to);
        let mut headers: Vec<serde_json::Value> = Vec::new();
        if let Some(url) = &req.unsubscribe_url {
            headers.push(serde_json::json!({
                "Name": "List-Unsubscribe",
                "Value": format!("<{url}>"),
            }));
            headers.push(serde_json::json!({
                "Name": "List-Unsubscribe-Post",
                "Value": "List-Unsubscribe=One-Click",
            }));
        }
        let mut body_obj = serde_json::json!({
            "FromEmailAddress": from,
            "Destination": { "ToAddresses": [to] },
            "Content": {
                "Simple": {
                    "Subject": { "Data": subject },
                    "Body": {},
                    "Headers": headers,
                }
            },
        });
        let simple = body_obj
            .get_mut("Content")
            .and_then(|c| c.get_mut("Simple"))
            .and_then(|s| s.as_object_mut());
        if let Some(simple) = simple {
            let mut body = serde_json::Map::new();
            if let Some(html) = &req.html {
                body.insert("Html".into(), serde_json::json!({ "Data": html }));
            }
            if let Some(text) = &req.text {
                body.insert("Text".into(), serde_json::json!({ "Data": text }));
            }
            if body.is_empty() {
                body.insert("Text".into(), serde_json::json!({ "Data": "" }));
            }
            simple.insert("Body".into(), serde_json::Value::Object(body));
        }
        if !req.tags.is_empty() {
            let tags: Vec<serde_json::Value> = req
                .tags
                .iter()
                .map(|(n, v)| serde_json::json!({ "Name": n, "Value": v }))
                .collect();
            if let Some(obj) = body_obj.as_object_mut() {
                obj.insert("EmailTags".into(), serde_json::Value::Array(tags));
            }
        }
        let payload = serde_json::to_vec(&body_obj).map_err(|e| SesError::Permanent {
            reason: "provider_rejected".into(),
            message: e.to_string(),
        })?;
        let url = format!(
            "{}/v2/email/outbound-emails",
            self.endpoint.trim_end_matches('/')
        );
        let (auth, amz_date, content_hash) =
            sigv4_headers(&self.config, "POST", &url, &payload, now_amz());
        let response = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &content_hash)
            .header("authorization", &auth)
            .headers(req.trace_headers.clone())
            .body(payload)
            .send()
            .await;
        let response = match response {
            Ok(r) => r,
            Err(e) if e.is_connect() => {
                return Err(SesError::Retryable {
                    retry_after_secs: None,
                    message: "ses connection failed before response".into(),
                })
            }
            Err(e) if e.is_timeout() => {
                return Err(SesError::Ambiguous("ses request timed out".into()))
            }
            Err(_) => {
                return Err(SesError::Ambiguous(
                    "ses request outcome could not be confirmed".into(),
                ))
            }
        };
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after);
        let (body, _) = crate::channels::http::read_bounded_body(
            response,
            crate::channels::http::DEFAULT_MAX_RESPONSE_BYTES,
        )
        .await
        .map_err(|_| SesError::Ambiguous("ses response body could not be read".into()))?;
        let text = String::from_utf8_lossy(&body);
        let capture = crate::capture_response(status, &reqwest::header::HeaderMap::new(), "");
        match status {
            200 => {
                let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
                let id = v
                    .get("MessageId")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                if id.is_empty() {
                    // 200 without MessageId: treat as ambiguous so the
                    // reconciler (never blind-resend) owns it.
                    return Err(SesError::Ambiguous("ses 200 without MessageId".into()));
                }
                Ok(SesOutcome {
                    provider_message_id: id,
                    response: capture,
                })
            }
            429 => Err(SesError::Retryable {
                retry_after_secs: retry_after,
                message: "ses throttled (429)".into(),
            }),
            400 | 403 | 404 | 409 | 422 => Err(SesError::Permanent {
                reason: "provider_rejected".into(),
                message: format!("ses rejected the request ({status})"),
            }),
            500..=599 => Err(SesError::Retryable {
                retry_after_secs: retry_after,
                message: format!("ses provider unavailable ({status})"),
            }),
            other => Err(SesError::Permanent {
                reason: "provider_rejected".into(),
                message: format!("ses rejected the request ({other})"),
            }),
        }
    }
}

pub fn strip_crlf(s: &str) -> String {
    s.chars().filter(|c| *c != '\r' && *c != '\n').collect()
}

pub fn parse_retry_after(s: &str) -> Option<u64> {
    if let Ok(secs) = s.trim().parse::<u64>() {
        return Some(secs);
    }
    // HTTP-date form: seconds from now (chrono used so the connectors
    // crate keeps its declared chrono dependency meaningful).
    let dt = chrono::DateTime::parse_from_rfc2822(s.trim()).ok()?;
    let delta = dt.timestamp() - chrono::Utc::now().timestamp();
    if delta > 0 {
        Some(delta as u64)
    } else {
        Some(0)
    }
}

fn now_amz() -> (String, String) {
    // (amz_date YYYYMMDDTHHMMSSZ, date_stamp YYYYMMDD)
    let now = chrono::Utc::now();
    (
        now.format("%Y%m%dT%H%M%SZ").to_string(),
        now.format("%Y%m%d").to_string(),
    )
}

// ---------------------------------------------------------------------------
// AWS SigV4 (manual canonical request)
// ---------------------------------------------------------------------------

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let mut mac = match Hmac::<Sha256>::new_from_slice(key) {
        Ok(m) => m,
        Err(_) => return vec![0u8; 32],
    };
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Build the SigV4 Authorization header for a request. Returns
/// (authorization, amz_date, payload_hash).
pub fn sigv4_headers(
    config: &SesConfig,
    method: &str,
    url: &str,
    payload: &[u8],
    (amz_date, date_stamp): (String, String),
) -> (String, String, String) {
    let payload_hash = sha256_hex(payload);
    let parsed = url::Url::parse(url).ok();
    let host = parsed
        .as_ref()
        .and_then(|u| u.host_str())
        .unwrap_or("")
        .to_string();
    let canonical_uri = parsed
        .as_ref()
        .map(|u| u.path().to_string())
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| "/".into());
    let canonical_query = parsed
        .as_ref()
        .map(|u| u.query().unwrap_or("").to_string())
        .unwrap_or_default();
    let signed_headers = "content-type;host;x-amz-content-sha256;x-amz-date";
    let canonical_headers = format!(
        "content-type:application/json\nhost:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    );
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date_stamp}/{}/ses/aws4_request", config.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac_sha256(
        format!("AWS4{}", config.secret_access_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, config.region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"ses");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        config.access_key_id, scope, signed_headers, signature
    );
    (auth, amz_date, payload_hash)
}

// ---------------------------------------------------------------------------
// SNS signature verification (01 §13.1): string-to-sign + RSA PKCS#1 v1.5.
// ---------------------------------------------------------------------------

/// Build the SNS string-to-sign. `fields` are (name, value) in the exact
/// AWS order for the message type; concatenated as `Name\nValue`, joined
/// and terminated so every field except the last ends with `\n`.
pub fn sns_string_to_sign(fields: &[(String, String)]) -> String {
    let mut out = String::new();
    for (i, (name, value)) in fields.iter().enumerate() {
        out.push_str(name);
        out.push('\n');
        out.push_str(value);
        if i + 1 < fields.len() {
            out.push('\n');
        }
    }
    out
}

/// Fields for a Notification envelope (Subject skipped when absent).
pub fn sns_notification_fields(env: &serde_json::Value) -> Vec<(String, String)> {
    let get = |k: &str| {
        env.get(k)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    let mut fields = vec![("Message".into(), get("Message"))];
    fields.push(("MessageId".into(), get("MessageId")));
    if let Some(subject) = env.get("Subject").and_then(|v| v.as_str()) {
        fields.push(("Subject".into(), subject.to_string()));
    }
    fields.push(("Timestamp".into(), get("Timestamp")));
    fields.push(("TopicArn".into(), get("TopicArn")));
    fields.push(("Type".into(), get("Type")));
    fields
}

pub fn sns_subscription_fields(env: &serde_json::Value) -> Vec<(String, String)> {
    let get = |k: &str| {
        env.get(k)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    vec![
        ("Message".into(), get("Message")),
        ("MessageId".into(), get("MessageId")),
        ("SubscribeURL".into(), get("SubscribeURL")),
        ("Timestamp".into(), get("Timestamp")),
        ("Token".into(), get("Token")),
        ("TopicArn".into(), get("TopicArn")),
        ("Type".into(), get("Type")),
    ]
}

/// Validate an SNS SigningCertURL: https, host `sns.<region>.amazonaws.com`,
/// path ends `.pem` (01 §13.1 step 3).
pub fn valid_sns_cert_url(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw) else {
        return false;
    };
    if u.scheme() != "https" {
        return false;
    }
    let host = match u.host_str() {
        Some(h) => h.to_lowercase(),
        None => return false,
    };
    let Some(rest) = host.strip_prefix("sns.") else {
        return false;
    };
    let Some(region) = rest.strip_suffix(".amazonaws.com") else {
        return false;
    };
    if region.is_empty()
        || !region
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return false;
    }
    u.path().ends_with(".pem")
}

// --- Minimal DER parsing ---------------------------------------------------

struct Der<'a> {
    tag: u8,
    content: &'a [u8],
    rest: &'a [u8],
}

fn read_tlv(data: &[u8]) -> Option<Der<'_>> {
    if data.len() < 2 {
        return None;
    }
    let tag = data[0];
    let first_len = data[1];
    let (len, header_len) = if first_len & 0x80 == 0 {
        (first_len as usize, 2usize)
    } else {
        let n = (first_len & 0x7f) as usize;
        if n == 0 || n > 4 || data.len() < 2 + n {
            return None;
        }
        let mut len: usize = 0;
        for i in 0..n {
            len = (len << 8) | data[2 + i] as usize;
        }
        (len, 2 + n)
    };
    if data.len() < header_len + len {
        return None;
    }
    Some(Der {
        tag,
        content: &data[header_len..header_len + len],
        rest: &data[header_len + len..],
    })
}

fn children(content: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let mut rest = content;
    while let Some(elem) = read_tlv(rest) {
        out.push((elem.tag, elem.content.to_vec()));
        rest = elem.rest;
    }
    out
}

/// Extract (modulus, exponent) from a PEM/DER X.509 certificate.
pub fn rsa_public_key_from_cert(cert: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let der = pem_to_der(cert).unwrap_or_else(|| cert.to_vec());
    let top = read_tlv(&der)?;
    if top.tag != 0x30 {
        return None;
    }
    let cert_children = children(top.content);
    let tbs = cert_children.first()?;
    if tbs.0 != 0x30 {
        return None;
    }
    let tbs_children = children(&tbs.1);
    // version [0] EXPLICIT (optional), serial, alg, issuer, validity,
    // subject, subjectPublicKeyInfo.
    let mut idx = 0;
    if tbs_children.first().is_some_and(|(t, _)| *t == 0xa0) {
        idx = 1;
    }
    let spki = tbs_children.get(idx + 5)?;
    if spki.0 != 0x30 {
        return None;
    }
    let spki_children = children(&spki.1);
    let bit_string = spki_children.get(1)?;
    if bit_string.0 != 0x03 || bit_string.1.is_empty() {
        return None;
    }
    let rsa_der = &bit_string.1[1..]; // skip unused-bits count byte
    let rsa_top = read_tlv(rsa_der)?;
    if rsa_top.tag != 0x30 {
        return None;
    }
    let rsa_children = children(rsa_top.content);
    let modulus = rsa_children.first()?;
    let exponent = rsa_children.get(1)?;
    Some((
        strip_leading_zero(modulus.1.clone()),
        strip_leading_zero(exponent.1.clone()),
    ))
}

fn strip_leading_zero(mut v: Vec<u8>) -> Vec<u8> {
    while v.len() > 1 && v[0] == 0 {
        v.remove(0);
    }
    v
}

fn pem_to_der(pem: &[u8]) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(pem).ok()?;
    let mut b64 = String::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with("-----") {
            continue;
        }
        b64.push_str(line);
    }
    if b64.is_empty() {
        return None;
    }
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(b64).ok()
}

// --- Big-unsigned modular exponentiation (schoolbook, limb = u32) ---------

fn bytes_to_limbs_be(bytes: &[u8]) -> Vec<u32> {
    let mut limbs = vec![0u32; bytes.len().div_ceil(4).max(1)];
    for (i, &b) in bytes.iter().rev().enumerate() {
        limbs[i / 4] |= (b as u32) << ((i % 4) * 8);
    }
    while limbs.len() > 1 && *limbs.last().unwrap_or(&0) == 0 {
        limbs.pop();
    }
    limbs
}

fn limbs_to_bytes_be(limbs: &[u32], out_len: usize) -> Vec<u8> {
    let mut out = vec![0u8; out_len];
    for (idx, limb) in limbs.iter().enumerate() {
        let shift = idx * 4;
        let mut v = *limb;
        for j in 0..4 {
            if shift + j < out_len {
                out[out_len - 1 - (shift + j)] = (v & 0xff) as u8;
                v >>= 8;
            }
        }
    }
    out
}

fn cmp_limbs(a: &[u32], b: &[u32]) -> std::cmp::Ordering {
    let alen = a.len();
    let blen = b.len();
    if alen != blen {
        return alen.cmp(&blen);
    }
    for i in (0..alen).rev() {
        let av = a.get(i).copied().unwrap_or(0);
        let bv = b.get(i).copied().unwrap_or(0);
        if av != bv {
            return av.cmp(&bv);
        }
    }
    std::cmp::Ordering::Equal
}

fn sub_limbs(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut borrow: i64 = 0;
    let padded_b = b
        .iter()
        .copied()
        .chain(std::iter::repeat(0u32))
        .take(a.len());
    let mut out: Vec<u32> = Vec::with_capacity(a.len());
    for (&av32, bv32) in a.iter().zip(padded_b) {
        let av = av32 as i64;
        let bv = bv32 as i64;
        let mut d = av - bv - borrow;
        if d < 0 {
            d += 1 << 32;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out.push(d as u32);
    }
    while out.len() > 1 && *out.last().unwrap_or(&0) == 0 {
        out.pop();
    }
    out
}

fn mul_limbs(a: &[u32], b: &[u32]) -> Vec<u32> {
    if a.iter().all(|x| *x == 0) || b.iter().all(|x| *x == 0) {
        return vec![0];
    }
    let mut out = vec![0u32; a.len() + b.len() + 1];
    for (i, &av) in a.iter().enumerate() {
        let mut carry: u64 = 0;
        for (j, &bv) in b.iter().enumerate() {
            let idx = i + j;
            let cur = out[idx] as u64 + av as u64 * bv as u64 + carry;
            out[idx] = (cur & 0xffff_ffff) as u32;
            carry = cur >> 32;
        }
        let mut idx = i + b.len();
        while carry > 0 {
            let cur = out[idx] as u64 + carry;
            out[idx] = (cur & 0xffff_ffff) as u32;
            carry = cur >> 32;
            idx += 1;
        }
    }
    while out.len() > 1 && *out.last().unwrap_or(&0) == 0 {
        out.pop();
    }
    out
}

/// Remainder when dividing `a` by `m` (bitwise long division; sizes here
/// are <= 8192 bits and exponents small, so this is plenty fast).
fn rem_limbs(a: &[u32], m: &[u32]) -> Vec<u32> {
    if cmp_limbs(a, m) == std::cmp::Ordering::Less {
        return a.to_vec();
    }
    let bitlen = |x: &[u32]| -> usize {
        match x.last() {
            Some(top) if *top != 0 => (x.len() - 1) * 32 + (32 - top.leading_zeros() as usize),
            _ => 0,
        }
    };
    let total_bits = bitlen(a);
    let m_bits = bitlen(m);
    let _ = m_bits;
    let mut rem = vec![0u32];
    for i in (0..total_bits).rev() {
        // rem <<= 1; rem |= bit i of a
        let mut carry = 0u32;
        for limb in rem.iter_mut() {
            let new_carry = *limb >> 31;
            *limb = (*limb << 1) | carry;
            carry = new_carry;
        }
        if carry != 0 {
            rem.push(carry);
        }
        let limb_idx = i / 32;
        let bit_idx = i % 32;
        let bit = (a.get(limb_idx).copied().unwrap_or(0) >> bit_idx) & 1;
        if rem.is_empty() {
            rem.push(0);
        }
        rem[0] |= bit;
        while rem.len() > 1 && *rem.last().unwrap_or(&0) == 0 {
            rem.pop();
        }
        if cmp_limbs(&rem, m) != std::cmp::Ordering::Less {
            rem = sub_limbs(&rem, m);
        }
    }
    rem
}

fn modpow_limbs(base: &[u32], exp: &[u32], modulus: &[u32]) -> Vec<u32> {
    let mut result = vec![1u32];
    let mut b = rem_limbs(base, modulus);
    let total_bits: usize = match exp.last() {
        Some(top) if *top != 0 => (exp.len() - 1) * 32 + (32 - top.leading_zeros() as usize),
        _ => 0,
    };
    for i in 0..total_bits {
        let bit = (exp.get(i / 32).copied().unwrap_or(0) >> (i % 32)) & 1;
        if bit == 1 {
            result = rem_limbs(&mul_limbs(&result, &b), modulus);
        }
        if i + 1 < total_bits {
            b = rem_limbs(&mul_limbs(&b, &b), modulus);
        }
    }
    result
}

const SHA256_DIGESTINFO_PREFIX: [u8; 19] = [
    0x30, 0x31, 0x30, 0x0d, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x02, 0x01, 0x05,
    0x00, 0x04, 0x20,
];
const SHA1_DIGESTINFO_PREFIX: [u8; 15] = [
    0x30, 0x21, 0x30, 0x09, 0x06, 0x05, 0x2b, 0x0e, 0x03, 0x02, 0x1a, 0x05, 0x00, 0x04, 0x14,
];

/// Verify an RSA PKCS#1 v1.5 signature (SHA256 for version "2", SHA1 for "1").
pub fn rsa_verify(
    cert: &[u8],
    signature_version: &str,
    string_to_sign: &str,
    signature_b64: &str,
) -> bool {
    let Some((modulus, exponent)) = rsa_public_key_from_cert(cert) else {
        return false;
    };
    use base64::Engine;
    let Ok(sig) = base64::engine::general_purpose::STANDARD.decode(signature_b64) else {
        return false;
    };
    if sig.len() != modulus.len() {
        return false;
    }
    let (digest, prefix): (Vec<u8>, &[u8]) = match signature_version {
        "2" => (
            Sha256::digest(string_to_sign.as_bytes()).to_vec(),
            &SHA256_DIGESTINFO_PREFIX,
        ),
        "1" => (
            sha1(string_to_sign.as_bytes()).to_vec(),
            &SHA1_DIGESTINFO_PREFIX,
        ),
        _ => return false,
    };
    let mut expected_tail = prefix.to_vec();
    expected_tail.extend_from_slice(&digest);
    let k = modulus.len();
    if expected_tail.len() + 11 > k {
        return false;
    }
    let mut expected = vec![0u8, 1u8]; // 0x00 0x01
    expected.extend(std::iter::repeat_n(0xffu8, k - expected_tail.len() - 3));
    expected.push(0);
    expected.extend_from_slice(&expected_tail);

    let m = bytes_to_limbs_be(&modulus);
    let e = bytes_to_limbs_be(&exponent);
    let s = bytes_to_limbs_be(&sig);
    let decrypted = modpow_limbs(&s, &e, &m);
    let plain = limbs_to_bytes_be(&decrypted, k);
    constant_time_eq_pub(&plain, &expected)
}

type CertCache = std::collections::HashMap<String, (std::time::Instant, Vec<u8>)>;

/// Fetch (and 24h-cache) an SNS signing certificate: 5 s timeout, 64 KiB
/// cap (01 §13.1 step 3). Errors are strings; callers map infra failures
/// to 503 and validation failures to 401.
pub async fn fetch_sns_certificate(url: &str) -> std::result::Result<Vec<u8>, String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())?;
    fetch_sns_certificate_with_client(&client, url).await
}

/// Fetch/cache an SNS signing certificate using a caller-provided client
/// (shared channel adapter client; redirects are disabled by that client).
pub async fn fetch_sns_certificate_with_client(
    client: &reqwest::Client,
    url: &str,
) -> std::result::Result<Vec<u8>, String> {
    use std::sync::{Mutex, OnceLock};
    use std::time::Instant;
    static CACHE: OnceLock<Mutex<CertCache>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(std::collections::HashMap::new()));
    if let Ok(guard) = cache.lock() {
        if let Some((at, cert)) = guard.get(url) {
            if at.elapsed() < std::time::Duration::from_secs(24 * 3600) {
                return Ok(cert.clone());
            }
        }
    }
    let mut resp = client.get(url).send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("cert fetch status {}", resp.status()));
    }
    let mut body: Vec<u8> = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                body.extend_from_slice(&chunk);
                if body.len() > 65536 {
                    return Err("certificate too large".into());
                }
            }
            Ok(None) => break,
            Err(e) => return Err(e.to_string()),
        }
    }
    if let Ok(mut guard) = cache.lock() {
        guard.insert(url.to_string(), (Instant::now(), body.clone()));
    }
    Ok(body)
}

/// Verify an SNS envelope against a fetched certificate (01 §13.1 steps
/// 4-5). TopicArn matching is the caller's job.
pub fn verify_sns_envelope(cert: &[u8], env: &serde_json::Value) -> bool {
    let typ = env.get("Type").and_then(|v| v.as_str()).unwrap_or("");
    let fields = if typ == "Notification" {
        sns_notification_fields(env)
    } else {
        sns_subscription_fields(env)
    };
    let version = env
        .get("SignatureVersion")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let signature = env.get("Signature").and_then(|v| v.as_str()).unwrap_or("");
    if signature.is_empty() {
        return false;
    }
    rsa_verify(cert, version, &sns_string_to_sign(&fields), signature)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn sigv4_shape_and_determinism() {
        let cfg = SesConfig {
            access_key_id: "AKIAEXAMPLE".into(),
            secret_access_key: "secretsecret".into(),
            region: "us-east-1".into(),
            from_email: None,
        };
        let payload = br#"{"x":1}"#;
        let (auth, date, hash) = sigv4_headers(
            &cfg,
            "POST",
            "https://email.us-east-1.amazonaws.com/v2/email/outbound-emails",
            payload,
            ("20261228T100000Z".into(), "20261228".into()),
        );
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261228/us-east-1/ses/aws4_request"
        ));
        assert!(auth.contains("SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date"));
        assert_eq!(date, "20261228T100000Z");
        assert_eq!(hash.len(), 64);
        let (auth2, _, _) = sigv4_headers(
            &cfg,
            "POST",
            "https://email.us-east-1.amazonaws.com/v2/email/outbound-emails",
            payload,
            ("20261228T100000Z".into(), "20261228".into()),
        );
        assert_eq!(auth, auth2);
    }

    #[test]
    fn ses_config_missing_is_typed_error() {
        // Env vars are read at call time; in the test env they are unset in
        // a clean environment. If the developer shell exported them, this
        // test would need the vars cleared — accept either typed outcome
        // but never a panic.
        match SesAdapter::from_env() {
            Ok(adapter) => assert!(!adapter.endpoint().is_empty()),
            Err(SesError::Config(msg)) => assert!(msg.contains("SES") || msg.contains("AWS")),
            Err(other) => panic!("unexpected error kind: {other:?}"),
        }
    }

    const CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIICxjCCAa6gAwIBAgICMDkwDQYJKoZIhvcNAQELBQAwJjEkMCIGA1UEAwwbc25z\nLnVzLWVhc3QtMS5hbWF6b25hd3MuY29tMB4XDTI2MDEwMTAwMDAwMFoXDTI3MDEw\nMTAwMDAwMFowJjEkMCIGA1UEAwwbc25zLnVzLWVhc3QtMS5hbWF6b25hd3MuY29t\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAzmDe7XQzVC2TLNDn0HFq\nykglQ3Q//g8qDcUPZPqrGeRvNElao5WV9cYZsDEDkqcoXCarej48J9bceZC+S2BT\nvipuw42VZZOCI5sA3pzRvEauO+LwjOzRYCYMNabo89ebFlNm/4KM9VDu9tlJ5+Eg\ndro3Bakr24qKHNcOevNqbFKhO8915mVE9Wig89McLMhegAbaVwgjKI/Ic3JuzZxh\nmNKkxPgwcBDD9w97KUvkOU6pf5TE6yI+N9+M1Rdd64LwFpJ79AdEoXArQk7m9GMp\nMEFYFInVUoi+v2MIYcGQpmWXnXqUlakDNQlzootYQAQWb2FK5S1qI7GdT/6Qk6UT\nSQIDAQABMA0GCSqGSIb3DQEBCwUAA4IBAQBpI+sqDWYd3nKwwnI+Nt70PPNGhu1r\npLyLMrlvPwZciXWVZPKL43DnhhsjRMI1hMiPYw/briALbhJ9Wxr8C4qsVUdGQePe\nW8Bg/ih9JLjTXuiHi9DoDBePFEoXCvmYQE9kNAWKJtWHPURLPlx81sjqLVUWmjb+\nCRuanlGM9hM4L0uK3p/uEkh43c4bBdfCb/mSPvyF9HnFLGou14+Q2ydXPd/1mjHJ\ne/+F7VwM5OblZWFmDazxBqiLIsNSY+IAQ5q6zabC88+MlSzxZAUDlDhlmN9zP7ju\n2sGSRturG4+SdR/E1gv9vlqic2kPgI5tYKyUh7J5lRGoIxUbCv5R+k1b\n-----END CERTIFICATE-----\n";
    const STS: &str = "Message\n{\"eventType\":\"Delivery\"}\nMessageId\ntest-msg-1\nTimestamp\n2026-12-28T10:00:03.000Z\nTopicArn\narn:aws:sns:us-east-1:123456789012:openengage-ses-events\nType\nNotification";
    const SIG256: &str = "FatDPEFoXJu+HWaNprpvIetYW1sbXkReRuYcELwoXe0P1arXVu9ffQLqkbtRZ2sGKQiZJT/Xp6SENw+E70OcHiv54kWxEuFgwAGwaUYbd0UaFCOQodXNRneQmnj+UgyuORarvWcsKfWXwLOYr11MxOegeOjBa7v/bj3NkQkH4Cjsxrrb8ts1aa73jwHpoWi0+DATDNDe1wG52nOo5bLfl4YYkgZMyiXJi4FBUs1vk1YgE/BnEnPVDNjAagt4WjIefg302pznbd9VX4TFNbPfJ40yIgzyfwYl3SUBbwqF49Pybtdn4Snk43b41/peHmV7/diGREkpHShWf99AVBUtrg==";
    const SIG1: &str = "JLpWKGMJVveZIUs1OoB+NGqc+fSxv0U4Rln8iMKlR6KITPQ1+/539yQ/C7yucm+Lj3feJxVEfZLr4k1hbUbwrFXe3rQfX8wCFF9wkXvoBlijc0r9TlBeMd0Qy1rsQ5WjZxBnxSh6dd3f/jdkH/Mk5Xl/JT3K6Gs1v1KA8Ui1ZQULXS5i+0Tj3HW8SfNVyRVJQwSwN0uOVdacQsogZAdiV32dxeViKMmZWDM+iTjFxbra4AugNLadnIO6sWMmRDckeSrKkkHcQMDd64sRx1exJEubl76WQncW+wuYmNkjQ0Dn+ibH5MBZsWUuLsUciZo7Gg2QprmFyW1iDZEVCKKjoQ==";

    #[test]
    fn sns_string_to_sign_order() {
        let env = serde_json::json!({
            "Message": "{\"eventType\":\"Delivery\"}",
            "MessageId": "test-msg-1",
            "Timestamp": "2026-12-28T10:00:03.000Z",
            "TopicArn": "arn:aws:sns:us-east-1:123456789012:openengage-ses-events",
            "Type": "Notification"
        });
        assert_eq!(sns_string_to_sign(&sns_notification_fields(&env)), STS);
    }

    #[test]
    fn sns_rsa_verify_sha256_and_sha1_vectors() {
        assert!(rsa_verify(CERT_PEM.as_bytes(), "2", STS, SIG256));
        assert!(rsa_verify(CERT_PEM.as_bytes(), "1", STS, SIG1));
        assert!(!rsa_verify(CERT_PEM.as_bytes(), "2", STS, SIG1));
        assert!(!rsa_verify(CERT_PEM.as_bytes(), "2", "tampered", SIG256));
        assert!(!rsa_verify(b"not a cert", "2", STS, SIG256));
    }

    #[test]
    fn sns_cert_url_validation() {
        assert!(valid_sns_cert_url(
            "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-abc.pem"
        ));
        assert!(!valid_sns_cert_url(
            "https://sns.us-east-1.amazonaws.com.evil.com/x.pem"
        ));
        assert!(!valid_sns_cert_url(
            "http://sns.us-east-1.amazonaws.com/x.pem"
        ));
        assert!(!valid_sns_cert_url(
            "https://sns.us-east-1.amazonaws.com/x.crt"
        ));
        assert!(!valid_sns_cert_url("https://example.com/x.pem"));
        assert!(!valid_sns_cert_url("https://169.254.169.254/x.pem"));
    }

    #[test]
    fn limbs_roundtrip_and_modpow_small() {
        // 5^3 mod 13 = 8 (125 = 9*13+8)
        assert_eq!(modpow_limbs(&[5], &[3], &[13]), vec![8]);
        // 2^10 mod 1000 = 24
        assert_eq!(modpow_limbs(&[2], &[10], &[1000]), vec![24]);
        let bytes = [0x01u8, 0x02, 0x03, 0x04, 0x05];
        assert_eq!(limbs_to_bytes_be(&bytes_to_limbs_be(&bytes), 5), bytes);
    }

    #[test]
    fn retry_after_parsing() {
        assert_eq!(parse_retry_after("120"), Some(120));
        assert_eq!(parse_retry_after("garbage"), None);
    }

    #[test]
    fn crlf_stripped_from_subject() {
        assert_eq!(strip_crlf("Hi\r\nBcc: x@y.z"), "HiBcc: x@y.z");
    }
}
