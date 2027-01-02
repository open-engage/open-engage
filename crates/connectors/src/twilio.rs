//! Twilio SMS adapter (01 §13.4): `POST /2010-04-01/Accounts/{sid}/Messages.json`
//! with Basic auth and a status callback; plus the inbound
//! `X-Twilio-Signature` verification helpers (01 §13.2). Error-code
//! mapping: 20429/429 retry, 30001 retry, 21610 opt-out suppression,
//! 21211/30007 permanent. Opt-out keyword note: inbound STOP/START are
//! handled by the provider-webhook route, which upserts/removes the
//! `sms/twilio_opt_out` suppression; outbound sends never use keywords.

use base64::Engine;

use crate::webhooks::{constant_time_eq_pub, hmac_sha1};

#[derive(Debug, Clone)]
pub struct TwilioConfig {
    pub account_sid: String,
    pub auth_token: String,
    pub from_number: String,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum TwilioError {
    #[error("twilio config: {0}")]
    Config(String),
    #[error("twilio retryable: {message}")]
    Retryable {
        retry_after_secs: Option<u64>,
        message: String,
        code: Option<i64>,
    },
    #[error("twilio permanent: {message}")]
    Permanent {
        reason: String,
        message: String,
        code: Option<i64>,
        /// 21610: recipient opted out -> suppression.
        opt_out: bool,
    },
    #[error("twilio ambiguous timeout: {0}")]
    Ambiguous(String),
}

#[derive(Debug, Clone)]
pub struct TwilioSendRequest {
    pub to: String,
    pub body: String,
    pub status_callback: Option<String>,
    pub trace_headers: reqwest::header::HeaderMap,
}

#[derive(Debug, Clone)]
pub struct TwilioOutcome {
    pub provider_message_id: String,
    pub response: crate::ProviderResponseCapture,
}

#[derive(Debug, Clone)]
pub struct TwilioAdapter {
    config: TwilioConfig,
    endpoint: String,
    client: reqwest::Client,
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

impl TwilioAdapter {
    pub fn new(config: TwilioConfig, endpoint_template: String) -> Result<Self, TwilioError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| TwilioError::Config(e.to_string()))?;
        Ok(Self::with_client(config, endpoint_template, client))
    }

    /// Construct with a shared provider HTTP client.
    pub fn with_client(
        config: TwilioConfig,
        endpoint_template: String,
        client: reqwest::Client,
    ) -> Self {
        TwilioAdapter {
            config,
            endpoint: endpoint_template,
            client,
        }
    }

    pub fn from_env() -> Result<Self, TwilioError> {
        let account_sid = env_nonempty("TWILIO_ACCOUNT_SID")
            .ok_or_else(|| TwilioError::Config("TWILIO_ACCOUNT_SID is not set".into()))?;
        let auth_token = env_nonempty("TWILIO_AUTH_TOKEN")
            .ok_or_else(|| TwilioError::Config("TWILIO_AUTH_TOKEN is not set".into()))?;
        let from_number = env_nonempty("TWILIO_FROM_NUMBER")
            .ok_or_else(|| TwilioError::Config("TWILIO_FROM_NUMBER is not set".into()))?;
        let endpoint = env_nonempty("OPENENGAGE_TWILIO_ENDPOINT_URL").unwrap_or_else(|| {
            format!("https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Messages.json")
        });
        TwilioAdapter::new(
            TwilioConfig {
                account_sid,
                auth_token,
                from_number,
            },
            endpoint,
        )
    }

    pub fn endpoint(&self, account_sid: &str) -> String {
        self.endpoint.replace("{sid}", account_sid)
    }

    /// Send one SMS.
    pub async fn send_sms(&self, req: &TwilioSendRequest) -> Result<TwilioOutcome, TwilioError> {
        let url = self.endpoint(&self.config.account_sid);
        let mut form: Vec<(String, String)> = vec![
            ("From".into(), self.config.from_number.clone()),
            ("To".into(), req.to.clone()),
            ("Body".into(), req.body.clone()),
        ];
        if let Some(cb) = &req.status_callback {
            form.push(("StatusCallback".into(), cb.clone()));
        }
        let encoded = form_urlencode(&form);
        let basic = base64::engine::general_purpose::STANDARD.encode(format!(
            "{}:{}",
            self.config.account_sid, self.config.auth_token
        ));
        let response = self
            .client
            .post(&url)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .header(reqwest::header::AUTHORIZATION, format!("Basic {basic}"))
            .headers(req.trace_headers.clone())
            .body(encoded)
            .send()
            .await;
        let response = match response {
            Ok(r) => r,
            Err(e) if e.is_connect() => {
                return Err(TwilioError::Retryable {
                    retry_after_secs: None,
                    message: "twilio connection failed before response".into(),
                    code: None,
                })
            }
            Err(e) if e.is_timeout() => {
                return Err(TwilioError::Ambiguous("twilio request timed out".into()))
            }
            Err(_) => {
                return Err(TwilioError::Ambiguous(
                    "twilio request outcome could not be confirmed".into(),
                ))
            }
        };
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let (body, _) = crate::channels::http::read_bounded_body(
            response,
            crate::channels::http::DEFAULT_MAX_RESPONSE_BYTES,
        )
        .await
        .map_err(|_| TwilioError::Ambiguous("twilio response body could not be read".into()))?;
        let text = String::from_utf8_lossy(&body);
        let capture = crate::capture_response(status, &reqwest::header::HeaderMap::new(), "");
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
        let code = parsed.get("code").and_then(|c| c.as_i64());
        match status {
            200 | 201 => {
                let sid = parsed
                    .get("sid")
                    .and_then(|s| s.as_str())
                    .unwrap_or("")
                    .to_string();
                if sid.is_empty() {
                    return Err(TwilioError::Ambiguous("twilio 2xx without sid".into()));
                }
                Ok(TwilioOutcome {
                    provider_message_id: sid,
                    response: capture,
                })
            }
            429 => Err(TwilioError::Retryable {
                retry_after_secs: retry_after,
                message: "twilio throttled (429)".into(),
                code: code.or(Some(20429)),
            }),
            500..=599 => Err(TwilioError::Retryable {
                retry_after_secs: retry_after,
                message: format!("twilio provider unavailable ({status})"),
                code,
            }),
            _ => match code {
                Some(20429) | Some(30001) => Err(TwilioError::Retryable {
                    retry_after_secs: retry_after,
                    message: format!(
                        "twilio transient provider error ({})",
                        code.unwrap_or_default()
                    ),
                    code,
                }),
                Some(21610) => Err(TwilioError::Permanent {
                    reason: "recipient_suppressed".into(),
                    message: "recipient opted out of messaging".into(),
                    code,
                    opt_out: true,
                }),
                Some(21211) => Err(TwilioError::Permanent {
                    reason: "provider_rejected".into(),
                    message: "twilio rejected the destination".into(),
                    code,
                    opt_out: false,
                }),
                Some(30007) => Err(TwilioError::Permanent {
                    reason: "provider_failed".into(),
                    message: "twilio filtered the message".into(),
                    code,
                    opt_out: false,
                }),
                _ => Err(TwilioError::Permanent {
                    reason: "provider_rejected".into(),
                    message: format!("twilio rejected the request ({status})"),
                    code,
                    opt_out: false,
                }),
            },
        }
    }
}

/// application/x-www-form-urlencoded encoding (percent-encode, space = %20
/// is acceptable to Twilio; use `+` per form convention).
pub fn form_urlencode(pairs: &[(String, String)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", percent_encode(k), percent_encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

pub fn percent_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

pub fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(v) => {
                        out.push(v);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

/// Parse an application/x-www-form-urlencoded body (all params preserved;
/// verification must include every received parameter).
pub fn parse_form(body: &str) -> Vec<(String, String)> {
    if body.is_empty() {
        return Vec::new();
    }
    body.split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((k, v)) => (percent_decode(k), percent_decode(v)),
            None => (percent_decode(pair), String::new()),
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Inbound signature (01 §13.2): base64(HMAC-SHA1(token, url + sorted k+v))
// ---------------------------------------------------------------------------

pub fn twilio_string_to_sign(url: &str, params: &[(String, String)]) -> String {
    let mut sorted: Vec<(String, String)> = params.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = url.to_string();
    for (k, v) in &sorted {
        out.push_str(k);
        out.push_str(v);
    }
    out
}

pub fn twilio_expected_signature(
    auth_token: &str,
    url: &str,
    params: &[(String, String)],
) -> String {
    let sts = twilio_string_to_sign(url, params);
    let mac = hmac_sha1(auth_token.as_bytes(), sts.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(mac)
}

pub fn verify_twilio_signature(
    auth_token: &str,
    url: &str,
    params: &[(String, String)],
    header: &str,
) -> bool {
    let expected = twilio_expected_signature(auth_token, url, params);
    constant_time_eq_pub(expected.as_bytes(), header.as_bytes())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn twilio_01_worked_signature_vector() {
        // 01 §13.2 curl example: token 12345, URL below, signature exact.
        let params = vec![
            (
                "AccountSid".into(),
                "ACaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            ),
            ("ApiVersion".into(), "2010-04-01".into()),
            ("From".into(), "+15558675310".into()),
            (
                "MessageSid".into(),
                "SMaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            ),
            ("MessageStatus".into(), "delivered".into()),
            ("SmsSid".into(), "SMaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
            ("SmsStatus".into(), "delivered".into()),
            ("To".into(), "+14017122661".into()),
        ];
        let url = "https://engage.example.com/webhooks/providers/twilio";
        assert_eq!(
            twilio_expected_signature("12345", url, &params),
            "ixTHpbxREJ3bEFZvoti4UBuQN1A="
        );
        assert!(verify_twilio_signature(
            "12345",
            url,
            &params,
            "ixTHpbxREJ3bEFZvoti4UBuQN1A="
        ));
        assert!(!verify_twilio_signature(
            "12345",
            url,
            &params,
            "ixTHpbxREJ3bEFZvoti4UBuQN1B="
        ));
    }

    #[test]
    fn form_roundtrip() {
        let pairs = vec![
            ("From".into(), "+1 555".into()),
            ("Body".into(), "a&b=c".into()),
        ];
        let encoded = form_urlencode(&pairs);
        assert_eq!(
            parse_form(&encoded),
            vec![
                ("From".to_string(), "+1 555".to_string()),
                ("Body".to_string(), "a&b=c".to_string())
            ]
        );
        assert_eq!(percent_decode("%2B1555+%20x"), "+1555  x");
    }

    #[test]
    fn twilio_config_missing_is_typed_error() {
        // Never panic; may be Ok if the shell exported the vars.
        match TwilioAdapter::from_env() {
            Ok(_) => {}
            Err(TwilioError::Config(msg)) => assert!(msg.contains("TWILIO")),
            Err(other) => panic!("unexpected: {other:?}"),
        }
    }
}
