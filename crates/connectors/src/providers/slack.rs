//! Slack Web API adapter (`chat.postMessage` + `auth.test`).
//!
//! Slack returns HTTP 200 with `{"ok": false, "error": "..."}` for
//! application errors, so success requires both a 2xx status and
//! `ok == true`. Tests use `auth.test` and never post a message.

use std::time::Instant;

use serde_json::{json, Value};

use super::common as pcommon;
use super::common::{
    AudienceBatch, BatchOutcome, EventBatch, NotificationBatch, ProviderError, RecordBatch,
    TestOutcome,
};

fn non_empty_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn access_token(credentials: &Value) -> Result<String, ProviderError> {
    non_empty_str(credentials, "access_token")
        .or_else(|| non_empty_str(credentials, "token"))
        .or_else(|| non_empty_str(credentials, "api_key"))
        .ok_or_else(|| {
            ProviderError::Config("slack bot token (access_token) is required".to_string())
        })
}

fn slack_base() -> String {
    pcommon::env_base_url("OPENENGAGE_SLACK_BASE_URL", "https://slack.com/api")
}

fn parse_retry_after(reply: &pcommon::HttpReply) -> Option<u64> {
    reply
        .retry_after
        .as_deref()
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn slack_error(reply: &pcommon::HttpReply, secrets: &[&str]) -> ProviderError {
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let err = parsed
        .as_ref()
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let status = Some(reply.status);
    let redacted = |msg: String| pcommon::redact_secrets(&msg, secrets);

    match err {
        "invalid_auth" | "token_revoked" | "token_expired" | "account_inactive" | "not_authed" => {
            ProviderError::Permanent {
                status,
                reason: "auth_invalid".to_string(),
                message: redacted(format!("Slack {err}")),
                auth_invalid: true,
            }
        }
        "missing_scope" => ProviderError::Permanent {
            status,
            reason: "missing_scope".to_string(),
            message: redacted(
                "Slack missing_scope: bot may need additional scopes or re-authorization"
                    .to_string(),
            ),
            auth_invalid: false,
        },
        "channel_not_found" => ProviderError::Permanent {
            status,
            reason: "channel_not_found".to_string(),
            message: "Slack channel not found or bot not invited to channel".to_string(),
            auth_invalid: false,
        },
        "not_in_channel" => ProviderError::Permanent {
            status,
            reason: "not_in_channel".to_string(),
            message: "Bot is not in the Slack channel — invite the bot to the channel first"
                .to_string(),
            auth_invalid: false,
        },
        "ratelimited" => ProviderError::Retryable {
            status,
            message: "Slack rate limited".to_string(),
            retry_after_secs: parse_retry_after(reply),
        },
        _ if reply.status == 401 => ProviderError::Permanent {
            status,
            reason: "auth_invalid".to_string(),
            message: redacted(if err.is_empty() {
                "Slack authentication failed".to_string()
            } else {
                format!("Slack {err}")
            }),
            auth_invalid: true,
        },
        _ if reply.status == 403 => ProviderError::Permanent {
            status,
            reason: "forbidden".to_string(),
            message: redacted(if err.is_empty() {
                "Slack forbidden".to_string()
            } else {
                format!("Slack {err}")
            }),
            auth_invalid: false,
        },
        _ if reply.status == 429 => ProviderError::Retryable {
            status,
            message: "Slack rate limited".to_string(),
            retry_after_secs: parse_retry_after(reply),
        },
        _ if reply.status >= 500 => pcommon::classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            secrets,
        ),
        _ if !err.is_empty() => ProviderError::Permanent {
            status,
            reason: "slack_error".to_string(),
            message: redacted(format!("Slack error: {err}")),
            auth_invalid: false,
        },
        _ => pcommon::classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            secrets,
        ),
    }
}

fn slack_ok_body(reply: &pcommon::HttpReply) -> Option<Value> {
    if !reply.ok {
        return None;
    }
    let parsed: Value = serde_json::from_str(&reply.body).ok()?;
    if parsed.get("ok").and_then(Value::as_bool) == Some(true) {
        Some(parsed)
    } else {
        None
    }
}

async fn auth_test(
    client: &reqwest::Client,
    token: &str,
) -> Result<(pcommon::HttpReply, Value), ProviderError> {
    let url = format!("{}/auth.test", slack_base());
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::POST,
            url,
            headers: vec![("Authorization".to_string(), format!("Bearer {token}"))],
            body: Some(b"{}".to_vec()),
            content_type: Some("application/json".to_string()),
        },
        &[token],
    )
    .await?;
    match slack_ok_body(&reply) {
        Some(body) => Ok((reply, body)),
        None => Err(slack_error(&reply, &[token])),
    }
}

fn elapsed_ms(started: Instant) -> i64 {
    i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX)
}

pub async fn test_connection(
    client: &reqwest::Client,
    _conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let token = access_token(credentials)?;
    let started = Instant::now();
    let (_reply, body) = auth_test(client, &token).await?;
    let team = non_empty_str(&body, "team").unwrap_or_default();
    let user = non_empty_str(&body, "user").unwrap_or_default();
    let team_id = non_empty_str(&body, "team_id");
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail: format!("Connected to Slack workspace {team} (bot {user})"),
        provider_ref: team_id,
        new_credentials: None,
    })
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    _conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let Some(channel) = non_empty_str(target, "channel") else {
        return Err(ProviderError::Config(
            "slack channel is required in flow target".to_string(),
        ));
    };
    let token = access_token(credentials)?;
    let started = Instant::now();
    let (_reply, body) = auth_test(client, &token).await?;
    let team = non_empty_str(&body, "team").unwrap_or_default();
    let team_id = non_empty_str(&body, "team_id");

    let raw_url = format!("{}/conversations.info", slack_base());
    let mut url = reqwest::Url::parse(&raw_url)
        .map_err(|_| ProviderError::Config("invalid Slack API base URL".to_string()))?;
    url.query_pairs_mut().append_pair("channel", &channel);
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::GET,
            url: url.to_string(),
            headers: vec![("Authorization".to_string(), format!("Bearer {token}"))],
            body: None,
            content_type: None,
        },
        &[&token],
    )
    .await?;

    if let Some(info) = slack_ok_body(&reply) {
        let name = info
            .get("channel")
            .and_then(|c| c.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let detail = if name.is_empty() {
            format!("Slack token valid (workspace {team}); channel {channel} verified")
        } else {
            format!("Slack token valid (workspace {team}); channel {channel} verified ({name})")
        };
        return Ok(TestOutcome {
            ok: true,
            latency_ms: elapsed_ms(started),
            detail,
            provider_ref: team_id,
            new_credentials: None,
        });
    }

    let err_text = serde_json::from_str::<Value>(&reply.body)
        .ok()
        .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_default();
    if err_text == "channel_not_found" {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "channel_not_found".to_string(),
            message: format!(
                "Slack channel {channel} not found — check channel ID and invite the bot"
            ),
            auth_invalid: false,
        });
    }
    if matches!(
        err_text.as_str(),
        "invalid_auth" | "token_revoked" | "token_expired" | "account_inactive" | "not_authed"
    ) || reply.status == 401
    {
        return Err(slack_error(&reply, &[&token]));
    }
    Err(ProviderError::Permanent {
        status: Some(reply.status),
        reason: if err_text.is_empty() {
            "channel_verification_failed".to_string()
        } else {
            err_text.clone()
        },
        message: format!(
            "Slack channel {channel} could not be verified ({}); check the channel ID and bot membership",
            if err_text.is_empty() {
                "provider rejected conversations.info".to_string()
            } else {
                err_text
            }
        ),
        auth_invalid: false,
    })
}

pub async fn send_audience(
    _client: &reqwest::Client,
    _batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:audience".to_string(),
    ))
}

pub async fn send_events(
    _client: &reqwest::Client,
    _batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:event".to_string(),
    ))
}

pub async fn send_records(
    _client: &reqwest::Client,
    _batch: &RecordBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:record".to_string(),
    ))
}

pub async fn send_notification(
    client: &reqwest::Client,
    batch: &NotificationBatch,
) -> Result<BatchOutcome, ProviderError> {
    let Some(channel) = non_empty_str(&batch.target, "channel") else {
        return Err(ProviderError::Config(
            "slack channel is required".to_string(),
        ));
    };
    let token = access_token(&batch.credentials)?;
    let trimmed = batch.text.trim();
    let text_owned: String = if trimmed.is_empty() {
        "Open-Engage notification".to_string()
    } else {
        trimmed.to_string()
    };
    let text: String = text_owned.chars().take(3900).collect();

    let url = format!("{}/chat.postMessage", slack_base());
    let body = serde_json::to_vec(&json!({"channel": channel, "text": text}))
        .unwrap_or_else(|_| b"{}".to_vec());
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::POST,
            url: url.clone(),
            headers: vec![("Authorization".to_string(), format!("Bearer {token}"))],
            body: Some(body),
            content_type: Some("application/json".to_string()),
        },
        &[&token],
    )
    .await?;

    let Some(parsed) = slack_ok_body(&reply) else {
        return Err(slack_error(&reply, &[&token]));
    };
    let ts = non_empty_str(&parsed, "ts");
    let preview_text: String = text.chars().take(200).collect();
    Ok(BatchOutcome {
        status_code: reply.status,
        provider_ref: ts,
        item_count: 1,
        success_count: 1,
        failed_count: 0,
        failure_summary: json!([]),
        request_preview: json!({
            "method": "POST",
            "endpoint": pcommon::safe_url_no_query(&url),
            "channel": channel,
            "text_preview": preview_text,
            "text_truncated": text.chars().count() > 200,
        }),
        response_preview: pcommon::capture_json(&reply.capture),
        target_updates: json!({}),
        new_credentials: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProviderResponseCapture;

    fn reply(status: u16, body: &str) -> pcommon::HttpReply {
        pcommon::HttpReply {
            status,
            ok: (200..=299).contains(&status),
            body: body.to_string(),
            capture: ProviderResponseCapture {
                status_code: status,
                ..Default::default()
            },
            retry_after: None,
        }
    }

    #[test]
    fn slack_error_maps_auth_invalid() {
        let e = slack_error(
            &reply(200, "{\"ok\":false,\"error\":\"invalid_auth\"}"),
            &["xoxb-secret"],
        );
        assert!(e.is_auth_invalid());
        assert_eq!(e.status_code(), Some(200));
    }

    #[test]
    fn slack_error_maps_ratelimited_and_429() {
        let e = slack_error(&reply(200, "{\"ok\":false,\"error\":\"ratelimited\"}"), &[]);
        assert!(matches!(e, ProviderError::Retryable { .. }));
        let mut r429 = reply(429, "{\"ok\":false,\"error\":\"ratelimited\"}");
        r429.retry_after = Some("17".to_string());
        let e2 = slack_error(&r429, &[]);
        assert!(matches!(e2, ProviderError::Retryable { .. }));
        assert_eq!(e2.retry_after_secs(), Some(17));
    }

    #[test]
    fn slack_error_maps_channel_not_found() {
        let e = slack_error(
            &reply(200, "{\"ok\":false,\"error\":\"channel_not_found\"}"),
            &[],
        );
        assert!(
            matches!(&e, ProviderError::Permanent { reason, auth_invalid: false, .. } if reason == "channel_not_found")
        );
    }
}
