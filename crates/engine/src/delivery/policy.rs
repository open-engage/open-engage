use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use serde_json::Value;
use uuid::Uuid;

use open_engage_storage::delivery as store;

use crate::Result;

use super::*;

struct Caps {
    global_max: i64,
    global_hours: i64,
}

pub(super) fn window_hours(v: &Value) -> i64 {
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

async fn load_quiet(conn: &mut sqlx::PgConnection, metadata: &Value, user_id: &str) -> QuietHours {
    let global = store::get_setting(&mut *conn, "delivery.quiet_hours")
        .await
        .ok()
        .flatten();
    let local = metadata.get("quiet_hours").filter(|v| {
        v.get("start")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
            && v.get("end")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
    });
    let source = local.or(global.as_ref());
    let get = |k: &str, d: &str| -> String {
        source
            .and_then(|x| x.get(k))
            .and_then(|x| x.as_str())
            .unwrap_or(d)
            .to_string()
    };
    let mut tz = get("timezone", "UTC");
    if tz.is_empty() || tz == "profile" {
        let profile_tz: Option<(String,)> = sqlx::query_as(
            "SELECT attributes->>'timezone' FROM identity.profiles WHERE user_id = $1",
        )
        .bind(user_id)
        .fetch_optional(&mut *conn)
        .await
        .ok()
        .flatten()
        .filter(|(value,): &(String,)| !value.trim().is_empty());
        tz = profile_tz.map(|r| r.0).unwrap_or_else(|| "UTC".to_string());
    }
    if tz == "profile" || tz.trim().is_empty() {
        tz = "UTC".to_string();
    }
    QuietHours {
        tz,
        start: get("start", "22:00"),
        end: get("end", "08:00"),
        jitter_seconds: source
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

pub(super) fn jitter_frac(range: f64) -> f64 {
    // Uniform in [-range, range].
    let span = range * 2.0;
    let r: f64 = rand::Rng::gen(&mut rand::thread_rng());
    -range + r * span
}

// ---------------------------------------------------------------------------
// SendPolicyGate (01 §9.4) — runs inside the claim transaction.
// ---------------------------------------------------------------------------

pub(super) enum GateOutcome {
    Claimed {
        retry_refence: bool,
    },
    Suppressed,
    Hold {
        when: DateTime<Utc>,
        reason: &'static str,
    },
    Terminal,
    AlreadySending,
    NotFound,
}

pub(super) async fn gate_and_claim(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    message_id: &str,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<GateOutcome> {
    let locked = store::lock_ledger(&mut *conn, message_id).await?;
    let Some(locked) = locked else {
        return Ok(GateOutcome::NotFound);
    };
    let ledger = locked.ledger;
    match ledger.status.as_str() {
        "accepted" | "delivered" | "opened" | "clicked" | "bounced" | "failed" | "suppressed"
        | "reconciled" => return Ok(GateOutcome::Terminal),
        "sending" => {
            if locked.lease_expired
                && ledger.status_reason.as_deref() == Some("provider_rate_limited")
                && ledger.provider_message_id.is_none()
            {
                return retry_claim(conn, cur, &ledger, lease_id, lease_until).await;
            }
            // Everything else is an ambiguous prior dispatch: re-fence only so
            // the worker can reconcile or fail it for review.
            let refenced = store::refence_ledger(conn, message_id, lease_id, lease_until).await?;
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
            return Ok(GateOutcome::Hold {
                when: scheduled,
                reason: "quiet_hours_hold",
            });
        }
    }
    if let Some(outcome) = check_recipient_policy(conn, cur, &ledger).await? {
        return Ok(outcome);
    }
    // Serialize first-claim cap checks per user through the increment. This
    // is a per-user lock, so huge users can become a throughput hot spot.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("delivery.send.caps:{}", ledger.user_id))
        .execute(&mut *conn)
        .await?;
    let caps = load_caps(conn).await;
    let global_key = format!("send.user.{}.global.1h", ledger.user_id);
    let global_used = store::counter_sum(&mut *conn, &global_key, caps.global_hours).await?;
    if global_used >= caps.global_max {
        store::suppress_ledger(conn, message_id, "frequency_cap_global").await?;
        return Ok(GateOutcome::Suppressed);
    }
    let channel_key = format!("send.user.{}.{}", ledger.user_id, ledger.channel);
    let (channel_max, channel_hours) = channel_caps(conn, &ledger.channel).await;
    let channel_used = store::counter_sum(&mut *conn, &channel_key, channel_hours).await?;
    if channel_used >= channel_max {
        store::suppress_ledger(conn, message_id, "frequency_cap_channel").await?;
        return Ok(GateOutcome::Suppressed);
    }
    if let Some(next) = channel_limit_hold(conn, &ledger.channel, message_id).await? {
        store::hold_ledger(conn, message_id, next, "channel_limit").await?;
        return Ok(GateOutcome::Hold {
            when: next,
            reason: "channel_limit",
        });
    }
    match quiet_decision(conn, &ledger).await? {
        QuietDecision::Allowed => {}
        QuietDecision::Hold(next) => {
            store::hold_ledger(conn, message_id, next, "quiet_hours").await?;
            return Ok(GateOutcome::Hold {
                when: next,
                reason: "quiet_hours_hold",
            });
        }
        QuietDecision::Suppress => {
            store::suppress_ledger(conn, message_id, "quiet_hours_hold").await?;
            return Ok(GateOutcome::Suppressed);
        }
    }
    // Count only a successful claim, while still holding the cap lock.
    if !store::claim_ledger(conn, message_id, lease_id, lease_until).await? {
        return Ok(GateOutcome::AlreadySending);
    }
    let shards = counter_shards(conn).await;
    store::counter_increment(conn, &global_key, Some(&ledger.user_id), shards).await?;
    store::counter_increment(conn, &channel_key, Some(&ledger.user_id), shards).await?;
    Ok(GateOutcome::Claimed {
        retry_refence: false,
    })
}

async fn retry_claim(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    ledger: &store::LedgerRecord,
    lease_id: Uuid,
    lease_until: DateTime<Utc>,
) -> Result<GateOutcome> {
    let message_id = ledger.message_id.as_str();
    if let Some(outcome) = check_recipient_policy(conn, cur, ledger).await? {
        return Ok(outcome);
    }
    if let Some(next) = channel_limit_hold(conn, &ledger.channel, message_id).await? {
        store::defer_retry_ledger(conn, message_id, next, "channel_limit").await?;
        return Ok(GateOutcome::Hold {
            when: next,
            reason: "channel_limit",
        });
    }
    match quiet_decision(conn, ledger).await? {
        QuietDecision::Allowed => {}
        QuietDecision::Hold(next) => {
            store::defer_retry_ledger(conn, message_id, next, "quiet_hours").await?;
            return Ok(GateOutcome::Hold {
                when: next,
                reason: "quiet_hours_hold",
            });
        }
        QuietDecision::Suppress => {
            store::suppress_ledger(conn, message_id, "quiet_hours_hold").await?;
            return Ok(GateOutcome::Suppressed);
        }
    }
    let admitted = store::admit_retry_ledger(conn, message_id, lease_id, lease_until).await?;
    Ok(if admitted {
        GateOutcome::Claimed {
            retry_refence: false,
        }
    } else {
        GateOutcome::AlreadySending
    })
}

async fn check_recipient_policy(
    conn: &mut sqlx::PgConnection,
    cur: &Config,
    ledger: &store::LedgerRecord,
) -> Result<Option<GateOutcome>> {
    let message_id = ledger.message_id.as_str();
    if store::is_erased(&mut *conn, &ledger.user_id).await? {
        store::suppress_ledger(conn, message_id, "user_erased").await?;
        return Ok(Some(GateOutcome::Suppressed));
    }
    let recipient_hash = match &ledger.recipient_hash {
        Some(h) => h.clone(),
        None => recipient_hash_for(cur, &ledger.channel, &ledger.user_id, None, None),
    };
    if store::is_suppressed(&mut *conn, &ledger.channel, &recipient_hash).await? {
        store::suppress_ledger(conn, message_id, "suppressed").await?;
        return Ok(Some(GateOutcome::Suppressed));
    }
    let purpose = ledger
        .metadata
        .get("purpose")
        .and_then(|v| v.as_str())
        .unwrap_or("marketing")
        .to_string();
    let consent =
        store::latest_consent(&mut *conn, &ledger.user_id, &ledger.channel, &purpose).await?;
    if !consent_ok(consent.as_deref(), &purpose) {
        store::suppress_ledger(conn, message_id, "consent_required").await?;
        return Ok(Some(GateOutcome::Suppressed));
    }
    Ok(None)
}

pub(super) fn consent_ok(consent: Option<&str>, purpose: &str) -> bool {
    if purpose == "marketing" {
        consent == Some("granted")
    } else {
        !matches!(consent, Some("denied") | Some("revoked"))
    }
}

enum QuietDecision {
    Allowed,
    Hold(DateTime<Utc>),
    Suppress,
}

async fn quiet_decision(
    conn: &mut sqlx::PgConnection,
    ledger: &store::LedgerRecord,
) -> Result<QuietDecision> {
    let quiet = load_quiet(conn, &ledger.metadata, &ledger.user_id).await;
    let (in_quiet, next_allowed) =
        match store::quiet_hours_next(conn, &quiet.tz, &quiet.start, &quiet.end).await {
            Ok(result) => result,
            Err(_) => {
                // Fallback to UTC when the profile timezone is invalid or unavailable.
                store::quiet_hours_next(conn, "UTC", &quiet.start, &quiet.end).await?
            }
        };
    if !in_quiet {
        return Ok(QuietDecision::Allowed);
    }
    let Some(next) = next_allowed else {
        return Ok(QuietDecision::Allowed);
    };
    let jittered = next + chrono::Duration::seconds(jitter_secs(quiet.jitter_seconds));
    if jittered - Utc::now() <= chrono::Duration::hours(24) {
        Ok(QuietDecision::Hold(jittered))
    } else {
        Ok(QuietDecision::Suppress)
    }
}

/// Serialize configured per-channel capacity on the channel_limits row.
/// The in-flight/recent counts approximate recent claims from send_ledger
/// (one-second sent_at window; retries exclude their own row).
async fn channel_limit_hold(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    message_id: &str,
) -> Result<Option<DateTime<Utc>>> {
    let channel_limit: Option<(i32, i32)> = sqlx::query_as(
        "SELECT rate_per_second, concurrency FROM delivery.channel_limits \
         WHERE channel = $1 FOR UPDATE",
    )
    .bind(channel)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((rate_per_second, concurrency)) = channel_limit else {
        return Ok(None);
    };
    let in_flight: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.send_ledger \
         WHERE status = 'sending' AND channel = $1 AND message_id <> $2 \
           AND (status_reason IS DISTINCT FROM 'provider_rate_limited' \
                OR provider_message_id IS NOT NULL)",
    )
    .bind(channel)
    .bind(message_id)
    .fetch_one(&mut *conn)
    .await?;
    let recent: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.send_ledger WHERE channel = $1 AND message_id <> $2 \
           AND sent_at >= clock_timestamp() - interval '1 second'",
    )
    .bind(channel)
    .bind(message_id)
    .fetch_one(&mut *conn)
    .await?;
    if in_flight >= i64::from(concurrency) || recent >= i64::from(rate_per_second) {
        Ok(Some(Utc::now() + chrono::Duration::seconds(1)))
    } else {
        Ok(None)
    }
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
