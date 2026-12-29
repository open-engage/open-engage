//! Dispatch-time eligibility for connector deliveries.
//!
//! This is deliberately evaluated at every actual provider attempt (including
//! retries), not only when a fan-out job is created. It reads the current
//! canonical profile state, erasure intent, unexpired suppressions and the
//! latest relevant consents in bulk.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{json, Map, Value};
use sqlx::{PgPool, Row};

pub const GATED_FAILURE_REASON: &str = "eligibility_gated";

pub const REASON_IDENTITY_MISSING: &str = "identity_missing";
pub const REASON_IDENTITY_ERASED: &str = "identity_erased";
pub const REASON_IDENTITY_NOT_ACTIVE: &str = "identity_not_active";
pub const REASON_ERASURE_REQUESTED: &str = "erasure_requested";
pub const REASON_SUPPRESSED: &str = "suppressed";
pub const REASON_ADS_USER_DATA: &str = "ads_user_data_not_granted";
pub const REASON_ADS_PERSONALIZATION: &str = "ads_personalization_not_granted";
pub const REASON_ANALYTICS_DENIED: &str = "analytics_consent_denied";
pub const REASON_MARKETING_DENIED: &str = "marketing_consent_denied";

/// The least-invasive policy family for a flow. Adding a provider requires an
/// explicit choice here rather than inheriting an implicit default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowPolicy {
    AdvertisingAudience,
    AdvertisingEvent,
    EmailMarketingAudience,
    NonAdvertising,
}

impl FlowPolicy {
    pub fn for_flow(flow_kind: &str, provider: &str) -> Self {
        match (flow_kind, provider) {
            ("audience_sync", "meta" | "google_ads" | "tiktok") => Self::AdvertisingAudience,
            ("event_forward", "meta" | "tiktok") => Self::AdvertisingEvent,
            ("audience_sync", "mailchimp") => Self::EmailMarketingAudience,
            _ => Self::NonAdvertising,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatedUser {
    pub user_id: String,
    pub reasons: Vec<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchDecision {
    /// Users allowed to proceed to provider dispatch, in input order.
    pub allowed: Vec<String>,
    /// Users excluded from provider dispatch with one or more reason codes.
    pub gated: Vec<GatedUser>,
    /// Number of gated users per reason code (a user may contribute to more
    /// than one reason). This map contains no user identifiers.
    pub counts: BTreeMap<&'static str, usize>,
}

impl DispatchDecision {
    pub fn all_gated(&self) -> bool {
        self.allowed.is_empty() && !self.gated.is_empty()
    }

    pub fn gated_count(&self) -> usize {
        self.gated.len()
    }

    /// Failure-summary entry used by the delivery record so an eligibility
    /// decision is never rendered as a successful provider delivery.
    pub fn gated_failure_summary(&self) -> Value {
        if self.gated.is_empty() {
            return json!([]);
        }
        json!([{
            "reason": GATED_FAILURE_REASON,
            "count": self.gated.len(),
            "retriable": false
        }])
    }

    /// Counts-only preview safe for delivery records and logs.
    pub fn gated_preview(&self) -> Value {
        let mut counts = Map::new();
        for (reason, count) in &self.counts {
            counts.insert((*reason).to_string(), json!(count));
        }
        json!({
            "allowed_count": self.allowed.len(),
            "gated_count": self.gated.len(),
            "counts_by_reason": Value::Object(counts),
        })
    }

    /// Append the gated failure summary entry to an existing summary array
    /// without disturbing provider failure reasons.
    pub fn append_to_failure_summary(&self, summary: &mut Vec<Value>) {
        if !self.gated.is_empty() {
            summary.push(json!({
                "reason": GATED_FAILURE_REASON,
                "count": self.gated.len(),
                "retriable": false
            }));
        }
    }
}

fn push_reason(reasons: &mut Vec<&'static str>, reason: &'static str) {
    if !reasons.contains(&reason) {
        reasons.push(reason);
    }
}

fn latest_status<'a>(
    consents: &'a HashMap<(String, String, String), String>,
    user_id: &str,
    channel: &str,
    purpose: &str,
) -> Option<&'a str> {
    consents
        .get(&(
            user_id.to_string(),
            channel.to_string(),
            purpose.to_string(),
        ))
        .map(String::as_str)
}

pub async fn evaluate_dispatch(
    pool: &PgPool,
    flow_kind: &str,
    provider: &str,
    user_ids: &[String],
) -> Result<DispatchDecision, sqlx::Error> {
    let mut seen = HashSet::new();
    let mut unique: Vec<String> = Vec::with_capacity(user_ids.len());
    for user_id in user_ids {
        if !user_id.trim().is_empty() && seen.insert(user_id.clone()) {
            unique.push(user_id.clone());
        }
    }
    if unique.is_empty() {
        return Ok(DispatchDecision {
            allowed: Vec::new(),
            gated: Vec::new(),
            counts: BTreeMap::new(),
        });
    }

    let profiles = sqlx::query(
        "SELECT user_id, status, erased_at IS NOT NULL AS erased, email_hash, phone_hash \
         FROM identity.profiles WHERE user_id = ANY($1::text[])",
    )
    .bind(&unique)
    .fetch_all(pool)
    .await?;

    struct ProfileState {
        status: String,
        erased: bool,
        hashes: Vec<Vec<u8>>,
    }
    let mut profile_map: HashMap<String, ProfileState> = HashMap::new();
    let mut all_hashes: Vec<Vec<u8>> = Vec::new();
    for row in &profiles {
        let user_id: String = row.try_get("user_id")?;
        let email_hash: Option<Vec<u8>> = row.try_get("email_hash").ok().flatten();
        let phone_hash: Option<Vec<u8>> = row.try_get("phone_hash").ok().flatten();
        let mut hashes = Vec::new();
        if let Some(h) = email_hash {
            hashes.push(h.clone());
            all_hashes.push(h);
        }
        if let Some(h) = phone_hash {
            hashes.push(h.clone());
            all_hashes.push(h);
        }
        profile_map.insert(
            user_id,
            ProfileState {
                status: row.try_get("status")?,
                erased: row.try_get("erased")?,
                hashes,
            },
        );
    }

    let erasure_rows = sqlx::query(
        "SELECT DISTINCT unnest(ARRAY[user_id] || related_user_ids) AS uid \
         FROM identity.deletion_requests \
         WHERE user_id = ANY($1::text[]) OR related_user_ids && $1::text[]",
    )
    .bind(&unique)
    .fetch_all(pool)
    .await?;
    let mut erasure_users: HashSet<String> = HashSet::new();
    for row in &erasure_rows {
        if let Ok(uid) = row.try_get::<String, _>("uid") {
            erasure_users.insert(uid);
        }
    }

    let mut suppressed_hashes: HashSet<Vec<u8>> = HashSet::new();
    if !all_hashes.is_empty() {
        let rows = sqlx::query(
            "SELECT recipient_hash FROM delivery.suppressions \
             WHERE recipient_hash = ANY($1::bytea[]) \
               AND (expires_at IS NULL OR expires_at > statement_timestamp())",
        )
        .bind(&all_hashes)
        .fetch_all(pool)
        .await?;
        for row in &rows {
            if let Ok(hash) = row.try_get::<Vec<u8>, _>("recipient_hash") {
                suppressed_hashes.insert(hash);
            }
        }
    }
    let suppressed_users_rows = sqlx::query(
        "SELECT DISTINCT metadata->>'user_id' AS user_id FROM delivery.suppressions \
         WHERE metadata->>'user_id' = ANY($1::text[]) \
           AND (expires_at IS NULL OR expires_at > statement_timestamp())",
    )
    .bind(&unique)
    .fetch_all(pool)
    .await?;
    let mut suppressed_users: HashSet<String> = HashSet::new();
    for row in &suppressed_users_rows {
        if let Ok(uid) = row.try_get::<String, _>("user_id") {
            suppressed_users.insert(uid);
        }
    }

    let consent_rows = sqlx::query(
        "SELECT DISTINCT ON (user_id, channel, purpose) \
                user_id, channel, purpose, status \
         FROM identity.consents \
         WHERE user_id = ANY($1::text[]) \
           AND (channel = 'webhook' OR (channel = 'email' AND purpose = 'marketing')) \
         ORDER BY user_id, channel, purpose, \
                  occurred_at DESC, recorded_at DESC, consent_id DESC",
    )
    .bind(&unique)
    .fetch_all(pool)
    .await?;
    let mut consents: HashMap<(String, String, String), String> = HashMap::new();
    for row in &consent_rows {
        let user_id: String = row.try_get("user_id")?;
        let channel: String = row.try_get("channel")?;
        let purpose: String = row.try_get("purpose")?;
        let status: String = row.try_get("status")?;
        consents.insert((user_id, channel, purpose), status);
    }

    let policy = FlowPolicy::for_flow(flow_kind, provider);
    let mut allowed = Vec::new();
    let mut gated = Vec::new();
    let mut counts: BTreeMap<&'static str, usize> = BTreeMap::new();

    for user_id in &unique {
        let mut reasons: Vec<&'static str> = Vec::new();
        match profile_map.get(user_id) {
            None => push_reason(&mut reasons, REASON_IDENTITY_MISSING),
            Some(profile) => {
                if profile.erased || profile.status == "erased" {
                    push_reason(&mut reasons, REASON_IDENTITY_ERASED);
                } else if profile.status != "active" {
                    push_reason(&mut reasons, REASON_IDENTITY_NOT_ACTIVE);
                }
                if profile
                    .hashes
                    .iter()
                    .any(|hash| suppressed_hashes.contains(hash))
                    || suppressed_users.contains(user_id)
                {
                    push_reason(&mut reasons, REASON_SUPPRESSED);
                }
            }
        }
        if erasure_users.contains(user_id) {
            push_reason(&mut reasons, REASON_ERASURE_REQUESTED);
        }

        let analytics = latest_status(&consents, user_id, "webhook", "analytics");
        let analytics_denied = matches!(analytics, Some("denied") | Some("revoked"));
        match policy {
            FlowPolicy::AdvertisingAudience => {
                if latest_status(&consents, user_id, "webhook", "ads_user_data") != Some("granted")
                {
                    push_reason(&mut reasons, REASON_ADS_USER_DATA);
                }
                if latest_status(&consents, user_id, "webhook", "ads_personalization")
                    != Some("granted")
                {
                    push_reason(&mut reasons, REASON_ADS_PERSONALIZATION);
                }
            }
            FlowPolicy::AdvertisingEvent => {
                if latest_status(&consents, user_id, "webhook", "ads_user_data") != Some("granted")
                {
                    push_reason(&mut reasons, REASON_ADS_USER_DATA);
                }
                if analytics_denied {
                    push_reason(&mut reasons, REASON_ANALYTICS_DENIED);
                }
            }
            FlowPolicy::EmailMarketingAudience => {
                if analytics_denied {
                    push_reason(&mut reasons, REASON_ANALYTICS_DENIED);
                }
                if matches!(
                    latest_status(&consents, user_id, "email", "marketing"),
                    Some("denied") | Some("revoked")
                ) {
                    push_reason(&mut reasons, REASON_MARKETING_DENIED);
                }
            }
            FlowPolicy::NonAdvertising => {
                if analytics_denied {
                    push_reason(&mut reasons, REASON_ANALYTICS_DENIED);
                }
            }
        }

        if reasons.is_empty() {
            allowed.push(user_id.clone());
        } else {
            for reason in &reasons {
                *counts.entry(reason).or_insert(0) += 1;
            }
            gated.push(GatedUser {
                user_id: user_id.clone(),
                reasons,
            });
        }
    }

    Ok(DispatchDecision {
        allowed,
        gated,
        counts,
    })
}

/// True when a payload is an erasure removal marker. Normal replay handlers
/// should refuse to copy a delivery when this returns true.
pub fn payload_is_erasure_removal(payload: &Value) -> bool {
    crate::connectors::removal::is_erasure_removal(payload)
}
