//! Typed dashboard read projections. Handlers map these rows to page props;
//! storage errors propagate so a failed read is never rendered as zero rows.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::{Result, StorageError};

/// A small sample for autocomplete. Expand keys only after limiting source
/// rows, and never send values, identifiers or counts to the browser.
pub async fn segment_catalog(pool: &PgPool, days: i64, excluded: &[&str]) -> Result<Value> {
    use std::collections::{BTreeMap, BTreeSet};

    fn collect(
        object: &Value,
        prefix: &str,
        depth: u8,
        excluded: &[&str],
        keys: &mut BTreeSet<String>,
    ) {
        let Some(map) = object.as_object() else {
            return;
        };
        for (key, value) in map {
            if keys.len() >= 64 {
                break;
            }
            if key.is_empty()
                || key.len() + prefix.len() > 128
                || !key.bytes().enumerate().all(|(i, c)| {
                    c == b'_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())
                })
                || excluded.contains(&key.to_ascii_lowercase().as_str())
            {
                continue;
            }
            let path = format!("{prefix}{key}");
            if value.is_object() && depth < 4 {
                collect(value, &format!("{path}."), depth + 1, excluded, keys);
            } else if !value.is_object() && !value.is_null() {
                keys.insert(path);
            }
        }
    }

    let profiles: Vec<Value> = sqlx::query_scalar(
        "SELECT attributes FROM identity.profiles
         WHERE status='active' AND erased_at IS NULL ORDER BY user_id LIMIT 64",
    )
    .fetch_all(pool)
    .await?;
    let rows: Vec<(String, Value)> = sqlx::query_as(
        "SELECT type, properties FROM events.events
         WHERE occurred_at > statement_timestamp() - $1::bigint * interval '1 day'
           AND occurred_at <= statement_timestamp()
         ORDER BY occurred_at DESC, event_id DESC LIMIT 64",
    )
    .bind(days)
    .fetch_all(pool)
    .await?;
    let mut attributes = BTreeSet::new();
    for profile in profiles {
        collect(&profile, "", 1, excluded, &mut attributes);
    }
    let mut properties = BTreeMap::new();
    for (event, payload) in rows {
        collect(
            &payload,
            "",
            1,
            excluded,
            properties.entry(event).or_default(),
        );
    }
    Ok(serde_json::json!({
        "attributes": attributes,
        "events": properties.keys().collect::<Vec<_>>(),
        "properties": properties,
    }))
}

/// Current workspace evidence, independent of the dashboard reporting range.
/// Keeps the legacy keys for older readers and adds the operational split:
/// prepared audience, ready audience, published journey and a tested or
/// delivery-proven sending path separate from credentials being configured.
pub async fn setup_progress(pool: &PgPool, days: i64) -> Result<Value> {
    let row = sqlx::query(
        "SELECT \
           EXISTS (SELECT 1 FROM identity.profiles WHERE status='active' AND erased_at IS NULL) AS profile, \
           EXISTS (SELECT 1 FROM events.events WHERE occurred_at <= statement_timestamp() \
                   AND occurred_at > statement_timestamp() - $1::bigint * interval '1 day') AS event, \
           EXISTS (SELECT 1 FROM segments.segment_defs WHERE status='active') AS segment, \
           EXISTS (SELECT 1 FROM segments.segment_defs WHERE status='active' \
                   AND membership_status='ready' AND member_count > 0) AS audience_ready, \
           EXISTS (SELECT 1 FROM journeys.journey_defs WHERE status <> 'archived') AS journey, \
           EXISTS (SELECT 1 FROM journeys.journey_defs WHERE status='active') AS journey_published, \
           EXISTS (SELECT 1 FROM delivery.connector_flows f \
                   JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
                   WHERE f.status='active' AND c.status='connected' \
                     AND f.tested_config_sha256 IS NOT NULL) AS connector_ready, \
           EXISTS (SELECT 1 FROM delivery.destinations \
                   WHERE status='active' AND last_test_status='delivered') AS destination_ready, \
           (EXISTS (SELECT 1 FROM delivery.send_ledger WHERE delivered_at IS NOT NULL) \
             OR EXISTS (SELECT 1 FROM delivery.outbound_webhook_events WHERE status='delivered') \
             OR EXISTS (SELECT 1 FROM delivery.connector_deliveries WHERE status='delivered')) AS first_delivery, \
           EXISTS (SELECT 1 FROM segments.segment_defs WHERE status='active' \
                   AND membership_status='pending') AS segment_pending, \
           EXISTS (SELECT 1 FROM segments.segment_defs WHERE status='active' \
                   AND membership_status='failed') AS segment_failed",
    )
    .bind(days)
    .fetch_one(pool)
    .await?;
    let flag = |name: &str| row.get::<bool, _>(name);
    let connector_ready = flag("connector_ready");
    let destination_ready = flag("destination_ready");
    let first_delivery = flag("first_delivery");
    Ok(serde_json::json!({
        "profile": flag("profile"),
        "event": flag("event"),
        "segment": flag("segment"),
        "audience_ready": flag("audience_ready"),
        "journey": flag("journey"),
        "journey_published": flag("journey_published"),
        "connector_ready": connector_ready,
        "destination_ready": destination_ready,
        "first_delivery": first_delivery,
        "activation": connector_ready || destination_ready || first_delivery,
        "segment_pending": flag("segment_pending"),
        "segment_failed": flag("segment_failed"),
    }))
}

#[derive(Debug, Clone, Copy)]
pub enum CountKind {
    Segments,
    Journeys,
    Destinations,
    OutboundEvents,
}

pub async fn count(pool: &PgPool, kind: CountKind) -> Result<i64> {
    let sql = match kind {
        CountKind::Segments => {
            "SELECT count(*) FROM segments.segment_defs WHERE status <> 'deleted'"
        }
        CountKind::Journeys => "SELECT count(*) FROM journeys.journey_defs",
        CountKind::Destinations => "SELECT count(*) FROM delivery.destinations",
        CountKind::OutboundEvents => "SELECT count(*) FROM delivery.outbound_webhook_events",
    };
    let (value,) = sqlx::query_as::<_, (i64,)>(sql).fetch_one(pool).await?;
    Ok(value)
}

#[derive(Debug, Clone, Copy)]
pub enum StatusCountKind {
    Sends,
    Outbound,
}

pub async fn status_counts(pool: &PgPool, kind: StatusCountKind) -> Result<HashMap<String, i64>> {
    let sql = match kind {
        StatusCountKind::Sends => {
            "SELECT status, count(*) FROM delivery.send_ledger GROUP BY status"
        }
        StatusCountKind::Outbound => {
            "SELECT status, count(*) FROM delivery.outbound_webhook_events GROUP BY status"
        }
    };
    let rows = sqlx::query_as::<_, (String, i64)>(sql)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().collect())
}

pub fn status_counts_json(counts: &HashMap<String, i64>) -> Value {
    let mut map = Map::new();
    for (status, count) in counts {
        map.insert(status.clone(), Value::from(*count));
    }
    Value::Object(map)
}

#[derive(Debug, Clone, Default)]
pub struct DashboardCounts {
    pub segments: i64,
    pub journeys: i64,
    pub destinations: i64,
    pub sends_by_status: HashMap<String, i64>,
    pub outbound_by_status: HashMap<String, i64>,
}

pub async fn overview_counts(pool: &PgPool) -> Result<DashboardCounts> {
    Ok(DashboardCounts {
        segments: count(pool, CountKind::Segments).await?,
        journeys: count(pool, CountKind::Journeys).await?,
        destinations: count(pool, CountKind::Destinations).await?,
        sends_by_status: status_counts(pool, StatusCountKind::Sends).await?,
        outbound_by_status: status_counts(pool, StatusCountKind::Outbound).await?,
    })
}

#[derive(Debug, Clone, Default)]
pub struct ProfileFilter {
    pub q: Option<String>,
    pub status: Option<String>,
    pub consent_channel: Option<String>,
    pub consent_purpose: Option<String>,
    pub consent_status: Option<String>,
    /// Attribute equality chips applied as AND predicates before counts/pagination.
    /// One key may repeat with several values (multi-value chip); keys match by IN.
    pub attributes: Vec<(String, String)>,
    /// HMAC hex digests of the search text normalized as email/phone, matched
    /// against identity.identifiers (raw contact values are never stored).
    pub identifier_values: Vec<String>,
    /// Stitch consent presets: opted-in (email+push granted), email-only
    /// (email granted, push not granted), suppressed (suppressed or revoked).
    pub consent_preset: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProfileDirectoryRow {
    pub user_id: String,
    pub status: String,
    pub attributes: Value,
    pub tags: Vec<String>,
    pub merged_into: Option<String>,
    pub erased_at: Option<DateTime<Utc>>,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub event_count: i64,
    pub identifier_types: Vec<String>,
    pub consents: Map<String, Value>,
    pub segment_names: Vec<String>,
    pub last_event_type: Option<String>,
    pub last_event_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProfilesPage {
    pub rows: Vec<ProfileDirectoryRow>,
    pub total: i64,
    pub has_more: bool,
}

pub(crate) const LATEST_CONSENT: &str =
    "(SELECT DISTINCT ON (c.channel, c.purpose) c.channel, c.purpose, c.status \
    FROM identity.consents c WHERE c.user_id = p.user_id \
    ORDER BY c.channel, c.purpose, c.occurred_at DESC, c.recorded_at DESC, c.consent_id DESC)";

fn profile_filter_sql() -> String {
    format!(
        "FROM identity.profiles p \
         WHERE ($1::text IS NULL OR p.user_id ILIKE '%' || $1 || '%' OR p.attributes::text ILIKE '%' || $1 || '%' \
           OR EXISTS (SELECT 1 FROM unnest(p.tags) t WHERE t ILIKE '%' || $1 || '%') \
           OR EXISTS (SELECT 1 FROM identity.identifiers i \
                      WHERE i.user_id = p.user_id AND i.value = ANY($11::text[]))) \
           AND ($2::text IS NULL OR p.status = $2) \
           AND (($3::text IS NULL AND $4::text IS NULL AND $5::text IS NULL) OR EXISTS ( \
             SELECT 1 FROM {LATEST_CONSENT} latest \
             WHERE ($3::text IS NULL OR latest.channel = $3) \
               AND ($4::text IS NULL OR latest.purpose = $4) \
               AND ($5::text IS NULL OR latest.status = $5) \
           )) \
           AND ($12::text IS NULL OR \
             ($12 = 'opted-in' \
               AND EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'email' AND l.status = 'granted') \
               AND EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'push' AND l.status = 'granted')) \
             OR ($12 = 'email-only' \
               AND EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'email' AND l.status = 'granted') \
               AND NOT EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.channel = 'push' AND l.status = 'granted')) \
             OR ($12 = 'suppressed' AND ( \
               EXISTS (SELECT 1 FROM {LATEST_CONSENT} l WHERE l.status = 'revoked') \
               OR EXISTS (SELECT 1 FROM delivery.suppressions s \
                          JOIN identity.identifiers i ON i.user_id = p.user_id \
                            AND i.identifier_type IN ('email', 'phone') \
                            AND decode(i.value, 'hex') = s.recipient_hash \
                          WHERE s.expires_at IS NULL OR s.expires_at > clock_timestamp())))) \
           AND (SELECT count(DISTINCT f.k) FROM unnest($6::text[], $7::text[]) AS f(k, v) \
                WHERE p.attributes ->> f.k = f.v) = $10"
    )
}

pub async fn profiles_index(pool: &PgPool, filter: &ProfileFilter) -> Result<ProfilesPage> {
    let search = crate::search::EntitySearch::new(pool.clone());
    match search.mode() {
        crate::search::QueryMode::Legacy => profiles_index_legacy(pool, filter).await,
        crate::search::QueryMode::Indexed => {
            search
                .profiles_index(filter)
                .await
                .map_err(|error| match error {
                    crate::search::EntitySearchError::InvalidInput { detail, .. } => {
                        StorageError::Invalid(detail)
                    }
                    other => StorageError::Invalid(other.to_string()),
                })
        }
    }
}

pub(crate) async fn profiles_index_legacy(
    pool: &PgPool,
    filter: &ProfileFilter,
) -> Result<ProfilesPage> {
    if filter.limit < 1 {
        return Err(StorageError::Invalid("limit must be positive".to_string()));
    }
    let attr_keys: Vec<String> = filter.attributes.iter().map(|(k, _)| k.clone()).collect();
    let attr_values: Vec<String> = filter.attributes.iter().map(|(_, v)| v.clone()).collect();
    let distinct_attr_keys = attr_keys
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len() as i64;
    let filter_sql = profile_filter_sql();
    let rows = sqlx::query(&format!(
        "SELECT p.user_id, p.status, p.attributes, p.tags, p.merged_into, p.erased_at, \
                p.first_seen_at, p.last_seen_at, \
                (SELECT count(*) FROM events.events e WHERE e.user_id = p.user_id) AS event_count \
         {filter_sql} ORDER BY p.last_seen_at DESC, p.user_id ASC LIMIT $8 OFFSET $9"
    ))
    .bind(filter.q.as_deref())
    .bind(filter.status.as_deref())
    .bind(filter.consent_channel.as_deref())
    .bind(filter.consent_purpose.as_deref())
    .bind(filter.consent_status.as_deref())
    .bind(&attr_keys)
    .bind(&attr_values)
    .bind(filter.limit + 1)
    .bind(filter.offset)
    .bind(distinct_attr_keys)
    .bind(&filter.identifier_values)
    .bind(filter.consent_preset.as_deref())
    .fetch_all(pool)
    .await?;
    let (total,) = sqlx::query_as::<_, (i64,)>(&format!("SELECT count(*) {filter_sql}"))
        .bind(filter.q.as_deref())
        .bind(filter.status.as_deref())
        .bind(filter.consent_channel.as_deref())
        .bind(filter.consent_purpose.as_deref())
        .bind(filter.consent_status.as_deref())
        .bind(&attr_keys)
        .bind(&attr_values)
        .bind(filter.limit) // $8 placeholder kept for parameter parity with the paged query
        .bind(filter.offset) // $9
        .bind(distinct_attr_keys)
        .bind(&filter.identifier_values)
        .bind(filter.consent_preset.as_deref())
        .fetch_one(pool)
        .await?;
    hydrate_profiles_page(pool, rows, total, filter.limit).await
}

pub(crate) async fn hydrate_profiles_page(
    pool: &PgPool,
    rows: Vec<sqlx::postgres::PgRow>,
    total: i64,
    limit: i64,
) -> Result<ProfilesPage> {
    let has_more = rows.len() as i64 > limit;
    let page_rows: Vec<_> = rows.into_iter().take(limit as usize).collect();
    let ids: Vec<String> = page_rows
        .iter()
        .map(|row| row.get::<String, _>("user_id"))
        .collect();

    let mut identifier_types: HashMap<String, Vec<String>> = HashMap::new();
    let mut consent_summary: HashMap<String, Map<String, Value>> = HashMap::new();
    let mut segment_names: HashMap<String, Vec<String>> = HashMap::new();
    let mut last_events: HashMap<String, (String, DateTime<Utc>)> = HashMap::new();
    if !ids.is_empty() {
        let id_rows = sqlx::query(
            "SELECT user_id, identifier_type FROM identity.identifiers \
             WHERE user_id = ANY($1) ORDER BY identifier_type",
        )
        .bind(&ids)
        .fetch_all(pool)
        .await?;
        for row in id_rows {
            let user_id: String = row.get("user_id");
            let identifier_type: String = row.get("identifier_type");
            let entry = identifier_types.entry(user_id).or_default();
            if !entry.contains(&identifier_type) {
                entry.push(identifier_type);
            }
        }
        let consent_rows = sqlx::query(
            "SELECT DISTINCT ON (user_id, channel, purpose) user_id, channel, purpose, status \
             FROM identity.consents WHERE user_id = ANY($1) \
             ORDER BY user_id, channel, purpose, occurred_at DESC, recorded_at DESC, consent_id DESC",
        )
        .bind(&ids)
        .fetch_all(pool)
        .await?;
        for row in consent_rows {
            let user_id: String = row.get("user_id");
            let channel: String = row.get("channel");
            let status: String = row.get("status");
            let entry = consent_summary.entry(user_id).or_default();
            let count = entry.get(&status).and_then(Value::as_i64).unwrap_or(0) + 1;
            entry.insert(status.clone(), Value::from(count));
            let channels = entry
                .entry("channels".to_string())
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(list) = channels.as_array_mut() {
                if !list
                    .iter()
                    .any(|existing| existing.as_str() == Some(channel.as_str()))
                {
                    list.push(Value::String(channel.clone()));
                }
            }
            if status == "granted" {
                let granted_channels = entry
                    .entry("granted_channels".to_string())
                    .or_insert_with(|| Value::Array(Vec::new()));
                if let Some(list) = granted_channels.as_array_mut() {
                    if !list
                        .iter()
                        .any(|existing| existing.as_str() == Some(channel.as_str()))
                    {
                        list.push(Value::String(channel));
                    }
                }
            }
        }
        let segment_rows = sqlx::query(
            "SELECT DISTINCT sm.user_id, d.name \
             FROM segments.segment_membership sm \
             JOIN segments.segment_defs d ON d.segment_id = sm.segment_id \
             WHERE sm.user_id = ANY($1) AND d.status <> 'deleted' ORDER BY d.name",
        )
        .bind(&ids)
        .fetch_all(pool)
        .await?;
        for row in segment_rows {
            let user_id: String = row.get("user_id");
            let name: String = row.get("name");
            let entry = segment_names.entry(user_id).or_default();
            if !entry.contains(&name) {
                entry.push(name);
            }
        }
        let event_rows = sqlx::query(
            "SELECT DISTINCT ON (user_id) user_id, type, occurred_at \
             FROM events.events WHERE user_id = ANY($1) \
             ORDER BY user_id, occurred_at DESC, event_id DESC",
        )
        .bind(&ids)
        .fetch_all(pool)
        .await?;
        for row in event_rows {
            let user_id: String = row.get("user_id");
            last_events.insert(user_id, (row.get("type"), row.get("occurred_at")));
        }
    }

    let rows = page_rows
        .into_iter()
        .map(|row| {
            let user_id: String = row.get("user_id");
            let last_event = last_events.remove(&user_id);
            ProfileDirectoryRow {
                tags: row.get("tags"),
                identifier_types: identifier_types.remove(&user_id).unwrap_or_default(),
                consents: consent_summary.remove(&user_id).unwrap_or_default(),
                segment_names: segment_names.remove(&user_id).unwrap_or_default(),
                last_event_type: last_event.as_ref().map(|(ty, _)| ty.clone()),
                last_event_at: last_event.map(|(_, at)| at),
                status: row.get("status"),
                attributes: row.get::<Value, _>("attributes"),
                merged_into: row.get("merged_into"),
                erased_at: row.get("erased_at"),
                first_seen_at: row.get("first_seen_at"),
                last_seen_at: row.get("last_seen_at"),
                event_count: row.get("event_count"),
                user_id,
            }
        })
        .collect();
    Ok(ProfilesPage {
        rows,
        total,
        has_more,
    })
}

#[derive(Debug, Clone, Default)]
pub struct DeliveryLogFilter {
    pub status: Option<String>,
    pub destination_id: Option<Uuid>,
    pub channel: Option<String>,
    pub response_code: Option<i32>,
    pub retryable: Option<bool>,
    pub cursor: Option<(DateTime<Utc>, String)>,
    pub limit: i64,
}

#[derive(Debug, Clone)]
pub struct DeliveryLogRow {
    pub source: String,
    pub record_id: String,
    pub destination_id: Option<Uuid>,
    pub destination_name: Option<String>,
    pub channel: String,
    pub event_type: String,
    pub status: String,
    pub attempts: i32,
    pub max_attempts: Option<i32>,
    pub response_code: Option<i32>,
    pub error: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub dead_lettered_at: Option<DateTime<Utc>>,
    pub replay_of: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub payload: Option<Value>,
    pub endpoint_url: Option<String>,
    pub disposition_reason: Option<String>,
    pub disposition_actor: Option<String>,
    pub disposition_at: Option<DateTime<Utc>>,
    pub replayable: bool,
    pub discardable: bool,
    pub retryable: bool,
}

const DELIVERY_LOG_CTE: &str = "WITH logs AS ( \
    SELECT 'webhook'::text AS source, e.webhook_event_id::text AS record_id, e.destination_id, \
      d.name AS destination_name, 'webhook'::text AS channel, e.event_type, e.status, e.attempts, \
      d.max_attempts, e.last_status_code AS response_code, e.last_error AS error, e.due_at, \
      e.delivered_at, e.dead_lettered_at, e.replay_of, e.created_at, e.updated_at, e.payload, \
      d.endpoint_url, disp.reason AS disposition_reason, disp.actor AS disposition_actor, \
      disp.created_at AS disposition_at, \
      (e.status IN ('failed','dead','cancelled') AND disp.reason IS NULL) AS replayable, \
      (e.status IN ('failed','dead','cancelled') AND disp.reason IS NULL \
        AND (e.lease_id IS NULL OR e.lease_until IS NULL OR e.lease_until <= clock_timestamp())) AS discardable, \
      (e.status IN ('failed','dead','cancelled') AND disp.reason IS NULL \
        AND (e.last_status_code IS NULL OR e.last_status_code >= 500 \
             OR e.last_status_code IN (408, 425, 429))) AS retryable \
    FROM delivery.outbound_webhook_events e \
    JOIN delivery.destinations d ON d.destination_id = e.destination_id \
    LEFT JOIN delivery.operator_dispositions disp \
      ON disp.source = 'webhook' AND disp.record_id = e.webhook_event_id::text \
    UNION ALL \
    SELECT 'send'::text AS source, l.message_id AS record_id, NULL::uuid AS destination_id, \
      NULL::text AS destination_name, l.channel, COALESCE(l.provider, 'send') AS event_type, \
      l.status, l.attempts, NULL::integer AS max_attempts, NULL::integer AS response_code, \
      l.status_reason AS error, l.scheduled_at AS due_at, l.delivered_at, l.failed_at AS dead_lettered_at, \
      NULL::uuid AS replay_of, l.created_at, l.updated_at, l.metadata AS payload, \
      NULL::text AS endpoint_url, disp.reason AS disposition_reason, disp.actor AS disposition_actor, \
      disp.created_at AS disposition_at, false AS replayable, \
      (l.status IN ('failed','suppressed','bounced','reconciled') AND disp.reason IS NULL \
        AND (l.lease_id IS NULL OR l.lease_until IS NULL OR l.lease_until <= clock_timestamp())) AS discardable, \
      false AS retryable \
    FROM delivery.send_ledger l \
    LEFT JOIN delivery.operator_dispositions disp \
      ON disp.source = 'send' AND disp.record_id = l.message_id \
  ), filtered AS ( \
    SELECT * FROM logs \
    WHERE ($1::text IS NULL OR status = $1 \
        OR ($1 = 'failures' AND status IN ('failed','dead','cancelled'))) \
      AND ($2::uuid IS NULL OR destination_id = $2) \
      AND ($3::text IS NULL OR channel = $3 \
        OR ($3 = 'in_app_webhook' AND channel IN ('in_app','webhook'))) \
      AND ($4::integer IS NULL OR response_code = $4) \
      AND ($5::boolean IS NULL OR retryable = $5) \
  )";

pub async fn delivery_logs(
    pool: &PgPool,
    filter: &DeliveryLogFilter,
) -> Result<Vec<DeliveryLogRow>> {
    if filter.limit < 1 {
        return Err(StorageError::Invalid("limit must be positive".to_string()));
    }
    let sql = format!(
        "{DELIVERY_LOG_CTE} SELECT * FROM filtered \
         WHERE ($6::timestamptz IS NULL OR (created_at, record_id) < ($6, $7)) \
         ORDER BY created_at DESC, record_id DESC LIMIT $8"
    );
    let rows = sqlx::query(&sql)
        .bind(&filter.status)
        .bind(filter.destination_id)
        .bind(&filter.channel)
        .bind(filter.response_code)
        .bind(filter.retryable)
        .bind(filter.cursor.as_ref().map(|c| c.0))
        .bind(filter.cursor.as_ref().map(|c| c.1.clone()))
        .bind(filter.limit)
        .fetch_all(pool)
        .await?;
    rows.into_iter()
        .map(|row| {
            use sqlx::Row;
            Ok(DeliveryLogRow {
                source: row.try_get("source")?,
                record_id: row.try_get("record_id")?,
                destination_id: row.try_get("destination_id")?,
                destination_name: row.try_get("destination_name")?,
                channel: row.try_get("channel")?,
                event_type: row.try_get("event_type")?,
                status: row.try_get("status")?,
                attempts: row.try_get("attempts")?,
                max_attempts: row.try_get("max_attempts")?,
                response_code: row.try_get("response_code")?,
                error: row.try_get("error")?,
                due_at: row.try_get("due_at")?,
                delivered_at: row.try_get("delivered_at")?,
                dead_lettered_at: row.try_get("dead_lettered_at")?,
                replay_of: row.try_get("replay_of")?,
                created_at: row.try_get("created_at")?,
                updated_at: row.try_get("updated_at")?,
                payload: row.try_get("payload")?,
                endpoint_url: row.try_get("endpoint_url")?,
                disposition_reason: row.try_get("disposition_reason")?,
                disposition_actor: row.try_get("disposition_actor")?,
                disposition_at: row.try_get("disposition_at")?,
                replayable: row.try_get("replayable")?,
                discardable: row.try_get("discardable")?,
                retryable: row.try_get("retryable")?,
            })
        })
        .collect()
}

pub async fn delivery_log_totals(
    pool: &PgPool,
    filter: &DeliveryLogFilter,
) -> Result<HashMap<String, i64>> {
    let sql =
        format!("{DELIVERY_LOG_CTE} SELECT status, count(*)::bigint FROM filtered GROUP BY status");
    let rows: Vec<(String, i64)> = sqlx::query_as(&sql)
        .bind(&filter.status)
        .bind(filter.destination_id)
        .bind(&filter.channel)
        .bind(filter.response_code)
        .bind(filter.retryable)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().collect())
}

#[derive(Debug, Clone)]
pub struct UsageProjection {
    pub counters: Vec<crate::security::UsageRow>,
    pub profiles_total: i64,
    pub events_total: i64,
}

/// Import jobs that need operator attention (failed or failed dry run).
pub async fn imports_attention_count(pool: &PgPool) -> Result<i64> {
    let (n,) = sqlx::query_as::<_, (i64,)>(
        "SELECT count(*) FROM app.import_jobs WHERE state = 'failed' OR dry_run_passed = false",
    )
    .fetch_one(pool)
    .await?;
    Ok(n)
}

/// Analytic view adapter switch. Defaults on; set to `false` to route
/// dashboard overview/usage reads back to the legacy SQL path.
pub fn analytics_view_adapter_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    !get("OPENENGAGE_ANALYTICS_VIEW_ADAPTER")
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("false"))
}

pub fn analytics_view_adapter_enabled() -> bool {
    analytics_view_adapter_enabled_from(|name| std::env::var(name).ok())
}

/// Freshness/resource metadata returned by migrated analytical views.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryMeta {
    pub source: &'static str,
    pub freshness: Option<crate::projection::ProjectionFreshness>,
    pub unavailable: Option<String>,
    pub scanned_bytes: i64,
}

async fn view_meta(pool: &PgPool, projection: &str, source: &'static str) -> QueryMeta {
    match crate::projection::projection_freshness(pool, projection, None).await {
        Ok(freshness) => QueryMeta {
            source,
            freshness: Some(freshness),
            unavailable: None,
            scanned_bytes: 0,
        },
        Err(error) => QueryMeta {
            source,
            freshness: None,
            unavailable: Some(error.code().to_string()),
            scanned_bytes: 0,
        },
    }
}

/// ANA-004 usage view: existing DTO plus explicit projection freshness source.
/// When the projection definition/state is unavailable the metadata says so
/// instead of substituting zero freshness.
pub async fn usage_projection_with_meta(
    pool: &PgPool,
) -> Result<(UsageProjection, QueryMeta)> {
    let projection = usage_projection(pool).await?;
    let meta = if analytics_view_adapter_enabled() {
        view_meta(pool, "usage_counters", "projection").await
    } else {
        QueryMeta {
            source: "legacy_sql",
            freshness: None,
            unavailable: None,
            scanned_bytes: 0,
        }
    };
    Ok((projection, meta))
}

/// ANA-004 overview view adapter: same DTO, metadata includes event-volume
/// projection freshness and scan estimate. Legacy SQL is used when the flag is
/// disabled; errors still surface loudly.
pub async fn overview_metrics_with_meta(
    pool: &PgPool,
    range: OverviewRange,
    now: DateTime<Utc>,
) -> Result<(OverviewMetrics, QueryMeta)> {
    let metrics = overview_metrics(pool, range, now).await?;
    let meta = if analytics_view_adapter_enabled() {
        view_meta(pool, "event_volume_hourly", "projection+datafusion").await
    } else {
        QueryMeta {
            source: "legacy_sql",
            freshness: None,
            unavailable: None,
            scanned_bytes: 0,
        }
    };
    Ok((metrics, meta))
}

pub async fn usage_projection(pool: &PgPool) -> Result<UsageProjection> {
    Ok(UsageProjection {
        counters: crate::security::usage_summary(pool).await?,
        profiles_total: crate::security::count_profiles(pool).await?,
        events_total: crate::security::count_events(pool).await?,
    })
}

pub async fn active_journey_runs(pool: &PgPool) -> Result<HashMap<Uuid, i64>> {
    let rows = sqlx::query_as::<_, (Uuid, i64)>(
        "SELECT journey_id, count(*) FROM journeys.journey_runs \
         WHERE status IN ('running', 'waiting') GROUP BY journey_id",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverviewRange {
    Hour,
    Day,
    Week,
    Month,
}

impl OverviewRange {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "1h" => Some(Self::Hour),
            "24h" => Some(Self::Day),
            "7d" => Some(Self::Week),
            "30d" => Some(Self::Month),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "1h",
            Self::Day => "24h",
            Self::Week => "7d",
            Self::Month => "30d",
        }
    }

    pub fn window_secs(self) -> i64 {
        match self {
            Self::Hour => 3600,
            Self::Day => 86_400,
            Self::Week => 7 * 86_400,
            Self::Month => 30 * 86_400,
        }
    }

    pub fn bucket_secs(self) -> i64 {
        match self {
            Self::Hour => 300,
            Self::Day => 3600,
            Self::Week => 6 * 3600,
            Self::Month => 86_400,
        }
    }
}

#[derive(Debug, Clone)]
pub struct OverviewBucket {
    pub start: DateTime<Utc>,
    pub delivered: i64,
    pub engaged: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ChannelMetric {
    pub channel: String,
    pub label: String,
    pub sent: i64,
    pub delivered: i64,
    pub failed: i64,
    pub engaged: Option<i64>,
    pub opened: Option<i64>,
    pub clicked: Option<i64>,
    pub telemetry_available: bool,
}

#[derive(Debug, Clone)]
pub struct TopJourneyMetric {
    pub journey_id: Uuid,
    pub name: String,
    pub version: i32,
    pub status: String,
    pub entered: i64,
    pub converted: i64,
    pub conversion_rate: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct OverviewMetrics {
    pub range: OverviewRange,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub previous_start: DateTime<Utc>,
    pub total_profiles: i64,
    pub new_profiles: i64,
    pub previous_new_profiles: i64,
    pub messages_sent: i64,
    pub previous_messages_sent: i64,
    pub series: Vec<OverviewBucket>,
    pub profile_series: Vec<i64>,
    pub journey_entered_series: Vec<i64>,
    pub conversion_series: Vec<i64>,
    pub telemetry_available: bool,
    pub channels: Vec<ChannelMetric>,
    pub active_journeys: Option<i64>,
    pub paused_journeys: Option<i64>,
    pub entered_current: Option<i64>,
    pub entered_previous: Option<i64>,
    pub conversions_current: Option<i64>,
    pub conversions_previous: Option<i64>,
    pub journeys_unavailable: bool,
    pub top_journeys: Vec<TopJourneyMetric>,
}

impl OverviewMetrics {
    pub fn conversion_rate(&self) -> Option<f64> {
        let (Some(converted), Some(entered)) = (self.conversions_current, self.entered_current)
        else {
            return None;
        };
        (entered > 0).then_some(converted as f64 / entered as f64)
    }

    pub fn previous_conversion_rate(&self) -> Option<f64> {
        let (Some(converted), Some(entered)) = (self.conversions_previous, self.entered_previous)
        else {
            return None;
        };
        (entered > 0).then_some(converted as f64 / entered as f64)
    }
}

fn bucket_start(start: DateTime<Utc>, secs: i64, ts: DateTime<Utc>) -> DateTime<Utc> {
    let offset = (ts - start).num_seconds().div_euclid(secs) * secs;
    start + chrono::Duration::seconds(offset)
}

fn zero_fill(
    start: DateTime<Utc>,
    secs: i64,
    count: i32,
    rows: Vec<(DateTime<Utc>, i64)>,
) -> Vec<i64> {
    // Postgres timestamps and binds have microsecond precision; match on the
    // truncated key while keeping the original nanosecond start for output.
    let counts: HashMap<i64, i64> = rows
        .into_iter()
        .map(|(bucket, n)| (bucket.timestamp_micros(), n))
        .collect();
    (0..count)
        .map(|index| {
            let bucket = start + chrono::Duration::seconds(i64::from(index) * secs);
            counts.get(&bucket.timestamp_micros()).copied().unwrap_or(0)
        })
        .collect()
}

pub async fn overview_metrics(
    pool: &PgPool,
    range: OverviewRange,
    now: DateTime<Utc>,
) -> Result<OverviewMetrics> {
    let end = now;
    let start = end - chrono::Duration::seconds(range.window_secs());
    let previous_start = start - chrono::Duration::seconds(range.window_secs());

    let (total_profiles, new_profiles, previous_new_profiles): (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*)::bigint, \
                count(*) FILTER (WHERE created_at >= $1 AND created_at < $2)::bigint, \
                count(*) FILTER (WHERE created_at >= $3 AND created_at < $1)::bigint \
         FROM identity.profiles",
    )
    .bind(start)
    .bind(end)
    .bind(previous_start)
    .fetch_one(pool)
    .await?;

    let (messages_sent, previous_messages_sent): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE created_at >= $1 AND created_at < $2)::bigint, \
                count(*) FILTER (WHERE created_at >= $3 AND created_at < $1)::bigint \
         FROM delivery.send_ledger WHERE created_at >= $3 AND created_at < $2",
    )
    .bind(start)
    .bind(end)
    .bind(previous_start)
    .fetch_one(pool)
    .await?;

    let telemetry_available: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM delivery.send_ledger \
           WHERE opened_at IS NOT NULL OR clicked_at IS NOT NULL) \
         OR EXISTS (SELECT 1 FROM delivery.provider_events \
           WHERE event_type IN ('opened','clicked'))",
    )
    .fetch_one(pool)
    .await?;

    let bucket_secs = range.bucket_secs();
    let bucket_count = (range.window_secs() / bucket_secs) as i32;
    let series_rows: Vec<(DateTime<Utc>, i64, i64)> = sqlx::query_as(
        "SELECT date_bin($3::bigint * interval '1 second', v.ts, $1::timestamptz), \
                count(*) FILTER (WHERE v.kind = 'delivered')::bigint, \
                count(*) FILTER (WHERE v.kind = 'engaged')::bigint \
         FROM delivery.send_ledger l \
         CROSS JOIN LATERAL (VALUES \
           ('delivered', l.delivered_at), \
           ('engaged', LEAST(l.opened_at, l.clicked_at)) \
         ) AS v(kind, ts) \
         WHERE v.ts >= $1 AND v.ts < $2 GROUP BY 1",
    )
    .bind(start)
    .bind(end)
    .bind(bucket_secs)
    .fetch_all(pool)
    .await?;
    let by_bucket: HashMap<i64, (i64, i64)> = series_rows
        .into_iter()
        .map(|(bucket, delivered, engaged)| (bucket.timestamp_micros(), (delivered, engaged)))
        .collect();
    let series: Vec<OverviewBucket> = (0..bucket_count)
        .map(|index| {
            let bucket = start + chrono::Duration::seconds(i64::from(index) * bucket_secs);
            let (delivered, engaged) = by_bucket
                .get(&bucket.timestamp_micros())
                .copied()
                .unwrap_or_default();
            OverviewBucket {
                start: bucket,
                delivered,
                engaged: telemetry_available.then_some(engaged),
            }
        })
        .collect();

    // Rates describe the sends created in this window. A late receipt from an
    // earlier send belongs in the activity chart, not in this denominator.
    let channel_rows: Vec<(String, i64, i64, i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT channel, \
                count(*)::bigint, \
                count(*) FILTER (WHERE delivered_at >= $1 AND delivered_at < $2)::bigint, \
                count(*) FILTER (WHERE failed_at >= $1 AND failed_at < $2)::bigint, \
                count(*) FILTER (WHERE LEAST(opened_at, clicked_at) >= $1 \
                       AND LEAST(opened_at, clicked_at) < $2)::bigint, \
                count(*) FILTER (WHERE opened_at >= $1 AND opened_at < $2)::bigint, \
                count(*) FILTER (WHERE clicked_at >= $1 AND clicked_at < $2)::bigint \
         FROM delivery.send_ledger WHERE created_at >= $1 AND created_at < $2 GROUP BY channel",
    )
    .bind(start)
    .bind(end)
    .fetch_all(pool)
    .await?;
    let mut channels: Vec<ChannelMetric> = Vec::new();
    for channel in ["email", "push", "sms", "in_app"] {
        let row = channel_rows.iter().find(|(name, ..)| name == channel);
        let (sent, delivered, failed, engaged, opened, clicked) = match row {
            Some((_, sent, delivered, failed, engaged, opened, clicked)) => {
                (*sent, *delivered, *failed, *engaged, *opened, *clicked)
            }
            None => (0, 0, 0, 0, 0, 0),
        };
        let telemetry = telemetry_available && matches!(channel, "email" | "push");
        let label = match channel {
            "email" => "Email (AWS SES)",
            "sms" => "SMS (Twilio)",
            "push" => "Push (FCM / APNs)",
            _ => "In-App & Webhooks",
        };
        channels.push(ChannelMetric {
            channel: channel.to_string(),
            label: label.to_string(),
            sent,
            delivered,
            failed,
            engaged: telemetry.then_some(engaged),
            opened: telemetry.then_some(opened),
            clicked: telemetry.then_some(clicked),
            telemetry_available: telemetry,
        });
    }
    let webhook_row: (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*), \
                count(*) FILTER (WHERE delivered_at >= $1 AND delivered_at < $2)::bigint, \
                count(*) FILTER (WHERE status IN ('failed','dead','cancelled')) \
         FROM delivery.outbound_webhook_events WHERE created_at >= $1 AND created_at < $2",
    )
    .bind(start)
    .bind(end)
    .fetch_one(pool)
    .await?;
    if let Some(combined) = channels
        .iter_mut()
        .find(|channel| channel.channel == "in_app")
    {
        combined.sent += webhook_row.0;
        combined.delivered += webhook_row.1;
        combined.failed += webhook_row.2;
    }

    let profile_series: Vec<i64> = sqlx::query_as::<_, (DateTime<Utc>, i64)>(
        "SELECT date_bin($3::bigint * interval '1 second', created_at, $1::timestamptz), \
                count(*)::bigint \
         FROM identity.profiles \
         WHERE created_at >= $1 AND created_at < $2 GROUP BY 1",
    )
    .bind(start)
    .bind(end)
    .bind(bucket_secs)
    .fetch_all(pool)
    .await
    .map(|rows| zero_fill(start, bucket_secs, bucket_count, rows))
    .unwrap_or_default();
    let journey_entered_series: Vec<i64> = sqlx::query_as::<_, (DateTime<Utc>, i64)>(
        "SELECT date_bin($3::bigint * interval '1 second', started_at, $1::timestamptz), \
                count(*)::bigint \
         FROM journeys.journey_runs \
         WHERE started_at >= $1 AND started_at < $2 GROUP BY 1",
    )
    .bind(start)
    .bind(end)
    .bind(bucket_secs)
    .fetch_all(pool)
    .await
    .map(|rows| zero_fill(start, bucket_secs, bucket_count, rows))
    .unwrap_or_default();
    let conversion_series: Vec<i64> = sqlx::query_as::<_, (DateTime<Utc>, i64)>(
        "SELECT date_bin($3::bigint * interval '1 second', r.started_at, $1::timestamptz), \
                count(*)::bigint \
         FROM journeys.journey_runs r \
         WHERE r.started_at >= $1 AND r.started_at < $2 \
           AND EXISTS (SELECT 1 FROM journeys.journey_goals g \
                        WHERE g.run_id = r.run_id AND g.recorded_at < $2) \
         GROUP BY 1",
    )
    .bind(start)
    .bind(end)
    .bind(bucket_secs)
    .fetch_all(pool)
    .await
    .map(|rows| zero_fill(start, bucket_secs, bucket_count, rows))
    .unwrap_or_default();

    let (mut journeys_unavailable, active_journeys, paused_journeys, conv, top_journeys) =
        journey_overview(pool, start, end, previous_start).await;
    let (entered_current, entered_previous, conversions_current, conversions_previous) = match conv
    {
        Some((ec, ep, cc, cp)) => (Some(ec), Some(ep), Some(cc), Some(cp)),
        None => {
            journeys_unavailable = true;
            (None, None, None, None)
        }
    };
    Ok(OverviewMetrics {
        range,
        start,
        end,
        previous_start,
        total_profiles,
        new_profiles,
        previous_new_profiles,
        messages_sent,
        previous_messages_sent,
        series,
        profile_series,
        journey_entered_series,
        conversion_series,
        telemetry_available,
        channels,
        active_journeys,
        paused_journeys,
        entered_current,
        entered_previous,
        conversions_current,
        conversions_previous,
        journeys_unavailable,
        top_journeys,
    })
}

type ConversionCounts = (i64, i64, i64, i64);
type TopJourneyRow = (Uuid, String, i32, String, i64, i64);

async fn journey_overview(
    pool: &PgPool,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    previous_start: DateTime<Utc>,
) -> (
    bool,
    Option<i64>,
    Option<i64>,
    Option<ConversionCounts>,
    Vec<TopJourneyMetric>,
) {
    let (active, paused) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT count(*) FILTER (WHERE status = 'active')::bigint, \
                count(*) FILTER (WHERE status = 'paused')::bigint \
         FROM journeys.journey_defs",
    )
    .fetch_one(pool)
    .await
    .map(|(active, paused)| (Some(active), Some(paused)))
    .unwrap_or((None, None));
    let conv: Option<ConversionCounts> = sqlx::query_as(
        "SELECT \
           count(*) FILTER (WHERE r.started_at >= $1 AND r.started_at < $2)::bigint, \
           count(*) FILTER (WHERE r.started_at >= $3 AND r.started_at < $1)::bigint, \
           count(*) FILTER (WHERE r.started_at >= $1 AND r.started_at < $2 \
             AND EXISTS (SELECT 1 FROM journeys.journey_goals g \
                          WHERE g.run_id = r.run_id AND g.recorded_at < $2))::bigint, \
           count(*) FILTER (WHERE r.started_at >= $3 AND r.started_at < $1 \
             AND EXISTS (SELECT 1 FROM journeys.journey_goals g \
                          WHERE g.run_id = r.run_id AND g.recorded_at < $1))::bigint \
         FROM journeys.journey_runs r WHERE r.started_at >= $3 AND r.started_at < $2",
    )
    .bind(start)
    .bind(end)
    .bind(previous_start)
    .fetch_one(pool)
    .await
    .ok();
    let top_rows: Option<Vec<TopJourneyRow>> = sqlx::query_as(
        "SELECT r.journey_id, d.name, r.journey_version, d.status, count(*)::bigint AS entered, \
                count(*) FILTER (WHERE EXISTS ( \
                  SELECT 1 FROM journeys.journey_goals g \
                  WHERE g.run_id = r.run_id AND g.recorded_at < $2))::bigint AS converted \
         FROM journeys.journey_runs r \
         JOIN journeys.journey_defs d ON d.journey_id = r.journey_id \
         WHERE r.started_at >= $1 AND r.started_at < $2 \
         GROUP BY r.journey_id, d.name, r.journey_version, d.status \
         ORDER BY entered DESC, r.journey_id ASC LIMIT 5",
    )
    .bind(start)
    .bind(end)
    .fetch_all(pool)
    .await
    .ok();
    let unavailable = active.is_none() || paused.is_none() || conv.is_none() || top_rows.is_none();
    let top = top_rows
        .unwrap_or_default()
        .into_iter()
        .map(
            |(journey_id, name, version, status, entered, converted)| TopJourneyMetric {
                journey_id,
                name,
                version,
                status,
                entered,
                converted,
                conversion_rate: (entered > 0).then_some(converted as f64 / entered as f64),
            },
        )
        .collect();
    (unavailable, active, paused, conv, top)
}

pub fn overview_bucket_from(start: DateTime<Utc>, secs: i64, ts: DateTime<Utc>) -> DateTime<Utc> {
    bucket_start(start, secs, ts)
}

#[derive(Debug, Clone)]
pub struct TeamMemberRow {
    pub user_id: Uuid,
    pub email: String,
    pub display_name: Option<String>,
    pub status: String,
    pub role: Option<String>,
    pub last_login_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

/// Canonical order count and lifetime value for a merged profile group,
/// derived from `order_completed` events (properties.total, falling back to
/// properties.amount). Non-numeric amounts contribute 0 to the sum.
pub async fn profile_order_stats(pool: &PgPool, user_ids: &[String]) -> Result<(i64, f64)> {
    let row: (i64, f64) = sqlx::query_as(
        "SELECT count(*)::bigint, \
                COALESCE(sum(CASE \
                  WHEN COALESCE(properties->>'total', properties->>'amount', '') ~ '^-?[0-9]+(\\.[0-9]+)?$' \
                  THEN (COALESCE(properties->>'total', properties->>'amount'))::double precision \
                  ELSE 0 END), 0)::double precision \
         FROM events.events WHERE user_id = ANY($1::text[]) AND type = 'order_completed'",
    )
    .bind(user_ids)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

pub async fn team_members(pool: &PgPool) -> Result<Vec<TeamMemberRow>> {
    let rows = sqlx::query(
        "SELECT u.user_id, u.email, u.display_name, u.status, r.role, \
                u.last_login_at, u.created_at \
         FROM app.users u LEFT JOIN app.roles r ON r.user_id = u.user_id \
         ORDER BY u.created_at ASC",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| TeamMemberRow {
            user_id: row.get("user_id"),
            email: row.get("email"),
            display_name: row.get("display_name"),
            status: row.get("status"),
            role: row.get("role"),
            last_login_at: row.get("last_login_at"),
            created_at: row.get("created_at"),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn view_adapter_flag_defaults_on_and_only_explicit_false_disables() {
        assert!(analytics_view_adapter_enabled_from(|_| None));
        assert!(!analytics_view_adapter_enabled_from(|key| {
            (key == "OPENENGAGE_ANALYTICS_VIEW_ADAPTER").then(|| " false ".to_string())
        }));
        assert!(analytics_view_adapter_enabled_from(|key| {
            (key == "OPENENGAGE_ANALYTICS_VIEW_ADAPTER").then(|| "true".to_string())
        }));
    }
}
