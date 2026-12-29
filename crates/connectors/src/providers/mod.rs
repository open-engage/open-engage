//! Third-party provider adapters, dispatched by provider id.

use serde_json::Value;

pub mod common;
pub mod ga4;
pub mod google_ads;
pub mod hubspot;
pub mod mailchimp;
pub mod meta;
pub mod oauth;
pub mod slack;
pub mod tiktok;

pub use common::{
    AudienceBatch, AudienceOp, BatchOutcome, EventBatch, EventItem, NotificationBatch,
    ProviderError, RecordBatch, RecordOp, TestOutcome, UserIdentifiers,
};

pub async fn test_connection_for(
    provider: &str,
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    match provider {
        "meta" => meta::test_connection(client, conn_config, credentials).await,
        "google_ads" => google_ads::test_connection(client, conn_config, credentials).await,
        "google_analytics" => ga4::test_connection(client, conn_config, credentials).await,
        "tiktok" => tiktok::test_connection(client, conn_config, credentials).await,
        "hubspot" => hubspot::test_connection(client, conn_config, credentials).await,
        "mailchimp" => mailchimp::test_connection(client, conn_config, credentials).await,
        "slack" => slack::test_connection(client, conn_config, credentials).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

pub async fn test_target_for(
    provider: &str,
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    match provider {
        "meta" => meta::test_target(client, target, conn_config, credentials).await,
        "google_ads" => google_ads::test_target(client, target, conn_config, credentials).await,
        "google_analytics" => ga4::test_target(client, target, conn_config, credentials).await,
        "tiktok" => tiktok::test_target(client, target, conn_config, credentials).await,
        "hubspot" => hubspot::test_target(client, target, conn_config, credentials).await,
        "mailchimp" => mailchimp::test_target(client, target, conn_config, credentials).await,
        "slack" => slack::test_target(client, target, conn_config, credentials).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

pub async fn send_audience_for(
    provider: &str,
    client: &reqwest::Client,
    batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    match provider {
        "meta" => meta::send_audience(client, batch).await,
        "google_ads" => google_ads::send_audience(client, batch).await,
        "google_analytics" => ga4::send_audience(client, batch).await,
        "tiktok" => tiktok::send_audience(client, batch).await,
        "hubspot" => hubspot::send_audience(client, batch).await,
        "mailchimp" => mailchimp::send_audience(client, batch).await,
        "slack" => slack::send_audience(client, batch).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

pub async fn send_events_for(
    provider: &str,
    client: &reqwest::Client,
    batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    match provider {
        "meta" => meta::send_events(client, batch).await,
        "google_ads" => google_ads::send_events(client, batch).await,
        "google_analytics" => ga4::send_events(client, batch).await,
        "tiktok" => tiktok::send_events(client, batch).await,
        "hubspot" => hubspot::send_events(client, batch).await,
        "mailchimp" => mailchimp::send_events(client, batch).await,
        "slack" => slack::send_events(client, batch).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

pub async fn send_records_for(
    provider: &str,
    client: &reqwest::Client,
    batch: &RecordBatch,
) -> Result<BatchOutcome, ProviderError> {
    match provider {
        "meta" => meta::send_records(client, batch).await,
        "google_ads" => google_ads::send_records(client, batch).await,
        "google_analytics" => ga4::send_records(client, batch).await,
        "tiktok" => tiktok::send_records(client, batch).await,
        "hubspot" => hubspot::send_records(client, batch).await,
        "mailchimp" => mailchimp::send_records(client, batch).await,
        "slack" => slack::send_records(client, batch).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}

pub async fn send_notification_for(
    provider: &str,
    client: &reqwest::Client,
    batch: &NotificationBatch,
) -> Result<BatchOutcome, ProviderError> {
    match provider {
        "meta" => meta::send_notification(client, batch).await,
        "google_ads" => google_ads::send_notification(client, batch).await,
        "google_analytics" => ga4::send_notification(client, batch).await,
        "tiktok" => tiktok::send_notification(client, batch).await,
        "hubspot" => hubspot::send_notification(client, batch).await,
        "mailchimp" => mailchimp::send_notification(client, batch).await,
        "slack" => slack::send_notification(client, batch).await,
        other => Err(ProviderError::Config(format!("unknown provider {other}"))),
    }
}
