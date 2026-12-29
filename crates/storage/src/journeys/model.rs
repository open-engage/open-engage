use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct Journey {
    pub journey_id: Uuid,
    pub name: String,
    pub status: String,
    pub version: i32,
    pub active_version: Option<i32>,
    pub reentry_policy: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub definition: Value,
}

#[derive(Debug, Clone)]
pub struct WaitingOn {
    pub node_id: String,
    pub wait_type: String,
    pub event_type: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct JourneyRun {
    pub run_id: Uuid,
    pub journey_id: Uuid,
    pub journey_version: i32,
    pub user_id: String,
    pub entry_epoch: i32,
    pub status: String,
    pub current_node_id: Option<String>,
    pub context: Value,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub end_reason: Option<String>,
    pub updated_at: DateTime<Utc>,
    pub waiting_on: Option<WaitingOn>,
    pub goal_name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Waiter {
    pub run_id: Uuid,
    pub node_id: String,
    pub journey_id: Uuid,
    pub user_id: String,
    pub wait_type: String,
    pub event_type: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct Signal {
    pub signal_id: Uuid,
    pub signal_type: String,
    pub dedupe_key: String,
    pub event_id: Option<Uuid>,
    pub event_type: Option<String>,
    pub user_id: String,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
}
