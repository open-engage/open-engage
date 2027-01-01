use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct SegmentRun {
    pub run_id: Uuid,
    pub segment_id: Uuid,
    pub run_type: String,
    pub status: String,
    pub rule_version: i32,
    pub users_evaluated: i32,
    pub members_added: i32,
    pub members_removed: i32,
    pub member_count: Option<i64>,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Segment {
    pub segment_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub kind: String,
    pub rule: Option<Value>,
    pub rule_version: i32,
    pub mode: String,
    pub planner_mode: String,
    pub expiry_mode: String,
    pub freshness_slo_secs: i64,
    pub status: String,
    pub membership_origin: String,
    pub membership_status: String,
    pub captured_at: Option<DateTime<Utc>>,
    pub membership_error: Option<String>,
    pub member_count: i64,
    pub evaluated_at: Option<DateTime<Utc>>,
    pub reconciled_at: Option<DateTime<Utc>>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub snapshot_of: Option<Uuid>,
    pub snapshot_rule_version: Option<i32>,
    pub member_count_exact: bool,
    pub last_run: Option<SegmentRun>,
}

impl Segment {
    /// Public activation/readiness contract shared by API, dashboard and
    /// downstream consumers. Pending or failed membership is never ready.
    pub fn is_ready(&self) -> bool {
        self.membership_status == "ready" && self.member_count_exact
    }
}

#[derive(Debug, Clone)]
pub struct Membership {
    pub segment_id: Uuid,
    pub user_id: String,
    pub rule_version: i32,
    pub source: String,
    pub matched_at: DateTime<Utc>,
    pub evaluated_at: DateTime<Utc>,
    pub attributes: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct DirtyUser {
    pub user_id: String,
    pub segment_ids: Vec<Uuid>,
    pub reason: String,
    pub attempts: i32,
}

#[derive(Debug, Clone)]
pub struct ExportJob {
    pub export_id: Uuid,
    pub kind: String,
    pub status: String,
    pub params: Value,
    pub row_count: Option<i64>,
    pub file_path: Option<String>,
    pub file_bytes: Option<i64>,
    pub content_type: String,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Job {
    pub job_id: Uuid,
    pub kind: String,
    pub payload: Value,
    pub dedupe_key: Option<String>,
    pub attempt: i32,
    pub max_attempts: i32,
}
