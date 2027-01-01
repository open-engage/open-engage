//! REL-001 fault-injection harness: deterministic fault points, injector,
//! invariant checks and JSON-serializable scenario reports.
//!
//! Production builds never enable these hooks; tests arm explicit points on a
//! local injector instance. Fault primitives are bounded and disposable-DB
//! oriented (`TestDb`).

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::{Deserialize, Serialize};

/// Named transition points used by failure-model scenarios (F-01..F-20).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FaultPoint {
    BeforeCommit,
    AfterCommitBeforeAck,
    ManifestCommit,
    ProviderAcceptBeforeDbWrite,
    LeaseClaimedBeforeWork,
    LeaseExpiredMidWork,
    SagaStepMidway,
    CompactionSealMidway,
    MigrationMidway,
    BlockBytesCorrupted,
    StreamTruncated,
    DbConnectionTerminated,
    DiskHeadroomExhausted,
    WorkerHeartbeatMissed,
}

impl FaultPoint {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeCommit => "before_commit",
            Self::AfterCommitBeforeAck => "after_commit_before_ack",
            Self::ManifestCommit => "manifest_commit",
            Self::ProviderAcceptBeforeDbWrite => "provider_accept_before_db_write",
            Self::LeaseClaimedBeforeWork => "lease_claimed_before_work",
            Self::LeaseExpiredMidWork => "lease_expired_mid_work",
            Self::SagaStepMidway => "saga_step_midway",
            Self::CompactionSealMidway => "compaction_seal_midway",
            Self::MigrationMidway => "migration_midway",
            Self::BlockBytesCorrupted => "block_bytes_corrupted",
            Self::StreamTruncated => "stream_truncated",
            Self::DbConnectionTerminated => "db_connection_terminated",
            Self::DiskHeadroomExhausted => "disk_headroom_exhausted",
            Self::WorkerHeartbeatMissed => "worker_heartbeat_missed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultAction {
    Crash,
    IoError,
    AmbiguousOutcome,
    Truncate,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("injected fault {action:?} at {point:?}")]
pub struct InjectedFault {
    pub point: FaultPoint,
    pub action: FaultAction,
}

/// Local fault injector. `check` consumes an armed point (one-shot) and
/// returns `Err` for the simulated fault; unarmed points are no-ops.
#[derive(Debug, Clone, Default)]
pub struct FaultInjector {
    armed: Arc<Mutex<HashSet<FaultPoint>>>,
    triggered: Arc<AtomicU64>,
}

impl FaultInjector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn arm(&self, point: FaultPoint) -> &Self {
        self.armed.lock().unwrap_or_else(|p| p.into_inner()).insert(point);
        self
    }

    pub fn disarm(&self, point: FaultPoint) -> &Self {
        self.armed.lock().unwrap_or_else(|p| p.into_inner()).remove(&point);
        self
    }

    pub fn is_armed(&self, point: FaultPoint) -> bool {
        self.armed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&point)
    }

    pub fn check(&self, point: FaultPoint, action: FaultAction) -> Result<(), InjectedFault> {
        let removed = self
            .armed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&point);
        if removed {
            self.triggered.fetch_add(1, Ordering::Relaxed);
            Err(InjectedFault { point, action })
        } else {
            Ok(())
        }
    }

    /// Non-consuming check for loops that observe a fault and abort.
    pub fn peek(&self, point: FaultPoint, action: FaultAction) -> Result<(), InjectedFault> {
        if self.is_armed(point) {
            self.triggered.fetch_add(1, Ordering::Relaxed);
            Err(InjectedFault { point, action })
        } else {
            Ok(())
        }
    }

    pub fn triggered(&self) -> u64 {
        self.triggered.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvariantCheck {
    pub invariant: String,
    pub passed: bool,
    pub evidence: String,
}

impl InvariantCheck {
    pub fn new(invariant: impl Into<String>, passed: bool, evidence: impl Into<String>) -> Self {
        Self {
            invariant: invariant.into(),
            passed,
            evidence: evidence.into(),
        }
    }
}

/// Machine-readable scenario report (REL-001 result schema).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultScenarioReport {
    pub scenario_id: String,
    pub failure_model_row: String,
    pub fault_point: String,
    pub invariants_checked: Vec<InvariantCheck>,
    pub passed: bool,
    pub metrics_evidence: Vec<String>,
    pub duration_ms: u64,
    pub ci_subset: bool,
}

impl FaultScenarioReport {
    pub fn evaluate(
        scenario_id: impl Into<String>,
        failure_model_row: impl Into<String>,
        fault_point: FaultPoint,
        invocations: Vec<InvariantCheck>,
        metrics_evidence: Vec<String>,
        started: Instant,
        ci_subset: bool,
    ) -> Self {
        let passed = invocations.iter().all(|check| check.passed);
        Self {
            scenario_id: scenario_id.into(),
            failure_model_row: failure_model_row.into(),
            fault_point: fault_point.as_str().to_string(),
            invariants_checked: invocations,
            passed,
            metrics_evidence,
            duration_ms: started.elapsed().as_millis() as u64,
            ci_subset,
        }
    }
}

/// Terminate all other backends on the test database (F-02/F-03 simulation).
pub async fn terminate_test_backends(pool: &sqlx::PgPool) -> Result<u64, sqlx::Error> {
    let rows: Vec<(bool,)> = sqlx::query_as(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
          WHERE datname = current_database() AND pid <> pg_backend_pid()",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().filter(|(ok,)| *ok).count() as u64)
}

/// Verify the audit hash chain shape helper used by tamper tests.
pub fn audit_chain_digest_placeholder(sequence: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(sequence))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn injector_arms_one_shot_and_reports_trigger() {
        let injector = FaultInjector::new();
        injector.arm(FaultPoint::AfterCommitBeforeAck);
        assert!(injector.is_armed(FaultPoint::AfterCommitBeforeAck));
        let fault = injector
            .check(FaultPoint::AfterCommitBeforeAck, FaultAction::Crash)
            .unwrap_err();
        assert_eq!(fault.point, FaultPoint::AfterCommitBeforeAck);
        assert_eq!(injector.triggered(), 1);
        assert!(!injector.is_armed(FaultPoint::AfterCommitBeforeAck));
        assert!(injector
            .check(FaultPoint::AfterCommitBeforeAck, FaultAction::Crash)
            .is_ok());
    }

    #[test]
    fn scenario_report_fails_when_any_invariant_fails() {
        let report = FaultScenarioReport::evaluate(
            "F-01-commit",
            "F-01",
            FaultPoint::AfterCommitBeforeAck,
            vec![
                InvariantCheck::new("INV-D1", true, "row committed once"),
                InvariantCheck::new("INV-R4", false, "missing error metric"),
            ],
            vec!["metric=errors_total".to_string()],
            Instant::now(),
            true,
        );
        assert!(!report.passed);
        assert_eq!(report.failure_model_row, "F-01");
    }
}
