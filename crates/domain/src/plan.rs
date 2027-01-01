//! Explicit segmentation plan contracts and deterministic strategy selection.
//!
//! The rule AST is compiled once into a logical plan; the planner chooses a
//! physical strategy per node from the supplied statistics. PostgreSQL and
//! columnar scan strategies are executable; projection and bitmap remain
//! explicit hooks gated on later experiments/cutover.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::rule::{AttributeOp, ConsentChannel, ConsentStatus, EventCountOp, FilterOp, RuleAst};

/// Maximum event window that still counts as the hot event log (90 days).
pub const HOT_LOG_WINDOW_SECS: i64 = 90 * 86_400;
/// Above this candidate estimate a bounded PostgreSQL event scan is not chosen.
pub const BOUNDED_CANDIDATE_LIMIT: u64 = 50_000;
/// Minimum candidate estimate before the optional bitmap hook can be chosen.
pub const BITMAP_MIN_CANDIDATES: u64 = 10_000;

/// One same-occurrence property filter in a logical event predicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventFilter {
    pub property: String,
    pub op: FilterOp,
    pub value: Value,
}

/// One qualified event aggregate in the logical plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventPredicate {
    pub event: String,
    pub window_secs: i64,
    pub filters: Vec<EventFilter>,
}

/// Logical plan tree. Shape is intentionally explicit and serializable for
/// explain output; clauses preserve first-seen/child order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalPlan {
    ScanProfiles,
    AttributeFilter {
        path: String,
        op: AttributeOp,
        value: Value,
    },
    ConsentFilter {
        channel: String,
        purpose: String,
        status: String,
    },
    EventCount {
        predicate: EventPredicate,
        window_secs: i64,
        op: EventCountOp,
        count: u64,
    },
    And(Vec<LogicalPlan>),
    Or(Vec<LogicalPlan>),
    Not(Box<LogicalPlan>),
}

impl LogicalPlan {
    pub fn kind(&self) -> &'static str {
        match self {
            LogicalPlan::ScanProfiles => "scan_profiles",
            LogicalPlan::AttributeFilter { .. } => "attribute_filter",
            LogicalPlan::ConsentFilter { .. } => "consent_filter",
            LogicalPlan::EventCount { .. } => "event_count",
            LogicalPlan::And(_) => "and",
            LogicalPlan::Or(_) => "or",
            LogicalPlan::Not(_) => "not",
        }
    }
}

/// Physical execution strategy chosen per logical node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhysicalStrategy {
    PgSql,
    ColumnarScan,
    Bitmap,
    Projection,
}

impl PhysicalStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            PhysicalStrategy::PgSql => "pg_sql",
            PhysicalStrategy::ColumnarScan => "columnar_scan",
            PhysicalStrategy::Bitmap => "bitmap",
            PhysicalStrategy::Projection => "projection",
        }
    }
}

impl std::fmt::Display for PhysicalStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Planner inputs. `PlanStats::pg_sql` is the conservative production profile
/// (hot log only, no columnar/projection/bitmap acceleration).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStats {
    pub candidate_estimate: u64,
    pub hot_log_window_secs: i64,
    pub columnar_available: bool,
    pub projection_available: bool,
    pub projection_fresh: bool,
    pub bitmap_available: bool,
}

impl PlanStats {
    pub fn pg_sql(candidate_estimate: u64) -> Self {
        Self {
            candidate_estimate,
            hot_log_window_secs: HOT_LOG_WINDOW_SECS,
            columnar_available: false,
            projection_available: false,
            projection_fresh: false,
            bitmap_available: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedStep {
    pub node: String,
    pub strategy: PhysicalStrategy,
    pub reason: String,
    pub fallback_from: Option<PhysicalStrategy>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PhysicalPlan {
    pub logical: LogicalPlan,
    pub strategy: PhysicalStrategy,
    pub steps: Vec<PlannedStep>,
    pub estimated_rows: Option<u64>,
}

impl PhysicalPlan {
    /// Guard production execution: steps must use an implemented execution
    /// strategy (PostgreSQL or columnar scan). Optional acceleration hooks
    /// (bitmap/projection) never run silently.
    pub fn ensure_executable(&self) -> Result<(), PlanError> {
        if self.steps.is_empty() {
            return Err(PlanError::InvalidRule(
                "physical plan has no steps".to_string(),
            ));
        }
        for step in &self.steps {
            if !matches!(
                step.strategy,
                PhysicalStrategy::PgSql | PhysicalStrategy::ColumnarScan
            ) {
                return Err(PlanError::UnsupportedStrategy(step.strategy));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    #[error("invalid rule: {0}")]
    InvalidRule(String),
    #[error("unsupported physical strategy: {0}")]
    UnsupportedStrategy(PhysicalStrategy),
}

impl PlanError {
    pub const fn code(&self) -> &'static str {
        match self {
            PlanError::InvalidRule(_) => "segment_plan.invalid_rule",
            PlanError::UnsupportedStrategy(_) => "segment_plan.unsupported_strategy",
        }
    }
}

/// AST → logical plan compiler. `RuleAst` is already validated on
/// deserialization, so compilation preserves every leaf and group order.
pub struct RuleCompiler;

impl RuleCompiler {
    pub fn compile(rule: &RuleAst) -> LogicalPlan {
        match rule {
            RuleAst::Attribute {
                attribute,
                op,
                value,
            } => LogicalPlan::AttributeFilter {
                path: attribute.as_str().to_string(),
                op: *op,
                value: value.clone(),
            },
            RuleAst::Event {
                event,
                window,
                op,
                count,
                filters,
            } => {
                let window_secs = window.as_secs();
                LogicalPlan::EventCount {
                    predicate: EventPredicate {
                        event: event.as_str().to_string(),
                        window_secs,
                        filters: filters
                            .iter()
                            .flatten()
                            .map(|filter| EventFilter {
                                property: filter.property.as_str().to_string(),
                                op: filter.op,
                                value: filter.value.clone(),
                            })
                            .collect(),
                    },
                    window_secs,
                    op: *op,
                    count: *count,
                }
            }
            RuleAst::Consent {
                channel,
                purpose,
                status,
            } => LogicalPlan::ConsentFilter {
                channel: consent_channel_str(*channel).to_string(),
                purpose: purpose.as_str().to_string(),
                status: consent_status_str(*status).to_string(),
            },
            RuleAst::And { children } => {
                LogicalPlan::And(children.iter().map(RuleCompiler::compile).collect())
            }
            RuleAst::Or { children } => {
                LogicalPlan::Or(children.iter().map(RuleCompiler::compile).collect())
            }
            RuleAst::Not { child } => {
                LogicalPlan::Not(Box::new(RuleCompiler::compile(child.as_ref())))
            }
        }
    }
}

fn consent_channel_str(channel: ConsentChannel) -> &'static str {
    match channel {
        ConsentChannel::Email => "email",
        ConsentChannel::Sms => "sms",
        ConsentChannel::Push => "push",
        ConsentChannel::InApp => "in_app",
        ConsentChannel::Webhook => "webhook",
    }
}

fn consent_status_str(status: ConsentStatus) -> &'static str {
    match status {
        ConsentStatus::Granted => "granted",
        ConsentStatus::Denied => "denied",
        ConsentStatus::Revoked => "revoked",
    }
}

/// Deterministic strategy selection per predicate/candidate statistics.
pub struct Planner;

impl Planner {
    pub fn physical_plan(plan: &LogicalPlan, stats: &PlanStats) -> PhysicalPlan {
        let mut steps = Vec::new();
        let strategy = plan_node(plan, stats, &mut steps);
        PhysicalPlan {
            logical: plan.clone(),
            strategy,
            steps,
            estimated_rows: (stats.candidate_estimate > 0).then_some(stats.candidate_estimate),
        }
    }
}

fn plan_node(
    node: &LogicalPlan,
    stats: &PlanStats,
    steps: &mut Vec<PlannedStep>,
) -> PhysicalStrategy {
    let (strategy, reason, fallback_from) = select_strategy(node, stats);
    steps.push(PlannedStep {
        node: node.kind().to_string(),
        strategy,
        reason: reason.to_string(),
        fallback_from,
    });
    match node {
        LogicalPlan::And(children) | LogicalPlan::Or(children) => {
            for child in children {
                plan_node(child, stats, steps);
            }
        }
        LogicalPlan::Not(child) => {
            plan_node(child, stats, steps);
        }
        _ => {}
    }
    strategy
}

fn select_strategy(
    node: &LogicalPlan,
    stats: &PlanStats,
) -> (PhysicalStrategy, &'static str, Option<PhysicalStrategy>) {
    match node {
        LogicalPlan::ScanProfiles => (PhysicalStrategy::PgSql, "scan_profiles_pg_sql", None),
        LogicalPlan::AttributeFilter { .. } => (
            PhysicalStrategy::PgSql,
            "attribute_current_state_pg_sql",
            None,
        ),
        LogicalPlan::ConsentFilter { .. } => (
            PhysicalStrategy::PgSql,
            "consent_current_state_pg_sql",
            None,
        ),
        LogicalPlan::EventCount { window_secs, .. } => select_event_strategy(*window_secs, stats),
        LogicalPlan::And(_) | LogicalPlan::Or(_) | LogicalPlan::Not(_) => {
            if stats.bitmap_available && stats.candidate_estimate >= BITMAP_MIN_CANDIDATES {
                (PhysicalStrategy::Bitmap, "boolean_bitmap", None)
            } else {
                (PhysicalStrategy::PgSql, "boolean_pg_sql", None)
            }
        }
    }
}

fn select_event_strategy(
    window_secs: i64,
    stats: &PlanStats,
) -> (PhysicalStrategy, &'static str, Option<PhysicalStrategy>) {
    if stats.projection_available && stats.projection_fresh {
        return (PhysicalStrategy::Projection, "event_projection_fresh", None);
    }
    if window_secs <= stats.hot_log_window_secs
        && stats.candidate_estimate <= BOUNDED_CANDIDATE_LIMIT
    {
        return (
            PhysicalStrategy::PgSql,
            "event_hot_log_bounded_pg_sql",
            None,
        );
    }
    if stats.columnar_available {
        return (
            PhysicalStrategy::ColumnarScan,
            "event_historical_columnar_scan",
            None,
        );
    }
    (
        PhysicalStrategy::PgSql,
        "event_pg_sql_fallback",
        Some(PhysicalStrategy::ColumnarScan),
    )
}
