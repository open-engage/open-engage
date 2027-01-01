use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use open_engage_domain::{
    LogicalPlan, PhysicalPlan, PhysicalStrategy, PlanError, PlanStats, Planner, RuleAst,
    RuleCompiler,
};
use open_engage_storage::segments as store;
use serde_json::Value;

use crate::{EngineError, Result};

const PLAN_STRATEGIES: [PhysicalStrategy; 4] = [
    PhysicalStrategy::PgSql,
    PhysicalStrategy::ColumnarScan,
    PhysicalStrategy::Bitmap,
    PhysicalStrategy::Projection,
];

static PLAN_STRATEGY_COUNTERS: [AtomicU64; 4] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

fn strategy_index(strategy: PhysicalStrategy) -> usize {
    match strategy {
        PhysicalStrategy::PgSql => 0,
        PhysicalStrategy::ColumnarScan => 1,
        PhysicalStrategy::Bitmap => 2,
        PhysicalStrategy::Projection => 3,
    }
}

fn record_plan_strategy(strategy: PhysicalStrategy) {
    PLAN_STRATEGY_COUNTERS[strategy_index(strategy)].fetch_add(1, Ordering::Relaxed);
}

pub fn plan_strategy_counts() -> BTreeMap<&'static str, u64> {
    PLAN_STRATEGIES
        .into_iter()
        .map(|strategy| {
            let count = PLAN_STRATEGY_COUNTERS[strategy_index(strategy)].load(Ordering::Relaxed);
            (strategy.as_str(), count)
        })
        .collect()
}

/// Evaluator selected for segment evaluation. Default is the legacy path;
/// the planned path is opt-in and never silently changes defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvaluatorMode {
    Legacy,
    Planned,
}

pub fn evaluator_mode() -> EvaluatorMode {
    evaluator_mode_from(|key| std::env::var(key).ok())
}

pub fn evaluator_mode_from(get: impl Fn(&str) -> Option<String>) -> EvaluatorMode {
    let planned = get("OPENENGAGE_SEGMENT_PLANNER").is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    });
    if planned {
        EvaluatorMode::Planned
    } else {
        EvaluatorMode::Legacy
    }
}

pub fn resolve_evaluator_mode(planner_mode: &str, default: EvaluatorMode) -> Result<EvaluatorMode> {
    match planner_mode {
        "inherit" => Ok(default),
        "legacy" => Ok(EvaluatorMode::Legacy),
        "planned" => Ok(EvaluatorMode::Planned),
        _ => Err(EngineError::InvalidInput(
            "segment_planner_mode.invalid: planner_mode must be inherit, legacy or planned".into(),
        )),
    }
}

pub fn evaluator_mode_for_segment(
    segment: &store::Segment,
    default: EvaluatorMode,
) -> Result<EvaluatorMode> {
    resolve_evaluator_mode(&segment.planner_mode, default)
}

pub(crate) fn map_plan_error(error: PlanError) -> EngineError {
    let message = format!("{}: {error}", error.code());
    match error {
        PlanError::InvalidRule(_) => EngineError::InvalidInput(message),
        PlanError::UnsupportedStrategy(_) => EngineError::Internal(message),
    }
}

/// Legacy raw evaluation treats an explicit `filters: null` on an event rule
/// node as no filters and a missing attribute `value` as null. Normalize only
/// that event-node field for engine compilation; never rewrite attribute
/// literals or payloads, and leave the frozen AST contract and HTTP validation
/// strict.
fn normalize_planned_compat(rule: &Value) -> Value {
    let Value::Object(map) = rule else {
        return rule.clone();
    };
    let mut out = map.clone();
    match out.get("type").and_then(Value::as_str) {
        Some("event") => {
            if out.get("filters").is_some_and(Value::is_null) {
                out.remove("filters");
            }
        }
        Some("and" | "or") => {
            let children = match out.get("children") {
                Some(Value::Array(items)) => Some(
                    items
                        .iter()
                        .map(normalize_planned_compat)
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            };
            if let Some(children) = children {
                out.insert("children".to_string(), Value::Array(children));
            }
        }
        Some("not") => {
            let child = out.get("child").map(normalize_planned_compat);
            if let Some(child) = child {
                out.insert("child".to_string(), child);
            }
        }
        _ => {}
    }
    Value::Object(out)
}

fn compile_rule_ast(rule: &Value) -> Result<RuleAst> {
    let normalized = normalize_planned_compat(rule);
    serde_json::from_value(normalized)
        .map_err(|error| map_plan_error(PlanError::InvalidRule(error.to_string())))
}

/// Explain a rule with the conservative production statistics. Pure: no
/// execution, logging or production counter increments.
pub fn explain_rule(rule: &Value) -> Result<PhysicalPlan> {
    explain_rule_with_stats(rule, &PlanStats::pg_sql(0))
}

/// Explain a rule against explicit planner statistics so optional strategy
/// hooks can be inspected without executing them.
pub fn explain_rule_with_stats(rule: &Value, stats: &PlanStats) -> Result<PhysicalPlan> {
    let ast = compile_rule_ast(rule)?;
    let logical = RuleCompiler::compile(&ast);
    Ok(Planner::physical_plan(&logical, stats))
}

pub(crate) fn logical_plan_for_rule(rule: &Value) -> Result<LogicalPlan> {
    let ast = compile_rule_ast(rule)?;
    let logical = RuleCompiler::compile(&ast);
    let physical = Planner::physical_plan(&logical, &PlanStats::pg_sql(0));
    physical.ensure_executable().map_err(map_plan_error)?;
    tracing::debug!(
        strategy = physical.strategy.as_str(),
        steps = ?physical.steps,
        "segment rule plan compiled"
    );
    for step in &physical.steps {
        record_plan_strategy(step.strategy);
    }
    Ok(logical)
}
