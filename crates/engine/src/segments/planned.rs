use open_engage_domain::{LogicalPlan, PlanError, PlanStats, Planner, RuleAst, RuleCompiler};
use serde_json::Value;

use crate::{EngineError, Result};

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

pub(crate) fn map_plan_error(error: PlanError) -> EngineError {
    let message = format!("{}: {error}", error.code());
    match error {
        PlanError::InvalidRule(_) => EngineError::InvalidInput(message),
        PlanError::UnsupportedStrategy(_) => EngineError::Internal(message),
    }
}

pub(crate) fn logical_plan_for_rule(rule: &Value) -> Result<LogicalPlan> {
    let ast: RuleAst = serde_json::from_value(rule.clone())
        .map_err(|error| map_plan_error(PlanError::InvalidRule(error.to_string())))?;
    let logical = RuleCompiler::compile(&ast);
    let physical = Planner::physical_plan(&logical, &PlanStats::pg_sql(0));
    physical.ensure_executable().map_err(map_plan_error)?;
    Ok(logical)
}
