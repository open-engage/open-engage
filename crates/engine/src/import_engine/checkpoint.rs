use serde_json::{Map, Value};
use std::collections::HashSet;
use uuid::Uuid;

use super::*;
use crate::identity::{self, IdentKind};

#[derive(Default)]
pub(super) struct RunState {
    pub(super) dry_failed: bool,
    pub(super) seen_created: HashSet<(String, String)>,
    pub(super) seen_event_ids: HashSet<Uuid>,
    /// Partition days already ensured during this run (the per-row DDL
    /// check is skipped; a rollback ends the run, dropping this state).
    pub(super) ensured_days: HashSet<String>,
}

pub(super) enum Prepared {
    Ok(Box<RowOutcome>),
    Err(RowErr),
}

pub(super) struct BatchItem {
    pub(super) prepared: Prepared,
    pub(super) vars: RowVars,
    pub(super) decoded: Option<DecodedRow>,
    pub(super) raw_lossy: Option<Vec<u8>>,
}

pub(super) enum FlushOutcome {
    Committed,
    Paused,
    FailJob(Value),
    DryPassedFalse,
}

pub(super) fn effective_on_error(m: &Mapping, e: &RowErr) -> String {
    e.on_error.clone().unwrap_or_else(|| m.global_on_error())
}

pub(super) fn bump_error(delta_map: &mut Map<String, Value>, code: &str) {
    let cur = delta_map.get(code).and_then(|v| v.as_i64()).unwrap_or(0);
    delta_map.insert(code.to_string(), Value::Number((cur + 1).into()));
}

pub(super) fn stored_pairs(
    ids: &[RawIdentifier],
    runtime: &ImportRuntime,
) -> Vec<(String, String)> {
    ids.iter()
        .map(|i| {
            let stored = match i.kind {
                IdentKind::Email | IdentKind::Phone => hex::encode(identity::pii_hash_bytes(
                    &runtime.keys,
                    i.kind.as_str(),
                    &i.logical,
                )),
                _ => i.logical.clone(),
            };
            (i.kind.as_str().to_string(), stored)
        })
        .collect()
}
