//! Pure domain primitives for Open-Engage.
//!
//! Invariants: zero I/O, zero web/DB dependencies. Everything here is
//! deterministic and unit-testable without infrastructure.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub mod canonical;
pub mod channel;
mod validated_str;

pub mod event;
pub mod plan;
pub mod rule;

pub use canonical::{canonicalize, parse_strict_json, CanonicalError, CanonicalJson};
pub use channel::{ChannelKind, IN_APP_WEBHOOK_ALIAS};
pub use event::{
    content_hash, CustomerId, EventDraft, EventEnvelope, EventId, EventSource, EventType,
    IngestSeq, MessageId, ProducerSubject, SchemaVersion, ServerFields, SubjectRef,
    EVENT_FORMAT_VERSION_V1,
};
pub use plan::{
    EventFilter, EventPredicate, LogicalPlan, PhysicalPlan, PhysicalStrategy, PlanError, PlanStats,
    PlannedStep, Planner, RuleCompiler, BITMAP_MIN_CANDIDATES, BOUNDED_CANDIDATE_LIMIT,
    HOT_LOG_WINDOW_SECS,
};
pub use rule::{
    AttributeOp, AttributePath, ConsentChannel, ConsentPurpose, ConsentStatus, EventCountOp,
    FilterOp, PropertyFilter, RollingWindow, RuleAst,
};

/// The five API-key scopes (single-tenant). Anything else is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    #[serde(rename = "ingest:write")]
    IngestWrite,
    Admin,
    #[serde(rename = "import:manage")]
    ImportManage,
    #[serde(rename = "privacy:erase")]
    PrivacyErase,
    Read,
}

impl Scope {
    pub fn all() -> [Scope; 5] {
        [
            Scope::IngestWrite,
            Scope::Admin,
            Scope::ImportManage,
            Scope::PrivacyErase,
            Scope::Read,
        ]
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Scope::IngestWrite => "ingest:write",
            Scope::Admin => "admin",
            Scope::ImportManage => "import:manage",
            Scope::PrivacyErase => "privacy:erase",
            Scope::Read => "read",
        }
    }

    pub fn parse(s: &str) -> Option<Scope> {
        Scope::all().into_iter().find(|sc| sc.as_str() == s)
    }
}

impl std::fmt::Display for Scope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single-organization roles. Scopes are creator-role ceilings for API keys
/// (endpoints check the key's scope, not the role).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Owner,
    Admin,
    Growth,
    Analyst,
    Member,
}

impl Role {
    pub fn parse(s: &str) -> Option<Role> {
        match s {
            "owner" => Some(Role::Owner),
            "admin" => Some(Role::Admin),
            "growth" | "growth_crm" | "growth/crm" => Some(Role::Growth),
            "analyst" => Some(Role::Analyst),
            "member" => Some(Role::Member),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Role::Owner => "owner",
            Role::Admin => "admin",
            Role::Growth => "growth",
            Role::Analyst => "analyst",
            Role::Member => "member",
        }
    }

    /// API-key scope ceiling for this role (04 §2.1.2): owner and admin
    /// carry all five scopes; member is limited to ingest + read.
    pub fn scopes(self) -> Vec<Scope> {
        match self {
            Role::Owner | Role::Admin => Scope::all().to_vec(),
            Role::Growth => vec![
                Scope::Read,
                Scope::IngestWrite,
                Scope::ImportManage,
                Scope::Admin,
            ],
            Role::Analyst => vec![Scope::Read],
            Role::Member => vec![Scope::IngestWrite, Scope::Read],
        }
    }

    /// True when `scope` is within this role's ceiling.
    pub fn allows(self, scope: Scope) -> bool {
        self.scopes().contains(&scope)
    }
}

/// Exponential backoff in milliseconds: `min(cap, 1000 * 2^attempt) + jitter`.
/// `attempt` starts at 0. Cap is 3_600_000 ms (1 h).
pub fn backoff_ms(attempt: u32, jitter_ms: u64) -> u64 {
    const CAP_MS: u64 = 3_600_000;
    let shift = attempt.min(31);
    let base = 1000u64.checked_shl(shift).unwrap_or(u64::MAX);
    base.min(CAP_MS).saturating_add(jitter_ms)
}

/// Typed domain error. Mapped to RFC 9457 Problem Details at the HTTP edge
/// (`crates/contracts`); the variants here never carry raw SQL or PII.
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum DomainError {
    #[error("invalid payload: {0}")]
    InvalidPayload(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("validation failed: {0}")]
    Validation(String),
}

/// Attribute values usable in segment predicates (pure evaluation mirror of
/// the SQL lowering in `crates/engine`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AttrValue {
    Str(String),
    Num(f64),
    Bool(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl Cmp {
    fn apply(self, lhs: f64, rhs: f64) -> bool {
        match self {
            Cmp::Eq => lhs == rhs,
            Cmp::Ne => lhs != rhs,
            Cmp::Gt => lhs > rhs,
            Cmp::Gte => lhs >= rhs,
            Cmp::Lt => lhs < rhs,
            Cmp::Lte => lhs <= rhs,
        }
    }
}

/// Pure predicate tree (rule IR core). SQL lowering lives in the engine;
/// this evaluator is the conformance oracle for fixtures.
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    Eq { attr: String, value: AttrValue },
    Exists { attr: String },
    EventCount { event: String, op: Cmp, n: u64 },
    And(Vec<Predicate>),
    Not(Box<Predicate>),
}

impl Predicate {
    pub fn eval(&self, attrs: &HashMap<String, AttrValue>, counts: &HashMap<String, u64>) -> bool {
        match self {
            Predicate::Eq { attr, value } => attrs.get(attr) == Some(value),
            Predicate::Exists { attr } => attrs.contains_key(attr),
            Predicate::EventCount { event, op, n } => {
                let c = counts.get(event).copied().unwrap_or(0);
                op.apply(c as f64, *n as f64)
            }
            Predicate::And(parts) => parts.iter().all(|p| p.eval(attrs, counts)),
            Predicate::Not(inner) => !inner.eval(attrs, counts),
        }
    }
}

/// New UUIDv7 (time-ordered) identifier.
pub fn new_id() -> Uuid {
    Uuid::now_v7()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_jitter_applies_after_cap() {
        assert_eq!(backoff_ms(100, 7), 3_600_007);
    }
}
