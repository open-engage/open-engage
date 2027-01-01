//! Planned PostgreSQL executor. Logical plans compile once into parameterized
//! SQL boolean expressions, sharing candidate, consent and event aggregate
//! helpers with the legacy evaluator so semantics stay identical.

use open_engage_domain::{
    AttributeOp, EventCountOp, EventPredicate as DomainEventPredicate, FilterOp, LogicalPlan,
};
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{Postgres, QueryBuilder, Row};

use crate::Result;

use super::evaluation::{
    push_candidates_cte, push_consent_status_expr, push_counts_lateral, Candidates, EventPredicate,
    PropertyFilter,
};

pub struct PlannedEvaluation {
    pub user_id: String,
    pub epoch: i64,
    pub matched: Vec<bool>,
}

pub struct PlannedPreviewRow {
    pub user_id: String,
    pub attributes: Option<Value>,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub marketing_consents: [Option<String>; 5],
    pub has_active_device: bool,
    pub epoch: i64,
    pub matched: bool,
}

fn collect_event_preds(node: &LogicalPlan, out: &mut Vec<DomainEventPredicate>) {
    match node {
        LogicalPlan::EventCount { predicate, .. } => {
            if !out.contains(predicate) {
                out.push(predicate.clone());
            }
        }
        LogicalPlan::And(children) | LogicalPlan::Or(children) => {
            for child in children {
                collect_event_preds(child, out);
            }
        }
        LogicalPlan::Not(child) => collect_event_preds(child, out),
        _ => {}
    }
}

fn event_predicates(plans: &[&LogicalPlan]) -> Vec<DomainEventPredicate> {
    let mut out = Vec::new();
    for plan in plans {
        collect_event_preds(plan, &mut out);
    }
    out
}

fn filter_op_str(op: FilterOp) -> &'static str {
    match op {
        FilterOp::Eq => "eq",
        FilterOp::Neq => "neq",
        FilterOp::Gt => "gt",
        FilterOp::Gte => "gte",
        FilterOp::Lt => "lt",
        FilterOp::Lte => "lte",
        FilterOp::Exists => "exists",
    }
}

fn storage_predicates(preds: &[DomainEventPredicate]) -> Vec<EventPredicate> {
    preds
        .iter()
        .map(|pred| EventPredicate {
            event: pred.event.clone(),
            window_secs: pred.window_secs,
            filters: pred
                .filters
                .iter()
                .map(|filter| PropertyFilter {
                    property: filter.property.clone(),
                    op: filter_op_str(filter.op).to_string(),
                    value: filter.value.clone(),
                })
                .collect(),
        })
        .collect()
}

#[derive(Clone)]
enum StoredRef {
    Attribute(Vec<String>),
    ArrayElement,
    Key(Box<StoredRef>, String),
    Index(Box<StoredRef>, usize),
}

fn push_ref(q: &mut QueryBuilder<Postgres>, stored: &StoredRef) {
    match stored {
        StoredRef::Attribute(path) => {
            q.push("(p.attributes #> ")
                .push_bind(path.clone())
                .push(")");
        }
        StoredRef::ArrayElement => {
            q.push("elem.v");
        }
        StoredRef::Key(parent, key) => {
            q.push("(");
            push_ref(q, parent);
            q.push(" -> ").push_bind(key.clone()).push(")");
        }
        StoredRef::Index(parent, index) => {
            q.push("(");
            push_ref(q, parent);
            q.push(" -> ").push_bind(*index as i32).push(")");
        }
    }
}

fn push_present(q: &mut QueryBuilder<Postgres>, stored: &StoredRef) {
    q.push("(");
    push_ref(q, stored);
    q.push(" IS NOT NULL AND ");
    push_ref(q, stored);
    q.push(" <> 'null'::jsonb)");
}

fn push_null_or_missing(q: &mut QueryBuilder<Postgres>, stored: &StoredRef) {
    q.push("(");
    push_ref(q, stored);
    q.push(" IS NULL OR ");
    push_ref(q, stored);
    q.push(" = 'null'::jsonb)");
}

/// JSON value equality matching legacy serde decoding: PostgreSQL JSONB
/// preserves numeric scale, so stored text identifies float vs int; legacy
/// `serde_json::Value` equality keeps int and float variants distinct even
/// when numerically equal (`1 != 1.0`, `1.00 == 1.0`). Arrays and objects
/// recurse so nested numeric types and scales match serde too.
fn push_eq_value(q: &mut QueryBuilder<Postgres>, stored: &StoredRef, value: &Value) {
    if value.is_null() {
        q.push("COALESCE(");
        push_ref(q, stored);
        q.push(" = 'null'::jsonb, false)");
        return;
    }
    if value.is_number() && value.is_f64() {
        let Some(rhs) = value.as_f64() else {
            q.push("false");
            return;
        };
        q.push("(CASE WHEN jsonb_typeof(");
        push_ref(q, stored);
        q.push(") = 'number' THEN CASE WHEN (");
        push_ref(q, stored);
        q.push(" #>> '{}') ~ '[.eE]' OR (");
        push_ref(q, stored);
        q.push(
            " #>> '{}')::numeric NOT BETWEEN -9223372036854775808 \
             AND 18446744073709551615 THEN (",
        );
        push_ref(q, stored);
        q.push(" #>> '{}')::double precision = ")
            .push_bind(rhs)
            .push("::double precision ELSE false END ELSE false END)");
        return;
    }
    if value.is_number() {
        q.push("(CASE WHEN jsonb_typeof(");
        push_ref(q, stored);
        q.push(") = 'number' THEN CASE WHEN (");
        push_ref(q, stored);
        q.push(" #>> '{}') !~ '[.eE]' AND (");
        push_ref(q, stored);
        q.push(
            " #>> '{}')::numeric BETWEEN -9223372036854775808 \
             AND 18446744073709551615 THEN ",
        );
        push_ref(q, stored);
        q.push(" = ")
            .push_bind(Json(value.clone()))
            .push(" ELSE false END ELSE false END)");
        return;
    }
    if let Some(items) = value.as_array() {
        q.push("(CASE WHEN jsonb_typeof(");
        push_ref(q, stored);
        q.push(") = 'array' THEN (jsonb_array_length(");
        push_ref(q, stored);
        q.push(") = ").push_bind(items.len() as i32);
        for (index, item) in items.iter().enumerate() {
            q.push(" AND ");
            let child = StoredRef::Index(Box::new(stored.clone()), index);
            push_eq_value(q, &child, item);
        }
        q.push(") ELSE false END)");
        return;
    }
    if let Some(map) = value.as_object() {
        q.push("(CASE WHEN jsonb_typeof(");
        push_ref(q, stored);
        q.push(") = 'object' THEN ((SELECT count(*) FROM jsonb_object_keys(");
        push_ref(q, stored);
        q.push(")) = ").push_bind(map.len() as i64);
        for (key, item) in map {
            q.push(" AND jsonb_exists(");
            push_ref(q, stored);
            q.push(", ").push_bind(key.clone()).push(") AND ");
            let child = StoredRef::Key(Box::new(stored.clone()), key.clone());
            push_eq_value(q, &child, item);
        }
        q.push(") ELSE false END)");
        return;
    }
    q.push("COALESCE(");
    push_ref(q, stored);
    q.push(" = ")
        .push_bind(Json(value.clone()))
        .push(", false)");
}

fn push_attribute_expr(q: &mut QueryBuilder<Postgres>, path: &str, op: AttributeOp, value: &Value) {
    let segments: Vec<String> = path.split('.').map(str::to_string).collect();
    if segments.iter().any(|part| part.is_empty()) {
        q.push("false");
        return;
    }
    let stored = StoredRef::Attribute(segments);
    match op {
        AttributeOp::Eq => {
            q.push("(");
            if value.is_null() {
                push_null_or_missing(q, &stored);
            } else {
                q.push("(");
                push_present(q, &stored);
                q.push(" AND ");
                push_eq_value(q, &stored, value);
                q.push(")");
            }
            q.push(")");
        }
        AttributeOp::Neq => {
            q.push("(");
            push_present(q, &stored);
            q.push(" AND NOT (");
            if value.is_null() {
                q.push("false");
            } else {
                push_eq_value(q, &stored, value);
            }
            q.push("))");
        }
        AttributeOp::In => {
            q.push("(");
            match value.as_array() {
                Some(items) if !items.is_empty() => {
                    push_present(q, &stored);
                    q.push(" AND (");
                    for (index, item) in items.iter().enumerate() {
                        if index > 0 {
                            q.push(" OR ");
                        }
                        push_eq_value(q, &stored, item);
                    }
                    q.push(")");
                }
                _ => {
                    q.push("false");
                }
            }
            q.push(")");
        }
        AttributeOp::Gt | AttributeOp::Gte | AttributeOp::Lt | AttributeOp::Lte => {
            let sql_op = match op {
                AttributeOp::Gt => ">",
                AttributeOp::Gte => ">=",
                AttributeOp::Lt => "<",
                AttributeOp::Lte => "<=",
                _ => {
                    q.push("false");
                    return;
                }
            };
            let Some(rhs) = value.as_f64() else {
                q.push("false");
                return;
            };
            q.push("(CASE WHEN jsonb_typeof(");
            push_ref(q, &stored);
            q.push(") = 'number' THEN ((");
            push_ref(q, &stored);
            q.push(" #>> '{}')::double precision ")
                .push(sql_op)
                .push(" ")
                .push_bind(rhs)
                .push("::double precision) ELSE false END)");
        }
        AttributeOp::Exists => {
            if value.as_bool().unwrap_or(true) {
                push_present(q, &stored);
            } else {
                push_null_or_missing(q, &stored);
            }
        }
        AttributeOp::Contains => {
            q.push("(CASE WHEN jsonb_typeof(");
            push_ref(q, &stored);
            q.push(") = 'array' THEN EXISTS (SELECT 1 FROM jsonb_array_elements(");
            push_ref(q, &stored);
            q.push(") AS elem(v) WHERE ");
            push_eq_value(q, &StoredRef::ArrayElement, value);
            q.push(") WHEN jsonb_typeof(");
            push_ref(q, &stored);
            q.push(") = 'string' THEN ");
            if let Some(sub) = value.as_str() {
                if sub.is_empty() {
                    q.push("true");
                } else {
                    q.push("strpos(");
                    push_ref(q, &stored);
                    q.push(" #>> '{}', ")
                        .push_bind(sub.to_string())
                        .push(") > 0");
                }
            } else {
                q.push("false");
            }
            q.push(" ELSE false END)");
        }
    }
}

struct Expr<'a> {
    event_preds: &'a [DomainEventPredicate],
}

impl Expr<'_> {
    fn push_root(&self, q: &mut QueryBuilder<Postgres>, plan: &LogicalPlan) {
        q.push("COALESCE(p.attributes IS NOT NULL AND (");
        self.push_node(q, plan);
        q.push("), false)");
    }

    fn push_node(&self, q: &mut QueryBuilder<Postgres>, node: &LogicalPlan) {
        match node {
            LogicalPlan::ScanProfiles => {
                q.push("true");
            }
            LogicalPlan::AttributeFilter { path, op, value } => {
                push_attribute_expr(q, path, *op, value);
            }
            LogicalPlan::ConsentFilter {
                channel,
                purpose,
                status,
            } => {
                q.push("COALESCE((");
                push_consent_status_expr(q, "c.user_id", channel, purpose);
                q.push(") = ").push_bind(status.clone()).push(", false)");
            }
            LogicalPlan::EventCount {
                predicate,
                op,
                count,
                ..
            } => {
                let Some(index) = self.event_preds.iter().position(|p| p == predicate) else {
                    q.push("false");
                    return;
                };
                let sql_op = match op {
                    EventCountOp::Gte => ">=",
                    EventCountOp::Lte => "<=",
                    EventCountOp::Eq => "=",
                };
                q.push("(counts.values[")
                    .push(index + 1)
                    .push("] ")
                    .push(sql_op)
                    .push(" ")
                    .push_bind(*count as i64)
                    .push("::bigint)");
            }
            LogicalPlan::And(children) => {
                if children.is_empty() {
                    q.push("false");
                    return;
                }
                q.push("(");
                for (index, child) in children.iter().enumerate() {
                    if index > 0 {
                        q.push(" AND ");
                    }
                    self.push_node(q, child);
                }
                q.push(")");
            }
            LogicalPlan::Or(children) => {
                if children.is_empty() {
                    q.push("false");
                    return;
                }
                q.push("(");
                for (index, child) in children.iter().enumerate() {
                    if index > 0 {
                        q.push(" OR ");
                    }
                    self.push_node(q, child);
                }
                q.push(")");
            }
            LogicalPlan::Not(child) => {
                q.push("(NOT (");
                self.push_node(q, child);
                q.push("))");
            }
        }
    }
}

/// Evaluate one or more compiled plans over the same candidate set in a
/// single statement at one fixed transaction timestamp.
pub async fn evaluate_plans<'e, E>(
    exec: E,
    candidates: Candidates<'_>,
    plans: &[&LogicalPlan],
) -> Result<Vec<PlannedEvaluation>>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let domain_preds = event_predicates(plans);
    let preds = storage_predicates(&domain_preds);
    let max_window = preds.iter().map(|p| p.window_secs).max();
    let expr = Expr {
        event_preds: &domain_preds,
    };
    let mut q = QueryBuilder::new("");
    push_candidates_cte(&mut q, candidates);
    q.push(" SELECT c.user_id, COALESCE(ue.generation, 0)");
    for plan in plans {
        q.push(", ");
        expr.push_root(&mut q, plan);
    }
    q.push(
        " FROM candidates c LEFT JOIN identity.profiles p ON p.user_id=c.user_id AND p.status='active' AND p.erased_at IS NULL",
    );
    q.push(" LEFT JOIN segments.segment_user_epochs ue ON ue.user_key=sha256(convert_to(c.user_id,'UTF8'))");
    if let Some(max_window) = max_window {
        push_counts_lateral(&mut q, &preds, max_window);
    }
    q.push(" ORDER BY c.user_id");
    let rows = q.build().fetch_all(exec).await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let user_id: String = row.try_get(0)?;
        let epoch: i64 = row.try_get(1)?;
        let mut matched = Vec::with_capacity(plans.len());
        for index in 0..plans.len() {
            matched.push(row.try_get::<bool, _>(2 + index)?);
        }
        out.push(PlannedEvaluation {
            user_id,
            epoch,
            matched,
        });
    }
    Ok(out)
}

/// Bounded preview inputs: one compiled plan over at most `limit` active
/// profiles, with reachability inputs and the planned match flag.
pub async fn preview_plan_inputs<'e, E>(
    exec: E,
    plan: &LogicalPlan,
    limit: i64,
) -> Result<Vec<PlannedPreviewRow>>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let domain_preds = event_predicates(&[plan]);
    let preds = storage_predicates(&domain_preds);
    let max_window = preds.iter().map(|p| p.window_secs).max();
    let expr = Expr {
        event_preds: &domain_preds,
    };
    let mut q = QueryBuilder::new("");
    push_candidates_cte(&mut q, Candidates::Preview(limit));
    q.push(" SELECT c.user_id, p.attributes, p.email_hash, p.phone_hash");
    for channel in ["email", "sms", "webhook", "push", "in_app"] {
        q.push(", ");
        push_consent_status_expr(&mut q, "c.user_id", channel, "marketing");
    }
    q.push(", EXISTS (SELECT 1 FROM identity.devices d WHERE d.user_id=c.user_id AND d.status='active')");
    q.push(", COALESCE(ue.generation, 0), ");
    expr.push_root(&mut q, plan);
    q.push(
        " FROM candidates c LEFT JOIN identity.profiles p ON p.user_id=c.user_id AND p.status='active' AND p.erased_at IS NULL",
    );
    q.push(" LEFT JOIN segments.segment_user_epochs ue ON ue.user_key=sha256(convert_to(c.user_id,'UTF8'))");
    if let Some(max_window) = max_window {
        push_counts_lateral(&mut q, &preds, max_window);
    }
    q.push(" ORDER BY c.user_id");
    let rows = q.build().fetch_all(exec).await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(PlannedPreviewRow {
            user_id: row.try_get(0)?,
            attributes: row.try_get(1)?,
            email_hash: row.try_get(2)?,
            phone_hash: row.try_get(3)?,
            marketing_consents: [
                row.try_get(4)?,
                row.try_get(5)?,
                row.try_get(6)?,
                row.try_get(7)?,
                row.try_get(8)?,
            ],
            has_active_device: row.try_get(9)?,
            epoch: row.try_get(10)?,
            matched: row.try_get(11)?,
        });
    }
    Ok(out)
}
