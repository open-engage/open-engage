use std::collections::HashMap;

use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone, Default)]
pub struct VersionMetric {
    pub version: i32,
    pub entered: i64,
    pub completed: i64,
    pub exited: i64,
    pub cancelled: i64,
    pub failed: i64,
    pub live_running: i64,
    pub live_waiting: i64,
    pub goals_total: i64,
    pub waiting_by_node: HashMap<String, i64>,
    pub goals_by_node: HashMap<String, i64>,
    pub sends_by_node: HashMap<String, (i64, i64)>,
    pub branches: Vec<BranchDecision>,
}

#[derive(Debug, Clone)]
pub struct BranchDecision {
    pub node_id: String,
    pub decision: String,
    pub count: i64,
}

fn entry(map: &mut HashMap<i32, VersionMetric>, version: i32) -> &mut VersionMetric {
    map.entry(version).or_insert_with(|| VersionMetric {
        version,
        ..Default::default()
    })
}

/// Run lifecycle aggregates split into live state (running/waiting) and
/// cumulative terminal/entry totals, plus recorded node-level waiting and
/// branch/goal counts by revision.
pub async fn journey_metrics(
    pool: &PgPool,
    journey_id: Uuid,
    branch_nodes: &[String],
) -> Result<Vec<VersionMetric>> {
    let mut by_version: HashMap<i32, VersionMetric> = HashMap::new();
    let run_rows = sqlx::query(
        "SELECT journey_version, status, count(*)::bigint AS n \
         FROM journeys.journey_runs WHERE journey_id = $1 \
         GROUP BY journey_version, status",
    )
    .bind(journey_id)
    .fetch_all(pool)
    .await?;
    for row in run_rows {
        let version: i32 = row.get("journey_version");
        let status: String = row.get("status");
        let n: i64 = row.get("n");
        let metric = entry(&mut by_version, version);
        metric.entered += n;
        match status.as_str() {
            "running" => metric.live_running += n,
            "waiting" => metric.live_waiting += n,
            "completed" => metric.completed += n,
            "exited" => metric.exited += n,
            "cancelled" => metric.cancelled += n,
            "failed" => metric.failed += n,
            _ => {}
        }
    }

    let waiter_rows = sqlx::query(
        "SELECT r.journey_version, w.node_id, count(*)::bigint AS n \
         FROM journeys.journey_waiters w \
         JOIN journeys.journey_runs r ON r.run_id = w.run_id \
         WHERE r.journey_id = $1 AND w.status IN ('waiting', 'claimed') \
         GROUP BY r.journey_version, w.node_id",
    )
    .bind(journey_id)
    .fetch_all(pool)
    .await?;
    for row in waiter_rows {
        let version: i32 = row.get("journey_version");
        let node_id: String = row.get("node_id");
        let n: i64 = row.get("n");
        entry(&mut by_version, version)
            .waiting_by_node
            .insert(node_id, n);
    }

    let goal_rows = sqlx::query(
        "SELECT r.journey_version, COALESCE(g.node_id, '(event)') AS node_id, \
                count(*)::bigint AS n \
         FROM journeys.journey_goals g \
         JOIN journeys.journey_runs r ON r.run_id = g.run_id \
         WHERE r.journey_id = $1 \
         GROUP BY r.journey_version, COALESCE(g.node_id, '(event)')",
    )
    .bind(journey_id)
    .fetch_all(pool)
    .await?;
    for row in goal_rows {
        let version: i32 = row.get("journey_version");
        let node_id: String = row.get("node_id");
        let n: i64 = row.get("n");
        let metric = entry(&mut by_version, version);
        metric.goals_total += n;
        metric.goals_by_node.insert(node_id, n);
    }

    // Per-send-node entered runs (distinct runs with a send at the node)
    // and how many of those runs converted (goal recorded).
    let send_rows = sqlx::query(
        "SELECT l.journey_version, l.node_id,                 count(DISTINCT l.run_id)::bigint AS entered,                 count(DISTINCT CASE WHEN EXISTS (                   SELECT 1 FROM journeys.journey_goals g WHERE g.run_id = l.run_id)                   THEN l.run_id END)::bigint AS converted          FROM delivery.send_ledger l          WHERE l.journey_id = $1 AND l.node_id IS NOT NULL          GROUP BY l.journey_version, l.node_id",
    )
    .bind(journey_id)
    .fetch_all(pool)
    .await?;
    for row in send_rows {
        let version: i32 = row.get("journey_version");
        let node_id: String = row.get("node_id");
        let entered: i64 = row.get("entered");
        let converted: i64 = row.get("converted");
        entry(&mut by_version, version)
            .sends_by_node
            .insert(node_id, (entered, converted));
    }

    if !branch_nodes.is_empty() {
        let branch_rows = sqlx::query(
            "SELECT r.journey_version, kv.key AS node_id, kv.value AS decision, count(*)::bigint AS n \
             FROM journeys.journey_runs r \
             CROSS JOIN LATERAL jsonb_each_text(r.context) kv \
             WHERE r.journey_id = $1 AND kv.key = ANY($2::text[]) \
             GROUP BY r.journey_version, kv.key, kv.value",
        )
        .bind(journey_id)
        .bind(branch_nodes)
        .fetch_all(pool)
        .await?;
        for row in branch_rows {
            let version: i32 = row.get("journey_version");
            let node_id: String = row.get("node_id");
            let decision: String = row.get("decision");
            let n: i64 = row.get("n");
            entry(&mut by_version, version)
                .branches
                .push(BranchDecision {
                    node_id,
                    decision,
                    count: n,
                });
        }
    }

    let mut out: Vec<VersionMetric> = by_version.into_values().collect();
    out.sort_by_key(|metric| metric.version);
    for metric in &mut out {
        metric.branches.sort_by(|a, b| {
            (a.node_id.as_str(), a.decision.as_str())
                .cmp(&(b.node_id.as_str(), b.decision.as_str()))
        });
    }
    Ok(out)
}
