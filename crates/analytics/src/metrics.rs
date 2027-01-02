use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Per-query planning and execution counters shared by table providers.
#[derive(Debug, Default)]
pub(crate) struct QueryMetrics {
    plan_pruned_blocks: AtomicU64,
    plan_scanned_blocks: AtomicU64,
    plan_row_groups_total: AtomicU64,
    plan_row_groups_scanned: AtomicU64,
    plan_row_groups_pruned: AtomicU64,
    block_scans: AtomicU64,
    pg_scans: AtomicU64,
    exec_scanned_blocks: AtomicU64,
    exec_row_groups_total: AtomicU64,
    exec_row_groups_scanned: AtomicU64,
    exec_row_groups_pruned: AtomicU64,
    bytes_read: AtomicU64,
    rows_scanned: AtomicU64,
    pg_rows_scanned: AtomicU64,
    projected_columns: Mutex<BTreeSet<String>>,
    projections_used: Mutex<BTreeSet<String>>,
}

impl QueryMetrics {
    pub(crate) fn record_block_plan(
        &self,
        pruned: u64,
        scanned: u64,
        row_groups_total: u64,
        row_groups_scanned: u64,
        row_groups_pruned: u64,
    ) {
        self.plan_pruned_blocks.fetch_add(pruned, Ordering::SeqCst);
        self.plan_scanned_blocks
            .fetch_add(scanned, Ordering::SeqCst);
        self.plan_row_groups_total
            .fetch_add(row_groups_total, Ordering::SeqCst);
        self.plan_row_groups_scanned
            .fetch_add(row_groups_scanned, Ordering::SeqCst);
        self.plan_row_groups_pruned
            .fetch_add(row_groups_pruned, Ordering::SeqCst);
        self.block_scans.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_block_exec_block(
        &self,
        bytes: u64,
        row_groups_total: u64,
        row_groups_scanned: u64,
        row_groups_pruned: u64,
    ) {
        self.exec_scanned_blocks.fetch_add(1, Ordering::SeqCst);
        self.bytes_read.fetch_add(bytes, Ordering::SeqCst);
        self.exec_row_groups_total
            .fetch_add(row_groups_total, Ordering::SeqCst);
        self.exec_row_groups_scanned
            .fetch_add(row_groups_scanned, Ordering::SeqCst);
        self.exec_row_groups_pruned
            .fetch_add(row_groups_pruned, Ordering::SeqCst);
    }

    pub(crate) fn record_block_rows(&self, rows: u64) {
        self.rows_scanned.fetch_add(rows, Ordering::SeqCst);
    }

    pub(crate) fn record_pg_plan(&self) {
        self.pg_scans.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_pg_rows(&self, rows: u64) {
        self.pg_rows_scanned.fetch_add(rows, Ordering::SeqCst);
    }

    pub(crate) fn record_projection(&self, name: &str) {
        lock_set(&self.projections_used).insert(name.to_string());
    }

    pub(crate) fn record_columns<'a>(&self, columns: impl IntoIterator<Item = &'a str>) {
        let mut set = lock_set(&self.projected_columns);
        for column in columns {
            set.insert(column.to_string());
        }
    }

    pub(crate) fn plan_pruned_blocks(&self) -> u64 {
        self.plan_pruned_blocks.load(Ordering::SeqCst)
    }

    pub(crate) fn plan_scanned_blocks(&self) -> u64 {
        self.plan_scanned_blocks.load(Ordering::SeqCst)
    }

    pub(crate) fn plan_row_groups_total(&self) -> u64 {
        self.plan_row_groups_total.load(Ordering::SeqCst)
    }

    pub(crate) fn plan_row_groups_scanned(&self) -> u64 {
        self.plan_row_groups_scanned.load(Ordering::SeqCst)
    }

    pub(crate) fn plan_row_groups_pruned(&self) -> u64 {
        self.plan_row_groups_pruned.load(Ordering::SeqCst)
    }

    pub(crate) fn exec_scanned_blocks(&self) -> u64 {
        self.exec_scanned_blocks.load(Ordering::SeqCst)
    }

    pub(crate) fn exec_row_groups_total(&self) -> u64 {
        self.exec_row_groups_total.load(Ordering::SeqCst)
    }

    pub(crate) fn exec_row_groups_scanned(&self) -> u64 {
        self.exec_row_groups_scanned.load(Ordering::SeqCst)
    }

    pub(crate) fn exec_row_groups_pruned(&self) -> u64 {
        self.exec_row_groups_pruned.load(Ordering::SeqCst)
    }

    pub(crate) fn bytes_read(&self) -> u64 {
        self.bytes_read.load(Ordering::SeqCst)
    }

    pub(crate) fn rows_scanned(&self) -> u64 {
        self.rows_scanned.load(Ordering::SeqCst)
    }

    pub(crate) fn pg_rows_scanned(&self) -> u64 {
        self.pg_rows_scanned.load(Ordering::SeqCst)
    }

    pub(crate) fn block_scans(&self) -> u64 {
        self.block_scans.load(Ordering::SeqCst)
    }

    pub(crate) fn pg_scans(&self) -> u64 {
        self.pg_scans.load(Ordering::SeqCst)
    }

    pub(crate) fn projected_columns(&self) -> Vec<String> {
        lock_set(&self.projected_columns).iter().cloned().collect()
    }

    pub(crate) fn projections_used(&self) -> Vec<String> {
        lock_set(&self.projections_used).iter().cloned().collect()
    }

    pub(crate) fn plan_strategy(&self) -> &'static str {
        let blocks = self.block_scans() > 0;
        let pg = self.pg_scans() > 0;
        match (blocks, pg) {
            (true, true) => "hybrid_blocks_pg",
            (true, false) => "block_scan",
            (false, true) => "pg_sql",
            (false, false) => "empty",
        }
    }
}

fn lock_set(mutex: &Mutex<BTreeSet<String>>) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
