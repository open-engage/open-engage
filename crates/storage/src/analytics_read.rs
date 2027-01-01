//! Read-only snapshot and relation access for the embedded analytics engine.
//!
//! All SQL used by analytical queries lives here. Table and column definitions
//! are static whitelists; predicates are bound as parameters and user SQL is
//! never interpolated into this layer.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::blocks::{BlockError, BlockMeta, BlockRecord, BlockRepo, PgBlockRepo, ReadSnapshot};
use crate::segments::columnar::{
    ColumnarCandidateRow, ColumnarEventRow, ColumnarGroupMember, ColumnarLogQuery,
};
use crate::segments::Candidates;

/// Typed, sanitized read error surfaced to the analytics engine.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AnalyticsReadError {
    #[error("analytics validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("analytics block failure ({code})")]
    Block { code: &'static str, retryable: bool },
    #[error("analytics database failure ({code})")]
    Database { code: &'static str, retryable: bool },
}

impl AnalyticsReadError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. } | Self::Block { code, .. } | Self::Database { code, .. } => {
                code
            }
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Block { retryable, .. } | Self::Database { retryable, .. } => *retryable,
            Self::Validation { .. } => false,
        }
    }

    pub(crate) fn validation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Validation {
            code,
            detail: detail.into(),
        }
    }
}

impl From<BlockError> for AnalyticsReadError {
    fn from(error: BlockError) -> Self {
        match error {
            BlockError::Database { retryable, .. } => Self::Database {
                code: if retryable {
                    "analytics.database_retryable"
                } else {
                    "analytics.database_error"
                },
                retryable,
            },
            other => Self::Block {
                code: other.code(),
                retryable: other.is_retryable(),
            },
        }
    }
}

pub(crate) fn map_sqlx(error: sqlx::Error) -> AnalyticsReadError {
    match error {
        sqlx::Error::Database(db_error) => {
            let sqlstate = db_error.code().map(|code| code.into_owned());
            if sqlstate.as_deref() == Some("57014") {
                return AnalyticsReadError::Database {
                    code: "analytics.query_timeout",
                    retryable: false,
                };
            }
            if sqlstate.as_deref().is_some_and(is_retryable_sqlstate) {
                return AnalyticsReadError::Database {
                    code: "analytics.database_retryable",
                    retryable: true,
                };
            }
            AnalyticsReadError::Database {
                code: "analytics.database_error",
                retryable: false,
            }
        }
        sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::Io(_)
        | sqlx::Error::WorkerCrashed => AnalyticsReadError::Database {
            code: "analytics.database_unavailable",
            retryable: true,
        },
        _ => AnalyticsReadError::Database {
            code: "analytics.database_error",
            retryable: false,
        },
    }
}

fn is_retryable_sqlstate(sqlstate: &str) -> bool {
    matches!(
        sqlstate,
        "40001" | "40P01" | "53300" | "57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006"
    )
}

/// Read-only typed PostgreSQL relation exposed to the analytics engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PgTableId {
    Profiles,
    Consents,
    EffectiveConsents,
    SegmentMembership,
    Suppressions,
    EventVolumeHourly,
}

impl PgTableId {
    pub const ALL: [PgTableId; 6] = [
        PgTableId::Profiles,
        PgTableId::Consents,
        PgTableId::EffectiveConsents,
        PgTableId::SegmentMembership,
        PgTableId::Suppressions,
        PgTableId::EventVolumeHourly,
    ];

    pub fn def(self) -> &'static PgTableDef {
        match self {
            PgTableId::Profiles => &PROFILES_TABLE,
            PgTableId::Consents => &CONSENTS_TABLE,
            PgTableId::EffectiveConsents => &EFFECTIVE_CONSENTS_TABLE,
            PgTableId::SegmentMembership => &SEGMENT_MEMBERSHIP_TABLE,
            PgTableId::Suppressions => &SUPPRESSIONS_TABLE,
            PgTableId::EventVolumeHourly => &EVENT_VOLUME_HOURLY_TABLE,
        }
    }
}

/// Static relation definition: registration name, SQL source and columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgTableDef {
    pub id: PgTableId,
    pub name: &'static str,
    pub from_sql: &'static str,
    pub columns: &'static [PgColumnDef],
}

/// Static column definition with a whitelisted SQL expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgColumnDef {
    pub name: &'static str,
    pub sql_expr: &'static str,
    pub kind: PgColumnKind,
    pub nullable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PgColumnKind {
    Text,
    Binary,
    Timestamp,
    Bool,
    Int32,
    Int64,
    TextArray,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl PgOp {
    fn sql(self) -> &'static str {
        match self {
            PgOp::Eq => " = ",
            PgOp::NotEq => " <> ",
            PgOp::Lt => " < ",
            PgOp::LtEq => " <= ",
            PgOp::Gt => " > ",
            PgOp::GtEq => " >= ",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgValue {
    Text(String),
    Binary(Vec<u8>),
    Timestamp(i64),
    Bool(bool),
    Int32(i32),
    Int64(i64),
    TextArray(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgPredicate {
    pub column: String,
    pub op: PgOp,
    pub value: PgValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgCell {
    Null,
    Text(String),
    Binary(Vec<u8>),
    Timestamp(i64),
    Bool(bool),
    Int32(i32),
    Int64(i64),
    TextArray(Vec<String>),
}

/// Query result rows in projected column order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTableRows {
    pub columns: Vec<PgColumnKind>,
    pub rows: Vec<Vec<PgCell>>,
}

static PROFILES_COLUMNS: [PgColumnDef; 13] = [
    PgColumnDef {
        name: "user_id",
        sql_expr: "user_id",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "pii_ref",
        sql_expr: "pii_ref::text",
        kind: PgColumnKind::Text,
        nullable: true,
    },
    PgColumnDef {
        name: "email_hash",
        sql_expr: "email_hash",
        kind: PgColumnKind::Binary,
        nullable: true,
    },
    PgColumnDef {
        name: "phone_hash",
        sql_expr: "phone_hash",
        kind: PgColumnKind::Binary,
        nullable: true,
    },
    PgColumnDef {
        name: "attributes",
        sql_expr: "attributes::text",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "status",
        sql_expr: "status",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "merged_into",
        sql_expr: "merged_into",
        kind: PgColumnKind::Text,
        nullable: true,
    },
    PgColumnDef {
        name: "erased_at",
        sql_expr: "erased_at",
        kind: PgColumnKind::Timestamp,
        nullable: true,
    },
    PgColumnDef {
        name: "first_seen_at",
        sql_expr: "first_seen_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "last_seen_at",
        sql_expr: "last_seen_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "created_at",
        sql_expr: "created_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "updated_at",
        sql_expr: "updated_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "tags",
        sql_expr: "tags",
        kind: PgColumnKind::TextArray,
        nullable: false,
    },
];

static CONSENT_COLUMNS: [PgColumnDef; 10] = [
    PgColumnDef {
        name: "consent_id",
        sql_expr: "consent_id::text",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "user_id",
        sql_expr: "user_id",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "channel",
        sql_expr: "channel",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "purpose",
        sql_expr: "purpose",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "status",
        sql_expr: "status",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "source",
        sql_expr: "source",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "occurred_at",
        sql_expr: "occurred_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "recorded_at",
        sql_expr: "recorded_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "actor",
        sql_expr: "actor",
        kind: PgColumnKind::Text,
        nullable: true,
    },
    PgColumnDef {
        name: "evidence",
        sql_expr: "evidence::text",
        kind: PgColumnKind::Text,
        nullable: false,
    },
];

static SEGMENT_MEMBERSHIP_COLUMNS: [PgColumnDef; 6] = [
    PgColumnDef {
        name: "segment_id",
        sql_expr: "segment_id::text",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "user_id",
        sql_expr: "user_id",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "rule_version",
        sql_expr: "rule_version",
        kind: PgColumnKind::Int32,
        nullable: false,
    },
    PgColumnDef {
        name: "source",
        sql_expr: "source",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "matched_at",
        sql_expr: "matched_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "evaluated_at",
        sql_expr: "evaluated_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
];

static SUPPRESSIONS_COLUMNS: [PgColumnDef; 7] = [
    PgColumnDef {
        name: "channel",
        sql_expr: "channel",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "recipient_hash",
        sql_expr: "recipient_hash",
        kind: PgColumnKind::Binary,
        nullable: false,
    },
    PgColumnDef {
        name: "reason",
        sql_expr: "reason",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "source",
        sql_expr: "source",
        kind: PgColumnKind::Text,
        nullable: false,
    },
    PgColumnDef {
        name: "created_at",
        sql_expr: "created_at",
        kind: PgColumnKind::Timestamp,
        nullable: false,
    },
    PgColumnDef {
        name: "expires_at",
        sql_expr: "expires_at",
        kind: PgColumnKind::Timestamp,
        nullable: true,
    },
    PgColumnDef {
        name: "metadata",
        sql_expr: "metadata::text",
        kind: PgColumnKind::Text,
        nullable: false,
    },
];

static EVENT_VOLUME_HOURLY_COLUMNS: [PgColumnDef; 5] = [
    PgColumnDef {
        name: "bucket",
        sql_expr: "bucket",
        kind: PgColumnKind::Int64,
        nullable: false,
    },
    PgColumnDef {
        name: "http",
        sql_expr: "http",
        kind: PgColumnKind::Int64,
        nullable: false,
    },
    PgColumnDef {
        name: "batch",
        sql_expr: "batch",
        kind: PgColumnKind::Int64,
        nullable: false,
    },
    PgColumnDef {
        name: "sdk",
        sql_expr: "sdk",
        kind: PgColumnKind::Int64,
        nullable: false,
    },
    PgColumnDef {
        name: "imported",
        sql_expr: "imported",
        kind: PgColumnKind::Int64,
        nullable: false,
    },
];

static PROFILES_TABLE: PgTableDef = PgTableDef {
    id: PgTableId::Profiles,
    name: "profiles",
    from_sql: "identity.profiles",
    columns: &PROFILES_COLUMNS,
};

static CONSENTS_TABLE: PgTableDef = PgTableDef {
    id: PgTableId::Consents,
    name: "consents",
    from_sql: "identity.consents",
    columns: &CONSENT_COLUMNS,
};

static EFFECTIVE_CONSENTS_TABLE: PgTableDef = PgTableDef {
    id: PgTableId::EffectiveConsents,
    name: "effective_consents",
    from_sql: "(SELECT DISTINCT ON (c.user_id, c.channel, c.purpose) \
                 c.consent_id::text AS consent_id, c.user_id, c.channel, c.purpose, \
                 c.status, c.source, c.occurred_at, c.recorded_at, c.actor, \
                 c.evidence::text AS evidence \
            FROM identity.consents c \
           ORDER BY c.user_id, c.channel, c.purpose, c.occurred_at DESC, \
                    c.recorded_at DESC, c.consent_id DESC) AS effective_consents",
    columns: &CONSENT_COLUMNS,
};

static SEGMENT_MEMBERSHIP_TABLE: PgTableDef = PgTableDef {
    id: PgTableId::SegmentMembership,
    name: "segment_membership",
    from_sql: "segments.segment_membership",
    columns: &SEGMENT_MEMBERSHIP_COLUMNS,
};

static SUPPRESSIONS_TABLE: PgTableDef = PgTableDef {
    id: PgTableId::Suppressions,
    name: "suppressions",
    from_sql: "delivery.suppressions",
    columns: &SUPPRESSIONS_COLUMNS,
};

static EVENT_VOLUME_HOURLY_TABLE: PgTableDef = PgTableDef {
    id: PgTableId::EventVolumeHourly,
    name: "event_volume_hourly",
    from_sql: "(SELECT (floor(extract(epoch FROM b.bucket_start) / 3600)::bigint * 3600) AS bucket, \
        COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'http'), 0)::bigint AS http, \
        COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'batch'), 0)::bigint AS batch, \
        COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'sdk'), 0)::bigint AS sdk, \
        COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'import'), 0)::bigint AS imported \
      FROM analytics.projection_buckets b \
      JOIN analytics.projection_defs d ON d.projection_id = b.projection_id AND d.version = b.version \
     WHERE d.name = 'event_volume_hourly' AND d.status = 'active' \
     GROUP BY 1) AS event_volume_hourly",
    columns: &EVENT_VOLUME_HOURLY_COLUMNS,
};

struct SnapshotInner {
    tx: Mutex<sqlx::Transaction<'static, Postgres>>,
    repo: PgBlockRepo,
    scope: String,
    manifest_epoch: Option<i64>,
    manifest_cutoff: Option<DateTime<Utc>>,
    opened_at: DateTime<Utc>,
    visible_blocks: Vec<BlockMeta>,
}

/// Snapshot-consistent, read-only analytics view over blocks and relations.
///
/// One snapshot is pinned in a single PostgreSQL REPEATABLE READ READ ONLY
/// transaction so block visibility and relational reads observe the same state.
#[derive(Clone)]
pub struct AnalyticsSnapshot {
    inner: Arc<SnapshotInner>,
}

impl std::fmt::Debug for AnalyticsSnapshot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AnalyticsSnapshot")
            .field("scope", &self.inner.scope)
            .field("manifest_epoch", &self.inner.manifest_epoch)
            .field("visible_blocks", &self.inner.visible_blocks.len())
            .finish()
    }
}

impl AnalyticsSnapshot {
    pub async fn open(pool: &PgPool, scope: &str) -> Result<Self, AnalyticsReadError> {
        let mut tx = pool.begin().await.map_err(map_sqlx)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx)?;
        let repo = PgBlockRepo::new(pool.clone());
        let manifest = repo
            .manifest_epoch_in(&mut *tx, scope, None)
            .await
            .map_err(AnalyticsReadError::from)?;
        let visible_blocks = repo
            .visible_blocks_in(&mut *tx, &ReadSnapshot::latest(scope))
            .await
            .map_err(AnalyticsReadError::from)?;
        let manifest_epoch = manifest.as_ref().map(|epoch| epoch.epoch);
        let manifest_cutoff = manifest.as_ref().map(|epoch| epoch.cutoff);
        Ok(Self {
            inner: Arc::new(SnapshotInner {
                tx: Mutex::new(tx),
                repo,
                scope: scope.to_string(),
                manifest_epoch,
                manifest_cutoff,
                opened_at: Utc::now(),
                visible_blocks,
            }),
        })
    }

    pub fn scope(&self) -> &str {
        &self.inner.scope
    }

    pub fn manifest_epoch(&self) -> Option<i64> {
        self.inner.manifest_epoch
    }

    pub fn manifest_cutoff(&self) -> Option<DateTime<Utc>> {
        self.inner.manifest_cutoff
    }

    /// Freshness timestamp of the snapshot: manifest cutoff when sealed data is
    /// visible, otherwise the snapshot open time.
    pub fn as_of(&self) -> DateTime<Utc> {
        self.inner
            .manifest_cutoff
            .unwrap_or(self.inner.opened_at)
    }

    pub fn visible_blocks(&self) -> &[BlockMeta] {
        &self.inner.visible_blocks
    }

    pub async fn load_block(&self, block_id: Uuid) -> Result<BlockRecord, AnalyticsReadError> {
        let mut guard = self.inner.tx.lock().await;
        let conn: &mut PgConnection = &mut **guard;
        self.inner
            .repo
            .load_block_in(conn, block_id)
            .await
            .map_err(AnalyticsReadError::from)
    }

    /// Statement timestamp of the snapshot transaction; window predicates and
    /// counts are anchored to this single instant.
    pub async fn transaction_timestamp(&self) -> Result<DateTime<Utc>, AnalyticsReadError> {
        let mut guard = self.inner.tx.lock().await;
        let conn: &mut PgConnection = &mut **guard;
        crate::segments::columnar::fetch_transaction_timestamp(conn).await
    }

    /// Bounded candidates with current profile attributes, consent statuses,
    /// input epoch and preview reachability inputs.
    pub async fn columnar_candidates(
        &self,
        candidates: Candidates<'_>,
        consent_keys: &[(String, String)],
        max_rows: usize,
        statement_timeout_ms: u64,
    ) -> Result<Vec<ColumnarCandidateRow>, AnalyticsReadError> {
        let mut guard = self.inner.tx.lock().await;
        let conn: &mut PgConnection = &mut **guard;
        crate::segments::columnar::fetch_columnar_candidates(
            conn,
            candidates,
            consent_keys,
            max_rows,
            statement_timeout_ms,
        )
        .await
    }

    /// Bounded root-to-member edges of the merged-profile groups.
    pub async fn columnar_group_members(
        &self,
        candidates: Candidates<'_>,
        max_rows: usize,
        statement_timeout_ms: u64,
    ) -> Result<Vec<ColumnarGroupMember>, AnalyticsReadError> {
        let mut guard = self.inner.tx.lock().await;
        let conn: &mut PgConnection = &mut **guard;
        crate::segments::columnar::fetch_columnar_group_members(
            conn,
            candidates,
            max_rows,
            statement_timeout_ms,
        )
        .await
    }

    /// One keyset page of uncompacted event-log rows matching the query.
    pub async fn columnar_log_page(
        &self,
        query: &ColumnarLogQuery<'_>,
        statement_timeout_ms: u64,
    ) -> Result<Vec<ColumnarEventRow>, AnalyticsReadError> {
        let mut guard = self.inner.tx.lock().await;
        let conn: &mut PgConnection = &mut **guard;
        crate::segments::columnar::fetch_columnar_log_page(conn, query, statement_timeout_ms)
            .await
    }

    /// Execute a bounded, parameterized read of a whitelisted relation.
    #[allow(clippy::too_many_arguments)]
    pub async fn query_table(
        &self,
        table: PgTableId,
        projection: &[usize],
        predicates: &[PgPredicate],
        limit: Option<usize>,
        max_scan_rows: usize,
        statement_timeout_ms: u64,
    ) -> Result<PgTableRows, AnalyticsReadError> {
        let def = table.def();
        if projection.is_empty() {
            return Err(AnalyticsReadError::validation(
                "analytics.invalid_projection",
                "relation scan must project at least one column",
            ));
        }
        let mut selected_columns = Vec::with_capacity(projection.len());
        for index in projection {
            let column = def.columns.get(*index).ok_or_else(|| {
                AnalyticsReadError::validation(
                    "analytics.invalid_projection",
                    "projected relation column is not available",
                )
            })?;
            selected_columns.push(column);
        }
        let mut validated = Vec::with_capacity(predicates.len());
        for predicate in predicates {
            let column = validate_predicate(def, predicate)?;
            validated.push((column, predicate));
        }
        let fetch_limit = match limit {
            Some(limit) if limit <= max_scan_rows => limit,
            _ => max_scan_rows.saturating_add(1),
        };
        let fetch_limit = i64::try_from(fetch_limit).map_err(|_| {
            AnalyticsReadError::validation(
                "analytics.invalid_limit",
                "scan limit is out of range",
            )
        })?;

        let mut guard = self.inner.tx.lock().await;
        let conn: &mut PgConnection = &mut **guard;
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(format!("{}ms", statement_timeout_ms.max(1)))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;

        let mut builder = QueryBuilder::<Postgres>::new("");
        builder.push("SELECT ");
        for (position, column) in selected_columns.iter().enumerate() {
            if position > 0 {
                builder.push(", ");
            }
            builder.push(column.sql_expr);
        }
        builder.push(" FROM ");
        builder.push(def.from_sql);
        builder.push(" WHERE TRUE");
        for (column, predicate) in validated {
            builder.push(" AND (");
            builder.push(column.sql_expr);
            if column.kind == PgColumnKind::Text {
                builder.push(" COLLATE \"C\"");
            }
            builder.push(predicate.op.sql());
            push_predicate_bind(&mut builder, &predicate.value)?;
            builder.push(")");
        }
        builder.push(" LIMIT ");
        builder.push_bind(fetch_limit);

        let rows = builder
            .build()
            .fetch_all(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        if rows.len() > max_scan_rows {
            return Err(AnalyticsReadError::validation(
                "analytics.pg_scan_limit_exceeded",
                "relation scan exceeded the configured row bound",
            ));
        }
        let columns: Vec<PgColumnKind> = selected_columns.iter().map(|column| column.kind).collect();
        let mut decoded = Vec::with_capacity(rows.len());
        for row in &rows {
            let mut cells = Vec::with_capacity(columns.len());
            for (index, kind) in columns.iter().enumerate() {
                cells.push(decode_cell(row, index, *kind)?);
            }
            decoded.push(cells);
        }
        Ok(PgTableRows {
            columns,
            rows: decoded,
        })
    }
}

fn validate_predicate<'a>(
    def: &'a PgTableDef,
    predicate: &PgPredicate,
) -> Result<&'a PgColumnDef, AnalyticsReadError> {
    let column = def
        .columns
        .iter()
        .find(|column| column.name == predicate.column)
        .ok_or_else(|| {
            AnalyticsReadError::validation(
                "analytics.invalid_predicate",
                "predicate column is not available",
            )
        })?;
    if column.kind == PgColumnKind::TextArray
        && !matches!(predicate.op, PgOp::Eq | PgOp::NotEq)
    {
        return Err(AnalyticsReadError::validation(
            "analytics.invalid_predicate",
            "predicate operator is not supported for this column",
        ));
    }
    let matches = matches!(
        (&column.kind, &predicate.value),
        (PgColumnKind::Text, PgValue::Text(_))
            | (PgColumnKind::Binary, PgValue::Binary(_))
            | (PgColumnKind::Timestamp, PgValue::Timestamp(_))
            | (PgColumnKind::Bool, PgValue::Bool(_))
            | (PgColumnKind::Int32, PgValue::Int32(_))
            | (PgColumnKind::Int64, PgValue::Int64(_))
            | (PgColumnKind::TextArray, PgValue::TextArray(_))
    );
    if !matches {
        return Err(AnalyticsReadError::validation(
            "analytics.invalid_predicate",
            "predicate value does not match the column type",
        ));
    }
    Ok(column)
}

fn push_predicate_bind(
    builder: &mut QueryBuilder<'_, Postgres>,
    value: &PgValue,
) -> Result<(), AnalyticsReadError> {
    match value {
        PgValue::Text(value) => {
            builder.push_bind(value.clone());
        }
        PgValue::Binary(value) => {
            builder.push_bind(value.clone());
        }
        PgValue::Timestamp(value) => {
            let stamp = DateTime::<Utc>::from_timestamp_micros(*value).ok_or_else(|| {
                AnalyticsReadError::validation(
                    "analytics.invalid_predicate",
                    "predicate timestamp is out of range",
                )
            })?;
            builder.push_bind(stamp);
        }
        PgValue::Bool(value) => {
            builder.push_bind(*value);
        }
        PgValue::Int32(value) => {
            builder.push_bind(*value);
        }
        PgValue::Int64(value) => {
            builder.push_bind(*value);
        }
        PgValue::TextArray(value) => {
            builder.push_bind(value.clone());
        }
    }
    Ok(())
}

fn decode_cell(
    row: &sqlx::postgres::PgRow,
    index: usize,
    kind: PgColumnKind,
) -> Result<PgCell, AnalyticsReadError> {
    let cell = match kind {
        PgColumnKind::Text => row
            .try_get::<Option<String>, _>(index)
            .map(|value| value.map_or(PgCell::Null, PgCell::Text)),
        PgColumnKind::Binary => row
            .try_get::<Option<Vec<u8>>, _>(index)
            .map(|value| value.map_or(PgCell::Null, PgCell::Binary)),
        PgColumnKind::Timestamp => row
            .try_get::<Option<DateTime<Utc>>, _>(index)
            .map(|value| value.map_or(PgCell::Null, |stamp| PgCell::Timestamp(stamp.timestamp_micros()))),
        PgColumnKind::Bool => row
            .try_get::<Option<bool>, _>(index)
            .map(|value| value.map_or(PgCell::Null, PgCell::Bool)),
        PgColumnKind::Int32 => row
            .try_get::<Option<i32>, _>(index)
            .map(|value| value.map_or(PgCell::Null, PgCell::Int32)),
        PgColumnKind::Int64 => row
            .try_get::<Option<i64>, _>(index)
            .map(|value| value.map_or(PgCell::Null, PgCell::Int64)),
        PgColumnKind::TextArray => row
            .try_get::<Option<Vec<String>>, _>(index)
            .map(|value| value.map_or(PgCell::Null, PgCell::TextArray)),
    };
    cell.map_err(map_sqlx)
}
