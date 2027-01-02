use datafusion::error::DataFusionError;
use open_engage_formats::CodecError;
use open_engage_storage::analytics_read::AnalyticsReadError;

/// Typed, sanitized analytics failure with a stable code and explicit
/// retryability. User SQL, literals and raw database messages are not exposed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AnalyticsError {
    #[error("analytics validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("analytics query failed ({code}): {detail}")]
    Query { code: &'static str, detail: String },
    #[error("analytics resource exhausted ({code}): {detail}")]
    ResourceExhausted { code: &'static str, detail: String },
    #[error("analytics timeout ({code})")]
    Timeout { code: &'static str },
    #[error("analytics cancelled ({code})")]
    Cancelled { code: &'static str },
    #[error("analytics storage failure ({code})")]
    Storage { code: &'static str, retryable: bool },
    #[error("analytics engine failure ({code})")]
    Engine { code: &'static str },
}

impl AnalyticsError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::Query { code, .. }
            | Self::ResourceExhausted { code, .. }
            | Self::Timeout { code }
            | Self::Cancelled { code }
            | Self::Storage { code, .. }
            | Self::Engine { code } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout { .. } => true,
            Self::Storage { retryable, .. } => *retryable,
            Self::Validation { .. }
            | Self::Query { .. }
            | Self::ResourceExhausted { .. }
            | Self::Cancelled { .. }
            | Self::Engine { .. } => false,
        }
    }

    pub(crate) fn validation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Validation {
            code,
            detail: detail.into(),
        }
    }

    pub(crate) fn engine_error() -> Self {
        Self::Engine {
            code: "analytics.engine_error",
        }
    }

    pub(crate) fn cancelled() -> Self {
        Self::Cancelled {
            code: "analytics.cancelled",
        }
    }

    pub(crate) fn from_read_error(error: AnalyticsReadError) -> Self {
        match error {
            AnalyticsReadError::Validation { code, detail } => Self::Validation { code, detail },
            AnalyticsReadError::Block { code, retryable } => Self::Storage { code, retryable },
            AnalyticsReadError::Database {
                code: "analytics.query_timeout",
                ..
            } => Self::Timeout {
                code: "analytics.query_timeout",
            },
            AnalyticsReadError::Database { code, retryable } => Self::Storage { code, retryable },
        }
    }
}

pub(crate) fn df_error(error: AnalyticsError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

pub(crate) fn map_datafusion_error(error: &DataFusionError) -> AnalyticsError {
    match error {
        DataFusionError::External(inner) => inner
            .downcast_ref::<AnalyticsError>()
            .cloned()
            .unwrap_or_else(AnalyticsError::engine_error),
        DataFusionError::ResourcesExhausted(_) => AnalyticsError::ResourceExhausted {
            code: "analytics.resource_exhausted",
            detail: "query memory or spill limit exceeded".to_string(),
        },
        DataFusionError::Context(_, inner) => map_datafusion_error(inner.as_ref()),
        DataFusionError::Diagnostic(_, inner) => map_datafusion_error(inner.as_ref()),
        DataFusionError::Shared(inner) => map_datafusion_error(inner.as_ref()),
        DataFusionError::Collection(errors) => errors
            .first()
            .map(map_datafusion_error)
            .unwrap_or_else(AnalyticsError::engine_error),
        _ => AnalyticsError::Query {
            code: "analytics.invalid_query",
            detail: "query could not be planned or executed".to_string(),
        },
    }
}

pub(crate) fn map_codec_error(error: CodecError) -> AnalyticsError {
    match error {
        CodecError::ChecksumMismatch => AnalyticsError::Storage {
            code: "block.checksum_mismatch",
            retryable: false,
        },
        CodecError::CorruptBlock(_)
        | CodecError::CorruptMetadata(_)
        | CodecError::EmptyBlock
        | CodecError::CorruptEncoding(_)
        | CodecError::UnsupportedFormatVersion { .. }
        | CodecError::TooLarge { .. }
        | CodecError::InvalidEnvelope { .. }
        | CodecError::InvalidEvent { .. }
        | CodecError::EncodeFailed => AnalyticsError::Storage {
            code: "block.corrupt_block",
            retryable: false,
        },
        CodecError::InvalidSchema(_) | CodecError::MissingColumn { .. } => {
            AnalyticsError::Storage {
                code: "block.invalid_block_schema",
                retryable: false,
            }
        }
        CodecError::RowLimitExceeded { .. } => AnalyticsError::Validation {
            code: "analytics.scan_limit_exceeded",
            detail: "source scan exceeded the configured row bound".to_string(),
        },
        CodecError::MemoryLimitExceeded { .. } => AnalyticsError::ResourceExhausted {
            code: "analytics.resource_exhausted",
            detail: "block exceeds the configured memory bound".to_string(),
        },
        CodecError::Cancelled => AnalyticsError::cancelled(),
        CodecError::InvalidOptions(_) => AnalyticsError::Storage {
            code: "block.invalid_block_metadata",
            retryable: false,
        },
    }
}
