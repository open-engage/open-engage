# Operator Limits: Analytical Queries

`POST /v1/analytics/query` runs read-only SQL against the analytics engine. Every
query is bounded by timeout, result rows, result bytes, memory, concurrency and
admission controls. Configure them with the environment keys below.

## Configuration

| Key | Default | Range | Effect |
| --- | --- | --- | --- |
| `OPENENGAGE_ANALYTICS_QUERY_TIMEOUT_MS` | `10000` | `1..=30000` | Query execution timeout. Responses that exceed it fail with `504`. |
| `OPENENGAGE_ANALYTICS_MAX_RESULT_ROWS` | `10000` | `1..=1000000` | Maximum rows returned by an analytical query. |
| `OPENENGAGE_ANALYTICS_MAX_RESULT_BYTES` | `8388608` (8 MiB) | `1..=1073741824` | Maximum serialized response size. |
| `OPENENGAGE_ANALYTICS_CACHE_TTL_MS` | `15000` | `0..=3600000` | Result cache TTL. `0` disables caching. |
| `OPENENGAGE_ANALYTICS_CACHE_MAX_ENTRIES` | `64` | `1..=10000` | Maximum cached query results. |
| `OPENENGAGE_ANALYTICS_CACHE_MAX_BYTES` | `16777216` (16 MiB) | `1..=1073741824` | Maximum cached result bytes. |
| `OPENENGAGE_ANALYTICS_MAX_PG_SCAN_ROWS` | `100000` | `1..=10000000` | Maximum rows scanned from PostgreSQL per query. |

Existing resource limits also apply: `OPENENGAGE_ANALYTICS_MEMORY_LIMIT_MB` caps
in-process analytics memory and each query reserves an equal share of it
(`limit / OPENENGAGE_ADMISSION_ANALYTICS_MAX_CONCURRENT`),
`OPENENGAGE_ANALYTICS_TEMP_MB` bounds spill space, and the scheduler analytics
concurrency and tenant limits control admission.

## Error and retry semantics

| Condition | Status | Retry-After |
| --- | --- | --- |
| Invalid SQL, projection, limit, predicate or scan limit exceeded | `422` | no |
| Result exceeds row or byte limit | `422` | no |
| Query timed out | `504` | `1` |
| Query cancelled (client disconnect or cancellation) | `503` | `1` |
| Freshness requirement cannot be met | `409` | no |
| Queue full, memory full or scheduler admission deferred | `503` | `1` or scheduler backpressure hint |
| Unexpected engine failure | `500` | no |

Freshness metadata (`as_of`, `age_seconds`, `live_tail_merged`, `degraded`,
`cached`) is returned with every successful result. `max_age_ms` in the request
forces re-execution when the cached result is too old and fails with `409` if the
fresh result still cannot satisfy the requirement.

Caching only stores successful results; cache hits do not consume admission
permits. Metrics: `openengage_analytics_query_duration_seconds{kind}`,
`openengage_analytics_queries_failed_total{reason}`,
`openengage_analytics_cache_lookups_total{result}` and
`openengage_analytics_memory_bytes{kind}`.
