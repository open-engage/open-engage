# Technical debt, bottleneck and legacy-removal register

Every entry references repository evidence and recommends a classification:
**retain / improve / refactor / replace / consolidate / remove / investigate**.
Line counts are approximate and verified from source at HEAD `4606307`.

## 1. Storage and data model

| ID | Evidence | Problem | Classification | Target |
| --- | --- | --- | --- | --- |
| TD-01 | `docs/specs/02-database-schema.sql:886-987` (`events.events` partitioned heap, JSONB ≤32 KB, 2 B-tree indexes); historical synthetic growth ≈1,124 B/event vs 512 B payload (`docs/archive/.../2026-12-30-postgres-capacity.md`) | Row-per-event heap+JSONB+indexes cannot meet 1M events/s or economical long retention; every column is read for analytical scans | **Replace** with dual-representation: durable append log rows for hot window + immutable Parquet blocks (BYTEA, Zstd, row-group stats) as canonical long-term form; schema/format versioned | `specifications/storage-engine.md`, `storage-format.md`, ADR-002/003/004/006 |
| TD-02 | `analytics.event_volume_hourly` maintained by statement-level triggers (`02-database-schema.sql:2379-2525`) | Every event write updates one rollup row per (source, hour) → hotspot/contention, serialization, extra WAL, couples ingest latency to analytics | **Replace** with asynchronously maintained, rebuildable projections with freshness metadata; never use for consent/send decisions | ADR-014, `specifications/analytics-engine.md`, `retention.md` |
| TD-03 | `events.ingest_dedupe` (24 h expiry, unique `message_id`, content hash) | Dedupe is bounded and row-based; documentation/semantics must be explicit (exactly-once impossible beyond window); table adds write amplification per event | **Improve/consolidate** into documented bounded dedupe; evaluate per-tenant window; keep event-level keys | ADR-007, `specifications/ingestion-engine.md` |
| TD-04 | Two migration paths: `crates/migrators/src/lib.rs` includes the 2,769-line DDL + upgrade SQL constants; `apps/openengage/database/migrations/*.rs` framework migrations; readiness probes dozens of `to_regclass`/column checks (`storage/src/lib.rs`) | Schema drift risk between fresh-install and upgrade paths; migrations are not versioned SQL with checksums; compile-time coupling of schema file | **Refactor** to one ordered, checksummed migration runner + versioned schema; retain existing migrations for upgrade history; remove embedded DDL from code once migration task lands | ADR-017, `migration/database-migration.md`, task `MIG-002` |
| TD-05 | No `tenant_id` anywhere; `crates/domain/src/lib.rs:14` comments "single-tenant" | Product is one-organization-per-deployment. Shared multi-tenant hosting, sharding, per-tenant quotas/erasure in shared tables are not representable | **Investigate → refactor** if multi-tenant SaaS is a goal; default blueprint keeps deployment-scoped tenancy and defines optional `tenant_id` design for sharded/hosted mode | ADR-019, `specifications/distributed-execution.md` |
| TD-06 | Single `events.events_default` DEFAULT partition + app worker partition maintenance (`app.rs` `maintain_partitions`, 60 s) | Late/out-of-range events can land in DEFAULT and block new partition creation; maintenance is an in-process best-effort tick | **Improve** with explicit partition policy, pre-creation horizon, alerting, and failure surfacing | `specifications/retention.md` |
| TD-07 | Export/retention jobs in `analytics.export_jobs` and per-table jobs | No unified storage lifecycle model; erasure/retention semantics differ by table | **Consolidate** under a lifecycle subsystem with manifest-driven block retention and log partition drops | `specifications/compaction.md`, `retention.md`, `customer-erasure.md` |

## 2. Ingestion and protocol

| ID | Evidence | Problem | Classification | Target |
| --- | --- | --- | --- | --- |
| TD-08 | `engine::ingestion` batch path + fast path (`crates/engine/src/ingestion/*`), limits 512 KB/2,500 records | Known-customer track fast path exists, but new-identity/mixed batches are per-record; no documented protocol spec, no gRPC/streaming/binary option; admission counters sharded and racy (`types.rs` limits) | **Improve** and specify protocol; keep HTTP+JSON as mandatory, optional protobuf/gRPC later | `specifications/ingestion-engine.md`, `sdk-protocol.md`, ADR-005/007 |
| TD-09 | SDKs differ: web-js IndexedDB durable queue, iOS/Android persistent stores, server-rust has no offline queue by design (`sdks/server-rust/src/lib.rs`) | Retry/backoff/durability semantics inconsistent across SDKs; no shared conformance vector suite beyond wire fixtures | **Consolidate** protocol spec + cross-SDK conformance tests | `specifications/sdk-protocol.md` |
| TD-10 | `events.event_schemas` JSON Schema registry; strict rejection happens per record | Schema validation cost on hot path; schema evolution/versioning guidance incomplete | **Improve**: cache compiled schemas, versioned registry, block schema versioning | `specifications/event-model.md` |

## 3. Analytics, search, segmentation

| ID | Evidence | Problem | Classification | Target |
| --- | --- | --- | --- | --- |
| TD-11 | No Arrow/Parquet/DataFusion/DuckDB dependency in workspace; dashboard/analytics queries are SQL over JSONB partitions (`storage::analytics`, `storage::dashboard`, `storage::segments::evaluation`) | Analytical scans read full rows/JSONB in PostgreSQL, no projection/predicate pushdown/vectorization; costs grow with retention | **Replace** execution layer behind read interfaces with DataFusion over Parquet blocks + PG SQL for relational reads (provisional, experiment-gated) | `specifications/analytics-engine.md`, ADR-008/009, `benchmarks/experimental-results.md` (experiments pending) |
| TD-12 | Segment evaluation loads candidates/events from PostgreSQL (`engine::segments`, `storage::segments`); dirty queue + sweeps + reconcile | No predicate planner: every rule is SQL/execution over rows; rolling-window expiry sweep is O(profiles/50) per tick; no bitmap indexes; no materialised projections | **Replace** evaluator with planner (SQL vs bitmap vs columnar scan vs rollup) preserving rule AST; incremental dirty-user path stays | `specifications/segmentation-engine.md`, ADR-011 |
| TD-13 | No search index: profile/event filtering uses SQL predicates/LIKE/JSONB (`storage::dashboard`, `handlers/profiles.rs`) | Dynamic property filtering and lexical search are unindexed; high-cardinality fields expensive | **Replace/improve**: transactional entity search stays PG (B-tree/trigram/GIN); historical event search via immutable Tantivy segments in PG BYTEA, only configured fields indexed | `specifications/search-engine.md`, ADR-010 |
| TD-14 | Rollups limited to `event_volume_hourly`, `user_daily_features`, `segment_counts_daily`; no general incremental aggregation | Repeated expensive aggregation per dashboard view; no freshness/rebuild contract | **Consolidate** into projection framework (definition, watermark, rebuild, late-event handling) | `specifications/analytics-engine.md`, `compaction.md` |
| TD-15 | `segments.segment_snapshots` copies membership; preview is bounded sample | Preview count can differ from materialised membership; operator clarity depends on labels; snapshot semantics coupled to evaluator | **Retain** semantics, **refactor** implementation under planner | `specifications/segmentation-engine.md` |

## 4. Durable execution, workers, delivery, connectors

| ID | Evidence | Problem | Classification | Target |
| --- | --- | --- | --- | --- |
| TD-16 | Patterns re-implemented per subsystem: `delivery.jobs` (generic lease queue), `journeys.journey_signals` (claim/lease), `segments.segment_dirty_users` (lease), `delivery.outbound_webhook_events` (lease outbox), `delivery.connector_deliveries`, `identity.deletion_request_steps`, `app.import_jobs` | Multiple queues/lease protocols with subtly different claim/fencing/retry/backoff semantics; harder to reason about commit-order anomalies and exactly-once boundaries | **Consolidate** on one durable execution/runtime spec and storage primitives (outbox + task/lease + fencing token + idempotency/receipt ledger); migrate subsystems incrementally | `specifications/streaming-engine.md`, `workflow-engine.md`, ADR-012/013 |
| TD-17 | In-process 1 s ticks for six domains + partition maintenance in one binary sharing one 20-connection pool (`app.rs`, `storage/src/lib.rs:26`) | No physical or queue isolation; analytics/import/compaction can starve ingest; multi-replica deployments rely on leases only; readiness couples all ticks | **Improve/refactor** to role-selectable processes (`serve-api`, `worker`, `compaction`, `analytics`) sharing the same code; bounded pools/queues per role | `specifications/resource-management.md`, `distributed-execution.md`, ADR-016/018 |
| TD-18 | Provider side-effect handling: `delivery.send_ledger`, `send_attempts`, `provider_responses`, `operator_dispositions`; connectors `pii.rs`/`runtime.rs`/`snapshot.rs` | Ambiguous outcomes and remote reconciliation are handled but not uniformly; external exactly-once impossible; missing a unified external side-effect contract | **Consolidate** into integration execution spec with idempotency keys, unknown-outcome quarantine, manual disposition | `specifications/integration-engine.md`, ADR-013 |
| TD-19 | Erasure saga `identity.deletion_requests/steps`, `key_destruction_ledger`, `pii_vault` | Erasure knows only vault rows; once events move to immutable blocks, erasure must rewrite blocks/segments and report remote actions | **Extend** erasure to block-aware lifecycle with tombstones/rewrites and verifiable completion | `specifications/customer-erasure.md` |

## 5. Repository, build and test debt

| ID | Evidence | Problem | Classification | Target |
| --- | --- | --- | --- | --- |
| TD-20 | Largest files: `storage/src/delivery/connectors.rs` 2,812; `storage/src/channels.rs` 2,228; `engine/src/delivery/dispatch.rs` 2,122; `connectors/runtime.rs` 1,474 | Large modules concentrating multiple responsibilities; harder ownership/reviews | **Refactor** along crate boundaries proposed in ADR-016 (storage repos vs engine use-cases vs adapters) | `ARCHITECTURE.md` §repository |
| TD-21 | `openengage` app owns HTTP + CLI + workers + Inertia; `engine` imports `storage` directly; SQL confined to `storage` | Coupling makes it hard to run roles separately or test storage abstractions (e.g. block store vs row store) | **Refactor** with traits at storage boundary (`EventStore`, `ProjectionStore`, etc.) and role binaries; avoid premature microservices | ADR-016, ADR-020 |
| TD-22 | Tests excellent but database tests require a live PostgreSQL via `testkit`; benchmark harnesses opt-in and not in CI; no failure-injection/property suites | Correctness under crash/fault/compaction/erasure not systematically tested; benchmarks can regress unnoticed | **Improve**: add fault-injection + property tests, CI-able micro-benchmarks, reproduce historical baseline | `implementation/TEST_STRATEGY.md`, `benchmarks/methodology.md` |
| TD-23 | Docs referenced compile-time schema; prior research scattered across 2.7 MB and contradictory plans | Knowledge fragmentation; old recommendations silently inherited | **Remove** archived docs from active path (done) and establish single authoritative docs/engineering hierarchy | `docs/archive/README.md` |
| TD-24 | `bench/scale/README.md` is the only scale harness description; no stored raw results in repo | Measurement claims not reproducible from checked-in artifacts | **Improve**: publish fixtures/manifest/raw results under `benchmarks/` | `implementation/TEST_STRATEGY.md` |

## 6. Legacy removal candidates (prioritised)

1. **Embedded DDL + duplicate migration path** (`migrators::DDL` include, readiness probe list) → replace with single versioned migration chain.
2. **Trigger-maintained `analytics.event_volume_hourly`** → projection subsystem.
3. **Per-domain bespoke queues/leases** (`journey_signals`, `segment_dirty_users`, `jobs`, `outbound_webhook_events`, `import_jobs`, `deletion_request_steps`) → unified durable execution primitives (one at a time, with adapters).
4. **Row-only event read/write path** for long-retention/analytics → hybrid log+blocks (keep row path for hot window; remove SQL scans of old partitions).
5. **Legacy segment evaluator** → planned evaluator.
6. **Unindexed JSONB event-property filters** → projection/index strategy.
7. **Old workers** after drain: connector/delivery/import/journey/segment/security loops replaced by runtime tasks.

Each removal is gated by `FEATURE_PARITY_MATRIX.md` and sequenced in
`migration/legacy-removal.md`.
