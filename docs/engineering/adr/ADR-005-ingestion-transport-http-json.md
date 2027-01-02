> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-005: HTTPS JSON batch ingestion transport

- **Decision ID / Title:** ADR-005 — HTTPS JSON batch as the mandatory ingestion transport
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The existing product exposes `POST /v1/{identify,track,page,screen,group,alias,batch}` over HTTP with JSON bodies, a 512 KB body limit, a 2,500-record batch limit, receipt v2 per-record results and a v1 fallback when the negotiation header is absent [V: `CURRENT_STATE.md` §5; `PRODUCT_CAPABILITIES.md` F15–F16]. Web, iOS and Android SDKs already buffer records locally with stable message IDs; the server Rust SDK uses a synchronous outbox example [V: `CURRENT_STATE.md` §5, `TECHNICAL_DEBT.md` TD-09]. Ingestion currently parses and writes per record in one transaction, with a set-based fast path for a narrow case [V: `CURRENT_STATE.md` §5].

The transport is the permanent contract every customer integration and SDK must implement. Adding a binary protocol or broker as mandatory would break browser clients, proxies and existing SDKs; remaining HTTP-only without explicit limits, compression rules, backpressure and SDK contracts leaves retry and durability semantics underspecified.

## Problem

What ingestion protocol should be mandatory for all producers so that every SDK and server integration can implement it reliably, acknowledged events are durably committed, batches are bounded, retries are idempotent within the documented window, and future high-volume protocols can be added without changing the core contract?

## Requirements / constraints

- **HTTPS JSON batch is mandatory and sufficient.** All producers, including browser/mobile SDKs, can ingest without brokers, gRPC runtimes or binary code generation.
- **Preserve existing wire contract.** Existing endpoints, 512 KB body limit, 2,500-record batch limit, receipt v2 semantics and v1 fallback remain valid; dashboard and SDK behavior must not regress.
- **Optional compression.** `Content-Encoding: gzip` and `zstd` are supported with strict decompressed-size and ratio limits; absent/unknown encodings fail explicitly.
- **Durability boundary.** Only a committed transaction is acknowledged (INV-D1); rejected records and duplicates are not counted as accepted.
- **Bounded transactions.** Large batches are split into bounded chunks so one request cannot monopolize locks, connections or memory; partial success is reported honestly per record.
- **Backpressure and SDK contract.** Per-tenant admission limits return `429` with `Retry-After`; SDKs buffer, back off with jitter, honor `Retry-After`, keep stable message IDs and validate receipts before dropping local copies.
- **No mandatory broker or streaming dependency.** gRPC/Protobuf/streaming are optional future transports, not requirements for core ingestion.

## Alternatives

1. **HTTPS JSON batch (selected).** Universal, debuggable, compatible with existing SDKs and wire fixtures; batching amortizes TLS/parse/commit overhead; compression narrows the network gap with binary protocols.
2. **gRPC/Protobuf as mandatory transport.** Efficient binary encoding, streaming and typed contracts, but requires HTTP/2-capable clients/proxies, code generation and SDK rewrites; browser support is indirect and existing JSON consumers break.
3. **Kafka/Redpanda or another broker as ingest endpoint.** High throughput with durable partitioned streams, but makes a broker a hidden mandatory dependency, shifts auth/limits/dedupe semantics into broker configuration and breaks lightweight SDKs.
4. **Direct streaming-only ingestion (WebSocket/SSE/HTTP streaming).** Low latency, but reconnection/buffering/order semantics become complex for SDKs and batch boundaries are less clear.
5. **Custom binary protocol.** Compact but forces every client to ship proprietary encoding/versioning; no ecosystem tooling; not justified before measurement.

## Research evidence

- HTTP semantics (methods, status codes, content negotiation, `Retry-After`): RFC 9110 https://www.rfc-editor.org/rfc/rfc9110.
- gzip file format: RFC 1952 https://www.rfc-editor.org/rfc/rfc1952; Zstandard: RFC 8878 https://www.rfc-editor.org/rfc/rfc8878.
- gRPC introduction and HTTP/2-based design, for optional transport comparison: https://grpc.io/docs/what-is-grpc/introduction/.
- Repository evidence: `CURRENT_STATE.md` §5; `TECHNICAL_DEBT.md` TD-08, TD-09; `PRODUCT_CAPABILITIES.md` F15–F16; SDKs under `sdks/`.
- Workstream notes: `docs/engineering/research/ingestion-protocols.md`, `docs/engineering/specifications/ingestion-engine.md`, `specifications/sdk-protocol.md`.

## Experimental evidence

None executed in this research goal. Existing `sdk_pipeline` and SDK unit checks are regression harnesses, not new measurements. Ingestion throughput, latency under compression, decompression-bomb limits and chunk-size effects require load tests in `benchmarks/experimental-results.md`; no numbers are claimed here.

## Selected approach

Adopt **HTTPS JSON batch ingestion** as the sole mandatory ingest contract.

- **Endpoints and formats:** preserve the `/v1` identify/track/page/screen/group/alias/batch routes and JSON semantics. Single-record endpoints remain; batch is the preferred path. Request bodies must be bounded (`application/json`, compressed variants declared by `Content-Encoding: gzip|zstd`); decompression is streaming with a hard maximum decompressed size, ratio guard and row-count limit before unbounded allocation.
- **Batches and chunks:** preserve 512 KB request body and 2,500-record limits. Internally split large accepted batches into bounded transactions (for example up to 250 records on the fast path per chunk, with schema/PII/identity checks deciding fallback per chunk). Each chunk commits event rows, dedupe entries, outbox signals and dirty markers atomically before its records are reported committed/persisted; the response reports per-record outcomes honestly when later chunks fail or reject records.
- **Receipts:** receipt v2 returns per-record accepted/duplicate/rejected outcomes and counts; v1 fallback preserves legacy response shape when negotiation is absent. A record is only "accepted" after commit of its chunk.
- **Dedupe and identity:** dedupe and identity resolution occur in the commit transaction per chunk using stable `event_id`/`message_id` (ADR-006); PII stripping and schema validation precede persistence.
- **Admission and backpressure:** per-tenant token buckets for events/s, events/min, events/hour, batches/s and single-record writes, plus byte/memory limits and decompression guards. Exceeding admission returns `429` with `Retry-After`; `413`/`400` problem details cover oversized or malformed input. Limits are admission policy, not claims about hardware capacity.
- **SDK contract:** browser/mobile SDKs keep durable local buffers and stable message IDs; server SDK uses a caller-driven outbox/retry example. Retries use exponential backoff with jitter, honor `Retry-After`, validate receipts before deleting local copies, and never embed admin keys. SDK conformance fixtures cover v2 and v1 fallback.
- **Optional transports:** gRPC/Protobuf or streaming adapters may be added later as alternate front doors with the same validation, dedupe, commit and receipt semantics. They do not replace HTTP JSON as the mandatory baseline.
- **No broker:** HTTP handlers write through the transactional outbox/runtime (ADR-007); downstream consumers never sit on the acknowledgement path.

## Rejected approaches and why

- **gRPC/Protobuf mandatory:** excludes browser-native and simple integrations, forces SDK/proxy rewrites and provides no required capability that HTTP JSON batch plus compression lacks today.
- **Broker-defined ingestion:** makes Kafka/Redpanda/Redis a hidden dependency, complicates tenant auth and receipts, and duplicates the durable log the architecture already defines in PostgreSQL.
- **Bespoke binary protocol:** implementation and compatibility cost across four SDKs for a benefit that needs measurement first.
- **Unbounded decompression or fire-and-forget acknowledgement:** violates INV-R1 and INV-D1; decompression bombs and acknowledged-but-uncommitted events are unacceptable.
- **Receipt v2-only cutover:** would break existing SDKs during migration; v1 fallback remains for the compatibility window.

## Correctness implications

Acknowledged means the chunk's transaction committed. Duplicate retries return duplicate outcomes and create no second event or side effect within the dedupe window; outside the window duplicates are possible and documented (ADR-006). Partial chunk failure must not be reported as full success; receipts identify what committed. Decompression limits, schema validation and PII stripping run before persistence. Stable message IDs and SDK local buffers prevent silent client-side loss, while server-side dedupe handles retry ambiguity.

## Performance implications

JSON parsing and canonicalization are the main transport CPU costs; batching, schema compilation caches and the set-based fast path amortize them. Compression reduces network bytes at the cost of CPU and decompression limits. Bounded chunks keep lock and connection hold times short and reduce the blast radius of a failed batch, at the cost of more transactions per large request. Per-tenant admission prevents noisy producers from consuming all connections, and HTTP avoids an extra broker hop. Streaming/gRPC remain options if measured high-volume producer needs justify them.

## Storage implications

Only committed accepted events occupy the durable log; rejected, duplicate and quarantined records follow explicit quarantine/retention policy and are not counted as accepted. Dedupe rows and batch idempotency metadata add bounded per-event/per-batch bytes (ADR-006). Compression happens on the wire, not in stored event rows; stored canonical events follow ADR-002/003. Request bodies are streamed/bounded and not buffered indefinitely in memory or on disk.

## Operational implications

Reverse proxies and load balancers must allow the required body size, timeouts and `Content-Encoding` while enforcing TLS. Operators monitor admission throttles, chunk failures, decompression rejections, p95 commit latency, duplicate rates and queue/backend pressure. There is no broker to operate. Optional gRPC requires explicit enablement and separate health checks; default deployments stay HTTP-only. Problem details and `Retry-After` must be consistent across nodes.

## Migration implications

The existing HTTP endpoints and receipt contracts remain unchanged; internal ingestion moves behind a service/adapter to the canonical event model, bounded chunk commits and the unified outbox. Existing SDKs require no breaking change; adding gzip/zstd support is opt-in and capability-negotiated. Wire fixtures (`contracts/fixtures/wire.json`, `sdk_pipeline`) become frozen parity gates. Legacy ingestion code is removed only after receipt parity, duplicate semantics, chunk failures and dashboard timeline tests pass (ADR-022).

## Risks

- **R-10 / R-11:** receipt, chunking or response drift breaks SDKs/dashboard; freeze wire fixtures and contract tests.
- **R-14:** compression bombs, oversized JSON or unbounded parsing exhaust memory; enforce streaming decompression and body/row limits.
- **R-22:** transport changes interact with auth, scopes and provider callbacks; security tests and review required.
- **R-07:** ingest throughput still bounded by PostgreSQL commits; role budgets and capacity gates apply.

## Reversal strategy

Transport adapters sit in front of the same canonical ingestion use-case. If compression or chunking causes a regression, disable compression per route/flag or adjust chunk size without changing the wire contract; v1/v2 receipt selection remains. Optional gRPC/streaming can be removed without affecting HTTP clients. Legacy ingestion can serve as fallback while compatibility adapters remain. No producer is forced to a new protocol for rollback.

## Remaining uncertainty / open questions

- Whether any customer segment needs streaming/gRPC and at what measured volume.
- Final decompression ratio/size limits and per-tenant admission defaults (OQ-03).
- Compatible handling of batch idempotency keys in receipts (ADR-006).
- SDK retry/backoff defaults and conformance suite ownership.
- Data residency/TLS termination expectations for hosted deployments.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §6
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-D1, INV-C1, INV-R1, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-005
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-07, R-10, R-11, R-14, R-22
- Related ADRs: [ADR-002](ADR-002-canonical-event-model.md), [ADR-006](ADR-006-bounded-deduplication.md), [ADR-007](ADR-007-durable-consumption.md), [ADR-014](ADR-014-resource-management-roles.md)
- Specifications: `docs/engineering/specifications/ingestion-engine.md`, `specifications/sdk-protocol.md`, `specifications/event-model.md`
- Repository evidence: `docs/sdk-event-catalog.md`, `docs/sdk-verification.md`, `sdks/*`
