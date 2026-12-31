# Ingestion protocols, backpressure and deduplication

Research date: 2026-12-31. Scope: transport options, batching, retries, admission control,
acceptance states and dedupe strategies for the ingestion edge. Repository limits and fast
path are **Verified**; no new load tests were run in this goal. Historical ingest numbers
from the archived 2026-12-30 plan are **Measured (historical), requiring reproduction**.

Primary sources: [RFC 9113 HTTP/2](https://www.rfc-editor.org/rfc/rfc9113.html),
[gRPC core concepts](https://grpc.io/docs/what-is-grpc/core-concepts/),
[Protocol Buffers overview](https://protobuf.dev/overview/),
[RFC 1952 GZIP](https://www.rfc-editor.org/rfc/rfc1952.html),
[RFC 8878 Zstandard](https://www.rfc-editor.org/rfc/rfc8878.html),
[RFC 8259 JSON](https://www.rfc-editor.org/rfc/rfc8259.html),
[PostgreSQL protocol](https://www.postgresql.org/docs/18/protocol.html),
[PG PREPARE](https://www.postgresql.org/docs/18/sql-prepare.html),
[PG COPY](https://www.postgresql.org/docs/18/sql-copy.html),
[PG SKIP LOCKED](https://www.postgresql.org/docs/18/sql-select.html).

Aligns with ADR-005 (HTTP JSON mandatory, gRPC optional), ADR-006 (bounded dedupe),
ADR-007 (durable consumption), `specifications/ingestion-engine.md`, `sdk-protocol.md`.

## 1. Current repository limits and behaviour (Verified)

- Endpoints: `/v1/{identify,track,page,screen,group,alias,batch}` with `ingest:write`
  scope; body limit **512,000 bytes**, batch max **2,500 records**, single event max
  **32,768 bytes**, chunk size **250 records** (`crates/engine/src/ingestion/types.rs`).
- Content type/size check → per-record parse/validate → schema check (strict may reject or
  quarantine) → PII classification/stripping → identity resolution/merge → dedupe
  (`events.ingest_dedupe`) → event insert + dedupe upsert + journey signals + segment dirty
  rows + analytics triggers + connector fan-out in the **same transaction**.
- **Receipt v2** per-record results with **v1 fallback** when negotiation is absent.
- **Set-based fast path:** batches of `track` events with known external IDs, no anonymous
  ID or classified keys, all identities resolvable to active/unmerged profiles, and no
  applicable strict schema or connected flow; otherwise the chunk falls back to the ordinary
  path. Speculative fast-path writes roll back on ineligibility. Earlier chunks can commit
  while a later chunk fails, so retries must reuse stable message IDs.
- Admission defaults: 5,000 events/s, 300,000/min, 3.6 M/hour, 120 batch requests/min,
  1,200 single requests/min; counters are sharded and concurrent admissions can race.
  These are admission limits, not a hardware capacity statement.
- SDKs buffer locally (web IndexedDB, iOS/Android persistent stores, server Rust outbox
  example) with stable message IDs.
- **Historical [H]:** sequential fast-path ingestion measured ~8,415 events/s engine time
  (8,187 wall) with 1,000,000 small synthetic events, batch p50 28.35 ms / p95 35.97 ms,
  database growth ~1,124 B/event. This is one narrow workload on a development machine
  (PostgreSQL 18.7, fsync/synchronous_commit on), not HTTP or SDK capacity.

## 2. Transport options

### REST/HTTPS JSON (mandatory, ADR-005)

- Works from browsers, mobile, any language, curl and third parties; the existing wire
  contract and receipt semantics are preserved. JSON is human-debuggable and has no schema
  registry dependency; per-record validation uses the JSON-Schema registry when strict.
- Costs: JSON parsing/serialization CPU, larger payloads than binary, canonicalization needed
  for hashing/dedupe. Over HTTP/1.1, each request needs a connection or keep-alive reuse;
  HTTP/2 multiplexes concurrent streams over one connection
  ([RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)) with per-stream/connection flow
  control and header compression. HTTP/2 removes application-level head-of-line blocking
  but shares TCP loss/backpressure; HTTP/3 is optional infrastructure, not required.
- Always HTTPS in production; `Content-Encoding: gzip | zstd` supported for request bodies
  (gzip per [RFC 1952](https://www.rfc-editor.org/rfc/rfc1952.html), zstd per
  [RFC 8878](https://www.rfc-editor.org/rfc/rfc8878.html)). Require TLS termination at the
  app or an operator proxy; never accept admin keys from SDK clients.

### gRPC unary and streaming (optional later)

- gRPC runs over HTTP/2 and uses Protobuf by default
  ([gRPC concepts](https://grpc.io/docs/what-is-grpc/core-concepts/),
  [protobuf](https://protobuf.dev/overview/)). Unary RPCs fit batch ingest; client-streaming
  or bidirectional streaming fits high-volume producers that keep an ordered stream and need
  flow control and lower per-request overhead. Server-streaming can deliver per-record
  receipts progressively.
- Not mandatory: browsers need gRPC-Web/proxy support, codegen adds SDK surface, and the
  canonical event model stays JSON/Parquet regardless of wire encoding. Keep JSON REST as
  the only required protocol; add gRPC/Protobuf behind the same validation/dedupe/commit
  pipeline when measured client demand exists (`specifications/sdk-protocol.md`).

### JSON versus Protobuf/binary

- JSON: universal, inspectable, existing contracts; parse cost and canonicalization are
  manageable at the current envelope size (properties ≤32 KB).
- Protobuf: compact and fast, schema-evolved by field numbers, but requires schemas/codegen
  and still needs canonicalization if properties content hashes must match JSON clients.
  Properties remain canonical JSON inside the event; Protobuf is only a wire envelope.
- Compression (gzip/zstd) usually closes most of the byte gap for JSON text, at some CPU
  cost; measure both before adding a second protocol.

## 3. Transport strategy per client type

| Client type | Default transport | Batching and connection strategy | Notes |
| --- | --- | --- | --- |
| **Browser (web-js SDK)** | HTTPS REST JSON, batched | Small batches sized to byte/record limits and beacon/pagehide constraints; persistent local buffer (IndexedDB); retry with backoff+jitter on reconnect | Browser controls connection reuse/HTTP2; avoid request compression dependence (support optional gzip if available); never block UI; validate receipt before dropping local copy |
| **Mobile (iOS/Android)** | HTTPS REST JSON, batched | Persistent local store; batch when connectivity/background constraints allow; respect `Retry-After`; exponential backoff with jitter | Assume network loss and app suspension; stable message IDs; avoid tight retry loops on 5xx/429 |
| **Backend/server SDK** | HTTPS REST JSON over persistent HTTP/2 or pooled HTTP/1.1 connections, batched | Typical 250–2,500 records or ≤512 KB; outbox/persistent queue; bounded concurrency; gzip/zstd optional | Server SDK has caller-driven outbox example; synchronous by design. Fast path rewards batches of pre-identified `track` events |
| **Third-party** | HTTPS REST JSON | Smaller batches; strict validation; clear 4xx semantics; retries only on 429/5xx with `Retry-After` | No trust in third-party clocks: `occurred_at` future skew bounded (300 s verified); idempotency via message IDs |
| **Bulk imports** | Separate import job/path, not public ingest | File upload → bounded server-side staging (e.g. COPY into staging) → validation → domain writes; resumable cursor, rate-limited | Must preserve row-level errors, provenance, privacy removal and side-effect policy; not raw writes to `events.events` from clients |
| **High-volume producers** | Batched HTTPS REST first; optional gRPC/Protobuf streaming later | Long-lived HTTP/2 connections, zstd request encoding, client-side micro-batching; server micro-batches into 250-record chunks | Optional tier; requires same commit/dedupe boundary and quotas |

## 4. Client batching, server micro-batching and adaptive batching

- **Client batching** amortizes TLS/HTTP overhead and PostgreSQL commit/fsync cost. Size is
  bounded by bytes (512 KB) and records (2,500); latency SLO may force smaller batches. Send
  events with stable message IDs; never hold admin keys in a client.
- **Server micro-batching** splits a large request into bounded transactions of ≤250 records
  (already the fast-path chunk size, verified) so one request cannot hold a connection/locks
  for long. Each chunk commits independently; per-record results are returned honestly
  (partial success). If a later chunk fails after earlier commits, the client retries the
  same logical IDs; bounded dedupe suppresses duplicates within the window.
- **Adaptive client batching:** start at a conservative batch size; grow on sustained
  success and acceptable latency; shrink on `429`, `503`, timeouts or `Retry-After`. Use
  exponential backoff with **jitter** (full/equal jitter) and a retry budget/circuit breaker
  to avoid thundering herds. Never drop local events on ambiguous failure; only after a
  validated receipt (or explicit terminal 4xx per record) does the local buffer delete them.
- **Server-side adaptive admission:** token buckets per tenant for events/s, events/min,
  events/hour, batch requests/min and single requests/min; byte-based in-flight budgets;
  bounded queues sized in bytes, not unbounded tasks. When a limit is hit return `429` with
  `Retry-After`/rate headers; do not accept work you cannot commit in bounded time.

## 5. Flow control, backpressure, quotas and fair scheduling

- **Network flow control:** HTTP/2/gRPC flow control limits in-flight bytes per stream and
  connection; read and validate bodies incrementally rather than buffering without bound.
- **Admission before work:** authenticate, enforce body size and content-type, enforce
  decompression limits (compressed ≤512 KB; absolute decompressed cap and expansion ratio;
  stream-decompress with counting, reject before full buffering), then per-tenant token
  buckets and a byte-bounded queue. Admission is not hardware capacity; quotas keep one
  client/tenant from consuming all connections/CPU.
- **Decompression bombs:** cap decompressed bytes (e.g., 2–8 MB configurable, at least the
  largest legitimate batch expansion of 2,500 × small events), cap ratio, cap decompression
  concurrency and CPU time per request/tenant; reject with `413`/`400`. Zstd window limits
  and gzip stream bounds apply. Never trust declared uncompressed size.
- **Fair scheduling:** in the default single-org deployment there is one tenant, so fairness
  is across request classes (interactive single events vs bulk batches vs imports) and
  connections. In optional shared multi-tenant mode (ADR-019), use weighted round-robin or
  per-tenant concurrency caps; imports and analytics/backfills are lower priority and
  globally admitted. Reserve connection/worker budget for ingest so compaction or analytics
  cannot starve commits (ADR-014).
- **Backpressure propagation:** if the DB pool is saturated or lock waits exceed a
  threshold, fail fast with `429`/`503` + `Retry-After` instead of queueing unboundedly;
  bounded retries inside server (`TX_RETRY_MAX_ATTEMPTS = 8`, linear 10 ms backoff for
  deadlock/serialization/lock timeouts, verified) must not multiply into retry storms
  across layers.

## 6. Event acceptance lifecycle

States are distinct; only **committed** is acknowledged as durable:

| State | Meaning | Durable? | Notes |
| --- | --- | --- | --- |
| **received** | Request bytes accepted and parsed enough to authenticate/limit | No | Body may still be streaming; compression limits enforced |
| **validated** | Per-record envelope, size, type regex, schema and PII policy checks passed | No | Strict-schema violations become per-record errors/quarantine |
| **queued** | Admitted inside a bounded in-memory/transaction chunk | No | Crash loses queued work; client has not received ack |
| **persisted** | Rows written inside an open transaction (event, dedupe, signals, dirty rows, outbox) | Not yet (uncommitted) | Rollback removes them; invisible to other sessions |
| **committed** | PostgreSQL transaction committed with `synchronous_commit = on` and `fsync = on` | **Yes** (primary) | The acknowledgement boundary; receipt v2 per-record success emitted after this |
| **replicated** | Committed transaction shipped to a standby/archive per operator config | Operator-defined | Primary ack does not wait for replica unless synchronous mode is configured; RPO depends on operator durability |
| **downstream-processed** | Outbox/queue consumers applied the event to projections, segments, search, journeys, delivery, integrations | Eventually consistent | Asynchronous, at-least-once with idempotent effects; lag and freshness are metrics |

A response that says success before **committed** violates the durability invariant
(`SYSTEM_INVARIANTS.md`). A per-record error or duplicate means no side effect from that
record beyond dedupe evidence.

## 7. Deduplication strategies

| Strategy | Mechanism | Correctness boundary | Storage / cost (modelled) | Failure modes |
| --- | --- | --- | --- | --- |
| **Exact event-level, bounded window (current)** | `events.ingest_dedupe`: PK `event_id`, unique partial `message_id`, 32-byte content hash v1; default expiry 24 h (verified) | Duplicates within window are rejected/returned as duplicate; after window duplicates are possible (documented non-guarantee) | Row ~150–260 B/event plus 3 indexes (**Modelled**). At 1 M events/s a 24 h window holds 86.4 B rows → ~13–22 TB before bloat (**Calculated** from assumptions); vacuum/delete lag matters | Cleanup lag extends effective window; unique `message_id` conflicts with different content; clock/expiry races; table bloat and index WAL |
| **Batch idempotency** | Client sends a batch/request idempotency key; server stores key → batch result/receipt for a TTL | Retrying the same batch returns the stored result; protects whole-batch retries; not a substitute for per-event dedupe across different batches | Small: one row + receipt reference per batch (hundreds of bytes to a few KB per batch, not per event) | Receipt retention/TTL; partial-success retries still need event-level IDs; key sprawl if clients generate new keys per retry |
| **Producer sequences** | Each producer/session has a monotonic sequence; server tracks expected/seen ranges and rejects/orders duplicates or gaps | Strong per-producer ordering and duplicate detection; requires sticky producer identity and ordered delivery; window can be bounded by sequence lag | Per-producer checkpoint/window state, not per event (much cheaper at volume); gap buffer for out-of-order | Producer restarts/resets (sequence reset handling), multi-producer concurrency, gaps blocking progress, reordering needs buffering |
| **Exact global dedupe** | Retain every event_id/message_id forever | Exact-once ingestion across all time | Unbounded storage; rejected (ADR-006) | Cost grows forever; violates retention/erasure expectations |
| **Content-hash dedupe only** | Hash canonical payload + identities; treat same hash as duplicate | Dedupe client-generated repeats without stable IDs | Per-hash index; hash collisions negligible with SHA-256; different events with same content collapse | Legitimate identical events (same user, type, properties, timestamp) could be collapsed; needs event_id/time salt; current schema uses hash as additional evidence, not sole key |

Recommendation (ADR-006): keep **bounded event-level dedupe** (event_id + message_id +
content hash, 24 h default, configurable per tenant) as the contract; add **batch
idempotency** as an optional request-level optimization; add **producer sequences** for
high-volume streaming producers later if they need ordering beyond the dedupe window. Make
dedupe storage lifecycle explicit: expiry cleanup in bounded batches, partition/prune old
rows where possible, and measure dedupe bytes/vacuum at target rates. Document that
duplicates after the window are possible and never promise exactly-once delivery.

## 8. Protocol security and compatibility notes

- Auth via API key scopes (`ingest:write`); public/client keys must be ingest-only; never
  accept admin keys. Rate-limit per key/tenant; log request id without sensitive payloads.
- Preserve **receipt v2 + v1 fallback** negotiation; changing per-record status or counts is
  a contract change for SDKs. New protocols (gRPC) must emit equivalent per-record results.
- Canonical JSON handling must follow RFC 8259 number/string rules; reject NaN/Infinity and
  enforce property depth/size; strip/classify PII keys before storage; preserve event
  ordering fields (`occurred_at`, `message_id`, `source`) exactly.
- Request bodies may be compressed only with documented encodings; unknown encodings return
  `415`; oversized or undecodable bodies return `413`/`400` before transaction work.

## Recommendation / unresolved questions

1. Keep **HTTPS REST JSON batch** as the mandatory protocol with gzip/zstd request encoding,
   receipt v2 and v1 fallback, 512 KB / 2,500 record limits, 250-record server chunks and
   the set-based fast path. Add gRPC/Protobuf/streaming only as an optional later tier
   behind the same validation/dedupe/commit pipeline (ADR-005).
2. Enforce admission, byte-bounded queues and decompression limits **before** database work;
   propagate backpressure with `429`/`Retry-After`; keep per-tenant fairness hooks ready for
   shared tenancy (ADR-014/019).
3. Keep bounded event-level dedupe with explicit window contract; add batch idempotency as
   an optional extension and producer sequences only for measured high-volume streaming
   needs (ADR-006). Measure dedupe storage/vacuum at 24 h × target rate.
4. **Unresolved:** decompressed size/ratio caps and status codes; whether batch idempotency
   is required for first release; producer-sequence protocol and ordering semantics; gRPC
   adoption trigger; admission-limit formula per hardware envelope (`capacity-model.md`);
   cleanup/index strategy for dedupe at high rates; behavior when `received_at`/client
   clock skew exceeds 300 s.
