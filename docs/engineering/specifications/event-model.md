# Event model specification

Status: **Recommended** (ADR-002). Defines the canonical logical event envelope, identity,
canonical JSON, schema/format versioning and evolution rules shared by the log, blocks,
ingestion, blocks reader, search, analytics, segmentation and workflows.

Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §4, [ADR-002](../adr/ADR-002-canonical-event-model.md),
[ADR-006](../adr/ADR-006-bounded-deduplication.md), [storage-format.md](storage-format.md),
[storage-engine.md](storage-engine.md), [ingestion-engine.md](ingestion-engine.md),
[security-model.md](security-model.md), tasks `CORE-001`, `FMT-001`, `FMT-004`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and source of truth

- Own the **logical** event envelope, canonical serialization, validation rules, schema
  versioning and registry contracts. The logical envelope is the single source of truth for
  replay, search, analytics and segmentation; all physical representations (row log, Parquet
  blocks, Tantivy segments, projections) derive from it.
- **Not** the physical encoding (see [storage-format.md](storage-format.md)) or the
  acknowledgement protocol ([ingestion-engine.md](ingestion-engine.md)).

Current state [V]: `events.events` (partitioned heap) holds `event_id`, `occurred_at`,
`received_at`, `user_id` (text ≤128), `type` (snake_case ≤100), `properties jsonb` (≤32 KB),
`message_id`, `anonymous_id`, `source`; original wire payloads are normalized by
`crates/engine/src/ingestion/`; a JSON Schema registry `events.event_schemas` exists;
`ingest_dedupe` uses `content_hash v1`.

## 2. Canonical envelope v1

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventEnvelope {
    pub event_id: EventId,             // UUIDv7; client-supplied or server-generated
    pub occurred_at: DateTime<Utc>,    // event time; partition/window key
    pub received_at: DateTime<Utc>,    // server-owned receipt time
    pub event_type: EventType,         // snake_case, 1..=100 chars [V]
    pub subject: SubjectRef,           // canonical customer + external/anonymous refs
    pub message_id: Option<MessageId>, // producer-stable id for bounded dedupe
    pub schema_version: u16,           // 0 = permissive, typed registry otherwise
    pub format_version: u16,           // envelope format version; 1 today
    pub properties: CanonicalJson,     // bounded <= 32 KB, non-PII by policy
    pub source: EventSource,           // http | batch | sdk | import | internal
    pub ingest_seq: Option<IngestSeq>, // internal ordering/lineage (assigned on commit)
}
```

### 2.1 Field rules

- **Server-owned:** `received_at`, `ingest_seq`, tenant/org identity, dedupe disposition and
  quarantine state are assigned by the server. Client payload fields with these names are
  rejected or ignored, never merge into server state (tenant safety).
- **EventId:** UUIDv7 for generated ids; existing UUID v4 values remain valid. Parsing
  accepts canonical hyphenated lowercase form only and normalizes case.
- **OccurredAt:** UTC timestamp; valid range `[1970-01-01, received_at + max_future_skew]`
  (default skew 10 minutes, configurable). Out-of-range values are rejected/per-record
  errors, never silently clamped.
- **EventType:** `^[a-z][a-z0-9_]{0,99}$`; validated at parse; unknown types remain accepted
  unless a strict schema rejects them [V].
- **SubjectRef:** `{ customer_id: Option<CustomerId>, external_id: Option<String>,
  anonymous_id: Option<String> }`; exactly one resolvable reference or one is created/merged
  by identity resolution ([customer-identity.md](customer-identity.md)). `customer_id` is
  internal and never client-overridable.
- **MessageId:** opaque `1..=128` bytes; unique within the dedupe window
  ([ingestion-engine.md](ingestion-engine.md) §4); never used as a primary key across time.
- **Properties:** object root only; `<= 32 KB` canonical encoded bytes; keys `<= 128` chars,
  nesting depth `<= 8`, arrays `<= 1,000` entries; numbers per RFC 8259 / IEEE-754 finite
  only; classified PII keys are rejected/redacted per [security-model.md](security-model.md).
- **Source:** closed enum (`http`, `batch`, `sdk`, `import`, `internal`) stored as text.

## 3. Canonical JSON

One implementation in `domain`/`formats`, no per-consumer encoders.

1. Object keys sorted by UTF-8 byte order (code-point order), no duplicate keys; duplicate
   keys on decode are rejected (configurable strict mode).
2. UTF-8, no insignificant whitespace; escape only `"`, `\` and control chars `< 0x20`
   (`\uXXXX` lowercase hex); non-ASCII emitted as UTF-8, not escaped.
3. Numbers: finite values with an integral value and `abs() < 1e21` use fixed decimal
   notation with no exponent; all other finite values use the shortest round-trip
   representation (scientific notation where needed); `-0` normalized to `0`; `NaN`/`Infinity`
   rejected. Decoding preserves numeric semantics via `serde_json::Number`; content hashing
   must be independent of input formatting.
4. `properties` hashed as `SHA-256("v1|" || canonical_bytes)` for `content_hash v1`-compatible
   dedupe (existing format documented in code, preserved where compatible [V]); a versioned
   prefix allows future canonicalization changes without mis-hashing.
5. Canonicalization is deterministic and covered by property tests (order, unicode
   normalization is **not** applied — bytes are preserved to avoid collisions; callers
   normalize emails/phones before hashing as today [V]).

## 4. Schema registry and evolution

- Registry: `events.event_schemas` keyed by `(event_type, version)` [V]; schema JSON
  compiled/cached; modes `permissive` (default) and `strict` (reject or quarantine per type
  contract, preserving existing behavior [V]).
- `format_version` versions the envelope itself; `schema_version` versions event-type
  properties. A block carries its writer **Arrow/Parquet schema** and a mapping to reader
  schema ([storage-format.md](storage-format.md)).
- **Additive evolution:** new optional properties allowed; new required properties require a
  new schema version and strict-mode opt-in; type changes create a new version never an
  in-place edit. Existing rows are never rewritten for schema evolution.
- **Unknown properties:** preserved in `properties` bytes; readers that project known columns
  still have the raw canonical JSON available.
- **Readers must read all prior `format_version`s** of envelopes and block schemas. A reader
  encountering an unknown future format version fails loudly (`UnsupportedFormatVersion`),
  never partially decodes.
- Promotion of a property to a physical column is additive at seal time
  (`FMT-004`); absent historical values read as null; a backfill re-seal is a new block
  generation, not an in-place mutation.

## 5. Wire-to-envelope normalization (preserved behavior)

Existing `/v1` payload shapes (`identify`, `track`, `page`, `screen`, `group`, `alias`) and
batch items normalize into the envelope without changing the external contract [V]:

| Wire concept | Envelope field | Notes |
| --- | --- | --- |
| `event` / type name | `event_type` | snake_case normalization preserved |
| `userId` | `subject.customer_id` (internal mapping) or `external_id` | Resolved by identity |
| `anonymousId` | `subject.anonymous_id` | Expiry semantics preserved [V] |
| client `timestamp` | `occurred_at` | Skew/missing handled |
| `messageId` | `message_id` | SDK stable IDs |
| `properties` | `properties` | PII stripped before persist [V] |
| `context` | reserved non-PII properties / metadata | Bounded; no secrets/PII |

The canonical event is produced **after** identity resolution/PII stripping/dedupe check so
the committed row and block bytes are identical representations of the same envelope.

## 6. Interfaces (sketch; names provisional)

```rust
pub trait EventCodec {
    fn encode(&self, env: &EventEnvelope) -> Result<EncodedEvent, CodecError>;
    fn decode(&self, bytes: &[u8]) -> Result<EventEnvelope, CodecError>;
}
pub fn canonicalize(value: &serde_json::Value) -> Result<CanonicalJson, CanonicalError>;
pub fn content_hash(env: &EventEnvelope) -> [u8; 32];
pub trait SchemaRegistry {
    fn validate(&self, event_type: &str, version: u16, props: &CanonicalJson) -> ValidationOutcome;
}
```

All types live in `domain`/`contracts` without IO (task `CORE-001`); encoding lives in the
new `formats` crate (`FMT-001`).

## 7. Correctness invariants

- **INV-C1 / dedupe inputs:** `event_id`, `message_id`, canonical `content_hash` are stable
  across retries and representations; re-encoding yields identical bytes/hash.
- **Server-owned identity:** a crafted payload cannot set `tenant_id`/org, `received_at`,
  `ingest_seq`, `customer_id` or dedupe outcome.
- **PII confinement (INV-I3):** classified PII never enters persisted `properties`; vault
  holds it encrypted. Event properties are non-PII by policy [V].
- **No silent coercion:** invalid types/versions/bounds are per-record errors with stable
  problem codes; never truncated or repaired silently.
- **Deterministic canonicalization:** same logical JSON → identical bytes independent of map
  iteration order, locale or host.

## 8. Resource bounds (INV-R1)

- Properties `<= 32 KB` canonical encoded (existing 32 KB column check [V]); full record
  `<= 64 KB` in memory; batch limits 512 KB / 2,500 records [V] enforced upstream.
- Nesting depth/array/key limits above; validation is O(size) with no unbounded recursion
  (iterative or depth-capped parser).
- Schema cache bounded (LRU by `(type, version)`), compiled schema size/count limited.

## 9. Error handling

Typed errors mapped to existing problem-detail codes (`validation_failed`,
`payload_too_large`, `unsupported_schema_version`, `invalid_timestamp`, `duplicate_key`).
Decode errors include offset/field path, never payload content (PII-safe). Rejection/quarantine
preserves existing per-record receipt semantics [V].

## 10. Security

- PII classification list enforced before persistence; keys matching policy are rejected or
  stripped with a receipt warning, never stored in properties.
- Properties never interpreted as SQL/HTML; downstream templating escapes. Logs omit raw
  properties unless explicitly debug-sanitized.
- Tenant scoping: with optional shared tenancy (ADR-019), `tenant_id` is server-owned on
  every row/block and validated at decode; default deployment scope = database.

## 11. Migration requirements

- New logical envelope is additive; existing `events.events` rows map 1:1 (event_id,
  occurred_at, received_at, user_id, type, properties, message_id, source).
- `CORE-001` freezes types; `FMT-001` implements encoding; `FMT-005` row-log schema evolution;
  `FMT-004` promoted columns. Backfill reads existing rows only through the adapter.
- Wire compatibility is preserved (`contracts/fixtures/wire.json` extended for all endpoints).

## 12. Observability

Metrics: records accepted/rejected by reason; canonicalization/hash latency; schema
validation outcomes; unsupported format versions; property-size percentiles. No PII in
labels/traces.

## 13. Test requirements

- Unit: canonical JSON vectors (key order, unicode, numbers, escapes, duplicate keys),
  envelope round-trip, bounds/depth, schema version matrix, content hash stability.
- Property-based: decode(encode(x)) == x over generated valid envelopes; re-encode yields
  identical bytes; server-owned field injection rejected.
- Integration: wire fixture normalization through ingestion (`CORE-001`/`FMT-001`),
  existing payloads unchanged; block read of prior schema versions (`FMT-004`).
- Migration: existing row → envelope adapter fixtures.

## 14. Acceptance criteria

- Stable versioned `EventEnvelope` + rule AST types in `domain`/`contracts` without IO
  (`CORE-001`).
- Canonical serialization determinism and server-owned field rules covered by round-trip and
  property tests (`FMT-001`).
- Tenant/org identity fields cannot be overridden by payload data.

## 15. Open questions / dependencies

- OQ-19/retention does not change envelope layout.
- Canonical JSON hash compatibility with existing `content_hash v1` must be verified against
  current code in `FMT-001` (implementation preserves or explicitly versions it).
- OQ-01 tenant field insertion point for optional shared tenancy (ADR-019).
