> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# CORE-001 completion evidence

- **Task:** CORE-001 — Define canonical event model and versioned domain contracts
- **Completed:** 2026-12-31
- **Acceptance criteria:**
  1. Stable versioned EventEnvelope + rule AST types defined in domain/contracts without IO — **met.** Added pure domain types in `crates/domain` (`event.rs`, `rule.rs`, `canonical.rs`); no I/O/web/DB dependencies beyond existing pure crates.
  2. Canonical JSON serialization/determinism and server-owned field rules covered by round-trip tests — **met.** `crates/domain/tests/core_contracts.rs` covers canonical key ordering, UTF-8 unicode, number normalization, escaping, duplicate-key rejection, property bounds (object root, depth, array length, key length, 32 KB), content-hash stability, raw canonical serialization, envelope round-trip, and producer payload rejection of server-owned fields.
  3. Tenant/org identity fields cannot be overridden by payload data — **met.** `EventDraft` uses `ProducerSubject` (no `customer_id`) and `#[serde(deny_unknown_fields)]`; `tenant_id`, `tenantId`, `organization_id`, `received_at`, `ingest_seq`, `dedupe_disposition`, `quarantine_state`, and `subject.customer_id` payload fields are rejected.
- **Files changed:**
  - `crates/domain/src/canonical.rs` — `CanonicalJson`, `canonicalize()`, strict duplicate-key decode, bounds, canonical raw serialization, `CanonicalError` with stable problem codes.
  - `crates/domain/src/event.rs` — `EventEnvelope`, `EventDraft`, `ProducerSubject`, `ServerFields`, `EventId`, `EventType`, `CustomerId`, `MessageId`, `IngestSeq`, `SubjectRef`, `EventSource`, `SchemaVersion`, `content_hash()`; decode rejects unknown format versions.
  - `crates/domain/src/rule.rs` — `RuleAst` with existing JSON shapes (attribute/event/consent/and/or/not), `PropertyFilter`, typed operators/newtypes; decode enforces engine v1 shape/limits (unknown fields, 100 nodes, depth 8, 20 children/group, 50 attribute/20 event predicates, 1–5 filters, `in` 1–100, count ≤1,000,000, filter/attribute value types, ISO-8601 window 1s–90d, ≤1024-byte string literals).
  - `crates/domain/src/validated_str.rs` — shared validated-string newtype macro.
  - `crates/domain/src/lib.rs` — module wiring and public re-exports.
  - `crates/domain/Cargo.toml`, `Cargo.lock` — chrono/serde_json (raw_value)/sha2 dependencies (all already in workspace lock).
  - `crates/domain/tests/core_contracts.rs` — RED/GREEN contract tests.
- **TDD evidence:**
  - Initial RED: `cargo test -p open-engage-domain --test core_contracts` failed with unresolved new contract symbols/deps before implementation.
  - Review-fix RED: 4 new tests failed on non-canonical number serialization, unbounded direct CanonicalJson decode, unknown format version acceptance, and invalid RuleAst shapes accepted; then GREEN after fixes.
  - Final GREEN: `cargo test -p open-engage-domain --test core_contracts` — 13 passed, 0 failed.
- **Verification commands/results:**
  - `cargo test -p open-engage-domain` — all domain unit/integration tests pass (7 + 13 + 6).
  - `cargo test -p open-engage-contracts` — 13 tests pass (no wire-contract regression).
  - `cargo clippy -p open-engage-domain --all-targets` — clean (workspace deny lints respected).
  - `cargo clippy --workspace --all-targets` — clean.
  - `cargo check --workspace` — pass.
  - `cargo fmt -p open-engage-domain -- --check` — pass.
  - `cargo fmt --all -- --check` — reports pre-existing formatting drift in unrelated baseline files (`crates/storage/*`); no unrelated files were reformatted.
- **Independent review:** Read-only general subagent review returned `needs changes` with four concrete defects (canonical number serialization for large integral floats; RuleAst accepting engine-invalid shapes/limits; unknown envelope format version accepted on decode; direct CanonicalJson decode bypassing property bounds). All four were fixed with RED→GREEN tests and re-verified. A follow-up review check is recorded in the commit notes after fixes.
- **Not verified / limitations:**
  - `content_hash()` implements the event-model §3.4 contract (`SHA-256("v1|" || canonical properties bytes)`). The existing wire-level `ingest_dedupe.content_hash v1` in `crates/engine/src/ingestion/content.rs` hashes a different field set without the prefix and is intentionally unchanged; reconciliation/versioned bridging is deferred to `FMT-001` per spec §15. It is **not** claimed to be wire-compatible with the legacy dedupe hash.
  - Configured raw-retention window validation is deferred to the engine/planner validator because it requires runtime configuration; pure AST decoding enforces the 1s–90d cap.
  - No database/IO integration is part of this task (pure types only).
  - occurred_at future-skew enforcement and PII key stripping are validation concerns for ingestion/persistence tasks, not this pure type task; types carry field contracts only.
