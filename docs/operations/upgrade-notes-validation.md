# Upgrade notes validation (PROD-003, populated installation)

Preconditions for LEG-* removal evidence:

1. Populated fixture: create a disposable PostgreSQL 18 database seeded from a
   realistic pre-cutover installation (identity/profiles, events partitions/row
   log, segments, journeys, delivery ledgers, imports, audit chain) using
   `crates/testkit` fixtures (BASE-002 corpus shapes; no PII/secrets).
2. Run operator upgrade notes verbatim (`openengage migrate up`, single baseline
   v1 applies to fresh databases; populated fixture reconciliation checks via
   `schema_ready` and table-count checks). Fresh-vs-upgrade parity is verified by
   `crates/testkit/tests/lifecycle.rs` and `apps/openengage/tests/runtime.rs`.
3. Start app roles with PROD-001 compatibility flags in `legacy` (default),
   verify dashboard reads/parity suites, then flip capabilities to `new`/`shadow`
   per rollback-strategy and re-run parity/shadow checks.
4. Rollback drill: flip capability flags back to `legacy`; confirm legacy
   routes/writers serve unchanged envelopes and new-path intents/rows remain
   readable via documented mapping/bridge tables; disable new lifecycle workers
   without data loss.
5. Record evidence links in the parity gate manifest; unresolved divergences
   block legacy removal (LEG-001..004).

Status: procedure documented and referenced by the PROD-003 parity gate guard;
execution on the populated PG fixture is deferred to final combined
verification (code-first pass; no fabricated pass claims).
