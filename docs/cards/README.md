# Open-Engage v0.1 — Card Index

Cards are executable vertical slices. Every card uses the exact headings
`## Header`, `## Outcome`, `## Contracts`, `## Edge Cases & Failure Modes`,
`## Security & Privacy Controls`, `## Mandatory Real Tests`,
`## Definition of Done (DoD)` and cites test IDs defined in
`docs/specs/06-test-strategy.md` (gate mapping §12 there). Test-first:
write the cited tests, watch them fail, then implement (TDD mandatory).

Ground truth for all cards: single-org (5 scopes exactly: `ingest:write`,
`admin`, `import:manage`, `privacy:erase`, `read`); Rust-first
`crates/{domain,contracts,storage,engine,migrators,connectors,testkit}`,
`apps/{api,worker}`, dashboard embedded in the binary;
SDKs `sdks/web-js`, `sdks/android` (Kotlin), `sdks/ios` (Swift),
`sdks/server-rust`; stock PostgreSQL 18; own `delivery.jobs` queue and journey
state machine; SES required / Twilio required / SendGrid later; signed
webhooks; Meta = v0.2; console read-only v0.1.

## Index

| ID | Title | Priority | Depends on | Status |
|---|---|---|---|---|
| CARD-001 | Monorepo bootstrap & `crates/contracts` source of truth | P0 | — | DONE |
| CARD-002 | Database schema & migrations (stock PG18) | P0 | CARD-001 | DONE |
| CARD-003 | Ingestion API + idempotency ledger + quotas | P0 | CARD-002, CARD-004, CARD-010 | DONE |
| CARD-004 | Identity resolution, merge/unmerge & PII vault | P0 | CARD-002, CARD-010 | DONE |
| CARD-005 | Segment evaluator (dirty-user) + preview/count | P0 | CARD-003, CARD-004, CARD-010 | DONE |
| CARD-006 | Journey runtime (state machine, timers, event waits, A/B, goals) | P0 | CARD-003, CARD-005, CARD-007, CARD-010 | DONE |
| CARD-007 | Delivery: send ledger + SendPolicyGate + SES/Twilio + provider feedback | P0 | CARD-002, CARD-004, CARD-010 | DONE |
| CARD-008 | Destinations: signed webhooks + Destination port + mock | P0 | CARD-002, CARD-007, CARD-010 | DONE |
| CARD-009 | Import/migration engine + provider presets + dry_run/DLQ/parity | P0 | CARD-002, CARD-003, CARD-004, CARD-010 | DONE |
| CARD-010 | Security middleware, audit chain & erasure pipeline (+DSAR, retention) | P0 | CARD-001, CARD-002 | DONE |
| CARD-011 | Dashboard (read-only MVP, expanded in quality reset) | P1 | CARD-003, CARD-005, CARD-006, CARD-007, CARD-010 | DONE |
| CARD-012 | SDK web-js | P0 | CARD-003 | DONE |
| CARD-013 | SDK android (Kotlin) | P1 | CARD-003 | PARTIAL — debug build, unit tests and lint pass. Device validation pending. |
| CARD-014 | SDK ios (Swift) | P1 | CARD-003 | DONE_WITH_CAVEAT |
| CARD-015 | SDK server-rust | P0 | CARD-003 | DONE |
| CARD-016 | Ops: compose, backup/restore drill, metrics/limits, validation spike | P0 | CARD-006, CARD-007, CARD-011 | PARTIAL |

## P0 execution order (topological; dependencies are acyclic)

1. **CARD-001** contracts/bootstrap (no deps — start here)
2. **CARD-002** schema/migrations
3. **CARD-010** security/audit/erasure plane (needs 001+002 only; others build on it)
4. **CARD-004** identity + PII vault
5. **CARD-003** ingestion (needs identity resolution + auth)
6. **CARD-005** segment evaluator · **CARD-007** delivery/gate/providers ·
   **CARD-009** import engine · **CARD-012/013/014/015** SDKs
   (all need only 002–005 as listed; parallelizable after CARD-003)
7. **CARD-008** destinations/webhooks (after CARD-007 gate split)
8. **CARD-006** journey runtime (after segments + delivery)
9. **CARD-011** dashboard read-only (after the APIs it renders)
10. **CARD-016** ops + validation spike publication (last; needs 006+007+011)

Strict order list: 001 → 002 → 010 → 004 → 003 → 005 → 007 → 009 → 008 →
006 → 012 → 013 → 014 → 015 → 011 → 016. (012–015 may run any time after 003;
011 must follow 006.)

## Deferred — OUT_OF_SCOPE_V1 (no card; trigger must fire first)

| Item | Interim in v0.1 | Numeric re-entry trigger |
|---|---|---|
| Nested segment references (depth >1) | flat rules only | v0.1 exit gates pass **and** ≥3 design partners request it in writing |
| Scheduled batch segments | snapshot-to-static (CARD-005) | ≥3 partners **and** median ≥10 manual snapshots/org/month |
| S3 / external object-store export | local-disk CSV export | export dir >80% disk **or** >50 GB exports/month on a reference install |
| Journey/segment simulation (dry-run) | validate endpoint + JSON examples | ≥3 partners **and** ≥10% of partner journey creates fail validation first-try |
| Console authoring UI (builder/editor) | read-only console + API authoring | read-only ships **and** ≥3 partners author ≥20 journeys/org/month via API |
| Meta Custom Audiences adapter | Destination port + signed webhook + mock (CARD-008) | webhook erasure/delete proven **and** ≥1 design partner requires Meta **and** sandbox adapter passes ≤2 days |
| SendGrid adapter | SES only (required) | ≥1 customer on SendGrid **or** SES sandbox/quota blocks onboarding |
| River/pg-boss queue library | own `delivery.jobs` (CARD-002) | >5 generic job kinds **or** >2 queue incidents/30d **or** team requires job UI |
| Redis/Valkey counters | Postgres sharded counters | counter lock-wait p99 >50ms **or** gate p99 >100ms from PG, 3 days |
| ClickHouse / Kafka / NATS / Temporal | Postgres dirty-user + state machine | analytics p95 >3–5s sustained **or** >5–10K eps **or** >5–10M open waiters (per FINAL-ACTION-PLAN §2) |
| PgBouncer / streaming replica | driver pool, single process | >1 app replica **or** >50–100 connections **or** pool-wait p95 >10ms |
| Multi-org hosting on one deployment | single-org binary per deployment | ≥2 independent organisations must share one process with isolated keys |
| Push / in-app / WhatsApp / B2B objects / fuzzy identity / ML optimisation | email+SMS+webhook; deterministic identity | separate roadmap decision after v0.1 exit gates (no numeric trigger in v0.1) |

Banned outright in v0.1 (not deferred): any tenant-isolation model, billing,
and the SDK/toolchain named in the 06-test-strategy §7.4 tombstone
(`SDK-030 REMOVED`). No card may resurrect them without an orchestrator
ground-truth change.
