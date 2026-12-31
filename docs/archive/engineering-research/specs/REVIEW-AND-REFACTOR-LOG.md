---
title: "Open-Engage — Review & Refactor Log (Adversarial Audit, Stack Pruning, Direct Refactor)"
date: 2026-12-28
status: "Orchestrator cross-check gate — final deliverable"
ground_truth:
  - "Single-tenant (MULTI_TENANCY = OUT_OF_SCOPE_V1)"
  - "Rust-first single binary / single container"
  - "Canonical contracts in crates/contracts"
  - "SDKs: web-js, android (Kotlin), ios (Swift), server-rust; no Flutter/Dart"
---

# Review & Refactor Log

## 1. Readiness Verdict

**`READY_TO_BUILD`** — Day-1 coding may start on CARD-001/002 in parallel with the P2 validation spike (CARD-016). The specs, DDL, cards and test gates are mutually consistent after this sweep; the remaining unknowns are measured-performance items and tooling pins listed in §5, none of which block writing the first vertical slice.

The five highest-severity flaws found and resolved in this pass:

1. **Multi-tenancy was baked into every layer** (725 `workspace_id` hits across specs/cards at sweep start, `app.workspaces` table, 27 API scopes, workspace-bound cursors/HMAC inputs/AAD, per-workspace quotas, RLS section). Per the new non-negotiable ground truth (single company self-hosting one instance), all of it was removed: DDL drops `app.workspaces` and every tenant column, PKs/uniques/indexes were re-shaped tenant-free, endpoints were re-scoped to exactly five scopes (`ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`), and re-verified (`workspace_id` = 0 in `01`/`02`/`03`/`04`/`06`/cards; `pglast` 178 statements).
2. **Missing tables blocked implementation** (`app.idempotency_keys`, `app.import_jobs/import_files/import_errors`, `events.event_quarantine` naming drift, `app.api_keys.scopes` CHECK allowing only 4 legacy scopes). All tables were added to `02-database-schema.sql` (45 `CREATE TABLE`), the quarantine name was canonicalized to `events.event_quarantine`, and the scopes CHECK now enforces exactly the five scopes (the intermediate 27-scope reconciliation from the prior pass was collapsed to the new 5-scope model).
3. **Policy/scope contradictions with functional consequences:** (a) the last-mile gate was applied to webhooks/ad-sync (frequency caps/quiet hours on delivery callbacks breaks the feedback loop) — split into `SendPolicyGate` (messages) and `ActivationPolicyGate` (consent + suppression + erasure only, destinations); (b) DSAR export scope conflict (`admin` in 01/06 vs `privacy:erase` in 04) — ruled **create/poll = `admin`, download = `read`** (unguessable export id + 7-day expiry + audit), 04 fixed to match; (c) retention-purge "owner role" clause contradicting the scope-only model — deleted (both dry-run and execute require `privacy:erase`); (d) `/metrics` auth — ruled **`read` unless `OPENENGAGE_METRICS_PUBLIC=true`**, `OPENENGAGE_METRICS_TOKEN` removed; (e) webhook redirects — ruled **follow ≤3 hops with per-hop SSRF re-validation** (01 `§10.4` aligned to 04).
4. **Stale SDK/language stack (Go server SDK + Flutter placeholder + `packages/*`)** conflicted with the locked Rust-first monorepo and the banned-SDK rule. Replaced with `crates/contracts` as the single source of truth and the SDK set `sdks/web-js`, `sdks/android` (Kotlin), `sdks/ios` (Swift), `sdks/server-rust`; wrote `05-ui-ux-and-sdks.md` (967 lines) with verbatim wire signatures, bounded offline queues, backoff, identity-ack ordering and consent semantics; `06-test-strategy.md` now carries `SDK-001…015` (web), `SDK-020…029` (Android), `SDK-040…049` (iOS), `SDK-060…069` (server-rust) with `SDK-030` tombstoned ("REMOVED (Flutter banned — see audit)"); 05's proposed `SDK-401…434` labels were ruled superseded (canonical IDs live in `06` §7; uncovered scenarios must be registered in `06` before cards cite them).
5. **Broken math and impossible gates** in the prior roadmap: "13–27 core-min per rule" was a unit error (correct: 13–27 min wall-clock on 8 cores = 108–217 core-min); T0/T1 storage ranges understated the top of the range; the DuckDB trigger (>10–50M rows) fired within hours at 1K eps; segment preview p95 ≤3 s was impossible by raw scan over 2.59B rows/30 d; ingest ack p95 ≤150 ms collapsed without micro-batching; RTO claims conflicted with the 2.6 TB envelope. All restated with recomputed numbers: 30 d at 1K eps = 1.3–2.6 TB raw (+ backups/WAL ≈ 3.8–4.4 TB, ≥4 TB NVMe or separate backup target), dirty-user evaluation is **one indexed pass per user per batch** (`count(*) FILTER`, never per-rule queries), preview = sample + membership/rollup count with exact async `estimate: true`, micro-batch ≥50 events/tx is mandatory, exit triggers are behaviour-based (p95 >3 s for 3 days, >0.5–1 TB events, >30% DB CPU/IO).

## 2. Stack & Tooling Prune Matrix

| Component / Tool | Decision | Rationale | Numeric Re-Entry Trigger |
|---|---|---|---|
| PostgreSQL 18 (stock image, 18.7) | **KEEP** | Only stateful system; transactions, SQL, queue, events, profiles, ledger, audit, counters | n/a — baseline. Pin 18.x; re-evaluate at PG 18 EOL (PG 19 released 2026-11-19) |
| One Rust binary `openengage` (`serve` = API+worker+scheduler, one process) | **KEEP** | Single-container default; dashboard embedded; no microservice sprawl | n/a — subcommands `api`/`worker` optional for scale-out only |
| crates/domain, crates/contracts, crates/storage, crates/engine, crates/migrators, crates/connectors, crates/testkit + apps/api|apps/worker libs | **KEEP** | Acyclic DAG (domain zero I/O; contracts pure DTO/schema; SQL only in storage/migrators; engine never imports concretes) | n/a |
| `delivery.jobs` own outbox/queue + journey state machine (Postgres) | **KEEP** | Transactional enqueue, lease fencing, timers/event waits covered natively; zero required libraries | n/a |
| Partitioned `events` table (daily, DROP PARTITION retention) | **KEEP** | 30-day retention is O(1); per-user timelines via `(user_id, occurred_at)` | n/a |
| Postgres sharded time-bucket counters | **KEEP** | Atomic caps/quotas without a cache daemon | → Valkey at trigger below |
| JS SDK (web-js) | **KEEP** | First-15-minutes wedge; offline queue + identity-ack ordering | n/a |
| Amazon SES (email, required) | **KEEP** | Required email path; bounce/complaint loop into suppression/caps | n/a |
| Twilio (SMS, required) | **KEEP** | Second channel proves adapter/gate/ledger | n/a |
| Signed outbound webhooks + Destination port + mock | **KEEP** | Proves activation + erase→delete without an ad account | Meta adapter re-entry below |
| `/metrics` + JSON logs + pgBackRest recipe | **KEEP** | SLOs, queue lag, dead tuples, restore drill without a collector | OTel only at trigger |
| `LISTEN/NOTIFY` (wake-up hint only) | **KEEP** | Optional latency hint; polling is the truth (8 KB cap, no replay) | n/a |
| DuckDB / `pg_duckdb` + Parquet | **DEFER** (first analytics add-on) | MIT, zero-daemon bridge; pg_duckdb needs custom PG image, embedded needs Parquet lifecycle | Analytics/preview p95 >3 s for 3 consecutive days, or analytics >30% PG CPU/IO at peak, or events >0.5–1 TB, or rollup lag >5 min (row-count triggers retired — they fired within hours at 1K eps) |
| Valkey (BSD-3) | **DEFER** | Redis 8 is AGPL/RSAL/SSPL — excluded; Valkey is the only acceptable cache daemon | Counter lock-wait p99 >50 ms, or policy-gate p99 >100 ms attributable to PG, or counter writes/autovacuum/WAL >20–30% DB load, or >1 replica needs shared exact caps (3 consecutive days) |
| NATS JetStream (Apache-2.0) | **DEFER** | First bus when fan-out/replay is real; Postgres outbox remains source of truth | >2 independent durable consumer groups, or replay needed >24 h, or outbox polling/cleanup >20% PG CPU/IO, or backlog >10K pending rows / oldest >30 s |
| ClickHouse (+ Keeper when replicated) | **DEFER** (Profile L) | Dedicated OLAP; separate server/Keeper/backups tax | Analytics p95 >3–5 s under >10–20 concurrent heavy queries, or sustained >5–10K eps, or >100M events/day, or multi-TB history, or freshness <1 min required |
| Apache Kafka | **DEFER** (Profile L) | Heaviest option; ecosystem/connectors only | Kafka wire API/connectors are a hard requirement, or NATS measured insufficient |
| Redpanda | **KILL as default** | License ambiguous (live RCL 50-core cap vs repo BSL core) + Enterprise tiered storage; never describe as Apache-2.0 | Only if the deploying org accepts RCL and does not need tiered storage; never in default compose/docs |
| Temporal | **DEFER** (Profile L) | Small deploy = server + UI + admin-tools + 2 PG DBs, no HA, fixed shards, 51,200-event history | Journeys need arbitrary durable code/versioning/replay, or open waiters >5–10M, or ≥2 duplicate/stuck-timer incidents in 30 days after fencing tests |
| Restate | **KILL** | BUSL-1.1 (not OSI), own non-Postgres store | Only if it becomes Apache-2.0 and a second store is acceptable |
| DBOS Transact | **DEFER** (watchlist) | MIT library, but OSS multi-worker recovery needs commercial Conductor | Workflows-as-code becomes a hard requirement and single-node recovery is acceptable, or OSS HA recovery ships |
| ScyllaDB / Apache Cassandra | **DEFER** (Profile L) | 1M–10M profiles are trivial for Postgres; ScyllaDB is source-available (Never Customers, 10 TB/50 vCPU), so prefer Cassandra 5.x or sharded Postgres | >50–100M profiles or >1B lifetime events **and** profile p99 read >50 ms (3 days) or vacuum cannot hold dead-tuple ratio <20% |
| Redis 8 | **KILL** | Tri-license AGPLv3/RSALv2/SSPLv1 fails the permissive allowlist | None — use Valkey if a cache daemon is ever needed |
| TimescaleDB | **KILL** | Apache-2.0 + TSL split: compression, CAGG refresh, retention policies are TSL-only | Only if the license becomes permissive for used features; operators may self-install unsupported |
| MinIO | **KILL** | AGPL-3.0, archived/unmaintained, source-only; third container | None — local disk default; external S3-compatible endpoint optional |
| River OSS / pg-boss / pgmq as required queue | **DEFER** (optional behind `JobQueue`) | River is Go-only + MPL-2.0 + paid Pro features; pg-boss is Node-only with slow defaults; neither may be required by the Rust binary | >5 generic job kinds, or >2 queue-maintenance incidents in 30 days, or hard requirement for a job UI — then evaluate a Rust-native adapter (new `[UNVERIFIED]` candidate required) |
| SendGrid adapter | **DEFER** (v0.2) | Duplicates SES certification; SES+Twilio+webhooks already prove adapters | Customer already on SendGrid, or SES sandbox/quota blocks onboarding |
| Meta Custom Audiences | **DEFER** (v0.2) | Fourth external API (business app/token, session batching, consent/delete); webhook Destination proves activation now | Golden path green **and** a design partner requires Meta **and** sandbox adapter passes ≤2 days |
| PgBouncer | **DEFER** (Profile M optional) | Driver pool suffices for one process | >1 app replica, or >50–100 app connections, or pool-wait p95 >10 ms |
| pg_cron / pg_partman / pg_duckdb / pgmq extensions | **DEFER** (operator-owned custom image) | Stock `postgres:18` excludes them; app worker does partition maintenance (~50 lines); mature fallback exists in-core | Operator on self-managed PG prefers DB-side maintenance, or >2 partition-maintenance bugs in 30 days (pg_duckdb: analytics trigger above) |
| OpenTelemetry Collector | **DEFER** | Prometheus text + JSON logs suffice for v0.1 | Operator needs OTLP export or multi-process trace debugging |
| Streaming read replica | **DEFER** (Profile M recommended) | Second PG instance + lag monitoring; primary CPU is the trigger | Primary CPU >60–70% sustained from reads (3 days), or production standby RTO/RPO required |
| External S3-compatible endpoint | **DEFER** (optional config) | Local disk default; ObjectStore port | Operator configures endpoint for backup/PITR archive or exports beyond local retention |
| Kubernetes / Helm | **DEFER** (Profile L) | Blocks solo self-hosters; Compose is the v0.1 contract | Enterprise GA / Profile L topology adoption |
| pgrust | **WATCHLIST** (not adopted) | AGPL-3.0; v0.4-beta; single maintainer; open SIGSEGV/corruption/OOM issues | Production-ready + license resolution + own 1–2 week spike gates (see `oss/pgrust-evaluation.md`) |
| Flutter / Dart SDKs | **KILL** | Banned by ground truth; native set is web-js + Android Kotlin + iOS Swift + server-rust | None |

## 3. Defect & Refactor Ledger

| File / Card | Severity | Defect Found | Exact Fix Applied |
|---|---|---|---|
| `00-SPEC-INDEX.md` | P0 | Entire index encoded multi-tenancy (27 scopes, `workspace_id` everywhere, `GET /v1/workspaces`, Go/Flutter SDKs, `packages/*`) | Rewritten to Revision 3: single-tenant lock, 5 scopes, Rust crates/one binary, SDK set incl. Android/iOS specs, tables without tenant columns, doc map incl. `05`/`06`/`07`/reconciliation/review logs |
| `01-api-contracts.md` §10.4 + §10.1 | P0 | Redirects "not followed; 3xx = failure" contradicted 04's max-3-revalidate SSRF rule | Aligned to **follow ≤3 hops, every hop re-validated** per 04 §7; missing `Location`, >3 hops, or failed validation = permanent failure |
| `01-api-contracts.md` §6.7–§6.9 | P0 | DSAR scope conflict (create/poll `admin` vs `privacy:erase`; download wording ambiguous) | Ruled: **create/poll = `admin`, download = `read`**; §6.9 parenthetical corrected; 04 G7/G7b/G8 + §2.1.1 aligned |
| `01-api-contracts.md` §11.4 | P1 | Retention purge required `owner` role in addition to scope (contradicted scope-only model) | Owner clause deleted; `privacy:erase` alone gates dry-run and execute; errors updated |
| `01-api-contracts.md` §5.1 | P1 | Web surface omitted `screen`/`group`/`alias`; envelope `type` listed only 3 of 6 types; `consent(input)` shape undefined; `library.name` values unrecorded | Added 3 function rows, widened envelope `type` to six values, defined `ConsentInput` shape (`channel`/`purpose`/`status` per §6.10), recorded the four SDK `library.name` strings |
| `01-api-contracts.md` §3/§12/§15/§14 | P1 | Pre-sweep references to `packages/contracts/limits.json` and Go SDK section | Replaced with `crates/contracts/limits.json`; §5.2 generic server-SDK contract (R2); granular rate-limit bucket labels retained as bucket names only (scopes are the 5 above) |
| `02-database-schema.sql` | P0 | `app.workspaces` + `workspace_id` in every PK/unique/index; `api_keys.scopes` CHECK allowed only `ingest/read/admin/export`; missing `app.idempotency_keys`/import tables | Dropped workspaces table and all tenant columns; re-shaped PKs/uniques tenant-free; scopes CHECK = exactly the 5 scopes; added `app.idempotency_keys`, `app.import_jobs/import_files/import_errors` (from 03 §7.1), `events.event_quarantine`, `identity.key_destruction_ledger` (45 `CREATE TABLE`, 178 statements, `pglast`-parsed) |
| `02-schema-notes.md` | P1 | Tenant-leading index plans, per-tenant audit chain, file-ledger variant, no-org-entity justification missing | Rewritten to single-org forms; §13 traces (concurrent identify merges; erasure walk) prove no lost traits/dangling aliases/orphaned PII against the schema |
| `03-migration-and-import.md` | P0 | `workspace_id` in import DDL/uniques/advisory lock/concurrency; unbounded importer; no rollback mechanism; `imports:read/write` scopes | Scrubbed to single-instance (`'imports:single'` lock, caps 2/4, `import:manage`, `(idempotency_key)` unique, `(import_id,file_index,row_number,error_code)`); §6.7 bounded streaming (row/line/file caps, CSV/NDJSON only, zip/gzip → 415); rollback = `source='import'` + `__import_id` purge sketch (no endpoint); `import_duplicate_file` (422) added |
| `04-security-and-reliability.md` | P0 | Tenant-isolation section (L1–L4, RLS), workspace-bound cursors/HMAC/AAD, 25 scopes, legacy file-path key-ledger env var, `OPENENGAGE_METRICS_TOKEN`, Go-only code blocks | Rewritten single-org: principal without workspace, server-signed cursors without tenant binding, AAD/HMAC tenant-free, 5 scopes, single `OPENENGAGE_KDL_DSN`, metrics token deleted, language-neutral algorithms |
| `04-security-and-reliability.md` §7 | P1 | SSRF code drift (`blocked_url` variants), incomplete deny ranges | Canonical `422 destination_url_blocked`; widened deny ranges (0.0.0.0/8, 100.64/10, fe80::/10, 224/4, 240/4, IPv4-mapped IPv6); per-hop re-validation max 3; 65,536 B response cap |
| `04-security-and-reliability.md` §2.2 | P1 | "Read-only mirrors" contradicted dashboard action POSTs (preview/purge/replay/erasure-create) | Amended to enumerated mutations requiring scopes + CSRF; console still has no authoring endpoints |
| `05-ui-ux-and-sdks.md` (§6) | P1 | Proposed `SDK-401…434`/`UI-401…415` IDs conflicted with canonical `06` ranges | Ruling note inserted: canonical IDs are `06` §7 (web `001–015`, android `020–029`, ios `040–049`, server-rust `060–069`); 401-series are superseded labels — register uncovered scenarios in `06` before cards cite them |
| `06-test-strategy.md` | P0 | Test ids pinned to old Go/Flutter SDK suites, 27 scopes, tenant-isolation framing, impossible preview/DuckDB triggers, wrong provider-webhook status, vague happy-path tests | Rewritten single-org/Rust-first: `SDK-030` tombstone, 5-scope suites, behaviour triggers, preview=sample+count (exact async), persist-failure = `503 service_unavailable` (never 2xx before persist), every test as Fixture→Action→Negative→exact assertions (see §3 of this log's inputs) |
| `06-test-strategy.md` (INT-080) | P2 | "profile/workspace TZ" wording | "profile TZ" |
| `07-runtime-and-workspace.md` §7 | P2 | Cross-file instruction list left open after sweep | Banner added: applied (00 rewritten; 01/02/03/04/06 scrubbed, re-verified by grep + pglast; 05 created; cards created) |
| `docs/cards/CARD-001…016`, `README.md` | P1 | No cards existed at sweep start | Created 16 crisp cards + index; verified all 7 mandatory headings in order, acyclic DAG, every card-cited test ID defined in `06`, every defined test row cited (sole exemption: `SDK-030` tombstone) |
| `docs/research/04-NEEDS-AND-MINIMAL-STACK.md` | P0 | pgBackRest license cell "PostgreSQL License"; `Inngest/Hatchet/Trigger.dev/Windmill — SSPL/MIT mixes`; stale math cells | pgBackRest → **MIT**; license cell → exact per-project licenses; math cells corrected (core-min unit, T0/T1 storage, preview semantics, micro-batching mandate) + Revision 3 banner |
| `docs/research/oss/existing-ceps.md` | P1 | Dittofeed ClickHouse "~1 GB" (actual 2048 MB); "latest release v0.23.0" (latest stable vs alpha.21); Mautic #2667 closure misattributed to maintainers; Unomi "latest tag"; Mautic #8261 version context missing; #14369 read as intrinsic ceiling | All corrected with primary-source citations (see `02-oss-audit.md` ledger) |
| `docs/research/oss/infrastructure-blocks.md` | P0 | "Recommended Building-Block Stack" marked ClickHouse/Kafka/Temporal Adopt (Revision-1 scale stack presented as v0.1); Redpanda BSL claim called "superseded" | Phase-2+ banner added; roles relabelled Deferred (steps 4/5/J); Redpanda license recorded as ambiguous (RCL live docs vs repo BSL core + docs glossary); Jitsu version updated to 2.15.0-beta.160 |
| `docs/research/oss/pgrust-evaluation.md` | P1 | Decision line said "Keep Postgres + ClickHouse + Temporal + Redpanda + Redis" | Replaced with Revision-3 stack pointer (PostgreSQL 18 only; scale stack = Profile L) |
| `docs/research/minimal/postgres-core-capabilities.md` | P1 | "First exit ramp: TimescaleDB" (TSL-only features) | Ramp replaced with DuckDB/pg_duckdb + Parquet → ClickHouse; TimescaleDB demoted to explicit TSL opt-in |
| `README.md` (public) | P1 | Roadmap/envelope copy promised mobile, scheduled lists, ad sync, "end to end" erasure without qualifications; "growing companies" ICP | Reworded: web+server today (mobile next), static lists/snapshots, webhooks now/ad sync next, DSAR + backup-qualification wording, engineering-led 100K–1M+ ICP, "first release includes / not yet" block with envelope + 15-minute quickstart pointer. Verified: no company/vendor/architecture terms |

## 4. Card Graph Adjustments

**Created (16 cards + README index).** Previously `docs/cards/` was empty. The set was designed as crisp vertical slices with no duplicate or oversized cards:

- **Split:** delivery is separated into CARD-007 (send ledger + `SendPolicyGate` + SES/Twilio + provider feedback) and CARD-008 (destinations/webhooks + `Destination` port + mock), so the gate split is executable and testable independently. Templates/messages are folded into CARD-007; static/snapshot/export into CARD-005; provider presets + webhook receiver into CARD-009/CARD-007 respectively.
- **Merged/pruned:** 30 reserved slots → 16 cards. No cards were created for `OUT_OF_SCOPE_V1` items (Meta adapter, SendGrid-required, nested segment refs, scheduled batch segments, S3 export, simulation, console authoring UI, mobile push/in-app/WhatsApp channels as v0.1 builds, SSO, multi-region). Deferred items with numeric triggers live in `docs/cards/README.md` only.
- **Pruned from the graph:** Flutter/Dart cards (banned), Go server-SDK card (replaced by CARD-015 server-rust), workspace-scoped cards, and any card depending on a required queue library.
- **Verified:** every card has the 7 mandatory headings in order; every card-cited test ID is defined in `06-test-strategy.md`; every defined test row is cited by a card (sole exemption: the `SDK-030` tombstone); dependency graph is acyclic (machine-checked).

**Clean P0 execution order (DAG):**

```text
1. CARD-001  Monorepo bootstrap & crates/contracts (no deps)
2. CARD-002  Database schema & migrations              [depends: 001]
3. CARD-010  Security middleware, audit chain & erasure [depends: 001, 002]
4. CARD-004  Identity resolution, merge/unmerge & PII vault [depends: 002, 010]
5. CARD-003  Ingestion API + idempotency ledger + quotas [depends: 002, 004, 010]
6. Parallel after CARD-003:
   - CARD-005  Segment evaluator (dirty-user) + preview/count     [003, 004, 010]
   - CARD-007  Delivery: send ledger + gate + SES/Twilio          [002, 004, 010]
   - CARD-009  Import/migration engine + provider presets         [002, 003, 004, 010]
   - CARD-012  SDK web-js (P0)                                     [003]
   - CARD-015  SDK server-rust (P0)                                [003]
   - CARD-013  SDK android/Kotlin (P1)                             [003]
   - CARD-014  SDK ios/Swift (P1)                                  [003]
7. CARD-008  Destinations: signed webhooks + mock      [depends: 002, 007, 010]
8. CARD-006  Journey runtime                            [depends: 003, 005, 007, 010]
9. CARD-011  Dashboard read-only MVP (P1, embedded)    [depends: 003, 005, 006, 007, 010]
10. CARD-016 Ops: compose, backup/restore, spike gate  [depends: 006, 007, 011]
```

## 5. Open Human Decisions & `[UNVERIFIED]` Ledger

### Human decisions required before Day-1 coding

1. **Validation-spike go/no-go.** The 1K eps / 1M-profile envelope (ack p95 ≤150 ms, segment p95 ≤5 s, restore RTO) is unproven — all numbers are targets/`[ESTIMATE]` until CARD-016/P2 runs. If the spike fails: publish the measured lower envelope (e.g., 500 eps or 14-day default retention); below 200 eps sustained or segment p95 >30 s, drop the "real-time CEP" claim and trigger DuckDB/ClickHouse before v0.1 GA (kill criteria K1–K6 in `04`/`05`).
2. **Rust toolchain pins.** MSRV/edition, dashboard asset-embedding mechanism, and CI license/SBOM tooling are `[UNVERIFIED]` (Context7 Rust query returned no docs this pass). Decide and pin in CARD-001.
3. **Platform CI runners.** Android (Robolectric PR gate vs emulator nightly) and iOS simulator availability are `[UNVERIFIED]`; package-registry coordinates for the SDKs are likewise unverified. Confirm runner access before CARD-013/014 (P1 — does not block P0).
4. **Language/runtime is locked (Rust), template subset is locked (minimal Liquid)** — if the measured spike shows a Rust-native queue library is needed, the trigger is >5 generic job kinds, >2 queue incidents/30 d, or a hard job-UI requirement; at that point a Rust-native candidate must be evaluated fresh (River/pg-boss processes remain excluded).

### `[UNVERIFIED]` assumptions retained in specs (do not treat as facts)

| Assumption | Where | Why it stays open |
|---|---|---|
| ClickHouse 5–8× compression ratio behind Profile L sizing | `03` / audit D9 | Arithmetic correct; ratio itself never measured/cited |
| Single-hot-row counter upsert ceiling; dirty-user cost at exactly 100 rules | `04` §8 / audit D11 | Modelled from core benchmarks; spike P2-3 measures it |
| Restore throughput ≥1 GB/s for 2.6 TB in 1 h | `04`/`05` RTO targets | Community report of ~12 h for 1 TB incremental restore contradicts the target; must measure |
| Testcontainers-for-Rust API; Robolectric/emulator + iOS-simulator specifics | `06` §7 | Tooling details not re-verified this pass |
| SEC-021 brute-force thresholds (starting values) | `04` §8 | Labelled `[ESTIMATE]` starting values, calibrate in spike |
| API-key wire format pin (prefix/length) beyond scope/hash rules | `06`/`04` | Format details flagged for CARD-001 pin |
| Import 404 code name; provider preset header names (Salesforce Data Cloud human-readable headers) | `03` §4.5 | Tagged `[UNVERIFIED]` in-spec; confirm against live exports |
| Dashboard embed crate, session principal shape, WCAG palette measurements | `05` §7.3 | Labelled proposals; pin in CARD-011 |
| Server-rust consent surface (`SDK-065` conditional) | `06` §7.4 | Depends on whether the Rust client exposes consent helpers (decide in CARD-015) |
| Redpanda license lineage (RCL vs BSL core) | `02-oss-audit.md` B3 | Live docs and repo licensing pages conflict; counsel/vendor confirmation required before any adoption |
| Segment Spec text license | audit B-license table | No OSS license found; implement the wire contract independently |
| OneSignal ad-audience sync absence | audit A8 | Absence of documentation is not proof of absence |
| MoEngage Bulk Import payload (100 KB vs 128 KB); Braze bulk object limits (1,000 vs 10,000); CleverTap key/value lengths (120/512 vs 1024) | competitor docs | Vendor docs contradict themselves; recorded with `[UNVERIFIED which is authoritative]` |
| ScyllaDB / MinIO / Redpanda / Restate licenses if ever reconsidered | audit §1.2/§1.3 | ScyllaDB source-available v1.1 (2026-04-12); MinIO archived/AGPL-3.0; Restate BUSL-1.1 — all excluded from the permssive core |
