# PostgreSQL audiences, setup and integrations

Decision record and staged implementation plan · 29 December 2026

The first release should let a new operator load data, find a meaningful group of people, check the result, and connect an existing channel. Keep a single Rust application, PostgreSQL 18, the existing worker and the Inertia console. No required extension, broker, warehouse, vector store, analytics service or embedded third-party code. The implementation ledger at the end distinguishes delivered work from follow-up proposals.

## Evidence and decisions

Four OpenCode Muse Ember 1.1 workers reviewed primary sources and traced this checkout. The reports describe the **baseline before implementation**. Vendor behaviour is documentation-based. No commercial account was tested. File references in those snapshots can move.

| Report | Evidence checked locally | Product decision |
| --- | --- | --- |
| [Audience semantics](../audit/RESEARCH-SEGMENTS.md) | `segments/rules.rs` accepts a name and window, `evaluation.rs` groups on that pair. The UI translates exact counts to two bounds. | Count qualified occurrences. Keep old rules valid, give exact zero a direct expression and label coverage. |
| [Signals and identity](../audit/RESEARCH-SIGNALS.md) | `identity::merge_group` follows inbound merge edges. Events stay at their original IDs. The window query uses one ID. Attribute paths already support four segments. | Expand canonical event history at read time. Keep profile traits and consent on the current profile. Measure before indexing more JSON. |
| [Operator experience](../audit/RESEARCH-EXPERIENCE.md) | Overview has one line of guidance. Two navigation destinations point to the same tab. Usage already supports version-aware edits. | Put setup on the landing page. Use live evidence and working destinations. Preserve unsaved-change guards, deep links and server authority. |
| [Marketplace](../audit/RESEARCH-MARKETPLACE.md) | Webhooks have a PostgreSQL lifecycle. SES, Twilio and push read configuration on startup. File imports and SDKs are sources. | Ship a searchable, curated directory over working paths first. Distinguish configured, available, missing and unknown. No pretend OAuth flow. |

[Customer.io event data](https://docs.customer.io/messaging/people/events/) and [Klaviyo segment conditions](https://help.klaviyo.com/hc/en-us/articles/115005237908) both motivate filtering occurrences before counting them. Start with scalar paths and explicit types. Array traversal and currency conversion require separate semantics. [Segment tracking plans](https://www.twilio.com/docs/segment/protocols/tracking-plan/create) and [violations](https://www.twilio.com/docs/segment/protocols/validate/review-violations) motivate separating observed metadata from approved schemas. [Customer.io role permissions](https://docs.customer.io/accounts/settings/team/create-roles/) and its [webhook directory](https://docs.customer.io/integrations/data-out/connections/webhook/) inform the separation of discovery, setup and administration.

Several proposals need modification. A compulsory delivery or audit verification step would make setup impossible for some roles. A raw events table does not prove a particular API key worked. A provider environment variable does not prove delivery. A broad GIN index has a write cost and cannot guarantee a faster per-user filtered aggregate. A recent sample does not constitute a tracking plan. Never update historical hash-chain payloads to redact a new field.

## Wave 1 · implementation contracts

Four non-overlapping worker assignments and coordinator integration. Merge the backend and editor together. Do not activate a new operator while older workers still evaluate rules. Keep key and audit changes independent of new connector storage.

### A. Rust and PostgreSQL audience engine

1. Extend the event leaf with optional `filters`, an array of one to five objects. Omission means no filter. Each object has exactly `property`, `op` and `value`. Paths use the existing attribute grammar, four levels and 128 bytes. Require a non-null JSON scalar for eq/neq, a number for gt/gte/lt/lte and boolean for exists. Cap literal strings at 1024 UTF-8 bytes. Reject unknown keys, empty lists, invalid paths and unsupported values with the indexed field path.
2. Keep gte/lte and accept native eq for integer counts 0 through 1,000,000. Reject overflow before converting. Preserve the existing group limits, 100 nodes, depth 8, 20 event leaves and 50 attribute leaves. Keep consent separate from traits.
3. Example for the operator who wants two high-value USD orders in 14 days

```json
{
  "type": "event", "event": "order_completed", "window": "P14D",
  "op": "gte", "count": 2,
  "filters": [
    {"property": "currency", "op": "eq", "value": "USD"},
    {"property": "total", "op": "gte", "value": 100}
  ]
}
```

4. Identify an aggregate by name, seconds and all typed filters. Threshold and count comparator are evaluated on the result. Duplicate aggregate requests may share work. Distinct filters must never share counts. Match all filters on **one** event before counting. Missing and JSON null fail every comparison except exists false. Numbers compare numerically. Strings stay case sensitive. Do not coerce numeric strings or interpolate a path, value or operator into SQL.
5. Preserve the time interval (statement time minus duration, statement time]. Retain a broad maximum-window constraint for partition pruning. Use the existing parameterized aggregate query and a recursive, deduplicated set of root and merged source IDs. Avoid extra round trips per candidate. Do not move event rows or merge consent histories. Descendants may contribute events but can never become active members while merged. Unmerge must remove that contribution on reevaluation.
6. Apply one implementation to draft preview, direct evaluation, journey rules, dirty work and reconciliation. Retain lease and rule-version fencing and transactional membership transitions. Reject windows beyond configured raw retention on new validation, with the allowed duration in the message. Do not rewrite existing definitions after a retention decrease. Identify and review them before lowering retention.
7. Tests include cross-occurrence false positives, two filters on identical windows, missing/null, scalar type mismatch, nested paths, zero, invalid inputs, legacy counts, transitive merges and unmerge. Exercise real PostgreSQL, including preview and reconciliation. Use the report's T1–T15 as a regression backlog.

### B. Rule editor and field discovery

1. Mirror the A contract in the TypeScript draft, validation, serialization, summary and parser. Recognize legacy unfiltered pairs of equal lower and upper bounds and normalize them to native eq on the next save. Zero must survive input, summary and reload. Unknown JSON should remain in raw mode without silent loss. Use the same limit for draft and serialized event predicates.
2. Under each event provide an optional “Filter properties” area. Each removable row offers a dotted path, comparator, type and value. Explain that every filter applies to the same occurrence. Keep keyboard access, clear labels, inline errors and usable narrow layouts. Distinguish “has not done” from an event whose property was absent.
3. Coordinator supplies `retention_days: number` and `catalog: {attributes: string[], events: string[], properties: Record<string,string[]>} | null` on both new and edit Inertia pages. Use observed keys for suggestions, allow custom names, keep examples identifiable. Carry no payload values. A failed metadata read must not break editing. Explain that the list is sampled.
4. Limit metadata work before key expansion. Read bounded samples from active profiles and retained events. Exclude classified key names and invalid paths, cap output and avoid permanent high-cardinality stores. No auto-created indexes. Preserve preview's 500-person keyset slice and distinguish evaluated matches from population. Avoid extrapolating or promising a delivery count.
5. Keep the displayed freshness objective scoped to changed data. Explain separation of event-driven updates and periodic expiry. Verify the native exact rule, legacy round-trip, negative conditions, field errors and absence of raw sample values.

### C. Governance

1. Prioritize the operator's current role, effective ability to edit and clear grouping of access, keys, configuration, privacy and history. Give each section a purpose, a useful next step and accessible navigation. Consolidate duplicate links. Keep direct access to destinations, audit and privacy. Avoid silent changes to session permissions from a display preview.
2. Preserve dirty drafts on navigation, inline errors, version conflicts, confirmations, keyboard focus, accessible labels, one-time token handling and mobile access. Check owner, restricted reader and preview. Provide visible reasons for owner-only actions. Separate environment settings from editable limits.
3. Minimize data at the server boundary. Do not send owner-only invitation/key metadata to other sessions. Omit raw email in future invitation-created audit payloads. Preserve existing chain integrity. Keep API-key grants within both the key's issued scopes and effective role ceiling. Ensure dashboard reads require effective read permission.
4. Inventory every audit projection including Overview, Usage and the API before changing the existing public read contract. Plan a dedicated audit-read capability with a migration period for log consumers. Reject malformed date filters consistently. Avoid adding actor IP collection or exporting unrestricted payloads by default.
5. Test deep links and role-specific states, visibility, no surprise scope expansion and legacy routes. Keep authorization enforced server-side regardless of which buttons render.

### D. Integration marketplace

1. Add authenticated `/integrations` and `/console/integrations`. Make Integrations visible in Operations and command search. Use a catalog with stable IDs, purpose, direction, category, setup method, status evidence, data exchanged, prerequisites, configuration instructions and a working destination.
2. Cover HTTP/SDK ingestion, file imports, signed webhooks, SES, Twilio, push and in-app delivery. Offer search by provider and use case, category filters, no-results reset, keyboard-accessible details, mobile-friendly cards and links. Reuse the console design tokens. Keep destinations accessible.
3. Read safe configuration indicators only. Never send credential values, signed URLs, tokens, config dumps or raw customer data. Show the difference between environment presence, active destinations and a verified delivery. Explicitly label unverified or legacy adapters. A database error is unknown. Link to the existing destination setup, test, rotate and disable path as supported, and delivery logs. Do not issue outbound requests when viewing details.
4. Tests cover registry integrity, filters, unavailable reads, role restrictions, auth gates and navigation aliases. Exercise setup locally without delivering to an external party.

### E. Coordinator · first-run workflow and integration

1. Replace Overview's empty-state sentence with collapsible setup guidance that works for a fresh or partially configured workspace. Compute progress on every visit from real active profiles, retained events, current segments and journey records. Use clear labels describing the evidence. Make the first incomplete step prominent, expose previous steps and link to the marketplace.
2. Provide alternative paths for import and instrumentation, explain key issuance and a minimal event example. No production key in the page, browser storage or logs. Do not write sample data, launch a campaign or mark an action done when the operator clicks a link. Include worker readiness and a review of delivery configuration separate from progress. Do not force first send.
3. Honor the effective role and preview for action links. Hide creation actions without permission, show a useful alternative and keep the checklist reopenable. Allow operators to collapse hints without persisting sensitive data. Test blank, partial, complete, denied and unknown states.
4. Verify the shared contracts across workers, compare rendered UI on narrow and wide screens, run the repository quality gate on a disposable PostgreSQL 18 instance and update product documentation.

## Wave 2 · durability, privacy and governance

Ship these changes independently with tests and, where necessary, additive migrations. Data minimization started alongside Wave 1. The remaining work can proceed independently of the read-only catalog.

| Work | Implementation | Exit criterion |
| --- | --- | --- |
| Identity and access export | Align `security/dsar.rs` and storage exports with the recursive set used by erasure. Resolve the canonical subject, freeze the related IDs in a consistent snapshot, preserve original attribution and exclude unrelated identities. Recheck unmerge/erasure before download. | Merged source events, ledger and consents appear once. Unmerge restores separation. Pending erasure cannot leak a stale export. |
| Data minimization | Apply the same classified-key walker to ingestion, imports and quarantine, including nested arrays. Keep approved top-level identity fields in the vault. Drop nested classified values without overwriting canonical contact fields. Audit counts only. | Nested fixtures in accepted, rejected, imported and duplicate records leave no classified values in ordinary JSON or logs. |
| Retention | Align retention config parsing at startup, reject invalid configuration consistently. Check old definitions before lowering retention. Purge quarantine and expired anonymous identifiers in bounded transactions. Include default partition overflow and dedupe horizons in maintenance metrics. | Dry run and execute reconcile. Daily partition boundary, late arrival, recovery after missed ticks and repeat runs pass. No accidental consent changes. |
| Observed schema | Add daily per-event and per-path/type aggregate tables keyed by UTC day, event, path and JSON type. Limit distinct paths per type, count overflow, expire with source data. Refresh bounded dirty buckets idempotently from touched partitions. | Reprocessing a bucket never doubles counts. Late events update earlier buckets. No raw samples. Cardinality cap visible. |
| Tracking plans | Add owner-controlled draft → active → retired revisions to existing `events.event_schemas`. Validate only the supported schema subset. Simulate on redacted data before activating. Keep permissive defaults, explicit quarantine and actionable violations by key and reason. | Concurrent activation leaves one active revision. Identical retry receipts and clear recovery from quarantine. No unreviewed schema auto-promotion. |
| Audit and access | Introduce explicit audit read grants after inventorying consumers, separate authoring from operational privileges, record account changes in the same transaction as audit writes. Allow filtered, bounded exports with spreadsheet-safe values and an export audit event. | All API, page and preview combinations in the role matrix pass. No secrets, historical hash changes or orphaned administrative mutations. |

## Wave 3 · measured freshness and scale

1. Benchmark with 10k, 100k, then 1M synthetic profiles. Vary hot-user skew, distinct properties, partitions touched, merged history depth and active segments. Include mixed reads, steady ingestion and retention maintenance. The project's 1,000 events/s and five-second p95 are targets. Do not report them as achieved.
2. Capture ingest latency, dedupe contention, dirty queue age, oldest lease, expired lease rate, evaluator throughput, reconciliation page duration, sweep age, preview duration, lock waits, WAL bytes and per-partition sizes. Record CPU, storage, concurrency, retention and dataset in each report. Compare unfiltered, one-property and five-property queries using EXPLAIN (ANALYZE, BUFFERS) on disposable data.
3. A full sweep at 50 profiles per tick needs at least 20,000 ticks for a million profiles. Separate expiry latency from event latency on every status surface. Introduce a due-time table keyed by segment/version/user with a due-time index if the sweep misses the target. In one transaction publish membership and replace the earliest future boundary. Include future-skewed arrivals, negative conditions and nonmembers. Claim due rows in bounded batches with SKIP LOCKED. Keep the cursor sweep as repair.
4. Place a budget on the total distinct predicates compiled across dirty work. Chunk at a safe parameter and memory budget with consistent snapshot semantics. Keep the dirty claim until every chunk succeeds. If profile or definition changes mid-flight, discard stale output and retry. Backfill only the new version. Prevent a slow reconcile from publishing stale results over a newer dirty evaluation.
5. Add a dependency index from event names and attribute paths to rule versions only after measuring selectivity. Missing dependency metadata, merges, unmerges and consent changes fall back to full evaluation. Compare optimized and reference membership including exits before enabling. Do not filter out users with zero qualifying events.
6. Retain current B-trees and day partitions until measured plans justify another index. Consider generated columns or expression indexes only for approved high-volume fields. Evaluate write amplification, disk, vacuum, future partition creation and rollback. See [PostgreSQL JSON indexing](https://www.postgresql.org/docs/18/datatype-json.html) and [partition pruning](https://www.postgresql.org/docs/18/ddl-partitioning.html).
7. Future authoring work includes typed arrays with explicit any/all semantics, relative offset ranges, sum/average with units, ordered sequences, segment references with cycle checks, explainable profile matches and an asynchronous full count. Version each expansion and keep activation separate from previews.

## Wave 4 · managed integrations

1. Version a first-party connector manifest with directions, required scopes, fields, supported actions, authentication kind, test capability, privacy obligations and removal behaviour. Keep code in reviewed Rust adapters. Reject arbitrary packages and remote scripts.
2. Add PostgreSQL installations with UUID, connector ID, version, lifecycle state, encrypted secret reference, sanitized public configuration, test result, last success, error code, creator and timestamps. Use the existing encryption and rotation facilities. Never render secret material after entry. Preserve environment fallback with one explicitly documented precedence rule.
3. Implement draft → configured → testing → active → paused → removed. Require an explicit test action. Use synthetic payloads with a trace ID. On rotation, atomically switch version and let leased work resolve against a recorded version. Revoke superseded access. Check disabled state immediately before dispatch.
4. Use the existing outbox and job leases for retries, per-installation concurrency, idempotency, backoff, replay and dead-letter inspection. Apply consent and suppression at dispatch. Record minimal delivery evidence and support deletion propagation. Require an explicit destination mapping and field allowlist before enabling sync.
5. Migrate webhook references without copying or reissuing secrets. Validate one connector end to end before generalizing to email or SMS. Require a local mock-provider contract suite, teardown and recovery evidence, operational owner and privacy review for each new integration. Keep OAuth and paid listings out of the initial catalog.

## Rollout and acceptance

- Baseline with migrations twice, existing fixtures and a known clean database. Stage code on a copy of realistic data. Inspect rules above retention, affected merged profiles, and active journey triggers before recomputing. Avoid triggering real campaigns during validation.
- Drain old workers before enabling new leaves. Deploy backend and console together. Existing rules need no JSON rewrite. Use a controlled reconciliation to converge existing memberships. Review potential enters and exits first because membership changes can enqueue real work.
- Roll back the UI independently if needed. Before reverting the evaluator, inventory every new rule in segments and journeys. Pause affected automation, restore compatible definitions or keep the compatible evaluator. Never run a worker that ignores property filters against new definitions.
- Release requires passing format, Clippy, PostgreSQL tests, dashboard tests, TypeScript and production build. Record skipped or blocked checks. Verify empty and populated dashboards, restricted roles, narrow layout, keyboard access and catalog search. Live provider delivery, production capacity and disaster recovery require independent evidence.

## Follow-up assignments and dependencies

The following assignments are proposed. Keep one owner per migration sequence and coordinate changes to shared navigation, routes and the API contract. Each change should include a fixture, a failure case, a rollback procedure and a measurement of the work added to a request or worker tick.

| Order | Owner and deliverable | Dependencies and stop conditions |
| --- | --- | --- |
| 1a | Identity and privacy engineering owns merge-aware access exports and a regression fixture shared with audience evaluation. Exercise A → B → C, reverse one merge, erase the remaining group, and repeat the export. | First agree on whether historical attribution is visible. Block export on ambiguous scope or a stale snapshot. Keep existing erasure semantics until product explicitly approves a separate suppression policy. |
| 1b | Storage and operations owns retention preflight, maintenance jobs and monitoring. Inventory every affected segment and embedded journey rule with the requested and available durations. Dry-run on a database copy first. | Review the count of impacted profiles and active journeys before changing retention. A longer window cannot restore discarded history. Require operator review of compliance and storage costs before increasing retention. |
| 1c | Console and authorization engineering owns a route-by-role matrix. Include API keys, interactive sessions and preview. Separate audit visibility, chain verification, authoring, retries and access administration. | Identify log readers before changing access. Backfill explicit read grants for approved consumers and compare old and new decisions in staging. Keep a recovery path for the last owner. |
| 1d | Performance engineering owns reference queries and load scenarios. Save reproducible datasets, hardware details, plans and latency histograms for the current evaluator. | Run independently of new schema work. Keep speculative indexes and queue changes out until a bottleneck is demonstrated. |
| 2a | Data platform owns observed event and trait types plus an operator-facing data dictionary. Console owns the field picker and schema review workflow. | Use the same classification and retention settings as ingestion. Stop publishing suggestions for a path when classified. Add tracking-plan writes after observation, revision and access tests pass. |
| 2b | Integration engineering owns a webhook installation pilot. Console owns connector detail, test result, pause, rotate and remove flows. | Preserve existing destination IDs, reference counts and pending work. Require mock delivery, retry, erasure, audit and rollback before offering additional managed providers. |
| 3 | Worker engineering owns the smallest demonstrated optimization from Wave 3. Product owns acceptance on the same customer journeys used in Wave 1. | Compare both evaluators without emitting transitions from the comparison path. Any unexplained difference blocks rollout. Test scheduled expiry separately from incoming events. |

### Operator acceptance scenarios for follow-up releases

1. **First session.** Start from a blank workspace. An owner follows the key or file path, sees one active profile and a retained event, previews an audience and creates a draft. Reload after each step. A reader sees their available actions and who can do the rest. On a failed status read, show unavailable and preserve working links. Explain when an expired event moves progress backwards.
2. **Event design.** Send an order with a numeric total followed by an order with a text total. Show the two types and frequencies without customer values. Filtering for a numeric minimum should exclude the text occurrence. Let an authorized operator review existing producers, simulate an approved change and inspect a rejected record using only redacted evidence.
3. **Governance.** Open a saved deep link under each role. Confirm permissions through the server response as well as available controls. Preview another role, edit unsaved settings, navigate away and cancel. Verify the active principal remains unchanged. Run the same flow at phone width and using a keyboard alone.
4. **Connection lifecycle.** Find a connector by name and use case. Review the exact fields sent and setup requirements. Test against a local receiver, fail it once, retry, rotate credentials, pause with work queued and attempt removal while a journey references it. Show a remediation action for every blocked transition. Prevent duplicate sends on retry.
5. **Upgrade.** Stage a mix of legacy exact pairs, new filters, negative rules, merged identities and an over-retention window. Compare before and after membership by rule version, review actual differences with automation paused, then restore a compatible evaluator and prove the rollback path.

## Implementation ledger

The four research reports and four parallel Wave 1 implementation assignments were delivered through Orca using OpenCode Muse Ember 1.1. The signals worker also handled ingestion and import minimization. Coordinator integration covered setup, navigation, role enforcement, catalog queries, merge invalidation, save flow, documentation and cross-layer checks.

| Area | Implemented in this workspace | Boundary |
| --- | --- | --- |
| Audiences | Same-occurrence event filters, exact counts, effective retention limits, merged history, dirty work on both sides of identity changes, editor and preview. | Existing definitions remain stored. Review windows longer than retained data. Preview is an ordered slice of up to 500 active profiles. |
| Discovery | Up to 64 active profiles and 64 recent retained events supply field names for autocomplete. Operators can still type paths. | No persistent field inventory, frequency counts or type governance yet. |
| Data handling | Iterative traversal strips classified keys from ordinary nested JSON and redacts them in quarantine. Approved top-level vault routing remains. | Review explicit import mappings that used classified names. Matching uses the existing key list, without free-text detection or historical rewriting. |
| Access | Key scope intersection, effective dashboard read check, owner session metadata, limited team rows, role preview guidance, malformed audit date errors and omission of email from new invitation-created audit payloads. | The existing read-scope audit contract remains. Granular audit grants and exports require the consumer migration above. |
| Setup | Overview checks active profile, recent event, active segment and non-archived journey evidence. Links and guidance reflect access. | Four milestones keep delivery and audit verification optional. Setup does not launch campaigns or certify delivery. |
| Integrations | Searchable directory with seven entries and existing setup links. Webhook status includes evidence from active destinations. | SES, Twilio and push still require environment configuration and restart. No arbitrary plugin execution, managed installation registry or OAuth flow. |

No new datastore, extension, migration or service is required by this implementation. Nothing was deployed to a production workspace.

### Verification record

- `cargo test --workspace` passed 230 tests with a disposable PostgreSQL instance, zero failures and zero ignored. Coverage includes the engine, HTTP routes, dashboard reads, imports, ingestion and migration lifecycle.

- The PostgreSQL lifecycle tests covered fresh migration, repeat upgrade and cleanup. The new identity test verifies both users are queued after a merge. It passed after releasing its database connection before fixture teardown.
- The dashboard suite passed 154 tests across 16 files. TypeScript and the production bundle passed. The API schema example parses as JSON. Formatting, whitespace and dependency checks passed.
- With a synthetic owner and a local database, setup advanced from zero to two steps after adding data. The builder offered the sampled event, attribute and property names. A USD order matched one profile. Editing the filter to EUR changed preview and stored membership to zero at rule version two. Saving returned to the segment without an erroneous discard prompt.
- Checked wide and phone layouts at 1440 and 390 pixels, governance, rejected audit dates, integration details and a Twilio search. Restricted access has automated coverage. A full human walkthrough of every role and assistive technology remains outstanding.
- Strict Clippy stopped at existing argument-count warnings in `crates/storage/src/journeys/runs.rs` and `crates/storage/src/workflows.rs`. Ordinary workspace Clippy completed with 13 warnings. The required release gate remains open. No live channel delivery, production load, expiry latency or disaster recovery test was performed.


