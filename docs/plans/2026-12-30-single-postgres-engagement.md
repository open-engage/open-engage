# One PostgreSQL engagement platform

Decision record and implementation plan, 30 December 2026. Baseline `1f1bce1`. The [audience and activation plan](2026-12-29-postgres-audiences-and-activation.md) covers the previous release. This plan follows a customer from a change in behavior to an audience change, a send decision and the evidence an operator can inspect.

## Product comparison

These are observable product behaviors. Public documentation gives no basis for assuming a vendor's internal storage architecture.

| Operator need | Reference behavior | Open-Engage baseline | Decision |
| --- | --- | --- | --- |
| Respect contact pressure across campaigns | [Braze frequency capping](https://www.braze.com/docs/user_guide/messaging/messaging_fundamentals/frequency_capping) distinguishes per-person caps across channels from throughput limits. | Journey entry, global send, channel send and channel capacity are separate checks. Concurrent claims can spend the same remaining allowance. | Make the first claim the accounting boundary. Never double-charge a retry. Explain each hold or suppression. |
| Honor an opt-out on the next attempt | [Customer.io preferences](https://docs.customer.io/messaging/channels/subscriptions/overview/) combine topic and channel choices. [OneSignal subscriptions](https://documentation.onesignal.com/docs/en/subscriptions) distinguish individual endpoints. | A channel and purpose identify consent. An address hash identifies suppression. Retries can bypass both, and an address may change after enqueue. | Recheck eligibility against the actual destination. Preserve existing blocks. Introduce topic choices separately. |
| Act when a customer starts or stops qualifying | [Customer.io data-driven segments](https://docs.customer.io/messaging/segmentation/data-driven-segments/) automate entry and exit. | Dirty rows drive incremental evaluation. A rotating profile sweep catches window expiry. Each dirty profile requires its own input query, even within a common batch. | Batch reads with the same predicates and preserve independent publication fences. Measure expiry lag separately. |
| Understand delayed audience updates | [Klaviyo's update guide](https://help.klaviyo.com/hc/en-us/articles/115005233488) explains how relative time affects updates. | At 50 profiles per sweep, a million active profiles need at least 20,000 passes. Tick rate and contention determine actual lag. | Measure the full sweep cycle. Expose the last evaluation time before making any freshness promise. |
| Check a journey before launch | [Iterable journey testing](https://support.iterable.com/hc/en-us/articles/4411905637396-Testing-and-Publishing-Journeys) documents a testing workflow. | Validation checks the graph. A manual trigger creates a real run. | Add a read-only trace with a selected profile before expanding automation. |
| Know whether a treatment works | [Iterable experiment analytics](https://support.iterable.com/hc/en-us/articles/115000823186-Experiment-Analytics) compares variants against an explicit outcome. | A split routes traffic. Branch counts and goal exits alone cannot prove incremental effect. | First make decisions explainable. Define enrollment and observation windows before publishing lift. |

## Deployment boundary

Keep the existing Rust application, workers and one PostgreSQL 18 database. Durable state belongs in domain tables. Queue ownership, retry time, consumption and outcome must survive process loss. Use short transactions, conditional updates, deterministic lock order and existing job leases. Never hold a database lock while waiting for an external service. No broker, cache server, analytics database or extension is required.

## Current increment

### 1. Make delivery decisions safe under contention

Work in the engine delivery policy and storage ledger. Lock the message before evaluating a transition. Serialize a person's first-claim checks across channels and serialize admission to configured channel capacity. Retain sharded counters and their hour-bucket semantics. The charge represents an admitted logical send, even when a later attempt fails. Preserve the distinction between journey entries, logical sends and physical provider attempts.

| State at claim | Decision | Expected evidence |
| --- | --- | --- |
| Terminal, future scheduled or active lease | Respect existing ownership and schedule | No new charge or provider call |
| Queued and ineligible | Suppress with the applicable reason | A terminal ledger decision |
| Quiet period or channel busy | Hold until a later check | Reason and next eligible time where known |
| First eligible claim | Reserve cap and issue a lease in one transaction | Exactly one charge in each applicable counter |
| Explicit retry permission, no provider ID, previous lease expired | Recheck eligibility and timing. Consume permission before provider I/O | No second cap charge. A crash after admission leaves no reusable permission |
| Expired attempt without safe retry evidence | Reconcile recorded provider ID or mark unresolved for review | No blind resend |

### 2. Bind suppression to the address actually used

Email and SMS can resolve contact data after the original decision. Before handing the rendered message to an adapter, verify the lease, erasure, consent and suppression against the resolved recipient. Keep keyed hashes inside the trusted boundary. Make provider opt-outs refer to the affected address. Never add raw contact data to the ledger, operator guidance or logs. A preference change committed after the final check can still race with provider I/O. A provider acknowledgement cannot be recalled by a database transaction.

### 3. Explain a decision at the point of use

Use the same vocabulary on Sends and the profile timeline. Explain a cap, an opt-out, a quiet period, provider backoff and uncertain acceptance. Give the next safe action. Reserve delivery claims for delivery evidence. Render unknown and historical records without exposing provider payloads.

### 4. Reduce repeated audience input reads

Read a bounded set of dirty users with common predicates in one parameterized PostgreSQL query. Include missing and inactive candidates so stale membership can be removed. Preserve merged identity history, event-property filters, effective consent and rule versions. Publish independently per dirty lease. A superseding update for one person must leave that person's new work queued without discarding other valid results. Keep targeted claims narrow.

### 5. Isolate rejected events

At baseline, `ingestion/records.rs` validates before identity resolution but writes quarantine evidence only after reserving the message ID and resolving the profile. A bad order can create a customer, then block the corrected order. Move the rejection decision ahead of identity writes. Preserve the redacted evidence and existing accepted-message deduplication. A rejected record has no resolved profile. Keep single and batch behavior aligned, including mixed batches where a corrected record follows the rejection.

Do not delete historic deduplication rows automatically. Some protect accepted events. Operators must inspect earlier quarantine records separately. Repeated invalid submissions may produce multiple quarantine records within retention.

## Sequenced follow-up work

| Order | Deliverable and owner boundary | Acceptance test |
| --- | --- | --- |
| 1 | Delivery and operations. Record attempt-level duration and rate evidence separately from first-claim counters. Document the supported cap windows and align counter retention. | Replay a rate limit across an hour boundary, inspect a long window after cleanup and compare counts with a deterministic reference. |
| 2 | Identity and connectors. Materialize a durable revocation intent with destination binding and consent version when eligibility is lost. Include paused flows. Keep remote removal separate from local erasure. | Revoke twice, then grant while a removal is queued. Preserve proof and prevent a stale grant or retry from re-adding an ineligible person. Expose unsupported destinations and pending remote work. |
| 3 | Preferences and governance. Add versioned topics, channel defaults, scoped evidence and audited reactivation. Migrate existing sends to unchanged channel and purpose defaults. | Topic A opt-out leaves B eligible. An explicit grant cannot clear a permanent suppression. A restricted operator cannot override it. |
| 4 | Segments and ingestion. Record oldest dirty age, sweep cycle duration and observed event property types. Schedule time boundaries for expiring predicates using indexed due rows, with a rotating repair pass. | Compare incremental results against full captures for late events, inactivity, identity merges and erasure. Measure p95 queue age, write amplification and query plans before and after. |
| 5 | Journey authoring. Run the same rule and policy evaluators in a side-effect-free preview with explicit time and a selected profile. Surface missing inputs, waits and exit reasons. | A preview creates no runs, ledger rows, jobs or counters. Compare its path with a seeded real run. Restrict profile visibility by role. |
| 6 | Experimentation. Persist stable assignment by experiment version and person, exposure time, goal definition and attribution window. Include a no-send arm. | Re-entry and retries preserve assignment. Duplicate events count once. Late conversions, exclusions and censored observations remain distinguishable. |

## Release checks

Use a disposable PostgreSQL 18 database and local adapters. Exercise concurrent claims, changed consent, changed recipient, crash recovery and superseded audience work. Run the workspace quality script including strict Clippy and the console checks. Rehearse the upgrade on a copy before any production rollout. Avoid mixed worker versions during cutover. Drain existing leases and inspect unresolved sends before rollback. Never clear the delivery ledger or retry ambiguous sends as a rollback procedure.

## Implementation evidence

The current increment uses the existing schema. No migration or additional service is needed.

| Boundary | What to verify | Regression suite |
| --- | --- | --- |
| Claim and recovery | A transaction locks the ledger, then a first claim takes a per-user advisory lock. A configured channel uses its limit row. Two retries waiting in backoff can progress with one slot. A crash after retry admission cannot reuse permission. | `crates/engine/tests/delivery_recovery.rs` |
| Email and SMS | A final lease check binds suppression to the resolved address even on a journey without a stored recipient hash. The SMS adapter's opt-out is recorded against the normalized phone number. | `crates/engine/tests/delivery_recipient.rs` |
| Audience inputs | Up to 100 consecutive untargeted claims share an input query. A targeted claim ends the group. Each profile still publishes in its own transaction. A failed group read falls back to individual processing. | `crates/engine/tests/audience_batch.rs` |
| Event quarantine | Single and batch rejection preserve redacted evidence. A corrected submission can be accepted once. | `crates/engine/src/ingestion/schema_quarantine_tests.rs` |
| Operator guidance | The shared view distinguishes held, suppressed, accepted, delivered and unresolved messages. A first-attempt timestamp alone cannot establish delivery. | `apps/openengage/resources/js/components/delivery/sendReason.test.ts` |

Channel throughput is still estimated from the first claim time over one second. Retry admission checks capacity, but subsequent attempts do not create new rate samples. A per-user lock can serialize heavy activity from one customer, and the configured channel row can become a bottleneck. The profile batching change reduces query round trips. It does not establish a throughput gain or a maximum audience lag. Measure both under a representative event distribution and competing worker load before setting service targets.
