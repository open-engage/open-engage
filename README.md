# Open-Engage

**An open-source, self-hostable customer engagement platform with a deliberately small core.**

Open-Engage is being built so teams can capture customer events, maintain a trustworthy customer profile, build behavioural audiences, run durable multi-day journeys, and deliver messages across channels — without turning their infrastructure into a distributed-systems project.

> **Status:** early design and development. Nothing here is production-ready yet.

---

## Why Open-Engage

Customer engagement platforms tend to accumulate layers: separate stores for profiles, events, queues, scheduling, analytics and caching; every layer needs backups, upgrades, monitoring and an owner. For most teams that operational weight arrives long before the scale that justifies it.

Open-Engage takes the opposite starting point:

- **Own your data and infrastructure.** Self-host on one database and one application, on a laptop, a VM or your own cloud account.
- **Simple by default, scalable on purpose.** Start with the smallest complete system. Add a component only when a measured limit proves it is needed.
- **Real-time enough.** Near-real-time audiences and reliable journeys without asking every team to operate a streaming platform.
- **Predictable economics.** No per-event credits or profile-count cliffs baked into the design. Self-hosted use is unmetered.
- **Privacy and consent first.** Erasure, suppression and consent are core behaviours, not reports bolted on later.
- **Open contracts.** A standard HTTP tracking API, JSON Schema data contracts and documented limits make integrations and migration straightforward.

## What we are building

Planned capabilities for the first releases:

- **Event collection** — HTTP tracking API and a JavaScript SDK; idempotent ingestion, schema validation, explicit per-record errors and backpressure.
- **Unified profiles** — deterministic identity resolution, anonymous-to-known association, typed attributes plus JSON for the long tail, auditable and reversible merges.
- **Segmentation** — behavioural rules over rolling windows evaluated incrementally, static CSV audiences, scheduled batch segments, previews and exports.
- **Journeys** — durable waits, wait-until-event, conditions, A/B splits, goals, re-entry rules, and exit criteria that apply while a user is waiting.
- **Delivery** — email and SMS with templates, consent and suppression checks, frequency caps and quiet hours; signed outbound webhooks; ad-audience sync.
- **Privacy and operations** — workspaces, roles, scoped API keys, audit logs, consent records, complete erasure, retention controls, backups and a two-service `docker compose` install.

## Design principles

1. **One database first.** A single PostgreSQL database is the system of record for profiles, events, segments, journeys, outbox/queue and the delivery ledger. Every additional stateful dependency must be earned by a measured trigger.
2. **Boring, compact, observable.** One application binary with `api` / `worker` roles beats a fleet of services. Prefer a library over a daemon, and an in-process step over a network hop.
3. **Correctness before scale.** Idempotent ingestion, one logical send per message ID, lease fencing, deterministic timers and a durable send ledger are not optional.
4. **Explicit limits, no silent loss.** Validate at the boundary, return clear errors, expose quota headers and publish limits in machine-readable form.
5. **Privacy by design.** Encrypt sensitive fields with per-user keys, keep raw identifiers out of analytics rows, enforce consent at the last mile, and make erasure a tested workflow.
6. **Clear exit ramps.** Keep narrow interfaces around events, jobs, analytics and delivery so a future add-on is a swap, not a rewrite.

## Architecture direction (v0.1)

- One **PostgreSQL** database.
- One **application image** with `api` and `worker` roles.
- Transactional outbox + `FOR UPDATE SKIP LOCKED` workers for background work.
- Journeys stored as an explicit state machine in the database (runs, waiters, signals, send ledger).
- `docker compose` with two services: `postgres` and `app`.
- Scale-out components (embedded analytics, cache, stream fan-out, columnar store, workflow engine) are introduced only through documented trigger thresholds.

```text
  Clients / SDKs ──► API ─────────────► PostgreSQL
                                         ├─ profiles & identity
                                         ├─ partitioned events
                                         ├─ segments & membership
                                         ├─ journeys / waiters / signals
                                         └─ outbox / jobs / send ledger
  Providers ◄── Worker (same binary) ◄───┘
```

## Roadmap (high level)

- **First milestone — the core loop:** ingestion, identity, incremental segments, durable journeys, email + SMS, signed webhooks, one ad-audience destination, erasure and tested backups on a single PostgreSQL.
- **Next:** mobile SDKs, push and in-app channels, richer identity (including B2B accounts), experiments, more destinations, single sign-on.
- **Later:** trigger-gated scale adapters and an optional scale topology for very large deployments. The simple self-hosted path remains supported.

## Non-goals (for now)

- Not a help desk, CRM or full product-analytics suite.
- Not a Kubernetes-first or microservice-first system.
- Not a managed-service-only product.
- No billing by event credits, profile cliffs or metered per-seat surprises.

## Status & contributing

Open-Engage is at the beginning of its journey: requirements, architecture and the first milestone are being defined. Watch the repository, open an issue with a use case or a hard problem you want solved, or start a discussion.

## License

[Apache License 2.0](LICENSE).
