# Open-Engage

**Open-source, self-hostable customer engagement platform.**

Open-Engage helps teams turn customer activity into timely, relevant experiences — unified profiles, behavioural audiences, multi-step journeys and cross-channel delivery — on infrastructure they own and can operate without a large platform team.

> **Development preview.** The dashboard, HTTP API and background workers run in one Rust process with PostgreSQL 18. Production capacity and recovery targets are still under validation.

## Run locally

Already have PostgreSQL 18? Use the [app-only Compose setup](docs/run-existing-postgres.md) with your database URL and three persistent application keys. The steps below start a bundled development database.

Use Docker Compose with a persistent set of three independent secrets. Set `APP_KEY` to a framework key (`base64:` followed by standard base64 for 32 random bytes). Set `OPENENGAGE_MASTER_KEY` and `PII_HASH_KEY` to separate 32-byte random values encoded as unpadded base64url. Keep them outside source control and reuse the same values on upgrades. The default database credentials in Compose are for local development.

```sh
docker compose build app
docker compose up -d --wait postgres
docker compose run --rm app migrate --force
docker compose up -d app
curl -fsS http://localhost:8080/readyz
```

The readiness probe can return 503 until the first successful worker passes. To create the first owner, pipe a password from a trusted password source into `docker compose run --rm -T app user create --email owner@example.com --role owner --password-stdin`. Sign in at [the console](http://localhost:8080/console/login) and use Governance to manage operators and issue scoped keys.

The project is unreleased: database schema lives in a single baseline migration (`crates/migrators/migrations/0001_initial_schema.sql`) and is applied with `migrate --force` to a fresh PostgreSQL 18 database. Run the read-only migration preflight (`migrate:status` and `migrate --plan`, which exit non-zero on checksum/history mismatch, a newer database, or database errors) before starting the binary. See [running against an existing PostgreSQL database](docs/run-existing-postgres.md) for configuration, timeouts and recovery. Read the [upgrade notes and implementation review](docs/audit/RUNTIME-AND-DATA-FLOWS.md) for replay and delivery limitations.

### Set up a workspace

Open **Overview → Workspace setup** to import a profile, send a first event, define an audience and prepare a journey. The guide checks current data on each visit. It never inserts sample data or activates a journey. **Integrations** lists built-in sources, signed webhook destinations and delivery channels. Owners issue scoped API keys in Governance. Email, SMS and push credentials still belong to the deployment environment. Verify delivery separately.

The segment builder suggests field names from a sample of up to 64 active profiles and 64 recent events. Type a path directly when it is missing. An order can count only if it satisfies every property filter on that event. For example, select `order_completed`, add `currency is USD` and `total ≥ 100`, then set the count and rolling window. Preview checks up to 500 active profiles in ID order. Full membership comes from background evaluation.

**Upgrade note.** Deploy the console, API and workers together before saving filtered or exact-count rules. Older evaluators cannot interpret them. The new evaluator includes merged source histories, which can change audience membership and trigger automation. Review audiences before reconciling. New event windows must fit raw retention (30 days by default). Review older definitions before reducing retention. Newly ingested and imported data drops classified keys inside nested properties and attributes. Review mappings that used these keys. Existing data is unchanged. See the [implementation plan and rollout checks](docs/plans/2026-12-29-postgres-audiences-and-activation.md).

**Upgrade note.** Strict schema rejection now runs before identity writes. Rejected single records return `accepted: false` with an empty `user_id` because no identity was resolved. They reserve no accepted deduplication key, so a corrected record can reuse the same `messageId` once. Deduplication of already accepted records and identity-conflict quarantine are unchanged. Earlier reservations are not released. Repeated invalid submissions may create multiple quarantine records. See the [implementation plan](docs/plans/2026-12-30-single-postgres-engagement.md).

## Why Open-Engage

Customer engagement software often arrives with heavy operational baggage and pricing that is hard to predict. Open-Engage starts from a different idea: the essentials of customer engagement — knowing your customers, understanding their behaviour, reaching them at the right moment, and seeing what happened — should be available in an open, self-hostable product that is straightforward to run and fairly priced.

- **Own your data and deployment.** Self-hosting is a first-class option.
- **Start small, grow naturally.** Begin with the essentials and add capability as you need it.
- **Predictable economics.** No per-event credits, profile cliffs or surprise overages baked into the design.
- **Privacy and consent are part of the product.** Not reports bolted on later.
- **Clear limits and honest behaviour.** You should always know what is included and what happens when you reach a limit.

## Who it is for

- **Product and growth teams** who want to act on customer behaviour without waiting on a separate data or marketing platform.
- **Engineering-led companies** that prefer to self-host and integrate directly with their own systems.
- **Privacy-conscious teams** operating under data-residency or consent requirements.
- **Engineering-led product and growth teams** with roughly 100K–1M+ customer profiles who have outgrown basic tools but do not want an enterprise suite or a consulting project.

## What you can do with Open-Engage

### Capture meaningful customer signals

Use the HTTP API or the [JavaScript](sdks/web-js), [Rust](sdks/server-rust), [Swift](sdks/ios) and [Kotlin](sdks/android) clients. Batch receipts distinguish accepted events, duplicates and rejections. Keep stable message IDs across retries. Mobile SDKs still need real-device validation.

### Build a customer picture you can trust

Unify anonymous and known activity into one profile. Store attributes and events in a way that is understandable, auditable, and correctable when two profiles should be merged or separated again.

### Create audiences that keep up

Define dynamic audiences from attributes, events and rolling windows. Use static lists and one-off snapshots for campaigns. Preview, count, inspect freshness and export your audiences.

### Orchestrate journeys across channels

Build journeys with event, audience, scheduled or on-demand triggers, waits, conditions, splits and goals. People exit when they convert or stop matching — even while they are waiting. Re-entry rules, frequency caps and quiet hours are built in.

### Reach customers on the channels they use

Start with email and SMS, then add mobile push, web push, in-app messages and richer channels over time. Send through providers you already trust, and keep control of your templates and content.

### Connect the rest of your stack

Signed outbound webhooks and exports let you activate audiences wherever your customers are now; ad-platform audience sync comes next.

### Stay in control of privacy and consent

Consent, suppression, retention and deletion are part of the product. Access requests (DSAR) and erasure requests are handled end to end with an audit trail: profile rows are deleted, and sensitive data in backups is rendered unreadable by key destruction; pseudonymous identifiers expire with retention.

## Product principles

- **Simple first.** Every feature should feel obvious, and the product should stay compact and easy to operate.
- **Own your data.** Self-hosting is a first-class way to use Open-Engage, not an afterthought.
- **Correct by default.** No silent data loss, no duplicate sends, no hidden failures.
- **Transparent limits and pricing.** Publish what is included and what happens at the limit.
- **Privacy is a feature.** Consent, erasure and data minimisation are built into the flows.
- **Open and portable.** Open standards, documented APIs and straightforward exports avoid lock-in.
- **Earn complexity.** New capabilities are added when real usage calls for them.

## First release focus

The first release is deliberately small and is being validated before it is frozen:

- Event tracking (HTTP API + JavaScript SDK) and customer profiles
- Dynamic audiences with visible freshness, static lists and snapshots
- Durable multi-step journeys with waits, conditions, splits and goals
- Email and SMS delivery, signed outbound webhooks
- Privacy workflows: consent, retention (30-day default for raw events), DSAR export and erasure
- A simple two-service self-hosted install

Capacity targets include one million profiles, 1,000 sustained events per second and five-second p95 incremental segment freshness. These numbers remain benchmark goals. Rolling-window expiry also depends on the background sweep interval and audience size.

Use the [capacity plan](docs/plans/2026-12-30-postgres-capacity.md) to estimate storage and check admission limits. The [scale benchmark](bench/scale/README.md) measures committed batches and analytics queries separately on disposable PostgreSQL databases.

## Roadmap

The dashboard includes a segment builder and journey canvas. Further work includes device-level SDK testing, push and in-app delivery, experiments, additional integrations and single sign-on.

## What Open-Engage is not

- Not a help desk, CRM or full product-analytics suite.
- Not a managed-service-only product.
- Not built around per-event credits, profile cliffs or seat-surprise pricing.
- Not an enterprise suite that needs a consulting project to get started.

## Status & contributing

See the [spec index](docs/specs/00-SPEC-INDEX.md), [task list](docs/cards/README.md) and [API contracts](docs/specs/01-api-contracts.md). For day-to-day development use `scripts/dev.sh` (package-scoped checks/tests, shared Cargo target cache across worktrees, disk inspection: `scripts/dev.sh help`, `scripts/dev.sh disk`). Run `scripts/check-quality.sh quick` for non-database checks, or `scripts/check-quality.sh required` with `OPENENGAGE_TEST_DATABASE_URL` set to an isolated PostgreSQL 18 maintenance database whose role can create and drop test databases. Database suites fail loudly when that variable is missing; they never report a skipped suite as passing. Dashboard builds and tests run from `apps/openengage` using `npm ci`, `npm run types:check`, `npm run test:unit` and `npm run build`. The deterministic smoke baseline lives in `bench/v0.1/`, and `scripts/check-dependencies.sh` enforces crate ownership boundaries, cycle checks and test-helper isolation.

## License

[Apache License 2.0](LICENSE).
