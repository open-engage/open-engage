# Open-Engage

**Open-source, self-hostable customer engagement platform.**

Open-Engage helps teams turn customer activity into timely, relevant experiences — unified profiles, behavioural audiences, multi-step journeys and cross-channel delivery — on infrastructure they own and can operate without a large platform team.

> **Status:** early design and development. Nothing here is production-ready yet.

---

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

Track events from web and server-side sources today — mobile SDKs are next — identify customers, and keep data clean and consistent. The HTTP tracking API follows the common identify/track/page/screen/group/alias convention used by popular analytics tooling, and ingestion validates input, handles retries safely and never hides failures.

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

**Evidence-backed envelope for the first release** (targets to be validated by the benchmark plan, not yet measured): 1M customer profiles, up to 1,000 events/sec sustained with 5,000 events/sec bursts, 30-day default raw-event retention, segment membership typically within seconds (p95 target ≤5 s). A 15-minute quickstart is planned with the first release.

**Not in the first release yet:** mobile SDKs, push/web push/in-app messages, additional messaging channels, B2B account relationships, predictive/AI features, ad-platform audience sync, single sign-on, and a visual journey/segment builder. If you need mobile push or a visual builder today, Open-Engage is not the right fit yet.

## Roadmap

- **First release:** the focus above.
- **Next:** mobile SDKs, push and in-app channels, additional messaging channels, B2B account and relationship modelling, experiments, ad-platform audience sync, visual builders, and single sign-on.
- **Later:** deeper analytics, advanced personalisation and predictive features, and options for very large deployments — while keeping the simple self-hosted path first-class.

## What Open-Engage is not

- Not a help desk, CRM or full product-analytics suite.
- Not a managed-service-only product.
- Not built around per-event credits, profile cliffs or seat-surprise pricing.
- Not an enterprise suite that needs a consulting project to get started.

## Status & contributing

Open-Engage is at the start of its journey: product scope and the first milestone are being defined. Watch the repository, open an issue with a use case or a problem you want solved, or join the discussion.

## License

[Apache License 2.0](LICENSE).
