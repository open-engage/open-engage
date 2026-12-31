# Provider-Agnostic Channel Integrations — Implementation Plan

Date: 2026-12-30 · Status: implementation-ready · Research authority:
[`docs/research/2026-12-30-channel-integrations/`](../../research/2026-12-30-channel-integrations/)

This plan turns the six research reports into disjoint work packages for an implementation swarm. It preserves the single Rust binary + PostgreSQL 18 architecture: no Kafka, ClickHouse, Redis, or new services. Existing uncommitted work in the shared worktree is preserved; no work package commits, stages, resets, deploys, or sends live provider traffic.

## Outcome

Channels are Open-Engage delivery modes, not vendors. Every delivery channel is configured through provider connections and routes:

- **Email:** Amazon SES (existing adapter, per-connection), SendGrid, Mailgun, Postmark, Resend, plus declarative custom HTTP.
- **SMS:** Twilio (existing adapter, per-connection), Vonage Messages API v1, Plivo, plus declarative custom HTTP.
- **Push:** FCM HTTP v1, APNs token API (`.p8` ES256 JWT), OneSignal, Expo Push, plus declarative custom HTTP. Legacy FCM `key=` and static APNs bearer env connections remain read-only compatibility paths.
- **In-app:** built-in `openengage_in_app` adapter backed by Open-Engage's own inbox/DB; no credentials.
- **Webhook:** signed outbound destinations remain the source of truth and are bridged into channel summary; no direct recipient webhook sends in v1.

Operators can configure multiple connections per channel, choose a default and ordered fallback, test non-destructively, see honest status from persisted evidence, and inspect health without request-time provider calls or env reads. The top-left indicator reports configured provider channels out of 4 (email/SMS/push/webhook); built-in in-app is shown separately, never counted as a provider credential setup. The summary exposes test evidence so the UI does not turn a green "connected" claim on for untested credentials.

## Architecture rules

1. **Canonical domain enum:** `ChannelKind = email | sms | push | in_app | webhook` in `open-engage-domain`; shared by storage, engine, connectors, API, and UI. `in_app_webhook` is not stored or accepted for writes; a read-only delivery-log alias may map to `in_app`/`webhook` with a deprecation note.
2. **Separate registries, unified catalog UI:** marketing connectors stay in `delivery.connector_connections`; channel accounts live in new `delivery.channel_connections`. Provider definitions are compiled manifests plus workspace `custom_*` rows.
3. **Late-bound routing:** `delivery.channel_routes` stores ordered connections per channel and one enabled default. Sends may pin `connection_id` (no fallback) or choose `provider_key` (that provider's default, fallback restricted to that provider). Otherwise dispatch resolves the current channel route.
4. **Safe fallback:** fallback/new attempts only before provider acceptance for `Config`, `AuthExpired`, `Retryable`, or `RateLimited`. `Ambiguous`, accepted, and permanent outcomes never fall back. Policy/consent/suppression/caps execute once per ledger message; attempts append to `delivery.send_attempts` under the same `message_id`.
5. **Environment compatibility:** startup bootstrap upserts synthetic `credential_source='environment'` connections from existing `OPENENGAGE_SES_*`/`AWS_*`, `TWILIO_*`, `OPENENGAGE_FCM_*`, `OPENENGAGE_APNS_*` and modern FCM service-account/APNs key env vars. They are visible read-only in UI and usable as route defaults. Adapters resolve env credentials at call time; secrets are never copied into ciphertext. New connections encrypt credentials with existing AES-GCM helpers.
6. **Non-destructive test by default:** `POST /v1/channels/connections/{id}/test` runs a provider probe or local config check without creating a ledger row or sending to a customer. UI distinguishes `Test passed`, `Credentials saved — not verified`, `Needs attention`, `Built in`, and `Status unavailable`.
7. **Declarative custom providers only:** allowlisted template variables (`config.*`, `credentials.*`, `message.*`), encrypted secrets, SSRF validation at save/test/send, no redirects/proxies, bounded timeouts/bodies, redacted errors, optional per-connection HMAC callbacks (`X-OpenEngage-Signature: sha256=<hex>` over `{timestamp}.{raw_body}`, 5-minute window). No executable plugins/dynamic loading.
8. **Local logos only:** manifests expose `logo { key, src, alt, background? }`; UI uses one `ProviderLogo` component with monogram fallback. No remote image URLs or hotlinks. Assets live locally with source/license manifest.

## Resolved decisions

| ID | Decision |
|---|---|
| D1 | Keep `delivery.channel_connections` separate from `delivery.connector_connections`; revisit convergence only after channel schema stabilizes. |
| D2 | Canonical five-channel taxonomy; `in_app_webhook` is a deprecated read-only filter alias at most. |
| D3 | Webhook stays event-destination delivery; direct sends support email, SMS, push, and in-app only. |
| D4 | Fallback only before provider acceptance; policy/caps checked once; attempts share the ledger message ID. |
| D5 | Environment credentials are visible read-only connections bootstrapped at startup; UI/API/dispatch do not read env per request. |
| D6 | Custom providers are declarative HTTP providers with SSRF/HMAC/bounded-response safety. |
| D7 | Non-destructive connection test is the default Test action; real test sends stay explicit/separate. |
| D8 | Provider logos are local SVG assets served through the manifest/UI contract with monogram fallback; official source/license metadata is recorded. |
| D9 | Ship shared per-channel limits in v1; per-connection quota overrides are deferred. |
| D10 | Environment-managed connections are visible read-only with "Managed by deployment environment" copy and can be routed/tested. |
| D11 | Governance caps remain read-only for all five channels in this refactor; provider setup lives in Channels. |
| D12 | Templates may store nullable `connection_id` default preference; sends always allow explicit `connection_id` or `provider_key` override. |
| D13 | Legacy FCM server key and static APNs bearer env connections remain working with deprecated labels; modern env mappings create FCM v1/APNs token connections. |
| D14 | Channel-provider OAuth app credentials stay in deployment env for now; per-connection tokens are encrypted in DB and refreshed by worker/lazy refresh. |
| D15 | Twilio `"sent"` callback is handled explicitly (persist transition where state allows; add tests) rather than silently dropped. |
| D16 | Custom provider creation is admin-only; custom providers are offered for email/SMS/push direct sends in v1; webhook customization remains existing Destinations. |
| D17 | Release provider scope: SES, SendGrid, Mailgun, Postmark, Resend; Twilio, Vonage, Plivo; FCM v1, APNs token, OneSignal, Expo Push; built-in in-app; signed webhook bridge. Direct Web Push VAPID, Brevo, Telnyx, Sinch, AWS EUM, and WhatsApp are follow-ups, not v1. |

## Work packages and ownership

| WP | Title | Depends | Owns (summary) |
|---|---|---|---|
| W1 | Domain taxonomy, schema, storage foundation, env bootstrap | — | domain types; migrators; storage channel modules/workflows/dashboard/delivery helpers |
| W2 | Provider registry, adapter trait, SES/Twilio/push wrappers, custom HTTP, OAuth helpers | W1 | `crates/connectors` channel modules + wrappers; registry seams for official adapters |
| W3 | Engine routing, fallback, idempotency, callbacks, refresh/health, journeys | W1, W2 | `crates/engine/src/delivery/**`, `channels/**`, journey/consent channel alignment |
| W4 | Channel API, OAuth/custom-provider routes, per-connection callbacks | W1, W2, W3 | new channel handlers/routes + channel API tests |
| W5 | Sends/templates/dashboard/governance API integration | W1, W3, W4 | delivery handlers + dashboard/nav/operations APIs |
| W6 | Frontend Channels, provider setup/routing, Marketplace logos, nav | W4, W5, W10 | JS types/channels/providers components, Channels/ChannelSetup, Integrations, DashboardLayout |
| W7 | Sends/logs/governance UI alignment and polish | W5, W6 | Sends, DeliveryLogs, `channels-tab.tsx` |
| W8A | Official email adapters: SendGrid, Mailgun, Postmark, Resend | W2 | `crates/connectors/src/channels/official/email/**` |
| W8B | Official SMS adapters: Vonage, Plivo | W2 | `crates/connectors/src/channels/official/sms/**` |
| W8C | Push modernization: FCM HTTP v1, APNs token, OneSignal, Expo | W2 | `crates/connectors/src/channels/official/push/**` |
| W9 | Cross-cutting integration/upgrade tests, contract docs, release verification | W1–W8C, W10 | new cross-cutting tests, docs updates, final verification report |
| W10 | Local provider logo asset pack and attribution manifest | — | `apps/openengage/resources/js/assets/providers/**` |

Per-package specifications are in [`tasks/`](tasks/). Workers must read their spec, the relevant research reports, and `AGENTS.md` before editing. File ownership is strict; if a cross-owner change is required, report the needed change instead of editing another package's files.

## Swarm operating rules

- Model for every worker: `console-vercel/deepseek/deepseek-v4.1-flash-1214` on `opencode2`.
- Work in the existing shared worktree; never reset, checkout, stage, commit, deploy, or mutate live services. Preserve all pre-existing dirty files.
- Research official provider docs/API shapes before coding provider adapters (use Context7/Firecrawl or the cited research docs; re-check API details that affect auth, signatures, or endpoints).
- Follow TDD for new logic where practical: write failing tests first, then implement; add provider fake/wire tests and no-secret assertions.
- No new crate unless a work package explicitly requires it. Approved dependency changes: `reqwest` `http2` feature and exposing workspace `ring` to `crates/connectors` for FCM/APNs JWT. Do not add a service, queue, or database.
- Never enable live provider calls in tests. All provider tests use local fakes/mock servers and recorded contract shapes.
- Keep secrets out of logs, fixtures, snapshots, errors, and API responses. Redact credentials and auth headers.
- Use `ChannelKind`/manifest/capability data instead of provider-name conditional chains. Avoid new boolean-flag state sprawl and deep conditional nesting.
- Run the focused verification listed in each task spec before reporting completion. If a test cannot run because PostgreSQL 18 test DB is unavailable, report the exact blocker and the commands attempted.

## Verification gates

Focused commands are listed per work package. Final W9 gate:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cd apps/openengage && npm run types:check && npm run check && npm run test:unit && npm run build
```

PostgreSQL migration/upgrade and HTTP integration tests must run against PostgreSQL 18 (use the existing test env/docker-postgres shim documented by prior phases; never point tests at a live deployment). No live provider credentials are used.

## Known limits and follow-ups

- Mock/fake provider tests prove request shape, auth/signature handling, error mapping, and routing semantics, not live vendor delivery. Sandbox/live verification requires operator-owned credentials and is out of scope for autonomous workers.
- Provider logos must be sourced from official brand/media assets or a license-compatible icon source; W10 records source/terms/review status and must not invent or scrape unapproved marks. UI falls back to a monogram where an asset is not approved/available.
- Direct Web Push VAPID, Brevo, Telnyx, Sinch, AWS EUM, WhatsApp Cloud API, per-connection limits, and editable governance caps are deferred follow-ups.
