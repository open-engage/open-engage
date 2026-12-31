# W8A — Official email adapters: SendGrid, Mailgun, Postmark, Resend

**Depends:** W2. Read W2's completion report and landed adapter/manifest/official seam before coding.
**Model:** `console-vercel/deepseek/deepseek-v4.1-flash-1214` (opencode2)
**Read first:** `AGENTS.md`, plan `README.md`, research `05-current-audit-and-refactor-plan.md` §3.2–3.8, `02-email-providers.md` (all sections for these four providers), and W2 channel contracts. Re-check provider docs via Context7/Firecrawl where auth/endpoints/signatures matter.

## Ownership (do not edit outside)

- `crates/connectors/src/channels/official/email/**` only (provider modules + tests + the existing stub `mod.rs` seam owned by W2 becomes W8A-owned)
- New test fixtures under that directory if needed

Do not edit W2 connector files, Cargo manifests, engine/storage/API/UI. If a seam change is required, report it to the coordinator rather than editing outside ownership. Preserve dirty worktree.

## Goal

Add production-quality per-connection adapters for four real email providers on the W2 contract, each with manifest/setup fields/logo metadata (using W10 logo keys `/provider-logos` contract), auth, send request/response mapping, error classification, bounded response capture, non-destructive connection test, and webhook verification/parsing where supported.

## Providers

1. **SendGrid**
   - Auth: API key via `Authorization: Bearer <key>`; fields per research (from_email/from_name, optional sandbox, endpoint override for tests).
   - Send: `POST /v3/mail/send` JSON payload; success `202` with `X-Message-Id` header (capture safely); map 400/401/403/413/429/5xx to `Permanent`/`Config`/`AuthExpired`/`Retryable`/`RateLimited` per research; non-destructive probe (safe account/scopes endpoint if documented, else config-only).
   - Webhook: verify SendGrid signature per research (ECDSA/public key or documented scheme); parse delivered/bounce/dropped/deferred/spamreport/unsubscribe events into `NormalizedEvent`; reject invalid signature/timestamp.
2. **Mailgun**
   - Auth: API key Basic auth (`api:<key>` or research-correct form); region/domain/from config; endpoint override for tests.
   - Send: correct `/v3/{domain}/messages` JSON/form shape per research; provider message id extraction; status/error mapping including 401/403/429/5xx/domain-not-found; non-destructive probe (domain/account read if documented, else config-only).
   - Webhook: HMAC SHA256 verification (`timestamp`+`token`+`signature` field/header per research), replay window; parse delivered/permanent_fail/temporary_fail/complained/unsubscribed events.
3. **Postmark**
   - Auth: `X-Postmark-Server-Token`; from email/name, message stream, endpoint override for EU/US as documented.
   - Send: `POST /email` JSON; extract `MessageID`; map documented error codes (401/403/422/429/5xx) to W2 classifications; non-destructive probe using safe server/account endpoint if documented, else config-only. Respect provider constraints (e.g., no open tracking etc. if relevant).
   - Webhook: Postmark has no documented HMAC (per research); implement the safest supported verification (e.g., per-connection URL secret/basic auth token as documented/research-recommended) and explicitly mark capability limitations. Parse delivery/bounce/spam complaint/subscription change events; never pretend unverified callbacks are authenticated.
4. **Resend**
   - Auth: `Authorization: Bearer <api_key>`; from, reply-to, endpoint override for tests.
   - Send: `POST /emails` JSON; extract `id`; map 401/403/422/429/5xx per research; non-destructive probe (safe domains list/API-key permission probe if documented, else config-only).
   - Webhook: verify Svix signature headers per research (id/timestamp/signature, base64 HMAC SHA256, replay window) with per-connection webhook secret; parse delivered/bounced/complained/opened/clicked/etc. relevant events.

## Requirements

- Implement W2 `ChannelProviderAdapter` trait: `manifest`, `validate_config`, `test_connection`, `send`, `refresh_credentials` (no-op unless needed), `verify_callback`, `parse_callback`.
- Manifests: channel `email`, unique provider keys `sendgrid|mailgun|postmark|resend`, name/provider label, description, auth types/setup fields (public/secret), logo metadata with keys matching W10 (`sendgrid`, `mailgun`, `postmark`, `resend`), capabilities (`direct_send`, `non_destructive_test`, `test_send`, `inbound_callbacks`/`delivery_receipts`, etc. truthful), docs URL. No env reads in adapter methods.
- Use W2 shared HTTP client/SSRF helpers, error mapping, bounded response capture/redaction; secrets never logged/serialized.
- `mod.rs` returns all four adapters via the seam function; no W2 edits.
- Tests with local fake HTTP server/wire fakes: header/auth/body shape, success id extraction, each error classification/retry-after, callback signature valid/invalid/expired, event parsing/dedupe IDs, test probe never calls send endpoint, no secret in Debug/log/error/response. No live network calls.
- Follow TDD where practical; add focused unit tests per provider.

## Verification

```bash
cargo fmt --all -- --check
cargo test -p open-engage-connectors
cargo clippy -p open-engage-connectors --all-targets -- -D warnings
```

## Report

Report each provider's implemented auth/endpoint/request/response/error/callback mapping, any research correction found in docs, tests/commands/results, logo keys/asset expectations for W6, and limitations needing live/sandbox verification.
