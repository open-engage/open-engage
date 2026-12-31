# W8C — Push modernization: FCM HTTP v1, APNs token API, OneSignal, Expo Push

**Depends:** W2 (and W2's approved `reqwest` `http2`/`ring` dependency exposure). Read W2's completion report and landed adapter/manifest/seam before coding.
**Model:** `console-vercel/deepseek/deepseek-v4.1-flash-1214` (opencode2)
**Read first:** `AGENTS.md`, plan `README.md`, research `05-current-audit-and-refactor-plan.md` §3.2–3.7, `04-push-providers.md` §3.1–3.4, §5–§10, and W2 channel contracts. Re-check provider docs via Context7/Firecrawl where auth/endpoints/JWT/device-token errors matter.

## Ownership (do not edit outside)

- `crates/connectors/src/channels/official/push/**` only (provider modules + tests + existing stub `mod.rs`)
- New test fixtures under that directory if needed

Do not edit W2 connector files, Cargo manifests, engine/storage/API/UI. Report seam/dependency needs instead of editing outside ownership. Preserve dirty worktree.

## Goal

Modernize push with real provider adapters: FCM HTTP v1 (service-account OAuth JWT), APNs token-based API (`.p8` ES256 JWT over HTTP/2), OneSignal, and Expo Push. Each implements per-connection config, sending, provider error/stale-token mapping, non-destructive tests/probes, and callback parsing where supported. Legacy FCM server key/static APNs env adapters remain W2 compatibility paths, not these providers.

## Providers

1. **FCM HTTP v1**
   - Config: service-account JSON fields (`project_id`, `client_email`, `private_key` PKCS#8 PEM secret, optional `private_key_id`, `token_uri` default Google OAuth token endpoint, endpoint override for tests). No env reads.
   - Auth: create/cache RS256 service-account JWT assertion using workspace `ring`, exchange at token endpoint via shared HTTP client, cache access token with expiry/refresh; single-flight refresh behavior per adapter/connection as appropriate; never log private key/token.
   - Send: `POST /v1/projects/{project_id}/messages:send` with correct HTTP v1 notification/data/android/apns/webpush payload mapping from `ChannelMessage`; parse response name; map 400 invalid argument, 401/403 auth/config, 404 UNREGISTERED stale token, 429/quota/rate, 5xx retryable/ambiguous per research. Return device/token invalid signal in outcome so W3 can invalidate only permanently rejected tokens.
   - Test: service-account OAuth token exchange probe and/or `validate_only` where supported; never deliver to a customer device in default test.
2. **APNs token API**
   - Config: `team_id`, `key_id`, `private_key` (`.p8` secret), `bundle_id`/topic, `environment` production/sandbox, optional default push type/priority, endpoint override for tests.
   - Auth: ES256 JWT with `iss=team_id`, `iat`, `kid=key_id` using `ring`, cached/reused within provider validity; HTTP/2 via shared `reqwest` client; `apns-topic`/`apns-push-type`/priority headers; `authorization: bearer`.
   - Send: APNs `/3/device/{token}` payload (`aps` alert/badge/sound/content-available + custom data mapped from message); HTTP/2; map 400/403/404/405/410 Unregistered/429/500/503 and `reason` JSON to config/auth/permanent/retryable/ambiguous; identify invalid tokens for W3.
   - Test: local key/JWT config validation; if no safe remote probe exists report `config_only` (do not send APNs push to user devices).
3. **OneSignal**
   - Config: `app_id`, `api_key` secret, optional `base_url`, optional event stream secret/header.
   - Send: correct OneSignal API request (research exact endpoint/auth `Authorization: Key ...` or current documented scheme; targeting aliases/external_id/subscription id as research) with notification title/body/data; parse id/recipients; map errors/stale subscription outcomes; test via safe app/config read or `config_only`.
   - Callback: verify Event Streams shared header/HMAC per research (if documented), parse delivery/click/unsubscribe/bounce-like events into normalized events; safe failure when not configured.
4. **Expo Push**
   - Config: optional `access_token` secret (required when Push Security enabled), optional `project_id`/`project_ids`, `base_url` default `https://exp.host`, endpoint override for tests.
   - Send: `POST /push/send` or documented `/v2/push/send` per research; target ExpoPushToken; payload title/body/data/sound/badge; map ticket errors (`DeviceNotRegistered`, `MessageTooBig`, `InvalidCredentials`, 429/5xx) to W2 errors/invalid-token signal; parse receipts endpoint if implemented (`/push/getReceipts` with project restriction) or report receipts deferred.
   - Test: config-only or documented safe probe; never deliver to customer device in default test.

## Requirements

- Implement W2 `ChannelProviderAdapter`: manifest, validate_config, test_connection, send, refresh_credentials (for token/service-account refresh if adapter manages cache), verify_callback/parse_callback where relevant.
- Manifests: channel `push`, keys `fcm_v1`? (`fcm` modern provider key vs legacy; coordinate with W1/W2 key choices—use `fcm` for modern HTTP v1 and legacy compatibility as separate connection metadata/provider key only if already defined by W2; do not create conflicting provider keys), `apns`, `onesignal`, `expo`. Logo keys `fcm` (Firebase), `apns` (Apple/APNs fallback), `onesignal`, `expo` per W10. Setup fields public/secret exactly as research §5.1; truthful capabilities/device providers (`fcm`/`apns`/`onesignal`/`expo`), non-destructive tests, token refresh.
- Payload mapping must be provider-appropriate and preserve `ChannelMessage` data/subject/body; no secret leakage in errors/captures.
- Use W2 shared HTTP client/SSRF/redaction/error classification; use `ring`/base64 no new crates beyond W2-approved features.
- `mod.rs` returns all adapters; no W2 edits.
- Tests with local fake HTTP/2 or mocked HTTP transports/wire fakes: JWT claims/signature includes correct algorithm/iss/kid/aud/exp, auth headers, request paths/body mapping, token refresh/cache behavior, error/admission/stale-token mapping for each provider, callback verify/parse, test probe never sends to a customer device, no secrets in Debug/log/error. No live provider calls.
- Follow TDD where practical; add focused tests per provider.

## Verification

```bash
cargo fmt --all -- --check
cargo test -p open-engage-connectors
cargo clippy -p open-engage-connectors --all-targets -- -D warnings
```

## Report

Report provider keys/final manifest fields, JWT/token cache/refresh design, device provider compatibility mapping W3 needs, error/stale-token classification, callback support/limitations, tests/commands/results, and sandbox/live verification caveats.
