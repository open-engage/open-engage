# W8B — Official SMS adapters: Vonage Messages API v1, Plivo

**Depends:** W2. Read W2's completion report and landed adapter/manifest/official seam before coding.
**Model:** `console-vercel/deepseek/deepseek-v4.1-flash-1214` (opencode2)
**Read first:** `AGENTS.md`, plan `README.md`, research `05-current-audit-and-refactor-plan.md` §3.2–3.8, `03-sms-providers.md` (Vonage and Plivo sections, callback/opt-out/error matrices), and W2 channel contracts. Re-check provider docs via Context7/Firecrawl where auth/endpoints/signatures matter.

## Ownership (do not edit outside)

- `crates/connectors/src/channels/official/sms/**` only (provider modules + tests + existing stub `mod.rs`)
- New test fixtures under that directory if needed

Do not edit W2 connector files, Cargo manifests, engine/storage/API/UI. Report seam needs instead of editing outside ownership. Preserve dirty worktree.

## Goal

Add per-connection adapters for two real SMS providers on the W2 contract: auth, send request/response, delivery-receipt/inbound webhook verification, STOP/START opt-out normalization, error classification, bounded response capture, non-destructive connection test, and truthful manifests/capabilities.

## Providers

1. **Vonage Messages API v1**
   - Auth/config: API key/secret/application ID/private key or API key+secret as required by research; from number/sender; endpoint override for tests. Follow research `03-sms-providers.md` exact auth and endpoint (`/v1/messages`) details; support both documented auth modes only if research confirms.
   - Send: correct JSON payload for SMS; extract message UUID; map documented HTTP/provider errors (401/403/422/429/5xx, invalid sender/recipient, rate limit) to W2 `ProviderError`; respect retry-after.
   - Callback: verify Vonage webhook signature/JWT per research (or documented Header auth) using per-connection config; replay/time validation; parse `message-status` DLR events and inbound SMS (`text`/`keyword`/`msisdn`) into `NormalizedEvent` including opt-out/opt-in keyword mapping. Do not mark unverifiable callbacks authenticated.
   - Non-destructive test: safe account/application read/config check as documented; never send SMS.
2. **Plivo**
   - Auth: Basic auth with auth ID/auth token; source number/sender ID, endpoint override for tests. Follow research for exact endpoint (`/v1/Account/{auth_id}/Message/` or current documented version).
   - Send: correct JSON/form payload; extract message UUID; map errors (401/403/429/4xx/5xx) with retry classification.
   - Callback: verify Plivo signature per research (`X-Plivo-Signature-V3` etc.), canonical URL/body timestamp handling; parse DLR/inbound SMS, opt-out keywords into normalized events. Reject invalid/expired signatures before parsing.
   - Non-destructive test: safe account read/config check as documented; never send SMS.

## Requirements

- Implement W2 `ChannelProviderAdapter`: manifest, validate_config, test_connection, send, refresh_credentials (no-op), verify_callback, parse_callback.
- Manifests: channel `sms`, keys `vonage|plivo`, fields/public/secret config, logo metadata keys `vonage|plivo` matching W10, truthful capabilities (`direct_send`, `inbound_callbacks`, `delivery_receipts`, `opt_out_keywords`, non-destructive test), docs URL. No env reads in adapter methods.
- Use W2 shared HTTP/error/redaction/SSRF helpers. Secrets never logged/serialized/returned.
- `mod.rs` returns both adapters; no W2 edits.
- Tests with local fake HTTP/wire fakes: auth header/body shape, sender/recipient, success id, errors/retry-after, callback signature valid/invalid/expired, DLR/inbound/STOP/START parsing, test probe never calls send. No live calls.

## Verification

```bash
cargo fmt --all -- --check
cargo test -p open-engage-connectors
cargo clippy -p open-engage-connectors --all-targets -- -D warnings
```

## Report

Report implemented auth/endpoints/payload/error/callback/opt-out mappings, docs corrections found, tests/results, logo keys/asset expectations, and limitations needing sandbox/live verification.
