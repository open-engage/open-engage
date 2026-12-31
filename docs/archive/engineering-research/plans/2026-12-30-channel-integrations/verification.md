# W9 — Channel integrations verification

Date: 2026-12-31
Baseline commit/worktree: current uncommitted W1–W10 worktree (no production code changed by W9).

## Scope

W9 added cross-cutting tests only and verified the provider-agnostic channel integrations matrix with PostgreSQL 18 and local fakes/loopback HTTP servers. No live provider calls, credentials, or provider network access were used. Existing tests and assertions were left intact; no production code, provider adapters, or spec files were edited.

## Test files added

| File | Tests | Coverage |
| --- | --- | --- |
| `crates/engine/tests/channel_dispatch_matrix.rs` | 6 | retryable/rate-limited fallback then success with shared ledger/attempts; replay duplicate skip; accepted-first short-circuit; callback lifecycle/bounce/complaint/failed reason mapping; channel-scoped opt-out across provider switch with SMS unaffected and opt-in restore; push preferred-connection/partial success and zero-device/no-compatible-candidate clean failure |
| `crates/engine/tests/channel_env_dispatch.rs` | 1 | env-only SES/Twilio bootstrap idempotency, secret-free public config/NULL ciphertext, loopback wire requests/auth/body/status callbacks/ledger/attempts/provider responses, env secret rotation changing signatures without DB changes, env removal disabling connections/routes and preventing provider calls |
| `apps/openengage/tests/channel_matrix_http.rs` | 1 | real HTTP server: custom HMAC provider/connection secret safety, signed valid callback applied/sanitized, replay idempotent, invalid signature/expired timestamp/provider mismatch/unknown connection/malformed body rejected with audits and no secret leakage; ConfigOnly connection test returns `config_only` with `connection.test` audit and no ledger/attempts/provider responses |
| `apps/openengage/resources/js/lib/providerAssets.test.ts` | 3 | manifest logo keys to existing local SVGs, `apns` fallback declaration, root/sanitized/no-external-href SVG checks, frontend brand registry agreement with manifest |
| `apps/openengage/resources/js/components/channels/channels-components.test.ts` | 5 | Channels cards env read-only state/routing fallback order/status copy, recommended add-provider and webhook bridge/in-app states, alert/live result regions, ProviderPicker local logos/badges/custom-provider entry/empty search, custom provider draft validation/payload trimming |

Total new tests: 8 Rust + 8 JS.

## Verification commands and results

PostgreSQL 18 test database: `OPENENGAGE_TEST_DATABASE_URL` sourced from `/tmp/oe-phase01.KIdPtd/test.env` (container `oe-w3-pg`). For `cargo test --workspace`, `OPENENGAGE_PSQL` pointed at a temporary wrapper that runs `psql` inside `oe-w3-pg` and rewrites the host-mapped port `127.0.0.1:32773` to the container-local `127.0.0.1:5432`; this is required only by `sdks/server-rust/tests/outbox_pg.rs`, which shells out to `psql`.

| Command | Exit | Result |
| --- | --- | --- |
| `cargo fmt --all -- --check` | 0 | clean |
| `cargo clippy --workspace --all-targets -- -D warnings` | 101 | fails on pre-existing production lints (see Defects below); new test files are clean. Re-run with those three pre-existing lints allowed (`-A clippy::result_large_err -A clippy::expect_used -A clippy::useless_vec`) exits 0. |
| `source /tmp/oe-phase01.KIdPtd/test.env && OPENENGAGE_PSQL=<container wrapper> cargo test --workspace` | 0 | 560 passed, 0 failed, 2 ignored (existing ignored tests in `sdk_pipeline`). Relevant channel suites: `channel_dispatch_matrix` 6 passed; `channel_env_dispatch` 1 passed; engine `channel_integrations` 9 passed; migrators `channel_integrations` 2 passed; `channel_matrix_http` 1 passed; `channels_http` 5 passed; `channels_sends_http` 2 passed; `outbox_pg` 5 passed. |
| `cd apps/openengage && npm run types:check` | 0 | `tsc --noEmit` clean |
| `cd apps/openengage && npm run check` | 1 | formatting issues in 64 pre-existing files (list unchanged by W9; see Defects). Targeted `npx vp check --fix resources/js/lib/providerAssets.test.ts resources/js/components/channels/channels-components.test.ts` then `npx vp check` on those two files exits 0 with fmt/lint/types clean. |
| `cd apps/openengage && npm run test:unit` | 0 | 27 files, 272 tests passed (baseline was 25 files / 264 tests; W9 added 2 files / 8 tests) |
| `cd apps/openengage && npm run build` | 0 | 5701 modules transformed; local provider SVGs and Channels/ChannelSetup/Integrations chunks built |

Notes on command failures:
- A first full `cargo test --workspace` run failed only the 5 `open-engage-sdk` `outbox_pg` tests because `psql` is not on the host PATH (and a wrapper must use the container-local DB port). With the wrapper above, all 5 pass.
- An earlier baseline `cargo test --workspace` run failed once on `open_engage_engine::ingestion::tests::versioned_console_limit_update_throttles_live_admission` (`expected rate limited, got Ok(SingleAck...)`). It passed standalone, passed in the final full workspace run, and appears intermittently flaky rather than related to W9. Recorded as a pre-existing flake.

## 10-item matrix coverage

1. **Migration/upgrade** — `crates/migrators/tests/channel_integrations.rs`: fresh install and idempotent upgrade, upgrade from previous schema preserving ledger/provider events/devices/jobs/provider responses/devices/templates/suppressions, channel table constraints, one default route, cross-channel FK rejection, legacy provider strings/dedupe rows readable. `channel_env_dispatch.rs` adds env bootstrap idempotency and removal. Legacy FCM/APNs env compatibility is covered by migrator row preservation plus `crates/connectors` environment resolver unit tests; no new end-to-end legacy APNs/FCM env dispatch integration test was added.
2. **Environment compatibility** — `channel_env_dispatch.rs` covers SES/Twilio env-only connections/default routes, wire dispatch through env resolver, secret-free DB/API-facing config, rotation, and removal failing without provider calls. `channels_http.rs` and `channels_sends_http.rs` cover read-only env connection API behavior and secret handling.
3. **Connections/routing** — `channels_http.rs` covers auth matrix, connection CRUD/test/disable/enable/delete permission and audit flows, provider catalog, OAuth start/callback; `channels_sends_http.rs` covers sends, test connection, templates/filters; `channel_dispatch_matrix.rs` adds default/fallback order, accepted-first, pinned/override behavior exercised at dispatch, and replay; `channel_integrations.rs` covers pinned/ambiguous no-fallback and credential refresh/rotation.
4. **Dispatch/fallback/idempotency** — `channel_integrations.rs` (fallback/attempt caps/pinned/ambiguous, Twilio sent, journey routing, in-app reachability) plus new `channel_dispatch_matrix.rs` retryable/rate-limited fallback, shared message ID/attempt rows/no duplicate ledger, replay skip, callback lifecycle, opt-out/opt-in across providers with channel scope, and accepted-first short-circuit.
5. **Push device routing** — `channel_integrations.rs` multi-device partial/invalid-token invalidation and `channel_dispatch_matrix.rs` preferred connection/preferred override/partial success, zero devices, incompatible candidates, and invalid token handling; push adapter payload/config/callback contracts are covered by existing `crates/connectors` unit/wire tests.
6. **Callbacks/events** — `channels_http.rs` scoped callback verification/legacy routes/OAuth; `channel_integrations.rs` generic callbacks verify-first/dedupe per connection/channel-scoped opt-out; new `channel_matrix_http.rs` custom HMAC valid/invalid/expired/replay/provider-mismatch/unknown-connection/malformed body rules, durable apply and rejection audits; new `channel_dispatch_matrix.rs` ledger transitions, bounce/complaint/failed reasons, opt-out/opt-in. SES/Twilio/SendGrid/Mailgun/Postmark/Resend/Vonage/Plivo/FCM/OneSignal/Expo/custom signature/payload unit vectors exist in existing `crates/connectors` tests.
7. **Custom provider safety** — existing `crates/connectors/src/channels/tests.rs` covers template allowlist/JSON escaping/SSRF private/loopback/metadata/redirect/no-proxy/timeout/body limits/HMAC verification/secret redaction/manifest validation; `channels_http.rs` covers CRUD/validation/delete conflict; new `channel_matrix_http.rs` covers real HTTP custom provider/connection secret safety and callback handling.
8. **Summary/nav/marketplace** — `channels_http.rs` auth matrix/summary/provider catalog; `channels_sends_http.rs` nav/marketplace/governance/webhooks; JS `channels.test.ts`, `integrations.test.ts`, `navigation.test.ts` cover five rows/provider counts, verified/test evidence, nav counts/status/default/logo helpers, marketplace statuses/deep links, webhook bridge.
9. **Frontend** — existing JS tests cover Channels helpers, Integrations/Marketplace, Sends provider override, DeliveryLogs canonical channels, governance all-channel rows/caps, nav helpers, provider brand/logo rendering, and no `in_app_webhook` in new UI; new `channels-components.test.ts` adds component render coverage for Channels cards/env read-only/routing fallback/add-provider/webhook bridge/in-app/alert regions, ProviderPicker local logos/badges/custom-provider entry, and custom provider draft validation. Full-page DOM interaction tests (Channels page, nav popover, Marketplace cards, Sends/DeliveryLogs full render/keyboard focus) are not present; coverage there is helper/SSR-component-level.
10. **Logo asset contract** — new `providerAssets.test.ts` plus existing `providerBrand.test.ts` verify local W10 SVGs exist for every manifest logo key, no remote URLs, well-formed sanitized SVG root/no active content/external href, APNs fallback declared, and frontend brand registry matches manifest; `npm run build` confirms broken imports/assets fail the build. Note contract gap below for backend `logo.src` paths.

## Defects / gaps found (for follow-up wave; not fixed in W9)

1. **API contract docs missing channel endpoints** — `docs/specs/01-api-contracts.md` documents `/console/nav` but has no `/v1/channels` endpoint contract. Routes exist in `apps/openengage/src/http/handlers/channels.rs:58-126` (summary, providers, connections, route, custom providers, OAuth, callbacks). Existing tests assert their behavior in `channels_http.rs` and `channel_matrix_http.rs`. Needs contract documentation update (prefer W1/API docs owner).
2. **Manifest `logo.src` static path not served; custom provider logo asset absent** — backend manifests advertise `src: "/provider-logos/{key}.svg"` (e.g. `crates/connectors/src/channels/builtin.rs:49`, `official/email/common.rs:37`, `official/sms/common.rs:35`, `official/push/shared.rs:36`) and custom manifests advertise `CUSTOM_LOGO_SRC = "/provider-logos/custom.svg"` (`crates/connectors/src/channels/custom.rs:32,901-903`). No `/provider-logos/*` static route or `custom.svg` asset exists (`apps/openengage` only serves built frontend assets; tracked assets live under `apps/openengage/resources/js/assets/providers/`). The frontend intentionally ignores `logo.src` and resolves local bundled assets by key (`resources/js/lib/providerBrand.ts:8`), so UI rendering/fallback and build pass, but API consumers following `logo.src` get a dead path and custom providers have no logo asset. Either serve the static path or document `logo.src` as non-routable metadata.
3. **`cargo clippy ... -D warnings` fails on pre-existing production code** —
   - `crates/engine/src/delivery/dispatch.rs:661`: `clippy::result_large_err` for `prepare_candidate` returning `Result<(Value, reqwest::Client), (ProviderError, Value)>` (>=128-byte Err variant).
   - `apps/openengage/src/http/handlers/ingest/financial.rs:104`: `clippy::expect_used` on `parse_allowlist(...).expect("valid ids")`.
   - `apps/openengage/src/http/handlers/ingest/financial.rs:131`: `clippy::useless_vec` for `vec![...]` used once.
   No new W9 test file triggers a clippy error.
4. **`npm run check` fails formatting on 64 pre-existing files** — `vp check` reports formatting issues in untouched files (e.g. `components.json`, `resources/js/assets/providers/manifest.json`, many `resources/js/components/ui/*.tsx`, pages, and `tests/sdk_pipeline/web_sdk_smoke.mjs`). W9's two new JS test files were formatted and pass targeted `vp check`; no unrelated files were reformatted.
5. **Frontend test depth gap** — no full-page/component render or interaction tests for Channels page (`Dashboard/Channels.tsx`), ChannelSetup full page/dialogs (`ConnectionDetailDialog`, `CustomProviderDialog` form behavior), nav popover, Marketplace page cards, or keyboard/focus traversal. W9 added SSR component tests for the core Channels card/picker/custom draft contracts; page/helper tests cover logic/status vocabulary. If W6/W7 expected full-page component tests, add a focused DOM test wave.
6. **Live provider verification intentionally untested** — no real credentials or live SES/Twilio/SendGrid/Mailgun/Postmark/Resend/Vonage/Plivo/FCM/APNs/OneSignal/Expo/custom HTTP accounts were contacted. Wire/auth/error/callback behavior is verified only against local fakes/loopback servers and existing connector unit vectors.

## Known limitations

- PostgreSQL 18 was exercised via local container `oe-w3-pg`; `sdk/server-rust` `outbox_pg` requires a `psql` wrapper because the host has no `psql` and the test DB port is host-mapped. This is an environment requirement, not a test skip.
- `cargo test --workspace` has 2 existing ignored tests in `sdk_pipeline`; none were changed.
- Pre-existing intermittent engine test `versioned_console_limit_update_throttles_live_admission` failed once in the baseline run and passed in the final run; not caused or modified by W9.
- `docs/specs/02-database-schema.sql` already includes `delivery.channel_connections`, `delivery.channel_routes`, `delivery.custom_providers`, and related schema changes (lines 1782-1863+), so no database schema doc edit was made. `docs/specs/01-api-contracts.md` remains out of sync for channel endpoints (gap 1) and was not edited per ownership preference to report.

## Docs updated

- Added this file only: `docs/plans/2026-12-30-channel-integrations/verification.md`.

## Coordinator follow-up (2026-12-31)

A small fix wave after W9 resolved the reported gaps:

- **Page routes (found during W6 verification):** added `GET /channels`,
  `GET /channels/{channel}/setup` and `/console/channels` aliases in
  `apps/openengage/src/http/handlers/dashboard/channel_pages.rs`; the Channels
  page receives the W4 `report_json` summary and both pages pass the session
  prop. `runtime` now asserts page component/props and 401 gating.
- **Defect 1 (API docs):** added §20 "Channel integrations (2026-12-30)" to
  `docs/specs/01-api-contracts.md` with all channel endpoints, scopes, shapes,
  error codes, send/template/read additions, callback semantics and logo
  metadata contract.
- **Defect 2 (dead logo.src):** documented `logo.key` as the bundled-asset
  selector and `logo.src` as informational/non-routable metadata, with
  monogram/text fallback for `apns`, custom and unknown keys (§20.3). No
  remote URLs or new static route added.
- **Defect 3 (clippy):** `prepare_candidate` now boxes its error tuple in
  `crates/engine/src/delivery/dispatch.rs`; removed the `expect`/`vec!` test
  lints in `apps/openengage/src/http/handlers/ingest/financial.rs` and the
  `expect` in `apps/openengage/tests/channel_matrix_http.rs`. `cargo clippy
  --workspace --all-targets -- -D warnings` now exits 0.
- **Migration-count tests:** updated the expected recorded migration count
  from 11 to 12 in `apps/openengage/tests/runtime.rs` for the channel
  migration; `runtime` 6/6 passes.

Re-verification after the fix wave:

- `cargo fmt --all -- --check` — clean.
- `cargo clippy --workspace --all-targets -- -D warnings` — exit 0.
- Engine targeted suites: `channel_dispatch_matrix` 6, `channel_integrations`
  9, `channel_env_dispatch` 1 — all passed.
- App targeted suites: `channel_matrix_http` 1, `channels_http` 5,
  `channels_sends_http` 2, `runtime` 6 — all passed.
- `npm run test:unit` — 27 files / 272 tests passed.

Remaining known gaps after the fix wave: `npm run check` still reports
formatting in 64 pre-existing untouched files; full-page DOM/keyboard tests
for Channels/ChannelSetup/nav/Marketplace remain absent (helper/SSR tests
only); live provider sandboxes were not contacted; the engine ingestion
throttle test remains intermittently flaky (pre-existing).
