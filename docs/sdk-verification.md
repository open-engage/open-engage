# SDK verification

Reproducible local commands and the CI lanes that run the four client SDKs.
Every suite reads the shared wire fixture at
`crates/contracts/fixtures/wire.json`; if a fixture is missing the test fails,
and a missing toolchain fails the check instead of reporting a skip.

## Commands

Run from the repository root. The script checks toolchains up front and exits
non-zero when a dependency is absent.

| SDK | Prerequisites | Local command | Underlying test command |
| --- | --- | --- | --- |
| Web (`sdks/web-js`) | Node 22+, npm | `./scripts/check-sdks.sh web` | `npm --prefix sdks/web-js test` |
| Rust (`sdks/server-rust`) | Rust toolchain | `./scripts/check-sdks.sh rust` | `cargo test --locked -p open-engage-sdk` |
| Android (`sdks/android`) | Compatible JDK (CI pins 17), Gradle 8.14, Android SDK platform 34 (`ANDROID_HOME`) | `./scripts/check-sdks.sh android` | `gradle -p sdks/android testDebugUnitTest` |
| iOS (`sdks/ios`) | macOS, Swift/XCTest (`xcrun`) | `./scripts/check-sdks.sh ios` | `swift test --package-path sdks/ios` |

`./scripts/check-sdks.sh all` runs them in sequence and stops at the first
missing toolchain. The Android check requires Java to be present but leaves JDK
compatibility to Gradle (CI pins JDK 17; a compatible local JDK such as 21 is
allowed), requires Gradle 8.14 and `platforms/android-34`; the iOS check rejects
non-macOS hosts; the web check rejects Node older than 22. CI installs Android
platform 34 with `sdkmanager` when the runner image does not already include it.

The main quality gate still owns Rust, the workspace and PostgreSQL:

```sh
source /tmp/oe-phase01.KIdPtd/test.env   # fresh disposable PG admin URL
./scripts/check-quality.sh required
```

The V01 SDK-to-API pipeline test and the opt-in Node producer smoke live in the
same required CI job:

```sh
cargo test --locked -p openengage --test sdk_pipeline
cargo test --locked -p openengage --test sdk_pipeline -- --ignored
```

The second command runs every ignored `sdk_pipeline` case, so future ignored
Node producer cases are picked up without another job or Cargo build. The
standalone producer script is also runnable directly:

```sh
node apps/openengage/tests/sdk_pipeline/web_sdk_smoke.mjs
```

## CI lanes (`.github/workflows/quality.yml`)

- `quality` (ubuntu-latest, PostgreSQL 18 service, Node 22, Rust stable):
  runs Web `npm test`, `./scripts/check-quality.sh required` (Rust SDK via the
  workspace build, all Rust suites and dashboard checks), then the ignored
  `sdk_pipeline` cases.
- `android` (ubuntu-latest, JDK 17, Gradle 8.14, Android API 34 from the
  runner image or installed with `sdkmanager` when absent):
  `./scripts/check-sdks.sh android`.
- `ios` (macos-latest): `./scripts/check-sdks.sh ios`.

All lanes run on every push and pull request, including shared contract and
fixture changes. The workflow only has `contents: read` permission; it does not
publish, deploy or use secrets. Platform path filtering is not configured:
GitHub Actions cannot filter individual jobs natively without an extra paths
filter action, and the required quality gate must keep running on every change.

## Coverage limits

- **Web:** Node tests use in-memory/IndexedDB fakes; no real browser, multi-tab
  or browser eviction coverage. `npm test` runs whatever the package script
  lists (currently `test/sdk.test.mjs` and `test/ssr.test.mjs`; SDK owners keep
  that list current).
- **Android:** Robolectric unit tests cover Room migration, receipts and
  lifecycle logic only. Real device/emulator checks (process death, WorkManager
  scheduling, Doze, connectivity callbacks, disk full) remain open.
- **iOS:** `swift test` runs the macOS host XCTest suite with a fake transport
  and file queue. Simulator and physical-device scenarios (background URLSession
  completion, app suspension, disk pressure, relaunch) remain open and need
  `xcodebuild test` on a pinned simulator or device in a later lane.
- **Rust:** unit/HTTP tests run against PostgreSQL via `TestDb`; transactional
  outbox PostgreSQL tests in `sdks/server-rust/tests/outbox_pg.rs` skip when
  `psql` or `OPENENGAGE_TEST_DATABASE_URL` is absent, as documented in that
  test. Real provider and end-to-end customer-backend flows are not covered.

CI results are not available from a local worktree; only the local commands
above are verified there.
