# SDK development checks

SDK source code remains production code and should use the same unit-only policy
as the rest of the repository. Follow the root `AGENTS.md`: keep deterministic,
lightweight unit tests for important local rules; do not add API conformance,
HTTP integration, database-backed, device end-to-end, or network test suites.

When a change needs a platform unit check, select only that SDK:

| SDK | Local command |
| --- | --- |
| Web (`sdks/web-js`) | `./scripts/check-sdks.sh web` |
| Rust (`sdks/server-rust`) | `./scripts/check-sdks.sh rust` |
| Android (`sdks/android`) | `./scripts/check-sdks.sh android` |
| iOS (`sdks/ios`) | `./scripts/check-sdks.sh ios` |

The script has no `all` mode. It runs only the selected SDK's retained unit
tests. Use platform toolchains already available to the developer; there is no
shared wire-fixture or external API test service.

Production API descriptions stay in `crates/contracts/openapi.json`, and SDK
runtime validation stays in the SDK implementations. Removing contract tests
does not remove either production contract or runtime validation.

Old SDK conformance, PostgreSQL pipeline, browser/device end-to-end, and full-
workspace commands in earlier engineering records are historical and
superseded. Their reports are not current-tree verification.
