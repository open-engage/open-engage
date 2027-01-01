# Open-Engage Android SDK (`sdks/android`, CARD-013)

Kotlin SDK mirroring web-js semantics (05 §2/§3.2, A01/A03/A05): durable Room v2
FIFO queue surviving process death, WorkManager unique-work flush on
connectivity/background, identity-ack ordering, local purpose-scoped consent,
`openengage-android` library `0.2.0`.

## Build and test

Use a JDK compatible with Android Gradle Plugin 8.5.2 and set `ANDROID_HOME` to an SDK containing platform 34. The SDK builds as a standalone Gradle project. The following command was verified with Gradle 8.14 from `sdks/android`.

```sh
gradle testDebugUnitTest assembleDebug lintDebug
```

Robolectric covers Room persistence across reopen, v1→v2 migration (dedupe +
quarantine), SharedPreferences migration, storage failure, consent/revocation,
logout/`forgetLocal`, v1/v2 receipt fixtures, retry budget/clock-backwards,
429/401 pause persistence, 413 batch splitting, background diagnostics and the
shared `sdks/conformance/` vectors (backoff/Retry-After, receipts, stable IDs
across retry/restart, eviction/shutdown durability).
The manifest supplies internet and network-state permissions. The minimum
supported Android API level is 24.

## Disposable emulator process-restart verification

`scripts/verify-disposable-emulator.sh` verifies A05 across real Android
process death on a new disposable headless emulator. It builds
`assembleDebugAndroidTest` offline with cached Gradle 8.14 and JDK21 (using the
SDK's local `aapt2` via `-Pandroid.aapt2FromMavenOverride` when the Maven aapt2
artifact is not cached), creates a unique AVD in an isolated `ANDROID_AVD_HOME`
under `/tmp/oe-phase01.KIdPtd`, selects an explicit free even port, and confirms
the AVD name on every `adb -s emulator-<port>` command. It never lists, installs
on, stops or alters existing devices or AVDs; it removes only its own temporary
AVD directory and emulator process.

```sh
ANDROID_HOME="$HOME/Library/Android/sdk" \
JAVA_HOME="/Applications/Android Studio.app/Contents/jbr/Contents/Home" \
sdks/android/scripts/verify-disposable-emulator.sh
```

`src/androidTest/.../ProcessRestartInstrumentationTest.kt` uses fake transports
and synthetic data only (no HTTP, live API or provider) and runs three separate
instrumentation processes with `adb shell am force-stop com.openengage.sdk.test`
between phases:

1. Offline phase: persists local consent, enqueues identify/analytics/marketing
   events, revokes the marketing purpose (blocking its queued row and denying
   new marketing events), and flushes against an offline transport. Assertions
   require all four rows to remain with their original IDs and the revoked row
   in `blocked_consent`.
2. Relaunch phase: reads the phase-1 manifest, confirms a new PID, confirms the
   prior marketing revocation still denies capture, and flushes with a recording
   fake transport returning valid v2 `202` receipts. Assertions require exactly
   the two expected batches (identify alone, then the two allowed analytics
   events), the same IDs once in order, no marketing/denied sends, and only the
   blocked row left queued. A second flush sends nothing.
3. Second relaunch phase: confirms another new PID, revocation still blocks, and
   no duplicate request is emitted.

Limits: this checks a single API 36.1 `google_apis_playstore` `arm64-v8a` AVD
with a fake transport and immediate force-stop between phases; it does not cover
Doze, airplane-mode transitions, WorkManager timing, disk-full or physical
devices.

## Usage

```kotlin
class App : Application(), OpenEngageConfigProvider {
    override fun onCreate() {
        super.onCreate()
        val config = OpenEngageConfig(
            writeKey = "oe_...",
            apiHost = "https://api.example.com",
            sourceNamespace = "production",
            onDiagnostic = { code, count -> /* safe background diagnostics */ },
        )
        val client = OpenEngage.init(this, config, this)
        client.installBackgroundFlush(this)
    }

    override fun configForBackground(context: Context): OpenEngageConfig? =
        OpenEngageConfig(writeKey = "oe_...", apiHost = "https://api.example.com", sourceNamespace = "production")
}
// anywhere (suspend):
client.identify("u_123", mapOf("plan" to "pro"))
client.track("cart_item_added", mapOf("sku" to "SKU-1"))
client.consent(ConsentInput(listOf(ConsentGrant("email", "marketing", "granted")))) // local only
client.flushNow()
client.forgetLocal()
```

Init once from `Application.onCreate`. The write key lives in app config only
and is never logged or persisted in queue rows (auth-pause metadata stores only
a SHA-256 fingerprint so a changed key clears the pause). `onError`/`onQueueDrop`
fire on the main thread and receive envelopes that may contain host-supplied
trait values — handle them as sensitive data. Timer, connectivity and
WorkManager flushes use `onDiagnostic(code, count)` only and never pass raw
envelopes or traits.

- **Queue:** Room v2 is authoritative; there is no in-memory fallback.
  `QueuedAck.NotQueued("storage_failed")` is returned when storage fails.
  Rows are keyed by `(sourceNamespace, messageId)`; same ID + same envelope is
  idempotent, same ID + different content returns `id_conflict`. The database is
  bound to the first `sourceNamespace`; a mismatched config fails closed with
  `source_mismatch` and never reuses prior identity or consent until
  `forgetLocal()` purges and rebinds it. Corrupt rows are quarantined without
  blocking valid rows behind them.
- **Retry/ACK:** `POST /v1/batch` sends `X-OpenEngage-Receipt-Version: 2`.
  Valid v2 receipts must match per-index non-null message IDs/statuses/codes
  and counts, reject contradictory `results[]`/`errors[]`, and require
  `duplicate_event` for duplicate results; valid v1 fallback remains accepted
  using overflow-safe totals. Multiple `errors[]` entries may share one
  rejected index (for example multiple schema-violation fields); all entries
  are validated against the result/ID and preserved as field errors while the
  rejected count uses distinct indexes. Only a validated HTTP `202` receipt can
  settle a batch; malformed/ambiguous `202`, non-`202` `2xx` responses, and all
  whole-batch `409`s (including `duplicate_event`) delete nothing, retain rows
  with the same IDs under bounded backoff, and report safe `invalid_response`.
  Single-ingest `409 duplicate_event` semantics are unchanged. Rejected v2
  items including `id_conflict` delete only that item and surface its code.
  Attempted rows retry with original IDs only
  until `first_attempt_at + retryBudgetMs - retrySafetyMarginMs` (default
  24 h − 5 min) using a persisted high-water clock; past that they surface as
  `retry_budget_exhausted` through the drop path. Never-attempted rows use the
  separate `unattemptedTtlMs` (default 30 d). `shutdown(deadlineMs)` stops new
  acceptance and leaves unacked rows durable.
- **Consent:** local consent is stored in Room, scoped by purpose
  (`analytics` default, plus `marketing`, `functional`, `service`; unknown
  purposes are denied). Revocation blocks matching pending rows and is
  rechecked after claim before HTTP. The SDK never calls the admin
  `/v1/profiles/{user_id}/consents` endpoint; `ConsentResult.local=true` and
  `serverSync="requires_backend"` (also a safe `onError` note) state that
  server sync is a customer-backend operation.
- **Reset/logout:** `reset()` best-effort flushes, bumps the identity era,
  rotates `anonymousId`, clears stored user/traits, and prevents a new user
  from inheriting prior grants. `forgetLocal()` clears identity, queue,
  quarantine, consent/sync records and counters; server erasure is reported as
  `serverDeletion="requires_backend"`.
- **WorkManager:** unique work `openengage-flush-v1` (`KEEP`) with CONNECTED
  constraint and exponential backoff. A fresh process rebuilds the client from
  the registered `OpenEngageConfigProvider`; missing config returns
  `Result.retry()` rather than permanent failure. Partial progress schedules a
  follow-up work request (`APPEND_OR_REPLACE`). WorkManager timing is not an
  exact promise.
- No auto-capture, no wake locks, no privileged/admin keys, no third-party
  endpoints.
