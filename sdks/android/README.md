# Open-Engage Android SDK (`sdks/android`, CARD-013)

Kotlin SDK mirroring web-js semantics (05 §2/§3.2): durable Room FIFO queue
surviving process death, WorkManager unique-work flush on connectivity/background,
identity-ack ordering, consent gate, `openengage-android` library name.

## Build and test

Use a JDK compatible with Android Gradle Plugin 8.5.2 and set `ANDROID_HOME` to an SDK containing platform 34. The SDK builds as a standalone Gradle project. The following command was verified with Gradle 8.14 from `sdks/android`.

```sh
gradle testDebugUnitTest assembleDebug lintDebug
```

Robolectric exercises Room persistence across database reopen and receipt parsing. Process death, connectivity callbacks and WorkManager scheduling still need device or emulator coverage. The manifest supplies internet and network-state permissions. The minimum supported Android API level is 24.

## Usage

```kotlin
class App : Application() {
    override fun onCreate() {
        super.onCreate()
        val client = OpenEngage.init(this, OpenEngageConfig(writeKey = "oe_...", apiHost = "https://api.example.com"))
        client.installBackgroundFlush(this) // foreground/background flush triggers
    }
}
// anywhere (suspend):
client.identify("u_123", mapOf("plan" to "pro"))
client.track("cart_item_added", mapOf("sku" to "SKU-1"))
client.consent(ConsentInput(listOf(ConsentGrant("email", "marketing", "granted"))))
client.flushNow()
```

Init once from `Application.onCreate`. The write key lives in app config
only and is never logged. `onError`/`onQueueDrop` fire on the main thread and
receive envelopes that may contain host-supplied trait values — handle them
as sensitive data. No auto-capture, no wake locks, no third-party endpoints.
