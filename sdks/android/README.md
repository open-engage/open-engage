# Open-Engage Android SDK (`sdks/android`, CARD-013)

Kotlin SDK mirroring web-js semantics (05 §2/§3.2): durable Room FIFO queue
surviving process death, WorkManager unique-work flush on connectivity/background,
identity-ack ordering, consent gate, `openengage-android` library name.

## Toolchain status (authoring environment, 2026-12-28)

BLOCKED_TOOLCHAIN for compilation — evidence from the authoring machine:

```
$ which gradle kotlinc java; ls $ANDROID_HOME
gradle not found
kotlinc not found
/Applications/Android Studio.app/Contents/jbr/Contents/Home/bin/java
ls: : No such file or directory        (ANDROID_HOME unset/empty)
```

So the sources below are complete but **not compiled or test-run**. AGP/Kotlin/
Room/WorkManager versions in `build.gradle.kts` are marked `[UNVERIFIED]`.

## Build / test (once an Android SDK is present)

```bash
export ANDROID_HOME=<path-to-sdk>   # or ANDROID_SDK_ROOT
# include this module from the host app settings.gradle.kts, e.g.:
#   include(":openengage-android"); project(":openengage-android").projectDir = file("sdks/android")
./gradlew :openengage-android:assembleRelease
./gradlew :openengage-android:testDebugUnitTest      # Robolectric PR gate (SDK-020…029)
./gradlew :openengage-android:connectedDebugAndroidTest  # emulator: process-death persistence (SDK-022)
```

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
