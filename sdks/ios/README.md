# Open-Engage iOS SDK (`sdks/ios`, CARD-014)

Swift SDK mirroring web-js semantics (05 §2/§3.3): durable JSONL file queue in
Application Support surviving termination, foreground + background URLSession
flush, identity-ack ordering, consent gate, `openengage-ios` library name.

## Toolchain status (authoring environment, 2026-12-28)

Verified on this machine (macOS host, Swift 6.2.4, Xcode present):

```bash
cd sdks/ios
swiftc -typecheck Sources/OpenEngageSDK/*.swift                                  # clean (macOS)
swiftc -sdk "$(xcrun --sdk iphoneos --show-sdk-path)" \
       -target arm64-apple-ios15.0 -typecheck Sources/OpenEngageSDK/*.swift      # clean (iOS SDK, exit 0)
swift test                                                                       # 6 XCTest cases pass (macOS host)
xcodebuild test -scheme OpenEngageSDK -destination 'platform=iOS Simulator,...'  # NOT run here
```

`swift test` runs the pure-logic + fake-transport suite on the Mac host
(Package.swift lists macOS 12 for that purpose). Simulator integration
(SDK-042: terminate offline → relaunch → 3 events once, FIFO) still needs a
pinned simulator run via `xcodebuild test` in CI — not claimed here.

## Background sessions

Drains run on a `URLSessionConfiguration.background(withIdentifier:
"dev.openengage.sdk.flush")` session with a stable identifier. The host app
must, in `application(_:handleEventsForBackgroundURLSession:)`, let the SDK
recreate that session (it is a process-wide singleton in `URLSessionTransport`)
and call the completion handler after processing. Unacked batches are re-sent
on next launch with preserved `messageId`s (server dedupe absorbs duplicates).
No `BGTaskScheduler` entitlement is required in v0.1.

## Usage

```swift
let client = OpenEngageClient(config: OpenEngageConfig(writeKey: "oe_..."))
await client.identify(userId: "u_123", traits: ["plan": "pro"])
await client.track(event: "cart_item_added", properties: ["sku": "SKU-1"])
await client.consent(ConsentInput(grants: [ConsentGrant(channel: "email", purpose: "marketing", status: "granted")]))
_ = await client.flush()
```

The write key lives in app config only and is never logged. Queue files are
app-sandbox private with `.completeUntilFirstUserAuthentication` protection
on iOS. No auto-capture, no extra endpoints, no third-party requests.
