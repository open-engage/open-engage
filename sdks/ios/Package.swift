// swift-tools-version:5.9
import PackageDescription

// Open-Engage iOS SDK (CARD-014). macOS 12 is listed so the pure-logic
// XCTest suite can run on a Mac host (`swift test`); the SDK targets iOS 15+.
let package = Package(
    name: "OpenEngageSDK",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [
        .library(name: "OpenEngageSDK", targets: ["OpenEngageSDK"])
    ],
    targets: [
        .target(name: "OpenEngageSDK", path: "Sources/OpenEngageSDK",
                linkerSettings: [.linkedLibrary("sqlite3")]),
        .testTarget(name: "OpenEngageSDKTests", dependencies: ["OpenEngageSDK"])
    ]
)
