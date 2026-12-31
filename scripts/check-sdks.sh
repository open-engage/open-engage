#!/usr/bin/env bash
# Run SDK test suites with explicit toolchain checks. Missing dependencies fail;
# a suite is never skipped as green. Pick a platform, or `all` for a full local run.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

mode="${1:-all}"
case "$mode" in
    web | rust | android | ios | all) ;;
    *)
        echo "usage: $0 [web|rust|android|ios|all]" >&2
        exit 2
        ;;
esac

require() {
    local cmd="$1" hint="$2"
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "error: $cmd not found; $hint" >&2
        exit 1
    fi
}

check_web() {
    require node "install Node 22"
    require npm "install Node 22 (npm is bundled)"
    local major
    major="$(node -p 'process.versions.node.split(".")[0]')"
    if [[ "$major" -lt 22 ]]; then
        echo "error: web SDK tests require Node 22+ (found $(node --version))" >&2
        exit 1
    fi
    npm --prefix sdks/web-js test
}

check_rust() {
    require cargo "install a Rust toolchain"
    cargo test --locked -p open-engage-sdk
}

check_android() {
    require java "install a compatible JDK (CI pins JDK 17)"
    require gradle "install Gradle 8.14"
    local gradle_output gradle_version
    if ! gradle_output="$(gradle --version 2>/dev/null)"; then
        echo "error: failed to run gradle --version" >&2
        exit 1
    fi
    gradle_version="$(printf '%s\n' "$gradle_output" | awk '/^Gradle / {print $2; exit}')"
    if [[ "$gradle_version" != "8.14" ]]; then
        echo "error: Android SDK tests require Gradle 8.14 (found ${gradle_version:-unknown})" >&2
        exit 1
    fi
    local android_sdk="${ANDROID_HOME:-${ANDROID_SDK_ROOT:-}}"
    if [[ -z "$android_sdk" ]]; then
        echo "error: set ANDROID_HOME or ANDROID_SDK_ROOT to an Android SDK with platform 34" >&2
        exit 1
    fi
    if [[ ! -d "$android_sdk/platforms/android-34" ]]; then
        echo "error: Android SDK platform 34 not found at $android_sdk/platforms/android-34" >&2
        exit 1
    fi
    gradle -p sdks/android testDebugUnitTest
}

check_ios() {
    if [[ "$(uname -s)" != "Darwin" ]]; then
        echo "error: iOS SDK tests require macOS with Swift and XCTest" >&2
        exit 1
    fi
    require swift "install Xcode command line tools"
    require xcrun "install Xcode"
    swift test --package-path sdks/ios
}

if [[ "$mode" == "web" || "$mode" == "all" ]]; then
    check_web
fi
if [[ "$mode" == "rust" || "$mode" == "all" ]]; then
    check_rust
fi
if [[ "$mode" == "android" || "$mode" == "all" ]]; then
    check_android
fi
if [[ "$mode" == "ios" || "$mode" == "all" ]]; then
    check_ios
fi
