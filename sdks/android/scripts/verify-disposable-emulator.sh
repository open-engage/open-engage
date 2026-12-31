#!/usr/bin/env bash
# A05 disposable Android emulator process-restart verification.
#
# Creates a brand-new AVD in an isolated ANDROID_AVD_HOME under
# /tmp/oe-phase01.KIdPtd, boots it headless on an explicit free even port,
# installs only the debug androidTest APK, runs three instrumentation phases
# with `am force-stop` on the disposable test package between phases, and
# removes only its own emulator process and temporary AVD directory.
#
# Never runs `adb devices`, never installs on or stops any existing device,
# never uses a live API (fake transport only), and never edits the worktree.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
SDK_DIR="$REPO_ROOT/sdks/android"
ANDROID_HOME="${ANDROID_HOME:-$HOME/Library/Android/sdk}"
JAVA_HOME="${JAVA_HOME:-/Applications/Android Studio.app/Contents/jbr/Contents/Home}"
GRADLE_BIN="${GRADLE_BIN:-$HOME/.gradle/wrapper/dists/gradle-8.14-all/c2qonpi39x1mddn7hk5gh9iqj/gradle-8.14/bin/gradle}"
AAPT2="${AAPT2:-$ANDROID_HOME/build-tools/36.1.0/aapt2}"
TEST_APK="$SDK_DIR/build/outputs/apk/androidTest/debug/openengage-android-debug-androidTest.apk"
TEST_PACKAGE="com.openengage.sdk.test"
RUNNER="androidx.test.runner.AndroidJUnitRunner"
TEST_CLASS="com.openengage.sdk.ProcessRestartInstrumentationTest"
SYSTEM_IMAGE="system-images;android-36.1;google_apis_playstore;arm64-v8a"
AVD_TOOLS="$ANDROID_HOME/cmdline-tools/latest/bin/avdmanager"
EMULATOR="$ANDROID_HOME/emulator/emulator"
ADB="$ANDROID_HOME/platform-tools/adb"
WORK_DIR="${OE_A05_WORK_DIR:-/tmp/oe-phase01.KIdPtd}"

export ANDROID_HOME JAVA_HOME
[ -x "$GRADLE_BIN" ] || { echo "Gradle 8.14 not found: $GRADLE_BIN" >&2; exit 1; }
[ -x "$AAPT2" ] || { echo "local aapt2 not found: $AAPT2" >&2; exit 1; }
[ -x "$AVD_TOOLS" ] || { echo "avdmanager not found: $AVD_TOOLS" >&2; exit 1; }
[ -x "$EMULATOR" ] || { echo "emulator not found: $EMULATOR" >&2; exit 1; }
[ -x "$ADB" ] || { echo "adb not found: $ADB" >&2; exit 1; }
[ -d "$ANDROID_HOME/system-images/android-36.1/google_apis_playstore/arm64-v8a" ] || { echo "system image not installed: $SYSTEM_IMAGE" >&2; exit 1; }

mkdir -p "$WORK_DIR"
AVD_HOME="$(mktemp -d "$WORK_DIR/a05-avd.XXXXXX")"
export ANDROID_AVD_HOME="$AVD_HOME"
AVD_NAME="oe_a05_$(date +%s)_$$"
PORT=""
EMU_PID=""
SERIAL=""

is_port_free() {
  ! lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1
}

cleanup() {
  set +e
  if [ -n "$EMU_PID" ] && kill -0 "$EMU_PID" 2>/dev/null; then
    if [ -n "$SERIAL" ]; then
      "$ADB" -s "$SERIAL" emu kill >/dev/null 2>&1
    fi
    for _ in $(seq 1 20); do
      kill -0 "$EMU_PID" 2>/dev/null || break
      sleep 0.5
    done
    if kill -0 "$EMU_PID" 2>/dev/null; then
      kill "$EMU_PID" 2>/dev/null
    fi
    wait "$EMU_PID" 2>/dev/null
  fi
  if [ -n "$AVD_HOME" ] && [ -d "$AVD_HOME" ]; then
    rm -rf "$AVD_HOME"
  fi
}
trap cleanup EXIT INT TERM

for candidate in $(seq 5600 2 5998); do
  if is_port_free "$candidate" && is_port_free "$((candidate + 1))"; then
    PORT="$candidate"
    break
  fi
done
[ -n "$PORT" ] || { echo "no free even emulator port in 5600..5998" >&2; exit 1; }
SERIAL="emulator-$PORT"

echo "== build debug androidTest APK (offline, Gradle 8.14, JDK21) =="
"$GRADLE_BIN" -p "$SDK_DIR" --offline -Pandroid.aapt2FromMavenOverride="$AAPT2" assembleDebugAndroidTest
[ -f "$TEST_APK" ] || { echo "missing test APK: $TEST_APK" >&2; exit 1; }

echo "== create disposable AVD $AVD_NAME in $AVD_HOME =="
echo "no" | "$AVD_TOOLS" create avd -n "$AVD_NAME" -k "$SYSTEM_IMAGE" --force >/dev/null

echo "== start headless fresh emulator on $SERIAL =="
EMU_LOG="$WORK_DIR/a05-emulator-$PORT.log"
"$EMULATOR" -avd "$AVD_NAME" -port "$PORT" \
  -no-snapshot -no-window -no-audio -no-boot-anim \
  -gpu swiftshader_indirect -no-metrics >"$EMU_LOG" 2>&1 &
EMU_PID=$!

confirm_avd() {
  local name
  name="$("$ADB" -s "$SERIAL" emu avd name 2>/dev/null | tr -d '\r' | head -1)"
  if [ "$name" != "$AVD_NAME" ]; then
    echo "AVD name mismatch on $SERIAL: expected $AVD_NAME, got '$name'" >&2
    exit 1
  fi
}

# Every operational adb command uses the explicit serial and re-confirms AVD name.
s_adb() {
  confirm_avd
  "$ADB" -s "$SERIAL" "$@"
}

"$ADB" -s "$SERIAL" wait-for-device
BOOTED=""
for _ in $(seq 1 240); do
  if ! kill -0 "$EMU_PID" 2>/dev/null; then
    echo "emulator exited before boot" >&2
    tail -50 "$EMU_LOG" >&2 || true
    exit 1
  fi
  BOOTED="$("$ADB" -s "$SERIAL" shell getprop sys.boot_completed 2>/dev/null | tr -d '\r' || true)"
  [ "$BOOTED" = "1" ] && break
  sleep 2
done
if [ "$BOOTED" != "1" ]; then
  echo "emulator did not finish booting" >&2
  tail -50 "$EMU_LOG" >&2 || true
  exit 1
fi
confirm_avd
echo "booted $AVD_NAME on $SERIAL ($(s_adb shell getprop ro.build.version.release | tr -d '\r') / API $(s_adb shell getprop ro.build.version.sdk | tr -d '\r'))"

INSTALL_OUT="$(s_adb install -r "$TEST_APK")"
echo "$INSTALL_OUT"
case "$INSTALL_OUT" in
  *Success*) ;;
  *) echo "test APK install failed" >&2; exit 1 ;;
esac

# Fresh disposable test-app data only.
s_adb shell pm clear "$TEST_PACKAGE" >/dev/null

run_phase() {
  local method="$1"
  local log="$WORK_DIR/a05-${method}.log"
  confirm_avd
  if ! "$ADB" -s "$SERIAL" shell am instrument -w -r \
      -e class "$TEST_CLASS#$method" \
      "$TEST_PACKAGE/$RUNNER" >"$log" 2>&1; then
    cat "$log"
    echo "instrumentation failed: $method" >&2
    exit 1
  fi
  cat "$log"
  if ! grep -q "OK (1 test)" "$log" || grep -q "FAILURES" "$log"; then
    echo "phase failed: $method" >&2
    exit 1
  fi
}

echo "== phase 1: offline enqueue + revocation =="
run_phase phase1EnqueueOfflineAndRevoke

echo "== force-stop disposable test app ($TEST_PACKAGE) =="
s_adb shell am force-stop "$TEST_PACKAGE"
sleep 4

echo "== phase 2: relaunch, flush same IDs once in order =="
run_phase phase2RelaunchFlushesSameIdsOnceInOrder

echo "== force-stop disposable test app ($TEST_PACKAGE) =="
s_adb shell am force-stop "$TEST_PACKAGE"
sleep 1

echo "== phase 3: relaunch, revocation stays blocked, no resend =="
run_phase phase3RelaunchKeepsRevocationBlockedAndSendsNothing

echo "== all A05 process-restart phases passed on $AVD_NAME ($SERIAL) =="
