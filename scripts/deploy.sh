#!/usr/bin/env bash
set -euo pipefail

# Single sanctioned build, sign, and in-place install script for bazel.fskit.app.
# Preserves macOS fskitd extension approval by NEVER running `rm -rf /Applications/bazel.fskit.app`.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP_DST="/Applications/bazel.fskit.app"
LOCK_DIR="/tmp/devfs-deploy.lock"
if [[ -n "${DEVELOPMENT_TEAM:-}" ]]; then
  TEAM_ID="$DEVELOPMENT_TEAM"
else
  TEAM_ID="$(security find-identity -v -p codesigning 2>/dev/null | sed -n 's/.*(\([A-Z0-9]\{10\}\))".*/\1/p' | head -n 1 || true)"
fi
if [[ -z "$TEAM_ID" ]]; then
  echo "ERROR: set DEVELOPMENT_TEAM=<YOUR_10_CHAR_APPLE_TEAM_ID> (no signing identity found in keychain)." >&2
  exit 1
fi
EXPECTED_BUNDLE_ID="app.fskit.bazel"
EXPECTED_EXT_ID="app.fskit.bazel.extension"

acquire_lock() {
  if ! mkdir "$LOCK_DIR" 2>/dev/null; then
    local holder=""
    holder="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
    if [[ -n "$holder" ]] && kill -0 "$holder" 2>/dev/null; then
      echo "ERROR: another devfs deploy is already running (pid=$holder, lock=$LOCK_DIR)." >&2
      exit 1
    fi
    rm -rf "$LOCK_DIR"
    mkdir "$LOCK_DIR"
  fi
  echo "$$" > "$LOCK_DIR/pid"
}

cleanup() {
  rm -rf "$LOCK_DIR" 2>/dev/null || true
}

acquire_lock
trap cleanup EXIT

cd "$REPO_ROOT"

if [[ "${DEVFS_SKIP_TESTS:-0}" != "1" ]]; then
  echo "==> Running Rust workspace release tests & clippy..."
  cargo test --workspace --release
  cargo clippy --workspace --release --all-targets -- -D warnings
fi

echo "==> Building libdevfs_ffi.a (release)..."
cargo build --release -p devfs-ffi
TARGET_DIR="$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
LIB_A="$TARGET_DIR/release/libdevfs_ffi.a"
if [[ -z "$LIB_A" || ! -f "$LIB_A" ]]; then
  echo "ERROR: libdevfs_ffi.a not found at $LIB_A after release build" >&2
  exit 1
fi

echo "==> Generating Xcode project & building signed bazel.fskit.app..."
cd "$REPO_ROOT/fskit"
xcodegen generate
xcodebuild -project BazelFSKit.xcodeproj -scheme bazel.fskit -configuration Release \
  -derivedDataPath build/DerivedData -allowProvisioningUpdates \
  DEVELOPMENT_TEAM="$TEAM_ID" \
  DEVFS_FFI_LIB="$LIB_A" build

STAGE_APP="$REPO_ROOT/fskit/build/DerivedData/Build/Products/Release/bazel.fskit.app"
if [[ ! -d "$STAGE_APP" ]]; then
  xcodebuild -project BazelFSKit.xcodeproj -scheme bazel.fskit -configuration Release \
    -derivedDataPath build/DerivedData -allowProvisioningUpdates \
    DEVELOPMENT_TEAM="$TEAM_ID" \
    DEVFS_FFI_LIB="$LIB_A" clean build
fi
if [[ ! -d "$STAGE_APP" ]]; then
  echo "ERROR: staged app missing at $STAGE_APP" >&2
  exit 1
fi

echo "==> Verifying codesign & bundle/team identifiers BEFORE touching $APP_DST..."
codesign --verify --deep --strict "$STAGE_APP"
STAGE_TEAM="$(codesign -dvv "$STAGE_APP" 2>&1 | awk -F= '/^TeamIdentifier=/{print $2}')"
STAGE_AUTH="$(codesign -dvv "$STAGE_APP" 2>&1 | awk -F= '/^Authority=/{print $2; exit}')"
STAGE_BID="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleIdentifier' "$STAGE_APP/Contents/Info.plist")"
STAGE_EXT_BID="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleIdentifier' "$STAGE_APP/Contents/Extensions/BazelFSExtension.appex/Contents/Info.plist")"

if [[ "$STAGE_TEAM" != "$TEAM_ID" ]]; then
  echo "ERROR: TeamIdentifier mismatch: got '$STAGE_TEAM', expected '$TEAM_ID'" >&2
  exit 1
fi
if [[ "$STAGE_BID" != "$EXPECTED_BUNDLE_ID" || "$STAGE_EXT_BID" != "$EXPECTED_EXT_ID" ]]; then
  echo "ERROR: Bundle ID mismatch: app='$STAGE_BID' ext='$STAGE_EXT_BID'" >&2
  exit 1
fi
if [[ -d "$APP_DST" ]]; then
  PREV_AUTH="$(codesign -dvv "$APP_DST" 2>&1 | awk -F= '/^Authority=/{print $2; exit}' || true)"
  if [[ -n "$PREV_AUTH" && "$PREV_AUTH" != "$STAGE_AUTH" && "${DEVFS_ALLOW_CERT_SWITCH:-0}" != "1" ]]; then
    echo "ERROR: Signing Authority changed ('$PREV_AUTH' -> '$STAGE_AUTH')." >&2
    echo "       Switching certs invalidates macOS FSKit approval. Set DEVFS_ALLOW_CERT_SWITCH=1 to override." >&2
    exit 1
  fi
fi

LSREGISTER="/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister"
# Unregister xcodebuild's DerivedData staging copy BEFORE rsync/rm so LaunchServices & fskit_agent
# never see a dangling bookmark ("could not resolve URL while initializing a bundle record!").
"$LSREGISTER" -u "$STAGE_APP/Contents/Extensions/BazelFSExtension.appex" 2>/dev/null || true
"$LSREGISTER" -u "$STAGE_APP" 2>/dev/null || true

DEPLOY_START_EPOCH="$(date +%s)"
echo "==> Updating $APP_DST in place (preserving bundle identity & fskitd approval)..."
mkdir -p "$APP_DST"
rsync -a --delete "$STAGE_APP/" "$APP_DST/"
codesign --verify --deep --strict "$APP_DST"

# Remove staged duplicate so LaunchServices/fskitd only sees /Applications/bazel.fskit.app
rm -rf "$STAGE_APP"
"$LSREGISTER" -f "$APP_DST" 2>/dev/null || true

echo "==> Restarting LaunchAgent gui/$(id -u)/app.fskit.bazel..."
launchctl kickstart -k "gui/$(id -u)/app.fskit.bazel" || open "$APP_DST"

# When BazelFSExtension.appex is replaced in place while mounted, fskitd briefly recycles
# the old extension (returning Resource busy for ~1s). Retry kickstart once if needed.
for attempt in 1 2; do
  sleep 2
  if mount | grep -q "bazelfs" && curl -fsS http://127.0.0.1:9108/healthz >/dev/null 2>&1; then
    echo "OK: bazelfs mounted and healthy."
    mount | grep "bazelfs"
    EXT_PID="$(pgrep -f '/Applications/bazel\.fskit\.app/Contents/Extensions/BazelFSExtension\.appex/Contents/MacOS/BazelFSExtension' | head -n 1 || true)"
    if [[ -n "$EXT_PID" ]]; then
      EXT_START_EPOCH="$(ps -o lstart= -p "$EXT_PID" | xargs -I{} date -j -f '%a %b %d %T %Y' '{}' +%s 2>/dev/null || echo 0)"
      if [[ "$EXT_START_EPOCH" -gt 0 && "$EXT_START_EPOCH" -lt "$DEPLOY_START_EPOCH" ]]; then
        echo "NOTE: live mount kept zero-downtime on prior BazelFSExtension (pid=$EXT_PID); remount when idle to activate the new extension binary."
      fi
    fi
    exit 0
  fi
  if [[ "$attempt" == "1" ]]; then
    launchctl kickstart -k "gui/$(id -u)/app.fskit.bazel" 2>/dev/null || true
  fi
done

echo "WARNING: bazelfs is not mounted yet. Check $HOME/.bazel/logs/host.stderr.log" >&2
echo "If macOS disabled the extension, re-enable in: System Settings -> General -> Login Items & Extensions -> By Category -> File System Extensions -> (i)" >&2
exit 2
