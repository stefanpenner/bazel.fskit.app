#!/usr/bin/env bash
# Safe in-place deploy for bazel.fskit.app.
# Never deletes /Applications/bazel.fskit.app before a verified signed build exists,
# and syncs in-place via rsync so macOS fskitd preserves the System Settings approval toggle.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TEAM_ID="${DEVELOPMENT_TEAM:-T93925EZUT}"
APP_DEST="/Applications/bazel.fskit.app"
DERIVED="$ROOT/fskit/build/DerivedData"
APP_SRC="$DERIVED/Build/Products/Release/bazel.fskit.app"
MNT="${BAZELFS_MNT:-$HOME/devfs/mnt}"
UID_NUM="$(id -u)"

echo "==> 1/5 Running Rust + C-FFI tests..."
RUSTC_WRAPPER="" cargo test --release --manifest-path "$ROOT/Cargo.toml"
RUSTC_WRAPPER="" cargo test --release --manifest-path "$ROOT/ffi/Cargo.toml"

echo "==> 2/5 Building libdevfs_ffi.a..."
RUSTC_WRAPPER="" cargo build --release --manifest-path "$ROOT/ffi/Cargo.toml"
LIB_A="$(find "$ROOT" "${CARGO_TARGET_DIR:-$HOME/.cache/cargo-target}" -name libdevfs_ffi.a -path '*/release/*' 2>/dev/null | head -n 1)"
test -f "$LIB_A"

echo "==> 3/5 Building signed bazel.fskit.app (verify BEFORE touching /Applications)..."
cd "$ROOT/fskit"
xcodebuild -project BazelFSKit.xcodeproj -scheme bazel.fskit -configuration Release \
  -derivedDataPath "$DERIVED" -allowProvisioningUpdates \
  DEVELOPMENT_TEAM="$TEAM_ID" \
  DEVFS_FFI_LIB="$LIB_A" build | tail -n 10
if [ ! -d "$APP_SRC/Contents/Extensions/DevFSExtension.appex" ]; then
  xcodebuild -project BazelFSKit.xcodeproj -scheme bazel.fskit -configuration Release \
    -derivedDataPath "$DERIVED" -allowProvisioningUpdates \
    DEVELOPMENT_TEAM="$TEAM_ID" \
    DEVFS_FFI_LIB="$LIB_A" clean build | tail -n 10
fi

# Hard gate: built app must exist and be validly signed BEFORE we touch /Applications!
test -d "$APP_SRC/Contents/Extensions/DevFSExtension.appex"
codesign --verify --deep --strict "$APP_SRC"

echo "==> 4/5 Updating $APP_DEST in-place (preserves fskitd approval)..."
launchctl bootout "gui/${UID_NUM}/app.fskit.bazel" 2>/dev/null || true
sleep 0.5
diskutil unmount force "$MNT" 2>/dev/null || umount -f "$MNT" 2>/dev/null || true
sleep 0.5

mkdir -p "$APP_DEST"
rsync -a --delete "$APP_SRC/" "$APP_DEST/"
rm -rf "$APP_SRC"
/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister -f -R -trusted "$APP_DEST"
open "$APP_DEST"
sleep 1

echo "==> 5/5 Restarting LaunchAgent and verifying health..."
launchctl bootstrap "gui/${UID_NUM}" "$HOME/Library/LaunchAgents/app.fskit.bazel.plist"
sleep 2
mount | grep bazelfs
curl -fsS http://127.0.0.1:9108/healthz && echo ""
"$APP_DEST/Contents/MacOS/bazel.fskit" --status
