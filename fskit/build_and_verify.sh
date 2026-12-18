#!/bin/zsh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$ROOT/fskit/build"
APP_DIR="$BUILD_DIR/bazel.fskit.app"
APPEX_DIR="$APP_DIR/Contents/Extensions/DevFSExtension.appex"
SDK="$(xcrun --show-sdk-path)"

echo "[1/4] Building Rust C-FFI static library (devfs-ffi with TCB + Bazel ROS + TLS ByteStream)..."
RUSTC_WRAPPER="" cargo build --release --manifest-path "$ROOT/ffi/Cargo.toml"

TARGET_DIR="$(cargo metadata --manifest-path "$ROOT/ffi/Cargo.toml" --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
LIB_A="$TARGET_DIR/release/libdevfs_ffi.a"

rm -rf "$BUILD_DIR"
mkdir -p "$APP_DIR/Contents/MacOS" "$APPEX_DIR/Contents/MacOS"

echo "[2/4] Compiling & running FSKit V3 Swift Mechanical Verifier..."
swiftc -O \
    -sdk "$SDK" \
    -target arm64-apple-macos27.0 \
    -import-objc-header "$ROOT/ffi/include/devfs_ffi.h" \
    -framework FSKit -framework Foundation -framework Security -framework CoreFoundation \
    "$ROOT/fskit/DevFSVolume.swift" \
    "$ROOT/fskit/DevFSVolumeVerifier.swift" \
    "$LIB_A" \
    -o "$BUILD_DIR/DevFSVolumeVerifier"

"$BUILD_DIR/DevFSVolumeVerifier"

echo "[3/4] Building macOS 27.0+ FSKit V3 App + Extension bundle (bazel.fskit.app)..."
swiftc -O \
    -sdk "$SDK" \
    -target arm64-apple-macos27.0 \
    -parse-as-library \
    -import-objc-header "$ROOT/ffi/include/devfs_ffi.h" \
    -framework FSKit -framework Foundation -framework ExtensionFoundation -framework Security -framework CoreFoundation \
    "$ROOT/fskit/DevFSVolume.swift" \
    "$ROOT/fskit/DevFSExtension.swift" \
    "$LIB_A" \
    -o "$APPEX_DIR/Contents/MacOS/DevFSExtension"

swiftc -O \
    -sdk "$SDK" \
    -target arm64-apple-macos27.0 \
    -parse-as-library \
    -framework Foundation \
    "$ROOT/fskit/HostAppMain.swift" \
    -o "$APP_DIR/Contents/MacOS/bazel.fskit"

cp "$ROOT/fskit/Info.plist" "$APPEX_DIR/Contents/Info.plist"
cp "$ROOT/fskit/HostInfo.plist" "$APP_DIR/Contents/Info.plist"

if [[ -n "${DEVFS_PROVISION_PROFILE:-}" ]]; then
    echo "Embedding FSKit provisioning profile: $DEVFS_PROVISION_PROFILE"
    cp "$DEVFS_PROVISION_PROFILE" "$APPEX_DIR/Contents/embedded.provisionprofile"
fi

echo "[4/4] Signing FSKit V3 bundle..."
SIGN_ID="${DEVFS_SIGN_ID:--}"
codesign --force --sign "$SIGN_ID" --entitlements "$ROOT/fskit/DevFSExtension.entitlements" "$APPEX_DIR"
codesign --force --sign "$SIGN_ID" "$APP_DIR"
codesign --verify --deep --strict "$APP_DIR"
echo "Signed & verified (FSKit V3 macOS 27.0+): $APP_DIR"
