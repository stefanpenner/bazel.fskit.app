#!/usr/bin/env bash
set -Eeuo pipefail
trap 'rc=$?; echo "ERROR: release.sh failed (rc=$rc) at line ${LINENO}: ${BASH_COMMAND}" >&2' ERR

# Build, Developer ID sign, notarize, Sparkle-sign, and publish bazel.fskit.app to GitHub Releases.
# Hosting:
#   - Archive: https://github.com/<REPO>/releases/download/v<VERSION>/bazel.fskit-<VERSION>-arm64.zip
#   - Appcast: https://github.com/<REPO>/releases/latest/download/appcast.xml
#
# Usage:
#   ./scripts/release.sh                    # Full signed + notarized release & GitHub publish
#   ./scripts/release.sh --dry-run          # Build, sign, package & generate appcast locally in dist/
#   ./scripts/release.sh --skip-notarize    # Skip Apple notarization (testing only)
#
# One-time setup:
#   1. Ensure a "Developer ID Application" cert is in your login Keychain.
#   2. Store Apple notarization credentials once:
#        xcrun notarytool store-credentials bazel-fskit-notary \
#          --apple-id <EMAIL> --team-id <TEAM_ID> --password <APP_SPECIFIC_PASSWORD>
#   3. Ensure Sparkle EdDSA key exists in Keychain (account: app.fskit.bazel):
#        fskit/build/DerivedData/SourcePackages/artifacts/sparkle/Sparkle/bin/generate_keys --account app.fskit.bazel

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO="${BAZELFS_GITHUB_REPO:-stefanpenner/bazel.fskit.app}"
SPARKLE_ACCOUNT="${SPARKLE_ACCOUNT:-app.fskit.bazel}"
NOTARY_PROFILE="${NOTARY_PROFILE:-bazel-fskit-notary}"
DRY_RUN=0
SKIP_NOTARIZE=0

for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=1 ;;
    --skip-notarize) SKIP_NOTARIZE=1 ;;
    -h|--help)
      sed -n '3,22p' "$0"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '$arg'" >&2
      exit 1
      ;;
  esac
done

if [[ -n "${DEVELOPMENT_TEAM:-}" ]]; then
  TEAM_ID="$DEVELOPMENT_TEAM"
else
  TEAM_ID="$(security find-identity -v -p codesigning 2>/dev/null \
    | grep 'Developer ID Application:' \
    | sed -n 's/.*(\([A-Z0-9]\{10\}\))".*/\1/p' \
    | head -n 1 || true)"
fi
if [[ -z "$TEAM_ID" ]]; then
  echo "ERROR: no 'Developer ID Application' signing identity found in Keychain (or set DEVELOPMENT_TEAM)." >&2
  exit 1
fi

LOCK_DIR="/tmp/bazelfs-deploy.lock"
acquire_lock() {
  if ! mkdir "$LOCK_DIR" 2>/dev/null; then
    local holder=""
    holder="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
    if [[ -n "$holder" ]] && kill -0 "$holder" 2>/dev/null; then
      echo "ERROR: another bazelfs deploy/release is already running (pid=$holder, lock=$LOCK_DIR)." >&2
      exit 1
    fi
    rm -rf "$LOCK_DIR"
    mkdir "$LOCK_DIR"
  fi
  echo "$$" > "$LOCK_DIR/pid"
}
acquire_lock
trap 'rm -rf "$LOCK_DIR" 2>/dev/null || true' EXIT

VERSION="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleShortVersionString' "$REPO_ROOT/fskit/HostInfo.plist")"
EXT_VERSION="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleShortVersionString' "$REPO_ROOT/fskit/Info.plist")"
BUILD_NUM="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleVersion' "$REPO_ROOT/fskit/HostInfo.plist")"
if [[ "$VERSION" != "$EXT_VERSION" ]]; then
  echo "ERROR: version mismatch between HostInfo.plist ($VERSION) and Info.plist ($EXT_VERSION)" >&2
  exit 1
fi
TAG="v${VERSION}"
DIST_DIR="$REPO_ROOT/dist"
ARCHIVE_PATH="$DIST_DIR/bazel.fskit.xcarchive"
EXPORT_DIR="$DIST_DIR/export"
UPDATES_DIR="$DIST_DIR/updates"
ZIP_NAME="bazel.fskit-${VERSION}-arm64.zip"
ZIP_PATH="$UPDATES_DIR/$ZIP_NAME"

echo "==> Releasing bazel.fskit.app ${VERSION} (build ${BUILD_NUM}, team=${TEAM_ID}, repo=${REPO})"

cd "$REPO_ROOT"

if [[ "${BAZELFS_SKIP_TESTS:-0}" != "1" ]]; then
  echo "==> Running Rust workspace & FFI release tests & clippy..."
  cargo test --workspace --release
  cargo test --release --manifest-path ffi/Cargo.toml
  "$REPO_ROOT/scripts/test_swift.sh"
  cargo clippy --workspace --release --all-targets -- -D warnings
fi

echo "==> Building libbazelfs_ffi.a (release)..."
cargo build --release -p bazelfs-ffi
TARGET_DIR="$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
LIB_A="$TARGET_DIR/release/libbazelfs_ffi.a"
if [[ ! -f "$LIB_A" ]]; then
  echo "ERROR: libbazelfs_ffi.a not found at $LIB_A" >&2
  exit 1
fi

rm -rf "$DIST_DIR"
mkdir -p "$EXPORT_DIR" "$UPDATES_DIR"

cleanup_staged_apps() {
  # Re-register /Applications/bazel.fskit.app FIRST so unregistering staged archive/export
  # copies never drops app.fskit.bazel.extension from LaunchServices/fskitd approval.
  local lsreg="/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister"
  if [[ -d "/Applications/bazel.fskit.app" ]]; then
    "$lsreg" -f -R -trusted "/Applications/bazel.fskit.app" 2>/dev/null || true
  fi
  local arch_app="$REPO_ROOT/fskit/build/DerivedData/Build/Intermediates.noindex/ArchiveIntermediates/bazel.fskit/InstallationBuildProductsLocation/Applications/bazel.fskit.app"
  for p in \
    "$EXPORT_DIR/bazel.fskit.app/Contents/Extensions/BazelFSExtension.appex" \
    "$EXPORT_DIR/bazel.fskit.app" \
    "$ARCHIVE_PATH/Products/Applications/bazel.fskit.app/Contents/Extensions/BazelFSExtension.appex" \
    "$ARCHIVE_PATH/Products/Applications/bazel.fskit.app" \
    "$arch_app/Contents/Extensions/BazelFSExtension.appex" \
    "$arch_app"; do
    "$lsreg" -u "$p" 2>/dev/null || true
  done
  rm -rf "$EXPORT_DIR" "$ARCHIVE_PATH" \
    "$REPO_ROOT/fskit/build/DerivedData/Build/Intermediates.noindex/ArchiveIntermediates" \
    2>/dev/null || true
  rm -rf "$LOCK_DIR" 2>/dev/null || true
}
trap cleanup_staged_apps EXIT

echo "==> Generating Xcode project & archiving bazel.fskit.app..."
cd "$REPO_ROOT/fskit"
xcodegen generate
xcodebuild -project BazelFSKit.xcodeproj -scheme bazel.fskit -configuration Release \
  -derivedDataPath build/DerivedData -allowProvisioningUpdates \
  -archivePath "$ARCHIVE_PATH" \
  DEVELOPMENT_TEAM="$TEAM_ID" \
  BAZELFS_FFI_LIB="$LIB_A" \
  BAZELFS_RELEASE_BUILD="1" \
  archive

TMP_EXPORT_PLIST="$DIST_DIR/ExportOptions.resolved.plist"
cp "$REPO_ROOT/fskit/ExportOptions.plist" "$TMP_EXPORT_PLIST"
/usr/libexec/PlistBuddy -c "Add :teamID string $TEAM_ID" "$TMP_EXPORT_PLIST"

echo "==> Exporting Developer ID signed app..."
xcodebuild -exportArchive \
  -archivePath "$ARCHIVE_PATH" \
  -exportPath "$EXPORT_DIR" \
  -exportOptionsPlist "$TMP_EXPORT_PLIST" \
  -allowProvisioningUpdates

APP_PATH="$EXPORT_DIR/bazel.fskit.app"
if [[ ! -d "$APP_PATH" ]]; then
  echo "ERROR: exported app missing at $APP_PATH" >&2
  exit 1
fi

echo "==> Verifying Developer ID codesign..."
codesign --verify --deep --strict --verbose=2 "$APP_PATH"
codesign -dvv "$APP_PATH" 2>&1 | grep -E 'Authority=|TeamIdentifier=|Timestamp=' || true

echo "==> Packaging $ZIP_NAME (ditto --keepParent)..."
ditto -c -k --sequesterRsrc --keepParent "$APP_PATH" "$ZIP_PATH"

if [[ "$SKIP_NOTARIZE" != "1" ]]; then
  echo "==> Submitting to Apple notarization service (profile=$NOTARY_PROFILE)..."
  xcrun notarytool submit "$ZIP_PATH" --keychain-profile "$NOTARY_PROFILE" --wait
  echo "==> Stapling notarization ticket & re-packing zip..."
  xcrun stapler staple "$APP_PATH"
  xcrun stapler validate "$APP_PATH"
  spctl --assess --type execute --verbose=2 "$APP_PATH"
  rm -f "$ZIP_PATH"
  ditto -c -k --sequesterRsrc --keepParent "$APP_PATH" "$ZIP_PATH"
else
  echo "WARNING: skipping Apple notarization (--skip-notarize). Do not ship un-notarized builds publicly." >&2
fi

SPARKLE_BIN="$REPO_ROOT/fskit/build/DerivedData/SourcePackages/artifacts/sparkle/Sparkle/bin"
if [[ ! -x "$SPARKLE_BIN/generate_appcast" ]]; then
  echo "ERROR: Sparkle generate_appcast not found at $SPARKLE_BIN/generate_appcast" >&2
  exit 1
fi

# Preserve previous appcast entries if a release already exists on GitHub.
curl -fsSL "https://github.com/${REPO}/releases/latest/download/appcast.xml" \
  -o "$UPDATES_DIR/appcast.xml" 2>/dev/null || true

echo "==> Generating Sparkle EdDSA-signed appcast.xml (account=$SPARKLE_ACCOUNT)..."
"$SPARKLE_BIN/generate_appcast" \
  --account "$SPARKLE_ACCOUNT" \
  --download-url-prefix "https://github.com/${REPO}/releases/download/${TAG}/" \
  --link "https://github.com/${REPO}" \
  "$UPDATES_DIR"

if ! grep -q 'sparkle:edSignature=' "$UPDATES_DIR/appcast.xml"; then
  echo "ERROR: generated appcast.xml missing sparkle:edSignature" >&2
  exit 1
fi

echo "==> Release artifacts ready:"
ls -lh "$ZIP_PATH" "$UPDATES_DIR/appcast.xml"

if [[ "$DRY_RUN" == "1" ]]; then
  echo "==> Dry run complete (--dry-run). Inspect $UPDATES_DIR/appcast.xml"
  exit 0
fi

echo "==> Publishing GitHub Release ${TAG} on ${REPO}..."
gh release create "$TAG" \
  "$ZIP_PATH" \
  "$UPDATES_DIR/appcast.xml" \
  --repo "$REPO" \
  --title "bazel.fskit.app ${TAG}" \
  --generate-notes

echo "==> Published! Sparkle feed live at:"
echo "    https://github.com/${REPO}/releases/latest/download/appcast.xml"
