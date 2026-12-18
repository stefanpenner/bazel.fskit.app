# bazel.fskit.app

An Apple **FSKit V3** (macOS 27.0+) filesystem for Bazel 9+'s `--experimental_remote_output_service`.

It mounts a single content-addressed virtual filesystem at `~/devfs/mnt` and backs every worktree's `bazel-out/` with one shared, SHA-256-verified local blob store (`~/devfs/cas/blobs`).

No kexts. No macFUSE. No loopback NFS.

---

## Why

If you run Bazel on macOS with a remote cache or RBE—especially with multiple git worktrees—APFS `bazel-out/` trees hurt in three ways:

1. **Disk blowup across worktrees.** Every git worktree gets its own Bazel output base and its own full copy of `bazel-out/`. In a 30-crate Rust workspace (`sc-rs`) with ~17 worktrees, APFS `bazel-out/` directories hit **57 GB** of mostly identical `.rlib`s, `.rmeta`s, and binaries.
2. **You pay to download and write bytes you never read.** `--remote_download_minimal` keeps files off disk, but then `bazel-bin/` is empty for local tools, debuggers, IDEs, and scripts. `--remote_download_toplevel` makes `bazel-bin/` work, but forces Bazel to eagerly download and write every toplevel binary/library in every worktree.
3. **Repeated hashing and cache-miss churn.** Bazel has to read and SHA-256 local files to verify outputs and compute action inputs.

`bazel.fskit.app` implements Bazel's `BazelOutputService` gRPC protocol directly on top of a native macOS FSKit V3 mount:
- Remote cache hits are staged as metadata pointers in RAM (`StageArtifacts`)—**0 bytes downloaded** during the build.
- Every file is immediately visible in `bazel-bin/` with its real size, permissions, and `devfs.sha256` extended attribute.
- Bytes are fetched over TLS REv2 `ByteStream/Read` only when a process actually `read()`s the file, verified by SHA-256, and persisted once in `~/devfs/cas/blobs/`.

---

## Impact (measured on `sc-rs`, Apple M4 Pro, macOS 27.0, Bazel 9.3.3)

| Metric | Plain APFS (`bazel-out/`) | `bazel.fskit.app` |
|---|---:|---:|
| Multi-worktree `bazel-out/` disk (~17 worktrees) | **57 GB** | **65–87 MB** shared CAS (~650× less) |
| Multi-crate build (`starlift-cli` + `analysis` + `facts`, 1,980 files / 924 MiB logical) | **142 MB** written per worktree | **15 MB** fetched (65 MB after running the 50 MB CLI binary); **0 B** on other worktrees |
| Network bytes fetched for untouched outputs | All toplevel outputs downloaded per worktree | **0 B** |
| Incremental edit → rebuild → test | ~1.6 s | **1.59 s** |
| Clean 1,264-action remote-cache build (`--disk_cache=`) | **10.1 s** | **15.9 s** |
| AppleDouble `._*` sidecar files | 0 | **0** |

### Honest trade-offs

- **Cold clean builds are currently ~5.8s slower than APFS on 1,264 actions** (`15.9s` vs `10.1s`). FSKit V3 does not yet expose a kernel directory-entry invalidation call for out-of-band gRPC mutations, so the host proxy invalidates XNU's negative namecache with `open(O_CREAT|O_EXCL)` on paths Bazel previously probed as `ENOENT`.
- **Requires a remote cache or RBE endpoint.** Bazel rejects `--experimental_remote_output_service` if both `--remote_cache` and `--remote_executor` are empty (e.g., `--config=offline` must clear the flag).
- **No hardlinks (`ENOTSUP`)** and **ephemeral mount views**: unmounting/rebooting drops in-memory view trees cleanly (`ESTALE`), while `~/devfs/cas/blobs/` persists on disk.

---

## Worktree & Workflow Advantages

### With RBE (`--config=remote-exec` / `--config=cross-rbe`)
- Remote actions build on Linux/remote workers and stage pointers into `~/devfs/mnt/<worktree_view>/` without transferring outputs to your laptop.
- Opening a binary in `lldb`, running `./bazel-bin/...`, or executing a local macOS test hydrates only the exact files read—once—for all worktrees.
- Running merge queues, agent worktrees (`wt-slot-1..12`), and interactive dev side-by-side no longer multiplies network egress or SSD wear by the number of worktrees.

### Without RBE (local builds + remote cache)
- Even when compiling locally with `darwin-sandbox`, remote cache hits from CI or another worktree stage instantaneously without downloading untouched `.rlib`s/artifacts.
- Once one worktree fetches a shared toolchain/dependency blob from the remote cache, every other worktree reads it straight from `~/devfs/cas/blobs/` at local NVMe + kernel UBC page-cache speed (0 network traffic).
- Small newly written files (`<= 256 KiB`) stay in RAM without touching APFS until they spill >256 KiB or get hashed.

### Other advantages
- **Zero-read SHA-256 digests (`devfs.sha256` xattr)**: with `startup --unix_digest_hash_attribute_name=devfs.sha256`, Bazel reads the 32-byte digest directly from FSKit in ~10 µs without reading or hashing the file.
- **Seamless migration**: existing worktrees with APFS `bazel-out/` directories switch over automatically on the next `bazel build`—no `bazel clean` required.
- **Single-flag opt-out**: pass `--config=apfs` for any build where you want plain APFS `bazel-out/`.

---

## How to Use

### Requirements
- macOS 27.0+ (Apple Silicon) and Xcode 27+ (FSKit V3 SDK)
- Rust toolchain (`cargo`), `xcodegen`
- Bazel 9.3+ with an REv2 remote cache (BuildBuddy, NativeLink, Buildbarn, EngFlow, etc.)

### 1. Build, sign, and install

```bash
# Run TCB + Bazel ROS test suite (15 tests incl. 1,500-step POSIX model checker)
cargo test --release

# Build C-FFI static library
cargo build --release --manifest-path ffi/Cargo.toml
LIB_A=$(find . "${CARGO_TARGET_DIR:-target}" -name libdevfs_ffi.a -path '*/release/*' 2>/dev/null | head -n 1)

# Generate Xcode project and build signed bazel.fskit.app (automatic FSKit provisioning)
cd fskit
xcodegen generate
xcodebuild -project BazelFSKit.xcodeproj -scheme bazel.fskit -configuration Release \
  -derivedDataPath build/DerivedData -allowProvisioningUpdates \
  DEVELOPMENT_TEAM=<YOUR_TEAM_ID> \
  DEVFS_FFI_LIB="$LIB_A" build

# Install into /Applications and remove the build copy so LaunchServices only sees one appex
rm -rf /Applications/bazel.fskit.app
cp -R build/DerivedData/Build/Products/Release/bazel.fskit.app /Applications/
rm -rf build/DerivedData/Build/Products/Release/bazel.fskit.app
open /Applications/bazel.fskit.app
```

### 2. Enable the FSKit extension (once)

Open **System Settings → General → Login Items & Extensions → By Category → File System Extensions → `(i)`** and toggle **`bazel.fskit.app`** ON.

*(Use **By Category**, not **By App**—macOS's By App sheet currently fails to enable third-party FSKit modules with `EPERM`.)*

### 3. Configure CAS & remote cache

Create `~/devfs/cas/devfs.json` (mode `0600`):

```json
{
  "mount_root": "/Users/<you>/devfs/mnt",
  "ros_port": 8981,
  "remote_cache": "grpcs://remote.buildbuddy.io",
  "header_key": "x-buildbuddy-api-key",
  "header_val": "<your-api-key>",
  "tls_ca": "/etc/ssl/cert.pem"
}
```

### 4. Start the host service (or install as a LaunchAgent)

```bash
# Foreground: mounts ~/devfs/mnt, runs ROS proxy on :8980 -> :8981, metrics on :9108
/Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --serve
```

To keep it running across logins, put `/Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --serve` in `~/Library/LaunchAgents/app.fskit.bazel.plist` (`RunAtLoad` + `KeepAlive`) and load it with `launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/app.fskit.bazel.plist`.

### 5. Point Bazel at it (`~/.bazelrc`)

```bazelrc
startup --unix_digest_hash_attribute_name=devfs.sha256
build --experimental_remote_output_service=grpc://127.0.0.1:8980
build --experimental_remote_output_service_output_path_prefix=/Users/<you>/devfs/mnt

# Opt-outs
build:offline --experimental_remote_output_service=
build:apfs --experimental_remote_output_service=
```

Verify it is active on any build:
```bash
readlink -f bazel-out
# -> /Users/<you>/devfs/mnt/<output_base_id>_<epoch>_1
```

---

## Observability (SRE Golden 4 Signals)

Built-in lock-free telemetry (`src/metrics.rs`) covering **Latency**, **Traffic**, **Errors**, and **Saturation** across VFS ops, Bazel ROS RPCs, remote CAS ByteStream fetches, and XNU negative-dentry invalidations:

- **Terminal dashboard**:
  ```bash
  /Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --status
  ```
- **Prometheus scrape endpoint** (`0.0.4` histograms, counters, gauges):
  ```bash
  curl http://127.0.0.1:9108/metrics
  # or: /Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --metrics
  ```
- **Health check** (`200 ok` when host proxy + FSKit extension are both reachable, `503` otherwise):
  ```bash
  curl http://127.0.0.1:9108/healthz
  ```

---

## Architecture & TCB

```text
Bazel 9.3+ (--experimental_remote_output_service=grpc://127.0.0.1:8980)
        │
        ▼
bazel.fskit.app --serve (unsandboxed host: :8980 ROS proxy, :9108 Prometheus)
        │  gRPC (:8981) + exact O_CREAT|O_EXCL negative-dentry invalidation
        ▼
DevFSExtension.appex (sandboxed FSKit V3 module mounted at ~/devfs/mnt)
  ├─ Swift FSKit V3 adapter (fskit/DevFSVolume.swift)
  │    Handler + ReadWriteHandler + DataCacheHandler (.readCache/.writeBack)
  │    XattrHandler (devfs.sha256, zero AppleDouble) + concurrent remoteReadQueue
  ├─ Rust TCB (src/tcb/, #![forbid(unsafe_code)], std + sha2 only)
  │    ├─ core.rs : Immutable(BlobId) | Dirty(Mem <=256 KiB | APFS spill)
  │    └─ cas.rs  : SHA-256 + size verified immutable store (~/devfs/cas/blobs)
  └─ Out-of-TCB ROS + Fetcher (src/ros/)
       ├─ BazelOutputService (FileArtifactLocator + TreeArtifactLocator)
       └─ TLS REv2 ByteStream.Read client (untrusted; every blob verified by cas.rs)
```

See [SPEC.md](SPEC.md) for the locked specification and [REVIEW_PACK.md](REVIEW_PACK.md) for the ~10-minute TCB code review guide.

## License

MIT
