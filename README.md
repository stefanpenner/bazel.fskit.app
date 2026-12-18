# bazel.fskit.app

A minimal-TCB, content-addressed **Apple FSKit V3** filesystem for macOS 27.0+ built specifically for **Bazel 9+** (`--experimental_remote_output_service`).

- **Zero kernel extensions (kexts)** and **zero loopback NFS** — native macOS 27.0+ **FSKit V3** (`FSVolume.Handler`, `ReadWriteHandler`, `DataCacheHandler`, `XattrHandler`).
- **Lazy `bazel-out/` materialization ("Build without the Bytes" with a real `bazel-bin/`)**: remote cache hits are staged in RAM via Bazel's `BazelOutputService` gRPC protocol with **0 bytes downloaded during the build** and hydrated on first `open()`/`read()` over TLS REv2 `ByteStream`.
- **Shared local CAS across git worktrees**: every worktree gets its own isolated `output_base_id` view backed by one verified local Content-Addressed Store — zero duplicate downloads or disk copies across parallel worktrees.
- **Native `devfs.sha256` xattrs**: serves verified 32-byte SHA-256 digests directly to Bazel's `--unix_digest_hash_attribute_name=devfs.sha256` with **zero AppleDouble `._*` sidecars**.
- **Tiny, auditable TCB**: the entire Trusted Computing Base lives in two `#![forbid(unsafe_code)]` Rust files (`src/tcb/cas.rs` + `src/tcb/core.rs`) with a single TCB dependency (`sha2`), hardened through an adversarial break pass and verified by a 1,500-step randomized POSIX oracle model checker.

---

## Architecture

```text
Bazel 9.3+ (--experimental_remote_output_service)
        │  gRPC (StartBuild / StageArtifacts / BatchStat / FinalizeBuild / Clean)
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│  bazel.fskit.app / DevFSExtension.appex  (macOS 27.0+ FSKit V3)      │
│                                                                      │
│  Swift FSKit V3 Adapter (fskit/)                                     │
│   ├─ FSVolume.Handler & ReadWriteHandler  ──► C-FFI (ffi/)           │
│   ├─ FSVolume.DataCacheHandler            ──► .readCache/.writeBack  │
│   └─ FSVolume.XattrHandler                ──► devfs.sha256 (0 reads) │
│                                                                      │
│  Rust Core TCB (src/tcb/, #![forbid(unsafe_code)], std + sha2 only)  │
│   ├─ core.rs : Immutable(BlobId) | Dirty(Mem <=256 KiB | APFS spill) │
│   │            View = Active | Frozen | Retired                      │
│   └─ cas.rs  : Verified SHA-256 + size immutable CAS on APFS         │
│                                                                      │
│  Out-of-TCB ROS & Fetcher (src/ros/)                                 │
│   ├─ BazelOutputService gRPC server (File + TreeArtifactLocator)     │
│   └─ TLS REv2 ByteStream.Read client (untrusted; gated by cas.rs)    │
└──────────────────────────────────────────────────────────────────────┘
```

See [SPEC.md](SPEC.md) for the locked specification and [REVIEW_PACK.md](REVIEW_PACK.md) for the 10-minute TCB review guide.

---

## Requirements

- **macOS 27.0+** (Apple Silicon, FSKit V3 SDK / Xcode 27+)
- **Rust** (`cargo` / `rustc`)
- **Bazel 9+** with an REv2 remote cache (e.g. BuildBuddy, NativeLink, EngFlow, Buildbarn)

## Build & Verify

```bash
# 1. Run Rust TCB verifiers (14 tests incl. 1,500-step model checker) + Bazel ROS gRPC/ByteStream E2E
cargo test --release

# 2. Build & verify FSKit V3 Swift adapter + bazel.fskit.app bundle
./fskit/build_and_verify.sh
```

## Live FSKit Activation (macOS 27.0+)

Apple requires a provisioning profile with the `com.apple.developer.fskit.fsmodule` entitlement to load third-party FSKit extensions:

```bash
DEVFS_SIGN_ID="Apple Development: Your Name (TEAMID)" \
DEVFS_PROVISION_PROFILE=/path/to/bazel_fskit.provisionprofile \
  ./fskit/build_and_verify.sh

cp -R fskit/build/bazel.fskit.app /Applications/
# Enable once in:
# System Settings -> General -> Login Items & Extensions -> File System Extensions
```

Create a `devfs.json` inside your CAS directory (e.g., `~/devfs/cas/devfs.json`):

```json
{
  "mount_root": "/Users/you/devfs/mnt",
  "ros_port": 8980,
  "remote_cache": "grpcs://remote.buildbuddy.io",
  "header_key": "x-buildbuddy-api-key",
  "header_val": "<your-api-key>",
  "tls_ca": "/etc/ssl/cert.pem"
}
```

Then mount and point Bazel at the in-process Remote Output Service:

```bash
mount -F -t devfs ~/devfs/cas ~/devfs/mnt

bazel build \
  --experimental_remote_output_service=grpc://127.0.0.1:8980 \
  --experimental_remote_output_service_output_path_prefix="$HOME/devfs/mnt" \
  //...
```

## License

MIT
