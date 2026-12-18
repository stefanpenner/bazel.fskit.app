# devfs — Review Pack (v0.3 — FSKit V3+ Only)

Loopback NFSv3 has been completely removed. `devfs` targets **Apple FSKit V3 (macOS 27.0+) + Bazel 9.3.3 Remote Output Service** exclusively.

## 1. 10-Minute TCB Reading Order (`#![forbid(unsafe_code)]`, 1 TCB crate: `sha2`)
The entire Trusted Computing Base is **2 files** in `src/tcb/`:
1. [`src/tcb/cas.rs`](src/tcb/cas.rs) — Verified immutable CAS (`BlobId { sha256, size }`, `O_CREAT|O_EXCL`, zero writable aliases, bounded 16-FD read cache, verify-on-first-touch recovery).
2. [`src/tcb/core.rs`](src/tcb/core.rs) — Deterministic namespace & view state machine (`File = Immutable(BlobId) | Dirty(Arc<Backing>)`, `View = Active | Frozen | Retired`, in-memory ≤256 KiB dirty store spilling to APFS, per-inode `write_lock` outside `StateLock`, `MutationGuard` freeze drain, stable cookies, `stage_*`/`stat_path`/`immutable_blob_id`, `check_invariants()`).

## 2. Out-of-TCB Adapters
- **Bazel 9.3.3 Remote Output Service + TLS REv2 Fetcher**: [`src/ros/mod.rs`](src/ros/mod.rs), [`src/ros/bytestream_fetcher.rs`](src/ros/bytestream_fetcher.rs), [`src/ros/reapi_cache.rs`](src/ros/reapi_cache.rs)
- **C-FFI Bridge (quarantined `unsafe`)**: [`ffi/src/lib.rs`](ffi/src/lib.rs), [`ffi/include/devfs_ffi.h`](ffi/include/devfs_ffi.h)
- **macOS 27.0+ FSKit V3 Extension**: [`fskit/DevFSVolume.swift`](fskit/DevFSVolume.swift), [`fskit/DevFSExtension.swift`](fskit/DevFSExtension.swift), [`fskit/build_and_verify.sh`](fskit/build_and_verify.sh)

## 3. Running Verification
```bash
# Rust TCB (14 tests incl. 1,500-step model checker) + Bazel ROS gRPC + ByteStream E2E
RUSTC_WRAPPER="" cargo test --release

# FSKit V3 Swift Mechanical Verifier + signed DevFSApp.app / DevFSExtension.appex
./fskit/build_and_verify.sh
```

## 4. Activating Live FSKit Mount on macOS 27.0+
```bash
DEVFS_PROVISION_PROFILE=/path/to/devfs_fskit.provisionprofile ./fskit/build_and_verify.sh
cp -R fskit/build/DevFSApp.app /Applications/
# Enable once in: System Settings -> General -> Login Items & Extensions -> File System Extensions
mount -F -t devfs /path/to/devfs-cas /path/to/devfs-mnt
```
Place an optional `devfs.json` in `/path/to/devfs-cas/` (`ros_port`, `mount_root`, `remote_cache`, `header_key`, `header_val`, `tls_ca`) to start the in-process Bazel ROS gRPC server automatically on mount.
