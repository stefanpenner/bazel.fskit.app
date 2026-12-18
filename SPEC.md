# `bazel.fskit.app` — 1-Page Locked Specification (Compress → Break → Lock)

## 1. Physics Floor (What Hardware, macOS 27.0, and Bazel 9.3+ Already Guarantee)
- **Apple Silicon NVMe + APFS + XNU UBC**: atomic POSIX `rename()`, kernel unified buffer cache (`FSVolume.DataCacheHandler`), zero-copy local reads once hydrated.
- **macOS 27.0 FSKit V3 (`lifs`)**: user-space filesystem extension (`DevFSExtension.appex`) with `Handler`, `ReadWriteHandler`, `DataCacheHandler`, and `XattrHandler` (`devfs.sha256` + `com.apple.*` no-op = zero `._*` AppleDouble).
  - *Hard OS floor*: FSKit V3 has **no directory negative-cache invalidation API** (`setCacheState` rejects directories with `kIOReturnBadArgument`), and App Sandbox (`com.apple.security.app-sandbox`) blocks `DevFSExtension` from opening paths inside its own mount.
- **Bazel 9.3+ `BazelOutputService` + REv2 `ByteStream/Read`**: Bazel declares every remote cache artifact by `(sha256, size)` via `StageArtifacts`, reads digests via `--unix_digest_hash_attribute_name=devfs.sha256`, and tears down views cleanly via `Clean`.
- **Disposable-session scope**: views are ephemeral build outputs (`~/devfs/mnt`); unmounting/rebooting starts a new `mount_epoch` (`ESTALE`). Only verified CAS blobs (`~/devfs/cas/blobs`) persist across restarts.

## 2. Minimal Trusted Computing Base (`src/tcb/`, `#![forbid(unsafe_code)]`, `std` + `sha2` only)
Total TCB: **~1,373 LOC** across two files:
1. **`src/tcb/cas.rs` (332 LOC)** — SHA-256 + size verified immutable blob store (`~/devfs/cas/blobs`), atomic write-temp-rename publish, bounded 16-entry read-only FD cache, and startup sweep of orphaned `dirty/`/`tmp/` files from dead PIDs. Never trusts untrusted remote fetchers or pre-existing disk files without verification.
2. **`src/tcb/core.rs` (1,041 LOC)** — In-memory inode/view tree:
   - Two file states only: `Immutable(BlobId)` (0 bytes on disk until read) or `Dirty { backing: Arc<Backing>, size }` (`Mem` <= 256 KiB within global 256 MiB cap, auto-spilling to APFS `~/devfs/cas/dirty/`).
   - Per-inode `write_lock` outside `State` lock for concurrent CoW safety.
   - Monotonic per-directory cookies (`readdir` never skips entries during unlink).
   - O(1) FIFO-evicting `NegTracker` (cap `262,144 > kern.maxvnodes`) + per-inode causal `bust_seq` so concurrent `StageArtifacts` RPCs wait only on shared ancestors/entries (zero global head-of-line blocking).

## 3. Out-of-TCB Components (Untrusted; Cannot Violate L1–L3)
- **`src/ros/mod.rs` (1,019 LOC)**: `BazelOutputService` gRPC server (`:8981` in extension) + unsandboxed host VFS-coherent proxy (`:8980` in `bazel.fskit --serve`) with causal `BustTracker` and `open(O_CREAT|O_EXCL)` XNU negative-dentry invalidation.
- **`src/ros/bytestream_fetcher.rs` (272 LOC)**: TLS REv2 `ByteStream/Read` client (BuildBuddy, NativeLink, Buildbarn, EngFlow, mTLS). Every fetched byte is verified by `cas.rs`.
- **`src/metrics.rs` (593 LOC)**: Lock-free SRE Golden-4 telemetry (`/metrics`, `/healthz`, RAII `RpcGuard`).
- **`ffi/src/lib.rs` (405 LOC) + `fskit/`**: Thin C-ABI + Swift FSKit V3 adapter (`DevFSVolume.swift` + `HostAppMain.swift`). All `unsafe` is quarantined in `ffi/`.

## 4. Proven-Necessary Mechanisms (Adversarial Break Justification)
| Mechanism | Concrete Counterexample if Removed |
|---|---|
| `CasStore` SHA-256 + size check + re-verify on restart | Corrupt remote fetch or torn on-disk blob silently poisons builds (B32, B34) |
| Per-inode `write_lock` + snapshot-on-read | Concurrent CoW loses writes; slow fetch resurrects `truncate(0)` / unlinked files (B01–B04) |
| `DirtyStore::Mem` (<=256 KiB, 256 MiB global cap) -> APFS spill + startup orphan sweep | Unbounded RAM OOMs on large/many dirty files; dead mounts leak `dirty/` disk space (B08, B36) |
| Bounded 16-entry CAS FD cache + on-demand `Backing::Disk` open | 400+ open dirty files exhaust `EMFILE` FD limits (B37) |
| Monotonic `DirData::by_cookie` | Deleting entries during `readdir` skips remaining entries (B20) |
| `enumerateDirectory` loop until packer full or EOF | Directories with >128 entries silently truncate in FSKit V3 |
| Unsandboxed host proxy + `open(O_CREAT\|O_EXCL)` + FIFO `NegTracker` (262k) | Non-evicting 131k cap dropped fresh `ENOENT`s -> `not all outputs were created or valid`; sandbox blocks extension from self-busting |
| Per-inode causal `bust_seq` + `BustTracker` (vs global barrier) | Global barrier caused 471ms p50 / 2.3s p99 HOL stalls; zero barrier races parallel sibling `StageArtifacts` on shared newly-staged parent dir |
| Concurrent `remoteReadQueue` for non-local reads | Cold BuildBuddy TLS read stalls FSKit XPC queue for all other VFS ops |
| `com.apple.*` no-op in `setXattr` (never `ENOTSUP`) | Returning `ENOTSUP` triggers XNU `._*` AppleDouble sidecar file explosion |
| RAII `RpcGuard` with `Drop` | Cancelled Bazel builds permanently leaked `inflight_ros_rpcs` gauge (`166`) |
