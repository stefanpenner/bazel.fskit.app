# `bazel.fskit.app` — 1-Page Locked Specification (Compress → Break → Lock)

## 1. Physics Floor (What Hardware, macOS 27.0, and Bazel 9.3+ Already Guarantee)
- **Apple Silicon NVMe + APFS + XNU UBC**: atomic POSIX `rename()`, kernel unified buffer cache (`FSVolume.DataCacheHandler`), zero-copy local reads once hydrated.
- **macOS 27.0 FSKit V3 (`lifs`)**: user-space filesystem extension (`BazelFSExtension.appex`) with `Handler`, `ReadWriteHandler`, `DataCacheHandler`, and `XattrHandler` (`devfs.sha256` + `com.apple.*` no-op = zero `._*` AppleDouble).
  - *Hard OS floor*: FSKit V3 has **no directory negative-cache invalidation API** (`setCacheState` rejects directories with `kIOReturnBadArgument`), App Sandbox blocks `BazelFSExtension` from opening paths inside its own mount, `FSItem.tryReclaim(_:)` is required to coordinate lookup/reclaim counts, and on macOS 27.0 (`26A*`) `-[FSFileHandle hash]` returns an unmixed sequential counter that triggers $O(N^2)$ linear-probing walls in `FSModuleVolume.fileHandleToItemTable` under vnode churn.
- **Bazel 9.3+ `BazelOutputService` + REv2 `ByteStream/Read`**: Bazel declares remote cache artifacts by `(sha256, size)` via `StageArtifacts`, reads digests via `--unix_digest_hash_attribute_name=devfs.sha256`, and tears down views cleanly via `Clean`.
- **Disposable-session scope**: views are ephemeral build outputs (`~/.bazel/mnt`); unmounting/rebooting starts a new `mount_epoch` (`ESTALE`). Only verified CAS blobs (`~/.bazel/cas/blobs`) persist across restarts.

## 2. Minimal Rust Structural TCB (`src/tcb/`, `#![forbid(unsafe_code)]`, `std` + `sha2` only)
Total Rust TCB: **2,076 LOC** across three files:
1. **`src/tcb/cas.rs` (525 LOC)** — SHA-256 + size verified immutable blob store (`~/.bazel/cas/blobs`), atomic write-temp-rename publish, bounded 16-entry read-only FD cache, startup sweep of orphaned `dirty/`/`tmp/` files from dead PIDs, true-LRU disk GC cap (default 10 GiB, 85% hysteresis; APFS enumeration runs outside `last_access` lock so concurrent reads never stall), structurally network-free `read_slice_local_only` (D24), and EOF/zero-len short-circuit before disk/network I/O (D25).
2. **`src/tcb/core.rs` (1,416 LOC)** — In-memory inode/view tree:
   - Two file states only: `Immutable(BlobId)` (0 bytes on disk until read) or `Dirty { backing: Arc<Backing>, size }` (`Mem` <= 256 KiB within global 256 MiB cap, auto-spilling to APFS `~/.bazel/cas/dirty/`).
   - Per-inode `write_lock` outside `State` lock for concurrent CoW safety, with `read_local_only`/`write_local_only`/`setattr_local_only` returning `FsError::WouldBlock` (`EAGAIN`) when remote hydration or lock contention would block XPC, and zero-fetch CoW full overwrite from offset 0 (C27/D19–D25).
   - Identity-validated single-lock `remove_expected` and `rename_expected` returning atomic post-mutation attrs without deleting/clobbering out-of-band ROS-replaced inodes (C26/D14–D18).
   - Monotonic per-directory cookies (`readdir` embeds `Attr` directly; names-only `readdir_names` emits `.`/`..` per `FSVolume.h:1009–1017` and returns live `dir.rev` verifier, D5–D7).
   - Tree-scoped `drop_view` (traverses only the dropped view's tree; prunes retired `ViewMeta`).
   - Per-hit causal `NegHit { seq, dep_seqs, rel_path }` where every `dep < seq` (strict acyclic DAG).
   - 1-bit `dirty_between_builds` tracker powering `StartBuildResponse.initial_output_path_contents`.
3. **`src/tcb/neg.rs` (135 LOC)** — Directory-indexed FIFO `NegTracker` (cap `524,288`):
   - `by_dir: HashMap<InodeId, BTreeMap<Arc<[u8]>, u64>>` (per-dir `BTreeMap` frees nodes on shrink; shared `Arc<[u8]>` halves payload RAM; zero-alloc borrowed duplicate check).
   - `by_seq: BTreeMap<u64, (InodeId, Arc<[u8]>)>` (exact FIFO without stale tombstones, `retain` scans, or stale-prefix walks).
   - Strict $O(1)$ `detach_dir` under `state.write()`, with chunked `by_seq` purge and drop outside `state.write()`.

## 3. Outside the Rust TCB (Coherency, Item Identity & Plumbing)
*Note (C31):* Keeping FFI/Swift/ObjC outside `src/tcb/` preserves `#![forbid(unsafe_code)]` for CAS and tree invariants, but item identity and XNU coherency depend on the extension adapter and host proxy below:
- **`src/ros/mod.rs` (1,257 LOC)**: `BazelOutputService` gRPC server (`:8981`) + unsandboxed host proxy (`:8980`) with per-hit DAG `BustTracker` (propagates timeouts as `DeadlineExceeded`, eliminates batch-wide circular waits) and global 16-permit `bust_sem` bounding actual in-flight neg-bust syscalls.
- **`src/ros/bytestream_fetcher.rs` (278 LOC)**: TLS REv2 `ByteStream/Read` client; every fetched byte is verified by `cas.rs`.
- **`src/metrics.rs` (611 LOC)**: Lock-free SRE Golden-4 telemetry (separate `unlink` / `rmdir` / `readdir` histograms, RAII `RpcGuard`, CAS GC stats, `bazelfs_cache_revoke_errors_total` counter, D3).
- **`ffi/src/lib.rs` (912 LOC) + `fskit/DevFSVolume.swift` (991 LOC) + `fskit/HostAppMain.swift` (636 LOC)**: C-ABI bridge (`Weak` process-scoped metrics listener so volume reload never leaks `FsCore`), FSKit V3 adapter (`FSItem.tryReclaim(_:)` synchronized with shard-locked item publication; 16-sharded per-inode FIFO async hydration gate + 16-permit semaphore with zero permanent per-inode memory; single-lock `remove_expected`/`rename_expected`; names-only `devfs_readdir_names` emitting `.`/`..` and revision-consistent verifier).
- **`fskit/FSKitHashFix.m` (105 LOC, extension target only)**: Isolated macOS 27.0 (`26A*`) compatibility workaround applying SplitMix64 to `-[FSFileHandle hash]` at image load before any `FSItem` exists (direct `class_copyMethodList` ownership check, exact `"Q16@0:8"` ABI check, atomic release/acquire IMP handoff, opt-out via `BAZELFS_DISABLE_FH_HASH_FIX=1`). **Removal condition:** delete once Apple mixes `FSFileHandle -hash` in `FSKit.framework`.

## 4. Proven-Necessary Mechanisms (Adversarial Break Justification)
| Mechanism | Concrete Counterexample if Removed |
|---|---|
| `CasStore` SHA-256 + size check + re-verify on restart; GC scan outside `last_access` lock | Corrupt fetch/disk blob poisons builds (B32, B34); GC APFS scan blocks all local `touch_lru` reads (C28) |
| Per-inode `write_lock` + snapshot-on-read | Concurrent CoW loses writes; slow fetch resurrects `truncate(0)` / unlinked files (B01–B04) |
| `DirtyStore::Mem` (<=256 KiB, 256 MiB cap) -> APFS spill + startup orphan sweep + bounded FDs | Unbounded RAM OOMs; dead mounts leak `dirty/`; 400+ dirty files hit `EMFILE` (B08, B36, B37) |
| Monotonic `DirData::by_cookie` + `enumerateDirectory` loop + stack buffer | Concurrent deletion skips entries (B20); >128 entries truncate; 84 KiB heap alloc per callback (C25) |
| Directory-indexed `BTreeMap` `NegTracker` + $O(1)$ `detach_dir` + validated lookup + dst-before-src rename | Remove+reinsert evicts fresh key (C9); `rmdir` scans 524K under `state.write()` (C10); `retain`/stale-prefix stalls (C11–C12); per-dir HashMap bucket retention (C14); rename spurious eviction (C18); unbounded lookup name (C20) |
| Tree-scoped `drop_view` + `Weak` metrics listener | Dropping 10-file view scans 1.72M inodes under `state.write()` (C22); reload leaks old `FsCore` (C29) |
| Per-hit acyclic `NegHit.dep_seqs` + 16-permit `bust_sem` | Batch-wide waits deadlock 30 s on crossed `[X/a, Y/b]` vs `[Y/c, X/d]` batches (C23); 64×4=256 concurrent busts saturate FSKit queue (C24) |
| `FSItem.tryReclaim(_:)` synchronized with `withPublishedItem` | Concurrent `lookupItem`/`reclaimItem` duplicates wrappers and lets stale reclaims evict live items (C1) |
| `FSKitHashFix.m` SplitMix64 on macOS 27.0 (`26A*`) `FSFileHandle -hash` | Unmixed sequential handles create $O(N^2)$ linear-probing wall in `FSModuleVolumeFileHandleQueue` (48 ms -> >29 s at 200k churn; 149 ms `listdir` of 15 entries) |
| Concurrent `remoteReadQueue` + per-inode FIFO `AsyncInodeShard` (16-permit sem) + `*_local_only` + zero-fetch full overwrite | Cold remote reads/writes/truncates stall XPC queue or reorder overlapping ops on same inode; full overwrites/EOF reads fetch unneeded remote blobs (C27/D19–D26) |
| Single-lock `remove_expected` / `rename_expected` + `devfs_readdir_names` (`.`/`..` + live `dir.rev`) + `bazelfs_cache_revoke_errors_total` | Out-of-band ROS replacement lets stale `remove`/`rename` delete wrong inode + 2–5× lock overhead (C26/D14–D18); `readdir` omits `.`/`..` and copies 14-field attrs when `attributes == nil` (D5–D7); silent revoke failures (D3) |
| `com.apple.*` no-op + RAII `RpcGuard` | `ENOTSUP` spawns `._*` AppleDouble files; cancels leak `inflight_ros_rpcs` |
