# `bazel.fskit.app` — 1-Page Locked Specification (Compress → Break → Lock)

## 1. Physics Floor (What Hardware, macOS 27.0, and Bazel 9.3+ Already Guarantee)
- **Apple Silicon NVMe + APFS + XNU UBC**: atomic POSIX `rename()`, kernel unified buffer cache (`FSVolume.DataCacheHandler`), zero-copy local reads once hydrated.
- **macOS 27.0 FSKit V3 (`lifs`)**: user-space filesystem extension (`BazelFSExtension.appex`) with `Handler`, `ReadWriteHandler`, `DataCacheHandler`, and `XattrHandler` (`devfs.sha256` + `com.apple.*` no-op = zero `._*` AppleDouble).
  - *Hard OS floor*: FSKit V3 has **no directory negative-cache invalidation API** (`setCacheState` rejects directories with `kIOReturnBadArgument`), App Sandbox blocks `BazelFSExtension` from opening paths inside its own mount, `FSItem.tryReclaim(_:)` is required to coordinate lookup/reclaim counts, and on macOS 27.0 (`26A*`) `-[FSFileHandle hash]` returns an unmixed sequential counter that triggers $O(N^2)$ linear-probing walls in `FSModuleVolume.fileHandleToItemTable` under vnode churn.
- **Bazel 9.3+ `BazelOutputService` + REv2 `ByteStream/Read`**: Bazel declares remote cache artifacts by `(sha256, size)` via `StageArtifacts`, reads digests via `--unix_digest_hash_attribute_name=devfs.sha256`, and tears down views cleanly via `Clean`.
- **Disposable-session scope**: views are ephemeral build outputs (`~/.bazel/mnt`); unmounting/rebooting starts a new `mount_epoch` (`ESTALE`). Only verified CAS blobs (`~/.bazel/cas/blobs`) persist across restarts.

## 2. Minimal Rust Structural TCB (`src/tcb/`, `#![forbid(unsafe_code)]`, `std` + `sha2` only)
Total Rust TCB: **2,437 LOC** across three files:
1. **`src/tcb/cas.rs` (552 LOC)** — SHA-256 + size verified immutable blob store (`~/.bazel/cas/blobs`), atomic write-temp-rename publish, bounded 16-entry read-only FD cache, startup sweep of orphaned `dirty/`/`tmp/` files from dead PIDs, true-LRU disk GC cap (default 10 GiB, 85% hysteresis; APFS enumeration outside `last_access` lock), direct `read_slice_into` / structurally network-free `read_slice_local_into` (D24/M3), and EOF/zero-len short-circuit before disk/network I/O (D25).
2. **`src/tcb/core.rs` (1,750 LOC)** — In-memory inode/view tree:
   - Two file states only: `Immutable(BlobId)` (0 bytes on disk until read) or `Dirty { backing: Arc<Backing>, size }` (`Mem` <= 256 KiB within global 256 MiB cap, auto-spilling to APFS `~/.bazel/cas/dirty/`).
   - Direct `read_into` (eliminates intermediate read-result `Vec<u8>` + FFI copy; explicit zero-fill over unread dirty suffix, M3/E25–E28); per-inode `write_lock` outside `State` lock with `*_local_only` returning `WouldBlock` (`EAGAIN`) and zero-fetch CoW full overwrite from offset 0 (C27/D19–D25).
   - Counted FSKit ownership (`kernel_owners: AtomicU64` acquired atomically on `*_published` entrypoints, released via `release_owner`, M1/E2–E11): true POSIX open-unlinked files & self-parented detached dirs retained in per-view `detached_by_view` strictly while `kernel_owners > 0`, verified by `all_inodes = reachable ⊎ detached` in `check_invariants()`.
   - Unified single-lock guarded `remove_inner` (`remove_expected`, `remove`, `rmdir`) and `rename_expected` returning post-detach attrs (C26/D14–D18/E8/E32).
   - Chunked batch file staging (`stage_file_batch`, 256 items/write-guard with scoped positive `(dir_ino, eff_bust_seq)` parent cache, ordered partial results, deferred backing drops, M2/E13–E19).
   - Monotonic per-directory cookies with impossible-cookie rejection (`readdir` & names-only `readdir_names` emitting `.`/`..` and returning live `dir.rev` verifier, B20/D5–D7/E34/E36).
   - Tree-scoped `drop_view` (traverses only the dropped view's tree + `detached_by_view`; prunes retired `ViewMeta`).
   - Per-hit causal `NegHit { seq, dep_seqs, rel_path }` where every `dep < seq` (strict acyclic DAG).
   - 1-bit `dirty_between_builds` tracker powering `StartBuildResponse.initial_output_path_contents`.
3. **`src/tcb/neg.rs` (135 LOC)** — Directory-indexed FIFO `NegTracker` (cap `524,288`):
   - `by_dir: HashMap<InodeId, BTreeMap<Arc<[u8]>, u64>>` (per-dir `BTreeMap` frees nodes on shrink; shared `Arc<[u8]>` halves payload RAM; zero-alloc borrowed duplicate check).
   - `by_seq: BTreeMap<u64, (InodeId, Arc<[u8]>)>` (exact FIFO without stale tombstones, `retain` scans, or stale-prefix walks).
   - Strict $O(1)$ `detach_dir` under `state.write()`, with chunked `by_seq` purge and drop outside `state.write()`.

## 3. Outside the Rust TCB (Coherency, Item Identity & Plumbing)
*Note (C31):* Keeping FFI/Swift/ObjC outside `src/tcb/` preserves `#![forbid(unsafe_code)]` for CAS and tree invariants, but item identity and XNU coherency depend on the extension adapter and host proxy below:
- **`src/ros/mod.rs` (1,344 LOC)**: `BazelOutputService` gRPC server (`:8981`) + unsandboxed host proxy (`:8980`) with atomic single-RPC `__StageArtifactsInternal` (eliminates 2-phase ticket maps, E45/E46/E50; rolling-upgrade fallback on `Unimplemented`), serialized per-base lifecycle + active-stage drain before `FinalizeBuild`/`Clean` (E42/E43), superseded/cleaned proxy `build_views` pruning + pre-forward `view_root` capture (E40/E41/E44), monotonic-epoch failure-propagating `BustTracker` without depth barriers (E20/E47–E49), global 16-permit `bust_sem`, and post-bust positive-visibility verification.
- **`src/ros/bytestream_fetcher.rs` (278 LOC)**: TLS REv2 `ByteStream/Read` client; every fetched byte is verified by `cas.rs`.
- **`src/metrics.rs` (611 LOC)**: Lock-free SRE Golden-4 telemetry (separate `unlink` / `rmdir` / `readdir` histograms, RAII `RpcGuard`, CAS GC stats, `bazelfs_cache_revoke_errors_total` counter, D3).
- **`ffi/src/lib.rs` (856 LOC) + `fskit/DevFSVolume.swift` (989 LOC) + `fskit/HostAppMain.swift` (636 LOC)**: Consolidated C-ABI bridge (`devfs_read`/`devfs_write`/`devfs_setattr` with `bool local_only`, zero-intermediate-copy direct `devfs_read`, raw-pointer `readdir` writes, `devfs_release_owner`), FSKit V3 adapter (`HandleBox` + `DevFSItem.deinit` counted ownership, `FSItem.tryReclaim(_:)`, 16-sharded per-inode FIFO async hydration gate + 16-permit semaphore, unified `driveEnumeration` with live `dir.rev` verifier & D6 guard across both modes).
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
| Counted `kernel_owners` (`HandleBox` + `DevFSItem.deinit` + `detached_by_view`) | Open-unlinked files hit `ESTALE`; boolean liveness loses concurrent lookup/reclaim race (E2–E4); naive pinning leaks on ROS churn (E5) |
| Chunked `stage_file_batch` + single-RPC `__StageArtifactsInternal` + serialized lifecycle drain + monotonic failure-propagating `BustTracker` | 10k-file staging churns locks 10k×; 2-phase tickets drop active causal obligations on eviction/disconnect (E45–E46); late stages mutate finalized clean views (E42); depth barrier deadlocks on rename (E20); stale epoch certifies missing deps (E49) |
| Direct `read_into(&mut [u8])` + unified `remove_inner` + unified `driveEnumeration` + post-bust `symlink_metadata` check | Extra `Vec<u8>` alloc+copy per FSKit read (M3); post-check remove deletes wrong type (E32); macOS 27 `lifs` `EEXIST` can leave stale negative dentry without verify |
| `com.apple.*` no-op + RAII `RpcGuard` | `ENOTSUP` spawns `._*` AppleDouble files; cancels leak `inflight_ros_rpcs` |
