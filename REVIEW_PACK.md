# `bazel.fskit.app` — 10-Minute TCB Review Pack

The Rust structural Trusted Computing Base (`src/tcb/`) is **2,437 LOC** of 100% safe Rust (`#![forbid(unsafe_code)]`, only `std` + `sha2`). All `unsafe` FFI and macOS FSKit adapter code lives outside `src/tcb/`; item-identity and XNU-coherency code in `fskit/` and `src/ros/` is isolated for targeted audit below.

## Reading Order (~10 minutes)

1. **`src/tcb/cas.rs` (552 LOC, ~3 min)**
   - `BlobId` (`sha256` + `size` always coupled); `CasStore::open` orphan sweep; `put_verified` atomic `0444` publish.
   - `gc_to_max_bytes`: true-LRU disk cap (10 GiB, 85% hysteresis) enumerating APFS metadata *outside* `last_access` lock (C28).
   - `read_slice_into` / `read_slice_local_into`: direct reads into caller buffer with whole-blob verification + eviction retry (M3/E25–E26); structurally network-free local path (D24); EOF/zero-len short-circuit (D25).

2. **`src/tcb/neg.rs` (135 LOC, ~1.5 min)**
   - Directory-indexed `by_dir: HashMap<InodeId, BTreeMap<Arc<[u8]>, u64>>` + global FIFO `by_seq: BTreeMap<u64, (InodeId, Arc<[u8]>)>` (zero stale tombstones, automatic per-dir shrink, shared `Arc<[u8]>`).
   - Borrowed `&[u8]` lookup/removal; strict $O(1)$ `detach_dir` under `state.write()` with chunked `purge_seqs` and drop outside lock (C9–C14).

3. **`src/tcb/core.rs` (1,750 LOC, ~4.5 min)**
   - `DirtyBudget` + `Backing` (`Mem` <= 256 KiB / 256 MiB global cap -> APFS `Disk` spill; `pread_into` with explicit unread-suffix zero-fill, E27).
   - Counted ownership & open-unlinked lifecycle (M1/E2–E11): `lookup_published`/`create_published`/`mkdir_published`/`symlink_published` reserve +1 `kernel_owners`; `detach_inode` sets `nlink=0`, self-parents detached dirs, retains iff `kernel_owners > 0` in `detached_by_view`; `release_owner` frees outside lock on `0`; `drop_view` drains view tree + `detached_by_view` (C22).
   - Chunked `stage_file_batch` (M2/E13–E19): 256 items per `state.write()` + `neg_entries.lock()` with scoped positive `(dir_ino, eff_bust_seq)` parent cache, ordered partial results, deferred backing drops.
   - Unified `remove_inner` (pre-mutation type check, E32) + `rename_expected`; shared `read_snapshot` + `read_into` (E28); `with_dirty_file` (`*_local_only`, zero-fetch full overwrite); `readdir`/`readdir_names` (impossible-cookie guard E36, `.`/`..` emission, live `dir.rev`); `check_invariants` strict `reachable ⊎ detached` partition (E10).

4. **Isolated FSKit Identity, Coherency & ROS Diff (~1 min)**
   - `fskit/DevFSVolume.swift` (917 LOC): `HandleBox` + `DevFSItem.deinit` releasing counted ownership safely (E4); `withPublishedItem(for:ownsReservation:)` + `FSItem.tryReclaim(_:)` (C1); `AsyncInodeShard` per-inode FIFO async gate + 16-permit `hydrationSem` (C27); delegates `enumerateDirectory` to `devfs_fast_enumerate_directory`.
   - `fskit/FSKitFastPack.m` (150 LOC, extension target only): Packs `DevFsNameEntry[128]` / `DevFsDirEntry[64]` stack buffers directly into `FSDirectoryEntryPacker` using ObjC `-[FSFileName initWithBytes:length:]` + cached `.`/`..` singletons (eliminating Swift `Data`/`NSData` bridging and struct copies) while enforcing live `dir.rev` verifier & D6 revision guard across both modes (E34).
   - `ffi/src/lib.rs` (858 LOC): Consolidated `devfs_read`/`devfs_write`/`devfs_setattr` (`local_only: bool`, E33), direct `read_into` with null/zero-len/error safety (E23/E29), raw-pointer `readdir` writes (E38), dead exports removed (E31).
   - `fskit/FSKitHashFix.m` (105 LOC, extension target only): macOS 27.0 (`26A*`) SplitMix64 mixer on `-[FSFileHandle hash]` (C2–C8).
   - `src/ros/mod.rs` (1,344 LOC): Atomic single-RPC `__StageArtifactsInternal` (E45/E46/E50), serialized `LifecycleState` + active-stage drain (E42/E43), pre-forward `view_root` capture + proxy supersession/clean pruning (E40/E41/E44), monotonic failure-propagating `BustTracker` without depth barriers (E20/E47–E49), and post-bust positive-visibility verification.

## Mechanical Verification (40 Rust/FFI tests + 2 FSKit ObjC verifiers + live mount verifier)
- **32 tests in `tests/verifier_tcb.rs`**: CAS integrity/recovery (B32, B34, B35), true-LRU CAS GC, sparse writes + spill (B36), slow-fetch CoW/unlink/rename/truncate races (B01–B04), view reclamation (B08), FD ceiling (B37), namespace/permission rules (B25, B26, B28), monotonic readdir cookies >300 entries (B20), 1,500-step randomized POSIX oracle, FIFO `NegTracker` regressions (C9–C22), causal `BustTracker`, RAII `RpcGuard`, Cycle 2 verifiers (C26, C27, D5/D7), and Cycle 3 verifiers (`m1_t1_t2_t3_t5_t6_*`, `m2_t8_t9_t10_*`, `m3_m4_t12_t14_*`).
- **5 tests in `tests/verifier_bazel_ros.rs`**: E2E `StartBuild` -> lazy `StageArtifacts` -> `BatchStat` -> lazy `ByteStream/Read` -> `Clean`; `InitialOutputPathContents`; `TreeArtifactLocator` unknown-field wire hashing + large neg-bust batch; C23 crossed-batch deadlock regression; and Cycle 3 `m5_t16_t20_t21_*` (monotonic epochs, failure propagation + compaction, superseded StartBuild pruning, idempotent FinalizeBuild, single-RPC proxy staging).
- **2 C-ABI seam tests in `ffi/src/lib.rs`** (`cargo test --release --manifest-path ffi/Cargo.toml`): 500-entry paginated `devfs_readdir` with live verifier, direct `devfs_read` null/zero-len/max-offset guards (T13), `devfs_release_owner` open-unlinked lifecycle, `devfs_remove_expected`/`devfs_rename_expected`, `devfs_readdir_names`, and `devfs_record_revoke_error`.
- **FSKit ObjC hash verifier (`./scripts/verify_fskit_hash.sh`)**: verifies `NSObject -hash` untouched, `copy()` + `NSSecureCoding` hash-equality invariant, `BAZELFS_DISABLE_FH_HASH_FIX=1` opt-out, and 200k-live × 600k-churn staying flat at **23–29 ms/round** (`0.14 µs/lookup`) vs **2,319 ms -> 4,256 ms -> >29 s** unpatched.
- **FSKit ObjC fast-pack verifier (`./scripts/verify_fskit_fast_pack.sh`)**: links `fskit/FSKitFastPack.m` + `libdevfs_ffi.a` + `FSKit.framework` to verify 500-entry names-only & with-attributes packing, 7-entry/0-entry packer backpressure pagination, D6 mid-enumeration revision guard, error propagation (`ESTALE`/`ENOTDIR`), and microbench (**73.0 µs/dir** vs **106.7 µs/dir** `NSData` bridge, **1.46× faster**).
- **Live FSKit mount verifier in `tests/verifier_live_fskit.rs`**: runs against `127.0.0.1:8980` + `~/.bazel/mnt` (`cargo test --release --test verifier_live_fskit -- --ignored`), including D2 byte-for-byte multi-page UBC replacement coherency, 20× tree & file delete→re-stage cycles, and M1 live POSIX open-unlinked file survival (`open` → `write` → `unlink` → `write` → `read` → `fstat(nlink == 0)`).
- **Per-commit live benchmark suite (`./scripts/bench.sh` / `tests/bench_live_fskit_vs_apfs.rs`)**: tracks `bazelfs` vs native APFS across `sc-rs`-shaped trees in `benchmarks/history.jsonl` and `benchmarks/HISTORY.md`.
