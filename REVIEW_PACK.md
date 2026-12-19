# `bazel.fskit.app` — 10-Minute TCB Review Pack

The Rust structural Trusted Computing Base (`src/tcb/`) is **1,833 LOC** of 100% safe Rust (`#![forbid(unsafe_code)]`, only `std` + `sha2`). All `unsafe` FFI and macOS FSKit adapter code lives outside `src/tcb/`; item-identity and XNU-coherency code in `fskit/` and `src/ros/` is isolated for targeted audit below.

## Reading Order (~10 minutes)

1. **`src/tcb/cas.rs` (488 LOC, ~3 min)**
   - `BlobId` (`sha256` + `size` always coupled).
   - `CasStore::open`: startup sweep of orphaned `d_<dead_pid>_*` dirty/tmp files.
   - `put_verified` / `put_bytes` / `put_reader`: write-temp + atomic rename + `0444` read-only publish.
   - `gc_to_max_bytes`: true-LRU disk cap (10 GiB, 85% hysteresis) enumerating APFS metadata *outside* `last_access` lock (C28), removing from `verified` + `fd_cache` before unlink; readers heal transparently on eviction.
   - `contains_verified` / `read_slice`: never trusts disk path existence across restarts without verifying SHA-256 + size; bounded 16-FD read-only cache.

2. **`src/tcb/neg.rs` (135 LOC, ~2 min)**
   - Directory-indexed `by_dir: HashMap<InodeId, BTreeMap<Arc<[u8]>, u64>>` + global FIFO `by_seq: BTreeMap<u64, (InodeId, Arc<[u8]>)>` (zero stale tombstones, zero `retain` scans, automatic per-dir shrink, shared `Arc<[u8]>`).
   - Borrowed `&[u8]` lookup/removal (zero allocation on duplicate ENOENT); strict $O(1)$ `detach_dir` under `state.write()` with chunked `purge_seqs` and drop outside `state.write()` (C9–C14).

3. **`src/tcb/core.rs` (1,210 LOC, ~4 min)**
   - `DirtyBudget` + `Backing` (`Mem` <= 256 KiB / 256 MiB global cap -> APFS `Disk` spill; `Drop` unlinks immediately).
   - `create_view` / tree-scoped `drop_view` (traverses only the dropped view's tree and prunes retired `ViewMeta`, C22).
   - `stage_entry` / `ensure_stage_dir` (consumes negative once, C17; emits per-hit acyclic `NegHit { seq, dep_seqs, rel_path }` with `dep < seq`, C23).
   - `lookup` (validates component before negative insert, C20), `rmdir` (strict $O(1)$ detach under `state.write()`, C10), `rename` (removes dst negative before inserting src negative, C18).
   - `read` & `with_dirty_file` (per-inode `write_lock` outside `State` lock; `truncate(0)` copies 0 bytes); `readdir` (monotonic `by_cookie` + embedded `Attr`); `check_invariants`.

4. **Isolated FSKit Identity & Coherency Diff (~1 min)**
   - `fskit/DevFSVolume.swift`: `withPublishedItem(for:)` + `reclaimItem` calling Apple's required `FSItem.tryReclaim(_:)` with `===` identity check (C1); stack-allocated 64-entry `enumerateDirectory` buffer (C25).
   - `fskit/FSKitHashFix.m` (105 LOC, extension target only): macOS 27.0 (`26A*`) SplitMix64 mixer on `-[FSFileHandle hash]` (direct `class_copyMethodList` check, `"Q16@0:8"` ABI check, atomic IMP publish before swap, `BAZELFS_DISABLE_FH_HASH_FIX=1` opt-out; C2–C8).
   - `src/ros/mod.rs`: per-hit DAG neg-bust execution + timeout error propagation (C23) + 16-permit global `bust_sem` (C24).

## Mechanical Verification (30 Rust tests + FSKit ObjC churn verifier + live mount verifier)
- **25 tests in `tests/verifier_tcb.rs`**: CAS integrity/recovery (B32, B34, B35), true-LRU CAS GC, sparse writes + spill (B36), slow-fetch CoW/unlink/rename/truncate races (B01–B04), view reclamation (B08), FD ceiling (B37), namespace/permission rules (B25, B26, B28), monotonic readdir cookies >300 entries (B20), 1,500-step randomized POSIX oracle, FIFO `NegTracker` + adversarial regressions (C9 remove+reinsert, C10/C11/C12 262K-cap rmdir & churn latency, C18 rename no spurious eviction, C20 oversized lookup, C22 small-view drop), causal `BustTracker`, and RAII `RpcGuard`.
- **4 tests in `tests/verifier_bazel_ros.rs`**: E2E `StartBuild` -> lazy `StageArtifacts` -> `BatchStat` -> lazy `ByteStream/Read` -> `Clean`; `InitialOutputPathContents`; `TreeArtifactLocator` unknown-field wire hashing + >60 KiB bust ticket RPC; **C23 crossed-batch deadlock regression** (`[X/a, Y/b]` vs `[Y/c, X/d]`).
- **1 C-ABI seam test in `ffi/src/lib.rs`** (`cargo test --release --manifest-path ffi/Cargo.toml`): `devfs_open_with_ros`, 500-entry paginated `devfs_readdir`, `devfs_write`/`devfs_read`, `devfs_get_digest_xattr`.
- **FSKit ObjC hash verifier (`./scripts/verify_fskit_hash.sh`)**: verifies `NSObject -hash` untouched, `copy()` + `NSSecureCoding` hash-equality invariant, `BAZELFS_DISABLE_FH_HASH_FIX=1` opt-out, and 200k-live × 600k-churn staying flat at **24–31 ms/round** (`0.14 µs/lookup`) vs **2,319 ms -> 4,256 ms -> >29 s** unpatched.
- **Live FSKit mount test in `tests/verifier_live_fskit.rs`**: runs against `127.0.0.1:8980` + `~/.bazel/mnt` (`cargo test --release --test verifier_live_fskit -- --ignored`).
