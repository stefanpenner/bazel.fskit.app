# `bazel.fskit.app` — 10-Minute TCB Review Pack

The entire Trusted Computing Base (`src/tcb/`) is **1,373 LOC** of 100% safe Rust (`#![forbid(unsafe_code)]`, only `std` + `sha2`). Every other file is untrusted plumbing that cannot corrupt CAS integrity or filesystem invariants.

## Reading Order (~10 minutes)

1. **`src/tcb/cas.rs` (481 LOC, ~3 min)**
   - `BlobId` (`sha256` + `size` always coupled).
   - `CasStore::open`: startup sweep of orphaned `d_<dead_pid>_*` dirty/tmp files.
   - `put_verified` / `put_bytes` / `put_reader`: write-temp + atomic rename + `0444` read-only publish.
   - `gc_to_max_bytes`: true-LRU disk cap (default 10 GiB, 85% hysteresis) removing from `verified` + `fd_cache` before unlink; readers transparently re-fetch on eviction.
   - `contains_verified` / `read_slice`: never trusts disk path existence across restarts without verifying SHA-256 + size; bounded 16-FD read-only cache.

2. **`src/tcb/core.rs` (1,072 LOC) + `src/tcb/neg.rs` (52 LOC, ~7 min)**
   - `NegTracker` (O(1) FIFO-evicting, cap `524,288 > kern.maxvnodes`).
   - `DirtyBudget` + `Backing` (`Mem` <= 256 KiB / 256 MiB global cap -> APFS `Disk` spill; `Drop` unlinks immediately).
   - `create_view` / `drop_view` (reclaims dirty backings outside lock).
   - `stage_entry` / `ensure_stage_dir` (assigns per-inode `bust_seq`, collects exact ancestor/entry `wait_seqs` — zero global head-of-line blocking).
   - `read` (snapshots `BlobId` or `Arc<Backing>` under lock, never mutates inode) & `with_dirty_file` (per-inode `write_lock` outside `State` lock; `truncate(0)` copies 0 bytes).
   - `readdir` (monotonic `by_cookie` + embedded `Attr`, eliminating N+1 lock amplification).
   - `check_invariants` (tree acyclicity, parent pointers, `nlink`, cookie consistency, zero orphans).

## Mechanical Verification (24 automated tests + live FSKit mount verifier)
- **20 tests in `tests/verifier_tcb.rs`**: CAS integrity/corruption recovery (B32, B34, B35), true-LRU CAS GC + transparent re-fetch healing, sparse writes + disk spill (B36), slow-fetch CoW/unlink/rename/truncate races (B01–B04), view reclamation (B08), FD ceiling (B37), cross-view/cycle/permission rules (B25, B26, B28), monotonic readdir cookies across >300 entries (B20), 1,500-step randomized POSIX oracle model checker, FIFO `NegTracker` saturation, causal `BustTracker` zero-HOL verification, and RAII `RpcGuard` cancellation.
- **3 tests in `tests/verifier_bazel_ros.rs`**: real Bazel `StartBuild` -> lazy `StageArtifacts` -> `BatchStat` -> lazy `ByteStream/Read` -> `Clean`; `InitialOutputPathContents` clean incremental & external-mutation invalidation; `TreeArtifactLocator` raw-bytes child hashing (unknown proto fields) + >60 KiB bust batch ticket RPC.
- **1 C-ABI seam test in `ffi/src/lib.rs`** (`cargo test --release --manifest-path ffi/Cargo.toml`): exercises `devfs_open_with_ros`, 500-entry paginated `devfs_readdir`, `devfs_write`/`devfs_read`, and `devfs_get_digest_xattr`.
- **Live FSKit mount test in `tests/verifier_live_fskit.rs`**: runs directly against `127.0.0.1:8980` + `~/.bazel/mnt` (`cargo test --release --test verifier_live_fskit -- --ignored`).
