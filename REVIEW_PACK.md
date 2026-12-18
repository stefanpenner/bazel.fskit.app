# `bazel.fskit.app` — 10-Minute TCB Review Pack

The entire Trusted Computing Base (`src/tcb/`) is **1,373 LOC** of 100% safe Rust (`#![forbid(unsafe_code)]`, only `std` + `sha2`). Every other file is untrusted plumbing that cannot corrupt CAS integrity or filesystem invariants.

## Reading Order (~10 minutes)

1. **`src/tcb/cas.rs` (332 LOC, ~3 min)**
   - `BlobId` (`sha256` + `size` always coupled).
   - `CasStore::open`: startup sweep of orphaned `d_<dead_pid>_*` dirty/tmp files.
   - `put_verified` / `put_bytes` / `put_reader`: write-temp + atomic rename + `0444` read-only publish.
   - `contains_verified` / `read_slice`: never trusts disk path existence across restarts without verifying SHA-256 + size; bounded 16-FD read-only cache.

2. **`src/tcb/core.rs` (1,041 LOC, ~7 min)**
   - `NegTracker` (O(1) FIFO-evicting, cap `262,144 > kern.maxvnodes`).
   - `DirtyBudget` + `Backing` (`Mem` <= 256 KiB / 256 MiB global cap -> APFS `Disk` spill; `Drop` unlinks immediately).
   - `create_view` / `drop_view` (reclaims dirty backings outside lock).
   - `stage_entry` / `ensure_stage_dir` (assigns per-inode `bust_seq`, collects exact ancestor/entry `wait_seqs` — zero global head-of-line blocking).
   - `read` (snapshots `BlobId` or `Arc<Backing>` under lock, never mutates inode) & `with_dirty_file` (per-inode `write_lock` outside `State` lock; `truncate(0)` copies 0 bytes).
   - `readdir` (monotonic `by_cookie` + embedded `Attr`, eliminating N+1 lock amplification).
   - `check_invariants` (tree acyclicity, parent pointers, `nlink`, cookie consistency, zero orphans).

## Mechanical Verification (`cargo test --release`)
- **18 tests in `tests/verifier_tcb.rs`**: CAS integrity/corruption recovery (B32, B34, B35), sparse writes + disk spill (B36), slow-fetch CoW/unlink/rename/truncate races (B01–B04), view reclamation (B08), FD ceiling (B37), cross-view/cycle/permission rules (B25, B26, B28), monotonic readdir cookies (B20), 1,500-step randomized POSIX oracle model checker, FIFO `NegTracker` saturation, causal `BustTracker` zero-HOL verification, and RAII `RpcGuard` cancellation.
- **1 end-to-end test in `tests/verifier_bazel_ros.rs`**: real Bazel `StartBuild` -> lazy `StageArtifacts` (0 fetches) -> `BatchStat` (0 hashes) -> lazy `ByteStream/Read` of 2/20 files -> `devfs.sha256` xattr -> `FinalizeBuild` -> `Clean`.
