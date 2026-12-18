# devfs — Locked Minimal TCB Spec (v0.3 — FSKit V3+ Only)

> **Status**: Locked after Phase 2 Adversarial Break by Codex Astra (`gpt-6.3-astra`) and simplified to **Apple FSKit V3+ (macOS 27.0+) ONLY**. Loopback NFSv3 has been completely removed (eliminating TCP/XDR overhead, AppleDouble `._*` sidecars, NFSv3 DRC, and filehandle epoch machinery).

## 1. Physics Floor (Apple Silicon, macOS 27.0+ FSKit V3, Bazel 9.3.3)
- **APFS + NVMe + ARMv8 SHA-256**: Atomic `rename(2)`, lock-free `pread(2)`, OS page cache, sparse holes, hardware SHA-256. No custom block allocator, B-tree, or journal.
- **Native Apple FSKit V3 (`macOS 27.0+`)**:
  - `FSUnaryFileSystem` + `FSPathURLResource` (non-block virtual/CAS filesystem, zero kexts).
  - `FSVolume.Handler` + `FSVolume.ReadWriteHandler`: native VFS dispatch without loopback TCP/XDR.
  - `FSVolume.DataCacheHandler` (`FSKIT_API_AVAILABILITY_V3`): grants kernel UBC `.readCache` / `.writeBack` coherency.
  - `FSVolume.XattrHandler`: serves native `devfs.sha256` extended attributes directly to Bazel `--unix_digest_hash_attribute_name=devfs.sha256` with **zero AppleDouble `._*` sidecars**.
- **Bazel 9.3.3 Remote Output Service (`--experimental_remote_output_service`)**:
  - Hosted **in-process** inside the FSKit extension (`BazelRosService` gRPC server + TLS REv2 `ByteStream.Read` fetcher).
  - Lazily stages `FileArtifactLocator` & `TreeArtifactLocator` digests into `bazel-out/` with zero eager downloads and shared local CAS deduplication across all git worktrees.

---

## 2. Minimal Trusted Computing Base (`src/tcb/` — 2 Files, Zero `unsafe` Rust, 1 Crate: `sha2`)

```text
BlobId = { sha256: [u8; 32], size: u64 }
File   = Immutable(BlobId) | Dirty(Arc<Backing>)     // <=256 KiB in RAM; >256 KiB on APFS
View   = Active { writable: bool } | Frozen | Retired
```

### Inside TCB (`src/tcb/`)
1. **`src/tcb/cas.rs`** — Content-Addressed Immutable Blob Store:
   - `BlobId { sha256, size }` couples digest + size everywhere (B32).
   - `put_verified` / `put_reader` write unique `O_CREAT|O_EXCL` temp files (B35), `sync_data`, close all writable descriptors (B33), set `0444`, and atomically `rename`.
   - `contains_verified` validates recovered disk blobs on first touch per session (B34).
   - `read_slice` uses lock-free `pread(2)` with a bounded 16-FD cache (B37) and verifies every untrusted `Fetcher` response before publication.
2. **`src/tcb/core.rs`** — Deterministic Virtual Namespace & View State Machine (`FsCore`):
   - Strictly monotonic, never-reused `InodeId`s; wall-clock timestamps preserving client `SETATTR` mtimes (B16).
   - `read()` snapshots `Immutable(BlobId)` or `Arc<Backing>` without mutating inode state (eliminates B01/B03/B04).
   - `with_dirty_file()` acquires per-inode `write_lock` outside `StateLock` (B02/B09); small dirty files (≤256 KiB) stay in RAM (`DirtyStore::Mem`) with zero APFS syscalls and spill transparently to APFS >256 KiB; `truncate(0)` skips upstream fetch completely.
   - View lifecycle: `project_view` (atomic manifest pre-validation, B30), `stage_file`/`stage_symlink`/`stage_dir` (for Bazel ROS `StageArtifacts`), `stat_path` (for `BatchStat`), `immutable_blob_id` (O(1) `devfs.sha256` xattr), `freeze_view` (`MutationGuard` drain, B05/B06), `harvest_view` (quiescent `All | Declared`, B11/B31/B33/B36), `drop_view` (`Retired` + `Arc` reclamation, B08).
   - Stable non-reused directory cookies (`by_cookie`, B20); cross-view `rename` returns `EXDEV` (B25); ancestor cycle returns `EINVAL` (B26); hardlinks unsupported (`ENOTSUP`, B29).

### Outside TCB
- **`src/ros/`**: Bazel 9.3.3 `BazelOutputService` gRPC server + TLS REv2 `ByteStream.Read` fetcher (untrusted — gated by `CasStore::put_verified`).
- **`ffi/` (`devfs-ffi`)**: Quarantined C-ABI static library bridging `devfs` to Swift (keeping `devfs` `#![forbid(unsafe_code)]`).
- **`fskit/`**: Native macOS 27.0+ FSKit V3 Swift `DevFSApp.app` + `DevFSExtension.appex`.

---

## 3. Locked Invariants
- **L1 (Content Integrity)**: Every blob served from `CasStore` satisfies `SHA256(bytes) == blob.sha256 && bytes.len() == blob.size`; zero writable aliases.
- **L2 (Namespace Well-Formedness)**: Rooted acyclic tree; valid names; consistent `parent` & `nlink`; `EXDEV` cross-view; `EINVAL` cycles; stable `readdir` cookies.
- **L3 (CoW & Concurrency Linearizability)**: Serialized first-writes; zero-fetch `truncate(0)`; reads never resurrect mutated state; `drop_view` reclaims backings after active I/O completes.
- **L4 (Quiescent Harvest & ROS Soundness)**: `harvest_view` requires `Frozen`; sparse holes hash full logical stream; `StageArtifacts` & `BatchStat` fetch 0 bytes; `devfs.sha256` xattr serves verified digests in O(1).
