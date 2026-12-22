use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use sha2::{Digest, Sha256};

use crate::tcb::core::FsError;

pub const MAX_FILE_SIZE: u64 = 16 * 1024 * 1024 * 1024; // 16 GiB logical cap (B36)
const GIB: u64 = 1024 * 1024 * 1024;
pub const DEFAULT_MAX_CAS_BYTES: u64 = 25 * GIB;

fn cap_bytes(gib: u64) -> Option<u64> {
    (1..=1024).contains(&gib).then(|| gib * GIB)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobId {
    pub sha256: [u8; 32],
    pub size: u64,
}

impl BlobId {
    pub fn from_bytes(data: &[u8]) -> Self {
        Self {
            sha256: Sha256::digest(data).into(),
            size: data.len() as u64,
        }
    }

    pub fn hex(&self) -> String {
        use std::fmt::Write as _;
        let mut s = String::with_capacity(64);
        for b in self.sha256 {
            let _ = write!(&mut s, "{b:02x}");
        }
        s
    }
}

impl fmt::Debug for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BlobId({}..:{})", &self.hex()[..12], self.size)
    }
}

impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.hex(), self.size)
    }
}

pub trait Fetcher: Send + Sync {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError>;
}

pub struct NoopFetcher;
impl Fetcher for NoopFetcher {
    fn fetch(&self, _blob: BlobId) -> Result<Vec<u8>, FsError> {
        Err(FsError::NotFound)
    }
}

/// Optional out-of-TCB local CAS candidate stager (e.g., host-side APFS `clonefile()` from Bazel
/// `--disk_cache/cas/` into `cas/tmp/<name>`). NEVER writes into `blobs/`; `CasStore` remains the
/// sole publisher and SHA-256-verifies every candidate before atomic publish (B32/B34/F1/F6).
pub trait LocalCasPromoter: Send + Sync {
    fn stage_candidate(&self, blob: BlobId) -> Option<String>;
}

/// Callback returning all `BlobId`s currently pinned by live mounted filesystem views.
/// `CasStore::gc_locked` skips pinned blobs so LRU eviction never breaks active outputs
/// (essential when running without an upstream remote cache).
pub type PinnedBlobsProvider = Arc<dyn Fn() -> HashSet<BlobId> + Send + Sync>;

const FD_CACHE_CAP: usize = 16; // Bounded read-only CAS FD cache (B37: never leaks FDs).

struct FdCache {
    order: VecDeque<BlobId>,
    map: HashMap<BlobId, Arc<File>>,
}

pub struct CasStore {
    blobs_dir: PathBuf,
    tmp_dir: PathBuf,
    dirty_dir: PathBuf,
    tmp_seq: AtomicU64,
    hash_ops: AtomicU64,
    cap_path: PathBuf,
    cap_from_env: bool,
    max_disk_bytes: AtomicU64,
    approx_disk_bytes: AtomicU64,
    publishes: AtomicU64,
    access_seq: AtomicU64,
    evicted_blobs: AtomicU64,
    evicted_bytes: AtomicU64,
    disk_cache_hits: AtomicU64,
    disk_cache_bytes: AtomicU64,
    /// Optional Bazel `--disk_cache` roots (`<dir>/cas/<hex[0..2]>/<hex>`) checked before remote fetch.
    local_disk_caches: RwLock<Vec<PathBuf>>,
    /// Optional out-of-process / APFS `clonefile` candidate stager for sandboxed extensions.
    local_promoter: RwLock<Option<Arc<dyn LocalCasPromoter>>>,
    /// Optional provider of blobs currently referenced by active mounted views (never evicted by GC).
    pinned_provider: RwLock<Option<PinnedBlobsProvider>>,
    /// Blobs verified in this session (B34: never trust pre-existing disk paths without check).
    verified: RwLock<HashSet<BlobId>>,
    /// In-memory LRU access ticks per hex digest (avoids APFS noatime blind spots).
    last_access: RwLock<HashMap<String, u64>>,
    /// Bounded read-only FD cache for immutable CAS blobs to avoid repeated open/close on sequential reads.
    fd_cache: Mutex<FdCache>,
    /// Serializes canonical blob publication, slow-path disk verification, corrupt removal, and
    /// GC scan/reconciliation (F1/F6/B34). Never held by warm local reads (`read_slice_local_into`).
    publish_lock: Mutex<()>,
    gc_lock: Mutex<()>,
}

impl CasStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, FsError> {
        let env_cap = std::env::var("BAZELFS_CAS_MAX_BYTES").ok()
            .and_then(|s| s.parse::<u64>().ok()).filter(|&v| v > 0);
        Self::open_with_override(root.as_ref(), env_cap)
    }

    /// Opens a `CasStore` handle with automatic GC disabled (`max_disk_bytes = u64::MAX`),
    /// used by secondary processes (e.g., host-side experimental local REAPI) so the mounted
    /// FSKit extension remains the single view-pinned GC authority for `blobs/`.
    pub fn open_without_auto_gc(root: impl AsRef<Path>) -> Result<Self, FsError> {
        Self::open_with_override(root.as_ref(), Some(u64::MAX))
    }

    pub(crate) fn open_with_override(root: &Path, env_cap: Option<u64>) -> Result<Self, FsError> {
        let (blobs_dir, tmp_dir, dirty_dir) =
            (root.join("blobs"), root.join("tmp"), root.join("dirty"));
        for d in [&blobs_dir, &tmp_dir, &dirty_dir] {
            fs::create_dir_all(d).map_err(io_err)?;
        }
        // NOTE: Do NOT sweep `dirty/` or `tmp/` in generic `CasStore::open()` — secondary processes
        // (tests, CLI tools, verifiers) opening a live mount's CAS would otherwise unlink active
        // extension dirty backing files! Mount owners explicitly call `sweep_orphaned_scratch`.
        let initial_bytes = scan_blobs_bytes(&blobs_dir);
        let cap_path = root.join("cas-cap-gib");
        let max_bytes = env_cap.or_else(|| {
            let saved = fs::read_to_string(&cap_path).ok()?;
            cap_bytes(saved.trim().parse().ok()?)
        }).unwrap_or(DEFAULT_MAX_CAS_BYTES);
        let store = Self {
            blobs_dir,
            tmp_dir,
            dirty_dir,
            tmp_seq: AtomicU64::new(1),
            hash_ops: AtomicU64::new(0),
            cap_path,
            cap_from_env: env_cap.is_some(),
            max_disk_bytes: AtomicU64::new(max_bytes),
            approx_disk_bytes: AtomicU64::new(initial_bytes),
            publishes: AtomicU64::new(0),
            access_seq: AtomicU64::new(1),
            evicted_blobs: AtomicU64::new(0),
            evicted_bytes: AtomicU64::new(0),
            disk_cache_hits: AtomicU64::new(0),
            disk_cache_bytes: AtomicU64::new(0),
            local_disk_caches: RwLock::new(Vec::new()),
            local_promoter: RwLock::new(None),
            pinned_provider: RwLock::new(None),
            verified: RwLock::new(HashSet::new()),
            last_access: RwLock::new(HashMap::new()),
            fd_cache: Mutex::new(FdCache {
                order: VecDeque::with_capacity(FD_CACHE_CAP),
                map: HashMap::with_capacity(FD_CACHE_CAP),
            }),
            publish_lock: Mutex::new(()),
            gc_lock: Mutex::new(()),
        };
        if initial_bytes > max_bytes {
            store.gc_to_max_bytes(max_bytes);
        }
        Ok(store)
    }

    pub fn with_max_bytes(self, max_bytes: u64) -> Self {
        self.max_disk_bytes.store(max_bytes, Ordering::Relaxed);
        if self.approx_disk_bytes.load(Ordering::Relaxed) > max_bytes {
            self.gc_to_max_bytes(max_bytes);
        }
        self
    }

    /// Serialize persistence, publication and collection with other cap changes and GC.
    /// No filesystem view lock is held while scanning the disk.
    pub(crate) fn set_cap_gib(&self, gib: u64) -> Result<(), FsError> {
        let bytes = cap_bytes(gib).ok_or(FsError::InvalidInput)?;
        if self.cap_from_env { return Err(FsError::PermissionDenied); }
        let _guard = self.gc_lock.lock().unwrap();
        let (tmp, mut file) = self.create_unique_tmp()?;
        let saved = writeln!(file, "{gib}").and_then(|_| file.sync_all());
        drop(file);
        if let Err(err) = saved.and_then(|_| fs::rename(&tmp, &self.cap_path)) {
            let _ = fs::remove_file(tmp);
            return Err(io_err(err));
        }
        let previous = self.max_disk_bytes.swap(bytes, Ordering::Relaxed);
        if bytes < previous || self.approx_disk_bytes.load(Ordering::Relaxed) > bytes {
            self.gc_locked(bytes);
        }
        Ok(())
    }

    pub(crate) fn run_gc(&self) -> (u64, u64) {
        let _guard = self.gc_lock.lock().unwrap();
        self.gc_locked(self.max_disk_bytes())
    }

    pub fn evicted_stats(&self) -> (u64, u64) {
        (self.evicted_blobs.load(Ordering::Relaxed), self.evicted_bytes.load(Ordering::Relaxed))
    }

    pub fn disk_cache_stats(&self) -> (u64, u64) {
        (self.disk_cache_hits.load(Ordering::Relaxed), self.disk_cache_bytes.load(Ordering::Relaxed))
    }

    /// Configures Bazel `--disk_cache` roots (`<dir>/cas/<hex[0..2]>/<hex>`) checked before remote fetch.
    pub fn set_local_disk_caches(&self, dirs: Vec<PathBuf>) {
        *self.local_disk_caches.write().unwrap() = dirs;
    }

    /// Installs an optional out-of-TCB local promoter (e.g., unsandboxed host APFS `clonefile()`).
    pub fn set_local_promoter(&self, promoter: Option<Arc<dyn LocalCasPromoter>>) {
        *self.local_promoter.write().unwrap() = promoter;
    }

    /// Installs a live-view blob-pinning provider so GC never evicts blobs referenced by active views.
    pub fn set_pinned_blobs_provider(&self, provider: Option<PinnedBlobsProvider>) {
        *self.pinned_provider.write().unwrap() = provider;
    }

    pub fn max_disk_bytes(&self) -> u64 {
        self.max_disk_bytes.load(Ordering::Relaxed)
    }

    pub fn approx_disk_bytes(&self) -> u64 {
        self.approx_disk_bytes.load(Ordering::Relaxed)
    }

    fn touch_lru(&self, hex: &str) {
        let tick = self.access_seq.fetch_add(1, Ordering::Relaxed);
        self.last_access.write().unwrap().insert(hex.to_string(), tick);
    }

    /// Evicts oldest unused CAS blobs on disk until total size <= 85% of `max_bytes`.
    /// Removes from `verified` + `fd_cache` BEFORE unlinking so concurrent readers stay safe
    /// and future readers seamlessly re-fetch & SHA-256-verify from upstream CAS.
    pub fn gc_to_max_bytes(&self, max_bytes: u64) -> (u64, u64) {
        let Ok(_g) = self.gc_lock.try_lock() else { return (0, 0); };
        self.gc_locked(max_bytes)
    }

    fn gc_locked(&self, max_bytes: u64) -> (u64, u64) {
        // F6/B34: Serialize GC scan + eviction + accounting with `publish_lock` (never holding
        // `last_access` during APFS enumeration, preserving C28 and keeping warm local reads lock-free).
        let _pub_g = self.publish_lock.lock().unwrap();
        let Ok(shards) = fs::read_dir(&self.blobs_dir) else { return (0, 0); };
        let mut disk_entries: Vec<(u64, String, PathBuf, u64)> = Vec::new();
        let mut total = 0u64;
        for shard in shards.flatten() {
            if let Ok(files) = fs::read_dir(shard.path()) {
                for e in files.flatten() {
                    if let Ok(meta) = e.metadata() {
                        if !meta.is_file() { continue; }
                        let sz = meta.len();
                        total = total.saturating_add(sz);
                        let hex = e.file_name().to_string_lossy().into_owned();
                        let mtime = meta.modified().ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| d.as_secs())
                            .unwrap_or(0);
                        disk_entries.push((mtime, hex, e.path(), sz));
                    }
                }
            }
        }
        let mut entries: Vec<(u64, u64, String, PathBuf, u64)> = {
            let lru = self.last_access.read().unwrap();
            disk_entries.into_iter().map(|(mtime, hex, path, sz)| {
                let tick = lru.get(&hex).copied().unwrap_or(0);
                (tick, mtime, hex, path, sz)
            }).collect()
        };
        self.approx_disk_bytes.store(total, Ordering::Relaxed);
        if total <= max_bytes { return (0, 0); }
        let target = (max_bytes / 100).saturating_mul(85);
        // Evict never-touched-this-session (tick == 0) oldest mtime first, then lowest LRU tick.
        // Never evict blobs pinned by live mounted views so active builds/runs stay intact.
        let pinned = self
            .pinned_provider
            .read()
            .unwrap()
            .as_ref()
            .map(|f| f())
            .unwrap_or_default();
        entries.sort_by_key(|(tick, mtime, _, _, _)| (*tick, *mtime));
        let (mut evicted_n, mut freed_b) = (0u64, 0u64);
        for (_, _, hex, path, sz) in entries {
            if total <= target { break; }
            let parsed_bid = parse_blob_id(&hex, sz);
            if let Some(bid) = parsed_bid
                && pinned.contains(&bid)
            {
                continue;
            }
            if let Some(bid) = parsed_bid {
                self.verified.write().unwrap().remove(&bid);
                let mut fdc = self.fd_cache.lock().unwrap();
                if fdc.map.remove(&bid).is_some() {
                    fdc.order.retain(|b| b != &bid);
                }
            }
            self.last_access.write().unwrap().remove(&hex);
            if fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(sz);
                evicted_n += 1;
                freed_b = freed_b.saturating_add(sz);
            }
        }
        self.approx_disk_bytes.store(total, Ordering::Relaxed);
        self.evicted_blobs.fetch_add(evicted_n, Ordering::Relaxed);
        self.evicted_bytes.fetch_add(freed_b, Ordering::Relaxed);
        (evicted_n, freed_b)
    }

    pub fn dirty_dir(&self) -> &Path {
        &self.dirty_dir
    }

    /// Removes orphaned `d_<pid>_*` / `t_<pid>_*` scratch files whose owning PID is confirmed dead.
    /// Must only be invoked by the mount owner (never generic `CasStore::open()`), and never
    /// touches files belonging to the current process, live PIDs, or unparseable names.
    pub fn sweep_orphaned_scratch(&self, is_pid_alive: impl Fn(u32) -> bool) -> usize {
        let my_pid = std::process::id();
        let mut removed = 0usize;
        for dir in [&self.dirty_dir, &self.tmp_dir] {
            if let Ok(entries) = fs::read_dir(dir) {
                for e in entries.flatten() {
                    let name = e.file_name();
                    let s = name.to_string_lossy();
                    let Some(owner_pid) = s.split('_').nth(1).and_then(|p| p.parse::<u32>().ok()) else {
                        continue;
                    };
                    if owner_pid == my_pid || is_pid_alive(owner_pid) {
                        continue;
                    }
                    if fs::remove_file(e.path()).is_ok() {
                        removed += 1;
                    }
                }
            }
        }
        removed
    }

    /// Exclusive mount-owner startup sweep: removes ALL prior-extension `d_<pid>_*` files in
    /// `dirty/` and `t_<pid>_*` files in `tmp/` where `pid != current_pid`, without relying on
    /// `kill(pid, 0)`. Avoids both macOS App Sandbox `EPERM` false-alives and OS PID recycling
    /// leaks while strictly preserving current-process files and host-proxy `dc_<pid>_*` entries.
    pub fn sweep_prior_mount_scratch(&self) -> usize {
        let my_pid = std::process::id();
        let mut removed = 0usize;
        for (dir, prefix) in [(&self.dirty_dir, "d_"), (&self.tmp_dir, "t_")] {
            if let Ok(entries) = fs::read_dir(dir) {
                for e in entries.flatten() {
                    let name = e.file_name();
                    let s = name.to_string_lossy();
                    let Some(rest) = s.strip_prefix(prefix) else {
                        continue;
                    };
                    let Some(owner_pid) = rest.split('_').next().and_then(|p| p.parse::<u32>().ok()) else {
                        continue;
                    };
                    if owner_pid == my_pid {
                        continue;
                    }
                    if fs::remove_file(e.path()).is_ok() {
                        removed += 1;
                    }
                }
            }
        }
        removed
    }

    pub fn hash_ops(&self) -> u64 {
        self.hash_ops.load(Ordering::SeqCst)
    }

    pub fn blob_path(&self, blob: BlobId) -> PathBuf {
        let hex = blob.hex();
        self.blobs_dir.join(&hex[0..2]).join(hex)
    }

    pub fn put_bytes(&self, data: &[u8]) -> Result<BlobId, FsError> {
        if (data.len() as u64) > MAX_FILE_SIZE {
            return Err(FsError::InvalidInput);
        }
        self.hash_ops.fetch_add(1, Ordering::SeqCst);
        let id = BlobId::from_bytes(data);
        self.write_and_publish(id, data)?;
        Ok(id)
    }

    pub fn put_verified(&self, expected: BlobId, data: &[u8]) -> Result<(), FsError> {
        // B32: Verify BOTH declared size and SHA-256 digest before accepting untrusted bytes.
        if (data.len() as u64) != expected.size || expected.size > MAX_FILE_SIZE {
            return Err(FsError::IntegrityMismatch);
        }
        self.hash_ops.fetch_add(1, Ordering::SeqCst);
        if BlobId::from_bytes(data) != expected {
            return Err(FsError::IntegrityMismatch);
        }
        self.write_and_publish(expected, data)
    }

    pub fn put_reader(&self, reader: &mut dyn Read) -> Result<BlobId, FsError> {
        let (tmp_path, id) = self.stream_to_tmp(reader, None)?;
        self.publish_closed_tmp(&tmp_path, id)?;
        Ok(id)
    }

    /// Single shared streaming-hash-to-temp implementation used by `put_reader` and direct local
    /// `--disk_cache` hydration. Rejects oversized or mismatched streams and unlinks `tmp_path`.
    fn stream_to_tmp(
        &self,
        reader: &mut dyn Read,
        expected: Option<BlobId>,
    ) -> Result<(PathBuf, BlobId), FsError> {
        let size_limit = expected.map(|e| e.size.min(MAX_FILE_SIZE)).unwrap_or(MAX_FILE_SIZE);
        self.hash_ops.fetch_add(1, Ordering::SeqCst);
        let (tmp_path, mut tmp_file) = self.create_unique_tmp()?;
        let mut hasher = Sha256::new();
        let mut total = 0u64;
        let mut buf = [0u8; 65536];
        let res = loop {
            match reader.read(&mut buf) {
                Ok(0) => break tmp_file.sync_data().map_err(io_err),
                Ok(n) => {
                    total = match total.checked_add(n as u64) {
                        Some(v) if v <= size_limit => v,
                        _ => {
                            break Err(if expected.is_some() {
                                FsError::IntegrityMismatch
                            } else {
                                FsError::InvalidInput
                            });
                        }
                    };
                    hasher.update(&buf[..n]);
                    if let Err(e) = tmp_file.write_all(&buf[..n]) {
                        break Err(io_err(e));
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => break Err(io_err(e)),
            }
        };
        drop(tmp_file); // B33: close all writable descriptors before publish
        if let Err(e) = res {
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }
        let id = BlobId {
            sha256: hasher.finalize().into(),
            size: total,
        };
        if let Some(exp) = expected
            && id != exp
        {
            let _ = fs::remove_file(&tmp_path);
            return Err(FsError::IntegrityMismatch);
        }
        Ok((tmp_path, id))
    }

    /// O(1) count of blobs currently verified in memory.
    pub fn verified_count(&self) -> usize {
        self.verified.read().unwrap().len()
    }

    /// O(1) lock-only check whether `blob` is already verified in local CAS (no disk/network I/O).
    pub fn is_verified_in_mem(&self, blob: BlobId) -> bool {
        self.verified.read().unwrap().contains(&blob)
    }

    pub fn contains_verified(&self, blob: BlobId) -> Result<bool, FsError> {
        if self.verified.read().unwrap().contains(&blob) {
            return Ok(true);
        }
        // F1/B34: Serialize slow-path disk verification + corrupt removal + `verified` insert with
        // `publish_lock` so a reader can never unlink a freshly published blob or reinsert an evicted one.
        let _pub_g = self.publish_lock.lock().unwrap();
        self.contains_verified_locked(blob)
    }

    fn contains_verified_locked(&self, blob: BlobId) -> Result<bool, FsError> {
        if self.verified.read().unwrap().contains(&blob) {
            return Ok(true);
        }
        let path = self.blob_path(blob);
        let Ok(mut f) = File::open(&path) else {
            return Ok(false);
        };
        let actual_len = f.metadata().map_err(io_err)?.len();
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 65536];
        loop {
            let n = f.read(&mut buf).map_err(io_err)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        if <[u8; 32]>::from(hasher.finalize()) != blob.sha256 {
            // Genuine on-disk content corruption (digest does not match canonical filename).
            let _ = fs::remove_file(&path);
            return Ok(false);
        }
        if actual_len != blob.size {
            // File matches its canonical SHA-256 filename; caller supplied wrong declared size.
            // Preserve the valid canonical blob on disk and report mismatch as absent.
            return Ok(false);
        }
        self.verified.write().unwrap().insert(blob);
        Ok(true)
    }

    fn read_exact_at(f: &File, offset: u64, dst: &mut [u8]) -> Result<usize, FsError> {
        let mut done = 0usize;
        while done < dst.len() {
            let n = f.read_at(&mut dst[done..], offset + done as u64).map_err(io_err)?;
            if n == 0 {
                return Err(FsError::IntegrityMismatch);
            }
            done += n;
        }
        Ok(done)
    }

    /// Structurally network-free local-only direct read into `dst` (D24/M3): takes NO `Fetcher`,
    /// never hashes unverified disk files, and never writes past `(blob.size - offset).min(dst.len())`.
    pub fn read_slice_local_into(
        &self,
        blob: BlobId,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<usize, FsError> {
        if offset >= blob.size || dst.is_empty() {
            return Ok(0);
        }
        if !self.is_verified_in_mem(blob) {
            return Err(FsError::WouldBlock);
        }
        let avail = (blob.size - offset).min(dst.len() as u64) as usize;
        let f = match self.open_cached_blob(blob) {
            Ok(f) => f,
            Err(FsError::NotFound) => {
                self.verified.write().unwrap().remove(&blob);
                return Err(FsError::WouldBlock);
            }
            Err(e) => return Err(e),
        };
        self.touch_lru(&blob.hex());
        Self::read_exact_at(&f, offset, &mut dst[..avail])
    }

    pub fn read_slice_local_only(
        &self,
        blob: BlobId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsError> {
        if offset >= blob.size || len == 0 {
            return Ok(Vec::new());
        }
        let avail = (blob.size - offset).min(len as u64) as usize;
        let mut out = vec![0u8; avail];
        let n = self.read_slice_local_into(blob, offset, &mut out)?;
        out.truncate(n);
        Ok(out)
    }

    /// Attempts to hydrate `blob` from a local Bazel `--disk_cache/cas/` store BEFORE remote fetch.
    /// Single-publisher invariant (F1/F6/B32/B34): out-of-TCB stagers write ONLY into `tmp_dir`;
    /// `CasStore` verifies exact size + SHA-256 on the closed candidate and publishes through
    /// `publish_closed_tmp`, unlinking any rejected candidate.
    pub fn try_hydrate_from_local_disk_cache(&self, blob: BlobId) -> Result<bool, FsError> {
        if blob.size > MAX_FILE_SIZE {
            return Ok(false);
        }
        // 1. Out-of-TCB local candidate stager (e.g., unsandboxed host APFS `clonefile()` into `tmp/`).
        let promoter = self.local_promoter.read().unwrap().clone();
        if let Some(p) = promoter
            && let Some(tmp_name) = p.stage_candidate(blob)
            && is_safe_tmp_name(&tmp_name)
        {
            let raw_cand = self.tmp_dir.join(&tmp_name);
            // F1: Validate regular file (rejecting symlinks without following them) and immediately
            // claim ownership out of `dc_<host_pid>_*` into private `t_<my_pid>_*` BEFORE hashing
            // so the host's periodic sweeper can never unlink an actively verifying candidate!
            let is_reg = fs::symlink_metadata(&raw_cand)
                .is_ok_and(|m| m.is_file() && m.len() == blob.size);
            if !is_reg {
                let _ = fs::remove_file(&raw_cand);
            } else if let Some(claimed) = self.claim_candidate(&raw_cand) {
                if self.verify_closed_file(&claimed, blob) {
                    self.publish_closed_tmp(&claimed, blob)?;
                    self.disk_cache_hits.fetch_add(1, Ordering::Relaxed);
                    self.disk_cache_bytes.fetch_add(blob.size, Ordering::Relaxed);
                    return Ok(true);
                }
                let _ = fs::remove_file(&claimed);
            } else {
                let _ = fs::remove_file(&raw_cand);
            }
        }

        // 2. Directly readable `--disk_cache` roots (non-sandboxed / tests / shared volume).
        let dirs = self.local_disk_caches.read().unwrap().clone();
        if dirs.is_empty() {
            return Ok(false);
        }
        let hex = blob.hex();
        let shard = &hex[0..2];
        for root in dirs {
            let candidate = root.join("cas").join(shard).join(&hex);
            let Ok(meta) = fs::metadata(&candidate) else { continue; };
            if !meta.is_file() || meta.len() != blob.size {
                continue;
            }
            let Ok(mut f) = File::open(&candidate) else { continue; };
            if let Ok((tmp_path, _)) = self.stream_to_tmp(&mut f, Some(blob)) {
                self.publish_closed_tmp(&tmp_path, blob)?;
                self.disk_cache_hits.fetch_add(1, Ordering::Relaxed);
                self.disk_cache_bytes.fetch_add(blob.size, Ordering::Relaxed);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn verify_closed_file(&self, path: &Path, expected: BlobId) -> bool {
        let Ok(meta) = fs::symlink_metadata(path) else { return false; };
        if !meta.is_file() || meta.len() != expected.size {
            return false;
        }
        let Ok(mut f) = File::open(path) else { return false; };
        self.hash_ops.fetch_add(1, Ordering::SeqCst);
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 65536];
        let mut total = 0u64;
        loop {
            match f.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    total = total.saturating_add(n as u64);
                    if total > expected.size {
                        return false;
                    }
                    hasher.update(&buf[..n]);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        total == expected.size && <[u8; 32]>::from(hasher.finalize()) == expected.sha256
    }

    /// Direct verified read into `dst` (M3/E25-E26): whole-blob verification on fetch + eviction retry.
    pub fn read_slice_into(
        &self,
        blob: BlobId,
        offset: u64,
        dst: &mut [u8],
        fetcher: &dyn Fetcher,
    ) -> Result<usize, FsError> {
        Ok(self.read_slice_into_with_source(blob, offset, dst, fetcher)?.0)
    }

    /// Like `read_slice_into`, also returning `used_remote` (`true` iff the remote `Fetcher` ran)
    /// so callers attribute local/disk-cache vs remote hits per read without global counter races.
    pub fn read_slice_into_with_source(
        &self,
        blob: BlobId,
        offset: u64,
        dst: &mut [u8],
        fetcher: &dyn Fetcher,
    ) -> Result<(usize, bool), FsError> {
        // D25/E25: Short-circuit zero-length and EOF reads BEFORE disk/network hydration!
        if offset >= blob.size || dst.is_empty() {
            return Ok((0, false));
        }
        let mut used_remote = false;
        for attempt in 0..2 {
            if !self.contains_verified(blob)? && !self.try_hydrate_from_local_disk_cache(blob)? {
                let fetched = fetcher.fetch(blob)?;
                self.put_verified(blob, &fetched)?;
                used_remote = true;
            }
            let avail = (blob.size - offset).min(dst.len() as u64) as usize;
            let f = match self.open_cached_blob(blob) {
                Ok(f) => f,
                Err(FsError::NotFound) if attempt == 0 => {
                    self.verified.write().unwrap().remove(&blob);
                    continue;
                }
                Err(e) => return Err(e),
            };
            self.touch_lru(&blob.hex());
            let n = Self::read_exact_at(&f, offset, &mut dst[..avail])?;
            return Ok((n, used_remote));
        }
        Err(FsError::NotFound)
    }

    pub fn read_slice(
        &self,
        blob: BlobId,
        offset: u64,
        len: usize,
        fetcher: &dyn Fetcher,
    ) -> Result<Vec<u8>, FsError> {
        if offset >= blob.size || len == 0 {
            return Ok(Vec::new());
        }
        let avail = (blob.size - offset).min(len as u64) as usize;
        let mut out = vec![0u8; avail];
        let n = self.read_slice_into(blob, offset, &mut out, fetcher)?;
        out.truncate(n);
        Ok(out)
    }

    fn open_cached_blob(&self, blob: BlobId) -> Result<Arc<File>, FsError> {
        if let Some(f) = self.fd_cache.lock().unwrap().map.get(&blob) {
            return Ok(Arc::clone(f));
        }
        let opened = Arc::new(File::open(self.blob_path(blob)).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound { FsError::NotFound } else { io_err(e) }
        })?);
        let mut cache = self.fd_cache.lock().unwrap();
        if !cache.map.contains_key(&blob) {
            if cache.order.len() >= FD_CACHE_CAP
                && let Some(evict) = cache.order.pop_front()
            {
                cache.map.remove(&evict);
            }
            cache.order.push_back(blob);
            cache.map.insert(blob, Arc::clone(&opened));
        }
        Ok(opened)
    }

    fn write_and_publish(&self, id: BlobId, data: &[u8]) -> Result<(), FsError> {
        if self.contains_verified(id)? {
            return Ok(());
        }
        let (tmp_path, mut tmp_file) = self.create_unique_tmp()?;
        let res = tmp_file.write_all(data).and_then(|()| tmp_file.sync_data());
        drop(tmp_file); // B33: zero writable aliases
        if let Err(e) = res {
            let _ = fs::remove_file(&tmp_path);
            return Err(io_err(e));
        }
        self.publish_closed_tmp(&tmp_path, id)
    }

    fn create_unique_tmp(&self) -> Result<(PathBuf, File), FsError> {
        // B35: O_CREAT | O_EXCL with collision retry in private tmp dir.
        let pid = std::process::id();
        for _ in 0..128 {
            let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
            let path = self.tmp_dir.join(format!("t_{pid}_{seq}"));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(f) => return Ok((path, f)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(io_err(e)),
            }
        }
        Err(FsError::Io("failed to allocate unique temp file".into()))
    }

    /// Claims a host-staged `tmp/dc_<host_pid>_*` candidate into private `tmp/t_<my_pid>_*`
    /// ownership BEFORE verification so periodic host sweeps can never unlink active handoffs (F1).
    fn claim_candidate(&self, raw_cand: &Path) -> Option<PathBuf> {
        let pid = std::process::id();
        for _ in 0..128 {
            let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
            let dst = self.tmp_dir.join(format!("t_{pid}_{seq}"));
            match fs::hard_link(raw_cand, &dst) {
                Ok(()) => {
                    let _ = fs::remove_file(raw_cand);
                    return Some(dst);
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(_) => return None,
            }
        }
        None
    }

    fn publish_closed_tmp(&self, tmp_path: &Path, id: BlobId) -> Result<(), FsError> {
        // F1: RAII guard ensures `tmp_path` is always unlinked on any early error path.
        struct TmpCleanup<'a> {
            path: &'a Path,
            armed: bool,
        }
        impl Drop for TmpCleanup<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let _ = fs::remove_file(self.path);
                }
            }
        }
        let mut cleanup = TmpCleanup { path: tmp_path, armed: true };
        let dst = self.blob_path(id);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).map_err(io_err)?;
        }
        let _ = fs::set_permissions(tmp_path, fs::Permissions::from_mode(0o444));
        let newly_published_approx = {
            let _pub_g = self.publish_lock.lock().unwrap();
            if dst.exists() && self.contains_verified_locked(id)? {
                None
            } else {
                fs::rename(tmp_path, &dst).map_err(io_err)?;
                cleanup.armed = false;
                self.verified.write().unwrap().insert(id);
                // F6: Account published bytes under `publish_lock` so concurrent GC scan/store
                // can never double-count or overwrite this publication.
                Some(self.approx_disk_bytes.fetch_add(id.size, Ordering::Relaxed) + id.size)
            }
        };
        drop(cleanup);
        self.touch_lru(&id.hex());
        if let Some(approx) = newly_published_approx {
            let max_b = self.max_disk_bytes.load(Ordering::Relaxed);
            let trigger_gc = max_b > 0
                && approx > max_b
                && (approx >= max_b.saturating_add(max_b / 4)
                    || self.publishes.fetch_add(1, Ordering::Relaxed).is_multiple_of(16));
            if trigger_gc
                && let Ok(_guard) = self.gc_lock.try_lock()
            {
                // A live cap change may have completed since the initial threshold check.
                self.gc_locked(self.max_disk_bytes());
            }
        }
        Ok(())
    }
}

fn is_safe_tmp_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name != "."
        && name != ".."
        && !name.contains("..")
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn scan_blobs_bytes(blobs_dir: &Path) -> u64 {
    let Ok(shards) = fs::read_dir(blobs_dir) else { return 0; };
    let mut total = 0u64;
    for shard in shards.flatten() {
        if let Ok(files) = fs::read_dir(shard.path()) {
            for e in files.flatten() {
                if let Ok(m) = e.metadata()
                    && m.is_file()
                {
                    total = total.saturating_add(m.len());
                }
            }
        }
    }
    total
}

fn parse_blob_id(hex: &str, size: u64) -> Option<BlobId> {
    if hex.len() != 64 { return None; }
    let mut sha256 = [0u8; 32];
    for (i, slot) in sha256.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(BlobId { sha256, size })
}

pub(crate) fn io_err(e: io::Error) -> FsError {
    FsError::Io(e.to_string())
}

#[cfg(test)]
mod cap_tests {
    use super::*;

    #[test]
    fn default_persisted_cap_and_environment_precedence() {
        let root = std::env::temp_dir().join(format!("bazelfs-cap-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let open = |env| CasStore::open_with_override(&root, env).unwrap();
        let cas = open(None);
        assert_eq!(cas.max_disk_bytes(), 25 * GIB);
        cas.set_cap_gib(1024).unwrap();
        assert_eq!(open(None).max_disk_bytes(), 1024 * GIB);
        let overridden = open(Some(123456));
        assert_eq!(overridden.max_disk_bytes(), 123456);
        assert_eq!(overridden.set_cap_gib(10), Err(FsError::PermissionDenied));
        assert_eq!(open(None).max_disk_bytes(), 1024 * GIB);
        for invalid in ["0", "1025", "broken"] {
            fs::write(&cas.cap_path, invalid).unwrap();
            assert_eq!(open(None).max_disk_bytes(), 25 * GIB);
        }
        // A failed atomic rename must leave the live cap untouched.
        fs::remove_file(&cas.cap_path).unwrap();
        fs::create_dir(&cas.cap_path).unwrap();
        assert!(cas.set_cap_gib(25).is_err());
        assert_eq!(cas.max_disk_bytes(), 1024 * GIB);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn sweep_prior_mount_scratch_reclaims_reused_pids_and_keeps_host_candidates() {
        let root = std::env::temp_dir().join(format!("bazelfs-prior-sweep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir(&root).unwrap();
        let cas = CasStore::open_without_auto_gc(&root).unwrap();
        let my_pid = std::process::id();
        let other_pid = if my_pid == 1 { 2 } else { 1 }; // PID 1 is always alive (PID-reuse / EPERM case)

        let stale_dirty = cas.dirty_dir().join(format!("d_{other_pid}_1"));
        let own_dirty = cas.dirty_dir().join(format!("d_{my_pid}_1"));
        let stale_tmp = root.join("tmp").join(format!("t_{other_pid}_1"));
        let own_tmp = root.join("tmp").join(format!("t_{my_pid}_1"));
        let host_dc = root.join("tmp").join(format!("dc_{other_pid}_1"));
        for p in [&stale_dirty, &own_dirty, &stale_tmp, &own_tmp, &host_dc] {
            fs::write(p, b"x").unwrap();
        }

        assert_eq!(cas.sweep_prior_mount_scratch(), 2);
        assert!(!stale_dirty.exists());
        assert!(!stale_tmp.exists());
        assert!(own_dirty.exists());
        assert!(own_tmp.exists());
        assert!(host_dc.exists());
        fs::remove_dir_all(root).unwrap();
    }
}
