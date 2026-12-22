use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::ops::Bound;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::tcb::cas::{io_err, BlobId, CasStore, Fetcher, MAX_FILE_SIZE};
pub use crate::tcb::neg::NEG_ENTRIES_CAP;
use crate::tcb::neg::{DetachedNegDir, NegTracker};

pub type InodeId = u64;
pub type ViewId = u64;

// Matches Apple FSKit's `FSItemIDRootDirectory = 2` (0 = Invalid, 1 = ParentOfRoot)
// so no root child can ever collide with FSKit's reserved special identifiers.
const ROOT_INO: InodeId = 2;
const ROOT_VIEW: ViewId = 0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsError {
    NotFound, AlreadyExists, NotDir, IsDir, NotEmpty, ReadOnly, CrossDevice,
    InvalidInput, PermissionDenied, Stale, NotSupported, WouldBlock, IntegrityMismatch,
    NameTooLong, FileTooLarge, Io(String),
}

const MAX_SYMLINK_TARGET: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeSpec { pub sec: i64, pub nsec: u32 }

impl TimeSpec {
    pub fn now() -> Self {
        let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        Self { sec: d.as_secs().min(i64::MAX as u64) as i64, nsec: d.subsec_nanos() }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileType { Dir, Reg, Symlink }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attr {
    pub ino: InodeId, pub parent_ino: InodeId, pub ftype: FileType, pub mode: u32, pub nlink: u32,
    pub uid: u32, pub gid: u32, pub size: u64,
    pub atime: TimeSpec, pub mtime: TimeSpec, pub ctime: TimeSpec, pub btime: TimeSpec, pub rev: u64,
}

#[derive(Debug, Clone, Default)]
pub struct SetAttr {
    pub mode: Option<u32>, pub size: Option<u64>,
    pub atime: Option<TimeSpec>, pub mtime: Option<TimeSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirListEntry { pub name: Vec<u8>, pub ino: InodeId, pub cookie: u64, pub attr: Attr }

/// Lightweight directory entry for names-only enumeration (`attributes == nil`),
/// avoiding full 14-field `Attr` construction and sharing `Arc<[u8]>` names (D5/D7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirNameEntry { pub name: Arc<[u8]>, pub ino: InodeId, pub ftype: FileType, pub cookie: u64 }

/// Atomic attribute snapshot returned by `rename_expected` under the single mutation lock (C26/D15-D16).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RenameAttrs {
    pub item: Attr,
    pub src_dir: Attr,
    pub dst_dir: Attr,
    pub replaced: Option<Attr>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathStat {
    File { blob: Option<BlobId>, size: u64 },
    Symlink { target: Vec<u8> },
    Dir,
}

const INLINE_DIRTY_LIMIT: u64 = 1024 * 1024; // Per-file RAM threshold (<=1 MiB); larger spills to APFS.
const MAX_TOTAL_DIRTY_MEM: u64 = 1024 * 1024 * 1024; // Default global in-RAM dirty cap (1 GiB); excess spills to APFS.

fn env_dirty_mem_limit() -> u64 {
    std::env::var("BAZELFS_DIRTY_MEM_MIB")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|mib| mib.clamp(16, 16_384) * 1024 * 1024)
        .unwrap_or(MAX_TOTAL_DIRTY_MEM)
}

fn env_neg_entries_cap() -> usize {
    std::env::var("BAZELFS_NEG_ENTRIES_CAP")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|n| n.clamp(4_096, 8_388_608))
        .unwrap_or(NEG_ENTRIES_CAP)
}

const DIRTY_FD_CACHE_CAP: usize = 16; // Bounded dirty-file FD cache (B37: never leaks FDs).

#[derive(Default)]
struct DirtyFdCache {
    order: VecDeque<PathBuf>,
    map: HashMap<PathBuf, Arc<File>>,
}

#[derive(Default)]
struct DirtyBudget {
    mem_bytes: AtomicU64,
    disk_files: AtomicU64,
    spills: AtomicU64,
    fd_cache: Mutex<DirtyFdCache>,
}

impl DirtyBudget {
    fn adjust_mem(&self, old: u64, new: u64) {
        if new >= old {
            self.mem_bytes.fetch_add(new - old, Ordering::Relaxed);
        } else {
            self.mem_bytes.fetch_sub(old - new, Ordering::Relaxed);
        }
    }
    fn mem_bytes(&self) -> u64 { self.mem_bytes.load(Ordering::Relaxed) }

    fn open_disk_rw(&self, path: &Path) -> Result<Arc<File>, FsError> {
        {
            let cache = self.fd_cache.lock().unwrap();
            if let Some(f) = cache.map.get(path) {
                return Ok(Arc::clone(f));
            }
        }
        let opened = Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .map_err(io_err)?,
        );
        let mut cache = self.fd_cache.lock().unwrap();
        if let Some(existing) = cache.map.get(path) {
            // F11: Deduplicate concurrent misses by returning the winning descriptor and dropping ours.
            return Ok(Arc::clone(existing));
        }
        if cache.order.len() >= DIRTY_FD_CACHE_CAP
            && let Some(evict) = cache.order.pop_front()
        {
            cache.map.remove(&evict);
        }
        let key = path.to_path_buf();
        cache.order.push_back(key.clone());
        cache.map.insert(key, Arc::clone(&opened));
        Ok(opened)
    }

    fn evict_fd(&self, path: &Path) {
        let mut cache = self.fd_cache.lock().unwrap();
        if cache.map.remove(path).is_some() {
            cache.order.retain(|p| p != path);
        }
    }
}

/// Private writable storage for a Dirty inode:
/// - `Mem`: zero APFS syscalls for small ephemeral files (<=1 MiB) within global cap
/// - `Disk`: on-demand APFS backing for large/sparse files or when global RAM budget is full (B08, B36, B37)
enum DirtyStore {
    Mem(Mutex<Vec<u8>>),
    Disk(PathBuf),
}

struct Backing {
    store: DirtyStore,
    budget: Arc<DirtyBudget>,
    tracked_mem: AtomicU64,
}

impl Backing {
    fn new_mem(budget: Arc<DirtyBudget>) -> Self {
        Self {
            store: DirtyStore::Mem(Mutex::new(Vec::new())),
            budget,
            tracked_mem: AtomicU64::new(0),
        }
    }

    fn new_disk(dir: &Path, id: u64, budget: Arc<DirtyBudget>) -> Result<Self, FsError> {
        let path = dir.join(format!("d_{}_{id}", std::process::id()));
        OpenOptions::new().read(true).write(true).create_new(true).open(&path).map_err(io_err)?;
        budget.disk_files.fetch_add(1, Ordering::Relaxed);
        Ok(Self {
            store: DirtyStore::Disk(path),
            budget,
            tracked_mem: AtomicU64::new(0),
        })
    }

    fn update_tracked_mem(&self, new_len: u64) {
        let old = self.tracked_mem.swap(new_len, Ordering::Relaxed);
        self.budget.adjust_mem(old, new_len);
    }

    fn write_all(&self, data: &[u8]) -> Result<(), FsError> {
        match &self.store {
            DirtyStore::Mem(v) => {
                let mut g = v.lock().unwrap();
                g.clear();
                g.extend_from_slice(data);
                self.update_tracked_mem(g.len() as u64);
                Ok(())
            }
            DirtyStore::Disk(path) => {
                let f = self.budget.open_disk_rw(path)?;
                f.set_len(0).map_err(io_err)?;
                let mut done = 0usize;
                while done < data.len() {
                    let n = f.write_at(&data[done..], done as u64).map_err(io_err)?;
                    if n == 0 { return Err(FsError::Io("short write on backing".into())); }
                    done += n;
                }
                Ok(())
            }
        }
    }

    fn pwrite(&self, offset: u64, data: &[u8]) -> Result<usize, FsError> {
        match &self.store {
            DirtyStore::Mem(v) => {
                let mut g = v.lock().unwrap();
                let off = offset as usize;
                let end = off + data.len();
                if g.len() < end { g.resize(end, 0); }
                g[off..end].copy_from_slice(data);
                self.update_tracked_mem(g.len() as u64);
                Ok(data.len())
            }
            DirtyStore::Disk(path) => {
                let f = self.budget.open_disk_rw(path)?;
                let mut done = 0usize;
                while done < data.len() {
                    let n = f.write_at(&data[done..], offset + done as u64).map_err(io_err)?;
                    if n == 0 { return Err(FsError::Io("short write on backing".into())); }
                    done += n;
                }
                Ok(done)
            }
        }
    }

    fn pread_into(&self, offset: u64, dst: &mut [u8], logical_size: u64) -> Result<usize, FsError> {
        if offset >= logical_size || dst.is_empty() { return Ok(0); }
        let want = (logical_size - offset).min(dst.len() as u64) as usize;
        let out = &mut dst[..want];
        match &self.store {
            DirtyStore::Mem(v) => {
                let g = v.lock().unwrap();
                let off = offset as usize;
                let copied = if off < g.len() {
                    let avail = (g.len() - off).min(want);
                    out[..avail].copy_from_slice(&g[off..off + avail]);
                    avail
                } else {
                    0
                };
                // Never fabricate zeros past actual backing length on a concurrent truncate shrink.
                Ok(copied)
            }
            DirtyStore::Disk(path) => {
                let f = self.budget.open_disk_rw(path)?;
                let mut done = 0usize;
                while done < want {
                    let n = f.read_at(&mut out[done..], offset + done as u64).map_err(io_err)?;
                    if n == 0 { break; }
                    done += n;
                }
                // Sparse holes within physical file size already read as zero from the kernel;
                // returning `done` avoids fabricating zeros past a concurrent truncate shrink.
                Ok(done)
            }
        }
    }

    fn set_len(&self, new_size: u64) -> Result<(), FsError> {
        match &self.store {
            DirtyStore::Mem(v) => {
                let mut g = v.lock().unwrap();
                g.resize(new_size as usize, 0);
                self.update_tracked_mem(g.len() as u64);
                Ok(())
            }
            DirtyStore::Disk(path) => {
                self.budget.open_disk_rw(path)?.set_len(new_size).map_err(io_err)
            }
        }
    }

    fn is_mem(&self) -> bool { matches!(self.store, DirtyStore::Mem(_)) }

    fn snapshot_mem(&self) -> Option<Vec<u8>> {
        match &self.store {
            DirtyStore::Mem(v) => Some(v.lock().unwrap().clone()),
            DirtyStore::Disk(_) => None,
        }
    }
}

impl Drop for Backing {
    fn drop(&mut self) {
        match &self.store {
            DirtyStore::Mem(_) => self.update_tracked_mem(0),
            DirtyStore::Disk(path) => {
                self.budget.evict_fd(path);
                let _ = fs::remove_file(path);
                self.budget.disk_files.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

#[derive(Clone)]
enum FileState {
    Immutable(BlobId),
    Dirty { backing: Arc<Backing>, size: u64 },
}

/// Directory with monotonic per-entry cookies so readdir never skips entries on unlink (B20).
/// Shares `Arc<[u8]>` entry names across both maps to halve heap allocations at 1M+ inodes.
struct DirData {
    parent: InodeId,
    next_cookie: u64,
    entries: HashMap<Arc<[u8]>, (InodeId, u64)>,
    by_cookie: BTreeMap<u64, Arc<[u8]>>,
}

impl DirData {
    fn new(parent: InodeId) -> Self {
        Self { parent, next_cookie: 1, entries: HashMap::new(), by_cookie: BTreeMap::new() }
    }
    fn insert(&mut self, name: &[u8], ino: InodeId) {
        if let Some((_, old_c)) = self.entries.remove(name) { self.by_cookie.remove(&old_c); }
        let c = self.next_cookie;
        self.next_cookie += 1;
        let key: Arc<[u8]> = Arc::from(name);
        self.entries.insert(Arc::clone(&key), (ino, c));
        self.by_cookie.insert(c, key);
    }
    fn remove(&mut self, name: &[u8]) -> Option<InodeId> {
        self.entries.remove(name).map(|(ino, c)| { self.by_cookie.remove(&c); ino })
    }
}

enum InodeKind {
    Dir(DirData),
    /// `write_lock` is allocated lazily on first CoW write so immutable staged files allocate 0 mutexes.
    File { state: FileState, write_lock: Option<Arc<Mutex<()>>> },
    Symlink { target: Vec<u8> },
}

struct Inode {
    ino: InodeId,
    parent_ino: InodeId,
    view_id: ViewId,
    mode: u32,
    nlink: u32,
    uid: u32,
    gid: u32,
    atime: TimeSpec,
    mtime: TimeSpec,
    ctime: TimeSpec,
    btime: TimeSpec,
    rev: u64,
    /// Non-zero if creating/replacing this inode popped a negative dentry and assigned a host bust sequence.
    /// Concurrent `StageArtifacts` walking this ancestor/entry only wait on this exact sequence (zero global HOL!).
    bust_seq: u64,
    /// M1 (E2-E4): Counted FSKit item/publication ownership reservations.
    /// Incremented under `state.read()`/`write()` only on `*_published` FSKit entrypoints; decremented via `release_owner`.
    kernel_owners: AtomicU64,
    /// F4/F8: Set once FSKit grants writable/write-back UBC coherency (or on CoW write). Disables
    /// immutable digest advertisement and idempotent re-stage reuse so unflushed UBC pages can never leak!
    writable_opened: AtomicBool,
    kind: InodeKind,
}

impl Inode {
    #[allow(clippy::too_many_arguments)]
    fn new(ino: InodeId, view_id: ViewId, mode: u32, nlink: u32, uid: u32, gid: u32, now: TimeSpec, kind: InodeKind) -> Self {
        Self {
            ino, parent_ino: ROOT_INO, view_id, mode: mode & 0o777, nlink, uid, gid,
            atime: now, mtime: now, ctime: now, btime: now, rev: 1, bust_seq: 0,
            kernel_owners: AtomicU64::new(0), writable_opened: AtomicBool::new(false), kind,
        }
    }
    fn attr(&self) -> Attr {
        let (ftype, size) = match &self.kind {
            InodeKind::Dir(_) => (FileType::Dir, 0),
            InodeKind::File { state: FileState::Immutable(b), .. } => (FileType::Reg, b.size),
            InodeKind::File { state: FileState::Dirty { size, .. }, .. } => (FileType::Reg, *size),
            InodeKind::Symlink { target } => (FileType::Symlink, target.len() as u64),
        };
        Attr {
            ino: self.ino, parent_ino: self.parent_ino, ftype, mode: self.mode, nlink: self.nlink, uid: self.uid, gid: self.gid,
            size, atime: self.atime, mtime: self.mtime, ctime: self.ctime, btime: self.btime, rev: self.rev,
        }
    }
    fn touch_meta(&mut self, now: TimeSpec) { self.ctime = now; self.rev += 1; }
    fn touch_data(&mut self, now: TimeSpec) { self.mtime = now; self.ctime = now; self.rev += 1; }
}

struct ViewMeta {
    name: Vec<u8>,
    root_ino: InodeId,
    retired: bool,
    last_ok_build_id: Option<String>,
    dirty_between_builds: bool,
}

struct State {
    next_ino: InodeId,
    next_view: ViewId,
    next_bust_seq: u64,
    views: HashMap<ViewId, ViewMeta>,
    inodes: HashMap<InodeId, Inode>,
    /// M1 (E10/E11): Unlinked inodes (`nlink == 0`) retained solely while `kernel_owners > 0`,
    /// indexed by view so `drop_view` drains them in O(|view|) without scanning `inodes`.
    detached_by_view: HashMap<ViewId, HashSet<InodeId>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RemoveKind {
    NonDir,
    EmptyDir,
    Any,
}

enum StageLeaf {
    File { blob: BlobId, mode: u32 },
    Symlink { target: Vec<u8> },
}

impl State {
    fn alloc_ino(&mut self) -> InodeId { let id = self.next_ino; self.next_ino += 1; id }
    fn alloc_bust_seq(&mut self) -> u64 { self.next_bust_seq += 1; self.next_bust_seq }

    fn require_live(&self, ino: InodeId) -> Result<&Inode, FsError> {
        let node = self.inodes.get(&ino).ok_or(FsError::Stale)?;
        if node.view_id != ROOT_VIEW && self.views.get(&node.view_id).is_none_or(|v| v.retired) {
            return Err(FsError::Stale);
        }
        Ok(node)
    }

    fn require_writable_view(&self, view_id: ViewId) -> Result<InodeId, FsError> {
        if view_id == ROOT_VIEW { return Err(FsError::ReadOnly); }
        let v = self.views.get(&view_id).ok_or(FsError::Stale)?;
        if v.retired { return Err(FsError::Stale); }
        Ok(v.root_ino)
    }

    fn require_writable_dir(&self, dir_ino: InodeId) -> Result<(ViewId, &DirData), FsError> {
        let dir = self.require_live(dir_ino)?;
        self.require_writable_view(dir.view_id)?;
        // E6: Detached directories reject namespace mutations before permission checks.
        if dir.nlink == 0 { return Err(FsError::NotFound); }
        if (dir.mode & 0o200) == 0 { return Err(FsError::PermissionDenied); }
        match &dir.kind { InodeKind::Dir(d) => Ok((dir.view_id, d)), _ => Err(FsError::NotDir) }
    }

    /// Central M1 detach helper (E2-E11): sets `nlink = 0`, updates ctime/rev, self-parents detached
    /// directories (E7), captures post-detach `Attr` (E8), and retains in `detached_by_view` iff `kernel_owners > 0`.
    fn detach_inode(&mut self, ino: InodeId, now: TimeSpec) -> (Option<Attr>, Option<Inode>) {
        let Some(node) = self.inodes.get_mut(&ino) else { return (None, None); };
        node.nlink = 0;
        node.touch_meta(now);
        if let InodeKind::Dir(ref mut d) = node.kind {
            d.parent = ino;
            node.parent_ino = ino;
        }
        let attr = node.attr();
        if node.kernel_owners.load(Ordering::Acquire) > 0 {
            let vid = node.view_id;
            self.detached_by_view.entry(vid).or_default().insert(ino);
            (Some(attr), None)
        } else {
            (Some(attr), self.inodes.remove(&ino))
        }
    }

    fn mark_view_mutated(&mut self, view_id: ViewId) {
        if let Some(v) = self.views.get_mut(&view_id) {
            v.dirty_between_builds = true;
        }
    }

    fn attach_child(&mut self, neg: Option<&Mutex<NegTracker>>, dir_ino: InodeId, name: &[u8], mut child: Inode, is_dir: bool, now: TimeSpec) -> (InodeId, Attr, Attr) {
        child.parent_ino = dir_ino;
        let cid = child.ino;
        let attr = child.attr();
        if let Some(n) = neg {
            n.lock().unwrap().remove(dir_ino, name);
        }
        self.inodes.insert(cid, child);
        let parent = self.inodes.get_mut(&dir_ino).unwrap();
        if let InodeKind::Dir(d) = &mut parent.kind { d.insert(name, cid); }
        if is_dir { parent.nlink += 1; }
        parent.touch_data(now);
        (cid, attr, parent.attr())
    }

    fn is_ancestor(&self, ancestor: InodeId, mut cur: InodeId) -> bool {
        loop {
            if cur == ancestor { return true; }
            if cur == ROOT_INO { return false; }
            match self.inodes.get(&cur) {
                Some(Inode { kind: InodeKind::Dir(d), .. }) => cur = d.parent,
                _ => return false,
            }
        }
    }
}

/// Read-only saturation snapshot for SRE observability (zero mutation, O(1)).
#[derive(Debug, Clone, Copy)]
pub struct CoreSnapshot {
    pub active_views: usize,
    pub inodes_total: usize,
    pub neg_entries_tracked: usize,
    pub neg_entries_cap: usize,
    pub neg_entries_evicted: u64,
    pub cas_verified_blobs: usize,
    pub cas_evicted_blobs: u64,
    pub cas_evicted_bytes: u64,
    pub cas_disk_cache_hits: u64,
    pub cas_disk_cache_bytes: u64,
    pub cas_max_disk_bytes: u64,
    pub dirty_mem_bytes: u64,
    pub dirty_mem_cap_bytes: u64,
    pub dirty_disk_files: u64,
    pub dirty_spills_total: u64,
}

/// Single negative-dentry bust item produced by `StageArtifacts`, carrying its exact
/// monotonic sequence `seq` and strictly earlier per-item causal prerequisites `dep_seqs`
/// (ancestor dir / replaced entry, always `< seq` -> strictly acyclic DAG, eliminating C23!).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NegHit {
    pub seq: u64,
    pub dep_seqs: Vec<u64>,
    pub rel_path: Vec<u8>,
}

/// Outcome of an out-of-band Bazel ROS staging call (`StageArtifacts`), carrying:
/// - `replaced_ino`: prior regular file inode whose kernel page-cache must be revoked via `setCacheState(.revoke)`
/// - `neg_hits`: exact `NegHit` records (shallowest-first) whose XNU negative dentry must be busted
/// - `wait_seqs`: exact prior ancestor/entry bust sequences this call depends on (causal linearizability without global HOL!)
#[derive(Debug, Clone)]
pub struct StageOutcome {
    pub ino: InodeId,
    pub replaced_ino: Option<InodeId>,
    pub neg_hits: Vec<NegHit>,
    pub wait_seqs: Vec<u64>,
}

/// Single file staging input for chunked batch staging (`stage_file_batch`, M2).
pub struct StageFileItem<'a> {
    pub rel_path: &'a [u8],
    pub blob: BlobId,
    pub executable: bool,
}

/// Ordered per-artifact statuses + accumulated committed effects from `stage_file_batch` (M2/E16).
pub struct StageBatchOutcome {
    pub results: Vec<Result<u64, FsError>>,
    pub replaced_inos: Vec<InodeId>,
    pub neg_hits: Vec<NegHit>,
    pub wait_seqs: Vec<u64>,
}

pub struct FsCore {
    cas: Arc<CasStore>,
    fetcher: Arc<dyn Fetcher>,
    uid: u32,
    gid: u32,
    backing_seq: AtomicU64,
    dirty_budget: Arc<DirtyBudget>,
    dirty_mem_limit: u64,
    /// Lock-order invariant: always acquire `state` before `neg_entries` (never reverse).
    state: Arc<RwLock<State>>,
    neg_entries: Mutex<NegTracker>,
}

impl FsCore {
    pub fn new(cas: Arc<CasStore>, fetcher: Arc<dyn Fetcher>, uid: u32, gid: u32) -> Self {
        let now = TimeSpec::now();
        let dirty_budget = Arc::new(DirtyBudget::default());
        let mut inodes = HashMap::new();
        inodes.insert(ROOT_INO, Inode::new(ROOT_INO, ROOT_VIEW, 0o555, 2, uid, gid, now, InodeKind::Dir(DirData::new(ROOT_INO))));
        let mut st = State {
            next_ino: ROOT_INO + 1,
            next_view: 1,
            next_bust_seq: 0,
            views: HashMap::new(),
            inodes,
            detached_by_view: HashMap::new(),
        };
        // Pre-populate read-only macOS volume opt-out markers under ROOT_VIEW before activation:
        // - `/.fseventsd/no_log` instructs macOS `fseventsd` to disable persistent event logging on this volume.
        // - `/.metadata_never_index` instructs Spotlight (`mds`) to skip indexing this ephemeral mount.
        // Zero-length in-memory Dirty backings allocate 0 bytes from `dirty_budget` and 0 CAS/APFS objects,
        // while `ROOT_VIEW` structurally rejects every mutation with `FsError::ReadOnly`.
        let fsevents_dir_ino = st.alloc_ino();
        let fsevents_dir = Inode::new(
            fsevents_dir_ino,
            ROOT_VIEW,
            0o555,
            2,
            uid,
            gid,
            now,
            InodeKind::Dir(DirData::new(ROOT_INO)),
        );
        st.attach_child(None, ROOT_INO, b".fseventsd", fsevents_dir, true, now);

        let no_log_ino = st.alloc_ino();
        let no_log_file = Inode::new(
            no_log_ino,
            ROOT_VIEW,
            0o444,
            1,
            uid,
            gid,
            now,
            InodeKind::File {
                state: FileState::Dirty {
                    backing: Arc::new(Backing::new_mem(Arc::clone(&dirty_budget))),
                    size: 0,
                },
                write_lock: None,
            },
        );
        st.attach_child(None, fsevents_dir_ino, b"no_log", no_log_file, false, now);

        let never_index_ino = st.alloc_ino();
        let never_index_file = Inode::new(
            never_index_ino,
            ROOT_VIEW,
            0o444,
            1,
            uid,
            gid,
            now,
            InodeKind::File {
                state: FileState::Dirty {
                    backing: Arc::new(Backing::new_mem(Arc::clone(&dirty_budget))),
                    size: 0,
                },
                write_lock: None,
            },
        );
        st.attach_child(None, ROOT_INO, b".metadata_never_index", never_index_file, false, now);

        let state = Arc::new(RwLock::new(st));
        let weak_state = Arc::downgrade(&state);
        cas.set_pinned_blobs_provider(Some(Arc::new(move || {
            let Some(st_arc) = weak_state.upgrade() else {
                return std::collections::HashSet::new();
            };
            let st = st_arc.read().unwrap();
            st.inodes
                .values()
                .filter_map(|node| match &node.kind {
                    InodeKind::File { state: FileState::Immutable(blob), .. } => Some(*blob),
                    _ => None,
                })
                .collect()
        })));

        Self {
            cas, fetcher, uid, gid, backing_seq: AtomicU64::new(1),
            dirty_budget,
            dirty_mem_limit: env_dirty_mem_limit(),
            state,
            neg_entries: Mutex::new(NegTracker::new(env_neg_entries_cap())),
        }
    }

    pub fn with_neg_cap(self, cap: usize) -> Self {
        *self.neg_entries.lock().unwrap() = NegTracker::new(cap);
        self
    }

    pub fn with_dirty_mem_limit(mut self, bytes: u64) -> Self {
        self.dirty_mem_limit = bytes.max(1);
        self
    }

    pub fn root_ino(&self) -> InodeId { ROOT_INO }

    /// Exact number of descriptors currently retained in the bounded `DirtyFdCache` (B37/F11).
    pub fn dirty_fd_cache_len(&self) -> usize {
        self.dirty_budget.fd_cache.lock().unwrap().map.len()
    }

    pub(crate) fn cas(&self) -> &CasStore { &self.cas }

    pub fn telemetry_snapshot(&self) -> CoreSnapshot {
        let st = self.state.read().unwrap();
        let neg = self.neg_entries.lock().unwrap();
        let (cas_evicted_blobs, cas_evicted_bytes) = self.cas.evicted_stats();
        let (cas_disk_cache_hits, cas_disk_cache_bytes) = self.cas.disk_cache_stats();
        CoreSnapshot {
            active_views: st.views.values().filter(|v| !v.retired).count(),
            inodes_total: st.inodes.len(),
            neg_entries_tracked: neg.len(),
            neg_entries_cap: neg.cap,
            neg_entries_evicted: neg.evicted,
            cas_verified_blobs: self.cas.verified_count(),
            cas_evicted_blobs,
            cas_evicted_bytes,
            cas_disk_cache_hits,
            cas_disk_cache_bytes,
            cas_max_disk_bytes: self.cas.max_disk_bytes(),
            dirty_mem_bytes: self.dirty_budget.mem_bytes(),
            dirty_mem_cap_bytes: self.dirty_mem_limit,
            dirty_disk_files: self.dirty_budget.disk_files.load(Ordering::Relaxed),
            dirty_spills_total: self.dirty_budget.spills.load(Ordering::Relaxed),
        }
    }

    // ---- View Lifecycle (Bazel StartBuild / FinalizeBuild / Clean) ----

    /// Returns the prior finalized `build_id` iff ZERO external VFS mutations occurred since it finalized.
    /// Clears `last_ok_build_id` for the duration of the new build so aborted builds never falsely match.
    pub fn begin_build_on_view(&self, view_id: ViewId) -> Option<String> {
        let mut st = self.state.write().unwrap();
        let v = st.views.get_mut(&view_id)?;
        if v.retired { return None; }
        let prev = v.last_ok_build_id.take();
        let clean = !v.dirty_between_builds;
        v.dirty_between_builds = false;
        if clean { prev } else { None }
    }

    /// Marks `view_id` clean after a successful `FinalizeBuild` so the next incremental `StartBuild`
    /// can return `InitialOutputPathContents` and let Bazel skip full output-tree rescans.
    pub fn finalize_build_on_view(&self, view_id: ViewId, build_id: String, ok: bool) {
        let mut st = self.state.write().unwrap();
        if let Some(v) = st.views.get_mut(&view_id) {
            if !v.retired && ok {
                v.last_ok_build_id = Some(build_id);
                v.dirty_between_builds = false;
            } else {
                v.last_ok_build_id = None;
            }
        }
    }

    /// Creates an empty writable view directory under mount root (one per Bazel output base).
    pub fn create_view(&self, name: &[u8]) -> Result<ViewId, FsError> {
        validate_component(name)?;
        let mut st = self.state.write().unwrap();
        if let InodeKind::Dir(root_d) = &st.inodes.get(&ROOT_INO).unwrap().kind
            && root_d.entries.contains_key(name)
        {
            return Err(FsError::AlreadyExists);
        }
        let now = TimeSpec::now();
        let view_id = st.next_view;
        st.next_view += 1;
        let view_root = st.alloc_ino();
        let node = Inode::new(view_root, view_id, 0o755, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(ROOT_INO)));
        st.attach_child(Some(&self.neg_entries), ROOT_INO, name, node, true, now);
        st.views.insert(view_id, ViewMeta {
            name: name.to_vec(), root_ino: view_root, retired: false,
            last_ok_build_id: None, dirty_between_builds: false,
        });
        Ok(view_id)
    }

    fn purge_detached_neg_dir(&self, detached: Option<DetachedNegDir>) {
        let Some(det) = detached else { return; };
        let seqs = det.collect_seqs();
        for chunk in seqs.chunks(64) {
            self.neg_entries.lock().unwrap().purge_seqs(chunk);
        }
        drop(det);
    }

    pub fn drop_view(&self, view_id: ViewId) -> Result<(), FsError> {
        let (detached, dropped_dirs): (Vec<Inode>, HashSet<InodeId>) = {
            let mut st = self.state.write().unwrap();
            let v = st.views.remove(&view_id).ok_or(FsError::Stale)?;
            let now = TimeSpec::now();
            let root = st.inodes.get_mut(&ROOT_INO).unwrap();
            if let InodeKind::Dir(d) = &mut root.kind
                && d.remove(&v.name).is_some()
            {
                root.nlink = root.nlink.saturating_sub(1);
                root.touch_data(now);
            }
            // C22: traverse only this view's directory tree instead of scanning all st.inodes.
            let mut stack = vec![v.root_ino];
            let mut detached = Vec::new();
            let mut dropped_dirs = HashSet::new();
            while let Some(ino) = stack.pop() {
                if let Some(node) = st.inodes.remove(&ino) {
                    if let InodeKind::Dir(ref d) = node.kind {
                        dropped_dirs.insert(ino);
                        for &(cino, _) in d.entries.values() {
                            stack.push(cino);
                        }
                    }
                    detached.push(node);
                }
            }
            // M1/E11: Drain any open-unlinked detached inodes belonging to this view in O(|detached|).
            if let Some(unlinked) = st.detached_by_view.remove(&view_id) {
                for ino in unlinked {
                    if let Some(node) = st.inodes.remove(&ino) {
                        if matches!(node.kind, InodeKind::Dir(_)) {
                            dropped_dirs.insert(ino);
                        }
                        detached.push(node);
                    }
                }
            }
            (detached, dropped_dirs)
        };
        let det_negs = self.neg_entries.lock().unwrap().detach_dirs(&dropped_dirs);
        for d in det_negs {
            self.purge_detached_neg_dir(Some(d));
        }
        drop(detached); // B08: reclaim dirty backings outside lock
        Ok(())
    }

    // ---- Bazel ROS Out-of-Band Staging & BatchStat ----

    pub fn stage_file_tracked(&self, view_id: ViewId, rel_path: &[u8], blob: BlobId, executable: bool) -> Result<StageOutcome, FsError> {
        if blob.size > MAX_FILE_SIZE { return Err(FsError::InvalidInput); }
        let mode = if executable { 0o755 } else { 0o644 };
        self.stage_entry(view_id, rel_path, StageLeaf::File { blob, mode })
    }

    pub fn stage_symlink_tracked(&self, view_id: ViewId, rel_path: &[u8], target: Vec<u8>) -> Result<StageOutcome, FsError> {
        if target.len() > MAX_SYMLINK_TARGET { return Err(FsError::NameTooLong); }
        if target.is_empty() || target.contains(&0) { return Err(FsError::InvalidInput); }
        self.stage_entry(view_id, rel_path, StageLeaf::Symlink { target })
    }

    pub fn stage_dir_tracked(&self, view_id: ViewId, rel_path: &[u8]) -> Result<StageOutcome, FsError> {
        let comps = split_rel_path(rel_path)?;
        let mut st = self.state.write().unwrap();
        let mut neg = self.neg_entries.lock().unwrap();
        let mut cur = st.require_writable_view(view_id)?;
        let mut cur_bust_seq = 0u64;
        let now = TimeSpec::now();
        let (mut neg_hits, mut wait_seqs, mut cur_rel) = (Vec::new(), Vec::new(), Vec::new());
        for comp in &comps {
            if !cur_rel.is_empty() { cur_rel.push(b'/'); }
            cur_rel.extend_from_slice(comp);
            (cur, cur_bust_seq) = Self::ensure_stage_dir(
                &mut st, &mut neg, view_id, cur, cur_bust_seq, comp, &cur_rel,
                now, self.uid, self.gid, &mut neg_hits, &mut wait_seqs,
            )?;
        }
        Ok(StageOutcome { ino: cur, replaced_ino: None, neg_hits, wait_seqs })
    }

    #[allow(clippy::too_many_arguments)]
    fn ensure_stage_dir(
        st: &mut State,
        neg: &mut NegTracker,
        view_id: ViewId,
        parent: InodeId,
        parent_bust_seq: u64,
        comp: &[u8],
        cur_rel: &[u8],
        now: TimeSpec,
        uid: u32,
        gid: u32,
        neg_hits: &mut Vec<NegHit>,
        wait_seqs: &mut Vec<u64>,
    ) -> Result<(InodeId, u64), FsError> {
        let next = match &st.require_live(parent)?.kind {
            InodeKind::Dir(d) => d.entries.get(comp).map(|&(i, _)| i),
            _ => return Err(FsError::NotDir),
        };
        if let Some(child) = next {
            let cn = st.require_live(child)?;
            if !matches!(cn.kind, InodeKind::Dir(_)) { return Err(FsError::NotDir); }
            let eff_seq = if cn.bust_seq != 0 {
                wait_seqs.push(cn.bust_seq);
                cn.bust_seq
            } else {
                parent_bust_seq
            };
            return Ok((child, eff_seq));
        }
        let sub = st.alloc_ino();
        let mut dir = Inode::new(sub, view_id, 0o755, 2, uid, gid, now, InodeKind::Dir(DirData::new(parent)));
        // C17/E18: consume negative entry once under caller's NegTracker guard (attach_child receives neg=None).
        let eff_seq = if neg.remove(parent, comp) {
            let seq = st.alloc_bust_seq();
            dir.bust_seq = seq;
            let mut dir_rel = Vec::with_capacity(cur_rel.len() + 1);
            dir_rel.extend_from_slice(cur_rel);
            dir_rel.push(b'/');
            let dep_seqs = if parent_bust_seq != 0 { vec![parent_bust_seq] } else { Vec::new() };
            neg_hits.push(NegHit { seq, dep_seqs, rel_path: dir_rel });
            seq
        } else {
            dir.bust_seq = parent_bust_seq;
            parent_bust_seq
        };
        st.attach_child(None, parent, comp, dir, true, now);
        Ok((sub, eff_seq))
    }

    /// Ensures a directory staged directly by `TreeArtifactLocator` is writable (`0o755`).
    pub fn ensure_stage_dir_writable(&self, ino: InodeId) -> Result<(), FsError> {
        let mut st = self.state.write().unwrap();
        let vid = st.require_live(ino)?.view_id;
        st.require_writable_view(vid)?;
        if let Some(node) = st.inodes.get_mut(&ino)
            && matches!(node.kind, InodeKind::Dir(_))
            && (node.mode & 0o200) == 0
        {
            node.mode = 0o755;
            node.touch_meta(TimeSpec::now());
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_leaf_locked(
        st: &mut State,
        neg: &mut NegTracker,
        view_id: ViewId,
        parent: InodeId,
        parent_bust_seq: u64,
        leaf: &[u8],
        cur_rel: Vec<u8>,
        now: TimeSpec,
        uid: u32,
        gid: u32,
        proposed: StageLeaf,
        neg_hits: &mut Vec<NegHit>,
        wait_seqs: &mut Vec<u64>,
    ) -> Result<(InodeId, Option<InodeId>, Option<Inode>), FsError> {
        let existing = match &st.require_live(parent)?.kind {
            InodeKind::Dir(d) => d.entries.get(leaf).map(|&(i, _)| i),
            _ => return Err(FsError::NotDir),
        };
        let mut leaf_deps = Vec::new();
        if parent_bust_seq != 0 { leaf_deps.push(parent_bust_seq); }

        // Idempotent re-stage fast path (F8): keep the existing inode untouched iff it is already
        // an identical Immutable file (same BlobId & mode, NEVER opened writable in XNU UBC) or
        // identical symlink, preserving any existing causal wait_seq with 0 detach/revoke/bust.
        if let Some(ex_ino) = existing {
            let ex = st.require_live(ex_ino)?;
            let identical = match (&ex.kind, &proposed) {
                (
                    InodeKind::File { state: FileState::Immutable(ex_blob), .. },
                    StageLeaf::File { blob, mode },
                ) => {
                    *ex_blob == *blob
                        && ex.mode == (*mode & 0o777)
                        && !ex.writable_opened.load(Ordering::Acquire)
                }
                (InodeKind::Symlink { target: ex_t }, StageLeaf::Symlink { target }) => {
                    ex_t.as_slice() == target.as_slice()
                }
                _ => false,
            };
            if identical {
                if ex.bust_seq != 0 {
                    wait_seqs.push(ex.bust_seq);
                }
                return Ok((ex_ino, None, None));
            }
        }

        // E9: Capture displaced inode ID independently of whether detach retains or destroys it.
        let (replaced_ino, dropped_node) = if let Some(ex_ino) = existing {
            let ex = st.require_live(ex_ino)?;
            if matches!(ex.kind, InodeKind::Dir(_)) { return Err(FsError::IsDir); }
            if ex.bust_seq != 0 {
                wait_seqs.push(ex.bust_seq);
                if !leaf_deps.contains(&ex.bust_seq) { leaf_deps.push(ex.bust_seq); }
            }
            if let InodeKind::Dir(d) = &mut st.inodes.get_mut(&parent).unwrap().kind { d.remove(leaf); }
            let (_, dropped) = st.detach_inode(ex_ino, now);
            (Some(ex_ino), dropped)
        } else {
            (None, None)
        };
        let fino = st.alloc_ino();
        let mut node = match proposed {
            StageLeaf::File { blob, mode } => Inode::new(
                fino, view_id, mode, 1, uid, gid, now,
                InodeKind::File { state: FileState::Immutable(blob), write_lock: None },
            ),
            StageLeaf::Symlink { target } => Inode::new(
                fino, view_id, 0o777, 1, uid, gid, now,
                InodeKind::Symlink { target },
            ),
        };
        // C17: consume negative entry once (attach_child receives neg=None).
        if neg.remove(parent, leaf) || replaced_ino.is_some() {
            let seq = st.alloc_bust_seq();
            node.bust_seq = seq;
            neg_hits.push(NegHit { seq, dep_seqs: leaf_deps, rel_path: cur_rel });
        }
        st.attach_child(None, parent, leaf, node, false, now);
        Ok((fino, replaced_ino, dropped_node))
    }

    fn stage_entry(
        &self,
        view_id: ViewId,
        rel_path: &[u8],
        proposed: StageLeaf,
    ) -> Result<StageOutcome, FsError> {
        let comps = split_rel_path(rel_path)?;
        let (outcome, dropped) = {
            let mut st = self.state.write().unwrap();
            let mut neg = self.neg_entries.lock().unwrap();
            let mut cur = st.require_writable_view(view_id)?;
            let mut cur_bust_seq = 0u64;
            let now = TimeSpec::now();
            let (mut neg_hits, mut wait_seqs, mut cur_rel) = (Vec::new(), Vec::new(), Vec::new());
            for comp in &comps[..comps.len() - 1] {
                if !cur_rel.is_empty() { cur_rel.push(b'/'); }
                cur_rel.extend_from_slice(comp);
                (cur, cur_bust_seq) = Self::ensure_stage_dir(
                    &mut st, &mut neg, view_id, cur, cur_bust_seq, comp, &cur_rel,
                    now, self.uid, self.gid, &mut neg_hits, &mut wait_seqs,
                )?;
            }
            let leaf = comps.last().unwrap();
            if !cur_rel.is_empty() { cur_rel.push(b'/'); }
            cur_rel.extend_from_slice(leaf);
            let (fino, replaced_ino, dropped_node) = Self::stage_leaf_locked(
                &mut st, &mut neg, view_id, cur, cur_bust_seq, leaf, cur_rel,
                now, self.uid, self.gid, proposed, &mut neg_hits, &mut wait_seqs,
            )?;
            (StageOutcome { ino: fino, replaced_ino, neg_hits, wait_seqs }, dropped_node)
        };
        drop(dropped);
        Ok(outcome)
    }

    /// Chunked batch file staging (M2/E13-E19): processes up to 256 items per `state.write()` +
    /// `neg_entries.lock()` guard with a scoped positive `(dir_ino, eff_bust_seq)` parent cache,
    /// preserving ordered per-item statuses, all committed bust effects, and deferred backing drops.
    pub fn stage_file_batch(&self, view_id: ViewId, items: &[StageFileItem<'_>]) -> StageBatchOutcome {
        const CHUNK_SIZE: usize = 256;
        let mut results = Vec::with_capacity(items.len());
        let mut replaced_inos = Vec::new();
        let mut neg_hits = Vec::new();
        let mut wait_seqs = Vec::new();
        let mut seen_waits = HashSet::new();

        struct ParsedStageFile<'a> {
            parent_rel: &'a [u8],
            leaf: &'a [u8],
            blob: BlobId,
            mode: u32,
        }

        for chunk in items.chunks(CHUNK_SIZE) {
            // Pre-validate paths & sizes outside state lock (E19).
            let parsed: Vec<Result<ParsedStageFile<'_>, FsError>> = chunk
                .iter()
                .map(|it| {
                    if it.blob.size > MAX_FILE_SIZE { return Err(FsError::InvalidInput); }
                    let (parent_rel, leaf) = split_parent_leaf_borrowed(it.rel_path)?;
                    let mode = if it.executable { 0o755 } else { 0o644 };
                    Ok(ParsedStageFile { parent_rel, leaf, blob: it.blob, mode })
                })
                .collect();

            let mut dropped_nodes = Vec::new();
            {
                let mut st = self.state.write().unwrap();
                let mut neg = self.neg_entries.lock().unwrap();
                let root_res = st.require_writable_view(view_id);
                let Ok(view_root) = root_res else {
                    let err = root_res.unwrap_err();
                    for _ in chunk { results.push(Err(err.clone())); }
                    continue;
                };
                let now = TimeSpec::now();
                // E13/E14/E15: Positive-only parent cache scoped strictly to ONE state write guard,
                // storing `(dir_ino, effective_bust_seq)` so causal ancestor dependencies are never lost!
                let mut dir_cache: HashMap<&[u8], (InodeId, u64)> = HashMap::new();
                dir_cache.insert(b"", (view_root, 0));
                let mut local_waits = Vec::new();

                for entry in parsed {
                    let ParsedStageFile { parent_rel, leaf, blob, mode } = match entry {
                        Ok(v) => v,
                        Err(e) => { results.push(Err(e)); continue; }
                    };
                    let parent_res: Result<(InodeId, u64), FsError> = if let Some(&cached) = dir_cache.get(parent_rel) {
                        if cached.1 != 0 && seen_waits.insert(cached.1) { wait_seqs.push(cached.1); }
                        Ok(cached)
                    } else {
                        let mut cur = view_root;
                        let mut cur_bust_seq = 0u64;
                        let mut cur_rel = Vec::with_capacity(parent_rel.len());
                        let mut res = Ok((cur, cur_bust_seq));
                        let mut offset = 0usize;
                        for comp in parent_rel.split(|&b| b == b'/') {
                            let prefix_end = if offset == 0 { comp.len() } else { offset + 1 + comp.len() };
                            let prefix_slice = &parent_rel[..prefix_end];
                            offset = prefix_end;
                            if !cur_rel.is_empty() { cur_rel.push(b'/'); }
                            cur_rel.extend_from_slice(comp);
                            if let Some(&cached) = dir_cache.get(prefix_slice) {
                                (cur, cur_bust_seq) = cached;
                                if cur_bust_seq != 0 && seen_waits.insert(cur_bust_seq) {
                                    wait_seqs.push(cur_bust_seq);
                                }
                                res = Ok((cur, cur_bust_seq));
                                continue;
                            }
                            local_waits.clear();
                            match Self::ensure_stage_dir(
                                &mut st, &mut neg, view_id, cur, cur_bust_seq, comp, &cur_rel,
                                now, self.uid, self.gid, &mut neg_hits, &mut local_waits,
                            ) {
                                Ok((next_ino, next_seq)) => {
                                    for w in local_waits.drain(..) {
                                        if seen_waits.insert(w) { wait_seqs.push(w); }
                                    }
                                    cur = next_ino;
                                    cur_bust_seq = next_seq;
                                    dir_cache.insert(prefix_slice, (cur, cur_bust_seq));
                                    res = Ok((cur, cur_bust_seq));
                                }
                                Err(e) => { res = Err(e); break; }
                            }
                        }
                        res
                    };

                    let (parent_ino, parent_bust_seq) = match parent_res {
                        Ok(v) => v,
                        Err(e) => { results.push(Err(e)); continue; }
                    };
                    let mut full_rel = Vec::with_capacity(if parent_rel.is_empty() { leaf.len() } else { parent_rel.len() + 1 + leaf.len() });
                    if !parent_rel.is_empty() {
                        full_rel.extend_from_slice(parent_rel);
                        full_rel.push(b'/');
                    }
                    full_rel.extend_from_slice(leaf);
                    local_waits.clear();
                    match Self::stage_leaf_locked(
                        &mut st, &mut neg, view_id, parent_ino, parent_bust_seq, leaf, full_rel,
                        now, self.uid, self.gid,
                        StageLeaf::File { blob, mode },
                        &mut neg_hits, &mut local_waits,
                    ) {
                        Ok((_, repl, dropped)) => {
                            for w in local_waits.drain(..) {
                                if seen_waits.insert(w) { wait_seqs.push(w); }
                            }
                            if let Some(r) = repl { replaced_inos.push(r); }
                            if let Some(d) = dropped { dropped_nodes.push(d); }
                            results.push(Ok(blob.size));
                        }
                        Err(e) => results.push(Err(e)),
                    }
                }
            }
            drop(dropped_nodes); // E18/E19: destroy displaced dirty backings outside locks
        }

        StageBatchOutcome { results, replaced_inos, neg_hits, wait_seqs }
    }

    /// Lstat-style path lookup inside a view returning known CAS digest without hashing (Bazel `BatchStat`).
    pub fn stat_path(&self, view_id: ViewId, rel_path: &[u8]) -> Result<Option<PathStat>, FsError> {
        let comps = split_rel_path(rel_path)?;
        let st = self.state.read().unwrap();
        Self::stat_comps_locked(&st, view_id, &comps)
    }

    /// Batched `stat_path` acquiring a shared `State` read lock once for an entire `BatchStat` RPC.
    pub fn stat_paths(&self, view_id: ViewId, rel_paths: &[&[u8]]) -> Result<Vec<Option<PathStat>>, FsError> {
        let parsed: Vec<Option<Vec<Vec<u8>>>> = rel_paths.iter().map(|p| split_rel_path(p).ok()).collect();
        let st = self.state.read().unwrap();
        st.require_writable_view(view_id)?;
        let mut out = Vec::with_capacity(parsed.len());
        for comps in &parsed {
            match comps {
                Some(c) => out.push(Self::stat_comps_locked(&st, view_id, c).ok().flatten()),
                None => out.push(None),
            }
        }
        Ok(out)
    }

    fn stat_comps_locked(st: &State, view_id: ViewId, comps: &[Vec<u8>]) -> Result<Option<PathStat>, FsError> {
        let mut cur = st.require_writable_view(view_id)?;
        for comp in comps {
            let InodeKind::Dir(d) = &st.require_live(cur)?.kind else { return Ok(None); };
            let Some(&(next, _)) = d.entries.get(comp.as_slice()) else { return Ok(None); };
            cur = next;
        }
        let node = st.require_live(cur)?;
        Ok(Some(match &node.kind {
            InodeKind::Dir(_) => PathStat::Dir,
            InodeKind::Symlink { target } => PathStat::Symlink { target: target.clone() },
            InodeKind::File { state: FileState::Immutable(b), .. } => PathStat::File {
                blob: (!node.writable_opened.load(Ordering::Acquire)).then_some(*b),
                size: b.size,
            },
            InodeKind::File { state: FileState::Dirty { size, .. }, .. } => PathStat::File { blob: None, size: *size },
        }))
    }

    // ---- POSIX / FSKit V3 Operations ----

    pub fn getattr(&self, ino: InodeId) -> Result<Attr, FsError> {
        Ok(self.state.read().unwrap().require_live(ino)?.attr())
    }

    /// Returns true if `ino` can be read without a remote network CAS fetch (dirty or already verified in local CAS).
    pub fn is_read_local(&self, ino: InodeId) -> bool {
        let blob = {
            let st = self.state.read().unwrap();
            match st.require_live(ino).ok().map(|n| &n.kind) {
                Some(InodeKind::File { state: FileState::Immutable(b), .. }) => Some(*b),
                _ => None,
            }
        };
        blob.is_none_or(|b| self.cas.is_verified_in_mem(b))
    }

    /// Records that FSKit granted writable/write-back UBC coherency on `ino` (F4/F8).
    /// Suppresses immutable digest xattr and idempotent re-stage reuse, and marks the view mutated
    /// on the first writable transition so deferred MAP_SHARED edits never certify a clean StartBuild.
    pub fn mark_writable_opened(&self, ino: InodeId) {
        let view_id = {
            let st = self.state.read().unwrap();
            let Ok(n) = st.require_live(ino) else { return; };
            if n.writable_opened.swap(true, Ordering::AcqRel) {
                return;
            }
            n.view_id
        };
        self.state.write().unwrap().mark_view_mutated(view_id);
    }

    /// Returns verified CAS `BlobId` for untouched `Immutable` files (O(1), zero reads) for `bazelfs.sha256` xattr.
    /// Returns `None` once an inode has been exposed to writable UBC coherency (F4).
    pub fn immutable_blob_id(&self, ino: InodeId) -> Result<Option<BlobId>, FsError> {
        let st = self.state.read().unwrap();
        let n = st.require_live(ino)?;
        if n.writable_opened.load(Ordering::Acquire) {
            return Ok(None);
        }
        match &n.kind {
            InodeKind::File { state: FileState::Immutable(b), .. } => Ok(Some(*b)),
            _ => Ok(None),
        }
    }

    pub fn lookup(&self, dir_ino: InodeId, name: &[u8]) -> Result<(InodeId, Attr), FsError> {
        self.lookup_inner(dir_ino, name, false)
    }

    /// FSKit publication-aware lookup (M1/E2-E5): atomically reserves +1 `kernel_owners` under `state.read()`.
    pub fn lookup_published(&self, dir_ino: InodeId, name: &[u8]) -> Result<(InodeId, Attr), FsError> {
        self.lookup_inner(dir_ino, name, true)
    }

    fn lookup_inner(&self, dir_ino: InodeId, name: &[u8], acquire_owner: bool) -> Result<(InodeId, Attr), FsError> {
        let st = self.state.read().unwrap();
        let dir = st.require_live(dir_ino)?;
        let InodeKind::Dir(d) = &dir.kind else { return Err(FsError::NotDir); };
        if name == b"." {
            if acquire_owner { dir.kernel_owners.fetch_add(1, Ordering::AcqRel); }
            return Ok((dir_ino, dir.attr()));
        }
        if name == b".." {
            let p = st.require_live(d.parent)?;
            if acquire_owner { p.kernel_owners.fetch_add(1, Ordering::AcqRel); }
            return Ok((p.ino, p.attr()));
        }
        // C20: bound lookup component before recording negatives.
        validate_component(name)?;
        // E6: Detached directories reject missing lookups without resurrecting NegTracker entries.
        if dir.nlink == 0 { return Err(FsError::NotFound); }
        if let Some(&(cino, _)) = d.entries.get(name) {
            let child = st.require_live(cino)?;
            if acquire_owner { child.kernel_owners.fetch_add(1, Ordering::AcqRel); }
            return Ok((cino, child.attr()));
        }
        self.neg_entries.lock().unwrap().insert(dir_ino, name);
        Err(FsError::NotFound)
    }

    /// Releases one FSKit publication/item ownership reservation (M1/E2-E4/E11).
    /// Frees the inode and its dirty backing outside `state.write()` iff `kernel_owners == 0 && nlink == 0`.
    pub fn release_owner(&self, ino: InodeId) {
        let dropped = {
            let mut st = self.state.write().unwrap();
            let should_remove = if let Some(node) = st.inodes.get(&ino) {
                let prev = node.kernel_owners.fetch_sub(1, Ordering::AcqRel);
                debug_assert!(prev > 0, "release_owner underflow on ino={ino}");
                prev == 1 && node.nlink == 0
            } else {
                false
            };
            if should_remove {
                if let Some(node) = st.inodes.remove(&ino) {
                    if let Some(set) = st.detached_by_view.get_mut(&node.view_id) {
                        set.remove(&ino);
                    }
                    Some(node)
                } else {
                    None
                }
            } else {
                None
            }
        };
        drop(dropped);
    }

    pub fn readlink(&self, ino: InodeId) -> Result<Vec<u8>, FsError> {
        Ok(self.readlink_with_attr(ino)?.0)
    }

    pub fn readlink_with_attr(&self, ino: InodeId) -> Result<(Vec<u8>, Attr), FsError> {
        let st = self.state.read().unwrap();
        let n = st.require_live(ino)?;
        match &n.kind {
            InodeKind::Symlink { target } => Ok((target.clone(), n.attr())),
            _ => Err(FsError::InvalidInput),
        }
    }

    fn read_snapshot(&self, ino: InodeId) -> Result<(FileState, Attr), FsError> {
        // B01/B03/B04/B08/E28: Single-lock snapshot shared by direct and allocating read paths.
        let st = self.state.read().unwrap();
        let n = st.require_live(ino)?;
        let InodeKind::File { state, .. } = &n.kind else { return Err(FsError::IsDir); };
        Ok((state.clone(), n.attr()))
    }

    fn read_from_snap_into(
        &self,
        snap: FileState,
        attr: Attr,
        offset: u64,
        dst: &mut [u8],
        local_only: bool,
    ) -> Result<(usize, bool, Attr, bool), FsError> {
        let (n, used_remote) = match snap {
            FileState::Immutable(blob) if local_only => (self.cas.read_slice_local_into(blob, offset, dst)?, false),
            FileState::Immutable(blob) => self.cas.read_slice_into_with_source(blob, offset, dst, self.fetcher.as_ref())?,
            FileState::Dirty { backing, size } => (backing.pread_into(offset, dst, size)?, false),
        };
        Ok((n, offset.saturating_add(n as u64) >= attr.size, attr, used_remote))
    }

    /// Direct bounded read into caller buffer `dst` (M3/E25-E29).
    pub fn read_into(
        &self,
        ino: InodeId,
        offset: u64,
        dst: &mut [u8],
        local_only: bool,
    ) -> Result<(usize, bool, Attr), FsError> {
        let (n, eof, attr, _) = self.read_into_with_source(ino, offset, dst, local_only)?;
        Ok((n, eof, attr))
    }

    /// Like `read_into`, also returning `used_remote` (`true` iff the remote `Fetcher` ran).
    pub fn read_into_with_source(
        &self,
        ino: InodeId,
        offset: u64,
        dst: &mut [u8],
        local_only: bool,
    ) -> Result<(usize, bool, Attr, bool), FsError> {
        let (snap, attr) = self.read_snapshot(ino)?;
        self.read_from_snap_into(snap, attr, offset, dst, local_only)
    }

    pub fn read(&self, ino: InodeId, offset: u64, len: usize) -> Result<(Vec<u8>, bool, Attr), FsError> {
        let (snap, attr) = self.read_snapshot(ino)?;
        let want = if offset >= attr.size || len == 0 { 0 } else { (attr.size - offset).min(len as u64) as usize };
        let mut buf = vec![0u8; want];
        let (n, eof, attr, _) = self.read_from_snap_into(snap, attr, offset, &mut buf, false)?;
        buf.truncate(n);
        Ok((buf, eof, attr))
    }

    /// Structurally network-free local-only read (C27/D24): never invokes `Fetcher` and never
    /// hashes unverified disk blobs. Returns `FsError::WouldBlock` if remote/disk hydration is needed.
    pub fn read_local_only(&self, ino: InodeId, offset: u64, len: usize) -> Result<(Vec<u8>, bool, Attr), FsError> {
        let (snap, attr) = self.read_snapshot(ino)?;
        let want = if offset >= attr.size || len == 0 { 0 } else { (attr.size - offset).min(len as u64) as usize };
        let mut buf = vec![0u8; want];
        let (n, eof, attr, _) = self.read_from_snap_into(snap, attr, offset, &mut buf, true)?;
        buf.truncate(n);
        Ok((buf, eof, attr))
    }

    /// Centralized per-inode CoW materializer (B01, B02, B09, C27/D19-D23):
    /// - Acquires `write_lock` outside `State` lock (`try_lock` when `local_only` so XPC never stalls on TLS).
    /// - Skips fetching source bytes when `full_overwrite_at_zero` covers the entire immutable blob (D23).
    /// - Small dirty files (<=256 KiB) stay in RAM within global 256 MiB cap; larger/excess spill to APFS.
    #[allow(clippy::too_many_arguments)]
    fn with_dirty_file<R>(
        &self,
        ino: InodeId,
        target_end: u64,
        copy_prefix_limit: Option<u64>,
        full_overwrite_at_zero: bool,
        local_only: bool,
        f: impl FnOnce(&Backing, u64) -> Result<(u64, R), FsError>,
        meta_update: impl FnOnce(&mut Inode),
    ) -> Result<(R, Attr), FsError> {
        let existing_wl = {
            let st = self.state.read().unwrap();
            let n = st.require_live(ino)?;
            st.require_writable_view(n.view_id)?;
            match &n.kind { InodeKind::File { write_lock, .. } => write_lock.clone(), _ => return Err(FsError::IsDir) }
        };
        let wlock = match existing_wl {
            Some(wl) => wl,
            None => {
                let mut st = self.state.write().unwrap();
                let vid = st.require_live(ino)?.view_id;
                st.require_writable_view(vid)?;
                let n = st.inodes.get_mut(&ino).ok_or(FsError::Stale)?;
                match &mut n.kind {
                    InodeKind::File { write_lock, .. } => Arc::clone(write_lock.get_or_insert_with(|| Arc::new(Mutex::new(())))),
                    _ => return Err(FsError::IsDir),
                }
            }
        };
        let _wl = if local_only {
            match wlock.try_lock() {
                Ok(g) => g,
                Err(std::sync::TryLockError::WouldBlock) => return Err(FsError::WouldBlock),
                Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
            }
        } else {
            wlock.lock().unwrap()
        };

        let cur = {
            let st = self.state.read().unwrap();
            let n = st.require_live(ino)?;
            st.require_writable_view(n.view_id)?;
            match &n.kind { InodeKind::File { state, .. } => state.clone(), _ => return Err(FsError::IsDir) }
        };
        let (backing, old_size, installed_backing) = match cur {
            FileState::Dirty { backing, size } => {
                let est = target_end.max(size);
                let delta = est.saturating_sub(size);
                let over_cap = est > INLINE_DIRTY_LIMIT
                    || self.dirty_budget.mem_bytes().saturating_add(delta) > self.dirty_mem_limit;
                if backing.is_mem() && over_cap {
                    let disk = Arc::new(Backing::new_disk(
                        self.cas.dirty_dir(),
                        self.backing_seq.fetch_add(1, Ordering::Relaxed),
                        Arc::clone(&self.dirty_budget),
                    )?);
                    if let Some(bytes) = backing.snapshot_mem()
                        && !bytes.is_empty()
                    {
                        disk.write_all(&bytes)?;
                    }
                    if size > 0 { disk.set_len(size)?; }
                    self.dirty_budget.spills.fetch_add(1, Ordering::Relaxed);
                    (disk, size, true)
                } else {
                    (backing, size, false)
                }
            }
            FileState::Immutable(blob) => {
                // D23: Full overwrite from offset 0 (>= old blob size) needs 0 source bytes!
                let copy_len = if full_overwrite_at_zero && target_end >= blob.size {
                    0
                } else {
                    copy_prefix_limit.map(|lim| lim.min(blob.size)).unwrap_or(blob.size)
                };
                // Fetch/verify prefix BEFORE allocating backing so WouldBlock leaves zero side effects.
                let prefix = if copy_len > 0 {
                    if local_only {
                        Some(self.cas.read_slice_local_only(blob, 0, copy_len as usize)?)
                    } else {
                        Some(self.cas.read_slice(blob, 0, copy_len as usize, self.fetcher.as_ref())?)
                    }
                } else {
                    None
                };
                let final_est = target_end.max(copy_len);
                let fits_ram = final_est <= INLINE_DIRTY_LIMIT
                    && self.dirty_budget.mem_bytes().saturating_add(final_est) <= self.dirty_mem_limit;
                let backing = if fits_ram {
                    Arc::new(Backing::new_mem(Arc::clone(&self.dirty_budget)))
                } else {
                    Arc::new(Backing::new_disk(
                        self.cas.dirty_dir(),
                        self.backing_seq.fetch_add(1, Ordering::Relaxed),
                        Arc::clone(&self.dirty_budget),
                    )?)
                };
                if let Some(bytes) = prefix {
                    backing.write_all(&bytes)?;
                }
                (backing, blob.size, true)
            }
        };

        let (new_size, res) = f(&backing, old_size)?;
        let mut st = self.state.write().unwrap();
        let view_id = st.inodes.get(&ino).ok_or(FsError::Stale)?.view_id;
        st.mark_view_mutated(view_id);
        let node = st.inodes.get_mut(&ino).ok_or(FsError::Stale)?;
        if let InodeKind::File { state, .. } = &mut node.kind {
            if installed_backing { *state = FileState::Dirty { backing, size: new_size }; }
            else if let FileState::Dirty { size, .. } = state { *size = new_size; }
        }
        meta_update(node);
        Ok((res, node.attr()))
    }

    pub fn write(&self, ino: InodeId, offset: u64, data: &[u8]) -> Result<(usize, Attr), FsError> {
        self.write_inner(ino, offset, data, false)
    }

    /// Structurally network-free local-only write (C27): returns `WouldBlock` if remote CoW hydration
    /// is needed or if another worker currently holds the per-inode `write_lock`.
    pub fn write_local_only(&self, ino: InodeId, offset: u64, data: &[u8]) -> Result<(usize, Attr), FsError> {
        self.write_inner(ino, offset, data, true)
    }

    fn write_inner(&self, ino: InodeId, offset: u64, data: &[u8], local_only: bool) -> Result<(usize, Attr), FsError> {
        let end = offset.checked_add(data.len() as u64).ok_or(FsError::FileTooLarge)?;
        if end > MAX_FILE_SIZE { return Err(FsError::FileTooLarge); }
        if data.is_empty() {
            let st = self.state.read().unwrap();
            let node = st.require_live(ino)?;
            st.require_writable_view(node.view_id)?;
            let InodeKind::File { .. } = &node.kind else { return Err(FsError::IsDir); };
            return Ok((0, node.attr()));
        }
        self.with_dirty_file(
            ino, end, None, offset == 0, local_only,
            |backing, old_size| {
                let n = backing.pwrite(offset, data)?;
                Ok((old_size.max(offset + n as u64), n))
            },
            |node| node.touch_data(TimeSpec::now()),
        )
    }

    pub fn setattr(&self, ino: InodeId, set: SetAttr) -> Result<Attr, FsError> {
        self.setattr_inner(ino, set, false)
    }

    /// Structurally network-free local-only `setattr` (C27/D22-D23): `truncate(0)` and metadata-only
    /// updates complete immediately; non-zero resize on an unhydrated immutable file returns `WouldBlock`.
    pub fn setattr_local_only(&self, ino: InodeId, set: SetAttr) -> Result<Attr, FsError> {
        self.setattr_inner(ino, set, true)
    }

    fn setattr_inner(&self, ino: InodeId, set: SetAttr, local_only: bool) -> Result<Attr, FsError> {
        if let Some(new_size) = set.size {
            if new_size > MAX_FILE_SIZE { return Err(FsError::FileTooLarge); }
            let is_file = matches!(self.state.read().unwrap().require_live(ino)?.kind, InodeKind::File { .. });
            if is_file {
                // Fast path: truncate(0) passes copy_prefix_limit = Some(0) -> ZERO upstream fetch!
                let ((), attr) = self.with_dirty_file(
                    ino, new_size, Some(new_size), false, local_only,
                    |backing, _| { backing.set_len(new_size)?; Ok((new_size, ())) },
                    |node| apply_meta_attrs(node, &set, true),
                )?;
                return Ok(attr);
            }
        }
        let mut st = self.state.write().unwrap();
        let view_id = st.require_live(ino)?.view_id;
        st.require_writable_view(view_id)?;
        st.mark_view_mutated(view_id);
        let node = st.inodes.get_mut(&ino).ok_or(FsError::Stale)?;
        apply_meta_attrs(node, &set, false);
        Ok(node.attr())
    }

    pub fn create(&self, dir_ino: InodeId, name: &[u8], mode: u32) -> Result<(InodeId, Attr), FsError> {
        let (ino, attr, _) = self.create_inner(dir_ino, name, mode, false)?;
        Ok((ino, attr))
    }

    pub fn create_published(&self, dir_ino: InodeId, name: &[u8], mode: u32) -> Result<(InodeId, Attr, Attr), FsError> {
        self.create_inner(dir_ino, name, mode, true)
    }

    fn create_inner(&self, dir_ino: InodeId, name: &[u8], mode: u32, acquire_owner: bool) -> Result<(InodeId, Attr, Attr), FsError> {
        validate_component(name)?;
        // Fast path for XNU neg-dentry bust probes (`O_CREAT|O_EXCL` on already-staged paths):
        // return `AlreadyExists` (or dir validation error) under a shared read lock so bursts of
        // concurrent `neg-bust` probes never contend on the global `state.write()` lock.
        {
            let st = self.state.read().unwrap();
            let (_, d) = st.require_writable_dir(dir_ino)?;
            if d.entries.contains_key(name) {
                return Err(FsError::AlreadyExists);
            }
        }
        let mut st = self.state.write().unwrap();
        let (view_id, d) = st.require_writable_dir(dir_ino)?;
        if d.entries.contains_key(name) { return Err(FsError::AlreadyExists); }
        let fino = st.alloc_ino();
        let backing = Arc::new(Backing::new_mem(Arc::clone(&self.dirty_budget)));
        let now = TimeSpec::now();
        let child = Inode::new(fino, view_id, mode, 1, self.uid, self.gid, now, InodeKind::File {
            state: FileState::Dirty { backing, size: 0 },
            write_lock: Some(Arc::new(Mutex::new(()))),
        });
        if acquire_owner { child.kernel_owners.store(1, Ordering::Release); }
        st.mark_view_mutated(view_id);
        Ok(st.attach_child(Some(&self.neg_entries), dir_ino, name, child, false, now))
    }

    pub fn mkdir(&self, dir_ino: InodeId, name: &[u8], mode: u32) -> Result<(InodeId, Attr), FsError> {
        let (ino, attr, _) = self.mkdir_inner(dir_ino, name, mode, false)?;
        Ok((ino, attr))
    }

    pub fn mkdir_published(&self, dir_ino: InodeId, name: &[u8], mode: u32) -> Result<(InodeId, Attr, Attr), FsError> {
        self.mkdir_inner(dir_ino, name, mode, true)
    }

    fn mkdir_inner(&self, dir_ino: InodeId, name: &[u8], mode: u32, acquire_owner: bool) -> Result<(InodeId, Attr, Attr), FsError> {
        validate_component(name)?;
        // Shared-lock `AlreadyExists` fast path for directory neg-dentry bust probes.
        {
            let st = self.state.read().unwrap();
            let (_, d) = st.require_writable_dir(dir_ino)?;
            if d.entries.contains_key(name) {
                return Err(FsError::AlreadyExists);
            }
        }
        let mut st = self.state.write().unwrap();
        let (view_id, d) = st.require_writable_dir(dir_ino)?;
        if d.entries.contains_key(name) { return Err(FsError::AlreadyExists); }
        let sub = st.alloc_ino();
        let now = TimeSpec::now();
        let child = Inode::new(sub, view_id, mode, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(dir_ino)));
        if acquire_owner { child.kernel_owners.store(1, Ordering::Release); }
        st.mark_view_mutated(view_id);
        Ok(st.attach_child(Some(&self.neg_entries), dir_ino, name, child, true, now))
    }

    pub fn symlink(&self, dir_ino: InodeId, name: &[u8], target: &[u8]) -> Result<(InodeId, Attr), FsError> {
        let (ino, attr, _) = self.symlink_inner(dir_ino, name, target, false)?;
        Ok((ino, attr))
    }

    pub fn symlink_published(&self, dir_ino: InodeId, name: &[u8], target: &[u8]) -> Result<(InodeId, Attr, Attr), FsError> {
        self.symlink_inner(dir_ino, name, target, true)
    }

    fn symlink_inner(&self, dir_ino: InodeId, name: &[u8], target: &[u8], acquire_owner: bool) -> Result<(InodeId, Attr, Attr), FsError> {
        validate_component(name)?;
        if target.len() > MAX_SYMLINK_TARGET { return Err(FsError::NameTooLong); }
        if target.is_empty() || target.contains(&0) { return Err(FsError::InvalidInput); }
        let mut st = self.state.write().unwrap();
        let (view_id, d) = st.require_writable_dir(dir_ino)?;
        if d.entries.contains_key(name) { return Err(FsError::AlreadyExists); }
        let sino = st.alloc_ino();
        let now = TimeSpec::now();
        let child = Inode::new(sino, view_id, 0o777, 1, self.uid, self.gid, now, InodeKind::Symlink { target: target.to_vec() });
        if acquire_owner { child.kernel_owners.store(1, Ordering::Release); }
        st.mark_view_mutated(view_id);
        Ok(st.attach_child(Some(&self.neg_entries), dir_ino, name, child, false, now))
    }

    /// Unified single-lock guarded removal (M4/E32, M1/E8): checks type requirements BEFORE mutation
    /// so wrong-type `remove`/`rmdir` never mutates namespace, and detaches via `detach_inode`.
    fn remove_inner(
        &self,
        dir_ino: InodeId,
        name: &[u8],
        expected_ino: Option<InodeId>,
        kind: RemoveKind,
    ) -> Result<(Attr, Attr, bool), FsError> {
        validate_component(name)?;
        let (detached_neg, dropped_node, target_attr, parent_attr, was_dir) = {
            let mut st = self.state.write().unwrap();
            let (view_id, d) = st.require_writable_dir(dir_ino)?;
            let cino = d.entries.get(name).ok_or(FsError::NotFound)?.0;
            if let Some(exp) = expected_ino
                && cino != exp
            {
                return Err(FsError::Stale);
            }
            let was_dir = match (&st.require_live(cino)?.kind, kind) {
                (InodeKind::Dir(_), RemoveKind::NonDir) => return Err(FsError::IsDir),
                (InodeKind::Dir(cd), RemoveKind::EmptyDir | RemoveKind::Any) if !cd.entries.is_empty() => {
                    return Err(FsError::NotEmpty);
                }
                (InodeKind::Dir(_), RemoveKind::EmptyDir | RemoveKind::Any) => true,
                (_, RemoveKind::EmptyDir) => return Err(FsError::NotDir),
                (_, RemoveKind::NonDir | RemoveKind::Any) => false,
            };
            let now = TimeSpec::now();
            let parent = st.inodes.get_mut(&dir_ino).unwrap();
            if let InodeKind::Dir(d) = &mut parent.kind { d.remove(name); }
            if was_dir { parent.nlink = parent.nlink.saturating_sub(1); }
            parent.touch_data(now);
            let parent_attr = parent.attr();
            st.mark_view_mutated(view_id);
            let detached_neg = {
                let mut neg = self.neg_entries.lock().unwrap();
                let det = if was_dir { neg.detach_dir(cino) } else { None };
                neg.insert(dir_ino, name);
                det
            };
            let (t_attr, dropped) = st.detach_inode(cino, now);
            (detached_neg, dropped, t_attr.unwrap(), parent_attr, was_dir)
        };
        // C10: purge detached seqs in bounded chunks & drop outside state.write().
        self.purge_detached_neg_dir(detached_neg);
        drop(dropped_node);
        Ok((target_attr, parent_attr, was_dir))
    }

    /// Identity-validated atomic remove/rmdir (C26/D14): verifies `cino == expected_ino` and derives
    /// file-vs-dir type under the single mutation write lock, returning `(removed_attr, parent_attr, was_dir)`.
    pub fn remove_expected(
        &self,
        dir_ino: InodeId,
        name: &[u8],
        expected_ino: Option<InodeId>,
    ) -> Result<(Attr, Attr, bool), FsError> {
        self.remove_inner(dir_ino, name, expected_ino, RemoveKind::Any)
    }

    pub fn remove(&self, dir_ino: InodeId, name: &[u8]) -> Result<Attr, FsError> {
        self.remove_inner(dir_ino, name, None, RemoveKind::NonDir).map(|(_, p, _)| p)
    }

    pub fn rmdir(&self, dir_ino: InodeId, name: &[u8]) -> Result<Attr, FsError> {
        self.remove_inner(dir_ino, name, None, RemoveKind::EmptyDir).map(|(_, p, _)| p)
    }

    pub fn rename(&self, from_dir: InodeId, from_name: &[u8], to_dir: InodeId, to_name: &[u8]) -> Result<(), FsError> {
        self.rename_expected(from_dir, from_name, None, to_dir, to_name, None).map(|_| ())
    }

    /// Identity-validated atomic rename returning final attributes in one lock (C26/D15-D16).
    /// - `expected_src`: if `Some(id)`, rejects stale rename if `from_dir/from_name` is no longer `id`.
    /// - `expected_dst`: if `Some(opt_id)`, rejects stale rename if `to_dir/to_name` does not match `opt_id`.
    pub fn rename_expected(
        &self,
        from_dir: InodeId,
        from_name: &[u8],
        expected_src: Option<InodeId>,
        to_dir: InodeId,
        to_name: &[u8],
        expected_dst: Option<Option<InodeId>>,
    ) -> Result<RenameAttrs, FsError> {
        validate_component(from_name)?;
        validate_component(to_name)?;
        let (attrs, replaced, detached_neg) = {
            let mut st = self.state.write().unwrap();
            let (fvid, fd) = st.require_writable_dir(from_dir)?;
            let src_ino = fd.entries.get(from_name).ok_or(FsError::NotFound)?.0;
            if let Some(exp_src) = expected_src
                && src_ino != exp_src
            {
                return Err(FsError::Stale);
            }
            let (tvid, td) = st.require_writable_dir(to_dir)?;
            if fvid != tvid { return Err(FsError::CrossDevice); } // B25
            let dst_opt = td.entries.get(to_name).map(|&(i, _)| i);
            if (from_dir == to_dir && from_name == to_name) || dst_opt == Some(src_ino) {
                let item = st.require_live(src_ino)?.attr();
                let s_attr = st.require_live(from_dir)?.attr();
                let d_attr = st.require_live(to_dir)?.attr();
                return Ok(RenameAttrs { item, src_dir: s_attr, dst_dir: d_attr, replaced: None });
            }
            if let Some(exp_dst) = expected_dst
                && dst_opt != exp_dst
            {
                return Err(FsError::Stale);
            }
            let src_is_dir = matches!(st.require_live(src_ino)?.kind, InodeKind::Dir(_));
            if src_is_dir && st.is_ancestor(src_ino, to_dir) { return Err(FsError::InvalidInput); } // B26
            let mut dst_is_dir = false;
            if let Some(dst_ino) = dst_opt {
                let dnode = st.require_live(dst_ino)?;
                match &dnode.kind {
                    InodeKind::Dir(_) if !src_is_dir => return Err(FsError::IsDir),
                    InodeKind::Dir(dd) if !dd.entries.is_empty() => return Err(FsError::NotEmpty),
                    InodeKind::Dir(_) => dst_is_dir = true,
                    _ if src_is_dir => return Err(FsError::NotDir),
                    _ => {}
                }
            }
            let now = TimeSpec::now();
            let fnode = st.inodes.get_mut(&from_dir).unwrap();
            if let InodeKind::Dir(d) = &mut fnode.kind { d.remove(from_name); }
            if src_is_dir && from_dir != to_dir { fnode.nlink = fnode.nlink.saturating_sub(1); }
            if from_dir != to_dir { fnode.touch_data(now); }

            let (replaced_attr, removed_dst) = if let Some(dst_ino) = dst_opt {
                let tnode = st.inodes.get_mut(&to_dir).unwrap();
                if let InodeKind::Dir(d) = &mut tnode.kind { d.remove(to_name); }
                if dst_is_dir { tnode.nlink = tnode.nlink.saturating_sub(1); }
                st.detach_inode(dst_ino, now)
            } else {
                (None, None)
            };
            let tnode = st.inodes.get_mut(&to_dir).unwrap();
            if let InodeKind::Dir(d) = &mut tnode.kind { d.insert(to_name, src_ino); }
            if src_is_dir && from_dir != to_dir { tnode.nlink += 1; }
            tnode.touch_data(now);
            if src_is_dir
                && let Some(Inode { kind: InodeKind::Dir(sd), .. }) = st.inodes.get_mut(&src_ino)
            {
                sd.parent = to_dir;
            }
            if let Some(sn) = st.inodes.get_mut(&src_ino) {
                sn.parent_ino = to_dir;
                sn.touch_meta(now);
            }
            st.mark_view_mutated(fvid);
            let detached_neg = {
                let mut neg = self.neg_entries.lock().unwrap();
                let det = if dst_is_dir && let Some(dst_ino) = dst_opt {
                    neg.detach_dir(dst_ino)
                } else {
                    None
                };
                // C18: remove destination negative BEFORE inserting source negative to avoid spurious eviction!
                neg.remove(to_dir, to_name);
                neg.insert(from_dir, from_name);
                det
            };
            // Capture final surviving attributes AFTER the complete mutation (D16).
            let item = st.require_live(src_ino)?.attr();
            let s_attr = st.require_live(from_dir)?.attr();
            let d_attr = if from_dir == to_dir { s_attr } else { st.require_live(to_dir)?.attr() };
            (RenameAttrs { item, src_dir: s_attr, dst_dir: d_attr, replaced: replaced_attr }, removed_dst, detached_neg)
        };
        self.purge_detached_neg_dir(detached_neg);
        drop(replaced);
        Ok(attrs)
    }

    pub fn readdir(&self, dir_ino: InodeId, cookie: u64, max_entries: usize) -> Result<(Vec<DirListEntry>, bool, Attr), FsError> {
        let st = self.state.read().unwrap();
        let dir = st.require_live(dir_ino)?;
        let InodeKind::Dir(d) = &dir.kind else { return Err(FsError::NotDir); };
        // E36: Reject provably impossible cookies (>= next_cookie never issued) while preserving deleted-entry continuation.
        if cookie >= d.next_cookie { return Err(FsError::InvalidInput); }
        let mut out = Vec::new();
        let mut iter = d.by_cookie.range((Bound::Excluded(cookie), Bound::Unbounded));
        while out.len() < max_entries {
            let Some((&c, name)) = iter.next() else { break; };
            let cino = d.entries[name].0;
            let cattr = st.require_live(cino)?.attr();
            out.push(DirListEntry { name: name.to_vec(), ino: cino, cookie: c, attr: cattr });
        }
        Ok((out, iter.next().is_none(), dir.attr()))
    }

    /// Names-only bounded directory snapshot (`attributes == nil`), avoiding full `Attr` construction
    /// and emitting synthetic `.` (cookie 1) and `..` (cookie 2) when `include_dots` is true (D5/D7).
    /// Real entries shift by `+2` when `include_dots` is true so B20 monotonic continuation is exact.
    pub fn readdir_names(
        &self,
        dir_ino: InodeId,
        cookie: u64,
        max_entries: usize,
        include_dots: bool,
    ) -> Result<(Vec<DirNameEntry>, bool, u64), FsError> {
        let st = self.state.read().unwrap();
        let dir = st.require_live(dir_ino)?;
        let InodeKind::Dir(d) = &dir.kind else { return Err(FsError::NotDir); };
        let cookie_shift = if include_dots { 2u64 } else { 0u64 };
        // E36: Reject provably impossible continuation cookies (>= next_cookie + shift).
        if cookie >= d.next_cookie.saturating_add(cookie_shift) { return Err(FsError::InvalidInput); }
        let mut out = Vec::with_capacity(max_entries.min(d.by_cookie.len() + 2));
        if include_dots {
            if cookie < 1 && out.len() < max_entries {
                out.push(DirNameEntry { name: Arc::from(&b"."[..]), ino: dir_ino, ftype: FileType::Dir, cookie: 1 });
            }
            if cookie < 2 && out.len() < max_entries {
                out.push(DirNameEntry { name: Arc::from(&b".."[..]), ino: d.parent, ftype: FileType::Dir, cookie: 2 });
            }
        }
        let raw_cookie = cookie.saturating_sub(cookie_shift);
        let mut iter = d.by_cookie.range((Bound::Excluded(raw_cookie), Bound::Unbounded));
        while out.len() < max_entries {
            let Some((&c, name)) = iter.next() else { break; };
            let cino = d.entries[name].0;
            let ftype = match &st.require_live(cino)?.kind {
                InodeKind::Dir(_) => FileType::Dir,
                InodeKind::File { .. } => FileType::Reg,
                InodeKind::Symlink { .. } => FileType::Symlink,
            };
            out.push(DirNameEntry {
                name: Arc::clone(name),
                ino: cino,
                ftype,
                cookie: c.saturating_add(cookie_shift),
            });
        }
        let eof = if include_dots && out.last().is_some_and(|e| e.cookie < 2) {
            false
        } else {
            iter.next().is_none()
        };
        Ok((out, eof, dir.rev.max(1)))
    }

    /// Mechanical structural invariant checker (L2 + M1/E10 strict `reachable ⊎ detached` partition).
    pub fn check_invariants(&self) -> Result<(), String> {
        let st = self.state.read().unwrap();
        let root = st.inodes.get(&ROOT_INO).ok_or("missing root")?;
        if !matches!(root.kind, InodeKind::Dir(ref d) if d.parent == ROOT_INO) {
            return Err("root not self-parented dir".into());
        }
        let (mut visited, mut stack) = (HashSet::new(), vec![(ROOT_INO, ROOT_INO)]);
        while let Some((ino, exp_parent)) = stack.pop() {
            if !visited.insert(ino) { return Err(format!("cycle/shared inode {ino}")); }
            let node = st.inodes.get(&ino).ok_or_else(|| format!("dangling inode {ino}"))?;
            if node.nlink == 0 { return Err(format!("reachable inode {ino} has nlink == 0")); }
            if node.parent_ino != exp_parent { return Err(format!("inode {ino} parent_ino mismatch")); }
            if node.view_id != ROOT_VIEW && st.views.get(&node.view_id).is_none_or(|v| v.retired) {
                return Err(format!("retired inode {ino} reachable"));
            }
            if let InodeKind::Dir(d) = &node.kind {
                if d.parent != exp_parent { return Err(format!("dir {ino} parent mismatch")); }
                if d.entries.len() != d.by_cookie.len() { return Err(format!("dir {ino} cookie map skew")); }
                let mut subdirs = 0u32;
                for (name, &(cino, cookie)) in &d.entries {
                    validate_component(name).map_err(|_| format!("invalid name {:?}", name))?;
                    if d.by_cookie.get(&cookie) != Some(name) { return Err(format!("cookie mismatch in {ino}")); }
                    if matches!(st.inodes.get(&cino).ok_or("dangling child")?.kind, InodeKind::Dir(_)) { subdirs += 1; }
                    stack.push((cino, ino));
                }
                if node.nlink != 2 + subdirs { return Err(format!("dir {ino} nlink mismatch")); }
            }
        }
        // E10: Verify strict partition `all_inodes = reachable ⊎ detached`.
        let mut detached_seen = HashSet::new();
        for (&vid, set) in &st.detached_by_view {
            if !set.is_empty() && st.views.get(&vid).is_none_or(|v| v.retired) {
                return Err(format!("detached inodes under retired/missing view {vid}"));
            }
            for &ino in set {
                if visited.contains(&ino) { return Err(format!("inode {ino} both reachable and detached")); }
                if !detached_seen.insert(ino) { return Err(format!("detached inode {ino} in multiple views")); }
                let node = st.inodes.get(&ino).ok_or_else(|| format!("missing detached inode {ino}"))?;
                if node.view_id != vid { return Err(format!("detached inode {ino} view mismatch")); }
                if node.nlink != 0 { return Err(format!("detached inode {ino} has nlink {}", node.nlink)); }
                if node.kernel_owners.load(Ordering::Acquire) == 0 {
                    return Err(format!("detached inode {ino} has zero kernel_owners"));
                }
                if let InodeKind::Dir(d) = &node.kind {
                    if !d.entries.is_empty() || !d.by_cookie.is_empty() {
                        return Err(format!("detached dir {ino} not empty"));
                    }
                    if d.parent != ino { return Err(format!("detached dir {ino} not self-parented")); }
                }
            }
        }
        if visited.len() + detached_seen.len() != st.inodes.len() {
            return Err(format!("orphan inodes: {} + {} != {}", visited.len(), detached_seen.len(), st.inodes.len()));
        }
        Ok(())
    }
}

fn apply_meta_attrs(node: &mut Inode, set: &SetAttr, data_changed: bool) {
    let now = TimeSpec::now();
    if let Some(m) = set.mode { node.mode = m & 0o777; }
    if let Some(at) = set.atime { node.atime = at; }
    if let Some(mt) = set.mtime { node.mtime = mt; } else if data_changed { node.mtime = now; }
    node.touch_meta(now);
}

fn validate_component(name: &[u8]) -> Result<(), FsError> {
    if name.len() > 255 {
        return Err(FsError::NameTooLong);
    }
    if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') || name.contains(&0) {
        return Err(FsError::InvalidInput);
    }
    Ok(())
}

fn split_rel_path(path: &[u8]) -> Result<Vec<Vec<u8>>, FsError> {
    if path.is_empty() || path[0] == b'/' || path[path.len() - 1] == b'/' { return Err(FsError::InvalidInput); }
    path.split(|&b| b == b'/').map(|p| { validate_component(p)?; Ok(p.to_vec()) }).collect()
}

/// Borrowed validation returning `(parent_rel, leaf)` with zero heap allocations (M2/E22).
fn split_parent_leaf_borrowed(path: &[u8]) -> Result<(&[u8], &[u8]), FsError> {
    if path.is_empty() || path[0] == b'/' || path[path.len() - 1] == b'/' { return Err(FsError::InvalidInput); }
    for comp in path.split(|&b| b == b'/') {
        validate_component(comp)?;
    }
    match path.iter().rposition(|&b| b == b'/') {
        Some(idx) => Ok((&path[..idx], &path[idx + 1..])),
        None => Ok((b"", path)),
    }
}
