use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::ops::Bound;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::tcb::cas::{io_err, BlobId, CasStore, Fetcher, MAX_FILE_SIZE};

pub type InodeId = u64;
pub type ViewId = u64;

const ROOT_INO: InodeId = 1;
const ROOT_VIEW: ViewId = 0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsError {
    NotFound, AlreadyExists, NotDir, IsDir, NotEmpty, ReadOnly, CrossDevice,
    InvalidInput, PermissionDenied, Stale, NotSupported, ViewNotFrozen,
    IntegrityMismatch, Io(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeSpec { pub sec: u32, pub nsec: u32 }

impl TimeSpec {
    pub fn now() -> Self {
        let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        Self { sec: d.as_secs().min(u32::MAX as u64) as u32, nsec: d.subsec_nanos() }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileType { Dir, Reg, Symlink }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attr {
    pub ino: InodeId, pub ftype: FileType, pub mode: u32, pub nlink: u32,
    pub uid: u32, pub gid: u32, pub size: u64,
    pub atime: TimeSpec, pub mtime: TimeSpec, pub ctime: TimeSpec, pub rev: u64,
}

#[derive(Debug, Clone, Default)]
pub struct SetAttr {
    pub mode: Option<u32>, pub size: Option<u64>,
    pub atime: Option<TimeSpec>, pub mtime: Option<TimeSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestEntry {
    File { blob: BlobId, executable: bool },
    Symlink { target: Vec<u8> },
    Dir,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest { pub entries: BTreeMap<Vec<u8>, ManifestEntry> }

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarvestScope { All, Declared(Vec<Vec<u8>>) }

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirListEntry { pub name: Vec<u8>, pub ino: InodeId, pub cookie: u64 }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateMode { Unchecked, Guarded, Exclusive([u8; 8]) }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewState { Active { writable: bool }, Frozen, Retired }

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathStat {
    File { blob: Option<BlobId>, size: u64 },
    Symlink { target: Vec<u8> },
    Dir,
}

const INLINE_DIRTY_LIMIT: u64 = 256 * 1024; // Per-file RAM threshold (<=256 KiB); larger spills to APFS.
const MAX_TOTAL_DIRTY_MEM: u64 = 256 * 1024 * 1024; // Global in-RAM dirty cap (256 MiB); excess spills to APFS.
pub const NEG_ENTRIES_CAP: usize = 262_144; // > kern.maxvnodes; FIFO-evicting so fresh ENOENTs are never dropped.

/// Bounded O(1)-amortized FIFO negative-lookup tracker.
/// Strictly dominates XNU's negative namecache so recent ENOENTs are never silently dropped when full.
struct NegTracker {
    set: HashSet<(InodeId, Vec<u8>)>,
    order: VecDeque<(InodeId, Vec<u8>)>,
    cap: usize,
    evicted: u64,
}

impl NegTracker {
    fn new(cap: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
            evicted: 0,
        }
    }

    fn len(&self) -> usize {
        self.set.len()
    }

    fn insert(&mut self, key: (InodeId, Vec<u8>)) {
        if self.set.contains(&key) {
            return;
        }
        while self.set.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                if self.set.remove(&old) {
                    self.evicted += 1;
                }
            } else {
                break;
            }
        }
        self.set.insert(key.clone());
        self.order.push_back(key);
        if self.order.len() > self.cap.saturating_mul(2) {
            let set = &self.set;
            self.order.retain(|k| set.contains(k));
        }
    }

    fn remove(&mut self, key: &(InodeId, Vec<u8>)) -> bool {
        self.set.remove(key)
    }

    fn remove_dir(&mut self, dir_ino: InodeId) {
        self.set.retain(|(d, _)| *d != dir_ino);
        self.order.retain(|(d, _)| *d != dir_ino);
    }

    fn retain_not_in(&mut self, dropped: &HashSet<InodeId>) {
        self.set.retain(|(d, _)| !dropped.contains(d));
        self.order.retain(|(d, _)| !dropped.contains(d));
    }
}

#[derive(Default)]
struct DirtyBudget {
    mem_bytes: AtomicU64,
    disk_files: AtomicU64,
    spills: AtomicU64,
}

impl DirtyBudget {
    fn adjust_mem(&self, old: u64, new: u64) {
        if new >= old {
            self.mem_bytes.fetch_add(new - old, Ordering::Relaxed);
        } else {
            self.mem_bytes.fetch_sub(old - new, Ordering::Relaxed);
        }
    }
    fn mem_bytes(&self) -> u64 {
        self.mem_bytes.load(Ordering::Relaxed)
    }
}

/// Private writable storage for a Dirty inode:
/// - `Mem`: zero APFS syscalls for small ephemeral files (.params, manifests, tiny .o) within global 256 MiB cap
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
        OpenOptions::new().write(true).create_new(true).open(&path).map_err(io_err)?;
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
                let mut f = OpenOptions::new().write(true).truncate(true).open(path).map_err(io_err)?;
                f.write_all(data).map_err(io_err)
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
                let f = OpenOptions::new().write(true).open(path).map_err(io_err)?;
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

    fn pread(&self, offset: u64, len: usize, logical_size: u64) -> Result<Vec<u8>, FsError> {
        if offset >= logical_size || len == 0 { return Ok(Vec::new()); }
        let want = (logical_size - offset).min(len as u64) as usize;
        match &self.store {
            DirtyStore::Mem(v) => {
                let g = v.lock().unwrap();
                let off = offset as usize;
                let mut out = vec![0u8; want];
                if off < g.len() {
                    let avail = (g.len() - off).min(want);
                    out[..avail].copy_from_slice(&g[off..off + avail]);
                }
                Ok(out)
            }
            DirtyStore::Disk(path) => {
                let f = File::open(path).map_err(io_err)?;
                let mut out = vec![0u8; want];
                let mut done = 0usize;
                while done < want {
                    let n = f.read_at(&mut out[done..], offset + done as u64).map_err(io_err)?;
                    if n == 0 { break; }
                    done += n;
                }
                Ok(out)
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
                OpenOptions::new().write(true).open(path).map_err(io_err)?.set_len(new_size).map_err(io_err)
            }
        }
    }

    fn is_mem(&self) -> bool {
        matches!(self.store, DirtyStore::Mem(_))
    }

    fn snapshot_mem(&self) -> Option<Vec<u8>> {
        match &self.store {
            DirtyStore::Mem(v) => Some(v.lock().unwrap().clone()),
            DirtyStore::Disk(_) => None,
        }
    }

    fn seal_into_cas(&self, cas: &CasStore, logical_size: u64) -> Result<BlobId, FsError> {
        match &self.store {
            DirtyStore::Mem(v) => {
                let mut g = v.lock().unwrap();
                if (g.len() as u64) < logical_size { g.resize(logical_size as usize, 0); }
                cas.put_bytes(&g[..logical_size as usize])
            }
            DirtyStore::Disk(path) => {
                let mut f = File::open(path).map_err(io_err)?;
                cas.put_reader(&mut f)
            }
        }
    }
}

impl Drop for Backing {
    fn drop(&mut self) {
        match &self.store {
            DirtyStore::Mem(_) => self.update_tracked_mem(0),
            DirtyStore::Disk(path) => {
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

struct DirData {
    parent: InodeId,
    entries: BTreeMap<Vec<u8>, (InodeId, u64)>,
    by_cookie: BTreeMap<u64, Vec<u8>>, // B20: stable non-reused cookies
    next_cookie: u64,
}

impl DirData {
    fn new(parent: InodeId) -> Self {
        Self { parent, entries: BTreeMap::new(), by_cookie: BTreeMap::new(), next_cookie: 1 }
    }
    fn insert(&mut self, name: Vec<u8>, ino: InodeId) -> u64 {
        let c = self.next_cookie;
        self.next_cookie += 1;
        self.entries.insert(name.clone(), (ino, c));
        self.by_cookie.insert(c, name);
        c
    }
    fn remove(&mut self, name: &[u8]) -> Option<InodeId> {
        let (ino, c) = self.entries.remove(name)?;
        self.by_cookie.remove(&c);
        Some(ino)
    }
}

enum InodeKind {
    Dir(DirData),
    File { state: FileState, write_lock: Arc<Mutex<()>>, exclusive_verf: Option<[u8; 8]> },
    Symlink { target: Vec<u8> },
}

struct Inode {
    ino: InodeId, view_id: ViewId, mode: u32, nlink: u32, uid: u32, gid: u32,
    atime: TimeSpec, mtime: TimeSpec, ctime: TimeSpec, rev: u64, kind: InodeKind,
}

impl Inode {
    fn new(ino: InodeId, view_id: ViewId, mode: u32, nlink: u32, uid: u32, gid: u32, now: TimeSpec, kind: InodeKind) -> Self {
        Self { ino, view_id, mode: mode & 0o777, nlink, uid, gid, atime: now, mtime: now, ctime: now, rev: 1, kind }
    }
    fn attr(&self) -> Attr {
        let (ftype, size) = match &self.kind {
            InodeKind::Dir(d) => (FileType::Dir, d.entries.len() as u64),
            InodeKind::File { state, .. } => (FileType::Reg, match state {
                FileState::Immutable(b) => b.size,
                FileState::Dirty { size, .. } => *size,
            }),
            InodeKind::Symlink { target } => (FileType::Symlink, target.len() as u64),
        };
        Attr { ino: self.ino, ftype, mode: self.mode, nlink: self.nlink, uid: self.uid, gid: self.gid, size, atime: self.atime, mtime: self.mtime, ctime: self.ctime, rev: self.rev }
    }
    fn touch_meta(&mut self, now: TimeSpec) { self.ctime = now; self.rev += 1; }
    fn touch_data(&mut self, now: TimeSpec) { self.mtime = now; self.ctime = now; self.rev += 1; }
}

struct ViewMeta { name: Vec<u8>, root_ino: InodeId, state: ViewState, active_mutations: usize }

struct State {
    next_ino: InodeId,
    next_view: ViewId,
    views: HashMap<ViewId, ViewMeta>,
    inodes: HashMap<InodeId, Inode>,
    /// Exact `(dir_ino, name)` pairs for which VFS `lookup` returned `ENOENT`
    /// (or which were unlinked/rmdir'd/renamed away) and have not yet been re-created via VFS.
    /// FIFO-evicting so recent ENOENTs are never dropped.
    neg_entries: NegTracker,
    /// Monotonic sequence bumped atomically under `State` lock whenever out-of-band staging
    /// produces one or more XNU negative-dentry bust paths (linearizes parallel StageArtifacts RPCs).
    bust_seq: u64,
}

impl State {
    fn alloc_ino(&mut self) -> InodeId { let id = self.next_ino; self.next_ino += 1; id }

    fn require_live(&self, ino: InodeId) -> Result<&Inode, FsError> {
        let node = self.inodes.get(&ino).ok_or(FsError::Stale)?;
        if node.view_id != ROOT_VIEW {
            let v = self.views.get(&node.view_id).ok_or(FsError::Stale)?;
            if matches!(v.state, ViewState::Retired) { return Err(FsError::Stale); }
        }
        Ok(node)
    }

    fn require_writable_view(&self, view_id: ViewId) -> Result<(), FsError> {
        if view_id == ROOT_VIEW { return Err(FsError::ReadOnly); }
        match self.views.get(&view_id).ok_or(FsError::Stale)?.state {
            ViewState::Active { writable: true } => Ok(()),
            ViewState::Active { writable: false } | ViewState::Frozen => Err(FsError::ReadOnly),
            ViewState::Retired => Err(FsError::Stale),
        }
    }

    fn require_writable_dir(&self, dir_ino: InodeId) -> Result<&DirData, FsError> {
        let dir = self.require_live(dir_ino)?;
        if (dir.mode & 0o200) == 0 { return Err(FsError::PermissionDenied); }
        match &dir.kind { InodeKind::Dir(d) => Ok(d), _ => Err(FsError::NotDir) }
    }

    fn attach_child(&mut self, dir_ino: InodeId, name: Vec<u8>, child: Inode, is_dir: bool, now: TimeSpec) -> (InodeId, Attr) {
        let cid = child.ino;
        let attr = child.attr();
        self.neg_entries.remove(&(dir_ino, name.clone()));
        self.inodes.insert(cid, child);
        let parent = self.inodes.get_mut(&dir_ino).unwrap();
        if let InodeKind::Dir(d) = &mut parent.kind { d.insert(name, cid); }
        if is_dir { parent.nlink += 1; }
        parent.touch_data(now);
        (cid, attr)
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

/// Result of an out-of-band staging operation (e.g. Bazel ROS `StageArtifacts`),
/// carrying the directories and any replaced inode whose kernel caches must be invalidated.
/// Read-only saturation snapshot for SRE observability (zero mutation, O(1)).
#[derive(Debug, Clone, Copy)]
pub struct CoreSnapshot {
    pub active_views: usize,
    pub inodes_total: usize,
    pub neg_entries_tracked: usize,
    pub neg_entries_cap: usize,
    pub neg_entries_evicted: u64,
    pub cas_verified_blobs: usize,
    pub dirty_mem_bytes: u64,
    pub dirty_mem_cap_bytes: u64,
    pub dirty_disk_files: u64,
    pub dirty_spills_total: u64,
}

#[derive(Debug, Clone)]
pub struct StageOutcome {
    pub ino: InodeId,
    pub mutated_dirs: Vec<InodeId>,
    pub replaced_ino: Option<InodeId>,
    /// Exact view-relative entry paths (shallowest-first) where XNU may hold a stale negative dentry.
    pub neg_hit_rel_paths: Vec<Vec<u8>>,
    /// Sequence allocated for this stage's `neg_hit_rel_paths` (if non-empty).
    pub assigned_bust_seq: Option<u64>,
    /// Latest `bust_seq` in `FsCore` observed atomically with this stage (must complete before replying).
    pub observed_bust_seq: u64,
}

pub struct FsCore {
    cas: Arc<CasStore>,
    fetcher: Arc<dyn Fetcher>,
    uid: u32,
    gid: u32,
    backing_seq: AtomicU64,
    dirty_budget: Arc<DirtyBudget>,
    state: Mutex<State>,
    quiesce_cv: Condvar,
}

/// RAII guard ensuring `freeze_view` drains all in-flight mutations on a view (B05, B06).
struct MutationGuard<'a> { core: &'a FsCore, view_id: ViewId }
impl Drop for MutationGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.core.state.lock().unwrap();
        if let Some(v) = st.views.get_mut(&self.view_id) {
            v.active_mutations = v.active_mutations.saturating_sub(1);
            if v.active_mutations == 0 { self.core.quiesce_cv.notify_all(); }
        }
    }
}

impl FsCore {
    pub fn new(cas: Arc<CasStore>, fetcher: Arc<dyn Fetcher>, uid: u32, gid: u32) -> Self {
        let now = TimeSpec::now();
        let mut inodes = HashMap::new();
        inodes.insert(ROOT_INO, Inode::new(ROOT_INO, ROOT_VIEW, 0o555, 2, uid, gid, now, InodeKind::Dir(DirData::new(ROOT_INO))));
        Self {
            cas, fetcher, uid, gid, backing_seq: AtomicU64::new(1),
            dirty_budget: Arc::new(DirtyBudget::default()),
            state: Mutex::new(State {
                next_ino: ROOT_INO + 1,
                next_view: 1,
                views: HashMap::new(),
                inodes,
                neg_entries: NegTracker::new(NEG_ENTRIES_CAP),
                bust_seq: 0,
            }),
            quiesce_cv: Condvar::new(),
        }
    }

    pub fn with_neg_cap(self, cap: usize) -> Self {
        self.state.lock().unwrap().neg_entries = NegTracker::new(cap);
        self
    }

    pub fn root_ino(&self) -> InodeId { ROOT_INO }

    pub fn telemetry_snapshot(&self) -> CoreSnapshot {
        let st = self.state.lock().unwrap();
        let active_views = st
            .views
            .values()
            .filter(|v| !matches!(v.state, ViewState::Retired))
            .count();
        CoreSnapshot {
            active_views,
            inodes_total: st.inodes.len(),
            neg_entries_tracked: st.neg_entries.len(),
            neg_entries_cap: st.neg_entries.cap,
            neg_entries_evicted: st.neg_entries.evicted,
            cas_verified_blobs: self.cas.verified_count(),
            dirty_mem_bytes: self.dirty_budget.mem_bytes(),
            dirty_mem_cap_bytes: MAX_TOTAL_DIRTY_MEM,
            dirty_disk_files: self.dirty_budget.disk_files.load(Ordering::Relaxed),
            dirty_spills_total: self.dirty_budget.spills.load(Ordering::Relaxed),
        }
    }

    fn begin_mutation(&self, ino: InodeId) -> Result<(ViewId, MutationGuard<'_>), FsError> {
        let mut st = self.state.lock().unwrap();
        let view_id = st.require_live(ino)?.view_id;
        st.require_writable_view(view_id)?;
        st.views.get_mut(&view_id).unwrap().active_mutations += 1;
        Ok((view_id, MutationGuard { core: self, view_id }))
    }

    // ---- Control-Plane View Lifecycle (project / freeze / harvest / drop) ----

    pub fn project_view(&self, name: &[u8], manifest: &Manifest, writable: bool) -> Result<ViewId, FsError> {
        validate_component(name)?;
        let parsed = validate_manifest(manifest)?; // B30: full pre-validation before any state mutation
        let mut st = self.state.lock().unwrap();
        if let InodeKind::Dir(root_d) = &st.inodes.get(&ROOT_INO).unwrap().kind {
            if root_d.entries.contains_key(name) { return Err(FsError::AlreadyExists); }
        }
        let now = TimeSpec::now();
        let view_id = st.next_view;
        st.next_view += 1;
        let view_root = st.alloc_ino();
        let dir_mode = if writable { 0o755 } else { 0o555 };
        let mut new_inodes = HashMap::new();
        new_inodes.insert(view_root, Inode::new(view_root, view_id, dir_mode, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(ROOT_INO))));

        let ensure_sub = |nodes: &mut HashMap<InodeId, Inode>, st: &mut State, parent: InodeId, comp: &[u8]| -> InodeId {
            if let InodeKind::Dir(d) = &nodes.get(&parent).unwrap().kind {
                if let Some(&(existing, _)) = d.entries.get(comp) { return existing; }
            }
            let sub = st.alloc_ino();
            let p = nodes.get_mut(&parent).unwrap();
            if let InodeKind::Dir(d) = &mut p.kind { d.insert(comp.to_vec(), sub); }
            p.nlink += 1;
            nodes.insert(sub, Inode::new(sub, view_id, dir_mode, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(parent))));
            sub
        };

        for (comps, entry) in parsed {
            let mut cur = view_root;
            for c in &comps[..comps.len() - 1] { cur = ensure_sub(&mut new_inodes, &mut st, cur, c); }
            let leaf = comps.last().unwrap().clone();
            match entry {
                ManifestEntry::Dir => { ensure_sub(&mut new_inodes, &mut st, cur, &leaf); }
                ManifestEntry::File { blob, executable } => {
                    let fino = st.alloc_ino();
                    let mode = match (writable, executable) {
                        (true, true) => 0o755, (true, false) => 0o644,
                        (false, true) => 0o555, (false, false) => 0o444,
                    };
                    if let InodeKind::Dir(d) = &mut new_inodes.get_mut(&cur).unwrap().kind { d.insert(leaf, fino); }
                    new_inodes.insert(fino, Inode::new(fino, view_id, mode, 1, self.uid, self.gid, now, InodeKind::File {
                        state: FileState::Immutable(blob), write_lock: Arc::new(Mutex::new(())), exclusive_verf: None,
                    }));
                }
                ManifestEntry::Symlink { target } => {
                    let sino = st.alloc_ino();
                    if let InodeKind::Dir(d) = &mut new_inodes.get_mut(&cur).unwrap().kind { d.insert(leaf, sino); }
                    new_inodes.insert(sino, Inode::new(sino, view_id, 0o777, 1, self.uid, self.gid, now, InodeKind::Symlink { target }));
                }
            }
        }

        st.inodes.extend(new_inodes);
        let root = st.inodes.get_mut(&ROOT_INO).unwrap();
        if let InodeKind::Dir(d) = &mut root.kind { d.insert(name.to_vec(), view_root); }
        root.nlink += 1;
        root.touch_data(now);
        st.views.insert(view_id, ViewMeta { name: name.to_vec(), root_ino: view_root, state: ViewState::Active { writable }, active_mutations: 0 });
        Ok(view_id)
    }

    pub fn freeze_view(&self, view_id: ViewId) -> Result<(), FsError> {
        let mut st = self.state.lock().unwrap();
        let v = st.views.get_mut(&view_id).ok_or(FsError::Stale)?;
        if matches!(v.state, ViewState::Retired) { return Err(FsError::Stale); }
        v.state = ViewState::Frozen;
        while st.views.get(&view_id).map(|v| v.active_mutations > 0).unwrap_or(false) {
            st = self.quiesce_cv.wait(st).unwrap();
        }
        Ok(())
    }

    pub fn harvest_view(&self, view_id: ViewId, scope: HarvestScope) -> Result<Manifest, FsError> {
        enum Cand { Imm(BlobId, bool), Dirty(InodeId, Arc<Backing>, u64, bool), Sym(Vec<u8>), Dir }
        fn to_cand(ino: InodeId, node: &Inode) -> Cand {
            match &node.kind {
                InodeKind::Dir(_) => Cand::Dir,
                InodeKind::Symlink { target } => Cand::Sym(target.clone()),
                InodeKind::File { state, .. } => {
                    let exec = (node.mode & 0o111) != 0;
                    match state {
                        FileState::Immutable(b) => Cand::Imm(*b, exec),
                        FileState::Dirty { backing, size } => Cand::Dirty(ino, Arc::clone(backing), *size, exec),
                    }
                }
            }
        }
        fn walk_all(st: &State, dir_ino: InodeId, prefix: &[u8], out: &mut Vec<(Vec<u8>, Cand)>) {
            let InodeKind::Dir(d) = &st.inodes.get(&dir_ino).unwrap().kind else { return; };
            for (name, &(cino, _)) in &d.entries {
                let mut rel = prefix.to_vec();
                if !rel.is_empty() { rel.push(b'/'); }
                rel.extend_from_slice(name);
                let node = st.inodes.get(&cino).unwrap();
                match &node.kind {
                    InodeKind::Dir(sub) if !sub.entries.is_empty() => walk_all(st, cino, &rel, out),
                    _ => out.push((rel, to_cand(cino, node))),
                }
            }
        }

        let cands = {
            let st = self.state.lock().unwrap();
            let v = st.views.get(&view_id).ok_or(FsError::Stale)?;
            match v.state {
                ViewState::Frozen if v.active_mutations == 0 => {}
                ViewState::Retired => return Err(FsError::Stale),
                _ => return Err(FsError::ViewNotFrozen),
            }
            let mut list = Vec::new();
            match &scope {
                HarvestScope::All => walk_all(&st, v.root_ino, &[], &mut list),
                HarvestScope::Declared(paths) => {
                    for rel in paths {
                        let mut cur = v.root_ino;
                        for comp in split_rel_path(rel)? {
                            let InodeKind::Dir(d) = &st.inodes.get(&cur).ok_or(FsError::NotFound)?.kind else {
                                return Err(FsError::NotFound);
                            };
                            cur = d.entries.get(&comp).ok_or(FsError::NotFound)?.0;
                        }
                        list.push((rel.clone(), to_cand(cur, st.inodes.get(&cur).ok_or(FsError::NotFound)?)));
                    }
                }
            }
            list
        };

        let mut sealed = Vec::new();
        let mut manifest = Manifest::default();
        for (rel, cand) in cands {
            match cand {
                Cand::Imm(blob, executable) => { manifest.entries.insert(rel, ManifestEntry::File { blob, executable }); }
                Cand::Dirty(ino, backing, size, executable) => {
                    // B33/B36: View is Frozen -> zero writers; hash full logical stream into fresh CAS blob.
                    let blob = backing.seal_into_cas(&self.cas, size)?;
                    sealed.push((ino, blob));
                    manifest.entries.insert(rel, ManifestEntry::File { blob, executable });
                }
                Cand::Sym(target) => { manifest.entries.insert(rel, ManifestEntry::Symlink { target }); }
                Cand::Dir => { manifest.entries.insert(rel, ManifestEntry::Dir); }
            }
        }
        if !sealed.is_empty() {
            let mut st = self.state.lock().unwrap();
            if matches!(st.views.get(&view_id).map(|v| v.state), Some(ViewState::Frozen)) {
                for (ino, blob) in sealed {
                    if let Some(Inode { kind: InodeKind::File { state, .. }, .. }) = st.inodes.get_mut(&ino) {
                        *state = FileState::Immutable(blob);
                    }
                }
            }
        }
        Ok(manifest)
    }

    pub fn drop_view(&self, view_id: ViewId) -> Result<(), FsError> {
        let detached: Vec<Inode> = {
            let mut st = self.state.lock().unwrap();
            let name = {
                let v = st.views.get_mut(&view_id).ok_or(FsError::Stale)?;
                if matches!(v.state, ViewState::Retired) { return Ok(()); }
                v.state = ViewState::Retired;
                v.name.clone()
            };
            let now = TimeSpec::now();
            let root = st.inodes.get_mut(&ROOT_INO).unwrap();
            if let InodeKind::Dir(d) = &mut root.kind {
                if d.remove(&name).is_some() { root.nlink = root.nlink.saturating_sub(1); root.touch_data(now); }
            }
            let ids: Vec<InodeId> = st.inodes.iter().filter_map(|(&i, n)| (n.view_id == view_id).then_some(i)).collect();
            let dropped: HashSet<InodeId> = ids.iter().copied().collect();
            st.neg_entries.retain_not_in(&dropped);
            ids.into_iter().filter_map(|i| st.inodes.remove(&i)).collect()
        };
        drop(detached); // B08: reclaim backings outside lock once final Arc drops
        Ok(())
    }

    pub fn view_state(&self, view_id: ViewId) -> Option<ViewState> {
        self.state.lock().unwrap().views.get(&view_id).map(|v| v.state)
    }

    /// Stage a lazy immutable CAS file at `rel_path` inside an Active writable view
    /// (used by Bazel Remote Output Service `StageArtifacts`). Allocates a fresh InodeId.
    pub fn stage_file(
        &self,
        view_id: ViewId,
        rel_path: &[u8],
        blob: BlobId,
        executable: bool,
    ) -> Result<InodeId, FsError> {
        Ok(self.stage_file_tracked(view_id, rel_path, blob, executable)?.ino)
    }

    pub fn stage_file_tracked(
        &self,
        view_id: ViewId,
        rel_path: &[u8],
        blob: BlobId,
        executable: bool,
    ) -> Result<StageOutcome, FsError> {
        if blob.size > MAX_FILE_SIZE {
            return Err(FsError::InvalidInput);
        }
        let mode = if executable { 0o755 } else { 0o644 };
        self.stage_entry(view_id, rel_path, mode, |ino, vid, now, uid, gid| {
            Inode::new(ino, vid, mode, 1, uid, gid, now, InodeKind::File {
                state: FileState::Immutable(blob),
                write_lock: Arc::new(Mutex::new(())),
                exclusive_verf: None,
            })
        })
    }

    /// Stage a symlink at `rel_path` inside an Active writable view (for REv2 TreeArtifacts).
    pub fn stage_symlink(
        &self,
        view_id: ViewId,
        rel_path: &[u8],
        target: Vec<u8>,
    ) -> Result<InodeId, FsError> {
        Ok(self.stage_symlink_tracked(view_id, rel_path, target)?.ino)
    }

    pub fn stage_symlink_tracked(
        &self,
        view_id: ViewId,
        rel_path: &[u8],
        target: Vec<u8>,
    ) -> Result<StageOutcome, FsError> {
        if target.is_empty() || target.contains(&0) {
            return Err(FsError::InvalidInput);
        }
        self.stage_entry(view_id, rel_path, 0o777, |ino, vid, now, uid, gid| {
            Inode::new(ino, vid, 0o777, 1, uid, gid, now, InodeKind::Symlink { target })
        })
    }

    /// Ensure an empty or parent directory exists at `rel_path` inside an Active writable view.
    pub fn stage_dir(&self, view_id: ViewId, rel_path: &[u8]) -> Result<InodeId, FsError> {
        Ok(self.stage_dir_tracked(view_id, rel_path)?.ino)
    }

    pub fn stage_dir_tracked(&self, view_id: ViewId, rel_path: &[u8]) -> Result<StageOutcome, FsError> {
        let comps = split_rel_path(rel_path)?;
        let root_ino = {
            let st = self.state.lock().unwrap();
            st.require_writable_view(view_id)?;
            st.views.get(&view_id).ok_or(FsError::Stale)?.root_ino
        };
        let (_vid, _guard) = self.begin_mutation(root_ino)?;
        let mut st = self.state.lock().unwrap();
        st.require_writable_view(view_id)?;
        let now = TimeSpec::now();
        let mut cur = st.views.get(&view_id).ok_or(FsError::Stale)?.root_ino;
        let mut mutated_dirs = Vec::new();
        let mut neg_hit_rel_paths = Vec::new();
        let mut cur_rel = Vec::new();
        for comp in &comps {
            if !cur_rel.is_empty() { cur_rel.push(b'/'); }
            cur_rel.extend_from_slice(comp);
            let next = match &st.require_live(cur)?.kind {
                InodeKind::Dir(d) => d.entries.get(comp).map(|&(i, _)| i),
                _ => return Err(FsError::NotDir),
            };
            if let Some(child) = next {
                if !matches!(st.require_live(child)?.kind, InodeKind::Dir(_)) {
                    return Err(FsError::NotDir);
                }
                cur = child;
            } else {
                mutated_dirs.push(cur);
                if st.neg_entries.remove(&(cur, comp.clone())) {
                    neg_hit_rel_paths.push(cur_rel.clone());
                }
                let sub = st.alloc_ino();
                let dir = Inode::new(sub, view_id, 0o755, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(cur)));
                st.attach_child(cur, comp.clone(), dir, true, now);
                cur = sub;
            }
        }
        let assigned_bust_seq = if !neg_hit_rel_paths.is_empty() {
            st.bust_seq += 1;
            Some(st.bust_seq)
        } else {
            None
        };
        let observed_bust_seq = st.bust_seq;
        Ok(StageOutcome {
            ino: cur,
            mutated_dirs,
            replaced_ino: None,
            neg_hit_rel_paths,
            assigned_bust_seq,
            observed_bust_seq,
        })
    }

    fn stage_entry(
        &self,
        view_id: ViewId,
        rel_path: &[u8],
        _mode: u32,
        build: impl FnOnce(InodeId, ViewId, TimeSpec, u32, u32) -> Inode,
    ) -> Result<StageOutcome, FsError> {
        let comps = split_rel_path(rel_path)?;
        let root_ino = {
            let st = self.state.lock().unwrap();
            st.require_writable_view(view_id)?;
            st.views.get(&view_id).ok_or(FsError::Stale)?.root_ino
        };
        let (_vid, _guard) = self.begin_mutation(root_ino)?;
        let (outcome, replaced) = {
            let mut st = self.state.lock().unwrap();
            st.require_writable_view(view_id)?;
            let now = TimeSpec::now();
            let mut cur = st.views.get(&view_id).ok_or(FsError::Stale)?.root_ino;
            let mut mutated_dirs = Vec::new();
            let mut neg_hit_rel_paths = Vec::new();
            let mut cur_rel = Vec::new();
            for comp in &comps[..comps.len() - 1] {
                if !cur_rel.is_empty() { cur_rel.push(b'/'); }
                cur_rel.extend_from_slice(comp);
                let next = match &st.require_live(cur)?.kind {
                    InodeKind::Dir(d) => d.entries.get(comp).map(|&(i, _)| i),
                    _ => return Err(FsError::NotDir),
                };
                if let Some(child) = next {
                    if !matches!(st.require_live(child)?.kind, InodeKind::Dir(_)) {
                        return Err(FsError::NotDir);
                    }
                    cur = child;
                } else {
                    mutated_dirs.push(cur);
                    if st.neg_entries.remove(&(cur, comp.clone())) {
                        neg_hit_rel_paths.push(cur_rel.clone());
                    }
                    let sub = st.alloc_ino();
                    let dir = Inode::new(sub, view_id, 0o755, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(cur)));
                    st.attach_child(cur, comp.clone(), dir, true, now);
                    cur = sub;
                }
            }
            let leaf = comps.last().unwrap();
            if !cur_rel.is_empty() { cur_rel.push(b'/'); }
            cur_rel.extend_from_slice(leaf);
            let existing = match &st.require_live(cur)?.kind {
                InodeKind::Dir(d) => d.entries.get(leaf).map(|&(i, _)| i),
                _ => return Err(FsError::NotDir),
            };
            let removed = if let Some(ex) = existing {
                if matches!(st.require_live(ex)?.kind, InodeKind::Dir(_)) {
                    return Err(FsError::IsDir);
                }
                if let InodeKind::Dir(d) = &mut st.inodes.get_mut(&cur).unwrap().kind {
                    d.remove(leaf);
                }
                st.inodes.remove(&ex)
            } else {
                None
            };
            let replaced_ino = removed.as_ref().map(|n| n.ino);
            mutated_dirs.push(cur);
            let had_neg = st.neg_entries.remove(&(cur, leaf.clone()));
            if had_neg || replaced_ino.is_some() {
                neg_hit_rel_paths.push(cur_rel);
            }
            let fino = st.alloc_ino();
            let node = build(fino, view_id, now, self.uid, self.gid);
            st.attach_child(cur, leaf.clone(), node, false, now);
            let assigned_bust_seq = if !neg_hit_rel_paths.is_empty() {
                st.bust_seq += 1;
                Some(st.bust_seq)
            } else {
                None
            };
            let observed_bust_seq = st.bust_seq;
            (
                StageOutcome {
                    ino: fino,
                    mutated_dirs,
                    replaced_ino,
                    neg_hit_rel_paths,
                    assigned_bust_seq,
                    observed_bust_seq,
                },
                removed,
            )
        };
        drop(replaced);
        Ok(outcome)
    }

    /// Lstat-style path lookup inside a view returning known CAS digest without hashing (Bazel `BatchStat`).
    pub fn stat_path(&self, view_id: ViewId, rel_path: &[u8]) -> Result<Option<PathStat>, FsError> {
        let comps = split_rel_path(rel_path)?;
        let st = self.state.lock().unwrap();
        Self::stat_comps_locked(&st, view_id, &comps)
    }

    /// Batched `stat_path` acquiring `State` lock once for an entire `BatchStat` RPC.
    pub fn stat_paths(&self, view_id: ViewId, rel_paths: &[&[u8]]) -> Result<Vec<Option<PathStat>>, FsError> {
        let parsed: Vec<Option<Vec<Vec<u8>>>> = rel_paths
            .iter()
            .map(|p| split_rel_path(p).ok())
            .collect();
        let st = self.state.lock().unwrap();
        let v = st.views.get(&view_id).ok_or(FsError::Stale)?;
        if matches!(v.state, ViewState::Retired) {
            return Err(FsError::Stale);
        }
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
        let v = st.views.get(&view_id).ok_or(FsError::Stale)?;
        if matches!(v.state, ViewState::Retired) {
            return Err(FsError::Stale);
        }
        let mut cur = v.root_ino;
        for comp in comps {
            let InodeKind::Dir(d) = &st.require_live(cur)?.kind else {
                return Ok(None);
            };
            let Some(&(next, _)) = d.entries.get(comp) else {
                return Ok(None);
            };
            cur = next;
        }
        let node = st.require_live(cur)?;
        Ok(Some(match &node.kind {
            InodeKind::Dir(_) => PathStat::Dir,
            InodeKind::Symlink { target } => PathStat::Symlink { target: target.clone() },
            InodeKind::File { state, .. } => match state {
                FileState::Immutable(b) => PathStat::File { blob: Some(*b), size: b.size },
                FileState::Dirty { size, .. } => PathStat::File { blob: None, size: *size },
            },
        }))
    }

    // ---- POSIX / VFS Operations ----

    pub fn getattr(&self, ino: InodeId) -> Result<Attr, FsError> {
        Ok(self.state.lock().unwrap().require_live(ino)?.attr())
    }

    /// Returns true if `ino` can be read without a remote network CAS fetch (dirty or already in local CAS).
    pub fn is_read_local(&self, ino: InodeId) -> bool {
        let blob = {
            let st = self.state.lock().unwrap();
            match st.require_live(ino).ok().map(|n| &n.kind) {
                Some(InodeKind::File { state: FileState::Immutable(b), .. }) => Some(*b),
                _ => None,
            }
        };
        match blob {
            Some(b) => self.cas.is_verified_in_mem(b),
            None => true,
        }
    }

    /// Returns the verified CAS `BlobId` if `ino` is an `Immutable` regular file (O(1), zero reads).
    /// Enables native `devfs.sha256` xattr support for Bazel `--unix_digest_hash_attribute_name`.
    pub fn immutable_blob_id(&self, ino: InodeId) -> Result<Option<BlobId>, FsError> {
        let st = self.state.lock().unwrap();
        match &st.require_live(ino)?.kind {
            InodeKind::File { state: FileState::Immutable(b), .. } => Ok(Some(*b)),
            _ => Ok(None),
        }
    }

    pub fn lookup(&self, dir_ino: InodeId, name: &[u8]) -> Result<(InodeId, Attr), FsError> {
        let mut st = self.state.lock().unwrap();
        let dir = st.require_live(dir_ino)?;
        let InodeKind::Dir(d) = &dir.kind else { return Err(FsError::NotDir); };
        if name == b"." { return Ok((dir_ino, dir.attr())); }
        if name == b".." { let p = st.require_live(d.parent)?; return Ok((p.ino, p.attr())); }
        if let Some(&(cino, _)) = d.entries.get(name) {
            return Ok((cino, st.require_live(cino)?.attr()));
        }
        // Record exact negative lookup so out-of-band ROS StageArtifacts only busts dirs with actual ENOENT hits.
        // FIFO-evicting tracker guarantees recent ENOENT lookups are never silently dropped!
        st.neg_entries.insert((dir_ino, name.to_vec()));
        Err(FsError::NotFound)
    }

    pub fn access(&self, ino: InodeId, r: bool, w: bool, x: bool) -> Result<(bool, bool, bool), FsError> {
        let st = self.state.lock().unwrap();
        let n = st.require_live(ino)?;
        let vw = st.require_writable_view(n.view_id).is_ok();
        Ok((r && (n.mode & 0o400) != 0, w && vw && (n.mode & 0o200) != 0, x && (n.mode & 0o100) != 0))
    }

    pub fn readlink(&self, ino: InodeId) -> Result<Vec<u8>, FsError> {
        match &self.state.lock().unwrap().require_live(ino)?.kind {
            InodeKind::Symlink { target } => Ok(target.clone()),
            _ => Err(FsError::InvalidInput),
        }
    }

    pub fn read(&self, ino: InodeId, offset: u64, len: usize) -> Result<(Vec<u8>, bool, Attr), FsError> {
        // B01/B03/B04/B08: Snapshot immutable BlobId or Arc<Backing>; NEVER mutate inode on read.
        let (snap, attr) = {
            let st = self.state.lock().unwrap();
            let n = st.require_live(ino)?;
            let InodeKind::File { state, .. } = &n.kind else { return Err(FsError::IsDir); };
            (state.clone(), n.attr())
        };
        let bytes = match snap {
            FileState::Immutable(blob) => self.cas.read_slice(blob, offset, len, self.fetcher.as_ref())?,
            FileState::Dirty { backing, size } => backing.pread(offset, len, size)?,
        };
        let len_read = bytes.len() as u64;
        Ok((bytes, offset.saturating_add(len_read) >= attr.size, attr))
    }

    /// Centralized per-inode CoW materializer (B01, B02, B09): acquires `write_lock` outside `StateLock`.
    /// Small dirty files (<= 256 KiB) stay in RAM (`DirtyStore::Mem`); larger/sparse files spill to APFS.
    fn with_dirty_file<R>(
        &self,
        ino: InodeId,
        target_end: u64,
        copy_prefix_limit: Option<u64>,
        f: impl FnOnce(&Backing, u64) -> Result<(u64, R), FsError>,
        meta_update: impl FnOnce(&mut Inode),
    ) -> Result<(R, Attr), FsError> {
        let (_vid, _guard) = self.begin_mutation(ino)?;
        let wlock = {
            let st = self.state.lock().unwrap();
            match &st.require_live(ino)?.kind {
                InodeKind::File { write_lock, .. } => Arc::clone(write_lock),
                _ => return Err(FsError::IsDir),
            }
        };
        let _wl = wlock.lock().unwrap(); // Serializes CoW + mutations per inode (B02)

        let cur = {
            let st = self.state.lock().unwrap();
            let n = st.require_live(ino)?;
            st.require_writable_view(n.view_id)?;
            match &n.kind { InodeKind::File { state, .. } => state.clone(), _ => return Err(FsError::IsDir) }
        };
        let (backing, old_size, installed_backing) = match cur {
            FileState::Dirty { backing, size } => {
                let est = target_end.max(size);
                let delta = est.saturating_sub(size);
                let over_cap = est > INLINE_DIRTY_LIMIT
                    || self.dirty_budget.mem_bytes().saturating_add(delta) > MAX_TOTAL_DIRTY_MEM;
                if backing.is_mem() && over_cap {
                    // Spill in-memory buffer transparently to APFS Backing (per-file or global 256 MiB cap).
                    let disk = Arc::new(Backing::new_disk(
                        self.cas.dirty_dir(),
                        self.backing_seq.fetch_add(1, Ordering::Relaxed),
                        Arc::clone(&self.dirty_budget),
                    )?);
                    if let Some(bytes) = backing.snapshot_mem() {
                        if !bytes.is_empty() { disk.write_all(&bytes)?; }
                    }
                    if size > 0 { disk.set_len(size)?; }
                    self.dirty_budget.spills.fetch_add(1, Ordering::Relaxed);
                    (disk, size, true)
                } else {
                    (backing, size, false)
                }
            }
            FileState::Immutable(blob) => {
                let copy_len = copy_prefix_limit.map(|lim| lim.min(blob.size)).unwrap_or(blob.size);
                let final_est = target_end.max(copy_len);
                let fits_ram = final_est <= INLINE_DIRTY_LIMIT
                    && self.dirty_budget.mem_bytes().saturating_add(final_est) <= MAX_TOTAL_DIRTY_MEM;
                let backing = if fits_ram {
                    Arc::new(Backing::new_mem(Arc::clone(&self.dirty_budget)))
                } else {
                    Arc::new(Backing::new_disk(
                        self.cas.dirty_dir(),
                        self.backing_seq.fetch_add(1, Ordering::Relaxed),
                        Arc::clone(&self.dirty_budget),
                    )?)
                };
                if copy_len > 0 {
                    let prefix = self.cas.read_slice(blob, 0, copy_len as usize, self.fetcher.as_ref())?;
                    backing.write_all(&prefix)?;
                }
                (backing, blob.size, true)
            }
        };

        let (new_size, res) = f(&backing, old_size)?;
        let mut st = self.state.lock().unwrap();
        let node = st.inodes.get_mut(&ino).ok_or(FsError::Stale)?;
        if let InodeKind::File { state, .. } = &mut node.kind {
            if installed_backing { *state = FileState::Dirty { backing, size: new_size }; }
            else if let FileState::Dirty { size, .. } = state { *size = new_size; }
        }
        meta_update(node);
        Ok((res, node.attr()))
    }

    pub fn write(&self, ino: InodeId, offset: u64, data: &[u8]) -> Result<(usize, Attr), FsError> {
        let end = offset.checked_add(data.len() as u64).ok_or(FsError::InvalidInput)?;
        if end > MAX_FILE_SIZE { return Err(FsError::InvalidInput); }
        let (written, attr) = self.with_dirty_file(
            ino,
            end,
            None,
            |backing, old_size| {
                let n = if data.is_empty() { 0 } else { backing.pwrite(offset, data)? };
                Ok((old_size.max(offset + n as u64), n))
            },
            |node| node.touch_data(TimeSpec::now()),
        )?;
        Ok((written, attr))
    }

    pub fn setattr(&self, ino: InodeId, set: SetAttr) -> Result<Attr, FsError> {
        if let Some(new_size) = set.size {
            if new_size > MAX_FILE_SIZE { return Err(FsError::InvalidInput); }
            // Fast path: truncate(0) passes copy_prefix_limit = Some(0) -> ZERO upstream fetch!
            let ((), attr) = self.with_dirty_file(
                ino,
                new_size,
                Some(new_size),
                |backing, _| { backing.set_len(new_size)?; Ok((new_size, ())) },
                |node| apply_meta_attrs(node, &set, true),
            )?;
            return Ok(attr);
        }
        let (_vid, _guard) = self.begin_mutation(ino)?;
        let mut st = self.state.lock().unwrap();
        let node = st.inodes.get_mut(&ino).ok_or(FsError::Stale)?;
        apply_meta_attrs(node, &set, false);
        Ok(node.attr())
    }

    pub fn commit(&self, ino: InodeId) -> Result<Attr, FsError> {
        // Disposable-session scope (B24): server restart generates a new mount_epoch (ESTALE)
        // and fails interrupted builds cleanly, so ephemeral dirty backings only need OS-cache
        // visibility (no per-file NVMe fsync barrier that costs ~15 ms/file on APFS).
        let st = self.state.lock().unwrap();
        Ok(st.require_live(ino)?.attr())
    }

    pub fn create(&self, dir_ino: InodeId, name: &[u8], mode: u32, cmode: CreateMode) -> Result<(InodeId, Attr), FsError> {
        validate_component(name)?;
        let (view_id, _guard) = self.begin_mutation(dir_ino)?;
        let mut st = self.state.lock().unwrap();
        if let Some(&(ex_ino, _)) = st.require_writable_dir(dir_ino)?.entries.get(name) {
            let ex = st.require_live(ex_ino)?;
            return match cmode {
                CreateMode::Guarded => Err(FsError::AlreadyExists),
                CreateMode::Exclusive(v) => match &ex.kind {
                    InodeKind::File { exclusive_verf: Some(s), .. } if *s == v => Ok((ex_ino, ex.attr())),
                    _ => Err(FsError::AlreadyExists),
                },
                CreateMode::Unchecked => match &ex.kind {
                    InodeKind::File { .. } => Ok((ex_ino, ex.attr())),
                    _ => Err(FsError::IsDir),
                },
            };
        }
        let fino = st.alloc_ino();
        // Small newly-created files start purely in RAM (0 APFS syscalls!); spill to disk if > 256 KiB.
        let backing = Arc::new(Backing::new_mem(Arc::clone(&self.dirty_budget)));
        let exclusive_verf = match cmode { CreateMode::Exclusive(v) => Some(v), _ => None };
        let now = TimeSpec::now();
        let child = Inode::new(fino, view_id, mode, 1, self.uid, self.gid, now, InodeKind::File {
            state: FileState::Dirty { backing, size: 0 }, write_lock: Arc::new(Mutex::new(())), exclusive_verf,
        });
        Ok(st.attach_child(dir_ino, name.to_vec(), child, false, now))
    }

    pub fn mkdir(&self, dir_ino: InodeId, name: &[u8], mode: u32) -> Result<(InodeId, Attr), FsError> {
        validate_component(name)?;
        let (view_id, _guard) = self.begin_mutation(dir_ino)?;
        let mut st = self.state.lock().unwrap();
        if st.require_writable_dir(dir_ino)?.entries.contains_key(name) { return Err(FsError::AlreadyExists); }
        let sub = st.alloc_ino();
        let now = TimeSpec::now();
        let child = Inode::new(sub, view_id, mode, 2, self.uid, self.gid, now, InodeKind::Dir(DirData::new(dir_ino)));
        Ok(st.attach_child(dir_ino, name.to_vec(), child, true, now))
    }

    pub fn symlink(&self, dir_ino: InodeId, name: &[u8], target: &[u8]) -> Result<(InodeId, Attr), FsError> {
        validate_component(name)?;
        if target.is_empty() || target.contains(&0) { return Err(FsError::InvalidInput); }
        let (view_id, _guard) = self.begin_mutation(dir_ino)?;
        let mut st = self.state.lock().unwrap();
        if st.require_writable_dir(dir_ino)?.entries.contains_key(name) { return Err(FsError::AlreadyExists); }
        let sino = st.alloc_ino();
        let now = TimeSpec::now();
        let child = Inode::new(sino, view_id, 0o777, 1, self.uid, self.gid, now, InodeKind::Symlink { target: target.to_vec() });
        Ok(st.attach_child(dir_ino, name.to_vec(), child, false, now))
    }

    pub fn remove(&self, dir_ino: InodeId, name: &[u8]) -> Result<Attr, FsError> {
        validate_component(name)?;
        let (_vid, _guard) = self.begin_mutation(dir_ino)?;
        let (removed, attr) = {
            let mut st = self.state.lock().unwrap();
            let cino = st.require_writable_dir(dir_ino)?.entries.get(name).ok_or(FsError::NotFound)?.0;
            if matches!(st.require_live(cino)?.kind, InodeKind::Dir(_)) { return Err(FsError::IsDir); }
            let parent = st.inodes.get_mut(&dir_ino).unwrap();
            if let InodeKind::Dir(d) = &mut parent.kind { d.remove(name); }
            parent.touch_data(TimeSpec::now());
            let a = parent.attr();
            // XNU may retain or enter a negative dentry for removed paths; track so subsequent ROS
            // StageArtifacts at the same path always busts XNU's namecache.
            st.neg_entries.insert((dir_ino, name.to_vec()));
            (st.inodes.remove(&cino), a)
        };
        drop(removed);
        Ok(attr)
    }

    pub fn rmdir(&self, dir_ino: InodeId, name: &[u8]) -> Result<Attr, FsError> {
        validate_component(name)?;
        let (_vid, _guard) = self.begin_mutation(dir_ino)?;
        let mut st = self.state.lock().unwrap();
        let cino = st.require_writable_dir(dir_ino)?.entries.get(name).ok_or(FsError::NotFound)?.0;
        match &st.require_live(cino)?.kind {
            InodeKind::Dir(cd) if !cd.entries.is_empty() => return Err(FsError::NotEmpty),
            InodeKind::Dir(_) => {}
            _ => return Err(FsError::NotDir),
        }
        let parent = st.inodes.get_mut(&dir_ino).unwrap();
        if let InodeKind::Dir(d) = &mut parent.kind { d.remove(name); }
        parent.nlink = parent.nlink.saturating_sub(1);
        parent.touch_data(TimeSpec::now());
        let a = parent.attr();
        st.neg_entries.remove_dir(cino);
        st.neg_entries.insert((dir_ino, name.to_vec()));
        st.inodes.remove(&cino);
        Ok(a)
    }

    pub fn rename(&self, from_dir: InodeId, from_name: &[u8], to_dir: InodeId, to_name: &[u8]) -> Result<(), FsError> {
        validate_component(from_name)?;
        validate_component(to_name)?;
        {
            let st = self.state.lock().unwrap();
            if st.require_live(from_dir)?.view_id != st.require_live(to_dir)?.view_id {
                return Err(FsError::CrossDevice); // B25
            }
        }
        let (_vid, _guard) = self.begin_mutation(from_dir)?;
        let replaced = {
            let mut st = self.state.lock().unwrap();
            if st.require_live(from_dir)?.view_id != st.require_live(to_dir)?.view_id { return Err(FsError::CrossDevice); }
            let src_ino = st.require_writable_dir(from_dir)?.entries.get(from_name).ok_or(FsError::NotFound)?.0;
            let dst_opt = st.require_writable_dir(to_dir)?.entries.get(to_name).map(|&(i, _)| i);
            if from_dir == to_dir && from_name == to_name { return Ok(()); }
            let src_is_dir = matches!(st.require_live(src_ino)?.kind, InodeKind::Dir(_));
            if src_is_dir && st.is_ancestor(src_ino, to_dir) { return Err(FsError::InvalidInput); } // B26
            let mut dst_is_dir = false;
            if let Some(dst_ino) = dst_opt {
                if dst_ino == src_ino { return Ok(()); }
                match &st.require_live(dst_ino)?.kind {
                    InodeKind::Dir(dd) if !src_is_dir => return Err(FsError::IsDir),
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
            fnode.touch_data(now);

            let removed_dst = dst_opt.and_then(|dst_ino| {
                let tnode = st.inodes.get_mut(&to_dir).unwrap();
                if let InodeKind::Dir(d) = &mut tnode.kind { d.remove(to_name); }
                if dst_is_dir { tnode.nlink = tnode.nlink.saturating_sub(1); }
                st.inodes.remove(&dst_ino)
            });
            let tnode = st.inodes.get_mut(&to_dir).unwrap();
            if let InodeKind::Dir(d) = &mut tnode.kind { d.insert(to_name.to_vec(), src_ino); }
            if src_is_dir && from_dir != to_dir { tnode.nlink += 1; }
            tnode.touch_data(now);
            if src_is_dir {
                if let Some(Inode { kind: InodeKind::Dir(sd), .. }) = st.inodes.get_mut(&src_ino) { sd.parent = to_dir; }
            }
            if let Some(sn) = st.inodes.get_mut(&src_ino) { sn.touch_meta(now); }
            if dst_is_dir {
                if let Some(dst_ino) = dst_opt {
                    st.neg_entries.remove_dir(dst_ino);
                }
            }
            st.neg_entries.insert((from_dir, from_name.to_vec()));
            st.neg_entries.remove(&(to_dir, to_name.to_vec()));
            removed_dst
        };
        drop(replaced);
        Ok(())
    }

    pub fn readdir(&self, dir_ino: InodeId, cookie: u64, max_entries: usize) -> Result<(Vec<DirListEntry>, bool, Attr), FsError> {
        let st = self.state.lock().unwrap();
        let dir = st.require_live(dir_ino)?;
        let InodeKind::Dir(d) = &dir.kind else { return Err(FsError::NotDir); };
        let mut out = Vec::new();
        let mut iter = d.by_cookie.range((Bound::Excluded(cookie), Bound::Unbounded));
        while out.len() < max_entries {
            let Some((&c, name)) = iter.next() else { break; };
            out.push(DirListEntry { name: name.clone(), ino: d.entries[name].0, cookie: c });
        }
        Ok((out, iter.next().is_none(), dir.attr()))
    }

    pub fn link_unsupported(&self) -> FsError { FsError::NotSupported }

    /// Mechanical structural invariant checker (L2).
    pub fn check_invariants(&self) -> Result<(), String> {
        let st = self.state.lock().unwrap();
        let root = st.inodes.get(&ROOT_INO).ok_or("missing root")?;
        if !matches!(root.kind, InodeKind::Dir(ref d) if d.parent == ROOT_INO) {
            return Err("root not self-parented dir".into());
        }
        let (mut visited, mut stack) = (HashSet::new(), vec![(ROOT_INO, ROOT_INO)]);
        while let Some((ino, exp_parent)) = stack.pop() {
            if !visited.insert(ino) { return Err(format!("cycle/shared inode {ino}")); }
            let node = st.inodes.get(&ino).ok_or_else(|| format!("dangling inode {ino}"))?;
            if node.view_id != ROOT_VIEW {
                let v = st.views.get(&node.view_id).ok_or_else(|| format!("unknown view {}", node.view_id))?;
                if matches!(v.state, ViewState::Retired) { return Err(format!("retired inode {ino} reachable")); }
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
        if visited.len() != st.inodes.len() { return Err(format!("orphan inodes: {} != {}", visited.len(), st.inodes.len())); }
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
    if name.is_empty() || name.len() > 255 || name == b"." || name == b".." || name.contains(&b'/') || name.contains(&0) {
        return Err(FsError::InvalidInput);
    }
    Ok(())
}

fn split_rel_path(path: &[u8]) -> Result<Vec<Vec<u8>>, FsError> {
    if path.is_empty() || path[0] == b'/' || path[path.len() - 1] == b'/' { return Err(FsError::InvalidInput); }
    path.split(|&b| b == b'/').map(|p| { validate_component(p)?; Ok(p.to_vec()) }).collect()
}

fn validate_manifest(manifest: &Manifest) -> Result<Vec<(Vec<Vec<u8>>, ManifestEntry)>, FsError> {
    let mut parsed = Vec::with_capacity(manifest.entries.len());
    let mut is_dir: HashMap<Vec<Vec<u8>>, bool> = HashMap::new();
    for (raw, entry) in &manifest.entries {
        let comps = split_rel_path(raw)?;
        match entry {
            ManifestEntry::Symlink { target } if target.is_empty() || target.contains(&0) => return Err(FsError::InvalidInput),
            ManifestEntry::File { blob, .. } if blob.size > MAX_FILE_SIZE => return Err(FsError::InvalidInput),
            _ => {}
        }
        for i in 1..comps.len() {
            let pfx = comps[..i].to_vec();
            if *is_dir.entry(pfx).or_insert(true) != true { return Err(FsError::InvalidInput); }
        }
        let leaf_is_dir = matches!(entry, ManifestEntry::Dir);
        if *is_dir.entry(comps.clone()).or_insert(leaf_is_dir) != leaf_is_dir { return Err(FsError::InvalidInput); }
        parsed.push((comps, entry.clone()));
    }
    Ok(parsed)
}
