//! Thin C-ABI bridge exposing `devfs::tcb` to Apple FSKit (Swift).
//! All `unsafe` pointer dereferencing is quarantined strictly in this adapter crate;
//! the `devfs` core TCB crate remains 100% `#![forbid(unsafe_code)]`.

use std::collections::HashMap;
use std::ffi::{c_char, CStr};
use std::path::PathBuf;
use std::slice;
use std::sync::{Arc, Mutex};

use devfs::ros::bytestream_fetcher::{RemoteCasConfig, RemoteCasFetcher};
use devfs::ros::{BazelRosService, RosServer};
use devfs::tcb::cas::{BlobId, CasStore, Fetcher};
use devfs::tcb::core::{
    Attr, CreateMode, FileType, FsCore, FsError, Manifest, ManifestEntry, SetAttr, TimeSpec,
};

struct MemCasFetcher {
    blobs: Mutex<HashMap<BlobId, Vec<u8>>>,
}

impl MemCasFetcher {
    fn new() -> Self {
        Self {
            blobs: Mutex::new(HashMap::new()),
        }
    }
    fn insert(&self, data: Vec<u8>) -> BlobId {
        let id = BlobId::from_bytes(&data);
        self.blobs.lock().unwrap().insert(id, data);
        id
    }
}

impl Fetcher for MemCasFetcher {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError> {
        self.blobs
            .lock()
            .unwrap()
            .get(&blob)
            .cloned()
            .ok_or(FsError::NotFound)
    }
}

pub struct DevFsHandle {
    core: Arc<FsCore>,
    demo_fetcher: Option<Arc<MemCasFetcher>>,
    ros: Option<RosServer>,
}

#[repr(C)]
pub struct DevFsAttr {
    pub ino: u64,
    pub ftype: u32,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_sec: u32,
    pub atime_nsec: u32,
    pub mtime_sec: u32,
    pub mtime_nsec: u32,
    pub ctime_sec: u32,
    pub ctime_nsec: u32,
}

#[repr(C)]
pub struct DevFsDirEntry {
    pub ino: u64,
    pub cookie: u64,
    pub ftype: u32,
    pub name_len: u32,
    pub name: [u8; 256],
}

fn to_c_attr(a: Attr) -> DevFsAttr {
    DevFsAttr {
        ino: a.ino,
        ftype: match a.ftype {
            FileType::Reg => 1,
            FileType::Dir => 2,
            FileType::Symlink => 3,
        },
        mode: a.mode,
        nlink: a.nlink,
        uid: a.uid,
        gid: a.gid,
        size: a.size,
        atime_sec: a.atime.sec,
        atime_nsec: a.atime.nsec,
        mtime_sec: a.mtime.sec,
        mtime_nsec: a.mtime.nsec,
        ctime_sec: a.ctime.sec,
        ctime_nsec: a.ctime.nsec,
    }
}

fn to_errno(e: FsError) -> i32 {
    match e {
        FsError::NotFound => 2,           // ENOENT
        FsError::AlreadyExists => 17,     // EEXIST
        FsError::NotDir => 20,            // ENOTDIR
        FsError::IsDir => 21,             // EISDIR
        FsError::NotEmpty => 66,          // ENOTEMPTY
        FsError::ReadOnly | FsError::ViewNotFrozen => 30, // EROFS
        FsError::CrossDevice => 18,       // EXDEV
        FsError::InvalidInput => 22,      // EINVAL
        FsError::PermissionDenied => 13,  // EACCES
        FsError::Stale => 70,             // ESTALE
        FsError::NotSupported => 45,      // ENOTSUP
        FsError::IntegrityMismatch | FsError::Io(_) => 5, // EIO
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_open(
    cas_root: *const c_char,
    uid: u32,
    gid: u32,
) -> *mut DevFsHandle {
    if cas_root.is_null() {
        return std::ptr::null_mut();
    }
    let Ok(path_str) = unsafe { CStr::from_ptr(cas_root) }.to_str() else {
        return std::ptr::null_mut();
    };
    let Ok(cas) = CasStore::open(path_str) else {
        return std::ptr::null_mut();
    };
    let fetcher = Arc::new(MemCasFetcher::new());
    let core = Arc::new(FsCore::new(Arc::new(cas), fetcher.clone(), uid, gid));
    // Project a default writable workspace view so mounted FSKit volume is immediately usable.
    let _ = core.project_view(b"work", &Manifest::default(), true);
    Box::into_raw(Box::new(DevFsHandle {
        core,
        demo_fetcher: Some(fetcher),
        ros: None,
    }))
}

fn opt_cstr(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().ok()?.trim();
    if s.is_empty() { None } else { Some(s.to_string()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_open_with_ros(
    cas_root: *const c_char,
    mount_root: *const c_char,
    ros_port: u16,
    remote_cache_uri: *const c_char,
    header_key: *const c_char,
    header_val: *const c_char,
    tls_ca_path: *const c_char,
    uid: u32,
    gid: u32,
    out_ros_port: *mut u16,
) -> *mut DevFsHandle {
    let Some(cas_str) = opt_cstr(cas_root) else {
        return std::ptr::null_mut();
    };
    let mount_path = opt_cstr(mount_root).map(PathBuf::from).unwrap_or_default();
    let Ok(cas) = CasStore::open(&cas_str).map(Arc::new) else {
        return std::ptr::null_mut();
    };
    let mut cfg = RemoteCasConfig {
        endpoint: opt_cstr(remote_cache_uri),
        tls_ca_path: opt_cstr(tls_ca_path).map(PathBuf::from),
        ..Default::default()
    };
    if let (Some(k), Some(v)) = (opt_cstr(header_key), opt_cstr(header_val)) {
        cfg.headers.push((k, v));
    }
    let Ok(remote_fetcher) = RemoteCasFetcher::new(cfg) else {
        return std::ptr::null_mut();
    };
    let core = Arc::new(FsCore::new(Arc::clone(&cas), remote_fetcher.clone(), uid, gid));
    let svc = BazelRosService::new_with_remote(Arc::clone(&core), cas, remote_fetcher, mount_path);
    let Ok(ros) = RosServer::start_service(&format!("127.0.0.1:{ros_port}"), svc) else {
        return std::ptr::null_mut();
    };
    if !out_ros_port.is_null() {
        unsafe { *out_ros_port = ros.addr().port() };
    }
    Box::into_raw(Box::new(DevFsHandle {
        core,
        demo_fetcher: None,
        ros: Some(ros),
    }))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_close(h: *mut DevFsHandle) {
    if !h.is_null() {
        let mut handle = unsafe { Box::from_raw(h) };
        if let Some(ros) = handle.ros.take() {
            ros.shutdown();
        }
        drop(handle);
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_root_ino(h: *const DevFsHandle) -> u64 {
    if h.is_null() {
        return 0;
    }
    unsafe { &*h }.core.root_ino()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_project_demo_view(
    h: *mut DevFsHandle,
    name: *const c_char,
    file_count: u32,
    file_size: u32,
    writable: bool,
    out_view_id: *mut u64,
) -> i32 {
    if h.is_null() || name.is_null() {
        return 22;
    }
    let handle = unsafe { &*h };
    let cname = unsafe { CStr::from_ptr(name) }.to_bytes();
    let payload = vec![b'F'; file_size as usize];
    let blob = match &handle.demo_fetcher {
        Some(f) => f.insert(payload),
        None => BlobId::from_bytes(&payload),
    };
    let mut m = Manifest::default();
    for i in 0..file_count {
        m.entries.insert(
            format!("f_{i:05}.txt").into_bytes(),
            ManifestEntry::File {
                blob,
                executable: false,
            },
        );
    }
    match handle.core.project_view(cname, &m, writable) {
        Ok(vid) => {
            if !out_view_id.is_null() {
                unsafe { *out_view_id = vid };
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_drop_view(h: *mut DevFsHandle, view_id: u64) -> i32 {
    if h.is_null() {
        return 22;
    }
    match unsafe { &*h }.core.drop_view(view_id) {
        Ok(()) => 0,
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_getattr(
    h: *const DevFsHandle,
    ino: u64,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || out_attr.is_null() {
        return 22;
    }
    match unsafe { &*h }.core.getattr(ino) {
        Ok(a) => {
            unsafe { *out_attr = to_c_attr(a) };
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_setattr(
    h: *const DevFsHandle,
    ino: u64,
    set_mode: bool,
    mode: u32,
    set_size: bool,
    size: u64,
    set_mtime: bool,
    mtime_sec: u32,
    mtime_nsec: u32,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() {
        return 22;
    }
    let set = SetAttr {
        mode: set_mode.then_some(mode),
        size: set_size.then_some(size),
        atime: None,
        mtime: set_mtime.then_some(TimeSpec {
            sec: mtime_sec,
            nsec: mtime_nsec,
        }),
    };
    match unsafe { &*h }.core.setattr(ino, set) {
        Ok(a) => {
            if !out_attr.is_null() {
                unsafe { *out_attr = to_c_attr(a) };
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_lookup(
    h: *const DevFsHandle,
    dir_ino: u64,
    name: *const u8,
    name_len: usize,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() {
        return 22;
    }
    let bytes = unsafe { slice::from_raw_parts(name, name_len) };
    match unsafe { &*h }.core.lookup(dir_ino, bytes) {
        Ok((_, a)) => {
            unsafe { *out_attr = to_c_attr(a) };
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_create(
    h: *const DevFsHandle,
    dir_ino: u64,
    name: *const u8,
    name_len: usize,
    mode: u32,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() {
        return 22;
    }
    let bytes = unsafe { slice::from_raw_parts(name, name_len) };
    match unsafe { &*h }
        .core
        .create(dir_ino, bytes, mode, CreateMode::Guarded)
    {
        Ok((_, a)) => {
            unsafe { *out_attr = to_c_attr(a) };
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_mkdir(
    h: *const DevFsHandle,
    dir_ino: u64,
    name: *const u8,
    name_len: usize,
    mode: u32,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() {
        return 22;
    }
    let bytes = unsafe { slice::from_raw_parts(name, name_len) };
    match unsafe { &*h }.core.mkdir(dir_ino, bytes, mode) {
        Ok((_, a)) => {
            unsafe { *out_attr = to_c_attr(a) };
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_symlink(
    h: *const DevFsHandle,
    dir_ino: u64,
    name: *const u8,
    name_len: usize,
    target: *const u8,
    target_len: usize,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || target.is_null() || out_attr.is_null() {
        return 22;
    }
    let n = unsafe { slice::from_raw_parts(name, name_len) };
    let t = unsafe { slice::from_raw_parts(target, target_len) };
    match unsafe { &*h }.core.symlink(dir_ino, n, t) {
        Ok((_, a)) => {
            unsafe { *out_attr = to_c_attr(a) };
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_readlink(
    h: *const DevFsHandle,
    ino: u64,
    buf: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> i32 {
    if h.is_null() || buf.is_null() || out_len.is_null() {
        return 22;
    }
    match unsafe { &*h }.core.readlink(ino) {
        Ok(tgt) => {
            let n = tgt.len().min(cap);
            unsafe {
                std::ptr::copy_nonoverlapping(tgt.as_ptr(), buf, n);
                *out_len = n;
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_remove(
    h: *const DevFsHandle,
    dir_ino: u64,
    name: *const u8,
    name_len: usize,
    is_dir: bool,
    out_dir_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() {
        return 22;
    }
    let bytes = unsafe { slice::from_raw_parts(name, name_len) };
    let res = if is_dir {
        unsafe { &*h }.core.rmdir(dir_ino, bytes)
    } else {
        unsafe { &*h }.core.remove(dir_ino, bytes)
    };
    match res {
        Ok(a) => {
            if !out_dir_attr.is_null() {
                unsafe { *out_dir_attr = to_c_attr(a) };
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_rename(
    h: *const DevFsHandle,
    from_dir: u64,
    from_name: *const u8,
    from_len: usize,
    to_dir: u64,
    to_name: *const u8,
    to_len: usize,
) -> i32 {
    if h.is_null() || from_name.is_null() || to_name.is_null() {
        return 22;
    }
    let fn_b = unsafe { slice::from_raw_parts(from_name, from_len) };
    let tn_b = unsafe { slice::from_raw_parts(to_name, to_len) };
    match unsafe { &*h }.core.rename(from_dir, fn_b, to_dir, tn_b) {
        Ok(()) => 0,
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_read(
    h: *const DevFsHandle,
    ino: u64,
    offset: u64,
    buf: *mut u8,
    len: usize,
    out_read: *mut usize,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || out_read.is_null() {
        return 22;
    }
    match unsafe { &*h }.core.read(ino, offset, len) {
        Ok((bytes, _, a)) => {
            let n = bytes.len().min(len);
            if n > 0 && !buf.is_null() {
                unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), buf, n) };
            }
            unsafe { *out_read = n };
            if !out_attr.is_null() {
                unsafe { *out_attr = to_c_attr(a) };
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_write(
    h: *const DevFsHandle,
    ino: u64,
    offset: u64,
    buf: *const u8,
    len: usize,
    out_written: *mut usize,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || out_written.is_null() {
        return 22;
    }
    let data = if len == 0 || buf.is_null() {
        &[]
    } else {
        unsafe { slice::from_raw_parts(buf, len) }
    };
    match unsafe { &*h }.core.write(ino, offset, data) {
        Ok((n, a)) => {
            unsafe { *out_written = n };
            if !out_attr.is_null() {
                unsafe { *out_attr = to_c_attr(a) };
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_readdir(
    h: *const DevFsHandle,
    dir_ino: u64,
    cookie: u64,
    out_entries: *mut DevFsDirEntry,
    max_entries: usize,
    out_count: *mut usize,
    out_eof: *mut bool,
) -> i32 {
    if h.is_null() || out_entries.is_null() || out_count.is_null() || out_eof.is_null() {
        return 22;
    }
    let core = &unsafe { &*h }.core;
    match core.readdir(dir_ino, cookie, max_entries) {
        Ok((entries, eof, _)) => {
            let slice = unsafe { slice::from_raw_parts_mut(out_entries, max_entries) };
            let mut count = 0usize;
            for e in entries.into_iter().take(max_entries) {
                let ftype = core
                    .getattr(e.ino)
                    .map(|a| match a.ftype {
                        FileType::Reg => 1,
                        FileType::Dir => 2,
                        FileType::Symlink => 3,
                    })
                    .unwrap_or(1);
                let mut name = [0u8; 256];
                let nlen = e.name.len().min(255);
                name[..nlen].copy_from_slice(&e.name[..nlen]);
                slice[count] = DevFsDirEntry {
                    ino: e.ino,
                    cookie: e.cookie,
                    ftype,
                    name_len: nlen as u32,
                    name,
                };
                count += 1;
            }
            unsafe {
                *out_count = count;
                *out_eof = eof;
            }
            0
        }
        Err(e) => to_errno(e),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_get_digest_xattr(
    h: *const DevFsHandle,
    ino: u64,
    out_sha256: *mut u8,
) -> i32 {
    if h.is_null() || out_sha256.is_null() {
        return 22;
    }
    match unsafe { &*h }.core.immutable_blob_id(ino) {
        Ok(Some(blob)) => {
            unsafe { std::ptr::copy_nonoverlapping(blob.sha256.as_ptr(), out_sha256, 32) };
            0
        }
        Ok(None) => 93, // ENOATTR on macOS
        Err(e) => to_errno(e),
    }
}
