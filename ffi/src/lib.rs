//! Thin C-ABI bridge exposing `devfs::tcb` to Apple FSKit (Swift).
//! All `unsafe` pointer dereferencing is quarantined strictly in this adapter crate;
//! the `devfs` core TCB crate remains 100% `#![forbid(unsafe_code)]`.

use std::ffi::{c_char, c_void, CStr};
use std::path::PathBuf;
use std::slice;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, RwLock, Weak};

use devfs::metrics::{spawn_http_metrics_server, ExtensionMetrics};
use devfs::ros::bytestream_fetcher::{RemoteCasConfig, RemoteCasFetcher};
use devfs::ros::{BazelRosService, RosServer};
use devfs::tcb::cas::CasStore;
use devfs::tcb::core::{Attr, FileType, FsCore, FsError, SetAttr, TimeSpec};

type ExtMetricsTarget = (Weak<ExtensionMetrics>, Weak<FsCore>);
static EXT_METRICS_SLOT: OnceLock<RwLock<Option<ExtMetricsTarget>>> = OnceLock::new();

fn register_extension_metrics(metrics: &Arc<ExtensionMetrics>, core: &Arc<FsCore>) {
    let slot = EXT_METRICS_SLOT.get_or_init(|| {
        let cell: RwLock<Option<ExtMetricsTarget>> = RwLock::new(None);
        let _ = spawn_http_metrics_server(9109, move |path| {
            let pair = EXT_METRICS_SLOT
                .get()
                .and_then(|s| s.read().ok().and_then(|g| g.clone()))
                .and_then(|(wm, wc)| Some((wm.upgrade()?, wc.upgrade()?)));
            match (path, pair) {
                ("/healthz", Some(_)) => (200, "text/plain; charset=utf-8", "ok\n".into()),
                ("/healthz", None) => (503, "text/plain; charset=utf-8", "volume unloaded\n".into()),
                ("/metrics" | "/", Some((m, c))) => (200, "text/plain; version=0.0.4; charset=utf-8", m.render_prometheus(&c)),
                ("/metrics" | "/", None) => (503, "text/plain; charset=utf-8", "volume unloaded\n".into()),
                _ => (404, "text/plain; charset=utf-8", "not found\n".into()),
            }
        });
        cell
    });
    if let Ok(mut g) = slot.write() {
        *g = Some((Arc::downgrade(metrics), Arc::downgrade(core)));
    }
}

pub struct DevFsHandle {
    core: Arc<FsCore>,
    ros_svc: BazelRosService,
    _ros: RosServer,
    metrics: Arc<ExtensionMetrics>,
}

#[repr(C)]
pub struct DevFsAttr {
    pub ino: u64,
    pub parent_ino: u64,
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
    pub cookie: u64,
    pub attr: DevFsAttr,
    pub name_len: u32,
    pub name: [u8; 256],
}

fn to_c_attr(a: Attr) -> DevFsAttr {
    DevFsAttr {
        ino: a.ino,
        parent_ino: a.parent_ino,
        ftype: match a.ftype { FileType::Reg => 1, FileType::Dir => 2, FileType::Symlink => 3 },
        mode: a.mode, nlink: a.nlink, uid: a.uid, gid: a.gid, size: a.size,
        atime_sec: a.atime.sec, atime_nsec: a.atime.nsec,
        mtime_sec: a.mtime.sec, mtime_nsec: a.mtime.nsec,
        ctime_sec: a.ctime.sec, ctime_nsec: a.ctime.nsec,
    }
}

fn to_errno(e: FsError) -> i32 {
    match e {
        FsError::NotFound => 2,
        FsError::PermissionDenied => 13,
        FsError::AlreadyExists => 17,
        FsError::CrossDevice => 18,
        FsError::NotDir => 20,
        FsError::IsDir => 21,
        FsError::InvalidInput => 22,
        FsError::ReadOnly => 30,
        FsError::NotSupported => 45,
        FsError::NotEmpty => 66,
        FsError::Stale => 70,
        FsError::IntegrityMismatch | FsError::Io(_) => 5,
    }
}

#[inline]
fn record_vfs(h: &DevFsHandle, op_idx: usize, f: impl FnOnce() -> i32) -> i32 {
    let t0 = h.metrics.begin_vfs();
    let rc = f();
    h.metrics.end_vfs(op_idx, t0, rc);
    rc
}

fn opt_cstr(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() { return None; }
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().ok()?.trim();
    if s.is_empty() { None } else { Some(s.to_string()) }
}

#[inline]
unsafe fn write_attr(out: *mut DevFsAttr, a: Attr) {
    if !out.is_null() { unsafe { *out = to_c_attr(a) }; }
}

// ---- Lifecycle & Host Proxy ----

/// Opens a `DevFsHandle` backed by a local CAS, REv2 `ByteStream` fetcher, and in-process Bazel ROS server.
///
/// # Safety
/// Every non-null `*const c_char` must point to a valid NUL-terminated UTF-8 string; `out_ros_port`, if non-null, must be writable.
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
    let Some(cas_str) = opt_cstr(cas_root) else { return std::ptr::null_mut(); };
    let mount_path = opt_cstr(mount_root).map(PathBuf::from).unwrap_or_default();
    let Ok(cas) = CasStore::open(&cas_str).map(Arc::new) else { return std::ptr::null_mut(); };
    let mut cfg = RemoteCasConfig {
        endpoint: opt_cstr(remote_cache_uri),
        tls_ca_path: opt_cstr(tls_ca_path).map(PathBuf::from),
        ..Default::default()
    };
    if let (Some(k), Some(v)) = (opt_cstr(header_key), opt_cstr(header_val)) {
        cfg.headers.push((k, v));
    }
    let Ok(remote_fetcher) = RemoteCasFetcher::new(cfg) else { return std::ptr::null_mut(); };
    let metrics = Arc::new(ExtensionMetrics::new());
    remote_fetcher.set_metrics(Arc::clone(&metrics));
    let core = Arc::new(FsCore::new(Arc::clone(&cas), remote_fetcher.clone(), uid, gid));
    let svc = BazelRosService::new_with_remote(Arc::clone(&core), cas, remote_fetcher, mount_path);
    svc.set_extension_metrics(Arc::clone(&metrics));
    let Ok(ros) = RosServer::start_service(&format!("127.0.0.1:{ros_port}"), svc.clone()) else {
        return std::ptr::null_mut();
    };
    if !out_ros_port.is_null() { unsafe { *out_ros_port = ros.addr().port() }; }
    if ros_port != 0 {
        register_extension_metrics(&metrics, &core);
    }
    Box::into_raw(Box::new(DevFsHandle { core, ros_svc: svc, _ros: ros, metrics }))
}

pub type DevFsRevokeHook = Option<unsafe extern "C" fn(*mut c_void, u64)>;

/// Installs (or clears when `hook` is `None`) the FSKit regular-file cache-revocation callback.
///
/// # Safety
/// `h` must be null or a live handle from [`devfs_open_with_ros`]; `ctx` must remain valid until cleared or [`devfs_close`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_set_revoke_hook(h: *mut DevFsHandle, hook: DevFsRevokeHook, ctx: *mut c_void) {
    if h.is_null() { return; }
    let svc = &unsafe { &*h }.ros_svc;
    match hook {
        Some(cb) => {
            let ctx_addr = ctx as usize;
            svc.set_revoke_hook(Some(Arc::new(move |replaced_ino| {
                unsafe { cb(ctx_addr as *mut c_void, replaced_ino) };
            })));
        }
        None => svc.set_revoke_hook(None),
    }
}

/// Runs the blocking unsandboxed host ROS proxy and Prometheus Golden-4 metrics HTTP server.
///
/// # Safety
/// `mount_root` and optional `cas_root` must be null or valid NUL-terminated UTF-8 strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_run_ros_proxy(
    listen_port: u16,
    upstream_port: u16,
    mount_root: *const c_char,
    cas_root: *const c_char,
    metrics_port: u16,
    ext_metrics_port: u16,
) -> i32 {
    let Some(mnt) = opt_cstr(mount_root) else { return 22; };
    match devfs::ros::run_ros_vfs_proxy(
        listen_port, upstream_port, PathBuf::from(mnt), opt_cstr(cas_root).map(PathBuf::from),
        metrics_port, ext_metrics_port,
    ) {
        Ok(()) => 0,
        Err(_) => 5,
    }
}

/// Closes and frees a handle returned by [`devfs_open_with_ros`].
///
/// # Safety
/// `h` must be null or a unique, live pointer from [`devfs_open_with_ros`] with no concurrent callers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_close(h: *mut DevFsHandle) {
    if !h.is_null() { drop(unsafe { Box::from_raw(h) }); }
}

/// Returns the root directory inode ID for `h`.
///
/// # Safety
/// `h` must be null or a live handle from [`devfs_open_with_ros`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_root_ino(h: *const DevFsHandle) -> u64 {
    if h.is_null() { return 0; }
    unsafe { &*h }.core.root_ino()
}

// ---- Core VFS Operations ----

/// Reads attributes for `ino`.
///
/// # Safety
/// `h` must be a live handle and `out_attr` must be valid for writes when non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_getattr(h: *const DevFsHandle, ino: u64, out_attr: *mut DevFsAttr) -> i32 {
    if h.is_null() || out_attr.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 1, || match handle.core.getattr(ino) {
        Ok(a) => { unsafe { write_attr(out_attr, a) }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Updates mode, size, and/or mtime on `ino`.
///
/// # Safety
/// `h` must be a live handle and `out_attr`, if non-null, must be valid for writes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_setattr(
    h: *const DevFsHandle, ino: u64,
    set_mode: bool, mode: u32,
    set_size: bool, size: u64,
    set_mtime: bool, mtime_sec: u32, mtime_nsec: u32,
    out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() { return 22; }
    let handle = unsafe { &*h };
    let sa = SetAttr {
        mode: set_mode.then_some(mode),
        size: set_size.then_some(size),
        atime: None,
        mtime: set_mtime.then_some(TimeSpec { sec: mtime_sec, nsec: mtime_nsec }),
    };
    record_vfs(handle, 2, || match handle.core.setattr(ino, sa) {
        Ok(a) => { unsafe { write_attr(out_attr, a) }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Looks up `name[..name_len]` inside `dir_ino`.
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, and `out_attr` valid for writes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_lookup(
    h: *const DevFsHandle, dir_ino: u64, name: *const u8, name_len: usize, out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    record_vfs(handle, 0, || match handle.core.lookup(dir_ino, name_b) {
        Ok((_, a)) => { unsafe { write_attr(out_attr, a) }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Creates a new regular file in `dir_ino`, returning both child and updated parent directory attrs in one lock.
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, `out_attr` valid for writes, and `out_dir_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_create(
    h: *const DevFsHandle, dir_ino: u64, name: *const u8, name_len: usize, mode: u32,
    out_attr: *mut DevFsAttr, out_dir_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    record_vfs(handle, 3, || match handle.core.create_with_dir_attr(dir_ino, name_b, mode) {
        Ok((_, a, da)) => { unsafe { write_attr(out_attr, a); write_attr(out_dir_attr, da); }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Creates a new subdirectory in `dir_ino`, returning both child and updated parent directory attrs in one lock.
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, `out_attr` valid for writes, and `out_dir_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_mkdir(
    h: *const DevFsHandle, dir_ino: u64, name: *const u8, name_len: usize, mode: u32,
    out_attr: *mut DevFsAttr, out_dir_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    record_vfs(handle, 4, || match handle.core.mkdir_with_dir_attr(dir_ino, name_b, mode) {
        Ok((_, a, da)) => { unsafe { write_attr(out_attr, a); write_attr(out_dir_attr, da); }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Creates a symbolic link in `dir_ino`, returning both child and updated parent directory attrs in one lock.
///
/// # Safety
/// `h` must be live, `name`/`target` valid for their lengths, `out_attr` valid for writes, and `out_dir_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_symlink(
    h: *const DevFsHandle, dir_ino: u64, name: *const u8, name_len: usize,
    target: *const u8, target_len: usize, out_attr: *mut DevFsAttr, out_dir_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || target.is_null() || out_attr.is_null() { return 22; }
    let handle = unsafe { &*h };
    let (name_b, tgt_b) = (unsafe { slice::from_raw_parts(name, name_len) }, unsafe { slice::from_raw_parts(target, target_len) });
    record_vfs(handle, 5, || match handle.core.symlink_with_dir_attr(dir_ino, name_b, tgt_b) {
        Ok((_, a, da)) => { unsafe { write_attr(out_attr, a); write_attr(out_dir_attr, da); }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Reads symlink target bytes of `ino` into `buf[..cap]` and optionally writes symlink attrs in one read lock.
///
/// # Safety
/// `h` must be live, `buf` writable for `cap` bytes, `out_len` writable, and `out_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_readlink(
    h: *const DevFsHandle, ino: u64, buf: *mut u8, cap: usize, out_len: *mut usize, out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || buf.is_null() || out_len.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 6, || match handle.core.readlink_with_attr(ino) {
        Ok((tgt, a)) => {
            let n = tgt.len().min(cap);
            unsafe {
                std::ptr::copy_nonoverlapping(tgt.as_ptr(), buf, n);
                *out_len = n;
                write_attr(out_attr, a);
            }
            0
        }
        Err(e) => to_errno(e),
    })
}

/// Removes a file or empty directory from `dir_ino`.
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, and `out_dir_attr`, if non-null, writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_remove(
    h: *const DevFsHandle, dir_ino: u64, name: *const u8, name_len: usize, is_dir: bool, out_dir_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    let op_idx = if is_dir { 13 } else { 7 };
    record_vfs(handle, op_idx, || {
        let res = if is_dir { handle.core.rmdir(dir_ino, name_b) } else { handle.core.remove(dir_ino, name_b) };
        match res {
            Ok(a) => { unsafe { write_attr(out_dir_attr, a) }; 0 }
            Err(e) => to_errno(e),
        }
    })
}

/// Atomically renames an entry within the same view.
///
/// # Safety
/// `h` must be live and `from_name`/`to_name` valid for their respective byte lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_rename(
    h: *const DevFsHandle,
    from_dir: u64, from_name: *const u8, from_len: usize,
    to_dir: u64, to_name: *const u8, to_len: usize,
) -> i32 {
    if h.is_null() || from_name.is_null() || to_name.is_null() { return 22; }
    let handle = unsafe { &*h };
    let (fn_b, tn_b) = (unsafe { slice::from_raw_parts(from_name, from_len) }, unsafe { slice::from_raw_parts(to_name, to_len) });
    record_vfs(handle, 8, || handle.core.rename(from_dir, fn_b, to_dir, tn_b).map_or_else(to_errno, |()| 0))
}

/// Reads up to `len` bytes from `ino` at `offset` into `buf`.
///
/// # Safety
/// `h` must be live, `buf` writable for `len` bytes when `len > 0`, `out_read` writable, and `out_attr`, if non-null, writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_read(
    h: *const DevFsHandle, ino: u64, offset: u64, buf: *mut u8, len: usize,
    out_read: *mut usize, out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || out_read.is_null() { return 22; }
    let handle = unsafe { &*h };
    let was_local = handle.core.is_read_local(ino);
    record_vfs(handle, 9, || match handle.core.read(ino, offset, len) {
        Ok((bytes, _, a)) => {
            let n = bytes.len().min(len);
            if n > 0 && !buf.is_null() { unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), buf, n) }; }
            unsafe { *out_read = n; write_attr(out_attr, a); }
            handle.metrics.vfs_bytes_read.fetch_add(n as u64, Ordering::Relaxed);
            if was_local { handle.metrics.cas_reads_local.fetch_add(1, Ordering::Relaxed); }
            0
        }
        Err(e) => {
            if matches!(e, FsError::IntegrityMismatch) {
                handle.metrics.cas_integrity_mismatches.fetch_add(1, Ordering::Relaxed);
            }
            to_errno(e)
        }
    })
}

/// Writes `len` bytes from `buf` into `ino` at `offset` (triggering CoW on immutable files).
///
/// # Safety
/// `h` must be live, `buf` readable for `len` bytes when `len > 0`, `out_written` writable, and `out_attr`, if non-null, writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_write(
    h: *const DevFsHandle, ino: u64, offset: u64, buf: *const u8, len: usize,
    out_written: *mut usize, out_attr: *mut DevFsAttr,
) -> i32 {
    if h.is_null() || out_written.is_null() { return 22; }
    let handle = unsafe { &*h };
    let data = if len == 0 || buf.is_null() { &[] } else { unsafe { slice::from_raw_parts(buf, len) } };
    record_vfs(handle, 10, || match handle.core.write(ino, offset, data) {
        Ok((n, a)) => {
            unsafe { *out_written = n; write_attr(out_attr, a); }
            handle.metrics.vfs_bytes_written.fetch_add(n as u64, Ordering::Relaxed);
            0
        }
        Err(e) => to_errno(e),
    })
}

/// Lists up to `max_entries` directory entries starting strictly after `cookie`.
///
/// # Safety
/// `h` must be live, `out_entries` writable for `max_entries` elements, and `out_count`/`out_eof` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_readdir(
    h: *const DevFsHandle, dir_ino: u64, cookie: u64,
    out_entries: *mut DevFsDirEntry, max_entries: usize,
    out_count: *mut usize, out_eof: *mut bool,
) -> i32 {
    if h.is_null() || out_entries.is_null() || out_count.is_null() || out_eof.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 11, || match handle.core.readdir(dir_ino, cookie, max_entries) {
        Ok((entries, eof, _)) => {
            let slice = unsafe { slice::from_raw_parts_mut(out_entries, max_entries) };
            let mut count = 0usize;
            for e in entries.into_iter().take(max_entries) {
                let mut name = [0u8; 256];
                let nlen = e.name.len().min(255);
                name[..nlen].copy_from_slice(&e.name[..nlen]);
                slice[count] = DevFsDirEntry { cookie: e.cookie, attr: to_c_attr(e.attr), name_len: nlen as u32, name };
                count += 1;
            }
            unsafe { *out_count = count; *out_eof = eof; }
            0
        }
        Err(e) => to_errno(e),
    })
}

/// Returns `true` if reading `ino` will not block on a remote CAS network fetch.
///
/// # Safety
/// `h` must be null or a live handle from [`devfs_open_with_ros`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_is_read_local(h: *const DevFsHandle, ino: u64) -> bool {
    !h.is_null() && unsafe { &*h }.core.is_read_local(ino)
}

/// Copies the 32-byte verified SHA-256 digest of an immutable file into `out_sha256` (or returns `ENOATTR`).
///
/// # Safety
/// `h` must be live and `out_sha256` must be valid for 32 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn devfs_get_digest_xattr(h: *const DevFsHandle, ino: u64, out_sha256: *mut u8) -> i32 {
    if h.is_null() || out_sha256.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 12, || match handle.core.immutable_blob_id(ino) {
        Ok(Some(blob)) => {
            unsafe { std::ptr::copy_nonoverlapping(blob.sha256.as_ptr(), out_sha256, 32) };
            handle.metrics.xattr_digest_hits.fetch_add(1, Ordering::Relaxed);
            0
        }
        Ok(None) => 93, // ENOATTR
        Err(e) => to_errno(e),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    #[test]
    fn ffi_c_abi_500_entry_paginated_readdir_read_write_and_xattr() {
        let dir = std::env::temp_dir().join(format!("devfs_ffi_seam_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let c_cas = CString::new(dir.to_str().unwrap()).unwrap();
        let c_mnt = CString::new("/tmp/devfs_mnt_test").unwrap();
        let mut bound_port: u16 = 0;

        unsafe {
            let h = devfs_open_with_ros(
                c_cas.as_ptr(), c_mnt.as_ptr(), 0,
                std::ptr::null(), std::ptr::null(), std::ptr::null(), std::ptr::null(),
                501, 20, &mut bound_port,
            );
            assert!(!h.is_null() && bound_port > 0);
            let root = devfs_root_ino(h);
            let vid = (&*h).core.create_view(b"v_ffi").unwrap();
            let mut vattr = std::mem::zeroed::<DevFsAttr>();
            assert_eq!(devfs_lookup(h, root, b"v_ffi".as_ptr(), 5, &mut vattr), 0);

            // Create 500 entries and paginate through 128-entry C-ABI buffers (verifies >128 & inline DevFsAttr!).
            for i in 0..500 {
                let name = format!("item_{i:04}");
                let mut a = std::mem::zeroed::<DevFsAttr>();
                let mut da = std::mem::zeroed::<DevFsAttr>();
                assert_eq!(devfs_create(h, vattr.ino, name.as_ptr(), name.len(), 0o644, &mut a, &mut da), 0);
                assert_eq!(da.ino, vattr.ino);
                assert_eq!(a.parent_ino, vattr.ino);
                if i == 0 {
                    let mut written = 0usize;
                    let payload = b"ffi_verified_payload";
                    assert_eq!(devfs_write(h, a.ino, 0, payload.as_ptr(), payload.len(), &mut written, &mut a), 0);
                    assert_eq!(written, payload.len());
                    let mut rbuf = [0u8; 32];
                    let mut nread = 0usize;
                    assert_eq!(devfs_read(h, a.ino, 0, rbuf.as_mut_ptr(), rbuf.len(), &mut nread, &mut a), 0);
                    assert_eq!(&rbuf[..nread], payload);
                    // Dirty file has no immutable sha256 xattr -> ENOATTR (93).
                    let mut dig = [0u8; 32];
                    assert_eq!(devfs_get_digest_xattr(h, a.ino, dig.as_mut_ptr()), 93);
                }
            }

            // Stage an immutable blob and verify O(1) devfs.sha256 xattr via C-ABI!
            let blob = devfs::tcb::cas::BlobId::from_bytes(b"immutable_xattr");
            let imm_ino = (&*h).core.stage_file_tracked(vid, b"staged.bin", blob, true).unwrap().ino;
            let mut dig = [0u8; 32];
            assert_eq!(devfs_get_digest_xattr(h, imm_ino, dig.as_mut_ptr()), 0);
            assert_eq!(dig, blob.sha256);

            let (mut cookie, mut seen) = (0u64, 0usize);
            let mut buf: Vec<DevFsDirEntry> = (0..128).map(|_| std::mem::zeroed()).collect();
            loop {
                let (mut count, mut eof) = (0usize, false);
                assert_eq!(devfs_readdir(h, vattr.ino, cookie, buf.as_mut_ptr(), 128, &mut count, &mut eof), 0);
                for e in &buf[..count] {
                    assert!(e.attr.ino > 0 && e.name_len > 0);
                    cookie = e.cookie;
                    seen += 1;
                }
                if eof || count == 0 { break; }
            }
            assert_eq!(seen, 501, "paginated C-ABI readdir must return all 500 created + 1 staged files");
            devfs_close(h);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
