//! Thin C-ABI bridge exposing `bazelfs::tcb` to Apple FSKit (Swift).
//! All `unsafe` pointer dereferencing is quarantined strictly in this adapter crate;
//! the `bazelfs` core TCB crate remains 100% `#![forbid(unsafe_code)]`.

use std::ffi::{c_char, c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::slice;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, RwLock, Weak};

use bazelfs::metrics::{
    extension_http, spawn_http_metrics_server, ExtensionMetrics, HttpDiskCachePromoter,
};
use bazelfs::ros::bytestream_fetcher::{RemoteCasConfig, RemoteCasFetcher};
use bazelfs::ros::{BazelRosService, RosServer};
use bazelfs::tcb::cas::CasStore;
use bazelfs::tcb::core::{Attr, FileType, FsCore, FsError, SetAttr, TimeSpec};

type ExtMetricsTarget = (Weak<ExtensionMetrics>, Weak<FsCore>);
static EXT_METRICS_SLOT: OnceLock<RwLock<Option<ExtMetricsTarget>>> = OnceLock::new();

fn register_extension_metrics(metrics: &Arc<ExtensionMetrics>, core: &Arc<FsCore>) {
    let slot = EXT_METRICS_SLOT.get_or_init(|| {
        let cell: RwLock<Option<ExtMetricsTarget>> = RwLock::new(None);
        let _ = spawn_http_metrics_server(9109, move |method, path| {
            let pair = EXT_METRICS_SLOT
                .get()
                .and_then(|s| s.read().ok().and_then(|g| g.clone()))
                .and_then(|(wm, wc)| Some((wm.upgrade()?, wc.upgrade()?)));
            match pair {
                Some((m, c)) => extension_http(method, path, &m, &c),
                None => (503, "text/plain; charset=utf-8", "volume unloaded\n".into()),
            }
        });
        cell
    });
    if let Ok(mut g) = slot.write() {
        *g = Some((Arc::downgrade(metrics), Arc::downgrade(core)));
    }
}

pub struct BazelFsHandle {
    // Drop `_ros` first so its Tokio runtime shuts down on the caller thread before
    // `core`/`ros_svc` release the last `Arc<RemoteCasFetcher>` (which owns its own runtime).
    _ros: RosServer,
    core: Arc<FsCore>,
    ros_svc: BazelRosService,
    metrics: Arc<ExtensionMetrics>,
}

#[repr(C)]
pub struct BazelFsAttr {
    pub ino: u64,
    pub parent_ino: u64,
    pub ftype: u32,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_sec: i64,
    pub atime_nsec: u32,
    pub mtime_sec: i64,
    pub mtime_nsec: u32,
    pub ctime_sec: i64,
    pub ctime_nsec: u32,
    pub btime_sec: i64,
    pub btime_nsec: u32,
}

#[repr(C)]
pub struct BazelFsDirEntry {
    pub cookie: u64,
    pub attr: BazelFsAttr,
    pub name_len: u32,
    pub name: [u8; 256],
}

#[repr(C)]
pub struct BazelFsNameEntry {
    pub cookie: u64,
    pub ino: u64,
    pub ftype: u32,
    pub name_len: u32,
    pub name: [u8; 256],
}

fn to_c_attr(a: Attr) -> BazelFsAttr {
    BazelFsAttr {
        ino: a.ino,
        parent_ino: a.parent_ino,
        ftype: match a.ftype { FileType::Reg => 1, FileType::Dir => 2, FileType::Symlink => 3 },
        mode: a.mode, nlink: a.nlink, uid: a.uid, gid: a.gid, size: a.size,
        atime_sec: a.atime.sec, atime_nsec: a.atime.nsec,
        mtime_sec: a.mtime.sec, mtime_nsec: a.mtime.nsec,
        ctime_sec: a.ctime.sec, ctime_nsec: a.ctime.nsec,
        btime_sec: a.btime.sec, btime_nsec: a.btime.nsec,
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
        FsError::FileTooLarge => 27, // EFBIG on macOS
        FsError::ReadOnly => 30,
        FsError::WouldBlock => 35, // EAGAIN on macOS
        FsError::NotSupported => 45,
        FsError::NameTooLong => 63, // ENAMETOOLONG on macOS
        FsError::NotEmpty => 66,
        FsError::Stale => 70,
        FsError::IntegrityMismatch | FsError::Io(_) => 5,
    }
}

#[inline]
fn record_vfs(h: &BazelFsHandle, op_idx: usize, f: impl FnOnce() -> i32) -> i32 {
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
unsafe fn write_attr(out: *mut BazelFsAttr, a: Attr) {
    if !out.is_null() { unsafe { *out = to_c_attr(a) }; }
}

// ---- Lifecycle & Host Proxy ----

fn exclusive_copy_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    let mut reader = std::fs::File::open(src)?;
    let mut writer = std::fs::OpenOptions::new().write(true).create_new(true).open(dst)?;
    if let Err(e) = std::io::copy(&mut reader, &mut writer) {
        drop(writer);
        let _ = std::fs::remove_file(dst);
        return Err(e);
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn clonefile_or_copy(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    unsafe extern "C" {
        fn clonefile(src: *const c_char, dst: *const c_char, flags: u32) -> std::ffi::c_int;
    }
    let c_src = CString::new(src.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in src path"))?;
    let c_dst = CString::new(dst.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in dst path"))?;
    // SAFETY: `c_src` and `c_dst` are valid NUL-terminated paths; APFS `clonefile` creates a CoW
    // independent inode with 0 bytes copied and fails with EEXIST if `dst` already exists (B35).
    let rc = unsafe { clonefile(c_src.as_ptr(), c_dst.as_ptr(), 0) };
    if rc == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    if err.kind() == std::io::ErrorKind::AlreadyExists {
        return Err(err);
    }
    // Cross-volume / non-APFS fallback still uses O_CREAT|O_EXCL (`create_new`) so an existing
    // temp destination can NEVER be overwritten (F1/B35).
    exclusive_copy_file(src, dst)
}

#[cfg(not(target_os = "macos"))]
fn clonefile_or_copy(src: &Path, dst: &Path) -> std::io::Result<()> {
    exclusive_copy_file(src, dst)
}

/// Opens a `BazelFsHandle` backed by a local CAS, REv2 `ByteStream` fetcher, and in-process Bazel ROS server.
///
/// # Safety
/// Every non-null `*const c_char` must point to a valid NUL-terminated UTF-8 string; `out_ros_port`, if non-null, must be writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_open_with_ros(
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
) -> *mut BazelFsHandle {
    let Some(cas_str) = opt_cstr(cas_root) else { return std::ptr::null_mut(); };
    let cas_path = PathBuf::from(&cas_str);
    let mount_path = opt_cstr(mount_root).map(PathBuf::from).unwrap_or_default();
    let Ok(cas) = CasStore::open(&cas_path).map(Arc::new) else { return std::ptr::null_mut(); };
    cas.sweep_prior_mount_scratch();
    if ros_port != 0 {
        cas.set_local_promoter(Some(Arc::new(HttpDiskCachePromoter::from_cas_root(cas_path.clone()))));
    }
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
    let Ok(svc) = BazelRosService::try_new_with_remote(Arc::clone(&core), cas, remote_fetcher, mount_path) else {
        return std::ptr::null_mut();
    };
    svc.set_extension_metrics(Arc::clone(&metrics));
    let Ok(ros) = RosServer::start_service(&format!("127.0.0.1:{ros_port}"), svc.clone()) else {
        return std::ptr::null_mut();
    };
    if !out_ros_port.is_null() { unsafe { *out_ros_port = ros.addr().port() }; }
    if ros_port != 0 {
        register_extension_metrics(&metrics, &core);
    }
    Box::into_raw(Box::new(BazelFsHandle { core, ros_svc: svc, _ros: ros, metrics }))
}

pub type BazelFsRevokeHook = Option<unsafe extern "C" fn(*mut c_void, u64)>;

/// Installs (or clears when `hook` is `None`) the FSKit regular-file cache-revocation callback.
///
/// # Safety
/// `h` must be null or a live handle from [`bazelfs_open_with_ros`]; `ctx` must remain valid until cleared or [`bazelfs_close`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_set_revoke_hook(h: *mut BazelFsHandle, hook: BazelFsRevokeHook, ctx: *mut c_void) {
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
pub unsafe extern "C" fn bazelfs_run_ros_proxy(
    listen_port: u16,
    upstream_port: u16,
    mount_root: *const c_char,
    cas_root: *const c_char,
    metrics_port: u16,
    ext_metrics_port: u16,
) -> i32 {
    unsafe {
        bazelfs_run_ros_proxy_ex(
            listen_port,
            upstream_port,
            mount_root,
            cas_root,
            metrics_port,
            ext_metrics_port,
            false,
        )
    }
}

/// Runs the blocking unsandboxed host ROS proxy, Prometheus metrics server, and optional
/// experimental local REAPI v2 cache (`experimental_local_reapi`, default off).
///
/// # Safety
/// `mount_root` and optional `cas_root` must be null or valid NUL-terminated UTF-8 strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_run_ros_proxy_ex(
    listen_port: u16,
    upstream_port: u16,
    mount_root: *const c_char,
    cas_root: *const c_char,
    metrics_port: u16,
    ext_metrics_port: u16,
    experimental_local_reapi: bool,
) -> i32 {
    let Some(mnt) = opt_cstr(mount_root) else { return 22; };
    match bazelfs::ros::run_ros_vfs_proxy_with_options(
        listen_port,
        upstream_port,
        PathBuf::from(mnt),
        opt_cstr(cas_root).map(PathBuf::from),
        metrics_port,
        ext_metrics_port,
        Some(Arc::new(clonefile_or_copy)),
        experimental_local_reapi,
    ) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("bazel.fskit: ROS proxy stopped: {e}");
            5
        }
    }
}

/// Closes and frees a handle returned by [`bazelfs_open_with_ros`].
///
/// # Safety
/// `h` must be null or a unique, live pointer from [`bazelfs_open_with_ros`] with no concurrent callers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_close(h: *mut BazelFsHandle) {
    if !h.is_null() { drop(unsafe { Box::from_raw(h) }); }
}

/// Returns the root directory inode ID for `h`.
///
/// # Safety
/// `h` must be null or a live handle from [`bazelfs_open_with_ros`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_root_ino(h: *const BazelFsHandle) -> u64 {
    if h.is_null() { return 0; }
    unsafe { &*h }.core.root_ino()
}

/// Releases one FSKit item/publication ownership reservation (M1/E2-E4).
///
/// # Safety
/// `h` must be null or a live handle from [`bazelfs_open_with_ros`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_release_owner(h: *const BazelFsHandle, ino: u64) {
    if !h.is_null() {
        unsafe { &*h }.core.release_owner(ino);
    }
}

// ---- Core VFS Operations ----

/// Reads attributes for `ino`.
///
/// # Safety
/// `h` must be a live handle and `out_attr` must be valid for writes when non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_getattr(h: *const BazelFsHandle, ino: u64, out_attr: *mut BazelFsAttr) -> i32 {
    if h.is_null() || out_attr.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 1, || match handle.core.getattr(ino) {
        Ok(a) => { unsafe { write_attr(out_attr, a) }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Updates mode, size, and/or mtime on `ino`. When `local_only` is true, returns `EAGAIN` (35)
/// without recording a failed op if remote hydration or lock contention would block XPC (E33).
///
/// # Safety
/// `h` must be a live handle and `out_attr`, if non-null, must be valid for writes.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn bazelfs_setattr(
    h: *const BazelFsHandle, ino: u64,
    set_mode: bool, mode: u32,
    set_size: bool, size: u64,
    set_atime: bool, atime_sec: i64, atime_nsec: u32,
    set_mtime: bool, mtime_sec: i64, mtime_nsec: u32,
    local_only: bool, out_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() { return 22; }
    let handle = unsafe { &*h };
    let sa = SetAttr {
        mode: set_mode.then_some(mode),
        size: set_size.then_some(size),
        atime: set_atime.then_some(TimeSpec { sec: atime_sec, nsec: atime_nsec }),
        mtime: set_mtime.then_some(TimeSpec { sec: mtime_sec, nsec: mtime_nsec }),
    };
    let t0 = handle.metrics.begin_vfs();
    let res = if local_only { handle.core.setattr_local_only(ino, sa) } else { handle.core.setattr(ino, sa) };
    match res {
        Ok(a) => {
            unsafe { write_attr(out_attr, a) };
            handle.metrics.end_vfs(2, t0, 0);
            0
        }
        Err(FsError::WouldBlock) => {
            handle.metrics.inflight_vfs_ops.fetch_sub(1, Ordering::Relaxed);
            35
        }
        Err(e) => {
            let rc = to_errno(e);
            handle.metrics.end_vfs(2, t0, rc);
            rc
        }
    }
}

/// Publication-aware lookup of `name[..name_len]` inside `dir_ino` (reserves +1 `kernel_owners`, M1/E2-E5).
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, and `out_attr` valid for writes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_lookup(
    h: *const BazelFsHandle, dir_ino: u64, name: *const u8, name_len: usize, out_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    record_vfs(handle, 0, || match handle.core.lookup_published(dir_ino, name_b) {
        Ok((_, a)) => { unsafe { write_attr(out_attr, a) }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Publication-aware create of a regular file in `dir_ino` (reserves +1 `kernel_owners`, M1/E3).
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, `out_attr` valid for writes, and `out_dir_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_create(
    h: *const BazelFsHandle, dir_ino: u64, name: *const u8, name_len: usize, mode: u32,
    out_attr: *mut BazelFsAttr, out_dir_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    record_vfs(handle, 3, || match handle.core.create_published(dir_ino, name_b, mode) {
        Ok((_, a, da)) => { unsafe { write_attr(out_attr, a); write_attr(out_dir_attr, da); }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Publication-aware mkdir in `dir_ino` (reserves +1 `kernel_owners`, M1/E3).
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, `out_attr` valid for writes, and `out_dir_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_mkdir(
    h: *const BazelFsHandle, dir_ino: u64, name: *const u8, name_len: usize, mode: u32,
    out_attr: *mut BazelFsAttr, out_dir_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    record_vfs(handle, 4, || match handle.core.mkdir_published(dir_ino, name_b, mode) {
        Ok((_, a, da)) => { unsafe { write_attr(out_attr, a); write_attr(out_dir_attr, da); }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Publication-aware symlink in `dir_ino` (reserves +1 `kernel_owners`, M1/E3).
///
/// # Safety
/// `h` must be live, `name`/`target` valid for their lengths, `out_attr` valid for writes, and `out_dir_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_symlink(
    h: *const BazelFsHandle, dir_ino: u64, name: *const u8, name_len: usize,
    target: *const u8, target_len: usize, out_attr: *mut BazelFsAttr, out_dir_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || target.is_null() || out_attr.is_null() { return 22; }
    let handle = unsafe { &*h };
    let (name_b, tgt_b) = (unsafe { slice::from_raw_parts(name, name_len) }, unsafe { slice::from_raw_parts(target, target_len) });
    record_vfs(handle, 5, || match handle.core.symlink_published(dir_ino, name_b, tgt_b) {
        Ok((_, a, da)) => { unsafe { write_attr(out_attr, a); write_attr(out_dir_attr, da); }; 0 }
        Err(e) => to_errno(e),
    })
}

/// Reads symlink target bytes of `ino` into `buf[..cap]` and optionally writes symlink attrs in one read lock.
///
/// # Safety
/// `h` must be live, `buf` writable for `cap` bytes, `out_len` writable, and `out_attr` writable if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_readlink(
    h: *const BazelFsHandle, ino: u64, buf: *mut u8, cap: usize, out_len: *mut usize, out_attr: *mut BazelFsAttr,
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

/// Identity-validated atomic remove/rmdir returning both target & parent attrs in one lock (C26/D14).
///
/// # Safety
/// `h` must be live, `name` valid for `name_len` bytes, and `out_target_attr`/`out_dir_attr` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_remove_expected(
    h: *const BazelFsHandle, dir_ino: u64, name: *const u8, name_len: usize, expected_ino: u64,
    out_target_attr: *mut BazelFsAttr, out_dir_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || name.is_null() || out_target_attr.is_null() || out_dir_attr.is_null() { return 22; }
    let (handle, name_b) = (unsafe { &*h }, unsafe { slice::from_raw_parts(name, name_len) });
    let exp = (expected_ino != 0).then_some(expected_ino);
    let t0 = handle.metrics.begin_vfs();
    match handle.core.remove_expected(dir_ino, name_b, exp) {
        Ok((t_attr, d_attr, was_dir)) => {
            unsafe { write_attr(out_target_attr, t_attr); write_attr(out_dir_attr, d_attr); }
            handle.metrics.end_vfs(if was_dir { 13 } else { 7 }, t0, 0);
            0
        }
        Err(e) => {
            let rc = to_errno(e);
            handle.metrics.end_vfs(7, t0, rc);
            rc
        }
    }
}

/// Identity-validated atomic rename returning all final attrs + explicit replacement flag in one lock (C26/D15-D18).
///
/// # Safety
/// `h` must be live, name buffers valid for their lengths, and all output pointers writable.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn bazelfs_rename_expected(
    h: *const BazelFsHandle,
    from_dir: u64, from_name: *const u8, from_len: usize, expected_src: u64,
    to_dir: u64, to_name: *const u8, to_len: usize, has_expected_dst: bool, expected_dst: u64,
    out_item_attr: *mut BazelFsAttr, out_src_dir_attr: *mut BazelFsAttr, out_dst_dir_attr: *mut BazelFsAttr,
    out_has_replaced: *mut bool, out_replaced_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || from_name.is_null() || to_name.is_null()
        || out_item_attr.is_null() || out_src_dir_attr.is_null()
        || out_dst_dir_attr.is_null() || out_has_replaced.is_null() || out_replaced_attr.is_null()
    {
        return 22;
    }
    let handle = unsafe { &*h };
    let (fn_b, tn_b) = (
        unsafe { slice::from_raw_parts(from_name, from_len) },
        unsafe { slice::from_raw_parts(to_name, to_len) },
    );
    let exp_src = (expected_src != 0).then_some(expected_src);
    let exp_dst = Some(if has_expected_dst && expected_dst != 0 { Some(expected_dst) } else { None });
    record_vfs(handle, 8, || match handle.core.rename_expected(from_dir, fn_b, exp_src, to_dir, tn_b, exp_dst) {
        Ok(res) => {
            unsafe {
                write_attr(out_item_attr, res.item);
                write_attr(out_src_dir_attr, res.src_dir);
                write_attr(out_dst_dir_attr, res.dst_dir);
                if let Some(repl) = res.replaced {
                    *out_has_replaced = true;
                    write_attr(out_replaced_attr, repl);
                } else {
                    *out_has_replaced = false;
                }
            }
            0
        }
        Err(e) => to_errno(e),
    })
}

/// Direct read of up to `len` bytes from `ino` at `offset` straight into `buf` (M3/E23-E29).
/// When `local_only` is true, returns `EAGAIN` (35) without recording a failed op if hydration is needed.
/// On error, `*out_read` is 0 and `buf` contents are unspecified (E29).
///
/// # Safety
/// `h` must be live, `buf` exclusively writable & valid for `len` initialized bytes when `len > 0`
/// (non-overlapping with `out_read`/`out_attr`), `out_read` writable, and `out_attr` writable if non-null.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn bazelfs_read(
    h: *const BazelFsHandle, ino: u64, offset: u64, buf: *mut u8, len: usize,
    local_only: bool, out_read: *mut usize, out_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || out_read.is_null() { return 22; }
    if len > isize::MAX as usize || (len != 0 && buf.is_null()) { return 22; }
    unsafe { *out_read = 0; }
    let handle = unsafe { &*h };
    let dst: &mut [u8] = if len == 0 {
        &mut []
    } else {
        unsafe { slice::from_raw_parts_mut(buf, len) }
    };
    let t0 = handle.metrics.begin_vfs();
    match handle.core.read_into_with_source(ino, offset, dst, local_only) {
        Ok((n, _, a, used_remote)) => {
            unsafe { *out_read = n; write_attr(out_attr, a); }
            handle.metrics.vfs_bytes_read.fetch_add(n as u64, Ordering::Relaxed);
            // Exact per-read source attribution (warm CAS, cold CAS, dirty, and local `--disk_cache` hits).
            if !used_remote { handle.metrics.cas_reads_local.fetch_add(1, Ordering::Relaxed); }
            handle.metrics.end_vfs(9, t0, 0);
            0
        }
        Err(FsError::WouldBlock) => {
            handle.metrics.inflight_vfs_ops.fetch_sub(1, Ordering::Relaxed);
            35
        }
        Err(e) => {
            if matches!(e, FsError::IntegrityMismatch) {
                handle.metrics.cas_integrity_mismatches.fetch_add(1, Ordering::Relaxed);
            }
            let rc = to_errno(e);
            handle.metrics.end_vfs(9, t0, rc);
            rc
        }
    }
}

/// Writes `len` bytes from `buf` into `ino` at `offset` (triggering CoW on immutable files).
/// When `local_only` is true, returns `EAGAIN` (35) if CoW hydration or lock contention would block XPC.
///
/// # Safety
/// `h` must be live, `buf` readable for `len` bytes when `len > 0`, `out_written` writable, and `out_attr`, if non-null, writable.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn bazelfs_write(
    h: *const BazelFsHandle, ino: u64, offset: u64, buf: *const u8, len: usize,
    local_only: bool, out_written: *mut usize, out_attr: *mut BazelFsAttr,
) -> i32 {
    if h.is_null() || out_written.is_null() { return 22; }
    if len > isize::MAX as usize || (len != 0 && buf.is_null()) { return 22; }
    let handle = unsafe { &*h };
    let data = if len == 0 { &[] } else { unsafe { slice::from_raw_parts(buf, len) } };
    let t0 = handle.metrics.begin_vfs();
    let res = if local_only { handle.core.write_local_only(ino, offset, data) } else { handle.core.write(ino, offset, data) };
    match res {
        Ok((n, a)) => {
            unsafe { *out_written = n; write_attr(out_attr, a); }
            handle.metrics.vfs_bytes_written.fetch_add(n as u64, Ordering::Relaxed);
            handle.metrics.end_vfs(10, t0, 0);
            0
        }
        Err(FsError::WouldBlock) => {
            handle.metrics.inflight_vfs_ops.fetch_sub(1, Ordering::Relaxed);
            35
        }
        Err(e) => {
            let rc = to_errno(e);
            handle.metrics.end_vfs(10, t0, rc);
            rc
        }
    }
}

/// Lists up to `max_entries` directory entries with full attrs starting strictly after `cookie`,
/// returning the directory's live revision as `out_verifier` (E34/E38).
///
/// # Safety
/// `h` must be live, `out_entries` writable for `max_entries` elements (need not be pre-initialized),
/// and `out_count`/`out_eof`/`out_verifier` writable.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn bazelfs_readdir(
    h: *const BazelFsHandle, dir_ino: u64, cookie: u64,
    out_entries: *mut BazelFsDirEntry, max_entries: usize,
    out_count: *mut usize, out_eof: *mut bool, out_verifier: *mut u64,
) -> i32 {
    if h.is_null() || out_entries.is_null() || out_count.is_null() || out_eof.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 11, || match handle.core.readdir(dir_ino, cookie, max_entries) {
        Ok((entries, eof, dir_attr)) => {
            let mut count = 0usize;
            for e in entries.into_iter().take(max_entries) {
                let mut name = [0u8; 256];
                let nlen = e.name.len().min(255);
                name[..nlen].copy_from_slice(&e.name[..nlen]);
                // E38: Raw pointer write avoids constructing `&mut [BazelFsDirEntry]` over uninitialized Swift storage.
                unsafe {
                    out_entries.add(count).write(BazelFsDirEntry {
                        cookie: e.cookie,
                        attr: to_c_attr(e.attr),
                        name_len: nlen as u32,
                        name,
                    });
                }
                count += 1;
            }
            unsafe {
                *out_count = count;
                *out_eof = eof;
                if !out_verifier.is_null() { *out_verifier = dir_attr.rev.max(1); }
            }
            0
        }
        Err(e) => to_errno(e),
    })
}

/// Names-only bounded directory enumeration (`attributes == nil`), emitting `.` and `..` when `include_dots`
/// is true and returning the directory's live revision as `out_verifier` (D5/D7/E38).
///
/// # Safety
/// `h` must be live, `out_entries` writable for `max_entries` elements (need not be pre-initialized),
/// and `out_count`/`out_eof`/`out_verifier` writable.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn bazelfs_readdir_names(
    h: *const BazelFsHandle, dir_ino: u64, cookie: u64, include_dots: bool,
    out_entries: *mut BazelFsNameEntry, max_entries: usize,
    out_count: *mut usize, out_eof: *mut bool, out_verifier: *mut u64,
) -> i32 {
    if h.is_null() || out_entries.is_null() || out_count.is_null() || out_eof.is_null() { return 22; }
    let handle = unsafe { &*h };
    record_vfs(handle, 11, || match handle.core.readdir_names(dir_ino, cookie, max_entries, include_dots) {
        Ok((entries, eof, rev)) => {
            let mut count = 0usize;
            for e in entries.into_iter().take(max_entries) {
                let mut name = [0u8; 256];
                let nlen = e.name.len().min(255);
                name[..nlen].copy_from_slice(&e.name[..nlen]);
                let ftype = match e.ftype { FileType::Reg => 1, FileType::Dir => 2, FileType::Symlink => 3 };
                unsafe {
                    out_entries.add(count).write(BazelFsNameEntry {
                        cookie: e.cookie,
                        ino: e.ino,
                        ftype,
                        name_len: nlen as u32,
                        name,
                    });
                }
                count += 1;
            }
            unsafe {
                *out_count = count;
                *out_eof = eof;
                if !out_verifier.is_null() { *out_verifier = rev; }
            }
            0
        }
        Err(e) => to_errno(e),
    })
}

/// Records a failed FSKit `setCacheState(.revoke)` call in Prometheus telemetry (D3).
///
/// # Safety
/// `h` must be null or a live handle from [`bazelfs_open_with_ros`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_record_revoke_error(h: *const BazelFsHandle) {
    if !h.is_null() {
        unsafe { &*h }.metrics.cache_revoke_errors.fetch_add(1, Ordering::Relaxed);
    }
}

/// Records that FSKit granted writable/write-back UBC coherency on `ino` (F4/F8).
///
/// # Safety
/// `h` must be null or a live handle from [`bazelfs_open_with_ros`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_mark_writable_opened(h: *const BazelFsHandle, ino: u64) {
    if !h.is_null() {
        unsafe { &*h }.core.mark_writable_opened(ino);
    }
}

/// Copies the 32-byte verified SHA-256 digest of an untouched immutable file into `out_sha256`
/// (or returns `ENOATTR` for dirty/writable-opened/non-regular items, F4).
///
/// # Safety
/// `h` must be live and `out_sha256` must be valid for 32 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bazelfs_get_digest_xattr(h: *const BazelFsHandle, ino: u64, out_sha256: *mut u8) -> i32 {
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
        let dir = std::env::temp_dir().join(format!("bazelfs_ffi_seam_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let c_cas = CString::new(dir.to_str().unwrap()).unwrap();
        let c_mnt = CString::new("/tmp/bazelfs_mnt_test").unwrap();
        let mut bound_port: u16 = 0;

        unsafe {
            let h = bazelfs_open_with_ros(
                c_cas.as_ptr(), c_mnt.as_ptr(), 0,
                std::ptr::null(), std::ptr::null(), std::ptr::null(), std::ptr::null(),
                501, 20, &mut bound_port,
            );
            assert!(!h.is_null() && bound_port > 0);
            let root = bazelfs_root_ino(h);
            let vid = (&*h).core.create_view(b"v_ffi").unwrap();
            let mut vattr = std::mem::zeroed::<BazelFsAttr>();
            assert_eq!(bazelfs_lookup(h, root, b"v_ffi".as_ptr(), 5, &mut vattr), 0);

            // Create 500 entries and paginate through 128-entry C-ABI buffers (verifies >128 & inline BazelFsAttr!).
            for i in 0..500 {
                let name = format!("item_{i:04}");
                let mut a = std::mem::zeroed::<BazelFsAttr>();
                let mut da = std::mem::zeroed::<BazelFsAttr>();
                assert_eq!(bazelfs_create(h, vattr.ino, name.as_ptr(), name.len(), 0o644, &mut a, &mut da), 0);
                assert_eq!(da.ino, vattr.ino);
                assert_eq!(a.parent_ino, vattr.ino);
                if i == 0 {
                    let mut written = 0usize;
                    let payload = b"ffi_verified_payload";
                    assert_eq!(bazelfs_write(h, a.ino, 0, payload.as_ptr(), payload.len(), false, &mut written, &mut a), 0);
                    assert_eq!(written, payload.len());
                    let mut rbuf = [0u8; 32];
                    let mut nread = 0usize;
                    assert_eq!(bazelfs_read(h, a.ino, 0, rbuf.as_mut_ptr(), rbuf.len(), false, &mut nread, &mut a), 0);
                    assert_eq!(&rbuf[..nread], payload);
                    // Dirty file has no immutable sha256 xattr -> ENOATTR (93, F4).
                    let mut dig = [0u8; 32];
                    assert_eq!(bazelfs_get_digest_xattr(h, a.ino, dig.as_mut_ptr()), 93);
                }
                bazelfs_release_owner(h, a.ino);
            }

            // Stage an immutable blob and verify O(1) bazelfs.sha256 xattr via C-ABI!
            let blob = bazelfs::tcb::cas::BlobId::from_bytes(b"immutable_xattr");
            let imm_ino = (&*h).core.stage_file_tracked(vid, b"staged.bin", blob, true).unwrap().ino;
            let mut dig = [0u8; 32];
            assert_eq!(bazelfs_get_digest_xattr(h, imm_ino, dig.as_mut_ptr()), 0);
            assert_eq!(dig, blob.sha256);

            let (mut cookie, mut seen) = (0u64, 0usize);
            let mut buf: Vec<BazelFsDirEntry> = (0..128).map(|_| std::mem::zeroed()).collect();
            loop {
                let (mut count, mut eof, mut verifier) = (0usize, false, 0u64);
                assert_eq!(bazelfs_readdir(h, vattr.ino, cookie, buf.as_mut_ptr(), 128, &mut count, &mut eof, &mut verifier), 0);
                assert!(verifier >= 1, "E34: bazelfs_readdir must return live nonzero verifier");
                for e in &buf[..count] {
                    assert!(e.attr.ino > 0 && e.name_len > 0);
                    cookie = e.cookie;
                    seen += 1;
                }
                if eof || count == 0 { break; }
            }
            assert_eq!(seen, 501, "paginated C-ABI readdir must return all 500 created + 1 staged files");
            bazelfs_release_owner(h, vattr.ino);
            bazelfs_close(h);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ffi_c_abi_cycle2_and_cycle3_expected_local_only_direct_read_and_release_owner() {
        let dir = std::env::temp_dir().join(format!("bazelfs_ffi_c2_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let c_cas = CString::new(dir.to_str().unwrap()).unwrap();
        let c_mnt = CString::new("/tmp/bazelfs_mnt_test_c2").unwrap();
        let mut bound_port: u16 = 0;

        unsafe {
            let h = bazelfs_open_with_ros(
                c_cas.as_ptr(), c_mnt.as_ptr(), 0,
                std::ptr::null(), std::ptr::null(), std::ptr::null(), std::ptr::null(),
                501, 20, &mut bound_port,
            );
            assert!(!h.is_null() && bound_port > 0);
            let root = bazelfs_root_ino(h);
            let vid = (&*h).core.create_view(b"v_c2").unwrap();
            let mut vattr = std::mem::zeroed::<BazelFsAttr>();
            assert_eq!(bazelfs_lookup(h, root, b"v_c2".as_ptr(), 4, &mut vattr), 0);

            // 1. C27 + T13 (E23/E25): Uncached remote blob returns EAGAIN (35) on local_only read/partial write/truncate,
            // while null+zero-len & max-offset reads succeed safely with 0 bytes, and null+nonzero-len returns EINVAL (22)!
            let blob = bazelfs::tcb::cas::BlobId::from_bytes(b"remote_only_payload_12345");
            let imm_ino = (&*h).core.stage_file_tracked(vid, b"rem.bin", blob, false).unwrap().ino;
            let mut rbuf = [0u8; 32];
            let mut nread = 999usize;
            let mut attr = std::mem::zeroed::<BazelFsAttr>();
            assert_eq!(bazelfs_read(h, imm_ino, 0, std::ptr::null_mut(), 16, true, &mut nread, &mut attr), 22);
            assert_eq!(bazelfs_read(h, imm_ino, 0, std::ptr::null_mut(), 0, true, &mut nread, &mut attr), 0);
            assert_eq!(nread, 0);
            assert_eq!(bazelfs_read(h, imm_ino, u64::MAX, rbuf.as_mut_ptr(), 16, true, &mut nread, &mut attr), 0);
            assert_eq!(nread, 0);
            assert_eq!(bazelfs_read(h, imm_ino, 0, rbuf.as_mut_ptr(), 16, true, &mut nread, &mut attr), 35);
            assert_eq!(nread, 0, "E29: out_read must be reset to 0 on error");
            // Partial write returns EAGAIN (35), leaving inode immutable.
            let mut written = 0usize;
            assert_eq!(bazelfs_write(h, imm_ino, 4, b"x".as_ptr(), 1, true, &mut written, &mut attr), 35);
            // Non-zero truncate returns EAGAIN (35).
            assert_eq!(bazelfs_setattr(h, imm_ino, false, 0, true, 5, false, 0, 0, false, 0, 0, true, &mut attr), 35);
            // 64-bit signed atime/mtime round-trip via FFI without clamping or overflow, preserving btime.
            let btime_before = attr.btime_sec;
            assert_eq!(
                bazelfs_setattr(h, imm_ino, false, 0, false, 0, true, -2, 11, true, 1i64 << 32, 22, true, &mut attr),
                0
            );
            assert_eq!(attr.atime_sec, -2);
            assert_eq!(attr.atime_nsec, 11);
            assert_eq!(attr.mtime_sec, 1i64 << 32);
            assert_eq!(attr.mtime_nsec, 22);
            assert_eq!(attr.btime_sec, btime_before);
            // Full overwrite from offset 0 succeeds locally!
            let full = vec![b'Z'; blob.size as usize + 4];
            assert_eq!(bazelfs_write(h, imm_ino, 0, full.as_ptr(), full.len(), true, &mut written, &mut attr), 0);
            assert_eq!(written, full.len());
            assert_eq!(attr.size, full.len() as u64);

            // 2. C26: Identity-validated remove & rename reject stale expected inodes (ESTALE = 70).
            let mut target_attr = std::mem::zeroed::<BazelFsAttr>();
            let mut dir_attr = std::mem::zeroed::<BazelFsAttr>();
            assert_eq!(bazelfs_remove_expected(h, vattr.ino, b"rem.bin".as_ptr(), 7, imm_ino + 999, &mut target_attr, &mut dir_attr), 70);
            let mut item_a = std::mem::zeroed::<BazelFsAttr>();
            let mut src_a = std::mem::zeroed::<BazelFsAttr>();
            let mut dst_a = std::mem::zeroed::<BazelFsAttr>();
            let mut repl_a = std::mem::zeroed::<BazelFsAttr>();
            let mut has_repl = true;
            assert_eq!(
                bazelfs_rename_expected(
                    h, vattr.ino, b"rem.bin".as_ptr(), 7, imm_ino,
                    vattr.ino, b"ren.bin".as_ptr(), 7, false, 0,
                    &mut item_a, &mut src_a, &mut dst_a, &mut has_repl, &mut repl_a
                ),
                0
            );
            assert!(!has_repl);
            assert_eq!(item_a.ino, imm_ino);

            // 3. D5/D7: bazelfs_readdir_names emits `.` and `..` and returns nonzero verifier.
            let mut names: [BazelFsNameEntry; 16] = std::mem::zeroed();
            let (mut count, mut eof, mut verifier) = (0usize, false, 0u64);
            assert_eq!(
                bazelfs_readdir_names(h, vattr.ino, 0, true, names.as_mut_ptr(), 16, &mut count, &mut eof, &mut verifier),
                0
            );
            assert!(eof && verifier >= 1 && count == 3);
            assert_eq!(&names[0].name[..names[0].name_len as usize], b".");
            assert_eq!(names[0].ino, vattr.ino);
            assert_eq!(&names[1].name[..names[1].name_len as usize], b"..");
            assert_eq!(names[1].ino, root);
            assert_eq!(&names[2].name[..names[2].name_len as usize], b"ren.bin");
            assert_eq!(names[2].ino, imm_ino);

            // 4. M1 (E2-E4/E8): lookup_published reserves owner -> remove_expected sets nlink=0 & retains -> release_owner frees!
            let mut look_a = std::mem::zeroed::<BazelFsAttr>();
            assert_eq!(bazelfs_lookup(h, vattr.ino, b"ren.bin".as_ptr(), 7, &mut look_a), 0);
            assert_eq!(bazelfs_remove_expected(h, vattr.ino, b"ren.bin".as_ptr(), 7, imm_ino, &mut target_attr, &mut dir_attr), 0);
            assert_eq!(target_attr.ino, imm_ino);
            assert_eq!(target_attr.nlink, 0);
            assert_eq!(bazelfs_getattr(h, imm_ino, &mut attr), 0);
            assert_eq!(attr.nlink, 0);
            bazelfs_release_owner(h, imm_ino);
            assert_eq!(bazelfs_getattr(h, imm_ino, &mut attr), 70); // ESTALE after final release!

            // 5. D3: revoke error metric hook increments.
            bazelfs_record_revoke_error(h);
            assert_eq!((&*h).metrics.cache_revoke_errors.load(Ordering::Relaxed), 1);

            bazelfs_release_owner(h, vattr.ino);
            bazelfs_close(h);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod bind_failure_tests {
    use super::*;

    /// The host must name the port and the reason when it cannot bind (not a silent exit 5).
    #[test]
    fn bind_failure_prints_port_and_reason() {
        const PORT_VAR: &str = "BAZELFS_TEST_TAKEN_PORT";
        if let Ok(port) = std::env::var(PORT_VAR) {
            let mnt = std::ffi::CString::new("/nonexistent-bazelfs-mnt").unwrap();
            let rc = unsafe {
                bazelfs_run_ros_proxy_ex(port.parse().unwrap(), 1, mnt.as_ptr(), std::ptr::null(), 0, 0, false)
            };
            std::process::exit(rc);
        }
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = taken.local_addr().unwrap().port();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "bind_failure_tests::bind_failure_prints_port_and_reason", "--nocapture"])
            .env(PORT_VAR, port.to_string())
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(5), "stderr: {err}");
        assert!(err.contains(&format!("127.0.0.1:{port}")), "stderr lacks the port: {err:?}");
        assert!(err.contains("Address already in use"), "stderr lacks the reason: {err:?}");
    }
}
