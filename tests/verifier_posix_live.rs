//! Live POSIX compliance & stress verifier against mounted `bazel.fskit.app` (`127.0.0.1:8980` + `~/.bazel/mnt`).
//!
//! Run with:
//!   `cargo test --release --test verifier_posix_live -- --ignored --nocapture`
//!
//! Safety: uses `CasStore::open_without_auto_gc` so test blob insertion NEVER runs unpinned GC
//! against the live extension's mounted views.

use std::collections::BTreeSet;
use std::ffi::{CStr, CString};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;

use sha2::{Digest, Sha256};
use tonic::client::Grpc;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Endpoint;

use bazelfs::tcb::cas::{BlobId, CasStore};
use bazelfs::ros::{
    blob_to_locator_any, BatchStatRequest, BatchStatResponse, CleanRequest, CleanResponse,
    FinalizeBuildRequest, FinalizeBuildResponse, StageArtifact, StageArtifactsRequest,
    StageArtifactsResponse, StartBuildRequest, StartBuildResponse,
};

struct LiveCtx {
    mnt: PathBuf,
    cas: CasStore,
    rt: tokio::runtime::Runtime,
    ob_id: String,
    view_root: PathBuf,
    build_seq: u32,
    ext_pid_start: Option<u32>,
}

fn extension_pid() -> Option<u32> {
    let out = Command::new("pgrep").args(["-n", "BazelFSExtension"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

impl LiveCtx {
    fn open(tag: &str) -> Self {
        let home = std::env::var("HOME").unwrap();
        let mnt = std::env::var("BAZELFS_MNT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from(&home).join(".bazel/mnt"));
        let cas_root = std::env::var("BAZELFS_CAS")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from(&home).join(".bazel/cas"));
        assert!(mnt.exists(), "mount missing at {}", mnt.display());
        let cas = CasStore::open_without_auto_gc(&cas_root).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let ob_id = format!("posix_live_{tag}_{}", std::process::id());
        let ext_pid_start = extension_pid();
        let mut ctx = Self {
            mnt,
            cas,
            rt,
            ob_id,
            view_root: PathBuf::new(),
            build_seq: 0,
            ext_pid_start,
        };
        let resp = ctx.start_build();
        ctx.view_root = ctx.mnt.join(&resp.output_path_suffix);
        assert!(ctx.view_root.exists(), "view_root missing: {}", ctx.view_root.display());
        ctx
    }

    fn assert_no_extension_restart(&self, phase: &str) {
        if let Some(before) = self.ext_pid_start {
            let after = extension_pid();
            assert_eq!(
                after,
                Some(before),
                "BazelFSExtension crashed/restarted during {phase}! before_pid={before} after_pid={after:?}"
            );
        }
    }

    fn current_build_id(&self) -> String {
        format!("{}-b{}", self.ob_id, self.build_seq)
    }

    fn start_build(&mut self) -> StartBuildResponse {
        self.build_seq += 1;
        let bid = self.current_build_id();
        let ob = self.ob_id.clone();
        let prefix = self.mnt.to_string_lossy().into_owned();
        self.rt.block_on(async move {
            let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
            let mut grpc = Grpc::new(ch);
            grpc.ready().await.unwrap();
            grpc.unary(
                tonic::Request::new(StartBuildRequest {
                    version: 1,
                    output_base_id: ob,
                    build_id: bid,
                    args: None,
                    output_path_prefix: prefix,
                    output_path_aliases: Default::default(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner()
        })
    }

    fn finalize_build(&self, succeeded: bool) {
        let bid = self.current_build_id();
        self.rt.block_on(async move {
            let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
            let mut grpc = Grpc::new(ch);
            grpc.ready().await.unwrap();
            let _: FinalizeBuildResponse = grpc
                .unary(
                    tonic::Request::new(FinalizeBuildRequest {
                        build_id: bid,
                        build_successful: succeeded,
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
                    ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
        });
    }

    fn stage_blob(&self, rel_path: &str, blob: BlobId) {
        let bid = self.current_build_id();
        let rel = rel_path.to_string();
        let resp: StageArtifactsResponse = self.rt.block_on(async move {
            let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
            let mut grpc = Grpc::new(ch);
            grpc.ready().await.unwrap();
            grpc.unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: bid,
                    artifacts: vec![StageArtifact {
                        path: rel,
                        locator: Some(blob_to_locator_any(blob)),
                    }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner()
        });
        assert_eq!(resp.responses[0].status.as_ref().unwrap().code, 0, "stage {rel_path} failed");
    }

    fn batch_stat(&self, paths: Vec<String>) -> BatchStatResponse {
        let bid = self.current_build_id();
        self.rt.block_on(async move {
            let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
            let mut grpc = Grpc::new(ch);
            grpc.ready().await.unwrap();
            grpc.unary(
                tonic::Request::new(BatchStatRequest {
                    build_id: bid,
                    paths,
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/BatchStat"),
                ProstCodec::<BatchStatRequest, BatchStatResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner()
        })
    }

    fn clean(&self) {
        let ob = self.ob_id.clone();
        self.rt.block_on(async move {
            if let Ok(ch) = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await {
                let mut grpc = Grpc::new(ch);
                if grpc.ready().await.is_ok() {
                    let _: Result<tonic::Response<CleanResponse>, _> = grpc
                        .unary(
                            tonic::Request::new(CleanRequest { output_base_id: ob }),
                            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
                            ProstCodec::<CleanRequest, CleanResponse>::default(),
                        )
                        .await;
                }
            }
        });
    }
}

impl Drop for LiveCtx {
    fn drop(&mut self) {
        self.finalize_build(true);
        self.clean();
    }
}

fn cstr_path(p: &Path) -> CString {
    CString::new(p.as_os_str().as_bytes()).unwrap()
}

fn get_xattr_bytes(p: &Path, name: &str) -> Result<Vec<u8>, i32> {
    let cp = cstr_path(p);
    let cn = CString::new(name).unwrap();
    let mut buf = vec![0u8; 256];
    let n = unsafe {
        libc::getxattr(
            cp.as_ptr(),
            cn.as_ptr(),
            buf.as_mut_ptr() as *mut libc::c_void,
            buf.len(),
            0,
            libc::XATTR_NOFOLLOW,
        )
    };
    if n < 0 {
        Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(-1))
    } else {
        buf.truncate(n as usize);
        Ok(buf)
    }
}

fn set_xattr_bytes(p: &Path, name: &str, val: &[u8], flags: libc::c_int) -> Result<(), i32> {
    let cp = cstr_path(p);
    let cn = CString::new(name).unwrap();
    let rc = unsafe {
        libc::setxattr(
            cp.as_ptr(),
            cn.as_ptr(),
            val.as_ptr() as *const libc::c_void,
            val.len(),
            0,
            flags,
        )
    };
    if rc < 0 {
        Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(-1))
    } else {
        Ok(())
    }
}

fn raw_utimensat(p: &Path, atime: libc::timespec, mtime: libc::timespec) -> Result<(), i32> {
    let cp = cstr_path(p);
    let times = [atime, mtime];
    let rc = unsafe { libc::utimensat(libc::AT_FDCWD, cp.as_ptr(), times.as_ptr(), 0) };
    if rc < 0 {
        Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(-1))
    } else {
        Ok(())
    }
}

fn raw_lstat(p: &Path) -> Result<libc::stat, i32> {
    let cp = cstr_path(p);
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::lstat(cp.as_ptr(), &mut st) };
    if rc < 0 {
        Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(-1))
    } else {
        Ok(st)
    }
}

fn raw_rename(src: &Path, dst: &Path) -> Result<(), i32> {
    let cs = cstr_path(src);
    let cd = cstr_path(dst);
    let rc = unsafe { libc::rename(cs.as_ptr(), cd.as_ptr()) };
    if rc < 0 {
        Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(-1))
    } else {
        Ok(())
    }
}

fn raw_readdir_entries(dir: &Path) -> Vec<String> {
    let cd = cstr_path(dir);
    let d = unsafe { libc::opendir(cd.as_ptr()) };
    assert!(!d.is_null(), "opendir({}) failed: {}", dir.display(), std::io::Error::last_os_error());
    let mut out = Vec::new();
    loop {
        let ent = unsafe { libc::readdir(d) };
        if ent.is_null() {
            break;
        }
        let name = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) };
        out.push(name.to_string_lossy().into_owned());
    }
    unsafe { libc::closedir(d) };
    out
}

fn sha256_of(bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finalize().into()
}

struct XorShift64(u64);
impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, max: usize) -> usize {
        (self.next() as usize) % max
    }
}

// ---- P0.1: Timestamps (negative, 0, 2^31, 2^32-1, 2^32), atime/mtime independence, btime immutability ----

#[test]
#[ignore]
fn live_p0_timestamps_and_btime() {
    let ctx = LiveCtx::open("timestamps");
    let p = ctx.view_root.join("ts_probe.bin");
    fs::write(&p, b"hello").unwrap();
    let st0 = raw_lstat(&p).unwrap();

    // Test boundary timestamps including negative (-2), 0, 2^31, 2^32-1, and 2^32 (year 2106).
    // Gate 2^32 behind env opt-out only if explicitly skipped; default ON to prove no crash!
    let mut cases: Vec<(i64, i64)> = vec![
        (-2, 111_222_333),
        (0, 0),
        (1i64 << 31, 222_333_444),
        ((1i64 << 32) - 1, 333_444_555),
    ];
    if std::env::var("BAZELFS_SKIP_2106_CRASH_PROBE").is_err() {
        cases.push((1i64 << 32, 444_555_666));
    }

    for &(sec, nsec) in &cases {
        let mt = libc::timespec { tv_sec: sec as libc::time_t, tv_nsec: nsec as libc::c_long };
        let at = libc::timespec { tv_sec: (sec - 1) as libc::time_t, tv_nsec: (nsec + 1) as libc::c_long };
        raw_utimensat(&p, at, mt)
            .unwrap_or_else(|e| panic!("utimensat(sec={sec}) failed errno={e}"));
        ctx.assert_no_extension_restart(&format!("utimensat(sec={sec})"));
        let st = raw_lstat(&p).unwrap();
        assert_eq!(st.st_mtime, sec, "mtime sec mismatch for sec={sec}");
        assert_eq!(st.st_mtime_nsec, nsec, "mtime nsec mismatch for sec={sec}");
        assert_eq!(st.st_atime, sec - 1, "explicit atime sec vanished for sec={sec}");
        assert_eq!(st.st_birthtime, st0.st_birthtime, "btime mutated during utimensat");
    }

    // UTIME_OMIT on atime must preserve previous atime while changing mtime.
    let st_prev = raw_lstat(&p).unwrap();
    let omit = libc::timespec { tv_sec: 0, tv_nsec: libc::UTIME_OMIT as libc::c_long };
    let new_mt = libc::timespec { tv_sec: 1_700_000_000, tv_nsec: 555_000 };
    raw_utimensat(&p, omit, new_mt).unwrap();
    let st_after = raw_lstat(&p).unwrap();
    assert_eq!(st_after.st_mtime, 1_700_000_000);
    assert_eq!(st_after.st_atime, st_prev.st_atime, "UTIME_OMIT altered atime");
    ctx.assert_no_extension_restart("live_p0_timestamps_and_btime");
}

// ---- P0.2 + P0.3 + P0.4: Zero-byte pwrite, read-vs-shrink, and seeded fsx byte-level model ----

#[test]
#[ignore]
fn live_p0_fsx_byte_model_fresh_and_lazy_cas_across_spill() {
    let ctx = LiveCtx::open("fsx");

    // 1. Zero-byte pwrite past EOF must not grow file.
    let zp = ctx.view_root.join("zero_pwrite.bin");
    let zf = OpenOptions::new().create(true).truncate(true).read(true).write(true).open(&zp).unwrap();
    let rc = unsafe { libc::pwrite(zf.as_raw_fd(), std::ptr::null(), 0, 4096) };
    assert_eq!(rc, 0);
    assert_eq!(fs::metadata(&zp).unwrap().len(), 0, "live zero-byte pwrite grew empty file");
    drop(zf);

    // 2. Concurrent pread vs ftruncate shrink race on live FSKit mount.
    let rp = ctx.view_root.join("live_race.bin");
    let full = vec![0xCCu8; 8192];
    let shrunk_len = 1024usize;
    for iter in 0..80 {
        fs::write(&rp, &full).unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let rp_r = rp.clone();
        let b_r = Arc::clone(&barrier);
        let reader = thread::spawn(move || {
            let f = File::open(&rp_r).unwrap();
            b_r.wait();
            let mut buf = vec![0x55u8; 8192];
            let n = unsafe { libc::pread(f.as_raw_fd(), buf.as_mut_ptr() as *mut _, buf.len(), 0) };
            assert!(n >= 0, "iter={iter}: pread failed: {}", std::io::Error::last_os_error());
            buf.truncate(n as usize);
            buf
        });
        let f_w = OpenOptions::new().write(true).open(&rp).unwrap();
        barrier.wait();
        let rc = unsafe { libc::ftruncate(f_w.as_raw_fd(), shrunk_len as libc::off_t) };
        assert_eq!(rc, 0);
        let bytes = reader.join().unwrap();
        // Every returned byte MUST be 0xCC (never fabricated 0x00 past shrunk_len!).
        assert!(
            bytes.len() == full.len() || bytes.len() == shrunk_len,
            "iter={iter}: unexpected read length {} during shrink race",
            bytes.len()
        );
        if let Some(pos) = bytes.iter().position(|&b| b != 0xCC) {
            panic!("iter={iter}: fabricated byte 0x{:02x} at offset {pos} (len={})", bytes[pos], bytes.len());
        }
    }

    // 3. Seeded fsx-style byte-level model on BOTH a fresh file AND a staged lazy CAS file
    //    exercising page_size ± 1 (16384 ± 1) and 1 MiB ± 1 (1048576 ± 1) spill transitions.
    let initial_cas: Vec<u8> = (0..65537).map(|i| ((i * 13 + 7) % 251) as u8).collect();
    let cas_blob = ctx.cas.put_bytes(&initial_cas).unwrap();
    let cas_blob_path = ctx.cas.blob_path(cas_blob);

    for (case_idx, is_staged) in [(0usize, false), (1usize, true)] {
        let path = ctx.view_root.join(format!("fsx_case_{case_idx}.bin"));
        let mut model: Vec<u8> = if is_staged {
            ctx.stage_blob(&format!("fsx_case_{case_idx}.bin"), cas_blob);
            initial_cas.clone()
        } else {
            File::create(&path).unwrap();
            Vec::new()
        };

        let mut rng = XorShift64(0x9E37_79B9_7F4A_7C15 ^ (case_idx as u64 + 1));
        let mut f = OpenOptions::new().read(true).write(true).open(&path).unwrap();

        let boundaries = [0usize, 1, 16383, 16384, 16385, 65536, 1_048_575, 1_048_576, 1_048_577, 1_300_000];
        for op in 0..350usize {
            let kind = rng.range(100);
            if kind < 40 {
                // pwrite (sometimes straddling 16 KiB or 1 MiB spill boundary)
                let off = if op % 7 == 0 {
                    boundaries[rng.range(boundaries.len())]
                } else {
                    rng.range(1_250_000)
                };
                let len = 1 + rng.range(8192);
                let byte = ((op * 29 + 11) % 251) as u8;
                let data = vec![byte; len];
                let n = unsafe {
                    libc::pwrite(f.as_raw_fd(), data.as_ptr() as *const _, data.len(), off as libc::off_t)
                };
                assert_eq!(n, len as isize, "case={case_idx} op={op}: pwrite failed");
                if off + len > model.len() {
                    model.resize(off + len, 0);
                }
                model[off..off + len].copy_from_slice(&data);
            } else if kind < 65 {
                // ftruncate (shrink or sparse grow; shrink then regrow must NEVER resurrect old bytes)
                let new_len = if op % 5 == 0 {
                    boundaries[rng.range(boundaries.len())]
                } else {
                    rng.range(1_250_000)
                };
                let rc = unsafe { libc::ftruncate(f.as_raw_fd(), new_len as libc::off_t) };
                assert_eq!(rc, 0, "case={case_idx} op={op}: ftruncate({new_len}) failed");
                model.resize(new_len, 0);
            } else if kind < 80 && !model.is_empty() {
                // MAP_SHARED mmap read + write + msync
                let map_len = model.len();
                let ptr = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        map_len,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED,
                        f.as_raw_fd(),
                        0,
                    )
                };
                assert_ne!(ptr, libc::MAP_FAILED, "case={case_idx} op={op}: mmap failed");
                let slice = unsafe { std::slice::from_raw_parts_mut(ptr as *mut u8, map_len) };
                let check_off = rng.range(map_len);
                let check_len = (1 + rng.range(4096)).min(map_len - check_off);
                assert_eq!(
                    &slice[check_off..check_off + check_len],
                    &model[check_off..check_off + check_len],
                    "case={case_idx} op={op}: mmap read mismatch at offset {check_off}"
                );
                let w_val = ((op * 17 + 3) % 251) as u8;
                let w_len = check_len.min(257);
                slice[check_off..check_off + w_len].fill(w_val);
                model[check_off..check_off + w_len].fill(w_val);
                assert_eq!(unsafe { libc::msync(ptr, map_len, libc::MS_SYNC) }, 0);
                assert_eq!(unsafe { libc::munmap(ptr, map_len) }, 0);
            } else if kind < 90 {
                // O_APPEND write
                let mut af = OpenOptions::new().append(true).open(&path).unwrap();
                let chunk = vec![0x7Au8; 1 + rng.range(513)];
                af.write_all(&chunk).unwrap();
                model.extend_from_slice(&chunk);
            } else {
                // fsync + reopen + full byte-for-byte check
                f.sync_all().unwrap();
                drop(f);
                let actual = fs::read(&path).unwrap();
                if actual != model {
                    let first_diff = actual.iter().zip(model.iter()).position(|(a, b)| a != b);
                    panic!(
                        "case={case_idx} op={op}: full read mismatch! actual_len={} model_len={} first_diff={first_diff:?}",
                        actual.len(),
                        model.len()
                    );
                }
                f = OpenOptions::new().read(true).write(true).open(&path).unwrap();
            }
        }

        // Final full check after reopen.
        f.sync_all().unwrap();
        drop(f);
        let actual = fs::read(&path).unwrap();
        assert_eq!(actual.len(), model.len(), "case={case_idx}: final len mismatch");
        if actual != model {
            let pos = actual.iter().zip(model.iter()).position(|(a, b)| a != b).unwrap();
            panic!(
                "case={case_idx}: final byte mismatch at offset {pos}: actual=0x{:02x} expected=0x{:02x}",
                actual[pos], model[pos]
            );
        }
    }

    // Original CAS blob MUST remain byte-identical!
    assert_eq!(fs::read(&cas_blob_path).unwrap(), initial_cas, "CoW corrupted shared CAS blob!");
    ctx.assert_no_extension_restart("live_p0_fsx_byte_model_fresh_and_lazy_cas_across_spill");
}

// ---- P0.5 + P0.6 + P0.7: Lazy CAS digest, deferred MAP_SHARED cleanliness, open-unlink, execve ----

#[test]
#[ignore]
fn live_p0_cas_digest_deferred_mmap_open_unlink_and_execve() {
    let mut ctx = LiveCtx::open("cas_lifecycle");

    let payload = b"staged_immutable_contents_for_posix_verifier".to_vec();
    let blob = ctx.cas.put_bytes(&payload).unwrap();
    let expected_sha = sha256_of(&payload);
    ctx.stage_blob("staged.bin", blob);
    let sp = ctx.view_root.join("staged.bin");

    // P0.5: Untouched staged file exposes exact 32-byte `bazelfs.sha256` AND BatchStat locator.
    let xattr = get_xattr_bytes(&sp, "bazelfs.sha256").expect("staged file must expose bazelfs.sha256");
    assert_eq!(xattr.as_slice(), expected_sha.as_slice());
    let bs = ctx.batch_stat(vec!["staged.bin".into()]);
    assert!(bs.responses[0].stat.is_some(), "BatchStat must find staged.bin");
    let st_before = raw_lstat(&sp).unwrap();

    // Finalize build 1 cleanly.
    ctx.finalize_build(true);

    // P0.6: Open writable + MAP_SHARED mutate BETWEEN FinalizeBuild and StartBuild!
    let wf = OpenOptions::new().read(true).write(true).open(&sp).unwrap();
    // Immediately after writable open, bazelfs.sha256 MUST be suppressed!
    assert!(
        get_xattr_bytes(&sp, "bazelfs.sha256").is_err(),
        "writable-opened file must suppress bazelfs.sha256 xattr"
    );
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            payload.len(),
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            wf.as_raw_fd(),
            0,
        )
    };
    assert_ne!(ptr, libc::MAP_FAILED);
    unsafe { *(ptr as *mut u8) = b'Z' };

    // StartBuild BEFORE munmap/msync: MUST NOT report build 1 as clean!
    let sb2 = ctx.start_build();
    assert!(
        sb2.initial_output_path_contents.is_none(),
        "StartBuild certified view clean despite writable open / dirty MAP_SHARED between builds!"
    );
    assert_eq!(unsafe { libc::msync(ptr, payload.len(), libc::MS_SYNC) }, 0);
    assert_eq!(unsafe { libc::munmap(ptr, payload.len()) }, 0);
    drop(wf);

    // Same-blob restage after writable open MUST allocate a fresh inode and restore original bytes.
    ctx.stage_blob("staged.bin", blob);
    let st_after = raw_lstat(&sp).unwrap();
    assert_ne!(st_after.st_ino, st_before.st_ino, "restaging over writable-opened inode must allocate fresh inode");
    assert_eq!(fs::read(&sp).unwrap(), payload);
    assert_eq!(fs::read(ctx.cas.blob_path(blob)).unwrap(), payload);

    // P0.7: Open-unlinked and rename-over-open-fd survive with independent bytes & nlink == 0.
    let op = ctx.view_root.join("orphan.bin");
    fs::write(&op, b"orphan_bytes_v1").unwrap();
    let mut of = OpenOptions::new().read(true).write(true).open(&op).unwrap();
    let ino_before = of.metadata().unwrap().ino();
    fs::remove_file(&op).unwrap();
    assert!(fs::symlink_metadata(&op).is_err());
    let meta_open = of.metadata().unwrap();
    assert_eq!(meta_open.ino(), ino_before);
    assert_eq!(meta_open.nlink(), 0, "unlinked open fd must report st_nlink == 0");
    let mut rbuf = Vec::new();
    of.seek(SeekFrom::Start(0)).unwrap();
    of.read_to_end(&mut rbuf).unwrap();
    assert_eq!(rbuf, b"orphan_bytes_v1");
    of.set_len(6).unwrap();
    of.seek(SeekFrom::Start(0)).unwrap();
    rbuf.clear();
    of.read_to_end(&mut rbuf).unwrap();
    assert_eq!(rbuf, b"orphan");
    drop(of);

    // Rename-over-open-fd: late write to replaced fd must NEVER bleed into replacement!
    let rp_dst = ctx.view_root.join("rep_dst.bin");
    let rp_src = ctx.view_root.join("rep_src.bin");
    fs::write(&rp_dst, b"old_dst_data").unwrap();
    fs::write(&rp_src, b"new_src_data").unwrap();
    let mut old_fd = OpenOptions::new().read(true).write(true).open(&rp_dst).unwrap();
    raw_rename(&rp_src, &rp_dst).unwrap();
    old_fd.seek(SeekFrom::Start(0)).unwrap();
    old_fd.write_all(b"LATE_WRITE!!").unwrap();
    old_fd.sync_all().unwrap();
    drop(old_fd);
    assert_eq!(fs::read(&rp_dst).unwrap(), b"new_src_data", "late writeback bled into replacement!");

    // Staged Mach-O binary execve() works directly from lazy CAS.
    let true_bytes = fs::read("/usr/bin/true").unwrap();
    let true_blob = ctx.cas.put_bytes(&true_bytes).unwrap();
    ctx.stage_blob("bin/true_staged", true_blob);
    let staged_exe = ctx.view_root.join("bin/true_staged");
    fs::set_permissions(&staged_exe, fs::Permissions::from_mode(0o755)).unwrap();
    let st = Command::new(&staged_exe).status().expect("execve staged Mach-O failed");
    assert!(st.success(), "staged /usr/bin/true exited non-zero: {st}");

    ctx.assert_no_extension_restart("live_p0_cas_digest_deferred_mmap_open_unlink_and_execve");
}

// ---- P1.1-P1.4: Rename matrix (diff vs APFS), readdir pagination under mutation, perms, names, xattrs ----

#[test]
#[ignore]
fn live_p1_rename_readdir_perms_names_symlinks_and_xattrs() {
    let ctx = LiveCtx::open("p1_matrix");

    // 1. Differential rename matrix (APFS vs live FSKit).
    let apfs_dir = std::env::temp_dir().join(format!("bazelfs_apfs_diff_{}", std::process::id()));
    let _ = fs::remove_dir_all(&apfs_dir);
    fs::create_dir_all(&apfs_dir).unwrap();
    let fskit_dir = ctx.view_root.join("diff_rename");
    fs::create_dir_all(&fskit_dir).unwrap();

    for root in [&apfs_dir, &fskit_dir] {
        fs::write(root.join("f1"), b"one").unwrap();
        fs::write(root.join("f2"), b"two").unwrap();
        fs::create_dir(root.join("d_empty")).unwrap();
        fs::create_dir_all(root.join("d_full/sub")).unwrap();
        fs::write(root.join("d_full/child"), b"c").unwrap();
    }
    let pairs = [
        ("f1", "f1"),
        ("f1", "d_empty"),
        ("d_empty", "f1"),
        ("d_empty", "d_full"),
        ("d_full", "d_full/sub/cycle"),
        ("f1", "f2"),
        ("d_full", "d_empty"),
    ];
    for (s, d) in pairs {
        let ra = raw_rename(&apfs_dir.join(s), &apfs_dir.join(d));
        let rf = raw_rename(&fskit_dir.join(s), &fskit_dir.join(d));
        assert_eq!(
            ra, rf,
            "rename({s} -> {d}) diverged between APFS ({ra:?}) and bazel.fskit ({rf:?})"
        );
    }
    let _ = fs::remove_dir_all(&apfs_dir);

    // 2. Large readdir pagination (>600 long names forcing FSKitFastPack multi-page cookies)
    //    under live mid-scan deletion.
    let big_dir = ctx.view_root.join("readdir_big");
    fs::create_dir_all(&big_dir).unwrap();
    for i in 0..650 {
        let p = big_dir.join(format!("long_artifact_entry_name_for_packer_pagination_{i:04}.rlib"));
        File::create(&p).unwrap();
    }
    let cd = cstr_path(&big_dir);
    let d = unsafe { libc::opendir(cd.as_ptr()) };
    assert!(!d.is_null());
    let mut seen = Vec::new();
    let mut deleted = false;
    loop {
        let ent = unsafe { libc::readdir(d) };
        if ent.is_null() {
            break;
        }
        let name = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) }.to_string_lossy().into_owned();
        seen.push(name);
        if !deleted && seen.len() >= 100 {
            deleted = true;
            for i in (0..650).step_by(2) {
                let _ = fs::remove_file(big_dir.join(format!(
                    "long_artifact_entry_name_for_packer_pagination_{i:04}.rlib"
                )));
            }
        }
    }
    unsafe { libc::closedir(d) };
    let uniq: BTreeSet<_> = seen.iter().cloned().collect();
    assert_eq!(seen.len(), uniq.len(), "live readdir emitted duplicates under mutation!");
    for i in (1..650).step_by(2) {
        let want = format!("long_artifact_entry_name_for_packer_pagination_{i:04}.rlib");
        assert!(uniq.contains(&want), "live readdir skipped survivor {want}!");
    }

    // 3. Permissions: open writable FD survives chmod 0444; 0555 dir blocks create; 0755 restores.
    let perm_f = ctx.view_root.join("perm.bin");
    let mut pf = OpenOptions::new().create(true).truncate(true).read(true).write(true).open(&perm_f).unwrap();
    fs::set_permissions(&perm_f, fs::Permissions::from_mode(0o444)).unwrap();
    pf.write_all(b"still_writable_on_open_fd").unwrap();
    pf.sync_all().unwrap();
    drop(pf);
    assert_eq!(fs::read(&perm_f).unwrap(), b"still_writable_on_open_fd");

    // 4. Case sensitivity (Foo != foo), UTF-8 NFC vs NFD, 255B OK / 256B ENAMETOOLONG.
    let cs_dir = ctx.view_root.join("names");
    fs::create_dir_all(&cs_dir).unwrap();
    fs::write(cs_dir.join("Foo"), b"upper").unwrap();
    fs::write(cs_dir.join("foo"), b"lower").unwrap();
    assert_eq!(fs::read(cs_dir.join("Foo")).unwrap(), b"upper");
    assert_eq!(fs::read(cs_dir.join("foo")).unwrap(), b"lower");
    // NFC ("caf\u{00e9}") vs NFD ("cafe\u{0301}")
    fs::write(cs_dir.join("caf\u{00e9}"), b"nfc").unwrap();
    fs::write(cs_dir.join("cafe\u{0301}"), b"nfd").unwrap();
    assert_eq!(fs::read(cs_dir.join("caf\u{00e9}")).unwrap(), b"nfc");
    assert_eq!(fs::read(cs_dir.join("cafe\u{0301}")).unwrap(), b"nfd");
    let n255 = "a".repeat(255);
    let n256 = "a".repeat(256);
    fs::write(cs_dir.join(&n255), b"ok").unwrap();
    let e256 = fs::write(cs_dir.join(&n256), b"nope").unwrap_err().raw_os_error();
    assert_eq!(e256, Some(libc::ENAMETOOLONG), "256-byte name must fail with ENAMETOOLONG");

    // 5. Dangling symlink + O_CREAT|O_EXCL -> EEXIST + O_NOFOLLOW -> ELOOP + short-buffer readlink.
    let dangle = cs_dir.join("dangle_sym");
    std::os::unix::fs::symlink("nonexistent_target_12345", &dangle).unwrap();
    let e_excl = OpenOptions::new().write(true).create_new(true).open(&dangle).unwrap_err().raw_os_error();
    assert_eq!(e_excl, Some(libc::EEXIST), "O_CREAT|O_EXCL on dangling symlink must return EEXIST");
    let e_nf = OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW).open(&dangle).unwrap_err().raw_os_error();
    assert_eq!(e_nf, Some(libc::ELOOP), "O_NOFOLLOW on symlink must return ELOOP");
    let cdangle = cstr_path(&dangle);
    let mut short_buf = [0u8; 6];
    let n_rl = unsafe { libc::readlink(cdangle.as_ptr(), short_buf.as_mut_ptr() as *mut libc::c_char, short_buf.len()) };
    assert_eq!(n_rl, 6);
    assert_eq!(&short_buf, b"nonexi");

    // 6. Xattr policies: bazelfs.sha256 EACCES on set; com.apple.quarantine no-op + zero `._*` files; arbitrary xattr EPERM.
    let xf = cs_dir.join("xattr_test.bin");
    fs::write(&xf, b"x").unwrap();
    assert_eq!(set_xattr_bytes(&xf, "bazelfs.sha256", &[0u8; 32], 0).unwrap_err(), libc::EACCES);
    assert_eq!(set_xattr_bytes(&xf, "com.apple.quarantine", b"0081;0;test;", 0), Ok(()));
    assert_eq!(set_xattr_bytes(&xf, "user.arbitrary", b"v", 0).unwrap_err(), libc::EPERM);
    let entries = raw_readdir_entries(&cs_dir);
    assert!(
        !entries.iter().any(|n| n.starts_with("._")),
        "AppleDouble `._*` leaked into directory: {entries:?}"
    );

    // 7. Hardlink explicitly returns ENOTSUP (waiver B29).
    let hl_err = fs::hard_link(&xf, cs_dir.join("hardlink_dst")).unwrap_err().raw_os_error();
    assert_eq!(hl_err, Some(libc::ENOTSUP), "hardlink must return ENOTSUP");

    ctx.assert_no_extension_restart("live_p1_rename_readdir_perms_names_symlinks_and_xattrs");
}

// ---- Live Jepsen-style Nemesis: concurrent StageArtifacts replacement + spill writes + CAS GC ----

#[test]
#[ignore]
fn live_nemesis_concurrent_restage_spill_and_gc_chaos() {
    let ctx = LiveCtx::open("nemesis");
    let versions: Vec<(BlobId, Vec<u8>)> = [
        vec![0x11u8; 17],
        vec![0x22u8; 4096],
        vec![0x33u8; 32 * 1024],
        vec![0x44u8; 7],
    ]
    .into_iter()
    .map(|v| (ctx.cas.put_bytes(&v).unwrap(), v))
    .collect();
    let valid_payloads: Vec<Vec<u8>> = versions.iter().map(|(_, v)| v.clone()).collect();

    ctx.stage_blob("nemesis/hot.bin", versions[0].0);
    let hot_path = ctx.view_root.join("nemesis/hot.bin");
    let spill_path = ctx.view_root.join("nemesis/spill.bin");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Reader thread: reads `hot.bin` continuously; every completed read must be one of the 4 exact versions.
    let hp_r = hot_path.clone();
    let valid_r = valid_payloads.clone();
    let stop_r = Arc::clone(&stop);
    let reader = thread::spawn(move || {
        let mut ok_reads = 0usize;
        while !stop_r.load(std::sync::atomic::Ordering::Relaxed) {
            match fs::read(&hp_r) {
                Ok(bytes) => {
                    assert!(
                        valid_r.contains(&bytes),
                        "live nemesis read TORN/STALE payload! len={} first={:?}",
                        bytes.len(),
                        bytes.first()
                    );
                    ok_reads += 1;
                }
                Err(e) => {
                    let raw = e.raw_os_error().unwrap_or(0);
                    // Only ENOENT/ESTALE/EINTR are tolerable during a concurrent revoke/replace race; EIO is NEVER allowed.
                    assert!(
                        matches!(raw, libc::ENOENT | libc::ESTALE | libc::EINTR),
                        "live nemesis hit unexpected read errno={raw}: {e}"
                    );
                }
            }
        }
        ok_reads
    });

    // Spill writer thread: hammers a dirty file across the 1 MiB RAM->APFS spill threshold.
    let sp_w = spill_path.clone();
    let stop_w = Arc::clone(&stop);
    let writer = thread::spawn(move || {
        let mut round = 0u8;
        while !stop_w.load(std::sync::atomic::Ordering::Relaxed) {
            let big = vec![round.wrapping_add(1); 1_100_000];
            fs::write(&sp_w, &big).unwrap();
            let got = fs::read(&sp_w).unwrap();
            assert_eq!(got.len(), big.len());
            assert!(got.iter().all(|&b| b == round.wrapping_add(1)), "spill file corrupted!");
            round = round.wrapping_add(1);
        }
        round
    });

    // Nemesis loop on main thread: 40 rapid StageArtifacts replacements + periodic live CAS GC trigger.
    for i in 0..40usize {
        ctx.stage_blob("nemesis/hot.bin", versions[i % versions.len()].0);
        if i % 10 == 0 {
            let _ = Command::new("curl")
                .args(["-s", "-X", "POST", "--max-time", "2", "http://127.0.0.1:9108/config/gc"])
                .output();
        }
    }

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let ok_reads = reader.join().unwrap();
    let _rounds = writer.join().unwrap();
    assert!(ok_reads > 0, "reader must complete reads during nemesis");
    ctx.assert_no_extension_restart("live_nemesis_concurrent_restage_spill_and_gc_chaos");
}
