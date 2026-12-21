//! Pure-TCB POSIX compliance & edge-case verifier (always-on in `cargo test --release`).
//!
//! Encodes the P0/P1 counterexamples from Compress -> Break -> Lock directly against
//! `FsCore` and isolated `CasStore` without touching the live mount or global CAS.

use std::collections::BTreeSet;
use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;

use bazelfs::tcb::cas::{BlobId, CasStore, Fetcher};
use bazelfs::tcb::core::{FsCore, FsError, SetAttr, TimeSpec};

struct NullFetcher;
impl Fetcher for NullFetcher {
    fn fetch(&self, _blob: BlobId) -> Result<Vec<u8>, FsError> {
        Err(FsError::NotFound)
    }
}

fn new_test_core(tag: &str) -> (tempfile_dir::TempDir, Arc<CasStore>, Arc<FsCore>) {
    let dir = tempfile_dir::TempDir::new(tag);
    let cas = Arc::new(CasStore::open_without_auto_gc(&dir.path).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(NullFetcher), 501, 20));
    (dir, cas, core)
}

mod tempfile_dir {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    pub struct TempDir {
        pub path: PathBuf,
    }

    impl TempDir {
        pub fn new(tag: &str) -> Self {
            let n = SEQ.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "bazelfs_posix_tcb_{tag}_{}_{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

// ---- P0.2b: Zero-byte write must be a strict no-op ----

#[test]
fn p0_zero_byte_write_preserves_size_timestamps_and_immutability() {
    let (_tmp, cas, core) = new_test_core("zero_write");
    let view = core.create_view(b"v_zw").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_zw").unwrap().0;

    // 1. Empty dirty file: write(4096, &[]) must NOT grow size to 4096 or change mtime/ctime.
    let (ino, attr0) = core.create(vroot, b"empty.bin", 0o644).unwrap();
    assert_eq!(attr0.size, 0);
    let (n, attr1) = core.write(ino, 4096, &[]).unwrap();
    assert_eq!(n, 0, "zero-byte write must return 0 bytes written");
    assert_eq!(attr1.size, 0, "zero-byte write past EOF must NOT change file size");
    assert_eq!(attr1.mtime, attr0.mtime, "zero-byte write must NOT mutate mtime");
    assert_eq!(attr1.ctime, attr0.ctime, "zero-byte write must NOT mutate ctime");

    // 2. Non-empty staged immutable CAS file: write(100, &[]) must NOT trigger CoW or grow size.
    let blob = cas.put_bytes(b"immutable_payload").unwrap();
    core.stage_file_tracked(view, b"staged.bin", blob, false).unwrap();
    let (sino, sattr0) = core.lookup(vroot, b"staged.bin").unwrap();
    let (sn, sattr1) = core.write(sino, 100, &[]).unwrap();
    assert_eq!(sn, 0);
    assert_eq!(sattr1.size, 17, "zero-byte write on staged file must NOT grow size");
    assert_eq!(
        core.immutable_blob_id(sino).unwrap(),
        Some(blob),
        "zero-byte write must NOT force CoW on an immutable staged file"
    );
    assert_eq!(sattr1.mtime, sattr0.mtime);
    core.check_invariants().unwrap();
}

// ---- P0.2a: Concurrent dirty read vs truncate must never fabricate zero bytes ----

#[test]
fn p0_concurrent_dirty_read_vs_shrink_never_fabricates_zeros() {
    let (_tmp, _cas, core) = new_test_core("read_shrink_race");
    let _view = core.create_view(b"v_race").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_race").unwrap().0;
    let (ino, _) = core.create(vroot, b"race.bin", 0o644).unwrap();

    // Run 600 barrier-synchronized read-vs-shrink iterations; every observed byte slice MUST be
    // either the full pre-shrink 8-byte payload [0xAA; 8] OR the post-shrink 3-byte payload
    // [0xAA; 3] — NEVER [0xAA, 0xAA, 0xAA, 0x00, 0x00, 0x00, 0x00, 0x00]!
    let full = vec![0xAAu8; 8];
    let shrunk = vec![0xAAu8; 3];
    for iter in 0..600u32 {
        core.write(ino, 0, &full).unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let c_read = Arc::clone(&core);
        let b_read = Arc::clone(&barrier);
        let reader = thread::spawn(move || {
            b_read.wait();
            let mut out = Vec::with_capacity(16);
            for _ in 0..16 {
                let mut buf = [0x55u8; 8];
                let (n, _eof, _attr) = c_read.read_into(ino, 0, &mut buf, false).unwrap();
                out.push(buf[..n].to_vec());
            }
            out
        });

        barrier.wait();
        core.setattr(
            ino,
            SetAttr { size: Some(3), ..Default::default() },
        )
        .unwrap();

        let observed = reader.join().unwrap();
        for (sample_idx, bytes) in observed.iter().enumerate() {
            assert!(
                *bytes == full || *bytes == shrunk,
                "iter={iter} sample={sample_idx}: fabricated bytes during concurrent read vs shrink! got={bytes:02x?} (len={})",
                bytes.len()
            );
        }
    }
    core.check_invariants().unwrap();
}

// ---- P0.6: Writable open between FinalizeBuild and StartBuild must dirty the view ----

#[test]
fn p0_writable_open_marks_view_mutated_for_incremental_start_build() {
    let (_tmp, cas, core) = new_test_core("writable_dirty_view");
    let view = core.create_view(b"v_inc").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_inc").unwrap().0;
    let blob = cas.put_bytes(b"build1_output").unwrap();

    // Build 1 stages an output and finalizes cleanly.
    let _ = core.begin_build_on_view(view);
    core.stage_file_tracked(view, b"out.bin", blob, false).unwrap();
    core.finalize_build_on_view(view, "b1".into(), true);

    // Between Build 1 and Build 2, a process opens `out.bin` with writable/MAP_SHARED coherency.
    // Even before writeback flushes to `write()`, Build 2 MUST NOT see the view as unmodified!
    let (ino, _) = core.lookup(vroot, b"out.bin").unwrap();
    core.mark_writable_opened(ino);

    let clean_prev = core.begin_build_on_view(view);
    assert_eq!(
        clean_prev, None,
        "deferred MAP_SHARED / writable open between FinalizeBuild and StartBuild must invalidate clean prior build_id"
    );
    assert_eq!(
        core.immutable_blob_id(ino).unwrap(),
        None,
        "writable-opened inode must suppress immutable digest xattr"
    );
    core.check_invariants().unwrap();
}

// ---- P0.8: Isolated CAS must never delete a valid blob on wrong-size metadata ----

#[test]
fn p0_cas_wrong_size_metadata_does_not_delete_valid_blob() {
    let (_tmp, cas, _core) = new_test_core("cas_size_mismatch");
    let payload = b"canonical_valid_cas_blob_bytes";
    let valid_id = cas.put_bytes(payload).unwrap();
    let blob_path = cas.blob_path(valid_id);
    assert!(blob_path.exists());

    // Reopen CAS cold so `verified` in-memory set does not short-circuit disk verification.
    let cas2 = CasStore::open_without_auto_gc(&_tmp.path).unwrap();

    // Query with the SAME SHA-256 but WRONG declared size.
    let bogus_id = BlobId {
        sha256: valid_id.sha256,
        size: valid_id.size + 123,
    };
    let present_bogus = cas2.contains_verified(bogus_id).unwrap();
    assert!(!present_bogus, "mismatched size must NOT verify as present");

    // The canonical blob file on disk MUST STILL EXIST and verify cleanly!
    assert!(
        blob_path.exists(),
        "contains_verified with wrong size DELETED the valid canonical blob at {}",
        blob_path.display()
    );
    assert!(
        cas2.contains_verified(valid_id).unwrap(),
        "valid canonical blob must still verify after bogus-size probe"
    );
    assert_eq!(fs::read(&blob_path).unwrap(), payload);
}

// ---- P1: Error code fidelity (ENAMETOOLONG, EFBIG) & oversized symlink target ----

#[test]
fn p1_errno_fidelity_nametoolong_fbig_and_symlink_limits() {
    let (_tmp, _cas, core) = new_test_core("errno_fidelity");
    let view = core.create_view(b"v_err").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_err").unwrap().0;

    // 255-byte name succeeds; 256-byte name must fail with NameTooLong (ENAMETOOLONG=63).
    let name_255 = vec![b'a'; 255];
    let name_256 = vec![b'a'; 256];
    let (ino, _) = core.create(vroot, &name_255, 0o644).unwrap();
    assert_eq!(
        core.create(vroot, &name_256, 0o644).unwrap_err(),
        FsError::NameTooLong,
        "256-byte component must return NameTooLong (ENAMETOOLONG), not InvalidInput"
    );
    assert_eq!(
        core.lookup(vroot, &name_256).unwrap_err(),
        FsError::NameTooLong
    );

    // Oversized write / truncate (> MAX_FILE_SIZE = 16 GiB) must return FileTooLarge (EFBIG=27).
    let too_big = 16 * 1024 * 1024 * 1024u64 + 1;
    assert_eq!(
        core.write(ino, too_big, b"x").unwrap_err(),
        FsError::FileTooLarge,
        "write past MAX_FILE_SIZE must return FileTooLarge (EFBIG)"
    );
    assert_eq!(
        core.setattr(ino, SetAttr { size: Some(too_big), ..Default::default() }).unwrap_err(),
        FsError::FileTooLarge,
        "truncate past MAX_FILE_SIZE must return FileTooLarge (EFBIG)"
    );

    // Symlink target > 4096 bytes must be rejected at create AND stage time so readSymbolicLink
    // can never silently truncate it relative to st_size.
    let huge_target = vec![b'x'; 5000];
    assert_eq!(
        core.symlink(vroot, b"big_sym", &huge_target).unwrap_err(),
        FsError::NameTooLong
    );
    assert_eq!(
        core.stage_symlink_tracked(view, b"big_staged_sym", huge_target).unwrap_err(),
        FsError::NameTooLong
    );
    core.check_invariants().unwrap();
}

// ---- P0.1 & P1: 64-bit signed timestamps, independent atime/mtime, immutable btime ----

#[test]
fn p0_p1_timestamps_64bit_atime_mtime_and_immutable_btime() {
    let (_tmp, _cas, core) = new_test_core("timestamps");
    let _view = core.create_view(b"v_ts").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_ts").unwrap().0;
    let (ino, attr0) = core.create(vroot, b"ts.txt", 0o644).unwrap();
    let birth0 = attr0.btime;

    // Test negative (-2), epoch (0), 2^31, 2^32 - 1, and 2^32 (year 2106) timestamps!
    for sec in [-2i64, 0, 1i64 << 31, (1i64 << 32) - 1, 1i64 << 32] {
        let mt = TimeSpec { sec, nsec: 123_456_789 };
        let at = TimeSpec { sec: sec - 1, nsec: 987_654_321 };
        let a = core
            .setattr(
                ino,
                SetAttr {
                    atime: Some(at),
                    mtime: Some(mt),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(a.mtime, mt, "mtime must round-trip exact i64 sec={sec}");
        assert_eq!(a.atime, at, "atime must round-trip exact i64 sec={}", sec - 1);
        assert_eq!(a.btime, birth0, "btime must remain immutable across utimensat");
    }

    // Mutating mode/data must NOT change btime.
    let a_chmod = core
        .setattr(ino, SetAttr { mode: Some(0o600), ..Default::default() })
        .unwrap();
    assert_eq!(a_chmod.btime, birth0, "btime must remain immutable across chmod");
    let (_, a_write) = core.write(ino, 0, b"abc").unwrap();
    assert_eq!(a_write.btime, birth0, "btime must remain immutable across write");
    core.check_invariants().unwrap();
}

// ---- P1.1: Exhaustive rename matrix preserving both trees on failure ----

#[test]
fn p1_rename_matrix_and_failure_preservation() {
    let (_tmp, _cas, core) = new_test_core("rename_matrix");
    let _v1 = core.create_view(b"v1").unwrap();
    let _v2 = core.create_view(b"v2").unwrap();
    let r1 = core.lookup(core.root_ino(), b"v1").unwrap().0;
    let r2 = core.lookup(core.root_ino(), b"v2").unwrap().0;

    let (f1, _) = core.create(r1, b"f1", 0o644).unwrap();
    core.write(f1, 0, b"one").unwrap();
    let (f2, _) = core.create(r1, b"f2", 0o644).unwrap();
    core.write(f2, 0, b"two").unwrap();
    let (d_empty, _) = core.mkdir(r1, b"d_empty", 0o755).unwrap();
    let (d_full, _) = core.mkdir(r1, b"d_full", 0o755).unwrap();
    let (d_child, _) = core.create(d_full, b"inside", 0o644).unwrap();
    let (d_sub, _) = core.mkdir(d_full, b"sub", 0o755).unwrap();
    let (sym, _) = core.symlink(r1, b"sym", b"f1").unwrap();

    // 1. Self-rename is a no-op returning Ok and keeping inode intact.
    core.rename(r1, b"f1", r1, b"f1").unwrap();
    assert_eq!(core.lookup(r1, b"f1").unwrap().0, f1);

    // 2. file -> dir => EISDIR (both untouched).
    assert_eq!(core.rename(r1, b"f1", r1, b"d_empty").unwrap_err(), FsError::IsDir);
    assert_eq!(core.lookup(r1, b"f1").unwrap().0, f1);
    assert_eq!(core.lookup(r1, b"d_empty").unwrap().0, d_empty);

    // 3. dir -> file => ENOTDIR.
    assert_eq!(core.rename(r1, b"d_empty", r1, b"f1").unwrap_err(), FsError::NotDir);
    assert_eq!(core.lookup(r1, b"d_empty").unwrap().0, d_empty);
    assert_eq!(core.lookup(r1, b"f1").unwrap().0, f1);

    // 4. dir -> non-empty dir => ENOTEMPTY.
    assert_eq!(core.rename(r1, b"d_empty", r1, b"d_full").unwrap_err(), FsError::NotEmpty);
    assert_eq!(core.lookup(d_full, b"inside").unwrap().0, d_child);

    // 5. dir -> descendant => EINVAL (cycle check).
    assert_eq!(core.rename(r1, b"d_full", d_sub, b"cycle").unwrap_err(), FsError::InvalidInput);
    assert_eq!(core.lookup(r1, b"d_full").unwrap().0, d_full);

    // 6. cross-view rename => EXDEV.
    assert_eq!(core.rename(r1, b"f1", r2, b"f1").unwrap_err(), FsError::CrossDevice);
    assert_eq!(core.lookup(r1, b"f1").unwrap().0, f1);

    // 7. file -> existing file atomic replace.
    core.rename(r1, b"f1", r1, b"f2").unwrap();
    assert_eq!(core.lookup(r1, b"f1").unwrap_err(), FsError::NotFound);
    assert_eq!(core.lookup(r1, b"f2").unwrap().0, f1);
    assert_eq!(core.read(f1, 0, 16).unwrap().0, b"one");
    let _ = f2;

    // 8. dir -> empty dir succeeds and updates parent nlink.
    let nlink_before = core.getattr(r1).unwrap().nlink;
    core.rename(r1, b"d_full", r1, b"d_empty").unwrap();
    assert_eq!(core.lookup(r1, b"d_empty").unwrap().0, d_full);
    assert_eq!(core.getattr(r1).unwrap().nlink, nlink_before - 1);

    // 9. symlink rename moves symlink itself without dereferencing.
    core.rename(r1, b"sym", r1, b"sym2").unwrap();
    assert_eq!(core.lookup(r1, b"sym2").unwrap().0, sym);
    assert_eq!(core.readlink(sym).unwrap(), b"f1");

    // 10. readdir continuation under mid-scan deletion visits all survivors exactly once.
    let (d_scan, _) = core.mkdir(r1, b"scan", 0o755).unwrap();
    for i in 0..80 {
        core.create(d_scan, format!("e_{i:03}").as_bytes(), 0o644).unwrap();
    }
    let mut cookie = 0u64;
    let mut seen = Vec::new();
    let mut mutated = false;
    loop {
        let (page, eof, _rev) = core.readdir_names(d_scan, cookie, 7, true).unwrap();
        for e in &page {
            seen.push(String::from_utf8_lossy(&e.name).into_owned());
            cookie = e.cookie;
        }
        if !mutated && seen.len() >= 15 {
            mutated = true;
            for i in (0..80).step_by(2) {
                let _ = core.remove(d_scan, format!("e_{i:03}").as_bytes());
            }
        }
        if eof {
            break;
        }
    }
    let uniq: BTreeSet<_> = seen.iter().cloned().collect();
    assert_eq!(seen.len(), uniq.len(), "readdir emitted duplicate entries during mutation");
    for i in (1..80).step_by(2) {
        let want = format!("e_{i:03}");
        assert!(uniq.contains(&want), "readdir skipped survivor {want} during mutation");
    }
    core.check_invariants().unwrap();
}
