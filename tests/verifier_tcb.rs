//! Mechanical Verifier for devfs TCB (Invariants L1–L4 & Break Counterexamples B01–B37).
//! Written BEFORE implementation (Verifier-First & Lock).

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use devfs::tcb::cas::{BlobId, CasStore, Fetcher, NoopFetcher};
use devfs::tcb::core::{
    CreateMode, FileType, FsCore, FsError, HarvestScope, Manifest, ManifestEntry, SetAttr,
    TimeSpec, ViewState,
};

fn tmp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "devfs_verify_{}_{}_{}_{}",
        tag,
        std::process::id(),
        nanos,
        n
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

struct CleanupDir(PathBuf);
impl Drop for CleanupDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct MapFetcher {
    blobs: Mutex<HashMap<BlobId, Vec<u8>>>,
    fetches: AtomicUsize,
    delay: Duration,
    corrupt_once: Mutex<Option<Vec<u8>>>,
}

impl MapFetcher {
    fn new(delay: Duration) -> Self {
        Self {
            blobs: Mutex::new(HashMap::new()),
            fetches: AtomicUsize::new(0),
            delay,
            corrupt_once: Mutex::new(None),
        }
    }

    fn insert(&self, data: Vec<u8>) -> BlobId {
        let id = BlobId::from_bytes(&data);
        self.blobs.lock().unwrap().insert(id, data);
        id
    }

    fn fetch_count(&self) -> usize {
        self.fetches.load(Ordering::SeqCst)
    }
}

impl Fetcher for MapFetcher {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() {
            thread::sleep(self.delay);
        }
        if let Some(bad) = self.corrupt_once.lock().unwrap().take() {
            return Ok(bad);
        }
        self.blobs
            .lock()
            .unwrap()
            .get(&blob)
            .cloned()
            .ok_or(FsError::NotFound)
    }
}

// ============================================================================
// L1: CAS Integrity, Size/Digest Coupling, Corruption Detection, Sparse Holes
// ============================================================================

#[test]
fn l1_b32_digest_size_mismatch_and_corrupt_fetcher_rejected() {
    let dir = CleanupDir(tmp_dir("l1_b32"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());

    let real = b"abc".to_vec();
    let real_id = BlobId::from_bytes(&real);
    assert_eq!(real_id.size, 3);

    // B32: Matching SHA-256 but wrong declared size MUST be rejected!
    let forged = BlobId {
        sha256: real_id.sha256,
        size: 4096,
    };
    assert_eq!(
        cas.put_verified(forged, &real).unwrap_err(),
        FsError::IntegrityMismatch
    );

    // Fetcher returning corrupt bytes is rejected and does NOT poison CAS.
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    fetcher.insert(real.clone());
    *fetcher.corrupt_once.lock().unwrap() = Some(b"xyz".to_vec());

    assert_eq!(
        cas.read_slice(real_id, 0, 10, fetcher.as_ref()).unwrap_err(),
        FsError::IntegrityMismatch
    );
    assert!(!cas.contains_verified(real_id).unwrap());

    // Subsequent valid fetch succeeds cleanly.
    let got = cas.read_slice(real_id, 0, 10, fetcher.as_ref()).unwrap();
    assert_eq!(got, real);
    assert!(cas.contains_verified(real_id).unwrap());
}

#[test]
fn l1_b34_corrupted_on_disk_cas_blob_detected_on_recovery() {
    let dir = CleanupDir(tmp_dir("l1_b34"));
    let data = b"hello verified world".to_vec();
    let id = {
        let cas = CasStore::open(&dir.0).unwrap();
        let id = cas.put_bytes(&data).unwrap();
        // Simulate disk corruption / torn crash write before restart.
        let path = cas.blob_path(id);
        let mut perms = fs::metadata(&path).unwrap().permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            perms.set_mode(0o644);
        }
        fs::set_permissions(&path, perms).unwrap();
        fs::write(&path, b"CORRUPTED_BYTES_XXXX").unwrap();
        id
    };

    // Fresh CasStore after restart MUST NOT trust pathname existence blindly!
    let cas2 = CasStore::open(&dir.0).unwrap();
    assert!(!cas2.contains_verified(id).unwrap());

    // Reading with an upstream fetcher re-fetches, verifies, and heals the blob.
    let fetcher = MapFetcher::new(Duration::ZERO);
    fetcher.insert(data.clone());
    let got = cas2.read_slice(id, 0, 100, &fetcher).unwrap();
    assert_eq!(got, data);
    assert!(cas2.contains_verified(id).unwrap());
}

#[test]
fn l1_b35_concurrent_cas_publish_no_collision_or_corruption() {
    let dir = CleanupDir(tmp_dir("l1_b35"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let payload: Vec<u8> = (0..65536).map(|i| (i % 251) as u8).collect();
    let id = BlobId::from_bytes(&payload);
    let barrier = Arc::new(Barrier::new(16));

    let handles: Vec<_> = (0..16)
        .map(|_| {
            let cas = Arc::clone(&cas);
            let payload = payload.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                cas.put_verified(id, &payload).unwrap();
                let got = cas.read_slice(id, 0, payload.len(), &NoopFetcher).unwrap();
                assert_eq!(got, payload);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
fn l1_b36_sparse_write_hashes_full_logical_byte_stream() {
    let dir = CleanupDir(tmp_dir("l1_b36"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);

    let vid = core.project_view(b"v", &Manifest::default(), true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (fino, _) = core
        .create(vdir, b"sparse.bin", 0o644, CreateMode::Guarded)
        .unwrap();

    // Write 1 byte at offset 1 MiB -> logical size 1 MiB + 1 with 1 MiB leading zeros.
    let off = 1024 * 1024;
    let (written, attr) = core.write(fino, off, b"X").unwrap();
    assert_eq!(written, 1);
    assert_eq!(attr.size, off + 1);

    core.freeze_view(vid).unwrap();
    let manifest = core.harvest_view(vid, HarvestScope::All).unwrap();

    let mut expected = vec![0u8; (off + 1) as usize];
    expected[off as usize] = b'X';
    let expected_id = BlobId::from_bytes(&expected);

    assert_eq!(
        manifest.entries.get(b"sparse.bin".as_slice()),
        Some(&ManifestEntry::File {
            blob: expected_id,
            executable: false
        })
    );
    let got = cas
        .read_slice(expected_id, off - 4, 8, &NoopFetcher)
        .unwrap();
    assert_eq!(got, b"\0\0\0\0X");
    core.check_invariants().unwrap();
}

// ============================================================================
// L3: Concurrency Races (B01, B02, B03, B04, B05, B06, B08, B37)
// ============================================================================

#[test]
fn l3_b01_slow_fetch_never_resurrects_truncate_zero() {
    let dir = CleanupDir(tmp_dir("l3_b01"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::from_millis(80)));
    let id = fetcher.insert(vec![b'A'; 4096]);

    let mut m = Manifest::default();
    m.entries.insert(
        b"f".to_vec(),
        ManifestEntry::File {
            blob: id,
            executable: false,
        },
    );
    let core = Arc::new(FsCore::new(cas, fetcher.clone(), 501, 20));
    let _vid = core.project_view(b"v", &m, true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (fino, _) = core.lookup(vdir, b"f").unwrap();

    // T1 starts slow read of immutable blob; T2 immediately calls truncate(0).
    let c1 = Arc::clone(&core);
    let t1 = thread::spawn(move || c1.read(fino, 0, 4096));
    thread::sleep(Duration::from_millis(15));

    // truncate(0) MUST NOT fetch and MUST yield size 0.
    let attr = core
        .setattr(
            fino,
            SetAttr {
                size: Some(0),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr.size, 0);

    let _ = t1.join().unwrap();

    // After slow fetch finishes, inode MUST still be size 0 and empty!
    let attr_after = core.getattr(fino).unwrap();
    assert_eq!(attr_after.size, 0);
    let (bytes, eof, _) = core.read(fino, 0, 4096).unwrap();
    assert!(bytes.is_empty());
    assert!(eof);
    core.check_invariants().unwrap();
}

#[test]
fn l3_truncate_zero_on_immutable_performs_zero_fetches() {
    let dir = CleanupDir(tmp_dir("l3_trunc0"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let id = fetcher.insert(vec![b'Z'; 8192]);

    let mut m = Manifest::default();
    m.entries.insert(
        b"big".to_vec(),
        ManifestEntry::File {
            blob: id,
            executable: false,
        },
    );
    let core = FsCore::new(cas, fetcher.clone(), 501, 20);
    core.project_view(b"v", &m, true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (fino, _) = core.lookup(vdir, b"big").unwrap();

    core.setattr(
        fino,
        SetAttr {
            size: Some(0),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(fetcher.fetch_count(), 0);
    core.write(fino, 0, b"new").unwrap();
    assert_eq!(fetcher.fetch_count(), 0);
    let (got, _, _) = core.read(fino, 0, 10).unwrap();
    assert_eq!(got, b"new");
}

#[test]
fn l3_b02_concurrent_first_writes_never_lose_updates() {
    let dir = CleanupDir(tmp_dir("l3_b02"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::from_millis(20)));
    let id = fetcher.insert(vec![b'0'; 16]);

    let mut m = Manifest::default();
    m.entries.insert(
        b"shared".to_vec(),
        ManifestEntry::File {
            blob: id,
            executable: false,
        },
    );
    let core = Arc::new(FsCore::new(cas, fetcher, 501, 20));
    core.project_view(b"v", &m, true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (fino, _) = core.lookup(vdir, b"shared").unwrap();

    let barrier = Arc::new(Barrier::new(16));
    let handles: Vec<_> = (0..16u64)
        .map(|i| {
            let core = Arc::clone(&core);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                let ch = [b'A' + (i as u8)];
                core.write(fino, i, &ch).unwrap();
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }

    let (got, _, _) = core.read(fino, 0, 16).unwrap();
    assert_eq!(got, b"ABCDEFGHIJKLMNOP");
    core.check_invariants().unwrap();
}

#[test]
fn l3_b03_b04_unlink_and_rename_during_slow_fetch_preserve_replacements() {
    let dir = CleanupDir(tmp_dir("l3_b03_b04"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::from_millis(60)));
    let id1 = fetcher.insert(b"OLD_ONE".to_vec());
    let id2 = fetcher.insert(b"OLD_TWO".to_vec());

    let mut m = Manifest::default();
    m.entries.insert(
        b"x".to_vec(),
        ManifestEntry::File {
            blob: id1,
            executable: false,
        },
    );
    m.entries.insert(
        b"r".to_vec(),
        ManifestEntry::File {
            blob: id2,
            executable: false,
        },
    );
    let core = Arc::new(FsCore::new(cas, fetcher, 501, 20));
    core.project_view(b"v", &m, true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (x_ino, _) = core.lookup(vdir, b"x").unwrap();
    let (r_ino, _) = core.lookup(vdir, b"r").unwrap();

    // Start slow reads on x and r.
    let c1 = Arc::clone(&core);
    let tx = thread::spawn(move || c1.read(x_ino, 0, 64));
    let c2 = Arc::clone(&core);
    let tr = thread::spawn(move || c2.read(r_ino, 0, 64));
    thread::sleep(Duration::from_millis(15));

    // B03: unlink x and create new x with NEW_X.
    core.remove(vdir, b"x").unwrap();
    let (new_x, _) = core.create(vdir, b"x", 0o644, CreateMode::Guarded).unwrap();
    assert_ne!(new_x, x_ino);
    core.write(new_x, 0, b"NEW_X").unwrap();

    // B04: rename r -> y and create new r with NEW_R.
    core.rename(vdir, b"r", vdir, b"y").unwrap();
    let (new_r, _) = core.create(vdir, b"r", 0o644, CreateMode::Guarded).unwrap();
    assert_ne!(new_r, r_ino);
    core.write(new_r, 0, b"NEW_R").unwrap();

    let _ = tx.join().unwrap();
    let (r_bytes, _, _) = tr.join().unwrap().unwrap();
    assert_eq!(r_bytes, b"OLD_TWO");

    // Verify new_x, new_r, and moved y are completely intact.
    assert_eq!(core.read(new_x, 0, 64).unwrap().0, b"NEW_X");
    assert_eq!(core.read(new_r, 0, 64).unwrap().0, b"NEW_R");
    let (y_ino, _) = core.lookup(vdir, b"y").unwrap();
    assert_eq!(y_ino, r_ino);
    assert_eq!(core.read(y_ino, 0, 64).unwrap().0, b"OLD_TWO");
    core.check_invariants().unwrap();
}

#[test]
fn l3_b05_b06_b08_freeze_harvest_and_drop_reclamation() {
    let dir = CleanupDir(tmp_dir("l3_b05_b08"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20));

    let vid = core.project_view(b"v", &Manifest::default(), true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (fino, _) = core
        .create(vdir, b"out.txt", 0o644, CreateMode::Guarded)
        .unwrap();
    core.write(fino, 0, b"initial").unwrap();

    // B05/B06: harvest MUST fail while Active.
    assert_eq!(
        core.harvest_view(vid, HarvestScope::All).unwrap_err(),
        FsError::ViewNotFrozen
    );

    // Freeze blocks all further mutations.
    core.freeze_view(vid).unwrap();
    assert_eq!(core.view_state(vid), Some(ViewState::Frozen));
    assert_eq!(core.write(fino, 0, b"late").unwrap_err(), FsError::ReadOnly);
    assert_eq!(
        core.create(vdir, b"nope", 0o644, CreateMode::Unchecked)
            .unwrap_err(),
        FsError::ReadOnly
    );

    // Harvest succeeds, seals dirty file, and re-harvesting does ZERO additional hashes.
    let hashes_before = cas.hash_ops();
    let m1 = core.harvest_view(vid, HarvestScope::All).unwrap();
    let hashes_after_1 = cas.hash_ops();
    assert!(hashes_after_1 > hashes_before);
    let m2 = core.harvest_view(vid, HarvestScope::All).unwrap();
    let hashes_after_2 = cas.hash_ops();
    assert_eq!(hashes_after_1, hashes_after_2, "re-harvest must do 0 hashes");
    assert_eq!(m1, m2);

    // B08: Drop view with dirty file reclaims backing directory cleanly.
    let vid2 = core
        .project_view(b"v2", &Manifest::default(), true)
        .unwrap();
    let (vdir2, _) = core.lookup(core.root_ino(), b"v2").unwrap();
    let (d_ino, _) = core
        .create(vdir2, b"dirty.bin", 0o644, CreateMode::Guarded)
        .unwrap();
    core.write(d_ino, 0, b"ephemeral").unwrap();
    core.drop_view(vid2).unwrap();
    assert_eq!(core.view_state(vid2), Some(ViewState::Retired));
    assert_eq!(core.getattr(d_ino).unwrap_err(), FsError::Stale);
    assert_eq!(
        core.lookup(core.root_ino(), b"v2").unwrap_err(),
        FsError::NotFound
    );
    let remaining: Vec<_> = fs::read_dir(cas.dirty_dir())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        remaining.is_empty(),
        "dirty backings leaked after drop_view: {:?}",
        remaining
    );
    core.check_invariants().unwrap();
}

#[test]
fn l3_b37_many_dirty_files_do_not_hold_open_fds() {
    let dir = CleanupDir(tmp_dir("l3_b37"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);
    let vid = core.project_view(b"v", &Manifest::default(), true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    let count_fds = || -> usize {
        fs::read_dir("/dev/fd")
            .map(|rd| rd.count())
            .unwrap_or(0)
    };
    let baseline_fds = count_fds();

    for i in 0..400 {
        let name = format!("f_{i}.o");
        let (ino, _) = core
            .create(vdir, name.as_bytes(), 0o644, CreateMode::Guarded)
            .unwrap();
        core.write(ino, 0, format!("payload-{i}").as_bytes())
            .unwrap();
    }

    let after_fds = count_fds();
    assert!(
        after_fds < baseline_fds + 32,
        "FD leak detected: baseline={baseline_fds}, after={after_fds}"
    );
    core.drop_view(vid).unwrap();
    core.check_invariants().unwrap();
}

// ============================================================================
// L2 & L4: Namespace Rules, Canonical Manifest, Declared Scope, B20 Cookies
// ============================================================================

#[test]
fn l2_b25_b26_b28_b29_b30_b31_namespace_and_manifest_rules() {
    let dir = CleanupDir(tmp_dir("l2_rules"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let untouched_id = fetcher.insert(b"lazy-never-read".to_vec());

    let core = FsCore::new(Arc::clone(&cas), fetcher.clone(), 501, 20);

    // B30: Invalid manifests rejected atomically before attaching.
    for bad_path in [
        b"".as_slice(),
        b".",
        b"..",
        b"/abs",
        b"a//b",
        b"a/../b",
        b"a\0b",
    ] {
        let mut bad = Manifest::default();
        bad.entries.insert(bad_path.to_vec(), ManifestEntry::Dir);
        assert_eq!(
            core.project_view(b"bad", &bad, true).unwrap_err(),
            FsError::InvalidInput
        );
    }
    // File-vs-dir collision: "a" as file and "a/b" inside it.
    let mut coll = Manifest::default();
    coll.entries.insert(
        b"a".to_vec(),
        ManifestEntry::File {
            blob: untouched_id,
            executable: false,
        },
    );
    coll.entries.insert(b"a/b".to_vec(), ManifestEntry::Dir);
    assert_eq!(
        core.project_view(b"coll", &coll, true).unwrap_err(),
        FsError::InvalidInput
    );

    // Valid canonical manifest with file, symlink, and empty dir (B30).
    let mut m = Manifest::default();
    m.entries.insert(
        b"in/lazy.txt".to_vec(),
        ManifestEntry::File {
            blob: untouched_id,
            executable: true,
        },
    );
    m.entries.insert(
        b"in/link".to_vec(),
        ManifestEntry::Symlink {
            target: b"../missing".to_vec(),
        },
    );
    m.entries.insert(b"empty_dir".to_vec(), ManifestEntry::Dir);

    let v_ro = core.project_view(b"ro", &m, false).unwrap();
    let v_rw = core.project_view(b"rw", &m, true).unwrap();
    let (ro_dir, _) = core.lookup(core.root_ino(), b"ro").unwrap();
    let (rw_dir, _) = core.lookup(core.root_ino(), b"rw").unwrap();

    // B25: Cross-view rename MUST fail with CrossDevice (EXDEV).
    assert_eq!(
        core.rename(ro_dir, b"empty_dir", rw_dir, b"stolen")
            .unwrap_err(),
        FsError::CrossDevice
    );
    assert_eq!(
        core.rename(rw_dir, b"empty_dir", ro_dir, b"injected")
            .unwrap_err(),
        FsError::CrossDevice
    );

    // B26: Cycle rename a -> a/b/x MUST fail with InvalidInput (EINVAL).
    let (a_ino, _) = core.mkdir(rw_dir, b"a", 0o755).unwrap();
    let (b_ino, _) = core.mkdir(a_ino, b"b", 0o755).unwrap();
    assert_eq!(
        core.rename(rw_dir, b"a", b_ino, b"cycle").unwrap_err(),
        FsError::InvalidInput
    );

    // B28: Directory permissions enforced even in writable view.
    let (priv_dir, _) = core.mkdir(rw_dir, b"priv", 0o700).unwrap();
    core.setattr(
        priv_dir,
        SetAttr {
            mode: Some(0o500),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        core.create(priv_dir, b"x", 0o644, CreateMode::Guarded)
            .unwrap_err(),
        FsError::PermissionDenied
    );
    assert_eq!(
        core.access(priv_dir, true, true, true).unwrap(),
        (true, false, true)
    );
    core.setattr(
        priv_dir,
        SetAttr {
            mode: Some(0o700),
            ..Default::default()
        },
    )
    .unwrap();
    core.rmdir(rw_dir, b"priv").unwrap();
    core.rmdir(a_ino, b"b").unwrap();
    core.rmdir(rw_dir, b"a").unwrap();

    // B29: Hardlinks explicitly unsupported.
    assert_eq!(core.link_unsupported(), FsError::NotSupported);

    // B31: Create undeclared AppleDouble file ._out and real declared output out.o.
    let (ad_ino, _) = core
        .create(rw_dir, b"._out.o", 0o644, CreateMode::Guarded)
        .unwrap();
    core.write(ad_ino, 0, b"appledouble-junk").unwrap();
    let (out_ino, _) = core
        .create(rw_dir, b"out.o", 0o755, CreateMode::Guarded)
        .unwrap();
    core.write(out_ino, 0, b"compiled-object").unwrap();

    // B11 + B30 + B31: Freeze and harvest.
    core.freeze_view(v_rw).unwrap();
    // Declared scope excludes ._out.o and errors if a declared output is missing.
    assert_eq!(
        core.harvest_view(v_rw, HarvestScope::Declared(vec![b"missing.o".to_vec()]))
            .unwrap_err(),
        FsError::NotFound
    );
    let declared = core
        .harvest_view(
            v_rw,
            HarvestScope::Declared(vec![
                b"out.o".to_vec(),
                b"in/lazy.txt".to_vec(),
                b"in/link".to_vec(),
                b"empty_dir".to_vec(),
            ]),
        )
        .unwrap();
    // Lazy file was NEVER fetched and NEVER hashed!
    assert_eq!(fetcher.fetch_count(), 0);
    assert!(!declared.entries.contains_key(b"._out.o".as_slice()));
    assert_eq!(
        declared.entries.get(b"in/lazy.txt".as_slice()),
        Some(&ManifestEntry::File {
            blob: untouched_id,
            executable: true
        })
    );
    assert_eq!(
        declared.entries.get(b"in/link".as_slice()),
        Some(&ManifestEntry::Symlink {
            target: b"../missing".to_vec()
        })
    );
    assert_eq!(
        declared.entries.get(b"empty_dir".as_slice()),
        Some(&ManifestEntry::Dir)
    );
    assert_eq!(
        declared.entries.get(b"out.o".as_slice()),
        Some(&ManifestEntry::File {
            blob: BlobId::from_bytes(b"compiled-object"),
            executable: true
        })
    );

    // B16: Preserve client-requested mtimes accurately.
    core.drop_view(v_ro).unwrap();
    let v_ts = core.project_view(b"ts", &Manifest::default(), true).unwrap();
    let (ts_dir, _) = core.lookup(core.root_ino(), b"ts").unwrap();
    let (tf, _) = core
        .create(ts_dir, b"f", 0o644, CreateMode::Guarded)
        .unwrap();
    let want_t = TimeSpec {
        sec: 1_700_000_000,
        nsec: 123_456_789,
    };
    let a = core
        .setattr(
            tf,
            SetAttr {
                mtime: Some(want_t),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(a.mtime, want_t);
    core.drop_view(v_ts).unwrap();
    core.check_invariants().unwrap();
}

#[test]
fn l2_b20_readdir_cookies_never_skip_entries_during_concurrent_deletion() {
    let dir = CleanupDir(tmp_dir("l2_b20"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);
    core.project_view(b"v", &Manifest::default(), true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    for i in 0..25 {
        let name = format!("f_{i:02}");
        core.create(vdir, name.as_bytes(), 0o644, CreateMode::Guarded)
            .unwrap();
    }

    // Iterate 1 entry per READDIR call, deleting every entry as we see it!
    // Must visit and delete ALL 25 entries, leaving the directory empty.
    let mut cookie = 0u64;
    let mut deleted = 0usize;
    loop {
        let (entries, eof, _) = core.readdir(vdir, cookie, 1).unwrap();
        for e in &entries {
            core.remove(vdir, &e.name).unwrap();
            deleted += 1;
            cookie = e.cookie;
        }
        if eof || entries.is_empty() {
            break;
        }
    }
    assert_eq!(deleted, 25, "readdir skipped entries during deletion (B20)!");
    let (rem, eof, _) = core.readdir(vdir, 0, 100).unwrap();
    assert!(rem.is_empty() && eof);
    core.check_invariants().unwrap();
}

// ============================================================================
// Randomized Model-Checking Oracle (1,500 steps, check_invariants every step)
// ============================================================================

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0
    }
    fn range(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }
}

#[derive(Clone)]
enum OracleNode {
    Dir(BTreeMap<Vec<u8>, OracleNode>),
    File(Vec<u8>),
    Symlink(Vec<u8>),
}

#[test]
fn model_check_random_operations_against_posix_oracle() {
    let dir = CleanupDir(tmp_dir("model_check"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let seed_id = fetcher.insert(b"seed-data-0123456789".to_vec());

    let mut init_m = Manifest::default();
    init_m.entries.insert(
        b"seed".to_vec(),
        ManifestEntry::File {
            blob: seed_id,
            executable: false,
        },
    );
    let core = FsCore::new(Arc::clone(&cas), fetcher, 501, 20);
    let vid = core.project_view(b"work", &init_m, true).unwrap();
    let (work_ino, _) = core.lookup(core.root_ino(), b"work").unwrap();

    let mut oracle = BTreeMap::<Vec<u8>, OracleNode>::new();
    oracle.insert(b"seed".to_vec(), OracleNode::File(b"seed-data-0123456789".to_vec()));

    let names: Vec<Vec<u8>> = (0..12).map(|i| format!("n{i}").into_bytes()).collect();
    let mut rng = Lcg(0xDEAD_BEEF_CAFE_BABEu64);

    for step in 0..1500 {
        let op = rng.range(9);
        let name = &names[rng.range(names.len())];

        match op {
            0 => {
                // create guarded
                let res = core.create(work_ino, name, 0o644, CreateMode::Guarded);
                if oracle.contains_key(name) {
                    assert_eq!(res.unwrap_err(), FsError::AlreadyExists, "step {step}");
                } else {
                    res.unwrap();
                    oracle.insert(name.clone(), OracleNode::File(Vec::new()));
                }
            }
            1 => {
                // mkdir
                let res = core.mkdir(work_ino, name, 0o755);
                if oracle.contains_key(name) {
                    assert_eq!(res.unwrap_err(), FsError::AlreadyExists, "step {step}");
                } else {
                    res.unwrap();
                    oracle.insert(name.clone(), OracleNode::Dir(BTreeMap::new()));
                }
            }
            2 => {
                // symlink
                let target = format!("tgt_{step}").into_bytes();
                let res = core.symlink(work_ino, name, &target);
                if oracle.contains_key(name) {
                    assert_eq!(res.unwrap_err(), FsError::AlreadyExists, "step {step}");
                } else {
                    res.unwrap();
                    oracle.insert(name.clone(), OracleNode::Symlink(target));
                }
            }
            3 => {
                // write
                if let Some(OracleNode::File(buf)) = oracle.get_mut(name) {
                    let (ino, _) = core.lookup(work_ino, name).unwrap();
                    let off = rng.range(128);
                    let len = rng.range(32) + 1;
                    let data: Vec<u8> = (0..len).map(|_| (rng.next() % 95 + 32) as u8).collect();
                    core.write(ino, off as u64, &data).unwrap();
                    if buf.len() < off + len {
                        buf.resize(off + len, 0);
                    }
                    buf[off..off + len].copy_from_slice(&data);
                }
            }
            4 => {
                // truncate
                if let Some(OracleNode::File(buf)) = oracle.get_mut(name) {
                    let (ino, _) = core.lookup(work_ino, name).unwrap();
                    let new_len = if rng.range(3) == 0 { 0 } else { rng.range(96) };
                    core.setattr(
                        ino,
                        SetAttr {
                            size: Some(new_len as u64),
                            ..Default::default()
                        },
                    )
                    .unwrap();
                    buf.resize(new_len, 0);
                }
            }
            5 => {
                // read & verify exact bytes against oracle
                match oracle.get(name) {
                    Some(OracleNode::File(expected)) => {
                        let (ino, attr) = core.lookup(work_ino, name).unwrap();
                        assert_eq!(attr.ftype, FileType::Reg);
                        assert_eq!(attr.size, expected.len() as u64, "step {step}");
                        let (got, eof, _) = core.read(ino, 0, expected.len() + 16).unwrap();
                        assert_eq!(&got, expected, "step {step}");
                        assert!(eof);
                    }
                    Some(OracleNode::Symlink(expected)) => {
                        let (ino, attr) = core.lookup(work_ino, name).unwrap();
                        assert_eq!(attr.ftype, FileType::Symlink);
                        assert_eq!(&core.readlink(ino).unwrap(), expected, "step {step}");
                    }
                    Some(OracleNode::Dir(_)) => {
                        let (_, attr) = core.lookup(work_ino, name).unwrap();
                        assert_eq!(attr.ftype, FileType::Dir);
                    }
                    None => {
                        assert_eq!(core.lookup(work_ino, name).unwrap_err(), FsError::NotFound);
                    }
                }
            }
            6 => {
                // remove
                let res = core.remove(work_ino, name);
                match oracle.get(name) {
                    Some(OracleNode::File(_)) | Some(OracleNode::Symlink(_)) => {
                        res.unwrap();
                        oracle.remove(name);
                    }
                    Some(OracleNode::Dir(_)) => {
                        assert_eq!(res.unwrap_err(), FsError::IsDir, "step {step}");
                    }
                    None => {
                        assert_eq!(res.unwrap_err(), FsError::NotFound, "step {step}");
                    }
                }
            }
            7 => {
                // rmdir
                let res = core.rmdir(work_ino, name);
                match oracle.get(name) {
                    Some(OracleNode::Dir(children)) if children.is_empty() => {
                        res.unwrap();
                        oracle.remove(name);
                    }
                    Some(OracleNode::Dir(_)) => {
                        assert_eq!(res.unwrap_err(), FsError::NotEmpty, "step {step}");
                    }
                    Some(_) => {
                        assert_eq!(res.unwrap_err(), FsError::NotDir, "step {step}");
                    }
                    None => {
                        assert_eq!(res.unwrap_err(), FsError::NotFound, "step {step}");
                    }
                }
            }
            8 => {
                // rename within work_ino
                let dst = &names[rng.range(names.len())];
                let res = core.rename(work_ino, name, work_ino, dst);
                if !oracle.contains_key(name) {
                    assert_eq!(res.unwrap_err(), FsError::NotFound, "step {step}");
                } else if name == dst {
                    res.unwrap();
                } else {
                    let src_is_dir = matches!(oracle.get(name), Some(OracleNode::Dir(_)));
                    let dst_state = oracle.get(dst).map(|n| match n {
                        OracleNode::Dir(c) => (true, c.is_empty()),
                        _ => (false, true),
                    });
                    match dst_state {
                        Some((true, _)) if !src_is_dir => {
                            assert_eq!(res.unwrap_err(), FsError::IsDir, "step {step}");
                        }
                        Some((false, _)) if src_is_dir => {
                            assert_eq!(res.unwrap_err(), FsError::NotDir, "step {step}");
                        }
                        Some((true, false)) => {
                            assert_eq!(res.unwrap_err(), FsError::NotEmpty, "step {step}");
                        }
                        _ => {
                            res.unwrap();
                            let v = oracle.remove(name).unwrap();
                            oracle.insert(dst.clone(), v);
                        }
                    }
                }
            }
            _ => unreachable!(),
        }

        // Check structural invariants on EVERY step.
        core.check_invariants()
            .unwrap_or_else(|e| panic!("invariant violated at step {step}: {e}"));
    }

    // Freeze, harvest, and verify harvested manifest matches oracle 100%!
    core.freeze_view(vid).unwrap();
    let harvested = core.harvest_view(vid, HarvestScope::All).unwrap();
    assert_eq!(harvested.entries.len(), oracle.len());
    for (k, v) in &oracle {
        let got = harvested.entries.get(k).expect("missing harvested entry");
        match v {
            OracleNode::File(bytes) => {
                assert_eq!(
                    got,
                    &ManifestEntry::File {
                        blob: BlobId::from_bytes(bytes),
                        executable: false
                    }
                );
            }
            OracleNode::Symlink(tgt) => {
                assert_eq!(got, &ManifestEntry::Symlink { target: tgt.clone() });
            }
            OracleNode::Dir(_) => {
                assert_eq!(got, &ManifestEntry::Dir);
            }
        }
    }
    // Verify we can re-project the harvested manifest cleanly into a fresh view!
    let vid2 = core.project_view(b"reproj", &harvested, false).unwrap();
    let (rdir, _) = core.lookup(core.root_ino(), b"reproj").unwrap();
    for (k, v) in &oracle {
        let (ino, _) = core.lookup(rdir, k).unwrap();
        if let OracleNode::File(bytes) = v {
            let (got, _, _) = core.read(ino, 0, bytes.len() + 16).unwrap();
            assert_eq!(&got, bytes);
        }
    }
    core.drop_view(vid).unwrap();
    core.drop_view(vid2).unwrap();
    core.check_invariants().unwrap();
}

#[test]
fn l1_cas_put_reader_streams_accurately() {
    let dir = CleanupDir(tmp_dir("cas_reader"));
    let cas = CasStore::open(&dir.0).unwrap();
    let data = vec![0x5Au8; 131_072 + 17];
    let id = cas.put_reader(&mut Cursor::new(&data)).unwrap();
    assert_eq!(id, BlobId::from_bytes(&data));
    assert_eq!(
        cas.read_slice(id, 100, 64, &NoopFetcher).unwrap(),
        vec![0x5Au8; 64]
    );
}

#[test]
fn neg_tracker_fifo_never_drops_fresh_enoent() {
    let dir = CleanupDir(tmp_dir("neg_fifo"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20).with_neg_cap(4);
    let vid = core.project_view(b"v", &Manifest::default(), true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    // Saturate past cap=4 (simulating >262k ENOENT probes across worktrees).
    for i in 0..10 {
        let name = format!("probe_{i}");
        assert_eq!(core.lookup(vdir, name.as_bytes()).unwrap_err(), FsError::NotFound);
    }
    let snap = core.telemetry_snapshot();
    assert_eq!(snap.neg_entries_tracked, 4);
    assert_eq!(snap.neg_entries_cap, 4);
    assert_eq!(snap.neg_entries_evicted, 6);

    // Most recent probe ("probe_9") MUST still be tracked and flagged for XNU neg-bust on stage!
    let blob = cas.put_bytes(b"no_ar_payload").unwrap();
    let out = core.stage_file_tracked(vid, b"probe_9", blob, true).unwrap();
    assert_eq!(out.neg_hit_rel_paths, vec![b"probe_9".to_vec()]);

    // Batched stat_paths sees the staged file with its BlobId.
    let stats = core.stat_paths(vid, &[b"probe_9", b"missing"]).unwrap();
    assert!(matches!(stats[0], Some(devfs::tcb::core::PathStat::File { blob: Some(b), .. }) if b == blob));
    assert!(stats[1].is_none());
}

#[test]
fn rpc_guard_raii_never_leaks_on_cancel() {
    use devfs::metrics::ProxyMetrics;
    use std::sync::atomic::Ordering;

    let m = Arc::new(ProxyMetrics::new());
    let cancel_flag = {
        let guard = m.start_rpc(2);
        assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 1);
        let flag = guard.cancelled_flag();
        assert!(!flag.load(Ordering::Relaxed));
        flag
        // guard dropped without finish() -> simulates cancelled gRPC future!
    };
    assert!(cancel_flag.load(Ordering::Relaxed));
    assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 0);
    assert_eq!(m.ros_cancelled.load(Ordering::Relaxed), 1);

    let guard_ok = m.start_rpc(2);
    assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 1);
    guard_ok.finish(None);
    assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 0);
    assert_eq!(m.ros_cancelled.load(Ordering::Relaxed), 1);
}

#[test]
fn unlink_rmdir_rename_and_replace_trigger_neg_bust_and_monotonic_bust_seq() {
    let dir = CleanupDir(tmp_dir("neg_unlink_seq"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.project_view(b"v", &Manifest::default(), true).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    // 1. Create + unlink via VFS -> subsequent StageArtifacts MUST flag path for XNU bust.
    core.create(vdir, b"old.repo_mapping", 0o644, CreateMode::Guarded).unwrap();
    core.remove(vdir, b"old.repo_mapping").unwrap();
    let blob1 = cas.put_bytes(b"v1").unwrap();
    let out1 = core.stage_file_tracked(vid, b"old.repo_mapping", blob1, false).unwrap();
    assert_eq!(out1.neg_hit_rel_paths, vec![b"old.repo_mapping".to_vec()]);
    assert_eq!(out1.assigned_bust_seq, Some(1));
    assert_eq!(out1.observed_bust_seq, 1);

    // 2. Replacing an existing staged file MUST also flag path & advance bust_seq.
    let blob2 = cas.put_bytes(b"v2").unwrap();
    let out2 = core.stage_file_tracked(vid, b"old.repo_mapping", blob2, false).unwrap();
    assert_eq!(out2.neg_hit_rel_paths, vec![b"old.repo_mapping".to_vec()]);
    assert!(out2.replaced_ino.is_some());
    assert_eq!(out2.assigned_bust_seq, Some(2));
    assert_eq!(out2.observed_bust_seq, 2);

    // 3. Parallel stage without its own neg-hit still observes bust_seq == 2 so proxy waits!
    let out3 = core.stage_file_tracked(vid, b"fresh.rlib", blob2, false).unwrap();
    assert!(out3.neg_hit_rel_paths.is_empty());
    assert_eq!(out3.assigned_bust_seq, None);
    assert_eq!(out3.observed_bust_seq, 2);

    // 4. mkdir + rmdir -> staging under that dir MUST flag the dir for XNU bust.
    core.mkdir(vdir, b"sub", 0o755).unwrap();
    core.rmdir(vdir, b"sub").unwrap();
    let out4 = core.stage_file_tracked(vid, b"sub/a.o", blob1, false).unwrap();
    assert_eq!(out4.neg_hit_rel_paths, vec![b"sub".to_vec()]);
    assert_eq!(out4.assigned_bust_seq, Some(3));

    // 5. rename away -> staging at the old source path MUST flag it for XNU bust.
    core.create(vdir, b"src.txt", 0o644, CreateMode::Guarded).unwrap();
    core.rename(vdir, b"src.txt", vdir, b"dst.txt").unwrap();
    let out5 = core.stage_file_tracked(vid, b"src.txt", blob1, false).unwrap();
    assert_eq!(out5.neg_hit_rel_paths, vec![b"src.txt".to_vec()]);
    assert_eq!(out5.assigned_bust_seq, Some(4));
}

#[test]
fn bust_barrier_linearizes_out_of_order_completions() {
    use devfs::ros::BustBarrier;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let barrier = Arc::new(BustBarrier::new());
        let b2 = Arc::clone(&barrier);
        let waiter = tokio::spawn(async move {
            b2.wait_until(99, 2).await;
        });
        // Completing seq 2 before seq 1 must NOT release waiter waiting on 2!
        barrier.complete_all(99, &[2]);
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "waiter released before contiguous seq 1 completed");
        // Completing seq 1 advances contiguous_done to 2 and wakes waiter immediately!
        barrier.complete_all(99, &[1]);
        tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap().unwrap();
    });
}
