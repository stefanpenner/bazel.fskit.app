//! Mechanical Verifier for bazelfs TCB (CAS Integrity, Concurrency Races, Namespace Rules,
//! 1,500-Step POSIX Model Checker, FIFO NegTracker, Causal BustTracker, RAII RpcGuard).

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bazelfs::tcb::cas::{BlobId, CasStore, Fetcher, NoopFetcher};
use bazelfs::tcb::core::{FileType, FsCore, FsError, PathStat, SetAttr, TimeSpec};

fn tmp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "bazelfs_verify_{tag}_{}_{nanos}_{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

struct CleanupDir(PathBuf);
impl Drop for CleanupDir {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}

struct MapFetcher {
    blobs: Mutex<HashMap<BlobId, Vec<u8>>>,
    fetches: AtomicUsize,
    delay: Duration,
    corrupt_once: Mutex<Option<Vec<u8>>>,
}
impl MapFetcher {
    fn new(delay: Duration) -> Self {
        Self { blobs: Mutex::new(HashMap::new()), fetches: AtomicUsize::new(0), delay, corrupt_once: Mutex::new(None) }
    }
    fn insert(&self, data: Vec<u8>) -> BlobId {
        let id = BlobId::from_bytes(&data);
        self.blobs.lock().unwrap().insert(id, data);
        id
    }
    fn fetch_count(&self) -> usize { self.fetches.load(Ordering::SeqCst) }
}
impl Fetcher for MapFetcher {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() { thread::sleep(self.delay); }
        if let Some(bad) = self.corrupt_once.lock().unwrap().take() { return Ok(bad); }
        self.blobs.lock().unwrap().get(&blob).cloned().ok_or(FsError::NotFound)
    }
}

// ============================================================================
// L1: CAS Integrity, Size/Digest Coupling, Recovery, Sparse Files
// ============================================================================

#[test]
fn l1_b32_digest_size_mismatch_and_corrupt_fetcher_rejected() {
    let dir = CleanupDir(tmp_dir("l1_b32"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let real = b"abc".to_vec();
    let real_id = BlobId::from_bytes(&real);

    let forged = BlobId { sha256: real_id.sha256, size: 4096 };
    assert_eq!(cas.put_verified(forged, &real).unwrap_err(), FsError::IntegrityMismatch);

    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    fetcher.insert(real.clone());
    *fetcher.corrupt_once.lock().unwrap() = Some(b"xyz".to_vec());

    assert_eq!(cas.read_slice(real_id, 0, 10, fetcher.as_ref()).unwrap_err(), FsError::IntegrityMismatch);
    assert!(!cas.contains_verified(real_id).unwrap());

    assert_eq!(cas.read_slice(real_id, 0, 10, fetcher.as_ref()).unwrap(), real);
    assert!(cas.contains_verified(real_id).unwrap());
}

#[test]
fn l1_b34_corrupted_on_disk_cas_blob_detected_on_recovery() {
    let dir = CleanupDir(tmp_dir("l1_b34"));
    let data = b"hello verified world".to_vec();
    let id = {
        let cas = CasStore::open(&dir.0).unwrap();
        let id = cas.put_bytes(&data).unwrap();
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
    let cas2 = CasStore::open(&dir.0).unwrap();
    assert!(!cas2.contains_verified(id).unwrap());
    let fetcher = MapFetcher::new(Duration::ZERO);
    fetcher.insert(data.clone());
    assert_eq!(cas2.read_slice(id, 0, 100, &fetcher).unwrap(), data);
    assert!(cas2.contains_verified(id).unwrap());
}

#[test]
fn l1_b35_concurrent_cas_publish_no_collision_or_corruption() {
    let dir = CleanupDir(tmp_dir("l1_b35"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let payload: Vec<u8> = (0..65536).map(|i| (i % 251) as u8).collect();
    let id = BlobId::from_bytes(&payload);
    let barrier = Arc::new(Barrier::new(16));
    let handles: Vec<_> = (0..16).map(|_| {
        let (cas, payload, barrier) = (Arc::clone(&cas), payload.clone(), Arc::clone(&barrier));
        thread::spawn(move || {
            barrier.wait();
            cas.put_verified(id, &payload).unwrap();
            assert_eq!(cas.read_slice(id, 0, payload.len(), &NoopFetcher).unwrap(), payload);
        })
    }).collect();
    for h in handles { h.join().unwrap(); }
}

#[test]
fn l1_b36_sparse_write_reads_zero_filled_hole_and_spills_to_disk() {
    let dir = CleanupDir(tmp_dir("l1_b36"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (fino, _) = core.create(vdir, b"sparse.bin", 0o644).unwrap();

    // >256 KiB write spills to APFS Backing with 1 MiB zero hole.
    let off = 1024 * 1024;
    let (written, attr) = core.write(fino, off, b"X").unwrap();
    assert_eq!(written, 1);
    assert_eq!(attr.size, off + 1);
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 1);

    let (got, eof, _) = core.read(fino, off - 4, 8).unwrap();
    assert!(eof);
    assert_eq!(got, b"\0\0\0\0X");
    core.drop_view(vid).unwrap();
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 0);
    core.check_invariants().unwrap();
}

#[test]
fn l1_cas_put_reader_streams_accurately() {
    let dir = CleanupDir(tmp_dir("cas_reader"));
    let cas = CasStore::open(&dir.0).unwrap();
    let data = vec![0x5Au8; 131_072 + 17];
    let id = cas.put_reader(&mut Cursor::new(&data)).unwrap();
    assert_eq!(id, BlobId::from_bytes(&data));
    assert_eq!(cas.read_slice(id, 100, 64, &NoopFetcher).unwrap(), vec![0x5Au8; 64]);
}

// ============================================================================
// L3: Concurrency Races (B01, B02, B03, B04, B08, B37)
// ============================================================================

#[test]
fn l3_b01_slow_fetch_never_resurrects_truncate_zero() {
    let dir = CleanupDir(tmp_dir("l3_b01"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::from_millis(80)));
    let id = fetcher.insert(vec![b'A'; 4096]);

    let core = Arc::new(FsCore::new(cas, fetcher.clone(), 501, 20));
    let vid = core.create_view(b"v").unwrap();
    let fino = core.stage_file_tracked(vid, b"f", id, false).unwrap().ino;

    let c1 = Arc::clone(&core);
    let t1 = thread::spawn(move || c1.read(fino, 0, 4096));
    thread::sleep(Duration::from_millis(15));

    let attr = core.setattr(fino, SetAttr { size: Some(0), ..Default::default() }).unwrap();
    assert_eq!(attr.size, 0);
    let _ = t1.join().unwrap();

    assert_eq!(core.getattr(fino).unwrap().size, 0);
    assert!(core.read(fino, 0, 64).unwrap().0.is_empty());
    core.check_invariants().unwrap();
}

#[test]
fn l3_truncate_zero_on_immutable_performs_zero_fetches() {
    let dir = CleanupDir(tmp_dir("l3_trunc0"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let id = fetcher.insert(vec![b'Z'; 8192]);

    let core = FsCore::new(cas, fetcher.clone(), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let fino = core.stage_file_tracked(vid, b"big.o", id, false).unwrap().ino;

    let attr = core.setattr(fino, SetAttr { size: Some(0), ..Default::default() }).unwrap();
    assert_eq!(attr.size, 0);
    assert_eq!(fetcher.fetch_count(), 0, "truncate(0) must NOT fetch upstream blob!");
    core.write(fino, 0, b"new").unwrap();
    assert_eq!(core.read(fino, 0, 16).unwrap().0, b"new");
    core.check_invariants().unwrap();
}

#[test]
fn l3_b02_concurrent_first_writes_never_lose_updates() {
    let dir = CleanupDir(tmp_dir("l3_b02"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::from_millis(30)));
    let id = fetcher.insert(vec![0u8; 64]);

    let core = Arc::new(FsCore::new(cas, fetcher.clone(), 501, 20));
    let vid = core.create_view(b"v").unwrap();
    let fino = core.stage_file_tracked(vid, b"shared", id, false).unwrap().ino;

    let barrier = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0u8..8).map(|i| {
        let (core, barrier) = (Arc::clone(&core), Arc::clone(&barrier));
        thread::spawn(move || {
            barrier.wait();
            core.write(fino, (i as u64) * 8, &[i + 1; 8]).unwrap();
        })
    }).collect();
    for h in handles { h.join().unwrap(); }

    let (got, _, _) = core.read(fino, 0, 64).unwrap();
    for i in 0u8..8 {
        assert_eq!(&got[(i as usize) * 8..(i as usize + 1) * 8], &[i + 1; 8], "lost write at slot {i}");
    }
    assert_eq!(fetcher.fetch_count(), 1, "CoW must fetch immutable blob at most once");
    core.check_invariants().unwrap();
}

#[test]
fn l3_b03_b04_unlink_and_rename_during_slow_fetch_preserve_replacements() {
    let dir = CleanupDir(tmp_dir("l3_b03_b04"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::from_millis(60)));
    let id1 = fetcher.insert(b"OLD_ONE".to_vec());
    let id2 = fetcher.insert(b"OLD_TWO".to_vec());

    let core = Arc::new(FsCore::new(cas, fetcher, 501, 20));
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let x_ino = core.stage_file_tracked(vid, b"x", id1, false).unwrap().ino;
    let r_ino = core.stage_file_tracked(vid, b"r", id2, false).unwrap().ino;

    let c1 = Arc::clone(&core);
    let tx = thread::spawn(move || c1.read(x_ino, 0, 64));
    let c2 = Arc::clone(&core);
    let tr = thread::spawn(move || c2.read(r_ino, 0, 64));
    thread::sleep(Duration::from_millis(15));

    core.remove(vdir, b"x").unwrap();
    let (new_x, _) = core.create(vdir, b"x", 0o644).unwrap();
    core.write(new_x, 0, b"NEW_X").unwrap();

    core.rename(vdir, b"r", vdir, b"y").unwrap();
    let (new_r, _) = core.create(vdir, b"r", 0o644).unwrap();
    core.write(new_r, 0, b"NEW_R").unwrap();

    let _ = tx.join().unwrap();
    assert_eq!(tr.join().unwrap().unwrap().0, b"OLD_TWO");

    assert_eq!(core.read(new_x, 0, 64).unwrap().0, b"NEW_X");
    assert_eq!(core.read(new_r, 0, 64).unwrap().0, b"NEW_R");
    let (y_ino, _) = core.lookup(vdir, b"y").unwrap();
    assert_eq!(core.read(y_ino, 0, 64).unwrap().0, b"OLD_TWO");
    core.check_invariants().unwrap();
}

#[test]
fn l3_b08_drop_view_reclaims_dirty_backings() {
    let dir = CleanupDir(tmp_dir("l3_b08"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);

    let vid = core.create_view(b"v2").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v2").unwrap();
    let (d_ino, _) = core.create(vdir, b"dirty.bin", 0o644).unwrap();
    // Write >1 MiB (INLINE_DIRTY_LIMIT) to force APFS dirty spill file.
    core.write(d_ino, 0, &vec![0xAB; 1024 * 1024 + 4096]).unwrap();
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 1);

    core.drop_view(vid).unwrap();
    assert_eq!(core.getattr(d_ino).unwrap_err(), FsError::Stale);
    assert_eq!(core.lookup(core.root_ino(), b"v2").unwrap_err(), FsError::NotFound);
    assert!(fs::read_dir(cas.dirty_dir()).unwrap().next().is_none(), "dirty backing leaked!");
    core.check_invariants().unwrap();
}

#[test]
fn l3_b37_many_dirty_files_do_not_hold_open_fds() {
    let dir = CleanupDir(tmp_dir("l3_b37"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    let count_fds = || fs::read_dir("/dev/fd").map(|rd| rd.count()).unwrap_or(0);
    let baseline_fds = count_fds();

    for i in 0..400 {
        let name = format!("f_{i}.o");
        let (ino, _) = core.create(vdir, name.as_bytes(), 0o644).unwrap();
        core.write(ino, 0, format!("payload-{i}").as_bytes()).unwrap();
    }
    assert!(count_fds() < baseline_fds + 32, "FD leak detected!");
    core.drop_view(vid).unwrap();
    core.check_invariants().unwrap();
}

// ============================================================================
// L2: Namespace Rules, Cross-View Isolation, Cycle Prevention, B20 Cookies
// ============================================================================

#[test]
fn l2_b25_b26_b28_namespace_isolation_and_permissions() {
    let dir = CleanupDir(tmp_dir("l2_rules"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);

    let v1 = core.create_view(b"v1").unwrap();
    let v2 = core.create_view(b"v2").unwrap();
    let (d1, _) = core.lookup(core.root_ino(), b"v1").unwrap();
    let (d2, _) = core.lookup(core.root_ino(), b"v2").unwrap();
    core.mkdir(d1, b"empty_dir", 0o755).unwrap();

    // B25: Cross-view rename MUST fail with CrossDevice.
    assert_eq!(core.rename(d1, b"empty_dir", d2, b"stolen").unwrap_err(), FsError::CrossDevice);

    // B26: Cycle rename a -> a/b/x MUST fail with InvalidInput.
    let (a_ino, _) = core.mkdir(d2, b"a", 0o755).unwrap();
    let (b_ino, _) = core.mkdir(a_ino, b"b", 0o755).unwrap();
    assert_eq!(core.rename(d2, b"a", b_ino, b"cycle").unwrap_err(), FsError::InvalidInput);

    // B28: Directory write permission enforced.
    let (priv_dir, _) = core.mkdir(d2, b"priv", 0o500).unwrap();
    assert_eq!(core.create(priv_dir, b"x", 0o644).unwrap_err(), FsError::PermissionDenied);

    // B16: Preserve client-requested mtimes accurately.
    let (tf, _) = core.create(d1, b"f", 0o644).unwrap();
    let want_t = TimeSpec { sec: 1_700_000_000, nsec: 123_456_789 };
    assert_eq!(core.setattr(tf, SetAttr { mtime: Some(want_t), ..Default::default() }).unwrap().mtime, want_t);

    core.drop_view(v1).unwrap();
    core.drop_view(v2).unwrap();
    core.check_invariants().unwrap();
}

#[test]
fn l2_b20_readdir_cookies_never_skip_entries_during_concurrent_deletion() {
    let dir = CleanupDir(tmp_dir("l2_b20"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);
    core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    for i in 0..25 {
        core.create(vdir, format!("f_{i:02}").as_bytes(), 0o644).unwrap();
    }
    let (mut cookie, mut deleted) = (0u64, 0usize);
    loop {
        let (entries, eof, _) = core.readdir(vdir, cookie, 1).unwrap();
        for e in &entries {
            assert_eq!(e.attr.ino, e.ino);
            core.remove(vdir, &e.name).unwrap();
            deleted += 1;
            cookie = e.cookie;
        }
        if eof || entries.is_empty() { break; }
    }
    assert_eq!(deleted, 25, "readdir skipped entries during deletion (B20)!");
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
    fn range(&mut self, n: usize) -> usize { (self.next() as usize) % n }
}

#[derive(Clone)]
enum OracleNode { Dir, File(Vec<u8>), Symlink(Vec<u8>) }

#[test]
fn model_check_random_operations_against_posix_oracle() {
    let dir = CleanupDir(tmp_dir("model_check"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let seed_id = fetcher.insert(b"seed-data-0123456789".to_vec());

    let core = FsCore::new(Arc::clone(&cas), fetcher, 501, 20);
    let vid = core.create_view(b"work").unwrap();
    core.stage_file_tracked(vid, b"seed", seed_id, false).unwrap();
    let (work_ino, _) = core.lookup(core.root_ino(), b"work").unwrap();

    let mut oracle = BTreeMap::<Vec<u8>, OracleNode>::new();
    oracle.insert(b"seed".to_vec(), OracleNode::File(b"seed-data-0123456789".to_vec()));

    let names: Vec<Vec<u8>> = (0..12).map(|i| format!("n{i}").into_bytes()).collect();
    let mut rng = Lcg(0xDEAD_BEEF_CAFE_BABEu64);

    for step in 0..1500 {
        let op = rng.range(8);
        let name = &names[rng.range(names.len())];
        match op {
            0 => {
                let res = core.create(work_ino, name, 0o644);
                if oracle.contains_key(name) { assert_eq!(res.unwrap_err(), FsError::AlreadyExists); }
                else { res.unwrap(); oracle.insert(name.clone(), OracleNode::File(Vec::new())); }
            }
            1 => {
                let res = core.mkdir(work_ino, name, 0o755);
                if oracle.contains_key(name) { assert_eq!(res.unwrap_err(), FsError::AlreadyExists); }
                else { res.unwrap(); oracle.insert(name.clone(), OracleNode::Dir); }
            }
            2 => {
                let tgt = format!("tgt_{step}").into_bytes();
                let res = core.symlink(work_ino, name, &tgt);
                if oracle.contains_key(name) { assert_eq!(res.unwrap_err(), FsError::AlreadyExists); }
                else { res.unwrap(); oracle.insert(name.clone(), OracleNode::Symlink(tgt)); }
            }
            3 => {
                if let Some(node) = oracle.get_mut(name) {
                    let (ino, _) = core.lookup(work_ino, name).unwrap();
                    let off = rng.range(64);
                    let data: Vec<u8> = (0..rng.range(24)).map(|k| ((step + k) & 0xff) as u8).collect();
                    let res = core.write(ino, off as u64, &data);
                    match node {
                        OracleNode::File(buf) => {
                            res.unwrap();
                            if buf.len() < off + data.len() { buf.resize(off + data.len(), 0); }
                            buf[off..off + data.len()].copy_from_slice(&data);
                        }
                        _ => assert!(res.is_err()),
                    }
                }
            }
            4 => {
                if let Some(node) = oracle.get_mut(name) {
                    let (ino, _) = core.lookup(work_ino, name).unwrap();
                    let new_sz = rng.range(80);
                    let res = core.setattr(ino, SetAttr { size: Some(new_sz as u64), ..Default::default() });
                    match node {
                        OracleNode::File(buf) => { res.unwrap(); buf.resize(new_sz, 0); }
                        _ => assert!(res.is_err()),
                    }
                }
            }
            5 => {
                let res = core.remove(work_ino, name);
                match oracle.get(name) {
                    None => assert_eq!(res.unwrap_err(), FsError::NotFound),
                    Some(OracleNode::Dir) => assert_eq!(res.unwrap_err(), FsError::IsDir),
                    Some(_) => { res.unwrap(); oracle.remove(name); }
                }
            }
            6 => {
                let res = core.rmdir(work_ino, name);
                match oracle.get(name) {
                    None => assert_eq!(res.unwrap_err(), FsError::NotFound),
                    Some(OracleNode::Dir) => { res.unwrap(); oracle.remove(name); }
                    Some(_) => assert_eq!(res.unwrap_err(), FsError::NotDir),
                }
            }
            7 => {
                let dst = &names[rng.range(names.len())];
                let res = core.rename(work_ino, name, work_ino, dst);
                if !oracle.contains_key(name) {
                    assert_eq!(res.unwrap_err(), FsError::NotFound);
                } else if name == dst {
                    res.unwrap();
                } else {
                    let src_is_dir = matches!(oracle.get(name), Some(OracleNode::Dir));
                    match oracle.get(dst) {
                        Some(OracleNode::Dir) if !src_is_dir => assert_eq!(res.unwrap_err(), FsError::IsDir),
                        Some(OracleNode::File(_) | OracleNode::Symlink(_)) if src_is_dir => assert_eq!(res.unwrap_err(), FsError::NotDir),
                        _ => { res.unwrap(); let v = oracle.remove(name).unwrap(); oracle.insert(dst.clone(), v); }
                    }
                }
            }
            _ => unreachable!(),
        }
        core.check_invariants().unwrap_or_else(|e| panic!("invariant violated at step {step}: {e}"));
    }

    // Verify 100% byte-for-byte match against POSIX oracle!
    let (entries, eof, _) = core.readdir(work_ino, 0, 100).unwrap();
    assert!(eof && entries.len() == oracle.len());
    for (k, v) in &oracle {
        let (ino, attr) = core.lookup(work_ino, k).unwrap();
        match v {
            OracleNode::File(bytes) => {
                assert_eq!(attr.ftype, FileType::Reg);
                assert_eq!(core.read(ino, 0, bytes.len() + 16).unwrap().0, *bytes);
            }
            OracleNode::Symlink(tgt) => {
                assert_eq!(attr.ftype, FileType::Symlink);
                assert_eq!(core.readlink(ino).unwrap(), *tgt);
            }
            OracleNode::Dir => assert_eq!(attr.ftype, FileType::Dir),
        }
    }
    core.drop_view(vid).unwrap();
    core.check_invariants().unwrap();
}

// ============================================================================
// Production Regressions: FIFO NegTracker, Causal BustTracker, RAII RpcGuard
// ============================================================================

#[test]
fn neg_tracker_fifo_never_drops_fresh_enoent() {
    let dir = CleanupDir(tmp_dir("neg_fifo"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20).with_neg_cap(4);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    for i in 0..10 {
        assert_eq!(core.lookup(vdir, format!("probe_{i}").as_bytes()).unwrap_err(), FsError::NotFound);
    }
    let snap = core.telemetry_snapshot();
    assert_eq!((snap.neg_entries_tracked, snap.neg_entries_cap, snap.neg_entries_evicted), (4, 4, 6));

    let blob = cas.put_bytes(b"no_ar_payload").unwrap();
    let out = core.stage_file_tracked(vid, b"probe_9", blob, true).unwrap();
    assert_eq!(out.neg_hits.len(), 1);
    assert_eq!(out.neg_hits[0].rel_path, b"probe_9");

    let stats = core.stat_paths(vid, &[b"probe_9", b"missing"]).unwrap();
    assert!(matches!(stats[0], Some(PathStat::File { blob: Some(b), .. }) if b == blob));
    assert!(stats[1].is_none());
}

#[test]
fn causal_bust_deps_linearize_shared_ancestors_without_global_hol() {
    let dir = CleanupDir(tmp_dir("causal_bust"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let b1 = cas.put_bytes(b"v1").unwrap();
    let b2 = cas.put_bytes(b"v2").unwrap();

    // 1. Unlink -> stage flags path & assigns seq=1.
    core.create(vdir, b"old.txt", 0o644).unwrap();
    core.remove(vdir, b"old.txt").unwrap();
    let out1 = core.stage_file_tracked(vid, b"old.txt", b1, false).unwrap();
    assert_eq!(out1.neg_hits.len(), 1);
    assert_eq!((out1.neg_hits[0].seq, out1.neg_hits[0].rel_path.as_slice()), (1, b"old.txt".as_slice()));
    assert!(out1.neg_hits[0].dep_seqs.is_empty());
    assert!(out1.wait_seqs.is_empty());

    // 2. Replace old.txt -> causally depends on seq=1 and assigns seq=2.
    let out2 = core.stage_file_tracked(vid, b"old.txt", b2, false).unwrap();
    assert_eq!(out2.neg_hits.len(), 1);
    assert_eq!((out2.neg_hits[0].seq, out2.neg_hits[0].rel_path.as_slice()), (2, b"old.txt".as_slice()));
    assert_eq!(out2.neg_hits[0].dep_seqs, vec![1]);
    assert_eq!(out2.wait_seqs, vec![1]);

    // 3. Unrelated path in same/other view has ZERO wait_seqs (no global head-of-line blocking!).
    let out3 = core.stage_file_tracked(vid, b"unrelated.rlib", b2, false).unwrap();
    assert!(out3.neg_hits.is_empty());
    assert!(out3.wait_seqs.is_empty());

    // 4. mkdir + rmdir -> staging sub/a.o assigns seq=3 to dir "sub"; sibling sub/b.o waits ONLY on seq=3!
    core.mkdir(vdir, b"sub", 0o755).unwrap();
    core.rmdir(vdir, b"sub").unwrap();
    let out4 = core.stage_file_tracked(vid, b"sub/a.o", b1, false).unwrap();
    assert_eq!(out4.neg_hits.len(), 1);
    assert_eq!((out4.neg_hits[0].seq, out4.neg_hits[0].rel_path.as_slice()), (3, b"sub/".as_slice()));
    assert!(out4.neg_hits[0].dep_seqs.is_empty());
    let out5 = core.stage_file_tracked(vid, b"sub/b.o", b2, false).unwrap();
    assert!(out5.neg_hits.is_empty());
    assert_eq!(out5.wait_seqs, vec![3]);

    // 5. rename away -> staging at old source flags source path!
    core.create(vdir, b"src.txt", 0o644).unwrap();
    core.rename(vdir, b"src.txt", vdir, b"dst.txt").unwrap();
    let out6 = core.stage_file_tracked(vid, b"src.txt", b1, false).unwrap();
    assert_eq!(out6.neg_hits.len(), 1);
    assert_eq!((out6.neg_hits[0].seq, out6.neg_hits[0].rel_path.as_slice()), (4, b"src.txt".as_slice()));
}

#[test]
fn bust_tracker_releases_independent_seq_without_waiting_on_earlier_seq() {
    use bazelfs::ros::BustTracker;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let tracker = Arc::new(BustTracker::new());
        let t2 = Arc::clone(&tracker);
        let waiter = tokio::spawn(async move { t2.wait_for(99, &[2]).await; });

        // Completing seq 2 releases waiter for [2] IMMEDIATELY even while unrelated seq 1 is still in flight!
        tracker.complete_all(99, &[2]);
        tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap().unwrap();
    });
}

#[test]
fn rpc_guard_raii_never_leaks_on_cancel() {
    use bazelfs::metrics::ProxyMetrics;
    let m = Arc::new(ProxyMetrics::new());
    let cancel_flag = {
        let guard = m.start_rpc(2);
        assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 1);
        guard.cancelled_flag()
    };
    assert!(cancel_flag.load(Ordering::Relaxed));
    assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 0);
    assert_eq!(m.ros_cancelled.load(Ordering::Relaxed), 1);

    let guard_ok = m.start_rpc(2);
    guard_ok.finish(None);
    assert_eq!(m.inflight_ros_rpcs.load(Ordering::Relaxed), 0);
    assert_eq!(m.ros_cancelled.load(Ordering::Relaxed), 1);
}

#[test]
fn l2_b20_readdir_delete_over_300_entries_spanning_256_batches() {
    let dir = CleanupDir(tmp_dir("l2_b20_300"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (tree, _) = core.mkdir(vdir, b"tree", 0o755).unwrap();

    for i in 0..320 {
        core.create(tree, format!("f_{i:04}.rs").as_bytes(), 0o644).unwrap();
    }
    // Setting size on a directory is ignored per FSKit spec (never fails with EISDIR).
    core.setattr(tree, SetAttr { size: Some(0), ..Default::default() }).unwrap();

    let (mut cookie, mut deleted) = (0u64, 0usize);
    loop {
        let (entries, eof, _) = core.readdir(tree, cookie, 64).unwrap();
        for e in &entries {
            core.remove(tree, &e.name).unwrap();
            deleted += 1;
            cookie = e.cookie;
        }
        if eof || entries.is_empty() { break; }
    }
    assert_eq!(deleted, 320);
    core.rmdir(vdir, b"tree").unwrap();
    core.drop_view(vid).unwrap();
    core.check_invariants().unwrap();
}

#[test]
fn l1_cas_lru_gc_evicts_coldest_and_heals_on_reread() {
    let dir = CleanupDir(tmp_dir("cas_lru_gc"));
    let cas = CasStore::open(&dir.0).unwrap().with_max_bytes(1024 * 1024);
    let fetcher = MapFetcher::new(Duration::ZERO);

    let mut ids = Vec::new();
    for i in 0u8..5 {
        let data = vec![i + 1; 64 * 1024];
        let id = fetcher.insert(data.clone());
        cas.put_verified(id, &data).unwrap();
        ids.push(id);
    }
    // Touch blob #0 so it becomes MOST recently used (true LRU must keep #0 and evict #1/#2/#3!).
    assert_eq!(cas.read_slice(ids[0], 0, 16, &NoopFetcher).unwrap(), vec![1u8; 16]);

    // Cap = 200 KiB -> target hysteresis = 85% = 170 KiB (fits 2 of five 64 KiB blobs).
    let (evicted, freed) = cas.gc_to_max_bytes(200 * 1024);
    assert_eq!(evicted, 3, "expected 3 of 5 blobs evicted to reach <=85% of 200 KiB");
    assert_eq!(freed, 3 * 64 * 1024);
    assert!(cas.contains_verified(ids[0]).unwrap(), "recently-read blob #0 must survive LRU GC");
    assert!(!cas.contains_verified(ids[1]).unwrap(), "coldest blob #1 must be evicted");

    // Reading an evicted blob seamlessly re-fetches from upstream and re-verifies SHA-256!
    assert_eq!(cas.read_slice(ids[1], 0, 16, &fetcher).unwrap(), vec![2u8; 16]);
    assert_eq!(fetcher.fetch_count(), 1);
    assert!(cas.contains_verified(ids[1]).unwrap());
}

// ============================================================================
// Adversarial Break Verifiers (C9, C10, C11/C12, C14, C18, C20, C22)
// ============================================================================

#[test]
fn neg_tracker_c9_remove_and_reinsert_preserves_fifo_order() {
    let dir = CleanupDir(tmp_dir("neg_c9"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20).with_neg_cap(2);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let blob = cas.put_bytes(b"payload").unwrap();

    // Insert A, B -> remove A (via create) -> reinsert A (via remove) -> insert C.
    // Correct FIFO must evict oldest live entry B, NOT the freshly reinserted A!
    assert_eq!(core.lookup(vdir, b"A").unwrap_err(), FsError::NotFound);
    assert_eq!(core.lookup(vdir, b"B").unwrap_err(), FsError::NotFound);
    core.create(vdir, b"A", 0o644).unwrap();
    core.remove(vdir, b"A").unwrap();
    assert_eq!(core.lookup(vdir, b"C").unwrap_err(), FsError::NotFound);

    // Staging A MUST hit negative tracker; staging B MUST have been evicted.
    let out_a = core.stage_file_tracked(vid, b"A", blob, false).unwrap();
    assert_eq!(out_a.neg_hits.len(), 1, "C9: reinserted A must NOT be prematurely evicted!");
    let out_b = core.stage_file_tracked(vid, b"B", blob, false).unwrap();
    assert!(out_b.neg_hits.is_empty(), "C9: oldest live entry B should have been evicted!");
}

#[test]
fn neg_tracker_c10_c11_c12_rmdir_and_churn_bounded_latency() {
    use std::time::Instant;

    let dir = CleanupDir(tmp_dir("neg_c10_c12"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let cap = 262_144usize;
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20).with_neg_cap(cap);
    let _vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (d1, _) = core.mkdir(vdir, b"d1", 0o755).unwrap();
    let (d2, _) = core.mkdir(vdir, b"d2", 0o755).unwrap();

    // Populate cap/2 negatives in d1 and cap/2 in d2 (saturating cap).
    for i in 0..(cap / 2) {
        let name = format!("m_{i:06}");
        assert_eq!(core.lookup(d1, name.as_bytes()).unwrap_err(), FsError::NotFound);
        assert_eq!(core.lookup(d2, name.as_bytes()).unwrap_err(), FsError::NotFound);
    }
    assert_eq!(core.telemetry_snapshot().neg_entries_tracked, cap);

    // C10: rmdir of empty d1 with 131k negatives.
    core.rmdir(vdir, b"d1").unwrap();

    // Refill cap, then run 200 empty rmdirs while tracker is at full cap (previously O(200 * cap)!).
    for i in 0..cap {
        let name = format!("fill_{i:06}");
        assert_eq!(core.lookup(d2, name.as_bytes()).unwrap_err(), FsError::NotFound);
    }
    let mut sub_names = Vec::new();
    for i in 0..200 {
        let n = format!("sub_{i:03}");
        core.mkdir(vdir, n.as_bytes(), 0o755).unwrap();
        sub_names.push(n);
    }
    let t_200 = Instant::now();
    for n in &sub_names {
        core.rmdir(vdir, n.as_bytes()).unwrap();
    }
    let d_200 = t_200.elapsed();
    assert!(
        d_200 < Duration::from_millis(15),
        "C10: 200 empty rmdirs at cap={cap} took {d_200:?} (expected <15ms, was O(N))"
    );

    // C11/C12: Wipe all cap entries via rmdir, refill cap, then next inserts must NOT walk stale prefix!
    let (d3, _) = core.mkdir(vdir, b"d3", 0o755).unwrap();
    for i in 0..cap {
        let name = format!("churn_{i:06}");
        assert_eq!(core.lookup(d3, name.as_bytes()).unwrap_err(), FsError::NotFound);
    }
    core.rmdir(vdir, b"d3").unwrap();
    let (d4, _) = core.mkdir(vdir, b"d4", 0o755).unwrap();
    let mut worst = Duration::ZERO;
    for i in 0..(cap + 128) {
        let name = format!("fresh_{i:06}");
        let t0 = Instant::now();
        assert_eq!(core.lookup(d4, name.as_bytes()).unwrap_err(), FsError::NotFound);
        worst = worst.max(t0.elapsed());
    }
    assert!(
        worst < Duration::from_millis(5),
        "C11/C12: worst single ENOENT lookup took {worst:?} (compaction/stale-prefix spike!)"
    );
    core.check_invariants().unwrap();
}

#[test]
fn neg_tracker_c18_rename_onto_tracked_dest_no_spurious_eviction() {
    let dir = CleanupDir(tmp_dir("neg_c18"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20).with_neg_cap(2);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let blob = cas.put_bytes(b"p").unwrap();

    core.create(vdir, b"src", 0o644).unwrap();
    // Live FIFO = [A, dst] (at cap = 2).
    assert_eq!(core.lookup(vdir, b"A").unwrap_err(), FsError::NotFound);
    assert_eq!(core.lookup(vdir, b"dst").unwrap_err(), FsError::NotFound);

    // Rename src -> dst must remove dst BEFORE inserting src so A is NOT evicted!
    core.rename(vdir, b"src", vdir, b"dst").unwrap();
    assert_eq!(core.telemetry_snapshot().neg_entries_tracked, 2);
    let out_a = core.stage_file_tracked(vid, b"A", blob, false).unwrap();
    assert_eq!(out_a.neg_hits.len(), 1, "C18: rename onto tracked dst must NOT evict unrelated A!");
}

#[test]
fn neg_tracker_c20_oversized_lookup_name_rejected_before_neg_insert() {
    let dir = CleanupDir(tmp_dir("neg_c20"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let _vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    let huge = vec![b'x'; 4096];
    assert_eq!(core.lookup(vdir, &huge).unwrap_err(), FsError::NameTooLong);
    assert_eq!(core.telemetry_snapshot().neg_entries_tracked, 0, "C20: invalid oversized lookup must not enter NegTracker");
}

#[test]
fn core_c22_drop_small_view_does_not_scan_large_view() {
    use std::time::Instant;

    let dir = CleanupDir(tmp_dir("core_c22"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let big_vid = core.create_view(b"big").unwrap();
    let (big_dir, _) = core.lookup(core.root_ino(), b"big").unwrap();
    for i in 0..50_000 {
        core.create(big_dir, format!("f_{i:06}").as_bytes(), 0o644).unwrap();
    }
    let small_vid = core.create_view(b"small").unwrap();
    let (small_dir, _) = core.lookup(core.root_ino(), b"small").unwrap();
    for i in 0..10 {
        core.create(small_dir, format!("s_{i}").as_bytes(), 0o644).unwrap();
    }

    let t0 = Instant::now();
    core.drop_view(small_vid).unwrap();
    let dt = t0.elapsed();
    assert!(dt < Duration::from_millis(5), "C22: dropping 10-file view took {dt:?} (scanned 50k-inode view!)");
    assert_eq!(core.telemetry_snapshot().active_views, 1);
    core.drop_view(big_vid).unwrap();
    core.check_invariants().unwrap();
}

// ============================================================================
// Cycle 2 Adversarial Verifiers (C26/D14-D16, C27/D23-D25, D5/D7)
// ============================================================================

#[test]
fn c26_d14_remove_expected_rejects_replaced_inode_and_returns_atomic_attrs() {
    let dir = CleanupDir(tmp_dir("c26_d14"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let b1 = cas.put_bytes(b"first_v1").unwrap();
    let b2 = cas.put_bytes(b"second_v2_longer").unwrap();

    // Lookup sees inode A; ROS replaces "x" with inode B.
    let ino_a = core.stage_file_tracked(vid, b"x", b1, false).unwrap().ino;
    let ino_b = core.stage_file_tracked(vid, b"x", b2, false).unwrap().ino;
    assert_ne!(ino_a, ino_b);

    // D14: Removing stale inode A MUST fail and MUST NOT delete inode B!
    assert_eq!(core.remove_expected(vdir, b"x", Some(ino_a)).unwrap_err(), FsError::Stale);
    let (live_ino, live_attr) = core.lookup(vdir, b"x").unwrap();
    assert_eq!(live_ino, ino_b);
    assert_eq!(live_attr.size, b2.size);

    // Removing the live inode B succeeds atomically and returns both target & parent attrs.
    let (removed_attr, parent_attr, was_dir) = core.remove_expected(vdir, b"x", Some(ino_b)).unwrap();
    assert!(!was_dir);
    assert_eq!(removed_attr.ino, ino_b);
    assert_eq!(removed_attr.size, b2.size);
    assert_eq!(parent_attr.ino, vdir);
    assert_eq!(core.lookup(vdir, b"x").unwrap_err(), FsError::NotFound);

    // Also verifies rmdir path atomically derives was_dir == true and decrements parent nlink.
    let (sub, _) = core.mkdir(vdir, b"sub", 0o755).unwrap();
    let (rm_dir_attr, p_after, was_dir2) = core.remove_expected(vdir, b"sub", Some(sub)).unwrap();
    assert!(was_dir2);
    assert_eq!(rm_dir_attr.ino, sub);
    assert_eq!(rm_dir_attr.ftype, FileType::Dir);
    assert_eq!(p_after.nlink, 2);
    core.check_invariants().unwrap();
}

#[test]
fn c26_d15_d16_rename_expected_validates_identities_and_edge_cases() {
    let dir = CleanupDir(tmp_dir("c26_d15"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let b1 = cas.put_bytes(b"src_data").unwrap();
    let b2 = cas.put_bytes(b"dst_old").unwrap();
    let b3 = cas.put_bytes(b"dst_new_replacement").unwrap();

    let src_ino = core.stage_file_tracked(vid, b"src", b1, false).unwrap().ino;
    let dst_old = core.stage_file_tracked(vid, b"dst", b2, false).unwrap().ino;
    let dst_new = core.stage_file_tracked(vid, b"dst", b3, false).unwrap().ino;

    // D15: Stale expected destination (dst_old) MUST fail without deleting dst_new!
    assert_eq!(
        core.rename_expected(vdir, b"src", Some(src_ino), vdir, b"dst", Some(Some(dst_old))).unwrap_err(),
        FsError::Stale
    );
    assert_eq!(core.lookup(vdir, b"dst").unwrap().0, dst_new);

    // Stale expected source MUST fail without mutating namespace.
    assert_eq!(
        core.rename_expected(vdir, b"src", Some(999_999), vdir, b"dst", Some(Some(dst_new))).unwrap_err(),
        FsError::Stale
    );
    assert_eq!(core.lookup(vdir, b"src").unwrap().0, src_ino);

    // Self-rename (same dir, same name) succeeds with zero replacement.
    let self_res = core.rename_expected(vdir, b"src", Some(src_ino), vdir, b"src", Some(Some(src_ino))).unwrap();
    assert!(self_res.replaced.is_none());
    assert_eq!(self_res.item.ino, src_ino);
    assert_eq!(self_res.src_dir, self_res.dst_dir);

    // Valid same-dir rename over dst_new returns identical final src_dir/dst_dir attrs + exact replaced attr.
    let res = core.rename_expected(vdir, b"src", Some(src_ino), vdir, b"dst", Some(Some(dst_new))).unwrap();
    assert_eq!(res.item.ino, src_ino);
    assert_eq!(res.src_dir, res.dst_dir, "D16: same-dir rename must return identical final parent attrs");
    let repl = res.replaced.expect("must report displaced destination attrs");
    assert_eq!(repl.ino, dst_new);
    assert_eq!(repl.size, b3.size);

    // Same-parent directory rename over empty directory decrements parent nlink by 1.
    let (da, _) = core.mkdir(vdir, b"da", 0o755).unwrap();
    let (db, _) = core.mkdir(vdir, b"db", 0o755).unwrap();
    assert_eq!(core.getattr(vdir).unwrap().nlink, 4);
    let dres = core.rename_expected(vdir, b"da", Some(da), vdir, b"db", Some(Some(db))).unwrap();
    assert_eq!(dres.src_dir.nlink, 3);
    assert_eq!(dres.dst_dir.nlink, 3);
    assert_eq!(dres.replaced.unwrap().ino, db);
    core.check_invariants().unwrap();
}

#[test]
fn c27_d23_d24_d25_locality_eof_and_full_overwrite_zero_remote_fetches() {
    let dir = CleanupDir(tmp_dir("c27_d23_d25"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let id = fetcher.insert(vec![b'X'; 8192]);

    let core = FsCore::new(Arc::clone(&cas), fetcher.clone(), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let f_eof = core.stage_file_tracked(vid, b"eof.bin", id, false).unwrap().ino;
    let f_over = core.stage_file_tracked(vid, b"overwrite.bin", id, false).unwrap().ino;

    // D25: Zero-length and EOF reads on an unhydrated immutable file MUST fetch 0 bytes!
    let (b0, _, _) = core.read(f_eof, 0, 0).unwrap();
    assert!(b0.is_empty());
    let (b_eof, is_eof, _) = core.read(f_eof, 8192, 4096).unwrap();
    assert!(b_eof.is_empty() && is_eof);
    let (b_past, is_eof2, _) = core.read(f_eof, 999_999, 4096).unwrap();
    assert!(b_past.is_empty() && is_eof2);
    assert_eq!(fetcher.fetch_count(), 0, "D25: EOF/zero-len reads must NOT fetch remote blob!");

    // D24: read_local_only on unhydrated blob returns WouldBlock with 0 network fetches!
    assert_eq!(core.read_local_only(f_eof, 0, 16).unwrap_err(), FsError::WouldBlock);
    assert_eq!(fetcher.fetch_count(), 0, "D24: read_local_only must NEVER invoke fetcher!");

    // D23: Full overwrite from offset 0 (>= old size) MUST perform 0 remote fetches!
    let replacement = vec![b'Y'; 10_000];
    let (written, attr) = core.write_local_only(f_over, 0, &replacement).unwrap();
    assert_eq!(written, replacement.len());
    assert_eq!(attr.size, replacement.len() as u64);
    assert_eq!(fetcher.fetch_count(), 0, "D23: full overwrite from offset 0 must NOT fetch old blob!");
    assert_eq!(core.read_local_only(f_over, 0, replacement.len()).unwrap().0, replacement);

    // Partial write to unhydrated immutable file returns WouldBlock from write_local_only (never blocks XPC).
    assert_eq!(core.write_local_only(f_eof, 100, b"patch").unwrap_err(), FsError::WouldBlock);
    assert_eq!(fetcher.fetch_count(), 0);

    // Non-zero size setattr on unhydrated immutable file returns WouldBlock from setattr_local_only,
    // while truncate(0) completes locally with 0 fetches!
    assert_eq!(
        core.setattr_local_only(f_eof, SetAttr { size: Some(100), ..Default::default() }).unwrap_err(),
        FsError::WouldBlock
    );
    assert_eq!(fetcher.fetch_count(), 0);
    let tr = core.setattr_local_only(f_eof, SetAttr { size: Some(0), ..Default::default() }).unwrap();
    assert_eq!(tr.size, 0);
    assert_eq!(fetcher.fetch_count(), 0);
    core.check_invariants().unwrap();
}

#[test]
fn d5_d7_readdir_names_emits_dot_dotdot_and_preserves_b20_pagination() {
    let dir = CleanupDir(tmp_dir("d5_d7"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(cas, Arc::new(NoopFetcher), 501, 20);
    let _vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (sub, _) = core.mkdir(vdir, b"sub", 0o755).unwrap();
    for i in 0..10 {
        core.create(sub, format!("f_{i:02}").as_bytes(), 0o644).unwrap();
    }

    // Names-only mode (include_dots = true) emits "." (cookie 1) and ".." (cookie 2),
    // then real entries with monotonic cookies > 2, and paginates 1 entry at a time cleanly!
    let mut cookie = 0u64;
    let mut names = Vec::new();
    let mut seen_revs = Vec::new();
    loop {
        let (batch, eof, rev) = core.readdir_names(sub, cookie, 1, true).unwrap();
        assert!(rev > 0, "D5: directory verifier rev must be nonzero");
        seen_revs.push(rev);
        for e in &batch {
            names.push(e.name.clone());
            // Delete the first real file right after reading it to verify B20 monotonic continuation!
            if e.name.as_ref() == b"f_00" {
                core.remove(sub, b"f_00").unwrap();
            }
            cookie = e.cookie;
        }
        if eof || batch.is_empty() {
            break;
        }
    }
    assert_eq!(names[0].as_ref(), b".");
    assert_eq!(names[1].as_ref(), b"..");
    assert_eq!(names.len(), 12, "expected . + .. + 10 files even with live deletion during pagination");
    assert!(seen_revs.last().unwrap() > seen_revs.first().unwrap(), "dir.rev must advance on mutation");

    // Root directory "." and ".." both identify ROOT_INO.
    let (root_dots, _, _) = core.readdir_names(core.root_ino(), 0, 2, true).unwrap();
    assert_eq!(root_dots[0].name.as_ref(), b".");
    assert_eq!(root_dots[0].ino, core.root_ino());
    assert_eq!(root_dots[1].name.as_ref(), b"..");
    assert_eq!(root_dots[1].ino, core.root_ino());
    core.check_invariants().unwrap();
}

// ============================================================================
// Cycle 3 Adversarial Verifiers (M1-M4: T1-T15, E2-E38)
// ============================================================================

#[test]
fn m1_t1_t2_t3_t5_t6_counted_ownership_open_unlinked_files_and_dirs() {
    let dir = CleanupDir(tmp_dir("m1_open_unlinked"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    // T1 (E2): Lookup A reserves owner (+1), replacement/unlink detaches inode while old wrapper
    // releases (-1); inode MUST stay live for Lookup A's reservation until A releases!
    let (f_ino, _, _) = core.create_published(vdir, b"tmp.o", 0o644).unwrap();
    core.write(f_ino, 0, b"hello_open").unwrap();
    // Simulate Lookup A acquiring a second reservation before Swift shard lock:
    let (f_dup, _) = core.lookup_published(vdir, b"tmp.o").unwrap();
    assert_eq!(f_dup, f_ino);
    // Unlink while open: post-detach attr must report nlink == 0 (E8)!
    let (rem_attr, _, was_dir) = core.remove_expected(vdir, b"tmp.o", Some(f_ino)).unwrap();
    assert!(!was_dir);
    assert_eq!(rem_attr.nlink, 0, "E8: removed attr must report post-detach nlink == 0");
    // Old wrapper reclaimed (-1): Lookup A still holds reservation (+1) so inode stays alive!
    core.release_owner(f_ino);
    assert_eq!(core.getattr(f_ino).unwrap().nlink, 0);
    core.write(f_ino, 10, b"_unlinked").unwrap();
    let (bytes, _, a) = core.read(f_ino, 0, 64).unwrap();
    assert_eq!(bytes, b"hello_open_unlinked");
    assert_eq!(a.nlink, 0);
    core.check_invariants().unwrap();
    // Final owner release frees inode immediately!
    core.release_owner(f_ino);
    assert_eq!(core.getattr(f_ino).unwrap_err(), FsError::Stale);
    core.check_invariants().unwrap();

    // T2 (E3): 1,000 lookups sharing one wrapper (each reusing releases redundant reservation)
    // must leave exactly 1 owner, freeing immediately on unlink + single reclaim.
    let (shared_ino, _, _) = core.create_published(vdir, b"shared", 0o644).unwrap();
    for _ in 0..1_000 {
        let (got, _) = core.lookup_published(vdir, b"shared").unwrap();
        assert_eq!(got, shared_ino);
        core.release_owner(got); // simulates Swift reusing cached wrapper
    }
    core.remove_expected(vdir, b"shared", Some(shared_ino)).unwrap();
    assert!(core.getattr(shared_ino).is_ok());
    core.release_owner(shared_ino);
    assert_eq!(core.getattr(shared_ino).unwrap_err(), FsError::Stale);
    core.check_invariants().unwrap();

    // T3 (E5): Repeated ROS replacements without kernel lookup must NEVER accumulate detached inodes!
    let b1 = cas.put_bytes(b"ros_v1").unwrap();
    let b2 = cas.put_bytes(b"ros_v2").unwrap();
    let inodes_before = core.telemetry_snapshot().inodes_total;
    for i in 0..500 {
        core.stage_file_tracked(vid, b"churn.bin", if i % 2 == 0 { b1 } else { b2 }, false).unwrap();
    }
    assert_eq!(core.telemetry_snapshot().inodes_total, inodes_before + 1, "T3: zero detached-inode leak on ROS churn");
    core.check_invariants().unwrap();

    // T5 (E6/E7): Unlinked open directory rejects create/lookup without neg_entries resurrection,
    // and `..` never dereferences a destroyed parent!
    let (p_ino, _, _) = core.mkdir_published(vdir, b"parent", 0o755).unwrap();
    let (d_ino, _, _) = core.mkdir_published(p_ino, b"child", 0o755).unwrap();
    core.remove_expected(p_ino, b"child", Some(d_ino)).unwrap();
    core.remove_expected(vdir, b"parent", Some(p_ino)).unwrap();
    core.release_owner(p_ino); // parent is now completely destroyed!
    let neg_before = core.telemetry_snapshot().neg_entries_tracked;
    assert_eq!(core.lookup(d_ino, b"ghost").unwrap_err(), FsError::NotFound);
    assert_eq!(core.telemetry_snapshot().neg_entries_tracked, neg_before, "E6: detached dir must not insert neg_entries");
    assert_eq!(core.create(d_ino, b"nope", 0o644).unwrap_err(), FsError::NotFound);
    // Self-parented detached dir: "." and ".." both safely identify d_ino without ESTALE!
    let (dot_ino, _) = core.lookup(d_ino, b".").unwrap();
    let (dotdot_ino, _) = core.lookup(d_ino, b"..").unwrap();
    assert_eq!(dot_ino, d_ino);
    assert_eq!(dotdot_ino, d_ino);
    let (dots, eof, _) = core.readdir_names(d_ino, 0, 16, true).unwrap();
    assert!(eof && dots.len() == 2 && dots[1].ino == d_ino);
    core.check_invariants().unwrap();
    core.release_owner(d_ino);
    assert_eq!(core.getattr(d_ino).unwrap_err(), FsError::Stale);
    core.check_invariants().unwrap();

    // T6 (E11): drop_view drains detached inodes + late release_owner is harmless no-op.
    let (dangling, _, _) = core.create_published(vdir, b"dangling", 0o644).unwrap();
    core.write(dangling, 0, b"dirty_data").unwrap();
    core.remove_expected(vdir, b"dangling", Some(dangling)).unwrap();
    core.drop_view(vid).unwrap();
    assert_eq!(core.getattr(dangling).unwrap_err(), FsError::Stale);
    core.release_owner(dangling); // late release after drop_view must not panic or corrupt
    assert_eq!(core.telemetry_snapshot().dirty_mem_bytes, 0);
    core.check_invariants().unwrap();
}

#[test]
fn m2_t8_t9_t10_stage_file_batch_equivalence_causal_deps_and_partial_errors() {
    use bazelfs::tcb::core::StageFileItem;

    let dir = CleanupDir(tmp_dir("m2_batch"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core_single = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let core_batch = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vs = core_single.create_view(b"v").unwrap();
    let vb = core_batch.create_view(b"v").unwrap();
    let (vs_dir, _) = core_single.lookup(core_single.root_ino(), b"v").unwrap();
    let (vb_dir, _) = core_batch.lookup(core_batch.root_ino(), b"v").unwrap();

    // Prime identical negative entries on a shared parent dir + sibling leaves (E14 causal dep check!).
    assert!(core_single.lookup(vs_dir, b"crate_a").is_err());
    assert!(core_batch.lookup(vb_dir, b"crate_a").is_err());
    let b1 = cas.put_bytes(b"lib_alpha").unwrap();
    let b2 = cas.put_bytes(b"lib_beta").unwrap();

    // T8 & T10 (E14/E16): Mix valid files, an invalid empty path, and a file->dir conflict in one batch!
    // Valid artifacts before and after the invalid item must both succeed, and committed bust hits preserved!
    let specs: Vec<(&[u8], BlobId, bool)> = vec![
        (b"crate_a/sub/f1.rlib", b1, false),
        (b"crate_a/sub/f2.rlib", b2, true),
        (b"", b1, false),                   // invalid path mid-batch!
        (b"crate_a/sub/f1.rlib/bad", b1, false), // parent is a file -> NotDir!
        (b"crate_a/sub/f3.rlib", b1, false),
        (b"crate_a/sub/f2.rlib", b1, false), // replacement of f2.rlib!
    ];

    let mut single_ok = Vec::new();
    let mut single_hits = Vec::new();
    let mut single_repl = 0usize;
    for &(p, b, exec) in &specs {
        match core_single.stage_file_tracked(vs, p, b, exec) {
            Ok(out) => {
                single_ok.push(true);
                if out.replaced_ino.is_some() { single_repl += 1; }
                single_hits.extend(out.neg_hits);
            }
            Err(_) => single_ok.push(false),
        }
    }

    let batch_items: Vec<StageFileItem<'_>> = specs
        .iter()
        .map(|&(rel_path, blob, executable)| StageFileItem { rel_path, blob, executable })
        .collect();
    let batch_out = core_batch.stage_file_batch(vb, &batch_items);
    let batch_ok: Vec<bool> = batch_out.results.iter().map(|r| r.is_ok()).collect();
    assert_eq!(batch_ok, single_ok, "T8/T10: batch per-item statuses must match single-item staging");
    assert_eq!(batch_out.replaced_inos.len(), single_repl, "T8: replacement count must match");
    assert_eq!(batch_out.neg_hits.len(), single_hits.len(), "T8: neg_hit count must match");
    for (bh, sh) in batch_out.neg_hits.iter().zip(single_hits.iter()) {
        assert_eq!(bh.rel_path, sh.rel_path);
        assert_eq!(bh.dep_seqs.len(), sh.dep_seqs.len(), "E14: cached parent must preserve causal dep_seqs");
        for &d in &bh.dep_seqs {
            assert!(d < bh.seq, "C23/E14: dep_seq must be strictly < seq");
        }
    }

    // Also test >300 files spanning multiple 256-item chunks + parent rename between batches (T9/E15).
    let many_paths: Vec<Vec<u8>> = (0..320).map(|i| format!("pkg/mod_{}/f_{i:04}.rlib", i / 32).into_bytes()).collect();
    let many_items: Vec<StageFileItem<'_>> = many_paths
        .iter()
        .map(|p| StageFileItem { rel_path: p, blob: b1, executable: false })
        .collect();
    let big_out = core_batch.stage_file_batch(vb, &many_items);
    assert!(big_out.results.iter().all(|r| r.is_ok()));
    core_batch.rename(vb_dir, b"pkg", vb_dir, b"pkg_renamed").unwrap();
    // Next batch staging into `pkg/...` must create fresh `pkg`, never write into `pkg_renamed`!
    let fresh = core_batch.stage_file_batch(vb, &[StageFileItem { rel_path: b"pkg/mod_0/new.rlib", blob: b2, executable: false }]);
    assert!(fresh.results[0].is_ok());
    assert!(core_batch.stat_path(vb, b"pkg_renamed/mod_0/new.rlib").unwrap().is_none(), "T9: stale parent leak");
    assert!(core_batch.stat_path(vb, b"pkg/mod_0/new.rlib").unwrap().is_some());
    core_single.check_invariants().unwrap();
    core_batch.check_invariants().unwrap();
}

#[test]
fn m3_m4_t12_t14_direct_read_into_poisoned_buf_and_remove_errno_precedence() {
    let dir = CleanupDir(tmp_dir("m3_m4"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    // T12 (E25/E27): Dirty sparse file read_into poisoned buffer must zero-fill unread hole bytes
    // and NEVER touch bytes beyond `want`!
    let (sp_ino, _) = core.create(vdir, b"sparse.bin", 0o644).unwrap();
    core.write(sp_ino, 4096, b"TAIL").unwrap(); // size = 4100, bytes 0..4096 are a zero hole
    let mut poisoned = vec![0xAAu8; 4200];
    let (n, eof, attr) = core.read_into(sp_ino, 0, &mut poisoned, true).unwrap();
    assert_eq!(n, 4100);
    assert!(eof);
    assert_eq!(attr.size, 4100);
    assert!(poisoned[..4096].iter().all(|&b| b == 0), "E27: sparse hole must be zero-filled over poisoned buffer");
    assert_eq!(&poisoned[4096..4100], b"TAIL");
    assert!(poisoned[4100..].iter().all(|&b| b == 0xAA), "E27: must not overwrite past `want`");

    // Offset at/past EOF & u64::MAX must return 0 without overflow or fetch (E25).
    let (n_max, eof_max, _) = core.read_into(sp_ino, u64::MAX, &mut poisoned[..16], true).unwrap();
    assert_eq!(n_max, 0);
    assert!(eof_max);
    // Immutable direct read into poisoned buffer works cleanly.
    let imm_blob = cas.put_bytes(b"immutable_direct_read_payload").unwrap();
    let imm_ino = core.stage_file_tracked(vid, b"imm.bin", imm_blob, false).unwrap().ino;
    let mut imm_buf = vec![0x55u8; 64];
    let (ni, eofi, _) = core.read_into(imm_ino, 10, &mut imm_buf, true).unwrap();
    assert_eq!(ni, b"direct_read_payload".len());
    assert!(eofi);
    assert_eq!(&imm_buf[..ni], b"direct_read_payload");
    assert!(imm_buf[ni..].iter().all(|&b| b == 0x55));

    // T14 (E32): Wrong-type remove/rmdir MUST reject BEFORE mutation and leave namespace untouched!
    let (empty_d, _) = core.mkdir(vdir, b"empty_d", 0o755).unwrap();
    let (nonempty_d, _) = core.mkdir(vdir, b"nonempty_d", 0o755).unwrap();
    core.create(nonempty_d, b"inside", 0o644).unwrap();
    let (reg_f, _) = core.create(vdir, b"reg_f", 0o644).unwrap();
    assert_eq!(core.remove(vdir, b"empty_d").unwrap_err(), FsError::IsDir);
    assert!(core.lookup(vdir, b"empty_d").is_ok(), "E32: remove(empty_dir) must NOT delete dir!");
    assert_eq!(core.remove(vdir, b"nonempty_d").unwrap_err(), FsError::IsDir);
    assert_eq!(core.rmdir(vdir, b"reg_f").unwrap_err(), FsError::NotDir);
    assert!(core.lookup(vdir, b"reg_f").is_ok(), "E32: rmdir(file) must NOT delete file!");
    assert_eq!(core.rmdir(vdir, b"nonempty_d").unwrap_err(), FsError::NotEmpty);
    assert_eq!(core.rmdir(vdir, b"empty_d").unwrap().ino, vdir);
    assert_eq!(core.getattr(empty_d).unwrap_err(), FsError::Stale);
    assert_eq!(core.remove(vdir, b"reg_f").unwrap().ino, vdir);
    assert_eq!(core.getattr(reg_f).unwrap_err(), FsError::Stale);

    // E36: Impossible cookie (never issued) rejected with InvalidInput; valid deleted cookie still works.
    assert_eq!(core.readdir(vdir, u64::MAX, 16).unwrap_err(), FsError::InvalidInput);
    assert_eq!(core.readdir_names(vdir, u64::MAX, 16, true).unwrap_err(), FsError::InvalidInput);
    core.check_invariants().unwrap();
}

#[test]
fn root_fsevents_and_spotlight_markers_are_readonly_and_survive_views() {
    let dir = CleanupDir(tmp_dir("root_markers"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let core = FsCore::new(Arc::clone(&cas), fetcher.clone(), 501, 20);

    // Root matches Apple FSKit FSItemIDRootDirectory (2), so no child collides with 0/1/2.
    let root = core.root_ino();
    assert_eq!(root, 2);
    let root_attr = core.getattr(root).unwrap();
    assert_eq!(root_attr.ftype, FileType::Dir);
    assert_eq!(root_attr.mode, 0o555);
    assert_eq!(root_attr.nlink, 3); // `.`, `..`, `.fseventsd`

    let snap = core.telemetry_snapshot();
    assert_eq!(snap.active_views, 0);
    assert_eq!(snap.inodes_total, 4);
    assert_eq!(snap.dirty_mem_bytes, 0);
    assert_eq!(snap.dirty_disk_files, 0);

    let (fsev_dir, fsev_attr) = core.lookup(root, b".fseventsd").unwrap();
    assert!(fsev_dir > 2);
    assert_eq!(fsev_attr.ftype, FileType::Dir);
    assert_eq!(fsev_attr.mode, 0o555);
    assert_eq!(fsev_attr.nlink, 2);

    let (no_log, no_log_attr) = core.lookup(fsev_dir, b"no_log").unwrap();
    assert!(no_log > 2);
    assert_eq!(no_log_attr.ftype, FileType::Reg);
    assert_eq!(no_log_attr.mode, 0o444);
    assert_eq!(no_log_attr.size, 0);
    assert_eq!(no_log_attr.nlink, 1);

    let (never_idx, never_idx_attr) = core.lookup(root, b".metadata_never_index").unwrap();
    assert!(never_idx > 2);
    assert_eq!(never_idx_attr.ftype, FileType::Reg);
    assert_eq!(never_idx_attr.mode, 0o444);
    assert_eq!(never_idx_attr.size, 0);
    assert_eq!(never_idx_attr.nlink, 1);

    // Zero-byte reads complete locally with 0 fetcher calls and 0 dirty budget impact.
    for ino in [no_log, never_idx] {
        let (bytes, eof, _) = core.read(ino, 0, 64).unwrap();
        assert!(bytes.is_empty() && eof);
        let (bytes_l, eof_l, _) = core.read_local_only(ino, 0, 64).unwrap();
        assert!(bytes_l.is_empty() && eof_l);
    }
    assert_eq!(fetcher.fetch_count(), 0);

    // Reserved names cannot be hijacked by views.
    assert_eq!(core.create_view(b".fseventsd").unwrap_err(), FsError::AlreadyExists);
    assert_eq!(core.create_view(b".metadata_never_index").unwrap_err(), FsError::AlreadyExists);

    // Every mutation on ROOT_VIEW directories/files is rejected with ReadOnly.
    assert_eq!(core.create(root, b"x", 0o644).unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.mkdir(root, b"d", 0o755).unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.symlink(root, b"s", b"t").unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.remove(root, b".metadata_never_index").unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.rmdir(root, b".fseventsd").unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.create(fsev_dir, b"log1", 0o644).unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.remove(fsev_dir, b"no_log").unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.write(no_log, 0, b"x").unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.write(never_idx, 0, b"x").unwrap_err(), FsError::ReadOnly);
    assert_eq!(
        core.setattr(no_log, SetAttr { mode: Some(0o644), ..Default::default() }).unwrap_err(),
        FsError::ReadOnly
    );
    assert_eq!(
        core.setattr(no_log, SetAttr { size: Some(10), ..Default::default() }).unwrap_err(),
        FsError::ReadOnly
    );

    // Paginated readdir / readdir_names on root & .fseventsd.
    let mut seen_root = Vec::new();
    let mut cookie = 0u64;
    loop {
        let (batch, eof, _) = core.readdir_names(root, cookie, 1, true).unwrap();
        for e in &batch {
            seen_root.push(e.name.to_vec());
            cookie = e.cookie;
        }
        if eof { break; }
    }
    assert_eq!(seen_root[0], b".");
    assert_eq!(seen_root[1], b"..");
    assert!(seen_root.contains(&b".fseventsd".to_vec()));
    assert!(seen_root.contains(&b".metadata_never_index".to_vec()));

    let (fsev_entries, fsev_eof, _) = core.readdir(fsev_dir, 0, 16).unwrap();
    assert!(fsev_eof);
    assert_eq!(fsev_entries.len(), 1);
    assert_eq!(fsev_entries[0].name, b"no_log");

    // Rename across views or into/out of ROOT_VIEW is rejected; markers survive view create + drop.
    let vid = core.create_view(b"v_temp").unwrap();
    let (vdir, _) = core.lookup(root, b"v_temp").unwrap();
    assert_eq!(core.getattr(root).unwrap().nlink, 4);
    core.create(vdir, b"a.txt", 0o644).unwrap();
    assert_eq!(core.rename(vdir, b"a.txt", fsev_dir, b"a.txt").unwrap_err(), FsError::ReadOnly);
    assert_eq!(core.rename(fsev_dir, b"no_log", vdir, b"no_log").unwrap_err(), FsError::ReadOnly);
    core.drop_view(vid).unwrap();
    assert_eq!(core.getattr(root).unwrap().nlink, 3);
    assert_eq!(core.lookup(fsev_dir, b"no_log").unwrap().0, no_log);
    assert_eq!(core.lookup(root, b".metadata_never_index").unwrap().0, never_idx);
    core.check_invariants().unwrap();
}

#[test]
fn cas_open_preserves_other_pid_scratch_and_sweep_respects_liveness() {
    let dir = CleanupDir(tmp_dir("cas_sweep"));
    let dirty = dir.0.join("dirty");
    let tmp = dir.0.join("tmp");
    fs::create_dir_all(&dirty).unwrap();
    fs::create_dir_all(&tmp).unwrap();

    let live_d = dirty.join("d_424242_1");
    let dead_d = dirty.join("d_999999_2");
    let other_d = dirty.join("keep_me");
    let live_t = tmp.join("t_424242_1");
    let dead_t = tmp.join("t_999999_2");
    for p in [&live_d, &dead_d, &other_d, &live_t, &dead_t] {
        fs::write(p, b"payload").unwrap();
    }

    // Generic CasStore::open() must NEVER unlink another process's active dirty/tmp files.
    let cas = CasStore::open(&dir.0).unwrap();
    for p in [&live_d, &dead_d, &other_d, &live_t, &dead_t] {
        assert!(p.exists(), "CasStore::open() unexpectedly deleted {}", p.display());
    }

    // Explicit mount-owner sweep removes ONLY confirmed-dead PIDs.
    let removed = cas.sweep_orphaned_scratch(|pid| pid == 424242);
    assert_eq!(removed, 2);
    assert!(live_d.exists(), "live PID dirty file must survive sweep");
    assert!(live_t.exists(), "live PID tmp file must survive sweep");
    assert!(other_d.exists(), "unparsed filename must survive sweep");
    assert!(!dead_d.exists(), "dead PID dirty file must be swept");
    assert!(!dead_t.exists(), "dead PID tmp file must be swept");
}

#[test]
fn dirty_mem_limit_and_neg_cap_defaults_and_spill_boundary() {
    let dir = CleanupDir(tmp_dir("dirty_cap_defaults"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core_default = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let snap_def = core_default.telemetry_snapshot();
    assert_eq!(snap_def.dirty_mem_cap_bytes, 1024 * 1024 * 1024);
    assert_eq!(snap_def.neg_entries_cap, 2_097_152);

    // Custom small dirty RAM limit spills the second 64 KiB file to APFS cleanly.
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20)
        .with_dirty_mem_limit(80 * 1024);
    assert_eq!(core.telemetry_snapshot().dirty_mem_cap_bytes, 80 * 1024);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();
    let (f1, _) = core.create(vdir, b"f1", 0o644).unwrap();
    let (f2, _) = core.create(vdir, b"f2", 0o644).unwrap();
    let payload = vec![0xABu8; 64 * 1024];
    core.write(f1, 0, &payload).unwrap();
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 0);
    core.write(f2, 0, &payload).unwrap();
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 1);
    assert_eq!(core.telemetry_snapshot().dirty_spills_total, 1);
    core.drop_view(vid).unwrap();
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 0);
    core.check_invariants().unwrap();
}

#[test]
fn idempotent_restage_respects_writable_ubc_flag_and_preserves_causal_waits() {
    let dir = CleanupDir(tmp_dir("idempotent_restage"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    // Prime a negative entry so the initial stage allocates a bust_seq.
    assert_eq!(core.lookup(vdir, b"same.rlib").unwrap_err(), FsError::NotFound);
    let b1 = BlobId::from_bytes(b"identical-rlib-bytes");
    let b2 = BlobId::from_bytes(b"changed-rlib-bytes");

    let first = core.stage_file_tracked(vid, b"same.rlib", b1, true).unwrap();
    assert_eq!(first.neg_hits.len(), 1);
    let seq1 = first.neg_hits[0].seq;
    assert_eq!(core.immutable_blob_id(first.ino).unwrap(), Some(b1));

    // T15: Re-staging the exact same (blob, executable) on an untouched immutable inode MUST be
    // an idempotent no-op: same inode, no replaced_ino, no new neg_hit, preserves wait_seqs.
    let again = core.stage_file_tracked(vid, b"same.rlib", b1, true).unwrap();
    assert_eq!(again.ino, first.ino);
    assert!(again.replaced_ino.is_none());
    assert!(again.neg_hits.is_empty());
    assert_eq!(again.wait_seqs, vec![seq1]);

    // Same via stage_file_batch.
    let batch = core.stage_file_batch(
        vid,
        &[bazelfs::tcb::core::StageFileItem { rel_path: b"same.rlib", blob: b1, executable: true }],
    );
    assert!(batch.results[0].is_ok());
    assert!(batch.replaced_inos.is_empty());
    assert!(batch.neg_hits.is_empty());
    assert_eq!(batch.wait_seqs, vec![seq1]);

    // T13 (F4/F8): Once FSKit grants writable UBC coherency (`mark_writable_opened`), BOTH digest
    // xattr AND idempotent re-stage MUST be conservatively suppressed so unflushed UBC pages never leak!
    core.mark_writable_opened(first.ino);
    assert_eq!(core.immutable_blob_id(first.ino).unwrap(), None);
    assert_eq!(
        core.stat_path(vid, b"same.rlib").unwrap(),
        Some(bazelfs::tcb::core::PathStat::File { blob: None, size: b1.size })
    );
    let forced_replace = core.stage_file_tracked(vid, b"same.rlib", b1, true).unwrap();
    assert_ne!(forced_replace.ino, first.ino, "F8: writable-opened inode must NOT be idempotently reused");
    assert_eq!(forced_replace.replaced_ino, Some(first.ino));
    assert_eq!(forced_replace.neg_hits.len(), 1);

    // Changing mode OR blob MUST still allocate a new inode & emit replacement/bust.
    let diff_mode = core.stage_file_tracked(vid, b"same.rlib", b1, false).unwrap();
    assert_ne!(diff_mode.ino, forced_replace.ino);
    assert_eq!(diff_mode.replaced_ino, Some(forced_replace.ino));
    assert_eq!(diff_mode.neg_hits.len(), 1);

    let diff_blob = core.stage_file_tracked(vid, b"same.rlib", b2, false).unwrap();
    assert_ne!(diff_blob.ino, diff_mode.ino);
    assert_eq!(diff_blob.replaced_ino, Some(diff_mode.ino));

    // Identical symlink re-stage is also idempotent without cloning target.
    let s1 = core.stage_symlink_tracked(vid, b"link", b"target/a".to_vec()).unwrap();
    let s2 = core.stage_symlink_tracked(vid, b"link", b"target/a".to_vec()).unwrap();
    assert_eq!(s1.ino, s2.ino);
    assert!(s2.replaced_ino.is_none());
    assert!(s2.neg_hits.is_empty());
    core.check_invariants().unwrap();
}

#[test]
fn dirty_fd_cache_concurrent_miss_dedup_and_bounded_fds() {
    let dir = CleanupDir(tmp_dir("dirty_fd_cache_stress"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = Arc::new(
        FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20)
            .with_dirty_mem_limit(16 * 1024),
    );
    let vid = core.create_view(b"v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"v").unwrap();

    // T14 (F11/B37): 48 spilled APFS dirty files + 16-thread concurrent reads stay strictly
    // bounded at <= 16 retained descriptors in DirtyFdCache and drain to 0 after view drop.
    let mut inos = Vec::new();
    for i in 0..48u8 {
        let name = format!("spill_{i}.bin");
        let (ino, _) = core.create(vdir, name.as_bytes(), 0o644).unwrap();
        core.write(ino, 0, &vec![i.wrapping_add(1); 24 * 1024]).unwrap();
        inos.push((ino, i.wrapping_add(1)));
    }
    assert!(core.dirty_fd_cache_len() <= 16, "DirtyFdCache exceeded 16-FD cap during writes!");
    let barrier = Arc::new(std::sync::Barrier::new(16));
    let mut handles = Vec::new();
    for t in 0..16 {
        let c = Arc::clone(&core);
        let b = Arc::clone(&barrier);
        let list = inos.clone();
        handles.push(std::thread::spawn(move || {
            b.wait();
            for step in 0..list.len() {
                let (ino, byte) = list[(step + t) % list.len()];
                let (data, _, _) = c.read(ino, 0, 24 * 1024).unwrap();
                assert_eq!(data.len(), 24 * 1024);
                assert!(data.iter().all(|&x| x == byte));
                assert!(c.dirty_fd_cache_len() <= 16);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(core.dirty_fd_cache_len() <= 16, "DirtyFdCache retained FDs exceeded cap!");
    core.drop_view(vid).unwrap();
    assert_eq!(core.telemetry_snapshot().dirty_disk_files, 0);
    assert_eq!(core.dirty_fd_cache_len(), 0, "DirtyFdCache leaked FDs after drop_view!");
    core.check_invariants().unwrap();
}

#[test]
fn t1_t2_t5_t7_single_publisher_disk_cache_integrity_gc_and_local_only() {
    use bazelfs::tcb::cas::LocalCasPromoter;
    let dir = CleanupDir(tmp_dir("disk_cache_single_pub"));
    let cas_root = dir.0.join("cas");
    let dc_root = dir.0.join("bazel-disk-cache");

    // 1. T7 (D24/D25): Panicking promoter & fetcher must NEVER be called by read_slice_local_into or EOF/zero-len.
    struct PanicPromoter;
    impl LocalCasPromoter for PanicPromoter {
        fn stage_candidate(&self, _: BlobId) -> Option<String> {
            panic!("promoter must not be called on local_only / EOF / zero-len!");
        }
    }
    let cas_panic = CasStore::open(&cas_root).unwrap();
    cas_panic.set_local_promoter(Some(Arc::new(PanicPromoter)));
    let dummy = BlobId::from_bytes(b"hello");
    assert_eq!(cas_panic.read_slice_local_into(dummy, 0, &mut [0u8; 4]).unwrap_err(), FsError::WouldBlock);
    assert_eq!(cas_panic.read_slice_into(dummy, dummy.size, &mut [0u8; 4], &NoopFetcher).unwrap(), 0);
    assert_eq!(cas_panic.read_slice_into(dummy, 0, &mut [], &NoopFetcher).unwrap(), 0);

    // 2. T1/T2 (F1/B32/B34): Promoter stages a same-size CORRUPT candidate into tmp/ (NEVER blobs/).
    // CasStore MUST reject & unlink it, NEVER touch blobs/, and fall back to authentic remote fetch!
    let authentic = b"authentic-remote-bytes-f1".to_vec();
    let auth_id = BlobId::from_bytes(&authentic);
    let tmp_dir = cas_root.join("tmp");
    struct CorruptTmpPromoter {
        tmp_dir: PathBuf,
        len: usize,
    }
    impl LocalCasPromoter for CorruptTmpPromoter {
        fn stage_candidate(&self, _blob: BlobId) -> Option<String> {
            let name = "dc_corrupt_cand".to_string();
            fs::write(self.tmp_dir.join(&name), vec![b'Z'; self.len]).unwrap();
            Some(name)
        }
    }
    let cas = Arc::new(CasStore::open(&cas_root).unwrap().with_max_bytes(48 * 1024));
    cas.set_local_promoter(Some(Arc::new(CorruptTmpPromoter {
        tmp_dir: tmp_dir.clone(),
        len: authentic.len(),
    })));
    let fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    assert_eq!(fetcher.insert(authentic.clone()), auth_id);

    let mut out = vec![0u8; authentic.len()];
    let n = cas.read_slice_into(auth_id, 0, &mut out, fetcher.as_ref()).unwrap();
    assert_eq!(&out[..n], authentic.as_slice());
    assert_eq!(fetcher.fetches.load(Ordering::SeqCst), 1, "must fall back to remote after corrupt tmp candidate");
    assert!(!tmp_dir.join("dc_corrupt_cand").exists(), "rejected tmp candidate must be unlinked (T4)");
    assert_eq!(cas.disk_cache_stats(), (0, 0));

    // 3. T5 (F6): Hydrating exclusively through local disk_cache updates approx_disk_bytes & triggers GC!
    cas.set_local_promoter(None);
    cas.set_local_disk_caches(vec![dc_root.clone()]);
    let mut ids = Vec::new();
    for i in 0..5u8 {
        let data = vec![i + 10; 20 * 1024]; // 5 * 20 KiB = 100 KiB > 48 KiB cap
        let bid = BlobId::from_bytes(&data);
        let hex = bid.hex();
        let p = dc_root.join("cas").join(&hex[0..2]).join(&hex);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, &data).unwrap();
        ids.push((bid, data));
    }
    for (bid, data) in &ids {
        let mut buf = vec![0u8; data.len()];
        let n = cas.read_slice_into(*bid, 0, &mut buf, &NoopFetcher).unwrap();
        assert_eq!(&buf[..n], data.as_slice());
    }
    assert_eq!(cas.disk_cache_stats(), (5, 100 * 1024));
    assert!(
        cas.evicted_stats().0 >= 1,
        "F6/T5: local disk_cache hydration must feed approx_disk_bytes and trigger LRU GC!"
    );

    // 4. F1: Rejected symlink candidate in tmp/ must NOT chmod its target before unlinking!
    let target_file = dir.0.join("symlink_target.txt");
    fs::write(&target_file, b"secret").unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&target_file, fs::Permissions::from_mode(0o400)).unwrap();
    struct SymlinkTmpPromoter {
        tmp_dir: PathBuf,
        target: PathBuf,
    }
    impl LocalCasPromoter for SymlinkTmpPromoter {
        fn stage_candidate(&self, _blob: BlobId) -> Option<String> {
            let name = "dc_symlink_cand".to_string();
            let _ = std::os::unix::fs::symlink(&self.target, self.tmp_dir.join(&name));
            Some(name)
        }
    }
    cas.set_local_disk_caches(Vec::new());
    cas.set_local_promoter(Some(Arc::new(SymlinkTmpPromoter {
        tmp_dir: tmp_dir.clone(),
        target: target_file.clone(),
    })));
    let miss_blob = BlobId::from_bytes(b"secret");
    assert_eq!(cas.read_slice_into(miss_blob, 0, &mut [0u8; 6], &NoopFetcher).unwrap_err(), FsError::NotFound);
    assert!(!tmp_dir.join("dc_symlink_cand").exists(), "rejected symlink candidate must be unlinked");
    assert_eq!(
        fs::metadata(&target_file).unwrap().permissions().mode() & 0o777,
        0o400,
        "F1: rejecting symlink candidate must NOT chmod symlink target!"
    );

    // 5. T6 (F6): Concurrent publishers + concurrent GC runs never lose/corrupt verified reads.
    let cas_gc = Arc::new(CasStore::open(dir.0.join("cas_conc_gc")).unwrap().with_max_bytes(40 * 1024));
    let bar = Arc::new(std::sync::Barrier::new(5));
    let mut threads = Vec::new();
    for t in 0..4u8 {
        let c = Arc::clone(&cas_gc);
        let b = Arc::clone(&bar);
        threads.push(std::thread::spawn(move || {
            b.wait();
            for j in 0..12u8 {
                let payload = vec![t.wrapping_mul(17).wrapping_add(j); 8 * 1024];
                let id = c.put_bytes(&payload).unwrap();
                // Re-read may either hit local CAS or observe eviction (NotFound from NoopFetcher),
                // but MUST NEVER return corrupt bytes!
                if let Ok(got) = c.read_slice(id, 0, payload.len(), &NoopFetcher) {
                    assert_eq!(got, payload);
                }
            }
        }));
    }
    {
        let c = Arc::clone(&cas_gc);
        let b = Arc::clone(&bar);
        threads.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..10 {
                let _ = c.gc_to_max_bytes(40 * 1024);
                std::thread::yield_now();
            }
        }));
    }
    for th in threads {
        th.join().unwrap();
    }
    // F6: Exact post-concurrency accounting verification — `approx_disk_bytes()` MUST equal the
    // exact byte sum of files remaining in `blobs/` on disk (zero double-count or lost update!).
    let mut actual_disk_bytes = 0u64;
    if let Ok(shards) = fs::read_dir(dir.0.join("cas_conc_gc/blobs")) {
        for shard in shards.flatten() {
            if let Ok(files) = fs::read_dir(shard.path()) {
                for f in files.flatten() {
                    if let Ok(m) = f.metadata()
                        && m.is_file()
                    {
                        actual_disk_bytes += m.len();
                    }
                }
            }
        }
    }
    assert_eq!(
        cas_gc.approx_disk_bytes(),
        actual_disk_bytes,
        "F6: approx_disk_bytes drifted from actual blobs/ size under concurrent publish + GC!"
    );

    // 6. Per-read source attribution: local CAS & disk-cache hits report `used_remote = false`,
    // while remote `Fetcher` reads report `used_remote = true` (zero global-counter race).
    let remote_payload = b"fetched-from-remote-source-test".to_vec();
    let mem_fetcher = Arc::new(MapFetcher::new(Duration::ZERO));
    let remote_bid = mem_fetcher.insert(remote_payload.clone());
    let cas_src = Arc::new(CasStore::open(dir.0.join("cas_src")).unwrap());
    let core_src = FsCore::new(Arc::clone(&cas_src), mem_fetcher, 501, 20);
    let v_src = core_src.create_view(b"v_src").unwrap();
    let v_src_root = core_src.lookup(2, b"v_src").unwrap().0;
    let _ = core_src.stage_file_batch(
        v_src,
        &[bazelfs::tcb::core::StageFileItem { rel_path: b"r.bin", blob: remote_bid, executable: false }],
    );
    let (ino_src, _) = core_src.lookup(v_src_root, b"r.bin").unwrap();
    let mut buf_src = vec![0u8; remote_payload.len()];
    let (n1, _, _, used_remote1) = core_src.read_into_with_source(ino_src, 0, &mut buf_src, false).unwrap();
    assert_eq!((n1, used_remote1), (remote_payload.len(), true));
    let (n2, _, _, used_remote2) = core_src.read_into_with_source(ino_src, 0, &mut buf_src, false).unwrap();
    assert_eq!((n2, used_remote2), (remote_payload.len(), false));
}

#[test]
fn t18_f10_bust_tracker_new_epoch_wait_never_consumes_prior_epoch_watermark() {
    let bt = Arc::new(bazelfs::ros::BustTracker::new());
    // Complete sequences 1..=100 in epoch 100.
    let seqs: Vec<u64> = (1..=100).collect();
    bt.complete_all(100, &seqs);

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        // Spawn an epoch-100 waiter sleeping on incomplete seq=101; when epoch 101 arrives via
        // `wait_for(101, &[1])`, the obsolete epoch-100 waiter MUST wake immediately with `false`!
        let bt_old = Arc::clone(&bt);
        let old_waiter = tokio::spawn(async move {
            let t0 = std::time::Instant::now();
            let ok = bt_old.wait_for(100, &[101]).await;
            (ok, t0.elapsed())
        });
        tokio::time::sleep(Duration::from_millis(15)).await;

        let bt_bg = Arc::clone(&bt);
        let waiter = tokio::spawn(async move {
            // Wait for seq=1 in NEW epoch 101 BEFORE epoch 101 has completed seq=1!
            let t0 = std::time::Instant::now();
            let ok = bt_bg.wait_for(101, &[1]).await;
            (ok, t0.elapsed())
        });
        let (old_ok, old_dt) = old_waiter.await.unwrap();
        assert!(!old_ok, "F10: obsolete epoch-100 waiter must return false");
        assert!(old_dt < Duration::from_secs(2), "F10: obsolete waiter must wake immediately on epoch advance, took {old_dt:?}");

        tokio::time::sleep(Duration::from_millis(35)).await;
        assert!(!waiter.is_finished(), "F10: epoch 101 wait_for([1]) falsely consumed epoch 100 watermark!");
        bt.complete_all(101, &[1]);
        let (ok, dt) = waiter.await.unwrap();
        assert!(ok && dt >= Duration::from_millis(30));
    });
}
