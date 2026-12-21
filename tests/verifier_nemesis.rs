//! Jepsen-style Nemesis fault-injection verifiers for `bazelfs` TCB (`FsCore` + `CasStore`).
//!
//! Runs deterministic, barrier/seed-controlled chaos nemeses concurrently with active VFS/ROS
//! workloads to verify linearizability, integrity, pinning, and crash/deadlock freedom.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use bazelfs::tcb::cas::{BlobId, CasStore, Fetcher};
use bazelfs::tcb::core::{FsCore, FsError, SetAttr};

struct TempDir(std::path::PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "bazelfs_nemesis_{tag}_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Fault-injecting remote fetcher: deterministically injects bit-flips, wrong-size payloads,
/// transient I/O failures, and yields before eventually delivering clean bytes.
struct ChaosFetcher {
    truth: Mutex<HashMap<BlobId, Vec<u8>>>,
    calls: AtomicU64,
    corrupt_injected: AtomicU64,
    io_injected: AtomicU64,
}

impl ChaosFetcher {
    fn new() -> Self {
        Self {
            truth: Mutex::new(HashMap::new()),
            calls: AtomicU64::new(0),
            corrupt_injected: AtomicU64::new(0),
            io_injected: AtomicU64::new(0),
        }
    }

    fn insert(&self, data: Vec<u8>) -> BlobId {
        let id = BlobId::from_bytes(&data);
        self.truth.lock().unwrap().insert(id, data);
        id
    }
}

impl Fetcher for ChaosFetcher {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError> {
        let n = self.calls.fetch_add(1, Ordering::Relaxed);
        thread::yield_now();
        let Some(clean) = self.truth.lock().unwrap().get(&blob).cloned() else {
            return Err(FsError::NotFound);
        };
        match n % 5 {
            0 => {
                // Inject 1-bit corruption (same length, wrong SHA-256).
                self.corrupt_injected.fetch_add(1, Ordering::Relaxed);
                let mut bad = clean;
                if let Some(first) = bad.first_mut() {
                    *first ^= 0x01;
                }
                Ok(bad)
            }
            1 => {
                // Inject wrong-size payload (truncated).
                self.corrupt_injected.fetch_add(1, Ordering::Relaxed);
                let mut short = clean;
                short.pop();
                Ok(short)
            }
            2 => {
                // Inject transient remote transport error.
                self.io_injected.fetch_add(1, Ordering::Relaxed);
                Err(FsError::Io("nemesis simulated RST_STREAM".into()))
            }
            _ => Ok(clean),
        }
    }
}

#[test]
fn nemesis_corrupt_flaky_and_wrong_size_fetcher_preserves_integrity_and_prior_state() {
    let tmp = TempDir::new("chaos_fetcher");
    let cas = Arc::new(CasStore::open_without_auto_gc(&tmp.0).unwrap());
    let fetcher = Arc::new(ChaosFetcher::new());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), fetcher.clone(), 501, 20));

    let view = core.create_view(b"v_chaos").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_chaos").unwrap().0;

    let mut payloads = BTreeMap::new();
    for i in 0..16u8 {
        let data = vec![i.wrapping_mul(17).wrapping_add(3); 256 + (i as usize) * 37];
        let id = fetcher.insert(data.clone());
        let name = format!("f_{i:02}.bin");
        core.stage_file_tracked(view, name.as_bytes(), id, false).unwrap();
        let (ino, _) = core.lookup(vroot, name.as_bytes()).unwrap();
        payloads.insert(ino, (id, data));
    }

    // 4 concurrent threads: readers + bogus-size CAS probers + CoW partial writers.
    let mut handles = Vec::new();
    for tid in 0..4u32 {
        let c = Arc::clone(&core);
        let cas_c = Arc::clone(&cas);
        let pmap = payloads.clone();
        handles.push(thread::spawn(move || {
            for round in 0..25u32 {
                for (&ino, (id, expected)) in &pmap {
                    if tid == 0 {
                        // Bogus-size CAS metadata nemesis must NEVER delete a valid canonical blob.
                        let bogus = BlobId { sha256: id.sha256, size: id.size + 99 };
                        assert!(!cas_c.contains_verified(bogus).unwrap());
                    } else if tid == 1 && round == 12 && (ino % 4 == 0) {
                        // Attempt CoW partial write under flaky/corrupt fetcher:
                        // must either fail cleanly (leaving immutable intact) or succeed cleanly.
                        if let Err(err) = c.write(ino, 4, b"PATCH") {
                            // Failed hydration must never leave partial corrupt state.
                            assert!(matches!(
                                err,
                                FsError::IntegrityMismatch | FsError::Io(_) | FsError::NotFound
                            ));
                        }
                    } else {
                        match c.read(ino, 0, expected.len() + 64) {
                            Ok((got, _, _)) => {
                                if ino % 4 == 0 {
                                    // Might have been cleanly patched at offset 4..9 by tid 1.
                                    let mut patched = expected.clone();
                                    patched[4..9].copy_from_slice(b"PATCH");
                                    assert!(
                                        got == *expected || got == patched,
                                        "tid={tid} round={round} ino={ino}: CORRUPT BYTES leaked!"
                                    );
                                } else {
                                    assert_eq!(
                                        got, *expected,
                                        "tid={tid} round={round} ino={ino}: CORRUPT BYTES leaked!"
                                    );
                                }
                            }
                            Err(FsError::IntegrityMismatch | FsError::Io(_) | FsError::NotFound) => {}
                            Err(other) => panic!("unexpected error under chaos fetcher: {other:?}"),
                        }
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert!(fetcher.corrupt_injected.load(Ordering::Relaxed) > 0, "nemesis must inject corruptions");
    assert!(fetcher.io_injected.load(Ordering::Relaxed) > 0, "nemesis must inject IO errors");
    core.check_invariants().unwrap();
}

#[test]
fn nemesis_aggressive_gc_and_4kib_spill_pressure_under_live_pinned_views() {
    let tmp = TempDir::new("gc_spill");
    let cas = Arc::new(CasStore::open_without_auto_gc(&tmp.0).unwrap());
    let fetcher = Arc::new(ChaosFetcher::new()); // Never actually needed if pinning holds!
    let core = Arc::new(FsCore::new(Arc::clone(&cas), fetcher.clone(), 501, 20).with_dirty_mem_limit(4096));

    let active_view = core.create_view(b"active").unwrap();
    let active_root = core.lookup(core.root_ino(), b"active").unwrap().0;

    // Seed 12 pinned blobs in active view + 12 unpinned garbage blobs in CAS.
    let mut pinned = Vec::new();
    for i in 0..12u8 {
        let data = vec![0xA0u8.wrapping_add(i); 8192];
        let id = cas.put_bytes(&data).unwrap();
        core.stage_file_tracked(active_view, format!("pin_{i:02}.bin").as_bytes(), id, false)
            .unwrap();
        let (ino, _) = core.lookup(active_root, format!("pin_{i:02}.bin").as_bytes()).unwrap();
        pinned.push((ino, id, data));
    }
    for i in 0..12u8 {
        let garbage = vec![0x30u8.wrapping_add(i); 8192];
        let _ = cas.put_bytes(&garbage).unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));

    // Nemesis thread: aggressively fires gc_to_max_bytes(0) + creates/drops ephemeral views!
    let cas_gc = Arc::clone(&cas);
    let core_gc = Arc::clone(&core);
    let stop_gc = Arc::clone(&stop);
    let nemesis = thread::spawn(move || {
        let mut iter = 0u64;
        while !stop_gc.load(Ordering::Relaxed) {
            let _ = cas_gc.gc_to_max_bytes(0);
            let name = format!("ephem_{iter}");
            if let Ok(vid) = core_gc.create_view(name.as_bytes()) {
                let _ = core_gc.drop_view(vid);
            }
            iter += 1;
            thread::yield_now();
        }
        iter
    });

    // Worker 1: continuously reads pinned blobs (MUST NEVER miss CAS or hit remote fetcher!).
    let c1 = Arc::clone(&core);
    let p1 = pinned.clone();
    let w_pin = thread::spawn(move || {
        for _ in 0..60 {
            for (ino, _id, expected) in &p1 {
                let (got, _, _) = c1.read_local_only(*ino, 0, expected.len()).unwrap();
                assert_eq!(got, *expected, "pinned blob evicted or corrupted under GC nemesis!");
            }
        }
    });

    // Worker 2: hammers dirty writes/truncates across the 4 KiB RAM->APFS spill threshold.
    let c2 = Arc::clone(&core);
    let w_spill = thread::spawn(move || {
        let (dino, _) = c2.create(active_root, b"spiller.bin", 0o644).unwrap();
        for round in 0..50u8 {
            let big = vec![round.wrapping_add(1); 10_000];
            c2.write(dino, 0, &big).unwrap();
            let (got, _, _) = c2.read(dino, 0, 12_000).unwrap();
            assert_eq!(got, big, "spilled dirty file mismatch at round {round}");
            c2.setattr(dino, SetAttr { size: Some(1234), ..Default::default() }).unwrap();
            let (shrunk, _, _) = c2.read(dino, 0, 12_000).unwrap();
            assert_eq!(shrunk, &big[..1234]);
        }
    });

    w_pin.join().unwrap();
    w_spill.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    let gc_cycles = nemesis.join().unwrap();
    assert!(gc_cycles > 0);
    assert_eq!(
        fetcher.calls.load(Ordering::Relaxed),
        0,
        "GC nemesis evicted a pinned blob and forced a remote fetch!"
    );
    core.check_invariants().unwrap();
}

#[test]
fn nemesis_concurrent_restage_shrink_rename_and_readdir_linearizability() {
    let tmp = TempDir::new("restage_linear");
    let cas = Arc::new(CasStore::open_without_auto_gc(&tmp.0).unwrap());
    let fetcher = Arc::new(ChaosFetcher::new());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), fetcher, 501, 20));

    let view = core.create_view(b"v_lin").unwrap();
    let vroot = core.lookup(core.root_ino(), b"v_lin").unwrap().0;

    let versions: Vec<(BlobId, Vec<u8>)> = [
        vec![0x11u8; 13],
        vec![0x22u8; 5],
        vec![0x33u8; 4096],
        vec![0x44u8; 29],
    ]
    .into_iter()
    .map(|v| (cas.put_bytes(&v).unwrap(), v))
    .collect();
    let valid_payloads: Vec<Vec<u8>> = versions.iter().map(|(_, v)| v.clone()).collect();

    core.stage_file_tracked(view, b"hot/target.bin", versions[0].0, false).unwrap();
    let (hot_dir, _) = core.lookup(vroot, b"hot").unwrap();
    let (mut_ino, _) = core.create(hot_dir, b"shrinker.bin", 0o644).unwrap();
    core.write(mut_ino, 0, &[0xEEu8; 64]).unwrap();

    let stop = Arc::new(AtomicBool::new(false));

    // Nemesis: rapidly replaces `hot/target.bin` across all 4 versions + flips build lifecycle.
    let c_nem = Arc::clone(&core);
    let vers_nem = versions.clone();
    let stop_nem = Arc::clone(&stop);
    let nemesis = thread::spawn(move || {
        let mut i = 0usize;
        while !stop_nem.load(Ordering::Relaxed) {
            let (blob, _) = &vers_nem[i % vers_nem.len()];
            c_nem.stage_file_tracked(view, b"hot/target.bin", *blob, i.is_multiple_of(2)).unwrap();
            if i.is_multiple_of(16) {
                c_nem.finalize_build_on_view(view, format!("b{i}"), true);
                let _ = c_nem.begin_build_on_view(view);
            }
            i += 1;
        }
    });

    // Reader thread: every lookup+read of `hot/target.bin` must observe one exact version (never torn!).
    let c_rd = Arc::clone(&core);
    let valid_rd = valid_payloads.clone();
    let w_read = thread::spawn(move || {
        for iter in 0..400 {
            if let Ok((ino, _)) = c_rd.lookup(hot_dir, b"target.bin") {
                match c_rd.read(ino, 0, 8192) {
                    Ok((bytes, _, _)) => {
                        assert!(
                            valid_rd.contains(&bytes),
                            "iter={iter}: TORN / MIXED payload during concurrent restage: len={} first={:?}",
                            bytes.len(),
                            bytes.first()
                        );
                    }
                    Err(FsError::Stale | FsError::NotFound) => {}
                    Err(e) => panic!("unexpected read err: {e:?}"),
                }
            }
        }
    });

    // Shrink-race thread pair: concurrent read vs truncate on `shrinker.bin`.
    let c_sh1 = Arc::clone(&core);
    let c_sh2 = Arc::clone(&core);
    let w_sh1 = thread::spawn(move || {
        for iter in 0..200 {
            c_sh1.write(mut_ino, 0, &[0xEEu8; 64]).unwrap();
            c_sh1.setattr(mut_ino, SetAttr { size: Some(12), ..Default::default() }).unwrap();
            if iter % 10 == 0 {
                let _ = c_sh1.readdir_names(hot_dir, 0, 16, true).unwrap();
            }
        }
    });
    let w_sh2 = thread::spawn(move || {
        for iter in 0..400 {
            let (bytes, _, _) = c_sh2.read(mut_ino, 0, 64).unwrap();
            assert!(
                bytes.iter().all(|&b| b == 0xEE) && (bytes.len() == 64 || bytes.len() == 12),
                "iter={iter}: fabricated byte during concurrent shrink! len={} bytes={bytes:02x?}",
                bytes.len()
            );
        }
    });

    w_read.join().unwrap();
    w_sh1.join().unwrap();
    w_sh2.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    nemesis.join().unwrap();
    core.check_invariants().unwrap();
}
