//! Offline deterministic Rust TCB microbenchmark & asymptotic scaling gate.
//!
//! Runs automatically in `cargo test --workspace --release` and GitHub Actions CI
//! (requires NO mounted FSKit volume), catching $O(N^2)$ regressions and hot-path
//! blowups before code ever reaches `/Applications/bazel.fskit.app`.
//!
//! Set `BAZELFS_TCB_BENCH_JSON=/path/to/out.json` to emit machine-readable metrics
//! consumed by `./scripts/bench.sh` for per-commit tracking.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use bazelfs::tcb::cas::{CasStore, NoopFetcher};
use bazelfs::tcb::core::{FsCore, StageFileItem};

struct CleanupDir(PathBuf);
impl Drop for CleanupDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn tmp_dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "bazelfs_tcb_bench_{}_{}_{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&p);
    fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn bench_tcb_hot_paths_and_scaling_gate() {
    let dir = CleanupDir(tmp_dir("gate"));
    let cas = Arc::new(CasStore::open(&dir.0).unwrap());
    let core = FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20);

    let small_blob = cas.put_bytes(b"rlib_stub_payload_for_tcb_bench").unwrap();
    let one_mib_blob = cas.put_bytes(&vec![0x5Au8; 1024 * 1024]).unwrap();

    // 1. stage_file_batch scaling: 2,000 vs 10,000 sc-rs-shaped artifacts (100 crates x N/100 files).
    let stage_n = |view_name: &[u8], n: usize| -> f64 {
        let vid = core.create_view(view_name).unwrap();
        let paths: Vec<Vec<u8>> = (0..n)
            .map(|i| format!("linux_amd64/bin/crates/crate_{:03}/lib_{i:05}.rlib", i % 100).into_bytes())
            .collect();
        let items: Vec<StageFileItem<'_>> = paths
            .iter()
            .map(|p| StageFileItem { rel_path: p, blob: small_blob, executable: false })
            .collect();
        let t0 = Instant::now();
        let out = core.stage_file_batch(vid, &items);
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert!(out.results.iter().all(|r| r.is_ok()));
        core.drop_view(vid).unwrap();
        ms
    };

    // Warmup once, then measure 2k vs 10k (5x scale).
    let _ = stage_n(b"warm", 500);
    let stage_2k_ms = stage_n(b"s2k", 2_000);
    let stage_10k_ms = stage_n(b"s10k", 10_000);
    let stage_scale_ratio = stage_10k_ms / stage_2k_ms.max(0.05);

    // Build a 10k-file view + 500-entry flat dir + 1 MiB file for remaining microbenches.
    let vid = core.create_view(b"bench_v").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"bench_v").unwrap();
    let flat_paths: Vec<Vec<u8>> = (0..500)
        .map(|i| format!("flat/art_{i:04}.rlib").into_bytes())
        .collect();
    let flat_items: Vec<StageFileItem<'_>> = flat_paths
        .iter()
        .map(|p| StageFileItem { rel_path: p, blob: small_blob, executable: false })
        .collect();
    assert!(core.stage_file_batch(vid, &flat_items).results.iter().all(|r| r.is_ok()));
    let (flat_dir, _) = core.lookup(vdir, b"flat").unwrap();
    let big_ino = core.stage_file_tracked(vid, b"big_1mib.bin", one_mib_blob, false).unwrap().ino;

    // 2. lookup_published + release_owner hot path (10,000 ops).
    let names_500: Vec<Vec<u8>> = (0..500).map(|i| format!("art_{i:04}.rlib").into_bytes()).collect();
    let t0 = Instant::now();
    for i in 0..10_000usize {
        let (ino, _) = core.lookup_published(flat_dir, &names_500[i % 500]).unwrap();
        core.release_owner(ino);
    }
    let lookup_pub_us = t0.elapsed().as_secs_f64() * 1e6 / 10_000.0;

    // 3. readdir_names(500) with dots (200 full directory enumerations).
    let t0 = Instant::now();
    for _ in 0..200 {
        let mut cookie = 0u64;
        let mut count = 0usize;
        loop {
            let (entries, eof, _) = core.readdir_names(flat_dir, cookie, 64, true).unwrap();
            if let Some(last) = entries.last() {
                cookie = last.cookie;
            }
            count += entries.len();
            if eof || entries.is_empty() {
                break;
            }
        }
        assert_eq!(count, 502);
    }
    let readdir_500_us = t0.elapsed().as_secs_f64() * 1e6 / 200.0;

    // 4. Direct local read_into(1 MiB) (50 reads into pre-allocated buffer).
    let mut read_buf = vec![0u8; 1024 * 1024];
    let t0 = Instant::now();
    for _ in 0..50 {
        let (n, eof, _) = core.read_into(big_ino, 0, &mut read_buf, true).unwrap();
        assert_eq!(n, 1024 * 1024);
        assert!(eof);
    }
    let read_1m_into_us = t0.elapsed().as_secs_f64() * 1e6 / 50.0;

    // 5. create_published + rename_expected + remove_expected + release_owner (1,000 cycles).
    let (mut_dir, _) = core.mkdir(vdir, b"mut", 0o755).unwrap();
    let t0 = Instant::now();
    for i in 0..1_000usize {
        let a = format!("f_{i}.tmp");
        let b = format!("f_{i}.dst");
        let (ino, _, _) = core.create_published(mut_dir, a.as_bytes(), 0o644).unwrap();
        core.rename_expected(mut_dir, a.as_bytes(), Some(ino), mut_dir, b.as_bytes(), Some(None))
            .unwrap();
        core.remove_expected(mut_dir, b.as_bytes(), Some(ino)).unwrap();
        core.release_owner(ino);
    }
    let mut_cycle_us = t0.elapsed().as_secs_f64() * 1e6 / 1_000.0;

    core.check_invariants().unwrap();
    core.drop_view(vid).unwrap();

    eprintln!(
        "\n=== Offline TCB Microbench & Scaling Gate ===\n\
         \x20 stage_file_batch 2k / 10k : {stage_2k_ms:.2} ms / {stage_10k_ms:.2} ms (ratio={stage_scale_ratio:.2}x for 5x input)\n\
         \x20 lookup_pub+release (10k)  : {lookup_pub_us:.2} us/op\n\
         \x20 readdir_names 500 (200x)  : {readdir_500_us:.1} us/call\n\
         \x20 read_into 1 MiB (50x)     : {read_1m_into_us:.1} us/call ({:.1} GiB/s)\n\
         \x20 create+rename+rm (1k)     : {mut_cycle_us:.2} us/cycle",
        (1024.0 * 1024.0) / (read_1m_into_us * 1e-6) / (1024.0 * 1024.0 * 1024.0)
    );

    if let Ok(json_path) = std::env::var("BAZELFS_TCB_BENCH_JSON") {
        let payload = format!(
            "{{\"stage_2k_ms\":{stage_2k_ms:.3},\"stage_10k_ms\":{stage_10k_ms:.3},\
             \"stage_scale_ratio\":{stage_scale_ratio:.3},\"lookup_pub_us\":{lookup_pub_us:.3},\
             \"readdir_500_us\":{readdir_500_us:.2},\"read_1m_into_us\":{read_1m_into_us:.2},\
             \"mut_cycle_us\":{mut_cycle_us:.3}}}"
        );
        fs::write(&json_path, payload).unwrap();
    }

    // Asymptotic & generous absolute regression gates (safe even on busy CI runners; catches O(N^2) or 10x blowups).
    assert!(
        stage_scale_ratio <= 8.5,
        "REGRESSION: stage_file_batch 5x scale ratio {stage_scale_ratio:.2}x exceeded 8.5x (superlinear!)"
    );
    assert!(
        stage_10k_ms <= 500.0,
        "REGRESSION: stage_file_batch(10k) took {stage_10k_ms:.1} ms (limit 500 ms)"
    );
    assert!(
        lookup_pub_us <= 50.0,
        "REGRESSION: lookup_published+release took {lookup_pub_us:.2} us/op (limit 50 us)"
    );
    assert!(
        readdir_500_us <= 500.0,
        "REGRESSION: readdir_names(500) took {readdir_500_us:.1} us/call (limit 500 us)"
    );
    assert!(
        read_1m_into_us <= 5_000.0,
        "REGRESSION: read_into(1 MiB) took {read_1m_into_us:.1} us/call (limit 5000 us)"
    );
    assert!(
        mut_cycle_us <= 150.0,
        "REGRESSION: create+rename+remove cycle took {mut_cycle_us:.2} us (limit 150 us)"
    );
}
