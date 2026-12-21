//! Apples-to-apples live benchmark comparing `bazel.fskit.app` (FSKit V3) against native APFS
//! on an identical `sc-rs`-shaped directory tree (15 top config dirs, 100 crate dirs x 100 `.rlib`s,
//! 500-file flat dir, 1 MiB binary).
//!
//! Run directly:
//!   cargo test --release --test bench_live_fskit_vs_apfs -- --ignored --nocapture
//! Or run & record into `benchmarks/history.jsonl` + `benchmarks/HISTORY.md`:
//!   ./scripts/bench.sh

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use tonic::client::Grpc;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Endpoint;

use bazelfs::ros::{
    blob_to_locator_any, CleanRequest, CleanResponse, FinalizeBuildRequest, FinalizeBuildResponse,
    StageArtifact, StageArtifactsRequest, StageArtifactsResponse, StartBuildRequest,
    StartBuildResponse,
};
use bazelfs::tcb::cas::CasStore;

struct TreeMetrics {
    ls15_cold_ms: f64,
    ls15_warm_ms: f64,
    eza15_cold_ms: Option<f64>,
    eza15_warm_ms: Option<f64>,
    ls500_cold_ms: f64,
    ls500_warm_ms: f64,
    eza500_cold_ms: Option<f64>,
    eza500_warm_ms: Option<f64>,
    find_entries: usize,
    find_cold_ms: f64,
    find_warm_ms: f64,
    lstat_1k_cold_us: f64,
    lstat_1k_warm_us: f64,
    lstat_10k_cold_us: f64,
    lstat_10k_warm_us: f64,
    readdir_500_us: f64,
    create_write_us: f64,
    unlink_us: f64,
    mkdir_us: f64,
    rmdir_us: f64,
    read_1m_cold_ms: f64,
    read_1m_warm_ms: f64,
    read_1m_warm_mibs: f64,
    digest_1m_sha256_us: f64,
    digest_1m_xattr_us: Option<f64>,
}

fn find_eza() -> Option<String> {
    for cand in ["/Users/stef/.local/bin/eza", "/opt/homebrew/bin/eza", "/usr/local/bin/eza"] {
        if Path::new(cand).is_file() {
            return Some(cand.to_string());
        }
    }
    let out = Command::new("/usr/bin/which").arg("eza").output().ok()?;
    if out.status.success() {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !s.is_empty() {
            return Some(s);
        }
    }
    None
}

fn run_cmd(prog: &str, args: &[&str]) -> (Duration, usize) {
    let t0 = Instant::now();
    let out = Command::new(prog).args(args).output().unwrap();
    let dt = t0.elapsed();
    assert!(
        out.status.success(),
        "{prog} {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines = out.stdout.iter().filter(|&&b| b == b'\n').count();
    (dt, lines)
}

fn measure_getxattr_us(path: &Path) -> Option<f64> {
    let py = format!(
        r#"
import ctypes, time
libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
buf = ctypes.create_string_buffer(64)
p = {:?}.encode("utf-8")
n = libc.getxattr(p, b"bazelfs.sha256", buf, 64, 0, 0)
assert n == 32, f"expected 32, got {{n}}"
t0 = time.perf_counter()
for _ in range(500):
    assert libc.getxattr(p, b"bazelfs.sha256", buf, 64, 0, 0) == 32
print(f"{{(time.perf_counter() - t0) * 1e6 / 500.0:.3f}}")
"#,
        path.to_string_lossy()
    );
    let out = Command::new("python3").args(["-c", &py]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout).trim().parse::<f64>().ok()
}

fn bench_tree(
    label: &str,
    root: &Path,
    files: &[PathBuf],
    flat_dir: &Path,
    big_file: &Path,
    eza_bin: Option<&str>,
    is_fskit: bool,
) -> TreeMetrics {
    let root_s = root.to_str().unwrap();
    let flat_s = flat_dir.to_str().unwrap();

    let (ls15_cold, n15) = run_cmd("/bin/ls", &[root_s]);
    let (ls15_warm, _) = run_cmd("/bin/ls", &[root_s]);
    let (eza15_cold_ms, eza15_warm_ms) = if let Some(eza) = eza_bin {
        let (c, _) = run_cmd(eza, &["-la", root_s]);
        let (w, _) = run_cmd(eza, &["-la", root_s]);
        (Some(c.as_secs_f64() * 1000.0), Some(w.as_secs_f64() * 1000.0))
    } else {
        (None, None)
    };

    let (ls500_cold, n500) = run_cmd("/bin/ls", &[flat_s]);
    let (ls500_warm, _) = run_cmd("/bin/ls", &[flat_s]);
    let (eza500_cold_ms, eza500_warm_ms) = if let Some(eza) = eza_bin {
        let (c, _) = run_cmd(eza, &["-la", flat_s]);
        let (w, _) = run_cmd(eza, &["-la", flat_s]);
        (Some(c.as_secs_f64() * 1000.0), Some(w.as_secs_f64() * 1000.0))
    } else {
        (None, None)
    };

    // find across entire sc-rs-shaped tree (cold 1st pass + warm 2nd pass)
    let (find_cold, find_entries) = run_cmd("/usr/bin/find", &[root_s]);
    let (find_warm, _) = run_cmd("/usr/bin/find", &[root_s]);

    // lstat 1k cold -> warm (first 1,000 leaf files, untouched by d_type-optimized find)
    let t0 = Instant::now();
    for p in &files[..1000] {
        let _ = fs::symlink_metadata(p).unwrap();
    }
    let lstat_1k_cold_us = t0.elapsed().as_secs_f64() * 1e6 / 1000.0;

    let t0 = Instant::now();
    for p in &files[..1000] {
        let _ = fs::symlink_metadata(p).unwrap();
    }
    let lstat_1k_warm_us = t0.elapsed().as_secs_f64() * 1e6 / 1000.0;

    // lstat remaining 9,000 cold + full 10,000 warm
    let t0 = Instant::now();
    for p in &files[1000..] {
        let _ = fs::symlink_metadata(p).unwrap();
    }
    let lstat_10k_cold_us = t0.elapsed().as_secs_f64() * 1e6 / (files.len() - 1000) as f64;

    let t0 = Instant::now();
    for p in files {
        let _ = fs::symlink_metadata(p).unwrap();
    }
    let lstat_10k_warm_us = t0.elapsed().as_secs_f64() * 1e6 / files.len() as f64;

    // readdir 500-entry flat dir (50x)
    let t0 = Instant::now();
    for _ in 0..50 {
        let cnt = fs::read_dir(flat_dir).unwrap().count();
        assert_eq!(cnt, 500);
    }
    let readdir_500_us = t0.elapsed().as_secs_f64() * 1e6 / 50.0;

    // Mutations (200x)
    let scratch = root.join("_bench_mut");
    fs::create_dir_all(&scratch).unwrap();
    let t0 = Instant::now();
    for i in 0..200 {
        fs::write(scratch.join(format!("tmp_{i:04}.o")), [0x42u8; 128]).unwrap();
    }
    let create_write_us = t0.elapsed().as_secs_f64() * 1e6 / 200.0;

    let t0 = Instant::now();
    for i in 0..200 {
        fs::remove_file(scratch.join(format!("tmp_{i:04}.o"))).unwrap();
    }
    let unlink_us = t0.elapsed().as_secs_f64() * 1e6 / 200.0;

    let t0 = Instant::now();
    for i in 0..200 {
        fs::create_dir(scratch.join(format!("dir_{i:04}"))).unwrap();
    }
    let mkdir_us = t0.elapsed().as_secs_f64() * 1e6 / 200.0;

    let t0 = Instant::now();
    for i in 0..200 {
        fs::remove_dir(scratch.join(format!("dir_{i:04}"))).unwrap();
    }
    let rmdir_us = t0.elapsed().as_secs_f64() * 1e6 / 200.0;
    let _ = fs::remove_dir(&scratch);

    // Read 1 MiB (cold + 50x warm UBC)
    let t0 = Instant::now();
    let b1 = fs::read(big_file).unwrap();
    let read_1m_cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(b1.len(), 1024 * 1024);

    let t0 = Instant::now();
    for _ in 0..50 {
        let b = fs::read(big_file).unwrap();
        std::hint::black_box(b.len());
    }
    let dt_warm = t0.elapsed();
    let read_1m_warm_ms = dt_warm.as_secs_f64() * 1000.0 / 50.0;
    let read_1m_warm_mibs = 50.0 / dt_warm.as_secs_f64();

    // 1 MiB digest: read+sha256 (50x) + getxattr("bazelfs.sha256") on bazelfs
    let t0 = Instant::now();
    for _ in 0..50 {
        let bytes = fs::read(big_file).unwrap();
        let dig = Sha256::digest(&bytes);
        std::hint::black_box(dig);
    }
    let digest_1m_sha256_us = t0.elapsed().as_secs_f64() * 1e6 / 50.0;
    let digest_1m_xattr_us = if is_fskit { measure_getxattr_us(big_file) } else { None };

    let m = TreeMetrics {
        ls15_cold_ms: ls15_cold.as_secs_f64() * 1000.0,
        ls15_warm_ms: ls15_warm.as_secs_f64() * 1000.0,
        eza15_cold_ms,
        eza15_warm_ms,
        ls500_cold_ms: ls500_cold.as_secs_f64() * 1000.0,
        ls500_warm_ms: ls500_warm.as_secs_f64() * 1000.0,
        eza500_cold_ms,
        eza500_warm_ms,
        find_entries,
        find_cold_ms: find_cold.as_secs_f64() * 1000.0,
        find_warm_ms: find_warm.as_secs_f64() * 1000.0,
        lstat_1k_cold_us,
        lstat_1k_warm_us,
        lstat_10k_cold_us,
        lstat_10k_warm_us,
        readdir_500_us,
        create_write_us,
        unlink_us,
        mkdir_us,
        rmdir_us,
        read_1m_cold_ms,
        read_1m_warm_ms,
        read_1m_warm_mibs,
        digest_1m_sha256_us,
        digest_1m_xattr_us,
    };

    println!("\n=== {label} ===");
    println!("  /bin/ls top ({n15} entries)  : cold={:.2} ms | warm={:.2} ms", m.ls15_cold_ms, m.ls15_warm_ms);
    if let (Some(c), Some(w)) = (m.eza15_cold_ms, m.eza15_warm_ms) {
        println!("  eza -la top ({n15} entries)  : cold={c:.2} ms | warm={w:.2} ms");
    }
    println!("  /bin/ls flat ({n500} entries): cold={:.2} ms | warm={:.2} ms", m.ls500_cold_ms, m.ls500_warm_ms);
    if let (Some(c), Some(w)) = (m.eza500_cold_ms, m.eza500_warm_ms) {
        println!("  eza -la flat ({n500} entries): cold={c:.2} ms | warm={w:.2} ms");
    }
    println!(
        "  find ({} entries)      : cold={:.2} ms ({:.0}/s) | warm={:.2} ms ({:.0}/s)",
        m.find_entries,
        m.find_cold_ms,
        m.find_entries as f64 / (m.find_cold_ms / 1000.0),
        m.find_warm_ms,
        m.find_entries as f64 / (m.find_warm_ms / 1000.0),
    );
    println!(
        "  lstat (us/op)            : 1k cold={:.1} warm={:.2} | 10k cold={:.1} warm={:.2}",
        m.lstat_1k_cold_us, m.lstat_1k_warm_us, m.lstat_10k_cold_us, m.lstat_10k_warm_us
    );
    println!("  readdir 500-entry        : {:.1} us/call", m.readdir_500_us);
    println!(
        "  mut 200x (us/op)         : create+write={:.1} | unlink={:.1} | mkdir={:.1} | rmdir={:.1}",
        m.create_write_us, m.unlink_us, m.mkdir_us, m.rmdir_us
    );
    println!(
        "  read 1 MiB               : cold={:.2} ms | warm={:.2} ms ({:.0} MiB/s)",
        m.read_1m_cold_ms, m.read_1m_warm_ms, m.read_1m_warm_mibs
    );
    match m.digest_1m_xattr_us {
        Some(x) => println!(
            "  1 MiB digest             : getxattr(bazelfs.sha256)={x:.1} us | read+sha256={:.1} us",
            m.digest_1m_sha256_us
        ),
        None => println!("  1 MiB digest             : read+sha256={:.1} us", m.digest_1m_sha256_us),
    }
    m
}

fn opt_f64_json(v: Option<f64>) -> String {
    match v {
        Some(x) => format!("{x:.3}"),
        None => "null".to_string(),
    }
}

fn metrics_to_json(m: &TreeMetrics) -> String {
    format!(
        concat!(
            "{{",
            "\"ls15_cold_ms\":{:.3},\"ls15_warm_ms\":{:.3},",
            "\"eza15_cold_ms\":{},\"eza15_warm_ms\":{},",
            "\"ls500_cold_ms\":{:.3},\"ls500_warm_ms\":{:.3},",
            "\"eza500_cold_ms\":{},\"eza500_warm_ms\":{},",
            "\"find_entries\":{},\"find_cold_ms\":{:.3},\"find_warm_ms\":{:.3},",
            "\"lstat_1k_cold_us\":{:.3},\"lstat_1k_warm_us\":{:.3},",
            "\"lstat_10k_cold_us\":{:.3},\"lstat_10k_warm_us\":{:.3},",
            "\"readdir_500_us\":{:.3},",
            "\"create_write_us\":{:.3},\"unlink_us\":{:.3},\"mkdir_us\":{:.3},\"rmdir_us\":{:.3},",
            "\"read_1m_cold_ms\":{:.3},\"read_1m_warm_ms\":{:.3},\"read_1m_warm_mibs\":{:.1},",
            "\"digest_1m_sha256_us\":{:.3},\"digest_1m_xattr_us\":{}",
            "}}"
        ),
        m.ls15_cold_ms,
        m.ls15_warm_ms,
        opt_f64_json(m.eza15_cold_ms),
        opt_f64_json(m.eza15_warm_ms),
        m.ls500_cold_ms,
        m.ls500_warm_ms,
        opt_f64_json(m.eza500_cold_ms),
        opt_f64_json(m.eza500_warm_ms),
        m.find_entries,
        m.find_cold_ms,
        m.find_warm_ms,
        m.lstat_1k_cold_us,
        m.lstat_1k_warm_us,
        m.lstat_10k_cold_us,
        m.lstat_10k_warm_us,
        m.readdir_500_us,
        m.create_write_us,
        m.unlink_us,
        m.mkdir_us,
        m.rmdir_us,
        m.read_1m_cold_ms,
        m.read_1m_warm_ms,
        m.read_1m_warm_mibs,
        m.digest_1m_sha256_us,
        opt_f64_json(m.digest_1m_xattr_us),
    )
}

#[test]
#[ignore]
fn bench_live_fskit_vs_apfs_sc_rs_tree() {
    let home = std::env::var("HOME").unwrap();
    let mnt = std::env::var("BAZELFS_MNT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(&home).join(".bazel/mnt"));
    let cas_root = std::env::var("BAZELFS_CAS")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(&home).join(".bazel/cas"));
    assert!(mnt.exists(), "bazelfs mount missing at {}", mnt.display());

    let cas = CasStore::open(&cas_root).unwrap();
    let small_payload = vec![0xABu8; 4096];
    let big_payload: Vec<u8> = (0..(1024 * 1024)).map(|i| (i % 251) as u8).collect();
    let small_blob = cas.put_bytes(&small_payload).unwrap();
    let big_blob = cas.put_bytes(&big_payload).unwrap();

    let top_dirs = [
        "_tmp",
        "darwin_arm64-opt-ST-80b5dcc3d9f7",
        "linux_amd64_node-fastbuild",
        "linux_amd64_node-fastbuild-ST-7413e6f49466",
        "linux_amd64_node-opt-exec",
        "linux_amd64_node-opt-exec-ST-394c4278a3d0",
        "linux_amd64_node-opt-ST-c4120c40f2fe",
        "wasm32_unknown-fastbuild",
        "wasm32_unknown-fastbuild-ST-7413e6f49466",
        "wasm32_unknown-opt",
        "wasm32_unknown-opt-ST-0d1f6375556e",
        "wasm32_unknown-opt-ST-3b47159b9a94",
        "windows_amd64_node-fastbuild-ST-2803feb7412a",
    ];
    let mut rel_files = Vec::with_capacity(10_000);
    for c in 0..100 {
        for f in 0..100 {
            rel_files.push(format!(
                "darwin_arm64-opt-ST-80b5dcc3d9f7/bin/crates/crate_{c:03}/obj_{f:03}.rlib"
            ));
        }
    }
    let mut flat_rels = Vec::with_capacity(500);
    for i in 0..500 {
        flat_rels.push(format!("linux_amd64_node-fastbuild/bin/flat500/art_{i:04}.rlib"));
    }

    // 1. Stage via live Bazel ROS
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let ob_id = format!("bench_scrs_{}", std::process::id());
    let (view_root, stage_ms, staged_count) = rt.block_on(async {
        let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let start: StartBuildResponse = grpc
            .unary(
                tonic::Request::new(StartBuildRequest {
                    version: 1,
                    output_base_id: ob_id.clone(),
                    build_id: format!("{ob_id}-b1"),
                    args: None,
                    output_path_prefix: mnt.to_string_lossy().into_owned(),
                    output_path_aliases: Default::default(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();

        let mut all_arts = Vec::with_capacity(10_520);
        for d in &top_dirs {
            all_arts.push(StageArtifact {
                path: format!("{d}/.keep"),
                locator: Some(blob_to_locator_any(small_blob)),
            });
        }
        all_arts.push(StageArtifact {
            path: "stable-status.txt".into(),
            locator: Some(blob_to_locator_any(small_blob)),
        });
        all_arts.push(StageArtifact {
            path: "volatile-status.txt".into(),
            locator: Some(blob_to_locator_any(small_blob)),
        });
        for p in &rel_files {
            all_arts.push(StageArtifact {
                path: p.clone(),
                locator: Some(blob_to_locator_any(small_blob)),
            });
        }
        for p in &flat_rels {
            all_arts.push(StageArtifact {
                path: p.clone(),
                locator: Some(blob_to_locator_any(small_blob)),
            });
        }
        all_arts.push(StageArtifact {
            path: "darwin_arm64-opt-ST-80b5dcc3d9f7/bin/starlift".into(),
            locator: Some(blob_to_locator_any(big_blob)),
        });

        let t_stage = Instant::now();
        for chunk in all_arts.chunks(2000) {
            grpc.ready().await.unwrap();
            let _: StageArtifactsResponse = grpc
                .unary(
                    tonic::Request::new(StageArtifactsRequest {
                        build_id: format!("{ob_id}-b1"),
                        artifacts: chunk.to_vec(),
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                    ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
        }
        let ms = t_stage.elapsed().as_secs_f64() * 1000.0;
        println!("Staged {} artifacts via ROS StageArtifacts in {ms:.2} ms", all_arts.len());
        (mnt.join(&start.output_path_suffix), ms, all_arts.len())
    });

    // 2. Materialize identical tree on APFS
    let apfs_root = std::env::temp_dir().join(format!("apfs_scrs_bench_{}", std::process::id()));
    let _ = fs::remove_dir_all(&apfs_root);
    let t_apfs = Instant::now();
    for d in &top_dirs {
        fs::create_dir_all(apfs_root.join(d)).unwrap();
        fs::write(apfs_root.join(d).join(".keep"), &small_payload).unwrap();
    }
    fs::write(apfs_root.join("stable-status.txt"), &small_payload).unwrap();
    fs::write(apfs_root.join("volatile-status.txt"), &small_payload).unwrap();
    for c in 0..100 {
        fs::create_dir_all(
            apfs_root.join(format!("darwin_arm64-opt-ST-80b5dcc3d9f7/bin/crates/crate_{c:03}")),
        )
        .unwrap();
    }
    for p in &rel_files {
        fs::write(apfs_root.join(p), &small_payload).unwrap();
    }
    fs::create_dir_all(apfs_root.join("linux_amd64_node-fastbuild/bin/flat500")).unwrap();
    for p in &flat_rels {
        fs::write(apfs_root.join(p), &small_payload).unwrap();
    }
    fs::write(apfs_root.join("darwin_arm64-opt-ST-80b5dcc3d9f7/bin/starlift"), &big_payload).unwrap();
    let apfs_materialize_ms = t_apfs.elapsed().as_secs_f64() * 1000.0;
    println!("Materialized {staged_count} files on APFS in {apfs_materialize_ms:.2} ms");

    let eza_bin = find_eza();
    let fskit_files: Vec<PathBuf> = rel_files.iter().map(|r| view_root.join(r)).collect();
    let apfs_files: Vec<PathBuf> = rel_files.iter().map(|r| apfs_root.join(r)).collect();

    let fskit_m = bench_tree(
        "bazelfs (FSKit V3)",
        &view_root,
        &fskit_files,
        &view_root.join("linux_amd64_node-fastbuild/bin/flat500"),
        &view_root.join("darwin_arm64-opt-ST-80b5dcc3d9f7/bin/starlift"),
        eza_bin.as_deref(),
        true,
    );
    let apfs_m = bench_tree(
        "APFS (native NVMe)",
        &apfs_root,
        &apfs_files,
        &apfs_root.join("linux_amd64_node-fastbuild/bin/flat500"),
        &apfs_root.join("darwin_arm64-opt-ST-80b5dcc3d9f7/bin/starlift"),
        eza_bin.as_deref(),
        false,
    );

    if let Ok(json_path) = std::env::var("BAZELFS_BENCH_JSON") {
        let payload = format!(
            "{{\"staged_count\":{staged_count},\"stage_artifacts_ms\":{stage_ms:.3},\"apfs_materialize_ms\":{apfs_materialize_ms:.3},\"bazelfs\":{},\"apfs\":{}}}\n",
            metrics_to_json(&fskit_m),
            metrics_to_json(&apfs_m),
        );
        fs::write(&json_path, payload).unwrap();
    }

    // Cleanup BOTH cleanly
    let _ = fs::remove_dir_all(&apfs_root);
    rt.block_on(async {
        let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let _: FinalizeBuildResponse = grpc
            .unary(
                tonic::Request::new(FinalizeBuildRequest {
                    build_id: format!("{ob_id}-b1"),
                    build_successful: true,
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
                ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        grpc.ready().await.unwrap();
        let _: CleanResponse = grpc
            .unary(
                tonic::Request::new(CleanRequest { output_base_id: ob_id }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
                ProstCodec::<CleanRequest, CleanResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
    });
}
