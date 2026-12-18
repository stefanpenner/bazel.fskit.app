//! Mechanical Verifier for Bazel 9.3.3 Remote Output Service (`bazel_output_service.BazelOutputService`)
//! over `devfs::tcb` + REv2 `ByteStream` remote cache (FSKit V3 architecture — zero NFS).

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use prost::Message;
use tonic::client::Grpc;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Endpoint;

use devfs::ros::bytestream_fetcher::{RemoteCasConfig, RemoteCasFetcher};
use devfs::ros::reapi_cache::{ReapiCacheServer, ReapiStore};
use devfs::ros::{
    blob_to_locator_any, BatchStatRequest, BatchStatResponse, BatchStatType, BazelRosService,
    CleanRequest, CleanResponse, FileArtifactLocator, FinalizeBuildRequest, FinalizeBuildResponse,
    ReDigest, RosServer, StageArtifact, StageArtifactsRequest, StageArtifactsResponse,
    StartBuildArgs, StartBuildRequest, StartBuildResponse,
};
use devfs::tcb::cas::{BlobId, CasStore};
use devfs::tcb::core::{FsCore, PathStat};

fn tmp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "devfs_ros_fskit_{tag}_{}_{nanos}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn ros_grpc_end_to_end_lazy_staging_bytestream_and_clean() {
    let base = tmp_dir("e2e");
    let cas_dir = base.join("cas");
    let mnt_prefix = base.join("fskit_mnt");

    // 1. Start in-process REv2 remote cache + RemoteCasFetcher (real gRPC ByteStream.Read client!).
    let reapi_store = Arc::new(ReapiStore::default());
    let reapi_srv = ReapiCacheServer::start(Arc::clone(&reapi_store)).unwrap();
    let reapi_uri = format!("grpc://127.0.0.1:{}", reapi_srv.addr().port());

    let mut blobs = Vec::new();
    for i in 0..20 {
        let payload = format!("artifact_{i:02}_payload_{}", "x".repeat(4096)).into_bytes();
        blobs.push((format!("darwin_arm64-fastbuild/bin/out_{i:02}.bin"), reapi_store.put_blob(payload)));
    }

    let cas = Arc::new(CasStore::open(&cas_dir).unwrap());
    let remote_fetcher = RemoteCasFetcher::new(RemoteCasConfig::default()).unwrap();
    let core = Arc::new(FsCore::new(Arc::clone(&cas), remote_fetcher.clone(), 501, 20));
    let svc = BazelRosService::new_with_remote(
        Arc::clone(&core),
        Arc::clone(&cas),
        Arc::clone(&remote_fetcher),
        mnt_prefix.clone(),
    );
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let ros_uri = format!("http://127.0.0.1:{}", ros.addr().port());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let view_suffix = rt.block_on(async {
        let ch = Endpoint::from_shared(ros_uri.clone()).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        // 2. StartBuild (passes remote_cache URI via StartBuildArgs -> configures RemoteCasFetcher dynamically!).
        let args_any = prost_types::Any {
            type_url: "type.googleapis.com/bazel_output_service_rev2.StartBuildArgs".into(),
            value: StartBuildArgs {
                remote_cache: reapi_uri.clone(),
                instance_name: String::new(),
                digest_function: 1,
            }
            .encode_to_vec(),
        };
        grpc.ready().await.unwrap();
        let start_resp: StartBuildResponse = grpc
            .unary(
                tonic::Request::new(StartBuildRequest {
                    version: 1,
                    output_base_id: "ob_scrs_slot1".into(),
                    build_id: "build-001".into(),
                    args: Some(args_any),
                    output_path_prefix: mnt_prefix.to_string_lossy().into_owned(),
                    output_path_aliases: Default::default(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(start_resp.output_path_suffix.starts_with("ob_scrs_slot1_"));

        // 3. StageArtifacts for all 20 blobs -> ZERO ByteStream downloads!
        let artifacts = blobs
            .iter()
            .map(|(p, b)| StageArtifact {
                path: p.clone(),
                locator: Some(blob_to_locator_any(*b)),
            })
            .collect();
        grpc.ready().await.unwrap();
        let stage_resp: StageArtifactsResponse = grpc
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: "build-001".into(),
                    artifacts,
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stage_resp.responses.len(), 20);
        assert!(stage_resp.responses.iter().all(|r| r.status.as_ref().unwrap().code == 0));
        assert_eq!(remote_fetcher.fetches(), 0, "StageArtifacts must fetch 0 bytes!");

        // 4. BatchStat returns exact SHA-256 locators from RAM with 0 fetches & 0 hashes!
        let hashes_before = cas.hash_ops();
        grpc.ready().await.unwrap();
        let stat_resp: BatchStatResponse = grpc
            .unary(
                tonic::Request::new(BatchStatRequest {
                    build_id: "build-001".into(),
                    paths: blobs.iter().map(|(p, _)| p.clone()).collect(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/BatchStat"),
                ProstCodec::<BatchStatRequest, BatchStatResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stat_resp.responses.len(), 20);
        assert_eq!(cas.hash_ops(), hashes_before, "BatchStat must do 0 hashes!");
        for (idx, item) in stat_resp.responses.iter().enumerate() {
            let Some(BatchStatType::File(f)) = item.stat.as_ref().and_then(|s| s.r#type.as_ref()) else {
                panic!("expected file stat for {idx}");
            };
            let loc = FileArtifactLocator::decode(f.locator.as_ref().unwrap().value.as_slice()).unwrap();
            assert_eq!(
                loc.digest,
                Some(ReDigest {
                    hash: blobs[idx].1.hex(),
                    size_bytes: blobs[idx].1.size as i64
                })
            );
        }
        start_resp.output_path_suffix
    });

    // 5. Read ONLY 2 files via FsCore (sync FSKit thread) -> EXACTLY 2 real ByteStream.Read RPCs!
    let (vdir, _) = core.lookup(core.root_ino(), view_suffix.as_bytes()).unwrap();
    let (d1, _) = core.lookup(vdir, b"darwin_arm64-fastbuild").unwrap();
    let (bin_dir, _) = core.lookup(d1, b"bin").unwrap();
    for idx in [0usize, 19usize] {
        let fname = format!("out_{idx:02}.bin");
        let (ino, _) = core.lookup(bin_dir, fname.as_bytes()).unwrap();
        // Verify native FSKit xattr digest works with 0 reads!
        assert_eq!(core.immutable_blob_id(ino).unwrap(), Some(blobs[idx].1));
        let (bytes, eof, _) = core.read(ino, 0, 8192).unwrap();
        assert!(eof);
        assert_eq!(BlobId::from_bytes(&bytes), blobs[idx].1);
    }
    assert_eq!(remote_fetcher.fetches(), 2, "must lazily fetch ONLY the 2 read blobs!");
    assert_eq!(reapi_store.bytestream_reads(), 2);

    // 6. FinalizeBuild + Clean -> drops view cleanly in O(1)!
    rt.block_on(async {
        let ch = Endpoint::from_shared(ros_uri).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let _: FinalizeBuildResponse = grpc
            .unary(
                tonic::Request::new(FinalizeBuildRequest {
                    build_id: "build-001".into(),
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
                tonic::Request::new(CleanRequest {
                    output_base_id: "ob_scrs_slot1".into(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
                ProstCodec::<CleanRequest, CleanResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
    });

    assert!(core.lookup(core.root_ino(), view_suffix.as_bytes()).is_err());
    assert!(matches!(core.stat_path(1, b"darwin_arm64-fastbuild/bin/out_00.bin"), Err(_)));
    let _ = PathStat::Dir;

    core.check_invariants().unwrap();
    ros.shutdown();
    reapi_srv.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
#[ignore]
fn live_neg_bust_bench() {
    let mnt = PathBuf::from(std::env::var("HOME").unwrap()).join("devfs/mnt");
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let suffix = rt.block_on(async {
        let ch = Endpoint::from_shared("http://127.0.0.1:8981").unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let r: StartBuildResponse = grpc.unary(
            tonic::Request::new(StartBuildRequest {
                version: 1,
                build_id: "neg-test-1".into(),
                output_base_id: "neg_test_ob".into(),
                output_path_prefix: mnt.to_string_lossy().into_owned(),
                output_path_aliases: Default::default(),
                args: None,
            }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
            ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
        ).await.unwrap().into_inner();
        r.output_path_suffix
    });
    let view = mnt.join(&suffix);
    let dir = view.join("d");
    fs::create_dir_all(&dir).unwrap();

    let blob = BlobId::from_bytes(b"hello world");
    let stage = |name: &str| {
        rt.block_on(async {
            let ch = Endpoint::from_shared("http://127.0.0.1:8981").unwrap().connect().await.unwrap();
            let mut grpc = Grpc::new(ch);
            grpc.ready().await.unwrap();
            let _: StageArtifactsResponse = grpc.unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: "neg-test-1".into(),
                    artifacts: vec![StageArtifact {
                        path: format!("d/{name}"),
                        locator: Some(blob_to_locator_any(blob)),
                    }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            ).await.unwrap().into_inner();
        });
    };

    let methods: [(&str, Box<dyn Fn(&std::path::Path, &std::path::Path)>); 6] = [
        ("none (control)", Box::new(|_, _| {})),
        ("open(file, O_CREAT|O_EXCL)", Box::new(|_d, f| {
            let _ = fs::OpenOptions::new().write(true).create_new(true).open(f);
        })),
        ("symlink(file) -> EEXIST", Box::new(|_d, f| {
            let _ = std::os::unix::fs::symlink("x", f);
        })),
        ("mkdir(file) -> EEXIST", Box::new(|_d, f| {
            let _ = fs::create_dir(f);
        })),
        ("unlink(nonexistent_sibling)", Box::new(|d, _| {
            let _ = fs::remove_file(d.join(".__nope"));
        })),
        ("chmod(dir, 0755)", Box::new(|d, _| {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(d, fs::Permissions::from_mode(0o755));
        })),
    ];

    for (idx, (label, op)) in methods.iter().enumerate() {
        let fname = format!("f_{idx}.bin");
        let fpath = dir.join(&fname);
        // 1. Poison XNU negative cache!
        assert!(fs::metadata(&fpath).is_err());
        // 2. Stage out-of-band directly on 8981!
        stage(&fname);
        // 3. Apply candidate bust & time it!
        let t0 = std::time::Instant::now();
        op(&dir, &fpath);
        let dt = t0.elapsed();
        let visible = fs::metadata(&fpath).is_ok();
        println!("{label:30} -> visible={visible:<5}  bust_time={:.3}ms", dt.as_secs_f64() * 1000.0);
    }

    // Cleanup test view
    rt.block_on(async {
        let ch = Endpoint::from_shared("http://127.0.0.1:8981").unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let _: CleanResponse = grpc.unary(
            tonic::Request::new(CleanRequest { output_base_id: "neg_test_ob".into() }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
            ProstCodec::<CleanRequest, CleanResponse>::default(),
        ).await.unwrap().into_inner();
    });
}
