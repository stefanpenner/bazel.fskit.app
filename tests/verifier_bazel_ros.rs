//! Mechanical Verifier for Bazel 9.3+ Remote Output Service (`bazel_output_service.BazelOutputService`)
//! over `bazelfs::tcb` + REv2 `ByteStream` remote cache (FSKit V3 architecture — zero NFS).

use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::body::BoxBody;
use tonic::client::Grpc;
use tonic::codec::ProstCodec;
use tonic::codegen::http::{uri::PathAndQuery, Request, Response};
use tonic::server::{Grpc as ServerGrpc, NamedService, ServerStreamingService};
use tonic::transport::{Endpoint, Server};
use tonic::Status;

use bazelfs::ros::bytestream_fetcher::{RemoteCasConfig, RemoteCasFetcher};
use bazelfs::ros::{
    blob_to_locator_any, BatchStatRequest, BatchStatResponse, BatchStatType, BazelRosService,
    CleanRequest, CleanResponse, FileArtifactLocator, FinalizeBuildRequest, FinalizeBuildResponse,
    ReDigest, RosServer, StageArtifact, StageArtifactsRequest, StageArtifactsResponse,
    StartBuildArgs, StartBuildRequest, StartBuildResponse,
};
use bazelfs::tcb::cas::{BlobId, CasStore};
use bazelfs::tcb::core::{FsCore, PathStat};

// ---- Minimal 55-line in-process REv2 ByteStream/Read mock (replaces 602-line reapi_cache.rs) ----

#[derive(Clone, PartialEq, Message)]
struct BsReadReq {
    #[prost(string, tag = "1")] resource_name: String,
    #[prost(int64, tag = "2")] read_offset: i64,
    #[prost(int64, tag = "3")] read_limit: i64,
}
#[derive(Clone, PartialEq, Message)]
struct BsReadResp { #[prost(bytes = "vec", tag = "10")] data: Vec<u8> }

#[derive(Default)]
struct MockByteStream {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
    reads: AtomicUsize,
}
impl MockByteStream {
    fn put(&self, data: Vec<u8>) -> BlobId {
        let id = BlobId::from_bytes(&data);
        self.blobs.lock().unwrap().insert(id.hex(), data);
        id
    }
    fn reads(&self) -> usize { self.reads.load(Ordering::SeqCst) }
}

#[derive(Clone)]
struct MockBsSvc(Arc<MockByteStream>);
impl NamedService for MockBsSvc { const NAME: &'static str = "google.bytestream.ByteStream"; }
impl ServerStreamingService<BsReadReq> for MockBsSvc {
    type Response = BsReadResp;
    type ResponseStream = ReceiverStream<Result<BsReadResp, Status>>;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<BsReadReq>) -> Self::Future {
        let store = Arc::clone(&self.0);
        Box::pin(async move {
            store.reads.fetch_add(1, Ordering::SeqCst);
            let res = request.into_inner().resource_name;
            let hash = res.split("blobs/").nth(1).and_then(|s| s.split('/').next()).unwrap_or("");
            let data = store.blobs.lock().unwrap().get(hash).cloned()
                .ok_or_else(|| Status::not_found(format!("missing {hash}")))?;
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let _ = tx.send(Ok(BsReadResp { data })).await;
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        })
    }
}
impl tonic::codegen::Service<Request<BoxBody>> for MockBsSvc {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let svc = self.clone();
        Box::pin(async move {
            Ok(ServerGrpc::new(ProstCodec::default()).server_streaming(svc, req).await)
        })
    }
}

fn start_mock_bytestream(store: Arc<MockByteStream>) -> (SocketAddr, oneshot::Sender<()>, tokio::runtime::Runtime) {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let (addr, tx) = rt.block_on(async move {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let _ = Server::builder().add_service(MockBsSvc(store))
                .serve_with_incoming_shutdown(TcpListenerStream::new(l), async { let _ = rx.await; }).await;
        });
        (addr, tx)
    });
    (addr, tx, rt)
}

fn tmp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "bazelfs_ros_fskit_{tag}_{}_{nanos}_{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn ros_grpc_end_to_end_lazy_staging_bytestream_and_clean() {
    let base = tmp_dir("e2e");
    let cas_dir = base.join("cas");
    let mnt_prefix = base.join("fskit_mnt");

    let bs_store = Arc::new(MockByteStream::default());
    let (bs_addr, bs_tx, bs_rt) = start_mock_bytestream(Arc::clone(&bs_store));
    let reapi_uri = format!("grpc://127.0.0.1:{}", bs_addr.port());

    let mut blobs = Vec::new();
    for i in 0..20 {
        let payload = format!("artifact_{i:02}_payload_{}", "x".repeat(4096)).into_bytes();
        blobs.push((format!("darwin_arm64-fastbuild/bin/out_{i:02}.bin"), bs_store.put(payload)));
    }

    let cas = Arc::new(CasStore::open(&cas_dir).unwrap());
    let remote_fetcher = RemoteCasFetcher::new(RemoteCasConfig::default()).unwrap();
    let core = Arc::new(FsCore::new(Arc::clone(&cas), remote_fetcher.clone(), 501, 20));
    let svc = BazelRosService::new_with_remote(Arc::clone(&core), Arc::clone(&cas), Arc::clone(&remote_fetcher), mnt_prefix.clone());
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let ros_uri = format!("http://127.0.0.1:{}", ros.addr().port());

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    let view_suffix = rt.block_on(async {
        let ch = Endpoint::from_shared(ros_uri.clone()).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        let args_any = prost_types::Any {
            type_url: "type.googleapis.com/bazel_output_service_rev2.StartBuildArgs".into(),
            value: StartBuildArgs { remote_cache: reapi_uri.clone(), instance_name: String::new(), digest_function: 1 }.encode_to_vec(),
        };
        grpc.ready().await.unwrap();
        let start_resp: StartBuildResponse = grpc.unary(
            tonic::Request::new(StartBuildRequest {
                version: 1, output_base_id: "ob_scrs_slot1".into(), build_id: "build-001".into(),
                args: Some(args_any), output_path_prefix: mnt_prefix.to_string_lossy().into_owned(),
                output_path_aliases: Default::default(),
            }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
            ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
        ).await.unwrap().into_inner();
        assert!(start_resp.output_path_suffix.starts_with("ob_scrs_slot1_"));

        let artifacts = blobs.iter().map(|(p, b)| StageArtifact { path: p.clone(), locator: Some(blob_to_locator_any(*b)) }).collect();
        grpc.ready().await.unwrap();
        let stage_resp: StageArtifactsResponse = grpc.unary(
            tonic::Request::new(StageArtifactsRequest { build_id: "build-001".into(), artifacts }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
            ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
        ).await.unwrap().into_inner();
        assert_eq!(stage_resp.responses.len(), 20);
        assert!(stage_resp.responses.iter().all(|r| r.status.as_ref().unwrap().code == 0));
        assert_eq!(remote_fetcher.fetches(), 0, "StageArtifacts must fetch 0 bytes!");

        let hashes_before = cas.hash_ops();
        grpc.ready().await.unwrap();
        let stat_resp: BatchStatResponse = grpc.unary(
            tonic::Request::new(BatchStatRequest { build_id: "build-001".into(), paths: blobs.iter().map(|(p, _)| p.clone()).collect() }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/BatchStat"),
            ProstCodec::<BatchStatRequest, BatchStatResponse>::default(),
        ).await.unwrap().into_inner();
        assert_eq!(stat_resp.responses.len(), 20);
        assert_eq!(cas.hash_ops(), hashes_before, "BatchStat must do 0 hashes!");
        for (idx, item) in stat_resp.responses.iter().enumerate() {
            let Some(BatchStatType::File(f)) = item.stat.as_ref().and_then(|s| s.r#type.as_ref()) else {
                panic!("expected file stat for {idx}");
            };
            let loc = FileArtifactLocator::decode(f.locator.as_ref().unwrap().value.as_slice()).unwrap();
            assert_eq!(loc.digest, Some(ReDigest { hash: blobs[idx].1.hex(), size_bytes: blobs[idx].1.size as i64 }));
        }
        start_resp.output_path_suffix
    });

    // Read ONLY 2 files -> EXACTLY 2 ByteStream.Read RPCs!
    let (vdir, _) = core.lookup(core.root_ino(), view_suffix.as_bytes()).unwrap();
    let (d1, _) = core.lookup(vdir, b"darwin_arm64-fastbuild").unwrap();
    let (bin_dir, _) = core.lookup(d1, b"bin").unwrap();
    for idx in [0usize, 19usize] {
        let fname = format!("out_{idx:02}.bin");
        let (ino, _) = core.lookup(bin_dir, fname.as_bytes()).unwrap();
        assert_eq!(core.immutable_blob_id(ino).unwrap(), Some(blobs[idx].1));
        let (bytes, eof, _) = core.read(ino, 0, 8192).unwrap();
        assert!(eof);
        assert_eq!(BlobId::from_bytes(&bytes), blobs[idx].1);
    }
    assert_eq!(remote_fetcher.fetches(), 2, "must lazily fetch ONLY the 2 read blobs!");
    assert_eq!(bs_store.reads(), 2);

    rt.block_on(async {
        let ch = Endpoint::from_shared(ros_uri).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let _: FinalizeBuildResponse = grpc.unary(
            tonic::Request::new(FinalizeBuildRequest { build_id: "build-001".into(), build_successful: true }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
            ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
        ).await.unwrap().into_inner();
        grpc.ready().await.unwrap();
        let _: CleanResponse = grpc.unary(
            tonic::Request::new(CleanRequest { output_base_id: "ob_scrs_slot1".into() }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
            ProstCodec::<CleanRequest, CleanResponse>::default(),
        ).await.unwrap().into_inner();
    });

    assert!(core.lookup(core.root_ino(), view_suffix.as_bytes()).is_err());
    assert!(core.stat_path(1, b"darwin_arm64-fastbuild/bin/out_00.bin").is_err());
    let _ = PathStat::Dir;

    core.check_invariants().unwrap();
    ros.shutdown();
    let _ = bs_tx.send(());
    bs_rt.shutdown_timeout(std::time::Duration::from_secs(1));
    let _ = fs::remove_dir_all(&base);
}

#[derive(Clone, PartialEq, Message)]
struct TestReFileNode {
    #[prost(string, tag = "1")] name: String,
    #[prost(message, optional, tag = "2")] digest: Option<ReDigest>,
    #[prost(bool, tag = "4")] is_executable: bool,
}

#[derive(Clone, PartialEq, Message)]
struct TestReDirNode {
    #[prost(string, tag = "1")] name: String,
    #[prost(message, optional, tag = "2")] digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct TestReDir {
    #[prost(message, repeated, tag = "1")] files: Vec<TestReFileNode>,
    #[prost(message, repeated, tag = "2")] directories: Vec<TestReDirNode>,
    #[prost(bytes = "vec", optional, tag = "5")] node_properties_raw: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct TestReTreeWire {
    #[prost(bytes = "vec", optional, tag = "1")] root: Option<Vec<u8>>,
    #[prost(bytes = "vec", repeated, tag = "2")] children: Vec<Vec<u8>>,
}

#[test]
fn ros_proxy_tree_artifact_unknown_fields_and_large_neg_bust_batch_no_h2_overflow() {
    use bazelfs::ros::{RosProxyServer, TreeArtifactLocator};

    let base = tmp_dir("proxy_tree");
    let cas_dir = base.join("cas");
    let mnt_prefix = base.join("mnt");
    fs::create_dir_all(&mnt_prefix).unwrap();

    let bs_store = Arc::new(MockByteStream::default());
    let (bs_addr, bs_tx, bs_rt) = start_mock_bytestream(Arc::clone(&bs_store));
    let reapi_uri = format!("grpc://127.0.0.1:{}", bs_addr.port());

    // Build a TreeArtifact with 300 files in a nested subdirectory whose Directory proto
    // includes tag=5 (`node_properties`) unknown to ReDirectory, testing raw wire-byte hashing.
    let mut sub_files = Vec::new();
    for i in 0..300 {
        let payload = format!("lir_fn_{i:04}").into_bytes();
        let bid = bs_store.put(payload);
        sub_files.push(TestReFileNode {
            name: format!("f_{i:04}_body.rs"),
            digest: Some(ReDigest { hash: bid.hex(), size_bytes: bid.size as i64 }),
            is_executable: false,
        });
    }
    let child_dir = TestReDir {
        files: sub_files,
        directories: vec![],
        node_properties_raw: Some(vec![0x0a, 0x04, b't', b'e', b's', b't']),
    };
    let child_bytes = child_dir.encode_to_vec();
    let child_blob = bs_store.put(child_bytes);

    let root_dir = TestReDir {
        files: vec![],
        directories: vec![TestReDirNode {
            name: "lir".into(),
            digest: Some(ReDigest { hash: child_blob.hex(), size_bytes: child_blob.size as i64 }),
        }],
        node_properties_raw: None,
    };
    let tree_wire = TestReTreeWire {
        root: Some(root_dir.encode_to_vec()),
        children: vec![bs_store.blobs.lock().unwrap().get(&child_blob.hex()).unwrap().clone()],
    };
    let tree_blob = bs_store.put(tree_wire.encode_to_vec());

    let cas = Arc::new(CasStore::open(&cas_dir).unwrap());
    let remote_fetcher = RemoteCasFetcher::new(RemoteCasConfig::default()).unwrap();
    let core = Arc::new(FsCore::new(Arc::clone(&cas), remote_fetcher.clone(), 501, 20));
    let svc = BazelRosService::new_with_remote(Arc::clone(&core), Arc::clone(&cas), Arc::clone(&remote_fetcher), mnt_prefix.clone());
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let proxy = RosProxyServer::start(ros.addr().port(), mnt_prefix.clone()).unwrap();
    let proxy_uri = format!("http://127.0.0.1:{}", proxy.addr().port());

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let view_suffix = rt.block_on(async {
        let ch = Endpoint::from_shared(proxy_uri.clone()).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        let args_any = prost_types::Any {
            type_url: "type.googleapis.com/bazel_output_service_rev2.StartBuildArgs".into(),
            value: StartBuildArgs { remote_cache: reapi_uri, instance_name: String::new(), digest_function: 1 }.encode_to_vec(),
        };
        grpc.ready().await.unwrap();
        let start_resp: StartBuildResponse = grpc.unary(
            tonic::Request::new(StartBuildRequest {
                version: 1, output_base_id: "ob_proxy_tree".into(), build_id: "b-tree".into(),
                args: Some(args_any), output_path_prefix: mnt_prefix.to_string_lossy().into_owned(),
                output_path_aliases: Default::default(),
            }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
            ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
        ).await.unwrap().into_inner();
        let v_root = mnt_prefix.join(&start_resp.output_path_suffix);
        fs::create_dir_all(v_root.join("batch")).unwrap();
        fs::create_dir_all(v_root.join("my_tree_lifted")).unwrap();

        // Populate 250 neg_entries in FsCore before staging a single batch (>60 KiB header equivalent!).
        let (vdir, _) = core.lookup(core.root_ino(), start_resp.output_path_suffix.as_bytes()).unwrap();
        let (batch_dir, _) = core.mkdir(vdir, b"batch", 0o755).unwrap();
        let batch_blob = bs_store.put(b"batch-payload".to_vec());
        let mut arts = Vec::new();
        for i in 0..250 {
            let fname = format!("very_long_crate_artifact_name_padding_for_header_test_{i:04}.rlib");
            assert!(core.lookup(batch_dir, fname.as_bytes()).is_err());
            fs::write(v_root.join("batch").join(&fname), b"").unwrap();
            arts.push(StageArtifact {
                path: format!("batch/{fname}"),
                locator: Some(blob_to_locator_any(batch_blob)),
            });
        }
        // Also negative-lookup the tree artifact parent before staging TreeArtifactLocator.
        assert!(core.lookup(vdir, b"my_tree_lifted").is_err());
        let tree_loc = TreeArtifactLocator {
            tree_digest: Some(ReDigest { hash: tree_blob.hex(), size_bytes: tree_blob.size as i64 }),
            root_directory_digest: None,
        };
        arts.push(StageArtifact {
            path: "my_tree_lifted".into(),
            locator: Some(prost_types::Any {
                type_url: "type.googleapis.com/bazel_output_service_rev2.TreeArtifactLocator".into(),
                value: tree_loc.encode_to_vec(),
            }),
        });

        grpc.ready().await.unwrap();
        let stage_resp: StageArtifactsResponse = grpc.unary(
            tonic::Request::new(StageArtifactsRequest { build_id: "b-tree".into(), artifacts: arts }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
            ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
        ).await.expect("StageArtifacts with >60 KiB neg_hits must NOT hit h2 protocol error!").into_inner();
        assert_eq!(stage_resp.responses.len(), 251);
        assert!(stage_resp.responses.iter().all(|r| r.status.as_ref().unwrap().code == 0));

        start_resp.output_path_suffix
    });

    // Verify all 300 files inside the TreeArtifact's nested subdirectory (with unknown tag=5 proto field!) were staged.
    let (vdir, _) = core.lookup(core.root_ino(), view_suffix.as_bytes()).unwrap();
    let (tdir, _) = core.lookup(vdir, b"my_tree_lifted").unwrap();
    let (lir_dir, _) = core.lookup(tdir, b"lir").unwrap();
    let (entries, eof, _) = core.readdir(lir_dir, 0, 512).unwrap();
    assert!(eof);
    assert_eq!(entries.len(), 300);

    core.check_invariants().unwrap();
    proxy.shutdown();
    ros.shutdown();
    let _ = bs_tx.send(());
    bs_rt.shutdown_timeout(std::time::Duration::from_secs(1));
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn ros_initial_output_path_contents_tracks_clean_and_dirty_builds() {
    let base = tmp_dir("init_contents");
    let cas = Arc::new(CasStore::open(base.join("cas")).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(bazelfs::tcb::cas::NoopFetcher), 501, 20));
    let svc = BazelRosService::new(Arc::clone(&core), base.join("mnt"));
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let uri = format!("http://127.0.0.1:{}", ros.addr().port());
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    let view_suffix = rt.block_on(async {
        let ch = Endpoint::from_shared(uri.clone()).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        async fn start(grpc: &mut Grpc<tonic::transport::Channel>, bid: &str) -> StartBuildResponse {
            let req = StartBuildRequest {
                version: 1, output_base_id: "ob_inc".into(), build_id: bid.into(),
                args: None, output_path_prefix: "/mnt".into(), output_path_aliases: Default::default(),
            };
            grpc.ready().await.unwrap();
            grpc.unary(
                tonic::Request::new(req),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            ).await.unwrap().into_inner()
        }
        async fn finalize(grpc: &mut Grpc<tonic::transport::Channel>, bid: &str, ok: bool) {
            let req = FinalizeBuildRequest { build_id: bid.into(), build_successful: ok };
            grpc.ready().await.unwrap();
            let _: FinalizeBuildResponse = grpc.unary(
                tonic::Request::new(req),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
                ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
            ).await.unwrap().into_inner();
        }

        // 1. Fresh build -> initial_output_path_contents MUST be None.
        let r1 = start(&mut grpc, "b1").await;
        assert!(r1.initial_output_path_contents.is_none());
        finalize(&mut grpc, "b1", true).await;

        // 2. Clean incremental build -> returns prior finalized build_id ("b1") with 0 modified prefixes!
        let r2 = start(&mut grpc, "b2").await;
        let init2 = r2.initial_output_path_contents.expect("clean incremental build must return InitialOutputPathContents");
        assert_eq!(init2.build_id, "b1");
        assert!(init2.modified_path_prefixes.is_empty());
        finalize(&mut grpc, "b2", true).await;

        // 3. External VFS write between builds -> MUST invalidate and return None!
        let (vdir, _) = core.lookup(core.root_ino(), r1.output_path_suffix.as_bytes()).unwrap();
        core.create(vdir, b"external_edit.txt", 0o644).unwrap();
        let r3 = start(&mut grpc, "b3").await;
        assert!(r3.initial_output_path_contents.is_none(), "external VFS mutation must invalidate InitialOutputPathContents");

        // 4. Failed build -> next build MUST return None!
        finalize(&mut grpc, "b3", false).await;
        let r4 = start(&mut grpc, "b4").await;
        assert!(r4.initial_output_path_contents.is_none(), "failed build must not advertise clean initial contents");
        r1.output_path_suffix
    });

    assert!(core.lookup(core.root_ino(), view_suffix.as_bytes()).is_ok());
    ros.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn ros_c23_crossed_staging_batches_never_deadlock() {
    use bazelfs::ros::RosProxyServer;
    use std::time::Duration;

    let base = tmp_dir("c23_crossed");
    let cas_dir = base.join("cas");
    let mnt_prefix = base.join("mnt");
    fs::create_dir_all(&mnt_prefix).unwrap();

    let cas = Arc::new(CasStore::open(&cas_dir).unwrap());
    let blob = cas.put_bytes(b"crossed_payload").unwrap();
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(bazelfs::tcb::cas::NoopFetcher), 501, 20));
    let svc = BazelRosService::new(Arc::clone(&core), mnt_prefix.clone());
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let proxy = RosProxyServer::start(ros.addr().port(), mnt_prefix.clone()).unwrap();
    let proxy_uri = format!("http://127.0.0.1:{}", proxy.addr().port());

    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
    rt.block_on(async {
        let ch = Endpoint::from_shared(proxy_uri.clone()).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch.clone());
        grpc.ready().await.unwrap();
        let start_resp: StartBuildResponse = grpc.unary(
            tonic::Request::new(StartBuildRequest {
                version: 1, output_base_id: "ob_c23".into(), build_id: "b-c23".into(),
                args: None, output_path_prefix: mnt_prefix.to_string_lossy().into_owned(),
                output_path_aliases: Default::default(),
            }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
            ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
        ).await.unwrap().into_inner();
        let v_root = mnt_prefix.join(&start_resp.output_path_suffix);
        fs::create_dir_all(&v_root).unwrap();
        let (vdir, _) = core.lookup(core.root_ino(), start_resp.output_path_suffix.as_bytes()).unwrap();

        // Repeatedly stage crossed pairs [X_i/a, Y_i/b] vs [Y_i/c, X_i/d] concurrently where X_i and Y_i
        // both have negative entries; any batch-wide wait cycle causes a 30s timeout!
        for i in 0..32 {
            let x = format!("X_{i}");
            let y = format!("Y_{i}");
            fs::create_dir_all(v_root.join(&x)).unwrap();
            fs::create_dir_all(v_root.join(&y)).unwrap();
            assert!(core.lookup(vdir, x.as_bytes()).is_err());
            assert!(core.lookup(vdir, y.as_bytes()).is_err());

            let req_a = StageArtifactsRequest {
                build_id: "b-c23".into(),
                artifacts: vec![
                    StageArtifact { path: format!("{x}/a"), locator: Some(blob_to_locator_any(blob)) },
                    StageArtifact { path: format!("{y}/b"), locator: Some(blob_to_locator_any(blob)) },
                ],
            };
            let req_b = StageArtifactsRequest {
                build_id: "b-c23".into(),
                artifacts: vec![
                    StageArtifact { path: format!("{y}/c"), locator: Some(blob_to_locator_any(blob)) },
                    StageArtifact { path: format!("{x}/d"), locator: Some(blob_to_locator_any(blob)) },
                ],
            };
            let ch_a = ch.clone();
            let ch_b = ch.clone();
            let fut = async move {
                let fa = tokio::spawn(async move {
                    let mut g = Grpc::new(ch_a);
                    g.ready().await.unwrap();
                    g.unary(
                        tonic::Request::new(req_a),
                        PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                        ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
                    ).await.unwrap()
                });
                let fb = tokio::spawn(async move {
                    let mut g = Grpc::new(ch_b);
                    g.ready().await.unwrap();
                    g.unary(
                        tonic::Request::new(req_b),
                        PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                        ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
                    ).await.unwrap()
                });
                let (ra, rb) = tokio::join!(fa, fb);
                ra.unwrap();
                rb.unwrap();
            };
            tokio::time::timeout(Duration::from_secs(5), fut)
                .await
                .unwrap_or_else(|_| panic!("C23: crossed staging batches deadlocked at iteration {i}!"));
        }
    });

    core.check_invariants().unwrap();
    proxy.shutdown();
    ros.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn m5_t16_t20_t21_bust_tracker_epochs_failure_propagation_and_single_rpc_proxy_lifecycle() {
    use bazelfs::ros::{BustTracker, RosProxyServer};
    use bazelfs::tcb::cas::NoopFetcher;
    use std::time::Duration;

    // T20 & T21 (E47/E48/E49):
    // 1. Failing sequence 1 propagates failure immediately to dependents (no 30s hang) and compacts out_of_order_done.
    // 2. A delayed completion from an older epoch MUST NOT reset or certify a newer epoch!
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let bt = Arc::new(BustTracker::new());
        bt.complete_all(2, &[1]); // active epoch is now 2
        // Delayed completion from epoch 1 must be ignored (cannot reset epoch 2!).
        bt.complete_all(1, &[99]);
        assert!(bt.wait_for(2, &[1]).await, "T21: stale epoch 1 completion must not wipe epoch 2");
        // Failed seq 2 must immediately wake waiter with `false` (no hang, no fake Ok!).
        let bt2 = Arc::clone(&bt);
        let waiter = tokio::spawn(async move { bt2.wait_for(2, &[2]).await });
        tokio::task::yield_now().await;
        bt.fail_all(2, &[2]);
        let ok = tokio::time::timeout(Duration::from_secs(1), waiter).await.unwrap().unwrap();
        assert!(!ok, "E48: failed prerequisite must wake dependent with false");
        // Completing seqs 3..500 after seq 2 terminated must compact cleanly (contiguous_done advances past 2!).
        let seqs: Vec<u64> = (3..=500).collect();
        bt.complete_all(2, &seqs);
        assert_eq!(bt.pending_out_of_order_len(), 0, "T20/E47: terminal failed seq must compact out_of_order_done");
    });

    // T16 / E40 / E44: Repeated superseded StartBuild + idempotent FinalizeBuild + Clean via proxy
    // using the single-RPC StageArtifactsInternal path (zero pending_busts tickets!).
    let base = tmp_dir("m5_lifecycle");
    let cas_dir = base.join("cas");
    let mnt_prefix = base.join("mnt");
    fs::create_dir_all(&mnt_prefix).unwrap();
    let cas = Arc::new(CasStore::open(&cas_dir).unwrap());
    let blob = cas.put_bytes(b"m5_payload").unwrap();
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20));
    let ros = RosServer::start(Arc::clone(&core), mnt_prefix.clone()).unwrap();
    let proxy = RosProxyServer::start(ros.addr().port(), mnt_prefix.clone()).unwrap();
    let proxy_uri = format!("http://127.0.0.1:{}", proxy.addr().port());

    rt.block_on(async {
        let ch = Endpoint::from_shared(proxy_uri).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        // Supersede 20 builds on the same output_base without FinalizeBuild (E44 leak test).
        let mut last_suffix = String::new();
        for i in 0..20 {
            grpc.ready().await.unwrap();
            let resp: StartBuildResponse = grpc
                .unary(
                    tonic::Request::new(StartBuildRequest {
                        version: 1,
                        output_base_id: "ob-sup".into(),
                        build_id: format!("build-{i}"),
                        output_path_prefix: mnt_prefix.to_string_lossy().into_owned(),
                        ..Default::default()
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                    ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
            last_suffix = resp.output_path_suffix;
        }
        fs::create_dir_all(mnt_prefix.join(&last_suffix)).unwrap();

        // Superseded build-0 must fail StageArtifacts with FailedPrecondition, while build-19 succeeds.
        grpc.ready().await.unwrap();
        let stale_err = grpc
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: "build-0".into(),
                    artifacts: vec![StageArtifact { path: "a.bin".into(), locator: Some(blob_to_locator_any(blob)) }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(stale_err.code(), tonic::Code::FailedPrecondition);

        grpc.ready().await.unwrap();
        let ok_resp: StageArtifactsResponse = grpc
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: "build-19".into(),
                    artifacts: vec![StageArtifact { path: "a.bin".into(), locator: Some(blob_to_locator_any(blob)) }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ok_resp.responses[0].status.as_ref().unwrap().code, 0);

        // Retried FinalizeBuild is idempotent (E40).
        for _ in 0..2 {
            grpc.ready().await.unwrap();
            let _: FinalizeBuildResponse = grpc
                .unary(
                    tonic::Request::new(FinalizeBuildRequest {
                        build_id: "build-19".into(),
                        build_successful: true,
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
                    ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
        }
    });

    core.check_invariants().unwrap();
    proxy.shutdown();
    ros.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn ros_proxy_restart_mid_build_recovers_view_root_without_deadline_exceeded() {
    use bazelfs::ros::RosProxyServer;

    let base = tmp_dir("proxy_restart_mid_build");
    let cas_dir = base.join("cas");
    let mnt_prefix = base.join("mnt");
    fs::create_dir_all(&mnt_prefix).unwrap();
    let cas = Arc::new(CasStore::open(&cas_dir).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(bazelfs::tcb::cas::NoopFetcher), 501, 20));
    let svc = BazelRosService::new(Arc::clone(&core), mnt_prefix.clone());
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let proxy1 = RosProxyServer::start(ros.addr().port(), mnt_prefix.clone()).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let blob = BlobId::from_bytes(b"zero-downtime-proxy-restart-payload");

    let view_suffix = rt.block_on(async {
        let ch1 = Endpoint::from_shared(format!("http://127.0.0.1:{}", proxy1.addr().port())).unwrap().connect().await.unwrap();
        let mut g1 = Grpc::new(ch1);
        g1.ready().await.unwrap();
        let resp: StartBuildResponse = g1
            .unary(
                tonic::Request::new(StartBuildRequest {
                    version: 1,
                    output_base_id: "ob_restart".into(),
                    build_id: "mid_build_1".into(),
                    args: None,
                    output_path_prefix: mnt_prefix.to_string_lossy().into_owned(),
                    output_path_aliases: Default::default(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        resp.output_path_suffix
    });

    // Simulate tracked negative dentry on the live view before host proxy restarts.
    fs::create_dir_all(mnt_prefix.join(&view_suffix)).unwrap();
    fs::write(mnt_prefix.join(&view_suffix).join("restarted.o"), b"").unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), view_suffix.as_bytes()).unwrap();
    assert!(core.lookup(vdir, b"restarted.o").is_err());

    // Restart the host proxy while Bazel's build_id is still active in the extension!
    proxy1.shutdown();
    let proxy2 = RosProxyServer::start(ros.addr().port(), mnt_prefix.clone()).unwrap();

    rt.block_on(async {
        let ch2 = Endpoint::from_shared(format!("http://127.0.0.1:{}", proxy2.addr().port())).unwrap().connect().await.unwrap();
        let mut g2 = Grpc::new(ch2);
        g2.ready().await.unwrap();
        let resp: StageArtifactsResponse = g2
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: "mid_build_1".into(),
                    artifacts: vec![StageArtifact {
                        path: "restarted.o".into(),
                        locator: Some(blob_to_locator_any(blob)),
                    }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .expect("StageArtifacts with neg-dentry hit must succeed after mid-build host proxy restart")
            .into_inner();
        assert_eq!(resp.responses.len(), 1);
        assert_eq!(resp.responses[0].status.as_ref().unwrap().code, 0);
    });

    assert!(core.lookup(vdir, b"restarted.o").is_ok());
    core.check_invariants().unwrap();
    proxy2.shutdown();
    ros.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn batch_stat_over_five_mib_each_way_through_proxy() {
    use bazelfs::ros::RosProxyServer;
    use bazelfs::tcb::cas::NoopFetcher;

    let base = tmp_dir("large_batch_stat");
    let mount = base.join("mnt");
    fs::create_dir_all(&mount).unwrap();
    let cas = Arc::new(CasStore::open(base.join("cas")).unwrap());
    let core = Arc::new(FsCore::new(cas, Arc::new(NoopFetcher), 501, 20));
    let ros = RosServer::start(core, mount.clone()).unwrap();
    let proxy = RosProxyServer::start(ros.addr().port(), mount.clone()).unwrap();
    check_large_batch_stat(proxy.addr(), mount);
    proxy.shutdown();
    ros.shutdown();
    fs::remove_dir_all(base).unwrap();
}

#[test]
#[ignore = "requires the installed ROS proxy and mounted FSKit extension"]
fn live_batch_stat_over_five_mib_each_way() {
    let mount = std::env::var_os("BAZELFS_MNT").map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(std::env::var_os("HOME").unwrap()).join(".bazel/mnt"));
    check_large_batch_stat("127.0.0.1:8980".parse().unwrap(), mount);
}

fn check_large_batch_stat(addr: SocketAddr, mount: PathBuf) {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let channel = Endpoint::from_shared(format!("http://{addr}")).unwrap()
            .connect().await.unwrap();
        let mut client = Grpc::new(channel)
            .max_encoding_message_size(64 * 1024 * 1024)
            .max_decoding_message_size(64 * 1024 * 1024);
        let output_base_id = format!("large_batch_probe_{}", std::process::id());
        let build_id = format!("{output_base_id}-b1");
        client.ready().await.unwrap();
        client.unary(
            tonic::Request::new(StartBuildRequest {
                version: 1, output_base_id: output_base_id.clone(), build_id: build_id.clone(),
                output_path_prefix: mount.to_string_lossy().into_owned(), ..Default::default()
            }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
            ProstCodec::<_, StartBuildResponse>::default(),
        ).await.unwrap();

        // Repeat a single staged file so both protobufs are large without a huge tree.
        let path = "x".repeat(160);
        let locator = blob_to_locator_any(BlobId::from_bytes(b"large batch"));
        client.ready().await.unwrap();
        let staged = client.unary(
            tonic::Request::new(StageArtifactsRequest {
                build_id: build_id.clone(),
                artifacts: vec![StageArtifact { path: path.clone(), locator: Some(locator.clone()) }],
            }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
            ProstCodec::<_, StageArtifactsResponse>::default(),
        ).await.unwrap().into_inner();
        assert_eq!(staged.responses[0].status.as_ref().unwrap().code, 0);

        const COUNT: usize = 50_000;
        let req = BatchStatRequest { build_id, paths: vec![path; COUNT] };
        let request_bytes = req.encoded_len();
        assert!(request_bytes > 5 * 1024 * 1024);
        client.ready().await.unwrap();
        let resp = client.unary(
            tonic::Request::new(req),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/BatchStat"),
            ProstCodec::<_, BatchStatResponse>::default(),
        ).await;
        // Remove only the probe view, even if an older deployed server rejected the RPC.
        client.ready().await.unwrap();
        client.unary(
            tonic::Request::new(CleanRequest { output_base_id }),
            PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
            ProstCodec::<_, CleanResponse>::default(),
        ).await.unwrap();
        let resp = resp.expect("large BatchStat must succeed without OutOfRange").into_inner();
        eprintln!("BatchStat request={request_bytes} bytes response={} bytes", resp.encoded_len());
        assert!(resp.encoded_len() > 5 * 1024 * 1024);
        assert_eq!(resp.responses.len(), COUNT);
        for item in resp.responses {
            let Some(BatchStatType::File(file)) = item.stat.and_then(|s| s.r#type) else {
                panic!("expected a staged file");
            };
            assert_eq!(file.locator.as_ref(), Some(&locator));
        }
    });
}

#[test]
fn ros_idle_stale_views_evicted_while_active_views_survive() {
    let base = tmp_dir("idle_view_evict");
    let cas = Arc::new(CasStore::open(base.join("cas")).unwrap());
    let core = Arc::new(FsCore::new(
        Arc::clone(&cas),
        Arc::new(bazelfs::tcb::cas::NoopFetcher),
        501,
        20,
    ));
    let svc = BazelRosService::new(Arc::clone(&core), base.join("mnt")).with_view_eviction(
        2,
        std::time::Duration::from_millis(20),
        std::time::Duration::from_secs(3600),
    );
    let ros = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let uri = format!("http://127.0.0.1:{}", ros.addr().port());
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    rt.block_on(async {
        let ch = Endpoint::from_shared(uri.clone()).unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        async fn start(grpc: &mut Grpc<tonic::transport::Channel>, ob: &str, bid: &str) {
            grpc.ready().await.unwrap();
            grpc.unary(
                tonic::Request::new(StartBuildRequest {
                    version: 1,
                    output_base_id: ob.into(),
                    build_id: bid.into(),
                    args: None,
                    output_path_prefix: "/mnt".into(),
                    output_path_aliases: Default::default(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            )
            .await
            .unwrap();
        }
        async fn finalize(grpc: &mut Grpc<tonic::transport::Channel>, bid: &str) {
            grpc.ready().await.unwrap();
            grpc.unary(
                tonic::Request::new(FinalizeBuildRequest { build_id: bid.into(), build_successful: true }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
                ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
            )
            .await
            .unwrap();
        }

        // View 1 finalized (idle); View 2 stays active (unfinalized).
        start(&mut grpc, "ob_idle_1", "b1").await;
        finalize(&mut grpc, "b1").await;
        start(&mut grpc, "ob_active_2", "b2").await;
        assert_eq!(core.telemetry_snapshot().active_views, 2);

        tokio::time::sleep(std::time::Duration::from_millis(35)).await;

        // Starting View 3 pushes count > max_views(2): ob_idle_1 must be evicted, ob_active_2 preserved.
        start(&mut grpc, "ob_new_3", "b3").await;
        assert_eq!(core.telemetry_snapshot().active_views, 2);
    });

    core.check_invariants().unwrap();
    ros.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn t23_f12_raw_batch_stat_passthrough_propagates_grpc_error_status() {
    let base = tmp_dir("raw_batch_stat_err");
    let cas = Arc::new(CasStore::open(base.join("cas")).unwrap());
    let core = Arc::new(FsCore::new(
        Arc::clone(&cas),
        Arc::new(bazelfs::tcb::cas::NoopFetcher),
        501,
        20,
    ));
    let mnt = base.join("mnt");
    fs::create_dir_all(&mnt).unwrap();
    let ros = RosServer::start(Arc::clone(&core), mnt.clone()).unwrap();
    let proxy = bazelfs::ros::RosProxyServer::start(ros.addr().port(), mnt.clone()).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    rt.block_on(async {
        let ch = Endpoint::from_shared(format!("http://127.0.0.1:{}", proxy.addr().port()))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut grpc = Grpc::new(ch);
        grpc.ready().await.unwrap();
        let err = grpc
            .unary(
                tonic::Request::new(BatchStatRequest {
                    build_id: "nonexistent-build-id".into(),
                    paths: vec!["a.rlib".into()],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/BatchStat"),
                ProstCodec::<BatchStatRequest, BatchStatResponse>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    });

    proxy.shutdown();
    ros.shutdown();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn t17_f9_f10_missing_path_bust_fails_visibility_and_rapid_remount_epochs_strictly_increase() {
    let base = tmp_dir("f9_f10_strict");
    let mnt = base.join("mnt");
    fs::create_dir_all(&mnt).unwrap();

    // F9: Missing path in bust_neg_entry MUST fail with ENOENT (never falsely return Ok(0)!) and leave no probe behind.
    assert_eq!(
        bazelfs::ros::bust_neg_entry(&mnt, std::path::Path::new("absent_file.rlib")),
        Err(2)
    );
    assert!(!mnt.join("absent_file.rlib").exists());
    assert_eq!(
        bazelfs::ros::bust_neg_entry(&mnt, std::path::Path::new("absent_dir/")),
        Err(2)
    );
    assert!(!mnt.join("absent_dir").exists());
    // Present path succeeds with positive symlink_metadata verification.
    fs::write(mnt.join("present.rlib"), b"ok").unwrap();
    assert!(bazelfs::ros::bust_neg_entry(&mnt, std::path::Path::new("present.rlib")).is_ok());

    // F10: Persisted mount epochs strictly increase across simulated restarts even when wall clock
    // is behind the persisted watermark, and corrupt/unwritable epoch files fail explicitly!
    let cas_root = base.join("cas");
    let cas = Arc::new(CasStore::open(&cas_root).unwrap());
    let future_epoch = (u64::MAX / 4) + 1000;
    fs::write(cas_root.join("mount_epoch"), format!("{future_epoch}\n")).unwrap();
    let e1 = bazelfs::ros::try_allocate_mount_epoch(&cas_root).unwrap();
    assert_eq!(e1, future_epoch + 1, "F10: must advance past persisted future watermark");
    let persisted1: u64 = fs::read_to_string(cas_root.join("mount_epoch")).unwrap().trim().parse().unwrap();
    assert_eq!(persisted1, e1);
    let e2 = bazelfs::ros::try_allocate_mount_epoch(&cas_root).unwrap();
    assert!(e2 > e1, "F10: subsequent restart must strictly advance epoch");
    assert_eq!(fs::read_to_string(cas_root.join("mount_epoch")).unwrap().trim().parse::<u64>().unwrap(), e2);

    // Corrupt or exhausted (u64::MAX) persisted mount_epoch file must fail explicitly (never reuse!).
    let bad_cas = base.join("cas_bad_epoch");
    fs::create_dir_all(&bad_cas).unwrap();
    fs::write(bad_cas.join("mount_epoch"), "not-a-number\n").unwrap();
    assert!(bazelfs::ros::try_allocate_mount_epoch(&bad_cas).is_err());
    fs::write(bad_cas.join("mount_epoch"), format!("{}\n", u64::MAX)).unwrap();
    assert!(bazelfs::ros::try_allocate_mount_epoch(&bad_cas).is_err());

    // Rapid in-memory BazelRosService mounts also allocate strictly increasing epochs.
    let core = Arc::new(FsCore::new(
        Arc::clone(&cas),
        Arc::new(bazelfs::tcb::cas::NoopFetcher),
        501,
        20,
    ));
    let s1 = BazelRosService::new(Arc::clone(&core), mnt.clone());
    let s2 = BazelRosService::new(Arc::clone(&core), mnt.clone());
    assert!(s1.mount_epoch() < s2.mount_epoch());

    let _ = fs::remove_dir_all(&base);
}
