//! Mechanical Verifier for Bazel 9.3+ Remote Output Service (`bazel_output_service.BazelOutputService`)
//! over `devfs::tcb` + REv2 `ByteStream` remote cache (FSKit V3 architecture — zero NFS).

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

use devfs::ros::bytestream_fetcher::{RemoteCasConfig, RemoteCasFetcher};
use devfs::ros::{
    blob_to_locator_any, BatchStatRequest, BatchStatResponse, BatchStatType, BazelRosService,
    CleanRequest, CleanResponse, FileArtifactLocator, FinalizeBuildRequest, FinalizeBuildResponse,
    ReDigest, RosServer, StageArtifact, StageArtifactsRequest, StageArtifactsResponse,
    StartBuildArgs, StartBuildRequest, StartBuildResponse,
};
use devfs::tcb::cas::{BlobId, CasStore};
use devfs::tcb::core::{FsCore, PathStat};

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
        "devfs_ros_fskit_{tag}_{}_{nanos}_{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)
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
