//! Bazel 9.3.3 Remote Output Service (`bazel_output_service.BazelOutputService`) gRPC adapter.
//! Lives OUTSIDE the TCB; translates Bazel ROS RPCs into verified `FsCore` operations.

pub mod bytestream_fetcher;
pub mod reapi_cache;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::BoxBody;
use tonic::codegen::http::{Request, Response};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::Server;
use tonic::{codec::ProstCodec, Status};

use crate::ros::bytestream_fetcher::RemoteCasFetcher;
use crate::tcb::cas::{BlobId, CasStore, Fetcher};
use crate::tcb::core::{FsCore, Manifest, PathStat, ViewId};

// ============================================================================
// Wire Messages matching Bazel 9.3.3 `proto/bazel_output_service.proto`
// & `proto/bazel_output_service_rev2.proto` byte-for-byte.
// ============================================================================

#[derive(Clone, PartialEq, Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReDigest {
    #[prost(string, tag = "1")]
    pub hash: String,
    #[prost(int64, tag = "2")]
    pub size_bytes: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct FileArtifactLocator {
    #[prost(message, optional, tag = "1")]
    pub digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TreeArtifactLocator {
    #[prost(message, optional, tag = "1")]
    pub tree_digest: Option<ReDigest>,
    #[prost(message, optional, tag = "2")]
    pub root_directory_digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct ReFileNode {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, optional, tag = "2")]
    digest: Option<ReDigest>,
    #[prost(bool, tag = "4")]
    is_executable: bool,
}

#[derive(Clone, PartialEq, Message)]
struct ReDirectoryNode {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, optional, tag = "2")]
    digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct ReSymlinkNode {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    target: String,
}

#[derive(Clone, PartialEq, Message)]
struct ReDirectory {
    #[prost(message, repeated, tag = "1")]
    files: Vec<ReFileNode>,
    #[prost(message, repeated, tag = "2")]
    directories: Vec<ReDirectoryNode>,
    #[prost(message, repeated, tag = "3")]
    symlinks: Vec<ReSymlinkNode>,
}

#[derive(Clone, PartialEq, Message)]
struct ReTree {
    #[prost(message, optional, tag = "1")]
    root: Option<ReDirectory>,
    #[prost(message, repeated, tag = "2")]
    children: Vec<ReDirectory>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartBuildArgs {
    #[prost(string, tag = "1")]
    pub remote_cache: String,
    #[prost(string, tag = "2")]
    pub instance_name: String,
    #[prost(int32, tag = "3")]
    pub digest_function: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct CleanRequest {
    #[prost(string, tag = "1")]
    pub output_base_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct CleanResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct StartBuildRequest {
    #[prost(int32, tag = "1")]
    pub version: i32,
    #[prost(string, tag = "2")]
    pub output_base_id: String,
    #[prost(string, tag = "3")]
    pub build_id: String,
    #[prost(message, optional, tag = "4")]
    pub args: Option<prost_types::Any>,
    #[prost(string, tag = "5")]
    pub output_path_prefix: String,
    #[prost(map = "string, string", tag = "6")]
    pub output_path_aliases: HashMap<String, String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InitialOutputPathContents {
    #[prost(string, tag = "1")]
    pub build_id: String,
    #[prost(string, repeated, tag = "2")]
    pub modified_path_prefixes: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartBuildResponse {
    #[prost(message, optional, tag = "1")]
    pub initial_output_path_contents: Option<InitialOutputPathContents>,
    #[prost(string, tag = "2")]
    pub output_path_suffix: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifact {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(message, optional, tag = "2")]
    pub locator: Option<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifactsRequest {
    #[prost(string, tag = "1")]
    pub build_id: String,
    #[prost(message, repeated, tag = "2")]
    pub artifacts: Vec<StageArtifact>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifactResponse {
    #[prost(message, optional, tag = "1")]
    pub status: Option<RpcStatus>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifactsResponse {
    #[prost(message, repeated, tag = "1")]
    pub responses: Vec<StageArtifactResponse>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeArtifact {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(message, optional, tag = "2")]
    pub locator: Option<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeArtifactsRequest {
    #[prost(string, tag = "1")]
    pub build_id: String,
    #[prost(message, repeated, tag = "2")]
    pub artifacts: Vec<FinalizeArtifact>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeArtifactsResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeBuildRequest {
    #[prost(string, tag = "1")]
    pub build_id: String,
    #[prost(bool, tag = "2")]
    pub build_successful: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeBuildResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatRequest {
    #[prost(string, tag = "1")]
    pub build_id: String,
    #[prost(string, repeated, tag = "2")]
    pub paths: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatFile {
    #[prost(message, optional, tag = "1")]
    pub locator: Option<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatSymlink {
    #[prost(string, tag = "1")]
    pub target: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatDir {}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum BatchStatType {
    #[prost(message, tag = "1")]
    File(BatchStatFile),
    #[prost(message, tag = "2")]
    Symlink(BatchStatSymlink),
    #[prost(message, tag = "3")]
    Directory(BatchStatDir),
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStat {
    #[prost(oneof = "BatchStatType", tags = "1, 2, 3")]
    pub r#type: Option<BatchStatType>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatResponseItem {
    #[prost(message, optional, tag = "1")]
    pub stat: Option<BatchStat>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatResponse {
    #[prost(message, repeated, tag = "1")]
    pub responses: Vec<BatchStatResponseItem>,
}

// ============================================================================
// Service State & Metrics
// ============================================================================

#[derive(Default)]
pub struct RosMetrics {
    pub start_builds: AtomicU64,
    pub staged_artifacts: AtomicU64,
    pub batch_stats: AtomicU64,
    pub finalize_artifacts: AtomicU64,
    pub finalize_builds: AtomicU64,
    pub cleans: AtomicU64,
}

struct OutputBaseState {
    view_id: ViewId,
    view_name: String,
    active_build_id: Option<String>,
}

#[derive(Clone)]
pub struct BazelRosService {
    core: Arc<FsCore>,
    cas: Option<Arc<CasStore>>,
    fetcher: Option<Arc<dyn Fetcher>>,
    remote_fetcher: Option<Arc<RemoteCasFetcher>>,
    mount_root: PathBuf,
    view_gen: Arc<AtomicU64>,
    bases: Arc<Mutex<HashMap<String, OutputBaseState>>>,
    builds: Arc<Mutex<HashMap<String, ViewId>>>,
    metrics: Arc<RosMetrics>,
}

impl BazelRosService {
    pub fn new(core: Arc<FsCore>, mount_root: PathBuf) -> Self {
        Self {
            core,
            cas: None,
            fetcher: None,
            remote_fetcher: None,
            mount_root,
            view_gen: Arc::new(AtomicU64::new(1)),
            bases: Arc::new(Mutex::new(HashMap::new())),
            builds: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(RosMetrics::default()),
        }
    }

    pub fn new_with_remote(
        core: Arc<FsCore>,
        cas: Arc<CasStore>,
        remote_fetcher: Arc<RemoteCasFetcher>,
        mount_root: PathBuf,
    ) -> Self {
        let fetcher: Arc<dyn Fetcher> = remote_fetcher.clone();
        Self {
            core,
            cas: Some(cas),
            fetcher: Some(fetcher),
            remote_fetcher: Some(remote_fetcher),
            mount_root,
            view_gen: Arc::new(AtomicU64::new(1)),
            bases: Arc::new(Mutex::new(HashMap::new())),
            builds: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(RosMetrics::default()),
        }
    }

    pub fn metrics(&self) -> Arc<RosMetrics> {
        Arc::clone(&self.metrics)
    }

    fn handle_clean(&self, req: CleanRequest) -> Result<CleanResponse, Status> {
        self.metrics.cleans.fetch_add(1, Ordering::SeqCst);
        let removed = self.bases.lock().unwrap().remove(&req.output_base_id);
        if let Some(base) = removed {
            let _ = self.core.drop_view(base.view_id);
            self.builds.lock().unwrap().retain(|_, v| *v != base.view_id);
        }
        Ok(CleanResponse {})
    }

    fn handle_start_build(&self, req: StartBuildRequest) -> Result<StartBuildResponse, Status> {
        if req.version != 1 {
            return Err(Status::invalid_argument(format!(
                "unsupported BazelOutputService version {}",
                req.version
            )));
        }
        if req.output_base_id.is_empty() || req.build_id.is_empty() {
            return Err(Status::invalid_argument("output_base_id and build_id required"));
        }
        if let (Some(rf), Some(any)) = (&self.remote_fetcher, &req.args) {
            if any.type_url.ends_with("StartBuildArgs") {
                if let Ok(args) = StartBuildArgs::decode(any.value.as_slice()) {
                    rf.apply_start_build_args(&args.remote_cache, &args.instance_name);
                }
            }
        }
        self.metrics.start_builds.fetch_add(1, Ordering::SeqCst);

        let mut bases = self.bases.lock().unwrap();
        let (view_id, view_name) = if let Some(existing) = bases.get_mut(&req.output_base_id) {
            existing.active_build_id = Some(req.build_id.clone());
            (existing.view_id, existing.view_name.clone())
        } else {
            // Unique monotonic suffix per Clean cycle prevents stale XNU dir handle reuse!
            let view_num = self.view_gen.fetch_add(1, Ordering::SeqCst);
            let vname = format!("{}_{view_num}", req.output_base_id);
            let vid = self
                .core
                .project_view(vname.as_bytes(), &Manifest::default(), true)
                .map_err(|e| Status::internal(format!("project_view failed: {e:?}")))?;
            bases.insert(
                req.output_base_id.clone(),
                OutputBaseState {
                    view_id: vid,
                    view_name: vname.clone(),
                    active_build_id: Some(req.build_id.clone()),
                },
            );
            (vid, vname)
        };
        drop(bases);
        self.builds
            .lock()
            .unwrap()
            .insert(req.build_id.clone(), view_id);

        let suffix = if req.output_path_prefix.is_empty() {
            self.mount_root
                .join(&view_name)
                .to_string_lossy()
                .into_owned()
        } else {
            view_name
        };

        Ok(StartBuildResponse {
            initial_output_path_contents: None,
            output_path_suffix: suffix,
        })
    }

    fn handle_stage_artifacts(
        &self,
        req: StageArtifactsRequest,
    ) -> Result<StageArtifactsResponse, Status> {
        let view_id = *self
            .builds
            .lock()
            .unwrap()
            .get(&req.build_id)
            .ok_or_else(|| Status::failed_precondition("unknown build_id"))?;

        let mut responses = Vec::with_capacity(req.artifacts.len());
        for art in req.artifacts {
            let st = match stage_one(
                &self.core,
                self.cas.as_deref(),
                self.fetcher.as_deref(),
                view_id,
                &art,
            ) {
                Ok(()) => {
                    self.metrics.staged_artifacts.fetch_add(1, Ordering::SeqCst);
                    RpcStatus {
                        code: 0,
                        message: String::new(),
                        details: Vec::new(),
                    }
                }
                Err((code, msg)) => RpcStatus {
                    code,
                    message: msg,
                    details: Vec::new(),
                },
            };
            responses.push(StageArtifactResponse { status: Some(st) });
        }
        Ok(StageArtifactsResponse { responses })
    }

    fn handle_finalize_artifacts(
        &self,
        req: FinalizeArtifactsRequest,
    ) -> Result<FinalizeArtifactsResponse, Status> {
        self.metrics
            .finalize_artifacts
            .fetch_add(req.artifacts.len() as u64, Ordering::SeqCst);
        Ok(FinalizeArtifactsResponse {})
    }

    fn handle_finalize_build(
        &self,
        req: FinalizeBuildRequest,
    ) -> Result<FinalizeBuildResponse, Status> {
        self.metrics.finalize_builds.fetch_add(1, Ordering::SeqCst);
        let mut bases = self.bases.lock().unwrap();
        for b in bases.values_mut() {
            if b.active_build_id.as_deref() == Some(req.build_id.as_str()) {
                b.active_build_id = None;
            }
        }
        Ok(FinalizeBuildResponse {})
    }

    fn handle_batch_stat(&self, req: BatchStatRequest) -> Result<BatchStatResponse, Status> {
        let view_id = *self
            .builds
            .lock()
            .unwrap()
            .get(&req.build_id)
            .ok_or_else(|| Status::failed_precondition("unknown build_id"))?;
        self.metrics
            .batch_stats
            .fetch_add(req.paths.len() as u64, Ordering::SeqCst);

        let mut responses = Vec::with_capacity(req.paths.len());
        for p in req.paths {
            let clean_p = p.trim_start_matches('/');
            let stat = match self.core.stat_path(view_id, clean_p.as_bytes()) {
                Ok(Some(PathStat::File { blob, .. })) => Some(BatchStat {
                    r#type: Some(BatchStatType::File(BatchStatFile {
                        locator: blob.map(blob_to_locator_any),
                    })),
                }),
                Ok(Some(PathStat::Symlink { target })) => Some(BatchStat {
                    r#type: Some(BatchStatType::Symlink(BatchStatSymlink {
                        target: String::from_utf8_lossy(&target).into_owned(),
                    })),
                }),
                Ok(Some(PathStat::Dir)) => Some(BatchStat {
                    r#type: Some(BatchStatType::Directory(BatchStatDir {})),
                }),
                _ => None,
            };
            responses.push(BatchStatResponseItem { stat });
        }
        Ok(BatchStatResponse { responses })
    }
}

fn stage_one(
    core: &FsCore,
    cas: Option<&CasStore>,
    fetcher: Option<&dyn Fetcher>,
    view_id: ViewId,
    art: &StageArtifact,
) -> Result<(), (i32, String)> {
    let clean_path = art.path.trim_start_matches('/');
    let any = art
        .locator
        .as_ref()
        .ok_or_else(|| (3, "missing artifact locator".to_string()))?;
    if any.type_url.ends_with("FileArtifactLocator") {
        let loc = FileArtifactLocator::decode(any.value.as_slice())
            .map_err(|e| (3, format!("invalid FileArtifactLocator: {e}")))?;
        let digest = loc
            .digest
            .ok_or_else(|| (3, "missing digest in FileArtifactLocator".to_string()))?;
        let blob = parse_re_digest(&digest)?;
        core.stage_file(view_id, clean_path.as_bytes(), blob, true)
            .map(|_| ())
            .map_err(|e| (13, format!("stage_file failed: {e:?}")))
    } else if any.type_url.ends_with("TreeArtifactLocator") {
        let loc = TreeArtifactLocator::decode(any.value.as_slice())
            .map_err(|e| (3, format!("invalid TreeArtifactLocator: {e}")))?;
        let (Some(cas), Some(fetcher)) = (cas, fetcher) else {
            return Err((12, "TreeArtifactLocator requires CAS+Fetcher".into()));
        };
        let tree_dig = loc
            .tree_digest
            .ok_or_else(|| (3, "missing tree_digest".to_string()))?;
        let tree_blob = parse_re_digest(&tree_dig)?;
        let raw = cas
            .read_slice(tree_blob, 0, tree_blob.size as usize, fetcher)
            .map_err(|e| (5, format!("fetch Tree blob failed: {e:?}")))?;
        let tree = ReTree::decode(raw.as_slice())
            .map_err(|e| (3, format!("decode Tree proto failed: {e}")))?;
        let mut child_map: HashMap<BlobId, ReDirectory> = HashMap::new();
        for ch in &tree.children {
            let enc = ch.encode_to_vec();
            child_map.insert(BlobId::from_bytes(&enc), ch.clone());
        }
        core.stage_dir(view_id, clean_path.as_bytes())
            .map_err(|e| (13, format!("stage_dir failed: {e:?}")))?;
        if let Some(root_dir) = &tree.root {
            stage_re_dir(core, view_id, clean_path, root_dir, &child_map)?;
        }
        Ok(())
    } else {
        Err((12, format!("unsupported locator type: {}", any.type_url)))
    }
}

fn stage_re_dir(
    core: &FsCore,
    view_id: ViewId,
    prefix: &str,
    dir: &ReDirectory,
    children: &HashMap<BlobId, ReDirectory>,
) -> Result<(), (i32, String)> {
    for f in &dir.files {
        let d = f.digest.as_ref().ok_or_else(|| (3, "missing file digest".into()))?;
        let blob = parse_re_digest(d)?;
        let rel = format!("{prefix}/{}", f.name);
        core.stage_file(view_id, rel.as_bytes(), blob, f.is_executable)
            .map_err(|e| (13, format!("stage_file({rel}): {e:?}")))?;
    }
    for s in &dir.symlinks {
        let rel = format!("{prefix}/{}", s.name);
        core.stage_symlink(view_id, rel.as_bytes(), s.target.as_bytes().to_vec())
            .map_err(|e| (13, format!("stage_symlink({rel}): {e:?}")))?;
    }
    for sub in &dir.directories {
        let rel = format!("{prefix}/{}", sub.name);
        core.stage_dir(view_id, rel.as_bytes())
            .map_err(|e| (13, format!("stage_dir({rel}): {e:?}")))?;
        if let Some(d) = &sub.digest {
            let b = parse_re_digest(d)?;
            if let Some(sub_dir) = children.get(&b) {
                stage_re_dir(core, view_id, &rel, sub_dir, children)?;
            }
        }
    }
    Ok(())
}

pub fn parse_re_digest(d: &ReDigest) -> Result<BlobId, (i32, String)> {
    if d.size_bytes < 0 || d.hash.len() != 64 {
        return Err((3, format!("invalid SHA-256 digest: {}:{}", d.hash, d.size_bytes)));
    }
    let mut sha256 = [0u8; 32];
    for i in 0..32 {
        sha256[i] = u8::from_str_radix(&d.hash[i * 2..i * 2 + 2], 16)
            .map_err(|_| (3, format!("invalid hex in digest {}", d.hash)))?;
    }
    Ok(BlobId {
        sha256,
        size: d.size_bytes as u64,
    })
}

pub fn blob_to_locator_any(blob: BlobId) -> prost_types::Any {
    let loc = FileArtifactLocator {
        digest: Some(ReDigest {
            hash: blob.hex(),
            size_bytes: blob.size as i64,
        }),
    };
    prost_types::Any {
        type_url: "type.googleapis.com/bazel_output_service_rev2.FileArtifactLocator".into(),
        value: loc.encode_to_vec(),
    }
}

// ============================================================================
// Tonic gRPC Service Wiring (no build.rs needed)
// ============================================================================

impl NamedService for BazelRosService {
    const NAME: &'static str = "bazel_output_service.BazelOutputService";
}

macro_rules! unary_svc {
    ($name:ident, $req:ty, $resp:ty, $method:ident) => {
        struct $name(BazelRosService);
        impl UnaryService<$req> for $name {
            type Response = $resp;
            type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<$resp>, Status>> + Send>>;
            fn call(&mut self, request: tonic::Request<$req>) -> Self::Future {
                let svc = self.0.clone();
                Box::pin(async move { svc.$method(request.into_inner()).map(tonic::Response::new) })
            }
        }
    };
}

unary_svc!(CleanSvc, CleanRequest, CleanResponse, handle_clean);
unary_svc!(StartBuildSvc, StartBuildRequest, StartBuildResponse, handle_start_build);
unary_svc!(StageArtifactsSvc, StageArtifactsRequest, StageArtifactsResponse, handle_stage_artifacts);
unary_svc!(FinalizeArtifactsSvc, FinalizeArtifactsRequest, FinalizeArtifactsResponse, handle_finalize_artifacts);
unary_svc!(FinalizeBuildSvc, FinalizeBuildRequest, FinalizeBuildResponse, handle_finalize_build);
unary_svc!(BatchStatSvc, BatchStatRequest, BatchStatResponse, handle_batch_stat);

impl tonic::codegen::Service<Request<BoxBody>> for BazelRosService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let svc = self.clone();
        match req.uri().path() {
            "/bazel_output_service.BazelOutputService/Clean" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(CleanSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/StartBuild" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(StartBuildSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/StageArtifacts" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(StageArtifactsSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/FinalizeArtifacts" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(FinalizeArtifactsSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/FinalizeBuild" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(FinalizeBuildSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/BatchStat" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(BatchStatSvc(svc), req).await)
            }),
            _ => Box::pin(async move {
                let status = Status::unimplemented("unknown BazelOutputService method");
                Ok(status.into_http())
            }),
        }
    }
}

pub struct RosServer {
    addr: SocketAddr,
    metrics: Arc<RosMetrics>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    rt: Option<tokio::runtime::Runtime>,
}

impl RosServer {
    pub fn start(core: Arc<FsCore>, mount_root: PathBuf) -> std::io::Result<Self> {
        Self::start_service("127.0.0.1:0", BazelRosService::new(core, mount_root))
    }

    pub fn start_service(bind_addr: &str, svc: BazelRosService) -> std::io::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let metrics = svc.metrics();
        let bind_owned = bind_addr.to_string();
        let (addr, shutdown_tx) = rt.block_on(async move {
            let listener = TcpListener::bind(&bind_owned).await?;
            let addr = listener.local_addr()?;
            let incoming = TcpListenerStream::new(listener);
            let (tx, rx) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(svc)
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = rx.await;
                    })
                    .await;
            });
            Ok::<_, std::io::Error>((addr, tx))
        })?;
        Ok(Self {
            addr,
            metrics,
            shutdown_tx: Some(shutdown_tx),
            rt: Some(rt),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn metrics(&self) -> &Arc<RosMetrics> {
        &self.metrics
    }

    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(rt) = self.rt.take() {
            rt.shutdown_timeout(std::time::Duration::from_secs(2));
        }
    }
}

impl Drop for RosServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(rt) = self.rt.take() {
            rt.shutdown_timeout(std::time::Duration::from_secs(2));
        }
    }
}
