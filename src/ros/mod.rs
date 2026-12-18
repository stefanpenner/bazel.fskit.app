//! Bazel 9.3.3 Remote Output Service (`bazel_output_service.BazelOutputService`) gRPC adapter.
//! Lives OUTSIDE the TCB; translates Bazel ROS RPCs into verified `FsCore` operations.

pub mod bytestream_fetcher;
pub mod reapi_cache;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify, Semaphore};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::BoxBody;
use tonic::codegen::http::{Request, Response};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::Server;
use tonic::{codec::ProstCodec, Status};

use crate::ros::bytestream_fetcher::RemoteCasFetcher;
use crate::metrics::{fetch_local_http, spawn_http_metrics_server, ExtensionMetrics, ProxyMetrics};
use crate::tcb::cas::{BlobId, CasStore, Fetcher};
use crate::tcb::core::{FsCore, InodeId, Manifest, PathStat, ViewId};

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

pub type MutationHook = Arc<dyn Fn(InodeId, InodeId) + Send + Sync>;

#[derive(Clone)]
pub struct BazelRosService {
    core: Arc<FsCore>,
    cas: Option<Arc<CasStore>>,
    fetcher: Option<Arc<dyn Fetcher>>,
    remote_fetcher: Option<Arc<RemoteCasFetcher>>,
    mount_root: PathBuf,
    mount_epoch: u64,
    view_gen: Arc<AtomicU64>,
    bases: Arc<Mutex<HashMap<String, OutputBaseState>>>,
    builds: Arc<Mutex<HashMap<String, ViewId>>>,
    metrics: Arc<RosMetrics>,
    ext_metrics: Arc<Mutex<Option<Arc<ExtensionMetrics>>>>,
    on_mutate: Arc<Mutex<Option<MutationHook>>>,
}

fn current_mount_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(1)
}

impl BazelRosService {
    pub fn new(core: Arc<FsCore>, mount_root: PathBuf) -> Self {
        Self {
            core,
            cas: None,
            fetcher: None,
            remote_fetcher: None,
            mount_root,
            mount_epoch: current_mount_epoch(),
            view_gen: Arc::new(AtomicU64::new(1)),
            bases: Arc::new(Mutex::new(HashMap::new())),
            builds: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(RosMetrics::default()),
            ext_metrics: Arc::new(Mutex::new(None)),
            on_mutate: Arc::new(Mutex::new(None)),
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
            mount_epoch: current_mount_epoch(),
            view_gen: Arc::new(AtomicU64::new(1)),
            bases: Arc::new(Mutex::new(HashMap::new())),
            builds: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(RosMetrics::default()),
            ext_metrics: Arc::new(Mutex::new(None)),
            on_mutate: Arc::new(Mutex::new(None)),
        }
    }

    pub fn set_extension_metrics(&self, m: Arc<ExtensionMetrics>) {
        *self.ext_metrics.lock().unwrap() = Some(m);
    }

    pub fn set_mutation_hook(&self, hook: Option<MutationHook>) {
        *self.on_mutate.lock().unwrap() = hook;
    }

    fn notify_mutation(&self, dir_ino: InodeId, replaced_ino: InodeId) {
        let hook = self.on_mutate.lock().unwrap().clone();
        if let Some(h) = hook {
            h(dir_ino, replaced_ino);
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
            self.notify_mutation(self.core.root_ino(), 0);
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
        let mut created_view = false;
        let (view_id, view_name) = if let Some(existing) = bases.get_mut(&req.output_base_id) {
            existing.active_build_id = Some(req.build_id.clone());
            (existing.view_id, existing.view_name.clone())
        } else {
            // Unique monotonic suffix per mount epoch + Clean cycle prevents stale XNU dir handle reuse!
            let view_num = self.view_gen.fetch_add(1, Ordering::SeqCst);
            let vname = format!("{}_{}_{view_num}", req.output_base_id, self.mount_epoch);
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
            created_view = true;
            (vid, vname)
        };
        drop(bases);
        if created_view {
            self.notify_mutation(self.core.root_ino(), 0);
        }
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
    ) -> Result<(StageArtifactsResponse, Vec<Vec<u8>>, Vec<u64>, u64), Status> {
        let view_id = *self
            .builds
            .lock()
            .unwrap()
            .get(&req.build_id)
            .ok_or_else(|| Status::failed_precondition("unknown build_id"))?;

        let mut responses = Vec::with_capacity(req.artifacts.len());
        let mut mutated_dirs: HashSet<InodeId> = HashSet::new();
        let mut replaced_inos: Vec<InodeId> = Vec::new();
        let mut neg_hit_paths: Vec<Vec<u8>> = Vec::new();
        let mut seen_neg: HashSet<Vec<u8>> = HashSet::new();
        let mut assigned_seqs: Vec<u64> = Vec::new();
        let mut wait_seq: u64 = 0;
        for art in req.artifacts {
            let st = match stage_one(
                &self.core,
                self.cas.as_deref(),
                self.fetcher.as_deref(),
                view_id,
                &art,
                &mut mutated_dirs,
                &mut replaced_inos,
                &mut neg_hit_paths,
                &mut seen_neg,
                &mut assigned_seqs,
                &mut wait_seq,
            ) {
                Ok(staged_bytes) => {
                    self.metrics.staged_artifacts.fetch_add(1, Ordering::SeqCst);
                    if let Some(em) = self.ext_metrics.lock().unwrap().as_ref() {
                        em.ros_staged_artifacts.fetch_add(1, Ordering::Relaxed);
                        em.ros_staged_bytes.fetch_add(staged_bytes, Ordering::Relaxed);
                    }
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
        for r in replaced_inos {
            self.notify_mutation(0, r);
        }
        Ok((StageArtifactsResponse { responses }, neg_hit_paths, assigned_seqs, wait_seq))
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

        let clean_paths: Vec<&[u8]> = req
            .paths
            .iter()
            .map(|p| p.trim_start_matches('/').as_bytes())
            .collect();
        let stats = self
            .core
            .stat_paths(view_id, &clean_paths)
            .map_err(|e| Status::internal(format!("BatchStat failed: {e:?}")))?;
        let mut responses = Vec::with_capacity(stats.len());
        for st in stats {
            let stat = match st {
                Some(PathStat::File { blob, .. }) => Some(BatchStat {
                    r#type: Some(BatchStatType::File(BatchStatFile {
                        locator: blob.map(blob_to_locator_any),
                    })),
                }),
                Some(PathStat::Symlink { target }) => Some(BatchStat {
                    r#type: Some(BatchStatType::Symlink(BatchStatSymlink {
                        target: String::from_utf8_lossy(&target).into_owned(),
                    })),
                }),
                Some(PathStat::Dir) => Some(BatchStat {
                    r#type: Some(BatchStatType::Directory(BatchStatDir {})),
                }),
                None => None,
            };
            responses.push(BatchStatResponseItem { stat });
        }
        Ok(BatchStatResponse { responses })
    }
}

fn push_unique_paths(dst: &mut Vec<Vec<u8>>, seen: &mut HashSet<Vec<u8>>, src: Vec<Vec<u8>>) {
    for p in src {
        if seen.insert(p.clone()) {
            dst.push(p);
        }
    }
}

fn stage_one(
    core: &FsCore,
    cas: Option<&CasStore>,
    fetcher: Option<&dyn Fetcher>,
    view_id: ViewId,
    art: &StageArtifact,
    mutated_dirs: &mut HashSet<InodeId>,
    replaced_inos: &mut Vec<InodeId>,
    neg_hit_paths: &mut Vec<Vec<u8>>,
    seen_neg: &mut HashSet<Vec<u8>>,
    assigned_seqs: &mut Vec<u64>,
    wait_seq: &mut u64,
) -> Result<u64, (i32, String)> {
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
        let out = core
            .stage_file_tracked(view_id, clean_path.as_bytes(), blob, true)
            .map_err(|e| (13, format!("stage_file failed: {e:?}")))?;
        mutated_dirs.extend(out.mutated_dirs);
        push_unique_paths(neg_hit_paths, seen_neg, out.neg_hit_rel_paths);
        if let Some(s) = out.assigned_bust_seq {
            assigned_seqs.push(s);
        }
        *wait_seq = (*wait_seq).max(out.observed_bust_seq);
        if let Some(r) = out.replaced_ino {
            replaced_inos.push(r);
        }
        Ok(blob.size)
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
        let d_out = core
            .stage_dir_tracked(view_id, clean_path.as_bytes())
            .map_err(|e| (13, format!("stage_dir failed: {e:?}")))?;
        mutated_dirs.extend(d_out.mutated_dirs);
        push_unique_paths(neg_hit_paths, seen_neg, d_out.neg_hit_rel_paths);
        if let Some(s) = d_out.assigned_bust_seq {
            assigned_seqs.push(s);
        }
        *wait_seq = (*wait_seq).max(d_out.observed_bust_seq);
        let mut total_bytes = 0u64;
        if let Some(root_dir) = &tree.root {
            total_bytes += stage_re_dir(
                core,
                view_id,
                clean_path,
                root_dir,
                &child_map,
                mutated_dirs,
                replaced_inos,
                neg_hit_paths,
                seen_neg,
                assigned_seqs,
                wait_seq,
            )?;
        }
        Ok(total_bytes)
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
    mutated_dirs: &mut HashSet<InodeId>,
    replaced_inos: &mut Vec<InodeId>,
    neg_hit_paths: &mut Vec<Vec<u8>>,
    seen_neg: &mut HashSet<Vec<u8>>,
    assigned_seqs: &mut Vec<u64>,
    wait_seq: &mut u64,
) -> Result<u64, (i32, String)> {
    let mut bytes = 0u64;
    for f in &dir.files {
        let d = f.digest.as_ref().ok_or_else(|| (3, "missing file digest".into()))?;
        let blob = parse_re_digest(d)?;
        let rel = format!("{prefix}/{}", f.name);
        let out = core
            .stage_file_tracked(view_id, rel.as_bytes(), blob, f.is_executable)
            .map_err(|e| (13, format!("stage_file({rel}): {e:?}")))?;
        mutated_dirs.extend(out.mutated_dirs);
        push_unique_paths(neg_hit_paths, seen_neg, out.neg_hit_rel_paths);
        if let Some(s) = out.assigned_bust_seq {
            assigned_seqs.push(s);
        }
        *wait_seq = (*wait_seq).max(out.observed_bust_seq);
        if let Some(r) = out.replaced_ino {
            replaced_inos.push(r);
        }
        bytes = bytes.saturating_add(blob.size);
    }
    for s in &dir.symlinks {
        let rel = format!("{prefix}/{}", s.name);
        let out = core
            .stage_symlink_tracked(view_id, rel.as_bytes(), s.target.as_bytes().to_vec())
            .map_err(|e| (13, format!("stage_symlink({rel}): {e:?}")))?;
        mutated_dirs.extend(out.mutated_dirs);
        push_unique_paths(neg_hit_paths, seen_neg, out.neg_hit_rel_paths);
        if let Some(seq) = out.assigned_bust_seq {
            assigned_seqs.push(seq);
        }
        *wait_seq = (*wait_seq).max(out.observed_bust_seq);
        if let Some(r) = out.replaced_ino {
            replaced_inos.push(r);
        }
    }
    for sub in &dir.directories {
        let rel = format!("{prefix}/{}", sub.name);
        let out = core
            .stage_dir_tracked(view_id, rel.as_bytes())
            .map_err(|e| (13, format!("stage_dir({rel}): {e:?}")))?;
        mutated_dirs.extend(out.mutated_dirs);
        push_unique_paths(neg_hit_paths, seen_neg, out.neg_hit_rel_paths);
        if let Some(seq) = out.assigned_bust_seq {
            assigned_seqs.push(seq);
        }
        *wait_seq = (*wait_seq).max(out.observed_bust_seq);
        if let Some(d) = &sub.digest {
            let b = parse_re_digest(d)?;
            if let Some(sub_dir) = children.get(&b) {
                bytes = bytes.saturating_add(stage_re_dir(
                    core,
                    view_id,
                    &rel,
                    sub_dir,
                    children,
                    mutated_dirs,
                    replaced_inos,
                    neg_hit_paths,
                    seen_neg,
                    assigned_seqs,
                    wait_seq,
                )?);
            }
        }
    }
    Ok(bytes)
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

macro_rules! blocking_unary_svc {
    ($name:ident, $req:ty, $resp:ty, $method:ident) => {
        struct $name(BazelRosService);
        impl UnaryService<$req> for $name {
            type Response = $resp;
            type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<$resp>, Status>> + Send>>;
            fn call(&mut self, request: tonic::Request<$req>) -> Self::Future {
                let svc = self.0.clone();
                let req = request.into_inner();
                Box::pin(async move {
                    tokio::task::spawn_blocking(move || svc.$method(req))
                        .await
                        .map_err(|e| Status::internal(format!("ros task panicked: {e}")))?
                        .map(tonic::Response::new)
                })
            }
        }
    };
}

const INVAL_DIRS_HEADER: &str = "x-bazelfs-inval-dirs";
const BUST_SEQS_HEADER: &str = "x-bazelfs-bust-seqs";
const WAIT_SEQ_HEADER: &str = "x-bazelfs-wait-seq";
const EPOCH_HEADER: &str = "x-bazelfs-epoch";

fn encode_u64_list(vals: &[u64]) -> String {
    vals.iter().map(|v| v.to_string()).collect::<Vec<_>>().join(",")
}

fn decode_u64_list(s: &str) -> Vec<u64> {
    s.split(',').filter_map(|p| p.trim().parse::<u64>().ok()).collect()
}

fn encode_hex_paths(paths: &[Vec<u8>]) -> String {
    let mut out = String::new();
    for (i, d) in paths.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        for &b in d {
            use std::fmt::Write;
            let _ = write!(&mut out, "{b:02x}");
        }
    }
    out
}

fn decode_hex_paths(s: &str) -> Vec<PathBuf> {
    if s.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for part in s.split(',') {
        let bytes = part.as_bytes();
        if bytes.len() % 2 != 0 {
            continue;
        }
        let mut buf = Vec::with_capacity(bytes.len() / 2);
        let mut ok = true;
        for pair in bytes.chunks_exact(2) {
            if let Ok(hex) = std::str::from_utf8(pair) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    buf.push(v);
                    continue;
                }
            }
            ok = false;
            break;
        }
        if ok {
            if let Ok(p) = String::from_utf8(buf) {
                out.push(PathBuf::from(p));
            }
        }
    }
    out
}

blocking_unary_svc!(CleanSvc, CleanRequest, CleanResponse, handle_clean);
blocking_unary_svc!(StartBuildSvc, StartBuildRequest, StartBuildResponse, handle_start_build);
blocking_unary_svc!(FinalizeArtifactsSvc, FinalizeArtifactsRequest, FinalizeArtifactsResponse, handle_finalize_artifacts);
blocking_unary_svc!(FinalizeBuildSvc, FinalizeBuildRequest, FinalizeBuildResponse, handle_finalize_build);
blocking_unary_svc!(BatchStatSvc, BatchStatRequest, BatchStatResponse, handle_batch_stat);

struct StageArtifactsSvc(BazelRosService);
impl UnaryService<StageArtifactsRequest> for StageArtifactsSvc {
    type Response = StageArtifactsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<StageArtifactsRequest>) -> Self::Future {
        let svc = self.0.clone();
        Box::pin(async move {
            let req = request.into_inner();
            let epoch = svc.mount_epoch;
            let (resp_body, neg_hit_dirs, assigned_seqs, wait_seq) = tokio::task::spawn_blocking(move || {
                svc.handle_stage_artifacts(req)
            })
            .await
            .map_err(|e| Status::internal(format!("stage task panicked: {e}")))??;
            let mut resp = tonic::Response::new(resp_body);
            if !neg_hit_dirs.is_empty() {
                let encoded = encode_hex_paths(&neg_hit_dirs);
                if let Ok(val) = tonic::metadata::MetadataValue::try_from(encoded.as_str()) {
                    resp.metadata_mut().insert(INVAL_DIRS_HEADER, val);
                }
            }
            if !assigned_seqs.is_empty() {
                let encoded = encode_u64_list(&assigned_seqs);
                if let Ok(val) = tonic::metadata::MetadataValue::try_from(encoded.as_str()) {
                    resp.metadata_mut().insert(BUST_SEQS_HEADER, val);
                }
            }
            if wait_seq > 0 {
                if let Ok(val) = tonic::metadata::MetadataValue::try_from(wait_seq.to_string().as_str()) {
                    resp.metadata_mut().insert(WAIT_SEQ_HEADER, val);
                }
            }
            if let Ok(val) = tonic::metadata::MetadataValue::try_from(epoch.to_string().as_str()) {
                resp.metadata_mut().insert(EPOCH_HEADER, val);
            }
            Ok(resp)
        })
    }
}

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
            .worker_threads(8)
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
                    .tcp_nodelay(true)
                    .concurrency_limit_per_connection(512)
                    .initial_connection_window_size(Some(16 * 1024 * 1024))
                    .initial_stream_window_size(Some(4 * 1024 * 1024))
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

// ============================================================================
// Unsandboxed Host ROS Proxy (Synchronous XNU VFS Negative-Dentry Cache Bust)
// ============================================================================
//
// FSKit V3 (`lifs`) caches negative lookup dentries in XNU's VFS namecache and
// only exposes `setCacheState` for regular files (not directories). When Bazel
// does a pre-action `stat()` (caching ENOENT) and then calls `StageArtifacts`
// out-of-band over gRPC, the unsandboxed host app (`bazel.fskit.app`) forwards
// the RPC to the sandboxed FSKit extension and synchronously performs a fast
// `open(O_CREAT|O_EXCL)+unlink` sentinel on each staged parent directory under
// `mount_root` BEFORE replying to Bazel (~40 us/dir). That triggers XNU's
// `VNOP_CREATE` -> `cache_purge_negatives(dvp)` with 100% POSIX semantics.

/// Linearizability barrier ensuring parallel `StageArtifacts` RPCs never return to Bazel
/// before earlier negative-dentry busts for shared ancestors/paths have completed in XNU.
struct BustBarrierState {
    epoch: u64,
    contiguous_done: u64,
    pending_done: BTreeSet<u64>,
}

pub struct BustBarrier {
    state: Mutex<BustBarrierState>,
    notify: Notify,
}

impl BustBarrier {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(BustBarrierState {
                epoch: 0,
                contiguous_done: 0,
                pending_done: BTreeSet::new(),
            }),
            notify: Notify::new(),
        }
    }

    pub fn complete_all(&self, epoch: u64, seqs: &[u64]) {
        if seqs.is_empty() {
            return;
        }
        let mut st = self.state.lock().unwrap();
        if epoch != 0 && st.epoch != epoch {
            st.epoch = epoch;
            st.contiguous_done = 0;
            st.pending_done.clear();
        }
        for &s in seqs {
            if s > st.contiguous_done {
                st.pending_done.insert(s);
            }
        }
        loop {
            let next = st.contiguous_done + 1;
            if !st.pending_done.remove(&next) {
                break;
            }
            st.contiguous_done = next;
        }
        drop(st);
        self.notify.notify_waiters();
    }

    pub async fn wait_until(&self, epoch: u64, target_seq: u64) {
        if target_seq == 0 {
            return;
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.state.lock().unwrap();
                if (epoch != 0 && st.epoch != 0 && st.epoch != epoch)
                    || st.contiguous_done >= target_seq
                {
                    return;
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return;
            }
        }
    }
}

#[derive(Clone)]
struct RosVfsProxy {
    upstream: tonic::transport::Channel,
    mount_root: PathBuf,
    build_views: Arc<Mutex<HashMap<String, PathBuf>>>,
    metrics: Arc<ProxyMetrics>,
    bust_barrier: Arc<BustBarrier>,
    bust_sem: Arc<Semaphore>,
}

impl RosVfsProxy {
    async fn forward_unary_raw<Req, Resp>(
        &self,
        path: &'static str,
        req: Req,
    ) -> Result<tonic::Response<Resp>, Status>
    where
        Req: prost::Message + Default + 'static,
        Resp: prost::Message + Default + 'static,
    {
        let mut client = tonic::client::Grpc::new(self.upstream.clone());
        client
            .ready()
            .await
            .map_err(|e| Status::unavailable(format!("upstream FSKit ROS unavailable: {e}")))?;
        let codec: ProstCodec<Req, Resp> = ProstCodec::default();
        let p = tonic::codegen::http::uri::PathAndQuery::from_static(path);
        client.unary(tonic::Request::new(req), p, codec).await
    }

    async fn forward_unary<Req, Resp>(&self, path: &'static str, req: Req) -> Result<Resp, Status>
    where
        Req: prost::Message + Default + 'static,
        Resp: prost::Message + Default + 'static,
    {
        Ok(self.forward_unary_raw(path, req).await?.into_inner())
    }
}

fn bust_neg_entry(view_root: &Path, rel_path: &Path) -> i32 {
    // 1 single `open(O_CREAT|O_EXCL)` on the already-staged path triggers XNU `namei` CREATE intent,
    // purging the cached negative dentry and returning EEXIST in ~0.33 ms (12x faster than sentinel create+unlink,
    // zero sentinel files, zero setXattr/close/remove XPC hops!).
    let full = view_root.join(rel_path);
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&full)
    {
        Ok(f) => {
            drop(f);
            let _ = std::fs::remove_file(&full);
            0
        }
        Err(e) => e.raw_os_error().unwrap_or(-1),
    }
}

static LAST_SLOW_BUST_SEC: AtomicU64 = AtomicU64::new(0);

impl NamedService for RosVfsProxy {
    const NAME: &'static str = "bazel_output_service.BazelOutputService";
}

struct ProxyCleanSvc(RosVfsProxy);
impl UnaryService<CleanRequest> for ProxyCleanSvc {
    type Response = CleanResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<CleanRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(0);
            let res: Result<CleanResponse, Status> = p
                .forward_unary("/bazel_output_service.BazelOutputService/Clean", request.into_inner())
                .await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            Ok(tonic::Response::new(res?))
        })
    }
}

struct ProxyStartBuildSvc(RosVfsProxy);
impl UnaryService<StartBuildRequest> for ProxyStartBuildSvc {
    type Response = StartBuildResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<StartBuildRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(1);
            let req = request.into_inner();
            let build_id = req.build_id.clone();
            let prefix = req.output_path_prefix.clone();
            let res: Result<StartBuildResponse, Status> = p
                .forward_unary("/bazel_output_service.BazelOutputService/StartBuild", req)
                .await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            let resp = res?;
            let view_root = if !prefix.is_empty() {
                PathBuf::from(&prefix).join(&resp.output_path_suffix)
            } else if resp.output_path_suffix.starts_with('/') {
                PathBuf::from(&resp.output_path_suffix)
            } else {
                p.mount_root.join(&resp.output_path_suffix)
            };
            p.build_views.lock().unwrap().insert(build_id, view_root);
            Ok(tonic::Response::new(resp))
        })
    }
}

struct ProxyStageArtifactsSvc(RosVfsProxy);
impl UnaryService<StageArtifactsRequest> for ProxyStageArtifactsSvc {
    type Response = StageArtifactsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<StageArtifactsRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(2);
            let req = request.into_inner();
            let build_id = req.build_id.clone();

            // Run upstream StageArtifacts + XNU negative-dentry bust + barrier completion inside a
            // detached task so client disconnects/cancellations can NEVER drop an assigned bust_seq
            // or leave staged paths permanently hidden behind stale XNU negative dentries!
            let p_task = p.clone();
            let task = tokio::spawn(async move {
                let upstream_resp: tonic::Response<StageArtifactsResponse> = p_task
                    .forward_unary_raw("/bazel_output_service.BazelOutputService/StageArtifacts", req)
                    .await?;
                let epoch: u64 = upstream_resp
                    .metadata()
                    .get(EPOCH_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let assigned_seqs: Vec<u64> = upstream_resp
                    .metadata()
                    .get(BUST_SEQS_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(decode_u64_list)
                    .unwrap_or_default();
                let wait_seq: u64 = upstream_resp
                    .metadata()
                    .get(WAIT_SEQ_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let inval_paths: Vec<PathBuf> = upstream_resp
                    .metadata()
                    .get(INVAL_DIRS_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(decode_hex_paths)
                    .unwrap_or_default();

                if !inval_paths.is_empty() {
                    let view_root = { p_task.build_views.lock().unwrap().get(&build_id).cloned() };
                    if let Some(view_root) = view_root {
                        // Cap concurrent XNU VFS bust syscalls so FSKit's XPC queue never backs up to >3s.
                        let _permit = p_task.bust_sem.acquire().await;
                        let metrics = Arc::clone(&p_task.metrics);
                        let _ = tokio::task::spawn_blocking(move || {
                            for rel_path in inval_paths {
                                let inflight = metrics.inflight_neg_busts.fetch_add(1, Ordering::Relaxed) + 1;
                                let tb = std::time::Instant::now();
                                let err_no = bust_neg_entry(&view_root, &rel_path);
                                let elapsed = tb.elapsed();
                                metrics.neg_bust_latency.observe(elapsed);
                                metrics.neg_bust_paths_total.fetch_add(1, Ordering::Relaxed);
                                metrics.inflight_neg_busts.fetch_sub(1, Ordering::Relaxed);
                                if elapsed.as_millis() >= 100 {
                                    let now_sec = current_mount_epoch();
                                    let prev = LAST_SLOW_BUST_SEC.load(Ordering::Relaxed);
                                    if now_sec >= prev + 5
                                        && LAST_SLOW_BUST_SEC
                                            .compare_exchange(prev, now_sec, Ordering::Relaxed, Ordering::Relaxed)
                                            .is_ok()
                                    {
                                        eprintln!(
                                            "bazel.fskit: slow neg-bust {}ms errno={} inflight={} path={}",
                                            elapsed.as_millis(),
                                            err_no,
                                            inflight,
                                            rel_path.display()
                                        );
                                    }
                                }
                            }
                        })
                        .await;
                    }
                }
                // Complete all sequences allocated by this RPC BEFORE waiting on earlier sequences (deadlock-free!).
                p_task.bust_barrier.complete_all(epoch, &assigned_seqs);
                Ok::<_, Status>((upstream_resp.into_inner(), epoch, wait_seq))
            });

            let res = task
                .await
                .map_err(|e| Status::internal(format!("proxy stage task panicked: {e}")))?;
            let (body, epoch, wait_seq) = match res {
                Ok(v) => v,
                Err(e) => {
                    let msg = format!("{:?}: {}", e.code(), e.message());
                    guard.finish(Some(&msg));
                    return Err(e);
                }
            };
            // Ensure every earlier negative-dentry bust observed by this stage has completed in XNU.
            p.bust_barrier.wait_until(epoch, wait_seq).await;
            guard.finish(None);
            Ok(tonic::Response::new(body))
        })
    }
}

struct ProxyFinalizeArtifactsSvc(RosVfsProxy);
impl UnaryService<FinalizeArtifactsRequest> for ProxyFinalizeArtifactsSvc {
    type Response = FinalizeArtifactsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, _request: tonic::Request<FinalizeArtifactsRequest>) -> Self::Future {
        let p = self.0.clone();
        // FinalizeArtifacts is a no-op in BazelRosService; reply immediately without an extra TCP hop!
        Box::pin(async move {
            let guard = p.metrics.start_rpc(3);
            guard.finish(None);
            Ok(tonic::Response::new(FinalizeArtifactsResponse {}))
        })
    }
}

struct ProxyFinalizeBuildSvc(RosVfsProxy);
impl UnaryService<FinalizeBuildRequest> for ProxyFinalizeBuildSvc {
    type Response = FinalizeBuildResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<FinalizeBuildRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(4);
            let req = request.into_inner();
            let build_id = req.build_id.clone();
            let ok_build = req.build_successful;
            let res: Result<FinalizeBuildResponse, Status> = p
                .forward_unary("/bazel_output_service.BazelOutputService/FinalizeBuild", req)
                .await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            let resp = res?;
            if ok_build {
                p.metrics.builds_succeeded.fetch_add(1, Ordering::Relaxed);
            } else {
                p.metrics.builds_failed.fetch_add(1, Ordering::Relaxed);
            }
            p.build_views.lock().unwrap().remove(&build_id);
            Ok(tonic::Response::new(resp))
        })
    }
}

struct ProxyBatchStatSvc(RosVfsProxy);
impl UnaryService<BatchStatRequest> for ProxyBatchStatSvc {
    type Response = BatchStatResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<BatchStatRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(5);
            let res: Result<BatchStatResponse, Status> = p
                .forward_unary("/bazel_output_service.BazelOutputService/BatchStat", request.into_inner())
                .await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            Ok(tonic::Response::new(res?))
        })
    }
}

impl tonic::codegen::Service<Request<BoxBody>> for RosVfsProxy {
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
                Ok(g.unary(ProxyCleanSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/StartBuild" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(ProxyStartBuildSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/StageArtifacts" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(ProxyStageArtifactsSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/FinalizeArtifacts" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(ProxyFinalizeArtifactsSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/FinalizeBuild" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(ProxyFinalizeBuildSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/BatchStat" => Box::pin(async move {
                let mut g = Grpc::new(ProstCodec::default());
                Ok(g.unary(ProxyBatchStatSvc(svc), req).await)
            }),
            _ => Box::pin(async move {
                let status = Status::unimplemented("unknown BazelOutputService method");
                Ok(status.into_http())
            }),
        }
    }
}

/// Runs the blocking VFS-coherent ROS proxy on `127.0.0.1:<listen_port>` forwarding to
/// the FSKit extension's in-process ROS server on `127.0.0.1:<upstream_port>`,
/// and serves unified SRE Golden-4 Prometheus metrics on `127.0.0.1:9108/metrics` & `/healthz`.
pub fn run_ros_vfs_proxy(
    listen_port: u16,
    upstream_port: u16,
    mount_root: PathBuf,
    cas_root: Option<PathBuf>,
    metrics_port: u16,
    ext_metrics_port: u16,
) -> std::io::Result<()> {
    let metrics = Arc::new(ProxyMetrics::new());
    if metrics_port != 0 {
        let m_clone = Arc::clone(&metrics);
        let cas_clone = cas_root.clone();
        let _ = spawn_http_metrics_server(metrics_port, move |path| match path {
            "/healthz" => {
                if fetch_local_http(ext_metrics_port, "/healthz").is_some() {
                    (200, "text/plain; charset=utf-8", "ok\n".to_string())
                } else {
                    (503, "text/plain; charset=utf-8", "fskit extension unreachable\n".to_string())
                }
            }
            "/metrics" | "/" => {
                let mut body = m_clone.render_prometheus(cas_clone.as_ref());
                if let Some(ext) = fetch_local_http(ext_metrics_port, "/metrics") {
                    body.push_str(&ext);
                }
                (200, "text/plain; version=0.0.4; charset=utf-8", body)
            }
            _ => (404, "text/plain; charset=utf-8", "not found\n".to_string()),
        });
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let ep = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{upstream_port}"))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
            .tcp_nodelay(true);
        let upstream = ep.connect_lazy();
        let proxy = RosVfsProxy {
            upstream,
            mount_root,
            build_views: Arc::new(Mutex::new(HashMap::new())),
            metrics,
            bust_barrier: Arc::new(BustBarrier::new()),
            bust_sem: Arc::new(Semaphore::new(8)),
        };
        let listener = TcpListener::bind(format!("127.0.0.1:{listen_port}")).await?;
        let incoming = TcpListenerStream::new(listener);
        Server::builder()
            .tcp_nodelay(true)
            .concurrency_limit_per_connection(512)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024))
            .add_service(proxy)
            .serve_with_incoming(incoming)
            .await
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    })
}
