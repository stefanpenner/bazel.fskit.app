//! Bazel 9.3+ Remote Output Service (`bazel_output_service.BazelOutputService`) gRPC adapter.
//! Lives OUTSIDE the TCB; translates Bazel ROS RPCs into verified `FsCore` operations.

pub mod bytestream_fetcher;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify, Semaphore};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::BoxBody;
use tonic::codegen::http::{Request, Response};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::Server;
use tonic::{codec::ProstCodec, Status};

use crate::metrics::{fetch_local_http, spawn_http_metrics_server, ExtensionMetrics, ProxyMetrics};
use crate::ros::bytestream_fetcher::RemoteCasFetcher;
use crate::tcb::cas::{BlobId, CasStore, Fetcher};
use crate::tcb::core::{FsCore, InodeId, NegHit, PathStat, ViewId};

// ============================================================================
// Wire Messages matching Bazel 9.3+ `proto/bazel_output_service*.proto`
// ============================================================================

#[derive(Clone, PartialEq, Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")] pub code: i32,
    #[prost(string, tag = "2")] pub message: String,
    #[prost(message, repeated, tag = "3")] pub details: Vec<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReDigest {
    #[prost(string, tag = "1")] pub hash: String,
    #[prost(int64, tag = "2")] pub size_bytes: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct FileArtifactLocator {
    #[prost(message, optional, tag = "1")] pub digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TreeArtifactLocator {
    #[prost(message, optional, tag = "1")] pub tree_digest: Option<ReDigest>,
    #[prost(message, optional, tag = "2")] pub root_directory_digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct ReFileNode {
    #[prost(string, tag = "1")] name: String,
    #[prost(message, optional, tag = "2")] digest: Option<ReDigest>,
    #[prost(bool, tag = "4")] is_executable: bool,
}

#[derive(Clone, PartialEq, Message)]
struct ReDirectoryNode {
    #[prost(string, tag = "1")] name: String,
    #[prost(message, optional, tag = "2")] digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct ReSymlinkNode {
    #[prost(string, tag = "1")] name: String,
    #[prost(string, tag = "2")] target: String,
}

#[derive(Clone, PartialEq, Message)]
struct ReDirectory {
    #[prost(message, repeated, tag = "1")] files: Vec<ReFileNode>,
    #[prost(message, repeated, tag = "2")] directories: Vec<ReDirectoryNode>,
    #[prost(message, repeated, tag = "3")] symlinks: Vec<ReSymlinkNode>,
}

#[derive(Clone, PartialEq, Message)]
struct ReTreeRaw {
    #[prost(message, optional, tag = "1")] root: Option<ReDirectory>,
    #[prost(bytes = "vec", repeated, tag = "2")] children: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct BustHit {
    #[prost(uint64, tag = "1")] seq: u64,
    #[prost(bytes = "vec", tag = "2")] rel_path: Vec<u8>,
    #[prost(uint64, repeated, tag = "3")] dep_seqs: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct TakeBustBatchRequest {
    #[prost(uint64, tag = "1")] ticket_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct TakeBustBatchResponse {
    #[prost(message, repeated, tag = "1")] neg_hits: Vec<BustHit>,
    #[prost(uint64, repeated, tag = "2")] wait_seqs: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartBuildArgs {
    #[prost(string, tag = "1")] pub remote_cache: String,
    #[prost(string, tag = "2")] pub instance_name: String,
    #[prost(int32, tag = "3")] pub digest_function: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct CleanRequest { #[prost(string, tag = "1")] pub output_base_id: String }
#[derive(Clone, PartialEq, Message)]
pub struct CleanResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct StartBuildRequest {
    #[prost(int32, tag = "1")] pub version: i32,
    #[prost(string, tag = "2")] pub output_base_id: String,
    #[prost(string, tag = "3")] pub build_id: String,
    #[prost(message, optional, tag = "4")] pub args: Option<prost_types::Any>,
    #[prost(string, tag = "5")] pub output_path_prefix: String,
    #[prost(map = "string, string", tag = "6")] pub output_path_aliases: HashMap<String, String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InitialOutputPathContents {
    #[prost(string, tag = "1")] pub build_id: String,
    #[prost(string, repeated, tag = "2")] pub modified_path_prefixes: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartBuildResponse {
    #[prost(message, optional, tag = "1")] pub initial_output_path_contents: Option<InitialOutputPathContents>,
    #[prost(string, tag = "2")] pub output_path_suffix: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifact {
    #[prost(string, tag = "1")] pub path: String,
    #[prost(message, optional, tag = "2")] pub locator: Option<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifactsRequest {
    #[prost(string, tag = "1")] pub build_id: String,
    #[prost(message, repeated, tag = "2")] pub artifacts: Vec<StageArtifact>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StageArtifactResponse { #[prost(message, optional, tag = "1")] pub status: Option<RpcStatus> }
#[derive(Clone, PartialEq, Message)]
pub struct StageArtifactsResponse { #[prost(message, repeated, tag = "1")] pub responses: Vec<StageArtifactResponse> }

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeArtifact {
    #[prost(string, tag = "1")] pub path: String,
    #[prost(message, optional, tag = "2")] pub locator: Option<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeArtifactsRequest {
    #[prost(string, tag = "1")] pub build_id: String,
    #[prost(message, repeated, tag = "2")] pub artifacts: Vec<FinalizeArtifact>,
}
#[derive(Clone, PartialEq, Message)]
pub struct FinalizeArtifactsResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct FinalizeBuildRequest {
    #[prost(string, tag = "1")] pub build_id: String,
    #[prost(bool, tag = "2")] pub build_successful: bool,
}
#[derive(Clone, PartialEq, Message)]
pub struct FinalizeBuildResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatRequest {
    #[prost(string, tag = "1")] pub build_id: String,
    #[prost(string, repeated, tag = "2")] pub paths: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStatFile { #[prost(message, optional, tag = "1")] pub locator: Option<prost_types::Any> }
#[derive(Clone, PartialEq, Message)]
pub struct BatchStatSymlink { #[prost(string, tag = "1")] pub target: String }
#[derive(Clone, PartialEq, Message)]
pub struct BatchStatDir {}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum BatchStatType {
    #[prost(message, tag = "1")] File(BatchStatFile),
    #[prost(message, tag = "2")] Symlink(BatchStatSymlink),
    #[prost(message, tag = "3")] Directory(BatchStatDir),
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchStat { #[prost(oneof = "BatchStatType", tags = "1, 2, 3")] pub r#type: Option<BatchStatType> }
#[derive(Clone, PartialEq, Message)]
pub struct BatchStatResponseItem { #[prost(message, optional, tag = "1")] pub stat: Option<BatchStat> }
#[derive(Clone, PartialEq, Message)]
pub struct BatchStatResponse { #[prost(message, repeated, tag = "1")] pub responses: Vec<BatchStatResponseItem> }

// ============================================================================
// Extension-Side BazelOutputService (runs inside BazelFSExtension on :8981)
// ============================================================================

struct OutputBaseState { view_id: ViewId, view_name: String }

/// Called when `StageArtifacts` replaces an existing regular file inode so FSKit can revoke its UBC cache.
pub type RevokeHook = Arc<dyn Fn(InodeId) + Send + Sync>;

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
    ext_metrics: Arc<Mutex<Option<Arc<ExtensionMetrics>>>>,
    on_revoke: Arc<Mutex<Option<RevokeHook>>>,
    bust_ticket_seq: Arc<AtomicU64>,
    pending_busts: Arc<Mutex<HashMap<u64, TakeBustBatchResponse>>>,
}

fn current_mount_epoch() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(1)
}

type RpcResult<T> = Result<T, Box<Status>>;

struct StageBatchResult {
    response: StageArtifactsResponse,
    neg_hits: Vec<NegHit>,
    wait_seqs: Vec<u64>,
}

impl BazelRosService {
    pub fn new(core: Arc<FsCore>, mount_root: PathBuf) -> Self {
        Self {
            core, cas: None, fetcher: None, remote_fetcher: None, mount_root,
            mount_epoch: current_mount_epoch(),
            view_gen: Arc::new(AtomicU64::new(1)),
            bases: Arc::new(Mutex::new(HashMap::new())),
            builds: Arc::new(Mutex::new(HashMap::new())),
            ext_metrics: Arc::new(Mutex::new(None)),
            on_revoke: Arc::new(Mutex::new(None)),
            bust_ticket_seq: Arc::new(AtomicU64::new(1)),
            pending_busts: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn new_with_remote(
        core: Arc<FsCore>,
        cas: Arc<CasStore>,
        remote_fetcher: Arc<RemoteCasFetcher>,
        mount_root: PathBuf,
    ) -> Self {
        let mut s = Self::new(core, mount_root);
        s.cas = Some(cas);
        s.fetcher = Some(remote_fetcher.clone());
        s.remote_fetcher = Some(remote_fetcher);
        s
    }

    pub fn set_extension_metrics(&self, m: Arc<ExtensionMetrics>) {
        *self.ext_metrics.lock().unwrap() = Some(m);
    }

    pub fn set_revoke_hook(&self, hook: Option<RevokeHook>) {
        *self.on_revoke.lock().unwrap() = hook;
    }

    fn handle_clean(&self, req: CleanRequest) -> RpcResult<CleanResponse> {
        if let Some(base) = self.bases.lock().unwrap().remove(&req.output_base_id) {
            let _ = self.core.drop_view(base.view_id);
            self.builds.lock().unwrap().retain(|_, v| *v != base.view_id);
        }
        Ok(CleanResponse {})
    }

    fn handle_start_build(&self, req: StartBuildRequest) -> RpcResult<StartBuildResponse> {
        if req.version != 1 {
            return Err(Box::new(Status::invalid_argument(format!("unsupported BazelOutputService version {}", req.version))));
        }
        if req.output_base_id.is_empty() || req.build_id.is_empty() {
            return Err(Box::new(Status::invalid_argument("output_base_id and build_id required")));
        }
        if let (Some(rf), Some(any)) = (&self.remote_fetcher, &req.args)
            && any.type_url.ends_with("StartBuildArgs")
            && let Ok(args) = StartBuildArgs::decode(any.value.as_slice())
        {
            rf.apply_start_build_args(&args.remote_cache, &args.instance_name);
        }
        let (view_id, view_name, is_existing) = {
            let mut bases = self.bases.lock().unwrap();
            if let Some(existing) = bases.get(&req.output_base_id) {
                (existing.view_id, existing.view_name.clone(), true)
            } else {
                // Unique monotonic suffix per mount epoch + Clean cycle prevents stale XNU dir handle reuse.
                let view_num = self.view_gen.fetch_add(1, Ordering::SeqCst);
                let vname = format!("{}_{}_{view_num}", req.output_base_id, self.mount_epoch);
                let vid = self.core.create_view(vname.as_bytes())
                    .map_err(|e| Box::new(Status::internal(format!("create_view failed: {e:?}"))))?;
                bases.insert(req.output_base_id.clone(), OutputBaseState { view_id: vid, view_name: vname.clone() });
                (vid, vname, false)
            }
        };
        // If zero external VFS mutations happened since the prior build finalized cleanly,
        // tell Bazel so it can skip scanning unchanged outputs across the entire tree!
        let initial_output_path_contents = if is_existing {
            self.core.begin_build_on_view(view_id).map(|prev_build_id| InitialOutputPathContents {
                build_id: prev_build_id,
                modified_path_prefixes: Vec::new(),
            })
        } else {
            None
        };
        // Per Bazel proto: starting a new build on output_base_id supersedes any unfinalized build on that view.
        {
            let mut builds = self.builds.lock().unwrap();
            builds.retain(|_, &mut v| v != view_id);
            builds.insert(req.build_id, view_id);
        }
        let output_path_suffix = if req.output_path_prefix.is_empty() {
            self.mount_root.join(&view_name).to_string_lossy().into_owned()
        } else {
            view_name
        };
        Ok(StartBuildResponse { initial_output_path_contents, output_path_suffix })
    }

    fn handle_stage_artifacts(&self, req: StageArtifactsRequest) -> RpcResult<StageBatchResult> {
        let view_id = *self.builds.lock().unwrap().get(&req.build_id)
            .ok_or_else(|| Box::new(Status::failed_precondition("unknown build_id")))?;
        let mut responses = Vec::with_capacity(req.artifacts.len());
        let mut replaced_inos = Vec::new();
        let mut neg_hits: Vec<NegHit> = Vec::new();
        let mut wait_seqs: Vec<u64> = Vec::new();
        let mut seen_waits: HashSet<u64> = HashSet::new();
        for art in req.artifacts {
            let st = match stage_one(
                &self.core, self.cas.as_deref(), self.fetcher.as_deref(), view_id, &art,
                &mut replaced_inos, &mut neg_hits, &mut wait_seqs, &mut seen_waits,
            ) {
                Ok(staged_bytes) => {
                    if let Some(em) = self.ext_metrics.lock().unwrap().as_ref() {
                        em.ros_staged_artifacts.fetch_add(1, Ordering::Relaxed);
                        em.ros_staged_bytes.fetch_add(staged_bytes, Ordering::Relaxed);
                    }
                    RpcStatus { code: 0, message: String::new(), details: Vec::new() }
                }
                Err((code, message)) => RpcStatus { code, message, details: Vec::new() },
            };
            responses.push(StageArtifactResponse { status: Some(st) });
        }
        if !replaced_inos.is_empty()
            && let Some(hook) = self.on_revoke.lock().unwrap().clone()
        {
            for r in replaced_inos { hook(r); }
        }
        Ok(StageBatchResult { response: StageArtifactsResponse { responses }, neg_hits, wait_seqs })
    }

    fn handle_finalize_artifacts(&self, _req: FinalizeArtifactsRequest) -> RpcResult<FinalizeArtifactsResponse> {
        Ok(FinalizeArtifactsResponse {})
    }

    fn handle_finalize_build(&self, req: FinalizeBuildRequest) -> RpcResult<FinalizeBuildResponse> {
        if let Some(view_id) = self.builds.lock().unwrap().remove(&req.build_id) {
            self.core.finalize_build_on_view(view_id, req.build_id, req.build_successful);
        }
        Ok(FinalizeBuildResponse {})
    }

    fn handle_batch_stat(&self, req: BatchStatRequest) -> RpcResult<BatchStatResponse> {
        let view_id = *self.builds.lock().unwrap().get(&req.build_id)
            .ok_or_else(|| Box::new(Status::failed_precondition("unknown build_id")))?;
        let clean_paths: Vec<&[u8]> = req.paths.iter().map(|p| p.trim_start_matches('/').as_bytes()).collect();
        let stats = self.core.stat_paths(view_id, &clean_paths)
            .map_err(|e| Box::new(Status::internal(format!("BatchStat failed: {e:?}"))))?;
        let responses = stats.into_iter().map(|st| BatchStatResponseItem {
            stat: st.map(|s| BatchStat {
                r#type: Some(match s {
                    PathStat::File { blob, .. } => BatchStatType::File(BatchStatFile { locator: blob.map(blob_to_locator_any) }),
                    PathStat::Symlink { target } => BatchStatType::Symlink(BatchStatSymlink { target: String::from_utf8_lossy(&target).into_owned() }),
                    PathStat::Dir => BatchStatType::Directory(BatchStatDir {}),
                }),
            }),
        }).collect();
        Ok(BatchStatResponse { responses })
    }

    fn handle_take_bust_batch(&self, req: TakeBustBatchRequest) -> RpcResult<TakeBustBatchResponse> {
        self.pending_busts.lock().unwrap().remove(&req.ticket_id)
            .ok_or_else(|| Box::new(Status::not_found(format!("unknown bust ticket {}", req.ticket_id))))
    }
}

fn collect_outcome(
    out: crate::tcb::core::StageOutcome,
    replaced_inos: &mut Vec<InodeId>,
    neg_hits: &mut Vec<NegHit>,
    wait_seqs: &mut Vec<u64>,
    seen_waits: &mut HashSet<u64>,
) {
    if let Some(r) = out.replaced_ino { replaced_inos.push(r); }
    neg_hits.extend(out.neg_hits);
    for w in out.wait_seqs {
        if seen_waits.insert(w) { wait_seqs.push(w); }
    }
}

#[allow(clippy::too_many_arguments)]
fn stage_one(
    core: &FsCore,
    cas: Option<&CasStore>,
    fetcher: Option<&dyn Fetcher>,
    view_id: ViewId,
    art: &StageArtifact,
    replaced_inos: &mut Vec<InodeId>,
    neg_hits: &mut Vec<NegHit>,
    wait_seqs: &mut Vec<u64>,
    seen_waits: &mut HashSet<u64>,
) -> Result<u64, (i32, String)> {
    let clean_path = art.path.trim_start_matches('/');
    let any = art.locator.as_ref().ok_or_else(|| (3, "missing artifact locator".into()))?;
    if any.type_url.ends_with("FileArtifactLocator") {
        let loc = FileArtifactLocator::decode(any.value.as_slice())
            .map_err(|e| (3, format!("invalid FileArtifactLocator: {e}")))?;
        let blob = parse_re_digest(loc.digest.as_ref().ok_or_else(|| (3, "missing digest".into()))?)?;
        let out = core.stage_file_tracked(view_id, clean_path.as_bytes(), blob, true)
            .map_err(|e| (13, format!("stage_file({clean_path}): {e:?}")))?;
        collect_outcome(out, replaced_inos, neg_hits, wait_seqs, seen_waits);
        Ok(blob.size)
    } else if any.type_url.ends_with("TreeArtifactLocator") {
        let loc = TreeArtifactLocator::decode(any.value.as_slice())
            .map_err(|e| (3, format!("invalid TreeArtifactLocator: {e}")))?;
        let (Some(cas), Some(fetcher)) = (cas, fetcher) else {
            return Err((12, "TreeArtifactLocator requires CAS+Fetcher".into()));
        };
        let tree_blob = parse_re_digest(loc.tree_digest.as_ref().ok_or_else(|| (3, "missing tree_digest".into()))?)?;
        let raw = cas.read_slice(tree_blob, 0, tree_blob.size as usize, fetcher)
            .map_err(|e| (5, format!("fetch Tree blob failed: {e:?}")))?;
        let tree = ReTreeRaw::decode(raw.as_slice()).map_err(|e| (3, format!("decode Tree proto failed: {e}")))?;
        let mut children = HashMap::with_capacity(tree.children.len());
        for raw_ch in tree.children {
            let bid = BlobId::from_bytes(&raw_ch);
            let dir = ReDirectory::decode(raw_ch.as_slice())
                .map_err(|e| (3, format!("decode Tree child Directory failed: {e}")))?;
            children.insert(bid, dir);
        }
        let out = core.stage_dir_tracked(view_id, clean_path.as_bytes())
            .map_err(|e| (13, format!("stage_dir({clean_path}): {e:?}")))?;
        let root_ino = out.ino;
        collect_outcome(out, replaced_inos, neg_hits, wait_seqs, seen_waits);
        let _ = core.ensure_stage_dir_writable(root_ino);
        let mut bytes = 0u64;
        if let Some(root) = &tree.root {
            bytes = stage_re_dir(core, view_id, clean_path, root, &children, replaced_inos, neg_hits, wait_seqs, seen_waits)?;
        }
        Ok(bytes)
    } else {
        Err((12, format!("unsupported locator type_url: {}", any.type_url)))
    }
}

#[allow(clippy::too_many_arguments)]
fn stage_re_dir(
    core: &FsCore,
    view_id: ViewId,
    prefix: &str,
    dir: &ReDirectory,
    children: &HashMap<BlobId, ReDirectory>,
    replaced_inos: &mut Vec<InodeId>,
    neg_hits: &mut Vec<NegHit>,
    wait_seqs: &mut Vec<u64>,
    seen_waits: &mut HashSet<u64>,
) -> Result<u64, (i32, String)> {
    let mut bytes = 0u64;
    for f in &dir.files {
        let rel = format!("{prefix}/{}", f.name);
        let blob = parse_re_digest(f.digest.as_ref().ok_or_else(|| (3, format!("missing digest for {rel}")))?)?;
        let out = core.stage_file_tracked(view_id, rel.as_bytes(), blob, f.is_executable)
            .map_err(|e| (13, format!("stage_file({rel}): {e:?}")))?;
        collect_outcome(out, replaced_inos, neg_hits, wait_seqs, seen_waits);
        bytes = bytes.saturating_add(blob.size);
    }
    for s in &dir.symlinks {
        let rel = format!("{prefix}/{}", s.name);
        let out = core.stage_symlink_tracked(view_id, rel.as_bytes(), s.target.as_bytes().to_vec())
            .map_err(|e| (13, format!("stage_symlink({rel}): {e:?}")))?;
        collect_outcome(out, replaced_inos, neg_hits, wait_seqs, seen_waits);
    }
    for sub in &dir.directories {
        let rel = format!("{prefix}/{}", sub.name);
        let out = core.stage_dir_tracked(view_id, rel.as_bytes())
            .map_err(|e| (13, format!("stage_dir({rel}): {e:?}")))?;
        collect_outcome(out, replaced_inos, neg_hits, wait_seqs, seen_waits);
        if let Some(d) = &sub.digest {
            let b = parse_re_digest(d)?;
            if let Some(sub_dir) = children.get(&b) {
                bytes = bytes.saturating_add(stage_re_dir(core, view_id, &rel, sub_dir, children, replaced_inos, neg_hits, wait_seqs, seen_waits)?);
            } else if b.size > 0 {
                return Err((3, format!("missing Tree child directory {} ({}:{})", rel, b.hex(), b.size)));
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
    for (i, slot) in sha256.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&d.hash[i * 2..i * 2 + 2], 16)
            .map_err(|_| (3, format!("invalid hex in digest {}", d.hash)))?;
    }
    Ok(BlobId { sha256, size: d.size_bytes as u64 })
}

pub fn blob_to_locator_any(blob: BlobId) -> prost_types::Any {
    let loc = FileArtifactLocator {
        digest: Some(ReDigest { hash: blob.hex(), size_bytes: blob.size as i64 }),
    };
    prost_types::Any {
        type_url: "type.googleapis.com/bazel_output_service_rev2.FileArtifactLocator".into(),
        value: loc.encode_to_vec(),
    }
}

// ============================================================================
// Extension gRPC Server Wiring (:8981)
// ============================================================================

const HDR_BUST_EPOCH: &str = "x-bazelfs-bust-epoch";
const HDR_INVAL: &str = "x-bazelfs-inval";
const HDR_WAIT_SEQS: &str = "x-bazelfs-wait-seqs";
const HDR_BUST_TICKET: &str = "x-bazelfs-bust-ticket";
const INLINE_BUST_HDR_LIMIT: usize = 4096;
const TAKE_BUST_BATCH_PATH: &str = "/bazel_output_service.BazelOutputService/__TakeBustBatch";

fn encode_inval(hits: &[NegHit]) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    for (i, hit) in hits.iter().enumerate() {
        if i > 0 { out.push(','); }
        let _ = write!(&mut out, "{}:", hit.seq);
        for (j, d) in hit.dep_seqs.iter().enumerate() {
            if j > 0 { out.push('+'); }
            let _ = write!(&mut out, "{d}");
        }
        out.push(':');
        for &b in &hit.rel_path { let _ = write!(&mut out, "{b:02x}"); }
    }
    out
}

fn decode_inval(s: &str) -> Vec<(u64, Vec<u64>, PathBuf)> {
    s.split(',').filter_map(|part| {
        let (seq_s, rest) = part.split_once(':')?;
        let seq = seq_s.parse::<u64>().ok()?;
        let (deps_s, hex_s) = rest.split_once(':')?;
        let deps: Vec<u64> = if deps_s.is_empty() {
            Vec::new()
        } else {
            deps_s.split('+').filter_map(|d| d.parse::<u64>().ok()).collect()
        };
        let bytes = hex_s.as_bytes();
        let (pairs, rem) = bytes.as_chunks::<2>();
        if !rem.is_empty() { return None; }
        let mut buf = Vec::with_capacity(pairs.len());
        for pair in pairs {
            buf.push(u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?);
        }
        Some((seq, deps, PathBuf::from(String::from_utf8(buf).ok()?)))
    }).collect()
}

fn encode_u64s(vals: &[u64]) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    for (i, v) in vals.iter().enumerate() {
        if i > 0 { out.push(','); }
        let _ = write!(&mut out, "{v}");
    }
    out
}

fn decode_u64s(s: &str) -> Vec<u64> {
    s.split(',').filter_map(|p| p.parse::<u64>().ok()).collect()
}

macro_rules! blocking_svc {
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
                        .map_err(|e| *e)
                })
            }
        }
    };
}

blocking_svc!(CleanSvc, CleanRequest, CleanResponse, handle_clean);
blocking_svc!(StartBuildSvc, StartBuildRequest, StartBuildResponse, handle_start_build);
blocking_svc!(FinalizeArtifactsSvc, FinalizeArtifactsRequest, FinalizeArtifactsResponse, handle_finalize_artifacts);
blocking_svc!(FinalizeBuildSvc, FinalizeBuildRequest, FinalizeBuildResponse, handle_finalize_build);
blocking_svc!(BatchStatSvc, BatchStatRequest, BatchStatResponse, handle_batch_stat);
blocking_svc!(TakeBustBatchSvc, TakeBustBatchRequest, TakeBustBatchResponse, handle_take_bust_batch);

struct StageArtifactsSvc(BazelRosService);
impl UnaryService<StageArtifactsRequest> for StageArtifactsSvc {
    type Response = StageArtifactsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<StageArtifactsRequest>) -> Self::Future {
        let svc = self.0.clone();
        Box::pin(async move {
            let epoch = svc.mount_epoch;
            let req = request.into_inner();
            let svc_run = svc.clone();
            let StageBatchResult { response: body, neg_hits, wait_seqs } =
                tokio::task::spawn_blocking(move || svc_run.handle_stage_artifacts(req))
                    .await
                    .map_err(|e| Status::internal(format!("stage task panicked: {e}")))?
                    .map_err(|e| *e)?;
            let mut resp = tonic::Response::new(body);
            if !neg_hits.is_empty() || !wait_seqs.is_empty() {
                if let Ok(v) = tonic::metadata::MetadataValue::try_from(epoch.to_string().as_str()) {
                    resp.metadata_mut().insert(HDR_BUST_EPOCH, v);
                }
                let inval_s = if neg_hits.is_empty() { String::new() } else { encode_inval(&neg_hits) };
                let waits_s = if wait_seqs.is_empty() { String::new() } else { encode_u64s(&wait_seqs) };
                if inval_s.len() + waits_s.len() <= INLINE_BUST_HDR_LIMIT {
                    if !inval_s.is_empty()
                        && let Ok(v) = tonic::metadata::MetadataValue::try_from(inval_s.as_str())
                    {
                        resp.metadata_mut().insert(HDR_INVAL, v);
                    }
                    if !waits_s.is_empty()
                        && let Ok(v) = tonic::metadata::MetadataValue::try_from(waits_s.as_str())
                    {
                        resp.metadata_mut().insert(HDR_WAIT_SEQS, v);
                    }
                } else {
                    let ticket = svc.bust_ticket_seq.fetch_add(1, Ordering::Relaxed);
                    let payload = TakeBustBatchResponse {
                        neg_hits: neg_hits
                            .into_iter()
                            .map(|h| BustHit { seq: h.seq, rel_path: h.rel_path, dep_seqs: h.dep_seqs })
                            .collect(),
                        wait_seqs,
                    };
                    {
                        let mut map = svc.pending_busts.lock().unwrap();
                        if map.len() > 4096 {
                            let cutoff = ticket.saturating_sub(4096);
                            map.retain(|&k, _| k >= cutoff);
                        }
                        map.insert(ticket, payload);
                    }
                    if let Ok(v) = tonic::metadata::MetadataValue::try_from(ticket.to_string().as_str()) {
                        resp.metadata_mut().insert(HDR_BUST_TICKET, v);
                    }
                }
            }
            Ok(resp)
        })
    }
}

impl NamedService for BazelRosService {
    const NAME: &'static str = "bazel_output_service.BazelOutputService";
}

impl tonic::codegen::Service<Request<BoxBody>> for BazelRosService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let svc = self.clone();
        match req.uri().path() {
            "/bazel_output_service.BazelOutputService/Clean" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(CleanSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StartBuild" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(StartBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StageArtifacts" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(StageArtifactsSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeArtifacts" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(FinalizeArtifactsSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeBuild" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(FinalizeBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/BatchStat" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(BatchStatSvc(svc), req).await) }),
            TAKE_BUST_BATCH_PATH => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(TakeBustBatchSvc(svc), req).await) }),
            _ => Box::pin(async move { Ok(Status::unimplemented("unknown BazelOutputService method").into_http()) }),
        }
    }
}

pub struct RosServer {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    rt: Option<tokio::runtime::Runtime>,
}

impl RosServer {
    pub fn start(core: Arc<FsCore>, mount_root: PathBuf) -> std::io::Result<Self> {
        Self::start_service("127.0.0.1:0", BazelRosService::new(core, mount_root))
    }

    pub fn start_service(bind_addr: &str, svc: BazelRosService) -> std::io::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(8).enable_all().build()?;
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
                    .serve_with_incoming_shutdown(incoming, async { let _ = rx.await; })
                    .await;
            });
            Ok::<_, std::io::Error>((addr, tx))
        })?;
        Ok(Self { addr, shutdown_tx: Some(shutdown_tx), rt: Some(rt) })
    }

    pub fn addr(&self) -> SocketAddr { self.addr }

    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() { let _ = tx.send(()); }
        if let Some(rt) = self.rt.take() { rt.shutdown_timeout(Duration::from_secs(2)); }
    }
}

impl Drop for RosServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() { let _ = tx.send(()); }
        if let Some(rt) = self.rt.take() { rt.shutdown_timeout(Duration::from_secs(2)); }
    }
}

// ============================================================================
// Unsandboxed Host ROS Proxy (:8980 -> :8981) + Exact Causal Negative-Dentry Bust
// ============================================================================
//
// FSKit V3 (`lifs`) caches negative lookup dentries in XNU's VFS namecache and
// provides no directory-invalidation API (and App Sandbox blocks BazelFSExtension
// from opening its own mount). The unsandboxed host proxy busts exact negative
// dentries via `open(O_CREAT|O_EXCL)` and tracks per-inode causal sequences so
// concurrent `StageArtifacts` RPCs wait ONLY on shared ancestors/paths — ZERO
// global head-of-line blocking across independent crates or worktrees!

struct BustTrackerState {
    epoch: u64,
    contiguous_done: u64,
    out_of_order_done: HashSet<u64>,
}

pub struct BustTracker {
    state: Mutex<BustTrackerState>,
    notify: Notify,
}

impl Default for BustTracker {
    fn default() -> Self { Self::new() }
}

impl BustTracker {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(BustTrackerState { epoch: 0, contiguous_done: 0, out_of_order_done: HashSet::new() }),
            notify: Notify::new(),
        }
    }

    pub fn complete_all(&self, epoch: u64, seqs: &[u64]) {
        if seqs.is_empty() { return; }
        let mut st = self.state.lock().unwrap();
        if epoch != 0 && st.epoch != epoch {
            st.epoch = epoch;
            st.contiguous_done = 0;
            st.out_of_order_done.clear();
        }
        for &s in seqs {
            if s > st.contiguous_done { st.out_of_order_done.insert(s); }
        }
        loop {
            let next = st.contiguous_done + 1;
            if !st.out_of_order_done.remove(&next) { break; }
            st.contiguous_done = next;
        }
        drop(st);
        self.notify.notify_waiters();
    }

    /// Waits ONLY until every exact causal dependency in `seqs` has completed (zero global HOL!).
    /// Returns `true` if satisfied, `false` on timeout (C23: never silently swallow timeouts).
    pub async fn wait_for(&self, epoch: u64, seqs: &[u64]) -> bool {
        if seqs.is_empty() { return true; }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.state.lock().unwrap();
                if (epoch != 0 && st.epoch != 0 && st.epoch != epoch)
                    || seqs.iter().all(|&s| s <= st.contiguous_done || st.out_of_order_done.contains(&s))
                {
                    return true;
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() { return false; }
        }
    }
}

#[derive(Clone)]
struct RosVfsProxy {
    upstream: tonic::transport::Channel,
    mount_root: PathBuf,
    build_views: Arc<Mutex<HashMap<String, PathBuf>>>,
    metrics: Arc<ProxyMetrics>,
    bust_tracker: Arc<BustTracker>,
    bust_sem: Arc<Semaphore>,
}

impl RosVfsProxy {
    async fn forward_unary_raw<Req, Resp>(&self, path: &'static str, req: Req) -> RpcResult<tonic::Response<Resp>>
    where
        Req: prost::Message + Default + 'static,
        Resp: prost::Message + Default + 'static,
    {
        let mut client = tonic::client::Grpc::new(self.upstream.clone());
        client.ready().await.map_err(|e| Box::new(Status::unavailable(format!("upstream FSKit ROS unavailable: {e}"))))?;
        client
            .unary(tonic::Request::new(req), tonic::codegen::http::uri::PathAndQuery::from_static(path), ProstCodec::default())
            .await
            .map_err(Box::new)
    }

    async fn forward_unary<Req, Resp>(&self, path: &'static str, req: Req) -> RpcResult<Resp>
    where
        Req: prost::Message + Default + 'static,
        Resp: prost::Message + Default + 'static,
    {
        Ok(self.forward_unary_raw(path, req).await?.into_inner())
    }
}

fn bust_neg_entry(view_root: &Path, rel_path: &Path) -> i32 {
    let raw = rel_path.to_string_lossy();
    let is_dir = raw.ends_with('/');
    let trimmed = raw.trim_end_matches('/');
    let full = view_root.join(trimmed);
    if is_dir {
        let rc = match std::fs::create_dir(&full) {
            Ok(()) => { let _ = std::fs::remove_dir(&full); 0 }
            Err(e) => e.raw_os_error().unwrap_or(-1),
        };
        // ALWAYS verify & populate XNU's positive namecache on directories: on macOS 27 FSKit V3,
        // mkdir returning EEXIST can leave a stale negative dentry on rebuilt declare_directory
        // tree artifacts until lstat (or open+lstat) confirms it.
        if let Err(e) = std::fs::symlink_metadata(&full)
            && e.raw_os_error() == Some(2)
        {
            if let Ok(f) = std::fs::OpenOptions::new().write(true).create_new(true).open(&full) {
                drop(f);
                let _ = std::fs::remove_file(&full);
            }
            let _ = std::fs::symlink_metadata(&full);
        }
        return rc;
    }
    // 1-syscall regular-file bust: O_CREAT|O_EXCL returning EEXIST (17) purges XNU's negative
    // dentry in one round-trip; only fall back to lstat+mkdir on unexpected errno.
    let rc = match std::fs::OpenOptions::new().write(true).create_new(true).open(&full) {
        Ok(f) => { drop(f); let _ = std::fs::remove_file(&full); 0 }
        Err(e) => e.raw_os_error().unwrap_or(-1),
    };
    if rc != 17
        && rc != 0
        && let Err(e) = std::fs::symlink_metadata(&full)
        && e.raw_os_error() == Some(2)
    {
        if std::fs::create_dir(&full).is_ok() {
            let _ = std::fs::remove_dir(&full);
        }
        let _ = std::fs::symlink_metadata(&full);
    }
    rc
}

static LAST_SLOW_BUST_SEC: AtomicU64 = AtomicU64::new(0);

macro_rules! proxy_forward_svc {
    ($name:ident, $req:ty, $resp:ty, $idx:expr, $path:literal) => {
        struct $name(RosVfsProxy);
        impl UnaryService<$req> for $name {
            type Response = $resp;
            type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<$resp>, Status>> + Send>>;
            fn call(&mut self, request: tonic::Request<$req>) -> Self::Future {
                let p = self.0.clone();
                Box::pin(async move {
                    let guard = p.metrics.start_rpc($idx);
                    let res: RpcResult<$resp> = p.forward_unary($path, request.into_inner()).await;
                    let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
                    guard.finish(err_s.as_deref());
                    Ok(tonic::Response::new(res.map_err(|e| *e)?))
                })
            }
        }
    };
}

proxy_forward_svc!(ProxyCleanSvc, CleanRequest, CleanResponse, 0, "/bazel_output_service.BazelOutputService/Clean");
proxy_forward_svc!(ProxyBatchStatSvc, BatchStatRequest, BatchStatResponse, 5, "/bazel_output_service.BazelOutputService/BatchStat");

struct ProxyStartBuildSvc(RosVfsProxy);
impl UnaryService<StartBuildRequest> for ProxyStartBuildSvc {
    type Response = StartBuildResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<StartBuildRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(1);
            let req = request.into_inner();
            let (build_id, prefix) = (req.build_id.clone(), req.output_path_prefix.clone());
            let res: RpcResult<StartBuildResponse> = p
                .forward_unary("/bazel_output_service.BazelOutputService/StartBuild", req).await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            let resp = res.map_err(|e| *e)?;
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

            // Detached task guarantees assigned bust sequences always complete even if client cancels,
            // so concurrent RPCs sharing an ancestor directory never hang waiting on a cancelled sequence.
            let p_task = p.clone();
            let task = tokio::spawn(async move {
                let upstream_resp: tonic::Response<StageArtifactsResponse> = p_task
                    .forward_unary_raw("/bazel_output_service.BazelOutputService/StageArtifacts", req)
                    .await?;
                let md = upstream_resp.metadata();
                let epoch = md.get(HDR_BUST_EPOCH).and_then(|v| v.to_str().ok()).and_then(|s| s.parse().ok()).unwrap_or(0);
                let ticket = md.get(HDR_BUST_TICKET).and_then(|v| v.to_str().ok()).and_then(|s| s.parse::<u64>().ok());
                let (inval, wait_seqs) = if let Some(ticket_id) = ticket {
                    let batch: TakeBustBatchResponse = p_task
                        .forward_unary(TAKE_BUST_BATCH_PATH, TakeBustBatchRequest { ticket_id })
                        .await?;
                    let hits = batch.neg_hits.into_iter()
                        .filter_map(|h| String::from_utf8(h.rel_path).ok().map(|s| (h.seq, h.dep_seqs, PathBuf::from(s))))
                        .collect();
                    (hits, batch.wait_seqs)
                } else {
                    let hits = md.get(HDR_INVAL).and_then(|v| v.to_str().ok()).map(decode_inval).unwrap_or_default();
                    let waits = md.get(HDR_WAIT_SEQS).and_then(|v| v.to_str().ok()).map(decode_u64s).unwrap_or_default();
                    (hits, waits)
                };

                // C23 + C24: Execute each hit in strict DAG depth order, waiting ONLY on that hit's
                // exact ancestor/replacement `dep_seqs` (always < seq -> acyclic!), acquiring 1 permit
                // per actual VFS bust syscall, and completing `seq` immediately on finish.
                let mut timed_out = false;
                if !inval.is_empty() {
                    let view_root = { p_task.build_views.lock().unwrap().get(&build_id).cloned() };
                    if let Some(view_root) = view_root {
                        let mut by_depth: std::collections::BTreeMap<usize, Vec<(u64, Vec<u64>, PathBuf)>> =
                            std::collections::BTreeMap::new();
                        for (seq, deps, rel_path) in inval {
                            by_depth.entry(rel_path.components().count()).or_default().push((seq, deps, rel_path));
                        }
                        for (_, level) in by_depth {
                            let mut handles = Vec::with_capacity(level.len());
                            for (seq, deps, rel_path) in level {
                                let bt = Arc::clone(&p_task.bust_tracker);
                                let sem = Arc::clone(&p_task.bust_sem);
                                let metrics = Arc::clone(&p_task.metrics);
                                let vr = view_root.clone();
                                handles.push(tokio::spawn(async move {
                                    let ok = bt.wait_for(epoch, &deps).await;
                                    let _permit = sem.acquire().await;
                                    let _ = tokio::task::spawn_blocking(move || {
                                        let inflight = metrics.inflight_neg_busts.fetch_add(1, Ordering::Relaxed) + 1;
                                        let tb = std::time::Instant::now();
                                        let err_no = bust_neg_entry(&vr, &rel_path);
                                        let elapsed = tb.elapsed();
                                        metrics.neg_bust_latency.observe(elapsed);
                                        metrics.neg_bust_paths_total.fetch_add(1, Ordering::Relaxed);
                                        metrics.inflight_neg_busts.fetch_sub(1, Ordering::Relaxed);
                                        if elapsed.as_millis() >= 100 {
                                            let now_sec = current_mount_epoch();
                                            let prev = LAST_SLOW_BUST_SEC.load(Ordering::Relaxed);
                                            if now_sec >= prev + 5
                                                && LAST_SLOW_BUST_SEC.compare_exchange(prev, now_sec, Ordering::Relaxed, Ordering::Relaxed).is_ok()
                                            {
                                                eprintln!(
                                                    "bazel.fskit: slow neg-bust {}ms errno={} inflight={} path={}",
                                                    elapsed.as_millis(), err_no, inflight, rel_path.display()
                                                );
                                            }
                                        }
                                    }).await;
                                    bt.complete_all(epoch, &[seq]);
                                    ok
                                }));
                            }
                            for h in handles {
                                if !h.await.unwrap_or(false) { timed_out = true; }
                            }
                        }
                    } else {
                        let assigned_seqs: Vec<u64> = inval.iter().map(|(s, _, _)| *s).collect();
                        p_task.bust_tracker.complete_all(epoch, &assigned_seqs);
                    }
                }
                if timed_out {
                    return Err(Box::new(Status::deadline_exceeded("neg-dentry causal dependency timed out")));
                }
                Ok::<_, Box<Status>>((upstream_resp.into_inner(), epoch, wait_seqs))
            });

            let (body, epoch, wait_seqs) = match task.await.map_err(|e| Status::internal(format!("proxy stage panicked: {e}")))? {
                Ok(v) => v,
                Err(e) => {
                    guard.finish(Some(&format!("{:?}: {}", e.code(), e.message())));
                    return Err(*e);
                }
            };
            // Wait ONLY for exact ancestor/entry causal deps (never global!), propagating timeout as error.
            if !p.bust_tracker.wait_for(epoch, &wait_seqs).await {
                let err = Status::deadline_exceeded("neg-dentry wait timed out");
                guard.finish(Some("DeadlineExceeded: neg-dentry wait timed out"));
                return Err(err);
            }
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
            let (build_id, ok_build) = (req.build_id.clone(), req.build_successful);
            let res: RpcResult<FinalizeBuildResponse> = p
                .forward_unary("/bazel_output_service.BazelOutputService/FinalizeBuild", req).await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            let resp = res.map_err(|e| *e)?;
            if ok_build { p.metrics.builds_succeeded.fetch_add(1, Ordering::Relaxed); }
            else { p.metrics.builds_failed.fetch_add(1, Ordering::Relaxed); }
            p.build_views.lock().unwrap().remove(&build_id);
            Ok(tonic::Response::new(resp))
        })
    }
}

impl NamedService for RosVfsProxy {
    const NAME: &'static str = "bazel_output_service.BazelOutputService";
}

impl tonic::codegen::Service<Request<BoxBody>> for RosVfsProxy {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let svc = self.clone();
        match req.uri().path() {
            "/bazel_output_service.BazelOutputService/Clean" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(ProxyCleanSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StartBuild" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(ProxyStartBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StageArtifacts" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(ProxyStageArtifactsSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeArtifacts" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(ProxyFinalizeArtifactsSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeBuild" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(ProxyFinalizeBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/BatchStat" => Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(ProxyBatchStatSvc(svc), req).await) }),
            _ => Box::pin(async move { Ok(Status::unimplemented("unknown BazelOutputService method").into_http()) }),
        }
    }
}

pub struct RosProxyServer {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    rt: Option<tokio::runtime::Runtime>,
}

impl RosProxyServer {
    pub fn start(upstream_port: u16, mount_root: PathBuf) -> std::io::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build()?;
        let (addr, shutdown_tx) = rt.block_on(async move {
            let ep = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{upstream_port}"))
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
                .tcp_nodelay(true);
            let proxy = RosVfsProxy {
                upstream: ep.connect_lazy(),
                mount_root,
                build_views: Arc::new(Mutex::new(HashMap::new())),
                metrics: Arc::new(ProxyMetrics::new()),
                bust_tracker: Arc::new(BustTracker::new()),
                bust_sem: Arc::new(Semaphore::new(16)),
            };
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let (tx, rx) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let _ = Server::builder()
                    .tcp_nodelay(true)
                    .concurrency_limit_per_connection(512)
                    .initial_connection_window_size(Some(16 * 1024 * 1024))
                    .initial_stream_window_size(Some(4 * 1024 * 1024))
                    .add_service(proxy)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async { let _ = rx.await; })
                    .await;
            });
            Ok::<_, std::io::Error>((addr, tx))
        })?;
        Ok(Self { addr, shutdown_tx: Some(shutdown_tx), rt: Some(rt) })
    }

    pub fn addr(&self) -> SocketAddr { self.addr }

    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() { let _ = tx.send(()); }
        if let Some(rt) = self.rt.take() { rt.shutdown_timeout(Duration::from_secs(2)); }
    }
}

impl Drop for RosProxyServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() { let _ = tx.send(()); }
        if let Some(rt) = self.rt.take() { rt.shutdown_timeout(Duration::from_secs(2)); }
    }
}

/// Runs the VFS-coherent host ROS proxy on `127.0.0.1:<listen_port>` -> `127.0.0.1:<upstream_port>`
/// and serves unified SRE Golden-4 Prometheus metrics on `127.0.0.1:<metrics_port>/metrics` & `/healthz`.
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
            "/healthz" => if fetch_local_http(ext_metrics_port, "/healthz").is_some() {
                (200, "text/plain; charset=utf-8", "ok\n".into())
            } else {
                (503, "text/plain; charset=utf-8", "fskit extension unreachable\n".into())
            },
            "/metrics" | "/" => {
                let mut body = m_clone.render_prometheus(cas_clone.as_deref());
                if let Some(ext) = fetch_local_http(ext_metrics_port, "/metrics") { body.push_str(&ext); }
                (200, "text/plain; version=0.0.4; charset=utf-8", body)
            }
            _ => (404, "text/plain; charset=utf-8", "not found\n".into()),
        });
    }
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(8).enable_all().build()?;
    rt.block_on(async move {
        let ep = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{upstream_port}"))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
            .tcp_nodelay(true);
        let proxy = RosVfsProxy {
            upstream: ep.connect_lazy(),
            mount_root,
            build_views: Arc::new(Mutex::new(HashMap::new())),
            metrics,
            bust_tracker: Arc::new(BustTracker::new()),
            bust_sem: Arc::new(Semaphore::new(64)),
        };
        let listener = TcpListener::bind(format!("127.0.0.1:{listen_port}")).await?;
        Server::builder()
            .tcp_nodelay(true)
            .concurrency_limit_per_connection(512)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024))
            .add_service(proxy)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .map_err(std::io::Error::other)
    })
}
