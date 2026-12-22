//! Bazel 9.3+ Remote Output Service (`bazel_output_service.BazelOutputService`) gRPC adapter.
//! Lives OUTSIDE the TCB; translates Bazel ROS RPCs into verified `FsCore` operations.

pub mod bytestream_fetcher;
pub mod local_reapi;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify, Semaphore};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::BoxBody;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, ProstCodec};
use tonic::codegen::http::{Request, Response, StatusCode};
use tonic::codegen::{Body, Bytes};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::Server;
use tonic::Status;

use crate::metrics::{
    discover_bazel_disk_caches, proxy_http_with_disk_cache, spawn_http_metrics_server,
    sweep_stale_own_candidates, CloneOrCopyFn, ExtensionMetrics, ProxyMetrics, RpcGuard,
};
use crate::ros::bytestream_fetcher::RemoteCasFetcher;
use crate::tcb::cas::{BlobId, CasStore, Fetcher};
use crate::tcb::core::{FsCore, InodeId, NegHit, PathStat, StageFileItem, ViewId};

// BatchStat can exceed tonic's default on both sides of the proxy, in either direction.
const GRPC_MESSAGE_LIMIT: usize = 64 * 1024 * 1024;

/// Zero-decode server-side request codec for `ProxyStageArtifactsSvc`: keeps the raw protobuf
/// bytes as a single ref-counted `Bytes` without allocating 30k+ `StageArtifact` strings in the
/// proxy, while encoding `Resp` normally via prost.
#[derive(Clone, Default)]
struct RawRequestCodec<Resp>(std::marker::PhantomData<Resp>);

struct ProstRespEncoder<Resp>(std::marker::PhantomData<Resp>);
impl<Resp: Message + 'static> Encoder for ProstRespEncoder<Resp> {
    type Item = Resp;
    type Error = Status;
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        item.encode(dst).map_err(|e| Status::internal(format!("protobuf encode error: {e}")))
    }
}

struct RawBytesDecoder;
impl Decoder for RawBytesDecoder {
    type Item = Bytes;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let len = prost::bytes::Buf::remaining(src);
        let bytes = prost::bytes::Buf::copy_to_bytes(src, len);
        Ok(Some(bytes))
    }
}

impl<Resp: Message + 'static> Codec for RawRequestCodec<Resp> {
    type Encode = Resp;
    type Decode = Bytes;
    type Encoder = ProstRespEncoder<Resp>;
    type Decoder = RawBytesDecoder;
    fn encoder(&mut self) -> Self::Encoder { ProstRespEncoder(std::marker::PhantomData) }
    fn decoder(&mut self) -> Self::Decoder { RawBytesDecoder }
}

/// Extracts `string build_id = 1;` directly from wire-encoded `StageArtifactsRequest` bytes
/// without decoding repeated `StageArtifact` entries (O(1) heap allocs).
fn extract_proto_string_field1(mut buf: &[u8]) -> Option<String> {
    let mut out = String::new();
    let mut found = false;
    while !buf.is_empty() {
        let (tag, wire) = prost::encoding::decode_key(&mut buf).ok()?;
        if tag == 1 && wire == prost::encoding::WireType::LengthDelimited {
            prost::encoding::string::merge(wire, &mut out, &mut buf, Default::default()).ok()?;
            found = true;
        } else {
            prost::encoding::skip_field(wire, tag, &mut buf, Default::default()).ok()?;
        }
    }
    found.then_some(out)
}

/// Zero-clone replayable request codec (F13): sends pre-encoded `Bytes` directly so
/// `__StageArtifactsInternal` can fall back to legacy `StageArtifacts` on `Code::Unimplemented`
/// on ANY request — including after an extension rollback!
#[derive(Clone, Default)]
struct PreEncodedRequestCodec<Resp>(std::marker::PhantomData<Resp>);

struct RawBytesEncoder;
impl Encoder for RawBytesEncoder {
    type Item = Bytes;
    type Error = Status;
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        dst.reserve(item.len());
        prost::bytes::BufMut::put_slice(dst, &item);
        Ok(())
    }
}

struct ProstRespDecoder<Resp>(std::marker::PhantomData<Resp>);
impl<Resp: Message + Default + 'static> Decoder for ProstRespDecoder<Resp> {
    type Item = Resp;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let msg = Resp::decode(src).map_err(|e| Status::internal(format!("protobuf decode error: {e}")))?;
        Ok(Some(msg))
    }
}

impl<Resp: Message + Default + 'static> Codec for PreEncodedRequestCodec<Resp> {
    type Encode = Bytes;
    type Decode = Resp;
    type Encoder = RawBytesEncoder;
    type Decoder = ProstRespDecoder<Resp>;
    fn encoder(&mut self) -> Self::Encoder { RawBytesEncoder }
    fn decoder(&mut self) -> Self::Decoder { ProstRespDecoder(std::marker::PhantomData) }
}

/// Terminal-status-aware HTTP/2 body wrapper for zero-decode `BatchStat` passthrough (F12):
/// requires HTTP 200, preserves initial transport errors, finalizes immediately for trailers-only
/// ended bodies, and keeps `RpcGuard` alive until trailing `grpc-status`, error, EOF, or cancel.
struct TrackedGrpcBody<B> {
    inner: B,
    guard: Option<RpcGuard>,
    initial_err: Option<String>,
    saw_grpc_status: bool,
}

impl<B: Body> TrackedGrpcBody<B> {
    fn new(inner: B, guard: RpcGuard, http_status: StatusCode, initial_grpc_status: Option<&str>) -> Self {
        let saw_grpc_status = initial_grpc_status.is_some();
        let initial_err = if http_status != StatusCode::OK {
            Some(format!("http-status={}", http_status.as_u16()))
        } else if let Some(code) = initial_grpc_status
            && code != "0"
        {
            Some(format!("grpc-status={code}"))
        } else {
            None
        };
        let mut this = Self { inner, guard: Some(guard), initial_err, saw_grpc_status };
        // F12: If the upstream body is already ended (trailers-only response), finish `RpcGuard`
        // immediately so transport skipping `poll_frame()` never records a false cancellation!
        if this.inner.is_end_stream() {
            let err = this.initial_err.take().or_else(|| {
                (!this.saw_grpc_status).then(|| "missing-grpc-status".to_string())
            });
            this.finish_guard(err);
        }
        this
    }

    fn finish_guard(&mut self, err: Option<String>) {
        if let Some(g) = self.guard.take() {
            g.finish(err.as_deref());
        }
    }
}

impl<B> Body for TrackedGrpcBody<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref() {
                    if let Some(code) = trailers.get("grpc-status").and_then(|v| v.to_str().ok()) {
                        self.saw_grpc_status = true;
                        // F12: Retain any initial HTTP error even if trailing grpc-status is 0.
                        let err = self.initial_err.take().or_else(|| {
                            (code != "0").then(|| format!("grpc-status={code}"))
                        });
                        self.finish_guard(err);
                    } else if self.inner.is_end_stream() {
                        // F12: Terminal trailers frame without `grpc-status` ends the stream now.
                        let err = self.initial_err.take().or_else(|| {
                            (!self.saw_grpc_status).then(|| "missing-grpc-status".to_string())
                        });
                        self.finish_guard(err);
                    }
                } else if self.inner.is_end_stream() {
                    // F12: Final data frame transitioning `is_end_stream()` to true without trailers.
                    let err = self.initial_err.take().or_else(|| {
                        (!self.saw_grpc_status).then(|| "missing-grpc-status".to_string())
                    });
                    self.finish_guard(err);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(e))) => {
                self.finish_guard(Some(format!("stream-error={e}")));
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                let err = self.initial_err.take().or_else(|| {
                    (!self.saw_grpc_status).then(|| "missing-grpc-status".to_string())
                });
                self.finish_guard(err);
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

fn grpc_server<Out, In>() -> Grpc<ProstCodec<Out, In>>
where
    Out: Message + 'static,
    In: Message + Default + 'static,
{
    Grpc::new(ProstCodec::default())
        .max_decoding_message_size(GRPC_MESSAGE_LIMIT)
        .max_encoding_message_size(GRPC_MESSAGE_LIMIT)
}

fn grpc_client(channel: tonic::transport::Channel) -> tonic::client::Grpc<tonic::transport::Channel> {
    tonic::client::Grpc::new(channel)
        .max_decoding_message_size(GRPC_MESSAGE_LIMIT)
        .max_encoding_message_size(GRPC_MESSAGE_LIMIT)
}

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

/// Single-RPC internal response between host proxy (:8980) and extension (:8981) (M5/E45/E46/E50):
/// delivers the Bazel response and causal bust obligations atomically with zero pending-ticket map.
#[derive(Clone, PartialEq, Message)]
struct StageArtifactsInternalResponse {
    #[prost(message, optional, tag = "1")] response: Option<StageArtifactsResponse>,
    #[prost(uint64, tag = "2")] epoch: u64,
    #[prost(message, repeated, tag = "3")] neg_hits: Vec<BustHit>,
    #[prost(uint64, repeated, tag = "4")] wait_seqs: Vec<u64>,
    #[prost(string, tag = "5")] view_name: String,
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

const DEFAULT_MAX_VIEWS: usize = 16;
const DEFAULT_VIEW_IDLE_SECS: u64 = 30 * 60;
const DEFAULT_VIEW_HARD_TTL_SECS: u64 = 6 * 3600;

fn env_usize(name: &str, default: usize, min: usize, max: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|v| v.clamp(min, max))
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64, min: u64, max: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(min, max))
        .unwrap_or(default)
}

struct OutputBaseState {
    view_id: ViewId,
    view_name: String,
    last_used: Instant,
}

/// Per-build admission state serialized with `bases` under one lifecycle guard (E42/E43).
struct ActiveBuild {
    view_id: ViewId,
    view_name: String,
    active_stages: usize,
    closed: bool,
}

#[derive(Default)]
struct LifecycleState {
    bases: HashMap<String, OutputBaseState>,
    builds: HashMap<String, ActiveBuild>,
}

/// RAII guard decrementing `active_stages` and notifying waiting `FinalizeBuild`/`Clean`/`StartBuild`.
struct StageActiveGuard {
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
    build_id: String,
}

impl Drop for StageActiveGuard {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.lifecycle;
        let mut lc = lock.lock().unwrap();
        if let Some(b) = lc.builds.get_mut(&self.build_id) {
            b.active_stages = b.active_stages.saturating_sub(1);
            if b.active_stages == 0 {
                cvar.notify_all();
            }
        }
    }
}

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
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
    ext_metrics: Arc<Mutex<Option<Arc<ExtensionMetrics>>>>,
    on_revoke: Arc<Mutex<Option<RevokeHook>>>,
    max_views: usize,
    view_idle_ttl: Duration,
    view_hard_ttl: Duration,
}

static MONOTONIC_MOUNT_EPOCH: Mutex<u64> = Mutex::new(0);

fn current_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(1)
}

/// Allocates and durably persists a strictly increasing mount epoch under `cas_root` (F10).
/// Never ignores read, parse, write, sync, or rename errors so extension restarts cannot reuse an epoch.
pub fn try_allocate_mount_epoch(cas_root: &Path) -> std::io::Result<u64> {
    let mut cur = MONOTONIC_MOUNT_EPOCH.lock().unwrap();
    let path = cas_root.join("mount_epoch");
    let persisted = match std::fs::read_to_string(&path) {
        Ok(s) => s
            .trim()
            .parse::<u64>()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("invalid mount_epoch: {e}")))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e),
    };
    let wall = current_unix_nanos();
    let min_from_cur = cur.checked_add(1).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "in-process mount_epoch exhausted")
    })?;
    let min_from_persisted = persisted.checked_add(1).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "persisted mount_epoch exhausted")
    })?;
    let next = wall.max(min_from_cur).max(min_from_persisted);
    let tmp = cas_root.join(format!("mount_epoch.tmp.{}.{next}", std::process::id()));
    let write_res = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        writeln!(f, "{next}")?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, &path)
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    *cur = next;
    Ok(next)
}

fn allocate_in_memory_mount_epoch() -> u64 {
    let mut cur = MONOTONIC_MOUNT_EPOCH.lock().unwrap();
    let next = current_unix_nanos().max(cur.saturating_add(1));
    *cur = next;
    next
}

fn current_unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(1)
}

type RpcResult<T> = Result<T, Box<Status>>;

impl BazelRosService {
    pub fn new(core: Arc<FsCore>, mount_root: PathBuf) -> Self {
        Self::new_with_epoch(core, mount_root, allocate_in_memory_mount_epoch())
    }

    fn new_with_epoch(core: Arc<FsCore>, mount_root: PathBuf, mount_epoch: u64) -> Self {
        Self {
            core, cas: None, fetcher: None, remote_fetcher: None, mount_root,
            mount_epoch,
            view_gen: Arc::new(AtomicU64::new(1)),
            lifecycle: Arc::new((Mutex::new(LifecycleState::default()), Condvar::new())),
            ext_metrics: Arc::new(Mutex::new(None)),
            on_revoke: Arc::new(Mutex::new(None)),
            max_views: env_usize("BAZELFS_MAX_VIEWS", DEFAULT_MAX_VIEWS, 2, 256),
            view_idle_ttl: Duration::from_secs(env_u64("BAZELFS_VIEW_IDLE_SECS", DEFAULT_VIEW_IDLE_SECS, 1, 86_400)),
            view_hard_ttl: Duration::from_secs(env_u64("BAZELFS_VIEW_HARD_TTL_SECS", DEFAULT_VIEW_HARD_TTL_SECS, 1, 7 * 86_400)),
        }
    }

    pub fn mount_epoch(&self) -> u64 {
        self.mount_epoch
    }

    pub fn with_view_eviction(mut self, max_views: usize, idle_ttl: Duration, hard_ttl: Duration) -> Self {
        self.max_views = max_views.max(1);
        self.view_idle_ttl = idle_ttl;
        self.view_hard_ttl = hard_ttl;
        self
    }

    /// Creates a `BazelRosService` with durable strictly increasing `mount_epoch` persistence (F10).
    pub fn try_new_with_remote(
        core: Arc<FsCore>,
        cas: Arc<CasStore>,
        remote_fetcher: Arc<RemoteCasFetcher>,
        mount_root: PathBuf,
    ) -> std::io::Result<Self> {
        let cas_root = cas.dirty_dir().parent().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "cas dirty_dir has no parent")
        })?;
        let mount_epoch = try_allocate_mount_epoch(cas_root)?;
        let mut s = Self::new_with_epoch(core, mount_root, mount_epoch);
        s.cas = Some(cas);
        s.fetcher = Some(remote_fetcher.clone());
        s.remote_fetcher = Some(remote_fetcher);
        Ok(s)
    }

    pub fn new_with_remote(
        core: Arc<FsCore>,
        cas: Arc<CasStore>,
        remote_fetcher: Arc<RemoteCasFetcher>,
        mount_root: PathBuf,
    ) -> Self {
        Self::try_new_with_remote(core, cas, remote_fetcher, mount_root)
            .expect("failed to persist monotonic mount_epoch")
    }

    pub fn set_extension_metrics(&self, m: Arc<ExtensionMetrics>) {
        *self.ext_metrics.lock().unwrap() = Some(m);
    }

    pub fn set_revoke_hook(&self, hook: Option<RevokeHook>) {
        *self.on_revoke.lock().unwrap() = hook;
    }

    fn drain_view_builds<'a>(
        mut lc: std::sync::MutexGuard<'a, LifecycleState>,
        cvar: &Condvar,
        view_id: ViewId,
    ) -> std::sync::MutexGuard<'a, LifecycleState> {
        for b in lc.builds.values_mut() {
            if b.view_id == view_id { b.closed = true; }
        }
        while lc.builds.values().any(|b| b.view_id == view_id && b.active_stages > 0) {
            lc = cvar.wait(lc).unwrap();
        }
        lc
    }

    fn handle_clean(&self, req: CleanRequest) -> RpcResult<CleanResponse> {
        let (lock, cvar) = &*self.lifecycle;
        let mut lc = lock.lock().unwrap();
        if let Some(base) = lc.bases.remove(&req.output_base_id) {
            // E42/E43: Close and drain any admitted staging on this view before dropping it.
            lc = Self::drain_view_builds(lc, cvar, base.view_id);
            lc.builds.retain(|_, b| b.view_id != base.view_id);
            drop(lc);
            let _ = self.core.drop_view(base.view_id);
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
        // E42/E43: Serialize base lookup/creation, prior-build drain, clean-check, and registration atomically.
        let now = Instant::now();
        let (lock, cvar) = &*self.lifecycle;
        let mut lc = lock.lock().unwrap();
        let (view_id, view_name, is_existing) = if let Some(existing) = lc.bases.get_mut(&req.output_base_id) {
            existing.last_used = now;
            (existing.view_id, existing.view_name.clone(), true)
        } else {
            let view_num = self.view_gen.fetch_add(1, Ordering::SeqCst);
            let vname = format!("{}_{}_{view_num}", req.output_base_id, self.mount_epoch);
            let vid = self.core.create_view(vname.as_bytes())
                .map_err(|e| Box::new(Status::internal(format!("create_view failed: {e:?}"))))?;
            lc.bases.insert(req.output_base_id.clone(), OutputBaseState { view_id: vid, view_name: vname.clone(), last_used: now });
            (vid, vname, false)
        };
        if is_existing {
            lc = Self::drain_view_builds(lc, cvar, view_id);
        }
        // Per Bazel proto: starting a new build on output_base_id supersedes any unfinalized build on that view.
        lc.builds.retain(|_, b| b.view_id != view_id);
        // Re-check base wasn't cleaned while draining; if cleaned, create fresh view.
        let (view_id, view_name, is_existing) = if let Some(existing) = lc.bases.get_mut(&req.output_base_id).filter(|b| b.view_id == view_id) {
            existing.last_used = now;
            (view_id, view_name, is_existing)
        } else {
            let view_num = self.view_gen.fetch_add(1, Ordering::SeqCst);
            let vname = format!("{}_{}_{view_num}", req.output_base_id, self.mount_epoch);
            let vid = self.core.create_view(vname.as_bytes())
                .map_err(|e| Box::new(Status::internal(format!("create_view failed: {e:?}"))))?;
            lc.bases.insert(req.output_base_id.clone(), OutputBaseState { view_id: vid, view_name: vname.clone(), last_used: now });
            (vid, vname, false)
        };
        let initial_output_path_contents = if is_existing {
            self.core.begin_build_on_view(view_id).map(|prev_build_id| InitialOutputPathContents {
                build_id: prev_build_id,
                modified_path_prefixes: Vec::new(),
            })
        } else {
            None
        };
        lc.builds.insert(req.build_id, ActiveBuild { view_id, view_name: view_name.clone(), active_stages: 0, closed: false });
        let evicted_views = self.collect_evictable_views(&mut lc, view_id, now);
        drop(lc);
        for evicted_vid in evicted_views {
            let _ = self.core.drop_view(evicted_vid);
        }
        let output_path_suffix = if req.output_path_prefix.is_empty() {
            self.mount_root.join(&view_name).to_string_lossy().into_owned()
        } else {
            view_name
        };
        Ok(StartBuildResponse { initial_output_path_contents, output_path_suffix })
    }

    fn handle_stage_artifacts_internal(&self, req: StageArtifactsRequest) -> RpcResult<StageArtifactsInternalResponse> {
        let (view_id, view_name) = {
            let (lock, _) = &*self.lifecycle;
            let mut lc = lock.lock().unwrap();
            let b = lc.builds.get_mut(&req.build_id)
                .filter(|b| !b.closed)
                .ok_or_else(|| Box::new(Status::failed_precondition("unknown build_id")))?;
            b.active_stages += 1;
            (b.view_id, b.view_name.clone())
        };
        let _active_guard = StageActiveGuard {
            lifecycle: Arc::clone(&self.lifecycle),
            build_id: req.build_id.clone(),
        };

        let mut responses = Vec::with_capacity(req.artifacts.len());
        let mut replaced_inos = Vec::new();
        let mut neg_hits: Vec<NegHit> = Vec::new();
        let mut wait_seqs: Vec<u64> = Vec::new();
        let mut seen_waits: HashSet<u64> = HashSet::new();
        let mut staged_ok_count = 0u64;
        let mut staged_ok_bytes = 0u64;

        // M2/E16/E17: Batch consecutive FileArtifactLocator items via `core.stage_file_batch` while
        // flushing before any TreeArtifactLocator or malformed item to preserve exact top-level ordering!
        let mut i = 0usize;
        while i < req.artifacts.len() {
            let mut parsed_files: Vec<(&str, BlobId)> = Vec::new();
            let mut j = i;
            while j < req.artifacts.len() {
                let art = &req.artifacts[j];
                let Some(any) = art.locator.as_ref() else { break; };
                if !any.type_url.ends_with("FileArtifactLocator") { break; }
                let Ok(loc) = FileArtifactLocator::decode(any.value.as_slice()) else { break; };
                let Some(dig) = loc.digest.as_ref() else { break; };
                let Ok(blob) = parse_re_digest(dig) else { break; };
                parsed_files.push((art.path.trim_start_matches('/'), blob));
                j += 1;
            }
            if !parsed_files.is_empty() {
                let batch_items: Vec<StageFileItem<'_>> = parsed_files
                    .iter()
                    .map(|&(p, blob)| StageFileItem { rel_path: p.as_bytes(), blob, executable: true })
                    .collect();
                let out = self.core.stage_file_batch(view_id, &batch_items);
                replaced_inos.extend(out.replaced_inos);
                neg_hits.extend(out.neg_hits);
                for w in out.wait_seqs {
                    if seen_waits.insert(w) { wait_seqs.push(w); }
                }
                for (idx, r) in out.results.into_iter().enumerate() {
                    let st = match r {
                        Ok(sz) => {
                            staged_ok_count += 1;
                            staged_ok_bytes = staged_ok_bytes.saturating_add(sz);
                            RpcStatus { code: 0, message: String::new(), details: Vec::new() }
                        }
                        Err(e) => RpcStatus {
                            code: 13,
                            message: format!("stage_file({}): {e:?}", parsed_files[idx].0),
                            details: Vec::new(),
                        },
                    };
                    responses.push(StageArtifactResponse { status: Some(st) });
                }
                i = j;
                continue;
            }

            // Single non-file (TreeArtifactLocator) or invalid locator item — preserve exact behavior.
            let st = match stage_one(
                &self.core, self.cas.as_deref(), self.fetcher.as_deref(), view_id, &req.artifacts[i],
                &mut replaced_inos, &mut neg_hits, &mut wait_seqs, &mut seen_waits,
            ) {
                Ok(staged_bytes) => {
                    staged_ok_count += 1;
                    staged_ok_bytes = staged_ok_bytes.saturating_add(staged_bytes);
                    RpcStatus { code: 0, message: String::new(), details: Vec::new() }
                }
                Err((code, message)) => RpcStatus { code, message, details: Vec::new() },
            };
            responses.push(StageArtifactResponse { status: Some(st) });
            i += 1;
        }

        // E22: Snapshot extension metrics once per RPC and aggregate counts.
        if staged_ok_count > 0
            && let Some(em) = self.ext_metrics.lock().unwrap().as_ref()
        {
            em.ros_staged_artifacts.fetch_add(staged_ok_count, Ordering::Relaxed);
            em.ros_staged_bytes.fetch_add(staged_ok_bytes, Ordering::Relaxed);
        }
        if !replaced_inos.is_empty()
            && let Some(hook) = self.on_revoke.lock().unwrap().clone()
        {
            for r in replaced_inos { hook(r); }
        }
        Ok(StageArtifactsInternalResponse {
            response: Some(StageArtifactsResponse { responses }),
            epoch: self.mount_epoch,
            neg_hits: neg_hits
                .into_iter()
                .map(|h| BustHit { seq: h.seq, rel_path: h.rel_path, dep_seqs: h.dep_seqs })
                .collect(),
            wait_seqs,
            view_name,
        })
    }

    fn handle_stage_artifacts(&self, req: StageArtifactsRequest) -> RpcResult<StageArtifactsResponse> {
        Ok(self.handle_stage_artifacts_internal(req)?.response.unwrap_or_default())
    }

    fn collect_evictable_views(&self, lc: &mut LifecycleState, keep_vid: ViewId, now: Instant) -> Vec<ViewId> {
        let active_vids: HashSet<ViewId> = lc.builds.values().map(|b| b.view_id).collect();
        let mut idle: Vec<(Instant, String, ViewId)> = lc
            .bases
            .iter()
            .filter(|(_, st)| st.view_id != keep_vid && !active_vids.contains(&st.view_id))
            .map(|(k, st)| (st.last_used, k.clone(), st.view_id))
            .collect();
        idle.sort_by_key(|(ts, _, _)| *ts);

        let mut evicted = Vec::new();
        for (ts, key, vid) in idle {
            let age = now.saturating_duration_since(ts);
            let over_hard_ttl = age >= self.view_hard_ttl;
            let over_soft_cap = lc.bases.len() > self.max_views && age >= self.view_idle_ttl;
            if (over_hard_ttl || over_soft_cap) && lc.bases.remove(&key).is_some() {
                evicted.push(vid);
            }
        }
        evicted
    }

    fn handle_finalize_artifacts(&self, _req: FinalizeArtifactsRequest) -> RpcResult<FinalizeArtifactsResponse> {
        Ok(FinalizeArtifactsResponse {})
    }

    fn handle_finalize_build(&self, req: FinalizeBuildRequest) -> RpcResult<FinalizeBuildResponse> {
        let (lock, cvar) = &*self.lifecycle;
        let mut lc = lock.lock().unwrap();
        let Some(view_id) = lc.builds.get_mut(&req.build_id).map(|b| {
            b.closed = true;
            b.view_id
        }) else {
            return Ok(FinalizeBuildResponse {});
        };
        // E42: Drain any admitted StageArtifacts RPC on this build before certifying clean view!
        while lc.builds.get(&req.build_id).is_some_and(|b| b.active_stages > 0) {
            lc = cvar.wait(lc).unwrap();
        }
        if lc.builds.remove(&req.build_id).is_some() {
            self.core.finalize_build_on_view(view_id, req.build_id, req.build_successful);
        }
        Ok(FinalizeBuildResponse {})
    }

    fn handle_batch_stat(&self, req: BatchStatRequest) -> RpcResult<BatchStatResponse> {
        let view_id = {
            let (lock, _) = &*self.lifecycle;
            let lc = lock.lock().unwrap();
            lc.builds.get(&req.build_id)
                .filter(|b| !b.closed)
                .map(|b| b.view_id)
                .ok_or_else(|| Box::new(Status::failed_precondition("unknown build_id")))?
        };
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

const STAGE_INTERNAL_PATH: &str = "/bazel_output_service.BazelOutputService/__StageArtifactsInternal";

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
blocking_svc!(StageArtifactsSvc, StageArtifactsRequest, StageArtifactsResponse, handle_stage_artifacts);
blocking_svc!(StageArtifactsInternalSvc, StageArtifactsRequest, StageArtifactsInternalResponse, handle_stage_artifacts_internal);
blocking_svc!(FinalizeArtifactsSvc, FinalizeArtifactsRequest, FinalizeArtifactsResponse, handle_finalize_artifacts);
blocking_svc!(FinalizeBuildSvc, FinalizeBuildRequest, FinalizeBuildResponse, handle_finalize_build);
blocking_svc!(BatchStatSvc, BatchStatRequest, BatchStatResponse, handle_batch_stat);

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
            "/bazel_output_service.BazelOutputService/Clean" => Box::pin(async move { Ok(grpc_server().unary(CleanSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StartBuild" => Box::pin(async move { Ok(grpc_server().unary(StartBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StageArtifacts" => Box::pin(async move { Ok(grpc_server().unary(StageArtifactsSvc(svc), req).await) }),
            STAGE_INTERNAL_PATH => Box::pin(async move { Ok(grpc_server().unary(StageArtifactsInternalSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeArtifacts" => Box::pin(async move { Ok(grpc_server().unary(FinalizeArtifactsSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeBuild" => Box::pin(async move { Ok(grpc_server().unary(FinalizeBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/BatchStat" => Box::pin(async move { Ok(grpc_server().unary(BatchStatSvc(svc), req).await) }),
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
    failed_seqs: HashSet<u64>,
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
            state: Mutex::new(BustTrackerState {
                epoch: 0,
                contiguous_done: 0,
                out_of_order_done: HashSet::new(),
                failed_seqs: HashSet::new(),
            }),
            notify: Notify::new(),
        }
    }

    pub fn pending_out_of_order_len(&self) -> usize {
        self.state.lock().unwrap().out_of_order_done.len()
    }

    /// Centralizes monotonic epoch transitions for both `finish_all` and `wait_for` (E49/F10):
    /// returns `(valid, advanced)` — `valid = false` if `epoch < st.epoch`; `advanced = true` if
    /// `epoch > st.epoch` reset prior-epoch state (callers wake obsolete waiters after unlocking!).
    fn observe_epoch(st: &mut BustTrackerState, epoch: u64) -> (bool, bool) {
        if epoch == 0 {
            return (true, false);
        }
        if epoch < st.epoch {
            return (false, false);
        }
        if epoch > st.epoch {
            st.epoch = epoch;
            st.contiguous_done = 0;
            st.out_of_order_done.clear();
            st.failed_seqs.clear();
            return (true, true);
        }
        (true, false)
    }

    fn finish_all(&self, epoch: u64, seqs: &[u64], ok: bool) {
        if seqs.is_empty() { return; }
        let mut st = self.state.lock().unwrap();
        let (valid, _) = Self::observe_epoch(&mut st, epoch);
        if !valid {
            return;
        }
        for &s in seqs {
            if !ok {
                st.failed_seqs.insert(s);
            }
            if s > st.contiguous_done {
                st.out_of_order_done.insert(s);
            }
        }
        // E47: Both Ok and Failed terminal outcomes compact `out_of_order_done` so a lost/failed
        // sequence never causes unbounded growth!
        loop {
            let next = st.contiguous_done + 1;
            if !st.out_of_order_done.remove(&next) { break; }
            st.contiguous_done = next;
        }
        drop(st);
        self.notify.notify_waiters();
    }

    pub fn complete_all(&self, epoch: u64, seqs: &[u64]) {
        self.finish_all(epoch, seqs, true);
    }

    /// Marks `seqs` as terminally failed so waiting dependents wake immediately with `false` (E47/E48).
    pub fn fail_all(&self, epoch: u64, seqs: &[u64]) {
        self.finish_all(epoch, seqs, false);
    }

    /// Waits ONLY until every exact causal dependency in `seqs` has completed (zero global HOL!).
    /// Returns `true` iff all deps succeeded in this epoch; `false` on timeout, failed dep, or stale epoch (E48/E49/F10).
    pub async fn wait_for(&self, epoch: u64, seqs: &[u64]) -> bool {
        if seqs.is_empty() { return true; }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (outcome, advanced) = {
                let mut st = self.state.lock().unwrap();
                let (valid, advanced) = Self::observe_epoch(&mut st, epoch);
                if !valid {
                    (Some(false), false) // E49: obsolete epoch fails explicitly rather than certifying true!
                } else if seqs.iter().any(|s| st.failed_seqs.contains(s)) {
                    (Some(false), advanced) // E48: failed prerequisite wakes dependent immediately!
                } else if seqs.iter().all(|&s| s <= st.contiguous_done || st.out_of_order_done.contains(&s)) {
                    (Some(true), advanced)
                } else {
                    (None, advanced)
                }
            };
            if advanced {
                // F10: Wake any older-epoch waiters immediately so they observe obsolescence now.
                self.notify.notify_waiters();
            }
            if let Some(res) = outcome {
                return res;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() { return false; }
        }
    }
}

fn bust_concurrency() -> usize {
    std::env::var("BAZELFS_BUST_CONCURRENCY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|v| v.clamp(1, 64))
        .unwrap_or(32)
}

#[derive(Clone)]
struct RosVfsProxy {
    upstream: tonic::transport::Channel,
    mount_root: PathBuf,
    build_views: Arc<Mutex<HashMap<String, (String, PathBuf)>>>,
    views_state_path: Option<PathBuf>,
    metrics: Arc<ProxyMetrics>,
    bust_tracker: Arc<BustTracker>,
    bust_sem: Arc<Semaphore>,
}

fn load_persisted_build_views(state_path: &Path, mount_root: &Path) -> HashMap<String, (String, PathBuf)> {
    let mut out = HashMap::new();
    let Ok(text) = std::fs::read_to_string(state_path) else { return out; };
    for line in text.lines() {
        let mut parts = line.splitn(3, '\t');
        let (Some(build_id), Some(ob_id), Some(vr_s)) = (parts.next(), parts.next(), parts.next()) else { continue; };
        if build_id.is_empty() || ob_id.is_empty() || vr_s.is_empty() { continue; }
        let vr = PathBuf::from(vr_s);
        // Prune stale views from prior mounts that no longer exist under mount_root.
        if vr.starts_with(mount_root) && vr.is_dir() {
            out.insert(build_id.to_string(), (ob_id.to_string(), vr));
        }
    }
    out
}

impl RosVfsProxy {
    /// Zero-decode HTTP/2 gRPC passthrough for read-only `BatchStat` RPCs (F12): skips prost
    /// decode/alloc and re-encode while wrapping the response body in `TrackedGrpcBody` so
    /// `RpcGuard` observes trailers (`grpc-status`), mid-body errors, and post-header cancellation!
    async fn forward_raw_grpc(
        self,
        method_idx: usize,
        mut req: Request<BoxBody>,
    ) -> Result<Response<BoxBody>, std::convert::Infallible> {
        let guard = self.metrics.start_rpc(method_idx);
        req.headers_mut().remove(tonic::codegen::http::header::HOST);
        let mut ch = self.upstream.clone();
        if let Err(e) = std::future::poll_fn(|cx| tonic::codegen::Service::poll_ready(&mut ch, cx)).await {
            let st = Status::unavailable(format!("upstream FSKit ROS unavailable: {e}"));
            guard.finish(Some(&format!("{:?}: {}", st.code(), st.message())));
            return Ok(st.into_http());
        }
        match tonic::codegen::Service::call(&mut ch, req).await {
            Ok(resp) => {
                let (parts, body) = resp.into_parts();
                let initial_grpc_status = parts
                    .headers
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let tracked = TrackedGrpcBody::new(
                    body,
                    guard,
                    parts.status,
                    initial_grpc_status.as_deref(),
                );
                Ok(Response::from_parts(parts, tonic::body::boxed(tracked)))
            }
            Err(e) => {
                let st = Status::unavailable(format!("upstream FSKit ROS call failed: {e}"));
                guard.finish(Some(&format!("{:?}: {}", st.code(), st.message())));
                Ok(st.into_http())
            }
        }
    }

    async fn forward_preencoded_unary<Resp>(
        &self,
        path: &'static str,
        payload: Bytes,
    ) -> RpcResult<Resp>
    where
        Resp: prost::Message + Default + 'static,
    {
        let mut client = grpc_client(self.upstream.clone());
        client
            .ready()
            .await
            .map_err(|e| Box::new(Status::unavailable(format!("upstream FSKit ROS unavailable: {e}"))))?;
        let resp = client
            .unary(
                tonic::Request::new(payload),
                tonic::codegen::http::uri::PathAndQuery::from_static(path),
                PreEncodedRequestCodec::<Resp>::default(),
            )
            .await
            .map_err(Box::new)?;
        Ok(resp.into_inner())
    }

    fn persist_build_views(&self, bv: &HashMap<String, (String, PathBuf)>) {
        let Some(ref path) = self.views_state_path else { return; };
        let mut buf = String::with_capacity(bv.len() * 128);
        for (bid, (ob, vr)) in bv {
            let vr_s = vr.to_string_lossy();
            if !bid.contains('\t') && !bid.contains('\n') && !ob.contains('\t') && !ob.contains('\n') && !vr_s.contains('\n') {
                buf.push_str(bid);
                buf.push('\t');
                buf.push_str(ob);
                buf.push('\t');
                buf.push_str(&vr_s);
                buf.push('\n');
            }
        }
        let tmp = path.with_extension(format!("tsv.tmp.{}", std::process::id()));
        if std::fs::write(&tmp, buf.as_bytes()).is_ok() {
            let _ = std::fs::rename(&tmp, path);
        }
    }

    async fn forward_unary_raw<Req, Resp>(&self, path: &'static str, req: Req) -> RpcResult<tonic::Response<Resp>>
    where
        Req: prost::Message + Default + 'static,
        Resp: prost::Message + Default + 'static,
    {
        let mut client = grpc_client(self.upstream.clone());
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

/// Busts an XNU negative dentry and unconditionally proves positive visibility via `symlink_metadata` (F9).
/// Returns `Ok(bust_errno)` ONLY when any probe created by this function was cleanly removed AND
/// `symlink_metadata` succeeds; `Err(last_errno)` otherwise so callers never certify an absent path
/// or a lingering uncleaned probe as complete in `BustTracker`.
pub fn bust_neg_entry(view_root: &Path, rel_path: &Path) -> Result<i32, i32> {
    let raw = rel_path.to_string_lossy();
    let is_dir = raw.ends_with('/');
    let trimmed = raw.trim_end_matches('/');
    let full = view_root.join(trimmed);
    let rc = if is_dir {
        match std::fs::create_dir(&full) {
            Ok(()) => {
                if let Err(e) = std::fs::remove_dir(&full) {
                    return Err(e.raw_os_error().unwrap_or(-1));
                }
                0
            }
            Err(e) => e.raw_os_error().unwrap_or(-1),
        }
    } else {
        // 1-syscall regular-file bust: O_CREAT|O_EXCL returning EEXIST (17) normally purges XNU's negative dentry.
        match std::fs::OpenOptions::new().write(true).create_new(true).open(&full) {
            Ok(f) => {
                drop(f);
                if let Err(e) = std::fs::remove_file(&full) {
                    return Err(e.raw_os_error().unwrap_or(-1));
                }
                0
            }
            Err(e) => e.raw_os_error().unwrap_or(-1),
        }
    };
    // ALWAYS verify positive visibility in XNU (~0.8 us kernel cache hit when bust succeeded!):
    // On macOS 27.0 FSKit V3 (`lifs`), both `mkdir` and `open(O_CREAT|O_EXCL)` returning `EEXIST` can
    // occasionally leave a stale negative dentry after rapid delete -> re-stage cycles; retry if still ENOENT.
    for _ in 0..3 {
        match std::fs::symlink_metadata(&full) {
            Ok(_) => return Ok(rc),
            Err(e) if e.raw_os_error() == Some(2) => {
                if let Ok(f) = std::fs::OpenOptions::new().write(true).create_new(true).open(&full) {
                    drop(f);
                    if let Err(re) = std::fs::remove_file(&full) {
                        return Err(re.raw_os_error().unwrap_or(-1));
                    }
                } else if !is_dir
                    && std::fs::create_dir(&full).is_ok()
                    && let Err(re) = std::fs::remove_dir(&full)
                {
                    return Err(re.raw_os_error().unwrap_or(-1));
                }
            }
            Err(e) => return Err(e.raw_os_error().unwrap_or(-1)),
        }
    }
    match std::fs::symlink_metadata(&full) {
        Ok(_) => Ok(rc),
        Err(e) => Err(e.raw_os_error().unwrap_or(2)),
    }
}

static LAST_SLOW_BUST_SEC: AtomicU64 = AtomicU64::new(0);

// `BatchStat` is forwarded zero-decode via `RosVfsProxy::forward_raw_grpc` directly in `Service::call`.

struct ProxyCleanSvc(RosVfsProxy);
impl UnaryService<CleanRequest> for ProxyCleanSvc {
    type Response = CleanResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<CleanRequest>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(0);
            let req = request.into_inner();
            let ob_id = req.output_base_id.clone();
            let res: RpcResult<CleanResponse> = p
                .forward_unary("/bazel_output_service.BazelOutputService/Clean", req).await;
            let err_s = res.as_ref().err().map(|e| format!("{:?}: {}", e.code(), e.message()));
            guard.finish(err_s.as_deref());
            let resp = res.map_err(|e| *e)?;
            // E44: Prune any build mappings belonging to the cleaned output base.
            let mut bv = p.build_views.lock().unwrap();
            bv.retain(|_, (ob, _)| ob != &ob_id);
            p.persist_build_views(&bv);
            Ok(tonic::Response::new(resp))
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
            let (ob_id, build_id, prefix) = (req.output_base_id.clone(), req.build_id.clone(), req.output_path_prefix.clone());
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
            // E44: Retire any superseded build_id on the same output_base_id so build_views stays bounded.
            let mut bv = p.build_views.lock().unwrap();
            bv.retain(|_, (ob, _)| ob != &ob_id);
            bv.insert(build_id, (ob_id, view_root));
            p.persist_build_views(&bv);
            Ok(tonic::Response::new(resp))
        })
    }
}

struct ProxyStageArtifactsSvc(RosVfsProxy);
impl UnaryService<Bytes> for ProxyStageArtifactsSvc {
    type Response = StageArtifactsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: tonic::Request<Bytes>) -> Self::Future {
        let p = self.0.clone();
        Box::pin(async move {
            let guard = p.metrics.start_rpc(2);
            let encoded = request.into_inner();
            // E41: Extract `build_id` directly from raw wire bytes (zero `StageArtifact` decoding
            // or re-encoding in the proxy!) and capture owned view_root BEFORE forwarding.
            let captured_vr = extract_proto_string_field1(&encoded)
                .and_then(|bid| p.build_views.lock().unwrap().get(&bid).map(|(_, vr)| vr.clone()));

            // Detached task guarantees assigned bust sequences always reach a terminal Ok/Failed outcome
            // even if the client cancels, preventing hung dependents or unbounded out_of_order_done.
            let p_task = p.clone();
            let task = tokio::spawn(async move {
                // F13: Forward ref-counted raw request `Bytes` directly (zero decode, zero re-encode,
                // zero deep-clone) so rolling downgrade to legacy `StageArtifacts` ALWAYS works!
                let internal: StageArtifactsInternalResponse = match p_task
                    .forward_preencoded_unary(STAGE_INTERNAL_PATH, encoded.clone())
                    .await
                {
                    Ok(v) => v,
                    Err(e) if e.code() == tonic::Code::Unimplemented => {
                        let resp: StageArtifactsResponse = p_task
                            .forward_preencoded_unary("/bazel_output_service.BazelOutputService/StageArtifacts", encoded)
                            .await?;
                        return Ok::<_, Box<Status>>((resp, 0u64, Vec::new()));
                    }
                    Err(e) => return Err(e),
                };
                let epoch = internal.epoch;
                let wait_seqs = internal.wait_seqs;
                let inval: Vec<(u64, Vec<u64>, PathBuf)> = internal.neg_hits.into_iter()
                    .filter_map(|h| String::from_utf8(h.rel_path).ok().map(|s| (h.seq, h.dep_seqs, PathBuf::from(s))))
                    .collect();

                // C23 + C24 + E20 + E41 + E48:
                // Spawn all per-hit tasks concurrently without a depth barrier (fixes E20),
                // waiting strictly on each hit's `dep_seqs` before acquiring 1 permit from `bust_sem`.
                // Missing view_root or failed prerequisite marks `seq` Failed (NEVER false Ok!).
                let mut failed_reason: Option<&'static str> = None;
                if !inval.is_empty() {
                    // Recover authoritative view_root from extension response even if the host proxy
                    // restarted mid-build (zero-downtime deploy) or raced FinalizeBuild.
                    let resolved_vr = captured_vr.or_else(|| {
                        (!internal.view_name.is_empty()).then(|| p_task.mount_root.join(&internal.view_name))
                    });
                    if let Some(view_root) = resolved_vr {
                        let mut handles = Vec::with_capacity(inval.len());
                        for (seq, deps, rel_path) in inval {
                            let bt = Arc::clone(&p_task.bust_tracker);
                            let sem = Arc::clone(&p_task.bust_sem);
                            let metrics = Arc::clone(&p_task.metrics);
                            let vr = view_root.clone();
                            handles.push(tokio::spawn(async move {
                                if !bt.wait_for(epoch, &deps).await {
                                    bt.fail_all(epoch, &[seq]);
                                    return false;
                                }
                                let _permit = sem.acquire().await;
                                let join_res = tokio::task::spawn_blocking(move || {
                                    let inflight = metrics.inflight_neg_busts.fetch_add(1, Ordering::Relaxed) + 1;
                                    let tb = std::time::Instant::now();
                                    let bust_res = bust_neg_entry(&vr, &rel_path);
                                    let elapsed = tb.elapsed();
                                    metrics.neg_bust_latency.observe(elapsed);
                                    metrics.neg_bust_paths_total.fetch_add(1, Ordering::Relaxed);
                                    metrics.inflight_neg_busts.fetch_sub(1, Ordering::Relaxed);
                                    if elapsed.as_millis() >= 100 {
                                        let now_sec = current_unix_secs();
                                        let prev = LAST_SLOW_BUST_SEC.load(Ordering::Relaxed);
                                        if now_sec >= prev + 5
                                            && LAST_SLOW_BUST_SEC.compare_exchange(prev, now_sec, Ordering::Relaxed, Ordering::Relaxed).is_ok()
                                        {
                                            let err_no = match bust_res { Ok(rc) | Err(rc) => rc };
                                            eprintln!(
                                                "bazel.fskit: slow neg-bust {}ms errno={} ok={} inflight={} path={}",
                                                elapsed.as_millis(), err_no, bust_res.is_ok(), inflight, rel_path.display()
                                            );
                                        }
                                    }
                                    bust_res
                                }).await;
                                // F9: Mark sequence complete ONLY when positive XNU visibility was verified!
                                if matches!(join_res, Ok(Ok(_))) {
                                    bt.complete_all(epoch, &[seq]);
                                    true
                                } else {
                                    bt.fail_all(epoch, &[seq]);
                                    false
                                }
                            }));
                        }
                        for h in handles {
                            if !h.await.unwrap_or(false) {
                                failed_reason = Some("neg-dentry causal dependency failed or timed out");
                            }
                        }
                    } else {
                        let assigned_seqs: Vec<u64> = inval.iter().map(|(s, _, _)| *s).collect();
                        p_task.bust_tracker.fail_all(epoch, &assigned_seqs);
                        failed_reason = Some("missing view_root for neg-dentry bust");
                    }
                }
                if let Some(msg) = failed_reason {
                    return Err(Box::new(Status::deadline_exceeded(msg)));
                }
                Ok::<_, Box<Status>>((internal.response.unwrap_or_default(), epoch, wait_seqs))
            });

            let (body, epoch, wait_seqs) = match task.await.map_err(|e| Status::internal(format!("proxy stage panicked: {e}")))? {
                Ok(v) => v,
                Err(e) => {
                    guard.finish(Some(&format!("{:?}: {}", e.code(), e.message())));
                    return Err(*e);
                }
            };
            // Wait ONLY for exact ancestor/entry causal deps (never global!), propagating failure/timeout as error.
            if !p.bust_tracker.wait_for(epoch, &wait_seqs).await {
                let err = Status::deadline_exceeded("neg-dentry wait failed or timed out");
                guard.finish(Some("DeadlineExceeded: neg-dentry wait failed or timed out"));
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
            // E40: Count finalized build metrics only once when consuming an active mapping (idempotent retry).
            let mut bv = p.build_views.lock().unwrap();
            if bv.remove(&build_id).is_some() {
                p.persist_build_views(&bv);
                if ok_build { p.metrics.builds_succeeded.fetch_add(1, Ordering::Relaxed); }
                else { p.metrics.builds_failed.fetch_add(1, Ordering::Relaxed); }
            }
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
            "/bazel_output_service.BazelOutputService/Clean" => Box::pin(async move { Ok(grpc_server().unary(ProxyCleanSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StartBuild" => Box::pin(async move { Ok(grpc_server().unary(ProxyStartBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/StageArtifacts" => Box::pin(async move {
                let mut srv = Grpc::new(RawRequestCodec::<StageArtifactsResponse>::default())
                    .max_decoding_message_size(GRPC_MESSAGE_LIMIT)
                    .max_encoding_message_size(GRPC_MESSAGE_LIMIT);
                Ok(srv.unary(ProxyStageArtifactsSvc(svc), req).await)
            }),
            "/bazel_output_service.BazelOutputService/FinalizeArtifacts" => Box::pin(async move { Ok(grpc_server().unary(ProxyFinalizeArtifactsSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/FinalizeBuild" => Box::pin(async move { Ok(grpc_server().unary(ProxyFinalizeBuildSvc(svc), req).await) }),
            "/bazel_output_service.BazelOutputService/BatchStat" => Box::pin(svc.forward_raw_grpc(5, req)),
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
        Self::start_inner(upstream_port, mount_root, None)
    }

    pub fn start_with_local_reapi(
        upstream_port: u16,
        mount_root: PathBuf,
        cas_root: PathBuf,
        cas: Arc<CasStore>,
    ) -> std::io::Result<Self> {
        Self::start_inner(upstream_port, mount_root, Some((cas_root, cas)))
    }

    fn start_inner(
        upstream_port: u16,
        mount_root: PathBuf,
        local_reapi: Option<(PathBuf, Arc<CasStore>)>,
    ) -> std::io::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build()?;
        let (addr, shutdown_tx) = rt.block_on(async move {
            let ep = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{upstream_port}"))
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
                .tcp_nodelay(true);
            let metrics = Arc::new(ProxyMetrics::new());
            let reapi_svcs = match local_reapi {
                Some((cr, cas)) => Some(local_reapi::LocalReapiServices::new(&cr, cas, Some(Arc::clone(&metrics)))?),
                None => None,
            };
            let proxy = RosVfsProxy {
                upstream: ep.connect_lazy(),
                mount_root,
                build_views: Arc::new(Mutex::new(HashMap::new())),
                views_state_path: None,
                metrics,
                bust_tracker: Arc::new(BustTracker::new()),
                bust_sem: Arc::new(Semaphore::new(bust_concurrency())),
            };
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let (tx, rx) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let mut builder = Server::builder()
                    .tcp_nodelay(true)
                    .concurrency_limit_per_connection(512)
                    .initial_connection_window_size(Some(16 * 1024 * 1024))
                    .initial_stream_window_size(Some(4 * 1024 * 1024));
                if let Some(reapi) = reapi_svcs {
                    let _ = builder
                        .add_service(proxy)
                        .add_service(reapi.capabilities)
                        .add_service(reapi.cas)
                        .add_service(reapi.action_cache)
                        .add_service(reapi.bytestream)
                        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async { let _ = rx.await; })
                        .await;
                } else {
                    let _ = builder
                        .add_service(proxy)
                        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async { let _ = rx.await; })
                        .await;
                }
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
    run_ros_vfs_proxy_with_clone(
        listen_port,
        upstream_port,
        mount_root,
        cas_root,
        metrics_port,
        ext_metrics_port,
        None,
    )
}

/// Same as [`run_ros_vfs_proxy`], additionally wiring an optional fast APFS `clonefile()` callback
/// for `/internal/promote-disk-cache` promotion from local Bazel `--disk_cache/cas/`.
pub fn run_ros_vfs_proxy_with_clone(
    listen_port: u16,
    upstream_port: u16,
    mount_root: PathBuf,
    cas_root: Option<PathBuf>,
    metrics_port: u16,
    ext_metrics_port: u16,
    clone_fn: Option<CloneOrCopyFn>,
) -> std::io::Result<()> {
    run_ros_vfs_proxy_with_options(
        listen_port,
        upstream_port,
        mount_root,
        cas_root,
        metrics_port,
        ext_metrics_port,
        clone_fn,
        false,
    )
}

/// Runs the host ROS proxy with optional APFS `clonefile()` promotion and optional experimental
/// local REAPI v2 cache services (`Capabilities`, `CAS`, `ActionCache`, `ByteStream`) on the same
/// gRPC port (`listen_port`). Local REAPI v2 is strictly opt-in (`experimental_local_reapi = false` by default).
#[allow(clippy::too_many_arguments)]
pub fn run_ros_vfs_proxy_with_options(
    listen_port: u16,
    upstream_port: u16,
    mount_root: PathBuf,
    cas_root: Option<PathBuf>,
    metrics_port: u16,
    ext_metrics_port: u16,
    clone_fn: Option<CloneOrCopyFn>,
    experimental_local_reapi: bool,
) -> std::io::Result<()> {
    let metrics = Arc::new(ProxyMetrics::new());
    let reapi_svcs = if experimental_local_reapi {
        let cr = cas_root.as_deref().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "--experimental-local-reapi requires a valid cas_root directory",
            )
        })?;
        // Open without auto-GC so the mounted FSKit extension remains the single view-pinned GC owner.
        let cas = Arc::new(
            CasStore::open_without_auto_gc(cr)
                .map_err(|e| std::io::Error::other(format!("open local REAPI CAS: {e:?}")))?,
        );
        Some(local_reapi::LocalReapiServices::new(cr, cas, Some(Arc::clone(&metrics)))?)
    } else {
        None
    };
    // F15: Always persist the effective host metrics port (including 0 = disabled) into
    // `<cas_root>/proxy_metrics_port` so the sandboxed extension matches CLI `--metrics-port`
    // and never retains a stale port file when metrics are disabled.
    if let Some(cr) = cas_root.as_deref() {
        let tmp = cr.join(format!("proxy_metrics_port.tmp.{}", std::process::id()));
        if std::fs::write(&tmp, format!("{metrics_port}\n")).is_ok() {
            let _ = std::fs::rename(&tmp, cr.join("proxy_metrics_port"));
        }
    }
    if metrics_port != 0 {
        let m_clone = Arc::clone(&metrics);
        let cas_clone = cas_root.clone();
        let disk_caches = discover_bazel_disk_caches(cas_root.as_deref());
        if !disk_caches.is_empty() {
            eprintln!("bazel.fskit: local Bazel --disk_cache fallback enabled: {disk_caches:?}");
        }
        let _ = spawn_http_metrics_server(metrics_port, move |method, path| {
            proxy_http_with_disk_cache(
                method,
                path,
                ext_metrics_port,
                &m_clone,
                cas_clone.as_deref(),
                &disk_caches,
                clone_fn.as_ref(),
            )
        });
    }
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(8).enable_all().build()?;
    rt.block_on(async move {
        // F1: Periodically sweep abandoned `dc_<my_pid>_*` candidates older than 60s so scratch
        // files are time-bounded even with zero subsequent promotion requests.
        if let Some(tmp_dir) = cas_root.as_ref().map(|c| c.join("tmp")) {
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(60));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let dir = tmp_dir.clone();
                    let _ = tokio::task::spawn_blocking(move || sweep_stale_own_candidates(&dir)).await;
                }
            });
        }
        let ep = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{upstream_port}"))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
            .tcp_nodelay(true);
        let views_state_path = cas_root.as_ref().map(|c| c.join("proxy_build_views.tsv"));
        let initial_views = views_state_path
            .as_deref()
            .map(|p| load_persisted_build_views(p, &mount_root))
            .unwrap_or_default();
        let proxy = RosVfsProxy {
            upstream: ep.connect_lazy(),
            mount_root,
            build_views: Arc::new(Mutex::new(initial_views)),
            views_state_path,
            metrics,
            bust_tracker: Arc::new(BustTracker::new()),
            // C24: Bound concurrent neg-bust syscalls (default 32, override via BAZELFS_BUST_CONCURRENCY)
            // so 16+ active build views don't queue behind a 16-slot global cap while still preventing
            // unbounded XNU vnode-reclaim thundering herds.
            bust_sem: Arc::new(Semaphore::new(bust_concurrency())),
        };
        let listener = TcpListener::bind(format!("127.0.0.1:{listen_port}")).await?;
        let mut builder = Server::builder()
            .tcp_nodelay(true)
            .concurrency_limit_per_connection(512)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024));
        if let Some(reapi) = reapi_svcs {
            eprintln!(
                "bazel.fskit: experimental local REAPI v2 cache enabled on grpc://127.0.0.1:{listen_port}"
            );
            builder
                .add_service(proxy)
                .add_service(reapi.capabilities)
                .add_service(reapi.cas)
                .add_service(reapi.action_cache)
                .add_service(reapi.bytestream)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .map_err(std::io::Error::other)
        } else {
            builder
                .add_service(proxy)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .map_err(std::io::Error::other)
        }
    })
}

#[cfg(test)]
mod tracked_body_tests {
    use super::*;
    use std::collections::VecDeque;

    struct ScriptBody {
        frames: VecDeque<Result<http_body::Frame<Bytes>, &'static str>>,
        ended_on_start: bool,
    }
    impl Body for ScriptBody {
        type Data = Bytes;
        type Error = &'static str;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            Poll::Ready(self.frames.pop_front())
        }
        fn is_end_stream(&self) -> bool {
            self.ended_on_start && self.frames.is_empty()
        }
    }

    fn drain_body<B: Body<Data = Bytes> + Unpin>(mut body: B)
    where
        B::Error: std::fmt::Display,
    {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            while std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_some()
            {}
        });
    }

    #[test]
    fn f12_tracked_grpc_body_handles_trailers_only_http_errors_trailing_errors_and_cancel() {
        let m = Arc::new(ProxyMetrics::new());

        // 1. Trailers-only already-ended error (HTTP 200 + grpc-status: 9) must finalize in `new()`
        // and NOT count as cancellation even if transport skips `poll_frame()`!
        {
            let b = TrackedGrpcBody::new(
                ScriptBody { frames: VecDeque::new(), ended_on_start: true },
                m.start_rpc(5),
                StatusCode::OK,
                Some("9"),
            );
            drop(b);
        }
        let p = m.render_prometheus(None);
        assert!(p.contains("bazelfs_ros_errors_total{method=\"BatchStat\"} 1"), "{p}");
        assert!(p.contains("bazelfs_ros_cancelled_total 0"), "{p}");
        assert!(p.contains("bazelfs_inflight_ros_rpcs 0"), "{p}");

        // 2. Trailing `grpc-status: 13` after HTTP 200 data frame records error (not success).
        let mut trailers_err = tonic::codegen::http::HeaderMap::new();
        trailers_err.insert("grpc-status", "13".parse().unwrap());
        let mut frames = VecDeque::new();
        frames.push_back(Ok(http_body::Frame::data(Bytes::from_static(b"payload"))));
        frames.push_back(Ok(http_body::Frame::trailers(trailers_err)));
        drain_body(TrackedGrpcBody::new(
            ScriptBody { frames, ended_on_start: false },
            m.start_rpc(5),
            StatusCode::OK,
            None,
        ));
        let p = m.render_prometheus(None);
        assert!(p.contains("bazelfs_ros_errors_total{method=\"BatchStat\"} 2"), "{p}");

        // 3. HTTP 500 with `grpc-status: 0` must STILL record an error (never masked by grpc-status 0).
        let mut trailers_ok = tonic::codegen::http::HeaderMap::new();
        trailers_ok.insert("grpc-status", "0".parse().unwrap());
        let mut frames2 = VecDeque::new();
        frames2.push_back(Ok(http_body::Frame::trailers(trailers_ok)));
        drain_body(TrackedGrpcBody::new(
            ScriptBody { frames: frames2, ended_on_start: false },
            m.start_rpc(5),
            StatusCode::INTERNAL_SERVER_ERROR,
            Some("0"),
        ));
        let p = m.render_prometheus(None);
        assert!(p.contains("bazelfs_ros_errors_total{method=\"BatchStat\"} 3"), "{p}");

        // 4. Final data frame transitioning `is_end_stream()` to true without trailers MUST record
        // `missing-grpc-status` error (not cancellation) even if the consumer stops polling!
        {
            let mut frames_end = VecDeque::new();
            frames_end.push_back(Ok(http_body::Frame::data(Bytes::from_static(b"only-data"))));
            let mut b = TrackedGrpcBody::new(
                ScriptBody { frames: frames_end, ended_on_start: true },
                m.start_rpc(5),
                StatusCode::OK,
                None,
            );
            // `ended_on_start: true` with non-empty frames means `is_end_stream()` is false BEFORE
            // polling the single frame, and becomes true immediately AFTER popping it!
            assert!(!b.is_end_stream());
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let f = rt.block_on(std::future::poll_fn(|cx| Pin::new(&mut b).poll_frame(cx)));
            assert!(f.is_some());
            assert!(b.is_end_stream());
            drop(b);
        }
        let p = m.render_prometheus(None);
        assert!(p.contains("bazelfs_ros_errors_total{method=\"BatchStat\"} 4"), "{p}");
        assert!(p.contains("bazelfs_ros_cancelled_total 0"), "{p}");

        // 5. Mid-body drop before trailers records cancellation and clears inflight.
        {
            let mut frames3 = VecDeque::new();
            frames3.push_back(Ok(http_body::Frame::data(Bytes::from_static(b"partial"))));
            let b = TrackedGrpcBody::new(
                ScriptBody { frames: frames3, ended_on_start: false },
                m.start_rpc(5),
                StatusCode::OK,
                None,
            );
            drop(b);
        }
        let p = m.render_prometheus(None);
        assert!(p.contains("bazelfs_ros_cancelled_total 1"), "{p}");
        assert!(p.contains("bazelfs_inflight_ros_rpcs 0"), "{p}");
    }
}
