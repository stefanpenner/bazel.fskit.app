//! Experimental, opt-in local Bazel Remote Execution API v2 (REAPI v2) cache server.
//!
//! Lives strictly OUTSIDE the TCB (`src/tcb/`). Disabled by default; enabled only when
//! explicitly opted into via `--experimental-local-reapi`, `BAZELFS_EXPERIMENTAL_LOCAL_REAPI=1`,
//! or `"experimental_local_reapi": true` in `~/.bazel/cas/config.json`.
//!
//! Implements the minimal REAPI v2 cache surface required for Bazel 7.2+ / 9.3+ to pair
//! `--remote_cache=grpc://127.0.0.1:<port>` with `--experimental_remote_output_service=grpc://127.0.0.1:<port>`
//! without an external cloud RBE cluster or separate `bazel-remote` daemon:
//! - `build.bazel.remote.execution.v2.Capabilities` (`GetCapabilities`)
//! - `build.bazel.remote.execution.v2.ContentAddressableStorage`
//!   (`FindMissingBlobs`, `BatchUpdateBlobs`, `BatchReadBlobs`, `GetTree`)
//! - `build.bazel.remote.execution.v2.ActionCache` (`GetActionResult`, `UpdateActionResult`)
//! - `google.bytestream.ByteStream` (`Read`, `Write`, `QueryWriteStatus`)
//!
//! Safety invariants:
//! 1. Every blob published into shared `~/.bazel/cas/blobs/` passes `CasStore` SHA-256 + size
//!    verification and atomic `0444` temp-file rename (single CAS format shared with FSKit).
//! 2. `GetActionResult` verifies completeness of ALL referenced output files, tree directories,
//!    and stdout/stderr blobs in `CasStore` before serving a cache hit; any stale/evicted entry
//!    is unlinked and returns `NOT_FOUND` (zero poisoned cache hits).
//! 3. `ActionResult` protobuf bytes are stored and served verbatim so unknown REAPI v2 fields
//!    (metadata, symlinks, node properties) are never stripped.

use std::collections::{HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use prost::Message;
use sha2::{Digest as Sha2Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::StreamExt;
use tonic::body::BoxBody;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, ProstCodec};
use tonic::codegen::http::{Request, Response};
use tonic::codegen::Bytes;
use tonic::server::{ClientStreamingService, Grpc, NamedService, ServerStreamingService, UnaryService};
use tonic::transport::Server;
use tonic::{Code, Status};

use crate::metrics::ProxyMetrics;
use crate::tcb::cas::{BlobId, CasStore, NoopFetcher, MAX_FILE_SIZE};

const GRPC_MESSAGE_LIMIT: usize = 64 * 1024 * 1024;
const MAX_BATCH_TOTAL_BYTES: i64 = 4 * 1024 * 1024;
const BYTESTREAM_CHUNK_BYTES: usize = 64 * 1024;
const STREAM_TO_DISK_THRESHOLD: u64 = 1024 * 1024; // 1 MiB: spill larger uploads to tmp file
const MAX_TREE_DIRS: usize = 100_000;
const GET_TREE_PAGE_SIZE: usize = 256;
const DEFAULT_MAX_AC_ENTRIES: usize = 50_000;

const DIGEST_FUNCTION_UNKNOWN: i32 = 0;
const DIGEST_FUNCTION_SHA256: i32 = 1;
const COMPRESSOR_IDENTITY: i32 = 0;
const SYMLINK_ABSOLUTE_ALLOWED: i32 = 2;

type RpcResult<T> = Result<T, Box<Status>>;

#[inline]
fn box_status(s: Status) -> Box<Status> {
    Box::new(s)
}

// ============================================================================
// REAPI v2 + ByteStream Wire Messages (exact tag numbers per remote_execution.proto)
// ============================================================================

#[derive(Clone, PartialEq, Message)]
pub struct ReapiDigest {
    #[prost(string, tag = "1")]
    pub hash: String,
    #[prost(int64, tag = "2")]
    pub size_bytes: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
}

#[derive(Clone, PartialEq, Message)]
struct SemVer {
    #[prost(int32, tag = "1")]
    major: i32,
    #[prost(int32, tag = "2")]
    minor: i32,
    #[prost(int32, tag = "3")]
    patch: i32,
    #[prost(string, tag = "4")]
    prerelease: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetCapabilitiesRequest {
    #[prost(string, tag = "1")]
    pub instance_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct ActionCacheUpdateCapabilities {
    #[prost(bool, tag = "1")]
    update_enabled: bool,
}

#[derive(Clone, PartialEq, Message)]
struct CacheCapabilities {
    #[prost(int32, repeated, tag = "1")]
    digest_functions: Vec<i32>,
    #[prost(message, optional, tag = "2")]
    action_cache_update_capabilities: Option<ActionCacheUpdateCapabilities>,
    #[prost(int64, tag = "4")]
    max_batch_total_size_bytes: i64,
    #[prost(int32, tag = "5")]
    symlink_absolute_path_strategy: i32,
    #[prost(int32, repeated, tag = "6")]
    supported_compressors: Vec<i32>,
    #[prost(int32, repeated, tag = "7")]
    supported_batch_update_compressors: Vec<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ServerCapabilities {
    #[prost(message, optional, tag = "1")]
    cache_capabilities: Option<CacheCapabilities>,
    #[prost(message, optional, tag = "4")]
    low_api_version: Option<SemVer>,
    #[prost(message, optional, tag = "5")]
    high_api_version: Option<SemVer>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FindMissingBlobsRequest {
    #[prost(string, tag = "1")]
    pub instance_name: String,
    #[prost(message, repeated, tag = "2")]
    pub blob_digests: Vec<ReapiDigest>,
    #[prost(int32, tag = "3")]
    pub digest_function: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct FindMissingBlobsResponse {
    #[prost(message, repeated, tag = "2")]
    pub missing_blob_digests: Vec<ReapiDigest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchUpdateBlobItem {
    #[prost(message, optional, tag = "1")]
    pub digest: Option<ReapiDigest>,
    #[prost(bytes = "vec", tag = "2")]
    pub data: Vec<u8>,
    #[prost(int32, tag = "3")]
    pub compressor: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchUpdateBlobsRequest {
    #[prost(string, tag = "1")]
    pub instance_name: String,
    #[prost(message, repeated, tag = "2")]
    pub requests: Vec<BatchUpdateBlobItem>,
    #[prost(int32, tag = "5")]
    pub digest_function: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchUpdateBlobResult {
    #[prost(message, optional, tag = "1")]
    pub digest: Option<ReapiDigest>,
    #[prost(message, optional, tag = "2")]
    pub status: Option<RpcStatus>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchUpdateBlobsResponse {
    #[prost(message, repeated, tag = "1")]
    pub responses: Vec<BatchUpdateBlobResult>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchReadBlobsRequest {
    #[prost(string, tag = "1")]
    pub instance_name: String,
    #[prost(message, repeated, tag = "2")]
    pub digests: Vec<ReapiDigest>,
    #[prost(int32, repeated, tag = "3")]
    pub acceptable_compressors: Vec<i32>,
    #[prost(int32, tag = "4")]
    pub digest_function: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchReadBlobResult {
    #[prost(message, optional, tag = "1")]
    pub digest: Option<ReapiDigest>,
    #[prost(bytes = "vec", tag = "2")]
    pub data: Vec<u8>,
    #[prost(message, optional, tag = "3")]
    pub status: Option<RpcStatus>,
    #[prost(int32, tag = "4")]
    pub compressor: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchReadBlobsResponse {
    #[prost(message, repeated, tag = "1")]
    pub responses: Vec<BatchReadBlobResult>,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetTreeRequest {
    #[prost(string, tag = "1")]
    pub instance_name: String,
    #[prost(message, optional, tag = "2")]
    pub root_digest: Option<ReapiDigest>,
    #[prost(int32, tag = "3")]
    pub page_size: i32,
    #[prost(string, tag = "4")]
    pub page_token: String,
    #[prost(int32, tag = "5")]
    pub digest_function: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct FileNode {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(message, optional, tag = "2")]
    pub digest: Option<ReapiDigest>,
    #[prost(bool, tag = "4")]
    pub is_executable: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct DirectoryNode {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(message, optional, tag = "2")]
    pub digest: Option<ReapiDigest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SymlinkNode {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub target: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Directory {
    #[prost(message, repeated, tag = "1")]
    pub files: Vec<FileNode>,
    #[prost(message, repeated, tag = "2")]
    pub directories: Vec<DirectoryNode>,
    #[prost(message, repeated, tag = "3")]
    pub symlinks: Vec<SymlinkNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Tree {
    #[prost(message, optional, tag = "1")]
    pub root: Option<Directory>,
    #[prost(message, repeated, tag = "2")]
    pub children: Vec<Directory>,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetTreeResponse {
    #[prost(message, repeated, tag = "1")]
    pub directories: Vec<Directory>,
    #[prost(string, tag = "2")]
    pub next_page_token: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetActionResultRequest {
    #[prost(string, tag = "1")]
    pub instance_name: String,
    #[prost(message, optional, tag = "2")]
    pub action_digest: Option<ReapiDigest>,
    #[prost(bool, tag = "3")]
    pub inline_stdout: bool,
    #[prost(bool, tag = "4")]
    pub inline_stderr: bool,
    #[prost(string, repeated, tag = "5")]
    pub inline_output_files: Vec<String>,
    #[prost(int32, tag = "6")]
    pub digest_function: i32,
}

/// Partial inspector for REAPI v2 `ActionResult` used ONLY to check CAS completeness of
/// referenced blobs; actual stored/returned wire bytes are preserved verbatim.
#[derive(Clone, PartialEq, Message)]
struct ActionResultDigests {
    #[prost(message, repeated, tag = "2")]
    output_files: Vec<OutputFileDigest>,
    #[prost(message, repeated, tag = "3")]
    output_directories: Vec<OutputDirectoryDigest>,
    #[prost(message, optional, tag = "6")]
    stdout_digest: Option<ReapiDigest>,
    #[prost(message, optional, tag = "8")]
    stderr_digest: Option<ReapiDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct OutputFileDigest {
    #[prost(message, optional, tag = "2")]
    digest: Option<ReapiDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct OutputDirectoryDigest {
    #[prost(message, optional, tag = "3")]
    tree_digest: Option<ReapiDigest>,
    #[prost(message, optional, tag = "5")]
    root_directory_digest: Option<ReapiDigest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ByteStreamReadRequest {
    #[prost(string, tag = "1")]
    pub resource_name: String,
    #[prost(int64, tag = "2")]
    pub read_offset: i64,
    #[prost(int64, tag = "3")]
    pub read_limit: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ByteStreamReadResponse {
    #[prost(bytes = "vec", tag = "10")]
    pub data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ByteStreamWriteRequest {
    #[prost(string, tag = "1")]
    pub resource_name: String,
    #[prost(int64, tag = "2")]
    pub write_offset: i64,
    #[prost(bool, tag = "3")]
    pub finish_write: bool,
    #[prost(bytes = "vec", tag = "10")]
    pub data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ByteStreamWriteResponse {
    #[prost(int64, tag = "1")]
    pub committed_size: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct QueryWriteStatusRequest {
    #[prost(string, tag = "1")]
    pub resource_name: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct QueryWriteStatusResponse {
    #[prost(int64, tag = "1")]
    pub committed_size: i64,
    #[prost(bool, tag = "2")]
    pub complete: bool,
}

// ============================================================================
// Raw Protobuf Codecs (preserve verbatim ActionResult wire bytes with zero field loss)
// ============================================================================

#[derive(Clone, Default)]
struct RawBytesCodec;

struct RawEncoder;
impl Encoder for RawEncoder {
    type Item = Bytes;
    type Error = Status;
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        dst.reserve(item.len());
        prost::bytes::BufMut::put_slice(dst, &item);
        Ok(())
    }
}

struct RawDecoder;
impl Decoder for RawDecoder {
    type Item = Bytes;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let len = prost::bytes::Buf::remaining(src);
        Ok(Some(prost::bytes::Buf::copy_to_bytes(src, len)))
    }
}

impl Codec for RawBytesCodec {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = RawEncoder;
    type Decoder = RawDecoder;
    fn encoder(&mut self) -> Self::Encoder { RawEncoder }
    fn decoder(&mut self) -> Self::Decoder { RawDecoder }
}

#[derive(Clone, Default)]
struct ProstReqRawRespCodec<Req>(std::marker::PhantomData<Req>);

struct ProstReqDecoder<Req>(std::marker::PhantomData<Req>);
impl<Req: Message + Default + 'static> Decoder for ProstReqDecoder<Req> {
    type Item = Req;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let msg = Req::decode(src).map_err(|e| Status::invalid_argument(format!("decode error: {e}")))?;
        Ok(Some(msg))
    }
}

impl<Req: Message + Default + 'static> Codec for ProstReqRawRespCodec<Req> {
    type Encode = Bytes;
    type Decode = Req;
    type Encoder = RawEncoder;
    type Decoder = ProstReqDecoder<Req>;
    fn encoder(&mut self) -> Self::Encoder { RawEncoder }
    fn decoder(&mut self) -> Self::Decoder { ProstReqDecoder(std::marker::PhantomData) }
}

/// Parses `UpdateActionResultRequest` wire bytes while extracting `action_result` (tag 3)
/// verbatim so unknown REAPI v2 fields are preserved losslessly.
fn parse_update_action_result_wire(mut buf: &[u8]) -> RpcResult<(String, ReapiDigest, Bytes, i32)> {
    let mut instance_name = String::new();
    let mut action_digest: Option<ReapiDigest> = None;
    let mut raw_result: Option<Bytes> = None;
    let mut digest_function: i32 = DIGEST_FUNCTION_UNKNOWN;

    while !buf.is_empty() {
        let (tag, wire) = prost::encoding::decode_key(&mut buf)
            .map_err(|e| box_status(Status::invalid_argument(format!("malformed UpdateActionResultRequest: {e}"))))?;
        match (tag, wire) {
            (1, prost::encoding::WireType::LengthDelimited) => {
                prost::encoding::string::merge(wire, &mut instance_name, &mut buf, Default::default())
                    .map_err(|e| box_status(Status::invalid_argument(format!("bad instance_name: {e}"))))?;
            }
            (2, prost::encoding::WireType::LengthDelimited) => {
                let mut d = action_digest.unwrap_or_default();
                prost::encoding::message::merge(wire, &mut d, &mut buf, Default::default())
                    .map_err(|e| box_status(Status::invalid_argument(format!("bad action_digest: {e}"))))?;
                action_digest = Some(d);
            }
            (3, prost::encoding::WireType::LengthDelimited) => {
                let mut v = Vec::new();
                prost::encoding::bytes::merge(wire, &mut v, &mut buf, Default::default())
                    .map_err(|e| box_status(Status::invalid_argument(format!("bad action_result: {e}"))))?;
                raw_result = Some(Bytes::from(v));
            }
            (5, prost::encoding::WireType::Varint) => {
                prost::encoding::int32::merge(wire, &mut digest_function, &mut buf, Default::default())
                    .map_err(|e| box_status(Status::invalid_argument(format!("bad digest_function: {e}"))))?;
            }
            _ => {
                prost::encoding::skip_field(wire, tag, &mut buf, Default::default())
                    .map_err(|e| box_status(Status::invalid_argument(format!("malformed field {tag}: {e}"))))?;
            }
        }
    }
    let digest = action_digest.ok_or_else(|| box_status(Status::invalid_argument("action_digest is required")))?;
    let result_bytes = raw_result.ok_or_else(|| box_status(Status::invalid_argument("action_result is required")))?;
    Ok((instance_name, digest, result_bytes, digest_function))
}

// ============================================================================
// Digest & Resource-Name Helpers
// ============================================================================

fn check_digest_function(df: i32) -> RpcResult<()> {
    if df == DIGEST_FUNCTION_UNKNOWN || df == DIGEST_FUNCTION_SHA256 {
        Ok(())
    } else {
        Err(box_status(Status::unimplemented(format!("only SHA256 digest_function is supported (got {df})"))))
    }
}

fn parse_digest(d: &ReapiDigest) -> RpcResult<BlobId> {
    if d.size_bytes < 0 || (d.size_bytes as u64) > MAX_FILE_SIZE {
        return Err(box_status(Status::invalid_argument(format!("invalid digest size {}", d.size_bytes))));
    }
    if d.hash.len() != 64 || !d.hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(box_status(Status::invalid_argument(format!("invalid SHA-256 hex digest '{}'", d.hash))));
    }
    let mut sha256 = [0u8; 32];
    for (i, slot) in sha256.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&d.hash[i * 2..i * 2 + 2], 16)
            .map_err(|_| box_status(Status::invalid_argument("invalid hex digest")))?;
    }
    Ok(BlobId { sha256, size: d.size_bytes as u64 })
}

fn parse_bytestream_read_resource(resource_name: &str) -> RpcResult<BlobId> {
    let parts: Vec<&str> = resource_name.split('/').filter(|s| !s.is_empty()).collect();
    if parts.contains(&"compressed-blobs") {
        return Err(box_status(Status::unimplemented("compressed-blobs not supported in experimental local REAPI")));
    }
    let Some(pos) = parts.iter().rposition(|&p| p == "blobs") else {
        return Err(box_status(Status::invalid_argument(format!("invalid ByteStream Read resource '{resource_name}'"))));
    };
    if pos + 2 >= parts.len() {
        return Err(box_status(Status::invalid_argument(format!("incomplete ByteStream Read resource '{resource_name}'"))));
    }
    let size: i64 = parts[pos + 2]
        .parse()
        .map_err(|_| box_status(Status::invalid_argument("invalid blob size in resource_name")))?;
    parse_digest(&ReapiDigest { hash: parts[pos + 1].to_string(), size_bytes: size })
}

fn parse_bytestream_write_resource(resource_name: &str) -> RpcResult<BlobId> {
    let parts: Vec<&str> = resource_name.split('/').filter(|s| !s.is_empty()).collect();
    if parts.contains(&"compressed-blobs") {
        return Err(box_status(Status::unimplemented("compressed-blobs upload not supported in experimental local REAPI")));
    }
    let Some(up_pos) = parts.iter().position(|&p| p == "uploads") else {
        return Err(box_status(Status::invalid_argument(format!("invalid ByteStream Write resource '{resource_name}'"))));
    };
    // Expected: [<instance>/]uploads/<uuid>/blobs/<hash>/<size>[/<trailing>]
    if up_pos + 4 >= parts.len() || parts[up_pos + 2] != "blobs" {
        return Err(box_status(Status::invalid_argument(format!("invalid ByteStream Write resource '{resource_name}'"))));
    }
    let size: i64 = parts[up_pos + 4]
        .parse()
        .map_err(|_| box_status(Status::invalid_argument("invalid blob size in write resource_name")))?;
    parse_digest(&ReapiDigest { hash: parts[up_pos + 3].to_string(), size_bytes: size })
}

fn instance_namespace(instance_name: &str) -> String {
    let trimmed = instance_name.trim_matches('/');
    if trimmed.is_empty() {
        return "default".to_string();
    }
    let digest: [u8; 32] = Sha256::digest(trimmed.as_bytes()).into();
    let mut hex = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

// ============================================================================
// LocalReapiStore (CAS + Completeness-Verified ActionCache)
// ============================================================================

#[derive(Clone)]
pub struct LocalReapiStore {
    cas: Arc<CasStore>,
    ac_dir: PathBuf,
    tmp_dir: PathBuf,
    tmp_seq: Arc<AtomicU64>,
    ac_writes: Arc<AtomicU64>,
    max_ac_entries: usize,
    metrics: Option<Arc<ProxyMetrics>>,
}

impl LocalReapiStore {
    pub fn new(cas_root: &Path, cas: Arc<CasStore>, metrics: Option<Arc<ProxyMetrics>>) -> std::io::Result<Self> {
        let ac_dir = cas_root.join("action_cache");
        let tmp_dir = cas_root.join("tmp");
        fs::create_dir_all(&ac_dir)?;
        fs::create_dir_all(&tmp_dir)?;
        let max_ac_entries = std::env::var("BAZELFS_REAPI_AC_MAX_ENTRIES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&v| v >= 100)
            .unwrap_or(DEFAULT_MAX_AC_ENTRIES);
        if let Some(m) = &metrics {
            m.reapi_enabled.store(true, Ordering::Relaxed);
        }
        Ok(Self {
            cas,
            ac_dir,
            tmp_dir,
            tmp_seq: Arc::new(AtomicU64::new(1)),
            ac_writes: Arc::new(AtomicU64::new(0)),
            max_ac_entries,
            metrics,
        })
    }

    fn ac_path(&self, instance_name: &str, blob: BlobId) -> PathBuf {
        let hex = blob.hex();
        self.ac_dir
            .join(instance_namespace(instance_name))
            .join(&hex[0..2])
            .join(format!("{hex}_{}", blob.size))
    }

    fn record_rpc(&self, method_idx: usize) {
        if let Some(m) = &self.metrics {
            m.record_reapi_rpc(method_idx);
        }
    }

    fn record_bytes_in(&self, n: u64) {
        if let Some(m) = &self.metrics {
            m.reapi_bytes_in.fetch_add(n, Ordering::Relaxed);
        }
    }

    fn record_bytes_out(&self, n: u64) {
        if let Some(m) = &self.metrics {
            m.reapi_bytes_out.fetch_add(n, Ordering::Relaxed);
        }
    }

    fn has_blob(&self, blob: BlobId) -> bool {
        if blob.size == 0 {
            return blob == BlobId::from_bytes(&[]);
        }
        self.cas.contains_verified(blob).unwrap_or(false)
    }

    fn verify_directory_tree_complete(&self, root_digest: BlobId, visited: &mut HashSet<BlobId>) -> bool {
        let mut queue = VecDeque::new();
        queue.push_back(root_digest);
        while let Some(dir_id) = queue.pop_front() {
            if !visited.insert(dir_id) {
                continue;
            }
            if visited.len() > MAX_TREE_DIRS {
                return false;
            }
            let Ok(bytes) = self.cas.read_slice(dir_id, 0, dir_id.size as usize, &NoopFetcher) else {
                return false;
            };
            let Ok(dir) = Directory::decode(bytes.as_slice()) else {
                return false;
            };
            for f in &dir.files {
                let Some(d) = f.digest.as_ref() else { return false; };
                let Ok(bid) = parse_digest(d) else { return false; };
                if !self.has_blob(bid) {
                    return false;
                }
            }
            for sub in &dir.directories {
                let Some(d) = sub.digest.as_ref() else { return false; };
                let Ok(bid) = parse_digest(d) else { return false; };
                queue.push_back(bid);
            }
        }
        true
    }

    /// Verifies that EVERY output file, output directory tree/root, stdout, and stderr blob
    /// referenced by `raw_result` currently exists and is SHA-256-verified in `CasStore`.
    fn verify_action_result_complete(&self, raw_result: &[u8]) -> bool {
        let Ok(insp) = ActionResultDigests::decode(raw_result) else {
            return false;
        };
        for of in &insp.output_files {
            if let Some(d) = of.digest.as_ref() {
                let Ok(bid) = parse_digest(d) else { return false; };
                if !self.has_blob(bid) {
                    return false;
                }
            }
        }
        let mut visited_dirs = HashSet::new();
        for od in &insp.output_directories {
            if let Some(td) = od.tree_digest.as_ref()
                && !td.hash.is_empty()
            {
                let Ok(tree_id) = parse_digest(td) else { return false; };
                let Ok(bytes) = self.cas.read_slice(tree_id, 0, tree_id.size as usize, &NoopFetcher) else {
                    return false;
                };
                let Ok(tree) = Tree::decode(bytes.as_slice()) else {
                    return false;
                };
                for dir in tree.root.iter().chain(tree.children.iter()) {
                    for f in &dir.files {
                        let Some(d) = f.digest.as_ref() else { return false; };
                        let Ok(bid) = parse_digest(d) else { return false; };
                        if !self.has_blob(bid) {
                            return false;
                        }
                    }
                }
            }
            if let Some(rd) = od.root_directory_digest.as_ref()
                && !rd.hash.is_empty()
            {
                let Ok(root_id) = parse_digest(rd) else { return false; };
                if !self.verify_directory_tree_complete(root_id, &mut visited_dirs) {
                    return false;
                }
            }
        }
        for std_d in [insp.stdout_digest.as_ref(), insp.stderr_digest.as_ref()].into_iter().flatten() {
            if !std_d.hash.is_empty() {
                let Ok(bid) = parse_digest(std_d) else { return false; };
                if !self.has_blob(bid) {
                    return false;
                }
            }
        }
        true
    }

    fn get_action_result(&self, instance_name: &str, action_id: BlobId) -> RpcResult<Bytes> {
        let path = self.ac_path(instance_name, action_id);
        let raw = match fs::read(&path) {
            Ok(b) => b,
            Err(_) => {
                if let Some(m) = &self.metrics {
                    m.reapi_ac_misses.fetch_add(1, Ordering::Relaxed);
                }
                return Err(box_status(Status::not_found("action result not in local cache")));
            }
        };
        if !self.verify_action_result_complete(&raw) {
            let _ = fs::remove_file(&path);
            if let Some(m) = &self.metrics {
                m.reapi_ac_misses.fetch_add(1, Ordering::Relaxed);
            }
            return Err(box_status(Status::not_found("action result evicted or incomplete in local CAS")));
        }
        if let Some(m) = &self.metrics {
            m.reapi_ac_hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Bytes::from(raw))
    }

    fn put_action_result(&self, instance_name: &str, action_id: BlobId, raw: &[u8]) -> RpcResult<()> {
        if !self.verify_action_result_complete(raw) {
            return Err(box_status(Status::failed_precondition(
                "cannot store ActionResult referencing blobs missing from local CAS",
            )));
        }
        let dst = self.ac_path(instance_name, action_id);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| box_status(Status::internal(format!("mkdir action_cache: {e}"))))?;
        }
        let pid = std::process::id();
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp = self.tmp_dir.join(format!("ac_{pid}_{seq}"));
        let write_res = (|| -> std::io::Result<()> {
            let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
            f.write_all(raw)?;
            f.sync_data()?;
            drop(f);
            fs::rename(&tmp, &dst)
        })();
        if let Err(e) = write_res {
            let _ = fs::remove_file(&tmp);
            return Err(box_status(Status::internal(format!("persist ActionResult: {e}"))));
        }
        if self.ac_writes.fetch_add(1, Ordering::Relaxed).is_multiple_of(512) {
            self.gc_action_cache_if_needed();
        }
        Ok(())
    }

    fn gc_action_cache_if_needed(&self) {
        let Ok(ns_dirs) = fs::read_dir(&self.ac_dir) else { return; };
        let mut entries: Vec<(u64, PathBuf)> = Vec::new();
        for ns in ns_dirs.flatten() {
            let Ok(shards) = fs::read_dir(ns.path()) else { continue; };
            for shard in shards.flatten() {
                let Ok(files) = fs::read_dir(shard.path()) else { continue; };
                for f in files.flatten() {
                    if let Ok(meta) = f.metadata()
                        && meta.is_file()
                    {
                        let mtime = meta
                            .modified()
                            .ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| d.as_secs())
                            .unwrap_or(0);
                        entries.push((mtime, f.path()));
                    }
                }
            }
        }
        if entries.len() <= self.max_ac_entries {
            return;
        }
        entries.sort_by_key(|(mtime, _)| *mtime);
        let target = (self.max_ac_entries * 85) / 100;
        let to_remove = entries.len().saturating_sub(target);
        for (_, path) in entries.into_iter().take(to_remove) {
            let _ = fs::remove_file(path);
        }
    }

    fn create_upload_tmp(&self) -> RpcResult<(PathBuf, fs::File)> {
        let pid = std::process::id();
        for _ in 0..64 {
            let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
            let path = self.tmp_dir.join(format!("up_{pid}_{seq}"));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(f) => return Ok((path, f)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(box_status(Status::internal(format!("create upload tmp: {e}")))),
            }
        }
        Err(box_status(Status::internal("failed to allocate upload temp file")))
    }
}

// ============================================================================
// Service 1: build.bazel.remote.execution.v2.Capabilities
// ============================================================================

#[derive(Clone)]
pub struct LocalCapabilitiesService {
    store: LocalReapiStore,
}

struct GetCapabilitiesSvc(LocalReapiStore);
impl UnaryService<GetCapabilitiesRequest> for GetCapabilitiesSvc {
    type Response = ServerCapabilities;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, _req: tonic::Request<GetCapabilitiesRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(0);
            Ok(tonic::Response::new(ServerCapabilities {
                cache_capabilities: Some(CacheCapabilities {
                    digest_functions: vec![DIGEST_FUNCTION_SHA256],
                    action_cache_update_capabilities: Some(ActionCacheUpdateCapabilities {
                        update_enabled: true,
                    }),
                    max_batch_total_size_bytes: MAX_BATCH_TOTAL_BYTES,
                    symlink_absolute_path_strategy: SYMLINK_ABSOLUTE_ALLOWED,
                    supported_compressors: vec![COMPRESSOR_IDENTITY],
                    supported_batch_update_compressors: vec![COMPRESSOR_IDENTITY],
                }),
                low_api_version: Some(SemVer { major: 2, minor: 0, patch: 0, prerelease: String::new() }),
                high_api_version: Some(SemVer { major: 2, minor: 4, patch: 0, prerelease: String::new() }),
            }))
        })
    }
}

impl NamedService for LocalCapabilitiesService {
    const NAME: &'static str = "build.bazel.remote.execution.v2.Capabilities";
}

impl tonic::codegen::Service<Request<BoxBody>> for LocalCapabilitiesService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = self.store.clone();
        match req.uri().path() {
            "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities" => {
                Box::pin(async move { Ok(grpc_unary().unary(GetCapabilitiesSvc(store), req).await) })
            }
            _ => Box::pin(async move { Ok(Status::unimplemented("unknown Capabilities method").into_http()) }),
        }
    }
}

// ============================================================================
// Service 2: build.bazel.remote.execution.v2.ContentAddressableStorage
// ============================================================================

#[derive(Clone)]
pub struct LocalCasService {
    store: LocalReapiStore,
}

struct FindMissingBlobsSvc(LocalReapiStore);
impl UnaryService<FindMissingBlobsRequest> for FindMissingBlobsSvc {
    type Response = FindMissingBlobsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<FindMissingBlobsRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(1);
            let req = request.into_inner();
            check_digest_function(req.digest_function).map_err(|e| *e)?;
            let missing = tokio::task::spawn_blocking(move || -> RpcResult<Vec<ReapiDigest>> {
                let mut out = Vec::new();
                for d in req.blob_digests {
                    let bid = parse_digest(&d)?;
                    if !store.has_blob(bid) {
                        out.push(d);
                    }
                }
                Ok(out)
            })
            .await
            .map_err(|e| Status::internal(format!("FindMissingBlobs join error: {e}")))?
            .map_err(|e| *e)?;
            Ok(tonic::Response::new(FindMissingBlobsResponse { missing_blob_digests: missing }))
        })
    }
}

struct BatchUpdateBlobsSvc(LocalReapiStore);
impl UnaryService<BatchUpdateBlobsRequest> for BatchUpdateBlobsSvc {
    type Response = BatchUpdateBlobsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<BatchUpdateBlobsRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(2);
            let req = request.into_inner();
            check_digest_function(req.digest_function).map_err(|e| *e)?;
            let responses = tokio::task::spawn_blocking(move || {
                let mut out = Vec::with_capacity(req.requests.len());
                for item in req.requests {
                    let digest = item.digest.clone();
                    if item.compressor != COMPRESSOR_IDENTITY {
                        out.push(BatchUpdateBlobResult {
                            digest,
                            status: Some(RpcStatus {
                                code: Code::Unimplemented as i32,
                                message: "only IDENTITY compressor is supported".into(),
                            }),
                        });
                        continue;
                    }
                    let status = match digest.as_ref().ok_or_else(|| box_status(Status::invalid_argument("missing digest"))).and_then(parse_digest) {
                        Ok(bid) => {
                            let len = item.data.len() as u64;
                            if bid.size == 0 {
                                if bid == BlobId::from_bytes(&[]) && item.data.is_empty() {
                                    RpcStatus { code: Code::Ok as i32, message: String::new() }
                                } else {
                                    RpcStatus { code: Code::InvalidArgument as i32, message: "digest mismatch".into() }
                                }
                            } else {
                                match store.cas.put_verified(bid, &item.data) {
                                    Ok(()) => {
                                        store.record_bytes_in(len);
                                        RpcStatus { code: Code::Ok as i32, message: String::new() }
                                    }
                                    Err(e) => RpcStatus {
                                        code: Code::InvalidArgument as i32,
                                        message: format!("CAS put_verified failed: {e:?}"),
                                    },
                                }
                            }
                        }
                        Err(s) => RpcStatus { code: s.code() as i32, message: s.message().to_string() },
                    };
                    out.push(BatchUpdateBlobResult { digest, status: Some(status) });
                }
                out
            })
            .await
            .map_err(|e| Status::internal(format!("BatchUpdateBlobs join error: {e}")))?;
            Ok(tonic::Response::new(BatchUpdateBlobsResponse { responses }))
        })
    }
}

struct BatchReadBlobsSvc(LocalReapiStore);
impl UnaryService<BatchReadBlobsRequest> for BatchReadBlobsSvc {
    type Response = BatchReadBlobsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<BatchReadBlobsRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(3);
            let req = request.into_inner();
            check_digest_function(req.digest_function).map_err(|e| *e)?;
            let responses = tokio::task::spawn_blocking(move || {
                let mut out = Vec::with_capacity(req.digests.len());
                for d in req.digests {
                    let res = match parse_digest(&d) {
                        Ok(bid) => {
                            if bid.size == 0 {
                                if bid == BlobId::from_bytes(&[]) {
                                    BatchReadBlobResult {
                                        digest: Some(d),
                                        data: Vec::new(),
                                        status: Some(RpcStatus { code: Code::Ok as i32, message: String::new() }),
                                        compressor: COMPRESSOR_IDENTITY,
                                    }
                                } else {
                                    BatchReadBlobResult {
                                        digest: Some(d),
                                        data: Vec::new(),
                                        status: Some(RpcStatus { code: Code::InvalidArgument as i32, message: "bad empty digest".into() }),
                                        compressor: COMPRESSOR_IDENTITY,
                                    }
                                }
                            } else {
                                match store.cas.read_slice(bid, 0, bid.size as usize, &NoopFetcher) {
                                    Ok(data) => {
                                        store.record_bytes_out(data.len() as u64);
                                        BatchReadBlobResult {
                                            digest: Some(d),
                                            data,
                                            status: Some(RpcStatus { code: Code::Ok as i32, message: String::new() }),
                                            compressor: COMPRESSOR_IDENTITY,
                                        }
                                    }
                                    Err(_) => BatchReadBlobResult {
                                        digest: Some(d),
                                        data: Vec::new(),
                                        status: Some(RpcStatus { code: Code::NotFound as i32, message: "blob not found".into() }),
                                        compressor: COMPRESSOR_IDENTITY,
                                    },
                                }
                            }
                        }
                        Err(s) => BatchReadBlobResult {
                            digest: Some(d),
                            data: Vec::new(),
                            status: Some(RpcStatus { code: s.code() as i32, message: s.message().to_string() }),
                            compressor: COMPRESSOR_IDENTITY,
                        },
                    };
                    out.push(res);
                }
                out
            })
            .await
            .map_err(|e| Status::internal(format!("BatchReadBlobs join error: {e}")))?;
            Ok(tonic::Response::new(BatchReadBlobsResponse { responses }))
        })
    }
}

struct GetTreeSvc(LocalReapiStore);
impl ServerStreamingService<GetTreeRequest> for GetTreeSvc {
    type Response = GetTreeResponse;
    type ResponseStream = ReceiverStream<Result<GetTreeResponse, Status>>;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<GetTreeRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(4);
            let req = request.into_inner();
            check_digest_function(req.digest_function).map_err(|e| *e)?;
            let root = req
                .root_digest
                .as_ref()
                .ok_or_else(|| box_status(Status::invalid_argument("root_digest is required")))
                .and_then(parse_digest)
                .map_err(|e| *e)?;
            let page_cap = if req.page_size > 0 {
                (req.page_size as usize).min(GET_TREE_PAGE_SIZE)
            } else {
                GET_TREE_PAGE_SIZE
            };
            let (tx, rx) = mpsc::channel(4);
            tokio::task::spawn_blocking(move || {
                let mut visited = HashSet::new();
                let mut queue = VecDeque::new();
                queue.push_back(root);
                let mut batch = Vec::with_capacity(page_cap);
                while let Some(dir_id) = queue.pop_front() {
                    if !visited.insert(dir_id) {
                        continue;
                    }
                    if visited.len() > MAX_TREE_DIRS {
                        let _ = tx.blocking_send(Err(Status::resource_exhausted("directory tree exceeds safety limit")));
                        return;
                    }
                    let bytes = match store.cas.read_slice(dir_id, 0, dir_id.size as usize, &NoopFetcher) {
                        Ok(b) => b,
                        Err(_) => {
                            let _ = tx.blocking_send(Err(Status::not_found(format!("missing directory blob {dir_id}"))));
                            return;
                        }
                    };
                    let dir = match Directory::decode(bytes.as_slice()) {
                        Ok(d) => d,
                        Err(e) => {
                            let _ = tx.blocking_send(Err(Status::data_loss(format!("corrupt Directory proto: {e}"))));
                            return;
                        }
                    };
                    for child in &dir.directories {
                        if let Some(cd) = child.digest.as_ref()
                            && let Ok(cid) = parse_digest(cd)
                        {
                            queue.push_back(cid);
                        }
                    }
                    batch.push(dir);
                    if batch.len() >= page_cap {
                        let page = std::mem::take(&mut batch);
                        if tx.blocking_send(Ok(GetTreeResponse { directories: page, next_page_token: String::new() })).is_err() {
                            return;
                        }
                    }
                }
                if !batch.is_empty() {
                    let _ = tx.blocking_send(Ok(GetTreeResponse { directories: batch, next_page_token: String::new() }));
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        })
    }
}

impl NamedService for LocalCasService {
    const NAME: &'static str = "build.bazel.remote.execution.v2.ContentAddressableStorage";
}

impl tonic::codegen::Service<Request<BoxBody>> for LocalCasService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = self.store.clone();
        match req.uri().path() {
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs" => {
                Box::pin(async move { Ok(grpc_unary().unary(FindMissingBlobsSvc(store), req).await) })
            }
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs" => {
                Box::pin(async move { Ok(grpc_unary().unary(BatchUpdateBlobsSvc(store), req).await) })
            }
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs" => {
                Box::pin(async move { Ok(grpc_unary().unary(BatchReadBlobsSvc(store), req).await) })
            }
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree" => {
                Box::pin(async move { Ok(grpc_unary().server_streaming(GetTreeSvc(store), req).await) })
            }
            _ => Box::pin(async move { Ok(Status::unimplemented("unknown CAS method").into_http()) }),
        }
    }
}

// ============================================================================
// Service 3: build.bazel.remote.execution.v2.ActionCache
// ============================================================================

#[derive(Clone)]
pub struct LocalActionCacheService {
    store: LocalReapiStore,
}

struct GetActionResultSvc(LocalReapiStore);
impl UnaryService<GetActionResultRequest> for GetActionResultSvc {
    type Response = Bytes;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<GetActionResultRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(5);
            let req = request.into_inner();
            check_digest_function(req.digest_function).map_err(|e| *e)?;
            let action_id = req
                .action_digest
                .as_ref()
                .ok_or_else(|| box_status(Status::invalid_argument("action_digest is required")))
                .and_then(parse_digest)
                .map_err(|e| *e)?;
            let raw = tokio::task::spawn_blocking(move || store.get_action_result(&req.instance_name, action_id))
                .await
                .map_err(|e| Status::internal(format!("GetActionResult join error: {e}")))?
                .map_err(|e| *e)?;
            Ok(tonic::Response::new(raw))
        })
    }
}

struct UpdateActionResultSvc(LocalReapiStore);
impl UnaryService<Bytes> for UpdateActionResultSvc {
    type Response = Bytes;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<Bytes>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(6);
            let wire = request.into_inner();
            let (instance_name, digest, raw_result, df) = parse_update_action_result_wire(&wire).map_err(|e| *e)?;
            check_digest_function(df).map_err(|e| *e)?;
            let action_id = parse_digest(&digest).map_err(|e| *e)?;
            let ret = raw_result.clone();
            tokio::task::spawn_blocking(move || store.put_action_result(&instance_name, action_id, &raw_result))
                .await
                .map_err(|e| Status::internal(format!("UpdateActionResult join error: {e}")))?
                .map_err(|e| *e)?;
            Ok(tonic::Response::new(ret))
        })
    }
}

impl NamedService for LocalActionCacheService {
    const NAME: &'static str = "build.bazel.remote.execution.v2.ActionCache";
}

impl tonic::codegen::Service<Request<BoxBody>> for LocalActionCacheService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = self.store.clone();
        match req.uri().path() {
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult" => Box::pin(async move {
                let mut srv = Grpc::new(ProstReqRawRespCodec::<GetActionResultRequest>::default())
                    .max_decoding_message_size(GRPC_MESSAGE_LIMIT)
                    .max_encoding_message_size(GRPC_MESSAGE_LIMIT);
                Ok(srv.unary(GetActionResultSvc(store), req).await)
            }),
            "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult" => Box::pin(async move {
                let mut srv = Grpc::new(RawBytesCodec)
                    .max_decoding_message_size(GRPC_MESSAGE_LIMIT)
                    .max_encoding_message_size(GRPC_MESSAGE_LIMIT);
                Ok(srv.unary(UpdateActionResultSvc(store), req).await)
            }),
            _ => Box::pin(async move { Ok(Status::unimplemented("unknown ActionCache method").into_http()) }),
        }
    }
}

// ============================================================================
// Service 4: google.bytestream.ByteStream
// ============================================================================

#[derive(Clone)]
pub struct LocalByteStreamService {
    store: LocalReapiStore,
}

struct ByteStreamReadSvc(LocalReapiStore);
impl ServerStreamingService<ByteStreamReadRequest> for ByteStreamReadSvc {
    type Response = ByteStreamReadResponse;
    type ResponseStream = ReceiverStream<Result<ByteStreamReadResponse, Status>>;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<ByteStreamReadRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(7);
            let req = request.into_inner();
            let blob = parse_bytestream_read_resource(&req.resource_name).map_err(|e| *e)?;
            if req.read_offset < 0 || (req.read_offset as u64) > blob.size {
                return Err(Status::out_of_range("read_offset out of range"));
            }
            if req.read_limit < 0 {
                return Err(Status::invalid_argument("read_limit must be >= 0"));
            }
            if blob.size == 0 {
                if blob != BlobId::from_bytes(&[]) {
                    return Err(Status::invalid_argument("invalid empty blob digest"));
                }
                let (tx, rx) = mpsc::channel(1);
                let _ = tx.send(Ok(ByteStreamReadResponse { data: Vec::new() })).await;
                return Ok(tonic::Response::new(ReceiverStream::new(rx)));
            }
            let store_check = store.clone();
            let exists = tokio::task::spawn_blocking(move || store_check.has_blob(blob))
                .await
                .map_err(|e| Status::internal(format!("ByteStream.Read check failed: {e}")))?;
            if !exists {
                return Err(Status::not_found(format!("blob {blob} not found in local CAS")));
            }
            let (tx, rx) = mpsc::channel(8);
            tokio::task::spawn_blocking(move || {
                let mut offset = req.read_offset as u64;
                let end = if req.read_limit == 0 {
                    blob.size
                } else {
                    offset.saturating_add(req.read_limit as u64).min(blob.size)
                };
                if offset >= end {
                    let _ = tx.blocking_send(Ok(ByteStreamReadResponse { data: Vec::new() }));
                    return;
                }
                while offset < end {
                    let to_read = ((end - offset) as usize).min(BYTESTREAM_CHUNK_BYTES);
                    match store.cas.read_slice(blob, offset, to_read, &NoopFetcher) {
                        Ok(chunk) if !chunk.is_empty() => {
                            let n = chunk.len() as u64;
                            offset += n;
                            store.record_bytes_out(n);
                            if tx.blocking_send(Ok(ByteStreamReadResponse { data: chunk })).is_err() {
                                return;
                            }
                        }
                        Ok(_) => {
                            let _ = tx.blocking_send(Err(Status::data_loss("unexpected EOF reading CAS blob")));
                            return;
                        }
                        Err(_) => {
                            let _ = tx.blocking_send(Err(Status::not_found("blob evicted during ByteStream.Read")));
                            return;
                        }
                    }
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        })
    }
}

struct ByteStreamWriteSvc(LocalReapiStore);
impl ClientStreamingService<ByteStreamWriteRequest> for ByteStreamWriteSvc {
    type Response = ByteStreamWriteResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<tonic::Streaming<ByteStreamWriteRequest>>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(8);
            let mut stream = request.into_inner();
            let mut target: Option<BlobId> = None;
            let mut offset: u64 = 0;
            let mut finished = false;
            let mut mem_buf: Vec<u8> = Vec::new();
            let mut disk_tmp: Option<(PathBuf, fs::File)> = None;
            let mut hasher = Sha256::new();

            // RAII cleanup if stream aborts early before temp file is handed to CasStore.
            struct UploadCleanup(Option<PathBuf>);
            impl Drop for UploadCleanup {
                fn drop(&mut self) {
                    if let Some(p) = self.0.take() {
                        let _ = fs::remove_file(p);
                    }
                }
            }
            let mut cleanup = UploadCleanup(None);

            while let Some(msg) = stream.next().await {
                let req = msg?;
                if finished {
                    return Err(Status::invalid_argument("received WriteRequest after finish_write=true"));
                }
                let expected = match target {
                    Some(b) => {
                        if !req.resource_name.is_empty() {
                            let parsed = parse_bytestream_write_resource(&req.resource_name).map_err(|e| *e)?;
                            if parsed != b {
                                return Err(Status::invalid_argument("resource_name changed mid-stream"));
                            }
                        }
                        b
                    }
                    None => {
                        let b = parse_bytestream_write_resource(&req.resource_name).map_err(|e| *e)?;
                        if b.size > STREAM_TO_DISK_THRESHOLD {
                            let (p, f) = store.create_upload_tmp().map_err(|e| *e)?;
                            cleanup.0 = Some(p.clone());
                            disk_tmp = Some((p, f));
                        } else {
                            mem_buf.reserve(b.size as usize);
                        }
                        target = Some(b);
                        b
                    }
                };
                if req.write_offset < 0 || (req.write_offset as u64) != offset {
                    return Err(Status::invalid_argument(format!(
                        "non-contiguous write_offset {} (expected {offset})",
                        req.write_offset
                    )));
                }
                let chunk_len = req.data.len() as u64;
                let next_offset = offset
                    .checked_add(chunk_len)
                    .ok_or_else(|| Status::invalid_argument("write_offset overflow"))?;
                if next_offset > expected.size {
                    return Err(Status::invalid_argument("uploaded data exceeds declared digest size"));
                }
                if !req.data.is_empty() {
                    hasher.update(&req.data);
                    if let Some((_, ref mut f)) = disk_tmp {
                        f.write_all(&req.data)
                            .map_err(|e| Status::internal(format!("write upload tmp: {e}")))?;
                    } else {
                        mem_buf.extend_from_slice(&req.data);
                    }
                }
                offset = next_offset;
                if req.finish_write {
                    finished = true;
                }
            }

            let expected = target.ok_or_else(|| Status::invalid_argument("empty ByteStream.Write stream"))?;
            if !finished {
                return Err(Status::invalid_argument("ByteStream.Write ended without finish_write=true"));
            }
            if offset != expected.size {
                return Err(Status::invalid_argument(format!(
                    "committed size {offset} does not match declared digest size {}",
                    expected.size
                )));
            }
            let actual_sha: [u8; 32] = hasher.finalize().into();
            if actual_sha != expected.sha256 {
                return Err(Status::invalid_argument("SHA-256 digest mismatch on ByteStream.Write"));
            }

            if expected.size > 0 {
                if let Some((tmp_path, file)) = disk_tmp.take() {
                    drop(file);
                    let store_pub = store.clone();
                    let path_for_read = tmp_path.clone();
                    let pub_res = tokio::task::spawn_blocking(move || -> RpcResult<()> {
                        let mut rf = fs::File::open(&path_for_read)
                            .map_err(|e| box_status(Status::internal(format!("reopen upload tmp: {e}"))))?;
                        let published = store_pub
                            .cas
                            .put_reader(&mut rf)
                            .map_err(|e| box_status(Status::internal(format!("CAS put_reader: {e:?}"))))?;
                        if published != expected {
                            return Err(box_status(Status::invalid_argument("digest mismatch during CAS publish")));
                        }
                        store_pub.record_bytes_in(expected.size);
                        Ok(())
                    })
                    .await
                    .map_err(|e| Status::internal(format!("ByteStream.Write join error: {e}")))?;
                    let _ = fs::remove_file(&tmp_path);
                    cleanup.0 = None;
                    pub_res.map_err(|e| *e)?;
                } else {
                    let store_pub = store.clone();
                    tokio::task::spawn_blocking(move || -> RpcResult<()> {
                        store_pub
                            .cas
                            .put_verified(expected, &mem_buf)
                            .map_err(|e| box_status(Status::invalid_argument(format!("CAS put_verified: {e:?}"))))?;
                        store_pub.record_bytes_in(expected.size);
                        Ok(())
                    })
                    .await
                    .map_err(|e| Status::internal(format!("ByteStream.Write join error: {e}")))?
                    .map_err(|e| *e)?;
                }
            }

            Ok(tonic::Response::new(ByteStreamWriteResponse {
                committed_size: expected.size as i64,
            }))
        })
    }
}

struct QueryWriteStatusSvc(LocalReapiStore);
impl UnaryService<QueryWriteStatusRequest> for QueryWriteStatusSvc {
    type Response = QueryWriteStatusResponse;
    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<QueryWriteStatusRequest>) -> Self::Future {
        let store = self.0.clone();
        Box::pin(async move {
            store.record_rpc(9);
            let req = request.into_inner();
            let blob = parse_bytestream_write_resource(&req.resource_name).map_err(|e| *e)?;
            let exists = tokio::task::spawn_blocking(move || store.has_blob(blob))
                .await
                .map_err(|e| Status::internal(format!("QueryWriteStatus join error: {e}")))?;
            if exists {
                Ok(tonic::Response::new(QueryWriteStatusResponse {
                    committed_size: blob.size as i64,
                    complete: true,
                }))
            } else {
                Err(Status::not_found("upload not started"))
            }
        })
    }
}

impl NamedService for LocalByteStreamService {
    const NAME: &'static str = "google.bytestream.ByteStream";
}

impl tonic::codegen::Service<Request<BoxBody>> for LocalByteStreamService {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = self.store.clone();
        match req.uri().path() {
            "/google.bytestream.ByteStream/Read" => {
                Box::pin(async move { Ok(grpc_unary().server_streaming(ByteStreamReadSvc(store), req).await) })
            }
            "/google.bytestream.ByteStream/Write" => {
                Box::pin(async move { Ok(grpc_unary().client_streaming(ByteStreamWriteSvc(store), req).await) })
            }
            "/google.bytestream.ByteStream/QueryWriteStatus" => {
                Box::pin(async move { Ok(grpc_unary().unary(QueryWriteStatusSvc(store), req).await) })
            }
            _ => Box::pin(async move { Ok(Status::unimplemented("unknown ByteStream method").into_http()) }),
        }
    }
}

fn grpc_unary<Out, In>() -> Grpc<ProstCodec<Out, In>>
where
    Out: Message + 'static,
    In: Message + Default + 'static,
{
    Grpc::new(ProstCodec::default())
        .max_decoding_message_size(GRPC_MESSAGE_LIMIT)
        .max_encoding_message_size(GRPC_MESSAGE_LIMIT)
}

/// Bundle of all 4 optional local REAPI v2 gRPC services attached to the host proxy when enabled.
pub struct LocalReapiServices {
    pub capabilities: LocalCapabilitiesService,
    pub cas: LocalCasService,
    pub action_cache: LocalActionCacheService,
    pub bytestream: LocalByteStreamService,
}

impl LocalReapiServices {
    pub fn new(
        cas_root: &Path,
        cas: Arc<CasStore>,
        metrics: Option<Arc<ProxyMetrics>>,
    ) -> std::io::Result<Self> {
        let store = LocalReapiStore::new(cas_root, cas, metrics)?;
        Ok(Self {
            capabilities: LocalCapabilitiesService { store: store.clone() },
            cas: LocalCasService { store: store.clone() },
            action_cache: LocalActionCacheService { store: store.clone() },
            bytestream: LocalByteStreamService { store },
        })
    }
}

/// Standalone local REAPI v2 server handle for integration tests and isolated probes.
pub struct LocalReapiServer {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    rt: Option<tokio::runtime::Runtime>,
}

impl LocalReapiServer {
    pub fn start(cas_root: &Path, cas: Arc<CasStore>) -> std::io::Result<Self> {
        let svcs = LocalReapiServices::new(cas_root, cas, None)?;
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
        let (addr, shutdown_tx) = rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let (tx, rx) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let _ = Server::builder()
                    .tcp_nodelay(true)
                    .add_service(svcs.capabilities)
                    .add_service(svcs.cas)
                    .add_service(svcs.action_cache)
                    .add_service(svcs.bytestream)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                        let _ = rx.await;
                    })
                    .await;
            });
            Ok::<_, std::io::Error>((addr, tx))
        })?;
        Ok(Self { addr, shutdown_tx: Some(shutdown_tx), rt: Some(rt) })
    }

    pub fn addr(&self) -> SocketAddr { self.addr }
}

impl Drop for LocalReapiServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() { let _ = tx.send(()); }
        if let Some(rt) = self.rt.take() { rt.shutdown_timeout(Duration::from_secs(2)); }
    }
}
