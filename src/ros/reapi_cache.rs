//! Minimal in-process REv2 Remote Cache (Capabilities + ActionCache + CAS + ByteStream)
//! sharing its blob map with `devfs::tcb::cas::Fetcher` for end-to-end Bazel ROS verification.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::{self as stream, Stream, StreamExt};
use tonic::body::BoxBody;
use tonic::codec::ProstCodec;
use tonic::codegen::http::{Request, Response};
use tonic::server::{ClientStreamingService, Grpc, NamedService, ServerStreamingService, UnaryService};
use tonic::transport::Server;
use tonic::{Status, Streaming};

use crate::ros::{parse_re_digest, ReDigest, RpcStatus};
use crate::tcb::cas::{BlobId, Fetcher};
use crate::tcb::core::FsError;

// ---- Shared In-Memory REv2 Blob + Action Store (also implements devfs Fetcher) ----

#[derive(Default)]
pub struct ReapiStore {
    blobs: Mutex<HashMap<BlobId, Vec<u8>>>,
    actions: Mutex<HashMap<String, Vec<u8>>>,
    fetcher_reads: AtomicUsize,
    bytestream_reads: AtomicUsize,
}

impl ReapiStore {
    pub fn fetcher_reads(&self) -> usize {
        self.fetcher_reads.load(Ordering::SeqCst)
    }
    pub fn bytestream_reads(&self) -> usize {
        self.bytestream_reads.load(Ordering::SeqCst)
    }
    pub fn blob_count(&self) -> usize {
        self.blobs.lock().unwrap().len()
    }
    pub fn put_blob(&self, data: Vec<u8>) -> BlobId {
        let id = BlobId::from_bytes(&data);
        self.blobs.lock().unwrap().insert(id, data);
        id
    }
}

impl Fetcher for ReapiStore {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError> {
        self.fetcher_reads.fetch_add(1, Ordering::SeqCst);
        self.blobs
            .lock()
            .unwrap()
            .get(&blob)
            .cloned()
            .ok_or(FsError::NotFound)
    }
}

// ---- Minimal REv2 & ByteStream Wire Messages ----

#[derive(Clone, PartialEq, Message)]
struct SemVer {
    #[prost(int32, tag = "1")]
    major: i32,
    #[prost(int32, tag = "2")]
    minor: i32,
    #[prost(int32, tag = "3")]
    patch: i32,
}

#[derive(Clone, PartialEq, Message)]
struct ActionCacheUpdateCaps {
    #[prost(bool, tag = "1")]
    update_enabled: bool,
}

#[derive(Clone, PartialEq, Message)]
struct CacheCaps {
    #[prost(int32, repeated, tag = "1")]
    digest_functions: Vec<i32>,
    #[prost(message, optional, tag = "2")]
    action_cache_update_capabilities: Option<ActionCacheUpdateCaps>,
    #[prost(int64, tag = "4")]
    max_batch_total_size_bytes: i64,
    #[prost(int32, tag = "5")]
    symlink_absolute_path_strategy: i32,
}

#[derive(Clone, PartialEq, Message)]
struct GetCapsReq {
    #[prost(string, tag = "1")]
    instance_name: String,
}

#[derive(Clone, PartialEq, Message)]
struct ServerCaps {
    #[prost(message, optional, tag = "1")]
    cache_capabilities: Option<CacheCaps>,
    #[prost(message, optional, tag = "4")]
    low_api_version: Option<SemVer>,
    #[prost(message, optional, tag = "5")]
    high_api_version: Option<SemVer>,
}

#[derive(Clone, PartialEq, Message)]
struct GetActionResultReq {
    #[prost(string, tag = "1")]
    instance_name: String,
    #[prost(message, optional, tag = "2")]
    action_digest: Option<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct UpdateActionResultReq {
    #[prost(string, tag = "1")]
    instance_name: String,
    #[prost(message, optional, tag = "2")]
    action_digest: Option<ReDigest>,
    #[prost(bytes = "vec", tag = "3")]
    action_result_raw: Vec<u8>,
}

/// Raw passthrough prost message so ActionResult preserves 100% of Bazel fields verbatim.
#[derive(Clone, PartialEq, Default)]
struct RawProto(Vec<u8>);

impl Message for RawProto {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut) {
        buf.put_slice(&self.0);
    }
    fn merge_field(
        &mut self,
        _tag: u32,
        _wire_type: prost::encoding::WireType,
        _buf: &mut impl prost::bytes::Buf,
        _ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        Ok(())
    }
    fn encoded_len(&self) -> usize {
        self.0.len()
    }
    fn clear(&mut self) {
        self.0.clear();
    }
}

impl std::fmt::Debug for RawProto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RawProto({} bytes)", self.0.len())
    }
}

#[derive(Clone, PartialEq, Message)]
struct FindMissingReq {
    #[prost(string, tag = "1")]
    instance_name: String,
    #[prost(message, repeated, tag = "2")]
    blob_digests: Vec<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct FindMissingResp {
    #[prost(message, repeated, tag = "2")]
    missing_blob_digests: Vec<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchUpdateEntry {
    #[prost(message, optional, tag = "1")]
    digest: Option<ReDigest>,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchUpdateReq {
    #[prost(string, tag = "1")]
    instance_name: String,
    #[prost(message, repeated, tag = "2")]
    requests: Vec<BatchUpdateEntry>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchUpdateRespEntry {
    #[prost(message, optional, tag = "1")]
    digest: Option<ReDigest>,
    #[prost(message, optional, tag = "2")]
    status: Option<RpcStatus>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchUpdateResp {
    #[prost(message, repeated, tag = "1")]
    responses: Vec<BatchUpdateRespEntry>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchReadReq {
    #[prost(string, tag = "1")]
    instance_name: String,
    #[prost(message, repeated, tag = "2")]
    digests: Vec<ReDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchReadRespEntry {
    #[prost(message, optional, tag = "1")]
    digest: Option<ReDigest>,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
    #[prost(message, optional, tag = "3")]
    status: Option<RpcStatus>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchReadResp {
    #[prost(message, repeated, tag = "1")]
    responses: Vec<BatchReadRespEntry>,
}

#[derive(Clone, PartialEq, Message)]
struct BsReadReq {
    #[prost(string, tag = "1")]
    resource_name: String,
    #[prost(int64, tag = "2")]
    read_offset: i64,
    #[prost(int64, tag = "3")]
    read_limit: i64,
}

#[derive(Clone, PartialEq, Message)]
struct BsReadResp {
    #[prost(bytes = "vec", tag = "10")]
    data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct BsWriteReq {
    #[prost(string, tag = "1")]
    resource_name: String,
    #[prost(int64, tag = "2")]
    write_offset: i64,
    #[prost(bool, tag = "3")]
    finish_write: bool,
    #[prost(bytes = "vec", tag = "10")]
    data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct BsWriteResp {
    #[prost(int64, tag = "1")]
    committed_size: i64,
}

// ---- Tonic Services ----

#[derive(Clone)]
struct CapsSvc;
impl NamedService for CapsSvc {
    const NAME: &'static str = "build.bazel.remote.execution.v2.Capabilities";
}
impl tonic::codegen::Service<Request<BoxBody>> for CapsSvc {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        struct H;
        impl UnaryService<GetCapsReq> for H {
            type Response = ServerCaps;
            type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<ServerCaps>, Status>> + Send>>;
            fn call(&mut self, _: tonic::Request<GetCapsReq>) -> Self::Future {
                Box::pin(async {
                    Ok(tonic::Response::new(ServerCaps {
                        cache_capabilities: Some(CacheCaps {
                            digest_functions: vec![1], // SHA256
                            action_cache_update_capabilities: Some(ActionCacheUpdateCaps { update_enabled: true }),
                            max_batch_total_size_bytes: 4 * 1024 * 1024,
                            symlink_absolute_path_strategy: 2, // ALLOWED
                        }),
                        low_api_version: Some(SemVer { major: 2, minor: 0, patch: 0 }),
                        high_api_version: Some(SemVer { major: 2, minor: 3, patch: 0 }),
                    }))
                })
            }
        }
        Box::pin(async move {
            let mut g = Grpc::new(ProstCodec::default());
            Ok(g.unary(H, req).await)
        })
    }
}

#[derive(Clone)]
struct AcSvc(Arc<ReapiStore>);
impl NamedService for AcSvc {
    const NAME: &'static str = "build.bazel.remote.execution.v2.ActionCache";
}
impl tonic::codegen::Service<Request<BoxBody>> for AcSvc {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = Arc::clone(&self.0);
        match req.uri().path() {
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult" => {
                struct H(Arc<ReapiStore>);
                impl UnaryService<GetActionResultReq> for H {
                    type Response = RawProto;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<RawProto>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<GetActionResultReq>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let d = r.into_inner().action_digest.ok_or_else(|| Status::invalid_argument("missing digest"))?;
                            let key = format!("{}:{}", d.hash, d.size_bytes);
                            match s.actions.lock().unwrap().get(&key).cloned() {
                                Some(raw) => Ok(tonic::Response::new(RawProto(raw))),
                                None => Err(Status::not_found("action cache miss")),
                            }
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(H(store), req).await) })
            }
            "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult" => {
                struct H(Arc<ReapiStore>);
                impl UnaryService<UpdateActionResultReq> for H {
                    type Response = RawProto;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<RawProto>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<UpdateActionResultReq>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let inner = r.into_inner();
                            let d = inner.action_digest.ok_or_else(|| Status::invalid_argument("missing digest"))?;
                            let key = format!("{}:{}", d.hash, d.size_bytes);
                            s.actions.lock().unwrap().insert(key, inner.action_result_raw.clone());
                            Ok(tonic::Response::new(RawProto(inner.action_result_raw)))
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(H(store), req).await) })
            }
            _ => Box::pin(async { Ok(Status::unimplemented("unknown ActionCache method").into_http()) }),
        }
    }
}

#[derive(Clone)]
struct CasSvc(Arc<ReapiStore>);
impl NamedService for CasSvc {
    const NAME: &'static str = "build.bazel.remote.execution.v2.ContentAddressableStorage";
}
impl tonic::codegen::Service<Request<BoxBody>> for CasSvc {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = Arc::clone(&self.0);
        match req.uri().path() {
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs" => {
                struct H(Arc<ReapiStore>);
                impl UnaryService<FindMissingReq> for H {
                    type Response = FindMissingResp;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<FindMissingResp>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<FindMissingReq>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let map = s.blobs.lock().unwrap();
                            let mut missing = Vec::new();
                            for d in r.into_inner().blob_digests {
                                let present = parse_re_digest(&d).ok().map(|b| map.contains_key(&b)).unwrap_or(false);
                                if !present { missing.push(d); }
                            }
                            Ok(tonic::Response::new(FindMissingResp { missing_blob_digests: missing }))
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(H(store), req).await) })
            }
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs" => {
                struct H(Arc<ReapiStore>);
                impl UnaryService<BatchUpdateReq> for H {
                    type Response = BatchUpdateResp;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<BatchUpdateResp>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<BatchUpdateReq>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let mut map = s.blobs.lock().unwrap();
                            let mut responses = Vec::new();
                            for entry in r.into_inner().requests {
                                let id = BlobId::from_bytes(&entry.data);
                                map.insert(id, entry.data);
                                responses.push(BatchUpdateRespEntry {
                                    digest: entry.digest,
                                    status: Some(RpcStatus { code: 0, message: String::new(), details: vec![] }),
                                });
                            }
                            Ok(tonic::Response::new(BatchUpdateResp { responses }))
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(H(store), req).await) })
            }
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs" => {
                struct H(Arc<ReapiStore>);
                impl UnaryService<BatchReadReq> for H {
                    type Response = BatchReadResp;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<BatchReadResp>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<BatchReadReq>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let map = s.blobs.lock().unwrap();
                            let mut responses = Vec::new();
                            for d in r.into_inner().digests {
                                let found = parse_re_digest(&d).ok().and_then(|b| map.get(&b).cloned());
                                match found {
                                    Some(data) => {
                                        s.bytestream_reads.fetch_add(1, Ordering::SeqCst);
                                        responses.push(BatchReadRespEntry {
                                            digest: Some(d),
                                            data,
                                            status: Some(RpcStatus { code: 0, message: String::new(), details: vec![] }),
                                        });
                                    }
                                    None => responses.push(BatchReadRespEntry {
                                        digest: Some(d),
                                        data: Vec::new(),
                                        status: Some(RpcStatus { code: 5, message: "not found".into(), details: vec![] }),
                                    }),
                                }
                            }
                            Ok(tonic::Response::new(BatchReadResp { responses }))
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).unary(H(store), req).await) })
            }
            _ => Box::pin(async { Ok(Status::unimplemented("unknown CAS method").into_http()) }),
        }
    }
}

#[derive(Clone)]
struct BsSvc(Arc<ReapiStore>);
impl NamedService for BsSvc {
    const NAME: &'static str = "google.bytestream.ByteStream";
}
impl tonic::codegen::Service<Request<BoxBody>> for BsSvc {
    type Response = Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let store = Arc::clone(&self.0);
        match req.uri().path() {
            "/google.bytestream.ByteStream/Read" => {
                struct H(Arc<ReapiStore>);
                impl ServerStreamingService<BsReadReq> for H {
                    type Response = BsReadResp;
                    type ResponseStream = Pin<Box<dyn Stream<Item = Result<BsReadResp, Status>> + Send>>;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<BsReadReq>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let inner = r.into_inner();
                            let blob = parse_bs_blob_id(&inner.resource_name)
                                .ok_or_else(|| Status::invalid_argument("bad resource_name"))?;
                            let data = s.blobs.lock().unwrap().get(&blob).cloned()
                                .ok_or_else(|| Status::not_found("blob missing"))?;
                            s.bytestream_reads.fetch_add(1, Ordering::SeqCst);
                            let off = (inner.read_offset.max(0) as usize).min(data.len());
                            let slice = if inner.read_limit > 0 {
                                &data[off..(off + inner.read_limit as usize).min(data.len())]
                            } else {
                                &data[off..]
                            };
                            let chunks: Vec<_> = if slice.is_empty() {
                                vec![Ok(BsReadResp { data: Vec::new() })]
                            } else {
                                slice.chunks(65536).map(|c| Ok(BsReadResp { data: c.to_vec() })).collect()
                            };
                            let st: Self::ResponseStream = Box::pin(stream::iter(chunks));
                            Ok(tonic::Response::new(st))
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).server_streaming(H(store), req).await) })
            }
            "/google.bytestream.ByteStream/Write" => {
                struct H(Arc<ReapiStore>);
                impl ClientStreamingService<BsWriteReq> for H {
                    type Response = BsWriteResp;
                    type Future = Pin<Box<dyn Future<Output = Result<tonic::Response<BsWriteResp>, Status>> + Send>>;
                    fn call(&mut self, r: tonic::Request<Streaming<BsWriteReq>>) -> Self::Future {
                        let s = Arc::clone(&self.0);
                        Box::pin(async move {
                            let mut st = r.into_inner();
                            let mut buf = Vec::new();
                            while let Some(chunk) = st.next().await {
                                let msg = chunk?;
                                buf.extend_from_slice(&msg.data);
                            }
                            let committed = buf.len() as i64;
                            s.put_blob(buf);
                            Ok(tonic::Response::new(BsWriteResp { committed_size: committed }))
                        })
                    }
                }
                Box::pin(async move { Ok(Grpc::new(ProstCodec::default()).client_streaming(H(store), req).await) })
            }
            _ => Box::pin(async { Ok(Status::unimplemented("unknown ByteStream method").into_http()) }),
        }
    }
}

fn parse_bs_blob_id(resource: &str) -> Option<BlobId> {
    let parts: Vec<&str> = resource.split('/').collect();
    let idx = parts.iter().position(|&p| p == "blobs")?;
    let hash = parts.get(idx + 1)?.to_string();
    let size_bytes: i64 = parts.get(idx + 2)?.parse().ok()?;
    parse_re_digest(&ReDigest { hash, size_bytes }).ok()
}

pub struct ReapiCacheServer {
    addr: SocketAddr,
    store: Arc<ReapiStore>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    rt: Option<tokio::runtime::Runtime>,
}

impl ReapiCacheServer {
    pub fn start(store: Arc<ReapiStore>) -> std::io::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let s = Arc::clone(&store);
        let (addr, shutdown_tx) = rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming = TcpListenerStream::new(listener);
            let (tx, rx) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(CapsSvc)
                    .add_service(AcSvc(Arc::clone(&s)))
                    .add_service(CasSvc(Arc::clone(&s)))
                    .add_service(BsSvc(s))
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = rx.await;
                    })
                    .await;
            });
            Ok::<_, std::io::Error>((addr, tx))
        })?;
        Ok(Self {
            addr,
            store,
            shutdown_tx: Some(shutdown_tx),
            rt: Some(rt),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn store(&self) -> &Arc<ReapiStore> {
        &self.store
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

impl Drop for ReapiCacheServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(rt) = self.rt.take() {
            rt.shutdown_timeout(std::time::Duration::from_secs(2));
        }
    }
}
