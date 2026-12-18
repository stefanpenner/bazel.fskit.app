//! Real REv2 `google.bytestream.ByteStream/Read` gRPC client implementing `devfs::tcb::cas::Fetcher`.
//! Completely OUTSIDE the TCB — every fetched blob is still verified by `CasStore::put_verified`.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::runtime::Runtime;
use tokio_stream::StreamExt;
use tonic::client::Grpc;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::{MetadataKey, MetadataValue};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use crate::metrics::ExtensionMetrics;
use crate::tcb::cas::{BlobId, Fetcher};
use crate::tcb::core::FsError;

#[derive(Clone, PartialEq, Message)]
struct ByteStreamReadRequest {
    #[prost(string, tag = "1")]
    resource_name: String,
    #[prost(int64, tag = "2")]
    read_offset: i64,
    #[prost(int64, tag = "3")]
    read_limit: i64,
}

#[derive(Clone, PartialEq, Message)]
struct ByteStreamReadResponse {
    /// RFC / google.bytestream.ReadResponse: `bytes data = 10;`
    #[prost(bytes = "vec", tag = "10")]
    data: Vec<u8>,
}

#[derive(Clone, Default)]
pub struct RemoteCasConfig {
    pub endpoint: Option<String>,
    pub instance_name: String,
    pub headers: Vec<(String, String)>,
    pub tls_ca_path: Option<PathBuf>,
    pub tls_client_cert: Option<PathBuf>,
    pub tls_client_key: Option<PathBuf>,
}

struct ConnState {
    config: RemoteCasConfig,
    channel: Option<Channel>,
}

pub struct RemoteCasFetcher {
    rt: Runtime,
    state: Mutex<ConnState>,
    fetches: AtomicU64,
    bytes_fetched: AtomicU64,
    errors: AtomicU64,
    metrics: Mutex<Option<Arc<ExtensionMetrics>>>,
}

struct ConnectedEndpoint {
    channel: Channel,
    instance: String,
    headers: Vec<(String, String)>,
}

impl RemoteCasFetcher {
    pub fn new(config: RemoteCasConfig) -> std::io::Result<Arc<Self>> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()?;
        Ok(Arc::new(Self {
            rt,
            state: Mutex::new(ConnState {
                config,
                channel: None,
            }),
            fetches: AtomicU64::new(0),
            bytes_fetched: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            metrics: Mutex::new(None),
        }))
    }

    pub fn set_metrics(&self, m: Arc<ExtensionMetrics>) {
        *self.metrics.lock().unwrap() = Some(m);
    }

    /// Updates endpoint/instance_name from Bazel `StartBuildArgs` if not overridden by CLI.
    pub fn apply_start_build_args(&self, remote_cache: &str, instance_name: &str) {
        let mut st = self.state.lock().unwrap();
        if st.config.endpoint.is_none() && !remote_cache.is_empty() {
            st.config.endpoint = Some(remote_cache.to_string());
            st.channel = None;
        }
        if st.config.instance_name.is_empty() && !instance_name.is_empty() {
            st.config.instance_name = instance_name.to_string();
        }
    }

    pub fn fetches(&self) -> u64 {
        self.fetches.load(Ordering::SeqCst)
    }

    pub fn bytes_fetched(&self) -> u64 {
        self.bytes_fetched.load(Ordering::SeqCst)
    }

    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::SeqCst)
    }

    fn get_or_connect(&self) -> Result<ConnectedEndpoint, FsError> {
        let mut st = self.state.lock().unwrap();
        let instance = st.config.instance_name.clone();
        let headers = st.config.headers.clone();
        if let Some(channel) = st.channel.clone() {
            return Ok(ConnectedEndpoint { channel, instance, headers });
        }
        let raw_uri = st
            .config
            .endpoint
            .clone()
            .ok_or_else(|| FsError::Io("no remote cache endpoint configured".into()))?;
        let (http_uri, use_tls) = normalize_grpc_uri(&raw_uri);
        let cfg = st.config.clone();

        let ch = self.rt.block_on(async move {
            let mut ep = Endpoint::from_shared(http_uri)
                .map_err(|e| FsError::Io(format!("invalid remote URI: {e}")))?
                .connect_timeout(Duration::from_secs(15))
                .timeout(Duration::from_secs(120))
                .tcp_nodelay(true);

            if use_tls {
                let mut tls = ClientTlsConfig::new().with_enabled_roots();
                if let Some(ca_path) = &cfg.tls_ca_path {
                    let pem = fs::read(ca_path)
                        .map_err(|e| FsError::Io(format!("read tls_ca {ca_path:?}: {e}")))?;
                    tls = tls.ca_certificate(Certificate::from_pem(pem));
                }
                if let (Some(cert_p), Some(key_p)) = (&cfg.tls_client_cert, &cfg.tls_client_key) {
                    let cert = fs::read(cert_p)
                        .map_err(|e| FsError::Io(format!("read tls_cert {cert_p:?}: {e}")))?;
                    let key = fs::read(key_p)
                        .map_err(|e| FsError::Io(format!("read tls_key {key_p:?}: {e}")))?;
                    tls = tls.identity(Identity::from_pem(cert, key));
                }
                ep = ep
                    .tls_config(tls)
                    .map_err(|e| FsError::Io(format!("tls_config: {e}")))?;
            }
            ep.connect()
                .await
                .map_err(|e| FsError::Io(format!("connect remote cache {raw_uri}: {e}")))
        })?;

        st.channel = Some(ch.clone());
        Ok(ConnectedEndpoint { channel: ch, instance, headers })
    }
}

impl Fetcher for RemoteCasFetcher {
    fn fetch(&self, blob: BlobId) -> Result<Vec<u8>, FsError> {
        if blob.size == 0 {
            return Ok(Vec::new());
        }
        let metrics = self.metrics.lock().unwrap().clone();
        if let Some(m) = &metrics {
            m.inflight_cas_fetches.fetch_add(1, Ordering::Relaxed);
        }
        let t0 = Instant::now();
        let ConnectedEndpoint { channel, instance, headers } = match self.get_or_connect() {
            Ok(v) => v,
            Err(e) => {
                self.errors.fetch_add(1, Ordering::SeqCst);
                if let Some(m) = &metrics {
                    m.inflight_cas_fetches.fetch_sub(1, Ordering::Relaxed);
                    m.cas_fetch_errors.fetch_add(1, Ordering::Relaxed);
                    m.cas_fetch_latency.observe(t0.elapsed());
                }
                return Err(e);
            }
        };
        let resource_name = if instance.is_empty() {
            format!("blobs/{}/{}", blob.hex(), blob.size)
        } else {
            format!("{}/blobs/{}/{}", instance.trim_matches('/'), blob.hex(), blob.size)
        };

        let res = self.rt.block_on(async move {
            let mut grpc = Grpc::new(channel)
                .max_decoding_message_size(64 * 1024 * 1024);
            grpc.ready()
                .await
                .map_err(|e| FsError::Io(format!("grpc ready: {e}")))?;

            let mut req = tonic::Request::new(ByteStreamReadRequest {
                resource_name,
                read_offset: 0,
                read_limit: 0,
            });
            for (k, v) in &headers {
                if let (Ok(mk), Ok(mv)) = (
                    MetadataKey::from_bytes(k.as_bytes()),
                    MetadataValue::try_from(v.as_str()),
                ) {
                    req.metadata_mut().insert(mk, mv);
                }
            }

            let codec: ProstCodec<ByteStreamReadRequest, ByteStreamReadResponse> =
                ProstCodec::default();
            let path = PathAndQuery::from_static("/google.bytestream.ByteStream/Read");
            let resp = grpc
                .server_streaming(req, path, codec)
                .await
                .map_err(|s| {
                    if s.code() == tonic::Code::NotFound {
                        FsError::NotFound
                    } else {
                        FsError::Io(format!("ByteStream.Read failed: {s}"))
                    }
                })?;

            let mut stream = resp.into_inner();
            let mut out = Vec::with_capacity(blob.size as usize);
            while let Some(chunk) = stream.next().await {
                let msg = chunk.map_err(|s| FsError::Io(format!("ByteStream chunk: {s}")))?;
                out.extend_from_slice(&msg.data);
            }
            Ok::<Vec<u8>, FsError>(out)
        });

        if let Some(m) = &metrics {
            m.inflight_cas_fetches.fetch_sub(1, Ordering::Relaxed);
            m.cas_fetch_latency.observe(t0.elapsed());
        }
        match res {
            Ok(bytes) => {
                self.fetches.fetch_add(1, Ordering::SeqCst);
                self.bytes_fetched
                    .fetch_add(bytes.len() as u64, Ordering::SeqCst);
                if let Some(m) = &metrics {
                    m.cas_reads_remote.fetch_add(1, Ordering::Relaxed);
                    m.cas_bytes_fetched
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                }
                Ok(bytes)
            }
            Err(e) => {
                self.errors.fetch_add(1, Ordering::SeqCst);
                if let Some(m) = &metrics {
                    m.cas_fetch_errors.fetch_add(1, Ordering::Relaxed);
                }
                Err(e)
            }
        }
    }
}

fn normalize_grpc_uri(raw: &str) -> (String, bool) {
    if let Some(rest) = raw.strip_prefix("grpcs://") {
        (format!("https://{rest}"), true)
    } else if let Some(rest) = raw.strip_prefix("https://") {
        (format!("https://{rest}"), true)
    } else if let Some(rest) = raw.strip_prefix("grpc://") {
        (format!("http://{rest}"), false)
    } else if let Some(rest) = raw.strip_prefix("http://") {
        (format!("http://{rest}"), false)
    } else {
        (format!("https://{raw}"), true)
    }
}
