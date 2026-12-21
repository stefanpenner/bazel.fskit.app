//! End-to-end verifier for the experimental, opt-in local REAPI v2 cache server
//! (`Capabilities`, `ContentAddressableStorage`, `ActionCache`, `ByteStream`) and
//! live-view CAS blob pinning.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use prost::Message;
use tokio_stream::StreamExt;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Endpoint;
use tonic::Code;

use bazelfs::ros::local_reapi::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobItem, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, ByteStreamReadRequest, ByteStreamReadResponse,
    ByteStreamWriteRequest, ByteStreamWriteResponse, Directory, DirectoryNode, FileNode,
    FindMissingBlobsRequest, FindMissingBlobsResponse, GetActionResultRequest,
    GetCapabilitiesRequest, GetTreeRequest, GetTreeResponse, LocalReapiServer,
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReapiDigest, ServerCapabilities, Tree,
};
use bazelfs::ros::{BazelRosService, RosProxyServer, RosServer};
use bazelfs::tcb::cas::{BlobId, CasStore, NoopFetcher};
use bazelfs::tcb::core::FsCore;

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let n = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!("bazelfs-reapi-{tag}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&p);
    fs::create_dir_all(&p).unwrap();
    p
}

fn to_digest(data: &[u8]) -> ReapiDigest {
    let bid = BlobId::from_bytes(data);
    ReapiDigest { hash: bid.hex(), size_bytes: bid.size as i64 }
}

async fn connect_grpc(port: u16) -> tonic::client::Grpc<tonic::transport::Channel> {
    let ch = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    tonic::client::Grpc::new(ch)
}

#[derive(Clone, PartialEq, Message)]
struct TestOutputFile {
    #[prost(string, tag = "1")]
    path: String,
    #[prost(message, optional, tag = "2")]
    digest: Option<ReapiDigest>,
    #[prost(bool, tag = "4")]
    is_executable: bool,
}

#[derive(Clone, PartialEq, Message)]
struct TestOutputDirectory {
    #[prost(string, tag = "1")]
    path: String,
    #[prost(message, optional, tag = "3")]
    tree_digest: Option<ReapiDigest>,
}

#[derive(Clone, PartialEq, Message)]
struct TestOutputSymlink {
    #[prost(string, tag = "1")]
    path: String,
    #[prost(string, tag = "2")]
    target: String,
}

#[derive(Clone, PartialEq, Message)]
struct TestActionResult {
    #[prost(message, repeated, tag = "2")]
    output_files: Vec<TestOutputFile>,
    #[prost(message, repeated, tag = "3")]
    output_directories: Vec<TestOutputDirectory>,
    #[prost(int32, tag = "4")]
    exit_code: i32,
    #[prost(message, optional, tag = "6")]
    stdout_digest: Option<ReapiDigest>,
    #[prost(message, repeated, tag = "12")]
    output_symlinks: Vec<TestOutputSymlink>,
}

#[derive(Clone, PartialEq, Message)]
struct TestUpdateActionResultRequest {
    #[prost(string, tag = "1")]
    instance_name: String,
    #[prost(message, optional, tag = "2")]
    action_digest: Option<ReapiDigest>,
    #[prost(message, optional, tag = "3")]
    action_result: Option<TestActionResult>,
}

#[test]
fn opt_in_off_by_default_rejects_reapi_rpcs() {
    let dir = temp_dir("off-by-default");
    let cas = Arc::new(CasStore::open(dir.join("cas")).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20));
    let svc = BazelRosService::new(core, dir.join("mnt"));
    let upstream = RosServer::start_service("127.0.0.1:0", svc).unwrap();
    let proxy = RosProxyServer::start(upstream.addr().port(), dir.join("mnt")).unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut grpc = connect_grpc(proxy.addr().port()).await;
        grpc.ready().await.unwrap();
        let codec: ProstCodec<GetCapabilitiesRequest, ServerCapabilities> = ProstCodec::default();
        let err = grpc
            .unary(
                tonic::Request::new(GetCapabilitiesRequest { instance_name: String::new() }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"),
                codec,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
    });

    drop(proxy);
    drop(upstream);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn local_reapi_cas_bytestream_get_tree_and_action_cache_completeness() {
    let dir = temp_dir("roundtrip");
    let cas_root = dir.join("cas");
    let cas = Arc::new(CasStore::open(&cas_root).unwrap());
    let srv = LocalReapiServer::start(&cas_root, Arc::clone(&cas)).unwrap();
    let port = srv.addr().port();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut grpc = connect_grpc(port).await;

        // 1. Capabilities
        grpc.ready().await.unwrap();
        let caps: ServerCapabilities = grpc
            .unary(
                tonic::Request::new(GetCapabilitiesRequest { instance_name: String::new() }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"),
                ProstCodec::<GetCapabilitiesRequest, ServerCapabilities>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(caps.encode_to_vec().len() > 4);

        // 2. FindMissingBlobs + BatchUpdateBlobs (including bad digest rejection) + BatchReadBlobs
        let blob_a = b"hello local reapi blob A".to_vec();
        let blob_b = b"hello local reapi blob B".to_vec();
        let digest_a = to_digest(&blob_a);
        let digest_b = to_digest(&blob_b);
        let empty_digest = to_digest(&[]);

        grpc.ready().await.unwrap();
        let fmb: FindMissingBlobsResponse = grpc
            .unary(
                tonic::Request::new(FindMissingBlobsRequest {
                    instance_name: String::new(),
                    blob_digests: vec![digest_a.clone(), empty_digest.clone()],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs"),
                ProstCodec::<FindMissingBlobsRequest, FindMissingBlobsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(fmb.missing_blob_digests, vec![digest_a.clone()]);

        let bad_digest = ReapiDigest { hash: digest_b.hash.clone(), size_bytes: 5 };
        grpc.ready().await.unwrap();
        let upd: BatchUpdateBlobsResponse = grpc
            .unary(
                tonic::Request::new(BatchUpdateBlobsRequest {
                    instance_name: String::new(),
                    requests: vec![
                        BatchUpdateBlobItem { digest: Some(digest_a.clone()), data: blob_a.clone(), compressor: 0 },
                        BatchUpdateBlobItem { digest: Some(bad_digest), data: b"wrong".to_vec(), compressor: 0 },
                    ],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs"),
                ProstCodec::<BatchUpdateBlobsRequest, BatchUpdateBlobsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(upd.responses[0].status.as_ref().unwrap().code, Code::Ok as i32);
        assert_eq!(upd.responses[1].status.as_ref().unwrap().code, Code::InvalidArgument as i32);

        grpc.ready().await.unwrap();
        let read: BatchReadBlobsResponse = grpc
            .unary(
                tonic::Request::new(BatchReadBlobsRequest {
                    instance_name: String::new(),
                    digests: vec![digest_a.clone(), digest_b.clone()],
                    acceptable_compressors: vec![0],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs"),
                ProstCodec::<BatchReadBlobsRequest, BatchReadBlobsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(read.responses[0].status.as_ref().unwrap().code, Code::Ok as i32);
        assert_eq!(read.responses[0].data, blob_a);
        assert_eq!(read.responses[1].status.as_ref().unwrap().code, Code::NotFound as i32);

        // 3. Large ByteStream.Write (>1 MiB disk-spill path, multi-chunk with empty resource_name on chunk 2+) + QueryWriteStatus + ByteStream.Read (offset/limit)
        let big: Vec<u8> = (0..1_300_000usize).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
        let big_digest = to_digest(&big);
        let write_resource = format!("uploads/test-uuid-1/blobs/{}/{}", big_digest.hash, big_digest.size_bytes);

        grpc.ready().await.unwrap();
        let q_before = grpc
            .unary(
                tonic::Request::new(QueryWriteStatusRequest { resource_name: write_resource.clone() }),
                PathAndQuery::from_static("/google.bytestream.ByteStream/QueryWriteStatus"),
                ProstCodec::<QueryWriteStatusRequest, QueryWriteStatusResponse>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(q_before.code(), Code::NotFound);

        let chunk_size = 200_000usize;
        let mut reqs = Vec::new();
        let mut off = 0usize;
        while off < big.len() {
            let end = (off + chunk_size).min(big.len());
            reqs.push(ByteStreamWriteRequest {
                resource_name: if off == 0 { write_resource.clone() } else { String::new() },
                write_offset: off as i64,
                finish_write: end == big.len(),
                data: big[off..end].to_vec(),
            });
            off = end;
        }
        grpc.ready().await.unwrap();
        let wresp: ByteStreamWriteResponse = grpc
            .client_streaming(
                tonic::Request::new(tokio_stream::iter(reqs)),
                PathAndQuery::from_static("/google.bytestream.ByteStream/Write"),
                ProstCodec::<ByteStreamWriteRequest, ByteStreamWriteResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(wresp.committed_size, big.len() as i64);

        grpc.ready().await.unwrap();
        let q_after: QueryWriteStatusResponse = grpc
            .unary(
                tonic::Request::new(QueryWriteStatusRequest { resource_name: write_resource }),
                PathAndQuery::from_static("/google.bytestream.ByteStream/QueryWriteStatus"),
                ProstCodec::<QueryWriteStatusRequest, QueryWriteStatusResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(q_after.complete);
        assert_eq!(q_after.committed_size, big.len() as i64);

        // ByteStream.Read slice with offset & limit
        grpc.ready().await.unwrap();
        let mut rstream = grpc
            .server_streaming(
                tonic::Request::new(ByteStreamReadRequest {
                    resource_name: format!("blobs/{}/{}", big_digest.hash, big_digest.size_bytes),
                    read_offset: 123_456,
                    read_limit: 90_000,
                }),
                PathAndQuery::from_static("/google.bytestream.ByteStream/Read"),
                ProstCodec::<ByteStreamReadRequest, ByteStreamReadResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        let mut got_slice = Vec::new();
        while let Some(msg) = rstream.next().await {
            got_slice.extend_from_slice(&msg.unwrap().data);
        }
        assert_eq!(got_slice, big[123_456..123_456 + 90_000]);

        // 4. GetTree on nested Directory protos
        let leaf_dir = Directory {
            files: vec![FileNode { name: "a.txt".into(), digest: Some(digest_a.clone()), is_executable: false }],
            directories: vec![],
            symlinks: vec![],
        };
        let leaf_bytes = leaf_dir.encode_to_vec();
        let leaf_bid = cas.put_bytes(&leaf_bytes).unwrap();
        let root_dir = Directory {
            files: vec![],
            directories: vec![DirectoryNode {
                name: "sub".into(),
                digest: Some(ReapiDigest { hash: leaf_bid.hex(), size_bytes: leaf_bid.size as i64 }),
            }],
            symlinks: vec![],
        };
        let root_bytes = root_dir.encode_to_vec();
        let root_bid = cas.put_bytes(&root_bytes).unwrap();

        grpc.ready().await.unwrap();
        let mut tstream = grpc
            .server_streaming(
                tonic::Request::new(GetTreeRequest {
                    instance_name: String::new(),
                    root_digest: Some(ReapiDigest { hash: root_bid.hex(), size_bytes: root_bid.size as i64 }),
                    page_size: 1,
                    page_token: String::new(),
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree"),
                ProstCodec::<GetTreeRequest, GetTreeResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        let mut dirs = Vec::new();
        while let Some(page) = tstream.next().await {
            dirs.extend(page.unwrap().directories);
        }
        assert_eq!(dirs.len(), 2);
        assert_eq!(dirs[0].directories[0].name, "sub");
        assert_eq!(dirs[1].files[0].name, "a.txt");

        // 5. ActionCache: store + verbatim round-trip + Tree completeness eviction invalidation
        let tree_proto = Tree { root: Some(root_dir.clone()), children: vec![leaf_dir.clone()] };
        let tree_bytes = tree_proto.encode_to_vec();
        let tree_bid = cas.put_bytes(&tree_bytes).unwrap();
        let action_digest = to_digest(b"action-key-1");

        // Reject ActionResult referencing missing blob_b
        let incomplete_ar = TestActionResult {
            output_files: vec![TestOutputFile { path: "missing.bin".into(), digest: Some(digest_b.clone()), is_executable: false }],
            output_directories: vec![],
            exit_code: 0,
            stdout_digest: None,
            output_symlinks: vec![],
        };
        grpc.ready().await.unwrap();
        let bad_ac = grpc
            .unary(
                tonic::Request::new(TestUpdateActionResultRequest {
                    instance_name: "ns-a".into(),
                    action_digest: Some(action_digest.clone()),
                    action_result: Some(incomplete_ar),
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult"),
                ProstCodec::<TestUpdateActionResultRequest, TestActionResult>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(bad_ac.code(), Code::FailedPrecondition);

        // Complete ActionResult with output_file + output_directory (Tree) + output_symlinks (preserved verbatim)
        let valid_ar = TestActionResult {
            output_files: vec![TestOutputFile { path: "big.bin".into(), digest: Some(big_digest.clone()), is_executable: true }],
            output_directories: vec![TestOutputDirectory {
                path: "out_dir".into(),
                tree_digest: Some(ReapiDigest { hash: tree_bid.hex(), size_bytes: tree_bid.size as i64 }),
            }],
            exit_code: 0,
            stdout_digest: Some(digest_a.clone()),
            output_symlinks: vec![TestOutputSymlink { path: "link".into(), target: "big.bin".into() }],
        };
        grpc.ready().await.unwrap();
        let stored: TestActionResult = grpc
            .unary(
                tonic::Request::new(TestUpdateActionResultRequest {
                    instance_name: "ns-a".into(),
                    action_digest: Some(action_digest.clone()),
                    action_result: Some(valid_ar.clone()),
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult"),
                ProstCodec::<TestUpdateActionResultRequest, TestActionResult>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stored, valid_ar);

        // Hit in ns-a, miss in ns-b
        grpc.ready().await.unwrap();
        let hit: TestActionResult = grpc
            .unary(
                tonic::Request::new(GetActionResultRequest {
                    instance_name: "ns-a".into(),
                    action_digest: Some(action_digest.clone()),
                    inline_stdout: false,
                    inline_stderr: false,
                    inline_output_files: vec![],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ActionCache/GetActionResult"),
                ProstCodec::<GetActionResultRequest, TestActionResult>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(hit, valid_ar);

        grpc.ready().await.unwrap();
        let wrong_ns = grpc
            .unary(
                tonic::Request::new(GetActionResultRequest {
                    instance_name: "ns-b".into(),
                    action_digest: Some(action_digest.clone()),
                    inline_stdout: false,
                    inline_stderr: false,
                    inline_output_files: vec![],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ActionCache/GetActionResult"),
                ProstCodec::<GetActionResultRequest, TestActionResult>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(wrong_ns.code(), Code::NotFound);

        // Simulate CAS GC evicting blob_a (referenced inside Tree output_directory & stdout_digest):
        // ActionCache MUST detect the missing blob, unlink stale entry, and return NOT_FOUND!
        let bid_a = BlobId::from_bytes(&blob_a);
        let _ = fs::remove_file(cas.blob_path(bid_a));
    });

    // Fresh server instance (started outside Tokio runtime) has cold `verified` set so it checks disk cleanly.
    let srv2 = LocalReapiServer::start(&cas_root, Arc::new(CasStore::open(&cas_root).unwrap())).unwrap();
    let action_digest = to_digest(b"action-key-1");
    rt.block_on(async {
        let mut grpc2 = connect_grpc(srv2.addr().port()).await;
        grpc2.ready().await.unwrap();
        let poisoned = grpc2
            .unary(
                tonic::Request::new(GetActionResultRequest {
                    instance_name: "ns-a".into(),
                    action_digest: Some(action_digest),
                    inline_stdout: false,
                    inline_stderr: false,
                    inline_output_files: vec![],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ActionCache/GetActionResult"),
                ProstCodec::<GetActionResultRequest, TestActionResult>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(poisoned.code(), Code::NotFound);
    });

    drop(srv2);
    drop(srv);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn live_view_pins_cas_blobs_against_gc_until_view_is_dropped() {
    let dir = temp_dir("pinning");
    let cas_root = dir.join("cas");
    let cas = Arc::new(CasStore::open(&cas_root).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&cas), Arc::new(NoopFetcher), 501, 20));

    let pinned_bytes = vec![0x42u8; 4096];
    let unpinned_bytes = vec![0x99u8; 4096];
    let pinned_id = cas.put_bytes(&pinned_bytes).unwrap();
    let unpinned_id = cas.put_bytes(&unpinned_bytes).unwrap();

    let vid = core.create_view(b"worktree_a").unwrap();
    core.stage_file_tracked(vid, b"bin/app", pinned_id, true).unwrap();

    // Aggressive GC cap (1 byte) must evict `unpinned_id` while preserving `pinned_id`!
    let (evicted, _) = cas.gc_to_max_bytes(1);
    assert_eq!(evicted, 1);
    assert!(cas.blob_path(pinned_id).exists(), "pinned blob must survive GC");
    assert!(!cas.blob_path(unpinned_id).exists(), "unpinned blob should be evicted");

    // Verify reading the pinned file through FsCore with NoopFetcher succeeds.
    let (vdir, _) = core.lookup(core.root_ino(), b"worktree_a").unwrap();
    let (bdir, _) = core.lookup(vdir, b"bin").unwrap();
    let (fino, _) = core.lookup(bdir, b"app").unwrap();
    let (data, _, _) = core.read(fino, 0, pinned_bytes.len()).unwrap();
    assert_eq!(data, pinned_bytes);

    // Once the view is dropped, the blob becomes eligible for GC.
    core.drop_view(vid).unwrap();
    let (evicted2, _) = cas.gc_to_max_bytes(1);
    assert_eq!(evicted2, 1);
    assert!(!cas.blob_path(pinned_id).exists(), "blob should be evicted after view drop");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn local_reapi_upload_and_ros_stage_share_same_port_and_zero_network_read() {
    let dir = temp_dir("reapi-plus-ros");
    let cas_root = dir.join("cas");
    let mnt_root = dir.join("mnt");
    fs::create_dir_all(&mnt_root).unwrap();

    // Extension process owns FsCore + CasStore (NoopFetcher — ZERO remote upstream!).
    let ext_cas = Arc::new(CasStore::open(&cas_root).unwrap());
    let core = Arc::new(FsCore::new(Arc::clone(&ext_cas), Arc::new(NoopFetcher), 501, 20));
    let svc = BazelRosService::new(Arc::clone(&core), mnt_root.clone());
    let upstream = RosServer::start_service("127.0.0.1:0", svc).unwrap();

    // Host proxy runs RosVfsProxy + experimental local REAPI v2 on the SAME port,
    // using a separate `open_without_auto_gc` handle on the same `cas_root` (mirroring 2-process macOS).
    let proxy_cas = Arc::new(CasStore::open_without_auto_gc(&cas_root).unwrap());
    let proxy = RosProxyServer::start_with_local_reapi(
        upstream.addr().port(),
        mnt_root.clone(),
        cas_root.clone(),
        proxy_cas,
    )
    .unwrap();

    let payload = b"compiled-locally-shared-across-worktrees".to_vec();
    let digest = to_digest(&payload);
    let bid = BlobId::from_bytes(&payload);

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut grpc = connect_grpc(proxy.addr().port()).await;
        grpc.ready().await.unwrap();
        let upd: BatchUpdateBlobsResponse = grpc
            .unary(
                tonic::Request::new(BatchUpdateBlobsRequest {
                    instance_name: String::new(),
                    requests: vec![BatchUpdateBlobItem {
                        digest: Some(digest.clone()),
                        data: payload.clone(),
                        compressor: 0,
                    }],
                    digest_function: 1,
                }),
                PathAndQuery::from_static("/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs"),
                ProstCodec::<BatchUpdateBlobsRequest, BatchUpdateBlobsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(upd.responses[0].status.as_ref().unwrap().code, Code::Ok as i32);
    });

    // Stage the uploaded blob directly in FsCore (simulating Bazel ROS StageArtifacts) and read with NoopFetcher!
    let vid = core.create_view(b"wt_b").unwrap();
    core.stage_file_tracked(vid, b"out/lib.rlib", bid, false).unwrap();
    let (vdir, _) = core.lookup(core.root_ino(), b"wt_b").unwrap();
    let (odir, _) = core.lookup(vdir, b"out").unwrap();
    let (fino, _) = core.lookup(odir, b"lib.rlib").unwrap();
    let (got, _, _) = core.read(fino, 0, payload.len()).unwrap();
    assert_eq!(got, payload);

    drop(proxy);
    drop(upstream);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn real_bazel_remote_cache_populates_and_hits_across_two_output_bases() {
    use std::process::Command;

    if Command::new("bazel").arg("--version").output().is_err() {
        return;
    }
    let dir = temp_dir("real-bazel");
    let cas_root = dir.join("cas");
    let ws = dir.join("ws");
    let ob1 = dir.join("ob1");
    let ob2 = dir.join("ob2");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("MODULE.bazel"), "module(name = \"reapi_smoke\")\n").unwrap();
    fs::write(
        ws.join("BUILD.bazel"),
        "genrule(\n    name = \"hello\",\n    outs = [\"hello.txt\"],\n    cmd = \"printf 'from-local-reapi' > $@\",\n)\n",
    )
    .unwrap();

    let cas = Arc::new(CasStore::open(&cas_root).unwrap());
    let srv = LocalReapiServer::start(&cas_root, Arc::clone(&cas)).unwrap();
    let cache_flag = format!("--remote_cache=grpc://127.0.0.1:{}", srv.addr().port());

    let run_build = |ob: &PathBuf| {
        let out = Command::new("bazel")
            .current_dir(&ws)
            .args([
                "--nosystem_rc",
                "--nohome_rc",
                "--noworkspace_rc",
                &format!("--output_base={}", ob.display()),
                "build",
                &cache_flag,
                "--noexperimental_remote_cache_compression",
                "//:hello",
            ])
            .output()
            .expect("spawn bazel");
        assert!(
            out.status.success(),
            "bazel build failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        String::from_utf8_lossy(&out.stderr).into_owned()
    };

    let _stderr1 = run_build(&ob1);
    let stderr2 = run_build(&ob2);
    assert!(
        stderr2.contains("remote cache hit"),
        "second output_base should hit experimental local REAPI ActionCache; stderr:\n{stderr2}"
    );
    let built = fs::read_to_string(ws.join("bazel-bin/hello.txt")).unwrap();
    assert_eq!(built, "from-local-reapi");

    // Cleanly shut down temp Bazel servers before removing temp dir.
    for ob in [&ob1, &ob2] {
        let _ = Command::new("bazel")
            .current_dir(&ws)
            .args(["--nosystem_rc", "--nohome_rc", "--noworkspace_rc", &format!("--output_base={}", ob.display()), "shutdown"])
            .output();
    }
    drop(srv);
    let _ = fs::remove_dir_all(&dir);
}
