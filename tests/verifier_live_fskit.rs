//! Live integration verifier against running `bazel.fskit.app` (`127.0.0.1:8980` + `~/.bazel/mnt`).
//! Run with: `cargo test --release --test verifier_live_fskit -- --ignored --nocapture`

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use tonic::client::Grpc;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Endpoint;

use bazelfs::ros::{
    blob_to_locator_any, CleanRequest, CleanResponse, FinalizeBuildRequest, FinalizeBuildResponse,
    StageArtifact, StageArtifactsRequest, StageArtifactsResponse, StartBuildRequest,
    StartBuildResponse,
};

#[test]
#[ignore]
fn live_fskit_tree_neg_dentry_0555_large_batch_and_readdir_delete() {
    let home = std::env::var("HOME").unwrap();
    let mnt = std::env::var("BAZELFS_MNT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(&home).join(".bazel/mnt"));
    let cas_root = std::env::var("BAZELFS_CAS")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(&home).join(".bazel/cas"));
    assert!(mnt.exists(), "mnt missing");
    // 0. Root volume opt-out markers (`/.fseventsd/no_log` + `/.metadata_never_index`) must exist as 0-byte read-only files.
    for marker in [".fseventsd/no_log", ".metadata_never_index"] {
        let p = mnt.join(marker);
        let meta = fs::symlink_metadata(&p)
            .unwrap_or_else(|e| panic!("missing volume opt-out marker {}: {e}", p.display()));
        assert!(meta.is_file(), "marker {} must be a regular file", p.display());
        assert_eq!(meta.len(), 0, "marker {} must be empty", p.display());
        assert!(fs::write(&p, b"nope").is_err(), "marker {} must be read-only", p.display());
    }

    let cas = bazelfs::tcb::cas::CasStore::open_without_auto_gc(&cas_root).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let ob_id = format!("live_probe_{}", std::process::id());
    let blob1_bytes = b"hello_live_1".to_vec();
    let blob2_bytes = b"hello_live_2".to_vec();
    let blob_big_a = vec![0x41u8; 32 * 1024];
    let blob_big_b: Vec<u8> = (0..(32 * 1024)).map(|i| ((i * 7 + 3) % 251) as u8).collect();
    let blob1 = cas.put_bytes(&blob1_bytes).unwrap();
    let blob2 = cas.put_bytes(&blob2_bytes).unwrap();
    let blob_a = cas.put_bytes(&blob_big_a).unwrap();
    let blob_b = cas.put_bytes(&blob_big_b).unwrap();

    rt.block_on(async {
        let ch = Endpoint::from_shared("http://127.0.0.1:8980").unwrap().connect().await.unwrap();
        let mut grpc = Grpc::new(ch);

        grpc.ready().await.unwrap();
        let start_resp: StartBuildResponse = grpc
            .unary(
                tonic::Request::new(StartBuildRequest {
                    version: 1,
                    output_base_id: ob_id.clone(),
                    build_id: format!("{ob_id}-b1"),
                    args: None,
                    output_path_prefix: mnt.to_string_lossy().into_owned(),
                    output_path_aliases: Default::default(),
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StartBuild"),
                ProstCodec::<StartBuildRequest, StartBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        let view_root = mnt.join(&start_resp.output_path_suffix);

        // 1. Negative lookup on parent directory before StageArtifacts creates nested tree
        let tree_dir = view_root.join("a/b/tree_dir");
        fs::create_dir_all(view_root.join("a/b")).unwrap();
        assert!(fs::metadata(&tree_dir).is_err());

        grpc.ready().await.unwrap();
        let stage_resp: StageArtifactsResponse = grpc
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: format!("{ob_id}-b1"),
                    artifacts: vec![StageArtifact {
                        path: "a/b/tree_dir/nested/file.txt".into(),
                        locator: Some(blob_to_locator_any(blob1)),
                    }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stage_resp.responses[0].status.as_ref().unwrap().code, 0);
        assert!(fs::metadata(&tree_dir).is_ok(), "tree_dir missing after StageArtifacts");
        assert!(fs::metadata(tree_dir.join("nested/file.txt")).is_ok(), "nested/file.txt missing");

        // 2. Negative lookup inside a 0555 directory before StageArtifacts
        let ro_dir = view_root.join("ro_dir");
        fs::create_dir_all(&ro_dir).unwrap();
        fs::write(ro_dir.join("existing.txt"), b"old").unwrap();
        let ro_new = ro_dir.join("new_staged.txt");
        assert!(fs::metadata(&ro_new).is_err());
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o555)).unwrap();

        grpc.ready().await.unwrap();
        let stage_resp2: StageArtifactsResponse = grpc
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: format!("{ob_id}-b1"),
                    artifacts: vec![StageArtifact {
                        path: "ro_dir/new_staged.txt".into(),
                        locator: Some(blob_to_locator_any(blob2)),
                    }],
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stage_resp2.responses[0].status.as_ref().unwrap().code, 0);
        assert!(fs::metadata(&ro_new).is_ok(), "ro_new missing after StageArtifacts in 0555 dir");

        // 3. Large >250 neg-dentry batch (>60 KiB header equivalent) must succeed without h2 error
        let batch_dir = view_root.join("big_batch");
        fs::create_dir_all(&batch_dir).unwrap();
        let mut arts = Vec::new();
        for i in 0..250 {
            let rel = format!("big_batch/very_long_crate_artifact_name_padding_to_test_header_limits_{i:04}.rlib");
            assert!(fs::metadata(view_root.join(&rel)).is_err());
            arts.push(StageArtifact {
                path: rel,
                locator: Some(blob_to_locator_any(blob1)),
            });
        }
        grpc.ready().await.unwrap();
        let batch_resp: StageArtifactsResponse = grpc
            .unary(
                tonic::Request::new(StageArtifactsRequest {
                    build_id: format!("{ob_id}-b1"),
                    artifacts: arts,
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
            )
            .await
            .expect("large neg-bust batch must not fail with h2 protocol error")
            .into_inner();
        assert_eq!(batch_resp.responses.len(), 250);
        let missing = (0..250)
            .filter(|i| {
                fs::metadata(view_root.join(format!(
                    "big_batch/very_long_crate_artifact_name_padding_to_test_header_limits_{i:04}.rlib"
                )))
                .is_err()
            })
            .count();
        assert_eq!(missing, 0, "all 250 staged artifacts must be visible via VFS");

        // 4. D2: Replace existing positive-cached files via StageArtifacts and verify EVERY BYTE
        // (larger -> smaller, same-length A -> B, smaller -> larger, and multi-page 32 KiB A -> B!).
        let repl_path = view_root.join("repl_dir/target.bin");
        fs::create_dir_all(view_root.join("repl_dir")).unwrap();
        fs::write(&repl_path, b"old_local_contents_12345").unwrap();
        assert_eq!(fs::read(&repl_path).unwrap(), b"old_local_contents_12345");
        for (stage_name, target_blob, expected_bytes) in [
            ("larger->smaller", blob1, blob1_bytes.as_slice()),
            ("same-length A->B", blob2, blob2_bytes.as_slice()),
            ("smaller->32KiB", blob_a, blob_big_a.as_slice()),
            ("32KiB multi-page A->B", blob_b, blob_big_b.as_slice()),
        ] {
            grpc.ready().await.unwrap();
            let stage_repl: StageArtifactsResponse = grpc
                .unary(
                    tonic::Request::new(StageArtifactsRequest {
                        build_id: format!("{ob_id}-b1"),
                        artifacts: vec![StageArtifact {
                            path: "repl_dir/target.bin".into(),
                            locator: Some(blob_to_locator_any(target_blob)),
                        }],
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                    ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(stage_repl.responses[0].status.as_ref().unwrap().code, 0, "{stage_name} failed");
            assert_eq!(fs::metadata(&repl_path).unwrap().len(), expected_bytes.len() as u64, "{stage_name} len");
            assert_eq!(fs::read(&repl_path).unwrap(), expected_bytes, "D2: stale cached bytes after {stage_name}!");
        }

        // 4b. 20x forced tree-artifact directory rebuild cycle (delete -> ENOENT probe -> re-stage -> immediate lstat + readdir).
        // Guards against macOS 27 FSKit V3 leaving stale negative dentries on rebuilt declare_directory trees.
        let rebuilt_tree = view_root.join("rebuild_parent/tree_out");
        fs::create_dir_all(view_root.join("rebuild_parent")).unwrap();
        for iter in 0..20 {
            if rebuilt_tree.exists() {
                fs::remove_dir_all(&rebuilt_tree).unwrap();
            }
            assert!(fs::symlink_metadata(&rebuilt_tree).is_err(), "iter {iter}: expected ENOENT after delete");
            grpc.ready().await.unwrap();
            let r: StageArtifactsResponse = grpc
                .unary(
                    tonic::Request::new(StageArtifactsRequest {
                        build_id: format!("{ob_id}-b1"),
                        artifacts: vec![
                            StageArtifact {
                                path: "rebuild_parent/tree_out/sub/a.rs".into(),
                                locator: Some(blob_to_locator_any(blob1)),
                            },
                            StageArtifact {
                                path: "rebuild_parent/tree_out/sub/b.rs".into(),
                                locator: Some(blob_to_locator_any(blob2)),
                            },
                        ],
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                    ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(r.responses[0].status.as_ref().unwrap().code, 0);
            assert!(
                fs::symlink_metadata(&rebuilt_tree).is_ok(),
                "iter {iter}: rebuilt tree_out directory hit stale ENOENT after StageArtifacts!"
            );
            let sub_entries = fs::read_dir(rebuilt_tree.join("sub")).unwrap().count();
            assert_eq!(sub_entries, 2, "iter {iter}: rebuilt tree_out/sub missing entries");
        }

        // 4c. 20x forced regular-file delete -> ENOENT -> re-stage (verifies 1-syscall O_CREAT|O_EXCL file bust).
        let rebuilt_file = view_root.join("rebuild_parent/rebuilt.rlib");
        for iter in 0..20 {
            if rebuilt_file.exists() {
                fs::remove_file(&rebuilt_file).unwrap();
            }
            assert!(fs::symlink_metadata(&rebuilt_file).is_err(), "iter {iter}: expected ENOENT after unlink");
            let expected_blob = if iter % 2 == 0 { blob1 } else { blob2 };
            grpc.ready().await.unwrap();
            let r: StageArtifactsResponse = grpc
                .unary(
                    tonic::Request::new(StageArtifactsRequest {
                        build_id: format!("{ob_id}-b1"),
                        artifacts: vec![StageArtifact {
                            path: "rebuild_parent/rebuilt.rlib".into(),
                            locator: Some(blob_to_locator_any(expected_blob)),
                        }],
                    }),
                    PathAndQuery::from_static("/bazel_output_service.BazelOutputService/StageArtifacts"),
                    ProstCodec::<StageArtifactsRequest, StageArtifactsResponse>::default(),
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(r.responses[0].status.as_ref().unwrap().code, 0);
            let meta = fs::symlink_metadata(&rebuilt_file)
                .unwrap_or_else(|e| panic!("iter {iter}: rebuilt regular file hit stale ENOENT: {e}"));
            assert_eq!(meta.len(), expected_blob.size);
        }

        // 4d. M1 live POSIX open-unlinked file survival: open -> write -> unlink -> write -> read -> fstat(nlink==0).
        {
            use std::io::{Read, Seek, SeekFrom, Write};
            use std::os::unix::fs::MetadataExt;
            let unlinked_p = view_root.join("rebuild_parent/open_unlinked.tmp");
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&unlinked_p)
                .unwrap();
            f.write_all(b"open_before_unlink_").unwrap();
            fs::remove_file(&unlinked_p).unwrap();
            assert!(fs::symlink_metadata(&unlinked_p).is_err(), "unlinked name must vanish");
            f.write_all(b"and_after_unlink!").unwrap();
            f.seek(SeekFrom::Start(0)).unwrap();
            let mut got = Vec::new();
            f.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"open_before_unlink_and_after_unlink!", "M1: open-unlinked read/write must succeed");
            let fmeta = f.metadata().unwrap();
            assert_eq!(fmeta.nlink(), 0, "M1/E8: fstat on open-unlinked file must report nlink == 0");
            drop(f);
        }

        // 5. Cleanup via VFS + FinalizeBuild + Clean
        let _ = fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o755));
        fs::remove_dir_all(&batch_dir).unwrap();
        grpc.ready().await.unwrap();
        let _: FinalizeBuildResponse = grpc
            .unary(
                tonic::Request::new(FinalizeBuildRequest {
                    build_id: format!("{ob_id}-b1"),
                    build_successful: true,
                }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/FinalizeBuild"),
                ProstCodec::<FinalizeBuildRequest, FinalizeBuildResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        grpc.ready().await.unwrap();
        let _: CleanResponse = grpc
            .unary(
                tonic::Request::new(CleanRequest { output_base_id: ob_id }),
                PathAndQuery::from_static("/bazel_output_service.BazelOutputService/Clean"),
                ProstCodec::<CleanRequest, CleanResponse>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        // Markers must survive Clean.
        assert!(fs::symlink_metadata(mnt.join(".fseventsd/no_log")).is_ok());
        assert!(fs::symlink_metadata(mnt.join(".metadata_never_index")).is_ok());
    });
}
