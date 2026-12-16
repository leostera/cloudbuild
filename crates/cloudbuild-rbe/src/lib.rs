//! REAPI v2.2 Remote Build Execution (RBE) gRPC gateway backed by CloudBuild Mesh + Cloudflare R2 CAS.

pub mod cas;
pub mod executor;
pub mod platform;
pub mod proto;
pub mod service;

pub use cas::{
    CacheTier, CacheWritePolicy, CasStore, DiskCasStats, DiskCasStore, EMPTY_SHA256, HttpR2Cas,
    HttpR2CasConfig, MemoryCas, TieredCasStore, digest_of, sha256_hex,
};
pub use executor::{
    ActionExecRequest, ActionExecResult, ActionExecutor, CollectedOutputDir, CollectedOutputFile,
    InputFile, InputSymlink, InputTree,
};
pub use platform::platform_to_route_constraints;
pub use service::{RbeGateway, RbeService, serve_rbe};

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::SystemTime;

    use anyhow::Result;
    use async_trait::async_trait;
    use bytes::Bytes;
    use cloudbuild_protocol::{OsKind, RouteConstraints};
    use prost::Message;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Endpoint;

    use crate::cas::{CasStore, MemoryCas, digest_of};
    use crate::executor::{
        ActionExecRequest, ActionExecResult, ActionExecutor, CollectedOutputDir,
        CollectedOutputFile,
    };
    use crate::proto::build::bazel::remote::execution::v2::{
        Action, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Command, Directory, ExecuteRequest,
        ExecuteResponse, FileNode, FindMissingBlobsRequest, GetActionResultRequest,
        GetCapabilitiesRequest, GetTreeRequest, Platform, Tree,
        action_cache_client::ActionCacheClient, batch_update_blobs_request,
        capabilities_client::CapabilitiesClient,
        content_addressable_storage_client::ContentAddressableStorageClient,
        execution_client::ExecutionClient, platform::Property,
    };
    use crate::proto::google::bytestream::{
        ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    };
    use crate::proto::google::longrunning::operation;
    use crate::service::RbeGateway;

    struct FakeMeshExecutor {
        runs: AtomicUsize,
        exit_code: i32,
    }

    #[async_trait]
    impl ActionExecutor for FakeMeshExecutor {
        async fn execute(&self, req: ActionExecRequest) -> Result<ActionExecResult> {
            self.runs.fetch_add(1, Ordering::SeqCst);
            let now = SystemTime::now();
            let input_content = req
                .input_tree
                .files
                .iter()
                .find(|f| f.rel_path == "in.txt")
                .map(|f| String::from_utf8_lossy(&f.bytes).into_owned())
                .unwrap_or_default();
            let out_bytes = Bytes::from(format!(
                "built:{input_content}:os={:?}:cmd={}",
                req.constraints.os,
                req.command_args.join(" ")
            ));
            let output_files = req
                .output_files
                .iter()
                .map(|p| CollectedOutputFile {
                    path: p.clone(),
                    bytes: out_bytes.clone(),
                    executable: false,
                })
                .collect();
            let output_directories = req
                .output_directories
                .iter()
                .map(|d| CollectedOutputDir {
                    path: d.clone(),
                    files: vec![CollectedOutputFile {
                        path: format!("{d}/nested/artifact.bin"),
                        bytes: Bytes::from_static(b"tree-artifact-bytes"),
                        executable: true,
                    }],
                    symlinks: Vec::new(),
                })
                .collect();

            Ok(ActionExecResult {
                exit_code: self.exit_code,
                stdout: Bytes::from_static(b"hello-stdout\n"),
                stderr: Bytes::new(),
                output_files,
                output_directories,
                worker_id: "node:linux_01".to_owned(),
                input_fetch_start: now,
                input_fetch_completed: now,
                exec_start: now,
                exec_completed: now,
            })
        }
    }

    async fn spawn_test_rbe(exit_code: i32) -> (String, Arc<MemoryCas>, Arc<FakeMeshExecutor>) {
        let cas = Arc::new(MemoryCas::new());
        let exec = Arc::new(FakeMeshExecutor {
            runs: AtomicUsize::new(0),
            exit_code,
        });
        let gw = Arc::new(RbeGateway::new(
            cas.clone(),
            exec.clone(),
            RouteConstraints::default(),
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = gw.router().serve_with_incoming(incoming).await;
        });
        (format!("http://{addr}"), cas, exec)
    }

    #[tokio::test]
    async fn full_reapi_v2_capabilities_cas_bytestream_execute_and_action_cache() {
        let (endpoint_url, _cas, exec) = spawn_test_rbe(0).await;
        let channel = Endpoint::from_shared(endpoint_url)
            .unwrap()
            .connect()
            .await
            .unwrap();

        // 1. Capabilities
        let mut caps_cli = CapabilitiesClient::new(channel.clone());
        let caps = caps_cli
            .get_capabilities(GetCapabilitiesRequest {
                instance_name: String::new(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(caps.execution_capabilities.unwrap().exec_enabled);
        assert_eq!(caps.high_api_version.unwrap().minor, 2);

        // 2. QueryWriteStatus before upload must return committed_size=0, complete=false (never NOT_FOUND)
        let input_bytes = b"hello-bazel-input".to_vec();
        let input_digest = digest_of(&input_bytes);
        let mut bs_cli = ByteStreamClient::new(channel.clone());
        let write_resource = format!(
            "uploads/u1/blobs/{}/{}",
            input_digest.hash, input_digest.size_bytes
        );
        let q_before = bs_cli
            .query_write_status(crate::proto::google::bytestream::QueryWriteStatusRequest {
                resource_name: write_resource.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(q_before.committed_size, 0);
        assert!(!q_before.complete);

        let write_req = WriteRequest {
            resource_name: write_resource.clone(),
            write_offset: 0,
            finish_write: true,
            data: input_bytes.clone(),
        };
        let wresp = bs_cli
            .write(tokio_stream::once(write_req))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(wresp.committed_size, input_bytes.len() as i64);

        let q_after = bs_cli
            .query_write_status(crate::proto::google::bytestream::QueryWriteStatusRequest {
                resource_name: write_resource,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(q_after.committed_size, input_bytes.len() as i64);
        assert!(q_after.complete);

        let mut rstream = bs_cli
            .read(ReadRequest {
                resource_name: format!("blobs/{}/{}", input_digest.hash, input_digest.size_bytes),
                read_offset: 0,
                read_limit: 0,
            })
            .await
            .unwrap()
            .into_inner();
        let mut got_bytes = Vec::new();
        while let Some(chunk) = rstream.message().await.unwrap() {
            got_bytes.extend_from_slice(&chunk.data);
        }
        assert_eq!(got_bytes, input_bytes);

        // 3. Upload Directory, Command, Action via CAS.BatchUpdateBlobs & check FindMissingBlobs + GetTree
        let root_dir = Directory {
            files: vec![FileNode {
                name: "in.txt".to_owned(),
                digest: Some(input_digest.clone()),
                is_executable: false,
                node_properties: None,
            }],
            directories: Vec::new(),
            symlinks: Vec::new(),
            node_properties: None,
        };
        let root_dir_bytes = root_dir.encode_to_vec();
        let root_dir_digest = digest_of(&root_dir_bytes);

        let cmd = Command {
            arguments: vec!["cc".to_owned(), "-o".to_owned(), "out.txt".to_owned()],
            environment_variables: Vec::new(),
            output_files: vec!["out.txt".to_owned()],
            output_directories: vec!["out_dir".to_owned()],
            platform: Some(Platform {
                properties: vec![Property {
                    name: "OSFamily".to_owned(),
                    value: "linux".to_owned(),
                }],
            }),
            working_directory: String::new(),
            output_paths: Vec::new(),
            output_node_properties: Vec::new(),
            output_directory_format: 0,
        };
        let cmd_bytes = cmd.encode_to_vec();
        let cmd_digest = digest_of(&cmd_bytes);

        let action = Action {
            command_digest: Some(cmd_digest.clone()),
            input_root_digest: Some(root_dir_digest.clone()),
            timeout: None,
            do_not_cache: false,
            salt: Vec::new(),
            platform: None,
        };
        let action_bytes = action.encode_to_vec();
        let action_digest = digest_of(&action_bytes);

        let mut cas_cli = ContentAddressableStorageClient::new(channel.clone());
        let missing = cas_cli
            .find_missing_blobs(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: vec![input_digest.clone(), action_digest.clone()],
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(missing.missing_blob_digests.len(), 1);
        assert_eq!(missing.missing_blob_digests[0].hash, action_digest.hash);

        let batch = cas_cli
            .batch_update_blobs(BatchUpdateBlobsRequest {
                instance_name: String::new(),
                requests: vec![
                    batch_update_blobs_request::Request {
                        digest: Some(root_dir_digest.clone()),
                        data: root_dir_bytes,
                        compressor: 0,
                    },
                    batch_update_blobs_request::Request {
                        digest: Some(cmd_digest.clone()),
                        data: cmd_bytes,
                        compressor: 0,
                    },
                    batch_update_blobs_request::Request {
                        digest: Some(action_digest.clone()),
                        data: action_bytes,
                        compressor: 0,
                    },
                ],
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            batch
                .responses
                .iter()
                .all(|r| r.status.as_ref().unwrap().code == 0)
        );

        let mut tree_stream = cas_cli
            .get_tree(GetTreeRequest {
                instance_name: String::new(),
                root_digest: Some(root_dir_digest.clone()),
                page_size: 10,
                page_token: String::new(),
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        let first_tree = tree_stream.message().await.unwrap().unwrap();
        assert_eq!(first_tree.directories.len(), 1);

        // 4. Execute (cache miss -> executes on FakeMeshExecutor -> commits outputs & AC)
        let mut exec_cli = ExecutionClient::new(channel.clone());
        let mut op_stream = exec_cli
            .execute(ExecuteRequest {
                instance_name: String::new(),
                skip_cache_lookup: false,
                action_digest: Some(action_digest.clone()),
                execution_policy: None,
                results_cache_policy: None,
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        let mut last_op = None;
        while let Some(op) = op_stream.message().await.unwrap() {
            last_op = Some(op);
        }
        let op = last_op.unwrap();
        assert!(op.done);
        assert_eq!(exec.runs.load(Ordering::SeqCst), 1);

        let resp_any = match op.result.unwrap() {
            operation::Result::Response(a) => a,
            operation::Result::Error(e) => panic!("unexpected exec error: {e:?}"),
        };
        let exec_resp = ExecuteResponse::decode(resp_any.value.as_slice()).unwrap();
        assert!(!exec_resp.cached_result);
        let result = exec_resp.result.unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.output_files.len(), 1);
        assert_eq!(result.output_directories.len(), 1);

        // Verify output file bytes in CAS match input + routed OS!
        let out_digest = result.output_files[0].digest.clone().unwrap();
        let read_batch = cas_cli
            .batch_read_blobs(BatchReadBlobsRequest {
                instance_name: String::new(),
                digests: vec![
                    out_digest,
                    result.output_directories[0].tree_digest.clone().unwrap(),
                ],
                acceptable_compressors: Vec::new(),
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        let out_text = String::from_utf8(read_batch.responses[0].data.clone()).unwrap();
        assert!(out_text.contains("hello-bazel-input"));
        assert!(out_text.contains(&format!("{:?}", Some(OsKind::Linux))));
        let out_tree = Tree::decode(read_batch.responses[1].data.as_slice()).unwrap();
        assert_eq!(out_tree.root.unwrap().directories[0].name, "nested");

        // 5. Second Execute MUST hit ActionCache (runs stays 1)!
        let mut op_stream2 = exec_cli
            .execute(ExecuteRequest {
                instance_name: String::new(),
                skip_cache_lookup: false,
                action_digest: Some(action_digest.clone()),
                execution_policy: None,
                results_cache_policy: None,
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        let mut last_op2 = None;
        while let Some(op) = op_stream2.message().await.unwrap() {
            last_op2 = Some(op);
        }
        let resp_any2 = match last_op2.unwrap().result.unwrap() {
            operation::Result::Response(a) => a,
            other => panic!("unexpected: {other:?}"),
        };
        let exec_resp2 = ExecuteResponse::decode(resp_any2.value.as_slice()).unwrap();
        assert!(exec_resp2.cached_result);
        assert_eq!(exec.runs.load(Ordering::SeqCst), 1);

        // 6. ActionCache.GetActionResult returns the cached ActionResult directly!
        let mut ac_cli = ActionCacheClient::new(channel);
        let ac_res = ac_cli
            .get_action_result(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(action_digest),
                inline_stdout: true,
                inline_stderr: false,
                inline_output_files: vec!["out.txt".to_owned()],
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ac_res.stdout_raw, b"hello-stdout\n");
        assert!(!ac_res.output_files[0].contents.is_empty());
    }

    #[tokio::test]
    async fn never_caches_nonzero_exit_code() {
        let (endpoint_url, cas, exec) = spawn_test_rbe(1).await;
        let channel = Endpoint::from_shared(endpoint_url)
            .unwrap()
            .connect()
            .await
            .unwrap();

        let cmd = Command {
            arguments: vec!["false".to_owned()],
            ..Default::default()
        };
        let cmd_bytes = Bytes::from(cmd.encode_to_vec());
        let cmd_digest = digest_of(&cmd_bytes);
        cas.put_cas(&cmd_digest, cmd_bytes).await.unwrap();

        let action = Action {
            command_digest: Some(cmd_digest),
            ..Default::default()
        };
        let action_bytes = Bytes::from(action.encode_to_vec());
        let action_digest = digest_of(&action_bytes);
        cas.put_cas(&action_digest, action_bytes).await.unwrap();

        let mut exec_cli = ExecutionClient::new(channel.clone());
        let mut s = exec_cli
            .execute(ExecuteRequest {
                action_digest: Some(action_digest.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        while s.message().await.unwrap().is_some() {}
        assert_eq!(exec.runs.load(Ordering::SeqCst), 1);

        let mut ac_cli = ActionCacheClient::new(channel);
        let ac_err = ac_cli
            .get_action_result(GetActionResultRequest {
                action_digest: Some(action_digest),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(ac_err.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn action_cache_rejects_stale_hit_when_output_tree_or_stdout_blob_evicted() {
        use crate::cas::DiskCasStore;

        struct LargeOutputExecutor {
            runs: AtomicUsize,
        }

        #[async_trait]
        impl ActionExecutor for LargeOutputExecutor {
            async fn execute(&self, _req: ActionExecRequest) -> Result<ActionExecResult> {
                self.runs.fetch_add(1, Ordering::SeqCst);
                let now = SystemTime::now();
                Ok(ActionExecResult {
                    exit_code: 0,
                    stdout: Bytes::from(vec![b'L'; 70 * 1024]),
                    stderr: Bytes::new(),
                    output_files: vec![CollectedOutputFile {
                        path: "out.txt".to_owned(),
                        bytes: Bytes::from_static(b"direct-file"),
                        executable: false,
                    }],
                    output_directories: vec![CollectedOutputDir {
                        path: "dist".to_owned(),
                        files: vec![CollectedOutputFile {
                            path: "dist/nested/bundle.js".to_owned(),
                            bytes: Bytes::from_static(b"nested-tree-artifact"),
                            executable: false,
                        }],
                        symlinks: Vec::new(),
                    }],
                    worker_id: "node:test".to_owned(),
                    input_fetch_start: now,
                    input_fetch_completed: now,
                    exec_start: now,
                    exec_completed: now,
                })
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "cloudbuild-rbe-stale-ac-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cas = Arc::new(DiskCasStore::open(&dir, 64 * 1024 * 1024).unwrap());
        let exec = Arc::new(LargeOutputExecutor {
            runs: AtomicUsize::new(0),
        });
        let gw = Arc::new(RbeGateway::new(
            cas.clone(),
            exec.clone(),
            RouteConstraints::default(),
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = gw.router().serve_with_incoming(incoming).await;
        });

        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();

        let cmd = Command {
            arguments: vec!["build".to_owned()],
            output_files: vec!["out.txt".to_owned()],
            output_directories: vec!["dist".to_owned()],
            ..Default::default()
        };
        let cmd_bytes = Bytes::from(cmd.encode_to_vec());
        let cmd_digest = digest_of(&cmd_bytes);
        cas.put_cas(&cmd_digest, cmd_bytes).await.unwrap();

        let action = Action {
            command_digest: Some(cmd_digest),
            ..Default::default()
        };
        let action_bytes = Bytes::from(action.encode_to_vec());
        let action_digest = digest_of(&action_bytes);
        cas.put_cas(&action_digest, action_bytes).await.unwrap();

        let mut exec_cli = ExecutionClient::new(channel.clone());
        let mut ac_cli = ActionCacheClient::new(channel.clone());

        async fn run_once(
            exec_cli: &mut ExecutionClient<tonic::transport::Channel>,
            ad: &crate::proto::build::bazel::remote::execution::v2::Digest,
        ) -> ExecuteResponse {
            let mut s = exec_cli
                .execute(ExecuteRequest {
                    action_digest: Some(ad.clone()),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let mut last = None;
            while let Some(op) = s.message().await.unwrap() {
                last = Some(op);
            }
            let op = last.unwrap();
            let Some(operation::Result::Response(any)) = op.result else {
                panic!("expected execute response");
            };
            ExecuteResponse::decode(any.value.as_slice()).unwrap()
        }

        // 1. Initial execution populates CAS + ActionCache.
        let r1 = run_once(&mut exec_cli, &action_digest).await;
        assert!(!r1.cached_result);
        assert_eq!(exec.runs.load(Ordering::SeqCst), 1);
        let ar1 = r1.result.unwrap();

        let evict_hash = |hash: &str| {
            let p = dir.join("cas").join(&hash[..2]).join(hash);
            assert!(p.is_file(), "expected CAS blob at {}", p.display());
            std::fs::remove_file(&p).unwrap();
        };

        // 2. Evict nested file blob inside OutputDirectory Tree (while Tree metadata stays!).
        let nested_digest = digest_of(b"nested-tree-artifact");
        evict_hash(&nested_digest.hash);

        let ac_err = ac_cli
            .get_action_result(GetActionResultRequest {
                action_digest: Some(action_digest.clone()),
                ..Default::default()
            })
            .await
            .expect_err("GetActionResult must NOT return stale hit when OutputDirectory file blob is evicted");
        assert_eq!(ac_err.code(), tonic::Code::NotFound);

        let r2 = run_once(&mut exec_cli, &action_digest).await;
        assert!(
            !r2.cached_result,
            "Execute must re-run when OutputDirectory file blob is evicted"
        );
        assert_eq!(exec.runs.load(Ordering::SeqCst), 2);
        assert!(cas.contains_cas(&nested_digest).await.unwrap());

        // 3. Evict root_directory_digest of OutputDirectory.
        let root_dir_digest = ar1.output_directories[0]
            .root_directory_digest
            .as_ref()
            .unwrap()
            .clone();
        evict_hash(&root_dir_digest.hash);

        let ac_err = ac_cli
            .get_action_result(GetActionResultRequest {
                action_digest: Some(action_digest.clone()),
                ..Default::default()
            })
            .await
            .expect_err(
                "GetActionResult must NOT return stale hit when root_directory_digest is evicted",
            );
        assert_eq!(ac_err.code(), tonic::Code::NotFound);

        let r3 = run_once(&mut exec_cli, &action_digest).await;
        assert!(!r3.cached_result);
        assert_eq!(exec.runs.load(Ordering::SeqCst), 3);

        // 4. Evict large non-inlined stdout_digest (>64 KiB).
        let stdout_digest = ar1.stdout_digest.as_ref().unwrap().clone();
        assert!(ar1.stdout_raw.is_empty());
        evict_hash(&stdout_digest.hash);

        let ac_err = ac_cli
            .get_action_result(GetActionResultRequest {
                action_digest: Some(action_digest.clone()),
                ..Default::default()
            })
            .await
            .expect_err("GetActionResult must NOT return stale hit when non-inlined stdout_digest is evicted");
        assert_eq!(ac_err.code(), tonic::Code::NotFound);

        let r4 = run_once(&mut exec_cli, &action_digest).await;
        assert!(!r4.cached_result);
        assert_eq!(exec.runs.load(Ordering::SeqCst), 4);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
