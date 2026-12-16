//! REAPI v2.2 gRPC services (`Capabilities`, `ContentAddressableStorage`, `ByteStream`,
//! `ActionCache`, `Execution`) mounted on a single `tonic` HTTP/2 server.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use bytes::Bytes;
use cloudbuild_protocol::RouteConstraints;
use futures_util::{Stream, StreamExt};
use prost::Message;
use tokio::sync::{RwLock, broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

use crate::cas::{
    CasStore, EMPTY_SHA256, digest_of, sha256_hex, validate_digest, verify_bytes_match_digest,
};
use crate::executor::{
    ActionExecRequest, ActionExecutor, MissingBlobError, collect_directory_tree,
    materialize_input_tree, upload_output_directory,
};
use crate::platform::platform_to_route_constraints;
use crate::proto::build::bazel::remote::execution::v2::{
    Action, ActionCacheUpdateCapabilities, ActionResult, BatchReadBlobsRequest,
    BatchReadBlobsResponse, BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, CacheCapabilities,
    Command, Digest, ExecuteOperationMetadata, ExecuteRequest, ExecuteResponse,
    ExecutedActionMetadata, ExecutionCapabilities, FindMissingBlobsRequest,
    FindMissingBlobsResponse, GetActionResultRequest, GetCapabilitiesRequest, GetTreeRequest,
    GetTreeResponse, OutputFile, ServerCapabilities, Tree, UpdateActionResultRequest,
    WaitExecutionRequest,
    action_cache_server::{ActionCache, ActionCacheServer},
    batch_read_blobs_response, batch_update_blobs_response,
    capabilities_server::{Capabilities, CapabilitiesServer},
    compressor,
    content_addressable_storage_server::{
        ContentAddressableStorage, ContentAddressableStorageServer,
    },
    digest_function,
    execution_server::{Execution, ExecutionServer},
    execution_stage, symlink_absolute_path_strategy,
};
use crate::proto::build::bazel::semver::SemVer;
use crate::proto::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse,
    byte_stream_server::{ByteStream, ByteStreamServer},
};
use crate::proto::google::longrunning::{Operation, operation};
use crate::proto::google::rpc::Status as RpcStatus;

const MAX_GRPC_MSG_BYTES: usize = 64 * 1024 * 1024;
const MAX_BATCH_TOTAL_BYTES: i64 = 4 * 1024 * 1024;
const BYTESTREAM_CHUNK_BYTES: usize = 256 * 1024;
const MAX_INLINE_STDIO_BYTES: usize = 64 * 1024;

const TYPE_URL_EXEC_META: &str =
    "type.googleapis.com/build.bazel.remote.execution.v2.ExecuteOperationMetadata";
const TYPE_URL_EXEC_RESP: &str =
    "type.googleapis.com/build.bazel.remote.execution.v2.ExecuteResponse";

struct OperationEntry {
    latest: Operation,
    tx: broadcast::Sender<Operation>,
}

/// Core REAPI v2.2 gateway state shared across all five gRPC services.
pub struct RbeGateway {
    pub cas: Arc<dyn CasStore>,
    pub executor: Arc<dyn ActionExecutor>,
    pub default_constraints: RouteConstraints,
    op_counter: AtomicU64,
    operations: RwLock<HashMap<String, OperationEntry>>,
}

impl RbeGateway {
    pub fn new(
        cas: Arc<dyn CasStore>,
        executor: Arc<dyn ActionExecutor>,
        default_constraints: RouteConstraints,
    ) -> Self {
        Self {
            cas,
            executor,
            default_constraints,
            op_counter: AtomicU64::new(1),
            operations: RwLock::new(HashMap::new()),
        }
    }

    fn next_operation_name(&self, action_hash: &str) -> String {
        let seq = self.op_counter.fetch_add(1, Ordering::Relaxed);
        let short = &action_hash[..action_hash.len().min(12)];
        format!("operations/cloudbuild-{short}-{seq}")
    }

    async fn publish_operation(&self, op: Operation) {
        let mut guard = self.operations.write().await;
        if let Some(entry) = guard.get_mut(&op.name) {
            entry.latest = op.clone();
            let _ = entry.tx.send(op);
        } else {
            let (tx, _) = broadcast::channel(16);
            let _ = tx.send(op.clone());
            guard.insert(op.name.clone(), OperationEntry { latest: op, tx });
        }
        // Keep bounded memory for completed operations.
        if guard.len() > 2048 {
            let done_keys: Vec<String> = guard
                .iter()
                .filter(|(_, v)| v.latest.done)
                .take(512)
                .map(|(k, _)| k.clone())
                .collect();
            for k in done_keys {
                guard.remove(&k);
            }
        }
    }

    /// Build a `tonic` router with all five REAPI v2.2 gRPC services registered.
    pub fn router(self: Arc<Self>) -> tonic::transport::server::Router {
        tonic::transport::Server::builder()
            .add_service(
                CapabilitiesServer::new(RbeService(self.clone()))
                    .max_decoding_message_size(MAX_GRPC_MSG_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MSG_BYTES),
            )
            .add_service(
                ContentAddressableStorageServer::new(RbeService(self.clone()))
                    .max_decoding_message_size(MAX_GRPC_MSG_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MSG_BYTES),
            )
            .add_service(
                ByteStreamServer::new(RbeService(self.clone()))
                    .max_decoding_message_size(MAX_GRPC_MSG_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MSG_BYTES),
            )
            .add_service(
                ActionCacheServer::new(RbeService(self.clone()))
                    .max_decoding_message_size(MAX_GRPC_MSG_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MSG_BYTES),
            )
            .add_service(
                ExecutionServer::new(RbeService(self))
                    .max_decoding_message_size(MAX_GRPC_MSG_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MSG_BYTES),
            )
    }
}

/// Serve the REAPI v2.2 gRPC gateway until shutdown.
pub async fn serve_rbe(addr: SocketAddr, gateway: Arc<RbeGateway>) -> Result<()> {
    info!(%addr, "cloudbuild REAPI v2.2 RBE gateway listening");
    gateway.router().serve(addr).await?;
    Ok(())
}

/// Thin cloneable handle implementing the five `tonic` traits.
#[derive(Clone)]
pub struct RbeService(pub Arc<RbeGateway>);

fn ok_rpc_status() -> RpcStatus {
    RpcStatus {
        code: 0,
        message: String::new(),
        details: Vec::new(),
    }
}

fn err_rpc_status(code: i32, message: impl Into<String>) -> RpcStatus {
    RpcStatus {
        code,
        message: message.into(),
        details: Vec::new(),
    }
}

fn to_proto_timestamp(t: SystemTime) -> prost_types::Timestamp {
    let dur = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    prost_types::Timestamp {
        seconds: dur.as_secs() as i64,
        nanos: dur.subsec_nanos() as i32,
    }
}

fn pack_any<M: Message>(type_url: &str, msg: &M) -> prost_types::Any {
    prost_types::Any {
        type_url: type_url.to_owned(),
        value: msg.encode_to_vec(),
    }
}

fn make_stage_operation(
    name: &str,
    stage: execution_stage::Value,
    action_digest: &Digest,
) -> Operation {
    let meta = ExecuteOperationMetadata {
        stage: stage as i32,
        action_digest: Some(action_digest.clone()),
        stdout_stream_name: String::new(),
        stderr_stream_name: String::new(),
        digest_function: digest_function::Value::Sha256 as i32,
    };
    Operation {
        name: name.to_owned(),
        metadata: Some(pack_any(TYPE_URL_EXEC_META, &meta)),
        done: false,
        result: None,
    }
}

fn make_done_operation(
    name: &str,
    action_digest: &Digest,
    exec_resp: ExecuteResponse,
) -> Operation {
    let meta = ExecuteOperationMetadata {
        stage: execution_stage::Value::Completed as i32,
        action_digest: Some(action_digest.clone()),
        stdout_stream_name: String::new(),
        stderr_stream_name: String::new(),
        digest_function: digest_function::Value::Sha256 as i32,
    };
    Operation {
        name: name.to_owned(),
        metadata: Some(pack_any(TYPE_URL_EXEC_META, &meta)),
        done: true,
        result: Some(operation::Result::Response(pack_any(
            TYPE_URL_EXEC_RESP,
            &exec_resp,
        ))),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct PreconditionViolation {
    #[prost(string, tag = "1")]
    r#type: String,
    #[prost(string, tag = "2")]
    subject: String,
    #[prost(string, tag = "3")]
    description: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PreconditionFailure {
    #[prost(message, repeated, tag = "1")]
    violations: Vec<PreconditionViolation>,
}

const TYPE_URL_PRECONDITION_FAILURE: &str = "type.googleapis.com/google.rpc.PreconditionFailure";

fn make_missing_blob_operation(
    name: &str,
    action_digest: &Digest,
    missing_digest: &Digest,
    label: &str,
) -> Operation {
    let meta = ExecuteOperationMetadata {
        stage: execution_stage::Value::Completed as i32,
        action_digest: Some(action_digest.clone()),
        stdout_stream_name: String::new(),
        stderr_stream_name: String::new(),
        digest_function: digest_function::Value::Sha256 as i32,
    };
    let failure = PreconditionFailure {
        violations: vec![PreconditionViolation {
            r#type: "MISSING".to_owned(),
            subject: format!(
                "blobs/{}/{}",
                missing_digest.hash, missing_digest.size_bytes
            ),
            description: format!("missing CAS blob ({label})"),
        }],
    };
    let status = RpcStatus {
        code: 9, // FAILED_PRECONDITION
        message: format!(
            "missing CAS blob {}/{} ({label})",
            missing_digest.hash, missing_digest.size_bytes
        ),
        details: vec![pack_any(TYPE_URL_PRECONDITION_FAILURE, &failure)],
    };
    Operation {
        name: name.to_owned(),
        metadata: Some(pack_any(TYPE_URL_EXEC_META, &meta)),
        done: true,
        result: Some(operation::Result::Error(status)),
    }
}

fn make_error_operation(name: &str, action_digest: &Digest, code: i32, msg: String) -> Operation {
    let meta = ExecuteOperationMetadata {
        stage: execution_stage::Value::Completed as i32,
        action_digest: Some(action_digest.clone()),
        stdout_stream_name: String::new(),
        stderr_stream_name: String::new(),
        digest_function: digest_function::Value::Sha256 as i32,
    };
    Operation {
        name: name.to_owned(),
        metadata: Some(pack_any(TYPE_URL_EXEC_META, &meta)),
        done: true,
        result: Some(operation::Result::Error(err_rpc_status(code, msg))),
    }
}

/// Parse ByteStream read resource name: `[instance/]blobs/{hash}/{size}`.
pub fn parse_bytestream_read_resource(resource_name: &str) -> Result<Digest, Status> {
    let parts: Vec<&str> = resource_name.split('/').collect();
    for i in 0..parts.len() {
        if parts[i] == "blobs" && i + 2 < parts.len() {
            let hash = parts[i + 1].to_ascii_lowercase();
            let size_bytes = parts[i + 2]
                .parse::<i64>()
                .map_err(|_| Status::invalid_argument("invalid blob size in resource_name"))?;
            let digest = Digest { hash, size_bytes };
            validate_digest(&digest).map_err(|e| Status::invalid_argument(e.to_string()))?;
            return Ok(digest);
        }
    }
    Err(Status::invalid_argument(format!(
        "unrecognized ByteStream read resource_name: {resource_name:?}"
    )))
}

/// Parse ByteStream write resource name: `[instance/]uploads/{uuid}/blobs/{hash}/{size}[/...]`.
pub fn parse_bytestream_write_resource(resource_name: &str) -> Result<Digest, Status> {
    let parts: Vec<&str> = resource_name.split('/').collect();
    for i in 0..parts.len() {
        if parts[i] == "uploads" && i + 4 < parts.len() && parts[i + 2] == "blobs" {
            let hash = parts[i + 3].to_ascii_lowercase();
            let size_bytes = parts[i + 4].parse::<i64>().map_err(|_| {
                Status::invalid_argument("invalid blob size in write resource_name")
            })?;
            let digest = Digest { hash, size_bytes };
            validate_digest(&digest).map_err(|e| Status::invalid_argument(e.to_string()))?;
            return Ok(digest);
        }
    }
    Err(Status::invalid_argument(format!(
        "unrecognized ByteStream write resource_name: {resource_name:?}"
    )))
}

// =========================================================================
// 1. Capabilities
// =========================================================================

#[tonic::async_trait]
impl Capabilities for RbeService {
    async fn get_capabilities(
        &self,
        _request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        Ok(Response::new(ServerCapabilities {
            cache_capabilities: Some(CacheCapabilities {
                digest_functions: vec![digest_function::Value::Sha256 as i32],
                action_cache_update_capabilities: Some(ActionCacheUpdateCapabilities {
                    update_enabled: true,
                }),
                cache_priority_capabilities: None,
                max_batch_total_size_bytes: MAX_BATCH_TOTAL_BYTES,
                symlink_absolute_path_strategy: symlink_absolute_path_strategy::Value::Allowed
                    as i32,
                supported_compressors: vec![compressor::Value::Identity as i32],
                supported_batch_update_compressors: vec![compressor::Value::Identity as i32],
            }),
            execution_capabilities: Some(ExecutionCapabilities {
                digest_function: digest_function::Value::Sha256 as i32,
                exec_enabled: true,
                execution_priority_capabilities: None,
                supported_node_properties: Vec::new(),
                digest_functions: vec![digest_function::Value::Sha256 as i32],
            }),
            deprecated_api_version: None,
            low_api_version: Some(SemVer {
                major: 2,
                minor: 0,
                patch: 0,
                prerelease: String::new(),
            }),
            high_api_version: Some(SemVer {
                major: 2,
                minor: 2,
                patch: 0,
                prerelease: String::new(),
            }),
        }))
    }
}

// =========================================================================
// 2. ContentAddressableStorage
// =========================================================================

#[tonic::async_trait]
impl ContentAddressableStorage for RbeService {
    type GetTreeStream = Pin<Box<dyn Stream<Item = Result<GetTreeResponse, Status>> + Send>>;

    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        let req = request.into_inner();
        let cas = Arc::clone(&self.0.cas);
        let results = futures_util::stream::iter(req.blob_digests)
            .map(|d| {
                let cas = Arc::clone(&cas);
                async move {
                    if d.size_bytes == 0 && d.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
                        return (d, true);
                    }
                    // If a remote cache tier is transiently unavailable, report the blob as
                    // missing so Bazel uploads it directly into L1 local disk (self-healing).
                    let exists = cas.contains_cas(&d).await.unwrap_or(false);
                    (d, exists)
                }
            })
            .buffer_unordered(64)
            .collect::<Vec<_>>()
            .await;

        let missing: Vec<Digest> = results
            .into_iter()
            .filter_map(|(d, exists)| (!exists).then_some(d))
            .collect();
        debug!(missing_count = missing.len(), "CAS.FindMissingBlobs");
        Ok(Response::new(FindMissingBlobsResponse {
            missing_blob_digests: missing,
        }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let req = request.into_inner();
        let cas = Arc::clone(&self.0.cas);
        let responses = futures_util::stream::iter(req.requests)
            .map(|item| {
                let cas = Arc::clone(&cas);
                async move {
                    let Some(digest) = item.digest else {
                        return batch_update_blobs_response::Response {
                            digest: None,
                            status: Some(err_rpc_status(3, "missing digest")),
                        };
                    };
                    if item.compressor != 0 {
                        return batch_update_blobs_response::Response {
                            digest: Some(digest),
                            status: Some(err_rpc_status(
                                12,
                                "only IDENTITY compression is supported",
                            )),
                        };
                    }
                    let status = match cas.put_cas(&digest, Bytes::from(item.data)).await {
                        Ok(()) => ok_rpc_status(),
                        Err(e) => err_rpc_status(3, e.to_string()),
                    };
                    batch_update_blobs_response::Response {
                        digest: Some(digest),
                        status: Some(status),
                    }
                }
            })
            .buffered(32)
            .collect::<Vec<_>>()
            .await;

        Ok(Response::new(BatchUpdateBlobsResponse { responses }))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        let req = request.into_inner();
        let cas = Arc::clone(&self.0.cas);
        let responses = futures_util::stream::iter(req.digests)
            .map(|digest| {
                let cas = Arc::clone(&cas);
                async move {
                    match cas.get_cas(&digest).await {
                        Ok(Some(data)) => batch_read_blobs_response::Response {
                            digest: Some(digest),
                            data: data.to_vec(),
                            status: Some(ok_rpc_status()),
                            compressor: compressor::Value::Identity as i32,
                        },
                        Ok(None) => batch_read_blobs_response::Response {
                            digest: Some(digest),
                            data: Vec::new(),
                            status: Some(err_rpc_status(5, "blob not found")),
                            compressor: compressor::Value::Identity as i32,
                        },
                        Err(e) => batch_read_blobs_response::Response {
                            digest: Some(digest),
                            data: Vec::new(),
                            status: Some(err_rpc_status(13, e.to_string())),
                            compressor: compressor::Value::Identity as i32,
                        },
                    }
                }
            })
            .buffered(32)
            .collect::<Vec<_>>()
            .await;

        Ok(Response::new(BatchReadBlobsResponse { responses }))
    }

    async fn get_tree(
        &self,
        request: Request<GetTreeRequest>,
    ) -> Result<Response<Self::GetTreeStream>, Status> {
        let req = request.into_inner();
        let root_digest = req
            .root_digest
            .ok_or_else(|| Status::invalid_argument("missing root_digest"))?;
        let dirs = collect_directory_tree(self.0.cas.as_ref(), &root_digest)
            .await
            .map_err(|e| Status::not_found(e.to_string()))?;

        let (tx, rx) = mpsc::channel(8);
        let page_size = if req.page_size > 0 {
            req.page_size as usize
        } else {
            64
        };
        tokio::spawn(async move {
            for chunk in dirs.chunks(page_size) {
                if tx
                    .send(Ok(GetTreeResponse {
                        directories: chunk.to_vec(),
                        next_page_token: String::new(),
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

// =========================================================================
// 3. ByteStream
// =========================================================================

#[tonic::async_trait]
impl ByteStream for RbeService {
    type ReadStream = Pin<Box<dyn Stream<Item = Result<ReadResponse, Status>> + Send>>;

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        let req = request.into_inner();
        if req.read_offset < 0 || req.read_limit < 0 {
            return Err(Status::out_of_range("negative read_offset or read_limit"));
        }
        let digest = parse_bytestream_read_resource(&req.resource_name)?;
        let data = self
            .0
            .cas
            .get_cas(&digest)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found(format!("blob {} not found", digest.hash)))?;

        let offset = req.read_offset as usize;
        if offset > data.len() {
            return Err(Status::out_of_range("read_offset exceeds blob size"));
        }
        let end = if req.read_limit == 0 {
            data.len()
        } else {
            (offset.saturating_add(req.read_limit as usize)).min(data.len())
        };
        let slice = data.slice(offset..end);

        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            if slice.is_empty() {
                let _ = tx.send(Ok(ReadResponse { data: Vec::new() })).await;
                return;
            }
            let mut pos = 0;
            while pos < slice.len() {
                let next = (pos + BYTESTREAM_CHUNK_BYTES).min(slice.len());
                if tx
                    .send(Ok(ReadResponse {
                        data: slice[pos..next].to_vec(),
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
                pos = next;
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let mut stream = request.into_inner();
        let mut expected_digest: Option<Digest> = None;
        let mut buf: Vec<u8> = Vec::new();
        let mut finished = false;

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res?;
            if !chunk.resource_name.is_empty() && expected_digest.is_none() {
                let d = parse_bytestream_write_resource(&chunk.resource_name)?;
                // REAPI v2.2: only short-circuit if the blob is already committed in fast local
                // CAS. If it only existed remotely (or after a PreconditionFailure retry), accept
                // the upload so L1 local disk has an authoritative copy for immediate execution.
                if chunk.write_offset == 0
                    && self.0.cas.contains_cas_local(&d).await.unwrap_or(false)
                {
                    return Ok(Response::new(WriteResponse {
                        committed_size: d.size_bytes,
                    }));
                }
                expected_digest = Some(d);
            }
            if chunk.write_offset != buf.len() as i64 {
                return Err(Status::invalid_argument(format!(
                    "out-of-order ByteStream write_offset: expected {}, got {}",
                    buf.len(),
                    chunk.write_offset
                )));
            }
            buf.extend_from_slice(&chunk.data);
            if chunk.finish_write {
                finished = true;
                break;
            }
        }

        if !finished {
            return Err(Status::invalid_argument(
                "ByteStream.Write ended without finish_write=true",
            ));
        }

        let digest = expected_digest
            .ok_or_else(|| Status::invalid_argument("missing resource_name in ByteStream.Write"))?;
        let committed_size = buf.len() as i64;
        verify_bytes_match_digest(&digest, &buf)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        self.0
            .cas
            .put_cas(&digest, Bytes::from(buf))
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let digest = parse_bytestream_write_resource(&request.into_inner().resource_name)?;
        let exists = self
            .0
            .cas
            .contains_cas(&digest)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if exists {
            Ok(Response::new(QueryWriteStatusResponse {
                committed_size: digest.size_bytes,
                complete: true,
            }))
        } else {
            // Per REAPI v2.2 & ByteStream spec: report 0 committed bytes (incomplete) so Bazel
            // cleanly starts/retries from offset 0 instead of failing the build with Exit 34 NOT_FOUND.
            Ok(Response::new(QueryWriteStatusResponse {
                committed_size: 0,
                complete: false,
            }))
        }
    }
}

/// Verify that every CAS blob referenced by a cached [`ActionResult`] still exists:
/// direct `output_files`, `output_directories` (`tree_digest`, `root_directory_digest`, and every
/// file/directory blob referenced inside the `Tree`), and non-inlined `stdout`/`stderr` blobs.
async fn action_result_outputs_complete(cas: &dyn CasStore, result: &ActionResult) -> Result<bool> {
    let mut needed: Vec<Digest> = Vec::new();
    let mut seen: std::collections::HashSet<(String, i64)> = std::collections::HashSet::new();
    let mut push_needed = |d: &Digest| {
        if d.size_bytes == 0 && d.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
            return;
        }
        let key = (d.hash.to_ascii_lowercase(), d.size_bytes);
        if seen.insert(key) {
            needed.push(d.clone());
        }
    };

    for f in &result.output_files {
        if let Some(d) = &f.digest {
            push_needed(d);
        }
    }

    for dir in &result.output_directories {
        if let Some(rd) = &dir.root_directory_digest {
            push_needed(rd);
        }
        if let Some(td) = &dir.tree_digest {
            let Some(tree_bytes) = cas.get_cas(td).await? else {
                return Ok(false);
            };
            let Ok(tree) = Tree::decode(tree_bytes.as_ref()) else {
                return Ok(false);
            };
            for d in tree.root.iter().chain(tree.children.iter()) {
                for f in &d.files {
                    if let Some(fd) = &f.digest {
                        push_needed(fd);
                    }
                }
                if dir.root_directory_digest.is_some() {
                    for sub in &d.directories {
                        if let Some(sd) = &sub.digest {
                            push_needed(sd);
                        }
                    }
                }
            }
        }
    }

    if result.stdout_raw.is_empty()
        && let Some(sd) = &result.stdout_digest
        && sd.size_bytes > 0
    {
        push_needed(sd);
    }
    if result.stderr_raw.is_empty()
        && let Some(sd) = &result.stderr_digest
        && sd.size_bytes > 0
    {
        push_needed(sd);
    }

    if needed.is_empty() {
        return Ok(true);
    }
    let missing = cas.find_missing(needed).await?;
    Ok(missing.is_empty())
}

// =========================================================================
// 4. ActionCache
// =========================================================================

#[tonic::async_trait]
impl ActionCache for RbeService {
    async fn get_action_result(
        &self,
        request: Request<GetActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let req = request.into_inner();
        let digest = req
            .action_digest
            .ok_or_else(|| Status::invalid_argument("missing action_digest"))?;
        validate_digest(&digest).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let raw = self
            .0
            .cas
            .get_ac(&digest.hash)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("action result not cached"))?;

        let mut result = ActionResult::decode(raw.as_ref())
            .map_err(|e| Status::internal(format!("corrupt ActionResult in AC: {e}")))?;

        // Verify all declared output files, OutputDirectory tree blobs, and non-inlined stdio
        // blobs still exist in CAS (Spock `cache_hit_outputs_exist`).
        let complete = action_result_outputs_complete(self.0.cas.as_ref(), &result)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        if !complete {
            warn!(
                action = %digest.hash,
                "rejecting stale ActionCache hit with missing CAS blobs"
            );
            return Err(Status::not_found("cached action outputs missing from CAS"));
        }

        if req.inline_stdout
            && result.stdout_raw.is_empty()
            && let Some(sd) = &result.stdout_digest
            && let Ok(Some(bytes)) = self.0.cas.get_cas(sd).await
        {
            result.stdout_raw = bytes.to_vec();
        }
        if req.inline_stderr
            && result.stderr_raw.is_empty()
            && let Some(sd) = &result.stderr_digest
            && let Ok(Some(bytes)) = self.0.cas.get_cas(sd).await
        {
            result.stderr_raw = bytes.to_vec();
        }
        if !req.inline_output_files.is_empty() {
            for f in &mut result.output_files {
                if req.inline_output_files.iter().any(|p| p == &f.path)
                    && f.contents.is_empty()
                    && let Some(fd) = &f.digest
                    && let Ok(Some(bytes)) = self.0.cas.get_cas(fd).await
                {
                    f.contents = bytes.to_vec();
                }
            }
        }

        Ok(Response::new(result))
    }

    async fn update_action_result(
        &self,
        request: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let req = request.into_inner();
        let digest = req
            .action_digest
            .ok_or_else(|| Status::invalid_argument("missing action_digest"))?;
        validate_digest(&digest).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let action_result = req
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action_result"))?;

        // Enforce Spock `no_poisoned_action_cache`: never store failed actions.
        if action_result.exit_code != 0 {
            return Err(Status::invalid_argument(
                "refusing to cache non-zero exit_code ActionResult",
            ));
        }

        let encoded = Bytes::from(action_result.encode_to_vec());
        self.0
            .cas
            .put_ac(&digest.hash, encoded)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(action_result))
    }
}

// =========================================================================
// 5. Execution
// =========================================================================

#[tonic::async_trait]
impl Execution for RbeService {
    type ExecuteStream = Pin<Box<dyn Stream<Item = Result<Operation, Status>> + Send>>;
    type WaitExecutionStream = Pin<Box<dyn Stream<Item = Result<Operation, Status>> + Send>>;

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        let req = request.into_inner();
        let action_digest = req
            .action_digest
            .ok_or_else(|| Status::invalid_argument("missing action_digest"))?;
        validate_digest(&action_digest).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let op_name = self.0.next_operation_name(&action_digest.hash);
        let gw = self.0.clone();
        let (tx, rx) = mpsc::channel(16);

        tokio::spawn(async move {
            run_execute_pipeline(gw, op_name, action_digest, req.skip_cache_lookup, tx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn wait_execution(
        &self,
        request: Request<WaitExecutionRequest>,
    ) -> Result<Response<Self::WaitExecutionStream>, Status> {
        let name = request.into_inner().name;
        let (latest, mut rx_bcast) = {
            let guard = self.0.operations.read().await;
            let entry = guard
                .get(&name)
                .ok_or_else(|| Status::not_found(format!("unknown operation {name:?}")))?;
            (entry.latest.clone(), entry.tx.subscribe())
        };

        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let already_done = latest.done;
            if tx.send(Ok(latest)).await.is_err() || already_done {
                return;
            }
            while let Ok(op) = rx_bcast.recv().await {
                let done = op.done;
                if tx.send(Ok(op)).await.is_err() || done {
                    break;
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

async fn run_execute_pipeline(
    gw: Arc<RbeGateway>,
    op_name: String,
    action_digest: Digest,
    skip_cache_lookup: bool,
    tx: mpsc::Sender<Result<Operation, Status>>,
) {
    let emit =
        |op: Operation, gw: &Arc<RbeGateway>, tx: &mpsc::Sender<Result<Operation, Status>>| {
            let gw = gw.clone();
            let tx = tx.clone();
            async move {
                gw.publish_operation(op.clone()).await;
                let _ = tx.send(Ok(op)).await;
            }
        };

    let queued_at = SystemTime::now();

    // 1. Optional ActionCache check.
    if !skip_cache_lookup {
        emit(
            make_stage_operation(&op_name, execution_stage::Value::CacheCheck, &action_digest),
            &gw,
            &tx,
        )
        .await;

        if let Ok(Some(ac_bytes)) = gw.cas.get_ac(&action_digest.hash).await
            && let Ok(cached_result) = ActionResult::decode(ac_bytes.as_ref())
        {
            let outputs_ok = action_result_outputs_complete(gw.cas.as_ref(), &cached_result)
                .await
                .unwrap_or(false);
            if outputs_ok {
                info!(action = %action_digest.hash, "RBE ActionCache HIT");
                let done = make_done_operation(
                    &op_name,
                    &action_digest,
                    ExecuteResponse {
                        result: Some(cached_result),
                        cached_result: true,
                        status: Some(ok_rpc_status()),
                        server_logs: HashMap::new(),
                        message: "ActionCache hit".to_owned(),
                    },
                );
                emit(done, &gw, &tx).await;
                return;
            }
        }
    }

    // 2. Fetch Action & Command from CAS.
    emit(
        make_stage_operation(&op_name, execution_stage::Value::Queued, &action_digest),
        &gw,
        &tx,
    )
    .await;

    let action_bytes = match gw.cas.get_cas(&action_digest).await {
        Ok(Some(b)) => b,
        Ok(None) => {
            gw.cas.invalidate_cas(&action_digest).await;
            emit(
                make_missing_blob_operation(&op_name, &action_digest, &action_digest, "Action"),
                &gw,
                &tx,
            )
            .await;
            return;
        }
        Err(e) => {
            emit(
                make_error_operation(&op_name, &action_digest, 14, e.to_string()),
                &gw,
                &tx,
            )
            .await;
            return;
        }
    };

    let action = match Action::decode(action_bytes.as_ref()) {
        Ok(a) => a,
        Err(e) => {
            emit(
                make_error_operation(
                    &op_name,
                    &action_digest,
                    3,
                    format!("invalid Action protobuf: {e}"),
                ),
                &gw,
                &tx,
            )
            .await;
            return;
        }
    };

    let Some(cmd_digest) = action.command_digest.clone() else {
        emit(
            make_error_operation(
                &op_name,
                &action_digest,
                3,
                "Action missing command_digest".to_owned(),
            ),
            &gw,
            &tx,
        )
        .await;
        return;
    };

    let cmd_bytes = match gw.cas.get_cas(&cmd_digest).await {
        Ok(Some(b)) => b,
        Ok(None) => {
            gw.cas.invalidate_cas(&cmd_digest).await;
            emit(
                make_missing_blob_operation(&op_name, &action_digest, &cmd_digest, "Command"),
                &gw,
                &tx,
            )
            .await;
            return;
        }
        Err(e) => {
            emit(
                make_error_operation(&op_name, &action_digest, 14, e.to_string()),
                &gw,
                &tx,
            )
            .await;
            return;
        }
    };

    let command = match Command::decode(cmd_bytes.as_ref()) {
        Ok(c) => c,
        Err(e) => {
            emit(
                make_error_operation(
                    &op_name,
                    &action_digest,
                    3,
                    format!("invalid Command protobuf: {e}"),
                ),
                &gw,
                &tx,
            )
            .await;
            return;
        }
    };

    if command.arguments.is_empty() {
        emit(
            make_error_operation(
                &op_name,
                &action_digest,
                3,
                "Command.arguments must be non-empty".to_owned(),
            ),
            &gw,
            &tx,
        )
        .await;
        return;
    }

    // 3. Materialize input_root_digest from CAS.
    let root_digest = action.input_root_digest.clone().unwrap_or(Digest {
        hash: EMPTY_SHA256.to_owned(),
        size_bytes: 0,
    });
    let input_tree = match materialize_input_tree(gw.cas.as_ref(), &root_digest).await {
        Ok(t) => t,
        Err(e) => {
            let op = if let Some(missing) = e.downcast_ref::<MissingBlobError>() {
                gw.cas.invalidate_cas(&missing.digest).await;
                make_missing_blob_operation(
                    &op_name,
                    &action_digest,
                    &missing.digest,
                    &missing.label,
                )
            } else {
                make_error_operation(&op_name, &action_digest, 14, e.to_string())
            };
            emit(op, &gw, &tx).await;
            return;
        }
    };

    // 4. Map Platform -> RouteConstraints and execute on the CloudBuild Mesh.
    let constraints = platform_to_route_constraints(
        action.platform.as_ref(),
        command.platform.as_ref(),
        &gw.default_constraints,
    );

    let env: BTreeMap<String, String> = command
        .environment_variables
        .into_iter()
        .map(|ev| (ev.name, ev.value))
        .collect();
    let timeout = action.timeout.and_then(|d| {
        if d.seconds > 0 || d.nanos > 0 {
            Some(Duration::new(
                d.seconds.max(0) as u64,
                d.nanos.max(0) as u32,
            ))
        } else {
            None
        }
    });

    emit(
        make_stage_operation(&op_name, execution_stage::Value::Executing, &action_digest),
        &gw,
        &tx,
    )
    .await;

    let worker_start = SystemTime::now();
    let exec_req = ActionExecRequest {
        action_hash: action_digest.hash.clone(),
        command_args: command.arguments,
        env,
        working_dir: command.working_directory,
        input_tree,
        output_files: command.output_files,
        output_directories: command.output_directories,
        output_paths: command.output_paths,
        constraints,
        timeout,
    };

    let exec_res = match gw.executor.execute(exec_req).await {
        Ok(r) => r,
        Err(e) => {
            warn!(action = %action_digest.hash, err = %e, "RBE execution failed");
            emit(
                make_error_operation(&op_name, &action_digest, 14, e.to_string()),
                &gw,
                &tx,
            )
            .await;
            return;
        }
    };

    // 5. Upload stdout, stderr, and all output files/directories to R2 CAS BEFORE ActionCache commit.
    let upload_start = SystemTime::now();

    let stdout_digest = digest_of(&exec_res.stdout);
    let stderr_digest = digest_of(&exec_res.stderr);
    if let Err(e) = gw
        .cas
        .put_cas(&stdout_digest, exec_res.stdout.clone())
        .await
    {
        emit(
            make_error_operation(
                &op_name,
                &action_digest,
                13,
                format!("failed to store stdout in CAS: {e}"),
            ),
            &gw,
            &tx,
        )
        .await;
        return;
    }
    if let Err(e) = gw
        .cas
        .put_cas(&stderr_digest, exec_res.stderr.clone())
        .await
    {
        emit(
            make_error_operation(
                &op_name,
                &action_digest,
                13,
                format!("failed to store stderr in CAS: {e}"),
            ),
            &gw,
            &tx,
        )
        .await;
        return;
    }

    let mut proto_output_files = Vec::with_capacity(exec_res.output_files.len());
    for f in exec_res.output_files {
        let d = digest_of(&f.bytes);
        if let Err(e) = gw.cas.put_cas(&d, f.bytes.clone()).await {
            emit(
                make_error_operation(
                    &op_name,
                    &action_digest,
                    13,
                    format!("failed to store output file {:?} in CAS: {e}", f.path),
                ),
                &gw,
                &tx,
            )
            .await;
            return;
        }
        proto_output_files.push(OutputFile {
            path: f.path,
            digest: Some(d),
            is_executable: f.executable,
            contents: Vec::new(),
            node_properties: None,
        });
    }

    let mut proto_output_dirs = Vec::with_capacity(exec_res.output_directories.len());
    for dir in &exec_res.output_directories {
        match upload_output_directory(gw.cas.as_ref(), dir).await {
            Ok(od) => proto_output_dirs.push(od),
            Err(e) => {
                emit(
                    make_error_operation(
                        &op_name,
                        &action_digest,
                        13,
                        format!(
                            "failed to store output directory {:?} in CAS: {e}",
                            dir.path
                        ),
                    ),
                    &gw,
                    &tx,
                )
                .await;
                return;
            }
        }
    }

    let upload_completed = SystemTime::now();
    let worker_completed = SystemTime::now();

    let stdout_raw = if exec_res.stdout.len() <= MAX_INLINE_STDIO_BYTES {
        exec_res.stdout.to_vec()
    } else {
        Vec::new()
    };
    let stderr_raw = if exec_res.stderr.len() <= MAX_INLINE_STDIO_BYTES {
        exec_res.stderr.to_vec()
    } else {
        Vec::new()
    };

    let action_result = ActionResult {
        output_files: proto_output_files,
        output_directories: proto_output_dirs,
        exit_code: exec_res.exit_code,
        stdout_raw,
        stdout_digest: Some(stdout_digest),
        stderr_raw,
        stderr_digest: Some(stderr_digest),
        execution_metadata: Some(ExecutedActionMetadata {
            worker: exec_res.worker_id.clone(),
            queued_timestamp: Some(to_proto_timestamp(queued_at)),
            worker_start_timestamp: Some(to_proto_timestamp(worker_start)),
            worker_completed_timestamp: Some(to_proto_timestamp(worker_completed)),
            input_fetch_start_timestamp: Some(to_proto_timestamp(exec_res.input_fetch_start)),
            input_fetch_completed_timestamp: Some(to_proto_timestamp(
                exec_res.input_fetch_completed,
            )),
            execution_start_timestamp: Some(to_proto_timestamp(exec_res.exec_start)),
            execution_completed_timestamp: Some(to_proto_timestamp(exec_res.exec_completed)),
            output_upload_start_timestamp: Some(to_proto_timestamp(upload_start)),
            output_upload_completed_timestamp: Some(to_proto_timestamp(upload_completed)),
            auxiliary_metadata: Vec::new(),
            virtual_execution_duration: None,
        }),
        output_file_symlinks: Vec::new(),
        output_directory_symlinks: Vec::new(),
        output_symlinks: Vec::new(),
    };

    // 6. Commit ActionCache ONLY if exit_code == 0 and !do_not_cache (Spock `no_poisoned_action_cache`).
    if exec_res.exit_code == 0 && !action.do_not_cache {
        let encoded = Bytes::from(action_result.encode_to_vec());
        if let Err(e) = gw.cas.put_ac(&action_digest.hash, encoded).await {
            warn!(action = %action_digest.hash, err = %e, "ActionCache PUT failed (continuing)");
        }
    }

    info!(
        action = %action_digest.hash,
        worker = %exec_res.worker_id,
        exit_code = exec_res.exit_code,
        outputs = action_result.output_files.len() + action_result.output_directories.len(),
        "RBE Execute completed"
    );

    let done = make_done_operation(
        &op_name,
        &action_digest,
        ExecuteResponse {
            result: Some(action_result),
            cached_result: false,
            status: Some(ok_rpc_status()),
            server_logs: HashMap::new(),
            message: format!("executed on {}", exec_res.worker_id),
        },
    );
    emit(done, &gw, &tx).await;
}

/// Convenience helper for callers computing SHA-256 hex.
pub fn compute_sha256_hex(data: &[u8]) -> String {
    sha256_hex(data)
}
