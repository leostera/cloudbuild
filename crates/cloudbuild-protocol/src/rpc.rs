use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{ContentHash, Manifest, RelPath, WorkspaceId};

pub mod methods {
    pub const HOST_INFO: &str = "host.info";
    pub const WORKSPACE_DIFF: &str = "workspace.diff";
    pub const BLOB_PUT: &str = "blob.put";
    pub const BLOB_FETCH_PACKS: &str = "blob.fetch_packs";
    pub const WORKSPACE_APPLY: &str = "workspace.apply";
    pub const EXEC_RUN: &str = "exec.run";
    pub const EXEC_CANCEL: &str = "exec.cancel";
    pub const EXEC_OUTPUT: &str = "exec.output";
    pub const EXEC_STATE: &str = "exec.state";
    pub const ARTIFACT_GET: &str = "artifact.get";
}

pub mod error_codes {
    pub const PARSE_ERROR: i32 = -32700;
    pub const INVALID_REQUEST: i32 = -32600;
    pub const METHOD_NOT_FOUND: i32 = -32601;
    pub const INVALID_PARAMS: i32 = -32602;
    pub const INTERNAL_ERROR: i32 = -32603;

    pub const HASH_MISMATCH: i32 = -32001;
    pub const BLOB_MISSING: i32 = -32002;
    pub const ARTIFACT_NOT_FOUND: i32 = -32003;
    pub const BUILD_FAILED_TO_SPAWN: i32 = -32004;
    pub const STREAM_ERROR: i32 = -32005;
}

/// Content digest functions aligned with Bazel REAPI v2.2 (`DigestFunction.Value`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DigestFunction {
    Blake3,
    Sha256,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    Number(u64),
    String(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: RequestId,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl JsonRpcRequest {
    pub fn new(
        id: u64,
        method: impl Into<String>,
        params: impl Serialize,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self {
            jsonrpc: "2.0".to_owned(),
            id: RequestId::Number(id),
            method: method.into(),
            params: serde_json::to_value(params)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl JsonRpcNotification {
    pub fn new(
        method: impl Into<String>,
        params: impl Serialize,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self {
            jsonrpc: "2.0".to_owned(),
            method: method.into(),
            params: serde_json::to_value(params)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl JsonRpcError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: RequestId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    pub fn ok(id: RequestId, result: impl Serialize) -> Result<Self, serde_json::Error> {
        Ok(Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: Some(serde_json::to_value(result)?),
            error: None,
        })
    }

    pub fn err(id: RequestId, error: JsonRpcError) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

/// Discriminated incoming JSON-RPC 2.0 text frame.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonRpcMessage {
    Request(JsonRpcRequest),
    Notification(JsonRpcNotification),
    Response(JsonRpcResponse),
}

impl JsonRpcMessage {
    pub fn parse_str(text: &str) -> Result<Self, serde_json::Error> {
        let value: Value = serde_json::from_str(text)?;
        let obj = value
            .as_object()
            .ok_or_else(|| serde::de::Error::custom("JSON-RPC message must be an object"))?;
        if obj.contains_key("method") {
            if obj.contains_key("id") {
                Ok(Self::Request(serde_json::from_value(value)?))
            } else {
                Ok(Self::Notification(serde_json::from_value(value)?))
            }
        } else {
            Ok(Self::Response(serde_json::from_value(value)?))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunnerKind {
    Native,
    Docker,
    Cloudflare,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostInfoResult {
    pub protocol_version: u32,
    pub target_triple: String,
    pub os: String,
    pub arch: String,
    pub cpus: usize,
    pub runner: RunnerKind,
    #[serde(default)]
    pub digest_functions: Vec<DigestFunction>,
    #[serde(default)]
    pub tools: BTreeMap<String, String>,
    #[serde(default)]
    pub images: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDiffParams {
    pub workspace_id: WorkspaceId,
    pub manifest: Manifest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDiffResult {
    pub missing_blobs: Vec<ContentHash>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobPutParams {
    pub hash: ContentHash,
    pub len: u64,
    pub stream_id: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobPutResult {
    pub hash: ContentHash,
    pub stored: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceApplyParams {
    pub workspace_id: WorkspaceId,
    pub manifest: Manifest,
    /// Top-level workspace directories preserved across syncs (e.g. `target`, `node_modules`).
    #[serde(default)]
    pub preserve_dirs: Vec<RelPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceApplyResult {
    pub written: usize,
    pub deleted: usize,
    pub unchanged: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColorMode {
    Always,
    Never,
    Auto,
}

/// Tool-agnostic remote build command execution request.
///
/// Works for `cargo`, `vite`/`pnpm`, `go`, `zig`, or any workspace build command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecRunParams {
    pub workspace_id: WorkspaceId,
    pub program: String,
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub color: ColorMode,
    /// Relative subdirectory inside the workspace where the command runs.
    #[serde(default)]
    pub cwd_rel: Option<RelPath>,
    /// Whether the server should scan and return metadata for newly built artifacts.
    #[serde(default)]
    pub fetch_artifacts: bool,
    /// Workspace-relative directories to scan for output artifacts (e.g. `["dist"]`).
    /// When empty and `program == "cargo"`, defaults to Cargo's profile output directories in `target/`.
    #[serde(default)]
    pub artifact_dirs: Vec<RelPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactMeta {
    pub path: RelPath,
    pub hash: ContentHash,
    pub len: u64,
    pub mode: u32,
    pub executable: bool,
    /// When set, this entry is a symbolic link pointing to `symlink_target`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
    /// When true, this entry represents a directory marker (e.g. an empty declared output dir).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_dir: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecRunResult {
    pub build_id: String,
    pub exit_code: i32,
    pub duration_ms: u64,
    pub workspace_root: String,
    #[serde(default)]
    pub artifacts: Vec<ArtifactMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputStream {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecOutputParams {
    pub build_id: String,
    pub stream: OutputStream,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecPhase {
    Queued,
    Running,
    Collecting,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecStateParams {
    pub build_id: String,
    pub phase: ExecPhase,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecCancelParams {
    pub build_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactGetParams {
    pub workspace_id: WorkspaceId,
    pub path: RelPath,
    pub stream_id: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactGetResult {
    pub hash: ContentHash,
    pub len: u64,
    pub mode: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackRef {
    pub hash: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobFetchPacksParams {
    pub packs: Vec<PackRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobFetchPacksResult {
    pub stored_blobs: u64,
    pub bytes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_request_notification_and_response() {
        let req = JsonRpcRequest::new(1, methods::HOST_INFO, serde_json::json!({})).unwrap();
        let req_str = serde_json::to_string(&req).unwrap();
        assert!(matches!(
            JsonRpcMessage::parse_str(&req_str).unwrap(),
            JsonRpcMessage::Request(_)
        ));

        let notif = JsonRpcNotification::new(
            methods::EXEC_OUTPUT,
            ExecOutputParams {
                build_id: "b-1".to_owned(),
                stream: OutputStream::Stderr,
                text: "hello\n".to_owned(),
            },
        )
        .unwrap();
        let notif_str = serde_json::to_string(&notif).unwrap();
        assert!(matches!(
            JsonRpcMessage::parse_str(&notif_str).unwrap(),
            JsonRpcMessage::Notification(_)
        ));

        let resp =
            JsonRpcResponse::ok(RequestId::Number(1), serde_json::json!({"ok": true})).unwrap();
        let resp_str = serde_json::to_string(&resp).unwrap();
        assert!(matches!(
            JsonRpcMessage::parse_str(&resp_str).unwrap(),
            JsonRpcMessage::Response(_)
        ));
    }
}
