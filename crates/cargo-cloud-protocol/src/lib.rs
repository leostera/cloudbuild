pub mod frame;
pub mod rpc;
pub mod types;

pub const PROTOCOL_VERSION: u32 = 1;
pub const DEFAULT_CHUNK_SIZE: usize = 64 * 1024;

pub use frame::{BinaryFrame, FrameError, FrameKind};
pub use rpc::{
    ArtifactGetParams, ArtifactGetResult, ArtifactMeta, BlobPutParams, BlobPutResult, ColorMode,
    DigestFunction, ExecCancelParams, ExecOutputParams, ExecPhase, ExecRunParams, ExecRunResult,
    ExecStateParams, HostInfoResult, JsonRpcError, JsonRpcMessage, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, OutputStream, RequestId, RunnerKind, WorkspaceApplyParams,
    WorkspaceApplyResult, WorkspaceDiffParams, WorkspaceDiffResult, error_codes, methods,
};
pub use types::{
    ContentHash, HostName, Manifest, ManifestEntry, ManifestEntryKind, RelPath, ValidationError,
    WorkspaceId,
};
