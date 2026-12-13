pub mod frame;
pub mod mesh;
pub mod rpc;
pub mod types;

pub const PROTOCOL_VERSION: u32 = 1;
pub const DEFAULT_CHUNK_SIZE: usize = 64 * 1024;

pub use frame::{BinaryFrame, FrameError, FrameKind};
pub use mesh::{
    ArchKind, CapabilityProbe, CapabilityProbeKind, CapabilityTag, CloudContainerSummary,
    FallbackPolicy, GpuInfo, MeshAgentMessage, MeshHubMessage, NodeCapabilities, NodeId,
    NodeSummary, NodeTelemetry, NodesListResponse, OsKind, ProbeOutcome, RelayCapability,
    RouteConstraints, StorageCapability, extract_semver, version_satisfies_min,
};
pub use rpc::{
    ArtifactGetParams, ArtifactGetResult, ArtifactMeta, BlobFetchPacksParams, BlobFetchPacksResult,
    BlobPutParams, BlobPutResult, ColorMode, DigestFunction, ExecCancelParams, ExecOutputParams,
    ExecPhase, ExecRunParams, ExecRunResult, ExecStateParams, HostInfoResult, JsonRpcError,
    JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, OutputStream, PackRef,
    RequestId, RunnerKind, WorkspaceApplyParams, WorkspaceApplyResult, WorkspaceDiffParams,
    WorkspaceDiffResult, error_codes, methods,
};
pub use types::{
    ContentHash, HostName, Manifest, ManifestEntry, ManifestEntryKind, RelPath, ValidationError,
    WorkspaceId,
};
