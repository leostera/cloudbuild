use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};

use crate::types::{ValidationError, WorkspaceId};

/// Validated mesh node identifier (e.g. `mac-01`, `linux-01`).
///
/// Allowed: lowercase ASCII letters, digits, `.`, `_`, `-`; 1..=64 bytes, starting with alphanumeric.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct NodeId(String);

impl NodeId {
    pub fn parse(raw: impl Into<String>) -> Result<Self, ValidationError> {
        let s = raw.into();
        if s.is_empty() || s.len() > 64 {
            return Err(ValidationError::InvalidNodeId(s));
        }
        let mut chars = s.chars();
        let first = chars
            .next()
            .ok_or_else(|| ValidationError::InvalidNodeId(s.clone()))?;
        if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
            return Err(ValidationError::InvalidNodeId(s));
        }
        if !chars.all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_' || c == '.'
        }) {
            return Err(ValidationError::InvalidNodeId(s));
        }
        Ok(Self(s))
    }

    pub fn from_hostname(hostname: &str) -> Self {
        let mut sanitized = String::with_capacity(hostname.len());
        for c in hostname.chars() {
            let lower = c.to_ascii_lowercase();
            if lower.is_ascii_lowercase()
                || lower.is_ascii_digit()
                || lower == '-'
                || lower == '_'
                || lower == '.'
            {
                sanitized.push(lower);
            } else {
                sanitized.push('-');
            }
        }
        let trimmed = sanitized.trim_matches(|c: char| !c.is_ascii_alphanumeric());
        let candidate = if trimmed.is_empty() {
            "node".to_string()
        } else {
            trimmed.chars().take(64).collect()
        };
        Self::parse(candidate).unwrap_or_else(|_| Self("node".to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for NodeId {
    type Err = ValidationError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl<'de> Deserialize<'de> for NodeId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(s).map_err(serde::de::Error::custom)
    }
}

/// Validated capability tag (e.g. `ios-signing`, `xcode`, `cuda`, `gpu`, `cuda:sm89`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct CapabilityTag(String);

impl CapabilityTag {
    pub fn parse(raw: impl Into<String>) -> Result<Self, ValidationError> {
        let s = raw.into().trim().to_ascii_lowercase();
        if s.is_empty() || s.len() > 64 {
            return Err(ValidationError::InvalidCapabilityTag(s));
        }
        let mut chars = s.chars();
        let first = chars
            .next()
            .ok_or_else(|| ValidationError::InvalidCapabilityTag(s.clone()))?;
        if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
            return Err(ValidationError::InvalidCapabilityTag(s));
        }
        if !chars.all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.' | ':' | '/')
        }) {
            return Err(ValidationError::InvalidCapabilityTag(s));
        }
        Ok(Self(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CapabilityTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for CapabilityTag {
    type Err = ValidationError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl<'de> Deserialize<'de> for CapabilityTag {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(s).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OsKind {
    Linux,
    Macos,
    Windows,
}

impl OsKind {
    pub fn current() -> Self {
        match std::env::consts::OS {
            "macos" => Self::Macos,
            "windows" => Self::Windows,
            _ => Self::Linux,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Linux => "linux",
            Self::Macos => "macos",
            Self::Windows => "windows",
        }
    }
}

impl fmt::Display for OsKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for OsKind {
    type Err = ValidationError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "linux" => Ok(Self::Linux),
            "macos" | "darwin" | "osx" => Ok(Self::Macos),
            "windows" | "win32" => Ok(Self::Windows),
            other => Err(ValidationError::InvalidOsKind(other.to_string())),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchKind {
    X86_64,
    Aarch64,
}

impl ArchKind {
    pub fn current() -> Self {
        match std::env::consts::ARCH {
            "aarch64" | "arm64" => Self::Aarch64,
            _ => Self::X86_64,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::X86_64 => "x86_64",
            Self::Aarch64 => "aarch64",
        }
    }
}

impl fmt::Display for ArchKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ArchKind {
    type Err = ValidationError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "x86_64" | "amd64" => Ok(Self::X86_64),
            "aarch64" | "arm64" => Ok(Self::Aarch64),
            other => Err(ValidationError::InvalidArchKind(other.to_string())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuInfo {
    pub vendor: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_mb: Option<u64>,
}

/// Advertised peer storage / CAS capability (RFD 0005).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageCapability {
    /// HTTP(S) base URL where peer serves `/cas/{sha256}` & `/ac/{sha256}` (e.g. `http://192.168.1.50:9876`).
    pub url: String,
    /// Configured LRU byte cap for this storage peer.
    pub max_bytes: u64,
    /// Current disk footprint in bytes (best-effort telemetry).
    #[serde(default)]
    pub used_bytes: u64,
}

/// Advertised mesh relay capability (RFD 0005).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayCapability {
    /// HTTP(S) base URL where downstream peers can dial this relay (`http://macbook.local:9876`).
    pub url: String,
    /// Upstream host alias or URL (never includes credentials).
    pub upstream: String,
    /// Whether this relay also serves read/write-through local disk CAS caching.
    #[serde(default)]
    pub caching: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCapabilities {
    pub node_id: NodeId,
    pub hostname: String,
    pub os: OsKind,
    pub arch: ArchKind,
    pub cpu_cores: u32,
    pub total_memory_mb: u64,
    #[serde(default)]
    pub gpus: Vec<GpuInfo>,
    #[serde(default)]
    pub toolchains: Vec<String>,
    #[serde(default)]
    pub tags: BTreeSet<CapabilityTag>,
    pub max_concurrency: u32,
    pub protocol_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageCapability>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelayCapability>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeTelemetry {
    pub load_avg_1m: f32,
    pub free_memory_mb: u64,
    pub disk_free_gb: u64,
    pub active_jobs: u32,
    #[serde(default)]
    pub warm_workspaces: Vec<WorkspaceId>,
    #[serde(default)]
    pub uptime_secs: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FallbackPolicy {
    #[default]
    Container,
    None,
}

impl FallbackPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Container => "container",
            Self::None => "none",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteConstraints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub require_tags: Vec<CapabilityTag>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<OsKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<ArchKind>,
    #[serde(default)]
    pub gpu: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_memory_mb: Option<u64>,
    #[serde(default)]
    pub fallback: FallbackPolicy,
}

/// Control messages sent from a Mesh Agent to the Mesh Hub over `/mesh/agent`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum MeshAgentMessage {
    Register {
        capabilities: NodeCapabilities,
        telemetry: NodeTelemetry,
    },
    Heartbeat {
        telemetry: NodeTelemetry,
    },
    Pong {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts: Option<u64>,
    },
}

/// Control messages sent from the Mesh Hub to a Mesh Agent over `/mesh/agent`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MeshHubMessage {
    Registered {
        node_id: NodeId,
        heartbeat_interval_ms: u64,
    },
    AcceptSession {
        session_id: String,
        workspace_id: String,
    },
    Ping {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts: Option<u64>,
    },
    Error {
        message: String,
    },
}

/// Fleet node summary returned by `GET /mesh/nodes`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSummary {
    pub node_id: NodeId,
    pub online: bool,
    pub capabilities: NodeCapabilities,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<NodeTelemetry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connected_at: Option<String>,
    pub last_seen_at: String,
    #[serde(default)]
    pub total_jobs: u64,
}

/// Active or warm Cloudflare Container (`BuildBox`) tracked by `MeshHub`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudContainerSummary {
    pub workspace_id: String,
    pub instance_id: String,
    /// `"running"` while at least one WebSocket session is active, or `"warm"` while kept alive.
    pub status: String,
    #[serde(default)]
    pub active_sessions: u32,
    #[serde(default)]
    pub total_jobs: u64,
    pub started_at: String,
    pub last_seen_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodesListResponse {
    pub nodes: Vec<NodeSummary>,
    #[serde(default)]
    pub containers: Vec<CloudContainerSummary>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_id_and_capability_tag_validation() {
        assert!(NodeId::parse("mac-01").is_ok());
        assert!(NodeId::parse("linux_01.local").is_ok());
        assert!(NodeId::parse("").is_err());
        assert!(NodeId::parse("Upper").is_err());
        assert!(NodeId::parse("../bad").is_err());
        assert_eq!(
            NodeId::from_hostname("Dev-Mac-01.local").as_str(),
            "dev-mac-01.local"
        );

        assert_eq!(
            CapabilityTag::parse(" iOS-Signing ").unwrap().as_str(),
            "ios-signing"
        );
        assert!(CapabilityTag::parse("cuda:sm89").is_ok());
        assert!(CapabilityTag::parse("bad tag").is_err());
    }

    #[test]
    fn mesh_messages_roundtrip_json() {
        let msg = MeshHubMessage::AcceptSession {
            session_id: "sess-123".into(),
            workspace_id: "app-1".into(),
        };
        let encoded = serde_json::to_string(&msg).unwrap();
        assert!(encoded.contains(r#""type":"accept_session""#));
        let decoded: MeshHubMessage = serde_json::from_str(&encoded).unwrap();
        match decoded {
            MeshHubMessage::AcceptSession {
                session_id,
                workspace_id,
            } => {
                assert_eq!(session_id, "sess-123");
                assert_eq!(workspace_id, "app-1");
            }
            _ => panic!("wrong variant"),
        }
    }
}
