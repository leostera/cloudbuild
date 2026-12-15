use std::collections::{BTreeMap, BTreeSet};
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Key/value properties & dynamically probed versions (e.g. `spock = "0.17.0"`, `zig = "0.14.0"`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, String>,
    pub max_concurrency: u32,
    pub protocol_version: u32,
    /// Optional per-node CPU core budget committed to CloudBuild jobs (enforced via
    /// `CARGO_BUILD_JOBS`/`RAYON_NUM_THREADS`/Docker `--cpus`). `None` = all host cores.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_cores: Option<u32>,
    /// Optional per-node RAM budget (MiB) committed to CloudBuild jobs. `None` = full host RAM.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_memory_mb: Option<u64>,
    /// Optional host free-RAM floor (MiB): router pauses new jobs when `free_memory_mb` falls below this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_free_ram_mb: Option<u64>,
    /// Optional per-node load ceiling (`load_avg_1m / cpu_cores`) overriding the cluster overload ratio when stricter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_load_ratio: Option<f32>,
    /// When `true`, spawned build jobs run at background/low OS priority (`taskpolicy -b` / `nice -n 10`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub low_priority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageCapability>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelayCapability>,
}

fn is_false(v: &bool) -> bool {
    !*v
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

fn default_probe_shell() -> String {
    "sh".to_owned()
}

/// Declarative capability probe dispatched lazily to online mesh nodes.
///
/// - `Which`, `Command`, and `File` run directly without requiring a shell (cross-OS).
/// - `Shell` requires the node to advertise `shell:<shell>` (e.g. `shell:sh`, `shell:bash`, `shell:pwsh`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CapabilityProbeKind {
    /// Cross-OS PATH lookup for a binary (e.g. `zig`, `spock`).
    Which { bin: String },
    /// Direct binary execution without a shell (e.g. `spock --version`).
    Command {
        bin: String,
        #[serde(default)]
        args: Vec<String>,
    },
    /// Shell/REPL probe gated on nodes advertising `shell:<shell>`.
    Shell {
        #[serde(default = "default_probe_shell")]
        shell: String,
        script: String,
    },
    /// Check whether a file or directory exists on the node.
    File { path: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityProbe {
    /// Capability tag name assigned to the node when this probe succeeds (e.g. `zig`, `spock`).
    pub name: CapabilityTag,
    #[serde(flatten)]
    pub kind: CapabilityProbeKind,
    /// Optional minimum semver (e.g. `0.17.0`) required against the extracted version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_version: Option<String>,
    /// Optional per-probe timeout in ms (clamped to `250..=10_000`, default `4_000`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Optional hub cache TTL in seconds (clamped to `10..=86_400`, default `600`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
}

impl CapabilityProbe {
    /// Required shell tag prerequisite for this probe, if any (e.g. `shell:sh`).
    pub fn required_shell_tag(&self) -> Option<String> {
        match &self.kind {
            CapabilityProbeKind::Shell { shell, .. } => {
                Some(format!("shell:{}", shell.trim().to_ascii_lowercase()))
            }
            _ => None,
        }
    }

    /// Parse a compact CLI probe spec:
    /// - `zig` -> `Which { bin: "zig" }` tagged `zig`
    /// - `spock>=0.17.0` -> `Command { bin: "spock", args: ["--version"] }` tagged `spock`, `min_version: Some("0.17.0")`
    /// - `zig=which:zig` -> `Which { bin: "zig" }`
    /// - `spock=cmd:spock --version>=0.17.0` -> `Command`
    /// - `cuda=sh:nvidia-smi --query-gpu=name --format=csv,noheader` -> `Shell { shell: "sh", ... }`
    /// - `cuda=bash:command -v nvcc` -> `Shell { shell: "bash", ... }`
    /// - `sdk=file:/Applications/Xcode.app` -> `File { path: ... }`
    pub fn parse_cli_spec(raw: &str) -> Result<Self, ValidationError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ValidationError::InvalidCapabilityTag(raw.to_owned()));
        }

        // Split optional `name=rhs` (only if `=` is NOT part of `>=`).
        let (lhs, rhs_opt) = match trimmed.find('=') {
            Some(idx) if idx > 0 && trimmed.as_bytes()[idx - 1] != b'>' => {
                (&trimmed[..idx], Some(&trimmed[idx + 1..]))
            }
            _ => (trimmed, None),
        };

        let (name_raw, min_ver_lhs) = split_min_version(lhs);
        let name = CapabilityTag::parse(name_raw)?;

        let Some(rhs) = rhs_opt else {
            let bin = name.as_str().to_owned();
            let kind = if min_ver_lhs.is_some() {
                CapabilityProbeKind::Command {
                    bin,
                    args: vec!["--version".to_owned()],
                }
            } else {
                CapabilityProbeKind::Which { bin }
            };
            return Ok(Self {
                name,
                kind,
                min_version: min_ver_lhs,
                timeout_ms: None,
                ttl_secs: None,
            });
        };

        let (rhs_body, min_ver_rhs) = split_min_version(rhs);
        let min_version = min_ver_rhs.or(min_ver_lhs);

        let kind = if let Some(bin) = rhs_body.strip_prefix("which:") {
            CapabilityProbeKind::Which {
                bin: bin.trim().to_owned(),
            }
        } else if let Some(cmd_str) = rhs_body.strip_prefix("cmd:") {
            let mut parts = cmd_str.split_whitespace();
            let bin = parts
                .next()
                .ok_or_else(|| ValidationError::InvalidCapabilityTag(raw.to_owned()))?
                .to_owned();
            let args = parts.map(ToOwned::to_owned).collect();
            CapabilityProbeKind::Command { bin, args }
        } else if let Some(path) = rhs_body.strip_prefix("file:") {
            CapabilityProbeKind::File {
                path: path.trim().to_owned(),
            }
        } else if let Some((shell_prefix, script)) = rhs_body.split_once(':')
            && matches!(
                shell_prefix.trim().to_ascii_lowercase().as_str(),
                "sh" | "bash" | "zsh" | "pwsh" | "powershell" | "cmd"
            )
        {
            CapabilityProbeKind::Shell {
                shell: shell_prefix.trim().to_ascii_lowercase(),
                script: script.trim().to_owned(),
            }
        } else {
            // Bare `name=command args...` defaults to direct `Command` if args present, else `Which`.
            let mut parts = rhs_body.split_whitespace();
            let bin = parts
                .next()
                .ok_or_else(|| ValidationError::InvalidCapabilityTag(raw.to_owned()))?
                .to_owned();
            let args: Vec<String> = parts.map(ToOwned::to_owned).collect();
            if args.is_empty() && min_version.is_none() {
                CapabilityProbeKind::Which { bin }
            } else {
                CapabilityProbeKind::Command {
                    bin,
                    args: if args.is_empty() {
                        vec!["--version".to_owned()]
                    } else {
                        args
                    },
                }
            }
        };

        Ok(Self {
            name,
            kind,
            min_version,
            timeout_ms: None,
            ttl_secs: None,
        })
    }
}

fn split_min_version(s: &str) -> (&str, Option<String>) {
    if let Some((head, ver)) = s.rsplit_once(">=") {
        let v = ver.trim();
        if !v.is_empty() && v.chars().next().is_some_and(|c| c.is_ascii_digit()) {
            return (head.trim(), Some(v.to_owned()));
        }
    }
    (s.trim(), None)
}

/// Extract the first `X.Y.Z` (or `X.Y`) semantic version token from command output.
pub fn extract_semver(text: &str) -> Option<String> {
    for raw_tok in text.split(|c: char| {
        c.is_whitespace() || matches!(c, ',' | ';' | '(' | ')' | '[' | ']' | '"' | '\'')
    }) {
        let tok = raw_tok
            .trim_start_matches(['v', 'V'])
            .trim_end_matches(['.', ',']);
        let core = tok.split(['-', '+']).next().unwrap_or("");
        let parts: Vec<&str> = core.split('.').collect();
        if (parts.len() == 2 || parts.len() == 3)
            && parts
                .iter()
                .all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
        {
            return Some(core.to_owned());
        }
    }
    None
}

/// Compare two dotted numeric versions (`actual >= min`).
pub fn version_satisfies_min(actual: &str, min: &str) -> bool {
    let parse_tuple = |s: &str| -> Option<(u64, u64, u64)> {
        let core = s
            .trim()
            .trim_start_matches(['v', 'V'])
            .split(['-', '+'])
            .next()?;
        let mut parts = core.split('.');
        let major = parts.next()?.parse::<u64>().ok()?;
        let minor = parts.next().unwrap_or("0").parse::<u64>().ok()?;
        let patch = parts.next().unwrap_or("0").parse::<u64>().ok()?;
        Some((major, minor, patch))
    };
    match (parse_tuple(actual), parse_tuple(min)) {
        (Some(a), Some(b)) => a >= b,
        _ => false,
    }
}

/// Outcome returned by a mesh node for a single `CapabilityProbe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeOutcome {
    pub name: CapabilityTag,
    pub matched: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteConstraints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub require_tags: Vec<CapabilityTag>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub min_versions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub probes: Vec<CapabilityProbe>,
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
    ProbeResult {
        probe_id: String,
        results: Vec<ProbeOutcome>,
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
    Probe {
        probe_id: String,
        probes: Vec<CapabilityProbe>,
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
    fn capability_probe_cli_parsing_and_semver() {
        let p_which = CapabilityProbe::parse_cli_spec("zig").unwrap();
        assert_eq!(p_which.name.as_str(), "zig");
        assert_eq!(
            p_which.kind,
            CapabilityProbeKind::Which {
                bin: "zig".to_owned()
            }
        );

        let p_ver = CapabilityProbe::parse_cli_spec("spock>=0.17.0").unwrap();
        assert_eq!(p_ver.name.as_str(), "spock");
        assert_eq!(p_ver.min_version.as_deref(), Some("0.17.0"));
        assert_eq!(
            p_ver.kind,
            CapabilityProbeKind::Command {
                bin: "spock".to_owned(),
                args: vec!["--version".to_owned()]
            }
        );

        let p_sh = CapabilityProbe::parse_cli_spec("cuda=sh:command -v nvidia-smi").unwrap();
        assert_eq!(p_sh.required_shell_tag().as_deref(), Some("shell:sh"));
        assert_eq!(
            p_sh.kind,
            CapabilityProbeKind::Shell {
                shell: "sh".to_owned(),
                script: "command -v nvidia-smi".to_owned(),
            }
        );

        assert_eq!(
            extract_semver("spock 0.17.0 (abc123)").as_deref(),
            Some("0.17.0")
        );
        assert_eq!(
            extract_semver("zig 0.14.0-dev.123").as_deref(),
            Some("0.14.0")
        );
        assert!(version_satisfies_min("0.17.0", "0.17.0"));
        assert!(version_satisfies_min("0.18.1", "0.17.0"));
        assert!(!version_satisfies_min("0.16.9", "0.17.0"));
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
