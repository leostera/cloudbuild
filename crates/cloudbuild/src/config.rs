use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use cloudbuild_protocol::{CapabilityTag, HostName, NodeId};
use serde::{Deserialize, Serialize};

pub const DEFAULT_RBE_LISTEN: &str = "127.0.0.1:8980";
pub const DEFAULT_RELAY_LISTEN: &str = "0.0.0.0:9876";
pub const DEFAULT_LOCAL_CACHE_GB: u64 = 20;
pub const DEFAULT_RELAY_MAX_HOPS: u8 = 4;

fn default_true() -> bool {
    true
}

fn default_rbe_listen() -> String {
    DEFAULT_RBE_LISTEN.to_owned()
}

fn default_relay_listen() -> String {
    DEFAULT_RELAY_LISTEN.to_owned()
}

fn default_cache_gb() -> u64 {
    DEFAULT_LOCAL_CACHE_GB
}

fn default_max_hops() -> u8 {
    DEFAULT_RELAY_MAX_HOPS
}

pub fn default_cas_dir() -> PathBuf {
    if let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE"))
        && !home.is_empty()
    {
        return PathBuf::from(home).join(".cloudbuild").join("cas");
    }
    PathBuf::from(".cloudbuild-cas")
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub default_host: Option<HostName>,
    #[serde(default)]
    pub hosts: BTreeMap<HostName, HostConfig>,
    #[serde(default, alias = "daemon", skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rbe: Option<RbeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelayConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<CacheConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync: Option<SyncConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bindings: Vec<PathBinding>,
}

/// Local directory-prefix routing rule stored in `~/.config/cloudbuild/config.toml`
/// (created via `cloudbuild bind ...`), keeping project git trees completely clean.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PathBinding {
    /// Directory prefix on this machine (matches `cwd` and all subdirectories).
    pub path: PathBuf,
    /// Optional named host from `[hosts]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<HostName>,
    /// Route strictly to Cloudflare Containers (never personal Macs or self-hosted LAN peers).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cloud: bool,
    /// Optional pinned mesh node (e.g. `linux_01`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Optional OS constraint (`linux`, `macos`, `windows`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    /// Optional arch constraint (`x86_64`, `aarch64`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    /// Optional required tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

pub fn normalize_binding_path(raw: &Path) -> PathBuf {
    let expanded = if let Some(s) = raw.to_str()
        && (s == "~" || s.starts_with("~/"))
        && let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE"))
    {
        if s == "~" {
            PathBuf::from(home)
        } else {
            PathBuf::from(home).join(&s[2..])
        }
    } else {
        raw.to_path_buf()
    };

    let abs = if expanded.is_absolute() {
        expanded
    } else {
        std::env::current_dir().unwrap_or_default().join(expanded)
    };

    fs::canonicalize(&abs).unwrap_or(abs)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncConfig {
    /// Prefer native `rsync -az` over SSH for LAN folder sync & artifact fetches when passwordless
    /// SSH to the target node is available (falls back automatically to LAN bulk LZ4 HTTP).
    #[serde(default)]
    pub ssh: bool,
}

/// Peer storage / CAS server configuration (RFD 0005: "I can save files guys").
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Serve `/cas/{sha256}` & `/ac/{sha256}` over HTTP to mesh peers and advertise `storage`.
    #[serde(default)]
    pub enabled: bool,
    /// Directory storing verified CAS + AC blobs (default `~/.cloudbuild/cas`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<PathBuf>,
    /// LRU byte quota in GiB (default `20`; e.g. `250` on a big storage node like `linux_01`).
    #[serde(default = "default_cache_gb")]
    pub max_gb: u64,
    /// Listen address for the storage HTTP server (shared with `[relay]` if both are enabled).
    #[serde(default = "default_relay_listen")]
    pub listen: String,
    /// Advertised LAN/Tailscale base URL sent to MeshHub (e.g. `http://192.168.1.50:9876`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise_url: Option<String>,
    /// Optional bearer token required on inbound peer requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dir: None,
            max_gb: DEFAULT_LOCAL_CACHE_GB,
            listen: default_relay_listen(),
            advertise_url: None,
            token: None,
        }
    }
}

impl StorageConfig {
    pub fn resolved_dir(&self) -> PathBuf {
        self.dir.clone().unwrap_or_else(default_cas_dir)
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_gb.saturating_mul(1024 * 1024 * 1024)
    }
}

/// Mesh relay configuration (RFD 0005: `mac-01 -> macbook-pro [relay] -> cloudflare`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayConfig {
    /// Forward `/ws`, `/mesh/*`, `/jobs/*`, `/cas/*`, `/ac/*` upstream using this node's network/auth.
    #[serde(default)]
    pub enabled: bool,
    /// HTTP + WebSocket listen address (default `0.0.0.0:9876`).
    #[serde(default = "default_relay_listen")]
    pub listen: String,
    /// Advertised LAN/Tailscale URL sent to MeshHub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise_url: Option<String>,
    /// Upstream host alias from `[hosts]` (defaults to `default_host`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<HostName>,
    /// Optional bearer token required from downstream LAN peers (isolated from upstream creds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Max relay hops allowed before returning HTTP 508 Loop Detected (default `4`).
    #[serde(default = "default_max_hops")]
    pub max_hops: u8,
    /// Read/write-through cache `/cas` & `/ac` through local `[storage]` if available.
    #[serde(default = "default_true")]
    pub caching: bool,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: default_relay_listen(),
            advertise_url: None,
            upstream: None,
            token: None,
            max_hops: DEFAULT_RELAY_MAX_HOPS,
            caching: true,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheWritePolicyConfig {
    All,
    #[default]
    PrimaryPlusAsync,
    LocalOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheTargetKind {
    Disk,
    Url,
    Node,
    Remote,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheTargetConfig {
    pub name: String,
    pub kind: CacheTargetKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_gb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<HostName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default = "default_true")]
    pub read: bool,
    #[serde(default = "default_true")]
    pub write: bool,
}

/// Client tiered cache policy (RFD 0005).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheConfig {
    /// Auto-discover online `storage`-capable mesh peers via MeshHub and probe them on LAN/Tailscale.
    #[serde(default = "default_true")]
    pub auto_discover: bool,
    /// Include a local L1 disk cache (`~/.cloudbuild/cas`) before remote targets.
    #[serde(default = "default_true")]
    pub local_disk: bool,
    /// Default L1 disk quota in GiB (when `local_disk = true` and no explicit `disk` target is listed).
    #[serde(default = "default_cache_gb")]
    pub local_max_gb: u64,
    /// Write replication policy across writable tiers.
    #[serde(default)]
    pub write_policy: CacheWritePolicyConfig,
    /// Ordered cache targets (first hit wins on read; backfills earlier writable tiers).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<CacheTargetConfig>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            auto_discover: true,
            local_disk: true,
            local_max_gb: DEFAULT_LOCAL_CACHE_GB,
            write_policy: CacheWritePolicyConfig::PrimaryPlusAsync,
            targets: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    /// Whether this machine joins the mesh hub as a compute node (default `true`; set `false`
    /// with `cloudbuild install --no-agent` for laptop client-only RBE mode).
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<HostName>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub tags: BTreeSet<CapabilityTag>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<u32>,
    /// Optional CPU core cap committed to CloudBuild jobs (`CARGO_BUILD_JOBS`, Docker `--cpus`, etc.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cores: Option<u32>,
    /// Optional RAM cap (GiB) committed to CloudBuild jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory_gb: Option<u64>,
    /// Optional minimum free host RAM (GiB) to preserve; stops taking new jobs when free RAM drops below this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_free_ram_gb: Option<u64>,
    /// Optional per-node load ceiling (`load_avg_1m / cpu_cores`, e.g. `0.60`) stricter than the cluster default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_load_ratio: Option<f32>,
    /// Run remote jobs at background/low OS CPU priority (`taskpolicy -b` on macOS, `nice -n 10` on Linux).
    #[serde(default)]
    pub low_priority: bool,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            name: None,
            host: None,
            tags: BTreeSet::new(),
            state_dir: None,
            docker: None,
            max_concurrency: None,
            max_cores: None,
            max_memory_gb: None,
            min_free_ram_gb: None,
            max_load_ratio: None,
            low_priority: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RbeConfig {
    /// Whether the daemon automatically serves the local REAPI v2.2 RBE gateway (default `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Loopback gRPC address for Bazel/Buck2/Reclient (default `127.0.0.1:8980`).
    #[serde(default = "default_rbe_listen")]
    pub listen: String,
}

impl Default for RbeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listen: default_rbe_listen(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostConfig {
    /// WebSocket or HTTP base URL (e.g. `ws://mac-01.local:7420` or `https://build.example.com`).
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cf_access_client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cf_access_client_secret: Option<String>,
    /// Optional expected target triple (e.g. `aarch64-apple-darwin`, `x86_64-unknown-linux-gnu`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Optional container image name (for Cloudflare Containers or Docker hosts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Optional Cloudflare Container instance type (e.g. `standard-4`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
}

impl HostConfig {
    /// Normalize the configured URL into a WebSocket `/ws` endpoint URL.
    pub fn ws_url(&self) -> Result<String> {
        let trimmed = self.url.trim().trim_end_matches('/');
        let ws_base = if let Some(rest) = trimmed.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = trimmed.strip_prefix("http://") {
            format!("ws://{rest}")
        } else if trimmed.starts_with("wss://") || trimmed.starts_with("ws://") {
            trimmed.to_owned()
        } else {
            bail!(
                "host url {:?} must start with ws://, wss://, http://, or https://",
                self.url
            );
        };
        if ws_base.ends_with("/ws") {
            Ok(ws_base)
        } else {
            Ok(format!("{ws_base}/ws"))
        }
    }

    /// Normalize the configured URL into an HTTP(S) base URL without trailing `/ws` or `/`.
    pub fn http_base_url(&self) -> Result<String> {
        let trimmed = self.url.trim().trim_end_matches('/');
        let base = if let Some(rest) = trimmed.strip_prefix("wss://") {
            format!("https://{rest}")
        } else if let Some(rest) = trimmed.strip_prefix("ws://") {
            format!("http://{rest}")
        } else if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
            trimmed.to_owned()
        } else {
            bail!(
                "host url {:?} must start with ws://, wss://, http://, or https://",
                self.url
            );
        };
        Ok(base
            .strip_suffix("/ws")
            .unwrap_or(&base)
            .trim_end_matches('/')
            .to_owned())
    }

    pub fn resolved_token(&self) -> Option<String> {
        if let Ok(env_tok) = std::env::var("CLOUDBUILD_TOKEN")
            && !env_tok.is_empty()
        {
            return Some(env_tok);
        }
        self.token.clone()
    }
}

#[derive(Debug, Default, Deserialize)]
struct CargoConfigFile {
    #[serde(default)]
    cloud: Option<ProjectCloudConfig>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ProjectCloudConfig {
    pub host: Option<HostName>,
    pub enabled: Option<bool>,
    pub image: Option<String>,
    pub instance: Option<String>,
    /// Route strictly to Cloudflare Containers (never self-hosted Macs/LAN peers).
    pub cloud: Option<bool>,
    pub node: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

pub fn config_path() -> Result<PathBuf> {
    if let Ok(override_path) = std::env::var("CLOUDBUILD_CONFIG")
        && !override_path.is_empty()
    {
        return Ok(PathBuf::from(override_path));
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .context("HOME / USERPROFILE environment variable is not set")?;
    Ok(PathBuf::from(home)
        .join(".config")
        .join("cloudbuild")
        .join("config.toml"))
}

impl Config {
    pub fn load() -> Result<Self> {
        let path = config_path()?;
        Self::load_from(&path)
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let text = fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing config {}", path.display()))
    }

    pub fn save(&self) -> Result<()> {
        let path = config_path()?;
        self.save_to(&path)
    }

    pub fn save_to(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let text = toml::to_string_pretty(self)?;
        fs::write(path, text).with_context(|| format!("writing config {}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        }
        Ok(())
    }

    pub fn resolve_host(
        &self,
        explicit: Option<&str>,
        project_cfg: Option<&ProjectCloudConfig>,
    ) -> Result<(HostName, HostConfig)> {
        let env_host = std::env::var("CLOUDBUILD_HOST")
            .ok()
            .filter(|s| !s.is_empty());

        let chosen_name = if let Some(name) = explicit {
            HostName::parse(name)?
        } else if let Some(name) = env_host {
            HostName::parse(name)?
        } else if let Some(name) = project_cfg.and_then(|c| c.host.clone()) {
            name
        } else if let Some(name) = self.default_host.clone() {
            name
        } else if self.hosts.len() == 1 {
            self.hosts.keys().next().cloned().expect("checked len == 1")
        } else {
            bail!(
                "no remote host selected; add one with `cloudbuild host add <name> <url> --default`"
            );
        };

        let mut host = self
            .hosts
            .get(&chosen_name)
            .cloned()
            .with_context(|| format!("unknown cloudbuild host `{chosen_name}`"))?;

        if let Some(proj) = project_cfg {
            if let Some(img) = &proj.image {
                host.image = Some(img.clone());
            }
            if let Some(inst) = &proj.instance {
                host.instance = Some(inst.clone());
            }
        }

        Ok((chosen_name, host))
    }

    /// Find the most specific (longest prefix) path binding matching `cwd`.
    pub fn resolve_binding(&self, cwd: &Path) -> Option<&PathBinding> {
        if self.bindings.is_empty() {
            return None;
        }
        let norm_cwd = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
        self.bindings
            .iter()
            .filter(|b| {
                let b_norm = fs::canonicalize(&b.path).unwrap_or_else(|_| b.path.clone());
                norm_cwd.starts_with(&b_norm)
            })
            .max_by_key(|b| b.path.components().count())
    }

    /// Insert or replace a binding for the same normalized path.
    pub fn upsert_binding(&mut self, mut binding: PathBinding) {
        binding.path = normalize_binding_path(&binding.path);
        if let Some(existing) = self.bindings.iter_mut().find(|b| b.path == binding.path) {
            *existing = binding;
        } else {
            self.bindings.push(binding);
        }
        self.bindings.sort_by(|a, b| a.path.cmp(&b.path));
    }

    /// Remove any binding for `path` (normalized). Returns `true` if a binding was removed.
    pub fn remove_binding(&mut self, path: &Path) -> bool {
        let norm = normalize_binding_path(path);
        let before = self.bindings.len();
        self.bindings.retain(|b| b.path != norm && b.path != path);
        self.bindings.len() != before
    }
}

/// Read optional project cloudbuild config from the nearest `.cloudbuild.toml`
/// (or `[cloud]` section in `.cargo/config.toml`) walking up from `cwd`.
pub fn load_project_cloud_config(cwd: &Path) -> Option<ProjectCloudConfig> {
    let mut cur = Some(cwd);
    while let Some(dir) = cur {
        let cb_toml = dir.join(".cloudbuild.toml");
        if cb_toml.is_file()
            && let Ok(text) = fs::read_to_string(&cb_toml)
            && let Ok(parsed) = toml::from_str::<ProjectCloudConfig>(&text)
        {
            return Some(parsed);
        }
        let candidate = dir.join(".cargo").join("config.toml");
        if candidate.is_file()
            && let Ok(text) = fs::read_to_string(&candidate)
            && let Ok(parsed) = toml::from_str::<CargoConfigFile>(&text)
            && let Some(cloud) = parsed.cloud
        {
            return Some(cloud);
        }
        cur = dir.parent();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_http_and_ws_urls() {
        let mk = |url: &str| HostConfig {
            url: url.to_owned(),
            token: None,
            cf_access_client_id: None,
            cf_access_client_secret: None,
            target: None,
            image: None,
            instance: None,
        };
        assert_eq!(
            mk("https://build.example.com").ws_url().unwrap(),
            "wss://build.example.com/ws"
        );
        assert_eq!(
            mk("http://127.0.0.1:7420/").ws_url().unwrap(),
            "ws://127.0.0.1:7420/ws"
        );
        assert_eq!(
            mk("wss://build.example.com/ws").ws_url().unwrap(),
            "wss://build.example.com/ws"
        );
        assert!(mk("ftp://bad").ws_url().is_err());
    }

    #[test]
    fn resolves_longest_matching_path_binding() {
        let mut cfg = Config::default();
        cfg.upsert_binding(PathBinding {
            path: PathBuf::from("/tmp/work"),
            os: Some("linux".to_owned()),
            ..Default::default()
        });
        cfg.upsert_binding(PathBinding {
            path: PathBuf::from("/tmp/work/stratus"),
            cloud: true,
            ..Default::default()
        });

        let hit_stratus = cfg
            .resolve_binding(Path::new("/tmp/work/stratus/packages/web"))
            .expect("should match stratus");
        assert!(hit_stratus.cloud);
        assert!(hit_stratus.os.is_none());

        let hit_work = cfg
            .resolve_binding(Path::new("/tmp/work/other"))
            .expect("should match parent work");
        assert!(!hit_work.cloud);
        assert_eq!(hit_work.os.as_deref(), Some("linux"));

        assert!(cfg.resolve_binding(Path::new("/tmp/personal")).is_none());

        assert!(cfg.remove_binding(Path::new("/tmp/work/stratus")));
        let fallback = cfg
            .resolve_binding(Path::new("/tmp/work/stratus/packages/web"))
            .expect("should now fall back to /tmp/work");
        assert_eq!(fallback.os.as_deref(), Some("linux"));
    }
}
