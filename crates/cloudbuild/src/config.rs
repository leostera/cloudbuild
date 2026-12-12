use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use cloudbuild_protocol::{CapabilityTag, HostName, NodeId};
use serde::{Deserialize, Serialize};

pub const DEFAULT_RBE_LISTEN: &str = "127.0.0.1:8980";

fn default_true() -> bool {
    true
}

fn default_rbe_listen() -> String {
    DEFAULT_RBE_LISTEN.to_owned()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub default_host: Option<HostName>,
    #[serde(default)]
    pub hosts: BTreeMap<HostName, HostConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rbe: Option<RbeConfig>,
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
}

/// Read optional `[cloud]` settings from the nearest `.cargo/config.toml` above `cwd`.
pub fn load_project_cloud_config(cwd: &Path) -> Option<ProjectCloudConfig> {
    let mut cur = Some(cwd);
    while let Some(dir) = cur {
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
}
