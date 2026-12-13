use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// Per-machine configuration stored at `~/.cloudcache/config.toml` (or `CLOUDCACHE_CONFIG`).
/// Each machine points at a single CloudCache backend (e.g. personal Worker with Bearer token,
/// or work Worker behind Cloudflare Access).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Config {
    /// Base API URL (e.g. "https://cloudcache.leostera.dev/api").
    pub remote: Option<String>,
    /// Bearer token for `Authorization: Bearer <token>`.
    pub token: Option<String>,
    /// Optional Cloudflare Access app URL; if set, fetches a JWT via `cloudflared access token`.
    pub access_app: Option<String>,
    /// Local LRU cache directory (defaults to `~/.cloudcache/cache`).
    pub cache_dir: Option<PathBuf>,
    /// Maximum local blob cache size in MiB (defaults to 20480 = 20 GiB).
    pub max_cache_mb: Option<u64>,
}

impl Config {
    pub fn default_path() -> Result<PathBuf> {
        if let Ok(p) = std::env::var("CLOUDCACHE_CONFIG") {
            return Ok(PathBuf::from(p));
        }
        let home = std::env::var("HOME").context("HOME is not set")?;
        Ok(PathBuf::from(home).join(".cloudcache").join("config.toml"))
    }

    pub fn default_cache_dir() -> Result<PathBuf> {
        let home = std::env::var("HOME").context("HOME is not set")?;
        Ok(PathBuf::from(home).join(".cloudcache").join("cache"))
    }

    pub fn load() -> Result<Self> {
        let path = Self::default_path()?;
        Self::load_from(&path)
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let text =
            fs::read_to_string(path).with_context(|| format!("read config {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parse config {}", path.display()))
    }

    pub fn save(&self) -> Result<PathBuf> {
        let path = Self::default_path()?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let body = toml::to_string_pretty(self)?;
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        fs::write(&tmp, body)?;
        // Protect stored bearer token with 0600 permissions.
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600))?;
        fs::rename(&tmp, &path)?;
        Ok(path)
    }

    pub fn resolved_token(&self) -> Option<String> {
        std::env::var("CLOUDCACHE_TOKEN")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| self.token.clone())
    }

    pub fn resolved_access_jwt(&self) -> Option<String> {
        if let Ok(jwt) = std::env::var("CF_ACCESS_TOKEN")
            && !jwt.is_empty()
        {
            return Some(jwt);
        }
        let app = self.access_app.as_deref()?;
        let out = Command::new("cloudflared")
            .args(["access", "token", &format!("-app={app}")])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let jwt = String::from_utf8(out.stdout).ok()?.trim().to_owned();
        (!jwt.is_empty()).then_some(jwt)
    }
}
