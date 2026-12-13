//! Lazy NFSv3/FUSE dependency-tree mounting and CCFS0003 push commands powered by `cloudbuild-vfs`.
//!
//! Uses CloudBuild's configured host (`/api/*`), Bearer / Cloudflare Access credentials,
//! and live L2 LAN storage peer URLs from the local mesh daemon — zero PATH shims required.

use std::path::PathBuf;

#[cfg(not(unix))]
use anyhow::Result;

#[cfg(not(unix))]
use crate::config::Config;

#[derive(Debug, Clone)]
pub struct MountOptions {
    pub path: Option<PathBuf>,
    pub tree: Option<String>,
    pub unmount: bool,
    pub status: bool,
    pub daemon: bool,
    pub doctor: bool,
    pub fix: bool,
}

#[derive(Debug, Clone)]
pub struct PushTreeOptions {
    pub path: Option<PathBuf>,
    pub tree: Option<String>,
    pub concurrency: usize,
}

#[cfg(unix)]
mod imp {
    use std::path::{Path, PathBuf};

    use anyhow::{Context, Result, bail};
    use cloudbuild_vfs::blob_store::HttpAuth;
    use cloudbuild_vfs::daemon::{
        DaemonReq, ensure_daemon_running, run_daemon_configured, send_request, socket_path,
    };
    use cloudbuild_vfs::manifest::{IngestOptions, ingest_dir};
    use cloudbuild_vfs::push::push_manifest;
    use cloudbuild_vfs::recipes::{RECIPES, cache_key, run_probe};

    use super::{MountOptions, PushTreeOptions};
    use crate::config::Config;
    use crate::local_mesh::try_local_nodes;
    use crate::ui::print_json;

    pub fn default_vfs_cache_dir() -> Result<PathBuf> {
        let home = std::env::var("HOME").context("HOME not set")?;
        Ok(PathBuf::from(home).join(".cloudbuild").join("vfs-cache"))
    }

    /// Resolve VFS remote base URL (`https://<host>/api`) and HTTP auth from CloudBuild config.
    pub fn resolve_vfs_remote(
        cfg: &Config,
        host_override: Option<&str>,
    ) -> Result<(Option<String>, HttpAuth)> {
        let cwd = std::env::current_dir().unwrap_or_default();
        let proj = crate::config::load_project_cloud_config(&cwd);
        let Ok((_, host)) = cfg.resolve_host(host_override, proj.as_ref()) else {
            return Ok((None, HttpAuth::default()));
        };
        let http_base = host.http_base_url()?;
        let remote = format!("{}/api", http_base.trim_end_matches('/'));
        let auth = HttpAuth {
            bearer_token: host.token.clone(),
            access_jwt: None,
            cf_access_client_id: host.cf_access_client_id.clone(),
            cf_access_client_secret: host.cf_access_client_secret.clone(),
        };
        Ok((Some(remote), auth))
    }

    /// Discover online L2 LAN storage peer base URLs from the local mesh daemon (sorted by RTT).
    pub async fn discover_lan_storage_peers() -> Vec<String> {
        let Some(snap) = try_local_nodes().await else {
            return Vec::new();
        };
        let mut peers: Vec<(u64, String)> = snap
            .direct_peers
            .into_values()
            .filter(|p| p.storage || p.relay)
            .map(|p| (p.latency_ms, p.base_url))
            .collect();
        peers.sort_by_key(|(rtt, _)| *rtt);
        peers.into_iter().map(|(_, url)| url).collect()
    }

    fn find_on_path(bin: &str) -> Option<PathBuf> {
        let path_var = std::env::var_os("PATH")?;
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(bin);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
        None
    }

    /// Detect the best matching built-in recipe (`pnpm`, `bun`, `npm`, `yarn`, `uv`) for `project_dir`.
    fn detect_tree_for_project(project_dir: &Path) -> Result<(String, PathBuf)> {
        for recipe in RECIPES {
            let has_lock = recipe
                .key_files
                .iter()
                .any(|f| project_dir.join(f).is_file());
            if !has_lock {
                continue;
            }
            let Some(probe) = run_probe(recipe.probe, project_dir, &find_on_path) else {
                continue;
            };
            if let Some(key) = cache_key(recipe, project_dir, probe)? {
                return Ok((key.name, project_dir.join(recipe.output_dir)));
            }
        }
        bail!(
            "no supported lockfile (pnpm-lock.yaml, bun.lock, package-lock.json, yarn.lock, uv.lock) found in {}; pass `--tree <name>` explicitly",
            project_dir.display()
        )
    }

    pub async fn spawn_embedded_vfs_daemon(
        cfg: &Config,
        host_override: Option<&str>,
    ) -> Result<()> {
        let (remote, auth) = resolve_vfs_remote(cfg, host_override)?;
        let lan_peers = discover_lan_storage_peers().await;
        let cache_dir = default_vfs_cache_dir()?;
        let max_gb = cfg.storage.as_ref().map(|s| s.max_gb).unwrap_or(20);
        let max_bytes = max_gb * 1024 * 1024 * 1024;
        run_daemon_configured(remote, auth, lan_peers, cache_dir, max_bytes).await
    }

    pub async fn run_mount_command(
        cfg: &Config,
        host_override: Option<&str>,
        opts: MountOptions,
        json: bool,
    ) -> Result<()> {
        if opts.daemon {
            return spawn_embedded_vfs_daemon(cfg, host_override).await;
        }
        if opts.doctor {
            return cloudbuild_vfs::daemon::doctor(opts.fix);
        }

        if opts.status {
            let sock = socket_path()?;
            let status = send_request(&sock, &DaemonReq::Status)
                .await
                .context(
                    "VFS daemon is not running (run `cloudbuild daemon run` or `cloudbuild mount`)",
                )?
                .into_status()?;
            if json {
                print_json(&status)?;
                return Ok(());
            }
            println!("vfs daemon:  pid {}", status.pid);
            println!(
                "remote:      {}",
                status.remote.as_deref().unwrap_or("<unset>")
            );
            println!(
                "local cache: {} blobs ({:.1} MiB / {:.1} GiB)",
                status.local_blobs,
                status.local_bytes as f64 / (1024.0 * 1024.0),
                status.max_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
            );
            println!(
                "hits:        local={}  lan={} ({:.1} MiB)  r2={} ({:.1} MiB)",
                status.stats.local_hits,
                status.stats.lan_hits,
                status.stats.lan_bytes as f64 / (1024.0 * 1024.0),
                status.stats.remote_fetches,
                status.stats.remote_bytes as f64 / (1024.0 * 1024.0),
            );
            if status.mounts.is_empty() {
                println!("mounts:      none");
            } else {
                println!("mounts ({}):", status.mounts.len());
                for m in &status.mounts {
                    println!(
                        "  {}  tree={}  reads={} ({}/{} files)",
                        m.mountpoint.display(),
                        m.label,
                        m.reads,
                        m.unique_files_read,
                        m.total_files_in_tree
                    );
                }
            }
            return Ok(());
        }

        let cwd = std::env::current_dir().context("resolve current directory")?;

        if opts.unmount {
            let target = match opts.path {
                Some(p) => p,
                None => detect_tree_for_project(&cwd)
                    .map(|(_, dir)| dir)
                    .unwrap_or_else(|_| cwd.join("node_modules")),
            };
            let mountpoint = std::fs::canonicalize(&target).unwrap_or(target);
            let sock = socket_path()?;
            let msg = send_request(
                &sock,
                &DaemonReq::Unmount {
                    mountpoint: mountpoint.clone(),
                },
            )
            .await?
            .into_message()?;
            if json {
                print_json(&serde_json::json!({ "unmounted": mountpoint, "message": msg }))?;
            } else {
                println!("{msg}");
            }
            return Ok(());
        }

        let (tree_name, mountpoint) = match (opts.tree, opts.path) {
            (Some(tree), Some(mp)) => (tree, mp),
            (Some(tree), None) => (tree, cwd.join("node_modules")),
            (None, Some(dir)) => {
                // If user passed a project dir containing a lockfile, auto-detect its output dir.
                detect_tree_for_project(&dir)?
            }
            (None, None) => detect_tree_for_project(&cwd)?,
        };

        std::fs::create_dir_all(&mountpoint)
            .with_context(|| format!("create mountpoint {}", mountpoint.display()))?;
        let mountpoint = std::fs::canonicalize(&mountpoint).unwrap_or(mountpoint);

        let sock = ensure_daemon_running().await?;
        let msg = send_request(
            &sock,
            &DaemonReq::Mount {
                manifest_path: None,
                manifest_name: Some(tree_name.clone()),
                mountpoint: mountpoint.clone(),
            },
        )
        .await?
        .into_message()?;

        if json {
            print_json(&serde_json::json!({
                "tree": tree_name,
                "mountpoint": mountpoint,
                "message": msg,
            }))?;
        } else {
            println!("mounted {tree_name} at {} ({msg})", mountpoint.display());
        }
        Ok(())
    }

    pub async fn run_push_tree_command(
        cfg: &Config,
        host_override: Option<&str>,
        opts: PushTreeOptions,
        json: bool,
    ) -> Result<()> {
        let (remote, auth) = resolve_vfs_remote(cfg, host_override)?;
        let remote = remote.context("no cloudbuild host configured (run `cloudbuild host add`)")?;
        let cwd = std::env::current_dir().context("resolve current directory")?;

        let (tree_name, source_dir) = match (opts.tree, opts.path) {
            (Some(tree), Some(src)) => (tree, src),
            (Some(tree), None) => (tree, cwd.join("node_modules")),
            (None, Some(dir)) => detect_tree_for_project(&dir)?,
            (None, None) => detect_tree_for_project(&cwd)?,
        };

        if !source_dir.is_dir() {
            bail!("source directory does not exist: {}", source_dir.display());
        }

        let cache_dir = default_vfs_cache_dir()?;
        let blobs_dir = cache_dir.join("blobs");
        let manifest_out = cache_dir
            .join("manifests")
            .join(format!("{tree_name}.ccfs"));

        let report = ingest_dir(
            &source_dir,
            &blobs_dir,
            &manifest_out,
            IngestOptions::DEFAULT,
        )
        .with_context(|| format!("pack directory {}", source_dir.display()))?;

        push_manifest(
            &manifest_out,
            &blobs_dir,
            &remote,
            &auth,
            Some(&tree_name),
            opts.concurrency.max(1),
        )
        .await?;

        if json {
            print_json(&serde_json::json!({
                "tree": tree_name,
                "source": source_dir,
                "remote": remote,
                "dirs": report.dir_count,
                "files": report.file_count,
                "symlinks": report.symlink_count,
                "logical_bytes": report.logical_bytes,
                "stored_bytes": report.unique_bytes_in_tree,
                "manifest_bytes": report.manifest_bytes,
            }))?;
        } else {
            println!(
                "pushed {tree_name} ({} files, {:.1} MiB logical -> {:.1} MiB zstd) to {remote}",
                report.file_count,
                report.logical_bytes as f64 / (1024.0 * 1024.0),
                report.unique_bytes_in_tree as f64 / (1024.0 * 1024.0),
            );
        }
        Ok(())
    }
}

#[cfg(unix)]
pub use imp::{run_mount_command, run_push_tree_command, spawn_embedded_vfs_daemon};

#[cfg(not(unix))]
pub async fn run_mount_command(
    _cfg: &Config,
    _host_override: Option<&str>,
    _opts: MountOptions,
    _json: bool,
) -> Result<()> {
    anyhow::bail!(
        "`cloudbuild mount` (lazy NFSv3/FUSE VFS) is currently supported on macOS and Linux"
    )
}

#[cfg(not(unix))]
pub async fn run_push_tree_command(
    _cfg: &Config,
    _host_override: Option<&str>,
    _opts: PushTreeOptions,
    _json: bool,
) -> Result<()> {
    anyhow::bail!(
        "`cloudbuild cache push` (CCFS0003 VFS tree push) is currently supported on macOS and Linux"
    )
}
