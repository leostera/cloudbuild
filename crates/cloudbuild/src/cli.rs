use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use cloudbuild_protocol::{
    ArchKind, CapabilityTag, FallbackPolicy, HostName, NodeId, OsKind, RelPath, RelayCapability,
    RouteConstraints, StorageCapability,
};
use cloudbuild_rbe::DiskCasStore;
use serde::Serialize;

use crate::agent::{
    AgentOptions, AgentServiceInstallOptions, ServiceStatusInfo, agent_service_status_info,
    auto_tags_for_this_host, default_agent_state_dir, detect_hostname, install_agent_service,
    run_agent_forever, uninstall_agent_service,
};
use crate::client::{
    RemoteExecRequest, RpcClient, fetch_mesh_nodes, run_remote_cargo_with_options, run_remote_exec,
};
use crate::config::{
    AgentConfig, CacheConfig, CacheTargetConfig, CacheTargetKind, Config, DEFAULT_LOCAL_CACHE_GB,
    DEFAULT_RBE_LISTEN, DEFAULT_RELAY_LISTEN, HostConfig, PathBinding, RbeConfig,
    load_project_cloud_config, normalize_binding_path,
};
use crate::local_mesh::{
    DEFAULT_LOCAL_CONTROL_LISTEN, DirectPeerProbe, serve_local_control_forever,
    snapshot_to_nodes_response, try_local_cache, try_local_nodes,
};
use crate::rbe::{
    BazelrcStatus, RbeServeOptions, ensure_bazelrc_configured, inspect_bazelrc_status,
    maybe_configure_bazelrc, run_rbe_gateway, user_bazelrc_path,
};
use crate::relay::{RelayServerConfig, build_tiered_cas, serve_relay_forever};
use crate::rustc_wrapper::{is_rustc_wrapper_invocation, run_rustc_wrapper};
use crate::server::{ServeOptions, ServerState, serve_forever};
use crate::shim::{
    RouteDecision, ShimmedTool, classify_cargo_args, classify_tool_args, default_shim_dir,
    install_shims, run_local_cargo, run_local_tool, uninstall_shims,
};
use crate::ui::{Term, print_json};

#[derive(Debug, Parser)]
#[command(
    name = "cloudbuild",
    version,
    about = "Streaming remote build engine, multi-OS compute mesh, and REAPI v2.2 Bazel RBE gateway"
)]
struct Cli {
    /// Output machine-readable JSON (works with any subcommand).
    #[arg(long, global = true)]
    json: bool,

    /// Target host name (overrides default host and CLOUDBUILD_HOST).
    #[arg(long, global = true)]
    host: Option<String>,

    /// Run Cargo locally instead of remotely.
    #[arg(long, global = true)]
    local: bool,

    /// Fetch produced artifacts from target/ or output dirs back to the local workspace.
    #[arg(long, global = true)]
    fetch: bool,

    /// Pin this build to a specific mesh node id (e.g. `--node mac-01`).
    #[arg(long, global = true)]
    node: Option<String>,

    /// Require capability tags or toolchains on the build node (repeatable, e.g. `--require ios-signing`).
    #[arg(long = "require", global = true, value_delimiter = ',')]
    require_tags: Vec<String>,

    /// Dynamic capability probe(s) to run lazily across nodes before routing (e.g. `--probe zig`, `--probe spock>=0.17.0`, `--probe cuda=sh:command -v nvidia-smi`).
    #[arg(long = "probe", global = true)]
    probes: Vec<String>,

    /// Require a specific OS on the build node (`linux`, `macos`, `windows`).
    #[arg(long, global = true)]
    os: Option<String>,

    /// Require a specific CPU architecture on the build node (`x86_64`, `aarch64`).
    #[arg(long, global = true)]
    arch: Option<String>,

    /// Require a node with a GPU.
    #[arg(long, global = true)]
    gpu: bool,

    /// Require at least this much RAM (MiB) on the build node.
    #[arg(long = "min-ram-mb", global = true)]
    min_ram_mb: Option<u64>,

    /// Force execution on Cloudflare Containers only (never routes to personal Macs or LAN peers).
    #[arg(long, global = true)]
    cloud: bool,

    /// Disable automatic Cloudflare Container fallback when no mesh agent matches.
    #[arg(long = "no-container", global = true)]
    no_container: bool,

    /// Bypass local daemon hot peer cache and query the upstream hub live.
    #[arg(long, global = true)]
    fresh: bool,

    #[command(subcommand)]
    command: Commands,
}

impl Cli {
    fn is_virtual_cloud_host(&self, cfg: &Config) -> bool {
        self.host.as_deref().is_some_and(|h| {
            h.eq_ignore_ascii_case("cloud")
                && !cfg
                    .hosts
                    .keys()
                    .any(|k| k.as_str().eq_ignore_ascii_case("cloud"))
        })
    }

    fn effective_host_override<'a>(
        &'a self,
        cfg: &Config,
        binding: Option<&'a PathBinding>,
    ) -> Option<&'a str> {
        if let Some(h) = self.host.as_deref()
            && !self.is_virtual_cloud_host(cfg)
        {
            return Some(h);
        }
        binding.and_then(|b| b.host.as_ref().map(|h| h.as_str()))
    }

    fn route_constraints(
        &self,
        cfg: &Config,
        binding: Option<&PathBinding>,
        project_cfg: Option<&crate::config::ProjectCloudConfig>,
    ) -> Result<RouteConstraints> {
        let explicit_cloud = self.cloud || self.is_virtual_cloud_host(cfg);
        let bound_cloud = binding.map(|b| b.cloud).unwrap_or(false);
        let proj_cloud = project_cfg.and_then(|p| p.cloud).unwrap_or(false);
        let cloud_only = explicit_cloud
            || (self.node.is_none()
                && (bound_cloud
                    || (binding.and_then(|b| b.node.as_ref()).is_none() && proj_cloud)));
        if cloud_only && self.no_container {
            anyhow::bail!("--cloud cannot be combined with --no-container");
        }
        let node_str = self.node.as_deref().or_else(|| {
            if cloud_only {
                None
            } else {
                binding
                    .and_then(|b| b.node.as_deref())
                    .or_else(|| project_cfg.and_then(|p| p.node.as_deref()))
            }
        });
        let node = node_str.map(NodeId::parse).transpose()?;

        let mut require_tags = self
            .require_tags
            .iter()
            .filter(|s| !s.trim().is_empty())
            .map(CapabilityTag::parse)
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(b) = binding {
            for t in &b.tags {
                if !t.trim().is_empty() {
                    let tag = CapabilityTag::parse(t)?;
                    if !require_tags.contains(&tag) {
                        require_tags.push(tag);
                    }
                }
            }
        }
        if let Some(proj) = project_cfg {
            for t in &proj.tags {
                if !t.trim().is_empty() {
                    let tag = CapabilityTag::parse(t)?;
                    if !require_tags.contains(&tag) {
                        require_tags.push(tag);
                    }
                }
            }
        }
        if cloud_only {
            let container_tag = CapabilityTag::parse("container")?;
            if !require_tags.contains(&container_tag) {
                require_tags.push(container_tag);
            }
        }

        let mut probes = Vec::new();
        let mut min_versions = std::collections::BTreeMap::new();
        for raw_probe in &self.probes {
            let trimmed = raw_probe.trim();
            if trimmed.is_empty() {
                continue;
            }
            let probe = cloudbuild_protocol::CapabilityProbe::parse_cli_spec(trimmed)?;
            if !require_tags.contains(&probe.name) {
                require_tags.push(probe.name.clone());
            }
            if let Some(min_v) = &probe.min_version {
                min_versions.insert(probe.name.as_str().to_owned(), min_v.clone());
            }
            probes.push(probe);
        }

        let os_str = self
            .os
            .as_deref()
            .or_else(|| binding.and_then(|b| b.os.as_deref()))
            .or_else(|| project_cfg.and_then(|p| p.os.as_deref()));
        let arch_str = self
            .arch
            .as_deref()
            .or_else(|| binding.and_then(|b| b.arch.as_deref()))
            .or_else(|| project_cfg.and_then(|p| p.arch.as_deref()));
        let os = os_str.map(str::parse::<OsKind>).transpose()?;
        let arch = arch_str.map(str::parse::<ArchKind>).transpose()?;
        Ok(RouteConstraints {
            node,
            require_tags,
            min_versions,
            probes,
            os,
            arch,
            gpu: self.gpu,
            min_memory_mb: self.min_ram_mb,
            fallback: if self.no_container {
                FallbackPolicy::None
            } else {
                FallbackPolicy::Container
            },
        })
    }
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Real-time Build Mesh dashboard TUI (streams nodes, LAN latency, cache waterfall, jobs, and live events).
    Dash,

    /// List or inspect registered machines in the CloudBuild Mesh Hub.
    Nodes {
        /// Show all tags and full GPU model names without truncation.
        #[arg(short, long)]
        wide: bool,

        #[command(subcommand)]
        action: Option<NodesAction>,
    },

    /// Show this machine's CloudBuild daemon status, mesh node info, RBE gateway, and tags.
    Status,

    /// Manage the local CloudBuild daemon (`install`, `uninstall`, `run`, `status`).
    Daemon {
        #[command(subcommand)]
        action: DaemonAction,
    },

    /// Bind a directory prefix to a host, cloud container, or node (`bind --host cloud <path>`, `bind ls`, `bind rm <path>`).
    Bind {
        /// `ls`, `rm <path>`, or `<path>` to bind using `--host`, `--cloud`, `--node`, `--os`, `--arch`, `--tag`.
        args: Vec<String>,
    },

    /// View or edit configuration (`ls`, `get`, `set`, `unset`, `path`). Defaults to `ls`.
    Config {
        #[command(subcommand)]
        action: Option<ConfigAction>,
    },

    /// Manage remote build hosts (`ls`, `add`, `rm`, `default`). Defaults to `ls`.
    Host {
        #[command(subcommand)]
        action: Option<HostAction>,
    },

    /// Manage tiered cache targets (`status`, `add`, `rm`, `prune`, `push`).
    Cache {
        #[command(subcommand)]
        action: CacheAction,
    },

    /// Lazy-mount cached dependency trees (`node_modules`, `.venv`) via NFSv3/FUSE with L2 LAN + R2 tiering.
    Mount {
        /// Project directory (auto-detects lockfile) or explicit mountpoint when `--tree` is set.
        path: Option<PathBuf>,

        /// Explicit remote tree manifest name (skips lockfile auto-detection).
        #[arg(long)]
        tree: Option<String>,

        /// Unmount an active VFS mountpoint.
        #[arg(long)]
        unmount: bool,

        /// Show active VFS mounts and L1/L2-LAN/R2 cache hit stats.
        #[arg(long)]
        status: bool,

        /// Run the VFS NFSv3/FUSE daemon in the foreground.
        #[arg(long, hide = true)]
        daemon: bool,

        /// Inspect VFS mounts and socket health.
        #[arg(long)]
        doctor: bool,

        /// Clean up stale sockets or orphaned OS mounts (with `--doctor`).
        #[arg(long)]
        fix: bool,
    },

    /// Run any command remotely (e.g. `cloudbuild -- cargo test` or `cloudbuild exec --artifact-dir dist -- bun run build`).
    Exec {
        /// Directories preserved on the remote host across syncs (e.g. `node_modules`).
        #[arg(long = "preserve-dir")]
        preserve_dirs: Vec<String>,

        /// Output directories to fetch back after success (e.g. `dist`).
        #[arg(long = "artifact-dir")]
        artifact_dirs: Vec<String>,

        /// Program and arguments to execute remotely.
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },

    /// Manage transparent PATH shims (~/.cloudbuild/shims/{cargo,bun,vite,vp}).
    Shim {
        #[command(subcommand)]
        action: ShimAction,
    },

    /// Start a standalone build server (used inside containers; hidden from main help).
    #[command(hide = true)]
    Serve {
        #[arg(long, default_value = "127.0.0.1:7420", env = "CLOUDBUILD_LISTEN")]
        listen: SocketAddr,
        #[arg(long, env = "CLOUDBUILD_STATE_DIR")]
        state_dir: Option<PathBuf>,
        #[arg(long, env = "CLOUDBUILD_TOKEN")]
        token: Option<String>,
        #[arg(long, env = "CLOUDBUILD_ALLOW_UNAUTHENTICATED")]
        allow_unauthenticated: bool,
        #[arg(long, env = "CLOUDBUILD_DOCKER_IMAGE")]
        docker: Option<String>,
        #[arg(long, env = "CLOUDBUILD_CLOUDFLARE")]
        cloudflare: bool,
    },

    /// Shorthand for `cloudbuild daemon install`.
    #[command(hide = true)]
    Install {
        #[arg(long)]
        name: Option<String>,
        #[arg(long = "tag", value_delimiter = ',')]
        tags: Vec<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        docker: Option<String>,
        #[arg(long, default_value_t = 4)]
        max_concurrency: u32,
        #[arg(long = "max-cores")]
        max_cores: Option<u32>,
        #[arg(long = "max-memory-gb")]
        max_memory_gb: Option<u64>,
        #[arg(long = "min-free-ram-gb")]
        min_free_ram_gb: Option<u64>,
        #[arg(long = "max-load-ratio")]
        max_load_ratio: Option<f32>,
        #[arg(long = "low-priority")]
        low_priority: bool,
        #[arg(long = "rbe-listen", default_value = DEFAULT_RBE_LISTEN)]
        rbe_listen: SocketAddr,
        #[arg(long = "no-rbe")]
        no_rbe: bool,
        #[arg(long = "no-agent")]
        no_agent: bool,
        #[arg(long = "no-menubar", alias = "no-tray")]
        no_menubar: bool,
        #[arg(long = "configure-bazelrc")]
        configure_bazelrc: bool,
        #[arg(long = "serve-cache")]
        serve_cache: bool,
        #[arg(long = "cache-max-gb")]
        cache_max_gb: Option<u64>,
        #[arg(long = "cache-dir")]
        cache_dir: Option<PathBuf>,
        #[arg(long)]
        relay: bool,
        #[arg(long = "relay-listen", default_value = DEFAULT_RELAY_LISTEN)]
        relay_listen: SocketAddr,
        #[arg(long = "advertise-url")]
        advertise_url: Option<String>,
        #[arg(long = "relay-token")]
        relay_token: Option<String>,
    },

    /// Shorthand for `cloudbuild daemon uninstall`.
    #[command(hide = true)]
    Uninstall,

    /// Check connectivity and inspect remote host capabilities.
    #[command(hide = true)]
    Ping,

    /// Manage capability tags (prefer `cloudbuild config set daemon.tags ...`).
    #[command(hide = true)]
    Tags {
        #[command(subcommand)]
        action: TagsAction,
    },
}

#[derive(Debug, Subcommand)]
enum ConfigAction {
    /// List all configuration keys and current values (default).
    Ls,
    /// Print the value of a single configuration key (e.g. `rbe.enabled`, `storage.max_gb`).
    Get { key: String },
    /// Set a configuration key to a new value (e.g. `cloudbuild config set rbe.enabled true`).
    Set { key: String, value: String },
    /// Reset a configuration key back to its default.
    Unset { key: String },
    /// Print the config file path (`~/.config/cloudbuild/config.toml`).
    Path,
}

#[derive(Debug, Subcommand)]
enum CacheAction {
    /// Inspect configured + auto-discovered cache tiers, local disk usage, and live peer latency.
    Status,
    /// Add a cache target (disk path, HTTP peer URL, mesh node id, or remote host alias).
    Add {
        /// Unique name for this cache tier (e.g. `linux_01`, `local-nvme`, `r2`).
        name: String,
        /// Target kind: `disk`, `url`, `node`, or `remote`.
        #[arg(long, default_value = "url")]
        kind: String,
        /// URL (for `kind=url`), directory path (for `kind=disk`), node id (for `kind=node`), or host alias (for `kind=remote`).
        target: String,
        /// Optional LRU cap in GiB (for `kind=disk`).
        #[arg(long = "max-gb")]
        max_gb: Option<u64>,
        /// Optional bearer token for `kind=url` or `kind=node`.
        #[arg(long)]
        token: Option<String>,
        /// Mark this target read-only (never push writes to it).
        #[arg(long = "read-only")]
        read_only: bool,
    },
    /// Remove a configured cache target by name.
    Rm { name: String },
    /// Enforce local disk CAS/AC LRU quota immediately and report reclaimed bytes.
    Prune,
    /// Pack and publish a local dependency directory (`node_modules`, `.venv`) as a CCFS0003 VFS tree.
    Push {
        /// Project directory (auto-detects lockfile) or explicit source directory when `--tree` is set.
        path: Option<PathBuf>,
        /// Explicit tree manifest name (skips lockfile auto-detection).
        #[arg(long)]
        tree: Option<String>,
        /// Concurrent blob uploads (default 16).
        #[arg(long, default_value_t = 16)]
        concurrency: usize,
    },
}

#[derive(Debug, Subcommand)]
enum NodesAction {
    /// List registered machines in the mesh (default when no subcommand is given).
    Ls {
        /// Show all tags and full GPU model names without truncation.
        #[arg(short, long)]
        wide: bool,
    },
    /// Show detailed hardware, tags, GPUs, toolchains, and telemetry for one node.
    Info {
        /// Node id (e.g. `mac-01`, `linux_01`, `win_01`).
        node_id: String,
    },
    /// Dynamically probe capabilities across online mesh nodes and cache matched tags/versions.
    Probe {
        /// One or more probe specs (e.g. `zig`, `spock>=0.17.0`, `cuda=sh:nvidia-smi --query-gpu=name --format=csv,noheader`).
        #[arg(required = true)]
        specs: Vec<String>,
        /// Bypass hub TTL cache and re-run probes on all eligible online nodes.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
enum HostAction {
    /// Add or update a remote host.
    Add {
        name: String,
        url: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        cf_access_id: Option<String>,
        #[arg(long)]
        cf_access_secret: Option<String>,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        image: Option<String>,
        #[arg(long)]
        instance: Option<String>,
        #[arg(long)]
        default: bool,
    },
    /// List configured hosts.
    Ls,
    /// Remove a configured host.
    Rm { name: String },
    /// Set the default remote host.
    Default { name: String },
}

#[derive(Debug, Subcommand)]
enum TagsAction {
    /// Add one or more capability tags (e.g. `cloudbuild tags add ios-signing xcode cuda`).
    Add {
        #[arg(required = true)]
        tags: Vec<String>,
    },
    /// Remove one or more capability tags.
    Rm {
        #[arg(required = true)]
        tags: Vec<String>,
    },
    /// List declared, auto-detected, and effective capability tags on this machine.
    Ls,
}

#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum DaemonAction {
    /// Run the daemon in the foreground (mesh agent + local RBE gateway).
    Run {
        /// Node id advertised to the mesh hub (defaults to sanitized hostname).
        #[arg(long, env = "CLOUDBUILD_NODE_NAME")]
        name: Option<String>,

        /// Declared capability tags (repeatable or comma-separated, e.g. `--tag ios-signing,xcode`).
        #[arg(long = "tag", value_delimiter = ',', env = "CLOUDBUILD_TAGS")]
        tags: Vec<String>,

        /// Directory for CAS blobs and remote workspaces on this machine.
        #[arg(long, env = "CLOUDBUILD_STATE_DIR")]
        state_dir: Option<PathBuf>,

        /// Optional Docker image to isolate builds inside.
        #[arg(long, env = "CLOUDBUILD_DOCKER_IMAGE")]
        docker: Option<String>,

        /// Maximum concurrent build jobs accepted by this machine.
        #[arg(long, default_value_t = 4, env = "CLOUDBUILD_MAX_CONCURRENCY")]
        max_concurrency: u32,

        /// Disable the automatic local REAPI v2.2 RBE gateway listener in this daemon.
        #[arg(long = "no-rbe", env = "CLOUDBUILD_NO_RBE")]
        no_rbe: bool,
    },
    /// Install & start a persistent OS service (`launchd` / `systemd --user` / Task Scheduler).
    Install {
        /// Node id advertised to the mesh hub (defaults to sanitized hostname).
        #[arg(long)]
        name: Option<String>,

        /// Declared capability tags (repeatable or comma-separated, e.g. `--tag ios-signing,xcode`).
        #[arg(long = "tag", value_delimiter = ',')]
        tags: Vec<String>,

        /// Directory for CAS blobs and remote workspaces on this machine.
        #[arg(long)]
        state_dir: Option<PathBuf>,

        /// Optional Docker image to isolate builds inside.
        #[arg(long)]
        docker: Option<String>,

        /// Maximum concurrent build jobs accepted by this machine.
        #[arg(long, default_value_t = 4)]
        max_concurrency: u32,

        /// Maximum CPU cores committed to CloudBuild jobs (enforced via CARGO_BUILD_JOBS / Docker --cpus).
        #[arg(long = "max-cores")]
        max_cores: Option<u32>,

        /// Maximum RAM (GiB) committed to CloudBuild jobs.
        #[arg(long = "max-memory-gb")]
        max_memory_gb: Option<u64>,

        /// Minimum free host RAM (GiB) to keep untouched; pauses new jobs when free RAM drops below this.
        #[arg(long = "min-free-ram-gb")]
        min_free_ram_gb: Option<u64>,

        /// Per-node load ceiling (`load_avg_1m / cpu_cores`, e.g. `0.60`) stricter than the cluster default.
        #[arg(long = "max-load-ratio")]
        max_load_ratio: Option<f32>,

        /// Run remote jobs at background/low OS priority (`taskpolicy -b` on macOS, `nice -n 10` on Linux).
        #[arg(long = "low-priority")]
        low_priority: bool,

        /// Local gRPC address for the REAPI v2.2 RBE gateway (default `127.0.0.1:8980`).
        #[arg(long = "rbe-listen", default_value = DEFAULT_RBE_LISTEN)]
        rbe_listen: SocketAddr,

        /// Disable the automatic local REAPI v2.2 RBE gateway listener.
        #[arg(long = "no-rbe")]
        no_rbe: bool,

        /// Client-only mode: run only the local RBE gateway without joining this machine as a mesh worker.
        #[arg(long = "no-agent")]
        no_agent: bool,

        /// Skip installing the desktop Menu Bar / system tray companion (`CloudBuild.app` on macOS, `cloudbuild-tray.service` on Linux).
        #[arg(long = "no-menubar", alias = "no-tray")]
        no_menubar: bool,

        /// Automatically add `build:cloud --remote_executor=...` to ~/.bazelrc without prompting.
        #[arg(long = "configure-bazelrc")]
        configure_bazelrc: bool,

        /// Serve verified `/cas` & `/ac` blobs to mesh peers and advertise the `storage` role.
        #[arg(long = "serve-cache")]
        serve_cache: bool,

        /// Local disk CAS/AC LRU quota in GiB (default `20`).
        #[arg(long = "cache-max-gb")]
        cache_max_gb: Option<u64>,

        /// Directory for local disk CAS/AC blobs (default `~/.cloudbuild/cas`).
        #[arg(long = "cache-dir")]
        cache_dir: Option<PathBuf>,

        /// Enable mesh relay mode (`mac-01 -> relay -> upstream`).
        #[arg(long)]
        relay: bool,

        /// Listen address for `[storage]` / `[relay]` HTTP+WS server (default `0.0.0.0:9876`).
        #[arg(long = "relay-listen", default_value = DEFAULT_RELAY_LISTEN)]
        relay_listen: SocketAddr,

        /// Advertised LAN/Tailscale URL sent to MeshHub (e.g. `http://192.168.1.50:9876`).
        #[arg(long = "advertise-url")]
        advertise_url: Option<String>,

        /// Optional bearer token required from downstream LAN peers.
        #[arg(long = "relay-token")]
        relay_token: Option<String>,
    },
    /// Stop and remove the installed OS background service.
    Uninstall,
    /// Show status of the installed OS background service.
    Status,
    /// Run the desktop system tray companion in the foreground (Linux SNI / AppIndicator).
    #[command(hide = true)]
    Tray,
}

#[derive(Debug, Subcommand)]
enum ShimAction {
    /// Install transparent shims in ~/.cloudbuild/shims/ (default: cargo,bun,vite,vp).
    Install {
        /// Comma-separated tools to shim (cargo, bun, vite, vp).
        #[arg(long, value_delimiter = ',', default_values = ["cargo", "bun", "vite", "vp"])]
        tools: Vec<String>,
    },
    /// Remove installed shims from ~/.cloudbuild/shims/.
    Uninstall,
    /// Show whether shims are installed and active on PATH.
    Status,
}

#[derive(Serialize)]
struct JsonError {
    ok: bool,
    error: String,
}

pub async fn entrypoint() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let json_requested = std::env::args().any(|a| a == "--json");

    match run().await {
        Ok(code) => ExitCode::from(code as u8),
        Err(err) => {
            if json_requested {
                let _ = print_json(&JsonError {
                    ok: false,
                    error: format!("{err:#}"),
                });
            } else {
                eprintln!("cloudbuild: {err:#}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<i32> {
    let raw_args: Vec<String> = std::env::args().collect();

    // 1. Transparent PATH shim mode: invoked as `cargo`, `bun`, `vite`, or `vp` via ~/.cloudbuild/shims/.
    if let Some(arg0) = raw_args.first()
        && let Some(tool) = ShimmedTool::from_argv0(arg0)
    {
        return run_shim_mode(tool, &raw_args[1..]).await;
    }

    // 1b. Cargo `rustc-wrapper = "cloudbuild"` mode: argv[1] is `rustc` path or `"rustc-wrapper"`.
    if is_rustc_wrapper_invocation(&raw_args) {
        return run_rustc_wrapper(&raw_args[1..]).await;
    }

    let cli_args = normalize_cli_args(raw_args);

    let cli = Cli::parse_from(cli_args);
    let json = cli.json;
    let cwd_for_cfg = std::env::current_dir().unwrap_or_default();
    let cfg_for_route = Config::load().unwrap_or_default();
    let binding_for_route = cfg_for_route.resolve_binding(&cwd_for_cfg).cloned();
    let project_cfg = load_project_cloud_config(&cwd_for_cfg);
    let constraints = cli.route_constraints(
        &cfg_for_route,
        binding_for_route.as_ref(),
        project_cfg.as_ref(),
    )?;
    let effective_host = cli
        .effective_host_override(&cfg_for_route, binding_for_route.as_ref())
        .map(ToOwned::to_owned);
    let bind_opts = BindFlags {
        host: cli.host.clone(),
        cloud: cli.cloud,
        node: cli.node.clone(),
        os: cli.os.clone(),
        arch: cli.arch.clone(),
        tags: cli.require_tags.clone(),
    };

    match cli.command {
        Commands::Serve {
            listen,
            state_dir,
            token,
            allow_unauthenticated,
            docker,
            cloudflare,
        } => {
            let state_dir = match state_dir {
                Some(p) => p,
                None => default_state_dir()?,
            };
            serve_forever(ServeOptions {
                listen,
                state_dir,
                token,
                allow_unauthenticated,
                docker_image: docker,
                cloudflare_mode: cloudflare,
            })
            .await?;
            Ok(0)
        }
        Commands::Host { action } => handle_host_action(action.unwrap_or(HostAction::Ls), json),
        Commands::Ping => handle_ping(cli.host.as_deref(), &constraints, json).await,
        Commands::Nodes { wide, action } => match action {
            None => handle_nodes(cli.host.as_deref(), wide, cli.fresh, json).await,
            Some(NodesAction::Ls { wide: ls_wide }) => {
                handle_nodes(cli.host.as_deref(), wide || ls_wide, cli.fresh, json).await
            }
            Some(NodesAction::Info { node_id }) => {
                handle_node_info(cli.host.as_deref(), &node_id, cli.fresh, json).await
            }
            Some(NodesAction::Probe { specs, force }) => {
                handle_nodes_probe(
                    cli.host.as_deref(),
                    &specs,
                    cli.node.as_deref(),
                    force,
                    json,
                )
                .await
            }
        },
        Commands::Bind { args } => handle_bind_action(&bind_opts, &args, json),
        Commands::Config { action } => {
            handle_config_action(action.unwrap_or(ConfigAction::Ls), json)
        }
        Commands::Install {
            name,
            tags,
            state_dir,
            docker,
            max_concurrency,
            max_cores,
            max_memory_gb,
            min_free_ram_gb,
            max_load_ratio,
            low_priority,
            rbe_listen,
            no_rbe,
            no_agent,
            no_menubar,
            configure_bazelrc,
            serve_cache,
            cache_max_gb,
            cache_dir,
            relay,
            relay_listen,
            advertise_url,
            relay_token,
        } => {
            handle_daemon_action(
                cli.host.as_deref(),
                DaemonAction::Install {
                    name,
                    tags,
                    state_dir,
                    docker,
                    max_concurrency,
                    max_cores,
                    max_memory_gb,
                    min_free_ram_gb,
                    max_load_ratio,
                    low_priority,
                    rbe_listen,
                    no_rbe,
                    no_agent,
                    no_menubar,
                    configure_bazelrc,
                    serve_cache,
                    cache_max_gb,
                    cache_dir,
                    relay,
                    relay_listen,
                    advertise_url,
                    relay_token,
                },
                json,
            )
            .await
        }
        Commands::Uninstall => {
            handle_daemon_action(cli.host.as_deref(), DaemonAction::Uninstall, json).await
        }
        Commands::Status => {
            handle_daemon_action(cli.host.as_deref(), DaemonAction::Status, json).await
        }
        Commands::Dash => {
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (host_name, host) = cfg.resolve_host(cli.host.as_deref(), proj.as_ref())?;
            crate::dash::run_dash(cfg, host_name.to_string(), host, json).await
        }
        Commands::Cache { action } => {
            handle_cache_action(cli.host.as_deref(), action, cli.fresh, json).await
        }
        Commands::Mount {
            path,
            tree,
            unmount,
            status,
            daemon,
            doctor,
            fix,
        } => {
            let cfg = Config::load()?;
            crate::vfs_cmd::run_mount_command(
                &cfg,
                cli.host.as_deref(),
                crate::vfs_cmd::MountOptions {
                    path,
                    tree,
                    unmount,
                    status,
                    daemon,
                    doctor,
                    fix,
                },
                json,
            )
            .await?;
            Ok(0)
        }
        Commands::Tags { action } => handle_tags_action(action, json),
        Commands::Daemon { action } => {
            handle_daemon_action(cli.host.as_deref(), action, json).await
        }
        Commands::Shim { action } => handle_shim_action(action, json),
        Commands::Exec {
            preserve_dirs,
            artifact_dirs,
            command,
        } => {
            let (program, rest) = command
                .split_first()
                .context("missing program name for `exec`")?;

            // `cloudbuild -- cargo ...` (and `cargo cloud ...`) automatically gets smart
            // target/ caching, `--local`, and `--fetch` artifact retrieval when no manual
            // preserve/artifact overrides were passed.
            if program == "cargo" && preserve_dirs.is_empty() && artifact_dirs.is_empty() {
                let cargo_args: Vec<String> = rest.to_vec();
                if cli.local {
                    return run_local_cargo(&cargo_args);
                }
                let cwd = std::env::current_dir()?;
                let cfg = Config::load()?;
                let proj = load_project_cloud_config(&cwd);
                let (_name, host) = cfg.resolve_host(effective_host.as_deref(), proj.as_ref())?;
                let fetch = cli.fetch
                    || matches!(
                        classify_cargo_args(&cargo_args),
                        RouteDecision::Remote {
                            fetch_artifacts: true,
                            ..
                        }
                    );
                let summary = run_remote_cargo_with_options(
                    &host,
                    &cwd,
                    cargo_args,
                    fetch,
                    constraints,
                    json,
                )
                .await?;
                if json {
                    #[derive(Serialize)]
                    struct ExecJson<'a> {
                        ok: bool,
                        #[serde(flatten)]
                        summary: &'a crate::client::RemoteBuildSummary,
                    }
                    print_json(&ExecJson {
                        ok: summary.exit_code == 0,
                        summary: &summary,
                    })?;
                }
                return Ok(summary.exit_code);
            }

            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (_name, host) = cfg.resolve_host(effective_host.as_deref(), proj.as_ref())?;
            let preserve_dirs: Vec<RelPath> = preserve_dirs
                .iter()
                .map(RelPath::parse)
                .collect::<Result<_, _>>()?;
            let artifact_dirs: Vec<RelPath> = artifact_dirs
                .iter()
                .map(RelPath::parse)
                .collect::<Result<_, _>>()?;
            let fetch_artifacts = cli.fetch || !artifact_dirs.is_empty();
            let summary = run_remote_exec(
                &host,
                &cwd,
                RemoteExecRequest {
                    program: program.clone(),
                    args: rest.to_vec(),
                    fetch_artifacts,
                    preserve_dirs,
                    artifact_dirs,
                    constraints,
                    capture_output: json,
                },
            )
            .await?;
            if json {
                #[derive(Serialize)]
                struct ExecJson<'a> {
                    ok: bool,
                    #[serde(flatten)]
                    summary: &'a crate::client::RemoteBuildSummary,
                }
                print_json(&ExecJson {
                    ok: summary.exit_code == 0,
                    summary: &summary,
                })?;
            }
            Ok(summary.exit_code)
        }
    }
}

async fn handle_ping(
    host_flag: Option<&str>,
    constraints: &RouteConstraints,
    json: bool,
) -> Result<i32> {
    let cwd = std::env::current_dir()?;
    let cfg = Config::load()?;
    let proj = load_project_cloud_config(&cwd);
    let (name, host) = cfg.resolve_host(host_flag, proj.as_ref())?;
    let mut rpc = RpcClient::connect_with_constraints(&host, None, constraints).await?;
    let info = rpc.host_info().await?;
    let routed = rpc.routed_to().unwrap_or("direct").to_owned();
    rpc.close().await;

    if json {
        #[derive(Serialize)]
        struct PingJson {
            ok: bool,
            host: String,
            routed_to: String,
            url: String,
            target_triple: String,
            os: String,
            arch: String,
            runner: String,
            cpus: usize,
            tools: std::collections::BTreeMap<String, String>,
        }
        print_json(&PingJson {
            ok: true,
            host: name.to_string(),
            routed_to: routed,
            url: host.url,
            target_triple: info.target_triple,
            os: info.os,
            arch: info.arch,
            runner: format!("{:?}", info.runner).to_ascii_lowercase(),
            cpus: info.cpus,
            tools: info.tools,
        })?;
        return Ok(0);
    }

    let term = Term::stdout();
    term.section(&format!(
        "{}  {}",
        term.ok_badge("Connected"),
        term.dim(&format!("({name})"))
    ));
    term.kv("Routed to", &term.cyan(&routed));
    term.kv("URL", &host.url);
    term.kv(
        "Platform",
        &format!("{} ({} cores)", info.target_triple, info.cpus),
    );
    term.kv("Runner", &format!("{:?}", info.runner).to_ascii_lowercase());
    if !info.tools.is_empty() {
        let mut tool_list: Vec<String> = info
            .tools
            .iter()
            .map(|(k, v)| {
                let stripped = v.strip_prefix(k).map(str::trim_start).unwrap_or(v.as_str());
                let short = stripped.split_whitespace().next().unwrap_or(stripped);
                format!("{k} {short}")
            })
            .collect();
        tool_list.sort();
        term.kv("Tools", &tool_list.join(", "));
    }
    Ok(0)
}

async fn handle_nodes(host_flag: Option<&str>, wide: bool, fresh: bool, json: bool) -> Result<i32> {
    let local_cfg = Config::load().unwrap_or_default();
    let self_node_id = local_cfg
        .agent
        .as_ref()
        .and_then(|a| a.name.as_ref().map(|n| n.as_str().to_owned()));

    let (resp, direct_peers, upstream_rtt_ms) = if !fresh
        && host_flag.is_none()
        && let Some(snap) = try_local_nodes().await
    {
        let peers = snap.direct_peers.clone();
        let rtt = snap.upstream_rtt_ms;
        (snapshot_to_nodes_response(snap), peers, rtt)
    } else {
        let cwd = std::env::current_dir()?;
        let proj = load_project_cloud_config(&cwd);
        let (_name, host) = local_cfg.resolve_host(host_flag, proj.as_ref())?;
        let started = std::time::Instant::now();
        let resp = fetch_mesh_nodes(&host).await?;
        let rtt = Some(started.elapsed().as_millis() as u64);
        (resp, std::collections::BTreeMap::new(), rtt)
    };
    if json {
        print_json(&resp)?;
        return Ok(0);
    }

    let term = Term::stdout();
    if resp.nodes.is_empty() {
        println!(
            "{}",
            term.warn_badge(
                "No mesh nodes registered yet — run `cloudbuild daemon install` on a machine to join."
            )
        );
        return Ok(0);
    }

    let mut online_count = 0usize;
    let mut offline_count = 0usize;
    let mut rows = Vec::with_capacity(resp.nodes.len());

    for n in &resp.nodes {
        let status = if n.online {
            online_count += 1;
            term.ok_badge("online")
        } else {
            offline_count += 1;
            term.off_badge("offline")
        };
        let latency = if !n.online {
            term.dim("-")
        } else if self_node_id
            .as_deref()
            .is_some_and(|me| me.eq_ignore_ascii_case(n.node_id.as_str()))
        {
            term.dim("local")
        } else if let Some(p) = direct_peers.get(n.node_id.as_str())
            && p.direct
        {
            term.cyan(&format!("{}ms lan", p.latency_ms))
        } else if let Some(ms) = upstream_rtt_ms {
            term.dim(&format!("{ms}ms hub"))
        } else {
            term.dim("hub")
        };
        let plat = format!("{}/{}", n.capabilities.os, n.capabilities.arch);
        let jobs = format!(
            "{}/{}",
            n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0),
            n.capabilities.max_concurrency
        );
        let ram = match &n.telemetry {
            Some(t) if n.capabilities.total_memory_mb > 0 => format!(
                "{:.0}/{:.0}G",
                t.free_memory_mb as f64 / 1024.0,
                n.capabilities.total_memory_mb as f64 / 1024.0
            ),
            _ if n.capabilities.total_memory_mb > 0 => {
                format!("-/{:.0}G", n.capabilities.total_memory_mb as f64 / 1024.0)
            }
            _ => "-".to_owned(),
        };
        let load = match &n.telemetry {
            Some(t) if n.online => format!("{:.2}", t.load_avg_1m),
            _ => "-".to_owned(),
        };
        let tags_col = format_node_tags(&term, &n.capabilities.tags, &n.capabilities.gpus, wide);
        let node_label = if n.online {
            term.bold(n.node_id.as_str())
        } else {
            term.dim(n.node_id.as_str())
        };
        rows.push(vec![
            node_label, status, latency, plat, jobs, ram, load, tags_col,
        ]);
    }

    let headers: &[&str] = if wide {
        &[
            "NODE",
            "STATUS",
            "LATENCY",
            "PLATFORM",
            "JOBS",
            "RAM",
            "LOAD",
            "TAGS / GPUS",
        ]
    } else {
        &[
            "NODE", "STATUS", "LATENCY", "PLATFORM", "JOBS", "RAM", "LOAD", "TAGS",
        ]
    };
    term.table(headers, &rows);
    let footer = if wide {
        format!("{online_count} online · {offline_count} offline")
    } else {
        format!("{online_count} online · {offline_count} offline  (use -w for all tags & GPUs)")
    };
    println!("\n{}", term.dim(&footer));
    Ok(0)
}

async fn handle_node_info(
    host_flag: Option<&str>,
    node_id: &str,
    fresh: bool,
    json: bool,
) -> Result<i32> {
    let (resp, direct_peer): (_, Option<DirectPeerProbe>) = if !fresh
        && host_flag.is_none()
        && let Some(snap) = try_local_nodes().await
    {
        let peer = snap
            .direct_peers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(node_id))
            .map(|(_, v)| v.clone());
        (snapshot_to_nodes_response(snap), peer)
    } else {
        let cwd = std::env::current_dir()?;
        let cfg = Config::load()?;
        let proj = load_project_cloud_config(&cwd);
        let (_name, host) = cfg.resolve_host(host_flag, proj.as_ref())?;
        (fetch_mesh_nodes(&host).await?, None)
    };
    let node = resp
        .nodes
        .into_iter()
        .find(|n| n.node_id.as_str().eq_ignore_ascii_case(node_id))
        .ok_or_else(|| anyhow::anyhow!("unknown mesh node `{node_id}`"))?;

    if json {
        print_json(&node)?;
        return Ok(0);
    }

    let term = Term::stdout();
    let status = if node.online {
        match &direct_peer {
            Some(p) if p.direct => {
                term.ok_badge(&format!("online · direct LAN ({}ms)", p.latency_ms))
            }
            _ => term.ok_badge("online"),
        }
    } else {
        term.off_badge("offline")
    };
    term.section(&format!("{}  {}", term.bold(node.node_id.as_str()), status));
    term.kv("Hostname", &node.capabilities.hostname);
    term.kv(
        "Platform",
        &format!(
            "{}/{} ({} cores)",
            node.capabilities.os, node.capabilities.arch, node.capabilities.cpu_cores
        ),
    );
    let active_jobs = node.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
    term.kv(
        "Jobs",
        &format!("{active_jobs}/{}", node.capabilities.max_concurrency),
    );
    let ram = match &node.telemetry {
        Some(t) if node.capabilities.total_memory_mb > 0 => format!(
            "{:.1} GiB free / {:.1} GiB total",
            t.free_memory_mb as f64 / 1024.0,
            node.capabilities.total_memory_mb as f64 / 1024.0
        ),
        _ if node.capabilities.total_memory_mb > 0 => {
            format!(
                "{:.1} GiB total",
                node.capabilities.total_memory_mb as f64 / 1024.0
            )
        }
        _ => "-".to_owned(),
    };
    term.kv("Memory", &ram);
    if let Some(t) = &node.telemetry {
        term.kv("Load (1m)", &format!("{:.2}", t.load_avg_1m));
        if t.disk_free_gb > 0 {
            term.kv("Disk free", &format!("{} GiB", t.disk_free_gb));
        }
    }
    let tags: Vec<&str> = node
        .capabilities
        .tags
        .iter()
        .map(CapabilityTag::as_str)
        .collect();
    term.kv(
        "Tags",
        &if tags.is_empty() {
            term.dim("none")
        } else {
            tags.join(", ")
        },
    );
    if !node.capabilities.gpus.is_empty() {
        let gpus: Vec<String> = node
            .capabilities
            .gpus
            .iter()
            .map(|g| match g.vram_mb {
                Some(v) => format!("{} ({} GiB)", g.model, v / 1024),
                None => g.model.clone(),
            })
            .collect();
        term.kv("GPUs", &gpus.join(", "));
    }
    if let Some(sc) = &node.capabilities.storage {
        term.kv(
            "Storage",
            &format!(
                "{}  ({:.2} / {:.1} GiB)",
                sc.url,
                sc.used_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                sc.max_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
            ),
        );
    }
    if let Some(rc) = &node.capabilities.relay {
        let mode = if rc.caching { "caching" } else { "passthrough" };
        term.kv("Relay", &format!("{} -> {} ({mode})", rc.url, rc.upstream));
    }
    if !node.capabilities.properties.is_empty() {
        let props: Vec<String> = node
            .capabilities
            .properties
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        term.kv("Properties", &props.join(", "));
    }
    if !node.capabilities.toolchains.is_empty() {
        term.kv("Toolchains", &node.capabilities.toolchains.join(", "));
    }
    if let Some(t) = &node.telemetry
        && !t.warm_workspaces.is_empty()
    {
        let ws_list: Vec<&str> = t.warm_workspaces.iter().map(|w| w.as_str()).collect();
        term.kv("Warm caches", &ws_list.join(", "));
    }
    term.kv("Total jobs", &node.total_jobs.to_string());
    if !node.last_seen_at.is_empty() {
        term.kv("Last seen", &node.last_seen_at);
    }
    Ok(0)
}

async fn handle_nodes_probe(
    host_flag: Option<&str>,
    specs: &[String],
    node_filter: Option<&str>,
    force: bool,
    json: bool,
) -> Result<i32> {
    let probes: Vec<cloudbuild_protocol::CapabilityProbe> = specs
        .iter()
        .map(|s| cloudbuild_protocol::CapabilityProbe::parse_cli_spec(s))
        .collect::<Result<Vec<_>, _>>()?;
    let cfg = Config::load()?;
    let (_, host) = cfg.resolve_host(host_flag, None)?;
    let filter_vec = node_filter.map(|n| vec![n.to_owned()]);
    let resp =
        crate::client::probe_mesh_nodes(&host, &probes, filter_vec.as_deref(), force).await?;

    if json {
        println!("{}", serde_json::to_string_pretty(&resp)?);
        return Ok(0);
    }

    let term = Term::stdout();
    term.section(&format!(
        "Capability Probe  {}",
        term.dim(&format!(
            "{} probed · {} cached",
            resp.probed_nodes, resp.cached_nodes
        ))
    ));
    let mut rows: Vec<Vec<String>> = Vec::new();
    for report in &resp.reports {
        for r in &report.results {
            let status = if r.matched {
                if report.cached {
                    term.ok_badge("matched (cached)")
                } else {
                    term.ok_badge("matched")
                }
            } else {
                term.off_badge("missing")
            };
            let detail = if r.matched {
                r.version
                    .clone()
                    .or_else(|| r.value.clone())
                    .unwrap_or_else(|| "ok".to_owned())
            } else {
                r.reason.clone().unwrap_or_else(|| "not found".to_owned())
            };
            rows.push(vec![
                term.bold(&report.node_id),
                r.name.as_str().to_owned(),
                status,
                detail,
                if report.cached {
                    term.dim("0ms")
                } else {
                    format!("{}ms", r.duration_ms)
                },
            ]);
        }
    }
    if rows.is_empty() {
        println!("  {}", term.dim("No online nodes matched probe scope."));
    } else {
        term.table(
            &["NODE", "CAPABILITY", "STATUS", "VALUE / REASON", "TIME"],
            &rows,
        );
    }
    Ok(0)
}

fn format_node_tags(
    term: &Term,
    tags: &BTreeSet<CapabilityTag>,
    gpus: &[cloudbuild_protocol::GpuInfo],
    wide: bool,
) -> String {
    if wide {
        let mut all: Vec<String> = tags.iter().map(|t| t.as_str().to_owned()).collect();
        for gpu in gpus {
            let g = match gpu.vram_mb {
                Some(v) => format!("gpu:{} ({}G)", gpu.model, v / 1024),
                None => format!("gpu:{}", gpu.model),
            };
            all.push(g);
        }
        return if all.is_empty() {
            term.dim("-")
        } else {
            all.join(", ")
        };
    }

    const MAX_COMPACT_TAGS: usize = 3;
    // Surface distinctive routing tags first (signing, specific GPUs, cuda, ollama, docker,
    // xcode, msvc) ahead of common/generic tags (rust, bun, go, gpu, apple-silicon, metal).
    let mut ranked: Vec<&str> = tags.iter().map(CapabilityTag::as_str).collect();
    ranked.sort_by_key(|t| {
        let tier: u8 = match *t {
            "storage" | "relay" | "ios-signing" | "macos-signing" | "cuda" | "ollama"
            | "docker" | "podman" | "xcode" | "msvc" | "nix" => 0,
            "gpu" | "apple-silicon" | "metal" | "windows" | "linux" | "macos" | "rust" | "bun"
            | "go" | "zig" | "bazel" | "buck2" => 2,
            // Custom user-declared tags (e.g. `gpu-01`, `staging`, `arm-dev`) stay high priority.
            _ => 1,
        };
        (tier, *t)
    });

    if ranked.is_empty() {
        return term.dim("-");
    }

    let shown = &ranked[..ranked.len().min(MAX_COMPACT_TAGS)];
    let extra = ranked.len().saturating_sub(shown.len());
    if extra > 0 {
        format!("{} {}", shown.join(", "), term.dim(&format!("+{extra}")))
    } else {
        shown.join(", ")
    }
}

async fn handle_daemon_action(
    host_flag: Option<&str>,
    action: DaemonAction,
    json: bool,
) -> Result<i32> {
    match action {
        DaemonAction::Run {
            name,
            tags,
            state_dir,
            docker,
            max_concurrency,
            no_rbe,
        } => {
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let saved = cfg.agent.clone().unwrap_or_default();
            let rbe_cfg = cfg.rbe.clone().unwrap_or_default();
            let proj = load_project_cloud_config(&cwd);
            let effective_host = host_flag
                .map(ToOwned::to_owned)
                .or_else(|| saved.host.as_ref().map(|h| h.as_str().to_owned()));
            let (_host_name, host) = cfg.resolve_host(effective_host.as_deref(), proj.as_ref())?;

            let rbe_enabled = !no_rbe && rbe_cfg.enabled;
            let rbe_listen: SocketAddr = rbe_cfg
                .listen
                .parse()
                .with_context(|| format!("invalid [rbe].listen address {:?}", rbe_cfg.listen))?;

            let storage_cfg = cfg.storage.clone().unwrap_or_default();
            let relay_cfg = cfg.relay.clone().unwrap_or_default();
            let node_id = match name {
                Some(n) => NodeId::parse(n)?,
                None => saved
                    .name
                    .unwrap_or_else(|| NodeId::from_hostname(&detect_hostname())),
            };

            let disk_store = if storage_cfg.enabled || (relay_cfg.enabled && relay_cfg.caching) {
                Some(Arc::new(DiskCasStore::open(
                    storage_cfg.resolved_dir(),
                    storage_cfg.max_bytes(),
                )?))
            } else {
                None
            };

            let peer_http_enabled = storage_cfg.enabled || relay_cfg.enabled;
            let peer_listen_str = if relay_cfg.enabled {
                relay_cfg.listen.clone()
            } else {
                storage_cfg.listen.clone()
            };
            let peer_listen: SocketAddr = peer_listen_str.parse().with_context(|| {
                format!("invalid relay/storage listen address {peer_listen_str:?}")
            })?;

            let relay_upstream = if relay_cfg.enabled {
                let up_name = relay_cfg
                    .upstream
                    .as_ref()
                    .map(|h| h.as_str())
                    .or(effective_host.as_deref());
                let (_n, h) = cfg.resolve_host(up_name, proj.as_ref())?;
                Some(h)
            } else {
                None
            };

            let advertised_storage = if storage_cfg.enabled {
                let url = storage_cfg.advertise_url.clone().unwrap_or_else(|| {
                    format!("http://{}:{}", detect_hostname(), peer_listen.port())
                });
                let used = disk_store
                    .as_ref()
                    .map(|s| s.stats().used_bytes)
                    .unwrap_or(0);
                Some(StorageCapability {
                    url,
                    max_bytes: storage_cfg.max_bytes(),
                    used_bytes: used,
                })
            } else {
                None
            };

            let advertised_relay = if relay_cfg.enabled {
                let url = relay_cfg
                    .advertise_url
                    .clone()
                    .or_else(|| storage_cfg.advertise_url.clone())
                    .unwrap_or_else(|| {
                        format!("http://{}:{}", detect_hostname(), peer_listen.port())
                    });
                let upstream_label = relay_cfg
                    .upstream
                    .as_ref()
                    .map(|h| h.as_str().to_owned())
                    .or_else(|| effective_host.clone())
                    .unwrap_or_else(|| host.url.clone());
                Some(RelayCapability {
                    url,
                    upstream: upstream_label,
                    caching: relay_cfg.caching && disk_store.is_some(),
                })
            } else {
                None
            };

            let resolved_state_dir = state_dir
                .or(saved.state_dir)
                .unwrap_or_else(default_agent_state_dir);
            let docker_image = docker.or(saved.docker);
            let job_limits = crate::server::JobResourceLimits {
                max_cores: saved.max_cores.filter(|&c| c > 0),
                max_memory_mb: saved
                    .max_memory_gb
                    .filter(|&g| g > 0)
                    .map(|g| g.saturating_mul(1024)),
                low_priority: saved.low_priority,
            };
            let compute_state = if saved.enabled {
                Some(ServerState::open_for_agent_with_limits(
                    &resolved_state_dir,
                    docker_image.clone(),
                    job_limits,
                )?)
            } else {
                None
            };

            // Always start the local loopback hot peer table & P2P router (`127.0.0.1:8981`).
            if let Ok(ctrl_addr) = DEFAULT_LOCAL_CONTROL_LISTEN.parse::<SocketAddr>() {
                let ctrl_host = host.clone();
                let ctrl_node = Some(node_id.as_str().to_owned());
                tokio::spawn(async move {
                    if let Err(err) =
                        serve_local_control_forever(ctrl_addr, ctrl_host, ctrl_node).await
                    {
                        tracing::warn!(listen = %ctrl_addr, err = %err, "local mesh control listener failed");
                    }
                });
            }

            // On Unix hosts, also host the lazy NFSv3/FUSE VFS daemon (`~/.cloudbuild/vfs.sock`)
            // and Mesh Docker Proxy (`~/.cloudbuild/docker.sock` -> remote linux/x86_64 Docker peer).
            #[cfg(unix)]
            {
                let vfs_cfg = cfg.clone();
                let vfs_host = host_flag.map(str::to_owned);
                tokio::spawn(async move {
                    // Brief delay so local_mesh populates LAN storage peers before VFS queries them.
                    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
                    if let Err(err) =
                        crate::vfs_cmd::spawn_embedded_vfs_daemon(&vfs_cfg, vfs_host.as_deref())
                            .await
                    {
                        tracing::debug!(err = %err, "embedded VFS daemon exited");
                    }
                });

                let docker_host = host.clone();
                let docker_self_node = Some(node_id.as_str().to_owned());
                tokio::spawn(async move {
                    if let Err(err) = crate::docker_proxy::serve_mesh_docker_proxy_forever(
                        docker_host,
                        docker_self_node,
                    )
                    .await
                    {
                        tracing::debug!(err = %err, "mesh docker proxy exited");
                    }
                });
            }

            let shared_active_jobs = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
            let heartbeat_wake = std::sync::Arc::new(tokio::sync::Notify::new());

            if peer_http_enabled {
                let relay_srv_cfg = RelayServerConfig {
                    node_id: node_id.clone(),
                    listen: peer_listen,
                    storage: disk_store.clone(),
                    upstream: relay_upstream.or_else(|| Some(host.clone())),
                    compute_state,
                    active_jobs: Some(std::sync::Arc::clone(&shared_active_jobs)),
                    heartbeat_wake: Some(std::sync::Arc::clone(&heartbeat_wake)),
                    inbound_token: relay_cfg
                        .token
                        .clone()
                        .or_else(|| storage_cfg.token.clone()),
                    max_hops: relay_cfg.max_hops,
                    caching: relay_cfg.caching || !relay_cfg.enabled,
                };
                if !saved.enabled && !rbe_enabled {
                    serve_relay_forever(relay_srv_cfg).await?;
                    return Ok(0);
                }
                tokio::spawn(async move {
                    if let Err(err) = serve_relay_forever(relay_srv_cfg).await {
                        tracing::warn!(err = %err, "peer storage/relay listener failed");
                    }
                });
            }

            if !saved.enabled {
                if !rbe_enabled {
                    anyhow::bail!(
                        "all daemon roles ([agent], [rbe], [storage], [relay]) are disabled; nothing to run"
                    );
                }
                run_rbe_gateway(RbeServeOptions {
                    listen: rbe_listen,
                    host,
                    default_constraints: RouteConstraints::default(),
                })
                .await?;
                return Ok(0);
            }

            if rbe_enabled {
                let rbe_host = host.clone();
                tokio::spawn(async move {
                    if let Err(err) = run_rbe_gateway(RbeServeOptions {
                        listen: rbe_listen,
                        host: rbe_host,
                        default_constraints: RouteConstraints::default(),
                    })
                    .await
                    {
                        tracing::warn!(
                            listen = %rbe_listen,
                            err = %err,
                            "local RBE gateway listener failed (mesh agent continues running)"
                        );
                    }
                });
            }

            let parsed_tags = tags
                .iter()
                .filter(|s| !s.trim().is_empty())
                .map(CapabilityTag::parse)
                .collect::<Result<Vec<_>, _>>()?;
            let max_conc = saved.max_concurrency.unwrap_or(max_concurrency);
            run_agent_forever(AgentOptions {
                host,
                node_id,
                tags: parsed_tags,
                state_dir: resolved_state_dir,
                docker_image,
                max_concurrency: max_conc,
                max_cores: saved.max_cores,
                max_memory_gb: saved.max_memory_gb,
                min_free_ram_gb: saved.min_free_ram_gb,
                max_load_ratio: saved.max_load_ratio,
                low_priority: saved.low_priority,
                storage: advertised_storage,
                relay: advertised_relay,
                shared_active_jobs: Some(shared_active_jobs),
                heartbeat_wake: Some(heartbeat_wake),
            })
            .await?;
            Ok(0)
        }
        DaemonAction::Install {
            name,
            tags,
            state_dir,
            docker,
            max_concurrency,
            max_cores,
            max_memory_gb,
            min_free_ram_gb,
            max_load_ratio,
            low_priority,
            rbe_listen,
            no_rbe,
            no_agent,
            no_menubar,
            configure_bazelrc,
            serve_cache,
            cache_max_gb,
            cache_dir,
            relay,
            relay_listen,
            advertise_url,
            relay_token,
        } => {
            if no_rbe && no_agent && !serve_cache && !relay {
                anyhow::bail!(
                    "cannot disable all daemon roles (--no-rbe and --no-agent without --serve-cache or --relay)"
                );
            }
            let mut cfg = Config::load()?;
            let mut agent_cfg = cfg.agent.clone().unwrap_or_default();
            let node_id = match name {
                Some(n) => NodeId::parse(n)?,
                None => agent_cfg
                    .name
                    .clone()
                    .unwrap_or_else(|| NodeId::from_hostname(&detect_hostname())),
            };
            agent_cfg.enabled = !no_agent;
            agent_cfg.name = Some(node_id.clone());
            if let Some(h) = host_flag {
                agent_cfg.host = Some(HostName::parse(h)?);
            }
            for raw in &tags {
                if !raw.trim().is_empty() {
                    agent_cfg.tags.insert(CapabilityTag::parse(raw)?);
                }
            }
            let resolved_state_dir = state_dir
                .or_else(|| agent_cfg.state_dir.clone())
                .unwrap_or_else(default_agent_state_dir);
            agent_cfg.state_dir = Some(resolved_state_dir.clone());
            if docker.is_some() {
                agent_cfg.docker = docker.clone();
            }
            agent_cfg.max_concurrency = Some(max_concurrency.max(1));
            if let Some(c) = max_cores {
                anyhow::ensure!(c >= 1, "--max-cores must be >= 1");
                agent_cfg.max_cores = Some(c);
            }
            if let Some(g) = max_memory_gb {
                anyhow::ensure!(g >= 1, "--max-memory-gb must be >= 1");
                agent_cfg.max_memory_gb = Some(g);
            }
            if let Some(g) = min_free_ram_gb {
                anyhow::ensure!(g >= 1, "--min-free-ram-gb must be >= 1");
                agent_cfg.min_free_ram_gb = Some(g);
            }
            if let Some(r) = max_load_ratio {
                anyhow::ensure!(
                    r.is_finite() && r > 0.0 && r <= 4.0,
                    "--max-load-ratio must be in (0.0, 4.0]"
                );
                agent_cfg.max_load_ratio = Some(r);
            }
            if low_priority {
                agent_cfg.low_priority = true;
            }
            cfg.agent = Some(agent_cfg.clone());
            cfg.rbe = Some(RbeConfig {
                enabled: !no_rbe,
                listen: rbe_listen.to_string(),
            });

            if serve_cache || cache_max_gb.is_some() || cache_dir.is_some() {
                let mut sc = cfg.storage.clone().unwrap_or_default();
                if serve_cache {
                    sc.enabled = true;
                }
                if let Some(gb) = cache_max_gb {
                    sc.max_gb = gb;
                }
                if let Some(dir) = cache_dir {
                    sc.dir = Some(dir);
                }
                sc.listen = relay_listen.to_string();
                if advertise_url.is_some() {
                    sc.advertise_url = advertise_url.clone();
                }
                if relay_token.is_some() {
                    sc.token = relay_token.clone();
                }
                cfg.storage = Some(sc);
            }

            if relay {
                let mut rc = cfg.relay.clone().unwrap_or_default();
                rc.enabled = true;
                rc.listen = relay_listen.to_string();
                if advertise_url.is_some() {
                    rc.advertise_url = advertise_url.clone();
                }
                if let Some(h) = host_flag {
                    rc.upstream = Some(HostName::parse(h)?);
                }
                if relay_token.is_some() {
                    rc.token = relay_token.clone();
                }
                cfg.relay = Some(rc);
            }

            cfg.save()?;

            let path = install_agent_service(&AgentServiceInstallOptions {
                host_name: host_flag
                    .map(ToOwned::to_owned)
                    .or_else(|| agent_cfg.host.as_ref().map(|h| h.as_str().to_owned())),
                node_id: node_id.clone(),
                tags: agent_cfg.tags.iter().cloned().collect(),
                state_dir: resolved_state_dir,
                docker_image: agent_cfg.docker.clone(),
                max_concurrency: max_concurrency.max(1),
            })?;

            let menubar_result: Option<Result<PathBuf>> = if !no_menubar {
                if cfg!(target_os = "macos") {
                    Some(crate::agent::install_macos_menubar())
                } else if cfg!(target_os = "linux") {
                    Some(crate::agent::install_linux_tray())
                } else {
                    None
                }
            } else {
                None
            };

            if json {
                if !no_rbe
                    && configure_bazelrc
                    && let Some(bpath) = user_bazelrc_path()
                {
                    let _ = ensure_bazelrc_configured(&bpath, rbe_listen)?;
                }
                let bazelrc = if !no_rbe {
                    Some(inspect_bazelrc_status(rbe_listen))
                } else {
                    None
                };
                let (menubar_path, menubar_error) = match &menubar_result {
                    Some(Ok(p)) => (Some(p.display().to_string()), None),
                    Some(Err(e)) => (None, Some(e.to_string())),
                    None => (None, None),
                };
                #[derive(Serialize)]
                struct InstallJson {
                    ok: bool,
                    node: String,
                    service_path: String,
                    agent_enabled: bool,
                    declared_tags: Vec<String>,
                    rbe_enabled: bool,
                    rbe_listen: Option<String>,
                    bazelrc: Option<BazelrcStatus>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    menubar_app: Option<String>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    menubar_error: Option<String>,
                }
                print_json(&InstallJson {
                    ok: true,
                    node: node_id.as_str().to_owned(),
                    service_path: path.display().to_string(),
                    agent_enabled: agent_cfg.enabled,
                    declared_tags: agent_cfg
                        .tags
                        .iter()
                        .map(|t| t.as_str().to_owned())
                        .collect(),
                    rbe_enabled: !no_rbe,
                    rbe_listen: (!no_rbe).then(|| format!("grpc://{rbe_listen}")),
                    bazelrc,
                    menubar_app: menubar_path,
                    menubar_error,
                })?;
                return Ok(0);
            }

            let term = Term::stdout();
            let all_tags: Vec<&str> = agent_cfg.tags.iter().map(|t| t.as_str()).collect();
            term.check_line(&format!(
                "Installed & started CloudBuild daemon {}",
                term.bold(node_id.as_str())
            ));
            term.kv("Service", &path.display().to_string());
            if agent_cfg.enabled {
                term.kv(
                    "Mesh agent",
                    &format!(
                        "{}  {}",
                        term.ok_badge("enabled"),
                        term.dim(&format!("tags: [{}]", all_tags.join(", ")))
                    ),
                );
            } else {
                term.kv("Mesh agent", &term.off_badge("disabled (--no-agent)"));
            }
            if !no_rbe {
                term.kv(
                    "RBE gateway",
                    &term.ok_badge(&format!("grpc://{rbe_listen}")),
                );
                term.kv(
                    "Bazel",
                    &format!("bazel build --remote_executor=grpc://{rbe_listen} //..."),
                );
                maybe_configure_bazelrc(rbe_listen, configure_bazelrc)?;
            } else {
                term.kv("RBE gateway", &term.off_badge("disabled (--no-rbe)"));
            }
            let tray_label = if cfg!(target_os = "linux") {
                "Desktop tray"
            } else {
                "Menu bar"
            };
            match menubar_result {
                Some(Ok(app_path)) => {
                    term.kv(
                        tray_label,
                        &format!(
                            "{}  {}",
                            term.ok_badge("installed"),
                            term.dim(&app_path.display().to_string())
                        ),
                    );
                }
                Some(Err(err)) => {
                    term.kv(
                        tray_label,
                        &term.dim(&format!("skipped ({err})")),
                    );
                }
                None if cfg!(target_os = "macos") || cfg!(target_os = "linux") => {
                    term.kv(tray_label, &term.off_badge("disabled (--no-menubar)"));
                }
                None => {}
            }
            Ok(0)
        }
        DaemonAction::Uninstall => {
            let removed = uninstall_agent_service()?;
            if json {
                #[derive(Serialize)]
                struct UninstallJson {
                    ok: bool,
                    removed: bool,
                    service_path: Option<String>,
                }
                print_json(&UninstallJson {
                    ok: true,
                    removed: removed.is_some(),
                    service_path: removed.map(|p| p.display().to_string()),
                })?;
                return Ok(0);
            }
            let term = Term::stdout();
            match removed {
                Some(p) => term.check_line(&format!("Removed CloudBuild daemon ({})", p.display())),
                None => println!("{}", term.dim("CloudBuild daemon was not installed.")),
            }
            Ok(0)
        }
        DaemonAction::Status => {
            let cfg = Config::load()?;
            let agent_cfg = cfg.agent.unwrap_or_default();
            let rbe_cfg = cfg.rbe.unwrap_or_default();
            let node = agent_cfg
                .name
                .map(|n| n.as_str().to_string())
                .unwrap_or_else(|| {
                    NodeId::from_hostname(&detect_hostname())
                        .as_str()
                        .to_string()
                });
            let declared: Vec<String> = agent_cfg
                .tags
                .iter()
                .map(|t| t.as_str().to_owned())
                .collect();
            let auto_set = auto_tags_for_this_host();
            let auto_list: Vec<String> = auto_set.iter().map(|t| t.as_str().to_owned()).collect();
            let service = agent_service_status_info()?;

            let rbe_listening = if rbe_cfg.enabled {
                matches!(
                    tokio::time::timeout(
                        std::time::Duration::from_millis(150),
                        tokio::net::TcpStream::connect(&rbe_cfg.listen),
                    )
                    .await,
                    Ok(Ok(_))
                )
            } else {
                false
            };

            let bazelrc = rbe_cfg
                .listen
                .parse::<SocketAddr>()
                .ok()
                .map(inspect_bazelrc_status);

            if json {
                #[derive(Serialize)]
                struct RbeStatusJson {
                    enabled: bool,
                    listening: bool,
                    endpoint: String,
                }
                #[derive(Serialize)]
                struct AgentStatusJson {
                    enabled: bool,
                    declared_tags: Vec<String>,
                    auto_tags: Vec<String>,
                }
                #[derive(Serialize)]
                struct StatusJson {
                    node: String,
                    default_host: Option<String>,
                    service: ServiceStatusInfo,
                    agent: AgentStatusJson,
                    rbe: RbeStatusJson,
                    bazelrc: Option<BazelrcStatus>,
                }
                print_json(&StatusJson {
                    node,
                    default_host: cfg.default_host.map(|h| h.to_string()),
                    service,
                    agent: AgentStatusJson {
                        enabled: agent_cfg.enabled,
                        declared_tags: declared,
                        auto_tags: auto_list,
                    },
                    rbe: RbeStatusJson {
                        enabled: rbe_cfg.enabled,
                        listening: rbe_listening,
                        endpoint: format!("grpc://{}", rbe_cfg.listen),
                    },
                    bazelrc,
                })?;
                return Ok(0);
            }

            let term = Term::stdout();
            term.section(&format!(
                "CloudBuild Daemon  {}",
                term.dim(&format!("({node})"))
            ));
            let svc_val = if service.running {
                term.ok_badge(&service.summary)
            } else if service.installed {
                term.warn_badge(&service.summary)
            } else {
                term.off_badge(&service.summary)
            };
            term.kv("Service", &svc_val);
            if let Some(h) = cfg.default_host {
                term.kv("Host", h.as_str());
            }
            term.kv(
                "Mesh agent",
                &if agent_cfg.enabled {
                    term.ok_badge("enabled")
                } else {
                    term.off_badge("disabled (--no-agent)")
                },
            );
            let mut cap_parts = vec![format!(
                "{} slots",
                agent_cfg.max_concurrency.unwrap_or(4)
            )];
            if let Some(c) = agent_cfg.max_cores {
                cap_parts.push(format!("max {c} cores"));
            }
            if let Some(m) = agent_cfg.max_memory_gb {
                cap_parts.push(format!("max {m} GiB RAM"));
            }
            if let Some(f) = agent_cfg.min_free_ram_gb {
                cap_parts.push(format!("keep {f} GiB free"));
            }
            if let Some(r) = agent_cfg.max_load_ratio {
                cap_parts.push(format!("pause > {:.0}% load", r * 100.0));
            }
            if agent_cfg.low_priority {
                cap_parts.push("low-priority".to_owned());
            }
            term.kv("Capacity", &cap_parts.join(" · "));
            term.kv(
                "Declared tags",
                &if declared.is_empty() {
                    term.dim("none")
                } else {
                    declared.join(", ")
                },
            );
            term.kv(
                "Auto tags",
                &if auto_list.is_empty() {
                    term.dim("none")
                } else {
                    auto_list.join(", ")
                },
            );
            let rbe_val = if !rbe_cfg.enabled {
                term.off_badge("disabled")
            } else if rbe_listening {
                term.ok_badge(&format!("listening on grpc://{}", rbe_cfg.listen))
            } else {
                term.warn_badge(&format!("not listening on grpc://{}", rbe_cfg.listen))
            };
            term.kv("RBE gateway", &rbe_val);
            if let Some(sc) = &cfg.storage
                && sc.enabled
            {
                term.kv(
                    "Storage peer",
                    &term.ok_badge(&format!("enabled ({} GiB cap, {})", sc.max_gb, sc.listen)),
                );
            }
            if let Some(rc) = &cfg.relay
                && rc.enabled
            {
                term.kv(
                    "Mesh relay",
                    &term.ok_badge(&format!("enabled (http://{})", rc.listen)),
                );
            }
            if let Some(b) = bazelrc
                && rbe_cfg.enabled
                && (b.exists || b.bazel_installed)
            {
                let b_val = if b.configured {
                    term.ok_badge(&format!(
                        "configured ({})",
                        b.path.as_deref().unwrap_or("~/.bazelrc")
                    ))
                } else {
                    term.warn_badge("not configured (run `cloudbuild install --configure-bazelrc`)")
                };
                term.kv("Bazelrc", &b_val);
            }
            Ok(0)
        }
        DaemonAction::Tray => crate::tray::run_tray().await,
    }
}

async fn handle_cache_action(
    host_flag: Option<&str>,
    action: CacheAction,
    fresh: bool,
    json: bool,
) -> Result<i32> {
    let cwd = std::env::current_dir()?;
    let mut cfg = Config::load()?;
    let proj = load_project_cloud_config(&cwd);

    match action {
        CacheAction::Status => {
            let cache_cfg = cfg.cache.clone().unwrap_or_default();
            let tiers = if !fresh
                && host_flag.is_none()
                && let Some(snap) = try_local_cache().await
            {
                snap.tiers
            } else {
                let (_name, host) = cfg.resolve_host(host_flag, proj.as_ref())?;
                let self_node = cfg
                    .agent
                    .as_ref()
                    .and_then(|a| a.name.as_ref().map(|n| n.as_str().to_owned()));
                let (_store, tiers) = build_tiered_cas(&cfg, &host, self_node.as_deref()).await?;
                tiers
            };

            if json {
                #[derive(Serialize)]
                struct CacheStatusJson {
                    auto_discover: bool,
                    write_policy: crate::config::CacheWritePolicyConfig,
                    tiers: Vec<crate::relay::ResolvedCacheTierInfo>,
                }
                print_json(&CacheStatusJson {
                    auto_discover: cache_cfg.auto_discover,
                    write_policy: cache_cfg.write_policy,
                    tiers,
                })?;
                return Ok(0);
            }

            let term = Term::stdout();
            term.section(&format!(
                "Tiered Cache Waterfall  {}",
                term.dim(&format!(
                    "(policy: {:?}, auto-discover: {})",
                    cache_cfg.write_policy, cache_cfg.auto_discover
                ))
            ));
            let mut rows = Vec::with_capacity(tiers.len());
            for (i, t) in tiers.iter().enumerate() {
                let tier_label = format!("L{}", i + 1);
                let status = if t.reachable {
                    match t.latency_ms {
                        Some(0) => term.ok_badge("local"),
                        Some(ms) => term.ok_badge(&format!("{ms}ms")),
                        None => term.ok_badge("ok"),
                    }
                } else {
                    term.off_badge("offline")
                };
                let rw = match (t.read, t.write) {
                    (true, true) => "rw",
                    (true, false) => "ro",
                    (false, true) => "wo",
                    (false, false) => "--",
                };
                let usage = match (t.used_bytes, t.max_bytes) {
                    (Some(u), Some(m)) if m > 0 => format!(
                        "{:.2}/{:.0}G",
                        u as f64 / (1024.0 * 1024.0 * 1024.0),
                        m as f64 / (1024.0 * 1024.0 * 1024.0)
                    ),
                    _ => term.dim("-"),
                };
                let name = if t.auto_discovered {
                    format!("{} {}", t.name, term.dim("(auto)"))
                } else {
                    t.name.clone()
                };
                rows.push(vec![
                    tier_label,
                    name,
                    t.kind.clone(),
                    rw.to_owned(),
                    status,
                    usage,
                    t.location.clone(),
                ]);
            }
            term.table(
                &["TIER", "NAME", "KIND", "RW", "STATUS", "USAGE", "LOCATION"],
                &rows,
            );
            Ok(0)
        }
        CacheAction::Add {
            name,
            kind,
            target,
            max_gb,
            token,
            read_only,
        } => {
            let parsed_kind = match kind.to_ascii_lowercase().as_str() {
                "disk" => CacheTargetKind::Disk,
                "url" => CacheTargetKind::Url,
                "node" => CacheTargetKind::Node,
                "remote" => CacheTargetKind::Remote,
                other => {
                    anyhow::bail!("unknown cache kind {other:?} (use disk, url, node, remote)")
                }
            };
            let entry = match parsed_kind {
                CacheTargetKind::Disk => CacheTargetConfig {
                    name: name.clone(),
                    kind: CacheTargetKind::Disk,
                    path: Some(PathBuf::from(&target)),
                    max_gb,
                    url: None,
                    node: None,
                    host: None,
                    token: None,
                    read: true,
                    write: !read_only,
                },
                CacheTargetKind::Url => CacheTargetConfig {
                    name: name.clone(),
                    kind: CacheTargetKind::Url,
                    path: None,
                    max_gb: None,
                    url: Some(target.clone()),
                    node: None,
                    host: None,
                    token,
                    read: true,
                    write: !read_only,
                },
                CacheTargetKind::Node => CacheTargetConfig {
                    name: name.clone(),
                    kind: CacheTargetKind::Node,
                    path: None,
                    max_gb: None,
                    url: None,
                    node: Some(NodeId::parse(&target)?),
                    host: None,
                    token,
                    read: true,
                    write: !read_only,
                },
                CacheTargetKind::Remote => CacheTargetConfig {
                    name: name.clone(),
                    kind: CacheTargetKind::Remote,
                    path: None,
                    max_gb: None,
                    url: None,
                    node: None,
                    host: Some(HostName::parse(&target)?),
                    token,
                    read: true,
                    write: !read_only,
                },
            };
            let cache_cfg = cfg.cache.get_or_insert_with(CacheConfig::default);
            cache_cfg.targets.retain(|t| t.name != name);
            cache_cfg.targets.push(entry);
            cfg.save()?;

            if json {
                #[derive(Serialize)]
                struct Added {
                    ok: bool,
                    name: String,
                    kind: String,
                    target: String,
                }
                print_json(&Added {
                    ok: true,
                    name,
                    kind,
                    target,
                })?;
            } else {
                Term::stdout()
                    .check_line(&format!("Added cache target `{name}` ({kind}: {target})"));
            }
            Ok(0)
        }
        CacheAction::Rm { name } => {
            let cache_cfg = cfg.cache.get_or_insert_with(CacheConfig::default);
            let before = cache_cfg.targets.len();
            cache_cfg.targets.retain(|t| t.name != name);
            let removed = cache_cfg.targets.len() < before;
            cfg.save()?;
            if json {
                #[derive(Serialize)]
                struct Removed {
                    ok: bool,
                    name: String,
                    removed: bool,
                }
                print_json(&Removed {
                    ok: true,
                    name,
                    removed,
                })?;
            } else if removed {
                Term::stdout().check_line(&format!("Removed cache target `{name}`"));
            } else {
                println!("cache target `{name}` was not configured");
            }
            Ok(0)
        }
        CacheAction::Prune => {
            let storage = cfg.storage.clone().unwrap_or_default();
            let cache_cfg = cfg.cache.clone().unwrap_or_default();
            let max_gb = if storage.enabled {
                storage.max_gb
            } else {
                cache_cfg.local_max_gb
            };
            let store = DiskCasStore::open(
                storage.resolved_dir(),
                max_gb.saturating_mul(1024 * 1024 * 1024),
            )?;
            let evicted = store.enforce_quota_sync()?;
            let stats = store.stats();
            if json {
                #[derive(Serialize)]
                struct PruneJson {
                    ok: bool,
                    evicted_bytes: u64,
                    used_bytes: u64,
                    max_bytes: u64,
                    cas_files: u64,
                    ac_files: u64,
                }
                print_json(&PruneJson {
                    ok: true,
                    evicted_bytes: evicted,
                    used_bytes: stats.used_bytes,
                    max_bytes: stats.max_bytes,
                    cas_files: stats.cas_files,
                    ac_files: stats.ac_files,
                })?;
            } else {
                let term = Term::stdout();
                term.check_line(&format!(
                    "Local CAS cache: {:.2} MiB used / {} GiB cap ({} CAS + {} AC files, evicted {:.2} MiB)",
                    stats.used_bytes as f64 / (1024.0 * 1024.0),
                    max_gb,
                    stats.cas_files,
                    stats.ac_files,
                    evicted as f64 / (1024.0 * 1024.0)
                ));
            }
            Ok(0)
        }
        CacheAction::Push {
            path,
            tree,
            concurrency,
        } => {
            crate::vfs_cmd::run_push_tree_command(
                &cfg,
                host_flag,
                crate::vfs_cmd::PushTreeOptions {
                    path,
                    tree,
                    concurrency,
                },
                json,
            )
            .await?;
            Ok(0)
        }
    }
}

fn parse_bool_value(v: &str) -> Result<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => anyhow::bail!("expected boolean (true|false), got `{v}`"),
    }
}

fn config_list_entries(cfg: &Config) -> Vec<(&'static str, String)> {
    let agent = cfg.agent.clone().unwrap_or_default();
    let rbe = cfg.rbe.clone().unwrap_or_default();
    let storage = cfg.storage.clone().unwrap_or_default();
    let relay = cfg.relay.clone().unwrap_or_default();
    let cache = cfg.cache.clone().unwrap_or_default();

    let tags = agent
        .tags
        .iter()
        .map(|t| t.as_str())
        .collect::<Vec<_>>()
        .join(",");
    let write_policy = match cache.write_policy {
        crate::config::CacheWritePolicyConfig::All => "all",
        crate::config::CacheWritePolicyConfig::PrimaryPlusAsync => "primary_plus_async",
        crate::config::CacheWritePolicyConfig::LocalOnly => "local_only",
    };

    vec![
        (
            "default_host",
            cfg.default_host
                .as_ref()
                .map(|h| h.as_str().to_owned())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        ("daemon.enabled", agent.enabled.to_string()),
        (
            "daemon.name",
            agent
                .name
                .as_ref()
                .map(|n| n.as_str().to_owned())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "daemon.host",
            agent
                .host
                .as_ref()
                .map(|h| h.as_str().to_owned())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "daemon.tags",
            if tags.is_empty() {
                "-".to_owned()
            } else {
                tags
            },
        ),
        (
            "daemon.max_concurrency",
            agent.max_concurrency.unwrap_or(4).to_string(),
        ),
        (
            "daemon.max_cores",
            agent
                .max_cores
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "daemon.max_memory_gb",
            agent
                .max_memory_gb
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "daemon.min_free_ram_gb",
            agent
                .min_free_ram_gb
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "daemon.max_load_ratio",
            agent
                .max_load_ratio
                .map(|v| format!("{v:.2}"))
                .unwrap_or_else(|| "-".to_owned()),
        ),
        ("daemon.low_priority", agent.low_priority.to_string()),
        (
            "daemon.docker",
            agent.docker.unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "daemon.state_dir",
            agent
                .state_dir
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        ("rbe.enabled", rbe.enabled.to_string()),
        ("rbe.listen", rbe.listen),
        ("storage.enabled", storage.enabled.to_string()),
        ("storage.max_gb", storage.max_gb.to_string()),
        ("storage.listen", storage.listen),
        (
            "storage.dir",
            storage
                .dir
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| crate::config::default_cas_dir().display().to_string()),
        ),
        (
            "storage.advertise_url",
            storage.advertise_url.unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "storage.token",
            if storage.token.is_some() {
                "(set)".to_owned()
            } else {
                "-".to_owned()
            },
        ),
        ("relay.enabled", relay.enabled.to_string()),
        ("relay.listen", relay.listen),
        (
            "relay.advertise_url",
            relay.advertise_url.unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "relay.upstream",
            relay
                .upstream
                .as_ref()
                .map(|h| h.as_str().to_owned())
                .unwrap_or_else(|| "-".to_owned()),
        ),
        (
            "relay.token",
            if relay.token.is_some() {
                "(set)".to_owned()
            } else {
                "-".to_owned()
            },
        ),
        ("relay.max_hops", relay.max_hops.to_string()),
        ("relay.caching", relay.caching.to_string()),
        ("cache.auto_discover", cache.auto_discover.to_string()),
        ("cache.local_disk", cache.local_disk.to_string()),
        ("cache.local_max_gb", cache.local_max_gb.to_string()),
        ("cache.write_policy", write_policy.to_owned()),
        (
            "sync.ssh",
            cfg.sync
                .as_ref()
                .map(|s| s.ssh)
                .unwrap_or(false)
                .to_string(),
        ),
    ]
}

fn config_get_key(cfg: &Config, key: &str) -> Result<Option<String>> {
    let agent = cfg.agent.as_ref();
    let rbe = cfg.rbe.as_ref();
    let storage = cfg.storage.as_ref();
    let relay = cfg.relay.as_ref();
    let cache = cfg.cache.as_ref();

    let val = match key {
        "default_host" => cfg.default_host.as_ref().map(|h| h.as_str().to_owned()),
        "daemon.enabled" | "agent.enabled" => {
            Some(agent.map(|a| a.enabled).unwrap_or(true).to_string())
        }
        "daemon.name" | "agent.name" => agent
            .and_then(|a| a.name.as_ref())
            .map(|n| n.as_str().to_owned()),
        "daemon.host" | "agent.host" => agent
            .and_then(|a| a.host.as_ref())
            .map(|h| h.as_str().to_owned()),
        "daemon.tags" | "agent.tags" => Some(
            agent
                .map(|a| {
                    a.tags
                        .iter()
                        .map(|t| t.as_str())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .unwrap_or_default(),
        ),
        "daemon.max_concurrency" | "agent.max_concurrency" => Some(
            agent
                .and_then(|a| a.max_concurrency)
                .unwrap_or(4)
                .to_string(),
        ),
        "daemon.max_cores" | "agent.max_cores" => {
            agent.and_then(|a| a.max_cores).map(|v| v.to_string())
        }
        "daemon.max_memory_gb" | "agent.max_memory_gb" => {
            agent.and_then(|a| a.max_memory_gb).map(|v| v.to_string())
        }
        "daemon.min_free_ram_gb" | "agent.min_free_ram_gb" => {
            agent.and_then(|a| a.min_free_ram_gb).map(|v| v.to_string())
        }
        "daemon.max_load_ratio" | "agent.max_load_ratio" => agent
            .and_then(|a| a.max_load_ratio)
            .map(|v| format!("{v:.2}")),
        "daemon.low_priority" | "agent.low_priority" => Some(
            agent
                .map(|a| a.low_priority)
                .unwrap_or(false)
                .to_string(),
        ),
        "daemon.docker" | "agent.docker" => agent.and_then(|a| a.docker.clone()),
        "daemon.state_dir" | "agent.state_dir" => agent
            .and_then(|a| a.state_dir.as_ref())
            .map(|p| p.display().to_string()),
        "rbe.enabled" => Some(rbe.map(|r| r.enabled).unwrap_or(true).to_string()),
        "rbe.listen" => Some(
            rbe.map(|r| r.listen.clone())
                .unwrap_or_else(|| DEFAULT_RBE_LISTEN.to_owned()),
        ),
        "storage.enabled" => Some(storage.map(|s| s.enabled).unwrap_or(false).to_string()),
        "storage.max_gb" => Some(
            storage
                .map(|s| s.max_gb)
                .unwrap_or(DEFAULT_LOCAL_CACHE_GB)
                .to_string(),
        ),
        "storage.listen" => Some(
            storage
                .map(|s| s.listen.clone())
                .unwrap_or_else(|| DEFAULT_RELAY_LISTEN.to_owned()),
        ),
        "storage.dir" => Some(
            storage
                .map(|s| s.resolved_dir())
                .unwrap_or_else(crate::config::default_cas_dir)
                .display()
                .to_string(),
        ),
        "storage.advertise_url" => storage.and_then(|s| s.advertise_url.clone()),
        "storage.token" => storage.and_then(|s| s.token.clone()),
        "relay.enabled" => Some(relay.map(|r| r.enabled).unwrap_or(false).to_string()),
        "relay.listen" => Some(
            relay
                .map(|r| r.listen.clone())
                .unwrap_or_else(|| DEFAULT_RELAY_LISTEN.to_owned()),
        ),
        "relay.advertise_url" => relay.and_then(|r| r.advertise_url.clone()),
        "relay.upstream" => relay
            .and_then(|r| r.upstream.as_ref())
            .map(|h| h.as_str().to_owned()),
        "relay.token" => relay.and_then(|r| r.token.clone()),
        "relay.max_hops" => Some(relay.map(|r| r.max_hops).unwrap_or(4).to_string()),
        "relay.caching" => Some(relay.map(|r| r.caching).unwrap_or(true).to_string()),
        "cache.auto_discover" => Some(cache.map(|c| c.auto_discover).unwrap_or(true).to_string()),
        "cache.local_disk" => Some(cache.map(|c| c.local_disk).unwrap_or(true).to_string()),
        "cache.local_max_gb" => Some(
            cache
                .map(|c| c.local_max_gb)
                .unwrap_or(DEFAULT_LOCAL_CACHE_GB)
                .to_string(),
        ),
        "cache.write_policy" => Some(
            match cache.map(|c| c.write_policy).unwrap_or_default() {
                crate::config::CacheWritePolicyConfig::All => "all",
                crate::config::CacheWritePolicyConfig::PrimaryPlusAsync => "primary_plus_async",
                crate::config::CacheWritePolicyConfig::LocalOnly => "local_only",
            }
            .to_owned(),
        ),
        "sync.ssh" => Some(
            cfg.sync
                .as_ref()
                .map(|s| s.ssh)
                .unwrap_or(false)
                .to_string(),
        ),
        _ => anyhow::bail!("unknown config key `{key}` (run `cloudbuild config ls` to list keys)"),
    };
    Ok(val)
}

fn config_set_key(cfg: &mut Config, key: &str, value: &str) -> Result<()> {
    match key {
        "default_host" => {
            cfg.default_host = Some(HostName::parse(value)?);
        }
        "daemon.enabled" | "agent.enabled" => {
            cfg.agent.get_or_insert_with(AgentConfig::default).enabled = parse_bool_value(value)?;
        }
        "daemon.name" | "agent.name" => {
            cfg.agent.get_or_insert_with(AgentConfig::default).name = Some(NodeId::parse(value)?);
        }
        "daemon.host" | "agent.host" => {
            cfg.agent.get_or_insert_with(AgentConfig::default).host = Some(HostName::parse(value)?);
        }
        "daemon.tags" | "agent.tags" => {
            let mut set = std::collections::BTreeSet::new();
            for raw in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                set.insert(CapabilityTag::parse(raw)?);
            }
            cfg.agent.get_or_insert_with(AgentConfig::default).tags = set;
        }
        "daemon.max_concurrency" | "agent.max_concurrency" => {
            let n: u32 = value
                .parse()
                .with_context(|| format!("expected positive integer, got `{value}`"))?;
            anyhow::ensure!(n >= 1, "max_concurrency must be >= 1");
            cfg.agent
                .get_or_insert_with(AgentConfig::default)
                .max_concurrency = Some(n);
        }
        "daemon.max_cores" | "agent.max_cores" => {
            let n: u32 = value
                .parse()
                .with_context(|| format!("expected positive integer, got `{value}`"))?;
            anyhow::ensure!(n >= 1, "max_cores must be >= 1");
            cfg.agent.get_or_insert_with(AgentConfig::default).max_cores = Some(n);
        }
        "daemon.max_memory_gb" | "agent.max_memory_gb" => {
            let n: u64 = value
                .parse()
                .with_context(|| format!("expected positive integer GiB, got `{value}`"))?;
            anyhow::ensure!(n >= 1, "max_memory_gb must be >= 1");
            cfg.agent
                .get_or_insert_with(AgentConfig::default)
                .max_memory_gb = Some(n);
        }
        "daemon.min_free_ram_gb" | "agent.min_free_ram_gb" => {
            let n: u64 = value
                .parse()
                .with_context(|| format!("expected positive integer GiB, got `{value}`"))?;
            anyhow::ensure!(n >= 1, "min_free_ram_gb must be >= 1");
            cfg.agent
                .get_or_insert_with(AgentConfig::default)
                .min_free_ram_gb = Some(n);
        }
        "daemon.max_load_ratio" | "agent.max_load_ratio" => {
            let r: f32 = value
                .parse()
                .with_context(|| format!("expected number in (0.0, 4.0], got `{value}`"))?;
            anyhow::ensure!(
                r.is_finite() && r > 0.0 && r <= 4.0,
                "max_load_ratio must be in (0.0, 4.0]"
            );
            cfg.agent
                .get_or_insert_with(AgentConfig::default)
                .max_load_ratio = Some(r);
        }
        "daemon.low_priority" | "agent.low_priority" => {
            cfg.agent
                .get_or_insert_with(AgentConfig::default)
                .low_priority = parse_bool_value(value)?;
        }
        "daemon.docker" | "agent.docker" => {
            cfg.agent.get_or_insert_with(AgentConfig::default).docker = Some(value.to_owned());
        }
        "daemon.state_dir" | "agent.state_dir" => {
            cfg.agent.get_or_insert_with(AgentConfig::default).state_dir =
                Some(PathBuf::from(value));
        }
        "rbe.enabled" => {
            cfg.rbe.get_or_insert_with(RbeConfig::default).enabled = parse_bool_value(value)?;
        }
        "rbe.listen" => {
            let _: SocketAddr = value
                .parse()
                .with_context(|| format!("expected host:port socket address, got `{value}`"))?;
            cfg.rbe.get_or_insert_with(RbeConfig::default).listen = value.to_owned();
        }
        "storage.enabled" => {
            cfg.storage
                .get_or_insert_with(crate::config::StorageConfig::default)
                .enabled = parse_bool_value(value)?;
        }
        "storage.max_gb" => {
            let gb: u64 = value
                .parse()
                .with_context(|| format!("expected integer GiB, got `{value}`"))?;
            cfg.storage
                .get_or_insert_with(crate::config::StorageConfig::default)
                .max_gb = gb;
        }
        "storage.listen" => {
            let _: SocketAddr = value
                .parse()
                .with_context(|| format!("expected host:port socket address, got `{value}`"))?;
            cfg.storage
                .get_or_insert_with(crate::config::StorageConfig::default)
                .listen = value.to_owned();
        }
        "storage.dir" => {
            cfg.storage
                .get_or_insert_with(crate::config::StorageConfig::default)
                .dir = Some(PathBuf::from(value));
        }
        "storage.advertise_url" => {
            cfg.storage
                .get_or_insert_with(crate::config::StorageConfig::default)
                .advertise_url = Some(value.to_owned());
        }
        "storage.token" => {
            cfg.storage
                .get_or_insert_with(crate::config::StorageConfig::default)
                .token = Some(value.to_owned());
        }
        "relay.enabled" => {
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .enabled = parse_bool_value(value)?;
        }
        "relay.listen" => {
            let _: SocketAddr = value
                .parse()
                .with_context(|| format!("expected host:port socket address, got `{value}`"))?;
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .listen = value.to_owned();
        }
        "relay.advertise_url" => {
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .advertise_url = Some(value.to_owned());
        }
        "relay.upstream" => {
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .upstream = Some(HostName::parse(value)?);
        }
        "relay.token" => {
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .token = Some(value.to_owned());
        }
        "relay.max_hops" => {
            let hops: u8 = value
                .parse()
                .with_context(|| format!("expected u8 hop count, got `{value}`"))?;
            anyhow::ensure!(hops >= 1, "max_hops must be >= 1");
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .max_hops = hops;
        }
        "relay.caching" => {
            cfg.relay
                .get_or_insert_with(crate::config::RelayConfig::default)
                .caching = parse_bool_value(value)?;
        }
        "cache.auto_discover" => {
            cfg.cache
                .get_or_insert_with(CacheConfig::default)
                .auto_discover = parse_bool_value(value)?;
        }
        "cache.local_disk" => {
            cfg.cache
                .get_or_insert_with(CacheConfig::default)
                .local_disk = parse_bool_value(value)?;
        }
        "cache.local_max_gb" => {
            let gb: u64 = value
                .parse()
                .with_context(|| format!("expected integer GiB, got `{value}`"))?;
            cfg.cache
                .get_or_insert_with(CacheConfig::default)
                .local_max_gb = gb;
        }
        "cache.write_policy" => {
            let wp = match value.trim().to_ascii_lowercase().as_str() {
                "all" => crate::config::CacheWritePolicyConfig::All,
                "primary_plus_async" | "primary-plus-async" => {
                    crate::config::CacheWritePolicyConfig::PrimaryPlusAsync
                }
                "local_only" | "local-only" => crate::config::CacheWritePolicyConfig::LocalOnly,
                _ => anyhow::bail!(
                    "expected `all`, `primary_plus_async`, or `local_only`, got `{value}`"
                ),
            };
            cfg.cache
                .get_or_insert_with(CacheConfig::default)
                .write_policy = wp;
        }
        "sync.ssh" => {
            cfg.sync
                .get_or_insert_with(crate::config::SyncConfig::default)
                .ssh = parse_bool_value(value)?;
        }
        _ => anyhow::bail!("unknown config key `{key}` (run `cloudbuild config ls` to list keys)"),
    }
    Ok(())
}

fn config_unset_key(cfg: &mut Config, key: &str) -> Result<()> {
    match key {
        "default_host" => cfg.default_host = None,
        "daemon.enabled" | "agent.enabled" => {
            cfg.agent.get_or_insert_with(AgentConfig::default).enabled = true;
        }
        "daemon.name" | "agent.name" => {
            if let Some(a) = &mut cfg.agent {
                a.name = None;
            }
        }
        "daemon.host" | "agent.host" => {
            if let Some(a) = &mut cfg.agent {
                a.host = None;
            }
        }
        "daemon.tags" | "agent.tags" => {
            if let Some(a) = &mut cfg.agent {
                a.tags.clear();
            }
        }
        "daemon.max_concurrency" | "agent.max_concurrency" => {
            if let Some(a) = &mut cfg.agent {
                a.max_concurrency = None;
            }
        }
        "daemon.max_cores" | "agent.max_cores" => {
            if let Some(a) = &mut cfg.agent {
                a.max_cores = None;
            }
        }
        "daemon.max_memory_gb" | "agent.max_memory_gb" => {
            if let Some(a) = &mut cfg.agent {
                a.max_memory_gb = None;
            }
        }
        "daemon.min_free_ram_gb" | "agent.min_free_ram_gb" => {
            if let Some(a) = &mut cfg.agent {
                a.min_free_ram_gb = None;
            }
        }
        "daemon.max_load_ratio" | "agent.max_load_ratio" => {
            if let Some(a) = &mut cfg.agent {
                a.max_load_ratio = None;
            }
        }
        "daemon.low_priority" | "agent.low_priority" => {
            if let Some(a) = &mut cfg.agent {
                a.low_priority = false;
            }
        }
        "daemon.docker" | "agent.docker" => {
            if let Some(a) = &mut cfg.agent {
                a.docker = None;
            }
        }
        "daemon.state_dir" | "agent.state_dir" => {
            if let Some(a) = &mut cfg.agent {
                a.state_dir = None;
            }
        }
        "rbe.enabled" => {
            cfg.rbe.get_or_insert_with(RbeConfig::default).enabled = true;
        }
        "rbe.listen" => {
            cfg.rbe.get_or_insert_with(RbeConfig::default).listen = DEFAULT_RBE_LISTEN.to_owned();
        }
        "storage.enabled" => {
            if let Some(s) = &mut cfg.storage {
                s.enabled = false;
            }
        }
        "storage.max_gb" => {
            if let Some(s) = &mut cfg.storage {
                s.max_gb = DEFAULT_LOCAL_CACHE_GB;
            }
        }
        "storage.listen" => {
            if let Some(s) = &mut cfg.storage {
                s.listen = DEFAULT_RELAY_LISTEN.to_owned();
            }
        }
        "storage.dir" => {
            if let Some(s) = &mut cfg.storage {
                s.dir = None;
            }
        }
        "storage.advertise_url" => {
            if let Some(s) = &mut cfg.storage {
                s.advertise_url = None;
            }
        }
        "storage.token" => {
            if let Some(s) = &mut cfg.storage {
                s.token = None;
            }
        }
        "relay.enabled" => {
            if let Some(r) = &mut cfg.relay {
                r.enabled = false;
            }
        }
        "relay.listen" => {
            if let Some(r) = &mut cfg.relay {
                r.listen = DEFAULT_RELAY_LISTEN.to_owned();
            }
        }
        "relay.advertise_url" => {
            if let Some(r) = &mut cfg.relay {
                r.advertise_url = None;
            }
        }
        "relay.upstream" => {
            if let Some(r) = &mut cfg.relay {
                r.upstream = None;
            }
        }
        "relay.token" => {
            if let Some(r) = &mut cfg.relay {
                r.token = None;
            }
        }
        "relay.max_hops" => {
            if let Some(r) = &mut cfg.relay {
                r.max_hops = 4;
            }
        }
        "relay.caching" => {
            if let Some(r) = &mut cfg.relay {
                r.caching = true;
            }
        }
        "cache.auto_discover" => {
            if let Some(c) = &mut cfg.cache {
                c.auto_discover = true;
            }
        }
        "cache.local_disk" => {
            if let Some(c) = &mut cfg.cache {
                c.local_disk = true;
            }
        }
        "cache.local_max_gb" => {
            if let Some(c) = &mut cfg.cache {
                c.local_max_gb = DEFAULT_LOCAL_CACHE_GB;
            }
        }
        "cache.write_policy" => {
            if let Some(c) = &mut cfg.cache {
                c.write_policy = crate::config::CacheWritePolicyConfig::PrimaryPlusAsync;
            }
        }
        "sync.ssh" => {
            if let Some(s) = &mut cfg.sync {
                s.ssh = false;
            }
        }
        _ => anyhow::bail!("unknown config key `{key}` (run `cloudbuild config ls` to list keys)"),
    }
    Ok(())
}

struct BindFlags {
    host: Option<String>,
    cloud: bool,
    node: Option<String>,
    os: Option<String>,
    arch: Option<String>,
    tags: Vec<String>,
}

fn format_binding_target(b: &PathBinding) -> String {
    let mut parts = Vec::new();
    if b.cloud {
        parts.push("cloud (cloudflare-container)".to_owned());
    }
    if let Some(h) = &b.host {
        parts.push(format!("host:{h}"));
    }
    if let Some(n) = &b.node {
        parts.push(format!("node:{n}"));
    }
    if let Some(o) = &b.os {
        parts.push(format!("os:{o}"));
    }
    if let Some(a) = &b.arch {
        parts.push(format!("arch:{a}"));
    }
    for t in &b.tags {
        parts.push(format!("tag:{t}"));
    }
    if parts.is_empty() {
        "-".to_owned()
    } else {
        parts.join(", ")
    }
}

fn handle_bind_action(flags: &BindFlags, args: &[String], json: bool) -> Result<i32> {
    let term = Term::stdout();
    let mut cfg = Config::load()?;

    // `cloudbuild bind` or `cloudbuild bind ls` -> list all bindings.
    let is_list = args.is_empty() || (args.len() == 1 && matches!(args[0].as_str(), "ls" | "list"));
    let has_target_flags = flags.cloud
        || flags.host.is_some()
        || flags.node.is_some()
        || flags.os.is_some()
        || flags.arch.is_some()
        || !flags.tags.is_empty();

    if is_list && !has_target_flags {
        if json {
            #[derive(Serialize)]
            struct BindListOut<'a> {
                ok: bool,
                bindings: &'a [PathBinding],
            }
            print_json(&BindListOut {
                ok: true,
                bindings: &cfg.bindings,
            })?;
            return Ok(0);
        }
        if cfg.bindings.is_empty() {
            println!(
                "{}",
                term.dim("No path bindings configured. Example: cloudbuild bind --host cloud ~/Developer/work/stratus")
            );
            return Ok(0);
        }
        let rows: Vec<Vec<String>> = cfg
            .bindings
            .iter()
            .map(|b| {
                vec![
                    term.bold(&b.path.display().to_string()),
                    term.cyan(&format_binding_target(b)),
                ]
            })
            .collect();
        term.table(&["PATH", "TARGET"], &rows);
        return Ok(0);
    }

    // `cloudbuild bind rm <path>` (or `remove` / `unset`)
    if let Some(first) = args.first()
        && matches!(first.as_str(), "rm" | "remove" | "unset")
    {
        let target_path = args
            .get(1)
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let norm = normalize_binding_path(&target_path);
        let removed = cfg.remove_binding(&target_path);
        if removed {
            cfg.save()?;
        }
        if json {
            #[derive(Serialize)]
            struct BindRmOut {
                ok: bool,
                removed: bool,
                path: String,
            }
            print_json(&BindRmOut {
                ok: removed,
                removed,
                path: norm.display().to_string(),
            })?;
        } else if removed {
            println!(
                "{} unbound {}",
                term.green("✓"),
                term.bold(&norm.display().to_string())
            );
        } else {
            println!(
                "{} no binding found for {}",
                term.yellow("·"),
                norm.display()
            );
        }
        return Ok(if removed { 0 } else { 1 });
    }

    // `cloudbuild bind [--host cloud | --cloud | --host <name> | --node <node> | --os <os> ...] [path]`
    if !has_target_flags {
        anyhow::bail!(
            "specify a target to bind (e.g. `cloudbuild bind --host cloud <path>`, `--node <node>`, or `--os linux`)"
        );
    }
    let raw_path = args
        .first()
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

    // Resolve `--host cloud` as Cloudflare Containers when no custom host named `cloud` exists.
    let mut cloud = flags.cloud;
    let mut bound_host: Option<HostName> = None;
    if let Some(h) = &flags.host {
        if h.eq_ignore_ascii_case("cloud")
            && !cfg
                .hosts
                .keys()
                .any(|k| k.as_str().eq_ignore_ascii_case("cloud"))
        {
            cloud = true;
        } else {
            let parsed = HostName::parse(h)?;
            if !cfg.hosts.contains_key(&parsed) {
                anyhow::bail!(
                    "unknown host `{h}` (use `--host cloud` for Cloudflare Containers, or add a host with `cloudbuild host add`)"
                );
            }
            bound_host = Some(parsed);
        }
    }

    // Validate optional constraints before saving.
    if let Some(n) = &flags.node {
        NodeId::parse(n)?;
    }
    if let Some(o) = &flags.os {
        o.parse::<OsKind>()?;
    }
    if let Some(a) = &flags.arch {
        a.parse::<ArchKind>()?;
    }
    for t in &flags.tags {
        if !t.trim().is_empty() {
            CapabilityTag::parse(t)?;
        }
    }

    let binding = PathBinding {
        path: normalize_binding_path(&raw_path),
        host: bound_host,
        cloud,
        node: flags.node.clone(),
        os: flags.os.clone(),
        arch: flags.arch.clone(),
        tags: flags
            .tags
            .iter()
            .filter(|s| !s.trim().is_empty())
            .cloned()
            .collect(),
    };
    let display_path = binding.path.display().to_string();
    let display_target = format_binding_target(&binding);
    cfg.upsert_binding(binding.clone());
    cfg.save()?;

    if json {
        #[derive(Serialize)]
        struct BindSetOut {
            ok: bool,
            binding: PathBinding,
        }
        print_json(&BindSetOut { ok: true, binding })?;
    } else {
        println!(
            "{} bound {} -> {}",
            term.green("✓"),
            term.bold(&display_path),
            term.cyan(&display_target)
        );
    }
    Ok(0)
}

fn handle_config_action(action: ConfigAction, json: bool) -> Result<i32> {
    let term = Term::stdout();
    match action {
        ConfigAction::Path => {
            let path = crate::config::config_path()?;
            if json {
                #[derive(Serialize)]
                struct PathOut {
                    ok: bool,
                    path: String,
                }
                print_json(&PathOut {
                    ok: true,
                    path: path.display().to_string(),
                })?;
            } else {
                println!("{}", path.display());
            }
            Ok(0)
        }
        ConfigAction::Ls => {
            let cfg = Config::load()?;
            let entries = config_list_entries(&cfg);
            let cfg_path = crate::config::config_path()?;
            if json {
                let map: std::collections::BTreeMap<&str, String> = entries.into_iter().collect();
                #[derive(Serialize)]
                struct LsOut<'a> {
                    ok: bool,
                    path: String,
                    config: std::collections::BTreeMap<&'a str, String>,
                }
                print_json(&LsOut {
                    ok: true,
                    path: cfg_path.display().to_string(),
                    config: map,
                })?;
            } else {
                let rows: Vec<Vec<String>> = entries
                    .into_iter()
                    .map(|(k, v)| {
                        let styled_v = if v == "-" { term.dim(&v) } else { v };
                        vec![term.cyan(k), styled_v]
                    })
                    .collect();
                term.table(&["KEY", "VALUE"], &rows);
                println!();
                println!("{}", term.dim(&format!("file: {}", cfg_path.display())));
            }
            Ok(0)
        }
        ConfigAction::Get { key } => {
            let cfg = Config::load()?;
            let value = config_get_key(&cfg, &key)?;
            if json {
                #[derive(Serialize)]
                struct GetOut {
                    ok: bool,
                    key: String,
                    value: Option<String>,
                }
                print_json(&GetOut {
                    ok: true,
                    key,
                    value,
                })?;
            } else if let Some(v) = value {
                println!("{v}");
            }
            Ok(0)
        }
        ConfigAction::Set { key, value } => {
            let mut cfg = Config::load()?;
            config_set_key(&mut cfg, &key, &value)?;
            cfg.save()?;
            let path = crate::config::config_path()?;
            if json {
                #[derive(Serialize)]
                struct SetOut {
                    ok: bool,
                    key: String,
                    value: String,
                    path: String,
                }
                print_json(&SetOut {
                    ok: true,
                    key,
                    value,
                    path: path.display().to_string(),
                })?;
            } else {
                term.check_line(&format!("Set {} = {}", term.bold(&key), value));
            }
            Ok(0)
        }
        ConfigAction::Unset { key } => {
            let mut cfg = Config::load()?;
            config_unset_key(&mut cfg, &key)?;
            cfg.save()?;
            let path = crate::config::config_path()?;
            if json {
                #[derive(Serialize)]
                struct UnsetOut {
                    ok: bool,
                    key: String,
                    path: String,
                }
                print_json(&UnsetOut {
                    ok: true,
                    key,
                    path: path.display().to_string(),
                })?;
            } else {
                term.check_line(&format!("Reset {} to default", term.bold(&key)));
            }
            Ok(0)
        }
    }
}

fn handle_tags_action(action: TagsAction, json: bool) -> Result<i32> {
    let mut cfg = Config::load()?;
    let agent_cfg = cfg.agent.get_or_insert_with(AgentConfig::default);
    let term = Term::stdout();

    match action {
        TagsAction::Add { tags } => {
            let mut added = Vec::new();
            for raw in tags {
                for part in raw.split(',') {
                    if part.trim().is_empty() {
                        continue;
                    }
                    let tag = CapabilityTag::parse(part)?;
                    agent_cfg.tags.insert(tag.clone());
                    added.push(tag.as_str().to_string());
                }
            }
            let declared: Vec<String> = agent_cfg
                .tags
                .iter()
                .map(|t| t.as_str().to_string())
                .collect();
            let auto = auto_tags_for_this_host();
            let effective = merge_tag_lists(&agent_cfg.tags, &auto);
            cfg.save()?;

            if json {
                #[derive(Serialize)]
                struct TagsMutJson {
                    ok: bool,
                    added: Vec<String>,
                    declared: Vec<String>,
                    auto: Vec<String>,
                    effective: Vec<String>,
                }
                print_json(&TagsMutJson {
                    ok: true,
                    added,
                    declared,
                    auto: auto.iter().map(|t| t.as_str().to_owned()).collect(),
                    effective,
                })?;
                return Ok(0);
            }
            term.check_line(&format!(
                "Added [{}]  {}",
                added.join(", "),
                term.dim("(running daemon picks this up within 5s)")
            ));
            term.kv("Declared", &declared.join(", "));
            term.kv("Effective", &effective.join(", "));
        }
        TagsAction::Rm { tags } => {
            let mut removed = Vec::new();
            for raw in tags {
                for part in raw.split(',') {
                    if part.trim().is_empty() {
                        continue;
                    }
                    let tag = CapabilityTag::parse(part)?;
                    if agent_cfg.tags.remove(&tag) {
                        removed.push(tag.as_str().to_string());
                    }
                }
            }
            let declared: Vec<String> = agent_cfg
                .tags
                .iter()
                .map(|t| t.as_str().to_string())
                .collect();
            let auto = auto_tags_for_this_host();
            let effective = merge_tag_lists(&agent_cfg.tags, &auto);
            cfg.save()?;

            if json {
                #[derive(Serialize)]
                struct TagsRmJson {
                    ok: bool,
                    removed: Vec<String>,
                    declared: Vec<String>,
                    auto: Vec<String>,
                    effective: Vec<String>,
                }
                print_json(&TagsRmJson {
                    ok: true,
                    removed,
                    declared,
                    auto: auto.iter().map(|t| t.as_str().to_owned()).collect(),
                    effective,
                })?;
                return Ok(0);
            }
            term.check_line(&format!("Removed [{}]", removed.join(", ")));
            term.kv(
                "Declared",
                &if declared.is_empty() {
                    term.dim("none")
                } else {
                    declared.join(", ")
                },
            );
            term.kv("Effective", &effective.join(", "));
        }
        TagsAction::Ls => {
            let declared: Vec<String> = agent_cfg
                .tags
                .iter()
                .map(|t| t.as_str().to_owned())
                .collect();
            let auto_set = auto_tags_for_this_host();
            let auto_list: Vec<String> = auto_set.iter().map(|t| t.as_str().to_owned()).collect();
            let effective = merge_tag_lists(&agent_cfg.tags, &auto_set);

            if json {
                #[derive(Serialize)]
                struct TagsLsJson {
                    declared: Vec<String>,
                    auto: Vec<String>,
                    effective: Vec<String>,
                }
                print_json(&TagsLsJson {
                    declared,
                    auto: auto_list,
                    effective,
                })?;
                return Ok(0);
            }
            term.section("Capability Tags");
            term.kv(
                "Declared",
                &if declared.is_empty() {
                    term.dim("none")
                } else {
                    declared.join(", ")
                },
            );
            term.kv(
                "Auto-detected",
                &if auto_list.is_empty() {
                    term.dim("none")
                } else {
                    auto_list.join(", ")
                },
            );
            term.kv(
                "Effective",
                &if effective.is_empty() {
                    term.dim("none")
                } else {
                    term.bold(&effective.join(", "))
                },
            );
        }
    }
    Ok(0)
}

fn merge_tag_lists(
    declared: &BTreeSet<CapabilityTag>,
    auto: &BTreeSet<CapabilityTag>,
) -> Vec<String> {
    let mut all = BTreeSet::new();
    for t in declared.iter().chain(auto.iter()) {
        all.insert(t.as_str().to_owned());
    }
    all.into_iter().collect()
}

fn find_cargo_manifest_ancestor(start: &std::path::Path) -> bool {
    let mut cur = Some(start);
    while let Some(dir) = cur {
        if dir.join("Cargo.toml").is_file() {
            return true;
        }
        cur = dir.parent();
    }
    false
}

fn has_explicit_cargo_target(args: &[String]) -> bool {
    args.iter()
        .any(|a| a == "--target" || a.starts_with("--target="))
}

fn resolve_shim_constraints(
    tool: ShimmedTool,
    args: &[String],
    binding: Option<&PathBinding>,
    proj: Option<&crate::config::ProjectCloudConfig>,
) -> Result<RouteConstraints> {
    let bound_cloud = binding.map(|b| b.cloud).unwrap_or(false);
    let proj_cloud = proj.and_then(|p| p.cloud).unwrap_or(false);
    let cloud_only =
        bound_cloud || (binding.and_then(|b| b.node.as_ref()).is_none() && proj_cloud);

    let node_str = if cloud_only {
        None
    } else {
        binding
            .and_then(|b| b.node.as_deref())
            .or_else(|| proj.and_then(|p| p.node.as_deref()))
    };
    let node = node_str.map(NodeId::parse).transpose()?;

    let mut require_tags = Vec::new();
    if let Some(b) = binding {
        for t in &b.tags {
            if !t.trim().is_empty() {
                let tag = CapabilityTag::parse(t)?;
                if !require_tags.contains(&tag) {
                    require_tags.push(tag);
                }
            }
        }
    }
    if let Some(p) = proj {
        for t in &p.tags {
            if !t.trim().is_empty() {
                let tag = CapabilityTag::parse(t)?;
                if !require_tags.contains(&tag) {
                    require_tags.push(tag);
                }
            }
        }
    }
    if cloud_only {
        let container_tag = CapabilityTag::parse("container")?;
        if !require_tags.contains(&container_tag) {
            require_tags.push(container_tag);
        }
    }

    let os_str = binding
        .and_then(|b| b.os.as_deref())
        .or_else(|| proj.and_then(|p| p.os.as_deref()));
    let arch_str = binding
        .and_then(|b| b.arch.as_deref())
        .or_else(|| proj.and_then(|p| p.arch.as_deref()));
    let mut os = os_str.map(str::parse::<OsKind>).transpose()?;
    let mut arch = arch_str.map(str::parse::<ArchKind>).transpose()?;

    // For native Cargo invocations (no explicit cloud/node/os/arch/--target), match host
    // OS & architecture so offloaded builds produce native binaries & run native tests
    // on another matching peer in the mesh rather than returning a foreign-OS binary.
    if tool == ShimmedTool::Cargo
        && !cloud_only
        && node.is_none()
        && os.is_none()
        && arch.is_none()
        && !has_explicit_cargo_target(args)
    {
        os = Some(OsKind::current());
        arch = Some(ArchKind::current());
    }

    Ok(RouteConstraints {
        node,
        require_tags,
        min_versions: std::collections::BTreeMap::new(),
        probes: Vec::new(),
        os,
        arch,
        gpu: false,
        min_memory_mb: None,
        fallback: FallbackPolicy::Container,
    })
}

async fn run_shim_mode(tool: ShimmedTool, args: &[String]) -> Result<i32> {
    let RouteDecision::Remote {
        fetch_artifacts,
        preserve_dirs,
        artifact_dirs,
    } = classify_tool_args(tool, args)
    else {
        return run_local_tool(tool, args);
    };

    let cwd = std::env::current_dir()?;
    if tool == ShimmedTool::Cargo && !find_cargo_manifest_ancestor(&cwd) {
        return run_local_tool(tool, args);
    }

    let proj = load_project_cloud_config(&cwd);
    if proj.as_ref().and_then(|p| p.enabled) == Some(false) {
        return run_local_tool(tool, args);
    }

    let cfg = Config::load()?;
    let binding = cfg.resolve_binding(&cwd).cloned();
    let host_override = binding
        .as_ref()
        .and_then(|b| b.host.as_ref().map(|h| h.as_str()))
        .filter(|h| !h.eq_ignore_ascii_case("cloud") || cfg.hosts.keys().any(|k| k.as_str() == *h));
    let Ok((_name, host)) = cfg.resolve_host(host_override, proj.as_ref()) else {
        return run_local_tool(tool, args);
    };
    let remote_args = if tool == ShimmedTool::Cargo {
        crate::shim::unwrap_cargo_gc_args(args)
    } else {
        args.to_vec()
    };
    let constraints =
        resolve_shim_constraints(tool, &remote_args, binding.as_ref(), proj.as_ref())?;

    let summary = run_remote_exec(
        &host,
        &cwd,
        RemoteExecRequest {
            program: tool.program_name().to_owned(),
            args: remote_args,
            fetch_artifacts,
            preserve_dirs,
            artifact_dirs,
            constraints,
            capture_output: false,
        },
    )
    .await?;
    Ok(summary.exit_code)
}

fn describe_host_auth(h: &HostConfig) -> String {
    let has_bearer = h.token.is_some();
    let has_access = h.cf_access_client_id.is_some() && h.cf_access_client_secret.is_some();
    match (has_bearer, has_access) {
        (true, true) => "bearer + cf-access".to_owned(),
        (true, false) => "bearer".to_owned(),
        (false, true) => "cf-access".to_owned(),
        (false, false) => "none".to_owned(),
    }
}

fn handle_host_action(action: HostAction, json: bool) -> Result<i32> {
    let mut cfg = Config::load()?;
    let term = Term::stdout();

    match action {
        HostAction::Add {
            name,
            url,
            token,
            cf_access_id,
            cf_access_secret,
            target,
            image,
            instance,
            default,
        } => {
            let host_name = HostName::parse(&name)?;
            let host_cfg = HostConfig {
                url: url.clone(),
                token,
                cf_access_client_id: cf_access_id,
                cf_access_client_secret: cf_access_secret,
                target,
                image,
                instance,
            };
            host_cfg.ws_url()?;
            let auth = describe_host_auth(&host_cfg);
            cfg.hosts.insert(host_name.clone(), host_cfg);
            let is_default = default || cfg.default_host.is_none();
            if is_default {
                cfg.default_host = Some(host_name.clone());
            }
            cfg.save()?;

            if json {
                #[derive(Serialize)]
                struct HostAddJson {
                    ok: bool,
                    name: String,
                    url: String,
                    auth: String,
                    default: bool,
                }
                print_json(&HostAddJson {
                    ok: true,
                    name: host_name.to_string(),
                    url,
                    auth,
                    default: is_default,
                })?;
                return Ok(0);
            }
            term.check_line(&format!(
                "Saved host {} ({url}){}",
                term.bold(host_name.as_str()),
                if is_default { " [default]" } else { "" }
            ));
        }
        HostAction::Ls => {
            if json {
                #[derive(Serialize)]
                struct HostRowJson {
                    name: String,
                    default: bool,
                    url: String,
                    auth: String,
                    target: Option<String>,
                    image: Option<String>,
                    instance: Option<String>,
                }
                #[derive(Serialize)]
                struct HostLsJson {
                    default_host: Option<String>,
                    hosts: Vec<HostRowJson>,
                }
                let hosts = cfg
                    .hosts
                    .iter()
                    .map(|(name, h)| HostRowJson {
                        name: name.to_string(),
                        default: cfg.default_host.as_ref() == Some(name),
                        url: h.url.clone(),
                        auth: describe_host_auth(h),
                        target: h.target.clone(),
                        image: h.image.clone(),
                        instance: h.instance.clone(),
                    })
                    .collect();
                print_json(&HostLsJson {
                    default_host: cfg.default_host.map(|h| h.to_string()),
                    hosts,
                })?;
                return Ok(0);
            }

            if cfg.hosts.is_empty() {
                println!(
                    "{}",
                    term.warn_badge("No hosts configured — run `cloudbuild host add <name> <url>`")
                );
                return Ok(0);
            }
            let mut rows = Vec::with_capacity(cfg.hosts.len());
            for (name, host) in &cfg.hosts {
                let is_def = cfg.default_host.as_ref() == Some(name);
                let name_col = if is_def {
                    term.ok_badge(&term.bold(name.as_str()))
                } else {
                    format!("  {}", name.as_str())
                };
                let extra = host
                    .image
                    .as_deref()
                    .or(host.target.as_deref())
                    .unwrap_or("-");
                rows.push(vec![
                    name_col,
                    host.url.clone(),
                    describe_host_auth(host),
                    extra.to_owned(),
                ]);
            }
            term.table(&["HOST", "URL", "AUTH", "IMAGE / TARGET"], &rows);
        }
        HostAction::Rm { name } => {
            let host_name = HostName::parse(&name)?;
            if cfg.hosts.remove(&host_name).is_none() {
                anyhow::bail!("unknown host `{host_name}`");
            }
            if cfg.default_host.as_ref() == Some(&host_name) {
                cfg.default_host = cfg.hosts.keys().next().cloned();
            }
            cfg.save()?;

            if json {
                #[derive(Serialize)]
                struct HostRmJson {
                    ok: bool,
                    removed: String,
                    default_host: Option<String>,
                }
                print_json(&HostRmJson {
                    ok: true,
                    removed: host_name.to_string(),
                    default_host: cfg.default_host.map(|h| h.to_string()),
                })?;
                return Ok(0);
            }
            term.check_line(&format!("Removed host {}", term.bold(host_name.as_str())));
        }
        HostAction::Default { name } => {
            let host_name = HostName::parse(&name)?;
            if !cfg.hosts.contains_key(&host_name) {
                anyhow::bail!("unknown host `{host_name}`");
            }
            cfg.default_host = Some(host_name.clone());
            cfg.save()?;

            if json {
                #[derive(Serialize)]
                struct HostDefJson {
                    ok: bool,
                    default_host: String,
                }
                print_json(&HostDefJson {
                    ok: true,
                    default_host: host_name.to_string(),
                })?;
                return Ok(0);
            }
            term.check_line(&format!(
                "Default host set to {}",
                term.bold(host_name.as_str())
            ));
        }
    }
    Ok(0)
}

fn handle_shim_action(action: ShimAction, json: bool) -> Result<i32> {
    let term = Term::stdout();
    match action {
        ShimAction::Install { tools } => {
            let mut parsed = Vec::new();
            for raw in &tools {
                let tool = ShimmedTool::parse(raw).with_context(|| {
                    format!("unknown tool `{raw}` (supported: cargo, bun, vite)")
                })?;
                if !parsed.contains(&tool) {
                    parsed.push(tool);
                }
            }
            let paths = install_shims(&parsed)?;
            let dir = default_shim_dir()?;
            let on_path = std::env::var_os("PATH")
                .map(|p| std::env::split_paths(&p).any(|d| d == dir))
                .unwrap_or(false);

            if json {
                #[derive(Serialize)]
                struct ShimInstallJson {
                    ok: bool,
                    shim_dir: String,
                    installed: Vec<String>,
                    on_path: bool,
                }
                print_json(&ShimInstallJson {
                    ok: true,
                    shim_dir: dir.display().to_string(),
                    installed: parsed.iter().map(|t| t.program_name().to_owned()).collect(),
                    on_path,
                })?;
                return Ok(0);
            }
            for p in &paths {
                term.check_line(&format!("Installed shim {}", p.display()));
            }
            if !on_path {
                println!(
                    "\n  {}\n  export PATH=\"{}:$PATH\"",
                    term.warn_badge("Add shim directory to your PATH:"),
                    dir.display()
                );
            }
        }
        ShimAction::Uninstall => {
            let removed = uninstall_shims(ShimmedTool::ALL)?;
            if json {
                #[derive(Serialize)]
                struct ShimUninstallJson {
                    ok: bool,
                    removed_count: usize,
                }
                print_json(&ShimUninstallJson {
                    ok: true,
                    removed_count: removed,
                })?;
                return Ok(0);
            }
            if removed > 0 {
                term.check_line(&format!("Removed {removed} shim(s)"));
            } else {
                println!("{}", term.dim("No shims were installed."));
            }
        }
        ShimAction::Status => {
            let dir = default_shim_dir()?;
            let on_path = std::env::var_os("PATH")
                .map(|p| std::env::split_paths(&p).any(|d| d == dir))
                .unwrap_or(false);
            let installed: Vec<String> = ShimmedTool::ALL
                .iter()
                .filter(|t| dir.join(t.binary_name()).symlink_metadata().is_ok())
                .map(|t| t.program_name().to_owned())
                .collect();

            if json {
                #[derive(Serialize)]
                struct ShimStatusJson {
                    shim_dir: String,
                    installed: Vec<String>,
                    on_path: bool,
                }
                print_json(&ShimStatusJson {
                    shim_dir: dir.display().to_string(),
                    installed,
                    on_path,
                })?;
                return Ok(0);
            }

            term.section("PATH Shims");
            term.kv("Directory", &dir.display().to_string());
            term.kv(
                "Installed",
                &if installed.is_empty() {
                    term.dim("none")
                } else {
                    installed.join(", ")
                },
            );
            term.kv(
                "PATH status",
                &if on_path {
                    term.ok_badge("active on PATH")
                } else {
                    term.warn_badge(&format!(
                        "not on PATH (export PATH=\"{}:$PATH\")",
                        dir.display()
                    ))
                },
            );
        }
    }
    Ok(0)
}

fn default_state_dir() -> Result<PathBuf> {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .context("HOME / USERPROFILE not set")?;
    Ok(PathBuf::from(home).join(".cloudbuild").join("server"))
}

const KNOWN_SUBCOMMANDS: &[&str] = &[
    "dash",
    "nodes",
    "status",
    "daemon",
    "bind",
    "config",
    "host",
    "cache",
    "exec",
    "shim",
    "serve",
    "install",
    "uninstall",
    "ping",
    "tags",
    "help",
];

fn takes_global_value(flag: &str) -> bool {
    matches!(
        flag,
        "--host" | "--node" | "--require" | "--os" | "--arch" | "--min-ram-mb"
    )
}

/// Normalize CLI arguments before Clap parsing:
/// 1. `cloudbuild [global-flags] -- <cmd> [args...]` -> `cloudbuild [global-flags] exec -- <cmd> [args...]`.
/// 2. `cargo-cloud ...` or `cargo cloud ...`: strips leading `"cloud"` and forwards non-management
///    subcommands (`build`, `test`, `clippy`, ...) to `cargo -- <args...>`.
/// 3. Bare `cloudbuild <unknown>` is NOT rewritten, so Clap strictly errors with
///    `error: unrecognized subcommand '<unknown>'` instead of running remote commands by accident.
fn normalize_cli_args(raw_args: Vec<String>) -> Vec<String> {
    let is_cargo_cloud_bin = raw_args
        .first()
        .and_then(|s| std::path::Path::new(s).file_stem()?.to_str())
        .map(|stem| stem.eq_ignore_ascii_case("cargo-cloud"))
        .unwrap_or(false);
    let has_cargo_subcmd = raw_args.get(1).map(String::as_str) == Some("cloud");
    let cargo_mode = is_cargo_cloud_bin || has_cargo_subcmd;

    let mut args: Vec<String> = if has_cargo_subcmd {
        std::iter::once(raw_args[0].clone())
            .chain(raw_args.into_iter().skip(2))
            .collect()
    } else {
        raw_args
    };

    // Walk global flags to find the first positional token or `--`.
    let mut idx = 1usize;
    while idx < args.len() {
        let tok = args[idx].as_str();
        if tok == "--" {
            // `cloudbuild [flags] -- <cmd> ...` -> insert `exec` right before `--`.
            if idx + 1 < args.len() {
                args.insert(idx, "exec".to_owned());
            }
            return args;
        }
        if tok.starts_with('-') {
            if takes_global_value(tok) && !tok.contains('=') {
                idx += 2;
            } else {
                idx += 1;
            }
            continue;
        }
        // First positional argument found at `idx`.
        if cargo_mode && !KNOWN_SUBCOMMANDS.contains(&tok) {
            args.insert(idx, "cargo".to_owned());
            args.insert(idx, "--".to_owned());
            args.insert(idx, "exec".to_owned());
        }
        return args;
    }

    args
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn explicit_double_dash_routes_to_exec_and_bare_unknown_is_rejected() {
        assert_eq!(
            normalize_cli_args(v(&["cloudbuild", "--", "ls", "-la"])),
            v(&["cloudbuild", "exec", "--", "ls", "-la"])
        );
        assert_eq!(
            normalize_cli_args(v(&[
                "cloudbuild",
                "--os",
                "linux",
                "--gpu",
                "--",
                "nvidia-smi"
            ])),
            v(&[
                "cloudbuild",
                "--os",
                "linux",
                "--gpu",
                "exec",
                "--",
                "nvidia-smi"
            ])
        );
        // Bare unknown command `cloudbuild ls` is NOT rewritten -> Clap rejects it!
        let bare = normalize_cli_args(v(&["cloudbuild", "ls"]));
        assert_eq!(bare, v(&["cloudbuild", "ls"]));
        assert!(Cli::try_parse_from(bare).is_err());

        // `cloudbuild host` parses cleanly; removed aliases (`agent`, `hosts`, `rbe`, `cargo`) are rejected!
        let host_cmd = normalize_cli_args(v(&["cloudbuild", "host"]));
        assert!(Cli::try_parse_from(host_cmd).is_ok());
        assert!(Cli::try_parse_from(normalize_cli_args(v(&["cloudbuild", "hosts"]))).is_err());
        assert!(
            Cli::try_parse_from(normalize_cli_args(v(&["cloudbuild", "agent", "status"]))).is_err()
        );

        // `cloudbuild rbe` and `cloudbuild cargo` were removed; both are strictly rejected!
        assert!(Cli::try_parse_from(normalize_cli_args(v(&["cloudbuild", "rbe"]))).is_err());
        assert!(
            Cli::try_parse_from(normalize_cli_args(v(&["cloudbuild", "cargo", "build"]))).is_err()
        );

        // `cargo cloud test --release` routes cleanly through `exec -- cargo test --release`!
        assert_eq!(
            normalize_cli_args(v(&[
                "cargo-cloud",
                "cloud",
                "--os",
                "linux",
                "test",
                "--release"
            ])),
            v(&[
                "cargo-cloud",
                "--os",
                "linux",
                "exec",
                "--",
                "cargo",
                "test",
                "--release"
            ])
        );
    }

    #[test]
    fn config_get_set_unset_roundtrips_typed_keys() {
        let mut cfg = Config::default();
        assert_eq!(
            config_get_key(&cfg, "rbe.enabled").unwrap().as_deref(),
            Some("true")
        );
        config_set_key(&mut cfg, "rbe.enabled", "false").unwrap();
        assert_eq!(
            config_get_key(&cfg, "rbe.enabled").unwrap().as_deref(),
            Some("false")
        );
        config_set_key(&mut cfg, "rbe.listen", "127.0.0.1:9999").unwrap();
        assert_eq!(
            config_get_key(&cfg, "rbe.listen").unwrap().as_deref(),
            Some("127.0.0.1:9999")
        );
        config_set_key(&mut cfg, "daemon.tags", "ios-signing, xcode").unwrap();
        assert_eq!(
            config_get_key(&cfg, "daemon.tags").unwrap().as_deref(),
            Some("ios-signing,xcode")
        );
        config_set_key(&mut cfg, "daemon.max_cores", "6").unwrap();
        config_set_key(&mut cfg, "daemon.max_memory_gb", "24").unwrap();
        config_set_key(&mut cfg, "daemon.min_free_ram_gb", "12").unwrap();
        config_set_key(&mut cfg, "daemon.max_load_ratio", "0.60").unwrap();
        config_set_key(&mut cfg, "daemon.low_priority", "true").unwrap();
        assert_eq!(config_get_key(&cfg, "daemon.max_cores").unwrap().as_deref(), Some("6"));
        assert_eq!(config_get_key(&cfg, "daemon.max_memory_gb").unwrap().as_deref(), Some("24"));
        assert_eq!(config_get_key(&cfg, "daemon.min_free_ram_gb").unwrap().as_deref(), Some("12"));
        assert_eq!(config_get_key(&cfg, "daemon.max_load_ratio").unwrap().as_deref(), Some("0.60"));
        assert_eq!(config_get_key(&cfg, "daemon.low_priority").unwrap().as_deref(), Some("true"));
        config_unset_key(&mut cfg, "daemon.max_cores").unwrap();
        config_unset_key(&mut cfg, "daemon.low_priority").unwrap();
        assert_eq!(config_get_key(&cfg, "daemon.max_cores").unwrap(), None);
        assert_eq!(config_get_key(&cfg, "daemon.low_priority").unwrap().as_deref(), Some("false"));
        config_unset_key(&mut cfg, "rbe.enabled").unwrap();
        assert_eq!(
            config_get_key(&cfg, "rbe.enabled").unwrap().as_deref(),
            Some("true")
        );
        assert!(config_set_key(&mut cfg, "nonexistent.key", "1").is_err());
    }
}
