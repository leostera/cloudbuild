use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use cloudbuild_protocol::{
    ArchKind, CapabilityTag, FallbackPolicy, HostName, NodeId, OsKind, RelPath, RouteConstraints,
};

use crate::agent::{
    AgentOptions, AgentServiceInstallOptions, agent_service_status, auto_tags_for_this_host,
    default_agent_state_dir, detect_hostname, install_agent_service, run_agent_forever,
    uninstall_agent_service,
};
use crate::client::{
    RemoteExecRequest, RpcClient, fetch_mesh_nodes, run_remote_cargo_with_constraints,
    run_remote_exec,
};
use crate::config::{
    AgentConfig, Config, DEFAULT_RBE_LISTEN, HostConfig, RbeConfig, load_project_cloud_config,
};
use crate::rbe::{RbeServeOptions, maybe_configure_bazelrc, run_rbe_gateway};
use crate::server::{ServeOptions, serve_forever};
use crate::shim::{
    RouteDecision, ShimmedTool, classify_cargo_args, classify_tool_args, default_shim_dir,
    install_shims, run_local_cargo, run_local_tool, uninstall_shims,
};

#[derive(Debug, Parser)]
#[command(
    name = "cloudbuild",
    version,
    about = "Run Cargo and other workspace builds remotely on your own servers or Cloudflare Containers"
)]
struct Cli {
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

    /// Disable automatic Cloudflare Container fallback when no mesh agent matches.
    #[arg(long = "no-container", global = true)]
    no_container: bool,

    #[command(subcommand)]
    command: Commands,
}

impl Cli {
    fn route_constraints(&self) -> Result<RouteConstraints> {
        let node = self.node.as_deref().map(NodeId::parse).transpose()?;
        let require_tags = self
            .require_tags
            .iter()
            .filter(|s| !s.trim().is_empty())
            .map(CapabilityTag::parse)
            .collect::<Result<Vec<_>, _>>()?;
        let os = self.os.as_deref().map(str::parse::<OsKind>).transpose()?;
        let arch = self
            .arch
            .as_deref()
            .map(str::parse::<ArchKind>)
            .transpose()?;
        Ok(RouteConstraints {
            node,
            require_tags,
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
    /// Start a cloudbuild WebSocket + JSON-RPC (+ Bazel HTTP cache) build server.
    Serve {
        /// Address to listen on.
        #[arg(long, default_value = "127.0.0.1:7420", env = "CLOUDBUILD_LISTEN")]
        listen: SocketAddr,

        /// Directory for CAS blobs and remote workspaces.
        #[arg(long, env = "CLOUDBUILD_STATE_DIR")]
        state_dir: Option<PathBuf>,

        /// Bearer authentication token required for /ws, /cas, and /ac requests.
        #[arg(long, env = "CLOUDBUILD_TOKEN")]
        token: Option<String>,

        /// Allow unauthenticated connections (only for loopback or trusted container networks).
        #[arg(long, env = "CLOUDBUILD_ALLOW_UNAUTHENTICATED")]
        allow_unauthenticated: bool,

        /// Run builds inside the specified Docker image instead of natively on this host.
        #[arg(long, env = "CLOUDBUILD_DOCKER_IMAGE")]
        docker: Option<String>,

        /// Advertise runner kind as `cloudflare` (set inside Cloudflare Containers).
        #[arg(long, env = "CLOUDBUILD_CLOUDFLARE")]
        cloudflare: bool,
    },

    /// Manage remote build hosts.
    Host {
        #[command(subcommand)]
        action: HostAction,
    },

    /// Check connectivity and inspect remote host capabilities.
    Ping,

    /// List registered machines in the CloudBuild Mesh Hub (online/offline, GPUs, tags, load).
    Nodes {
        /// Output raw JSON instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Install & start the persistent CloudBuild daemon (`launchd` / `systemd` / Task Scheduler).
    /// By default runs both the mesh agent and the local REAPI v2.2 RBE gateway (`127.0.0.1:8980`).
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

        /// Local gRPC address for the REAPI v2.2 RBE gateway (default `127.0.0.1:8980`).
        #[arg(long = "rbe-listen", default_value = DEFAULT_RBE_LISTEN)]
        rbe_listen: SocketAddr,

        /// Disable the automatic local REAPI v2.2 RBE gateway listener.
        #[arg(long = "no-rbe")]
        no_rbe: bool,

        /// Client-only mode: run only the local RBE gateway without joining this machine as a mesh worker.
        #[arg(long = "no-agent")]
        no_agent: bool,

        /// Automatically add `build:cloud --remote_executor=...` to ~/.bazelrc without prompting.
        #[arg(long = "configure-bazelrc")]
        configure_bazelrc: bool,
    },

    /// Stop and remove the installed CloudBuild Mesh background service on this machine.
    Uninstall,

    /// Show this machine's CloudBuild Mesh daemon status, node name, and capability tags.
    Status,

    /// Manage capability tags advertised by this machine (e.g. `cloudbuild tags add ios-signing xcode`).
    Tags {
        #[command(subcommand)]
        action: TagsAction,
    },

    /// Run or manage the mesh agent directly (`cloudbuild agent run` for foreground mode).
    Agent {
        #[command(subcommand)]
        action: AgentAction,
    },

    /// Manage the transparent `cargo` PATH shim (~/.cloudbuild/shims/cargo).
    Shim {
        #[command(subcommand)]
        action: ShimAction,
    },

    /// Run any tool/build command remotely (e.g. `cloudbuild exec --artifact-dir dist -- bun run build`).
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

    /// Start a local REAPI v2.2 gRPC Remote Build Execution gateway for Bazel / Buck2 / Reclient.
    Rbe {
        /// Address to listen on for gRPC/HTTP2 traffic (e.g. `127.0.0.1:8980`).
        #[arg(long, default_value = "127.0.0.1:8980", env = "CLOUDBUILD_RBE_LISTEN")]
        listen: SocketAddr,
    },

    /// Forward any Cargo command (build, check, clippy, test, ...) to the remote host.
    #[command(external_subcommand)]
    Cargo(Vec<String>),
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
    /// List declared and auto-detected capability tags on this machine.
    Ls,
}

#[derive(Debug, Subcommand)]
enum AgentAction {
    /// Run the mesh agent daemon in the foreground (connects outbound to the hub).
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

        /// Local gRPC address for the REAPI v2.2 RBE gateway (default `127.0.0.1:8980`).
        #[arg(long = "rbe-listen", default_value = DEFAULT_RBE_LISTEN)]
        rbe_listen: SocketAddr,

        /// Disable the automatic local REAPI v2.2 RBE gateway listener.
        #[arg(long = "no-rbe")]
        no_rbe: bool,

        /// Client-only mode: run only the local RBE gateway without joining this machine as a mesh worker.
        #[arg(long = "no-agent")]
        no_agent: bool,

        /// Automatically add `build:cloud --remote_executor=...` to ~/.bazelrc without prompting.
        #[arg(long = "configure-bazelrc")]
        configure_bazelrc: bool,
    },
    /// Stop and remove the installed OS background service.
    Uninstall,
    /// Show status of the installed OS background service.
    Status,
}

#[derive(Debug, Subcommand)]
enum ShimAction {
    /// Install transparent shims in ~/.cloudbuild/shims/ (default: cargo,bun,vite).
    Install {
        /// Comma-separated tools to shim (cargo, bun, vite).
        #[arg(long, value_delimiter = ',', default_values = ["cargo", "bun", "vite"])]
        tools: Vec<String>,
    },
    /// Remove installed shims from ~/.cloudbuild/shims/.
    Uninstall,
    /// Show whether shims are installed and active on PATH.
    Status,
}

pub async fn entrypoint() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    match run().await {
        Ok(code) => ExitCode::from(code as u8),
        Err(err) => {
            eprintln!("cloudbuild: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<i32> {
    let raw_args: Vec<String> = std::env::args().collect();

    // 1. Transparent PATH shim mode: invoked as `cargo`, `bun`, or `vite` via ~/.cloudbuild/shims/.
    if let Some(arg0) = raw_args.first()
        && let Some(tool) = ShimmedTool::from_argv0(arg0)
    {
        return run_shim_mode(tool, &raw_args[1..]).await;
    }

    // 2. Cargo subcommand mode: `cargo cloud ...` passes "cloud" as argv[1].
    let cli_args: Vec<String> = if raw_args.get(1).map(String::as_str) == Some("cloud") {
        std::iter::once(raw_args[0].clone())
            .chain(raw_args.into_iter().skip(2))
            .collect()
    } else {
        raw_args
    };

    let cli = Cli::parse_from(cli_args);
    let constraints = cli.route_constraints()?;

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
        Commands::Host { action } => handle_host_action(action),
        Commands::Ping => {
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (name, host) = cfg.resolve_host(cli.host.as_deref(), proj.as_ref())?;
            let mut rpc = RpcClient::connect_with_constraints(&host, None, &constraints).await?;
            let info = rpc.host_info().await?;
            let routed = rpc.routed_to().unwrap_or("direct");
            println!(
                "host={} routed_to={} url={} target={} runner={:?} cpus={} rustc={}",
                name,
                routed,
                host.url,
                info.target_triple,
                info.runner,
                info.cpus,
                info.tools
                    .get("rustc")
                    .map(String::as_str)
                    .unwrap_or("unknown"),
            );
            Ok(0)
        }
        Commands::Nodes { json } => {
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (_name, host) = cfg.resolve_host(cli.host.as_deref(), proj.as_ref())?;
            let resp = fetch_mesh_nodes(&host).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&resp)?);
                return Ok(0);
            }
            if resp.nodes.is_empty() {
                println!(
                    "no mesh nodes registered yet (run `cloudbuild agent run` on a machine to join)"
                );
                return Ok(0);
            }
            println!(
                "{:<20} {:<8} {:<14} {:<10} {:<14} {:<10} TAGS / GPUS",
                "NODE", "STATUS", "PLATFORM", "JOBS", "RAM FREE/TOT", "LOAD"
            );
            for n in &resp.nodes {
                let status = if n.online { "online" } else { "offline" };
                let plat = format!("{}/{}", n.capabilities.os, n.capabilities.arch);
                let jobs = format!(
                    "{}/{}",
                    n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0),
                    n.capabilities.max_concurrency
                );
                let ram = match &n.telemetry {
                    Some(t) => format!(
                        "{:.1}/{:.1}G",
                        t.free_memory_mb as f64 / 1024.0,
                        n.capabilities.total_memory_mb as f64 / 1024.0
                    ),
                    None => format!("-/{:.1}G", n.capabilities.total_memory_mb as f64 / 1024.0),
                };
                let load = match &n.telemetry {
                    Some(t) => format!("{:.2}", t.load_avg_1m),
                    None => "-".to_string(),
                };
                let mut extras: Vec<String> = n
                    .capabilities
                    .tags
                    .iter()
                    .map(|t| t.as_str().to_string())
                    .collect();
                for gpu in &n.capabilities.gpus {
                    let g = match gpu.vram_mb {
                        Some(v) => format!("gpu:{} ({}G)", gpu.model, v / 1024),
                        None => format!("gpu:{}", gpu.model),
                    };
                    extras.push(g);
                }
                println!(
                    "{:<20} {:<8} {:<14} {:<10} {:<14} {:<10} {}",
                    n.node_id.as_str(),
                    status,
                    plat,
                    jobs,
                    ram,
                    load,
                    extras.join(", ")
                );
            }
            Ok(0)
        }
        Commands::Rbe { listen } => {
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (_name, host) = cfg.resolve_host(cli.host.as_deref(), proj.as_ref())?;
            let default_constraints = cli.route_constraints()?;
            run_rbe_gateway(RbeServeOptions {
                listen,
                host,
                default_constraints,
            })
            .await?;
            Ok(0)
        }
        Commands::Install {
            name,
            tags,
            state_dir,
            docker,
            max_concurrency,
            rbe_listen,
            no_rbe,
            no_agent,
            configure_bazelrc,
        } => {
            handle_agent_action(
                cli.host.as_deref(),
                AgentAction::Install {
                    name,
                    tags,
                    state_dir,
                    docker,
                    max_concurrency,
                    rbe_listen,
                    no_rbe,
                    no_agent,
                    configure_bazelrc,
                },
            )
            .await
        }
        Commands::Uninstall => {
            handle_agent_action(cli.host.as_deref(), AgentAction::Uninstall).await
        }
        Commands::Status => handle_agent_action(cli.host.as_deref(), AgentAction::Status).await,
        Commands::Tags { action } => handle_tags_action(action),
        Commands::Agent { action } => handle_agent_action(cli.host.as_deref(), action).await,
        Commands::Shim { action } => handle_shim_action(action),
        Commands::Exec {
            preserve_dirs,
            artifact_dirs,
            command,
        } => {
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (_name, host) = cfg.resolve_host(cli.host.as_deref(), proj.as_ref())?;
            let (program, args) = command
                .split_first()
                .context("missing program name for `exec`")?;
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
                    args: args.to_vec(),
                    fetch_artifacts,
                    preserve_dirs,
                    artifact_dirs,
                    constraints,
                },
            )
            .await?;
            Ok(summary.exit_code)
        }
        Commands::Cargo(args) => {
            if cli.local {
                return run_local_cargo(&args);
            }
            let cwd = std::env::current_dir()?;
            let cfg = Config::load()?;
            let proj = load_project_cloud_config(&cwd);
            let (_name, host) = cfg.resolve_host(cli.host.as_deref(), proj.as_ref())?;
            let fetch = cli.fetch
                || matches!(
                    classify_cargo_args(&args),
                    RouteDecision::Remote {
                        fetch_artifacts: true,
                        ..
                    }
                );
            let summary =
                run_remote_cargo_with_constraints(&host, &cwd, args, fetch, constraints).await?;
            Ok(summary.exit_code)
        }
    }
}

async fn handle_agent_action(host_flag: Option<&str>, action: AgentAction) -> Result<i32> {
    match action {
        AgentAction::Run {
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

            if !saved.enabled {
                if !rbe_enabled {
                    anyhow::bail!(
                        "both [agent].enabled and [rbe].enabled are false in config; nothing for daemon to run"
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

            let node_id = match name {
                Some(n) => NodeId::parse(n)?,
                None => saved
                    .name
                    .unwrap_or_else(|| NodeId::from_hostname(&detect_hostname())),
            };
            let parsed_tags = tags
                .iter()
                .filter(|s| !s.trim().is_empty())
                .map(CapabilityTag::parse)
                .collect::<Result<Vec<_>, _>>()?;
            let state_dir = state_dir
                .or(saved.state_dir)
                .unwrap_or_else(default_agent_state_dir);
            let docker_image = docker.or(saved.docker);
            let max_conc = saved.max_concurrency.unwrap_or(max_concurrency);
            run_agent_forever(AgentOptions {
                host,
                node_id,
                tags: parsed_tags,
                state_dir,
                docker_image,
                max_concurrency: max_conc,
            })
            .await?;
            Ok(0)
        }
        AgentAction::Install {
            name,
            tags,
            state_dir,
            docker,
            max_concurrency,
            rbe_listen,
            no_rbe,
            no_agent,
            configure_bazelrc,
        } => {
            if no_rbe && no_agent {
                anyhow::bail!("cannot combine --no-rbe and --no-agent (nothing to run)");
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
            cfg.agent = Some(agent_cfg.clone());
            cfg.rbe = Some(RbeConfig {
                enabled: !no_rbe,
                listen: rbe_listen.to_string(),
            });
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
            let all_tags: Vec<&str> = agent_cfg.tags.iter().map(|t| t.as_str()).collect();
            println!(
                "installed and started cloudbuild daemon `{}` ({})",
                node_id,
                path.display()
            );
            if agent_cfg.enabled {
                println!(
                    "  mesh agent: enabled | declared tags: [{}]",
                    all_tags.join(", ")
                );
            } else {
                println!("  mesh agent: disabled (--no-agent client-only mode)");
            }
            if !no_rbe {
                println!("  rbe gRPC:   grpc://{rbe_listen}");
                println!("  bazel:      bazel build --remote_executor=grpc://{rbe_listen} //...");
                maybe_configure_bazelrc(rbe_listen, configure_bazelrc)?;
            } else {
                println!("  rbe gRPC:   disabled (--no-rbe)");
            }
            Ok(0)
        }
        AgentAction::Uninstall => {
            uninstall_agent_service()?;
            Ok(0)
        }
        AgentAction::Status => {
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
            let declared: Vec<&str> = agent_cfg.tags.iter().map(|t| t.as_str()).collect();
            let auto = auto_tags_for_this_host();
            let auto_list: Vec<&str> = auto.iter().map(|t| t.as_str()).collect();
            println!("node:          {node}");
            println!(
                "mesh agent:    {}",
                if agent_cfg.enabled {
                    "enabled"
                } else {
                    "disabled (--no-agent)"
                }
            );
            println!("declared tags: [{}]", declared.join(", "));
            println!("auto tags:     [{}]", auto_list.join(", "));
            println!("service:       {}", agent_service_status()?);
            if rbe_cfg.enabled {
                let probe = tokio::time::timeout(
                    std::time::Duration::from_millis(150),
                    tokio::net::TcpStream::connect(&rbe_cfg.listen),
                )
                .await;
                let state = match probe {
                    Ok(Ok(_)) => format!("listening on grpc://{}", rbe_cfg.listen),
                    _ => format!("not listening on grpc://{}", rbe_cfg.listen),
                };
                println!("rbe gateway:   {state}");
            } else {
                println!("rbe gateway:   disabled");
            }
            Ok(0)
        }
    }
}

fn handle_tags_action(action: TagsAction) -> Result<i32> {
    let mut cfg = Config::load()?;
    let agent_cfg = cfg.agent.get_or_insert_with(AgentConfig::default);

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
            let all: Vec<String> = agent_cfg
                .tags
                .iter()
                .map(|t| t.as_str().to_string())
                .collect();
            cfg.save()?;
            println!(
                "added tags [{}] -> declared tags: [{}] (running agent picks this up automatically within 5s)",
                added.join(", "),
                all.join(", ")
            );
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
            let all: Vec<String> = agent_cfg
                .tags
                .iter()
                .map(|t| t.as_str().to_string())
                .collect();
            cfg.save()?;
            println!(
                "removed tags [{}] -> declared tags: [{}]",
                removed.join(", "),
                all.join(", ")
            );
        }
        TagsAction::Ls => {
            let declared: Vec<&str> = agent_cfg.tags.iter().map(|t| t.as_str()).collect();
            let auto = auto_tags_for_this_host();
            let auto_list: Vec<&str> = auto.iter().map(|t| t.as_str()).collect();
            println!("declared: [{}]", declared.join(", "));
            println!("auto:     [{}]", auto_list.join(", "));
        }
    }
    Ok(0)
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
    let proj = load_project_cloud_config(&cwd);
    if proj.as_ref().and_then(|p| p.enabled) == Some(false) {
        return run_local_tool(tool, args);
    }

    let cfg = Config::load()?;
    let Ok((_name, host)) = cfg.resolve_host(None, proj.as_ref()) else {
        return run_local_tool(tool, args);
    };

    let summary = run_remote_exec(
        &host,
        &cwd,
        RemoteExecRequest {
            program: tool.program_name().to_owned(),
            args: args.to_vec(),
            fetch_artifacts,
            preserve_dirs,
            artifact_dirs,
            constraints: RouteConstraints::default(),
        },
    )
    .await?;
    Ok(summary.exit_code)
}

fn handle_host_action(action: HostAction) -> Result<i32> {
    let mut cfg = Config::load()?;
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
                url,
                token,
                cf_access_client_id: cf_access_id,
                cf_access_client_secret: cf_access_secret,
                target,
                image,
                instance,
            };
            host_cfg.ws_url()?;
            cfg.hosts.insert(host_name.clone(), host_cfg);
            if default || cfg.default_host.is_none() {
                cfg.default_host = Some(host_name.clone());
            }
            cfg.save()?;
            println!("saved host `{host_name}`");
        }
        HostAction::Ls => {
            if cfg.hosts.is_empty() {
                println!("no hosts configured");
                return Ok(0);
            }
            for (name, host) in &cfg.hosts {
                let star = if cfg.default_host.as_ref() == Some(name) {
                    "*"
                } else {
                    " "
                };
                println!("{star} {name}\t{}", host.url);
            }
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
            println!("removed host `{host_name}`");
        }
        HostAction::Default { name } => {
            let host_name = HostName::parse(&name)?;
            if !cfg.hosts.contains_key(&host_name) {
                anyhow::bail!("unknown host `{host_name}`");
            }
            cfg.default_host = Some(host_name.clone());
            cfg.save()?;
            println!("default host set to `{host_name}`");
        }
    }
    Ok(0)
}

fn handle_shim_action(action: ShimAction) -> Result<i32> {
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
            for p in &paths {
                println!("installed shim at {}", p.display());
            }
            println!(
                "add to your shell PATH:\n  export PATH=\"{}:$PATH\"",
                dir.display()
            );
        }
        ShimAction::Uninstall => {
            let removed = uninstall_shims(ShimmedTool::ALL)?;
            if removed > 0 {
                println!("removed {removed} shim(s)");
            } else {
                println!("no shims were installed");
            }
        }
        ShimAction::Status => {
            let dir = default_shim_dir()?;
            let on_path = std::env::var_os("PATH")
                .map(|p| std::env::split_paths(&p).any(|d| d == dir))
                .unwrap_or(false);
            let installed: Vec<&str> = ShimmedTool::ALL
                .iter()
                .filter(|t| dir.join(t.binary_name()).symlink_metadata().is_ok())
                .map(|t| t.program_name())
                .collect();
            println!(
                "shim_dir={} installed=[{}] on_path={}",
                dir.display(),
                installed.join(","),
                on_path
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
