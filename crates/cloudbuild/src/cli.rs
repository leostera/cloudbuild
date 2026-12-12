use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use cloudbuild_protocol::{HostName, RelPath};

use crate::client::{RemoteExecRequest, RpcClient, run_remote_cargo, run_remote_exec};
use crate::config::{Config, HostConfig, load_project_cloud_config};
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

    #[command(subcommand)]
    command: Commands,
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
            let mut rpc = RpcClient::connect(&host, None).await?;
            let info = rpc.host_info().await?;
            println!(
                "host={} url={} target={} runner={:?} cpus={} rustc={}",
                name,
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
            let summary = run_remote_cargo(&host, &cwd, args, fetch).await?;
            Ok(summary.exit_code)
        }
    }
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
